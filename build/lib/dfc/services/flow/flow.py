"""流程编排域：读取 / 保存 / 乐观锁 / 发布前校验（契约 §9.4、§6.1，架构设计 §5.2–§5.5）。

本模块是 `dfc_flow` / `dfc_flow_step` / `dfc_flow_step_input` / `dfc_flow_edge`
的唯一写入点；handler 只允许调用这里，不允许自己拼 SQL。
所有错误都抛 `ApiError`（对外错误码集合见 `dfc.common.errors`）。
"""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Sequence

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services import asset_category
from dfc.services import setting as setting_service
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.flow import nodata as nodata_service
from dfc.services.workspace import scope as workspace_scope

# ---- 常量 ---------------------------------------------------------------

FLOW_STATUS_DRAFT = "draft"
FLOW_STATUS_PUBLISHED = "published"
FLOW_STATUS_OFFLINE = "offline"

KIND_EXTRACT = "extract"
KIND_TRANSFORM = "transform"
KIND_LOAD = "load"
KINDS = (KIND_EXTRACT, KIND_TRANSFORM, KIND_LOAD)

#: 快照里的节点角色（与画布 kind 不同，见架构设计 §5.6）
SNAPSHOT_ROLE = {KIND_EXTRACT: "source", KIND_TRANSFORM: "transform", KIND_LOAD: "sink"}

ROLE_STREAM = "stream"
ROLE_TABLE = "table"
INPUT_ROLES = (ROLE_STREAM, ROLE_TABLE)
EDGE_ROLES = ("trigger", ROLE_STREAM, ROLE_TABLE, "union")

#: 全读角色（super 全读写，auditor 全读）
READ_ALL_ROLES = ("super", "auditor")

MAX_NAME = 64
MAX_DESC = 500
MAX_PARALLELISM = 64
MAX_SHARDS = 64

STEP_ID_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,64}$")
DEFAULT_W = 220.0
DEFAULT_H = 120.0

#: `read_json` / `write_json` 里存放画布扩展字段的保留键（库里没有独立列）
PARALLELISM_KEY = "__parallelism__"
SHARDS_KEY = "__shards__"

STEP_COLUMNS = (
    "step_id, name, kind, model_ref, topic_out, read_json, write_json, descr, x, y, w, h"
)
HEAD_COLUMNS = (
    "id, name, status, release, draft_revision, cron, retention_age_min, "
    "retention_bytes_gb, max_chain, owner, created_at, updated_at, workspace_id, category_id, "
    "promoted_at, publication_operation_id"
)

CHECK_NAMES = (
    "入口唯一",
    "出口唯一",
    "最长链 ≤ max_chain",
    "入边条数",
    "io_contract 与模型包对账",
    "分片数与分片键互斥",
    "源区间互不重叠",
)


# ---- 小工具 -------------------------------------------------------------


def _one(source: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    """在 `Database` 或事务连接上取一行。"""
    if hasattr(source, "fetch_one"):
        return source.fetch_one(sql, params)
    return _cursor_one(source, sql, params)


async def _cursor_one(conn: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    cursor = await conn.execute(sql, params)
    return await cursor.fetchone()


async def _all(source: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(source, "fetch_all"):
        return await source.fetch_all(sql, params)
    cursor = await source.execute(sql, params)
    return list(await cursor.fetchall())


def _invalid(detail: str) -> ApiError:
    return ApiError("flow.invalid_inputs", f"流程输入不合法：{detail}")


def _not_found() -> ApiError:
    return ApiError("flow.not_found", "流程不存在")


def _dt_text(value: Any) -> Any:
    """TIMESTAMPTZ 列 → 控制面时间字符串（响应体不能带 datetime）。"""
    if value is None or isinstance(value, str):
        return value
    return timeutil.fmt(value)


def _json_load(text: Any) -> Any:
    if text is None or text == "":
        return None
    if isinstance(text, (dict, list)):
        return text
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def _json_dump(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)


# ---- 归属（契约 §9.6.5）-------------------------------------------------


def sees_all(user: dict[str, Any]) -> bool:
    return (user or {}).get("role") in READ_ALL_ROLES


def _account(user: dict[str, Any]) -> str:
    return str((user or {}).get("account") or "")


def is_visible(row: dict[str, Any], user: dict[str, Any], *, write: bool = False) -> bool:
    """normal 只能看到 / 改自己的流程；auditor 全读；super 全部。"""
    if not row or not user:
        return False
    if sees_all(user):
        return True
    return row.get("owner") == _account(user)


def ensure_visible(
    row: dict[str, Any] | None, user: dict[str, Any], *, write: bool = False
) -> dict[str, Any]:
    """不可见与不存在一律 404（不确认资源是否存在）。"""
    if row is None or not is_visible(row, user, write=write):
        raise _not_found()
    return row


# ---- 行 → 对外形状 ------------------------------------------------------


def head_payload(row: dict[str, Any]) -> dict[str, Any]:
    """流程头。

    `release` 是唯一线上生产指针（契约 §9.4）；`promoted_at` /
    `publication_operation_id` 是「该指针何时、经哪次发布操作切换」的证据，
    二者与 `release` 一起构成「已正式发布」的判据（契约 §9.11 :1525）。
    """
    return {
        "id": row["id"],
        "name": row["name"],
        "status": row["status"],
        "release": row.get("release"),
        "promoted_at": _dt_text(row.get("promoted_at")),
        "publication_operation_id": row.get("publication_operation_id"),
        "draft_revision": int(row["draft_revision"]),
        "cron": row.get("cron"),
        "owner": row["owner"],
        "retention_age_min": int(row.get("retention_age_min") or 0),
        "retention_bytes_gb": int(row.get("retention_bytes_gb") or 0),
        "max_chain": int(row.get("max_chain") or 0),
        "created_at": _dt_text(row.get("created_at")),
        "updated_at": _dt_text(row.get("updated_at")),
    }


def list_payload(row: dict[str, Any]) -> dict[str, Any]:
    """列表项：契约规定的 9 个键 + 业务分类归属的 4 个键。

    契约 §9.4（`:917`）要求每项含 `id`/`name`/`status`/`release`/`promoted_at`/
    `publication_operation_id`/`cron`/`owner`/`updated_at`；其中 `release` 是唯一线上
    生产指针，`promoted_at` 与 `publication_operation_id` 是它「已正式切上线」的证据。

    `workspace_id` / `category_id` / `category_name` / `revision` 是为前端空间切换器与
    业务分类分组追加的增量键；`revision` 取 `draft_revision`，即 `POST /assets/move`
    的 `expected_revision` 取值。
    """
    return {
        "id": row["id"],
        "name": row["name"],
        "status": row["status"],
        "release": row.get("release"),
        "promoted_at": _dt_text(row.get("promoted_at")),
        "publication_operation_id": row.get("publication_operation_id"),
        "cron": row.get("cron"),
        "owner": row["owner"],
        "updated_at": _dt_text(row.get("updated_at")),
        "workspace_id": row.get("workspace_id"),
        "category_id": row.get("category_id"),
        "category_name": row.get("category_name") or "",
        "revision": int(row["draft_revision"]),
    }


def step_payload(row: dict[str, Any], inputs: list[dict[str, str]]) -> dict[str, Any]:
    read = _json_load(row.get("read_json"))
    write = _json_load(row.get("write_json"))
    parallelism: Any = None
    shards: Any = None
    if isinstance(read, dict):
        parallelism = read.pop(PARALLELISM_KEY, None)
    if isinstance(write, dict):
        shards = write.pop(SHARDS_KEY, None)
    payload: dict[str, Any] = {
        "id": row["step_id"],
        "name": row["name"],
        "kind": row["kind"],
        "model_ref": row.get("model_ref"),
        "topic_out": row.get("topic_out"),
        "inputs": inputs,
        "read": read if isinstance(read, dict) else None,
        "write": write if isinstance(write, dict) else None,
        "x": float(row.get("x") or 0),
        "y": float(row.get("y") or 0),
        "w": float(row.get("w") or 0),
        "h": float(row.get("h") or 0),
        "descr": row.get("descr") or "",
    }
    if isinstance(parallelism, int) and parallelism > 1:
        payload["parallelism"] = parallelism
    if isinstance(shards, int) and shards > 1:
        payload["shards"] = shards
    return payload


def edge_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {"from": row["from_step"], "to": row["to_step"], "role": row["role"]}


# ---- 读取 ---------------------------------------------------------------


async def fetch_head(source: Any, flow_id: str, *, for_update: bool = False) -> dict[str, Any] | None:
    sql = f"SELECT {HEAD_COLUMNS} FROM dfc_flow WHERE id = %s"
    if for_update:
        sql += " FOR UPDATE"
    if for_update and not hasattr(source, "fetch_one"):
        return await _cursor_one(source, sql, (flow_id,))
    return await _one(source, sql, (flow_id,))


async def load_draft(source: Any, flow_id: str) -> dict[str, Any]:
    step_rows = await _all(
        source,
        f"SELECT {STEP_COLUMNS} FROM dfc_flow_step WHERE flow_id = %s ORDER BY step_id",
        (flow_id,),
    )
    input_rows = await _all(
        source,
        "SELECT step_id, from_step, role FROM dfc_flow_step_input "
        "WHERE flow_id = %s ORDER BY step_id, from_step",
        (flow_id,),
    )
    edge_rows = await _all(
        source,
        "SELECT edge_id, from_step, to_step, role FROM dfc_flow_edge "
        "WHERE flow_id = %s ORDER BY edge_id",
        (flow_id,),
    )
    inputs_by_step: dict[str, list[dict[str, str]]] = {}
    for row in input_rows:
        inputs_by_step.setdefault(row["step_id"], []).append(
            {"from": row["from_step"], "role": row["role"]}
        )
    steps = [step_payload(row, inputs_by_step.get(row["step_id"], [])) for row in step_rows]
    edges = [edge_payload(row) for row in edge_rows]
    return {"steps": steps, "edges": edges}


async def get_flow(db: Any, flow_id: str, user: dict[str, Any]) -> dict[str, Any]:
    row = ensure_visible(await fetch_head(db, flow_id), user)
    draft = await load_draft(db, flow_id)
    payload = head_payload(row)
    payload["steps"] = draft["steps"]
    payload["edges"] = draft["edges"]
    return payload


def owner_filter_sql(user: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
    if sees_all(user):
        return "", ()
    return " WHERE owner = %s", (_account(user),)


async def list_flows(
    db: Any,
    user: dict[str, Any],
    *,
    workspace_id: str | None = None,
    category_id: str | None = None,
) -> list[dict[str, Any]]:
    """`GET /flows`：当前账号可见的流程列表。

    可选 `workspace_id` / `category_id` 追加 AND 过滤；
    条件与归属条件一起拼进 where 列表，`sees_all(user)` 下就是「没有归属条件」，
    与改造前的单独 `WHERE owner = %s` 等价。
    """
    conditions: list[str] = []
    params: list[Any] = []
    if not sees_all(user):
        conditions.append("owner = %s")
        params.append(_account(user))
    if workspace_id:
        conditions.append("workspace_id = %s")
        params.append(workspace_id)
    if category_id:
        conditions.append("category_id = %s")
        params.append(category_id)
    where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    rows = await _all(
        db,
        f"SELECT {HEAD_COLUMNS} FROM dfc_flow{where} ORDER BY updated_at DESC, id",
        tuple(params),
    )
    names = await asset_category.names_of(db, [row["category_id"] for row in rows])
    items = []
    for row in rows:
        item = list_payload(row)
        item["category_name"] = names.get(str(item["category_id"]), "")
        items.append(item)
    return items


# ---- 保存前的形状校验（纯内存，契约 §9.4）------------------------------


def _require_revision(raw: Any) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise bad_param("expected_draft_revision", "必须是正整数")
    return raw


def _text(raw: Any, field: str, *, limit: int, required: bool = True) -> str | None:
    if raw is None:
        if required:
            raise _invalid(f"{field} 不能为空")
        return None
    if not isinstance(raw, str):
        raise _invalid(f"{field} 必须是字符串")
    text = raw.strip()
    if required and not text:
        raise _invalid(f"{field} 不能为空")
    if len(text) > limit:
        raise _invalid(f"{field} 超过 {limit} 个字符")
    return text


def _number(raw: Any, field: str, default: float) -> float:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise _invalid(f"{field} 必须是数字")
    return float(raw)


def _port(raw: Any, field: str, limit: int) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1 or raw > limit:
        raise _invalid(f"{field} 必须是 1..{limit} 的整数")
    return raw


def _normalize_read(step_id: str, raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise _invalid(f"{step_id} 缺少 read")
    ds_id = _text(raw.get("ds_id"), f"{step_id}.read.ds_id", limit=64)
    table = _text(raw.get("table"), f"{step_id}.read.table", limit=128)
    read: dict[str, Any] = {"ds_id": ds_id, "table": table}
    sql = raw.get("sql")
    if sql is not None:
        read["sql"] = _text(sql, f"{step_id}.read.sql", limit=20000, required=False) or ""
    cursor = raw.get("cursor")
    if cursor is not None:
        read["cursor"] = _text(cursor, f"{step_id}.read.cursor", limit=128, required=False) or ""
    partitions = raw.get("partitions")
    if partitions is not None:
        if not isinstance(partitions, list) or not all(isinstance(p, (list, tuple)) and len(p) == 2 for p in partitions):
            raise _invalid(f"{step_id}.read.partitions 必须是 [[下界, 上界], …]")
        read["partitions"] = [[p[0], p[1]] for p in partitions]
    # D-100：`no_data_alert` 与 `read_json` 同一个对象规范化保存，省略即关闭（契约 §9.4）
    try:
        alert = nodata_service.normalize_no_data_alert(step_id, raw.get(nodata_service.NO_DATA_KEY))
    except nodata_service.NoDataAlertError as exc:
        raise _invalid(str(exc)) from exc
    if alert is not None:
        read[nodata_service.NO_DATA_KEY] = alert
    return read


def _normalize_write(step_id: str, raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise _invalid(f"{step_id} 缺少 write")
    ds_id = _text(raw.get("ds_id"), f"{step_id}.write.ds_id", limit=64)
    table = _text(raw.get("table"), f"{step_id}.write.table", limit=128)
    mode = raw.get("mode", "upsert")
    if mode != "upsert":
        raise _invalid(f"{step_id}.write.mode 只能是 upsert")
    mapping = raw.get("mapping")
    if not isinstance(mapping, dict) or not mapping:
        raise _invalid(f"{step_id}.write.mapping 必须是非空对象")
    clean_mapping: dict[str, str] = {}
    for key, value in mapping.items():
        if not isinstance(key, str) or not key.strip() or not isinstance(value, str) or not value.strip():
            raise _invalid(f"{step_id}.write.mapping 的键和值都必须是非空字符串")
        clean_mapping[key.strip()] = value.strip()
    write: dict[str, Any] = {"ds_id": ds_id, "table": table, "mode": "upsert", "mapping": clean_mapping}
    for field in ("match_keys", "update_columns"):
        value = raw.get(field)
        if value is None:
            continue
        if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
            raise _invalid(f"{step_id}.write.{field} 必须是非空字符串数组")
        write[field] = [item.strip() for item in value]
    return write


def _normalize_steps(raw_steps: Any) -> list[dict[str, Any]]:
    if raw_steps is None:
        return []
    if not isinstance(raw_steps, list):
        raise _invalid("steps 必须是数组")
    steps: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in raw_steps:
        if not isinstance(raw, dict):
            raise _invalid("steps 的每一项必须是对象")
        step_id = raw.get("id")
        if not isinstance(step_id, str) or not STEP_ID_RE.match(step_id.strip()):
            raise _invalid(f"步骤 id {step_id!r} 不合法")
        step_id = step_id.strip()
        if step_id in seen:
            raise _invalid(f"步骤 id {step_id} 重复")
        seen.add(step_id)
        kind = raw.get("kind")
        if kind not in KINDS:
            raise _invalid(f"{step_id} 的 kind 只能是 extract / transform / load")
        name = _text(raw.get("name"), f"{step_id}.name", limit=MAX_NAME, required=False) or step_id
        descr = _text(raw.get("descr"), f"{step_id}.descr", limit=MAX_DESC, required=False) or ""
        model_ref = raw.get("model_ref")
        model_ref = _text(model_ref, f"{step_id}.model_ref", limit=128, required=False)
        if kind == KIND_TRANSFORM and not model_ref:
            raise _invalid(f"{step_id} 是 transform，必须声明 model_ref")
        topic_out = raw.get("topic_out")
        topic_out = _text(topic_out, f"{step_id}.topic_out", limit=256, required=False)
        if kind == KIND_LOAD:
            topic_out = None
        read = raw.get("read")
        write = raw.get("write")
        read_out = None
        write_out = None
        if kind == KIND_EXTRACT:
            if write:
                raise _invalid(f"{step_id} 是 extract，不能声明 write")
            read_out = _normalize_read(step_id, read)
        elif kind == KIND_LOAD:
            if read:
                raise _invalid(f"{step_id} 是 load，不能声明 read")
            write_out = _normalize_write(step_id, write)
        else:
            if read or write:
                raise _invalid(f"{step_id} 是 transform，不能声明 read / write")
        parallelism = raw.get("parallelism")
        if parallelism is not None:
            if kind != KIND_EXTRACT:
                raise _invalid(f"{step_id} 不是 extract，不能声明 parallelism")
            parallelism = _port(parallelism, f"{step_id}.parallelism", MAX_PARALLELISM)
            read_out = dict(read_out or {})
            read_out[PARALLELISM_KEY] = parallelism
        shards = raw.get("shards")
        if shards is not None:
            if kind != KIND_LOAD:
                raise _invalid(f"{step_id} 不是 load，不能声明 shards")
            shards = _port(shards, f"{step_id}.shards", MAX_SHARDS)
            write_out = dict(write_out or {})
            write_out[SHARDS_KEY] = shards
        inputs = raw.get("inputs")
        declared: list[dict[str, str]] = []
        if inputs is not None:
            if not isinstance(inputs, list):
                raise _invalid(f"{step_id}.inputs 必须是数组")
            for item in inputs:
                if not isinstance(item, dict):
                    raise _invalid(f"{step_id}.inputs 的每一项必须是对象")
                source = item.get("from")
                role = item.get("role")
                if not isinstance(source, str) or not source.strip():
                    raise _invalid(f"{step_id}.inputs 缺少 from")
                if role not in INPUT_ROLES:
                    raise _invalid(f"{step_id}.inputs 的 role 只能是 stream / table")
                declared.append({"from": source.strip(), "role": role})
        steps.append(
            {
                "id": step_id,
                "name": name,
                "kind": kind,
                "model_ref": model_ref,
                "topic_out": topic_out,
                "read": read_out,
                "write": write_out,
                "descr": descr,
                "x": _number(raw.get("x"), f"{step_id}.x", 0.0),
                "y": _number(raw.get("y"), f"{step_id}.y", 0.0),
                "w": _number(raw.get("w"), f"{step_id}.w", DEFAULT_W),
                "h": _number(raw.get("h"), f"{step_id}.h", DEFAULT_H),
                "inputs": declared if inputs is not None else None,
            }
        )
    return steps


def _normalize_edges(raw_edges: Any, step_ids: set[str]) -> list[dict[str, Any]]:
    if raw_edges is None:
        return []
    if not isinstance(raw_edges, list):
        raise _invalid("edges 必须是数组")
    edges: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for raw in raw_edges:
        if not isinstance(raw, dict):
            raise _invalid("edges 的每一项必须是对象")
        source = raw.get("from")
        target = raw.get("to")
        role = raw.get("role", ROLE_STREAM)
        if not isinstance(source, str) or not isinstance(target, str):
            raise _invalid("edges 缺少 from / to")
        source, target = source.strip(), target.strip()
        if source not in step_ids:
            raise _invalid(f"边 {source}→{target} 指向不存在的步骤 {source}")
        if target not in step_ids:
            raise _invalid(f"边 {source}→{target} 指向不存在的步骤 {target}")
        if role not in EDGE_ROLES:
            raise _invalid(f"边 {source}→{target} 的 role 只能是 trigger / stream / table / union")
        if (source, target) in seen:
            raise _invalid(f"边 {source}→{target} 重复")
        seen.add((source, target))
        edges.append({"from": source, "to": target, "role": role})
    return edges


def derive_inputs(steps: list[dict[str, Any]], edges: list[dict[str, Any]]) -> dict[str, list[dict[str, str]]]:
    """`dfc_flow_step_input` 由连线推导：只有 stream / table 进 inputs。"""
    derived: dict[str, list[dict[str, str]]] = {step["id"]: [] for step in steps}
    for edge in edges:
        if edge["role"] not in INPUT_ROLES:
            continue
        derived.setdefault(edge["to"], []).append({"from": edge["from"], "role": edge["role"]})
    for value in derived.values():
        value.sort(key=lambda item: (item["from"], item["role"]))
    return derived


def _check_inputs_consistency(steps: list[dict[str, Any]], derived: dict[str, list[dict[str, str]]]) -> None:
    for step in steps:
        declared = step.get("inputs")
        if declared is None:
            continue
        expected = sorted(derived.get(step["id"], []), key=lambda item: (item["from"], item["role"]))
        actual = sorted(declared, key=lambda item: (item["from"], item["role"]))
        if actual != expected:
            raise _invalid(f"{step['id']} 的 inputs 与连线不一致")


def _check_stream_inputs(steps: list[dict[str, Any]], derived: dict[str, list[dict[str, str]]]) -> None:
    for step in steps:
        if step["kind"] == KIND_EXTRACT:
            continue
        if not any(item["role"] == ROLE_STREAM for item in derived.get(step["id"], [])):
            raise _invalid(f"{step['id']} 没有 stream 入边")


def _check_acyclic(steps: list[dict[str, Any]], edges: list[dict[str, Any]]) -> None:
    order, cyclic = _topological_order(steps, edges)
    if cyclic:
        raise _invalid(f"流程存在环：{' → '.join(cyclic)}")


def _topological_order(
    steps: list[dict[str, Any]], edges: list[dict[str, Any]]
) -> tuple[list[str], list[str]]:
    """Kahn 拓扑排序；有环时返回环上的一条路径（用于报错）。"""
    ids = [step["id"] for step in steps]
    indeg = {step_id: 0 for step_id in ids}
    children: dict[str, list[str]] = {step_id: [] for step_id in ids}
    for edge in edges:
        if edge["role"] == "trigger":
            continue
        if edge["from"] not in indeg or edge["to"] not in indeg:
            continue
        children[edge["from"]].append(edge["to"])
        indeg[edge["to"]] += 1
    queue = [step_id for step_id in ids if indeg[step_id] == 0]
    order: list[str] = []
    while queue:
        current = queue.pop(0)
        order.append(current)
        for child in children[current]:
            indeg[child] -= 1
            if indeg[child] == 0:
                queue.append(child)
    if len(order) == len(ids):
        return order, []
    remaining = [step_id for step_id in ids if step_id not in set(order)]
    cycle = _find_cycle(remaining, children)
    return order, cycle


def _find_cycle(candidates: Iterable[str], children: dict[str, list[str]]) -> list[str]:
    remaining = set(candidates)
    for start in candidates:
        path: list[str] = []
        seen: set[str] = set()
        stack: list[tuple[str, int]] = [(start, 0)]
        while stack:
            node, index = stack.pop()
            if index == 0:
                if node in seen:
                    continue
                seen.add(node)
                path.append(node)
            neighbours = [child for child in children.get(node, []) if child in remaining]
            if index < len(neighbours):
                stack.append((node, index + 1))
                stack.append((neighbours[index], 0))
            else:
                path.pop()
            if len(path) > len(remaining) + 1:
                break
        # 简化：直接沿链走，直到回到路径上的节点
        path = []
        node = start
        while node not in path:
            path.append(node)
            forward = [child for child in children.get(node, []) if child in remaining]
            if not forward:
                break
            node = forward[0]
        if path and path[-1] in path[:-1]:
            index = path.index(path[-1])
            loop = path[index:]
            loop.append(loop[0])
            return loop
    return [sorted(remaining)[0]] if remaining else []


def _chain_length(steps: list[dict[str, Any]], edges: list[dict[str, Any]]) -> tuple[int, list[str]]:
    ids = [step["id"] for step in steps]
    children: dict[str, list[str]] = {step_id: [] for step_id in ids}
    indeg = {step_id: 0 for step_id in ids}
    for edge in edges:
        if edge["role"] == "trigger":
            continue
        if edge["from"] in children and edge["to"] in indeg:
            children[edge["from"]].append(edge["to"])
            indeg[edge["to"]] += 1
    memo: dict[str, int] = {}

    def longest(node: str, stack: set[str]) -> int:
        if node in memo:
            return memo[node]
        if node in stack:
            return 0
        stack.add(node)
        best = 0
        for child in children[node]:
            best = max(best, longest(child, stack))
        stack.discard(node)
        memo[node] = best + 1
        return memo[node]

    if not ids:
        return 0, []
    best_node = ids[0]
    best = 0
    for step_id in ids:
        value = longest(step_id, set())
        if value > best:
            best, best_node = value, step_id
    return best, [best_node]


# ---- 发布前校验（契约 §9.4 的 7 项，顺序固定）-------------------------


def _field_names(spec: Any) -> set[str] | None:
    if isinstance(spec, dict):
        for key in ("fields", "columns", "items"):
            if key in spec:
                spec = spec[key]
                break
        else:
            return None
    if not isinstance(spec, list):
        return None
    names: set[str] = set()
    for item in spec:
        if isinstance(item, str) and item.strip():
            names.add(item.strip())
        elif isinstance(item, dict):
            for key in ("name", "col", "col_name", "field", "column"):
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    names.add(value.strip())
                    break
    return names or None


def _contract_side(io_contract: dict[str, Any], side: str) -> set[str] | None:
    keys = {
        "entry": ("entry", "entry_fields", "inputs", "input", "in"),
        "exit": ("exit", "exit_fields", "outputs", "output", "out"),
    }[side]
    for key in keys:
        if key in io_contract:
            names = _field_names(io_contract[key])
            if names:
                return names
    return None


def _select_columns(sql: str) -> list[str]:
    """极简 SELECT 投影解析（只取 `select a, b from …` 形态）。"""
    text = sql.strip()
    lowered = text.lower()
    if not lowered.startswith("select "):
        return []
    body = text[7:]
    depth = 0
    cut = len(body)
    for index, char in enumerate(body):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif depth == 0 and char.isspace():
            if body[index:].lstrip().lower().startswith("from "):
                cut = index
                break
    projection = body[:cut]
    columns: list[str] = []
    for piece in projection.split(","):
        token = piece.strip()
        if not token or token == "*":
            return []
        token = token.split(" as ")[-1].split(" AS ")[-1]
        if "." in token:
            token = token.split(".")[-1]
        token = token.strip().strip('"').strip("`")
        if token:
            columns.append(token)
    return columns


async def _package_info(source: Any, model_ref: str | None) -> tuple[str | None, dict[str, Any] | None]:
    """解析 `model_id@version` → (错误说明, manifest)。"""
    if not model_ref:
        return None, None
    if "@" in model_ref:
        model_id, _, version = model_ref.partition("@")
    else:
        model_id, version = model_ref, ""
    model_id, version = model_id.strip(), version.strip()
    if not model_id or not version:
        return f"模型 {model_ref} 的写法应为 model_id@version", None
    model = await _one(source, "SELECT id, status FROM dfc_model WHERE id = %s", (model_id,))
    if model is None:
        return f"模型 {model_id} 不存在", None
    package = await _one(
        source,
        "SELECT version, status, package_ref, manifest_json FROM dfc_package "
        "WHERE model_id = %s AND version = %s",
        (model_id, version),
    )
    if package is None:
        return f"模型 {model_ref} 还没有构建 package", None
    if package.get("status") not in ("built", "grayscale", "released"):
        return f"模型 {model_ref} 的 package 状态是 {package.get('status')}", None
    manifest = _json_load(package.get("manifest_json")) or {}
    manifest = dict(manifest)
    manifest.setdefault("model_id", model_id)
    manifest.setdefault("version", version)
    manifest.setdefault("package_ref", package.get("package_ref"))
    return None, manifest


async def _table_columns(source: Any, ds_id: str, table: str) -> set[str] | None:
    rows = await _all(
        source,
        "SELECT col_name FROM dfc_ds_column WHERE ds_id = %s AND table_name = %s ORDER BY ordinal",
        (ds_id, table),
    )
    names = {row["col_name"] for row in rows if row.get("col_name")}
    return names or None


async def _ds_exists(source: Any, ds_id: str) -> bool:
    return await _one(source, "SELECT 1 AS ok FROM dfc_datasource WHERE id = %s", (ds_id,)) is not None


async def _ds_type(source: Any, ds_id: str) -> str | None:
    row = await _one(source, "SELECT type FROM dfc_datasource WHERE id = %s", (ds_id,))
    value = (row or {}).get("type")
    return str(value) if value else None


async def check_draft(source: Any, head: dict[str, Any], draft: dict[str, Any]) -> dict[str, Any]:
    """发布前校验：契约 §9.4 规定的 7 项，顺序与 name 固定。"""
    steps: list[dict[str, Any]] = draft["steps"]
    edges: list[dict[str, Any]] = draft["edges"]
    derived = derive_inputs(steps, edges)
    ids = {step["id"] for step in steps}
    data_edges = [edge for edge in edges if edge["role"] in INPUT_ROLES and edge["from"] in ids and edge["to"] in ids]
    out_deg = {step_id: 0 for step_id in ids}
    in_deg = {step_id: 0 for step_id in ids}
    for edge in data_edges:
        out_deg[edge["from"]] += 1
        in_deg[edge["to"]] += 1
    kind_of = {step["id"]: step["kind"] for step in steps}

    results: list[dict[str, Any]] = []

    # 1 入口唯一：没有入边的步骤必须是 extract；非 extract 必须有入边
    offenders: list[str] = []
    for step in steps:
        step_id = step["id"]
        if in_deg[step_id] == 0 and step["kind"] != KIND_EXTRACT:
            offenders.append(f"{step_id} 无入边")
        elif in_deg[step_id] > 0 and step["kind"] == KIND_EXTRACT:
            offenders.append(f"{step_id} 是 extract 但有入边")
    results.append({"name": CHECK_NAMES[0], "ok": not offenders, "detail": "，".join(offenders)})

    # 2 出口唯一：恰好一个没有出边的 load 步骤
    exits = [step_id for step_id in ids if out_deg[step_id] == 0]
    if len(exits) != 1:
        detail = f"发现 {len(exits)} 个出口：{'、'.join(sorted(exits))}" if exits else "没有出口"
        results.append({"name": CHECK_NAMES[1], "ok": False, "detail": detail})
    elif kind_of[exits[0]] != KIND_LOAD:
        results.append({"name": CHECK_NAMES[1], "ok": False, "detail": f"出口 {exits[0]} 不是 load 步骤"})
    else:
        results.append({"name": CHECK_NAMES[1], "ok": True, "detail": ""})

    # 3 最长链 ≤ max_chain
    order, cyclic = _topological_order(steps, edges)
    if cyclic:
        chain_len = 0
        results.append(
            {
                "name": CHECK_NAMES[2],
                "ok": False,
                "detail": f"流程存在环：{' → '.join(cyclic)}",
            }
        )
    else:
        chain_len, _path = _chain_length(steps, edges)
        max_chain = int(head.get("max_chain") or 5)
        if chain_len > max_chain:
            results.append(
                {
                    "name": CHECK_NAMES[2],
                    "ok": False,
                    "detail": f"最长链 {chain_len} 级，超过上限 {max_chain}",
                }
            )
        else:
            results.append({"name": CHECK_NAMES[2], "ok": True, "detail": ""})

    # 4 入边条数：有数据来源的步骤至少 1 条 stream 入边
    offenders = []
    for step in steps:
        if step["kind"] == KIND_EXTRACT:
            continue
        if not any(item["role"] == ROLE_STREAM for item in derived.get(step["id"], [])):
            offenders.append(f"{step['id']} 没有 stream 入边")
    results.append({"name": CHECK_NAMES[3], "ok": not offenders, "detail": "，".join(offenders)})

    # 5 io_contract 与模型包对账
    problems: list[str] = []
    # 5.0 load 必须有 transform（模型）祖先：`write.mapping` 的方向是「模型输出字段 → 目标列」，
    # 没有模型就没有可映射的输出字段。派工层 `placement.py` 会以 `no_operators` 拒绝这类计划，
    # 这里提前在校验阶段拦住，避免「校验通过、派工失败」的两侧口径不一致。
    for step in steps:
        if step["kind"] != KIND_LOAD:
            continue
        seen: set[str] = set()
        pending = [item["from"] for item in derived.get(step["id"], [])]
        found = False
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            if kind_of.get(current) == KIND_TRANSFORM:
                found = True
                break
            pending.extend(item["from"] for item in derived.get(current, []))
        if not found:
            problems.append(f"{step['id']} 没有 transform 祖先（write.mapping 需要模型输出字段）")
    for step in steps:
        step_id = step["id"]
        read = step.get("read")
        write = step.get("write")
        if isinstance(read, dict) and read.get("ds_id"):
            if not await _ds_exists(source, read["ds_id"]):
                problems.append(f"{step_id} 的读数据源 {read['ds_id']} 不存在")
        if isinstance(write, dict) and write.get("ds_id"):
            if not await _ds_exists(source, write["ds_id"]):
                problems.append(f"{step_id} 的写数据源 {write['ds_id']} 不存在")
        error, manifest = await _package_info(source, step.get("model_ref"))
        if error:
            problems.append(f"{step_id} 的{error}")
            continue
        if manifest is None:
            if step["kind"] == KIND_TRANSFORM:
                problems.append(f"{step_id} 缺少 model_ref")
            continue
        io_contract = manifest.get("io_contract")
        if not isinstance(io_contract, dict):
            continue
        if step["kind"] == KIND_EXTRACT and isinstance(read, dict):
            entry = _contract_side(io_contract, "entry")
            if entry:
                projection = set(_select_columns(read.get("sql") or ""))
                if not projection:
                    columns = await _table_columns(source, read["ds_id"], read["table"])
                    projection = set(columns or ())
                if projection:
                    missing = sorted(entry - projection)
                    if missing:
                        problems.append(f"{step_id} 的 read 缺 {'、'.join(missing)}")
        if step["kind"] == KIND_LOAD and isinstance(write, dict):
            exit_fields = _contract_side(io_contract, "exit")
            mapping = write.get("mapping") or {}
            if exit_fields:
                missing = sorted(exit_fields - set(mapping.keys()))
                if missing:
                    problems.append(f"{step_id} 的 write.mapping 缺 {'、'.join(missing)}")
            targets = await _table_columns(source, write["ds_id"], write["table"])
            if targets:
                unknown = sorted({value for value in mapping.values()} - targets)
                if unknown:
                    problems.append(f"{step_id} 的 write.mapping 指向不存在的列 {'、'.join(unknown)}")
    results.append({"name": CHECK_NAMES[4], "ok": not problems, "detail": "，".join(problems)})

    # 6 分片数与分片键互斥（仅 load）
    problems = []
    for step in steps:
        if step["kind"] != KIND_LOAD:
            continue
        write = step.get("write") or {}
        shards = int(write.get(SHARDS_KEY) or 1)
        if not 1 <= shards <= MAX_SHARDS:
            problems.append(f"{step['id']} 的 shards 不在 1..{MAX_SHARDS}")
            continue
        if shards <= 1:
            continue
        match_keys = write.get("match_keys") or []
        if not match_keys:
            problems.append(f"{step['id']} 的 shards={shards}，但没有声明分片键")
            continue
        targets = set((write.get("mapping") or {}).values())
        unknown = [key for key in match_keys if key not in targets]
        if unknown:
            problems.append(f"{step['id']} 的分片键 {'、'.join(unknown)} 不在 write.mapping 的目标列里")
    results.append({"name": CHECK_NAMES[5], "ok": not problems, "detail": "，".join(problems)})

    # 7 源区间互不重叠（仅 extract）
    problems = []
    for step in steps:
        if step["kind"] != KIND_EXTRACT:
            continue
        read = step.get("read") or {}
        parallelism = int(read.get(PARALLELISM_KEY) or 1)
        if not 1 <= parallelism <= MAX_PARALLELISM:
            problems.append(f"{step['id']} 的 parallelism 不在 1..{MAX_PARALLELISM}")
            continue
        if parallelism <= 1:
            continue
        partitions = read.get("partitions")
        if not isinstance(partitions, list) or len(partitions) != parallelism:
            problems.append(f"{step['id']} 声明了 parallelism={parallelism}，但没有给出 {parallelism} 组分片区间")
            continue
        ranges = sorted(([low, high] for low, high in partitions), key=lambda item: (item[0], item[1]))
        for index in range(1, len(ranges)):
            if ranges[index][0] < ranges[index - 1][1]:
                problems.append(f"{step['id']} 的分片区间 {ranges[index - 1]} 与 {ranges[index]} 重叠")
                break
    results.append({"name": CHECK_NAMES[6], "ok": not problems, "detail": "，".join(problems)})

    return {
        "ok": all(item["ok"] for item in results),
        "chain_len": chain_len,
        "checks": results,
    }


async def validate_flow(db: Any, flow_id: str, user: dict[str, Any]) -> dict[str, Any]:
    """`POST /flows/{id}/validate`：只读，不落库。"""
    head = ensure_visible(await fetch_head(db, flow_id), user)
    # 契约 :1586：可见不等于能校验——还须 active 成员 + flow.test（SUPER 直通）。
    perm.assert_space(user, head.get("workspace_id"), "flow", "test")
    draft = await load_draft(db, flow_id)
    return await check_draft(db, head, draft)


# ---- 写入 ---------------------------------------------------------------


async def _insert_children(
    conn: Any,
    flow_id: str,
    steps: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    derived: dict[str, list[dict[str, str]]],
) -> None:
    await conn.execute("DELETE FROM dfc_flow_edge WHERE flow_id = %s", (flow_id,))
    await conn.execute("DELETE FROM dfc_flow_step_input WHERE flow_id = %s", (flow_id,))
    await conn.execute("DELETE FROM dfc_flow_step WHERE flow_id = %s", (flow_id,))
    for step in steps:
        await conn.execute(
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, topic_out, "
            "read_json, write_json, descr, x, y, w, h) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                flow_id,
                step["id"],
                step["name"],
                step["kind"],
                step["model_ref"],
                step["topic_out"],
                _json_dump(step["read"]),
                _json_dump(step["write"]),
                step["descr"],
                step["x"],
                step["y"],
                step["w"],
                step["h"],
            ),
        )
    for step_id, inputs in derived.items():
        for item in inputs:
            await conn.execute(
                "INSERT INTO dfc_flow_step_input (flow_id, step_id, from_step, role) "
                "VALUES (%s, %s, %s, %s)",
                (flow_id, step_id, item["from"], item["role"]),
            )
    for index, edge in enumerate(edges, start=1):
        await conn.execute(
            "INSERT INTO dfc_flow_edge (flow_id, edge_id, from_step, to_step, role) "
            "VALUES (%s, %s, %s, %s, %s)",
            (flow_id, f"e{index}", edge["from"], edge["to"], edge["role"]),
        )


async def _prepare_body(body: dict[str, Any]) -> dict[str, Any]:
    steps = _normalize_steps(body.get("steps"))
    step_ids = {step["id"] for step in steps}
    edges = _normalize_edges(body.get("edges"), step_ids)
    derived = derive_inputs(steps, edges)
    _check_inputs_consistency(steps, derived)
    _check_stream_inputs(steps, derived)
    _check_acyclic(steps, edges)
    return {"steps": steps, "edges": edges, "derived": derived}


async def _ensure_datasets(source: Any, steps: list[dict[str, Any]]) -> None:
    """保存期只做形状与引用校验：`ds_id` 必须存在（契约 §9.4）。"""
    for step in steps:
        for field in ("read", "write"):
            payload = step.get(field)
            if not isinstance(payload, dict):
                continue
            ds_id = payload.get("ds_id")
            if ds_id and not await _ds_exists(source, ds_id):
                raise _invalid(f"{step['id']} 的{('读' if field == 'read' else '写')}数据源 {ds_id} 不存在")
            if field != "read" or not payload.get(nodata_service.NO_DATA_KEY):
                continue
            # D-100：有限批源 / 不具备可信 idle 观测能力的源，保存即拒绝（契约 §9.4）
            try:
                nodata_service.assert_source_supported(
                    step["id"],
                    payload.get(nodata_service.NO_DATA_KEY),
                    datasource_type=await _ds_type(source, ds_id),
                )
            except nodata_service.NoDataAlertError as exc:
                raise _invalid(str(exc)) from exc


async def save_flow(
    db: Any, flow_id: str, user: dict[str, Any], body: dict[str, Any]
) -> dict[str, Any]:
    """`PUT /flows/{id}`：乐观锁保存，返回新的 draft_revision。"""
    expected = _require_revision(body.get("expected_draft_revision"))
    prepared = await _prepare_body(body)
    steps = prepared["steps"]
    edges = prepared["edges"]
    derived = prepared["derived"]

    row = ensure_visible(await fetch_head(db, flow_id), user, write=True)
    name = row["name"]
    max_chain = int(row.get("max_chain") or 5)
    if body.get("name") is not None:
        name = _text(body["name"], "name", limit=MAX_NAME) or row["name"]
    if body.get("max_chain") is not None:
        raw = body["max_chain"]
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1 or raw > 64:
            raise bad_param("max_chain", "必须是 1..64 的整数")
        max_chain = raw

    async with db.transaction() as conn:
        await _ensure_datasets(conn, steps)
        cursor = await conn.execute(
            "UPDATE dfc_flow SET name = %s, max_chain = %s, status = %s, "
            "draft_revision = draft_revision + 1, updated_at = %s "
            "WHERE id = %s AND draft_revision = %s RETURNING draft_revision",
            (name, max_chain, FLOW_STATUS_DRAFT, timeutil.now(), flow_id, expected),
        )
        updated = await cursor.fetchone()
        if updated is None:
            current = await fetch_head(conn, flow_id)
            if current is None:
                raise _not_found()
            raise ApiError(
                "flow.version_conflict",
                f"流程已被修改（当前 {int(current['draft_revision'])}，你基于 {expected}）",
            )
        await _insert_children(conn, flow_id, steps, edges, derived)
        await audit_service.record_for(
            db, user, "保存流程草稿", flow_id, conn=conn
        )
        head = await fetch_head(conn, flow_id)
    draft = await load_draft(db, flow_id)
    payload = head_payload(head or row)
    payload["steps"] = draft["steps"]
    payload["edges"] = draft["edges"]
    return payload


async def create_flow(db: Any, user: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """新建流程（当前契约没有创建路由，供初始化脚本与测试造数复用）。"""
    flow_id = payload.get("id")
    if not isinstance(flow_id, str) or not flow_id.strip():
        raise bad_param("id", "不能为空")
    flow_id = flow_id.strip()
    name = _text(payload.get("name"), "name", limit=MAX_NAME) or flow_id
    owner = payload.get("owner") or _account(user)
    # 归属必须显式给出：没有默认空间兜底，业务分类必须存在且属于同一空间
    workspace_id = asset_category.require_workspace_id(payload)
    await workspace_scope.assert_member(db, user, workspace_id, write=True)
    category_id = await asset_category.category_of(
        db, workspace_id, payload.get(asset_category.FIELD), required=True
    )
    prepared = await _prepare_body(payload)
    steps = prepared["steps"]
    edges = prepared["edges"]
    derived = prepared["derived"]
    timestamp = timeutil.now()
    # D-090：新流程的保留期取「在线设置」（默认 60 分钟 / 30 GiB），不再把 30 写死在 INSERT 里。
    # 设置缺行时 setting.get_int 回落到 SETTING_DEFAULTS，与 0045 的列默认值同一口径；
    # 读设置走 db（连接池）而不是事务内的 conn —— 这里只是取缺省，不需要和插入同快照。
    retention_age_min = await setting_service.get_int(db, "retention_age_min")
    retention_bytes_gb = await setting_service.get_int(db, "retention_bytes_gb")
    async with db.transaction() as conn:
        existing = await fetch_head(conn, flow_id)
        if existing is not None:
            raise bad_param("id", "流程已存在")
        await _ensure_datasets(conn, steps)
        await conn.execute(
            "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron, "
            "retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
            " workspace_id, category_id) "
            "VALUES (%s, %s, %s, NULL, 1, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                flow_id,
                name,
                FLOW_STATUS_DRAFT,
                payload.get("cron"),
                retention_age_min,
                retention_bytes_gb,
                int(payload.get("max_chain") or 5),
                owner,
                timestamp,
                timestamp,
                workspace_id,
                category_id,
            ),
        )
        await _insert_children(conn, flow_id, steps, edges, derived)
        await audit_service.record_for(db, user, "新建流程", flow_id, conn=conn)
    return await get_flow(db, flow_id, user)