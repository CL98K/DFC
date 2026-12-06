"""published 模型的对外安全契约投影（契约 §9.3 `docs/design/接口契约.md:896`、`:900`、`:930`）。

非成员（有 `model` 模块访问权但**不是**模型所属空间成员）只看「共享分类当前
`shared=true` + 版本已发布且当前允许新引用」的模型，而且拿到的必须是本节定义的
**恰好 10 键**白名单：

    {id, name, desc, workspace_id, category_id, version, status,
     input_spec, output_spec, contract_hash}

投影只从**不可变发布快照**（`dfc_asset_snapshot.snapshot_json`）里取输入/输出声明，
绝不读当前草稿，所以发布后改画布不会改变共享视图；`status` 恒为 `"published"`，
`version` 是确切已发布版本。

`contract_hash` 是 `{schema_version:1, asset_id, version, input_spec, output_spec}` 的
RFC 8785 JCS 规范化 UTF-8 字节的 SHA-256（小写 hex）。它是**发布时持久化**的列值
（`dfc_model_version.contract_hash` / `dfc_operator_version.contract_hash`）：发布路径
写入，读路径直取，二者调用同一个 `public_contract_hash`。历史行（加列前发布的版本）
`contract_hash IS NULL`，由读路径按**同一算法**回填一次并留审计（`backfill_contract_hash`），
`WHERE contract_hash IS NULL` 保证并发下只有一次写入——不存在第二套算法，也不存在
「读的时候现算」与「库里存的值」两个可能对不上的来源。
"""

from __future__ import annotations

import json
import re
from typing import Any

from dfc.common import jsonx
from dfc.services.model import io_tree
from dfc.services.auth import audit as audit_service

#: 共享非成员 DTO 的**精确**键集合（契约 §9.3 `:896`）。多一个键都是泄露：owner、
#: 草稿/最近构建、图、节点 spec、内部依赖、源码、样本、快照、包引用、构建指纹、
#: 发布 operation、revision 一律不出现。
SHARED_MODEL_KEYS = (
    "id",
    "name",
    "desc",
    "workspace_id",
    "category_id",
    "version",
    "status",
    "input_spec",
    "output_spec",
    "contract_hash",
)

#: 对外字段声明只保留「字段名 + 类型 + 是否可为空」：`samples` / 数据默认值 /
#: 数据源键都属于内部实现，不能出现在共享契约里（契约 §9.3 `:896`）。
PUBLIC_FIELD_KEYS = ("name", "type", "nullable")

#: `contract_hash` 的形态：64 位小写 hex（与 `base.sql`/`delta.sql` 的 CHECK 同口径）。
CONTRACT_HASH_RE = re.compile(r"\A[0-9a-f]{64}\Z")

_SNAPSHOT_IO_SQL = (
    "SELECT v.model_id, v.version, v.promoted_at, v.contract_hash, s.snapshot_json"
    "  FROM dfc_model_version v"
    "  JOIN dfc_asset_snapshot s ON s.snapshot_id = v.snapshot_id"
    " WHERE v.model_id = ANY(%s)"
    "   AND v.status = 'published'"
    # `published` 但没有 `promoted_at` 的历史行是构建成功（读侧归一化成 built），
    # 与 `publish._version_status` 同一口径：不是「当前允许新引用」的已发布版本。
    "   AND v.promoted_at IS NOT NULL"
    " ORDER BY v.model_id,"
    "          NULLIF(regexp_replace(v.version, '\\D', '', 'g'), '')::int DESC,"
    "          v.version DESC"
)


def _object(raw: Any) -> dict[str, Any]:
    """jsonb 列可能是 dict（驱动已解码）或 str（导出/历史行），统一成 dict。"""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}
    return {}


def public_fields(spec: Any) -> list[dict[str, Any]]:
    """把节点/算子声明的字段列表收成对外安全的 `[{name,type,nullable}]`。

    只认 `fields`（当前形状）与历史快照的 `out`；不认识的键（样本、数据源、
    默认值……）直接丢掉，避免「先取全量再前端隐藏」。
    """
    if not isinstance(spec, dict):
        return []
    fields = spec.get("fields")
    if not isinstance(fields, list):
        fields = spec.get("out")
    if not isinstance(fields, list):
        return []
    out: list[dict[str, Any]] = []
    for item in fields:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            continue
        field: dict[str, Any] = {"name": item["name"]}
        if isinstance(item.get("type"), str):
            field["type"] = item["type"]
        if isinstance(item.get("nullable"), bool):
            field["nullable"] = item["nullable"]
        out.append(field)
    return out


def public_contract_hash(
    asset_id: str,
    version: str,
    input_spec: dict[str, Any],
    output_spec: dict[str, Any],
) -> str:
    """共享契约哈希：JCS 规范化后的 SHA-256（小写 hex，契约 §9.3 `:896`）。

    `version` 取 DTO 里给客户看的字符串形态（模型 `"v3"`、算子 `"2"`），保证哈希
    和响应里的 `version` 一一对应；`asset_id` 就是 `id`。
    """
    return jsonx.canonical_digest(
        {
            "schema_version": 1,
            "asset_id": str(asset_id),
            "version": str(version),
            "input_spec": input_spec,
            "output_spec": output_spec,
        }
    )


def stored_contract_hash(row: dict[str, Any]) -> str | None:
    """版本行上已持久化的契约摘要；缺失或形状不合法都算「尚未持久化」。

    形状校验不是装饰：列上虽有 CHECK，但历史导出/测试夹具可能绕过约束写入脏值，
    这时宁可回填也不把脏值当契约发给消费者。
    """
    value = row.get("contract_hash")
    if isinstance(value, str) and CONTRACT_HASH_RE.match(value):
        return value
    return None


def contract_hash_from_snapshot(asset_id: str, version: str, snapshot: dict[str, Any]) -> str:
    """按发布快照里冻结的输入/输出声明算契约摘要（发布写入与历史回填同一入口）。"""
    input_spec, output_spec = _io_specs(snapshot)
    return public_contract_hash(asset_id, version, input_spec, output_spec)


def contract_hash_from_row(asset_id: str, version: str, row: dict[str, Any]) -> str | None:
    """从 `dfc_asset_snapshot` 行算契约摘要；行缺失/空快照返回 `None`。"""
    snapshot = _object(row.get("snapshot_json")) if row else {}
    if not snapshot:
        return None
    return contract_hash_from_snapshot(asset_id, version, snapshot)


#: 回填目标：资产类型 → (表, 资产 id 列, 审计动作)。审计文案是常量，避免各处自造。
_BACKFILL_TARGETS: dict[str, tuple[str, str, str]] = {
    "model": ("dfc_model_version", "model_id", "回填模型版本合同摘要"),
    "operator": ("dfc_operator_version", "op", "回填算子版本合同摘要"),
}


async def _rowcount(source: Any, sql: str, params: tuple) -> int:
    """`Database.execute` 返回行数，psycopg 连接返回游标；两种都归一成行数。"""
    result = await source.execute(sql, params)
    if isinstance(result, int):
        return result
    return int(getattr(result, "rowcount", 0) or 0)


async def backfill_contract_hash(
    db: Any,
    *,
    user: dict[str, Any] | None,
    asset_kind: str,
    asset_id: str,
    version: Any,
    value: str,
    ip: str | None = None,
) -> bool:
    """历史行首次读取时按同一算法回填一次，并留审计。

    `WHERE contract_hash IS NULL` 是并发安全闸门：并发读同时回填时只有一条 UPDATE
    命中，其余 0 行、不重复审计。审计与 UPDATE 同事务，要么都在要么都不在。
    没有 `user`（系统内部读、无请求身份）时只算不写——审计必须有人。
    """
    if user is None:
        return False
    table, id_column, action = _BACKFILL_TARGETS[str(asset_kind)]
    sql = (
        f"UPDATE {table} SET contract_hash = %s"
        f" WHERE {id_column} = %s AND version = %s AND contract_hash IS NULL"
    )
    params = (str(value), str(asset_id), version)
    target = f"{asset_id}@{version}"
    if hasattr(db, "transaction"):
        async with db.transaction() as conn:
            updated = await _rowcount(conn, sql, params)
            if updated:
                await audit_service.record_for(
                    db=None, user=user, action=action, target=target, ip=ip, conn=conn
                )
        return bool(updated)
    updated = await _rowcount(db, sql, params)
    if updated:
        await audit_service.record_for(db=db, user=user, action=action, target=target, ip=ip)
    return bool(updated)


async def _retain_model_hashes(
    db: Any,
    pending: list[tuple[dict[str, Any], dict[str, Any], str]],
    *,
    user: dict[str, Any] | None,
    ip: str | None = None,
) -> None:
    """`pending` = [(head, 版本行, 该行缺失的摘要)]，逐条尝试回填。"""
    if user is None:
        return
    for head, row, value in pending:
        await backfill_contract_hash(
            db,
            user=user,
            asset_kind="model",
            asset_id=str(head["id"]),
            version=str(row["version"]),
            value=value,
            ip=ip,
        )



async def shared_categories(db: Any) -> set[tuple[str, str]]:
    """当前 `shared=true` 的分类，返回 `{(workspace_id, category_id)}`。

    方向约束（shared 只对 model/operator 开放）由分类写路径保证，这里只信列值。
    """
    rows = await db.fetch_all(
        "SELECT workspace_id, id FROM dfc_asset_classification WHERE shared = TRUE"
    )
    return {(str(row["workspace_id"]), str(row["id"])) for row in rows}


def _pair(row: dict[str, Any]) -> tuple[str, str]:
    return (str(row.get("workspace_id") or ""), str(row.get("category_id") or ""))


def _project(spec: dict[str, Any]) -> dict[str, Any]:
    """节点 spec → 共享投影：**只出 structure，不出 mapping/samples/内部列属性**（契约 :957）。

    `structure` 由 `io_tree.public_structure` 递归剔除 `business_name/key/index/default`
    与 `samples`；`fields` 是 table 结构顶层列的**派生只读视图**（沿用旧读法，不是
    存储字段），json 结构没有可用列名时留空——调用方要读树就读 `structure`。

    历史快照只有旧 `fields`/`out` 声明时按旧口径投影并给 `structure: null`：
    已发布版本不因为新合同上线而丢掉形状（不提升、不补树）。
    """
    structure = io_tree.public_structure(spec.get("structure"))
    if structure is None:
        return {"structure": None, "fields": public_fields(spec)}
    fields: list[dict[str, Any]] = []
    if structure.get("kind") == "table":
        for item in structure.get("fields") or []:
            if isinstance(item, dict):
                fields.append(
                    {key: item[key] for key in ("name", "type", "nullable") if key in item}
                )
    return {"structure": structure, "fields": fields}


def _io_specs(snapshot: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """从发布快照取**输入声明**与**输出声明**（只留对外形状）。

    快照节点条目的 `spec` 是发布瞬间冻结的节点 spec：当前合同是 `input` 声明
    `{structure, mapping, samples?}`、`output` 声明 `{structure, mapping}`；历史快照
    可能是 `{fields}`/`out`。投影口径见 `_project`，`mapping` 与 `samples` 永远不进共享契约。
    """
    empty = {"structure": None, "fields": []}
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list):
        return dict(empty), dict(empty)

    def one_of(node_type: str, saved_key: str) -> dict[str, Any]:
        for node in nodes:
            if not isinstance(node, dict) or node.get("node_type") != node_type:
                continue
            spec = node.get("spec")
            if isinstance(spec, dict):
                projected = _project(spec)
                if projected["structure"] is not None or projected["fields"]:
                    return projected
            saved = node.get(saved_key)
            if isinstance(saved, dict):
                projected = _project(saved)
                if projected["structure"] is not None or projected["fields"]:
                    return projected
            # 找到节点就算数：显式空声明也是合法声明
            return dict(empty)
        return dict(empty)

    return one_of("input", "input_schema"), one_of("output", "output_schema")


def _payload(head: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    """单个已发布版本的共享 DTO（列表 / 详情 / 版本历史共用这一个函数）。"""
    snapshot = _object(row.get("snapshot_json"))
    input_spec, output_spec = _io_specs(snapshot)
    version = str(row["version"])
    header = snapshot.get("header")
    header = header if isinstance(header, dict) else {}
    name = header.get("name")
    desc = header.get("desc")
    asset_id = str(head["id"])
    return {
        "id": asset_id,
        "name": name if isinstance(name, str) else str(head.get("name") or ""),
        "desc": desc if isinstance(desc, str) else head.get("descr"),
        "workspace_id": head.get("workspace_id"),
        "category_id": head.get("category_id"),
        "version": version,
        "status": "published",
        "input_spec": input_spec,
        "output_spec": output_spec,
        "contract_hash": stored_contract_hash(row)
        or public_contract_hash(asset_id, version, input_spec, output_spec),
    }


async def _published_rows(db: Any, model_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    if not model_ids:
        return grouped
    rows = await db.fetch_all(_SNAPSHOT_IO_SQL, (model_ids,))
    for row in rows:
        grouped.setdefault(str(row["model_id"]), []).append(row)
    return grouped


def _pick(head: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    """优先线上指针 `current_version`，否则版本号最大的已发布版本。"""
    current = head.get("current_version")
    for row in rows:
        if current is not None and str(row["version"]) == str(current):
            return row
    return rows[0]


async def shared_model_payloads(
    db: Any,
    heads: list[dict[str, Any]],
    pairs: set[tuple[str, str]] | None = None,
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, dict[str, Any]]:
    """给定模型头，返回「可被非成员共享读」的 `{model_id: 10 键 DTO}`。

    同时成立才出现：分类当前 `shared=true`、存在 `status='published'` 且带
    `promoted_at` 的版本、该版本有发布快照。任一不成立就当作不存在（调用方据此
    404 / 列表不出现），不泄露存在性。

    `user` 给定时，历史行（`contract_hash IS NULL`）会在本次读里按同一算法回填
    一次并留审计；不给就只读（不产生「无主」审计）。
    """
    if pairs is None:
        pairs = await shared_categories(db)
    candidates = [head for head in heads if _pair(head) in pairs]
    if not candidates:
        return {}
    grouped = await _published_rows(db, sorted({str(head["id"]) for head in candidates}))
    out: dict[str, dict[str, Any]] = {}
    pending: list[tuple[dict[str, Any], dict[str, Any], str]] = []
    for head in candidates:
        rows = grouped.get(str(head["id"]))
        if not rows:
            continue
        chosen = _pick(head, rows)
        payload = _payload(head, chosen)
        out[str(head["id"])] = payload
        if stored_contract_hash(chosen) is None:
            pending.append((head, chosen, str(payload["contract_hash"])))
    await _retain_model_hashes(db, pending, user=user, ip=ip)
    return out


async def shared_model_versions(
    db: Any,
    head: dict[str, Any],
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
) -> list[dict[str, Any]]:
    """非成员可看的版本历史：只列当前允许新引用的已发布版本，逐项同一 10 键投影。"""
    pairs = await shared_categories(db)
    if _pair(head) not in pairs:
        return []
    rows = (await _published_rows(db, [str(head["id"])])).get(str(head["id"]), [])
    payloads = [_payload(head, row) for row in rows]
    pending = [
        (head, row, str(payload["contract_hash"]))
        for row, payload in zip(rows, payloads)
        if stored_contract_hash(row) is None
    ]
    await _retain_model_hashes(db, pending, user=user, ip=ip)
    return payloads


async def shared_model_version(
    db: Any,
    head: dict[str, Any],
    version: str,
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any] | None:
    """单个已发布版本的共享投影（版本详情/快照入口用）。

    只有「分类当前 shared + 该版本 `published` 且已上线 + 有发布快照」才返回
    10 键投影；否则 `None`，调用方统一回 404——不可共享的版本不能被猜版本号探到。
    """
    pairs = await shared_categories(db)
    if _pair(head) not in pairs:
        return None
    rows = (await _published_rows(db, [str(head["id"])])).get(str(head["id"]), [])
    for row in rows:
        if str(row["version"]) != str(version):
            continue
        payload = _payload(head, row)
        if stored_contract_hash(row) is None:
            await _retain_model_hashes(
                db, [(head, row, str(payload["contract_hash"]))], user=user, ip=ip
            )
        return payload
    return None
