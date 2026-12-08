"""流程发布域服务：release 冻结、release 列表、发布期布局模拟、下线、手动触发受理。

本模块是 `dfc_flow_release`、`dfc_execution`、`dfc_exec_step` 在流程域内的唯一写入点
（handler 只允许调用这里，不允许自己拼 SQL）；读 `dfc_flow`/`dfc_flow_step`/
`dfc_flow_edge`/`dfc_datasource`/`dfc_model`/`dfc_package` 以组装快照。

口径要点（`docs/design/接口契约.md` §9.4 / §6.1 / §5.3）：
- release 号只递增整数段：`MAX(CAST(SUBSTR(release,2) AS INTEGER)) + 1`
  （旧 DEMO 用 `release.lstrip("v").split(".")` 解包，`"v12"` 必然 500，见 §10 第 1 条）。
- 发布在同一个事务里锁住 `draft_revision`、校验、冻结快照、写 release 行，
  不在事务外重新取草稿；老 release 生成后不可变。
- `run_id` 标识冻结发布，不是一次运行编号；每次触发编号是 `execution_id`，
  也不能当执行幂等键（执行幂等由 `Idempotency-Key` 承担）。
- 发布期 layout 是纯计算：不读源库、不读 broker、不落执行记录。
"""

from __future__ import annotations

import json
import re
from typing import Any

from dfc.build.lookup_bindings import resource_problem
from dfc.common import ids, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit as audit_service
from dfc.services.exec import eval_context as eval_context_service
from dfc.services.flow import flow as flow_service
from dfc.services.flow import nodata as nodata_service
from dfc.services.node import node as node_service
from dfc.services.workspace import guard as reference_guard

__all__ = [
    "SNAPSHOT_VERSION",
    "RELEASE_PREFIX",
    "request_release",
    "list_releases",
    "release_layout",
    "request_offline",
    "request_run",
]

#: 快照结构版本（架构 §5.6/§5.7 的冻结形状）
SNAPSHOT_VERSION = 1
#: release 号前缀与格式（`v12`）
RELEASE_PREFIX = "v"
RELEASE_RE = re.compile(r"^v([1-9][0-9]*)$")
#: 快照里 step 角色映射已在 flow 服务定义（extract→source、transform→transform、load→sink）
SNAPSHOT_ROLE = flow_service.SNAPSHOT_ROLE
KIND_EXTRACT = flow_service.KIND_EXTRACT
KIND_LOAD = flow_service.KIND_LOAD
ROLE_STREAM = flow_service.ROLE_STREAM
ROLE_TABLE = flow_service.ROLE_TABLE
#: 节点容量样本有效期（与节点域一致：180 秒）
SAMPLE_TTL_SECONDS = 180
#: 发布期模拟里每种边命中的规则名（前端做图例，不能是自由文本）
REASON_INTRINSIC = "intrinsic"
REASON_FIT = "fit"
REASON_SPLIT = "split"


# --------------------------------------------------------------------------- #
# 连接适配（Database 与事务连接都可用）
# --------------------------------------------------------------------------- #
async def _row(source: Any, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    if hasattr(source, "fetch_one"):
        return await source.fetch_one(sql, params)
    cursor = await source.execute(sql, params)
    return await cursor.fetchone()


async def _rows(source: Any, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    if hasattr(source, "fetch_all"):
        return list(await source.fetch_all(sql, params))
    cursor = await source.execute(sql, params)
    return list(await cursor.fetchall())


def _json_load(text: Any) -> Any:
    if not text:
        return None
    try:
        return flow_service._json_load(text)  # 复用同一套 json 口径
    except Exception:  # noqa: BLE001 - 快照损坏按空处理，由调用方决定
        return None


async def _next_release(conn: Any, flow_id: str, current: str | None) -> str:
    """`MAX(CAST(SUBSTR(release,2) AS INTEGER)) + 1`；解析不了 → 409 flow.invalid_release。"""
    highest = 0
    rows = await _rows(conn, "SELECT release FROM dfc_flow_release WHERE flow_id = %s", (flow_id,))
    for row in rows:
        text = str(row.get("release") or "")
        match = RELEASE_RE.match(text)
        if match is None:
            raise ApiError("flow.invalid_release", f"现有 release 号 {text} 无法解析")
        highest = max(highest, int(match.group(1)))
    if current:
        match = RELEASE_RE.match(str(current))
        if match is None:
            raise ApiError("flow.invalid_release", f"现有 release 号 {current} 无法解析")
        highest = max(highest, int(match.group(1)))
    return f"{RELEASE_PREFIX}{highest + 1}"


async def _package_row(conn: Any, model_ref: str | None) -> dict[str, Any] | None:
    if not model_ref or "@" not in str(model_ref):
        return None
    model_id, _, version = str(model_ref).partition("@")
    return await _row(
        conn,
        "SELECT model_id, version, status, package_ref, manifest_json, fp_source, fp_package, fp_env "
        "FROM dfc_package WHERE model_id = %s AND version = %s",
        (model_id.strip(), version.strip()),
    )


def _lookup_resources(step_id: str, package: dict[str, Any] | None) -> list[dict[str, Any]]:
    """把 step 冻结包 manifest 的八键 lookup 绑定投影成 flow 快照 `resources` 的九键。

    九键 = `step_id` + 八键；同一 step 的重复/歧义/缺项由 `resource_problem` 在汇总处拒。
    包 manifest 读不出来就拒绝（不能当成「没有 lookup」——那等于静默取消维表）。
    """
    if not package or not package.get("manifest_json"):
        return []
    try:
        manifest = json.loads(package["manifest_json"])
    except (TypeError, ValueError):
        raise ApiError("flow.invalid_release", f"step {step_id} 的冻结包 manifest 不是合法 JSON")
    raw = (manifest or {}).get("lookup_bindings") or []
    if not isinstance(raw, list):
        raise ApiError(
            "flow.invalid_release", f"step {step_id} 的冻结包 lookup_bindings 不是数组"
        )
    out: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            raise ApiError(
                "flow.invalid_release", f"step {step_id} 的冻结包 lookup_bindings 项不是对象"
            )
        row = dict(item)
        row["step_id"] = step_id
        out.append(row)
    return out


async def _frozen_source_material(conn: Any, read: Any) -> dict[str, Any]:
    """冻结源资格材料（架构 §5.3.1）：类型 + 读取模式 + 可信空轮询能力。

    只在**发布建快照**这一刻读 `dfc_datasource.type`——这正是「配置随发布版本冻结」
    的语义；运行期一律读这份冻结值，不回查当前数据源类型。查不到数据源行、类型为空
    或未知 → 返回空材料，由运行期按 `frozen_material_missing` 明确拒绝，绝不在这里
    猜成 Kafka，也不生成永久 unknown 的监测计划。
    """
    if not isinstance(read, dict):
        return {}
    ds_id = str(read.get("ds_id") or "").strip()
    if not ds_id:
        return {}
    row = await _row(conn, "SELECT type FROM dfc_datasource WHERE id = %s", (ds_id,))
    return nodata_service.frozen_source_material((row or {}).get("type"))


def _topic_template(run_id: str, step_id: str) -> str:
    """冻结 topic 模板：`dfc.<run_id>.<execution_id>.<step_id>`（执行期替换 execution_id）。"""
    return f"dfc.{run_id}.{{execution_id}}.{step_id}"


async def _build_snapshot(
    conn: Any, head: dict[str, Any], draft: dict[str, Any], release: str
) -> dict[str, Any]:
    """按架构 §5.6/§5.7 冻结当前草稿：拓扑 + 每个 step 的 package 身份与指纹。"""
    run_id = ids.new_id("run_")
    nodes: list[dict[str, Any]] = []
    # D2：flow 快照根的 `resources` 只从「本 step 冻结包 manifest 的 lookup_bindings」来，
    # 构建期不回查模型草稿或资源 current（契约 §5.7.1）。这里先收集，最后统一校验/排序。
    resources: list[dict[str, Any]] = []
    for step in draft["steps"]:
        kind = step["kind"]
        node: dict[str, Any] = {
            "step_id": step["id"],
            "name": step["name"],
            "kind": kind,
            "role": SNAPSHOT_ROLE[kind],
            "model_ref": step.get("model_ref"),
            "inputs": [{"from": item["from"], "role": item["role"]} for item in step.get("inputs") or []],
            "topic_out": None,
            "read": None,
            "write": None,
            "parallelism": step.get("parallelism"),
            "shards": step.get("shards"),
        }
        if kind == KIND_EXTRACT:
            node["read"] = step.get("read")
            node["topic_out"] = _topic_template(run_id, step["id"])
            # 冻结监测资格材料：运行期据此判定「源无数据」是否有资格监测，
            # 当前数据源之后被编辑不改旧执行的资格（材料本身已在快照里）。
            node.update(await _frozen_source_material(conn, step.get("read")))
        elif kind == flow_service.KIND_LOAD:
            node["write"] = step.get("write")
        else:
            node["topic_out"] = _topic_template(run_id, step["id"])
        package = await _package_row(conn, step.get("model_ref"))
        node["package_id"] = (package or {}).get("package_ref")
        node["package_ref"] = (package or {}).get("package_ref")
        node["package_status"] = (package or {}).get("status")
        node["fp_source"] = (package or {}).get("fp_source")
        node["fp_package"] = (package or {}).get("fp_package")
        node["fp_env"] = (package or {}).get("fp_env")
        nodes.append(node)
        if kind == flow_service.KIND_TRANSFORM:
            resources.extend(_lookup_resources(step["id"], package))

    edges: list[dict[str, Any]] = [
        {"from": edge["from"], "to": edge["to"], "role": edge["role"]}
        for edge in draft["edges"]
    ]
    pairs = [[edge["from"], edge["to"]] for edge in edges]

    # §5.7.1：根 resources 按 (step_id, base, table) 的 UTF-8 字节序排序并纳入 content_hash；
    # 缺键/重复/同 base 多 table 一律拒绝，不做去重或取第一条。
    resources.sort(
        key=lambda item: (
            str(item.get("step_id") or ""),
            str(item.get("base") or ""),
            str(item.get("table") or ""),
        )
    )
    if resources:
        problem = resource_problem(resources)
        if problem is not None:
            raise ApiError("flow.invalid_release", f"lookup 绑定不合（D2）：{problem}")

    return {
        "release_id": release,
        "dag_id": head["id"],
        "version": int(RELEASE_RE.match(release).group(1)) if RELEASE_RE.match(release) else SNAPSHOT_VERSION,
        "snapshot_version": SNAPSHOT_VERSION,
        "run_id": run_id,
        "flow_id": head["id"],
        "flow_name": head["name"],
        "owner": head["owner"],
        "max_chain": int(head.get("max_chain") or 5),
        "nodes": nodes,
        "edges": edges,
        "pairs": pairs,
        "resources": resources,
    }


async def _freeze(
    conn: Any, user: dict[str, Any], flow_id: str, body: dict[str, Any], *, ip: str | None
) -> tuple[str, dict[str, Any], dict[str, Any], dict[str, Any]]:
    """同一事务内：校验草稿版本 → 冻结候选快照 → 写 release 行 → 建 §9.11 发布操作。

    「只受理候选」：**不改流程头 release、不写 promoted_at、不 bump draft_revision、
    不改 dfc_flow.status、不启用 schedule**（契约 §9.4 `:992`/`:1003`）。线上指针
    只由对应 promote CAS 成功落定（§9.11 `:1518`）。
    """
    expected = flow_service._require_revision(body.get("expected_draft_revision"))
    note = body.get("note")
    if note is not None:
        note = flow_service._text(note, "note", limit=flow_service.MAX_DESC, required=False)

    head = flow_service.ensure_visible(await flow_service.fetch_head(conn, flow_id, for_update=True), user)
    if int(head["draft_revision"]) != expected:
        raise ApiError(
            "flow.version_conflict",
            f"流程已被修改（当前 {int(head['draft_revision'])}，你基于 {expected}）",
        )

    draft = await flow_service.load_draft(conn, flow_id)

    report = await flow_service.check_draft(conn, head, draft)
    if not report.get("ok"):
        failures = [f"{item['name']}：{item['detail']}" for item in report.get("checks", []) if not item.get("ok")]
        raise ApiError("flow.not_runnable", "流程校验未通过：" + "；".join(failures))

    release = await _next_release(conn, flow_id, head.get("release"))
    snapshot = await _build_snapshot(conn, head, draft, release)
    # 冻结期复验跨空间引用（A13/P1：按**目标空间**权限判定，架构 :178、契约 :1596）。
    # 引用已固化源资产/精确版本/合约摘要，这里只核对「引用 active + 源未删除 + 版本
    # 存在且契约兼容」，并要求调用者有本空间 flow/publish；不再回看源空间成员与源 read。
    # 同事务、在写 `dfc_flow_release` 之前，失败即整体回滚。
    await reference_guard.assert_references_usable(
        conn,
        user,
        head.get("workspace_id"),
        reference_guard.usages_of_snapshot(snapshot),
        target_module="flow",
        target_action="publish",
    )
    snapshot_json = flow_service._json_dump(snapshot)
    # `dfc_flow_release.created_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时。
    frozen_at = timeutil.utcnow()

    await conn.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, workspace_id, status, owner, snapshot_json, "
        "created_at, note) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (flow_id, release, head["workspace_id"], "running", head["owner"], snapshot_json, frozen_at, note),
    )
    # 同一事务内建 §9.11 发布操作（初始 phase='building'）；`gate` 与 `release` 互不
    # import，延迟 import 避免循环（`gate` 内部会再读一次本函数刚写的 release 行）。
    from dfc.services.publication import gate

    operation = await gate.ensure_flow_operation(conn, user, flow_id, release, write=True)
    await audit_service.record_for(
        db=None, user=user, action="受理流程 release 候选", target=f"{flow_id}/{release}", ip=ip, conn=conn
    )
    return release, head, snapshot, operation


def _candidate_dto(release: str, operation: dict[str, Any]) -> dict[str, Any]:
    """契约 §9.4 `:990` 的候选受理响应 DTO（6 键 + message）。"""
    from dfc.services.publication import gate

    payload = gate.operation_payload(operation)
    operation_id = payload["operation_id"]
    return {
        "release": release,
        "build_status": "succeeded",
        # 候选受理**不写 promoted_at**：为空即表示尚未正式发布（§9.4 `:1003`）。
        "promoted_at": None,
        "publication_operation_id": operation_id,
        "operation_url": f"/api/v1/publication-operations/{operation_id}",
        "snapshot_schema_version": payload["snapshot_schema_version"],
        "message": "候选快照已冻结，待灰度及人工门禁，原线上指针保持不变",
    }


async def request_release(
    conn: Any, user: dict[str, Any], flow_id: str, body: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /flows/{id}/release`：200 候选受理 DTO（契约 §9.4 `:990`）。"""
    release, _head, _snapshot, operation = await _freeze(conn, user, flow_id, body, ip=ip)
    return 200, _candidate_dto(release, operation)


async def list_releases(db: Any, flow_id: str, user: dict[str, Any]) -> list[dict[str, Any]]:
    """`GET /flows/{id}/releases`：`[{release, status, owner, ts, steps}]`。"""
    flow_service.ensure_visible(await flow_service.fetch_head(db, flow_id), user)
    rows = await _rows(
        db,
        "SELECT release, status, owner, snapshot_json, created_at FROM dfc_flow_release "
        "WHERE flow_id = %s ORDER BY created_at DESC, release DESC",
        (flow_id,),
    )
    items: list[dict[str, Any]] = []
    for row in rows:
        snapshot = _json_load(row.get("snapshot_json")) or {}
        steps = snapshot.get("nodes") or []
        items.append(
            {
                "release": row["release"],
                "status": row["status"],
                "owner": row["owner"],
                "ts": timeutil.fmt(row["created_at"]),
                "steps": len(steps),
            }
        )
    return items


# --------------------------------------------------------------------------- #
# 发布期布局模拟（纯计算）
# --------------------------------------------------------------------------- #
def _snapshot_edges(snapshot: dict[str, Any]) -> list[dict[str, str]]:
    edges: list[dict[str, str]] = []
    for edge in snapshot.get("edges") or []:
        if isinstance(edge, dict):
            edges.append({"from": str(edge.get("from")), "to": str(edge.get("to")), "role": str(edge.get("role") or ROLE_STREAM)})
        elif isinstance(edge, (list, tuple)) and len(edge) >= 2:
            edges.append({"from": str(edge[0]), "to": str(edge[1]), "role": ROLE_STREAM})
    return edges


def _components(step_ids: list[str], edges: list[dict[str, str]]) -> list[list[str]]:
    """按 stream 边求弱连通分量：一个 stage 内的 step 是同时驻留的完整进程。"""
    parent = {step_id: step_id for step_id in step_ids}

    def _find(item: str) -> str:
        while parent[item] != item:
            parent[item] = parent[parent[item]]
            item = parent[item]
        return item

    for edge in edges:
        if edge["from"] in parent and edge["to"] in parent:
            left, right = _find(edge["from"]), _find(edge["to"])
            if left != right:
                parent[right] = left

    groups: dict[str, list[str]] = {}
    for step_id in step_ids:
        groups.setdefault(_find(step_id), []).append(step_id)
    return [sorted(members) for members in groups.values()]


def _order_within(step_ids: list[str], edges: list[dict[str, str]]) -> list[str]:
    """stage 内按拓扑序排出常驻顺序（无入边者在前）。"""
    members = set(step_ids)
    indeg = {step_id: 0 for step_id in step_ids}
    children: dict[str, list[str]] = {step_id: [] for step_id in step_ids}
    for edge in edges:
        if edge["from"] in members and edge["to"] in members and edge["from"] != edge["to"]:
            children[edge["from"]].append(edge["to"])
            indeg[edge["to"]] += 1
    ready = sorted([step_id for step_id in step_ids if indeg[step_id] == 0])
    ordered: list[str] = []
    while ready:
        current = ready.pop(0)
        ordered.append(current)
        for child in sorted(children[current]):
            indeg[child] -= 1
            if indeg[child] == 0:
                ready.append(child)
        ready.sort()
    for step_id in step_ids:
        if step_id not in ordered:
            ordered.append(step_id)
    return ordered


def _stamp(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return timeutil.fmt(value)
    except Exception:  # noqa: BLE001 - 非时间值原样透出
        return str(value)


async def release_layout(db: Any, flow_id: str, release: str, user: dict[str, Any]) -> dict[str, Any]:
    """`GET /flows/{id}/releases/{release}/layout`：用冻结快照 + 节点容量样本做发布期模拟。"""
    flow_service.ensure_visible(await flow_service.fetch_head(db, flow_id), user)
    if RELEASE_RE.match(release or "") is None:
        raise ApiError("flow.invalid_release", f"release 号 {release} 无法解析")
    row = await _row(
        db,
        "SELECT release, status, owner, snapshot_json FROM dfc_flow_release "
        "WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    if row is None:
        raise ApiError("flow.release_not_found", "release 不存在")

    snapshot = _json_load(row.get("snapshot_json")) or {}
    nodes_snap = snapshot.get("nodes") or []
    edges = _snapshot_edges(snapshot)
    step_ids = [str(node.get("step_id")) for node in nodes_snap]
    stream_edges = [edge for edge in edges if edge["role"] == ROLE_STREAM]
    table_edges = [edge for edge in edges if edge["role"] == ROLE_TABLE]

    groups = _components(step_ids, stream_edges)
    stage_of: dict[str, str] = {}
    stages: list[dict[str, Any]] = []
    for index, members in enumerate(groups, start=1):
        stage_id = f"stage-{index}"
        ordered = _order_within(members, stream_edges)
        for step_id in ordered:
            stage_of[step_id] = stage_id
        stages.append(
            {
                "stage_id": stage_id,
                "resident_steps": ordered,
                "slots": len(ordered),
                "mem_budget_mb": 0,
                "proposed_nodes": [],
            }
        )

    node_rows = await _rows(db, "SELECT * FROM dfc_node WHERE deleted_at IS NULL ORDER BY id", ())
    # 未释放预留槽位账：state 只有 active/released 两态（0008_runtime_exec.sql:42），
    # 「结果 unknown 未确认释放」仍为 active 行，故按 state='active' 求和槽数。
    reserved_rows = await _rows(
        db,
        "SELECT node_id AS node_id, COALESCE(sum(slots), 0) AS slots"
        " FROM dfc_stage_node_reservation WHERE state = 'active' GROUP BY node_id",
        (),
    )
    reserved_by_node = {
        str(row.get("node_id")): int(row.get("slots") or 0) for row in reserved_rows
    }
    now_utc = timeutil.utcnow()
    candidates: list[dict[str, Any]] = []
    nodes_out: list[dict[str, Any]] = []
    for node_row in node_rows:
        sampled_at = node_row.get("sampled_at")
        # 监控值只在样本新鲜时给出，过期/缺失一律 null；人工配额不依赖样本
        # （契约 §9.6 :1157、§9.10 :1022「监控值未知为null，人工配额不要求CPU或内存样本」）。
        fresh = bool(sampled_at) and (now_utc - sampled_at).total_seconds() <= SAMPLE_TTL_SECONDS
        cpu_logical_cores = node_service.logical_cores_of(node_row)
        # 当前可设置上限只由可信逻辑核心数决定（设计 :1339、:1495、:1503），与采样新鲜度无关。
        quota_cap = node_service.quota_cap_of(node_row)
        quota = int(node_row.get("quota") or 1)
        reserved_slots = reserved_by_node.get(str(node_row.get("id")), 0)
        available_slots = max(0, quota - reserved_slots)
        mem_total = node_row.get("mem_total_mb") if fresh else None
        mem_used = node_row.get("mem_mb") if fresh else None
        free_mb = int(mem_total) - int(mem_used or 0) if mem_total is not None else None
        # 可加入性只看配额余量（设计 :1347-1348）；内存样本缺失不阻止人工配额生效。
        ready = available_slots >= 1
        candidates.append(
            {
                "node": node_row["id"],
                "quota": quota,
                "quota_cap": quota_cap,
                "free_mb": free_mb,
                "ready": ready,
            }
        )
        nodes_out.append(
            {
                "node": node_row["id"],
                "quota": quota,
                "quota_source": node_row.get("quota_source") or "cpu_default",
                "quota_revision": int(node_row.get("quota_revision") or 0),
                "effective_quota": quota,
                "active_reserved_slots": reserved_slots,
                "available_slots": available_slots,
                "cpu_logical_cores": cpu_logical_cores,
                "cpu_cores": cpu_logical_cores,
                "quota_cap": quota_cap,
                "free_mb": free_mb,
                "mem_total_mb": mem_total,
                "sampled_at": _stamp(sampled_at),
                "sample_attempt_at": _stamp(node_row.get("sample_attempt_at")),
                "last_error": node_row.get("last_error"),
                "can_co_host": bool(ready and quota >= 1),
                "steps": [],
            }
        )

    placement: dict[str, str] = {}
    for stage in stages:
        needed = int(stage["slots"])
        for candidate in candidates:
            if not candidate["ready"]:
                continue
            if candidate["quota"] < needed or candidate["quota_cap"] < needed:
                continue
            if candidate["free_mb"] is not None and candidate["free_mb"] < int(stage["mem_budget_mb"]):
                continue
            stage["proposed_nodes"] = [candidate["node"]]
            for step_id in stage["resident_steps"]:
                placement[step_id] = candidate["node"]
            break

    for item in nodes_out:
        item["steps"] = [step_id for step_id in step_ids if placement.get(step_id) == item["node"]]

    edges_out: list[dict[str, Any]] = []
    for edge in edges:
        if edge["role"] == ROLE_TABLE:
            continue
        left, right = placement.get(edge["from"]), placement.get(edge["to"])
        same_node = left is not None and left == right
        if stage_of.get(edge["from"]) == stage_of.get(edge["to"]):
            reason = REASON_INTRINSIC
        elif same_node:
            reason = REASON_FIT
        else:
            reason = REASON_SPLIT
        edges_out.append(
            {"from": edge["from"], "to": edge["to"], "same_node": bool(same_node), "reason": reason}
        )

    node_by_step = {str(node.get("step_id")): node for node in nodes_snap}
    table_barriers: list[dict[str, Any]] = []
    for edge in table_edges:
        upstream = node_by_step.get(edge["from"]) or {}
        identity = upstream.get("package_ref") or upstream.get("package_id") or ""
        table_barriers.append(
            {
                "upstream": edge["from"],
                "downstream": edge["to"],
                "manifest_identity": identity,
                "state": "planned",
            }
        )

    runnable = bool(stages) and all(stage["proposed_nodes"] for stage in stages) and all(
        placement.get(step_id) for step_id in step_ids
    )
    return {
        "release": row["release"],
        "runnable": runnable,
        "nodes": nodes_out,
        "stages": stages,
        "edges": edges_out,
        "table_barriers": table_barriers,
    }


# --------------------------------------------------------------------------- #
# 下线与手动触发
# --------------------------------------------------------------------------- #
async def request_offline(
    conn: Any, user: dict[str, Any], flow_id: str, *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /flows/{id}/offline`：200 `{release, status, message}`；已下线 → 409。"""
    head = flow_service.ensure_visible(await flow_service.fetch_head(conn, flow_id, for_update=True), user, write=True)
    if head["status"] == flow_service.FLOW_STATUS_OFFLINE:
        raise ApiError("flow.already_offline", "流程已经是下线状态")
    release = head.get("release")
    if not release:
        raise ApiError("flow.not_runnable", "流程还没有发布任何 release，不能下线")

    await conn.execute(
        "UPDATE dfc_flow SET status = %s, updated_at = %s WHERE id = %s",
        (flow_service.FLOW_STATUS_OFFLINE, timeutil.now(), flow_id),
    )
    await conn.execute(
        "UPDATE dfc_flow_release SET status = 'offline', offline_at = %s "
        "WHERE flow_id = %s AND release = %s AND status = 'running'",
        (timeutil.now(), flow_id, release),
    )
    await audit_service.record_for(
        db=None, user=user, action="下线流程 release", target=f"{flow_id}/{release}", ip=ip, conn=conn
    )
    return 200, {"release": release, "status": flow_service.FLOW_STATUS_OFFLINE, "message": f"release {release} 已下线"}


def _brief_ts(value: Any) -> str | None:
    """执行起止时刻出参统一走 `timeutil.fmt`（0081 起两列是 TIMESTAMPTZ，裸回会变 str(datetime)）。"""
    if value is None:
        return None
    return timeutil.fmt(value)


def _execution_brief(row: dict[str, Any]) -> dict[str, Any]:
    """执行对象本体（`POST /flows/{id}/run` 的 201 响应）。"""
    return {
        "id": row["id"],
        "flow": row["flow_id"],
        "flow_id": row["flow_id"],
        "release": row["release"],
        "run_id": row["run_id"],
        "status": row["status"],
        "trigger": row["trigger_kind"],
        "trigger_kind": row["trigger_kind"],
        "trigger_label": "手动触发" if row["trigger_kind"] == "manual" else row["trigger_kind"],
        "started_at": _brief_ts(row.get("started_at")),
        "stopped_at": _brief_ts(row.get("stopped_at")),
        "elapsed_ms": int(row.get("elapsed_ms") or 0),
        "blocks_done": int(row.get("blocks_done") or 0),
        "blocks_total": int(row.get("blocks_total") or 0),
        "rows_total": int(row.get("rows_total") or 0),
        "steps_done": int(row.get("steps_done") or 0),
        "steps_total": int(row.get("steps_total") or 0),
        "home_node": row.get("home_node") or "",
        "flow_owner": row.get("flow_owner") or "",
        "trace_id": row.get("trace_id"),
        "parent_id": row.get("parent_id"),
        "parent_trace_id": row.get("parent_trace_id"),
    }


async def resolve_run_target(
    conn: Any, user: dict[str, Any], flow_id: str
) -> dict[str, Any]:
    """解析「当前线上指针」并校验运行门禁，**不写任何表**（读 + 校验）。

    这是 `POST /flows/{id}/run` 与定时调度共用的唯一门禁（`docs/design/接口契约.md:999`、
    §9.11 `:1525`）：交付物是运行所需的 head/release/release 行/快照/nodes，调用方要么
    直接 `request_run` 建执行，要么（定时调度）先看门禁结果、再按 overlap 策略决定是否建。
    判据原样取自 `request_run`，没有任何放宽：
      - `flow_service.ensure_visible`（不可见按 404 语义由调用方转换）；
      - `dfc_flow.release` 非空且 `dfc_flow.status='published'`；
      - release 行 `status='running'` 且 `promoted_at` 非空、`dfc_flow.promoted_at` 非空；
      - 同资产同版本 `dfc_publication_operation.phase='completed'`；
      - 快照里的跨空间引用复验（同事务、写执行之前）。
    最新候选（未完成门禁）与「首次发布尚无 current」一律拒绝，**绝不自动 promote**。
    """
    head = flow_service.ensure_visible(await flow_service.fetch_head(conn, flow_id), user)
    current = head.get("release")
    if not current:
        # 从未受理候选 → flow.not_runnable；受理过候选但还没 promote → 门禁未就绪。
        candidate = await _row(
            conn,
            "SELECT release FROM dfc_flow_release WHERE flow_id = %s AND promoted_at IS NULL "
            "ORDER BY created_at DESC LIMIT 1",
            (flow_id,),
        )
        if candidate is not None:
            raise ApiError(
                "publication.gate_not_ready",
                f"候选 release {candidate['release']} 尚未完成发布门禁（promoted_at 为空），不能运行",
            )
        raise ApiError("flow.not_runnable", f"流程当前状态是 {head['status']}，不能运行")
    if head["status"] != flow_service.FLOW_STATUS_PUBLISHED:
        raise ApiError("flow.not_runnable", f"流程当前状态是 {head['status']}，不能运行")

    release = current
    release_row = await _row(
        conn,
        "SELECT release, status, promoted_at, publication_operation_id, snapshot_json "
        "FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    if release_row is None:
        raise ApiError("flow.not_runnable", f"release {release} 不存在，不能运行")
    if release_row["status"] != "running":
        raise ApiError("flow.not_runnable", f"release {release} 已{release_row['status']}，不能运行")
    if not head.get("promoted_at") or release_row.get("promoted_at") is None:
        raise ApiError(
            "publication.gate_not_ready",
            f"release {release} 尚未正式发布（promoted_at 为空），不能运行",
        )
    operation = await _row(
        conn,
        "SELECT id, phase FROM dfc_publication_operation WHERE asset_kind = 'flow' "
        "AND asset_id = %s AND version = %s ORDER BY created_at DESC LIMIT 1",
        (flow_id, release),
    )
    if operation is None or operation.get("phase") != "completed":
        phase = operation.get("phase") if operation is not None else "missing"
        raise ApiError(
            "publication.gate_not_ready",
            f"release {release} 的发布操作尚未完成（phase={phase}），不能运行",
        )

    snapshot = _json_load(release_row.get("snapshot_json")) or {}
    nodes = snapshot.get("nodes") or []
    # 执行冻结期复验跨空间引用（A13/P1：按目标空间权限判定，架构 :178、契约 :1596）。
    # 判据 = 调用者有本空间 flow/use + 引用 active + 源空间/资产/版本存活且契约兼容；
    # 不再要求调用人加入源空间或对源模块有 read。同事务、在写 `dfc_execution` 之前。
    await reference_guard.assert_references_usable(
        conn,
        user,
        head.get("workspace_id"),
        reference_guard.usages_of_snapshot(snapshot),
        target_module="flow",
        target_action="use",
    )
    return {
        "head": head,
        "release": release,
        "release_row": release_row,
        "snapshot": snapshot,
        "nodes": nodes,
    }


async def request_run(
    conn: Any,
    user: dict[str, Any],
    flow_id: str,
    *,
    ip: str | None = None,
    trigger_kind: str = "manual",
    audit_action: str = "手动触发执行",
) -> tuple[int, dict[str, Any]]:
    """`POST /flows/{id}/run`：只受理（201 执行对象本体），真实执行归运行时 worker。

    运行**只解析当前线上指针**（`dfc_flow.release`，`docs/design/接口契约.md:999`）：
    必须同时具备 `dfc_flow.promoted_at`、该 release 行的 `promoted_at` 以及同资产
    同版本的 `dfc_publication_operation.phase='completed'`（§9.11 `:1525`）。
    最新候选（未完成门禁）与「首次发布尚无 current」一律拒绝，**绝不自动 promote**。

    后两个关键字参数是给**定时调度**复用的内部入口（`dfc/services/schedule/trigger.py`）：
    它传 `trigger_kind="cron"` 与系统身份（flow owner 的 user 行），门禁与执行创建
    走的是同一段代码，不存在第二条绕过发布门禁的路径；HTTP handler 不传即保持手工语义。
    """
    target = await resolve_run_target(conn, user, flow_id)
    head = target["head"]
    release = target["release"]
    snapshot = target["snapshot"]
    nodes = target["nodes"]

    run_id = snapshot.get("run_id") or ids.new_id("run_")
    execution_id = ids.new_id("exe_")
    trace_id = ids.new_trace_id()
    # `dfc_execution.started_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时。
    started_at = timeutil.utcnow()

    await conn.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, workspace_id, run_id, status, trigger_kind, "
        "trace_id, started_at, steps_total, created_by, home_node, flow_owner, control_intent, "
        "control_revision, recovery_state, bus_state, bus_manifest, bus_placement_revision, rev, "
        "eval_context) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            flow_id,
            release,
            head["workspace_id"],
            run_id,
            "running",
            trigger_kind,
            trace_id,
            started_at,
            len(nodes),
            flow_service._account(user),
            "",
            head["owner"],
            "run",
            0,
            "checking",
            "planned",
            "{}",
            0,
            0,
            json.dumps(
                eval_context_service.new_eval_context(
                    execution_id=execution_id, run_id=run_id
                ),
                separators=(",", ":"),
            ),
        ),
    )
    for node in nodes:
        await conn.execute(
            "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt, "
            "blocks_in, blocks_out, rows, lag, rev) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                execution_id,
                str(node.get("step_id")),
                str(node.get("name") or node.get("step_id")),
                "pending",
                0,
                0,
                0,
                0,
                0,
                0,
                0,
            ),
        )
    await audit_service.record_for(
        db=None, user=user, action=audit_action, target=f"{flow_id}/{execution_id}", ip=ip, conn=conn
    )
    # 按步骤冻结初始资源集与 scope（initial = active，revision = 1）：执行一旦开始，
    # 它持有的绑定事实就必须可被引用，否则执行级资源更新没有基线（设计 :4291）。
    from dfc.services.exec.resource_update import freeze_initial_sets

    await freeze_initial_sets(conn, execution_id)

    row = await _row(conn, "SELECT * FROM dfc_execution WHERE id = %s", (execution_id,))
    return 201, _execution_brief(row or {})