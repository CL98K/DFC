"""执行面：清单 / 详情 / 停止 / 重试 / 补数 / 重算 / bus / layout（契约 §9.5）。

三条不可退让的约束：

1. 只读接口必须无副作用：不建行、不改行、不生成 bus placement；
2. 停止只持久化意图（`control_intent` + `control_revision`），真正的排空与持久状态核对由
   运行时执行，接口不得宣称「已停止」；停止时顺带把本次执行已开的 `source.no_data` 告警按
   `monitoring_ended` 收口（只改 `dfc_alert.condition_state`，不推进执行状态，幂等）；
3. 重试 / 补数 / 重算都**新建 execution**（`parent_id` + 新 trace），绝不就地重派发，
   也绝不推进原执行的 task_state 水位。
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timezone
from typing import Any, Iterable, Sequence

from dfc.common import ids, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged
from dfc.services.auth import perm as perm_module
from dfc.services.exec import eval_context as eval_context_service
from dfc.services.exec import source_alerts as source_alerts_service
from dfc.services.node.node import QUOTA_SOURCE_DEFAULT, capacity_of
from dfc.services.system import bus_snapshot
from dfc.services.workspace import guard as reference_guard
from dfc.services.workspace import scope as workspace_scope

log = logging.getLogger(__name__)

# ---- 口径常量 --------------------------------------------------------------

#: 仍可被停止 / 视为在跑的状态
ACTIVE_STATUSES = ("queued", "running")
#: 可以受理停止的状态
STOPPABLE_STATUSES = ("queued", "running")
#: 可以重试（新建执行）的终态
RETRYABLE_STATUSES = ("failed", "lost", "stopped")
#: 列表 `status` 过滤允许的取值
LISTABLE_STATUSES = ("queued", "running", "succeeded", "failed", "stopped", "lost")
#: step 仍占用节点/执行权的状态
BUSY_STEP_STATUSES = ("leased", "running")
#: 可以安全重算的 step 状态
RERUNNABLE_STEP_STATUSES = ("succeeded", "failed", "rejected", "lost", "cancelled")
#: 必须先人工对账、不容许自动重试 / 重算的恢复状态
UNSAFE_RECOVERY_STATES = ("blocked_unknown", "unrecoverable")
#: 对外可见的执行状态（内部状态不外泄）
CHUNK_STATES = ("committed", "producing", "discarded")
#: 平台全局身份（不受空间成员关系约束）：`super` 全量可见，`auditor` 仅平台审计
GLOBAL_ROLES = workspace_scope.GLOBAL_ROLES

STOP_ACCEPTED_MESSAGE = "已受理停止，正在排空并核对持久状态"
STOP_INTENT_REASON = "已受理停止意图，等待运行时排空并核对持久状态"

# ---- bus 口径（契约 §9.5 :1244-1252 / §9.14 :1879-1883） ---------------------

#: `broker_observation` 四态闭集（契约 §9.5）——**独立于** PG 的 `bus_state`，取自后台采样
BROKER_OBSERVATIONS = ("present", "missing", "unavailable", "not_queried")
#: 资源尚未创建 / 已删除：没有水位是**可证事实**（不是「观测不到」）
NO_BUS_STATES = ("planned", "deleting", "deleted")
#: 质量五态、陈旧阈值、两腿名只在 `bus_snapshot` 定义一份，这里只做别名（禁止第二套口径）
#: `BUS_STALE_SECONDS` 是**导入时求值**的默认参考值，只能当默认值看；判定与用户可见
#: 文案一律调 `bus_snapshot.stale_seconds()`（阈值 = 3 × 当前采样节拍，设置可在运行期改）。
PRODUCER_LEG = bus_snapshot.PRODUCER_LEG
CONSUMER_LEG = bus_snapshot.CONSUMER_LEG
BUS_STALE_SECONDS = bus_snapshot.STALE_SECONDS
BUS_QUALITIES = bus_snapshot.QUALITIES
BUS_RETRY_AFTER_S = bus_snapshot.RETRY_AFTER_S
#: `query` 与 §9.14 overview 同参：`size` 默认 50（§4.1）、`series_limit` 1—200
BUS_PAGE_SIZE_DEFAULT = 50
BUS_SERIES_LIMIT_DEFAULT = 100
BUS_SERIES_LIMIT_MAX = 200

DETAIL_CHUNK_LIMIT = 200
DETAIL_LOG_LIMIT = 50

TRIGGER_LABELS = {
    "cron": "定时触发",
    "manual": "手动触发",
    "retry": "重试",
    "backfill": "补数",
    "rerun": "重算",
}


# ---- 取值清洗 --------------------------------------------------------------


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _opt_text(value: Any) -> str | None:
    return None if value in (None, "") else str(value)


def _int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _opt_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _time_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


# ---- 连接适配（service 既能接受 Database，也能接受事务内 Connection） --------


async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return await handle.fetch_all(sql, params)
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


async def _run(handle: Any, sql: str, params: Sequence[Any] = ()) -> int:
    """执行一条写语句并返回受影响行数。

    连接句柄（`ConnDatabase`）的 `execute()` 返回游标而不是行数，数据库层之间
    的实现差异必须在这里被吃掉，否则 `int(cancelled_unstarted)` 会把游标当数字。
    """
    cursor = await handle.execute(sql, params)
    if isinstance(cursor, int):
        return cursor
    rowcount = getattr(cursor, "rowcount", None)
    return rowcount if isinstance(rowcount, int) else 0


# ---- 数据级归属 ------------------------------------------------------------
#
# 口径（契约 §9.5 :543-553 判定列 / §9.9.1.1 :1581 / §9.9.3 :1633）：执行的
# 数据级归属是**冻结空间** `dfc_execution.workspace_id`——触发时从
# `dfc_flow_release.workspace_id` 冻结，之后不随流程迁移：
#   - 可见性 = 该冻结空间**当前**的 active 成员；不可见与不存在一律 404，
#     不回显名称（§9.9.1「任何不可见目标先按 404」）；
#   - 动作 = 该空间**当前**授予的模块动作：§9.5 各端点统一 `runtime_monitor`
#     （列表/详情/钻取 read，停止 control，重试/补数/重算 recovery）；业务日志
#     单独走 `execution_log.read`（§9.5 :553 / §9.9.1 :1338），不叠加本模块；
#   - `flow_owner` 只是历史责任记录，**不参与判权**（§9.9.3 :1633「不能把当前
#     流程 owner/空间反向套到旧执行」）；
#   - 冻结空间缺失（老数据/空间已删）失败关闭：视同不存在（§9.9.1.1 隔离要求）。
# 撤销成员或撤销动作即时生效：每次判定都现查 `dfc_workspace_member` 快照，不缓存。

#: 执行读/控使用的空间模块；具体动作按端点传 `read` / `control` / `recovery`
EXEC_SPACE_MODULE = "runtime_monitor"


def sees_all(user: dict[str, Any] | None) -> bool:
    """是否平台全局身份（`super` / `auditor`），不受空间成员关系约束。"""
    return workspace_scope.is_global((user or {}).get("role"))


def _account(user: dict[str, Any] | None) -> str:
    return _text((user or {}).get("account"))


def _execution_not_found(execution_id: str) -> ApiError:
    return ApiError("execution.not_found", f"执行 {execution_id} 不存在")


async def assert_execution_access(
    handle: Any,
    user: dict[str, Any] | None,
    row: dict[str, Any],
    *,
    module: str = EXEC_SPACE_MODULE,
    action: str | None = None,
) -> None:
    """单行执行的「冻结空间 + 当前授权」判定：先 404（不可见），再 403（无动作）。

    `action=None` 只判**可见性**（冻结空间当前 active 成员 / 平台全局身份），供
    交付、资源更新、回放防护等「自己还有一层领域授权」的调用方复用；执行面自己的
    端点必须显式传 `read` / `control` / `recovery`，撤销动作才会即时拒绝。

    `handle` 既可以是 `Database`，也可以是 `idempotency.run` 里的事务连接
    （`scope.member_workspace_ids` 两套接口都支持），便于在写事务内重验。
    """
    execution_id = _text(row.get("id"))
    workspace_id = _text(row.get("workspace_id"))
    if not workspace_id:
        # 冻结归属不可证明：失败关闭，不猜 flow_owner / 当前流程空间
        raise _execution_not_found(execution_id)
    if not sees_all(user):
        visible = await workspace_scope.member_workspace_ids(handle, user)
        if not workspace_scope.filter_visible(visible, workspace_id):
            raise _execution_not_found(execution_id)
    if action is not None:
        perm_module.assert_space(user, workspace_id, module, action)


async def load_execution(
    handle: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    for_update: bool = False,
    module: str = EXEC_SPACE_MODULE,
    action: str | None = None,
) -> dict[str, Any]:
    """按「冻结空间 + 当前授权」读取一行执行；不可见与不存在都是 404。"""
    sql = "SELECT e.* FROM dfc_execution e WHERE e.id = %s"
    if for_update:
        sql += " FOR UPDATE OF e"
    row = await _fetch_one(handle, sql, [execution_id])
    if row is None:
        raise _execution_not_found(execution_id)
    await assert_execution_access(handle, user, row, module=module, action=action)
    return row


async def readable_workspace_ids(
    handle: Any,
    user: dict[str, Any] | None,
    *,
    module: str = EXEC_SPACE_MODULE,
    action: str = "read",
) -> set[str] | None:
    """当前有权执行该动作的冻结空间集合；`None` 表示全局身份的全量视角。

    `auditor` 虽是全局身份，但没有任何业务模块（§9.9.1 :1551-1586），集合为空。
    """
    if perm_module.is_super(user):
        return None
    members = await workspace_scope.member_workspace_ids(handle, user) or set()
    return {ws for ws in members if perm_module.can_space(user, ws, module, action)}


# ---- 序列化 ----------------------------------------------------------------


def list_item(row: dict[str, Any]) -> dict[str, Any]:
    """`GET /executions` 的条目：字段与契约 §9.5 一致。"""
    trigger = _text(row.get("trigger_kind"))
    return {
        "id": _text(row.get("id")),
        "flow": _text(row.get("flow_id")),
        "release": _text(row.get("release")),
        "run_id": _text(row.get("run_id")),
        "status": _text(row.get("status")),
        "trigger": trigger,
        "trigger_label": TRIGGER_LABELS.get(trigger, trigger),
        "started_at": _time_text(row.get("started_at")),
        "elapsed_ms": _int(row.get("elapsed_ms")),
        "blocks_done": _int(row.get("blocks_done")),
        "blocks_total": _int(row.get("blocks_total")),
        "rows_total": _int(row.get("rows_total")),
        "steps_done": _int(row.get("steps_done")),
        "steps_total": _int(row.get("steps_total")),
    }


def execution_brief(row: dict[str, Any]) -> dict[str, Any]:
    """执行对象本体（明细、停止、重试等的 `execution` 字段）。"""
    trigger = _text(row.get("trigger_kind"))
    return {
        "id": _text(row.get("id")),
        "flow": _text(row.get("flow_id")),
        "flow_id": _text(row.get("flow_id")),
        "release": _text(row.get("release")),
        "run_id": _text(row.get("run_id")),
        "status": _text(row.get("status")),
        "trigger": trigger,
        "trigger_kind": trigger,
        "trigger_label": TRIGGER_LABELS.get(trigger, trigger),
        "started_at": _time_text(row.get("started_at")),
        "stopped_at": _time_text(row.get("stopped_at")),
        "elapsed_ms": _int(row.get("elapsed_ms")),
        "blocks_done": _int(row.get("blocks_done")),
        "blocks_total": _int(row.get("blocks_total")),
        "rows_total": _int(row.get("rows_total")),
        "steps_done": _int(row.get("steps_done")),
        "steps_total": _int(row.get("steps_total")),
        "home_node": _opt_text(row.get("home_node")),
        "flow_owner": _text(row.get("flow_owner")),
        "trace_id": _text(row.get("trace_id")),
        "parent_id": _opt_text(row.get("parent_id")),
        "parent_trace_id": _opt_text(row.get("parent_trace_id")),
    }


def resource_scope_item(scope_row: dict[str, Any] | None) -> dict[str, Any] | None:
    """步骤的资源作用域（契约 §9.5 :1105-1110）：没有绑定位置时为 null。

    `revision` 是 scope 自身的修订（与 execution 的 `resource_control_revision`
    及资源更新请求 `revision` 相互独立），初始集 / 活动集是执行级资源集的不可变 ID。
    """
    if not scope_row:
        return None
    return {
        "initial_resource_set_id": _text(scope_row.get("initial_resource_set_id")),
        "active_resource_set_id": _text(scope_row.get("active_resource_set_id")),
        "revision": _int(scope_row.get("revision")),
    }


def step_item(
    row: dict[str, Any], scopes: dict[str, dict[str, Any]] | None = None
) -> dict[str, Any]:
    """步骤 DTO（契约 §9.5）。`scopes` 是 `step_id → dfc_execution_resource_scope` 行。"""
    status = _text(row.get("status"))
    step_id = _text(row.get("step_id"))
    return {
        "id": _text(row.get("step_id")),
        "name": _text(row.get("name")) or _text(row.get("step_id")),
        "status": status,
        "blocks_in": _int(row.get("blocks_in")),
        "blocks_out": _int(row.get("blocks_out")),
        "rows": _int(row.get("rows")),
        "lag": _int(row.get("lag")),
        "worker": _opt_text(row.get("worker")),
        "started_at": _time_text(row.get("started_at")),
        "finished_at": _time_text(row.get("finished_at")),
        "cost_ms": _opt_int(row.get("cost_ms")),
        "attempt": _int(row.get("attempt")),
        "epoch": _int(row.get("epoch")),
        # 只在失败时给原因，其余场景一律 null
        "fail_reason": _opt_text(row.get("fail_reason")) if status == "failed" else None,
        "resource_scope": resource_scope_item((scopes or {}).get(step_id)),
    }


def chunk_state(status: Any) -> str:
    """内部 PREPARED / PUBLISHED 等状态一律收敛到对外三态。"""
    text = _text(status)
    if text in CHUNK_STATES:
        return text
    return "producing"


def chunk_item(row: dict[str, Any]) -> dict[str, Any]:
    status = _text(row.get("status"))
    return {
        "execution_id": _text(row.get("execution_id")),
        "edge_id": _text(row.get("edge_id")),
        "step_id": _text(row.get("step_id")),
        "partition_id": _text(row.get("partition_id")),
        "chunk_id": _text(row.get("chunk_id")),
        "attempt": _int(row.get("attempt")),
        "epoch": _int(row.get("epoch")),
        "revision": _int(row.get("revision")),
        "chunk_no": _opt_int(row.get("chunk_no")),
        "output_index": _opt_int(row.get("output_index")),
        "parent_chunk_ids": list(row.get("parent_chunk_ids") or []),
        "kind": _text(row.get("kind")),
        "rows": _int(row.get("rows")),
        "bytes": _int(row.get("bytes")),
        "status": status,
        "state": chunk_state(status),
        "close_reason": _opt_text(row.get("close_reason")),
        "cost_ms": _opt_int(row.get("cost_ms")),
        "worker": _opt_text(row.get("worker")),
        "payload_sha256": _opt_text(row.get("payload_sha256")),
        "created_at": _time_text(row.get("created_at")),
    }


def log_item(row: dict[str, Any], names: dict[str, str] | None = None) -> dict[str, Any]:
    step_id = _text(row.get("step_id"))
    name = _opt_text(row.get("step_name")) or (names or {}).get(step_id) or step_id
    return {
        "ts": _time_text(row.get("ts")),
        "step": name,
        "level": _text(row.get("level")),
        "msg": _text(row.get("msg")),
        "trace_id": _text(row.get("trace_id")),
    }


def _summary_block(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "status": _text(row.get("status")),
        "flow": _text(row.get("flow_id")),
        "release": _text(row.get("release")),
        "run_id": _text(row.get("run_id")),
        "started_at": _time_text(row.get("started_at")),
        "stopped_at": _time_text(row.get("stopped_at")),
        "elapsed_ms": _int(row.get("elapsed_ms")),
        "blocks_done": _int(row.get("blocks_done")),
        "blocks_total": _int(row.get("blocks_total")),
        "rows_total": _int(row.get("rows_total")),
        "steps_done": _int(row.get("steps_done")),
        "steps_total": _int(row.get("steps_total")),
    }


#: 公开别名：WS 的 `summary.updated` 必须与 `GET /executions/{id}` 的 `data.summary`
#: 完全同构（§8.15），实时层不应去碰以 `_` 开头的私有实现。
summary_block = _summary_block


# ---- 列表 ------------------------------------------------------------------


async def list_executions(
    db: Any,
    user: dict[str, Any] | None,
    *,
    page: int,
    size: int,
    status: str | None = None,
    flow: str | None = None,
) -> dict[str, Any]:
    visible_ids = await readable_workspace_ids(db, user)
    scope_params: list[Any] = []
    if visible_ids is None:
        scope_sql = ""
    elif not visible_ids:
        # 空集合不能拼成 `IN ()`；`AND FALSE` 让 count/summary/rows 一致为空
        scope_sql = " AND FALSE"
    else:
        scope_sql = " AND e.workspace_id = ANY(%s)"
        scope_params.append(sorted(visible_ids))

    status = (status or "").strip()
    if status and status not in LISTABLE_STATUSES:
        raise bad_param("status", f"必须是 {'/'.join(LISTABLE_STATUSES)} 之一")
    flow = (flow or "").strip()

    filter_sql = ""
    filter_params: list[Any] = []
    if status:
        filter_sql += " AND e.status = %s"
        filter_params.append(status)
    if flow:
        filter_sql += " AND (e.flow_id = %s OR e.flow_id LIKE %s OR e.run_id = %s)"
        filter_params.extend([flow, f"%{flow}%", flow])

    total = await db.fetch_value(
        f"SELECT count(*) AS n FROM dfc_execution e WHERE 1 = 1{scope_sql}{filter_sql}",
        tuple(scope_params + filter_params),
    )

    # summary 统计本人可见全量，**不受** status / flow 过滤影响
    summary_row = await db.fetch_one(
        "SELECT count(*) AS total,"
        " count(*) FILTER (WHERE e.status = 'running') AS running,"
        " count(*) FILTER (WHERE e.status = 'failed') AS failed,"
        " count(*) FILTER (WHERE e.status = 'stopped') AS stopped"
        f" FROM dfc_execution e WHERE 1 = 1{scope_sql}",
        tuple(scope_params),
    ) or {}

    rows = await db.fetch_all(
        f"SELECT e.* FROM dfc_execution e WHERE 1 = 1{scope_sql}{filter_sql}"
        " ORDER BY e.started_at DESC, e.id DESC LIMIT %s OFFSET %s",
        tuple(scope_params + filter_params + [size, (page - 1) * size]),
    )

    return paged(
        [list_item(row) for row in rows],
        _int(total),
        page,
        size,
        summary={
            "total": _int(summary_row.get("total")),
            "running": _int(summary_row.get("running")),
            "failed": _int(summary_row.get("failed")),
            "stopped": _int(summary_row.get("stopped")),
        },
    )


# ---- 详情（严格只读） ------------------------------------------------------


async def _release_json(db: Any, row: dict[str, Any]) -> dict[str, Any]:
    snapshot = await db.fetch_value(
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (_text(row.get("flow_id")), _text(row.get("release"))),
    )
    return _json_obj(snapshot)


async def _edge_facts(db: Any, execution_id: str) -> list[dict[str, Any]]:
    """每条边的分块事实 + 已提交水位（EOF / checkpoint 事实）。"""
    checkpoints = {
        (_text(row.get("edge_id")), _text(row.get("partition_id"))): _int(row.get("committed_ordinal"), -1)
        for row in await db.fetch_all(
            "SELECT edge_id, partition_id, committed_ordinal FROM dfc_edge_checkpoint"
            " WHERE execution_id = %s",
            (execution_id,),
        )
    }
    rows = await db.fetch_all(
        "SELECT edge_id, partition_id, count(*) AS chunks,"
        " count(*) FILTER (WHERE kind = 'EOF') AS eof_chunks,"
        " max(ordinal) AS last_ordinal"
        " FROM dfc_edge_chunk WHERE execution_id = %s"
        " GROUP BY edge_id, partition_id ORDER BY edge_id, partition_id",
        (execution_id,),
    )
    facts = []
    for row in rows:
        key = (_text(row.get("edge_id")), _text(row.get("partition_id")))
        eof_chunks = _int(row.get("eof_chunks"))
        facts.append(
            {
                "edge_id": key[0],
                "partition_id": key[1],
                "chunks": _int(row.get("chunks")),
                "eof": eof_chunks > 0,
                "eof_chunks": eof_chunks,
                "eof_sequence": None,  # EOF 序号属于 source chunk 账本，边账本只记 kind/ordinal
                "last_ordinal": _opt_int(row.get("last_ordinal")),
                "committed_ordinal": checkpoints.get(key, -1),
            }
        )
    return facts


async def get_execution(db: Any, user: dict[str, Any] | None, execution_id: str) -> dict[str, Any]:
    """执行明细：纯读，不建行、不改行、不生成 bus placement。"""
    row = await load_execution(db, user, execution_id, action="read")

    steps = await db.fetch_all(
        "SELECT * FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    chunks = await db.fetch_all(
        "SELECT * FROM dfc_exec_chunk WHERE execution_id = %s"
        " ORDER BY created_at DESC, step_id DESC, edge_id DESC, partition_id DESC,"
        " chunk_id DESC, attempt DESC, epoch DESC LIMIT %s",
        (execution_id, DETAIL_CHUNK_LIMIT),
    )
    logs = await db.fetch_all(
        "SELECT l.id, l.ts, l.step_id, l.level, l.msg, l.trace_id, s.name AS step_name"
        " FROM dfc_exec_log l"
        " LEFT JOIN dfc_exec_step s ON s.execution_id = l.execution_id AND s.step_id = l.step_id"
        " WHERE l.execution_id = %s ORDER BY l.ts DESC, l.id DESC LIMIT %s",
        (execution_id, DETAIL_LOG_LIMIT),
    )
    stage = await db.fetch_value(
        "SELECT stage_id FROM dfc_stage_node_reservation"
        " WHERE execution_id = %s AND state = 'active' ORDER BY stage_id LIMIT 1",
        (execution_id,),
    )
    scopes = {
        _text(item.get("step_id")): item
        for item in await db.fetch_all(
            "SELECT * FROM dfc_execution_resource_scope WHERE execution_id = %s"
            " ORDER BY step_id",
            (execution_id,),
        )
    }

    return {
        "execution": execution_brief(row),
        "summary": _summary_block(row),
        "steps": [step_item(item, scopes) for item in steps],
        "chunks": [chunk_item(item) for item in chunks],
        "logs": [log_item(item) for item in logs],
        "release_json": await _release_json(db, row),
        "control_intent": _text(row.get("control_intent")) or "run",
        "control_revision": _int(row.get("control_revision")),
        "recovery_state": _text(row.get("recovery_state")),
        "recovery_reason": _opt_text(row.get("recovery_reason")),
        "finalized_at": _time_text(row.get("finalized_at")),
        "stage": _opt_text(stage),
        "bus_state": _text(row.get("bus_state")),
        "bus_placement": _json_obj(row.get("bus_placement")),
        "bus_placement_revision": _int(row.get("bus_placement_revision")),
        "broker_node_id": _opt_text(row.get("broker_node_id")),
        "edges": await _edge_facts(db, execution_id),
    }


# ---- 停止（只持久化意图 + 冻结停止边界） ----------------------------------

#: 冻结边界里「本次没有纳入任何记录」的标记；形状与
#: `dfc/runtime/worker/stop_evidence.py` 的 `STOP_OFFSET_EMPTY_KEY` / `STOP_OFFSET_NEXT_KEY`
#: 一致（那边解析、这边落库，跨层只共享这一个 JSON 形状，故不反向 import 运行时模块）。
_STOP_OFFSET_EMPTY_JSON = '{"empty": true}'

#: 首次受理停止时冻结各源分区的右开停止边界（设计 `数织云DFC架构设计.md:2025`
#: 「优雅停止首次持久化时冻结各分区的右开停止边界」）。
#: `stop_control_revision IS NULL` 门限保证「一次冻结、重请求不移动」：并发停止只会看到
#: 已有边界。边界取持久读位点的 next-offset——已获取但未持久化的记录由读取方按边界丢弃，
#: 不纳入本次停止（:2025「不许越界」，也避免把未确认记录算成已排空）。
_FREEZE_STOP_BOUNDARY_SQL = """
WITH first AS (
    SELECT p.plan_id, p.partition_id
      FROM dfc_source_partition p
      JOIN dfc_source_plan sp ON sp.plan_id = p.plan_id
     WHERE sp.execution_id = %s
       AND p.stop_control_revision IS NULL
)
UPDATE dfc_source_partition p
   SET stop_offset = CASE
           WHEN p.read_position IS NULL THEN %s::jsonb
           ELSE jsonb_build_object('next', p.read_position)
       END,
       stop_control_revision = %s,
       updated_at = now()
  FROM first
 WHERE p.plan_id = first.plan_id
   AND p.partition_id = first.partition_id
"""

#: 停止边界的可观察事实：登记分区数 / 已冻结数 / 冻结在本次 `control_revision` 上的数。
#: 三者相等才算「边界已冻结」，是 finalize 证据闸的一半（另一半是排空完成）。
_STOP_BOUNDARY_FACTS_SQL = """
SELECT count(*) AS partitions,
       count(*) FILTER (WHERE p.stop_control_revision IS NOT NULL) AS frozen,
       count(*) FILTER (WHERE p.stop_control_revision = %s) AS at_revision
  FROM dfc_source_partition p
  JOIN dfc_source_plan sp ON sp.plan_id = p.plan_id
 WHERE sp.execution_id = %s
"""


#: 停止受理后不再派发「还没开跑」的步骤（设计 `数织云DFC架构设计.md:2025`「阻止新派发与
#: 无限轮询」）：`pending` 且没有 owner 的行在同一个事务里判终态 `cancelled`。
#: 它们从未开跑、没有外部副作用，所以「不做」是安全的；留在 `pending` 的话，派工侧虽已被
#: `lease_pending_steps`（`control_intent NOT IN ('stop','abort')`）挡住，执行却永远等不到
#: 「所有 step 终态」，`finalize_ready_executions` 再也选不到它，停止就永远收不了尾。
#: 判 `cancelled` **不是**完成证明：执行终态仍要过 `finalize` 的证据闸（边界冻结 + 排空完成），
#: 证据不足只会落 `failed` + `recovery_state='blocked_unknown'`（A08）。
_STOP_UNSTARTED_REASON = "执行已受理停止，未派发的步骤不再派发（A08 阻止新派发）"

_STOP_UNSTARTED_STEPS_SQL = """
UPDATE dfc_exec_step
   SET status = 'cancelled',
       fail_reason = COALESCE(NULLIF(fail_reason, ''), %s),
       finished_at = COALESCE(finished_at, now()),
       rev = rev + 1
 WHERE execution_id = %s
   AND status = 'pending'
   AND owner_instance_id IS NULL
"""


async def _stop_boundary_facts(
    conn: Any, execution_id: str, control_revision: int, *, freeze: bool
) -> dict[str, Any]:
    """冻结（首次）并回报停止边界证据；`freeze=False` 只读当前事实。"""
    if freeze:
        await _run(
            conn,
            _FREEZE_STOP_BOUNDARY_SQL,
            (execution_id, _STOP_OFFSET_EMPTY_JSON, control_revision),
        )
    row = await _fetch_one(
        conn, _STOP_BOUNDARY_FACTS_SQL, (control_revision, execution_id)
    ) or {}
    return {
        "control_revision": control_revision,
        "partitions": _int(row.get("partitions")),
        "frozen": _int(row.get("frozen")),
        "at_revision": _int(row.get("at_revision")),
    }


async def stop_execution(db: Any, user: dict[str, Any] | None, execution_id: str) -> dict[str, Any]:
    async with db.transaction() as conn:
        row = await load_execution(conn, user, execution_id, for_update=True, action="control")
        status = _text(row.get("status"))
        intent = _text(row.get("control_intent")) or "run"
        if status not in STOPPABLE_STATUSES:
            raise ApiError(
                "execution.not_stoppable",
                f"只有运行中的执行可以停止（当前 {status}）",
            )
        cancelled_unstarted = 0
        if intent != "stop":
            await _run(
                conn,
                "UPDATE dfc_execution SET control_intent = 'stop',"
                " control_revision = control_revision + 1,"
                " recovery_reason = %s, rev = rev + 1 WHERE id = %s",
                (STOP_INTENT_REASON, execution_id),
            )
            row = await load_execution(conn, user, execution_id, action="control")
            # 同一事务里把「还没开跑」的步骤判终态：既兑现「阻止新派发」，也让执行能在
            # 边界内的工作做完后收敛到收尾门禁（否则 pending 行永远不终态，收尾永远等不到）。
            cancelled_unstarted = await _run(
                conn, _STOP_UNSTARTED_STEPS_SQL, (_STOP_UNSTARTED_REASON, execution_id)
            )
        # A08：首次受理停止就在同一个事务里冻结各分区的右开停止边界，并把证据回报给调用方；
        # 重复停止只读不写（边界不移动）。终态仍由运行时排空后按证据收尾，这里绝不报「已停止」。
        stop_evidence = await _stop_boundary_facts(
            conn,
            execution_id,
            _int(row.get("control_revision")),
            freeze=intent != "stop",
        )
        # 「这次停止作废了多少个从未开跑的步骤」是可观察事实，跟着边界证据一起回报。
        stop_evidence["cancelled_unstarted"] = int(cancelled_unstarted or 0)
        # 同一停止意图仍在处理中：重复受理返回当前状态（不重复推进版本）
        payload = {
            "execution": execution_brief(row),
            "message": STOP_ACCEPTED_MESSAGE,
            "stop_evidence": stop_evidence,
        }
    # 停止意图落下 = 这次执行不会再产出新数据，无数据监测到此为止：把已开的
    # `source.no_data` 告警显式收口（`monitoring_ended`，契约 §9.15.1 的收口原因）。
    # 只动告警的 `condition_state`，不推进执行状态（第 2 条约束仍然成立）；终态收口
    # 在运行期的 finalize 里还会兜底一次，这里收口是为了消掉「点了停止、告警还挂着」
    # 的窗口期，重复收口是幂等的（没有 active 行就什么都不做）。
    await source_alerts_service.resolve_execution_monitoring(db, execution_id)
    return payload


# ---- 新建执行（重试 / 补数 / 重算共用） ------------------------------------

_FROZEN_RELEASE_SQL = (
    "SELECT workspace_id, snapshot_json FROM dfc_flow_release"
    " WHERE flow_id = %s AND release = %s"
)


async def _assert_references_usable(
    conn: Any,
    source: dict[str, Any],
    user: dict[str, Any] | None,
    step_ids: Iterable[str] | None = None,
) -> None:
    """新建执行前复验跨空间引用（契约 `接口契约.md:1582`：每次执行冻结都重验，含 super）。

    判据取「本次新建执行真正解析到的边」：冻结快照 `nodes[]` 里的 `model_ref`（model）
    与 extract/load 的 `read.ds_id`/`write.ds_id`（datasource）。重算只复制选中 step 的
    下游闭包，所以按 `step_ids` 过滤快照；绝不退化成整个业务空间的引用集。

    没有可解析的冻结快照（release 行缺失或快照为空）时没有可验的引用边，按空集合放行
    —— 缺快照本身由 `rerun_step` / 运行期以各自的口径拒绝，不在本函数重复判定。
    """
    row = await _fetch_one(
        conn,
        _FROZEN_RELEASE_SQL,
        (_text(source.get("flow_id")), _text(source.get("release"))),
    )
    snapshot = _json_obj((row or {}).get("snapshot_json"))
    if step_ids is not None:
        keep = {_text(item) for item in step_ids}
        snapshot = {
            "nodes": [
                node
                for node in snapshot.get("nodes") or ()
                if isinstance(node, dict) and _text(node.get("step_id")) in keep
            ]
        }
    await reference_guard.assert_references_usable(
        conn,
        user,
        _text((row or {}).get("workspace_id")),
        reference_guard.usages_of_snapshot(snapshot),
        # 走到这里说明调用者已经在跑这个 flow（`release.resolve_run_target` 已核过
        # flow/use），引用复验必须按**同一个**消费动作判定；留空会退化成「目标空间
        # active 成员」，A13 要求的「按目标模块/成员/动作」就落空了。
        target_module="flow",
        target_action="use",
    )


async def _create_execution(
    conn: Any,
    source: dict[str, Any],
    *,
    prefix: str,
    trigger_kind: str,
    user: dict[str, Any] | None,
    steps_total: int,
    step_ids: Iterable[str] | None = None,
) -> dict[str, Any]:
    # 引用复验必须与 `dfc_execution`/`dfc_exec_step` 的写入同事务且在写之前：
    # 失败即整笔回滚，不留下「已建执行但引用已撤销」的窗口。
    await _assert_references_usable(conn, source, user, step_ids)
    execution_id = ids.new_id(prefix)
    run_id = ids.new_id("run_")
    # O09（设计 `:712`）：求值上下文与执行身份**同事务**原子写入，此后只读。
    # 重试/补数/重算都是新 execution → 新 seed、新身份，绝不复用父执行的序列。
    frozen_context = eval_context_service.new_eval_context(
        execution_id=execution_id, run_id=run_id
    )
    await _run(
        conn,
        "INSERT INTO dfc_execution (id, flow_id, release, workspace_id, run_id, status, trigger_kind,"
        " trace_id, parent_trace_id, parent_id, started_at, elapsed_ms, blocks_total, blocks_done,"
        " rows_total, steps_done, steps_total, created_by, home_node, flow_owner, control_intent,"
        " control_revision, recovery_state, bus_state, bus_manifest, bus_placement_revision, rev,"
        " eval_context)"
        " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        (
            execution_id,
            _text(source.get("flow_id")),
            _text(source.get("release")),
            _text(source.get("workspace_id")),
            run_id,
            "queued",
            trigger_kind,
            ids.new_trace_id(),
            _opt_text(source.get("trace_id")),
            _text(source.get("id")),
            # `dfc_execution.started_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时。
            timeutil.utcnow(),
            0,
            0,
            0,
            0,
            0,
            steps_total,
            _account(user),
            "",
            _text(source.get("flow_owner")),
            "run",
            0,
            "checking",
            "planned",
            json.dumps({}),
            0,
            0,
            json.dumps(frozen_context, separators=(",", ":")),
        ),
    )
    created = await _fetch_one(conn, "SELECT * FROM dfc_execution WHERE id = %s", (execution_id,))
    if created is None:  # pragma: no cover - 插入后必然可读
        raise ApiError("execution.not_found", f"执行 {execution_id} 不存在")
    return created


async def _copy_steps(
    conn: Any,
    new_execution_id: str,
    steps: Iterable[dict[str, Any]],
) -> int:
    params = [
        (
            new_execution_id,
            _text(step.get("step_id")),
            _text(step.get("name")) or _text(step.get("step_id")),
            "pending",
            0,
            0,
            None,
            None,
            None,
            None,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
            None,
            0,
        )
        for step in steps
    ]
    if not params:
        return 0
    async with conn.cursor() as cursor:
        await cursor.executemany(
            "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt,"
            " lease_id, owner_instance_id, reservation_id, worker, blocks_in, blocks_out, rows, lag,"
            " started_at, finished_at, cost_ms, lease_expire, fail_reason, rev)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            params,
        )
    return len(params)


async def _freeze_resource_sets(
    conn: Any, created: dict[str, Any], source_id: str
) -> None:
    """复制步骤后按步骤冻结初始资源集与 scope（执行级资源更新的基线，设计 :4291）。"""
    from dfc.services.exec.resource_update import freeze_initial_sets

    await freeze_initial_sets(conn, _text(created.get("id")), source_execution_id=source_id)


async def _steps_of(conn: Any, execution_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        conn,
        "SELECT * FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )


async def _downstream_closure(conn: Any, source: dict[str, Any], step_id: str) -> set[str]:
    """选中 step 及其下游闭包（冻结 DAG 的边关系）。"""
    edges = await _fetch_all(
        conn,
        "SELECT from_step, to_step FROM dfc_flow_edge WHERE flow_id = %s",
        (_text(source.get("flow_id")),),
    )
    closure = {step_id}
    changed = True
    while changed:
        changed = False
        for edge in edges:
            if edge.get("from_step") in closure and edge.get("to_step") not in closure:
                closure.add(_text(edge.get("to_step")))
                changed = True
    return closure


# ---- 重试 ------------------------------------------------------------------


async def retry_execution(conn: Any, user: dict[str, Any] | None, execution_id: str) -> dict[str, Any]:
    row = await load_execution(conn, user, execution_id, for_update=True, action="recovery")
    status = _text(row.get("status"))
    if status not in RETRYABLE_STATUSES:
        raise ApiError("execution.not_retryable", f"当前执行无法安全重试（当前 {status}）")
    recovery_state = _text(row.get("recovery_state"))
    if recovery_state in UNSAFE_RECOVERY_STATES:
        raise ApiError(
            "execution.not_retryable",
            f"当前执行无法安全重试（恢复状态 {recovery_state}，需先人工对账）",
        )
    steps = await _steps_of(conn, execution_id)
    created = await _create_execution(
        conn,
        row,
        prefix="exe_rt_",
        trigger_kind="retry",
        user=user,
        steps_total=len(steps),
    )
    await _copy_steps(conn, _text(created.get("id")), steps)
    await _freeze_resource_sets(conn, created, execution_id)
    return {"execution": execution_brief(created)}


# ---- 补数 ------------------------------------------------------------------


def _backfill_capability(read_spec: Any) -> dict[str, Any] | None:
    """从冻结的读取计划里找显式声明的补数能力；未声明返回 None。"""
    if not isinstance(read_spec, dict):
        return None
    candidate = read_spec.get("backfill_capability")
    if candidate is None:
        candidate = read_spec.get("backfill")
    if isinstance(candidate, dict):
        return candidate if candidate else None
    if candidate:
        return {}
    return None


_NUMBER_RE = re.compile(r"[+-]?\d+(?:\.\d+)?")


def _parse_bound(value: Any, capability: dict[str, Any], name: str) -> date | datetime:
    if not isinstance(value, str) or not value.strip():
        raise bad_param(name, "必须是字符串形式的补数时间点")
    text = value.strip()
    if _NUMBER_RE.fullmatch(text):
        raise bad_param(name, "不接受不带单位/时区的时间戳数字，请使用 ISO 日期或时间")
    declared = _text(
        capability.get("time_type") or capability.get("type") or ""
    ).lower()
    as_date = declared == "date" or (not declared and re.fullmatch(r"\d{4}-\d{2}-\d{2}", text))
    if as_date:
        try:
            return date.fromisoformat(text)
        except ValueError:
            raise bad_param(name, "必须是 YYYY-MM-DD 格式的日期") from None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise bad_param(name, "必须是 ISO 8601 时间（带日期与时间）") from None
    if parsed.tzinfo is None:
        raise bad_param(name, "时间必须带显式时区偏移")
    return parsed


async def backfill_execution(
    conn: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    from_value: Any,
    to_value: Any,
) -> dict[str, Any]:
    row = await load_execution(conn, user, execution_id, for_update=True, action="recovery")
    recovery_state = _text(row.get("recovery_state"))
    if recovery_state in UNSAFE_RECOVERY_STATES:
        raise ApiError(
            "execution.not_retryable",
            f"当前执行无法安全重试（恢复状态 {recovery_state}，需先人工对账）",
        )

    plans = await _fetch_all(
        conn,
        "SELECT step_id, plan_id, read_spec FROM dfc_source_plan"
        " WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    capabilities = []
    for plan in plans:
        capability = _backfill_capability(_json_obj(plan.get("read_spec")))
        if capability is not None:
            capabilities.append(capability)
    if not capabilities:
        raise ApiError(
            "execution.backfill_unsupported",
            "当前读取计划不支持所请求补数（读取计划未声明可验证的补数能力）",
        )

    capability = capabilities[0]
    begin = _parse_bound(from_value, capability, "from")
    end = _parse_bound(to_value, capability, "to")
    if type(begin) is not type(end):
        raise bad_param("from", "from 与 to 的时间精度/类型必须一致")
    if begin >= end:
        raise bad_param("to", "必须晚于 from（补数区间是左闭右开的 [from, to)）")

    steps = await _steps_of(conn, execution_id)
    created = await _create_execution(
        conn,
        row,
        prefix="exe_bf_",
        trigger_kind="backfill",
        user=user,
        steps_total=len(steps),
    )
    await _copy_steps(conn, _text(created.get("id")), steps)
    await _freeze_resource_sets(conn, created, execution_id)
    data = {"execution": execution_brief(created)}
    data["window"] = {"from": text_of(begin), "to": text_of(end)}
    return data


def text_of(value: date | datetime) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    return value.isoformat()


# ---- 重算 ------------------------------------------------------------------


async def rerun_step(
    conn: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    step_id: str,
) -> dict[str, Any]:
    row = await load_execution(conn, user, execution_id, for_update=True, action="recovery")
    steps = await _steps_of(conn, execution_id)
    selected = next((step for step in steps if _text(step.get("step_id")) == step_id), None)
    if selected is None:
        raise ApiError("execution.step_not_found", f"执行 {execution_id} 下没有 step {step_id}")

    status = _text(selected.get("status"))
    if status in BUSY_STEP_STATUSES or status not in RERUNNABLE_STEP_STATUSES:
        raise ApiError(
            "execution.step_not_rerunnable",
            f"step {step_id}无法安全重算（当前 {status}）",
        )
    recovery_state = _text(row.get("recovery_state"))
    if recovery_state in UNSAFE_RECOVERY_STATES:
        raise ApiError(
            "execution.step_not_rerunnable",
            f"step {step_id}无法安全重算（恢复状态 {recovery_state}，需先人工对账）",
        )
    snapshot = await _fetch_one(
        conn,
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (_text(row.get("flow_id")), _text(row.get("release"))),
    )
    if snapshot is None:
        raise ApiError(
            "execution.step_not_rerunnable",
            f"step {step_id}无法安全重算（缺少冻结的 release 快照，安全闭包不足）",
        )

    closure = await _downstream_closure(conn, row, step_id)
    copied = [step for step in steps if _text(step.get("step_id")) in closure]
    created = await _create_execution(
        conn,
        row,
        prefix="exe_rr_",
        trigger_kind="retry",
        user=user,
        steps_total=len(copied),
        # 重算只解析选中 step 的下游闭包 → 引用复验也只验这些边
        step_ids=closure,
    )
    await _copy_steps(conn, _text(created.get("id")), copied)
    await _freeze_resource_sets(conn, created, execution_id)
    return {
        "execution": execution_brief(created),
        "selected_step_id": step_id,
        "parent_id": _text(row.get("id")),
    }


# ---- bus（契约 §9.5 / §9.14：只读实时快照，不探测 broker） -------------------


async def _bus_consumers(db: Any, row: dict[str, Any], manifest: dict[str, Any]) -> list[dict[str, Any]]:
    """逐入边的 consumer 身份 + 积压。

    身份（`durable` / `filter_subject`）来自冻结的 `bus_manifest`，属拓扑不是观测；
    积压三项（`num_pending` / `num_ack_pending` / `lag`）**一律 `null`**：后台快照只
    到 `(execution, leg)` 粒度，没有逐 `filter_subject` 的 broker 观测，拿 manifest 里
    的冻结值冒充当前积压就是自造数字（契约 §9.5 :1248：未知为 null，不得用
    `last_seq - ack_floor` 估算）。
    """
    declared = manifest.get("consumers")
    declared_list = [item for item in declared if isinstance(item, dict)] if isinstance(declared, list) else []
    by_edge = {
        (_text(item.get("upstream_step_id")), _text(item.get("downstream_step_id"))): item
        for item in declared_list
    }
    edges = await db.fetch_all(
        "SELECT edge_id, from_step, to_step FROM dfc_flow_edge"
        " WHERE flow_id = %s AND role = 'stream' ORDER BY edge_id",
        (_text(row.get("flow_id")),),
    )
    if not edges:
        return [
            {
                "execution_id": _text(row.get("id")),
                "upstream_step_id": _text(item.get("upstream_step_id")),
                "downstream_step_id": _text(item.get("downstream_step_id")),
                "durable": _opt_text(item.get("durable")),
                "filter_subject": _opt_text(item.get("filter_subject")),
                # 积压三项无逐 edge 观测 → null（未知 ≠ 0）
                "num_pending": None,
                "num_ack_pending": None,
                "lag": None,
                "last_active": _opt_text(item.get("last_active")),
            }
            for item in declared_list
        ]
    consumers = []
    for edge in edges:
        declared_item = by_edge.get((_text(edge.get("from_step")), _text(edge.get("to_step")))) or {}
        consumers.append(
            {
                "execution_id": _text(row.get("id")),
                "upstream_step_id": _text(edge.get("from_step")),
                "downstream_step_id": _text(edge.get("to_step")),
                "durable": _opt_text(declared_item.get("durable")),
                "filter_subject": _opt_text(declared_item.get("filter_subject")),
                "num_pending": None,
                "num_ack_pending": None,
                "lag": None,
                "last_active": _opt_text(declared_item.get("last_active")),
            }
        )
    return consumers


#: 两腿 DTO 键集（契约 §9.14 :1880-1881，顺序与 `bus_snapshot.leg_dto` 一致）。
#: 无样本时用它兜出同名 null 骨架，保证响应键集恒定，不用 0 占位。
_LEG_KEYS = (
    "leg",
    "placement_revision",
    "counter_epoch",
    "report_seq",
    "sample_time",
    "observed_at",
    "window_start",
    "window_end",
    "payload_bytes_total",
    "rows_total",
    "chunks_total",
    "payload_bytes_per_sec",
    "wire_bytes_total",
    "num_pending",
    "num_ack_pending",
    "oldest_unacked_age_s",
    "quality",
    "quality_reason",
    "pending_messages",
    "lag",
    "window_payload_bytes",
    "window_rows",
    "window_chunks",
    "window_messages",
    "messages_per_sec",
    "covered_seconds",
    "sample_count",
    "expected_samples",
    "missing_samples",
    "bytes_per_sec",
)

#: `measurement_window` 的键（与两腿 DTO 里的窗口字段同名，见 `_measurement_window`）
_WINDOW_KEYS = (
    "window_start",
    "window_end",
    "covered_seconds",
    "sample_count",
    "expected_samples",
    "missing_samples",
)


def _empty_leg(leg: str, reason: str) -> dict[str, Any]:
    """无样本的腿骨架：键集齐全、数值一律 `null`，质量 `unknown`（未知 ≠ 0）。"""
    dto = dict.fromkeys(_LEG_KEYS, None)
    dto["leg"] = leg
    dto["quality"] = "unknown"
    dto["quality_reason"] = reason
    return dto


def _legs_of(snapshot: Any, execution_id: str) -> dict[str, dict[str, Any]]:
    """取该执行的腿 DTO（快照里没有样本的执行整条缺失，可能为空 dict）。"""
    legs = (getattr(snapshot, "legs", None) or {}).get(execution_id) or {}
    return {str(name): dict(dto) for name, dto in legs.items() if isinstance(dto, dict)}


def _measurement_window(legs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """把两腿的窗口字段合成 execution 级 `measurement_window`。

    契约 §9.14 :1879 只给了键名、没给形状；这里取「两腿并集外壳」：起点取最早、
    终点取最晚、计数取较大者，逐腿细节仍留在 `producer_broker` / `broker_consumer`。
    任一腿给 null（跨 counter_epoch、缺端点、covered_seconds=0）时不补 0。
    """
    window = dict.fromkeys(_WINDOW_KEYS, None)
    starts = [leg["window_start"] for leg in legs.values() if leg.get("window_start")]
    ends = [leg["window_end"] for leg in legs.values() if leg.get("window_end")]
    if starts:
        window["window_start"] = min(starts)
    if ends:
        window["window_end"] = max(ends)
    for key in ("covered_seconds", "sample_count", "expected_samples", "missing_samples"):
        values = [leg[key] for leg in legs.values() if leg.get(key) is not None]
        window[key] = max(values) if values else None
    return window


def _coverage(legs: dict[str, dict[str, Any]]) -> dict[str, int]:
    """`coverage`（与 §9.14 overview 同口径）：本执行期望 2 条腿。"""
    return {
        "expected_legs": len(bus_snapshot.LEGS),
        "observed_legs": len(legs),
        "stale_legs": sum(1 for leg in legs.values() if leg.get("quality") == "stale"),
    }


def _broker_observation(bus_state: str | None, legs: dict[str, dict[str, Any]], quality: str) -> str:
    """`present / missing / unavailable / not_queried`（契约 §9.5，独立于 `bus_state`）。"""
    if legs:
        # 有样本但陈旧或不可度量：观测本身不可用，不拿旧值冒充当前值
        return "unavailable" if quality in ("stale", "unknown") else "present"
    if bus_state in NO_BUS_STATES:
        return "missing"
    if bus_snapshot.latest_sample_time() is None:
        # 后台一次都没采过样：既不是资源缺失，也不是 broker 不可达
        return "not_queried"
    return "missing"


def _observation_error(observation: str, reason: str | None) -> str | None:
    """`last_error`：只解释「当前值为什么是 null」，不杜撰 broker 错误。"""
    if observation == "present":
        return None
    if observation == "unavailable":
        # 秒数必须在调用时取当前生效阈值：采样节拍可由设置改，导入时固化会印过期数字
        return reason or f"后台采样超过 {bus_snapshot.stale_seconds()} 秒未更新"
    if observation == "not_queried":
        return "后台总线采样尚未运行，暂无 broker 观测"
    return "该执行尚无 broker 观测样本（资源未创建或已删除）"


def _last_good(execution_id: str, at: datetime) -> dict[str, Any] | None:
    """陈旧/不可达时旧成功值的时间与年龄（契约 §9.5 :1245：不填入当前值）。"""
    latest: datetime | None = None
    for leg_name in bus_snapshot.LEGS:
        for sample in bus_snapshot.samples(execution_id, leg_name):
            moment = sample.get("sample_time")
            if isinstance(moment, datetime) and (latest is None or moment > latest):
                latest = moment
    if latest is None:
        return None
    return {
        "sampled_at": timeutil.fmt(latest),
        "age_seconds": max(0, int((at - latest).total_seconds())),
    }


def _budget_exceeded(message: str) -> ApiError:
    """422：安全详情只给 `retry_after_s`（契约 §9.14 :1883），不给分辨率建议。"""
    return ApiError("bus.query_budget_exceeded", message, data={"retry_after_s": BUS_RETRY_AFTER_S})


async def get_bus(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    page: int = 1,
    size: int = BUS_PAGE_SIZE_DEFAULT,
    series_limit: int = BUS_SERIES_LIMIT_DEFAULT,
) -> dict[str, Any]:
    """`GET /executions/{id}/bus`：纯读，不建流、不删流、不推进位点、不探测 broker。

    数据源只有一个：`dfc/services/system/bus_snapshot.py` 的实时快照（后台采样已在
    进程内固化成不可变 `Snapshot`）。本函数不另建计数器、不算第二套水位，也不把
    payload 字节冒充 stream 字节；快照没有的维度一律 `null`（未知 ≠ 0）。

    陈旧或不可达时当前值为 `null`/`unknown`、不推进 `sampled_at`，旧成功值只进带
    年龄的 `last_good`（契约 §9.5 :1245）。

    `page` / `size` 按 §9.14「query 同 overview」受理并严格校验（非法 400
    `common.bad_param`，由 handler 完成），但本对象没有分页输出键（§9.5 原字段里
    没有 `total/page/size`），故服务层不分页——该缺口已列入交付报告交设计方裁定。
    """
    row = await load_execution(db, user, execution_id, action="read")
    target = _text(row.get("id"))
    placement = _json_obj(row.get("bus_placement"))
    manifest = _json_obj(row.get("bus_manifest"))
    bus_state = _text(row.get("bus_state"))

    at = timeutil.now()
    # 授权已由 `load_execution` 完成；指纹只用于绑定快照，避免跨查看者复用别人的快照
    snapshot = bus_snapshot.build(
        [target],
        scope_fingerprint=bus_snapshot.fingerprint("execution", _account(user), target),
        at=at,
    )
    if snapshot.series > series_limit:
        raise _budget_exceeded(
            f"序列数 {snapshot.series} 超出 series_limit={series_limit}，请缩小范围后重试"
        )

    legs = _legs_of(snapshot, target)
    quality = str(snapshot.quality or "unknown")
    reason = _opt_text(snapshot.quality_reason)
    observation = _broker_observation(bus_state, legs, quality)

    max_bytes = _opt_int(manifest.get("max_bytes"))
    # 快照体系不采 stream 级 first_seq/last_seq/messages/bytes（契约 §9.5 :1248 只用于
    # 诊断，且禁止用 last_seq - ack_floor 推 lag），因此这里一律 null，不自造数字。
    stream_bytes: int | None = None
    water_pct: float | None = None
    if stream_bytes is not None and max_bytes is not None and max_bytes > 0:
        water_pct = round(stream_bytes / max_bytes * 100, 2)

    return {
        "execution_id": target,
        "bus_placement": placement,
        "bus_state": bus_state,
        "bus_manifest": manifest,
        "stream": _opt_text(placement.get("stream")),
        "broker_observation": observation,
        "first_seq": None,
        "last_seq": None,
        "messages": None,
        "bytes": stream_bytes,
        "max_bytes": max_bytes,
        "water_pct": water_pct,
        "sampled_at": _time_text(snapshot.sampled_at),
        "last_error": _observation_error(observation, reason),
        "consumers": await _bus_consumers(db, row, manifest),
        # ---- §9.14 :1879 起的实时快照追加字段（键集固定，缺样本不删键） ----
        "snapshot_id": _text(snapshot.snapshot_id),
        "measurement_window": _measurement_window(legs),
        "quality": quality,
        "quality_reason": reason,
        "coverage": _coverage(legs),
        "producer_broker": legs.get(PRODUCER_LEG) or _empty_leg(PRODUCER_LEG, reason or "no_samples"),
        "broker_consumer": legs.get(CONSUMER_LEG) or _empty_leg(CONSUMER_LEG, reason or "no_samples"),
        "last_good": _last_good(target, at),
    }


# ---- layout（纯读展示） ----------------------------------------------------


def _barrier_state(state: Any) -> str:
    text = _text(state).lower()
    return text or "pending"


_STAGE_PHASES = frozenset({"waiting", "protected", "reserved", "inactive"})


def _scheduling_projection(
    admission: dict[str, Any] | None,
    *,
    execution_id: str,
    stage_id: str,
    protected_owner: tuple[str, str],
) -> dict[str, Any]:
    """`stages[].scheduling`（契约 §9.7）：只投影已持久化的事实，不排队、不求解。

    没有准入行 = 该 stage 还没入队（未 ready_at），phase 报 `inactive`、时间字段 null。
    求解中的布局不写入 `assignment_json`，所以这里也不会展示「部分布局已放置」。
    """
    if not admission:
        return {
            "policy_version": None,
            "phase": "inactive",
            "reason": None,
            "ready_at": None,
            "colocate_deadline": None,
            "protected": False,
            "protection_revision": 0,
            "decision_revision": 0,
            "decided_at": None,
            "assignment": None,
        }
    phase = _text(admission.get("phase")) or "inactive"
    if phase not in _STAGE_PHASES:
        phase = "inactive"
    assignment_raw = _json_obj(admission.get("assignment_json"))
    # 只有已提交的完整布局才对外可见：phase='reserved' 且 assignment 非空。
    assignment = (
        {str(key): str(value) for key, value in sorted(assignment_raw.items())}
        if phase == "reserved" and assignment_raw
        else None
    )
    owner_here = protected_owner == (execution_id, stage_id)
    return {
        "policy_version": _opt_text(admission.get("policy_version")),
        "phase": phase,
        "reason": _opt_text(admission.get("reason")),
        "ready_at": _time_text(admission.get("ready_at")),
        "colocate_deadline": _time_text(admission.get("colocate_deadline")),
        "protected": bool(admission.get("protected")) or owner_here,
        "protection_revision": _int(admission.get("protection_revision")),
        "decision_revision": _int(admission.get("decision_revision")),
        "decided_at": _time_text(admission.get("decided_at")),
        "assignment": assignment,
    }


async def get_layout(db: Any, user: dict[str, Any] | None, execution_id: str) -> dict[str, Any]:
    row = await load_execution(db, user, execution_id, action="read")

    reservations = await db.fetch_all(
        "SELECT id, stage_id, node_id, placement_revision, slots FROM dfc_stage_node_reservation"
        " WHERE execution_id = %s AND state = 'active' ORDER BY stage_id, node_id",
        (execution_id,),
    )
    steps = await db.fetch_all(
        "SELECT * FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    reservation_by_id = {_text(item.get("id")): item for item in reservations}
    node_ids = sorted({_text(item.get("node_id")) for item in reservations if item.get("node_id")})
    nodes: dict[str, dict[str, Any]] = {}
    reserved: dict[str, int] = {}
    if node_ids:
        node_rows = await db.fetch_all(
            "SELECT * FROM dfc_node WHERE id = ANY(%s)",
            (node_ids,),
        )
        nodes = {_text(item.get("id")): item for item in node_rows}
        # 未释放预留槽位账（与 §9.6 节点 DTO 同口径）：state 只有 active/released 两态
        for item in await db.fetch_all(
            "SELECT node_id, COALESCE(sum(slots), 0) AS slots FROM dfc_stage_node_reservation"
            " WHERE state = 'active' AND node_id = ANY(%s) GROUP BY node_id",
            (node_ids,),
        ):
            reserved[_text(item.get("node_id"))] = max(0, _int(item.get("slots")))

    kinds = {
        _text(item.get("step_id")): _text(item.get("kind"))
        for item in await db.fetch_all(
            "SELECT step_id, kind FROM dfc_flow_step WHERE flow_id = %s",
            (_text(row.get("flow_id")),),
        )
    }

    stage_map: dict[str, dict[str, Any]] = {}
    for reservation in reservations:
        stage_id = _text(reservation.get("stage_id"))
        entry = stage_map.setdefault(
            stage_id,
            {
                "stage_id": stage_id,
                "state": "active",
                "resident_steps": [],
                "reservations": 0,
                "placement_revision": 0,
            },
        )
        entry["reservations"] += 1
        entry["placement_revision"] = max(
            entry["placement_revision"], _int(reservation.get("placement_revision"))
        )

    node_steps: dict[str, list[dict[str, Any]]] = {}
    step_node: dict[str, str] = {}
    for step in steps:
        reservation = reservation_by_id.get(_text(step.get("reservation_id")))
        if reservation is None:
            continue
        node_id = _text(reservation.get("node_id"))
        stage_id = _text(reservation.get("stage_id"))
        step_id = _text(step.get("step_id"))
        step_node[step_id] = node_id
        node_steps.setdefault(node_id, []).append(
            {
                "step": step_id,
                "stage_id": stage_id,
                "kind": kinds.get(step_id) or "transform",
                "status": _text(step.get("status")),
            }
        )
        entry = stage_map.get(stage_id)
        if entry is not None and step_id not in entry["resident_steps"]:
            entry["resident_steps"].append(step_id)

    # 调度策略投影（契约 §9.7）：纯读，不排队/不求解/不续年龄（设计 :1219）。
    admission_rows = await db.fetch_all(
        "SELECT * FROM dfc_stage_admission WHERE execution_id = %s ORDER BY stage_id",
        (execution_id,),
    )
    admissions = {_text(item.get("stage_id")): dict(item) for item in admission_rows}
    control_row = await db.fetch_one("SELECT * FROM dfc_policy_control WHERE id = 1")
    control = dict(control_row) if control_row else {}
    protected_owner = (
        _text(control.get("protection_owner_execution_id")),
        _text(control.get("protection_owner_stage_id")),
    )
    for stage_id, entry in stage_map.items():
        entry["scheduling"] = _scheduling_projection(
            admissions.get(stage_id),
            execution_id=_text(row.get("id")),
            stage_id=stage_id,
            protected_owner=protected_owner,
        )
    # 已入队但尚未授租的 stage（waiting/protected）按定义没有 active reservation 行，
    # 不补进来就永远看不到 `colocate_wait` 这类原因；契约 §9.7 的 phase 闭集已包含它们。
    # 只补有准入行的 stage，state 用 `queued` 区分「尚无真实预留」，不冒充 active。
    for stage_id, admission in admissions.items():
        if stage_id in stage_map:
            continue
        stage_map[stage_id] = {
            "stage_id": stage_id,
            "state": "queued",
            "resident_steps": [],
            "reservations": 0,
            "placement_revision": 0,
            "scheduling": _scheduling_projection(
                admission,
                execution_id=_text(row.get("id")),
                stage_id=stage_id,
                protected_owner=protected_owner,
            ),
        }

    node_items = []
    for node_id in sorted(node_steps):
        node = nodes.get(node_id)
        if node is None:
            continue
        capacity = capacity_of(node)
        quota = _int(node.get("quota"), 1)
        reserved_slots = max(0, _int(reserved.get(node_id)))
        node_items.append(
            {
                "node": node_id,
                "host": _text(node.get("ip")),
                "quota": quota,
                # 配额字段与 §9.6 节点 DTO 同口径（契约 §9.5 :1175）
                "quota_source": _opt_text(node.get("quota_source")) or QUOTA_SOURCE_DEFAULT,
                "quota_revision": _int(node.get("quota_revision")),
                "effective_quota": quota,
                "active_reserved_slots": reserved_slots,
                "available_slots": max(0, quota - reserved_slots),
                "quota_cap": capacity["quota_cap"],
                "capacity_status": capacity["capacity_status"],
                "running": _int(node.get("running")),
                "sampled_at": _time_text(node.get("sampled_at")),
                "sample_attempt_at": _time_text(node.get("sample_attempt_at")),
                "last_error": _opt_text(node.get("last_error")),
                # 机器事实未知一律 null，不编造默认值
                "cpu_logical_cores": capacity["cpu_cores"],
                "cpu_cores": capacity["cpu_cores"],
                "cpu_pct": capacity["cpu_pct"],
                "mem_used_mb": capacity["mem_used_mb"],
                "mem_total_mb": capacity["mem_total_mb"],
                "steps": node_steps.get(node_id, []),
            }
        )

    edge_stats = {
        _text(item.get("edge_id")): item
        for item in await db.fetch_all(
            "SELECT edge_id, count(*) AS chunks, coalesce(sum(bytes), 0) AS bytes"
            " FROM dfc_exec_chunk WHERE execution_id = %s GROUP BY edge_id",
            (execution_id,),
        )
    }
    edge_rows = await db.fetch_all(
        "SELECT edge_id, from_step, to_step, role FROM dfc_flow_edge"
        " WHERE flow_id = %s ORDER BY edge_id",
        (_text(row.get("flow_id")),),
    )
    edges = []
    for edge in edge_rows:
        edge_id = _text(edge.get("edge_id"))
        stat = edge_stats.get(edge_id) or {}
        from_node = step_node.get(_text(edge.get("from_step")))
        to_node = step_node.get(_text(edge.get("to_step")))
        edges.append(
            {
                "edge_id": edge_id,
                "from": _text(edge.get("from_step")),
                "to": _text(edge.get("to_step")),
                "role": _text(edge.get("role")),
                "same_node": from_node is not None and from_node == to_node,
                "chunks": _int(stat.get("chunks")),
                "bytes": _int(stat.get("bytes")),
            }
        )

    table_inputs = await db.fetch_all(
        "SELECT step_id, from_step FROM dfc_flow_step_input"
        " WHERE flow_id = %s AND role = 'table' ORDER BY step_id, from_step",
        (_text(row.get("flow_id")),),
    )
    manifests: dict[str, dict[str, Any]] = {}
    for item in await db.fetch_all(
        "SELECT step_id, input_identity, manifest_sha256, state FROM dfc_transform_input"
        " WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    ):
        manifests.setdefault(_text(item.get("step_id")), item)
    barriers = []
    for table_input in table_inputs:
        step_id = _text(table_input.get("step_id"))
        matched = manifests.get(step_id) or {}
        barriers.append(
            {
                "upstream": _text(table_input.get("from_step")),
                "downstream": step_id,
                "manifest_identity": _opt_text(matched.get("input_identity")),
                "manifest_sha256": _opt_text(matched.get("manifest_sha256")),
                "state": _barrier_state(matched.get("state")),
            }
        )

    return {
        "execution_id": _text(row.get("id")),
        "run_id": _text(row.get("run_id")),
        "home_node": _opt_text(row.get("home_node")),
        "bus_placement": _json_obj(row.get("bus_placement")),
        "bus_state": _text(row.get("bus_state")),
        "stages": [stage_map[key] for key in sorted(stage_map)],
        "nodes": node_items,
        "edges": edges,
        "table_barriers": barriers,
    }
