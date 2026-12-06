"""外部结果交付与 unknown 对账（契约 §9.12）。

**位置。** 外部交付是执行链路的 **sink side effect**，不是平台级结果仓库：
`dfc_sink_delivery` 只记「这一 execution/step/attempt/epoch 往目标写了什么、
写成了多少行、哪些行结果不明」，不保存可供 BI 查询的整表，也不保存明文定位符。
与 `dfc_sink_effect`（§7 运行时 chunk 级意图账本）分工不同：后者是重放/幂等
用的 chunk 收据，前者是面向人复核的交付事实账本。

**三条不能漂移的口径**（契约 §9.12 计数定义）：

1. `target_json` / `external_location_json` 是**冻结**结构。来源、目标、分区/范围
   与写入证明绑定 execution/release/step/attempt/epoch；读路径只能原样取用，
   绝不按当前 datasource 配置重算（否则历史交付会随配置漂移）。
2. 行数各列语义互斥：`driver_affected_rows` 允许 `NULL`（驱动不提供时**不能**
   假称等于输入行数）；`unknown_rows` 是「结果不明」的范围，不得改写成失败或
   成功，也不自动重试。
3. 对账结论必须可追溯：`confirmed_applied` / `confirmed_not_applied` /
   `manual_compensation` 三态强制 `reconciled_by` + `reconciled_at`
   （DDL `ck_delivery_reconciled_traceable`），本模块是唯一写这四列的地方。

**为什么定位符要脱敏。** 契约要求 locator 中的地址/账号/桶 key/SQL 参数一律脱敏：
这些字段是「证明写到了哪里」的凭据，不是给人直连目标用的连接串。脱敏在这里做，
而且**只在响应侧**做——库里保留原值，因为对账/补偿需要精确目标，但 API 永远
不把它原样回给浏览器。

**幂等/事务。** `reconcile` / `compensate` 由 handler 包在 `idempotency.run` 的
事务里调用，本模块的函数只接收 `conn`，不自己开事务、不自己发审计之外的副作用。
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Sequence

from psycopg.types.json import Jsonb

from dfc.common import ids, jsonx, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.exec import execution as execution_service
from dfc.services.workspace import scope

#: `preview` 的 limit 默认/上限（契约 §9.12：默认 50、上限 200、>200 夹取）
PREVIEW_DEFAULT_LIMIT = 50
PREVIEW_MAX_LIMIT = 200

#: 预览资格保留窗口。契约要求「超期或无权限统一 404 preview_unavailable」，
#: 而本平台**不存储**预览样本（DDL 无样本列），因此只有 `preview_rows` 这个计数
#: 与产生它的时间窗可以用来判定「还允不允许再看」。窗口取 5 分钟：sink 侧的
#: 有界读取授权本就是短时的，过期即视为无权。
PREVIEW_TTL_SECONDS = 300

#: 对账决策枚举（与 DDL `ck_delivery_reconciliation_state` 一致）
RECONCILE_DECISIONS = ("confirmed_applied", "confirmed_not_applied", "manual_compensation")
RECONCILIATION_STATES = (
    "none",
    "required",
    "confirmed_applied",
    "confirmed_not_applied",
    "manual_compensation",
)
#: 已完成对账（可发起补偿）的两态
RECONCILED_STATES = ("confirmed_applied", "manual_compensation")

#: 对账/补偿请求里**不接受**的字段：凭据、自由 SQL、命令。命中即 400。
#: 契约原文：「凭据/自由 SQL/命令字段不接受」「平台不通用执行 SQL/脚本」。
FORBIDDEN_REQUEST_FIELDS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "credential",
    "credentials",
    "sql",
    "query",
    "statement",
    "command",
    "cmd",
    "script",
    "shell",
    "argv",
    "exec",
    "dsn",
    "connection_string",
)

#: 脱敏：键名命中即整值替换
SENSITIVE_KEY_HINTS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "credential",
    "authorization",
    "account",
    "username",
    "user",
    "bucket_key",
    "access_key",
    "private",
    "dsn",
    "connection_string",
    "command",
    "sql",
    "query",
)
#: 脱敏：值按「地址」处理（保留协议与端口，主机名/账号打码）
ADDRESS_KEY_HINTS = ("target", "address", "endpoint", "host", "url", "uri", "broker", "brokers")
MASK = "***"
_URL_RE = re.compile(r"^(?P<scheme>[A-Za-z][\w+.\-]*://)(?P<host>[^/?#]*)(?P<rest>.*)$")


# --------------------------------------------------------------------------- #
# 连接适配（Database 快捷方法与 psycopg 事务连接都可用）
# --------------------------------------------------------------------------- #
async def _fetch_one(handle: Any, sql: str, params: Sequence[Any]) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


async def _execute(handle: Any, sql: str, params: Sequence[Any]) -> int:
    if hasattr(handle, "execute") and hasattr(handle, "fetch_one"):
        return int(await handle.execute(sql, params) or 0)
    cursor = await handle.execute(sql, params)
    return int(cursor.rowcount or 0)


# --------------------------------------------------------------------------- #
# 序列化/脱敏
# --------------------------------------------------------------------------- #
def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _opt_text(value: Any) -> str | None:
    return None if value is None else str(value)


def _opt_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _ts_text(value: Any) -> str | None:
    """`TIMESTAMPTZ` → 文本。响应体要过 `json.dumps`，`datetime` 直接进会 500。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


def _json_obj(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _mask_address(value: Any) -> Any:
    """地址类定位符脱敏：保留协议与端口，主机名与查询串打码。"""
    if value is None or value == "":
        return value
    text = str(value)
    if "?" in text:
        head, _sep, _tail = text.partition("?")
        text = f"{head}?{MASK}"
    match = _URL_RE.match(text)
    if match:
        host = match.group("host")
        if "@" in host:  # 账号@主机：账号也是凭据
            host = f"{MASK}@{host.split('@', 1)[1]}"
        base, sep, port = host.rpartition(":")
        host = f"{MASK}{sep}{port}" if sep and port.isdigit() else MASK
        return f"{match.group('scheme')}{host}{match.group('rest')}"
    return MASK


def redact(value: Any, *, key: str = "", depth: int = 0) -> Any:
    """递归脱敏。库内原值不动，只处理响应（契约 §9.12 的 locator 脱敏要求）。"""
    low = key.lower()
    if any(hint in low for hint in SENSITIVE_KEY_HINTS):
        return None if value is None else MASK
    if low in ADDRESS_KEY_HINTS:
        if isinstance(value, (dict, list)):
            return redact(value, key="", depth=depth + 1)
        return _mask_address(value)
    if depth >= 6:
        return MASK
    if isinstance(value, dict):
        return {str(k): redact(v, key=str(k), depth=depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item, key=key, depth=depth + 1) for item in value]
    return value


# --------------------------------------------------------------------------- #
# 对象拼装
# --------------------------------------------------------------------------- #
def _target_block(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "datasource_id": _opt_text(raw.get("datasource_id")),
        "source_class": _opt_text(raw.get("source_class")),
        "display_name": _opt_text(raw.get("display_name")),
        "table_or_collection": _opt_text(raw.get("table_or_collection")),
        "topic": _opt_text(raw.get("topic")),
    }


def _location_block(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": _opt_text(raw.get("kind")),
        "target": _opt_text(raw.get("target")),
        "partition": raw.get("partition"),
        "key_range": raw.get("key_range"),
        "object_version": _opt_text(raw.get("object_version")),
        "release_snapshot_id": _opt_text(raw.get("release_snapshot_id")),
        "snapshot_schema_version": _opt_int(raw.get("snapshot_schema_version")),
        "datasource_id": _opt_text(raw.get("datasource_id")),
        "datasource_revision": _opt_int(raw.get("datasource_revision")),
        "schema_hash": _opt_text(raw.get("schema_hash")),
        "write_hash": _opt_text(raw.get("write_hash")),
    }





def _safe_error(row: dict[str, Any]) -> dict[str, Any]:
    """安全错误码：只暴露分类，不回显外部 driver 的错误文本（契约要求）。"""
    state = _text(row.get("sink_state")).lower()
    mapping = {
        "failed": ("sink_failed", True),
        "rejected": ("sink_rejected", False),
        "unknown": ("sink_unknown", False),
        "blocked_unknown": ("sink_unknown", False),
        "cancelled": ("sink_cancelled", False),
        "lost": ("sink_lost", True),
    }
    code, retriable = mapping.get(state, ("sink_state_unknown", False))
    return {"code": code, "retriable": retriable, "detail_available": False}


def delivery_item(row: dict[str, Any]) -> dict[str, Any]:
    """`GET /executions/{id}/deliveries` 的条目：字段与契约 §9.12 一致。"""
    target = _target_block(_json_obj(row.get("target_json")))
    location = _location_block(_json_obj(row.get("external_location_json")))
    return {
        "delivery_id": _text(row.get("delivery_id")),
        "execution_id": _text(row.get("execution_id")),
        "step_id": _text(row.get("step_id")),
        "attempt": int(row.get("attempt") or 0),
        "epoch": int(row.get("epoch") or 0),
        "workspace_id": _opt_text(row.get("workspace_id")),
        "target": redact(target),
        "external_location": redact(location),
        "input_rows_confirmed": _opt_int(row.get("input_rows_confirmed")),
        "driver_affected_rows": _opt_int(row.get("driver_affected_rows")),
        "failed_rows": _opt_int(row.get("failed_rows")),
        "unknown_rows": _opt_int(row.get("unknown_rows")),
        "preview_rows": _opt_int(row.get("preview_rows")),
        "preview_kind": _opt_text(row.get("preview_kind")),
        "sink_state": _text(row.get("sink_state")),
        "reconciliation_state": _text(row.get("reconciliation_state") or "none"),
        "started_at": _ts_text(row.get("started_at")),
        "completed_at": _ts_text(row.get("completed_at")),
        "trace_id": _text(row.get("trace_id")),
    }


# 提案状态 → 契约 §9.12 :1780 要求的「核验闭环后」可见状态。
# 落库值只能是 `dfc_sink_delivery.reconciliation_state` 允许的五个结论，
# `resolved_*` 是**读时派生**的展示态，不新增列、不改既有 CHECK。
RESOLVED_STATE_BY_DECISION = {
    "confirmed_applied": "resolved_applied",
    "confirmed_not_applied": "resolved_not_applied",
    "manual_compensation": "compensation_required",
}
PROPOSAL_VISIBLE_STATE = {
    "proposed": "checking",
    "rejected": "rejected",
    "superseded": "superseded",
}


def _reconciliation_summary(
    row: dict[str, Any], proposal: dict[str, Any] | None
) -> dict[str, Any] | None:
    """安全的提案/批准摘要（契约 §9.12 :1780、:1789）。

    只回身份、决定、状态、时间与计数、以及**已脱敏**的隔离证据摘要；不回地址、
    账号、任意 URL 原文（证据摘要在写入时已由 `_evidence_summary` 收敛）。
    """
    if not proposal:
        return None
    decision = _text(proposal.get("decision"))
    state = _text(proposal.get("state"))
    if state == "approved":
        visible = RESOLVED_STATE_BY_DECISION.get(decision) or state
    else:
        visible = PROPOSAL_VISIBLE_STATE.get(state, state or "checking")
    return {
        "reconciliation_id": _text(proposal.get("reconciliation_id")),
        "decision": decision or None,
        "state": visible,
        "proposal_hash": _text(proposal.get("proposal_hash")) or None,
        "approved_plan_id": _opt_text(proposal.get("approved_plan_id")),
        "proposed_by": _text(proposal.get("proposed_by")) or None,
        "proposed_at": _ts_text(proposal.get("proposed_at")),
        "reviewed_by": _opt_text(proposal.get("reviewed_by")),
        "reviewed_at": _ts_text(proposal.get("reviewed_at")),
        "effect_count": _opt_int(proposal.get("effect_count")),
        "isolation_evidence_summary": _opt_text(
            proposal.get("isolation_evidence_summary")
        ),
    }


def delivery_detail(
    row: dict[str, Any], proposal: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET .../deliveries/{delivery_id}`：条目 + 受控证明摘要 + 状态 revision + 提案摘要。"""
    item = delivery_item(row)
    location = _location_block(_json_obj(row.get("external_location_json")))
    # 受控证明摘要：只给「写入身份/版本」这几个可用于复核的摘要，不含地址与账号
    item["proof_summary"] = {
        "write_hash": location.get("write_hash"),
        "schema_hash": location.get("schema_hash"),
        "object_version": location.get("object_version"),
        "release_snapshot_id": location.get("release_snapshot_id"),
        "snapshot_schema_version": location.get("snapshot_schema_version"),
        "datasource_id": location.get("datasource_id"),
        "datasource_revision": location.get("datasource_revision"),
    }
    item["error"] = _safe_error(row)
    item["reconciled_by"] = _opt_text(row.get("reconciled_by"))
    item["reconciled_at"] = _ts_text(row.get("reconciled_at"))
    # 对账摘要：id/hash/批准计划都是落库的真实提案信息（契约 §9.12 :1789），
    # 不再按 revision 派生；三者在没有提案时都是 None。
    item["reconciliation_id"] = _opt_text(row.get("current_reconciliation_id"))
    item["proposal_hash"] = _opt_text(row.get("proposal_hash"))
    item["approved_plan_id"] = _opt_text(row.get("approved_plan_id"))
    item["state_revision"] = _opt_int(row.get("state_revision"))
    # 安全的提案/复核摘要：契约 §9.12 :1780 要求详情回出 closure 状态，
    # 没有提案时显式 None（不伪造 checking）。
    item["reconciliation_summary"] = _reconciliation_summary(row, proposal)
    item["compensation"] = redact(_json_obj(row.get("compensation_json"))) or None
    item["revision"] = int(row.get("revision") or 0)
    return item


# --------------------------------------------------------------------------- #
# 可见性
# --------------------------------------------------------------------------- #
async def _load_execution_for_deliveries(
    handle: Any, user: dict[str, Any] | None, execution_id: str
) -> dict[str, Any]:
    """复用执行服务的归属判定，再叠加 workspace 成员判定。

    契约：「E-R 且 workspace 可见」「缺权限 404」。执行不可见由
    `execution.load_execution` 抛 404 处理；空间不可见这里同样收敛成 404，
    避免用 403 泄露「这条交付属于哪个空间」。
    """
    execution = await execution_service.load_execution(handle, user, execution_id)
    visible = await scope.member_workspace_ids(handle, user)
    if visible is not None:
        workspace_id = _text(execution.get("workspace_id"))
        if workspace_id not in visible:
            raise ApiError("execution.not_found", f"执行 {execution_id} 不存在")
    return execution


async def _load_delivery(
    handle: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    delivery_id: str,
    *,
    for_update: bool = False,
) -> dict[str, Any]:
    await _load_execution_for_deliveries(handle, user, execution_id)
    sql = "SELECT * FROM dfc_sink_delivery WHERE execution_id = %s AND delivery_id = %s"
    if for_update:
        sql += " FOR UPDATE"
    row = await _fetch_one(handle, sql, (execution_id, delivery_id))
    if row is None:
        raise ApiError("delivery.not_found", f"交付 {delivery_id} 不存在")
    visible = await scope.member_workspace_ids(handle, user)
    if visible is not None and _text(row.get("workspace_id")) not in visible:
        raise ApiError("delivery.not_found", f"交付 {delivery_id} 不存在")
    return row


# --------------------------------------------------------------------------- #
# 读：清单 / 详情 / 预览
# --------------------------------------------------------------------------- #
async def list_deliveries(
    handle: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    step_id: str | None = None,
    state: str | None = None,
    page: int = 1,
    size: int = 20,
) -> dict[str, Any]:
    """`GET /executions/{id}/deliveries`。`state` 过滤 `sink_state` 与
    `reconciliation_state` 两者——契约只写 `state?`，两列都可能被人叫「状态」，
    同时匹配比猜一个更安全（不会把用户想看的行过滤掉）。"""
    await _load_execution_for_deliveries(handle, user, execution_id)
    where = ["execution_id = %s"]
    params: list[Any] = [execution_id]
    if step_id:
        where.append("step_id = %s")
        params.append(step_id)
    if state:
        where.append("(sink_state = %s OR reconciliation_state = %s)")
        params.extend([state, state])
    visible = await scope.member_workspace_ids(handle, user)
    if visible is not None:
        if not visible:
            return {"items": [], "total": 0, "page": page, "size": size}
        where.append("workspace_id = ANY(%s)")
        params.append(sorted(visible))
    clause = " AND ".join(where)
    total_row = await _fetch_one(
        handle, f"SELECT count(*) AS n FROM dfc_sink_delivery WHERE {clause}", params
    )
    rows = await _fetch_all(
        handle,
        f"SELECT * FROM dfc_sink_delivery WHERE {clause}"
        " ORDER BY step_id, attempt, epoch, delivery_id LIMIT %s OFFSET %s",
        [*params, size, max(page - 1, 0) * size],
    )
    return {
        "items": [delivery_item(row) for row in rows],
        "total": int((total_row or {}).get("n") or 0),
        "page": page,
        "size": size,
    }


async def get_delivery(
    handle: Any, user: dict[str, Any] | None, execution_id: str, delivery_id: str
) -> dict[str, Any]:
    """`GET .../deliveries/{delivery_id}`。"""
    row = await _load_delivery(handle, user, execution_id, delivery_id)
    proposal = None
    reconciliation_id = _opt_text(row.get("current_reconciliation_id"))
    if reconciliation_id:
        proposal = await _fetch_one(
            handle,
            "SELECT reconciliation_id, decision, state, proposal_hash,"
            " approved_plan_id, proposed_by, proposed_at, reviewed_by,"
            " reviewed_at, effect_count, isolation_evidence_summary"
            " FROM dfc_delivery_reconciliation WHERE reconciliation_id = %s",
            (reconciliation_id,),
        )
    return delivery_detail(row, proposal)


async def preview_delivery(
    handle: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    delivery_id: str,
    *,
    limit: int | None = None,
) -> dict[str, Any]:
    """`GET .../deliveries/{delivery_id}/preview`。

    **本平台不存储预览样本**（`dfc_sink_delivery` 没有样本列，迁移冻结），因此
    这里只可能返回「安全计数」：`rows` 恒为空、`row_count` = 实际返回行数 0、
    `truncated` = 是否还有未返回的样本。契约允许这条降级路径（「默认仅返回安全
    计数，不为预览全表重查目标」），但把 `available`/`note` 显式写出来，避免前端
    把空数组误当成「目标里没有数据」。

    超期（`completed_at` 早于 `PREVIEW_TTL_SECONDS`）或无预览资格
    （`preview_kind` / `preview_rows` 缺失）统一 404 `delivery.preview_unavailable`。
    """
    effective = PREVIEW_DEFAULT_LIMIT if limit is None else int(limit)
    if effective < 1:
        raise bad_param("limit", "必须是正整数")
    effective = min(effective, PREVIEW_MAX_LIMIT)

    row = await _load_delivery(handle, user, execution_id, delivery_id)
    preview_kind = _opt_text(row.get("preview_kind"))
    preview_rows = _opt_int(row.get("preview_rows"))
    if preview_kind not in ("sample", "bounded_prefix") or preview_rows is None:
        raise ApiError("delivery.preview_unavailable", "该交付没有可授权的有界预览")
    completed = row.get("completed_at")
    if isinstance(completed, datetime):
        age = (datetime.now(timezone.utc) - completed).total_seconds()
        if age > PREVIEW_TTL_SECONDS:
            raise ApiError("delivery.preview_unavailable", "交付预览资格已超期")
    return {
        "delivery_id": _text(row.get("delivery_id")),
        "columns": [],
        "rows": [],
        "row_count": 0,
        "truncated": preview_rows > 0,
        "preview_kind": preview_kind,
        "source_sampled_at": _ts_text(row.get("completed_at") or row.get("started_at")),
        "limit": effective,
        "available": False,
        "note": "平台不保存交付样本，仅提供安全计数；预览为空不代表目标无数据",
        "safe_counts": {
            "input_rows_confirmed": _opt_int(row.get("input_rows_confirmed")),
            "driver_affected_rows": _opt_int(row.get("driver_affected_rows")),
            "failed_rows": _opt_int(row.get("failed_rows")),
            "unknown_rows": _opt_int(row.get("unknown_rows")),
            "preview_rows": preview_rows,
        },
    }


# --------------------------------------------------------------------------- #
# 写：对账 / 补偿（调用方在 idempotency 事务内）
# --------------------------------------------------------------------------- #
def _require_no_forbidden_fields(payload: dict[str, Any]) -> None:
    """凭据/自由 SQL/命令字段一律拒绝（契约明文）。"""
    for name in payload:
        if str(name).strip().lower() in FORBIDDEN_REQUEST_FIELDS:
            raise bad_param(str(name), "不接受凭据、自由 SQL 或命令字段")


def _require_reason(payload: dict[str, Any], field: str) -> str:
    value = _text(payload.get(field)).strip()
    if not value:
        raise bad_param(field, "必须填写非空理由")
    if len(value) > 500:
        raise bad_param(field, "理由不能超过 500 字")
    return value


# 同一路由上的三个动作（契约 §9.12 `:1784-1790`）。
RECONCILE_ACTIONS = ("propose", "approve", "reject")

# approve 之后冻结的 effect 应该被改成什么（迁移 0009 CHECK 要求全大写）。
EFFECT_APPLIED_BY_DECISION = {
    "confirmed_applied": "SUCCEEDED",
    "confirmed_not_applied": "KNOWN_FAILED",
}

# 批准结论落定后交付的 sink 终态（契约 §9.12 `:1787`/`:1803`「仅当所有 effect
# 终结」）：只有 `confirmed_applied` 才允许置 `succeeded`，
# `confirmed_not_applied` 置 `failed`；`manual_compensation` 只是**批准了计划**，
# 补偿实际完成前交付仍是「结果不明」，因此不在这里推进（契约「仅批准仍
# compensation_required」）。
SINK_STATE_BY_DECISION = {
    "confirmed_applied": "succeeded",
    "confirmed_not_applied": "failed",
}

#: 仍未终结的收据状态（`dfc_sink_effect.state` 的迁移 0009 闭集成员）。
UNKNOWN_EFFECT_STATE = "BLOCKED_UNKNOWN"

#: 执行侧对账门禁：申请只能来自被隔离阻塞的执行（契约 §9.12 `:1794`
#: 「申请必须来自隔离执行」）。`blocked_unknown` 正是运行时在 sink 结果不明时
#: 置上的门禁状态（`dfc/runtime/worker/finalize.py`）。
ISOLATED_RECOVERY_STATE = "blocked_unknown"

# 提案的终态（`proposed` 之外都不再允许复核）。
PROPOSAL_OPEN_STATE = "proposed"


def _effect_key(effect: dict[str, Any]) -> tuple[str, str, str, str]:
    """`dfc_sink_effect` 的主键四元组。"""
    return (
        _text(effect.get("execution_id")),
        _text(effect.get("step_id")),
        _text(effect.get("partition_id")),
        _text(effect.get("chunk_id")),
    )


def _effect_identity(effect: dict[str, Any]) -> tuple[str, str, int, int]:
    """收据的内容身份：内容摘要 + 幂等键 + 尝试 + 代际。

    批准复核的冻结集与当前集必须**按内容身份**比对：只比主键会让
    「同键换 payload / 幂等键 / 尝试 / 代际」的收据通过复核，等于批准了一份
    没核对过的结论（审查条目 B11）。
    """
    return (
        _text(effect.get("payload_sha256")),
        _text(effect.get("idempotency_key")),
        _opt_int(effect.get("attempt")) or 0,
        _opt_int(effect.get("epoch")) or 0,
    )


def _effect_fingerprint(effect: dict[str, Any]) -> tuple[Any, ...]:
    """收据完整身份：主键四元组 + 内容身份，可直接排序比较。"""
    return (*_effect_key(effect), *_effect_identity(effect))


def _plan_digest(approved_plan: dict[str, Any]) -> str:
    """批准计划摘要：排除计划自身的 `plan_hash` 字段后按当前内容重算（B13）。"""
    body = {key: value for key, value in approved_plan.items() if key != "plan_hash"}
    return jsonx.canonical_digest(body)


def _evidence_summary(raw: Any) -> str:
    """写入隔离证据只留摘要：原文可能含地址与账号，不落库。"""
    if isinstance(raw, str):
        text = raw.strip()
    elif isinstance(raw, dict):
        if not raw:
            raise bad_param("isolation_evidence", "必须提供非空的写入隔离证据")
        try:
            text = jsonx.canonical_bytes(raw).decode("utf-8")
        except ValueError:
            raise bad_param("isolation_evidence", "必须是可规范化的对象") from None
    else:
        raise bad_param("isolation_evidence", "必须是对象或字符串")
    if not text:
        raise bad_param("isolation_evidence", "必须提供非空的写入隔离证据")
    return text[:500]


async def _require_active_member(
    conn: Any, workspace_id: str, user: dict[str, Any] | None, *, reason: str
) -> None:
    """服务层自查目标空间的 active 成员。

    `scope.assert_member` 对 super / auditor 直接放行，而契约 §9.12 要求
    **申请者与复核者都必须是该空间的 active 成员（含 super）**，因此这里
    不借道它，直接读 `dfc_workspace_member`。
    """
    if not user or not _text(user.get("id")):
        raise ApiError("auth.forbidden", "当前账号没有执行该操作的权限")
    row = await _fetch_one(
        conn,
        "SELECT status FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (_text(workspace_id), _text(user.get("id"))),
    )
    if not row or _text(row.get("status")) != "active":
        raise ApiError("auth.forbidden", reason)


async def _freeze_effects(
    conn: Any, execution_id: str, step_id: Any
) -> list[dict[str, Any]]:
    """当前仍处于 `BLOCKED_UNKNOWN` 的 effect（本交付所属步骤）。"""
    sql = (
        "SELECT execution_id, step_id, partition_id, chunk_id, payload_sha256,"
        " idempotency_key, attempt, epoch, state"
        " FROM dfc_sink_effect"
        " WHERE execution_id = %s AND state = 'BLOCKED_UNKNOWN'"
    )
    params: list[Any] = [execution_id]
    if _text(step_id):
        sql += " AND step_id = %s"
        params.append(_text(step_id))
    sql += " ORDER BY step_id, partition_id, chunk_id"
    return list(await _fetch_all(conn, sql, tuple(params)))


async def _open_effects(conn: Any, execution_id: str, step_id: Any = None) -> int:
    """仍未终结（`BLOCKED_UNKNOWN`）的收据数；给了 `step_id` 只数该步骤。

    「逐条 effect 终结」的判定口径与 `_freeze_effects` 完全对齐：同一
    execution（同一 execution 的收据身份由 execution/step/partition/chunk 组成），
    只有全部离开 `BLOCKED_UNKNOWN` 才允许推进终态。
    """
    sql = (
        "SELECT count(*) AS n FROM dfc_sink_effect"
        " WHERE execution_id = %s AND state = %s"
    )
    params: list[Any] = [execution_id, UNKNOWN_EFFECT_STATE]
    if _text(step_id):
        sql += " AND step_id = %s"
        params.append(_text(step_id))
    row = await _fetch_one(conn, sql, tuple(params))
    return int((row or {}).get("n") or 0)


async def _execution_recovery_state(conn: Any, execution_id: str) -> str:
    row = await _fetch_one(
        conn, "SELECT recovery_state FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    return _text((row or {}).get("recovery_state"))


async def _release_recovery_gate(conn: Any, execution_id: str) -> bool:
    """全部 effect 终结且无待对账交付时，把执行门禁从 `blocked_unknown` 放开。

    契约 §9.12 `:1803` 末句：解除相应恢复门禁**不自动恢复执行**——这里只动
    `recovery_state`，不碰 `status`，也不重放在途步骤。

    「待对账」按结论计：只有拿到 `confirmed_applied`/`confirmed_not_applied` 的交付
    才算收口；`manual_compensation` 只是批准了计划（补偿未实际完成），因此仍算待对账。
    """
    if await _open_effects(conn, execution_id):
        return False
    pending = await _fetch_one(
        conn,
        "SELECT count(*) AS n FROM dfc_sink_delivery"
        " WHERE execution_id = %s AND unknown_rows > 0"
        " AND reconciliation_state NOT IN ('confirmed_applied', 'confirmed_not_applied')",
        (execution_id,),
    )
    if int((pending or {}).get("n") or 0):
        return False
    changed = await _execute(
        conn,
        "UPDATE dfc_execution SET recovery_state = 'ready'"
        " WHERE id = %s AND recovery_state = 'blocked_unknown'",
        (execution_id,),
    )
    return bool(changed)


async def _capability(conn: Any, capability_id: str) -> dict[str, Any]:
    """预注册补偿能力：只认 `dfc_delivery_capability` 里启用过的行。"""
    row = await _fetch_one(
        conn,
        "SELECT capability_id, parameters_json, max_parameters, enabled"
        " FROM dfc_delivery_capability WHERE capability_id = %s",
        (capability_id,),
    )
    if not row or not row.get("enabled"):
        raise bad_param("compensation", f"「{capability_id}」不是预注册的补偿能力")
    return row


def _plan_parameters(capability: dict[str, Any], raw: Any) -> dict[str, Any]:
    """按能力声明的参数schema做有界校验：只收声明里的键、必填齐、条数受限。"""
    if not isinstance(raw, dict):
        raise bad_param("compensation", "必须给出 {capability_id, parameters}")
    params = raw.get("parameters")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        raise bad_param("compensation.parameters", "必须是对象")
    schema = _json_obj(capability.get("parameters_json"))
    limit = _opt_int(capability.get("max_parameters")) or 0
    if limit and len(params) > limit:
        raise bad_param("compensation.parameters", f"最多 {limit} 个参数")
    for name in params:
        spec = schema.get(str(name))
        if not isinstance(spec, dict):
            raise bad_param("compensation.parameters", f"不接受参数「{name}」")
        value = params[name]
        if spec.get("type") == "string_list":
            if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
                raise bad_param("compensation.parameters", f"参数「{name}」必须是字符串数组")
            items_limit = _opt_int(spec.get("max_items")) or 0
            if items_limit and len(value) > items_limit:
                raise bad_param("compensation.parameters", f"参数「{name}」最多 {items_limit} 项")
        elif not isinstance(value, str):
            raise bad_param("compensation.parameters", f"参数「{name}」必须是字符串")
    for name, spec in schema.items():
        if isinstance(spec, dict) and spec.get("required") and name not in params:
            raise bad_param("compensation.parameters", f"缺少必填参数「{name}」")
    return dict(params)


def _receipt_summary(raw: Any) -> str | None:
    """外部回执只留摘要（不回链原文，避免把客户侧凭据带进审计与详情）。"""
    if raw is None:
        return None
    if isinstance(raw, dict):
        try:
            text = jsonx.canonical_bytes(raw).decode("utf-8")
        except ValueError:
            raise bad_param("external_receipt", "必须是可规范化的对象") from None
    else:
        text = _text(raw)
    return text[:500] or None


async def reconcile_delivery(
    conn: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    delivery_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST .../deliveries/{delivery_id}/reconcile`（ER-W + Idempotency-Key）。

    同一路由承载契约 §9.12 的三个动作（`action` 缺省 `propose`）：

    - `propose`：落一条 `dfc_delivery_reconciliation` 提案，并把当前仍处于
      `BLOCKED_UNKNOWN` 的收据逐条冻结成 effect 关联；202
      `{reconciliation_id, state:"checking", state_revision, proposal_hash}`。
    - `approve` / `reject`：**必须由另一名有效用户复核**（申请者与复核者都是
      目标空间的 active 成员、都要 `execution.recovery=full`；SUPER 也不得
      自批，auditor 只读）。批准才在同一事务里改交付结论并逐条改
      `dfc_sink_effect`；拒绝只留痕，不解除 unknown。

    只对 `unknown_rows > 0` 的交付有意义：没有 unknown 行就没有「不明结果」
    可对账，直接 409 `delivery.reconciliation_required`（契约「不可对账」
    的口径）。**不触发 sink 重放**——这里只落对账结论与批准计划。
    """
    _require_no_forbidden_fields(payload)
    action = _text(payload.get("action")).strip() or "propose"
    if action not in RECONCILE_ACTIONS:
        raise bad_param("action", "必须是 " + " / ".join(RECONCILE_ACTIONS))
    note = _require_reason(payload, "note")

    row = await _load_delivery(conn, user, execution_id, delivery_id, for_update=True)
    # 权限与成员先判：不给无权限者探测「这条交付要不要对账」的机会。`perm.can`
    # 对 super 恒真、`scope.assert_member` 对 super / auditor 直接放行，因此成员
    # 身份必须在此自查（契约 §9.12 要求含 super）。
    if not perm.can(user, "runtime", "execution.recovery", "maintenance"):
        raise ApiError("auth.forbidden", "当前账号没有复核交付结果的权限")
    workspace_id = _text(row.get("workspace_id"))
    await _require_active_member(
        conn, workspace_id, user, reason="只有该业务空间的 active 成员可以参与对账"
    )
    if not _opt_int(row.get("unknown_rows")):
        raise ApiError(
            "delivery.reconciliation_required",
            "该交付没有结果不明的行，不需要对账",
        )

    account = _text((user or {}).get("account"))
    user_id = _text((user or {}).get("id"))
    state_revision = int(row.get("state_revision") or 1)
    new_state_revision = state_revision + 1
    revision = int(row.get("revision") or 0) + 1

    if action == "propose":
        decision = _text(payload.get("decision")).strip()
        if decision not in RECONCILE_DECISIONS:
            raise bad_param("decision", "必须是 " + " / ".join(RECONCILE_DECISIONS))
        evidence = _evidence_summary(payload.get("isolation_evidence"))
        receipt = payload.get("external_receipt")
        if receipt is not None and not isinstance(receipt, (dict, str)):
            raise bad_param("external_receipt", "必须是对象或字符串")

        compensation = payload.get("compensation")
        approved_plan: dict[str, Any] | None = None
        if decision == "manual_compensation":
            if not isinstance(compensation, dict):
                raise bad_param(
                    "compensation", "manual_compensation 必须指定预注册的补偿能力"
                )
            capability_id = _text(compensation.get("capability_id")).strip()
            if not capability_id:
                raise bad_param("compensation", "必须给出 capability_id")
            capability = await _capability(conn, capability_id)
            approved_plan = {
                "capability_id": capability_id,
                "parameters": _plan_parameters(capability, compensation),
            }
        elif compensation is not None:
            raise bad_param(
                "compensation", "只有 manual_compensation 可以指定补偿计划"
            )

        # 契约 §9.12 `:1794`「申请必须来自隔离执行」：旧 writer 已停止、外部写已
        # 隔离才轮得到人工结论。只在提案侧强制——复核/驳回作用于已冻结的提案，
        # 其前置条件在提案受理时已经成立。
        recovery_state = await _execution_recovery_state(conn, execution_id)
        if recovery_state != ISOLATED_RECOVERY_STATE:
            raise ApiError(
                "delivery.reconciliation_required",
                "该执行当前不在隔离阻塞状态（recovery_state=blocked_unknown），"
                "不能发起对账提案",
            )

        scope.require_revision_match(
            payload.get("expected_state_revision"),
            state_revision,
            err="delivery.reconciliation_required",
        )

        effects = await _freeze_effects(conn, execution_id, row.get("step_id"))
        frozen = sorted(
            (
                {
                    "execution_id": _effect_key(item)[0],
                    "step_id": _effect_key(item)[1],
                    "partition_id": _effect_key(item)[2],
                    "chunk_id": _effect_key(item)[3],
                    "payload_sha256": _text(item.get("payload_sha256")),
                    "idempotency_key": _text(item.get("idempotency_key")),
                    "attempt": _opt_int(item.get("attempt")) or 0,
                    "epoch": _opt_int(item.get("epoch")) or 0,
                    "state_before": _text(item.get("state")),
                }
                for item in effects
            ),
            key=lambda item: (
                item["step_id"],
                item["partition_id"],
                item["chunk_id"],
            ),
        )
        proposal_hash = jsonx.canonical_digest(
            {
                "delivery_id": delivery_id,
                "execution_id": execution_id,
                "decision": decision,
                "note": note,
                "isolation_evidence": evidence,
                "external_receipt": receipt,
                "approved_plan": approved_plan,
                "effects": frozen,
            }
        )
        proposal_id = ids.new_id("rec", 12)
        moment = timeutil.utcnow()
        # 同一交付同时只允许一条待复核提案：旧提案（含已批准但未补偿的）置
        # superseded，契约要求「修订须新提案」。
        await _execute(
            conn,
            "UPDATE dfc_delivery_reconciliation"
            " SET state = 'superseded', updated_at = %s"
            " WHERE delivery_id = %s AND state IN ('proposed', 'approved')",
            (moment, delivery_id),
        )
        await _execute(
            conn,
            "INSERT INTO dfc_delivery_reconciliation ("
            " reconciliation_id, execution_id, delivery_id, workspace_id, decision,"
            " state, isolation_evidence_summary, external_receipt_summary,"
            " compensation_json, effects_json, effect_count, proposal_hash,"
            " proposed_by, proposed_by_id, proposed_at, state_revision,"
            " created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                proposal_id,
                execution_id,
                delivery_id,
                workspace_id,
                decision,
                PROPOSAL_OPEN_STATE,
                evidence,
                _receipt_summary(receipt),
                Jsonb(approved_plan) if approved_plan is not None else None,
                Jsonb(frozen),
                len(frozen),
                proposal_hash,
                account,
                user_id,
                moment,
                new_state_revision,
                moment,
                moment,
            ),
        )
        for item in frozen:
            await _execute(
                conn,
                "INSERT INTO dfc_delivery_reconciliation_effect ("
                " reconciliation_id, execution_id, step_id, partition_id, chunk_id,"
                " payload_sha256, idempotency_key, attempt, epoch, state_before"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    proposal_id,
                    item["execution_id"],
                    item["step_id"],
                    item["partition_id"],
                    item["chunk_id"],
                    item["payload_sha256"],
                    item["idempotency_key"],
                    _opt_int(item.get("attempt")) or 0,
                    _opt_int(item.get("epoch")) or 0,
                    item["state_before"],
                ),
            )
        await _execute(
            conn,
            "UPDATE dfc_sink_delivery"
            " SET state_revision = %s, current_reconciliation_id = %s,"
            " proposal_hash = %s, revision = %s"
            " WHERE execution_id = %s AND delivery_id = %s",
            (
                new_state_revision,
                proposal_id,
                proposal_hash,
                revision,
                execution_id,
                delivery_id,
            ),
        )
        await audit_service.record_for(
            db=None,
            user=user,
            action="对账外部交付",
            target=f"{delivery_id}（{decision}）",
            ip=ip,
            conn=conn,
            target_kind="delivery",
            target_id=delivery_id,
        )
        return 202, {
            "delivery_id": delivery_id,
            "reconciliation_id": proposal_id,
            "state": "checking",
            "reconciliation_state": _text(row.get("reconciliation_state") or "none"),
            "state_revision": new_state_revision,
            "proposal_hash": proposal_hash,
            "decision": decision,
            "reconciled_by": _opt_text(row.get("reconciled_by")),
            "reconciled_at": _ts_text(row.get("reconciled_at")),
            "note": note,
            "external_receipt": receipt,
            "effect_count": len(frozen),
            "revision": revision,
        }

    reconciliation_id = _text(payload.get("reconciliation_id")).strip()
    if not reconciliation_id:
        raise bad_param("reconciliation_id", "必须指定要对账的提案")
    proposal_hash = _text(payload.get("proposal_hash")).strip()
    if not proposal_hash:
        raise bad_param("proposal_hash", "必须给出提案摘要")
    proposal = await _fetch_one(
        conn,
        "SELECT * FROM dfc_delivery_reconciliation"
        " WHERE reconciliation_id = %s AND delivery_id = %s",
        (reconciliation_id, delivery_id),
    )
    if not proposal:
        raise ApiError(
            "delivery.reconciliation_required", "对账提案不存在或不属于该交付"
        )
    if _text(proposal.get("state")) != PROPOSAL_OPEN_STATE:
        raise ApiError(
            "delivery.reconciliation_required",
            "该对账提案已处理过，请基于最新提案重新提交",
        )
    if _text(proposal.get("proposal_hash")) != proposal_hash:
        raise ApiError(
            "delivery.reconciliation_required", "提案摘要已变化，请基于最新提案重新提交"
        )
    proposer_id = _text(proposal.get("proposed_by_id"))
    if proposer_id and proposer_id == user_id:
        # 契约：申请者与复核者必须是不同的有效用户，SUPER 也不得自批。
        raise ApiError("auth.forbidden", "不能复核自己提出的对账提案")
    proposer = await _fetch_one(
        conn, "SELECT id, account, role, status FROM dfc_user WHERE id = %s", (proposer_id,)
    )
    if not proposer or _text(proposer.get("status")) != "active":
        raise ApiError(
            "delivery.reconciliation_required", "提案人已不是有效用户，请重新提案"
        )
    await _require_active_member(
        conn,
        workspace_id,
        proposer,
        reason="提案人已不是该业务空间的 active 成员，请重新提案",
    )
    scope.require_revision_match(
        payload.get("expected_state_revision"),
        state_revision,
        err="delivery.reconciliation_required",
    )
    decision = _text(proposal.get("decision"))
    moment = timeutil.utcnow()

    if action == "reject":
        # 只留痕：不改交付结论、不动收据，unknown 保持阻塞。
        await _execute(
            conn,
            "UPDATE dfc_delivery_reconciliation"
            " SET state = 'rejected', reviewed_by = %s, reviewed_by_id = %s,"
            " reviewed_at = %s, review_note = %s, state_revision = %s, updated_at = %s"
            " WHERE reconciliation_id = %s",
            (account, user_id, moment, note, new_state_revision, moment, reconciliation_id),
        )
        await _execute(
            conn,
            "UPDATE dfc_sink_delivery"
            " SET state_revision = %s, revision = %s,"
            " current_reconciliation_id = %s, proposal_hash = %s"
            " WHERE execution_id = %s AND delivery_id = %s",
            (
                new_state_revision,
                revision,
                reconciliation_id,
                proposal_hash,
                execution_id,
                delivery_id,
            ),
        )
        await audit_service.record_for(
            db=None,
            user=user,
            action="复核对账结论",
            target=f"{delivery_id}（驳回 {decision}）",
            ip=ip,
            conn=conn,
            target_kind="delivery",
            target_id=delivery_id,
        )
        return 202, {
            "delivery_id": delivery_id,
            "reconciliation_id": reconciliation_id,
            "state": "rejected",
            "reconciliation_state": _text(row.get("reconciliation_state") or "none"),
            "state_revision": new_state_revision,
            "proposal_hash": proposal_hash,
            "decision": decision,
            "reconciled_by": _opt_text(row.get("reconciled_by")),
            "reconciled_at": _ts_text(row.get("reconciled_at")),
            "note": note,
            "revision": revision,
        }

    # approve：先确认冻结集仍与当前 unknown 收据集完全一致，再在同事务里落结论。
    frozen_raw = proposal.get("effects_json")
    frozen = [item for item in (frozen_raw or []) if isinstance(item, dict)]
    current = await _freeze_effects(conn, execution_id, row.get("step_id"))
    frozen_keys = sorted(_effect_fingerprint(item) for item in frozen)
    current_keys = sorted(_effect_fingerprint(item) for item in current)
    if frozen_keys != current_keys:
        raise ApiError(
            "delivery.reconciliation_required",
            "结果不明的收据集已变化（覆盖不全，或内容、幂等键、尝试、代际与冻结时"
            "不一致），保持阻塞，请重新提案",
        )
    applied_state = EFFECT_APPLIED_BY_DECISION.get(decision)
    if applied_state:
        for item in frozen:
            changed = await _execute(
                conn,
                "UPDATE dfc_sink_effect SET state = %s, updated_at = %s"
                " WHERE execution_id = %s AND step_id = %s"
                " AND partition_id = %s AND chunk_id = %s AND state = 'BLOCKED_UNKNOWN'"
                " AND payload_sha256 IS NOT DISTINCT FROM %s"
                " AND idempotency_key IS NOT DISTINCT FROM %s"
                " AND attempt IS NOT DISTINCT FROM %s"
                " AND epoch IS NOT DISTINCT FROM %s",
                (
                    applied_state,
                    moment,
                    *_effect_key(item),
                    item.get("payload_sha256"),
                    item.get("idempotency_key"),
                    item.get("attempt"),
                    item.get("epoch"),
                ),
            )
            if not changed:
                raise ApiError(
                    "delivery.reconciliation_required",
                    "有一致性冲突：写入收据已被处理，保持阻塞，请重新提案",
                )
    # 逐条 effect 关联：批准即把「收据当前状态 → 结论后状态」写回关联表（§9.12 :1787）。
        await _execute(
            conn,
            "UPDATE dfc_delivery_reconciliation_effect SET state_after = %s, applied_at = %s"
            " WHERE reconciliation_id = %s",
            (applied_state, moment, reconciliation_id),
        )
    plan_id: str | None = None
    plan_hash: str | None = None
    approved_plan: dict[str, Any] | None = None
    if decision == "manual_compensation":
        compensation = _json_obj(proposal.get("compensation_json"))
        plan_id = _text(compensation.get("capability_id")).strip()
        if not plan_id:
            raise ApiError(
                "delivery.reconciliation_required", "提案缺少批准的补偿能力，请重新提案"
            )
        approved_plan = {
            "approved_plan_id": plan_id,
            "capability_id": plan_id,
            "parameters": compensation.get("parameters") or {},
            "reconciliation_id": reconciliation_id,
        }
        plan_hash = jsonx.canonical_digest(approved_plan)
        approved_plan["plan_hash"] = plan_hash
    # 终态推进（契约 §9.12 `:1803`「批准计划及每条 dfc_sink_effect 关联…仅当
    # 所有 effect 终结」）：交付只有在**本步骤的收据全部离开 BLOCKED_UNKNOWN**
    # 之后才允许离开「结果不明」。补偿只是批准了计划，补偿实际完成前交付仍保持
    # 原状态（契约「仅批准仍 compensation_required」）。
    next_sink_state = _text(row.get("sink_state"))
    if decision in SINK_STATE_BY_DECISION:
        if await _open_effects(conn, execution_id, row.get("step_id")) == 0:
            next_sink_state = SINK_STATE_BY_DECISION[decision]
    await _execute(
        conn,
        "UPDATE dfc_sink_delivery"
        " SET reconciliation_state = %s, reconciled_by = %s, reconciled_at = %s,"
        " sink_state = %s,"
        " state_revision = %s, revision = %s, proposal_hash = %s,"
        " approved_plan_id = %s, current_reconciliation_id = %s"
        " WHERE execution_id = %s AND delivery_id = %s",
        (
            decision,
            account,
            moment,
            next_sink_state,
            new_state_revision,
            revision,
            proposal_hash,
            plan_id,
            reconciliation_id,
            execution_id,
            delivery_id,
        ),
    )
    await _execute(
        conn,
        "UPDATE dfc_delivery_reconciliation"
        " SET state = 'approved', reviewed_by = %s, reviewed_by_id = %s,"
        " reviewed_at = %s, review_note = %s, plan_hash = %s, approved_plan_json = %s,"
        " approved_plan_id = %s, state_revision = %s, updated_at = %s"
        " WHERE reconciliation_id = %s",
        (
            account,
            user_id,
            moment,
            note,
            plan_hash,
            Jsonb(approved_plan) if approved_plan is not None else None,
            plan_id,
            new_state_revision,
            moment,
            reconciliation_id,
        ),
    )
    # 解除执行恢复门禁（契约 §9.12 `:1803` 末句）：只有整条执行不再有未终结收据、
    # 且没有交付仍待对账时才推进；解除门禁**不自动恢复执行**，不改 `status`。
    if decision in SINK_STATE_BY_DECISION:
        await _release_recovery_gate(conn, execution_id)
    await audit_service.record_for(
        db=None,
        user=user,
        action="复核对账结论",
        target=f"{delivery_id}（{decision}）",
        ip=ip,
        conn=conn,
        target_kind="delivery",
        target_id=delivery_id,
    )
    return 202, {
        "delivery_id": delivery_id,
        "reconciliation_id": reconciliation_id,
        "state": "approved",
        "sink_state": next_sink_state,
        "recovery_state": await _execution_recovery_state(conn, execution_id),
        "reconciliation_state": decision,
        "state_revision": new_state_revision,
        "proposal_hash": proposal_hash,
        "decision": decision,
        "approved_plan_id": plan_id,
        "plan_hash": plan_hash,
        "reconciled_by": account,
        "reconciled_at": timeutil.fmt(moment),
        "note": note,
        "revision": revision,
    }


async def compensate_delivery(
    conn: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    delivery_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST .../deliveries/{delivery_id}/compensate`（ER-W + Idempotency-Key）。

    只接受**预注册的受控目标补偿能力**（`approved_plan_id`），并且必须是该交付
    当前对账结论里**双人批准后签发**的那个计划。平台不通用执行 SQL/脚本、不
    承诺回滚客户侧的部分写入，因此本接口只持久化 compensation intent
    （`compensation_json`）并交由受控补偿器执行。

    未完成对账（`reconciliation_state` 不在 `confirmed_applied` /
    `manual_compensation`）→ 409 `delivery.reconciliation_required`；
    `reconciliation_id` 不是当前提案、`approved_plan_id` 与批准计划不符、
    `expected_state_revision` 过期，同样 409——旧的写入隔离结论不能用来驱动
    补偿。
    """
    _require_no_forbidden_fields(payload)
    plan_id = _text(payload.get("approved_plan_id")).strip()
    if not plan_id:
        raise bad_param("approved_plan_id", "必须指定预注册的补偿能力")
    if len(plan_id) > 120:
        raise bad_param("approved_plan_id", "过长")
    reconciliation_id = _text(payload.get("reconciliation_id")).strip()

    row = await _load_delivery(conn, user, execution_id, delivery_id, for_update=True)
    # 与 `reconcile_delivery` 同口径（契约 §9.12 `:694`）：补偿同样是 ER-W 的恢复
    # 动作，必须先有 `execution.recovery` 权限、且是目标空间的 active 成员（含
    # super）。先判权限，不给无权限者探测交付状态的机会（审查条目 B13）。
    if not perm.can(user, "runtime", "execution.recovery", "maintenance"):
        raise ApiError("auth.forbidden", "当前账号没有发起交付补偿的权限")
    await _require_active_member(
        conn,
        _text(row.get("workspace_id")),
        user,
        reason="只有该业务空间的 active 成员可以发起补偿",
    )
    scope.require_revision_match(
        payload.get("expected_state_revision"),
        row.get("state_revision"),
        err="delivery.reconciliation_required",
    )
    state = _text(row.get("reconciliation_state") or "none")
    if state not in RECONCILED_STATES:
        raise ApiError(
            "delivery.reconciliation_required",
            "该交付尚未完成可用的对账结论，不能发起补偿",
        )
    current = _text(row.get("current_reconciliation_id"))
    if not reconciliation_id or reconciliation_id != current:
        raise ApiError(
            "delivery.reconciliation_required",
            "对账结论已更新，请使用最新的 reconciliation_id 重新发起补偿",
        )
    approved = _text(row.get("approved_plan_id"))
    if not approved:
        raise ApiError(
            "delivery.reconciliation_required",
            "该交付的对账结论没有批准补偿计划，不能发起补偿",
        )
    if plan_id != approved:
        raise ApiError(
            "delivery.reconciliation_required",
            "approved_plan_id 与双人批准的计划不一致，不能发起补偿",
        )
    pending = _json_obj(row.get("compensation_json"))
    if _text(pending.get("state")) == "pending":
        raise ApiError(
            "delivery.reconciliation_required",
            "该交付已有一笔待执行（pending）的补偿意图，请等待其完成后再发起",
        )
    proposal = await _fetch_one(
        conn,
        "SELECT state, approved_plan_id, approved_plan_json, plan_hash"
        " FROM dfc_delivery_reconciliation WHERE reconciliation_id = %s AND delivery_id = %s",
        (reconciliation_id, delivery_id),
    )
    if (
        not proposal
        or _text(proposal.get("state")) != "approved"
        or _text(proposal.get("approved_plan_id")) != plan_id
    ):
        raise ApiError(
            "delivery.reconciliation_required",
            "批准计划不存在或已失效，请重新提案并复核",
        )
    approved_plan = _json_obj(proposal.get("approved_plan_json"))
    if not approved_plan:
        raise ApiError(
            "delivery.reconciliation_required", "批准计划缺失，请重新提案并复核"
        )
    # 摘要按**当前**批准计划重算：存储值是批准当时的，若计划或摘要被改动，
    # 照抄存储值等于用一个没人核对过的摘要驱动补偿（B13）。
    stored_hash = _text(proposal.get("plan_hash"))
    plan_hash = _plan_digest(approved_plan)
    if stored_hash != plan_hash:
        raise ApiError(
            "delivery.reconciliation_required",
            "批准计划与批准摘要不一致，请重新提案并复核",
        )
    # 能力表与参数白名单：批准时已校验过一次，执行前再校验（能力可能已停用）。
    capability = await _capability(conn, _text(approved_plan.get("capability_id")))
    parameters = _plan_parameters(capability, approved_plan)

    revision = int(row.get("revision") or 0) + 1
    new_state_revision = int(row.get("state_revision") or 0) + 1
    account = _text((user or {}).get("account"))
    compensation = {
        "compensation_id": f"cmp-{delivery_id}-{revision}",
        "reconciliation_id": reconciliation_id,
        "approved_plan_id": plan_id,
        "plan_hash": plan_hash,
        "capability_id": _text(approved_plan.get("capability_id")),
        "parameters": parameters,
        "state": "pending",
        "requested_by": account,
        "requested_at": timeutil.fmt(),
        "note": _text(payload.get("note")).strip() or None,
    }
    await _execute(
        conn,
        "UPDATE dfc_sink_delivery SET compensation_json = %s, state_revision = %s, revision = %s"
        " WHERE execution_id = %s AND delivery_id = %s",
        (Jsonb(compensation), new_state_revision, revision, execution_id, delivery_id),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="发起交付补偿",
        target=f"{delivery_id}（{plan_id}）",
        ip=ip,
        conn=conn,
        target_kind="delivery",
        target_id=delivery_id,
    )
    return 202, {
        "delivery_id": delivery_id,
        "compensation_id": compensation["compensation_id"],
        "reconciliation_id": reconciliation_id,
        "approved_plan_id": plan_id,
        "plan_hash": plan_hash,
        "capability_id": compensation["capability_id"],
        "parameters": parameters,
        "state": "pending",
        "state_revision": new_state_revision,
        "revision": revision,
    }