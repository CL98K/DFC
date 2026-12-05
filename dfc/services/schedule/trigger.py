"""定时调度到点触发：把 `dfc_schedule` 的到期计划点变成一次执行。

设计依据（实现不得超出这两处语义）：

* `docs/design/接口契约.md:1176-1177`：`timezone` 固定 `Asia/Shanghai`、
  `misfire_policy=coalesce_latest`（恢复只保留最近错过计划点，不补跑历史）、
  `overlap_policy=skip`（同 flow 有未 finalized/未知/活动执行时该点记 skipped，
  不无限排队）。锁 `dfc_schedule` 行并校 `revision`；`(flow_id, revision,
  scheduled_at UTC)` 的防重/skip 回执与 `next_run` **同事务**提交；「外部执行」
  在事务外（这里只落 `dfc_execution` 受理行，真实运行归运行时 worker）。
  `GET` 不派活。
* `docs/design/数织云DFC架构设计.md:3663-3672`：`dfc_trigger_receipt` 以
  `trigger_key` 为主键，`trigger_kind` 记录触发类别（本模块固定 `cron`，见
  `dfc/services/exec/execution.py` 的 `TRIGGER_LABELS`），`state` 仅
  `created` / `skipped`，`created` 必须关联 `execution_id`；receipt 与
  execution 同一事务提交。

门禁不复制：运行目标解析与执行创建都复用 `dfc/services/release/release.py` 的
`resolve_run_target` / `request_run`（与手工 `POST /flows/{id}/run` 同一段代码），
因此发布门禁（`promoted_at`、release `running`、publication phase `completed`、
跨空间引用）一条都不会被绕过。身份用 flow owner 的 `dfc_user` 行（owner 不可用时
按 `not_runnable` 处理），不伪造登录态；receipt 的 `identity` JSONB 记录
`{"kind": "schedule", ...}` 作为审计事实。

门禁未就绪时**不写任何回执、也不改 `next_run`**（沿用 `dfc/cli/scheduler.py`
既有语义：等发布恢复后由下一拍再触发）；
只有真正到点的计划点（门禁已过）才会写 created/skipped 回执并推进 `next_run`。
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dfc.common import ids, timeutil
from dfc.common.errors import ApiError
from dfc.services.release import release as release_service
from dfc.services.schedule import schedule as schedule_service

log = logging.getLogger(__name__)

#: `dfc_execution.trigger_kind` 的定时触发取值（`TRIGGER_LABELS["cron"]="定时触发"`）。
TRIGGER_KIND = "cron"
#: 审计动作（与手工的「手动触发执行」区分，便于安全审计追溯）。
AUDIT_ACTION = "定时触发执行"
#: 停机追赶的单次步进上限（防止异常 cron / 巨大时间差把 tick 拖死）。
_MAX_CATCH_UP = 10000

_DUE_SQL = (
    "SELECT flow_id, cron, timezone, revision, next_run FROM dfc_schedule"
    " WHERE enabled = 1 AND next_run IS NOT NULL AND next_run <= %s"
    " ORDER BY next_run, flow_id LIMIT %s"
)
_LOCK_SQL = (
    "SELECT flow_id, enabled, cron, timezone, revision, next_run FROM dfc_schedule"
    " WHERE flow_id = %s FOR UPDATE"
)
_RECEIPT_SQL = (
    "SELECT trigger_key, state, execution_id FROM dfc_trigger_receipt WHERE trigger_key = %s"
)
# 活动执行口径与派工侧一致（`dfc/runtime/worker/dispatch.py:990`）：未 finalized 且
# status ∈ queued/running；另把恢复态未知/不可恢复也算「未知/活动」，避免与它抢跑。
_ACTIVE_SQL = (
    "SELECT id, status, recovery_state FROM dfc_execution"
    " WHERE flow_id = %s AND finalized_at IS NULL"
    " AND (status IN ('queued', 'running')"
    " OR recovery_state IN ('blocked_unknown', 'unrecoverable'))"
    " ORDER BY started_at LIMIT 1"
)
_OWNER_SQL = (
    "SELECT f.owner, u.id, u.account, u.name, u.role, u.status, w.status AS workspace_status"
    " FROM dfc_flow f LEFT JOIN dfc_user u ON u.account = f.owner"
    " LEFT JOIN dfc_workspace w ON w.id = f.workspace_id WHERE f.id = %s"
)


def trigger_key(flow_id: str, schedule_revision: Any, scheduled_at: datetime) -> str:
    """规范 `trigger_key`：`cron(<flow_id>, <schedule_revision>, <scheduled_at UTC>)`。

    `scheduled_at` 统一折到 UTC 秒级 ISO（`2026-12-05T04:00:00Z`），因此同一计划点在
    任何会话时区 / 任何实例上算出的 key 完全一致，唯一索引即可兜住并发重复触发。
    """
    return f"cron({flow_id}, {int(schedule_revision)}, {_utc_iso(scheduled_at)})"


def _utc_iso(value: datetime) -> str:
    return timeutil.parse(value).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _aware(value: datetime | None) -> datetime:
    """`now` 允许传 naive（测试常用）：按宿主本地时区补成 aware，不改变瞬时。"""
    if value is None:
        return timeutil.now()
    return timeutil.parse(value)


def _parse_point(value: Any) -> datetime | None:
    if value is None:
        return None
    try:
        return timeutil.parse(value)
    except (TypeError, ValueError):
        return None


def _zone_of(raw: Any) -> Any:
    """计划时区；坏值或空串退回 `timeutil.TZ`（契约 §9.10 首发固定 Asia/Shanghai）。"""
    name = str(raw or "").strip()
    if not name:
        return timeutil.TZ
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return timeutil.TZ


def _latest_due(
    cron: Any, zone: Any, stored: datetime, now: datetime
) -> datetime:
    """`coalesce_latest` 选中的触发点：`stored..now` 之间**最近**一个到期点。

    停机跨过多个计划点（如 10/11/12 点错过、12:30 恢复）时必须触发 12 点而不是 10 点：
    以持久 `next_run` 为起点逐步求下一个计划点，直到越过 `now`，返回最后一个 ≤ `now` 的点。
    """
    try:
        spec = schedule_service.parse_cron(cron)
    except ApiError:
        return stored
    point = stored
    for _ in range(_MAX_CATCH_UP):
        try:
            upcoming = schedule_service.next_run(spec, after=point, tz=zone)
        except (ApiError, ValueError, TypeError):
            return point
        if upcoming > now:
            break
        point = upcoming
    return point


async def _one(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    cursor = await conn.execute(sql, params)
    return await cursor.fetchone()


async def _write_receipt(
    conn: Any,
    *,
    key: str,
    execution_id: str | None,
    trace_id: str,
    state: str,
    reason: str | None,
    schedule_revision: int,
    scheduled_at: datetime,
    identity: dict[str, Any],
) -> None:
    """落一条回执；与调用方的 execution 写入 / `next_run` 推进同一事务。"""
    await conn.execute(
        "INSERT INTO dfc_trigger_receipt (trigger_key, execution_id, trigger_kind, identity,"
        " trace_id, state, reason, schedule_revision, scheduled_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
        " ON CONFLICT (trigger_key) DO NOTHING",
        (
            key,
            execution_id,
            TRIGGER_KIND,
            json.dumps(identity, ensure_ascii=False, sort_keys=True),
            trace_id,
            state,
            reason,
            schedule_revision,
            scheduled_at,
        ),
    )


async def _advance(
    conn: Any, *, flow_id: str, cron: Any, point: datetime, stored: datetime,
    zone: Any, now: datetime,
) -> str | None:
    """把 `last_run` 记到**本次触发点**、`next_run` 推到 `now` 之后的下一个计划点。

    coalesce_latest：只取**最近一个**未来点，不补跑历史。CAS 用持久 `stored`
    （`next_run` 原值）而不是 `point`：停机追赶时 `point` 可能晚于 `stored`，
    只有原值才能保证并发实例中只有一个推进成功。
    """
    upcoming: datetime | None = None
    try:
        upcoming = schedule_service.next_run(
            schedule_service.parse_cron(cron), after=now, tz=zone
        )
    except (ApiError, ValueError, TypeError) as exc:  # cron 理论上写入时已校验
        log.warning("schedule %s 的 cron 无法推进 next_run：%s", flow_id, exc)
    advanced = timeutil.fmt(upcoming) if upcoming is not None else None
    await conn.execute(
        "UPDATE dfc_schedule SET last_run = %s, next_run = %s"
        " WHERE flow_id = %s AND next_run = %s",
        (timeutil.fmt(point), advanced, flow_id, timeutil.fmt(stored)),
    )
    return advanced


async def _fire_one(db: Any, *, flow_id: str, now: datetime, cutoff: str) -> dict[str, Any]:
    """单个到期排程：行锁 → 校 revision/仍到期 → 回执防重 → 门禁 → overlap → 建执行。"""
    async with db.transaction() as conn:
        row = await _one(conn, _LOCK_SQL, (flow_id,))
        if row is None or not row.get("enabled"):
            return {"outcome": "not_due", "flow_id": flow_id}
        # 行锁内以行内 `next_run` 为权威起点（候选查询之后再确认一次仍到期）。
        stored = _parse_point(row.get("next_run"))
        if stored is None or timeutil.fmt(stored) > cutoff:
            return {"outcome": "not_due", "flow_id": flow_id}
        zone = _zone_of(row.get("timezone"))
        # coalesce_latest：停机跨过多个计划点时触发**最近**到期点，不补跑最早的。
        point = _latest_due(row.get("cron"), zone, stored, now)
        revision = int(row.get("revision") or 0)
        key = trigger_key(flow_id, revision, point)
        identity = {
            "kind": "schedule",
            "source": "dfc-scheduler",
            "flow_id": flow_id,
            "schedule_revision": revision,
            "scheduled_at": _utc_iso(point),
            "cron": row.get("cron"),
            "timezone": row.get("timezone"),
        }

        existing = await _one(conn, _RECEIPT_SQL, (key,))
        if existing is not None:
            # 同一计划点已经处理过（另一个实例先提交）：只做幂等推进，绝不重复建执行。
            advanced = await _advance(
                conn, flow_id=flow_id, cron=row.get("cron"), point=point,
                stored=stored, zone=zone, now=now,
            )
            return {
                "outcome": "duplicate",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": advanced,
                "reason": str(existing.get("state")),
            }

        owner = await _one(conn, _OWNER_SQL, (flow_id,))
        if owner is None or str(owner.get("status") or "") != "active":
            return {
                "outcome": "not_runnable",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": row.get("next_run"),
                "reason": "owner_unavailable",
                "detail": "流程 owner 不存在或已停用，不能自动触发",
            }
        if str(owner.get("workspace_status") or "") != "active":
            return {
                "outcome": "not_runnable",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": row.get("next_run"),
                "reason": "workspace_inactive",
                "detail": "所属空间不在 active 状态，不能自动触发",
            }
        user = {
            "id": owner.get("id"),
            "account": owner.get("account"),
            "name": owner.get("name"),
            "role": owner.get("role"),
        }
        try:
            await release_service.resolve_run_target(conn, user, flow_id)
        except ApiError as exc:
            # 门禁未就绪：不写回执、不动 next_run（契约 :1176「先发布后自动恢复」）。
            return {
                "outcome": "not_runnable",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": row.get("next_run"),
                "reason": exc.err,
                "detail": exc.message,
            }

        active = await _one(conn, _ACTIVE_SQL, (flow_id,))
        if active is not None:
            advanced = await _advance(
                conn, flow_id=flow_id, cron=row.get("cron"), point=point,
                stored=stored, zone=zone, now=now,
            )
            await _write_receipt(
                conn,
                key=key,
                execution_id=None,
                trace_id=ids.new_trace_id(),
                state="skipped",
                reason="overlap_skip",
                schedule_revision=revision,
                scheduled_at=point,
                identity={**identity, "active_execution_id": active.get("id")},
            )
            return {
                "outcome": "skipped",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": advanced,
                "reason": "overlap_skip",
                "detail": f"同 flow 已有活动执行 {active.get('id')}",
            }

        try:
            _status, brief = await release_service.request_run(
                conn, user, flow_id, trigger_kind=TRIGGER_KIND, audit_action=AUDIT_ACTION
            )
        except ApiError as exc:
            # 与上面的门禁之间没有竞态（同一事务、同一行锁），兜底仍按 not_runnable。
            return {
                "outcome": "not_runnable",
                "flow_id": flow_id,
                "scheduled_at": timeutil.fmt(point),
                "next_run": row.get("next_run"),
                "reason": exc.err,
                "detail": exc.message,
            }
        execution_id = str(brief.get("id"))
        advanced = await _advance(
            conn, flow_id=flow_id, cron=row.get("cron"), point=point,
            stored=stored, zone=zone, now=now,
        )
        await _write_receipt(
            conn,
            key=key,
            execution_id=execution_id,
            trace_id=str(brief.get("trace_id") or ids.new_trace_id()),
            state="created",
            reason=None,
            schedule_revision=revision,
            scheduled_at=point,
            identity=identity,
        )
        return {
            "outcome": "created",
            "flow_id": flow_id,
            "scheduled_at": timeutil.fmt(point),
            "next_run": advanced,
            "execution_id": execution_id,
            "reason": None,
            "detail": None,
        }


async def fire_due(
    db: Any, *, limit: int = 20, now: datetime | None = None
) -> dict[str, Any]:
    """触发所有到期的 `dfc_schedule`，返回本轮摘要。

    返回 `{"due", "created", "skipped", "not_runnable", "duplicate", "results"}`：
    `due` 是候选行数（含锁定后被别的实例处理成 duplicate/not_due 的），`created`
    是本实例真正建出的执行数，`skipped` 是 overlap 策略回执数，`not_runnable` 是
    门禁/owner 未就绪数。`results` 逐条给出 flow/计划点/结果，供调度器发事件。

    同一 flow 的两个实例靠 `SELECT ... FOR UPDATE` 串行；跨实例的同一计划点靠
    `dfc_trigger_receipt.trigger_key` 主键（插入冲突 + 先查回执）兜底，因此不会
    出现「同一计划点两个执行」。
    """
    observed = _aware(now)
    cutoff = timeutil.fmt(observed)
    rows = await db.fetch_all(_DUE_SQL, (cutoff, max(1, int(limit))))
    summary: dict[str, Any] = {
        "due": 0,
        "created": 0,
        "skipped": 0,
        "not_runnable": 0,
        "duplicate": 0,
        "results": [],
    }
    for candidate in rows:
        flow_id = str(candidate.get("flow_id") or "")
        if not flow_id:
            continue
        summary["due"] += 1
        outcome = await _fire_one(db, flow_id=flow_id, now=observed, cutoff=cutoff)
        kind = outcome.get("outcome")
        if kind == "created":
            summary["created"] += 1
        elif kind == "skipped":
            summary["skipped"] += 1
        elif kind == "not_runnable":
            summary["not_runnable"] += 1
        elif kind == "duplicate":
            summary["duplicate"] += 1
        if kind == "not_due":
            continue
        outcome["cron"] = candidate.get("cron")
        outcome["timezone"] = candidate.get("timezone")
        summary["results"].append(outcome)
    return summary