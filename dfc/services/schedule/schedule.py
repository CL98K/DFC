"""定时调度域服务：最小 cron 解析、next_run 计算、调度配置的 revision 乐观锁保存。

本模块是 `dfc_schedule` 的唯一写入点（handler 只允许调用这里）。`dfc_flow.cron`
作为列表页展示字段在同一事务里跟着同步，避免两处口径不一致。

口径（`docs/design/接口契约.md` §9.4 定时调度 / §6.1 乐观锁）：
- 只支持 5 字段 cron（分 时 日 月 周），语法限定 `*`、数值、`,`、`-`、`*/n`；
  不引入任何第三方 cron 依赖。
- 首发固定 `timezone="Asia/Shanghai"`、`misfire_policy="coalesce_latest"`、
  `overlap_policy="skip"`；另传策略一律 400 `common.bad_param`。
- `If-Match` 必须原样携带当前 revision（强 ETag `"schedule-<revision>"`）：
  缺失 → 428 `common.precondition_required`；格式非法或通配符 → 400 `common.bad_param`；
  与库里 revision 不符 → 409 `schedule.version_conflict`。
- 停用（`enabled=false`）时 `paused_reason="人工暂停"`；`next_run` 置空，不再追补
  生效前的计划点。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit as audit_service
from dfc.services.flow import flow as flow_service

__all__ = [
    "FIELDS",
    "TIMEZONE",
    "TIMEZONE_VERSION",
    "MISFIRE_POLICY",
    "OVERLAP_POLICY",
    "PAUSED_REASON",
    "CronSpec",
    "parse_cron",
    "next_run",
    "schedule_etag",
    "put_schedule",
]

FIELDS = (("minute", 0, 59), ("hour", 0, 23), ("dom", 1, 31), ("month", 1, 12), ("dow", 0, 6))
TIMEZONE = "Asia/Shanghai"
TIMEZONE_VERSION = "2026a"
MISFIRE_POLICY = "coalesce_latest"
OVERLAP_POLICY = "skip"
PAUSED_REASON = "人工暂停"
MAX_CRON = 64
#: next_run 最长向前搜索 4 年（含闰年），超出即视为不可调度
MAX_SEARCH_DAYS = 366 * 4
#: `If-Match` 只接受原样携带的强 ETag，不接受通配符
IF_MATCH_RE = re.compile(r'^"?schedule-(\d+)"?$')
POLICY_FIELDS = ("timezone", "timezone_version", "misfire_policy", "overlap_policy")
POLICY_MESSAGE = (
    f"时区与策略固定为 timezone={TIMEZONE}、misfire_policy={MISFIRE_POLICY}、"
    f"overlap_policy={OVERLAP_POLICY}，不能另传"
)
BODY_FIELDS = ("enabled", "cron", "idempotency_key")


@dataclass(frozen=True)
class CronSpec:
    """解析后的 5 字段 cron。"""

    minutes: frozenset[int]
    hours: frozenset[int]
    doms: frozenset[int]
    months: frozenset[int]
    dows: frozenset[int]
    dom_star: bool
    dow_star: bool

    def match_day(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        cron_dow = (day.weekday() + 1) % 7  # cron: 0=Sunday
        dom_hit = day.day in self.doms
        dow_hit = cron_dow in self.dows
        if self.dom_star and self.dow_star:
            return True
        if self.dom_star:
            return dow_hit
        if self.dow_star:
            return dom_hit
        return dom_hit or dow_hit


def _parse_field(raw: str, name: str, low: int, high: int) -> tuple[frozenset[int], bool]:
    text = (raw or "").strip()
    if not text:
        raise bad_param("cron", f"{name} 字段不能为空")
    values: set[int] = set()
    star_only = True
    for part in text.split(","):
        piece = part.strip()
        if not piece:
            raise bad_param("cron", f"{name} 字段有多余的逗号")
        step = 1
        if "/" in piece:
            base, _, step_text = piece.partition("/")
            if not step_text.isdigit() or int(step_text) <= 0:
                raise bad_param("cron", f"{name} 字段的步长 {piece} 不合法")
            step = int(step_text)
            piece = base.strip()
            if piece != "*":
                star_only = False
        if piece == "*":
            start, end = low, high
        elif "-" in piece:
            start_text, _, end_text = piece.partition("-")
            if not start_text.isdigit() or not end_text.isdigit():
                raise bad_param("cron", f"{name} 字段的区间 {piece} 不合法")
            start, end = int(start_text), int(end_text)
            star_only = False
        elif piece.isdigit():
            start = int(piece)
            end = high if step != 1 else start
            star_only = False
        else:
            raise bad_param("cron", f"{name} 字段的取值 {piece} 不合法")
        if start < low or end > high or start > end:
            raise bad_param("cron", f"{name} 字段的 {piece} 超出 {low}..{high}")
        values.update(range(start, end + 1, step))
    if not values:
        raise bad_param("cron", f"{name} 字段没有任何取值")
    return frozenset(values), star_only


def parse_cron(raw: Any) -> CronSpec:
    """解析 5 字段 cron；非法一律 400 `common.bad_param`。"""
    if not isinstance(raw, str):
        raise bad_param("cron", "必须是字符串")
    text = raw.strip()
    if not text:
        raise bad_param("cron", "不能为空")
    if len(text) > MAX_CRON:
        raise bad_param("cron", f"长度不能超过 {MAX_CRON}")
    parts = text.split()
    if len(parts) != 5:
        raise bad_param("cron", f"必须是 5 字段（分 时 日 月 周），当前 {len(parts)} 段")
    parsed = [_parse_field(part, name, low, high) for part, (name, low, high) in zip(parts, FIELDS)]
    return CronSpec(
        minutes=parsed[0][0],
        hours=parsed[1][0],
        doms=parsed[2][0],
        months=parsed[3][0],
        dows=parsed[4][0],
        dom_star=parsed[2][1],
        dow_star=parsed[4][1],
    )


def next_run(spec: CronSpec, after: datetime | None = None, *, tz: Any = None) -> datetime:
    """返回严格晚于 `after` 的下一个计划点（含秒为 0）。

    时区默认 `timeutil.TZ`（Asia/Shanghai），流程排程的既有调用点都不传 `tz`，行为不变；
    资源刷新计划允许带自己的 `timezone`（契约 §9.10），由调用方把
    `sources.timezone_of(schedule)` 传进来。
    """
    zone = tz or timeutil.TZ
    base = (after or timeutil.now()).astimezone(zone)
    start = base.replace(second=0, microsecond=0) + timedelta(minutes=1)
    for offset in range(MAX_SEARCH_DAYS):
        day = start.date() + timedelta(days=offset)
        if not spec.match_day(day):
            continue
        first_hour = start.hour if offset == 0 else 0
        for hour in sorted(spec.hours):
            if hour < first_hour:
                continue
            first_minute = start.minute if (offset == 0 and hour == start.hour) else 0
            for minute in sorted(spec.minutes):
                if minute < first_minute:
                    continue
                return datetime(day.year, day.month, day.day, hour, minute, tzinfo=zone)
    raise bad_param("cron", "无法在 4 年内找到下一个计划点")


def schedule_etag(revision: int) -> str:
    """强 ETag：`"schedule-<revision>"`。"""
    return f'"schedule-{int(revision)}"'


def _stamp(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return timeutil.fmt(value)
    except Exception:  # noqa: BLE001 - 非时间值原样透出
        return str(value)


def _parse_if_match(if_match: Any) -> int:
    if if_match is None or not str(if_match).strip():
        raise ApiError("common.precondition_required", "请先刷新页面读到最新的调度版本，再重新提交这次修改")
    text = str(if_match).strip()
    if text == "*":
        raise bad_param("If-Match", "请原样带上一次读到的版本号，不要用通配符")
    match = IF_MATCH_RE.match(text)
    if match is None:
        raise bad_param("If-Match", "版本号格式不对，请刷新页面后重新提交")
    return int(match.group(1))


def _parse_enabled(raw: Any) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw)
    raise bad_param("enabled", "必须是布尔值")


def _row(source: Any, sql: str, params: tuple = (), *, for_update: bool = False) -> Any:
    return source, sql, params, for_update


def _schedule_payload(row: dict[str, Any]) -> dict[str, Any]:
    """契约 §9.4 规定的 11 键调度对象。"""
    return {
        "enabled": bool(row.get("enabled")),
        "cron": row.get("cron"),
        "timezone": row.get("timezone"),
        "next_run": row.get("next_run"),
        "last_run": row.get("last_run"),
        "paused_reason": row.get("paused_reason") or "",
        "revision": int(row.get("revision") or 0),
        "effective_at": _stamp(row.get("effective_at")),
        "timezone_version": row.get("timezone_version"),
        "misfire_policy": row.get("misfire_policy"),
        "overlap_policy": row.get("overlap_policy"),
    }


async def put_schedule(
    db: Any,
    flow_id: str,
    user: dict[str, Any],
    body: dict[str, Any],
    if_match: Any,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`PUT|POST /flows/{id}/schedule`：revision 乐观锁保存调度配置。"""
    for key in body:
        if key in POLICY_FIELDS:
            raise bad_param(key, POLICY_MESSAGE)
        if key not in BODY_FIELDS:
            raise bad_param(key, "该接口不支持这个字段")
    expected = _parse_if_match(if_match)
    enabled_raw = body.get("enabled")
    enabled = _parse_enabled(enabled_raw) if enabled_raw is not None else None
    cron_raw = body.get("cron")
    cron = None
    if cron_raw is not None:
        if not isinstance(cron_raw, str) or not cron_raw.strip():
            raise bad_param("cron", "不能为空")
        cron = cron_raw.strip()
        if len(cron) > MAX_CRON:
            raise bad_param("cron", f"长度不能超过 {MAX_CRON}")
    spec = parse_cron(cron) if cron is not None else None

    head = flow_service.ensure_visible(await flow_service.fetch_head(db, flow_id), user, write=True)

    async with db.transaction() as conn:
        cursor = await conn.execute(
            "SELECT flow_id, enabled, cron, timezone, timezone_version, misfire_policy, overlap_policy, "
            "revision, effective_at, next_run, last_run, paused_reason FROM dfc_schedule "
            "WHERE flow_id = %s FOR UPDATE",
            (flow_id,),
        )
        existing = await cursor.fetchone()
        current_revision = int(existing["revision"]) if existing else 0
        if expected != current_revision:
            raise ApiError(
                "schedule.version_conflict",
                f"调度配置已改变（当前 revision {current_revision}，你基于 {expected}）",
            )

        effective_cron = cron or (existing or {}).get("cron") or head.get("cron")
        if not effective_cron:
            raise bad_param("cron", "首次保存调度必须给出 cron")
        effective_spec = spec or parse_cron(effective_cron)

        if enabled is None:
            effective_enabled = bool(existing["enabled"]) if existing else False
        else:
            effective_enabled = enabled

        revision = current_revision + 1
        effective_at = timeutil.utcnow()
        planned = timeutil.fmt(next_run(effective_spec)) if effective_enabled else None
        paused_reason = "" if effective_enabled else PAUSED_REASON
        last_run = (existing or {}).get("last_run")

        if existing:
            cursor = await conn.execute(
                "UPDATE dfc_schedule SET enabled = %s, cron = %s, timezone = %s, timezone_version = %s, "
                "misfire_policy = %s, overlap_policy = %s, revision = %s, effective_at = %s, "
                "next_run = %s, last_run = %s, paused_reason = %s "
                "WHERE flow_id = %s AND revision = %s",
                (
                    1 if effective_enabled else 0,
                    effective_cron,
                    TIMEZONE,
                    TIMEZONE_VERSION,
                    MISFIRE_POLICY,
                    OVERLAP_POLICY,
                    revision,
                    effective_at,
                    planned,
                    last_run,
                    paused_reason,
                    flow_id,
                    current_revision,
                ),
            )
            if cursor.rowcount == 0:
                raise ApiError("schedule.version_conflict", "调度配置已被别人改过，请重新读取后再保存")
        else:
            await conn.execute(
                "INSERT INTO dfc_schedule (flow_id, enabled, cron, timezone, timezone_version, "
                "misfire_policy, overlap_policy, revision, effective_at, next_run, last_run, paused_reason) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    flow_id,
                    1 if effective_enabled else 0,
                    effective_cron,
                    TIMEZONE,
                    TIMEZONE_VERSION,
                    MISFIRE_POLICY,
                    OVERLAP_POLICY,
                    revision,
                    effective_at,
                    planned,
                    None,
                    paused_reason,
                ),
            )

        await conn.execute(
            "UPDATE dfc_flow SET cron = %s, updated_at = %s WHERE id = %s",
            (effective_cron, timeutil.now(), flow_id),
        )
        await audit_service.record_for(db=None, user=user, action="保存调度配置", target=flow_id, ip=ip, conn=conn)
        cursor = await conn.execute(
            "SELECT flow_id, enabled, cron, timezone, timezone_version, misfire_policy, overlap_policy, "
            "revision, effective_at, next_run, last_run, paused_reason FROM dfc_schedule WHERE flow_id = %s",
            (flow_id,),
        )
        saved = await cursor.fetchone()
    return 200, _schedule_payload(saved)