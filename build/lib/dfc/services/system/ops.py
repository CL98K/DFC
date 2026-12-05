"""运维日志与运维告警（契约 §9.15）。

**这是给运维看的面，不是给业务用户看的面。** 两个硬约束决定了这里的每一行：

1. **按平台模块分别放行。** 运维日志里天然会带节点名、实例 id、角色名，这些是
   平台内部结构，所以不做"按空间过滤后给普通用户看"的折中。入口统一先过模块
   守卫：`/ops/logs*` 只核平台模块 `service_log`（展示名"系统状态"，管理员可显式
   授予 normal / 自定义角色，不叠 SUPER / node）；`/ops/alerts` 只核平台模块
   `alert`（AUDITOR 没有该模块）。两者都不再按角色集合判定。
2. **只透脱敏字段。** 契约原文要求运维日志"不含客户行值 / secret / 原始异常 /
   token / env / query 参数值"。库里 `dfc_ops_event` 只存 `event_code` 与
   `safe_message` 两个自由文本，本模块**只读这两列**，其余列（`role` /
   `instance_id` / `component` / `node_id`）都是标识而非内容，可以给。

**两张表不许混成一张响应。** `dfc_ops_event` 是平台/运维事件流（进程起停、
租约变更、bus 连接故障……），`dfc_exec_log` 是单个执行实例自己写的运行日志。
契约给它们的是两条不同路径（`/ops/logs` 与 `/executions/{id}/logs`），语义、
可见范围、保留期都不同；这里只读 `dfc_ops_event`。

**时间列是 TIMESTAMPTZ** —— 驱动回 `datetime`，直接塞进响应体会让 `json.dumps`
抛 `TypeError`，所以一律过 `timeutil.fmt`（与 `alerts.py::_ts_text` 同口径）。
"""

from __future__ import annotations

import base64
import json
import os
import re
from datetime import datetime
from typing import Any

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import LOG_PAGE_SIZE, paged, parse_paging
from dfc.services.auth import perm
from dfc.services.system import alerts as alert_service
from dfc.services.workspace import scope as workspace

#: `dfc_ops_event.level` 的封闭取值（库里有 CHECK 约束）
LOG_LEVELS = ("DEBUG", "INFO", "WARN", "ERROR")

#: 入参级别的别名：`WARNING` 与 `WARN` 同义（调用方两种写法都收）。
LEVEL_ALIASES = {"WARN": "WARNING"}

#: 对外展示的级别封闭取值：库内 `WARN` 在响应里统一写成 `WARNING`
#: （与设置键 `log_level` 的枚举 `DEBUG/INFO/WARNING/ERROR` 对齐，避免同一份
#:  运维面出现 `WARN` 与 `WARNING` 两套写法）。
DISPLAY_LEVELS = tuple(LEVEL_ALIASES.get(level, level) for level in LOG_LEVELS)

#: `GET /ops/logs` 的 keyset 分页口径（契约 §9.15 的 `cursor?/limit?`）：
#: limit 默认 50、最大 200；非数字或低于下限 400，**超过 200 直接 400 拒绝，不夹取**
#: （与可观测性 §5.4 的 limit 口径一致）。
LOG_LIMIT_DEFAULT = 50
LOG_LIMIT_MAX = 200

#: 翻页游标是 base64url(JSON)，长度上限只用于挡住垃圾输入
_CURSOR_MAX_LENGTH = 512

#: 契约 §9.15 的域枚举
STATE_DOMAINS = ("execution", "publication", "metrics")

#: 告警 scope 取值（运维面默认只看平台级；`workspace` 需显式指定）
ALERT_SCOPES = ("platform", "workspace")

_OPS_COLUMNS = (
    "id, scope, workspace_id, flow_id, execution_id, step_id, attempt, epoch,"
    " node_id, role, instance_id, component, event_code, level, ts, trace_id,"
    " safe_message"
)

#: `event_code` / `component` 前缀 → 域。运维事件没有域列，只能按命名推断，
#: 推不出来时归 `execution`（worker / lease / 节点类事件都在执行面）。
_DOMAIN_BY_PREFIX = (
    ("exec", "execution"),
    ("step", "execution"),
    ("node", "execution"),
    ("lease", "execution"),
    ("recover", "execution"),
    ("worker", "execution"),
    ("publish", "publication"),
    ("publication", "publication"),
    ("release", "publication"),
    ("gray", "publication"),
    ("metric", "metrics"),
    ("bus", "metrics"),
    ("series", "metrics"),
)


def assert_ops_logs_read(user: dict[str, Any] | None) -> None:
    """`/ops/logs*` 入口守卫：只核平台模块 `service_log`，不叠 SUPER / node。"""
    if not perm.can_platform(user, "service_log"):
        raise ApiError(
            "auth.forbidden",
            "运维日志只对持有「系统状态」模块读权限的账号开放",
            data={"module_id": "service_log"},
        )


def assert_ops_alerts_read(user: dict[str, Any] | None) -> None:
    """`/ops/alerts` 入口守卫：只核平台模块 `alert`（AUDITOR 没有该模块）。"""
    if not perm.can_platform(user, "alert"):
        raise ApiError(
            "auth.forbidden",
            "运维告警只对持有「告警中心」模块读权限的账号开放",
            data={"module_id": "alert"},
        )


def _arg(handler, name: str) -> str | None:
    raw = handler.get_query_argument(name, None)
    if raw is None:
        return None
    text = raw.strip()
    return text or None


def _text(value: Any) -> str | None:
    """TIMESTAMPTZ → 控制面时间字符串；TEXT 列原样；空值 → None。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    text = str(value).strip()
    return text or None


def _instant(name: str, raw: str | None) -> datetime | None:
    """解析时间过滤参数。

    接受两种写法：控制面格式 `YYYY-MM-DD HH:MM:SS`（无后缀，按 Asia/Shanghai），
    以及带时区的 ISO 8601（`2026-11-15T02:10:00Z` / `+08:00`）。运维手工排查时
    两种都会写，都收；解析不了就 400，不猜。
    """
    if not raw:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        return timeutil.parse(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise bad_param(
            name, "时间格式应为 YYYY-MM-DD HH:MM:SS 或带时区的 ISO 8601"
        ) from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timeutil.TZ)
    return parsed


def _level_label(value: Any) -> str:
    """把库内级别与调用方级别归一成同一档（`WARN` → `WARNING`）。

    库里 `ck_ops_event_level` 只允许 `WARN`（0020 迁移的 CHECK），而设置键
    `log_level` 的枚举与契约文案写的是 `WARNING`；两边都要能写能读，所以入参
    收两种写法，出参统一 `WARNING`。
    """
    text = str(value or "").strip().upper() or "INFO"
    return LEVEL_ALIASES.get(text, text)


def _level_filter(handler) -> str | None:
    """`?level=` 归一成**库值**（`WARN`），因为过滤是直接落到 SQL 的 `level = %s`。"""
    want = _arg(handler, "level")
    if not want:
        return None
    value = _level_label(want)
    if value not in DISPLAY_LEVELS:
        raise bad_param("level", "只能是 DEBUG / INFO / WARN / WARNING / ERROR")
    return "WARN" if value == "WARNING" else value


def _limit_arg(handler) -> int:
    """`?limit=`：默认 50、最大 200；超过上限 400 拒绝，不夹取。"""
    raw = _arg(handler, "limit")
    if raw is None:
        return LOG_LIMIT_DEFAULT
    try:
        value = int(raw, 10)
    except ValueError:
        raise bad_param("limit", "必须是整数") from None
    if value < 1:
        raise bad_param("limit", "必须大于等于 1")
    if value > LOG_LIMIT_MAX:
        raise bad_param("limit", f"不能超过 {LOG_LIMIT_MAX}（拒绝，不夹取）")
    return value


def _encode_cursor(row: dict[str, Any]) -> str:
    """游标 = base64url(JSON `{t:ts,i:id}`)，绑排序键 `(ts DESC, id DESC)`。

    契约 §9.15 要求运维日志的 cursor 独立于状态 WS；这里不保存服务端快照，
    只把稳定排序键带回去，数据变了也不会漏页/重页（键不变则位置不变）。
    """
    moment = row.get("ts")
    stamp = moment.isoformat() if isinstance(moment, datetime) else str(moment or "")
    payload = json.dumps(
        {"t": stamp, "i": str(row.get("id"))}, separators=(",", ":"), ensure_ascii=True
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_cursor(raw: str) -> tuple[datetime, int]:
    """解游标；任何非法形态都 400 `common.bad_param`（提示从第一页重来）。"""
    text = str(raw or "").strip()
    if not text or len(text) > _CURSOR_MAX_LENGTH:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    try:
        payload = json.loads(
            base64.urlsafe_b64decode((text + "=" * (-len(text) % 4)).encode("ascii")).decode(
                "utf-8"
            )
        )
    except ValueError:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始") from None
    if not isinstance(payload, dict):
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    stamp, ident = payload.get("t"), payload.get("i")
    if not isinstance(stamp, str) or not isinstance(ident, str):
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    try:
        moment = datetime.fromisoformat(stamp)
        number = int(ident, 10)
    except ValueError:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始") from None
    if moment.tzinfo is None:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    return moment, number


def _state_domain(row: dict[str, Any]) -> str:
    """判定事件属于哪个域；显式列优先，其次按 `event_code` / `component` 前缀。"""
    if row.get("execution_id") or row.get("step_id"):
        return "execution"
    for field in ("event_code", "component"):
        text = str(row.get(field) or "").strip().lower()
        for prefix, domain in _DOMAIN_BY_PREFIX:
            if text.startswith(prefix):
                return domain
    return "execution"


async def _recovery_states(db, execution_ids: list[str]) -> dict[str, str]:
    """批量取执行实例的 `recovery_state`（一次查询，不做 N+1）。"""
    ids = sorted({str(x) for x in execution_ids if x})
    if not ids:
        return {}
    rows = await db.fetch_all(
        "SELECT id, recovery_state FROM dfc_execution WHERE id = ANY(%s)", (ids,)
    )
    return {str(row["id"]): str(row.get("recovery_state") or "unknown") for row in rows}


def log_item(row: dict[str, Any], recovery_state: str | None = None) -> dict[str, Any]:
    """一条运维事件的对外形状（契约 §9.15 逐字字段 + 两个归属兼容字段）。"""
    domain = _state_domain(row)
    execution_id = str(row["execution_id"]) if row.get("execution_id") else None
    level = _level_label(row.get("level"))
    epoch = row.get("epoch")
    return {
        "id": row.get("id"),
        "ts": _text(row.get("ts")),
        "level": level,
        "role": row.get("role") or "",
        "instance_id": row.get("instance_id") or "",
        "component": row.get("component") or "",
        "trace_id": row.get("trace_id") or None,
        "event_code": row.get("event_code") or "",
        "state_domain": domain,
        "execution_id": execution_id,
        "operation_id": None,
        "execution": (
            {"recovery_state": recovery_state or "unknown"} if execution_id else None
        ),
        "publication": None,
        "series_identity": None,
        # 未采集到的质量/证据字段一律 null，不写成 "good"
        "quality": None,
        "quality_reason": None,
        "evidence_revision": None,
        # `event_code` 本身就是稳定的安全错误码；只有 WARNING / ERROR 才当错误码给
        "safe_error_code": (
            str(row.get("event_code"))
            if level in ("WARNING", "ERROR") and row.get("event_code")
            else None
        ),
        "safe_message": row.get("safe_message") or "",
        # --- 归属：运维需要知道这条事件属于平台面还是某个空间 ---
        "scope": str(row.get("scope") or "platform").strip().lower() or "platform",
        "workspace_id": row.get("workspace_id") or None,
        "node_id": row.get("node_id") or None,
        "step_id": row.get("step_id") or None,
        "flow_id": row.get("flow_id") or None,
        "attempt": row.get("attempt"),
        "epoch": int(epoch) if epoch is not None else None,
    }


async def list_logs(db, *, user: dict[str, Any] | None, handler) -> dict[str, Any]:
    """`GET /ops/logs`：按角色 / 实例 / 组件 / trace / 级别 / 时间窗的 keyset 分页。

    契约 §9.15 给这个端点的是 `cursor?/limit?` 与 `{items,next_cursor,has_more}`
    （运维日志的 cursor 独立于状态 WS，不是通用 `page/size` 口径）：排序键是
    `(ts DESC, id DESC)`，游标只带这两个键，不服务端存快照。
    """
    assert_ops_logs_read(user)
    limit = _limit_arg(handler)
    cursor = _arg(handler, "cursor")
    scope_filter = (handler.get_query_argument("scope", None) or "").strip().lower() or None
    if scope_filter and scope_filter not in ALERT_SCOPES:
        raise bad_param("scope", "只能是 platform 或 workspace")
    role_filter = _arg(handler, "role")
    instance_filter = _arg(handler, "instance_id")
    component_filter = _arg(handler, "component")
    trace_filter = _arg(handler, "trace_id")
    level_filter = _level_filter(handler)
    start = _instant("from", _arg(handler, "from"))
    end = _instant("to", _arg(handler, "to"))
    if start and end and start >= end:
        raise bad_param("from", "必须早于 to")

    where: list[str] = []
    params: list[Any] = []
    if scope_filter:
        where.append("lower(scope) = %s")
        params.append(scope_filter)
    if role_filter:
        where.append("role = %s")
        params.append(role_filter)
    if instance_filter:
        where.append("instance_id = %s")
        params.append(instance_filter)
    if component_filter:
        where.append("component = %s")
        params.append(component_filter)
    if trace_filter:
        where.append("trace_id = %s")
        params.append(trace_filter)
    if level_filter:
        where.append("level = %s")
        params.append(level_filter)
    if start:
        where.append("ts >= %s")
        params.append(start)
    if end:
        where.append("ts <= %s")
        params.append(end)
    if cursor:
        moment, ident = _decode_cursor(cursor)
        where.append("(ts < %s OR (ts = %s AND id < %s))")
        params.extend([moment, moment, ident])
    cond = (" WHERE " + " AND ".join(where)) if where else ""

    # 多取一条判是否还有下一页，避免额外 count(*)：这个表单可能很大，
    # 而契约只要求 has_more/next_cursor，不要求 total。
    rows = await db.fetch_all(
        f"SELECT {_OPS_COLUMNS} FROM dfc_ops_event"
        + cond
        + " ORDER BY ts DESC, id DESC LIMIT %s",
        tuple([*params, limit + 1]),
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    states = await _recovery_states(db, [row.get("execution_id") for row in page_rows])
    items = [
        log_item(
            row,
            recovery_state=states.get(str(row["execution_id"]))
            if row.get("execution_id")
            else None,
        )
        for row in page_rows
    ]
    return {
        "items": items,
        "next_cursor": _encode_cursor(page_rows[-1]) if has_more and page_rows else None,
        "has_more": has_more,
    }


async def log_detail(db, *, user: dict[str, Any] | None, event_id: str) -> dict[str, Any]:
    """`GET /ops/logs/{event_id}`：单条结构化安全事件。

    不存在与非法 id 都是 404（都用 `resource.not_found` 这一个已登记码承载：
    契约 §3.2 没有为运维事件单列 not_found，报告里已记为缺口）。
    """
    assert_ops_logs_read(user)
    text = str(event_id or "").strip()
    try:
        key = int(text, 10)
    except ValueError:
        raise ApiError("resource.not_found", "运维事件不存在") from None
    row = await db.fetch_one(
        f"SELECT {_OPS_COLUMNS} FROM dfc_ops_event WHERE id = %s", (key,)
    )
    if row is None:
        raise ApiError("resource.not_found", "运维事件不存在")
    states = await _recovery_states(
        db, [row.get("execution_id")] if row.get("execution_id") else []
    )
    reference = None
    if row.get("execution_id"):
        reference = {
            "execution_id": str(row["execution_id"]),
            "flow_id": row.get("flow_id") or None,
            "step_id": row.get("step_id") or None,
            "recovery_state": states.get(str(row["execution_id"])) or "unknown",
        }
    detail = log_item(
        row,
        recovery_state=reference["recovery_state"] if reference else None,
    )
    detail["execution_ref"] = reference
    return detail


async def list_ops_alerts(db, *, user: dict[str, Any] | None, handler) -> dict[str, Any]:
    """`GET /ops/alerts`：平台告警 DTO 列表 + 该 scope 内的 counts。

    契约原文：「平台告警不能通过 `/alerts` 业务读旁路显示」——运维面的入口与
    业务面分开，普通角色即便有 `运行` 权限也只会在 `/alerts` 看到自己被授权的
    空间告警，看不到平台告警。
    """
    assert_ops_alerts_read(user)
    page, size = parse_paging(handler, default_size=LOG_PAGE_SIZE)
    scope_filter = (handler.get_query_argument("scope", None) or "").strip().lower()
    if not scope_filter:
        scope_filter = "platform"
    if scope_filter not in ALERT_SCOPES:
        raise bad_param("scope", "只能是 platform 或 workspace")
    role_filter = _arg(handler, "role")
    component_filter = _arg(handler, "component")
    severity_filter = _arg(handler, "severity") or _arg(handler, "level")
    start = _instant("from", _arg(handler, "from"))
    end = _instant("to", _arg(handler, "to"))
    if start and end and start >= end:
        raise bad_param("from", "必须早于 to")

    where: list[str] = ["lower(scope) = %s"]
    params: list[Any] = [scope_filter]
    if role_filter:
        where.append("role = %s")
        params.append(role_filter)
    if component_filter:
        where.append("component = %s")
        params.append(component_filter)
    if start:
        where.append("ts >= %s")
        params.append(start)
    if end:
        where.append("ts <= %s")
        params.append(end)
    base_cond = " WHERE " + " AND ".join(where)

    # 契约 §9.15（D-111 裁决）：`/ops/alerts` 的 counts 与 `/alerts` 同为七键——
    # `status` 是人的动作（open/acknowledged）、`condition_state` 是事实是否仍在持续
    # （active/resolved），两者正交，同一条告警会同时落入各维度的一个桶。
    counts = {
        "open": 0,
        "acknowledged": 0,
        "active": 0,
        "resolved": 0,
        "critical": 0,
        "warning": 0,
        "info": 0,
    }
    grouped = await db.fetch_all(
        "SELECT lower(status) AS st, lower(level) AS lv,"
        " lower(condition_state) AS cs, count(*) AS n FROM dfc_alert"
        + base_cond
        + " GROUP BY 1, 2, 3",
        tuple(params),
    )
    for row in grouped:
        number = int(row["n"] or 0)
        state = str(row["st"] or "").strip().lower()
        if state:
            counts[alert_service._status_machine(state)] += number
        # 事实状态独立计数：ACK 过的告警仍可能是 active（故障没恢复）
        counts[alert_service._condition_state(row.get("cs"))] += number
        # 历史行可能是中文等级（严重/警告/提示）：与 `/alerts` 共用同一归一函数，
        # 别在这里再写一份映射
        counts[alert_service.severity_bucket(row["lv"])] += number

    filters = list(where)
    filter_params: list[Any] = list(params)
    severity = alert_service._severity_value(severity_filter)
    if severity and severity in alert_service.SEVERITIES:
        # 与 counts 同口径：存量中文等级行（严重/警告/提示）也要能被筛出来
        filters.append(alert_service.severity_sql() + " = %s")
        filter_params.append(severity)
    cond = " WHERE " + " AND ".join(filters)

    total = int(
        await db.fetch_value("SELECT count(*) FROM dfc_alert" + cond, tuple(filter_params))
        or 0
    )
    rows = await db.fetch_all(
        f"SELECT {alert_service._DETAIL_COLUMNS} FROM dfc_alert"
        + cond
        + " ORDER BY ts DESC NULLS LAST, id DESC LIMIT %s OFFSET %s",
        tuple([*filter_params, size, max(page - 1, 0) * size]),
    )
    return paged(
        await alert_service.shape_details(db, rows),
        total,
        page,
        size,
        counts=counts,
        scope=scope_filter,
        scope_revision=await workspace.permission_revision(db),
    )


# --------------------------------------------------------------------------- #
# PostgreSQL WAL 归档状态（只读观测，供设置页展示）
#
# 这是**观测量**，不是判据：读不到就是 unknown，绝不返回 0 或空串冒充，
# 也绝不因为读不到而 500 —— 归档不可观测不应把整个 /readiness 变成故障。
# 归档状态不进入 `ready` / `blocked_reasons`（那两项由 identity.readiness 决定）。
# --------------------------------------------------------------------------- #

#: 设置页只读展示关心的 `pg_settings` 参数（顺序即展示顺序）
ARCHIVE_SETTINGS = (
    "archive_mode",
    "archive_command",
    "archive_timeout",
    "wal_level",
)

#: `archive_command` 里这些形态含口令，输出前一律脱敏
_PASSWORD_PATTERNS = (
    # PGPASSWORD=xxx / password=xxx / PASSWORD = 'xxx'
    re.compile(r"(?i)\b((?:PG)?PASSWORD\s*=\s*)('[^']*'|\"[^\"]*\"|\S+)"),
    # postgres://user:secret@host/db
    re.compile(r"(?i)(://[^/\s:@]+:)([^/\s@]+)(@)"),
)


def _mask_command(command: Any) -> Any:
    """把归档命令里的口令替换成 `***`；非字符串原样返回。

    只做脱敏，不改命令本身：设置页要能看到「归档命令配的是什么」，
    但不该看到服务运行身份的口令。
    """
    if not isinstance(command, str):
        return command
    masked = _PASSWORD_PATTERNS[0].sub(r"\1***", command)
    masked = _PASSWORD_PATTERNS[1].sub(r"\1***\3", masked)
    return masked


def _stamp(value: Any) -> str | None:
    """时间列 → 控制面时间字符串；None 保持 None（不填当前时间冒充）。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


async def pg_archive_status(
    db: Any, *, target_dir: str | None = None
) -> dict[str, Any]:
    """读 PG 的 WAL 归档状态（只读）。

    返回 `{quality, quality_reason, sampled_at, target_dir, settings, archiver}`。
    `quality` 只有 `fresh` / `unknown` 两种：任何一步读不到都整体降级为 `unknown`
    并给出 `quality_reason`（异常类名，不含 DSN、路径或 SQL 文本）。
    """
    if target_dir is None:
        target_dir = os.environ.get("DFC_PG_ARCHIVE_DIR") or None

    try:
        rows = await db.fetch_all(
            "SELECT name, setting, pending_restart FROM pg_settings"
            " WHERE name = ANY(%s)",
            (list(ARCHIVE_SETTINGS),),
        )
        archiver_rows = await db.fetch_all(
            "SELECT archived_count, failed_count, last_archived_wal,"
            " last_archived_time, last_failed_wal, last_failed_time, stats_reset"
            " FROM pg_stat_archiver"
        )
    except Exception as exc:  # noqa: BLE001 —— 观测失败不许变成 500
        return {
            "quality": "unknown",
            "quality_reason": type(exc).__name__,
            "sampled_at": timeutil.fmt(),
            "target_dir": target_dir,
            "settings": {},
            "archiver": None,
        }

    settings: dict[str, Any] = {}
    pending_restart = False
    for row in rows or ():
        name = str(row["name"])
        value = row["setting"]
        if name == "archive_command":
            value = _mask_command(value)
        settings[name] = {
            "value": value,
            "pending_restart": bool(row.get("pending_restart")),
        }
        if row.get("pending_restart"):
            pending_restart = True

    archiver = None
    if archiver_rows:
        row = archiver_rows[0]
        archiver = {
            "archived_count": int(row["archived_count"] or 0),
            "failed_count": int(row["failed_count"] or 0),
            "last_archived_wal": row["last_archived_wal"],
            "last_archived_time": _stamp(row["last_archived_time"]),
            "last_failed_wal": row["last_failed_wal"],
            "last_failed_time": _stamp(row["last_failed_time"]),
            "stats_reset": _stamp(row["stats_reset"]),
        }

    return {
        "quality": "fresh",
        "quality_reason": None,
        "sampled_at": timeutil.fmt(),
        "target_dir": target_dir,
        "pending_restart": pending_restart,
        "settings": settings,
        "archiver": archiver,
    }