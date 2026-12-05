"""审计日志（架构设计 §9.8）。

`dfc_audit` 只追加：本模块只提供 INSERT 与查询，不提供 UPDATE / DELETE。
禁止写入明文口令、token、`cred_cipher`、`DFC_SECRET_KEY`、完整 DSN 或请求体原文。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any, Sequence

from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import bad_param
from dfc.common.paging import paged

RESULT_OK = "ok"
RESULT_DENIED = "denied"
RESULT_ERROR = "error"
RESULT_DENIED = "denied"
RESULT_ERROR = "error"

RESULT_LABELS = {"ok": "成功", "denied": "拒绝", "error": "失败"}

#: 统计端点的桶粒度（契约 §9.8 追加端点）。`auto` 只出现在入参，不是输出取值。
GRANULARITIES = ("hour", "day")
#: `result` 过滤值：表内枚举原样匹配，`fail` 是派生的聚合口径（非 `ok` 即失败）。
RESULT_FILTERS = frozenset(RESULT_LABELS) | {"fail"}
#: `buckets` 上限：超出按更粗粒度并附 `coarsened`（仅此时出现的追加字段）。
BUCKET_LIMIT = 400
#: 统计默认窗口 = 最近 24 小时；自动粒度阈值 = 48 小时（以内按小时）。
STATS_WINDOW = timedelta(hours=24)
AUTO_HOUR_MAX = timedelta(hours=48)
#: `top_actions` / `top_accounts` 各取前 N 条。
TOP_N = 8

#: `masked_summary` 允许出现的字段名（白名单；白名单之外的键一律丢弃）。
SUMMARY_FIELDS = frozenset(
    {
        "account",
        "name",
        "role",
        "role_key",
        "status",
        "dept",
        "employee_no",
        "email",
        "phone",
        "title",
        "remark",
        "desc",
        "descr",
        "color",
        "builtin",
        "group",
        "action",
        "level",
        "user_id",
        "workspace_id",
        "workspace_status",
        "note",
        # 系统设置（`dfc_setting` 的 25 个业务键）。设置变更要能按「哪个键从什么
        # 变成什么」复核（契约 §9.8 `:1312`），所以这些键必须进白名单，否则
        # `setting_service` 传进来的 before/after 会被整条丢弃。
        # 25 个键都不是秘密（无口令/token/DSN），值可以按枚举字段回显。
        "block_rows",
        "block_bytes_mb",
        "block_max_latency_ms",
        "retention_age_min",
        "retention_bytes_gb",
        "heartbeat_node",
        "heartbeat_task",
        "missing_times",
        "max_chain",
        "grayscale_blocks",
        "retention_exec_chunk_days",
        "retention_exec_log_days",
        "retention_execution_days",
        "retention_alert_days",
        "retention_audit_days",
        "retention_login_attempt_days",
        "require_manual_confirm",
        "node_sample_interval_sec",
        "node_sample_stale_sec",
        "bus_sample_interval_sec",
        "log_level",
        "gc_interval_sec",
        "gc_batch_rows",
        "gc_batch_pause_ms",
        "resource_min_versions",
    }
)

#: 只记「字段名」、绝不回显值的字段——账号资料与自由文本本身就可能含敏感内容。
SUMMARY_NAME_ONLY = frozenset(
    {
        "account",
        "name",
        "dept",
        "employee_no",
        "email",
        "phone",
        "title",
        "remark",
        "desc",
        "descr",
        "note",
    }
)

#: 取值域封闭、可以回显值的字段（便于排查「从什么改成了什么」）。
#: 可以回显 `字段名=值` 的字段（值截断到 32 字符）。设置键一并列在这里：
#: 设置变更的复核价值全在「从什么变成什么」，只记键名等于没记（契约 §9.8 `:1312`）。
SUMMARY_ENUM_FIELDS = frozenset(
    {
        "role",
        "role_key",
        "status",
        "builtin",
        "group",
        "action",
        "level",
        "workspace_status",
        # 25 个设置业务键（与 `dfc/services/setting.py` 的 BUSINESS_KEYS 同集合）
        "block_rows",
        "block_bytes_mb",
        "block_max_latency_ms",
        "retention_age_min",
        "retention_bytes_gb",
        "heartbeat_node",
        "heartbeat_task",
        "missing_times",
        "max_chain",
        "grayscale_blocks",
        "retention_exec_chunk_days",
        "retention_exec_log_days",
        "retention_execution_days",
        "retention_alert_days",
        "retention_audit_days",
        "retention_login_attempt_days",
        "require_manual_confirm",
        "node_sample_interval_sec",
        "node_sample_stale_sec",
        "bus_sample_interval_sec",
        "log_level",
        "gc_interval_sec",
        "gc_batch_rows",
        "gc_batch_pause_ms",
        "resource_min_versions",
    }
)

#: 出现这些片段的字段名 / 取值一律不进摘要：口令、哈希、令牌、密钥、连接串。
SENSITIVE_HINTS = (
    "password",
    "passwd",
    "pwd",
    "hash",
    "token",
    "secret",
    "dsn",
    "cipher",
    "cred",
    "secret_key",
    "salt",
)

SUMMARY_MAX = 240


def _leaks(text: str) -> bool:
    lowered = text.lower()
    return any(hint in lowered for hint in SENSITIVE_HINTS)


def masked_summary(changed: dict[str, Any] | None) -> str | None:
    """把「改了哪些字段」压成一条**脱敏**摘要，可直接写 `dfc_audit.masked_summary`。

    规则（保守优先）：
    1. 字段名必须命中 `SUMMARY_FIELDS`，否则丢弃；
    2. 字段名或取值命中 `SENSITIVE_HINTS`（口令 / 哈希 / 令牌 / DSN / 密钥等）一律丢弃；
    3. `SUMMARY_NAME_ONLY` 里的字段只记字段名，不回显值；
    4. 只有取值域封闭的字段（角色 key、状态、层级等）才回显值，单值截断 32 字符；
    5. 整条摘要截断到 240 字符，没有可写内容时返回 None（写库即为 NULL）。
    """
    if not changed:
        return None
    parts: list[str] = []
    for raw_field, value in changed.items():
        field = str(raw_field or "").strip().lower()
        if not field or _leaks(field) or field not in SUMMARY_FIELDS:
            continue
        if field in SUMMARY_NAME_ONLY:
            parts.append(field)
            continue
        if field in SUMMARY_ENUM_FIELDS and value is not None:
            shown = "null" if value is None else str(value).strip()[:32]
            if not _leaks(shown):
                parts.append(f"{field}={shown}")
                continue
        parts.append(field)
    if not parts:
        return None
    text = "变更：" + "、".join(parts)
    return text[:SUMMARY_MAX]


#: 结构化摘要（`change_summary`）的规模上限：单层对象 ≤ 20 个键、单列表 ≤ 20 项、
#: 字符串值 ≤ 16384 字符（与命令正文上限 `MAX_COMMAND_BYTES` 同口径——D-190 要求
#: 命令正文入审计，不能被摘要的字符串上限掐掉）、整条序列化后 ≤ 65536 字符。
#: 超出即整条丢弃（写库为 `{}`），不做截断——半截的 JSON 比没有更难判断真伪。
CHANGE_SUMMARY_ENTRIES = 20
CHANGE_SUMMARY_TEXT = 16384
CHANGE_SUMMARY_MAX = 65536

#: 结构化摘要里额外禁掉的键名片段（`SENSITIVE_HINTS` 之外，凭据相关的人工名）。
CHANGE_SENSITIVE_KEYS = (
    "username",
    "user_name",
    "login",
    "passphrase",
    "private_key",
    "public_key",
    "envelope",
    "nonce",
    "key_id",
    "keyring",
)


def _change_key_ok(field: str) -> bool:
    """结构化摘要的键名：非空、≤ 48 字符、不含敏感片段（两套提示词都查）。"""
    if not field or len(field) > 48:
        return False
    if _leaks(field):
        return False
    return not any(hint in field for hint in CHANGE_SENSITIVE_KEYS)


def _redaction_marker(text: str) -> dict[str, Any]:
    """取值含敏感片段时的占位标记：审计要能看出「这里本来有内容，被按脱敏规定丢了」。

    只给长度与原因，绝不回显原文——`bytes` 让读取方能用命令正文的 sha256/长度做对账
    （契约 §7、架构 `:2696` 的脱敏是硬约束，优先于「正文可追溯」）。
    """
    return {"redacted": True, "reason": "contains_secret", "bytes": len(text.encode("utf-8"))}


def _change_scalar(value: Any) -> Any:
    """把标量收成可 JSON 序列化的安全值。

    取值含敏感片段（口令/令牌/DSN/密文等）时**不留原文**，改留 `_redaction_marker()`
    占位对象——静默丢弃会让审计看起来「这条命令没有正文」，与真实情况不符。
    """
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if value == value and value not in (float("inf"), float("-inf")) else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if _leaks(text):
            return _redaction_marker(text)
        return text[:CHANGE_SUMMARY_TEXT]
    return None


def masked_change_summary(changed: Any) -> dict[str, Any]:
    """把结构化变更快照脱敏成可直接写 `dfc_audit.change_summary` 的 JSON 对象。

    规则（保守优先，宁缺勿错）：
    1. 只接受「JSON 对象 + 一层嵌套」；其它形状（数组、标量、深嵌套）整条丢弃成 `{}`；
    2. 键名必须通过 `_change_key_ok()`：命中 `SENSITIVE_HINTS`（口令/哈希/令牌/DSN/
       密钥/凭据等）或 `CHANGE_SENSITIVE_KEYS`（账号、口令、信封、nonce、key_id 等）
       的键**连同取值**一起丢弃——凭据类事实只能记「换了几个字段」这类计数，不能记值；
    3. 取值只留 `bool` / `int` / 有限 `float` / 脱敏 `str`（≤ 16384 字符，与命令正文
       上限同口径）以及它们的一层列表；其余类型丢弃；含敏感片段的取值不留原文，
       改留 `{"redacted": true, "reason": "contains_secret", "bytes": N}` 占位（见
       `_redaction_marker()`），避免审计出现「以为存了其实没有」的空白；
    4. 规模超限（键数 / 列表项 / 序列化长度）整条丢弃成 `{}`，不写半截 JSON。

    调用方传入 `None` 或空对象时返回 `{}`——与列默认值一致，读侧据此判断「没有结构化摘要」。
    """
    if not isinstance(changed, dict) or not changed:
        return {}
    result: dict[str, Any] = {}
    for raw_field, value in changed.items():
        field = str(raw_field or "").strip().lower()
        if not _change_key_ok(field):
            continue
        if isinstance(value, dict):
            nested: dict[str, Any] = {}
            for raw_key, item in value.items():
                key = str(raw_key or "").strip().lower()
                if not _change_key_ok(key) or len(nested) >= CHANGE_SUMMARY_ENTRIES:
                    continue
                scalar = _change_scalar(item)
                if scalar is not None:
                    nested[key] = scalar
            if nested:
                result[field] = nested
            continue
        if isinstance(value, (list, tuple)):
            items = [
                scalar
                for scalar in (_change_scalar(item) for item in list(value)[:CHANGE_SUMMARY_ENTRIES])
                if scalar is not None
            ]
            if items:
                result[field] = items
            continue
        scalar = _change_scalar(value)
        if scalar is not None:
            result[field] = scalar
        if len(result) >= CHANGE_SUMMARY_ENTRIES:
            break
    if not result:
        return {}
    try:
        size = len(json.dumps(result, ensure_ascii=False, sort_keys=True))
    except (TypeError, ValueError):
        return {}
    return result if size <= CHANGE_SUMMARY_MAX else {}


def client_ip(handler) -> str:
    """取真实客户端 IP：只有来自受信代理的请求才看 X-Forwarded-For 最左段。"""
    remote = (handler.request.remote_ip or "").strip()
    if remote and remote in config.TRUSTED_PROXIES:
        forwarded = (handler.request.headers.get("X-Forwarded-For") or "").strip()
        if forwarded:
            return forwarded.split(",")[0].strip()
    return remote


async def record(
    db,
    *,
    account: str,
    name: str,
    role: str,
    action: str,
    target: str | None = None,
    result: str = RESULT_OK,
    ip: str | None = None,
    user_id: str | None = None,
    conn=None,
    trace_id: str | None = None,
    workspace_id: str | None = None,
    target_kind: str | None = None,
    target_id: str | None = None,
    before_revision: int | None = None,
    after_revision: int | None = None,
    masked_summary: str | None = None,
    change_summary: dict[str, Any] | None = None,
    raw_input: bytes | None = None,
) -> None:
    """写一条审计。可传入已开启事务的连接，保证「业务变更 + 审计」同事务。

    新增参数全部可选（默认 None），既有调用点无需改动。`masked_summary` 只接受
    `masked_summary()` 产生的白名单脱敏摘要；调用方不得塞入口令、哈希、token、
    连接串或请求体原文。

    `change_summary` 是结构化变更快照（JSON 对象，架构 A.1.8 / D-189）：写入前一律
    过 `masked_change_summary()`，敏感键与敏感取值**连同键名**一起丢弃，规模超限
    整条丢弃成 `{}`。调用方不需要自己脱敏，但也**不该**主动塞凭据、口令、密文、
    nonce、key_id 或 DSN——脱敏是兜底，不是写入许可。

    `raw_input` 是**唯一**的原文例外通道（迁移 0091 的 `dfc_audit.input_frame`）：
    只给交互终端用。它逐字节进列，不 decode、不截断、不过 `masked_change_summary`；
    调用方必须自己保证长度在服务端预算内（超限就不调用，而不是让它被截断）。
    """
    summary = masked_summary
    if summary is not None:
        # 兜底：即使调用方传错内容，也不把疑似敏感片段写进审计表。
        summary = str(summary)[:SUMMARY_MAX]
        if _leaks(summary):
            summary = None
    sql = (
        "INSERT INTO dfc_audit("
        "ts, user_id, account, name, role, action, target, result, ip,"
        " trace_id, workspace_id, target_kind, target_id, before_revision, after_revision,"
        " masked_summary, change_summary, input_frame"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
    )
    params = (
        timeutil.now(),
        user_id,
        account,
        name,
        role,
        action,
        target,
        result,
        ip,
        trace_id,
        workspace_id,
        target_kind,
        target_id,
        before_revision,
        after_revision,
        summary,
        Jsonb(masked_change_summary(change_summary)),
        raw_input,
    )
    if conn is not None:
        await conn.execute(sql, params)
    else:
        await db.execute(sql, params)


async def record_for(
    db,
    user: dict[str, Any] | None,
    action: str,
    target: str | None = None,
    *,
    result: str = RESULT_OK,
    ip: str | None = None,
    conn=None,
    trace_id: str | None = None,
    workspace_id: str | None = None,
    target_kind: str | None = None,
    target_id: str | None = None,
    before_revision: int | None = None,
    after_revision: int | None = None,
    masked_summary: str | None = None,
    change_summary: dict[str, Any] | None = None,
    raw_input: bytes | None = None,
) -> None:
    """按当前登录用户写审计；扩展参数与 `record()` 同义，全部可选。"""
    extra: dict[str, Any] = {
        "trace_id": trace_id,
        "workspace_id": workspace_id,
        "target_kind": target_kind,
        "target_id": target_id,
        "before_revision": before_revision,
        "after_revision": after_revision,
        "masked_summary": masked_summary,
        "change_summary": change_summary,
        "raw_input": raw_input,
    }
    if not user:
        await record(
            db,
            account="",
            name="",
            role="",
            action=action,
            target=target,
            result=result,
            ip=ip,
            conn=conn,
            **extra,
        )
        return
    await record(
        db,
        user_id=user.get("id"),
        account=user.get("account", ""),
        name=user.get("name", ""),
        role=user.get("role", ""),
        action=action,
        target=target,
        result=result,
        ip=ip,
        conn=conn,
        **extra,
    )


def _ts_text(value: Any) -> str:
    """审计时间列表统一输出契约串 ``YYYY-MM-DD HH:MM:SS``（Asia/Shanghai）。

    迁移 0037（D-112）把 ``dfc_audit.ts`` 从 TEXT 改成 TIMESTAMPTZ，psycopg 交回
    ``datetime``；直接进出参会变成 ``+00:00`` 之类的时间戳形状（并可能撞上
    ``TypeError: Object of type datetime is not JSON serializable``），所以对外一律
    经 ``timeutil.fmt`` 还原。与 ``dfc/services/system/alerts.py`` 同名私有函数口径一致。
    """
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value or "")


def _time_bound(value: Any, field: str) -> datetime:
    """把 ``from`` / ``to`` 查询参数解析成 ``datetime``（列已是 TIMESTAMPTZ）。

    契约给的格式是 ``YYYY-MM-DD HH:MM:SS``（前端 datetimerange 的 value-format）。
    TEXT 时代非法串只是静默返回空结果；列改 TIMESTAMPTZ 后同样的串会让 PG 抛
    "invalid input syntax for type timestamp"，以 500 暴露，所以在服务层先校验成 400，
    与 ``dfc/services/system/alerts.py`` 的 ``_time_bound`` 保持一致。端点包含语义不变。
    """
    try:
        return timeutil.parse(value)
    except (TypeError, ValueError) as exc:
        raise bad_param(field, "时间格式应为 YYYY-MM-DD HH:MM:SS") from exc


def _result_clause(value: str) -> tuple[str, list[Any]]:
    """把 `result` 过滤值翻成 where 片段：表内枚举原样匹配，`fail` = denied ∪ error。

    `dfc_audit.result` 只有 ok / denied / error 三个取值，没有 `fail`；前端「成功 /
    失败 / 全部」三元开关要的是聚合口径，所以 `fail` 在这里翻成
    `result IN ('denied','error')`（接口契约 §9.8 明确 `fail` = denied ∪ error），
    不往表里塞新枚举值，也不改列上的语义。用 IN 而不是 `<> ok`：将来若新增
    结果枚举，`fail` 不会把它悄悄算进失败。
    """
    if value not in RESULT_FILTERS:
        raise bad_param("result", "只支持 ok / denied / error / fail")
    if value == "fail":
        return "result IN (%s, %s)", [RESULT_DENIED, RESULT_ERROR]
    return "result = %s", [value]


def _where(
    *,
    action: str | None = None,
    keyword: str | None = None,
    result: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> tuple[str, list[Any]]:
    """列表与统计共用的 where 构造：取值一律走参数，不拼进 SQL。

    时间边界取 `_time_bound` 解析后的 `datetime`（端点是 TIMESTAMPTZ，包含语义不变）。
    """
    where: list[str] = []
    params: list[Any] = []
    if action:
        where.append("action = %s")
        params.append(action)
    if keyword:
        # 契约 §9.8：keyword 是**字面子串**匹配，`%`、`_` 不当客户端通配符，
        # 先转义再包两侧 `%`，并显式 ESCAPE。默认转义符是反斜杠，PG 里
        # standard_conforming_strings=on 下字面反斜杠即转义符，写出来更明确。
        literal = keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        where.append(
            "(account ILIKE %s ESCAPE '\\' OR name ILIKE %s ESCAPE '\\'"
            " OR target ILIKE %s ESCAPE '\\' OR action ILIKE %s ESCAPE '\\')"
        )
        like = f"%{literal}%"
        params.extend([like, like, like, like])
    if result:
        fragment, extra = _result_clause(result)
        where.append(fragment)
        params.extend(extra)
    if since is not None:
        where.append("ts >= %s")
        params.append(since)
    if until is not None:
        where.append("ts <= %s")
        params.append(until)
    return ((" WHERE " + " AND ".join(where)) if where else ""), params


async def list_audits(
    db,
    *,
    page: int,
    size: int,
    action: str | None = None,
    keyword: str | None = None,
    result: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    """分页查询审计；`keyword` 匹配账号 / 姓名 / 目标 / 动作。"""
    clause, params = _where(
        action=action,
        keyword=keyword,
        result=result,
        since=_time_bound(date_from, "from") if date_from else None,
        until=_time_bound(date_to, "to") if date_to else None,
    )

    total_row = await db.fetch_one(f"SELECT count(*) AS c FROM dfc_audit{clause}", tuple(params))
    total = int(total_row["c"]) if total_row else 0
    rows = await db.fetch_all(
        "SELECT ts, user_id, account, name, role, action, target, result, ip,"
        " trace_id, workspace_id, target_kind, target_id, before_revision, after_revision, masked_summary,"
        " change_summary,"
        # 契约 §9.8（`:1312`）：`role` 是机器值，`role_title` 才是给人看的中文名。
        # 用标量子查询而不是 JOIN：dfc_role 也有 name/descr，JOIN 会让上面的列变歧义。
        " (SELECT r.name FROM dfc_role r WHERE r.key = dfc_audit.role) AS role_title"
        f" FROM dfc_audit{clause} ORDER BY ts DESC, id DESC LIMIT %s OFFSET %s",
        tuple(params) + (size, (page - 1) * size),
    )
    items = [
        {
            "ts": _ts_text(row["ts"]),
            "user": row["name"],
            "account": row["account"],
            "role": row["role"],
            "role_title": row["role_title"] or "",
            "action": row["action"],
            "target": row["target"] or "",
            "result": row["result"],
            "result_label": RESULT_LABELS.get(row["result"], row["result"]),
            "ip": row["ip"] or "",
            "trace_id": row["trace_id"] or "",
            "workspace_id": row["workspace_id"] or "",
            "target_kind": row["target_kind"] or "",
            "target_id": row["target_id"] or "",
            "before_revision": row["before_revision"],
            "after_revision": row["after_revision"],
            "change_summary": row["masked_summary"] or "",
            # D-189：结构化变更快照（脱敏 JSON 对象）。契约 §9.8 `:1415` 已把
            # `change_summary` 定义为「白名单字段的脱敏 before/after 摘要」文本，
            # 既有前端与集成测试都按字符串消费，所以结构化快照另起一键
            # `change_detail`；没有快照时给空对象（前端不必区分 null 与 {}）。
            "change_detail": row["change_summary"] or {},
        }
        for row in rows
    ]
    return paged(items, total, page, size)


def _tz_interval(value: datetime) -> str:
    """把 `_time_bound` 解析出的时区偏移换成 PG interval 文本。

    实测：`ts AT TIME ZONE '8 hours'` 会被 PG 当 POSIX 时区名解析成 **UTC-8**（
    `at time zone '+08:00'` 同样反向），而 `interval '8 hours'` 才是真实偏移。这里
    给出显式秒数，经 `%s::interval` 传入，既不受会话 TimeZone 影响，也不依赖 tzdata。
    """
    offset = value.utcoffset() or timedelta(0)
    return f"{int(offset.total_seconds())} seconds"


def _floor(value: datetime, granularity: str) -> datetime:
    """桶起点对齐：小时桶抹到整点，日桶抹到零点（都在 `_time_bound` 的同一时区里）。"""
    if granularity == "hour":
        return value.replace(minute=0, second=0, microsecond=0)
    return value.replace(hour=0, minute=0, second=0, microsecond=0)


def _step(granularity: str, days: int = 1) -> timedelta:
    return timedelta(hours=1) if granularity == "hour" else timedelta(days=days)


def _spans(
    lo: datetime, hi: datetime, granularity: str, days: int = 1
) -> list[tuple[datetime, datetime, datetime]]:
    """连续补齐的桶边界 `(桶键, 桶起点, 桶终点)`。

    首桶起点取 `max(桶键, lo)`、末桶终点取 `min(桶键 + 步长, hi)`，所以桶与
    `[lo, hi]` 严格等长覆盖、互不重叠——前端点某一根柱子拿到 `start`/`end` 就能
    直接下钻回列表（列表是闭区间 `ts >= start AND ts <= end`）。
    """
    unit = _step(granularity, days)
    spans: list[tuple[datetime, datetime, datetime]] = []
    cursor = _floor(lo, granularity)
    while cursor < hi:
        spans.append((cursor, max(cursor, lo), min(cursor + unit, hi)))
        cursor += unit
    if not spans:
        # `lo == hi` 且正好落在桶边界（如 `from=to=2026-03-01 00:00:00`）：仍给一根
        # 零长桶，避免「过滤条件下确实有行，却画不出一根柱子」。
        spans.append((_floor(lo, granularity), lo, hi))
    return spans


def _resolve_granularity(value: str | None, span: timedelta) -> str:
    """`auto`：跨度 ≤48h 按小时，否则按天；显式只接受 hour / day。"""
    if value in (None, "", "auto"):
        return "hour" if span <= AUTO_HOUR_MAX else "day"
    if value not in GRANULARITIES:
        raise bad_param("granularity", "只支持 auto / hour / day")
    return value


class _SnapshotReader:
    """把「Database」或「psycopg 连接」统一成 `fetch_all` / `fetch_one` 两个方法。

    `Database` 的快捷方法每次单独借连接（各自一条语句的快照）；统计需要在同一
    只读事务里跑四条 SELECT，直接把连接交进来时没有这两个方法，故包一层。两条
    分支都只读、都走 psycopg 3 的游标接口，不在此处引入业务语义。
    """

    def __init__(self, target: Any) -> None:
        self._target = target

    async def fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        if hasattr(self._target, "fetch_all"):
            return await self._target.fetch_all(sql, params)
        async with self._target.cursor() as cursor:
            await cursor.execute(sql, params)
            return list(await cursor.fetchall())

    async def fetch_one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        if hasattr(self._target, "fetch_one"):
            return await self._target.fetch_one(sql, params)
        async with self._target.cursor() as cursor:
            await cursor.execute(sql, params)
            return await cursor.fetchone()


async def audit_stats(
    db,
    *,
    action: str | None = None,
    keyword: str | None = None,
    result: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    granularity: str | None = None,
) -> dict[str, Any]:
    """审计统计聚合（契约 §9.8 追加端点，与列表同权限）。

    与 `list_audits` 复用同一 `_where` 与同一 `_time_bound` 解析口径：`from` / `to`
    缺省最近 24 小时，两端都是闭区间。桶连续补齐（含空桶），`sum(buckets.count)`
    恒等于 `summary.total`。

    桶数上限 `BUCKET_LIMIT`：小时桶超限退到日桶并附 `coarsened: true`；日桶仍超限时
    按 `days` 整日倍数合并（`granularity` 仍是 `day`，`start`/`end` 给出真实跨度），
    这样既不丢数据也不新增契约外字段。
    """
    # 契约 §9.8：`to` 缺省取「本次读取快照捕获并截到整秒」的服务端当前时间，
    # `from` 缺省回推 24 小时；只给 from 时 to 仍取当前时间。两端都是闭区间。
    until = (
        _time_bound(date_to, "to")
        if date_to
        else timeutil.now().replace(microsecond=0)
    )
    since = _time_bound(date_from, "from") if date_from else until - STATS_WINDOW
    if since > until:
        raise bad_param("from", "起始时间不能晚于结束时间")

    granularity = _resolve_granularity(granularity, until - since)
    coarsened = False
    days = 1
    spans = _spans(since, until, granularity)
    if len(spans) > BUCKET_LIMIT:
        if granularity == "hour":
            granularity = "day"
            spans = _spans(since, until, granularity)
        if len(spans) > BUCKET_LIMIT:
            days = -(-len(spans) // BUCKET_LIMIT)
            spans = _spans(since, until, granularity, days)
        coarsened = True

    clause, params = _where(
        action=action, keyword=keyword, result=result, since=since, until=until
    )

    async def _collect(q) -> dict[str, Any]:
        """在**同一只读快照**里取完桶、summary 与榜单。

        契约 §9.8：同一次响应的桶、summary 与两个榜单必须来自同一快照、同一
        授权集合与谓词，并发追加不能使各查询互相漂移；桶与 summary 的计数必须
        对得上。调用方用 REPEATABLE READ 只读事务包住本函数，四个 SELECT 共享
        同一快照；拿不到事务的替身对象（测试/其它封装）退化为逐条查询。
        """
        rows = await q.fetch_all(
            "SELECT date_trunc(%s, ts AT TIME ZONE %s::interval) AS bucket,"
            " count(*) AS c,"
            " count(*) FILTER (WHERE result = %s) AS ok,"
            " count(*) FILTER (WHERE result IN (%s, %s)) AS bad"
            f" FROM dfc_audit{clause} GROUP BY 1",
            (
                granularity,
                _tz_interval(since),
                RESULT_OK,
                RESULT_DENIED,
                RESULT_ERROR,
                *params,
            ),
        )
        counts: dict[datetime, tuple[int, int, int]] = {
            row["bucket"]: (int(row["c"]), int(row["ok"]), int(row["bad"]))
            for row in rows
        }

        buckets = []
        last_index = len(spans) - 1
        for index, (key, start, end) in enumerate(spans):
            total = success = fail = 0
            span_unit = _step(granularity, days)
            cursor = key
            while cursor < key + span_unit:
                # `date_trunc(... AT TIME ZONE <offset>)` 返回**无时区**的本地墙钟值，
                # 而桶键是 `_time_bound` 解析出的带 +08 的 `datetime`：查表时去掉 tzinfo，
                # 输出时仍用带时区的 `start` / `end` 走 `timeutil.fmt`。
                count, ok, bad = counts.get(cursor.replace(tzinfo=None), (0, 0, 0))
                total += count
                success += ok
                fail += bad
                cursor += _step(granularity)
            # 契约 §9.8：除末桶外一律 `[start,end)`，**末桶包含 end**。当末尾正好
            # 落在整点/零点（`to == 桶边界`）时，记录恰在 end 上会被 `date_trunc`
            # 归到下一个桶键；若不把它算进末桶就会漏计，front-end 的「桶和 =
            # summary.total」也随之失衡。内部边界仍只归右桶，符合半开区间。
            if index == last_index and end == key + span_unit:
                tail = counts.get((key + span_unit).replace(tzinfo=None), (0, 0, 0))
                total += tail[0]
                success += tail[1]
                fail += tail[2]
            buckets.append(
                {
                    "start": timeutil.fmt(start),
                    "end": timeutil.fmt(end),
                    "count": total,
                    "success": success,
                    "fail": fail,
                }
            )

        summary_row = await q.fetch_one(
            "SELECT count(*) AS total,"
            " count(*) FILTER (WHERE result = %s) AS ok,"
            " count(*) FILTER (WHERE result IN (%s, %s)) AS bad,"
            " count(DISTINCT account) AS accounts"
            f" FROM dfc_audit{clause}",
            (RESULT_OK, RESULT_DENIED, RESULT_ERROR, *params),
        )
        # 榜单按「次数降序，再键按 Unicode 码点升序」：同次数时顺序稳定，前端不会
        # 两次请求换位。PG 默认 collation 下 `ORDER BY action ASC` 等价于码点序。
        action_rows = await q.fetch_all(
            f"SELECT action, count(*) AS c FROM dfc_audit{clause}"
            " GROUP BY action ORDER BY count(*) DESC, action ASC LIMIT %s",
            (*params, TOP_N),
        )
        account_rows = await q.fetch_all(
            f"SELECT account, count(*) AS c FROM dfc_audit{clause}"
            " GROUP BY account ORDER BY count(*) DESC, account ASC LIMIT %s",
            (*params, TOP_N),
        )
        # 契约 §9.8：`name` 取该 account 在**本次过滤集合内**最新 `(ts,id)` 审计的
        # 已记录展示名，不查当前账户资料、不 `max(name)`（改名后应显示改名前的
        # 当时展示名）。榜单最多 8 项，逐账号各取一行，代价可接受。
        names: dict[str, str] = {}
        for row in account_rows:
            account = row["account"]
            if clause:
                name_clause = clause + " AND account = %s"
                name_params = (*params, account)
            else:
                name_clause = " WHERE account = %s"
                name_params = (account,)
            name_row = await q.fetch_one(
                f"SELECT name FROM dfc_audit{name_clause} ORDER BY ts DESC, id DESC LIMIT 1",
                name_params,
            )
            names[account] = (name_row or {}).get("name") or ""

        return {
            "buckets": buckets,
            "summary": {
                "total": int(summary_row["total"]) if summary_row else 0,
                "success": int(summary_row["ok"]) if summary_row else 0,
                "fail": int(summary_row["bad"]) if summary_row else 0,
                "distinct_accounts": int(summary_row["accounts"]) if summary_row else 0,
                "top_actions": [
                    {"action": row["action"], "count": int(row["c"])}
                    for row in action_rows
                ],
                "top_accounts": [
                    {
                        "account": row["account"],
                        "name": names.get(row["account"], ""),
                        "count": int(row["c"]),
                    }
                    for row in account_rows
                ],
            },
        }

    # 同一只读快照：REPEATABLE READ 保证四个 SELECT 看到同一份数据；
    # 只读事务不写审计、不触发采样。替身 db 没有 transaction() 时退化为逐条查询。
    if hasattr(db, "transaction"):
        async with db.transaction() as conn:
            await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            gathered = await _collect(_SnapshotReader(conn))
    else:
        gathered = await _collect(_SnapshotReader(db))

    payload: dict[str, Any] = {
        "from": timeutil.fmt(since),
        "to": timeutil.fmt(until),
        "granularity": granularity,
    }
    if coarsened:
        # 契约 §9.8：上限触发时追加的字段，正常粒度下不出现。
        payload["coarsened"] = True
    payload["buckets"] = gathered["buckets"]
    payload["summary"] = gathered["summary"]
    payload["generated_at"] = timeutil.fmt()
    return payload
