"""审计日志（架构设计 §9.8）。

`dfc_audit` 只追加：本模块只提供 INSERT 与查询，不提供 UPDATE / DELETE。
禁止写入明文口令、token、`cred_cipher`、`DFC_SECRET_KEY`、完整 DSN 或请求体原文。
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import bad_param
from dfc.common.paging import paged

RESULT_OK = "ok"
RESULT_DENIED = "denied"
RESULT_ERROR = "error"

RESULT_LABELS = {"ok": "成功", "denied": "拒绝", "error": "失败"}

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


async def list_audits(
    db,
    *,
    page: int,
    size: int,
    action: str | None = None,
    keyword: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    """分页查询审计；`keyword` 匹配账号 / 姓名 / 目标 / 动作。"""
    where: list[str] = []
    params: list[Any] = []
    if action:
        where.append("action = %s")
        params.append(action)
    if keyword:
        where.append("(account ILIKE %s OR name ILIKE %s OR target ILIKE %s OR action ILIKE %s)")
        like = f"%{keyword}%"
        params.extend([like, like, like, like])
    if date_from:
        where.append("ts >= %s")
        params.append(_time_bound(date_from, "from"))
    if date_to:
        where.append("ts <= %s")
        params.append(_time_bound(date_to, "to"))
    clause = (" WHERE " + " AND ".join(where)) if where else ""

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
