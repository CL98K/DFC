"""资源配置：来源（source）与刷新计划（refresh_schedule）的规范化与脱敏。

契约 §9.10.2 的三种资源
-----------------------
- `manual`：人工字典，没有来源与计划（`source_revision` 恒为 NULL）；
- `upload`：受控文件输入，`source = {datasource_id, input_id}`；
- `query`：单条只读 SQL，`source = {datasource_id, sql}`。

存储复用 0011/0016 的既有列，不另建表
-------------------------------------
- `source_ds_id` ← `datasource_id`；
- `source_ref`   ← `input_id`（upload）；
- `source_sql`   ← `sql`（query）；
- `refresh_schedule`（0046 新增 JSONB）存完整计划对象，`refresh_cron` 只存「启用时的
  cron 文本」供 `dfc-runtime` 的资源轮询使用（停用时置 NULL）——两处同源，不会漂移。

为什么 `source_revision` 在服务层维护
-------------------------------------
它必须和「源/schema/唯一键/计划是否真的变了」这个判断绑在一起，而判断要读行锁后的
旧值；写成数据库触发器会让 PUT 的 409 语义变得无法解释。0046 只加了 CHECK 兜底
（manual ⇔ NULL），自增逻辑在 `dfc/services/resource/dictionary.py`。
"""

from __future__ import annotations

import hashlib

import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dfc.common import jsonx
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import perm

#: 契约 §9.10.2 首发的资源类型（OBJECT/目录扫描留后续）。
SOURCE_KINDS = ("manual", "upload", "query")

#: 给客户看的类型中文名（文案里不出现内部枚举值）。
KIND_LABELS = {"manual": "人工字典", "upload": "受控文件", "query": "只读查询"}


def kind_label(kind: str) -> str:
    return KIND_LABELS.get(str(kind or ""), str(kind or "未知类型"))

#: 契约的默认计划：默认禁用；启用后按 cron 在 Asia/Shanghai 触发。
DEFAULT_SCHEDULE: dict[str, Any] = {
    "enabled": False,
    "cron": "",
    "timezone": "Asia/Shanghai",
    "misfire_policy": "coalesce_latest",
    "concurrency_policy": "skip",
}
MISFIRE_POLICIES = ("coalesce_latest", "run_all")
CONCURRENCY_POLICIES = ("skip", "queue")

_SQL_LEAD_RE = re.compile(r"^\s*(select|with)\b", re.IGNORECASE)
_SQL_FORBIDDEN_RE = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|truncate|grant|revoke|copy|call|do|exec|execute|vacuum)\b",
    re.IGNORECASE,
)
#: 只读 SQL 的行数上限：与契约「单条只读 SELECT」配套，防止误贴整库导出。
SQL_MAX_LENGTH = 20000


def _text(value: Any, *, field: str, max_length: int = 200, required: bool = True) -> str:
    if value is None:
        if required:
            raise bad_param(field, "不能为空")
        return ""
    if not isinstance(value, str):
        raise bad_param(field, "必须是字符串")
    text = value.strip()
    if required and not text:
        raise bad_param(field, "不能为空")
    if len(text) > max_length:
        raise bad_param(field, f"长度不能超过 {max_length} 个字符")
    return text


def _read_only_sql(raw: Any) -> str:
    sql = _text(raw, field="source.sql", max_length=SQL_MAX_LENGTH)
    if sql.rstrip(";").count(";"):
        raise bad_param("source.sql", "只允许单条只读查询")
    sql = sql.rstrip().rstrip(";").rstrip()
    if not _SQL_LEAD_RE.match(sql):
        raise bad_param("source.sql", "只允许单条只读查询（SELECT / WITH）")
    if _SQL_FORBIDDEN_RE.search(sql):
        raise bad_param("source.sql", "查询里不能包含写操作或管理语句")
    return sql


def normalize_schedule(raw: Any) -> dict[str, Any] | None:
    """`refresh_schedule` → 规范对象；缺省/`None` 表示「未配置计划」。"""
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise bad_param("refresh_schedule", "必须是对象")
    enabled = raw.get("enabled", False)
    if not isinstance(enabled, bool):
        raise bad_param("refresh_schedule.enabled", "必须是布尔值")
    schedule = dict(DEFAULT_SCHEDULE)
    schedule["enabled"] = enabled
    cron = _text(raw.get("cron"), field="refresh_schedule.cron", max_length=200, required=False)
    timezone = _text(
        raw.get("timezone", DEFAULT_SCHEDULE["timezone"]),
        field="refresh_schedule.timezone",
        max_length=64,
        required=False,
    ) or DEFAULT_SCHEDULE["timezone"]
    try:
        ZoneInfo(timezone)
    except (ZoneInfoNotFoundError, ValueError):
        raise bad_param("refresh_schedule.timezone", "时区不合法（例如 Asia/Shanghai）") from None
    misfire = _text(
        raw.get("misfire_policy", DEFAULT_SCHEDULE["misfire_policy"]),
        field="refresh_schedule.misfire_policy",
        max_length=32,
        required=False,
    ) or DEFAULT_SCHEDULE["misfire_policy"]
    if misfire not in MISFIRE_POLICIES:
        raise bad_param("refresh_schedule.misfire_policy", "不支持的补偿策略")
    concurrency = _text(
        raw.get("concurrency_policy", DEFAULT_SCHEDULE["concurrency_policy"]),
        field="refresh_schedule.concurrency_policy",
        max_length=32,
        required=False,
    ) or DEFAULT_SCHEDULE["concurrency_policy"]
    if concurrency not in CONCURRENCY_POLICIES:
        raise bad_param("refresh_schedule.concurrency_policy", "不支持的并发策略")
    if enabled:
        if not cron:
            raise bad_param("refresh_schedule.cron", "启用计划时必须给 cron")
        from dfc.services.schedule.schedule import parse_cron

        try:
            parse_cron(cron)
        except Exception:  # noqa: BLE001 - 解析器的异常类型不稳定，统一成 400
            raise bad_param("refresh_schedule.cron", "cron 表达式不合法") from None
    schedule.update(
        cron=cron,
        timezone=timezone,
        misfire_policy=misfire,
        concurrency_policy=concurrency,
    )
    return schedule


def schedule_cron(schedule: Mapping[str, Any] | None) -> str | None:
    """计划 → `dfc_resource.refresh_cron`（停用/无计划时 NULL）。"""
    if not schedule or not schedule.get("enabled"):
        return None
    return str(schedule.get("cron") or "").strip() or None


def assert_data_access(user: Mapping[str, Any] | None) -> None:
    """业务数据（草稿行 / 版本行 / 它们的导出）的读取门槛。

    契约 :1517：「auditor 仅读元信息和已发布 schema，业务 rows/导出另须对应数据源
    读取能力且 auditor 不获数据访问旁路」。矩阵里没有单独一行「业务数据」，但
    `数据源 / 连接 / 探测结构` 的级别正好是这个区分：能连上去探结构的是 `full`
    （普通角色、超管），审计角色只有 `read`（看得见元信息、看不见数据）。

    所以这里用维护意图判：`read` 级别不足以读业务数据。放在服务层而不是路由层，
    是因为同一份数据还有刷新、版本行等多个入口，逐个入口判会漏。
    """
    if not perm.can(user, "datasource", "datasource.probe", "maintenance"):
        raise ApiError("auth.forbidden")


async def _fetch_one(db: Any, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
    """同时接受 `Database`（有 `fetch_one`）与事务里的 psycopg conn。"""
    if hasattr(db, "fetch_one"):
        found = await db.fetch_one(sql, params)
    else:
        cursor = await db.execute(sql, params)
        found = await cursor.fetchone()
    return dict(found) if found is not None else None


async def load_datasource(
    db: Any,
    workspace_id: str,
    datasource_id: Any,
    *,
    user: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """取同空间的可用数据源；不存在/跨空间/已删都回 400（不泄露存在性）。

    契约 :1517 要求 upload/query 的创建、改源、手动刷新与计划启用都对**被引用的
    数据源**持有 DS-R（`数据源 / 连接 / 探测结构` 的读意图）。数据源本身由
    `workspace_id` 限定归属，因此带 `user` 时再核一次该账号的读能力——只按资源
    单行判权限会漏掉「能读这个资源 ≠ 能读它的来源」。
    """
    ds_id = _text(datasource_id, field="source.datasource_id", max_length=128)
    found = await _fetch_one(
        db,
        "SELECT id, name, type FROM dfc_datasource"
        " WHERE id = %s AND workspace_id = %s AND deleted_at IS NULL",
        (ds_id, workspace_id),
    )
    if found is None:
        raise bad_param("source.datasource_id", "数据源不存在或不属于该业务空间")
    if user is not None:
        perm.assert_can(user, "datasource", "datasource.read", "read")
    return found


async def load_file_input(
    db: Any,
    datasource_id: str,
    input_id: Any,
    *,
    user: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """受控文件输入必须是该数据源下 `ready` 的不可变输入（契约：input 冻结）。"""
    value = _text(input_id, field="source.input_id", max_length=128)
    found = await _fetch_one(
        db,
        "SELECT id, state, sha256, schema_json FROM dfc_file_input WHERE id = %s AND ds_id = %s",
        (value, datasource_id),
    )
    if found is None:
        raise bad_param("source.input_id", "文件输入不存在或不属于该数据源")
    if user is not None:
        perm.assert_can(user, "datasource", "datasource.read", "read")
    if str(found.get("state") or "") != "ready":
        raise ApiError("resource.source_invalid", "文件输入尚未就绪，不能作为资源来源")
    return found


async def normalize_source(
    db: Any,
    workspace_id: str,
    kind: str,
    raw: Any,
    *,
    user: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """校验并规范化 `source`（upload/query）→ `{datasource_id,input_id|sql}`。"""
    if not isinstance(raw, Mapping):
        raise bad_param("source", "必须是对象")
    datasource = await load_datasource(db, workspace_id, raw.get("datasource_id"), user=user)
    ds_id = str(datasource["id"])
    if kind == "upload":
        extra = set(raw) - {"datasource_id", "input_id"}
        if extra:
            raise bad_param(sorted(extra)[0], "文件型来源只接受 datasource_id / input_id")
        input_row = await load_file_input(db, ds_id, raw.get("input_id"), user=user)
        return {"datasource_id": ds_id, "input_id": str(input_row["id"])}
    if kind == "query":
        extra = set(raw) - {"datasource_id", "sql"}
        if extra:
            raise bad_param(sorted(extra)[0], "查询型来源只接受 datasource_id / sql")
        return {"datasource_id": ds_id, "sql": _read_only_sql(raw.get("sql"))}
    raise bad_param("source", "该类型的资源没有来源")


def source_columns(source: Mapping[str, Any] | None) -> tuple[str | None, str | None, str | None]:
    """规范来源 → `(source_ds_id, source_ref, source_sql)`。"""
    if not source:
        return None, None, None
    return (
        str(source.get("datasource_id") or "") or None,
        str(source.get("input_id") or "") or None,
        str(source.get("sql") or "") or None,
    )


def source_from_row(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """库行 → 规范来源（内部口径，供回执 `source_snapshot` 与刷新使用）。"""
    kind = str(row.get("source_kind") or "")
    ds_id = row.get("source_ds_id")
    if kind == "upload" and ds_id:
        return {"datasource_id": str(ds_id), "input_id": str(row.get("source_ref") or "")}
    if kind == "query" and ds_id:
        return {"datasource_id": str(ds_id), "sql": str(row.get("source_sql") or "")}
    return None


def source_view(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """对外脱敏来源：不含连接串/口令/存储引用，只有契约字段。"""
    kind = str(row.get("source_kind") or "")
    source = source_from_row(row)
    if source is None:
        return None
    return {"kind": kind, **source}


def schedule_view(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """对外刷新计划：库里的 JSONB 优先，缺失时按 `refresh_cron` 还原成最小计划。"""
    raw = row.get("refresh_schedule")
    if isinstance(raw, Mapping):
        return dict(raw)
    cron = str(row.get("refresh_cron") or "").strip()
    if not cron:
        return None
    return {**DEFAULT_SCHEDULE, "enabled": True, "cron": cron}


def schedule_enabled(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """启用的刷新计划；没启用或没有 cron 就返回 `None`（只能手动刷新，§289）。

    调度侧唯一判据：`refresh_schedule.enabled` 为真**且** cron 非空。停用但残留
    `refresh_cron`（历史数据）也不会被当成到点，避免「停了还在刷」。
    """
    plan = schedule_view(row)
    if plan is None or plan.get("enabled") is not True:
        return None
    if not str(plan.get("cron") or "").strip():
        return None
    return plan


def policy_of(schedule: Mapping[str, Any] | None, field: str) -> str:
    """计划里的补偿/并发策略；缺省或不在白名单时退回默认值（契约 §9.10）。

    只读不写：调用方拿它决定「哪些时点要处理」（`misfire_policy`）与「有活跃回执时怎么办」
    （`concurrency_policy`），两个策略互不影响。
    """
    allowed = MISFIRE_POLICIES if field == "misfire_policy" else CONCURRENCY_POLICIES
    default = str(DEFAULT_SCHEDULE.get(field) or allowed[0])
    if not isinstance(schedule, Mapping):
        return default
    value = str(schedule.get(field) or "").strip()
    return value if value in allowed else default


def timezone_of(schedule: Mapping[str, Any] | None) -> Any:
    """计划里的时区对象；坏值或未配置时退回默认 Asia/Shanghai（契约 §9.10 首发固定）。"""
    name = str(DEFAULT_SCHEDULE["timezone"])
    if isinstance(schedule, Mapping):
        name = str(schedule.get("timezone") or name).strip() or name
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return ZoneInfo(str(DEFAULT_SCHEDULE["timezone"]))


def source_digest(
    kind: str, source: Mapping[str, Any] | None, schedule: Mapping[str, Any] | None
) -> str:
    """来源合同指纹：源 + 计划一起算（契约把计划也纳入 source_revision 口径）。"""
    payload = jsonx.canonical_bytes(
        {"source_kind": kind, "source": dict(source or {}), "schedule": dict(schedule or {})}
    )
    return hashlib.sha256(payload).hexdigest()


def _canonical(value: Mapping[str, Any] | None) -> bytes:
    if not value:
        return b"null"
    return jsonx.canonical_bytes(dict(value))


def same_contract(
    kind: str,
    row: Mapping[str, Any],
    source: Mapping[str, Any] | None,
    schedule: Mapping[str, Any] | None,
) -> bool:
    """新提交的源/计划是否与库内**实际**一致（一致则 source_revision 不递增）。

    `source`/`schedule` 传 `None` 表示「这次没有提交这一项」，此时按「不改变」处理。
    """
    if source is not None and _canonical(source_from_row(row)) != _canonical(source):
        return False
    if schedule is not None:
        current = row.get("refresh_schedule")
        if not isinstance(current, Mapping):
            current = None
        if _canonical(current) != _canonical(schedule):
            return False
    return True
