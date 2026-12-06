"""系统设置（`dfc_setting`）：25 个在线业务键 + 2 个元数据键。

契约 §9.8 要求 `GET /settings` 返回**扁平**的键集合，且类型要正确
（`block_rows` 是整数、`require_manual_confirm` 是布尔、`log_level` 是枚举文本）；
库里 `value` 一律是文本，类型知识集中在这个模块里，别处不许自己 `int()` 一把。

在线键闭集是 25 项（契约 §9.8 `:1346`、部署与运维 `:103` 的 EXACT25）：
原有 17 项 + `node_sample_interval_sec` / `node_sample_stale_sec` /
`bus_sample_interval_sec` / `log_level` / `gc_interval_sec` / `gc_batch_rows` /
`gc_batch_pause_ms` / `resource_min_versions` 这 8 项运行参数。
目录元数据（`updated_at`/`updated_by`/`revision`/`etag`/`effective_at`）与请求级
确认标记 `confirm_retention_shorten` **不**计业务键。

`PUT /settings` 只接受可写业务键的任意子集，并执行交叉校验：
两个心跳周期必须为正数且 `heartbeat_task < heartbeat_node`（否则任务失联
会晚于整机失联被发现，监控就失去意义）。

保留期键（设计 §10.6.2）额外有两条硬规则：

1. 低于该类数据的**合规最小天数**直接 400 `setting.retention_below_min`
   （审计 90 天是合规底线，不是运维偏好）；
2. **缩短**保留期（新值 < 当前值）意味着下一轮清理会立刻删掉一批历史数据，
   首次提交必须带 `confirm_retention_shorten: true`，否则 409
   `setting.retention_shorten_confirm` 并附上影响面估算。

`confirm_retention_shorten` 是请求级确认标记，不是设置项，不进 `dfc_setting`。
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any, Callable

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm as perm_service
from dfc.services.auth.bootstrap import SETTING_DEFAULTS


def _require_super(user: dict[str, Any] | None) -> None:
    """契约 :1450：`settings.write` 是锁定动作，只有内置超级管理员能改设置。

    权限门（`dfc/web/handlers/base.py`）已按「平台模块 + 非空动作」拦过一层，这里
    再断一次：服务层是唯一拿到事务的地方，控制器声明被改窄时不能把「仅 super」这层
    语义一起丢掉（与 `operator.require_super` 同一思路）。
    """
    if str((user or {}).get("role") or "") != "super":
        raise ApiError(
            "auth.forbidden",
            "系统设置的写操作仅超级管理员可用",
            data={"module_id": "settings", "action": "write"},
        )

#: 键的顺序（前端表格列序即此顺序）
INT_KEYS = (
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
    # 8 项新增在线运行参数里的 7 个整数键（第 8 项 log_level 是枚举文本）
    "node_sample_interval_sec",
    "node_sample_stale_sec",
    "bus_sample_interval_sec",
    "gc_interval_sec",
    "gc_batch_rows",
    "gc_batch_pause_ms",
    "resource_min_versions",
)
BOOL_KEYS = ("require_manual_confirm",)
#: 枚举文本键（不是整数、不是布尔；留库为原样的文本，写库/读取都要校验）
ENUM_KEYS = ("log_level",)
#: 枚举键的合法取值（契约 §9.8 `:1379`）
ENUM_CHOICES: dict[str, tuple[str, ...]] = {
    "log_level": ("DEBUG", "INFO", "WARNING", "ERROR"),
}
BUSINESS_KEYS = INT_KEYS + BOOL_KEYS + ENUM_KEYS
META_KEYS = ("updated_at", "updated_by")
#: 只读的并发控制元数据（契约 §9.16 `:1639` 要求 GET 响应体带 revision/etag/effective_at）。
#: 客户端回传整份 GET 结果时必须被明确拒绝，不能当成未知键、也不能当成业务键写进库。
CONCURRENCY_KEYS = ("revision", "etag", "effective_at")
#: 权限版本号：`dfc_setting` 里的一行内部计数器，**不是业务键**（契约 §9.16 `:1376`
#: 把它列为目录只读元数据）。D-146：随 `GET /settings/catalog` 下发，客户端整份回传
#: 时必须被明确拒绝，与 revision/etag 同等待遇，也不能让 25 个业务键变成 26 个。
PERMISSION_REVISION_META_KEY = "permission_revision"
READONLY_KEYS = META_KEYS + CONCURRENCY_KEYS + (PERMISSION_REVISION_META_KEY,)
#: ETag 实体名：`"setting-<revision>"`，与 `scope.etag` / `schedule_etag` 同形
ETAG_ENTITY = "setting"

#: 保留期键 → 被清理的表 ↔ 时间列（设计 §10.6.1；清理任务与二次确认共用同一张表）
RETENTION_TARGETS: dict[str, tuple[str, str]] = {
    "retention_exec_chunk_days": ("dfc_exec_chunk", "created_at"),
    "retention_exec_log_days": ("dfc_exec_log", "ts"),
    "retention_execution_days": ("dfc_execution", "finalized_at"),
    "retention_alert_days": ("dfc_alert", "ts"),
    "retention_audit_days": ("dfc_audit", "ts"),
    "retention_login_attempt_days": ("dfc_login_attempt", "ts"),
}
RETENTION_KEYS = tuple(RETENTION_TARGETS)
#: 每类数据的**合规最小天数**（设计 §10.6.1 的「最小」列）；低于它直接 400
RETENTION_MIN_DAYS: dict[str, int] = {
    "retention_exec_chunk_days": 1,
    "retention_exec_log_days": 1,
    "retention_execution_days": 7,
    "retention_alert_days": 7,
    "retention_audit_days": 90,
    "retention_login_attempt_days": 1,
}
#: 缩短保留期的二次确认标记（请求级，不是设置项）
CONFIRM_SHORTEN_KEY = "confirm_retention_shorten"
#: 资源最小保留版本数：下调它同样会「立刻删掉历史数据」（旧版本行），
#: 因此与六个保留天数键同属「下调必须先预览再确认」的集合（契约 §9.8 `:1395`）。
VERSION_KEY = "resource_min_versions"
#: 需要「下调前先确认」的全部键：六个保留天数键 + 版本下限
SHORTEN_KEYS = RETENTION_KEYS + (VERSION_KEY,)
#: 版本下限影响项里最多列出的受影响资源名（其余只给数量）
IMPACT_SAMPLE_RESOURCES = 10
#: 影响面估算的封顶行数（设计 §10.6.3：≥ 上限时对外写 `>=100000`）
ESTIMATE_ROW_CAP = 100_000

# --------------------------------------------------------------------------- #
# `log_level` 的进程内生效回调（契约 §9.16 `:1396`）
# --------------------------------------------------------------------------- #
#: 设置落库后调整本进程根日志级别的回调。API 进程在 `main()` 里注册，其他进程
#: （scheduler / worker）在自己观察到新修订时注册——本模块不主动跨进程通知。
_LOG_LEVEL_SINK: Callable[[str], None] | None = None


def set_log_level_sink(sink: Callable[[str], None] | None) -> None:
    """注册「日志级别已变更」回调；传 None 注销。"""
    global _LOG_LEVEL_SINK
    _LOG_LEVEL_SINK = sink


def _apply_log_level(level: str) -> None:
    """按设置值调整本进程日志级别；未注册回调时静默跳过（CLI 进程就是这种情形）。"""
    sink = _LOG_LEVEL_SINK
    if sink is None:
        return
    try:
        sink(level)
    except Exception:  # noqa: BLE001 - 调级别失败不该让设置保存回滚
        logging.getLogger(__name__).exception("按设置调整日志级别失败：%s", level)

#: 业务 payload 上限 8 MiB（契约 §9.8 `setting.block_too_large`）
MAX_ROW_PAYLOAD_BYTES = 8 * 1024 * 1024
#: `block_bytes_mb` 不能超过 payload 上限
MAX_BLOCK_BYTES_MB = MAX_ROW_PAYLOAD_BYTES // (1024 * 1024)

#: 每键的整数区间（左闭右闭）
INT_RANGES: dict[str, tuple[int, int]] = {
    "block_rows": (1, 10_000_000),
    "block_bytes_mb": (1, MAX_BLOCK_BYTES_MB),
    "block_max_latency_ms": (100, 60_000),
    "retention_age_min": (1, 60),
    "retention_bytes_gb": (1, 1_000_000),
    "heartbeat_node": (1, 3600),
    "heartbeat_task": (1, 3600),
    "missing_times": (1, 100),
    "max_chain": (1, 10_000),
    "grayscale_blocks": (1, 10_000),
    # 保留期：下限见 RETENTION_MIN_DAYS（低于下限走 setting.retention_below_min），
    # 上限给一个宽松的 10 年封顶，避免手滑多写一个 0 把历史数据按「永久保留」对待
    "retention_exec_chunk_days": (1, 3650),
    "retention_exec_log_days": (1, 3650),
    "retention_execution_days": (7, 3650),
    "retention_alert_days": (7, 3650),
    "retention_audit_days": (90, 3650),
    "retention_login_attempt_days": (1, 3650),
    # 8 项新增在线运行参数（契约 §9.8 `:1379`）
    "node_sample_interval_sec": (10, 3600),
    "node_sample_stale_sec": (30, 10_800),
    "bus_sample_interval_sec": (1, 60),
    "gc_interval_sec": (60, 86_400),
    "gc_batch_rows": (1, 5_000),
    "gc_batch_pause_ms": (0, 10_000),
    "resource_min_versions": (1, 10_000),
}

#: 键的中文名（错误提示用）
KEY_LABELS = {
    "block_rows": "块行数上限",
    "block_bytes_mb": "块字节上限(MB)",
    "block_max_latency_ms": "块最大时延(ms)",
    "retention_age_min": "按时间保留(分钟)",
    "retention_bytes_gb": "按空间保留(GB)",
    "heartbeat_node": "节点心跳周期(秒)",
    "heartbeat_task": "任务心跳周期(秒)",
    "missing_times": "缺失判定次数",
    "max_chain": "血缘链长度上限",
    "grayscale_blocks": "灰度块数",
    "require_manual_confirm": "发布需人工确认",
    "retention_exec_chunk_days": "执行块保留(天)",
    "retention_exec_log_days": "执行日志保留(天)",
    "retention_execution_days": "执行记录保留(天)",
    "retention_alert_days": "告警保留(天)",
    "retention_audit_days": "审计日志保留(天)",
    "retention_login_attempt_days": "登录尝试保留(天)",
    "node_sample_interval_sec": "节点采样周期(秒)",
    "node_sample_stale_sec": "节点采样失效阈值(秒)",
    "bus_sample_interval_sec": "总线采样周期(秒)",
    "log_level": "日志级别",
    "gc_interval_sec": "垃圾回收周期(秒)",
    "gc_batch_rows": "垃圾回收批行数",
    "gc_batch_pause_ms": "垃圾回收批间暂停(毫秒)",
    "resource_min_versions": "旧版保留份数",
}

#: 键的类型标签（catalog 的 `type` 字段：int / bool / enum）
KEY_TYPES: dict[str, str] = {
    **{key: "int" for key in INT_KEYS},
    **{key: "bool" for key in BOOL_KEYS},
    **{key: "enum" for key in ENUM_KEYS},
}

#: 每个业务键的出厂默认值（文本形式，与 `dfc_setting.value` 同构）。
#:
#: 归口说明：`bootstrap.SETTING_DEFAULTS` 只有原有 17 键（该文件属身份模块写域，
#: 本次不改）。这里在设置模块内补齐完整 25 键登记表：缺行时读默认、不猜不覆盖；
#: 首次 PUT 会把新键 UPSERT 落库。`GET /settings` 因此始终是完整 25 键平面对象。
FULL_DEFAULTS: dict[str, str] = {
    **SETTING_DEFAULTS,
    "node_sample_interval_sec": "60",
    "node_sample_stale_sec": "180",
    "bus_sample_interval_sec": "10",
    "log_level": "INFO",
    "gc_interval_sec": "3600",
    "gc_batch_rows": "5000",
    "gc_batch_pause_ms": "50",
    "resource_min_versions": "10",
}


def _bool_from_text(text: str) -> bool:
    return str(text).strip().lower() in ("1", "true", "yes", "on")


def _int_from_text(key: str, text: str) -> int:
    try:
        return int(str(text), 10)
    except (TypeError, ValueError):
        raise RuntimeError(f"设置项 {key} 的值 {text!r} 不是整数（库内数据损坏）") from None


def _as_int(key: str, value: Any) -> int:
    """把请求里的值转成整数；布尔、小数、字符串一律拒绝（契约 §9.8）。"""
    label = KEY_LABELS.get(key, key)
    if isinstance(value, bool):
        raise bad_param(key, f"{label}必须是整数")
    if isinstance(value, int):
        number = value
    elif isinstance(value, float):
        if value != int(value):
            raise bad_param(key, f"{label}必须是整数")
        number = int(value)
    else:
        raise bad_param(key, f"{label}必须是整数")
    low, high = INT_RANGES[key]
    if not low <= number <= high:
        if key == "block_bytes_mb" and number > high:
            # 超过 8 MiB 属于「消息预算装不下」，不是单纯的参数范围问题
            raise ApiError(
                "setting.block_too_large",
                f"块字节上限 {number}MB 超过冻结的消息预算上限 {high}MB",
            )
        floor = RETENTION_MIN_DAYS.get(key)
        if floor is not None and number < floor:
            # 保留期的下限是合规底线（设计 §10.6.3-①），必须是对外的专用错误码，
            # 不能混在通用范围错误里（前端要据此区分「填错了」和「不允许」）
            raise ApiError(
                "setting.retention_below_min",
                f"{label}不能少于 {floor} 天（当前填 {number} 天）",
            )
        raise bad_param(key, f"{label}必须在 {low}..{high} 之间")
    return number


def _as_bool(key: str, value: Any) -> bool:
    label = KEY_LABELS.get(key, key)
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, str)):
        text = str(value).strip().lower()
        if text in ("1", "true", "yes", "on"):
            return True
        if text in ("0", "false", "no", "off"):
            return False
    raise bad_param(key, f"{label}必须是布尔值")


def _row_value(key: str, text: str) -> Any:
    if key in BOOL_KEYS:
        return _bool_from_text(text)
    if key in ENUM_KEYS:
        return _enum_from_text(key, text)
    return _int_from_text(key, text)


def _enum_from_text(key: str, text: str) -> str:
    """枚举键的库内文本 → 规范值；库里是别的值说明数据损坏，不静默纠正。"""
    value = str(text).strip()
    choices = ENUM_CHOICES[key]
    if value not in choices:
        raise RuntimeError(
            f"设置项 {key} 的值 {text!r} 不在允许取值 {choices} 内（库内数据损坏）"
        )
    return value


def _as_enum(key: str, value: Any) -> str:
    """把请求里的值收敛成枚举文本；大小写不敏感，非字符串/未知取值一律 400。"""
    label = KEY_LABELS.get(key, key)
    choices = ENUM_CHOICES[key]
    if isinstance(value, bool) or not isinstance(value, str):
        raise bad_param(key, f"{label}必须是 {'/'.join(choices)} 之一")
    text = value.strip().upper()
    if text not in choices:
        raise bad_param(key, f"{label}必须是 {'/'.join(choices)} 之一")
    return text


async def _load_raw(db) -> dict[str, dict[str, Any]]:
    rows = await db.fetch_all(
        "SELECT key, value, updated_at, updated_by FROM dfc_setting WHERE key = ANY(%s)",
        (list(BUSINESS_KEYS),),
    )
    return {row["key"]: row for row in rows}


def _ts_text(value: Any) -> str:
    """把 dfc_setting.updated_at 折成契约时间串。

    D-092 之后该列是 TIMESTAMPTZ，驱动交回 `datetime`；旧库（未迁移）仍是 TEXT。
    两种都收，`None` 给空串 —— 不能直接 `timeutil.fmt(value)`，它把 `None` 当
    「现在」，会把「没有记录」伪造成一个时刻。
    """
    if value is None or isinstance(value, str):
        return value or ""
    return timeutil.fmt(value)


async def _last_meta(db) -> tuple[str, str]:
    row = await db.fetch_one(
        "SELECT updated_at, updated_by FROM dfc_setting WHERE key = ANY(%s)"
        " ORDER BY updated_at DESC, key LIMIT 1",
        (list(BUSINESS_KEYS),),
    )
    if row is None:
        return "", ""
    return _ts_text(row.get("updated_at")), row.get("updated_by") or ""


#: 契约 §9.16：PG 保留键缺失或值非法时，读设置与清理都不能「猜默认值」。
CONFIG_NOT_READY = "setting.config_not_ready"


def _retention_problem(key: str, row: dict[str, Any] | None) -> str:
    """返回该保留键「不可信」的原因；空串表示可用。

    缺失行**不**当成「用默认值即可」：`SETTING_DEFAULTS` 只服务于受控迁移时
    的一次性补齐，运行期缺键意味着配置被删或迁移没跑完，此时按默认天数删历史
    数据是不可接受的推断（契约 §9.16「GET 不得伪造 0/null 或静默写回默认值」）。
    """
    if row is None:
        return "缺失"
    text = str(row.get("value") or "").strip()
    try:
        number = int(text, 10)
    except (TypeError, ValueError):
        return f"值 {text!r} 不是整数"
    low, high = INT_RANGES[key]
    floor = max(low, RETENTION_MIN_DAYS.get(key, low))
    if number < floor:
        return f"值 {number} 低于合规最小值 {floor} 天"
    if number > high:
        return f"值 {number} 超出上限 {high} 天"
    return ""


def _retention_problems(raw: dict[str, dict[str, Any]]) -> dict[str, str]:
    problems = {
        key: _retention_problem(key, raw.get(key)) for key in RETENTION_KEYS
    }
    return {key: reason for key, reason in problems.items() if reason}


async def get_all(db, *, strict_retention: bool = True) -> dict[str, Any]:
    """扁平设置：25 个业务键按真实类型 + `updated_at` / `updated_by`。

    `strict_retention=True`（对外读取的默认口径）时，六个保留期键缺失或值非法
    直接 409 `setting.config_not_ready`，不返回伪造值；`strict_retention=False`
    只给修正路径（`PUT /settings` 的交叉校验）用，用默认值占位让 S 能把配置改回来。
    """
    raw = await _load_raw(db)
    problems = _retention_problems(raw)
    if strict_retention and problems:
        raise ApiError(
            CONFIG_NOT_READY,
            "保留配置尚未就绪："
            + "；".join(f"{KEY_LABELS.get(k, k)} {v}" for k, v in problems.items())
            + "。请用受控迁移补齐或由 S 显式修正，期间相关清理暂停",
            data={"keys": sorted(problems), "problems": problems},
        )
    data: dict[str, Any] = {}
    for key in BUSINESS_KEYS:
        row = raw.get(key)
        text = row["value"] if row is not None else FULL_DEFAULTS[key]
        if key in problems:
            # 只在 strict_retention=False 的修正路径上走到这里
            text = FULL_DEFAULTS[key]
        data[key] = _row_value(key, text)
    data["updated_at"], data["updated_by"] = await _last_meta(db)
    return data


def etag_of(current_revision: Any) -> str:
    """强 ETag 文本 `"setting-<revision>"`（与 `scope.etag` 同形）。"""
    return f'"{ETAG_ENTITY}-{int(current_revision or 0)}"'


async def snapshot(db, *, strict_retention: bool = True) -> dict[str, Any]:
    """对外读取口径：25 个业务键 + `updated_at`/`updated_by` + `revision`/`etag`/`effective_at`。

    契约 §9.16（`docs/design/接口契约.md:1639`）要求 `GET /settings` 返回
    revision/etag/effective_at，且 §9.8（`:1312`）已不再把响应写成固定 19 键。
    这三个键必须随设置一起下发：前端拿不到版本号就带不出 `If-Match`，只能把整页
    做成只读——这正是「设置页永远提示缺少 If-Match」的根因。

    `effective_at` 是该版本配置的生效时间（= 最后一次写入时间）。配置变更自
    effective_at 之后影响清理/新封块/新心跳判定，不追溯伪造旧状态（契约 §9.16 `:1644`）。
    """
    data = await get_all(db, strict_retention=strict_retention)
    current_revision = await revision(db)
    data["revision"] = current_revision
    data["etag"] = etag_of(current_revision)
    # 没有任何行时 updated_at 是空串：有效时间「未知」，不编造当前时刻
    data["effective_at"] = data.get("updated_at") or None
    return data


async def retention_days(db) -> tuple[dict[str, int], dict[str, str]]:
    """读六个保留期键 → `(可用值, 不可用原因)`；清理由此逐类降级。

    返回「可用/不可用」而不是抛异常，是因为一条配置坏了不应让其余五类的清理
    一起停摆（契约 §9.16「立即禁该类别清理并告警」）。
    """
    rows = await db.fetch_all(
        "SELECT key, value FROM dfc_setting WHERE key = ANY(%s)",
        (list(RETENTION_KEYS),),
    )
    raw = {row["key"]: row for row in rows}
    days: dict[str, int] = {}
    problems: dict[str, str] = {}
    for key in RETENTION_KEYS:
        problem = _retention_problem(key, raw.get(key))
        if problem:
            problems[key] = problem
        else:
            days[key] = int(str(raw[key]["value"]), 10)
    return days, problems


async def _read_row(db, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
    """读一行；`Database` 与事务连接都能用。

    `apply_transfer` 这类由 `idempotency.run` 包起来的服务拿到的是 psycopg 事务连接
    （只有 `execute` + 游标），没有 `Database` 的 `fetch_one` 快捷方法。这里与
    `dfc/services/workspace/scope.py` 的 `row()` 同形适配，业务函数不必关心是哪一个。
    """
    if hasattr(db, "fetch_one"):
        return await db.fetch_one(sql, params)
    cursor = await db.execute(sql, params)
    return await cursor.fetchone()


async def get_int(db, key: str) -> int:
    row = await _read_row(db, "SELECT value FROM dfc_setting WHERE key = %s", (key,))
    if key in RETENTION_TARGETS:
        problem = _retention_problem(key, row)
        if problem:
            raise ApiError(
                CONFIG_NOT_READY,
                f"{KEY_LABELS.get(key, key)}未就绪：{problem}",
                data={"key": key, "problem": problem},
            )
    text = row["value"] if row is not None else FULL_DEFAULTS[key]
    return _int_from_text(key, text)


async def get_bool(db, key: str) -> bool:
    row = await db.fetch_one("SELECT value FROM dfc_setting WHERE key = %s", (key,))
    text = row["value"] if row is not None else FULL_DEFAULTS[key]
    return _bool_from_text(text)


async def get_enum(db, key: str) -> str:
    """读枚举文本键（`log_level`）；缺行时用登记表默认值。"""
    row = await db.fetch_one("SELECT value FROM dfc_setting WHERE key = %s", (key,))
    text = row["value"] if row is not None else FULL_DEFAULTS[key]
    return _enum_from_text(key, text)


async def _estimate_delete_rows(db, table: str, ts_column: str, cutoff: str) -> int:
    """估算「按 cutoff 清理会删掉多少行」，最多数到 `ESTIMATE_ROW_CAP`。

    `table` / `ts_column` 只来自本模块的 `RETENTION_TARGETS` 常量，不含用户输入。
    时间列多数在 DDL 里是 TEXT（`YYYY-MM-DD HH:MM:SS`），这里显式 `::timestamp`
    比较，避免依赖字符串比较的格式假设。
    """
    sql = (
        f"SELECT count(*) FROM (SELECT 1 FROM {table}"
        f" WHERE {ts_column}::timestamp < %s::timestamp LIMIT {ESTIMATE_ROW_CAP}) x"
    )
    return int(await db.fetch_value(sql, (cutoff,)) or 0)


async def _shorten_impact(db, shortened: dict[str, tuple[int, int]]) -> tuple[str, dict[str, Any]]:
    """在多个保留期同时缩短时，挑「删除行数最多」的那个作为对外影响面说明。"""
    now = timeutil.now()
    worst_key = next(iter(shortened))
    worst: dict[str, Any] | None = None
    worst_rows = -1
    for key, (old, new) in shortened.items():
        table, ts_column = RETENTION_TARGETS[key]
        # 截止点 = now - 新的保留天数：保留期一旦生效，早于它的行都会被删
        cutoff = timeutil.fmt(now - timedelta(days=new))
        rows = await _estimate_delete_rows(db, table, ts_column, cutoff)
        if rows > worst_rows:
            worst_rows = rows
            worst_key = key
            worst = {
                "table": table,
                "from": old,
                "to": new,
                "will_delete_rows": (
                    f">={ESTIMATE_ROW_CAP}" if rows >= ESTIMATE_ROW_CAP else str(rows)
                ),
                "oldest_kept": cutoff,
            }
    assert worst is not None  # 调用方保证 shortened 非空
    return worst_key, worst


#: 估算「下调版本下限会裁掉多少旧版本」：按资源分组，保留最新 `to` 个版本、
#: 当前版本指针与被 pin 的版本一律不动（与 `dfc/services/resource/dictionary.py`
#: 的实际裁剪口径一致，这里只估不删）。
_VERSION_PRUNE_SQL = """
WITH ranked AS (
    SELECT v.resource_id, v.id, r.name AS resource_name, r.current_version_id,
           row_number() OVER (
               PARTITION BY v.resource_id ORDER BY v.version_no DESC, v.id DESC
           ) AS rn
      FROM dfc_resource_version v
      JOIN dfc_resource r ON r.id = v.resource_id
), spare AS (
    SELECT resource_id, resource_name
      FROM ranked
     WHERE rn > %s
       AND (current_version_id IS NULL OR id <> current_version_id)
       AND NOT EXISTS (
           SELECT 1 FROM dfc_resource_version_pin p
            WHERE p.resource_id = ranked.resource_id AND p.version_id = ranked.id
       )
)
SELECT resource_name, count(*) AS versions
  FROM spare
 GROUP BY resource_name
 ORDER BY versions DESC, resource_name
 LIMIT %s
"""
#: 版本影响估算最多分组的资源数（超过则对外写 `>=` 形式）
VERSION_GROUP_CAP = 1_000


async def _version_prune_impact(db, old: int, new: int) -> dict[str, Any]:
    """估算「版本下限从 old 降到 new 会立刻删掉多少旧版本、涉及哪些资源」。

    契约 §9.8（`接口契约.md:1395`）要求版本项的影响摘要给出 from/to、
    `will_delete_rows` 与 `min_versions`，并明确**不伪造 `oldest_kept` 日期**
    （版本没有「保留到哪一天」的概念，只有版本序号）。
    """
    rows = await db.fetch_all(_VERSION_PRUNE_SQL, (int(new), VERSION_GROUP_CAP))
    total = sum(int(row["versions"] or 0) for row in rows)
    resources = len(rows)
    will_delete = f">={total}" if resources >= VERSION_GROUP_CAP else str(total)
    return {
        "key": VERSION_KEY,
        "table": "dfc_resource_version",
        "from": int(old),
        "to": int(new),
        "will_delete_rows": will_delete,
        "min_versions": int(new),
        "affected_resources": resources,
        "sample_resources": [row["resource_name"] for row in rows[:IMPACT_SAMPLE_RESOURCES]],
    }


def _store_text(value: Any) -> str:
    """把解析后的设置值还原成 `dfc_setting.value` 的存储文本（bool 存 true/false）。"""
    if value is True:
        return "true"
    if value is False:
        return "false"
    return str(value)


def _shorten_message(key: str, impact: dict[str, Any]) -> str:
    """保留期缩短的拒绝文案：说清为什么被拒、怎么办，不出现字段名与错误码。"""
    return (
        f"{KEY_LABELS[key]}从 {impact['from']} 天缩短到 {impact['to']} 天，"
        f"下一轮清理会删除约 {impact['will_delete_rows']} 行更早的历史数据，"
        "删除后无法恢复。确认无误的话，请再次提交并确认这次影响。"
    )


def _version_shorten_message(impact: dict[str, Any]) -> str:
    """版本下限下调的拒绝文案（与保留期同一口径：不写字段名、不写错误码）。"""
    return (
        f"旧版保留份数从 {impact['from']} 个降到 {impact['to']} 个，"
        f"下一次清理会立即删除约 {impact['will_delete_rows']} 个旧版本，"
        f"涉及 {impact['affected_resources']} 个资源。"
        "当前版本以及被构建、发布、执行或备份引用的版本会保留，"
        "但被删掉的旧版本无法恢复。确认无误的话，请再次提交并确认这次影响。"
    )


async def _permission_revision(conn) -> int | None:
    """读权限版本号（`dfc_setting.permission_revision`，非业务键），缺失返回 None。

    只读一行、不 import 权限模块：设置审计只需要把这个数字记进摘要，
    不需要（也不应该）在这里触发一次权限重算。
    """
    row = await _read_row(
        conn, "SELECT value FROM dfc_setting WHERE key = %s", ("permission_revision",)
    )
    if row is None:
        return None
    try:
        return int(str(row["value"]), 10)
    except (TypeError, ValueError):
        return None


def _compose_summary(changed: dict[str, Any], notes: list[str]) -> str | None:
    """把「改了哪些键、从什么变成什么」压成一条脱敏摘要，并把附加说明留在末尾。

    `masked_summary()` 会整条截断到 240 字符；「已确认删除影响 / 权限版本」这类
    说明必须活着，所以先给说明留位置再截断变更部分。
    """
    head = audit_service.masked_summary(changed) or ""
    if not notes:
        return head or None
    tail = "（" + "；".join(notes) + "）"
    room = audit_service.SUMMARY_MAX - len(tail)
    if room <= 1:
        return tail[: audit_service.SUMMARY_MAX]
    if len(head) > room:
        return head[: room - 1] + "…" + tail
    return head + tail


async def _locked_revision(conn) -> int:
    """在调用方的事务内锁住全部业务键行，返回当前 revision（CAS 的读端）。

    必须 `FOR UPDATE`：否则「读 revision → 校验 → 写」之间别的写者能插进来，
    两边都会认为自己的 expected_revision 是对的。这里锁的是 `BUSINESS_KEYS`
    对应的行，与 `revision(db)` 取同一集合，保证两个口径算出的版本号一致。
    """
    cursor = await conn.execute(
        "SELECT revision FROM dfc_setting WHERE key = ANY(%s) FOR UPDATE",
        (list(BUSINESS_KEYS),),
    )
    rows = await cursor.fetchall()
    return max((int(row["revision"] or 0) for row in rows), default=0)


async def update(
    db,
    *,
    user: dict[str, Any],
    values: Any,
    ip: str | None,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """更新可写业务键的任意子集，交叉校验后返回全量设置（含新 revision/etag）。

    `expected_revision`（来自 `If-Match: "setting-<revision>"`）在同一事务里用
    `SELECT ... FOR UPDATE` 锁住全部业务键行再比对：两个 S 同时改不同键时，
    没有这一步两者都能通过 revision 比对，后提交者会静默覆盖前者（契约 §9.16
    `:1641`「同事务 CAS 写所有配置」、DB 冲突 409 `setting.version_conflict`）。
    """
    _require_super(user)
    if not isinstance(values, dict):
        raise bad_param("body", "请求体必须是 JSON 对象")
    # 确认标记是请求级参数，不是设置项：先摘掉再按业务键校验
    payload = dict(values)
    confirm = _as_bool(CONFIRM_SHORTEN_KEY, payload.pop(CONFIRM_SHORTEN_KEY, False))
    incoming: dict[str, Any] = {}
    for key, value in payload.items():
        if key in READONLY_KEYS:
            raise bad_param(key, f"{KEY_LABELS.get(key, key)}由服务端填写，不可写")
        if key not in BUSINESS_KEYS:
            raise bad_param(key, "未知设置项")
        incoming[key] = value
    if not incoming:
        raise bad_param("body", "至少要提交一个设置项")

    parsed: dict[str, Any] = {}
    for key, value in incoming.items():
        if key in INT_KEYS:
            parsed[key] = _as_int(key, value)
        elif key in BOOL_KEYS:
            parsed[key] = _as_bool(key, value)
        else:
            parsed[key] = _as_enum(key, value)

    # 交叉校验必须基于「提交后的有效值」，不能只看本次提交的键。
    # 这里必须放宽保留期严格校验：配置坏了正是 S 要修的场景，若此处也 409
    # 就永远改不回来（对外读取仍是严格的）。
    current = await get_all(db, strict_retention=False)
    effective = {**current, **parsed}
    if not effective["heartbeat_task"] < effective["heartbeat_node"]:
        raise bad_param(
            "heartbeat_task",
            f"任务心跳({effective['heartbeat_task']}s)须小于节点心跳"
            f"({effective['heartbeat_node']}s)",
        )
    # 节点采样失效阈值必须覆盖至少 3 个采样周期：否则一次采样抖动就会把整机
    # 判成失联，采样周期调大时尤其容易踩到（契约 §9.8 `:1379`）。
    min_stale = 3 * int(effective["node_sample_interval_sec"])
    if int(effective["node_sample_stale_sec"]) < min_stale:
        raise bad_param(
            "node_sample_stale_sec",
            f"失效阈值({effective['node_sample_stale_sec']}s)须不小于"
            f" 3 倍采样周期({min_stale}s)",
        )

    # 缩短保留期 / 下调版本下限 = 下一轮清理立刻删掉一批历史数据：首次提交必须二次确认。
    # 契约 §9.8（`接口契约.md:1395`）要求版本下限与六个保留天数同口径：下调要预览 + 确认，
    # 上调直接生效；确认标记仍是同一个请求级 `confirm_retention_shorten`，不新增设置项。
    shortened = {
        key: (int(current[key]), int(parsed[key]))
        for key in RETENTION_KEYS
        if key in parsed and int(parsed[key]) < int(current[key])
    }
    version_shorten: tuple[int, int] | None = (
        (int(current[VERSION_KEY]), int(parsed[VERSION_KEY]))
        if VERSION_KEY in parsed and int(parsed[VERSION_KEY]) < int(current[VERSION_KEY])
        else None
    )
    if (shortened or version_shorten is not None) and not confirm:
        worst_key = ""
        retention_impact: dict[str, Any] | None = None
        if shortened:
            worst_key, retention_impact = await _shorten_impact(db, shortened)
        version_impact = (
            await _version_prune_impact(db, version_shorten[0], version_shorten[1])
            if version_shorten is not None
            else None
        )
        messages: list[str] = []
        if version_impact is not None:
            messages.append(_version_shorten_message(version_impact))
        if retention_impact is not None:
            messages.append(_shorten_message(worst_key, retention_impact))
        # 只缩短保留天数时 data 形状保持原样（既有契约/回归测试依赖这五个键）；
        # 只下调版本下限时给版本项；两者同时改则分组返回，避免互相覆盖。
        if version_impact is None:
            data: Any = retention_impact
        elif retention_impact is None:
            data = version_impact
        else:
            data = {"retention": retention_impact, "version": version_impact}
        raise ApiError(
            "setting.retention_shorten_confirm", " ".join(messages), data=data
        )

    # D-092：updated_at 已是 TIMESTAMPTZ，只能写「瞬时」。给 fmt() 的 +08 墙钟串会被会话
    # 时区 UTC 解释成「早 8 小时」，读回再 fmt() 就是二次偏移。
    stamp = timeutil.utcnow()
    actor = user.get("name") or user.get("account") or ""
    async with db.transaction() as conn:
        # 锁一次既拿到改动前的版本号（做 CAS 比较），也作为审计的前置版本。
        locked = await _locked_revision(conn)
        if expected_revision is not None and int(expected_revision) != locked:
            raise ApiError(
                "setting.version_conflict",
                "期间有人改过，请复核后重试",
                data={"expected": int(expected_revision), "current": locked},
            )
        for key, value in parsed.items():
            await conn.execute(
                "INSERT INTO dfc_setting(key, value, revision, updated_at, updated_by)"
                " VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value,"
                " revision = EXCLUDED.revision,"
                " updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
                (key, _store_text(value), locked + 1, stamp, actor),
            )
        # 整份 CAS 的版本号属于「组」而不是单键（审查 SYS01）：只给改动键 +1 时，
        # 改的若不是当前最大行，组版本号（MAX）原地不动，旧 ETag 仍然有效，两次
        # 不同键的改动会共享同一个版本号。这里把全部业务键推到同一个新版本，
        # 使每次成功写入都严格推进组版本，`revision()`/ETag 与审计口径一致。
        await conn.execute(
            "UPDATE dfc_setting SET revision = %s WHERE key = ANY(%s)",
            (locked + 1, list(BUSINESS_KEYS)),
        )
        # 契约 §9.8（`:1312`）：`change_summary` 只允许白名单字段的脱敏 before/after 摘要。
        # 25 个设置键都不是秘密（无口令/token/DSN），值经 `masked_summary()` 的白名单与
        # `_leaks()` 兜底后才落库；设置项本身没有「秘密值」可泄露。
        changed = {
            key: f"{_store_text(current[key])}→{_store_text(parsed[key])}"
            for key in parsed
        }
        notes: list[str] = []
        if confirm and (shortened or version_shorten is not None):
            notes.append("已确认删除影响")
        permission_rev = await _permission_revision(conn)
        if permission_rev is not None:
            notes.append(f"权限版本 {permission_rev}")
        # 改动后的版本号与 `revision(db)` 同口径（全部业务键取最大），否则只改
        # 非最大键时，审计里记下的「改后版本号」会比真实版本号小，复核时对不上。
        after_row = await _read_row(
            conn,
            "SELECT max(revision) AS r FROM dfc_setting WHERE key = ANY(%s)",
            (list(BUSINESS_KEYS),),
        )
        after_revision = int(after_row["r"] or 0) if after_row else locked
        await audit_service.record_for(
            db,
            user,
            "修改设置",
            "修改设置项：" + "、".join(parsed),
            result=audit_service.RESULT_OK,
            ip=ip,
            conn=conn,
            target_kind="setting",
            target_id="setting",
            before_revision=locked,
            after_revision=after_revision,
            masked_summary=_compose_summary(changed, notes),
        )
    # 日志级别是跨进程的：本进程（API）立刻按新级别调整根日志器，其他进程要等到
    # 自己下一次观察到新版本号才生效（契约 §9.16 `:1396`，文档里也不宣称同时切换）。
    if "log_level" in parsed:
        _apply_log_level(str(parsed["log_level"]))
    # 写入已提交，响应必须返回写入结果而不是再抛 409：S 可能只修了部分坏键，
    # 剩下的会在下一次 GET 里以 `setting.config_not_ready` 明确列出。
    # 返回 snapshot 而非 get_all：契约 §9.16（:1641）要求 200 带**新的**
    # revision/etag，否则页面保存后仍握着旧版本号，第二次保存必然 409。
    return await snapshot(db, strict_retention=False)

# --------------------------------------------------------------------------- #
# 保留期影响面预览（契约 §9.16 `POST /settings/retention-preview`）
# --------------------------------------------------------------------------- #
PREVIEW_CHANGES_KEY = "changes"
PREVIEW_REVISION_KEY = "expected_revision"


async def retention_revision(db) -> int:
    """六个保留键的当前 revision（取最大值；全缺 → 0）。

    契约 §9.16 要 `current_revision`（预览响应用）；全量版本号见 `revision()`。
    """
    value = await db.fetch_value(
        "SELECT max(revision) FROM dfc_setting WHERE key = ANY(%s)",
        (list(RETENTION_KEYS),),
    )
    return int(value or 0)


def _preview_input(values: Any) -> tuple[dict[str, Any], int | None, bool]:
    """拆出 `{changes, expected_revision, confirm_retention_shorten}`。

    也接受「直接把六个保留键摊在顶层」的写法（与 `PUT /settings` 同形），
    前端不必为预览单写一套请求体。
    """
    if values is None:
        values = {}
    if not isinstance(values, dict):
        raise bad_param("body", "请求体必须是 JSON 对象")

    payload = dict(values)
    confirm = _as_bool(CONFIRM_SHORTEN_KEY, payload.pop(CONFIRM_SHORTEN_KEY, False))
    expected = payload.pop(PREVIEW_REVISION_KEY, None)
    if expected is not None:
        if isinstance(expected, bool) or not isinstance(expected, int):
            raise bad_param(PREVIEW_REVISION_KEY, "必须是整数（上一次响应的 revision）")
        if expected < 0:
            raise bad_param(PREVIEW_REVISION_KEY, "不能为负数")

    inner = payload.pop(PREVIEW_CHANGES_KEY, None)
    if inner is None:
        changes = payload
    else:
        if not isinstance(inner, dict):
            raise bad_param(PREVIEW_CHANGES_KEY, "必须是 JSON 对象")
        if payload:
            # 两种写法混用会让人分不清哪边生效，直接拒绝而不是猜
            raise bad_param(PREVIEW_CHANGES_KEY, "changes 与顶层保留键不要同时提交")
        changes = dict(inner)
    return changes, expected, confirm


async def retention_preview(db, *, user: dict[str, Any], values: Any) -> dict[str, Any]:
    """估算「把若干保留期改成新值会删掉多少行」，**只读不删**。

    与 `update` 共用同一套范围/最小值校验（`_as_int`），因此预览与真正提交不会
    对同一份输入给出不同结论：预览通过而提交 400 的落差不存在。
    """
    _require_super(user)
    changes, expected, confirm = _preview_input(values)
    if not changes:
        raise bad_param(PREVIEW_CHANGES_KEY, "至少要提交一个保留期键或旧版保留份数")

    parsed: dict[str, int] = {}
    for key, value in changes.items():
        # 契约 §9.16（`接口契约.md:1746`）：预览接受六个保留天数键与版本下限，
        # 两者共用同一端点、同一套范围校验，所以预览通过而提交 400 的落差不存在。
        if key not in RETENTION_TARGETS and key != VERSION_KEY:
            raise bad_param(key, "预览只接受保留期与旧版保留份数")
        parsed[key] = _as_int(key, value)

    # 版本号口径必须与 `PUT /settings` 的 CAS 一致（后者按 BUSINESS_KEYS 取 max）：
    # 前端拿 `GET /settings` 的 revision 来预览，用只含六个保留键的 max 会误判冲突。
    current_revision = await revision(db)
    if expected is not None and int(expected) != current_revision:
        raise ApiError(
            "setting.version_conflict",
            "期间有人改过，请复核后重试",
            data={"expected": int(expected), "current": current_revision},
        )

    current = await get_all(db)
    now = timeutil.now()
    impact: list[dict[str, Any]] = []
    shortened = False
    for key in RETENTION_KEYS:  # 固定按六键顺序输出，便于前端逐行对齐
        table, ts_column = RETENTION_TARGETS[key]
        current_days = int(current[key])
        # 未提交的键也给出当前保留期的影响面（from == to，属于无变化的对照行）
        new_days = int(parsed[key]) if key in parsed else current_days
        # 截止点 = now - 新保留天数：生效后早于它的行会被下一轮清理带走
        cutoff = timeutil.fmt(now - timedelta(days=new_days))
        rows = await _estimate_delete_rows(db, table, ts_column, cutoff)
        if key in parsed and new_days < current_days:
            shortened = True
        impact.append(
            {
                # 闭集严格按契约 §9.16（`接口契约.md:1690`）：
                # {key, table, from, to, will_delete_rows, oldest_kept, min_days}
                "key": key,
                "table": table,
                "from": current_days,
                "to": new_days,
                "will_delete_rows": (
                    f">={ESTIMATE_ROW_CAP}" if rows >= ESTIMATE_ROW_CAP else str(rows)
                ),
                "oldest_kept": cutoff,
                "min_days": RETENTION_MIN_DAYS[key],
            }
        )

    # 版本下限的影响项只在本次提交了该键时追加：六个保留键的闭集形状保持不变
    # （既有回归 `test_retention_preview_impact_has_exactly_seven_keys` 依赖它）。
    if VERSION_KEY in parsed:
        version_impact = await _version_prune_impact(
            db, int(current[VERSION_KEY]), int(parsed[VERSION_KEY])
        )
        impact.append(version_impact)
        if int(parsed[VERSION_KEY]) < int(current[VERSION_KEY]):
            shortened = True

    # 可读摘要：给客户看「会立刻删多少、影响哪些资源」。全部用中文标签，
    # 不出现字段名/错误码（`handler-conventions.md` §5）。
    summary: list[str] = []
    for item in impact:
        label = KEY_LABELS[item["key"]]
        if item["key"] == VERSION_KEY:
            if item["to"] == item["from"]:
                summary.append(f"{label}保持 {item['to']} 个版本，不会删除旧版本。")
            elif item["to"] < item["from"]:
                summary.append(
                    f"{label}从 {item['from']} 个版本降到 {item['to']} 个版本，"
                    f"下一次清理约删除 {item['will_delete_rows']} 个旧版本，"
                    f"涉及 {item['affected_resources']} 个资源；"
                    "当前版本与被引用的版本会保留。"
                )
            else:
                summary.append(
                    f"{label}从 {item['from']} 个版本升到 {item['to']} 个版本，"
                    "不会删除旧版本。"
                )
            continue
        if item["to"] == item["from"]:
            summary.append(f"{label}保持 {item['to']} 天，不会删除历史数据。")
        elif item["to"] < item["from"]:
            summary.append(
                f"{label}从 {item['from']} 天缩短到 {item['to']} 天，"
                f"下一轮清理约删除 {item['will_delete_rows']} 行更早的数据，"
                f"最早只保留到 {item['oldest_kept']}。"
            )
        else:
            summary.append(
                f"{label}从 {item['from']} 天延长到 {item['to']} 天，"
                "不会删除历史数据。"
            )

    return {
        "current_revision": current_revision,
        "changes": parsed,
        "impact": impact,
        "requires_confirm": bool(shortened and not confirm),
        "summary": summary,
    }


async def revision(db) -> int:
    """全量设置的最大 revision（`ETag` 用；无行 → 0）。

    契约 §9.16（`:1639`）要求 `GET /settings` 的响应体带 revision/etag；
    对外读取请走 `snapshot()`，本函数只算版本号本身。
    """
    value = await db.fetch_value(
        "SELECT max(revision) FROM dfc_setting WHERE key = ANY(%s)",
        (list(BUSINESS_KEYS),),
    )
    return int(value or 0)


# --------------------------------------------------------------------------- #
# 设置目录（契约 §9.16 `GET /settings/catalog`）
# --------------------------------------------------------------------------- #
#: 目录里每项的业务说明：`key -> (分类, 单位, 生效方式, 说明)`。
#: 目录是**只读元数据**，不是设置项，不进 `dfc_setting`、不计入 25 个在线键。
CATALOG_META: dict[str, tuple[str, str, str, str]] = {
    "block_rows": ("数据块", "行", "在线直接生效", "单个数据块的最大行数；超限时自动切块"),
    "block_bytes_mb": (
        "数据块",
        "MB",
        "在线直接生效",
        "单块上限，含信封不超过 8MB",
    ),
    "block_max_latency_ms": (
        "数据块",
        "毫秒",
        "在线直接生效",
        "超过该时长只记告警不重传",
    ),
    "retention_age_min": ("保留", "分钟", "在线直接生效", "按时间保留的窗口；超过即进入清理候选"),
    "retention_bytes_gb": (
        "保留",
        "GB",
        "在线直接生效",
        "超限从最旧数据开始回收",
    ),
    "heartbeat_node": (
        "心跳",
        "秒",
        "在线直接生效",
        "超时未上报视为疑似失联",
    ),
    "heartbeat_task": (
        "心跳",
        "秒",
        "在线直接生效",
        "须小于节点周期，否则会被掩盖",
    ),
    "missing_times": ("心跳", "次", "在线直接生效", "连续缺几次判定失联"),
    "max_chain": ("血缘", "层", "在线直接生效", "血缘链长度上限；超过则拒绝继续展开"),
    "grayscale_blocks": ("发布", "块", "在线直接生效", "灰度发布一次最多影响的块数"),
    "require_manual_confirm": (
        "发布",
        "布尔",
        "在线直接生效",
        "发布前是否强制人工确认",
    ),
    "retention_exec_chunk_days": ("保留", "天", "下一轮清理生效", "执行块的保留天数"),
    "retention_exec_log_days": ("保留", "天", "下一轮清理生效", "执行日志的保留天数"),
    "retention_execution_days": ("保留", "天", "下一轮清理生效", "执行记录的保留天数"),
    "retention_alert_days": ("保留", "天", "下一轮清理生效", "告警记录的保留天数"),
    "retention_audit_days": ("保留", "天", "下一轮清理生效", "审计日志的保留天数；90 天是合规底线"),
    "retention_login_attempt_days": ("保留", "天", "下一轮清理生效", "登录尝试记录的保留天数"),
    "node_sample_interval_sec": (
        "采样",
        "秒",
        "下一采样轮生效",
        "下一采样轮起生效",
    ),
    "node_sample_stale_sec": (
        "采样",
        "秒",
        "下一采样轮生效",
        "不小于 3 倍采样周期",
    ),
    "bus_sample_interval_sec": (
        "采样",
        "秒",
        "下一采样轮生效",
        "失效阈值按 3 倍周期派生",
    ),
    "log_level": (
        "日志",
        "枚举",
        "各进程观察修订后生效",
        "各进程观察后生效",
    ),
    "gc_interval_sec": ("清理", "秒", "下一 GC 轮生效", "下一回收轮起生效"),
    "gc_batch_rows": ("清理", "行", "随该 GC 轮固定", "单批回收行数；过大会拉长单批锁持有时间"),
    "gc_batch_pause_ms": ("清理", "毫秒", "随该 GC 轮固定", "批与批之间的暂停，给在线请求让出 IO"),
    "resource_min_versions": (
        "清理",
        "个",
        "下一 GC 轮生效",
        "每个资源至少保留的版本数",
    ),
}

#: 25 个在线键的目录顺序（与 `GET /settings` 的扁平键顺序一致，前端表格按此列序）
CATALOG_KEYS = BUSINESS_KEYS

#: 在线键 `permission` 的两个值：改该键所需的最低权限（契约 §9.9.1 `:1560`、
#: `:465`「settings 写入仅 SUPER」）。SUPER 拿到写值，其余账号拿到只读值。
SETTING_WRITE_PERMISSION = "settings.write"
SETTING_READ_PERMISSION = "settings.read"


def _key_permission(user: dict[str, Any] | None) -> str:
    """该账号对 25 个在线键的实际权限等级：能写给写，否则给只读。

    为什么不再固定 `maintenance`：目录的 `permission` 字段回答的是「改这一行需要
    什么」（契约 §9.16 `接口契约.md:1492` 逐项标 `editable/permission/...`），而
    settings 写是 SUPER 独占（§9.9.1 `接口契约.md:1560`「设置写和运维仅 SUPER」、
    `:465`「settings 写入仅 SUPER」）。固定值对任何真实账号都不成立，也让前端没法
    据此禁用编辑。这里直接问既有权限函数，不另立一套判定：非 SUPER 走
    `perm.can(..., intent="write")` 恒为 False（平台模块写意图仅 SUPER，
    `dfc/services/auth/perm.py:379-382`）。
    """
    if perm_service.can(user, "settings", "write", intent="write"):
        return SETTING_WRITE_PERMISSION
    return SETTING_READ_PERMISSION


def _catalog_item(key: str, *, user: dict[str, Any] | None = None) -> dict[str, Any]:
    """单个目录项：标签、类型、默认值、区间/枚举、生效方式，全部只读。"""
    category, unit, effect, description = CATALOG_META[key]
    item: dict[str, Any] = {
        "key": key,
        # 任务要求 `label`，契约 §9.16（`接口契约.md:1717`）写的是 `name`：两个都给，
        # 同一份中文名，前端不必为了字段名再做一次映射。
        "label": KEY_LABELS[key],
        "name": KEY_LABELS[key],
        "category": category,
        "scope": "global",
        "storage": "dfc_setting",
        "type": KEY_TYPES[key],
        "unit": unit,
        "default": _row_value(key, FULL_DEFAULTS[key]),
        "min": None,
        "max": None,
        "options": None,
        "enum": None,
        "editable": True,
        "permission": _key_permission(user),
        "effective_when": effect,
        "effect": effect,
        "sensitive": False,
        "restart_required": False,
        "source": "配置目录",
        "description": description,
    }
    if key in INT_RANGES:
        low, high = INT_RANGES[key]
        item["min"] = low
        item["max"] = high
    if key in ENUM_CHOICES:
        choices = list(ENUM_CHOICES[key])
        item["options"] = choices
        item["enum"] = choices
    return item


#: 各域配置入口：目录只做导航，不把域内配置复制成全局 setting（契约 §9.8 `:1389`）。
SCOPE_LINKS = (
    ("workspace", "业务空间", "/workspaces", "成员、配额与可见范围在业务空间页维护"),
    ("node", "节点", "/nodes", "节点注册、标签与采集状态在节点页维护"),
    ("source", "数据源", "/datasources", "连接与凭据在数据源页维护，凭据值不出库"),
    ("flow", "任务流", "/flows", "编排与版本在任务流页维护"),
    ("schedule", "调度", "/schedule", "调度周期与启停在调度页维护"),
    ("resource", "资源", "/resources", "资源版本与保留策略在资源页维护"),
    ("user", "用户与权限", "/permissions", "账号、角色与权限版本在权限页维护"),
)


def _deploy_item(
    key: str,
    label: str,
    *,
    type_: str,
    value: Any,
    description: str,
    unit: str | None = None,
    sensitive: bool = False,
    restart_required: bool = True,
    status: str = "configured",
    category: str = "部署",
    source: str = "环境变量",
    effect: str = "进程重启后生效",
) -> dict[str, Any]:
    """部署/启动期配置项的目录条目（只读，不进 `dfc_setting`）。

    `value` 只放**安全摘要**：秘密与私有路径一律换成「已配置/未配置」，
    DSN 只报是否配置，密钥只报指纹（契约 §9.8 `:1389`）。
    """
    return {
        "key": key,
        "label": label,
        "name": label,
        "category": category,
        "scope": "deploy",
        "storage": "env",
        "type": type_,
        "unit": unit,
        "default": None,
        "min": None,
        "max": None,
        "options": None,
        "enum": None,
        "editable": False,
        "permission": "deploy",
        "effective_when": effect,
        "effect": effect,
        "sensitive": sensitive,
        "restart_required": restart_required,
        "source": source,
        "description": description,
        "value": value,
        "status": status,
    }


def _deploy_catalog() -> list[dict[str, Any]]:
    """部署与启动来源项：**只报实际安全摘要、是否就绪、是否要重启**。

    这些项来自环境变量与代码常量，`PUT /settings` 改不动，因此单独成 `deploy`
    数组，不混进 25 个在线键（否则前端会当成可编辑行、也会破坏 EXACT25 断言）。
    运行期没有登记的项（比如消息总线凭据、备份仓库）如实标 `unknown`，
    不编造取值（契约 §9.8 `:1389`）。
    """
    keyring = None
    try:
        keyring = config.load_keyring()
    except Exception:  # noqa: BLE001 - 密钥环配置坏了不能拖垮目录
        keyring = None
    tls_cert = bool(config.TLS_CERTFILE)
    tls_key = bool(config.TLS_KEYFILE)
    return [
        _deploy_item(
            "api_host",
            "API 监听地址",
            type_="text",
            value=config.HOST,
            description="对外提供 API 的绑定地址。",
            restart_required=True,
        ),
        _deploy_item(
            "api_port",
            "API 监听端口",
            type_="int",
            value=int(config.PORT),
            description="对外提供 API 的端口。",
            restart_required=True,
        ),
        _deploy_item(
            "api_debug",
            "调试模式",
            type_="bool",
            value=bool(config.DEBUG),
            description="打开后错误回包带更多本地诊断信息，生产环境应保持关闭。",
            restart_required=True,
        ),
        _deploy_item(
            "tls_enabled",
            "启用 HTTPS",
            type_="bool",
            value=bool(config.TLS_ENABLED),
            description="是否以 HTTPS 对外提供服务。",
            restart_required=True,
        ),
        _deploy_item(
            "tls_certfile",
            "服务端证书",
            type_="flag",
            value="已配置" if tls_cert else "未配置",
            description="HTTPS 服务端证书文件；目录只报告是否就位，不展示路径。",
            sensitive=True,
            status="configured" if tls_cert else "unset",
        ),
        _deploy_item(
            "tls_keyfile",
            "服务端证书私钥",
            type_="flag",
            value="已配置" if tls_key else "未配置",
            description="与证书配对的私钥；目录不展示路径，也不回显内容。",
            sensitive=True,
            status="configured" if tls_key else "unset",
        ),
        _deploy_item(
            "db_dsn",
            "元数据库连接",
            type_="flag",
            value="已配置" if config.DB_DSN else "未配置",
            description="元数据库连接串；目录只报告是否已配置，不回显连接串。",
            sensitive=True,
            status="configured" if config.DB_DSN else "unset",
        ),
        _deploy_item(
            "db_pool_bounds",
            "连接池大小",
            type_="text",
            value=f"{config.DB_POOL_MIN}..{config.DB_POOL_MAX}",
            description="元数据库连接池的上下限。",
        ),
        _deploy_item(
            "db_statement_timeout_ms",
            "单语句超时",
            type_="int",
            unit="毫秒",
            value=int(config.DB_STATEMENT_TIMEOUT_MS),
            description="单条 SQL 允许的最长执行时间。",
        ),
        _deploy_item(
            "secret_keyring",
            "凭据加密密钥",
            type_="text",
            value=keyring.fingerprint() if keyring is not None else "未配置",
            description="用于加密数据源凭据的密钥环；目录只展示密钥指纹。",
            sensitive=True,
            status="configured" if keyring is not None else "unset",
        ),
        _deploy_item(
            "trusted_proxies",
            "可信反向代理",
            type_="int",
            unit="个",
            value=len(config.TRUSTED_PROXIES),
            description="信任其转发头的反向代理数量，用于还原真实客户端地址。",
        ),
        _deploy_item(
            "allow_loopback_targets",
            "允许回环目标",
            type_="int",
            unit="项",
            value=len(config.ALLOW_LOOPBACK_TARGETS),
            description="允许探活的回环地址白名单条数。",
        ),
        _deploy_item(
            "file_upload_max_mb",
            "上传文件上限",
            type_="int",
            unit="MB",
            value=config.FILE_UPLOAD_MAX_BYTES // (1024 * 1024),
            description="单个上传文件的容量上限。",
        ),
        _deploy_item(
            "file_validate_max_mb",
            "校验文件上限",
            type_="int",
            unit="MB",
            value=config.FILE_VALIDATE_MAX_BYTES // (1024 * 1024),
            description="进入结构校验的文件容量上限。",
        ),
        _deploy_item(
            "file_validate_max_rows",
            "校验行数上限",
            type_="int",
            unit="行",
            value=int(config.FILE_VALIDATE_MAX_ROWS),
            description="单次结构校验允许的最大行数。",
        ),
        _deploy_item(
            "probe_connect_timeout",
            "探活连接超时",
            type_="int",
            unit="秒",
            value=int(config.PROBE_CONNECT_TIMEOUT),
            description="数据源探活建立连接的最长等待时间。",
        ),
        _deploy_item(
            "probe_query_timeout_ms",
            "探活查询超时",
            type_="int",
            unit="毫秒",
            value=int(config.PROBE_QUERY_TIMEOUT_MS),
            description="数据源探活单次查询的最长执行时间。",
        ),
        _deploy_item(
            "data_dir",
            "数据目录",
            type_="flag",
            value="已配置" if config.DATA_DIR else "未配置",
            description="运行期数据目录；目录只报告是否就位，不展示本机路径。",
            sensitive=True,
            status="configured" if config.DATA_DIR else "unset",
        ),
        _deploy_item(
            "nats_seed",
            "消息总线凭据",
            type_="flag",
            value=None,
            description="消息总线（NATS）接入凭据由部署提供；当前部署未向设置目录登记，状态未知。",
            sensitive=True,
            status="unknown",
            category="启动",
        ),
        _deploy_item(
            "backup_repo",
            "备份仓库",
            type_="flag",
            value=None,
            description="备份仓库与作业参数由部署提供；当前部署未向设置目录登记，状态未知。",
            sensitive=True,
            status="unknown",
            category="启动",
        ),
        _deploy_item(
            "payload_limit_mb",
            "单行载荷上限",
            type_="int",
            unit="MB",
            value=MAX_ROW_PAYLOAD_BYTES // (1024 * 1024),
            description="单行业务载荷的硬上限，属安全界限，不能在页面上改小或放大。",
            source="代码常量",
            effect="随版本发布生效",
            category="安全界限",
        ),
    ]


async def catalog(db, *, user: dict[str, Any] | None = None) -> dict[str, Any]:
    """只读设置目录：25 个在线键的标签/类型/默认/区间/生效方式。

    每项的 `permission` 按**当前账号**的实际权限推导（`_key_permission`）：SUPER 看到
    `settings.write`（改这一行确实需要它），审计/普通账号看到 `settings.read`。
    不传 `user` 时按只读处理——那是内部调用（脚本、测试、启动自检），没有登录身份，
    不该冒充任何写权限。

    不做就绪推断（契约 §9.16 `:1717`）：目录描述的是「可以怎么配」，与当前库里的
    值是否可信无关；配置坏了也不该让前端连字段说明都拿不到。因此这里不调用
    `get_all(strict_retention=True)`，只用 `revision()` + `_last_meta()` 取版本与时间。

    顶层同时给 `keys` 与 `items`（同一个数组）：任务要求前者、契约 §9.16 要求后者，
    两者内容一致，前端用任一字段都不必改代码。

    `permission_revision`（D-146）是只读元数据而不是业务键：它来自
    `dfc_setting.permission_revision` 这一行内部计数器，随目录一起下发，让前端能在
    权限变更后判断是否要重取权限视图；`keys`/`items` 仍严格是 25 个在线业务键。
    """
    items = [_catalog_item(key, user=user) for key in CATALOG_KEYS]
    deploy = _deploy_catalog()
    updated_at, _updated_by = await _last_meta(db)
    current_revision = await revision(db)
    # 与 PUT 审计摘要同一个读法（`_permission_revision`）：只读一行，缺失给 None，
    # 不在这里触发权限重算，也不把坏值兜成 0 冒充真实版本。
    permission_rev = await _permission_revision(db)
    # `keys`/`items` 只放 25 个在线键（前端按它渲染可编辑表格，EXACT25 断言也依赖它）；
    # 部署与启动来源项、各域导航单独给，避免被当成可写的全局设置。
    return {
        "revision": current_revision,
        "etag": etag_of(current_revision),
        "effective_at": updated_at or None,
        # 只读元数据（D-146）：权限版本号，不是配置键，不计入 `counts.online_keys`。
        "permission_revision": permission_rev,
        "keys": items,
        "items": items,
        "deploy": deploy,
        "scopes": [
            {"scope": scope, "label": label, "path": path, "description": desc}
            for scope, label, path, desc in SCOPE_LINKS
        ],
        "counts": {
            "online_keys": len(items),
            "deploy_items": len(deploy),
            "sensitive_items": sum(1 for item in deploy if item["sensitive"]),
            "restart_required_items": sum(1 for item in deploy if item["restart_required"]),
        },
    }
