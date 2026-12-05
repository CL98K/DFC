"""启动门禁（只读）：`/readyz` 的依赖项求值与放行判定。

设计口径
--------
* `docs/design/可观测性.md:79`：`GET /readyz` **按本角色依赖**返回 200/503 原始 JSON
  `{ok, role, instance, dependencies}`，不含 secret/DSN/路径；
  `GET /healthz` 只报 liveness（一行不扩）。
* `docs/design/部署与运维.md:344-352`（§5.1 A–F 六门）：每门记录
  `passed/failed/unknown`、**检查时间**与非秘密原因；「unknown 不能当成功」；
  不能把进程启动日志、迁移最大版本、HTTP 200 或一个 worker lease 当成全项通过。
* `docs/design/接口契约.md:424`（§7.4）：`/readyz` 只做最小主机/节点/服务基础设施检查。

本模块只做 **P1 只读**这一层：可只读查询、无副作用；不 DDL、不 bootstrap、不探测
远程写操作、不重启任何进程、不接管。**启动顺序改造**（初始化完成前不监听、
门禁 failed 即退出）与「把非必需门禁升为 503」都不在这里，属后续单独任务。

三态与原因码
------------
每个依赖给出 ``{"state", "reason_code", "checked_at"}``：

* ``state`` ∈ :data:`STATES`（``ok`` / ``failed`` / ``unknown``）。**读不到就是
  ``unknown``**，既不当 ``ok``，也不填 0 或空串冒充。
* ``reason_code`` ∈ :data:`REASON_CODES`，闭集、非秘密（不含 DSN / 路径 / 口令）。
* ``checked_at`` 是本次检查时刻，控制面时间格式（`dfc.common.timeutil.fmt`）。

设计只给了 `passed/failed/unknown` 与「非秘密原因」这两条要求，**没有**规定
`/readyz` 依赖项的原因码闭集（现有闭集只出现在 preflight / node report，见
`docs/design/部署与运维.md:76`、`docs/design/接口契约.md:1807`），因此这里的
:data:`REASON_CODES` 是实现侧新增口径，等设计方裁定。

放行判据
--------
:data:`REQUIRED_BY_ROLE` 列出「本角色依赖」的必需项；必需项只要不是 ``ok``
（含 ``unknown``）即判未就绪（503）。非必需项只如实呈现，**不改变 200/503** ——
把备份链/租约的 `failed` 直接升为 503 会改变现有启动与探针语义，需另做决定。
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable

from dfc.common import timeutil
from dfc.common.logging import ROLE_ENV

log = logging.getLogger(__name__)

#: 单个依赖的三态。设计写 `passed/failed/unknown`（部署与运维 §5.1），
#: `/readyz` 既有实现用 `ok` 表示通过，这里统一取 `ok`，并保留 `failed`/`unknown`。
STATES = ("ok", "failed", "unknown")

#: 非秘密原因码闭集（实现侧口径）。**设计未规定**：接口契约 §9.14 与部署与运维
#: §3.3 只为 preflight/report 定义了 `reason_code` 闭集，`/readyz` 没有；此表为实现
#: 自定，新增/改名必须同步本文件与 `tests/integration/test_startup_gates.py`，且保持
#: 稳定——下游（探针、告警、运维脚本）会按字面值判定，不许随手加。
REASON_CODES = (
    "ok",
    "timeout",
    "error",
    "probe_unavailable",
    "schema_mismatch",
    "keyring_missing",
    "setting_config_not_ready",
    "lease_missing",
    "lease_expired",
    "backup_failed",
    "backup_stale",
    "backup_unknown",
)

#: 依赖项顺序（`dependencies` 的键序 = 这里的顺序）。前三项是既有 DTO 的键，
#: 后三项是本轮按 A–F 六门可只读部分补的：配置就绪（E）、单实例身份（C）、
#: 备份保护（F）。
GATES = ("database", "schema", "keyring", "settings", "lease", "backup")

#: `/readyz` 可能报告的角色（进程实际角色，不是硬编码 `api`）。
ROLES = ("api", "scheduler", "worker", "monitor", "report")

#: 本角色依赖里的**必需项**：非 `ok` 即未就绪。
REQUIRED_BY_ROLE: dict[str, tuple[str, ...]] = {
    "api": ("database", "schema", "keyring"),
    "scheduler": ("database", "schema", "settings"),
    "worker": ("database", "schema"),
    "monitor": ("database", "schema"),
    "report": ("database", "schema"),
}

#: 单项检查的独立期限（秒）。与 `dfc/web/handlers/health.py` 同值，避免两处漂移。
PROBE_TIMEOUT_SECONDS = 2.0


class SchemaMismatch(RuntimeError):
    """库结构最大版本与代码期望值不一致（`RuntimeError` 子类，兼容既有断言）。"""


class KeyringMissing(RuntimeError):
    """本角色的密钥环未装载（`RuntimeError` 子类，兼容既有断言）。"""


@dataclass
class GateResult:
    """一个依赖项的检查结果。"""

    state: str
    reason_code: str
    checked_at: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dto(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "state": self.state,
            "reason_code": self.reason_code,
            "checked_at": self.checked_at or timeutil.fmt(),
        }
        payload.update(self.extra)
        return payload


def resolve_role(explicit: str | None = None) -> str:
    """本进程的实际角色。

    优先级：调用方显式值 → 环境变量 ``DFC_ROLE``（`dfc/common/logging.py:43`
    的日志标签同源）→ 默认 ``api``。合法集合是 :data:`ROLES`；非法值如实回落
    ``api`` 并记 warning（不静默编造角色）。
    """
    candidate = explicit if explicit is not None else os.environ.get(ROLE_ENV)
    text = str(candidate or "").strip().lower()
    if not text:
        return "api"
    if text in ROLES:
        return text
    log.warning("未知的角色 %r（期望 %s），/readyz 回落 api", candidate, "/".join(ROLES))
    return "api"


def required_for(role: str | None = None) -> tuple[str, ...]:
    """该角色的必需依赖项（未知角色按 `api` 口径，fail-closed）。"""
    return REQUIRED_BY_ROLE.get(role or "api", REQUIRED_BY_ROLE["api"])


def blocked(deps: dict[str, Any], role: str | None = None) -> list[str]:
    """**必需门**里不是 `ok` 的那些。

    范围只有 `required_for(role)` 列出的项（lead 裁定 A）：
    ``api=(database,schema,keyring)``、``scheduler=(database,schema,settings)``、
    ``worker/monitor/report=(database,schema)``。列表外的 `settings`（api 侧）、
    `lease`、`backup` 是**观测门**——照常出现在 `dependencies` 里带
    `state`/`reason_code`，但**不参与 `ready` 判定**，它们的 `unknown`/`failed`
    不会让 `/readyz` 503（新库没有 `dfc_role_lease`/`dfc_backup_run` 行属正常态）。

    必需门内部「`unknown` 也算未通过」（fail-closed）：读不到就不能当 ok，
    也不许填 0 冒充，必须显式 503。
    """
    return [
        name
        for name in required_for(role)
        if str((deps.get(name) or {}).get("state") or "unknown") != "ok"
    ]


def admit(deps: dict[str, Any], role: str | None = None) -> tuple[bool, list[str]]:
    """放行判定：返回 `(是否就绪, 阻塞项列表)`。"""
    names = blocked(deps, role)
    return (not names, names)


# --------------------------------------------------------------------------- #
# 只读探针：全部无副作用（不 DDL / 不 bootstrap / 不写台账 / 不重启）
# --------------------------------------------------------------------------- #


def _db_of(ctx: Any) -> Any:
    db = getattr(ctx, "db", None)
    if db is None:
        raise AttributeError("ctx.db")
    return db


def _stamp(now: datetime | None = None) -> str:
    return timeutil.fmt(now)


async def _probe_database(ctx: Any, role: str, now: datetime | None) -> GateResult:
    await _db_of(ctx).ping()
    return GateResult("ok", "ok", _stamp(now))


def _expected_schema_checksum() -> str:
    from dfc.store import schema as db_schema

    return db_schema.manifest_checksum()


async def _probe_schema(ctx: Any, role: str, now: datetime | None) -> GateResult:
    from dfc.store import schema as db_schema

    applied = await _db_of(ctx).fetch_value(db_schema.manifest_query())
    expected = _expected_schema_checksum()
    if str(applied or "") != expected:
        raise SchemaMismatch("数据库 schema 摘要与代码 manifest 不一致")
    return GateResult("ok", "ok", _stamp(now))


async def _probe_keyring(ctx: Any, role: str, now: datetime | None) -> GateResult:
    if getattr(ctx, "keyring", None) is None:
        raise KeyringMissing("keyring 未装载")
    return GateResult("ok", "ok", _stamp(now))


async def _probe_settings(ctx: Any, role: str, now: datetime | None) -> GateResult:
    from dfc.common.errors import ApiError
    from dfc.services import setting as setting_service

    db = _db_of(ctx)
    try:
        values = await setting_service.get_all(db)
    except ApiError:
        # 保留期键缺失/非法 → 该类别清理暂停（契约 `setting.config_not_ready`）
        return GateResult("failed", "setting_config_not_ready", _stamp(now))
    missing = [key for key in setting_service.BUSINESS_KEYS if key not in values]
    if missing:
        return GateResult("failed", "setting_config_not_ready", _stamp(now))
    return GateResult("ok", "ok", _stamp(now))


async def _probe_lease(ctx: Any, role: str, now: datetime | None) -> GateResult:
    rows = await _db_of(ctx).fetch_all(
        "SELECT scope, lease_until FROM dfc_role_lease WHERE role = %s", (role,)
    )
    if not rows:
        # 没有租约行 = 这个角色的单实例身份未建立（读不到，不是失败也不是成功）
        return GateResult("unknown", "lease_missing", _stamp(now))
    moment = now or timeutil.now()
    live = [
        row
        for row in rows
        if isinstance(row.get("lease_until"), datetime) and row["lease_until"] > moment
    ]
    if live:
        return GateResult("ok", "ok", _stamp(now))
    return GateResult("failed", "lease_expired", _stamp(now))


async def _probe_backup(ctx: Any, role: str, now: datetime | None) -> GateResult:
    from dfc.services.system import backup as backup_service

    db = _db_of(ctx)
    try:
        block = await backup_service.readiness(db, now=now)
    except Exception:  # 台账缺失/不可读一律 unknown，不当 ok、也不当 failed
        log.debug("备份台账不可读，/readyz 记 unknown", exc_info=True)
        return GateResult("unknown", "backup_unknown", _stamp(now))
    state = str((block or {}).get("state") or "unknown")
    if state == "ok":
        return GateResult("ok", "ok", _stamp(now))
    if state == "stale":
        return GateResult("failed", "backup_stale", _stamp(now))
    if state == "failed":
        return GateResult("failed", "backup_failed", _stamp(now))
    return GateResult("unknown", "backup_unknown", _stamp(now))


#: 内建探针（签名统一为 `(ctx, role, now)`）。
PROBES: dict[str, Callable[[Any, str, datetime | None], Awaitable[GateResult]]] = {
    "database": _probe_database,
    "schema": _probe_schema,
    "keyring": _probe_keyring,
    "settings": _probe_settings,
    "lease": _probe_lease,
    "backup": _probe_backup,
}


async def _run(
    name: str,
    call: Callable[[], Awaitable[GateResult]],
    *,
    now: datetime | None,
) -> dict[str, Any]:
    """跑一项检查：独立期限 + 异常归一，永不把异常抛给探针调用方。"""
    checked = _stamp(now)
    try:
        result = await asyncio.wait_for(call(), PROBE_TIMEOUT_SECONDS)
    except SchemaMismatch:
        return GateResult("failed", "schema_mismatch", checked).to_dto()
    except KeyringMissing:
        return GateResult("failed", "keyring_missing", checked).to_dto()
    except TimeoutError:
        log.error("就绪检查 %s 超时（>%.1fs）", name, PROBE_TIMEOUT_SECONDS)
        return GateResult("failed", "timeout", checked).to_dto()
    except AttributeError:
        # 上下文根本给不出这项（例如没有该查询能力）：读不到 ⇒ unknown
        return GateResult("unknown", "probe_unavailable", checked).to_dto()
    except Exception as exc:
        log.error("就绪检查失败：%s（%s）", name, type(exc).__name__)
        return GateResult("failed", "error", checked).to_dto()
    if result is None:
        # 覆盖探针（`dfc/web/handlers/health.py` 自带的三项）约定：正常返回即通过，
        # 异常即失败——它们不构造 GateResult。
        return GateResult("ok", "ok", checked).to_dto()
    if not isinstance(result, GateResult):
        return GateResult("unknown", "probe_unavailable", checked).to_dto()
    if not result.checked_at:
        result.checked_at = checked
    return result.to_dto()


async def evaluate(
    ctx: Any,
    *,
    role: str | None = None,
    overrides: dict[str, Callable[[], Awaitable[GateResult]]] | None = None,
    now: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """求值全部门禁，返回 `dependencies` 形状（键序见 :data:`GATES`）。

    `overrides` 让调用方（`dfc/web/handlers/health.py`）用自己的实现替换某些项，
    使既有行为（自带的短超时 `_database`/`_schema`/`_keyring`、可被 monkeypatch
    的 `expected_schema_version`）保持不变。
    """
    resolved = resolve_role(role)
    chosen = overrides or {}
    deps: dict[str, dict[str, Any]] = {}
    for name in GATES:
        override = chosen.get(name)
        if override is not None:
            deps[name] = await _run(name, override, now=now)
            continue
        probe = PROBES[name]
        deps[name] = await _run(
            name, lambda probe=probe: probe(ctx, resolved, now), now=now
        )
    return deps
