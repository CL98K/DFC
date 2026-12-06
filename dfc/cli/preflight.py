"""启动期门禁（fail closed）：顺序执行、任一步失败即拒绝启动。

设计依据：`docs/design/部署与运维.md` 的 §5.1–§5.3 与 §10.5。
启动顺序固定为 **DB → schema/manifest → keyring → NATS → bootstrap → 上传暂存 →
监听**；每一步只在前一步成功后执行，任何证据缺失、异常、类型不符都按失败处理
（不能把「启动日志有一行」「HTTP 200」「单个 worker lease」当成通过）。

本模块只做**只读检查**，唯一的写操作是显式 `provision=True` 时调用
`bootstrap.bootstrap()`（运维命令 `dfc-api --migrate-only --bootstrap`）。
所有探测都支持注入，便于测试；生产默认走真实连接。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Sequence

from dfc import config
from dfc.store import schema as db_schema

log = logging.getLogger("dfc.preflight")

#: DB 与本地时钟允许的最大偏移（秒）；必须显式为正数，否则拒绝启动。
CLOCK_SKEW_ENV = "DFC_CLOCK_SKEW_LIMIT_SECONDS"
DEFAULT_CLOCK_SKEW_SECONDS = 5.0

#: NATS 建连 + flush 心跳的总超时（秒）。
NATS_HEARTBEAT_TIMEOUT_SECONDS = 5.0

#: 上传暂存（与 `dfc/services/node/upload.py` 的键保持一致，避免两处漂移）。
UPLOAD_STAGING_ENV = "DFC_NODE_UPLOAD_STAGING_DIR"
UPLOAD_MAX_STAGING_BYTES_ENV = "DFC_NODE_UPLOAD_MAX_STAGING_BYTES"

#: 监控进程独立配置前缀：监控只读这些键，绝不读业务控制器的 secret。
MONITOR_PREFIX = "DFC_MONITOR_"
MONITOR_ROLES_ENV = MONITOR_PREFIX + "ROLES"
MONITOR_INTERVAL_ENV = MONITOR_PREFIX + "INTERVAL"
MONITOR_MAX_FAILURES_ENV = MONITOR_PREFIX + "MAX_FAILURES"
MONITOR_PYTHON_ENV = MONITOR_PREFIX + "PYTHON"
MONITOR_STABLE_SECONDS_ENV = MONITOR_PREFIX + "STABLE_SECONDS"
MONITOR_NODE_ID_ENV = MONITOR_PREFIX + "NODE_ID"

#: monitor 自己的角色 env 文件：只放监控身份自己的配置（含最小权限 DSN），
#: 不放进进程参数、也不与业务控制器的 env 混用。生产固定系统目录，
#: 测试/多实例可用 DFC_MONITOR_ENV_FILE 覆盖。
MONITOR_ENV_FILE_ENV = MONITOR_PREFIX + "ENV_FILE"
DEFAULT_MONITOR_ENV_FILE = "/etc/dfc/dfc-monitor.env"

#: monitor 允许持有的唯一业务 secret：最小权限数据库连接串。
#: 理由：monitor 要探测依赖、并向 dfc_component_status / dfc_dependency_status
#: 自报，没有 DSN 就无法完成职责；它不需要也不得持有业务主密钥。
MONITOR_ALLOWED_SECRETS: tuple[str, ...] = ("DFC_DB_DSN",)

#: 各角色需要的最小 secret（缺失即拒启；生产环境更严格）。
REQUIRED_SECRETS: dict[str, tuple[str, ...]] = {
    "api": ("DFC_DB_DSN", "DFC_SECRET_KEY"),
    "worker": ("DFC_DB_DSN", "DFC_SECRET_KEY"),
    "scheduler": ("DFC_DB_DSN", "DFC_SECRET_KEY"),
    "resource": ("DFC_DB_DSN", "DFC_SECRET_KEY"),
    "node": ("DFC_DB_DSN", "DFC_SECRET_KEY"),
    "backup": ("DFC_DB_DSN",),
    "report": ("DFC_DB_DSN",),
    "monitor": (),
}

#: 业务 secret 名（用于「多余 secret」告警/监控拒启）。
BUSINESS_SECRETS: tuple[str, ...] = (
    "DFC_DB_DSN",
    "DFC_SECRET_KEY",
    "DFC_SECRET_KEY_OLD",
    "DFC_BOOTSTRAP_PASSWORD",
    "DFC_JOURNAL_KEY",
    "DFC_NATS_URL",
    "DFC_NATS_USER",
    "DFC_NATS_PASSWORD",
    "DFC_NATS_TOKEN",
    "DFC_NATS_TLS_CA",
    "DFC_KNOWN_HOSTS",
)

#: 监控子进程绝不能拿到的业务 secret（它会把环境原样交给四个控制）。
MONITOR_FORBIDDEN_SECRETS = BUSINESS_SECRETS


class StartupGateError(config.ConfigError):
    """启动门禁失败：调用方必须拒绝启动/拒绝就绪，退出码 2。"""


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


def _env(env: Mapping[str, str] | None = None) -> Mapping[str, str]:
    return os.environ if env is None else env


def is_production(env: Mapping[str, str] | None = None) -> bool:
    """`DFC_ENV` 闭集（未声明按生产处理）；非法值直接抛 `ConfigError`。

    与 `dfc.config.environment` 同口径：`prod` 之类别名不再接受，
    大小写必须精确——部署脚本写错时要在启动阶段失败。
    """

    from dfc.config import environment

    return environment(env) == "production"


def clock_skew_limit() -> float:
    """读时钟偏移阈值；非法值直接拒启，不静默套默认值。"""
    raw = os.environ.get(CLOCK_SKEW_ENV, "").strip()
    if not raw:
        return DEFAULT_CLOCK_SKEW_SECONDS
    try:
        value = float(raw)
    except ValueError as exc:
        raise StartupGateError(f"{CLOCK_SKEW_ENV} 必须是数字（秒）：{raw!r}") from exc
    if value <= 0:
        raise StartupGateError(f"{CLOCK_SKEW_ENV} 必须为正数：{raw!r}")
    return value


async def _maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


# ---------------------------------------------------------------------------
# 1. 时钟/心跳与 NATS 连通
# ---------------------------------------------------------------------------


async def check_db_clock(
    db: Any,
    *,
    limit_seconds: float | None = None,
    clock: Callable[[], float] = time.time,
) -> float:
    """校验 DB 心跳与 DB↔本地时钟偏移；返回偏移秒数（正=DB 快）。"""
    try:
        ping = await db.ping()
    except Exception as exc:  # noqa: BLE001 - 探测异常就是门禁失败
        raise StartupGateError(f"数据库心跳查询失败：{type(exc).__name__}: {exc}") from exc
    if not ping:
        raise StartupGateError("数据库心跳查询返回失败（ping=false），拒绝启动")

    limit = clock_skew_limit() if limit_seconds is None else float(limit_seconds)
    if limit <= 0:
        raise StartupGateError(f"时钟偏移阈值必须为正数：{limit}")
    before = float(clock())
    try:
        db_epoch = await db.fetch_value(
            "SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision"
        )
        db_epoch = float(db_epoch)
    except Exception as exc:  # noqa: BLE001
        raise StartupGateError(f"数据库时钟查询失败：{type(exc).__name__}: {exc}") from exc
    after = float(clock())
    offset = db_epoch - (before + after) / 2.0
    if abs(offset) > limit:
        raise StartupGateError(
            f"数据库与本机时钟偏移 {offset:+.3f}s 超过阈值 {limit:g}s（{CLOCK_SKEW_ENV}）"
        )
    log.info("数据库心跳正常，时钟偏移 %+.3fs（阈值 %gs）", offset, limit)
    return offset


async def _nats_heartbeat(client: Any, timeout: float) -> None:
    """对已建连接做一次 flush 往返：这是「链路仍活着」的证据，不是连接对象存在。"""
    if getattr(client, "is_closed", False):
        raise StartupGateError("NATS 连接已关闭")
    flush = getattr(client, "flush", None)
    if flush is None:
        raise StartupGateError("NATS 客户端缺少 flush()，无法验证心跳")
    try:
        await asyncio.wait_for(_maybe_await(flush()), timeout)
    except StartupGateError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise StartupGateError(f"NATS 心跳失败：{type(exc).__name__}: {exc}") from exc


async def check_nats(
    *,
    kind: str | None = None,
    connect: Callable[[], Awaitable[Any]] | None = None,
    timeout: float = NATS_HEARTBEAT_TIMEOUT_SECONDS,
    production: bool | None = None,
    on_close: Callable[[Any], Awaitable[None]] | None = None,
) -> str:
    """NATS 连通 + 心跳门；返回实际使用的总线类型（`nats`/`local`）。

    * `DFC_BUS=local` 只能在非生产环境使用；生产未配 NATS 直接拒启。
    * 注入 `connect` 时只验证返回客户端的 flush 往返，不依赖真实 NATS（测试用）。
    * 真连接失败/凭据错误/心跳超时都抛 `StartupGateError`，绝不降级到 local。
    """
    from dfc.runtime.transport import factory

    resolved = kind or factory.bus_kind()
    prod = is_production() if production is None else bool(production)
    if resolved == factory.KIND_LOCAL:
        if prod:
            raise StartupGateError(
                "生产环境必须 DFC_BUS=nats：本地总线无副本、无保留期，拒绝启动"
            )
        log.warning("NATS 门禁：非生产环境使用 local 总线，跳过连通检查")
        return factory.KIND_LOCAL

    if connect is None:
        from dfc.runtime.transport.nats_backend import NatsBus

        bus = NatsBus()
        try:
            await asyncio.wait_for(bus._connect(), timeout)  # noqa: SLF001 - 门禁只需建连
            await _nats_heartbeat(getattr(bus, "_nc", None), timeout)
        except StartupGateError:
            raise
        except Exception as exc:  # noqa: BLE001 - TransportError/超时都拒绝
            raise StartupGateError(f"NATS 连接失败：{type(exc).__name__}: {exc}") from exc
        finally:
            try:
                await bus.close()
            except Exception:  # pragma: no cover - 关闭失败不改变拒启结论
                log.warning("NATS 门禁连接关闭失败", exc_info=True)
        log.info("NATS 连接与心跳正常")
        return factory.KIND_NATS

    client: Any = None
    try:
        client = await asyncio.wait_for(connect(), timeout)
        await _nats_heartbeat(client, timeout)
    except StartupGateError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise StartupGateError(f"NATS 连接失败：{type(exc).__name__}: {exc}") from exc
    finally:
        if on_close is not None and client is not None:
            await _maybe_await(on_close(client))
    log.info("NATS 连接与心跳正常（注入客户端）")
    return factory.KIND_NATS


# ---------------------------------------------------------------------------
# 2. 启动顺序
# ---------------------------------------------------------------------------


async def run_ordered(
    steps: Sequence[tuple[str, Callable[[], Awaitable[Any]]]],
) -> tuple[str, ...]:
    """严格按序执行；任一步抛错，后续步骤不再执行。返回已完成步骤名。"""
    done: list[str] = []
    for name, step in steps:
        await step()
        done.append(name)
    return tuple(done)


# ---------------------------------------------------------------------------
# 3. schema/manifest checksum 门禁
# ---------------------------------------------------------------------------


def check_manifest_checksum(
    registered: str | None,
    *,
    expected: str | None = None,
) -> str:
    """校验库内登记的 manifest 摘要与代码生成物一致；不一致拒绝（不自动重建）。"""
    want = expected if expected is not None else db_schema.manifest_checksum()
    if registered is None:
        raise StartupGateError(
            "数据库尚未初始化：缺少目标 schema manifest，拒绝启动；"
            "请先执行 `dfc-api --migrate-only`"
        )
    if str(registered) != str(want):
        raise StartupGateError(
            "目标 schema 摘要与代码 manifest 不一致，拒绝启动（不自动重建）："
            f"db={str(registered)[:12]} code={str(want)[:12]}"
        )
    return want


def check_schema(dsn: str, *, verify: Callable[[str], Any] | None = None) -> None:
    """只读校验 schema 集合与 checksum；`verify` 可注入（测试不必连库）。"""
    try:
        runner = verify if verify is not None else (
            lambda target: db_schema.verify_schema(target)
        )
        runner(dsn)
    except StartupGateError:
        raise
    except db_schema.SchemaError as exc:
        raise StartupGateError(f"schema 校验失败，拒绝启动：{exc}") from exc
    except Exception as exc:  # noqa: BLE001 - 连不上库也是门禁失败
        raise StartupGateError(f"schema 校验异常，拒绝启动：{type(exc).__name__}: {exc}") from exc
    log.info("schema/manifest 校验通过")


# ---------------------------------------------------------------------------
# 5. keyring 严格门（缺钥/计数异常都拒绝就绪）
# ---------------------------------------------------------------------------


async def _count_cipher_rows(db: Any, table: str, columns: Sequence[str]) -> int:
    """严格计数（没有 try/except 回落 0）：任何异常由调用方转成门禁失败。"""
    exists = await db.fetch_value("SELECT to_regclass(%s) IS NOT NULL", (table,))
    if not exists:
        return 0
    rows = await db.fetch_all(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_name = %s AND column_name = ANY(%s)"
        " AND table_schema = ANY (current_schemas(false))",
        (table, list(columns)),
    )
    usable = [str(row["column_name"]) for row in rows]
    if not usable:
        return 0
    where = " OR ".join(f"({name} IS NOT NULL AND {name} <> '')" for name in usable)
    value = await db.fetch_value(f"SELECT count(*) FROM {table} WHERE {where}")
    return int(value or 0)


async def check_keyring(
    db: Any,
    keyring: Any,
    *,
    counter: Callable[[Any], Awaitable[int]] | None = None,
) -> int:
    """启动期密钥门禁：必须有可用密钥；密文计数异常按 0 处理并**拒绝就绪**。

    与旧 `app._keyring_gate` 的「无密文+无密钥放行」不同，这里 fail closed：
    缺失密钥直接拒启，计数/解密异常不回落为「没有密文」。
    """
    if keyring is None:
        raise StartupGateError(
            f"未配置 {config.SECRET_KEY_ENV}：启动期密钥门禁要求可用密钥，拒绝启动"
        )
    active = getattr(keyring, "active", None)
    if not isinstance(active, (bytes, bytearray)) or len(active) != config.SECRET_KEY_BYTES:
        raise StartupGateError("密钥材料不完整：active key 不是 32 字节，拒绝启动")

    try:
        if counter is not None:
            total = await _maybe_await(counter(db))
        else:
            total = 0
            for table, columns in config.KEYRING_CIPHER_COLUMNS:
                total += await _count_cipher_rows(db, table, columns)
    except Exception as exc:  # noqa: BLE001
        # 口径：异常按 0 行处理，但 0 行不能作为放行理由 —— 直接拒绝就绪。
        raise StartupGateError(
            "密文计数异常（异常按 0 行处理，但拒绝就绪）："
            f"{type(exc).__name__}: {exc}"
        ) from exc
    if not isinstance(total, int) or total < 0:
        raise StartupGateError(f"密文计数结果非法（{total!r}），拒绝就绪")
    log.info("密钥门禁通过（active=%s，密文行 %d）", keyring.fingerprint(), total)
    return total


# ---------------------------------------------------------------------------
# 4. bootstrap 显式化（禁止启动路径静默写入）
# ---------------------------------------------------------------------------


async def check_bootstrap(
    db: Any,
    keyring: Any,
    *,
    provision: bool = False,
    bootstrapper: Callable[[Any, Any, Any], Awaitable[None]] | None = None,
    log_: Any = None,
) -> str:
    """`provision=True` 才允许写入种子；否则只读校验并失败提示运维命令。"""
    logger = log_ if log_ is not None else log
    if provision:
        from dfc.services.auth import bootstrap as bootstrap_service

        runner = bootstrapper or bootstrap_service.bootstrap
        await runner(db, keyring, logger)
        log.info("已按显式 --bootstrap 完成种子写入")
        return "seeded"

    from dfc.services.auth import bootstrap as bootstrap_service
    from dfc.services.operator import operator as operator_service
    from dfc.services.auth import perm

    checks: list[tuple[str, str, int, int]] = []
    rows = await db.fetch_value("SELECT count(*) FROM dfc_setting")
    checks.append(("settings", "dfc_setting", int(rows or 0), len(bootstrap_service.SETTING_DEFAULTS)))
    rows = await db.fetch_value("SELECT count(*) FROM dfc_role")
    checks.append(("roles", "dfc_role", int(rows or 0), len(perm.BUILTIN_ROLES)))
    rows = await db.fetch_value("SELECT count(*) FROM dfc_user WHERE role = 'super'")
    checks.append(("super_admin", "dfc_user(role=super)", int(rows or 0), 1))
    rows = await db.fetch_value(
        "SELECT count(*) FROM dfc_workspace WHERE id = %s",
        (operator_service.BUILTIN_WORKSPACE_ID,),
    )
    checks.append(
        ("workspace", f"dfc_workspace({operator_service.BUILTIN_WORKSPACE_ID})", int(rows or 0), 1)
    )

    missing = [
        f"{label} 缺 {_shortfall(have, want)}（现有 {have}，至少 {want}）"
        for name, label, have, want in checks
        if have < want
    ]
    if missing:
        raise StartupGateError(
            "启动路径检测到种子数据缺失，拒绝隐式写入："
            + "；".join(missing)
            + "。请由运维显式执行 `dfc-api --migrate-only --bootstrap`"
        )
    log.info("bootstrap 只读校验通过（未写入任何种子）")
    return "verified"


def _shortfall(have: int, want: int) -> str:
    return f"{max(0, want - have)} 项"


# ---------------------------------------------------------------------------
# 6. monitor 独立配置
# ---------------------------------------------------------------------------


def _monitor_int(name: str, default: int, env: Mapping[str, str] | None = None) -> int:
    raw = (env if env is not None else os.environ).get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise StartupGateError(f"{name} 必须是整数：{raw!r}") from exc


def _monitor_float(name: str, default: float, env: Mapping[str, str] | None = None) -> float:
    raw = (env if env is not None else os.environ).get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise StartupGateError(f"{name} 必须是数字：{raw!r}") from exc


def load_monitor_settings(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """独立读取并校验监控配置；监控只认 `DFC_MONITOR_*`，不读业务 secret。"""
    env = _env(env)
    roles_raw = env.get(MONITOR_ROLES_ENV, "").strip()
    from dfc.cli import monitor as monitor_cli

    roles = tuple(part.strip() for part in roles_raw.split(",") if part.strip()) if roles_raw else monitor_cli.CONTROLS
    unknown = [role for role in roles if role not in monitor_cli.CONTROLS]
    if unknown:
        raise StartupGateError(
            f"{MONITOR_ROLES_ENV} 含未知控制：{'、'.join(unknown)}"
            f"（只有 {'、'.join(monitor_cli.CONTROLS)}）"
        )
    if len(set(roles)) != len(roles):
        raise StartupGateError(f"{MONITOR_ROLES_ENV} 含重复控制：{roles_raw!r}")

    interval = _monitor_float(MONITOR_INTERVAL_ENV, monitor_cli.DEFAULT_INTERVAL, env)
    if interval <= 0:
        raise StartupGateError(f"{MONITOR_INTERVAL_ENV} 必须为正数：{interval}")
    stable = _monitor_float(MONITOR_STABLE_SECONDS_ENV, monitor_cli.STABLE_SECONDS, env)
    if stable < 0:
        raise StartupGateError(f"{MONITOR_STABLE_SECONDS_ENV} 不能为负：{stable}")
    max_failures = _monitor_int(MONITOR_MAX_FAILURES_ENV, 0, env)
    if max_failures < 0:
        raise StartupGateError(f"{MONITOR_MAX_FAILURES_ENV} 不能为负：{max_failures}")

    return {
        "roles": roles,
        "interval": interval,
        "stable_seconds": stable,
        "max_failures": max_failures,
        "node_id": env.get(MONITOR_NODE_ID_ENV, "").strip() or None,
        "python": env.get(MONITOR_PYTHON_ENV, "").strip() or None,
    }


def default_monitor_env_path(env: Mapping[str, str] | None = None) -> str:
    """monitor 角色 env 文件路径；Windows 落在 ProgramData 的系统目录。"""
    env = _env(env)
    override = str(env.get(MONITOR_ENV_FILE_ENV, "") or "").strip()
    if override:
        return override
    programdata = str(env.get("ProgramData", "") or "").strip()
    if os.name == "nt":
        if not programdata:
            programdata = str(os.environ.get("ProgramData", "") or r"C:\ProgramData")
        return os.path.join(programdata, "dfc", "etc", "dfc-monitor.env")
    return DEFAULT_MONITOR_ENV_FILE


def monitor_self_env(
    env: Mapping[str, str] | None = None, *, path: str | None = None
) -> dict[str, str]:
    """monitor 自用环境 = 角色 env 文件 + 显式进程环境（显式值优先）。

    DSN 只从文件读，CLI 不再接收口令：`--dsn` 仅保留为兼容路径，见
    `resolve_dependency_dsn`。文件不存在时返回已传入的环境（不抛错，由调用方
    的门禁决定是否可启动）。
    """
    base = dict(_env(env))
    target = path or default_monitor_env_path(base)
    merged = read_env_file(target)
    merged.update(base)
    return merged


def resolve_dependency_dsn(
    cli_dsn: str | None, env: Mapping[str, str] | None = None
) -> tuple[str | None, str]:
    """解析 monitor 的依赖探测 DSN，并返回来源标记。

    生产路径是 **角色 env 文件（DFC_DB_DSN）**；`--dsn` 只为兼容旧部署保留，
    且只允许来自显式参数——不能覆盖 env 文件。返回值第二个元素用于日志/测试：
    ``env_file`` / ``cli_compat`` / ``none``。
    """
    env = _env(env)
    env_dsn = str(env.get("DFC_DB_DSN", "") or "").strip()
    cli_value = str(cli_dsn or "").strip()
    if env_dsn:
        return env_dsn, "env_file"
    if cli_value:
        return cli_value, "cli_compat"
    return None, "none"


def check_monitor_environment(env: Mapping[str, str] | None = None) -> None:
    """监控进程的 secret 策略：允许最小权限 DSN，拒绝业务主密钥。

    历史策略一刀切拒绝 ``DFC_DB_DSN``，结果 monitor 只能把口令放进
    ``--dsn`` 进程参数（设计明确禁止）。现在 DSN 改由独立的
    ``dfc-monitor.env`` 提供，并配合专用最小权限数据库身份（见
    ``deploy/pg/dfc_monitor_role.sql``）；其余业务 secret 仍一律拒绝，
    因为它们会被原样继承给四个业务控制子进程。
    """
    env = _env(env)
    forbidden = tuple(
        name for name in MONITOR_FORBIDDEN_SECRETS if name not in MONITOR_ALLOWED_SECRETS
    )
    leaked = [name for name in forbidden if str(env.get(name, "")).strip()]
    if leaked:
        raise StartupGateError(
            "监控进程环境含业务 secret，拒绝启动（会被原样继承给业务控制）："
            + "、".join(leaked)
            + "。请把监控配置放进独立的 dfc-monitor.env"
        )


def monitor_child_environment(env: Mapping[str, str] | None = None) -> dict[str, str]:
    """给监控子进程的最小环境：保留 PATH 等，剔除业务 secret。"""
    cleaned = dict(_env(env))
    for name in MONITOR_FORBIDDEN_SECRETS:
        cleaned.pop(name, None)
    return cleaned


#: 各控制角色自己的环境文件目录：生产默认 `/etc/dfc`，其它部署可用
#: `DFC_MONITOR_ENV_DIR` 指定（Windows 无 `/etc`，开发机放仓库内即可）。
MONITOR_ROLE_ENV_DIR_ENV = "DFC_MONITOR_ENV_DIR"

#: 角色环境文件的默认目录，与 `deploy/systemd` 模板里 `/etc/dfc/dfc-<role>.env` 一致。
DEFAULT_ROLE_ENV_DIR = "/etc/dfc"


def monitor_role_env_dir(env: Mapping[str, str] | None = None) -> str:
    """角色环境文件目录：`DFC_MONITOR_ENV_DIR`，未配置时 `/etc/dfc`。"""
    raw = str(_env(env).get(MONITOR_ROLE_ENV_DIR_ENV) or "").strip()
    return raw or DEFAULT_ROLE_ENV_DIR


def role_env_path(
    role: str,
    *,
    directory: str | None = None,
    env: Mapping[str, str] | None = None,
) -> str:
    """某个控制角色的环境文件路径：`<dir>/dfc-<role>.env`。"""
    base = (directory or monitor_role_env_dir(env)).strip()
    return os.path.join(base, f"dfc-{role}.env")


def read_env_file(path: str) -> dict[str, str]:
    """读一个 `KEY=VALUE` 环境文件：忽略空行/`#` 注释，允许 `export` 前缀与成对引号。

    文件不存在返回空字典——是否「必须有文件」由调用方判断：monitor 允许某个角色
    不配环境文件（比如不需要业务 secret 的控制），此时子进程只用清理后的基础环境。
    """
    try:
        text = Path(path).read_text("utf-8")
    except FileNotFoundError:
        return {}
    values: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key] = value
    return values


def _required_role_env(path: str) -> dict[str, str]:
    """Parse a required role file without including its contents in errors."""
    try:
        text = Path(path).read_text("utf-8")
    except (OSError, UnicodeError):
        raise StartupGateError("role_env_unavailable") from None
    values: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not key.isascii() or not key.isidentifier() or key in values:
            raise StartupGateError("role_env_invalid")
        if value and value[0] in ("'", '\"'):
            if len(value) < 2 or value[-1] != value[0]:
                raise StartupGateError("role_env_invalid")
            value = value[1:-1]
        if "\x00" in value:
            raise StartupGateError("role_env_invalid")
        values[key] = value
    return values


def role_child_environment(
    role: str,
    *,
    env: Mapping[str, str] | None = None,
    directory: str | None = None,
) -> dict[str, str]:
    """某个被监管控制的子进程环境：monitor 清理后的基础环境 + 该角色自己的 env 文件。

    这样 monitor 自身仍然不许携带业务 secret（`check_monitor_environment` 不变），
    但四个控制分别从 `/etc/dfc/dfc-<role>.env` 拿到各自的 DSN/keyring/总线配置，
    不需要把 secret 塞进 monitor 的环境、也不需要为开发另起一套启动方式。
    """
    merged = monitor_child_environment(env)
    if role not in ("api", "sched", "resource", "node"):
        raise StartupGateError("role_env_unknown_role")
    merged.update(_required_role_env(role_env_path(role, directory=directory, env=env)))
    from psycopg import ProgrammingError
    from psycopg.conninfo import conninfo_to_dict
    try:
        check_role_secrets("scheduler" if role == "sched" else role, env=merged)


        conninfo_to_dict(merged["DFC_DB_DSN"])
        key_ids = {}
        for name in ("DFC_SECRET_KEY", "DFC_SECRET_KEY_OLD"):
            if merged.get(name):
                key_ids[name] = config._decode_key(merged[name], name)[0]
        if key_ids.get("DFC_SECRET_KEY") and key_ids.get("DFC_SECRET_KEY") == key_ids.get("DFC_SECRET_KEY_OLD"):
            raise StartupGateError("role_env_invalid_config")
    except (config.ConfigError, StartupGateError, ProgrammingError, ValueError):
        # Known configuration failures may contain credentials in their messages.
        raise StartupGateError("role_env_invalid_config") from None
    return merged


# ---------------------------------------------------------------------------
# 7. 节点入口身份
# ---------------------------------------------------------------------------


def require_node_identity(
    args: Any, env: Mapping[str, str] | None = None
) -> str:
    """dfc-node 启动必须有显式节点身份；启用 OS 执行器时还必须有 known_hosts。"""
    env = _env(env)
    node_id = str(getattr(args, "node_id", "") or env.get("DFC_NODE_ID", "")).strip()
    if not node_id:
        raise StartupGateError(
            "dfc-node 缺少节点身份：必须显式提供 --node-id 或 DFC_NODE_ID，拒绝启动"
        )
    if getattr(args, "execute_os_operations", False):
        known_hosts = str(
            getattr(args, "known_hosts", "") or env.get("DFC_KNOWN_HOSTS", "")
        ).strip()
        if not known_hosts:
            raise StartupGateError(
                "启用 --execute-os-operations 但未配置 known_hosts（--known-hosts 或 "
                "DFC_KNOWN_HOSTS），拒绝启动"
            )
    return node_id


# ---------------------------------------------------------------------------
# 8. 上传 staging 预算与专用目录
# ---------------------------------------------------------------------------


def _upload_budget_range() -> tuple[int, int, int, int]:
    """上传字节预算的闭区间：与运行期同一份常量，不在这里另抄一套数字。

    `dfc/services/node/upload.py` 的 `UPLOAD_BUDGET_RANGES` 是运行期准入判定用的那份
    （设计《部署与运维》§3.1 `:155-157`）。preflight 若各写一份，两处一旦漂移就会出现
    「能启动但每个上传都 503」或反之，所以统一从这里取。
    """
    from dfc.services.node import upload as upload_service

    staging_low, staging_high = upload_service.UPLOAD_BUDGET_RANGES[
        upload_service.UPLOAD_MAX_STAGING_BYTES_ENV
    ]
    max_low, max_high = upload_service.UPLOAD_BUDGET_RANGES[upload_service.UPLOAD_MAX_BYTES_ENV]
    return staging_low, staging_high, max_low, max_high


def _upload_max_bytes_env() -> str:
    """单文件上限的键名：同样取自运行期模块，避免两处字符串漂移。"""
    from dfc.services.node import upload as upload_service

    return upload_service.UPLOAD_MAX_BYTES_ENV


def check_upload_staging(
    path: str | Path | None = None,
    *,
    budget: int | None = None,
    disk_usage: Callable[[Path], Any] | None = None,
    suffix: str = "",
) -> tuple[str, int, int]:
    """校验专用暂存目录存在、可写、剩余空间 >= 预算；否则拒绝启动。

    不再回落到系统临时目录：`DFC_NODE_UPLOAD_STAGING_DIR` 缺失即失败。
    """
    raw = str(path if path is not None else config.deploy_env(UPLOAD_STAGING_ENV) or "").strip()
    if not raw:
        raise StartupGateError(
            f"未配置 {UPLOAD_STAGING_ENV}：上传暂存必须是专用目录，"
            "禁止回落到系统临时目录，拒绝启动"
        )
    directory = Path(raw).expanduser()
    if not directory.is_absolute():
        raise StartupGateError(f"{UPLOAD_STAGING_ENV} 必须是绝对路径：{raw}")
    try:
        if not directory.exists():
            raise StartupGateError(f"上传暂存目录不存在：{directory}")
        if not directory.is_dir():
            raise StartupGateError(f"上传暂存路径不是目录：{directory}")
    except StartupGateError:
        raise
    except OSError as exc:
        raise StartupGateError(f"上传暂存目录不可访问：{directory}（{exc}）") from exc

    fallback = (Path(tempfile.gettempdir()) / "dfc-upload").resolve()
    if directory.resolve() == fallback:
        raise StartupGateError(
            f"上传暂存目录不得是系统临时目录回落位置：{directory}；请配置专用目录"
        )

    if budget is None:
        raw_budget = str(config.deploy_env(UPLOAD_MAX_STAGING_BYTES_ENV) or "").strip()
        if not raw_budget:
            raise StartupGateError(f"未配置 {UPLOAD_MAX_STAGING_BYTES_ENV}：无法校验暂存预算")
        try:
            budget = int(raw_budget)
        except ValueError as exc:
            raise StartupGateError(
                f"{UPLOAD_MAX_STAGING_BYTES_ENV} 必须是整数：{raw_budget!r}"
            ) from exc
    low, high, max_low, max_high = _upload_budget_range()
    if budget < low or budget > high:
        raise StartupGateError(
            f"{UPLOAD_MAX_STAGING_BYTES_ENV} 必须在 {low}..{high} 之间（收到 {budget}）："
            "越界不接受就近夹取，请按《部署与运维》§3.1 改正后重启"
        )
    # 交叉校验 `staging >= MAX_BYTES`（同表 `:156`）；MAX_BYTES 在本角色未配置时留给
    # 运行期 fail closed（503），不在这里替它编一个默认值。
    raw_max = str(config.deploy_env(_upload_max_bytes_env()) or "").strip()
    if raw_max:
        try:
            max_bytes = int(raw_max)
        except ValueError as exc:
            raise StartupGateError(f"{_upload_max_bytes_env()} 必须是整数：{raw_max!r}") from exc
        if max_bytes < max_low or max_bytes > max_high:
            raise StartupGateError(
                f"{_upload_max_bytes_env()} 必须在 {max_low}..{max_high} 之间（收到 {max_bytes}）："
                "越界不接受就近夹取，请按《部署与运维》§3.1 改正后重启"
            )
        if budget < max_bytes:
            raise StartupGateError(
                f"上传暂存预算（{budget}B）必须不小于单文件上限 {_upload_max_bytes_env()}"
                f"（{max_bytes}B）：暂存额度装不下一个满额文件"
            )

    probe = directory / f".dfc-staging-gate-{os.getpid()}{suffix}"
    try:
        probe.write_bytes(b"")
        probe.unlink()
    except OSError as exc:
        raise StartupGateError(f"上传暂存目录不可写：{directory}（{exc}）") from exc

    try:
        usage = (disk_usage or shutil.disk_usage)(directory)
    except OSError as exc:
        raise StartupGateError(f"读取上传暂存目录磁盘空间失败：{directory}（{exc}）") from exc
    if int(usage.free) < budget:
        raise StartupGateError(
            f"上传暂存剩余空间不足：free={int(usage.free)}B < budget={budget}B（{directory}）"
        )
    log.info("上传暂存目录就绪：%s（free=%dB，budget=%dB）", directory, usage.free, budget)
    return str(directory), int(budget), int(usage.free)


# ---------------------------------------------------------------------------
# 9. 最小 secret 分发
# ---------------------------------------------------------------------------


def check_role_secrets(
    role: str,
    *,
    env: Mapping[str, str] | None = None,
    production: bool | None = None,
    log_: Any = None,
) -> dict[str, Any]:
    """校验角色只拿到所需 secret：缺失拒启；多余 secret 明确告警/拒绝。

    monitor 允许持有最小权限 ``DFC_DB_DSN``（来自自己的角色 env 文件），
    但拒绝 ``DFC_SECRET_KEY`` 等业务主密钥——它会把环境继承给四个控制子进程。
    其它角色缺 secret 拒启，多余 secret 记 warning 并给出明确失败策略。
    """
    env = _env(env)
    logger = log_ if log_ is not None else log
    if role not in REQUIRED_SECRETS:
        raise StartupGateError(f"未知启动角色：{role}")
    prod = is_production(env) if production is None else bool(production)

    required = list(REQUIRED_SECRETS[role])
    if not prod:
        # 开发态仍要求 DSN；密钥只在生产强制（空库开发态可无密钥）。
        required = [name for name in required if name != "DFC_SECRET_KEY"]
    missing = [name for name in required if not str(env.get(name, "")).strip()]
    if missing:
        raise StartupGateError(
            f"{role} 缺少必需的 secret：{'、'.join(missing)}，拒绝启动"
        )

    if role == "monitor":
        leaked = [
            name
            for name in BUSINESS_SECRETS
            if name not in MONITOR_ALLOWED_SECRETS and str(env.get(name, "")).strip()
        ]
        if leaked:
            raise StartupGateError(
                "monitor 不允许携带业务 secret，拒绝启动："
                + "、".join(leaked)
            )
        return {"role": role, "missing": [], "extra": [], "action": "reject_extra"}

    allowed = set(required) | {"DFC_SECRET_KEY_OLD", "DFC_LOG_FORMAT", "DFC_ENV"}
    extra = [name for name in BUSINESS_SECRETS if str(env.get(name, "")).strip() and name not in allowed]
    if extra:
        logger.warning(
            "%s 环境含非本角色必需的 secret：%s；策略=告警不拒启（最小分发仍需部署侧收敛）",
            role,
            "、".join(extra),
        )
    return {"role": role, "missing": [], "extra": extra, "action": "warn_extra"}
