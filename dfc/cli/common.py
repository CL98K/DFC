"""五个常驻进程共用的入口骨架（§2.2 进程表、§2.4 依赖方向与输出约定）。

为什么单列一层：五个进程的差别只在「干什么活」，而参数、结构化日志、退出码、
信号处理必须完全一致——否则运维要为五个进程写五套脚本；更实际的原因是，
一个进程优雅退出、另一个不退出，systemd 在 `TimeoutStopSec=30` 之后一律
SIGKILL（`deploy/systemd/dfc-api.service`），在跑的 step 就会被动变成 `lost`。

输出纪律（§2.4）：**stdout 只放结构化事件**（`emit()`），日志一律走 stderr 与
`logs/<service>.log`。采集侧按行读 JSON，不需要正则。

退出码沿用 `dfc/app.py` 的既有约定：配置错 2、迁移/schema 错 1。本层再细分
DB 不可达 3、租约被抢 4，让 `Restart=` 与运维脚本能区分故障面，而不是一律
`exit 1`。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import logging.handlers
import os
import signal
import socket
import sys
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable, Sequence

from dfc import config
from dfc.common import logging as logconf
from dfc.common import tempdir
from dfc.common import timeutil
from dfc.services.system import control_log
from dfc.services.system import self_status
from dfc.services.system.service_log import CONTROL_COMPONENTS as _CONTROL_LOG_COMPONENTS
from dfc.store.pg import Database

#: 退出码（`0`/`1`/`2` 与 `dfc/app.py` 保持一致）
EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 2
EXIT_DB = 3
EXIT_LEASE = 4

DSN_ENV = "DFC_DB_DSN"
#: 口径统一在 `dfc/common/logging.py`；别名保留是为了不打断既有引用。
LOG_MAX_BYTES = logconf.DEFAULT_MAX_BYTES
LOG_BACKUP_COUNT = logconf.BACKUP_COUNT

log = logging.getLogger("dfc.cli")

#: 旧名字：JSON formatter 已迁到 `dfc.common.logging.JsonLogFormatter`。
JsonFormatter = logconf.JsonLogFormatter


def _stamp() -> str:
    """`%Y-%m-%d %H:%M:%S`（与 `dfc/common/timeutil.fmt()` 同形）。"""
    return datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")


def emit(event: str, **fields: Any) -> None:
    """向 stdout 写一条结构化事件（§2.4：stdout 只有结构化事件）。"""
    payload = {"ts": _stamp(), "event": event}
    payload.update({str(k): v for k, v in fields.items()})
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()


def event_log(level: int, event: str, msg: str, **fields: Any) -> None:
    """带 `event` 字段的日志，便于按事件名聚合（不解析自然语言）。"""
    log.log(level, msg, extra={"event": event, "fields": fields})


def setup_logging(service: str, level: str = "INFO") -> None:
    """控制台（stderr）+ `logs/<service>.log`；格式/轮转/脱敏见 `dfc/common/logging.py`。

    文件恒为单行 JSON（`ts`/`level`/`logger`/`message` + `role=<service>` 等身份字段），
    控制台默认文本、`DFC_LOG_FORMAT=json` 或 `DFC_ENV=production` 时转 JSON；
    轮转按日 + `DFC_LOG_MAX_BYTES` 容量兜底。
    """
    logconf.configure(
        level,
        role=service,
        file_path=logconf.log_directory(config.LOG_DIR) / f"{service}.log",
    )


def add_dsn_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--dsn",
        default="",
        help=f"数据库连接串；缺省读环境变量 {DSN_ENV}",
    )
    parser.add_argument("--log-level", default="INFO", help="日志级别（默认 INFO）")


def add_run_args(
    parser: argparse.ArgumentParser,
    *,
    interval: float,
    interval_help: str,
) -> None:
    parser.add_argument("--interval", type=float, default=interval, help=interval_help)
    parser.add_argument(
        "--once",
        action="store_true",
        help="只跑一轮就退出（用于部署自检与测试）",
    )


def resolve_dsn(args: argparse.Namespace) -> str:
    """优先 `--dsn`，否则走 `config.require_dsn()`（缺失时抛可读的 ConfigError）。"""
    raw = str(getattr(args, "dsn", "") or "").strip()
    if raw:
        return raw
    return config.require_dsn()


def instance_id(role: str) -> str:
    """进程实例标识：`主机:pid`，租约与 step 归属都靠它区分（§6.3）。"""
    return f"{role}@{socket.gethostname()}:{__import__('os').getpid()}"


def configure_event_loop() -> None:
    """Windows 上必须切到 `SelectorEventLoop`。

    与 `dfc/app.py::_configure_event_loop` 同样处理，但这里是私有函数不能导入；
    psycopg 异步连接在 `ProactorEventLoop` 上根本建不起来（§6.2 运行期）。
    """
    if sys.platform != "win32":
        return
    policy = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if policy is not None:
        asyncio.set_event_loop_policy(policy())


class Shutdown:
    """终止意图：SIGINT/SIGTERM 只置位，真正的收尾由主循环自己决定（§2.4 优雅退出）。"""

    def __init__(self) -> None:
        self._event = asyncio.Event()
        self.signame = ""
        self.count = 0

    @property
    def requested(self) -> bool:
        return self._event.is_set()

    @property
    def event(self) -> asyncio.Event:
        return self._event

    def request(self, signame: str, *, loop: asyncio.AbstractEventLoop | None = None) -> None:
        self.count += 1
        self.signame = signame
        target = loop
        if target is None:
            try:
                target = asyncio.get_running_loop()
            except RuntimeError:
                target = None
        if target is not None:
            # 信号处理函数可能在非 loop 线程被调用，必须走线程安全的入口
            target.call_soon_threadsafe(self._event.set)
        else:
            self._event.set()


def install_signal_handlers(shutdown: Shutdown, *, loop: asyncio.AbstractEventLoop | None = None) -> None:
    """注册 SIGINT/SIGTERM。

    Windows 不支持 `loop.add_signal_handler`，统一用 `signal.signal`；两次信号
    只记录次数，不立即 `sys.exit`，避免把已提交的块回滚掉（§6.2 优雅退出）。
    """

    def _handle(signum: int, _frame: Any) -> None:
        name = signal.Signals(signum).name
        shutdown.request(name, loop=loop)
        log.info("收到 %s，准备停止（再来一次信号不做额外动作）", name)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handle)
        except (ValueError, OSError):  # 非主线程或平台不支持时跳过
            log.warning("无法注册信号 %s，只能依赖父进程终止", sig)


async def sleep_or_stop(shutdown: Shutdown, seconds: float) -> bool:
    """睡到时间或被要求停止；返回 True 表示该停了。"""
    if seconds <= 0:
        return shutdown.requested
    try:
        await asyncio.wait_for(shutdown.event.wait(), timeout=float(seconds))
    except asyncio.TimeoutError:
        return False
    return True


async def open_database(dsn: str, *, role: str, min_size: int = 1, max_size: int = 2) -> Database:
    """按角色开独立小池（§10.2：执行面/配置面不共用池，resource/node 各 2）。"""
    db = Database(dsn, name=f"dfc-{role}", min_size=min_size, max_size=max_size)
    await db.open()
    return db


def launch(
    *,
    service: str,
    build_parser: Callable[[], argparse.ArgumentParser],
    service_main: Callable[[argparse.Namespace, str, Shutdown], Awaitable[None]],
    argv: Sequence[str] | None = None,
    extra_handlers: Sequence[tuple[type[BaseException], int]] = (),
    role: str | None = None,
    preflight: Callable[[argparse.Namespace], None] | None = None,
    self_report: bool = False,
) -> int:
    """统一的入口骨架：解析 → 日志 → 配置校验 → 门禁 → 信号 → 跑 → 收敛退出码。

    `role` 触发 `dfc.cli.preflight.check_role_secrets`（缺 secret 拒启）；
    `self_report` 让本进程按 `dfc.services.system.self_status` 的合同自报组件状态
    （`dfc_component_status` 一行：alive/ready + instance_id，关闭写 exited）。它只
    自报**自己**，不探测其它角色；与 `dfc.app` 给 `dfc-api` 接线的方式一致。
    `preflight` 给角色特有门禁（如 node 的节点身份、上传暂存目录）。
    缺 `DFC_DB_DSN` 之类配置错误只打一行可读错误并返回 2，绝不抛 traceback：
    运维要看得懂，而不是拿一屏栈去猜（任务书 §5 第 6 步）。
    """
    # 与 `dfc.app.main` 同口径：五个常驻进程的临时文件都属于项目产物
    parser = build_parser()
    tempdir.configure()
    args = parser.parse_args(argv)
    try:
        # `DFC_ENV` 闭集先于日志/门禁校验：拼错的环境不得静默当 production
        # 或误判 dev/test（重建闸门只看闭集）。
        config.environment()
        setup_logging(service, getattr(args, "log_level", "INFO"))
        dsn = resolve_dsn(args)
        if role is not None:
            from dfc.cli import preflight as startup_gate

            # DSN 既可以来自环境变量也可以来自 `--dsn`：门禁必须校验**已解析**的
            # 连接串，否则 `--dsn` 明明给了、门禁仍报 DFC_DB_DSN 缺失而拒启。
            startup_gate.check_role_secrets(
                role, env={**os.environ, "DFC_DB_DSN": dsn}
            )
        if preflight is not None:
            preflight(args)
    except config.ConfigError as exc:
        # 日志还没建起来时也要能看到消息，所以先写 stderr
        sys.stderr.write(f"配置错误：{exc}\n")
        sys.stderr.flush()
        return EXIT_CONFIG

    configure_event_loop()
    shutdown = Shutdown()
    install_signal_handlers(shutdown)

    # 组件自报（契约 §9.17.4）：`self_status` 的合同本来就是「每个角色进程自报
    # 自己」，但此前只有 `dfc.app` 给 `dfc-api` 接过线；`scheduler`/`resource`/
    # `node` 真跑起来，系统状态页仍然是「无心跳」——那不是页面说对了，而是写入
    # 方缺失。这里补上：独立 1 连接小池（不与角色业务池互相拖累），关闭写 exited。
    # 只自报自己，不探测其它角色，也不改变任何角色的业务语义。
    reporter: self_status.SelfStatusReporter | None = None
    status_db: Database | None = None

    async def _runner() -> None:
        nonlocal reporter, status_db
        if self_report:
            status_db = await open_database(dsn, role="selfstatus", min_size=1, max_size=1)
            reporter = self_status.SelfStatusReporter(
                status_db,
                service,
                probe=self_status.db_probe_for(status_db),
            )
            reporter.start()
        try:
            await service_main(args, dsn, shutdown)
        finally:
            if reporter is not None:
                # 先停心跳再写 exited，避免退出事实被下一拍 alive 覆盖。
                await reporter.stop()
                reporter = None
            if status_db is not None:
                await status_db.close()
                status_db = None

    log.info(
        "%s 启动：dsn=%s interval=%s once=%s",
        service,
        _mask_dsn(dsn),
        getattr(args, "interval", "-"),
        getattr(args, "once", False),
    )
    # 控制面日志接入（契约 §9.17.3 console 来源）：launch 覆盖 scheduler /
    # resource / node 三个常驻服务；实例串与 `self_status.instance_id` 同形，
    # 页面按 component + instance_id 精确匹配。finally 卸载时做最终 flush。
    #
    # 门禁：只有 CONTROL_COMPONENTS 里的控制面服务才建 sink。worker/report 等
    # 节点组件也走 launch()，但它们不是控制面托管组件，服务端会以
    # `bad_param name='component'` 拒收——旧代码无条件建 sink，导致 worker 每
    # 0.5s 重试刷 400（docs/impl/文档与实现差异.md「缺口 D」）。
    sink = None
    if service in _CONTROL_LOG_COMPONENTS:
        sink = control_log.start_control_log_sink(
            component=service,
            instance_id=instance_id(role or service.removeprefix("dfc-")),
        )
    try:
        asyncio.run(_runner())
    except KeyboardInterrupt:  # 第二条 Ctrl+C 走这里
        log.info("收到中断，%s 已停止", service)
    except config.ConfigError as exc:
        event_log(logging.ERROR, "config_error", f"配置错误：{exc}")
        return EXIT_CONFIG
    except LeaseHeldError as exc:
        # 待命语义（§6.3）：另一个存活实例持有租约，本实例按退出码 4 交给 supervisor
        # 重拉即可，不是故障。单行、不打栈——历史上它会落到未知异常的 `log.exception`
        # （scheduler/worker 的 `extra_handlers` 只登记了 supervisor 的 `LeaseHeld`），
        # 把正常的待命状态写成 ERROR + 完整 Traceback（巡检 P-04）。这里先于通用分支
        # 判断，resource/node/backup 也已登记 `LeaseHeldError`，同样统一为 INFO 单行。
        event_log(logging.INFO, "lease_held", f"{service} 待命：{exc}")
        return EXIT_LEASE
    except Exception as exc:  # noqa: BLE001 - 逐类判断，未知异常必须留栈
        for exc_type, code in extra_handlers:
            if isinstance(exc, exc_type):
                event_log(logging.ERROR, "service_error", f"{service} 失败：{exc}")
                return code
        _db_unreachable = getattr(__import__("psycopg"), "OperationalError", ())
        if _db_unreachable and isinstance(exc, _db_unreachable):
            event_log(logging.ERROR, "db_unreachable", f"数据库不可达：{exc}")
            return EXIT_DB
        log.exception("%s 异常退出", service)
        return EXIT_FAILURE
    finally:
        # 正常退出、配置错、DB 不可达都要走这里：最后的日志行也要落进 spool。
        if sink is not None:
            sink.stop()
    log.info("%s 已正常退出", service)
    return EXIT_OK


# --------------------------------------------------------------------------
# 角色租约（§6.3：单主 + 单调 epoch + 旧代际拒收）
# --------------------------------------------------------------------------
#: 默认租约时长（秒）。控制面单主角色（含 `dfc-node` 的报告接收与状态协调）靠
#: 租约续期维持主权，租约必须显著长于一次续期抖动才能避免误丢主权；同时要短于
#: 节点失联判定阈值（180 秒，架构 §2.2），这样旧实例停摆后新实例能及时接管。
#: 90 秒 = 一个半的失联阈值半程，既耐抖动又能在一个失联窗口内完成接管。
DEFAULT_LEASE_SECONDS = 90.0


class LeaseHeldError(RuntimeError):
    """租约被另一个存活实例持有。映射到退出码 4，让 systemd 与运维能区分。"""

    def __init__(self, role: str, scope: str) -> None:
        super().__init__(f"租约 {role}/{scope} 被其它实例持有，本实例转为待命")
        self.role = role
        self.scope = scope


def _lease_until(ttl_seconds: float) -> Any:
    """租约到期时刻。

    `dfc_role_lease.lease_until` 是 TIMESTAMPTZ 列，必须写带时区的 datetime
    （写 `timeutil.fmt()` 的时间串会 `DatatypeMismatch`）；`dfc.common.timeutil`
    没有 `shift_seconds`，直接加 `timedelta` 即可。
    """
    return timeutil.utcnow() + timedelta(seconds=float(ttl_seconds))


async def acquire_role_lease(
    db: Database,
    *,
    role: str,
    scope: str,
    owner_instance_id: str,
    ttl_seconds: float = DEFAULT_LEASE_SECONDS,
) -> int:
    """抢/续角色租约，返回当前 epoch。

    同一 owner 续租 **不涨** epoch（涨了会把自己正在跑的活的旧事件全判成过期）；
    换 owner 才 +1，且旧 owner 之后的所有写入都会被 `WHERE epoch=` 挡掉（§6.3）。
    """
    now = timeutil.utcnow()
    until = _lease_until(ttl_seconds)
    async with db.transaction() as conn:
        cur = await conn.execute(
            "INSERT INTO dfc_role_lease (role, scope, owner_instance_id, epoch, lease_until)"
            " VALUES (%s, %s, %s, 1, %s)"
            " ON CONFLICT (role, scope) DO UPDATE SET"
            "   owner_instance_id = EXCLUDED.owner_instance_id,"
            "   epoch = dfc_role_lease.epoch +"
            "           CASE WHEN dfc_role_lease.owner_instance_id = EXCLUDED.owner_instance_id"
            "                THEN 0 ELSE 1 END,"
            "   lease_until = EXCLUDED.lease_until"
            " WHERE dfc_role_lease.lease_until < %s"
            "    OR dfc_role_lease.owner_instance_id = EXCLUDED.owner_instance_id"
            " RETURNING epoch",
            (role, scope, owner_instance_id, until, now),
        )
        row = await cur.fetchone()
    if row is None:
        raise LeaseHeldError(role, scope)
    return int(row["epoch"])


async def renew_role_lease(
    db: Database,
    *,
    role: str,
    scope: str,
    owner_instance_id: str,
    epoch: int,
    ttl_seconds: float = DEFAULT_LEASE_SECONDS,
) -> bool:
    """续租；返回 False 表示自己已被接管，调用方必须停手。"""
    until = _lease_until(ttl_seconds)
    changed = await db.execute(
        "UPDATE dfc_role_lease SET lease_until = %s"
        " WHERE role = %s AND scope = %s AND owner_instance_id = %s AND epoch = %s",
        (until, role, scope, owner_instance_id, int(epoch)),
    )
    return bool(changed)


async def release_role_lease(
    db: Database, *, role: str, scope: str, owner_instance_id: str, epoch: int
) -> None:
    """主动让位：**只作废租期，不删行**。

    删行会让下一个 owner 的 epoch 从 1 重新开始，旧代际的写入就能通过围栏——那正是
    §6.3 要防的事。所以这里只把 `lease_until` 置到过去，让下一任走 ON CONFLICT 分支拿
    epoch+1。
    """
    await db.execute(
        "UPDATE dfc_role_lease SET lease_until = %s"
        " WHERE role = %s AND scope = %s AND owner_instance_id = %s AND epoch = %s",
        (timeutil.utcnow(), role, scope, owner_instance_id, int(epoch)),
    )


#: 续期周期 = TTL / 3（`部署与运维.md:255`：周期不大于当前 TTL 的三分之一）
LEASE_RENEW_DIVISOR = 3.0


def lease_renew_interval(
    ttl_seconds: float = DEFAULT_LEASE_SECONDS, *, override: float | None = None
) -> float:
    """独立续期任务的有界周期（秒）：默认 `TTL / 3`，允许更短但不允许更长。"""
    limit = float(ttl_seconds) / LEASE_RENEW_DIVISOR
    if override is None:
        return max(0.05, limit)
    return max(0.05, min(float(override), limit))


class LeaseLostError(LeaseHeldError):
    """续期失败或已被接管：调用方必须**停止受理新工作**（§6.3、部署与运维 §7.2）。

    继承 `LeaseHeldError` 是为了复用既有的退出码 4 映射（`launch(extra_handlers=...)`），
    不需要各进程再登记一个新处理器；语义上「不再持有主权」与「抢不到」对 systemd
    是同一类故障面。
    """

    def __init__(self, role: str, scope: str, *, reason: str = "renew_failed") -> None:
        super().__init__(role, scope)
        self.reason = reason
        self.args = (
            f"租约 {role}/{scope} 已不可续（{reason}），本实例停止受理新工作",
        )


class LeaseKeeper:
    """角色租约的**独立有界续期任务**（台账 67、`部署与运维.md:255`）。

    为什么必须是独立任务：续租若挂在业务循环尾部，就会随业务周期一起漂出 TTL。
    实测口径：resource 的 `--interval` 默认 300 秒、node 扫描 30 秒、scheduler 的每小时
    保留期清理都会把「回合尾续租」拖到 90 秒 TTL 之外——这正是台账 67 记录的
    「worker/monitor 存活不能替代 monitor 独立续租、60 秒只是缓解」的同一类问题。
    这里按固定周期（默认 TTL/3）在独立 asyncio 任务里续租，业务阻塞多久都不影响。

    失败语义（fail closed）：续租返回 False（已被接管）或抛异常（PG 延迟/断连，结果
    unknown）都立即置 `lost`、停止续租、记一条 `lease_lost` 事件；调用方在每个新业务
    单元前调 `require_held()`, `lost` 后不再受理新工作。**不删行、不代他人续租、不假装
    释放**：旧在途工作仍按 fencing 与事务保护，UNKNOWN 由既有对账处理。
    """

    def __init__(
        self,
        db: Database,
        *,
        role: str,
        scope: str,
        owner_instance_id: str,
        epoch: int,
        ttl_seconds: float = DEFAULT_LEASE_SECONDS,
        interval: float | None = None,
    ) -> None:
        self.db = db
        self.role = role
        self.scope = scope
        self.owner_instance_id = owner_instance_id
        self.epoch = int(epoch)
        self.ttl_seconds = float(ttl_seconds)
        self.interval = lease_renew_interval(self.ttl_seconds, override=interval)
        self.renewals = 0
        self.failures = 0
        self.last_success_at: datetime | None = None
        self._lost_reason: str | None = None
        self._task: asyncio.Task[None] | None = None

    # ---- 状态 ----------------------------------------------------------
    @property
    def lost(self) -> bool:
        """True 表示已不可续（被接管或续期失败），不得再受理新工作。"""
        return self._lost_reason is not None

    @property
    def lost_reason(self) -> str | None:
        return self._lost_reason

    def _mark_lost(self, reason: str) -> None:
        if self._lost_reason is None:
            self._lost_reason = reason
            emit(
                "lease_lost",
                role=self.role,
                scope=self.scope,
                owner_instance_id=self.owner_instance_id,
                epoch=self.epoch,
                reason=reason,
                renewals=self.renewals,
                failures=self.failures,
            )

    def require_held(self) -> None:
        """新的业务单元开工前的自检；已失租则抛 `LeaseLostError`（映射退出码 4）。"""
        if self.lost:
            raise LeaseLostError(self.role, self.scope, reason=self._lost_reason or "renew_failed")

    # ---- 续期 ----------------------------------------------------------
    async def renew_once(self) -> bool:
        """续一次；返回是否仍持有。失败/异常都把 keeper 置为已失租（不重试）。"""
        try:
            ok = await renew_role_lease(
                self.db,
                role=self.role,
                scope=self.scope,
                owner_instance_id=self.owner_instance_id,
                epoch=self.epoch,
                ttl_seconds=self.ttl_seconds,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - 结果 unknown 一律按失租处理
            self.failures += 1
            self._mark_lost(f"renew_error:{type(exc).__name__}")
            return False
        if not ok:
            self._mark_lost("taken_over")
            return False
        self.renewals += 1
        self.last_success_at = timeutil.utcnow()
        return True

    async def _loop(self) -> None:
        # 周期固定为 TTL/3：与业务节奏无关，这是「独立有界」的实质。
        while not self.lost:
            await asyncio.sleep(self.interval)
            if self.lost:
                return
            if not await self.renew_once():
                return

    async def start(self) -> None:
        """启动续期任务（幂等；`lost` 或已启动时不动）。"""
        if self.lost or (self._task is not None and not self._task.done()):
            return
        self._task = asyncio.create_task(self._loop(), name=f"lease-{self.role}")

    async def stop(self) -> None:
        """停续期任务（只停任务，不释放租约：释放由调用方按原 owner/epoch 做）。"""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    async def __aenter__(self) -> "LeaseKeeper":
        await self.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.stop()


def _mask_dsn(dsn: str) -> str:
    """日志里不出现口令（§3.4.1：凭据不进日志）。"""
    if "@" not in dsn:
        return dsn
    head, tail = dsn.split("@", 1)
    if "://" in head:
        scheme, _rest = head.split("://", 1)
        return f"{scheme}://***@{tail}"
    return f"***@{tail}"
