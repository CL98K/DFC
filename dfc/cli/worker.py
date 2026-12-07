"""`dfc-worker` 进程入口：每台执行机一个父进程（`docs/design/数织云DFC架构设计.md:112-133`）。

三种执行角色（源/变换/汇）共用这一个二进制，靠计划内容区分；父进程持连接池、
租约与 IPC，**子进程不直连元数据库**（§2.2），所以这里的职责只有三件：

1. 抢 `dfc_role_lease(role='worker', scope=<node_id>)`——同一节点只能有一个父进程，
   抢不到就退出码 4 交给 systemd 待命，绝不两个父进程同时拉子进程（§6.3）；
2. 找到要跑的 **冻结 step 计划**并交给 `WorkerSupervisor.run_step()`；
3. 把结果以结构化事件写到 stdout（§2.4：stdout 只有事件，日志走 stderr）。

计划从哪来：本机没有「transform/sink 计划表」（DDL 里只有源侧的 `dfc_source_plan`），
调度器派工时把计划写成 JSON 文件（格式见 `dfc.runtime.worker.dispatch.PLAN_FORMAT`），
本进程按 `--plan FILE` 或 `--plan-dir DIR` 消费。这一层差异已列入交付报告的
「需要 Lead 处理」，等 `dfc_step_plan` 落地后只需换掉取计划这一段。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from pathlib import Path
from typing import Sequence

from dfc import config
from dfc.cli import common
from dfc.runtime import assembly as runtime_assembly
from dfc.runtime import ports as runtime_ports
from dfc.runtime.worker import dispatch, placement
from dfc.runtime.worker.supervisor import LeaseHeld, WorkerSupervisor
from dfc.runtime.transport import factory as bus_factory
from dfc.runtime.transport.protocol import TransportError

SERVICE = "dfc-worker"
DEFAULT_INTERVAL = 2.0
DEFAULT_BATCH = 8

log = logging.getLogger("dfc.cli.worker")


def default_plan_dir(node_id: str | None = None) -> Path:
    """默认计划目录：`data/plans[/<node_id>]`，与 `ReadWritePaths=/opt/dfc/data` 对齐。

    为什么要按节点分子目录：`dispatch.discover_plans` 只看一层（不递归），而多台
    执行机可能共用一个 `DATA_DIR`；编排侧（`worker/placement.py::node_plan_dir`）
    也是同一个口径，两边必须一致，否则计划写下去没人捡。
    """
    root = config.DATA_DIR / "plans"
    return root / placement.safe_node_dirname(node_id) if node_id else root


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-worker",
        description="执行机父进程：按计划拉起 step 子进程，子进程不连元数据库（§2.2）",
    )
    common.add_dsn_args(parser)
    common.add_run_args(
        parser, interval=DEFAULT_INTERVAL, interval_help="计划目录轮询间隔（秒）"
    )
    parser.add_argument(
        "--plan",
        action="append",
        default=[],
        metavar="FILE",
        help="要执行的一个冻结 step 计划 JSON（可重复给出）",
    )
    parser.add_argument(
        "--plan-dir",
        default=None,
        metavar="DIR",
        help=f"计划目录；默认 {default_plan_dir()}/<node_id>",
    )
    parser.add_argument(
        "--node-id",
        default=None,
        metavar="ID",
        help="节点 id（租约 scope 与 dfc_node.id 用同一个值）；默认 <host>:<pid>",
    )
    parser.add_argument(
        "--batch", type=int, default=DEFAULT_BATCH, metavar="N", help="一轮最多取几个计划"
    )
    return parser


async def _run_file(
    supervisor: WorkerSupervisor,
    path: Path,
    *,
    worker: str,
    ports: runtime_ports.RuntimePorts,
) -> None:
    """跑一个计划文件；结果一律落成 stdout 事件，失败也继续跑下一个（§6.4 不整机连坐）。"""
    try:
        plan = dispatch.load_plan(path)
    except dispatch.PlanError as exc:
        common.emit("plan_rejected", plan=str(path), kind=exc.kind, detail=str(exc))
        dispatch.archive_plan(path, path.parent, ok=False)
        return

    # 计划文件里没有口令（§3.4.1 凭据不落盘），父进程持 PG 连接与 keyring 现解后注入；
    # 子进程只从 IPC 拿到补好的计划，自己不连元数据库（§2.2）。
    try:
        await placement.attach_credentials(
            supervisor.db, plan, keyring=config.load_keyring(), ports=ports
        )
    except placement.PlacementError as exc:
        common.emit("plan_rejected", plan=str(path), kind=exc.kind, detail=str(exc))
        dispatch.archive_plan(path, path.parent, ok=False)
        return

    started = time.perf_counter()
    common.emit(
        "step_started",
        execution_id=plan.execution_id,
        step_id=plan.step_id,
        epoch=plan.epoch,
        stage=plan.stage,
        plan=str(path),
    )
    try:
        outcome = await supervisor.run_step(plan, finalize=True)
    except Exception as exc:  # noqa: BLE001 - 父进程不能因为一个计划崩掉
        detail = f"{type(exc).__name__}: {exc}"
        log.exception("计划执行失败：%s", path)
        common.emit(
            "step_failed",
            execution_id=plan.execution_id,
            step_id=plan.step_id,
            epoch=plan.epoch,
            kind=getattr(exc, "kind", "supervisor_error"),
            detail=detail,
        )
        dispatch.archive_plan(path, path.parent, ok=False)
        return

    common.emit(
        "step_done",
        execution_id=outcome.execution_id,
        step_id=outcome.step_id,
        epoch=outcome.epoch,
        status=outcome.status,
        blocks_in=outcome.blocks_in,
        blocks_out=outcome.blocks_out,
        rows=outcome.rows,
        bytes_out=outcome.bytes_out,
        elapsed_ms=outcome.elapsed_ms,
        fail_kind=outcome.fail_kind,
        fail_reason=outcome.fail_reason,
        child_pid=outcome.child_pid,
        child_exitcode=outcome.child_exitcode,
        persisted=outcome.persisted,
        took_ms=int((time.perf_counter() - started) * 1000),
        worker=worker,
    )
    dispatch.archive_plan(path, path.parent, ok=outcome.ok)


async def _drain(
    supervisor: WorkerSupervisor,
    directory: Path,
    *,
    limit: int,
    worker: str,
    shutdown: common.Shutdown,
    ports: runtime_ports.RuntimePorts,
) -> int:
    plans = dispatch.discover_plans(directory, limit=limit)
    for path in plans:
        if shutdown.requested:
            break
        await _run_file(supervisor, path, worker=worker, ports=ports)
    return len(plans)


async def _serve(
    args: argparse.Namespace, dsn: str, shutdown: common.Shutdown
) -> None:
    node_id = args.node_id or common.instance_id("worker")

    # D1：生产执行面必须经数据总线。`DFC_BUS` 没被显式配置就拒绝启动——生产角色不许
    # 静默退化成 LocalBus，也不许回到「落库即已发布」（`docs/design/可观测性.md:162`、
    # `docs/design/接口契约.md:1279`）。走 EXIT_CONFIG(2)，与其它配置错误一致。
    try:
        bus_factory.bus_kind(require=True)
    except TransportError as exc:
        common.emit(
            "bus_not_configured",
            node_id=node_id,
            kind=exc.kind,
            detail=exc.message,
        )
        raise config.ConfigError(exc.message) from exc
    db = await common.open_database(dsn, role="worker")
    ports = runtime_assembly.runtime_ports_from_services()
    supervisor = WorkerSupervisor(
        db, dsn, node_id=node_id, require_bus=True, ports=ports
    )
    try:
        epoch = await supervisor.acquire_lease()
        common.emit(
            "worker_ready",
            node_id=node_id,
            epoch=epoch,
            lease_scope=supervisor.lease_scope,
            interval=args.interval,
            once=bool(args.once),
            plan_dir=str(args.plan_dir or default_plan_dir(node_id)),
        )

        # 显式给的计划文件：逐个跑完即可，不一定进入轮询
        for raw in args.plan:
            if shutdown.requested:
                break
            await _run_file(supervisor, Path(raw), worker=node_id, ports=ports)

        directory = Path(args.plan_dir) if args.plan_dir else default_plan_dir(node_id)
        if args.plan_dir or not args.plan:
            if not args.once:
                directory.mkdir(parents=True, exist_ok=True)
            idle = 0
            while not shutdown.requested:
                handled = await _drain(
                    supervisor,
                    directory,
                    limit=max(1, int(args.batch)),
                    worker=node_id,
                    shutdown=shutdown,
                    ports=ports,
                )
                if handled == 0 and args.once:
                    break
                if handled == 0:
                    idle += 1
                    if idle % 30 == 1:
                        # 空闲也要续租，否则 90s 后主权被别处抢走而自己不知道
                        common.emit(
                            "worker_idle",
                            node_id=node_id,
                            plan_dir=str(directory),
                            idle_rounds=idle,
                        )
                else:
                    idle = 0
                renewed = await supervisor.renew_lease()
                if not renewed:
                    # 被接管：先放弃，重新抢；抢不到就走 LeaseHeld → 退出码 4（§6.3）
                    epoch = await supervisor.acquire_lease()
                    common.emit("worker_lease_reacquired", node_id=node_id, epoch=epoch)
                if args.once:
                    break
                await common.sleep_or_stop(shutdown, float(args.interval))
    finally:
        await supervisor.close_bus()
        await supervisor.release_lease()
        await db.close()
        common.emit("worker_stopped", node_id=node_id)


def main(argv: Sequence[str] | None = None) -> int:
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        extra_handlers=((LeaseHeld, common.EXIT_LEASE),),
        role="worker",
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())
