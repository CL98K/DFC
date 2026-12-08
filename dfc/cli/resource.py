"""`dfc-resource` 进程入口：资源快照同步单主（`docs/design/数织云DFC架构设计.md:133`、§3.2）。

单列成进程的理由（设计原话，:133）：它要连**客户源库**，一次慢查询能拖住几分钟；塞进
调度器里，全平台的 step 都会跟着停摆。它也不持不可再生状态——重启后下一轮
`refresh_cron` 重对哈希即可（同一份数据同一 `sha256` 不会产生新版本）。

三条约束：

- 单主：抢 `dfc_role_lease(role='resource')`，丢主权立刻停写（已固定的
  `resource_version_id` 不会被执行侧换掉，§6.4）；
- 版本化：每次整表快照落 `dfc_resource_version`（`pickle` protocol 5 的 `list[dict]`，
  §240），同哈希只更新 `last_checked_at`，不产生新版本；
- 超限保留旧版本：单版本行数上限默认 500 万，超了报 `too_large` 且**不动当前版本**
  （§500：每块 ≤100000 行/8MiB，遍历整表）。
"""

from __future__ import annotations

import argparse
import logging
from typing import Sequence

from dfc import config
from dfc.cli import common
from dfc.runtime import assembly as runtime_assembly
from dfc.runtime import ports as runtime_ports
from dfc.runtime.resources import refresh as refresh_mod
from dfc.runtime.resources.store import ResourceError
from dfc.services.system import self_status

SERVICE = "dfc-resource"
LEASE_ROLE = "resource"
#: 租约作用域必须固定：写成 owner 会让每个实例各占一行、彼此并不互斥（同 §6.3 单主语义）
LEASE_SCOPE = "schedule"
#: 同步面周期：`refresh_cron` 最细到分钟，5 分钟一扫足够且不会空转打库
DEFAULT_INTERVAL = 300.0
DEFAULT_LIMIT = 10

log = logging.getLogger("dfc.cli.resource")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-resource",
        description="资源快照同步单主：按 refresh_cron 拉整表快照并定版（§3.2）",
    )
    common.add_dsn_args(parser)
    common.add_run_args(
        parser, interval=DEFAULT_INTERVAL, interval_help="扫描到期资源的间隔（秒）"
    )
    parser.add_argument(
        "--resource",
        action="append",
        default=[],
        metavar="ID",
        help="强制刷新指定资源（可重复给出；给出后忽略 refresh_cron）",
    )
    parser.add_argument(
        "--limit", type=int, default=DEFAULT_LIMIT, metavar="N", help="每轮最多刷新几个到期资源"
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=refresh_mod.DEFAULT_MAX_ROWS,
        metavar="N",
        help=f"单快照行数上限（默认 {refresh_mod.DEFAULT_MAX_ROWS}），超限保留旧版本",
    )
    parser.add_argument(
        "--node-id", default=None, metavar="ID", help="实例 id，默认 <host>:<pid>"
    )
    return parser


async def _refresh_one(
    db,
    resource_id: str,
    *,
    ports: runtime_ports.RuntimePorts,
    keyring,
    max_rows: int,
    owner_instance: str | None = None,
) -> None:
    try:
        outcome = await refresh_mod.refresh_resource(
            db,
            resource_id,
            ports=ports,
            keyring=keyring,
            max_rows=max_rows,
            owner_instance=owner_instance,
        )
    except ResourceError as exc:
        common.emit("resource_failed", resource_id=resource_id, kind=exc.kind, detail=str(exc))
        return
    common.emit("resource_refreshed", **outcome.__dict__)


async def _serve(
    args: argparse.Namespace, dsn: str, shutdown: common.Shutdown
) -> None:
    owner = args.node_id or common.instance_id("resource")
    db = await common.open_database(dsn, role="resource")
    ports = runtime_assembly.runtime_ports_from_services()
    reporter = self_status.SelfStatusReporter(
        db, "dfc-resource", probe=self_status.db_probe_for(db)
    )
    # 密钥环只读一次：凭据解密失败要立刻暴露，而不是每条资源都报一次
    keyring = config.load_keyring()
    # epoch 在抢租约成功前还不存在：finally 里必须能判断「从没抢到」
    epoch: int | None = None
    # 独立续期任务（台账 67、部署与运维 :255）：refresh 一轮可能远超 90 秒 TTL，
    # 续租不能挂在回合尾，否则默认 `--interval 300` 必然丢租约。
    keeper: common.LeaseKeeper | None = None
    try:
        epoch = await common.acquire_role_lease(
            db, role=LEASE_ROLE, scope=LEASE_SCOPE, owner_instance_id=owner
        )
        common.emit(
            "resource_ready",
            owner_instance_id=owner,
            epoch=epoch,
            interval=args.interval,
            once=bool(args.once),
            forced=list(args.resource),
            max_rows=args.max_rows,
        )
        if not args.once:
            reporter.start()
            keeper = common.LeaseKeeper(
                db,
                role=LEASE_ROLE,
                scope=LEASE_SCOPE,
                owner_instance_id=owner,
                epoch=epoch,
            )
            await keeper.start()
            common.emit(
                "resource_lease_keeper_started",
                owner_instance_id=owner,
                epoch=epoch,
                interval=keeper.interval,
                ttl=keeper.ttl_seconds,
            )
        while not shutdown.requested:
            if keeper is not None:
                # 每个新的业务单元开工前自检：失租后不再受理新工作（fail closed）
                keeper.require_held()
            if args.resource:
                for resource_id in args.resource:
                    if shutdown.requested:
                        break
                    await _refresh_one(
                        db,
                        str(resource_id),
                        ports=ports,
                        keyring=keyring,
                        max_rows=int(args.max_rows),
                        owner_instance=owner,
                    )
            else:
                outcomes = await refresh_mod.refresh_due(
                    db,
                    ports=ports,
                    keyring=keyring,
                    max_rows=int(args.max_rows),
                    limit=max(1, int(args.limit)),
                    owner_instance=owner,
                )
                for outcome in outcomes:
                    common.emit("resource_refreshed", **outcome.__dict__)
                common.emit(
                    "resource_tick",
                    owner_instance_id=owner,
                    epoch=epoch,
                    due=len(outcomes),
                    refreshed=sum(1 for item in outcomes if item.status == "refreshed"),
                    unchanged=sum(1 for item in outcomes if item.status == "unchanged"),
                    failed=sum(1 for item in outcomes if item.status == "failed"),
                )
            if args.once:
                break
            await common.sleep_or_stop(shutdown, float(args.interval))
    finally:
        if keeper is not None:
            await keeper.stop()
        if not args.once:
            await reporter.stop()
        if epoch is not None and (keeper is None or not keeper.lost):
            await common.release_role_lease(
                db, role=LEASE_ROLE, scope=LEASE_SCOPE, owner_instance_id=owner, epoch=epoch
            )
        await db.close()
        common.emit("resource_stopped", owner_instance_id=owner)
        if keeper is not None and keeper.lost:
            # 失租：退出码 4（复用既有 LeaseHeld 映射），不假装成功、不删行
            raise common.LeaseLostError(
                LEASE_ROLE, LEASE_SCOPE, reason=keeper.lost_reason or "renew_failed"
            )


def main(argv: Sequence[str] | None = None) -> int:
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        extra_handlers=((common.LeaseHeldError, common.EXIT_LEASE),),
        role="resource",
        # 控制面自报（§9.17.4）：资源刷新进程也按合同自报 alive/ready。
        self_report=True,
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())
