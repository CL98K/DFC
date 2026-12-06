"""`dfc-node`：控制面单实例的**报告接收与状态协调**服务（架构设计 §2.2）

口径来自 `docs/design/数织云DFC架构设计.md`：

- :1415「`dfc-node` 是控制面单实例报告接收与状态协调服务，**不是节点守护进程**」，
  平台不使用 SSH/RDP 登录、**不扫描主机**。→ 所以这里没有 TCP 探测、没有控制面代替
  节点采进程/采资源的代码：节点是否活着只能由它自己的合格报告证明。
  唯一的例外是 §7.3.1（:1460「dfc-node 只执行已确认提交的固定 OS 操作，经固定执行器
  异步执行」）：本进程**可以**执行 install / stop / uninstall 三类操作，交给
  `dfc/services/node/executor.py` 的固定执行器去连目标。这条通道**默认关闭**，
  只有显式 `--execute-os-operations` 才启用，且只执行固定动作（不接受命令/脚本/参数）。
  本版没有「领取 / 回执」两步：执行器直接拿到平台已提交的操作（接口契约 §9.13.1 的
  操作类别闭集是 `install` / `stop` / `uninstall` / `drain` / `resume`，没有 upgrade，
  也没有 claim 与 ACK）。
- :1428「心跳仅由相应合格报告推进，页面、WS、10 s 总线采样及扫描不续活」。
  → `dfc_node.heartbeat_at` 只由 `dfc/services/node/identity.py` 的合格报告写；本进程
  一个字段都不续活，只读它。
- :1409 超时扫描每 10 秒一次，节点默认 180 秒；:1493 `online`→`lost` 是「距最后有效节点
  心跳满 180 秒，由正常 0—10 秒扫描发现」，**不是三次扫描缺失**。
- :1487-1494 状态转换只有四条，本进程只拥有 `online→lost`（扫描）与 `lost→online`
  （合格报告，见 `dfc/services/node/identity.py` 的 `_advance_node_sample`）；`pending`
  （待注册，:1434 不派活）与 `draining`（授权下线）一律不碰——:1432 要求「待注册」与
  「失联」不能合并。

单实例由角色租约保证：所有 `dfc-node` 进程抢同一个 `LEASE_SCOPE = "main"`（控制面固定
scope，先例见 `dfc/cli/scheduler.py:51`），第二个实例拿不到租约就退出（退出码 4），
不会出现两个协调者互相翻状态。

重启安全（:1430）：本进程不留内存态，每轮都从 `dfc_node.heartbeat_at` 与
`dfc_node_report_cursor` 读权威值，旧接收轮次无法覆盖新状态。
"""

from __future__ import annotations

import argparse
import logging
import os
import platform
import sys
from typing import Any

from dfc import config
from dfc.cli import common
from dfc.services.node import coordinator, executor
from dfc.services.system import self_status

#: 服务名：出现在 `dfc_node` 无关的日志/事件与 `--help` 里。
SERVICE = "dfc-node"

#: 角色租约的角色名。
LEASE_ROLE = "node"

#: 控制面固定 scope：`dfc-node` 是**单实例**服务（:1415），不用 per-instance scope。
LEASE_SCOPE = "main"

#: 超时扫描周期（秒）：默认 10，上限 10（:1409「超时扫描每 10 秒一次」）。
DEFAULT_INTERVAL = coordinator.DEFAULT_SCAN_INTERVAL_SECONDS

#: `platform.machine()` → `dfc_node.arch` 的取值（`dfc/services/node/node.py:53 ARCH_VALUES`）。
ARCH_ALIASES = {
    "amd64": "amd64",
    "x86_64": "amd64",
    "arm64": "arm64",
    "aarch64": "arm64",
}

log = logging.getLogger("dfc.cli.node")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-node",
        description=(
            "报告接收与状态协调：接收节点主动上报，按 180 秒心跳门槛把失联节点判 lost（§2.2）"
        ),
    )
    common.add_dsn_args(parser)
    common.add_run_args(
        parser,
        interval=DEFAULT_INTERVAL,
        interval_help="超时扫描周期（秒，默认 10，上限 10；§2.2「超时扫描每 10 秒一次」）",
    )
    parser.add_argument(
        "--node-id",
        default=None,
        metavar="ID",
        help="本进程所在节点的 id：只用它给该行补 os/arch；默认 <host>:<pid>",
    )
    parser.add_argument(
        "--execute-os-operations",
        action="store_true",
        help=(
            "启用固定 OS 维护执行器：执行平台已提交的 install / stop / uninstall 操作，"
            "经 ssh / WinRM 连接目标执行固定动作（§7.3.1；没有领取与回执两步，也没有 upgrade）；"
            "默认关闭"
        ),
    )
    parser.add_argument(
        "--known-hosts",
        default=None,
        metavar="PATH",
        help=(
            "ssh 预置 host key 文件（StrictHostKeyChecking=yes 使用，不采用首次连接自动信任）；"
            "也可用 DFC_KNOWN_HOSTS；未配置时 ssh 目标一律 fail-closed"
        ),
    )
    parser.add_argument(
        "--no-processes",
        action="store_true",
        help="已废弃、保留兼容：控制面不再采集 dfc_node_process（架构设计 :1415、:1430）",
    )
    return parser


def _local_platform() -> dict[str, str | None]:
    """本机平台标签，用于给人工登记时漏填的 `dfc_node.os/arch` 做一次 COALESCE 补全。

    只读 `sys.platform` / `platform.machine()`，不探测网络、不读硬件。
    """
    if sys.platform.startswith("win"):
        os_name: str | None = "windows"
    elif sys.platform.startswith("linux"):
        os_name = "linux"
    else:
        os_name = None
    machine = (platform.machine() or "").strip().lower()
    return {"os": os_name, "arch": ARCH_ALIASES.get(machine)}


async def _fill_platform(
    db: Any, *, node_id: str | None, local_platform: dict[str, str | None]
) -> int:
    """给本机节点补平台标签；**只填 NULL**，人工登记过的值不覆盖。"""
    if not node_id:
        return 0
    os_name = local_platform.get("os")
    arch = local_platform.get("arch")
    if not os_name and not arch:
        return 0
    return await db.execute(
        "UPDATE dfc_node SET os = COALESCE(os, %s), arch = COALESCE(arch, %s) WHERE id = %s",
        (os_name, arch, node_id),
    )


async def _tick(
    db: Any,
    *,
    node_id: str | None,
    local_platform: dict[str, str | None],
    os_executor: executor.ExecutorConfig | None = None,
    keyring: Any = None,
) -> dict[str, Any]:
    """一轮协调：补本机平台标签 → 超时扫描 →（可选）领取并执行一条 OS 操作。"""
    filled = await _fill_platform(db, node_id=node_id, local_platform=local_platform)
    result = await coordinator.sweep(db)
    event = result.as_event()
    event["platform_filled"] = int(filled or 0)
    if os_executor is not None:
        event["os_operation"] = await _run_os_operation(db, config=os_executor, keyring=keyring)
    return event


async def _run_os_operation(
    db: Any, *, config: executor.ExecutorConfig, keyring: Any
) -> dict[str, Any]:
    """执行一条平台已提交的 OS 操作；执行器异常只记日志，绝不冒充「已完成」。

    执行器自己负责把失败写进 `dfc_node_operation` / `dfc_node_operation_event`；这里
    兜住未预期异常，让扫描循环继续跑（下一轮仍能处理下一条，不会静默成功）。
    本版没有领取与回执（claim / ACK）语义：执行器看到的就是已提交的操作。
    """
    try:
        return await executor.execute_once(db, config=config, keyring=keyring)
    except Exception as exc:  # noqa: BLE001 - 控制面循环不能被单条操作打挂
        log.exception("OS 维护执行器异常，本轮不执行任何动作")
        # 返回值只进日志事件，不参与协议：没有领取/回执语义，故不复刻执行器的内部键名。
        return {"executed": False, "error": type(exc).__name__}


def _executor_config(args: argparse.Namespace, local_id: str) -> executor.ExecutorConfig:
    """固定 OS 执行器的连接配置。

    `node_id` 必须显式带上：领取操作是**按节点过滤**的（契约 §9.13.1；实现见
    `executor.claim_next_operation` 的 `AND node_id = %s`），执行器拿不到身份就
    一条都不领——`install` 于是永远不执行，节点永远装不上。`--node-id` 与心跳
    上报的是同一个身份，这里直接沿用；这比依赖 `DFC_NODE_ID` 更可靠：包内
    `start.sh` 就是把 `DFC_NODE_ID` 转成 `--node-id` 传给本进程的，环境变量在
    子进程里不再保证存在（目标机 sshd 还会丢掉 `env`）。

    没给 `--node-id` 时保持 `None`，由 `resolve_node_binding` 依次退到
    `DFC_NODE_ID` 与本机 `ownership.json`，两处都没有就「不领」——宁可停着，
    也不替别的节点执行 install/uninstall。
    """

    declared = (getattr(args, "node_id", None) or "").strip()
    return executor.ExecutorConfig(
        known_hosts=getattr(args, "known_hosts", None) or os.environ.get("DFC_KNOWN_HOSTS"),
        worker_id=local_id,
        node_id=declared or None,
    )


async def _serve(args: argparse.Namespace, dsn: str, shutdown: common.Shutdown) -> None:
    try:
        interval = coordinator.validate_scan_interval(args.interval)
    except ValueError as exc:
        # 扫描周期越界属于配置错误：退出码 2，且不带栈（与缺 DSN 同一类）。
        raise config.ConfigError(str(exc)) from exc

    local_id = args.node_id or common.instance_id("node")
    local_platform = _local_platform()
    os_executor: executor.ExecutorConfig | None = None
    keyring: Any = None
    if getattr(args, "execute_os_operations", False):
        # 固定 OS 执行器是显式开关（§7.3.1）：默认不连任何目标。
        keyring = config.load_keyring()
        os_executor = _executor_config(args, local_id)
    db = await common.open_database(dsn, role="node")
    reporter = self_status.SelfStatusReporter(
        db, "dfc-node", probe=self_status.db_probe_for(db)
    )
    epoch = 0
    # 独立续期任务（台账 67、部署与运维 :255）：扫描一轮里含 OS 操作与上传，
    # 可能阻塞远超 90 秒 TTL，续租不能挂在回合尾。
    keeper: common.LeaseKeeper | None = None
    try:
        epoch = await common.acquire_role_lease(
            db, role=LEASE_ROLE, scope=LEASE_SCOPE, owner_instance_id=local_id
        )
        common.emit(
            "node_agent_ready",
            node_id=local_id,
            epoch=epoch,
            lease_scope=LEASE_SCOPE,
            interval=interval,
            timeout=coordinator.NODE_HEARTBEAT_TIMEOUT_SECONDS,
            local_platform=local_platform,
            processes=False,
            os_executor=os_executor is not None,
        )
        if not args.once:
            reporter.start()
            keeper = common.LeaseKeeper(
                db,
                role=LEASE_ROLE,
                scope=LEASE_SCOPE,
                owner_instance_id=local_id,
                epoch=epoch,
            )
            await keeper.start()
            common.emit(
                "node_agent_lease_keeper_started",
                node_id=local_id,
                epoch=epoch,
                interval=keeper.interval,
                ttl=keeper.ttl_seconds,
            )
        while True:
            if keeper is not None:
                # 每个新的业务单元开工前自检：失租后不再受理新工作（fail closed）
                keeper.require_held()
            summary = await _tick(
                db,
                node_id=args.node_id or local_id,
                local_platform=local_platform,
                os_executor=os_executor,
                keyring=keyring,
            )
            common.emit("node_tick", node_id=local_id, epoch=epoch, **summary)
            if args.once:
                break
            if await common.sleep_or_stop(shutdown, interval):
                break
    finally:
        if keeper is not None:
            await keeper.stop()
        if not args.once:
            await reporter.stop()
        if epoch and (keeper is None or not keeper.lost):
            await common.release_role_lease(
                db, role=LEASE_ROLE, scope=LEASE_SCOPE, owner_instance_id=local_id, epoch=epoch
            )
        await db.close()
        common.emit("node_agent_stopped", node_id=local_id, epoch=epoch)
        if keeper is not None and keeper.lost:
            # 失租：退出码 4（复用既有 LeaseHeld 映射），不假装成功、不删行
            raise common.LeaseLostError(
                LEASE_ROLE, LEASE_SCOPE, reason=keeper.lost_reason or "renew_failed"
            )


def _startup_preflight(args: argparse.Namespace) -> None:
    """节点入口门禁：缺身份或上传暂存不可用都拒绝启动（fail closed）。"""
    from dfc.cli import preflight as startup_gate

    startup_gate.require_node_identity(args)
    startup_gate.check_upload_staging()


def main(argv: list[str] | None = None) -> int:
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        extra_handlers=((common.LeaseHeldError, common.EXIT_LEASE),),
        role="node",
        preflight=_startup_preflight,
        # 控制面自报（§9.17.4）：节点协调进程同样自报 alive/ready。
        self_report=True,
    )


if __name__ == "__main__":
    raise SystemExit(main())
