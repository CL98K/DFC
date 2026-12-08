"""`dfc-sched` 进程入口：以 PG 为权威的调度单主（§6.3、`docs/design/数织云DFC架构设计.md:1152-1346`）。

一轮 tick 做四件事，全是「幂等 + 条件更新」，这样即使两个调度器短暂同时活着
（网络分区后租约还没过期），也不会双分派（§6.2.5 放置约束、§6.3 租约与 fencing）：

1. **回收**：`leased`/`running` 且 `lease_expire` 已过的 step 标 `lost` 并写
   `recovery_reason`，把 execution 的 `recovery_state` 打成 `checking`——重派时必须
   **递增 epoch**，旧 epoch 的控制事件一律拒收（§6.3）；
2. **派工**：把 `pending` 的 step 条件更新成 `leased`，挑节点用最小可用放置
   （`dfc_node.status='ok'` 且 `running < quota`，按 `running` 升序），选人失败就不派，
   宁可等也不超卖（§6.2.5）；
3. **收尾**：所有 step 已终态但 `finalized_at` 还空着的执行，交给
   `finalize.finalize_execution()`——**先落库再算成功**（§6.2 成功终态必须在 final flush
   之后）；
4. **构建意图**：`POST /models/{id}/publish` 只写 `dfc_build_intent(state='pending')` 与
   `dfc_model_version(status='building')`，编译是事务外的重活，必须由常驻进程消费，
   否则版本永远卡在 `building`（而 `building` 会被发布前置检查挡住）。
5. **保留期清理**（每小时，不是每轮）：按 `dfc_setting` 的六类保留期删过期历史数据
   （设计 §10.6，实现见 `dfc/services/retention.py`）。清理自己带 advisory lock 单实例
   守卫，慢也就慢在它自己那一轮；`--once` 自检默认**不**跑（会把自检拖成分钟级），
   要自检清理请显式加 `--retention`。

到期 `dfc_schedule` 由 `dfc.services.schedule.trigger.fire_due` 真正触发（契约
§9.4 `:1176-1177`、架构 `:3663-3672`）：门禁与手工 `POST /flows/{id}/run` 是**同一段
代码**（`release.resolve_run_target` / `request_run`），再加 workspace active 与 owner
可用；到点即建 execution、写 `dfc_trigger_receipt`，与 `next_run` 前进同事务提交
（`trigger_kind='cron'`）。同 flow 已有活动/未知执行时按 `overlap_policy=skip` 记
`state='skipped'`（reason `overlap_skip`）并**仍然推进 `next_run`**；
`misfire_policy=coalesce_latest` 只保留最近一个未来计划点，不补跑历史。单主并发靠
`dfc_schedule` 行锁 + `trigger_key` 主键。门禁未就绪的到期排程记
`schedule_not_runnable` 事件（`safe_error_code=schedule.not_runnable`）并计入 summary
的 `not_runnable`，**不写回执、不改 `next_run`**（否则恢复发布后也等不到下一拍）。
"""

from __future__ import annotations

import argparse
import logging
import time
from typing import Any, Sequence

from dfc import config
from dfc.build import intent as intent_mod
from dfc.cli import common
from dfc.runtime import assembly as runtime_assembly
from dfc.runtime import ports as runtime_ports
from dfc.runtime.resources import refresh as refresh_mod
from dfc.runtime.worker import build_consumer, dispatch, placement, reservation, stage_policy
from dfc.runtime.worker.supervisor import LeaseHeld
from dfc.services import retention as retention_service
from dfc.services import setting as setting_service
from dfc.services.schedule import trigger as schedule_trigger
from dfc.services.system import self_status
from dfc.services.exec import resource_update as resource_update_service
from dfc.services.exec import source_alerts as source_alerts_service

SERVICE = "dfc-scheduler"
DEFAULT_INTERVAL = 5.0
DEFAULT_BATCH = 20
#: 门禁等待事件同一原因的重发间隔（秒）：够让用户看到「仍在等」，又不每拍刷屏。
WAIT_RE_EMIT_SECONDS = 600.0
LEASE_ROLE = "scheduler"
LEASE_SCOPE = "main"
#: step 租约：worker 侧心跳是 30s（`dfc_setting.heartbeat_task`），120s 留四拍余量
STEP_LEASE_SECONDS = 120.0
BUILD_BATCH = 2
#: 保留期清理周期的兜底值：真实周期取自设置项 `gc_interval_sec`（默认 3600s，
#: 每轮清理后重读一次，见 `_next_retention_interval`）
RETENTION_INTERVAL_SECONDS = 3600.0
#: 预留账对账周期：设计 §7.4（:1445）「每 60 秒对账」
RESERVATION_RECONCILE_SECONDS = 60.0
#: 资源来源计划刷新的角色租约（与 `dfc-resource` 同一个 role，契约 §9.10）。
#: scope 固定，只用来排除「同一条 tick 被两个 scheduler 实例同时跑」。
RESOURCE_LEASE_ROLE = "resource"
RESOURCE_LEASE_SCOPE = "schedule"
#: 资源刷新与 5s 的 tick 不同频：来源多半是分钟级 cron，30s 一拍足够。
RESOURCE_REFRESH_SECONDS = 30.0

#: 下一次预留对账的 monotonic 时刻（`_serve` 单进程内节流；`--once` 首拍必然到期）
_next_reconcile_at = 0.0

#: 派工使用的调度策略版本。**不是环境变量**：设计 `docs/design/部署与运维.md:148`
#: 明确「均为版本化算法常量，不增 EXACT25、不提供在线覆盖或新环境变量」，所以回退是
#: 代码级显式参数（`dfc-sched --stage-policy first_fit`），默认即设计目标策略。
#: 模块导入时就解析，未知值直接抛 `stage_policy.PolicyError` —— 拒启动，不静默套用。
STAGE_POLICY = stage_policy.resolve_policy_version()

#: 准入队列 keyset 游标 `(admission_seq, execution_id, stage_id)`：只在本进程内活着，
#: 重启从队头重扫（设计 §6.2.5.1 :1198「到尾重开」；排队年龄靠持久 `ready_at`）。
_admission_cursor: tuple[int, str, str] = reservation.CURSOR_START

#: 下一次资源计划刷新的 monotonic 时刻（同上，进程内节流）。
_next_resource_refresh_at = 0.0

log = logging.getLogger("dfc.cli.scheduler")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-sched",
        description="调度单主：回收过期租约、派工、收尾、消费构建意图、清理历史（§6、§10.6）",
    )
    common.add_dsn_args(parser)
    common.add_run_args(
        parser, interval=DEFAULT_INTERVAL, interval_help="tick 间隔（秒）"
    )
    parser.add_argument(
        "--batch", type=int, default=DEFAULT_BATCH, metavar="N", help="每轮每类操作上限"
    )
    parser.add_argument(
        "--no-build",
        action="store_true",
        help="不消费 dfc_build_intent（留给另一个进程专门跑构建）",
    )
    parser.add_argument(
        "--node-id", default=None, metavar="ID", help="实例 id，默认 <host>:<pid>"
    )
    parser.add_argument(
        "--retention",
        action="store_true",
        help="配合 --once 立即跑一轮保留期清理（默认 --once 不跑，避免自检拖慢）",
    )
    parser.add_argument(
        "--no-resource-refresh",
        action="store_true",
        help="不跑资源来源的计划刷新（留给 dfc-resource 专用进程，契约 §9.10）",
    )
    parser.add_argument(
        "--stage-policy",
        default=stage_policy.DEFAULT_POLICY,
        choices=list(stage_policy.SUPPORTED_POLICIES),
        metavar="VERSION",
        help=(
            "派工策略版本（默认 %(default)s=设计目标）；first_fit 是回退入口，"
            "只用于对照/排障，不能在线切换成另一种策略再混排同一队列"
        ),
    )
    return parser


async def _tick(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    owner: str,
    batch: int,
    do_build: bool,
    seen_due: set[tuple[str, str]],
    seen_wait: dict[tuple[str, str, str], float] | None = None,
    keyring: Any = None,
    do_refresh: bool = True,
    policy: str | None = None,
) -> dict[str, int]:
    """调度一拍：回收过期租约 → 对账槽位与预留账 → 按预留账授租派工 → 收尾 → 构建 → 排程。

    派工准入的配额权威是**未释放的阶段节点预留账**（设计 §7.4「配额借出与归还」，
    `docs/design/数织云DFC架构设计.md:1439-1445`）：`reservation.dispatch_stage_steps`
    按持久准入队列（`(admission_seq, execution_id, stage_id)` keyset 游标）逐个求解 stage
    （`stage_policy.solve_stage`，§6.2.5.1 :1182-1221），只对 admitted 布局用
    `reserve_stage` 按整阶段槽位借出配额，再让 step 租约引用该预留（领取不二次扣槽）。
    策略版本取模块常量 `STAGE_POLICY`（默认 `stage_fifo_fit_v1`，`first_fit` 回退）。
    找不到可授租的阶段时（执行没有冻结发布快照 → 切不出阶段，例如手工构造的执行或既有
    测试场景）**回退**旧的 `dispatch.pick_node` + `dispatch.lease_pending_steps` 路径，
    那条路径只看 `running < quota`，不承担配额权威。
    """
    summary = {
        "reclaimed": 0,
        "slots_fixed": 0,
        "reconciled": 0,
        "reserved": 0,
        "admitted": 0,
        "deferred": 0,
        "leased": 0,
        "planned": 0,
        "plan_failed": 0,
        "finalized": 0,
        "built": 0,
        "due": 0,
        "created": 0,
        "skipped": 0,
        "not_runnable": 0,
        "refreshed": 0,
        "unchanged": 0,
        "refresh_skipped": 0,
        "refresh_failed": 0,
        "refresh_lease_held": 0,
    }

    pointers = await dispatch.reclaim_expired_steps(db, limit=batch)
    summary["reclaimed"] = len(pointers)
    for pointer in pointers:
        common.emit(
            "step_lost",
            execution_id=pointer.execution_id,
            step_id=pointer.step_id,
            epoch=pointer.epoch,
            owner_instance_id=pointer.owner_instance_id,
            operator=owner,
        )

    # 先对账槽位再挑节点：`running` 只增不减漂到 quota 时，`pick_node` 会永远选不到这台
    # 空着的节点。放在 `pick_node` 之前，本轮就恢复可用，不用等下一轮。
    fixed = await dispatch.sync_node_running(db)
    summary["slots_fixed"] = len(fixed)
    if fixed:
        common.emit("node_slots_synced", nodes=fixed, operator=owner)

    # 设计 §7.4（:1445）「每 60 秒对账」：按同一节点顺序加锁，在新语句快照里汇总未释放预留
    # 槽位与活跃 step 数（两个量分别统计），并自愈「阶段全终态但仍 active」的预留。
    # 节流方式与 `_serve` 里的保留期清理一致（monotonic 时间戳），保证 `--once` 首拍必然到期。
    global _next_reconcile_at
    if time.monotonic() >= _next_reconcile_at:
        report = await reservation.reconcile_reservations(db, ports=ports, limit=batch)
        _next_reconcile_at = time.monotonic() + RESERVATION_RECONCILE_SECONDS
        released = list(report.get("released") or ())
        summary["reconciled"] = len(released)
        common.emit(
            "reservation_reconciled",
            nodes=list(report.get("nodes") or ()),
            reserved=dict(report.get("reserved") or {}),
            active_steps=dict(report.get("active_steps") or {}),
            released=released,
            running_fixed=list(report.get("running_fixed") or ()),
            operator=owner,
        )

    # 派工准入（stage_fifo_fit_v1，设计 §6.2.5.1 :1182-1221，§7.4 :1439-1445）：
    # 按持久准入队列的 keyset 游标扫一批可求解 stage，逐个求解并把决议（phase/reason/
    # assignment）写回 `dfc_stage_admission`；只对 admitted 的完整布局按节点 `reserve_stage`
    # 借出配额，再领走该节点上的 step。返回 None 表示「切不出阶段」——典型是执行没有冻结
    # 发布快照（手工构造的执行、既有测试场景），此时**回退**旧的 `pick_node` +
    # `lease_pending_steps` 路径，否则这些场景会一步也派不出去；回退路径只按
    # `running < quota` 判准入，不承担配额权威。stage 全部在等时返回空布局（不是 None），
    # 所以「等容量」不会被回退路径绕过。
    global _admission_cursor
    stage = await reservation.dispatch_stage_steps(
        db,
        ports=ports,
        limit=batch,
        lease_seconds=STEP_LEASE_SECONDS,
        policy=policy or STAGE_POLICY,
        cursor=_admission_cursor,
    )
    node: dict[str, Any] | None = None
    leased: list[Any] = []
    #: `{step_id: node_id}`：多节点拆分布局时每个 step 落在自己的节点上。
    step_nodes: dict[str, str] = {}
    if stage is not None:
        _admission_cursor = tuple(stage.get("cursor") or reservation.CURSOR_START)
        summary["admitted"] = 1 if stage.get("pointers") else 0
        summary["deferred"] = int(stage.get("deferred") or 0)
        decisions = list(stage.get("admissions") or ())
        if decisions:
            common.emit(
                "stage_admissions",
                policy=str(stage.get("policy") or STAGE_POLICY),
                decisions=decisions,
                operator=owner,
            )
        leased = list(stage.get("pointers") or ())
        step_nodes = {
            str(key): str(value) for key, value in (stage.get("step_nodes") or {}).items()
        }
        if leased:
            node = {"id": str(stage["node_id"])}
            summary["reserved"] = int(stage.get("slots") or 0)
            common.emit(
                "stage_reserved",
                execution_id=str(stage.get("execution_id")),
                stage_id=str(stage.get("stage_id")),
                node_id=str(stage["node_id"]),
                slots=int(stage.get("slots") or 0),
                policy=str(stage.get("policy") or STAGE_POLICY),
                reservations=[
                    str(getattr(item, "id", item)) for item in (stage.get("reservations") or ())
                ],
                operator=owner,
            )
    else:
        async with db.transaction() as conn:
            node = await dispatch.pick_node(db, conn, ports=ports)
        leased = (
            await dispatch.lease_pending_steps(
                db,
                ports=ports,
                node_id=str(node["id"]),
                limit=batch,
                lease_seconds=STEP_LEASE_SECONDS,
            )
            if node is not None
            else []
        )
    if node is not None:
        default_node = str(node["id"])
        summary["leased"] = len(leased)

        def _target(pointer: Any) -> str:
            """这一 pointer 的落点：优先取求解器给的布局，回退路径没有布局就同节点。"""
            return step_nodes.get(str(getattr(pointer, "step_id", ""))) or default_node

        for pointer in leased:
            common.emit(
                "step_leased",
                execution_id=pointer.execution_id,
                step_id=pointer.step_id,
                epoch=pointer.epoch,
                node_id=_target(pointer),
                operator=owner,
            )
        # 抢到租约只是「占住这一步」，真正的执行依据是落盘的 step 计划：
        # 必须在这里把计划编排出来写进节点目录，worker 才能捡到活（§6.2.5、§6.3）。
        # 编排失败一律退回 pending + 归还槽位，绝不留下「租约在手但没有计划」的空占——
        # 那种行只能在 120 秒后被判 lost，把一次配置错误升级成一次事故。
        for pointer in leased:
            try:
                _, path = await placement.place_step(
                    db,
                    ports=ports,
                    execution_id=pointer.execution_id,
                    step_id=pointer.step_id,
                    node_id=_target(pointer),
                    keyring=keyring,
                )
            except Exception as exc:  # noqa: BLE001 - 任何编排失败都必须退回
                kind = getattr(exc, "kind", "") or type(exc).__name__
                message = str(getattr(exc, "message", "") or exc)
                summary["plan_failed"] += 1
                log.warning(
                    "step 计划编排失败，退回 pending：%s/%s kind=%s %s",
                    pointer.execution_id,
                    pointer.step_id,
                    kind,
                    message,
                )
                # 退回 pending 是为了「等下一次」；但一次次退回换来一次次同样的失败就会变成
                # 死循环：阶段预留始终 active，配额永不归还（§7.4 :1443 只允许「原阶段终结、
                # 受控撤销」后释放）。到上限即把这一步判成终态 `failed`，让阶段能终结、
                # 由下一轮对账释放预留。这里不直接释放预留（单步骤不释放整个阶段）。
                # 必须先判上限再退回：`fail_step_plan` 的条件是 `status='leased'`，一旦先
                # 退回 pending 就再也改不动这一行，只能等 120 秒租约过期变 lost。
                terminal = False
                requeued = False
                if pointer.attempt >= dispatch.MAX_PLAN_ATTEMPTS:
                    terminal = await dispatch.fail_step_plan(
                        db, pointer, reason=f"{kind}: {message}", ports=ports
                    )
                    if terminal:
                        await dispatch.release_node_slots(db, _target(pointer), count=1)
                else:
                    requeued = await dispatch.requeue_step(
                        db, pointer, node_id=_target(pointer)
                    )
                common.emit(
                    "plan_write_failed",
                    execution_id=pointer.execution_id,
                    step_id=pointer.step_id,
                    epoch=pointer.epoch,
                    node_id=_target(pointer),
                    kind=str(kind),
                    error=message,
                    requeued=bool(requeued),
                    attempt=int(pointer.attempt),
                    step_failed=bool(terminal),
                    operator=owner,
                )
                continue
            summary["planned"] += 1
            common.emit(
                "step_planned",
                execution_id=pointer.execution_id,
                step_id=pointer.step_id,
                epoch=pointer.epoch,
                node_id=_target(pointer),
                path=str(path),
                operator=owner,
            )

    finalized = await dispatch.finalize_ready_executions(db, ports=ports, limit=batch)
    summary["finalized"] = len(finalized)

    # 无数据预警（契约 §9.15 `source.no_data`、D-100）：对在跑的执行各判定一次，
    # 到阈值建 `source.no_data` 告警，数据恢复或执行离场时收口。计时状态只在内存，
    # 进程重启后从头计数——只会推迟告警，不会误报；告警写入一律走
    # `services/system/alerts` 的 ensure/resolve（同目标至多 1 条 active，由
    # `uq_alert_source_active` 兜底），本进程不自写告警表。
    nodata_rows = await source_alerts_service.tick_execution_monitors(db, limit=batch)
    summary["source_alerts"] = len(nodata_rows)
    for row in nodata_rows:
        common.emit(
            "source_no_data",
            execution_id=str(row.get("execution_id") or ""),
            alert_id=str(row.get("id") or ""),
            kind=str(row.get("type") or ""),
            condition_state=str(row.get("condition_state") or ""),
        )
    for item in finalized:
        common.emit("execution_finalized", **dict(item))

    # 执行级资源更新推进（遗留项 D-080）：把开口请求从 accepted 推到 preparing、
    # 再把收据齐备的 preparing 推进到 ready。ready → applied 归 worker 侧首采用
    # （`adopt_input`）、→ finished 归执行收尾（`finish_open_updates`），本循环不越界。
    # 单拍按 batch 分页、逐行独立事务并隔离异常，不阻塞主循环；`--once` 直接调一次。
    advanced = await resource_update_service.advance_updates(db, limit=batch)
    summary["resource_updates"] = (
        advanced.get("preparing", 0)
        + advanced.get("ready", 0)
        + advanced.get("failed", 0)
    )
    if advanced.get("scanned"):
        common.emit(
            "resource_update_advanced",
            scanned=int(advanced.get("scanned", 0)),
            preparing=int(advanced.get("preparing", 0)),
            ready=int(advanced.get("ready", 0)),
            failed=int(advanced.get("failed", 0)),
            waiting=int(advanced.get("waiting", 0)),
            unknown=int(advanced.get("unknown", 0)),
            errors=int(advanced.get("errors", 0)),
        )

    # 资源来源的计划刷新（契约 §9.10 / D-130）：**复用** `dfc-resource` 的同一个
    # `refresh.refresh_due`，只是把它接进主 tick，不再靠一个只跑 cron 的旁路轮询。
    # 单活靠 `role="resource"` 的角色租约：抢不到就跳过本轮并记进 summary，
    # 绝不抛出——否则会连带打断同一个 tick 里的回收/派工/收尾。
    if do_refresh:
        global _next_resource_refresh_at
        refresh_now = time.monotonic()
        if refresh_now >= _next_resource_refresh_at:
            _next_resource_refresh_at = refresh_now + RESOURCE_REFRESH_SECONDS
            try:
                refresh_epoch = await common.acquire_role_lease(
                    db,
                    role=RESOURCE_LEASE_ROLE,
                    scope=RESOURCE_LEASE_SCOPE,
                    owner_instance_id=owner,
                )
            except common.LeaseHeldError:
                summary["refresh_lease_held"] = 1
            else:
                try:
                    outcomes = await refresh_mod.refresh_due(
                        db,
                        ports=ports,
                        keyring=keyring,
                        limit=batch,
                        owner_instance=owner,
                        emit_event=common.emit,
                    )
                finally:
                    await common.release_role_lease(
                        db,
                        role=RESOURCE_LEASE_ROLE,
                        scope=RESOURCE_LEASE_SCOPE,
                        owner_instance_id=owner,
                        epoch=refresh_epoch,
                    )
                for outcome in outcomes:
                    status = str(outcome.status)
                    if status == "refreshed":
                        summary["refreshed"] += 1
                    elif status == "unchanged":
                        summary["unchanged"] += 1
                    elif status == "skipped":
                        summary["refresh_skipped"] += 1
                    else:
                        summary["refresh_failed"] += 1
                    common.emit("resource_refreshed", **outcome.to_json())

    if do_build:
        built = await build_consumer.consume_once(
            db,
            owner_instance_id=owner,
            limit=BUILD_BATCH,
            lease_seconds=intent_mod.DEFAULT_LEASE_SECONDS,
        )
        summary["built"] = len(built)
        for result in built:
            common.emit("build_intent", **result.to_json())

    if seen_wait is None:
        seen_wait = {}
    fired = await schedule_trigger.fire_due(db, limit=batch)
    summary["due"] += int(fired.get("due") or 0)
    summary["created"] += int(fired.get("created") or 0)
    summary["skipped"] += int(fired.get("skipped") or 0)
    summary["not_runnable"] += int(fired.get("not_runnable") or 0)
    for item in fired.get("results") or []:
        outcome = item.get("outcome")
        flow_id = str(item.get("flow_id") or "")
        # 门禁等待事件按「flow/触发点/原因」去重限频（§9.49）：状态不变不刷屏，
        # 原因变化立即发，同一原因每 `WAIT_RE_EMIT_SECONDS` 最多提示一次；
        # 不新增 receipt 状态，也不改 next_run。
        if outcome == "not_runnable":
            reason = str(item.get("reason") or "")
            wait_key = (flow_id, str(item.get("scheduled_at") or ""), reason)
            now_mono = time.monotonic()
            last = seen_wait.get(wait_key)
            if last is not None and now_mono - last < WAIT_RE_EMIT_SECONDS:
                continue
            seen_wait[wait_key] = now_mono
        else:
            key = (flow_id, str(item.get("scheduled_at") or ""))
            if key in seen_due:
                continue
            seen_due.add(key)
        fields = {
            "flow_id": item.get("flow_id"),
            "cron": item.get("cron"),
            "timezone": item.get("timezone"),
            "next_run": item.get("scheduled_at"),
        }
        if outcome == "created":
            common.emit(
                "schedule_triggered",
                **fields,
                execution_id=item.get("execution_id"),
                trigger_kind=schedule_trigger.TRIGGER_KIND,
                note=f"到点触发已建执行，next_run 推进到 {item.get('next_run')}",
            )
        elif outcome == "skipped":
            common.emit(
                "schedule_skipped",
                **fields,
                reason=item.get("reason") or "overlap_skip",
                detail=item.get("detail"),
                note=f"overlap_policy=skip：不建执行，next_run 推进到 {item.get('next_run')}",
            )
        elif outcome == "not_runnable":
            common.emit(
                "schedule_not_runnable",
                **fields,
                safe_error_code="schedule.not_runnable",
                reason=item.get("reason"),
                detail=item.get("detail"),
                note="门禁未就绪，本轮不触发，next_run 保持不变",
            )
    return summary


async def _run_retention(db: Any, *, owner: str) -> None:
    """跑一轮保留期清理，把「表 → 删除行数」发成 `retention` 事件。

    清理失败绝不能拖垮调度：异常在这里吞掉（`run_once` 内部已按连续失败计数，
    达到阈值会写 P2 告警），只记日志并发一条带 `error` 的事件。
    """
    try:
        counts = await retention_service.run_once(db, actor=owner)
    except Exception as exc:  # noqa: BLE001 - 清理失败只影响清理
        message = str(getattr(exc, "message", "") or exc)
        log.exception("保留期清理失败")
        common.emit("retention", operator=owner, error=message, deleted={})
        return
    # 拿不到 advisory lock 时 `run_once` 返回空字典：另一个副本正在清理，本轮跳过
    common.emit("retention", operator=owner, deleted=counts, skipped=not counts)


async def _next_retention_interval(db: Any) -> float:
    """读一次 `gc_interval_sec` 作为下一轮清理的间隔（秒）。

    契约 §9.16（`:1396`）：清理调度变更「下一轮开始生效并冻结配置 revision，运行中
    周期沿用旧快照」。所以每轮结束后读一次，只决定**下一轮**的等待时间；本轮正在跑的
    清理不受影响，也不需要重启进程。读不到就退回内置的 3600s。
    """
    try:
        seconds = await setting_service.get_int(db, "gc_interval_sec")
    except Exception:  # 配置不可读/未迁移：按默认节奏继续，别让清理停摆
        log.warning("垃圾回收周期设置不可读，本轮按默认 3600 秒排期", exc_info=True)
        return RETENTION_INTERVAL_SECONDS
    return float(max(60, seconds))


async def _serve(
    args: argparse.Namespace, dsn: str, shutdown: common.Shutdown
) -> None:
    owner = args.node_id or common.instance_id("scheduler")
    db = await common.open_database(dsn, role="scheduler")
    # 执行层只认端口，服务实现的绑定只在装配入口做一次。
    ports = runtime_assembly.runtime_ports_from_services()
    reporter = self_status.SelfStatusReporter(
        db, "dfc-scheduler", probe=self_status.db_probe_for(db)
    )
    seen_due: set[tuple[str, str]] = set()
    seen_wait: dict[tuple[str, str, str], float] = {}
    # 保留期清理是**每小时**一次的重活，不跟 5s 的 tick 同频；启动首轮就跑一次，
    # 免得每次重启都白等一小时。`--once` 自检默认不跑（会把自检拖成分钟级）。
    next_retention_at = time.monotonic()
    # epoch 在抢租约成功前还不存在：finally 里必须能判断「从没抢到」
    epoch: int | None = None
    # 独立续期任务（台账 67、部署与运维 :255）：保留期清理是小时级重活，续租挂在
    # tick 尾巴上会被它整轮拖过 90 秒 TTL，必须与业务节奏解耦。
    keeper: common.LeaseKeeper | None = None
    try:
        epoch = await common.acquire_role_lease(
            db, role=LEASE_ROLE, scope=LEASE_SCOPE, owner_instance_id=owner
        )
        # 凭据只用一次：编排计划时要把数据源口令解密进计划文件（文件本身由
        # `dispatch.write_plan` 收紧权限）。缺密钥时保持 None，编排侧会报
        # `credential_missing` 并把 step 退回 pending，而不是留下半截计划。
        keyring = config.load_keyring()
        # 派工策略版本在启动时解析一次（argparse choices 已挡未知值，这里再 fail-closed 一次）。
        # 这是代码级回退入口，不是环境变量、也不是在线覆盖——设计 `部署与运维.md:148`
        # 明确「不提供在线覆盖或新环境变量」，同一队列不允许混排两种策略版本。
        policy = reservation.resolve_policy(getattr(args, "stage_policy", None))
        common.emit(
            "scheduler_ready",
            owner_instance_id=owner,
            epoch=epoch,
            interval=args.interval,
            once=bool(args.once),
            build=not args.no_build,
            resource_refresh=not args.no_resource_refresh,
            stage_policy=policy,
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
                "scheduler_lease_keeper_started",
                owner_instance_id=owner,
                epoch=epoch,
                interval=keeper.interval,
                ttl=keeper.ttl_seconds,
            )
        while not shutdown.requested:
            if keeper is not None:
                # 每个新的业务单元开工前自检：失租后不再受理新工作（fail closed）
                keeper.require_held()
            summary = await _tick(
                db,
                ports=ports,
                owner=owner,
                batch=max(1, int(args.batch)),
                do_build=not args.no_build,
                seen_due=seen_due,
                seen_wait=seen_wait,
                keyring=keyring,
                do_refresh=not args.no_resource_refresh,
                policy=policy,
            )
            common.emit("tick", owner_instance_id=owner, epoch=epoch, **summary)
            if args.once:
                if args.retention:
                    await _run_retention(db, owner=owner)
                break
            # 清理与 tick 不同频：tick 是秒级，清理是小时级的重活，跑起来会拖住派工
            if time.monotonic() >= next_retention_at:
                await _run_retention(db, owner=owner)
                # 每轮结束后重读一次 `gc_interval_sec`：改设置只影响下一轮的间隔
                next_retention_at = time.monotonic() + await _next_retention_interval(db)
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
        common.emit("scheduler_stopped", owner_instance_id=owner)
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
        extra_handlers=((LeaseHeld, common.EXIT_LEASE),),
        role="scheduler",
        # 控制面自报（§9.17.4）：让 `dfc-scheduler` 在系统状态页有真实心跳，
        # 而不是「无心跳=没起来」把跑着的调度器显示成未启动。
        self_report=True,
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())
