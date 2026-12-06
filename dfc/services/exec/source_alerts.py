"""无数据判定 → 告警链路的落点（D-100 第二阶段）。

第一阶段（`dfc/services/flow/nodata.py`）只**算**：读冻结快照里的 `no_data_alert`
（`enabled/timeout_sec/startup_grace_sec/severity`），产出「应当告警 / 应当恢复」
的事实字典。本模块负责把这些事实接进告警链路，且只做三件事：

1. **落库**：`condition_state='active'` 的事实走
   :func:`dfc.services.system.alerts.ensure_source_alert`（upsert 语义，靠
   `uq_alert_source_active` 保证同一 execution + 逻辑 source 至多一条 active）；
   `'resolved'` 的事实走 :func:`dfc.services.system.alerts.resolve_source_alert`
   （写 `resolved_at` / `resolution_reason`）。**不自己写 INSERT/UPDATE 告警表**，
   去重与「不覆盖首次收口」等纪律集中在那两个函数里。
2. **计时**：:class:`SourceNoDataMonitor` 在进程内持 `NoDataTiming`（`empty_since`
   / `alert_active`）；纯函数保持无状态，状态只在 monitor 上。
3. **观测**：:meth:`SourceNoDataMonitor.observe` 只消费**可信的源端读取事实**：
   step 子进程通过既有进度上报通道随每拍带上逐分区读取事实（成功轮询 / 空读 /
   来数 / 分区分配 / 健康 / 观测时刻），父进程把它们连同 epoch、event_seq 落进
   `dfc_ipc_receipt.result_json.read_facts`；:func:`observe_steps` 从该执行每个
   step 最新一条收据里取事实生成 `SourceObservation`。**缺事实（旧格式消息、
   批式源、读取失败、无收据）一律视为未知**（`records=None`），既不按空读触发
   告警，也不按空读解除已有告警——绝不用出站行数、块数或 `lag=0` 替代读取事实。

边界（照 §2.4 的依赖方向）：本模块属于服务面，只依赖 `services.flow.nodata`
与 `services.system.alerts`，不 import `runtime.*`；step 子进程不连 PG，因此
运行期观测必须由父进程（worker / 调度）调用 :func:`tick_execution_monitors`
（一拍一行，内部按 execution 维护监测器）或直接驱动 :class:`SourceNoDataMonitor`。
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Iterable, Mapping, Sequence

from dfc.services.exec import no_data as no_data_adapter
from dfc.services.flow import nodata as nodata_service
from dfc.services.system import alerts as alerts_service

NoDataPlan = nodata_service.NoDataPlan
NoDataPlanNote = nodata_service.NoDataPlanNote
NoDataPlanSet = nodata_service.NoDataPlanSet
NoDataTiming = nodata_service.NoDataTiming
ShardObservation = nodata_service.ShardObservation
SourceObservation = nodata_service.SourceObservation

log = logging.getLogger(__name__)

#: 告警标题（`dfc_alert.title`）：契约只要求可读，不用枚举值
ALERT_TITLE = "数据源长时间没有新数据"

#: 判定理由 → 告警收口原因。`alerts` 的闭集只有 `data_resumed` / `monitoring_ended`，
#: 其余理由（disabled / paused / rebalance…）都归 `monitoring_ended`（监测结束）。
RESOLUTION_BY_REASON: dict[str, str] = {
    nodata_service.REASON_RESUMED: alerts_service.RESOLUTION_DATA_RESUMED,
    nodata_service.REASON_MONITORING_ENDED: alerts_service.RESOLUTION_MONITORING_ENDED,
}
#: 兜底收口原因
FALLBACK_RESOLUTION = alerts_service.RESOLUTION_MONITORING_ENDED

#: 单条读取事实允许的最大陈旧时间（秒）。超过即视为不新鲜（`stale=True`），
#: 判定归 `unknown`——陈旧观测既不能证明空读，也不能证明来数。
_READ_FACT_STALE_SEC = 120.0

#: `dfc_execution.status` 里仍需要监测的取值（与 `execution.ACTIVE_STATUSES` 同口径）
_MONITORED_EXECUTION_STATUSES = ("queued", "running")

#: 进程内监测器登记表：`execution_id -> SourceNoDataMonitor`。
#: 计时状态只在内存（契约边界：不做计时持久化），所以必须由常驻进程反复调用
#: :func:`tick_execution_monitors`；进程重启后计数从头再来，只会**推迟**告警，不会误报。
_MONITORS: dict[str, "SourceNoDataMonitor"] = {}


def resolution_reason(reason: str) -> str:
    """把判定理由收敛到 `alerts` 的收口原因闭集。"""
    return RESOLUTION_BY_REASON.get(str(reason or ""), FALLBACK_RESOLUTION)


def alert_title(plan: NoDataPlan | None = None) -> str:
    """告警标题：带步骤标识便于运维定位，但只放 step_id（非客户数据）。"""
    step_id = plan.step_ids[0] if plan and plan.step_ids else ""
    return f"{ALERT_TITLE}（{step_id}）" if step_id else ALERT_TITLE


def alert_target(execution_id: str, resource_id: str) -> str:
    return f"{execution_id}/{resource_id}"


def safe_message(fact: Mapping[str, Any]) -> str:
    """告警正文：说清「为什么报警 + 该查什么」，只写秒数事实，不含连接信息与客户数据。

    按 `docs/impl/handler-conventions.md` §5：不出现 HTTP 码、错误码、字段名、表名；
    用业务语言解释因果与下一步该检查的地方（§9.15 脱敏）。
    """
    elapsed = fact.get("elapsed_sec")
    threshold = fact.get("threshold_sec")
    try:
        elapsed_text = f"{int(float(elapsed))} 秒"
    except (TypeError, ValueError):
        elapsed_text = "超过阈值的时间"
    try:
        threshold_text = f"（阈值 {int(float(threshold))} 秒）"
    except (TypeError, ValueError):
        threshold_text = ""
    return (
        f"已连续 {elapsed_text} 没有从数据源读到任何新记录{threshold_text}。"
        "这通常说明数据源已经停止产出，或者读取连接已经中断。"
        "请先确认数据源是否仍在产生数据，再检查读取任务的连接是否正常。"
    )


def alert_evidence(
    fact: Mapping[str, Any],
    plan: NoDataPlan | None = None,
    *,
    flow_id: str | None = None,
) -> dict[str, Any]:
    """证据引用：只填 `alerts._EVIDENCE_KEYS` 白名单里的键（其余会被丢弃）。"""
    evidence: dict[str, Any] = {
        "resource_type": nodata_service.RESOURCE_KIND,
        "resource_id": str(fact.get("resource_id") or ""),
        "execution_id": str(fact.get("execution_id") or ""),
        "code": str(fact.get("reason") or ""),
        "state": "no_data" if fact.get("condition_state") == nodata_service.CONDITION_ACTIVE else "resumed",
    }
    step_id = fact.get("step_id") or (plan.step_ids[0] if plan and plan.step_ids else "")
    if step_id:
        evidence["step_id"] = str(step_id)
    if flow_id:
        evidence["flow_id"] = str(flow_id)
    return evidence


async def apply_fact(
    db: Any,
    fact: Mapping[str, Any],
    *,
    plan: NoDataPlan | None = None,
    execution_id: str | None = None,
    workspace_id: str | None = None,
    flow_id: str | None = None,
    trace_id: str | None = None,
) -> dict[str, Any] | None:
    """把一条判定事实落成告警行：active → ensure，resolved → resolve。

    返回 None 表示「无事可做」（不支持的 condition_state，或收口时本来就没有
    active 行——后者是重复上报数据恢复，不算错，与 `resolve_source_alert`
    的约定一致）。
    """
    resolved_execution = str(fact.get("execution_id") or execution_id or "").strip()
    resource_id = str(fact.get("resource_id") or "").strip()
    if not resolved_execution or not resource_id:
        return None
    state = str(fact.get("condition_state") or "").strip().lower()
    if state == nodata_service.CONDITION_ACTIVE:
        return await alerts_service.ensure_source_alert(
            db,
            execution_id=resolved_execution,
            resource_id=resource_id,
            title=alert_title(plan),
            level=str(fact.get("severity") or nodata_service.DEFAULT_SEVERITY),
            target=alert_target(resolved_execution, resource_id),
            workspace_id=workspace_id,
            flow_id=flow_id,
            step_id=str(fact.get("step_id") or (plan.step_ids[0] if plan and plan.step_ids else ""))
            or None,
            component="dfc-worker",
            role="worker",
            trace_id=trace_id,
            safe_message=safe_message(fact),
            evidence=alert_evidence(fact, plan, flow_id=flow_id),
        )
    if state == nodata_service.CONDITION_RESOLVED:
        return await alerts_service.resolve_source_alert(
            db,
            execution_id=resolved_execution,
            resource_id=resource_id,
            resolution_reason=resolution_reason(str(fact.get("reason") or "")),
        )
    return None


async def apply_facts(
    db: Any,
    facts: Iterable[Mapping[str, Any]],
    plans: Sequence[NoDataPlan] | None = None,
    *,
    execution_id: str,
    workspace_id: str | None = None,
    flow_id: str | None = None,
    trace_id: str | None = None,
) -> list[dict[str, Any]]:
    """批量落库；顺序照判定顺序（同一逻辑 source 不会同时出现 open 与 resolve）。"""
    by_resource = {plan.resource_id: plan for plan in plans or ()}
    touched: list[dict[str, Any]] = []
    for fact in facts:
        row = await apply_fact(
            db,
            fact,
            plan=by_resource.get(str(fact.get("resource_id") or "")),
            execution_id=execution_id,
            workspace_id=workspace_id,
            flow_id=flow_id,
            trace_id=trace_id,
        )
        if row is not None:
            touched.append(row)
    return touched


# --- 运行期观测 ------------------------------------------------------------


async def observe_steps(
    db: Any,
    plans: Sequence[NoDataPlan],
    *,
    execution_id: str,
    seen_rows: Mapping[str, int] | None = None,
    observed_at: float | None = None,
) -> tuple[dict[str, SourceObservation], dict[str, int]]:
    """从 step 上报的可信读取事实生成每个逻辑 source 的观测。

    事实来自 `dfc_ipc_receipt.result_json.read_facts`：step 子进程随既有进度上报
    通道带上逐分区读取事实，父进程连同 `epoch` / `event_seq` 落进收据。这里对每个
    step 取**最新一条**（`epoch`、`event_seq` 最大）收据，逐分区事实映射成
    :class:`ShardObservation`。

    可信口径（任一不满足即该分片判 `unknown`，`records=None`）：

    - 没有收据 / 收据不是进度事实 / 没有 `read_facts`（旧格式消息、批式源）→ 未知；
    - `read_facts` 为空 → 该 step 应读分区未知 → 未知；
    - 事实不健康（`poll_ok=False`）→ 未知（读取失败不能当空读）；
    - 事实过旧（观测时刻距今超过 `_READ_FACT_STALE_SEC`）→ `stale=True` → 未知。

    只有「全部分区都稳定分配、读取轮询健康、观测新鲜、无背压/暂停」时，事实的
    `records`（0=成功空读、>0=来数）才参与判定；`records=None` 的分区也归未知。

    `seen_rows` 与第二个返回值为**兼容旧签名**保留（旧口径按行数增量推断，现已废弃）；
    第二个返回值恒为空字典。
    """
    step_ids = sorted({step_id for plan in plans for step_id in plan.step_ids})
    receipts: dict[str, Any] = {}
    if step_ids:
        rows = await db.fetch_all(
            "SELECT step_id, epoch, event_seq, result_json FROM dfc_ipc_receipt"
            " WHERE execution_id = %s AND step_id = ANY(%s)"
            " ORDER BY step_id, epoch DESC, event_seq DESC",
            (execution_id, step_ids),
        )
        for row in rows:
            # 结果按 step_id 聚到第一条即 epoch/event_seq 最大的那条
            receipts.setdefault(str(row["step_id"]), row.get("result_json"))

    stamp = time.time() if observed_at is None else float(observed_at)
    observations: dict[str, SourceObservation] = {}
    for plan in plans:
        shards: list[ShardObservation] = []
        for step_id in plan.step_ids:
            shards.extend(_shards_from_receipt(step_id, receipts.get(step_id), stamp))
        observations[plan.resource_id] = SourceObservation(
            shards=tuple(shards), observed_at=stamp
        )
    return observations, {}


def _decode_result_json(raw: Any) -> Any:
    """`result_json` 可能是 dict（psycopg 已解析 JSONB）或 str（个别驱动返回文本）。"""
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except Exception:  # noqa: BLE001 - 解码失败按不可信处理
            return None
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except Exception:  # noqa: BLE001 - 非 JSON 文本按不可信处理
            return None
    return raw


def _shards_from_receipt(
    step_id: str, raw: Any, stamp: float
) -> list[ShardObservation]:
    """把一条 step 收据里的 `read_facts` 转成分片观测；不可信时返回单条未知分片。"""
    unknown = [ShardObservation(partition_id=step_id, records=None)]
    payload = _decode_result_json(raw)
    if not isinstance(payload, dict):
        return unknown
    facts = payload.get("read_facts")
    if not isinstance(facts, list) or not facts:
        # 旧格式消息 / 批式源 / 读取失败未产生事实：一律未知
        return unknown
    shards: list[ShardObservation] = []
    for fact in facts:
        if not isinstance(fact, dict):
            return unknown
        observed = fact.get("observed_at")
        stale = False
        if isinstance(observed, (int, float)):
            stale = (stamp - float(observed)) > _READ_FACT_STALE_SEC
        shards.append(
            ShardObservation(
                partition_id=str(fact.get("partition") or step_id),
                assigned=bool(fact.get("assigned", True)),
                poll_healthy=bool(fact.get("poll_ok", True)),
                pending_records=bool(fact.get("backpressure", False)),
                paused=bool(fact.get("paused", False)),
                stale=stale,
                records=fact.get("records"),
            )
        )
    return shards


class SourceNoDataMonitor:
    """一次 execution 的无数据监测器：持计时状态，逐次 tick 落库。

    用法（父进程 / 调度）：

    >>> monitor = await SourceNoDataMonitor.load(db, execution_id)
    >>> await monitor.tick(db)          # 定时调用：观测 → 判定 → ensure/resolve
    >>> await monitor.close(db)          # execution 结束 / 停止监测

    计时状态只在本对象里，不落库（第一阶段已把「不做计时持久化」写进契约边界）。
    """

    def __init__(
        self,
        execution_id: str,
        plans: Sequence[NoDataPlan] = (),
        *,
        workspace_id: str | None = None,
        flow_id: str | None = None,
        trace_id: str | None = None,
        notes: Sequence[NoDataPlanNote] = (),
    ) -> None:
        self.execution_id = str(execution_id or "")
        self.plans = list(plans)
        self.workspace_id = workspace_id
        self.flow_id = flow_id
        self.trace_id = trace_id
        #: 不产监测计划的冻结 source 及其原因（拒绝项见 `refusals`），审计用。
        self.notes = tuple(notes)
        self.timings: dict[str, NoDataTiming] = {}
        self._seen_rows: dict[str, int] = {}

    @classmethod
    def from_snapshot(
        cls,
        execution_id: str,
        snapshot: Mapping[str, Any],
        **kwargs: Any,
    ) -> "SourceNoDataMonitor":
        """按冻结快照建监测器：只收通过运行期资格门禁的计划。"""
        plan_set = nodata_service.frozen_plan_set(snapshot)
        return cls(
            execution_id,
            plan_set.plans,
            notes=plan_set.notes,
            **kwargs,
        )

    @classmethod
    async def load(cls, db: Any, execution_id: str, **kwargs: Any) -> "SourceNoDataMonitor":
        """按 execution 读**冻结**快照里的计划（不回读草稿，契约 §9.4）。

        资格按冻结的源类型/读取模式/可信空轮询能力判定，不回查当前数据源类型；
        当前授权撤销仍生效（适配层查 `dfc_workspace_reference`）。拒绝原因进
        `notes` 并在取计划时落审计日志，不会静默退化成永久 unknown。
        """
        plan_set = await no_data_adapter.load_plan_set(db, execution_id)
        return cls(execution_id, plan_set.plans, notes=plan_set.notes, **kwargs)

    @property
    def enabled(self) -> bool:
        return bool(self.plans)

    @property
    def refusals(self) -> tuple[NoDataPlanNote, ...]:
        """被拒绝（材料缺失/矛盾、历史非法启用、授权撤销…）的冻结 source。"""
        return tuple(note for note in self.notes if note.refused)

    async def observe(self, db: Any, *, now: float | None = None) -> dict[str, SourceObservation]:
        observations, self._seen_rows = await observe_steps(
            db,
            self.plans,
            execution_id=self.execution_id,
            seen_rows=self._seen_rows,
            observed_at=now,
        )
        return observations

    async def tick(
        self,
        db: Any,
        observations: Mapping[str, SourceObservation] | None = None,
        *,
        now: float | None = None,
    ) -> list[dict[str, Any]]:
        """判定一次并落库；`observations` 缺省时用 `observe` 的库内事实。"""
        if not self.plans:
            return []
        stamp = time.time() if now is None else float(now)
        if observations is None:
            observations = await self.observe(db, now=stamp)
        facts, self.timings = nodata_service.evaluate_plans(
            self.plans,
            observations,
            self.timings,
            execution_id=self.execution_id,
            now=stamp,
        )
        return await apply_facts(
            db,
            facts,
            self.plans,
            execution_id=self.execution_id,
            workspace_id=self.workspace_id,
            flow_id=self.flow_id,
            trace_id=self.trace_id,
        )

    async def close(
        self,
        db: Any,
        *,
        reason: str = nodata_service.REASON_MONITORING_ENDED,
    ) -> list[dict[str, Any]]:
        """结束监测：把已开的告警显式收口（`monitoring_ended`）。"""
        if not self.plans:
            return await alerts_service.resolve_execution_sources(
                db,
                execution_id=self.execution_id,
                resolution_reason=resolution_reason(reason),
            )
        facts, self.timings = nodata_service.close_execution(
            self.plans, self.timings, execution_id=self.execution_id, reason=reason
        )
        return await apply_facts(
            db,
            facts,
            self.plans,
            execution_id=self.execution_id,
            workspace_id=self.workspace_id,
            flow_id=self.flow_id,
            trace_id=self.trace_id,
        )


async def resolve_execution_monitoring(
    db: Any,
    execution_id: str,
    *,
    reason: str = alerts_service.RESOLUTION_MONITORING_ENDED,
    plans: Sequence[NoDataPlan] | None = None,
    timings: Mapping[str, NoDataTiming] | None = None,
    workspace_id: str | None = None,
    flow_id: str | None = None,
    trace_id: str | None = None,
) -> list[dict[str, Any]]:
    """execution 结束 / 停止监测时的批量收口。

    没有计时状态可用（进程重启、调用方只想要终态收口）时直接按存量 active 行
    收口（`resolve_execution_sources`），不依赖快照里还有没有这条计划。
    """
    if plans:
        monitor = SourceNoDataMonitor(
            execution_id,
            plans,
            workspace_id=workspace_id,
            flow_id=flow_id,
            trace_id=trace_id,
        )
        monitor.timings = dict(timings or {})
        return await monitor.close(db, reason=reason)
    return await alerts_service.resolve_execution_sources(
        db, execution_id=execution_id, resolution_reason=reason
    )


def reset_monitors() -> None:
    """清空进程内登记表（进程重启 / 测试之间隔离用）。"""
    _MONITORS.clear()


async def tick_execution_monitors(
    db: Any, *, limit: int = 20, now: float | None = None
) -> list[dict[str, Any]]:
    """对在跑的执行各判定一次无数据并落库；返回本次产生/收口的告警行。

    这是运行期唯一入口，一行就能挂到调度的一拍里（`dfc/cli/scheduler.py` 在
    `dispatch.finalize_ready_executions` 之后调它即可）。语义：

    - 首次见到某个执行：按**冻结快照**建监测器（`SourceNoDataMonitor.load`），
      资格按冻结的源类型/读取模式/可信空轮询能力判定；快照里没有 `no_data_alert`
      的执行不进登记表，每拍只多一次快照读。被拒绝的冻结 source（材料缺失/矛盾、
      历史非法启用、授权撤销）不产计划，原因已在 `load_plan_set` 落审计日志；
      这类执行仍进登记表，以便结束时把可能的陈旧 active 告警收口；
    - 已在登记表里的执行：`tick` 推进计时，到阈值建告警、数据恢复收口；
    - 本次没再出现（已终态 / 已被停止）的执行：`close` 按 `monitoring_ended`
      收口并移出登记表，避免「执行结束了、告警还挂着」。

    计时状态只在内存，因此进程重启后计数从头开始——只会推迟告警，不会误报；
    每拍的库开销是「1 次执行清单查询 + 每个执行 1 次 IPC 收据查询」。
    """
    limit = max(1, int(limit))
    rows = await db.fetch_all(
        "SELECT id, workspace_id, flow_id, trace_id FROM dfc_execution"
        " WHERE status = ANY(%s) ORDER BY started_at DESC LIMIT %s",
        (list(_MONITORED_EXECUTION_STATUSES), limit),
    )
    events: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        execution_id = str(row.get("id") or "")
        if not execution_id:
            continue
        seen.add(execution_id)
        monitor = _MONITORS.get(execution_id)
        if monitor is None:
            monitor = await SourceNoDataMonitor.load(
                db,
                execution_id,
                workspace_id=row.get("workspace_id"),
                flow_id=row.get("flow_id"),
                trace_id=row.get("trace_id"),
            )
            if not monitor.enabled and not monitor.refusals:
                continue
            _MONITORS[execution_id] = monitor
        events.extend(await monitor.tick(db, now=now))
    for execution_id in [key for key in _MONITORS if key not in seen]:
        monitor = _MONITORS.pop(execution_id)
        events.extend(await monitor.close(db))
    return events


__all__ = [
    "ALERT_TITLE",
    "FALLBACK_RESOLUTION",
    "RESOLUTION_BY_REASON",
    "SourceNoDataMonitor",
    "alert_evidence",
    "alert_target",
    "alert_title",
    "apply_fact",
    "apply_facts",
    "observe_steps",
    "reset_monitors",
    "resolution_reason",
    "resolve_execution_monitoring",
    "safe_message",
    "tick_execution_monitors",
]
