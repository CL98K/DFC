"""`source.no_data_alert`：写入校验、冻结期校验与运行期判定事实（D-100 第一阶段）。

范围（刻意收窄）：
- 只产出「是否应当告警 / 是否应当 resolve」的**结构化事实**，不写 `dfc_alert`，不碰
  任何告警仓储；落库与去重由第二阶段在 `dfc/services/system/alerts.py` 完成。
- 配置只挂在 flow extract 节点的 `spec.read_json.no_data_alert`，**不新增数据源级
  第二份配置**（不建 `dfc_datasource_spec`）。

契约依据：`docs/design/接口契约.md` `:966` 的 `no_data_alert` 与 Kafka 汇总两条，
`docs/design/未决项.md` 的「source 无数据预警」行（身份、resolve 原因、重启不续计）。

本模块是纯计算模块：无 I/O、无全局状态，判定函数全部可直接单测。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Iterable, Mapping, Sequence

# --- 配置形状 --------------------------------------------------------------

NO_DATA_KEY = "no_data_alert"

SEVERITIES: tuple[str, ...] = ("critical", "warning", "info")
DEFAULT_SEVERITY = "warning"

DEFAULT_TIMEOUT_SEC = 300
MIN_TIMEOUT_SEC = 60
MAX_TIMEOUT_SEC = 604800

DEFAULT_STARTUP_GRACE_SEC = 300
MIN_GRACE_SEC = 0
MAX_GRACE_SEC = 604800

#: 只有 continuous 且具有可信 idle 观测能力的源才允许开启；首发仅 Kafka（契约 `:966`）。
CONTINUOUS_SOURCE_TYPES: tuple[str, ...] = ("kafka",)

ALLOWED_KEYS: tuple[str, ...] = ("enabled", "timeout_sec", "startup_grace_sec", "severity")
EXPLICIT_WHEN_ENABLED: tuple[str, ...] = ("timeout_sec", "startup_grace_sec", "severity")

# --- 事实身份（与未决项一致，供第二阶段直接落库） --------------------------

RESOURCE_KIND = "flow_source"
ALERT_TYPE = "source.no_data"

CONDITION_ACTIVE = "active"
CONDITION_RESOLVED = "resolved"

#: 判定动作：`none` 无事发生，`open` 应开/复用 active 告警，`resolve` 应恢复，
#: `unknown` 观测不可信（保持现状，既不 resolve 也不新判）。
ACTION_NONE = "none"
ACTION_OPEN = "open"
ACTION_RESOLVE = "resolve"
ACTION_UNKNOWN = "unknown"

#: resolve / 不判定的原因（写入事实，便于第二阶段与运维侧解释）。
REASON_DISABLED = "disabled"
REASON_GRACE = "startup_grace"
REASON_TIMEOUT = "no_data_timeout"
REASON_STILL_IDLE = "still_idle"
REASON_RESUMED = "data_resumed"
REASON_MONITORING_ENDED = "monitoring_ended"
REASON_REBALANCE = "rebalance"
REASON_BACKPRESSURE = "backpressure"
REASON_PAUSED = "paused"
REASON_POLL_LOST = "poll_lost"
REASON_UNKNOWN = "observation_unknown"
REASON_NO_PARTITION = "no_partition"

_RESOLVE_REASONS = (REASON_RESUMED, REASON_MONITORING_ENDED)


class NoDataAlertError(ValueError):
    """`no_data_alert` 不合法；调用方转成既有的 `400 flow.invalid_inputs`。"""


# --- 写入校验 --------------------------------------------------------------


def normalize_no_data_alert(step_id: str, raw: Any) -> dict[str, Any] | None:
    """校验并规范化 `read.no_data_alert`；缺省（None）表示关闭，返回 None。

    形状不对、取值越界、开启却漏项都抛 `NoDataAlertError`，**不静默忽略**
    （契约 `:966`）。返回对象保留四个键的完整形态，便于随 `read_json` 原样冻结。
    """
    if raw is None:
        return None
    where = f"{step_id}.read.{NO_DATA_KEY}"
    if not isinstance(raw, dict):
        raise NoDataAlertError(f"{where} 必须是对象")

    unknown = sorted(str(key) for key in raw if key not in ALLOWED_KEYS)
    if unknown:
        raise NoDataAlertError(f"{where} 含未知字段 {'、'.join(unknown)}")

    if "enabled" not in raw:
        raise NoDataAlertError(f"{where}.enabled 必填（布尔）")
    enabled = raw["enabled"]
    if not isinstance(enabled, bool):
        raise NoDataAlertError(f"{where}.enabled 必须是布尔值")

    if enabled:
        missing = [key for key in EXPLICIT_WHEN_ENABLED if key not in raw]
        if missing:
            raise NoDataAlertError(f"{where} 开启时必须显式提供 {'、'.join(missing)}")

    timeout = _int_in_range(
        raw.get("timeout_sec", DEFAULT_TIMEOUT_SEC),
        f"{where}.timeout_sec",
        MIN_TIMEOUT_SEC,
        MAX_TIMEOUT_SEC,
    )
    grace = _int_in_range(
        raw.get("startup_grace_sec", DEFAULT_STARTUP_GRACE_SEC),
        f"{where}.startup_grace_sec",
        MIN_GRACE_SEC,
        MAX_GRACE_SEC,
    )
    severity = raw.get("severity", DEFAULT_SEVERITY)
    if not isinstance(severity, str) or severity not in SEVERITIES:
        raise NoDataAlertError(f"{where}.severity 只能是 {'|'.join(SEVERITIES)}")
    return {
        "enabled": enabled,
        "timeout_sec": timeout,
        "startup_grace_sec": grace,
        "severity": severity,
    }


def assert_source_supported(
    step_id: str, alert: Mapping[str, Any] | None, *, datasource_type: str | None
) -> None:
    """有限批源 / 不具备可信 idle 观测的源开启预警 → 拒绝（保存与发布都跑同一函数）。"""
    if not alert or not alert.get("enabled"):
        return
    where = f"{step_id}.read.{NO_DATA_KEY}"
    kind = (datasource_type or "").strip().lower()
    if kind not in CONTINUOUS_SOURCE_TYPES:
        supported = "、".join(CONTINUOUS_SOURCE_TYPES)
        raise NoDataAlertError(
            f"{where} 只允许 continuous 且具有可信 idle 观测能力的源；"
            f"当前数据源类型 {datasource_type or '未知'} 不支持（首发仅 {supported}）"
        )


def validate_read_no_data_alert(
    step_id: str, read: Mapping[str, Any], *, datasource_type: str | None
) -> dict[str, Any] | None:
    """规范化 + 源类型校验的组合入口（保存期与发布期共用）。"""
    alert = normalize_no_data_alert(step_id, read.get(NO_DATA_KEY))
    assert_source_supported(step_id, alert, datasource_type=datasource_type)
    return alert


def _int_in_range(value: Any, where: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise NoDataAlertError(f"{where} 必须是整数")
    if not low <= value <= high:
        raise NoDataAlertError(f"{where} 必须在 {low}..{high}")
    return int(value)


# --- 运行期观测与判定 ------------------------------------------------------


@dataclass(frozen=True)
class ShardObservation:
    """单个已展开分片（partition）的一次观测。

    所有字段都描述「本次观测是否可信、是否读到新记录」，D-100 的判定只用这些事实，
    不直接读 Kafka 客户端状态。
    """

    partition_id: str
    assigned: bool = True
    poll_healthy: bool = True
    pending_records: bool = False
    paused: bool = False
    stale: bool = False
    records: int | None = 0

    def classify(self) -> tuple[bool, bool, str]:
        """→ (eligible, has_data, blocker)。blocker 仅在不可判定时有意义。"""
        if self.records is None or self.stale:
            return False, False, REASON_UNKNOWN
        if not self.assigned:
            return False, False, REASON_REBALANCE
        if self.paused:
            return False, False, REASON_PAUSED
        if not self.poll_healthy:
            return False, False, REASON_POLL_LOST
        if self.pending_records:
            return False, False, REASON_BACKPRESSURE
        return True, int(self.records) > 0, ""


@dataclass(frozen=True)
class SourceObservation:
    """逻辑画布 source 的一次汇总观测（Kafka 按 source 汇总，不按分片分别告警）。"""

    shards: tuple[ShardObservation, ...] = ()
    observed_at: float = 0.0

    def aggregate(self) -> tuple[bool, bool, str]:
        """→ (eligible, has_data, blocker)：全部分片可信 eligible 且均空才可判空。"""
        if not self.shards:
            return False, False, REASON_NO_PARTITION
        has_data = False
        blocker = ""
        for shard in self.shards:
            eligible, shard_has_data, shard_blocker = shard.classify()
            has_data = has_data or shard_has_data
            if not eligible and not blocker:
                blocker = shard_blocker
        if has_data:
            # 任一分区来数即恢复整体 source；即便其它分片不可信，也不用继续计时。
            return True, True, ""
        if blocker:
            return False, False, blocker
        return True, False, ""


@dataclass(frozen=True)
class NoDataTiming:
    """一次 execution 内某逻辑 source 的计时状态（由调用方持久化后回传，函数保持纯）。"""

    empty_since: float | None = None
    alert_active: bool = False

    def with_empty_since(self, value: float | None) -> "NoDataTiming":
        return replace(self, empty_since=value)

    def with_alert(self, active: bool) -> "NoDataTiming":
        return replace(self, alert_active=active)


@dataclass(frozen=True)
class NoDataDecision:
    """判定结果：既给出动作，也给出可直接转成告警事实的上下文。"""

    action: str
    reason: str
    timing: NoDataTiming
    condition_state: str | None = None
    elapsed_sec: float | None = None
    threshold_sec: float | None = None
    severity: str = DEFAULT_SEVERITY

    @property
    def should_notify(self) -> bool:
        return self.action in (ACTION_OPEN, ACTION_RESOLVE)


def alert_threshold_sec(alert: Mapping[str, Any]) -> int:
    """总阈值 = 启动宽限 + 超时时长。

    契约只定义了「grace 内不判定」「timeout 内无数据即判定」，没有写两者是否叠加。
    这里取叠加语义：`startup_grace_sec` 是开始计时的前置宽限，`timeout_sec` 是宽限
    结束后的连续空时长。**该取舍已列入「待设计确认」**（见交付报告）。
    """
    grace = int(alert.get("startup_grace_sec", DEFAULT_STARTUP_GRACE_SEC))
    timeout = int(alert.get("timeout_sec", DEFAULT_TIMEOUT_SEC))
    return grace + timeout


def evaluate_no_data(
    alert: Mapping[str, Any] | None,
    observation: SourceObservation,
    timing: NoDataTiming,
    *,
    now: float,
) -> NoDataDecision:
    """纯判定：宽限期内不判定、超时开告警、来数 resolve、观测不可信 ⇒ unknown。

    关键语义（未决项）：
    - 计时起点是「source 转为全 eligible 的时刻」，不累计、不跨重启；
    - 任一分片不可信（rebalance / poll 失联 / 背压 / 暂停 / 观测缺失）→ `unknown`，
      既不新开也不 resolve；重新全 eligible 时 `empty_since` 归零，重新走 grace；
    - 来数即 resolve 整体 source；
    - 已 active 且仍空 → `none`（同一 active 告警不重复产生事件）。
    """
    if not alert or not alert.get("enabled"):
        return NoDataDecision(
            action=ACTION_NONE,
            reason=REASON_DISABLED,
            timing=NoDataTiming(empty_since=None, alert_active=False),
            severity=DEFAULT_SEVERITY,
        )

    severity = str(alert.get("severity") or DEFAULT_SEVERITY)
    threshold = alert_threshold_sec(alert)
    eligible, has_data, blocker = observation.aggregate()

    if has_data:
        if timing.alert_active:
            return NoDataDecision(
                action=ACTION_RESOLVE,
                reason=REASON_RESUMED,
                condition_state=CONDITION_RESOLVED,
                timing=NoDataTiming(empty_since=None, alert_active=False),
                severity=severity,
            )
        return NoDataDecision(
            action=ACTION_NONE,
            reason=REASON_RESUMED,
            timing=NoDataTiming(empty_since=None, alert_active=False),
            severity=severity,
        )

    if not eligible:
        return NoDataDecision(
            action=ACTION_UNKNOWN,
            reason=blocker or REASON_UNKNOWN,
            timing=timing.with_empty_since(None),
            severity=severity,
        )

    #: 计时起点是「首次观测到全 eligible 且全空」的时刻；重新 eligible 即重新开始。
    started_at = now if timing.empty_since is None else float(timing.empty_since)
    elapsed = max(0.0, now - started_at)
    next_timing = timing.with_empty_since(started_at)

    if elapsed < threshold:
        reason = REASON_GRACE if elapsed < int(alert.get("startup_grace_sec", DEFAULT_STARTUP_GRACE_SEC)) else REASON_STILL_IDLE
        return NoDataDecision(
            action=ACTION_NONE,
            reason=reason,
            timing=next_timing,
            elapsed_sec=elapsed,
            threshold_sec=float(threshold),
            severity=severity,
        )

    if timing.alert_active:
        return NoDataDecision(
            action=ACTION_NONE,
            reason=REASON_STILL_IDLE,
            timing=next_timing,
            elapsed_sec=elapsed,
            threshold_sec=float(threshold),
            severity=severity,
        )

    return NoDataDecision(
        action=ACTION_OPEN,
        reason=REASON_TIMEOUT,
        condition_state=CONDITION_ACTIVE,
        timing=next_timing.with_alert(True),
        elapsed_sec=elapsed,
        threshold_sec=float(threshold),
        severity=severity,
    )


def close_monitoring(
    alert: Mapping[str, Any] | None,
    timing: NoDataTiming,
    *,
    reason: str = REASON_MONITORING_ENDED,
) -> NoDataDecision | None:
    """正常终止 / 禁用 / 停止监测：已开告警必须显式恢复，返回 None 表示无事可做。"""
    if not timing.alert_active:
        return None
    severity = str((alert or {}).get("severity") or DEFAULT_SEVERITY)
    return NoDataDecision(
        action=ACTION_RESOLVE,
        reason=reason,
        condition_state=CONDITION_RESOLVED,
        timing=NoDataTiming(empty_since=None, alert_active=False),
        severity=severity,
    )


# --- 事实落点（交给第二阶段） ----------------------------------------------


def decision_fact(
    *,
    execution_id: str,
    resource_id: str,
    decision: NoDataDecision,
    step_id: str | None = None,
) -> dict[str, Any] | None:
    """把判定转成告警事实；`none` / `unknown` 不产生事实。

    事实字段与未决项的身份定义一致：`execution_id + resource_kind=flow_source +
    resource_id + type=source.no_data` 至多一条 active；`step_id` 只作为可选详情。
    """
    if not decision.should_notify or decision.condition_state is None:
        return None
    fact: dict[str, Any] = {
        "execution_id": execution_id,
        "resource_id": resource_id,
        "resource_kind": RESOURCE_KIND,
        "type": ALERT_TYPE,
        "severity": decision.severity,
        "condition_state": decision.condition_state,
        "reason": decision.reason,
    }
    if step_id is not None:
        fact["step_id"] = step_id
    if decision.elapsed_sec is not None:
        fact["elapsed_sec"] = decision.elapsed_sec
    if decision.threshold_sec is not None:
        fact["threshold_sec"] = decision.threshold_sec
    return fact


def alert_identity(execution_id: str, resource_id: str) -> dict[str, str]:
    """第二阶段去重键：同一 execution 内同一逻辑 source 至多一条 active。"""
    return {
        "execution_id": execution_id,
        "resource_kind": RESOURCE_KIND,
        "resource_id": resource_id,
        "type": ALERT_TYPE,
    }


# --- 冻结快照 → 计划 -------------------------------------------------------


@dataclass(frozen=True)
class NoDataPlan:
    """从已冻结的 release 快照读出的一个逻辑 source 的预警计划。

    `resource_id` 是稳定画布 resource id（逻辑 source，不是 parallelism 展开的
    step/partition），`step_ids` 是它展开出的执行步骤，仅作详情。
    """

    resource_id: str
    step_ids: tuple[str, ...]
    ds_id: str
    table: str
    datasource_type: str | None
    alert: dict[str, Any]


def plans_from_snapshot(snapshot: Mapping[str, Any], *, strict: bool = False) -> list[NoDataPlan]:
    """从 release/execution 冻结快照提取预警计划；运行期只认快照，不回读草稿。

    快照节点形如 `{step_id, role, read|read_json: {...}}`（`release.py` 的 `read`、
    gate 候选的 `read_json` 都支持）。`strict=False`（运行期）对历史脏快照保持宽容：
    无法规范化就跳过，不阻断运行；`strict=True`（发布期）把配置问题抛给调用方。
    """
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list):
        return []
    plans: list[NoDataPlan] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        read = node.get("read")
        if not isinstance(read, dict):
            read = node.get("read_json")
        if not isinstance(read, dict):
            continue
        if NO_DATA_KEY not in read:
            continue
        step_id = str(node.get("step_id") or node.get("id") or "")
        if not step_id:
            continue
        try:
            alert = normalize_no_data_alert(step_id, read.get(NO_DATA_KEY))
        except NoDataAlertError:
            if strict:
                raise
            continue
        if not alert or not alert.get("enabled"):
            continue
        resource_id = str(node.get("resource_id") or node.get("source_id") or step_id)
        expanded = node.get("step_ids")
        step_ids = (
            tuple(str(item) for item in expanded)
            if isinstance(expanded, (list, tuple)) and expanded
            else (step_id,)
        )
        plans.append(
            NoDataPlan(
                resource_id=resource_id,
                step_ids=step_ids,
                ds_id=str(read.get("ds_id") or ""),
                table=str(read.get("table") or ""),
                datasource_type=_optional_text(node.get("datasource_type")),
                alert=alert,
            )
        )
    return plans


def evaluate_plans(
    plans: Iterable[NoDataPlan],
    observations: Mapping[str, SourceObservation],
    timings: Mapping[str, NoDataTiming],
    *,
    execution_id: str,
    now: float,
) -> tuple[list[dict[str, Any]], dict[str, NoDataTiming]]:
    """批量判定 → (事实列表, 新的计时状态)。状态由调用方持久化（第一阶段不做）。"""
    facts: list[dict[str, Any]] = []
    next_timings: dict[str, NoDataTiming] = {}
    for plan in plans:
        observation = observations.get(plan.resource_id) or SourceObservation()
        timing = timings.get(plan.resource_id) or NoDataTiming()
        decision = evaluate_no_data(plan.alert, observation, timing, now=now)
        next_timings[plan.resource_id] = decision.timing
        fact = decision_fact(
            execution_id=execution_id,
            resource_id=plan.resource_id,
            decision=decision,
            step_id=plan.step_ids[0] if plan.step_ids else None,
        )
        if fact is not None:
            facts.append(fact)
    return facts, next_timings


def close_execution(
    plans: Iterable[NoDataPlan],
    timings: Mapping[str, NoDataTiming],
    *,
    execution_id: str,
    reason: str = REASON_MONITORING_ENDED,
) -> tuple[list[dict[str, Any]], dict[str, NoDataTiming]]:
    """execution 正常终止 / 禁用 / 停止监测：把所有已开告警显式 resolve。"""
    facts: list[dict[str, Any]] = []
    next_timings: dict[str, NoDataTiming] = {}
    for plan in plans:
        timing = timings.get(plan.resource_id) or NoDataTiming()
        decision = close_monitoring(plan.alert, timing, reason=reason)
        if decision is None:
            next_timings[plan.resource_id] = timing
            continue
        next_timings[plan.resource_id] = decision.timing
        fact = decision_fact(
            execution_id=execution_id,
            resource_id=plan.resource_id,
            decision=decision,
            step_id=plan.step_ids[0] if plan.step_ids else None,
        )
        if fact is not None:
            facts.append(fact)
    return facts, next_timings


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


__all__ = [
    "ACTION_NONE",
    "ACTION_OPEN",
    "ACTION_RESOLVE",
    "ACTION_UNKNOWN",
    "ALERT_TYPE",
    "CONDITION_ACTIVE",
    "CONDITION_RESOLVED",
    "CONTINUOUS_SOURCE_TYPES",
    "DEFAULT_SEVERITY",
    "DEFAULT_STARTUP_GRACE_SEC",
    "DEFAULT_TIMEOUT_SEC",
    "MAX_GRACE_SEC",
    "MAX_TIMEOUT_SEC",
    "MIN_GRACE_SEC",
    "MIN_TIMEOUT_SEC",
    "NO_DATA_KEY",
    "NoDataAlertError",
    "NoDataDecision",
    "NoDataPlan",
    "NoDataTiming",
    "RESOURCE_KIND",
    "SEVERITIES",
    "ShardObservation",
    "SourceObservation",
    "alert_identity",
    "alert_threshold_sec",
    "assert_source_supported",
    "close_execution",
    "close_monitoring",
    "decision_fact",
    "evaluate_no_data",
    "evaluate_plans",
    "normalize_no_data_alert",
    "plans_from_snapshot",
    "validate_read_no_data_alert",
]
