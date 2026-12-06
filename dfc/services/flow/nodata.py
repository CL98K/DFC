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
    #: 冻结的读取模式（`continuous` / `bounded` …）；未冻结时为 None（按适配器默认）。
    read_mode: str | None = None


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


# --- 运行期冻结资格门禁（W-SOURCE-IDLE-GATE / 架构 §5.3.1） -----------------
#
# 台账第 79 条：`plans_from_snapshot` 只按形状筛，历史 `postgresql` 源仍被纳入监测
# → 观测恒为 unknown（永久「未知」）。运行期必须再核**执行冻结**的资格，并把
# 拒绝原因留在结构化字段里，而不是静默跳过或按当前数据源类型修复旧快照。

#: 冻结源类型 → 可信空轮询（idle / empty poll）能力。这是**适配器静态能力表**，
#: 不是当前数据源的状态：运行期只按冻结类型判资格，不回查 `dfc_datasource`。
IDLE_CAPABILITY_BY_TYPE: Mapping[str, bool] = {"kafka": True}

#: 视为「持续读取」的冻结读取模式。
#: 各源类型的**读取模式**（发布期冻结用）：continuous 常驻读；其余按有限批处理。
READ_MODE_BY_TYPE: Mapping[str, str] = {"kafka": "continuous"}
CONTINUOUS_READ_MODES: tuple[str, ...] = ("continuous",)

#: 有限批读取模式：读到头就结束，即使适配器有 idle 能力也不得监测。
FINITE_READ_MODES: tuple[str, ...] = (
    "bounded",
    "batch",
    "finite",
    "snapshot",
    "scheduled",
    "once",
)

#: 冻结材料里 `idle_capability` / `idle_capable` 的可接受取值（布尔值也接受）。
IDLE_CAPABILITY_TRUE: tuple[str, ...] = (
    "idle",
    "empty_poll",
    "trusted_empty_poll",
    "yes",
    "true",
)
IDLE_CAPABILITY_FALSE: tuple[str, ...] = ("none", "no", "false", "finite", "unsupported")

#: 拒绝原因：不产计划，但**必须**带安全原因（不静默跳过，也不制造永久 unknown）。
REJECT_ALERT_INVALID = "frozen_alert_invalid"
REJECT_MATERIAL_MISSING = "frozen_material_missing"
REJECT_MATERIAL_CONFLICT = "frozen_material_conflict"
REJECT_ILLEGAL_ENABLE = "frozen_illegal_enable"
REJECT_AUTHORIZATION_REVOKED = "authorization_revoked"

#: 合法的零计划原因：未启用监测（与「暂时观测未知」「被拒绝」严格区分）。
SKIP_DISABLED = "alert_disabled"

#: 属于「拒绝」的原因集合；其余原因（`SKIP_*`）是合法的零计划。
REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        REJECT_ALERT_INVALID,
        REJECT_MATERIAL_MISSING,
        REJECT_MATERIAL_CONFLICT,
        REJECT_ILLEGAL_ENABLE,
        REJECT_AUTHORIZATION_REVOKED,
    }
)


@dataclass(frozen=True)
class NoDataPlanNote:
    """一条**不产监测计划**的冻结 source 及其原因。

    `refused=True` 的是必须留安全原因的拒绝（材料缺失/矛盾、历史非法启用、配置非法、
    授权已撤销）；`refused=False` 的是合法零计划（未启用、已知不支持的 SQL/有限批源）。
    两者都不产生 `source.no_data` 计划，因此不会退化成「永久 unknown」的合法监测。
    """

    resource_id: str
    step_id: str
    reason: str
    detail: str
    datasource_type: str | None = None
    read_mode: str | None = None

    @property
    def refused(self) -> bool:
        return self.reason in REFUSAL_REASONS

    def as_dict(self) -> dict[str, Any]:
        """审计/日志用：稳定的扁平结构（键名不含 secret，不含观测数据）。"""
        return {
            "resource_id": self.resource_id,
            "step_id": self.step_id,
            "reason": self.reason,
            "detail": self.detail,
            "datasource_type": self.datasource_type,
            "read_mode": self.read_mode,
            "refused": self.refused,
        }


@dataclass(frozen=True)
class NoDataPlanSet:
    """一次冻结快照的门禁结果：可监测的计划 + 每条不产计划的冻结原因。"""

    plans: tuple[NoDataPlan, ...] = ()
    notes: tuple[NoDataPlanNote, ...] = ()

    @property
    def refusals(self) -> tuple[NoDataPlanNote, ...]:
        return tuple(note for note in self.notes if note.refused)

    @property
    def skipped(self) -> tuple[NoDataPlanNote, ...]:
        return tuple(note for note in self.notes if not note.refused)


def frozen_plan_set(
    snapshot: Mapping[str, Any],
    *,
    strict: bool = False,
    revoked_datasources: Iterable[str] = (),
    revoked_resources: Iterable[str] = (),
) -> NoDataPlanSet:
    """运行期唯一入口：按**执行冻结**的源类型/读取模式/可信空轮询能力出监测计划。

    与 :func:`plans_from_snapshot` 的分工：后者只按形状筛，供发布期使用；本函数再核
    冻结资格（架构 `:944`）：

    * 资格只看快照里冻结的 `datasource_type` / `read_mode` / `idle_capability`，
      **绝不回查当前数据源类型**——当前源被编辑不改旧执行的资格；
    * 冻结材料缺失或自相矛盾 → 拒绝该计划并留下原因（`REJECT_MATERIAL_*`），
      不猜 Kafka、不用当前类型修复旧快照；
    * 历史非法启用（冻结类型/模式本不支持却 `enabled=true`）→ 拒绝并留原因；
    * 合法冻结的 SQL / 有限批源若未启用 → 零计划（`SKIP_DISABLED`）；若历史非法启用
      （`enabled=true`）→ 拒绝（`REJECT_ILLEGAL_ENABLE`），不产生「永久 unknown」的监测；
    * `revoked_datasources` / `revoked_resources` 是调用方给出的**当前授权事实**
      （跨空间引用已撤销）；撤销优先于冻结资格，命中即拒绝（`authorization_revoked`）。

    `strict=True` 时拒绝改为抛 :class:`NoDataAlertError`（发布期/自检用）。
    """
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list):
        return NoDataPlanSet()
    revoked_ds = {text for text in map(_optional_text, revoked_datasources) if text}
    revoked_res = {text for text in map(_optional_text, revoked_resources) if text}
    plans: list[NoDataPlan] = []
    notes: list[NoDataPlanNote] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        read = node.get("read")
        if not isinstance(read, dict):
            read = node.get("read_json")
        if not isinstance(read, dict) or NO_DATA_KEY not in read:
            continue
        step_id = str(node.get("step_id") or node.get("id") or "")
        resource_id = str(node.get("resource_id") or node.get("source_id") or step_id)
        ds_id = str(read.get("ds_id") or "")
        try:
            alert = normalize_no_data_alert(step_id or resource_id, read.get(NO_DATA_KEY))
        except NoDataAlertError as exc:
            if strict:
                # 拒绝原因必须随异常一起走，不能只剩一句字段校验错误（审计要能定位口径）。
                raise NoDataAlertError(
                    f"{resource_id}.read.{NO_DATA_KEY} 被拒绝"
                    f"（{REJECT_ALERT_INVALID}）：{exc}"
                ) from exc
            notes.append(
                NoDataPlanNote(
                    resource_id=resource_id,
                    step_id=step_id,
                    reason=REJECT_ALERT_INVALID,
                    detail=str(exc),
                )
            )
            continue
        if not step_id:
            detail = "冻结节点缺 step_id，无法定位无数据预警的源"
            if strict:
                raise NoDataAlertError(
                    f"{resource_id}.read.{NO_DATA_KEY} 被拒绝（{REJECT_MATERIAL_MISSING}）：{detail}"
                )
            notes.append(
                NoDataPlanNote(
                    resource_id=resource_id,
                    step_id="",
                    reason=REJECT_MATERIAL_MISSING,
                    detail=detail,
                )
            )
            continue
        if not alert or not alert.get("enabled"):
            notes.append(
                NoDataPlanNote(
                    resource_id=resource_id,
                    step_id=step_id,
                    reason=SKIP_DISABLED,
                    detail="未启用无数据预警（enabled=false）",
                )
            )
            continue
        note, datasource_type, read_mode = _frozen_eligibility(
            node,
            read,
            resource_id=resource_id,
            step_id=step_id,
            ds_id=ds_id,
            revoked_datasources=revoked_ds,
            revoked_resources=revoked_res,
        )
        if note is not None:
            if strict and note.refused:
                raise NoDataAlertError(
                    f"{resource_id}.read.{NO_DATA_KEY} 被拒绝（{note.reason}）：{note.detail}"
                )
            notes.append(note)
            continue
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
                ds_id=ds_id,
                table=str(read.get("table") or ""),
                datasource_type=datasource_type,
                alert=alert,
                read_mode=read_mode,
            )
        )
    return NoDataPlanSet(plans=tuple(plans), notes=tuple(notes))


def frozen_source_material(datasource_type: str | None) -> dict[str, Any]:
    """发布期冻结用的源资格材料：`datasource_type` + `read_mode` + `idle_capability`。

    只在**发布建快照**时调用（此时读 `dfc_datasource.type` 是合法的「当时的类型」）；
    运行期一律读这份冻结值，绝不回查当前数据源（架构 §5.3.1）。类型未知/为空 → 空
    字典：宁可让运行期按「材料缺失」明确拒绝，也不在这里替它猜成 Kafka。
    """
    kind = _optional_text(datasource_type)
    if not kind:
        return {}
    kind = kind.lower()
    capable = IDLE_CAPABILITY_BY_TYPE.get(kind)
    return {
        "datasource_type": kind,
        "read_mode": READ_MODE_BY_TYPE.get(kind, "bounded"),
        "idle_capability": bool(capable),
    }


def _frozen_eligibility(
    node: Mapping[str, Any],
    read: Mapping[str, Any],
    *,
    resource_id: str,
    step_id: str,
    ds_id: str,
    revoked_datasources: Iterable[str],
    revoked_resources: Iterable[str],
) -> tuple[NoDataPlanNote | None, str | None, str | None]:
    """核一条冻结 source 的监测资格：返回 (不产计划的原因 | None, 源类型, 读取模式)。"""
    datasource_type, type_conflict = _frozen_field(node, read, "datasource_type")
    read_mode, mode_conflict = _frozen_field(node, read, "read_mode")
    capability, capability_conflict = _frozen_capability(node, read)

    def _note(reason: str, detail: str) -> tuple[NoDataPlanNote | None, str | None, str | None]:
        return (
            NoDataPlanNote(
                resource_id=resource_id,
                step_id=step_id,
                reason=reason,
                detail=detail,
                datasource_type=datasource_type,
                read_mode=read_mode,
            ),
            datasource_type,
            read_mode,
        )

    for detail in (type_conflict, mode_conflict, capability_conflict):
        if detail:
            return _note(REJECT_MATERIAL_CONFLICT, detail)
    if not datasource_type:
        return _note(
            REJECT_MATERIAL_MISSING,
            "冻结快照缺 datasource_type：不回查当前数据源类型、不按 Kafka 猜测",
        )
    if resource_id in revoked_resources or (ds_id and ds_id in revoked_datasources):
        return _note(
            REJECT_AUTHORIZATION_REVOKED,
            "当前授权已撤销（跨空间引用 state=revoked）：不得据此新建无数据监测计划",
        )
    capable = IDLE_CAPABILITY_BY_TYPE.get(datasource_type)
    if capable is None:
        return _note(
            REJECT_ILLEGAL_ENABLE,
            f"冻结源类型 {datasource_type} 不是 continuous 源（无可信空轮询能力），"
            "不得启用无数据预警；合法冻结的 SQL/有限批源不产生监测计划",
        )
    if capability is False:
        return _note(
            REJECT_MATERIAL_CONFLICT,
            f"冻结材料矛盾：类型 {datasource_type} 具备可信空轮询能力，"
            "但冻结 idle_capability=false",
        )
    if read_mode is not None and read_mode not in CONTINUOUS_READ_MODES:
        if read_mode in FINITE_READ_MODES:
            return _note(
                REJECT_ILLEGAL_ENABLE,
                f"冻结读取模式 {read_mode} 属有限批读取（读到头即结束），"
                "不得启用无数据预警",
            )
        return _note(
            REJECT_MATERIAL_CONFLICT,
            f"冻结读取模式 {read_mode!r} 无法识别（支持 continuous 与 "
            f"{'/'.join(FINITE_READ_MODES)}）",
        )
    return None, datasource_type, read_mode


def _frozen_field(
    node: Mapping[str, Any], read: Mapping[str, Any], key: str
) -> tuple[str | None, str | None]:
    """取一个冻结资格字段：`read.<key>` 与 node 级 `<key>` 都支持；矛盾时返回原因。"""
    seen: list[tuple[str, str]] = []
    for where, block in (("read", read), ("node", node)):
        if key not in block:
            continue
        value = _optional_text(block.get(key))
        if value is None:
            continue
        seen.append((where, value.lower()))
    if not seen:
        return None, None
    if len({value for _, value in seen}) > 1:
        shown = "、".join(f"{where}.{key}={value!r}" for where, value in seen)
        return None, f"冻结材料矛盾：{shown}"
    return seen[0][1], None


def _frozen_capability(
    node: Mapping[str, Any], read: Mapping[str, Any]
) -> tuple[bool | None, str | None]:
    """取冻结的可信空轮询能力；未冻结返回 (None, None)（按适配器静态能力表）。"""
    seen: list[tuple[str, bool]] = []
    problems: list[str] = []
    for where, block in (("read", read), ("node", node)):
        for key in ("idle_capability", "idle_capable"):
            if key not in block:
                continue
            value, problem = _capability_value(block.get(key))
            if problem:
                problems.append(f"{where}.{key} {problem}")
            elif value is not None:
                seen.append((where, value))
    if problems:
        return None, "冻结材料矛盾：" + "；".join(problems)
    if not seen:
        return None, None
    if len({value for _, value in seen}) > 1:
        shown = "、".join(f"{where}.idle_capability={value}" for where, value in seen)
        return None, f"冻结材料矛盾：{shown}"
    return seen[0][1], None


def _capability_value(value: Any) -> tuple[bool | None, str | None]:
    if isinstance(value, bool):
        return value, None
    text = _optional_text(value)
    if text is None:
        return None, None
    lowered = text.lower()
    if lowered in IDLE_CAPABILITY_TRUE:
        return True, None
    if lowered in IDLE_CAPABILITY_FALSE:
        return False, None
    return None, f"取值 {value!r} 无法识别"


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
    "CONTINUOUS_READ_MODES",
    "CONTINUOUS_SOURCE_TYPES",
    "DEFAULT_SEVERITY",
    "DEFAULT_STARTUP_GRACE_SEC",
    "DEFAULT_TIMEOUT_SEC",
    "FINITE_READ_MODES",
    "IDLE_CAPABILITY_BY_TYPE",
    "IDLE_CAPABILITY_FALSE",
    "IDLE_CAPABILITY_TRUE",
    "MAX_GRACE_SEC",
    "MAX_TIMEOUT_SEC",
    "MIN_GRACE_SEC",
    "MIN_TIMEOUT_SEC",
    "NO_DATA_KEY",
    "NoDataAlertError",
    "NoDataDecision",
    "NoDataPlan",
    "NoDataPlanNote",
    "NoDataPlanSet",
    "NoDataTiming",
    "READ_MODE_BY_TYPE",
    "REFUSAL_REASONS",
    "REJECT_ALERT_INVALID",
    "REJECT_AUTHORIZATION_REVOKED",
    "REJECT_ILLEGAL_ENABLE",
    "REJECT_MATERIAL_CONFLICT",
    "REJECT_MATERIAL_MISSING",
    "RESOURCE_KIND",
    "SEVERITIES",
    "SKIP_DISABLED",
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
    "frozen_plan_set",
    "frozen_source_material",
    "normalize_no_data_alert",
    "plans_from_snapshot",
    "validate_read_no_data_alert",
]
