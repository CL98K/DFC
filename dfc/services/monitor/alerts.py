"""service_log 容量（契约 §21 W-SERVICE-LOG-BOUNDS）的平台告警规则与限速闸门。

分工（不新增写者）：

* **事实来源**：``dfc/services/system/service_log.py`` 的登记闸门（256 槽位 / 1GiB
  全局预算）。它不写库、不改 429 语义，只在触发时调用可注入钩子
  （``service_log.set_capacity_alert_hook``）。
* **规则登记**：``dfc/services/monitor/write.py`` 的 ``PLATFORM_RULES`` 与
  ``dfc/store/schema/delta.sql`` §12.5 的库内登记表逐条一致；本模块只持有这条
  规则的**发送策略**，落库仍走受限函数 ``public.dfc_platform_health_alert_write``
  （monitor 角色只有 EXECUTE，没有 ``dfc_alert`` 任何表权限）。
* **去重**：库侧六元身份的部分唯一索引保证同一身份只有一段 active（重复调用只会
  续写/抑制）；本模块的 :class:`CapacityAlertGate` 只做**发送限速**——同一指纹
  24h 内不重复送，槽位真正释放到阈值以下后立即放行恢复。

契约原文（``docs/design/接口契约.md:2045``、``:2049``）：「新登记超限明确拒绝并
产生安全告警」「达到 256 仍无可安全回收槽位则 429 common.rate_limited 并限速安全
告警，不承诺无限重启都可立即登记」。因此 429 与告警是两条并列事实：告警失败、
钩子抛异常都不能改变 429 判定，也不能阻塞登记事务（钩子异常由调用方吞掉并记日志）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable

from dfc.common import timeutil
from dfc.services.monitor.write import (
    PLATFORM_MONITORING_REVISION,
    PLATFORM_RULE_VERSION,
    SERVICE_LOG_TARGET_ID,
    write_platform_health,
)

#: 规则 ID：与 ``write.PLATFORM_RULES``、``delta.sql`` §12.5 的登记名一致。
SERVICE_LOG_CAPACITY_RULE = "service_log_capacity"
#: 目标类别：槽位/预算耗尽属 host 预算事实，不冒充依赖故障（闭集内既有取值）。
SERVICE_LOG_CAPACITY_TARGET_KIND = "host_budget"
#: 目标登记 ID：唯一 spool 预算目标（API 单写者 spool）。
SERVICE_LOG_CAPACITY_TARGET = SERVICE_LOG_TARGET_ID
#: 槽位耗尽时的观测状态（闭集 ``budget_exceeded``），恢复用 ``healthy`` 收口。
SERVICE_LOG_CAPACITY_STATE_EXHAUSTED = "budget_exceeded"
#: 发送限速窗口：同一指纹 24h 内至多送一次（契约「限速安全告警」）。
SERVICE_LOG_CAPACITY_GRAIN = timedelta(hours=24)
#: 恢复阈值：槽位占用降到 ``256-16`` 以下才算真恢复（留余量，避免 GC 刚释放
#: 一两个槽位就在「耗尽/恢复」之间抖动）。
SERVICE_LOG_CAPACITY_RECOVERY_SLOTS = 240

# ── §6.3 平台规则的共享阈值（生产者 monitor.py 与规则登记共用同一份常量） ──
#: 采样新鲜窗口（秒）：最后可信 ``received_at``/启用时刻超此值即观测缺失
#: （``可观测性.md:225``「超 180s 无有效观测」）。
PLATFORM_SAMPLE_FRESH_SECONDS = 180
#: 连续「已完成」采样失败次数：达到即观测缺失（§6.3 第 6 行「连续 3 次」）。
PLATFORM_SAMPLE_FAILURE_THRESHOLD = 3
#: 连续超限次数：预算持续超限才算 fault/warning（§6.3 第 5 行「连续 3 次」）。
PLATFORM_BUDGET_EXCEED_THRESHOLD = 3
#: 恢复阈值：连续几次新鲜同向证据才收口（§6.3「连续 2 次」；依赖规则同值）。
PLATFORM_RECOVERY_THRESHOLD = 2
#: 平台事实采样间隔（秒）：§6.3「默认扫描周期 ≤10s」是巡检周期，身份/备份/预算
#: 这类低频事实按 60s（与 PG storage_bytes 的 60s 周期同口径）采样，不逐轮打库。
PLATFORM_FACTS_INTERVAL_SECONDS = 60.0


@dataclass
class ConsecutiveRuleGate:
    """连续 N 次同向证据才开/收口的阈值状态机（§6.3 的「连续 3 次」「连续 2 次」）。

    ``observe(exceeded)`` 返回 ``emit`` / ``pending`` / ``hold`` / ``resolve`` / ``idle``：
    只在真正跨越阈值时返回 ``emit``/``resolve``，避免每轮重复写库；跨单位/跨规则
    不共享实例（§6.3「不跨版本拼次数」）。
    """

    exceed_threshold: int = PLATFORM_BUDGET_EXCEED_THRESHOLD
    recovery_threshold: int = PLATFORM_RECOVERY_THRESHOLD
    exceed_count: int = field(default=0, init=False)
    recovery_count: int = field(default=0, init=False)
    active: bool = field(default=False, init=False)

    def observe(self, exceeded: bool) -> str:
        if exceeded:
            self.recovery_count = 0
            self.exceed_count += 1
            if self.exceed_count >= max(1, int(self.exceed_threshold)):
                if self.active:
                    return "hold"
                self.active = True
                return "emit"
            return "pending"
        self.exceed_count = 0
        if not self.active:
            self.recovery_count = 0
            return "idle"
        self.recovery_count += 1
        if self.recovery_count >= max(1, int(self.recovery_threshold)):
            self.active = False
            self.recovery_count = 0
            return "resolve"
        return "hold"


@dataclass
class SamplerChannelGate:
    """一条采样通道的观测缺失状态机：180s 失鲜或连续 3 次失败 → unknown。

    与 :class:`ConsecutiveRuleGate` 分开，因为通道的触发条件有两种（时间陈旧、
    连续失败），恢复条件只有一种（连续 2 次新鲜合法观测）——§6.3 第 6 行原文。
    """

    fresh_seconds: int = PLATFORM_SAMPLE_FRESH_SECONDS
    failure_threshold: int = PLATFORM_SAMPLE_FAILURE_THRESHOLD
    recovery_threshold: int = PLATFORM_RECOVERY_THRESHOLD
    last_success_at: datetime | None = field(default=None, init=False)
    failures: int = field(default=0, init=False)
    fresh_streak: int = field(default=0, init=False)
    active: bool = field(default=False, init=False)

    def success(self, now: datetime) -> None:
        self.last_success_at = now
        self.failures = 0
        self.fresh_streak += 1

    def failure(self) -> None:
        self.failures += 1
        self.fresh_streak = 0

    def stale(self, now: datetime, *, since: datetime | None = None) -> bool:
        anchor = self.last_success_at or since
        if anchor is None:
            return False
        return (now - anchor).total_seconds() > self.fresh_seconds

    def decide(self, now: datetime, *, since: datetime | None = None) -> str:
        """``emit``（转 unknown）/ ``resolve``（连续 2 次新鲜）/ ``idle``。"""

        missing = self.failures >= max(1, int(self.failure_threshold)) or self.stale(
            now, since=since
        )
        if missing:
            self.fresh_streak = 0
            if self.active:
                return "hold"
            self.active = True
            return "emit"
        if not self.active:
            return "idle"
        if self.fresh_streak >= max(1, int(self.recovery_threshold)):
            self.active = False
            return "resolve"
        return "hold"


def capacity_fingerprint(kind: str = "sources", limit: int = 0) -> str:
    """告警指纹：同一闸门（槽位 / 全局字节）在不同上限下互不覆盖。"""

    return f"{SERVICE_LOG_CAPACITY_RULE}:{str(kind or 'sources')}:{int(limit)}"


@dataclass
class CapacityAlertGate:
    """单个指纹的发送状态：``emit`` → 24h 内 ``suppress`` → 恢复 ``resolve``。"""

    grain: timedelta = SERVICE_LOG_CAPACITY_GRAIN
    recovery_slots: int = SERVICE_LOG_CAPACITY_RECOVERY_SLOTS
    active: bool = field(default=False, init=False)
    last_emit: datetime | None = field(default=None, init=False)

    def decide(self, used: int, limit: int, *, now: datetime | None = None) -> str:
        """返回 ``emit`` / ``suppress`` / ``resolve`` / ``idle``；纯函数式状态机。"""

        moment = now or timeutil.utcnow()
        used = int(used)
        limit = int(limit)
        if limit <= 0:
            return "idle"
        if used >= limit:
            if (
                self.active
                and self.last_emit is not None
                and moment - self.last_emit < self.grain
            ):
                return "suppress"
            self.active = True
            self.last_emit = moment
            return "emit"
        if not self.active:
            return "idle"
        threshold = min(int(self.recovery_slots), limit)
        if used < threshold:
            self.active = False
            self.last_emit = None
            return "resolve"
        return "idle"


def service_log_capacity_hook(
    used: int,
    limit: int,
    *,
    dsn: str,
    gate: CapacityAlertGate | None = None,
    kind: str = "sources",
    now: datetime | None = None,
    writer: Callable[..., dict[str, Any]] | None = None,
    evidence: int | None = None,
    resolve_when_idle: bool = False,
) -> dict[str, Any]:
    """把一次容量事实送进平台告警；返回写者结果（未发送时 ``action=skip``）。

    供 ``service_log.set_capacity_alert_hook`` 注入到组合根：钩子只做「按指纹限速
    + 调唯一写者」，不做阈值判断之外的事；429 仍由 service_log 自己抛。

    ``resolve_when_idle`` 供周期性健康观测使用：本进程闸门没有历史时（重启后
    库里可能已有活动段），低于恢复阈值就直接写 ``healthy``——库函数对不存在的
    活动段返回 ``action=none``，写健康值是幂等的安全 no-op，不需要读告警表。
    """

    gate = gate or CapacityAlertGate()
    write = writer or write_platform_health
    observed_evidence = int(used if evidence is None else evidence)
    decision = gate.decide(used, limit, now=now)
    if decision == "emit":
        result = write(
            dsn,
            rule_id=SERVICE_LOG_CAPACITY_RULE,
            observed_state=SERVICE_LOG_CAPACITY_STATE_EXHAUSTED,
            evidence_revision=observed_evidence,
            now=now,
            monitoring_revision=PLATFORM_MONITORING_REVISION,
            rule_version=PLATFORM_RULE_VERSION,
        )
        return {"gate_action": decision, "gate": capacity_fingerprint(kind, limit), **result}
    if decision == "resolve":
        result = write(
            dsn,
            rule_id=SERVICE_LOG_CAPACITY_RULE,
            observed_state="healthy",
            evidence_revision=observed_evidence,
            now=now,
            monitoring_revision=PLATFORM_MONITORING_REVISION,
            rule_version=PLATFORM_RULE_VERSION,
        )
        return {"gate_action": decision, "gate": capacity_fingerprint(kind, limit), **result}
    if resolve_when_idle:
        threshold = min(gate.recovery_slots, limit)
        if used < threshold:
            result = write(
                dsn,
                rule_id=SERVICE_LOG_CAPACITY_RULE,
                observed_state="healthy",
                evidence_revision=observed_evidence,
                now=now,
                monitoring_revision=PLATFORM_MONITORING_REVISION,
                rule_version=PLATFORM_RULE_VERSION,
            )
            return {
                "gate_action": "resolve",
                "gate": capacity_fingerprint(kind, limit),
                **result,
            }
    return {"gate_action": "skip", "gate": capacity_fingerprint(kind, limit)}
