"""停止证据：冻结边界、有界排空窗口与「能否报 stopped」的判定（A08/P1）。

设计依据（`docs/design/数织云DFC架构设计.md`，UTF-8 原文）：

- :2025「优雅停止首次持久化时冻结各分区的右开停止边界，阻止新派发与无限轮询；当前有效
  租约继续完成边界内读取、准备、发布及连续检查点。各分区完成后发送终态 EOF，再有界排空
  下游；确认最终刷新与子进程退出后释放或隔离租约，报告已停止。」
- :2026「强制停止、排空超时或所有者丢失须先隔离旧写者，保留安全检查点、准备账、发布
  未知及目标写入未知事实；明确报告未完成排空，不宣称回滚或成功。」
- `docs/design/测试与验收.md:136`「逐 PREPARED/PubAck/checkpoint/EOF/flush/退出注入，
  未完不 stopped」；`:213`「有界排空」。
- `docs/impl/design-sync-20261205.md` A08：停止路径要按冻结 offset / 在途 drain / 回执
  条件结束，不能以 cancelled 代替完成证明。

三条不可协商：

1. `cancelled` 只说明「子进程在块边界退出了」，**不是**停止的完成证明；
2. 报 `stopped` 需要两份证据同时成立——边界已冻结（分区数 == 冻结数 == 冻结在本次
   `control_revision` 上的分区数）与排空已完成（无活跃 step、无未发布 PREPARED 块）；
3. 证据不成立时既不报成功也不报停止：执行落 `failed`，`recovery_state` 置
   `blocked_unknown`（`dfc_execution_recovery_state_check` 闭集内；`dfc/services/exec/
   execution.py:48` 的 `UNSAFE_RECOVERY_STATES` 会挡住自动重试 / 补数 / 重算，对应设计
   「须恢复/人工处置」）。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable

#: 冻结边界里「本次没有纳入任何记录」的标记（读位点从未持久化过时的保守结论）。
STOP_OFFSET_EMPTY_KEY = "empty"

#: 冻结边界里「下次允许读到的位置」，即右开区间的 next-offset。
STOP_OFFSET_NEXT_KEY = "next"

#: 单次停止等待排空的上限（秒）。设计只要求「有界」，这里取一个心跳量级的常数，
#: 超过即按强制停止处理（:2026 先隔离旧写者、保留未知、不宣称排空）。
STOP_DRAIN_SECONDS = 30.0


@dataclass(frozen=True)
class StopEvidence:
    """一次停止的全部证据（只读快照，可进日志、summary 与执行记录）。"""

    #: 本次执行登记过的源分区总数；0 表示这条流水线没有源（变换/汇出直连）。
    partitions: int = 0
    #: 已冻结过停止边界（stop_control_revision 非空）的分区数。
    frozen: int = 0
    #: 冻结在「执行当前 control_revision」上的分区数——重请求不移动边界时它才可能等于 frozen。
    at_revision: int = 0
    #: 仍未发布（PREPARED）的源块 + 变换块数。
    prepared: int = 0
    #: 排空已完成：排空窗口内所有 step 都落了终态、子进程已退出、最终刷新已做。
    drained: bool = True
    #: 排空窗口超时（强制停止路径）。
    timeout: bool = False
    #: 排空窗口实际观察时长（秒），用于证据可观察性。
    observed_seconds: float = 0.0
    #: 观察次数（心跳数），超时判定与日志都靠它。
    observations: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "partitions": self.partitions,
            "frozen": self.frozen,
            "at_revision": self.at_revision,
            "prepared": self.prepared,
            "drained": self.drained,
            "timeout": self.timeout,
            "observed_seconds": round(self.observed_seconds, 3),
            "observations": self.observations,
        }

    def missing(self) -> list[str]:
        """证据缺口（人话，直接写进 recovery_reason / 日志）。"""
        gaps: list[str] = []
        if not self.drained:
            gaps.append("边界内 step 未全部终态（排空未完成）")
        if self.prepared > 0:
            gaps.append(f"{self.prepared} 个 PREPARED 块未发布")
        if self.partitions and self.frozen < self.partitions:
            gaps.append(f"停止边界只冻结 {self.frozen}/{self.partitions} 个分区")
        if self.partitions and self.at_revision < self.partitions:
            gaps.append(
                f"只有 {self.at_revision}/{self.partitions} 个分区冻结在本次 control_revision"
            )
        if self.timeout:
            gaps.append("排空窗口超时")
        return gaps


def stop_offset_of(read_position: Any) -> dict[str, Any]:
    """把持久读位点折成冻结边界（右开 next-offset）。

    读位点从未持久化（`read_position` 为空）时返回空边界：已获取但未确认的记录一律不纳入
    本次停止，符合 :2025「不许越界」，也不会把未确认记录算成已排空。
    """
    if read_position is None:
        return {STOP_OFFSET_EMPTY_KEY: True}
    return {STOP_OFFSET_NEXT_KEY: read_position}


def frozen_boundary_of(stop_offset: Any) -> tuple[bool, Any]:
    """解析冻结边界 → (已经冻结, next-offset；空边界时 next-offset 为 None)。"""
    if not isinstance(stop_offset, dict):
        return False, None
    if STOP_OFFSET_NEXT_KEY in stop_offset:
        return True, stop_offset.get(STOP_OFFSET_NEXT_KEY)
    return bool(stop_offset.get(STOP_OFFSET_EMPTY_KEY)), None


def beyond_stop_boundary(stop_offset: Any, position: Any) -> bool:
    """该位置是否越出冻结边界（越界记录不纳入本次停止）。

    只在双方都是可比较标量时可判；无法比较时返回 ``False``：越界丢弃不可逆，宁可多纳入
    一块交给下游 EOF/门禁，也不误丢记录。
    """
    frozen, boundary = frozen_boundary_of(stop_offset)
    if not frozen or boundary is None or position is None:
        return False
    try:
        return bool(position > boundary)
    except TypeError:
        return False


def evidence_complete(evidence: StopEvidence | None) -> bool:
    """两份证据是否都成立（这是「能报 stopped」的唯一判断口径）。"""
    if evidence is None or not evidence.drained or evidence.prepared > 0:
        return False
    if evidence.partitions == 0:
        # 没有源分区就没有 offset 可冻，此时只靠「排空完成」成立。
        return True
    return evidence.frozen == evidence.partitions and evidence.at_revision == evidence.partitions


def gate_stop_status(
    status: str, evidence: StopEvidence | None
) -> tuple[str, str]:
    """把「想报 stopped」的终态过一遍证据闸 → (最终状态, 说明)。

    - 证据完整：保持请求的状态；
    - `stopped` 但证据不足：降级为 `failed` 并给出缺口说明（不报成功、不报停止）；
    - 其它状态不由本闸改变（`failed`/`lost`/`succeeded` 各自有别的判定）。
    """
    if status != "stopped":
        return status, ""
    if evidence_complete(evidence):
        return status, ""
    gaps = evidence.missing() if evidence is not None else ["没有任何停止证据"]
    return "failed", "停止证据不足：" + "；".join(gaps)


@dataclass
class StopDrain:
    """有界、可观察的排空窗口（设计 :2025 排空 + :2026 超时先隔离）。

    用途：收到停止意图后，运行时每个心跳观察一次「还有几个 step 没终态、还有几个 PREPARED
    块没发布」，窗口有界（`deadline_seconds`），超时即 `expired`——超时后调用方必须先隔离
    旧写者、保留未知结果，不得报 `stopped`。`clock` 可注入，便于单测真实推进时间。
    """

    #: 一次排空窗口的起点证据（冻结计数在收到停止意图时取一次快照）。
    partitions: int = 0
    frozen: int = 0
    at_revision: int = 0
    prepared: int = 0
    deadline_seconds: float = STOP_DRAIN_SECONDS
    clock: Callable[[], float] = time.monotonic
    started_at: float = field(init=False, default=0.0)
    observations: int = field(init=False, default=0)
    active_steps: int = field(init=False, default=0)
    prepared_now: int = field(init=False, default=0)
    expired: bool = field(init=False, default=False)
    _observed_seconds: float = field(init=False, default=0.0)

    def __post_init__(self) -> None:
        self.started_at = float(self.clock())
        self.active_steps = max(0, int(self.active_steps))
        self.prepared_now = max(0, int(self.prepared))

    def elapsed(self) -> float:
        return max(0.0, float(self.clock()) - self.started_at)

    def observe(self, active_steps: int, prepared: int) -> None:
        """记一次观察；超过窗口就置 `expired`（此后不再等待）。"""
        self.observations += 1
        self.active_steps = max(0, int(active_steps))
        self.prepared_now = max(0, int(prepared))
        self._observed_seconds = self.elapsed()
        if self._observed_seconds >= float(self.deadline_seconds):
            self.expired = True

    @property
    def drained(self) -> bool:
        return self.active_steps == 0 and not self.expired

    def to_evidence(self) -> StopEvidence:
        return StopEvidence(
            partitions=self.partitions,
            frozen=self.frozen,
            at_revision=self.at_revision,
            prepared=self.prepared_now,
            drained=self.drained,
            timeout=self.expired,
            observed_seconds=self._observed_seconds,
            observations=self.observations,
        )
