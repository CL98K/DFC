"""A08/P1：停止证据、有界排空与「cancelled 不许直接变 stopped」的单测。

设计依据：
- `docs/design/数织云DFC架构设计.md:2025` 优雅停止首次冻结右开停止边界、边界内继续读取/
  准备/发布/检查点，各分区终态 EOF 后**有界排空**下游，刷新与子进程退出后才报告已停止；
- `docs/design/数织云DFC架构设计.md:2026` 强制停止/排空超时/所有者丢失先隔离旧写者，
  保留未知结果，不宣称回滚或成功；
- `docs/design/测试与验收.md:136`「逐 PREPARED/PubAck/checkpoint/EOF/flush/退出注入，
  未完不 stopped」；`:213`「有界排空」；
- `docs/impl/design-sync-20261205.md` A08：不能以 cancelled 代替完成证明。

这些用例都是纯函数/纯对象，不需要 PostgreSQL（本机没有 `DFC_PGPW` 时也能跑）。
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

from dfc.runtime.worker import StepOutcome
from dfc.runtime.worker.finalize import EXEC_FAILED, EXEC_RUNNING, EXEC_STOPPED, decide_status
from dfc.runtime.worker.finalize import _stop_evidence_snapshot
from dfc.runtime.worker.stop_evidence import (
    StopDrain,
    StopEvidence,
    beyond_stop_boundary,
    evidence_complete,
    frozen_boundary_of,
    gate_stop_status,
    stop_offset_of,
)
from dfc.runtime.worker.supervisor import WorkerSupervisor
from rt_ports import PORTS
import functools

_WS = functools.partial(WorkerSupervisor, ports=PORTS)


# ---- 冻结边界（design :2025「冻结各分区的右开停止边界」） -------------------- #


def test_stop_offset_freezes_persisted_read_position_as_next_offset():
    assert stop_offset_of(None) == {"empty": True}
    assert stop_offset_of({"kafka": {"partition": 0, "offset": 41}}) == {
        "next": {"kafka": {"partition": 0, "offset": 41}}
    }


def test_frozen_boundary_round_trip():
    assert frozen_boundary_of(None) == (False, None)
    assert frozen_boundary_of({}) == (False, None)
    assert frozen_boundary_of({"empty": True}) == (True, None)
    assert frozen_boundary_of({"next": 7}) == (True, 7)


def test_beyond_stop_boundary_only_truncates_comparable_positions():
    boundary = {"next": 10}
    assert beyond_stop_boundary(boundary, 10) is False
    assert beyond_stop_boundary(boundary, 9) is False
    assert beyond_stop_boundary(boundary, 11) is True
    assert beyond_stop_boundary({"next": "b"}, "c") is True
    # 不可比较时不越界：越界丢弃不可逆，宁多纳入一块交给下游门禁
    assert beyond_stop_boundary({"next": {"o": 1}}, {"o": 2}) is False
    # 空边界（读位点从未持久化）不算越界，由 prepared/EOF 门禁兜住
    assert beyond_stop_boundary({"empty": True}, 5) is False
    assert beyond_stop_boundary(None, 5) is False


# ---- 证据完整性的判定口径 ---------------------------------------------------- #


def test_evidence_needs_every_partition_frozen_at_this_revision_and_drained():
    assert evidence_complete(None) is False
    # 排空没完成 → 不成立
    assert evidence_complete(StopEvidence(partitions=2, frozen=2, at_revision=2, drained=False)) is False
    # 有未发布的 PREPARED 块 → 不成立（测试与验收 :136 的 flush/PubAck 注入）
    assert evidence_complete(StopEvidence(partitions=2, frozen=2, at_revision=2, prepared=1)) is False
    # 只冻结了一半分区 → 不成立
    assert evidence_complete(StopEvidence(partitions=2, frozen=1, at_revision=1)) is False
    # 冻结了但冻在别的 control_revision 上（重请求前的老边界）→ 不成立
    assert evidence_complete(StopEvidence(partitions=2, frozen=2, at_revision=0)) is False
    assert evidence_complete(StopEvidence(partitions=2, frozen=2, at_revision=2)) is True
    # 没有源分区（纯变换/汇出）时只靠排空完成
    assert evidence_complete(StopEvidence()) is True


def test_evidence_missing_returns_human_readable_gaps():
    gaps = StopEvidence(
        partitions=3, frozen=1, at_revision=0, prepared=2, drained=False, timeout=True
    ).missing()
    assert any("排空未完成" in g for g in gaps)
    assert any("PREPARED" in g for g in gaps)
    assert any("冻结 1/3" in g for g in gaps)
    assert any("control_revision" in g for g in gaps)
    assert any("超时" in g for g in gaps)


# ---- A08 核心：cancelled 不是停止证明 --------------------------------------- #


def test_cancelled_without_evidence_is_failed_not_stopped():
    steps = {"total": 2, "done": 0, "cancelled": 2, "active": 0}
    # 旧口径（直接 cancelled→stopped）已被 A08 取代
    assert decide_status(steps, "running") == EXEC_FAILED
    assert decide_status(steps, "running", evidence=StopEvidence(partitions=1)) == EXEC_FAILED
    assert (
        decide_status(
            steps,
            "running",
            evidence=StopEvidence(
                partitions=1, frozen=1, at_revision=1, prepared=0, drained=True
            ),
        )
        == EXEC_STOPPED
    )


def test_cancelled_with_drain_timeout_is_failed():
    steps = {"total": 1, "cancelled": 1, "active": 0}
    timed_out = StopEvidence(
        partitions=1, frozen=1, at_revision=1, drained=False, timeout=True
    )
    assert decide_status(steps, "running", evidence=timed_out) == EXEC_FAILED


def test_active_steps_never_finalize_and_stopped_never_regresses():
    steps = {"total": 2, "done": 1, "cancelled": 1, "active": 1}
    assert decide_status(steps, "running", evidence=StopEvidence()) == EXEC_RUNNING
    # 已经是 stopped 的终态重算不得被改成 running/failed（终态不倒退）
    assert decide_status({"total": 2, "cancelled": 2}, EXEC_STOPPED) == EXEC_STOPPED


def test_gate_downgrades_only_requested_stopped():
    assert gate_stop_status(EXEC_STOPPED, StopEvidence(partitions=1)) == (
        EXEC_FAILED,
        "停止证据不足：停止边界只冻结 0/1 个分区；只有 0/1 个分区冻结在本次 control_revision",
    )
    assert gate_stop_status(EXEC_STOPPED, None) == (
        EXEC_FAILED,
        "停止证据不足：没有任何停止证据",
    )
    assert gate_stop_status(EXEC_STOPPED, StopEvidence(partitions=1, frozen=1, at_revision=1)) == (
        EXEC_STOPPED,
        "",
    )
    # 其它终态不由证据闸改变
    assert gate_stop_status(EXEC_FAILED, None) == (EXEC_FAILED, "")


# ---- 有界、可观察的排空窗口 -------------------------------------------------- #


class _Clock:
    def __init__(self, now: float = 100.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def test_stop_drain_is_bounded_and_observable():
    clock = _Clock()
    drain = StopDrain(partitions=2, frozen=1, at_revision=1, deadline_seconds=30.0, clock=clock)
    drain.observe(2, 3)
    assert (drain.observations, drain.active_steps, drain.prepared_now) == (1, 2, 3)
    assert drain.drained is False and drain.expired is False

    clock.now += 20.0
    drain.observe(1, 0)
    assert drain.expired is False and drain.drained is False

    clock.now += 11.0  # 累计 31s > 30s 窗口
    drain.observe(1, 0)
    assert drain.expired is True and drain.drained is False
    evidence = drain.to_evidence()
    assert (evidence.timeout, evidence.drained, evidence.observations) == (True, False, 3)
    assert evidence.observed_seconds == 31.0
    assert evidence.frozen == 1 and evidence.at_revision == 1


def test_stop_drain_drained_when_everything_settled():
    clock = _Clock()
    drain = StopDrain(partitions=1, frozen=1, at_revision=1, deadline_seconds=30.0, clock=clock)
    drain.observe(1, 1)
    assert drain.drained is False
    drain.observe(0, 0)
    assert drain.drained is True and drain.expired is False
    assert evidence_complete(drain.to_evidence()) is True


# ---- 收尾时库内事实与运行时观察的合并 --------------------------------------- #


def test_snapshot_merges_db_boundary_facts_with_runtime_observation():
    steps = {"total": 1, "cancelled": 1, "active": 0}
    db_row = {"partitions": 2, "frozen": 2, "at_revision": 2, "prepared": 0}
    observed = StopEvidence(partitions=2, frozen=1, at_revision=1, prepared=2, drained=True)
    merged = _stop_evidence_snapshot(steps, db_row, observed)
    # 冻结计数以库为准；未发布块数取大者（运行时可能比库内新一拍）
    assert (merged.partitions, merged.frozen, merged.at_revision) == (2, 2, 2)
    assert merged.prepared == 2
    assert merged.drained is True
    # 没拿到运行时观察时按聚合推断：active==0 才算排空完成
    inferred = _stop_evidence_snapshot(steps, db_row, None)
    assert inferred.drained is True and inferred.observed_seconds == 0.0
    assert _stop_evidence_snapshot({"active": 1}, db_row, None).drained is False


def test_snapshot_refuses_a_drain_claim_while_a_step_is_still_active():
    observed = StopEvidence(partitions=1, frozen=1, at_revision=1, drained=True)
    db_row = {"partitions": 1, "frozen": 1, "at_revision": 1, "prepared": 0}
    merged = _stop_evidence_snapshot({"active": 1}, db_row, observed)
    assert merged.drained is False
    assert evidence_complete(merged) is False


# ---- 运行时接线：窗口有界、超时先隔离旧写者 --------------------------------- #


class _FakeDb:
    def __init__(self, row: dict) -> None:
        self.row = row
        self.calls = 0

    async def fetch_one(self, sql: str, params: tuple) -> dict:
        self.calls += 1
        return dict(self.row)


class _FakeProc:
    def __init__(self) -> None:
        self.alive = True
        self.terminated = False
        self.killed = False

    def is_alive(self) -> bool:
        return self.alive

    def terminate(self) -> None:
        self.terminated = True
        self.alive = False

    def kill(self) -> None:
        self.killed = True
        self.alive = False

    def join(self, timeout: float | None = None) -> None:
        return None


def _plan() -> SimpleNamespace:
    return SimpleNamespace(execution_id="exec-1", step_id="extract")


def test_supervisor_accepts_bounded_drain_window():
    sup = _WS(_FakeDb({}), "dsn=unused", stop_drain_seconds=5)
    assert sup.stop_drain_seconds == 5.0
    assert sup._stop_drain is None


def test_open_stop_drain_snapshots_boundary_facts():
    row = {
        "partitions": 3,
        "frozen": 2,
        "at_revision": 1,
        "prepared": 4,
        "active": 2,
    }
    sup = _WS(_FakeDb(row), "dsn=unused", stop_drain_seconds=5)
    drain = asyncio.run(sup._open_stop_drain(_plan()))
    assert (drain.partitions, drain.frozen, drain.at_revision, drain.prepared) == (3, 2, 1, 4)
    assert drain.active_steps == 2


def test_open_stop_drain_without_db_facts_yields_no_evidence():
    class _BrokenDb:
        async def fetch_one(self, sql: str, params: tuple) -> dict:
            raise RuntimeError("db down")

    sup = _WS(_BrokenDb(), "dsn=unused")
    assert asyncio.run(sup._open_stop_drain(_plan())) is None


def test_observe_drain_fences_old_writer_on_timeout():
    db = _FakeDb({"partitions": 1, "frozen": 1, "at_revision": 1, "prepared": 1, "active": 1})
    sup = _WS(db, "dsn=unused", stop_drain_seconds=0.0)
    sup._stop_drain = StopDrain(deadline_seconds=0.0)
    proc = _FakeProc()
    outcome = StepOutcome(execution_id="exec-1", step_id="extract", epoch=1, status="running")
    asyncio.run(sup._observe_drain(_plan(), proc, outcome))
    assert outcome.fail_kind == "drain_timeout"
    assert "超时" in (outcome.fail_reason or "")
    assert proc.terminated is True
    assert sup._stop_drain.expired is True
    # 超时的证据不能支撑 stopped（finalize 会落 failed + blocked_unknown）
    assert evidence_complete(sup._stop_drain.to_evidence()) is False


def test_stop_marks_unstarted_steps_cancelled_so_execution_can_converge():
    """A08「阻止新派发」的落库面：停止的同一事务把未开跑的 pending 步骤判 `cancelled`。

    没有这一步，执行永远等不到「所有 step 终态」，`finalize_ready_executions` 收不了尾；
    判 `cancelled` 也不是完成证明——终态仍要过 `evidence_complete`。
    """
    from dfc.services.exec import execution as exec_service

    sql = exec_service._STOP_UNSTARTED_STEPS_SQL
    assert "status = 'cancelled'" in sql
    assert "status = 'pending'" in sql
    assert "owner_instance_id IS NULL" in sql  # 只动没有租约的行，不动正在跑的
    assert "execution_id = %s" in sql
    assert "已受理停止" in exec_service._STOP_UNSTARTED_REASON


def test_dispatch_sql_refuses_new_leases_after_stop_intent():
    """派工侧第二道闸：停止意图落下后不再授出新租约（设计 :2025「阻止新派发」）。"""
    import inspect

    from dfc.runtime.worker import dispatch

    src = inspect.getsource(dispatch.lease_pending_steps)
    assert "control_intent NOT IN ('stop', 'abort')" in src
