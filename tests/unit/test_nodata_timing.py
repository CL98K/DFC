"""D-113（台账 69）：无数据预警两阶段计时的实测证据。

合同（`dfc/services/flow/nodata.py`）：阈值 = `startup_grace_sec + timeout_sec`；宽限内不判；
宽限到阈值之间是 `still_idle`；到阈值才开告警；已开不重复开；来数收口；观测不可信时
计时清零且不产事实。全部用注入的 `now` 推进，不 sleep。
"""

from __future__ import annotations

import pytest

from dfc.services.flow import nodata

ALERT = {
    "enabled": True,
    "timeout_sec": 60,
    "startup_grace_sec": 30,
    "severity": "critical",
}
GRACE = 30.0
THRESHOLD = 90.0
BASE = 1000.0


def _empty_obs(*partitions: str) -> nodata.SourceObservation:
    ids = partitions or ("0", "1")
    return nodata.SourceObservation(
        shards=tuple(nodata.ShardObservation(partition_id=pid, records=0) for pid in ids),
        observed_at=BASE,
    )


def _data_obs() -> nodata.SourceObservation:
    return nodata.SourceObservation(
        shards=(
            nodata.ShardObservation(partition_id="0", records=0),
            nodata.ShardObservation(partition_id="1", records=7),
        ),
        observed_at=BASE,
    )


def _plan(**overrides) -> nodata.NoDataPlan:
    kwargs = dict(
        resource_id="src_1",
        step_ids=("s1",),
        ds_id="ds_1",
        table="orders",
        datasource_type="kafka",
        alert=dict(ALERT),
    )
    kwargs.update(overrides)
    return nodata.NoDataPlan(**kwargs)


# -- 阈值口径 --------------------------------------------------------------- #


def test_threshold_is_grace_plus_timeout() -> None:
    assert nodata.alert_threshold_sec(ALERT) == THRESHOLD
    assert nodata.alert_threshold_sec({"startup_grace_sec": 0, "timeout_sec": 60}) == 60.0
    assert nodata.alert_threshold_sec({"timeout_sec": 120}) == nodata.DEFAULT_STARTUP_GRACE_SEC + 120
    assert nodata.alert_threshold_sec({}) == float(nodata.DEFAULT_STARTUP_GRACE_SEC + nodata.DEFAULT_TIMEOUT_SEC)


@pytest.mark.parametrize("grace, timeout", [(0, 60), (1, 60), (300, 300), (604800, 604800)])
def test_threshold_measured_for_every_allowed_shape(grace: int, timeout: int) -> None:
    alert = {"enabled": True, "timeout_sec": timeout, "startup_grace_sec": grace}
    assert nodata.alert_threshold_sec(alert) == float(grace + timeout)


# -- 边界值（宽限内侧 / 宽限界 / 阈值界 / 阈值前 0.1 秒） --------------------- #


def test_grace_upper_bound_is_still_idle_not_grace() -> None:
    timing = nodata.NoDataTiming(empty_since=BASE)
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), timing, now=BASE + GRACE)
    assert (decision.action, decision.reason) == (nodata.ACTION_NONE, nodata.REASON_STILL_IDLE)
    assert decision.elapsed_sec == GRACE
    assert decision.threshold_sec == THRESHOLD


def test_just_inside_grace_is_grace() -> None:
    timing = nodata.NoDataTiming(empty_since=BASE)
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), timing, now=BASE + GRACE - 0.1)
    assert (decision.action, decision.reason) == (nodata.ACTION_NONE, nodata.REASON_GRACE)


def test_just_before_threshold_does_not_open() -> None:
    timing = nodata.NoDataTiming(empty_since=BASE)
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), timing, now=BASE + THRESHOLD - 0.1)
    assert decision.action == nodata.ACTION_NONE
    assert decision.reason == nodata.REASON_STILL_IDLE


def test_threshold_boundary_opens_with_measured_elapsed() -> None:
    timing = nodata.NoDataTiming(empty_since=BASE)
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), timing, now=BASE + THRESHOLD)
    assert decision.action == nodata.ACTION_OPEN
    assert decision.reason == nodata.REASON_TIMEOUT
    assert decision.condition_state == nodata.CONDITION_ACTIVE
    assert decision.elapsed_sec == THRESHOLD
    assert decision.severity == "critical"
    assert decision.timing.alert_active is True
    assert decision.timing.empty_since == BASE


# -- 时间线（逐拍推进，验证只有一次开、且开在阈值那一拍） -------------------- #


def _run_timeline(ticks):
    """按 (now, observation) 逐拍推进计时，返回 (decision, timing) 序列。"""
    timing = nodata.NoDataTiming()
    seen = []
    for now, observation in ticks:
        decision = nodata.evaluate_no_data(ALERT, observation, timing, now=now)
        timing = decision.timing
        seen.append(decision)
    return seen


def test_timeline_opens_once_and_resolves_on_data() -> None:
    steps = [(BASE, _empty_obs()), (BASE + 29.9, _empty_obs()), (BASE + 30, _empty_obs()),
             (BASE + 89.9, _empty_obs()), (BASE + 90, _empty_obs()), (BASE + 95, _empty_obs()),
             (BASE + 100, _data_obs()), (BASE + 200, _empty_obs())]
    decisions = _run_timeline(steps)
    assert [(d.action, d.reason) for d in decisions] == [
        (nodata.ACTION_NONE, nodata.REASON_GRACE),
        (nodata.ACTION_NONE, nodata.REASON_GRACE),
        (nodata.ACTION_NONE, nodata.REASON_STILL_IDLE),
        (nodata.ACTION_NONE, nodata.REASON_STILL_IDLE),
        (nodata.ACTION_OPEN, nodata.REASON_TIMEOUT),
        (nodata.ACTION_NONE, nodata.REASON_STILL_IDLE),
        (nodata.ACTION_RESOLVE, nodata.REASON_RESUMED),
        (nodata.ACTION_NONE, nodata.REASON_GRACE),
    ]
    assert decisions[4].elapsed_sec == THRESHOLD
    assert decisions[4].timing.empty_since == BASE          # 开告警不改起点
    assert decisions[5].elapsed_sec > THRESHOLD             # 已开仍在计时
    assert decisions[6].timing.alert_active is False        # 收口后不再 active
    assert decisions[6].timing.empty_since is None
    assert decisions[7].timing.empty_since == BASE + 200    # 来数之后再空，重新起算


def test_long_idle_emits_exactly_one_open_over_200_ticks() -> None:
    ticks = [(BASE + i, _empty_obs()) for i in range(200)]  # 1 秒一拍，共 199 秒
    decisions = _run_timeline(ticks)
    opens = [d for d in decisions if d.action == nodata.ACTION_OPEN]
    assert len(opens) == 1
    assert opens[0].elapsed_sec == THRESHOLD == decisions[90].elapsed_sec
    assert decisions[90].reason == nodata.REASON_TIMEOUT
    assert all(d.action == nodata.ACTION_NONE for d in decisions[91:])


# -- 未知观测：既不伪装成无数据也不伪装成正常 --------------------------------- #


def test_unknown_shard_resets_timer_and_never_counts_as_idle() -> None:
    timer_before = nodata.NoDataTiming(empty_since=BASE)
    untrusted = nodata.SourceObservation(
        shards=(
            nodata.ShardObservation(partition_id="0", records=0),
            nodata.ShardObservation(partition_id="1", records=None),
        ),
        observed_at=BASE,
    )
    decision = nodata.evaluate_no_data(ALERT, untrusted, timer_before, now=BASE + 85)
    assert decision.action == nodata.ACTION_UNKNOWN
    assert decision.reason == nodata.REASON_UNKNOWN
    assert decision.timing.empty_since is None
    assert decision.timing.alert_active is False
    assert nodata.decision_fact(execution_id="exe_1", resource_id="src_1", decision=decision) is None
    # 观测恢复可信后重新走宽限，而不是接着之前的 85 秒
    resumed = nodata.evaluate_no_data(ALERT, _empty_obs(), decision.timing, now=BASE + 86)
    assert resumed.reason == nodata.REASON_GRACE
    assert resumed.elapsed_sec == 0.0
    assert resumed.timing.empty_since == BASE + 86


def test_unknown_observation_keeps_active_alert_and_emits_no_fact() -> None:
    timing = nodata.NoDataTiming(empty_since=BASE, alert_active=True)
    blocked = nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=None),), observed_at=BASE
    )
    decision = nodata.evaluate_no_data(ALERT, blocked, timing, now=BASE + 600)
    assert decision.action == nodata.ACTION_UNKNOWN
    assert decision.timing.alert_active is True      # 不可信不能收口
    assert decision.timing.empty_since is None
    assert nodata.decision_fact(execution_id="exe_1", resource_id="src_1", decision=decision) is None


def test_missing_partition_does_not_fake_idle_progress() -> None:
    # records=None 的分片被 classify 成 unknown；整源据此判 unknown，不产事实
    untrusted = nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=None),), observed_at=BASE
    )
    decision = nodata.evaluate_no_data(
        ALERT, untrusted, nodata.NoDataTiming(empty_since=BASE), now=BASE + 1000
    )
    assert decision.action == nodata.ACTION_UNKNOWN


# -- 时钟受控：observed_at 不参与、重启不续计、时钟回拨不出现负数 ------------- #


def test_observation_timestamp_does_not_drive_elapsed() -> None:
    obs = nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=0),), observed_at=BASE + 100000
    )
    decision = nodata.evaluate_no_data(ALERT, obs, nodata.NoDataTiming(empty_since=BASE), now=BASE + 10)
    assert decision.elapsed_sec == 10.0
    assert decision.action == nodata.ACTION_NONE


def test_restart_restarts_grace_instead_of_continuing() -> None:
    restart_at = BASE + 7200
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), nodata.NoDataTiming(), now=restart_at)
    assert decision.action == nodata.ACTION_NONE
    assert decision.reason == nodata.REASON_GRACE
    assert decision.elapsed_sec == 0.0
    assert decision.timing.empty_since == restart_at


def test_backward_clock_is_clamped_to_zero() -> None:
    decision = nodata.evaluate_no_data(ALERT, _empty_obs(), nodata.NoDataTiming(empty_since=BASE), now=BASE - 50)
    assert decision.elapsed_sec == 0.0
    assert decision.reason == nodata.REASON_GRACE


# -- 聚合层两阶段：事实只在阈值后出现，收口只在结束时出现 --------------------- #


def test_evaluate_plans_missing_observation_emits_no_fact() -> None:
    timings = {"src_1": nodata.NoDataTiming(empty_since=BASE, alert_active=True)}
    facts, next_timings = nodata.evaluate_plans(
        [_plan()], {}, timings, execution_id="exe_1", now=BASE + 5000
    )
    assert facts == []
    assert next_timings["src_1"].empty_since is None      # 缺收据 → unknown，计时清零
    assert next_timings["src_1"].alert_active is True     # 也不收口


def test_evaluate_plans_open_then_close_carries_measured_time() -> None:
    observations = {"src_1": _empty_obs()}
    first_facts, timings = nodata.evaluate_plans(
        [_plan()], observations, {}, execution_id="exe_1", now=BASE
    )
    assert first_facts == []
    assert timings["src_1"].empty_since == BASE
    facts, timings = nodata.evaluate_plans(
        [_plan()], observations, timings, execution_id="exe_1", now=BASE + THRESHOLD
    )
    assert len(facts) == 1
    fact = facts[0]
    assert fact["type"] == nodata.ALERT_TYPE
    assert fact["condition_state"] == nodata.CONDITION_ACTIVE
    assert fact["reason"] == nodata.REASON_TIMEOUT
    assert fact["elapsed_sec"] == THRESHOLD
    assert fact["threshold_sec"] == THRESHOLD
    assert fact["severity"] == "critical"

    close_facts, closed = nodata.close_execution([_plan()], timings, execution_id="exe_1")
    assert len(close_facts) == 1
    assert close_facts[0]["condition_state"] == nodata.CONDITION_RESOLVED
    assert close_facts[0]["reason"] == nodata.REASON_MONITORING_ENDED
    assert closed["src_1"].alert_active is False


def test_evaluate_plans_below_threshold_keeps_timer_without_fact() -> None:
    facts, timings = nodata.evaluate_plans(
        [_plan()], {"src_1": _empty_obs()}, {}, execution_id="exe_1", now=BASE + 1
    )
    assert facts == []
    assert timings["src_1"].empty_since == BASE + 1


def test_timer_starts_at_first_evaluation_not_observation_timestamp() -> None:
    """聚合层的起点取「本进程第一次判定」的 now，不取 connector 侧的 observed_at。"""
    stale_stamp = nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=0),), observed_at=BASE - 5000
    )
    facts, timings = nodata.evaluate_plans(
        [_plan()], {"src_1": stale_stamp}, {}, execution_id="exe_1", now=BASE
    )
    assert facts == []
    assert timings["src_1"].empty_since == BASE
    # 因此「收据里观测时间很旧」不会把原告警提前到第一拍
    facts, _ = nodata.evaluate_plans(
        [_plan()], {"src_1": stale_stamp}, timings, execution_id="exe_1", now=BASE + THRESHOLD - 1
    )
    assert facts == []


def test_ledger_alerts_only_after_measured_threshold() -> None:
    """把「宽限 → 空闲 → 开」跑成一条连续时间线，两次断言：阈值前 0 事实、阈值时 1 事实。"""
    timings = {}
    observations = {"src_1": _empty_obs()}
    for now in (BASE, BASE + 30, BASE + 89):
        facts, timings = nodata.evaluate_plans(
            [_plan()], observations, timings, execution_id="exe_1", now=now
        )
        assert facts == [], now
    facts, timings = nodata.evaluate_plans(
        [_plan()], observations, timings, execution_id="exe_1", now=BASE + THRESHOLD
    )
    assert len(facts) == 1 and facts[0]["elapsed_sec"] == THRESHOLD
