"""D-100 第一阶段：`source.no_data_alert` 的规范化、冻结计划与运行期判定（纯单测）。

覆盖契约 §9.4 的写入规则（范围 / 默认值 / 开启须显式 / 源类型）与未决项的判定语义
（宽限期内不判定、超时判定、来数 resolve、不可信观测 unknown、重启重新 grace）。
"""

from __future__ import annotations

import pytest

from dfc.services.flow import nodata

DEFAULT_ALERT = {
    "enabled": True,
    "timeout_sec": 300,
    "startup_grace_sec": 300,
    "severity": "warning",
}


def _alert(**overrides):
    alert = dict(DEFAULT_ALERT)
    alert.update(overrides)
    return alert


def _empty_shard(partition_id: str = "0", records: int = 0, **kwargs):
    return nodata.ShardObservation(partition_id=partition_id, records=records, **kwargs)


def _observation(*shards):
    return nodata.SourceObservation(shards=tuple(shards or (_empty_shard(),)))


# --- 1. 写入校验 -----------------------------------------------------------


def test_normalize_omitted_means_off() -> None:
    assert nodata.normalize_no_data_alert("s1", None) is None


def test_normalize_disabled_fills_defaults() -> None:
    alert = nodata.normalize_no_data_alert("s1", {"enabled": False})
    assert alert == {
        "enabled": False,
        "timeout_sec": 300,
        "startup_grace_sec": 300,
        "severity": "warning",
    }


def test_normalize_enabled_requires_all_four_keys() -> None:
    with pytest.raises(nodata.NoDataAlertError) as excinfo:
        nodata.normalize_no_data_alert("s1", {"enabled": True})
    message = str(excinfo.value)
    assert "timeout_sec" in message and "startup_grace_sec" in message and "severity" in message


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ({"enabled": False, "timeout_sec": 59}, "timeout_sec"),
        ({"enabled": False, "timeout_sec": 604801}, "timeout_sec"),
        ({"enabled": False, "startup_grace_sec": -1}, "startup_grace_sec"),
        ({"enabled": False, "startup_grace_sec": 604801}, "startup_grace_sec"),
        ({"enabled": False, "severity": "fatal"}, "severity"),
        ({"enabled": "yes"}, "enabled"),
        ({"enabled": False, "extra": 1}, "未知字段"),
        ({"timeout_sec": 300}, "enabled"),
    ],
)
def test_normalize_rejects_bad_input(raw: dict, fragment: str) -> None:
    with pytest.raises(nodata.NoDataAlertError) as excinfo:
        nodata.normalize_no_data_alert("s1", raw)
    assert fragment in str(excinfo.value)


@pytest.mark.parametrize("value", [60, 300, 604800])
def test_normalize_accepts_range_boundaries(value: int) -> None:
    assert nodata.normalize_no_data_alert("s1", _alert(timeout_sec=value))["timeout_sec"] == value
    assert (
        nodata.normalize_no_data_alert("s1", _alert(startup_grace_sec=value))[
            "startup_grace_sec"
        ]
        == value
    )


def test_enabled_alert_requires_continuous_source() -> None:
    alert = _alert()
    nodata.assert_source_supported("s1", alert, datasource_type="kafka")
    with pytest.raises(nodata.NoDataAlertError) as excinfo:
        nodata.assert_source_supported("s1", alert, datasource_type="mysql")
    assert "kafka" in str(excinfo.value)


def test_disabled_alert_allows_any_source() -> None:
    nodata.assert_source_supported("s1", {"enabled": False}, datasource_type="mysql")
    nodata.assert_source_supported("s1", None, datasource_type=None)


# --- 2. 运行期判定 ---------------------------------------------------------


def test_within_startup_grace_no_judgement() -> None:
    decision = nodata.evaluate_no_data(_alert(), _observation(), nodata.NoDataTiming(), now=1000.0)
    assert decision.action == nodata.ACTION_NONE
    assert decision.reason == nodata.REASON_GRACE
    assert decision.condition_state is None
    assert decision.timing.empty_since == 1000.0
    assert decision_fact(decision) is None


def test_between_grace_and_timeout_still_idle() -> None:
    timing = nodata.NoDataTiming(empty_since=0.0)
    decision = nodata.evaluate_no_data(_alert(), _observation(), timing, now=599.0)
    assert decision.action == nodata.ACTION_NONE
    assert decision.reason == nodata.REASON_STILL_IDLE
    assert decision.elapsed_sec == 599.0


def test_timeout_opens_alert_with_identity_fact() -> None:
    timing = nodata.NoDataTiming(empty_since=0.0)
    decision = nodata.evaluate_no_data(_alert(), _observation(), timing, now=600.0)
    assert decision.action == nodata.ACTION_OPEN
    assert decision.reason == nodata.REASON_TIMEOUT
    assert decision.condition_state == nodata.CONDITION_ACTIVE
    assert decision.timing.alert_active is True
    fact = decision_fact(decision)
    assert fact == {
        "execution_id": "exec-1",
        "resource_id": "s1",
        "resource_kind": "flow_source",
        "type": "source.no_data",
        "severity": "warning",
        "condition_state": "active",
        "reason": "no_data_timeout",
        "step_id": "s1",
        "elapsed_sec": 600.0,
        "threshold_sec": 600.0,
    }


def test_active_alert_does_not_emit_again() -> None:
    timing = nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    decision = nodata.evaluate_no_data(_alert(), _observation(), timing, now=900.0)
    assert decision.action == nodata.ACTION_NONE
    assert decision.timing.alert_active is True
    assert decision_fact(decision) is None


def test_data_resumed_resolves() -> None:
    timing = nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    observation = _observation(_empty_shard("0"), _empty_shard("1", records=7))
    decision = nodata.evaluate_no_data(_alert(), observation, timing, now=700.0)
    assert decision.action == nodata.ACTION_RESOLVE
    assert decision.condition_state == nodata.CONDITION_RESOLVED
    assert decision.reason == nodata.REASON_RESUMED
    assert decision.timing == nodata.NoDataTiming()
    assert decision_fact(decision)["condition_state"] == "resolved"


@pytest.mark.parametrize(
    ("shard", "reason"),
    [
        (_empty_shard(paused=True), nodata.REASON_PAUSED),
        (_empty_shard(pending_records=True), nodata.REASON_BACKPRESSURE),
        (_empty_shard(poll_healthy=False), nodata.REASON_POLL_LOST),
        (_empty_shard(assigned=False), nodata.REASON_REBALANCE),
        (_empty_shard(records=None), nodata.REASON_UNKNOWN),
        (_empty_shard(stale=True), nodata.REASON_UNKNOWN),
    ],
)
def test_untrusted_observation_is_unknown_and_never_resolves(
    shard: nodata.ShardObservation, reason: str
) -> None:
    timing = nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    decision = nodata.evaluate_no_data(_alert(), _observation(shard), timing, now=700.0)
    assert decision.action == nodata.ACTION_UNKNOWN
    assert decision.reason == reason
    assert decision.timing.alert_active is True
    assert decision.timing.empty_since is None
    assert decision_fact(decision) is None


def test_missing_partitions_cannot_judge_idle() -> None:
    decision = nodata.evaluate_no_data(
        _alert(), nodata.SourceObservation(shards=()), nodata.NoDataTiming(), now=10.0
    )
    assert decision.action == nodata.ACTION_UNKNOWN
    assert decision.reason == nodata.REASON_NO_PARTITION


def test_re_eligible_restarts_grace() -> None:
    # 0..700 秒连续空 → 已告警；700 秒起背压 → unknown 且清空计时；800 秒恢复 eligible → 重新 grace
    timing = nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    blocked = nodata.evaluate_no_data(
        _alert(), _observation(_empty_shard(pending_records=True)), timing, now=700.0
    )
    assert blocked.timing.empty_since is None
    re_eligible = nodata.evaluate_no_data(_alert(), _observation(), blocked.timing, now=800.0)
    assert re_eligible.timing.empty_since == 800.0
    # 因为告警仍然 active，重新 eligible 后不重复开告警
    assert re_eligible.action == nodata.ACTION_NONE


def test_disabled_alert_never_judges() -> None:
    timing = nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    decision = nodata.evaluate_no_data({"enabled": False}, _observation(), timing, now=9999.0)
    assert decision.action == nodata.ACTION_NONE
    assert decision.reason == nodata.REASON_DISABLED
    assert decision.timing == nodata.NoDataTiming()


def test_close_monitoring_resolves_only_when_active() -> None:
    assert nodata.close_monitoring(_alert(), nodata.NoDataTiming()) is None
    decision = nodata.close_monitoring(
        _alert(), nodata.NoDataTiming(empty_since=0.0, alert_active=True)
    )
    assert decision is not None
    assert decision.action == nodata.ACTION_RESOLVE
    assert decision.reason == nodata.REASON_MONITORING_ENDED
    assert decision.severity == "warning"


def test_severity_flows_into_fact() -> None:
    decision = nodata.evaluate_no_data(
        _alert(severity="critical"),
        _observation(),
        nodata.NoDataTiming(empty_since=0.0),
        now=600.0,
    )
    assert decision_fact(decision)["severity"] == "critical"


# --- 3. 冻结快照 → 计划 → 批量事实 ----------------------------------------


SNAPSHOT = {
    "release_id": "v1",
    "nodes": [
        {
            "step_id": "s1",
            "role": "source",
            "read": {
                "ds_id": "ds_kafka",
                "table": "orders_topic",
                "no_data_alert": DEFAULT_ALERT,
            },
        },
        {
            "step_id": "s2",
            "role": "source",
            "read_json": {
                "ds_id": "ds_kafka",
                "table": "items_topic",
                "no_data_alert": _alert(severity="info"),
            },
        },
        {"step_id": "s3", "role": "source", "read": {"ds_id": "ds_kafka", "table": "off"}},
        {"step_id": "s4", "role": "transform", "read": None},
    ],
}


def test_plans_from_snapshot_reads_read_and_read_json() -> None:
    plans = nodata.plans_from_snapshot(SNAPSHOT)
    assert [plan.resource_id for plan in plans] == ["s1", "s2"]
    assert plans[0].alert == DEFAULT_ALERT
    assert plans[0].ds_id == "ds_kafka" and plans[0].table == "orders_topic"
    assert plans[1].alert["severity"] == "info"


def test_plans_from_snapshot_strict_rejects_bad_config() -> None:
    broken = {
        "nodes": [
            {
                "step_id": "s1",
                "read": {"ds_id": "ds_kafka", "table": "t", "no_data_alert": {"enabled": "yes"}},
            }
        ]
    }
    assert nodata.plans_from_snapshot(broken) == []
    with pytest.raises(nodata.NoDataAlertError):
        nodata.plans_from_snapshot(broken, strict=True)


def test_evaluate_plans_emits_fact_per_source_and_keeps_state() -> None:
    plans = nodata.plans_from_snapshot(SNAPSHOT)
    observations = {
        "s1": _observation(),
        "s2": _observation(_empty_shard("0", records=3)),
    }
    facts, timings = nodata.evaluate_plans(
        plans, observations, {}, execution_id="exec-9", now=0.0
    )
    assert facts == []
    # 两个 source 都开始计时；s2 来数把 empty_since 清空
    assert timings["s1"].empty_since == 0.0
    assert timings["s2"].empty_since is None

    facts, timings = nodata.evaluate_plans(
        plans, observations, timings, execution_id="exec-9", now=700.0
    )
    assert len(facts) == 1
    assert facts[0]["resource_id"] == "s1"
    assert facts[0]["condition_state"] == "active"
    assert timings["s1"].alert_active is True


def test_close_execution_resolves_every_active_source() -> None:
    plans = nodata.plans_from_snapshot(SNAPSHOT)
    timings = {
        "s1": nodata.NoDataTiming(empty_since=0.0, alert_active=True),
        "s2": nodata.NoDataTiming(empty_since=5.0, alert_active=True),
    }
    facts, next_timings = nodata.close_execution(plans, timings, execution_id="exec-9")
    assert [fact["resource_id"] for fact in facts] == ["s1", "s2"]
    assert all(fact["condition_state"] == "resolved" for fact in facts)
    assert all(fact["reason"] == "monitoring_ended" for fact in facts)
    assert next_timings["s1"] == nodata.NoDataTiming()


def test_alert_identity_is_execution_scoped() -> None:
    identity = nodata.alert_identity("exec-9", "s1")
    assert identity == {
        "execution_id": "exec-9",
        "resource_kind": "flow_source",
        "resource_id": "s1",
        "type": "source.no_data",
    }


def decision_fact(decision: nodata.NoDataDecision):
    return nodata.decision_fact(execution_id="exec-1", resource_id="s1", decision=decision, step_id="s1")
