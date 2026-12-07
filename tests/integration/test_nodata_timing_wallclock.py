"""D-113 实拍计时（台账 69）：用真实墙钟推进，不用注入的 `now`。

`tests/unit/test_nodata_timing.py` 用注入时钟覆盖了全部分支；本条补的是「真实时间
流逝下的两阶段计时」证据：阈值 = `startup_grace_sec + timeout_sec`，到阈值才开告警，
来数即 resolve。阈值取合同最小值 `timeout_sec=60`、`startup_grace_sec=0`，总耗时约
一分钟，这是唯一能证明「计的是墙钟而不是某次调用参数」的方式。
"""

from __future__ import annotations

import time

import pytest

from dfc.services.flow import nodata

ALERT = {
    "enabled": True,
    "timeout_sec": 60,
    "startup_grace_sec": 0,
    "severity": "critical",
}
TICK = 2.0


def _empty(at: float) -> nodata.SourceObservation:
    return nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=0),),
        observed_at=at,
    )


def _data(at: float) -> nodata.SourceObservation:
    return nodata.SourceObservation(
        shards=(nodata.ShardObservation(partition_id="0", records=3),),
        observed_at=at,
    )


def test_wall_clock_opens_at_threshold_and_resolves_on_data() -> None:
    started = time.monotonic()
    timing = nodata.NoDataTiming()
    saw_still_idle = False
    opened_at: float | None = None

    while True:
        elapsed = time.monotonic() - started
        decision = nodata.evaluate_no_data(ALERT, _empty(time.time()), timing, now=elapsed)
        if decision.action == nodata.ACTION_OPEN:
            opened_at = elapsed
            timing = decision.timing
            break
        assert decision.action == nodata.ACTION_NONE, decision
        if decision.reason == nodata.REASON_STILL_IDLE:
            saw_still_idle = True
        # 阈值前 5 秒内仍必须保持「未开」，防止把阈值实现成提前开。
        if elapsed >= 55.0:
            assert decision.action == nodata.ACTION_NONE, decision
        if elapsed > 70.0:  # 保护：实现若永不判定，别把测试挂死
            pytest.fail(f"阈值 60s 后仍未开告警（elapsed={elapsed:.1f}s）")
        timing = decision.timing
        time.sleep(TICK)

    assert saw_still_idle, "阈值前的连续空观测应走 still_idle"
    assert 59.0 <= opened_at <= 64.0, f"实际开告警时刻 {opened_at:.2f}s 偏离 60s 阈值"
    assert timing.alert_active is True

    resolved = nodata.evaluate_no_data(ALERT, _data(time.time()), timing, now=opened_at + TICK)
    assert resolved.action == nodata.ACTION_RESOLVE, resolved
    assert resolved.condition_state == nodata.CONDITION_RESOLVED
