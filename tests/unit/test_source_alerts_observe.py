"""D-115：`observe_steps` 只消费可信读取事实（纯单测，无库）。

聚合侧不再从 `dfc_exec_step` 的累计行数/状态猜空读，只认 step 随既有进度上报通道
落在 `dfc_ipc_receipt.result_json.read_facts` 里的逐分区事实：

- 没有收据 / 旧格式（无 `read_facts`）/ `read_facts` 为空 → 该 step 未知；
- 事实 `poll_ok=False`（读取失败）→ 未知；
- 事实过旧（距观测时刻超过 `_READ_FACT_STALE_SEC`）→ 未知；
- `records` 才是判定依据：0=成功空读、>0=来数、None=未知。

未知既不按空读累计，也不会被当成来数 —— 由 `nodata.evaluate_no_data` 统一转成
`ACTION_UNKNOWN` 并重置计时（见 `tests/unit/test_nodata_alert.py`）。
"""

from __future__ import annotations

import json

from dfc.services.exec import source_alerts
from dfc.services.flow import nodata

import support

ALERT = {
    "enabled": True,
    "timeout_sec": 60,
    "startup_grace_sec": 5,
    "severity": "critical",
}


def _plan(resource_id: str = "src_1", step_ids=("s1", "s1b")) -> nodata.NoDataPlan:
    return nodata.NoDataPlan(
        resource_id=resource_id,
        step_ids=tuple(step_ids),
        ds_id="ds_1",
        table="orders",
        datasource_type="kafka",
        alert=dict(ALERT),
    )


class FakeDb:
    """最小替身：只实现 `observe_steps` 用到的一次 `fetch_all`。"""

    def __init__(self, rows=None):
        self._rows = list(rows or [])
        self.calls: list[tuple[str, tuple]] = []

    async def fetch_all(self, sql, params=()):
        self.calls.append((sql, params))
        return list(self._rows)


def _receipt(step_id: str, facts, *, epoch: int = 0, event_seq: int = 1) -> dict:
    payload = {"type": "counter", "epoch": epoch, "rows": 0, "read_facts": facts}
    return {
        "step_id": step_id,
        "epoch": epoch,
        "event_seq": event_seq,
        "result_json": payload,
    }


def _fact(partition="0", records=0, **over) -> dict:
    fact = {
        "partition": partition,
        "assigned": True,
        "poll_ok": True,
        "records": records,
        "paused": False,
        "backpressure": False,
    }
    fact.update(over)
    return fact


def _observe(rows, plans=None, *, execution_id="exe_1", observed_at=1000.0):
    """在同步测试里驱动一次 `observe_steps`，返回 (observations, seen, db)。"""
    db = FakeDb(rows)
    plans = plans if plans is not None else [_plan()]

    async def _scenario():
        return await source_alerts.observe_steps(
            db, plans, execution_id=execution_id, observed_at=observed_at
        )

    observations, seen = support.run(_scenario)
    return observations, seen, db


# --- 1. 无收据 / 旧格式 / 空事实 → 未知 ------------------------------------


def test_no_receipt_means_unknown() -> None:
    observations, seen, db = _observe([])
    assert seen == {}
    shards = observations["src_1"].shards
    assert [s.partition_id for s in shards] == ["s1", "s1b"]
    assert all(s.records is None for s in shards)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_UNKNOWN)
    assert len(db.calls) == 1
    assert db.calls[0][1] == ("exe_1", ["s1", "s1b"])


def test_legacy_receipt_without_read_facts_is_unknown() -> None:
    rows = [
        {"step_id": "s1", "epoch": 0, "event_seq": 3, "result_json": {"type": "event"}},
        {
            "step_id": "s1b",
            "epoch": 0,
            "event_seq": 3,
            "result_json": {"type": "event", "rows": 12},
        },
    ]
    observations, _, _ = _observe(rows)
    shards = observations["src_1"].shards
    assert all(s.records is None for s in shards)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_UNKNOWN)


def test_empty_fact_list_is_unknown() -> None:
    rows = [_receipt("s1", []), _receipt("s1b", [])]
    observations, _, _ = _observe(rows)
    assert all(s.records is None for s in observations["src_1"].shards)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_UNKNOWN)


def test_result_json_as_json_text_is_decoded() -> None:
    rows = [
        {
            "step_id": "s1",
            "epoch": 0,
            "event_seq": 1,
            "result_json": json.dumps({"read_facts": [_fact(records=0)]}),
        },
        {
            "step_id": "s1b",
            "epoch": 0,
            "event_seq": 1,
            "result_json": json.dumps({"read_facts": [_fact(records=0)]}),
        },
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (True, False, "")


# --- 2. 全部分区成功空读 / 有来数 ------------------------------------------


def test_all_partitions_empty_read_is_eligible() -> None:
    rows = [
        _receipt("s1", [_fact("0", 0), _fact("1", 0)]),
        _receipt("s1b", [_fact("0", 0)]),
    ]
    observations, seen, _ = _observe(rows)
    assert seen == {}
    shards = observations["src_1"].shards
    assert [s.partition_id for s in shards] == ["0", "1", "0"]
    assert all(s.records == 0 for s in shards)
    assert observations["src_1"].aggregate() == (True, False, "")


def test_records_present_means_data() -> None:
    rows = [
        _receipt("s1", [_fact("0", 5), _fact("1", 0)]),
        _receipt("s1b", [_fact("0", 0)]),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (True, True, "")


def test_records_none_on_one_partition_is_unknown() -> None:
    rows = [
        _receipt("s1", [_fact("0", 0), _fact("1", None)]),
        _receipt("s1b", [_fact("0", 0)]),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_UNKNOWN)


# --- 3. 失败 / 不健康 / 过旧 / 背压 / 暂停 → 未知 --------------------------


def test_single_partition_read_failure_is_unknown() -> None:
    # Kafka 读取失败时同时给出 poll_ok=False 与 records=None；records=None 先判未知
    rows = [
        _receipt("s1", [_fact("0", 0), _fact("1", None, poll_ok=False)]),
        _receipt("s1b", [_fact("0", 0)]),
    ]
    observations, _, _ = _observe(rows)
    shards = observations["src_1"].shards
    assert any(s.poll_healthy is False for s in shards)
    eligible, has_data, _reason = observations["src_1"].aggregate()
    assert (eligible, has_data) == (False, False)


def test_unhealthy_poll_with_records_is_poll_lost() -> None:
    # 有 records 但轮询不健康（如重平衡中仍拿到旧值）→ 判 poll_lost
    rows = [
        _receipt("s1", [_fact("0", 0), _fact("1", 0, poll_ok=False)]),
        _receipt("s1b", [_fact("0", 0)]),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_POLL_LOST)


def test_stale_fact_is_unknown() -> None:
    assert source_alerts._READ_FACT_STALE_SEC == 120.0
    rows = [
        _receipt("s1", [_fact("0", 0, observed_at=1000.0 - 500)]),
        _receipt("s1b", [_fact("0", 0, observed_at=1000.0 - 500)]),
    ]
    observations, _, _ = _observe(rows, observed_at=1000.0)
    assert all(s.stale for s in observations["src_1"].shards)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_UNKNOWN)


def test_fresh_fact_within_window_is_used() -> None:
    rows = [
        _receipt("s1", [_fact("0", 0, observed_at=1000.0 - 10)]),
        _receipt("s1b", [_fact("0", 0, observed_at=1000.0 - 10)]),
    ]
    observations, _, _ = _observe(rows, observed_at=1000.0)
    assert not any(s.stale for s in observations["src_1"].shards)
    assert observations["src_1"].aggregate() == (True, False, "")


def test_rebalance_backpressure_paused_are_blockers() -> None:
    rows = [
        _receipt("s1", [_fact("0", 0, assigned=False)]),
        _receipt("s1b", [_fact("0", 0, backpressure=True)]),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_REBALANCE)

    rows = [
        _receipt("s1", [_fact("0", 0)]),
        _receipt("s1b", [_fact("0", 0, paused=True)]),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_PAUSED)


# --- 4. 取最新收据（epoch/event_seq 最大） ---------------------------------


def test_latest_receipt_wins() -> None:
    # SQL 已按 step_id, epoch DESC, event_seq DESC 排序；第一条即最新
    rows = [
        _receipt("s1", [_fact("0", 7)], epoch=1, event_seq=5),
        _receipt("s1", [_fact("0", 0)], epoch=0, event_seq=9),
        _receipt("s1b", [_fact("0", 7)], epoch=1, event_seq=5),
        _receipt("s1b", [_fact("0", 0)], epoch=0, event_seq=9),
    ]
    observations, _, _ = _observe(rows)
    assert observations["src_1"].aggregate() == (True, True, "")


# --- 5. 其它口径 ------------------------------------------------------------


def test_plan_without_step_ids_has_no_partition() -> None:
    observations, _, db = _observe([], plans=[_plan(step_ids=())])
    assert observations["src_1"].shards == ()
    assert observations["src_1"].aggregate() == (False, False, nodata.REASON_NO_PARTITION)
    assert db.calls == []


def test_multiple_plans_are_independent() -> None:
    rows = [
        _receipt("s1", [_fact("0", 0)]),
        _receipt("s2", [_fact("0", 3)]),
    ]
    plans = [_plan("src_a", ("s1",)), _plan("src_b", ("s2",))]
    observations, _, _ = _observe(rows, plans=plans)
    assert observations["src_a"].aggregate() == (True, False, "")
    assert observations["src_b"].aggregate() == (True, True, "")
