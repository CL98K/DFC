"""R18 回归：sink 效果账本必须指认目标，且「提交结果未知」不得被当成失败重放。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:267`）：
`runner.py:639,1124` 写目标成功后落账的 `target_receipt` 只有行数/字节/耗时，
不写目标身份；`:1045-1085` 写目标超时后弃线程，但那条线程可能已经在目标端提交，
账本却只当 `network` 可重试失败 —— 外层重试会把「可能已写」再写一遍。

合同：`docs/design/数织云DFC架构设计.md:3940-3995`（A.1.5.4）—— 超时/断连等提交结果
未知必须显式停在 BLOCKED_UNKNOWN，只有按幂等键对账确认后才能转成功或明确失败，
禁止换 key 重写。
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from dfc.runtime.connectors.base import ConnError
from dfc.runtime.step import runner, store
from dfc.runtime.step.plan import ChunkLimits, SinkPlan, StepPlan

EXECUTION_ID = "exec-r18"
STEP_ID = "load-r18"
SECRET = "s3cr3t-do-not-leak"


def _plan() -> StepPlan:
    sink = SinkPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        target_identity={
            "ds_type": "postgresql",
            "ds": {"host": "10.0.0.7", "port": 5432, "db_name": "dw", "user": "etl"},
            "secret": SECRET,
        },
        write_spec={
            "schema": "dwd",
            "table": "dwd_orders",
            "mode": "upsert",
            "match_keys": ["order_id"],
        },
        idempotency={"table": "dwd_orders", "match_keys": ["order_id"]},
    )
    return StepPlan(execution_id=EXECUTION_ID, step_id=STEP_ID, sink=sink)


def _chunk(**over: object) -> SimpleNamespace:
    base = {
        "partition_id": "__single__",
        "chunk_id": "c1",
        "row_count": 3,
        "bytes": 96,
        "payload_sha256": "a" * 64,
    }
    base.update(over)
    return SimpleNamespace(**base)


class _Recorder:
    """替身账本：只记调用，不碰真库。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []


@pytest.fixture()
def ledger(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()

    async def fake(db, **kwargs):  # noqa: ANN001, ANN003
        rec.calls.append(kwargs)

    monkeypatch.setattr(store, "record_sink_effect", fake)
    return rec


# --------------------------------------------------------------- 目标身份进键与收据


def test_effect_key_carries_target_identity_and_no_secret(ledger: _Recorder) -> None:
    """同一块写向不同目标表必须是不同的幂等键（原来目标只经 idempotency 间接参与）。"""
    runner_obj = runner.StepRunner(None, _plan())
    chunk = _chunk()
    key_orders = runner_obj._effect_key(chunk)

    runner_obj.plan.sink.write_spec["table"] = "dwd_orders_v2"
    key_v2 = runner_obj._effect_key(chunk)

    assert key_orders != key_v2, "目标表变了而幂等键不变：两次不同的副作用会撞成一次"
    assert SECRET not in key_orders
    # 再算一次要稳定（重放同一块同一目标必须同键）
    assert runner_obj._effect_key(chunk) == key_v2


def test_sink_effect_receipt_names_the_target(ledger: _Recorder) -> None:
    runner_obj = runner.StepRunner(None, _plan())
    receipt = runner_obj._sink_effect_receipt(_chunk(), 7)

    assert receipt["rows"] == 3 and receipt["bytes"] == 96 and receipt["cost_ms"] == 7
    target = receipt["target"]
    assert target["ds_type"] == "postgresql"
    assert target["ds"]["host"] == "10.0.0.7"
    assert target["table"] == "dwd_orders"
    assert target["mode"] == "upsert"
    assert target["match_keys"] == ["order_id"]
    assert SECRET not in json.dumps(receipt, ensure_ascii=False)


# --------------------------------------------------------------- 超时 = 结果未知


def test_write_timeout_records_blocked_unknown(monkeypatch: pytest.MonkeyPatch, ledger: _Recorder) -> None:
    """写目标超时：账本记 BLOCKED_UNKNOWN、错误不可重试，并锁住这块不再提交。"""
    monkeypatch.setattr(runner, "SINK_WRITE_TIMEOUT_SECONDS", 0.05)

    class _HangingWorker:
        def __init__(self) -> None:
            self.calls = 0

        async def call(self, fn, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
            self.calls += 1
            await asyncio.sleep(30)
            return fn(*args, **kwargs)

    class _Sink:
        def write_chunks(self, spec, chunks):  # noqa: ANN001, ANN002
            raise AssertionError("目标端挂住时不会走到这里")

    plan = _plan()
    runner_obj = runner.StepRunner(None, plan)
    chunk = _chunk()

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner_obj._write_sink(_HangingWorker(), _Sink(), chunk, ChunkLimits())
        assert caught.value.kind == "unknown"
        assert caught.value.retryable is False
        assert "写目标超时" in caught.value.message

        assert len(ledger.calls) == 1, "超时必须留一条账，不然事后无法对账"
        call = ledger.calls[0]
        assert call["state"] == store.EFFECT_BLOCKED_UNKNOWN
        assert call["chunk_id"] == "c1"
        assert call["partition_id"] == "__single__"
        assert call["target_receipt"]["target"]["table"] == "dwd_orders"
        assert call["target_receipt"]["phase"] == "write_timeout"
        assert SECRET not in json.dumps(call, ensure_ascii=False, default=str)
        assert ("__single__", "c1") in runner_obj._unknown_effects

    asyncio.run(body())


def test_unknown_effect_is_not_resubmitted(monkeypatch: pytest.MonkeyPatch, ledger: _Recorder) -> None:
    """已知结果未知的块再写一次 = 把一次副作用做成两次：必须先拒绝，且不碰目标端。"""
    monkeypatch.setattr(runner, "SINK_WRITE_TIMEOUT_SECONDS", 5.0)

    class _Worker:
        def __init__(self) -> None:
            self.calls = 0

        async def call(self, fn, *args, **kwargs):  # noqa: ANN001, ANN002, ANN003
            self.calls += 1
            return fn(*args, **kwargs)

    class _Sink:
        def __init__(self) -> None:
            self.calls = 0

        def write_chunks(self, spec, chunks):  # noqa: ANN001, ANN002
            self.calls += 1
            raise AssertionError("结果未知的块不得再次提交")

    plan = _plan()
    runner_obj = runner.StepRunner(None, plan)
    runner_obj._unknown_effects.add(("__single__", "c1"))
    worker, sink = _Worker(), _Sink()

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner_obj._write_sink(worker, sink, _chunk(), ChunkLimits())
        assert caught.value.kind == "unknown"
        assert worker.calls == 0 and sink.calls == 0
        assert ledger.calls == [], "被拒绝的重复提交不该写成功收据"

    asyncio.run(body())
