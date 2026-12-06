"""B4：源块发布的确认重试与 checkpoint（R13）。

审查发现（`docs/impl/full-repository-audit-2026-12-06.md` §12 R13）：

- `runner.py` 把 `store.source_publish_checkpoint` 的返回值直接丢掉——连续确认前缀
  （恢复点）既没落进 runner 也没留下痕迹，前缀卡住时外部完全看不到；
- `confirm_source_chunk` 返回 False 有两种含义（已经确认过 / 根本没 prepare 过），
  原实现一律报 `bus_gap`：恢复重试时上一次尝试已经把这一行翻成 `PUBLISHED`，本次重投
  的是同一个 `msg_id`（被 broker 去重），发布事实其实一致，却被判成硬失败。

用例全部用假总线 + 打桩的 store 函数，只验证 `StepRunner._record_source_block` 的判定
逻辑，不连 broker、不连库。
"""

from __future__ import annotations

import logging

import pytest

from dfc.runtime.connectors.base import CHUNK_KIND_DATA, Chunk
from dfc.common import rowschema
from dfc.runtime.step import store
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan
from dfc.runtime.step.runner import StepRunner
from dfc.runtime.transport.protocol import TransportError
from support import run

_EXECUTION = "exec-b4-r13"
_STEP = "step-extract"
_PLAN_ID = "plan-b4-r13"


class _FakeBus:
    """只记录发布的最小假总线：每次都返回固定序号。"""

    backend = "fake"

    def __init__(self, seq: int = 7) -> None:
        self.seq = seq
        self.published: list[tuple[str, bytes, dict]] = []

    async def publish(self, subject: str, payload: bytes, *, headers: dict | None = None) -> int:
        self.published.append((subject, bytes(payload), dict(headers or {})))
        return self.seq

    async def close(self) -> None:
        return None


class _StubDb:
    """`_record_source_block` 的持久化全部被打桩，库对象只是占位。"""


def _schema() -> rowschema.RowSchema:
    return rowschema.RowSchema.from_platform_schema([{"name": "i", "type": "int"}])


def _plan() -> StepPlan:
    return StepPlan(
        execution_id=_EXECUTION,
        step_id=_STEP,
        source=SourcePlan(
            execution_id=_EXECUTION,
            step_id=_STEP,
            plan_id=_PLAN_ID,
            source_identity={"ds_type": "file", "ds": {"path": "demo.csv"}},
            read_spec={"kind": "file"},
            source_version={"mtime": 1},
        ),
        use_bus=True,
    )


def _chunk() -> Chunk:
    return Chunk(
        kind=CHUNK_KIND_DATA,
        chunk_id="extract-0",
        ordinal=0,
        rows=[{"i": 1}],
        partition_id="__single__",
        record_range={"rows": 1},
        schema=_schema(),
    ).seal()


def _runner(bus: _FakeBus) -> StepRunner:
    return StepRunner(_StubDb(), _plan(), limits=ChunkLimits(), bus=bus)


@pytest.fixture()
def patched(monkeypatch: pytest.MonkeyPatch):
    """把 `_record_source_block` 用到的 store 调用全部换成记录器。"""
    calls: dict[str, list] = {
        "record_source_plan": [],
        "record_source_chunk": [],
        "confirm": [],
        "state": [],
        "checkpoint": [],
    }
    confirm_result = {"value": True}
    state_result = {"value": None}
    checkpoint_result = {"value": {"confirmed_prefix": 1, "confirmed": [0], "pending": [], "eof_confirmed": False}}

    async def record_source_plan(db, row, **kwargs):
        calls["record_source_plan"].append((row, kwargs))

    async def record_source_chunk(db, **kwargs):
        calls["record_source_chunk"].append(kwargs)

    async def confirm_source_chunk(db, **kwargs):
        calls["confirm"].append(kwargs)
        return confirm_result["value"]

    async def source_chunk_state(db, **kwargs):
        calls["state"].append(kwargs)
        return state_result["value"]

    async def source_publish_checkpoint(db, **kwargs):
        calls["checkpoint"].append(kwargs)
        return dict(checkpoint_result["value"])

    monkeypatch.setattr(store, "record_source_plan", record_source_plan)
    monkeypatch.setattr(store, "record_source_chunk", record_source_chunk)
    monkeypatch.setattr(store, "confirm_source_chunk", confirm_source_chunk)
    monkeypatch.setattr(store, "source_chunk_state", source_chunk_state)
    monkeypatch.setattr(store, "source_publish_checkpoint", source_publish_checkpoint)

    yield {"calls": calls, "confirm": confirm_result, "state": state_result, "checkpoint": checkpoint_result}


def test_retry_after_already_published_is_not_a_bus_gap(patched) -> None:
    """账本里已经是 PUBLISHED（上一次尝试确认过）时，重投不算发布事实不一致。"""
    patched["confirm"]["value"] = False
    patched["state"]["value"] = store.STAGE_PUBLISHED
    bus = _FakeBus(seq=7)
    runner = _runner(bus)

    async def scenario() -> None:
        await runner._record_source_block(_chunk())

    run(scenario)

    assert runner.published_seq == 7
    assert len(bus.published) == 1
    assert patched["calls"]["state"], "确认返回 False 时必须查账本状态才能区分两种含义（R13）"


def test_never_prepared_is_still_a_bus_gap(patched) -> None:
    """账本里根本没有这一行（state=None）时仍然是硬失败：发布事实与账本不一致。"""
    patched["confirm"]["value"] = False
    patched["state"]["value"] = None
    runner = _runner(_FakeBus())

    async def scenario() -> None:
        with pytest.raises(TransportError) as excinfo:
            await runner._record_source_block(_chunk())
        assert excinfo.value.kind == "bus_gap"
        assert excinfo.value.detail["ledger_state"] is None

    run(scenario)


def test_checkpoint_result_is_kept_on_the_runner(patched) -> None:
    """checkpoint 的返回值必须被保留（恢复点），不能算完就丢。"""
    checkpoint = {"confirmed_prefix": 0, "confirmed": [], "pending": [0], "eof_confirmed": False}
    patched["checkpoint"]["value"] = checkpoint
    runner = _runner(_FakeBus(seq=3))

    async def scenario() -> None:
        await runner._record_source_block(_chunk())

    run(scenario)

    assert runner.publish_checkpoint == checkpoint
    assert patched["calls"]["checkpoint"] == [{"plan_id": _PLAN_ID}]


def test_stuck_checkpoint_warns(patched, caplog: pytest.LogCaptureFixture) -> None:
    """前缀没推进（有未确认块）时必须留痕：恢复点会停在前缀之后。"""
    patched["checkpoint"]["value"] = {"confirmed_prefix": 0, "confirmed": [], "pending": [0, 2], "eof_confirmed": False}
    runner = _runner(_FakeBus(seq=3))

    async def scenario() -> None:
        await runner._record_source_block(_chunk())

    with caplog.at_level(logging.WARNING, logger="dfc.runtime.step"):
        run(scenario)

    assert any("checkpoint 未推进" in record.getMessage() for record in caplog.records)
