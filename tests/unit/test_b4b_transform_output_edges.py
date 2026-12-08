"""R11 回归：transform 的产出必须发到**冻结的已声明输出边**，且不得自动推断补边。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md` §12 R11）：
`dfc/runtime/step/runner.py:600,607,633-650` 里变换产物只 `_write_sink` + 记 sink 效果账，
`_prepare_bus`（`dfc/runtime/worker/supervisor.py:548`）也只给提取阶段 provision 出边，
于是 transform → transform 的数据边在总线上根本不存在，下游只能回退成 PG 直读账本。

合同（lead m01365）：
① 变换只发**已声明**的输出边（快照 `nodes[].topic_out` + `edges[role=stream,from=step]`）；
② 声明与冻结边缺失/多出/顺序不一致，按入口（放置期）拒绝；
③ 禁止按下游需要自动推断补边。
"""

from __future__ import annotations

from rt_ports import PORTS
import functools

def _WS(*args, **kwargs):
    from dfc.runtime.worker.supervisor import WorkerSupervisor

    return WorkerSupervisor(*args, ports=PORTS, **kwargs)

import asyncio
from types import SimpleNamespace

import pytest

from dfc.runtime.connectors.base import CHUNK_KIND_DATA, CHUNK_KIND_EOF, Chunk
from dfc.runtime.step import runner
from dfc.runtime.step.plan import StepPlan, TransformPlan
from dfc.runtime.transport.protocol import subject_for
from dfc.runtime.worker import dispatch, placement

HDR_KIND = runner.HDR_KIND
HDR_CHUNK_ID = runner.HDR_CHUNK_ID
HDR_PARTITION = runner.HDR_PARTITION
HDR_STEP_ID = runner.HDR_STEP_ID

EXECUTION_ID = "exec-r11"
STEP_ID = "t1"
ROLE_STREAM = "stream"


def _snapshot(*, topic_out: str | None, edges: list[dict[str, str]]) -> dict[str, object]:
    return {
        "nodes": [
            {"step_id": "s1", "kind": "extract", "topic_out": "dfc.run_{execution_id}.s1"},
            {"step_id": STEP_ID, "kind": "transform", "topic_out": topic_out},
            {"step_id": "k1", "kind": "load", "topic_out": None},
        ],
        "edges": edges,
    }


_IN_EDGE = {"from": "s1", "to": STEP_ID, "role": ROLE_STREAM}
_OUT_EDGE = {"from": STEP_ID, "to": "k1", "role": ROLE_STREAM}


# ------------------------------------------------------- 冻结声明 → 计划字段


def test_declared_output_edges_come_from_frozen_snapshot() -> None:
    snapshot = _snapshot(topic_out="dfc.run_{execution_id}.t1", edges=[_IN_EDGE, _OUT_EDGE])
    assert placement.declared_output_edges(snapshot, STEP_ID, EXECUTION_ID, ports=PORTS) == [
        subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)
    ]


def test_load_step_declares_no_output_edge() -> None:
    snapshot = _snapshot(topic_out="dfc.run_{execution_id}.t1", edges=[_IN_EDGE, _OUT_EDGE])
    # 装载步骤把数据写进目标库，不往总线发块：`topic_out` 在快照里恒为 None。
    assert placement.declared_output_edges(snapshot, "k1", EXECUTION_ID, ports=PORTS) == []


def test_missing_topic_out_with_frozen_edge_is_rejected() -> None:
    snapshot = _snapshot(topic_out=None, edges=[_IN_EDGE, _OUT_EDGE])
    with pytest.raises(placement.PlacementError) as excinfo:
        placement.declared_output_edges(snapshot, STEP_ID, EXECUTION_ID, ports=PORTS)
    assert excinfo.value.kind == "output_undeclared"


def test_topic_out_without_frozen_edge_is_rejected() -> None:
    # 声明了输出主题，但冻结拓扑里没有任何下游 stream 边 → 多出来的声明，不是偶发。
    snapshot = _snapshot(topic_out="dfc.run_{execution_id}.t1", edges=[_IN_EDGE])
    with pytest.raises(placement.PlacementError) as excinfo:
        placement.declared_output_edges(snapshot, STEP_ID, EXECUTION_ID, ports=PORTS)
    assert excinfo.value.kind == "output_edge_missing"


def test_plan_roundtrip_keeps_declared_outputs() -> None:
    subject = subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)
    plan = StepPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        transform=TransformPlan(
            execution_id=EXECUTION_ID,
            step_id=STEP_ID,
            operators=[{"op": "filter", "expr": "$.amount > 10"}],
            input_schema={"fields": [{"name": "amount", "type": "int"}]},
        ),
        output_edges=[subject],
    )
    restored = dispatch.plan_from_dict(dispatch.plan_to_json(plan))
    assert restored.output_edges == [subject]


# ------------------------------------------------------- 发布腿（子进程）


class _FakeBus:
    def __init__(self) -> None:
        self.published: list[dict[str, object]] = []

    async def publish(self, subject: str, payload: bytes, *, headers=None) -> int:  # noqa: ANN001
        self.published.append({"subject": subject, "payload": payload, "headers": dict(headers or {})})
        return len(self.published)


def _run_plan(*, output_edges: list[str]) -> StepPlan:
    return StepPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        transform=TransformPlan(
            execution_id=EXECUTION_ID,
            step_id=STEP_ID,
            operators=[{"op": "filter", "expr": "$.amount > 10"}],
            input_schema={"fields": [{"name": "amount", "type": "int"}]},
        ),
        output_edges=output_edges,
    )


def _out_chunk(ordinal: int = 0) -> Chunk:
    chunk = Chunk(
        kind=CHUNK_KIND_DATA,
        chunk_id=f"{STEP_ID}-c{ordinal}",
        ordinal=ordinal,
        partition_id="__single__",
        row_count=2,
        record_range={"start": ordinal * 2, "end": ordinal * 2 + 2},
    )
    chunk.payload = b'{"rows": []}'
    chunk.bytes = len(chunk.payload)
    return chunk.seal()


def test_transform_publishes_each_block_and_eof_on_declared_edge() -> None:
    bus = _FakeBus()
    plan = _run_plan(output_edges=[subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)])
    step_runner = runner.StepRunner(SimpleNamespace(), plan, bus=bus)

    async def _run() -> None:
        await step_runner._publish_output_blocks([_out_chunk(0), _out_chunk(1)])
        await step_runner._publish_output_eof()

    asyncio.run(_run())

    subject = subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)
    assert [item["subject"] for item in bus.published] == [subject] * 3
    kinds = [item["headers"][HDR_KIND] for item in bus.published]
    assert kinds == [CHUNK_KIND_DATA, CHUNK_KIND_DATA, CHUNK_KIND_EOF]
    chunk_ids = [item["headers"][HDR_CHUNK_ID] for item in bus.published]
    assert chunk_ids == [f"{STEP_ID}-c0", f"{STEP_ID}-c1", "__single__-eof"]
    # 边上的每条消息都必须自带身份：下游 `_BusInputs` 靠这些头做收据与去重。
    assert bus.published[0]["headers"][HDR_STEP_ID] == STEP_ID
    assert bus.published[0]["headers"][HDR_PARTITION] == "__single__"


def test_no_publish_without_declared_edge() -> None:
    # 没声明输出（旧计划/装载步骤）就不许发：R11 禁止「按下游需要」自动推断补边。
    bus = _FakeBus()
    plan = _run_plan(output_edges=[])
    step_runner = runner.StepRunner(SimpleNamespace(), plan, bus=bus)

    async def _run() -> None:
        await step_runner._publish_output_blocks([_out_chunk(0)])
        await step_runner._publish_output_eof()

    asyncio.run(_run())
    assert bus.published == []


def test_publish_without_bus_keeps_legacy_path() -> None:
    # dev/test 没有总线（`DFC_BUS` 未设置）时保持老形态：不发、也不报错。
    plan = _run_plan(output_edges=[subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)])
    step_runner = runner.StepRunner(SimpleNamespace(), plan, bus=None)

    async def _run() -> None:
        await step_runner._publish_output_blocks([_out_chunk(0)])
        await step_runner._publish_output_eof()

    asyncio.run(_run())


# ------------------------------------------------------- provision（父进程）


class _FakeManifest:
    backend = "local"
    stream = "dfc.exec"
    generation = 1

    def __init__(self, subjects: list[str]) -> None:
        self.subjects = list(subjects)

    def to_json(self) -> dict[str, object]:
        return {
            "subjects": list(self.subjects),
            "backend": self.backend,
            "stream": self.stream,
            "generation": self.generation,
        }


class _FakeProvisionBus:
    def __init__(self) -> None:
        self.provisioned: list[tuple[str, list[str]]] = []

    async def provision(self, execution_id: str, subjects: list[str]) -> _FakeManifest:
        self.provisioned.append((execution_id, list(subjects)))
        return _FakeManifest(subjects)


class _FakeDB:
    def __init__(self) -> None:
        self.writes: list[tuple[str, object]] = []

    async def execute(self, sql: str, params: object = None) -> int:  # noqa: ANN001
        self.writes.append((sql, params))
        return 1


def test_prepare_bus_provisions_declared_output_edges() -> None:
    """父进程必须为本步**已声明**的输出边 provision，否则子进程发布必然 unknown_subject。"""
    from dfc.runtime.worker.supervisor import WorkerSupervisor

    bus = _FakeProvisionBus()
    supervisor = _WS(
        _FakeDB(), "postgresql://127.0.0.1:1/none", node_id="n1", bus=bus, require_bus=True
    )

    async def _no_upstream(plan: StepPlan) -> None:
        return None

    supervisor._resolve_upstream_step = _no_upstream  # type: ignore[method-assign]
    subject = subject_for(EXECUTION_ID, STEP_ID, runner.OUTPUT_EDGE)
    plan = _run_plan(output_edges=[subject])

    asyncio.run(supervisor._prepare_bus(plan))

    assert bus.provisioned == [(EXECUTION_ID, [subject])]
    # 总线就绪 ⇒ 子进程必须经总线收发，不许退回直连账本。
    assert plan.use_bus is True
    assert plan.require_bus is True


def test_prepare_bus_skips_when_nothing_declared() -> None:
    from dfc.runtime.worker.supervisor import WorkerSupervisor

    bus = _FakeProvisionBus()
    supervisor = _WS(
        _FakeDB(), "postgresql://127.0.0.1:1/none", node_id="n1", bus=bus, require_bus=True
    )

    async def _no_upstream(plan: StepPlan) -> None:
        return None

    supervisor._resolve_upstream_step = _no_upstream  # type: ignore[method-assign]
    plan = _run_plan(output_edges=[])

    asyncio.run(supervisor._prepare_bus(plan))

    assert bus.provisioned == []
    assert plan.use_bus is False
