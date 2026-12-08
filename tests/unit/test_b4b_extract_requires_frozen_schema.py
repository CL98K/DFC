"""R09：extract 缺冻结行 schema 必须拒绝，不得回退到下游声明/样本（§6.3.3）。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R09）：自动 extract 在
快照没声明 `read_spec.row_schema` 时回退到下游变换的入边声明（
`placement.py:409,493,522-527`、`plan.py:143-150`、`runner.py:771-776`）。权威来源是
`dfc/services/exec/chunks.py::_source_row_schema`：`read_spec.row_schema` 是 §6.3.3 的
唯一权威。所以「缺」只能在入口明确失败，不能编一份出来。

两条路径各一个闸门：
- 放置期 `placement.build_plan` → `PlacementError("schema_unknown", ...)`；
- 运行期 `StepRunner._open_source` → `ConnError("encoding", ...)`，且在连库之前。
"""

from __future__ import annotations

from rt_ports import PORTS

import asyncio
from typing import Any

import pytest

from dfc.runtime.connectors.base import ConnError
from dfc.runtime.step import runner as runner_mod
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan
from dfc.runtime.step.runner import StepRunner
from dfc.runtime.worker import placement as placement_mod
from dfc.runtime.worker.placement import PlacementError
from dfc.services.exec import eval_context as eval_context_service

#: §6.3.3 冻结行 schema 文档（`rowschema.RowSchema.from_document` 只认这五个根键）。
FROZEN_SCHEMA: dict[str, Any] = {
    "schema_version": 1,
    "fields": [
        {
            "field_id": "id",
            "name": "id",
            "nullable": False,
            "missing": False,
            "type": {"kind": "int64"},
        }
    ],
    "unique_key": ["id"],
    "row_order": "frozen_ordinal",
    "extra_fields": "reject",
}


def _source_plan(read_spec: dict[str, Any]) -> StepPlan:
    return StepPlan(
        execution_id="exec-r09",
        step_id="s1",
        name="s1",
        trace_id="trace-r09",
        worker="w1",
        source=SourcePlan(
            execution_id="exec-r09",
            step_id="s1",
            plan_id="sp-r09",
            # `ds_type` 只影响 connector 选择；这里用 sqlite 避免任何真库依赖
            source_identity={"ds_type": "sqlite", "ds": {"path": ":memory:"}, "secret": ""},
            read_spec=read_spec,
        ),
    )


# --------------------------------------------------------------------------- #
# 运行期：`_open_source`
# --------------------------------------------------------------------------- #
def test_runner_refuses_source_without_frozen_row_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """缺 `read_spec.row_schema` → `ConnError("encoding")`，且不走到连库。"""

    def _no_connector(ds_type: str) -> Any:  # pragma: no cover - 不该被调用
        raise AssertionError("缺冻结行 schema 时不得进入 connector 阶段")

    monkeypatch.setattr(runner_mod, "build_connector", _no_connector)
    plan = _source_plan({"schema": "", "table": "t1", "columns": ["id"]})
    runner = StepRunner(None, plan)

    with pytest.raises(ConnError) as caught:
        asyncio.run(runner._open_source(ChunkLimits()))

    assert caught.value.kind == "encoding"
    message = str(caught.value)
    assert "缺少冻结行 schema" in message
    # 报错必须指向唯一的权威字段，避免又被人接一条「从下游声明补」的退路
    assert "read_spec.row_schema" in message
    assert "§6.3.3" in message


def test_runner_passes_gate_with_frozen_row_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """声明了冻结 schema 就过闸门（这里用哨兵证明已进入 connector 阶段）。"""

    class _Reached(Exception):
        pass

    def _sentinel(ds_type: str) -> Any:
        assert ds_type == "sqlite"
        raise _Reached()

    monkeypatch.setattr(runner_mod, "build_connector", _sentinel)
    plan = _source_plan(
        {"schema": "", "table": "t1", "columns": ["id"], "row_schema": dict(FROZEN_SCHEMA)}
    )
    runner = StepRunner(None, plan)

    with pytest.raises(_Reached):
        asyncio.run(runner._open_source(ChunkLimits()))


# --------------------------------------------------------------------------- #
# 放置期：`build_plan`
# --------------------------------------------------------------------------- #
def _snapshot(read: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": "run-r09",
        "nodes": [
            {
                "step_id": "s1",
                "kind": "extract",
                "name": "s1",
                "read": read,
                "topic_out": None,
            }
        ],
        "edges": [],
        "pairs": [],
    }


def _patch_placement(monkeypatch: pytest.MonkeyPatch, snapshot: dict[str, Any]) -> None:
    async def _execution_row(db: Any, execution_id: str) -> dict[str, Any]:
        # O09：新受理的执行必须带冻结求值上下文，否则放置期在 `_step_row` **之前**就拒
        # （`eval_context_missing`），这个用例根本走不到 R09 的 schema 闸门。所以给一份
        # 完整的上下文——本用例关心的是「缺冻结行 schema 才拒」，不是求值上下文。
        return {
            "id": execution_id,
            "trace_id": "trace-r09",
            "run_id": "run-r09",
            "eval_context": eval_context_service.new_eval_context(
                execution_id=execution_id, run_id="run-r09"
            ),
        }

    async def _step_row(db: Any, execution_id: str, step_id: str) -> dict[str, Any]:
        return {"name": step_id, "epoch": 0, "attempt": 1}

    async def _release_snapshot(db: Any, execution: dict[str, Any]) -> dict[str, Any]:
        return snapshot

    async def _identity(db: Any, ds_id: str, *, keyring: Any = None, ports: Any = None) -> dict[str, Any]:
        return {"ds_type": "sqlite", "ds": {"path": ":memory:"}, "secret": ""}

    async def _limits(db: Any) -> ChunkLimits:
        return ChunkLimits()

    monkeypatch.setattr(placement_mod, "_execution_row", _execution_row)
    monkeypatch.setattr(placement_mod, "_step_row", _step_row)
    monkeypatch.setattr(placement_mod, "_release_snapshot", _release_snapshot)
    monkeypatch.setattr(placement_mod, "_identity", _identity)
    monkeypatch.setattr(placement_mod, "load_limits", _limits)


def test_placement_refuses_extract_without_frozen_row_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """放置期缺 `read.row_schema` → `schema_unknown`，不落一份推断出来的计划。"""
    _patch_placement(monkeypatch, _snapshot({"ds_id": "ds1", "table": "t1"}))

    with pytest.raises(PlacementError) as caught:
        asyncio.run(
            placement_mod.build_plan(
                None, execution_id="exec-r09", step_id="s1", node_id="n1"
            , ports=PORTS)
        )

    assert caught.value.kind == "schema_unknown"
    assert "read.row_schema" in caught.value.message
    assert "§6.3.3" in caught.value.message


def test_placement_keeps_declared_row_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """声明了就原样透传（不做类型推导，也不改文档）。"""
    _patch_placement(
        monkeypatch,
        _snapshot({"ds_id": "ds1", "table": "t1", "row_schema": dict(FROZEN_SCHEMA)}),
    )

    plan = asyncio.run(
        placement_mod.build_plan(None, execution_id="exec-r09", step_id="s1", node_id="n1", ports=PORTS)
    )

    assert plan.source is not None
    assert plan.source.read_spec["row_schema"] == FROZEN_SCHEMA
