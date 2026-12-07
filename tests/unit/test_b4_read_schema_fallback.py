"""R09 回归：自动 extract 计划的冻结行 schema 与 runner 侧回退（§6.3.3）。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R09）指出：
`placement.py:409` 自动 SourcePlan 的 `read_spec.row_schema` 恒为 None，`plan.py:143`
沿用它；`runner.py:772-776` 确有 `_plan_row_schema` 回退，但 `placement.py:541-565`
只为非 extract 建 `TransformPlan`，所以纯 extract 没有这条补救。

本文件锁定两件事：

1. **释放快照里已经声明的冻结 schema 不许被丢掉**：`_read_spec` 只做形状转换，
   快照 `read.row_schema` 若已是合法的 `dfc-row-schema-v1` 文档，必须原样进
   `ReadSpec.row_schema`；没有该键时仍然是 None（fail-closed，绝不按样本/列名猜）。
2. **`_plan_row_schema` 的适用范围**：它只服务「入边块」——`_FrozenInputs`（账本里
   已冻结的上游块）与 `_BusInputs`（总线上的上游块），此时变换链的入边声明就是上游
   块的列序/类型。**源读取不再走它**：R09 收紧后 `_open_source` 在 `read_spec.row_schema`
   缺失时直接拒（见 `tests/unit/test_b4b_extract_requires_frozen_schema.py`），不再拿
   下游声明顶替（那是「凭空造一份 schema」，审计条目 R09 的原缺陷）。

纯 extract 缺 schema 时的真实后果（真库读失败）见
`tests/integration/test_b4_extract_schema_gap.py`。
"""

from __future__ import annotations

from rt_ports import PORTS

from typing import Any

from dfc.common import rowschema
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan, TransformPlan
from dfc.runtime.step.runner import _plan_row_schema
from dfc.runtime.worker.placement import _read_spec

#: 与 `tests/integration/_row_schema_fixtures.py` 同构的三列声明（列序即冻结列序）。
PLATFORM_FIELDS: list[dict[str, Any]] = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "name", "type": "string", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)", "nullable": False},
]
SCHEMA_DOCUMENT = rowschema.RowSchema.from_platform_schema(PLATFORM_FIELDS).document
LIMITS = ChunkLimits(block_rows=1000, block_bytes=8 * 1024 * 1024, block_latency_ms=1000)


def _source(read_spec: dict[str, Any]) -> SourcePlan:
    return SourcePlan(
        execution_id="exe_b4_r09",
        step_id="s_extract",
        plan_id="sp_b4_r09",
        source_identity={"ds_id": "ds1", "ds_type": "postgresql", "type": "postgresql"},
        read_spec=read_spec,
        source_version={},
        manifest={},
        plan_hash="hash",
    )


def _extract_spec(**overrides: Any) -> dict[str, Any]:
    spec = {
        "schema": "public",
        "table": "t",
        "sql": "",
        "columns": [],
        "order_by": [],
        "start_after": None,
        "end_at": None,
        "partition_id": "__single__",
        "block_rows": 1000,
        "block_bytes": 8 * 1024 * 1024,
        "block_latency_ms": 1000,
        "params": {},
        "row_schema": None,
    }
    spec.update(overrides)
    return spec


# ----------------------------------------------------------------------
# 1. 放置期：快照里已声明的冻结 schema 必须原样透传
# ----------------------------------------------------------------------
def test_placement_read_spec_keeps_declared_row_schema() -> None:
    """快照 `read.row_schema` 是合法文档时，`_read_spec` 不许把它丢掉。"""
    node = {
        "read": {
            "ds_id": "ds1",
            "table": "public.t",
            "row_schema": dict(SCHEMA_DOCUMENT),
        }
    }
    spec = _read_spec(node, LIMITS, ports=PORTS)
    assert spec["row_schema"] == SCHEMA_DOCUMENT, (
        "释放快照已经声明的冻结行 schema 被 placement 丢掉了："
        f"read_spec.row_schema={spec['row_schema']!r}"
    )
    # 透传的文档必须还能还原成 RowSchema（不是形状不对的字典）
    assert list(rowschema.RowSchema.from_document(spec["row_schema"]).names) == [
        "id",
        "name",
        "amount",
    ]


def test_placement_read_spec_without_declaration_stays_none() -> None:
    """快照没声明 schema 时保持 None：绝不按列名/样本猜一个出来。"""
    spec = _read_spec({"read": {"ds_id": "ds1", "table": "public.t"}}, LIMITS, ports=PORTS)
    assert spec["row_schema"] is None


def test_placement_read_spec_ignores_malformed_row_schema() -> None:
    """形状不对的声明（非对象）按缺失处理，留给下游明确报错。"""
    spec = _read_spec({"read": {"ds_id": "ds1", "table": "public.t", "row_schema": []}}, LIMITS, ports=PORTS)
    assert spec["row_schema"] is None


# ----------------------------------------------------------------------
# 2. runner 侧回退优先级
# ----------------------------------------------------------------------
def test_plan_row_schema_prefers_transform_input_fields() -> None:
    """有变换链时用入边声明构 schema（与源计划文档冲突时也以入边声明为准）。"""
    plan = StepPlan(
        execution_id="exe_b4_r09",
        step_id="s_extract",
        source=_source(_extract_spec(row_schema=dict(SCHEMA_DOCUMENT))),
        transform=TransformPlan(
            execution_id="exe_b4_r09",
            step_id="s_extract",
            operators=[],
            input_schema={
                "fields": [
                    {"name": "id", "type": "int", "nullable": False},
                    {"name": "name", "type": "string", "nullable": False},
                    {"name": "amount", "type": "decimal(12,2)", "nullable": False},
                ]
            },
        ),
    )
    schema = _plan_row_schema(plan)
    assert schema is not None
    assert list(schema.names) == ["id", "name", "amount"]


def test_plan_row_schema_uses_frozen_source_document() -> None:
    """没有变换链时退回源计划冻结的 `read_spec.row_schema` 文档。"""
    plan = StepPlan(
        execution_id="exe_b4_r09",
        step_id="s_extract",
        source=_source(_extract_spec(row_schema=dict(SCHEMA_DOCUMENT))),
    )
    schema = _plan_row_schema(plan)
    assert schema is not None
    assert list(schema.names) == ["id", "name", "amount"]


def test_plan_row_schema_none_for_pure_extract() -> None:
    """纯 extract 且快照没声明 schema → None（connector 随后明确报错，不猜）。"""
    plan = StepPlan(execution_id="exe_b4_r09", step_id="s_extract", source=_source(_extract_spec()))
    assert _plan_row_schema(plan) is None
