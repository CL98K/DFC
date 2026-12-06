# -*- coding: utf-8 -*-
"""§4.2.1：模型 I/O 声明（`spec.structure` + `spec.mapping`）必须随包冻结。

合同（本用例锁定）：

1. 声明了 structure/mapping 的节点，其**原始声明与摘要**进 `io_contract.io_wiring`，
   运行期据此适配，不必再回读模型行；
2. 改映射会改包指纹（`fp_source`/`package_id`），只改布局（坐标/标题）不会；
3. 只声明一半（有 structure 没 mapping，反之亦然）或版本/基数不合，构建期就拒，
   不把坏声明冻进包。
"""

from __future__ import annotations

import pytest

from dfc.build.compiler import CompileError, compile_snapshot, parse_snapshot
from dfc.runtime import io_adapter

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
]
FILTER = {"op": "filter", "expr": "$.amount > 10"}

STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "json",
    "root": {
        "type": "object",
        "nullable": False,
        "children": [
            {"key": "id", "node": {"type": "int64", "nullable": False}},
            {"key": "amount", "node": {"type": "decimal", "nullable": True}},
        ],
    },
}
MAPPING = {
    "cardinality": "one",
    "record_path": [],
    "bindings": [
        {"column": "id", "path": [{"key": "id"}]},
        {"column": "amount", "path": [{"key": "amount"}]},
    ],
}


def _node(node_id: str, node_type: str, spec: dict | None = None, **extra) -> dict:
    node = {"node_id": node_id, "node_type": node_type, "spec": spec or {}}
    node.update(extra)
    return node


def _edge(edge_id: str, from_node: str, to_node: str, kind: str = "stream") -> dict:
    return {"edge_id": edge_id, "from_node": from_node, "to_node": to_node, "kind": kind}


def _model(*, output_spec: dict | None = None, layout: dict | None = None) -> dict:
    nodes = [
        _node("n_start", "start"),
        _node("v1", "vtable", {"fields": FIELDS}),
        _node("n_op", "operator", FILTER),
        _node("v2", "vtable", {"fields": FIELDS}),
        _node("n_out", "output", output_spec if output_spec is not None else {"fields": ["id", "amount"]}),
    ]
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "v1", "n_op"),
        _edge("e3", "n_op", "v2"),
        _edge("e4", "v2", "n_out"),
    ]
    model = {"model_id": "m1", "nodes": nodes, "edges": edges}
    if layout is not None:
        model["layout"] = layout
    return model


def _compile(model: dict):
    return compile_snapshot(parse_snapshot(model, model_id="m1"), target_version="v1")


def _output_spec(structure=STRUCTURE, mapping=MAPPING) -> dict:
    return {"fields": ["id", "amount"], "structure": structure, "mapping": mapping}


def test_io_wiring_is_frozen_into_io_contract() -> None:
    compiled = _compile(_model(output_spec=_output_spec()))
    wiring = compiled.io_contract["io_wiring"]
    assert [item["node_id"] for item in wiring] == ["n_out"]
    item = wiring[0]
    assert item["kind"] == "json"
    assert item["cardinality"] == "one"
    assert item["record_path"] == []
    assert [b["column"] for b in item["mapping"]["bindings"]] == ["id", "amount"]
    assert item["structure"] == STRUCTURE
    assert item["digest"] == io_adapter.io_contract_digest(STRUCTURE, MAPPING)


def test_mapping_change_moves_package_identity() -> None:
    base = _compile(_model(output_spec=_output_spec()))
    remapped = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [
            {"column": "id", "path": [{"key": "amount"}]},
            {"column": "amount", "path": [{"key": "id"}]},
        ],
    }
    changed = _compile(_model(output_spec=_output_spec(mapping=remapped)))
    assert changed.package_id != base.package_id
    assert changed.fingerprints["fp_source"] != base.fingerprints["fp_source"]


def test_layout_only_change_keeps_package_identity() -> None:
    base = _compile(_model(output_spec=_output_spec()))
    moved = _compile(
        _model(
            output_spec=_output_spec(),
            layout={"n_out": {"x": 640, "y": 480, "w": 200, "h": 120}},
        )
    )
    assert moved.package_id == base.package_id


def test_structure_without_mapping_is_rejected_at_build() -> None:
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(output_spec={"fields": ["id", "amount"], "structure": STRUCTURE}))
    assert excinfo.value.kind == "bad_io_mapping"
    assert "n_out" in str(excinfo.value)


def test_unsupported_structure_version_is_rejected_at_build() -> None:
    bad = dict(STRUCTURE, version="dfc-io-tree-v2")
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(output_spec=_output_spec(structure=bad)))
    assert excinfo.value.kind == "bad_io_mapping"


def test_overlapping_binding_targets_are_rejected_at_build() -> None:
    overlapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [
            {"column": "id", "path": [{"key": "id"}]},
            {"column": "amount", "path": [{"key": "id"}]},
        ],
    }
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(output_spec=_output_spec(mapping=overlapping)))
    assert excinfo.value.kind == "bad_io_mapping"


def test_structure_over_budget_is_rejected_at_build_with_its_own_kind() -> None:
    """§4.2.2：声明本身超预算（类型节点/成员）→ 构建期拒，kind 单列 413 那一档。"""
    wide = {
        "type": "object",
        "children": [{"key": f"k{i}", "node": {"type": "int64"}} for i in range(1024)],
    }
    nested = {"type": "object", "children": [{"key": f"c{i}", "node": wide} for i in range(17)]}
    structure = {"version": "dfc-io-tree-v1", "kind": "json", "root": nested}
    mapping = {"cardinality": "one", "record_path": [], "bindings": [{"column": "v", "path": []}]}
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(output_spec=_output_spec(structure=structure, mapping=mapping)))
    assert excinfo.value.kind == "io_budget_exceeded"
    assert "预算" in str(excinfo.value) or "16384" in str(excinfo.value)


def test_table_with_unmapped_required_column_is_rejected_at_build() -> None:
    """§4.2.2 汇端：目标表 `nullable=false` 列必须全部有映射来源，缺即不可发布。"""
    structure = {
        "version": "dfc-io-tree-v1",
        "kind": "table",
        "fields": [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "name", "type": "string", "nullable": False},
        ],
    }
    mapping = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [{"column": "id", "path": [{"index": 0}]}],
    }
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(output_spec=_output_spec(structure=structure, mapping=mapping)))
    assert excinfo.value.kind == "bad_io_mapping"
    assert "name" in str(excinfo.value)
