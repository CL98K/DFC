# -*- coding: utf-8 -*-
"""`dfc.build.compiler` 的 table 依赖语义（契约 :912 / 架构 :520-560）。

资源节点出边是**只读整表的 table 依赖**，不是流：它不占 DATA 块号、不参与
算子链、也不能被当成 operator 的上游 stream 或虚拟表的直连写入。
"""

from __future__ import annotations

import json

import pytest

from dfc.build.compiler import CompileError, compile_snapshot, parse_snapshot

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
    {"name": "name", "type": "string(32)"},
]
FILTER = {"op": "filter", "expr": "$.amount > 10"}


def _node(node_id: str, node_type: str, spec: dict | None = None) -> dict:
    return {"node_id": node_id, "node_type": node_type, "spec": spec or {}}


def _edge(edge_id: str, from_node: str, to_node: str, kind: str = "stream") -> dict:
    return {
        "edge_id": edge_id,
        "from_node": from_node,
        "to_node": to_node,
        "kind": kind,
    }


def _base_nodes() -> list[dict]:
    return [
        _node("n_start", "start"),
        _node("r1", "resource", {"resource_id": "res_1"}),
        _node("v1", "vtable", {"fields": FIELDS}),
        _node("n_op", "operator", FILTER),
        _node("v2", "vtable", {"fields": FIELDS}),
        _node("n_out", "output", {"fields": ["id", "amount"]}),
    ]


def _compile(model: dict):
    snapshot = parse_snapshot(model, model_id=model.get("model_id", "m1"))
    return compile_snapshot(snapshot, target_version="v1")


def test_resource_operator_table_edge_compiles_and_keeps_stream_schema():
    """resource→operator 是 table 依赖：算子入结构仍取唯一 stream 上游 v1。"""
    nodes = _base_nodes()
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "n_start", "r1"),
        _edge("e3", "r1", "n_op", kind="table"),
        _edge("e4", "v1", "n_op"),
        _edge("e5", "n_op", "v2"),
        _edge("e6", "v2", "n_out"),
    ]
    compiled = _compile({"model_id": "m1", "nodes": nodes, "edges": edges})
    assert [step.step_id for step in compiled.steps] == ["n_op", "n_out"]
    assert compiled.package.steps["n_op"].input_schema.names == ("id", "amount", "name")
    # 冻结包里 table 依赖保留 kind，不被复制成 stream
    model_json = json.loads(compiled.files["model/model.json"])
    kinds = {edge["edge_id"]: edge.get("kind") for edge in model_json["edges"]}
    assert kinds["e3"] == "table"
    assert kinds["e4"] == "stream"


def test_resource_table_edge_into_operator_produced_vtable_is_not_direct_input():
    """v2 由算子产出、同时有一条 resource→v2 的 table 依赖：不是「两条路同时写」。"""
    nodes = _base_nodes()
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "n_start", "r1"),
        _edge("e3", "v1", "n_op"),
        _edge("e4", "n_op", "v2"),
        _edge("e5", "r1", "v2", kind="table"),
        _edge("e6", "v2", "n_out"),
    ]
    compiled = _compile({"model_id": "m1", "nodes": nodes, "edges": edges})
    assert [step.step_id for step in compiled.steps] == ["n_op", "n_out"]


def test_table_edge_is_not_an_operator_upstream_vtable():
    """算子只有 resource 的 table 入边：没有 stream 上游，必须报 dangling_operator。"""
    nodes = _base_nodes()
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "n_start", "r1"),
        _edge("e3", "r1", "n_op", kind="table"),
        _edge("e4", "n_op", "v2"),
        _edge("e5", "v2", "n_out"),
    ]
    with pytest.raises(CompileError) as err:
        _compile({"model_id": "m1", "nodes": nodes, "edges": edges})
    assert err.value.kind == "dangling_operator"


def test_two_real_operator_streams_still_rejected():
    """排除 table 边不能放宽真正的多流合并：两条算子 stream 入边仍然报 multi_chain。"""
    nodes = [
        _node("n_start", "start"),
        _node("v1", "vtable", {"fields": FIELDS}),
        _node("op_a", "operator", FILTER),
        _node("op_b", "operator", {"op": "select", "fields": ["id"]}),
        _node("v2", "vtable", {"fields": FIELDS}),
        _node("n_out", "output", {"fields": ["id"]}),
    ]
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "v1", "op_a"),
        _edge("e3", "v1", "op_b"),
        _edge("e4", "op_a", "v2"),
        _edge("e5", "op_b", "v2"),
        _edge("e6", "v2", "n_out"),
    ]
    with pytest.raises(CompileError) as err:
        _compile({"model_id": "m1", "nodes": nodes, "edges": edges})
    assert err.value.kind == "multi_chain"
