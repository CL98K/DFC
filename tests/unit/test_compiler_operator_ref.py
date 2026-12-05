# -*- coding: utf-8 -*-
"""`dfc.build.compiler` 对契约规范形状的算子节点与虚拟表声明的兼容（契约 :919 / §4.2）。

画布保存的算子节点用 `spec.operator_ref={op,version}` + `spec.param_values`，虚拟表用
`spec.columns`；构建侧过去只认平铺 `spec.op` 与 `spec.fields`，于是「存得下、建不出」：
带 operator_ref 的节点报「没有 op/ops 定义」，columns 表报「没有 fields」。本文件钉住
两条转化规则，避免缺陷回归。
"""

from __future__ import annotations

import asyncio

import pytest

from dfc.build.compiler import (
    CompileError,
    _assert_operator_io_digest,
    compile_snapshot,
    parse_snapshot,
)

F1 = [
    {"name": "id", "type": "string"},
    {"name": "value", "type": "float"},
]
F2 = F1 + [{"name": "out", "type": "float"}]


def _node(node_id: str, node_type: str, spec: dict) -> dict:
    return {"node_id": node_id, "node_type": node_type, "spec": spec}


def _model(op_spec: dict, *, vtable_key: str = "columns", fields2: list[dict] | None = None) -> dict:
    nodes = [
        _node("n_start", "start", {"fields": F1}),
        _node("n_in", "input", {"fields": F1}),
        _node("n_v1", "vtable", {vtable_key: F1}),
        _node("n_op", "operator", op_spec),
        _node("n_v2", "vtable", {vtable_key: fields2 if fields2 is not None else F2}),
        _node("n_out", "output", {"fields": [{"name": "out", "type": "float"}]}),
        _node("n_end", "end", {}),
    ]
    chain = ["n_start", "n_in", "n_v1", "n_op", "n_v2", "n_out", "n_end"]
    edges = [
        {"edge_id": f"e{index}", "from_node": a, "to_node": b, "kind": "stream"}
        for index, (a, b) in enumerate(zip(chain, chain[1:]))
    ]
    return {"model_id": "m1", "nodes": nodes, "edges": edges}


def _compile(model: dict):
    return compile_snapshot(parse_snapshot(model, model_id="m1"), target_version="v1")


def test_operator_ref_with_param_values_becomes_inline_operator_spec():
    """规范形状 operator_ref + param_values 必须编成运行时算子 {op, **参数}。"""
    op = {
        "operator_ref": {"op": "expr", "version": 1},
        "param_values": {"to": "out", "expr": "abs($.value)", "type": "float"},
    }
    compiled = _compile(_model(op))
    steps = {step.step_id: step for step in compiled.steps}
    assert steps["n_op"].operators == [
        {"op": "expr", "to": "out", "expr": "abs($.value)", "type": "float"}
    ]
    assert compiled.io_contract["exit"][0]["name"] == "out"


def test_operator_ref_does_not_leak_display_keys_into_operator_spec():
    """operator_ref 是钉版信息，不能作为参数项内联进冻结包。"""
    op = {
        "operator_ref": {"op": "filter", "version": 1},
        "param_values": {"expr": "$.value > -5"},
        "note": "只看正金额绝对值",
    }
    compiled = _compile(_model(op))
    operators = {step.step_id: step for step in compiled.steps}["n_op"].operators
    assert operators == [{"op": "filter", "expr": "$.value > -5"}]
    assert "operator_ref" not in operators[0]


def test_vtable_columns_key_compiles_like_fields():
    """画布写 spec.columns，契约写 spec.fields：两种声明都要能建模成功。"""
    op = {"operator_ref": {"op": "expr", "version": 1},
          "param_values": {"to": "out", "expr": "abs($.value)", "type": "float"}}
    by_columns = _compile(_model(op, vtable_key="columns"))
    by_fields = _compile(_model(op, vtable_key="fields"))
    assert [f.name for f in by_columns.steps[0].input_schema.fields] == ["id", "value"]
    assert [f.name for f in by_fields.steps[0].input_schema.fields] == ["id", "value"]


def test_vtable_without_any_declaration_still_rejected():
    """两键都没有时仍然 fail closed，不静默补空结构。"""
    model = _model({"operator_ref": {"op": "expr", "version": 1},
                    "param_values": {"to": "out", "expr": "abs($.value)", "type": "float"}})
    for node in model["nodes"]:
        if node["node_id"] == "n_v1":
            node["spec"] = {}
    with pytest.raises(CompileError) as excinfo:
        _compile(model)
    assert excinfo.value.kind == "bad_spec"
    assert "没有 fields/columns" in excinfo.value.message


def test_dcg_builtin_operator_skips_frozen_io_digest():
    """DCG 平台内置算子（`$` 前缀）不参与用户算子的 IO 摘要复算。

    历史版本行里 `type:"any"` 是平台声明，构建是读路径，不能因写路径的严格校验而整体失败；
    这里传 db=None 断言函数在读取版本行之前就跳过。
    """
    frozen = [{"op": "$abs", "version": "v1", "io_schema_sha256": "deadbeef"}]
    asyncio.run(_assert_operator_io_digest(None, frozen))
