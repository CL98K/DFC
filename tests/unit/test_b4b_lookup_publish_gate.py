"""发布/受理期的 lookup 能力门禁（设计 §3.2「lookup 支持范围不降级」，差异文档 §5.3 #9）。

设计原文（`docs/design/数织云DFC架构设计.md:318`）：`lookup` 算子与表达式中的 `$lookup`
均须在**发布/受理能力门禁**核实：冻结绑定、完整表材料、所需真实索引以及运行上下文的
resolver 已接线；不能只检查算子名称而漏掉嵌套表达式；无能力则在发布/执行受理前明确
拒绝对应能力，也不将缺 resolver 当空表/无匹配。

本文件只测门禁函数本身（纯函数、不连库）：它必须
1. 认出算子节点的 `lookup`，也认出任意节点表达式里的 `$lookup(`；
2. 要求 `base` 指向画布上**已冻结资源版本**的资源节点；
3. 运行期还没有解析器/真实索引时明确拒绝，而不是放行到运行期才报错。
"""

from __future__ import annotations

from dfc.services.model import model as model_service


def _resource(node_id: str, *, alias: str = "", version: str = "rv_1") -> dict:
    return {
        "id": node_id,
        "type": "resource",
        "title": f"资源 {node_id}",
        "spec": {
            "resource_id": "res_1",
            "resource_version_id": version,
            "sha256": "a" * 64,
            "alias": alias,
        },
    }


def _op_node(node_id: str, op: str, values: dict, *, title: str = "") -> dict:
    return {
        "id": node_id,
        "type": "operator",
        "title": title or node_id,
        "spec": {
            "operator_ref": {"op": op, "version": 1},
            "param_values": values,
            "param_bindings": {},
        },
    }


def test_missing_resolver_rejects_lookup_node() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node(
            "t1",
            "lookup",
            {"base": "dim", "table": "customer", "key": "id", "to": "name"},
        ),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=False)
    assert problems, "未接线解析器时必须拒绝"
    assert "lookup" in problems[0]
    assert "解析器" in problems[0] or "索引" in problems[0]


def test_nested_lookup_in_expression_is_detected() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node(
            "t1",
            "expr",
            {
                "to": "cname",
                "type": "string(32)",
                "expr": "$lookup($.id, $.customer, $.id)",
            },
        ),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=False)
    assert problems, "只查算子名而漏掉嵌套 $lookup 属实现缺陷"
    assert "$lookup" in problems[0]


def test_unfrozen_base_is_rejected_even_when_wired() -> None:
    nodes = [
        _resource("r1", alias="dim", version=""),
        _op_node(
            "t1",
            "lookup",
            {"base": "dim", "table": "customer", "key": "id", "to": "name"},
        ),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=True)
    assert problems
    assert "冻结" in problems[0] or "版本" in problems[0]


def test_base_pointing_off_canvas_is_rejected() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node(
            "t1",
            "lookup",
            {"base": "erp", "table": "customer", "key": "id", "to": "name"},
        ),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=True)
    assert problems
    assert "erp" in problems[0]


def test_incomplete_lookup_spec_is_rejected() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node("t1", "lookup", {"base": "dim", "to": "name"}),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=True)
    assert problems
    assert "table" in problems[0] and "key" in problems[0]


def test_wired_and_frozen_passes() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node(
            "t1",
            "lookup",
            {"base": "dim", "table": "customer", "key": "id", "to": "name"},
        ),
    ]
    assert model_service.lookup_gate_problems(nodes, resolver_wired=True) == []


def test_models_without_lookup_are_untouched() -> None:
    nodes = [
        _resource("r1", alias="dim"),
        _op_node("t1", "direct", {"from": "id", "to": "id"}),
        _op_node("t2", "filter", {"expr": "$.id > 1"}),
    ]
    assert model_service.lookup_gate_problems(nodes, resolver_wired=False) == []


def test_save_gate_mentions_lookup_when_resolver_missing() -> None:
    """门禁按常量放行；显式传 resolver_wired=False 时仍必须拒绝（保存 400 / 发布预检共用）。"""

    assert model_service.LOOKUP_RESOLVER_WIRED is False, (
        "差异文档 §8 D2 要求「全链证据完整前保持 False」：接线代码已在位"
        "（collect/package/manifest/resources/pins），但生产写入与故障恢复证据未齐；"
        "取证完成后由设计裁定翻转，届时本断言与常量一起改"
    )
    nodes = [
        _resource("r1", alias="dim"),
        _op_node("t1", "lookup", {"base": "dim", "table": "customer", "key": "id"}),
    ]
    problems = model_service.lookup_gate_problems(nodes, resolver_wired=False)
    assert problems and "解析器" in problems[0]
