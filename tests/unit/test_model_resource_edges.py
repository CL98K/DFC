"""连接矩阵：`resource` 的出边只允许 `vtable` / `operator`，且必须是 table 边。

契约 :912「节点删除、资源连线与保存门禁」：资源节点只能从 start 引出，出边可以连
虚拟表或算子，两者都是「只读整表」的 table 依赖——不占 DATA 块号、不算第二条 stream。
不连库、不起服务：直接覆盖 `dfc/services/model/model.py` 的 `_structure_problems`、
`_normalize_edge_kinds` 与保存门禁 `_raise_graph_semantics` 的 400 `model.invalid_graph`
出口。前端同一张矩阵在 `web/src/canvas/canvasKit.js`（`RESOURCE_OUT_TARGET_TYPES`）。
"""

import asyncio

import pytest

from dfc.common.errors import ApiError
from dfc.services.model import model as m


def _node(node_id, node_type, spec=None):
    return {
        "id": node_id,
        "type": node_type,
        "title": node_id,
        "spec": spec if spec is not None else {},
    }


def _nodes():
    """start / input / resource / vtable / operator / output / end 各一个。"""
    return [
        _node("s1", "start"),
        _node("i1", "input"),
        _node("r1", "resource"),
        _node("v1", "vtable"),
        _node("op1", "operator"),
        _node("o1", "output"),
        _node("e1", "end"),
    ]


def _edges(resource_target="v1", resource_kind="table"):
    """主干 input→vtable→operator→vtable→output→end；资源单独 start→resource→目标。

    资源边默认 `kind="table"`：这正是服务端规范化后落库的形状。
    """
    return [
        {"id": "e1", "from": "s1", "to": "i1"},
        {"id": "e2", "from": "s1", "to": "r1"},
        {"id": "e3", "from": "r1", "to": resource_target, "kind": resource_kind},
        {"id": "e4", "from": "i1", "to": "v1"},
        {"id": "e5", "from": "v1", "to": "op1"},
        {"id": "e6", "from": "op1", "to": "v1"},
        {"id": "e7", "from": "v1", "to": "o1"},
        {"id": "e8", "from": "o1", "to": "e1"},
    ]


def test_matrix_constant_is_vtable_or_operator():
    """允许表是单一口径：前端 canvasKit.RESOURCE_OUT_TARGET_TYPES 与它逐项一致。"""
    assert m.RESOURCE_OUT_TARGET_TYPES == ("vtable", "operator")


def test_resource_to_vtable_passes():
    assert m._structure_problems(_nodes(), _edges()) == []


def test_resource_to_operator_passes():
    """resource→operator 是 table 依赖；算子只有一条 stream 入边（e5），不算两流。"""
    assert m._structure_problems(_nodes(), _edges(resource_target="op1")) == []


@pytest.mark.parametrize("target", ["resource", "input", "output", "end", "ghost"])
def test_resource_out_edge_to_other_types_is_rejected(target):
    problems = m._structure_problems(_nodes(), _edges(resource_target=target))
    assert len(problems) == 1, problems
    assert problems[0] == f"资源节点「r1」只能连到虚拟表或算子，不能连「{target}」"


@pytest.mark.parametrize("target", ["v1", "op1"])
def test_resource_edge_must_be_table(target):
    """资源边若按 stream 入库就成了第二条流，必须在保存期拒绝。"""
    problems = m._structure_problems(
        _nodes(), _edges(resource_target=target, resource_kind="stream")
    )
    assert len(problems) == 1, problems
    assert problems[0] == (
        f"资源节点「r1」到「{target}」的连线必须是 table 依赖，不能计作「stream」流"
    )


def test_operator_accepts_one_stream_plus_table_edges():
    """算子入边 = 1 条 stream + 0..N 条 table；table 不计入流。"""
    edges = _edges(resource_target="op1")
    assert m._structure_problems(_nodes(), edges) == []
    # 再加一条 table 依赖（同一起点/终点会触发重复线规则，所以换成另一个资源）
    nodes = _nodes() + [_node("r2", "resource")]
    edges = edges + [
        {"id": "e9", "from": "s1", "to": "r2"},
        {"id": "e10", "from": "r2", "to": "op1", "kind": "table"},
    ]
    assert m._structure_problems(nodes, edges) == []


def test_operator_with_two_stream_edges_is_rejected():
    """两条 stream 入边仍要保存期拦下；table 边不能拿来凑成多流。"""
    edges = _edges(resource_target="op1") + [{"id": "bad", "from": "i1", "to": "op1"}]
    problems = m._structure_problems(_nodes(), edges)
    assert problems == [
        "算子节点「op1」有 2 条 stream 入边，只能有一条；"
        "资源连到算子的 table 依赖不计入流"
    ]


def test_resource_in_edge_must_come_from_start():
    nodes = _nodes()
    edges = _edges() + [{"id": "bad", "from": "op1", "to": "r1"}]
    problems = m._structure_problems(nodes, edges)
    assert problems == ["资源节点「r1」的入边来自「op1」，只能由开始节点引出"]


def test_start_out_degree_counts_resource_branch():
    edges = [e for e in _edges() if e["id"] != "e2"]  # 少掉 start→resource
    problems = m._structure_problems(_nodes(), edges)
    assert problems == [
        "入口节点「s1」出边应为 2 条，现有 1 条；资源节点各连一条到虚拟表或算子"
    ]


def test_normalize_edge_kinds_forces_table_only_for_resource():
    """服务端按 from 节点类型规范化：resource→* 一律 table，其他保持请求值。"""
    edges = [
        {"id": "a", "from": "r1", "to": "op1", "edge_type": "stream"},
        {"id": "b", "from": "r1", "to": "v1", "edge_type": "table"},
        {"id": "c", "from": "v1", "to": "op1", "edge_type": "union"},
        {"id": "d", "from": "i1", "to": "v1", "edge_type": "stream"},
    ]
    normalized = m._normalize_edge_kinds(
        edges, {"r1": "resource", "v1": "vtable", "op1": "operator", "i1": "input"}
    )
    assert [edge["edge_type"] for edge in normalized] == [
        "table",
        "table",
        "union",
        "stream",
    ]
    # 不改原列表，避免调用方拿到的请求对象被就地改写
    assert edges[0]["edge_type"] == "stream"


@pytest.mark.parametrize(
    ("resource_target", "needle"),
    [
        ("input", "资源节点「r1」只能连到虚拟表或算子，不能连「input」"),
        (
            "v1",
            "资源节点「r1」到「v1」的连线必须是 table 依赖，不能计作「stream」流",
        ),
    ],
)
def test_save_gate_returns_invalid_graph_400(resource_target, needle):
    edges = _edges(resource_target=resource_target)
    if resource_target == "v1":
        edges = _edges(resource_target="v1", resource_kind="stream")
    with pytest.raises(ApiError) as exc:
        asyncio.run(m._raise_graph_semantics(object(), _nodes(), edges))
    assert exc.value.err == "model.invalid_graph"
    assert exc.value.http_status == 400
    assert needle in exc.value.message
