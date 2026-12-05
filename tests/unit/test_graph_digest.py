"""整图摘要的口径测试（`dfc/services/model/graph_digest.py`）。

台账 §3.1 第 6 条要求的「整图恢复校验摘要」有三条硬口径，这里逐条钉住：
1. **顺序无关**：节点/边的排列、字段书写顺序不同，等价图必须同摘要；
2. **属性敏感**：任一节点语义属性（标题、sub、spec 里的参数/算子钉住版本/字段绑定）
   或边的编号/端点/标签变化，摘要必须变；
3. **只覆盖图语义**：layout 坐标、header 名称/说明、settings、package、资产身份不进摘要。
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from dfc.common import jsonx
from dfc.services.model import graph_digest as gd


def _node(node_id: str, **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "node_id": node_id,
        "node_type": "operator",
        "title": node_id,
        "sub": "",
        "spec": {"operator_ref": {"op": "clean", "version": 1}, "params": {"mode": "strict"}},
    }
    record.update(extra)
    return record


def _edge(edge_id: str, from_node: str, to_node: str, label: str = "") -> dict[str, Any]:
    return {"edge_id": edge_id, "from_node": from_node, "to_node": to_node, "label": label}


NODES = [_node("a"), _node("b"), _node("c")]
EDGES = [_edge("e1", "a", "b"), _edge("e2", "b", "c")]


# --------------------------------------------------------------------------- #
# 形状与稳定性
# --------------------------------------------------------------------------- #
def test_digest_is_sha256_hex() -> None:
    digest = gd.graph_digest_from(NODES, EDGES)
    assert len(digest) == 64
    assert digest == digest.lower()
    assert all(ch in "0123456789abcdef" for ch in digest)


def test_digest_matches_canonical_digest_of_normalized_graph() -> None:
    """摘要就是 JCS(规范图) 的 sha256 —— 与库内其它摘要同构（复用 jsonx）。"""
    assert gd.graph_digest_from(NODES, EDGES) == jsonx.canonical_digest(gd.normalized_graph(NODES, EDGES))


def test_normalized_graph_carries_version() -> None:
    graph = gd.normalized_graph(NODES, EDGES)
    assert graph["graph_digest_version"] == gd.GRAPH_DIGEST_VERSION == 1
    assert [record["node_id"] for record in graph["nodes"]] == ["a", "b", "c"]


# --------------------------------------------------------------------------- #
# 口径 1：顺序无关
# --------------------------------------------------------------------------- #
def test_node_and_edge_order_does_not_matter() -> None:
    forward = gd.graph_digest_from(NODES, EDGES)
    assert gd.graph_digest_from(list(reversed(NODES)), list(reversed(EDGES))) == forward
    assert gd.graph_digest_from([NODES[1], NODES[2], NODES[0]], [EDGES[1], EDGES[0]]) == forward


def test_key_writing_order_inside_records_does_not_matter() -> None:
    shuffled = [
        {key: record[key] for key in reversed(list(record))}
        for record in gd.normalized_graph(NODES, EDGES)["nodes"]
    ]
    assert gd.graph_digest_from(shuffled, EDGES) == gd.graph_digest_from(NODES, EDGES)


def test_spec_key_order_does_not_matter() -> None:
    left = _node("a", spec={"operator_ref": {"op": "clean", "version": 1}, "params": {"mode": "strict", "n": 2}})
    right = _node("a", spec={"params": {"n": 2, "mode": "strict"}, "operator_ref": {"version": 1, "op": "clean"}})
    assert gd.graph_digest_from([left], []) == gd.graph_digest_from([right], [])


# --------------------------------------------------------------------------- #
# 口径 2：任一属性变化即变
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda record: record.update(title="改了标题"), id="title"),
        pytest.param(lambda record: record.update(sub="改了副标题"), id="sub"),
        pytest.param(lambda record: record.update(node_type="output"), id="node_type"),
        pytest.param(lambda record: record.update(spec={"params": {"mode": "loose"}}), id="spec.params"),
        pytest.param(
            lambda record: record.update(spec={"operator_ref": {"op": "clean", "version": 2}}),
            id="spec.operator_ref.version",
        ),
        pytest.param(lambda record: record.update(spec={"fields": [{"name": "order_id"}]}), id="spec.fields"),
        pytest.param(lambda record: record.update(spec={}), id="spec.empty"),
    ],
)
def test_any_node_attribute_change_changes_digest(mutate: Any) -> None:
    before = gd.graph_digest_from(NODES, EDGES)
    tampered = [dict(record) for record in NODES]
    mutate(tampered[1])
    assert gd.graph_digest_from(tampered, EDGES) != before


def test_input_schema_binding_change_changes_digest() -> None:
    """输出/输入绑定（spec.out / spec.fields）也是图语义：改字段就变摘要。"""
    left = _node("a", spec={"out": [{"name": "amount", "type": "float"}]})
    right = _node("a", spec={"out": [{"name": "amount", "type": "int"}]})
    assert gd.graph_digest_from([left], []) != gd.graph_digest_from([right], [])


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda edge: edge.update(label="error"), id="label"),
        pytest.param(lambda edge: edge.update(to_node="a"), id="to_node"),
        pytest.param(lambda edge: edge.update(from_node="c"), id="from_node"),
        pytest.param(lambda edge: edge.update(edge_id="e9"), id="edge_id"),
    ],
)
def test_any_edge_attribute_change_changes_digest(mutate: Any) -> None:
    before = gd.graph_digest_from(NODES, EDGES)
    tampered = [dict(edge) for edge in EDGES]
    mutate(tampered[0])
    assert gd.graph_digest_from(NODES, tampered) != before


def test_added_or_removed_edge_changes_digest() -> None:
    before = gd.graph_digest_from(NODES, EDGES)
    assert gd.graph_digest_from(NODES, EDGES + [_edge("e3", "a", "c")]) != before
    assert gd.graph_digest_from(NODES, EDGES[:1]) != before


def test_added_or_removed_node_changes_digest() -> None:
    before = gd.graph_digest_from(NODES, EDGES)
    assert gd.graph_digest_from(NODES + [_node("d")], EDGES) != before
    assert gd.graph_digest_from(NODES[:2], EDGES) != before


# --------------------------------------------------------------------------- #
# 口径 3：只覆盖图语义
# --------------------------------------------------------------------------- #
def test_layout_header_settings_and_identity_do_not_affect_digest() -> None:
    base = {
        "schema_version": 1,
        "workspace_id": "ws_test",
        "asset_kind": "model",
        "asset_id": "mdl_x",
        "version": "v1",
        "source_draft_revision": 1,
        "header": {"name": "订单清洗", "desc": ""},
        "settings_snapshot": {"require_grayscale": True},
        "layout": {"nodes": [{"node_id": "a", "x": 0, "y": 0, "w": 120, "h": 60}]},
        "nodes": NODES,
        "edges": EDGES,
        "dependencies": [],
        "fingerprints": {},
        "package": {},
    }
    moved = json.loads(json.dumps(base))
    moved["layout"]["nodes"][0].update({"x": 999, "y": -50, "w": 10, "h": 10})
    moved["header"]["name"] = "改了名字"
    moved["header"]["desc"] = "改了说明"
    moved["version"] = "v2"
    moved["source_draft_revision"] = 7
    moved["settings_snapshot"]["require_grayscale"] = False
    assert gd.graph_digest(moved) == gd.graph_digest(base)


# --------------------------------------------------------------------------- #
# 输入形状：快照 entry 与库行（spec_json）都能算
# --------------------------------------------------------------------------- #
def test_node_record_accepts_row_spec_json_string() -> None:
    row = {
        "node_id": "a",
        "node_type": "operator",
        "title": "a",
        "sub": "",
        "spec_json": json.dumps({"params": {"mode": "strict"}}, ensure_ascii=False),
    }
    entry = {
        "node_id": "a",
        "node_type": "operator",
        "title": "a",
        "sub": "",
        "spec": {"params": {"mode": "strict"}},
    }
    assert gd.graph_digest_from([row], []) == gd.graph_digest_from([entry], [])


def test_node_record_accepts_payload_shaped_ids() -> None:
    """画布/接口形状（`id`/`type`/`from`/`to`）也能算，方便同层比对。"""
    payload = [{"id": "a", "type": "operator", "title": "a", "sub": "", "spec": {}}]
    assert gd.graph_digest_from(payload, []) == gd.graph_digest_from([_node("a", spec={})], [])


def test_missing_ids_are_rejected() -> None:
    with pytest.raises(gd.GraphDigestError):
        gd.graph_digest_from([{"title": "没有 id"}], [])
    with pytest.raises(gd.GraphDigestError):
        gd.graph_digest_from([], [{"edge_id": "e1", "from_node": "a"}])


def test_duplicate_node_id_is_rejected() -> None:
    with pytest.raises(gd.GraphDigestError):
        gd.graph_digest_from([_node("a"), _node("a")], [])


def test_broken_spec_json_is_rejected() -> None:
    with pytest.raises(gd.GraphDigestError):
        gd.node_record({"node_id": "a", "spec_json": "{不是 JSON"})


# --------------------------------------------------------------------------- #
# 冻结值读取
# --------------------------------------------------------------------------- #
def test_frozen_digest_none_for_legacy_snapshot() -> None:
    assert gd.frozen_digest({"nodes": NODES, "edges": EDGES}) is None
    assert gd.frozen_digest({"graph_digest": ""}) is None
    assert gd.frozen_digest({"graph_digest": "abc"}) == "abc"
    assert gd.frozen_digest(None) is None


def test_detail_of_counts_nodes_and_edges() -> None:
    detail = gd.detail_of({"nodes": NODES, "edges": EDGES})
    assert detail == {"graph_digest_version": 1, "node_count": 3, "edge_count": 2}
