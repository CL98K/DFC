"""模型保存门禁（接口契约 :912）的纯函数用例。

不连库、不起服务：只覆盖 `dfc/services/model/model.py` 里的必需节点完整性与旧键
拒绝。POST / PUT 合并 / restore 三条端到端路径在
`tests/integration/test_model_canvas.py::test_required_nodes_gate_on_all_save_paths`。
"""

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


def _graph():
    """一张满足门禁的最小图：start → input → operator → output → end。"""
    return [
        _node("s1", "start", {"fields": []}),
        _node("i1", "input", {"fields": []}),
        _node("op1", "operator", {"operator_ref": {"op": "clean", "version": 1}}),
        _node("o1", "output", {"fields": []}),
        _node("e1", "end"),
    ]


def _joined(problems):
    return " | ".join(problems)


# --------------------------------------------------------------------------- #
# 1. 必需节点完整性：恰一个 start/input/end、至少一个 output
# --------------------------------------------------------------------------- #
def test_complete_graph_passes_required_nodes():
    problems, data = m._required_node_problems(_graph())
    assert problems == [], _joined(problems)
    assert data == {"param": "nodes", "nodes": [], "edges": []}


def test_empty_canvas_lists_every_required_node():
    problems, data = m._required_node_problems([])
    assert data["param"] == "nodes"
    assert data["missing"] == ["start", "input", "end", "output"]
    assert len(problems) == 4, _joined(problems)
    assert "缺少开始节点" in problems[0]
    assert "至少需要一个输出节点" in problems[3]
    # 定位数组：缺失的类型只给类型名，id 为 null
    assert data["nodes"] == [
        {"id": None, "type": kind, "problem": "missing"}
        for kind in ("start", "input", "end", "output")
    ]
    assert data["edges"] == []


@pytest.mark.parametrize(
    ("missing_type", "needle"),
    [
        ("start", "缺少开始节点"),
        ("input", "缺少输入节点"),
        ("end", "缺少结束节点"),
        ("output", "至少需要一个输出节点"),
    ],
)
def test_missing_required_node_located_in_data(missing_type, needle):
    nodes = [node for node in _graph() if node["type"] != missing_type]
    problems, data = m._required_node_problems(nodes)
    assert len(problems) == 1, _joined(problems)
    assert needle in problems[0]
    assert data["missing"] == [missing_type]
    assert data["nodes"] == [
        {"id": None, "type": missing_type, "problem": "missing"}
    ]
    assert data["edges"] == []
    assert "duplicate" not in data


def test_duplicate_start_points_at_each_node_id():
    nodes = _graph() + [_node("s2", "start", {"fields": []})]
    problems, data = m._required_node_problems(nodes)
    assert len(problems) == 1, _joined(problems)
    assert "画布里有 2 个开始节点" in problems[0]
    assert "只允许 1 个" in problems[0]
    assert data["duplicate"] == {"start": ["s1", "s2"]}
    assert data["nodes"] == [
        {"id": "s1", "type": "start", "problem": "duplicate"},
        {"id": "s2", "type": "start", "problem": "duplicate"},
    ]
    assert "missing" not in data


def test_duplicate_and_missing_reported_together():
    nodes = _graph() + [_node("i2", "input", {"fields": []})]
    problems, data = m._required_node_problems(
        [node for node in nodes if node["type"] != "end"]
    )
    assert data["missing"] == ["end"]
    assert data["duplicate"] == {"input": ["i1", "i2"]}
    assert {item["type"] for item in data["nodes"]} == {"end", "input"}
    assert len(problems) == 2, _joined(problems)


def test_raise_required_nodes_raises_bad_param_with_data():
    nodes = [node for node in _graph() if node["type"] != "start"]
    with pytest.raises(ApiError) as exc:
        m._raise_required_nodes(nodes)
    assert exc.value.err == "common.bad_param"
    assert exc.value.http_status == 400
    assert "缺少开始节点" in exc.value.message
    assert exc.value.data["param"] == "nodes"
    assert exc.value.data["missing"] == ["start"]


def test_raise_required_nodes_is_noop_on_complete_graph():
    assert m._raise_required_nodes(_graph()) is None


def test_structure_problems_no_longer_refuses_duplicate_start():
    """数量问题改由 `_raise_required_nodes` 以 common.bad_param 拒绝（契约 :912）。"""
    nodes = _graph() + [_node("s2", "start", {"fields": []})]
    assert m._structure_problems(nodes, []) == []


# --------------------------------------------------------------------------- #
# 2. 旧 test_data：按无效 spec 键拒绝，不迁移、不自动清除（§9.31 表 6）
# --------------------------------------------------------------------------- #
def test_test_data_is_not_a_spec_key():
    assert "test_data" not in m.SPEC_KEYS
    assert "samples" in m.SPEC_KEYS_BY_TYPE["input"]


@pytest.mark.parametrize("node_type", ["start", "input", "output", "vtable"])
def test_legacy_test_data_rejected_on_every_type(node_type):
    problems = m._spec_key_problems(
        "节点「读订单」",
        node_type,
        {"test_data": {"rows": [], "columns": [], "saved_at": "2026-12-01T00:00:00Z"}},
    )
    assert len(problems) == 1, _joined(problems)
    assert "test_data" in problems[0]
    assert "samples" in problems[0]


def test_test_data_alongside_samples_is_still_rejected():
    problems = m._spec_key_problems(
        "节点「读订单」",
        "input",
        {"samples": [{"order_id": "o-1"}], "test_data": {"rows": []}},
    )
    assert len(problems) == 1, _joined(problems)
    assert "test_data" in problems[0]
