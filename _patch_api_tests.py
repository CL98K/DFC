# -*- coding: utf-8 -*-
"""一次性补丁：把 tests/integration/test_model_api.py 的夹具/断言对齐新的保存门禁。"""
from __future__ import annotations

import io
import sys

PATH = "tests/integration/test_model_api.py"
text = io.open(PATH, encoding="utf-8").read()


def sub(old: str, new: str, count: int = 1) -> None:
    global text
    found = text.count(old)
    assert found == count, f"期望 {count} 处，实际 {found} 处：{old[:80]!r}"
    text = text.replace(old, new)


# A. 试算用的历史链路：边只走 start→mid→sink，别把 input 夹在中间
sub(
    '''def _edges_ok(prefix: str = "n") -> list[dict[str, Any]]:''',
    '''def _legacy_edges_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """试算只沿入边回溯 start：历史图里没有 input 这一跳，别把完整图夹具塞给试算。"""
    return [
        {"id": f"{prefix}_e1", "from": f"{prefix}_start", "to": f"{prefix}_mid"},
        {"id": f"{prefix}_e2", "from": f"{prefix}_mid", "to": f"{prefix}_sink"},
    ]


def _edges_ok(prefix: str = "n") -> list[dict[str, Any]]:''',
)

# B. 详情：完整图 5 节点 4 边；第一条边 start→in
sub(
    '''    assert isinstance(model["nodes"], list) and len(model["nodes"]) == 3
    assert isinstance(model["edges"], list) and len(model["edges"]) == 2''',
    '''    assert isinstance(model["nodes"], list) and len(model["nodes"]) == 5
    assert isinstance(model["edges"], list) and len(model["edges"]) == 4''',
)
sub(
    '''    assert edge["from"] == "n_start" and edge["to"] == "n_mid"''',
    '''    assert edge["from"] == "n_start" and edge["to"] == "n_in"''',
)
sub(
    '''    assert [row["edge_type"] for row in edge_rows] == ["stream", "stream"], edge_rows''',
    '''    assert [row["edge_type"] for row in edge_rows] == ["stream"] * 4, edge_rows''',
)

# C. 保存：完整图 5 节点 4 边
sub(
    '''    ok_nodes = [
        {
            "id": "n_start",
            "type": "start",
            "title": "输入订单",
            "sub": "kafka: orders",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [{"name": "order_id", "business_name": "订单号", "type": "string"}]},
        },
        {
            "id": "n_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 300,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [{"name": "order_id", "business_name": "订单号", "type": "string"}]},
        },
    ]''',
    '''    ok_nodes = _nodes_ok()''',
)
sub(
    '''            "edges": [{"id": "e1", "from": "n_start", "to": "n_sink", "label": "直连"}],''',
    '''            "edges": _edges_ok(),''',
)
sub(
    '''    assert len(saved.data["nodes"]) == 2 and len(saved.data["edges"]) == 1''',
    '''    assert len(saved.data["nodes"]) == 5 and len(saved.data["edges"]) == 4''',
)

# D. 清空图必须 400（不自动补必需节点），且不改 revision/不落库
sub(
    '''    cleared = await api.put(
        "/models/mdl_lock", token=admin, body={"expected_draft_revision": 2, "nodes": [], "edges": []}
    )
    assert cleared.status == 200, cleared.raw
    assert cleared.data["nodes"] == [] and cleared.data["edges"] == []
    assert cleared.data["draft_revision"] == 3
    rows = await _fetch_all(
        dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", ("mdl_lock",)
    )
    assert rows == [], "全量替换后库里不应残留旧节点"''',
    '''    # 契约 :912：PUT 合并后必须恰一 start/input/end + 至少一 output，
    # 缺必需节点按 common.bad_param 定位拒绝，**不自动补齐**，也不落库。
    cleared = await api.put(
        "/models/mdl_lock", token=admin, body={"expected_draft_revision": 2, "nodes": [], "edges": []}
    )
    assert cleared.status == 400, cleared.raw
    assert cleared.err == "common.bad_param", cleared.err
    assert set(cleared.data["missing"]) == {"start", "input", "end", "output"}, cleared.data
    assert cleared.data["param"] == "nodes"
    assert await _revision(dsn, "mdl_lock") == 2, "校验失败不得改 revision"
    rows = await _fetch_all(
        dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", ("mdl_lock",)
    )
    assert len(rows) == 5, "拒绝后原有节点必须原样留着"
    names = await _fetch_all(dsn, "SELECT name FROM dfc_model WHERE id = %s", ("mdl_lock",))
    assert names[0]["name"] == "订单清洗 v2", "校验失败不得落名字/说明"''',
)

# E. 重复节点 id：用同一份节点声明两次，别依赖下标
sub(
    '''            "nodes": [ok_nodes[0], dict(ok_nodes[1], id="n_start")],
            "edges": [],''',
    '''            "nodes": [ok_nodes[0], dict(ok_nodes[0], title="重复的入口")],
            "edges": [],''',
)

# F. 试算种子：边用历史链路
sub(
    '''    await _seed(dsn, "mdl_prev", owner="admin", nodes=_legacy_nodes_ok(), edges=_edges_ok())''',
    '''    await _seed(dsn, "mdl_prev", owner="admin", nodes=_legacy_nodes_ok(), edges=_legacy_edges_ok())''',
)
sub(
    '''        nodes=_legacy_nodes_ok(),
        edges=_edges_ok(),''',
    '''        nodes=_legacy_nodes_ok(),
        edges=_legacy_edges_ok(),''',
)

# G. 坐标可选：完整图（都缺坐标）
sub(
    '''    nodes = [
        {"id": "n_start", "type": "start", "title": "输入", "sub": "", "spec": {}},
        {"id": "n_sink", "type": "output", "title": "写出", "sub": "", "spec": {}},
    ]
    edges = [{"id": "e1", "from": "n_start", "to": "n_sink"}]''',
    '''    # 契约 :912 之后一条能存的链路至少 start→input→operator→output→end：
    # 坐标仍然全部缺省，验的是「缺 x/y/w/h 补稳定默认值」。
    nodes = [
        {"id": "n_start", "type": "start", "title": "输入", "sub": "", "spec": {}},
        {"id": "n_in", "type": "input", "title": "接入", "sub": "", "spec": {}},
        {
            "id": "n_mid",
            "type": "operator",
            "title": "清洗",
            "sub": "",
            "spec": {"operator_ref": {"op": "clean", "version": 1}},
        },
        {"id": "n_sink", "type": "output", "title": "写出", "sub": "", "spec": {}},
        {"id": "n_end", "type": "end", "title": "结束", "sub": "", "spec": {}},
    ]
    edges = [
        {"id": "e1", "from": "n_start", "to": "n_in"},
        {"id": "e2", "from": "n_in", "to": "n_mid"},
        {"id": "e3", "from": "n_mid", "to": "n_sink"},
        {"id": "e4", "from": "n_sink", "to": "n_end"},
    ]''',
)
sub(
    '''    assert by_id["n_sink"]["x"] == 290.0, "第二个节点要排到下一列，不能和第一个叠在一起"
    assert by_id["n_sink"]["y"] == 80.0''',
    '''    assert by_id["n_in"]["x"] == 290.0, "第二个节点要排到下一列，不能和第一个叠在一起"
    assert by_id["n_in"]["y"] == 80.0''',
)
sub(
    '''            "nodes": [
                {"id": "n_start", "type": "start", "title": "输入", "sub": "", "x": 12, "y": 34, "w": 200, "h": 100, "spec": {}},
                {"id": "n_sink", "type": "output", "title": "写出", "sub": "", "spec": {}},
            ],''',
    '''            "nodes": [
                dict(nodes[0], x=12, y=34, w=200, h=100),
                *nodes[1:],
            ],''',
)
sub(
    '''    # 没给的那个照旧补默认（按它在列表里的位置）
    assert placed_by_id["n_sink"]["x"] == 290.0''',
    '''    # 没给的那个照旧补默认（按它在列表里的位置）
    assert placed_by_id["n_in"]["x"] == 290.0''',
)

# H. 带图新建：5 节点 4 边；算子节点按 type 定位
sub(
    '''    assert {node["id"] for node in detail.data["nodes"]} == {"g_start", "g_mid", "g_sink"}
    assert {edge["id"] for edge in detail.data["edges"]} == {"g_e1", "g_e2"}''',
    '''    assert {node["id"] for node in detail.data["nodes"]} == {
        "g_start",
        "g_in",
        "g_mid",
        "g_sink",
        "g_end",
    }
    assert {edge["id"] for edge in detail.data["edges"]} == {
        "g_e1",
        "g_e2",
        "g_e3",
        "g_e4",
    }''',
)
sub(
    '''    assert summary == {"name": "带图新建", "node_count": 3, "edge_count": 2}, summary''',
    '''    assert summary == {"name": "带图新建", "node_count": 5, "edge_count": 4}, summary''',
)
sub(
    '''    bad_type_nodes = list(_nodes_ok("t"))
    bad_type_nodes[1] = dict(bad_type_nodes[1], type="aggregate")''',
    '''    bad_type_nodes = list(_nodes_ok("t"))
    # 按 type 定位算子节点：画布一加节点，下标就靠不住
    _op_index = next(
        index for index, node in enumerate(bad_type_nodes) if node["type"] == "operator"
    )
    bad_type_nodes[_op_index] = dict(bad_type_nodes[_op_index], type="aggregate")''',
)

# I. 重复 start/input/end：数量问题现在是 common.bad_param 且 data 定位
sub(
    '''    # ② start / input / end 各至多 1 个
    for kind in ("start", "input", "end"):
        nodes = [_plain_node("s1", kind), _plain_node("s2", kind), _plain_node("o1", "output")]
        resp = await put(nodes, [])
        assert resp.status == 400, f"{kind} 出现两个必须 400：{resp.raw}"
        assert resp.err == "model.invalid_graph", resp.err
        assert "只允许 1 个" in (resp.message or ""), resp.message''',
    '''    # ② start / input / end 各至多 1 个：契约 :912 要求按 common.bad_param 定位拒绝
    for kind in ("start", "input", "end"):
        nodes = [_plain_node("s1", kind), _plain_node("s2", kind), _plain_node("o1", "output")]
        resp = await put(nodes, [])
        assert resp.status == 400, f"{kind} 出现两个必须 400：{resp.raw}"
        assert resp.err == "common.bad_param", resp.err
        assert "只允许 1 个" in (resp.message or ""), resp.message
        assert resp.data["param"] == "nodes", resp.data
        assert resp.data["duplicate"][kind] == ["s1", "s2"], resp.data''',
)
sub(
    '''    """十类结构非法一律 400 `model.invalid_graph`，只有形状合法的那张图能存。"""''',
    '''    """结构非法（类型/连线）400 `model.invalid_graph`；数量非法（缺/重 start 等）400
    `common.bad_param` 并定位 nodes——契约 :912。"""''',
)

io.open(PATH, "w", encoding="utf-8", newline="").write(text)
print("patched", PATH)
