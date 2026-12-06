"""模型画布 spec 闭集合同（接口契约 :913/:916/:918/:919）的纯函数用例。

不连库、不起服务：只覆盖 `dfc/services/model/model.py` 里的校验器。端到端（401/400
定位、落库、发布门禁）在 `tests/integration/test_model_canvas_spec_contract.py`。
"""

import json

import pytest

from dfc.services.model import model as m


def _field(name="order_id", kind="string", business="订单号", **extra):
    decl = {"name": name, "business_name": business, "type": kind}
    decl.update(extra)
    return decl


def _node(node_id, node_type, spec=None, title=""):
    return {
        "id": node_id,
        "type": node_type,
        "title": title,
        "spec": spec if spec is not None else {},
    }


def _joined(problems):
    return " | ".join(problems)


# --------------------------------------------------------------------------- #
# 1. spec 键闭集
# --------------------------------------------------------------------------- #
def test_unknown_spec_key_rejected_with_node_and_key():
    problems = m._spec_key_problems(
        "节点「整理」", "vtable", {"fields": [], "mystery": 1}
    )
    assert len(problems) == 1, _joined(problems)
    assert "mystery" in problems[0]
    assert "闭集" in problems[0]
    assert "虚拟表节点" in problems[0]


def test_removed_key_transforms_rejected_with_hint():
    problems = m._spec_key_problems(
        "节点「读日志」", "input", {"transforms": [{"kind": "json_parse"}]}
    )
    assert len(problems) == 1, _joined(problems)
    assert "transforms" in problems[0]
    assert "不再支持" in problems[0]


def test_removed_key_test_data_points_to_samples():
    problems = m._spec_key_problems(
        "节点「读订单」", "input", {"test_data": {"rows": []}}
    )
    assert "test_data" in problems[0]
    assert "samples" in problems[0]


def test_removed_key_sql_filter_points_to_query_resource():
    problems = m._spec_key_problems(
        "节点「订单表」", "vtable", {"fields": [], "sql_filter": "amount > 0"}
    )
    assert "sql_filter" in problems[0]
    assert "资源" in problems[0]


def test_operator_key_rejected_on_resource_node():
    """闭集按节点类型分区：算子专属键摆到资源节点上也要拒。"""
    problems = m._spec_key_problems(
        "节点「订单」", "resource", {"resource_id": "r1", "param_bindings": {}}
    )
    assert "param_bindings" in problems[0]


def test_note_is_allowed_except_on_resource():
    """契约 :916：资源节点 spec 统一四键，不夹带备注；其余六类节点可写备注。"""
    for node_type in m.NODE_TYPES:
        if node_type == "resource":
            continue
        assert (
            m._spec_key_problems("节点「x」", node_type, {"note": "备注"}) == []
        ), node_type


def test_resource_spec_has_exactly_four_keys():
    problems = m._spec_key_problems("节点「x」", "resource", {"note": "备注"})
    assert problems and "四键" not in problems[0]
    assert "resource_id" in problems[0]


def test_keys_checked_elsewhere_are_not_reported_twice():
    """资源旧键 / 算子平铺 op 由专用校验器报错，闭集不重复拦（保住原错误码）。"""
    assert (
        m._spec_key_problems(
            "节点「x」", "resource", {"datasource_id": "ds_1", "resource_kind": "table"}
        )
        == []
    )
    assert m._spec_key_problems("节点「x」", "operator", {"op": "clean"}) == []
    assert m._spec_key_problems("节点「x」", "input", {"sql": "select 1"}) == []


def test_closed_set_reached_through_node_field_problems():
    problems = m._node_field_problems(
        "n1", "整理", "vtable", {"fields": [_field()], "mystery": 1}
    )
    assert any("mystery" in p for p in problems), _joined(problems)


# --------------------------------------------------------------------------- #
# 2. 测试样例形状
# --------------------------------------------------------------------------- #
def test_samples_must_be_list_of_objects():
    problems = m._samples_problems("节点「x」", {"samples": "not-a-list"})
    assert problems, "字符串样例必须拒"
    problems = m._samples_problems("节点「x」", {"samples": [["a"]]})
    assert problems, "数组套数组的样例必须拒"


def test_samples_rows_must_use_declared_fields():
    problems = m._samples_problems(
        "节点「x」", {"fields": [_field("order_id")], "samples": [{"unknown": 1}]}
    )
    assert problems, "样例里出现未声明字段必须拒"
    assert "unknown" in problems[0]
    assert (
        m._samples_problems(
            "节点「x」", {"fields": [_field("order_id")], "samples": [{"order_id": "o-1"}]}
        )
        == []
    )


# --------------------------------------------------------------------------- #
# 3. 结构：开始节点必须存在
# --------------------------------------------------------------------------- #
def test_structure_leaves_start_completeness_to_publish_gate():
    """「至少一个开始节点」属发布门禁（`_structure_problems` docstring；架构 §5.2）。

    保存期不做这条判定：草稿允许还没画完，`tests/integration/test_model_api.py` 的
    结构不变量用例也依赖「节点少也能存」这一口径。
    """
    nodes = [
        _node("v1", "vtable", {"fields": [_field()]}),
        _node("o1", "output", {"fields": [_field()]}),
    ]
    assert m._structure_problems(nodes, [{"id": "e1", "from": "v1", "to": "o1"}]) == []


def test_empty_canvas_still_allowed_by_structure():
    """草稿允许还没有节点：只有「有节点却没有起点」才拒。"""
    assert m._structure_problems([], []) == []


# --------------------------------------------------------------------------- #
# 4. 资源四键：摘要必填
# --------------------------------------------------------------------------- #
def _labels(node_id):
    return f"节点「{node_id}」"


def test_resource_without_sha256_rejected():
    problems = m._resource_spec_problems(
        [
            {
                "id": "r1",
                "type": "resource",
                "spec": {
                    "resource_id": "res_1",
                    "resource_version_id": "rv_1",
                    "alias": "订单",
                },
            }
        ],
        _labels,
    )
    assert any("sha256" in p for p in problems), _joined(problems)


def test_resource_with_full_four_keys_passes_spec_shape():
    problems = m._resource_spec_problems(
        [
            {
                "id": "r1",
                "type": "resource",
                "spec": {
                    "resource_id": "res_1",
                    "resource_version_id": "rv_1",
                    "sha256": "a" * 64,
                    "alias": "订单",
                },
            }
        ],
        _labels,
    )
    assert problems == [], _joined(problems)


# --------------------------------------------------------------------------- #
# 5. 输出字段只能是末表子集（合并整图）
# --------------------------------------------------------------------------- #
class _NoRowsDb:
    """没有任何算子/资源版本行的假库：语义校验只走结构分支。"""

    async def fetch_one(self, sql, params=()):
        return None

    async def fetch_all(self, sql, params=()):
        return []


async def _semantics(nodes, edges):
    return await m._graph_semantics_problems(_NoRowsDb(), nodes, edges)


def _run_semantics(nodes, edges):
    import asyncio

    return asyncio.run(_semantics(nodes, edges))


def _chain(columns, output_fields):
    """`start → vtable → output`；输出节点按新合同声明 `{structure, mapping}`。"""
    nodes = [
        _node("s1", "start", {"fields": [_field()]}),
        _node("v1", "vtable", {"columns": columns, "fields": columns}),
        _node(
            "o1",
            "output",
            {
                "structure": {
                    "version": "dfc-io-tree-v1",
                    "kind": "table",
                    "fields": [dict(item) for item in output_fields],
                },
                "mapping": {
                    "cardinality": "many",
                    "record_path": [],
                    "bindings": [
                        {"column": item["name"], "path": [{"index": index}]}
                        for index, item in enumerate(output_fields)
                    ],
                },
            },
        ),
    ]
    edges = [{"id": "e1", "from": "s1", "to": "v1"}, {"id": "e2", "from": "v1", "to": "o1"}]
    return nodes, edges


def test_output_field_not_in_upstream_vtable_rejected():
    nodes, edges = _chain([_field("order_id")], [_field("made_up")])
    problems = _run_semantics(nodes, edges)
    assert any("made_up" in p and "子集" in p for p in problems), _joined(problems)


def test_output_field_type_must_match_upstream():
    nodes, edges = _chain([_field("order_id")], [_field("order_id", kind="int")])
    problems = _run_semantics(nodes, edges)
    assert any("order_id" in p and "类型" in p for p in problems), _joined(problems)


def test_output_subset_of_upstream_passes():
    nodes, edges = _chain([_field("order_id"), _field("amount", "decimal")],
                          [_field("amount", "decimal")])
    assert _run_semantics(nodes, edges) == [], _joined(_run_semantics(nodes, edges) or [])


def test_io_table_binding_uses_first_connected_vtable():
    """裁决第 88 条第 1 项：table 输入/输出绑定**实际连接的首张 vtable**，不另造内部表。

    首张 vtable 没有的列，即便第二张 vtable 有，也要按「上游没有这一列」拒绝——
    运行期冻结计划取的也是首张，两边口径必须一致。
    """
    nodes = [
        _node("s1", "start", {"fields": [_field()]}),
        _node("v1", "vtable", {"columns": [_field("order_id")], "fields": [_field("order_id")]}),
        _node("v2", "vtable", {"columns": [_field("extra")], "fields": [_field("extra")]}),
        _node(
            "o1",
            "output",
            {
                "structure": {
                    "version": "dfc-io-tree-v1",
                    "kind": "table",
                    "fields": [_field("extra")],
                },
                "mapping": {
                    "cardinality": "many",
                    "record_path": [],
                    "bindings": [{"column": "extra", "path": [{"index": 0}]}],
                },
            },
        ),
    ]
    edges = [
        {"id": "e1", "from": "s1", "to": "v1"},
        {"id": "e2", "from": "s1", "to": "v2"},
        {"id": "e3", "from": "v1", "to": "o1"},
        {"id": "e4", "from": "v2", "to": "o1"},
    ]
    problems = _run_semantics(nodes, edges)
    assert any("extra" in p and "子集" in p for p in problems), _joined(problems)
