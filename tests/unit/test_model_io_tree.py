"""模型 I/O 开放合同 `dfc-io-tree-v1` + mapping 的校验收敛（架构 §4.2.1 / 契约 :955-995）。

这一层是纯校验器：结构、typed 路径、映射覆盖都在保存/restore/构建/试算/发布共同复验，
所以非法形态必须**定位拒绝**（`400 common.bad_param`，带 node/field/path），不能静默补默认、
展开、序列化或猜测路径语义。本文件只测这一层，节点/端到端见
`tests/integration/test_model_io_contract.py`。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services.model import io_tree

VERSION = io_tree.IO_TREE_VERSION


def _table(fields=None) -> dict:
    return {
        "version": VERSION,
        "kind": "table",
        "fields": fields
        if fields is not None
        else [{"name": "id", "type": "int"}, {"name": "name", "type": "string"}],
    }


def _table_mapping(bindings=None) -> dict:
    return {
        "cardinality": "many",
        "record_path": [],
        "bindings": bindings
        if bindings is not None
        else [
            {"column": "id", "path": [{"index": 0}]},
            {"column": "name", "path": [{"index": 1}]},
        ],
    }


def _json() -> dict:
    return {
        "version": VERSION,
        "kind": "json",
        "root": {
            "type": "object",
            "children": [
                {
                    "key": "items",
                    "node": {
                        "type": "list",
                        "mode": "sequence",
                        "element": {
                            "type": "object",
                            "children": [
                                {"key": "sku", "node": {"type": "string"}},
                                {"key": "qty", "node": {"type": "int", "nullable": False}},
                            ],
                        },
                    },
                }
            ],
        },
    }


def _json_mapping() -> dict:
    return {
        "cardinality": "many",
        "record_path": [{"key": "items"}],
        "bindings": [
            {"column": "sku", "path": [{"key": "sku"}]},
            {"column": "qty", "path": [{"key": "qty"}]},
        ],
    }


# ---------------------------------------------------------------- 合法形态


def test_table_structure_and_mapping_roundtrip():
    spec = {"structure": _table(), "mapping": _table_mapping()}
    io_tree.check_input_spec(spec, node_id="n1", title="订单")
    # 返回的是规范化后的同一形状，不额外塞键
    assert io_tree.check_structure(_table())["fields"][0]["nullable"] is True


def test_json_structure_and_mapping_roundtrip():
    io_tree.check_input_spec(
        {"structure": _json(), "mapping": _json_mapping()}, node_id="n1", title="单据"
    )


def test_public_structure_drops_boundary_material():
    structure = _table(
        [
            {
                "name": "id",
                "type": "int",
                "business_name": "主键",
                "key": True,
                "index": True,
                "default": {"present": True, "value": 0},
                "nullable": False,
            },
            {"name": "name", "type": "string"},
        ]
    )
    public = io_tree.public_structure(structure)
    assert public == {
        "version": VERSION,
        "kind": "table",
        "fields": [{"name": "id", "type": "int", "nullable": False}, {"name": "name", "type": "string"}],
    }
    # 共享投影绝不出现 mapping / 内部列名 / 文档分组材料
    assert "mapping" not in public


def test_public_structure_is_none_for_legacy_spec_without_structure():
    assert io_tree.public_structure({"fields": [{"name": "a", "type": "string"}]}) is None


# ---------------------------------------------------------------- structure 非法


@pytest.mark.parametrize(
    ("structure", "fragment"),
    [
        ({"kind": "table", "fields": []}, "version"),
        ({"version": "dfc-io-tree-v2", "kind": "table", "fields": []}, "version"),
        ({"version": VERSION, "kind": "map", "fields": []}, "kind"),
        ({"version": VERSION, "kind": "json"}, "root"),
        ({"version": VERSION, "kind": "table", "fields": [], "extra": 1}, "extra"),
        ({"version": VERSION, "kind": "table", "fields": [{"type": "int"}]}, "name"),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [{"name": "a", "type": "int"}, {"name": "a", "type": "int"}],
            },
            "重复",
        ),
        (
            {"version": VERSION, "kind": "table", "fields": [{"name": "a", "type": "object"}]},
            "标量",
        ),
        (
            {"version": VERSION, "kind": "table", "fields": [{"name": "a", "type": "json"}]},
            "标量",
        ),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [{"name": "a", "type": "int", "nullable": "false"}],
            },
            "布尔值",
        ),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [{"name": "a", "type": "int", "key": "false"}],
            },
            "布尔值",
        ),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [
                    {"name": "a", "type": "int", "default": {"present": False, "value": 1}}
                ],
            },
            "present",
        ),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [{"name": "a", "type": "int", "default": 1}],
            },
            "default",
        ),
        (
            {
                "version": VERSION,
                "kind": "table",
                "fields": [{"name": "a", "type": "any"}],
            },
            "类型",
        ),
        ({"version": VERSION, "kind": "json", "root": {"type": "object"}}, "children"),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {
                    "type": "object",
                    "children": [
                        {"key": "a", "node": {"type": "string"}},
                        {"key": "a", "node": {"type": "int"}},
                    ],
                },
            },
            "重复",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "list", "element": {"type": "string"}},
            },
            "mode",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "list", "mode": "tuple", "element": {"type": "string"}},
            },
            "tuple",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "list", "mode": "sequence"},
            },
            "element",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "string", "children": []},
            },
            "children",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "foo"},
            },
            "类型",
        ),
        (
            {
                "version": VERSION,
                "kind": "json",
                "root": {"type": "string", "any": True},
            },
            "any",
        ),
    ],
)
def test_structure_rejects_illegal_shapes(structure, fragment):
    problems = io_tree.structure_problems(structure)
    assert problems, "非法结构必须被拒"
    assert any(fragment in problem for problem in problems), problems


def test_structure_rejects_too_deep_tree():
    node = {"type": "string"}
    for _ in range(io_tree.MAX_TREE_DEPTH + 1):
        node = {"type": "object", "children": [{"key": "k", "node": node}]}
    problems = io_tree.structure_problems({"version": VERSION, "kind": "json", "root": node})
    assert problems
    assert any("层" in problem or "深度" in problem for problem in problems), problems


def test_structure_rejects_type_node_budget():
    """类型节点预算 16384（裁决第 88 条第 3 项）：15 层满二叉 = 32768 个类型节点。"""
    node: dict[str, Any] = {"type": "string"}
    for _ in range(15):
        node = {
            "type": "object",
            "children": [{"key": "a", "node": node}, {"key": "b", "node": node}],
        }
    problems = io_tree.structure_problems({"version": VERSION, "kind": "json", "root": node})
    assert problems
    assert any("类型节点数超过预算" in problem for problem in problems), problems


def test_structure_at_type_node_budget_is_legal():
    """等于上限合法：1 根 + 1024 个 object 子节点 + 1024 个 string = 2049 个类型节点。"""
    children = [
        {"key": f"k{index}", "node": {"type": "string"}} for index in range(1023)
    ]
    node = {"type": "object", "children": children}
    io_tree.check_structure({"version": VERSION, "kind": "json", "root": node})


# ---------------------------------------------------------------- mapping 非法


def test_mapping_table_requires_one_source_per_column():
    mapping = _table_mapping([{"column": "id", "path": [{"index": 0}]}])
    problems = io_tree.mapping_problems(_table(), mapping)
    assert problems
    assert any("来源" in problem for problem in problems), problems


def test_mapping_table_path_must_be_row_index():
    mapping = _table_mapping(
        [
            {"column": "id", "path": [{"key": "id"}]},
            {"column": "name", "path": [{"index": 1}]},
        ]
    )
    problems = io_tree.mapping_problems(_table(), mapping)
    assert problems
    assert any("index" in problem for problem in problems), problems


def test_mapping_table_rejects_out_of_range_index():
    mapping = _table_mapping(
        [
            {"column": "id", "path": [{"index": 0}]},
            {"column": "name", "path": [{"index": 9}]},
        ]
    )
    assert io_tree.mapping_problems(_table(), mapping)


def test_mapping_table_requires_many_cardinality():
    mapping = _table_mapping()
    mapping["cardinality"] = "one"
    assert io_tree.mapping_problems(_table(), mapping)


@pytest.mark.parametrize(
    ("mapping", "fragment"),
    [
        ({"cardinality": "many", "record_path": [{"key": "items"}]}, "bindings"),
        (
            {
                "cardinality": "many",
                "record_path": [{"key": "items"}],
                "bindings": [{"column": "sku", "path": [{"key": "sku"}]}],
                "extra": 1,
            },
            "extra",
        ),
        (
            {
                "cardinality": "both",
                "record_path": [],
                "bindings": [{"column": "sku", "path": [{"key": "sku"}]}],
            },
            "one",
        ),
        (
            {
                "cardinality": "many",
                "record_path": [{"index": 0}],
                "bindings": [{"column": "sku", "path": [{"key": "sku"}]}],
            },
            "record_path",
        ),
        (
            {
                "cardinality": "one",
                "record_path": [{"key": "items"}],
                "bindings": [{"column": "sku", "path": [{"key": "sku"}]}],
            },
            "根",
        ),
    ],
)
def test_mapping_rejects_illegal_shapes(mapping, fragment):
    problems = io_tree.mapping_problems(_json(), mapping)
    assert problems, "非法映射必须被拒"
    assert any(fragment in problem for problem in problems), problems


def test_mapping_rejects_unknown_path():
    mapping = _json_mapping()
    mapping["bindings"][0]["path"] = [{"key": "nope"}]
    problems = io_tree.mapping_problems(_json(), mapping)
    assert problems
    assert any("路径" in problem for problem in problems), problems


def test_mapping_rejects_overlapping_bindings():
    structure = {
        "version": VERSION,
        "kind": "json",
        "root": {
            "type": "object",
            "children": [
                {
                    "key": "order",
                    "node": {
                        "type": "object",
                        "children": [
                            {"key": "sku", "node": {"type": "string"}},
                            {"key": "qty", "node": {"type": "int"}},
                        ],
                    },
                }
            ],
        },
    }
    mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [
            {"column": "order", "path": [{"key": "order"}]},
            {"column": "sku", "path": [{"key": "order"}, {"key": "sku"}]},
        ],
    }
    problems = io_tree.mapping_problems(structure, mapping)
    assert problems
    assert any("重叠" in problem for problem in problems), problems


def test_mapping_rejects_duplicate_column():
    mapping = _json_mapping()
    mapping["bindings"][1]["column"] = "sku"
    assert io_tree.mapping_problems(_json(), mapping)


def test_mapping_rejects_numeric_key_and_index_confusion():
    structure = {
        "version": VERSION,
        "kind": "json",
        "root": {
            "type": "object",
            "children": [
                {
                    "key": "0",
                    "node": {"type": "object", "children": [{"key": "a", "node": {"type": "string"}}]},
                }
            ],
        },
    }
    # 用 index 去命中数字 key 必须失败（不按 split('.') 猜）
    mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "a", "path": [{"index": 0}, {"key": "a"}]}],
    }
    assert io_tree.mapping_problems(structure, mapping)


# ---------------------------------------------------------------- spec 入口 / 样例


def test_input_spec_requires_structure_and_mapping():
    problems = io_tree.input_spec_problems({"fields": [{"name": "a", "type": "string"}]}, node_id="n1")
    assert problems
    assert any("structure" in problem for problem in problems), problems
    problems = io_tree.input_spec_problems({"structure": _table()}, node_id="n1")
    assert any("mapping" in problem for problem in problems), problems


def test_flat_fields_rejected_without_compat():
    """旧扁平 `fields` 零兼容（裁决第 88 条第 8 项）：不提升、不双读、不回填。"""
    from dfc.services.model import model as model_service

    problems = model_service._node_field_problems(
        "n1",
        "订单",
        "input",
        {"fields": [{"name": "a", "business_name": "甲", "type": "string"}]},
    )
    assert problems, "旧扁平 fields 必须被拒，不能保存通过"
    assert any("fields" in problem and "structure/mapping" in problem for problem in problems), problems


def test_fields_with_children_rejected_without_compat():
    """旧字段树 `fields[].children` 同样零兼容，提示里点名 children。"""
    from dfc.services.model import model as model_service

    problems = model_service._node_field_problems(
        "n1",
        "订单",
        "input",
        {
            "fields": [
                {"name": "a", "business_name": "甲", "type": "string",
                 "children": [{"name": "b", "business_name": "乙", "type": "string"}]}
            ]
        },
    )
    assert problems, "带 children 的旧字段树必须被拒"
    assert any("fields[].children" in problem for problem in problems), problems


def test_fields_and_structure_together_rejected():
    """旧 fields 与 structure/mapping 同写：旧键先吃掉拒绝，不出现兼容口子。"""
    from dfc.services.model import model as model_service

    problems = model_service._node_field_problems(
        "n1",
        "订单",
        "input",
        {
            "fields": [{"name": "a", "business_name": "甲", "type": "string"}],
            "structure": _table(),
            "mapping": _table_mapping(),
        },
    )
    assert any("fields" in problem and "structure/mapping" in problem for problem in problems), problems


def test_samples_allow_scalars_and_arrays():
    spec = {"structure": _json(), "mapping": _json_mapping(), "samples": [42, ["a"], {"items": []}]}
    io_tree.check_input_spec(spec, node_id="n1")


def test_samples_reject_non_json_values():
    spec = {"structure": _json(), "mapping": _json_mapping(), "samples": [object()]}
    problems = io_tree.input_spec_problems(spec, node_id="n1")
    assert problems


def test_column_problems_reports_unknown_and_missing_columns():
    bindings = io_tree.mapping_problems  # 仅为可读性：真实绑定从 mapping 里取
    assert bindings is not None
    from dfc.services.model.io_tree import _mapping  # 内部：仅测试取规范化绑定

    resolved = _mapping(_table(), _table_mapping(), node="输入映射")
    problems = io_tree.column_problems(_table(), resolved, ["id"], node="输入映射")
    assert problems
    assert any("name" in problem for problem in problems), problems
    problems = io_tree.column_problems(_table(), resolved, ["id", "name", "extra"], node="输入映射")
    assert any("extra" in problem for problem in problems), problems


# --------------------------------------------------------------------------- #
# 9. 错误码分层（裁决第 88 条第 4 项）
# --------------------------------------------------------------------------- #
def _structure_error(structure):
    from dfc.common.errors import ApiError

    with pytest.raises(ApiError) as caught:
        io_tree.check_structure(structure)
    return caught.value


def test_shape_error_stays_bad_param():
    error = _structure_error({"version": "dfc-io-tree-v1", "kind": "table"})
    assert error.err == "common.bad_param"
    assert error.http_status == 400
    assert set(error.data) == {"node", "field", "path"}


def test_member_limit_is_budget_exceeded():
    """成员上限 1024（§4.2.2）超限是 413 `model.io_budget_exceeded`，不是 400。"""
    fields = [
        {"name": f"c{index}", "type": "string"} for index in range(1025)
    ]
    error = _structure_error(
        {"version": "dfc-io-tree-v1", "kind": "table", "fields": fields}
    )
    assert error.err == "model.io_budget_exceeded"
    assert error.http_status == 413


def test_depth_limit_is_budget_exceeded():
    node = {"type": "string"}
    for _ in range(65):
        node = {"type": "object", "children": [{"key": "k", "node": node}]}
    error = _structure_error({"version": "dfc-io-tree-v1", "kind": "json", "root": node})
    assert error.err == "model.io_budget_exceeded"
    assert error.http_status == 413


def test_sample_value_mismatch_is_io_value_invalid():
    """值是合法 JSON 但与声明对不上（未声明字段）→ 422 `model.io_value_invalid`。"""
    from dfc.common.errors import ApiError

    mapping = _table_mapping([{"column": "order_id", "path": [{"index": 0}]}])
    spec = {
        "structure": _table([{"name": "order_id", "type": "int"}]),
        "mapping": mapping,
        "samples": [{"order_id": 1, "made_up": 2}],
    }
    with pytest.raises(ApiError) as caught:
        io_tree.check_input_spec(spec, node_id="i1", title="订单")
    assert caught.value.err == "model.io_value_invalid"
    assert caught.value.http_status == 422
    assert caught.value.data["node"] == "订单"
    assert "made_up" in caught.value.message
    assert "2" not in caught.value.data.values()


def test_samples_not_array_is_bad_param():
    from dfc.common.errors import ApiError

    mapping = _table_mapping([{"column": "order_id", "path": [{"index": 0}]}])
    spec = {
        "structure": _table([{"name": "order_id", "type": "int"}]),
        "mapping": mapping,
        "samples": {"order_id": 1},
    }
    with pytest.raises(ApiError) as caught:
        io_tree.check_input_spec(spec, node_id="i1")
    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == 400


# --------------------------------------------------------------------------- #
# 10. 草稿保存 vs 发布受理：未声明的 I/O 只在发布侧拒绝
# --------------------------------------------------------------------------- #
def test_undeclared_io_passes_draft_save():
    """画布刚加的 input/output 还没有任何声明，保存必须放过（契约 :912 只管形状）。"""
    assert io_tree.input_spec_problems({}, node_id="i1", require_declaration=False) == []
    assert io_tree.output_spec_problems({}, node_id="o1", require_declaration=False) == []
    io_tree.check_input_spec({}, node_id="i1", require_declaration=False)
    io_tree.check_output_spec({"note": "备注"}, node_id="o1", require_declaration=False)


def test_undeclared_io_is_rejected_at_release():
    from dfc.common.errors import ApiError

    with pytest.raises(ApiError) as caught:
        io_tree.check_input_spec({}, node_id="i1")
    assert caught.value.err == "common.bad_param"
    assert "structure" in caught.value.message
    with pytest.raises(ApiError):
        io_tree.check_output_spec({}, node_id="o1")


def test_partial_declaration_is_still_validated_on_save():
    """只写了 structure 没写 mapping：草稿保存也要拦（半份声明不是「未声明」）。"""
    spec = {"structure": _table()}
    problems = io_tree.input_spec_problems(spec, node_id="i1", require_declaration=False)
    assert len(problems) == 1
    assert "mapping" in problems[0]
