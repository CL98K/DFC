"""模型 I/O 开放树合同（架构 §4.2.1，契约 `docs/design/接口契约.md` :957/:970/:984/:999）。

覆盖验收行 `W-MODEL-IO-TREE`（`docs/design/测试与验收.md:352`）里可脱离总线复现的部分：

* 声明往返：`structure+mapping+samples` 保存后原样重读、旧 `fields`/`fields[].children`
  一律拒绝并带 `{node,field,path}` 定位（端到端 400 与 revision 不推进由
  `tests/integration/test_model_api.py::test_model_legacy_io_spec_rejected` 覆盖）。
* 结构合法性：table/json 两分支、object 重复 key、list tuple/sequence 混用、标量带
  children、未知属性、深度与类型节点预算。
* 映射：0 基 index 与数字 key 不可互换、空 key/含点 key 按字面量、重复目标列、未绑定、
  越界、路径不存在。
* 运行期：table 逐位成行、json one 整对象一行、json many 保留顺序、文档预算 413。

断言都钉到具体字段/路径，不用宽松集合比较；越界类只断言分层错误码与 `data` 定位，不猜文案。
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.runtime import io_adapter
from dfc.services.model import io_tree

VERSION = io_tree.IO_TREE_VERSION


# --------------------------------------------------------------------------- #
# 夹具：最小合法声明
# --------------------------------------------------------------------------- #
def _table(fields: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {
        "version": VERSION,
        "kind": "table",
        "fields": fields
        if fields is not None
        else [{"name": "order_id", "type": "string"}, {"name": "amount", "type": "float"}],
    }


def _table_mapping(width: int = 2) -> dict[str, Any]:
    return {
        "cardinality": "many",
        "record_path": [],
        "bindings": [{"column": f"c{index}", "path": [{"index": index}]} for index in range(width)],
    }


def _scalar(kind: str = "string", **extra: Any) -> dict[str, Any]:
    return {"type": kind, **extra}


def _obj(*children: tuple[str, dict[str, Any]], **extra: Any) -> dict[str, Any]:
    return {
        "type": "object",
        "children": [{"key": key, "node": node} for key, node in children],
        **extra,
    }


def _json_root(root: dict[str, Any]) -> dict[str, Any]:
    return {"version": VERSION, "kind": "json", "root": root}


def _order_json() -> dict[str, Any]:
    """`{"order_id": str, "items": [{sku: str, qty: int}]}`——json 分支的标准样例。"""
    return _json_root(
        _obj(
            ("order_id", _scalar("string")),
            (
                "items",
                {
                    "type": "list",
                    "mode": "sequence",
                    "element": _obj(("sku", _scalar("string")), ("qty", _scalar("int"))),
                },
            ),
        )
    )


def _runtime_table() -> dict[str, Any]:
    """运行期适配口径的表声明：`dfc/runtime/io_adapter.py:SCALAR_TYPES` 只认
    `int64/float64/decimal/string/bool/binary/date/datetime`；建模侧 `io_tree` 另收
    `int/float` 别名（见报告：两侧写法集合不相等）。"""
    return {
        "version": io_adapter.STRUCTURE_VERSION,
        "kind": io_adapter.KIND_TABLE,
        "fields": [
            {"name": "order_id", "type": "string", "nullable": False},
            {"name": "amount", "type": "float64", "nullable": False},
        ],
    }


def _runtime_order_json() -> dict[str, Any]:
    """运行期适配口径的 json 声明（同上，标量用 adapter 的规范 token）。"""
    return {
        "version": io_adapter.STRUCTURE_VERSION,
        "kind": io_adapter.KIND_JSON,
        "root": {
            "type": "object",
            "nullable": False,
            "children": [
                {"key": "order_id", "node": {"type": "string", "nullable": False}},
                {
                    "key": "items",
                    "node": {
                        "type": "list",
                        "mode": "sequence",
                        "nullable": False,
                        "element": {
                            "type": "object",
                            "nullable": False,
                            "children": [
                                {"key": "sku", "node": {"type": "string", "nullable": False}},
                                {"key": "qty", "node": {"type": "int64", "nullable": False}},
                            ],
                        },
                    },
                },
            ],
        },
    }


def _json_one_mapping() -> dict[str, Any]:
    return {
        "cardinality": "one",
        "record_path": [],
        "bindings": [
            {"column": "order_id", "path": [{"key": "order_id"}]},
            {"column": "item_count", "path": [{"key": "items"}]},
        ],
    }


def _json_many_mapping() -> dict[str, Any]:
    return {
        "cardinality": "many",
        "record_path": [{"key": "items"}],
        "bindings": [
            {"column": "sku", "path": [{"key": "sku"}]},
            {"column": "qty", "path": [{"key": "qty"}]},
        ],
    }


def _rejects(call, *, code: str = "common.bad_param") -> tuple[str, dict[str, Any]]:
    """调用并断言被 `ApiError` 拒绝，返回 `(message, data)`。"""
    with pytest.raises(ApiError) as excinfo:
        call()
    error = excinfo.value
    assert error.err == code, (error.err, error.message)
    data = error.data or {}
    assert set(data) == {"node", "field", "path"}, data
    return error.message, data


def _adapter_rejects(call, *, code: str, status: int) -> io_adapter.IoAdapterError:
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        call()
    error = excinfo.value
    assert error.code == code, (error.code, error.message)
    assert error.http_status == status, (error.public_code, error.http_status)
    return error


# --------------------------------------------------------------------------- #
# 1. 声明往返（保存/重读不改写）
# --------------------------------------------------------------------------- #
def test_declaration_round_trip_is_lossless() -> None:
    spec = {
        "structure": _order_json(),
        "mapping": _json_many_mapping(),
        "samples": [{"order_id": "o-1", "items": [{"sku": "a", "qty": 1}]}],
    }
    io_tree.check_input_spec(spec, node_id="n_in", title="接入")

    # 声明经 JSON 落地再读回，必须逐位相等（不补键、不改顺序、不丢 samples）
    assert json.loads(json.dumps(spec, ensure_ascii=False)) == spec

    # 校验器本身幂等：规范化结果再校验一次仍然通过且形状不变
    normalized = io_tree.check_structure(spec["structure"], node="接入")
    assert io_tree.check_structure(normalized, node="接入") == normalized
    assert normalized["root"]["children"][1]["node"]["mode"] == "sequence"

    # 共享投影只留对外形状：business_name/default 留在声明里，不进投影
    declared = _table(
        [
            {"name": "order_id", "type": "string", "business_name": "订单号"},
            {"name": "amount", "type": "float", "default": {"present": True, "value": 0.0}},
        ]
    )
    public = io_tree.public_structure(io_tree.check_structure(declared))
    assert public == {
        "version": VERSION,
        "kind": "table",
        "fields": [{"name": "order_id", "type": "string"}, {"name": "amount", "type": "float"}],
    }


@pytest.mark.parametrize(
    ("node", "spec", "field"),
    [
        ("in", {"fields": [{"name": "a", "type": "string"}]}, "输入结构"),
        ("in", {"fields": [{"name": "a", "type": "string", "children": []}]}, "输入结构"),
        ("out", {"fields": [{"name": "a", "type": "string"}]}, "输出结构"),
    ],
)
def test_legacy_fields_declaration_is_rejected(node: str, spec: dict[str, Any], field: str) -> None:
    check = io_tree.check_input_spec if node == "in" else io_tree.check_output_spec
    message, data = _rejects(lambda: check(spec, node_id=f"n_{node}"))
    assert data["field"] == field, data
    assert data["path"] == "$", data
    assert data["node"] == f"n_{node}", data
    # 真实文案：「缺少 structure（模型 I/O 必填 structure+mapping）」——拒绝理由落在
    # 结构缺失上，不点名 fields（产品侧 SPEC_REMOVED_HINTS 不在这条路径生效）。
    assert "structure" in message and "mapping" in message, message
    assert "必填" in message, message


def test_structure_and_mapping_are_both_required() -> None:
    message, data = _rejects(
        lambda: io_tree.check_input_spec({"structure": _table()}, node_id="n_in")
    )
    assert data["field"] == "输入映射", data
    assert "缺少 mapping" in message, message

    message, data = _rejects(
        lambda: io_tree.check_output_spec({"mapping": _table_mapping()}, node_id="n_out")
    )
    assert data["field"] == "输出结构", data
    assert "缺少 structure" in message, message


# --------------------------------------------------------------------------- #
# 2. 结构合法性
# --------------------------------------------------------------------------- #
def test_table_branch_only_accepts_scalar_columns() -> None:
    _rejects(
        lambda: io_tree.check_structure(
            _table([{"name": "nested", "type": "object"}]), node="接入"
        )
    )
    message, data = _rejects(
        lambda: io_tree.check_structure(
            _table([{"name": "lines", "type": "list"}]), node="接入"
        )
    )
    assert data["field"] == "字段 type", data
    assert data["path"] == "$.0", data
    assert "json 分支" in message, message


def test_structure_rejects_unknown_attributes_and_bad_headers() -> None:
    message, data = _rejects(
        lambda: io_tree.check_structure({**_table(), "extra": 1}, node="接入")
    )
    assert data["field"] == "structure", data
    assert "extra" in message, message

    _rejects(lambda: io_tree.check_structure({**_table(), "version": "v0"}, node="接入"))
    _rejects(lambda: io_tree.check_structure({"version": VERSION, "kind": "xml"}, node="接入"))
    _rejects(lambda: io_tree.check_structure("table", node="接入"))


def test_table_rejects_duplicate_and_empty_field_names() -> None:
    message, data = _rejects(
        lambda: io_tree.check_structure(
            _table([{"name": "a", "type": "string"}, {"name": "a", "type": "int"}])
        )
    )
    assert data["field"] == "字段 name", data
    assert data["path"] == "$.1", data
    assert "重复" in message, message

    _rejects(lambda: io_tree.check_structure(_table([{"name": " ", "type": "string"}])))


def test_json_object_rejects_duplicate_keys() -> None:
    message, data = _rejects(
        lambda: io_tree.check_structure(
            _json_root(_obj(("dup", _scalar()), ("dup", _scalar("int")))),
            node="接入",
        )
    )
    assert data["field"] == "structure.root.children", data
    assert data["path"] == "$.1", data
    assert "重复" in message, message


def test_list_modes_are_strict() -> None:
    # 缺 mode、tuple 带 element、sequence 带 children、sequence 缺 element 一律拒绝
    for node in (
        {"type": "list", "children": []},
        {"type": "list", "mode": "tuple", "children": [], "element": _scalar()},
        {"type": "list", "mode": "sequence", "children": []},
        {"type": "list", "mode": "sequence"},
        {"type": "list", "mode": "any", "children": []},
    ):
        _rejects(lambda node=node: io_tree.check_structure(_json_root(node), node="接入"))

    # 合法：空 tuple 与单元素 sequence
    io_tree.check_structure(_json_root({"type": "list", "mode": "tuple", "children": []}))
    io_tree.check_structure(
        _json_root({"type": "list", "mode": "sequence", "element": _scalar()})
    )


def test_scalar_node_rejects_structural_attributes() -> None:
    for node in (
        {"type": "string", "children": []},
        {"type": "string", "mode": "tuple"},
        {"type": "string", "element": _scalar()},
    ):
        _rejects(lambda node=node: io_tree.check_structure(_json_root(node), node="接入"))


def _nested(depth: int) -> dict[str, Any]:
    node: dict[str, Any] = _scalar()
    for _ in range(depth - 1):
        node = _obj(("k", node))
    return node


def test_depth_budget_is_64_levels() -> None:
    io_tree.check_structure(_json_root(_nested(io_tree.MAX_TREE_DEPTH)))
    message, data = _rejects(
        lambda: io_tree.check_structure(
            _json_root(_nested(io_tree.MAX_TREE_DEPTH + 1)), node="接入"
        ),
        code="model.io_budget_exceeded",
    )
    assert data["field"].startswith("structure.root"), data
    assert str(io_tree.MAX_TREE_DEPTH) in message, message


def test_members_budget_is_1024_per_container() -> None:
    max_members = io_tree.MAX_MEMBERS
    wide_ok = _table([{"name": f"c{index}", "type": "string"} for index in range(max_members)])
    io_tree.check_structure(wide_ok)

    wide_bad = _table([{"name": f"c{index}", "type": "string"} for index in range(max_members + 1)])
    _rejects(lambda: io_tree.check_structure(wide_bad), code="model.io_budget_exceeded")

    children_ok = _obj(*[(f"k{index}", _scalar()) for index in range(max_members)])
    io_tree.check_structure(_json_root(children_ok))
    children_bad = _obj(*[(f"k{index}", _scalar()) for index in range(max_members + 1)])
    _rejects(lambda: io_tree.check_structure(_json_root(children_bad)), code="model.io_budget_exceeded")


def _wide_tree(extra: int) -> dict[str, Any]:
    """1 个根 object + 1024 个内层 object + 标量，总数 = 1025 + scalars。"""
    total_target = io_tree.MAX_TYPE_NODES + extra
    needed = total_target - 1 - 1024
    base, rest = divmod(needed, 1024)
    branches: list[tuple[str, dict[str, Any]]] = []
    for branch in range(1024):
        take = base + (1 if branch < rest else 0)
        children = [(f"k{branch}_{index}", _scalar()) for index in range(take)]
        branches.append((f"b{branch}", _obj(*children)))
    return _json_root(_obj(*branches))


def test_type_node_budget_is_16384() -> None:
    io_tree.check_structure(_wide_tree(0))
    message, data = _rejects(
        lambda: io_tree.check_structure(_wide_tree(1)), code="model.io_budget_exceeded"
    )
    assert str(io_tree.MAX_TYPE_NODES) in message, message
    assert data["field"].startswith("structure.root"), data


def test_nullable_must_be_strict_boolean() -> None:
    message, data = _rejects(
        lambda: io_tree.check_structure(
            _table([{"name": "a", "type": "string", "nullable": "false"}]))
    )
    assert data["field"] == "字段 nullable", data
    assert "布尔" in message, message


# --------------------------------------------------------------------------- #
# 3. 映射
# --------------------------------------------------------------------------- #
def test_table_mapping_uses_zero_based_index_only() -> None:
    structure = io_tree.check_structure(_table())
    io_tree.check_mapping(structure, _table_mapping(), node="输入")

    # 数字字符串不是 index：同一位置用 key 段必须拒绝（`{"0":...}` ≠ index 0）
    bad_key = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": "c0", "path": [{"key": "0"}]},
            {"column": "c1", "path": [{"index": 1}]},
        ],
    }
    message, data = _rejects(lambda: io_tree.check_mapping(structure, bad_key, node="输入"))
    assert data["field"] == "mapping.bindings.path", data
    assert data["path"] == "$.0", data
    assert "零基 index" in message, message

    # 越界 index 也不能借“路径不存在”糊过去：table 分支要报列位置越界
    out_of_range = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": "c0", "path": [{"index": 0}]},
            {"column": "c1", "path": [{"index": 2}]},
        ],
    }
    message, data = _rejects(lambda: io_tree.check_mapping(structure, out_of_range, node="输入"))
    assert data["field"] == "mapping.bindings.path", data
    assert data["path"] == "$.2", data
    assert "越界" in message, message


def test_mapping_rejects_unbound_duplicate_and_empty_bindings() -> None:
    structure = io_tree.check_structure(_table())

    missing = {"cardinality": "many", "record_path": [], "bindings": [{"column": "c0", "path": [{"index": 0}]}]}
    message, data = _rejects(lambda: io_tree.check_mapping(structure, missing, node="输入"))
    assert data["field"] == "mapping.bindings", data
    assert "缺 index [1]" in message, message

    duplicate = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": "same", "path": [{"index": 0}]},
            {"column": "same", "path": [{"index": 1}]},
        ],
    }
    message, data = _rejects(lambda: io_tree.check_mapping(structure, duplicate, node="输入"))
    assert data["field"] == "mapping.bindings.column", data
    assert data["path"] == "$.1", data

    _rejects(
        lambda: io_tree.check_mapping(
            structure, {"cardinality": "many", "record_path": [], "bindings": []}, node="输入"
        )
    )
    _rejects(lambda: io_tree.check_mapping(structure, {"cardinality": "one", "bindings": [{"column": "c0", "path": [{"index": 0}]}]}, node="输入"))


def test_json_mapping_paths_are_typed_and_literal() -> None:
    structure = io_tree.check_structure(
        _json_root(
            _obj(
                ("0", _scalar()),
                ("a.b", _scalar("int")),
                ("items", {"type": "list", "mode": "sequence", "element": _obj(("sku", _scalar()))}),
            )
        )
    )

    # key 段按字面量比较：`"0"` 与 index 0 不同，`"a.b"` 不被拆成 a → b
    mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [
            {"column": "zero", "path": [{"key": "0"}]},
            {"column": "dotted", "path": [{"key": "a.b"}]},
            {"column": "nested", "path": [{"key": "items"}, {"index": 0}, {"key": "sku"}]},
        ],
    }
    bindings = io_tree.check_mapping(structure, mapping, node="输出")
    assert [binding["column"] for binding in bindings] == ["zero", "dotted", "nested"]

    split_dot = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "bad", "path": [{"key": "a"}, {"key": "b"}]}],
    }
    message, data = _rejects(lambda: io_tree.check_mapping(structure, split_dot, node="输出"))
    assert data["field"] == "mapping.bindings.path", data
    # path 文本按点拼接（_path_text 只用于 message/data，不做反向解析）
    assert data["path"] == "$.a.b", data
    assert "不存在" in message, message

    # 空 key 只在结构里真的声明了空 key 时才可解析
    with_empty_key = io_tree.check_structure(_json_root(_obj(("", _scalar()))))
    io_tree.check_mapping(
        with_empty_key,
        {"cardinality": "one", "record_path": [], "bindings": [{"column": "c", "path": [{"key": ""}]}]},
        node="输出",
    )
    _rejects(
        lambda: io_tree.check_mapping(
            structure,
            {"cardinality": "one", "record_path": [], "bindings": [{"column": "c", "path": [{"key": ""}]}]},
            node="输出",
        )
    )


def test_record_path_rules() -> None:
    table_structure = io_tree.check_structure(_table())
    _rejects(
        lambda: io_tree.check_mapping(
            table_structure,
            {"cardinality": "many", "record_path": [{"key": "row"}], "bindings": [{"column": "c0", "path": [{"index": 0}]}]},
            node="输入",
        )
    )

    json_structure = io_tree.check_structure(_order_json())
    _rejects(
        lambda: io_tree.check_mapping(
            json_structure,
            {"cardinality": "many", "record_path": [{"key": "order_id"}], "bindings": [{"column": "c", "path": [{"key": "x"}]}]},
            node="输入",
        )
    )
    message, data = _rejects(
        lambda: io_tree.check_mapping(
            json_structure,
            {"cardinality": "one", "record_path": [{"key": "items"}], "bindings": [{"column": "c", "path": [{"key": "order_id"}]}]},
            node="输出",
        )
    )
    assert data["field"] == "mapping.record_path", data
    assert "根" in message, message


# --------------------------------------------------------------------------- #
# 4. 运行期适配（总线只收到二维行，不收任意 JSON）
# --------------------------------------------------------------------------- #
def test_table_input_adapts_to_rows_positionally() -> None:
    structure = _runtime_table()
    mapping = _table_mapping()
    rows = io_adapter.adapt_input(structure, mapping, [["o-1", 10.5], ["o-2", 0.0]])
    assert rows == [{"c0": "o-1", "c1": 10.5}, {"c0": "o-2", "c1": 0.0}]
    assert [list(row) for row in rows] == [["c0", "c1"], ["c0", "c1"]], "行是 {列: 单元值}，不是任意对象"


def test_json_one_adapts_whole_object_to_single_row() -> None:
    structure = _runtime_order_json()
    rows = io_adapter.adapt_input(
        structure,
        _json_one_mapping(),
        {"order_id": "o-1", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]},
    )
    assert len(rows) == 1, "cardinality=one 的整份文档只成一行"
    assert rows[0]["order_id"] == "o-1"
    assert rows[0]["item_count"] == [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]


def test_json_many_preserves_sequence_order() -> None:
    structure = _runtime_order_json()
    rows = io_adapter.adapt_input(
        structure,
        _json_many_mapping(),
        {"order_id": "o-1", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}, {"sku": "c", "qty": 3}]},
    )
    assert rows == [
        {"sku": "a", "qty": 1},
        {"sku": "b", "qty": 2},
        {"sku": "c", "qty": 3},
    ], "sequence 逐元素成行且顺序保持"


def test_adapter_rejects_value_shape_with_422() -> None:
    structure = _runtime_table()
    error = _adapter_rejects(
        lambda: io_adapter.adapt_input(structure, _table_mapping(), [["only-one"]]),
        code="io.value_mismatch",
        status=422,
    )
    assert "宽度 1" in error.message or "宽度" in error.message, error.message

    json_structure = _runtime_order_json()
    error = _adapter_rejects(
        lambda: io_adapter.adapt_input(
            json_structure, _json_one_mapping(), {"order_id": 1, "items": []}
        ),
        code="io.value_mismatch",
        status=422,
    )
    assert "$.order_id" in error.message, error.message
    assert "声明 string" in error.message, error.message


def test_document_budget_is_8_mib_and_rejects_before_rows() -> None:
    structure = io_tree.check_structure(
        _table([{"name": "payload", "type": "string"}])
    )
    mapping = {"cardinality": "many", "record_path": [], "bindings": [{"column": "payload", "path": [{"index": 0}]}]}
    # 单值上限 MAX_KEY_BYTES(1MiB) 先触发，文档预算要用多行累加才够 8MiB
    too_big = [["x" * 1_000_000] for _ in range(9)]
    error = _adapter_rejects(
        lambda: io_adapter.adapt_input(structure, mapping, too_big),
        code="io.budget_exceeded",
        status=413,
    )
    assert str(io_adapter.MAX_DOCUMENT_BYTES) in error.message, error.message

    ok_value = [["x" * 1_000_000] for _ in range(8)]
    rows = io_adapter.adapt_input(structure, mapping, ok_value)
    assert len(rows) == 8


def test_missing_required_bindings_reports_unmapped_required_columns() -> None:
    # 建模侧校验用 io_tree 认的写法（int/float/...），运行期适配用 adapter 规范 token
    declared = _table(
        [
            {"name": "order_id", "type": "string", "nullable": False},
            {"name": "amount", "type": "float", "nullable": False},
            {"name": "note", "type": "string"},
        ]
    )
    checked = io_tree.check_structure(declared)
    structure = {
        "version": io_adapter.STRUCTURE_VERSION,
        "kind": io_adapter.KIND_TABLE,
        "fields": [
            {"name": "order_id", "type": "string", "nullable": False},
            {"name": "amount", "type": "float64", "nullable": False},
            {"name": "note", "type": "string", "nullable": True},
        ],
    }
    partial = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": "order_id", "path": [{"index": 0}]},
            {"column": "amount", "path": [{"index": 1}]},
        ],
    }
    # table 分支的 mapping 覆盖校验会先拦住未绑定列（汇端必填核对用同一份信息）
    _rejects(lambda: io_tree.check_mapping(checked, partial, node="输出"))
    assert io_adapter.missing_required_bindings(
        structure,
        {
            "cardinality": "many",
            "record_path": [],
            "bindings": [
                {"column": "order_id", "path": [{"index": 0}]},
                {"column": "note", "path": [{"index": 2}]},
                {"column": "amount", "path": [{"index": 1}]},
            ],
        },
    ) == []

    # 冻结结构里 nullable=false 的列缺映射时必须点名
    unbound = {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": "order_id", "path": [{"index": 0}]},
            {"column": "note", "path": [{"index": 2}]},
        ],
    }
    assert io_adapter.missing_required_bindings(structure, unbound) == ["amount"]
