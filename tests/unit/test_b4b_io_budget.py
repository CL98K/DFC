"""§4.2.2 预算与 §4.2.1 错误码矩阵（B4 批次，io_adapter 执行层）。

设计口径（台账第 88 条 / §4.2.2）：

* 预算必须**在分配之前**受控计数：成员/槽位 1024、类型节点 16384、单 key 与字符串
  1MiB、完整外部文档 8MiB、工作集 64MiB、业务深度 64（根计 1）。
* 超限是 413 `model.io_budget_exceeded`，不是 400、不是 MemoryError。
* 形状/映射错 400 `common.bad_param`；能力缺失 422 `model.io_unsupported`；
  值不符 422 `model.io_value_invalid`；`data` 只给 `{node_id, field, path}`。
* 汇端（table）`nullable=false` 的列必须全部映射，缺即构建期拒绝。
"""

from __future__ import annotations

import pytest

from dfc.runtime import io_adapter as io
from dfc.runtime.io_adapter import (
    IoAdapterError,
    adapt_input,
    adapt_output,
    check_structure_budget,
    check_value,
    io_wiring,
    missing_required_bindings,
    value_bytes,
)


def _error(code: str) -> type[pytest.ExceptionInfo[IoAdapterError]]:  # pragma: no cover
    return pytest.raises(IoAdapterError, match=f"^{code.replace('.', r'\.')}:")


def _table(fields: list[dict], *, bindings: list[dict] | None = None) -> tuple[dict, dict]:
    structure = {"version": io.STRUCTURE_VERSION, "kind": "table", "fields": fields}
    mapping = {
        "cardinality": "many",
        "record_path": [],
        "bindings": bindings
        or [
            {"column": field["name"], "path": [{"index": index}]}
            for index, field in enumerate(fields)
        ],
    }
    return structure, mapping


def _object(*children: tuple[str, dict], nullable: bool = True) -> dict:
    return {
        "type": "object",
        "nullable": nullable,
        "children": [{"key": key, "node": node} for key, node in children],
    }


def _sequence(element: dict) -> dict:
    return {"type": "list", "nullable": True, "mode": "sequence", "element": element}


# --------------------------------------------------------------------------- #
# 预算
# --------------------------------------------------------------------------- #
def test_object_members_over_budget_are_rejected_before_allocation() -> None:
    children = [{"key": f"k{index}", "node": {"type": "int64", "nullable": True}} for index in range(1025)]
    node = {"type": "object", "nullable": True, "children": children}
    with _error("io.budget_exceeded") as excinfo:
        check_value({f"k{index}": index for index in range(1025)}, node)
    assert excinfo.value.http_status == 413
    assert "1024" in excinfo.value.message


def test_sequence_elements_over_budget_are_rejected() -> None:
    node = _sequence({"type": "int64", "nullable": True})
    with _error("io.budget_exceeded"):
        check_value(list(range(1025)), node)


def test_type_nodes_over_budget_are_rejected() -> None:
    wide = _object(
        *[(f"k{index}", {"type": "int64", "nullable": True}) for index in range(1024)]
    )
    # 每个成员再挂一层 object，整体类型节点数超过 16384。
    nested = _object(*[(f"c{index}", wide) for index in range(17)])
    with _error("io.budget_exceeded"):
        check_structure_budget({"version": io.STRUCTURE_VERSION, "kind": "json", "root": nested})


def test_key_and_string_over_budget_are_rejected() -> None:
    huge_key = "k" * (io.MAX_KEY_BYTES + 1)
    with _error("io.budget_exceeded"):
        value_bytes({huge_key: 1})
    with _error("io.budget_exceeded") as excinfo:
        value_bytes({"k": "x" * (io.MAX_KEY_BYTES + 1)})
    assert excinfo.value.path == "$.k"


def test_document_over_budget_is_rejected() -> None:
    chunk = "x" * io.MAX_KEY_BYTES
    with _error("io.budget_exceeded") as excinfo:
        io.check_document_budget([chunk] * 9)
    assert excinfo.value.http_status == 413


def test_business_depth_over_64_is_rejected() -> None:
    node: dict = {"type": "int64", "nullable": True}
    value: object = 1
    for _ in range(65):
        node = _object(("n", node))
        value = {"n": value}
    with _error("io.budget_exceeded") as excinfo:
        check_value(value, node)
    assert "64" in excinfo.value.message


def test_working_set_budget_is_enforced(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(io, "MAX_WORKING_SET_BYTES", 4)
    structure, mapping = _table([{"name": "s", "type": "string", "nullable": True}])
    with _error("io.budget_exceeded") as excinfo:
        adapt_input(structure, mapping, [["abcd"], ["efgh"]])
    assert "工作集" in excinfo.value.message


# --------------------------------------------------------------------------- #
# 错误码矩阵
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("code", "public", "status"),
    [
        ("io.structure_invalid", "common.bad_param", 400),
        ("io.mapping_invalid", "common.bad_param", 400),
        ("io.unsupported", "model.io_unsupported", 422),
        ("io.value_mismatch", "model.io_value_invalid", 422),
        ("io.path_missing", "model.io_value_invalid", 422),
        ("io.cardinality", "model.io_value_invalid", 422),
        ("io.budget_exceeded", "model.io_budget_exceeded", 413),
    ],
)
def test_public_error_matrix(code: str, public: str, status: int) -> None:
    error = IoAdapterError(code, "boom", node_id="n1", field="f", path="$.a")
    assert error.public_code == public
    assert error.http_status == status
    # data 只带定位三元组，不带业务值（外部文档可能含敏感内容）。
    assert error.data == {"node_id": "n1", "field": "f", "path": "$.a"}


# --------------------------------------------------------------------------- #
# 汇端必填列
# --------------------------------------------------------------------------- #
def test_missing_required_bindings_lists_unmapped_columns() -> None:
    structure, mapping = _table(
        [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "name", "type": "string", "nullable": False},
            {"name": "note", "type": "string", "nullable": True},
        ],
        bindings=[{"column": "id", "path": [{"index": 0}]}],
    )
    assert missing_required_bindings(structure, mapping) == ["name"]


def test_wiring_rejects_table_with_unmapped_required_column() -> None:
    structure, mapping = _table(
        [
            {"name": "id", "type": "int64", "nullable": False},
            {"name": "name", "type": "string", "nullable": False},
        ],
        bindings=[{"column": "id", "path": [{"index": 0}]}],
    )
    node = {"node_id": "s3", "node_type": "load", "spec": {"structure": structure, "mapping": mapping}}
    with _error("io.mapping_invalid") as excinfo:
        io_wiring([node])
    assert "name" in excinfo.value.message
    assert "必填" in excinfo.value.message


def test_wiring_enforces_structure_budget() -> None:
    wide = _object(*[(f"k{index}", {"type": "int64", "nullable": True}) for index in range(1024)])
    nested = _object(*[(f"c{index}", wide) for index in range(17)])
    structure = {"version": io.STRUCTURE_VERSION, "kind": "json", "root": nested}
    mapping = {"cardinality": "one", "record_path": [], "bindings": [{"column": "v", "path": []}]}
    node = {"node_id": "s1", "node_type": "extract", "spec": {"structure": structure, "mapping": mapping}}
    with _error("io.budget_exceeded"):
        io_wiring([node])


def test_wiring_failure_carries_pubic_code_for_http_mapping() -> None:
    structure = {"version": "dfc-io-tree-v9", "kind": "json", "root": {"type": "int64", "nullable": True}}
    mapping = {"cardinality": "one", "record_path": [], "bindings": [{"column": "v", "path": []}]}
    node = {"node_id": "s1", "node_type": "extract", "spec": {"structure": structure, "mapping": mapping}}
    with _error("io.structure_invalid") as excinfo:
        io_wiring([node])
    assert excinfo.value.public_code == "common.bad_param"


# --------------------------------------------------------------------------- #
# 能力范围：根标量、空容器、嵌套 sequence
# --------------------------------------------------------------------------- #
def test_root_scalar_roundtrip() -> None:
    structure = {"version": io.STRUCTURE_VERSION, "kind": "json", "root": {"type": "int64", "nullable": False}}
    mapping = {"cardinality": "one", "record_path": [], "bindings": [{"column": "n", "path": []}]}
    assert adapt_input(structure, mapping, 7) == [{"n": 7}]
    assert adapt_output(structure, mapping, [{"n": 7}]) == 7


def test_many_empty_sequence_yields_zero_rows_and_empty_array() -> None:
    item = _object(("id", {"type": "int64", "nullable": False}))
    structure = {
        "version": io.STRUCTURE_VERSION,
        "kind": "json",
        "root": _object(("items", _sequence(item))),
    }
    mapping = {
        "cardinality": "many",
        "record_path": [{"key": "items"}],
        "bindings": [{"column": "id", "path": [{"key": "id"}]}],
    }
    assert adapt_input(structure, mapping, {"items": []}) == []
    # 零行 → 零元素数组，不造 NULL 行、不补占位。
    assert adapt_output(structure, mapping, []) == {"items": []}


def test_nested_sequence_under_object_roundtrip_keeps_order() -> None:
    item = _object(("id", {"type": "int64", "nullable": False}), ("tag", {"type": "string", "nullable": True}))
    structure = {
        "version": io.STRUCTURE_VERSION,
        "kind": "json",
        "root": _object(("batch", _object(("items", _sequence(item))))),
    }
    mapping = {
        "cardinality": "many",
        "record_path": [{"key": "batch"}, {"key": "items"}],
        "bindings": [
            {"column": "id", "path": [{"key": "id"}]},
            {"column": "tag", "path": [{"key": "tag"}]},
        ],
    }
    value = {"batch": {"items": [{"id": 2, "tag": "b"}, {"id": 1, "tag": None}]}}
    rows = adapt_input(structure, mapping, value)
    assert rows == [{"id": 2, "tag": "b"}, {"id": 1, "tag": None}]
    assert adapt_output(structure, mapping, rows) == value


def test_record_path_through_tuple_index_is_supported_for_input() -> None:
    item = _object(("id", {"type": "int64", "nullable": False}))
    structure = {
        "version": io.STRUCTURE_VERSION,
        "kind": "json",
        "root": {
            "type": "list",
            "nullable": False,
            "mode": "tuple",
            "children": [{"type": "string", "nullable": True}, _sequence(item)],
        },
    }
    mapping = {
        "cardinality": "many",
        "record_path": [{"index": 1}],
        "bindings": [{"column": "id", "path": [{"key": "id"}]}],
    }
    rows = adapt_input(structure, mapping, ["header", [{"id": 5}]])
    assert rows == [{"id": 5}]
