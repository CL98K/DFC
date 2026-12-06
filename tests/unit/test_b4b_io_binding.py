# -*- coding: utf-8 -*-
"""§4.2.1：执行期只认**冻结**的 I/O 接线表。

构建期 `io_contract.io_wiring` 已经冻结了每个声明 I/O 的节点；本用例锁定执行侧的
取用规则：

1. 按 `node_id` 取出冻结声明后，`rows_in`/`value_out` 与 `io_adapter` 结果一致
   （执行期不重新解释声明）；
2. 节点没有冻结声明时必须明确报 `io_binding_missing`，**不能**返回空映射让调用方
   「原样传」——那等于悄悄跳过适配；
3. 合同形状坏（不是对象 / 元素缺 `node_id` / 同一节点重复）报 `io_binding_invalid`。
"""

from __future__ import annotations

import pytest

from dfc.runtime import io_adapter
from dfc.runtime.step import io_binding

ITEM = {
    "type": "object",
    "nullable": False,
    "children": [
        {"key": "id", "node": {"type": "int64", "nullable": False}},
        {"key": "name", "node": {"type": "string", "nullable": True}},
    ],
}
MANY_STRUCTURE = {"version": "dfc-io-tree-v1", "kind": "json", "root": {"type": "list", "mode": "sequence", "element": ITEM}}
MANY_MAPPING = {
    "cardinality": "many",
    "record_path": [],
    "bindings": [
        {"column": "id", "path": [{"key": "id"}]},
        {"column": "name", "path": [{"key": "name"}]},
    ],
}
ONE_STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "json",
    "root": {
        "type": "object",
        "nullable": False,
        "children": [
            {"key": "id", "node": {"type": "int64", "nullable": False}},
            {"key": "amount", "node": {"type": "float64", "nullable": True}},
        ],
    },
}
ONE_MAPPING = {
    "cardinality": "one",
    "record_path": [],
    "bindings": [
        {"column": "id", "path": [{"key": "id"}]},
        {"column": "amount", "path": [{"key": "amount"}]},
    ],
}


def _contract() -> dict:
    return {
        "entry": [],
        "exit": [],
        "exits": [],
        "io_wiring": [
            {
                "node_id": "n_in",
                "node_type": "input",
                "kind": "json",
                "cardinality": "many",
                "record_path": [],
                "columns": ["id", "name"],
                "structure": MANY_STRUCTURE,
                "mapping": MANY_MAPPING,
                "digest": io_adapter.io_contract_digest(MANY_STRUCTURE, MANY_MAPPING),
            },
            {
                "node_id": "n_out",
                "node_type": "output",
                "kind": "json",
                "cardinality": "one",
                "record_path": [],
                "columns": ["id", "amount"],
                "structure": ONE_STRUCTURE,
                "mapping": ONE_MAPPING,
                "digest": io_adapter.io_contract_digest(ONE_STRUCTURE, ONE_MAPPING),
            },
        ],
    }


def test_bindings_are_keyed_by_node_id() -> None:
    by_node = io_binding.bindings_by_node(_contract())
    assert sorted(by_node) == ["n_in", "n_out"]
    assert io_binding.has_binding(_contract(), "n_out") is True
    assert io_binding.has_binding(_contract(), "n_missing") is False


def test_rows_in_and_value_out_follow_the_frozen_declaration() -> None:
    binding = io_binding.binding_for(_contract(), "n_in")
    value = [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
    rows = io_binding.rows_in(binding, value)
    assert rows == [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
    assert io_binding.value_out(binding, rows) == value


def test_one_cardinality_roundtrip_through_binding() -> None:
    binding = io_binding.binding_for(_contract(), "n_out")
    value = {"id": 7, "amount": 1.5}
    rows = io_binding.rows_in(binding, value)
    assert rows == [{"id": 7, "amount": 1.5}]
    assert io_binding.value_out(binding, rows) == value
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_binding.value_out(binding, rows + rows)
    assert excinfo.value.code == "io.cardinality"


def test_missing_node_binding_is_explicit() -> None:
    with pytest.raises(io_binding.IoBindingError) as excinfo:
        io_binding.binding_for(_contract(), "n_absent")
    assert excinfo.value.code == "io_binding_missing"


def test_contract_without_wiring_shapes_is_rejected() -> None:
    with pytest.raises(io_binding.IoBindingError) as excinfo:
        io_binding.bindings_by_node({"io_wiring": "nope"})
    assert excinfo.value.code == "io_binding_invalid"
    with pytest.raises(io_binding.IoBindingError) as excinfo:
        io_binding.bindings_by_node({"io_wiring": [{"node_type": "input"}]})
    assert excinfo.value.code == "io_binding_invalid"
    duplicated = _contract()
    duplicated["io_wiring"].append(dict(duplicated["io_wiring"][0]))
    with pytest.raises(io_binding.IoBindingError) as excinfo:
        io_binding.bindings_by_node(duplicated)
    assert excinfo.value.code == "io_binding_invalid"
