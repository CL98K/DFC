"""§4.2.1 开放输入输出树与内部二维表：运行期双向适配。

覆盖点（每条对应设计条款）：

* table 分支固定 many + 行内零基 index 绑定，输入→行→输出逐位相等；
* json 分支 one（整值一行）与 many（record_path 指向 sequence，逐元素成行并保序）；
* nested object / list（tuple 与 sequence）按 typed 路径取值；
* 数字 key 与 index 可区分（`[{key:"0"}]` 与 `[{index:0}]` 不是同一路径）；
* 值与冻结树不符（缺成员、多成员、tuple 长度、类型、nullable）一律拒绝；
* one 基数的输出只接受恰好一行。
"""

from __future__ import annotations

import math

import pytest

from dfc.runtime import io_adapter


def _ping(value: float) -> bool:
    # NaN 不能进 JSON 比较；这里只用于断言“逐位相等”时避免 NaN != NaN
    return isinstance(value, float) and math.isnan(value)


TABLE_STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "table",
    "fields": [{"id": "a", "type": "int64"}, {"id": "b", "type": "string"}],
}
TABLE_MAPPING = {
    "cardinality": "many",
    "record_path": [],
    "bindings": [
        {"column": "a", "path": [{"index": 0}]},
        {"column": "b", "path": [{"index": 1}]},
    ],
}

JSON_ONE_STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "json",
    "root": {
        "type": "object",
        "nullable": False,
        "children": [
            {"key": "name", "node": {"type": "string", "nullable": False}},
            {
                "key": "tags",
                "node": {"type": "list", "mode": "sequence", "element": {"type": "string"}},
            },
            {
                "key": "pts",
                "node": {
                    "type": "list",
                    "mode": "tuple",
                    "children": [{"type": "int64"}, {"type": "int64"}],
                },
            },
        ],
    },
}
JSON_ONE_MAPPING = {
    "cardinality": "one",
    "record_path": [],
    "bindings": [
        {"column": "name", "path": [{"key": "name"}]},
        {"column": "tags", "path": [{"key": "tags"}]},
        {"column": "pts", "path": [{"key": "pts"}]},
    ],
}

_ITEM_NODE = {
    "type": "object",
    "nullable": False,
    "children": [
        {"key": "id", "node": {"type": "int64", "nullable": False}},
        {"key": "name", "node": {"type": "string", "nullable": True}},
    ],
}
#: 根就是一个 sequence：record_path 为根，外层没有兄弟业务值可丢。
JSON_MANY_STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "json",
    "root": {"type": "list", "mode": "sequence", "element": _ITEM_NODE},
}
JSON_MANY_MAPPING = {
    "cardinality": "many",
    "record_path": [],
    "bindings": [
        {"column": "id", "path": [{"key": "id"}]},
        {"column": "name", "path": [{"key": "name"}]},
    ],
}
#: 外层还有兄弟业务值（batch）且没有绑定来源：按 §4.2.1「外层兄弟业务值无明确已支持
#: 来源则拒绝」处理，不在出口编造它。
JSON_MANY_WITH_BATCH_STRUCTURE = {
    "version": "dfc-io-tree-v1",
    "kind": "json",
    "root": {
        "type": "object",
        "nullable": False,
        "children": [
            {"key": "batch", "node": {"type": "string", "nullable": False}},
            {"key": "items", "node": {"type": "list", "mode": "sequence", "element": _ITEM_NODE}},
        ],
    },
}
JSON_MANY_WITH_BATCH_MAPPING = {
    "cardinality": "many",
    "record_path": [{"key": "items"}],
    "bindings": [
        {"column": "id", "path": [{"key": "id"}]},
        {"column": "name", "path": [{"key": "name"}]},
    ],
}


def test_table_rows_roundtrip_is_positional() -> None:
    value = [[1, "x"], [2, "y"]]
    rows = io_adapter.adapt_input(TABLE_STRUCTURE, TABLE_MAPPING, value)
    assert rows == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    assert io_adapter.adapt_output(TABLE_STRUCTURE, TABLE_MAPPING, rows) == value


def test_table_row_width_mismatch_is_rejected() -> None:
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_input(TABLE_STRUCTURE, TABLE_MAPPING, [[1, "x", 3]])
    assert excinfo.value.code == "io.value_mismatch"


def test_json_one_keeps_whole_value_in_one_row() -> None:
    value = {"name": "n", "tags": ["a", "b"], "pts": [1, 2]}
    rows = io_adapter.adapt_input(JSON_ONE_STRUCTURE, JSON_ONE_MAPPING, value)
    assert rows == [{"name": "n", "tags": ["a", "b"], "pts": [1, 2]}]
    assert io_adapter.adapt_output(JSON_ONE_STRUCTURE, JSON_ONE_MAPPING, rows) == value


def test_json_many_maps_each_element_to_a_row_in_order() -> None:
    value = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    rows = io_adapter.adapt_input(JSON_MANY_STRUCTURE, JSON_MANY_MAPPING, value)
    assert rows == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert io_adapter.adapt_output(JSON_MANY_STRUCTURE, JSON_MANY_MAPPING, rows) == value


def test_json_many_rejects_non_sequence_record_path_value() -> None:
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_input(JSON_MANY_STRUCTURE, JSON_MANY_MAPPING, {"id": 1, "name": "a"})
    assert excinfo.value.code == "io.value_mismatch"


def test_outer_sibling_without_source_is_rejected() -> None:
    """外层兄弟业务值（batch）没有来源：入表照收，出表必须拒绝而不是编造。"""
    value = {"batch": "b1", "items": [{"id": 1, "name": "a"}]}
    rows = io_adapter.adapt_input(JSON_MANY_WITH_BATCH_STRUCTURE, JSON_MANY_WITH_BATCH_MAPPING, value)
    assert rows == [{"id": 1, "name": "a"}]
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_output(JSON_MANY_WITH_BATCH_STRUCTURE, JSON_MANY_WITH_BATCH_MAPPING, rows)
    assert excinfo.value.code == "io.unsupported"


def test_numeric_key_and_index_are_distinct_paths() -> None:
    structure = {
        "version": "dfc-io-tree-v1",
        "kind": "json",
        "root": {
            "type": "object",
            "nullable": False,
            "children": [{"key": "0", "node": {"type": "string"}}],
        },
    }
    key_mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "k", "path": [{"key": "0"}]}],
    }
    index_mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "k", "path": [{"index": 0}]}],
    }
    assert io_adapter.adapt_input(structure, key_mapping, {"0": "v"}) == [{"k": "v"}]
    # 同一结构下 index 路径无法在 object 上成立 → 明确拒绝，而不是“靠 split('.') 猜”
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_input(structure, index_mapping, {"0": "v"})
    assert excinfo.value.code in ("io.path_missing", "io.mapping_invalid")


def test_missing_and_extra_members_are_rejected() -> None:
    structure = {
        "version": "dfc-io-tree-v1",
        "kind": "json",
        "root": {
            "type": "object",
            "nullable": False,
            "children": [{"key": "name", "node": {"type": "string", "nullable": False}}],
        },
    }
    mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "name", "path": [{"key": "name"}]}],
    }
    with pytest.raises(io_adapter.IoAdapterError) as missing:
        io_adapter.adapt_input(structure, mapping, {})
    assert missing.value.code in ("io.path_missing", "io.value_mismatch")
    with pytest.raises(io_adapter.IoAdapterError) as extra:
        io_adapter.adapt_input(structure, mapping, {"name": "n", "other": 1})
    assert extra.value.code == "io.value_mismatch"


def test_tuple_length_and_nullable_are_enforced() -> None:
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_input(
            JSON_ONE_STRUCTURE,
            JSON_ONE_MAPPING,
            {"name": "n", "tags": [], "pts": [1]},
        )
    assert excinfo.value.code == "io.value_mismatch"

    # nullable 缺省 true：None 允许；显式 False 的字段给 None 拒绝
    nullable_default = {
        "version": "dfc-io-tree-v1",
        "kind": "json",
        "root": {"type": "object", "children": [{"key": "v", "node": {"type": "string"}}]},
    }
    ok_mapping = {
        "cardinality": "one",
        "record_path": [],
        "bindings": [{"column": "v", "path": [{"key": "v"}]}],
    }
    assert io_adapter.adapt_input(nullable_default, ok_mapping, {"v": None}) == [{"v": None}]

    strict = {
        "version": "dfc-io-tree-v1",
        "kind": "json",
        "root": {
            "type": "object",
            "children": [{"key": "v", "node": {"type": "string", "nullable": False}}],
        },
    }
    with pytest.raises(io_adapter.IoAdapterError) as excinfo2:
        io_adapter.adapt_input(strict, ok_mapping, {"v": None})
    assert excinfo2.value.code == "io.value_mismatch"


def test_one_cardinality_output_requires_exactly_one_row() -> None:
    with pytest.raises(io_adapter.IoAdapterError) as excinfo:
        io_adapter.adapt_output(
            JSON_ONE_STRUCTURE,
            JSON_ONE_MAPPING,
            [
                {"name": "a", "tags": [], "pts": [0, 0]},
                {"name": "b", "tags": [], "pts": [1, 1]},
            ],
        )
    assert excinfo.value.code == "io.cardinality"


def test_io_contract_digest_ignores_key_order_but_tracks_mapping() -> None:
    dense = io_adapter.io_contract_digest(JSON_MANY_WITH_BATCH_STRUCTURE, JSON_MANY_WITH_BATCH_MAPPING)
    root = JSON_MANY_WITH_BATCH_STRUCTURE["root"]
    reordered = {
        "kind": "json",
        "root": {
            "children": [
                {"key": "batch", "node": {"type": "string", "nullable": False}},
                root["children"][1],
            ],
            "nullable": False,
            "type": "object",
        },
        "version": "dfc-io-tree-v1",
    }
    assert io_adapter.io_contract_digest(reordered, JSON_MANY_WITH_BATCH_MAPPING) == dense
    changed_mapping = {
        "cardinality": "many",
        "record_path": [{"key": "items"}],
        "bindings": [
            {"column": "id", "path": [{"key": "id"}]},
            {"column": "name", "path": [{"key": "id"}]},
        ],
    }
    assert io_adapter.io_contract_digest(JSON_MANY_WITH_BATCH_STRUCTURE, changed_mapping) != dense
