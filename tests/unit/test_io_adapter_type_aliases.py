"""建模侧短类型名（``int``/``float``）进入运行期合同后的兼容性。

`dfc/services/model/io_tree.py` 的外部声明用 ``int``/``float``，
`dfc/runtime/io_adapter.py` 的运行侧 token 是 ``int64``/``float64``。
``io_wiring`` 原样冻结建模侧结构，运行期必须两种写法都认。
"""

from __future__ import annotations

import pytest

from dfc.runtime import io_adapter

ROOT = {
    "type": "object",
    "nullable": False,
    "children": [
        {"key": "count", "node": {"type": "int", "nullable": False}},
        {"key": "rate", "node": {"type": "float", "nullable": False}},
    ],
}


def test_short_scalar_names_are_normalized_to_runtime_tokens() -> None:
    assert io_adapter._node_type({"type": "int"}, "字段 count") == "int64"
    assert io_adapter._node_type({"type": "float"}, "字段 rate") == "float64"
    assert io_adapter._node_type({"type": "int64"}, "字段 count") == "int64"


def test_check_value_accepts_structures_declared_with_short_names() -> None:
    io_adapter.check_value({"count": 2, "rate": 0.5}, ROOT)
    with pytest.raises(io_adapter.IoAdapterError) as err:
        io_adapter.check_value({"count": "x", "rate": 0.5}, ROOT)
    assert "count" in str(err.value)
