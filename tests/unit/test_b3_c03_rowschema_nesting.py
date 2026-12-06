"""C03 回归：rowschema 唯一性必须覆盖嵌套（审计 §11 C01）。

审计 C03：`dfc/common/rowschema.py:227-233,287-292` 的唯一性检查只查顶层；嵌套
`object` 结构的成员按 `name` 建 dict（`:1252-1269`），同一 `object` 内两个不同
`field_id` 用同名 `x` 时后一个覆盖前一个，行值静默丢列。
"""

from __future__ import annotations

import pytest

from dfc.common import rowschema


def _leaf(field_id: str, name: str, kind: str = "int64") -> dict:
    return {
        "field_id": field_id,
        "name": name,
        "nullable": True,
        "missing": True,
        "type": {"kind": kind},
    }


def _object(field_id: str, name: str, members: list[dict]) -> dict:
    return {
        "field_id": field_id,
        "name": name,
        "nullable": True,
        "missing": True,
        "type": {"kind": "object", "fields": members},
    }


def _err(fields: list[dict]) -> rowschema.RowCodecError:
    with pytest.raises(rowschema.RowCodecError) as caught:
        rowschema.RowSchema.from_fields(fields)
    return caught.value


def test_duplicate_name_inside_object_is_rejected() -> None:
    error = _err([_object("o", "o", [_leaf("x1", "x"), _leaf("x2", "x")])])
    assert error.code == "rowschema.schema_invalid"
    assert "x" in error.message


def test_duplicate_name_inside_list_element_is_rejected() -> None:
    element = {
        "kind": "list",
        "element": {
            "nullable": True,
            "type": {"kind": "object", "fields": [_leaf("x1", "x"), _leaf("x2", "x")]},
        },
    }
    fields = [
        {
            "field_id": "l",
            "name": "l",
            "nullable": True,
            "missing": True,
            "type": element,
        }
    ]
    error = _err(fields)
    assert error.code == "rowschema.schema_invalid"
    assert "x" in error.message


def test_duplicate_field_id_across_nesting_is_rejected() -> None:
    error = _err([_leaf("x1", "top"), _object("o", "o", [_leaf("x1", "x")])])
    assert error.code == "rowschema.schema_invalid"
    assert "field_id" in error.message


def test_same_name_in_different_objects_is_allowed() -> None:
    """不同 `object` 作用域可以同名（不是同一个 map 的键）。"""
    schema = rowschema.RowSchema.from_fields(
        [
            _object("a", "a", [_leaf("a1", "x")]),
            _object("b", "b", [_leaf("b1", "x")]),
        ]
    )
    assert [item["name"] for item in schema.fields] == ["a", "b"]
