"""规范载荷解码：算子链入口必须按冻结 schema 把字符串还原成声明类型。

缺陷背景：冻结块里 decimal/date 是规范字符串（`dfc/common/codec.py::encode_value`），
算子链直接拿规范值算 `abs($.value)` → `TypeError: bad operand type for abs(): 'str'`。
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest

from dfc.runtime.operators.chain import compile_chain
from dfc.runtime.operators.types import (
    Field,
    Schema,
    TypeSpecError,
    decode_row,
    decode_value,
    parse_type,
)


def _schema(**fields: str) -> Schema:
    return Schema([Field(name, parse_type(kind)) for name, kind in fields.items()])


def test_decimal_string_decodes_without_float_roundtrip() -> None:
    """`7.25` → Decimal('7.25')；精度不能被 float 途经掉（0.1+0.2 那类）。"""
    assert decode_value("7.25", parse_type("decimal"), field="v") == Decimal("7.25")
    assert decode_value("0.1", parse_type("decimal"), field="v") == Decimal("0.1")


def test_float_and_int_strings_decode() -> None:
    assert decode_value("-3.50", parse_type("float"), field="v") == -3.5
    assert decode_value("42", parse_type("int"), field="v") == 42


def test_native_values_pass_through_unchanged() -> None:
    """已经符合声明类型的值不能被改写：链内部上游算子产出的就是原生值。"""
    assert decode_value(3.5, parse_type("float"), field="v") == 3.5
    assert decode_value(Decimal("1.5"), parse_type("decimal"), field="v") == Decimal("1.5")
    assert decode_value("a1", parse_type("string"), field="id") == "a1"
    assert decode_value(None, parse_type("float"), field="v") is None


def test_temporal_strings_decode() -> None:
    assert decode_value("2026-12-05", parse_type("date"), field="d") == dt.date(2026, 12, 5)
    assert decode_value("2026-12-05T10:00:00+00:00", parse_type("datetime"), field="ts") == dt.datetime(
        2026, 12, 5, 10, 0, tzinfo=dt.timezone.utc
    )


def test_bad_number_text_is_a_type_error() -> None:
    with pytest.raises(TypeSpecError):
        decode_value("abc", parse_type("float"), field="v")


def test_decode_row_keeps_undeclared_fields() -> None:
    schema = _schema(id="string", value="float")
    row = {"id": "a1", "value": "-3.50", "extra": 1}
    assert decode_row(row, schema) == {"id": "a1", "value": -3.5, "extra": 1}
    with pytest.raises(TypeSpecError):
        decode_row(row, schema, unknown="error")


def test_chain_runs_expr_on_canonical_rows() -> None:
    """端到端：`abs($.value)` 在规范行上必须得到数值（缺陷现场就是这个 TypeError）。"""
    schema = _schema(id="string", value="float")
    chain = compile_chain(
        [{"op": "expr", "to": "out", "expr": "abs($.value)", "type": "float"}],
        schema,
    )

    rows = chain.run([{"id": "a1", "value": "-3.50"}, {"id": "a2", "value": "7.25"}])

    assert [row["out"] for row in rows] == [3.5, 7.25]
