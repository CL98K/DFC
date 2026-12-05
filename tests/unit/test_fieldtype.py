"""算子入出参类型闭集的纯函数口径（接口契约 `docs/design/接口契约.md:995`）。

覆盖四件事，都不连库：
① `parse_type` 只接受 C.4 七标量 + 完整结构 list/object，裸结构、DCG 名、任意类名一律拒，
   嵌套声明（`list<decimal(18,2)>`、`object<a:list<int>>`）按栈配对解析；
② `type_text` 把合法声明规范化成冻结文本（`DECIMAL( 18 , 2 )` → `decimal(18,2)`）；
③ `canonical_value` 按类型严格校验取值（整数不长浮点、布尔不收字符串、decimal 补足声明小数位、
   datetime 走平台 codec 的 UTC/微秒口径）；
④ `option_key` 按规范值去重（decimal 的 `1.5` 与 `1.50` 同键），`option_size` 用紧凑 JSON 字节数。
"""

from __future__ import annotations

import datetime as dt
import json

import pytest

from dfc.common import codec, fieldtype


# --------------------------------------------------------------------------- #
# parse_type / type_text
# --------------------------------------------------------------------------- #
LEGAL = {
    "int": "int",
    "float": "float",
    "bool": "bool",
    "date": "date",
    "datetime": "datetime",
    "decimal(18,2)": "decimal(18,2)",
    "DECIMAL( 18 , 2 )": "decimal(18,2)",
    "string(64)": "string(64)",
    "list<int>": "list<int>",
    "list<string(8)>": "list<string(8)>",
    "list<decimal(18,2)>": "list<decimal(18,2)>",
    "object<a:int,b:float>": "object<a:int,b:float>",
    "object<a:list<int>>": "object<a:list<int>>",
}


@pytest.mark.parametrize(("raw", "expected"), sorted(LEGAL.items()))
def test_parse_type_accepts_closed_set(raw, expected):
    assert fieldtype.type_text(fieldtype.parse_type(raw)) == expected


ILLEGAL = [
    "",
    "any",
    "int64",
    "float64",
    "str",
    "Decimal128",
    "list",
    "object",
    "list<int",
    "list<int)",
    "object<a>",
    "object<a:int>>",
    "decimal(0,2)",
    "decimal(2,3)",
    "decimal(18)",
    "string(0)",
    "float(10)",
    "object<a:int,a:float>",
]


@pytest.mark.parametrize("raw", ILLEGAL)
def test_parse_type_rejects_outside_closed_set(raw):
    with pytest.raises(fieldtype.TypeSpecError):
        fieldtype.parse_type(raw)


def test_type_helpers_split_scalar_and_structure():
    assert fieldtype.is_structural(fieldtype.parse_type("list<int>")) is True
    assert fieldtype.is_structural(fieldtype.parse_type("object<a:int>")) is True
    assert fieldtype.is_structural(fieldtype.parse_type("decimal(18,2)")) is False
    assert "整数" in fieldtype.type_label(fieldtype.parse_type("int"))


# --------------------------------------------------------------------------- #
# canonical_value / value_problem
# --------------------------------------------------------------------------- #
def _canonical(type_text, value):
    return fieldtype.canonical_value(fieldtype.parse_type(type_text), value)


def test_canonical_value_scalars():
    assert _canonical("int", 7) == 7
    assert _canonical("float", 1) == 1.0
    assert _canonical("decimal(18,2)", "1.50") == "1.50"
    assert _canonical("decimal(18,2)", "1.5") == "1.50"
    assert _canonical("decimal(18,2)", "001.5") == "1.50"
    assert _canonical("decimal(6,0)", "12") == "12"
    assert _canonical("string(3)", "CNY") == "CNY"
    assert _canonical("bool", False) is False
    assert _canonical("date", "2026-12-03") == "2026-12-03"
    assert _canonical("list<int>", [1, 2]) == [1, 2]
    assert _canonical("object<a:int>", {"a": 1}) == {"a": 1}
    assert _canonical("object<a:list<int>>", {"a": [1]}) == {"a": [1]}


def test_canonical_value_datetime_follows_platform_codec():
    # 平台 codec 的写出面与 `dfc-temporal-v1` 统一：`T` 分隔、固定 6 位微秒；
    # 带偏移的是瞬时值（归一到 UTC 写 `Z`），无偏移的是墙时（不平移，见台账 §3.1 第 53 条）
    assert _canonical("datetime", "2026-12-03 08:00:00.5") == "2026-12-03T08:00:00.500000"
    assert _canonical("datetime", "2026-12-03T08:00:00") == "2026-12-03T08:00:00.000000"
    assert (
        _canonical("datetime", "2026-12-03T08:00:00+08:00")
        == "2026-12-03T00:00:00.000000Z"
    )
    # 旧冻结文本照样能读入（接受面宽松），但写出即规范形态，不回写旧值
    assert _canonical("datetime", "2026-12-03 08:00:00+00:00") == "2026-12-03T08:00:00.000000Z"
    assert _canonical("datetime", "2026-12-03 08:00:00.500000") == (
        codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 500000))
    )


@pytest.mark.parametrize(
    ("type_text", "value"),
    [
        ("int", "1"),
        ("int", True),
        ("int", 2**63),
        ("float", True),
        ("float", float("nan")),
        ("decimal(18,2)", "1.005"),
        ("decimal(18,2)", float("inf")),
        ("decimal(18,2)", 123456789012345678),
        ("string(3)", "CNYX"),
        ("string(3)", 3),
        ("bool", "true"),
        ("date", "2026-12-03T00:00:00"),
        ("datetime", "2026-12-03 8:00:00"),
        ("datetime", 12),
        ("list<int>", [1, "2"]),
        ("object<a:int>", {"a": 1, "b": 2}),
        ("object<a:int>", [1]),
    ],
)
def test_canonical_value_rejects(type_text, value):
    with pytest.raises(fieldtype.TypeSpecError):
        _canonical(type_text, value)


def test_list_and_object_nullable_go_through_value_problem():
    assert fieldtype.value_problem(fieldtype.parse_type("list<int>"), [1, 2], nullable=True) is None
    assert fieldtype.value_problem(fieldtype.parse_type("list<int>"), [1, 2], nullable=False) is None
    assert fieldtype.value_problem(fieldtype.parse_type("list<int>"), None, nullable=True) is None
    assert fieldtype.value_problem(fieldtype.parse_type("list<int>"), None, nullable=False)


def test_value_problem_only_allows_explicit_null_for_nullable():
    desc = fieldtype.parse_type("string(3)")
    assert fieldtype.value_problem(desc, None, nullable=True) is None
    assert "不能是空值" in fieldtype.value_problem(desc, None, nullable=False)
    assert fieldtype.value_problem(desc, "CNY", nullable=False) is None
    assert fieldtype.value_problem(desc, "CNY", nullable=True) is None


# --------------------------------------------------------------------------- #
# option_key / option_size
# --------------------------------------------------------------------------- #
def test_option_key_dedupes_by_canonical_value():
    desc = fieldtype.parse_type("decimal(18,2)")
    assert fieldtype.option_key(desc, "1.5") == fieldtype.option_key(desc, "1.50")


def test_option_key_distinguishes_types():
    assert fieldtype.option_key(fieldtype.parse_type("int"), 1) != fieldtype.option_key(
        fieldtype.parse_type("string(3)"), "1"
    )
    assert fieldtype.option_key(fieldtype.parse_type("float"), 1) == fieldtype.option_key(
        fieldtype.parse_type("float"), 1.0
    )


def test_option_size_uses_compact_json_bytes():
    assert fieldtype.option_size("CNY") == len('"CNY"')
    assert fieldtype.option_size({"a": 1, "b": [1, 2]}) == len(
        json.dumps({"a": 1, "b": [1, 2]}, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )
    assert fieldtype.option_size("中" * 3000) > fieldtype.MAX_OPTION_BYTES


def test_max_limits_are_the_contract_numbers():
    assert fieldtype.MAX_OPTIONS == 200
    assert fieldtype.MAX_OPTION_BYTES == 8 * 1024
    assert fieldtype.MAX_OPTION_LABEL == 128
