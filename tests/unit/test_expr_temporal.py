"""`$fromMillis` / `$toMillis` 的表驱动测试（架构设计 C.1.2 `:4823-4824`）。

对照表原文：

- `:4823` 「仅 1—2 参，无时区参数；省略/`None` 格式为 UTC 毫秒 ISO 串；无效日期/
  格式/布尔 → `U`」
- `:4824` 「仅一参 ISO 8601；无时区按 UTC，秒小数截为毫秒；类型/解析失败 → `U`」

`UNDEFINED` 是表达式层的哨兵 `U`，与 `None` 不同：表里 `None` 是「省略格式」，
`U` 是「求值不出来」。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.exprfuncs import allowed_funcs, call_function, function_of, is_deterministic

FIELDS = ("n", "s", "u", "flag", "big", "none", "arr", "obj")


class _Field:
    """伪 schema 的字段：`optional` 让缺值走 `UNDEFINED` 而不是 reference_error。"""

    optional = True


class _Schema:
    def get(self, name):
        return _Field() if name in FIELDS else None


SCHEMA = _Schema()


def evaluate(text: str, row: dict | None = None, **kwargs):
    kwargs.setdefault("lenient", False)
    return Expression(text).eval(dict(row or {}), SCHEMA, **kwargs)


def _assert(value, expected):
    if expected is UNDEFINED:
        assert value is UNDEFINED, f"期望 U，实际 {value!r}"
        return
    assert value is not UNDEFINED, f"期望 {expected!r}，实际 U"
    assert value == expected, f"期望 {expected!r}，实际 {value!r}"
    assert type(value) is type(expected), f"类型不符：{type(value)} vs {type(expected)}"


#: (id, 表达式, 行数据, 期望值)。`UNDEFINED` 表示表里的 `U`。
CASES = [
    # --- $fromMillis：省略格式 → UTC 毫秒 ISO 串 -------------------------------
    ("fromMillis-epoch", "$fromMillis(0)", {}, "1970-01-01T00:00:00.000Z"),
    ("fromMillis-sample", "$fromMillis(1700000000123)", {}, "2023-11-14T22:13:20.123Z"),
    ("fromMillis-negative", "$fromMillis(-1)", {}, "1969-12-31T23:59:59.999Z"),
    ("fromMillis-null-picture", "$fromMillis(1700000000123, null)", {}, "2023-11-14T22:13:20.123Z"),
    ("fromMillis-field", "$fromMillis($.n)", {"n": 86400000}, "1970-01-02T00:00:00.000Z"),
    # --- $fromMillis：越界 / 类型错 → U --------------------------------------
    ("fromMillis-undef", "$fromMillis($.u)", {}, UNDEFINED),
    ("fromMillis-bool", "$fromMillis(true)", {}, UNDEFINED),
    ("fromMillis-string", '$fromMillis("1700000000123")', {}, UNDEFINED),
    ("fromMillis-overflow", "$fromMillis(999999999999999999999)", {}, UNDEFINED),
    ("fromMillis-picture-nonstring", "$fromMillis(0, 5)", {}, UNDEFINED),
    # --- $fromMillis：picture（十进制整数子集） ------------------------------
    (
        "fromMillis-picture-full",
        '$fromMillis(1700000000123, "[Y0001]-[M01]-[D01] [H01]:[m01]:[s01].[f001]")',
        {},
        "2023-11-14 22:13:20.123",
    ),
    (
        "fromMillis-picture-minute-zone",
        '$fromMillis(1700000000123, "[Y0001]-[M01]-[D01]T[H01]:[m01]:[s01][Z01:01t]")',
        {},
        "2023-11-14T22:13:20Z",
    ),
    ("fromMillis-picture-zone", '$fromMillis(0, "[Z01:01]")', {}, "+00:00"),
    ("fromMillis-picture-zone-gmt", '$fromMillis(0, "[z01:01]")', {}, "GMT+00:00"),
    ("fromMillis-picture-date-only", '$fromMillis(0, "[M01]/[D01]/[Y0001]")', {}, "01/01/1970"),
    ("fromMillis-picture-hour12", '$fromMillis(0, "[h01]")', {}, "12"),
    ("fromMillis-picture-no-picture-default", '$fromMillis(0, "[Y]-[M]-[D]")', {}, "1970-01-01"),
    ("fromMillis-picture-escaped", '$fromMillis(0, "[[[Y0001]]]")', {}, "[1970]"),
    ("fromMillis-picture-literal-only", '$fromMillis(0, "hello")', {}, "hello"),
    # --- $fromMillis：非法 picture → U（表「无效格式 → U」）------------------
    ("fromMillis-picture-unclosed", '$fromMillis(0, "[Y0001")', {}, UNDEFINED),
    ("fromMillis-picture-name-month", '$fromMillis(0, "[MNn]")', {}, UNDEFINED),
    ("fromMillis-picture-roman", '$fromMillis(0, "[Y0001a]")', {}, UNDEFINED),
    ("fromMillis-picture-empty-marker", '$fromMillis(0, "[]")', {}, UNDEFINED),
    ("fromMillis-picture-no-digits", '$fromMillis(0, "[Y-]")', {}, UNDEFINED),
    # --- $toMillis ------------------------------------------------------------
    ("toMillis-z", '$toMillis("2024-01-02T03:04:05.678Z")', {}, 1704164645678),
    ("toMillis-no-zone-is-utc", '$toMillis("2024-01-02T03:04:05.678")', {}, 1704164645678),
    ("toMillis-date-only", '$toMillis("2024-01-02")', {}, 1704153600000),
    ("toMillis-space-separated", '$toMillis("2024-01-02 03:04:05")', {}, 1704164645000),
    ("toMillis-positive-offset", '$toMillis("2024-01-02T03:04:05+05:30")', {}, 1704144845000),
    ("toMillis-positive-offset-compact", '$toMillis("2024-01-02T03:04:05+0530")', {}, 1704144845000),
    ("toMillis-negative-offset", '$toMillis("2024-01-02T03:04:05-0800")', {}, 1704193445000),
    # 表 `:4824`「秒小数截为毫秒」：多余的位数丢掉，不四舍五入。
    ("toMillis-fraction-truncated", '$toMillis("2024-01-02T03:04:05.6789Z")', {}, 1704164645678),
    ("toMillis-fraction-padded", '$toMillis("2024-01-02T03:04:05.6Z")', {}, 1704164645600),
    ("toMillis-padded-space", '$toMillis("  2024-01-02T03:04:05Z  ")', {}, 1704164645000),
    ("toMillis-epoch", '$toMillis("1970-01-01T00:00:00.000Z")', {}, 0),
    ("toMillis-before-epoch", '$toMillis("1969-12-31T23:59:59.500Z")', {}, -500),
    ("toMillis-roundtrip", '$toMillis($fromMillis(1700000000123))', {}, 1700000000123),
    (
        "toMillis-offset-roundtrip",
        '$fromMillis($toMillis("2024-01-02T03:04:05.678+05:30"))',
        {},
        "2024-01-01T21:34:05.678Z",
    ),
    # --- $toMillis：类型 / 解析失败 → U -------------------------------------
    ("toMillis-undef", "$toMillis($.u)", {}, UNDEFINED),
    ("toMillis-int", "$toMillis(1700000000123)", {}, UNDEFINED),
    ("toMillis-none", "$toMillis(null)", {}, UNDEFINED),
    ("toMillis-garbage", '$toMillis("2024-01-02T")', {}, UNDEFINED),
    ("toMillis-bad-month", '$toMillis("2024-13-01")', {}, UNDEFINED),
    ("toMillis-bad-day", '$toMillis("2024-02-30")', {}, UNDEFINED),
    ("toMillis-leap-second", '$toMillis("2024-01-02T03:04:60Z")', {}, UNDEFINED),
    ("toMillis-not-iso", '$toMillis("02/01/2024")', {}, UNDEFINED),
]


@pytest.mark.parametrize("case_id,text,row,expected", CASES, ids=[case[0] for case in CASES])
def test_temporal_table(case_id, text, row, expected):
    _assert(evaluate(text, row), expected)


def test_temporal_functions_are_deterministic_and_registered():
    for name in ("$fromMillis", "$toMillis"):
        assert name in allowed_funcs()
        assert is_deterministic(name) is True
        assert function_of(name) is not None
    assert function_of("$fromMillis").min_args == 1
    assert function_of("$fromMillis").max_args == 2
    assert function_of("$toMillis").min_args == 1
    assert function_of("$toMillis").max_args == 1


@pytest.mark.parametrize(
    "text",
    ["$fromMillis()", "$fromMillis(1, 2, 3)", "$toMillis()", "$toMillis(1, 2)"],
)
def test_temporal_arity_errors_are_bad_expr(text):
    with pytest.raises(ExprError) as caught:
        evaluate(text)
    assert caught.value.kind == "bad_expr"


def test_temporal_direct_call_matches_expression():
    assert call_function("$fromMillis", [0]) == "1970-01-01T00:00:00.000Z"
    assert call_function("$toMillis", ["1970-01-01T00:00:00.000Z"]) == 0
    # 直接调用时 `U` 由注册表统一传播 / 由实现自己判定。
    assert call_function("$fromMillis", [UNDEFINED]) is UNDEFINED
    assert call_function("$toMillis", [UNDEFINED]) is UNDEFINED


def test_temporal_missing_field_is_undefined_not_error():
    # `optional` 字段缺值 → `U`，时间函数应继续返回 `U`（不抛 reference_error）。
    assert evaluate("$fromMillis($.n)") is UNDEFINED
    assert evaluate("$toMillis($.s)") is UNDEFINED
