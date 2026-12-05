"""数值类 DCG 表达式函数单测（附录 C.1.2 数值段，设计 `:4789-4805`）。

表驱动：每个函数至少覆盖「正常 / 空值或 U / 类型错误」三类。
断言刻意区分 `UNDEFINED` 与 `None`（设计 `:4766` 说明两者不是一回事）：
只有 `$min`/`$max` 的「首候选为 None」按表（`:4804`）返回 `None`。
"""

from __future__ import annotations

from decimal import Decimal

import pytest

import dfc.runtime.operators.exprfuncs.numbers  # noqa: F401  导入即注册
from dfc.runtime.operators import Field, Schema, parse_type
from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.exprfuncs import allowed_funcs, call_function, function_of

#: 本卡负责的 15 个名字（`$abs` 不在其中，见 `test_abs_stays_dfc_simplified`）。
FUNCS = (
    "$formatNumber",
    "$formatBase",
    "$formatInteger",
    "$parseInteger",
    "$indexOf",
    "$number",
    "$floor",
    "$ceil",
    "$round",
    "$sqrt",
    "$power",
    "$sum",
    "$average",
    "$min",
    "$max",
)

U = UNDEFINED

#: (名字, 实参, 期望)。期望里 `U` 表示 `UNDEFINED` 哨兵，`None` 表示真正的空值。
CASES: tuple[tuple[str, list, object], ...] = (
    # ---- $formatNumber (:4789) ----
    ("$formatNumber", [1234.5, "#,##0.00"], "1,234.50"),
    ("$formatNumber", [0.5, "0.00%"], "50.00%"),
    ("$formatNumber", [3, "000"], "003"),
    ("$formatNumber", [-12.3, "0.0"], "-12.3"),
    ("$formatNumber", [1234, "$#,##0"], "$1,234"),
    ("$formatNumber", [12.345, "0.00"], "12.35"),
    # 自定义分隔符时，格式图本身也要用这套分隔符写（XPath 口径）
    ("$formatNumber", [1234.5, "#.##0,00", {"decimal-separator": ",", "grouping-separator": "."}], "1.234,50"),
    ("$formatNumber", [U, "0"], U),
    ("$formatNumber", [None, "0"], U),
    ("$formatNumber", ["12", "0"], U),
    ("$formatNumber", [1.5, "bogus"], U),
    ("$formatNumber", [1.5, 5], U),
    # ---- $formatBase (:4790) ----
    ("$formatBase", [255, 16], "ff"),
    ("$formatBase", [10], "10"),
    ("$formatBase", [-255, 16], "-ff"),
    ("$formatBase", [0, 2], "0"),
    ("$formatBase", [10, 1], U),
    ("$formatBase", [10, 37], U),
    ("$formatBase", [10, 2.5], U),
    ("$formatBase", ["10", 16], U),
    ("$formatBase", [U, 16], U),
    # ---- $formatInteger (:4791) ----
    ("$formatInteger", [42, "0000"], "0042"),
    ("$formatInteger", [27, "a"], "aa"),
    ("$formatInteger", [27, "A"], "AA"),
    ("$formatInteger", [4, "I"], "IV"),
    ("$formatInteger", [42, "w"], "forty-two"),
    ("$formatInteger", [42, "Ww"], "Forty-Two"),
    ("$formatInteger", [0, "I"], U),
    ("$formatInteger", [4000, "I"], U),
    ("$formatInteger", [True, "0"], U),
    ("$formatInteger", [42, "q"], U),
    ("$formatInteger", [42, 5], U),
    # ---- $parseInteger (:4792) ----
    ("$parseInteger", ["0042", "0000"], 42),
    ("$parseInteger", ["IV", "I"], 4),
    ("$parseInteger", ["aa", "a"], 27),
    ("$parseInteger", ["forty-two", "w"], 42),
    ("$parseInteger", ["abc", "0"], U),
    ("$parseInteger", ["12", "q"], U),
    ("$parseInteger", ["0042", "0"], U),
    ("$parseInteger", [12, "0"], U),
    # ---- $indexOf (:4793) ----
    ("$indexOf", ["hello", "ll"], 2),
    ("$indexOf", ["hello", "z"], -1),
    ("$indexOf", ["a1b", 1], 1),
    ("$indexOf", ["", ""], 0),
    ("$indexOf", ["hello", None], U),
    ("$indexOf", [1, "a"], U),
    ("$indexOf", ["hello", U], U),
    # ---- $number (:4795) ----
    ("$number", ["12"], 12),
    ("$number", ["0x1F"], 31),
    ("$number", ["-0b101"], -5),
    ("$number", ["2.5"], 2.5),
    ("$number", [True], 1),
    ("$number", [2.5], 2.5),
    ("$number", ["abc"], U),
    ("$number", [""], U),
    ("$number", [None], U),
    ("$number", [U], U),
    ("$number", [float("inf")], U),
    ("$number", [[]], U),
    # ---- $floor / $ceil (:4797 / :4798) ----
    ("$floor", [2.7], 2),
    ("$floor", [-2.1], -3),
    ("$floor", [-3], -3),
    ("$floor", ["a"], U),
    ("$floor", [True], U),
    ("$floor", [None], U),
    ("$ceil", [2.1], 3),
    ("$ceil", [-2.7], -2),
    ("$ceil", ["a"], U),
    # ---- $round (:4799) ----
    ("$round", [2.5], 2),
    ("$round", [-2.5], -2),
    ("$round", [3.5], 4),
    ("$round", [2.4], 2),
    ("$round", [1234, -2], 1200),
    ("$round", [2.675, 2], 2.67),
    ("$round", [2.5, "x"], U),
    ("$round", [2.5, True], U),
    # ---- $sqrt (:4800) ----
    ("$sqrt", [9], 3.0),
    ("$sqrt", [0], 0.0),
    ("$sqrt", [2.25], 1.5),
    ("$sqrt", [-1], U),
    ("$sqrt", [True], U),
    ("$sqrt", ["9"], U),
    # ---- $power (:4801) ----
    ("$power", [2, 10], 1024),
    ("$power", [2, -1], 0.5),
    ("$power", [9, 0.5], 3.0),
    ("$power", [-8, 0.5], U),
    ("$power", [0, -1], U),
    ("$power", ["2", 2], U),
    # ---- $sum (:4802) ----
    ("$sum", [[]], 0),
    ("$sum", [[1, 2, 3]], 6),
    ("$sum", [[1, U, 2]], 3),
    ("$sum", [5], 5),
    ("$sum", [[U, U]], 0),
    ("$sum", [1.5], 1.5),
    ("$sum", [(1, 2)], 3),
    ("$sum", [U], U),
    # ---- $average (:4803) ----
    ("$average", [[1, 2, 3]], 2.0),
    ("$average", [5], 5.0),
    ("$average", [[1, U, 3]], 2.0),
    ("$average", [[]], U),
    ("$average", [[True]], U),
    ("$average", [[None]], U),
    ("$average", ["a"], U),
    # ---- $min / $max (:4804 / :4805) ----
    ("$min", [[3, 1, 2]], 1),
    ("$min", [[1, "a"]], 1),
    ("$min", [None], None),
    ("$min", [[None, 1]], None),
    ("$min", [[]], U),
    ("$min", [[True, False]], U),
    ("$min", ["abc"], "abc"),
    ("$min", [[{"a": 1}]], U),
    ("$max", [[3, 1, 2]], 3),
    ("$max", [[1, U, 4]], 4),
    ("$max", [["a", "c"]], "c"),
    ("$max", [[]], U),
    ("$max", [[None]], None),
)


def _same(actual: object, expected: object) -> bool:
    if expected is UNDEFINED:
        return actual is UNDEFINED
    if expected is None:
        return actual is None
    return type(actual) is type(expected) and actual == expected


@pytest.mark.parametrize(("name", "args", "expected"), CASES, ids=[f"{c[0]}-{i}" for i, c in enumerate(CASES)])
def test_number_functions(name: str, args: list, expected: object) -> None:
    actual = call_function(name, list(args))
    assert _same(actual, expected), f"{name}{tuple(args)!r} → {actual!r}（期望 {expected!r}）"


@pytest.mark.parametrize(
    ("args", "type_name"),
    (
        ([{"a": 1}], "dict"),  # 对象标量（提升后仍是对象）
        ([[1, {"a": 1}]], "dict"),
        ([None], "NoneType"),  # NULL
        ([[1, None]], "NoneType"),
        ([True], "bool"),  # 布尔不是数（`_is_number` 排除）
        ([[1, False]], "bool"),
        ([["1"]], "str"),  # 数字串不做隐式转换
        ([[1, "a"]], "str"),
    ),
)
def test_sum_rejects_non_addable_elements(args: list, type_name: str) -> None:
    """表 :4802：对象/NULL/布尔等不可加元素抛类型错误，不吞成 U。"""
    with pytest.raises(ExprError) as excinfo:
        call_function("$sum", list(args))
    assert excinfo.value.kind == "type_error"
    assert type_name in excinfo.value.message


def test_sum_keeps_decimal_float_mixture_a_type_error() -> None:
    """各自是数、彼此不可加（Decimal + float）也按类型失败，不静默回 U。"""
    with pytest.raises(ExprError) as excinfo:
        call_function("$sum", [[Decimal("1.5"), 2.5]])
    assert excinfo.value.kind == "type_error"


def test_allowed_funcs_cover_all_numbers() -> None:
    names = set(allowed_funcs())
    assert [name for name in FUNCS if name not in names] == []


def test_abs_stays_dfc_simplified() -> None:
    """`$abs` 是 DFC 简化版（`expr.py:327-334`），本卡不注册 DCG 版（表 :4796 同名不同合同）。"""
    assert function_of("$abs") is None
    assert function_of("abs") is not None
    schema = Schema([Field("n", parse_type("int"))])
    assert Expression("abs(-3)").eval({}, schema) == 3
    assert Expression("abs($.n)").eval({}, schema, lenient=True) is UNDEFINED
    with pytest.raises(ExprError) as excinfo:
        Expression("abs(1, 2)").eval({}, schema)
    assert excinfo.value.kind == "bad_expr"


def test_round_is_bankers_rounding() -> None:
    """表 :4799 指定银行家舍入；与 Python 内置 `round` 逐一对照。"""
    assert call_function("$round", [2.5]) == 2
    assert call_function("$round", [-2.5]) == -2
    for value in (0.5, 1.5, 2.5, 3.5, -0.5, -1.5, -2.5, -3.5):
        assert call_function("$round", [value]) == round(value), value


@pytest.mark.parametrize(
    ("name", "args"),
    (
        ("$formatBase", [1, 2, 3]),
        ("$formatNumber", [1]),
        ("$floor", []),
        ("$indexOf", ["a"]),
        ("$power", [2]),
        ("$sum", [1, 2]),
    ),
)
def test_arity_errors_are_bad_expr(name: str, args: list) -> None:
    with pytest.raises(ExprError) as excinfo:
        call_function(name, list(args))
    assert excinfo.value.kind == "bad_expr"
    assert name in excinfo.value.message


def test_registry_arity_matches_design_table() -> None:
    """个数区间照表：`$formatNumber` 2-3、`$formatBase`/`$round` 1-2、两参函数 2-2。"""
    expected = {
        "$formatNumber": (2, 3),
        "$formatBase": (1, 2),
        "$formatInteger": (2, 2),
        "$parseInteger": (2, 2),
        "$indexOf": (2, 2),
        "$number": (1, 1),
        "$floor": (1, 1),
        "$ceil": (1, 1),
        "$round": (1, 2),
        "$sqrt": (1, 1),
        "$power": (2, 2),
        "$sum": (1, 1),
        "$average": (1, 1),
        "$min": (1, 1),
        "$max": (1, 1),
    }
    assert {name: (function_of(name).min_args, function_of(name).max_args) for name in FUNCS} == expected


def test_aggregates_need_programmatic_arrays() -> None:
    """`$sum`/`$average`/`$min`/`$max` 目前只能经 `call_function` 拿到数组。

    表达式文法没有数组字面量、`dfc.runtime.operators.types.PLATFORM_TYPES` 也只有
    int/float/decimal/string/bool/date/datetime，所以文本表达式喂不出 `A<N>`。
    记录这个可达性边界：数组能力接入后本用例会先失败，提示去掉此断言。
    """
    assert call_function("$sum", [[1, 2, 3]]) == 6
    with pytest.raises(ExprError) as excinfo:
        Expression("$sum([1, 2, 3])").eval({}, Schema([]))
    assert excinfo.value.kind == "bad_expr"
