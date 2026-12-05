"""D-222 / C.2.3.1（设计 `:4992`）：函数字面量文法的验收面。

设计原文要点（逐条对应下面的用例）：

* 语法固定为 `function($v){expr}` 或 `function($v,$i){expr}`；形参从
  `$v/$i/$a/$b` 中取 **1–2 个不重复**名字，绑定只在回调内有效；
* 最多嵌套 **8 层**；不接受声明语句、递归、动态调用目标、调用结果字段访问；
* 表达式相等只用 `==`，单 `=` 是语法错误；
* 回调字面量只能作为受支持高阶函数的对应参数，不可赋值、不可动态调用；
* `$reduce` 非数组 → `U`；无比较器排序允许数值混排，仅不可比较时 `U`；
* 目标比较器**真值表示右项在前**（`f(a,b)` 真即 `b` 排在 `a` 前），
  设计里 `sort(function(a,b){ $gt(b,a) })` 就是降序。

本文件与 `tests/unit/test_expr_grammar.py` 的分工：那边测文法本身（词法/深度/作用域），
这边测设计裁定的**语义后果**——比较器方向、非数组/不可比较的降级、回调位置的编译期校验。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression


class _Field:
    """字段一律可选：缺值走 lenient → UNDEFINED。"""

    optional = True


class _Schema:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = set(names)

    def get(self, name: str) -> _Field | None:
        return _Field() if name in self._names else None


SCHEMA = _Schema(("nums", "items", "obj", "text", "mixed", "cb", "v", "x"))
ROW = {
    "nums": [1, 2, 3],
    "items": [{"id": 1, "score": 30}, {"id": 2, "score": 10}, {"id": 3, "score": 20}],
    "obj": {"a": 1, "b": 2, "c": 3},
    "text": "abc",
    "mixed": [1, "a"],
    "cb": 7,
}


def evaluate(text: str, row: dict | None = None) -> object:
    return Expression(text).eval(dict(ROW if row is None else row), SCHEMA)


def parse_error(text: str) -> ExprError:
    """解析期（`Expression(...)` 构造）就必须拒绝。"""
    with pytest.raises(ExprError) as info:
        Expression(text)
    assert info.value.kind == "bad_expr", info.value
    return info.value


def eval_error(text: str) -> ExprError:
    expr = Expression(text)
    with pytest.raises(ExprError) as info:
        expr.eval(dict(ROW), SCHEMA)
    return info.value


# --------------------------------------------------------------- 语法形态（:4992）


def test_single_param_form() -> None:
    assert evaluate("$map($.nums, function($v) { $v * 2 })") == [2, 4, 6]


def test_two_param_form_second_param_is_index() -> None:
    assert evaluate("$map($.nums, function($v, $i) { $v * 10 + $i })") == [10, 21, 32]


def test_whitespace_around_tokens_is_irrelevant() -> None:
    text = "$map( $.nums , function ( $v , $i ) { $v + $i } )"
    assert evaluate(text) == [1, 3, 5]


@pytest.mark.parametrize("name", ["v", "i", "a", "b"])
def test_each_whitelisted_param_name_is_accepted(name: str) -> None:
    assert evaluate("$map($.nums, function($%s) { $%s })" % (name, name)) == [1, 2, 3]


def test_param_name_outside_whitelist_rejected() -> None:
    # body 写常量，错误必须来自形参声明而不是 body 里的裸 `$z`（见下一个用例）。
    info = parse_error("$map($.nums, function($z) { 1 })")
    assert "$v/$i/$a/$b" in str(info)


def test_bare_dollar_name_in_body_still_c2_3_error() -> None:
    info = parse_error("$map($.nums, function($z) { $z })")
    assert "字段引用要写 $." in str(info)


def test_param_without_dollar_rejected() -> None:
    parse_error("$map($.nums, function(v) { v })")


def test_duplicate_params_rejected() -> None:
    parse_error("$map($.nums, function($v, $v) { $v })")


def test_zero_params_rejected() -> None:
    parse_error("$map($.nums, function() { 1 })")


def test_three_params_rejected() -> None:
    info = parse_error("$map($.nums, function($v, $i, $a) { $v })")
    assert "两个形参" in str(info)


def test_nesting_of_eight_is_accepted() -> None:
    text = "$v"
    for _ in range(8):
        text = "$map($.nums, function($v) { %s })" % text
    expected: object = [1, 2, 3]  # 最内层 $map 的结果
    for _ in range(7):  # 其余 7 层各再包一层
        expected = [expected, expected, expected]
    assert evaluate(text) == expected


def test_nesting_of_nine_is_rejected() -> None:
    text = "$v"
    for _ in range(9):
        text = "$map($.nums, function($v) { %s })" % text
    assert "嵌套超过 8 层" in str(parse_error(text))


# ---------------------------------------------------------- 位置限制（不接受什么）


def test_literal_as_top_level_expression_rejected() -> None:
    info = parse_error("function($v) { $v }")
    assert "只能作为高阶函数的实参" in str(info)


def test_literal_in_arithmetic_position_rejected() -> None:
    parse_error("1 + function($v) { $v }")


def test_literal_directly_in_body_rejected() -> None:
    # body 内部不是实参位置：要再套一层字面量必须经由某个调用的实参进入。
    parse_error("$map($.nums, function($v) { $v + function($i) { $i } })")


def test_literal_cannot_be_invoked_immediately() -> None:
    # 「不可动态调用」：字面量后面不能再接实参列表。
    parse_error("function($v) { $v }($.nums)")


def test_literal_cannot_be_passed_as_data() -> None:
    # 只有高阶函数的对应参数收字面量；普通函数多给一个回调里是 `bad_expr`（个数越界），
    # 不是「悄悄忽略」。
    info = eval_error("$string($.nums, function($v) { $v })")
    assert info.kind == "bad_expr"
    assert "参数" in str(info)


def test_callback_position_requires_literal_not_field() -> None:
    # 表 :4854 / 设计 :4992：回调必须是字面量，编译期拒绝，不能静默降级为 U。
    info = parse_error("$map($.nums, $.cb)")
    assert "必须是函数字面量" in str(info)


@pytest.mark.parametrize(
    "text",
    [
        "$map($.nums, $.cb)",
        "$filter($.nums, $.cb)",
        "$reduce($.nums, $.cb)",
        "$each($.obj, $.cb)",
        "$sift($.obj, $.cb)",
        "$sort($.nums, $.cb)",
        "$single($.nums, $.cb)",
    ],
)
def test_every_higher_order_function_checks_callback_literal(text: str) -> None:
    assert "必须是函数字面量" in str(parse_error(text))


def test_single_equals_rejected_inside_body() -> None:
    info = parse_error("$map($.nums, function($v) { $v = 1 })")
    assert "==" in str(info)


def test_result_field_access_rejected() -> None:
    # 「调用结果字段访问」：`$f(...).x` 不是合法表达式。
    parse_error("$string($.nums).x")


def test_dynamic_call_target_rejected() -> None:
    # 形参不能被当作函数调用：`$v(1)` 在词法层就按 C.2.3 拒绝。
    with pytest.raises(ExprError) as info:
        Expression("$map($.nums, function($v) { $v(1) })")
    assert info.value.kind in ("rejected", "bad_expr"), info.value


# ------------------------------------------------------------ 作用域（:4992 绑定仅在回调内）


def test_param_does_not_leak_into_outer_expression() -> None:
    assert evaluate("$map($.nums, function($v) { $v })") == [1, 2, 3]
    assert evaluate("$.v") is UNDEFINED  # 外层从未声明 v，仍按字段解析
    assert evaluate("$.cb") == 7


def test_param_shadows_same_named_field() -> None:
    # `$.v` 与 `$v` 同名：body 内 `$v` 是形参，`$.v` 仍是字段（缺值 → U）。
    row = dict(ROW, v=99)
    assert evaluate("$map($.nums, function($v) { $v })", row) == [1, 2, 3]
    assert evaluate("$map($.nums, function($v) { $.v })", row) == [99, 99, 99]


def test_inner_literal_can_close_over_outer_params() -> None:
    # 嵌套字面量经由 `$filter` 的实参位置进入，各自独立绑定同名形参。
    got = evaluate("$map($.nums, function($v) { $filter($.nums, function($v) { $v > 1 }) })")
    assert got == [[2, 3], [2, 3], [2, 3]]


# --------------------------------------------------------- $sort 比较器方向（:4992 核心）


def _ids(items: object) -> list[int]:
    return [item["id"] for item in items]  # type: ignore[index]


def test_comparator_truth_means_right_first_descending() -> None:
    # 设计原文的例子：`sort(function(a,b){ $gt(b,a) })` 表示降序。
    got = evaluate("$sort($.items, function($a, $b) { $b.score > $a.score })")
    assert _ids(got) == [1, 3, 2]


def test_comparator_truth_means_right_first_ascending() -> None:
    got = evaluate("$sort($.items, function($a, $b) { $b.score < $a.score })")
    assert _ids(got) == [2, 3, 1]


def test_comparator_is_not_a_three_way_contract() -> None:
    # 只问「右项是否在前」：非严格比较（`<=`）仍得到升序，反方向不再翻转。
    got = evaluate("$sort($.items, function($a, $b) { $b.score <= $a.score })")
    assert _ids(got) == [2, 3, 1]


def test_comparator_does_not_mutate_input_array() -> None:
    row = dict(ROW, nums=[3, 1, 2])
    assert evaluate("$sort($.nums, function($a, $b) { $b < $a })", row) == [1, 2, 3]
    assert row["nums"] == [3, 1, 2]


def test_sort_without_comparator_orders_numbers() -> None:
    assert evaluate("$sort($.nums, function($a, $b) { $b < $a })") == [1, 2, 3]
    assert evaluate("$sort($.mixed)") is UNDEFINED  # 1 与 "a" 不可比较 → U


def test_sort_comparator_comparison_error_propagates() -> None:
    # C.4.4：表达式比较在不可比较时是 `bad_expr`（不是 Python `TypeError`），
    # 所以表 :4833 的「TypeError → U」这一支对比较器 body 不适用，错误照常传播。
    info = eval_error("$sort($.mixed, function($a, $b) { $a < $b })")
    assert info.kind == "bad_expr"
    assert "不能比较" in str(info)


# ------------------------------------------------- $reduce 非数组 / 参数个数（:4992）


def test_reduce_accepts_array_without_initial() -> None:
    assert evaluate("$reduce($.nums, function($a, $v) { $a + $v })") == 6


def test_reduce_accepts_initial_value() -> None:
    assert evaluate("$reduce($.nums, function($a, $v) { $a + $v }, 100)") == 106


@pytest.mark.parametrize("target", ["$.text", "$.obj", "$.x"])
def test_reduce_non_array_returns_u(target: str) -> None:
    assert evaluate("$reduce(%s, function($a, $v) { $a }, 0)" % target) is UNDEFINED


def test_arity_is_checked_before_any_callback_runs() -> None:
    # 解析层不校验个数（`Expression.fields` 需要在没有取值时就枚举字段），
    # 但求值入口一律 `bad_expr`，绝不静默返回 `U`。
    assert Expression("$map($.nums)").fields == ["nums"]
    info = eval_error("$map($.nums)")
    assert info.kind == "bad_expr"
    assert "需要 2 个参数" in str(info)


# ------------------------------------------------------------- 字符串输入按码点拆（:4992）


def test_map_over_string_visits_code_points() -> None:
    assert evaluate("$map($.text, function($v) { $v })") == ["a", "b", "c"]


def test_filter_over_string_keeps_code_points() -> None:
    assert evaluate("$filter($.text, function($v) { $v == 'a' })") == ["a"]
