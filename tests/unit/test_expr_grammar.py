"""函数字面量语法（task-144 / B6）：`function($v) { ... }` 与 `function($v, $i) { ... }`。

语法由本批次定死，不随实现漂移：
* 形参必须带 `$` 前缀，名字只允许 `$v`/`$i`/`$a`/`$b`（`FUNC_PARAMS`）；
* 一或两个形参：`$v` 绑元素、`$i` 绑下标；`$reduce` 的双参是 `(acc, value)`、
  `$sort` 是 `(left, right)`，都由调用方按位置传，语法层不区分；
* body 是任意已支持表达式，可嵌套，**深度上限** `MAX_FUNC_DEPTH`；
* 字面量只能出现在函数调用的实参位置，参数名非法/重复/个数越界/深度超限/位置非法
  一律 `ExprError(kind="bad_expr")`，不自造错误码。

作用域：调用时新建子作用域绑形参，不写回 `row`；形参名在 body 内**遮蔽**同名字段
（`$v` 与 `$.v` 在 body 里是同一个名字，这是形参作用域的唯一可观察后果）。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import (
    FUNC_PARAMS,
    MAX_FUNC_DEPTH,
    UNDEFINED,
    ExprError,
    Expression,
)


class _Field:
    """所有字段都声明为可选：缺值走 lenient → UNDEFINED。"""

    optional = True


class _Schema:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = set(names)

    def get(self, name: str) -> _Field | None:
        return _Field() if name in self._names else None


SCHEMA = _Schema(("nums", "items", "obj", "v", "x"))
ROW = {
    "nums": [1, 2, 3],
    "items": [{"id": 1, "score": 30}, {"id": 2, "score": 10}],
    "obj": {"a": 1, "b": 2},
    "v": 99,
}


def evaluate(text: str, row: dict | None = None) -> object:
    return Expression(text).eval(dict(ROW if row is None else row), SCHEMA)


def bad_expr(text: str) -> ExprError:
    """解析期（`Expression(...)` 构造）就必须拒绝的写法。"""
    with pytest.raises(ExprError) as info:
        Expression(text)
    assert info.value.kind == "bad_expr", info.value
    return info.value


def nested(depth: int) -> str:
    """把 `depth` 个函数字面量套起来，最内层返回元素本身。"""
    text = "$v"
    for _ in range(depth):
        text = "$map($.nums, function($v) { %s })" % text
    return text


# ---- 正常语法 ------------------------------------------------------------


def test_single_param_binds_element() -> None:
    assert evaluate("$map($.nums, function($v) { $v * 2 })") == [2, 4, 6]


def test_two_params_bind_element_and_index() -> None:
    assert evaluate("$map($.nums, function($v, $i) { $v * 10 + $i })") == [10, 21, 32]


def test_two_params_bind_left_and_right() -> None:
    # `$sort` 的双参：真值表示「右项应在前」（C.2.3.1），所以 `<` 得到降序。
    got = evaluate("$sort($.items, function($a, $b) { $a.score < $b.score })")
    assert [item["id"] for item in got] == [1, 2]


def test_body_may_be_arbitrary_expression() -> None:
    text = "$map($.items, function($v) { $v.id * 2 + $v.score })"
    assert evaluate(text) == [32, 14]


def test_body_may_contain_nested_call() -> None:
    text = "$map($.nums, function($v) { $string($v) })"
    assert evaluate(text) == ["1", "2", "3"]


def test_newlines_and_spaces_are_allowed() -> None:
    text = """$map($.nums,
        function($v) {
            $v + 1
        })"""
    assert evaluate(text) == [2, 3, 4]


@pytest.mark.parametrize("name", FUNC_PARAMS)
def test_every_allowed_param_name_parses(name: str) -> None:
    text = "$map($.nums, function($%s) { $%s })" % (name, name)
    assert evaluate(text) == [1, 2, 3]


def test_param_shadows_same_named_field() -> None:
    # `row["v"]` 是 99；body 里 `$v` 指形参，`$.v` 仍指字段（C.2.3.1：绑定与字段访问
    # 由点号区分，否则形参会静默遮住同名字段）。
    assert evaluate("$map($.nums, function($v) { $v })") == [1, 2, 3]
    assert evaluate("$map($.nums, function($v) { $.v })") == [99, 99, 99]


def test_params_do_not_leak_into_outer_scope() -> None:
    text = "$map($.v, function($v) { $v + 1 })"
    assert evaluate(text) == [100]
    # 字面量之外 `$.v` 仍是字段值，没有被闭包写过。
    assert evaluate("$.v") == 99


def test_fields_exclude_bound_params() -> None:
    fields = Expression("$map($.items, function($v) { $v.id + $.nums[0] })").fields
    assert fields == ["items", "nums"]


def test_nested_literals_up_to_limit() -> None:
    evaluate(nested(MAX_FUNC_DEPTH))  # 恰好到上限：合法
    evaluate(nested(1))


# ---- 解析期拒绝 ----------------------------------------------------------


def test_nesting_beyond_limit_rejected() -> None:
    error = bad_expr(nested(MAX_FUNC_DEPTH + 1))
    assert "嵌套" in error.message


def test_top_level_literal_rejected() -> None:
    error = bad_expr("function($v) { $v }")
    assert "实参" in error.message


def test_literal_in_arithmetic_rejected() -> None:
    bad_expr("1 + function($v) { $v }")


def test_literal_inside_literal_body_is_not_top_level() -> None:
    # body 内部也是表达式位置，但 `function(...)` 只能做高阶函数的实参：
    # 直接放在 `+` 右边仍应被拒。
    bad_expr("$map($.nums, function($v) { $v + function($i) { $i } })")


def test_unknown_param_name_rejected() -> None:
    error = bad_expr("$map($.nums, function($z) { $v })")
    assert "$v/$i/$a/$b" in error.message


def test_bare_dollar_in_body_still_c2_3_error() -> None:
    # body 里的 `$name` 不是形参，仍按 C.2.3 在词法层拒（不让它悄悄变成字段路径）。
    error = bad_expr("$map($.nums, function($v) { $z })")
    assert "字段引用要写 $.z" in error.message


def test_duplicate_param_rejected() -> None:
    error = bad_expr("$map($.nums, function($v, $v) { $v })")
    assert "重复" in error.message


def test_zero_param_rejected() -> None:
    error = bad_expr("$map($.nums, function() { 1 })")
    assert "至少要声明一个形参" in error.message


def test_three_params_rejected() -> None:
    error = bad_expr("$map($.nums, function($v, $i, $a) { $v })")
    assert "最多两个形参" in error.message


def test_missing_brace_rejected() -> None:
    bad_expr("$map($.nums, function($v) { $v }")


def test_empty_body_rejected() -> None:
    error = bad_expr("$map($.nums, function($v) { })")
    assert "body 不能为空" in error.message


@pytest.mark.parametrize("name", ["$map", "$filter", "$reduce", "$each", "$sift", "$sort", "$single"])
def test_callback_position_requires_literal(name: str) -> None:
    # 表 :4854「B 类回调必须写函数字面量，否则编译拒绝」：解析期就报错。
    error = bad_expr(f"{name}($.nums, $.x)")
    assert "函数字面量" in error.message


def test_sort_comparator_may_be_omitted() -> None:
    assert evaluate("$sort($.nums)") == [1, 2, 3]


def test_reduce_initial_may_follow_literal() -> None:
    assert evaluate("$reduce($.nums, function($a, $v) { $a + $v }, 100)") == 106


def test_callback_error_in_body_propagates() -> None:
    # 回调体内的字段引用错按表传播，不被高阶函数吞掉。
    with pytest.raises(ExprError) as info:
        evaluate("$map($.items, function($v) { $.missing })")
    assert info.value.kind == "reference_error"


def test_undefined_body_result_is_skipped() -> None:
    assert evaluate("$map($.items, function($v) { $v.id })") == [1, 2]
    # 键不存在 → `U` → helper 路径跳过（表 :4844「helper 跳过回调 U」）。
    assert evaluate("$map($.items, function($v) { $v.missing })") == []
