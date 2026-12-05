"""DCG 表达式函数：数组 / 对象 / 类型类 16 项（task-82 / B3）。

语义权威是 `docs/design/数织云DFC架构设计.md` 附录 C.1.2（:4794-4822）；本文件只验证
`dfc/runtime/operators/exprfuncs/collections.py` 是否照表实现，不引入新语义。

每个函数至少三例（正常 / 空值或 `U` / 类型错误），表驱动；另有 5 条专项：
① `$distinct([True, 1])` 保留两项 ② `$exists(None)` 为真 ③ `$type(None) == "null"`
④ `allowed_funcs()` 含这 16 个名字 ⑤ `$single` 多项 → `U`、单项 → 单值。
"""

from __future__ import annotations

import re
from typing import Any

import pytest

from dfc.runtime.operators.expr import UNDEFINED, ExprError
from dfc.runtime.operators.exprfuncs import allowed_funcs, call_function, function_of


def call(name: str, *args: Any) -> Any:
    """走注册表调用（不直接摸函数对象），确保接线与 `FunctionSpec` 一起被验证。"""
    return call_function(name, list(args))


def check(actual: Any, expected: Any) -> None:
    """比较结果：`U` 按哨兵身份判，其余按值 + 类型判（防 `True`/`1` 混淆）。"""
    if expected is UNDEFINED:
        assert actual is UNDEFINED, f"期望 U，实得 {actual!r}"
        return
    assert actual is not UNDEFINED, f"期望 {expected!r}，实得 U"
    assert actual == expected, f"期望 {expected!r}，实得 {actual!r}"
    assert type(actual) is type(expected), f"类型不符：{type(actual)} vs {type(expected)}"


#: 表驱动用例：(函数名, 实参, 期望)。分组注释标出每个函数的三类例子。
CASES: list[tuple[str, tuple[Any, ...], Any]] = [
    # ---------------------------------------------------------- $match
    # 正常：全局匹配，每项含 match/start/groups。
    (
        "$match",
        ("a1b22", r"[0-9]+"),
        [
            {"match": "1", "start": 1, "groups": []},
            {"match": "22", "start": 3, "groups": []},
        ],
    ),
    # 正常：捕获组（未参与的组为 None）。
    (
        "$match",
        ("ab12cd34", r"([a-z]+)([0-9]+)"),
        [
            {"match": "ab12", "start": 0, "groups": ["ab", "12"]},
            {"match": "cd34", "start": 4, "groups": ["cd", "34"]},
        ],
    ),
    # 正常：limit 截断（只取前 N 项）。
    ("$match", ("a1b2c3", r"[0-9]", 2), [
        {"match": "1", "start": 1, "groups": []},
        {"match": "2", "start": 3, "groups": []},
    ]),
    # 正常：字面量标志用内联写法 `(?i)`；`limit` 省略与显式传 `U` 等价（U = 不限）。
    (
        "$match",
        ("aB", r"(?i)ab"),
        [{"match": "aB", "start": 0, "groups": []}],
    ),
    ("$match", ("a1b2", r"[0-9]", UNDEFINED), [
        {"match": "1", "start": 1, "groups": []},
        {"match": "2", "start": 3, "groups": []},
    ]),
    # 空/U：无匹配 → U。
    ("$match", ("abc", r"[0-9]"), UNDEFINED),
    # 类型错误：string 非 str → U；pattern 非 str → U。
    ("$match", (None, r"[0-9]"), UNDEFINED),
    ("$match", ("abc", 123), UNDEFINED),
    # 类型错误：limit 布尔 / 0 / 负数 / 非数 → U。
    ("$match", ("a1", r"[0-9]", True), UNDEFINED),
    ("$match", ("a1", r"[0-9]", 0), UNDEFINED),
    ("$match", ("a1", r"[0-9]", -1), UNDEFINED),
    # 非法模式 → U。
    ("$match", ("abc", "("), UNDEFINED),
    # 前端已编译的字面量（`re.Pattern`）直接使用，不再 `re.compile`。
    ("$match", ("aB", re.compile(r"(?i)ab")),
     [{"match": "aB", "start": 0, "groups": []}]),
    # ---------------------------------------------------------- $boolean
    ("$boolean", ("x",), True),          # 正常：非空串为真
    ("$boolean", ("",), False),          # 空串为假
    ("$boolean", ([],), False),          # 空数组为假
    ("$boolean", (0,), False),           # 0 为假
    ("$boolean", (None,), False),        # None 为假（不是 U）
    ("$boolean", (UNDEFINED,), UNDEFINED),  # U → U
    # ---------------------------------------------------------- $not
    ("$not", (True,), False),            # 正常
    ("$not", (None,), True),             # None 取反得真
    ("$not", (UNDEFINED,), UNDEFINED),   # U → U
    ("$not", ([],), True),               # 空数组为假 → 取反真
    # ---------------------------------------------------------- $exists
    ("$exists", (None,), True),          # None 也算存在
    ("$exists", ([],), True),            # 空数组也算存在
    ("$exists", (UNDEFINED,), False),    # 只有 U 为假
    ("$exists", (0,), True),
    # ---------------------------------------------------------- $type
    ("$type", ("a",), "string"),
    ("$type", (1,), "number"),
    ("$type", (1.5,), "number"),
    ("$type", (True,), "boolean"),       # bool 先于 number（bool 是 int 子类）
    ("$type", (None,), "null"),
    ("$type", ([1],), "array"),
    ("$type", ((1,),), "array"),         # 元组按 array
    ("$type", ({"a": 1},), "object"),
    ("$type", (UNDEFINED,), UNDEFINED),  # U → U
    # ---------------------------------------------------------- $count
    ("$count", ([1, 2, 3],), 3),         # 数组计长度
    ("$count", ([],), 0),                # 空数组为 0
    ("$count", (None,), 1),              # 其他已定义值计 1（含 None）
    ("$count", ("abc",), 1),             # 字符串计 1（不是字符数）
    ("$count", (UNDEFINED,), UNDEFINED),
    # ---------------------------------------------------------- $append
    ("$append", ([1], [2, 3]), [1, 2, 3]),        # 正常拼接
    ("$append", (UNDEFINED, [1]), [1]),           # U 当空序列
    ("$append", ([1], UNDEFINED), [1]),
    ("$append", (UNDEFINED, UNDEFINED), []),      # 双 U → 空数组
    ("$append", ("ab", [1]), ["a", "b", 1]),      # 字符串按字符提升
    ("$append", ({"x": 1}, [2]), ["x", 2]),       # 对象按键提升
    # ---------------------------------------------------------- $distinct
    ("$distinct", ([1, 1, 2],), [1, 2]),          # 保序去重
    ("$distinct", ([],), []),                     # 空数组 → 空数组
    ("$distinct", ("abc",), "abc"),               # 非数组原样返回
    ("$distinct", (None,), None),                 # None 原样（不是 U）
    # U 与任何值（含另一个 U）都不相等（DCG `_eq`），所以两个 U 都保留。
    ("$distinct", ([UNDEFINED, 1, UNDEFINED],), [UNDEFINED, 1, UNDEFINED]),
    ("$distinct", ([1, 1.0],), [1]),              # 数值 1 == 1.0 视为相等
    # ---------------------------------------------------------- $reverse
    ("$reverse", ([1, 2, 3],), [3, 2, 1]),        # 正常逆序
    ("$reverse", ([],), []),                      # 空数组 → 空数组
    ("$reverse", (None,), [None]),                # 已定义标量（含 None）包成单元素数组
    ("$reverse", ("ab",), ["ab"]),                # 字符串是单元素，不逐字符反转
    ("$reverse", (UNDEFINED,), UNDEFINED),        # U → U
    # ---------------------------------------------------------- $merge
    ("$merge", ([{"a": 1}, {"b": 2}],), {"a": 1, "b": 2}),   # 合并
    ("$merge", ([{"a": 1}, {"a": 2}],), {"a": 2}),           # 后键覆盖前键
    ("$merge", ({"a": 1},), {"a": 1}),                       # 单对象提升成 (obj,)
    ("$merge", ([],), {}),                                    # 空数组 → 空对象
    ("$merge", ([{"a": 1}, UNDEFINED],), {"a": 1}),          # 跳过 U 元素
    ("$merge", ([{"a": 1}, None],), UNDEFINED),              # 非对象元素 → U
    ("$merge", ("ab",), UNDEFINED),                          # 标量非对象 → U
    # ---------------------------------------------------------- $keys
    ("$keys", ({"a": 1, "b": 2},), ["a", "b"]),   # 对象取键
    ("$keys", ([{"a": 1}, {"b": 2}, {"a": 3}],), ["a", "b"]),  # 数组递归收集 + 去重
    ("$keys", ({},), UNDEFINED),                  # 空对象 → U
    ("$keys", ([],), UNDEFINED),                  # 空数组 → U
    ("$keys", ([1, 2],), UNDEFINED),              # 无键可收 → U
    ("$keys", (UNDEFINED,), UNDEFINED),
    # ---------------------------------------------------------- $values
    ("$values", ({"a": 1, "b": None},), [1, None]),  # 值可含 None
    ("$values", ({},), []),                          # 空对象 → 空数组（0..N 项）
    ("$values", ([1, 2],), UNDEFINED),               # 无取值方法 → U
    ("$values", (None,), UNDEFINED),                 # None 无取值方法 → U
    ("$values", (UNDEFINED,), UNDEFINED),
    # ---------------------------------------------------------- $spread
    ("$spread", ({"a": 1, "b": 2},), [{"a": 1}, {"b": 2}]),  # 对象拆单键对象
    ("$spread", ({"a": 1},), {"a": 1}),                      # 单项可折叠
    ("$spread", ([[{"a": 1}], [2]],), [{"a": 1}, 2]),        # 数组递归展开
    ("$spread", ([],), UNDEFINED),                           # 空结果 → U
    ("$spread", ({},), UNDEFINED),
    ("$spread", (5,), 5),                                    # 非容器原样
    ("$spread", (None,), None),                              # None 原样
    # ---------------------------------------------------------- $single
    ("$single", ([1],), 1),        # 单项 → 单值
    ("$single", (1,), 1),          # 标量提升
    ("$single", ([1, 2],), UNDEFINED),        # 多项 → U
    ("$single", ([],), UNDEFINED),            # 零项 → U
    ("$single", ([UNDEFINED],), UNDEFINED),   # 删 U 后零项 → U
    ("$single", ([UNDEFINED, 1],), 1),        # 删 U 后单项
    ("$single", (UNDEFINED,), UNDEFINED),
    ("$single", (None,), None),               # 已定义标量 None → None
    # ---------------------------------------------------------- $zip
    ("$zip", ([1, 2], ["a", "b"]), [[1, "a"], [2, "b"]]),  # 正常打包
    ("$zip", ([1, 2, 3], ["a"]), [[1, "a"]]),              # 长度取最短
    ("$zip", ([1, 2],), [[1], [2]]),                       # 单数组合法（不要求两个）
    ("$zip", ([], [1]), []),                               # 空数组 → 空（0..最短项）
    ("$zip", (), UNDEFINED),                               # 无参 → U（表 :4821）
    ("$zip", ([1], "ab"), UNDEFINED),                      # 任一非数组 → U
    ("$zip", ([1], None), UNDEFINED),
    # ---------------------------------------------------------- $clone
    ("$clone", ({"a": [1, {"b": 2}]},), {"a": [1, {"b": 2}]}),  # 深拷贝对象
    ("$clone", ([[1], [2]],), [[1], [2]]),                       # 深拷贝数组
    ("$clone", ((1, 2),), [1, 2]),                               # 元组 → 列表
    ("$clone", ({},), {}),                                       # 空容器合法
    ("$clone", (5,), UNDEFINED),                                 # 顶层标量 → U
    ("$clone", (None,), UNDEFINED),                              # None 也是标量 → U
    ("$clone", (UNDEFINED,), UNDEFINED),
]


@pytest.mark.parametrize(
    ("name", "args", "expected"),
    CASES,
    ids=[f"{name}-{index}" for index, (name, _args, _expected) in enumerate(CASES)],
)
def test_collections_table(name: str, args: tuple[Any, ...], expected: Any) -> None:
    """表驱动：16 个函数逐条对照 C.1.2 语义。"""
    check(call(name, *args), expected)


def test_distinct_keeps_boolean_and_number_apart() -> None:
    """专项①：`$distinct([True, 1])` 保留两项（布尔与数值不相等）。"""
    result = call("$distinct", [True, 1])
    assert isinstance(result, list) and len(result) == 2, result
    assert type(result[0]) is bool and result[0] is True
    assert type(result[1]) is int and result[1] == 1
    # 反向顺序同样两项，且不因 `True == 1` 被去重。
    assert len(call("$distinct", [1, True])) == 2
    # 同一布尔值仍要去重。
    assert call("$distinct", [True, True]) == [True]


def test_exists_none_is_true() -> None:
    """专项②：`$exists(None)` 为真（只有 `U` 为假，且永不返回 `U`）。"""
    assert call("$exists", None) is True
    assert call("$exists", UNDEFINED) is False
    for value in (None, [], {}, 0, "", False):
        assert call("$exists", value) is True, value


def test_type_none_is_null() -> None:
    """专项③：`$type(None) == "null"`（`None` 不是 `U`）。"""
    assert call("$type", None) == "null"
    assert call("$type", UNDEFINED) is UNDEFINED


def test_allowed_funcs_contains_all_collection_functions() -> None:
    """专项④：注册表暴露的 22 个名字（16 个表内函数 + 6 个 B 类高阶）。"""
    from dfc.runtime.operators.exprfuncs.collections import FUNCTION_NAMES

    assert len(FUNCTION_NAMES) == 22
    exposed = allowed_funcs()
    for name in FUNCTION_NAMES:
        assert name in exposed, f"{name} 未出现在 allowed_funcs()"
        spec = function_of(name)
        assert spec is not None, f"{name} 未注册"
        assert spec.name == name


def test_single_multiple_is_undefined_single_is_value() -> None:
    """专项⑤：`$single` 多项 → `U`、单项 → 单值。"""
    assert call("$single", [7]) == 7
    assert call("$single", [7, 8]) is UNDEFINED
    assert call("$single", []) is UNDEFINED


# ---------------------------------------------------------------- 框架接线


def test_arity_errors_come_from_registry() -> None:
    """参数个数越界由注册表拦截（`$match` 最少 2 参，最多 3 参）。"""
    with pytest.raises(ExprError) as not_enough:
        call("$match", "a1")
    assert not_enough.value.kind == "bad_expr"

    with pytest.raises(ExprError) as too_many:
        call("$match", "a1", r"[0-9]", 1, "extra")
    assert too_many.value.kind == "bad_expr"


def test_callback_must_be_function_literal() -> None:
    """回调只认函数字面量（表 :4854）；传 Python 可调用对象是 `bad_expr`，不是静默忽略。"""
    with pytest.raises(ExprError) as caught:
        call("$single", [1, 2], lambda value, index: value > 1)
    assert caught.value.kind == "bad_expr"
    assert "函数字面量" in caught.value.message


def test_undefined_policies() -> None:
    """`propagate` 与 `receive` 两种策略在集合函数上的落点。"""
    # propagate：U 直接短路，函数体不执行（`$type`/`$keys` 拿不到 U）。
    assert call("$keys", UNDEFINED) is UNDEFINED
    # receive：函数自己决定 U 的语义。
    assert call("$append", UNDEFINED, [1]) == [1]
    assert call("$exists", UNDEFINED) is False

# ---------------------------------------------------------------- B 类高阶函数（B6，:4833/:4844-4848）
#
# 高阶函数的回调在表达式里只能写成函数字面量（表 :4854），所以这一节走 `Expression`
# 全链路求值，而不是像上面那样直接喂 Python 值：`$map($.nums, function($v) { $v * 2 })`。


class _Field:
    optional = True


class _Schema:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = set(names)

    def get(self, name: str) -> _Field | None:
        return _Field() if name in self._names else None


_ORDER_SCHEMA = _Schema(("nums", "items", "obj", "mixed", "text", "x"))
_ORDER_ROW = {
    "nums": [1, 2, 3],
    "items": [{"id": 1, "score": 30}, {"id": 2, "score": 10}, {"id": 3, "score": 20}],
    "obj": {"a": 1, "b": 2, "c": 3},
    "mixed": [1, "a"],
    "text": "abc",
}


def run(text: str, row: dict | None = None) -> Any:
    from dfc.runtime.operators.expr import Expression

    return Expression(text).eval(dict(_ORDER_ROW if row is None else row), _ORDER_SCHEMA)


#: (表达式, 期望)：覆盖 6 个函数 + `$single` 谓词版的正常/空值/类型错误三类。
HIGHER_ORDER_CASES: list[tuple[str, Any]] = [
    # ---------------------------------------------------------- $map (:4844)
    ("$map($.nums, function($v) { $v * 2 })", [2, 4, 6]),
    ("$map($.nums, function($v, $i) { $v * 10 + $i })", [10, 21, 32]),
    ("$map($.items, function($v) { $v.id })", [1, 2, 3]),
    # 回调返回 U 的项被跳过（表 :4844「helper 跳过回调 U」）。
    ("$map($.items, function($v) { $v.missing })", []),
    # 输入 U → U（helper 路径）。
    ("$map($.x, function($v) { $v })", UNDEFINED),
    # 标量提升为一元数组。
    ("$map($.text, function($v) { $v })", ["a", "b", "c"]),
    # ------------------------------------------------------- $filter (:4845)
    ("$filter($.nums, function($v) { $v > 1 })", [2, 3]),
    ("$filter($.nums, function($v) { $v > 9 })", []),
    ("$filter($.x, function($v) { $v })", UNDEFINED),
    ("$filter($.items, function($v) { $v.score > 15 })", [{"id": 1, "score": 30}, {"id": 3, "score": 20}]),
    # -------------------------------------------------------- $reduce (:4846)
    # 无初值取首项。
    ("$reduce($.nums, function($a, $v) { $a + $v })", 6),
    # 有初值。
    ("$reduce($.nums, function($a, $v) { $a + $v }, 100)", 106),
    # 空数组 + 初值 → 初值；无初值 → U。
    ("$reduce($.items, function($a, $v) { $a }, 0)", 0),
    ("$reduce($.x, function($a, $v) { $a })", UNDEFINED),
    # 非数组 → U（helper 只认数组）。
    ("$reduce($.text, function($a, $v) { $a })", UNDEFINED),
    # ---------------------------------------------------------- $each (:4847)
    ("$each($.nums, function($v, $i) { $v + $i })", [1, 3, 5]),
    ("$each($.obj, function($v, $i) { $v })", [1, 2, 3]),
    ("$each($.text, function($v, $i) { $v })", UNDEFINED),
    # ---------------------------------------------------------- $sift (:4848)
    ("$sift($.obj, function($v, $i) { $v > 1 })", {"b": 2, "c": 3}),
    ("$sift($.obj, function($v, $i) { $v > 9 })", {}),
    ("$sift($.nums, function($v, $i) { $v > 1 })", UNDEFINED),
    # ------------------------------------------------ $sort (:4833，A/B 重叠)
    ("$sort($.nums)", [1, 2, 3]),
    ("$sort($.mixed)", UNDEFINED),  # 默认排序遇不可比较 → U
    ("$sort($.x)", UNDEFINED),
    ("$sort($.text)", ["a", "b", "c"]),
    # -------------------------------------------------------- $single (:4839)
    ("$single($.nums, function($v) { $v > 2 })", 3),
    ("$single($.nums, function($v) { $v > 1 })", UNDEFINED),
    ("$single($.nums, function($v) { $v > 9 })", UNDEFINED),
    ("$single($.items, function($v) { $v.id == 2 })", {"id": 2, "score": 10}),
]


@pytest.mark.parametrize("text,expected", HIGHER_ORDER_CASES)
def test_higher_order_cases(text: str, expected: Any) -> None:
    check(run(text), expected)


def test_sort_comparator_orders_both_directions() -> None:
    """`$sort` 比较器是「右项应在前」的真值，不是数值比较器的三值合同。"""
    descending = run("$sort($.items, function($a, $b) { $a.score < $b.score })")
    assert [item["id"] for item in descending] == [1, 3, 2]
    ascending = run("$sort($.items, function($a, $b) { $b.score < $a.score })")
    assert [item["id"] for item in ascending] == [2, 3, 1]


def test_sort_does_not_mutate_input() -> None:
    row = dict(_ORDER_ROW, nums=[3, 1, 2])
    assert run("$sort($.nums)", row) == [1, 2, 3]
    assert row["nums"] == [3, 1, 2]


def test_higher_order_functions_are_deterministic() -> None:
    from dfc.runtime.operators.exprfuncs import is_deterministic

    for name in ("$map", "$filter", "$reduce", "$each", "$sift", "$sort", "$single"):
        assert is_deterministic(name), name
