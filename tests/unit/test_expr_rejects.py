"""C.5 禁写词按 token 词边界匹配的回归测试。

改造前 `tokenize` 对整串做子串扫描（`if phrase in lowered`），于是：
- `$distinct($.tags)`（C.1.2 表里的函数）被当 SQL 的 `distinct` 关键字拒掉；
- `$.sorted_at` / `$.distinct_id` 这类普通字段名被误拒；
- `'sorted by me'` 这样的字符串值被误拒。

改造后禁写词只在**裸标识符**位置生效，`$fn(...)` 与字符串字面量不参与匹配；
真正的 C.5 拒绝（裸 `distinct(...)`、`sort(...)`、`order by`、`group by`、关键字）必须保持原样。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.exprfuncs import allowed_funcs

FIELDS = ("tags", "sorted_at", "distinct_id", "sort_key", "s", "n", "a", "b", "order", "group", "by")


class _Field:
    optional = True


class _Schema:
    def __init__(self, names: tuple[str, ...] = FIELDS) -> None:
        self._names = set(names)

    def get(self, name: str) -> _Field | None:
        return _Field() if name in self._names else None


SCHEMA = _Schema()


def evaluate(text: str, row: dict | None = None, **kwargs) -> object:
    return Expression(text).eval(dict(row or {}), SCHEMA, **kwargs)


# ---- ① 误杀已修：函数名 / 字段名 / 字符串值 ------------------------------
def test_dollar_distinct_is_reachable() -> None:
    """`$distinct` 是 C.1.2 表里的函数，解析期与求值期都必须可达。"""
    assert evaluate("$distinct($.tags)", {"tags": [1, 1, 2, 2, 3]}) == [1, 2, 3]
    assert evaluate("$distinct($.tags)", {"tags": []}) == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("sorted_at", 5, id="sorted_at"),
        pytest.param("distinct_id", 7, id="distinct_id"),
        pytest.param("sort_key", "k1", id="sort_key"),
        pytest.param("order", 3, id="order"),
        pytest.param("group", 4, id="group"),
    ],
)
def test_field_names_containing_reject_words(field: str, value: object) -> None:
    """字段名里含 `sorted`/`distinct`/`sort(`/`order`/`group` 不该被拒。"""
    assert evaluate(f"$.{field}", {field: value}) == value


def test_string_literals_containing_reject_words() -> None:
    """禁写词出现在字符串字面量里是数据，不是语法。"""
    assert evaluate("'sorted by me'") == "sorted by me"
    assert evaluate("$.s == 'sorted by me'", {"s": "sorted by me"}) is True
    assert evaluate("$.s == 'distinct'", {"s": "distinct"}) is True
    assert evaluate("$.s == 'order by'", {"s": "order by"}) is True


def test_dollar_distinct_nested_in_expression() -> None:
    assert evaluate("$length($distinct($.tags))", {"tags": [1, 1, 2]}) == 2


def test_dollar_distinct_on_undefined_element() -> None:
    """数组内元素是 U 时 `$distinct` 保留（DCG `_eq` 对 U 恒 False），不被误杀。"""
    result = evaluate("$distinct($.tags)", {"tags": [1, 1, UNDEFINED]})
    assert result[0] == 1 and result[1] is UNDEFINED


# ---- ② 真正的 C.5 拒绝保持不变 ------------------------------------------
@pytest.mark.parametrize(
    ("text", "label"),
    [
        pytest.param("distinct($.tags)", "distinct", id="bare-distinct"),
        pytest.param("sort($.tags)", "sort(", id="bare-sort"),
        pytest.param("sorted($.tags)", "sorted", id="bare-sorted"),
        pytest.param("$.a order by $.b", "order by", id="order-by"),
        pytest.param("$.a group by $.b", "group by", id="group-by"),
        pytest.param("order by", "order by", id="order-by-bare"),
        pytest.param("group by", "group by", id="group-by-bare"),
    ],
)
def test_sql_keywords_still_rejected(text: str, label: str) -> None:
    """SQL 子句/关键字仍是 C.5 拒绝项，文案与旧实现一字不差。"""
    with pytest.raises(ExprError) as caught:
        Expression(text)
    assert caught.value.kind == "rejected"
    assert caught.value.message == f"块内算子不支持 {label!r}（C.5 拒绝清单）"


@pytest.mark.parametrize("keyword", ["lambda", "for", "while", "yield", "eval", "exec"])
def test_python_keywords_still_rejected(keyword: str) -> None:
    with pytest.raises(ExprError) as caught:
        Expression(f"{keyword} $.a")
    assert caught.value.kind == "rejected"
    assert "C.5 拒绝清单" in caught.value.message


def test_regex_literal_still_rejected() -> None:
    with pytest.raises(ExprError) as caught:
        Expression('r"ab"')
    assert caught.value.kind == "rejected"
    assert "正则字面量" in caught.value.message


# ---- ③ 未注册函数走「未知函数」而不是禁写词 ------------------------------
# 注：本用例原先拿 `$sort` 当未注册样本；B6（task-144）已按表 :4833 把它注册成
# A/B 重叠的高阶函数，于是改用真正不存在的名字，断言口径不变。
def test_unknown_function_rejected_as_custom_function() -> None:
    """未注册的 `$name(...)` 应报「未知函数」，不是「块内算子不支持」。"""
    with pytest.raises(ExprError) as caught:
        Expression("$nope($.tags)")
    assert caught.value.kind == "rejected"
    assert "C.5：自定义函数" in caught.value.message
    assert "块内算子不支持" not in caught.value.message


def test_dollar_sort_is_now_registered() -> None:
    """`$sort` 已按表 :4833 注册（A/B 重叠计 1），不再落进「未知函数」分支。"""
    assert "$sort" in allowed_funcs()
    Expression("$sort($.tags, function($a, $b) { $a < $b })")


# ---- ④ 全目录函数名不被误杀 ---------------------------------------------
def test_every_registered_function_name_parses() -> None:
    """C.1.2 已注册的函数名逐个进解析器，不应有一个被禁词扫描误拒。

    `$lookup` 固定三个参数（接口契约 §9.17），用单参数探它会先撞实参个数门禁，
    探不到「函数名是否被误拒」，所以按它自己的元数取一个最小的合法调用。
    """
    for name in allowed_funcs():
        if name == "$lookup":
            Expression(f"{name}($.left, $.right, $.key)")
        else:
            Expression(f"{name}($.s)")