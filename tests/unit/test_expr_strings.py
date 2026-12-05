"""字符串类 DCG 表达式函数（附录 C `:4762-4833`）的表驱动测试。

覆盖三层：
1. 19 个字符串函数逐条语义（正常 / UNDEFINED / 类型错误）；
2. 接线后旧 6 个简化函数与接入前逐字节等价（含错误 `kind` 与文案）；
3. 注册表本身的合同（白名单派生、解析期拒绝未知函数、参数个数越界）。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import (
    ALLOWED_FUNCS,
    UNDEFINED,
    ExprError,
    Expression,
)
from dfc.runtime.operators.exprfuncs import (
    allowed_funcs,
    call_function,
    function_of,
    undefined,
)
from dfc.runtime.operators.exprfuncs.legacy import LOOKUP_ARITY_MESSAGE

LEGACY_FUNCS = ("$lookup", "len", "upper", "lower", "trim", "abs")
STRING_FUNCS = (
    "$string",
    "$uppercase",
    "$lowercase",
    "$trim",
    "$pad",
    "$contains",
    "$split",
    "$join",
    "$substring",
    "$substringBefore",
    "$substringAfter",
    "$replace",
    "$length",
    "$base64encode",
    "$base64decode",
    "$encodeUrlComponent",
    "$decodeUrlComponent",
    "$encodeUrl",
    "$decodeUrl",
)

FIELDS = ("s", "t", "r", "n", "u", "arr", "obj", "flag", "none", "a", "b", "c")


class _Field:
    """所有字段都声明为可选：缺值走 lenient → UNDEFINED。"""

    optional = True


class _Schema:
    def __init__(self, names: tuple[str, ...] = FIELDS) -> None:
        self._names = set(names)

    def get(self, name: str) -> _Field | None:
        return _Field() if name in self._names else None


SCHEMA = _Schema()


def evaluate(text: str, row: dict | None = None, **kwargs) -> object:
    return Expression(text).eval(dict(row or {}), SCHEMA, **kwargs)


# ---- 19 个字符串函数：正常 / U / 类型错误 ---------------------------------
#: (id, 表达式, 行数据, 期望值)；期望值用 `UNDEFINED` 表示 U。
CASES: list[tuple[str, str, dict, object]] = [
    # $string
    ("string-int", "$string($.n)", {"n": 12}, "12"),
    ("string-undefined", "$string($.u)", {"u": UNDEFINED}, ""),
    ("string-none", "$string($.none)", {"none": None}, "null"),
    ("string-obj", "$string($.obj)", {"obj": {"a": 1}}, '{"a":1}'),
    ("string-float-exp", "$string($.n)", {"n": 1e22}, "1e+22"),
    # $uppercase
    ("uppercase-plain", "$uppercase($.s)", {"s": "abÇ"}, "ABÇ"),
    ("uppercase-undefined", "$uppercase($.u)", {"u": UNDEFINED}, UNDEFINED),
    ("uppercase-none", "$uppercase($.none)", {"none": None}, UNDEFINED),
    ("uppercase-type", "$uppercase($.n)", {"n": 7}, UNDEFINED),
    # $lowercase
    ("lowercase-plain", "$lowercase($.s)", {"s": "ABÇ"}, "abç"),
    ("lowercase-undefined", "$lowercase($.u)", {"u": UNDEFINED}, UNDEFINED),
    ("lowercase-type", "$lowercase($.arr)", {"arr": ["A"]}, UNDEFINED),
    # $trim
    ("trim-fold", "$trim($.s)", {"s": "  a \t\n b  "}, "a b"),
    ("trim-empty", "$trim($.s)", {"s": "\t \n"}, ""),
    ("trim-undefined", "$trim($.u)", {"u": UNDEFINED}, UNDEFINED),
    ("trim-type", "$trim($.n)", {"n": 3}, UNDEFINED),
    # $pad
    ("pad-right", "$pad($.s, 5)", {"s": "ab"}, "ab   "),
    ("pad-left", "$pad($.s, -5)", {"s": "ab"}, "   ab"),
    ("pad-char", "$pad($.s, 5, $.t)", {"s": "ab", "t": "*"}, "ab***"),
    ("pad-noop", "$pad($.s, 1)", {"s": "abc"}, "abc"),
    ("pad-width-undefined", "$pad($.s, $.u)", {"s": "ab", "u": UNDEFINED}, UNDEFINED),
    ("pad-width-bool", "$pad($.s, $.flag)", {"s": "ab", "flag": True}, UNDEFINED),
    ("pad-empty-char", "$pad($.s, 4, $.t)", {"s": "ab", "t": ""}, "ab  "),
    # $contains
    ("contains-str", "$contains($.s, $.t)", {"s": "abc", "t": "b"}, True),
    ("contains-str-miss", "$contains($.s, $.t)", {"s": "abc", "t": "z"}, False),
    ("contains-array", "$contains($.arr, $.n)", {"arr": [1, 2], "n": 2}, True),
    ("contains-scalar", "$contains($.n, $.t)", {"n": 1, "t": "b"}, False),
    ("contains-undefined", "$contains($.u, $.t)", {"u": UNDEFINED, "t": "b"}, UNDEFINED),
    # $split
    ("split-basic", "$split($.s, $.t)", {"s": "a,b,c", "t": ","}, ["a", "b", "c"]),
    ("split-limit", "$split($.s, $.t, 2)", {"s": "a,b,c", "t": ","}, ["a", "b"]),
    ("split-no-sep", "$split($.s, $.u)", {"s": "ab", "u": UNDEFINED}, ["a", "b"]),
    ("split-source-undefined", "$split($.u, $.t)", {"u": UNDEFINED, "t": ","}, UNDEFINED),
    ("split-limit-negative", "$split($.s, $.t, -1)", {"s": "a,b", "t": ","}, UNDEFINED),
    ("split-limit-bool", "$split($.s, $.t, $.flag)", {"s": "a,b", "t": ",", "flag": True}, UNDEFINED),
    ("split-type", "$split($.n, $.t)", {"n": 1, "t": ","}, UNDEFINED),
    # $join
    ("join-basic", "$join($.arr, $.t)", {"arr": ["a", "b"], "t": "-"}, "a-b"),
    ("join-no-sep", "$join($.arr, $.u)", {"arr": ["a", "b"], "u": UNDEFINED}, "ab"),
    ("join-skip-undefined", "$join($.arr, $.t)", {"arr": ["a", None, UNDEFINED, 2], "t": ","}, "a,2"),
    ("join-scalar", "$join($.n, $.t)", {"n": 5, "t": "-"}, "5"),
    ("join-nested", "$join($.arr, $.t)", {"arr": [["a", "b"], "c"], "t": "-"}, "a-b-c"),
    ("join-undefined", "$join($.u, $.t)", {"u": UNDEFINED, "t": "-"}, UNDEFINED),
    # $substring
    ("substring-basic", "$substring($.s, 1, 3)", {"s": "abcdef"}, "bcd"),
    ("substring-tail", "$substring($.s, -2)", {"s": "abcdef"}, "ef"),
    ("substring-rest", "$substring($.s, 2)", {"s": "abcdef"}, "cdef"),
    ("substring-zero-length", "$substring($.s, 0, 0)", {"s": "abcdef"}, ""),
    ("substring-clamp", "$substring($.s, -10, 3)", {"s": "abcdef"}, "abc"),
    ("substring-negative-length", "$substring($.s, 1, -1)", {"s": "abcdef"}, ""),
    ("substring-type", "$substring($.n, 0)", {"n": 123}, UNDEFINED),
    ("substring-start-undefined", "$substring($.s, $.u, 2)", {"s": "abcdef", "u": UNDEFINED}, UNDEFINED),
    # $substringBefore
    ("before-basic", "$substringBefore($.s, $.t)", {"s": "a.b.c", "t": "."}, "a"),
    ("before-miss", "$substringBefore($.s, $.t)", {"s": "abc", "t": "."}, "abc"),
    ("before-type", "$substringBefore($.n, $.t)", {"n": 1, "t": "."}, UNDEFINED),
    ("before-undefined", "$substringBefore($.u, $.t)", {"u": UNDEFINED, "t": "."}, UNDEFINED),
    # $substringAfter
    ("after-basic", "$substringAfter($.s, $.t)", {"s": "a.b.c", "t": "."}, "b.c"),
    ("after-miss", "$substringAfter($.s, $.t)", {"s": "abc", "t": "."}, "abc"),
    ("after-type", "$substringAfter($.arr, $.t)", {"arr": ["a"], "t": "."}, UNDEFINED),
    ("after-undefined", "$substringAfter($.u, $.t)", {"u": UNDEFINED, "t": "."}, UNDEFINED),
    # $replace
    ("replace-basic", "$replace($.s, $.t, $.r)", {"s": "a-b-c", "t": "-", "r": "_"}, "a_b_c"),
    ("replace-limit", "$replace($.s, $.t, $.r, 1)", {"s": "a-b-c", "t": "-", "r": "_"}, "a_b-c"),
    ("replace-empty-pattern", "$replace($.s, $.t, $.r)", {"s": "a-b", "t": "", "r": "_"}, "a-b"),
    ("replace-undefined-replacement", "$replace($.s, $.t, $.u)", {"s": "a-b", "t": "-", "u": UNDEFINED}, "ab"),
    ("replace-type", "$replace($.n, $.t, $.r)", {"n": 1, "t": "-", "r": "_"}, UNDEFINED),
    # $length
    ("length-str", "$length($.s)", {"s": "中文"}, 2),
    ("length-array", "$length($.arr)", {"arr": [1, 2, 3]}, 3),
    ("length-undefined", "$length($.u)", {"u": UNDEFINED}, UNDEFINED),
    ("length-number", "$length($.n)", {"n": 5}, UNDEFINED),
    # $base64encode
    ("base64encode-basic", "$base64encode($.s)", {"s": "hi"}, "aGk="),
    ("base64encode-utf8", "$base64encode($.s)", {"s": "中"}, "5Lit"),
    ("base64encode-type", "$base64encode($.n)", {"n": 1}, UNDEFINED),
    ("base64encode-undefined", "$base64encode($.u)", {"u": UNDEFINED}, UNDEFINED),
    # $base64decode
    ("base64decode-basic", "$base64decode($.s)", {"s": "aGk="}, "hi"),
    ("base64decode-bad", "$base64decode($.s)", {"s": "aGk"}, UNDEFINED),
    ("base64decode-type", "$base64decode($.n)", {"n": 1}, UNDEFINED),
    ("base64decode-undefined", "$base64decode($.u)", {"u": UNDEFINED}, UNDEFINED),
    # $encodeUrlComponent
    ("encode-component", "$encodeUrlComponent($.s)", {"s": "a b/中"}, "a%20b%2F%E4%B8%AD"),
    ("encode-component-safe", "$encodeUrlComponent($.s)", {"s": "a-b_c.d~e"}, "a-b_c.d~e"),
    ("encode-component-type", "$encodeUrlComponent($.n)", {"n": 1}, UNDEFINED),
    ("encode-component-undefined", "$encodeUrlComponent($.u)", {"u": UNDEFINED}, UNDEFINED),
    # $decodeUrlComponent
    ("decode-component", "$decodeUrlComponent($.s)", {"s": "a%20b"}, "a b"),
    ("decode-component-bad-utf8", "$decodeUrlComponent($.s)", {"s": "%FF"}, UNDEFINED),
    ("decode-component-type", "$decodeUrlComponent($.n)", {"n": 1}, UNDEFINED),
    ("decode-component-undefined", "$decodeUrlComponent($.u)", {"u": UNDEFINED}, UNDEFINED),
    # $encodeUrl
    ("encode-url-keep", "$encodeUrl($.s)", {"s": "http://a/b?c=d&e=f"}, "http://a/b?c=d&e=f"),
    ("encode-url-space", "$encodeUrl($.s)", {"s": "a b"}, "a%20b"),
    ("encode-url-type", "$encodeUrl($.arr)", {"arr": ["a"]}, UNDEFINED),
    ("encode-url-undefined", "$encodeUrl($.u)", {"u": UNDEFINED}, UNDEFINED),
    # $decodeUrl
    ("decode-url-space", "$decodeUrl($.s)", {"s": "a%20b"}, "a b"),
    ("decode-url-keep", "$decodeUrl($.s)", {"s": "a%2Fb"}, "a%2Fb"),
    ("decode-url-bad", "$decodeUrl($.s)", {"s": "%ZZ"}, UNDEFINED),
    ("decode-url-type", "$decodeUrl($.n)", {"n": 1}, UNDEFINED),
    ("decode-url-undefined", "$decodeUrl($.u)", {"u": UNDEFINED}, UNDEFINED),
]


def _assert(expected: object, actual: object) -> None:
    if expected is UNDEFINED:
        assert actual is UNDEFINED
        return
    assert actual is not UNDEFINED
    assert actual == expected
    assert type(actual) is type(expected)


@pytest.mark.parametrize(
    ("expr", "row", "expected"),
    [pytest.param(case[1], case[2], case[3], id=case[0]) for case in CASES],
)
def test_string_function(expr: str, row: dict, expected: object) -> None:
    _assert(expected, evaluate(expr, row))


# ---- ① 旧 6 个简化函数回归 ----------------------------------------------
def test_legacy_lookup_expression_three_args() -> None:
    expr = Expression("$lookup($.a, $.b, $.c)")
    got = expr.eval(
        {"a": "dim", "b": "tbl", "c": "k"},
        SCHEMA,
        lookup=lambda base, table, key: f"{base}/{table}/{key}",
    )
    assert got == "dim/tbl/k"


def test_legacy_lookup_requires_resolver() -> None:
    with pytest.raises(ExprError) as caught:
        evaluate("$lookup($.a, $.b, $.c)", {"a": 1, "b": 2, "c": 3})
    assert caught.value.kind == "rejected"
    assert caught.value.message == "$lookup 需要 lookup 解析器，本链未提供"


def test_legacy_lookup_arity() -> None:
    with pytest.raises(ExprError) as caught:
        evaluate("$lookup($.a, $.b)", {"a": 1, "b": 2}, lookup=lambda *a: None)
    assert caught.value.kind == "bad_expr"
    assert caught.value.message == LOOKUP_ARITY_MESSAGE


@pytest.mark.parametrize(
    ("expr", "row", "expected"),
    [
        pytest.param("len($.s)", {"s": "abc"}, 3, id="len"),
        pytest.param("upper($.s)", {"s": "abc"}, "ABC", id="upper"),
        pytest.param("lower($.s)", {"s": "ABC"}, "abc", id="lower"),
        pytest.param("trim($.s)", {"s": "  a  b  "}, "a  b", id="trim-no-fold"),
        pytest.param("abs($.n)", {"n": -5}, 5, id="abs"),
        pytest.param("abs($.u)", {"u": UNDEFINED}, UNDEFINED, id="abs-undefined"),
        pytest.param("upper($.none)", {"none": None}, None, id="upper-none"),
        pytest.param("trim($.none)", {"none": None}, None, id="trim-none"),
        pytest.param("len($.u, 1)", {"u": UNDEFINED}, UNDEFINED, id="undefined-before-arity"),
        pytest.param("$trim($.s)", {"s": "  a "}, "a", id="dollar-trim"),
    ],
)
def test_legacy_functions_unchanged(expr: str, row: dict, expected: object) -> None:
    _assert(expected, evaluate(expr, row))


@pytest.mark.parametrize(
    ("expr", "row", "message"),
    [
        pytest.param("len($.s, $.t)", {"s": "a", "t": "b"}, "len() 只接受一个参数", id="len-arity"),
        pytest.param("abs($.n, $.n)", {"n": 1}, "abs() 只接受一个参数", id="abs-arity"),
        pytest.param("upper($.s, $.t)", {"s": "a", "t": "b"}, "upper() 只接受一个参数", id="upper-arity"),
        pytest.param("upper($.n)", {"n": 1}, "upper() 只接受字符串", id="upper-type"),
        pytest.param("lower($.n)", {"n": 1}, "lower() 只接受字符串", id="lower-type"),
        pytest.param("trim($.n)", {"n": 1}, "trim() 只接受字符串", id="trim-type"),
    ],
)
def test_legacy_error_messages_unchanged(expr: str, row: dict, message: str) -> None:
    with pytest.raises(ExprError) as caught:
        evaluate(expr, row)
    assert caught.value.kind == "bad_expr"
    assert caught.value.message == message


# ---- ② 未知函数在解析期就被拒 -------------------------------------------
@pytest.mark.parametrize("text", ["$nope($.s)", "$nope()", "nope($.s)"])
def test_unknown_function_rejected_at_parse_time(text: str) -> None:
    with pytest.raises(ExprError) as caught:
        Expression(text)
    assert caught.value.kind == "rejected"
    assert "C.5：自定义函数" in caught.value.message


# ---- ③ 注册表与白名单 ---------------------------------------------------
def test_allowed_funcs_contains_legacy_and_strings() -> None:
    names = set(allowed_funcs())
    assert set(LEGACY_FUNCS) <= names
    assert set(STRING_FUNCS) <= names
    assert set(ALLOWED_FUNCS) == names
    assert len(STRING_FUNCS) == 19
    for name in STRING_FUNCS + LEGACY_FUNCS:
        assert function_of(name) is not None
        assert function_of(name.upper()) is not None  # 大小写不敏感


def test_registry_shares_undefined_sentinel() -> None:
    assert undefined() is UNDEFINED


# ---- ④ 参数个数越界 -----------------------------------------------------
@pytest.mark.parametrize(
    ("name", "args"),
    [
        pytest.param("$uppercase", [], id="too-few"),
        pytest.param("$substring", ["a"], id="too-few-optional"),
        pytest.param("$pad", ["a", 3, "*", "x"], id="too-many"),
        pytest.param("$contains", ["a"], id="too-few-contains"),
    ],
)
def test_call_function_arity_out_of_range(name: str, args: list) -> None:
    with pytest.raises(ExprError) as caught:
        call_function(name, args)
    assert caught.value.kind == "bad_expr"
    assert name in caught.value.message


def test_call_function_unknown_name_rejected() -> None:
    with pytest.raises(ExprError) as caught:
        call_function("$nope", [])
    assert caught.value.kind == "rejected"


def test_call_function_undefined_policy() -> None:
    assert call_function("$uppercase", [UNDEFINED]) is UNDEFINED
    assert call_function("$string", [UNDEFINED]) == ""
