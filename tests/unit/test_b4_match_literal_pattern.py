"""O05 回归：`$match` 的模式只能是编译期字面量，不能由运行期数据拼出来。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O05）：
`dfc/runtime/operators/exprfuncs/collections.py:138-174` 的文档说「正则字面量限制由编译/
自检侧保证」，但表达式文法在 `dfc/runtime/operators/expr.py:227-229` 里**直接拒绝**正则
字面量（`r"..."`），于是 `$match` 实际只可能拿到普通字符串——包括来自字段值的字符串，
`_match` 再对它 `re.compile`，等于「运行期构造正则」。平台合同明确禁止：

* `docs/design/数织云DFC架构设计.md:5120` `$match(string, pattern: regex-literal, ...)`
* 同文件 `:5279`「不接受运行期字符串构造正则」
* 同文件 `:5587`「`$match` 仅允许字面量匹配」

所以约束必须落在编译期：模式实参必须是字符串字面量节点，字段引用、拼接、函数结果都要
在冻结期报 `ExprError("rejected", ...)`，不能等到运行期 `re.compile`。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.expr import ExprError, Expression
from dfc.runtime.operators.types import Field, Schema, parse_type

SCHEMA = Schema([Field("name", parse_type("string")), Field("pattern", parse_type("string")), Field("suffix", parse_type("string"))])


def test_field_pattern_is_rejected_at_compile_time() -> None:
    """模式来自字段值 = 运行期构造正则，必须编译期拒绝（合同 §C.1.2 :5279/:5587）。"""
    with pytest.raises(ExprError) as excinfo:
        Expression("$match($.name, $.pattern)")

    assert excinfo.value.kind == "rejected", excinfo.value.kind
    assert "$match" in str(excinfo.value), str(excinfo.value)


def test_concatenated_pattern_is_rejected() -> None:
    """字面量 + 字段拼接同样是在构造正则，不许绕过。"""
    with pytest.raises(ExprError) as excinfo:
        Expression("$match($.name, '^a' + $.suffix)")

    assert excinfo.value.kind == "rejected", excinfo.value.kind


def test_function_result_pattern_is_rejected() -> None:
    """函数结果当模式也不行（`$uppercase($.p)` 仍是运行期值）。"""
    with pytest.raises(ExprError) as excinfo:
        Expression("$match($.name, $uppercase($.pattern))")

    assert excinfo.value.kind == "rejected", excinfo.value.kind


def test_literal_pattern_still_works() -> None:
    """字面量模式是合同允许的形态，不许被新校验打死（含 limit 第三参）。"""
    expr = Expression("$match($.name, '^(a)(b)')")
    hits = expr.eval({"name": "abc"}, SCHEMA)

    assert hits[0]["match"] == "ab"
    assert hits[0]["start"] == 0
    assert hits[0]["groups"] == ["a", "b"]

    capped = Expression("$match($.name, 'a', 1)")
    assert len(capped.eval({"name": "aaa"}, SCHEMA)) == 1
