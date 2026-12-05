"""lookup 与画布缺口（差异文档「12-05 全设计复核新增缺口」第 3 条 / §9.28 / C.2.4.3）。

覆盖四件事：
1. `$lookup` 固定三参：第 4—6 参整行扩展在编译期就拒绝（接口契约 `:999`）。
2. one/first/all、整行、命中标志按冻结执行器能力矩阵门禁，缺能力拒绝 build。
3. 命中标志取自「有没有行」，不看取值列是否为 NULL（`:5336`）。
4. 完整 SQL 校验（纯文本、不连库）与八行样例预览分离（`:9.28.3`）。
"""

from __future__ import annotations

import inspect
import sys

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.operators import Field, OperatorError, Schema, build_operator, parse_type
from dfc.runtime.operators import builtin as builtin_mod
from dfc.runtime.operators.expr import ExprError, Expression
from dfc.runtime.operators.exprfuncs.legacy import LOOKUP_ARITY_MESSAGE
from dfc.services.model import model as model_service
from dfc.services.resource.sources import _read_only_sql, sql_syntax_problem

INPUT = Schema([Field("id", parse_type("int")), Field("name", parse_type("string"))])


def _compile(spec, schema=INPUT):
    op = build_operator(spec)
    op.compile(schema)
    return op


def _resolver(table):
    def lookup(base, name, key):
        return table.get(key, [])

    return lookup


# ---- ① `$lookup` 固定三参 -------------------------------------------------
@pytest.mark.parametrize(
    "expr",
    [
        "$lookup($.a, $.b, $.c, $.d, $.e, $.f)",  # 六参数整行扩展
        "$lookup($.a, $.b, $.c, $.d)",  # 第四参
        "$lookup($.a, $.b)",  # 少一参
    ],
)
def test_lookup_expression_rejects_non_three_args(expr: str) -> None:
    with pytest.raises(ExprError) as caught:
        Expression(expr)
    assert caught.value.kind == "bad_expr"
    assert caught.value.message == LOOKUP_ARITY_MESSAGE


def test_lookup_expression_three_args_still_compiles() -> None:
    expr = Expression("$lookup($.name, $.name, $.id)")
    assert (
        expr.eval({"name": "d", "id": 1}, INPUT, lookup=lambda base, table, key: "v") == "v"
    )


def test_canvas_lookup_rejects_row_extension_keys() -> None:
    with pytest.raises(OperatorError) as caught:
        _compile(
            {
                "op": "lookup",
                "to": "cname",
                "base": "dim",
                "table": "customer",
                "key": "id",
                "column": "name",
                "type": "string",
                "predicate": "$.id > 1",  # 上游扩展形态，不是本执行器能力
            }
        )
    assert caught.value.kind == "spec_invalid"
    assert "predicate" in caught.value.message


# ---- ② one：命中 / 未命中 / 多行 ------------------------------------------
def test_lookup_one_hit_miss_and_multi_hit() -> None:
    op = _compile(
        {
            "op": "lookup",
            "to": "cname",
            "base": "dim",
            "table": "customer",
            "key": "id",
            "column": "name",
            "type": "string",
            "hit": "found",
        }
    )
    rows = op.run([{"id": 1}, {"id": 9}], INPUT, lookup=_resolver({1: [{"name": "alice"}]}))
    assert rows[0]["cname"] == "alice"
    assert rows[0]["found"] is True
    assert rows[1]["cname"] is None  # C.2.4.3：列取值未命中 → None
    assert rows[1]["found"] is False
    with pytest.raises(OperatorError) as caught:
        op.run([{"id": 2}], INPUT, lookup=_resolver({2: [{"name": "a"}, {"name": "b"}]}))
    assert caught.value.kind == "runtime_error"  # one 多命中必须报错，不能取第一行


# ---- ③ all：稳定顺序 + 未命中是 [] ----------------------------------------
def test_lookup_all_keeps_resolver_order_and_empty_list() -> None:
    op = _compile(
        {
            "op": "lookup",
            "to": "dims",
            "base": "dim",
            "table": "customer",
            "key": "id",
            "strategy": "all",
            "type": "list",
            "hit": "found",
        }
    )
    rows = op.run(
        [{"id": 1}, {"id": 2}], INPUT, lookup=_resolver({1: [{"name": "z"}, {"name": "a"}]})
    )
    assert [row["dims"] for row in rows] == [[{"name": "z"}, {"name": "a"}], []]
    assert [row["found"] for row in rows] == [True, False]


# ---- ④ 命中行但取值为 NULL：标志不能跟着变成 False ------------------------
def test_lookup_hit_flag_is_true_when_matched_column_is_null() -> None:
    op = _compile(
        {
            "op": "lookup",
            "to": "cname",
            "base": "dim",
            "table": "customer",
            "key": "id",
            "column": "name",
            "type": "string",
            "hit": "found",
        }
    )
    rows = op.run([{"id": 1}], INPUT, lookup=_resolver({1: [{"name": None}]}))
    assert rows[0]["cname"] is None
    assert rows[0]["found"] is True  # 命中一行，只是该列 NULL（`:5336`）
    assert "found" in op.output_schema
    hit_field = op.output_schema.get("found")
    assert hit_field is not None
    assert hit_field.type.name == "bool"
    assert hit_field.nullable is False  # 命中标志永远有值，不看取位列是否为 NULL


# ---- ⑤ 执行器能力矩阵门禁：缺能力拒绝 build ------------------------------
def test_missing_executor_capability_rejects_build(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(builtin_mod.LOOKUP_CAPABILITIES, "first", frozenset({"column"}))
    with pytest.raises(OperatorError) as caught:
        _compile(
            {
                "op": "lookup",
                "to": "cname",
                "base": "dim",
                "table": "customer",
                "key": "id",
                "column": "name",
                "type": "string",
                "strategy": "first",
                "hit": "found",
            }
        )
    assert caught.value.kind == "unsupported_capability"
    assert "hit" in caught.value.message

    monkeypatch.setitem(builtin_mod.LOOKUP_CAPABILITIES, "all", frozenset({"hit"}))
    with pytest.raises(OperatorError) as caught_all:
        _compile(
            {
                "op": "lookup",
                "to": "dims",
                "base": "dim",
                "table": "customer",
                "key": "id",
                "strategy": "all",
                "type": "list",
            }
        )
    assert caught_all.value.kind == "unsupported_capability"  # 缺 row 能力


def test_capability_matrix_states_row_one_first_is_absent() -> None:
    assert builtin_mod.LOOKUP_CAPABILITIES["one"] == frozenset({"column", "hit"})
    assert builtin_mod.LOOKUP_CAPABILITIES["first"] == frozenset({"column", "hit"})
    assert builtin_mod.LOOKUP_CAPABILITIES["all"] == frozenset({"row", "hit"})


# ---- ⑥ 预览只取 8 行，且不执行写操作 -------------------------------------
def test_preview_returns_eight_rows_and_keeps_total() -> None:
    assert model_service.PREVIEW_DEFAULT_LIMIT == 8
    samples = [[index] for index in range(20)]
    shown = model_service.preview_rows(samples, model_service.PREVIEW_DEFAULT_LIMIT)
    assert len(shown) == 8
    assert shown[0] == [0] and shown[-1] == [7]
    assert len(samples) == 20  # 截断不修改输入
    assert model_service.preview_rows([[1, 2]], 0) == []


def test_preview_path_does_not_carry_write_statements() -> None:
    source = inspect.getsource(model_service.preview)
    for word in ("INSERT", "UPDATE", "DELETE", "_read_only_sql"):
        assert word not in source


# ---- ⑦ 完整 SQL 校验：语法错误在保存期拒绝，且不连库 ---------------------
@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM t WHERE (", "括号不配平（缺少右括号）"),
        ("SELECT * FROM t )", "括号不配平（多出右括号）"),
        ("SELECT * FROM t WHERE a = 'x", "字符串没有闭合（'）"),
        ("SELECT * FROM t WHERE", "语句停在关键字 WHERE 上，缺少后续内容"),
        ("SELECT a,", "语句停在运算符或括号上，缺少操作数"),
    ],
)
def test_sql_syntax_problem_detects_broken_sql(sql: str, expected: str) -> None:
    assert sql_syntax_problem(sql) == expected


def test_sql_syntax_error_is_rejected_as_bad_param() -> None:
    with pytest.raises(ApiError) as caught:
        _read_only_sql("SELECT * FROM t WHERE (")
    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == 400
    assert "SQL 语法错误" in caught.value.message


def test_valid_sql_passes_and_check_touches_no_database() -> None:
    sql = _read_only_sql("  SELECT a, b FROM t WHERE name = 'x' ; ")
    assert sql == "SELECT a, b FROM t WHERE name = 'x'"
    # 校验是纯文本函数：只有一个 str 参数，模块里也没有驱动 import/连接调用。
    assert list(inspect.signature(sql_syntax_problem).parameters) == ["sql"]
    check_source = inspect.getsource(sql_syntax_problem)
    assert "psycopg" not in check_source
    assert "connect(" not in check_source
