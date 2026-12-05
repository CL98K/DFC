"""样例试算（第二关）必须与正式执行同一份类型口径。

本轮修的是 `docs/impl/文档与实现差异.md:350` 的残余③：运行期（试算样例值）原先只按
基类型比较（`string`/`int`/`float`/… 的别名表），`decimal(p,s)` 的精度与小数位、
`string(n)` 的长度全被丢掉，于是试算放过的样例值到正式执行才被拒。修法是把算子声明
的结构描述（`dfc.common.fieldtype.parse_type`）交给 `fieldtype.value_problem`——
与写声明、参数取值、模型取值同一份实现。

纯函数 + 打桩子进程，不连数据库、不起子进程。
"""
from __future__ import annotations

from pathlib import Path

import pytest

from dfc.common import fieldtype
from dfc.services.operator import operator as svc
from dfc.services.operator import sandbox


def _schema(*fields: dict) -> dict:
    return {"fields": list(fields)}


def _field(name: str, type_text: str, *, nullable: bool | None = None) -> dict:
    item = {"name": name, "type": type_text}
    if nullable is not None:
        item["nullable"] = nullable
    return item


def _fake_sandbox(monkeypatch: pytest.MonkeyPatch, out: object) -> None:
    def run_operator(code_path, *, form, sample_rows, params, target_field):
        return sandbox.ExecResult(ok=True, out=out, ms=1)

    monkeypatch.setattr(svc.sandbox, "run_operator", run_operator)


def _run(
    monkeypatch: pytest.MonkeyPatch,
    *,
    form: str,
    out: object,
    output_fields: list[dict],
    expected_scalar: dict | None = None,
    target_field: str | None = None,
    rows_in: int = 1,
    rows_effect: str = "may_drop",
):
    _fake_sandbox(monkeypatch, out)
    return svc._run_checks(
        form=form,
        rows_effect=rows_effect,
        params_schema={},
        params={},
        input_schema=_schema(_field("a", "int")),
        output_schema=_schema(*output_fields),
        expected_scalar_schema=expected_scalar,
        target_field=target_field,
        sample_rows=[{"a": index} for index in range(rows_in)],
        code_path=Path("unused.py"),
    )


# --------------------------------------------------------------------------- #
# 直接口径：`_output_problem` 用的是括号里的 p/s/n
# --------------------------------------------------------------------------- #
def test_decimal_scale_and_precision_are_checked():
    """依据 docs/design/接口契约.md:997：试算与实际执行同样检查范围/精度/长度。

    `decimal(12,2)` 的小数位由声明定死：`1.5` 必须通过（补零到 `1.50`），
    `1.005` 与 11 位整数都必须被拒，不能等正式执行
    （`dfc.common.rowschema.RowSchema.encode_row` → `decimal_text`）才拒。
    """
    desc = fieldtype.parse_type("decimal(12,2)")
    assert svc._output_problem("1.5", desc, nullable=True) is None
    assert svc._output_problem("1.50", desc, nullable=True) is None
    assert "小数位" in (svc._output_problem("1.005", desc, nullable=True) or "")
    assert "整数位" in (svc._output_problem("12345678901.00", desc, nullable=True) or "")


def test_string_length_is_checked():
    """依据 docs/design/接口契约.md:997（长度）与 :995（声明闭集）。"""
    desc = fieldtype.parse_type("string(3)")
    assert svc._output_problem("abc", desc, nullable=True) is None
    assert "长度不能超过 3" in (svc._output_problem("abcd", desc, nullable=True) or "")


def test_int64_range_and_nullability():
    """依据 docs/design/接口契约.md:997（范围）；NULL 口径同正式执行 rowschema:439-443。"""
    desc = fieldtype.parse_type("int")
    assert svc._output_problem(2**63 - 1, desc, nullable=True) is None
    assert "64 位" in (svc._output_problem(2**63, desc, nullable=True) or "")
    assert svc._output_problem(None, desc, nullable=True) is None
    assert svc._output_problem(None, desc, nullable=False) is not None


# --------------------------------------------------------------------------- #
# 第二关接线：value 形态
# --------------------------------------------------------------------------- #
def test_value_form_rejects_scale_overflow(monkeypatch):
    """依据 docs/design/接口契约.md:1034（三关之二验证返回类型）+ :997。

    声明 `decimal(12,2)`、样例返回 `1.005`：第二关必须失败，且失败原因说清小数位。
    """
    expected = _schema(_field("out", "decimal(12,2)"))
    checks, rows_in, rows_out = _run(
        monkeypatch,
        form="value",
        out=["1.005"],
        output_fields=[_field("out", "decimal(12,2)")],
        expected_scalar=expected,
        target_field="out",
        rows_effect="one_to_one",
    )
    assert rows_in == 1 and rows_out == 1
    assert checks[1]["name"] == svc._CHECK_SAMPLE
    assert checks[1]["ok"] is False, checks
    assert "第 1 行" in checks[1]["detail"] and "小数位" in checks[1]["detail"], checks[1]
    # 第二关失败后第三关不再判（沿用既有形状）
    assert checks[2]["ok"] is False


def test_value_form_accepts_legal_decimal(monkeypatch):
    """依据 docs/design/数织云DFC架构设计.md:5711：输出类型符合声明即通过。

    合法值不得被新校验误伤：`1.5` 在 `decimal(12,2)` 上等价于 `1.50`。
    """
    expected = _schema(_field("out", "decimal(12,2)"))
    checks, _, _ = _run(
        monkeypatch,
        form="value",
        out=["1.5"],
        output_fields=[_field("out", "decimal(12,2)")],
        expected_scalar=expected,
        target_field="out",
        rows_effect="one_to_one",
    )
    assert [item["ok"] for item in checks] == [True, True, True], checks


def test_value_form_checks_nullability(monkeypatch):
    """依据 docs/design/接口契约.md:1034 + dfc/common/rowschema.py:439-443（正式执行口径）。"""
    expected = _schema(_field("out", "string(4)", nullable=False))
    checks, _, _ = _run(
        monkeypatch,
        form="value",
        out=[None],
        output_fields=[_field("out", "string(4)", nullable=False)],
        expected_scalar=expected,
        target_field="out",
        rows_effect="one_to_one",
    )
    assert checks[1]["ok"] is False, checks


# --------------------------------------------------------------------------- #
# 第二关接线：apply 形态
# --------------------------------------------------------------------------- #
def test_apply_form_uses_each_field_declaration(monkeypatch):
    """依据 docs/design/接口契约.md:997 + 数织云DFC架构设计.md:5711。

    两个出参字段各自带自己的括号参数：`title` 是 `string(2)`，第 2 行给三个字必须拒，
    而 `amount` 的 `1.5` 在 `decimal(12,2)` 上合法——不能因为同一条行里另一个字段
    合法就放过。
    """
    output_fields = [_field("amount", "decimal(12,2)"), _field("title", "string(2)")]
    checks, _, _ = _run(
        monkeypatch,
        form="apply",
        out=[{"amount": "1.5", "title": "ok"}, {"amount": "1.5", "title": "三个字"}],
        output_fields=output_fields,
        rows_in=2,
    )
    assert checks[1]["ok"] is False, checks
    assert "第 2 行" in checks[1]["detail"] and "title" in checks[1]["detail"], checks[1]


def test_apply_form_passes_legal_rows(monkeypatch):
    """依据 docs/design/数织云DFC架构设计.md:5711：声明内的行原样通过。"""
    output_fields = [_field("amount", "decimal(12,2)"), _field("title", "string(2)")]
    checks, rows_in, rows_out = _run(
        monkeypatch,
        form="apply",
        out=[{"amount": "1.5", "title": "ok"}, {"amount": "2.25", "title": "好"}],
        output_fields=output_fields,
        rows_in=2,
    )
    assert rows_in == 2 and rows_out == 2
    assert [item["ok"] for item in checks] == [True, True, True], checks
