"""B07：样例试算必须遍历声明的输出字段，而不是只看返回行里出现了哪些键。

审计 `docs/impl/full-repository-audit-2026-12-06.md:202`（B07）：输入侧只跨行找名字，
apply 只校验「返回的键都在声明里」，batch/expand 既没有逐字段取值校验也不查必需键。
后果：沙箱返回 `[{}]`、而声明里有非空 int32 必需输出时，三关全绿——声明类型在这一关
等于没被强制。

口径（`docs/design/接口契约.md:921` nullable 缺省 true、`:997` 试算与执行同口径、
`:1001` 运行输出不得出现未声明字段）：每个声明字段都要过 `_output_problem`；
`nullable: false` 的字段必须出现（缺键 == NULL，`fieldtype.value_problem` 会按同一
文案拒绝），`nullable: true` 的字段缺键视为 NULL 照常通过。
"""
from __future__ import annotations

from pathlib import Path

import pytest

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
        expected_scalar_schema=None,
        target_field=None,
        sample_rows=[{"a": index} for index in range(rows_in)],
        code_path=Path("unused.py"),
    )


# --------------------------------------------------------------------------- #
# apply：必需键缺一即拒
# --------------------------------------------------------------------------- #
def test_apply_rejects_row_missing_required_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """沙箱返回 `[{}]` + 声明非空 int32 必需输出：样例关必须失败。"""
    checks, _, _ = _run(
        monkeypatch, form="apply", out=[{}], output_fields=[_field("n", "int", nullable=False)]
    )
    assert [item["ok"] for item in checks] == [True, False, False], checks
    assert "n" in checks[1]["detail"] and "空值" in checks[1]["detail"], checks[1]


def test_apply_allows_missing_nullable_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """`nullable` 缺省 true：缺键等价 NULL，不能因此误伤既有算子。"""
    checks, _, _ = _run(monkeypatch, form="apply", out=[{}], output_fields=[_field("n", "int")])
    assert [item["ok"] for item in checks] == [True, True, True], checks


def test_apply_rejects_wrong_type_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """键在、类型不对：`int32` 收到 `"abc"`，`_output_problem` 应当拒。"""
    checks, _, _ = _run(
        monkeypatch, form="apply", out=[{"n": "abc"}], output_fields=[_field("n", "int")]
    )
    assert checks[1]["ok"] is False and "n" in checks[1]["detail"], checks[1]


# --------------------------------------------------------------------------- #
# batch / expand：逐行逐字段校验
# --------------------------------------------------------------------------- #
def test_batch_rejects_wrong_field_type(monkeypatch: pytest.MonkeyPatch) -> None:
    """batch 原先只看「有没有多余字段」，`int32` 收到 `"abc"` 也能过。"""
    checks, _, _ = _run(
        monkeypatch, form="batch", out=[{"n": "abc"}], output_fields=[_field("n", "int")]
    )
    assert checks[1]["ok"] is False and "n" in checks[1]["detail"], checks[1]


def test_batch_rejects_row_missing_required_output(monkeypatch: pytest.MonkeyPatch) -> None:
    checks, _, _ = _run(
        monkeypatch, form="batch", out=[{}], output_fields=[_field("n", "int", nullable=False)]
    )
    assert checks[1]["ok"] is False and "n" in checks[1]["detail"], checks[1]


def test_batch_accepts_valid_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    checks, _, _ = _run(monkeypatch, form="batch", out=[{"n": 1}], output_fields=[_field("n", "int")])
    assert [item["ok"] for item in checks] == [True, True, True], checks


def test_expand_rejects_wrong_field_type(monkeypatch: pytest.MonkeyPatch) -> None:
    """expand 返回「块的数组」，原先连字段类型都不看。"""
    checks, _, _ = _run(
        monkeypatch, form="expand", out=[[{"n": "abc"}]], output_fields=[_field("n", "int")]
    )
    assert checks[1]["ok"] is False and "n" in checks[1]["detail"], checks[1]


def test_expand_rejects_row_missing_required_output(monkeypatch: pytest.MonkeyPatch) -> None:
    checks, _, _ = _run(
        monkeypatch,
        form="expand",
        out=[[{}]],
        output_fields=[_field("n", "int", nullable=False)],
    )
    assert checks[1]["ok"] is False and "n" in checks[1]["detail"], checks[1]


def test_expand_accepts_valid_blocks(monkeypatch: pytest.MonkeyPatch) -> None:
    checks, _, _ = _run(
        monkeypatch, form="expand", out=[[{"n": 1}]], output_fields=[_field("n", "int")]
    )
    assert [item["ok"] for item in checks] == [True, True, True], checks
