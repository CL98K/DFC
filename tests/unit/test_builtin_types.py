"""内置算子「声明类型」做实：写路径、试算门禁、codec 读入口径、模型兼容性。

对应 `docs/impl/文档与实现差异.md` §3.1 第 10/11/12 条，设计原文是
`docs/design/接口契约.md:996-997` 与 `docs/design/数织云DFC架构设计.md:5492-5501`、
`:5536`（C.4.1 平台类型闭集 / C.4.3.1 `dfc-temporal-v1`）。

旧任务卡按行号点名的位置（`builtin.py:719/:767/:919/:1442/:1578` 等）在当前树已失效：
`dfc/runtime/operators/builtin.py` 只到 971 行且只剩 13 个结构化图算子。类型声明的
真实位置是——写入校验 `dfc/common/fieldtype.py`、算子声明与试算
`dfc/services/operator/operator.py`、资源 codec `dfc/common/rowschema.py`、
连线/参数类型 `dfc/services/model/model.py`；标量函数在
`dfc/runtime/operators/exprfuncs/`（它们没有静态声明类型，只有 DCG 值域，故不在本文件）。

纯函数，不连数据库、不起子进程。
"""
from __future__ import annotations

from pathlib import Path

import pytest

from dfc.common import fieldtype, rowschema
from dfc.common.errors import ApiError
from dfc.services.model import model as model_svc
from dfc.services.operator import dcg_catalog
from dfc.services.operator import operator as svc
from dfc.services.operator import sandbox


def _schema(*fields: dict) -> dict:
    return {"fields": list(fields)}


def _field(name: str, type_text: str) -> dict:
    return {"name": name, "type": type_text}


# --------------------------------------------------------------------------- #
# 第 12 条：裸 `decimal`/`string` —— 读路径保留，写路径与试算入口拒绝
# --------------------------------------------------------------------------- #
def test_parse_type_still_reads_legacy_bare_forms() -> None:
    """契约 :997「旧非法声明原样保全」：`parse_type` 的读法不能因写路径收紧而改。"""
    assert fieldtype.parse_type("string") == {"base": "string"}
    assert fieldtype.parse_type("decimal") == {"base": "decimal"}


def test_explicit_size_problem_rejects_bare_string_and_decimal() -> None:
    """契约 :996 闭集是 `decimal(p,s)`/`string(n)`；:997 新写不接受裸写法。"""
    string_problem = fieldtype.explicit_size_problem(fieldtype.parse_type("string"))
    assert string_problem is not None and "string(长度)" in string_problem
    decimal_problem = fieldtype.explicit_size_problem(fieldtype.parse_type("decimal"))
    assert decimal_problem is not None and "decimal(精度,小数位)" in decimal_problem

    for legal in (
        "string(64)",
        "decimal(10,2)",
        "int",
        "float",
        "bool",
        "date",
        "datetime",
        "list<string(4)>",
        "object<a:decimal(6,2)>",
    ):
        assert fieldtype.explicit_size_problem(fieldtype.parse_type(legal)) is None, legal


def test_explicit_size_problem_walks_nested_elements_and_members() -> None:
    """嵌套声明里的裸写法同样要拦：`list<string>`、`object<a:decimal>`。"""
    element = fieldtype.explicit_size_problem(fieldtype.parse_type("list<string>"))
    assert element is not None and "元素类型" in element
    member = fieldtype.explicit_size_problem(fieldtype.parse_type("object<a:decimal>"))
    assert member is not None and "成员 a" in member


@pytest.mark.parametrize("bad", ["string", "decimal", "list<string>", "object<a:decimal>"])
def test_operator_spec_write_rejects_bare_declaration(bad: str) -> None:
    """`_parse_schema` 是 create/update/test 的共同写路径，缺失 p/s/n 即 400。"""
    with pytest.raises(ApiError) as caught:
        svc._parse_schema(_schema(_field("a", bad)), "input_spec")
    assert caught.value.err == "common.bad_param"
    assert "不接受裸" in caught.value.message


def test_operator_spec_write_accepts_explicit_sizes() -> None:
    spec = svc._parse_schema(
        _schema(_field("a", "string(32)"), _field("b", "decimal(10,2)")), "input_spec"
    )
    assert [item["type"] for item in spec["fields"]] == ["string(32)", "decimal(10,2)"]


def test_trial_gate_rejects_legacy_bare_declaration(monkeypatch: pytest.MonkeyPatch) -> None:
    """契约 :997：旧行不获准用于新试算——第一关就明确失败，不进执行。

    这条盯的是「声明类型真实生效」：如果有人把写入校验改回宽松，库里旧行仍会
    在试算这一关失败并提示生成新版本，而不是先跑一遍再让结果对不上。
    """

    def _boom(**kwargs: object) -> object:
        raise AssertionError("第一关就该拦下，不得进入样例试算")

    monkeypatch.setattr(svc.sandbox, "run_operator", _boom)
    checks, rows_in, rows_out = svc._run_checks(
        form="apply",
        rows_effect="one_to_one",
        params_schema={},
        params={},
        input_schema=_schema(_field("a", "string")),
        output_schema=_schema(_field("b", "string(16)")),
        expected_scalar_schema=None,
        target_field=None,
        sample_rows=[{"a": "x"}],
        code_path=Path("unused.py"),
    )
    assert rows_in == 1 and rows_out == 0
    assert checks[0]["name"] == svc._CHECK_SCHEMA and checks[0]["ok"] is False
    assert "请生成带显式长度/精度的新版本" in checks[0]["detail"]
    assert checks[1]["ok"] is False and checks[2]["ok"] is False


def test_trial_gate_rejects_legacy_scalar_result_declaration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """value 形态的 `expected_scalar_schema` 也要查（它是试算结果的实际类型）。"""

    def _boom(**kwargs: object) -> object:
        raise AssertionError("试算结果声明不合规时不得进入执行")

    monkeypatch.setattr(svc.sandbox, "run_operator", _boom)
    checks, _, _ = svc._run_checks(
        form="value",
        rows_effect="one_to_one",
        params_schema={},
        params={},
        input_schema=_schema(_field("a", "int")),
        output_schema=_schema(_field("out", "string(16)")),
        expected_scalar_schema=_schema(_field("out", "decimal")),
        target_field="out",
        sample_rows=[{"a": 1}],
        code_path=Path("unused.py"),
    )
    assert checks[0]["ok"] is False
    assert "试算结果字段 out" in checks[0]["detail"]


def test_trial_gate_accepts_explicit_declarations(monkeypatch: pytest.MonkeyPatch) -> None:
    """合法显式声明照常过三关（新校验不得误伤正常试算）。"""

    def _ok(*args: object, **kwargs: object) -> object:
        return sandbox.ExecResult(ok=True, out=[{"b": "y"}], ms=1)

    monkeypatch.setattr(svc.sandbox, "run_operator", _ok)
    checks, _, _ = svc._run_checks(
        form="apply",
        rows_effect="one_to_one",
        params_schema={},
        params={},
        input_schema=_schema(_field("a", "string(8)")),
        output_schema=_schema(_field("b", "string(16)")),
        expected_scalar_schema=None,
        target_field=None,
        sample_rows=[{"a": "x"}],
        code_path=Path("unused.py"),
    )
    assert [item["ok"] for item in checks] == [True, True, True], checks


# --------------------------------------------------------------------------- #
# 第 11 条：`dfc-temporal-v1` 的 T 分隔与 6 位微秒
# --------------------------------------------------------------------------- #
def test_temporal_accepts_design_text_with_t_and_six_microseconds() -> None:
    """契约 :997 + 架构 C.4.3.1（`:5536`）：T 分隔、固定 6 位微秒是唯一写出形态。"""
    out = rowschema.temporal_datetime_text("2026-01-02T03:04:05.123456", semantics="wall")
    assert out == "2026-01-02T03:04:05.123456"
    assert rowschema.temporal_datetime_text(out, semantics="wall") == out


def test_temporal_accepts_utc_instant_written_with_z() -> None:
    """C.4.3.1 的 UTC 规范写法是 `…ffffffZ`，写出继续保持 `Z`。"""
    out = rowschema.temporal_datetime_text("2026-01-02T03:04:05.123456Z", semantics="instant")
    assert out == "2026-01-02T03:04:05.123456Z"


def test_temporal_accepts_legacy_space_separator_and_offsets() -> None:
    """已落库的历史文本（空格分隔、去尾零、`+00:00`）能读，重写即规范形态。"""
    wall = rowschema.temporal_datetime_text("2026-01-02 03:04:05.5", semantics="wall")
    assert wall == "2026-01-02T03:04:05.500000"
    instant = rowschema.temporal_datetime_text("2026-01-02T03:04:05.500000+08:00", semantics="instant")
    assert instant == "2026-01-01T19:04:05.500000Z"


def test_temporal_wall_rejects_timezone_suffix() -> None:
    """语义不混同：墙时值带 `Z`/偏移仍要reject（C.4.3.1 两种语义不许互相猜）。"""
    with pytest.raises(rowschema.RowCodecError, match="不能带时区"):
        rowschema.temporal_datetime_text("2026-01-02T03:04:05.000000Z", semantics="wall")


@pytest.mark.parametrize(
    "text",
    [
        "2026-01-02T03:04:05.1234567",  # 7 位微秒，超出固定精度
        "2026-01-02T03:04:05.Z",
        "2026-01-02 03:04",  # 缺秒
        "2026-01-02T03:04:05.123456+0800",  # 偏移缺冒号
    ],
)
def test_temporal_rejects_malformed_text(text: str) -> None:
    with pytest.raises(rowschema.RowCodecError):
        rowschema.temporal_datetime_text(text, semantics="wall")


# --------------------------------------------------------------------------- #
# 第 10 条：`any` 不再悄悄兼容；内置声明本身不含不可试算的类型名
# --------------------------------------------------------------------------- #
def test_types_compatible_stops_treating_any_as_wildcard() -> None:
    """契约 :996 闭集里没有 `any`；:997 旧声明不获准用于新试算/发布/构建。"""
    assert model_svc._types_compatible("int", "int") is True
    assert model_svc._types_compatible("int", "float") is True
    assert model_svc._types_compatible("float", "int") is False
    assert model_svc._types_compatible("string", "string") is True
    assert model_svc._types_compatible("any", "int") is False
    assert model_svc._types_compatible("int", "any") is False
    assert model_svc._types_compatible("没有这个类型", "int") is False
    assert model_svc._undeclared("any") is True
    assert model_svc._undeclared("没有这个类型") is True
    assert model_svc._undeclared("int") is False


def test_builtin_and_dcg_declarations_stay_in_trial_closed_set() -> None:
    """台账第 10 条：内置算子声明不得再出现 any/json/int64 这类不可试算的类型名。"""
    forbidden = {"any", "json", "int64", "float64", "str"}
    for row in svc.BUILTIN_OPERATORS:
        spec = svc._primitive_spec(row)
        for side in ("input_spec", "output_spec"):
            for field in spec[side]["fields"]:
                assert field.get("type") not in forbidden, (row[0], side, field)
    for side in svc._dcg_schemas():
        for field in side["fields"]:
            assert field.get("type") not in forbidden, field
    for entry in dcg_catalog.CATALOG:
        assert entry.signature and entry.returns, entry.op
        assert entry.returns not in forbidden, entry.op
