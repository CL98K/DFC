# -*- coding: utf-8 -*-
"""契约 §3.3 第 51 条：旧非法声明「可读保全，但新用途必须合法适配」的门禁用例。

口径（`docs/design/接口契约.md:997`）：「试算、参数/options、构建和实际执行同样检查
范围/精度/长度，不能只在写声明时校验」「旧非法声明原样保全，但不因此获准用于新试算/
发布/构建」「缺合法适配的新引用明确失败，后续生成合规新版本，不迁移/回填旧版本」。

写路径严格化之前，版本行里存着裸 `string` / `decimal`（没有长度/精度）。这些行今天
仍然要能读、能列、能当历史看，所以 `fieldtype.parse_type` 保持宽容；但凡是「拿它去干
新事情」的入口都要 fail closed：

* 发布算子版本 —— `dfc/services/operator/operator.py::publish_operator`；
* 模型发布（把算子版本钉进依赖）—— `dfc/services/publication/gate.py::_operator_pins`；
* 构建（构建意图里的冻结算子版本）—— `dfc/build/compiler.py::_assert_operator_io_digest`；
* 跨空间新引用 —— `dfc/services/workspace/reference.py::_version_contract`。

新试算这一入口原本就查（`operator.py::_run_checks` 的第一关），本文件用一条对照确认它
和上面四处用的是同一套判定与文案。

四处判定共用 `operator.version_declaration_problem`（纯函数），所以这里既测这个判定
本身，也测四个入口真的调到了它——只测纯函数证明不了「入口接上了」。数据库/HTTP 的
端到端对照在 `tests/integration/test_legacy_decl_gate.py`。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import support
from dfc.build import compiler
from dfc.common.errors import ApiError
from dfc.services.operator import operator as svc
from dfc.services.publication import gate as gate_service
from dfc.services.workspace import reference as reference_service

OP = "u.admin.op_legacy"


def _schema(*types: str) -> dict[str, Any]:
    return {"fields": [{"name": f"f{index}", "type": text} for index, text in enumerate(types)]}


# --------------------------------------------------------------------------- #
# 判定函数本身：只认「缺长度/精度」，不接管类型是否合法
# --------------------------------------------------------------------------- #
def test_version_declaration_problem_flags_bare_text() -> None:
    problem = svc.version_declaration_problem(
        _schema("string"), _schema("string(16)"), purpose="发布"
    )
    assert problem is not None
    assert "不接受裸 string" in problem, problem
    assert "不获准用于发布" in problem, problem
    assert "请生成带显式长度/精度的新版本" in problem, problem


def test_version_declaration_problem_flags_bare_decimal_on_output() -> None:
    problem = svc.version_declaration_problem(
        _schema("decimal(10,2)"), _schema("decimal"), purpose="构建"
    )
    assert problem is not None
    assert "出参字段 f0" in problem, problem
    assert "不接受裸 decimal" in problem, problem
    assert "不获准用于构建" in problem, problem


def test_version_declaration_problem_flags_nested_sizes() -> None:
    """嵌套在 `list<>` / `object<>` 里的裸类型同样缺适配（长度精度是递归属性）。"""
    problem = svc.version_declaration_problem(
        _schema("list<string>"), _schema("object<a:decimal>"), purpose="新引用"
    )
    assert problem is not None
    assert "元素类型" in problem or "成员 a" in problem, problem


def test_version_declaration_problem_passes_legal_declarations() -> None:
    assert svc.version_declaration_problem(
        _schema("string(32)", "decimal(12,2)", "int"),
        _schema("string(64)", "bool"),
        purpose="发布",
    ) is None


def test_version_declaration_problem_ignores_broken_structure() -> None:
    """声明结构本身坏掉不在这里判：那是各入口自己的 `common.not_ready` / `bad_spec`。

    这里只负责「类型名合法但缺长度精度」这一种；混在一起会让历史坏行在四个入口给出
    互相矛盾的错误码。
    """
    assert svc.version_declaration_problem(None, None, purpose="发布") is None
    assert svc.version_declaration_problem({"fields": "not-a-list"}, {}, purpose="发布") is None
    assert svc.version_declaration_problem(_schema("没有这个类型"), {}, purpose="发布") is None


def test_trial_message_keeps_default_purpose() -> None:
    """试算入口不传 `purpose`，文案仍是「新试算」（既有用例与前端提示都按这句读）。"""
    problem = svc._sized_declaration_problem(_schema("string"), "入参")
    assert problem is not None
    assert "不获准用于新试算" in problem, problem


# --------------------------------------------------------------------------- #
# 入口一：发布算子版本
# --------------------------------------------------------------------------- #
class _FakeConn:
    """只喂 `publish_operator` 到「发布」这一关为止的假连接。"""

    def __init__(self, *, version_row: dict[str, Any]) -> None:
        self.version_row = version_row

    async def fetch_one(self, sql: str, params: tuple = ()) -> dict[str, Any] | None:
        if "FROM dfc_operator WHERE" in sql:
            return {"op": OP, "deleted_at": None}
        if "FROM dfc_operator_version" in sql:
            return dict(self.version_row)
        return None

    async def fetch_all(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        return []


def _version_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "version": 1,
        "form": "apply",
        "rows_effect": "one_to_one",
        "params_json": {},
        "code_sha256": "c" * 64,
        "status": "tested",
        "test_report": {"reports": {}},
        "published_test_id": None,
        "input_schema": _schema("string(8)"),
        "output_schema": _schema("string(8)"),
        "io_schema_sha256": "d" * 64,
    }
    row.update(overrides)
    return row


def _publish(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]) -> Any:
    # `_model_reader(conn)` 是同步的，返回 (one, all_) 两个查询函数。
    monkeypatch.setattr(svc, "_model_reader", lambda conn: (conn.fetch_one, conn.fetch_all))
    conn = _FakeConn(version_row=row)
    return support.run(
        lambda: svc.publish_operator(
            conn, {"id": "u_1", "role": "super"}, OP, {"version": 1, "test_id": "rep_1"}
        )
    )


def test_operator_publish_rejects_legacy_declaration(monkeypatch: pytest.MonkeyPatch) -> None:
    legacy = _version_row(input_schema=_schema("string"), output_schema=_schema("decimal"))
    with pytest.raises(ApiError) as caught:
        _publish(monkeypatch, legacy)
    assert caught.value.err == "operator.not_publishable", caught.value.message
    assert "不获准用于发布" in caught.value.message, caught.value.message


def test_operator_publish_moves_past_gate_for_legal_declaration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """合法声明不再被这条门禁拦；后面卡在隔离环境上，证明拦点顺序没被改坏。"""
    monkeypatch.setattr(svc.sandbox, "sandbox_available", lambda: False)
    with pytest.raises(ApiError) as caught:
        _publish(monkeypatch, _version_row())
    assert caught.value.err == "common.not_ready", caught.value.message


# --------------------------------------------------------------------------- #
# 入口二：模型发布冻结算子指纹
# --------------------------------------------------------------------------- #
async def _pins(rows: list[dict[str, Any]], pins: set[tuple[str, int]]) -> dict:
    source = _all_source(rows)
    return await gate_service._operator_pins(source, pins)


class _all_source:
    """`gate._all` → `scope.rows` → `source.fetch_all`。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def fetch_all(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        assert "dfc_operator_version" in sql, sql
        return [dict(row) for row in self.rows]


def _pin_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "op": OP,
        "version": 1,
        "code_sha256": "c" * 64,
        "input_schema": _schema("string(8)"),
        "output_schema": _schema("string(8)"),
    }
    row.update(overrides)
    return row


def test_model_publish_pins_reject_legacy_declaration() -> None:
    rows = [_pin_row(output_schema=_schema("decimal"))]
    with pytest.raises(ApiError) as caught:
        support.run(lambda: _pins(rows, {(OP, 1)}))
    assert caught.value.err == "operator.not_publishable", caught.value.message
    assert "不获准用于发布" in caught.value.message, caught.value.message


def test_model_publish_pins_keep_entry_shape() -> None:
    entries = support.run(lambda: _pins([_pin_row()], {(OP, 1)}))
    assert entries == {(OP, 1): {"id": OP, "version": "v1", "sha256": "c" * 64}}, entries


def test_model_publish_pins_ignore_unpinned_rows() -> None:
    """只核请求的 `(op, version)`：同 op 其它版本的旧声明不该殃及本次发布。"""
    rows = [_pin_row(version=2, input_schema=_schema("string"))]
    assert support.run(lambda: _pins(rows, {(OP, 1)})) == {}


# --------------------------------------------------------------------------- #
# 入口三：构建期核对冻结算子版本
# --------------------------------------------------------------------------- #
class _db:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row

    async def fetch_one(self, sql: str, params: tuple = ()) -> dict[str, Any] | None:
        return None if self.row is None else dict(self.row)


def _in_out(input_schema: dict, output_schema: dict) -> str:
    return svc._io_schema_hash(input_schema, output_schema)


def _frozen(digest: str, *, op: str = OP) -> list[dict[str, Any]]:
    return [{"op": op, "version": "v1", "code_sha256": "c" * 64, "io_schema_sha256": digest}]


def test_build_guard_rejects_legacy_declaration() -> None:
    legacy_in = _schema("string")
    row = {
        "input_schema": legacy_in,
        "output_schema": _schema("string(8)"),
        "io_schema_sha256": _in_out(legacy_in, _schema("string(8)")),
    }
    # 摘要三层一致（声明没被改过），但声明本身不合规：构建仍要 fail closed
    db = _db(row)
    digest = row["io_schema_sha256"]
    with pytest.raises(compiler.CompileError) as caught:
        support.run(lambda: compiler._assert_operator_io_digest(db, _frozen(digest)))
    assert caught.value.kind == "bad_spec", caught.value.message
    assert "不获准用于构建" in caught.value.message, caught.value.message


def test_build_guard_passes_legal_declaration() -> None:
    in_schema, out_schema = _schema("string(8)"), _schema("decimal(12,2)")
    digest = _in_out(in_schema, out_schema)
    row = {"input_schema": in_schema, "output_schema": out_schema, "io_schema_sha256": digest}
    support.run(lambda: compiler._assert_operator_io_digest(_db(row), _frozen(digest)))


# --------------------------------------------------------------------------- #
# 入口四：跨空间新引用
# --------------------------------------------------------------------------- #
class _ContractDb:
    """`_version_contract` 只发一条 SELECT（`scope.row` → `fetch_one`）。"""

    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row
        self.sql = ""

    async def fetch_one(self, sql: str, params: tuple = ()) -> dict[str, Any] | None:
        self.sql = sql
        return None if self.row is None else dict(self.row)


def _contract_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "status": "published",
        "form": "apply",
        "rows_effect": "one_to_one",
        "code_sha256": "c" * 64,
        "input_schema": _schema("string(8)"),
        "output_schema": _schema("string(8)"),
        "params_json": {},
    }
    row.update(overrides)
    return row


def test_reference_rejects_legacy_operator_declaration() -> None:
    db = _ContractDb(_contract_row(input_schema=_schema("string")))
    with pytest.raises(ApiError) as caught:
        support.run(lambda: reference_service._version_contract(db, "operator", OP, "1"))
    assert caught.value.err == "operator.not_publishable", caught.value.message
    assert "不获准用于新引用" in caught.value.message, caught.value.message
    # 声明列必须随同一条 SELECT 取回，否则判定拿不到输入
    assert "input_schema" in db.sql and "output_schema" in db.sql, db.sql


def test_reference_passes_legal_operator_declaration() -> None:
    db = _ContractDb(_contract_row())
    found = support.run(lambda: reference_service._version_contract(db, "operator", OP, "1"))
    assert found["status"] == "published" and found["input_schema"] == _schema("string(8)")


def test_reference_query_stays_unchanged_for_models() -> None:
    """模型版本行没有声明列，SQL 不该为它多查（否则 UndefinedColumn）。"""
    db = _ContractDb({"status": "published", "package_ref": "p", "fp_source": "s",
                      "fp_package": "p", "fp_env": "e", "snapshot_id": "s"})
    support.run(lambda: reference_service._version_contract(db, "model", "m_1", "v1"))
    assert "input_schema" not in db.sql, db.sql


def test_build_guard_still_skips_platform_assets() -> None:
    """内置 / DCG 版本行没有「用户可变声明」，本检查不得把它们判死（读路径容忍）。"""
    support.run(
        lambda: compiler._assert_operator_io_digest(
            _db({}), [{"op": "$upper", "version": "v1", "code_sha256": "c" * 64}]
        )
    )

def test_trial_entry_still_rejects_legacy_declaration(monkeypatch: pytest.MonkeyPatch) -> None:
    """第五个入口（新试算）：第一关就失败，且用的是同一套判定/文案。

    `tests/unit/test_builtin_types.py:93` 已覆盖「入参裸 string」；这里补的是「出参裸
    decimal」——它与本卡新增的三处入口共用 `version_declaration_problem` 的判定路径，
    保证试算侧的文案不会因为 `purpose` 参数而漂移。
    """

    def _boom(**kwargs: object) -> object:
        raise AssertionError("声明不合规时不得进入样例试算")

    monkeypatch.setattr(svc.sandbox, "run_operator", _boom)
    checks, _, _ = svc._run_checks(
        form="apply",
        rows_effect="one_to_one",
        params_schema={},
        params={},
        input_schema=_schema("string(8)"),
        output_schema=_schema("decimal"),
        expected_scalar_schema=None,
        target_field=None,
        sample_rows=[{"f0": "x"}],
        code_path=Path("unused.py"),
    )
    assert checks[0]["name"] == svc._CHECK_SCHEMA and checks[0]["ok"] is False, checks
    assert "不获准用于新试算" in checks[0]["detail"], checks[0]
