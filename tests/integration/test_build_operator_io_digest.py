# -*- coding: utf-8 -*-
"""构建面核算子 IO 声明摘要（差异 D-263）。

设计口径（`docs/design/数织云DFC架构设计.md:4318`）：「历史摘要为 NULL 表示声明来源/
摘要未确认，GET 保留 null；**新试算、发布、构建及新执行绑定该版本均 fail closed**，
不自动用当前模型、报告或最新版本补齐。」

为什么要有这组用例：发布期把算子的 `io_schema_sha256` 冻进
`dfc_build_intent.frozen_candidates`（`dfc/services/model/publish.py::_frozen_candidates`），
构建期再核「冻结值 == 版本行现值 == 由版本行内声明复算值」三者一致
（`dfc/build/compiler.py::_assert_operator_io_digest`，由
`dfc/runtime/worker/build_consumer.py::consume_once` 在建包前调用）。

只核其中两层都不够：只比冻结值与行值看不出「声明与摘要一起被改」，只比声明与摘要
又拿不到「发布时到底冻的是哪一版声明」，所以必须三层同时核。

两条路径都覆盖：

* 发布期守卫：真走 `POST /models/{id}/publish`；
* 构建期守卫：直接调 `_assert_operator_io_digest`（用户算子 `u.*` 在运行期没有内联
  执行路径，`compile_snapshot` 一定抛 `unsupported_op`，所以核验本身只能在这一层
  单独验），`consume_once` 整链另用「只含内置算子的模型」证明不受影响。

测试库：`DFC_TEST_DB=dfc_test_io_digest`（`tests/conftest.py::api_db` 每用例清场）。
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import pytest
from psycopg.types.json import Jsonb

import support
from dfc.build import compiler
from dfc.common import timeutil
from dfc.runtime.worker import build_consumer
from dfc.services.model import publish as model_publish  # noqa: F401  （守住模块可导入）
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_publish as publish_handlers
from dfc.web.handlers.ext import publication as publication_handlers

MODEL_ID = "m_io_digest"
VERSION = "v1"
OWNER = "io-digest-builder:1"

OP = "u.admin.op_digest"
SHA_V1 = "a" * 64

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
    {"name": "name", "type": "string(32)"},
]

#: 声明与摘要都取服务层同一个函数，测试里不手算摘要（手算等于把实现抄一遍）。
#: 类型带长度/精度：契约 §3.3 第 51 条要求「新发布/新构建」只能用合法适配的声明，
#: 裸 `string` 属于「可读但不可再用于新用途」的历史写法，放这里会让本组摘要用例
#: 先撞上第 51 条门禁（该门禁自己的对照用例见 `test_legacy_decl_gate.py`）。
IN_SCHEMA = {"fields": [{"name": "order_id", "type": "string(8)", "nullable": True}]}
OUT_SCHEMA = {"fields": [{"name": "out", "type": "string(8)", "nullable": True}]}
IO_SHA = operator_service._io_schema_hash(IN_SCHEMA, OUT_SCHEMA)
OTHER_SHA = "0" * 64

DOMAIN_ROUTES = [route for route in publication_handlers.ROUTES if "/validate" in route[0]]
DOMAIN_ROUTES += list(model_handlers.ROUTES) + list(publish_handlers.ROUTES)


# ---- 基础设施 ------------------------------------------------------------


def _key() -> str:
    return str(uuid.uuid4())


def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for route in app_module.ROUTES:
        if route not in merged:
            merged.append(route)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(coro: Callable[[], Awaitable[Any]]) -> Any:
    """Windows 上必须 SelectorEventLoop，交给 `support.run` 兜住。"""
    return support.run(coro)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-io-digest-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-io-digest-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _seed_operator(dsn: str, *, io_schema_sha256: str | None = IO_SHA) -> None:
    """造一条已发布的自建算子（声明非空、摘要可指定/可留 NULL）。"""
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at,"
        " workspace_id, category_id) SELECT %s, u.id, %s, 1, %s, 'ws_test', 'cat_test'"
        "  FROM dfc_user u WHERE u.account = 'admin'",
        (OP, "摘要核验算子", stamp),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json, doc,"
        " code, code_sha256, status, test_report, created_at, input_schema, output_schema,"
        " io_schema_sha256) VALUES (%s, 1, 'value', 'one_to_one', %s, '', '', %s,"
        " 'published', %s::jsonb, %s, %s::jsonb, %s::jsonb, %s)",
        (
            OP,
            json.dumps({"factor": {"type": "int"}}, ensure_ascii=False),
            SHA_V1,
            '{"reports": {}}',
            stamp,
            json.dumps(IN_SCHEMA, ensure_ascii=False),
            json.dumps(OUT_SCHEMA, ensure_ascii=False),
            io_schema_sha256,
        ),
    )


async def _patch_version(
    dsn: str,
    *,
    io_schema_sha256: str | None = IO_SHA,
    input_schema: dict[str, Any] | None = None,
) -> None:
    """模拟「发布之后版本行被就地改过」。"""
    await _execute(
        dsn,
        "UPDATE dfc_operator_version SET io_schema_sha256 = %s, input_schema = %s::jsonb"
        " WHERE op = %s AND version = 1",
        (
            io_schema_sha256,
            json.dumps(IN_SCHEMA if input_schema is None else input_schema, ensure_ascii=False),
            OP,
        ),
    )


def _pinned() -> dict[str, Any]:
    return {
        "operator_ref": {"op": OP, "version": 1},
        "param_bindings": {"factor": {"from_node": "n_start", "output_field": "qty"}},
    }


def _frozen(**overrides: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "op": OP,
        "version": VERSION,
        "code_sha256": SHA_V1,
        "io_schema_sha256": IO_SHA,
    }
    item.update(overrides)
    for key, value in list(item.items()):
        if value is None:
            item.pop(key)
    return item


async def _seed_model(dsn: str, model_id: str, *, spec: dict[str, Any]) -> None:
    """造「未走接口、直接落库」的模型（发布门禁能读到节点与边）。"""
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', 1, 'draft', 'admin', '', %s, %s, 'ws_test', 'cat_test')",
        (model_id, "摘要核验模型", stamp, stamp),
    )
    for node in support.publish_nodes(
        "n",
        operator_id="n_mid",
        operator_spec=dict(spec),
        operator_title="钉版本算子",
        operator_sub=OP,
    ):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h,"
            " spec_json) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
            (
                model_id,
                node["id"],
                node["type"],
                node.get("title") or "",
                node.get("sub") or "",
                int(node.get("x") or 0),
                int(node.get("y") or 0),
                int(node.get("w") or 0),
                int(node.get("h") or 0),
                json.dumps(node.get("spec") or {}, ensure_ascii=False),
            ),
        )
    for edge in support.publish_edges("n", operator_id="n_mid"):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
            " VALUES (%s, %s, %s, %s, %s)",
            (model_id, edge["id"], edge["from"], edge["to"], edge.get("label") or ""),
        )


def _snapshot(*, threshold: str = "10") -> dict[str, Any]:
    """发布接口写进 `snapshot_json` 的形状（照抄 `test_runtime_build_consumer.py::_snapshot`）。"""
    nodes = [
        {"id": "s1", "type": "start", "title": "", "sub": "", "x": 0, "y": 0,
         "w": 100, "h": 40, "spec": {}},
        {"id": "v1", "type": "vtable", "title": "源表", "sub": "", "x": 0, "y": 100,
         "w": 160, "h": 90, "spec": {"fields": FIELDS}},
        {"id": "op1", "type": "operator", "title": "过滤", "sub": "", "x": 0, "y": 220,
         "w": 160, "h": 70, "spec": {"op": "filter", "expr": f"$.amount > {threshold}"}},
        {"id": "v2", "type": "vtable", "title": "中间表", "sub": "", "x": 0, "y": 320,
         "w": 160, "h": 90, "spec": {"fields": FIELDS}},
        {"id": "out1", "type": "output", "title": "出口", "sub": "", "x": 0, "y": 440,
         "w": 160, "h": 70, "spec": {"fields": ["id", "amount"]}},
    ]
    edges = [
        {"id": "e1", "from": "s1", "to": "v1", "label": ""},
        {"id": "e2", "from": "v1", "to": "op1", "label": ""},
        {"id": "e3", "from": "op1", "to": "v2", "label": ""},
        {"id": "e4", "from": "v2", "to": "out1", "label": ""},
    ]
    return {
        "model": {
            "id": MODEL_ID,
            "name": "摘要核验模型",
            "version": VERSION,
            "owner": "io-test",
            "desc": "",
        },
        "draft_revision": 3,
        "nodes": nodes,
        "edges": edges,
        "frozen_at": timeutil.fmt(),
    }


async def _seed_intent(dsn: str, *, frozen_candidates: Any) -> str:
    """造「发布接口写过的那三行」：模型 + 版本(building) + 意图(pending)。"""
    stamp = timeutil.fmt()
    intent = "bld_io_digest"
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, 'v0', 3, 'draft', 'io-test', NULL, %s, %s, 'ws_test', 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (MODEL_ID, "摘要核验模型", stamp, stamp),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_model_version (model_id, version, status, owner, note, build_id,"
        " created_at, workspace_id) VALUES (%s, %s, 'building', 'io-test', NULL, 'bld_seed',"
        " %s, 'ws_test')",
        (MODEL_ID, VERSION, stamp),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version,"
        " owner_instance_id, frozen_candidates, snapshot_json, state, attempt, created_at,"
        " updated_at) VALUES (%s, %s, 3, %s, 'api:1', %s, %s, 'pending', 0, %s, %s)",
        (intent, MODEL_ID, VERSION, Jsonb(frozen_candidates), Jsonb(_snapshot()), stamp, stamp),
    )
    return intent


async def _consume(dsn: str, root: Path) -> list[Any]:
    db = Database(dsn, name="io-digest-consumer", min_size=1, max_size=2)
    await db.open()
    try:
        return await build_consumer.consume_once(db, owner_instance_id=OWNER, root=root)
    finally:
        await db.close()


async def _version_row(dsn: str) -> dict[str, Any] | None:
    return await _fetch_one(
        dsn,
        "SELECT status, fail_reason FROM dfc_model_version WHERE model_id = %s AND version = %s",
        (MODEL_ID, VERSION),
    )


async def _guard(dsn: str, candidates: Any) -> None:
    db = Database(dsn, name="dfc-test-io-digest-guard", min_size=1, max_size=2)
    await db.open()
    try:
        await compiler._assert_operator_io_digest(db, candidates)
    finally:
        await db.close()


async def _guard_raises(dsn: str, candidates: Any) -> compiler.CompileError:
    db = Database(dsn, name="dfc-test-io-digest-guard", min_size=1, max_size=2)
    await db.open()
    try:
        with pytest.raises(compiler.CompileError) as caught:
            await compiler._assert_operator_io_digest(db, candidates)
        return caught.value
    finally:
        await db.close()


# ---- 发布期：(a) 冻结摘要 ------------------------------------------------


async def _scenario_publish_freezes_digest(dsn: str) -> None:
    await _seed_operator(dsn)
    await _seed_model(dsn, "mdl_digest_freeze", spec=_pinned())

    async with support.running_api(dsn) as api:
        admin = await api.ready_token()
        res = await api.post(
            "/models/mdl_digest_freeze/publish",
            token=admin,
            body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
    assert res.status == 200, res.raw

    frozen = await _fetch_one(
        dsn,
        "SELECT frozen_candidates FROM dfc_build_intent WHERE model_id = %s",
        ("mdl_digest_freeze",),
    )
    assert frozen is not None, "发布成功必须留下构建意图"
    assert frozen["frozen_candidates"] == [
        {"op": OP, "version": VERSION, "code_sha256": SHA_V1, "io_schema_sha256": IO_SHA}
    ], frozen["frozen_candidates"]


async def _scenario_null_digest_blocks_publish(dsn: str) -> None:
    await _seed_operator(dsn, io_schema_sha256=None)
    await _seed_model(dsn, "mdl_digest_null", spec=_pinned())

    async with support.running_api(dsn) as api:
        admin = await api.ready_token()
        res = await api.post(
            "/models/mdl_digest_null/publish",
            token=admin,
            body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
    assert res.status == 409, res.raw
    assert res.err == "model.not_publishable", res.raw
    assert "IO 声明摘要" in str(res.message), res.raw
    assert "重新保存该版本" in str(res.message), res.raw

    intent = await _fetch_one(
        dsn, "SELECT id FROM dfc_build_intent WHERE model_id = %s", ("mdl_digest_null",)
    )
    assert intent is None, "摘要未确认时不能留下构建意图（否则构建期要替发布期兜底）"


# ---- 构建期：(b) 三层一致核验 --------------------------------------------


async def _scenario_digest_consistent(dsn: str) -> None:
    await _seed_operator(dsn)

    async with Database(dsn, name="dfc-test-io-digest-compile", min_size=1, max_size=2) as db:
        snapshot_obj = compiler.parse_snapshot(_snapshot(), model_id=MODEL_ID)
        before = compiler.compile_snapshot(snapshot_obj, target_version=VERSION).package_bytes()
        await compiler._assert_operator_io_digest(db, [_frozen()])
        after = compiler.compile_snapshot(snapshot_obj, target_version=VERSION).package_bytes()

    assert before == after, "新增核验是纯读，不得改变编译产物"
    assert after


async def _scenario_tampered_digest(dsn: str) -> None:
    await _seed_operator(dsn)
    await _patch_version(dsn, io_schema_sha256=OTHER_SHA)

    error = await _guard_raises(dsn, [_frozen()])
    assert error.kind == "bad_spec"
    assert "IO 声明摘要在发布后被改动" in error.message, error.message


async def _scenario_tampered_schema(dsn: str) -> None:
    await _seed_operator(dsn)
    # 摘要没动，声明被改（摘要本就是声明算出来的，改一边必然对不上）
    changed = {"fields": [{"name": "in", "type": "string(16)", "nullable": True}]}
    await _patch_version(dsn, input_schema=changed)

    error = await _guard_raises(dsn, [_frozen()])
    assert error.kind == "bad_spec"
    assert "IO 声明与登记摘要不一致" in error.message, error.message


async def _scenario_legacy_intent(dsn: str) -> None:
    await _seed_operator(dsn)

    error = await _guard_raises(dsn, [_frozen(io_schema_sha256=None)])
    assert error.kind == "bad_spec"
    assert "重新发布模型" in error.message, error.message


async def _scenario_missing_version(dsn: str) -> None:
    await _seed_operator(dsn)

    error = await _guard_raises(dsn, [_frozen(version="v9")])
    assert error.kind == "bad_spec"
    assert "已不存在" in error.message, error.message


async def _scenario_builtin_skipped(dsn: str) -> None:
    """内置算子不进冻结集合（发布期就不冻），核验必须直接放行。"""
    await _seed_operator(dsn)
    await _guard(
        dsn,
        [
            {"op": "filter", "version": VERSION, "code_sha256": SHA_V1},
            {"op": "clean", "version": VERSION, "code_sha256": SHA_V1},
        ],
    )


async def _scenario_legacy_dict_shape(dsn: str) -> None:
    """旧的 `{"operators": [...]}` 形状仍被认（既有意图行不因本检查整批作废）。"""
    await _seed_intent(dsn, frozen_candidates={"operators": []})
    results = await _consume(dsn, Path(__file__).parent / ".tmp-io-digest-dict")
    assert len(results) == 1, results
    assert results[0].status == "built", results[0].to_json()


# ---- 整链：consume_once 上 fail closed 与「内置算子不受影响」 ---------------


async def _scenario_consume_tampered(dsn: str) -> None:
    await _seed_operator(dsn)
    await _patch_version(dsn, io_schema_sha256=OTHER_SHA)
    await _seed_intent(dsn, frozen_candidates=[_frozen()])

    results = await _consume(dsn, Path(__file__).parent / ".tmp-io-digest-consume")
    assert len(results) == 1, results
    assert results[0].status == "failed", results[0].to_json()
    assert results[0].reason == "bad_spec", results[0].to_json()
    assert "[bad_spec]" in str(results[0].detail), results[0].detail

    row = await _version_row(dsn)
    assert row is not None and row["status"] == "failed", row
    assert "[bad_spec]" in str(row["fail_reason"]), row["fail_reason"]


async def _scenario_consume_legacy(dsn: str) -> None:
    await _seed_operator(dsn)
    await _seed_intent(dsn, frozen_candidates=[_frozen(io_schema_sha256=None)])

    results = await _consume(dsn, Path(__file__).parent / ".tmp-io-digest-legacy")
    assert len(results) == 1, results
    assert results[0].status == "failed", results[0].to_json()
    assert results[0].reason == "bad_spec", results[0].to_json()
    assert "重新发布模型" in str(results[0].detail), results[0].detail


async def _scenario_consume_builtin_only(dsn: str) -> None:
    """不含自建算子的模型（只有内置 filter）照常构建。"""
    await _seed_intent(dsn, frozen_candidates=[])

    results = await _consume(dsn, Path(__file__).parent / ".tmp-io-digest-builtin")
    assert len(results) == 1, results
    assert results[0].status == "built", results[0].to_json()

    row = await _version_row(dsn)
    assert row is not None and row["status"] == "built", row


# ---- 入口 ----------------------------------------------------------------


def test_publish_freezes_operator_io_digest(api_db: str, monkeypatch: Any) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _scenario_publish_freezes_digest(api_db))


def test_publish_rejects_null_operator_digest(api_db: str, monkeypatch: Any) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _scenario_null_digest_blocks_publish(api_db))


def test_guard_passes_on_consistent_digest(api_db: str) -> None:
    _run(lambda: _scenario_digest_consistent(api_db))


def test_guard_rejects_tampered_digest(api_db: str) -> None:
    _run(lambda: _scenario_tampered_digest(api_db))


def test_guard_rejects_tampered_schema(api_db: str) -> None:
    _run(lambda: _scenario_tampered_schema(api_db))


def test_guard_rejects_legacy_intent(api_db: str) -> None:
    _run(lambda: _scenario_legacy_intent(api_db))


def test_guard_rejects_missing_version(api_db: str) -> None:
    _run(lambda: _scenario_missing_version(api_db))


def test_guard_skips_builtin_operators(api_db: str) -> None:
    _run(lambda: _scenario_builtin_skipped(api_db))


def test_consume_accepts_legacy_dict_shape(api_db: str) -> None:
    _run(lambda: _scenario_legacy_dict_shape(api_db))


def test_consume_fails_closed_on_tampered_digest(api_db: str) -> None:
    _run(lambda: _scenario_consume_tampered(api_db))


def test_consume_fails_closed_on_legacy_intent(api_db: str) -> None:
    _run(lambda: _scenario_consume_legacy(api_db))


def test_consume_builds_builtin_only_model(api_db: str) -> None:
    _run(lambda: _scenario_consume_builtin_only(api_db))