# -*- coding: utf-8 -*-
"""契约 §3.3 第 51 条（旧非法声明）的端到端对照：可读保全，新用途一律拒绝。

设计口径（`docs/design/接口契约.md:997`）：「旧非法声明原样保全，但不因此获准用于新试算/
发布/构建」「缺合法适配的新引用明确失败，后续生成合规新版本，不迁移/回填旧版本」。

纯判定与各入口的接线细节在 `tests/unit/test_legacy_decl_gate.py`；这里只证明四件事在
真库 + 真接口上成立：

1. 老版本行照旧存着（`input_schema.type` 仍是裸 `string`），状态也没被改；
2. `POST /operators/{op}/publish` 拒它，且拒的理由是声明缺长度/精度，不是报告失配；
3. 把该算子版本钉进画布后 `POST /models/{id}/publish` 拒它（模型发布=新引用入口）；
4. 构建守卫 `_assert_operator_io_digest` 拒它（用户算子 `u.*` 在运行期没有内联执行
   路径，`compile_snapshot` 必抛 `unsupported_op`，所以构建面只能在这一层单验，理由
   与 `test_build_operator_io_digest.py` 一致）；
5. 跨空间 `POST /workspaces/{wid}/references` 拒它，改成合法声明后可引用（对照组）。

对照组的写法：合法声明走同一个入口，拿到的是**别的**失败码（`operator.test_stale` /
`common.not_ready`）或成功，从而证明拦点是「声明不合法」这一条，不是入口整体坏了。

测试库：`DFC_TEST_DB=dfc_test_t144`（`tests/conftest.py::api_db` 每用例清场）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Awaitable, Callable

from psycopg.types.json import Jsonb

import support
from dfc.build import compiler
from dfc.common import timeutil
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_publish as publish_handlers
from dfc.web.handlers.ext import operator_publish as operator_publish_handlers
from dfc.web.handlers.ext import publication as publication_handlers
from dfc.web.handlers.ext import workspaces as workspace_handlers

OP = "u.admin.op_legacy_gate"
LEGACY_IN = {"fields": [{"name": "order_id", "type": "string"}]}
LEGACY_OUT = {"fields": [{"name": "out", "type": "decimal"}]}
LEGAL_IN = {"fields": [{"name": "order_id", "type": "string(8)"}]}
LEGAL_OUT = {"fields": [{"name": "out", "type": "decimal(12,2)"}]}
SHA = "b" * 64

DOMAIN_ROUTES = [route for route in publication_handlers.ROUTES if "/validate" in route[0]]
DOMAIN_ROUTES += list(model_handlers.ROUTES) + list(publish_handlers.ROUTES)
DOMAIN_ROUTES += list(operator_publish_handlers.ROUTES) + list(workspace_handlers.ROUTES)


# ---- 基础设施（与 test_build_operator_io_digest.py 同构） ------------------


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
    return support.run(coro)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-legacy-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-legacy-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


def _digest(input_schema: dict, output_schema: dict) -> str:
    return operator_service._io_schema_hash(input_schema, output_schema)


async def _seed_operator(
    dsn: str,
    *,
    op: str = OP,
    workspace_id: str = support.TEST_WORKSPACE_ID,
    category_id: str = support.TEST_CATEGORY_ID,
    owner: str = "admin",
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at,"
        " workspace_id, category_id) SELECT %s, u.id, %s, 1, %s, %s, %s"
        "  FROM dfc_user u WHERE u.account = %s",
        (op, "旧声明门禁算子", timeutil.fmt(), workspace_id, category_id, owner),
    )


async def _seed_version(
    dsn: str,
    *,
    op: str = OP,
    version: int = 1,
    status: str = "published",
    input_schema: dict | None = None,
    output_schema: dict | None = None,
) -> str:
    input_schema = LEGACY_IN if input_schema is None else input_schema
    output_schema = LEGACY_OUT if output_schema is None else output_schema
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json, doc,"
        " code, code_sha256, status, test_report, created_at, input_schema, output_schema,"
        " io_schema_sha256) VALUES (%s, %s, 'value', 'one_to_one', %s, '', '', %s, %s,"
        " %s::jsonb, %s, %s::jsonb, %s::jsonb, %s)",
        (
            op,
            version,
            json.dumps({"factor": {"type": "int"}}, ensure_ascii=False),
            SHA,
            status,
            '{"reports": {}}',
            timeutil.fmt(),
            json.dumps(input_schema, ensure_ascii=False),
            json.dumps(output_schema, ensure_ascii=False),
            _digest(input_schema, output_schema),
        ),
    )
    return f"v{version}"


async def _seed_model(dsn: str, model_id: str, *, pinned_version: int = 1) -> None:
    """画布：start → input → operator（钉住算子版本）→ output → end。"""
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', 1, 'draft', 'admin', '', %s, %s, %s, %s)",
        (model_id, "旧声明门禁模型", stamp, stamp, support.TEST_WORKSPACE_ID,
         support.TEST_CATEGORY_ID),
    )
    spec = {
        "operator_ref": {"op": OP, "version": pinned_version},
        "param_bindings": {"factor": {"from_node": "n_start", "output_field": "qty"}},
    }
    for node in support.publish_nodes("n", operator_id="n_mid", operator_spec=spec,
                                      operator_title="旧声明算子", operator_sub=OP):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h,"
            " spec_json) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
            (model_id, node["id"], node["type"], node.get("title") or "", node.get("sub") or "",
             int(node.get("x") or 0), int(node.get("y") or 0), int(node.get("w") or 0),
             int(node.get("h") or 0), json.dumps(node.get("spec") or {}, ensure_ascii=False)),
        )
    for edge in support.publish_edges("n", operator_id="n_mid"):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
            " VALUES (%s, %s, %s, %s, %s)",
            (model_id, edge["id"], edge["from"], edge["to"], edge.get("label") or ""),
        )


async def _seed_workspace(dsn: str, name: str) -> dict:
    """直插一个带分类的源空间（引用只能指向别的空间）。"""
    owner = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s",
                             (support.ADMIN_ACCOUNT,))
    workspace_id = f"ws_{uuid.uuid4().hex[:12]}"
    category_id = f"ct_{uuid.uuid4().hex[:12]}"
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " direction, module_type) VALUES (%s, %s, 'active', 1, %s, now(), 'model', 'business')",
        (workspace_id, name, owner["id"]),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
        " created_by, created_at) VALUES (%s, %s, '默认分类', false, 1, %s, now())",
        (category_id, workspace_id, owner["id"]),
    )
    return {"id": workspace_id, "category_id": category_id}


# ---- 场景一：发布算子版本 --------------------------------------------------


async def _publish_operator(api: support.Api, token: str, op: str, body: dict[str, Any]):
    return await api.post(f"/operators/{op}/publish", token=token,
                          headers={"Idempotency-Key": _key()}, body=body)


async def _scenario_publish(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_operator(dsn)
    await _seed_version(dsn, status="tested")  # v1：裸 string / 裸 decimal，还没发布

    rejected = await _publish_operator(api, admin, OP, {"version": 1, "test_id": "rep_legacy"})
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "operator.not_publishable", rejected.raw
    assert "不获准用于发布" in (rejected.message or ""), rejected.raw
    assert "请生成带显式长度/精度的新版本" in (rejected.message or ""), rejected.raw

    # 可读保全：行还在、状态没被顺手改掉、声明原文没被「修正」成 string(1)
    row = await _fetch_one(
        dsn,
        "SELECT status, input_schema, output_schema FROM dfc_operator_version"
        " WHERE op = %s AND version = 1",
        (OP,),
    )
    assert row is not None, "旧版本行不该因拒绝发布而消失"
    assert row["status"] == "tested", row
    assert row["input_schema"]["fields"][0]["type"] == "string", row
    assert row["output_schema"]["fields"][0]["type"] == "decimal", row

    # 对照组：换成合法声明，同一个入口给出的是「报告失配」而不是声明问题
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json, doc,"
        " code, code_sha256, status, test_report, created_at, input_schema, output_schema,"
        " io_schema_sha256) SELECT op, 2, form, rows_effect, params_json, doc, code,"
        " code_sha256, 'tested', test_report, created_at, %s::jsonb, %s::jsonb, %s"
        "  FROM dfc_operator_version WHERE op = %s AND version = 1",
        (json.dumps(LEGAL_IN, ensure_ascii=False), json.dumps(LEGAL_OUT, ensure_ascii=False),
         _digest(LEGAL_IN, LEGAL_OUT), OP),
    )
    legal = await _publish_operator(api, admin, OP, {"version": 2, "test_id": "rep_legal"})
    assert legal.status == 409, legal.raw
    assert legal.err == "operator.test_stale", legal.raw
    assert "不获准用于发布" not in (legal.message or ""), legal.raw


# ---- 场景二：模型发布（新引用） -------------------------------------------


async def _publish_model(api: support.Api, token: str, model_id: str):
    return await api.post(
        f"/models/{model_id}/publish",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "expected_draft_revision": 1,
        },
    )


async def _scenario_model_publish(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_operator(dsn)
    await _seed_version(dsn)  # 历史已发布版本：声明是裸 string/decimal
    await _seed_model(dsn, "m_legacy_gate")

    rejected = await _publish_model(api, admin, "m_legacy_gate")
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "operator.not_publishable", rejected.raw
    assert "不获准用于发布" in (rejected.message or ""), rejected.raw
    assert await _fetch_one(
        dsn, "SELECT id FROM dfc_build_intent WHERE model_id = %s", ("m_legacy_gate",)
    ) is None, "拒绝必须发生在写构建意图之前"

    # 对照组：把版本行改成合法声明（等价于「生成合规新版本」后再发布）
    await _execute(
        dsn,
        "UPDATE dfc_operator_version SET input_schema = %s::jsonb, output_schema = %s::jsonb,"
        " io_schema_sha256 = %s WHERE op = %s AND version = 1",
        (json.dumps(LEGAL_IN, ensure_ascii=False), json.dumps(LEGAL_OUT, ensure_ascii=False),
         _digest(LEGAL_IN, LEGAL_OUT), OP),
    )
    ok = await _publish_model(api, admin, "m_legacy_gate")
    assert ok.status == 200, ok.raw
    intent = await _fetch_one(
        dsn,
        "SELECT frozen_candidates FROM dfc_build_intent WHERE model_id = %s",
        ("m_legacy_gate",),
    )
    assert intent is not None, "合法声明应当能冻结出构建意图"
    candidates = intent["frozen_candidates"]
    candidates = candidates if isinstance(candidates, list) else json.loads(candidates)
    assert candidates and candidates[0]["op"] == OP, candidates


# ---- 场景三：构建守卫 ------------------------------------------------------


def _frozen(digest: str) -> list[dict[str, Any]]:
    return [{"op": OP, "version": "v1", "code_sha256": SHA, "io_schema_sha256": digest}]


async def _guard(dsn: str, candidates: list[dict[str, Any]]) -> None:
    db = Database(dsn, name="dfc-test-legacy-guard", min_size=1, max_size=2)
    await db.open()
    try:
        await compiler._assert_operator_io_digest(db, candidates)
    finally:
        await db.close()


async def _guard_error(dsn: str, candidates: list[dict[str, Any]]) -> compiler.CompileError:
    try:
        await _guard(dsn, candidates)
    except compiler.CompileError as error:
        return error
    raise AssertionError("构建守卫没有拒绝旧非法声明")


async def _scenario_build_guard(api: support.Api, dsn: str) -> None:
    await api.ready_token()
    await _seed_operator(dsn)
    await _seed_version(dsn)  # 摘要三层一致，但声明本身缺长度/精度

    legacy = await _guard_error(dsn, _frozen(_digest(LEGACY_IN, LEGACY_OUT)))
    assert legacy.kind == "bad_spec", legacy.message
    assert "不获准用于构建" in legacy.message, legacy.message

    await _execute(
        dsn,
        "UPDATE dfc_operator_version SET input_schema = %s::jsonb, output_schema = %s::jsonb,"
        " io_schema_sha256 = %s WHERE op = %s AND version = 1",
        (json.dumps(LEGAL_IN, ensure_ascii=False), json.dumps(LEGAL_OUT, ensure_ascii=False),
         _digest(LEGAL_IN, LEGAL_OUT), OP),
    )
    # 对照组：合法声明直接通过守卫（不抛）
    await _guard(dsn, _frozen(_digest(LEGAL_IN, LEGAL_OUT)))


# ---- 场景四：跨空间新引用 --------------------------------------------------


async def _create_reference(api: support.Api, token: str, target_workspace_id: str, body: dict):
    return await api.post(
        f"/workspaces/{target_workspace_id}/references",
        token=token,
        headers={"Idempotency-Key": _key()},
        body=body,
    )


async def _scenario_reference(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "旧声明源空间")
    await _seed_operator(dsn, workspace_id=source["id"], category_id=source["category_id"])
    await _seed_version(dsn)

    consumer = await api.post("/workspaces", token=admin,
                              headers={"Idempotency-Key": _key()},
                              body={"name": "旧声明用空间", "direction": "model"})
    assert consumer.status == 201, consumer.raw
    target_id = consumer.data["id"]

    body = {
        "source_workspace_id": source["id"],
        "source_asset_kind": "operator",
        "source_asset_id": OP,
        "source_version_id": "1",
        "target_module": "model",
    }
    rejected = await _create_reference(api, admin, target_id, body)
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "operator.not_publishable", rejected.raw
    assert "不获准用于新引用" in (rejected.message or ""), rejected.raw
    assert await _fetch_one(
        dsn, "SELECT id FROM dfc_workspace_reference WHERE target_workspace_id = %s",
        (target_id,)
    ) is None, "拒绝必须发生在写引用行之前"

    # 对照组：改成合法声明后同一引用可建（201），证明拦点是声明
    await _execute(
        dsn,
        "UPDATE dfc_operator_version SET input_schema = %s::jsonb, output_schema = %s::jsonb,"
        " io_schema_sha256 = %s WHERE op = %s AND version = 1",
        (json.dumps(LEGAL_IN, ensure_ascii=False), json.dumps(LEGAL_OUT, ensure_ascii=False),
         _digest(LEGAL_IN, LEGAL_OUT), OP),
    )
    created = await _create_reference(api, admin, target_id, body)
    assert created.status == 201, created.raw
    assert created.data["source_asset_kind"] == "operator", created.data


# ---- 用例 ------------------------------------------------------------------


def test_publish_rejects_legacy_declaration(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _with_api(api_db, _scenario_publish))


def test_model_publish_rejects_legacy_declaration(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _with_api(api_db, _scenario_model_publish))


def test_build_guard_rejects_legacy_declaration(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _with_api(api_db, _scenario_build_guard))


def test_reference_rejects_legacy_declaration(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(lambda: _with_api(api_db, _scenario_reference))


async def _with_api(dsn: str, scenario) -> None:
    async with support.running_api(dsn) as api:
        await scenario(api, dsn)
