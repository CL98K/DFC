"""算子引用必须绑定到不可变的已发布版本（契约 §9.3 `:845`）。

覆盖：

* `spec.operator_ref` 形状是前端真实写入的形状（`ModelDetail.vue`），保存、发布门禁、
  发布冻结、`resource_version_refs` 四条路径必须认它；旧形状 `spec.op` 直接拒绝
  （接口契约 :915）。
* 引用的算子版本没发布 → 保存/发布都拒绝，且文案说清是哪一版。
* 没选版本 → 保存/发布都拒绝（不再偷偷取「最新已发布」）。
* 发布受理响应带 `operation_id`，冻结的 `frozen_candidates` 里是**钉住**的版本与
  该版本的 `code_sha256`，快照依赖里也是同一版本。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_publish as publish_handlers
from dfc.web.handlers.ext import publication as publication_handlers

DOMAIN_ROUTES = [route for route in publication_handlers.ROUTES if "/validate" in route[0]]
DOMAIN_ROUTES += list(model_handlers.ROUTES) + list(publish_handlers.ROUTES)

OP = "u.admin.op_pin"
SHA_V1 = "a" * 64
SHA_V2 = "b" * 64
# `_new_operator` 写入的 input/output 声明都是 {"fields": []}，摘要直接取服务层同一函数，
# 不手算，避免与实现漂移（D-263 起发布期会核这个值）。
EMPTY_IO_SHA = operator_service._io_schema_hash({"fields": []}, {"fields": []})
FIELDS = [
    {"name": "order_id", "type": "string"},
    {"name": "amount", "type": "float"},
    {"name": "qty", "type": "int"},
]


def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged = list(app_module.ROUTES)
    seen = {route[0] for route in merged}
    for route in DOMAIN_ROUTES:
        if route[0] in seen:
            continue
        seen.add(route[0])
        merged.append(route)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-pin-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict | None:
    db = Database(dsn, name="dfc-test-pin-read", min_size=1, max_size=2)
    await db.open()
    try:
        rows = await db.fetch_all(sql, params)
        return rows[0] if rows else None
    finally:
        await db.close()


async def _new_operator(dsn: str, versions: list[dict[str, Any]]) -> None:
    latest = max(int(item["version"]) for item in versions)
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at, workspace_id,"
        " category_id) SELECT %s, u.id, %s, %s, now(), 'ws_test', 'cat_test'"
        " FROM dfc_user u WHERE u.account = 'admin'",
        (OP, "钉版本算子", latest),
    )
    for item in versions:
        await _execute(
            dsn,
            # 0090 起 input_schema/output_schema 无 DEFAULT，夹具显式给三列
            #（显式 {"fields": []} 是合法空声明；io_schema_sha256 由服务层同一摘要函数算出，
            # D-263 起发布期会核它，留 NULL 会被拦）。
            "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json,"
            " doc, code, code_sha256, status, test_report, created_at, input_schema,"
            " output_schema, io_schema_sha256)"
            " VALUES (%s, %s, 'value', 'one_to_one', %s, '', '', %s, %s, '{\"reports\": {}}'::jsonb,"
            " now(), '{\"fields\": []}'::jsonb, '{\"fields\": []}'::jsonb, %s)",
            (
                OP,
                int(item["version"]),
                json.dumps(item.get("params") or {"factor": {"type": "int"}}, ensure_ascii=False),
                item["sha256"],
                item["status"],
                EMPTY_IO_SHA,
            ),
        )


def _nodes(spec: dict[str, Any]) -> list[dict[str, Any]]:
    """最小可发布画布：start + input + operator(`n_mid`) + output + end。

    发布门禁要求 `start`/`input`/`end` 各恰好一个（架构
    `docs/design/数织云DFC架构设计.md:505-510`、`dfc/services/model/publish.py::_canvas_problem`）。
    算子节点编号仍是 `n_mid`，下游断言（冻结快照里按 `node_id == "n_mid"` 取算子）
    与 `_pinned()` 的 `param_bindings.from_node = "n_start"` 都依赖这两个编号。
    """
    return support.publish_nodes(
        "n",
        operator_id="n_mid",
        operator_spec=dict(spec),
        operator_title="钉版本算子",
        operator_sub=OP,
    )


def _edges() -> list[dict[str, Any]]:
    """与 :func:`_nodes` 配套的四条边：start→input→`n_mid`→output→end。"""
    return support.publish_edges("n", operator_id="n_mid")


def _pinned(version: int) -> dict[str, Any]:
    """前端真实写入的形状：`operator_ref` + 参数绑定。"""
    return {
        "operator_ref": {"op": OP, "version": version},
        "param_bindings": {"factor": {"from_node": "n_start", "output_field": "qty"}},
    }


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    spec: dict[str, Any] | None,
    draft_revision: int = 1,
) -> None:
    """直接落库，绕开保存校验，用来构造「历史草稿 + 发布门禁」的场景。"""
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', %s, 'draft', 'admin', '', %s, %s, 'ws_test', 'cat_test')",
        (model_id, f"钉版本模型-{model_id}", draft_revision, stamp, stamp),
    )
    if spec is None:
        return
    for node in _nodes(spec):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                node["id"],
                node["type"],
                node["title"],
                node["sub"],
                node["x"],
                node["y"],
                node["w"],
                node["h"],
                json.dumps(node["spec"], ensure_ascii=False),
            ),
        )
    for edge in _edges():
        await _execute(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
            " VALUES (%s, %s, %s, %s, '')",
            (model_id, edge["id"], edge["from"], edge["to"]),
        )


# --------------------------------------------------------------------------- #
# 1. 已发布算子：冻结钉住的版本与 code_sha256
# --------------------------------------------------------------------------- #
async def _scenario_freeze_pinned(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _new_operator(
        dsn,
        [
            {"version": 1, "status": "published", "sha256": SHA_V1},
            {"version": 2, "status": "published", "sha256": SHA_V2},
        ],
    )

    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "钉版本发布", "nodes": _nodes(_pinned(1)), "edges": _edges()},
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]

    # 门禁的依赖清单必须按节点钉住的版本给，而不是「这个算子的最新版」
    checked = await api.post(
        f"/models/{model_id}/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1}
    )
    assert checked.status == 200, checked.raw
    assert checked.data["ok"] is True, checked.raw
    refs = checked.data["resource_version_refs"]
    assert {"kind": "operator", "id": OP, "version": "v1"} in refs, refs
    assert {"kind": "operator", "id": OP, "version": "v2"} not in refs, refs

    resp = await api.post(
        f"/models/{model_id}/publish",
        token=admin,
        body={"expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert resp.status == 200, resp.raw
    assert "operation_id" in resp.data, resp.raw
    operation = await _fetch_one(
        dsn,
        "SELECT id, phase FROM dfc_publication_operation"
        " WHERE asset_kind = 'model' AND asset_id = %s",
        (model_id,),
    )
    assert operation is not None, "发布必须写受理记录"
    assert resp.data["operation_id"] == str(operation["id"])

    intent = await _fetch_one(
        dsn,
        "SELECT frozen_candidates FROM dfc_build_intent WHERE model_id = %s",
        (model_id,),
    )
    assert intent is not None
    assert intent["frozen_candidates"] == [
        {
            "op": OP,
            "version": "v1",
            "code_sha256": SHA_V1,
            "io_schema_sha256": EMPTY_IO_SHA,
        }
    ], intent["frozen_candidates"]

    snapshot = await _fetch_one(
        dsn,
        "SELECT snapshot_json FROM dfc_asset_snapshot"
        " WHERE asset_kind = 'model' AND asset_id = %s ORDER BY created_at DESC LIMIT 1",
        (model_id,),
    )
    assert snapshot is not None
    body = snapshot["snapshot_json"]
    if isinstance(body, str):
        body = json.loads(body)
    operators = [item for item in body["dependencies"] if item["kind"] == "operator"]
    assert operators == [
        {"kind": "operator", "id": OP, "version": "v1", "sha256": SHA_V1}
    ], operators
    node = [item for item in body["nodes"] if item["node_id"] == "n_mid"][0]
    assert node["operator"] == {"id": OP, "version": "v1", "sha256": SHA_V1}, node["operator"]


def test_publish_freezes_pinned_operator_ref(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_freeze_pinned)


# --------------------------------------------------------------------------- #
# 2. 没发布的版本：保存与发布都拒绝
# --------------------------------------------------------------------------- #
async def _scenario_unpublished_pinned(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _new_operator(
        dsn,
        [
            {"version": 1, "status": "draft", "sha256": SHA_V1},
            {"version": 2, "status": "published", "sha256": SHA_V2},
        ],
    )

    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "未发布引用", "nodes": _nodes(_pinned(1)), "edges": _edges()},
    )
    assert created.status == 400, created.raw
    assert created.err == "common.bad_param", created.raw
    assert "第 1 版还没有发布" in str(created.message), created.raw

    # 历史草稿里已经存着未发布引用时，发布门禁仍要拦住（不能靠保存校验兜住）
    await _seed_model(dsn, "mdl_pin_draft", spec=_pinned(1))
    blocked = await api.post(
        "/models/mdl_pin_draft/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "model.not_publishable", blocked.raw
    # 发布门禁的措辞与保存校验不同：这里说明「这个版本只有已发布的才能发布」，
    # 不再提「第 N 版」，因为画布上写的就是 v1，用户要改的是发布状态而不是版本号。
    assert "只有已发布的版本" in str(blocked.message), blocked.raw

    no_intent = await _fetch_one(
        dsn, "SELECT id FROM dfc_build_intent WHERE model_id = %s", ("mdl_pin_draft",)
    )
    assert no_intent is None, "门禁失败不能留下构建意图"


def test_unpublished_operator_ref_rejected(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_unpublished_pinned)


# --------------------------------------------------------------------------- #
# 3. 没选版本：保存与发布都拒绝（不再回退最新已发布）
# --------------------------------------------------------------------------- #
async def _scenario_missing_version(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _new_operator(
        dsn,
        [{"version": 1, "status": "published", "sha256": SHA_V1}],
    )

    # 只给算子、没给版本：即使这个算子有已发布版本也不能替他挑
    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "缺版本",
            "nodes": _nodes({"operator_ref": {"op": OP}}),
            "edges": _edges(),
        },
    )
    assert created.status == 400, created.raw
    assert "还没有选定算子版本" in str(created.message), created.raw

    # 旧形状（平铺 spec.op）同样不许漏过
    created_flat = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "缺版本-旧形状", "nodes": _nodes({"op": OP}), "edges": _edges()},
    )
    assert created_flat.status == 400, created_flat.raw
    assert "旧键 op" in str(created_flat.message), created_flat.raw

    await _seed_model(dsn, "mdl_pin_none", spec={"operator_ref": {"op": OP}})
    blocked = await api.post(
        "/models/mdl_pin_none/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "model.not_publishable", blocked.raw
    assert "还没有选定算子版本" in str(blocked.message), blocked.raw


def test_missing_operator_version_rejected(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_missing_version)
