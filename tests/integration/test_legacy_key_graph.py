# -*- coding: utf-8 -*-
"""旧键（legacy key）画布在「校验 / 发布」两条路径上的拒绝行为。

背景：差异台账 `docs/impl/文档与实现差异.md` §3.6 第 34 条
（`docs/impl/文档与实现差异.md:144-146`）记的是「生产库旧键历史图是否被拒未核」，
其证据是 `docs/impl/subagents/triage-nodes.md:42`——「旧键拒绝只有单测覆盖，
没有历史库（直接落库的旧图）上的运行证据」。

契约口径是 `docs/design/接口契约.md:917`：
「旧 `resource_kind/datasource_id/datasource_table/resource_version` 字段无论单独出现
或与当前四键并存，均在当前图读取、保存、构建、试算及**发布**时按
`400 common.bad_param` 定位 node/field 拒绝，不往返、忽略、自动转换、双读或回填；
缺 `resource_version_id` 同样拒绝。」
算子节点同口径（`:915`）：历史的平铺 `spec.op` / `spec.op_version` 不再读取，出现即拒。

本文件验的是「历史库里的图」这一形态：节点/连边**用 SQL 直接落库**，绕过保存门禁
（保存路径 `dfc/services/model/model.py:961 save_draft` → `:1057` →
`:2772 _raise_graph_semantics` 本来就会拒旧键，所以只有直接落库才模拟得出线上历史图），
再走真实 HTTP：

* `POST /models/{id}/validate`（`dfc/services/publication/gate.py:1553 validate_model`，
  形状过关后调 `model_service.graph_semantics_problem`，其中含
  `dfc/services/model/model.py:2207 _resource_spec_problems`）→ **会**拒旧键；
* `POST /models/{id}/publish`（`dfc/services/model/publish.py:260 request_publish`）
  → 见下面 `test_publish_*` 的说明。

测试库：`DFC_TEST_DB=dfc_test_t147`（`tests/conftest.py::api_db` 每用例清场）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_publish as model_publish_handlers
from dfc.web.handlers.ext import publication as publication_handlers

#: 本域路由（`dfc/web/routes.py` 不在本卡写域内，测试自己把它们插到兜底路由之前）。
DOMAIN_ROUTES = (
    list(publication_handlers.ROUTES)
    + list(model_handlers.ROUTES)
    + list(model_publish_handlers.ROUTES)
)


def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged: list[Any] = list(DOMAIN_ROUTES)
    for entry in app_module.ROUTES:
        if entry not in merged:
            merged.append(entry)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(monkeypatch: Any, api_db: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# 造数：直接落库的历史图（不经过任何保存门禁）
# ---------------------------------------------------------------------------


def _write_nodes(prefix: str, *, operator_spec: dict[str, Any]) -> list[dict[str, Any]]:
    """`support.publish_nodes` 的最小可发布画布（start/input/operator/output/end）。"""
    return support.publish_nodes(
        prefix,
        # 内置算子 clean 在模型服务里按平台算子跳过解析，测试库不需要 dfc_operator 行。
        operator_spec=dict(operator_spec),
    )


def _legacy_resource_node(spec: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": "n_res",
        "type": "resource",
        "title": "订单资源",
        "sub": "",
        "x": 40.0,
        "y": 200.0,
        "w": 120.0,
        "h": 60.0,
        "spec": dict(spec),
    }


def _resource_edges() -> list[dict[str, Any]]:
    """最小可发布画布的四条边 + start→res→operator。

    资源节点既要有入边也要有出边（`publish.py::_canvas_problem` 的形状要求）。
    """
    return list(support.publish_edges("n")) + [
        {"id": "e_res_in", "from": "n_start", "to": "n_res", "label": ""},
        {"id": "e_res_out", "from": "n_res", "to": "n_mid", "label": ""},
    ]


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-t147-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-t147-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
) -> None:
    """插一个草稿模型 + 节点 + 连边（等价于「历史库里已经存在于生产库的旧图」）。"""
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', 1, 'draft', 'admin', '', %s, %s, 'ws_test', 'cat_test')",
        (model_id, "旧键历史图", stamp, stamp),
    )
    for node in nodes:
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
    for edge in edges:
        await _execute(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
            " VALUES (%s, %s, %s, %s, %s)",
            (model_id, edge["id"], edge["from"], edge["to"], edge.get("label") or ""),
        )


async def _intent_count(dsn: str, model_id: str) -> int:
    row = await _fetch_one(
        dsn,
        "SELECT count(*) AS n FROM dfc_build_intent WHERE model_id = %s",
        (model_id,),
    )
    assert row is not None
    return int(row["n"])


async def _post(api: Any, path: str, token: str, *, body: dict[str, Any], idem: bool = False) -> Any:
    headers = {"Idempotency-Key": _key()} if idem else None
    return await api.post(path, token=token, body=body, headers=headers)


def _validate_body() -> dict[str, Any]:
    return {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "expected_draft_revision": 1,
    }


def _check(data: dict[str, Any], name: str) -> dict[str, Any]:
    for item in data["checks"]:
        if item["name"] == name:
            return item
    raise AssertionError(f"校验结果里没有检查项「{name}」：{data['checks']}")


# ---------------------------------------------------------------------------
# 旧键形状（契约 :915 / :917）
# ---------------------------------------------------------------------------

#: 资源节点旧键之一：只写 `resource_kind` + `resource_version`（`_resource_spec_problems`
#: 先在 `:2229` 判 `resource_version`，所以这里不叠 datasource_id）。
LEGACY_VERSION_SPEC: dict[str, Any] = {
    "resource_kind": "table",
    "resource_version": "v1",
    "alias": "order_src",
}

#: 资源节点旧键之二：数据源表直读（`dfc/services/model/model.py:2224`）。
LEGACY_DATASOURCE_SPEC: dict[str, Any] = {
    "datasource_id": "ds_orders",
    "datasource_table": "orders",
    "alias": "order_src",
}

#: 算子节点旧键：平铺 `op`/`op_version`（`dfc/services/model/model.py:1870`）。
LEGACY_FLAT_OPERATOR_SPEC: dict[str, Any] = {"op": "clean", "op_version": 1}

#: 当前四键（契约 :917）：不是本卡的写域重点，只作为「对照图不被误伤」的基线。
CURRENT_RESOURCE_SPEC: dict[str, Any] = {
    "resource_id": "res_orders",
    "resource_version_id": "rv_orders_1",
    "sha256": "c" * 64,
    "alias": "order_src",
}


# ---------------------------------------------------------------------------
# 场景：`POST /models/{id}/validate`（门禁预检）
# ---------------------------------------------------------------------------


async def _validate(api: Any, dsn: str, model_id: str, *, nodes, edges) -> dict[str, Any]:
    await _seed_model(dsn, model_id, nodes=nodes, edges=edges)
    token = await api.ready_token()
    res = await _post(api, f"/models/{model_id}/validate", token, body=_validate_body())
    assert res.status == 200, res.raw
    return res.data


async def _scenario_validate_rejects_legacy_resource_version(api: Any, dsn: str) -> None:
    nodes = _write_nodes("n", operator_spec={"operator_ref": {"op": "clean", "version": 1}})
    nodes.append(_legacy_resource_node(LEGACY_VERSION_SPEC))

    data = await _validate(api, dsn, "mdl_legacy_version", nodes=nodes, edges=_resource_edges())

    assert data["ok"] is False, data
    structure = _check(data, "画布结构")
    assert structure["ok"] is False, structure
    assert structure["code"] == "model.not_publishable", structure
    assert "旧键 resource_version 已不再支持" in structure["detail"], structure["detail"]


async def _scenario_validate_rejects_legacy_datasource(api: Any, dsn: str) -> None:
    nodes = _write_nodes("n", operator_spec={"operator_ref": {"op": "clean", "version": 1}})
    nodes.append(_legacy_resource_node(LEGACY_DATASOURCE_SPEC))

    data = await _validate(api, dsn, "mdl_legacy_ds", nodes=nodes, edges=_resource_edges())

    assert data["ok"] is False, data
    structure = _check(data, "画布结构")
    assert structure["ok"] is False, structure
    assert "不能直接用数据源表当来源" in structure["detail"], structure["detail"]


async def _scenario_validate_rejects_flat_operator(api: Any, dsn: str) -> None:
    """平铺算子键：形状检查（`_canvas_problem`）看不出来，图语义里
    `model._operator_ref_problems` 调 `flat_operator_problem` 直接拒。"""
    nodes = _write_nodes("n", operator_spec=LEGACY_FLAT_OPERATOR_SPEC)
    edges = support.publish_edges("n")

    data = await _validate(api, dsn, "mdl_legacy_flat", nodes=nodes, edges=edges)

    assert data["ok"] is False, data
    structure = _check(data, "画布结构")
    assert structure["ok"] is False, structure
    assert structure["code"] == "model.not_publishable", structure
    assert "旧键 op 已不再支持" in structure["detail"], structure["detail"]


def test_validate_rejects_legacy_resource_version_key(api_db: Any, monkeypatch: Any) -> None:
    _run(monkeypatch, api_db, _scenario_validate_rejects_legacy_resource_version)


def test_validate_rejects_legacy_datasource_key(api_db: Any, monkeypatch: Any) -> None:
    _run(monkeypatch, api_db, _scenario_validate_rejects_legacy_datasource)


def test_validate_rejects_flat_operator_key(api_db: Any, monkeypatch: Any) -> None:
    _run(monkeypatch, api_db, _scenario_validate_rejects_flat_operator)


# ---------------------------------------------------------------------------
# 场景：`POST /models/{id}/publish`（发布受理）
# ---------------------------------------------------------------------------


async def _scenario_publish_rejects_flat_operator(api: Any, dsn: str) -> None:
    nodes = _write_nodes("n", operator_spec=LEGACY_FLAT_OPERATOR_SPEC)
    await _seed_model(dsn, "mdl_pub_flat", nodes=nodes, edges=support.publish_edges("n"))
    token = await api.ready_token()

    res = await _post(api, "/models/mdl_pub_flat/publish", token, body=_validate_body(), idem=True)

    assert res.status == 400, res.raw
    assert res.err == "common.bad_param", res.raw
    assert await _intent_count(dsn, "mdl_pub_flat") == 0, "被拒的发布不得留下构建意图"


def test_publish_rejects_flat_operator_key(api_db: Any, monkeypatch: Any) -> None:
    """平铺算子键在发布受理路径上**确实**被拒（`publish.py:174` → `flat_operator_problem`）。"""
    _run(monkeypatch, api_db, _scenario_publish_rejects_flat_operator)


async def _scenario_publish_rejects_legacy_resource(api: Any, dsn: str) -> None:
    nodes = _write_nodes("n", operator_spec={"operator_ref": {"op": "clean", "version": 1}})
    nodes.append(_legacy_resource_node(LEGACY_VERSION_SPEC))
    await _seed_model(dsn, "mdl_pub_legacy", nodes=nodes, edges=_resource_edges())
    token = await api.ready_token()

    res = await _post(api, "/models/mdl_pub_legacy/publish", token, body=_validate_body(), idem=True)

    # 契约 :917 要求发布时按 400 common.bad_param 定位 node/field 拒绝。
    assert res.status == 400, res.raw
    assert res.err == "common.bad_param", res.raw
    assert await _intent_count(dsn, "mdl_pub_legacy") == 0, "被拒的发布不得留下构建意图"


def test_publish_rejects_legacy_resource_key(api_db: Any, monkeypatch: Any) -> None:
    _run(monkeypatch, api_db, _scenario_publish_rejects_legacy_resource)


async def _scenario_publish_accepts_current_keys(api: Any, dsn: str) -> None:
    """对照：当前四键的资源图走发布路径能受理（证明上面被拒只因旧键）。"""
    nodes = _write_nodes("n", operator_spec={"operator_ref": {"op": "clean", "version": 1}})
    nodes.append(_legacy_resource_node(CURRENT_RESOURCE_SPEC))
    await _seed_model(dsn, "mdl_pub_current", nodes=nodes, edges=_resource_edges())
    token = await api.ready_token()

    res = await _post(
        api, "/models/mdl_pub_current/publish", token, body=_validate_body(), idem=True
    )

    assert res.status == 200, res.raw
    assert res.data["build_status"] == "building", res.data
    assert await _intent_count(dsn, "mdl_pub_current") == 1


def test_publish_accepts_current_key_graph(api_db: Any, monkeypatch: Any) -> None:
    _run(monkeypatch, api_db, _scenario_publish_accepts_current_keys)
