"""§9.11 发布门禁与版本恢复的集成测试（真实 TCP + 真实 PostgreSQL）。

覆盖契约 §9.11 的可观察行为：

* 历史索引 / 详情 / 结构化比较（`/models/{id}/history*`、`/flows/{id}/history*`）
* 草稿校验 `/models/{id}/validate`
* 发布受理（`POST /models/{id}/publish` 走门禁，仍返回 §9.3 的 4 键）与
  `GET /publication-operations/{id}`
* `phase` 状态机的合法/非法转移（含 `If-Match: "publication-<state_revision>"` CAS）
* 审批绑定 `state_revision`（申请人 ≠ 确认人、reject 不可 promote）
* `promote` 在同一事务里切两套生产指针（model: `dfc_model.version`；flow: `dfc_flow.release`
  + `dfc_flow_release.promoted_at/publication_operation_id`）
* `rollback` 只把目标版本复制成新草稿并写新的 operation（不覆盖历史、不动线上指针）
* `restore` 从快照/版本恢复成新草稿（历史版本不变，`draft_revision` 推进）
* `reconcile` 结算 `phase=unknown`

`dfc/web/routes.py` 不在本域写域内，测试把本域 ROUTES 插到 `/api/v1/.*` 兜底之前。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import jsonx, timeutil
from dfc.services.auth import perm
from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES
from dfc.services.flow import flow as flow_service
from dfc.services.publication import gate as publication_gate
from dfc.store.pg import Database
from dfc.web.handlers import flow as flow_handlers
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import flow_offline as offline_handlers
from dfc.web.handlers.ext import flow_releases as flow_releases_handlers
from dfc.web.handlers.ext import model_publish as model_publish_handlers
from dfc.web.handlers.ext import model_versions as model_versions_handlers
from dfc.web.handlers.ext import publication as publication_handlers

# ---------------------------------------------------------------------------
# 路由装配
# ---------------------------------------------------------------------------
DOMAIN_ROUTES = (
    list(publication_handlers.ROUTES)
    + list(model_handlers.ROUTES)
    + list(model_publish_handlers.ROUTES)
    + list(model_versions_handlers.ROUTES)
    + list(flow_handlers.ROUTES)
    + list(flow_releases_handlers.ROUTES)
    + list(offline_handlers.ROUTES)
)

WORKSPACE_ID = "ws_test"
MODEL_ID = "mdl_order_wide"
MODEL_VERSION = "v3"
MODEL_REF = f"{MODEL_ID}@{MODEL_VERSION}"


def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged: list[Any] = list(DOMAIN_ROUTES)
    for entry in app_module.ROUTES:
        if entry not in merged:
            merged.append(entry)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: Any, monkeypatch: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _if_match(revision: int) -> dict[str, str]:
    return {"If-Match": f'"publication-{revision}"'}


async def _make_reviewer(api: Any, token: str, account: str, password: str, *, role_key: str) -> str:
    """造一个能做发布确认的第二人（申请人与确认人必须不同）。

    `super` / `auditor` 是单槽角色（`perm.LOCKED_ROLE_KEYS`，全局只能有一个账号），
    所以不能靠再建一个 super 充当确认人：这里从 `normal` 复制出自定义角色，
    再显式给全 16 个模块布尔（`model` / `flow` 打开，其余沿用 normal 的出厂位），
    最后建账号并登录。
    """
    # 契约 §9.9.1：角色创建/授权都属安全变更，必须带全局 permission_revision 做 CAS；
    # 每次成功都会推进版本，所以第二次写入前要重新读取。
    created = await api.post(
        "/roles",
        token=token,
        body={
            "key": role_key,
            "name": f"发布确认人-{role_key}",
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(token),
        },
    )
    assert created.status == 201, created.raw
    saved = await api.put(
        f"/permissions/{role_key}",
        token=token,
        body={
            "expected_permission_revision": await api.permission_revision(token),
            # 契约 §9.7：请求体只认整份 16 项 modules（旧 entries 三态格子直接 400）。
            "modules": {
                module_id: module_id not in ("identity", "service_log") for module_id in perm.MODULE_IDS
            },
        },
    )
    assert saved.status == 200, saved.raw
    made = await api.create_user(token, account, role=role_key, password=password)
    assert made.status == 201, made.raw
    return await api.login_token(account, password)


async def _write(dsn: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    db = Database(dsn, name="dfc-test-pub-seed", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            for sql, params in statements:
                await conn.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict]:
    db = Database(dsn, name="dfc-test-pub-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _user_id(dsn: str, account: str = "admin") -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert row is not None, f"账号 {account} 不存在"
    return str(row["id"])


async def _model_revision(dsn: str, model_id: str) -> int:
    row = await _fetch_one(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert row is not None
    return int(row["draft_revision"])


# ---------------------------------------------------------------------------
# 造数
# ---------------------------------------------------------------------------
def _nodes_ok(prefix: str = "n") -> list[dict]:
    """最小可发布画布：start + input + operator + output + end（共 5 个）。

    发布门禁要求 `start`/`input`/`end` 各恰好一个（架构
    `docs/design/数织云DFC架构设计.md:505-510`、`dfc/services/model/publish.py::_canvas_problem`），
    所以这里不能再只有 start/operator/output 三个节点。
    """
    return support.publish_nodes(
        prefix,
        # 保存/恢复路径（契约 :921）要求算子节点已绑定一个已发布算子；
        # 内置 clean 在模型服务里按平台算子跳过解析，不需要测试库里有 dfc_operator 行。
        operator_spec={"note": "分转元", "operator_ref": {"op": "clean", "version": 1}},
    )


def _edges_ok(prefix: str = "n") -> list[dict]:
    """与 :func:`_nodes_ok` 配套的四条边：start→input→operator→output→end。"""
    return support.publish_edges(prefix)


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    owner: str = "admin",
    name: str = "订单清洗",
    descr: str = "把订单金额换算成元",
    status: str = "published",
    draft_revision: int = 1,
    version: str = "v3",
    nodes: list[dict] | None = None,
    edges: list[dict] | None = None,
    versions: list[tuple[str, str, str | None]] | None = None,
) -> None:
    """插一个模型（含节点/连边）与若干 dfc_model_version 行。

    `versions` 每项 `(version, status, snapshot_id)`；`snapshot_id` 为 None 时不写。
    """
    nodes = _nodes_ok() if nodes is None else nodes
    edges = _edges_ok() if edges is None else edges
    stamp = timeutil.utcnow()
    statements: list[tuple[str, tuple[Any, ...]]] = [
        (
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            (model_id, name, version, draft_revision, status, owner, descr, stamp, stamp),
        )
    ]
    for node in nodes:
        statements.append(
            (
                "INSERT INTO dfc_model_node"
                " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    node["id"],
                    node["type"],
                    node["title"],
                    node.get("sub"),
                    float(node.get("x") or 0),
                    float(node.get("y") or 0),
                    120.0,
                    60.0,
                    # 发布路径要按 structure/mapping 复核整图声明，夹具必须带上节点自己
                    # 的 spec（空 spec 会被当作「缺少 structure」拒绝）。
                    json.dumps(node.get("spec") or {}, ensure_ascii=False),
                ),
            )
        )
    for edge in edges:
        statements.append(
            (
                "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
                " VALUES (%s, %s, %s, %s, %s)",
                (model_id, edge["id"], edge["from"], edge["to"], edge.get("label") or ""),
            )
        )
    for hist_version, hist_status, snapshot_id in versions or []:
        statements.append(
            (
                "INSERT INTO dfc_model_version"
                " (model_id, version, status, owner, note, created_at, snapshot_id, workspace_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                (model_id, hist_version, hist_status, owner, None, stamp, snapshot_id),
            )
        )
    await _write(dsn, statements)


def _model_snapshot(
    model_id: str,
    version: str,
    revision: int,
    *,
    name: str = "订单清洗",
    desc: str = "快照里的旧说明",
    nodes: list[dict] | None = None,
) -> dict:
    nodes = _nodes_ok() if nodes is None else nodes
    return {
        "schema_version": 1,
        "workspace_id": WORKSPACE_ID,
        "asset_kind": "model",
        "asset_id": model_id,
        "version": version,
        "source_draft_revision": revision,
        "header": {"name": name, "desc": desc},
        "settings_snapshot": {
            "require_grayscale": True,
            "require_manual_confirm": True,
            "grayscale_blocks": 1,
        },
        "layout": {
            "nodes": [
                {"node_id": node["id"], "x": node.get("x") or 0, "y": node.get("y") or 0, "w": 120, "h": 60}
                for node in nodes
            ]
        },
        "nodes": [
            {
                "node_id": node["id"],
                "node_type": node["type"],
                "title": node["title"],
                "sub": node.get("sub"),
                "operator": None,
                # 生产快照（gate.py 的 _model_node_entry）原样带节点 spec；
                # 这里曾写死 {}，恢复后算子/字段绑定全丢，与生产不一致。
                "spec": node.get("spec") or {},
                "params": {},
                "input_schema": {},
                "output_schema": {},
                "resources": [],
                "file_inputs": [],
            }
            for node in nodes
        ],
        "edges": [
            {
                "edge_id": edge["id"],
                "from_node": edge["from"],
                "to_node": edge["to"],
                "label": edge.get("label") or "",
            }
            for edge in _edges_ok()
        ],
        "dependencies": [],
        "fingerprints": {
            "operator": {},
            "resource": {},
            "file_input": {},
            "package": {},
            "environment": {},
        },
        "package": {
            "package_id": f"{model_id}@{version}",
            "ref": "",
            "manifest_sha256": "",
            "content_sha256": "",
        },
    }


async def _seed_snapshot(
    dsn: str,
    snapshot_id: str,
    *,
    snapshot: dict,
    asset_kind: str = "model",
    asset_id: str,
    kind: str = "published",
    version: str | None = None,
    revision: int = 1,
    build_id: str | None = None,
    restored_from: str | None = None,
    created_by: str | None = None,
) -> str:
    """写入一个不可变快照，返回 `content_hash`。"""
    created_by = created_by or await _user_id(dsn)
    digest = jsonx.canonical_digest(snapshot)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_asset_snapshot"
                " (snapshot_id, workspace_id, asset_kind, asset_id, kind, source_draft_revision, version,"
                "  build_id, restored_from, snapshot_json, content_hash, created_by, created_at)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)",
                (
                    snapshot_id,
                    WORKSPACE_ID,
                    asset_kind,
                    asset_id,
                    kind,
                    revision,
                    version,
                    build_id,
                    restored_from,
                    json.dumps(snapshot, ensure_ascii=False),
                    digest,
                    created_by,
                    timeutil.utcnow(),
                ),
            )
        ],
    )
    return digest


async def _seed_operation(
    dsn: str,
    operation_id: str,
    *,
    asset_kind: str = "model",
    asset_id: str,
    version: str,
    phase: str = "completed",
    state_revision: int = 1,
    snapshot_id: str | None = None,
    content_hash: str = "",
    requested_by: str | None = None,
    frozen_draft_revision: int = 1,
    build_id: str | None = None,
) -> None:
    requested_by = requested_by or await _user_id(dsn)
    now = timeutil.utcnow()
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_publication_operation"
                " (id, workspace_id, asset_kind, asset_id, version, build_id, requested_by,"
                "  frozen_draft_revision, snapshot_id, content_hash, settings_snapshot_json,"
                "  candidate_nodes_json, phase, state_revision, created_at, updated_at)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s)",
                (
                    operation_id,
                    WORKSPACE_ID,
                    asset_kind,
                    asset_id,
                    version,
                    build_id,
                    requested_by,
                    frozen_draft_revision,
                    snapshot_id,
                    content_hash,
                    json.dumps(
                        {
                            "require_grayscale": True,
                            "require_manual_confirm": True,
                            "grayscale_blocks": 1,
                        },
                        ensure_ascii=False,
                    ),
                    json.dumps([], ensure_ascii=False),
                    phase,
                    state_revision,
                    now,
                    now,
                ),
            )
        ],
    )


async def _seed_flow_base(dsn: str) -> None:
    """流程域基础数据：两个数据源 + 列 + 一个已发布模型包（含 dfc_model_version）。"""
    stamp = timeutil.utcnow()
    statements: list[tuple[str, tuple[Any, ...]]] = [
        (
            "INSERT INTO dfc_datasource"
            " (id, name, type, type_label, host, db_name, db_user, status, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            ("ds_src", "订单源库", "mysql", "MySQL", "10.0.0.1", "shop", "reader", "connected", stamp, stamp),
        ),
        (
            "INSERT INTO dfc_datasource"
            " (id, name, type, type_label, host, db_name, db_user, status, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            ("ds_sink", "宽表库", "postgres", "PostgreSQL", "10.0.0.2", "dw", "writer", "connected", stamp, stamp),
        ),
        (
            "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            ("ds_src", "public", "orders", 1, "order_no", "varchar"),
        ),
        (
            "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            ("ds_src", "public", "orders", 2, "amt", "numeric"),
        ),
        (
            "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            ("ds_src", "public", "order_items", 1, "order_no", "varchar"),
        ),
        (
            "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            ("ds_sink", "public", "order_wide", 1, "id", "varchar"),
        ),
        (
            "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            ("ds_sink", "public", "order_wide", 2, "amt", "numeric"),
        ),
        (
            "INSERT INTO dfc_model"
            " (id, name, version, draft_revision, status, owner, descr, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            (MODEL_ID, "订单宽表", MODEL_VERSION, 3, "published", "zhangwei", "宽表", stamp, stamp),
        ),
        (
            "INSERT INTO dfc_model_version"
            " (model_id, version, status, owner, note, created_at, workspace_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'ws_test')",
            (MODEL_ID, MODEL_VERSION, "published", "zhangwei", None, stamp),
        ),
        (
            "INSERT INTO dfc_package"
            " (model_id, version, status, package_ref, manifest_json, fp_source, fp_package, fp_env, built_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                MODEL_ID,
                MODEL_VERSION,
                # flow 校验只接受 built|grayscale|released 的 package 状态（flow.py::_package_info）。
                "released",
                f"{MODEL_ID}/{MODEL_VERSION}",
                json.dumps({"io_contract": {"entry": ["order_no"], "exit": ["order_no", "amt"]}}, ensure_ascii=False),
                "fp-src",
                "fp-pkg",
                "fp-env",
                stamp,
            ),
        ),
    ]
    await _write(dsn, statements)


def _flow_steps() -> list[dict]:
    return [
        {
            "id": "s1",
            "name": "读订单主表",
            "kind": "extract",
            "read": {
                "ds_id": "ds_src",
                "table": "orders",
                "sql": "SELECT order_no, amt FROM orders",
                "cursor": "task_state",
            },
            "x": 60,
            "y": 60,
            "w": 200,
            "h": 100,
            "descr": "订单主表",
        },
        {
            "id": "s2",
            "name": "读订单明细",
            "kind": "extract",
            "read": {"ds_id": "ds_src", "table": "order_items", "sql": "SELECT order_no FROM order_items"},
            "x": 60,
            "y": 220,
            "w": 200,
            "h": 100,
        },
        {
            "id": "s3",
            "name": "宽表加工",
            "kind": "transform",
            "model_ref": MODEL_REF,
            "x": 340,
            "y": 140,
            "w": 220,
            "h": 120,
        },
        {
            "id": "s4",
            "name": "写宽表",
            "kind": "load",
            "write": {
                "ds_id": "ds_sink",
                "table": "order_wide",
                "mode": "upsert",
                "mapping": {"order_no": "id", "amt": "amt"},
                "match_keys": ["id"],
                "update_columns": ["amt"],
            },
            "x": 620,
            "y": 140,
            "w": 220,
            "h": 100,
        },
    ]


def _flow_edges() -> list[dict]:
    return [
        {"from": "s1", "to": "s3", "role": "stream"},
        {"from": "s2", "to": "s3", "role": "table"},
        {"from": "s3", "to": "s4", "role": "stream"},
    ]


async def _seed_flow(dsn: str, flow_id: str, *, owner: str = "admin") -> None:
    payload = {
        "id": flow_id,
        "name": "订单宽表日跑",
        "cron": "0 2 * * *",
        "max_chain": 5,
        # 流程归属必须显式：`flow_service.create_flow` 先 `require_workspace_id`
        # （dfc/services/flow/flow.py:1164）再校验 active 成员与业务分类，
        # 没有默认空间兜底；这里用 conftest 已播种的 ws_test / cat_test。
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "steps": _flow_steps(),
        "edges": _flow_edges(),
    }
    user = {"id": "seed-user", "account": owner, "name": owner, "role": "super"}
    db = Database(dsn, name="dfc-test-pub-flow", min_size=1, max_size=2)
    await db.open()
    try:
        await flow_service.create_flow(db, user, payload)
    finally:
        await db.close()


async def _flow_revision(dsn: str, flow_id: str) -> int:
    row = await _fetch_one(dsn, "SELECT draft_revision FROM dfc_flow WHERE id = %s", (flow_id,))
    assert row is not None
    return int(row["draft_revision"])


# ---------------------------------------------------------------------------
# 场景：历史索引 / 详情 / 结构化比较
# ---------------------------------------------------------------------------
async def _scenario_model_history(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_hist")
    first = _model_snapshot("mdl_hist", "v1", 1, desc="第一版说明")
    second = _model_snapshot("mdl_hist", "v2", 2, name="订单清洗（新）", desc="第一版说明")
    second["nodes"][1]["title"] = "金额换算（新）"
    hash_first = await _seed_snapshot(dsn, "snap_hist_1", snapshot=first, asset_id="mdl_hist", version="v1", revision=1)
    await _seed_snapshot(dsn, "snap_hist_2", snapshot=second, asset_id="mdl_hist", version="v2", revision=2)

    token = await api.ready_token()
    anon = await api.get("/models/mdl_hist/history")
    assert anon.status == 401

    listing = await api.get("/models/mdl_hist/history", token=token)
    assert listing.status == 200, listing.raw
    assert set(listing.data) == {"items", "total", "page", "size"}
    assert listing.data["total"] == 2
    item = listing.data["items"][0]
    assert set(item) == {"snapshot_id", "kind", "revision", "version", "sha256", "actor", "created_at", "note"}
    assert item["kind"] == "published"
    assert item["actor"] == "admin"

    detail = await api.get("/models/mdl_hist/history/snap_hist_1", token=token)
    assert detail.status == 200, detail.raw
    assert set(detail.data) == {
        "snapshot_id",
        "parent_snapshot_id",
        "kind",
        "revision",
        "content_hash",
        "created_at",
        "actor",
        "note",
        "snapshot",
    }
    assert detail.data["content_hash"] == hash_first
    assert detail.data["snapshot"]["schema_version"] == 1
    assert detail.data["snapshot"]["header"]["name"] == "订单清洗"
    assert detail.data["parent_snapshot_id"] is None

    missing = await api.get("/models/mdl_hist/history/snap_ghost", token=token)
    assert missing.status == 404
    # 快照不可见/不存在复用已登记的按资产类型 404 码（不新造错误码）。
    assert missing.err == "model.version_not_found"

    diff = await api.get("/models/mdl_hist/history/snap_hist_1/diff/snap_hist_2", token=token)
    assert diff.status == 200, diff.raw
    assert set(diff.data) == {"from", "to", "changes", "truncated", "has_more"}
    assert diff.data["from"] == "snap_hist_1"
    assert diff.data["to"] == "snap_hist_2"
    assert diff.data["has_more"] is False
    for change in diff.data["changes"]:
        assert set(change) == {"path", "change", "before", "after"}
        assert change["change"] in ("added", "removed", "changed")
    assert any(item["change"] == "changed" and "title" in item["path"] for item in diff.data["changes"])
    assert any(item["after"] == "订单清洗（新）" for item in diff.data["changes"])

    bad_limit = await api.get("/models/mdl_hist/history/snap_hist_1/diff/snap_hist_2?limit=0", token=token)
    assert bad_limit.status == 400
    assert bad_limit.err == "common.bad_param"

    ghost_diff = await api.get("/models/mdl_hist/history/snap_hist_1/diff/snap_ghost", token=token)
    assert ghost_diff.status == 404


def test_model_history_list_detail_and_diff(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_model_history)


# ---------------------------------------------------------------------------
# 场景：草稿校验
# ---------------------------------------------------------------------------
async def _scenario_model_validate(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_val")
    token = await api.ready_token()

    ok = await api.post("/models/mdl_val/validate", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1})
    assert ok.status == 200, ok.raw
    assert set(ok.data) == {"ok", "revision", "checks", "resource_version_refs"}
    assert ok.data["ok"] is True
    assert ok.data["revision"] == 1
    assert [check["name"] for check in ok.data["checks"]] == ["画布结构", "算子版本", "在途构建"]
    for check in ok.data["checks"]:
        assert set(check) == {"name", "ok", "code", "detail"}

    stale = await api.post("/models/mdl_val/validate", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 99})
    assert stale.status == 409
    assert stale.err == "model.version_conflict"

    missing = await api.post("/models/mdl_val/validate", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert missing.status == 400
    assert missing.err == "common.bad_param"

    # 校验不落库、不推进 revision
    assert await _model_revision(dsn, "mdl_val") == 1


def test_model_validate(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_model_validate)


# ---------------------------------------------------------------------------
# 场景：发布受理 → operation 查询
# ---------------------------------------------------------------------------
async def _scenario_publish_operation(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_pub", version="v3", draft_revision=1)
    token = await api.ready_token()

    resp = await api.post(
        "/models/mdl_pub/publish",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert resp.status == 200, resp.raw
    # §9.11 `:1598` 五键 + §9.3 `:845` 的 message；§9.3 的 status 已统一成 build_status
    assert set(resp.data) == {
        "version",
        "build_status",
        "build_id",
        "operation_id",
        "operation_url",
        "message",
    }, f"发布受理字段：{sorted(resp.data)}"
    assert resp.data["version"] == "v4"
    assert resp.data["build_status"] == "building"
    assert resp.data["operation_url"] == (
        f"/api/v1/publication-operations/{resp.data['operation_id']}"
    )

    row = await _fetch_one(
        dsn,
        "SELECT id, phase, version, snapshot_id, state_revision FROM dfc_publication_operation"
        " WHERE asset_kind = 'model' AND asset_id = 'mdl_pub'",
    )
    assert row is not None, "发布必须写 dfc_publication_operation"
    assert row["phase"] == "building"
    assert row["version"] == "v4"
    assert row["snapshot_id"] is not None
    assert int(row["state_revision"]) == 1
    operation_id = str(row["id"])

    # 冻结快照在受理事务里就挂到版本行上：版本一出现就带 snapshot_id，
    # 不靠事后补写（否则「已受理但快照 id 为空」会被回滚读成不可恢复）
    version_row = await _fetch_one(
        dsn,
        "SELECT status, snapshot_id FROM dfc_model_version"
        " WHERE model_id = 'mdl_pub' AND version = 'v4'",
    )
    assert version_row is not None, "受理必须写 dfc_model_version"
    assert version_row["status"] == "building"
    assert version_row["snapshot_id"] is not None, "受理时版本行必须已带 snapshot_id"
    assert str(version_row["snapshot_id"]) == str(row["snapshot_id"])

    detail = await api.get(f"/publication-operations/{operation_id}", token=token)
    assert detail.status == 200, detail.raw
    data = detail.data
    assert data["id"] == operation_id
    assert data["operation_id"] == operation_id
    assert data["asset_kind"] == "model"
    assert data["asset_id"] == "mdl_pub"
    assert data["version"] == "v4"
    assert data["phase"] == "building"
    assert data["state_domain"] == "publication"
    assert data["state_revision"] == 1
    assert data["snapshot_schema_version"] == 1
    assert data["evidence_revision"] == 1
    assert len(data["checks"]) == 4
    for check in data["checks"]:
        assert set(check) == {"name", "ok", "code", "detail"}
    assert data["created_at"]
    assert data["updated_at"]

    ghost = await api.get("/publication-operations/pub_ghost", token=token)
    assert ghost.status == 404
    assert ghost.err == "publication.not_found"


def test_publish_creates_operation_and_query(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_publish_operation)


# ---------------------------------------------------------------------------
# 场景：合法链路 grayscale → approve → promote（双指针同事务）
# ---------------------------------------------------------------------------
async def _prepare_ready_operation(api: Any, dsn: str, model_id: str, token: str, reviewer: str) -> str:
    """发布 → 灰度 → 审批（ready），返回 operation_id。"""
    published = await api.post(
        f"/models/{model_id}/publish",
        token=token,
        body={"expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert published.status == 200, published.raw
    version = published.data["version"]
    row = await _fetch_one(
        dsn,
        "SELECT id FROM dfc_publication_operation WHERE asset_kind = 'model' AND asset_id = %s",
        (model_id,),
    )
    assert row is not None
    operation_id = str(row["id"])

    grey = await api.post(
        f"/models/{model_id}/versions/{version}/grayscale",
        token=token,
        body={"operation_id": operation_id, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw
    assert grey.data["phase"] == "grayscale"
    assert grey.data["state_revision"] == 4

    approved = await api.post(
        f"/models/{model_id}/versions/{version}/approve",
        token=reviewer,
        body={"operation_id": operation_id, "decision": "approve", "note": "灰度观察通过"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert approved.status == 200, approved.raw
    assert approved.data["phase"] == "ready"
    assert approved.data["state_revision"] == 5
    assert approved.data["decision"] == "approve"
    return operation_id


async def _scenario_gate_happy_path(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_gate", version="v3", draft_revision=1)
    token = await api.ready_token()
    reviewer = await _make_reviewer(api, token, "pub_rev", "Rev#2026aa", role_key="pub_reviewer")

    operation_id = await _prepare_ready_operation(api, dsn, "mdl_gate", token, reviewer)

    approval = await _fetch_one(
        dsn,
        "SELECT id, decision, reviewed_state_revision FROM dfc_publication_approval WHERE operation_id = %s",
        (operation_id,),
    )
    assert approval is not None
    assert approval["decision"] == "approve"
    # 审批绑定「推进之后」的 state_revision（ready 态的 5），否则 promote 永远对不上
    assert int(approval["reviewed_state_revision"]) == 5

    promoted = await api.post(
        "/models/mdl_gate/versions/v4/promote",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert promoted.status == 200, promoted.raw
    assert set(promoted.data) == {
        "version",
        "status",
        "current_version",
        "promoted_at",
        "publication_operation_id",
        "state_revision",
    }
    assert promoted.data["version"] == "v4"
    assert promoted.data["status"] == "published"
    assert promoted.data["current_version"] == "v4"
    assert promoted.data["publication_operation_id"] == operation_id
    assert promoted.data["state_revision"] == 6
    assert promoted.data["promoted_at"]

    # 两套指针在同一事务里一起切：dfc_model.current_version / dfc_model_version.status / operation.phase
    # 契约 §8.3：`version` 只是「最后一次成功构建」，`current_version` 才是唯一线上指针，
    # promote 只切 current_version，不回写 version。
    head = await _fetch_one(
        dsn, "SELECT version, current_version, status FROM dfc_model WHERE id = 'mdl_gate'"
    )
    assert head == {"version": "v3", "current_version": "v4", "status": "published"}
    version_row = await _fetch_one(
        dsn, "SELECT status FROM dfc_model_version WHERE model_id = 'mdl_gate' AND version = 'v4'"
    )
    assert version_row == {"status": "published"}
    operation = await _fetch_one(
        dsn, "SELECT phase, state_revision, approval_id FROM dfc_publication_operation WHERE id = %s", (operation_id,)
    )
    assert operation["phase"] == "completed"
    assert int(operation["state_revision"]) == 6
    assert str(operation["approval_id"]) == str(approval["id"])

    again = await api.post(
        "/models/mdl_gate/versions/v4/promote",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(6)},
    )
    assert again.status == 409
    assert again.err == "publication.gate_not_ready"


def test_gate_happy_path_and_dual_pointer(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_gate_happy_path)


# ---------------------------------------------------------------------------
# 场景：非法转移 / CAS / 幂等
# ---------------------------------------------------------------------------
async def _scenario_illegal_transitions(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_ill", version="v3", draft_revision=1)
    token = await api.ready_token()
    reviewer = await _make_reviewer(api, token, "ill_rev", "Ill#2026aa", role_key="ill_reviewer")

    published = await api.post(
        "/models/mdl_ill/publish",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert published.status == 200, published.raw
    row = await _fetch_one(
        dsn, "SELECT id FROM dfc_publication_operation WHERE asset_kind = 'model' AND asset_id = 'mdl_ill'"
    )
    operation_id = str(row["id"])

    # building：不能直接人工确认
    early = await api.post(
        "/models/mdl_ill/versions/v4/approve",
        token=reviewer,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "decision": "approve"},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert early.status == 409
    assert early.err == "publication.gate_not_ready"
    assert "还不能人工确认" in early.message

    # building：不能 promote
    early_promote = await api.post(
        "/models/mdl_ill/versions/v4/promote",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert early_promote.status == 409
    assert early_promote.err == "publication.gate_not_ready"

    # 灰度区块上限越界 → 400
    bad_block = await api.post(
        "/models/mdl_ill/versions/v4/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "block_limit": 0},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert bad_block.status == 400
    assert bad_block.err == "common.bad_param"

    # 缺少 If-Match / expected_state_revision → 428
    no_precondition = await api.post(
        "/models/mdl_ill/versions/v4/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "block_limit": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert no_precondition.status == 428
    assert no_precondition.err == "common.precondition_required"

    # CAS 不匹配 → 409 version_conflict
    stale = await api.post(
        "/models/mdl_ill/versions/v4/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(9)},
    )
    assert stale.status == 409
    assert stale.err == "common.version_conflict"

    # 缺少 Idempotency-Key → 400
    no_key = await api.post(
        "/models/mdl_ill/versions/v4/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "block_limit": 1},
        headers=_if_match(1),
    )
    assert no_key.status == 400
    assert no_key.err == "common.bad_param"

    # operation 不属于该资产 → 404
    wrong = await api.post(
        "/models/mdl_other/versions/v4/promote",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert wrong.status in (403, 404)


def test_gate_illegal_transitions(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_illegal_transitions)


# ---------------------------------------------------------------------------
# 场景：申请人 ≠ 确认人 + reject 落 failed
# ---------------------------------------------------------------------------
async def _scenario_approval_rules(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_apr", version="v3", draft_revision=1)
    token = await api.ready_token()
    reviewer = await _make_reviewer(api, token, "apr_rev", "Apr#2026aa", role_key="apr_reviewer")

    published = await api.post(
        "/models/mdl_apr/publish",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert published.status == 200, published.raw
    row = await _fetch_one(
        dsn, "SELECT id FROM dfc_publication_operation WHERE asset_kind = 'model' AND asset_id = 'mdl_apr'"
    )
    operation_id = str(row["id"])

    grey = await api.post(
        "/models/mdl_apr/versions/v4/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw

    # 申请人不能自己确认
    self_approve = await api.post(
        "/models/mdl_apr/versions/v4/approve",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "decision": "approve"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert self_approve.status == 409
    assert self_approve.err == "publication.gate_not_ready"
    assert "申请人" in self_approve.message

    rejected = await api.post(
        "/models/mdl_apr/versions/v4/approve",
        token=reviewer,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id, "decision": "reject", "note": "灰度指标不达标"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert rejected.status == 200, rejected.raw
    assert rejected.data["phase"] == "failed"
    assert rejected.data["decision"] == "reject"

    operation = await _fetch_one(
        dsn, "SELECT phase, safe_error_code FROM dfc_publication_operation WHERE id = %s", (operation_id,)
    )
    assert operation["phase"] == "failed"
    assert operation["safe_error_code"] == "approval_rejected"

    blocked = await api.post(
        "/models/mdl_apr/versions/v4/promote",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert blocked.status == 409
    assert blocked.err == "publication.gate_not_ready"


def test_approval_reviewer_rules_and_reject(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_approval_rules)


# ---------------------------------------------------------------------------
# 场景：restore 生成新草稿
# ---------------------------------------------------------------------------
async def _scenario_restore_snapshot(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_rest", name="当前名字", draft_revision=1)
    old = _model_snapshot("mdl_rest", "v1", 1, name="旧名字", desc="旧版说明")
    await _seed_snapshot(dsn, "snap_rest_1", snapshot=old, asset_id="mdl_rest", version="v1", revision=1)
    token = await api.ready_token()

    restored = await api.post(
        "/models/mdl_rest/history/snap_rest_1/restore",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1, "note": "恢复到 v1 的图"},
        headers={"Idempotency-Key": _key()},
    )
    assert restored.status == 201, restored.raw
    assert set(restored.data) == {"new_draft_revision", "restored_from_snapshot_id", "revision", "etag"}
    assert restored.data["new_draft_revision"] == 2
    assert restored.data["restored_from_snapshot_id"] == "snap_rest_1"
    assert restored.data["revision"] == 2
    assert restored.data["etag"] == '"model-2"'

    head = await _fetch_one(dsn, "SELECT name, draft_revision, status FROM dfc_model WHERE id = 'mdl_rest'")
    assert head["name"] == "旧名字"  # 名称取自快照 header，不回读当前值
    assert int(head["draft_revision"]) == 2
    assert head["status"] == "draft"
    # 历史快照本身不被改写，也不新增历史项（普通草稿保存不产生历史）
    snapshots = await _fetch_all(dsn, "SELECT snapshot_id FROM dfc_asset_snapshot WHERE asset_id = 'mdl_rest'")
    assert len(snapshots) == 1

    stale = await api.post(
        "/models/mdl_rest/history/snap_rest_1/restore",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert stale.status == 409
    assert stale.err == "model.version_conflict"

    ghost = await api.post(
        "/models/mdl_rest/history/snap_ghost/restore",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 2},
        headers={"Idempotency-Key": _key()},
    )
    assert ghost.status == 404
    assert ghost.err == "model.version_not_found"


def test_restore_snapshot_creates_new_draft(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_restore_snapshot)


# ---------------------------------------------------------------------------
# 场景：版本详情 + 版本恢复
# ---------------------------------------------------------------------------
async def _scenario_version_detail(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_vd", version="v3", draft_revision=1)
    v2 = _model_snapshot("mdl_vd", "v2", 1, desc="v2 说明")
    hash_v2 = await _seed_snapshot(dsn, "snap_vd_2", snapshot=v2, asset_id="mdl_vd", version="v2", revision=1)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at, snapshot_id,"
                " workspace_id) VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                ("mdl_vd", "v2", "published", "admin", "第二版", timeutil.fmt(), "snap_vd_2"),
            )
        ],
    )
    await _seed_operation(
        dsn,
        "pub_vd_2",
        asset_id="mdl_vd",
        version="v2",
        phase="completed",
        snapshot_id="snap_vd_2",
        content_hash=hash_v2,
    )
    token = await api.ready_token()

    detail = await api.get("/models/mdl_vd/versions/v2", token=token)
    assert detail.status == 200, detail.raw
    for field in (
        "version",
        "status",
        "snapshot_schema_version",
        "snapshot_id",
        "package_ref",
        "resource_version_refs",
        "checks",
        "fp_source",
        "fp_package",
        "fp_env",
        "operation_id",
        "snapshot",
    ):
        assert field in detail.data, field
    assert detail.data["version"] == "v2"
    assert detail.data["snapshot_schema_version"] == 1
    assert detail.data["snapshot_id"] == "snap_vd_2"
    assert detail.data["operation_id"] == "pub_vd_2"
    assert detail.data["snapshot"]["asset_id"] == "mdl_vd"

    ghost = await api.get("/models/mdl_vd/versions/v9", token=token)
    assert ghost.status == 404
    assert ghost.err == "model.version_not_found"

    restored = await api.post(
        "/models/mdl_vd/versions/v2/restore",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert restored.status == 201, restored.raw
    assert set(restored.data) == {"new_draft_revision", "restored_from_version", "revision", "etag"}
    assert restored.data["restored_from_version"] == "v2"
    assert restored.data["new_draft_revision"] == 2


def test_version_detail_and_restore(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_version_detail)


# ---------------------------------------------------------------------------
# 场景：rollback 只复制成新草稿 + 写新 operation
# ---------------------------------------------------------------------------
async def _scenario_rollback(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_rb", version="v3", draft_revision=1)
    v2 = _model_snapshot("mdl_rb", "v2", 1, desc="回退目标")
    v3 = _model_snapshot("mdl_rb", "v3", 1, desc="当前线上")
    hash_v2 = await _seed_snapshot(dsn, "snap_rb_2", snapshot=v2, asset_id="mdl_rb", version="v2", revision=1)
    hash_v3 = await _seed_snapshot(dsn, "snap_rb_3", snapshot=v3, asset_id="mdl_rb", version="v3", revision=1)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at, snapshot_id,"
                " workspace_id) VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                ("mdl_rb", "v2", "published", "admin", None, timeutil.fmt(), "snap_rb_2"),
            ),
            (
                "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at, snapshot_id,"
                " workspace_id) VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                ("mdl_rb", "v3", "published", "admin", None, timeutil.fmt(), "snap_rb_3"),
            ),
        ],
    )
    assert hash_v2 != hash_v3
    await _seed_operation(
        dsn,
        "pub_rb_3",
        asset_id="mdl_rb",
        version="v3",
        phase="completed",
        state_revision=2,
        snapshot_id="snap_rb_3",
        content_hash=hash_v3,
    )
    token = await api.ready_token()

    rolled = await api.post(
        "/models/mdl_rb/versions/v3/rollback",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "expected_draft_revision": 1,
            "target_version": "v2",
            "operation_id": "pub_rb_3",
            "reason": "线上指标异常回退",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert rolled.status == 201, rolled.raw
    assert set(rolled.data) == {"new_draft_revision", "restored_from_version", "operation_id"}
    assert rolled.data["new_draft_revision"] == 2
    assert rolled.data["restored_from_version"] == "v2"
    assert rolled.data["operation_id"] != "pub_rb_3"

    # 线上指针不动，历史 operation 不被覆盖
    head = await _fetch_one(dsn, "SELECT version, draft_revision FROM dfc_model WHERE id = 'mdl_rb'")
    assert head["version"] == "v3"
    assert int(head["draft_revision"]) == 2
    operations = await _fetch_all(
        dsn, "SELECT id, phase FROM dfc_publication_operation WHERE asset_kind = 'model' AND asset_id = 'mdl_rb'"
    )
    assert len(operations) == 2
    phases = {str(row["id"]): str(row["phase"]) for row in operations}
    assert phases["pub_rb_3"] == "completed"
    assert phases[rolled.data["operation_id"]] == "ready"

    # 原 operation 结果未知时必须先对账
    await _write(
        dsn,
        [
            (
                "UPDATE dfc_publication_operation SET phase = 'unknown' WHERE id = %s",
                ("pub_rb_3",),
            )
        ],
    )
    unknown = await api.post(
        "/models/mdl_rb/versions/v3/rollback",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 2, "target_version": "v2", "operation_id": "pub_rb_3"},
        headers={"Idempotency-Key": _key()},
    )
    assert unknown.status == 409
    assert unknown.err == "publication.not_reconcilable"


def test_rollback_creates_new_draft_and_operation(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_rollback)


# ---------------------------------------------------------------------------
# 场景：reconcile 结算 phase=unknown
# ---------------------------------------------------------------------------
async def _scenario_reconcile(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_rec", version="v3", draft_revision=1)
    owner_id = await _user_id(dsn)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_build_intent"
                " (id, model_id, draft_revision, target_version, owner_instance_id, frozen_candidates,"
                "  snapshot_json, state, attempt, created_at, updated_at)"
                " VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s)",
                (
                    "bld_rec",
                    "mdl_rec",
                    1,
                    "v4",
                    "inst-1",
                    json.dumps([], ensure_ascii=False),
                    json.dumps({}, ensure_ascii=False),
                    "succeeded",
                    0,
                    timeutil.utcnow(),
                    timeutil.utcnow(),
                ),
            )
        ],
    )
    await _seed_operation(
        dsn,
        "pub_rec",
        asset_id="mdl_rec",
        version="v4",
        phase="unknown",
        snapshot_id=None,
        content_hash="0" * 64,
        requested_by=owner_id,
    )
    token = await api.ready_token()

    settled = await api.post(
        "/publication-operations/pub_rec/reconcile",
        token=token,
        body={"evidence_refs": ["bld_rec"], "note": "构建回执已确认成功"},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert settled.status == 202, settled.raw
    assert set(settled.data) >= {"operation_id", "reconciliation_id", "state_domain", "phase", "state_revision"}
    assert settled.data["operation_id"] == "pub_rec"
    assert settled.data["state_domain"] == "publication"
    assert settled.data["phase"] == "awaiting_grayscale"
    assert settled.data["state_revision"] == 2

    operation = await _fetch_one(
        dsn, "SELECT phase, settings_snapshot_json FROM dfc_publication_operation WHERE id = 'pub_rec'"
    )
    assert operation["phase"] == "awaiting_grayscale"
    settings = operation["settings_snapshot_json"]
    if isinstance(settings, str):
        settings = json.loads(settings)
    assert settings["reconciliations"][0]["id"] == settled.data["reconciliation_id"]

    # 已结算（非 unknown）不能再对账
    again = await api.post(
        "/publication-operations/pub_rec/reconcile",
        token=token,
        body={"evidence_refs": ["bld_rec"]},
        headers={"Idempotency-Key": _key(), **_if_match(2)},
    )
    assert again.status == 409
    assert again.err == "publication.not_reconcilable"

    # 证据不在登记表里 → 400
    await _write(
        dsn,
        [("UPDATE dfc_publication_operation SET phase = 'unknown' WHERE id = %s", ("pub_rec",))],
    )
    bad = await api.post(
        "/publication-operations/pub_rec/reconcile",
        token=token,
        body={"evidence_refs": ["bld_ghost"]},
        headers={"Idempotency-Key": _key(), **_if_match(2)},
    )
    assert bad.status == 400
    assert bad.err == "common.bad_param"


def test_reconcile_unknown_operation(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_reconcile)


# ---------------------------------------------------------------------------
# 场景：多维授权（GET /publication-operations/{id} 按资产类型判定）
# ---------------------------------------------------------------------------
async def _scenario_operation_permissions(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_perm", version="v3", draft_revision=1)
    await _seed_operation(
        dsn, "pub_perm", asset_id="mdl_perm", version="v3", phase="completed", snapshot_id=None, content_hash="1" * 64
    )
    token = await api.ready_token()
    assert (await api.create_user(token, "perm_normal", role="normal", password="Perm#2026aa")).status == 201
    normal = await api.login_token("perm_normal", "Perm#2026aa")

    anon = await api.get("/publication-operations/pub_perm")
    assert anon.status == 401

    # normal 对「发布模型包」是 none → 403
    denied = await api.get("/publication-operations/pub_perm", token=normal)
    assert denied.status == 403
    assert denied.err == "auth.forbidden"

    allowed = await api.get("/publication-operations/pub_perm", token=token)
    assert allowed.status == 200, allowed.raw


def test_operation_permission_by_asset_kind(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_operation_permissions)


# ---------------------------------------------------------------------------
# 场景：流程侧历史 / 恢复
# ---------------------------------------------------------------------------
async def _scenario_flow_history(api: Any, dsn: str) -> None:
    await _seed_flow_base(dsn)
    await _seed_flow(dsn, "flw_hist")
    token = await api.ready_token()

    released = await api.post(
        "/flows/flw_hist/release",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": await _flow_revision(dsn, "flw_hist")},
        headers={"Idempotency-Key": _key()},
    )
    assert released.status == 200, released.raw
    release = released.data["release"]

    grey = await api.post(
        f"/flows/flw_hist/releases/{release}/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw
    assert grey.data["phase"] == "grayscale"

    listing = await api.get("/flows/flw_hist/history", token=token)
    assert listing.status == 200, listing.raw
    assert listing.data["total"] == 1
    snapshot_id = listing.data["items"][0]["snapshot_id"]
    assert listing.data["items"][0]["kind"] == "published"

    detail = await api.get(f"/flows/flw_hist/history/{snapshot_id}", token=token)
    assert detail.status == 200, detail.raw
    assert detail.data["snapshot"]["asset_kind"] == "flow"
    assert detail.data["snapshot"]["asset_id"] == "flw_hist"
    assert detail.data["snapshot"]["header"]["name"] == "订单宽表日跑"

    current = await _flow_revision(dsn, "flw_hist")
    restored = await api.post(
        f"/flows/flw_hist/history/{snapshot_id}/restore",
        token=token,
        body={"expected_draft_revision": current},
        headers={"Idempotency-Key": _key()},
    )
    assert restored.status == 201, restored.raw
    assert restored.data["new_draft_revision"] == current + 1
    assert restored.data["restored_from_snapshot_id"] == snapshot_id
    assert await _flow_revision(dsn, "flw_hist") == current + 1


def test_flow_history_and_restore(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_flow_history)


# ---------------------------------------------------------------------------
# 场景：流程 release 门禁 + promote 双指针
# ---------------------------------------------------------------------------
async def _scenario_flow_gate(api: Any, dsn: str) -> None:
    await _seed_flow_base(dsn)
    await _seed_flow(dsn, "flw_gate")
    token = await api.ready_token()
    reviewer = await _make_reviewer(api, token, "flw_rev", "Flw#2026aa", role_key="flw_reviewer")

    released = await api.post(
        "/flows/flw_gate/release",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": await _flow_revision(dsn, "flw_gate")},
        headers={"Idempotency-Key": _key()},
    )
    assert released.status == 200, released.raw
    release = released.data["release"]

    grey = await api.post(
        f"/flows/flw_gate/releases/{release}/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw
    assert grey.data["state_revision"] == 4
    operation_id = grey.data["operation_id"]

    approved = await api.post(
        f"/flows/flw_gate/releases/{release}/approve",
        token=reviewer,
        body={"decision": "approve"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert approved.status == 200, approved.raw
    assert approved.data["phase"] == "ready"
    assert approved.data["state_revision"] == 5

    promoted = await api.post(
        f"/flows/flw_gate/releases/{release}/promote",
        token=token,
        body={},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert promoted.status == 200, promoted.raw
    assert set(promoted.data) == {
        "release",
        "status",
        "promoted_at",
        "publication_operation_id",
        "state_revision",
    }
    assert promoted.data["release"] == release
    assert promoted.data["status"] == "running"
    assert promoted.data["publication_operation_id"] == operation_id
    assert promoted.data["promoted_at"]
    assert promoted.data["state_revision"] == 6

    # D-091：发布归属两列由 promote 在同一事务里回填到流程头（不只是 release 行）。
    head = await _fetch_one(
        dsn,
        "SELECT release, status, promoted_at, publication_operation_id FROM dfc_flow WHERE id = 'flw_gate'",
    )
    assert head["release"] == release
    assert head["status"] == "published"
    assert head["promoted_at"] is not None
    assert str(head["publication_operation_id"]) == operation_id
    # 对外契约的时间口径：库里是 TIMESTAMPTZ，响应里是 `YYYY-MM-DD HH:MM:SS` 串。
    assert timeutil.fmt(head["promoted_at"]) == promoted.data["promoted_at"]
    row = await _fetch_one(
        dsn,
        "SELECT status, promoted_at, publication_operation_id FROM dfc_flow_release"
        " WHERE flow_id = 'flw_gate' AND release = %s",
        (release,),
    )
    assert row["status"] == "running"
    assert row["promoted_at"] is not None
    assert str(row["publication_operation_id"]) == operation_id
    operation = await _fetch_one(dsn, "SELECT phase FROM dfc_publication_operation WHERE id = %s", (operation_id,))
    assert operation["phase"] == "completed"

    detail = await api.get("/flows/flw_gate", token=token)
    assert detail.status == 200, detail.raw
    assert detail.data["release"] == release
    assert detail.data["publication_operation_id"] == operation_id
    assert detail.data["promoted_at"] == promoted.data["promoted_at"]

    # 受理候选只冻结快照，不动流程头两列（仍是上一次 promote 的归属）。
    released_again = await api.post(
        "/flows/flw_gate/release",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": await _flow_revision(dsn, "flw_gate")},
        headers={"Idempotency-Key": _key()},
    )
    assert released_again.status == 200, released_again.raw
    assert released_again.data["promoted_at"] is None
    release_again = released_again.data["release"]
    assert release_again != release
    pending = await _fetch_one(
        dsn,
        "SELECT release, promoted_at, publication_operation_id FROM dfc_flow WHERE id = 'flw_gate'",
    )
    assert pending["release"] == release
    assert pending["promoted_at"] == head["promoted_at"]
    assert str(pending["publication_operation_id"]) == operation_id

    # 重复发布：第二次 promote 成功后两列被刷新、promoted_at 前进。
    grey_again = await api.post(
        f"/flows/flw_gate/releases/{release_again}/grayscale",
        token=token,
        body={"block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey_again.status == 202, grey_again.raw
    assert grey_again.data["state_revision"] == 4
    operation_id_again = grey_again.data["operation_id"]
    assert operation_id_again != operation_id

    approved_again = await api.post(
        f"/flows/flw_gate/releases/{release_again}/approve",
        token=reviewer,
        body={"decision": "approve"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert approved_again.status == 200, approved_again.raw
    assert approved_again.data["phase"] == "ready"
    assert approved_again.data["state_revision"] == 5

    promoted_again = await api.post(
        f"/flows/flw_gate/releases/{release_again}/promote",
        token=token,
        body={},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert promoted_again.status == 200, promoted_again.raw
    assert promoted_again.data["release"] == release_again
    assert promoted_again.data["publication_operation_id"] == operation_id_again
    assert promoted_again.data["state_revision"] == 6

    second = await _fetch_one(
        dsn,
        "SELECT release, status, promoted_at, publication_operation_id FROM dfc_flow WHERE id = 'flw_gate'",
    )
    assert second["release"] == release_again
    assert second["status"] == "published"
    assert second["promoted_at"] > head["promoted_at"]
    assert str(second["publication_operation_id"]) == operation_id_again

    # 发布失败的回滚不改列：对已 completed 的操作再 promote 只会被门禁拒绝。
    refused = await api.post(
        f"/flows/flw_gate/releases/{release_again}/promote",
        token=token,
        body={},
        headers={"Idempotency-Key": _key(), **_if_match(6)},
    )
    assert refused.status == 409, refused.raw
    assert refused.err == "publication.gate_not_ready"
    after_refusal = await _fetch_one(
        dsn,
        "SELECT release, status, promoted_at, publication_operation_id FROM dfc_flow WHERE id = 'flw_gate'",
    )
    assert after_refusal == second


def test_flow_release_gate_and_promote(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_flow_gate)


# ---------------------------------------------------------------------------
# 场景：流程 release rollback
# ---------------------------------------------------------------------------
async def _scenario_flow_rollback(api: Any, dsn: str) -> None:
    await _seed_flow_base(dsn)
    await _seed_flow(dsn, "flw_rb")
    token = await api.ready_token()

    released = await api.post(
        "/flows/flw_rb/release",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": await _flow_revision(dsn, "flw_rb")},
        headers={"Idempotency-Key": _key()},
    )
    assert released.status == 200, released.raw
    release = released.data["release"]
    await api.post(
        f"/flows/flw_rb/releases/{release}/grayscale",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )

    current = await _flow_revision(dsn, "flw_rb")
    rolled = await api.post(
        f"/flows/flw_rb/releases/{release}/rollback",
        token=token,
        body={"expected_draft_revision": current, "target_release": release, "reason": "回退到上一 release"},
        headers={"Idempotency-Key": _key()},
    )
    assert rolled.status == 201, rolled.raw
    assert set(rolled.data) == {"new_draft_revision", "restored_from_release", "operation_id"}
    assert rolled.data["restored_from_release"] == release
    assert rolled.data["new_draft_revision"] == current + 1
    assert await _flow_revision(dsn, "flw_rb") == current + 1

    operations = await _fetch_all(
        dsn, "SELECT id, phase FROM dfc_publication_operation WHERE asset_kind = 'flow' AND asset_id = 'flw_rb'"
    )
    assert len(operations) == 2
    assert rolled.data["operation_id"] in {str(row["id"]) for row in operations}


def test_flow_release_rollback(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_flow_rollback)


# ---------------------------------------------------------------------------
# 场景：D-071 发布侧固定 wire 静态预算（冻结即校验，超限 400 且不联网）
# ---------------------------------------------------------------------------
OVER_BUDGET_PADDING = MAX_WIRE_MESSAGE_BYTES + 1


def _fail_if_nats_connected(calls: list[Any]) -> Any:
    """返回一个假的 `nats.connect`：被调用即记录并失败（发布/上线校验不得联网）。"""

    def _boom(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("发布侧 wire 静态校验不得建立 NATS 连接")

    return _boom


async def _scenario_publish_rejects_oversized_freeze(api: Any, dsn: str, monkeypatch: Any) -> None:
    import nats

    nodes = _nodes_ok()
    # 单个节点的 sub 就超过整条 wire 预算：冻结快照的 payload 必然超限。
    # 按类型取算子节点（`_nodes_ok` 现在是 5 个节点的合法发布画布，下标不再指算子）。
    next(node for node in nodes if node["type"] == "operator")["sub"] = "x" * OVER_BUDGET_PADDING
    await _seed_model(dsn, "mdl_wire_big", version="v3", draft_revision=1, nodes=nodes)
    token = await api.ready_token()

    calls: list[Any] = []
    monkeypatch.setattr(nats, "connect", _fail_if_nats_connected(calls))

    resp = await api.post(
        "/models/mdl_wire_big/publish",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert resp.status == 400, resp.raw
    assert resp.err == "setting.block_too_large", resp.raw
    assert f"{MAX_WIRE_MESSAGE_BYTES}B" in resp.message, resp.message

    # 超限快照不落库、也不产生发布操作（整事务回滚）
    snapshot = await _fetch_one(
        dsn, "SELECT snapshot_id FROM dfc_asset_snapshot WHERE asset_id = 'mdl_wire_big'"
    )
    assert snapshot is None
    operation = await _fetch_one(
        dsn,
        "SELECT id FROM dfc_publication_operation WHERE asset_kind = 'model' AND asset_id = 'mdl_wire_big'",
    )
    assert operation is None
    assert calls == []


def test_publish_rejects_oversized_freeze_without_network(api_db: Any, monkeypatch: Any) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_publish_rejects_oversized_freeze(api, dsn, monkeypatch),
    )


async def _scenario_publish_within_budget(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_wire_ok", version="v3", draft_revision=1)
    token = await api.ready_token()

    published = await api.post(
        "/models/mdl_wire_ok/publish",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert published.status == 200, published.raw
    assert published.data["version"] == "v4"
    assert published.data["build_status"] == "building"

    row = await _fetch_one(
        dsn,
        "SELECT snapshot_id FROM dfc_publication_operation"
        " WHERE asset_kind = 'model' AND asset_id = 'mdl_wire_ok'",
    )
    assert row is not None and row["snapshot_id"]
    stored = await _fetch_one(
        dsn,
        "SELECT snapshot_json, content_hash FROM dfc_asset_snapshot WHERE snapshot_id = %s",
        (row["snapshot_id"],),
    )
    assert stored is not None
    snapshot = stored["snapshot_json"]
    # 落库的快照本身必须过同一条静态预算判定（发布入口与上线入口共用）
    assert publication_gate.assert_frozen_wire_budget(snapshot) <= MAX_WIRE_MESSAGE_BYTES
    assert jsonx.canonical_digest(snapshot) == stored["content_hash"]


def test_publish_within_budget_freezes_snapshot(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_publish_within_budget)


async def _scenario_promote_rejects_oversized_snapshot(api: Any, dsn: str, monkeypatch: Any) -> None:
    import nats

    model_id = "mdl_wire_promote"
    await _seed_model(dsn, model_id, version="v3", draft_revision=1)
    token = await api.ready_token()
    reviewer = await _make_reviewer(api, token, "wire_rev", "Rev#2026ww", role_key="wire_rev")

    published = await api.post(
        f"/models/{model_id}/publish",
        token=token,
        body={"expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert published.status == 200, published.raw
    version = published.data["version"]

    row = await _fetch_one(
        dsn,
        "SELECT id, snapshot_id FROM dfc_publication_operation"
        " WHERE asset_kind = 'model' AND asset_id = %s",
        (model_id,),
    )
    assert row is not None and row["snapshot_id"]
    operation_id = str(row["id"])
    stored = await _fetch_one(
        dsn,
        "SELECT snapshot_json FROM dfc_asset_snapshot WHERE snapshot_id = %s",
        (row["snapshot_id"],),
    )
    assert stored is not None

    # 模拟「历史大快照」：内容与持久化摘要一起改大，绕过摘要一致性校验，
    # 只有发布侧的静态 wire 预算能拦住它。
    oversized = dict(stored["snapshot_json"])
    oversized["padding"] = "x" * OVER_BUDGET_PADDING
    digest = jsonx.canonical_digest(oversized)
    await _write(
        dsn,
        [
            (
                "UPDATE dfc_asset_snapshot SET snapshot_json = %s::jsonb, content_hash = %s"
                " WHERE snapshot_id = %s",
                (json.dumps(oversized, ensure_ascii=False), digest, row["snapshot_id"]),
            ),
            (
                "UPDATE dfc_publication_operation SET content_hash = %s WHERE id = %s",
                (digest, row["id"]),
            ),
        ],
    )
    before = await _fetch_one(dsn, "SELECT current_version FROM dfc_model WHERE id = %s", (model_id,))

    grey = await api.post(
        f"/models/{model_id}/versions/{version}/grayscale",
        token=token,
        body={"operation_id": operation_id, "block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw
    approved = await api.post(
        f"/models/{model_id}/versions/{version}/approve",
        token=reviewer,
        body={"operation_id": operation_id, "decision": "approve", "note": "灰度观察通过"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert approved.status == 200, approved.raw

    calls: list[Any] = []
    monkeypatch.setattr(nats, "connect", _fail_if_nats_connected(calls))

    promoted = await api.post(
        f"/models/{model_id}/versions/{version}/promote",
        token=token,
        body={"operation_id": operation_id},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert promoted.status == 400, promoted.raw
    assert promoted.err == "setting.block_too_large", promoted.raw
    assert calls == []

    after = await _fetch_one(
        dsn, "SELECT phase, state_revision FROM dfc_publication_operation WHERE id = %s", (row["id"],)
    )
    assert after is not None
    assert after["phase"] == "ready"
    assert int(after["state_revision"]) == 5
    pointer = await _fetch_one(dsn, "SELECT current_version FROM dfc_model WHERE id = %s", (model_id,))
    assert pointer["current_version"] == before["current_version"]


def test_promote_rejects_oversized_snapshot(api_db: Any, monkeypatch: Any) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_promote_rejects_oversized_snapshot(api, dsn, monkeypatch),
    )