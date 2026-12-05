"""整图恢复校验摘要（台账 §3.1 第 6 条）的集成测试（真实 TCP + 真实 PostgreSQL）。

钉住契约 §9.11 「历史快照/版本恢复产出新草稿」的三条要求
（`docs/design/接口契约.md:921`）：

* **完整恢复图**：恢复出来的图必须还是冻结时那张图，由整图校验摘要守；
  不一致 → 409 `model.restore_unavailable`（契约原文只给了这个错误码）；
* **失败不改草稿**：校验失败时 `draft_revision`、节点、边、历史一律不动；
* **老快照兼容**：本字段之前不存在，没冻结摘要的快照仍按原行为恢复（不因此 409）。

三个场景都用同一个可过保存门禁的主干（start → input → operator → output → end），
快照按 `gate._build_model_snapshot` 的真实形状构造（节点 spec 原样带上，不再是 `{}`）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import jsonx, timeutil
from dfc.services.model.graph_digest import GRAPH_DIGEST_KEY, graph_digest_from
from dfc.services.publication import gate as publication_gate
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import publication as publication_handlers

WORKSPACE_ID = support.TEST_WORKSPACE_ID
DOMAIN_ROUTES = list(publication_handlers.ROUTES) + list(model_handlers.ROUTES)


# --------------------------------------------------------------------------- #
# 脚手架
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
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


async def _write(dsn: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    db = Database(dsn, name="dfc-test-restore-digest-write", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            for sql, params in statements:
                await conn.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-restore-digest-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _user_id(dsn: str, account: str = "admin") -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert row is not None, f"账号 {account} 不存在"
    return str(row["id"])


# --------------------------------------------------------------------------- #
# 造数：一张可过保存门禁的主干图 + 与 gate 同形的快照
# --------------------------------------------------------------------------- #
def _nodes(prefix: str = "n") -> list[dict[str, Any]]:
    return support.publish_nodes(
        prefix,
        operator_spec={"note": "分转元", "operator_ref": {"op": "clean", "version": 1}},
    )


def _edges(prefix: str = "n") -> list[dict[str, Any]]:
    return support.publish_edges(prefix)


def _snapshot_node(node: dict[str, Any]) -> dict[str, Any]:
    """接口形状 → 快照 entry（与 `gate._model_node_entry` 同形的语义部分）。"""
    spec = node.get("spec") or {}
    return {
        "node_id": node["id"],
        "node_type": node["type"],
        "title": node["title"],
        "sub": node.get("sub"),
        "operator": None,
        "spec": json.loads(json.dumps(spec)),
        "params": spec.get("params") if isinstance(spec.get("params"), dict) else {},
        "input_schema": {"fields": spec["fields"]} if isinstance(spec.get("fields"), list) else {},
        "output_schema": {"fields": spec["out"]} if isinstance(spec.get("out"), list) else {},
        "resources": [],
        "file_inputs": [],
    }


def _snapshot(
    model_id: str,
    *,
    version: str = "v1",
    revision: int = 1,
    nodes: list[dict[str, Any]] | None = None,
    edges: list[dict[str, Any]] | None = None,
    with_digest: bool = True,
) -> dict[str, Any]:
    nodes = _nodes() if nodes is None else nodes
    edges = _edges() if edges is None else edges
    snapshot: dict[str, Any] = {
        "schema_version": 1,
        "workspace_id": WORKSPACE_ID,
        "asset_kind": "model",
        "asset_id": model_id,
        "version": version,
        "source_draft_revision": revision,
        "header": {"name": "快照里的旧名字", "desc": "快照里的旧说明"},
        "settings_snapshot": {
            "require_grayscale": True,
            "require_manual_confirm": True,
            "grayscale_blocks": 1,
        },
        "layout": {
            "nodes": [
                {
                    "node_id": node["id"],
                    "x": node.get("x") or 0,
                    "y": node.get("y") or 0,
                    "w": node.get("w") or 120,
                    "h": node.get("h") or 60,
                }
                for node in nodes
            ]
        },
        "nodes": [_snapshot_node(node) for node in nodes],
        "edges": [
            {
                "edge_id": edge["id"],
                "from_node": edge["from"],
                "to_node": edge["to"],
                "label": edge.get("label") or "",
            }
            for edge in edges
        ],
        "dependencies": [],
        "fingerprints": {
            "operator": {},
            "resource": {},
            "file_input": {},
            "package": {},
            "environment": {},
        },
        "package": {"package_id": f"{model_id}@{version}", "ref": "", "manifest_sha256": "", "content_sha256": ""},
    }
    if with_digest:
        # 与 gate._build_model_snapshot 一样：摘要在节点/边成型之后冻结
        snapshot[GRAPH_DIGEST_KEY] = graph_digest_from(snapshot["nodes"], snapshot["edges"])
    return snapshot


async def _seed_model(dsn: str, model_id: str, *, nodes: list[dict[str, Any]] | None = None,
                      edges: list[dict[str, Any]] | None = None) -> None:
    """插一个草稿模型，节点 spec 原样落库（`_seed_model` 式的 `{}` 会毁掉摘要比对）。"""
    nodes = _nodes() if nodes is None else nodes
    edges = _edges() if edges is None else edges
    stamp = timeutil.utcnow()
    statements: list[tuple[str, tuple[Any, ...]]] = [
        (
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
            " created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                "当前名字",
                "v1",
                1,
                "draft",
                "admin",
                "当前说明",
                stamp,
                stamp,
                WORKSPACE_ID,
                support.TEST_CATEGORY_ID,
            ),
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
                    float(node.get("w") or 120),
                    float(node.get("h") or 60),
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
    await _write(dsn, statements)


async def _seed_snapshot(dsn: str, snapshot_id: str, *, snapshot: dict[str, Any], asset_id: str,
                         version: str = "v1", revision: int = 1) -> str:
    """写一个不可变快照（`content_hash` = 整条快照的 JCS 摘要），返回该摘要。"""
    digest = jsonx.canonical_digest(snapshot)
    created_by = await _user_id(dsn)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_asset_snapshot"
                " (snapshot_id, workspace_id, asset_kind, asset_id, kind, source_draft_revision, version,"
                "  build_id, restored_from, snapshot_json, content_hash, created_by, created_at)"
                " VALUES (%s, %s, 'model', %s, 'published', %s, %s, %s, %s, %s::jsonb, %s, %s, %s)",
                (
                    snapshot_id,
                    WORKSPACE_ID,
                    asset_id,
                    revision,
                    version,
                    f"build_{snapshot_id}",
                    None,
                    json.dumps(snapshot, ensure_ascii=False),
                    digest,
                    created_by,
                    timeutil.utcnow(),
                ),
            )
        ],
    )
    return digest


async def _restore(api: Any, token: str, model_id: str, snapshot_id: str, expected: int) -> Any:
    return await api.post(
        f"/models/{model_id}/history/{snapshot_id}/restore",
        token=token,
        body={
            "workspace_id": WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "expected_draft_revision": expected,
            "note": "整图摘要校验",
        },
        headers={"Idempotency-Key": _key()},
    )


async def _draft_rows(dsn: str, model_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT node_id, node_type, title, sub, spec_json FROM dfc_model_node"
        " WHERE model_id = %s ORDER BY node_id",
        (model_id,),
    )


# --------------------------------------------------------------------------- #
# 场景 1：一致 → 放行，且恢复后的图与快照同摘要
# --------------------------------------------------------------------------- #
async def _scenario_consistent(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    await _seed_model(dsn, "mdl_dg_ok")
    snapshot = _snapshot("mdl_dg_ok")
    await _seed_snapshot(dsn, "snap_dg_ok", snapshot=snapshot, asset_id="mdl_dg_ok")

    restored = await _restore(api, token, "mdl_dg_ok", "snap_dg_ok", 1)
    assert restored.status == 201, restored.raw
    assert restored.data["new_draft_revision"] == 2
    assert restored.data["restored_from_snapshot_id"] == "snap_dg_ok"

    head = await _fetch_one(dsn, "SELECT name, draft_revision, status FROM dfc_model WHERE id = 'mdl_dg_ok'")
    assert head["name"] == "快照里的旧名字"
    assert int(head["draft_revision"]) == 2
    assert head["status"] == "draft"

    # 恢复后回读整图重算，必须与快照冻结的摘要相同（这就是 restore 的验收口径）
    rows = await _draft_rows(dsn, "mdl_dg_ok")
    edges = await _fetch_all(
        dsn,
        "SELECT edge_id, from_node, to_node, label FROM dfc_model_edge WHERE model_id = %s",
        ("mdl_dg_ok",),
    )
    assert graph_digest_from(rows, edges) == snapshot[GRAPH_DIGEST_KEY]
    # 节点 spec 真的被恢复（不是只剩骨架）
    operator_row = next(row for row in rows if row["node_id"] == "n_mid")
    spec = operator_row["spec_json"]
    spec = jsonx.loads_strict(spec) if isinstance(spec, str) else spec
    assert spec["operator_ref"] == {"op": "clean", "version": 1}
    assert len(rows) == 5 and len(edges) == 4


def test_restore_with_matching_digest_is_allowed(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_consistent)


# --------------------------------------------------------------------------- #
# 场景 2：快照被篡改（节点属性改了、content_hash 也被改成对得上）→ 409，草稿不动
# --------------------------------------------------------------------------- #
async def _scenario_tampered(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    await _seed_model(dsn, "mdl_dg_bad")
    snapshot = _snapshot("mdl_dg_bad")
    frozen = snapshot[GRAPH_DIGEST_KEY]

    # 篡改：把算子节点的 params 改掉，并同步重算 content_hash —— 字节摘要这层已经骗过去了，
    # 只有整图摘要能看出「图被改了」。
    tampered = json.loads(json.dumps(snapshot))
    for node in tampered["nodes"]:
        if node["node_id"] == "n_mid":
            node["spec"]["params"] = {"mode": "偷偷改过的参数"}
    assert graph_digest_from(tampered["nodes"], tampered["edges"]) != frozen
    await _seed_snapshot(dsn, "snap_dg_bad", snapshot=tampered, asset_id="mdl_dg_bad")

    blocked = await _restore(api, token, "mdl_dg_bad", "snap_dg_bad", 1)
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "model.restore_unavailable"
    assert blocked.data["reason"] == "graph_digest_mismatch"
    # 文案给客户看：说清是整图摘要对不上
    assert "摘要" in blocked.message

    # 失败不改草稿：版本号、名称、图都还是原样
    head = await _fetch_one(dsn, "SELECT name, draft_revision FROM dfc_model WHERE id = 'mdl_dg_bad'")
    assert int(head["draft_revision"]) == 1
    assert head["name"] == "当前名字"
    rows = await _draft_rows(dsn, "mdl_dg_bad")
    operator_row = next(row for row in rows if row["node_id"] == "n_mid")
    spec = operator_row["spec_json"]
    spec = jsonx.loads_strict(spec) if isinstance(spec, str) else spec
    assert spec["operator_ref"] == {"op": "clean", "version": 1}
    # 历史快照本身没被改写
    stored = await _fetch_one(
        dsn, "SELECT content_hash FROM dfc_asset_snapshot WHERE snapshot_id = 'snap_dg_bad'"
    )
    assert stored["content_hash"] == jsonx.canonical_digest(tampered)


def test_tampered_snapshot_is_rejected_and_draft_untouched(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_tampered)


# --------------------------------------------------------------------------- #
# 场景 3：快照没问题，但重建出来的图不是那张图 → 写入后回读不符，整笔回滚
# --------------------------------------------------------------------------- #
async def _scenario_readback_rollback(api: Any, dsn: str, monkeypatch: Any) -> None:
    token = await api.ready_token()
    await _seed_model(dsn, "mdl_dg_rb")
    snapshot = _snapshot("mdl_dg_rb")
    await _seed_snapshot(dsn, "snap_dg_rb", snapshot=snapshot, asset_id="mdl_dg_rb")
    before = await _draft_rows(dsn, "mdl_dg_rb")

    # 模拟「快照没被改，但重建时把节点属性改掉了」：把 start 节点的副标题换掉。
    original = publication_gate._model_payload_from_snapshot

    def _tampered_payload(snap: dict[str, Any], expected: int) -> dict[str, Any]:
        payload = original(snap, expected)
        for node in payload["nodes"]:
            if node["node_id"] == "n_start":
                node["sub"] = "重建时被改掉的副标题"
        return payload

    monkeypatch.setattr(publication_gate, "_model_payload_from_snapshot", _tampered_payload)

    blocked = await _restore(api, token, "mdl_dg_rb", "snap_dg_rb", 1)
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "model.restore_unavailable"
    assert blocked.data["reason"] == "graph_digest_readback_mismatch"
    assert "回滚" in blocked.message

    # 原子性：写入过的草稿随事务一起回滚，节点/边/版本号仍是恢复前的样子
    head = await _fetch_one(dsn, "SELECT name, draft_revision, status FROM dfc_model WHERE id = 'mdl_dg_rb'")
    assert int(head["draft_revision"]) == 1
    assert head["name"] == "当前名字"
    after = await _draft_rows(dsn, "mdl_dg_rb")
    assert after == before
    assert not any(row["sub"] == "重建时被改掉的副标题" for row in after)
    edges = await _fetch_all(
        dsn, "SELECT edge_id FROM dfc_model_edge WHERE model_id = %s", ("mdl_dg_rb",)
    )
    assert len(edges) == len(snapshot["edges"])


def test_readback_mismatch_rolls_back_whole_restore(api_db: Any, monkeypatch: Any) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_readback_rollback(api, dsn, monkeypatch),
    )


# --------------------------------------------------------------------------- #
# 场景 4：老快照（没有整图摘要）仍按原行为恢复，不因缺字段 409
# --------------------------------------------------------------------------- #
async def _scenario_legacy_snapshot(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    await _seed_model(dsn, "mdl_dg_old")
    snapshot = _snapshot("mdl_dg_old", with_digest=False)
    assert GRAPH_DIGEST_KEY not in snapshot
    await _seed_snapshot(dsn, "snap_dg_old", snapshot=snapshot, asset_id="mdl_dg_old")

    restored = await _restore(api, token, "mdl_dg_old", "snap_dg_old", 1)
    assert restored.status == 201, restored.raw
    assert restored.data["new_draft_revision"] == 2
    rows = await _draft_rows(dsn, "mdl_dg_old")
    assert len(rows) == 5


def test_legacy_snapshot_without_digest_still_restores(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_legacy_snapshot)


# --------------------------------------------------------------------------- #
# 场景五：发布冻结路径真的把摘要写进快照（不只是恢复侧能算）
# --------------------------------------------------------------------------- #
async def _scenario_publish_freezes_digest(api: Any, dsn: str) -> None:
    await _seed_model(dsn, "mdl_dg_freeze")
    db = Database(dsn, name="dfc-test-restore-digest-freeze", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            head = {"id": "mdl_dg_freeze", "name": "当前名字", "descr": "当前说明"}
            first, _ = await publication_gate._build_model_snapshot(
                conn, head, workspace_id=WORKSPACE_ID, version="v1",
                source_draft_revision=1, settings={},
            )
            second, _ = await publication_gate._build_model_snapshot(
                conn, head, workspace_id=WORKSPACE_ID, version="v1",
                source_draft_revision=1, settings={},
            )
    finally:
        await db.close()

    assert len(first["nodes"]) == 5 and len(first["edges"]) == 4
    assert GRAPH_DIGEST_KEY in first
    assert first[GRAPH_DIGEST_KEY] == graph_digest_from(first["nodes"], first["edges"])
    # 同一张图重建两次（库不保证返回顺序）→ 摘要必须逐字节一样
    assert second[GRAPH_DIGEST_KEY] == first[GRAPH_DIGEST_KEY]
    # 摘要随快照进 content_hash：改任一节点属性，整条快照的 content_hash 与整图摘要同时变
    content_before = jsonx.canonical_digest(first)
    first["nodes"][0]["title"] = "冻结后被改掉的标题"
    assert jsonx.canonical_digest(first) != content_before
    assert graph_digest_from(first["nodes"], first["edges"]) != second[GRAPH_DIGEST_KEY]


def test_publish_freeze_stores_graph_digest(api_db: Any, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_publish_freezes_digest)
