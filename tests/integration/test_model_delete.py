"""模型逻辑删除（契约 §9.11 `docs/design/接口契约.md:932-940`）与 `:921` 合并图校验。

覆盖点与契约逐条对应：

- `DELETE /api/v1/models/{id}` 成功 **200 + `data=null`**；同键在 §5.3 窗口内重放**原回执**，
  而不是「已删所以 404」；缺 `Idempotency-Key`、缺 `expected_draft_revision` 都是 400。
- 乐观锁：`expected_draft_revision` 过期 → 409 `model.version_conflict`；对象不存在或已删 → 404。
- 授权（§9.9.1）：不可见 ≠ 403，必须 404（403 本身就是存在性泄露）；可见但该空间没有
  `model.delete` 动作 → 403。`owner` 身份、`model.update`、auditor 都替代不了这个动作。
- 有未完成构建/发布操作 → 409 `model.busy`（§3.2 `:152`），两条腿都要拦：发布操作相位与
  模型版本 `building/grayscale`。
- 删除在同事务里推进 `draft_revision`、落 `deleted_at`、写持久审计；列表/详情/版本端点都不再
  看得到它。
- 契约 `:921`：**只改名称/说明的 PUT 也要按合并后的整图校验**（不能借「没提交 nodes/edges」
  绕过 task-34 的 spec/图语义校验）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_versions as versions_handlers

DOMAIN_ROUTES = list(model_handlers.ROUTES) + list(versions_handlers.ROUTES)


# --------------------------------------------------------------------------- #
# 脚手架
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch: Any, routes: list[tuple]) -> None:
    import dfc.app as app_module

    merged = list(app_module.ROUTES)
    seen = {route[0] for route in merged}
    for route in routes:
        if route[0] in seen:
            continue
        seen.add(route[0])
        merged.append(route)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch, list(DOMAIN_ROUTES))

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-delete-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute_all(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    db = Database(dsn, name="dfc-test-delete-write", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            for sql, params in statements:
                await conn.execute(sql, params)
    finally:
        await db.close()


def _sql(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    support.run(lambda: _execute_all(dsn, statements))


def _rows(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    return support.run(lambda: _fetch_all(dsn, sql, params))


def _row(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = _rows(dsn, sql, params)
    return rows[0] if rows else None


def _seed_model(
    dsn: str,
    model_id: str,
    *,
    owner: str = "admin",
    draft_revision: int = 1,
    nodes: list[dict[str, Any]] | None = None,
    workspace_id: str = "ws_test",
) -> None:
    """造一个 `ws_test` 下的草稿模型（分类 `cat_test`，与画布用例同口径）。"""
    stamp = timeutil.fmt()
    statements: list[tuple[str, tuple]] = [
        (
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner,"
            " descr, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'v1', %s, 'draft', %s, '删除用例说明', %s, %s, %s, 'cat_test')",
            (model_id, f"删除用例-{model_id}", draft_revision, owner, stamp, stamp, workspace_id),
        )
    ]
    for node in nodes or []:
        statements.append(
            (
                "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub,"
                " x, y, w, h, spec_json) VALUES (%s, %s, %s, '', '', 0, 0, 120, 60, %s)",
                (
                    model_id,
                    node["id"],
                    node["type"],
                    json.dumps(node.get("spec") or {}, ensure_ascii=False),
                ),
            )
        )
    _sql(dsn, statements)


async def _seed_member(
    dsn: str, user_id: str, actions: dict[str, list[str]], workspace_id: str = "ws_test"
) -> None:
    await _execute_all(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at, module_actions) VALUES (%s, %s, 'active', 'admin', now(), %s::jsonb)"
                " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active',"
                " module_actions = EXCLUDED.module_actions",
                (workspace_id, user_id, json.dumps(actions)),
            )
        ],
    )
    # 直写成员行不会 bump `permission_revision`，进程内 gate 还握着旧快照，显式失效。
    perm.gate().reset()


def _seed_busy_operation(dsn: str, model_id: str, phase: str = "grayscale") -> None:
    stamp = timeutil.fmt()
    # `requested_by` 有指向 dfc_user(id) 的外键，必须用真实账号 id（不是账号名）。
    admin = _row(dsn, "SELECT id FROM dfc_user WHERE account = 'admin'")
    requested_by = "admin" if admin is None else str(admin["id"])
    _sql(
        dsn,
        [
            (
                "INSERT INTO dfc_publication_operation (id, workspace_id, asset_kind, asset_id,"
                " version, requested_by, frozen_draft_revision, content_hash,"
                " settings_snapshot_json, candidate_nodes_json, phase, created_at, updated_at)"
                " VALUES (%s, 'ws_test', 'model', %s, 'v1', %s, 1, %s,"
                " '{}'::jsonb, '[]'::jsonb, %s, %s, %s)"
                " ON CONFLICT (id) DO UPDATE SET phase = EXCLUDED.phase",
                (
                    f"pop_{model_id}",
                    model_id,
                    requested_by,
                    "0" * 64,
                    phase,
                    stamp,
                    stamp,
                ),
            )
        ],
    )


async def _set_operation_phase(dsn: str, model_id: str, phase: str) -> None:
    await _execute_all(
        dsn,
        [
            (
                "UPDATE dfc_publication_operation SET phase = %s WHERE asset_kind = 'model'"
                " AND asset_id = %s",
                (phase, model_id),
            )
        ],
    )


async def _seed_busy_version(dsn: str, model_id: str, status: str = "building") -> None:
    stamp = timeutil.fmt()
    await _execute_all(
        dsn,
        [
            (
                "INSERT INTO dfc_model_version (model_id, version, status, owner, created_at,"
                " workspace_id) VALUES (%s, 'v9', %s, 'admin', %s, 'ws_test')"
                " ON CONFLICT (model_id, version) DO UPDATE SET status = EXCLUDED.status",
                (model_id, status, stamp),
            )
        ],
    )


def _revision(dsn: str, model_id: str) -> int:
    row = _row(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert row is not None, f"模型 {model_id} 不存在"
    return int(row["draft_revision"])


async def _user_ids_async(dsn: str, accounts: list[str]) -> dict[str, str]:
    rows = await _fetch_all(dsn, "SELECT id, account FROM dfc_user WHERE account = ANY(%s)", (list(accounts),))
    return {str(row["account"]): str(row["id"]) for row in rows}


def _user_ids(dsn: str, accounts: list[str]) -> dict[str, str]:
    return support.run(lambda: _user_ids_async(dsn, accounts))


def _delete_key() -> dict[str, str]:
    return {"Idempotency-Key": str(uuid.uuid4())}


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_delete_model_soft_deletes_hides_and_audits(api_db, monkeypatch):
    """200 + `data=null`、同键重放原回执、列表/详情/版本都排除、审计落库。"""
    _seed_model(api_db, "mdl_del_ok")
    _seed_model(api_db, "mdl_del_keep")

    async def scenario(api, dsn):
        token = await api.ready_token()
        headers = _delete_key()
        body = {"expected_draft_revision": 1}

        resp = await api.delete("/models/mdl_del_ok", token=token, body=body, headers=headers)
        assert resp.status == 200, resp.json
        assert resp.json["data"] is None

        # 同键同体重放：原回执（200 + data=null），不是「已删 404」。
        replay = await api.delete("/models/mdl_del_ok", token=token, body=body, headers=headers)
        assert replay.status == 200, replay.json
        assert replay.json["data"] is None

        gone = await api.get("/models/mdl_del_ok", token=token)
        assert gone.status == 404, gone.json
        assert gone.err == "model.not_found"

        versions = await api.get("/models/mdl_del_ok/versions", token=token)
        assert versions.status == 404, versions.json
        assert versions.err == "model.not_found"

        listed = await api.get("/models", token=token)
        assert listed.status == 200, listed.json
        ids = {item["id"] for item in listed.data}
        assert "mdl_del_ok" not in ids
        assert "mdl_del_keep" in ids

        # 新键再删：对象已不存在 → 404（不重复写审计）。
        again = await api.delete(
            "/models/mdl_del_ok",
            token=token,
            body={"expected_draft_revision": 2},
            headers=_delete_key(),
        )
        assert again.status == 404, again.json
        assert again.err == "model.not_found"

    _run(api_db, monkeypatch, scenario)

    row = _row(api_db, "SELECT deleted_at, draft_revision FROM dfc_model WHERE id = %s", ("mdl_del_ok",))
    assert row is not None
    assert row["deleted_at"] is not None
    assert int(row["draft_revision"]) == 2
    keep = _row(api_db, "SELECT deleted_at FROM dfc_model WHERE id = %s", ("mdl_del_keep",))
    assert keep is not None and keep["deleted_at"] is None

    audits = _rows(
        api_db,
        "SELECT action, target, before_revision, after_revision, change_summary FROM dfc_audit"
        " WHERE target = %s",
        ("mdl_del_ok",),
    )
    deletes = [item for item in audits if item["action"] == "删除模型"]
    assert len(deletes) == 1, audits
    assert int(deletes[0]["before_revision"]) == 1
    assert int(deletes[0]["after_revision"]) == 2
    summary = deletes[0]["change_summary"]
    if isinstance(summary, str):
        summary = json.loads(summary)
    assert summary["deleted_by"], summary


def test_delete_model_requires_key_and_expected_revision(api_db, monkeypatch):
    """缺幂等键 / 缺版本号 / 版本号非整数都是 400，且模型不被改动；未知 id → 404。"""
    _seed_model(api_db, "mdl_del_guard")

    async def scenario(api, dsn):
        token = await api.ready_token()

        no_key = await api.delete(
            "/models/mdl_del_guard", token=token, body={"expected_draft_revision": 1}
        )
        assert no_key.status == 400, no_key.json
        assert no_key.err == "common.bad_param"

        no_rev = await api.delete("/models/mdl_del_guard", token=token, body={}, headers=_delete_key())
        assert no_rev.status == 400, no_rev.json
        assert no_rev.err == "common.bad_param"

        bad_rev = await api.delete(
            "/models/mdl_del_guard",
            token=token,
            body={"expected_draft_revision": "1"},
            headers=_delete_key(),
        )
        assert bad_rev.status == 400, bad_rev.json
        assert bad_rev.err == "common.bad_param"

        unknown = await api.delete(
            "/models/mdl_del_nope",
            token=token,
            body={"expected_draft_revision": 1},
            headers=_delete_key(),
        )
        assert unknown.status == 404, unknown.json
        assert unknown.err == "model.not_found"

    _run(api_db, monkeypatch, scenario)

    row = _row(api_db, "SELECT deleted_at, draft_revision FROM dfc_model WHERE id = %s", ("mdl_del_guard",))
    assert row is not None
    assert row["deleted_at"] is None
    assert int(row["draft_revision"]) == 1


def test_delete_model_conflict_on_stale_revision(api_db, monkeypatch):
    """`expected_draft_revision` 过期 → 409 `model.version_conflict`，不落删除。"""
    _seed_model(api_db, "mdl_del_conflict", draft_revision=3)

    async def scenario(api, dsn):
        token = await api.ready_token()
        stale = await api.delete(
            "/models/mdl_del_conflict",
            token=token,
            body={"expected_draft_revision": 2},
            headers=_delete_key(),
        )
        assert stale.status == 409, stale.json
        assert stale.err == "model.version_conflict"

        fresh = await api.delete(
            "/models/mdl_del_conflict",
            token=token,
            body={"expected_draft_revision": 3},
            headers=_delete_key(),
        )
        assert fresh.status == 200, fresh.json
        assert fresh.json["data"] is None

    _run(api_db, monkeypatch, scenario)
    assert _revision(api_db, "mdl_del_conflict") == 4


def test_delete_model_invisible_404_and_action_gated_403(api_db, monkeypatch):
    """不可见一律 404；可见但没有 `model.delete` 动作一律 403（owner/model.update/auditor 都不算）。"""
    _seed_model(api_db, "mdl_del_auth", owner="m_owner")

    async def scenario(api, dsn):
        admin = await api.ready_token()
        password = "Del#2026aa"
        for account, role in (
            ("m_outsider", "normal"),
            ("m_reader", "normal"),
            ("m_owner", "normal"),
            ("m_deleter", "normal"),
            ("m_auditor", "auditor"),
        ):
            created = await api.create_user(admin, account, role=role, password=password)
            assert created.status == 201, created.json

        ids = await _user_ids_async(dsn, ["m_reader", "m_owner", "m_deleter", "m_auditor"])
        await _seed_member(dsn, ids["m_reader"], {"model": ["read"]})
        await _seed_member(dsn, ids["m_owner"], {"model": ["read", "update"]})
        await _seed_member(dsn, ids["m_deleter"], {"model": ["read", "delete"]})

        body = {"expected_draft_revision": 1}

        outsider = await api.login_token("m_outsider", password)
        invisible = await api.delete("/models/mdl_del_auth", token=outsider, body=body, headers=_delete_key())
        assert invisible.status == 404, invisible.json
        assert invisible.err == "model.not_found"

        reader = await api.login_token("m_reader", password)
        read_only = await api.delete("/models/mdl_del_auth", token=reader, body=body, headers=_delete_key())
        assert read_only.status == 403, read_only.json
        assert read_only.err == "auth.forbidden"

        owner = await api.login_token("m_owner", password)
        owner_update = await api.delete("/models/mdl_del_auth", token=owner, body=body, headers=_delete_key())
        assert owner_update.status == 403, owner_update.json
        assert owner_update.err == "auth.forbidden"

        auditor = await api.login_token("m_auditor", password)
        audited = await api.delete("/models/mdl_del_auth", token=auditor, body=body, headers=_delete_key())
        assert audited.status == 403, audited.json
        assert audited.err == "auth.forbidden"

        # 有 `model.delete` 动作的普通成员可以删（owner 字段不是判据）。
        deleter = await api.login_token("m_deleter", password)
        done = await api.delete("/models/mdl_del_auth", token=deleter, body=body, headers=_delete_key())
        assert done.status == 200, done.json
        assert done.json["data"] is None

    _run(api_db, monkeypatch, scenario)

    ids = _user_ids(api_db, ["m_deleter"])
    audits = _rows(
        api_db,
        "SELECT change_summary FROM dfc_audit WHERE target = %s AND action = '删除模型'",
        ("mdl_del_auth",),
    )
    assert len(audits) == 1, audits
    summary = audits[0]["change_summary"]
    if isinstance(summary, str):
        summary = json.loads(summary)
    assert summary["deleted_by"] == ids["m_deleter"]


def test_delete_model_busy_while_build_or_publish_running(api_db, monkeypatch):
    """未完成的发布操作、`building/grayscale` 版本都拦住删除（409 `model.busy`）。"""
    _seed_model(api_db, "mdl_del_busy")
    _seed_busy_operation(api_db, "mdl_del_busy", phase="grayscale")

    async def scenario(api, dsn):
        token = await api.ready_token()
        body = {"expected_draft_revision": 1}

        by_operation = await api.delete("/models/mdl_del_busy", token=token, body=body, headers=_delete_key())
        assert by_operation.status == 409, by_operation.json
        assert by_operation.err == "model.busy"

        # 发布操作收尾后，构建中的版本仍然意味着「还有未完成操作」。
        await _set_operation_phase(dsn, "mdl_del_busy", "completed")
        await _seed_busy_version(dsn, "mdl_del_busy", status="building")
        by_version = await api.delete("/models/mdl_del_busy", token=token, body=body, headers=_delete_key())
        assert by_version.status == 409, by_version.json
        assert by_version.err == "model.busy"

        # 两条腿都清掉之后才放行。
        await _seed_busy_version(dsn, "mdl_del_busy", status="failed")
        done = await api.delete("/models/mdl_del_busy", token=token, body=body, headers=_delete_key())
        assert done.status == 200, done.json

    _run(api_db, monkeypatch, scenario)
    row = _row(api_db, "SELECT deleted_at FROM dfc_model WHERE id = %s", ("mdl_del_busy",))
    assert row is not None and row["deleted_at"] is not None


def test_put_name_only_still_validates_merged_graph(api_db, monkeypatch):
    """契约 `:921`：只改说明的 PUT 也要按库里的合并图校验，不能借「没提交 nodes」绕过。"""
    _seed_model(
        api_db,
        "mdl_del_graph",
        nodes=[
            {"id": "n_op", "type": "operator", "spec": {"param_bindings": {"p1": {"from_node": "n_ghost", "output_field": "x"}}}},
        ],
    )

    async def scenario(api, dsn):
        token = await api.ready_token()
        rename = await api.put(
            "/models/mdl_del_graph", token=token, body={"expected_draft_revision": 1, "desc": "只改说明"}
        )
        assert rename.status == 400, rename.json
        assert rename.err == "common.bad_param"
        assert "来源节点" in rename.message

        detail = await api.get("/models/mdl_del_graph", token=token)
        assert detail.status == 200, detail.json
        assert detail.data["desc"] == "删除用例说明"
        assert detail.data["draft_revision"] == 1

        # 把库里那张坏图修好，同一个「只改说明」的请求就应当通过。
        await _execute_all(
            dsn,
            [
                (
                    "UPDATE dfc_model_node SET spec_json = '{}' WHERE model_id = %s AND node_id = 'n_op'",
                    ("mdl_del_graph",),
                )
            ],
        )
        # 坏绑定清掉后，节点仍没有 operator_ref：契约「保存完整性补充裁决」
        # 明确「尚未配置的算子节点不能作为合法服务端草稿保存」，仍须 400，且草稿不被改写。
        fixed = await api.put(
            "/models/mdl_del_graph", token=token, body={"expected_draft_revision": 1, "desc": "只改说明"}
        )
        assert fixed.status == 400, fixed.json
        assert fixed.err == "common.bad_param"
        assert "还没有选择算子和版本" in fixed.message

        still = await api.get("/models/mdl_del_graph", token=token)
        assert still.status == 200, still.json
        assert still.data["desc"] == "删除用例说明"
        assert still.data["draft_revision"] == 1

    _run(api_db, monkeypatch, scenario)


def test_put_graph_still_rejects_broken_spec(api_db, monkeypatch):
    """合并图校验不削弱既有画布用例的口径：提交的坏节点仍然 400 且不落库。"""
    _seed_model(api_db, "mdl_del_spec")

    async def scenario(api, dsn):
        token = await api.ready_token()
        payload = {
            "expected_draft_revision": 1,
            "nodes": [
                {
                    "id": "n_bad",
                    "type": "vtable",
                    "title": "表",
                    "spec": {"columns": {"c1": {"name": "a", "nullable": "false"}}},
                }
            ],
            "edges": [],
        }
        resp = await api.put("/models/mdl_del_spec", token=token, body=payload)
        assert resp.status == 400, resp.json
        assert resp.err == "common.bad_param"

    _run(api_db, monkeypatch, scenario)
    assert _revision(api_db, "mdl_del_spec") == 1
