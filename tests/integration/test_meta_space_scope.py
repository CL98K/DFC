"""数据源的空间边界：可见性 404 与「可见但无动作」403（task-2 回归）。

设计口径（架构 §A.1.R / 契约 :98、:743-:752）：
- 业务资产的空间由对象自身携带，非成员连对象是否存在都不该知道 → **404**
  （`datasource.not_found`，与真正不存在完全同形）；
- 空间内 active 成员但没配该动作 → **403** `auth.forbidden`，
  `data` 带 `module_id` / `action` / `workspace_id`；
- 动作互不隐含：`read` 不隐含 `update` / `delete` / `probe`；
- 归档空间即使 SUPER 也拒绝写入（409 `workspace.not_active`）。

本文件只测服务层数据源门禁（`dfc/services/meta/datasource.py` 的
`visible_row` / `readable_row` / `probe_row` / `create` / `update` / `delete`），
不重复 test_meta_api.py 已覆盖的 CRUD 形状。
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest

from dfc import config
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers import file_input as file_input_handlers
from dfc.web.handlers import meta as meta_handlers
from dfc.web.handlers.ext import table_preview as preview_handlers

import support

KEYRING = config.SecretKeyring("k1", bytes(range(32)))

DOMAIN_ROUTES = (
    list(meta_handlers.ROUTES)
    + list(file_input_handlers.ROUTES)
    + list(preview_handlers.ROUTES)
)

WS_A = "ws_t2_scope_a"
WS_B = "ws_t2_scope_b"
CAT_A = "cat_t2_scope_a"
CAT_B = "cat_t2_scope_b"

PG_CONFIG: dict[str, Any] = {
    "host": "10.0.0.21",
    "port": 3306,
    "db_name": "orders",
    "user": "reader",
    "password": "s3cret-pw",
}


def _mount_routes(monkeypatch) -> None:
    """把本域路由插到 `/api/v1/.*` 兜底之前（与 test_meta_api.py 同法）。"""
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)
    monkeypatch.setattr(config, "ALLOW_LOOPBACK_TARGETS", (), raising=False)


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db, keyring=KEYRING) as api:
            await scenario(api, api_db)

    support.run(_main)


def _sql(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql, params in statements:
            conn.execute(sql, params)


def _seed_workspaces(dsn: str) -> None:
    """两个方向为 datasource 的业务空间 + 各自默认分类。"""
    rows: list[tuple[str, tuple]] = []
    for ws_id, cat_id, name in (
        (WS_A, CAT_A, "空间A"),
        (WS_B, CAT_B, "空间B"),
    ):
        rows.append(
            (
                "INSERT INTO dfc_workspace"
                " (id, name, status, revision, created_by, created_at, remark,"
                "  direction, module_type)"
                " VALUES (%s, %s, 'active', 1, 'system', now(), '', 'datasource', 'business')"
                " ON CONFLICT (id) DO NOTHING",
                (ws_id, name),
            )
        )
        rows.append(
            (
                "INSERT INTO dfc_asset_classification"
                " (id, workspace_id, name, shared, revision, created_by, created_at)"
                " VALUES (%s, %s, '默认分类', false, 1, 'system', now())"
                " ON CONFLICT (id) DO NOTHING",
                (cat_id, ws_id),
            )
        )
    _sql(dsn, rows)


async def _create_user(api: support.Api, admin: str, account: str) -> tuple[str, str]:
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role="normal", password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


async def _set_member_actions(
    dsn: str,
    user_id: str,
    workspace_id: str,
    actions: dict[str, list[str]] | None,
) -> None:
    """直接落库一份成员动作，并递增全局权限版本让进程内缓存重载。"""
    _sql(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace_member"
                " (workspace_id, user_id, status, revision, added_by, added_at,"
                "  module_actions)"
                " VALUES (%s, %s, 'active', 1, 'system', now(), %s)"
                " ON CONFLICT (workspace_id, user_id) DO UPDATE SET"
                " status = 'active', removed_at = NULL, module_actions = EXCLUDED.module_actions",
                (workspace_id, user_id, psycopg.types.json.Jsonb(actions or {})),
            )
        ],
    )
    db = Database(dsn, name="dfc-t2-meta-bump", min_size=1, max_size=2)
    await db.open()
    try:
        await perm.bump_revision(db)
    finally:
        await db.close()


def _ds_body(workspace_id: str, category_id: str, name: str) -> dict[str, Any]:
    return {
        "name": name,
        "type": "postgresql",
        "workspace_id": workspace_id,
        "category_id": category_id,
        "config": dict(PG_CONFIG),
        "remark": "",
    }


def test_datasource_space_scope(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _seed_workspaces(api_db)

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        member_id, member = await _create_user(api, admin, "scope_member")
        _, outsider = await _create_user(api, admin, "scope_outsider")

        # 成员只在 A 空间、只有 read：动作边界因此可以逐个验证。
        await _set_member_actions(dsn, member_id, WS_A, {"datasource": ["read"]})

        created_a = await api.post("/datasources", token=admin, body=_ds_body(WS_A, CAT_A, "空间A库"))
        assert created_a.status == 201, created_a.raw
        ds_a = created_a.data["id"]
        created_b = await api.post("/datasources", token=admin, body=_ds_body(WS_B, CAT_B, "空间B库"))
        assert created_b.status == 201, created_b.raw
        ds_b = created_b.data["id"]

        # 1) 空间成员读本空间对象：200。
        visible = await api.get(f"/datasources/{ds_a}", token=member)
        assert visible.status == 200, visible.raw
        assert visible.data["id"] == ds_a

        # 2) 非成员读 A 的对象：404（隐藏存在性），与真不存在同形。
        hidden = await api.get(f"/datasources/{ds_a}", token=outsider)
        assert hidden.status == 404, hidden.raw
        assert hidden.err == "datasource.not_found"
        missing = await api.get("/datasources/ds_does_not_exist", token=outsider)
        assert missing.status == 404, missing.raw
        assert hidden.json["code"] == missing.json["code"]
        assert hidden.json["message"] == missing.json["message"]

        # 3) 成员读 B 空间的对象：同为 404（可见性按对象自身空间判，不按角色）。
        cross = await api.get(f"/datasources/{ds_b}", token=member)
        assert cross.status == 404, cross.raw
        assert cross.err == "datasource.not_found"

        # 4) 显式按空间列清单：非成员看到的是 workspace.not_found，不是空清单。
        outsider_list = await api.get(
            "/datasources?workspace_id=" + WS_B, token=member
        )
        assert outsider_list.status == 404, outsider_list.raw
        assert outsider_list.err == "workspace.not_found"

        # 5) 可见但缺少 update / delete 动作：403 + data 三元组。
        update = await api.put(f"/datasources/{ds_a}", token=member, body={"remark": "x"})
        assert update.status == 403, update.raw
        assert update.err == "auth.forbidden"
        assert update.data["module_id"] == "datasource"
        assert update.data["action"] == "update"
        assert update.data["workspace_id"] == WS_A

        delete = await api.delete(f"/datasources/{ds_a}", token=member)
        assert delete.status == 403, delete.raw
        assert delete.data["action"] == "delete"

        # 6) 跨空间写入：先被成员身份挡下（403），不会建立任何外部连接。
        blocked_create = await api.post(
            "/datasources", token=member, body=_ds_body(WS_B, CAT_B, "B空间越权库")
        )
        assert blocked_create.status == 403, blocked_create.raw
        assert blocked_create.err == "auth.forbidden"
        assert "不是该业务空间的成员" in blocked_create.json["message"]

        # 7) probe 是独立动作：只有 read 时 403；补 probe 后放行（探测失败仍 200）。
        probe_denied = await api.post(f"/datasources/{ds_a}/test", token=member)
        assert probe_denied.status == 403, probe_denied.raw
        assert probe_denied.data["action"] == "probe"

        await _set_member_actions(dsn, member_id, WS_A, {"datasource": ["read", "probe"]})
        probe_allowed = await api.post(f"/datasources/{ds_a}/test", token=member)
        assert probe_allowed.status == 200, probe_allowed.raw
        assert probe_allowed.data["ok"] is False

        # 8) 归档空间：成员写入 409（状态机先于动作权限的写入层）。
        await _set_member_actions(dsn, member_id, WS_A, {"datasource": ["read", "update"]})
        _sql(
            dsn,
            [
                (
                    "UPDATE dfc_workspace SET status = 'archived' WHERE id = %s",
                    (WS_A,),
                )
            ],
        )
        archived = await api.put(f"/datasources/{ds_a}", token=member, body={"remark": "y"})
        assert archived.status == 409, archived.raw
        assert archived.err == "workspace.not_active"

    _run(api_db, _scenario)


def test_datasource_list_hides_invisible_rows(api_db: str, monkeypatch) -> None:
    """不带 workspace_id 的清单只回「有 read 动作」的空间里的行。"""
    _mount_routes(monkeypatch)
    _seed_workspaces(api_db)

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        member_id, member = await _create_user(api, admin, "scope_list_member")
        await _set_member_actions(dsn, member_id, WS_A, {"datasource": ["read"]})
        for ws_id, cat_id, name in ((WS_A, CAT_A, "A库"), (WS_B, CAT_B, "B库")):
            resp = await api.post(
                "/datasources", token=admin, body=_ds_body(ws_id, cat_id, name)
            )
            assert resp.status == 201, resp.raw

        listing = await api.get("/datasources", token=member)
        assert listing.status == 200, listing.raw
        rows = listing.data
        if isinstance(rows, dict):
            rows = rows["items"]
        assert [row["name"] for row in rows] == ["A库"]
        assert all(row["workspace_id"] == WS_A for row in rows)

    _run(api_db, _scenario)
