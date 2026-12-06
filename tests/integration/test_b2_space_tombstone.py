"""B2/S05 回归：墓碑空间（`deleted_at` 非空）不能再改成员。

静态审查 S05：`dfc/services/workspace/space.py` 的 `put_member` 锁 `dfc_workspace`
行时只看 `id`，没有 `deleted_at IS NULL`；墓碑空间的 `status` 仍然是 `active`，
于是 SUPER 还能在已永久删除登记的空间里加人/改名单。同文件的 `update_workspace`
（`:646`）与删除意图（`:922`）都按 `deleted_at IS NULL` 过滤，成员写路径是漏网的一条。

用例经由真实 HTTP 走 `PUT /workspaces/{wid}/members/{uid}`，与线上同一条链路。
"""

from __future__ import annotations

import uuid

import pytest
import support
from dfc.store.pg import Database
from dfc.web.handlers.ext import workspaces as workspaces_handler

WORKSPACE_ID = "ws_b2_tomb"
ALIVE_WORKSPACE_ID = "ws_b2_alive"
MEMBER_PAYLOAD = {"status": "active", "module_actions": {}}


async def _execute(dsn: str, sql: str, params: tuple) -> int:
    db = Database(dsn, name="test-b2-tombstone-exec", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict]:
    db = Database(dsn, name="test-b2-tombstone-fetch", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _seed_workspace(
    dsn: str, workspace_id: str, *, name: str, created_by: str, tombstone: bool
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace"
        " (id, name, status, revision, created_by, created_at, updated_at,"
        "  member_revision, direction, module_type, deleted_at)"
        " VALUES (%s, %s, 'active', 1, %s, now(), now(), 1, 'flow', 'business',"
        "  CASE WHEN %s THEN now() ELSE NULL END)",
        (workspace_id, name, created_by, tombstone),
    )


async def _seed_member(dsn: str, workspace_id: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, f"账号 {account} 不存在"
    user_id = str(rows[0]["id"])
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " VALUES (%s, %s, 'removed', 1, %s, now(), '{}'::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO NOTHING",
        (workspace_id, user_id, support.ADMIN_ACCOUNT),
    )
    return user_id


async def _member_status(dsn: str, workspace_id: str, user_id: str) -> str | None:
    rows = await _fetch_all(
        dsn,
        "SELECT status FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (workspace_id, user_id),
    )
    return None if not rows else str(rows[0]["status"])


async def _scenario_tombstone(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    account = f"b2_tomb_{uuid.uuid4().hex[:8]}"
    created = await api.create_user(admin, account, role="normal")
    assert created.status == 201, created.raw

    await _seed_workspace(
        dsn, WORKSPACE_ID, name="墓碑空间", created_by=support.ADMIN_ACCOUNT, tombstone=True
    )
    await _seed_workspace(
        dsn, ALIVE_WORKSPACE_ID, name="在用空间", created_by=support.ADMIN_ACCOUNT, tombstone=False
    )
    user_id = await _seed_member(dsn, WORKSPACE_ID, account)
    alive_user_id = await _seed_member(dsn, ALIVE_WORKSPACE_ID, account)

    headers = {"If-Match": '"workspace-members-1"'}

    def payload() -> dict:
        # 每次写都要带「刚刚读到的」权限版本：建号与上一次成员写都会推进它。
        return {**MEMBER_PAYLOAD, "expected_permission_revision": current[0]}

    current = [await api.permission_revision(admin)]

    # 对照：同一个接口在**在用**空间里应当正常放行（证明过滤只打墓碑）。
    alive = await api.put(
        f"/workspaces/{ALIVE_WORKSPACE_ID}/members/{alive_user_id}",
        token=admin,
        headers=headers,
        body=payload(),
        idempotency_key=str(uuid.uuid4()),
    )
    assert alive.status in (200, 201), alive.raw
    assert await _member_status(dsn, ALIVE_WORKSPACE_ID, alive_user_id) == "active"

    # 缺陷路径：墓碑空间成员写必须被拒（修复前这里是 200/201 且成员被改成 active）。
    current[0] = await api.permission_revision(admin)
    resp = await api.put(
        f"/workspaces/{WORKSPACE_ID}/members/{user_id}",
        token=admin,
        headers=headers,
        body=payload(),
        idempotency_key=str(uuid.uuid4()),
    )
    assert resp.status in (404, 410), resp.raw
    assert resp.err == "workspace.not_found", resp.raw
    assert await _member_status(dsn, WORKSPACE_ID, user_id) == "removed"


def _mount_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    routes = list(workspaces_handler.ROUTES)
    existing = list(__import__("dfc.app", fromlist=["ROUTES"]).ROUTES)
    if routes[0] not in existing:
        monkeypatch.setattr("dfc.app.ROUTES", routes + existing)


def _run(dsn: str, monkeypatch: pytest.MonkeyPatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def main() -> None:
        async with support.running_api(dsn) as api:
            await scenario(api, dsn)

    support.run(main)


def test_tombstone_workspace_members_are_frozen(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_tombstone)
