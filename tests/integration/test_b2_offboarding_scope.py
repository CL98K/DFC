"""审计 S04 / S06 —— 离职移交的顺序与接收人校验（真实 HTTP + 真实 PG）。

- S06（`transfer.py` assignments 校验）：`to_user_id` 是本次离职的账号本人时，
  资产会被转给一个紧接着就被禁用的账号，责任落在一个谁都进不去的账号上。
  期望：409 `transfer.owner_ineligible`，且资产归属不变。
- S04（`transfer.py` 调度暂停）：先把 flow 的 owner 改给接收人、再按**原** owner
  查启用中的调度，结果是刚转走的流程再也命中不到，调度继续按原节奏跑。
  期望：离职时的暂停集合按「变更归属前」的命中集合冻结，转走的流程同样被暂停
  （`enabled = 0` 且出现在 `paused_schedule_ids` 里）。

修复前两条都会红：S06 返回 200 并把资产转给本人，S04 返回 200 但
`paused_schedule_ids == []`、`dfc_schedule.enabled` 仍是 1。
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import assets_transfer as transfer_handlers

DOMAIN_ROUTES = list(transfer_handlers.ROUTES)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-b2-offboard-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-b2-offboard-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any]:
    rows = await _fetch_all(dsn, sql, params)
    assert rows, f"没有查到期望的行：{sql}"
    return rows[0]


async def _user_id(dsn: str, account: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    return str(row["id"])


async def _create_user(api: support.Api, token: str, account: str, password: str) -> str:
    resp = await api.create_user(token, account, role="normal", password=password)
    assert resp.status == 201, f"建账号失败：{resp.status} {resp.raw}"
    payload = resp.data["user"] if "user" in resp.data else resp.data
    return str(payload["id"])


async def _join(dsn: str, workspace_id: str, user_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), '{}'::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active'",
        (workspace_id, user_id),
    )


async def _seed_flow(dsn: str, flow_id: str, *, owner: str, workspace_id: str = "ws_test") -> None:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_flow"
        " (id, name, status, release, cron, owner, created_at, updated_at, workspace_id,"
        "  category_id)"
        " VALUES (%s, %s, 'published', 'v1', '0 3 * * *', %s, %s, %s, %s, 'cat_test')",
        (flow_id, f"离职流程 {flow_id}", owner, stamp, stamp, workspace_id),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_schedule (flow_id, enabled, cron, timezone, timezone_version,"
        " misfire_policy, overlap_policy, revision, effective_at, next_run, last_run,"
        " paused_reason) VALUES (%s, 1, '0 3 * * *', 'Asia/Shanghai', '2026a',"
        " 'coalesce_latest', 'skip', 1, %s, %s, NULL, NULL)",
        (flow_id, stamp, timeutil.fmt(stamp)),
    )


def _key() -> str:
    return str(uuid.uuid4())


async def _offboarding_plan(api: support.Api, token: str, user_id: str) -> dict[str, Any]:
    plan = await api.get(f"/users/{user_id}/offboarding", token=token)
    assert plan.status == 200, plan.raw
    return plan.data


def _plan_body(plan: dict[str, Any], *, workspace_id: str, to_user_id: str) -> dict[str, Any]:
    assets = [
        {"kind": item["kind"], "id": item["id"], "expected_revision": item["revision"]}
        for item in plan["assets"]
        if item["workspace_id"] == workspace_id
    ]
    assert assets, plan
    return {
        "expected_user_revision": plan["revision"],
        "expected_permission_revision": plan["permission_revision"],
        "asset_set_hash": plan["asset_set_hash"],
        "assignments": [
            {"workspace_id": workspace_id, "to_user_id": to_user_id, "assets": assets}
        ],
    }


# --------------------------------------------------------------------------- #
# S06：接收人不能是本次离职的账号本人
# --------------------------------------------------------------------------- #
async def _scenario_self_target(api: support.Api, dsn: str, admin: str, admin_id: str) -> None:
    off_id = await _create_user(api, admin, "b2_off_self", "OffSelf#2026aa")

    flow_id = "flw_b2_off_self"
    await _seed_flow(dsn, flow_id, owner="b2_off_self")
    # 接收人校验（`_assert_target_owner`）只放行「目标空间的启用成员」；
    # 离职人本人也是 ws_test 的启用成员，于是「本人接收自己」这笔移交会一路走通。
    await _join(dsn, "ws_test", admin_id)
    await _join(dsn, "ws_test", off_id)

    plan = await _offboarding_plan(api, admin, off_id)
    body = _plan_body(plan, workspace_id="ws_test", to_user_id=off_id)
    resp = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.owner_ineligible", resp.raw
    assert resp.data.get("user_id") == off_id, resp.raw

    # 归属没动，账号也没被禁用（整笔离职被拒，不留半成品）
    owner_row = await _fetch_one(dsn, "SELECT owner FROM dfc_flow WHERE id = %s", (flow_id,))
    assert owner_row["owner"] == "b2_off_self", owner_row
    user_row = await _fetch_one(dsn, "SELECT status FROM dfc_user WHERE id = %s", (off_id,))
    assert user_row["status"] == "active", user_row


async def _scenario_offboarding_scope(api: support.Api, dsn: str) -> None:
    """两条用例共用一个 API 进程：`ready_token()` 会把引导超管的密码改掉，
    同一套库里再调一次就拿不到初始口令了，所以放在同一个场景里顺序跑。"""
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    await _scenario_self_target(api, dsn, admin, admin_id)
    await _scenario_paused_after_transfer(api, dsn, admin, admin_id)


def test_offboarding_scope(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_offboarding_scope)


# --------------------------------------------------------------------------- #
# S04：转走归属的流程，其启用调度也必须被暂停
# --------------------------------------------------------------------------- #
async def _scenario_paused_after_transfer(
    api: support.Api, dsn: str, admin: str, admin_id: str
) -> None:
    off_id = await _create_user(api, admin, "b2_off_flow", "OffFlow#2026aa")

    flow_id = "flw_b2_off_flow"
    await _seed_flow(dsn, flow_id, owner="b2_off_flow")
    await _join(dsn, "ws_test", admin_id)

    plan = await _offboarding_plan(api, admin, off_id)
    body = _plan_body(plan, workspace_id="ws_test", to_user_id=admin_id)
    done = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert done.status == 200, done.raw

    # 流程归属已改成接收人（这是既有正确行为）
    owner_row = await _fetch_one(dsn, "SELECT owner FROM dfc_flow WHERE id = %s", (flow_id,))
    assert owner_row["owner"] == support.ADMIN_ACCOUNT, owner_row
    # 但它的启用调度必须已经在同一事务里被暂停：负责人走了，节奏不能继续按原样跑
    assert done.data["paused_schedule_ids"] == [flow_id], done.data
    schedule = await _fetch_one(
        dsn, "SELECT enabled, paused_reason FROM dfc_schedule WHERE flow_id = %s", (flow_id,)
    )
    assert schedule["enabled"] == 0, schedule
    assert schedule["paused_reason"] == "owner_offboarded", schedule
