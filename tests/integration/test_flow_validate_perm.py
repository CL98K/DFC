"""`POST /flows/{id}/validate` 的授权矩阵与 403/404 形状（契约 §9.4 `:1586`）。

契约 `:1586` 要求 validate 的动作是 `flow.test`，不是 `update`：

- 平台层（L2）先判角色 16 布尔：角色没有 `flow` 模块 → 403 `{module_id, action}`；
- 服务层再判对象与空间（L3）：先按可见性 404（不可见 = 不存在，不泄露「有但不给你」），
  可见之后才判「active 成员 ∧ 成员 `module_actions["flow"]` 含 `test`」→ 403
  `{module_id, action, workspace_id}`；
- SUPER 直通（契约 §9.9.1 `S` 的联合断言）。

`auditor` 的全局只读不适用于 `flow.test`：它没有 `flow` 模块位，L2 就拒绝，
所以这里断言的是模块门的 403 形状（不含 workspace_id，不泄露任何空间线索）。
"""

from __future__ import annotations

import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers import flow as flow_handlers

DOMAIN_ROUTES = list(flow_handlers.ROUTES)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-flow-perm-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-flow-perm-read", min_size=1, max_size=2)
    await db.open()
    try:
        rows = await db.fetch_all(sql, params)
        return rows[0] if rows else None
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    found = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert found is not None, account
    return str(found["id"])


async def _create_user(api: support.Api, admin: str, account: str, *, role: str, password: str) -> str:
    resp = await api.create_user(admin, account, role=role, password=password)
    assert resp.status == 201, f"建账号失败：{account} {resp.status} {resp.raw}"
    return str(resp.data["id"])


def _category_of(workspace_id: str) -> str:
    if workspace_id == support.TEST_WORKSPACE_ID:
        return support.TEST_CATEGORY_ID
    return f"cat_{workspace_id}"


async def _seed_category(dsn: str, workspace_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, false, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (_category_of(workspace_id), workspace_id, support.TEST_CATEGORY_NAME),
    )


async def _create_workspace(
    api: support.Api,
    dsn: str,
    token: str,
    name: str,
    *,
    direction: str,
    members: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """建空间并补分类行（资产头的分类外键是空间内资源）。"""
    body: dict[str, Any] = {"name": name, "remark": "", "direction": direction}
    if members:
        body["members"] = list(members)
    resp = await api.post(
        "/workspaces", token=token, headers={"Idempotency-Key": _key()}, body=body
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    await _seed_category(dsn, str(resp.data["id"]))
    return dict(resp.data)


async def _seed_flow(
    dsn: str, flow_id: str, *, workspace_id: str, owner: str
) -> None:
    """最小可校验的 flow 头（空草稿：校验结果 `ok=false`，但权限判定不依赖草稿）。"""
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
        " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'draft', NULL, 1, NULL, 30, 30, 5, %s, %s, %s, %s, %s)",
        (
            flow_id,
            f"校验权限-{flow_id}",
            owner,
            stamp,
            stamp,
            workspace_id,
            _category_of(workspace_id),
        ),
    )


async def _validate(api: support.Api, token: str, flow_id: str) -> support.Response:
    return await api.post(f"/flows/{flow_id}/validate", token=token)


async def _scenario_flow_validate_permissions(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _user_id(dsn, support.ADMIN_ACCOUNT)  # 断言引导超管已存在

    ok_pw = "FlowOk#2026aa"
    lack_pw = "FlowLack#2026aa"
    other_pw = "FlowOther#2026aa"
    audit_pw = "FlowAudit#2026aa"

    ok_id = await _create_user(api, admin, "flow_perm_ok", role="normal", password=ok_pw)
    lack_id = await _create_user(api, admin, "flow_perm_lack", role="normal", password=lack_pw)
    await _create_user(api, admin, "flow_perm_other", role="normal", password=other_pw)
    await _create_user(api, admin, "flow_perm_auditor", role="auditor", password=audit_pw)

    workspace = await _create_workspace(
        api,
        dsn,
        admin,
        "校验权限空间",
        direction="flow",
        members=[
            {"user_id": ok_id, "module_actions": {"flow": ["test"]}},
            {"user_id": lack_id, "module_actions": {}},
        ],
    )
    workspace_id = str(workspace["id"])

    await _seed_flow(dsn, "flw_perm_ok", workspace_id=workspace_id, owner="flow_perm_ok")
    await _seed_flow(dsn, "flw_perm_lack", workspace_id=workspace_id, owner="flow_perm_lack")

    ok_token = await api.login_token("flow_perm_ok", ok_pw)
    lack_token = await api.login_token("flow_perm_lack", lack_pw)
    other_token = await api.login_token("flow_perm_other", other_pw)
    audit_token = await api.login_token("flow_perm_auditor", audit_pw)

    # 1) 在册且有 flow.test、且是归属人 → 200（校验本身只读不落库）
    allowed = await _validate(api, ok_token, "flw_perm_ok")
    assert allowed.status == 200, allowed.raw
    assert "ok" in allowed.data and isinstance(allowed.data["ok"], bool), allowed.data

    # 2) SUPER 直通：即便没有成员动作也能校验别人的 flow
    super_ok = await _validate(api, admin, "flw_perm_ok")
    assert super_ok.status == 200, super_ok.raw
    assert super_ok.data["ok"] is False  # 空草稿必然不通过，但校验是 200

    # 3) 可见（归属人）但缺 flow.test → 403，形状必须是对象动作门的精确认
    denied = await _validate(api, lack_token, "flw_perm_lack")
    assert denied.status == 403, denied.raw
    assert denied.err == "auth.forbidden", denied.json
    assert denied.data == {
        "module_id": "flow",
        "action": "test",
        "workspace_id": workspace_id,
    }, denied.data

    # 4) 在册且有 flow.test，但不是归属人 → 404（可见性先于动作判定，不泄露存在性）
    invisible = await _validate(api, ok_token, "flw_perm_lack")
    assert invisible.status == 404, invisible.raw
    assert invisible.err == "flow.not_found", invisible.json
    assert invisible.data is None, invisible.data

    # 5) 完全不在册的普通账号 → 404（不是 403：403 本身就是存在性泄露）
    outsider = await _validate(api, other_token, "flw_perm_ok")
    assert outsider.status == 404, outsider.raw
    assert outsider.err == "flow.not_found", outsider.json

    # 6) 不存在的 flow → 404
    missing = await _validate(api, admin, "flw_perm_missing")
    assert missing.status == 404, missing.raw
    assert missing.err == "flow.not_found", missing.json

    # 7) 角色没有 flow 模块（auditor）→ 平台模块门 403，形状不含 workspace_id
    module_denied = await _validate(api, audit_token, "flw_perm_ok")
    assert module_denied.status == 403, module_denied.raw
    assert module_denied.err == "auth.forbidden", module_denied.json
    assert module_denied.data == {"module_id": "flow", "action": "test"}, module_denied.data


def test_flow_validate_permission_matrix(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_flow_validate_permissions)
