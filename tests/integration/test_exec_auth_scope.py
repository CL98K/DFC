"""A06（P1）：执行的读 / 钻取 / 停止按「冻结空间 + 当前授权」判定。

设计依据：
- `docs/impl/design-sync-20261205.md:40` A06：旧实现按 `flow_owner` 过滤，成员或动作
  撤销后的可见性/停止权限不符合合同；统一读、停止及钻取的当前空间授权。
- `docs/design/接口契约.md:543-553` 判定列：列表/详情/钻取 = `runtime_monitor.read` ∩
  冻结空间 active 成员；停止 = `runtime_monitor.control` ∩ 成员；业务日志 =
  `execution_log.read`。
- `:1581`（§9.9.1.1）：业务作用域由 execution 冻结 `workspace_id` 解析，不信任客户端
  覆盖；冻结归属缺失失败关闭；读写同谓词。
- `:1633`（§9.9.3）：`flow_owner` 只是历史责任，不能把当前流程 owner/空间反向套到旧执行。

覆盖的失败模式（每条都对应撤销/越权后必须拒绝）：
1. `flow_owner` 是自己但不在冻结空间 → 列表看不到、详情/钻取/停止 404；
2. 有 read 无 control → 详情 200、停止 403 `auth.forbidden`，且不落停止意图；
3. 撤销动作（成员仍在） → 列表清空、详情/钻取 403；
4. 撤销成员 → 列表清空、详情/钻取/停止 404；
5. auditor 无业务执行权限、super 全量可见；跨冻结空间互不可见。

说明：执行面没有「创建执行」HTTP 接口，种子直接进库（与 `test_exec_api.py` 同口径）。
"""

from __future__ import annotations

import json
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import exec_ops as exec_ops_handlers
from dfc.web.handlers.ext import exec_view as exec_view_handlers

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(exec_ops_handlers.ROUTES)
    + list(exec_view_handlers.ROUTES)
)

OTHER_SPACE = "ws_exec_scope_other"


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器 / 种数据
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-exec-auth-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-exec-auth-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _seed_workspace(dsn: str, workspace_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " member_revision, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
        " ON CONFLICT (id) DO NOTHING",
        (workspace_id, workspace_id),
    )


async def _seed_execution(
    dsn: str,
    execution_id: str,
    *,
    owner: str,
    workspace_id: str = support.TEST_WORKSPACE_ID,
    status: str = "running",
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total, created_by,"
        " flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, 'flow_auth', 'r1', %s, %s, 'manual', %s, %s, 20, 10, 100, 1, 2, %s, %s,"
        " 'ready', %s)",
        (
            execution_id,
            f"run_{execution_id}",
            status,
            "t" * 32,
            timeutil.utcnow(),
            owner,
            owner,
            workspace_id,
        ),
    )
    return execution_id


async def _set_member(
    dsn: str,
    user_id: str,
    *,
    workspace_id: str = support.TEST_WORKSPACE_ID,
    status: str = "active",
    actions: dict[str, list[str]] | None = None,
) -> None:
    """直接改成员行；调用方负责 bump 权限修订号（否则进程内快照仍是旧的）。"""
    payload = json.dumps(actions if actions is not None else {"runtime_monitor": ["read"]})
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at,"
        " module_actions) VALUES (%s, %s, %s, 'admin', now(), %s::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = EXCLUDED.status,"
        " module_actions = EXCLUDED.module_actions",
        (workspace_id, user_id, status, payload),
    )


async def _bump(dsn: str) -> None:
    """成员/动作变更后递增 `permission_revision`，让权限快照立刻重载（§9.9.1.1）。"""
    db = Database(dsn, name="dfc-test-exec-auth-bump", min_size=1, max_size=2)
    await db.open()
    try:
        await perm.bump_revision(db)
    finally:
        await db.close()


async def _make_user(api: support.Api, admin: str, account: str, *, role: str = "normal") -> tuple[str, str]:
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


async def _control_intent(dsn: str, execution_id: str) -> str | None:
    rows = await _fetch_all(
        dsn, "SELECT control_intent FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    return rows[0]["control_intent"]


# --------------------------------------------------------------------------- #
# 1. `flow_owner` 不再是授权谓词：不是成员 → 列表/详情/钻取/停止一律拒绝
# --------------------------------------------------------------------------- #
async def _scenario_flow_owner_not_authority(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # bob 被写成 flow_owner，但**不是** ws_test 的成员
    bob_id, bob = await _make_user(api, admin, "scope_bob")
    execution_id = await _seed_execution(dsn, "exe_scope_owner", owner="scope_bob")

    listing = await api.get("/executions", token=bob)
    assert listing.status == 200, listing.raw
    assert listing.data["total"] == 0, listing.data  # 旧 flow_owner 谓词会让他看见

    detail = await api.get(f"/executions/{execution_id}", token=bob)
    assert detail.status == 404 and detail.err == "execution.not_found", detail.raw
    layout = await api.get(f"/executions/{execution_id}/layout", token=bob)
    assert layout.status == 404 and layout.err == "execution.not_found", layout.raw
    stop = await api.post(f"/executions/{execution_id}/stop", token=bob)
    assert stop.status == 404 and stop.err == "execution.not_found", stop.raw
    # 被拒绝的 stop 不得留下任何副作用：control_intent 仍是创建时的默认值 run
    assert await _control_intent(dsn, execution_id) == "run"

    # 成为冻结空间的 active 成员并授予 runtime_monitor.read 后立即可见
    await _set_member(dsn, bob_id, actions={"runtime_monitor": ["read"]})
    await _bump(dsn)

    listing = await api.get("/executions", token=bob)
    assert listing.status == 200, listing.raw
    assert listing.data["total"] == 1

    detail = await api.get(f"/executions/{execution_id}", token=bob)
    assert detail.status == 200, detail.raw
    assert detail.data["execution"]["id"] == execution_id
    layout = await api.get(f"/executions/{execution_id}/layout", token=bob)
    assert layout.status == 200, layout.raw

    # 只有 read：停止仍是 403（可见但无 control 动作），且没有副作用
    stop = await api.post(f"/executions/{execution_id}/stop", token=bob)
    assert stop.status == 403 and stop.err == "auth.forbidden", stop.raw
    assert await _control_intent(dsn, execution_id) == "run"


def test_execution_flow_owner_is_not_authority(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_flow_owner_not_authority)


# --------------------------------------------------------------------------- #
# 2. 撤销动作 / 撤销成员后立即拒绝（列表、详情、钻取、停止同一谓词）
# --------------------------------------------------------------------------- #
async def _scenario_revocation_denies(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    carol_id, carol = await _make_user(api, admin, "scope_carol")
    execution_id = await _seed_execution(dsn, "exe_scope_revoke", owner="scope_carol")
    await _set_member(
        dsn, carol_id, actions={"runtime_monitor": ["read", "control", "recovery"]}
    )
    await _bump(dsn)

    # 撤销前：可读、可停
    assert (await api.get(f"/executions/{execution_id}", token=carol)).status == 200
    stopped = await api.post(f"/executions/{execution_id}/stop", token=carol)
    assert stopped.status == 200, stopped.raw
    assert await _control_intent(dsn, execution_id) == "stop"

    # 撤销**动作**（成员仍 active）：read 一撤，列表清空、详情/钻取 403
    await _set_member(dsn, carol_id, actions={})
    await _bump(dsn)

    listing = await api.get("/executions", token=carol)
    assert listing.status == 200 and listing.data["total"] == 0, listing.raw
    detail = await api.get(f"/executions/{execution_id}", token=carol)
    assert detail.status == 403 and detail.err == "auth.forbidden", detail.raw
    layout = await api.get(f"/executions/{execution_id}/layout", token=carol)
    assert layout.status == 403 and layout.err == "auth.forbidden", layout.raw

    # 撤销**成员**（status=removed）：连存在性都不再泄露 → 404
    await _set_member(
        dsn, carol_id, status="removed", actions={"runtime_monitor": ["read", "control"]}
    )
    await _bump(dsn)

    listing = await api.get("/executions", token=carol)
    assert listing.status == 200 and listing.data["total"] == 0, listing.raw
    detail = await api.get(f"/executions/{execution_id}", token=carol)
    assert detail.status == 404 and detail.err == "execution.not_found", detail.raw
    layout = await api.get(f"/executions/{execution_id}/layout", token=carol)
    assert layout.status == 404 and layout.err == "execution.not_found", layout.raw
    again = await api.post(f"/executions/{execution_id}/stop", token=carol)
    assert again.status == 404 and again.err == "execution.not_found", again.raw


def test_execution_revocation_denies_read_and_stop(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_revocation_denies)


# --------------------------------------------------------------------------- #
# 3. 冻结空间隔离 + 全局身份：auditor 无业务执行权限、super 全量
# --------------------------------------------------------------------------- #
async def _scenario_space_isolation(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_workspace(dsn, OTHER_SPACE)
    dave_id, dave = await _make_user(api, admin, "scope_dave")
    await _seed_execution(dsn, "exe_scope_home", owner="someone")
    await _seed_execution(dsn, "exe_scope_other", owner="someone", workspace_id=OTHER_SPACE)

    # dave 只是 OTHER_SPACE 的成员：只能看那个空间冻结的执行
    await _set_member(dsn, dave_id, workspace_id=OTHER_SPACE)
    await _bump(dsn)

    listing = await api.get("/executions", token=dave)
    assert listing.status == 200, listing.raw
    assert [item["id"] for item in listing.data["items"]] == ["exe_scope_other"]
    home = await api.get("/executions/exe_scope_home", token=dave)
    assert home.status == 404 and home.err == "execution.not_found", home.raw
    other = await api.get("/executions/exe_scope_other", token=dave)
    assert other.status == 200, other.raw

    # super：全量可见（不受成员关系约束）
    super_list = await api.get("/executions", token=admin)
    assert super_list.status == 200 and super_list.data["total"] == 2, super_list.raw
    assert (await api.get("/executions/exe_scope_home", token=admin)).status == 200

    # auditor：可见性上是全局身份，但没有任何业务模块动作 → 403（不是 404）
    _, auditor = await _make_user(api, admin, "scope_dora", role="auditor")
    audit_list = await api.get("/executions", token=auditor)
    assert audit_list.status == 403 and audit_list.err == "auth.forbidden", audit_list.raw
    audit_detail = await api.get("/executions/exe_scope_home", token=auditor)
    assert audit_detail.status == 403 and audit_detail.err == "auth.forbidden", audit_detail.raw
    audit_stop = await api.post("/executions/exe_scope_home/stop", token=auditor)
    assert audit_stop.status == 403 and audit_stop.err == "auth.forbidden", audit_stop.raw

    anonymous = await api.get("/executions")
    assert anonymous.status == 401 and anonymous.err == "auth.required"


def test_execution_space_isolation_and_global_identities(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_space_isolation)


# --------------------------------------------------------------------------- #
# 4. 空间管理员（在冻结空间获授全量执行动作的成员）可以看、可以停
# --------------------------------------------------------------------------- #
async def _scenario_space_admin_can_control(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    erin_id, erin = await _make_user(api, admin, "scope_erin")
    execution_id = await _seed_execution(dsn, "exe_scope_admin", owner="scope_alice")

    # 授权之前：同一空间里的执行一律不可见，停止按 404 处理
    assert (await api.get("/executions", token=erin)).data["total"] == 0
    denied = await api.post(f"/executions/{execution_id}/stop", token=erin)
    assert denied.status == 404 and denied.err == "execution.not_found", denied.raw

    # 成为冻结空间成员并拿到执行的全部空间动作（空间管理员口径）
    await _set_member(
        dsn,
        erin_id,
        actions={
            "execution_log": ["read", "export"],
            "runtime_monitor": ["read", "control", "recovery"],
        },
    )
    await _bump(dsn)

    listing = await api.get("/executions", token=erin)
    assert listing.status == 200 and listing.data["total"] == 1, listing.raw
    detail = await api.get(f"/executions/{execution_id}", token=erin)
    assert detail.status == 200, detail.raw
    logs = await api.get(f"/executions/{execution_id}/logs", token=erin)
    assert logs.status == 200, logs.raw
    stopped = await api.post(f"/executions/{execution_id}/stop", token=erin)
    assert stopped.status == 200, stopped.raw
    assert await _control_intent(dsn, execution_id) == "stop"


def test_execution_space_admin_can_control(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_space_admin_can_control)

