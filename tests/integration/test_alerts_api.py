"""告警读权限的「分半授权」集成测试（真实 Tornado + 真实 PostgreSQL）。

契约把告警读写成两类授权（`docs/design/接口契约.md:698`、`:1848`）：

* **平台级**告警：只给全局角色（super / auditor），动作是 `audit.read_export`；
* **业务级**告警：`execution.read` ∩ 该告警所属空间的 active 成员。

`required_perms` 一个方法只能挂一个动作，表达不了「平台这半或业务那半」，所以
`GET /alerts` 与 `GET /alerts/{id}` 改成了 `required_perms = {}` +
`auth_only_methods = {"GET"}`，判权下移到 `alerts_service.assert_alert_read`，
行级可见性仍由 `_visible_where` / `_assert_visible` 收窄（D-203，范式同 task-45 的
`dfc/web/handlers/ext/bus.py`）。

本文件只证明这一件事：两半各自有正向证据，且把普通用户的 `execution.read` 降成
`none` 之后两个端点都真的被拒——后者是反向控制，证明 200 不是被登录态或某个兜底
路径放行的，也证明 `auth_only_methods` 只是把判权下移。
"""

from __future__ import annotations

import psycopg
import pytest

import dfc.web.routes as web_routes
import support
from dfc.web.handlers.ext import alerts as alerts_handler

NEW_ROUTES = list(alerts_handler.ROUTES)

#: 两个受「分半授权」约束的端点。
ALERT_PATHS = ("/alerts", None)


def _install_routes() -> None:
    """把告警路由桥接到 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(pattern, handler) for pattern, handler in NEW_ROUTES if pattern not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()

#: 平台级告警（只有全局角色能看）与业务级告警（ws_test 的成员能看）。
PLATFORM_ALERT = "al_perm_plat"
WORKSPACE_ALERT = "al_perm_ws"


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _create_user(api: support.Api, admin: str, account: str, *, role: str = "normal"):
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


def _add_member(dsn: str, user_id: str, workspace_id: str = "ws_test") -> None:
    _seed(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at) VALUES (%s, %s, 'active', 'admin', now())"
                " ON CONFLICT DO NOTHING",
                (workspace_id, user_id),
            )
        ],
    )


def _base_seed() -> list[tuple[str, tuple]]:
    """一个空间 + 一条平台级告警 + 一条业务级告警。"""
    return [
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_test", "默认空间"),
        ),
        (
            "INSERT INTO dfc_alert (id, level, type, title, ts, scope, resource_kind,"
            " resource_id, component, role, revision) VALUES (%s, 'critical', 'exec_failed',"
            " %s, now(), 'platform', 'execution', 'exe_perm', 'scheduler', 'worker', 1)",
            (PLATFORM_ALERT, "平台级告警"),
        ),
        (
            "INSERT INTO dfc_alert (id, level, type, title, ts, scope, workspace_id,"
            " resource_kind, resource_id, component, role, revision) VALUES"
            " (%s, 'warning', 'exec_failed', %s, now(), 'workspace', %s, 'execution',"
            " 'exe_perm', 'scheduler', 'worker', 1)",
            (WORKSPACE_ALERT, "业务级告警", "ws_test"),
        ),
    ]


async def _perm_revision(api: support.Api, token: str) -> int:
    """当前权限版本号（`PUT /permissions/{role}` 的 CAS 前置）。"""
    return await api.permission_revision(token)


async def _role_modules(api: support.Api, admin: str, role_key: str) -> dict[str, bool]:
    """`GET /permissions` 里该角色当前的 16 个模块布尔（全量替换的基线）。"""
    resp = await api.get("/permissions", token=admin)
    assert resp.status == 200, resp.json
    for role in resp.data["roles"]:
        if role["key"] == role_key:
            return dict(role["modules"])
    raise AssertionError(f"{role_key} 不在 GET /permissions 的 roles 里")


async def _set_alert_modules(api: support.Api, admin: str, **overrides: bool) -> None:
    """按契约 §9.7 全量写 normal 的 17 个模块布尔，只覆盖 `overrides` 里的位。

    告警读权限在模块模型里落在两处：

    * 平台安全告警 → `alert` 模块（`perm.can_platform`，AUDITOR 无此模块）；
    * 业务告警 → `runtime_monitor` 模块 ∩ 该冻结空间的 active 成员。

    `PUT /permissions/{role}` 只认「恰含 17 项的 modules + expected_permission_revision」，
    缺项即 400，所以这里必须在当前表上改位，而不是只发一格。
    """
    modules = await _role_modules(api, admin, "normal")
    unknown = set(overrides) - set(modules)
    assert not unknown, f"未知模块位：{sorted(unknown)}"
    modules.update(overrides)
    resp = await api.put(
        "/permissions/normal",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await _perm_revision(api, admin),
        },
    )
    assert resp.status == 200, resp.json
    for module_id, expected in overrides.items():
        assert resp.data["modules"][module_id] is expected, resp.json


def _paths(alert_id: str) -> tuple[str, ...]:
    return ("/alerts", f"/alerts/{alert_id}")


def test_alert_read_permission_covers_both_halves(api_db):
    """平台告警读闸门是 ``alert`` 模块，业务告警是 ``runtime_monitor.read`` ∩ 成员。

    两半是**独立**的，不能用一侧的成功推断另一侧：

    * super 全通过；
    * auditor 只有 ``audit`` 模块 → 403，data 精确为
      ``{"module_id": "alert", "action": "read"}``（契约 §9.15「AUDITOR 无此模块」）；
    * normal 出厂即持 ``alert`` 模块 → 平台告警是可读的只读摘要（200）；
    * 关掉 ``alert`` 位 → 平台详情 404 ``alert.not_found``（与不存在同形），
      业务告警仍可读，证明 200 不是登录态兜底；
    * 再把 ``runtime_monitor`` 位也关掉 → 两个端点都必须 403。
    """
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()

        # 未登录：401。auth_only_methods 只声明「必须先登录」，不放行匿名。
        for path in _paths(WORKSPACE_ALERT):
            anon = await api.get(path)
            assert anon.status == 401, anon.json
            assert anon.err == "auth.required"

        # super：全局角色（锁定动作之外一律放行）
        for path in _paths(PLATFORM_ALERT):
            by_admin = await api.get(path, token=admin)
            assert by_admin.status == 200, by_admin.json

        # auditor：只有 audit 模块，平台告警没有读旁路
        _, auditor = await _create_user(api, admin, "alert_perm_auditor", role="auditor")
        for path in _paths(PLATFORM_ALERT):
            by_auditor = await api.get(path, token=auditor)
            assert by_auditor.status == 403, by_auditor.json
            assert by_auditor.err == "auth.forbidden"
            assert by_auditor.data == {"module_id": "alert", "action": "read"}, by_auditor.json

        # normal：出厂持 alert 模块 + ws_test 成员 → 平台摘要与业务行都能读
        user_id, token = await _create_user(api, admin, "alert_perm_reader")
        _add_member(api_db, user_id)
        for path in _paths(PLATFORM_ALERT) + _paths(WORKSPACE_ALERT):
            seen = await api.get(path, token=token)
            assert seen.status == 200, f"{path}: {seen.json}"
        listing = await api.get("/alerts", token=token)
        assert listing.status == 200, listing.json
        ids = {item["id"] for item in listing.data["items"]}
        assert {PLATFORM_ALERT, WORKSPACE_ALERT} <= ids, listing.json

        # 只关平台半边：平台**详情**按不可见处理（列表本身仍是 200，只是被过滤），业务行仍可见
        await _set_alert_modules(api, admin, alert=False)
        hidden = await api.get(f"/alerts/{PLATFORM_ALERT}", token=token)
        assert hidden.status == 404, hidden.json
        assert hidden.err == "alert.not_found"
        listing = await api.get("/alerts", token=token)
        assert listing.status == 200, listing.json
        assert PLATFORM_ALERT not in {item["id"] for item in listing.data["items"]}, listing.json
        for path in _paths(WORKSPACE_ALERT):
            business_only = await api.get(path, token=token)
            assert business_only.status == 200, f"{path}: {business_only.json}"

        # 两位全关：粗粒度门必须 403，data 形状与 auditor 一致
        await _set_alert_modules(api, admin, alert=False, runtime_monitor=False)
        for path in _paths(PLATFORM_ALERT) + _paths(WORKSPACE_ALERT):
            denied = await api.get(path, token=token)
            assert denied.status == 403, f"{path}: {denied.json}"
            assert denied.err == "auth.forbidden"
            assert denied.data == {"module_id": "alert", "action": "read"}, denied.json

        # 恢复出厂值，避免影响后续断言
        await _set_alert_modules(api, admin, alert=True, runtime_monitor=True)
        for path in _paths(PLATFORM_ALERT) + _paths(WORKSPACE_ALERT):
            again = await api.get(path, token=token)
            assert again.status == 200, f"{path}: {again.json}"

    _run(api_db, scenario)


def test_node_offline_alert_is_listed_as_a_node_domain(api_db):
    """节点失联告警属于平台 ``node_health`` 域，且 ``?node_id=`` 能筛到它（D-253 尾账）。

    契约 §9.15：自然 node.offline 是 ``platform/node_health``，必含 node_id、
    ``operation_id=null``；不得归入 node_operation（那是节点维护操作的结果域）。
    读侧按模块闸门：normal 持 alert 模块即读平台摘要，auditor 无 alert 模块 → 403。
    """
    node_id = "nd_api_offline"
    _seed(
        api_db,
        [
            _base_seed()[0],
            (
                "INSERT INTO dfc_alert (id, level, type, title, target, ts, scope,"
                " node_id, revision, condition_state, evidence_json) VALUES"
                " ('al_api_node_offline', 'warning', 'node.offline', '节点失联', %s,"
                " now(), 'platform', %s, 1, 'active', %s::jsonb)",
                (node_id, node_id, '{"node_id": "nd_api_offline", "timeout_seconds": 180}'),
            ),
        ],
    )

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get(f"/alerts?node_id={node_id}", token=admin)
        assert listing.status == 200, listing.json
        rows = [item for item in listing.data["items"] if item["id"] == "al_api_node_offline"]
        assert len(rows) == 1, listing.json
        item = rows[0]
        assert item["state_domain"] == "node_health", item
        assert item["execution_id"] is None, item
        assert item["operation_id"] is None, item
        assert item["node_id"] == node_id, item

        _, auditor = await _create_user(api, admin, "alert_node_auditor", role="auditor")
        by_auditor = await api.get("/alerts/al_api_node_offline", token=auditor)
        assert by_auditor.status == 403, by_auditor.json
        assert by_auditor.data == {"module_id": "alert", "action": "read"}, by_auditor.json

        _, token = await _create_user(api, admin, "alert_node_normal")
        by_normal = await api.get("/alerts/al_api_node_offline", token=token)
        assert by_normal.status == 200, by_normal.json
        assert by_normal.data["state_domain"] == "node_health"

    _run(api_db, scenario)
