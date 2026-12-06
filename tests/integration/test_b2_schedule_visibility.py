"""审计 R03 —— `GET /schedule` 必须在空间/实体范围内过滤（真实 HTTP + 真实 PG）。

`dfc/web/handlers/ext/schedule_list.py` 只做模块级门禁（`execution_log/read`），
而 `list_schedules` 的 SQL 是「全 flow 左连 schedule」：任何拿到该模块布尔的非全局
角色都能看到平台上**所有空间**的调度，连已永久删除（`deleted_at` 非空）的流程也在
列表里。契约 §9.9.1 的口径是空间成员可见性：列表只能出现在当前账号可见空间内、
且未 tombstone 的流程。

用例覆盖三条：
1. 非全局角色（仅 ws A 的成员）只看到 A 的活流程；
2. 同一个账号带 `?flow=<别人空间的流程>` 过滤时拿到空列表（实体过滤不能绕过空间过滤）；
3. 全局角色（SUPER）看到所有空间的活流程，但**看不到**已删除流程。

修复前三条都会红：列表是全量 flow，`?flow=` 也能命中任意空间的流程。
"""

from __future__ import annotations

from typing import Any

import psycopg
import support
from dfc.web.handlers.ext import schedule_list as schedule_handlers

ROLE = "b2_sched_viewer"
WS_A = "ws_b2_sched_a"
WS_B = "ws_b2_sched_b"
FLOW_A = "flw_b2_sched_a"
FLOW_A_GONE = "flw_b2_sched_a_gone"
FLOW_B = "flw_b2_sched_b"
PASSWORD = "Passw0rd#2026"

ROUTES = list(schedule_handlers.ROUTES)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _exec(dsn: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _workspace_sql(workspace_id: str, name: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " updated_at, member_revision, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'admin', now(), now(), 1, 'flow', 'business')",
        (workspace_id, name),
    )


def _classification_sql(workspace_id: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
        " created_by, created_at) VALUES (%s, %s, %s, false, 1, 'admin', now())",
        (f"cat_{workspace_id}", workspace_id, f"{workspace_id} 默认分类"),
    )


def _flow_sql(
    flow_id: str, name: str, workspace_id: str, *, tombstone: bool = False
) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_flow (id, name, status, release, cron, owner, created_at,"
        " updated_at, workspace_id, category_id, deleted_at)"
        " VALUES (%s, %s, 'published', 'v1', '0 2 * * *', 'admin', now(), now(), %s,"
        " %s, CASE WHEN %s THEN now() ELSE NULL END)",
        (flow_id, name, workspace_id, f"cat_{workspace_id}", tombstone),
    )


def _schedule_sql(flow_id: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_schedule (flow_id, enabled, cron, timezone, timezone_version,"
        " misfire_policy, overlap_policy, revision, effective_at, next_run)"
        " VALUES (%s, 1, '0 2 * * *', 'Asia/Shanghai', '2026a', 'coalesce_latest',"
        " 'skip', 1, now(), now())",
        (flow_id,),
    )


def _seed(dsn: str, user_id: str) -> None:
    _exec(
        dsn,
        [
            _workspace_sql(WS_A, "B2 调度可见 A"),
            _workspace_sql(WS_B, "B2 调度可见 B"),
            _classification_sql(WS_A),
            _classification_sql(WS_B),
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at, module_actions) VALUES (%s, %s, 'active', 'admin', now(),"
                " '{}'::jsonb) ON CONFLICT DO NOTHING",
                (WS_A, user_id),
            ),
            _flow_sql(FLOW_A, "B2 可见流程", WS_A),
            _flow_sql(FLOW_A_GONE, "B2 已删流程", WS_A, tombstone=True),
            _flow_sql(FLOW_B, "B2 别人空间流程", WS_B),
            _schedule_sql(FLOW_A),
            _schedule_sql(FLOW_B),
        ],
    )


async def _grant_execution_log(api: support.Api, admin: str, role: str) -> None:
    """建一个只开了 `execution_log` 模块的角色（走真实 `POST /roles` + `PUT /permissions`）。"""
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": role,
            "name": role,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status in (200, 201), created.raw

    catalog = (await api.get("/permissions", token=admin)).json["data"]
    modules = dict(_role_modules(catalog, "normal"))
    modules["execution_log"] = True
    saved = await api.put(
        f"/permissions/{role}",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert saved.status == 200, saved.raw


def _role_modules(catalog: dict[str, Any], key: str) -> dict[str, bool]:
    for role in catalog["roles"]:
        if role["key"] == key:
            return dict(role["modules"])
    raise AssertionError(f"角色 {key} 不在 GET /permissions 里")


async def _viewer_token(api: support.Api, admin: str) -> tuple[str, str]:
    await _grant_execution_log(api, admin, ROLE)
    account = "b2_sched_viewer_u"
    created = await api.create_user(admin, account, role=ROLE, password=PASSWORD)
    assert created.status == 201, created.raw
    token = await api.login_token(account, PASSWORD)
    return str(created.data["id"]), token


def _flow_ids(resp: Any) -> set[str]:
    assert resp.status == 200, resp.raw
    return {str(item["flow_id"]) for item in resp.data}


def test_schedule_list_is_scoped_to_visible_workspaces(api_db: str, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        user_id, viewer = await _viewer_token(api, admin)
        _seed(dsn, user_id)

        visible = await api.get("/schedule", token=viewer)
        assert _flow_ids(visible) == {FLOW_A}, (
            "非全局角色只能看到自己空间里未删除的流程："
            f"{sorted(_flow_ids(visible))}"
        )

        foreign = await api.get(f"/schedule?flow={FLOW_B}", token=viewer)
        assert _flow_ids(foreign) == set(), (
            "别人空间的流程即便显式按 flow 过滤也不能出现："
            f"{sorted(_flow_ids(foreign))}"
        )

        global_view = await api.get("/schedule", token=admin)
        assert _flow_ids(global_view) == {FLOW_A, FLOW_B}, (
            "全局角色看所有空间的活流程，但已永久删除的流程不该出现："
            f"{sorted(_flow_ids(global_view))}"
        )

    _run(api_db, monkeypatch, _scenario)
