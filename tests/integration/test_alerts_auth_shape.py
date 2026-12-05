"""告警读授权形状对齐契约 §9.15（`:1906` / `:1912`）与 §2.2（`:41`）。

这个文件钉住 task-3 的三条口径：

1. 平台告警半边只认 `alert` 模块（`perm.can_platform`）：AUDITOR 没有该模块，必须 403；
   修复前这里走 `audit.read_export`，AUDITOR 反而被放行，是明确的反向漏洞。
2. 业务告警半边 = `runtime_monitor.read` **且** 是目标空间的 active 成员 → 未入册 404。
3. 403 的 `data` 只含 `module_id` / `action`（契约 :41 允许的形状），旧的
   `group_id` / `action_id` / `intent` / `required_any_of` 已废弃，不得再出现。

`/bus` 的授权形状属于另一条任务（L5），本文件不覆盖。
"""

from __future__ import annotations

import psycopg

import support

#: 平台级告警（只有 `alert` 模块持有者可见）与业务级告警（ws_test 成员可见）。
PLATFORM_ALERT = "al_perm_plat"
WORKSPACE_ALERT = "al_perm_ws"

#: 403 时允许出现的 `data` 键（契约 §2.2 :41）。
ALLOWED_FORBIDDEN_KEYS = {"module_id", "action"}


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
    """ws_test + 一条平台告警 + 一条业务告警（形状照抄 `test_alerts_api.py`）。"""
    return [
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system',"
            " now(), 1, 'datasource', 'business') ON CONFLICT (id) DO NOTHING",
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


def test_auditor_denied_with_contract_shaped_data(api_db: str) -> None:
    """AUDITOR 无 `alert` 模块 → 列表/详情都 403，且 data 只含 module_id+action。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        _, auditor = await _create_user(api, admin, "t3_alert_auditor", role="auditor")

        for path in ("/alerts", f"/alerts/{PLATFORM_ALERT}", f"/alerts/{WORKSPACE_ALERT}"):
            resp = await api.get(path, token=auditor)
            assert resp.status == 403, (path, resp.raw)
            assert resp.err == "auth.forbidden", (path, resp.raw)
            # 严格相等：多出 group_id / action_id / intent 之类的旧键同样算失败
            assert resp.data == {"module_id": "alert", "action": "read"}, (path, resp.data)
            assert set(resp.data) <= ALLOWED_FORBIDDEN_KEYS, (path, resp.data)

    _seed(api_db, _base_seed())
    _run(api_db, _scenario)


def test_alert_module_holder_reads_platform_and_member_reads_business(api_db: str) -> None:
    """持 `alert` 模块者（normal 默认持有）可读平台告警；业务告警另需 active 成员身份。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        user_id, token = await _create_user(api, admin, "t3_alert_member", role="normal")

        # 平台告警：半边判定 = perm.can_platform(user, "alert")，normal 默认有该位。
        platform = await api.get(f"/alerts/{PLATFORM_ALERT}", token=token)
        assert platform.status == 200, platform.raw
        assert platform.data["id"] == PLATFORM_ALERT, platform.data

        # 业务告警：有 alert 模块还不够，必须是 ws_test 的 active 成员。
        before = await api.get(f"/alerts/{WORKSPACE_ALERT}", token=token)
        assert before.status == 404, before.raw
        assert before.err == "alert.not_found", before.raw
        assert "permission" not in before.message and "权限" not in before.message, before.raw

        _add_member(api_db, user_id)
        after = await api.get(f"/alerts/{WORKSPACE_ALERT}", token=token)
        assert after.status == 200, after.raw
        assert after.data["id"] == WORKSPACE_ALERT, after.data

    _seed(api_db, _base_seed())
    _run(api_db, _scenario)
