"""service_log（第 17 模块）的端到端授权契约（契约 §9.7 / §9.17.1）。

2026-12 设计更新后：`service_log` 展示名「系统状态」，平台政策 `read`，不再是保留
模块；管理员可在角色矩阵里给 normal / 自定义角色显式开启（`PUT /permissions` 接受
`service_log=true` 并落库），`copy_from` 复制布尔快照；初始化仍不自动授权（normal
出厂 false）；仅 `identity` 恒为 SUPER。AUDITOR 仍只持有 audit。

`/ops/logs`、`/ops/logs/{id}` 的 handler 声明与服务层守卫
`dfc/services/system/ops.py::assert_ops_logs_read` 都只核 `service_log` 平台模块，
不再叠 SUPER / node / 角色集合：normal / 自定义角色显式开启该位后即可读，
AUDITOR 没有该模块仍 403。`/ops/alerts` 则是另一个模块 `alert`。
"""

from __future__ import annotations

from typing import Any

import dfc.web.routes as web_routes
import psycopg
import support
from dfc.services.auth import perm
from dfc.web.handlers.ext import ops as ops_handler


def _install_routes() -> None:
    """把 §9.15 的运维日志路由桥接进 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(pattern, handler) for pattern, handler in ops_handler.ROUTES if pattern not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _exec(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _force_matrix_bit(dsn: str, role_key: str, module_id: str, allowed: bool = True) -> None:
    """模拟旧数据/直接改库：把角色矩阵的某一位写成 `allowed`，并把权限版本推高一格。

    权限版本变化会让下一请求 `ensure_fresh()` 整块重载，从而真实读回被改写的布尔。
    """
    _exec(
        dsn,
        [
            (
                "UPDATE dfc_role_module SET allowed = %s"
                " WHERE role_key = %s AND module_id = %s",
                (allowed, role_key, module_id),
            ),
            (
                "UPDATE dfc_setting SET value = (COALESCE(NULLIF(value, ''), '0')::bigint + 1)::text,"
                " revision = revision + 1 WHERE key = %s",
                (perm.PERMISSION_REVISION_KEY,),
            ),
        ],
    )


async def _rev(api: support.Api, token: str) -> int:
    return await api.permission_revision(token)


async def _create_role(
    api: support.Api, token: str, key: str, *, copy_from: str | None = None
) -> Any:
    body: dict[str, Any] = {
        "key": key,
        "name": key,
        "expected_permission_revision": await _rev(api, token),
    }
    if copy_from is not None:
        body["copy_from"] = copy_from
    return await api.post("/roles", token=token, body=body)


async def _write_modules(api: support.Api, token: str, role_key: str, modules: Any) -> Any:
    return await api.put(
        f"/permissions/{role_key}",
        token=token,
        body={"modules": modules, "expected_permission_revision": await _rev(api, token)},
    )


async def _role_modules(api: support.Api, token: str, role_key: str) -> dict[str, bool]:
    payload = (await api.get("/permissions", token=token)).json["data"]
    for role in payload["roles"]:
        if role["key"] == role_key:
            return role["modules"]
    raise AssertionError(f"{role_key} 不在 GET /permissions 的 roles 里")


async def _create_user(api: support.Api, admin: str, account: str, *, role: str = "normal") -> str:
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    return await api.login_token(account, password)


# ---------------------------------------------------------------------------
# 1. permissions 载荷：17 项，service_log 居末；normal 出厂不自动授权
# ---------------------------------------------------------------------------
def _run_scenario(api_db: str, scenario) -> None:
    _run(api_db, scenario)


async def _check_payload(api: support.Api) -> None:
    admin = await api.ready_token()
    resp = await api.get("/permissions", token=admin)
    assert resp.status == 200, resp.raw
    payload = resp.json["data"]
    assert payload["module_ids"] == list(perm.MODULE_IDS)
    assert len(payload["module_ids"]) == 17
    assert payload["module_ids"][-1] == "service_log"

    table = {role["key"]: role["modules"] for role in payload["roles"]}
    for role_key in ("super", "auditor", "normal"):
        assert set(table[role_key]) == set(perm.MODULE_IDS), role_key
    assert table["super"]["service_log"] is True
    assert table["auditor"]["service_log"] is False
    assert table["normal"]["service_log"] is False
    # identity 是唯一保留位：只有内置 SUPER 持有。
    assert table["super"]["identity"] is True
    assert table["auditor"]["identity"] is False
    assert table["normal"]["identity"] is False
    # AUDITOR 仍然只有 audit 一位。
    assert {mid for mid, allowed in table["auditor"].items() if allowed} == {"audit"}


def test_permissions_payload_has_17_modules(api_db: str) -> None:
    _run_scenario(api_db, _check_payload)


# ---------------------------------------------------------------------------
# 2. 写 service_log=true → 200 并落库（identity 仍被强制 false）
# ---------------------------------------------------------------------------
async def _service_log_grant(api: support.Api) -> None:
    admin = await api.ready_token()

    before = await _role_modules(api, admin, "normal")
    table = dict(before)
    table["service_log"] = True
    granted = await _write_modules(api, admin, "normal", table)
    assert granted.status == 200, granted.raw
    returned = granted.json["data"]["modules"]
    assert returned["service_log"] is True, returned
    assert returned["identity"] is False, returned
    persisted = await _role_modules(api, admin, "normal")
    assert persisted["service_log"] is True, persisted

    # 还原 normal 出厂位（初始化不自动授权），避免影响同库后续用例。
    restore = dict(persisted)
    restore["service_log"] = False
    restored = await _write_modules(api, admin, "normal", restore)
    assert restored.status == 200, restored.raw
    assert (await _role_modules(api, admin, "normal"))["service_log"] is False

    # 自定义角色：整表 true 也放行 service_log，identity 仍被强制回 false。
    created = await _create_role(api, admin, "svc_grant")
    assert created.status == 201, created.raw
    full_true = {module_id: True for module_id in perm.MODULE_IDS}
    ok = await _write_modules(api, admin, "svc_grant", full_true)
    assert ok.status == 200, ok.raw
    returned = ok.json["data"]["modules"]
    assert returned["service_log"] is True, returned
    assert returned["identity"] is False, returned
    assert returned["datasource"] is True, returned
    persisted = await _role_modules(api, admin, "svc_grant")
    assert persisted["service_log"] is True, persisted
    assert persisted["identity"] is False, persisted


def test_put_service_log_true_is_grantable(api_db: str) -> None:
    _run_scenario(api_db, _service_log_grant)


# ---------------------------------------------------------------------------
# 3. modules 必须恰 17 项：缺 service_log / 多未知项 → 400
# ---------------------------------------------------------------------------
async def _exactly_17(api: support.Api) -> None:
    admin = await api.ready_token()

    missing = {module_id: False for module_id in perm.MODULE_IDS if module_id != "service_log"}
    resp = await _write_modules(api, admin, "normal", missing)
    assert resp.status == 400, resp.raw
    assert resp.err == "common.bad_param", resp.raw

    extra = {module_id: False for module_id in perm.MODULE_IDS}
    extra["nope"] = True
    resp = await _write_modules(api, admin, "normal", extra)
    assert resp.status == 400, resp.raw
    assert resp.err == "common.bad_param", resp.raw


def test_put_requires_exactly_17_modules(api_db: str) -> None:
    _run_scenario(api_db, _exactly_17)


# ---------------------------------------------------------------------------
# 4. copy_from 复制 service_log 布尔快照（identity 仍强制 false）
# ---------------------------------------------------------------------------
async def _copy_copies_snapshot(api_db: str, api: support.Api) -> None:
    admin = await api.ready_token()

    created = await _create_role(api, admin, "svc_copy_src")
    assert created.status == 201, created.raw
    # 直接改库模拟「源角色矩阵已开启 service_log」的快照（也会被 ensure_fresh 重载）。
    _force_matrix_bit(api_db, "svc_copy_src", "service_log", True)

    copied = await _create_role(api, admin, "svc_copy_dst", copy_from="svc_copy_src")
    assert copied.status == 201, copied.raw
    dst = await _role_modules(api, admin, "svc_copy_dst")
    assert dst["service_log"] is True, dst
    assert dst["identity"] is False, dst
    payload = (await api.get("/permissions", token=admin)).json["data"]
    src = next(role for role in payload["roles"] if role["key"] == "svc_copy_src")
    # 源确实被改成了 true（证明上面的断言不是「源本来就是 false」的空过）。
    assert src["modules"]["service_log"] is True, src

    # 还原源矩阵，避免影响同库后续用例。
    _force_matrix_bit(api_db, "svc_copy_src", "service_log", False)


def test_copy_from_copies_service_log_snapshot(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        await _copy_copies_snapshot(api_db, api)

    _run(api_db, scenario)


# ---------------------------------------------------------------------------
# 5. /ops/logs 与 /ops/logs/{id}：只核 service_log，不叠 SUPER / node / 角色集合
# ---------------------------------------------------------------------------
async def _ops_logs_module_gate(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    auditor = await _create_user(api, admin, "svc_aud", role="auditor")
    normal = await _create_user(api, admin, "svc_plain")

    ok = await api.get("/ops/logs", token=admin)
    assert ok.status == 200, ok.raw
    assert set(ok.data) == {"items", "next_cursor", "has_more"}
    assert isinstance(ok.data["items"], list)

    # auditor 没有 service_log（只有 audit）→ 403 且 data.module_id=service_log。
    for suffix in ("/ops/logs", "/ops/logs/1"):
        denied = await api.get(suffix, token=auditor)
        assert denied.status == 403, (suffix, denied.raw)
        assert denied.err == "auth.forbidden", (suffix, denied.raw)
        assert denied.data["module_id"] == "service_log", (suffix, denied.raw)

    # normal 出厂没有 service_log → 403。
    for suffix in ("/ops/logs", "/ops/logs/1"):
        denied = await api.get(suffix, token=normal)
        assert denied.status == 403, (suffix, denied.raw)
        assert denied.err == "auth.forbidden", (suffix, denied.raw)
        assert denied.data["module_id"] == "service_log", (suffix, denied.raw)

    # 显式开启 service_log 后守卫放行：列表 200；不存在的单条事件 404 而非 403。
    _force_matrix_bit(dsn, "normal", "service_log", True)
    granted = await api.get("/ops/logs", token=normal)
    assert granted.status == 200, granted.raw
    detail = await api.get("/ops/logs/1", token=normal)
    assert detail.status == 404, detail.raw
    assert detail.err == "resource.not_found", detail.raw

    # 还原 normal 出厂位，避免影响同库后续用例。
    _force_matrix_bit(dsn, "normal", "service_log", False)


def test_ops_logs_only_gate_on_service_log_module(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        await _ops_logs_module_gate(api, api_db)

    _run(api_db, scenario)
