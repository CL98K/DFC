"""角色 × 17 模块布尔的端到端契约（真实 PG + 真实 HTTP）。

覆盖架构 §9.6 与契约 §9.7：`GET /permissions` 的载荷形状（`permission_revision` +
`module_ids` + 每个角色的 17 个布尔 `modules`）、`PUT /permissions/{role}` 的整体覆盖
语义、内置角色不可改、`copy_from` 复制、自定义角色上限、权限版本 CAS（400/409）。

角色不再持有「组 × 动作 × 三态」，也不再有 `matrix` / `platform_policies` /
`space_actions`：模块可见性只有 17 个布尔，空间内的动作另存
`dfc_workspace_member.module_actions`（由 workspace 侧用例覆盖）。
"""

from __future__ import annotations

from typing import Any

import support
from dfc.services.auth import perm

#: `GET /permissions` 顶层键（契约 §9.7）
PAYLOAD_KEYS = {"permission_revision", "module_ids", "roles"}

#: `roles` 项至少含的三键（`modules` 是 17 个稳定 ID → 布尔）
ROLE_REQUIRED_KEYS = {"key", "name", "modules"}

#: `GET /roles` 项的十二键（含 D-109 的只读溯源列）
ROLE_FULL_KEYS = {
    "key", "name", "desc", "remark", "color", "builtin", "user_count",
    "created_at", "created_by", "updated_at", "updated_by", "copy_from",
}

#: 17 个模块 ID，按契约表顺序（8 业务 + 9 平台）
BUSINESS_MODULES = ("datasource", "model", "operator", "lineage",
                    "resource", "flow", "execution_log", "runtime_monitor")
PLATFORM_MODULES = ("overview", "bus", "node", "alert",
                    "workspace", "identity", "audit", "settings", "service_log")
ALL_MODULES = BUSINESS_MODULES + PLATFORM_MODULES


def _blank(**overrides: bool) -> dict[str, bool]:
    """17 个模块的全 false 表（`PUT` 要求完整替换，不能只发改动项）。"""
    table = {module_id: False for module_id in ALL_MODULES}
    table.update(overrides)
    return table


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _rev(api: support.Api, token: str) -> int:
    """契约 §9.7：权限写操作的 CAS 基线取自 `GET /permissions` 的顶层版本。"""
    return await api.permission_revision(token)


async def _create_role(api: support.Api, token: str, key: str, *, copy_from: str | None = None):
    body: dict[str, Any] = {"key": key, "name": key, "expected_permission_revision": await _rev(api, token)}
    if copy_from is not None:
        body["copy_from"] = copy_from
    return await api.post("/roles", token=token, body=body)


async def _write_modules(api: support.Api, token: str, role_key: str, modules: Any):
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


# --------------------------------------------------------------------------- 1. 载荷形状


async def _payload_shape(api: support.Api) -> None:
    admin = await api.ready_token()

    resp = await api.get("/permissions", token=admin)
    assert resp.status == 200, resp.raw
    payload = resp.json["data"]
    assert set(payload) == PAYLOAD_KEYS, "GET /permissions 顶层键与契约 §9.7 不一致"

    # module_ids：17 个稳定 ID，顺序与 perm.MODULE_IDS 完全一致
    assert payload["module_ids"] == list(perm.MODULE_IDS)
    assert payload["module_ids"][:8] == list(BUSINESS_MODULES)
    assert payload["module_ids"][8:] == list(PLATFORM_MODULES)

    roles = payload["roles"]
    keys = [role["key"] for role in roles]
    assert set(keys) >= {"super", "auditor", "normal"}, keys
    assert keys == sorted(keys), "roles 必须按 key 升序"
    for role in roles:
        assert ROLE_REQUIRED_KEYS <= set(role), role
        assert set(role["modules"]) == set(ALL_MODULES), role
        assert all(isinstance(value, bool) for value in role["modules"].values()), role

    table = {role["key"]: role["modules"] for role in roles}

    # 内置角色的出厂位：SUPER 全开、AUDITOR 只有 audit、NORMAL 除 identity/service_log 外全开
    assert all(table["super"].values()), "SUPER 必须 17 位全开"
    assert {mid for mid, allowed in table["auditor"].items() if allowed} == {"audit"}
    assert not table["normal"]["identity"], "identity 是唯一保留位，只能由 SUPER 持有"
    # service_log（「系统状态」）自 §9.17.1 起不是保留位，但初始化不自动授权；
    # 管理员可显式给 normal / 自定义角色开启（见 test_service_log_auth.py）。
    assert not table["normal"]["service_log"], "normal 初始化不自动获得 service_log"
    assert all(table["normal"][mid] for mid in BUSINESS_MODULES)

    assert isinstance(payload["permission_revision"], int)


def test_permissions_payload_shape(api_db: str) -> None:
    _run(api_db, _payload_shape)


# --------------------------------------------------------------------------- 2. /roles 投影


async def _roles_projection(api: support.Api) -> None:
    admin = await api.ready_token()
    listed = (await api.get("/roles", token=admin)).json["data"]
    assert {item["key"] for item in listed} >= {"super", "auditor", "normal"}
    for item in listed:
        assert set(item) == ROLE_FULL_KEYS | {"modules"}, item
        assert set(item["modules"]) == set(ALL_MODULES)


def test_roles_projection_carries_modules(api_db: str) -> None:
    _run(api_db, _roles_projection)


# --------------------------------------------------------------------------- 3. 建角色复制模块位


async def _create_copies_modules(api: support.Api) -> None:
    admin = await api.ready_token()

    created = await _create_role(api, admin, "auditview", copy_from="auditor")
    assert created.status == 201, created.raw
    data = created.json["data"]
    # 201 顶层是角色对象本身（含 modules），不再套 matrix 快照
    assert set(data) == ROLE_FULL_KEYS | {"modules"}, data
    assert data["builtin"] is False
    assert {mid for mid, allowed in data["modules"].items() if allowed} == {"audit"}

    # 不带 copy_from 的自定义角色：17 位全 false，等超管勾选
    blank = await _create_role(api, admin, "blank1")
    assert blank.status == 201, blank.raw
    assert not any(blank.json["data"]["modules"].values()), blank.json["data"]["modules"]


def test_role_create_copies_modules(api_db: str) -> None:
    _run(api_db, _create_copies_modules)


# --------------------------------------------------------------------------- 4. 整体覆盖语义


async def _overwrite_modules(api: support.Api) -> None:
    admin = await api.ready_token()
    assert (await _create_role(api, admin, "mod1")).status == 201

    granted = await _write_modules(
        api, admin, "mod1", _blank(datasource=True, operator=True, identity=True)
    )
    assert granted.status == 200, granted.raw
    body = granted.json["data"]
    # 契约 §9.7：PUT 只回 `{role, modules, permission_revision}`
    assert set(body) == {"role", "modules", "permission_revision"}, body
    assert body["role"]["key"] == "mod1", body["role"]
    table = body["modules"]
    assert table["datasource"] and table["operator"]
    # identity 由 SUPER 独占：传 true 也会被强制回 false（fail-closed）
    assert table["identity"] is False
    assert not table["model"], "未勾选的模块按 false 落库（整体替换，不是局部更新）"

    # 再写一次同样的表：无实际改动 → 版本不动（避免每次重复提交都踢掉 WS 订阅）
    baseline = int(body["permission_revision"])
    same = await _write_modules(api, admin, "mod1", table)
    assert same.status == 200, same.raw
    assert int(same.json["data"]["permission_revision"]) == baseline

    # 全 false = 全部取消授权，是真实改动
    cleared = await _write_modules(api, admin, "mod1", _blank())
    assert cleared.status == 200, cleared.raw
    assert not any(cleared.json["data"]["modules"].values())
    assert int(cleared.json["data"]["permission_revision"]) > baseline


def test_role_modules_overwrite(api_db: str) -> None:
    _run(api_db, _overwrite_modules)


# --------------------------------------------------------------------------- 5. 非法配置


async def _bad_module_payloads(api: support.Api) -> None:
    admin = await api.ready_token()
    assert (await _create_role(api, admin, "badmod")).status == 201

    partial = _blank()
    partial.pop("settings")  # 少一个模块：必须 400，不能静默补 false

    for modules in (
        {"no_such_module": True},           # 未知模块（且缺 17 项）
        {"datasource": "yes"},              # 非布尔
        {"datasource": 1},                  # bool 之外的整数
        [{"group_id": "identity", "action_id": "identity.read", "level": "read"}],  # 旧矩阵形状
        partial,                            # 缺模块（契约要求恰 17 项）
        None,                               # 完全没给
    ):
        resp = await _write_modules(api, admin, "badmod", modules)
        assert resp.status == 400, (modules, resp.raw)
        assert resp.json["err"] == "common.bad_param", modules

    # 旧三态矩阵键（entries / action / level）一律 400，不静默忽略（契约 §9.7 `:1442`）
    revision = await _rev(api, admin)
    for legacy_key in ("entries", "action", "level"):
        legacy = await api.put(
            "/permissions/badmod",
            token=admin,
            body={
                legacy_key: {"model": True},
                "modules": _blank(),
                "expected_permission_revision": revision,
            },
        )
        assert legacy.status == 400, (legacy_key, legacy.raw)
        assert legacy.json["err"] == "common.bad_param", (legacy_key, legacy.raw)
        assert legacy_key in legacy.json["message"], (legacy_key, legacy.raw)
        # 即使同时给了合法 modules，也因旧键存在而整单拒绝
        assert (await _rev(api, admin)) == revision, legacy_key

    # 被拒的请求不得改库
    assert not any((await _role_modules(api, admin, "badmod")).values())


def test_bad_module_payloads(api_db: str) -> None:
    _run(api_db, _bad_module_payloads)


# --------------------------------------------------------------------------- 6. 内置角色锁定


async def _builtin_locked(api: support.Api) -> None:
    admin = await api.ready_token()

    # §9.6：SUPER 与 AUDITOR 是「唯一 + 固定」，模块布尔不可改
    for role_key in ("super", "auditor"):
        resp = await _write_modules(api, admin, role_key, _blank())
        assert resp.status == 403, (role_key, resp.raw)
        assert resp.json["err"] == "perm.role_builtin_locked", (role_key, resp.raw)

    # NORMAL 只是内置标识（名称锁定、不可删除），17 布尔仍由超管配置
    current = await _role_modules(api, admin, "normal")
    resp = await _write_modules(api, admin, "normal", {**current, "identity": True})
    assert resp.status == 200, resp.raw
    table = resp.json["data"]["modules"]
    assert table["identity"] is False, "identity 只能由 SUPER 持有，即使显式传 true"
    assert resp.json["data"]["permission_revision"] == await _rev(api, admin)


def test_builtin_roles_locked(api_db: str) -> None:
    _run(api_db, _builtin_locked)


# --------------------------------------------------------------------------- 7. 不能复制 SUPER


async def _copy_from_super(api: support.Api) -> None:
    admin = await api.ready_token()
    resp = await _create_role(api, admin, "sudo1", copy_from="super")
    assert resp.status == 403, resp.raw
    assert resp.json["err"] == "perm.reserved_group"
    listed = (await api.get("/roles", token=admin)).json["data"]
    assert "sudo1" not in {item["key"] for item in listed}, "被拒的复制不得落库"


def test_copy_from_super_forbidden(api_db: str) -> None:
    _run(api_db, _copy_from_super)


# --------------------------------------------------------------------------- 8. 自定义角色上限


async def _custom_role_limit(api: support.Api) -> None:
    admin = await api.ready_token()
    for index in range(perm.MAX_CUSTOM_ROLES):
        created = await _create_role(api, admin, f"cap{index:02d}")
        assert created.status == 201, (index, created.raw)

    over = await _create_role(api, admin, "cap99")
    assert over.status == 409, over.raw
    assert over.json["err"] == "role.limit_exceeded"


def test_custom_role_limit(api_db: str) -> None:
    _run(api_db, _custom_role_limit)


# --------------------------------------------------------------------------- 9. 改角色递增版本


async def _role_change_bumps_revision(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await _create_role(api, admin, "rev1", copy_from="auditor")
    assert created.status == 201, created.raw
    baseline = await _rev(api, admin)

    user = await api.create_user(admin, "dave", role="normal", password="DfcDave#2026")
    assert user.status == 201, user.raw
    user_id = user.json["data"]["id"]

    changed = await api.put(
        f"/users/{user_id}",
        token=admin,
        body={"role": "rev1", "expected_permission_revision": await _rev(api, admin)},
    )
    assert changed.status == 200, changed.raw
    assert changed.json["data"]["user"]["role"] == "rev1"
    assert await _rev(api, admin) > baseline, "改角色必须同事务递增权限版本"


def test_role_change_bumps_permission_revision(api_db: str) -> None:
    _run(api_db, _role_change_bumps_revision)


# --------------------------------------------------------------------------- 10. CAS 语义


async def _cas_semantics(api: support.Api) -> None:
    admin = await api.ready_token()
    baseline = await _rev(api, admin)

    # 缺字段 → 400（不是静默通过，也不是 500）
    missing = await api.post("/roles", token=admin, body={"key": "cas1", "name": "CAS 一号"})
    assert missing.status == 400, missing.raw
    assert missing.json["err"] == "common.bad_param"

    # 非法（bool / 负数 / 字符串）→ 400
    for bad in (True, -1, "3"):
        rejected = await api.post(
            "/roles",
            token=admin,
            body={"key": "cas1", "name": "CAS 一号", "expected_permission_revision": bad},
        )
        assert rejected.status == 400, (bad, rejected.raw)
        assert rejected.json["err"] == "common.bad_param"

    # 过期版本 → 409，且不落库
    stale = await api.post(
        "/roles",
        token=admin,
        body={"key": "cas1", "name": "CAS 一号", "expected_permission_revision": baseline + 99},
    )
    assert stale.status == 409, stale.raw
    assert stale.json["err"] == "permission.version_conflict"
    assert "cas1" not in {item["key"] for item in (await api.get("/roles", token=admin)).json["data"]}

    # 正确版本 → 201 并推进全局版本
    ok = await api.post(
        "/roles",
        token=admin,
        body={"key": "cas1", "name": "CAS 一号", "expected_permission_revision": baseline},
    )
    assert ok.status == 201, ok.raw
    current = await _rev(api, admin)
    assert current > baseline

    # PUT /permissions 同样受 CAS 约束
    no_rev = await api.put("/permissions/cas1", token=admin, body={"modules": _blank(model=True)})
    assert no_rev.status == 400, no_rev.raw
    stale_perm = await api.put(
        "/permissions/cas1",
        token=admin,
        body={"modules": _blank(model=True), "expected_permission_revision": current + 5},
    )
    assert stale_perm.status == 409, stale_perm.raw
    assert stale_perm.json["err"] == "permission.version_conflict"
    after = await _role_modules(api, admin, "cas1")
    assert after["model"] is False, "409 之后不得写入"

    # DELETE /roles 也要版本（请求体带 JSON）
    del_stale = await api.delete(
        "/roles/cas1", token=admin, body={"expected_permission_revision": await _rev(api, admin) + 7}
    )
    assert del_stale.status == 409, del_stale.raw
    del_ok = await api.delete(
        "/roles/cas1", token=admin, body={"expected_permission_revision": await _rev(api, admin)}
    )
    assert del_ok.status == 200, del_ok.raw


def test_cas_semantics(api_db: str) -> None:
    _run(api_db, _cas_semantics)
