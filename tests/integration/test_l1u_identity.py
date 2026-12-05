"""L1-U：账号安全资料 / 角色备注 / 权限 metadata / 成员生命周期 / 审计脱敏字段。

覆盖迁移 `0033_l1_profile_role_member_audit.sql` 引入的行为（契约 §9.7/§9.8/§9.9.2）：

1. 可选项「显式 null / 空串 = 清除」与「字段省略 = 保持不变」（`PUT /users/{id}`）；
2. 资料值超长写入即 400（employee_no 64 / email 254 / phone 32 / title 128 / remark 1000）；
3. 非 super/auditor 读他人资料一律 403（`GET /users` 仍按「权限 / 用户与角色管理」鉴权）；
4. 审计 `masked_summary` 只写白名单脱敏摘要，**不含口令/hash/DSN 字样**；
5. 移除空间成员写 `removed_by`（成员生命周期字段），重新加入时清空。

说明：`dfc/web/routes.py` 不在本域写域内，成员用例把工作域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等，与 `test_workspace_api.py` 同法）。
"""

from __future__ import annotations

import re
import uuid

import psycopg
import pytest
import support

from dfc.services.auth import perm

#: 契约 §9.7 起权限只由 16 个模块布尔表达，identity（权限管理）保留 SUPER 独占。
IDENTITY_MODULE = "identity"
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

#: 契约 §9.7：`GET /users` 里 super/auditor 可见的安全摘要与系统维护字段
SECURITY_FIELDS = (
    "employee_no",
    "email",
    "phone",
    "title",
    "remark",
    "password_changed_at",
    "last_login_ip",
    "disabled_at",
    "disabled_by",
    "updated_by",
    "updated_at",
)


# --------------------------------------------------------------------------- #
# 运行器
# --------------------------------------------------------------------------- #
def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _run_workspace(api_db: str, monkeypatch, scenario) -> None:
    """成员用例需要工作域路由（`dfc.web.handlers.ext.workspaces`）。"""
    import dfc.app as app_module

    from dfc.web.handlers.ext import workspaces as workspace_handlers

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [
        (pattern, handler) for pattern, handler in workspace_handlers.ROUTES if pattern not in patterns
    ]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 助手
# --------------------------------------------------------------------------- #
async def _rev(api: support.Api, token: str) -> int:
    """契约 §9.9.1：账号写操作的 CAS 基线取自 `GET /permissions` 顶层版本。"""
    return await api.permission_revision(token)


async def _put_user(api: support.Api, token: str, user_id: str, body: dict):
    payload = dict(body)
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.put(f"/users/{user_id}", token=token, body=payload)


async def _create_user(api: support.Api, token: str, body: dict):
    """`POST /users`：必需 Idempotency-Key + 权限 CAS 基线（契约 :1301）。"""
    payload = dict(body)
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.post(
        "/users", token=token, body=payload, headers={"Idempotency-Key": str(uuid.uuid4())}
    )


async def _find_user(api: support.Api, token: str, account: str) -> dict:
    listed = await api.get("/users", token=token)
    assert listed.status == 200, listed.raw
    for item in listed.data:
        if item["account"] == account:
            return item
    raise AssertionError(f"GET /users 里没有 {account}")


# --------------------------------------------------------------------------- #
# 1. null 清除 vs 省略不变
# --------------------------------------------------------------------------- #
async def _profile_null_vs_omit(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await _create_user(
        api,
        admin,
        {
            "account": "prof_omit",
            "name": "资料用户",
            "role": "normal",
            "password": "Profile#2026aa",
            "employee_no": "E-0001",
            "email": "prof_omit@example.com",
            "phone": "13800000000",
            "title": "初级工程师",
            "remark": "初始备注",
        },
    )
    assert created.status == 201, created.raw
    user = created.data
    user_id = user["id"]
    assert user["employee_no"] == "E-0001", user
    assert user["email"] == "prof_omit@example.com", user
    assert user["title"] == "初级工程师", user
    # 系统维护字段：创建即写 updated_at/updated_by，password_changed_at 也有值
    assert TIME_RE.match(user["updated_at"]), user
    assert user["updated_by"] == support.ADMIN_ACCOUNT, user
    assert TIME_RE.match(user["password_changed_at"]), user

    # 只提交 title → 其余可选项必须原样保留（字段省略 = 不变）
    kept = await _put_user(api, admin, user_id, {"title": "高级工程师"})
    assert kept.status == 200, kept.raw
    changed = kept.data["user"]
    assert changed["title"] == "高级工程师", changed
    assert changed["employee_no"] == "E-0001", changed
    assert changed["email"] == "prof_omit@example.com", changed
    assert changed["phone"] == "13800000000", changed
    assert changed["remark"] == "初始备注", changed

    # 显式 null = 清除；空串也按清除处理（避免出现 "" 与 null 两套语义）
    cleared = await _put_user(api, admin, user_id, {"email": None, "remark": ""})
    assert cleared.status == 200, cleared.raw
    emptied = cleared.data["user"]
    assert emptied["email"] is None, emptied
    assert emptied["remark"] is None, emptied
    assert emptied["phone"] == "13800000000", emptied  # 未提交的字段不动
    assert emptied["title"] == "高级工程师", emptied

    # 本人 /auth/me 只读资料可见，且绝不带口令字段
    own = await api.login_token("prof_omit", "Profile#2026aa")
    me = await api.get("/auth/me", token=own)
    assert me.status == 200, me.raw
    assert me.data["employee_no"] == "E-0001", me.data
    assert me.data["email"] is None, me.data
    assert "password_hash" not in me.data, me.data
    assert "password" not in me.data, me.data


def test_profile_null_clears_vs_omitted_keeps(api_db: str) -> None:
    _run(api_db, _profile_null_vs_omit)


# --------------------------------------------------------------------------- #
# 2. 超长 400
# --------------------------------------------------------------------------- #
async def _profile_too_long(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await _create_user(
        api,
        admin,
        {"account": "prof_long", "name": "超长用户", "role": "normal", "password": "Profile#2026bb"},
    )
    assert created.status == 201, created.raw
    user_id = created.data["id"]

    cases = (
        ("employee_no", "工号", 64),
        ("email", "邮箱", 254),
        ("phone", "电话", 32),
        ("title", "职务", 128),
        ("remark", "备注", 1000),
    )
    for field, label, limit in cases:
        too_long = await _put_user(api, admin, user_id, {field: "x" * (limit + 1)})
        assert too_long.status == 400, (field, too_long.raw)
        assert too_long.err == "common.bad_param", (field, too_long.raw)
        # 客户文案用中文标签点出是哪个字段，不能把内部字段名（employee_no 之类）直接抛给用户
        assert label in too_long.json["message"], (field, too_long.json["message"])
        assert field not in too_long.json["message"], (field, too_long.json["message"])
        assert f"最多 {limit} 个字符" in too_long.json["message"], too_long.json["message"]

    # 边界值必须放行（上限本身合法）
    edge = await _put_user(api, admin, user_id, {"title": "x" * 128, "phone": "y" * 32})
    assert edge.status == 200, edge.raw
    assert len(edge.data["user"]["title"]) == 128
    assert len(edge.data["user"]["phone"]) == 32

    # 非字符串（对象）同样 400，不静默转成字符串
    wrong_type = await _put_user(api, admin, user_id, {"email": {"a": 1}})
    assert wrong_type.status == 400, wrong_type.raw
    assert wrong_type.err == "common.bad_param", wrong_type.raw

    # 创建时也做同样校验（不能只在更新路径校验）
    created_long = await _create_user(
        api,
        admin,
        {
            "account": "prof_long_new",
            "name": "创建超长",
            "role": "normal",
            "employee_no": "x" * 65,
        },
    )
    assert created_long.status == 400, created_long.raw
    assert created_long.err == "common.bad_param", created_long.raw


def test_profile_overlong_rejected(api_db: str) -> None:
    _run(api_db, _profile_too_long)


# --------------------------------------------------------------------------- #
# 3. 非 super/auditor 读他人资料 403
# --------------------------------------------------------------------------- #
async def _profile_read_forbidden(api: support.Api) -> None:
    admin = await api.ready_token()
    admin_id = (await api.get("/auth/me", token=admin)).data["id"]

    for account in ("prof_norm", "prof_audit"):
        created = await _create_user(
            api,
            admin,
            {
                "account": account,
                "name": account,
                "role": "normal" if account == "prof_norm" else "auditor",
                "password": "Profile#2026cc",
                "email": f"{account}@example.com",
            },
        )
        assert created.status == 201, created.raw

    normal = await api.login_token("prof_norm", "Profile#2026cc")
    # 普通用户：账号列表（他人资料）、角色列表、改/删他人都 403
    denied_users = await api.get("/users", token=normal)
    assert denied_users.status == 403, denied_users.raw
    assert denied_users.err == "auth.forbidden", denied_users.raw
    denied_roles = await api.get("/roles", token=normal)
    assert denied_roles.status == 403 and denied_roles.err == "auth.forbidden", denied_roles.raw
    # 普通用户读不到 /permissions（403），故 CAS 版本随便给 0：403 在 CAS 之前判定。
    denied_put = await api.put(
        f"/users/{admin_id}",
        token=normal,
        body={"expected_permission_revision": 0},
    )
    assert denied_put.status == 403 and denied_put.err == "auth.forbidden", denied_put.raw

    # 本人 /auth/me 只能看到自己的资料
    me = await api.get("/auth/me", token=normal)
    assert me.status == 200, me.raw
    assert me.data["account"] == "prof_norm", me.data
    assert me.data["email"] == "prof_norm@example.com", me.data

    # auditor：identity 仅 SUPER（契约 §9.9.1「identity 所有读写…仅 SUPER」，
    # 「AUDITOR 不得藉此读取」），所以账号列表和写操作都必须 403。
    auditor = await api.login_token("prof_audit", "Profile#2026cc")
    listed = await api.get("/users", token=auditor)
    assert listed.status == 403 and listed.err == "auth.forbidden", listed.raw
    # SUPER 仍能读到他人安全摘要字段（脱敏由字段空白控制，不靠 403）。
    someone = await _find_user(api, admin, "prof_norm")
    for field in SECURITY_FIELDS:
        assert field in someone, (field, someone)
    assert someone["email"] == "prof_norm@example.com", someone
    # 审计用户写账号同样 403（且在 CAS 之前判定）。
    denied_audit_put = await api.put(
        f"/users/{admin_id}",
        token=auditor,
        body={"expected_permission_revision": 0},
    )
    assert denied_audit_put.status == 403, denied_audit_put.raw
    assert denied_audit_put.err == "auth.forbidden", denied_audit_put.raw


def test_profile_read_others_forbidden(api_db: str) -> None:
    _run(api_db, _profile_read_forbidden)


# --------------------------------------------------------------------------- #
# 4. 审计 masked_summary 脱敏
# --------------------------------------------------------------------------- #
def test_masked_summary_drops_secrets() -> None:
    """纯函数级：口令/hash/DSN 类字段一律不进摘要，白名单外字段直接丢弃。"""
    from dfc.services.auth import audit as audit_service

    assert audit_service.masked_summary(None) is None
    assert audit_service.masked_summary({}) is None
    # 只含敏感字段 → 没有可写摘要
    assert audit_service.masked_summary({"password": "DfcPass#2026"}) is None
    assert audit_service.masked_summary({"db_dsn": "postgresql://u:p@h/db"}) is None
    assert audit_service.masked_summary({"password_hash": "pbkdf2_sha256$x$y"}) is None

    passed = audit_service.masked_summary(
        {
            "title": True,
            "status": "disabled",
            "password": "DfcPass#2026",
            "db_dsn": "postgresql://u:p@h/db",
            "token": "tk_abcdefghijklmnop",
        }
    )
    assert passed is not None
    assert "title" in passed and "status=disabled" in passed, passed
    for forbidden in ("DfcPass#2026", "postgresql://", "tk_", "password", "hash"):
        assert forbidden not in passed, (forbidden, passed)


async def _audit_masked_summary(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await _create_user(
        api,
        admin,
        {
            "account": "prof_audit_target",
            "name": "被改用户",
            "role": "normal",
            "password": "Profile#2026dd",
        },
    )
    assert created.status == 201, created.raw
    user_id = created.data["id"]

    updated = await _put_user(api, admin, user_id, {"title": "审计用职称", "remark": "备注A"})
    assert updated.status == 200, updated.raw

    reset = await api.post(
        f"/users/{user_id}/reset",
        token=admin,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert reset.status == 200, reset.raw
    issued_password = reset.data["password"]
    assert issued_password

    audits = await api.get("/audits?size=200", token=admin)
    assert audits.status == 200, audits.raw
    items = audits.data["items"]
    assert items, audits.data

    for item in items:
        summary = item.get("change_summary") or ""
        lowered = summary.lower()
        for forbidden in ("password", "passwd", "pwd", "hash", "token", "dsn", "secret"):
            assert forbidden not in lowered, (forbidden, summary)
        assert issued_password not in summary, summary

    edit_rows = [item for item in items if item["action"] == "修改账号"]
    assert edit_rows, "修改账号必须留审计"
    my_edit = [row for row in edit_rows if row["account"] == support.ADMIN_ACCOUNT][0]
    assert my_edit["target_kind"] == "user", my_edit
    assert my_edit["target_id"] == user_id, my_edit
    assert "title" in (my_edit["change_summary"] or ""), my_edit
    assert my_edit["trace_id"], my_edit

    # 库里落盘的那一列同样不能出现口令明文（不只靠响应层过滤）
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT action, masked_summary FROM dfc_audit"
            " WHERE masked_summary IS NOT NULL AND masked_summary <> ''"
        ).fetchall()
    assert rows, "至少应有带摘要的审计行"
    for action, summary in rows:
        assert issued_password not in (summary or ""), (action, summary)
        assert "password" not in (summary or "").lower(), (action, summary)


def test_audit_masked_summary_excludes_secrets(api_db: str) -> None:
    _run(api_db, lambda api: _audit_masked_summary(api, api_db))


# --------------------------------------------------------------------------- #
# 5. 成员移除写 removed_by
# --------------------------------------------------------------------------- #
async def _member_removed_by(api: support.Api) -> None:
    admin = await api.ready_token()
    admin_id = (await api.get("/auth/me", token=admin)).data["id"]

    created = await api.post(
        "/workspaces",
        token=admin,
        headers={"Idempotency-Key": str(uuid.uuid4())},
        body={"name": "成员生命周期空间", "direction": "datasource"},
    )
    assert created.status == 201, created.raw
    workspace_id = created.data["id"]

    member = await _create_user(
        api,
        admin,
        {"account": "prof_member", "name": "成员", "role": "normal", "password": "Profile#2026ee"},
    )
    assert member.status == 201, member.raw
    member_id = member.data["id"]

    async def _rev_of_members() -> int:
        detail = await api.get(f"/workspaces/{workspace_id}", token=admin)
        assert detail.status == 200, detail.raw
        return int(detail.data["permission_revision"])

    added = await api.put(
        f"/workspaces/{workspace_id}/members/{member_id}",
        token=admin,
        headers={
            "Idempotency-Key": str(uuid.uuid4()),
            "If-Match": '"workspace-members-1"',
        },
        body={
            "status": "active",
            "module_actions": {},
            "note": "首批成员",
            "expected_permission_revision": await _rev_of_members(),
        },
    )
    assert added.status == 200, added.raw

    listed = await api.get(f"/workspaces/{workspace_id}/members", token=admin)
    assert listed.status == 200, listed.raw
    row = [item for item in listed.data["items"] if item["user_id"] == member_id][0]
    assert row["status"] == "active", row
    assert row["note"] == "首批成员", row
    assert row["removed_by"] == "", row
    assert row["updated_by"] == admin_id, row
    assert TIME_RE.match(row["updated_at"]), row

    removed = await api.put(
        f"/workspaces/{workspace_id}/members/{member_id}",
        token=admin,
        headers={
            "Idempotency-Key": str(uuid.uuid4()),
            "If-Match": '"workspace-members-2"',
        },
        body={
            "status": "removed",
            "module_actions": {},
            "note": "调岗离开",
            "expected_permission_revision": await _rev_of_members(),
        },
    )
    assert removed.status == 200, removed.raw
    assert removed.data["status"] == "removed", removed.data
    # 移除成员必须记下操作者（removed_by），并留 updated_by/updated_at/note。
    # 名单默认只列在册成员，所以这些证据要从写操作的响应里取（契约 §9.9.2 成员项字段）。
    assert removed.data["removed_by"] == admin_id, removed.data
    assert removed.data["updated_by"] == admin_id, removed.data
    assert removed.data["note"] == "调岗离开", removed.data
    assert TIME_RE.match(removed.data["updated_at"]), removed.data

    after = await api.get(f"/workspaces/{workspace_id}/members", token=admin)
    assert after.status == 200, after.raw
    # 移除后名单里就不再出现这个人；否则界面会一直显示他，看着像没移除成功。
    assert [item for item in after.data["items"] if item["user_id"] == member_id] == [], after.data
    assert all(item["status"] == "active" for item in after.data["items"]), after.data
    # total 同步只算在册成员（不是「曾经加入过」的总数）
    assert after.data["total"] == len(after.data["items"]), after.data

    # 重新加入：removed_by / note 语义由请求决定（note 省略 → 保留原备注）
    readded = await api.put(
        f"/workspaces/{workspace_id}/members/{member_id}",
        token=admin,
        headers={
            "Idempotency-Key": str(uuid.uuid4()),
            "If-Match": '"workspace-members-3"',
        },
        body={"status": "active", "module_actions": {}, "expected_permission_revision": await _rev_of_members()},
    )
    assert readded.status == 200, readded.raw
    again = await api.get(f"/workspaces/{workspace_id}/members", token=admin)
    row = [item for item in again.data["items"] if item["user_id"] == member_id][0]
    assert row["status"] == "active", row
    assert row["removed_by"] == "", row


def test_member_remove_writes_removed_by(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run_workspace(api_db, monkeypatch, lambda api, _dsn: _member_removed_by(api))


# --------------------------------------------------------------------------- #
# 6. 权限载荷（契约 §9.7：16 个模块布尔，只解释不授权）与角色 remark
# --------------------------------------------------------------------------- #
async def _permission_payload(api: support.Api) -> None:
    admin = await api.ready_token()
    resp = await api.get("/permissions", token=admin)
    assert resp.status == 200, resp.raw
    payload = resp.data
    # 契约 :1397-1406：顶层三键，role 只带 key/name/modules
    assert set(payload) == {"permission_revision", "module_ids", "roles"}, sorted(payload)
    assert payload["module_ids"] == list(perm.MODULE_IDS)
    for role in payload["roles"]:
        assert {"key", "name", "modules"} <= set(role), role
        assert set(role["modules"]) == set(perm.MODULE_IDS), role["key"]
        assert all(isinstance(value, bool) for value in role["modules"].values()), role["key"]

    # 只授模块访问：普通账号拿到同一份载荷也依旧无权读账号列表
    normal_created = await _create_user(
        api,
        admin,
        {"account": "meta_norm", "name": "解释用户", "role": "normal", "password": "Profile#2026bb"},
    )
    assert normal_created.status == 201, normal_created.raw
    normal = await api.login_token("meta_norm", "Profile#2026bb")
    forced = await api.put(
        "/auth/password",
        token=normal,
        body={"old_password": "Profile#2026bb", "new_password": "Profile#2026cc"},
    )
    assert forced.status == 200, forced.raw
    denied = await api.get("/users", token=normal)
    assert denied.status == 403 and denied.json["err"] == "auth.forbidden"


def test_permission_payload_is_module_booleans(api_db: str) -> None:
    _run(api_db, _permission_payload)


async def _role_remark(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": "remarkrole",
            "name": "备注角色",
            "desc": "描述A",
            "remark": "备注A",
            "copy_from": "normal",
            "expected_permission_revision": await _rev(api, admin),
        },
    )
    assert created.status == 201, created.raw
    assert created.data["remark"] == "备注A", created.data

    listed = await api.get("/roles", token=admin)
    assert listed.status == 200, listed.raw
    row = [item for item in listed.data if item["key"] == "remarkrole"][0]
    assert row["remark"] == "备注A", row

    # 省略 remark = 保持不变（只改名）
    renamed = await api.put(
        "/roles/remarkrole",
        token=admin,
        body={"name": "备注角色二", "expected_permission_revision": await _rev(api, admin)},
    )
    assert renamed.status == 200, renamed.raw
    assert renamed.data["remark"] == "备注A", renamed.data

    # 显式 null = 清空
    cleared = await api.put(
        "/roles/remarkrole",
        token=admin,
        body={"remark": None, "expected_permission_revision": await _rev(api, admin)},
    )
    assert cleared.status == 200, cleared.raw
    assert cleared.data["remark"] == "", cleared.data

    # 超长 remark（1001）→ 400，不落库
    too_long = await api.put(
        "/roles/remarkrole",
        token=admin,
        body={"remark": "备" * 1001, "expected_permission_revision": await _rev(api, admin)},
    )
    assert too_long.status == 400, too_long.raw
    assert too_long.err == "common.bad_param", too_long.raw

    # 清理：删掉本用例建的角色，避免影响同库其它用例的角色上限
    deleted = await api.delete(
        "/roles/remarkrole",
        token=admin,
        body={"expected_permission_revision": await _rev(api, admin)},
    )
    assert deleted.status == 200, deleted.raw


def test_role_remark_null_clears_vs_omitted_keeps(api_db: str) -> None:
    _run(api_db, _role_remark)
