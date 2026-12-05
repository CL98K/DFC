"""A3：鉴权纵切端到端（真实 PG + 真实 HTTP）。

覆盖契约 §9.7/§9.8：信封与失败体形状、401 语义、登录两种失败、强制改密闸门、
改密（原口令错/强度/撤销其它会话/保当前 token）、16 模块布尔与 403、
角色与用户 CRUD 的冲突码、权限矩阵写入与权限版本递增、审计分页与内容、登录限速。
"""

from __future__ import annotations

import asyncio
import re
import uuid
from datetime import timedelta

import support
from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.services.auth import session as sessions
from dfc.store.pg import Database

#: 契约 §9.9.1：角色只持有 16 个模块布尔，`identity` 由 SUPER 独占（矩阵置 true
#: 也会被强制回 false），所以「放行后立即可读」的用例只能落在别的平台模块上；
#: `audit` 是 AUDITOR 的专属只读模块，最适合验证平台固定政策 + 缓存失效。
IDENTITY_MODULE = "identity"
AUDIT_MODULE = "audit"
MODULE_COUNT = len(perm.MODULE_IDS)


def _modules(**on: bool) -> dict[str, bool]:
    """16 个模块的全 false 表 + 指定模块置 true（`PUT` 要求完整替换）。"""
    table = {module_id: False for module_id in perm.MODULE_IDS}
    table.update(on)
    return table
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
USER_FIELDS = {"id", "account", "name", "role", "role_title", "dept", "must_change_password"}


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _rev(api: support.Api, token: str) -> int:
    """契约 §9.9.1：权限/成员写操作的 CAS 基线取自 `GET /permissions` 顶层版本。"""
    return await api.permission_revision(token)


async def _write(api: support.Api, method: str, path: str, token: str, body: dict | None = None):
    """带 `expected_permission_revision` 的权限写操作（角色/用户/矩阵）。"""
    payload = dict(body or {})
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.request(method, path, token=token, body=payload)


async def _create_user(api: support.Api, token: str, body: dict):
    """`POST /users`：必需 Idempotency-Key + 权限 CAS 基线（契约 :1301）。"""
    payload = dict(body)
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.post(
        "/users", token=token, body=payload, headers={"Idempotency-Key": str(uuid.uuid4())}
    )


# --------------------------------------------------------------------------- 信封与探针


async def _envelope_and_probes(api: support.Api) -> None:
    health = await api.get("/healthz", path_prefix="")
    assert health.status == 200
    assert health.json["ok"] is True
    assert health.json["role"] == "api"

    ready = await api.get("/readyz", path_prefix="")
    assert ready.status == 200
    assert ready.json["dependencies"]["database"]["state"] == "ok"

    missing = await api.get("/does-not-exist")
    assert missing.status == 404
    assert missing.json["code"] == 404
    assert missing.json["data"] is None
    # 契约 §3.2/§10：路由级失败也是标准信封，err 必须是登记过的码
    # （`common.route_not_found`；此前兜底 404 不带 err，属实现差距）
    assert missing.json["err"] == "common.route_not_found"
    assert missing.json["message"]
    assert missing.json["trace_id"]
    assert missing.header_trace_id == missing.json["trace_id"]


def test_envelope_and_probes(api_db: str) -> None:
    _run(api_db, _envelope_and_probes)


# --------------------------------------------------------------------------- 401 语义


async def _unauthenticated(api: support.Api) -> None:
    for token in (None, "tk_not_a_real_token"):
        me = await api.get("/auth/me", token=token)
        assert me.status == 401
        assert me.json["err"] == "auth.required"
        assert me.json["data"] is None
        assert me.json["code"] == 401
        assert me.header_trace_id

    # 未登录访问管理面同样是 401（认证先于鉴权）
    roles = await api.get("/roles")
    assert roles.status == 401
    assert roles.json["err"] == "auth.required"

    # 小写 bearer 也要接受
    login = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)
    raw = login.json["data"]["token"]
    me = await api.request("GET", "/auth/me", headers={"Authorization": f"bearer {raw}"})
    assert me.status == 200


def test_unauthenticated(api_db: str) -> None:
    _run(api_db, _unauthenticated)


# --------------------------------------------------------------------------- 登录


async def _login(api: support.Api) -> None:
    ok = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)
    assert ok.status == 200
    assert ok.json["code"] == 0
    assert ok.json["message"] == "ok"
    data = ok.json["data"]
    assert set(data) == {"token", "expires_at", "user"}
    assert data["token"].startswith("tk_") and len(data["token"]) > 20
    assert TIME_RE.match(data["expires_at"])
    assert set(data["user"]) == USER_FIELDS
    assert data["user"]["must_change_password"] is True  # 引导账号首次登录必须改密
    assert data["user"]["role"] == "super"

    wrong = await api.login(support.ADMIN_ACCOUNT, "definitely-wrong")
    assert wrong.status == 401 and wrong.json["err"] == "auth.bad_credentials"

    unknown = await api.login("nobody_here", "whatever")
    assert unknown.status == 401 and unknown.json["err"] == "auth.bad_credentials"
    # 防枚举：不存在账号与口令错误必须给出同一条 message
    assert unknown.json["message"] == wrong.json["message"]

    # 契约 `数织云DFC架构设计.md:2636`：账号或口令错误、账号禁用必须「分别记录失败」。
    admin = await api.ready_token()
    audited = await api.get("/audits?action=登录&size=200", token=admin)
    assert audited.status == 200, audited.raw
    denied = [item for item in audited.json["data"]["items"] if item["result"] == "denied"]
    accounts = {item["account"] for item in denied}
    assert support.ADMIN_ACCOUNT in accounts, "口令错误必须写审计"
    assert "nobody_here" in accounts, "账号不存在必须写审计"


def test_login(api_db: str) -> None:
    _run(api_db, _login)


# --------------------------------------------------------------------------- 强制改密闸门


async def _must_change_password_gate(api: support.Api) -> None:
    token = (await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)).json["data"]["token"]

    # 只放行 me / logout / password
    me = await api.get("/auth/me", token=token)
    assert me.status == 200 and me.json["data"]["must_change_password"] is True
    blocked = await api.get("/roles", token=token)
    assert blocked.status == 403 and blocked.json["err"] == "auth.must_change_password"

    wrong_old = await api.put(
        "/auth/password", token=token, body={"old_password": "nope", "new_password": "DfcNew#2026"}
    )
    assert wrong_old.status == 400 and wrong_old.json["err"] == "auth.old_password_mismatch"

    weak = await api.put(
        "/auth/password", token=token, body={"old_password": support.ADMIN_PASSWORD, "new_password": "12345678"}
    )
    assert weak.status == 400 and weak.json["err"] == "auth.password_policy"

    done = await api.put(
        "/auth/password",
        token=token,
        body={"old_password": support.ADMIN_PASSWORD, "new_password": support.ADMIN_READY_PASSWORD},
    )
    assert done.status == 200
    assert done.json["data"]["must_change_password"] is False
    assert isinstance(done.json["data"]["other_sessions_revoked"], bool)

    # 改密后当前 token 仍有效，且闸门解除
    after = await api.get("/auth/me", token=token)
    assert after.status == 200 and after.json["data"]["must_change_password"] is False
    assert (await api.get("/roles", token=token)).status == 200


def test_must_change_password_gate(api_db: str) -> None:
    _run(api_db, _must_change_password_gate)


# --------------------------------------------------------------------------- 改密撤销其它会话


async def _password_revokes_other_sessions(api: support.Api) -> None:
    first = (await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)).json["data"]["token"]
    second = (await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)).json["data"]["token"]
    assert first != second

    changed = await api.put(
        "/auth/password",
        token=first,
        body={"old_password": support.ADMIN_PASSWORD, "new_password": support.ADMIN_READY_PASSWORD},
    )
    assert changed.status == 200
    assert changed.json["data"]["other_sessions_revoked"] is True

    assert (await api.get("/auth/me", token=first)).status == 200, "当前会话必须保留"
    evicted = await api.get("/auth/me", token=second)
    assert evicted.status == 401 and evicted.json["err"] == "auth.required"

    # 新口令可登录，旧口令不可
    assert (await api.login(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)).status == 200
    assert (await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)).status == 401


def test_password_revokes_other_sessions(api_db: str) -> None:
    _run(api_db, _password_revokes_other_sessions)


# --------------------------------------------------------------------------- 权限矩阵与 403


async def _matrix_enforcement(api: support.Api) -> None:
    admin = await api.ready_token()

    roles = await api.get("/roles", token=admin)
    assert roles.status == 200 and isinstance(roles.json["data"], list)
    assert {role["key"] for role in roles.json["data"]} >= {"super", "auditor", "normal"}
    for role in roles.json["data"]:
        assert set(role) >= {"key", "name", "desc", "color", "builtin", "user_count"}

    body = await _create_user(api, admin, {"account": "norm", "name": "普通用户", "role": "normal"})
    assert body.status == 201
    created = body.json["data"]
    normal_id = created["user"]["id"]
    normal_pwd = created["initial_password"]
    assert normal_pwd and len(normal_pwd) >= 8
    assert created["user"]["must_change_password"] is True

    normal = (await api.login("norm", normal_pwd)).json["data"]["token"]
    ready = await api.put(
        "/auth/password", token=normal, body={"old_password": normal_pwd, "new_password": "NormPass#2026"}
    )
    assert ready.status == 200

    # NORMAL 的出厂位是「除 identity 外全开」：身份管理（用户/角色/矩阵）一律 403
    forbidden = await api.get("/roles", token=normal)
    assert forbidden.status == 403 and forbidden.json["err"] == "auth.forbidden"
    assert (await api.get("/users", token=normal)).status == 403
    # 带合法版本号，确保 403 只可能来自权限不足（不是缺 CAS 字段）
    denied = await api.post(
        "/roles",
        token=normal,
        body={"key": "temp_role", "name": "临时", "expected_permission_revision": await _rev(api, admin)},
    )
    assert denied.status == 403 and denied.json["err"] == "auth.forbidden"

    # 自定义角色 16 位全 false：新建的账号连 audit 都读不到
    made = await _write(api, "POST", "/roles", admin, {"key": "viewer", "name": "只读"})
    assert made.status == 201, made.raw
    assert not any(made.json["data"]["modules"].values()), made.json["data"]["modules"]

    viewer_user = await _create_user(
        api, admin, {"account": "view1", "name": "只读账号", "role": "viewer"}
    )
    assert viewer_user.status == 201, viewer_user.raw
    viewer_id = viewer_user.json["data"]["user"]["id"]
    viewer_pwd = viewer_user.json["data"]["initial_password"]
    viewer = (await api.login("view1", viewer_pwd)).json["data"]["token"]
    assert (
        await api.put(
            "/auth/password",
            token=viewer,
            body={"old_password": viewer_pwd, "new_password": "ViewPass#2026"},
        )
    ).status == 200
    blocked = await api.get("/audits", token=viewer)
    assert blocked.status == 403 and blocked.json["err"] == "auth.forbidden"

    # 勾上 audit → 同事务递增权限版本 → 下一个请求立刻可读（进程内缓存按版本失效）
    before = await _rev(api, admin)
    granted = await _write(api, "PUT", "/permissions/viewer", admin, {"modules": _modules(**{AUDIT_MODULE: True})})
    assert granted.status == 200, granted.raw
    payload = granted.json["data"]
    # 契约 §9.7：PUT /permissions/{role} 成功体是 `{role, modules, permission_revision}`，
    # 全量快照属 GET /permissions。
    assert set(payload) == {"role", "modules", "permission_revision"}, payload
    assert payload["role"]["key"] == "viewer"
    assert len(payload["modules"]) == MODULE_COUNT
    assert payload["modules"][AUDIT_MODULE] is True
    assert payload["modules"][IDENTITY_MODULE] is False, "identity 只能由 SUPER 持有"
    assert payload["permission_revision"] > before
    assert (await api.get("/audits", token=viewer)).status == 200
    # 给了 audit 也不会顺带拿到身份管理
    assert (await api.get("/roles", token=viewer)).status == 403

    # GET 侧的三键载荷形状单独覆盖（契约 §9.7）
    listing = await api.get("/permissions", token=admin)
    assert listing.status == 200
    snapshot = listing.json["data"]
    assert set(snapshot) == {"permission_revision", "module_ids", "roles"}
    assert snapshot["module_ids"] == list(perm.MODULE_IDS)
    for role in snapshot["roles"]:
        assert set(role["modules"]) == set(perm.MODULE_IDS), role

    # SUPER / AUDITOR 是固定角色，矩阵不可改；未登记模块 → 400
    locked = await _write(api, "PUT", "/permissions/super", admin, {"modules": _modules()})
    assert locked.status == 403 and locked.json["err"] == "perm.role_builtin_locked"

    bogus = await _write(api, "PUT", "/permissions/viewer", admin, {"modules": _modules(no_such_module=True)})
    assert bogus.status == 400 and bogus.json["err"] == "common.bad_param"

    # 撤销 → 立即又 403（版本再次递增，缓存失效）
    revoked = await _write(api, "PUT", "/permissions/viewer", admin, {"modules": _modules()})
    assert revoked.status == 200, revoked.raw
    assert (await api.get("/audits", token=viewer)).status == 403
    assert normal_id and viewer_id


def test_matrix_enforcement(api_db: str) -> None:
    _run(api_db, _matrix_enforcement)


# --------------------------------------------------------------------------- 角色 CRUD


async def _roles_crud(api: support.Api) -> None:
    admin = await api.ready_token()

    bad_key = await _write(api, "POST", "/roles", admin, {"key": "Bad Key", "name": "坏键"})
    assert bad_key.status == 400 and bad_key.json["err"] == "common.bad_param"

    created = await _write(
        api, "POST", "/roles", admin, {"key": "ops", "name": "运维", "copy_from": "auditor"}
    )
    assert created.status == 201
    assert created.json["data"]["key"] == "ops"
    assert created.json["data"]["name"] == "运维"
    # 契约 :1274：角色十二键（含 created_at/updated_at/created_by/updated_by/copy_from 只读溯源）；
    # 201 顶层是角色对象（含 matrix），不套 role 也不带全量 roles。
    assert set(created.json["data"]) == {
        "key", "name", "desc", "remark", "color", "builtin", "user_count",
        "created_at", "created_by", "updated_at", "updated_by", "copy_from",
        "modules",
    }
    # copy_from=auditor 只复制 AUDITOR 的固定位（仅 audit），不复制任何「级别」
    assert {mid for mid, allowed in created.json["data"]["modules"].items() if allowed} == {AUDIT_MODULE}

    dup = await _write(api, "POST", "/roles", admin, {"key": "ops", "name": "重复"})
    assert dup.status == 409 and dup.json["err"] == "role.exists"

    reserved = await _write(
        api, "POST", "/roles", admin, {"key": "sudo", "name": "越权", "copy_from": "super"}
    )
    assert reserved.status == 403 and reserved.json["err"] == "perm.reserved_group"

    renamed = await _write(api, "PUT", "/roles/ops", admin, {"name": "运维二组"})
    assert renamed.status == 200 and renamed.json["data"]["name"] == "运维二组"

    # 契约 §9.7：PUT /roles/{key} 不接受 `key`（D-154）。旧实现静默忽略并回成功，
    # 用户以为改了标识、实际没改；现在必须显式拒绝且不落库。
    with_key = await _write(
        api, "PUT", "/roles/ops", admin, {"key": "ops2", "name": "运维三组"}
    )
    assert with_key.status == 400, with_key.raw
    assert with_key.json["err"] == "common.bad_param"
    assert "角色的标识创建后不能改" in with_key.json["message"], with_key.json
    # 文案只讲「为什么 + 怎么办」：不出现字段名与 HTTP 码
    reason = with_key.json["message"]
    assert "key" not in reason and "400" not in reason, reason
    unchanged = next(
        item for item in (await api.get("/roles", token=admin)).json["data"] if item["key"] == "ops"
    )
    assert unchanged["name"] == "运维二组", unchanged

    # 不带 key 时改名/改描述/改备注都正常成功
    described = await _write(
        api, "PUT", "/roles/ops", admin, {"desc": "运维组说明", "remark": "值班备注"}
    )
    assert described.status == 200, described.raw
    assert described.json["data"]["desc"] == "运维组说明"
    assert described.json["data"]["remark"] == "值班备注"

    removed = await _write(api, "DELETE", "/roles/ops", admin)
    assert removed.status == 200 and removed.json["data"] is None

    builtin = await _write(api, "DELETE", "/roles/auditor", admin)
    assert builtin.status == 403 and builtin.json["err"] == "role.builtin_locked"

    missing = await _write(api, "PUT", "/roles/ghost", admin, {"name": "幽灵"})
    assert missing.status == 404 and missing.json["err"] == "role.not_found"


def test_roles_crud(api_db: str) -> None:
    _run(api_db, _roles_crud)


# --------------------------------------------------------------------------- 角色溯源（D-109）


async def _role_provenance(api: support.Api) -> None:
    """契约 §9.7 / D-109：创建与最近修改信息、复制来源只读回显。

    `copy_from` 只是创建时的来源角色 key 快照（不是继承）；内置角色没有创建人。
    """
    admin = await api.ready_token()
    operator = support.ADMIN_ACCOUNT

    created = await _write(
        api, "POST", "/roles", admin, {"key": "prov", "name": "溯源", "copy_from": "auditor"}
    )
    assert created.status == 201
    made = created.json["data"]
    assert made["created_by"] == operator and made["created_at"]
    assert made["copy_from"] == "auditor"
    assert made["updated_at"] is None and made["updated_by"] is None

    listed = (await api.get("/roles", token=admin)).json["data"]
    # ① 建角色带 copy_from 后 GET /roles 能看到该快照值
    prov = next(item for item in listed if item["key"] == "prov")
    assert prov["copy_from"] == "auditor"
    assert prov["created_by"] == operator
    builtin = next(item for item in listed if item["key"] == "normal")
    assert builtin["builtin"] is True and builtin["created_by"] is None
    assert builtin["copy_from"] is None and builtin["updated_by"] is None

    first = await _write(api, "PUT", "/roles/prov", admin, {"name": "溯源一"})
    assert first.status == 200
    old_updated_at = first.json["data"]["updated_at"]
    # ② 改角色后 updated_by 变成操作者、updated_at 非空
    assert first.json["data"]["updated_by"] == operator and old_updated_at
    # ③ updated_at 就是「刚才」（几秒内），不是偏 8 小时：写入端存瞬时（aware
    # datetime），会话时区固定 UTC（D-092），读数端再折回契约时间串。若写入端把
    # 本地墙钟串当瞬时（迁移 0049 换成 TIMESTAMPTZ 后就是这样退化的），这里会差
    # 整整 8 小时（28800s）；1 分钟的容差专抓这种量级，不是随便放宽。
    skew = abs(timeutil.parse(old_updated_at) - timeutil.now())
    assert skew < timedelta(minutes=1), (old_updated_at, skew)

    await asyncio.sleep(1.05)  # 控制面时间戳精度为秒，隔一秒才能验证「与旧值不同」
    second = await _write(api, "PUT", "/roles/prov", admin, {"name": "溯源二"})
    assert second.status == 200
    assert second.json["data"]["updated_by"] == operator
    assert second.json["data"]["updated_at"] != old_updated_at
    # 创建信息只写一次，后续修改不覆盖
    assert second.json["data"]["created_by"] == operator
    assert second.json["data"]["created_at"] == made["created_at"]

    removed = await _write(api, "DELETE", "/roles/prov", admin)
    assert removed.status == 200 and removed.json["data"] is None


def test_role_provenance(api_db: str) -> None:
    _run(api_db, _role_provenance)


# --------------------------------------------------------------------------- 用户 CRUD 冲突码


async def _users_conflicts(api: support.Api) -> None:
    admin = await api.ready_token()
    admin_id = (await api.get("/auth/me", token=admin)).json["data"]["id"]

    created = await _create_user(api, admin, {"account": "bob", "name": "鲍勃"})
    assert created.status == 201
    bob = created.json["data"]["user"]
    assert bob["role"] == "normal" and bob["status"] == "启用"
    assert created.json["data"]["initial_password"]

    dup = await _create_user(api, admin, {"account": "bob", "name": "重复"})
    assert dup.status == 409 and dup.json["err"] == "user.exists"

    fields = await _create_user(api, admin, {"name": "缺账号"})
    assert fields.status == 400 and fields.json["err"] == "user.fields_required"

    conflict = await _write(api, "PUT", f"/users/{bob['id']}", admin, {"role": "super"})
    assert conflict.status == 409 and conflict.json["err"] == "user.role_conflict"

    locked = await _write(api, "PUT", f"/users/{admin_id}", admin, {"status": "禁用"})
    assert locked.status == 409 and locked.json["err"] == "user.role_locked"

    self_delete = await _write(api, "DELETE", f"/users/{admin_id}", admin)
    assert self_delete.status == 409 and self_delete.json["err"] == "auth.self_delete"

    # 重置只用口令/会话，不加权限 CAS（契约 :1310）
    reset = await api.post(f"/users/{bob['id']}/reset", token=admin)
    assert reset.status == 200
    assert set(reset.json["data"]) >= {"account", "password", "note"}
    assert reset.json["data"]["account"] == "bob"

    # 重置后旧口令不可登录，新口令可登录
    assert (await api.login("bob", "wrong-after-reset")).status == 401
    assert (await api.login("bob", reset.json["data"]["password"])).status == 200

    disabled = await _write(api, "PUT", f"/users/{bob['id']}", admin, {"status": "disabled"})
    assert disabled.status == 200 and disabled.json["data"]["user"]["status"] == "禁用"
    denied = await api.login("bob", reset.json["data"]["password"])
    assert denied.status == 401 and denied.json["err"] == "auth.account_disabled"

    removed = await _write(api, "DELETE", f"/users/{bob['id']}", admin)
    assert removed.status == 200 and removed.json["data"] is None


def test_users_conflicts(api_db: str) -> None:
    _run(api_db, _users_conflicts)


# --------------------------------------------------------------------------- 审计与分页非法


async def _audits(api: support.Api) -> None:
    admin = await api.ready_token()

    bad = await api.get("/audits?page=abc", token=admin)
    assert bad.status == 400 and bad.json["err"] == "common.bad_param"

    page = await api.get("/audits?size=1000", token=admin)
    assert page.status == 200
    data = page.json["data"]
    assert set(data) == {"items", "total", "page", "size"}
    assert data["size"] == 200  # 夹取

    items = data["items"]
    assert items, "登录/改密必须产生审计"
    record = items[0]
    assert {"ts", "user", "account", "action", "target", "result", "result_label", "ip"} <= set(record)
    assert record["result"] in {"ok", "denied", "error"}
    assert record["ts"].count(":") == 2
    actions = {item["action"] for item in items}
    assert "登录" in actions and "修改口令" in actions
    # 审计里不得出现口令明文
    assert all("DfcAdmin" not in str(item) for item in items)


def test_audits(api_db: str) -> None:
    _run(api_db, _audits)


# --------------------------------------------------------------------------- 登录限速


async def _rate_limit(api: support.Api) -> None:
    for _ in range(5):
        attempt = await api.login("ghost_account", "wrong-password")
        assert attempt.status == 401 and attempt.json["err"] == "auth.bad_credentials"
    limited = await api.login("ghost_account", "wrong-password")
    assert limited.status == 401, "限速按契约走 401，不用 429"
    assert limited.json["err"] == "auth.rate_limited"


def test_rate_limit(api_db: str) -> None:
    _run(api_db, _rate_limit)


def _run_with_db(api_db: str, scenario) -> None:
    """同一个事件循环里同时开真实 HTTP 与数据库，供「接口出口 + 会话行」联测。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api, Database(api_db) as db:
            await scenario(api, db)

    support.run(_main)


async def _session_row(db, token: str) -> dict:
    state = await sessions.session_state(db, sessions.digest_token(token))
    assert state is not None, "会话行必须存在（撤销不删行，便于排障）"
    return state


def test_session_two_phase_expiry_and_revoke_reason(api_db: str) -> None:
    """契约 §9.6 / D-093：会话绝对期与空闲期分开计时，撤销写原因、不删行。

    * 连续 touch 只推进空闲期，绝对期签发即定、永不延长；
    * 空闲超时与绝对超时都回 401 `auth.required`，但库里原因不同；
    * 主动退出写 `logout`，行保留，原因可读（`revoke_reason_label`）。
    """

    async def _scenario(api, db) -> None:
        await api.ready_token()  # 先过强制改密闸门，后面才能拿可直接用的 token
        token = await api.login_token(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)

        state = await _session_row(db, token)
        assert state["revoked_at"] is None and state["revoke_reason"] is None
        absolute = state["absolute_expires_at"]
        idle = state["idle_expires_at"]
        assert absolute is not None and idle is not None, state
        # 两个期限各自从签发时刻起算：绝对 12h、空闲 30min（同一时刻，容忍少量偏差）
        span = absolute - idle
        expected = timeutil.SESSION_ABSOLUTE_TTL - timeutil.SESSION_IDLE_TTL
        assert abs(span - expected) < timedelta(seconds=5), state

        # --- 连续 touch：绝对期不动，空闲期被推到「最近活跃 + 30min」 ---
        for round_no in range(2):
            stamp = timeutil.utcnow() - timedelta(minutes=4)
            await db.execute(
                "UPDATE dfc_session SET last_seen_at = %s, idle_expires_at = %s"
                " WHERE token_hash = %s",
                (
                    stamp,
                    stamp + timeutil.SESSION_IDLE_TTL,
                    sessions.digest_token(token),
                ),
            )
            me = await api.get("/auth/me", token=token)
            assert me.status == 200, me.raw
            touched = await _session_row(db, token)
            assert touched["absolute_expires_at"] == absolute, (
                f"第 {round_no + 1} 次 touch 改动了绝对期限"
            )
            # touch 把空闲期从「上次活跃 + 30min」推到「此刻 + 30min」，仍不碰绝对期
            assert touched["idle_expires_at"] > stamp + timeutil.SESSION_IDLE_TTL, touched
            assert touched["revoked_at"] is None

        # --- 空闲超时：401 auth.required，原因 idle_timeout ---
        stale = timeutil.utcnow() - timeutil.SESSION_IDLE_TTL - timedelta(minutes=1)
        await db.execute(
            "UPDATE dfc_session SET last_seen_at = %s, idle_expires_at = %s"
            " WHERE token_hash = %s",
            (stale, stale, sessions.digest_token(token)),
        )
        expired = await api.get("/auth/me", token=token)
        assert expired.status == 401, expired.raw
        assert expired.json["err"] == "auth.required", expired.json
        idled = await _session_row(db, token)
        assert idled["revoked_at"] is not None
        assert idled["revoke_reason"] == sessions.REVOKE_IDLE_TIMEOUT
        assert sessions.revoke_reason_label(idled["revoke_reason"]) == "空闲超时"
        assert idled["absolute_expires_at"] == absolute, "空闲超时不能改写绝对期限"
        assert idled["account"] == support.ADMIN_ACCOUNT

        # --- 绝对超时：空闲期还新鲜，仍然 401，原因 absolute_timeout ---
        long_lived = await api.login_token(
            support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD
        )
        assert (await api.get("/auth/me", token=long_lived)).status == 200
        await db.execute(
            "UPDATE dfc_session SET absolute_expires_at = %s WHERE token_hash = %s",
            (timeutil.utcnow() - timedelta(seconds=1), sessions.digest_token(long_lived)),
        )
        broken = await api.get("/auth/me", token=long_lived)
        assert broken.status == 401, broken.raw
        assert broken.json["err"] == "auth.required", broken.json
        aged = await _session_row(db, long_lived)
        assert aged["revoke_reason"] == sessions.REVOKE_ABSOLUTE_TIMEOUT
        assert sessions.revoke_reason_label(aged["revoke_reason"]) == "绝对有效期到期"

        # --- 主动退出：写 logout，行保留且原因可读，token 立即失效 ---
        leaving = await api.login_token(
            support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD
        )
        out = await api.post("/auth/logout", token=leaving)
        assert out.status == 200, out.raw
        left = await _session_row(db, leaving)
        assert left["revoke_reason"] == sessions.REVOKE_LOGOUT
        assert sessions.revoke_reason_label(left["revoke_reason"]) == "主动退出登录"
        assert left["revoked_at"] is not None
        assert (await api.get("/auth/me", token=leaving)).status == 401

        # 撤销原因白名单：未知值不落库
        try:
            await sessions.revoke(db, sessions.digest_token(leaving), "not_a_reason")
        except ValueError:
            pass
        else:  # pragma: no cover - 防御
            raise AssertionError("未知撤销原因必须被拒")

    _run_with_db(api_db, _scenario)
