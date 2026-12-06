"""L1 身份/业务空间权限域的差距回归（真实 PG + 真实 HTTP）。

对应 `docs/design/接口契约.md` §9.7 / §9.9：

1. 登录限速必须按 5 分钟滑窗 + 两个维度统计（:1271）：同账号 5 次、同 IP 20 次，
   且锁定**持续 15 分钟**——连击滑出那 5 分钟计数窗后仍要拦（审计 S02）；
   超出 15 分钟锁定窗口的旧失败则不能再把人挡在外面。
2. 角色颜色走受控枚举（:1287）：非预设值 400，且文案里不许出现错误码/字段名。
3. 内置角色只锁 `key`/`name`（:1283/:1287）：描述、备注、颜色可改。
4. `GET /permissions` 的 `roles` 按 `key` 字典升序（:1335）。
5. 账号删除的 CAS 失败不得产生副作用（会话必须还在）。
6. 建号成功要在同一事务推进全局权限版本（:1463）。
7. `dept` 传非字符串必须 400，而不是 200 后静默丢值。
8. 同一版本号的并发写只能成功一次；409 要带安全当前状态（§2.2 :41/:74-79）。
9. 跨空间转移在闭包加锁之后必须重验修订号（§9.9.1 一致锁序）。
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta

import support
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.workspace import scope as ws_scope
from dfc.services.workspace import transfer as ws_transfer
from dfc.store.pg import Database

#: 契约 §5（`docs/impl/handler-conventions.md`）：并发统一这一句，否则客户不知道怎么办
CONFLICT_TEXT = "期间有人改过，请复核后重试"
#: 新建账号的弱口令一律用强口令，避免被口令策略挡在 400（与本文件无关的噪声）
PASSWORD = "Gap#2026abc"


# --------------------------------------------------------------------------- #
# 运行器
# --------------------------------------------------------------------------- #
def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _run_with_db(api_db: str, scenario) -> None:
    """限速用例要往 `dfc_login_attempt` 里造窗口外/窗口内的历史记录。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api, Database(api_db) as db:
            await scenario(api, db)

    support.run(_main)


def _run_workspace(api_db: str, monkeypatch, scenario) -> None:
    """工作域路由默认没挂在 `/api/v1` 下（与 `test_l1u_identity.py` 同法，幂等）。"""
    import dfc.app as app_module

    from dfc.web.handlers.ext import workspaces as workspace_handlers

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [
        (pattern, handler)
        for pattern, handler in workspace_handlers.ROUTES
        if pattern not in patterns
    ]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 助手
# --------------------------------------------------------------------------- #
async def _rev(api: support.Api, token: str) -> int:
    return await api.permission_revision(token)


async def _write(api: support.Api, method: str, path: str, token: str, body: dict | None = None):
    """权限写操作：CAS 基线现读现用（契约 §9.9.1）。"""
    payload = dict(body or {})
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.request(method, path, token=token, body=payload)


async def _create_user(api: support.Api, token: str, body: dict):
    payload = dict(body)
    payload["expected_permission_revision"] = await _rev(api, token)
    return await api.post(
        "/users", token=token, body=payload, headers={"Idempotency-Key": str(uuid.uuid4())}
    )


async def _attempt(db: Database, *, account: str, ip: str, ts: datetime, ok: bool = False) -> None:
    await db.execute(
        "INSERT INTO dfc_login_attempt(account, ip, ts, ok, reason) VALUES (%s, %s, %s, %s, %s)",
        (account, ip, ts, 1 if ok else 0, "bad_credentials"),
    )


def _ago(minutes: int) -> datetime:
    # `dfc_login_attempt.ts` 自迁移 0081 起是 TIMESTAMPTZ：必须造 aware 瞬时。
    # 这里若退回 `timeutil.fmt(...)` 的 +08 墙钟串，会话时区 UTC 会把它当 UTC，
    # 「6 分钟前」实际落到未来约 8 小时，滑窗判定就全错了。
    return timeutil.utcnow() - timedelta(minutes=minutes)


# --------------------------------------------------------------------------- #
# 1. 登录限速：5 分钟滑窗 + 账号维度
# --------------------------------------------------------------------------- #
async def _rate_limit_account(api: support.Api, db: Database) -> None:
    await api.ready_token()  # 先把超管跑一遍，确认用例本身能登录

    # 锁定窗口（15 分钟）之外的旧失败不参与计数：只取「最近的失败」而不限下界，
    # 会拿很久以前的失败 +15 分钟当锁定期 → 误锁。
    for _ in range(5):
        await _attempt(db, account="gap_stale_acct", ip="10.7.7.7", ts=_ago(20))
    stale = await api.login("gap_stale_acct", "wrong-password")
    assert stale.status == 401, stale.raw
    assert stale.err == "auth.bad_credentials", stale.raw

    # 契约 :1401 是「5 分钟内连续 5 次失败 → 锁定 15 分钟」：6 分钟前的这批连击仍在
    # 锁定期内，不能因为那 5 分钟计数窗滑过就提前解锁（审计 S02）。
    for _ in range(5):
        await _attempt(db, account="gap_locked_acct", ip="10.7.7.8", ts=_ago(6))
    held = await api.login("gap_locked_acct", "wrong-password")
    assert held.status == 401, held.raw
    assert held.err == "auth.rate_limited", held.raw
    assert "15 分钟" in (held.message or ""), held.raw

    # 同账号 5 分钟内 5 次失败：前 5 次仍是「账号或口令错误」（不泄露账号是否存在），
    # 第 6 次才被限速拦住。
    for index in range(5):
        failed = await api.login("gap_hot_acct", "wrong-password")
        assert failed.status == 401, (index, failed.raw)
        assert failed.err == "auth.bad_credentials", (index, failed.raw)
        assert failed.message == "账号或口令错误", failed.raw

    limited = await api.login("gap_hot_acct", "wrong-password")
    assert limited.status == 401, limited.raw
    assert limited.err == "auth.rate_limited", limited.raw
    assert "15 分钟" in (limited.message or ""), limited.raw


def test_login_rate_limit_account_window(api_db: str) -> None:
    _run_with_db(api_db, _rate_limit_account)


# --------------------------------------------------------------------------- #
# 2. 登录限速：IP 维度 + 窗口
# --------------------------------------------------------------------------- #
async def _rate_limit_ip(api: support.Api, db: Database) -> None:
    await api.ready_token()

    # 同一 IP 20 分钟前的 20 条失败已经超出锁定窗口：不能因此把任何人挡在门外。
    for index in range(20):
        await _attempt(db, account=f"gap_old_ip_{index}", ip="127.0.0.1", ts=_ago(20))
    fresh = await api.login("gap_after_window", "wrong-password")
    assert fresh.status == 401, fresh.raw
    assert fresh.err == "auth.bad_credentials", fresh.raw

    # 但 6 分钟前的 20 条连击仍在 15 分钟锁定期内（审计 S02：不能滑出 5 分钟窗就解锁）。
    await db.execute("DELETE FROM dfc_login_attempt WHERE account LIKE %s", ("gap_%",))
    for index in range(20):
        await _attempt(db, account=f"gap_held_ip_{index}", ip="127.0.0.1", ts=_ago(6))
    held = await api.login("gap_after_burst", "wrong-password")
    assert held.status == 401, held.raw
    assert held.err == "auth.rate_limited", held.raw

    # 上面为验证窗口造了历史记录，先从零数：同一 IP 5 分钟内 20 个不同账号各失败一次
    # → 第 21 个请求（IP 维度超限）被限速，前 20 次仍是「账号或口令错误」。
    await db.execute("DELETE FROM dfc_login_attempt WHERE account LIKE %s", ("gap_%",))
    for index in range(20):
        failed = await api.login(f"gap_ip_acct_{index}", "wrong-password")
        assert failed.status == 401, (index, failed.raw)
        assert failed.err == "auth.bad_credentials", (index, failed.raw)

    limited = await api.login("gap_ip_last", "wrong-password")
    assert limited.status == 401, limited.raw
    assert limited.err == "auth.rate_limited", limited.raw


def test_login_rate_limit_ip_window(api_db: str) -> None:
    _run_with_db(api_db, _rate_limit_ip)


# --------------------------------------------------------------------------- #
# 3. 角色颜色受控校验（:1287）
# --------------------------------------------------------------------------- #
async def _role_color(api: support.Api) -> None:
    admin = await api.ready_token()

    created = await _write(
        api, "POST", "/roles", admin,
        {"key": "gap_color_ok", "name": "颜色合法", "color": "success"},
    )
    assert created.status == 201, created.raw
    assert created.data["color"] == "success", created.raw

    bad_values = ["red", "Primary", "javascript:alert(1)", "<script>x</script>", "#12", "rgb(1,2,3)"]
    for bad in bad_values:
        rejected = await _write(
            api, "POST", "/roles", admin,
            {"key": "gap_color_bad", "name": "颜色非法", "color": bad},
        )
        assert rejected.status == 400, (bad, rejected.raw)
        assert rejected.err == "common.bad_param", (bad, rejected.raw)
        message = rejected.message or ""
        assert "颜色" in message, (bad, message)
        # §5：客户可见文案不许出现错误码/字段名
        assert "common.bad_param" not in message and "color" not in message, (bad, message)

    # 更新路径走同一套校验（不能只挡创建）
    patched = await _write(
        api, "PUT", "/roles/gap_color_ok", admin, {"color": "linear-gradient(red,blue)"}
    )
    assert patched.status == 400, patched.raw

    # 既有的安全色值不受影响：内置角色默认色仍可读
    roles = await api.get("/roles", token=admin)
    assert roles.status == 200, roles.raw
    colors = {item["key"]: item["color"] for item in roles.data}
    assert colors["super"] == "danger", colors
    assert colors["auditor"] == "warning", colors
    assert colors["normal"] == "primary", colors


def test_role_color_validated(api_db: str) -> None:
    _run(api_db, _role_color)


# --------------------------------------------------------------------------- #
# 4. 内置角色只锁 key/name（:1283/:1287）
# --------------------------------------------------------------------------- #
async def _builtin_role_editable(api: support.Api) -> None:
    admin = await api.ready_token()

    updated = await _write(
        api, "PUT", "/roles/auditor", admin,
        {"desc": "只读巡检与留痕", "remark": "值班轮换", "color": "info"},
    )
    assert updated.status == 200, updated.raw
    assert updated.data["desc"] == "只读巡检与留痕", updated.raw
    assert updated.data["remark"] == "值班轮换", updated.raw
    assert updated.data["color"] == "info", updated.raw
    assert updated.data["builtin"] is True, updated.raw
    # 名称与 key 都没被动过
    assert updated.data["key"] == "auditor" and updated.data["name"] == "审计用户", updated.raw

    locked = await _write(api, "PUT", "/roles/auditor", admin, {"name": "审计一组"})
    assert locked.status == 403, locked.raw
    assert locked.err == "role.builtin_locked", locked.raw
    message = locked.message or ""
    assert "名称" in message, message
    assert "描述" in message and "颜色" in message, message
    assert "role.builtin_locked" not in message, message

    # 名称没被写进去
    roles = await api.get("/roles", token=admin)
    assert roles.status == 200, roles.raw
    names = {item["key"]: item["name"] for item in roles.data}
    assert names["auditor"] == "审计用户", names


def test_builtin_role_editable_except_name(api_db: str) -> None:
    _run(api_db, _builtin_role_editable)


# --------------------------------------------------------------------------- #
# 5. roles 按 key 字典升序（:1335）
# --------------------------------------------------------------------------- #
async def _roles_sorted(api: support.Api) -> None:
    admin = await api.ready_token()
    for key in ("gap_zzz", "gap_aaa"):
        created = await _write(api, "POST", "/roles", admin, {"key": key, "name": key})
        assert created.status == 201, created.raw

    listed = await api.get("/roles", token=admin)
    assert listed.status == 200, listed.raw
    keys = [item["key"] for item in listed.data]
    assert keys == sorted(keys), keys
    # 自定义角色按 key 字典序插在中间，所以只比较内置三者彼此的相对顺序。
    builtin = [key for key in keys if key in {"super", "auditor", "normal"}]
    assert builtin == ["auditor", "normal", "super"], keys

    matrix = await api.get("/permissions", token=admin)
    assert matrix.status == 200, matrix.raw
    matrix_keys = [role["key"] for role in matrix.data["roles"]]
    assert matrix_keys == sorted(matrix_keys), matrix_keys
    matrix_builtin = [key for key in matrix_keys if key in {"super", "auditor", "normal"}]
    assert matrix_builtin == ["auditor", "normal", "super"], matrix_keys


def test_roles_sorted_by_key(api_db: str) -> None:
    _run(api_db, _roles_sorted)


# --------------------------------------------------------------------------- #
# 6. 删号的 CAS 失败不得先撤会话
# --------------------------------------------------------------------------- #
async def _delete_user_conflict_keeps_session(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await api.create_user(admin, "gap_del_user", password=PASSWORD)
    assert created.status == 201, created.raw
    user_id = created.data["id"]
    user_token = await api.login_token("gap_del_user", PASSWORD)

    current = await _rev(api, admin)
    assert current >= 1, current
    stale = await api.delete(
        f"/users/{user_id}", token=admin, body={"expected_permission_revision": current - 1}
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "permission.version_conflict", stale.raw
    # §5 统一并发文案；§2.2 :74-79 冲突回包带当前状态，客户才知道现在是什么版本号
    assert stale.message == CONFLICT_TEXT, stale.raw
    assert stale.data == {"current_revision": current}, stale.raw

    # 权限没生效 → 账号还在、会话也必须还在（旧实现在开事务之前就把会话踢了）
    still_me = await api.get("/auth/me", token=user_token)
    assert still_me.status == 200, still_me.raw
    assert still_me.data["account"] == "gap_del_user", still_me.raw

    removed = await api.delete(
        f"/users/{user_id}", token=admin, body={"expected_permission_revision": current}
    )
    assert removed.status == 200, removed.raw
    assert (await api.get("/auth/me", token=user_token)).status == 401


def test_delete_user_conflict_keeps_session(api_db: str) -> None:
    _run(api_db, _delete_user_conflict_keeps_session)


# --------------------------------------------------------------------------- #
# 7. 建号推进全局权限版本（:1463）
# --------------------------------------------------------------------------- #
async def _create_user_bumps(api: support.Api) -> None:
    admin = await api.ready_token()
    before = await _rev(api, admin)
    created = await api.create_user(admin, "gap_bump_user", password=PASSWORD)
    assert created.status == 201, created.raw
    after = await _rev(api, admin)
    assert after == before + 1, (before, after)


def test_create_user_bumps_permission_revision(api_db: str) -> None:
    _run(api_db, _create_user_bumps)


# --------------------------------------------------------------------------- #
# 8. dept 非字符串必须 400（旧实现 200 却丢值）
# --------------------------------------------------------------------------- #
async def _dept_must_be_text(api: support.Api) -> None:
    admin = await api.ready_token()

    for bad in (123, ["研发"], {"name": "研发"}):
        rejected = await _create_user(
            api, admin, {"account": "gap_dept_bad", "name": "部门类型", "dept": bad}
        )
        assert rejected.status == 400, (bad, rejected.raw)
        assert rejected.err == "common.bad_param", (bad, rejected.raw)
        assert "部门" in (rejected.message or ""), (bad, rejected.message)

    accepted = await _create_user(
        api, admin, {"account": "gap_dept_ok", "name": "部门正常", "dept": "质量部"}
    )
    assert accepted.status == 201, accepted.raw
    # 没显式给口令时响应是 {"user": …, "initial_password": …}，账号对象在 user 下。
    accepted_user = accepted.data.get("user") if isinstance(accepted.data, dict) else None
    accepted_user = accepted_user or accepted.data
    assert accepted_user["dept"] == "质量部", accepted.raw


def test_create_user_dept_must_be_string(api_db: str) -> None:
    _run(api_db, _dept_must_be_text)


# --------------------------------------------------------------------------- #
# 9. 同版本号并发写只成功一次；409 带当前状态
# --------------------------------------------------------------------------- #
async def _workspace_conflict_payload(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await api.post(
        "/workspaces",
        token=admin,
        body={"name": f"gap-ws-{uuid.uuid4().hex[:6]}", "direction": "datasource"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert created.status == 201, created.raw
    workspace_id = created.data["id"]

    detail = await api.get(f"/workspaces/{workspace_id}", token=admin)
    assert detail.status == 200, detail.raw
    revision = int(detail.data["revision"])
    etag = detail.data["etag"]

    first = await api.put(
        f"/workspaces/{workspace_id}",
        token=admin,
        headers={"If-Match": etag, "Idempotency-Key": str(uuid.uuid4())},
        body={"name": "改过的空间名", "expected_permission_revision": await _rev(api, admin)},
    )
    assert first.status == 200, first.raw
    assert int(first.data["revision"]) == revision + 1, first.raw

    # 拿旧版本号再提交一次：必须 409，且把当前版本告诉客户（§2.2 :41/:74-79）
    stale = await api.put(
        f"/workspaces/{workspace_id}",
        token=admin,
        headers={"If-Match": f'"workspace-{revision}"', "Idempotency-Key": str(uuid.uuid4())},
        body={"name": "再次改名", "expected_permission_revision": await _rev(api, admin)},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "workspace.version_conflict", stale.raw
    assert stale.message == CONFLICT_TEXT, stale.raw
    assert stale.data == {"current_revision": revision + 1}, stale.raw


def test_workspace_conflict_reports_current_revision(api_db: str, monkeypatch) -> None:
    _run_workspace(api_db, monkeypatch, _workspace_conflict_payload)


async def _concurrent_workspace_update(api: support.Api) -> None:
    admin = await api.ready_token()
    created = await api.post(
        "/workspaces",
        token=admin,
        body={"name": f"gap-race-{uuid.uuid4().hex[:6]}", "direction": "datasource"},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert created.status == 201, created.raw
    workspace_id = created.data["id"]
    detail = await api.get(f"/workspaces/{workspace_id}", token=admin)
    assert detail.status == 200, detail.raw
    etag = detail.data["etag"]
    perm_revision = await _rev(api, admin)

    async def attempt(name: str):
        # 每个请求一个幂等键：同键会被幂等层合并成一次，测不到并发
        return await api.put(
            f"/workspaces/{workspace_id}",
            token=admin,
            headers={"If-Match": etag, "Idempotency-Key": str(uuid.uuid4())},
            body={"name": name, "expected_permission_revision": perm_revision},
        )

    results = await asyncio.gather(attempt("并发甲"), attempt("并发乙"), return_exceptions=True)
    for item in results:
        assert isinstance(item, support.Response), item
    statuses = sorted(item.status for item in results)
    assert statuses == [200, 409], [(item.status, item.raw) for item in results]

    loser = next(item for item in results if item.status == 409)
    assert loser.err in {"workspace.version_conflict", "permission.version_conflict"}, loser.raw
    # 失败必须带安全当前状态，客户才能复核后重试（§2.2 :74-79）
    assert isinstance(loser.data, dict) and loser.data, loser.raw
    if loser.err == "permission.version_conflict":
        # 权限 CAS 也是同一句并发文案、同一个字段名
        assert loser.message == CONFLICT_TEXT, loser.raw
        assert set(loser.data) == {"current_revision"}, loser.raw
    else:
        assert set(loser.data) == {"current_revision"}, loser.raw


def test_concurrent_workspace_update_only_one_wins(api_db: str, monkeypatch) -> None:
    _run_workspace(api_db, monkeypatch, _concurrent_workspace_update)


# --------------------------------------------------------------------------- #
# 10. 跨空间转移：闭包加锁之后重验修订号（§9.9.1）
# --------------------------------------------------------------------------- #
async def _closure_relock() -> None:
    assets = [
        {"kind": "datasource", "id": "gap-ds-1", "revision": 2},
        {"kind": "datasource", "id": "gap-ds-2", "revision": 5},
    ]
    original = ws_scope.rows
    try:
        async def _rows_advanced(_db, _sql, _params):
            # 模拟「先到的并发请求已经把它改了并提交」：锁后读到的修订号更高
            return [
                {"asset_id": "gap-ds-1", "revision": 3},
                {"asset_id": "gap-ds-2", "revision": 5},
            ]

        ws_scope.rows = _rows_advanced
        try:
            await ws_transfer._lock_closure(object(), assets)
        except ApiError as exc:
            assert exc.err == "asset.version_conflict", exc.err
            assert exc.message == CONFLICT_TEXT, exc.message
            assert exc.data == {"current_revision": 3}, exc.data
        else:  # pragma: no cover - 回归时才会走到
            raise AssertionError("闭包修订号在加锁后已变化，必须 409")

        async def _rows_same(_db, _sql, _params):
            return [
                {"asset_id": "gap-ds-1", "revision": 2},
                {"asset_id": "gap-ds-2", "revision": 5},
            ]

        ws_scope.rows = _rows_same
        await ws_transfer._lock_closure(object(), assets)  # 版本一致就不许报错
    finally:
        ws_scope.rows = original


def test_transfer_closure_relocks_and_rechecks() -> None:
    support.run(_closure_relock)
