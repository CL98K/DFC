"""空间列表只读字段 `category_count`（契约未定义，见 `docs/impl/文档与实现差异.md`）。

背景：`web/src/views/prod/Workspaces.vue:117` 已按 `category_count` 渲染「分类数」，

但列表 DTO 只有 `member_count`，设计文档也未定义该字段（2026-12-03 用户要求补齐）。

落点：`dfc/services/workspace/space.py` 的 `list_workspaces` 用一条分组查询统计本页

空间内 `dfc_asset_classification` 行数（该表删除是物理删除，无需过滤 deleted_at），

`_workspace_payload` 在 `category_count` 非 None 时输出整数。

覆盖：0 分类 / 多分类 / 归档空间 / 分类物理删除后不计数 / 普通成员「我的空间」

路径同样带该字段；字段是加法（既有键与排序不动）。

"""

from __future__ import annotations

import uuid

from typing import Any

import support

from dfc.store.pg import Database

# 路由已由 `dfc/web/routes.py` 收集；这里只确保本域路由在 `/api/v1/.*` 兜底之前（幂等）。

DOMAIN_MODULE = "dfc.web.handlers.ext.workspaces"

def _mount_routes(monkeypatch) -> None:

    import dfc.app as app_module

    import importlib

    handlers = importlib.import_module(DOMAIN_MODULE)

    patterns = {pattern for pattern, _ in app_module.ROUTES}

    merged = [(pattern, handler) for pattern, handler in handlers.ROUTES if pattern not in patterns]

    monkeypatch.setattr(app_module, "ROUTES", merged + list(app_module.ROUTES), raising=False)

def _run(api_db: str, monkeypatch, scenario) -> None:

    _mount_routes(monkeypatch)

    async def _main() -> None:

        async with support.running_api(api_db) as api:

            await scenario(api, api_db)

    support.run(_main)

# --------------------------------------------------------------------------- #

# 种数据 / 读回

# --------------------------------------------------------------------------- #

async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:

    db = Database(dsn, name="dfc-test-cc-seed", min_size=1, max_size=2)

    await db.open()

    try:

        await db.execute(sql, params)

    finally:

        await db.close()

async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:

    db = Database(dsn, name="dfc-test-cc-read", min_size=1, max_size=2)

    await db.open()

    try:

        return await db.fetch_all(sql, params)

    finally:

        await db.close()

async def _user_id(dsn: str, account: str) -> str:

    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))

    assert rows, f"账号不存在：{account}"

    return str(rows[0]["id"])

def _key() -> str:

    return str(uuid.uuid4())

def _headers(if_match: str | None = None) -> dict[str, str]:

    headers = {"Idempotency-Key": _key()}

    if if_match is not None:

        headers["If-Match"] = if_match if if_match.startswith('"') else f'"{if_match}"'

    return headers

def _expect(resp: support.Response, status: int, code: str | None = None) -> Any:

    assert resp.status == status, f"期望 {status}，实际 {resp.status}：{resp.raw}"

    if code is not None:

        assert resp.err == code, f"期望错误码 {code}，实际 {resp.err}：{resp.raw}"

    return resp.data

async def _perm_rev(api: support.Api, token: str, wid: str) -> int:

    detail = _expect(await api.get(f"/workspaces/{wid}", token=token), 200)

    return int(detail["permission_revision"])

async def _with_perm(api: support.Api, token: str, wid: str, body: dict[str, Any]) -> dict[str, Any]:

    merged = dict(body)

    merged.setdefault("expected_permission_revision", await _perm_rev(api, token, wid))

    return merged

async def _create_workspace(api: support.Api, token: str, name: str) -> dict[str, Any]:

    resp = await api.post(

        "/workspaces",

        token=token,

        headers=_headers(),

        body={"name": name, "direction": "model", "remark": ""},

    )

    return _expect(resp, 201)

async def _create_category(api: support.Api, token: str, wid: str, name: str) -> dict[str, Any]:

    resp = await api.post(

        f"/workspaces/{wid}/categories",

        token=token,

        headers=_headers(),

        body={"name": name},

    )

    return _expect(resp, 201)

async def _put(api: support.Api, token: str, wid: str, path: str, body: dict[str, Any], if_match: str | None = None) -> support.Response:

    return await api.put(

        path,

        token=token,

        headers=_headers(if_match),

        body=await _with_perm(api, token, wid, body),

    )

async def _delete(api: support.Api, token: str, wid: str, path: str, if_match: str) -> support.Response:

    return await api.delete(path, token=token, headers=_headers(if_match))

def _item(listing: dict[str, Any], workspace_id: str) -> dict[str, Any]:

    for one in listing["items"]:

        if one["id"] == workspace_id:

            return one

    raise AssertionError(f"列表里没有 {workspace_id}：{listing}")

# --------------------------------------------------------------------------- #

# 场景

# --------------------------------------------------------------------------- #

async def _scenario_zero_one_many(api: support.Api, dsn: str) -> None:

    admin = await api.ready_token()

    # 测试库预置空间 ws_test 自带一个分类 cat_test → 1；空空间 = 0。

    listing = _expect(await api.get("/workspaces", token=admin), 200)

    seeded = _item(listing, support.TEST_WORKSPACE_ID)

    assert seeded["category_count"] == 1, seeded

    assert isinstance(seeded["category_count"], int), seeded

    ws = await _create_workspace(api, admin, f"分类计数空间-{uuid.uuid4().hex[:6]}")

    wid = ws["id"]

    zero = _item(_expect(await api.get("/workspaces?direction=model", token=admin), 200), wid)

    assert zero["category_count"] == 0, zero

    # 加法字段：既有键仍在，成员数不受影响。

    assert zero["member_count"] == 1, zero

    assert {"id", "name", "revision", "member_count", "category_count"} <= set(zero), zero

    await _create_category(api, admin, wid, "分类一")

    await _create_category(api, admin, wid, "分类二")

    two = _item(_expect(await api.get("/workspaces?direction=model", token=admin), 200), wid)

    assert two["category_count"] == 2, two

    assert two["member_count"] == 1, two

    # 分页窗口只统计本页空间（不会把别的空间的分类算进来）。

    paged = _expect(await api.get("/workspaces?page=1&size=1", token=admin), 200)

    assert len(paged["items"]) == 1, paged

    assert "category_count" in paged["items"][0], paged

async def _scenario_archived(api: support.Api, dsn: str) -> None:

    admin = await api.ready_token()

    ws = await _create_workspace(api, admin, f"归档计数空间-{uuid.uuid4().hex[:6]}")

    wid = ws["id"]

    await _create_category(api, admin, wid, "归档分类一")

    await _create_category(api, admin, wid, "归档分类二")

    archived = _expect(

        await _put(api, admin, wid, f"/workspaces/{wid}", {"status": "archived"}, ws["etag"]),

        200,

    )

    assert archived["status"] == "archived", archived

    # 归档只挡写入，不挡读，也不清分类：分类数照常统计。

    listing = _expect(await api.get("/workspaces?status=archived", token=admin), 200)

    one = _item(listing, wid)

    assert one["category_count"] == 2, one

async def _scenario_deleted_category(api: support.Api, dsn: str) -> None:

    admin = await api.ready_token()

    ws = await _create_workspace(api, admin, f"删分类计数空间-{uuid.uuid4().hex[:6]}")

    wid = ws["id"]

    first = await _create_category(api, admin, wid, "待删分类一")

    second = await _create_category(api, admin, wid, "待删分类二")

    before = _item(_expect(await api.get("/workspaces?direction=model", token=admin), 200), wid)

    assert before["category_count"] == 2, before

    _expect(

        await _delete(api, admin, wid, f"/workspaces/{wid}/categories/{first['id']}", first["etag"]),

        200,

    )

    after_one = _item(

        _expect(await api.get("/workspaces?direction=model", token=admin), 200), wid

    )

    assert after_one["category_count"] == 1, after_one

    _expect(

        await _delete(api, admin, wid, f"/workspaces/{wid}/categories/{second['id']}", second["etag"]),

        200,

    )

    after_all = _item(

        _expect(await api.get("/workspaces?direction=model", token=admin), 200), wid

    )

    assert after_all["category_count"] == 0, after_all

    # 分类物理删除是事实：库里也不再留行。

    rows = await _fetch_all(

        dsn,

        "SELECT count(*) AS n FROM dfc_asset_classification WHERE workspace_id = %s",

        (wid,),

    )

    assert int(rows[0]["n"]) == 0, rows

async def _scenario_member_view(api: support.Api, dsn: str) -> None:

    """「我的空间」走同一列表端点（按成员可见集裁剪），必须同样带 `category_count`。"""

    admin = await api.ready_token()

    ws = await _create_workspace(api, admin, f"成员视图空间-{uuid.uuid4().hex[:6]}")

    wid = ws["id"]

    await _create_category(api, admin, wid, "成员视图分类")

    created = await api.create_user(

        admin, f"cc_{uuid.uuid4().hex[:8]}", role="normal", password="Cc#2026aa"

    )

    assert created.status in (200, 201), created.raw

    account = (created.data.get("user") or created.data)["account"]

    uid = await _user_id(dsn, account)

    added = _expect(

        await _put(

            api,

            admin,

            wid,

            f"/workspaces/{wid}/members/{uid}",

            {"status": "active", "module_actions": {"model": ["read"]}},

            "workspace-members-1",

        ),

        200,

    )

    assert added["status"] == "active", added

    token = await api.login_token(account, "Cc#2026aa")

    listing = _expect(await api.get("/workspaces", token=token), 200)

    # 只可见被加入的那一个空间（ws_test 不是它的成员空间）。

    assert [one["id"] for one in listing["items"]] == [wid], listing

    one = listing["items"][0]

    assert one["category_count"] == 1, one

    assert one["member_count"] == 2, one

def test_workspace_list_category_count_zero_one_many(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_zero_one_many)

def test_workspace_list_category_count_archived(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_archived)

def test_workspace_list_category_count_after_category_deleted(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_deleted_category)

def test_workspace_list_category_count_member_view(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_member_view)

async def _scenario_unauthorized_member_nulls(api: support.Api, dsn: str) -> None:

    """成员但该业务模块没开 read/category.manage → 计数为 null（未授权，不是 0）。

    依据契约 `:1603`（category_count 权限口径）与 `:1587`（不向无权成员泄漏计数）。

    """

    admin = await api.ready_token()

    ws = await _create_workspace(api, admin, f"无权计数空间-{uuid.uuid4().hex[:6]}")

    wid = ws["id"]

    await _create_category(api, admin, wid, "无权视图分类")

    created = await api.create_user(

        admin, f"cc_{uuid.uuid4().hex[:8]}", role="normal", password="Cc#2026aa"

    )

    account = (created.data.get("user") or created.data)["account"]

    uid = await _user_id(dsn, account)

    # 成员在该空间开了 "model" 模块但没有 read/category.manage 动作。

    _expect(

        await _put(

            api,

            admin,

            wid,

            f"/workspaces/{wid}/members/{uid}",

            {"status": "active", "module_actions": {"model": []}},

            "workspace-members-1",

        ),

        200,

    )

    token = await api.login_token(account, "Cc#2026aa")

    listing = _expect(await api.get("/workspaces", token=token), 200)

    one = _item(listing, wid)

    # 键恒在（前端才能区分「未授权」与「空空间」），值是 null。

    assert "category_count" in one, one

    assert one["category_count"] is None, one

    assert one["member_count"] is None, one

    # 详情不因此新增 category_count（契约：仅列表与同授权「我的空间」投影）。

    detail = _expect(await api.get(f"/workspaces/{wid}", token=token), 200)

    assert "category_count" not in detail, detail

    # 详情里 member_count 是既有字段（本任务只收紧列表投影），不在此断言。

async def _scenario_auditor_blocked(api: support.Api, dsn: str) -> None:
    """审计员没有「业务空间」模块 → 连列表入口都进不来（403 比 null 更强）。

    契约 §9.9.2 把未授权的计数口径定成 null，但审计员角色不含 workspace 模块，
    在处理器层就被拦下，没有「读到 null」这条可观测路径。用例钉住这个更强的失败，
    防止将来为了「能读到 null」放宽模块门禁而泄漏空间头。
    """
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, f"审计计数空间-{uuid.uuid4().hex[:6]}")
    await _create_category(api, admin, ws["id"], "审计视图分类")

    await api.create_user(admin, "m_auditor_t49", role="auditor", password="Aud#2026aa")
    token = await api.login_token("m_auditor_t49", "Aud#2026aa")

    _expect(await api.get("/workspaces", token=token), 403, code="auth.forbidden")

def test_workspace_list_counts_null_without_permission(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_unauthorized_member_nulls)

def test_workspace_list_denied_for_auditor(api_db, monkeypatch) -> None:

    _run(api_db, monkeypatch, _scenario_auditor_blocked)

