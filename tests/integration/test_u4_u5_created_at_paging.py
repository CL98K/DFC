"""U4（成员/分类创建时间）+ U5（排序裁决与统一分页计数）——真实 PG + 真实 HTTP。

契约依据
--------
* 创建时间（`docs/design/接口契约.md:1604`）：成员 `created_at` 取该成员关系**首次
  入册**的 `added_at`，改权限/移除/恢复同一关系都不改写；分类 `created_at` 取分类
  身份**首次创建**时刻，改名/翻转共享开关不改写。两者都按控制面约定输出
  Asia/Shanghai 的 `YYYY-MM-DD HH:mm:ss`（19 位，秒级，`:414-415`），不带时区后缀。
* 列表信封（`:298-306`）：`{items,total,page,size}`，`total` 是**过滤后**总数；
  `page/size` 非法数字 400 `common.bad_param`、`size` 夹到 200、`page` 越界给空
  `items`；分页必须落在稳定排序上，`total` 与 `items` 用同一套过滤条件。
* §9.9.2（`:1615`/`:1617`）只给成员名单与分类列表定义了 `page/size`，**没有**声明
  `sort/order`（只有 `GET /resources` 在 `:1663` 有）。所以这里同时钉住「未声明的
  排序键被忽略、不改排序也不报错」，避免有人日后按 `GET /resources` 的 400 口径
  去改这两个端点。

本文件只补证据，不改实现：断言取的都是服务端已经返回/写入的事实，并逐条与库里的
`added_at` / `created_at` 对照（`to_char(... AT TIME ZONE 'Asia/Shanghai', ...)`
与服务端同一投影口径）。
"""

from __future__ import annotations

import re
import uuid
from typing import Any

import support

from dfc.store.pg import Database
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(workspace_handlers.ROUTES)

#: 控制面时间：19 位秒级 `YYYY-MM-DD HH:mm:ss`（`dfc/common/timeutil.py:TIME_FORMAT`）。
CREATED_AT_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
#: 服务端投影口径（成员/分类列表 SQL 里的 `to_char` 表达式同款）。
SHANGHAI_SECOND = "to_char({column} AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24:MI:SS')"


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器（与 test_workspace_api.py 同一套，故不复用其夹具）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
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


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-u245-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-u245-read", min_size=1, max_size=2)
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


async def _perm(api: support.Api, token: str, body: dict[str, Any]) -> dict[str, Any]:
    merged = dict(body)
    merged.setdefault("expected_permission_revision", await api.permission_revision(token))
    return merged


async def _put(
    api: support.Api, token: str, path: str, body: dict[str, Any], if_match: str | None = None
) -> support.Response:
    return await api.put(
        path, token=token, headers=_headers(if_match), body=await _perm(api, token, body)
    )


def _expect(resp: support.Response, status: int, code: str | None = None) -> Any:
    assert resp.status == status, f"期望 {status}，实际 {resp.status}：{resp.raw}"
    if code is not None:
        assert resp.err == code, f"期望错误码 {code}，实际 {resp.err}：{resp.raw}"
    return resp.data


async def _create_workspace(
    api: support.Api, token: str, name: str, *, direction: str = "model"
) -> dict[str, Any]:
    body = {"name": name, "direction": direction, "remark": ""}
    return _expect(await api.post("/workspaces", token=token, headers=_headers(), body=body), 201)


async def _create_user(api: support.Api, token: str, prefix: str) -> str:
    account = f"{prefix}_{uuid.uuid4().hex[:8]}"
    created = await api.create_user(token, account, role="normal")
    assert created.status in (200, 201), created.raw
    return (created.data.get("user") or created.data)["account"]


async def _members(api: support.Api, token: str, wid: str, query: str = "") -> dict[str, Any]:
    return _expect(await api.get(f"/workspaces/{wid}/members{query}", token=token), 200)


async def _categories(api: support.Api, token: str, wid: str, query: str = "") -> dict[str, Any]:
    return _expect(await api.get(f"/workspaces/{wid}/categories{query}", token=token), 200)


def _assert_control_plane_time(value: Any, what: str) -> str:
    """控制面时间断言：19 位、不带 `Z`/`+00:00`、不是空串也不是 null。"""
    assert isinstance(value, str) and value, f"{what} 必须是非空字符串：{value!r}"
    assert CREATED_AT_RE.match(value), f"{what} 必须是 19 位 YYYY-MM-DD HH:mm:ss：{value!r}"
    assert "T" not in value and "Z" not in value and "+" not in value, f"{what} 带时区：{value!r}"
    return value


def _assert_paging_envelope(envelope: dict[str, Any]) -> None:
    assert {"items", "total", "page", "size"} <= set(envelope), envelope
    assert isinstance(envelope["items"], list), envelope
    assert envelope["page"] >= 1 and 1 <= envelope["size"] <= 200, envelope
    assert envelope["total"] >= len(envelope["items"]), envelope


# --------------------------------------------------------------------------- #
# U4 + U5：成员名单
# --------------------------------------------------------------------------- #
async def _scenario_member_created_at_and_paging(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "U4成员空间", direction="model")
    wid = ws["id"]

    # ---- U4：成员关系的 created_at 就是首次入册的 added_at -------------------
    first = await _create_user(api, admin, "u4m")
    first_id = await _user_id(dsn, first)
    path = f"/workspaces/{wid}/members/{first_id}"

    listing = await _members(api, admin, wid)
    assert listing["total"] == 1, listing  # 创建者在册
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    admin_row = next(one for one in listing["items"] if one["user_id"] == admin_id)
    created_admin = _assert_control_plane_time(admin_row["created_at"], "创建者 created_at")

    joined = _expect(
        await _put(
            api, admin, path,
            {"status": "active", "module_actions": {"model": ["read", "create"]}},
            f"workspace-members-{listing['revision']}",
        ),
        200,
    )
    assert joined["status"] == "active", joined
    listing = await _members(api, admin, wid)
    assert listing["total"] == 2, listing
    row = next(one for one in listing["items"] if one["user_id"] == first_id)
    created_first = _assert_control_plane_time(row["created_at"], "成员 created_at")

    # created_at 与库里的 added_at 完全一致（同一条投影口径），不是「现在」也不是
    # updated_at 的别名。
    db_row = await _fetch_all(
        dsn,
        "SELECT " + SHANGHAI_SECOND.format(column="added_at") + " AS added_at,"
        " " + SHANGHAI_SECOND.format(column="updated_at") + " AS updated_at"
        " FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (wid, first_id),
    )
    assert db_row, db_row
    assert created_first == db_row[0]["added_at"], (created_first, db_row[0])
    admin_db = await _fetch_all(
        dsn,
        "SELECT " + SHANGHAI_SECOND.format(column="added_at") + " AS added_at"
        " FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (wid, admin_id),
    )
    assert created_admin == admin_db[0]["added_at"], (created_admin, admin_db)

    # 入册和最近变更在同一秒里发生，秒级比较分不清「取 added_at」还是「取 updated_at」。
    # 把 updated_at 推到 added_at 之后一天，再读一次：created_at 若别名 updated_at 就会露馅。
    await _execute(
        dsn,
        "UPDATE dfc_workspace_member SET updated_at = added_at + interval '1 day'"
        " WHERE workspace_id = %s AND user_id = %s",
        (wid, first_id),
    )
    seeded = await _fetch_all(
        dsn,
        "SELECT " + SHANGHAI_SECOND.format(column="added_at") + " AS added_at,"
        " " + SHANGHAI_SECOND.format(column="updated_at") + " AS updated_at"
        " FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (wid, first_id),
    )
    assert seeded[0]["updated_at"] > seeded[0]["added_at"], seeded
    listing = await _members(api, admin, wid)
    row = next(one for one in listing["items"] if one["user_id"] == first_id)
    assert row["created_at"] == seeded[0]["added_at"], (row, seeded)
    assert row["created_at"] != seeded[0]["updated_at"], (row, seeded)
    assert row["updated_at"] == seeded[0]["updated_at"], (row, seeded)

    # 改权限（完整替换动作）：created_at 不变。
    listing = await _members(api, admin, wid)
    changed = _expect(
        await _put(
            api, admin, path,
            {"status": "active", "module_actions": {"model": ["read"]}},
            f"workspace-members-{listing['revision']}",
        ),
        200,
    )
    assert changed["module_actions"] == {"model": ["read"]}, changed
    listing = await _members(api, admin, wid)
    assert next(one for one in listing["items"] if one["user_id"] == first_id)["created_at"] == (
        created_first
    ), listing

    # 移除再恢复同一关系：added_at 不被改写，created_at 因此也不变（契约 :1604）。
    listing = await _members(api, admin, wid)
    removed = _expect(
        await _put(
            api, admin, path,
            {"status": "removed", "module_actions": {}},
            f"workspace-members-{listing['revision']}",
        ),
        200,
    )
    assert removed["status"] == "removed", removed
    after_remove = await _members(api, admin, wid)
    assert after_remove["total"] == 1, after_remove  # 只算在册成员
    assert first_id not in {one["user_id"] for one in after_remove["items"]}, after_remove

    restored = _expect(
        await _put(
            api, admin, path,
            {"status": "active", "module_actions": {"model": ["read"]}},
            f"workspace-members-{after_remove['revision']}",
        ),
        200,
    )
    assert restored["status"] == "active", restored
    listing = await _members(api, admin, wid)
    assert listing["total"] == 2, listing
    row = next(one for one in listing["items"] if one["user_id"] == first_id)
    assert row["created_at"] == created_first, (row, created_first)

    # ---- U5：排序与统一分页计数 ---------------------------------------------
    for index in range(3):
        account = await _create_user(api, admin, f"u5m{index}")
        uid = await _user_id(dsn, account)
        listing = await _members(api, admin, wid)
        _expect(
            await _put(
                api, admin, f"/workspaces/{wid}/members/{uid}",
                {"status": "active", "module_actions": {"model": ["read"]}},
                f"workspace-members-{listing['revision']}",
            ),
            200,
        )

    full = await _members(api, admin, wid)
    assert full["total"] == 5, full  # admin + first + 3
    assert full["page"] == 1 and full["size"] == 10, full
    _assert_paging_envelope(full)
    for one in full["items"]:
        _assert_control_plane_time(one["created_at"], "成员 created_at")

    # 排序裁决：`added_at ASC, user_id ASC`（与 SQL 完全一致，库侧同一表达式）。
    expected_ids = [
        str(one["user_id"])
        for one in await _fetch_all(
            dsn,
            "SELECT user_id FROM dfc_workspace_member"
            " WHERE workspace_id = %s AND status = 'active'"
            " ORDER BY added_at ASC, user_id ASC",
            (wid,),
        )
    ]
    assert [one["user_id"] for one in full["items"]] == expected_ids, full

    # 分页切片：每页拼起来正好等于完整有序名单，且 total 不随 page/size 变。
    for size in (1, 2, 5):
        collected: list[str] = []
        page = 1
        while True:
            chunk = await _members(api, admin, wid, f"?page={page}&size={size}")
            assert chunk["total"] == 5, chunk
            assert chunk["page"] == page and chunk["size"] == size, chunk
            if not chunk["items"]:
                break
            assert len(chunk["items"]) <= size, chunk
            collected.extend(one["user_id"] for one in chunk["items"])
            page += 1
        assert collected == expected_ids, (size, collected, expected_ids)

    # page 越界：空 items、total 照旧（不是 404、不是缩水计数）。
    beyond = await _members(api, admin, wid, "?page=9&size=2")
    assert beyond["items"] == [], beyond
    assert beyond["total"] == 5, beyond

    # size 夹 200、非法数字 400（契约 §4.1），与其它列表同一套分页口径。
    clamped = await _members(api, admin, wid, "?page=1&size=5000")
    assert clamped["size"] == 200 and clamped["total"] == 5, clamped
    for query in ("?page=0", "?page=-1", "?size=0", "?size=abc", "?page=1.5"):
        _expect(
            await api.get(f"/workspaces/{wid}/members{query}", token=admin),
            400,
            "common.bad_param",
        )

    # U5 的「排序裁决」：§9.9.2 没有声明 sort/order，未声明的排序键被忽略，
    # 既不 400 也不改排序（与 GET /resources `:1663` 的 400 口径区分开）。
    ignored = await _members(api, admin, wid, "?sort=created_at&order=desc")
    assert [one["user_id"] for one in ignored["items"]] == expected_ids, ignored
    assert ignored["total"] == 5, ignored


# --------------------------------------------------------------------------- #
# U4 + U5：业务分类
# --------------------------------------------------------------------------- #
async def _scenario_category_created_at_and_paging(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "U4分类空间", direction="model")
    wid = ws["id"]

    empty = await _categories(api, admin, wid)
    assert empty["total"] == 0 and empty["items"] == [], empty

    # ---- U4：分类 created_at 取身份首次创建时刻 ------------------------------
    created: dict[str, dict[str, Any]] = {}
    for name in ("b类", "a类", "c类"):
        payload = _expect(
            await api.post(
                f"/workspaces/{wid}/categories", token=admin, headers=_headers(), body={"name": name}
            ),
            201,
        )
        created[name] = payload
        _assert_control_plane_time(payload["created_at"], f"分类 {name} created_at")

    listing = await _categories(api, admin, wid)
    assert listing["total"] == 3, listing
    _assert_paging_envelope(listing)
    for one in listing["items"]:
        _assert_control_plane_time(one["created_at"], "分类 created_at")

    # created_at 与库里 created_at 同口径（改名前后都要对上）。
    db_created = await _fetch_all(
        dsn,
        "SELECT id, " + SHANGHAI_SECOND.format(column="created_at") + " AS created_at"
        " FROM dfc_asset_classification WHERE workspace_id = %s",
        (wid,),
    )
    by_id = {str(one["id"]): one["created_at"] for one in db_created}
    for one in listing["items"]:
        assert one["created_at"] == by_id[one["id"]], (one, by_id[one["id"]])

    # 同上：分类的 created_at 与 updated_at 初始同秒，把 updated_at 推到一天后再读，
    # created_at 必须仍等于 created_at 列（而不是 updated_at 的别名）。
    await _execute(
        dsn,
        "UPDATE dfc_asset_classification SET updated_at = created_at + interval '1 day'"
        " WHERE workspace_id = %s",
        (wid,),
    )
    seeded = await _fetch_all(
        dsn,
        "SELECT id, " + SHANGHAI_SECOND.format(column="created_at") + " AS created_at,"
        " " + SHANGHAI_SECOND.format(column="updated_at") + " AS updated_at"
        " FROM dfc_asset_classification WHERE workspace_id = %s",
        (wid,),
    )
    listing = await _categories(api, admin, wid)
    seeded_by_id = {str(one["id"]): one for one in seeded}
    for one in listing["items"]:
        assert one["created_at"] == seeded_by_id[one["id"]]["created_at"], (one, seeded_by_id)
        assert one["created_at"] != seeded_by_id[one["id"]]["updated_at"], (one, seeded_by_id)

    target = created["b类"]
    path = f"/workspaces/{wid}/categories/{target['id']}"
    renamed = _expect(
        await _put(api, admin, path, {"name": "b改名"}, f"category-{target['revision']}"), 200
    )
    assert renamed["name"] == "b改名", renamed
    assert renamed["created_at"] == target["created_at"], (renamed, target)

    toggled = _expect(
        await _put(
            api, admin, path,
            {"name": "b改名", "shared": True},
            f"category-{renamed['revision']}",
        ),
        200,
    )
    assert toggled["shared"] is True, toggled
    assert toggled["created_at"] == target["created_at"], (toggled, target)

    listing = await _categories(api, admin, wid)
    row = next(one for one in listing["items"] if one["id"] == target["id"])
    assert row["created_at"] == target["created_at"], (row, target)

    # ---- U5：排序（name ASC, id ASC）与统一分页计数 -------------------------
    full = await _categories(api, admin, wid)
    assert full["total"] == 3, full
    expected_ids = [
        str(one["id"])
        for one in await _fetch_all(
            dsn,
            "SELECT id FROM dfc_asset_classification WHERE workspace_id = %s"
            " ORDER BY name ASC, id ASC",
            (wid,),
        )
    ]
    assert [one["id"] for one in full["items"]] == expected_ids, full

    for size in (1, 2, 3):
        collected: list[str] = []
        page = 1
        while True:
            chunk = await _categories(api, admin, wid, f"?page={page}&size={size}")
            assert chunk["total"] == 3, chunk
            assert chunk["page"] == page and chunk["size"] == size, chunk
            if not chunk["items"]:
                break
            assert len(chunk["items"]) <= size, chunk
            collected.extend(one["id"] for one in chunk["items"])
            page += 1
        assert collected == expected_ids, (size, collected, expected_ids)

    beyond = await _categories(api, admin, wid, "?page=9&size=2")
    assert beyond["items"] == [] and beyond["total"] == 3, beyond

    clamped = await _categories(api, admin, wid, "?page=1&size=5000")
    assert clamped["size"] == 200 and clamped["total"] == 3, clamped
    for query in ("?page=0", "?page=-1", "?size=0", "?size=abc", "?page=1.5"):
        _expect(
            await api.get(f"/workspaces/{wid}/categories{query}", token=admin),
            400,
            "common.bad_param",
        )

    ignored = await _categories(api, admin, wid, "?sort=created_at&order=desc")
    assert [one["id"] for one in ignored["items"]] == expected_ids, ignored
    assert ignored["total"] == 3, ignored


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_u4_u5_member_list_created_at_and_paging(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_member_created_at_and_paging)


def test_u4_u5_category_list_created_at_and_paging(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_category_created_at_and_paging)
