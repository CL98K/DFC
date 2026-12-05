"""§9.9.2：业务空间 / 成员 / 业务分类 / 资产移动（真实 PG + 真实 HTTP）。

覆盖契约 §9.9.1 共用合同（`If-Match`、`expected_permission_revision`、幂等键）与
§9.9.2 逐接口：

* 空间：列表必须给方向、S-only 创建、`name` 冲突 409、`If-Match` 428/409、
  方向不可改、归档后写被 `workspace.not_active` 挡住而读仍通。
* 成员：`member_revision` 独立 CAS、`module_actions` 完整替换、非法动作 400、
  负责资产时移除被 `workspace.member_in_use` 挡住。
* 分类：单层、同空间重名 409、`shared` 只对 operator/model 开放、
  有资产的分类绝不删（409 `category.not_empty`）。
* 资产移动：`target_category_id` 必须同空间、逐资产 `expected_revision`、
  方向不符 409、跨空间 400（可见性不泄露）、批量上限。

说明：`dfc/web/routes.py` 不在本域写域内，这里把本域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import re
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(workspace_handlers.ROUTES)

#: model 方向的完整动作词表（与 `dfc/services/auth/perm.py:SPACE_ACTIONS` 同口径）。
_MODEL_ACTIONS = (
    "read",
    "create",
    "update",
    "delete",
    "test",
    "publish",
    "use",
    "category.manage",
)
#: `GET /workspaces` / `POST /workspaces` 每项字段（契约 §9.9.2）
WORKSPACE_KEYS = {
    "id",
    "name",
    "direction",
    "module_type",
    "status",
    "remark",
    "revision",
    "etag",
    "created_by",
    "created_at",
    "member_count",
    "permission_revision",
}
#: `GET /workspaces/{wid}` 额外字段
WORKSPACE_DETAIL_EXTRA = {"member_revision", "member_etag", "module_actions", "effective_actions"}
#: `GET|POST /workspaces/{wid}/categories` 每项字段
CATEGORY_KEYS = {"id", "workspace_id", "name", "shared", "revision", "etag", "created_by", "created_at"}
#: `GET /workspaces/{wid}/members` 信封额外字段
MEMBER_ENVELOPE_EXTRA = {"revision", "etag"}

#: 列表里的时间列统一是「YYYY-MM-DD HH:mm:ss」（19 位，秒级；见差异文档 task-56）
CREATED_AT_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

WS_TEST = support.TEST_WORKSPACE_ID
CAT_TEST = support.TEST_CATEGORY_ID


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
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
# 种数据 / 读回
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-ws-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-ws-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, f"账号不存在：{account}"
    return str(rows[0]["id"])


async def _category_of(dsn: str, table: str, column: str, asset_id: str) -> str:
    rows = await _fetch_all(
        dsn, f"SELECT category_id FROM {table} WHERE {column} = %s", (asset_id,)
    )
    assert rows, f"{table} 里没有 {asset_id}"
    return str(rows[0]["category_id"])


async def _seed_datasource(dsn: str, ds_id: str, *, workspace_id: str, category_id: str) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, created_by, workspace_id, category_id, created_at, updated_at)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader', 'connected',"
        " 'admin', %s, %s, %s, %s)",
        (ds_id, f"空间源-{ds_id}", workspace_id, category_id, stamp, stamp),
    )
    return ds_id


async def _seed_model(
    dsn: str, model_id: str, *, workspace_id: str, category_id: str, owner: str = "admin"
) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " workspace_id, category_id, created_at, updated_at)"
        " VALUES (%s, %s, 'v1', 1, 'draft', %s, '空间模型', %s, %s, %s, %s)",
        (model_id, f"空间模型-{model_id}", owner, workspace_id, category_id, stamp, stamp),
    )
    return model_id


def _key() -> str:
    """每次写请求用一把新的幂等键（UUIDv4，契约 §5.3）。"""
    return str(uuid.uuid4())


def _headers(if_match: str | None = None) -> dict[str, str]:
    """构造请求头；`if_match` 可传裸 `entity-revision`，这里补成契约里的带引号强 ETag。"""
    headers = {"Idempotency-Key": _key()}
    if if_match is not None:
        headers["If-Match"] = if_match if if_match.startswith('"') else f'"{if_match}"'
    return headers


async def _perm(api: support.Api, token: str, body: dict[str, Any]) -> dict[str, Any]:
    """给安全变更请求体补上全局权限 CAS（契约 §9.9.1：缺失即 400）。"""
    merged = dict(body)
    merged.setdefault("expected_permission_revision", await _permission_revision(api, token))
    return merged


async def _put(
    api: support.Api,
    token: str,
    path: str,
    body: dict[str, Any],
    if_match: str | None = None,
) -> support.Response:
    """带 If-Match 与权限 CAS 的 PUT（workspace/成员/分类的写入都走它）。"""
    return await api.put(
        path, token=token, headers=_headers(if_match), body=await _perm(api, token, body)
    )


async def _delete(
    api: support.Api, token: str, path: str, if_match: str | None = None
) -> support.Response:
    """带 If-Match 的 DELETE（删除同样是安全变更，缺权限 CAS 会 400）。"""
    return await api.delete(path, token=token, headers=_headers(if_match))


def _expect(resp: support.Response, status: int, code: str | None = None) -> Any:
    """断言 HTTP 状态与（可选的）错误码（信封里 `err` 才是业务码，`code` 是状态码）。"""
    assert resp.status == status, f"期望 {status}，实际 {resp.status}：{resp.raw}"
    if code is not None:
        assert resp.err == code, f"期望错误码 {code}，实际 {resp.err}：{resp.raw}"
    return resp.data


async def _create_workspace(
    api: support.Api,
    token: str,
    name: str,
    *,
    direction: str = "model",
    remark: str = "",
) -> dict[str, Any]:
    body: dict[str, Any] = {"name": name, "direction": direction, "remark": remark}
    resp = await api.post("/workspaces", token=token, headers=_headers(), body=body)
    return _expect(resp, 201)


async def _create_category(api: support.Api, token: str, workspace_id: str, name: str, **extra):
    body: dict[str, Any] = {"name": name}
    body.update(extra)
    resp = await api.post(
        f"/workspaces/{workspace_id}/categories", token=token, headers=_headers(), body=body
    )
    return resp


async def _permission_revision(api: support.Api, token: str) -> int:
    """CAS 用的权限版本必须现读（每次空间/成员/权限变更都会 bump）。"""
    return await api.permission_revision(token)


# --------------------------------------------------------------------------- #
# 场景一：列表与创建
# --------------------------------------------------------------------------- #
async def _scenario_list_and_create(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # §9.9.2 `:1584`：`direction` 可选，省略或空串即不限方向（业务空间页默认展示
    # 全部）；只有传了非八方向闭集的值才 400。空方向不得落入 400 分支。
    for query in ("", "?direction="):
        resp = await api.get(f"/workspaces{query}", token=admin)
        unfiltered = _expect(resp, 200)
        assert unfiltered["total"] >= 1, unfiltered

    # 非法方向（不在八方向闭集，如 general）仍须 400。
    invalid = await api.get("/workspaces?direction=general", token=admin)
    _expect(invalid, 400, "workspace.direction_invalid")

    listed = await api.get("/workspaces?direction=model", token=admin)
    data = _expect(listed, 200)
    assert {"items", "total", "page", "size"} <= set(data), data

    # S-only：没有方向 400，非法方向 400。
    resp = await api.post("/workspaces", token=admin, headers=_headers(), body={"name": "无方向"})
    _expect(resp, 400, "workspace.direction_invalid")

    created = await _create_workspace(api, admin, "风控建模空间", direction="model")
    assert WORKSPACE_KEYS <= set(created), created
    assert created["direction"] == "model", created
    assert created["module_type"] == "business", created
    assert created["revision"] == 1, created
    assert created["etag"] == '"workspace-1"', created
    assert created["status"] == "active", created
    # 创建者自动在册（契约 §9.9.2）：member_count 从第一天起就是 1。
    assert created["member_count"] == 1, created
    assert int(created["permission_revision"]) >= 0, created

    # 同名冲突：空间名全局唯一（A.1.R `uq_workspace_name`）。
    dup = await api.post(
        "/workspaces",
        token=admin,
        headers=_headers(),
        body={"name": "风控建模空间", "direction": "flow"},
    )
    _expect(dup, 409, "workspace.name_taken")

    # 列表按方向隔离：model 入口看得到，flow 入口看不到。
    model_list = _expect(await api.get("/workspaces?direction=model", token=admin), 200)
    assert created["id"] in {one["id"] for one in model_list["items"]}, model_list
    flow_list = _expect(await api.get("/workspaces?direction=flow", token=admin), 200)
    assert created["id"] not in {one["id"] for one in flow_list["items"]}, flow_list

    detail = _expect(await api.get(f"/workspaces/{created['id']}", token=admin), 200)
    assert WORKSPACE_KEYS | WORKSPACE_DETAIL_EXTRA <= set(detail), detail
    assert detail["member_revision"] == 1, detail
    assert detail["member_etag"] == '"workspace-members-1"', detail
    # 创建者自动在册，并直接拿到本方向（model）全部动作；其他方向仍为空。
    assert detail["member_count"] == 1, detail
    assert detail["module_actions"].get("model") == list(_MODEL_ACTIONS), detail
    assert set(detail["module_actions"]) == {"model"}, detail


# --------------------------------------------------------------------------- #
# 场景二：改名 / 方向不可改 / 归档
# --------------------------------------------------------------------------- #
async def _scenario_rename_and_archive(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "待改名空间", direction="model")
    wid = ws["id"]

    # 缺 If-Match → 428；旧版本 → 409。
    missing = await _put(api, admin, f"/workspaces/{wid}", {"name": "新名"})
    _expect(missing, 428, "common.precondition_required")
    stale = await _put(api, admin, f"/workspaces/{wid}", {"name": "新名"}, "workspace-9")
    _expect(stale, 409, "workspace.version_conflict")

    renamed = _expect(
        await _put(
            api, admin, f"/workspaces/{wid}", {"name": "改名后空间", "remark": "改过"}, ws["etag"]
        ),
        200,
    )
    assert renamed["name"] == "改名后空间", renamed
    assert renamed["revision"] == 2, renamed
    assert renamed["etag"] == '"workspace-2"', renamed

    # 方向决定空间能装哪类资产：事后改等于让既有资产瞬间越界 → 409。
    wrong = await _put(api, admin, f"/workspaces/{wid}", {"direction": "flow"}, renamed["etag"])
    _expect(wrong, 409, "workspace.direction_immutable")

    archived = _expect(
        await _put(api, admin, f"/workspaces/{wid}", {"status": "archived"}, renamed["etag"]),
        200,
    )
    assert archived["status"] == "archived", archived

    # 归档后：读仍通（历史可查），写一律 workspace.not_active。
    readable = _expect(await api.get(f"/workspaces/{wid}", token=admin), 200)
    assert readable["status"] == "archived", readable
    blocked = await _create_category(api, admin, wid, "归档后分类")
    _expect(blocked, 409, "workspace.not_active")
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    member = await _put(
        api, admin, f"/workspaces/{wid}/members/{admin_id}",
        {"status": "active", "module_actions": {}},
        "workspace-members-1",
    )
    _expect(member, 409, "workspace.not_active")


# --------------------------------------------------------------------------- #
# 场景三：成员与 module_actions
# --------------------------------------------------------------------------- #
async def _scenario_members(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "成员空间", direction="model")
    wid = ws["id"]

    created = await api.create_user(admin, f"member_{uuid.uuid4().hex[:8]}", role="normal")
    assert created.status in (200, 201), created.raw
    # 自动生成口令时 `data={"user":…, "initial_password":…}`，显式给口令时是裸账号对象。
    account = (created.data.get("user") or created.data)["account"]
    uid = await _user_id(dsn, account)

    envelope = _expect(await api.get(f"/workspaces/{wid}/members", token=admin), 200)
    assert {"items", "total", "page", "size"} | MEMBER_ENVELOPE_EXTRA <= set(envelope), envelope
    # 创建者（admin）自动在册，所以这里从 1 开始（契约 §9.9.2）。
    assert envelope["total"] == 1, envelope
    assert envelope["items"][0]["account"] == "admin", envelope
    # 成员创建时间取自 added_at：创建者入册即有时间，且固定 19 位秒级格式。
    for one in envelope["items"]:
        assert CREATED_AT_RE.match(one["created_at"]), one

    # 成员写也要 If-Match（member_revision 独立于空间 revision）。
    path = f"/workspaces/{wid}/members/{uid}"
    body = {"status": "active", "module_actions": {"model": ["read", "create"]}}
    _expect(await _put(api, admin, path, body), 428, "common.precondition_required")
    _expect(
        await _put(api, admin, path, body, "workspace-members-7"),
        409,
        "workspace.version_conflict",
    )

    # 非法动作 → 400（不静默丢弃，否则授权快照会与界面不一致）。
    bad = await _put(
        api, admin, path,
        {"status": "active", "module_actions": {"model": ["explode"]}},
        "workspace-members-1",
    )
    _expect(bad, 400, "common.bad_param")

    added = _expect(await _put(api, admin, path, body, "workspace-members-1"), 200)
    assert added["status"] == "active", added
    assert added["module_actions"] == {"model": ["read", "create"]}, added

    listing = _expect(await api.get(f"/workspaces/{wid}/members", token=admin), 200)
    assert listing["total"] == 2, listing
    assert listing["revision"] == 2, listing
    row = next(one for one in listing["items"] if one["user_id"] == uid)
    assert row["module_actions"] == {"model": ["read", "create"]}, row
    assert CREATED_AT_RE.match(row["created_at"]), row

    # 动作是完整替换：只给 read 就把 create 撤掉。
    replaced = _expect(
        await _put(
            api, admin, path,
            {"status": "active", "module_actions": {"model": ["read"]}},
            "workspace-members-2",
        ),
        200,
    )
    assert replaced["module_actions"] == {"model": ["read"]}, replaced

    # 还有负责资产时移除 → 409（先移交）。
    cat = _expect(await _create_category(api, admin, wid, "成员分类"), 201)
    await _seed_model(dsn, "mdl_member_owned", workspace_id=wid, category_id=cat["id"], owner=uid)
    in_use = await _put(
        api, admin, path, {"status": "removed", "module_actions": {}}, "workspace-members-3"
    )
    _expect(in_use, 409, "workspace.member_in_use")

    # 资产不再归他 → 可以移除，且移除会清空动作。
    await _execute(dsn, "UPDATE dfc_model SET owner = 'admin' WHERE id = 'mdl_member_owned'")
    removed = _expect(
        await _put(
            api, admin, path, {"status": "removed", "module_actions": {}}, "workspace-members-3"
        ),
        200,
    )
    assert removed["status"] == "removed", removed
    assert removed["module_actions"] == {}, removed


# --------------------------------------------------------------------------- #
# 场景四：业务分类
# --------------------------------------------------------------------------- #
async def _scenario_categories(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "分类空间", direction="model")
    wid = ws["id"]

    empty = _expect(await api.get(f"/workspaces/{wid}/categories", token=admin), 200)
    assert empty["total"] == 0, empty

    created = _expect(await _create_category(api, admin, wid, "建模"), 201)
    assert CATEGORY_KEYS <= set(created), created
    assert created["workspace_id"] == wid, created
    assert created["shared"] is False, created
    assert created["revision"] == 1, created
    assert CREATED_AT_RE.match(created["created_at"]), created

    dup = await _create_category(api, admin, wid, "建模")
    _expect(dup, 409, "category.name_taken")

    # `shared`（跨空间引用的准入依据）只对 operator/model 开放。
    shared = _expect(await _create_category(api, admin, wid, "共享模型", shared=True), 201)
    assert shared["shared"] is True, shared
    ds_space = _expect(
        await api.post(
            "/workspaces",
            token=admin,
            headers=_headers(),
            body={"name": "数据源空间", "direction": "datasource"},
        ),
        201,
    )
    refused = await _create_category(api, admin, ds_space["id"], "共享数据源", shared=True)
    _expect(refused, 400, "common.bad_param")

    listing = _expect(await api.get(f"/workspaces/{wid}/categories", token=admin), 200)
    assert listing["total"] == 2, listing
    for one in listing["items"]:
        assert CREATED_AT_RE.match(one["created_at"]), one

    path = f"/workspaces/{wid}/categories/{created['id']}"
    _expect(await _put(api, admin, path, {"name": "改名"}), 428, "common.precondition_required")
    _expect(
        await _put(api, admin, path, {"name": "改名"}, "category-5"),
        409,
        "common.version_conflict",
    )
    renamed = _expect(
        await _put(api, admin, path, {"name": "建模分类"}, created["etag"]),
        200,
    )
    assert renamed["name"] == "建模分类", renamed
    assert renamed["revision"] == 2, renamed

    # 单层分类：没有 parent 字段，传了也不生效（不是递归树）。
    assert "parent_id" not in renamed, renamed

    # 只翻 shared 不需要额外动作，但翻转要失效授权快照（revision 继续涨）。
    toggled = _expect(
        await _put(api, admin, path, {"shared": True, "name": "建模分类"}, renamed["etag"]),
        200,
    )
    assert toggled["shared"] is True, toggled

    # 有资产的分类绝不删，也不级联。
    await _seed_model(dsn, "mdl_in_category", workspace_id=wid, category_id=created["id"])
    in_use = await _delete(api, admin, path, toggled["etag"])
    _expect(in_use, 409, "category.not_empty")

    await _execute(dsn, "UPDATE dfc_model SET category_id = %s WHERE id = 'mdl_in_category'",
                   (shared["id"],))
    gone = _expect(await _delete(api, admin, path, toggled["etag"]), 200)
    assert gone["deleted"] is True, gone
    _expect(
        await _delete(api, admin, path, toggled["etag"]),
        404,
        "category.not_found",
    )


# --------------------------------------------------------------------------- #
# 场景五：资产移动（只换分类，不换空间）
# --------------------------------------------------------------------------- #
async def _scenario_asset_move(api: support.Api, dsn: str, api_db: str) -> None:
    admin = await api.ready_token()
    await _execute(dsn, "DELETE FROM dfc_datasource WHERE id LIKE 'ds_move%%'")
    ds_id = "ds_move_1"
    await _seed_datasource(api_db, ds_id, workspace_id=WS_TEST, category_id=CAT_TEST)

    target = _expect(await _create_category(api, admin, WS_TEST, "移动目标分类"), 201)

    # expected_permission_revision 必填。
    missing = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={"workspace_id": WS_TEST, "assets": [{"kind": "datasource", "id": ds_id,
                                                   "expected_revision": 1}]},
    )
    _expect(missing, 400, "common.bad_param")

    revision = await _permission_revision(api, admin)
    wrong_rev = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={
            "workspace_id": WS_TEST,
            "target_category_id": target["id"],
            "assets": [{"kind": "datasource", "id": ds_id, "expected_revision": 9}],
            "expected_permission_revision": revision,
        },
    )
    _expect(wrong_rev, 409, "common.version_conflict")

    # 目标分类必须同空间：别的空间的分类 id 一律 404（不存在即不泄露）。
    other = await _create_workspace(api, admin, "另一个数据源空间", direction="datasource")
    other_cat = _expect(await _create_category(api, admin, other["id"], "别处分类"), 201)
    foreign = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={
            "workspace_id": WS_TEST,
            "target_category_id": other_cat["id"],
            "assets": [{"kind": "datasource", "id": ds_id, "expected_revision": 1}],
            "expected_permission_revision": await _permission_revision(api, admin),
        },
    )
    _expect(foreign, 404, "category.not_found")

    moved = _expect(
        await api.post(
            "/assets/move",
            token=admin,
            headers=_headers(),
            body={
                "workspace_id": WS_TEST,
                "target_category_id": target["id"],
                "assets": [{"kind": "datasource", "id": ds_id, "expected_revision": 1}],
                "expected_permission_revision": await _permission_revision(api, admin),
            },
        ),
        200,
    )
    assert moved["moved"][0]["category_id"] == target["id"], moved
    assert moved["moved"][0]["revision"] == 2, moved
    assert int(moved["permission_revision"]) > 0, moved
    assert await _category_of(dsn, "dfc_datasource", "id", ds_id) == target["id"]

    # 方向不符：datasource 空间里不放 model。
    await _seed_model(dsn, "mdl_move_wrong", workspace_id=other["id"], category_id=other_cat["id"])
    mismatch = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={
            "workspace_id": WS_TEST,
            "target_category_id": target["id"],
            "assets": [{"kind": "model", "id": "mdl_move_wrong", "expected_revision": 1}],
            "expected_permission_revision": await _permission_revision(api, admin),
        },
    )
    _expect(mismatch, 409, "asset.direction_mismatch")

    # 空批次与超限批次都在入口挡掉。
    blank = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={
            "workspace_id": WS_TEST,
            "assets": [],
            "expected_permission_revision": await _permission_revision(api, admin),
        },
    )
    _expect(blank, 400, "common.bad_param")
    huge = await api.post(
        "/assets/move",
        token=admin,
        headers=_headers(),
        body={
            "workspace_id": WS_TEST,
            "assets": [
                {"kind": "datasource", "id": f"ds_bulk_{index}", "expected_revision": 1}
                for index in range(201)
            ],
            "expected_permission_revision": await _permission_revision(api, admin),
        },
    )
    _expect(huge, 413, "common.request_too_large")


# --------------------------------------------------------------------------- #
# 场景六：非成员看不见空间（404 而不是 403）
# --------------------------------------------------------------------------- #
async def _scenario_non_member_is_invisible(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ws = await _create_workspace(api, admin, "私有空间", direction="model")

    password = "DfcOutsider#2026"
    created = await api.create_user(
        admin, f"outsider_{uuid.uuid4().hex[:8]}", role="normal", password=password
    )
    assert created.status in (200, 201), created.raw
    token = (await api.login(created.data["account"], password)).data["token"]

    _expect(await api.get(f"/workspaces/{ws['id']}", token=token), 404, "workspace.not_found")
    listed = _expect(await api.get("/workspaces?direction=model", token=token), 200)
    assert ws["id"] not in {one["id"] for one in listed["items"]}, listed
    _expect(await api.post("/workspaces", token=token, headers=_headers(),
                           body={"name": "越权空间", "direction": "model"}), 403,
            "auth.forbidden")


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_workspace_list_and_create(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_and_create)


def test_workspace_rename_and_archive(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rename_and_archive)


def test_workspace_members(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_members)


def test_workspace_categories(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_categories)


def test_assets_move(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        await _scenario_asset_move(api, dsn, api_db)

    _run(api_db, monkeypatch, _scenario)


def test_workspace_non_member_is_invisible(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_non_member_is_invisible)
