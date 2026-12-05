"""§9.9.2：业务分类（categories）、只读引用（references）、删除墓碑与依赖闭包。

覆盖契约 `docs/design/接口契约.md` 的 workspaces 章节（`:1555` 起）与架构 `:3038`-`:3074`：

* 方向：`POST /workspaces` 必须给八个具体方向之一（`general` 与未知值都是 400
  `workspace.direction_invalid`）；建好之后方向不可变更（PUT → 409
  `workspace.direction_immutable`）；列表 `direction` 可选，省略即不限方向，非法值
  仍 400 并列出八个方向。
* 业务分类：老的「工作空间归类 classify」接口已被**删除**
  （`POST /workspaces/{id}/classify` → 404 `common.route_not_found`），分类归属改由
  独立资源 `dfc_asset_classification` 承载：`/workspaces/{wid}/categories` 的增删改查、
  If-Match/CAS、重名 409、被资产占用时 409。
* 引用：只能指向**已发布且不可变**的具体版本；目标必须显式声明 `target_module`
  （model | flow）；同 active 引用重放返回既有行；撤销是墓碑（不删历史），撤销后普通
  成员看不到；未知引用按 400 处理（`ERR_SPEC` 没有 `workspace.reference_not_found`，
  不新造码）。**引用不要求两侧方向不同**。
* 方向：`target_module` 必须与目标空间方向一致（契约 `:1613`），不一致在建引用时就
  400；两侧空间的方向不要求不同（`:1588`）。`POST /api/v1/assets/move` 只调整目录、
  不换空间（`dfc/services/workspace/space.py:1639`），跨方向预演见
  `test_transfer_direction.py`。
* 依赖拦截：还有 active 引用时永久删除空间被 `workspace.reference_in_use` 挡住。
* 墓碑：永久删除成功时 `dfc_workspace_tombstone` 落一行 completed 记录（审计 id /
  快照 / 空间版本号），`GET /deletion` 仍可回报。
* 依赖闭包：原 classify 的「递归依赖必须同空间」校验已迁到资产转移预演
  `POST /api/v1/asset-transfers/validate`：流程步骤引用的模型不在源空间时 →
  409 `transfer.dependency_conflict`。
* pin：引用层不再写 `dfc_resource_version_pin`（唯一写入口是执行/发布侧）；被 pin 的
  版本仍受 retention 裁剪保护。

说明：`dfc/web/routes.py` 不在本域写域内，这里把本域与转移域的 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.runtime.resources import store as resource_store
from dfc.store.pg import Database
from dfc.web.handlers.ext import assets_transfer as transfer_handlers
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(workspace_handlers.ROUTES) + list(transfer_handlers.ROUTES)

#: 八个具体方向（契约 `:1586`，架构 D-228「移除 general」）
DIRECTIONS = (
    "datasource",
    "model",
    "operator",
    "lineage",
    "resource",
    "flow",
    "execution_log",
    "runtime_monitor",
)

#: `GET /workspaces/{wid}/categories` 每项字段（契约 `:1591`）
CATEGORY_KEYS = {
    "id",
    "workspace_id",
    "name",
    "shared",
    "revision",
    "etag",
    "created_by",
    "created_at",
}

#: `GET /workspaces/{wid}/references` 每项字段（契约 `:1612`）：白名单正好这 7 个。
#: `admission` / `source_contract_hash` 是内部记账，只落库、不随响应出站。
REFERENCE_KEYS = {
    "reference_id",
    "source_workspace_id",
    "source_asset_kind",
    "source_asset_id",
    "source_version_id",
    "revision",
    "state",
}
#: `POST /workspaces/{wid}/references` 的 201/200 字段（契约 `:1613`）：列表项 + 目标空间。
REFERENCE_CREATED_KEYS = REFERENCE_KEYS | {"target_workspace_id"}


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
    db = Database(dsn, name="dfc-test-wref-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-wref-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _prune(dsn: str, resource_id: str, *, keep: int) -> int:
    """跑真实的 retention 裁剪（`dfc/runtime/resources/store.py::prune_versions`）。"""
    db = Database(dsn, name="dfc-test-wref-prune", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            return int(await resource_store.prune_versions(conn, resource_id, keep=keep))
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, f"账号不存在：{account}"
    return str(rows[0]["id"])


async def _seed_workspace(
    dsn: str,
    name: str,
    direction: str,
    *,
    with_category: bool = True,
    category_name: str = "默认分类",
) -> dict:
    """直插一个指定方向的空间（可带一条业务分类）。

    `dfc_workspace.direction` 的 CHECK 只接受八个具体方向（没有 general），
    而资产表 `category_id` 是 NOT NULL + 复合外键，所以凡是要往里直插资产的场景，
    都必须先给这个空间建一条分类。
    """
    assert direction in DIRECTIONS, f"非法方向：{direction}"
    workspace_id = f"ws_{uuid.uuid4().hex[:12]}"
    owner = await _user_id(dsn, support.ADMIN_ACCOUNT)
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " direction, module_type) VALUES (%s, %s, 'active', 1, %s, now(), %s, 'business')",
        (workspace_id, name, owner, direction),
    )
    category_id = None
    if with_category:
        category_id = f"ct_{uuid.uuid4().hex[:12]}"
        await _execute(
            dsn,
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
            " created_by, created_at) VALUES (%s, %s, %s, false, 1, %s, now())",
            (category_id, workspace_id, category_name, owner),
        )
    return {
        "id": workspace_id,
        "name": name,
        "direction": direction,
        "status": "active",
        "revision": 1,
        "etag": '"workspace-1"',
        "category_id": category_id,
    }


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    workspace_id: str,
    category_id: str,
    owner: str = "admin",
    draft_revision: int = 1,
) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " workspace_id, category_id, created_at, updated_at)"
        " VALUES (%s, %s, 'v1', %s, 'draft', %s, '引用源模型', %s, %s, %s, %s)",
        (model_id, f"引用模型-{model_id}", draft_revision, owner, workspace_id, category_id,
         stamp, stamp),
    )
    return model_id


async def _seed_model_version(
    dsn: str, model_id: str, version: str, *, workspace_id: str, status: str = "published"
) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at,"
        " workspace_id) VALUES (%s, %s, %s, %s, '引用版本', %s, %s)",
        (model_id, version, status, await _user_id(dsn, support.ADMIN_ACCOUNT), stamp,
         workspace_id),
    )
    return version


async def _seed_flow(
    dsn: str,
    flow_id: str,
    *,
    workspace_id: str,
    category_id: str,
    model_ref: str | None = None,
    owner: str = "admin",
) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
        " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'draft', NULL, 1, NULL, 30, 30, 5, %s, %s, %s, %s, %s)",
        (flow_id, f"闭包流程-{flow_id}", owner, stamp, stamp, workspace_id, category_id),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, topic_out,"
        " read_json, write_json, descr, x, y, w, h)"
        " VALUES (%s, 's1', '步骤一', 'transform', %s, NULL, NULL, NULL, NULL, 10, 10, 120, 60)",
        (flow_id, model_ref),
    )
    return flow_id


async def _seed_resource(
    dsn: str, resource_id: str, *, workspace_id: str, category_id: str, owner: str | None = None
) -> str:
    # `dfc_resource.created_by` 有 FK -> dfc_user(id)，直插账号名 'admin' 会撞
    # `dfc_resource_created_by_fkey`；这里解析成真实用户 id。
    stamp = timeutil.fmt()
    if owner is None:
        owner = await _user_id(dsn, support.ADMIN_ACCOUNT)
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, source_kind, source_ds_id, source_revision,"
        " created_by, created_at, workspace_id, category_id, revision, source_config)"
        " VALUES (%s, %s, 'manual', NULL, NULL, %s, %s, %s, %s, 1, '{}'::jsonb)",
        (resource_id, f"资源-{resource_id}", owner, stamp, workspace_id, category_id),
    )
    return resource_id


async def _seed_resource_version(
    dsn: str, resource_id: str, version_id: str, version_no: int
) -> str:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_at)"
        " VALUES (%s, %s, %s, %s, 'x', 0, 0, '[]'::jsonb, %s)",
        (version_id, resource_id, version_no, b"", stamp),
    )
    return version_id


def _key() -> str:
    """每次写请求用一把新的幂等键（UUIDv4，契约 §5.3）。"""
    return str(uuid.uuid4())


def _write_headers(if_match: str | None = None) -> dict[str, str]:
    headers = {"Idempotency-Key": _key()}
    if if_match is not None:
        headers["If-Match"] = if_match
    return headers


async def _create_workspace(
    api: support.Api,
    token: str,
    name: str,
    *,
    direction: str,
    members: list[Any] | None = None,
) -> dict:
    """建一个指定方向的空间。

    direction 必填：契约 `docs/design/接口契约.md:1587` 要求 POST 必须给八个具体方向之一，
    省略与 general 都回 400 `workspace.direction_invalid`（D-228 第 ② 条）。
    """
    body: dict[str, Any] = {"name": name, "direction": direction}
    if members:
        body["members"] = members
    resp = await api.post(
        "/workspaces", token=token, headers={"Idempotency-Key": _key()}, body=body
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    # 创建者会自动入册（`space.py::create_workspace`，同一事务），因此
    # `member_count` 至少为 1、成员集合版本从 2 起；这里是「空空间」造数，
    # 建完就把创建者移出，免得永久删除时先被 `workspace.not_empty` 拦住。
    await _remove_creator(api, token, resp.data["id"])
    return resp.data


async def _remove_creator(api: support.Api, token: str, workspace_id: str) -> dict:
    """把自动入册的创建者移出，制造一个「没有成员」的空空间。

    成员变更要现读 `member_etag` 与权限版本（PUT 会同时 bump 两者），
    并且 `module_actions` 必填（移除时给空字典）。
    """
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    creator = str(detail.data["created_by"])
    resp = await api.put(
        f"/workspaces/{workspace_id}/members/{creator}",
        token=token,
        headers={
            "Idempotency-Key": _key(),
            "If-Match": detail.data["member_etag"],
        },
        body={
            "status": "removed",
            "module_actions": {},
            "expected_permission_revision": int(detail.data["permission_revision"]),
        },
    )
    assert resp.status == 200, resp.raw
    return resp.data


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    """CAS 用的权限版本必须现读（每次空间/成员/权限变更都会 bump）。"""
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _archive(api: support.Api, token: str, workspace_id: str, etag: str) -> dict:
    resp = await api.put(
        f"/workspaces/{workspace_id}",
        token=token,
        headers=_write_headers(etag),
        body={
            "status": "archived",
            "expected_permission_revision": await _permission_revision(api, token, workspace_id),
        },
    )
    assert resp.status == 200, resp.raw
    return resp.data


async def _add_member(
    api: support.Api,
    token: str,
    workspace_id: str,
    user_id: str,
    module_actions: dict[str, list[str]],
) -> dict:
    """成员变更必须显式给 `module_actions`（契约 `:1575`，缺项 400 bad_param）。"""
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    resp = await api.put(
        f"/workspaces/{workspace_id}/members/{user_id}",
        token=token,
        headers=_write_headers(detail.data["member_etag"]),
        body={
            "status": "active",
            "module_actions": module_actions,
            "expected_permission_revision": await _permission_revision(api, token, workspace_id),
        },
    )
    assert resp.status == 200, resp.raw
    return resp.data


async def _create_reference(
    api: support.Api,
    token: str,
    target_workspace_id: str,
    *,
    source_workspace_id: str,
    source_asset_kind: str,
    source_asset_id: str,
    source_version_id: str,
    target_module: str,
    idempotency_key: str | None = None,
):
    body = {
        "source_workspace_id": source_workspace_id,
        "source_asset_kind": source_asset_kind,
        "source_asset_id": source_asset_id,
        "source_version_id": source_version_id,
        "target_module": target_module,
    }
    headers = {"Idempotency-Key": idempotency_key or _key()}
    return await api.post(
        f"/workspaces/{target_workspace_id}/references", token=token, headers=headers, body=body
    )


# --------------------------------------------------------------------------- #
# 场景一：业务分类（classify 的替代能力）+ 方向
# --------------------------------------------------------------------------- #
async def _scenario_classify(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    # 负例：省略 direction 不再默认 general，必须 400（契约 `:1587`，D-228 第 ② 条）
    anon = await api.post(
        "/workspaces",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "空间归类甲"},
    )
    assert anon.status == 400, anon.raw
    assert anon.err == "workspace.direction_invalid", anon.raw
    assert anon.code == 400, anon.raw

    # 负例：显式 general 同样 400（新建空间不能直接归为通用方向）
    generic = await api.post(
        "/workspaces",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "空间归类甲", "direction": "general"},
    )
    assert generic.status == 400 and generic.err == "workspace.direction_invalid", generic.raw

    workspace = await _create_workspace(api, admin, "空间归类甲", direction="model")
    workspace_id = workspace["id"]
    assert workspace["direction"] == "model", workspace
    assert workspace["etag"] == '"workspace-1"', workspace

    # 老的 classify 接口已删除：命中 `/api/v1/.*` 兜底 → 404 route_not_found
    # （架构 `:2594`「移除 general/classify API 和动作」）
    gone = await api.post(
        f"/workspaces/{workspace_id}/classify",
        token=admin,
        headers=_write_headers('"workspace-1"'),
        body={"direction": "flow"},
    )
    assert gone.status == 404, gone.raw
    assert gone.err == "common.route_not_found", gone.raw

    # 替代能力一：建业务分类（201 + etag `"category-1"`）
    created = await api.post(
        f"/workspaces/{workspace_id}/categories",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "模型分类"},
    )
    assert created.status == 201, created.raw
    assert CATEGORY_KEYS <= set(created.data), created.data
    assert created.data["workspace_id"] == workspace_id, created.data
    assert created.data["name"] == "模型分类" and created.data["shared"] is False, created.data
    assert created.data["revision"] == 1 and created.data["etag"] == '"category-1"', created.data
    category_id = created.data["id"]

    # 同空间重名 → 409（ERR_SPEC `category.name_taken`）
    dup = await api.post(
        f"/workspaces/{workspace_id}/categories",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "模型分类"},
    )
    assert dup.status == 409 and dup.err == "category.name_taken", dup.raw

    # shared 只在 operator/model 方向开放（本空间是 model → 允许）
    shared = await api.post(
        f"/workspaces/{workspace_id}/categories",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "共享分类", "shared": True},
    )
    assert shared.status == 201, shared.raw
    assert shared.data["shared"] is True, shared.data

    # 列表：{items,total,page,size,revision}，每项同上
    listed = await api.get(f"/workspaces/{workspace_id}/categories", token=admin)
    assert listed.status == 200, listed.raw
    assert {"items", "total", "page", "size", "revision"} <= set(listed.data), listed.data
    assert listed.data["total"] == 2, listed.data
    assert CATEGORY_KEYS <= set(listed.data["items"][0]), listed.data["items"][0]

    # If-Match 必需（共用合同）；缺了是 428，不是 400
    no_match = await api.put(
        f"/workspaces/{workspace_id}/categories/{category_id}",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "模型分类二"},
    )
    assert no_match.status == 428 and no_match.err == "common.precondition_required", no_match.raw

    # 版本不符 → 409 workspace.version_conflict（CAS）
    stale = await api.put(
        f"/workspaces/{workspace_id}/categories/{category_id}",
        token=admin,
        headers=_write_headers('"category-9"'),
        body={"name": "模型分类二"},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "common.version_conflict", stale.raw

    renamed = await api.put(
        f"/workspaces/{workspace_id}/categories/{category_id}",
        token=admin,
        headers=_write_headers('"category-1"'),
        body={"name": "模型分类二"},
    )
    assert renamed.status == 200, renamed.raw
    assert renamed.data["revision"] == 2 and renamed.data["etag"] == '"category-2"', renamed.data

    # 分类是权限边界之外的标签：建/改名要 `category.manage`，普通成员没有就 403
    await api.create_user(admin, "wref_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("wref_normal", "Normal#2026aa")
    normal_id = await _user_id(dsn, "wref_normal")
    await _add_member(api, admin, workspace_id, normal_id, {"model": ["read"]})
    denied = await api.post(
        f"/workspaces/{workspace_id}/categories",
        token=normal,
        headers={"Idempotency-Key": _key()},
        body={"name": "无权分类"},
    )
    assert denied.status == 403 and denied.err == "auth.forbidden", denied.raw
    assert denied.data["module_id"] == "model", denied.data
    assert denied.data["action"] == "category.manage", denied.data

    # 分类下还有资产就不能删（409，data.blockers 指出哪张表几个）
    await _seed_model(
        dsn, "mdl_cat_busy", workspace_id=workspace_id, category_id=category_id
    )
    busy = await api.delete(
        f"/workspaces/{workspace_id}/categories/{category_id}",
        token=admin,
        headers=_write_headers('"category-2"'),
    )
    assert busy.status == 409 and busy.err == "category.not_empty", busy.raw
    assert busy.data["blockers"].get("dfc_model") == 1, busy.data

    # 空分类可以硬删（不做「挪到默认分类」的兜底）
    empty = await api.delete(
        f"/workspaces/{workspace_id}/categories/{shared.data['id']}",
        token=admin,
        headers=_write_headers('"category-1"'),
    )
    assert empty.status == 200, empty.raw
    assert empty.data == {
        "id": shared.data["id"],
        "workspace_id": workspace_id,
        "deleted": True,
    }, empty.data

    # 方向建好之后不可变更：PUT 改方向 → 409（同值回传幂等，不再是「只能改一次」的归类）
    put_direction = await api.put(
        f"/workspaces/{workspace_id}",
        token=admin,
        headers=_write_headers('"workspace-1"'),
        body={
            "direction": "flow",
            "expected_permission_revision": await _permission_revision(api, admin, workspace_id),
        },
    )
    assert put_direction.status == 409, put_direction.raw
    assert put_direction.err == "workspace.direction_immutable", put_direction.raw
    assert "只能改一次" in (put_direction.message or ""), put_direction.raw

    # 列表按方向过滤；非法方向 400；省略方向 = 不限方向（契约 `:1586`）
    filtered = await api.get("/workspaces?direction=model", token=admin)
    assert filtered.status == 200, filtered.raw
    assert workspace_id in {item["id"] for item in filtered.data["items"]}, filtered.data
    assert all(item["direction"] == "model" for item in filtered.data["items"]), filtered.data
    assert "direction" in filtered.data["items"][0], filtered.data

    bad_filter = await api.get("/workspaces?direction=backoffice", token=admin)
    assert bad_filter.status == 400 and bad_filter.err == "workspace.direction_invalid", (
        bad_filter.raw
    )
    # 错误消息把八个方向都列出来，前端据此渲染筛选项
    for direction in DIRECTIONS:
        assert direction in (bad_filter.message or ""), bad_filter.raw

    all_listed = await api.get("/workspaces", token=admin)
    assert all_listed.status == 200, all_listed.raw
    directions = {item["direction"] for item in all_listed.data["items"]}
    assert {"datasource", "model"} <= directions, all_listed.data
    assert support.TEST_WORKSPACE_ID in {item["id"] for item in all_listed.data["items"]}, (
        all_listed.data
    )


# --------------------------------------------------------------------------- #
# 场景二：建立引用 + 列出
# --------------------------------------------------------------------------- #
async def _scenario_reference_create(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "空间源甲", "model")
    consumer = await _create_workspace(api, admin, "空间用甲", direction="model")
    consumer_id = consumer["id"]
    await _seed_model(
        dsn, "mdl_ref_a", workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_ref_a", "v1", workspace_id=source["id"])
    await _seed_model(
        dsn,
        "mdl_ref_elsewhere",
        workspace_id=support.TEST_WORKSPACE_ID,
        category_id=support.TEST_CATEGORY_ID,
    )

    body = {
        "source_workspace_id": source["id"],
        "source_asset_kind": "model",
        "source_asset_id": "mdl_ref_a",
        "source_version_id": "v1",
        "target_module": "model",
    }
    created = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert created.status == 201, created.raw
    # 白名单收紧（契约 `:1613`）：键集**恰好**相等——内部记账列一个都不出站
    assert set(created.data) == REFERENCE_CREATED_KEYS, created.data
    assert created.data["target_workspace_id"] == consumer_id, created.data
    assert created.data["source_workspace_id"] == source["id"], created.data
    assert created.data["revision"] == 1, created.data
    assert created.data["state"] == "active", created.data
    assert "admission" not in created.data, created.data
    assert "source_contract_hash" not in created.data, created.data
    reference_id = created.data["reference_id"]

    # 同一组自然键再提交一次：返回既有行（幂等），不产生第二行
    replay = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert replay.status == 200, replay.raw
    assert replay.data["reference_id"] == reference_id, replay.data

    rows = await _fetch_all(
        dsn,
        "SELECT state, revision, created_by, admission, source_contract_hash"
        " FROM dfc_workspace_reference WHERE id = %s",
        (reference_id,),
    )
    assert len(rows) == 1 and rows[0]["state"] == "active", rows
    assert rows[0]["revision"] == 1 and rows[0]["created_by"] == await _user_id(dsn, "admin"), rows
    # 「不出站」不等于「不记账」：准入来源与合约摘要照旧落库（撤销/复验要用）
    assert rows[0]["admission"] == "super", rows
    assert len(str(rows[0]["source_contract_hash"] or "")) == 64, rows

    listed = await api.get(f"/workspaces/{consumer_id}/references", token=admin)
    assert listed.status == 200, listed.raw
    assert {"items", "total", "page", "size"} <= set(listed.data), listed.data
    assert listed.data["total"] == 1, listed.data
    item = listed.data["items"][0]
    assert REFERENCE_KEYS == set(item), item
    assert item["state"] == "active" and item["reference_id"] == reference_id, item

    # 目标模块必填，且只能是 model|flow（只读引用的挂载点）
    no_module = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={key: value for key, value in body.items() if key != "target_module"},
    )
    assert no_module.status == 400 and no_module.err == "common.bad_param", no_module.raw

    bad_module = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={**body, "target_module": "datasource"},
    )
    assert bad_module.status == 400 and bad_module.err == "common.bad_param", bad_module.raw

    # 版本必须是已发布且存在的那种：未发布 / 不存在都 404
    await _seed_model_version(dsn, "mdl_ref_a", "v2", workspace_id=source["id"], status="draft")
    draft = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={**body, "source_version_id": "v2"},
    )
    assert draft.status == 404 and draft.err == "model.version_not_found", draft.raw
    missing = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={**body, "source_version_id": "v9"},
    )
    assert missing.status == 404 and missing.err == "model.version_not_found", missing.raw

    # 资产不属于声明的源空间 → 该资产类型的既有 404（不泄露它到底在哪个空间）
    elsewhere = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={**body, "source_asset_id": "mdl_ref_elsewhere"},
    )
    assert elsewhere.status == 404 and elsewhere.err == "model.not_found", elsewhere.raw

    # 不支持的类型：400，不是 500
    bad_kind = await api.post(
        f"/workspaces/{consumer_id}/references",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={**body, "source_asset_kind": "pipeline"},
    )
    assert bad_kind.status == 400 and bad_kind.err == "common.bad_param", bad_kind.raw

    # 非成员既看不到空间也看不到引用：统一 404（不泄露存在性）
    await api.create_user(admin, "wref_outsider", role="normal", password="Normal#2026aa")
    outsider = await api.login_token("wref_outsider", "Normal#2026aa")
    hidden = await api.get(f"/workspaces/{consumer_id}/references", token=outsider)
    assert hidden.status == 404 and hidden.err == "workspace.not_found", hidden.raw

    # 成员可见，但只看得到 active（撤销项只给 super/auditor）
    normal_id = await _user_id(dsn, "wref_outsider")
    await _add_member(api, admin, consumer_id, normal_id, {"model": ["read"]})
    member_view = await api.get(f"/workspaces/{consumer_id}/references", token=outsider)
    assert member_view.status == 200, member_view.raw
    assert [one["reference_id"] for one in member_view.data["items"]] == [reference_id], (
        member_view.data
    )


# --------------------------------------------------------------------------- #
# 场景三：引用的方向口径——target_module 必须与目标空间方向一致
# --------------------------------------------------------------------------- #
async def _scenario_reference_direction(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "空间源乙", "model")
    consumer = await _create_workspace(api, admin, "空间用乙", direction="model")
    await _seed_model(
        dsn, "mdl_ref_b", workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_ref_b", "v1", workspace_id=source["id"])

    # 两侧同方向（两个 model 空间）允许：契约 `:1588` 只要求「两空间不同」，
    # 不要求方向不同（架构 §9.9.2）
    crossed = await _create_reference(
        api,
        admin,
        consumer["id"],
        source_workspace_id=source["id"],
        source_asset_kind="model",
        source_asset_id="mdl_ref_b",
        source_version_id="v1",
        target_module="model",
    )
    assert crossed.status == 201, crossed.raw
    # 创建响应只回引用本身（`_payload(with_target=True)`），`state` 只在列表项里给；
    # 「引用处于 active」这件事由紧随其后的 GET 列表断言。
    assert crossed.data["reference_id"].startswith("wref_"), crossed.data
    assert crossed.data["revision"] == 1, crossed.data
    assert crossed.data["target_workspace_id"] == consumer["id"], crossed.data
    active_view = await api.get(
        f"/workspaces/{consumer['id']}/references", token=admin
    )
    assert active_view.status == 200, active_view.raw
    assert [(one["reference_id"], one["state"]) for one in active_view.data["items"]] == [
        (crossed.data["reference_id"], "active")
    ], active_view.data

    # 方向不符直接拒：把 model 引用写进 datasource 方向的空间 → 400 `common.bad_param`
    # （契约 `:1613`「target_module 与目标 direction 一致」；否则行落库后该空间永远
    # 无法用它做任何合法动作，属惰性违规 + 残留状态）
    peer_source = await _seed_workspace(dsn, "空间源丙", "model")
    wrong = await _create_workspace(api, admin, "空间用丙", direction="datasource")
    await _seed_model(
        dsn, "mdl_ref_c", workspace_id=peer_source["id"], category_id=peer_source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_ref_c", "v1", workspace_id=peer_source["id"])
    mismatch_target = await _create_reference(
        api,
        admin,
        wrong["id"],
        source_workspace_id=peer_source["id"],
        source_asset_kind="model",
        source_asset_id="mdl_ref_c",
        source_version_id="v1",
        target_module="model",
    )
    assert mismatch_target.status == 400, mismatch_target.raw
    assert mismatch_target.err == "common.bad_param", mismatch_target.raw
    assert "datasource" in (mismatch_target.message or ""), mismatch_target.raw
    # 并且没有留下半条引用
    wrong_view = await api.get(f"/workspaces/{wrong['id']}/references", token=admin)
    assert wrong_view.status == 200, wrong_view.raw
    assert wrong_view.data["items"] == [], wrong_view.data

    # 源空间不存在：404，且消息不泄露是否存在
    absent = await _create_reference(
        api,
        admin,
        consumer["id"],
        source_workspace_id="ws_absent_source",
        source_asset_kind="model",
        source_asset_id="mdl_ref_b",
        source_version_id="v1",
        target_module="model",
    )
    assert absent.status == 404 and absent.err == "workspace.not_found", absent.raw

    # 跨方向拦截点在「建引用」阶段（见上）；`POST /assets/move` 只调整目录、不换空间
    # （`dfc/services/workspace/space.py:1639 _assert_asset_in_workspace`：workspace_id
    # 创建后不可改，跨空间只能走 `/asset-transfers`），所以「跨方向 move → 409
    # `asset.direction_mismatch`」这条旧断言在此域已不成立；转移域的跨方向预演由
    # `tests/integration/test_transfer_direction.py` 覆盖，这里不再重复。


# --------------------------------------------------------------------------- #
# 场景四：撤销引用（墓碑，不删历史）
# --------------------------------------------------------------------------- #
async def _scenario_reference_revoke(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "空间源丁", "model")
    consumer = await _create_workspace(api, admin, "空间用丁", direction="model")
    await _seed_model(
        dsn, "mdl_ref_d", workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_ref_d", "v1", workspace_id=source["id"])

    created = await _create_reference(
        api,
        admin,
        consumer["id"],
        source_workspace_id=source["id"],
        source_asset_kind="model",
        source_asset_id="mdl_ref_d",
        source_version_id="v1",
        target_module="model",
    )
    assert created.status == 201, created.raw
    reference_id = created.data["reference_id"]
    path = f"/workspaces/{consumer['id']}/references/{reference_id}"

    no_match = await api.delete(path, token=admin, headers={"Idempotency-Key": _key()})
    assert no_match.status == 428 and no_match.err == "common.precondition_required", no_match.raw

    revoked = await api.delete(
        path, token=admin, headers=_write_headers('"workspace-reference-1"')
    )
    assert revoked.status == 200, revoked.raw
    # 契约 `:1573`：DELETE 引用回 `{reference_id,revision,state:revoked,revoked_at}` 四项。
    assert set(revoked.data) == {
        "reference_id",
        "revision",
        "state",
        "revoked_at",
    }, revoked.data
    assert revoked.data["reference_id"] == reference_id, revoked.data
    assert revoked.data["revision"] == 2, revoked.data
    assert revoked.data["state"] == "revoked", revoked.data
    assert revoked.data["revoked_at"], revoked.data

    rows = await _fetch_all(
        dsn,
        "SELECT state, revision, revoked_by, revoked_at FROM dfc_workspace_reference"
        " WHERE id = %s",
        (reference_id,),
    )
    assert rows[0]["state"] == "revoked" and rows[0]["revision"] == 2, rows
    assert rows[0]["revoked_by"] == await _user_id(dsn, "admin"), rows
    assert rows[0]["revoked_at"] is not None, rows

    # 历史行不删：重复撤销是幂等 200，版本号不变
    again = await api.delete(
        path, token=admin, headers=_write_headers('"workspace-reference-2"')
    )
    assert again.status == 200, again.raw
    assert again.data["revision"] == 2, again.data

    # super 看得到撤销项；普通成员看不到
    super_view = await api.get(f"/workspaces/{consumer['id']}/references", token=admin)
    assert super_view.status == 200, super_view.raw
    assert [one["state"] for one in super_view.data["items"]] == ["revoked"], super_view.data

    await api.create_user(admin, "wref_member_view", role="normal", password="Normal#2026aa")
    member = await api.login_token("wref_member_view", "Normal#2026aa")
    member_id = await _user_id(dsn, "wref_member_view")
    await _add_member(api, admin, consumer["id"], member_id, {"model": ["read"]})
    member_view = await api.get(f"/workspaces/{consumer['id']}/references", token=member)
    assert member_view.status == 200, member_view.raw
    assert member_view.data["items"] == [], member_view.data

    # 未知引用：ERR_SPEC 没有 workspace.reference_not_found，按 400 处理（不新造码）
    unknown = await api.delete(
        f"/workspaces/{consumer['id']}/references/wref_absent",
        token=admin,
        headers=_write_headers('"workspace-reference-1"'),
    )
    assert unknown.status == 400 and unknown.err == "common.bad_param", unknown.raw

    # 只有 super 能撤：普通成员 403
    denied = await api.delete(
        path, token=member, headers=_write_headers('"workspace-reference-2"')
    )
    assert denied.status == 403 and denied.err == "auth.forbidden", denied.raw


# --------------------------------------------------------------------------- #
# 场景五：还有 active 引用时不能删空间
# --------------------------------------------------------------------------- #
async def _scenario_delete_blocked_by_reference(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "空间源戊", "model")
    consumer = await _create_workspace(api, admin, "空间用戊", direction="model")
    await _seed_model(
        dsn, "mdl_ref_e", workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_ref_e", "v1", workspace_id=source["id"])

    created = await _create_reference(
        api,
        admin,
        consumer["id"],
        source_workspace_id=source["id"],
        source_asset_kind="model",
        source_asset_id="mdl_ref_e",
        source_version_id="v1",
        target_module="model",
    )
    assert created.status == 201, created.raw

    # 消费者空间是空的：归档后删除应当只因引用被挡
    archived = await _archive(api, admin, consumer["id"], '"workspace-1"')
    blocked = await api.delete(
        f"/workspaces/{consumer['id']}",
        token=admin,
        headers=_write_headers(archived["etag"]),
    )
    assert blocked.status == 409 and blocked.err == "workspace.reference_in_use", blocked.raw
    assert "引用" in (blocked.message or ""), blocked.raw
    for banned in ("workspace.reference_in_use", "If-Match", "revision"):
        assert banned not in (blocked.message or ""), blocked.raw

    # 撤销后就能删（同一事务里的引用检查随之放行）
    revoked = await api.delete(
        f"/workspaces/{consumer['id']}/references/{created.data['reference_id']}",
        token=admin,
        headers=_write_headers('"workspace-reference-1"'),
    )
    assert revoked.status == 200, revoked.raw
    deleted = await api.delete(
        f"/workspaces/{consumer['id']}",
        token=admin,
        headers=_write_headers(archived["etag"]),
    )
    assert deleted.status == 202, deleted.raw
    assert deleted.data["state"] == "pending", deleted.data


# --------------------------------------------------------------------------- #
# 场景六：墓碑落库
# --------------------------------------------------------------------------- #
async def _scenario_tombstone(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # 墓碑只要求空间为空：这里不带分类（分类行会撞 `_purge_blockers` 的 categories 计数）
    created = await _seed_workspace(dsn, "空间墓碑甲", "resource", with_category=False)
    workspace_id = created["id"]
    archived = await _archive(api, admin, workspace_id, created["etag"])

    deleted = await api.delete(
        f"/workspaces/{workspace_id}", token=admin, headers=_write_headers(archived["etag"])
    )
    assert deleted.status == 202, deleted.raw
    assert deleted.data["workspace_id"] == workspace_id, deleted.data
    assert deleted.data["revision"] == 3, deleted.data
    assert deleted.data["status_url"] == f"/workspaces/{workspace_id}/deletion", deleted.data

    rows = await _fetch_all(
        dsn,
        "SELECT workspace_name, state, phase, blocked_reasons, workspace_revision,"
        " deletion_operation_id, idempotency_key, requested_by, audit_event_id,"
        " audit_snapshot, requested_at, completed_at, revision"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )
    assert len(rows) == 1, rows
    row = rows[0]
    assert row["workspace_name"] == "空间墓碑甲", row
    assert row["state"] == "completed" and row["phase"] == "completed", row
    assert row["blocked_reasons"] == [], row
    assert row["workspace_revision"] == 3 and row["revision"] == 2, row
    assert deleted.data["state"] == "pending", deleted.data
    assert row["requested_at"] <= row["completed_at"], row
    assert row["deletion_operation_id"] == deleted.data["operation_id"], row
    assert row["idempotency_key"], row
    assert row["audit_event_id"], "墓碑必须留审计事件 id"
    assert row["completed_at"] is not None, row
    assert row["requested_by"] == await _user_id(dsn, "admin"), row
    snapshot = row["audit_snapshot"]
    assert snapshot["workspace_id"] == workspace_id, snapshot
    # 审计快照取空间的真实方向（没有 general 这种「未归类」状态了）
    assert snapshot["direction"] == "resource", snapshot
    assert snapshot["operation_id"] == deleted.data["operation_id"], snapshot

    # 删除状态端点仍能回报（墓碑在，就不是 404）
    status = await api.get(f"/workspaces/{workspace_id}/deletion", token=admin)
    assert status.status == 200, status.raw
    assert status.data["state"] == "completed", status.data
    assert status.data["workspace_id"] == workspace_id, status.data

    # 已删除的空间对一切新请求都不存在
    gone = await api.get(f"/workspaces/{workspace_id}", token=admin)
    assert gone.status == 404 and gone.err == "workspace.not_found", gone.raw


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_workspace_classify(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_classify)


def test_workspace_reference_create(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reference_create)


def test_workspace_reference_direction(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reference_direction)


def test_workspace_reference_revoke(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reference_revoke)


def test_workspace_delete_blocked_by_reference(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_blocked_by_reference)


def test_workspace_tombstone(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_tombstone)


# --------------------------------------------------------------------------- #
# 场景七：引用的 pin 生命周期（已迁到执行/发布侧，retention 仍保护被 pin 版本）
# --------------------------------------------------------------------------- #
async def _scenario_reference_pin(api: support.Api, dsn: str) -> None:
    """引用层不再写 pin；被 pin 的版本不会被 retention 裁剪删除。

    旧实现把「建引用」当成 `pin_kind='release'` 的 pin 写入口。delta 之后 pin 的唯一
    写入口是执行/发布侧（`dfc/services/exec/resource_update.py::_pin_members`，
    `pin_kind='execution'`），引用只存 `source_version_id` + `source_contract_hash`
    这两条不可变定位信息。所以这里验证两件仍然成立的能力：
    1. 建引用不会留下任何 pin 行（不会遮蔽版本裁剪）；
    2. `prune_versions` 对「被 pin 的版本」仍不删，释放 pin 后才裁得掉。
    """
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "空间源庚", "model")
    consumer = await _create_workspace(api, admin, "空间用庚", direction="model")
    await _seed_model(
        dsn, "mdl_pin", workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_model_version(dsn, "mdl_pin", "v1", workspace_id=source["id"])

    created = await _create_reference(
        api,
        admin,
        consumer["id"],
        source_workspace_id=source["id"],
        source_asset_kind="model",
        source_asset_id="mdl_pin",
        source_version_id="v1",
        target_module="model",
    )
    assert created.status == 201, created.raw
    reference_id = created.data["reference_id"]

    # 引用不写 pin：holder 是引用 id 的行一条都没有
    pins = await _fetch_all(
        dsn,
        "SELECT resource_id, version_id, pin_kind, holder_id"
        " FROM dfc_resource_version_pin WHERE holder_id = %s",
        (reference_id,),
    )
    assert pins == [], pins

    # retention：两个版本、当前指向新版，无 pin 时旧版会被裁掉
    room = await _seed_workspace(dsn, "空间资源庚", "resource")
    await _seed_resource(
        dsn, "res_pin", workspace_id=room["id"], category_id=room["category_id"]
    )
    await _seed_resource_version(dsn, "res_pin", "rv_old", 1)
    await _seed_resource_version(dsn, "res_pin", "rv_new", 2)
    await _execute(dsn, "UPDATE dfc_resource SET current_version_id = 'rv_new' WHERE id = 'res_pin'")
    assert await _prune(dsn, "res_pin", keep=1) == 1, "无 pin 时旧版应当被裁掉"
    left = await _fetch_all(
        dsn, "SELECT id FROM dfc_resource_version WHERE resource_id = 'res_pin' ORDER BY id"
    )
    assert [row["id"] for row in left] == ["rv_new"], left

    # 同一份旧版被 pin（发布/执行侧会这么钉）之后，裁剪必须跳过它
    await _seed_resource_version(dsn, "res_pin", "rv_old", 1)
    await _execute(
        dsn,
        "INSERT INTO dfc_resource_version_pin (resource_id, version_id, pin_kind, holder_id)"
        " VALUES ('res_pin', 'rv_old', 'release', 'rel_pin_1')",
    )
    assert await _prune(dsn, "res_pin", keep=1) == 0, "被 pin 的版本不能被裁掉"
    pinned_left = await _fetch_all(
        dsn, "SELECT id FROM dfc_resource_version WHERE resource_id = 'res_pin' ORDER BY id"
    )
    assert [row["id"] for row in pinned_left] == ["rv_new", "rv_old"], pinned_left

    # 释放 pin 之后又能裁了（pin 是唯一保护，不是永久保留）
    await _execute(
        dsn,
        "DELETE FROM dfc_resource_version_pin"
        " WHERE resource_id = 'res_pin' AND version_id = 'rv_old'",
    )
    assert await _prune(dsn, "res_pin", keep=1) == 1, "pin 释放后旧版应当可裁"
    freed_left = await _fetch_all(
        dsn, "SELECT id FROM dfc_resource_version WHERE resource_id = 'res_pin' ORDER BY id"
    )
    assert [row["id"] for row in freed_left] == ["rv_new"], freed_left


# --------------------------------------------------------------------------- #
# 场景八：依赖闭包（原 classify 的校验，已迁到资产转移预演）
# --------------------------------------------------------------------------- #
async def _scenario_classify_closure(api: support.Api, dsn: str) -> None:
    """空间里只有一条 flow，但它依赖的 model 缺失：转移预演要 409。

    原 classify 会「递归看依赖闭包」才允许改方向；方向已不可变，这条校验现在由
    `POST /api/v1/asset-transfers/validate` 承担（`transfer.dependency_conflict`）。

    把依赖补进源空间后闭包成立，但 flow 的闭包按设计必然含 model / datasource，
    而 flow 方向只装 flow 类资产（`scope.DIRECTION_ASSET_KINDS`），所以预演仍拒——
    这次是 `workspace.direction_incompatible`（契约 `:1600`：不能靠依赖闭包把跨
    方向资产复制入同一目标空间）。拒绝 data 指向被闭包带进来的 model，正好证明闭包
    已经展开成功（实现先 `_collect_closure` 再 `_assert_direction_compatible`，
    `transfer.py:497-498`）。
    """
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    room = await _seed_workspace(dsn, "空间闭包", "flow")
    target = await _create_workspace(
        api,
        admin,
        "空间闭包目标",
        direction="flow",
        members=[{"user_id": admin_id, "module_actions": {"flow": ["read"]}}],
    )
    target_category = await api.post(
        f"/workspaces/{target['id']}/categories",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": "目标分类"},
    )
    assert target_category.status == 201, target_category.raw
    # `_create_workspace` 会把创建者移出（造空空间用），但资产转移要求
    # `target_owner_id` 是目标空间的启用成员，所以这里把 admin 加回去。
    await _add_member(api, admin, target["id"], admin_id, {"flow": ["read"]})

    # flow 步骤引用 mdl_outside@v1，但这个模型根本不在源空间里
    await _seed_flow(
        dsn,
        "flw_closure",
        workspace_id=room["id"],
        category_id=room["category_id"],
        model_ref="mdl_outside@v1",
    )

    payload = {
        "mode": "copy_new_ids",
        "source_workspace_id": room["id"],
        "target_workspace_id": target["id"],
        "target_owner_id": admin_id,
        "target_category_id": target_category.data["id"],
        "assets": [{"kind": "flow", "id": "flw_closure", "expected_revision": 1}],
        "expected_permission_revision": await _permission_revision(api, admin, target["id"]),
    }
    blocked = await api.post("/asset-transfers/validate", token=admin, body=payload)
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "transfer.dependency_conflict", blocked.raw
    assert blocked.data["kind"] == "model" and blocked.data["id"] == "mdl_outside", blocked.data

    # 把依赖补进同一个源空间：闭包成立，但 flow 方向装不下 model，预演按契约拒
    await _seed_model(
        dsn, "mdl_outside", workspace_id=room["id"], category_id=room["category_id"]
    )
    rejected = await api.post("/asset-transfers/validate", token=admin, body=payload)
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "workspace.direction_incompatible", rejected.raw
    assert rejected.data == {
        "kind": "model",
        "id": "mdl_outside",
        "target_direction": "flow",
    }, rejected.data


def test_workspace_reference_pin_lifecycle(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reference_pin)


def test_workspace_classify_checks_dependency_closure(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_classify_closure)