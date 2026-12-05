"""§9.9.3 跨空间转移 / 责任移交 / 离职移交 —— 集成测试（真实 HTTP + 真实 PG）。

覆盖：
- `POST /asset-transfers/validate`：成功形状 + `transfer.invalid_mode` /
  `transfer.owner_ineligible` / `transfer.dependency_conflict` / `transfer.plan_stale`
- `POST /asset-transfers`：201 形状、源资产不变、依赖 ID 重映射、幂等重放、
  同计划二次执行 `transfer.plan_stale`
- `POST /workspaces/{wid}/ownership-transfers`：责任移交与 `transfer.owner_ineligible`
- `GET|POST /users/{uid}/offboarding`：待处置闭包、计划不完整 `offboarding.incomplete`、
  计划过期 `offboarding.plan_stale`、
  同事务完成离职并禁用账号
- `workspace.busy`：未解决的 planned 转移阻止空间归档（§9.9.2）
- 非 super 一律 403（§9.9.1 `S` = 权限 full **且** 内置 super 的联合断言）

`dfc/web/routes.py` 由 `ext` 包的 pkgutil 自动发现挂载；这里仍按既有域测试的写法把
本域 `ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等去重），以便单独跑本文件时也稳定。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import assets_transfer as transfer_handlers

DOMAIN_ROUTES = list(transfer_handlers.ROUTES)

VALIDATE_KEYS = {
    "ok",
    "mode",
    "plan_hash",
    "source_assets",
    "dependencies",
    "target_owner_id",
    "checks",
    "permission_revision",
}
CHECKS_KEYS = {
    "mode",
    "source_workspace_id",
    "target_workspace_id",
    "source_workspace_active",
    "target_workspace_active",
    "workspaces_distinct",
    "target_owner_id",
    "target_owner_enabled",
    "target_owner_member",
    "target_category_id",
    "closure_size",
    "closure_limit",
    "credential_copied",
    "file_content_distributed",
    "customer_source_read",
}
APPLY_KEYS = {"mode", "copied", "id_map", "source_unchanged", "permission_revision"}
COPIED_KEYS = {
    "kind",
    "source_id",
    "target_id",
    "target_workspace_id",
    "category_id",
    "draft_revision",
}
OWNERSHIP_KEYS = {"transferred", "permission_revision"}
OFFBOARDING_GET_KEYS = {
    "user_id",
    "revision",
    "permission_revision",
    "asset_set_hash",
    "assets",
    "active_intents",
    "blocked_unknown",
    "workspaces",
}
OFFBOARDING_ASSET_KEYS = {"kind", "id", "workspace_id", "revision"}
OFFBOARDING_POST_KEYS = {
    "user_id",
    "status",
    "transferred",
    "removed_memberships",
    "permission_revision",
    "sessions_revoked",
    "paused_schedule_ids",
    "active_execution_ids",
}


# --------------------------------------------------------------------------- #
# 布线 / 造数
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-xfer-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-xfer-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()):
    rows = await _fetch_all(dsn, sql, params)
    assert rows, f"没有查到期望的行：{sql}"
    return rows[0]


async def _user_id(dsn: str, account: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    return str(row["id"])


async def _workspace_of(dsn: str, table: str, asset_id: str) -> str:
    row = await _fetch_one(dsn, f"SELECT workspace_id FROM {table} WHERE id = %s", (asset_id,))
    return str(row["workspace_id"])


def _key() -> str:
    """每次写请求用一把新的幂等键（UUIDv4，契约 §5.3）。"""
    return str(uuid.uuid4())


def _category_of(workspace_id: str) -> str:
    """空间的分类 id。

    `dfc_asset_classification.id` 是全局主键（`delta.sql:32-45`），而分类是空间内
    资源（`classification.py:176` 用 `new_id("ct_")` 生成）：不同空间不能共用同一个
    `cat_test`，否则第二个空间插分类行会撞主键。夹具预置的 `ws_test` 用它自己的
    `cat_test`，其余空间按空间 id 派生。
    """
    if workspace_id == support.TEST_WORKSPACE_ID:
        return support.TEST_CATEGORY_ID
    return f"cat_{workspace_id}"


async def _seed_category(dsn: str, workspace_id: str) -> str:
    """给空间补一条业务分类行。

    资产头的 `category_id` 非空，且外键是 `(workspace_id, category_id)` →
    `dfc_asset_classification(workspace_id, id)`：目标空间没有分类行时，既不能造
    资产，也不能作为转移目标（`category.not_found`）。
    """
    category_id = _category_of(workspace_id)
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, false, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (category_id, workspace_id, support.TEST_CATEGORY_NAME),
    )
    return category_id


async def _create_workspace(
    api: support.Api,
    dsn: str,
    token: str,
    name: str,
    *,
    direction: str,
    members: list[str] | None = None,
) -> dict:
    """建空间：direction 必填（契约 `:1587`，D-228 第 ② 条）。

    建完立刻补一条分类：资产头的 `category_id` 与空间同名复合外键，新空间必须有自己的行。
    外键要求分类与资产同空间。
    """
    body: dict[str, Any] = {"name": name, "remark": "", "direction": direction}
    if members:
        body["members"] = list(members)
    resp = await api.post(
        "/workspaces", token=token, headers={"Idempotency-Key": _key()}, body=body
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    await _seed_category(dsn, resp.data["id"])
    return resp.data


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    """CAS 用的权限版本必须现读（每次空间/成员/权限变更都会 bump）。"""
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _seed_datasource(
    dsn: str,
    ds_id: str,
    *,
    workspace_id: str,
    created_by: str,
    category_id: str | None = None,
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader',"
        " 'connected', 1, %s, %s, 'sql', '{}'::jsonb, %s, %s, 1, %s)",
        (
            ds_id,
            f"转移源-{ds_id}",
            stamp,
            stamp,
            created_by,
            workspace_id,
            category_id or _category_of(workspace_id),
        ),
    )
    return ds_id


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    workspace_id: str,
    owner: str,
    draft_revision: int = 1,
    category_id: str | None = None,
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v1', %s, 'draft', %s, '转移模型', %s, %s, %s, %s)",
        (
            model_id,
            f"转移模型-{model_id}",
            draft_revision,
            owner,
            stamp,
            stamp,
            workspace_id,
            category_id or _category_of(workspace_id),
        ),
    )
    return model_id


async def _seed_flow(
    dsn: str,
    flow_id: str,
    *,
    workspace_id: str,
    owner: str,
    steps: list[dict[str, Any]],
    category_id: str | None = None,
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
        " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'draft', NULL, 1, NULL, 30, 30, 5, %s, %s, %s, %s, %s)",
        (
            flow_id,
            f"转移流程-{flow_id}",
            owner,
            stamp,
            stamp,
            workspace_id,
            category_id or _category_of(workspace_id),
        ),
    )
    for step in steps:
        await _execute(
            dsn,
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, topic_out,"
            " read_json, write_json, descr, x, y, w, h)"
            " VALUES (%s, %s, %s, %s, %s, NULL, %s, %s, NULL, 10, 10, 120, 60)",
            (
                flow_id,
                step["step_id"],
                step.get("name") or step["step_id"],
                step["kind"],
                step.get("model_ref"),
                step.get("read_json"),
                step.get("write_json"),
            ),
        )
    return flow_id


async def _seed_file_input(
    dsn: str,
    file_id: str,
    *,
    ds_id: str,
    workspace_id: str,
    owner: str,
    category_id: str | None = None,
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_file_input (id, ds_id, owner, filename, state, byte_size, sha256,"
        " format, compression, parse_options, storage_ref, generation, rev, created_at,"
        " updated_at, workspace_id, revision, category_id)"
        " VALUES (%s, %s, %s, %s, 'uploaded', 128, %s, 'csv', 'none', '{}'::jsonb,"
        " %s, 0, 0, now(), now(), %s, 1, %s)",
        (
            file_id,
            ds_id,
            owner,
            f"{file_id}.csv",
            "a" * 64,
            f"mem://{file_id}",
            workspace_id,
            category_id or _category_of(workspace_id),
        ),
    )
    return file_id


async def _create_user(api: support.Api, token: str, account: str, password: str) -> str:
    resp = await api.create_user(token, account, role="normal", password=password)
    assert resp.status == 201, f"建账号失败：{resp.status} {resp.raw}"
    # 显式给口令时响应就是账号对象；未给口令才包一层 user/initial_password
    payload = resp.data["user"] if "user" in resp.data else resp.data
    return str(payload["id"])


# --------------------------------------------------------------------------- #
# 场景一：validate + apply + 幂等重放
# --------------------------------------------------------------------------- #
async def _scenario_validate_and_apply(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    # 契约 §9.9.2：所有待复制资产与依赖闭包都必须与目标 direction 兼容。
    # model 无依赖，是唯一能构造成「合法整闭包复制」的形态；源/目标同为 model 方向。
    source = await _create_workspace(api, dsn, admin, "转移源空间", direction="model", members=[admin_id])
    target = await _create_workspace(api, dsn, admin, "转移目标空间", direction="model", members=[admin_id])
    source_id, target_id = source["id"], target["id"]

    model_id = await _seed_model(
        dsn, "mdl_xfer_src", workspace_id=source_id, owner=support.ADMIN_ACCOUNT
    )

    permission = await _permission_revision(api, admin, source_id)
    body = {
        "mode": "copy_new_ids",
        "source_workspace_id": source_id,
        "target_workspace_id": target_id,
        "target_owner_id": admin_id,
        "target_category_id": _category_of(target_id),
        "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
        "expected_permission_revision": permission,
    }

    validated = await api.post("/asset-transfers/validate", token=admin, body=body)
    assert validated.status == 200, validated.raw
    assert set(validated.data) == VALIDATE_KEYS, validated.data
    assert validated.data["ok"] is True, validated.data
    assert validated.data["mode"] == "copy_new_ids", validated.data
    assert validated.data["target_owner_id"] == admin_id, validated.data
    plan_hash = validated.data["plan_hash"]
    assert isinstance(plan_hash, str) and len(plan_hash) == 64, plan_hash

    source_assets = {(item["kind"], item["id"]) for item in validated.data["source_assets"]}
    assert source_assets == {("model", model_id)}, source_assets

    # model 没有依赖：闭包就是它自己
    dependencies = {(item["kind"], item["id"]) for item in validated.data["dependencies"]}
    assert dependencies == set(), dependencies

    checks = validated.data["checks"]
    assert set(checks) == CHECKS_KEYS, checks
    assert checks["closure_size"] == 1, checks
    assert checks["closure_limit"] == 200, checks
    assert checks["workspaces_distinct"] is True, checks
    assert checks["target_owner_enabled"] is True and checks["target_owner_member"] is True, checks
    # 契约明令：不读客户源、不复制凭据、FILE 内容不隐式分发
    assert checks["customer_source_read"] is False, checks
    assert checks["credential_copied"] is False, checks
    assert checks["file_content_distributed"] is False, checks

    # validate 不落库
    transfers_before = await _fetch_all(
        dsn, "SELECT id FROM dfc_asset_transfer WHERE workspace_id_from = %s", (source_id,)
    )
    assert transfers_before == [], transfers_before

    apply_body = dict(body)
    apply_body["plan_hash"] = plan_hash
    headers = {"Idempotency-Key": _key()}
    applied = await api.post("/asset-transfers", token=admin, headers=headers, body=apply_body)
    assert applied.status == 201, applied.raw
    assert set(applied.data) == APPLY_KEYS, applied.data
    assert applied.data["mode"] == "copy_new_ids", applied.data
    assert applied.data["source_unchanged"] is True, applied.data
    assert isinstance(applied.data["permission_revision"], int), applied.data

    copied = {item["kind"]: item for item in applied.data["copied"]}
    assert set(copied) == {"model"}, copied
    for kind, item in copied.items():
        assert set(item) == COPIED_KEYS, item
        assert item["target_workspace_id"] == target_id, item
        assert item["draft_revision"] == 1, item
        assert item["category_id"] == _category_of(target_id), item
        assert item["target_id"] != item["source_id"], item

    id_map = applied.data["id_map"]
    assert set(id_map) == {f"model:{model_id}"}, id_map

    # 源资产原地不动（契约：源及历史/pins/执行不变）
    assert await _workspace_of(dsn, "dfc_model", model_id) == source_id
    # 副本落在目标空间
    new_model = id_map[f"model:{model_id}"]
    assert await _workspace_of(dsn, "dfc_model", new_model) == target_id

    # 副本是**新草稿**：status=draft、draft_revision=1，节点/边原样随模型搬（这里是空模型）
    model_row = await _fetch_one(
        dsn, "SELECT status, draft_revision, version FROM dfc_model WHERE id = %s", (new_model,)
    )
    assert model_row["status"] == "draft" and model_row["draft_revision"] == 1, model_row
    assert model_row["version"] == "v0", model_row
    nodes = await _fetch_all(
        dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", (new_model,)
    )
    assert nodes == [], nodes
    edges = await _fetch_all(
        dsn, "SELECT edge_id FROM dfc_model_edge WHERE model_id = %s", (new_model,)
    )
    assert edges == [], edges

    # 落库：一条 applied 的转移记录
    transfer_row = await _fetch_one(
        dsn, "SELECT state, plan_hash FROM dfc_asset_transfer WHERE workspace_id_from = %s", (source_id,)
    )
    assert transfer_row["state"] == "applied", transfer_row
    assert transfer_row["plan_hash"] == plan_hash, transfer_row

    # 幂等重放：同 key 同 body 返回同一结果，且不再产生副本
    replay = await api.post("/asset-transfers", token=admin, headers=headers, body=apply_body)
    assert replay.status == applied.status, replay.raw
    assert replay.data == applied.data, (replay.data, applied.data)
    copies = await _fetch_all(
        dsn, "SELECT id FROM dfc_model WHERE workspace_id = %s", (target_id,)
    )
    assert len(copies) == 1, copies

    # 同一计划再执行一次（新 key、权限版本现读）→ plan_stale
    fresh_permission = await _permission_revision(api, admin, source_id)
    again_body = dict(apply_body)
    again_body["expected_permission_revision"] = fresh_permission
    again = await api.post(
        "/asset-transfers", token=admin, headers={"Idempotency-Key": _key()}, body=again_body
    )
    assert again.status == 409, again.raw
    assert again.err == "transfer.plan_stale", again.raw





# --------------------------------------------------------------------------- #
# 场景二：validate / apply 的拒绝路径
# --------------------------------------------------------------------------- #
async def _scenario_transfer_rejections(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    source = await _create_workspace(api, dsn, admin, "拒绝源空间", direction="model", members=[admin_id])
    target = await _create_workspace(api, dsn, admin, "拒绝目标空间", direction="model", members=[admin_id])
    source_id, target_id = source["id"], target["id"]

    ds_id = await _seed_datasource(dsn, "ds_xfer_rej", workspace_id=source_id, created_by=admin_id)
    model_id = await _seed_model(
        dsn, "mdl_xfer_rej", workspace_id=source_id, owner=support.ADMIN_ACCOUNT
    )
    permission = await _permission_revision(api, admin, source_id)
    base = {
        "mode": "copy_new_ids",
        "source_workspace_id": source_id,
        "target_workspace_id": target_id,
        "target_owner_id": admin_id,
        "target_category_id": _category_of(target_id),
        "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
        "expected_permission_revision": permission,
    }

    # mode 只允许 copy_new_ids
    bad_mode = dict(base)
    bad_mode["mode"] = "move"
    resp = await api.post("/asset-transfers/validate", token=admin, body=bad_mode)
    assert resp.status == 400, resp.raw
    assert resp.err == "transfer.invalid_mode", resp.raw

    # 目标空间必须与源空间不同
    same_space = dict(base)
    same_space["target_workspace_id"] = source_id
    resp = await api.post("/asset-transfers/validate", token=admin, body=same_space)
    assert resp.status == 400 and resp.err == "common.bad_param", resp.raw

    # 接收人必须是目标空间的启用成员
    outsider_id = await _create_user(api, admin, "xfer_outsider", "Outsider#2026aa")
    # 建号属于安全变更，会推进全局权限版本（契约 §9.9.1:1463）；先刷新版本号再提交，
    # 测到的才是「接收人必须是目标空间成员」这条规则本身。
    base["expected_permission_revision"] = await _permission_revision(api, admin, source_id)
    not_member = dict(base)
    not_member["target_owner_id"] = outsider_id
    resp = await api.post("/asset-transfers/validate", token=admin, body=not_member)
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.owner_ineligible", resp.raw

    # 接收人被禁用 → 同样 owner_ineligible
    disabled_id = await _create_user(api, admin, "xfer_disabled", "Disabled#2026aa")
    disabled = await api.put(
        f"/users/{disabled_id}",
        token=admin,
        body={
            "status": "禁用",
            "expected_permission_revision": await _permission_revision(api, admin, source_id),
        },
    )
    assert disabled.status == 200, disabled.raw
    # 禁用账号改的是账号状态，会让权限版本前进（契约 §9.2：成员/权限变更后旧的
    # expected_permission_revision 立即失效）。因此先按最新版本重建请求体，才能测到
    # 「被禁用的接收人不可作为接收方」这条规则本身，而不是被版本 CAS 提前拦下。
    permission = await _permission_revision(api, admin, source_id)
    base = dict(base, expected_permission_revision=permission)
    disabled_owner = dict(base)
    disabled_owner["target_owner_id"] = disabled_id
    resp = await api.post("/asset-transfers/validate", token=admin, body=disabled_owner)
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.owner_ineligible", resp.raw

    # 依赖闭包不可重建：流程引用了不存在的模型
    ghost_flow = await _seed_flow(
        dsn,
        "flw_xfer_ghost",
        workspace_id=source_id,
        owner=support.ADMIN_ACCOUNT,
        steps=[{"step_id": "s1", "kind": "transform", "model_ref": "mdl_ghost@v1"}],
    )
    ghost_body = dict(base)
    ghost_body["assets"] = [{"kind": "flow", "id": ghost_flow, "expected_revision": 1}]
    resp = await api.post("/asset-transfers/validate", token=admin, body=ghost_body)
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.dependency_conflict", resp.raw

    # 依赖闭包不可重建：FILE 内容不随跨空间转移分发
    file_id = await _seed_file_input(
        dsn, "fi_xfer_src", ds_id=ds_id, workspace_id=source_id, owner=admin_id
    )
    file_body = dict(base)
    file_body["assets"] = [{"kind": "file_input", "id": file_id, "expected_revision": 1}]
    resp = await api.post("/asset-transfers/validate", token=admin, body=file_body)
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.dependency_conflict", resp.raw

    # 期望版本不符 → asset.version_conflict
    stale_asset = dict(base)
    stale_asset["assets"] = [{"kind": "model", "id": model_id, "expected_revision": 9}]
    resp = await api.post("/asset-transfers/validate", token=admin, body=stale_asset)
    assert resp.status == 409, resp.raw
    assert resp.err == "asset.version_conflict", resp.raw

    # 权限版本过期 → permission.version_conflict
    stale_permission = dict(base)
    stale_permission["expected_permission_revision"] = permission - 1 if permission > 0 else 0
    resp = await api.post("/asset-transfers/validate", token=admin, body=stale_permission)
    assert resp.status == 409, resp.raw
    assert resp.err == "permission.version_conflict", resp.raw

    # 合法计划：拿 plan_hash，然后 apply 时给出错的 hash → plan_stale
    ok = await api.post("/asset-transfers/validate", token=admin, body=base)
    assert ok.status == 200, ok.raw
    apply_body = dict(base)
    apply_body["plan_hash"] = "0" * 64
    resp = await api.post(
        "/asset-transfers", token=admin, headers={"Idempotency-Key": _key()}, body=apply_body
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.plan_stale", resp.raw

    # 缺 plan_hash → 400
    no_hash = dict(base)
    resp = await api.post(
        "/asset-transfers", token=admin, headers={"Idempotency-Key": _key()}, body=no_hash
    )
    assert resp.status == 400 and resp.err == "common.bad_param", resp.raw

    # 缺幂等键 → 400（产生实体/计划的 POST 必带 Idempotency-Key）
    apply_body["plan_hash"] = ok.data["plan_hash"]
    resp = await api.post("/asset-transfers", token=admin, body=apply_body)
    assert resp.status == 400 and resp.err == "common.bad_param", resp.raw


# --------------------------------------------------------------------------- #
# 场景三：未解决的转移 intent 阻止空间归档（§9.9.2 workspace.busy）
# --------------------------------------------------------------------------- #
async def _scenario_workspace_busy(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    source = await _create_workspace(api, dsn, admin, "忙碌源空间", direction="datasource", members=[admin_id])
    target = await _create_workspace(api, dsn, admin, "忙碌目标空间", direction="datasource", members=[admin_id])
    source_id, target_id = source["id"], target["id"]

    await _execute(
        dsn,
        "INSERT INTO dfc_asset_transfer (id, workspace_id_from, workspace_id_to, mode,"
        " plan_hash, plan_json, state, created_by, created_at, expires_at, applied_at, revision)"
        " VALUES (%s, %s, %s, 'copy_new_ids', %s, '{}'::jsonb, 'planned', %s,"
        " now(), now() + interval '15 minutes', NULL, 1)",
        ("xfer_busy_probe", source_id, target_id, "b" * 64, admin_id),
    )

    detail = await api.get(f"/workspaces/{target_id}", token=admin)
    assert detail.status == 200, detail.raw
    permission = int(detail.data["permission_revision"])
    revision = int(detail.data["revision"])

    archived = await api.put(
        f"/workspaces/{target_id}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": f'"workspace-{revision}"'},
        body={"status": "archived", "expected_permission_revision": permission},
    )
    assert archived.status == 409, archived.raw
    assert archived.err == "workspace.busy", archived.raw
    assert archived.data["transfers"] == ["xfer_busy_probe"], archived.data

    # 计划过期（state 改 expired）后归档即可通过
    await _execute(
        dsn, "UPDATE dfc_asset_transfer SET state = 'expired' WHERE id = %s", ("xfer_busy_probe",)
    )
    permission = await _permission_revision(api, admin, target_id)
    archived = await api.put(
        f"/workspaces/{target_id}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": f'"workspace-{revision}"'},
        body={"status": "archived", "expected_permission_revision": permission},
    )
    assert archived.status == 200, archived.raw
    assert archived.data["status"] == "archived", archived.data


# --------------------------------------------------------------------------- #
# 场景四：责任移交
# --------------------------------------------------------------------------- #
async def _scenario_ownership_transfer(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    workspace = await _create_workspace(api, dsn, admin, "移交空间", direction="datasource", members=[admin_id])
    workspace_id = workspace["id"]

    from_id = await _create_user(api, admin, "own_from", "OwnFrom#2026aa")
    model_id = await _seed_model(dsn, "mdl_own", workspace_id=workspace_id, owner="own_from")

    # 接收人必须是该空间的启用成员
    # 注：建号属于安全变更，会推进全局权限版本（契约 §9.9.1:1463），所以先把账号
    # 建好再读版本号，否则下面的请求会因版本过期先撞 permission.version_conflict。
    outsider_id = await _create_user(api, admin, "own_outsider", "OwnOut#2026aa")

    permission = await _permission_revision(api, admin, workspace_id)
    body = {
        "from_user_id": from_id,
        "to_user_id": admin_id,
        "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
        "expected_permission_revision": permission,
    }
    ineligible = dict(body)
    ineligible["to_user_id"] = outsider_id
    resp = await api.post(
        f"/workspaces/{workspace_id}/ownership-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=ineligible,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.owner_ineligible", resp.raw

    # 责任人不是 from_user → owner_ineligible
    wrong_from = dict(body)
    wrong_from["from_user_id"] = outsider_id
    resp = await api.post(
        f"/workspaces/{workspace_id}/ownership-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=wrong_from,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "transfer.owner_ineligible", resp.raw

    # 版本不符 → asset.version_conflict
    stale_asset = dict(body)
    stale_asset["assets"] = [{"kind": "model", "id": model_id, "expected_revision": 7}]
    resp = await api.post(
        f"/workspaces/{workspace_id}/ownership-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=stale_asset,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "asset.version_conflict", resp.raw

    transferred = await api.post(
        f"/workspaces/{workspace_id}/ownership-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert transferred.status == 200, transferred.raw
    assert set(transferred.data) == OWNERSHIP_KEYS, transferred.data
    assert transferred.data["transferred"] == [
        {"kind": "model", "id": model_id, "owner_id": admin_id}
    ], transferred.data
    assert isinstance(transferred.data["permission_revision"], int), transferred.data

    owner_row = await _fetch_one(dsn, "SELECT owner, workspace_id FROM dfc_model WHERE id = %s", (model_id,))
    assert owner_row["owner"] == support.ADMIN_ACCOUNT, owner_row
    assert owner_row["workspace_id"] == workspace_id, owner_row


# --------------------------------------------------------------------------- #
# 场景五：离职计划与执行
# --------------------------------------------------------------------------- #
async def _scenario_offboarding(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    off_id = await _create_user(api, admin, "off_user", "OffUser#2026aa")

    mdl_a = await _seed_model(dsn, "mdl_off_a", workspace_id="ws_test", owner="off_user")
    mdl_b = await _seed_model(dsn, "mdl_off_b", workspace_id="ws_test", owner="off_user")
    # 接收人必须是该空间的启用成员（`transfer.owner_ineligible` 先于
    # `offboarding.incomplete` 判定，见 `dfc/services/workspace/transfer.py::offboard_user`
    # 的 assignments 循环 → `_assert_target_owner`）：先把 admin 拉进 ws_test，
    # 否则测到的就不是「计划不完整」这条规则。
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " VALUES ('ws_test', %s, 'active', 1, 'system', now(), '{}'::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active'",
        (admin_id,),
    )

    plan = await api.get(f"/users/{off_id}/offboarding", token=admin)
    assert plan.status == 200, plan.raw
    assert set(plan.data) == OFFBOARDING_GET_KEYS, plan.data
    assert plan.data["user_id"] == off_id, plan.data
    assert isinstance(plan.data["revision"], int), plan.data
    assert isinstance(plan.data["permission_revision"], int), plan.data
    assert isinstance(plan.data["asset_set_hash"], str) and plan.data["asset_set_hash"], plan.data
    asset_keys = {(item["kind"], item["id"]) for item in plan.data["assets"]}
    assert asset_keys == {("model", mdl_a), ("model", mdl_b)}, asset_keys
    for item in plan.data["assets"]:
        assert set(item) == OFFBOARDING_ASSET_KEYS, item
        assert item["workspace_id"] == "ws_test", item
        assert item["revision"] == 1, item
    assert plan.data["active_intents"] == [], plan.data
    assert plan.data["blocked_unknown"] == [], plan.data
    assert isinstance(plan.data["workspaces"], list), plan.data
    # 不返回 secret（安全详情）
    assert "password" not in json.dumps(plan.data, ensure_ascii=False), plan.data

    # 计划不完整：只安排了一项资产 → offboarding.incomplete
    base = {
        "expected_user_revision": plan.data["revision"],
        "expected_permission_revision": plan.data["permission_revision"],
        "asset_set_hash": plan.data["asset_set_hash"],
    }
    incomplete = dict(base)
    incomplete["assignments"] = [
        {
            "workspace_id": "ws_test",
            "to_user_id": admin_id,
            "assets": [{"kind": "model", "id": mdl_a, "expected_revision": 1}],
        }
    ]
    resp = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=incomplete,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "offboarding.incomplete", resp.raw
    assert resp.data["missing"], resp.data

    # 资产集合指纹过期 → 拒绝（契约 §9.9.3 专用码 offboarding.plan_stale）
    stale_plan = dict(base)
    stale_plan["asset_set_hash"] = "0" * 64
    stale_plan["assignments"] = incomplete["assignments"]
    resp = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=stale_plan,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "offboarding.plan_stale", resp.raw

    # 完整计划：两项都安排给 admin
    complete = dict(base)
    complete["assignments"] = [
        {
            "workspace_id": "ws_test",
            "to_user_id": admin_id,
            "assets": [
                {"kind": "model", "id": mdl_a, "expected_revision": 1},
                {"kind": "model", "id": mdl_b, "expected_revision": 1},
            ],
        }
    ]
    # 先给离职用户造一个真会话：离职必须在同一事务里把它撤掉（契约 §9.9.3 :1614）
    now = timeutil.now()
    await _execute(
        dsn,
        "INSERT INTO dfc_session (token_hash, account, created_at, last_seen_at, expires_at)"
        " VALUES ('h_offboarding_l4', 'off_user', %s, %s, %s)",
        (now, now, now),
    )

    done = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=complete,
    )
    assert done.status == 200, done.raw
    assert set(done.data) == OFFBOARDING_POST_KEYS, done.data
    assert done.data["user_id"] == off_id, done.data
    assert done.data["status"] == "禁用", done.data
    assert done.data["sessions_revoked"] is True, done.data

    # 会话是被撤（revoked_at 落库）而不是硬删：统一撤销口径可审计
    sessions = await _fetch_all(
        dsn, "SELECT revoked_at, revoke_reason FROM dfc_session WHERE account = 'off_user'"
    )
    assert len(sessions) == 1, sessions
    assert sessions[0]["revoked_at"] is not None, sessions
    assert sessions[0]["revoke_reason"] == "account_disabled", sessions
    assert isinstance(done.data["permission_revision"], int), done.data
    assert done.data["active_execution_ids"] == [], done.data
    assert done.data["paused_schedule_ids"] == [], done.data
    assert len(done.data["transferred"]) == 2, done.data

    # 同事务落地：资产归属改到接收人、账号禁用、离职记录 completed
    owners = await _fetch_all(
        dsn, "SELECT owner FROM dfc_model WHERE id = ANY(%s) ORDER BY id", ([mdl_a, mdl_b],)
    )
    assert [row["owner"] for row in owners] == [support.ADMIN_ACCOUNT] * 2, owners
    user_row = await _fetch_one(dsn, "SELECT status FROM dfc_user WHERE id = %s", (off_id,))
    assert user_row["status"] == "disabled", user_row
    offboarding_row = await _fetch_one(
        dsn, "SELECT state FROM dfc_offboarding WHERE user_id = %s", (off_id,)
    )
    assert offboarding_row["state"] == "completed", offboarding_row

    # 离职后待处置闭包清空
    after = await api.get(f"/users/{off_id}/offboarding", token=admin)
    assert after.status == 200, after.raw
    assert after.data["assets"] == [], after.data

    # 重复离职 → 拒绝（账号已禁用）
    repeat_body = dict(complete)
    repeat_body["expected_user_revision"] = after.data["revision"]
    repeat_body["expected_permission_revision"] = after.data["permission_revision"]
    repeat_body["asset_set_hash"] = after.data["asset_set_hash"]
    resp = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=repeat_body,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "user.offboarding_required", resp.raw

    # 禁止自离职
    self_body = dict(base)
    self_body["assignments"] = incomplete["assignments"]
    resp = await api.post(
        f"/users/{admin_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=self_body,
    )
    assert resp.status == 409, resp.raw
    assert resp.err == "auth.self_delete", resp.raw


# --------------------------------------------------------------------------- #
# 场景六：非 super 一律 403（S = 权限 full 且内置 super 的联合断言）
# --------------------------------------------------------------------------- #
async def _scenario_non_super_forbidden(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    source = await _create_workspace(api, dsn, admin, "越权源空间", direction="model", members=[admin_id])
    target = await _create_workspace(api, dsn, admin, "越权目标空间", direction="model", members=[admin_id])
    source_id, target_id = source["id"], target["id"]
    model_id = await _seed_model(
        dsn, "mdl_forbidden", workspace_id=source_id, owner=support.ADMIN_ACCOUNT
    )
    off_id = await _create_user(api, admin, "plain_off", "PlainOff#2026aa")

    await api.create_user(admin, "plain_ops", role="normal", password="PlainOps#2026aa")
    normal = await api.login_token("plain_ops", "PlainOps#2026aa")

    permission = await _permission_revision(api, admin, source_id)

    validate_body = {
        "mode": "copy_new_ids",
        "source_workspace_id": source_id,
        "target_workspace_id": target_id,
        "target_owner_id": admin_id,
        "target_category_id": _category_of(target_id),
        "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
        "expected_permission_revision": permission,
    }
    resp = await api.post("/asset-transfers/validate", token=normal, body=validate_body)
    assert resp.status == 403, resp.raw
    assert resp.err == "auth.forbidden", resp.raw

    apply_body = dict(validate_body)
    apply_body["plan_hash"] = "c" * 64
    resp = await api.post(
        "/asset-transfers", token=normal, headers={"Idempotency-Key": _key()}, body=apply_body
    )
    assert resp.status == 403, resp.raw
    assert resp.err == "auth.forbidden", resp.raw

    resp = await api.post(
        f"/workspaces/{source_id}/ownership-transfers",
        token=normal,
        headers={"Idempotency-Key": _key()},
        body={
            "from_user_id": admin_id,
            "to_user_id": admin_id,
            "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
            "expected_permission_revision": permission,
        },
    )
    assert resp.status == 403, resp.raw
    assert resp.err == "auth.forbidden", resp.raw

    resp = await api.get(f"/users/{off_id}/offboarding", token=normal)
    assert resp.status == 403, resp.raw
    assert resp.err == "auth.forbidden", resp.raw

    resp = await api.post(
        f"/users/{off_id}/offboarding",
        token=normal,
        headers={"Idempotency-Key": _key()},
        body={
            "expected_user_revision": 1,
            "expected_permission_revision": permission,
            "asset_set_hash": "d" * 64,
            "assignments": [
                {
                    "workspace_id": "ws_test",
                    "to_user_id": admin_id,
                    "assets": [{"kind": "model", "id": model_id, "expected_revision": 1}],
                }
            ],
        },
    )
    assert resp.status == 403, resp.raw
    assert resp.err == "auth.forbidden", resp.raw

    # 反向确认：同一组请求由内置 super 发起时不会被 403 拦（对照组）
    resp = await api.post("/asset-transfers/validate", token=admin, body=validate_body)
    assert resp.status == 200, resp.raw


# --------------------------------------------------------------------------- #
# 用例入口
# --------------------------------------------------------------------------- #
def test_asset_transfer_validate_and_apply(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_validate_and_apply)


def test_asset_transfer_rejections(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_transfer_rejections)


def test_workspace_busy_blocks_archival(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_workspace_busy)


def test_ownership_transfer(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_ownership_transfer)


def test_user_offboarding(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_offboarding)


def test_non_super_is_forbidden(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_non_super_forbidden)