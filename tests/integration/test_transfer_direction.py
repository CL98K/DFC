"""跨空间复制的方向兼容（契约 §9.9.3 `:1599-1600`）与同空间分类移动的区分。

契约 `:1599`：`validate`/`apply` 都要对「待复制资产 + 依赖闭包」逐项验目标空间
`direction` 兼容，不兼容 → 409 `workspace.direction_incompatible`，且不能靠依赖
闭包把跨方向资产塞进同一目标空间；`apply` 在写入前逐项重验（在 plan_hash 比对
之前），所以过期/伪造 plan 也拿不到写入。

契约 `:1590`：同空间内的分类移动不走跨空间复制，仍是 409 `asset.direction_mismatch`
（`space.move_assets`），两者不能混用，也不能靠改空间方向绕过。

目标 `model` 空间里那条 `datasource` 是历史遗留（老库没有方向列），测试用直插
模拟它，用来证明「空间里已有不匹配资产」时移动会被拒。
"""

from __future__ import annotations

import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import assets_transfer as transfer_handlers

DOMAIN_ROUTES = list(transfer_handlers.ROUTES)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-transfer-direction-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-transfer-direction-read", min_size=1, max_size=2)
    await db.open()
    try:
        rows = await db.fetch_all(sql, params)
        return rows[0] if rows else None
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    found = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert found is not None, account
    return str(found["id"])


def _category_of(workspace_id: str) -> str:
    if workspace_id == support.TEST_WORKSPACE_ID:
        return support.TEST_CATEGORY_ID
    return f"cat_{workspace_id}"


async def _seed_category(dsn: str, workspace_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, false, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (_category_of(workspace_id), workspace_id, support.TEST_CATEGORY_NAME),
    )


async def _create_workspace(
    api: support.Api, dsn: str, token: str, name: str, *, direction: str
) -> dict[str, Any]:
    resp = await api.post(
        "/workspaces",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "remark": "", "direction": direction},
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    await _seed_category(dsn, str(resp.data["id"]))
    return dict(resp.data)


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _seed_datasource(
    dsn: str, ds_id: str, *, workspace_id: str, created_by: str
) -> None:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader', 'connected', 1,"
        " %s, %s, 'sql', '{}'::jsonb, %s, %s, 1, %s)",
        (ds_id, f"方向-{ds_id}", stamp, stamp, created_by, workspace_id, _category_of(workspace_id)),
    )


async def _seed_model(dsn: str, model_id: str, *, workspace_id: str, owner: str) -> None:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v1', 1, 'draft', %s, '方向模型', %s, %s, %s, %s)",
        (model_id, f"方向-{model_id}", owner, stamp, stamp, workspace_id, _category_of(workspace_id)),
    )


async def _transfer_body(
    api: support.Api,
    dsn: str,
    token: str,
    *,
    source: str,
    target: str,
    assets: list[dict[str, Any]],
    include_plan_hash: bool = False,
) -> dict[str, Any]:
    target_owner_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    revision = await _permission_revision(api, token, source)
    body: dict[str, Any] = {
        "mode": "copy_new_ids",
        "source_workspace_id": source,
        "target_workspace_id": target,
        "target_owner_id": target_owner_id,
        "target_category_id": _category_of(target),
        "assets": assets,
        "expected_permission_revision": revision,
    }
    if include_plan_hash:
        body["plan_hash"] = "0" * 64
    return body


def _direction_error(target_direction: str, kind: str, asset_id: str) -> dict[str, Any]:
    return {"kind": kind, "id": asset_id, "target_direction": target_direction}


async def _scenario_transfer_direction(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    source = await _create_workspace(api, dsn, admin, "方向-源空间", direction="datasource")
    compatible = await _create_workspace(api, dsn, admin, "方向-兼容目标", direction="datasource")
    incompatible = await _create_workspace(api, dsn, admin, "方向-不兼容目标", direction="model")
    source_id = str(source["id"])
    compatible_id = str(compatible["id"])
    incompatible_id = str(incompatible["id"])

    await _seed_datasource(dsn, "ds_dir_src", workspace_id=source_id, created_by=admin_id)
    # 不兼容目标里预置一条历史遗留 datasource（模拟老库数据），用于同空间移动的拒绝用例。
    await _seed_datasource(dsn, "ds_dir_legacy", workspace_id=incompatible_id, created_by=admin_id)
    await _seed_model(dsn, "mdl_dir_legacy", workspace_id=incompatible_id, owner=support.ADMIN_ACCOUNT)

    datasource_asset = [{"kind": "datasource", "id": "ds_dir_src", "expected_revision": 1}]

    # 1) validate：目标 model 空间不接受 datasource → 409，data 说明是哪一条、目标方向是什么
    validate_bad = await api.post(
        "/asset-transfers/validate",
        token=admin,
        body=await _transfer_body(
            api, dsn, admin, source=source_id, target=incompatible_id, assets=datasource_asset
        ),
    )
    assert validate_bad.status == 409, validate_bad.raw
    assert validate_bad.err == "workspace.direction_incompatible", validate_bad.json
    assert validate_bad.data == _direction_error("model", "datasource", "ds_dir_src"), validate_bad.data

    # 2) apply：方向校验先于 plan_hash 比对，伪造 plan 也拿不到写入
    apply_bad = await api.post(
        "/asset-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=await _transfer_body(
            api,
            dsn,
            admin,
            source=source_id,
            target=incompatible_id,
            assets=datasource_asset,
            include_plan_hash=True,
        ),
    )
    assert apply_bad.status == 409, apply_bad.raw
    assert apply_bad.err == "workspace.direction_incompatible", apply_bad.json
    assert apply_bad.data == _direction_error("model", "datasource", "ds_dir_src"), apply_bad.data

    # 3) 同方向目标：validate 通过，apply 正常复制
    validate_ok = await api.post(
        "/asset-transfers/validate",
        token=admin,
        body=await _transfer_body(
            api, dsn, admin, source=source_id, target=compatible_id, assets=datasource_asset
        ),
    )
    assert validate_ok.status == 200, validate_ok.raw
    assert validate_ok.data["ok"] is True, validate_ok.data
    plan_hash = validate_ok.data["plan_hash"]
    assert isinstance(plan_hash, str) and len(plan_hash) == 64, plan_hash

    apply_body = await _transfer_body(
        api, dsn, admin, source=source_id, target=compatible_id, assets=datasource_asset
    )
    apply_body["plan_hash"] = plan_hash
    apply_ok = await api.post(
        "/asset-transfers",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=apply_body,
    )
    assert apply_ok.status == 201, apply_ok.raw
    copied = apply_ok.data["copied"]
    assert [item["kind"] for item in copied] == ["datasource"], copied
    assert copied[0]["target_workspace_id"] == compatible_id, copied

    # 4) 同空间分类移动：方向不兼容仍是 asset.direction_mismatch（不是跨空间那个码）
    move_bad = await api.post(
        "/assets/move",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={
            "workspace_id": incompatible_id,
            "assets": [
                {"kind": "datasource", "id": "ds_dir_legacy", "expected_revision": 1}
            ],
            "expected_permission_revision": await _permission_revision(api, admin, incompatible_id),
        },
    )
    assert move_bad.status == 409, move_bad.raw
    assert move_bad.err == "asset.direction_mismatch", move_bad.json
    assert move_bad.data == {
        "workspace_direction": "model",
        "assets": [{"kind": "datasource", "id": "ds_dir_legacy"}],
    }, move_bad.data

    # 5) 同一空间里方向的合法资产仍可移动（无目标分类 = 只校验不落库）
    move_ok = await api.post(
        "/assets/move",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={
            "workspace_id": incompatible_id,
            "assets": [{"kind": "model", "id": "mdl_dir_legacy", "expected_revision": 1}],
            "expected_permission_revision": await _permission_revision(api, admin, incompatible_id),
        },
    )
    assert move_ok.status == 200, move_ok.raw
    assert move_ok.data["moved"], move_ok.data


def test_transfer_direction_compatibility(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_transfer_direction)
