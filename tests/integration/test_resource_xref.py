"""跨空间资源链路：私有资源的精确已发布版本 → 目标空间 model/flow 引用。

覆盖契约 `docs/design/接口契约.md`：

* `:1597` 首次建立引用时核验——目标 active 成员 + 目标模块 update；`resource` 源只接受
  「模块开启 + active 成员 + `resource.read`」的私有准入，版本必须已发布，**没有**
  `use`、**不走**分类共享；引用只带 id/版本/摘要，不带凭据。
* `:1599` 源侧只在**建引用时**核验一次：既有引用不随源成员 / 共享 / 分类变化隐式失效，
  也不需要重签；解析时只核目标动作、引用状态、源未删除、版本/摘要。
* `:1665` 资源逻辑删除只写墓碑，并在**同一事务**里把指向它的普通业务引用置 `invalid`。
* `:1689` 模型绑定跨空间资源必须持有「目标模型空间 + 精确版本」的 active 引用。
* `:1720` 运行更新必须持有**直接指向 execution 冻结 flow 空间**的精确版本引用；指向
  模型空间的引用不得转授（模型传递引用不能替代目标 flow 空间权限）。

六个用例（编号与任务书一致）：

1. 源成员建引用后撤掉源空间成员 → 目标引用仍 `active` 且仍可解析（不隐式失效）；
2. 建引用时源成员缺失 → 403 且无副作用（无引用行、无「建立只读引用」审计）；
3. 只有指向模型空间的引用 → 执行侧解析拒绝（不可转授）；
4. 资源逻辑删除 → 引用 `invalid`，且失效与「删除资源」审计是同一条事务；
5. 分类里还有资源时删分类 → 409 `category.not_empty`（先移动再删），既有引用仍 active；
6. 直接引用指向**非冻结**的 flow 空间 → 拒绝；只有指向冻结 flow 空间才放行。
"""

from __future__ import annotations

import contextlib
import uuid
from typing import Any

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.exec import resource_update
from dfc.services.model import model as model_service
from dfc.services.workspace import guard as reference_guard
from dfc.services.workspace import reference as reference_service
from dfc.store.pg import Database
from dfc.web.handlers.ext import resources as resource_handlers
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(workspace_handlers.ROUTES) + list(resource_handlers.ROUTES)


def _mount_routes(monkeypatch) -> None:
    """把本域 ROUTES 插到 `/api/v1/.*` 兜底之前（幂等，理由见 test_workspace_reference）。"""
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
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
    db = Database(dsn, name=f"dfc-test-xref-{uuid.uuid4().hex[:8]}", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name=f"dfc-test-xref-{uuid.uuid4().hex[:8]}", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


@contextlib.asynccontextmanager
async def _database(dsn: str):
    db = Database(dsn, name=f"dfc-test-xref-{uuid.uuid4().hex[:8]}", min_size=1, max_size=2)
    await db.open()
    try:
        yield db
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert row is not None, {"account": account}
    return str(row["id"])


async def _seed_workspace(
    dsn: str,
    name: str,
    direction: str,
    *,
    with_category: bool = True,
    category_name: str = "默认分类",
) -> dict[str, Any]:
    stamp = timeutil.fmt()
    owner = await _user_id(dsn, support.ADMIN_ACCOUNT)
    workspace_id = f"ws_{uuid.uuid4().hex[:12]}"
    category_id = f"ct_{uuid.uuid4().hex[:12]}"
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " direction, module_type) VALUES (%s, %s, 'active', 1, %s, %s, %s, 'business')",
        (workspace_id, name, owner, stamp, direction),
    )
    if with_category:
        await _execute(
            dsn,
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
            " created_by, created_at) VALUES (%s, %s, %s, false, 1, %s, %s)",
            (category_id, workspace_id, category_name, owner, stamp),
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


async def _seed_resource(
    dsn: str, resource_id: str, *, workspace_id: str, category_id: str
) -> str:
    stamp = timeutil.fmt()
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
    return str(uuid.uuid4())


def _write_headers(if_match: str | None = None) -> dict[str, str]:
    headers = {"Idempotency-Key": _key()}
    if if_match is not None:
        headers["If-Match"] = if_match
    return headers


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _add_member(
    api: support.Api,
    token: str,
    workspace_id: str,
    user_id: str,
    module_actions: dict[str, list[str]],
) -> dict:
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    resp = await api.put(
        f"/workspaces/{workspace_id}/members/{user_id}",
        token=token,
        headers=_write_headers(detail.data["member_etag"]),
        body={
            "status": "active",
            "module_actions": module_actions,
            "expected_permission_revision": await _permission_revision(
                api, token, workspace_id
            ),
        },
    )
    assert resp.status == 200, resp.raw
    return resp.data


async def _remove_member(
    api: support.Api, token: str, workspace_id: str, user_id: str
) -> dict:
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    resp = await api.put(
        f"/workspaces/{workspace_id}/members/{user_id}",
        token=token,
        headers=_write_headers(detail.data["member_etag"]),
        body={
            "status": "removed",
            "module_actions": {},
            "expected_permission_revision": await _permission_revision(
                api, token, workspace_id
            ),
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
):
    return await api.post(
        f"/workspaces/{target_workspace_id}/references",
        token=token,
        headers=_write_headers(),
        body={
            "source_workspace_id": source_workspace_id,
            "source_asset_kind": source_asset_kind,
            "source_asset_id": source_asset_id,
            "source_version_id": source_version_id,
            "target_module": target_module,
        },
    )


async def _references(api: support.Api, token: str, workspace_id: str) -> list[dict]:
    resp = await api.get(f"/workspaces/{workspace_id}/references", token=token)
    assert resp.status == 200, resp.raw
    return list(resp.data["items"])


def _binding(resource_id: str, version_id: str) -> dict[str, str]:
    return {
        "binding_id": "b1",
        "resource_id": resource_id,
        "resource_version_id": version_id,
        "sha256": "x",
    }


# --------------------------------------------------------------------------- #
# ① ② 源成员只在建引用时核验；撤权不隐式失效；缺失时 403 且无副作用
# --------------------------------------------------------------------------- #
async def _scenario_source_member_once(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "源资源空间", "resource")
    target = await _seed_workspace(dsn, "目标模型空间", "model")
    resource_id, version_id = "res_xref_1", "rsv_xref_1"
    await _seed_resource(
        dsn, resource_id, workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_resource_version(dsn, resource_id, version_id, 1)

    await api.create_user(admin, "xref_reader", role="normal", password="Xref#2026aa")
    token = await api.login_token("xref_reader", "Xref#2026aa")
    reader_id = await _user_id(dsn, "xref_reader")
    # 目标空间给 model.update（建引用的目标侧要求）：源空间暂时还不是成员。
    await _add_member(api, admin, target["id"], reader_id, {"model": ["read", "update"]})

    # ② 源成员缺失：拒绝，且没有任何副作用（引用行与「建立只读引用」审计都不出现）
    audit_prefix = f"resource:{resource_id}@{version_id}"
    denied = await _create_reference(
        api,
        token,
        target["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert denied.status == 403, denied.raw
    assert denied.err == "auth.forbidden", denied.raw
    refs = await _fetch_all(
        dsn,
        "SELECT id FROM dfc_workspace_reference WHERE source_asset_id = %s",
        (resource_id,),
    )
    assert refs == [], refs
    audits = await _fetch_all(
        dsn, "SELECT id FROM dfc_audit WHERE target LIKE %s", (audit_prefix + "%",)
    )
    assert audits == [], audits

    # 补上源空间 active 成员 + resource.read：同一请求 201，准入是 source_member
    await _add_member(api, admin, source["id"], reader_id, {"resource": ["read"]})
    created = await _create_reference(
        api,
        token,
        target["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert created.status == 201, created.raw
    row = await _fetch_one(
        dsn,
        "SELECT admission FROM dfc_workspace_reference WHERE id = %s",
        (created.data["reference_id"],),
    )
    assert row is not None and row["admission"] == "source_member", row
    assert created.data["state"] == "active", created.data
    reference_id = created.data["reference_id"]

    # ① 建完引用后撤掉源空间成员：既有引用不隐式失效，也不需要重签
    await _remove_member(api, admin, source["id"], reader_id)
    row = await _fetch_one(
        dsn, "SELECT state, revision FROM dfc_workspace_reference WHERE id = %s", (reference_id,)
    )
    assert row is not None and row["state"] == "active", row
    listed = await _references(api, admin, target["id"])
    mine = [item for item in listed if item["reference_id"] == reference_id]
    assert len(mine) == 1 and mine[0]["state"] == "active", listed
    async with _database(dsn) as db:
        still = await reference_service.active_reference_of(
            db,
            target_workspace_id=target["id"],
            source_asset_kind="resource",
            source_asset_id=resource_id,
            source_version_id=version_id,
        )
        assert still is not None and still["id"] == reference_id, still
        # 解析侧仍可运行：目标空间（引用所指空间）能取到这条不可变版本
        resolved = await resource_update._version_of(
            db, _binding(resource_id, version_id), workspace_id=target["id"], binding_id="b1"
        )
        assert resolved["sha256"] == "x", resolved

        # 模型侧（保存绑定 + 发布复验）同样认这条既有引用：撤源成员既不让它失效，
        # 也不需要源空间重新签一次（契约 `:1689`）。
        await model_service._assert_resource_bindings(
            db,
            one=db.fetch_one,
            workspace_id=target["id"],
            nodes=[
                {
                    "id": "n_res",
                    "type": "resource",
                    "title": "绑定资源",
                    "spec": {
                        "resource_id": resource_id,
                        "resource_version_id": version_id,
                        "sha256": "x",
                    },
                }
            ],
        )
        admin_user = await _fetch_one(
            dsn, "SELECT id, account, role FROM dfc_user WHERE account = %s", ("admin",)
        )
        await reference_guard.assert_references_usable(
            db,
            admin_user,
            target["id"],
            [("resource", resource_id)],
            target_module="model",
            target_action="publish",
        )


# --------------------------------------------------------------------------- #
# ③ ⑥ 不可转授：模型空间的引用不能替代目标 flow 空间；非冻结 flow 空间也不行
# --------------------------------------------------------------------------- #
async def _scenario_no_regrant(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "源资源空间", "resource")
    model_space = await _seed_workspace(dsn, "模型空间", "model")
    frozen_flow = await _seed_workspace(dsn, "执行冻结 flow 空间", "flow")
    other_flow = await _seed_workspace(dsn, "另一个 flow 空间", "flow")
    resource_id, version_id = "res_xref_2", "rsv_xref_2"
    await _seed_resource(
        dsn, resource_id, workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_resource_version(dsn, resource_id, version_id, 1)
    binding = _binding(resource_id, version_id)

    # 先给模型空间建引用：模型能绑定，但执行侧（冻结 flow 空间）不得据此放行
    model_ref = await _create_reference(
        api,
        admin,
        model_space["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert model_ref.status == 201, model_ref.raw
    async with _database(dsn) as db:
        with pytest.raises(ApiError) as regrant:
            await resource_update._version_of(
                db, binding, workspace_id=frozen_flow["id"], binding_id="b1"
            )
        assert regrant.value.err == "resource.version_not_found", regrant.value

    # ⑥ 指向「非冻结的另一个 flow 空间」的引用同样不算数
    other_ref = await _create_reference(
        api,
        admin,
        other_flow["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="flow",
    )
    assert other_ref.status == 201, other_ref.raw
    async with _database(dsn) as db:
        with pytest.raises(ApiError) as not_frozen:
            await resource_update._version_of(
                db, binding, workspace_id=frozen_flow["id"], binding_id="b1"
            )
        assert not_frozen.value.err == "resource.version_not_found", not_frozen.value

    # 正向控制：直接指向 execution 冻结 flow 空间的精确版本引用才放行
    frozen_ref = await _create_reference(
        api,
        admin,
        frozen_flow["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="flow",
    )
    assert frozen_ref.status == 201, frozen_ref.raw
    frozen_row = await _fetch_one(
        dsn,
        "SELECT admission FROM dfc_workspace_reference WHERE id = %s",
        (frozen_ref.data["reference_id"],),
    )
    assert frozen_row is not None and frozen_row["admission"] == "super", frozen_row
    async with _database(dsn) as db:
        resolved = await resource_update._version_of(
            db, binding, workspace_id=frozen_flow["id"], binding_id="b1"
        )
        assert resolved["sha256"] == "x", resolved

    # 引用只带 id/版本/摘要：响应里没有源 rows、没有凭据、没有可转授的能力令牌
    assert set(created_keys := set(frozen_ref.data)) <= {
        "reference_id",
        "source_workspace_id",
        "source_asset_kind",
        "source_asset_id",
        "source_version_id",
        "revision",
        "state",
        "target_workspace_id",
    }, created_keys
    raw = frozen_ref.raw.decode("utf-8") if isinstance(frozen_ref.raw, bytes) else frozen_ref.raw
    assert "source_config" not in raw and "password" not in raw, raw


# --------------------------------------------------------------------------- #
# ⑦ target_module 必须与目标空间方向一致（契约 §9.9.2：方向与业务模块一一对应）
# --------------------------------------------------------------------------- #
async def _scenario_target_module_must_match_direction(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "源资源空间", "resource")
    model_space = await _seed_workspace(dsn, "模型空间", "model")
    resource_id, version_id = "res_xref_7", "rsv_xref_7"
    await _seed_resource(
        dsn, resource_id, workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_resource_version(dsn, resource_id, version_id, 1)

    # flow 模块的引用只能落在 flow 方向空间：写进 model 方向空间要当场 400，
    # 不能先返回 201 再留一条该空间永远用不上的引用（惰性违规 + 残留状态）。
    mismatched = await _create_reference(
        api,
        admin,
        model_space["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="flow",
    )
    assert mismatched.status == 400, mismatched.raw
    assert mismatched.err == "common.bad_param", mismatched.raw
    assert model_space["direction"] == "model", model_space
    assert (
        await _fetch_all(
            dsn,
            "SELECT id FROM dfc_workspace_reference WHERE target_workspace_id = %s",
            (model_space["id"],),
        )
        == []
    ), "方向不符被拒后不得留下引用行"

    # 同方向照常受理：校验的是「方向与模块一致」，不是一律拒绝
    matched = await _create_reference(
        api,
        admin,
        model_space["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert matched.status == 201, matched.raw
    assert len(await _references(api, admin, model_space["id"])) == 1


# --------------------------------------------------------------------------- #
# ④ 逻辑删除：引用 invalid 且与「删除资源」审计同一条事务
# --------------------------------------------------------------------------- #
async def _scenario_delete_invalidates(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "源资源空间", "resource")
    target = await _seed_workspace(dsn, "目标模型空间", "model")
    resource_id, version_id = "res_xref_3", "rsv_xref_3"
    await _seed_resource(
        dsn, resource_id, workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_resource_version(dsn, resource_id, version_id, 1)
    created = await _create_reference(
        api,
        admin,
        target["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert created.status == 201, created.raw
    reference_id = created.data["reference_id"]

    # 逻辑删除走真实端点（资源 ETag 现读）
    fetched = await api.get(f"/resources/{resource_id}", token=admin)
    assert fetched.status == 200, fetched.raw
    etag = fetched.headers.get("Etag") or fetched.headers.get("ETag")
    assert etag, fetched.headers
    deleted = await api.delete(
        f"/resources/{resource_id}", token=admin, headers=_write_headers(etag)
    )
    assert deleted.status == 200, deleted.raw

    row = await _fetch_one(
        dsn, "SELECT state, revision FROM dfc_workspace_reference WHERE id = %s", (reference_id,)
    )
    assert row is not None and row["state"] == "invalid", row

    # 同一条事务：删除审计里就能看到失效条数（引用 adverse 事实与审计不可分割）
    audits = await _fetch_all(
        dsn,
        "SELECT change_summary FROM dfc_audit WHERE action = '删除资源' AND target = %s",
        (f"resource:{resource_id}",),
    )
    assert len(audits) == 1, audits
    summary = audits[0]["change_summary"]
    if isinstance(summary, str):
        import json

        summary = json.loads(summary)
    assert summary.get("invalidated_references") == 1, audits

    # 后续解析明确失败，且不自动换版本
    async with _database(dsn) as db:
        with pytest.raises(ApiError) as gone:
            await resource_update._version_of(
                db, _binding(resource_id, version_id), workspace_id=target["id"], binding_id="b1"
            )
        assert gone.value.err == "resource.version_not_found", gone.value


# --------------------------------------------------------------------------- #
# ⑤ 分类非空不能删（先移动再删），既有引用不受影响
# --------------------------------------------------------------------------- #
async def _scenario_busy_category(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await _seed_workspace(dsn, "源资源空间", "resource", category_name="分类甲")
    target = await _seed_workspace(dsn, "目标模型空间", "model")
    # 移动目标分类必须与资源同空间（`fk_resource_classification` 是
    # `(workspace_id, category_id)` 复合外键），所以在同一个空间里再建一个分类。
    spare_category = f"ct_{uuid.uuid4().hex[:12]}"
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
        " created_by, created_at) VALUES (%s, %s, '分类乙', false, 1, %s, %s)",
        (
            spare_category,
            source["id"],
            await _user_id(dsn, support.ADMIN_ACCOUNT),
            timeutil.fmt(),
        ),
    )
    resource_id, version_id = "res_xref_4", "rsv_xref_4"
    await _seed_resource(
        dsn, resource_id, workspace_id=source["id"], category_id=source["category_id"]
    )
    await _seed_resource_version(dsn, resource_id, version_id, 1)
    created = await _create_reference(
        api,
        admin,
        target["id"],
        source_workspace_id=source["id"],
        source_asset_kind="resource",
        source_asset_id=resource_id,
        source_version_id=version_id,
        target_module="model",
    )
    assert created.status == 201, created.raw
    reference_id = created.data["reference_id"]

    busy = await api.delete(
        f"/workspaces/{source['id']}/categories/{source['category_id']}",
        token=admin,
        headers=_write_headers('"category-1"'),
    )
    assert busy.status == 409 and busy.err == "category.not_empty", busy.raw
    assert busy.data["blockers"].get("dfc_resource") == 1, busy.data

    # 显式移动资源（先移动，再删分类），既有引用不受分类归属变化影响
    await _execute(
        dsn,
        "UPDATE dfc_resource SET category_id = %s WHERE id = %s",
        (spare_category, resource_id),
    )
    emptied = await api.delete(
        f"/workspaces/{source['id']}/categories/{source['category_id']}",
        token=admin,
        headers=_write_headers('"category-1"'),
    )
    assert emptied.status == 200, emptied.raw
    row = await _fetch_one(
        dsn, "SELECT state FROM dfc_workspace_reference WHERE id = %s", (reference_id,)
    )
    assert row == {"state": "active"}, row


def test_resource_reference_checks_source_member_once(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_source_member_once)


def test_resource_reference_is_not_regranted(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_no_regrant)


def test_resource_delete_invalidates_reference(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_invalidates)


def test_reference_target_module_must_match_direction(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_target_module_must_match_direction)


def test_busy_category_blocks_delete(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_busy_category)