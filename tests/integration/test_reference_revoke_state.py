"""引用撤销响应补 `state`（契约 §9.9.2 :1582）。

`:1582` 的响应示例是 `{reference_id, revision, state: revoked, revoked_at}`；
修复前 `revoke_reference` 三个返回分支都漏了 `state`，前端只能从 `revoked_at`
反推。本文件钉住：首次撤销与重复撤销（幂等重放）都回同形的四键，且 `state`
恒为 `revoked`。

建数与路径复用 `test_workspace_reference.py` 的场景四助手（同一套真实 API + PG）。
"""

from __future__ import annotations

import support
import test_workspace_reference as wref

#: 契约 `:1582` 的四个键（顺序无关）。
REVOKE_KEYS = {"reference_id", "revision", "state", "revoked_at"}


async def _scenario(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    source = await wref._seed_workspace(dsn, "空间源戊", "model")
    consumer = await wref._create_workspace(api, admin, "空间用戊", direction="model")
    await wref._seed_model(
        dsn, "mdl_ref_e", workspace_id=source["id"], category_id=source["category_id"]
    )
    await wref._seed_model_version(
        dsn, "mdl_ref_e", "v1", workspace_id=source["id"]
    )
    created = await wref._create_reference(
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
    reference_id = created.data["reference_id"]
    path = f"/workspaces/{consumer['id']}/references/{reference_id}"

    revoked = await api.delete(
        path, token=admin, headers=wref._write_headers('"workspace-reference-1"')
    )
    assert revoked.status == 200, revoked.raw
    assert set(revoked.data) == REVOKE_KEYS, revoked.data
    assert revoked.data["state"] == "revoked", revoked.data
    assert revoked.data["reference_id"] == reference_id, revoked.data
    assert revoked.data["revision"] == 2, revoked.data

    # 重复撤销是幂等 200（历史行不删），响应形状必须与首次完全一致
    again = await api.delete(
        path, token=admin, headers=wref._write_headers('"workspace-reference-2"')
    )
    assert again.status == 200, again.raw
    assert set(again.data) == REVOKE_KEYS, again.data
    assert again.data["state"] == "revoked", again.data
    assert again.data["revision"] == 2, again.data


def test_revoke_response_carries_state(api_db: str, monkeypatch) -> None:
    wref._run(api_db, monkeypatch, _scenario)
