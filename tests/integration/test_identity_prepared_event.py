"""`resource_update.prepared` 事件收据通道（D-210 ③ 的服务端一半）集成测试。

D-210 把「准备结果上报」接到**既有**的节点事件通道
（`POST /api/v1/internal/nodes/{id}/tasks/{task}/events`），不再另开一个回执端点：
worker 用自己那张节点身份令牌上报一份准备收据，控制面核验后记账，何时 `ready` 仍由
执行的推进器决定（契约 §9.10.3 `docs/design/接口契约.md:1697`：「worker 的报告本身
不直接推进 ready」）。

覆盖：
1. 正例：202，返回体带 `resource_update` 摘要（`update_id` / `step_id` /
   `set_manifest_sha256` / `index_sha256` / `ready_at`），收据落库、步骤仍 `preparing`
   （**没有被事件推进成 ready**）；
2. 索引核验 `verified: false` → 400 `common.bad_param`，一份收据都不落；
3. `manifest_sha256` 改一位 → 409 `resource_update.receipt_conflict`；
4. 旧 `epoch` / 旧 `attempt` → 409 `lease.fenced`；
5. 同一租约代次给出**内容不同**的准备证明 → 409 `task.event_conflict`
   （同一 `(node_id, attempt, epoch)` 只认一份证明）；顺带验「材料摘要本身不符」仍是
   409 `resource_update.receipt_conflict`（材料账目先于证明身份被核验）；
6. 超过 16 KiB 的事件 → 400 `common.bad_param`，整份拒绝；
7. 同载荷重放两次 → 第二次返回同样的摘要、revision 不涨、`ready_at` 不变、库里仍只有
   一份收据。

契约依据：`docs/design/接口契约.md:1697`（§9.10.3 第 2 步与事件上限）、`:221`
（`task.event_conflict`）、`:228`（`resource_update.receipt_conflict`）。
"""

from __future__ import annotations

import json
import uuid
import zlib

import support

from dfc.common import jsonx, timeutil
from dfc.runtime.resources import codec
from dfc.services.exec import resource_update as ru
from dfc.store.pg import Database
from dfc.web.handlers import flow as flow_handlers
from dfc.web.handlers.ext import exec_resource_updates as exec_ru_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers

DOMAIN_ROUTES = (
    list(flow_handlers.ROUTES)
    + list(exec_ru_handlers.ROUTES)
    + list(node_identity_handlers.ROUTES)
)

#: `content_hash` 只是形状占位（与同域其它集成测试同款）。
SHA_ZERO = "0" * 64

ROWS_A = [{"id": 1, "amt": 10}, {"id": 2, "amt": 20}]
SNAPSHOT_A = codec.pack(ROWS_A)
SHA_A = SNAPSHOT_A.sha256

#: 上报事件的节点身份（必须与冻结候选的 worker 一致）。
NODE_ID = "node-01"


# --------------------------------------------------------------------------- #
# 运行器与种子（与既有同域集成测试同款）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    existing = {pattern for pattern, _ in app_module.ROUTES}
    merged = [item for item in DOMAIN_ROUTES if item[0] not in existing]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            db = Database(api_db, name="dfc-test-identity-prepared", min_size=1, max_size=2)
            await db.open()
            try:
                await scenario(api, db)
            finally:
                await db.close()

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


#: 本进程已分配过的测试地址桶（1..250），避免撞 `uq_node_ip`。
_USED_IP_BUCKETS: set[int] = set()


def _seeded_ip(node_id: str) -> str:
    start = zlib.crc32(node_id.encode("utf-8")) % 250
    for offset in range(250):
        bucket = (start + offset) % 250 + 1
        if bucket not in _USED_IP_BUCKETS:
            _USED_IP_BUCKETS.add(bucket)
            return f"10.21.22.{bucket}"
    raise RuntimeError("测试用节点地址池（10.21.22.1-250）已用尽")


async def _seed_node(db: Database, node_id: str) -> None:
    # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密，占位形似即可。
    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version, registered_at,"
        " install_dir, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点 {node_id}", _seeded_ip(node_id), "pending", 1, 0, "1.0.0", timeutil.now()),
    )


async def _issue_identity(api, admin_token: str, node_id: str) -> dict:
    """签发该节点的独立 Bearer token（`POST /nodes/{id}/identities`，CAS 必带 revision）。"""
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin_token,
        body={"allowed_roles": ["worker"], "expected_identity_set_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.json
    token_once = created.data["token_once"]
    assert isinstance(token_once, str) and token_once
    return {
        "token": token_once,
        "key_id": created.data["key_id"],
        "principal_id": created.data["principal_id"],
    }


def _node_headers(credentials: dict) -> dict:
    return {
        "Authorization": f"Bearer {credentials['token']}",
        "X-Node-Key-Id": credentials["key_id"],
    }


async def _seed_resource(
    db: Database,
    resource_id: str,
    *,
    created_by: str,
    versions: list[tuple[str, codec.Snapshot]],
) -> None:
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        (
            resource_id,
            f"资源-{resource_id}-{uuid.uuid4().hex[:6]}",
            "upload",
            created_by,
            timeutil.fmt(),
            None,
            "ws_test",
        ),
    )
    for index, (version_id, snapshot) in enumerate(versions, start=1):
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                resource_id,
                index,
                snapshot.payload,
                snapshot.sha256,
                snapshot.size_bytes,
                snapshot.row_count,
                json.dumps(list(snapshot.columns), ensure_ascii=False),
                created_by,
                timeutil.fmt(),
            ),
        )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s",
        (versions[-1][0], resource_id),
    )


async def _seed_runnable_flow(
    db: Database, flow_id: str, *, steps: list[str], owner: str = "admin"
) -> None:
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = %s", (owner,))
    now = timeutil.utcnow()
    operation_id = f"op_{flow_id}"
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, promoted_at, created_at,"
        " updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
        (flow_id, f"流程 {flow_id}", "published", "v1", owner, now, now, now),
    )
    for step_id in steps:
        await db.execute(
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, x, y, w, h)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (flow_id, step_id, f"节点 {step_id}", "transform", 0.0, 0.0, 160.0, 80.0),
        )
    await db.execute(
        "INSERT INTO dfc_publication_operation (id, workspace_id, asset_kind, asset_id,"
        " version, requested_by, frozen_draft_revision, content_hash,"
        " settings_snapshot_json, candidate_nodes_json, phase, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s)",
        (
            operation_id,
            "ws_test",
            "flow",
            flow_id,
            "v1",
            admin_id,
            1,
            SHA_ZERO,
            "{}",
            "[]",
            "completed",
            now,
            now,
        ),
    )
    snapshot = {
        "flow_id": flow_id,
        "release_id": "v1",
        "run_id": f"run_{uuid.uuid4().hex[:12]}",
        "nodes": [
            {"step_id": step_id, "name": f"节点 {step_id}", "kind": "transform"}
            for step_id in steps
        ],
    }
    # `dfc_flow_release.workspace_id` 是 NOT NULL 且 FK 回空间（`base.sql:1113-1128`、
    # `:6065-6069`）：发布记录必须带发布时冻结的空间，实现侧取的是 flow 头的
    # `workspace_id`（`dfc/services/release/release.py:222-224`）。
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, workspace_id, status, owner,"
        " snapshot_json, created_at, promoted_at, publication_operation_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            flow_id,
            "v1",
            "ws_test",
            "running",
            owner,
            json.dumps(snapshot),
            now,
            now,
            operation_id,
        ),
    )


async def _mark_step_running(
    db: Database,
    execution_id: str,
    step_id: str,
    *,
    worker: str = NODE_ID,
    attempt: int = 1,
    epoch: int = 1,
) -> None:
    # `owner_instance_id` 必须一起写：实例标识为空时收据无法与租约比对（D-080）。
    await db.execute(
        "UPDATE dfc_exec_step SET status = 'running', worker = %s, attempt = %s, epoch = %s,"
        " owner_instance_id = %s, lease_id = %s"
        " WHERE execution_id = %s AND step_id = %s",
        (
            worker,
            attempt,
            epoch,
            f"inst-{worker}",
            f"lease-{worker}",
            execution_id,
            step_id,
        ),
    )


def _target(binding_id: str, resource_id: str, version_id: str, sha256: str) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "resource_version_id": version_id,
        "sha256": sha256,
    }


def _body(expected_revision: int, steps: list[dict]) -> dict:
    return {"expected_revision": expected_revision, "steps": steps}


def _step_body(step_id: str, targets: list[dict], *, scope_revision: int = 1) -> dict:
    return {
        "step_id": step_id,
        "expected_scope_revision": scope_revision,
        "target_resources": targets,
    }


async def _set_row(db: Database, set_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT id, members, manifest_sha256 FROM dfc_execution_resource_set WHERE id = %s",
        (set_id,),
    )
    assert row is not None, f"资源集 {set_id} 不存在"
    return dict(row)


async def _update_row(db: Database, execution_id: str, update_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT state, revision, ready_at, error_code, reason FROM dfc_resource_update"
        " WHERE execution_id = %s AND id = %s",
        (execution_id, update_id),
    )
    assert row is not None
    return dict(row)


async def _step_row(db: Database, execution_id: str, update_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT state, preparation_receipts FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (execution_id, update_id, step_id),
    )
    assert row is not None
    return dict(row)


async def _receipts(db: Database, execution_id: str, update_id: str, step_id: str) -> list:
    row = await _step_row(db, execution_id, update_id, step_id)
    receipts = row["preparation_receipts"]
    if isinstance(receipts, str):
        receipts = json.loads(receipts)
    return list(receipts or [])


# --------------------------------------------------------------------------- #
# 事件载荷：与 `record_prepared_receipt` 的校验口径一一对应
# --------------------------------------------------------------------------- #
def _material_digest(pairs: list[tuple[str, str]]) -> str:
    rows = [
        {"binding_id": binding_id, "payload_sha256": sha256}
        for binding_id, sha256 in pairs
    ]
    rows.sort(key=lambda item: item["binding_id"])
    return jsonx.canonical_digest(rows)


def _index_entries(*binding_ids: str) -> list[dict]:
    """索引核验记录；合同真值是 `_binding_member` 写的 `canonical_digest({})`。"""
    contract = jsonx.canonical_digest({})
    return [
        {"binding_id": binding_id, "index_contract_sha256": contract, "verified": True}
        for binding_id in binding_ids
    ]


def _order_sha(columns: list[str] | None = None) -> str:
    return jsonx.canonical_digest({"order": [list(columns or SNAPSHOT_A.columns)]})


async def _prepare_update(
    api,
    db: Database,
    node_token: str,
    *,
    flow_id: str,
    resource_id: str = "res_a",
    version_id: str = "ver_a1",
    snapshot: codec.Snapshot = SNAPSHOT_A,
) -> tuple[str, dict]:
    """种流程与资源 → 跑起来 → 受理一次资源更新 → 推进到 preparing。"""
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, flow_id, steps=["s1"])
    await _seed_resource(db, resource_id, created_by=admin_id, versions=[(version_id, snapshot)])

    started = await api.post(
        f"/flows/{flow_id}/run", token=node_token, body={}, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")

    accepted = await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=node_token,
        body=_body(1, [_step_body("s1", [_target("b1", resource_id, version_id, snapshot.sha256)])]),
        headers={"Idempotency-Key": _key()},
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    first = await ru.advance_updates(db, limit=10)
    assert first["preparing"] >= 1, first
    row = await _update_row(db, execution_id, update["update_id"])
    assert row["state"] == "preparing", row
    return execution_id, update


async def _event_body(
    db: Database,
    update: dict,
    *,
    event_id: str | None = None,
    material_sha256: str | None = None,
    order_sha256: str | None = None,
    **overrides,
) -> dict:
    """按该步骤真实的冻结事实拼一份合法事件载荷，`overrides` 用来造错。"""
    step = next(item for item in update["steps"] if item["step_id"] == "s1")
    target_set = await _set_row(db, step["target_resource_set_id"])
    body = {
        "type": "resource_update.prepared",
        "event_id": event_id or _key(),
        "execution_id": update["execution_id"],
        "step_id": "s1",
        "update_id": update["update_id"],
        "attempt": 1,
        "epoch": 1,
        "owner": NODE_ID,
        "manifest_sha256": target_set["manifest_sha256"],
        "material": {
            "sha256": material_sha256 or _material_digest([("b1", SHA_A)]),
            "size": SNAPSHOT_A.size_bytes,
            "codec_version": codec.FORMAT_VERSION,
            "canonical_order_sha256": order_sha256 or _order_sha(),
        },
        "indexes": _index_entries("b1"),
    }
    body.update(overrides)
    return body


async def _post_event(api, credentials: dict, execution_id: str, body: dict):
    return await api.post(
        f"/internal/nodes/{NODE_ID}/tasks/{execution_id}/events",
        body=body,
        headers=_node_headers(credentials),
    )


# --------------------------------------------------------------------------- #
# 1. 正例：收据落库，但事件本身不推进 ready
# --------------------------------------------------------------------------- #
async def _scenario_records_receipt(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_ok"
    )
    update_id = update["update_id"]
    before = await _update_row(db, execution_id, update_id)

    response = await _post_event(api, credentials, execution_id, await _event_body(db, update))

    assert response.status == 202, response.raw
    assert response.data["accepted"] is True, response.data
    summary = response.data["resource_update"]
    assert set(summary) == {
        "update_id",
        "step_id",
        "set_manifest_sha256",
        "index_sha256",
        "ready_at",
    }, summary
    assert summary["update_id"] == update_id, summary
    assert summary["step_id"] == "s1", summary
    assert len(summary["index_sha256"]) == 64, summary
    assert summary["ready_at"], summary

    # 事件只记账：收据进库、步骤仍在 preparing，状态没被上报推进成 ready。
    receipts = await _receipts(db, execution_id, update_id, "s1")
    assert len(receipts) == 1, receipts
    stored = receipts[0]
    assert stored["node_id"] == NODE_ID, stored
    assert stored["set_manifest_sha256"] == summary["set_manifest_sha256"], stored
    assert stored["index_sha256"] == summary["index_sha256"], stored
    step = await _step_row(db, execution_id, update_id, "s1")
    assert step["state"] == "preparing", step
    after = await _update_row(db, execution_id, update_id)
    assert after["state"] == "preparing", after
    assert after["revision"] == before["revision"] + 1, after

    # 响应体里不能出现明文材料以外的秘密（节点令牌、口令类字段都不该回显）。
    text = response.raw
    assert credentials["token"] not in text, text


def test_prepared_event_records_receipt(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_records_receipt)


# --------------------------------------------------------------------------- #
# 2. 索引核验未通过 → 400，不落库
# --------------------------------------------------------------------------- #
async def _scenario_rejects_unverified(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_unverified"
    )
    update_id = update["update_id"]
    before = await _update_row(db, execution_id, update_id)

    indexes = _index_entries("b1")
    indexes[0]["verified"] = False
    response = await _post_event(
        api, credentials, execution_id, await _event_body(db, update, indexes=indexes)
    )

    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.err
    assert await _receipts(db, execution_id, update_id, "s1") == []
    assert (await _update_row(db, execution_id, update_id))["revision"] == before["revision"]


def test_prepared_event_rejects_unverified_index(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_unverified)


# --------------------------------------------------------------------------- #
# 3. 清单改一位 → 409 receipt_conflict
# --------------------------------------------------------------------------- #
async def _scenario_rejects_manifest(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_manifest"
    )
    update_id = update["update_id"]

    body = await _event_body(db, update)
    flipped = body["manifest_sha256"]
    flipped = ("1" if flipped[0] != "1" else "2") + flipped[1:]
    response = await _post_event(
        api, credentials, execution_id, {**body, "manifest_sha256": flipped}
    )

    assert response.status == 409, response.raw
    assert response.err == "resource_update.receipt_conflict", response.err
    assert await _receipts(db, execution_id, update_id, "s1") == []


def test_prepared_event_rejects_manifest_mismatch(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_manifest)


# --------------------------------------------------------------------------- #
# 4. 旧租约代次 → lease.fenced
# --------------------------------------------------------------------------- #
async def _scenario_rejects_stale_lease(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_lease"
    )
    update_id = update["update_id"]

    # epoch 落后：`_check_epoch` 直接 fence。
    stale_epoch = await _post_event(
        api, credentials, execution_id, await _event_body(db, update, epoch=0)
    )
    assert stale_epoch.status == 409, stale_epoch.raw
    assert stale_epoch.err == "lease.fenced", stale_epoch.err

    # epoch 对但 attempt 落后：冻结候选与步骤行内租约不一致，同样 fence。
    stale_attempt = await _post_event(
        api, credentials, execution_id, await _event_body(db, update, attempt=0)
    )
    assert stale_attempt.status == 409, stale_attempt.raw
    assert stale_attempt.err == "lease.fenced", stale_attempt.err

    assert await _receipts(db, execution_id, update_id, "s1") == []


def test_prepared_event_rejects_stale_lease(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_stale_lease)


# --------------------------------------------------------------------------- #
# 5. 同一租约代次的两份不同证明 → 409 task.event_conflict
# --------------------------------------------------------------------------- #
async def _scenario_rejects_second_proof(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_conflict"
    )
    update_id = update["update_id"]

    first = await _post_event(api, credentials, execution_id, await _event_body(db, update))
    assert first.status == 202, first.raw
    revision = (await _update_row(db, execution_id, update_id))["revision"]

    # 同一 (node_id, attempt, epoch) 的第二份证明：载荷本身合法（顺序摘要不同只影响
    # 证明身份，不影响材料账目），但不是同一份证明 ⇒ 409，绝不静默替换。
    second = await _post_event(
        api, credentials, execution_id,
        await _event_body(db, update, order_sha256=_order_sha(["amt", "id"])),
    )
    assert second.status == 409, second.raw
    assert second.err == "task.event_conflict", second.err
    assert await _receipts(db, execution_id, update_id, "s1") != []
    assert len(await _receipts(db, execution_id, update_id, "s1")) == 1
    assert (await _update_row(db, execution_id, update_id))["revision"] == revision

    # 材料摘要本身不符时，材料账目先被核验：仍是 409，但码是 receipt_conflict。
    bad_material = await _post_event(
        api, credentials, execution_id,
        await _event_body(db, update, material_sha256="9" * 64),
    )
    assert bad_material.status == 409, bad_material.raw
    assert bad_material.err == "resource_update.receipt_conflict", bad_material.err


def test_prepared_event_rejects_second_proof(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_second_proof)


# --------------------------------------------------------------------------- #
# 6. 超过 16 KiB 的事件整份拒绝
# --------------------------------------------------------------------------- #
async def _scenario_rejects_oversized(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_big"
    )
    update_id = update["update_id"]

    body = await _event_body(db, update)
    body["indexes"] = [{**body["indexes"][0], "note": "x" * 20000}]
    response = await _post_event(api, credentials, execution_id, body)

    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.err
    assert await _receipts(db, execution_id, update_id, "s1") == []


def test_prepared_event_rejects_oversized(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_oversized)


# --------------------------------------------------------------------------- #
# 7. 同载荷重放 → 同一份收据，不涨 revision、不改 ready_at
# --------------------------------------------------------------------------- #
async def _scenario_replay_is_stable(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(
        api, db, admin, flow_id="flow_prepared_replay"
    )
    update_id = update["update_id"]

    body = await _event_body(db, update)
    first = await _post_event(api, credentials, execution_id, body)
    assert first.status == 202, first.raw
    revision = (await _update_row(db, execution_id, update_id))["revision"]

    replay = await _post_event(api, credentials, execution_id, dict(body))
    assert replay.status == 202, replay.raw
    assert replay.data["resource_update"] == first.data["resource_update"], replay.data

    assert (await _update_row(db, execution_id, update_id))["revision"] == revision
    receipts = await _receipts(db, execution_id, update_id, "s1")
    assert len(receipts) == 1, receipts
    assert receipts[0]["ready_at"] == first.data["resource_update"]["ready_at"]


def test_prepared_event_replay_is_stable(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_is_stable)
