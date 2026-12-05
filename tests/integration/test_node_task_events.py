"""任务事件通道的 `event_id` 真幂等（D-236 / 迁移 0082）集成测试。

D-235 定案时事件通道没有持久化载体：同一 `event_id` 重发一次就会被当成一条新事件重新受理，
`event_revision` / `received_at` 都跟着变；`resource_update.prepared` 还能靠
`(node_id, attempt, epoch)` + `index_sha256` 撞回同一份收据，其它类型则连「原来那条回执长
什么样」都无从判断。迁移 0082 建 `dfc_task_event`（主键 `(node_id, event_id)`）后，
`record_events` 对同 `(node_id, event_id)` 只受理一次。

覆盖：
1. 首次上报：202，`dfc_task_event` 落一行（`payload_sha256` 是 64 位小写十六进制，
   `response_json` 与返回体同形，`received_at` 与返回体同一瞬时）；
2. 同 id 同载荷重放：202，回执与首次**逐字段相同**（含 `event_revision` / `received_at`），
   表里仍只有一行、`dfc_exec_step.rev` 不变；
3. 同 id 异载荷：409 `task.event_conflict`，表里那行与步骤 rev 都不动；
4. 不同 id：正常各收一份，`dfc_exec_step.rev` 仍不被事件推进（事件只记账）；
5. 重放不被后来的 epoch 推进误判：上报后把步骤 epoch 推到 5，再重放同 id 同载荷仍是 202
   且回执不变（查重发生在 `_check_epoch` 之前，这是本卡的有意顺序）；
6. `resource_update.prepared` 重放：回执相同、收据仍一份、`revision` / `ready_at` 不涨。

契约依据：`docs/design/接口契约.md` §9.13（节点任务事件，`event_id` 由节点侧生成）、
`:221`（`task.event_conflict`）；`docs/impl/文档与实现差异.md` 的 D-235 / D-236。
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
            db = Database(api_db, name="dfc-test-task-events", min_size=1, max_size=2)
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
            return f"10.21.23.{bucket}"
    raise RuntimeError("测试用节点地址池（10.21.23.1-250）已用尽")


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
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
        " created_at, workspace_id, promoted_at, publication_operation_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, 'ws_test', %s, %s)",
        (flow_id, "v1", "running", owner, json.dumps(snapshot), now, now, operation_id),
    )


async def _start_execution(
    api, db: Database, *, token: str, flow_id: str
) -> str:
    """种一条单步流程并跑起来，返回 execution id（步骤随 run 落 `dfc_exec_step`）。"""
    await _seed_runnable_flow(db, flow_id, steps=["s1"])
    started = await api.post(
        f"/flows/{flow_id}/run", token=token, body={}, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    return started.data["id"]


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


async def _step_rev(db: Database, execution_id: str, step_id: str) -> int:
    value = await db.fetch_value(
        "SELECT rev FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    return int(value or 0)


async def _event_rows(db: Database) -> list[dict]:
    rows = await db.fetch_all(
        "SELECT node_id, event_id, task_id, execution_id, step_id, event_type,"
        " payload_sha256, response_json, received_at FROM dfc_task_event"
        " ORDER BY received_at, event_id"
    )
    return [dict(row) for row in rows]


def _plain_event(execution_id: str, event_id: str, *, progress: int = 40) -> dict:
    """普通事件的最小合法载荷：`progress` 是任意附加字段，仅用于制造「同 id 异载荷」。"""
    return {
        "type": "progress",
        "event_id": event_id,
        "execution_id": execution_id,
        "step_id": "s1",
        "epoch": 0,
        "progress": progress,
    }


async def _post_event(api, credentials: dict, execution_id: str, body: dict):
    return await api.post(
        f"/internal/nodes/{NODE_ID}/tasks/{execution_id}/events",
        body=body,
        headers=_node_headers(credentials),
    )


def _canonical(value: dict) -> str:
    """回执比对口径：键序无关的规范化 JSON。

    不比较原始字节是**有意**的：`response_json` 落在 `jsonb` 列里，PostgreSQL 的 `jsonb`
    不保留字典键插入顺序（按「长度 + 字节序」重排），所以重放回吐的字节顺序可能与首次不同，
    但字段集合与取值逐项相同 —— 这才是「同一份回执」的可判定口径。
    """
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


# --------------------------------------------------------------------------- #
# 1. 首次上报：落台账一行
# --------------------------------------------------------------------------- #
async def _scenario_first_event_records_row(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id = await _start_execution(api, db, token=admin, flow_id="flow_evt_first")

    event_id = _key()
    body = _plain_event(execution_id, event_id)
    response = await _post_event(api, credentials, execution_id, body)

    assert response.status == 202, response.raw
    assert response.data["accepted"] is True, response.data
    assert response.data["event_id"] == event_id, response.data
    assert response.data["event_type"] == "progress", response.data
    assert response.data["task_id"] == execution_id, response.data
    assert response.data["node_id"] == NODE_ID, response.data
    assert response.data["received_at"], response.data
    assert credentials["token"] not in response.raw, response.raw

    rows = await _event_rows(db)
    assert len(rows) == 1, rows
    row = rows[0]
    assert row["node_id"] == NODE_ID, row
    assert row["event_id"] == event_id, row
    assert row["task_id"] == execution_id, row
    assert row["execution_id"] == execution_id, row
    assert row["step_id"] == "s1", row
    assert row["event_type"] == "progress", row
    # 摘要必须是 64 位小写十六进制（迁移的 CHECK 也兜这一层）。
    digest = row["payload_sha256"]
    assert isinstance(digest, str) and len(digest) == 64, digest
    assert digest == digest.lower(), digest
    assert all(char in "0123456789abcdef" for char in digest), digest
    # 台账里存的就是返回给节点的 body，`received_at` 是同一瞬时。
    assert _canonical(dict(row["response_json"])) == _canonical(response.data), row["response_json"]


def test_first_event_records_row(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_first_event_records_row)


# --------------------------------------------------------------------------- #
# 2. 同 id 同载荷重放：回执不变、不新增行、不碰步骤
# --------------------------------------------------------------------------- #
async def _scenario_replay_is_identical(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id = await _start_execution(api, db, token=admin, flow_id="flow_evt_replay")

    event_id = _key()
    body = _plain_event(execution_id, event_id)
    first = await _post_event(api, credentials, execution_id, body)
    assert first.status == 202, first.raw
    rev_after_first = await _step_rev(db, execution_id, "s1")
    rows_after_first = await _event_rows(db)
    assert len(rows_after_first) == 1, rows_after_first

    second = await _post_event(api, credentials, execution_id, body)

    assert second.status == 202, second.raw
    assert _canonical(second.data) == _canonical(first.data), (first.data, second.data)
    # 重放不新增台账行、不改原有行、不推进 step rev。
    rows_after_second = await _event_rows(db)
    assert len(rows_after_second) == 1, rows_after_second
    assert rows_after_second[0] == rows_after_first[0], (rows_after_first[0], rows_after_second[0])
    assert await _step_rev(db, execution_id, "s1") == rev_after_first


def test_replay_is_identical(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_is_identical)


# --------------------------------------------------------------------------- #
# 3. 同 id 异载荷：409 task.event_conflict
# --------------------------------------------------------------------------- #
async def _scenario_same_id_other_payload_conflicts(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id = await _start_execution(api, db, token=admin, flow_id="flow_evt_conflict")

    event_id = _key()
    first = await _post_event(api, credentials, execution_id, _plain_event(execution_id, event_id))
    assert first.status == 202, first.raw
    rows_before = await _event_rows(db)
    rev_before = await _step_rev(db, execution_id, "s1")

    conflict = await _post_event(
        api, credentials, execution_id, _plain_event(execution_id, event_id, progress=90)
    )

    assert conflict.status == 409, conflict.raw
    assert conflict.err == "task.event_conflict", conflict.err
    assert event_id in conflict.message, conflict.message
    assert await _event_rows(db) == rows_before
    assert await _step_rev(db, execution_id, "s1") == rev_before


def test_same_id_other_payload_conflicts(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_same_id_other_payload_conflicts)


# --------------------------------------------------------------------------- #
# 4. 不同 id：各收一份
# --------------------------------------------------------------------------- #
async def _scenario_distinct_ids_accepted(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id = await _start_execution(api, db, token=admin, flow_id="flow_evt_distinct")

    first_id, second_id = _key(), _key()
    first = await _post_event(api, credentials, execution_id, _plain_event(execution_id, first_id))
    second = await _post_event(
        api, credentials, execution_id, _plain_event(execution_id, second_id, progress=70)
    )

    assert first.status == 202, first.raw
    assert second.status == 202, second.raw
    assert first.data["event_id"] == first_id, first.data
    assert second.data["event_id"] == second_id, second.data
    rows = await _event_rows(db)
    assert sorted(row["event_id"] for row in rows) == sorted([first_id, second_id]), rows


def test_distinct_ids_accepted(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_distinct_ids_accepted)


# --------------------------------------------------------------------------- #
# 5. 重放不被后来的 epoch 推进误判
# --------------------------------------------------------------------------- #
async def _scenario_replay_survives_epoch_advance(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id = await _start_execution(api, db, token=admin, flow_id="flow_evt_epoch")

    event_id = _key()
    body = _plain_event(execution_id, event_id)
    first = await _post_event(api, credentials, execution_id, body)
    assert first.status == 202, first.raw

    # 租约后来被推进（新的 worker 接手），旧事件的重放仍必须回原回执而不是被 fencing。
    await db.execute(
        "UPDATE dfc_exec_step SET epoch = 5 WHERE execution_id = %s AND step_id = %s",
        (execution_id, "s1"),
    )
    replay = await _post_event(api, credentials, execution_id, body)

    assert replay.status == 202, replay.raw
    assert _canonical(replay.data) == _canonical(first.data), (first.data, replay.data)
    assert len(await _event_rows(db)) == 1

    # 反向对照：同一载荷换一个 event_id 就成了新事件，会被新 epoch 正常 fencing。
    fenced = await _post_event(api, credentials, execution_id, _plain_event(execution_id, _key()))
    assert fenced.status == 409, fenced.raw
    assert fenced.err == "lease.fenced", fenced.err


def test_replay_survives_epoch_advance(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_survives_epoch_advance)


# --------------------------------------------------------------------------- #
# 6. prepared 事件重放：收据一份、revision 与 ready_at 都不涨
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


def _target(binding_id: str, resource_id: str, version_id: str, sha256: str) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "resource_version_id": version_id,
        "sha256": sha256,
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
        body={
            "expected_revision": 1,
            "steps": [
                {
                    "step_id": "s1",
                    "expected_scope_revision": 1,
                    "target_resources": [
                        _target("b1", resource_id, version_id, snapshot.sha256)
                    ],
                }
            ],
        },
        headers={"Idempotency-Key": _key()},
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    first = await ru.advance_updates(db, limit=10)
    assert first["preparing"] >= 1, first
    row = await _update_row(db, execution_id, update["update_id"])
    assert row["state"] == "preparing", row
    return execution_id, update


async def _prepared_body(db: Database, update: dict, *, event_id: str) -> dict:
    step = next(item for item in update["steps"] if item["step_id"] == "s1")
    target_set = await _set_row(db, step["target_resource_set_id"])
    return {
        "type": "resource_update.prepared",
        "event_id": event_id,
        "execution_id": update["execution_id"],
        "step_id": "s1",
        "update_id": update["update_id"],
        "attempt": 1,
        "epoch": 1,
        "owner": NODE_ID,
        "manifest_sha256": target_set["manifest_sha256"],
        "material": {
            "sha256": _material_digest([("b1", SHA_A)]),
            "size": SNAPSHOT_A.size_bytes,
            "codec_version": codec.FORMAT_VERSION,
            "canonical_order_sha256": _order_sha(),
        },
        "indexes": _index_entries("b1"),
    }


async def _scenario_prepared_replay_keeps_receipt(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await _seed_node(db, NODE_ID)
    credentials = await _issue_identity(api, admin, NODE_ID)
    execution_id, update = await _prepare_update(api, db, admin, flow_id="flow_evt_prepared")
    update_id = update["update_id"]
    before = await _update_row(db, execution_id, update_id)
    body = await _prepared_body(db, update, event_id=_key())

    first = await _post_event(api, credentials, execution_id, body)
    assert first.status == 202, first.raw
    assert first.data["resource_update"]["update_id"] == update_id, first.data
    receipts_after_first = await _receipts(db, execution_id, update_id, "s1")
    assert len(receipts_after_first) == 1, receipts_after_first
    mid = await _update_row(db, execution_id, update_id)
    assert mid["revision"] == before["revision"] + 1, (before, mid)

    second = await _post_event(api, credentials, execution_id, body)

    assert second.status == 202, second.raw
    assert _canonical(second.data) == _canonical(first.data), (first.data, second.data)
    # 重放不二次记账：收据仍一份，revision 与 ready_at 都不动。
    assert await _receipts(db, execution_id, update_id, "s1") == receipts_after_first
    after = await _update_row(db, execution_id, update_id)
    assert after["revision"] == mid["revision"], (mid, after)
    assert after["ready_at"] == mid["ready_at"], (mid, after)
    assert len(await _event_rows(db)) == 1


def test_prepared_replay_keeps_receipt(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_prepared_replay_keeps_receipt)
