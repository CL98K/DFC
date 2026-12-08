"""L4 独立 staging 阶段闭环（D-080 / D-210，契约 §9.10.3）。

worker 侧的时序是「领到租约 → staging 目标集 → 上报 `resource_update.prepared` →
起子进程按当前 active 集跑」。本文件覆盖这一段：

1. 正例：事件 202、`dfc_task_event` 落一行、控制面折叠出一份准备收据，而**更新请求仍
   停在 `preparing`**——worker 没有偷偷 `promote_ready`，何时 ready 仍归 scheduler；
2. 没有 `preparing` 更新时一条 SQL 走空：`stage_target_set` 返回 None，不发事件；
3. 材料摘要与冻结值不符 → `resource.refresh_failed`，不发事件；supervisor 那一层只
   warning、不挡步骤（fail-open on step, fail-closed on receipt）；
4. 同一租约代次重复上报 → 同一 `event_id`，服务端回吐首次回执，`revision` /
   `ready_at` 不变；
5. `event_id` 由 `(update_id, step_id, attempt, epoch)` 派生，载荷带准备授权时再叠
   `preparation_id` / `generation`：换 epoch 或换代次都换 ID；旧代次载荷再投 → 409
   （租约域 `lease.fenced`，授权域 `resource_update.preparation_fenced`）；
6. 缺 `DFC_NODE_TOKEN` → 不发事件、只 warning、返回 False；
7. 上报体与日志都不含路径与行值。
"""

from __future__ import annotations

import asyncio
import json
import uuid
import zlib
from types import SimpleNamespace

import pytest
import support

from dfc.common import jsonx, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources import execution_inputs
from dfc.runtime.resources import materialize as materialize_module
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import prepared_report, supervisor
import functools
from rt_ports import PORTS

_WorkerSupervisor = functools.partial(supervisor.WorkerSupervisor, ports=PORTS)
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

#: 造「行值不得外泄」的用例：这个值只能留在库里，绝不能进上报体或日志。
LEAK_MARKER = "payload-marker-42"
ROWS_LEAK = [{"id": 1, "amt": LEAK_MARKER}]
SNAPSHOT_LEAK = codec.pack(ROWS_LEAK)

#: 上报事件的节点身份（必须与冻结候选的 worker 一致）。
NODE_ID = "node-l4-01"
STEP_ID = "s1"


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
            db = Database(api_db, name="dfc-test-l4-prepared", min_size=1, max_size=2)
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
            return f"10.31.32.{bucket}"
    raise RuntimeError("测试用节点地址池（10.31.32.1-250）已用尽")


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
    return {"token": token_once, "key_id": created.data["key_id"]}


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
        "INSERT INTO dfc_flow_release (flow_id, release, workspace_id, status, owner, snapshot_json,"
        " created_at, promoted_at, publication_operation_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            flow_id,
            "v1",
            support.TEST_WORKSPACE_ID,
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
        (worker, attempt, epoch, f"inst-{worker}", f"lease-{worker}", execution_id, step_id),
    )


async def _stop_execution(db: Database, execution_id: str) -> None:
    """收尾：把执行置成终止态，免得留下 running 行影响同库的其它用例。"""
    await db.execute(
        "UPDATE dfc_execution SET status = 'failed', stopped_at = %s WHERE id = %s",
        (timeutil.utcnow(), execution_id),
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


async def _start_execution(api, db: Database, actor_token: str, *, flow_id: str) -> str:
    started = await api.post(
        f"/flows/{flow_id}/run", token=actor_token, body={}, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, STEP_ID)
    return execution_id


async def _prepare_update(
    api,
    db: Database,
    actor_token: str,
    *,
    flow_id: str,
    resource_id: str = "res_a",
    version_id: str = "ver_a1",
    snapshot: codec.Snapshot = SNAPSHOT_A,
) -> tuple[str, dict]:
    """种流程与资源 → 跑起来 → 受理一次资源更新 → 推进到 preparing。"""
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, flow_id, steps=[STEP_ID])
    await _seed_resource(db, resource_id, created_by=admin_id, versions=[(version_id, snapshot)])

    execution_id = await _start_execution(api, db, actor_token, flow_id=flow_id)

    accepted = await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=actor_token,
        body=_body(1, [_step_body(STEP_ID, [_target("b1", resource_id, version_id, snapshot.sha256)])]),
        headers={"Idempotency-Key": _key()},
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    first = await ru.advance_updates(db, limit=10)
    assert first["preparing"] >= 1, first
    row = await _update_row(db, execution_id, update["update_id"])
    assert row["state"] == "preparing", row
    return execution_id, update


async def _update_row(db: Database, execution_id: str, update_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT state, revision, ready_at, error_code FROM dfc_resource_update"
        " WHERE execution_id = %s AND id = %s",
        (execution_id, update_id),
    )
    assert row is not None
    return dict(row)


async def _receipts(db: Database, execution_id: str, update_id: str) -> list:
    row = await db.fetch_one(
        "SELECT preparation_receipts FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (execution_id, update_id, STEP_ID),
    )
    assert row is not None
    value = row["preparation_receipts"]
    if isinstance(value, str):
        value = json.loads(value)
    return list(value or [])


async def _event_count(db: Database, node_id: str = NODE_ID) -> int:
    return int(await db.fetch_value("SELECT count(*) FROM dfc_task_event WHERE node_id = %s", (node_id,)))


async def _stage(api, db: Database, execution_id: str, *, directory: str, epoch: int = 1):
    return await execution_inputs.stage_target_set(
        db,
        execution_id=execution_id,
        step_id=STEP_ID,
        attempt=1,
        epoch=epoch,
        worker=NODE_ID,
        directory=directory,
    )


# --------------------------------------------------------------------------- #
# 1. 正例
# --------------------------------------------------------------------------- #
def test_prepared_event_records_receipt(api_db, monkeypatch, tmp_path) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        execution_id, update = await _prepare_update(
            api, db, admin_token, flow_id="flow_l4_a"
        )
        staged = await _stage(api, db, execution_id, directory=str(tmp_path))
        assert staged is not None, "有 preparing 更新且候选齐全时必须准备出目标集"
        assert staged.update_id == update["update_id"]

        ok = await asyncio.to_thread(
            prepared_report.report_prepared,
            staged,
            node_id=NODE_ID,
            api_url=api.base_url,
            node_token=node_token,
        )
        assert ok is True, "上报必须成功"

        # 现行语义：`_stage` 命中 active 准备授权时载荷走授权域，`event_id` 在
        # `(update_id, step_id, attempt, epoch)` 之后还要叠 `preparation_id` / `generation`
        # （`prepared_report.prepared_event_id`）。不带这两个字段的旧口径只对租约域成立。
        assert staged.preparation_id, "有 active 准备授权时必须走上报的授权域"
        assert staged.generation > 0, staged.generation
        expected_event_id = prepared_report.prepared_event_id(
            update_id=staged.update_id,
            step_id=STEP_ID,
            attempt=1,
            epoch=1,
            preparation_id=staged.preparation_id,
            generation=staged.generation,
        )
        assert expected_event_id != prepared_report.prepared_event_id(
            update_id=staged.update_id, step_id=STEP_ID, attempt=1, epoch=1
        ), "授权域派生必须与旧口径（不含准备授权字段）区分开"
        events = await db.fetch_all(
            "SELECT event_id, event_type FROM dfc_task_event WHERE node_id = %s", (NODE_ID,)
        )
        assert [row["event_id"] for row in events] == [expected_event_id]
        assert events[0]["event_type"] == "resource_update.prepared"

        receipts = await _receipts(db, execution_id, staged.update_id)
        assert len(receipts) == 1, receipts
        assert receipts[0]["node_id"] == NODE_ID
        assert receipts[0]["set_manifest_sha256"] == staged.manifest_sha256
        # 材料摘要由服务端自己从冻结成员折叠进 `index_sha256`（收据不回显上报值）。
        assert len(receipts[0]["index_sha256"]) == 64
        assert (receipts[0]["attempt"], receipts[0]["epoch"]) == (1, 1)
        # 授权域收据额外绑定授权身份（契约 :1726），推进只认当期 active 那一代。
        assert receipts[0]["preparation_id"] == staged.preparation_id
        assert receipts[0]["generation"] == staged.generation

        # 关键：worker 只上报，不推进；ready 归 scheduler 的 advance_updates。
        row = await _update_row(db, execution_id, staged.update_id)
        assert row["state"] == "preparing", row
        assert row["ready_at"] is None, row

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 没有 preparing 更新
# --------------------------------------------------------------------------- #
def test_stage_is_noop_without_preparing_update(api_db, monkeypatch, tmp_path) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        await _seed_runnable_flow(db, "flow_l4_b", steps=[STEP_ID])
        execution_id = await _start_execution(api, db, admin_token, flow_id="flow_l4_b")

        staged = await _stage(api, db, execution_id, directory=str(tmp_path))
        assert staged is None
        assert await _event_count(db) == 0

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 材料摘要不符：不落收据，但也别挡步骤
# --------------------------------------------------------------------------- #
def test_material_mismatch_fails_closed_on_receipt_only(
    api_db, monkeypatch, tmp_path, caplog
) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        caplog.set_level("WARNING")
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]
        execution_id, _update = await _prepare_update(
            api, db, admin_token, flow_id="flow_l4_c"
        )

        def _fake_materialize(*_args, **_kwargs):
            # 真接缝：patch 物化模块本体（同步函数，返回带 `close()` 的句柄），不是
            # store 层那个异步替身——D-210 之后生产路径不再识别 store 层替身。
            return SimpleNamespace(
                resource_id="",
                version_id="",
                digest="0" * 64,
                index_digest="1" * 64,
                rows_digest="2" * 64,
                size_bytes=1,
                artifact_bytes=1,
                row_count=1,
                columns=("id", "amt"),
                mmap_path=str(tmp_path / "fake.mmap"),
                close=lambda: None,
            )

        monkeypatch.setattr(materialize_module, "materialize", _fake_materialize)

        with pytest.raises(ApiError) as info:
            await _stage(api, db, execution_id, directory=str(tmp_path))
        assert info.value.err == "resource.refresh_failed"
        assert await _event_count(db) == 0

        # supervisor 那一层只 warning：目标集准备失败不能把步骤挡在起跑线之前。
        sup = _WorkerSupervisor(db, "postgresql://unused/dfc", node_id=NODE_ID)
        plan = StepPlan(
            execution_id=execution_id,
            step_id=STEP_ID,
            name=STEP_ID,
            epoch=1,
            attempt=1,
            worker=NODE_ID,
        )
        await sup._stage_target_resources(plan, epoch=1)  # 不抛
        assert "目标集准备失败" in caplog.text
        assert "resource.refresh_failed" in caplog.text
        assert await _event_count(db) == 0

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4. 同代次重放
# --------------------------------------------------------------------------- #
def test_same_attempt_replay_keeps_receipt(api_db, monkeypatch, tmp_path) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        execution_id, _update = await _prepare_update(api, db, admin_token, flow_id="flow_l4_d")
        staged = await _stage(api, db, execution_id, directory=str(tmp_path))
        assert staged is not None

        first_ok = await asyncio.to_thread(
            prepared_report.report_prepared,
            staged,
            node_id=NODE_ID,
            api_url=api.base_url,
            node_token=node_token,
        )
        assert first_ok is True
        before = await _update_row(db, execution_id, staged.update_id)

        # 同一进程内 `_ATTEMPTED` 会挡住第二次；这里显式放开，模拟「进程重启后又报一次」。
        prepared_report.reset_attempted()
        second_ok = await asyncio.to_thread(
            prepared_report.report_prepared,
            staged,
            node_id=NODE_ID,
            api_url=api.base_url,
            node_token=node_token,
        )
        assert second_ok is True, "同载荷重放必须被服务端当作幂等成功"

        after = await _update_row(db, execution_id, staged.update_id)
        assert after["revision"] == before["revision"]
        assert after["ready_at"] == before["ready_at"]
        assert await _event_count(db) == 1
        assert len(await _receipts(db, execution_id, staged.update_id)) == 1

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. epoch / 准备授权代次参与 event_id；旧代次被 fencing
# --------------------------------------------------------------------------- #
def test_old_epoch_is_fenced(api_db, monkeypatch, tmp_path) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        execution_id, _update = await _prepare_update(api, db, admin_token, flow_id="flow_l4_e")
        staged = await _stage(api, db, execution_id, directory=str(tmp_path))
        assert staged is not None
        assert staged.preparation_id and staged.generation == 1, staged

        old_id = prepared_report.prepared_event_id(
            update_id=staged.update_id, step_id=STEP_ID, attempt=1, epoch=1
        )
        new_id = prepared_report.prepared_event_id(
            update_id=staged.update_id, step_id=STEP_ID, attempt=1, epoch=2
        )
        assert old_id != new_id, "epoch 必须参与 event_id 派生"
        staged_id = prepared_report.prepared_event_id(
            update_id=staged.update_id,
            step_id=STEP_ID,
            attempt=1,
            epoch=1,
            preparation_id=staged.preparation_id,
            generation=staged.generation,
        )
        assert staged_id != old_id, "代次必须参与 event_id 派生"

        # (a) 租约域：旧 epoch 的载荷（不带准备授权字段）再投必须被 lease fencing 挡下。
        await db.execute(
            "UPDATE dfc_exec_step SET epoch = 2 WHERE execution_id = %s AND step_id = %s",
            (execution_id, STEP_ID),
        )
        legacy = staged.payload(event_id=old_id, owner=NODE_ID)
        legacy.pop("preparation_id", None)
        legacy.pop("generation", None)
        rejected = await api.post(
            f"/internal/nodes/{NODE_ID}/tasks/{STEP_ID}/events",
            token=node_token,
            body=legacy,
        )
        assert rejected.status == 409, rejected.raw
        assert rejected.json["err"] == "lease.fenced", rejected.json
        assert await _event_count(db) == 0

        # (b) 授权域：控制面重建一代准备授权（旧代 revoked、新 preparation_id、代次 +1），
        #     旧代次载荷再投必须被授权域 fencing 挡下——判权只看 (preparation_id, generation)。
        renewed = await ru.authorize_preparation(
            db, execution_id, staged.update_id, STEP_ID, node_id=NODE_ID
        )
        assert renewed["generation"] == staged.generation + 1, renewed
        assert renewed["preparation_id"] != staged.preparation_id, renewed
        stale = staged.payload(event_id=str(uuid.uuid4()), owner=NODE_ID)
        conflict = await api.post(
            f"/internal/nodes/{NODE_ID}/tasks/{STEP_ID}/events",
            token=node_token,
            body=stale,
        )
        assert conflict.status == 409, conflict.raw
        assert conflict.json["err"] == "resource_update.preparation_fenced", conflict.json
        assert await _event_count(db) == 0

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. 缺令牌
# --------------------------------------------------------------------------- #
def test_missing_token_skips_report(api_db, monkeypatch, tmp_path, caplog) -> None:
    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        caplog.set_level("WARNING")
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        execution_id, _update = await _prepare_update(api, db, admin_token, flow_id="flow_l4_f")
        staged = await _stage(api, db, execution_id, directory=str(tmp_path))
        assert staged is not None

        monkeypatch.delenv(prepared_report.ENV_NODE_TOKEN, raising=False)
        monkeypatch.setenv(prepared_report.ENV_API_URL, api.base_url)
        monkeypatch.setenv(prepared_report.ENV_NODE_ID, NODE_ID)

        ok = await asyncio.to_thread(prepared_report.report_prepared, staged)
        assert ok is False
        assert await _event_count(db) == 0
        assert prepared_report.ENV_NODE_TOKEN in caplog.text

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 载荷与日志不外泄路径/行值
# --------------------------------------------------------------------------- #
def test_payload_carries_no_paths_or_row_values(api_db, monkeypatch, tmp_path, caplog) -> None:
    captured: list[dict] = []

    async def scenario(api, db: Database) -> None:
        prepared_report.reset_attempted()
        caplog.set_level("DEBUG")
        admin_token = await api.ready_token()
        await _seed_node(db, NODE_ID)
        credentials = await _issue_identity(api, admin_token, NODE_ID)
        node_token = credentials["token"]

        execution_id, _update = await _prepare_update(
            api, db, admin_token, flow_id="flow_l4_g", snapshot=SNAPSHOT_LEAK
        )
        directory = str(tmp_path / "dfc-should-not-leak")
        staged = await _stage(api, db, execution_id, directory=directory)
        assert staged is not None
        assert "dfc-should-not-leak" in staged.directory

        def _capture(url: str, token: str, payload: dict, timeout: float):
            captured.append(
                {"url": url, "token": token, "body": json.dumps(payload, ensure_ascii=False)}
            )
            return 202, {"accepted": True}

        monkeypatch.setattr(prepared_report.reporter, "_post", _capture)
        ok = prepared_report.report_prepared(
            staged, node_id=NODE_ID, api_url=api.base_url, node_token=node_token
        )
        assert ok is True
        assert len(captured) == 1

        body = captured[0]["body"]
        assert "dfc-should-not-leak" not in body
        assert LEAK_MARKER not in body
        assert "dfc-should-not-leak" not in captured[0]["url"]
        assert "dfc-should-not-leak" not in caplog.text
        assert LEAK_MARKER not in caplog.text
        # 上报体只该有契约 §9.10.3 那几项，不含 row_count / columns / 路径。
        assert "row_count" not in body
        assert "columns" not in body

        await _stop_execution(db, execution_id)

    _run(api_db, monkeypatch, scenario)
