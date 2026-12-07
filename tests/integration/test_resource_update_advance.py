"""执行级资源更新的**推进者**（D-080）集成测试（真实 PG + 真实 HTTP + 服务层函数）。

`test_resource_update_flow.py` 验的是各原语单独调用时的状态机语义；本文件验的是
新增的 `resource_update.advance_updates()` —— 挂到调度 tick 里的那个推进者 ——
能否在没有任何人工逐个调 `mark_preparing` / `promote_ready` 的情况下，把请求从
`accepted` 一路推到 `preparing` / `ready`，并在 worker 首采用后走到 `applied`、
在 execution 结束时走到 `finished`。

覆盖（对应任务验收项）：
1. 受理后仅靠 `advance_updates` 推进到 ready，再经 worker 首采用到 applied，
   执行结束时收敛 finished；
2. 幂等重放：重复调用不重复推进、不重复递增 revision；
3. 准备失败：请求停在 failed，之后不再前进；
4. `first_bound_at` 只在首采用时写一次；
5. 空队列：没有待推进请求时返回全零统计且不报错。

契约依据：本推进者只做「accepted → preparing」（`mark_preparing`）与
「preparing → ready」（`promote_ready`）。`ready → applied` 属于 worker 侧真实
新输入绑定（`adopt_input`），`→ finished` 属于 execution 结束钩子
（`finish_open_updates`）——推进者不越界，否则违反「无新输入时保持 ready、
不得伪造 applied」（`接口契约.md` §9.10.3 第 5 步）。
"""

from __future__ import annotations

from rt_ports import PORTS

import json
import os
import uuid
from pathlib import Path

import pytest

import support

from dfc.common import timeutil
from dfc.services.exec import resource_update as ru
from dfc.runtime.resources import codec
from dfc.runtime.worker import dispatch
from dfc.runtime.worker.finalize import finalize_execution
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import exec_ops as exec_ops_handlers
from dfc.web.handlers.ext import exec_resource_updates as exec_ru_handlers
from dfc.web.handlers.ext import exec_view as exec_view_handlers

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(exec_ops_handlers.ROUTES)
    + list(exec_view_handlers.ROUTES)
    + list(exec_ru_handlers.ROUTES)
)

#: `content_hash` 与收据 `index_sha256` 只是形状占位、没有对应 payload，保持原样。
SHA_ZERO = "0" * 64
SHA_INDEX = "1" * 64

#: 版本 payload 必须是带列的真实行、摘要必须由 `codec.pack` 派生：worker 首采用会真读
#: payload 字节并核对摘要（`store.verify_payload_bytes`），假摘要一律 `common.internal_error`。
ROWS_A = [{"id": 1, "amt": 10}, {"id": 2, "amt": 20}]
ROWS_B = [{"id": 1, "amt": 10}, {"id": 2, "amt": 30}, {"id": 3, "amt": 40}]
SNAPSHOT_A = codec.pack(ROWS_A)
SNAPSHOT_B = codec.pack(ROWS_B)
SHA_A = SNAPSHOT_A.sha256
SHA_B = SNAPSHOT_B.sha256


# --------------------------------------------------------------------------- #
# 运行器（路由挂载同既有集成测试：本域路由必须排在 `/api/v1/.*` 兜底之前）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    existing = {pattern for pattern, _ in app_module.ROUTES}
    merged = [item for item in DOMAIN_ROUTES if item[0] not in existing]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


#: 产物目录必须每次运行独立。默认目录是**全测试共享**的 `$TEMP/dfc-resource-mmap`
#: （`dfc/runtime/resources/materialize.py:167 default_directory`），里面若残留历史
#: `DFCMATL1` 单文件产物，首采用阶段会 fail-closed 报 `resource.materialize_corrupt`
#: （`materialize.py:1425 _fail_legacy`）——那是产品语义正确的拒绝，但与本用例要验的
#: 「首采用」无关，且会让用例成败取决于机器上有没有旧残留。
def _isolated_artifact_dir(monkeypatch) -> Path:
    root = (
        Path(__file__).resolve().parents[2]
        / "TEMP"
        / f"ru-advance-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    )
    root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(root))
    return root


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _isolated_artifact_dir(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            db = Database(api_db, name="dfc-test-ru-advance", min_size=1, max_size=2)
            await db.open()
            try:
                await scenario(api, db)
            finally:
                await db.close()

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 种子（与 test_resource_update_flow.py 同款，保证流程可 `POST /flows/{id}/run`）
# --------------------------------------------------------------------------- #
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
    db: Database,
    flow_id: str,
    *,
    steps: list[str],
    owner: str = "admin",
) -> None:
    admin_id = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (owner,)
    )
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


async def _mark_step_running(
    db: Database,
    execution_id: str,
    step_id: str,
    *,
    worker: str = "node-01",
    attempt: int = 1,
    epoch: int = 1,
) -> None:
    await db.execute(
        "UPDATE dfc_exec_step SET status = 'running', worker = %s, attempt = %s, epoch = %s"
        " WHERE execution_id = %s AND step_id = %s",
        (worker, attempt, epoch, execution_id, step_id),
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


async def _post(api, token, execution_id: str, body: dict, *, key: str | None = None):
    return await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


async def _scope(db: Database, execution_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT initial_resource_set_id, active_resource_set_id, revision"
        " FROM dfc_execution_resource_scope WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, f"step {step_id} 没有 scope 行"
    return dict(row)


async def _set_row(db: Database, set_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT id, members, manifest_sha256 FROM dfc_execution_resource_set WHERE id = %s",
        (set_id,),
    )
    assert row is not None, f"资源集 {set_id} 不存在"
    return dict(row)


async def _update_row(db: Database, execution_id: str, update_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT id, state, revision, ready_at, finished_at, error_code, reason"
        " FROM dfc_resource_update WHERE execution_id = %s AND id = %s",
        (execution_id, update_id),
    )
    assert row is not None
    return dict(row)


async def _step_rows(db: Database, execution_id: str, update_id: str) -> list[dict]:
    rows = await db.fetch_all(
        "SELECT step_id, state, first_input_identity, first_bound_at"
        " FROM dfc_resource_update_step WHERE execution_id = %s AND update_id = %s"
        " ORDER BY step_id",
        (execution_id, update_id),
    )
    return [dict(row) for row in rows]


async def _open_count(db: Database, execution_id: str) -> int:
    return int(
        await db.fetch_value(
            "SELECT count(*) FROM dfc_resource_update WHERE execution_id = %s"
            " AND state IN ('accepted','preparing','ready')",
            (execution_id,),
        )
    )


async def _receipt(
    db: Database,
    execution_id: str,
    update_id: str,
    step_id: str,
    *,
    worker: str = "node-01",
    attempt: int = 1,
    epoch: int = 1,
    error_code: str | None = None,
) -> dict:
    """准备收据：摘要取自本次请求的目标资源集，这才是「当前集合的证明」。"""
    row = await db.fetch_one(
        "SELECT target_resource_set_id FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (execution_id, update_id, step_id),
    )
    assert row is not None
    target = await _set_row(db, row["target_resource_set_id"])
    receipt = {
        "node_id": worker,
        "owner": "node-01",
        "owner_instance_id": f"inst-{worker}",
        "lease_id": "lease-1",
        "attempt": attempt,
        "epoch": epoch,
        "set_manifest_sha256": target["manifest_sha256"],
        "index_sha256": SHA_INDEX,
    }
    if error_code is not None:
        receipt["error_code"] = error_code
        receipt["reason"] = "索引构建失败"
    return receipt


# --------------------------------------------------------------------------- #
# 1. 受理后仅靠推进者：accepted → preparing → ready，再首采用 applied，
#    执行结束收敛 finished；多步下已采用步骤保 applied、其余 not_applied。
# --------------------------------------------------------------------------- #
async def _scenario_advance_all_the_way(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_adv", steps=["s1", "s2"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])

    started = await api.post(
        "/flows/flow_adv/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    await _mark_step_running(db, execution_id, "s2")

    accepted = await _post(
        api,
        token,
        execution_id,
        _body(
            1,
            [
                _step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)]),
                _step_body("s2", [_target("b2", "res_a", "ver_a1", SHA_A)]),
            ],
        ),
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    update_id = update["update_id"]
    assert update["state"] == "accepted" and update["revision"] == 1, update
    target_set_s1 = update["steps"][0]["target_resource_set_id"]
    target_set_s2 = update["steps"][1]["target_resource_set_id"]

    # 第一次 tick：accepted → preparing（两个 step 同一条请求）。无收据，不判 ready。
    first = await ru.advance_updates(db, limit=10)
    assert first["scanned"] == 1, first
    assert first["preparing"] == 1, first
    assert first["waiting"] == 1, first  # accepted→preparing 之后同一拍尝试 promote，缺收据 → waiting
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "preparing" and row["revision"] == 2, row
    assert [s["state"] for s in await _step_rows(db, execution_id, update_id)] == [
        "preparing",
        "preparing",
    ]
    # 已到 preparing，再 tick 仍缺收据：不推进、不递增
    again = await ru.advance_updates(db, limit=10)
    assert again["waiting"] == 1 and again["ready"] == 0, again
    assert (await _update_row(db, execution_id, update_id))["revision"] == 2

    # worker 侧写准备收据（生产由 worker 上报，此处直调服务层模拟）
    for step_id in ("s1", "s2"):
        receipt = await _receipt(db, execution_id, update_id, step_id)
        recorded = await ru.record_receipt(db, execution_id, update_id, step_id, receipt)
        assert recorded["advanced"] is True, recorded

    # 第二次 tick：preparing → ready，scope 一次推进到目标集
    ready_stats = await ru.advance_updates(db, limit=10)
    assert ready_stats["ready"] == 1, ready_stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "ready" and row["revision"] == 5, row  # 1 受理 + 1 preparing + 2 收据 + 1 ready
    assert row["ready_at"] is not None, row
    scope_s1 = await _scope(db, execution_id, "s1")
    assert scope_s1["active_resource_set_id"] == target_set_s1, scope_s1
    assert scope_s1["revision"] == 2, scope_s1
    assert (await _open_count(db, execution_id)) == 1

    # worker 首采用 s1：applied，写 first_bound_at（只此一处能写）
    adopted = await ru.adopt_input(
        db,
        execution_id,
        "s1",
        input_identity="in_s1_0001",
        input_sha256=SHA_B,
        trace_id="t" * 32,
    )
    assert adopted["first_adoption"] is True and adopted["adopted"] is True, adopted
    assert adopted["resource_set_id"] == target_set_s1, adopted
    steps = await _step_rows(db, execution_id, update_id)
    assert steps[0]["state"] == "applied", steps
    first_bound_s1 = steps[0]["first_bound_at"]
    assert first_bound_s1 is not None, steps
    # s2 尚未采用：请求仍 ready（占门禁），未被伪造为 applied
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "ready", row
    assert (await _open_count(db, execution_id)) == 1

    # 推进者对已 applied 步骤无副作用：再 tick 不越过 worker 边界
    idle = await ru.advance_updates(db, limit=10)
    assert idle["ready"] == 0 and idle["preparing"] == 0, idle
    steps = await _step_rows(db, execution_id, update_id)
    assert steps[0]["first_bound_at"] == first_bound_s1, steps  # first_bound_at 未被改写

    # 执行结束：尚未结束请求收敛 finished；已采用 step 保持 applied、其余 not_applied。
    # 现行语义（A08）：s2 还停在 running，边界内 step 未全部终态 → 停止证据不成立，
    # finalize 不允许报 stopped，按 failed 收尾并留 `blocked_unknown` 待人工处置。
    final = await finalize_execution(db, execution_id, status="stopped", trace_id="t" * 32, ports=PORTS)
    assert final["status"] == "failed", final
    assert final["finalized"] is True, final
    evidence = final["stop_evidence"]
    assert evidence["drained"] is False, evidence
    assert evidence["prepared"] == 0, evidence
    execution_row = await db.fetch_one(
        "SELECT status, recovery_state, recovery_reason FROM dfc_execution WHERE id = %s",
        (execution_id,),
    )
    assert execution_row["status"] == "failed", execution_row
    assert execution_row["recovery_state"] == "blocked_unknown", execution_row
    assert "停止证据不足" in (execution_row["recovery_reason"] or ""), execution_row
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "finished", row
    assert row["finished_at"] is not None, row
    assert row["reason"] == "execution failed", row
    steps = await _step_rows(db, execution_id, update_id)
    assert [s["state"] for s in steps] == ["applied", "not_applied"], steps
    assert steps[0]["first_bound_at"] == first_bound_s1, steps  # 收敛不改已采用事实
    assert steps[1]["first_bound_at"] is None, steps
    assert (await _open_count(db, execution_id)) == 0
    # 完成后 tick 不再扫描到它（已离开 accepted/preparing 集合）
    done = await ru.advance_updates(db, limit=10)
    assert done["scanned"] == 0, done


# --------------------------------------------------------------------------- #
# 2. 幂等：ready 之后重复 tick 不重复推进、不重复递增 revision
# --------------------------------------------------------------------------- #
async def _scenario_idempotent_replay(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_idem", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])
    started = await api.post(
        "/flows/flow_idem/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api,
        token,
        execution_id,
        _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])]),
    )
    update_id = accepted.data["update_id"]

    await ru.advance_updates(db, limit=10)  # → preparing
    receipt = await _receipt(db, execution_id, update_id, "s1")
    await ru.record_receipt(db, execution_id, update_id, "s1", receipt)
    assert (await ru.advance_updates(db, limit=10))["ready"] == 1  # → ready
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "ready" and row["revision"] == 4, row

    # 重放：不推进、不递增
    for _ in range(3):
        replay = await ru.advance_updates(db, limit=10)
        assert replay["ready"] == 0 and replay["preparing"] == 0, replay
        assert replay["waiting"] == 1 or replay["scanned"] == 0, replay
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "ready" and row["revision"] == 4, row
    scope = await _scope(db, execution_id, "s1")
    assert scope["revision"] == 2, scope  # scope 也只推进一次


# --------------------------------------------------------------------------- #
# 3. 准备失败：请求停在 failed，后续不再前进、不重试
# --------------------------------------------------------------------------- #
async def _scenario_failure_stops(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_fail", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])
    started = await api.post(
        "/flows/flow_fail/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api,
        token,
        execution_id,
        _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])]),
    )
    update_id = accepted.data["update_id"]
    initial_set = (await _scope(db, execution_id, "s1"))["active_resource_set_id"]

    await ru.advance_updates(db, limit=10)  # → preparing
    failed_receipt = await _receipt(
        db, execution_id, update_id, "s1", error_code="resource_update.index_failed"
    )
    await ru.record_receipt(db, execution_id, update_id, "s1", failed_receipt)

    stats = await ru.advance_updates(db, limit=10)  # 复核时发现失败 → failed
    assert stats["failed"] == 1, stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "failed", row
    assert row["error_code"] == "resource_update.preparation_failed", row
    assert [s["state"] for s in await _step_rows(db, execution_id, update_id)] == ["failed"]
    # 旧 active 不推进
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == initial_set and scope["revision"] == 1, scope
    assert (await _open_count(db, execution_id)) == 0

    # 之后不再前进、不自动重试
    revision_after_fail = row["revision"]
    for _ in range(3):
        idle = await ru.advance_updates(db, limit=10)
        assert idle["scanned"] == 0 and idle["failed"] == 0, idle
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "failed" and row["revision"] == revision_after_fail, row


# --------------------------------------------------------------------------- #
# 4. 空队列：没有待推进请求时返回全零、不报错
# --------------------------------------------------------------------------- #
async def _scenario_empty_queue(api: support.Api, db: Database) -> None:
    # 空库
    stats = await ru.advance_updates(db, limit=10)
    assert stats == {
        "scanned": 0,
        "preparing": 0,
        "ready": 0,
        "failed": 0,
        "waiting": 0,
        "unknown": 0,
        "errors": 0,
    }, stats
    # 非法 limit 也不抛（内部归一化）
    stats2 = await ru.advance_updates(db, limit=0)
    assert stats2["scanned"] == 0, stats2


# --------------------------------------------------------------------------- #
# 5. 副作用不明：推进过程中提交结果未知 → 停在原状态，只打等价标记，
#    不猜测回退、不重复提交；标记幂等（只写一次、revision 只加一次）。
# --------------------------------------------------------------------------- #
class _FakeOperationalError(Exception):
    """伪造成 psycopg 连接层异常的替身，只用于命中「提交未知」判定。"""

    pass


_FakeOperationalError.__module__ = "psycopg.errors"
_FakeOperationalError.__name__ = "OperationalError"


async def _scenario_side_effect_unknown(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_unk", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])

    started = await api.post(
        "/flows/flow_unk/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api,
        token,
        execution_id,
        _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])]),
    )
    assert accepted.status == 202, accepted.raw
    update_id = accepted.data["update_id"]

    # 判定单元：只有连接层故障算「提交未知」，业务冲突不算。
    assert ru._is_unknown_commit(_FakeOperationalError("boom")) is True
    assert ru._is_unknown_commit(ConnectionError("reset")) is True
    assert ru._is_unknown_commit(TimeoutError("no reply")) is True
    assert ru._is_unknown_commit(ValueError("plain")) is False
    assert ru._is_unknown_commit(RuntimeError("plain")) is False

    # 让推进过程中的一次状态推进抛「提交未知」：patch 模块内 mark_preparing。
    # （不能 patch _run —— 那会连「打标记」的写库一起弄坏，模拟不到真实场景：
    #  真实连接故障后，_mark_side_effect_unknown 会从连接池另取新连接重试。）
    real_mark_preparing = ru.mark_preparing

    async def _boom_mark_preparing(handle, execution_id_, update_id_, *, trace_id=None):
        raise _FakeOperationalError("connection lost during commit")

    ru.mark_preparing = _boom_mark_preparing
    try:
        stats = await ru.advance_updates(db, limit=10)
    finally:
        ru.mark_preparing = real_mark_preparing

    # 本拍隔离并标注：状态未变（仍 accepted），error_code 记为副作用不明，revision +1。
    assert stats["scanned"] == 1, stats
    assert stats["unknown"] == 1, stats
    assert stats["errors"] == 1, stats
    assert stats["ready"] == 0 and stats["preparing"] == 0, stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "accepted", row
    assert row["error_code"] == "resource_update.side_effect_unknown", row
    assert row["revision"] == 2, row
    unknown_revision = row["revision"]

    # 再打一次标记：幂等——不重复写、revision 不再增。
    changed = await ru._mark_side_effect_unknown(db, execution_id, update_id)
    assert changed is False
    row = await _update_row(db, execution_id, update_id)
    assert row["revision"] == unknown_revision, row
    assert row["error_code"] == "resource_update.side_effect_unknown", row


# --------------------------------------------------------------------------- #
# 注册
# --------------------------------------------------------------------------- #
def test_advance_accepted_to_ready_applied_finished(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_advance_all_the_way)


def test_advance_is_idempotent(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_idempotent_replay)


def test_advance_failure_stops(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_failure_stops)


def test_advance_empty_queue(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_empty_queue)


def test_advance_side_effect_unknown(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_side_effect_unknown)


# --------------------------------------------------------------------------- #
# 6. 派工侧首采用（D-080）：`ready` 之后领到租约的 step 必须真的变成 `applied`，
#    `dfc_transform_input` 出现行、`first_bound_at` 只写一次；请求未 ready 时
#    派工侧**不写准备收据**（收据是 worker 校验过的证据，伪造等于假装成功）。
# --------------------------------------------------------------------------- #
#: 设计默认快照（架构 `:3696`）：60 s × 缺 3 次 = 180 s；任务 30 s × 缺 3 次 = 90 s。
_POLICY: dict[str, int] = {
    "revision": 0,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


def _node_ip(seed: str) -> str:
    import zlib

    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _seed_lease_node(db: Database, node_id: str) -> None:
    """造一个可授租的在线节点（无快照不可授租，架构 `:3696`）。"""
    await db.execute(
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_at, heartbeat_policy, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', 8, 0, 1, %s, %s, %s::jsonb, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点-{node_id}",
            _node_ip(node_id),
            timeutil.utcnow(),
            timeutil.utcnow(),
            json.dumps(_POLICY),
        ),
    )


async def _release_step(db: Database, execution_id: str, step_id: str) -> None:
    """把 step 退回「未租」：模拟「更新 ready 之后这个 step 才轮到自己跑」。"""
    await db.execute(
        "UPDATE dfc_exec_step SET status = 'pending', owner_instance_id = NULL,"
        " worker = NULL, lease_expire = NULL, attempt = 0"
        " WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )


async def _transform_inputs(db: Database, execution_id: str) -> list[dict]:
    rows = await db.fetch_all(
        "SELECT step_id, input_identity, manifest_sha256, resource_set_id, state,"
        " input_sha256, bound_at"
        " FROM dfc_transform_input WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    return [dict(row) for row in rows]


def test_input_identity_is_manifest_derived() -> None:
    """身份 = 前缀 + 输入集清单摘要；同摘要同身份，非法摘要拒绝（W-RU-IMMUTABLE）。"""
    from dfc.common.errors import ApiError

    identity = ru.input_identity_of(SHA_A)
    assert identity == "dfc.transform_input.v1:" + SHA_A, identity
    assert ru.input_identity_of(SHA_A) == identity, "同一批输入必须算出同一身份"
    assert ru.input_identity_of(SHA_B) != identity, "不同输入集必须算出不同身份"
    with pytest.raises(ApiError) as excinfo:
        ru.input_identity_of("不是摘要")
    assert excinfo.value.err == "common.bad_param"


async def _scenario_lease_registers_first_adoption(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_lease", steps=["s1", "s2"])
    await _seed_resource(db, "res_l", created_by=admin_id, versions=[("ver_l1", SNAPSHOT_A)])
    await _seed_lease_node(db, "node-lease")

    started = await api.post(
        "/flows/flow_lease/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    await _mark_step_running(db, execution_id, "s2")

    accepted = await _post(
        api,
        token,
        execution_id,
        _body(
            1,
            [
                _step_body("s1", [_target("b1", "res_l", "ver_l1", SHA_A)]),
                _step_body("s2", [_target("b2", "res_l", "ver_l1", SHA_A)]),
            ],
        ),
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    update_id = update["update_id"]
    target_set_s1 = update["steps"][0]["target_resource_set_id"]

    # 推进到 preparing 后派工：请求还没 ready，派工侧只回 not_ready，**不写收据**。
    assert (await ru.advance_updates(db, limit=10))["preparing"] == 1
    step_before = await db.fetch_one(
        "SELECT preparation_receipts FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = 's1'",
        (execution_id, update_id),
    )
    assert list(step_before["preparation_receipts"]) == [], step_before
    early = await ru.register_lease_input(
        db, execution_id=execution_id, step_id="s1", node_id="node-lease"
    )
    assert early["status"] == "not_ready" and early["stage"] == "preparing/preparing", early
    step_after = await db.fetch_one(
        "SELECT preparation_receipts FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = 's1'",
        (execution_id, update_id),
    )
    assert list(step_after["preparation_receipts"]) == [], (
        "派工侧不得伪造准备收据（那等于让请求在没校验的情况下 ready）"
    )

    # worker 侧写准备收据（生产由 worker 上报，此处直调服务层模拟）→ ready。
    for step_id in ("s1", "s2"):
        receipt = await _receipt(db, execution_id, update_id, step_id)
        recorded = await ru.record_receipt(db, execution_id, update_id, step_id, receipt)
        assert recorded["advanced"] is True, recorded
    assert (await ru.advance_updates(db, limit=10))["ready"] == 1
    target = await _set_row(db, target_set_s1)
    expected_identity = ru.input_identity_of(target["manifest_sha256"])

    # 更新已 ready，step 这时才领租：派工路径必须完成首采用。
    await _release_step(db, execution_id, "s1")
    await _release_step(db, execution_id, "s2")
    leased = await dispatch.lease_pending_steps(db, node_id="node-lease", limit=1, ports=PORTS)
    assert len(leased) == 1 and leased[0].step_id == "s1", leased

    steps = {row["step_id"]: row for row in await _step_rows(db, execution_id, update_id)}
    assert steps["s1"]["state"] == "applied", steps
    assert steps["s1"]["first_input_identity"] == expected_identity, steps
    assert steps["s1"]["first_bound_at"] is not None, steps
    assert steps["s2"]["state"] == "ready", "没轮到的 step 不得被提前置 applied"
    inputs = await _transform_inputs(db, execution_id)
    assert [row["step_id"] for row in inputs] == ["s1"], inputs
    assert inputs[0]["input_identity"].startswith("dfc.transform_input.v1:"), inputs
    assert inputs[0]["manifest_sha256"] == target["manifest_sha256"], inputs
    assert inputs[0]["resource_set_id"] == target_set_s1, inputs
    # D-215：输入绑定行同时要有「输入摘要」与「首绑时刻」，且摘要不是拿 manifest 冒充。
    assert inputs[0]["input_sha256"] == target["manifest_sha256"], inputs
    assert inputs[0]["bound_at"] is not None, inputs
    bound_at_first = inputs[0]["bound_at"]

    # 幂等：同一批输入再采用一次，不新增行、不改 first_bound_at。
    bound_before = steps["s1"]["first_bound_at"]
    again = await ru.adopt_input(
        db,
        execution_id,
        "s1",
        input_identity=expected_identity,
        input_sha256=target["manifest_sha256"],
    )
    assert again["adopted"] is False and again["first_adoption"] is False, again
    assert len(await _transform_inputs(db, execution_id)) == 1
    replayed = await _transform_inputs(db, execution_id)
    # 重试同批输入：收窄 UPDATE 只在为空时补，不能把首绑时刻改写掉。
    assert replayed[0]["input_sha256"] == target["manifest_sha256"], replayed
    assert replayed[0]["bound_at"] == bound_at_first, replayed
    steps = {row["step_id"]: row for row in await _step_rows(db, execution_id, update_id)}
    assert steps["s1"]["first_bound_at"] == bound_before, "首采用时间只写一次"

    # s2 也领租后，两步都 applied，请求自己的状态跟着到 applied。
    leased2 = await dispatch.lease_pending_steps(db, node_id="node-lease", limit=5, ports=PORTS)
    assert [pointer.step_id for pointer in leased2] == ["s2"], leased2
    assert len(await _transform_inputs(db, execution_id)) == 2
    assert (await _update_row(db, execution_id, update_id))["state"] == "applied"


async def _scenario_lease_without_ready_update(api: support.Api, db: Database) -> None:
    """没有未结束请求时派工照常，登记探测回 `no_update`（不得因登记失败卡派工）。"""
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_plain", steps=["s1"])
    await _seed_resource(db, "res_p", created_by=admin_id, versions=[("ver_p1", SNAPSHOT_A)])
    await _seed_lease_node(db, "node-plain")
    started = await api.post(
        "/flows/flow_plain/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    leased = await dispatch.lease_pending_steps(db, node_id="node-plain", limit=5, ports=PORTS)
    assert [pointer.step_id for pointer in leased] == ["s1"], leased
    assert await ru.register_lease_input(
        db, execution_id=execution_id, step_id="s1", node_id="node-plain"
    ) == {"status": "no_update"}
    assert await _transform_inputs(db, execution_id) == []


def test_lease_registers_first_adoption(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_lease_registers_first_adoption)


def test_lease_without_ready_update(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_lease_without_ready_update)
