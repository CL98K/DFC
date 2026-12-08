"""执行级资源更新的**推进流程**集成测试（真实 PG + 真实 HTTP + 服务层函数）。

与 `test_exec_resource_updates_api.py` 的分工：那边验受理/DTO/权限/分页的对外契约，这边验
「受理之后」的推进链：启动冻结初始 scope → accepted → preparing → ready（控制事务）→
首采用 applied（绑定事务）→ execution 结束收敛 finished。契约依据：
`接口契约.md:1557/1562/1565`、`部署与运维.md:186/193`、`数织云DFC架构设计.md:4230-4295`
（DDL 与锁序线性化）、`测试与验收.md:275`（W-RU-ADOPTION）。
"""

from __future__ import annotations

import json
import uuid

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.exec import resource_update as ru
from dfc.services.resource import dictionary
from dfc.runtime.resources import codec
from dfc.runtime.resources import store as resource_store
from dfc.runtime.worker.finalize import finalize_execution
import functools
from rt_ports import PORTS

_finalize_execution = functools.partial(finalize_execution, ports=PORTS)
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


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            db = Database(api_db, name="dfc-test-ru-flow", min_size=1, max_size=2)
            await db.open()
            try:
                await scenario(api, db)
            finally:
                await db.close()

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 种子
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
    """一条真的能 `POST /flows/{id}/run` 的流程：published + 已 promote 的 release + completed 操作。"""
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
        "nodes": [{"step_id": step_id, "name": f"节点 {step_id}", "kind": "transform"} for step_id in steps],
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
# 1. 启动冻结：每个 step 一行 scope，initial = active，revision = 1
# --------------------------------------------------------------------------- #
async def _scenario_start_freeze(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    await _seed_runnable_flow(db, "flow_freeze", steps=["s1", "s2"])

    started = await api.post(
        "/flows/flow_freeze/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]

    rows = await db.fetch_all(
        "SELECT s.step_id, s.initial_resource_set_id, s.active_resource_set_id, s.revision,"
        " st.members"
        " FROM dfc_execution_resource_scope s"
        " JOIN dfc_execution_resource_set st ON st.id = s.active_resource_set_id"
        " WHERE s.execution_id = %s ORDER BY s.step_id",
        (execution_id,),
    )
    assert [row["step_id"] for row in rows] == ["s1", "s2"], rows
    for row in rows:
        assert row["revision"] == 1, row
        assert row["initial_resource_set_id"] == row["active_resource_set_id"], row
        assert row["members"] == [], row

    # 幂等：重复冻结不会多插 scope 行
    again = await ru.freeze_initial_sets(db, execution_id)
    assert again == [], again
    assert (await _open_count(db, execution_id)) == 0


# --------------------------------------------------------------------------- #
# 2. 端到端：真实执行 accepted → preparing → ready → 首采用 applied
# --------------------------------------------------------------------------- #
async def _scenario_full_advance(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_flow", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])

    started = await api.post(
        "/flows/flow_flow/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    # 执行一经启动，步骤才会进入 running（这里直接给运行态，等价于 worker 已接管）
    await _mark_step_running(db, execution_id, "s1")

    # 初始集 members 为空 → 受理走「首次绑定」：请求目标集即该步骤的绑定定义
    accepted = await _post(
        api,
        token,
        execution_id,
        _body(
            1,
            [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])],
        ),
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    update_id = update["update_id"]
    assert update["state"] == "accepted" and update["revision"] == 1, update
    assert update["ready_at"] is None and update["applied_at"] is None, update
    target_set_id = update["steps"][0]["target_resource_set_id"]
    assert update["steps"][0]["first_input_identity"] is None
    # 请求目标集已冻结成六列成员清单（首绑定）
    target_members = (await _set_row(db, target_set_id))["members"]
    assert set(target_members[0]) == {
        "binding_id",
        "resource_id",
        "version_id",
        "payload_sha256",
        "schema_sha256",
        "index_spec_sha256",
    }, target_members

    preparing = await ru.mark_preparing(db, execution_id, update_id)
    assert preparing["advanced"] is True and preparing["reason"] == "preparing", preparing
    assert preparing["state"] == "preparing" and preparing["revision"] == 2, preparing

    receipt = await _receipt(db, execution_id, update_id, "s1")
    recorded = await ru.record_receipt(db, execution_id, update_id, "s1", receipt)
    assert recorded["advanced"] is True, recorded
    assert recorded["revision"] == 3, recorded
    # 同一收据重放不再递增（同节点同 attempt/epoch 完全相同 → 无变化）
    replay = await ru.record_receipt(db, execution_id, update_id, "s1", receipt)
    assert replay["advanced"] is False and replay["reason"] == "unchanged", replay
    assert (await _update_row(db, execution_id, update_id))["revision"] == 3

    ready = await ru.promote_ready(db, execution_id, update_id)
    assert ready["advanced"] is True and ready["reason"] == "ready", ready
    assert ready["state"] == "ready" and ready["revision"] == 4, ready
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == target_set_id, scope
    assert scope["revision"] == 2, scope
    # ready 仍占门禁
    assert (await _open_count(db, execution_id)) == 1

    # 首采用：绑定事务写输入行 + applied + 投影 applied_at
    adopted = await ru.adopt_input(
        db,
        execution_id,
        "s1",
        input_identity="in_s1_0001",
        input_sha256=SHA_B,
        trace_id="t" * 32,
    )
    assert adopted["first_adoption"] is True and adopted["adopted"] is True, adopted
    assert adopted["resource_set_id"] == target_set_id, adopted
    assert adopted["update"]["state"] == "applied", adopted["update"]
    assert adopted["update"]["revision"] == 5, adopted["update"]
    steps = adopted["update"]["steps"]
    assert steps[0]["state"] == "applied", steps
    assert steps[0]["first_input_identity"] == "in_s1_0001", steps
    assert steps[0]["first_bound_at"] is not None, steps
    # applied_at 只投影，不另存：等于各 first_bound_at 的最大值
    assert adopted["update"]["applied_at"] == steps[0]["first_bound_at"]
    assert adopted["update"]["finished_at"] is None
    # applied 释放门禁
    assert (await _open_count(db, execution_id)) == 0

    # 输入行带上本次采用的资源集（0040 新增列 + FK）
    input_row = await db.fetch_one(
        "SELECT resource_set_id, manifest_sha256 FROM dfc_transform_input"
        " WHERE execution_id = %s AND step_id = %s AND input_identity = %s",
        (execution_id, "s1", "in_s1_0001"),
    )
    assert input_row["resource_set_id"] == target_set_id, input_row
    assert input_row["manifest_sha256"] == SHA_B, input_row

    # 既有身份重投：不计首采用、不再递增、返回同一资源集
    again = await ru.adopt_input(
        db, execution_id, "s1", input_identity="in_s1_0001", input_sha256=SHA_B
    )
    assert again["first_adoption"] is False and again["adopted"] is False, again
    assert again["resource_set_id"] == target_set_id, again
    assert (await _update_row(db, execution_id, update_id))["revision"] == 5

    # GET 不推进：读两次 revision 不变
    detail = await api.get(
        f"/executions/{execution_id}/resource-updates/{update_id}", token=token
    )
    assert detail.status == 200 and detail.data["revision"] == 5, detail.raw
    again_detail = await api.get(
        f"/executions/{execution_id}/resource-updates/{update_id}", token=token
    )
    assert again_detail.data["revision"] == 5, again_detail.data


# --------------------------------------------------------------------------- #
# 3. 缺回执 → 不推进（保持原状态，active 不变）
# --------------------------------------------------------------------------- #
async def _scenario_missing_receipt(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_miss", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])
    started = await api.post(
        "/flows/flow_miss/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api, token, execution_id, _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])])
    )
    assert accepted.status == 202, accepted.raw
    update_id = accepted.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    initial_set = (await _scope(db, execution_id, "s1"))["active_resource_set_id"]

    result = await ru.promote_ready(db, execution_id, update_id)
    assert result["advanced"] is False and result["reason"] == "not_ready", result
    assert result["pending_steps"] == ["s1"], result
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "preparing" and row["revision"] == 2, row
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == initial_set and scope["revision"] == 1, scope
    assert [item["state"] for item in await _step_rows(db, execution_id, update_id)] == [
        "preparing"
    ]


# --------------------------------------------------------------------------- #
# 4. scope revision 不一致 → 不推进
# --------------------------------------------------------------------------- #
async def _scenario_scope_conflict(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_conf", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])
    started = await api.post(
        "/flows/flow_conf/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api, token, execution_id, _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])])
    )
    assert accepted.status == 202, accepted.raw
    update_id = accepted.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    await ru.record_receipt(
        db,
        execution_id,
        update_id,
        "s1",
        await _receipt(db, execution_id, update_id, "s1"),
    )
    # 别处（另一个控制事务）已把 scope 推进过：expected_scope_revision 失效
    await db.execute(
        "UPDATE dfc_execution_resource_scope SET revision = revision + 1"
        " WHERE execution_id = %s AND step_id = %s",
        (execution_id, "s1"),
    )
    initial_set = (await _scope(db, execution_id, "s1"))["active_resource_set_id"]

    result = await ru.promote_ready(db, execution_id, update_id)
    assert result["advanced"] is False and result["reason"] == "not_ready", result
    assert result["conflict_steps"] == ["s1"], result
    assert result["error_code"] == "resource_update.scope_conflict", result
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "preparing" and row["revision"] == 3, row
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == initial_set and scope["revision"] == 2, scope


# --------------------------------------------------------------------------- #
# 5. 候选失败 → 请求 failed、步骤 failed、旧 active 不变
# --------------------------------------------------------------------------- #
async def _scenario_candidate_failure(api: support.Api, db: Database) -> None:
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
        api, token, execution_id, _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])])
    )
    update_id = accepted.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    await ru.record_receipt(
        db,
        execution_id,
        update_id,
        "s1",
        await _receipt(db, execution_id, update_id, "s1", error_code="index_build_failed"),
    )
    initial_set = (await _scope(db, execution_id, "s1"))["active_resource_set_id"]

    result = await ru.promote_ready(db, execution_id, update_id)
    assert result["advanced"] is True and result["reason"] == "preparation_failed", result
    assert result["state"] == "failed", result
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "failed", row
    assert row["error_code"] == "resource_update.preparation_failed", row
    assert row["revision"] == 4, row
    assert [item["state"] for item in await _step_rows(db, execution_id, update_id)] == ["failed"]
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == initial_set and scope["revision"] == 1, scope
    # failed 释放门禁
    assert (await _open_count(db, execution_id)) == 0


# --------------------------------------------------------------------------- #
# 6. execution 结束 → finished + 未采用步骤 not_applied（finalize 钩子）
# --------------------------------------------------------------------------- #
async def _scenario_finish_on_end(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_end", steps=["s1"])
    await _seed_resource(db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A)])
    started = await api.post(
        "/flows/flow_end/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    accepted = await _post(
        api, token, execution_id, _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])])
    )
    update_id = accepted.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    initial_set = (await _scope(db, execution_id, "s1"))["active_resource_set_id"]

    # 执行被停止：终态写入点必须同事务收敛未结束的请求。s1 还停在 running，
    # 现行语义（A08）判定停止证据不足 → 不报 stopped，按 failed 收尾并留 blocked_unknown。
    final = await _finalize_execution(db, execution_id, status="stopped", trace_id="t" * 32)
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
    assert row["revision"] == 3, row
    assert row["reason"] == "execution failed", row
    steps = await _step_rows(db, execution_id, update_id)
    assert [item["state"] for item in steps] == ["not_applied"], steps
    assert steps[0]["first_input_identity"] is None and steps[0]["first_bound_at"] is None, steps
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == initial_set and scope["revision"] == 1, scope
    assert (await _open_count(db, execution_id)) == 0
    # 幂等：再收敛一次无事可做
    assert await ru.finish_open_updates(db, execution_id, reason="execution failed") == []


# --------------------------------------------------------------------------- #
# 7. ready 全采用前，同一执行不允许第二个未结束请求（门禁）
# --------------------------------------------------------------------------- #
async def _scenario_open_gate(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_gate", steps=["s1"])
    await _seed_resource(
        db,
        "res_a",
        created_by=admin_id,
        versions=[("ver_a1", SNAPSHOT_A), ("ver_a2", SNAPSHOT_B)],
    )
    started = await api.post(
        "/flows/flow_gate/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")
    first = await _post(
        api, token, execution_id, _body(1, [_step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)])])
    )
    assert first.status == 202, first.raw
    update_id = first.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    await ru.record_receipt(
        db,
        execution_id,
        update_id,
        "s1",
        await _receipt(db, execution_id, update_id, "s1"),
    )
    ready = await ru.promote_ready(db, execution_id, update_id)
    assert ready["state"] == "ready", ready

    # ready 但未采用：仍是开口请求，第二个请求必须被拒
    blocked = await _post(
        api,
        token,
        execution_id,
        _body(2, [_step_body("s1", [_target("b1", "res_a", "ver_a2", SHA_B)], scope_revision=2)]),
    )
    assert blocked.status == 409 and blocked.err == "resource_update.state_conflict", blocked.raw


# --------------------------------------------------------------------------- #
# 8. 多步骤：全部步骤 applied 才置请求 applied，applied_at 投影为最大值
# --------------------------------------------------------------------------- #
async def _scenario_multi_step_adoption(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_multi", steps=["s1", "s2"])
    await _seed_resource(
        db, "res_a", created_by=admin_id, versions=[("ver_a1", SNAPSHOT_A), ("ver_a2", SNAPSHOT_B)]
    )
    started = await api.post(
        "/flows/flow_multi/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    for step_id in ("s1", "s2"):
        await _mark_step_running(db, execution_id, step_id)

    accepted = await _post(
        api,
        token,
        execution_id,
        _body(
            1,
            [
                _step_body("s1", [_target("b1", "res_a", "ver_a1", SHA_A)]),
                _step_body("s2", [_target("b2", "res_a", "ver_a2", SHA_B)]),
            ],
        ),
    )
    assert accepted.status == 202, accepted.raw
    update_id = accepted.data["update_id"]
    await ru.mark_preparing(db, execution_id, update_id)
    for step_id in ("s1", "s2"):
        await ru.record_receipt(
            db,
            execution_id,
            update_id,
            step_id,
            await _receipt(db, execution_id, update_id, step_id),
        )
    ready = await ru.promote_ready(db, execution_id, update_id)
    assert ready["advanced"] is True and ready["state"] == "ready", ready
    scopes = {step: await _scope(db, execution_id, step) for step in ("s1", "s2")}
    assert all(item["revision"] == 2 for item in scopes.values()), scopes

    first = await ru.adopt_input(
        db, execution_id, "s1", input_identity="in_s1_0002", input_sha256=SHA_A
    )
    assert first["first_adoption"] is True and first["adopted"] is True, first
    # 只采用一步：请求保持 ready，绝不伪造 applied
    assert first["update"]["state"] == "ready", first["update"]
    assert first["update"]["applied_at"] is None, first["update"]

    second = await ru.adopt_input(
        db, execution_id, "s2", input_identity="in_s2_0002", input_sha256=SHA_B
    )
    assert second["first_adoption"] is True and second["adopted"] is True, second
    assert second["update"]["state"] == "applied", second["update"]
    steps = {item["step_id"]: item for item in second["update"]["steps"]}
    bounds = [steps["s1"]["first_bound_at"], steps["s2"]["first_bound_at"]]
    assert all(bounds), steps
    assert second["update"]["applied_at"] == max(bounds), second["update"]
    assert (await _open_count(db, execution_id)) == 0

    # 已 applied 的请求不受执行结束收敛影响（不改成 finished/not_applied）
    assert await ru.finish_open_updates(db, execution_id, reason="execution ended") == []
    kept = await _update_row(db, execution_id, update_id)
    assert kept["state"] == "applied" and kept["finished_at"] is None, kept
    assert [item["state"] for item in await _step_rows(db, execution_id, update_id)] == [
        "applied",
        "applied",
    ]


# --------------------------------------------------------------------------- #
# 8. 执行期引用钉住版本：删除保护与裁剪守卫真的生效（契约 :1525/:1542/:1546）
# --------------------------------------------------------------------------- #
async def _scenario_execution_pin(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, "flow_pin", steps=["s1"])
    await _seed_resource(
        db, "res_pin", created_by=admin_id, versions=[("ver_p1", SNAPSHOT_A), ("ver_p2", SNAPSHOT_B)]
    )
    started = await api.post(
        "/flows/flow_pin/run", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await _mark_step_running(db, execution_id, "s1")

    # 受理即钉：请求冻结的 ver_p1 从此不能被裁剪，也不允许资源被删
    accepted = await _post(
        api,
        token,
        execution_id,
        _body(1, [_step_body("s1", [_target("b1", "res_pin", "ver_p1", SHA_A)])]),
    )
    assert accepted.status == 202, accepted.raw
    update_id = accepted.data["update_id"]
    pins = await db.fetch_all(
        "SELECT version_id, pin_kind, holder_id FROM dfc_resource_version_pin"
        " WHERE resource_id = %s ORDER BY version_id",
        ("res_pin",),
    )
    assert [(row["version_id"], row["pin_kind"], row["holder_id"]) for row in pins] == [
        ("ver_p1", "execution", update_id)
    ], pins

    # keep=1 本应把 version_no=1 裁剪掉，但它在执行引用里 → 一版都不许删
    async with db.transaction() as conn:
        assert await resource_store.prune_versions(conn, "res_pin", keep=1) == 0
    kept = await db.fetch_all(
        "SELECT id FROM dfc_resource_version WHERE resource_id = %s ORDER BY version_no",
        ("res_pin",),
    )
    assert [row["id"] for row in kept] == ["ver_p1", "ver_p2"], kept

    with pytest.raises(ApiError) as blocked:
        async with db.transaction() as conn:
            await dictionary.delete_resource(
                conn, {"id": admin_id, "role": "super"}, "res_pin", if_match='"resource-1"'
            )
    assert blocked.value.err == "resource.in_use", blocked.value
    assert "执行" in (blocked.value.message or ""), blocked.value.message
    assert blocked.value.data["pins"] == {"execution": 1}, blocked.value.data

    # 执行结束：引用释放，守卫随之失效（证明拦住裁剪/删除的正是这条 pin）
    assert await ru.finish_open_updates(db, execution_id, reason="execution ended") == [
        update_id
    ]
    leftovers = await db.fetch_all(
        "SELECT version_id FROM dfc_resource_version_pin WHERE resource_id = %s",
        ("res_pin",),
    )
    assert leftovers == [], leftovers
    async with db.transaction() as conn:
        assert await resource_store.prune_versions(conn, "res_pin", keep=1) == 1
    left = await db.fetch_all(
        "SELECT id FROM dfc_resource_version WHERE resource_id = %s", ("res_pin",)
    )
    assert [row["id"] for row in left] == ["ver_p2"], left
    async with db.transaction() as conn:
        status, _ = await dictionary.delete_resource(
            conn, {"id": admin_id, "role": "super"}, "res_pin", if_match='"resource-1"'
        )
    assert status == 200


def test_start_freezes_initial_scope(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_start_freeze)


def test_full_advance_to_applied(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_full_advance)


def test_missing_receipt_does_not_advance(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_missing_receipt)


def test_scope_revision_conflict_does_not_advance(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_scope_conflict)


def test_candidate_failure_keeps_previous_active_set(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_candidate_failure)


def test_execution_end_finishes_open_update(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_finish_on_end)


def test_ready_update_keeps_open_gate(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_open_gate)


def test_multi_step_adoption(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_multi_step_adoption)


def test_execution_pin_blocks_delete_and_prune(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_execution_pin)
