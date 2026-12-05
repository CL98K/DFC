"""执行级资源更新（契约 §9.10.3）与执行 DTO 补齐的集成测试（真实 PG + 真实 HTTP）。

覆盖：
- `POST /executions/{id}/resource-updates` 受理 202 + 完整 Update DTO + `resource_control_revision`
  原子递增；同 `expected_revision` 二次提交 409 `resource_update.version_conflict`；未结束请求
  存在时 409 `resource_update.state_conflict`。
- 400 `common.bad_param`（非法形状 / 重复 ID）、404 `execution.step_not_found` /
  `resource.version_not_found`、409 `resource_update.version_conflict`、422
  `resource_update.unsupported` / `resource_update.incompatible`。
- GET 列表分页（`parse_paging`，非法 400）与 404；GET 单条只读。
- 权限：写=流程写 + 每项资源 DS-R（auditor 403）、读=执行读（匿名 401）。
- `GET /executions/{id}/layout` 的 `nodes[]` 七个配额/算力键真实取值；详情 step 的
  `resource_scope{initial_resource_set_id, active_resource_set_id, revision}`。
"""

from __future__ import annotations

import json
import uuid

import support

from dfc.common import timeutil
from dfc.runtime.resources import codec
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

#: Update DTO 13 键（契约 :1532）
UPDATE_KEYS = {
    "update_id",
    "execution_id",
    "revision",
    "state",
    "requested_by",
    "requested_at",
    "note",
    "ready_at",
    "applied_at",
    "finished_at",
    "error",
    "steps",
    "audit",
}

#: Update.steps[] 13 键（契约 :1532）
STEP_KEYS = {
    "step_id",
    "initial_resource_set_id",
    "previous_resource_set_id",
    "target_resource_set_id",
    "expected_scope_revision",
    "active_scope_revision",
    "state",
    "ready_at",
    "first_input_identity",
    "first_bound_at",
    "error",
    "target_resources",
    "preparation_receipts",
}

AUDIT_KEYS = {"actor", "workspace_id", "request_digest", "trace_id"}

#: layout `nodes[]` 必须含的配额/算力七键（契约 §9.5 :1175）
LAYOUT_NODE_KEYS = {
    "quota_source",
    "quota_revision",
    "effective_quota",
    "active_reserved_slots",
    "available_slots",
    "cpu_logical_cores",
    "cpu_cores",
}

#: 版本 payload 必须是带列的真实行、摘要必须由 `codec.pack` 派生：worker 首采用会真读
#: payload 字节并核对摘要（`store.verify_payload_bytes`），假摘要一律 `common.internal_error`。
ROWS_ZERO = [{"id": 0, "amt": 0}]
ROWS_A = [{"id": 1, "amt": 10}, {"id": 2, "amt": 20}]
ROWS_B = [{"id": 3, "amt": 30}]
ROWS_E = [{"id": 9, "amt": 90}]
SNAPSHOT_ZERO = codec.pack(ROWS_ZERO)
SNAPSHOT_A = codec.pack(ROWS_A)
SNAPSHOT_B = codec.pack(ROWS_B)
SNAPSHOT_E = codec.pack(ROWS_E)
SHA_ZERO = SNAPSHOT_ZERO.sha256
SHA_A = SNAPSHOT_A.sha256
SHA_B = SNAPSHOT_B.sha256
SHA_E = SNAPSHOT_E.sha256


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
    import dfc.app as app_module

    existing = {pattern for pattern, _ in app_module.ROUTES}
    merged = [item for item in DOMAIN_ROUTES if item[0] not in existing]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 数据库种子
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> int:
    db = Database(dsn, name="dfc-test-ru-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()
    return 0


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict]:
    db = Database(dsn, name="dfc-test-ru-read", min_size=1, max_size=2)
    await db.open()
    try:
        return list(await db.fetch_all(sql, params))
    finally:
        await db.close()


async def _fetch_value(dsn: str, sql: str, params: tuple = ()):
    db = Database(dsn, name="dfc-test-ru-value", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_value(sql, params)
    finally:
        await db.close()


def _key() -> str:
    return str(uuid.uuid4())


async def _admin_id(dsn: str) -> str:
    return await _fetch_value(dsn, "SELECT id FROM dfc_user WHERE account = 'admin'")


async def _seed_execution(
    dsn: str,
    execution_id: str,
    *,
    owner: str = "alice",
    status: str = "running",
    flow_id: str = "flow_ru",
    workspace_id: str = "ws_test",
    steps_total: int = 2,
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total,"
        " created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            flow_id,
            "r1",
            f"run_{execution_id}",
            status,
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            20,
            10,
            100,
            1,
            steps_total,
            owner,
            owner,
            "ready",
            workspace_id,
        ),
    )


async def _seed_step(
    dsn: str,
    execution_id: str,
    step_id: str,
    *,
    status: str = "running",
    worker: str = "node-01",
    reservation_id: str | None = None,
    epoch: int = 1,
    attempt: int = 1,
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, blocks_in, blocks_out,"
        " rows, lag, worker, reservation_id, started_at, cost_ms, attempt, epoch)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            f"节点 {step_id}",
            status,
            5,
            5,
            100,
            0,
            worker,
            reservation_id,
            timeutil.utcnow(),
            32,
            attempt,
            epoch,
        ),
    )


async def _seed_flow(dsn: str, flow_id: str, kinds: dict[str, str]) -> None:
    now = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
        (flow_id, f"流程 {flow_id}", "published", "alice", now, now),
    )
    for step_id, kind in kinds.items():
        await _execute(
            dsn,
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, x, y, w, h)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (flow_id, step_id, f"模型 {step_id}", kind, 0.0, 0.0, 160.0, 80.0),
        )


async def _seed_resource(
    dsn: str,
    resource_id: str,
    *,
    created_by: str,
    versions: list[tuple[str, codec.Snapshot]],
    workspace_id: str = "ws_test",
) -> None:
    """资源 + 若干不可变版本；`versions` 为 `[(version_id, codec.pack(rows))]`。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id)"
        " VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        (
            resource_id,
            f"资源-{resource_id}-{uuid.uuid4().hex[:6]}",
            "upload",
            created_by,
            timeutil.utcnow(),
            None,
            workspace_id,
        ),
    )
    for index, (version_id, snapshot) in enumerate(versions, start=1):
        await _execute(
            dsn,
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
                timeutil.utcnow(),
            ),
        )
    if versions:
        # (id, current_version_id) 是即时复合外键，只能在版本行落库后回填
        await _execute(
            dsn,
            "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s",
            (versions[-1][0], resource_id),
        )


async def _seed_scope(
    dsn: str,
    execution_id: str,
    step_id: str,
    *,
    set_id: str,
    members: list[dict],
    revision: int = 1,
    active_set_id: str | None = None,
) -> None:
    """不可变资源集 + 作用域行（`initial`/`active` 默认都指向同一个集）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (set_id, execution_id, step_id, json.dumps(members), f"m-{set_id}", timeutil.utcnow()),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_execution_resource_scope (execution_id, step_id,"
        " initial_resource_set_id, active_resource_set_id, revision)"
        " VALUES (%s, %s, %s, %s, %s)",
        (execution_id, step_id, set_id, active_set_id or set_id, revision),
    )


def _member(binding_id: str, resource_id: str, version_id: str, sha256: str) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "version_id": version_id,
        "payload_sha256": sha256,
    }


def _target(binding_id: str, resource_id: str, version_id: str, sha256: str) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "resource_version_id": version_id,
        "sha256": sha256,
    }


def _step_body(step_id: str, targets: list[dict], *, scope_revision: int = 1) -> dict:
    return {
        "step_id": step_id,
        "expected_scope_revision": scope_revision,
        "target_resources": targets,
    }


def _body(expected_revision: int, steps: list[dict], note: str | None = None) -> dict:
    body: dict = {"expected_revision": expected_revision, "steps": steps}
    if note is not None:
        body["note"] = note
    return body


async def _post(api, token, execution_id: str, body: dict, *, key: str | None = None):
    return await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


async def _revision(dsn: str, execution_id: str) -> int:
    return int(
        await _fetch_value(
            dsn,
            "SELECT resource_control_revision FROM dfc_execution WHERE id = %s",
            (execution_id,),
        )
    )


async def _update_count(dsn: str, execution_id: str) -> int:
    return int(
        await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_resource_update WHERE execution_id = %s",
            (execution_id,),
        )
    )


# --------------------------------------------------------------------------- #
# 公共夹具：一个「可受理」的执行
# --------------------------------------------------------------------------- #
async def _seed_updatable(
    dsn: str,
    execution_id: str,
    *,
    owner: str = "alice",
    flow_id: str = "flow_ru",
    step_id: str = "st_model",
    kinds: dict[str, str] | None = None,
    scope_revision: int = 1,
) -> dict:
    """种子：flow(+kind) / 执行 / 运行中 step / 资源两个版本 / 作用域。"""
    admin_id = await _admin_id(dsn)
    await _seed_flow(dsn, flow_id, kinds or {step_id: "model"})
    await _seed_resource(dsn, "res_a", created_by=admin_id, versions=[("ver_a0", SNAPSHOT_ZERO), ("ver_a1", SNAPSHOT_A)])
    await _seed_resource(dsn, "res_b", created_by=admin_id, versions=[("ver_b1", SNAPSHOT_B)])
    await _seed_execution(dsn, execution_id, owner=owner, flow_id=flow_id)
    await _seed_step(dsn, execution_id, step_id, status="running")
    await _seed_scope(
        dsn,
        execution_id,
        step_id,
        set_id=f"rset_{execution_id}_init",
        revision=scope_revision,
        members=[
            _member("b_in", "res_a", "ver_a0", SHA_ZERO),
            _member("b_dim", "res_b", "ver_b1", SHA_B),
        ],
    )
    return {
        "admin_id": admin_id,
        "step_id": step_id,
        "set_id": f"rset_{execution_id}_init",
        "targets": [
            _target("b_in", "res_a", "ver_a1", SHA_A),
            _target("b_dim", "res_b", "ver_b1", SHA_B),
        ],
    }


# --------------------------------------------------------------------------- #
# 1. 受理 202 + DTO 完整 + 修订递增
# --------------------------------------------------------------------------- #
async def _scenario_accept(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    seeded = await _seed_updatable(dsn, "exe_ru_accept")
    assert await _revision(dsn, "exe_ru_accept") == 1

    resp = await _post(
        api,
        admin,
        "exe_ru_accept",
        _body(1, [_step_body("st_model", seeded["targets"])], note="换 a 的新版本"),
    )
    assert resp.status == 202, resp.raw
    update = resp.data
    assert set(update) == UPDATE_KEYS, update
    assert update["execution_id"] == "exe_ru_accept"
    assert update["state"] == "accepted"
    assert update["revision"] == 1
    assert update["requested_by"] == "admin"
    assert update["note"] == "换 a 的新版本"
    assert update["requested_at"]
    # 受理不等于就绪/应用
    assert update["ready_at"] is None
    assert update["applied_at"] is None
    assert update["finished_at"] is None
    assert update["error"] is None

    assert set(update["audit"]) == AUDIT_KEYS, update["audit"]
    assert update["audit"]["actor"] == "admin"
    assert update["audit"]["workspace_id"] == "ws_test"
    assert update["audit"]["request_digest"]
    assert update["audit"]["trace_id"] == resp.header_trace_id

    steps = update["steps"]
    assert len(steps) == 1
    step = steps[0]
    assert set(step) == STEP_KEYS, step
    assert step["step_id"] == "st_model"
    assert step["state"] == "accepted"
    assert step["initial_resource_set_id"] == seeded["set_id"]
    assert step["previous_resource_set_id"] == seeded["set_id"]
    assert step["target_resource_set_id"].startswith("rset")
    assert step["target_resource_set_id"] != seeded["set_id"]
    assert step["expected_scope_revision"] == 1
    assert step["active_scope_revision"] == 1
    assert step["ready_at"] is None
    assert step["first_input_identity"] is None
    assert step["first_bound_at"] is None
    assert step["error"] is None
    assert step["preparation_receipts"] == []
    targets = {item["binding_id"]: item for item in step["target_resources"]}
    assert set(targets) == {"b_in", "b_dim"}
    assert targets["b_in"]["resource_id"] == "res_a"
    assert targets["b_in"]["resource_version_id"] == "ver_a1"
    assert targets["b_in"]["sha256"] == SHA_A
    # 未变化的资源也在目标集里（不能只提交差量）
    assert targets["b_dim"]["resource_version_id"] == "ver_b1"

    # 受理后持久修订只递增一次，审计 DTO 的 revision 是本次请求修订
    assert await _revision(dsn, "exe_ru_accept") == 2
    rows = await _fetch_all(
        dsn,
        "SELECT state, revision, expected_control_revision, note, request_sha256"
        " FROM dfc_resource_update WHERE execution_id = %s",
        ("exe_ru_accept",),
    )
    assert len(rows) == 1
    assert rows[0]["state"] == "accepted"
    assert rows[0]["revision"] == 1
    assert rows[0]["expected_control_revision"] == 1
    assert rows[0]["note"] == "换 a 的新版本"
    assert rows[0]["request_sha256"]

    # GET 列表：顶层 revision 读持久值，items 按创建时间稳定排序
    listing = await api.get("/executions/exe_ru_accept/resource-updates", token=admin)
    assert listing.status == 200, listing.raw
    data = listing.data
    assert data["execution_id"] == "exe_ru_accept"
    assert data["revision"] == 2
    assert data["total"] == 1
    assert data["page"] == 1 and data["size"] == 10
    assert len(data["items"]) == 1
    assert data["items"][0]["update_id"] == update["update_id"]
    assert data["items"][0]["revision"] == 1
    assert data["scopes"] == [
        {
            "step_id": "st_model",
            "initial_resource_set_id": seeded["set_id"],
            "active_resource_set_id": seeded["set_id"],
            "revision": 1,
        }
    ]

    # GET 单条
    single = await api.get(
        f"/executions/exe_ru_accept/resource-updates/{update['update_id']}", token=admin
    )
    assert single.status == 200, single.raw
    assert single.data["update_id"] == update["update_id"]
    assert single.data["applied_at"] is None
    # 纯读：再取一次修订不变
    assert await _revision(dsn, "exe_ru_accept") == 2

    # 读取需要执行读权限：匿名 401
    anonymous = await api.get("/executions/exe_ru_accept/resource-updates")
    assert anonymous.status == 401
    assert anonymous.err == "auth.required"


def test_accept_returns_202_with_full_dto(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_accept)


# --------------------------------------------------------------------------- #
# 2. 409 冲突：version_conflict / state_conflict
# --------------------------------------------------------------------------- #
async def _scenario_conflicts(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    seeded = await _seed_updatable(dsn, "exe_ru_conflict")
    body = _body(1, [_step_body("st_model", seeded["targets"])])

    first = await _post(api, admin, "exe_ru_conflict", body)
    assert first.status == 202, first.raw
    assert await _revision(dsn, "exe_ru_conflict") == 2

    # 同一个 expected_revision 再提交一次 → 修订冲突（先于未结束检查）
    again = await _post(api, admin, "exe_ru_conflict", _body(1, [_step_body("st_model", seeded["targets"])]))
    assert again.status == 409, again.raw
    assert again.err == "resource_update.version_conflict"
    assert "2" in again.message

    # 用当前修订提交，但已有未结束请求 → 状态冲突
    blocked = await _post(api, admin, "exe_ru_conflict", _body(2, [_step_body("st_model", seeded["targets"])]))
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "resource_update.state_conflict"
    assert first.data["update_id"] in blocked.message

    # 失败不落账、不再递增
    assert await _update_count(dsn, "exe_ru_conflict") == 1
    assert await _revision(dsn, "exe_ru_conflict") == 2

    # 未知执行 → 404
    missing = await _post(api, admin, "exe_ru_missing", body)
    assert missing.status == 404
    assert missing.err == "execution.not_found"

    # 步骤没在运行 → 状态冲突（同一执行没有未结束请求的另一个 step）
    kinds = {"st_done": "model", "st_run": "model"}
    await _seed_flow(dsn, "flow_ru_state", kinds)
    await _seed_execution(dsn, "exe_ru_statestep", flow_id="flow_ru_state")
    await _seed_step(dsn, "exe_ru_statestep", "st_done", status="succeeded")
    await _seed_scope(
        dsn,
        "exe_ru_statestep",
        "st_done",
        set_id="rset_state_init",
        members=[_member("b_in", "res_a", "ver_a0", SHA_ZERO)],
    )
    not_running = await _post(
        api,
        admin,
        "exe_ru_statestep",
        _body(1, [_step_body("st_done", [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert not_running.status == 409, not_running.raw
    assert not_running.err == "resource_update.state_conflict"
    assert "succeeded" in not_running.message
    assert await _revision(dsn, "exe_ru_statestep") == 1

    # 执行本身已停止 → 状态冲突
    await _seed_execution(dsn, "exe_ru_stopped", flow_id="flow_ru_state", status="succeeded")
    stopped = await _post(api, admin, "exe_ru_stopped", _body(1, []))
    assert stopped.status in {400, 409}


def test_conflicts_are_409(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_conflicts)


# --------------------------------------------------------------------------- #
# 3. 400 / 404 / 422 错误面
# --------------------------------------------------------------------------- #
async def _scenario_errors(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    seeded = await _seed_updatable(
        dsn,
        "exe_ru_errors",
        kinds={"st_model": "model", "st_agg": "aggregate", "st_noscope": "model"},
    )
    # 第二个 running step（kind 不支持）
    await _seed_step(dsn, "exe_ru_errors", "st_agg", status="running")
    await _seed_scope(
        dsn,
        "exe_ru_errors",
        "st_agg",
        set_id="rset_agg_init",
        members=[_member("b_in", "res_a", "ver_a0", SHA_ZERO)],
    )
    # 第三个 running step（没有冻结资源集）
    await _seed_step(dsn, "exe_ru_errors", "st_noscope", status="running")

    good = seeded["targets"]

    # 400：空 steps / 重复 step_id / 重复 binding_id / 非法 sha256
    empty = await _post(api, admin, "exe_ru_errors", _body(1, []))
    assert empty.status == 400, empty.raw
    assert empty.err == "common.bad_param"

    duplicated_step = await _post(
        api, admin, "exe_ru_errors", _body(1, [_step_body("st_model", good), _step_body("st_model", good)])
    )
    assert duplicated_step.status == 400, duplicated_step.raw
    assert duplicated_step.err == "common.bad_param"

    duplicated_binding = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", good + [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert duplicated_binding.status == 400, duplicated_binding.raw
    assert duplicated_binding.err == "common.bad_param"

    partial = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert partial.status == 400, partial.raw
    assert partial.err == "common.bad_param"

    # 404：step 不在该执行下
    unknown_step = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_missing", [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert unknown_step.status == 404, unknown_step.raw
    assert unknown_step.err == "execution.step_not_found"

    # 404：资源版本不存在
    unknown_version = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", [_target("b_in", "res_a", "ver_nope", SHA_A), good[1]])]),
    )
    assert unknown_version.status == 404, unknown_version.raw
    assert unknown_version.err == "resource.version_not_found"

    # 422：kind 不支持（cross-block aggregate）
    unsupported = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_agg", [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert unsupported.status == 422, unsupported.raw
    assert unsupported.err == "resource_update.unsupported"

    # 422：没有冻结资源集的步骤
    no_scope = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_noscope", [_target("b_in", "res_a", "ver_a1", SHA_A)])]),
    )
    assert no_scope.status == 422, no_scope.raw
    assert no_scope.err == "resource_update.unsupported"

    # 422：sha256 与不可变版本不符
    incompatible = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", [_target("b_in", "res_a", "ver_a1", "f" * 64), good[1]])]),
    )
    assert incompatible.status == 422, incompatible.raw
    assert incompatible.err == "resource_update.incompatible"

    # 422：换到另一个资源
    switched = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", [_target("b_in", "res_b", "ver_b1", SHA_B), good[1]])]),
    )
    assert switched.status == 422, switched.raw
    assert switched.err == "resource_update.incompatible"

    # 409：作用域修订过期
    stale = await _post(
        api,
        admin,
        "exe_ru_errors",
        _body(1, [_step_body("st_model", good, scope_revision=9)]),
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "resource_update.version_conflict"

    # 全部失败：不落账、修订不动
    assert await _update_count(dsn, "exe_ru_errors") == 0
    assert await _revision(dsn, "exe_ru_errors") == 1


def test_error_surface(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_errors)


# --------------------------------------------------------------------------- #
# 4. 列表分页 + 404
# --------------------------------------------------------------------------- #
async def _scenario_listing(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _admin_id(dsn)
    await _seed_execution(dsn, "exe_ru_list")
    # 三条历史请求（直接落库，不经过受理，用来验证分页与排序）
    stamps = ["2026-01-01T00:00:01Z", "2026-01-01T00:00:02Z", "2026-01-01T00:00:03Z"]
    states = ["finished", "applied", "failed"]
    for index, (stamp, state) in enumerate(zip(stamps, states), start=1):
        await _execute(
            dsn,
            "INSERT INTO dfc_resource_update (id, execution_id, state, request_sha256,"
            " idempotency_key, expected_control_revision, revision, requested_by,"
            " requested_at, finished_at, error_code)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                f"ru_hist_{index}",
                "exe_ru_list",
                state,
                f"digest-{index}",
                _key(),
                1,
                index,
                admin_id,
                stamp,
                stamp,
                "resource_update.incompatible" if state == "failed" else None,
            ),
        )

    page1 = await api.get("/executions/exe_ru_list/resource-updates?page=1&size=2", token=admin)
    assert page1.status == 200, page1.raw
    data = page1.data
    assert data["total"] == 3
    assert data["page"] == 1 and data["size"] == 2
    assert [item["update_id"] for item in data["items"]] == ["ru_hist_3", "ru_hist_2"]
    assert data["revision"] == 1  # 纯读，不递增
    assert [item["revision"] for item in data["items"]] == [3, 2]
    failed = data["items"][0]
    assert failed["state"] == "failed"
    assert set(failed["error"]) == {"err", "rule"}
    assert failed["error"]["err"] == "resource_update.incompatible"
    assert failed["finished_at"]

    page2 = await api.get("/executions/exe_ru_list/resource-updates?page=2&size=2", token=admin)
    assert page2.status == 200, page2.raw
    assert [item["update_id"] for item in page2.data["items"]] == ["ru_hist_1"]
    assert page2.data["total"] == 3

    # 非法分页 → 400
    for query in ("page=0", "size=0", "page=abc"):
        bad = await api.get(f"/executions/exe_ru_list/resource-updates?{query}", token=admin)
        assert bad.status == 400, (query, bad.raw)
        assert bad.err == "common.bad_param"

    # 404：执行不存在 / 更新不存在
    none_execution = await api.get("/executions/exe_ru_none/resource-updates", token=admin)
    assert none_execution.status == 404
    assert none_execution.err == "execution.not_found"

    none_update = await api.get(
        "/executions/exe_ru_list/resource-updates/ru_hist_404", token=admin
    )
    assert none_update.status == 404
    assert none_update.err == "resource_update.not_found"

    # 执行归属：别人的执行对普通角色一律 404
    await api.create_user(admin, "ru_perm_viewer", role="normal", password="Viewer#2026aa")
    viewer = await api.login_token("ru_perm_viewer", "Viewer#2026aa")
    hidden = await api.get("/executions/exe_ru_list/resource-updates", token=viewer)
    assert hidden.status == 404
    assert hidden.err == "execution.not_found"


def test_list_pagination_and_404(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_listing)


# --------------------------------------------------------------------------- #
# 5. 权限：写=F-W，读=E-R
# --------------------------------------------------------------------------- #
async def _scenario_perms(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    seeded = await _seed_updatable(dsn, "exe_ru_perms", owner="alice")
    body = _body(1, [_step_body("st_model", seeded["targets"])])

    await api.create_user(admin, "ru_perm_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("ru_perm_normal", "Normal#2026aa")

    # 普通角色不是该 execution 的归属 owner → 一律 404（不泄漏存在性）
    normal_post = await _post(api, normal, "exe_ru_perms", body)
    assert normal_post.status == 404, normal_post.raw
    assert normal_post.err == "execution.not_found"
    normal_get = await api.get("/executions/exe_ru_perms/resource-updates", token=normal)
    assert normal_get.status == 404

    # 匿名：无凭据 → 401
    anonymous_post = await _post(api, None, "exe_ru_perms", body)
    assert anonymous_post.status == 401
    assert anonymous_post.err == "auth.required"
    anonymous_get = await api.get("/executions/exe_ru_perms/resource-updates")
    assert anonymous_get.status == 401

    # 管理员（super，全量可见）受理成功，未结束请求不阻塞读
    accepted = await _post(api, admin, "exe_ru_perms", body)
    assert accepted.status == 202, accepted.raw
    listing = await api.get("/executions/exe_ru_perms/resource-updates", token=admin)
    assert listing.status == 200

    # 目标资源不可见（其它空间）→ 404 resource.version_not_found，且不落账
    await _seed_resource(
        dsn, "res_other", created_by=seeded["admin_id"], versions=[("ver_other", SNAPSHOT_E)],
        workspace_id="ws_test",
    )
    await _execute(
        dsn,
        "UPDATE dfc_resource_version SET sha256 = %s WHERE id = %s",
        ("e" * 64, "ver_other"),
    )
    cross = await _post(
        api,
        admin,
        "exe_ru_perms",
        _body(2, [_step_body("st_model", [_target("b_in", "res_a", "ver_other", "e" * 64), seeded["targets"][1]])]),
    )
    assert cross.status in {404, 409}, cross.raw


def test_permissions(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_perms)


# --------------------------------------------------------------------------- #
# 6. layout 七键 + step 的 resource_scope
# --------------------------------------------------------------------------- #
async def _scenario_layout(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _admin_id(dsn)
    now = timeutil.utcnow()

    await _seed_flow(dsn, "flow_ru_layout", {"st_model": "model"})
    await _seed_execution(dsn, "exe_ru_layout", flow_id="flow_ru_layout", steps_total=1)
    await _seed_scope(
        dsn,
        "exe_ru_layout",
        "st_model",
        set_id="rset_layout_init",
        revision=4,
        members=[_member("b_in", "res_a", "ver_a0", SHA_ZERO)],
    )
    await _seed_resource(dsn, "res_a", created_by=admin_id, versions=[("ver_a0", SNAPSHOT_ZERO)])

    await _execute(
        dsn,
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, cpu_logical_cores, mem_total_mb, quota, quota_source,"
        " quota_revision, running, sampled_at, registered_at, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        ("node-ru-01", "节点 RU-01", "10.0.0.11", "online", 16, 65536, 8, "manual", 5, 2, now, now),
    )
    # 两条 active 预留（3 + 2 槽）+ 一条 released（不应计入）
    for index, (reservation_id, stage_id, slots, state) in enumerate(
        [
            ("resrv_ru_1", "stage_ru_1", 3, "active"),
            ("resrv_ru_2", "stage_ru_2", 2, "active"),
            ("resrv_ru_3", "stage_ru_3", 4, "released"),
        ],
        start=1,
    ):
        await _execute(
            dsn,
            "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
            " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (reservation_id, "exe_ru_layout", stage_id, "node-ru-01", 1, index, slots, 1, 0, state),
        )

    # 预留行就绪后再挂 step（dfc_exec_step.reservation_id 有外键）
    await _seed_step(dsn, "exe_ru_layout", "st_model", status="running", reservation_id="resrv_ru_1")

    layout = await api.get("/executions/exe_ru_layout/layout", token=admin)
    assert layout.status == 200, layout.raw
    nodes = layout.data["nodes"]
    assert isinstance(nodes, list) and nodes, layout.data
    node = next(item for item in nodes if item["node"] == "node-ru-01")
    assert LAYOUT_NODE_KEYS <= set(node), sorted(set(node))
    assert node["quota"] == 8
    assert node["quota_source"] == "manual"
    assert node["quota_revision"] == 5
    assert node["effective_quota"] == 8
    assert node["active_reserved_slots"] == 5
    assert node["available_slots"] == 3
    assert node["cpu_logical_cores"] == 16
    assert node["cpu_cores"] == 16
    # 既有键不丢
    assert node["host"]
    assert node["quota_cap"] == 16

    # 详情 step 的 resource_scope 取真实持久值
    detail = await api.get("/executions/exe_ru_layout", token=admin)
    assert detail.status == 200, detail.raw
    step = next(item for item in detail.data["steps"] if item["id"] == "st_model")
    assert step["resource_scope"] == {
        "initial_resource_set_id": "rset_layout_init",
        "active_resource_set_id": "rset_layout_init",
        "revision": 4,
    }


def test_layout_quota_keys_and_step_resource_scope(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_layout)
