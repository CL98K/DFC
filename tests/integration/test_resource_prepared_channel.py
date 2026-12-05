"""`resource_update.prepared` 收据的**生产写入方**（D-210 / D-080）集成测试。

`test_resource_update_flow.py` / `test_resource_update_advance.py` 里的收据都是测试
自己拼出 10 个键后直调 `record_receipt` 塞进去的——那是「原语」，不是生产路径。
本文件验的是新增的 `resource_update.record_prepared_receipt()`：它按契约 §9.10.3
第 2 步把 worker 上报的「完整目标材料 + 全部绑定索引」核验干净，通过后才落收据，
因此 `preparing → ready` 在生产链路上才真正可达。

覆盖（对应任务验收项）：
1. 收据写入推进 revision、步骤 accepted→preparing；再 tick 一次即 ready
   且 `ready_at` 非空、active 资源集提交到目标集；
2. 多步请求只写了部分步骤的收据 → 保持 preparing、`advanced=False`、reason 明说缺收据；
3. 摘要/大小/列/清单/索引合同与冻结目标不符 → 409 `resource_update.receipt_conflict`
   且不落库（不写「万能收据」）；
4. 重复上报同一份结果 → 幂等，revision 不涨；
5. 上报者不是当前冻结候选 / 调用方租约过期 / **步骤行内租约已推进** → `lease.fenced`；
6. 纯形状或缺项（摘要不是 64 位小写十六进制、索引未 verified）→ 400
   `common.bad_param`，不收。

契约依据：`docs/design/接口契约.md:1693`（§9.10.3 第 2 步）、`:1562`（推进口径）、
`:228`（准备收据与冻结目标不匹配的冲突码）。持久结构见 `_receipt_of`：
`promote_ready` 只认 `node_id / attempt / epoch / set_manifest_sha256 / index_sha256`，
材料与索引合同因此折叠进 `index_sha256`。
"""

from __future__ import annotations

import json
import uuid

import pytest

import support

from dfc.common import jsonx, timeutil
from dfc.common.errors import ApiError, http_status_of
from dfc.runtime.resources import codec
from dfc.services.exec import resource_update as ru
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import exec_ops as exec_ops_handlers
from dfc.web.handlers.ext import exec_resource_updates as exec_ru_handlers
from dfc.web.handlers.ext import exec_view as exec_view_handlers

# 同目录兄弟模块（`tests/integration` 无 `__init__.py`，pytest 把本目录放进 sys.path；
# 先例见 `tests/integration/test_node_operation_reporting.py:43`）。借用它的节点种子与
# 事件上报夹具，避免在本文件重复一份节点身份签发流程。
import test_identity_prepared_event as identity_base

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(exec_ops_handlers.ROUTES)
    + list(exec_view_handlers.ROUTES)
    + list(exec_ru_handlers.ROUTES)
)

#: `content_hash` 只是形状占位（与 `test_resource_update_advance.py` 同款）。
SHA_ZERO = "0" * 64

ROWS_A = [{"id": 1, "amt": 10}, {"id": 2, "amt": 20}]
SNAPSHOT_A = codec.pack(ROWS_A)
SHA_A = SNAPSHOT_A.sha256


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
            db = Database(api_db, name="dfc-test-ru-prepared", min_size=1, max_size=2)
            await db.open()
            try:
                await scenario(api, db)
            finally:
                await db.close()

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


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
    # `owner_instance_id` 必须一起写：冻结候选的实例标识为空时，收据无法与租约比对，
    # 「上次那个实例的收据」就会被当成本次的（D-080 要挡的正是这种情况）。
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


async def _post(api, token, execution_id: str, body: dict):
    return await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=token,
        body=body,
        headers={"Idempotency-Key": _key()},
    )


async def _set_row(db: Database, set_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT id, members, manifest_sha256 FROM dfc_execution_resource_set WHERE id = %s",
        (set_id,),
    )
    assert row is not None, f"资源集 {set_id} 不存在"
    return dict(row)


async def _scope(db: Database, execution_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT active_resource_set_id, revision FROM dfc_execution_resource_scope"
        " WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, f"step {step_id} 没有 scope 行"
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


async def _receipt_count(db: Database, execution_id: str, update_id: str, step_id: str) -> int:
    row = await _step_row(db, execution_id, update_id, step_id)
    receipts = row["preparation_receipts"]
    if isinstance(receipts, str):
        receipts = json.loads(receipts)
    return len(receipts or [])


# --------------------------------------------------------------------------- #
# 收据参数：与 `record_prepared_receipt` 的校验口径一一对应
# --------------------------------------------------------------------------- #
def _material_digest(pairs: list[tuple[str, str]]) -> str:
    """「完整目标材料」摘要：按 `binding_id` 排序的 `{binding_id, payload_sha256}`。"""
    rows = [
        {"binding_id": binding_id, "payload_sha256": sha256}
        for binding_id, sha256 in pairs
    ]
    rows.sort(key=lambda item: item["binding_id"])
    return jsonx.canonical_digest(rows)


def _index_entries(*binding_ids: str) -> list[dict]:
    """索引核验记录；合同的真值是 `_binding_member` 里写的 `canonical_digest({})`。"""
    contract = jsonx.canonical_digest({})
    return [
        {"binding_id": binding_id, "index_contract_sha256": contract, "verified": True}
        for binding_id in binding_ids
    ]


async def _prepared(
    db: Database,
    update: dict,
    step_id: str,
    *,
    bindings: list[tuple[str, str]],
    snapshot: codec.Snapshot = SNAPSHOT_A,
    **overrides,
) -> dict:
    """按「该步骤的真实冻结事实」拼一份合法收据参数，`overrides` 用来造错。"""
    step = next(item for item in update["steps"] if item["step_id"] == step_id)
    target_set = await _set_row(db, step["target_resource_set_id"])
    kwargs = {
        "worker": "node-01",
        "manifest_sha256": target_set["manifest_sha256"],
        "material_sha256": _material_digest(bindings),
        "size_bytes": snapshot.size_bytes,
        "row_count": snapshot.row_count,
        "columns": list(snapshot.columns),
        "codec": codec.FORMAT_VERSION,
        "order_sha256": jsonx.canonical_digest({"order": [list(snapshot.columns)]}),
        "indexes": _index_entries(*[binding for binding, _ in bindings]),
    }
    kwargs.update(overrides)
    return kwargs


async def _prepare_update(
    api,
    db: Database,
    *,
    flow_id: str,
    steps: tuple[str, ...] = ("s1",),
    resource_id: str = "res_a",
    version_id: str = "ver_a1",
    snapshot: codec.Snapshot = SNAPSHOT_A,
) -> tuple[str, str, dict]:
    """种流程与资源 → 跑起来 → 受理一次资源更新 → 推进到 preparing。"""
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await _seed_runnable_flow(db, flow_id, steps=list(steps))
    await _seed_resource(db, resource_id, created_by=admin_id, versions=[(version_id, snapshot)])

    started = await api.post(
        f"/flows/{flow_id}/run", token=token, body={}, headers={"Idempotency-Key": _key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    for step_id in steps:
        await _mark_step_running(db, execution_id, step_id)

    accepted = await _post(
        api,
        token,
        execution_id,
        _body(
            1,
            [
                _step_body(
                    step_id,
                    [_target(f"b{index}", resource_id, version_id, snapshot.sha256)],
                )
                for index, step_id in enumerate(steps, start=1)
            ],
        ),
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    first = await ru.advance_updates(db, limit=10)
    assert first["preparing"] >= 1, first
    row = await _update_row(db, execution_id, update["update_id"])
    assert row["state"] == "preparing", row
    return token, execution_id, update


# --------------------------------------------------------------------------- #
# 1. 生产写入方 + 推进到 ready
# --------------------------------------------------------------------------- #
async def _scenario_records_and_advances(api: support.Api, db: Database) -> None:
    token, execution_id, update = await _prepare_update(api, db, flow_id="flow_prep")
    update_id = update["update_id"]
    before = await _update_row(db, execution_id, update_id)

    written = await ru.record_prepared_receipt(
        db,
        execution_id,
        update_id,
        "s1",
        **await _prepared(db, update, "s1", bindings=[("b1", SHA_A)]),
    )
    assert written["advanced"] is True, written
    assert written["reason"] == "receipt_recorded", written
    after = await _update_row(db, execution_id, update_id)
    assert after["revision"] == before["revision"] + 1, after
    step = await _step_row(db, execution_id, update_id, "s1")
    assert step["state"] == "preparing", step
    receipts = step["preparation_receipts"]
    if isinstance(receipts, str):
        receipts = json.loads(receipts)
    assert len(receipts) == 1, receipts
    stored = receipts[0]
    # 只持久 `_receipt_of` 的 10 键：材料/索引折进 index_sha256，不新增键名。
    assert stored["node_id"] == "node-01", stored
    assert stored["attempt"] == 1 and stored["epoch"] == 1, stored
    assert stored["set_manifest_sha256"] == (
        await _set_row(db, update["steps"][0]["target_resource_set_id"])
    )["manifest_sha256"], stored
    assert len(stored["index_sha256"]) == 64, stored
    assert set(stored) == {
        "node_id",
        "owner",
        "owner_instance_id",
        "lease_id",
        "attempt",
        "epoch",
        "set_manifest_sha256",
        "index_sha256",
        "ready_at",
        "error_code",
        "reason",
    }, stored

    stats = await ru.advance_updates(db, limit=10)
    assert stats["ready"] == 1, stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "ready" and row["ready_at"] is not None, row
    scope = await _scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == update["steps"][0]["target_resource_set_id"], scope
    assert scope["revision"] == 2, scope


# --------------------------------------------------------------------------- #
# 2. 只写了一部分步骤：保持 preparing，reason 明说缺收据
# --------------------------------------------------------------------------- #
async def _scenario_partial_stays_preparing(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(
        api, db, flow_id="flow_partial", steps=("s1", "s2")
    )
    update_id = update["update_id"]

    await ru.record_prepared_receipt(
        db,
        execution_id,
        update_id,
        "s1",
        **await _prepared(db, update, "s1", bindings=[("b1", SHA_A)]),
    )
    before = await _update_row(db, execution_id, update_id)
    assert before["state"] == "preparing", before

    stats = await ru.advance_updates(db, limit=10)
    assert stats["ready"] == 0 and stats["waiting"] == 1, stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "preparing", row
    assert row["revision"] == before["revision"], row

    single = await ru.promote_ready(db, execution_id, update_id)
    assert single["advanced"] is False, single
    assert single["reason"] == "not_ready", single
    assert single["pending_steps"] == ["s2"], single
    assert single["error_code"] == "resource_update.receipt_missing", single
    assert "s2" in single["detail"], single

    # 补齐 s2 之后才 ready，且 active 集两个步骤一起提交
    await ru.record_prepared_receipt(
        db,
        execution_id,
        update_id,
        "s2",
        **await _prepared(db, update, "s2", bindings=[("b2", SHA_A)]),
    )
    ready = await ru.promote_ready(db, execution_id, update_id)
    assert ready["advanced"] is True and ready["reason"] == "ready", ready
    for index, step_id in enumerate(("s1", "s2")):
        scope = await _scope(db, execution_id, step_id)
        assert (
            scope["active_resource_set_id"]
            == update["steps"][index]["target_resource_set_id"]
        ), scope
    for step_id in ("s1", "s2"):
        assert (await _step_row(db, execution_id, update_id, step_id))["state"] == "ready"


# --------------------------------------------------------------------------- #
# 3. 摘要/大小/列/清单不符 → 明确错误码且不落库
# --------------------------------------------------------------------------- #
async def _scenario_rejects_mismatch(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_mismatch")
    update_id = update["update_id"]
    baseline = await _update_row(db, execution_id, update_id)
    good = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    cases = [
        (
            {"material_sha256": "2" * 64},
            "resource_update.receipt_conflict",
            409,
            "与本次冻结的目标材料不一致",
        ),
        (
            {"size_bytes": SNAPSHOT_A.size_bytes + 7},
            "resource_update.receipt_conflict",
            409,
            "大小不一致",
        ),
        (
            {"row_count": SNAPSHOT_A.row_count + 1},
            "resource_update.receipt_conflict",
            409,
            "行数不一致",
        ),
        ({"columns": ["id"]}, "resource_update.receipt_conflict", 409, "列不一致"),
        (
            {"manifest_sha256": "3" * 64},
            "resource_update.receipt_conflict",
            409,
            "与本次冻结的目标资源集不一致",
        ),
        # 形状/缺项仍是 400，不升级成冲突码（契约 :1693「形状或缺项 400 common.bad_param」）
        ({"order_sha256": "not-a-digest"}, "common.bad_param", 400, "64 位小写十六进制摘要"),
        ({"codec": 99}, "resource_update.receipt_conflict", 409, "编码格式版本"),
        ({"indexes": []}, "resource_update.receipt_conflict", 409, "索引核验记录"),
        (
            {
                "indexes": [
                    {
                        "binding_id": "b1",
                        "index_contract_sha256": jsonx.canonical_digest({}),
                        "verified": False,
                    }
                ]
            },
            "common.bad_param",
            400,
            "索引未核验通过",
        ),
    ]
    for overrides, expected_err, expected_status, needle in cases:
        with pytest.raises(ApiError) as caught:
            await ru.record_prepared_receipt(
                db,
                execution_id,
                update_id,
                "s1",
                **{**good, **overrides},
            )
        assert caught.value.err == expected_err, (overrides, caught.value.err)
        assert http_status_of(caught.value.err) == expected_status, (
            overrides,
            caught.value.err,
        )
        assert needle in caught.value.message, (overrides, caught.value.message)
        # 任何一次被拒都不得留下收据，也不得推进 revision
        assert await _receipt_count(db, execution_id, update_id, "s1") == 0, overrides
        assert (
            await _update_row(db, execution_id, update_id)
        )["revision"] == baseline["revision"], overrides


# --------------------------------------------------------------------------- #
# 4. 幂等：重复上报同一份结果不推进 revision
# --------------------------------------------------------------------------- #
async def _scenario_idempotent(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_repeat")
    update_id = update["update_id"]
    args = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    first = await ru.record_prepared_receipt(
        db, execution_id, update_id, "s1", **args
    )
    assert first["advanced"] is True, first
    row = await _update_row(db, execution_id, update_id)
    revision = row["revision"]

    second = await ru.record_prepared_receipt(
        db, execution_id, update_id, "s1", **args
    )
    assert second["advanced"] is False, second
    assert second["reason"] == "unchanged", second
    assert (await _update_row(db, execution_id, update_id))["revision"] == revision
    assert await _receipt_count(db, execution_id, update_id, "s1") == 1


# --------------------------------------------------------------------------- #
# 5. 冻结候选/租约不符 → lease.fenced
# --------------------------------------------------------------------------- #
async def _scenario_rejects_stale_candidate(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_lease")
    update_id = update["update_id"]
    baseline = await _update_row(db, execution_id, update_id)
    good = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    for overrides in (
        {"attempt": 9},
        {"epoch": 9},
        {"owner_instance_id": "inst-someone-else"},
        {"worker": "node-99"},
    ):
        with pytest.raises(ApiError) as caught:
            await ru.record_prepared_receipt(
                db, execution_id, update_id, "s1", **{**good, **overrides}
            )
        assert caught.value.err == "lease.fenced", (overrides, caught.value.err)
        assert await _receipt_count(db, execution_id, update_id, "s1") == 0, overrides
        assert (
            await _update_row(db, execution_id, update_id)
        )["revision"] == baseline["revision"], overrides


# --------------------------------------------------------------------------- #
# 6. 步骤行内租约已推进 → 以行内为准，旧租约的收据一律 lease.fenced
# --------------------------------------------------------------------------- #
async def _scenario_rejects_advanced_row_lease(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_row_lease")
    update_id = update["update_id"]
    baseline = await _update_row(db, execution_id, update_id)
    good = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    # 模拟「这一步已经被新租约接管」：行内 attempt/epoch 推进，而冻结候选快照仍是旧的。
    # 只比「调用方 vs 冻结候选」的实现会放行这种旧 owner 的收据（D-080 要挡的正是它）。
    await db.execute(
        "UPDATE dfc_exec_step SET attempt = 2, epoch = 2"
        " WHERE execution_id = %s AND step_id = %s",
        (execution_id, "s1"),
    )

    for overrides in (
        {"attempt": 1, "epoch": 1},  # 调用方拿着已经过期的租约
        {},  # 完全不声明租约：靠「冻结候选 vs 行内」那道闸拦住
    ):
        with pytest.raises(ApiError) as caught:
            await ru.record_prepared_receipt(
                db, execution_id, update_id, "s1", **{**good, **overrides}
            )
        assert caught.value.err == "lease.fenced", (overrides, caught.value.err)
        assert await _receipt_count(db, execution_id, update_id, "s1") == 0, overrides
        assert (
            await _update_row(db, execution_id, update_id)
        )["revision"] == baseline["revision"], overrides


# --------------------------------------------------------------------------- #
# 7. 未知步骤 → step_not_found（不静默建成新步骤）
# --------------------------------------------------------------------------- #
async def _scenario_unknown_step(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_unknown")
    update_id = update["update_id"]
    good = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    with pytest.raises(ApiError) as caught:
        await ru.record_prepared_receipt(db, execution_id, update_id, "s9", **good)
    assert caught.value.err == "resource_update.step_not_found", caught.value.err


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_prepared_receipt_records_and_advances(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_records_and_advances)


def test_prepared_receipt_partial_stays_preparing(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_partial_stays_preparing)


def test_prepared_receipt_rejects_mismatch(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_mismatch)


def test_prepared_receipt_is_idempotent(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_idempotent)


def test_prepared_receipt_rejects_stale_candidate(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_stale_candidate)


def test_prepared_receipt_rejects_advanced_row_lease(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_advanced_row_lease)


def test_prepared_receipt_unknown_step(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_unknown_step)


# --------------------------------------------------------------------------- #
# 8. 自报 verified=true 不豁免服务端复算：索引合同以冻结事实为准（D-210 收据第 2 点）
# --------------------------------------------------------------------------- #
async def _scenario_rejects_forged_verified_index(api: support.Api, db: Database) -> None:
    _token, execution_id, update = await _prepare_update(api, db, flow_id="flow_forged_index")
    update_id = update["update_id"]
    baseline = await _update_row(db, execution_id, update_id)
    good = await _prepared(db, update, "s1", bindings=[("b1", SHA_A)])

    # 形状合法、binding 覆盖完整、`verified` 也自报 True，只是合同摘要不是本次冻结的
    # 那一份。若服务端相信 worker 的自报（而不是拿 `index_spec_sha256` 复算），
    # 这条会被当成合格收据落库，索引可以随便糊过去。
    forged = [{"binding_id": "b1", "index_contract_sha256": "7" * 64, "verified": True}]
    with pytest.raises(ApiError) as caught:
        await ru.record_prepared_receipt(
            db, execution_id, update_id, "s1", **{**good, "indexes": forged}
        )
    assert caught.value.err == "resource_update.receipt_conflict", caught.value.err
    assert http_status_of(caught.value.err) == 409
    assert "绑定 b1 的索引合同与本次冻结的不一致" in caught.value.message, caught.value.message

    # 不落收据、不推进 revision、也不因为「客户端说核验过了」就置 ready
    assert await _receipt_count(db, execution_id, update_id, "s1") == 0
    after = await _update_row(db, execution_id, update_id)
    assert after["revision"] == baseline["revision"], after
    assert after["state"] == "preparing", after
    stats = await ru.advance_updates(db, limit=10)
    assert stats["ready"] == 0, stats
    row = await _update_row(db, execution_id, update_id)
    assert row["state"] == "preparing" and row["ready_at"] is None, row

    # 同一份收据把合同改回冻结真值就应当被接受——证明拒绝的原因是合同不符，
    # 而不是这条收据别的什么地方非法。
    written = await ru.record_prepared_receipt(
        db, execution_id, update_id, "s1", **good
    )
    assert written["advanced"] is True, written


# --------------------------------------------------------------------------- #
# 9. 路径 task 段与请求体 task_id 必须一致（D-210 收据第 1 点）
# --------------------------------------------------------------------------- #
async def _scenario_event_rejects_task_id_mismatch(
    api: support.Api, db: Database
) -> None:
    admin = await api.ready_token()
    await identity_base._seed_node(db, identity_base.NODE_ID)
    credentials = await identity_base._issue_identity(api, admin, identity_base.NODE_ID)
    execution_id, update = await identity_base._prepare_update(
        api, db, admin, flow_id="flow_task_id_mismatch"
    )
    body = await identity_base._event_body(db, update)
    # 路径段是 `{task}`（这里是 execution_id），体里另给一个不同的 task_id。
    body["task_id"] = "s1"

    response = await identity_base._post_event(api, credentials, execution_id, body)
    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.err
    assert "路径与请求体的 task_id 不一致" in response.message, response.message
    assert (
        await _receipt_count(db, execution_id, update["update_id"], "s1") == 0
    ), "task_id 不一致的事件不得落收据"


# --------------------------------------------------------------------------- #
# 10. 202 回执键集快照：不因为准备收据而多返回字段（D-210 收据第 3 点）
# --------------------------------------------------------------------------- #
_RECEIPT_KEYS = {
    "accepted",
    "event_revision",
    "received_at",
    "event_id",
    "event_type",
    "task_id",
    "principal_id",
    "node_id",
    "resource_update",
}
_RESOURCE_UPDATE_KEYS = {
    "update_id",
    "step_id",
    "set_manifest_sha256",
    "index_sha256",
    "ready_at",
}


async def _scenario_receipt_keyset_is_stable(api: support.Api, db: Database) -> None:
    admin = await api.ready_token()
    await identity_base._seed_node(db, identity_base.NODE_ID)
    credentials = await identity_base._issue_identity(api, admin, identity_base.NODE_ID)
    execution_id, update = await identity_base._prepare_update(
        api, db, admin, flow_id="flow_receipt_keyset"
    )
    body = await identity_base._event_body(db, update)
    response = await identity_base._post_event(api, credentials, execution_id, body)
    assert response.status == 202, response.raw
    assert set(response.data) == _RECEIPT_KEYS, set(response.data)
    summary = response.data["resource_update"]
    assert set(summary) == _RESOURCE_UPDATE_KEYS, set(summary)
    # 材料摘要只进库、不进回执：回执里没有任何材料的原始字节或额外摘要字段
    for forbidden in ("material_sha256", "material", "columns", "row_count", "path"):
        assert forbidden not in response.data, forbidden


def test_prepared_receipt_rejects_forged_verified_index(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rejects_forged_verified_index)


def test_prepared_event_rejects_task_id_mismatch(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_event_rejects_task_id_mismatch)


def test_prepared_event_receipt_keyset_is_stable(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_receipt_keyset_is_stable)
