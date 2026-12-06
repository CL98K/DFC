"""B11 / B13 回归：对账批准必须比对 effect 内容，补偿必须核权限/成员/代次/摘要。

审查条目（`docs/impl/full-repository-audit-2026-12-06.md` 行 206、208）：

- B11 `dfc/services/delivery/delivery.py:624-639,855-868,1090-1115`：批准复核只比
  `execution/step/partition/chunk` 四元组，**同键换 payload/幂等键/attempt/epoch
  仍会批**——冻结的「收据身份」与当前收据不一致却放行，等于批准了一份没核对过
  的结论。
- B13 `:1224-1330`：`compensate` 只核交付可见性，不像 `reconcile`（`:791-795`）
  核 `runtime.execution.recovery` 权限与目标空间 active 成员；`:1324` 的意图写入
  不增 `state_revision`、不拒已存在的 pending 意图，且 `plan_hash` 取**存储值**
  而不是按当前批准计划重算——存储摘要被改动后照样能驱动补偿。

只覆盖这两条的最小触发条件；其余对账口径在 `test_delivery_reconciliation_flow.py`。
"""

from __future__ import annotations

import uuid
from typing import Any

import support
from psycopg.types.json import Jsonb

from dfc.common import jsonx, timeutil
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers.ext import deliveries as delivery_handlers

DOMAIN_ROUTES = list(delivery_handlers.ROUTES)

PASSWORD = "Passw0rd#2026"
CAPABILITY = "dfc.rowset.delete_by_keys"
UNKNOWN = "delivery.reconciliation_required"
FORBIDDEN = "auth.forbidden"


# --------------------------------------------------------------------------- #
# 运行器 / 路由
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await _ensure_admin_member(api_db)
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# DB 辅助
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-b2b-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-b2b-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _ensure_admin_member(dsn: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at)"
        " SELECT %s, id, 'active', 'admin', now() FROM dfc_user WHERE account = 'admin'"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active'",
        (support.TEST_WORKSPACE_ID,),
    )


async def _seed_unknown_case(
    dsn: str,
    execution_id: str,
    delivery_id: str,
    *,
    owner: str = "admin",
) -> tuple[str, str]:
    """结果不明的一条交付 + 一条 `BLOCKED_UNKNOWN` 收据 + 预注册补偿能力。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, created_by, flow_owner, workspace_id, recovery_state)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_b2b",
            "r1",
            f"run_{execution_id}",
            "succeeded",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            owner,
            owner,
            support.TEST_WORKSPACE_ID,
            "blocked_unknown",
        ),
    )
    target = {
        "datasource_id": "ds_pg_1",
        "source_class": "postgresql",
        "display_name": "订单库",
        "table_or_collection": "public.orders",
        "topic": None,
    }
    location = {
        "kind": "table",
        "target": "jdbc:postgresql://10.0.0.9:5432/orders?user=etl&password=secret",
        "partition": "dt=2026-11-23",
        "key_range": None,
        "object_version": "v7",
        "release_snapshot_id": "snap_1",
        "snapshot_schema_version": 3,
        "datasource_id": "ds_pg_1",
        "datasource_revision": 4,
        "schema_hash": "a" * 64,
        "write_hash": "b" * 64,
    }
    moment = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_sink_delivery (delivery_id, execution_id, step_id, attempt, epoch,"
        " workspace_id, target_json, external_location_json, input_rows_confirmed,"
        " driver_affected_rows, failed_rows, unknown_rows, preview_rows, preview_kind,"
        " sink_state, reconciliation_state, started_at, completed_at, trace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            delivery_id,
            execution_id,
            "st_1",
            1,
            1,
            "ws_test",
            Jsonb(target),
            Jsonb(location),
            100,
            100,
            0,
            3,
            None,
            None,
            "unknown",
            "none",
            moment,
            moment,
            "t" * 32,
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_sink_effect (execution_id, step_id, partition_id, chunk_id,"
        " payload_sha256, idempotency_key, state, attempt, epoch, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "st_1",
            "dt=2026-11-23",
            "chunk_1",
            "c" * 64,
            f"idem-{execution_id}",
            "BLOCKED_UNKNOWN",
            1,
            1,
            moment,
            moment,
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_delivery_capability (capability_id, display_name, parameters_json,"
        " max_parameters, enabled, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (capability_id) DO NOTHING",
        (
            CAPABILITY,
            "按主键集合定向删除多余写入",
            Jsonb(
                {
                    "target": {"type": "string", "required": True},
                    "keys": {"type": "string_list", "required": True, "max_items": 1000},
                }
            ),
            2,
            True,
            timeutil.utcnow(),
        ),
    )
    return execution_id, delivery_id


async def _add_member(dsn: str, user_id: str, *, status: str = "active") -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at)"
        " VALUES ('ws_test', %s, %s, 'admin', now())"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = EXCLUDED.status",
        (user_id, status),
    )


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, account
    return rows[0]["id"]


async def _make_user(
    api: support.Api, admin: str, account: str, *, role_key: str, runtime_monitor: bool = True
) -> str:
    """自定义角色账号（业务模块集合全开，可关掉 `runtime_monitor` 造无 recovery 权限者）。"""
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": role_key,
            "name": f"B13 账号-{role_key}",
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw
    modules = {
        module_id: module_id not in ("identity", "service_log")
        for module_id in perm.MODULE_IDS
    }
    modules["runtime_monitor"] = runtime_monitor
    saved = await api.put(
        f"/permissions/{role_key}",
        token=admin,
        body={
            "expected_permission_revision": await api.permission_revision(admin),
            "modules": modules,
        },
    )
    assert saved.status == 200, saved.raw
    made = await api.create_user(admin, account, role=role_key, password=PASSWORD)
    assert made.status == 201, made.raw
    return await api.login_token(account, PASSWORD)


# --------------------------------------------------------------------------- #
# 请求辅助
# --------------------------------------------------------------------------- #
def _propose_body(*, revision: int = 1, decision: str = "confirmed_applied", **extra: Any):
    body: dict[str, Any] = {
        "expected_state_revision": revision,
        "decision": decision,
        "note": "已确认目标端状态",
        "isolation_evidence": {"old_writer": "已停止", "checked_at": "2026-11-30T10:00:00Z"},
    }
    body.update(extra)
    return body


async def _propose(api: support.Api, token: str, execution_id: str, delivery_id: str, body):
    return await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=token,
        body=body,
        headers={"Idempotency-Key": _key()},
    )


async def _review(
    api: support.Api,
    token: str,
    execution_id: str,
    delivery_id: str,
    *,
    action: str,
    reconciliation_id: str,
    proposal_hash: str,
    revision: int,
):
    return await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=token,
        body={
            "action": action,
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": revision,
            "proposal_hash": proposal_hash,
            "note": "复核通过",
        },
        headers={"Idempotency-Key": _key()},
    )


async def _compensate(
    api: support.Api,
    token: str,
    execution_id: str,
    delivery_id: str,
    *,
    reconciliation_id: str,
    approved_plan_id: str,
    revision: int,
):
    return await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/compensate",
        token=token,
        body={
            "reconciliation_id": reconciliation_id,
            "approved_plan_id": approved_plan_id,
            "expected_state_revision": revision,
            "note": "补偿多余写入",
        },
        headers={"Idempotency-Key": _key()},
    )


def _current_plan_hash(approved_plan: dict[str, Any]) -> str:
    """现行口径：按当前批准计划重算摘要（排除计划自身的 `plan_hash` 字段）。"""
    body = {key: value for key, value in approved_plan.items() if key != "plan_hash"}
    return jsonx.canonical_digest(body)


# --------------------------------------------------------------------------- #
# B11：同键内容/尝试变化不得批准
# --------------------------------------------------------------------------- #
async def _case_effect_content_change_blocks_approve(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_user(api, admin, "b11rev", role_key="b11_reviewer")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_b11", "dlv_b11", owner="b11rev")
    await _add_member(dsn, await _user_id(dsn, "b11rev"))

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    reconciliation_id = proposed.data["reconciliation_id"]

    # 主键四元组完全不变，换的是「这条收据是什么请求、第几次尝试、哪一代」。
    await _execute(
        dsn,
        "UPDATE dfc_sink_effect SET payload_sha256 = %s, idempotency_key = %s, attempt = %s"
        " WHERE execution_id = %s AND chunk_id = %s",
        ("d" * 64, "idem-swapped", 2, execution_id, "chunk_1"),
    )

    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    # 修前：只比四元组 → 202 直接批准；修后：冻结集与当前集不一致 → 409。
    assert approved.status == 409, approved.raw
    assert approved.err == UNKNOWN
    assert "收据" in approved.message

    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["BLOCKED_UNKNOWN"]
    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state, reconciled_by, sink_state FROM dfc_sink_delivery"
            " WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "none"
    assert delivery["reconciled_by"] is None


def test_approve_rejects_effect_content_changed_after_freeze(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_effect_content_change_blocks_approve)


# --------------------------------------------------------------------------- #
# B13-a：补偿必须核 recovery 权限与 active 成员
# --------------------------------------------------------------------------- #
async def _case_compensate_requires_permission_and_membership(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    weak = await _make_user(
        api, admin, "b13weak", role_key="b13_weak", runtime_monitor=False
    )
    await _add_member(dsn, await _user_id(dsn, "b13weak"))
    execution_id, delivery_id = await _seed_unknown_case(
        dsn, "exe_b13p", "dlv_b13p", owner="b13weak"
    )

    # 无 recovery 权限：403（不是先看对账状态再回一个 409 掩盖权限缺口）。
    denied = await _compensate(
        api,
        weak,
        execution_id,
        delivery_id,
        reconciliation_id="rec_any",
        approved_plan_id=CAPABILITY,
        revision=1,
    )
    assert denied.status == 403, denied.raw
    assert denied.err == FORBIDDEN

    # 有 recovery 权限但不是该空间 active 成员：同样拒——super 的可见性是全局的，
    # 只有 `_require_active_member` 能挡住它（契约 §9.12 要求含 super）。
    await _add_member(dsn, await _user_id(dsn, "admin"), status="removed")
    try:
        not_member = await _compensate(
            api,
            admin,
            execution_id,
            delivery_id,
            reconciliation_id="rec_any",
            approved_plan_id=CAPABILITY,
            revision=1,
        )
    finally:
        await _add_member(dsn, await _user_id(dsn, "admin"))
    assert not_member.status == 403, not_member.raw
    assert not_member.err == FORBIDDEN
    assert "active 成员" in not_member.message


def test_compensate_requires_recovery_permission_and_active_member(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_compensate_requires_permission_and_membership)


# --------------------------------------------------------------------------- #
# B13-b：补偿意图的代次、重复 pending 与 plan_hash 口径
# --------------------------------------------------------------------------- #
async def _case_compensate_intent_guards(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_user(api, admin, "b13rev", role_key="b13_reviewer")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_b13", "dlv_b13", owner="b13rev")
    await _add_member(dsn, await _user_id(dsn, "b13rev"))

    proposed = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="manual_compensation",
            compensation={
                "capability_id": CAPABILITY,
                "parameters": {"target": "public.orders", "keys": ["k1"]},
            },
        ),
    )
    assert proposed.status == 202, proposed.raw
    reconciliation_id = proposed.data["reconciliation_id"]

    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert approved.status == 202, approved.raw

    plan = (
        await _fetch_all(
            dsn,
            "SELECT approved_plan_id, approved_plan_json, plan_hash FROM dfc_delivery_reconciliation"
            " WHERE reconciliation_id = %s",
            (reconciliation_id,),
        )
    )[0]
    revision = (
        await _fetch_all(
            dsn, "SELECT state_revision FROM dfc_sink_delivery WHERE delivery_id = %s", (delivery_id,)
        )
    )[0]["state_revision"]
    approved_plan = dict(plan["approved_plan_json"])
    expected_hash = _current_plan_hash(approved_plan)
    assert plan["plan_hash"] == expected_hash

    # 存储摘要被改动（批准计划本体未变）：修前取存储值照发，修后必须拒。
    await _execute(
        dsn,
        "UPDATE dfc_delivery_reconciliation SET plan_hash = %s WHERE reconciliation_id = %s",
        ("e" * 64, reconciliation_id),
    )
    tampered = await _compensate(
        api,
        admin,
        execution_id,
        delivery_id,
        reconciliation_id=reconciliation_id,
        approved_plan_id=plan["approved_plan_id"],
        revision=revision,
    )
    assert tampered.status == 409, tampered.raw
    assert tampered.err == UNKNOWN
    assert "摘要" in tampered.message

    await _execute(
        dsn,
        "UPDATE dfc_delivery_reconciliation SET plan_hash = %s WHERE reconciliation_id = %s",
        (expected_hash, reconciliation_id),
    )
    first = await _compensate(
        api,
        admin,
        execution_id,
        delivery_id,
        reconciliation_id=reconciliation_id,
        approved_plan_id=plan["approved_plan_id"],
        revision=revision,
    )
    assert first.status == 202, first.raw
    assert first.data["plan_hash"] == expected_hash
    # 意图本身推进代次：修前只写 revision，state_revision 不动。
    assert first.data["state_revision"] == revision + 1
    delivery = (
        await _fetch_all(
            dsn,
            "SELECT state_revision, compensation_json FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["state_revision"] == revision + 1
    assert delivery["compensation_json"]["state"] == "pending"
    assert delivery["compensation_json"]["plan_hash"] == expected_hash

    # 已有一笔 pending 意图：不得被第二次请求覆盖。
    second = await _compensate(
        api,
        admin,
        execution_id,
        delivery_id,
        reconciliation_id=reconciliation_id,
        approved_plan_id=plan["approved_plan_id"],
        revision=revision + 1,
    )
    assert second.status == 409, second.raw
    assert second.err == UNKNOWN
    assert "待执行" in second.message
    after = (
        await _fetch_all(
            dsn,
            "SELECT state_revision, compensation_json FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert after["state_revision"] == revision + 1
    assert after["compensation_json"]["compensation_id"] == first.data["compensation_id"]


def test_compensate_intent_rejects_tampered_hash_and_pending_overwrite(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_compensate_intent_guards)
