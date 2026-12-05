"""§9.12 Sink unknown 人工闭环：隔离前置 / 双人复核 / 逐条 effect 关联 / 终态推进。

覆盖 task-104 的七条验收（真实 PG + 真实 HTTP，不 mock 服务层）：

1. 提案缺证据拒绝，且**非隔离执行不得发起提案**（契约 `:1794`「申请必须来自隔离执行」）；
2. 自审拒绝（提案人与复核人 user_id 必须不同，SUPER 也不得自批）；
3. 双人复核后批准，交付结论与批准计划落库；
4. 批准时逐条 effect 落终态，并在 `dfc_delivery_reconciliation_effect` 逐条关联；
5. 未全终结不得终态：交付只在**本步骤收据全部终结**后离开 unknown，执行恢复门禁
   只在**整条执行没有未终结收据且没有待对账交付**时放开；解除门禁不自动恢复执行；
6. 重复提交幂等（同 `Idempotency-Key` 回放同响应、异键二次批准 409、不重复应用 effect）；
7. 越权拒绝 403 且不泄露存在性（非成员一律 404，与不存在的执行同形）。

**设计裁决**（`docs/design/接口契约.md:1782-1803`，不发明字段）：
`manual_compensation` 只是「批准了计划」，补偿实际完成前交付仍保持结果不明，因此终态
推进只发生在 `confirmed_applied` / `confirmed_not_applied`；「逐条 effect：重放 / 标记完成 /
放弃」的落地形式就是提案冻结的逐条 effect 记录 + 批准后的 `state_after` / `applied_at`
关联，再加已冻结的重放（`UNKNOWN_EFFECT_STATE` 收据）与补偿计划（`approved_plan_id`），
不新增 per-effect 自由动作字段。
"""

from __future__ import annotations

import uuid
from typing import Any

import support
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers.ext import deliveries as delivery_handlers

DOMAIN_ROUTES = list(delivery_handlers.ROUTES)

PASSWORD = "Passw0rd#2026"
CAPABILITY = "dfc.rowset.delete_by_keys"
UNKNOWN = "delivery.reconciliation_required"
RECONCILE_PATH = "/executions/{execution_id}/deliveries/{delivery_id}/reconcile"


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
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
    db = Database(dsn, name="dfc-test-sinkclose-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-sinkclose-read", min_size=1, max_size=2)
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


async def _seed_execution(
    dsn: str, execution_id: str, *, owner: str = "admin", recovery_state: str = "blocked_unknown"
) -> str:
    """种一条执行；`recovery_state` 默认就是运行时在 sink 结果不明时置上的门禁。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, created_by, flow_owner, workspace_id, recovery_state)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_sinkclose",
            "r1",
            f"run_{execution_id}",
            "failed",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            owner,
            owner,
            support.TEST_WORKSPACE_ID,
            recovery_state,
        ),
    )
    return execution_id


async def _seed_delivery(
    dsn: str, delivery_id: str, execution_id: str, *, step_id: str = "st_1", unknown_rows: int = 3
) -> str:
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
            step_id,
            1,
            1,
            "ws_test",
            Jsonb(target),
            Jsonb(location),
            100,
            100,
            0,
            unknown_rows,
            None,
            None,
            "unknown",
            "none",
            timeutil.utcnow(),
            timeutil.utcnow(),
            "t" * 32,
        ),
    )
    return delivery_id


async def _seed_effect(dsn: str, execution_id: str, chunk_id: str, *, step_id: str = "st_1") -> None:
    moment = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_sink_effect (execution_id, step_id, partition_id, chunk_id,"
        " payload_sha256, idempotency_key, state, attempt, epoch, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            "dt=2026-11-23",
            chunk_id,
            "c" * 64,
            f"idem-{execution_id}-{chunk_id}",
            "BLOCKED_UNKNOWN",
            1,
            1,
            moment,
            moment,
        ),
    )


async def _seed_capability(dsn: str) -> None:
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


async def _add_member(dsn: str, user_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at)"
        " VALUES ('ws_test', %s, 'active', 'admin', now())"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = EXCLUDED.status",
        (user_id,),
    )


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, account
    return rows[0]["id"]


async def _make_account(
    api: support.Api,
    admin: str,
    account: str,
    *,
    role_key: str,
    modules_off: tuple[str, ...] = (),
    member: bool = True,
    dsn: str | None = None,
) -> str:
    """自定义角色 + 业务模块的账号；`modules_off` 关掉某模块（用于验证 403）。"""
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": role_key,
            "name": f"交付复核人-{role_key}",
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw
    saved = await api.put(
        f"/permissions/{role_key}",
        token=admin,
        body={
            "expected_permission_revision": await api.permission_revision(admin),
            "modules": {
                module_id: module_id not in {"identity", "service_log", *modules_off}
                for module_id in perm.MODULE_IDS
            },
        },
    )
    assert saved.status == 200, saved.raw
    made = await api.create_user(admin, account, role=role_key, password=PASSWORD)
    assert made.status == 201, made.raw
    if member:
        assert dsn is not None
        await _add_member(dsn, await _user_id(dsn, account))
    return await api.login_token(account, PASSWORD)


async def _seed_unknown_case(
    dsn: str,
    execution_id: str,
    delivery_id: str,
    *,
    chunks: tuple[str, ...] = ("chunk_1",),
    step_id: str = "st_1",
    recovery_state: str = "blocked_unknown",
) -> tuple[str, str]:
    await _seed_execution(dsn, execution_id, recovery_state=recovery_state)
    await _seed_delivery(dsn, delivery_id, execution_id, step_id=step_id)
    for chunk_id in chunks:
        await _seed_effect(dsn, execution_id, chunk_id, step_id=step_id)
    await _seed_capability(dsn)
    return execution_id, delivery_id


# --------------------------------------------------------------------------- #
# API 辅助
# --------------------------------------------------------------------------- #
def _propose_body(
    *, revision: int = 1, decision: str = "confirmed_applied", **extra: Any
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "expected_state_revision": revision,
        "decision": decision,
        "note": "已确认目标端状态",
        "isolation_evidence": {"old_writer": "已停止", "checked_at": "2026-11-30T10:00:00Z"},
    }
    body.update(extra)
    return body


def _path(execution_id: str, delivery_id: str) -> str:
    return RECONCILE_PATH.format(execution_id=execution_id, delivery_id=delivery_id)


async def _propose(
    api: support.Api, token: str, execution_id: str, delivery_id: str, body: dict[str, Any]
):
    return await api.post(
        _path(execution_id, delivery_id),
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
    note: str = "复核通过",
    key: str | None = None,
):
    return await api.post(
        _path(execution_id, delivery_id),
        token=token,
        body={
            "action": action,
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": revision,
            "proposal_hash": proposal_hash,
            "note": note,
        },
        headers={"Idempotency-Key": key or _key()},
    )


async def _detail(api: support.Api, token: str, execution_id: str, delivery_id: str):
    return await api.get(f"/executions/{execution_id}/deliveries/{delivery_id}", token=token)


async def _delivery_row(dsn: str, execution_id: str, delivery_id: str) -> dict[str, Any]:
    rows = await _fetch_all(
        dsn,
        "SELECT sink_state, reconciliation_state, state_revision, revision, reconciled_by,"
        " reconciled_at, current_reconciliation_id, approved_plan_id"
        " FROM dfc_sink_delivery WHERE execution_id = %s AND delivery_id = %s",
        (execution_id, delivery_id),
    )
    assert rows, (execution_id, delivery_id)
    return rows[0]


async def _recovery_state(dsn: str, execution_id: str) -> str:
    rows = await _fetch_all(dsn, "SELECT recovery_state FROM dfc_execution WHERE id = %s", (execution_id,))
    assert rows, execution_id
    return rows[0]["recovery_state"]


async def _effect_states(dsn: str, execution_id: str) -> dict[str, str]:
    rows = await _fetch_all(
        dsn,
        "SELECT chunk_id, state FROM dfc_sink_effect WHERE execution_id = %s ORDER BY chunk_id",
        (execution_id,),
    )
    return {row["chunk_id"]: row["state"] for row in rows}


async def _proposal_rows(dsn: str, delivery_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT reconciliation_id, state, decision, proposal_hash, effect_count, approved_plan_id"
        " FROM dfc_delivery_reconciliation WHERE delivery_id = %s ORDER BY proposed_at",
        (delivery_id,),
    )


async def _effect_links(dsn: str, reconciliation_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT execution_id, step_id, partition_id, chunk_id, state_after, applied_at"
        " FROM dfc_delivery_reconciliation_effect WHERE reconciliation_id = %s"
        " ORDER BY chunk_id",
        (reconciliation_id,),
    )


# --------------------------------------------------------------------------- #
# 1. 提案必须带隔离证据，且只能来自隔离执行
# --------------------------------------------------------------------------- #
async def _case_missing_evidence(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_evi", "dlv_evi")

    for broken in ({}, "", "   "):
        body = _propose_body()
        body["isolation_evidence"] = broken
        resp = await _propose(api, admin, execution_id, delivery_id, body)
        assert resp.status == 400, resp.raw
        assert resp.err == "common.bad_param", resp.raw
        assert "必须提供非空的写入隔离证据" in resp.message, resp.message

    # 类型不对（None / 列表 / 数值）没有可核验的隔离事实，同样拒绝
    for wrong_type in (None, ["已停止"], 123):
        body = _propose_body()
        body["isolation_evidence"] = wrong_type
        resp = await _propose(api, admin, execution_id, delivery_id, body)
        assert resp.status == 400, resp.raw
        assert resp.err == "common.bad_param", resp.raw
        assert "必须是对象或字符串" in resp.message, resp.message

    # 缺字段（而不是空值）同样拒绝
    absent = _propose_body()
    absent.pop("isolation_evidence")
    resp = await _propose(api, admin, execution_id, delivery_id, absent)
    assert resp.status == 400, resp.raw
    assert resp.err == "common.bad_param", resp.raw

    # 被拒的提案不落库：没有提案行、交付未被推进
    assert await _proposal_rows(dsn, delivery_id) == []
    row = await _delivery_row(dsn, execution_id, delivery_id)
    assert row["reconciliation_state"] == "none"
    assert row["state_revision"] == 1
    assert row["sink_state"] == "unknown"

    # 证据齐了但执行不在隔离阻塞状态 → 409（契约 :1794「申请必须来自隔离执行」）
    ready_exec, ready_dlv = await _seed_unknown_case(dsn, "exe_ready", "dlv_ready", recovery_state="ready")
    blocked = await _propose(api, admin, ready_exec, ready_dlv, _propose_body())
    assert blocked.status == 409, blocked.raw
    assert blocked.err == UNKNOWN, blocked.raw
    assert "blocked_unknown" in blocked.message, blocked.message
    assert await _proposal_rows(dsn, ready_dlv) == []


def test_proposal_requires_isolation_evidence(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_missing_evidence)


# --------------------------------------------------------------------------- #
# 2. 自审拒绝（SUPER 也不行）
# --------------------------------------------------------------------------- #
async def _case_self_review(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_self", "dlv_self")

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["state"] == "checking"

    self_approve = await _review(
        api,
        admin,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=proposed.data["state_revision"],
    )
    assert self_approve.status == 403, self_approve.raw
    assert self_approve.err == "auth.forbidden", self_approve.raw
    assert "不能复核自己提出的对账提案" in self_approve.message, self_approve.message

    # 自审被拒后一切保持阻塞：effect 未动、交付未落结论、提案仍待复核
    assert await _effect_states(dsn, execution_id) == {"chunk_1": "BLOCKED_UNKNOWN"}
    row = await _delivery_row(dsn, execution_id, delivery_id)
    assert row["reconciliation_state"] == "none"
    assert row["reconciled_by"] is None
    assert row["reconciled_at"] is None
    assert [p["state"] for p in await _proposal_rows(dsn, delivery_id)] == ["proposed"]


def test_self_review_forbidden_even_for_super(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_self_review)


# --------------------------------------------------------------------------- #
# 3. 双人复核后批准
# --------------------------------------------------------------------------- #
async def _case_two_person_approval(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_account(
        api, admin, "reviewer_ok", role_key="sinkclose_ok", dsn=dsn
    )
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_dual", "dlv_dual")

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["reconciliation_state"] == "none", proposed.raw

    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=proposed.data["state_revision"],
    )
    assert approved.status == 202, approved.raw
    assert approved.data["state"] == "approved", approved.raw
    assert approved.data["reconciliation_state"] == "confirmed_applied", approved.raw
    assert approved.data["sink_state"] == "succeeded", approved.raw
    assert approved.data["recovery_state"] == "ready", approved.raw
    assert approved.data["reconciled_by"] == "reviewer_ok", approved.raw

    row = await _delivery_row(dsn, execution_id, delivery_id)
    assert row["reconciliation_state"] == "confirmed_applied"
    assert row["sink_state"] == "succeeded"
    assert row["reconciled_by"] == "reviewer_ok"
    assert row["reconciled_at"] is not None
    assert row["state_revision"] == 3

    detail = await _detail(api, admin, execution_id, delivery_id)
    assert detail.status == 200, detail.raw
    assert detail.data["reconciliation_state"] == "confirmed_applied", detail.data
    assert detail.data["sink_state"] == "succeeded", detail.data
    assert detail.data["reconciled_by"] == "reviewer_ok", detail.data
    assert detail.data["approved_plan_id"] is None, detail.data
    summary = detail.data["reconciliation_summary"]
    assert summary["state"] == "resolved_applied", summary
    assert summary["decision"] == "confirmed_applied", summary


def test_two_person_review_approves_plan(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_two_person_approval)


# --------------------------------------------------------------------------- #
# 4. 逐条 effect 执行与关联
# --------------------------------------------------------------------------- #
async def _case_per_effect_association(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_account(api, admin, "reviewer_eff", role_key="sinkclose_eff", dsn=dsn)
    execution_id, delivery_id = await _seed_unknown_case(
        dsn, "exe_eff", "dlv_eff", chunks=("chunk_1", "chunk_2", "chunk_3")
    )

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["effect_count"] == 3, proposed.raw
    reconciliation_id = proposed.data["reconciliation_id"]

    # 提案阶段只冻结：收据一条都不许提前改状态（不自动重放）
    assert set((await _effect_states(dsn, execution_id)).values()) == {"BLOCKED_UNKNOWN"}
    assert await _effect_links(dsn, reconciliation_id) != []
    assert all(link["state_after"] is None for link in await _effect_links(dsn, reconciliation_id))

    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash=proposed.data["proposal_hash"],
        revision=proposed.data["state_revision"],
    )
    assert approved.status == 202, approved.raw

    # 每条 effect 都落到终态，并在关联表里逐条留下 state_after/applied_at
    assert await _effect_states(dsn, execution_id) == {
        "chunk_1": "SUCCEEDED",
        "chunk_2": "SUCCEEDED",
        "chunk_3": "SUCCEEDED",
    }
    links = await _effect_links(dsn, reconciliation_id)
    assert len(links) == 3, links
    assert {link["chunk_id"] for link in links} == {"chunk_1", "chunk_2", "chunk_3"}
    assert {link["step_id"] for link in links} == {"st_1"}
    assert {link["execution_id"] for link in links} == {execution_id}
    assert [link["state_after"] for link in links] == ["SUCCEEDED"] * 3
    assert all(link["applied_at"] is not None for link in links)

    proposals = await _proposal_rows(dsn, delivery_id)
    assert len(proposals) == 1
    assert proposals[0]["effect_count"] == 3


def test_per_effect_execution_and_association(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_per_effect_association)


# --------------------------------------------------------------------------- #
# 5. 未全终结不得终态
# --------------------------------------------------------------------------- #
async def _case_not_all_final(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_account(api, admin, "reviewer_part", role_key="sinkclose_part", dsn=dsn)

    # 同一条执行、两个步骤各一条交付与收据
    execution_id = await _seed_execution(dsn, "exe_part")
    await _seed_delivery(dsn, "dlv_part_1", execution_id, step_id="st_1")
    await _seed_effect(dsn, execution_id, "chunk_1", step_id="st_1")
    await _seed_delivery(dsn, "dlv_part_2", execution_id, step_id="st_2")
    await _seed_effect(dsn, execution_id, "chunk_2", step_id="st_2")
    await _seed_capability(dsn)

    first = await _propose(api, admin, execution_id, "dlv_part_1", _propose_body())
    assert first.status == 202, first.raw
    approved_first = await _review(
        api,
        reviewer,
        execution_id,
        "dlv_part_1",
        action="approve",
        reconciliation_id=first.data["reconciliation_id"],
        proposal_hash=first.data["proposal_hash"],
        revision=first.data["state_revision"],
    )
    assert approved_first.status == 202, approved_first.raw

    # 本步骤收据已全终结 → 这条交付离开 unknown；但整条执行还有 st_2 的未知收据
    # 和待对账交付，恢复门禁必须保持 blocked_unknown（未全终结不得终态）
    assert await _recovery_state(dsn, execution_id) == "blocked_unknown"
    second_row = await _delivery_row(dsn, execution_id, "dlv_part_2")
    assert second_row["sink_state"] == "unknown"
    assert second_row["reconciliation_state"] == "none"
    assert await _effect_states(dsn, execution_id) == {
        "chunk_1": "SUCCEEDED",
        "chunk_2": "BLOCKED_UNKNOWN",
    }

    second = await _propose(api, admin, execution_id, "dlv_part_2", _propose_body())
    assert second.status == 202, second.raw
    approved_second = await _review(
        api,
        reviewer,
        execution_id,
        "dlv_part_2",
        action="approve",
        reconciliation_id=second.data["reconciliation_id"],
        proposal_hash=second.data["proposal_hash"],
        revision=second.data["state_revision"],
    )
    assert approved_second.status == 202, approved_second.raw
    # 全部收据终结 + 无待对账交付 → 门禁才放开（且只放开 recovery_state，不改 status）
    assert await _recovery_state(dsn, execution_id) == "ready"
    exec_rows = await _fetch_all(dsn, "SELECT status FROM dfc_execution WHERE id = %s", (execution_id,))
    assert exec_rows[0]["status"] == "failed"

    # 驳回不推终态：另一条仍 unknown 的交付保持原状
    await _seed_unknown_case(dsn, "exe_rej", "dlv_rej")
    rejected_proposal = await _propose(api, admin, "exe_rej", "dlv_rej", _propose_body())
    assert rejected_proposal.status == 202, rejected_proposal.raw
    rejected = await _review(
        api,
        reviewer,
        "exe_rej",
        "dlv_rej",
        action="reject",
        reconciliation_id=rejected_proposal.data["reconciliation_id"],
        proposal_hash=rejected_proposal.data["proposal_hash"],
        revision=rejected_proposal.data["state_revision"],
        note="证据不足，驳回",
    )
    assert rejected.status == 202, rejected.raw
    assert rejected.data["state"] == "rejected", rejected.raw
    rejected_row = await _delivery_row(dsn, "exe_rej", "dlv_rej")
    assert rejected_row["sink_state"] == "unknown"
    assert rejected_row["reconciliation_state"] == "none"
    assert rejected_row["reconciled_at"] is None
    assert await _recovery_state(dsn, "exe_rej") == "blocked_unknown"
    assert await _effect_states(dsn, "exe_rej") == {"chunk_1": "BLOCKED_UNKNOWN"}


def test_terminal_state_requires_all_effects_final(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_not_all_final)


# --------------------------------------------------------------------------- #
# 6. 重复提交幂等
# --------------------------------------------------------------------------- #
async def _case_idempotent_replay(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_account(api, admin, "reviewer_idem", role_key="sinkclose_idem", dsn=dsn)
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_idem", "dlv_idem")
    body = _propose_body()
    path = _path(execution_id, delivery_id)

    first_key = _key()
    first = await api.post(path, token=admin, body=body, headers={"Idempotency-Key": first_key})
    assert first.status == 202, first.raw
    again = await api.post(path, token=admin, body=body, headers={"Idempotency-Key": first_key})
    assert again.status == 202, again.raw
    assert again.data == first.data, (again.data, first.data)

    # 同键回放不产生第二条提案、也不重复递增 state_revision
    proposals = await _proposal_rows(dsn, delivery_id)
    assert len(proposals) == 1, proposals
    row = await _delivery_row(dsn, execution_id, delivery_id)
    assert row["state_revision"] == 2
    assert row["current_reconciliation_id"] == first.data["reconciliation_id"]

    review_key = _key()
    approve_body = {
        "action": "approve",
        "reconciliation_id": first.data["reconciliation_id"],
        "expected_state_revision": first.data["state_revision"],
        "proposal_hash": first.data["proposal_hash"],
        "note": "复核通过",
    }
    approved = await api.post(path, token=reviewer, body=approve_body, headers={"Idempotency-Key": review_key})
    assert approved.status == 202, approved.raw
    replayed = await api.post(path, token=reviewer, body=approve_body, headers={"Idempotency-Key": review_key})
    assert replayed.status == 202, replayed.raw
    assert replayed.data == approved.data

    # 异键重复批准：提案已批准 → 409，且不重复应用 effect
    duplicated = await api.post(path, token=reviewer, body=approve_body, headers={"Idempotency-Key": _key()})
    assert duplicated.status == 409, duplicated.raw
    assert duplicated.err == UNKNOWN, duplicated.raw

    reconciliation_id = first.data["reconciliation_id"]
    assert len(await _effect_links(dsn, reconciliation_id)) == 1
    assert await _effect_states(dsn, execution_id) == {"chunk_1": "SUCCEEDED"}
    assert [p["state"] for p in await _proposal_rows(dsn, delivery_id)] == ["approved"]
    audit = await _fetch_all(
        dsn,
        "SELECT action FROM dfc_audit WHERE target_id = %s ORDER BY id",
        (delivery_id,),
    )
    assert sorted(row["action"] for row in audit) == ["复核对账结论", "对账外部交付"], audit


def test_duplicate_submission_is_idempotent(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_idempotent_replay)


# --------------------------------------------------------------------------- #
# 7. 越权 403，且不泄露存在性
# --------------------------------------------------------------------------- #
async def _case_forbidden_without_leak(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # (a) 本空间 active 成员但没有 runtime_monitor 模块 → 403（有权限才有业务可见性）
    weak = await _make_account(
        api, admin, "weak_reviewer", role_key="sinkclose_weak", modules_off=("runtime_monitor",), dsn=dsn
    )
    # (b) 有效用户但不是本空间成员 → 与不存在的执行同形 404
    outsider = await _make_account(
        api, admin, "outsider_reader", role_key="sinkclose_out", member=False
    )

    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_acl", "dlv_acl")

    forbidden = await _propose(api, weak, execution_id, delivery_id, _propose_body())
    assert forbidden.status == 403, forbidden.raw
    assert forbidden.err == "auth.forbidden", forbidden.raw
    # 无权限一律 403（模块门禁或服务层门禁都可能先命中），消息只说权限，不含交付身份
    assert "权限" in forbidden.message, forbidden.message
    assert "dlv_acl" not in forbidden.message, forbidden.message
    assert "delivery_id" not in (forbidden.data or {}), forbidden.raw

    ghost = await _propose(api, outsider, "exe_acl_missing", "dlv_acl_missing", _propose_body())
    invisible = await _propose(api, outsider, execution_id, delivery_id, _propose_body())
    assert invisible.status == 404, invisible.raw
    # 同形响应：状态码与错误码一致，消息只回传调用方自己给的执行 id，
    # 不透露「执行存在但交付不存在」这种差别（否则就是存在性泄露）
    assert invisible.status == ghost.status == 404
    assert invisible.err == ghost.err == "execution.not_found"
    assert execution_id in invisible.message, invisible.message
    assert "exe_acl_missing" in ghost.message, ghost.message
    assert "dlv_acl" not in invisible.message, invisible.message

    # 越权尝试一行都不落库
    assert await _proposal_rows(dsn, delivery_id) == []
    row = await _delivery_row(dsn, execution_id, delivery_id)
    assert row["reconciliation_state"] == "none"
    assert row["state_revision"] == 1
    assert row["sink_state"] == "unknown"

    # 有提案时，无权限成员同样不能复核（403，且提案保持不变）
    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    review_forbidden = await _review(
        api,
        weak,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=proposed.data["state_revision"],
    )
    assert review_forbidden.status == 403, review_forbidden.raw
    assert review_forbidden.err == "auth.forbidden", review_forbidden.raw
    assert [p["state"] for p in await _proposal_rows(dsn, delivery_id)] == ["proposed"]


def test_forbidden_and_no_existence_leak(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_forbidden_without_leak)
