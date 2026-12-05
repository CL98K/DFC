"""§9.12 对账闭环：提案 / 双人复核 / 批准计划 / 逐条 effect 关联（真实 PG + 真实 HTTP）。

契约 `docs/design/接口契约.md:1778-1790` 要求：

- 详情给出 `state_revision` 与对账/批准计划摘要（`reconciliation_id`/`proposal_hash`
  /`approved_plan_id`）；
- 同一路由三分支：缺省 `action="propose"` 只登记提案（202 `state="checking"`，**不改交付结论**），
  `approve`/`reject` 由第二人复核；
- 申请者与复核者都必须是目标空间的 active 成员且具备 `execution.recovery=full`，
  两者 user_id 必须不同（**SUPER 也不得自批**），auditor 只读；
- 旧 revision / 旧摘要 / 已处理过的提案一律 409 `delivery.reconciliation_required`；
- 驳回只留痕、不解除 unknown，改判必须另提新提案（旧提案置 `superseded`）；
- 手动补偿只能选 `dfc_delivery_capability` 里的预注册能力 + 有界参数；
- 批准必须与逐条 `dfc_sink_effect` 同事务落库，覆盖不全（当前 unknown 集 ≠ 冻结集）→ 409。

本文件只覆盖「闭环语义」，接口字段/脱敏/分页等既有口径在 `test_delivery_api.py`。
"""

from __future__ import annotations

import json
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
    db = Database(dsn, name="dfc-test-recon-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-recon-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _ensure_admin_member(dsn: str) -> None:
    """超管也必须是测试空间的 active 成员（契约 §9.12：提案/复核双方都要成员身份，含 SUPER）。"""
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
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, created_by, flow_owner, workspace_id, recovery_state)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_recon",
            "r1",
            f"run_{execution_id}",
            "succeeded",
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
    dsn: str, delivery_id: str, execution_id: str, *, unknown_rows: int = 3, step_id: str = "st_1"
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
    """种一条 `BLOCKED_UNKNOWN` 收据；`chunk_id` 区分多条。"""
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
    """补种预注册能力（`api_db` 会 TRUNCATE 迁移里的种子行）。"""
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


async def _set_member_status(dsn: str, user_id: str, status: str) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_workspace_member SET status = %s WHERE workspace_id = 'ws_test' AND user_id = %s",
        (status, user_id),
    )


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, account
    return rows[0]["id"]


async def _make_reviewer(api: support.Api, admin: str, account: str, *, role_key: str) -> str:
    """自定义角色 + 业务模块（含 `runtime_monitor`）的复核账号（super/auditor 单槽位且锁定）。"""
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
            # 新权限模型（§9.9.1）：`modules` 是 16 个模块的「模块 → 布尔」全量覆盖，
            # 不再有 group/action/level 三态格子；复核人沿用 normal 的业务模块集合。
            "modules": {module_id: module_id not in ("identity", "service_log") for module_id in perm.MODULE_IDS},
        },
    )
    assert saved.status == 200, saved.raw
    made = await api.create_user(admin, account, role=role_key, password=PASSWORD)
    assert made.status == 201, made.raw
    return await api.login_token(account, PASSWORD)


def _propose_body(*, revision: int = 1, decision: str = "confirmed_applied", **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "expected_state_revision": revision,
        "decision": decision,
        "note": "已确认目标端状态",
        "isolation_evidence": {"old_writer": "已停止", "checked_at": "2026-11-30T10:00:00Z"},
    }
    body.update(extra)
    return body


async def _propose(api: support.Api, token: str, execution_id: str, delivery_id: str, body: dict[str, Any]):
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
    note: str = "复核通过",
):
    return await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=token,
        body={
            "action": action,
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": revision,
            "proposal_hash": proposal_hash,
            "note": note,
        },
        headers={"Idempotency-Key": _key()},
    )


async def _detail(api: support.Api, token: str, execution_id: str, delivery_id: str):
    return await api.get(f"/executions/{execution_id}/deliveries/{delivery_id}", token=token)


async def _seed_unknown_case(
    dsn: str,
    execution_id: str = "exe_recon",
    delivery_id: str = "dlv_recon",
    *,
    owner: str = "admin",
):
    """种一条"结果不明"的交付。

    `owner` 必须是执行者账号：非全局身份（自定义角色）只能看见 `flow_owner` 是自己的执行，
    而复核人恰恰是非全局身份，所以凡是复核人也参与的场景，执行都挂在复核人名下。
    """
    await _seed_execution(dsn, execution_id, owner=owner)
    await _seed_delivery(dsn, delivery_id, execution_id)
    await _seed_effect(dsn, execution_id, "chunk_1")
    await _seed_capability(dsn)
    return execution_id, delivery_id


# --------------------------------------------------------------------------- #
# 1. 提案不落结论
# --------------------------------------------------------------------------- #
async def _case_propose_keeps_blocked(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn)

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["state"] == "checking"
    assert proposed.data["state_revision"] == 2
    assert len(proposed.data["proposal_hash"]) == 64
    # 结论仍未知：unknown 没有被"提案"顺手改掉
    assert proposed.data["reconciliation_state"] == "none"

    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state, reconciled_by, state_revision, current_reconciliation_id,"
            " proposal_hash FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "none"
    assert delivery["reconciled_by"] is None
    assert delivery["state_revision"] == 2
    assert delivery["current_reconciliation_id"] == proposed.data["reconciliation_id"]
    assert delivery["proposal_hash"] == proposed.data["proposal_hash"]

    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["BLOCKED_UNKNOWN"]

    frozen = await _fetch_all(
        dsn,
        "SELECT execution_id, step_id, partition_id, chunk_id, state_before, state_after"
        " FROM dfc_delivery_reconciliation_effect WHERE reconciliation_id = %s",
        (proposed.data["reconciliation_id"],),
    )
    assert len(frozen) == 1
    assert frozen[0]["step_id"] == "st_1"
    assert frozen[0]["chunk_id"] == "chunk_1"
    assert frozen[0]["state_before"] == "BLOCKED_UNKNOWN"
    assert frozen[0]["state_after"] is None

    # 详情必须回出提案摘要，且闭环态仍是 checking（契约 §9.12 :1780）
    detail = await _detail(api, admin, execution_id, delivery_id)
    assert detail.status == 200, detail.raw
    assert detail.data["reconciliation_id"] == proposed.data["reconciliation_id"]
    assert detail.data["proposal_hash"] == proposed.data["proposal_hash"]
    assert detail.data["approved_plan_id"] is None
    assert detail.data["state_revision"] == 2
    summary = detail.data["reconciliation_summary"]
    assert summary["state"] == "checking"
    assert summary["decision"] == "confirmed_applied"
    assert summary["proposed_by"] == "admin"
    assert summary["reviewed_by"] is None
    assert summary["effect_count"] == 1
    # 摘要只带脱敏后的证据摘要，不回目标地址与账号原文
    assert "10.0.0.9" not in json.dumps(summary, ensure_ascii=False)


def test_reconciliation_propose_keeps_delivery_blocked(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_propose_keeps_blocked)


# --------------------------------------------------------------------------- #
# 2. 自批必须 403（SUPER 也不例外）
# --------------------------------------------------------------------------- #
async def _case_self_approval_forbidden(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn)
    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw

    denied = await _review(
        api,
        admin,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert denied.status == 403, denied.raw
    assert denied.err == "auth.forbidden"
    assert "不能复核自己提出的对账提案" in denied.message

    # 自批被拒后提案仍未被处理，交付仍未知
    proposal = (
        await _fetch_all(
            dsn,
            "SELECT state, reviewed_by FROM dfc_delivery_reconciliation WHERE reconciliation_id = %s",
            (proposed.data["reconciliation_id"],),
        )
    )[0]
    assert proposal["state"] == "proposed"
    assert proposal["reviewed_by"] is None
    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "none"


def test_reconciliation_self_approval_forbidden_for_super(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_self_approval_forbidden)


# --------------------------------------------------------------------------- #
# 3. 旧摘要 / 旧 revision / 已处理过的提案一律 409
# --------------------------------------------------------------------------- #
async def _case_review_cas_conflicts(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "erin", role_key="recon_reviewer")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_cas", "dlv_cas", owner="erin")
    await _add_member(dsn, await _user_id(dsn, "erin"))

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    reconciliation_id = proposed.data["reconciliation_id"]

    bad_hash = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash="0" * 64,
        revision=2,
    )
    assert bad_hash.status == 409 and bad_hash.err == UNKNOWN
    assert "提案摘要已变化" in bad_hash.message

    bad_revision = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash=proposed.data["proposal_hash"],
        revision=1,
    )
    assert bad_revision.status == 409 and bad_revision.err == UNKNOWN

    missing = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id="rec_missing",
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert missing.status == 409 and missing.err == UNKNOWN
    assert "不存在或不属于该交付" in missing.message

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
    assert approved.data["state"] == "approved"

    # 已处理过的提案不能再批一次
    again = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=reconciliation_id,
        proposal_hash=proposed.data["proposal_hash"],
        revision=3,
    )
    assert again.status == 409 and again.err == UNKNOWN
    assert "已处理过" in again.message


def test_reconciliation_review_rejects_stale_hash_revision_and_closed_proposal(
    api_db, monkeypatch
) -> None:
    _run(api_db, monkeypatch, _case_review_cas_conflicts)


# --------------------------------------------------------------------------- #
# 4. 驳回只留痕、不解除 unknown；改判要另提新提案（旧的置 superseded）
# --------------------------------------------------------------------------- #
async def _case_reject_then_repropose(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "frank", role_key="recon_reviewer2")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_rej", "dlv_rej", owner="frank")
    await _add_member(dsn, await _user_id(dsn, "frank"))

    first = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert first.status == 202, first.raw
    first_id = first.data["reconciliation_id"]

    rejected = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="reject",
        reconciliation_id=first_id,
        proposal_hash=first.data["proposal_hash"],
        revision=2,
        note="证据不足，先别解除阻塞",
    )
    assert rejected.status == 202, rejected.raw
    assert rejected.data["state"] == "rejected"
    # 驳回不解除 unknown
    assert rejected.data["reconciliation_state"] == "none"

    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["BLOCKED_UNKNOWN"]
    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state, reconciled_by, approved_plan_id"
            " FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "none"
    assert delivery["reconciled_by"] is None
    assert delivery["approved_plan_id"] is None

    # 改判：必须另提新提案，旧提案保持 rejected 而不是被改写
    second = await _propose(
        api, admin, execution_id, delivery_id, _propose_body(revision=3, note="补齐证据后重新提交")
    )
    assert second.status == 202, second.raw
    assert second.data["reconciliation_id"] != first_id
    states = {
        row["reconciliation_id"]: row["state"]
        for row in await _fetch_all(
            dsn,
            "SELECT reconciliation_id, state FROM dfc_delivery_reconciliation WHERE delivery_id = %s",
            (delivery_id,),
        )
    }
    assert states == {first_id: "rejected", second.data["reconciliation_id"]: "proposed"}


def test_reconciliation_reject_keeps_blocked_and_requires_new_proposal(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_reject_then_repropose)


# --------------------------------------------------------------------------- #
# 5. 新提案把未审的旧提案置 superseded（部分唯一索引不冲突）
# --------------------------------------------------------------------------- #
async def _case_supersede_open_proposal(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_sup", "dlv_sup")

    first = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert first.status == 202, first.raw
    second = await _propose(
        api, admin, execution_id, delivery_id, _propose_body(revision=2, note="换了隔离证据再提一次")
    )
    assert second.status == 202, second.raw

    rows = await _fetch_all(
        dsn,
        "SELECT reconciliation_id, state FROM dfc_delivery_reconciliation WHERE delivery_id = %s"
        " ORDER BY created_at",
        (delivery_id,),
    )
    states = {row["reconciliation_id"]: row["state"] for row in rows}
    assert states[first.data["reconciliation_id"]] == "superseded"
    assert states[second.data["reconciliation_id"]] == "proposed"
    # 只有一条开放提案
    assert list(states.values()).count("proposed") == 1

    delivery = (
        await _fetch_all(
            dsn,
            "SELECT state_revision, current_reconciliation_id FROM dfc_sink_delivery"
            " WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["state_revision"] == 3
    assert delivery["current_reconciliation_id"] == second.data["reconciliation_id"]


def test_reconciliation_new_proposal_supersedes_open_one(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_supersede_open_proposal)


# --------------------------------------------------------------------------- #
# 6. 批准 confirmed_applied → 收据 SUCCEEDED；confirmed_not_applied → KNOWN_FAILED
# --------------------------------------------------------------------------- #
async def _case_approve_applied(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "gina", role_key="recon_reviewer3")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_ok", "dlv_ok", owner="gina")
    await _seed_effect(dsn, execution_id, "chunk_2")
    await _add_member(dsn, await _user_id(dsn, "gina"))

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["effect_count"] == 2

    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert approved.status == 202, approved.raw
    assert approved.data["state"] == "approved"
    assert approved.data["reconciliation_state"] == "confirmed_applied"
    assert approved.data["reconciled_by"] == "gina"
    assert approved.data["state_revision"] == 3
    # confirmed_applied 不需要补偿计划
    assert approved.data["approved_plan_id"] is None

    effects = await _fetch_all(
        dsn,
        "SELECT chunk_id, state FROM dfc_sink_effect WHERE execution_id = %s ORDER BY chunk_id",
        (execution_id,),
    )
    assert [(row["chunk_id"], row["state"]) for row in effects] == [
        ("chunk_1", "SUCCEEDED"),
        ("chunk_2", "SUCCEEDED"),
    ]
    frozen = await _fetch_all(
        dsn,
        "SELECT chunk_id, state_after, applied_at FROM dfc_delivery_reconciliation_effect"
        " WHERE reconciliation_id = %s ORDER BY chunk_id",
        (proposed.data["reconciliation_id"],),
    )
    assert [row["chunk_id"] for row in frozen] == ["chunk_1", "chunk_2"]
    assert all(row["state_after"] == "SUCCEEDED" and row["applied_at"] for row in frozen)

    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state, reconciled_by, reconciled_at FROM dfc_sink_delivery"
            " WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "confirmed_applied"
    assert delivery["reconciled_by"] == "gina"
    assert delivery["reconciled_at"] is not None

    # 闭环后详情必须显示 resolved_applied（契约 §9.12 :1780）
    detail = await _detail(api, admin, execution_id, delivery_id)
    assert detail.status == 200, detail.raw
    summary = detail.data["reconciliation_summary"]
    assert summary["state"] == "resolved_applied"
    assert summary["reconciliation_id"] == proposed.data["reconciliation_id"]
    assert summary["proposal_hash"] == proposed.data["proposal_hash"]
    assert summary["reviewed_by"] == "gina"
    assert summary["reviewed_at"] is not None
    assert summary["effect_count"] == 2


def test_reconciliation_approve_confirmed_applied_marks_effects_succeeded(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_approve_applied)


async def _case_approve_not_applied(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "hank", role_key="recon_reviewer4")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_na", "dlv_na", owner="hank")
    await _add_member(dsn, await _user_id(dsn, "hank"))

    proposed = await _propose(
        api, admin, execution_id, delivery_id, _propose_body(decision="confirmed_not_applied")
    )
    assert proposed.status == 202, proposed.raw
    approved = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert approved.status == 202, approved.raw
    assert approved.data["reconciliation_state"] == "confirmed_not_applied"

    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["KNOWN_FAILED"]

    # 闭环后详情必须显示 resolved_not_applied（契约 §9.12 :1780）
    detail = await _detail(api, admin, execution_id, delivery_id)
    assert detail.status == 200, detail.raw
    summary = detail.data["reconciliation_summary"]
    assert summary["state"] == "resolved_not_applied"
    assert summary["decision"] == "confirmed_not_applied"
    assert summary["reviewed_by"] == "hank"


def test_reconciliation_approve_confirmed_not_applied_marks_effects_known_failed(
    api_db, monkeypatch
) -> None:
    _run(api_db, monkeypatch, _case_approve_not_applied)


# --------------------------------------------------------------------------- #
# 7. 覆盖不全 → 批准时必须 409 并保持阻塞
# --------------------------------------------------------------------------- #
async def _case_incomplete_coverage(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "iris", role_key="recon_reviewer5")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_cov", "dlv_cov", owner="iris")
    await _add_member(dsn, await _user_id(dsn, "iris"))

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    assert proposed.data["effect_count"] == 1

    # 提案冻结后新冒出一条 unknown 收据：冻结集 ≠ 当前集
    await _seed_effect(dsn, execution_id, "chunk_late")

    blocked = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == UNKNOWN
    assert "覆盖不全" in blocked.message

    # 保持阻塞：交付仍未知、两条收据都没被改
    delivery = (
        await _fetch_all(
            dsn,
            "SELECT reconciliation_state, reconciled_by FROM dfc_sink_delivery WHERE delivery_id = %s",
            (delivery_id,),
        )
    )[0]
    assert delivery["reconciliation_state"] == "none"
    assert delivery["reconciled_by"] is None
    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["BLOCKED_UNKNOWN", "BLOCKED_UNKNOWN"]
    proposal = (
        await _fetch_all(
            dsn,
            "SELECT state, reviewed_by FROM dfc_delivery_reconciliation WHERE reconciliation_id = %s",
            (proposed.data["reconciliation_id"],),
        )
    )[0]
    assert proposal["state"] == "proposed" and proposal["reviewed_by"] is None


def test_reconciliation_approve_rejects_incomplete_coverage(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_incomplete_coverage)


# --------------------------------------------------------------------------- #
# 8. 复核者与提案人都必须是目标空间 active 成员（含 SUPER）
# --------------------------------------------------------------------------- #
async def _case_membership_required(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    reviewer = await _make_reviewer(api, admin, "jane", role_key="recon_reviewer6")
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_mem", "dlv_mem", owner="jane")
    reviewer_id = await _user_id(dsn, "jane")
    await _add_member(dsn, reviewer_id)

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw

    # 复核者被移出成员：非全局身份连「这条交付存在」都不该知道。
    # `_load_execution_for_deliveries`（dfc/services/delivery/delivery.py:320-326）先按
    # `scope.member_workspace_ids` 收敛成 404，避免用 403 泄露交付属于哪个空间；
    # 成员判定（`_require_active_member`）对非全局身份因此不可达，只是纵深防御。
    # 注意：dfc_workspace_member.status 的 CHECK 只允许 active / removed
    await _set_member_status(dsn, reviewer_id, "removed")
    denied = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert denied.status == 404, denied.raw
    assert denied.err == "execution.not_found"
    await _set_member_status(dsn, reviewer_id, "active")

    # 提案人失去成员资格后，也不能被批准（含 SUPER 的提案人）
    await _set_member_status(dsn, await _user_id(dsn, "admin"), "removed")
    proposer_gone = await _review(
        api,
        reviewer,
        execution_id,
        delivery_id,
        action="approve",
        reconciliation_id=proposed.data["reconciliation_id"],
        proposal_hash=proposed.data["proposal_hash"],
        revision=2,
    )
    assert proposer_gone.status == 403, proposer_gone.raw
    assert proposer_gone.err == "auth.forbidden"
    assert "提案人已不是该业务空间的 active 成员" in proposer_gone.message


def test_reconciliation_review_requires_active_membership(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_membership_required)


# --------------------------------------------------------------------------- #
# 9. 补偿能力白名单与参数上限（提案侧拒绝）
# --------------------------------------------------------------------------- #
async def _case_capability_bounds(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_cap", "dlv_cap")

    unregistered = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="manual_compensation",
            compensation={"capability_id": "plan_orders_delete", "parameters": {}},
        ),
    )
    assert unregistered.status == 400, unregistered.raw
    assert unregistered.err == "common.bad_param"
    assert "不是预注册的补偿能力" in unregistered.message

    extra_key = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="manual_compensation",
            compensation={
                "capability_id": CAPABILITY,
                # 两个参数不超 max_parameters=2，但 `bucket` 未在能力 schema 里声明
                "parameters": {"target": "public.orders", "bucket": "x"},
            },
        ),
    )
    assert extra_key.status == 400, extra_key.raw
    assert "不接受参数「bucket」" in extra_key.message

    missing_required = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="manual_compensation",
            compensation={"capability_id": CAPABILITY, "parameters": {"target": "public.orders"}},
        ),
    )
    assert missing_required.status == 400, missing_required.raw
    assert "缺少必填参数「keys」" in missing_required.message

    wrong_type = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="manual_compensation",
            compensation={
                "capability_id": CAPABILITY,
                "parameters": {"target": "public.orders", "keys": "1,2"},
            },
        ),
    )
    assert wrong_type.status == 400, wrong_type.raw
    assert "参数「keys」必须是字符串数组" in wrong_type.message

    # 非 manual_compensation 不许夹带补偿计划
    smuggled = await _propose(
        api,
        admin,
        execution_id,
        delivery_id,
        _propose_body(
            decision="confirmed_applied",
            compensation={"capability_id": CAPABILITY, "parameters": {}},
        ),
    )
    assert smuggled.status == 400, smuggled.raw
    assert "只有 manual_compensation 可以指定补偿计划" in smuggled.message


def test_reconciliation_compensation_capability_and_parameter_bounds(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_capability_bounds)


# --------------------------------------------------------------------------- #
# 10. 审计只留一条（服务层同事务写，handler 不再重复）
# --------------------------------------------------------------------------- #
async def _case_single_audit(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id, delivery_id = await _seed_unknown_case(dsn, "exe_aud", "dlv_aud")

    proposed = await _propose(api, admin, execution_id, delivery_id, _propose_body())
    assert proposed.status == 202, proposed.raw
    rows = await _fetch_all(
        dsn,
        "SELECT action, target_kind, target_id FROM dfc_audit WHERE target_id = %s",
        (delivery_id,),
    )
    assert rows == [{"action": "对账外部交付", "target_kind": "delivery", "target_id": delivery_id}], rows


def test_reconciliation_writes_exactly_one_audit_row(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _case_single_audit)