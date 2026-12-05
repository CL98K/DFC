"""§9.12：外部结果交付与 unknown 对账（真实 PG + 真实 HTTP）。

覆盖契约 §8「9.12」5 条路由与 §9.12 逐接口口径：
- 清单/详情：E-R + 空间成员两层授权（不可见一律 404，不泄露存在性），
  locator 里的地址/账号/桶 key/SQL 参数脱敏，详情带受控证明摘要与 revision；
- 预览：GET + `limit` 默认 50 / 上限 200 夹取，只给有界样本或安全计数，
  超期/无预览资格一律 404 `delivery.preview_unavailable`；
- 对账：ER-W + Idempotency-Key，必须非空理由，凭据/自由 SQL/命令字段拒收，
  无 unknown 行 → 409 `delivery.reconciliation_required`，不触发 sink 重放；
  缺省 `action="propose"` 只登记提案（不落结论），批准走第二人 `action="approve"`；
- 补偿：只接受预注册能力 `approved_plan_id` 且必须与双人批准的计划一致，未批准 → 409。

说明：`dfc/web/routes.py` 不在本域写域内，这里在测试内把本域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any

import support
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.store.pg import Database
from dfc.web.handlers.ext import deliveries as delivery_handlers

DOMAIN_ROUTES = list(delivery_handlers.ROUTES)

#: `GET .../deliveries` 每项字段（契约 §9.12）
DELIVERY_ITEM_KEYS = {
    "delivery_id",
    "execution_id",
    "step_id",
    "attempt",
    "epoch",
    "workspace_id",
    "target",
    "external_location",
    "input_rows_confirmed",
    "driver_affected_rows",
    "failed_rows",
    "unknown_rows",
    "preview_rows",
    "preview_kind",
    "sink_state",
    "reconciliation_state",
    "started_at",
    "completed_at",
    "trace_id",
}

#: `GET .../deliveries/{delivery_id}` 额外字段（受控证明摘要 + 安全错误码 + revision）
#: 契约 §9.12 :1783 还要求详情给出 `state_revision` 与对账/批准计划摘要。
DELIVERY_DETAIL_KEYS = DELIVERY_ITEM_KEYS | {
    "proof_summary",
    "error",
    "reconciled_by",
    "reconciled_at",
    "reconciliation_id",
    "compensation",
    "revision",
    "state_revision",
    "proposal_hash",
    "approved_plan_id",
    "reconciliation_summary",
}


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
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
    db = Database(dsn, name="dfc-test-delivery-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-delivery-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _ensure_admin_member(dsn: str) -> None:
    """超管也必须是测试空间的 active 成员（契约 §9.12：对账的提案/复核双方都要求成员身份，含 SUPER）。"""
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
            "flow_a",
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
    dsn: str,
    delivery_id: str,
    execution_id: str,
    *,
    step_id: str = "st_1",
    attempt: int = 1,
    epoch: int = 1,
    sink_state: str = "succeeded",
    reconciliation_state: str = "none",
    unknown_rows: int | None = 0,
    failed_rows: int | None = 0,
    input_rows_confirmed: int | None = 100,
    driver_affected_rows: int | None = 100,
    preview_rows: int | None = None,
    preview_kind: str | None = None,
    completed_at: Any = "now",
    workspace_id: str = "ws_test",
) -> str:
    """种一条交付事实。

    `completed_at="now"` 写入当前时刻（预览资格 300s 内有效）；传 `None` 表示未完成；
    传具体 `datetime` 原样写入（用于构造超期预览）。
    """
    if completed_at == "now":
        completed_at = timeutil.utcnow()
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
            attempt,
            epoch,
            workspace_id,
            Jsonb(target),
            Jsonb(location),
            input_rows_confirmed,
            driver_affected_rows,
            failed_rows,
            unknown_rows,
            preview_rows,
            preview_kind,
            sink_state,
            reconciliation_state,
            timeutil.utcnow() - timedelta(seconds=1),
            completed_at,
            "t" * 32,
        ),
    )
    return delivery_id


async def _add_member(dsn: str, user_id: str, *, workspace_id: str = "ws_test") -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at)"
        " VALUES (%s, %s, 'active', 'admin', now())",
        (workspace_id, user_id),
    )


async def _new_user(api: support.Api, admin: str, account: str, *, role: str = "normal") -> tuple[str, str]:
    """建账号并登录，返回 `(user_id, token)`。"""
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


# --------------------------------------------------------------------------- #
# 1. 清单 + 详情：字段集合、脱敏、证明摘要、404
# --------------------------------------------------------------------------- #
async def _scenario_list_and_detail(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_1", owner="admin")
    await _seed_delivery(dsn, "dlv_1", execution_id, step_id="st_1", sink_state="succeeded")
    await _seed_delivery(
        dsn,
        "dlv_2",
        execution_id,
        step_id="st_2",
        attempt=2,
        epoch=3,
        sink_state="unknown",
        unknown_rows=7,
        failed_rows=0,
    )

    listed = await api.get(f"/executions/{execution_id}/deliveries", token=admin)
    assert listed.status == 200, listed.raw
    assert listed.data["total"] == 2
    assert listed.data["page"] == 1
    items = listed.data["items"]
    assert [item["delivery_id"] for item in items] == ["dlv_1", "dlv_2"]
    assert set(items[0]) == DELIVERY_ITEM_KEYS
    first = items[0]
    # target / external_location 是冻结结构，且 locator 里的地址与口令必须脱敏
    assert set(first["target"]) == {
        "datasource_id",
        "source_class",
        "display_name",
        "table_or_collection",
        "topic",
    }
    assert first["target"]["datasource_id"] == "ds_pg_1"
    location = first["external_location"]
    assert location["kind"] == "table"
    assert "10.0.0.9" not in str(location["target"])
    assert "secret" not in str(location["target"])
    assert location["release_snapshot_id"] == "snap_1"
    assert location["write_hash"] == "b" * 64
    assert items[1]["unknown_rows"] == 7
    assert items[1]["sink_state"] == "unknown"
    assert items[1]["reconciliation_state"] == "none"

    detail = await api.get(f"/executions/{execution_id}/deliveries/dlv_1", token=admin)
    assert detail.status == 200, detail.raw
    assert set(detail.data) == DELIVERY_DETAIL_KEYS
    assert detail.data["revision"] == 1
    assert detail.data["proof_summary"]["write_hash"] == "b" * 64
    assert detail.data["proof_summary"]["object_version"] == "v7"
    assert detail.data["reconciliation_id"] is None

    # 不可见/不存在：404，且不区分「没有这条」与「你看不到这条」
    missing = await api.get(f"/executions/{execution_id}/deliveries/dlv_nope", token=admin)
    assert missing.status == 404 and missing.err == "delivery.not_found"
    bad_exec = await api.get("/executions/exe_nope/deliveries", token=admin)
    assert bad_exec.status == 404 and bad_exec.err == "execution.not_found"

    # 外部 driver 错误文本不返回：只给分类码 + retriable
    await _seed_delivery(
        dsn,
        "dlv_failed",
        execution_id,
        step_id="st_3",
        sink_state="failed",
        failed_rows=3,
    )
    failed = await api.get(f"/executions/{execution_id}/deliveries/dlv_failed", token=admin)
    assert failed.status == 200, failed.raw
    assert failed.data["error"]["code"] == "sink_failed"
    assert failed.data["error"]["retriable"] is True
    assert failed.data["error"]["detail_available"] is False


def test_delivery_list_and_detail(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_and_detail)


# --------------------------------------------------------------------------- #
# 2. 两层授权：空间成员 + 执行归属
# --------------------------------------------------------------------------- #
async def _scenario_visibility(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    bob_id, bob = await _new_user(api, admin, "bob")

    own = await _seed_execution(dsn, "exe_dlv_bob", owner="bob")
    await _seed_delivery(dsn, "dlv_bob", own, step_id="st_1")
    other = await _seed_execution(dsn, "exe_dlv_alice", owner="alice")
    await _seed_delivery(dsn, "dlv_alice", other, step_id="st_1")

    # bob 还不是任何空间成员：即使 flow_owner 是自己，也一律 404
    # （设计同步 A06 / 契约 §9.9.3 :1633：flow_owner 只是历史责任，不是授权，
    # 决定可见性的是执行冻结空间的 active 成员关系。）
    no_space = await api.get(f"/executions/{own}/deliveries", token=bob)
    assert no_space.status == 404 and no_space.err == "execution.not_found"

    await _add_member(dsn, bob_id)

    visible = await api.get(f"/executions/{own}/deliveries", token=bob)
    assert visible.status == 200, visible.raw
    assert [item["delivery_id"] for item in visible.data["items"]] == ["dlv_bob"]

    # 同空间的他人执行：bob 已是该执行冻结空间 ws_test 的 active 成员，
    # 因此可见并读到 alice 发起的执行交付；「别人 owner」不再是拒绝理由，
    # 真正的拒绝理由只有空间不可见（见上方 404）——A06 删除 flow_owner 谓词。
    same_space = await api.get(f"/executions/{other}/deliveries", token=bob)
    assert same_space.status == 200, same_space.raw
    assert [item["delivery_id"] for item in same_space.data["items"]] == ["dlv_alice"]
    same_space_detail = await api.get(f"/executions/{other}/deliveries/dlv_alice", token=bob)
    assert same_space_detail.status == 200, same_space_detail.raw
    assert same_space_detail.data["delivery_id"] == "dlv_alice"

    # 新权限模型（架构 §4 角色表：`auditor` 仅 `audit` 模块，不获得全业务只读）：
    # 交付读口要求 `runtime_monitor` 模块，auditor 因此连读也 403。
    auditor_id, auditor = await _new_user(api, admin, "dora", role="auditor")
    audit_read = await api.get(f"/executions/{other}/deliveries", token=auditor)
    assert audit_read.status == 403 and audit_read.err == "auth.forbidden", audit_read.raw
    # 但 auditor 没有 ER-W（「运行 / 重试 · 补数」只有 super 是 full），写操作 403
    denied = await api.post(
        f"/executions/{other}/deliveries/dlv_alice/reconcile",
        token=auditor,
        body={"expected_state_revision": 1, "decision": "confirmed_applied", "note": "核对"},
        headers={"Idempotency-Key": _key()},
    )
    assert denied.status == 403 and denied.err == "auth.forbidden"


def test_delivery_visibility_and_permissions(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_visibility)


# --------------------------------------------------------------------------- #
# 3. 过滤与分页
# --------------------------------------------------------------------------- #
async def _scenario_filters(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_f", owner="admin")
    await _seed_delivery(dsn, "dlv_a", execution_id, step_id="st_1", sink_state="succeeded")
    await _seed_delivery(dsn, "dlv_b", execution_id, step_id="st_2", sink_state="failed", failed_rows=2)
    await _seed_delivery(
        dsn,
        "dlv_c",
        execution_id,
        step_id="st_2",
        sink_state="unknown",
        unknown_rows=4,
        reconciliation_state="required",
    )

    by_step = await api.get(f"/executions/{execution_id}/deliveries?step=st_2", token=admin)
    assert by_step.status == 200, by_step.raw
    assert [item["delivery_id"] for item in by_step.data["items"]] == ["dlv_b", "dlv_c"]

    # state 同时匹配 sink_state 与 reconciliation_state
    by_sink = await api.get(f"/executions/{execution_id}/deliveries?state=failed", token=admin)
    assert by_sink.status == 200, by_sink.raw
    assert [item["delivery_id"] for item in by_sink.data["items"]] == ["dlv_b"]
    by_recon = await api.get(f"/executions/{execution_id}/deliveries?state=required", token=admin)
    assert by_recon.status == 200, by_recon.raw
    assert [item["delivery_id"] for item in by_recon.data["items"]] == ["dlv_c"]

    page2 = await api.get(f"/executions/{execution_id}/deliveries?page=2&size=2", token=admin)
    assert page2.status == 200, page2.raw
    assert page2.data["page"] == 2 and page2.data["size"] == 2
    assert page2.data["total"] == 3
    assert [item["delivery_id"] for item in page2.data["items"]] == ["dlv_c"]

    empty = await api.get(f"/executions/{execution_id}/deliveries?state=nonexistent", token=admin)
    assert empty.status == 200 and empty.data["total"] == 0


def test_delivery_filters_and_paging(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_filters)


# --------------------------------------------------------------------------- #
# 4. 预览：有界、夹取、只给安全计数
# --------------------------------------------------------------------------- #
async def _scenario_preview(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_p", owner="admin")
    await _seed_delivery(
        dsn,
        "dlv_p",
        execution_id,
        sink_state="succeeded",
        preview_rows=40,
        preview_kind="sample",
    )

    got = await api.get(f"/executions/{execution_id}/deliveries/dlv_p/preview", token=admin)
    assert got.status == 200, got.raw
    assert got.data["delivery_id"] == "dlv_p"
    assert got.data["limit"] == 50  # 默认 50
    assert got.data["preview_kind"] == "sample"
    assert got.data["row_count"] == 0
    assert got.data["rows"] == []
    assert got.data["truncated"] is True  # preview_rows > 0，但平台不存样本
    assert got.data["available"] is False
    assert got.data["safe_counts"]["preview_rows"] == 40
    assert got.data["safe_counts"]["unknown_rows"] == 0

    # limit 上限 200：>200 夹取
    clamped = await api.get(
        f"/executions/{execution_id}/deliveries/dlv_p/preview?limit=9999", token=admin
    )
    assert clamped.status == 200, clamped.raw
    assert clamped.data["limit"] == 200

    small = await api.get(f"/executions/{execution_id}/deliveries/dlv_p/preview?limit=5", token=admin)
    assert small.status == 200 and small.data["limit"] == 5

    bad_limit = await api.get(
        f"/executions/{execution_id}/deliveries/dlv_p/preview?limit=0", token=admin
    )
    assert bad_limit.status == 400 and bad_limit.err == "common.bad_param"
    not_int = await api.get(
        f"/executions/{execution_id}/deliveries/dlv_p/preview?limit=abc", token=admin
    )
    assert not_int.status == 400 and not_int.err == "common.bad_param"


def test_delivery_preview_bounded(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_preview)


# --------------------------------------------------------------------------- #
# 5. 预览：无资格 / 超期 → 404 delivery.preview_unavailable
# --------------------------------------------------------------------------- #
async def _scenario_preview_unavailable(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_pu", owner="admin")
    # 没有 preview_kind / preview_rows：sink 未声明可授权的有界读取
    await _seed_delivery(dsn, "dlv_no_preview", execution_id, step_id="st_1")
    # 有资格但已完成超过 300s
    await _seed_delivery(
        dsn,
        "dlv_expired",
        execution_id,
        step_id="st_2",
        preview_rows=10,
        preview_kind="bounded_prefix",
        completed_at=timeutil.utcnow() - timedelta(seconds=600),
    )

    none = await api.get(f"/executions/{execution_id}/deliveries/dlv_no_preview/preview", token=admin)
    assert none.status == 404 and none.err == "delivery.preview_unavailable"
    expired = await api.get(f"/executions/{execution_id}/deliveries/dlv_expired/preview", token=admin)
    assert expired.status == 404 and expired.err == "delivery.preview_unavailable"
    assert "超期" in expired.message


def test_delivery_preview_unavailable(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_preview_unavailable)


# --------------------------------------------------------------------------- #
# 6. 对账：无 unknown 行 → 409；缺幂等键/非法 decision/禁字段 → 400
# --------------------------------------------------------------------------- #
async def _scenario_reconcile_rejected(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_rj", owner="admin")
    clean = await _seed_delivery(dsn, "dlv_clean", execution_id, step_id="st_1", unknown_rows=0)
    unknown = await _seed_delivery(dsn, "dlv_unknown", execution_id, step_id="st_2", sink_state="unknown", unknown_rows=9)

    no_key = await api.post(
        f"/executions/{execution_id}/deliveries/{unknown}/reconcile",
        token=admin,
        body={"expected_state_revision": 1, "decision": "confirmed_applied", "note": "已人工核对"},
    )
    assert no_key.status == 400 and no_key.err == "common.bad_param"
    assert "Idempotency-Key" not in no_key.message
    assert "请刷新页面后重新提交" in no_key.message

    bad_decision = await api.post(
        f"/executions/{execution_id}/deliveries/{unknown}/reconcile",
        token=admin,
        body={"expected_state_revision": 1, "decision": "assume_ok", "note": "已人工核对"},
        headers={"Idempotency-Key": _key()},
    )
    assert bad_decision.status == 400 and bad_decision.err == "common.bad_param"

    no_note = await api.post(
        f"/executions/{execution_id}/deliveries/{unknown}/reconcile",
        token=admin,
        body={"expected_state_revision": 1, "decision": "confirmed_applied", "note": "  "},
        headers={"Idempotency-Key": _key()},
    )
    assert no_note.status == 400 and no_note.err == "common.bad_param"

    # 凭据/自由 SQL/命令字段一律拒收
    forbidden = await api.post(
        f"/executions/{execution_id}/deliveries/{unknown}/reconcile",
        token=admin,
        body={
            "expected_state_revision": 1,
            "decision": "confirmed_applied",
            "note": "已人工核对",
            "sql": "select count(*) from orders",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert forbidden.status == 400 and forbidden.err == "common.bad_param"

    # 没有 unknown 行：不可对账 → 409
    not_needed = await api.post(
        f"/executions/{execution_id}/deliveries/{clean}/reconcile",
        token=admin,
        body={"expected_state_revision": 1, "decision": "confirmed_applied", "note": "已人工核对"},
        headers={"Idempotency-Key": _key()},
    )
    assert not_needed.status == 409 and not_needed.err == "delivery.reconciliation_required"


def test_delivery_reconcile_rejections(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reconcile_rejected)


# --------------------------------------------------------------------------- #
# 7. 对账：成功 202 + 幂等重放 + revision 冲突 409
# --------------------------------------------------------------------------- #
async def _scenario_reconcile_success(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_dlv_ro", owner="admin")
    delivery_id = await _seed_delivery(
        dsn, "dlv_recon", execution_id, step_id="st_1", sink_state="unknown", unknown_rows=5
    )

    key = _key()
    body = {
        "expected_state_revision": 1,
        "decision": "confirmed_applied",
        "note": "目标端可查询到 5 行，确认已落库",
        "isolation_evidence": {"old_writer": "已停止", "checked_at": "2026-11-30T10:00:00Z"},
        "external_receipt": {"job_id": "ext-1"},
    }
    accepted = await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=admin,
        body=body,
        headers={"Idempotency-Key": key},
    )
    assert accepted.status == 202, accepted.raw
    # 契约 §9.12 :1784：缺省 action=propose，只登记提案（state=checking），
    # 结论要由另一个有效用户 approve 之后才落库。
    assert accepted.data["state"] == "checking"
    assert accepted.data["decision"] == "confirmed_applied"
    assert accepted.data["reconciliation_state"] == "none"
    assert accepted.data["reconciled_by"] is None
    assert accepted.data["reconciled_at"] is None
    assert accepted.data["state_revision"] == 2
    assert accepted.data["revision"] == 2
    proposal_hash = accepted.data["proposal_hash"]
    assert isinstance(proposal_hash, str) and len(proposal_hash) == 64
    reconciliation_id = accepted.data["reconciliation_id"]
    assert reconciliation_id.startswith("rec"), reconciliation_id
    assert reconciliation_id != f"rec-{delivery_id}-2"

    # 同幂等键重放：同结果、不重复推进 revision
    replay = await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=admin,
        body=body,
        headers={"Idempotency-Key": key},
    )
    assert replay.status == 202, replay.raw
    assert replay.data["reconciliation_id"] == reconciliation_id
    assert replay.data["proposal_hash"] == proposal_hash
    rows = await _fetch_all(
        dsn,
        "SELECT reconciliation_state, revision, reconciled_by, state_revision,"
        " current_reconciliation_id, proposal_hash"
        " FROM dfc_sink_delivery WHERE delivery_id = %s",
        (delivery_id,),
    )
    # 提案不落结论：reconciliation_state 仍是 none、reconciled_by 仍为空
    assert rows[0]["reconciliation_state"] == "none"
    assert rows[0]["revision"] == 2
    assert rows[0]["state_revision"] == 2
    assert rows[0]["reconciled_by"] is None
    assert rows[0]["current_reconciliation_id"] == reconciliation_id
    assert rows[0]["proposal_hash"] == proposal_hash
    proposals = await _fetch_all(
        dsn,
        "SELECT state, decision, effect_count, proposed_by_id"
        " FROM dfc_delivery_reconciliation WHERE reconciliation_id = %s",
        (reconciliation_id,),
    )
    assert proposals[0]["state"] == "proposed"
    assert proposals[0]["decision"] == "confirmed_applied"
    assert proposals[0]["effect_count"] == 0
    assert proposals[0]["proposed_by_id"]

    # 详情能看到提案（对账结论尚未批准）
    detail = await api.get(f"/executions/{execution_id}/deliveries/{delivery_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["reconciliation_state"] == "none"
    assert detail.data["reconciliation_id"] == reconciliation_id
    assert detail.data["proposal_hash"] == proposal_hash
    assert detail.data["approved_plan_id"] is None
    assert detail.data["state_revision"] == 2
    assert detail.data["reconciled_at"] is None

    # 用过期的 expected_state_revision 再提案 → 409（契约 §9.12 :1786 的专用码）
    stale = await api.post(
        f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
        token=admin,
        body={
            "expected_state_revision": 1,
            "decision": "confirmed_not_applied",
            "note": "再核一次",
            "isolation_evidence": "旧 writer 已隔离",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert stale.status == 409 and stale.err == "delivery.reconciliation_required"

    # 审计落库
    audited = await _fetch_all(
        dsn,
        "SELECT action, target FROM dfc_audit WHERE action = '对账外部交付' ORDER BY ts DESC",
    )
    assert audited, "对账必须留审计"


def test_delivery_reconcile_success_and_replay(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reconcile_success)


# --------------------------------------------------------------------------- #
# 8. 补偿：未对账 → 409；对账后可发起 202 持久 intent
# --------------------------------------------------------------------------- #
async def _make_recovery_reviewer(api: support.Api, admin: str, account: str, *, role_key: str) -> str:
    """造一个能做双人复核的账号：自定义角色 + 业务模块（含 `runtime_monitor`）。

    新权限模型（§9.9.1）是 16 个模块布尔，复核所需的 `execution.recovery` 由
    `runtime_monitor` 位承载；super/auditor 是单槽位且被锁定
    （`perm.LOCKED_ROLE_KEYS` / `assert_role_editable`），所以第二复核人只能走自定义角色；
    角色创建与授权都要带全局 `permission_revision` 做 CAS，每次成功都会推进版本 ⇒
    第二次写前必须重读。
    """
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
            # 新权限模型（§9.9.1）：`modules` 是 16 个模块的「模块 → 布尔」全量覆盖。
            "modules": {module_id: module_id not in ("identity", "service_log") for module_id in perm.MODULE_IDS},
        },
    )
    assert saved.status == 200, saved.raw
    made = await api.create_user(admin, account, role=role_key, password="Passw0rd#2026")
    assert made.status == 201, made.raw
    return await api.login_token(account, "Passw0rd#2026")


async def _seed_blocked_effect(dsn: str, execution_id: str, step_id: str = "st_1") -> None:
    """种一条 `BLOCKED_UNKNOWN` 的副作用收据（对账提案要冻结它）。"""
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
            "chunk_1",
            "c" * 64,
            f"idem-{execution_id}-{step_id}",
            "BLOCKED_UNKNOWN",
            1,
            1,
            moment,
            moment,
        ),
    )


async def _seed_capability(dsn: str, capability_id: str = "dfc.rowset.delete_by_keys") -> None:
    """补种 0092 的预注册能力。

    `api_db` 每个用例都会 TRUNCATE 全部业务表（只留 `dfc_schema_version`），
    迁移里的种子行因此被清掉，测试必须自己补回去；参数与 0092 保持一致。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_delivery_capability (capability_id, display_name, parameters_json,"
        " max_parameters, enabled, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (capability_id) DO NOTHING",
        (
            capability_id,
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


async def _scenario_compensate(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # 复核人要先存在：非全局身份只能看见 `flow_owner` 是自己账号的执行，
    # 所以执行/交付挂在复核人名下，super（admin）按平台身份仍可全量看见。
    reviewer = await _make_recovery_reviewer(api, admin, "erin", role_key="dlv_reviewer")
    execution_id = await _seed_execution(dsn, "exe_dlv_cp", owner="erin")
    blocked = await _seed_delivery(dsn, "dlv_cp_blocked", execution_id, step_id="st_1", unknown_rows=3)
    await _seed_blocked_effect(dsn, execution_id, "st_1")
    await _seed_capability(dsn)
    reviewer_id = (
        await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", ("erin",))
    )[0]["id"]
    await _add_member(dsn, reviewer_id)

    no_plan = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={"reconciliation_id": "rec-x", "expected_state_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert no_plan.status == 400 and no_plan.err == "common.bad_param"

    not_reconciled = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={
            "reconciliation_id": "rec-x",
            "expected_state_revision": 1,
            "approved_plan_id": "dfc.rowset.delete_by_keys",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert not_reconciled.status == 409
    assert not_reconciled.err == "delivery.reconciliation_required"

    # 未预注册的能力必须被白名单挡住（0092 只种了 `dfc.rowset.delete_by_keys`）
    unknown_capability = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/reconcile",
        token=admin,
        body={
            "expected_state_revision": 1,
            "decision": "manual_compensation",
            "note": "目标端部分写入，需要按计划补偿",
            "isolation_evidence": "旧 writer 已停止并确认不再写",
            "compensation": {"capability_id": "plan_orders_delete", "parameters": {}},
        },
        headers={"Idempotency-Key": _key()},
    )
    assert unknown_capability.status == 400
    assert unknown_capability.err == "common.bad_param"
    assert "不是预注册的补偿能力" in unknown_capability.message

    # 提案：manual_compensation 必须带隔离证据与预注册能力参数
    reconciled = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/reconcile",
        token=admin,
        body={
            "expected_state_revision": 1,
            "decision": "manual_compensation",
            "note": "目标端部分写入，需要按计划补偿",
            "isolation_evidence": {"old_writer": "已停止", "checked_at": "2026-11-30T10:00:00Z"},
            "compensation": {
                "capability_id": "dfc.rowset.delete_by_keys",
                "parameters": {"target": "public.orders", "keys": ["1", "2"]},
            },
        },
        headers={"Idempotency-Key": _key()},
    )
    assert reconciled.status == 202, reconciled.raw
    reconciliation_id = reconciled.data["reconciliation_id"]
    proposal_hash = reconciled.data["proposal_hash"]
    assert reconciled.data["revision"] == 2
    assert reconciled.data["state_revision"] == 2
    # 提案不落结论：仍是 none，等第二人批准
    assert reconciled.data["reconciliation_state"] == "none"
    assert reconciled.data["effect_count"] == 1

    # 自批：申请者本人复核必须 403（super 也不例外）
    self_approve = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/reconcile",
        token=admin,
        body={
            "action": "approve",
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 2,
            "proposal_hash": proposal_hash,
            "note": "自己批准自己",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert self_approve.status == 403 and self_approve.err == "auth.forbidden"

    # 未批准前不能发起补偿（无批准计划）
    before_approve = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 2,
            "approved_plan_id": "dfc.rowset.delete_by_keys",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert before_approve.status == 409
    assert before_approve.err == "delivery.reconciliation_required"

    # 摘要不符必须 409（CAS 保护）
    wrong_hash = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/reconcile",
        token=reviewer,
        body={
            "action": "approve",
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 2,
            "proposal_hash": "0" * 64,
            "note": "拿旧摘要批准",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert wrong_hash.status == 409 and wrong_hash.err == "delivery.reconciliation_required"

    approved = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/reconcile",
        token=reviewer,
        body={
            "action": "approve",
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 2,
            "proposal_hash": proposal_hash,
            "note": "复核通过，按预注册能力补偿",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert approved.status == 202, approved.raw
    assert approved.data["state"] == "approved"
    assert approved.data["reconciliation_state"] == "manual_compensation"
    assert approved.data["approved_plan_id"] == "dfc.rowset.delete_by_keys"
    assert approved.data["reconciled_by"] == "erin"
    assert approved.data["state_revision"] == 3
    assert approved.data["revision"] == 3
    plan_hash = approved.data["plan_hash"]
    assert len(plan_hash) == 64

    # manual_compensation 不改副作用收据状态（要等受控补偿器执行）
    effects = await _fetch_all(
        dsn, "SELECT state FROM dfc_sink_effect WHERE execution_id = %s", (execution_id,)
    )
    assert [row["state"] for row in effects] == ["BLOCKED_UNKNOWN"]
    frozen = await _fetch_all(
        dsn,
        "SELECT step_id, chunk_id, state_before FROM dfc_delivery_reconciliation_effect"
        " WHERE reconciliation_id = %s",
        (reconciliation_id,),
    )
    assert len(frozen) == 1 and frozen[0]["state_before"] == "BLOCKED_UNKNOWN"

    stale_rec = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={
            "reconciliation_id": "rec-stale-1",
            "expected_state_revision": 3,
            "approved_plan_id": "dfc.rowset.delete_by_keys",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert stale_rec.status == 409 and stale_rec.err == "delivery.reconciliation_required"

    # 计划不一致必须 409（不能用别的能力顶替已批准的计划）
    wrong_plan = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 3,
            "approved_plan_id": "plan_orders_delete",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert wrong_plan.status == 409 and wrong_plan.err == "delivery.reconciliation_required"

    created = await api.post(
        f"/executions/{execution_id}/deliveries/{blocked}/compensate",
        token=admin,
        body={
            "reconciliation_id": reconciliation_id,
            "expected_state_revision": 3,
            "approved_plan_id": "dfc.rowset.delete_by_keys",
            "note": "按批准计划删除本批多余写入",
        },
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 202, created.raw
    assert created.data["state"] == "pending"
    assert created.data["approved_plan_id"] == "dfc.rowset.delete_by_keys"
    assert created.data["reconciliation_id"] == reconciliation_id
    assert created.data["plan_hash"] == plan_hash
    assert created.data["capability_id"] == "dfc.rowset.delete_by_keys"
    assert created.data["parameters"] == {"target": "public.orders", "keys": ["1", "2"]}
    assert created.data["revision"] == 4

    stored = await _fetch_all(
        dsn, "SELECT compensation_json FROM dfc_sink_delivery WHERE delivery_id = %s", (blocked,)
    )
    compensation = stored[0]["compensation_json"]
    assert compensation["state"] == "pending"
    assert compensation["approved_plan_id"] == "dfc.rowset.delete_by_keys"
    assert compensation["requested_by"] == "admin"
    assert compensation["plan_hash"] == plan_hash

    # 双人复核与补偿都要留审计
    audited = await _fetch_all(
        dsn,
        "SELECT action, target_id FROM dfc_audit"
        " WHERE action IN ('复核对账结论', '发起交付补偿') ORDER BY ts DESC",
    )
    assert {row["action"] for row in audited} == {"复核对账结论", "发起交付补偿"}, audited
    assert all(row["target_id"] == blocked for row in audited), audited


def test_delivery_compensate(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_compensate)