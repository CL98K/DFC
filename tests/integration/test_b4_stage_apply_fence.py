"""R17 回归：派工一拍的「决议 CAS」与「多节点授租」必须真的把门守住。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R17）指出
`dfc/runtime/worker/reservation.py` 三处：

1. `:901-909` `record_decision` 的返回值被存进 `ctx["stored"]` 后**再没人看**，
   CAS 失败（另一拍已经写了新修订）也照样往下 `reserve_stage` + `lease_pending_steps`；
2. `:934-970` 逐节点提交：先给 n1 授租并领走 step，再给 n2 授租；
3. `:971-975` 失败路径只 `release_stage` 撤预留，**不回撤已经写进 `dfc_exec_step`
   的租约指针**——step 留在 `leased`，白等 120 秒租约到期被判 `lost`。

两个用例都打真实 PostgreSQL，只把「另一个写者」和「第二个节点的授租失败」注入进来。
"""

from __future__ import annotations

from datetime import datetime
import json
import uuid
import zlib

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.runtime.worker import dispatch, reservation
import functools
from rt_ports import PORTS

_dispatch_stage_steps = functools.partial(reservation.dispatch_stage_steps, ports=PORTS)
from dfc.store.pg import Database

_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


def _now() -> datetime:
    from dfc.common import timeutil

    return timeutil.utcnow()


def _ip(seed: str) -> str:
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _node(db: Database, node_id: str, *, quota: int = 8) -> str:
    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', %s, 0, 1, now(), %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点-{node_id}", _ip(node_id), quota, Jsonb(_POLICY)),
    )
    return node_id


async def _flow(db: Database, flow_id: str, release: str = "v1") -> None:
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at,"
        " workspace_id, category_id) VALUES (%s, %s, 'published', %s, 'admin', %s, %s,"
        " 'ws_test', 'cat_test') ON CONFLICT (id) DO NOTHING",
        (flow_id, f"流程-{flow_id}", release, _now(), _now()),
    )


def _chain_snapshot(step_ids: list[str]) -> dict[str, object]:
    return {
        "version": 1,
        "nodes": [{"step_id": step_id, "name": step_id} for step_id in step_ids],
        "edges": [
            {"from": left, "to": right, "role": "stream"} for left, right in zip(step_ids, step_ids[1:])
        ],
    }


async def _release(db: Database, flow_id: str, snapshot: dict[str, object]) -> None:
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
        " created_at, workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s, %s, %s)",
        (flow_id, json.dumps(snapshot), _now(), support.TEST_WORKSPACE_ID),
    )


async def _execution(db: Database, execution_id: str, *, flow_id: str) -> str:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, flow_owner, workspace_id, bus_placement_revision)"
        " VALUES (%s, %s, 'v1', %s, 'running', 'manual', %s, %s, 'admin', %s, 1)",
        (
            execution_id,
            flow_id,
            f"run-{execution_id}",
            uuid.uuid4().hex,
            _now(),
            support.TEST_WORKSPACE_ID,
        ),
    )
    return execution_id


async def _steps(db: Database, execution_id: str, step_ids: list[str]) -> None:
    await db.executemany(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status) VALUES (%s, %s, %s, 'pending')",
        [(execution_id, step_id, step_id) for step_id in step_ids],
    )


async def _step_rows(db: Database, execution_id: str) -> dict[str, dict[str, object]]:
    rows = await db.fetch_all(
        "SELECT step_id, status, owner_instance_id, lease_expire FROM dfc_exec_step"
        " WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    return {str(row["step_id"]): dict(row) for row in rows}


async def _active_reservations(db: Database) -> list[dict[str, object]]:
    return await db.fetch_all(
        "SELECT id, node_id, slots, state FROM dfc_stage_node_reservation"
        " WHERE state = 'active' ORDER BY id"
    )


def _scenario(body) -> object:
    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-b4-stage-fence", min_size=1, max_size=6)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


def test_lost_decision_cas_must_not_lease_anything(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """CAS 失败意味着「另一拍已经写了新决议」：这一拍不许再授租。"""

    async def body(db: Database):
        await _node(db, "b4-cas-n1", quota=8)
        await _flow(db, "flow-b4-cas")
        await _release(db, "flow-b4-cas", _chain_snapshot(["a", "b"]))
        await _execution(db, "exec-b4-cas", flow_id="flow-b4-cas")
        await _steps(db, "exec-b4-cas", ["a", "b"])

        real = reservation.stage_admission.record_decision
        calls: list[str] = []

        async def losing(db_, **kwargs):  # noqa: ANN001, ANN202 - 模拟并发写者抢先
            calls.append(str(kwargs.get("stage_id")))
            if kwargs.get("expected_revision") is not None:
                return {}
            return await real(db_, **kwargs)

        monkeypatch.setattr(reservation.stage_admission, "record_decision", losing)

        layout = await _dispatch_stage_steps(db, limit=5)
        rows = await _step_rows(db, "exec-b4-cas")
        reservations = await _active_reservations(db)
        return calls, layout, rows, reservations

    calls, layout, rows, reservations = _scenario(body)

    assert calls, "根本没走决议 CAS 路径（用例没打中目标）"
    assert reservations == [], "决议 CAS 失败仍然授了租：并发写者会被这一拍覆盖"
    assert all(row["status"] == "pending" for row in rows.values()), "决议 CAS 失败仍然领走了 step"
    assert all(row["owner_instance_id"] is None for row in rows.values())
    assert layout is None or not layout.get("pointers")


def test_failed_node_must_roll_back_pointers_of_earlier_nodes(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """第二个节点授租失败时，第一个节点已经领走的 step 必须退回 pending。"""

    async def body(db: Database):
        # quota=1 的两个节点：两个 step 只能一节点一个，逼出逐节点提交
        await _node(db, "b4-rb-n1", quota=1)
        await _node(db, "b4-rb-n2", quota=1)
        await _flow(db, "flow-b4-rb")
        await _release(db, "flow-b4-rb", _chain_snapshot(["a", "b"]))
        await _execution(db, "exec-b4-rb", flow_id="flow-b4-rb")
        await _steps(db, "exec-b4-rb", ["a", "b"])

        real_lease = dispatch.lease_pending_steps
        seen: list[str] = []

        async def flaky(db_, **kwargs):  # noqa: ANN001, ANN202 - 第二个节点领不到
            node = str(kwargs.get("node_id"))
            seen.append(node)
            if len(seen) > 1:
                return []
            return await real_lease(db_, **kwargs)

        monkeypatch.setattr(dispatch, "lease_pending_steps", flaky)

        layout = await _dispatch_stage_steps(db, limit=5)
        rows = await _step_rows(db, "exec-b4-rb")
        reservations = await _active_reservations(db)
        return seen, layout, rows, reservations

    seen, layout, rows, reservations = _scenario(body)

    assert len(seen) > 1, f"没有出现第二个节点的授租失败（只试过 {seen}）"
    assert reservations == [], "失败路径没把预留撤干净"
    assert all(row["status"] == "pending" for row in rows.values()), (
        "第一个节点领走的 step 没退回 pending：它会白等租约到期被判 lost"
    )
    assert all(row["owner_instance_id"] is None for row in rows.values())
    assert layout is None or not layout.get("pointers")
