"""阶段级配额预留账集成测试（设计 §7.4「配额借出与归还」，架构审计 P0-1）。

全部打真实 PostgreSQL（`tests/conftest.py::api_db` 每测试 TRUNCATE 全部业务表）。
覆盖八条：

1. 阶段槽位 = 阶段驻留步数（单机 A→B→C 占 3 槽），配额不足时**整笔拒绝**且不留 active 行；
2. 预留后 `available = quota - active_reserved_slots`；
3. 同一 `(execution, stage, node, placement_revision, generation)` 重复授租幂等，槽位不翻倍；
4. `lease_pending_steps(reservation_id=...)` 写引用但**不再扣槽位**；
5. 阶段全终态才释放且只释放一次；旧 generation 不能释放新预留；
6. `pending` / `quota_revision=0` 的节点被拒绝授租；
7. `reconcile_reservations` 把脏 `running` 恢复成活跃 step 数，并补释放残留 active 预留；
8. 并发授租：quota=1 的同一节点上两笔 1 槽预留，只能成功一笔。

注意：`dfc_node.running` 是「正在跑的 step 数」这个展示值（契约 :1161），不是预留槽位；
预留槽位另有独立口径（`node_service._ACTIVE_SLOTS_SQL`），二者分开断言。
"""

from __future__ import annotations

from rt_ports import PORTS

from datetime import datetime

import asyncio
import json
import uuid
import zlib

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.runtime.worker import dispatch, reservation
from dfc.services.node import node as node_service
from dfc.services.release import release as release_service
from dfc.store.pg import Database

#: 节点在线周期快照（架构 `:3696` 六键闭合结构；60 s × 缺 3 次 = 180 s）。
#: 授租要求节点已有快照（「无快照不能授租」），故夹具默认写上。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

# ----------------------------------------------------------------------
# 夹具辅助：真实行（dfc_node / dfc_flow / dfc_flow_release / dfc_execution / dfc_exec_step）
# ----------------------------------------------------------------------
def _now() -> datetime:
    """`dfc_flow_release.created_at` / `dfc_execution.started_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时，不能写 +08 墙钟串。"""
    from dfc.common import timeutil

    return timeutil.utcnow()


def _ip(seed: str) -> str:
    """稳定的测试 IP：**不能用内置 hash()**（进程级随机盐会让 uq_node_ip 撞车）。"""
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _node(
    db: Database,
    node_id: str,
    *,
    status: str = "online",
    quota: int = 8,
    quota_revision: int = 1,
    heartbeat_policy: dict[str, int] | None = _POLICY,
) -> str:
    """登记节点；`heartbeat_policy` 默认写设计默认快照（60 s × 缺 3 次 = 180 s）。

    授租要求节点已有在线周期快照（架构 `:3696`「无快照不能授租」），传 `None`
    可以造这个故障态。
    """
    await db.execute(
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_policy, install_dir, os_username_cipher,"
        " os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, 0, %s, now(), %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点-{node_id}",
            _ip(node_id),
            status,
            quota,
            quota_revision,
            Jsonb(heartbeat_policy) if heartbeat_policy is not None else None,
        ),
    )
    return node_id


async def _flow(db: Database, flow_id: str, release: str = "v1") -> None:
    """确保 dfc_flow 行存在（`dfc_flow_release.flow_id` 外键要求）。"""
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'published', %s, 'admin', %s, %s, 'ws_test', 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (flow_id, f"流程-{flow_id}", release, _now(), _now()),
    )


def _chain_snapshot(step_ids: list[str]) -> dict[str, object]:
    """一条 A→B→C 的 stream 链：单个阶段，槽位 = len(step_ids)。"""
    return {
        "version": 1,
        "nodes": [{"step_id": step_id, "name": step_id} for step_id in step_ids],
        "edges": [
            {"from": left, "to": right, "role": release_service.ROLE_STREAM}
            for left, right in zip(step_ids, step_ids[1:])
        ],
    }


async def _release(db: Database, flow_id: str, release: str, snapshot: dict[str, object]) -> None:
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, created_at,"
        " workspace_id)"
        " VALUES (%s, %s, 'running', 'admin', %s, %s, %s)",
        (flow_id, release, json.dumps(snapshot), _now(), support.TEST_WORKSPACE_ID),
    )


async def _execution(
    db: Database,
    execution_id: str,
    *,
    flow_id: str,
    release: str,
    placement_revision: int = 1,
) -> str:
    await db.execute(
        "INSERT INTO dfc_execution"
        " (id, flow_id, release, run_id, status, trigger_kind, trace_id, started_at, flow_owner,"
        "  workspace_id, bus_placement_revision)"
        " VALUES (%s, %s, %s, %s, 'running', 'manual', %s, %s, 'admin', %s, %s)",
        (
            execution_id,
            flow_id,
            release,
            f"run-{execution_id}",
            uuid.uuid4().hex,
            _now(),
            support.TEST_WORKSPACE_ID,
            placement_revision,
        ),
    )
    return execution_id


async def _steps(db: Database, execution_id: str, step_ids: list[str], *, status: str = "pending") -> None:
    await db.executemany(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status) VALUES (%s, %s, %s, %s)",
        [(execution_id, step_id, step_id, status) for step_id in step_ids],
    )


async def _active_slots(db: Database, node_id: str) -> int:
    """未释放预留槽位（复用节点服务的既有读法，不另写口径）。"""
    return (await node_service._active_slots_by_node(db, node_id)).get(node_id, 0)


async def _active_rows(db: Database) -> list[dict[str, object]]:
    return await db.fetch_all(
        "SELECT id, execution_id, stage_id, node_id, generation, slots, state"
        " FROM dfc_stage_node_reservation WHERE state = 'active' ORDER BY id"
    )


def _scenario(body) -> object:
    """在 SelectorEventLoop 上跑一个真实 PG 场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-reservation-test", min_size=1, max_size=6)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


# ----------------------------------------------------------------------
# 1. 阶段槽位 = 驻留步数；不足配额整笔拒绝
# ----------------------------------------------------------------------
def test_stage_slots_count_resident_steps(api_db: str) -> None:
    async def body(db: Database):
        snapshot = _chain_snapshot(["a", "b", "c"])
        stages = reservation.stage_slots(snapshot, ports=PORTS)
        assert stages == {"stage-1": ["a", "b", "c"]}, "A→B→C 是一个阶段，按驻留步数排拓扑序"
        assert reservation.stage_index(snapshot, ports=PORTS) == {"a": "stage-1", "b": "stage-1", "c": "stage-1"}

        await _node(db, "rsv-n1", quota=3)
        await _execution(db, "exec-1", flow_id="flow-r1", release="v1")

        ok = await reservation.reserve_stage(
            db, execution_id="exec-1", node_ids=["rsv-n1"], stage_id="stage-1", slots=len(stages["stage-1"]), ports=PORTS
        )
        assert ok.ok, f"quota=3 时 3 槽阶段必须授租成功：{ok.reason}"
        assert [item.slots for item in ok.reservations] == [3]
        assert await _active_slots(db, "rsv-n1") == 3
        return snapshot

    snapshot = _scenario(body)
    assert snapshot == _chain_snapshot(["a", "b", "c"])


def test_quota_shortfall_rejects_whole_transaction(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-small", quota=2)
        await _execution(db, "exec-other", flow_id="flow-r2", release="v1")
        await _execution(db, "exec-2", flow_id="flow-r2", release="v1")
        # 先占掉 1 槽（另一执行），余量只剩 1，3 槽阶段必须整笔拒绝
        first = await reservation.reserve_stage(
            db, execution_id="exec-other", node_ids=["rsv-small"], stage_id="stage-9", slots=1, ports=PORTS
        )
        assert first.ok, first.reason
        before = await _active_rows(db)
        assert len(before) == 1

        refused = await reservation.reserve_stage(
            db, execution_id="exec-2", node_ids=["rsv-small"], stage_id="stage-1", slots=3, ports=PORTS
        )
        assert not refused.ok
        assert refused.reason.startswith("quota-insufficient")
        after = await _active_rows(db)
        assert after == before, "整笔回滚：不允许留下任何新增 active 预留行"

        # 阶段槽位不能用反链宽度算：A→B→C 的宽度是 1，但驻留是 3 槽
        assert await _active_slots(db, "rsv-small") == 1
        return after

    assert len(_scenario(body)) == 1


# ----------------------------------------------------------------------
# 2. available = quota - active_reserved_slots
# ----------------------------------------------------------------------
def test_available_slots_from_reservation_ledger(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-avail", quota=5)
        await _execution(db, "exec-avail", flow_id="flow-r3", release="v1")
        outcome = await reservation.reserve_stage(
            db, execution_id="exec-avail", node_ids=["rsv-avail"], stage_id="stage-1", slots=3, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        quota = await db.fetch_value("SELECT quota FROM dfc_node WHERE id = %s", ("rsv-avail",))
        reserved = await _active_slots(db, "rsv-avail")
        assert int(quota) == 5
        assert reserved == 3
        assert int(quota) - reserved == 2
        # 预留账是权威，但 running 仍是活跃 step 数的展示值：此刻还没有 step 被领走
        assert int(await db.fetch_value("SELECT running FROM dfc_node WHERE id = %s", ("rsv-avail",))) == 0
        return reserved

    assert _scenario(body) == 3


# ----------------------------------------------------------------------
# 3. 同一请求重放幂等：槽位不翻倍
# ----------------------------------------------------------------------
def test_reserve_is_idempotent_on_replay(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-idem", quota=8)
        await _execution(db, "exec-idem", flow_id="flow-r4", release="v1")
        first = await reservation.reserve_stage(
            db,
            execution_id="exec-idem",
            node_ids=["rsv-idem"],
            stage_id="stage-1",
            slots=3,
            placement_revision=1, ports=PORTS,
        )
        second = await reservation.reserve_stage(
            db,
            execution_id="exec-idem",
            node_ids=["rsv-idem"],
            stage_id="stage-1",
            slots=3,
            placement_revision=1, ports=PORTS,
        )
        assert first.ok and second.ok
        assert first.reservations[0].id == second.reservations[0].id, "重放必须返回原预留"
        assert second.reservations[0].reused is True
        assert second.reservations[0].generation == first.reservations[0].generation == 1
        assert await _active_slots(db, "rsv-idem") == 3, "重放不得再扣一次槽位"
        return len(await _active_rows(db))

    assert _scenario(body) == 1


# ----------------------------------------------------------------------
# 4. 领取 step 只写引用，不二次扣槽
# ----------------------------------------------------------------------
def test_lease_references_reservation_without_double_charge(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-lease", quota=8)
        await _execution(db, "exec-lease", flow_id="flow-lease", release="v1")
        await _steps(db, "exec-lease", ["a", "b", "c"])

        outcome = await reservation.reserve_stage(
            db, execution_id="exec-lease", node_ids=["rsv-lease"], stage_id="stage-1", slots=3, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        held = outcome.reservations[0]
        assert await _active_slots(db, "rsv-lease") == 3

        pointers = await dispatch.lease_pending_steps(
            db, node_id="rsv-lease", limit=3, reservation_id=held.id, ports=PORTS
        )
        assert len(pointers) == 3
        linked = await db.fetch_all(
            "SELECT step_id FROM dfc_exec_step WHERE execution_id = %s AND reservation_id = %s"
            " ORDER BY step_id",
            ("exec-lease", held.id),
        )
        assert [row["step_id"] for row in linked] == ["a", "b", "c"], "租约必须引用阶段预留"
        assert await _active_slots(db, "rsv-lease") == 3, "领取 step 不得再扣槽位"
        # running 只是派生展示值：领取后是 3（活跃 step 数）
        assert int(await db.fetch_value("SELECT running FROM dfc_node WHERE id = %s", ("rsv-lease",))) == 3
        return len(linked)

    assert _scenario(body) == 3


# ----------------------------------------------------------------------
# 5. 阶段全终态才释放，且只释放一次；旧 generation 不能释放新预留
# ----------------------------------------------------------------------
def test_release_only_after_stage_terminal_and_only_once(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-rel", quota=8)
        await _flow(db, "flow-rel", "v1")
        await _release(db, "flow-rel", "v1", _chain_snapshot(["a", "b", "c"]))
        await _execution(db, "exec-rel", flow_id="flow-rel", release="v1")
        await _steps(db, "exec-rel", ["a", "b", "c"])

        outcome = await reservation.reserve_stage(
            db, execution_id="exec-rel", node_ids=["rsv-rel"], stage_id="stage-1", slots=3, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        held = outcome.reservations[0]

        # 只完成两步：阶段还没终结，不能释放
        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded'"
            " WHERE execution_id = %s AND step_id IN ('a', 'b')",
            ("exec-rel",),
        )
        assert await reservation.release_finished_reservations(db, ports=PORTS) == []
        assert await _active_slots(db, "rsv-rel") == 3

        # 三步全终态：释放一次
        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded' WHERE execution_id = %s", ("exec-rel",)
        )
        released = await reservation.release_finished_reservations(db, ports=PORTS)
        assert released == [held.id]
        assert await _active_slots(db, "rsv-rel") == 0

        # 第二次跑：不再改变任何行（比较后更新，只释放一次）
        assert await reservation.release_finished_reservations(db, ports=PORTS) == []
        assert await db.fetch_value(
            "SELECT state FROM dfc_stage_node_reservation WHERE id = %s", (held.id,)
        ) == "released"

        # 新一代预留（同 execution/stage/node，但 generation=2）不能被旧代次的调用释放
        fresh = await reservation.reserve_stage(
            db, execution_id="exec-rel", node_ids=["rsv-rel"], stage_id="stage-1", slots=3, ports=PORTS
        )
        assert fresh.ok, fresh.reason
        new = fresh.reservations[0]
        assert new.id != held.id and new.generation == 2
        assert await reservation.release_stage(db, reservation_id=new.id, generation=1) is False
        assert await db.fetch_value(
            "SELECT state FROM dfc_stage_node_reservation WHERE id = %s", (new.id,)
        ) == "active", "旧 generation 不得释放新一代预留"
        assert await reservation.release_stage(db, reservation_id=new.id, generation=2) is True
        assert await reservation.release_stage(db, reservation_id=new.id, generation=2) is False
        return new.generation

    assert _scenario(body) == 2


# ----------------------------------------------------------------------
# 6. pending / quota_revision=0 的节点被拒绝授租
# ----------------------------------------------------------------------
def test_pending_or_uninitialized_node_is_refused(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-pending", status="pending", quota=8)
        await _node(db, "rsv-zero", quota=8, quota_revision=0)

        refused_pending = await reservation.reserve_stage(
            db, execution_id="exec-gate", node_ids=["rsv-pending"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert not refused_pending.ok
        assert refused_pending.reason.startswith("node-not-online")

        refused_zero = await reservation.reserve_stage(
            db, execution_id="exec-gate", node_ids=["rsv-zero"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert not refused_zero.ok
        assert refused_zero.reason.startswith("node-quota-uninitialized")
        assert await _active_rows(db) == [], "被拒的授租不能留 active 行"

        # 跨节点全成或全不成：一个合格 + 一个 pending，整笔拒绝
        await _node(db, "rsv-good", quota=8)
        mixed = await reservation.reserve_stage(
            db, execution_id="exec-gate", node_ids=["rsv-good", "rsv-pending"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert not mixed.ok
        assert await _active_rows(db) == []
        return refused_zero.reason

    assert _scenario(body).startswith("node-quota-uninitialized")


# ----------------------------------------------------------------------
# 7. 对账：脏 running 恢复成活跃 step 数，残留 active 预留被补释放
# ----------------------------------------------------------------------
def test_reconcile_repairs_running_and_releases_leftovers(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-rec", quota=8)
        await _flow(db, "flow-rec", "v1")
        await _release(db, "flow-rec", "v1", _chain_snapshot(["a", "b"]))
        await _execution(db, "exec-rec", flow_id="flow-rec", release="v1")
        await _steps(db, "exec-rec", ["a", "b"])

        outcome = await reservation.reserve_stage(
            db, execution_id="exec-rec", node_ids=["rsv-rec"], stage_id="stage-1", slots=2, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        pointers = await dispatch.lease_pending_steps(
            db, node_id="rsv-rec", limit=2, reservation_id=outcome.reservations[0].id, ports=PORTS
        )
        assert len(pointers) == 2

        # 人工把 running 写脏成 999，同时把两步都置终态（这一步释放应该由对账自愈完成）
        await db.execute("UPDATE dfc_node SET running = 999 WHERE id = %s", ("rsv-rec",))
        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded' WHERE execution_id = %s", ("exec-rec",)
        )

        report = await reservation.reconcile_reservations(db, ports=PORTS)
        assert report["nodes"] == ["rsv-rec"]
        assert report["active_steps"].get("rsv-rec", 0) == 0
        assert report["reserved"].get("rsv-rec", 0) == 0, "对账前应先补释放残留 active 预留"
        assert report["released"] == [outcome.reservations[0].id]
        # running 是活跃 step 数的派生值（不是预留槽位）：全部终态后应为 0
        assert int(await db.fetch_value("SELECT running FROM dfc_node WHERE id = %s", ("rsv-rec",))) == 0
        assert report["running_fixed"] == ["rsv-rec"]
        return report

    report = _scenario(body)
    assert report["reserved"].get("rsv-rec", 0) == 0


# ----------------------------------------------------------------------
# 8. 并发：quota=1 的同一节点上两笔 1 槽预留只能成功一笔
# ----------------------------------------------------------------------
def test_concurrent_reservations_serialize_on_node_lock(api_db: str) -> None:
    async def body(db: Database) -> list[bool]:
        await _node(db, "rsv-lock", quota=1)
        await _execution(db, "exec-c1", flow_id="flow-r5", release="v1")
        await _execution(db, "exec-c2", flow_id="flow-r5", release="v1")
        second_db = Database(support.test_dsn(), name="dfc-reservation-test-2", min_size=1, max_size=2)
        await second_db.open()
        try:
            results = await asyncio.gather(
                reservation.reserve_stage(
                    db, execution_id="exec-c1", node_ids=["rsv-lock"], stage_id="stage-1", slots=1, ports=PORTS
                ),
                reservation.reserve_stage(
                    second_db, execution_id="exec-c2", node_ids=["rsv-lock"], stage_id="stage-1", slots=1, ports=PORTS
                ),
                return_exceptions=True,
            )
        finally:
            await second_db.close()
        outcomes = [item for item in results if isinstance(item, reservation.ReservationOutcome)]
        assert len(outcomes) == 2, f"两笔都应正常返回：{results}"
        assert sorted(item.ok for item in outcomes) == [False, True], "quota=1 只允许一笔成功"
        assert await _active_slots(db, "rsv-lock") == 1, "失败的授租不得占槽"
        return [item.ok for item in outcomes]

    assert _scenario(body).count(True) == 1


# ----------------------------------------------------------------------
# 附加：没有冻结快照时必须回退（scheduler 依赖这条）
# ----------------------------------------------------------------------
def test_lease_stage_steps_backs_off_without_snapshot(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "rsv-nosnap")
        # 没有 dfc_flow_release 行 → 切不出阶段
        await _execution(db, "exec-nosnap", flow_id="flow-missing", release="v1")
        await _steps(db, "exec-nosnap", ["a"])
        assert await reservation.lease_stage_steps(db, limit=5, ports=PORTS) is None

        # 有快照则走预留路径，并把 step 租约挂到预留上
        await _flow(db, "flow-snap", "v1")
        await _release(db, "flow-snap", "v1", _chain_snapshot(["a"]))
        await _execution(db, "exec-snap", flow_id="flow-snap", release="v1")
        await _steps(db, "exec-snap", ["a"])
        stage = await reservation.lease_stage_steps(db, limit=5, ports=PORTS)
        assert stage is not None
        assert stage["stage_id"] == "stage-1" and stage["node_id"] == "rsv-nosnap"
        assert stage["slots"] == 1
        assert [pointer.step_id for pointer in stage["pointers"]] == ["a"]
        assert await _active_slots(db, "rsv-nosnap") == 1
        return stage["pointers"][0].execution_id

    assert _scenario(body) == "exec-snap"

# ----------------------------------------------------------------------
# 附加：编排反复失败必须**有界**，否则阶段预留永久 active、配额永不归还
# ----------------------------------------------------------------------
def test_plan_failure_is_bounded_and_releases_stage(api_db: str) -> None:
    """`requeue_step` 退回 pending 是无界循环，`fail_step_plan` 到上限必须判终态。

    真实故障现场：`placement.place_step` 因「血缘上没有可用的 transform 算子」反复失败，
    scheduler 每 5 秒「退回 → 再领 → 再失败」。阶段永远不终结 → 预留永远 active →
    `quota - 未释放预留槽位` 永远不回升，节点配额被一个坏步骤永久锁死（§7.4 :1443
    只允许「原阶段终结、受控撤销」后释放）。所以领取次数到 `MAX_PLAN_ATTEMPTS` 即判
    `failed`，让阶段满足终结条件，由下一轮对账释放预留。
    """

    async def body(db: Database):
        await _node(db, "rsv-retry", quota=8)
        await _flow(db, "flow-retry", "v1")
        await _release(db, "flow-retry", "v1", _chain_snapshot(["a", "b"]))
        await _execution(db, "exec-retry", flow_id="flow-retry", release="v1")
        await _steps(db, "exec-retry", ["a", "b"])

        outcome = await reservation.reserve_stage(
            db, execution_id="exec-retry", node_ids=["rsv-retry"], stage_id="stage-1", slots=2, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        reservation_id = outcome.reservations[0].id
        assert await _active_slots(db, "rsv-retry") == 2

        # 反复「领取 a → 编排失败退回」，直到领取次数达到上限
        pointer = None
        for _ in range(dispatch.MAX_PLAN_ATTEMPTS):
            leased = await dispatch.lease_pending_steps(
                db,
                node_id="rsv-retry",
                limit=10,
                execution_id="exec-retry",
                step_ids=["a"],
                reservation_id=reservation_id, ports=PORTS,
            )
            assert len(leased) == 1, "每一步都该领到 a"
            pointer = leased[0]
            assert await dispatch.requeue_step(db, pointer, node_id="rsv-retry") is True
            # 退回只把 step 变回 pending：阶段预留必须仍然 active（单步骤不释放整个阶段）
            assert await _active_slots(db, "rsv-retry") == 2
        assert pointer is not None and pointer.attempt == dispatch.MAX_PLAN_ATTEMPTS

        # 上限判定：这一次不再退回，而是判终态（条件仍是 status='leased'，所以要先领回来）
        leased = await dispatch.lease_pending_steps(
            db,
            node_id="rsv-retry",
            limit=10,
            execution_id="exec-retry",
            step_ids=["a"],
            reservation_id=reservation_id, ports=PORTS,
        )
        pointer = leased[0]
        assert pointer.attempt > dispatch.MAX_PLAN_ATTEMPTS
        assert await dispatch.fail_step_plan(db, pointer, reason="no_operators: 血缘断链", ports=PORTS) is True
        row = await db.fetch_one(
            "SELECT status, owner_instance_id, finished_at, fail_reason FROM dfc_exec_step"
            " WHERE execution_id = %s AND step_id = %s",
            ("exec-retry", "a"),
        )
        assert row["status"] == "failed"
        assert row["owner_instance_id"] is None, "判终态必须同时放开租约占有"
        assert row["finished_at"] is not None
        assert "no_operators" in str(row["fail_reason"])
        # 已经不再 leased，重复判定必须是 no-op（幂等，不会二次改状态）
        assert await dispatch.fail_step_plan(db, pointer, reason="dup", ports=PORTS) is False

        # 此时阶段还没全终态（b 还 leased），预留不许释放
        assert await _active_slots(db, "rsv-retry") == 2
        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded', owner_instance_id = NULL"
            " WHERE execution_id = %s AND step_id = %s",
            ("exec-retry", "b"),
        )
        report = await reservation.reconcile_reservations(db, ports=PORTS)
        assert report["released"] == [reservation_id]
        assert await _active_rows(db) == []
        assert await _active_slots(db, "rsv-retry") == 0
        # 配额归还后可新增槽位恢复到 8，坏步骤不再锁死节点
        row = await db.fetch_one("SELECT * FROM dfc_node WHERE id = %s", ("rsv-retry",))
        return node_service.node_item(
            dict(row), active_reserved_slots=await _active_slots(db, "rsv-retry")
        )

    item = _scenario(body)
    assert item["available_slots"] == 8
    assert item["effective_quota"] == 8
