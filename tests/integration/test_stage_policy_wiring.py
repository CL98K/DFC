"""派工接线集成测试：`stage_fifo_fit_v1` 准入队列 → 求解 → 预留 → 领 step。

打真实 PostgreSQL（`tests/conftest.py::api_db` 每测试 TRUNCATE 全部业务表，节点集合
完全由本文件控制）。覆盖设计 §6.2.5.1 的接线面：

1. 就绪 stage 入队、求解、写回决议（`reserved/ready` + 完整布局），并真的借出配额领走 step；
2. 结构上放不下的 stage 停在 `capacity_infeasible`，派工返回**空布局**而不是 None
   （返回 None 会让调用方回退旧 first fit，绕过容量可行性）；
3. 无共同节点的 stage 按 `(step_id, node_id)` 拆分布局，`step_nodes` 给出每步的落点；
4. 队列按持久 keyset `(admission_seq, execution_id, stage_id)` 推进，扫到尾后从队头重开；
5. `first_fit` 开关值保留旧路径（不写准入表）；
6. 老任务保护：全平台至多一个 owner、等龄 60s 后可占住目标空槽，后续执行看到
   `slots_busy`；
7. 调度器 `_tick` 走策略路径并把游标写回进程内状态。

注意：求解器本身的纯函数行为在 `tests/unit/test_stage_policy.py` 覆盖，这里只验接线。
"""

from __future__ import annotations

import json
import uuid
import zlib

import pytest
import support

from psycopg.types.json import Jsonb

from dfc.cli import scheduler as scheduler_cli
from dfc.runtime.worker import reservation, stage_admission, stage_policy
import functools
from rt_ports import PORTS

_dispatch_stage_steps = functools.partial(reservation.dispatch_stage_steps, ports=PORTS)
_scheduler_tick = functools.partial(scheduler_cli._tick, ports=PORTS)
from dfc.services.node import node as node_service
from dfc.services.release import release as release_service
from dfc.store.pg import Database

#: 节点在线周期快照（61 秒 × 缺 3 次）；授租要求节点已有快照，夹具默认写上。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


# ---------------------------------------------------------------------- #
# 夹具辅助
# ---------------------------------------------------------------------- #
def _now():
    from dfc.common import timeutil

    return timeutil.utcnow()


def _ip(seed: str) -> str:
    """稳定的测试 IP（不能用内置 hash()，进程级随机盐会撞 uq_node_ip）。"""
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _node(
    db: Database,
    node_id: str,
    *,
    quota: int = 8,
    status: str = "online",
    quota_revision: int = 1,
) -> str:
    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_policy, install_dir, os_username_cipher,"
        " os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, 0, %s, now(), %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点-{node_id}", _ip(node_id), status, quota, quota_revision, Jsonb(_POLICY)),
    )
    return node_id


async def _flow(db: Database, flow_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'published', 'v1', 'admin', %s, %s, 'ws_test', 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (flow_id, f"流程-{flow_id}", _now(), _now()),
    )


def _chain_snapshot(step_ids: list[str]) -> dict[str, object]:
    """一条 stream 链：整体是一个阶段（`stage-1`），槽位 = 步数。"""
    return {
        "version": 1,
        "nodes": [{"step_id": step_id, "name": step_id} for step_id in step_ids],
        "edges": [
            {"from": left, "to": right, "role": release_service.ROLE_STREAM}
            for left, right in zip(step_ids, step_ids[1:])
        ],
    }


async def _release(db: Database, flow_id: str, snapshot: dict[str, object]) -> None:
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, created_at,"
        " workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s, %s, %s)",
        (flow_id, json.dumps(snapshot), _now(), support.TEST_WORKSPACE_ID),
    )


async def _execution(db: Database, execution_id: str, *, flow_id: str) -> str:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, flow_owner, workspace_id, bus_placement_revision)"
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


async def _flow_with_stage(
    db: Database, *, flow_id: str, execution_id: str, step_ids: list[str]
) -> None:
    """一次建齐 flow + release 快照 + execution + pending step。"""
    await _flow(db, flow_id)
    await _release(db, flow_id, _chain_snapshot(step_ids))
    await _execution(db, execution_id, flow_id=flow_id)
    await _steps(db, execution_id, step_ids)


async def _active_slots(db: Database, node_id: str) -> int:
    return (await node_service._active_slots_by_node(db, node_id)).get(node_id, 0)


async def _admission(db: Database, execution_id: str, stage_id: str = "stage-1") -> dict:
    return await db.fetch_one(
        "SELECT execution_id, stage_id, admission_seq, phase, reason, decision_revision,"
        " assignment_json, protected, protection_revision, protection_target_slots,"
        " colocate_deadline, ready_at"
        " FROM dfc_stage_admission WHERE execution_id = %s AND stage_id = %s",
        (execution_id, stage_id),
    )


async def _control(db: Database) -> dict:
    return await db.fetch_one("SELECT * FROM dfc_policy_control WHERE id = 1")


def _scenario(body):
    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-stage-wiring-test", min_size=1, max_size=6)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


# ---------------------------------------------------------------------- #
# 1. 就绪 stage 被求解、写决议、真借配额并领走 step
# ---------------------------------------------------------------------- #
def test_dispatch_admits_stage_and_records_decision(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-1", quota=4)
        await _flow_with_stage(db, flow_id="sw-f1", execution_id="sw-e1", step_ids=["a", "b"])

        result = await _dispatch_stage_steps(db, limit=10)
        assert result is not None, "有就绪 stage 时必须走策略路径"
        assert result["policy"] == "stage_fifo_fit_v1"
        assert result["node_id"] == "sw-1", result
        assert result["slots"] == 2, "两槽整装到一个节点"
        assert len(result["pointers"]) == 2, result["pointers"]
        assert result["step_nodes"] == {"a": "sw-1", "b": "sw-1"}, result["step_nodes"]
        assert result["deferred"] == 0, result["admissions"]

        row = await _admission(db, "sw-e1")
        assert row is not None, "派工必须留下持久决议（设计 §6.2.5.1）"
        assert row["phase"] == "reserved", row
        assert row["reason"] == "ready", row
        assert row["assignment_json"] == {"a": "sw-1", "b": "sw-1"}, row["assignment_json"]
        assert await _active_slots(db, "sw-1") == 2
        statuses = await db.fetch_all(
            "SELECT step_id, status FROM dfc_exec_step WHERE execution_id = 'sw-e1' ORDER BY step_id"
        )
        assert [item["status"] for item in statuses] == ["leased", "leased"]
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 2. 结构上放不下：停在 capacity_infeasible，返回空布局而不是 None
# ---------------------------------------------------------------------- #
def test_dispatch_defers_structurally_infeasible_stage(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-small", quota=1)
        await _flow_with_stage(db, flow_id="sw-f2", execution_id="sw-e2", step_ids=["a", "b"])

        result = await _dispatch_stage_steps(db, limit=10)
        assert result is not None, "有 stage 但不足以承载时也要返回空布局，不能返回 None"
        assert result["node_id"] is None, result
        assert result["slots"] == 0
        assert result["pointers"] == ()
        assert result["deferred"] == 1, result["admissions"]
        (entry,) = result["admissions"]
        assert entry["execution_id"] == "sw-e2"
        assert entry["admitted"] is False

        row = await _admission(db, "sw-e2")
        assert row["phase"] == "waiting", row
        assert row["reason"] == "capacity_infeasible", row
        assert await _active_slots(db, "sw-small") == 0, "不可行的 stage 不能占槽"
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 3. 没有共同节点可整装：按 (step_id, node_id) 拆分，step_nodes 给出落点
# ---------------------------------------------------------------------- #
def test_dispatch_splits_stage_across_nodes(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-sa", quota=1)
        await _node(db, "sw-sb", quota=1)
        await _flow_with_stage(db, flow_id="sw-f3", execution_id="sw-e3", step_ids=["a", "b"])

        result = await _dispatch_stage_steps(db, limit=10)
        assert result is not None
        assert result["slots"] == 2, result
        assert sorted(result["step_nodes"].values()) == ["sw-sa", "sw-sb"], result["step_nodes"]
        assert set(result["step_nodes"]) == {"a", "b"}
        assert await _active_slots(db, "sw-sa") == 1
        assert await _active_slots(db, "sw-sb") == 1

        row = await _admission(db, "sw-e3")
        assert row["phase"] == "reserved", row
        layout = row["assignment_json"]
        assert sorted(layout.values()) == ["sw-sa", "sw-sb"], layout
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 4. keyset 游标：严格递增，扫到尾后从队头重开
# ---------------------------------------------------------------------- #
def test_admission_cursor_advances_then_wraps(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-c", quota=1)
        expected: list[str] = []
        for index in (1, 2, 3):
            execution_id = f"sw-cur-{index}"
            await _flow_with_stage(
                db, flow_id=f"sw-cf{index}", execution_id=execution_id, step_ids=["a", "b"]
            )
            await stage_admission.enqueue_admission(
                db, execution_id=execution_id, stage_id="stage-1", policy_fingerprint="test"
            )
            expected.append(execution_id)

        seen: list[str] = []
        cursor = reservation.CURSOR_START
        for _ in range(3):
            result = await _dispatch_stage_steps(db, limit=1, cursor=cursor)
            assert result is not None
            (entry,) = result["admissions"]
            seen.append(entry["execution_id"])
            assert cursor < result["cursor"], "游标必须严格前进"
            cursor = result["cursor"]
        assert seen == expected, f"按 (admission_seq, execution_id, stage_id) 顺序扫描：{seen}"

        # 已到队尾：本轮从队头重开（设计 :1198「到尾重开」）。
        wrapped = await _dispatch_stage_steps(db, limit=1, cursor=cursor)
        assert wrapped is not None
        (first,) = wrapped["admissions"]
        assert first["execution_id"] == expected[0], "扫到尾后必须回到队头重新开始"
        assert wrapped["cursor"] == (1, expected[0], "stage-1"), wrapped["cursor"]
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 5. `first_fit` 保留为可选值：走旧路径，不写准入表
# ---------------------------------------------------------------------- #
def test_first_fit_policy_keeps_legacy_path(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-ff", quota=4)
        await _flow_with_stage(db, flow_id="sw-f5", execution_id="sw-e5", step_ids=["a", "b"])

        result = await _dispatch_stage_steps(db, limit=10, policy="first_fit")
        assert result is not None
        assert result["policy"] == "first_fit"
        assert result["admissions"] == (), "旧路径不写准入决议"
        assert result["node_id"] == "sw-ff"
        assert result["slots"] == 2
        assert result["step_nodes"] == {}, "旧路径没有多节点布局"
        rows = await db.fetch_all("SELECT execution_id FROM dfc_stage_admission")
        assert rows == [], "first_fit 不应产生准入行"

        with pytest.raises(stage_policy.PolicyError):
            reservation.resolve_policy("nope")
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 6. 老任务保护：单 owner、目标空槽被占住、后续执行 slots_busy
# ---------------------------------------------------------------------- #
def test_protection_owner_blocks_newer_execution(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-pa", quota=1)
        await _node(db, "sw-pb", quota=1)
        await _flow_with_stage(db, flow_id="sw-fo", execution_id="sw-old", step_ids=["a", "b"])
        await _flow_with_stage(db, flow_id="sw-fn", execution_id="sw-new", step_ids=["c", "d"])
        for execution_id in ("sw-old", "sw-new"):
            await stage_admission.enqueue_admission(
                db, execution_id=execution_id, stage_id="stage-1", policy_fingerprint="test"
            )
        # 老任务已经等了 120s（> 60s 等龄门禁）；两节点上都无法整装，故不需要 deadline。
        await db.execute(
            "UPDATE dfc_stage_admission SET ready_at = now() - interval '120 seconds'"
            " WHERE execution_id = 'sw-old'"
        )

        result = await _dispatch_stage_steps(db, limit=10)
        assert result is not None
        control = await _control(db)
        assert control["protection_owner_execution_id"] == "sw-old", control
        protected = await db.fetch_all(
            "SELECT execution_id FROM dfc_stage_admission WHERE protected ORDER BY admission_seq"
        )
        assert [row["execution_id"] for row in protected] == ["sw-old"], "全平台至多一个 owner"
        assert control["protection_target_slots"] == {"sw-pa": 1, "sw-pb": 1}, control

        old = await _admission(db, "sw-old")
        assert old["phase"] == "reserved", old
        old_slots = await _active_slots(db, "sw-pa") + await _active_slots(db, "sw-pb")
        assert old_slots == 2, "被保护的老任务应拿满目标空槽"

        new = await _admission(db, "sw-new")
        assert new["phase"] == "waiting", new
        assert new["reason"] == "slots_busy", "目标空槽被保护占用，只能报常驻/保护占满"
        assert new["protected"] is False
        return True

    assert _scenario(body) is True


# ---------------------------------------------------------------------- #
# 7. 调度器 _tick 走策略路径并写回进程内游标
# ---------------------------------------------------------------------- #
def test_scheduler_tick_wires_policy(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "sw-tick", quota=4)
        await _flow_with_stage(db, flow_id="sw-f7", execution_id="sw-e7", step_ids=["a", "b"])
        scheduler_cli._admission_cursor = reservation.CURSOR_START

        summary = await _scheduler_tick(
            db,
            owner="test-scheduler",
            batch=4,
            do_build=False,
            seen_due=set(),
            keyring=None,
            do_refresh=False,
        )
        assert summary["admitted"] == 1, summary
        assert summary["reserved"] == 2, summary
        # 本轮队列不足一批（1 < batch=4）：说明已扫到队尾，游标回到队头等下一轮重开
        # （设计 :1198「到尾重开」）；tick 确实把求解结果里的游标写回了模块状态。
        assert scheduler_cli._admission_cursor == reservation.CURSOR_START
        row = await _admission(db, "sw-e7")
        assert row["phase"] == "reserved", row
        assert await _active_slots(db, "sw-tick") == 2
        return True

    assert _scenario(body) is True
