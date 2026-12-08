"""stage_fifo_fit_v1 的准入/决策/保护事实持久化与 `layout.scheduling` 投影（设计 §6.2.5.1）。

纯函数求解器由 `tests/unit/test_stage_policy.py` 覆盖；本文件打真实 PostgreSQL，
只验证「持久层与锁序」这一层：

1. 目标 schema 由既有 manifest 机制建出（base.sql + delta.sql），phase/reason 闭集受
   CHECK 约束，保护行有部分唯一索引保证全平台单 owner；
2. `enqueue_admission` 幂等、`admission_seq` 唯一递增且不因重入重排；
3. `record_decision` 写回完整布局、修订单调 +1，CAS 冲突返回空 dict，整装 deadline
   只固定一次（COALESCE，不后移）；
4. `acquire_protection`/`release_protection` 切换与撤销 owner，旧 owner 同事务置 false；
5. `load_node_facts` 把节点与 active 预留读成求解器输入（kind 一律 finite）；
6. `get_layout` 的 `stages[].scheduling` 只投影已持久化事实：无准入行 = `inactive`，
   已入队未授租 = `state='queued'` + `waiting/protected`，已提交布局才回显 assignment；
   GET 不推进 `ready_at`/`decision_revision`；
7. `reserve_stage` 在取任何 node 锁之前先锁 `dfc_policy_control`（锁序第一段）：
   另一事务持有该行时授租申请必须阻塞，而不是先拿 node 锁。
"""

from __future__ import annotations

from datetime import datetime

import json
import uuid
import zlib

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.runtime.worker import reservation, stage_admission, stage_policy
import functools
from rt_ports import PORTS

_reserve_stage = functools.partial(reservation.reserve_stage, ports=PORTS)
from dfc.services.exec import execution as exec_service
from dfc.store.pg import Database

#: 节点在线周期快照（架构 `:3696` 六键闭合结构；60 s × 缺 3 次 = 180 s）。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

#: 平台全局身份：`sees_all`/`space_actions` 对它短路，不需要成员行。
_SUPER: dict[str, str] = {"account": "admin", "role": "super"}


# ----------------------------------------------------------------------
# 夹具：真实行（dfc_node / dfc_flow / dfc_flow_release / dfc_execution / dfc_exec_step）
# 与 `test_stage_reservation.py` 同口径（同一套行形状，避免两处各造一份）。
# ----------------------------------------------------------------------
def _now() -> datetime:
    from dfc.common import timeutil

    return timeutil.utcnow()


def _ip(seed: str) -> str:
    """稳定的测试 IP：不能用内置 hash()（进程级随机盐会让 uq_node_ip 撞车）。"""
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _node(
    db: Database,
    node_id: str,
    *,
    status: str = "online",
    quota: int = 8,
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


async def _release(db: Database, flow_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
        " created_at, workspace_id)"
        " VALUES (%s, 'v1', 'running', 'admin', %s, %s, %s)"
        " ON CONFLICT (flow_id, release) DO NOTHING",
        (flow_id, json.dumps({"version": 1, "nodes": [], "edges": []}), _now(), support.TEST_WORKSPACE_ID),
    )


async def _execution(db: Database, execution_id: str, *, flow_id: str) -> None:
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


async def _steps(db: Database, execution_id: str, step_ids: list[str]) -> None:
    await db.executemany(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status) VALUES (%s, %s, %s, 'pending')",
        [(execution_id, step_id, step_id) for step_id in step_ids],
    )


async def _execution_row(db: Database, execution_id: str, *, flow_id: str) -> None:
    await _flow(db, flow_id)
    await _release(db, flow_id)
    await _execution(db, execution_id, flow_id=flow_id)


def _scenario(body):
    """在 SelectorEventLoop 上跑一个真实 PG 场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-admission-test", min_size=1, max_size=6)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


def _decision(
    *,
    execution_id: str = "exec-a",
    stage_id: str = "stage-1",
    phase: str = "reserved",
    reason: str = "ready",
    assignment: tuple[tuple[str, str], ...] | None = (("s1", "n1"),),
    target_slots: tuple[tuple[str, int], ...] = (("n1", 1),),
    colocate_deadline: float | None = None,
    decision_revision: int = 0,
) -> stage_policy.StageDecision:
    return stage_policy.StageDecision(
        execution_id=execution_id,
        stage_id=stage_id,
        phase=phase,
        reason=reason,
        assignment=assignment if phase == "reserved" else None,
        used_nodes=(),
        target_slots=target_slots,
        colocate_deadline=colocate_deadline,
        protected=False,
        protection_revision=0,
        decision_revision=decision_revision,
        move_checks=0,
        cut_weight=0,
        admitted=phase == "reserved",
    )


async def _admission_row(db: Database, execution_id: str, stage_id: str) -> dict[str, object]:
    row = await db.fetch_one(
        "SELECT * FROM dfc_stage_admission WHERE execution_id = %s AND stage_id = %s",
        (execution_id, stage_id),
    )
    assert row is not None, "准入行必须存在"
    return dict(row)


# ----------------------------------------------------------------------
# 1. manifest 建表 + CHECK 闭集 + 单 owner 部分唯一索引
# ----------------------------------------------------------------------
def test_schema_objects_and_constraints(api_db: str) -> None:
    async def body(db: Database):
        # 既有 manifest 机制（base.sql + delta.sql）必须把两张表建出来，且 verify_schema 认得它们。
        assert await db.fetch_value("SELECT to_regclass('public.dfc_stage_admission')::text") == (
            "dfc_stage_admission"
        )
        assert await db.fetch_value("SELECT to_regclass('public.dfc_policy_control')::text") == (
            "dfc_policy_control"
        )
        await _execution_row(db, "exec-schema", flow_id="flow-schema")

        # phase / reason 是契约闭集：库里也要挡住，不能只靠 Python 校验。
        bad_phase = await _insert_fails(
            db,
            "INSERT INTO dfc_stage_admission (execution_id, stage_id, admission_seq, phase, reason)"
            " VALUES ('exec-schema', 'stage-1', 1, 'running', 'ready')",
        )
        assert "check" in bad_phase.lower(), bad_phase
        bad_reason = await _insert_fails(
            db,
            "INSERT INTO dfc_stage_admission (execution_id, stage_id, admission_seq, phase, reason)"
            " VALUES ('exec-schema', 'stage-2', 2, 'waiting', 'nope')",
        )
        assert "check" in bad_reason.lower(), bad_reason

        # 全平台单 owner：partial unique index (protected) WHERE protected。
        await db.execute(
            "INSERT INTO dfc_stage_admission (execution_id, stage_id, admission_seq, protected)"
            " VALUES ('exec-schema', 'stage-3', 3, true)"
        )
        duplicate = await _insert_fails(
            db,
            "INSERT INTO dfc_stage_admission (execution_id, stage_id, admission_seq, protected)"
            " VALUES ('exec-schema', 'stage-4', 4, true)",
        )
        assert "unique" in duplicate.lower() or "duplicate" in duplicate.lower(), duplicate
        # 非 protected 行不受该索引限制：未保护的行可以有多个（两行都被 CHECK 挡掉的
        # phase/reason 不计数，故这里只剩 2 行）。
        await db.execute(
            "INSERT INTO dfc_stage_admission (execution_id, stage_id, admission_seq)"
            " VALUES ('exec-schema', 'stage-4', 4)"
        )
        return await db.fetch_value("SELECT count(*) FROM dfc_stage_admission")

    assert _scenario(body) == 2


async def _insert_fails(db: Database, sql: str) -> str:
    with pytest.raises(Exception) as excinfo:
        await db.execute(sql)
    return f"{type(excinfo.value).__name__}: {excinfo.value}"


# ----------------------------------------------------------------------
# 2. 入队幂等；admission_seq 唯一递增、不重排
# ----------------------------------------------------------------------
def test_enqueue_is_idempotent_and_sequence_monotonic(api_db: str) -> None:
    async def body(db: Database):
        await _execution_row(db, "exec-a", flow_id="flow-q")
        await _execution_row(db, "exec-b", flow_id="flow-q")

        first = await stage_admission.enqueue_admission(
            db, execution_id="exec-a", stage_id="stage-1", policy_fingerprint="fp-first"
        )
        assert first["phase"] == "waiting" and first["reason"] == "dependency_wait"
        assert int(first["admission_seq"]) == 1
        assert first["ready_at"] is not None, "入队同事务必须持久 ready_at"
        assert first["policy_version"] == stage_policy.POLICY_VERSION

        # 并发重试/重新采样：原样返回，序号与 ready_at 都不重排，策略指纹也不被覆盖。
        again = await stage_admission.enqueue_admission(
            db, execution_id="exec-a", stage_id="stage-1", policy_fingerprint="fp-second"
        )
        assert again["admission_seq"] == first["admission_seq"]
        assert again["ready_at"] == first["ready_at"]
        assert again["policy_fingerprint"] == "fp-first"

        second = await stage_admission.enqueue_admission(
            db, execution_id="exec-b", stage_id="stage-1", policy_fingerprint="fp-b"
        )
        third = await stage_admission.enqueue_admission(
            db, execution_id="exec-a", stage_id="stage-2", policy_fingerprint="fp-a2"
        )
        assert int(second["admission_seq"]) == 2
        assert int(third["admission_seq"]) == 3

        # keyset 顺序 = (admission_seq, execution_id, stage_id)。
        queue = await db.fetch_all(
            "SELECT execution_id, stage_id FROM dfc_stage_admission"
            " ORDER BY admission_seq, execution_id, stage_id"
        )
        return [(item["execution_id"], item["stage_id"]) for item in queue]

    assert _scenario(body) == [
        ("exec-a", "stage-1"),
        ("exec-b", "stage-1"),
        ("exec-a", "stage-2"),
    ]


# ----------------------------------------------------------------------
# 3. 决策写回、修订单调、CAS 冲突、整装 deadline 不后移
# ----------------------------------------------------------------------
def test_record_decision_revision_and_cas(api_db: str) -> None:
    async def body(db: Database):
        await _execution_row(db, "exec-a", flow_id="flow-d")
        await stage_admission.enqueue_admission(
            db, execution_id="exec-a", stage_id="stage-1", policy_fingerprint="fp"
        )

        # 未知 reason/phase 不能进持久层。
        with pytest.raises(ValueError):
            await stage_admission.record_decision(
                db,
                execution_id="exec-a",
                stage_id="stage-1",
                decision=_decision(reason="not-a-reason"),
            )

        waiting = await stage_admission.record_decision(
            db,
            execution_id="exec-a",
            stage_id="stage-1",
            decision=_decision(
                phase="waiting",
                reason="colocate_wait",
                assignment=None,
                target_slots=(("n1", 2),),
                colocate_deadline=1000.0,
            ),
        )
        assert waiting["phase"] == "waiting" and waiting["reason"] == "colocate_wait"
        assert int(waiting["decision_revision"]) == 1
        assert waiting["decided_at"] is not None
        assert waiting["assignment_json"] == {}

        # deadline 只固定一次：后续决策给的更晚值不能把它后移。
        moved = await stage_admission.record_decision(
            db,
            execution_id="exec-a",
            stage_id="stage-1",
            decision=_decision(
                phase="waiting",
                reason="colocate_wait",
                assignment=None,
                colocate_deadline=1600.0,
            ),
        )
        assert moved["colocate_deadline"] == waiting["colocate_deadline"]
        assert int(moved["decision_revision"]) == 2

        # CAS：按过期修订提交返回空 dict，不覆盖别人的结论。
        stale = await stage_admission.record_decision(
            db,
            execution_id="exec-a",
            stage_id="stage-1",
            decision=_decision(),
            expected_revision=1,
        )
        assert stale == {}

        reserved = await stage_admission.record_decision(
            db,
            execution_id="exec-a",
            stage_id="stage-1",
            decision=_decision(assignment=(("s1", "n2"), ("s2", "n2")), target_slots=(("n2", 2),)),
            expected_revision=2,
        )
        assert reserved["phase"] == "reserved" and reserved["reason"] == "ready"
        assert reserved["assignment_json"] == {"s1": "n2", "s2": "n2"}
        assert int(reserved["decision_revision"]) == 3

        missing = await stage_admission.record_decision(
            db,
            execution_id="exec-a",
            stage_id="stage-absent",
            decision=_decision(stage_id="stage-absent"),
        )
        assert missing == {}, "没有准入行时不能凭空创建决策"
        return reserved

    assert _scenario(body)["assignment_json"] == {"s1": "n2", "s2": "n2"}


# ----------------------------------------------------------------------
# 4. 单 owner 保护的建立、切换与撤销
# ----------------------------------------------------------------------
def test_single_owner_protection_switch_and_release(api_db: str) -> None:
    def owner(execution_id: str, stage_id: str, seq: int, *, revision: int = 1):
        return stage_policy.ProtectionOwner(
            execution_id=execution_id,
            stage_id=stage_id,
            admission_seq=seq,
            revision=revision,
            created_at=1000.0,
            target_slots=(("n1", 2),),
            input_fingerprint=f"fp-{execution_id}",
        )

    async def body(db: Database):
        await _execution_row(db, "exec-a", flow_id="flow-p")
        await _execution_row(db, "exec-b", flow_id="flow-p")
        seq_a = int(
            (
                await stage_admission.enqueue_admission(
                    db, execution_id="exec-a", stage_id="stage-1", policy_fingerprint="fp-a"
                )
            )["admission_seq"]
        )
        seq_b = int(
            (
                await stage_admission.enqueue_admission(
                    db, execution_id="exec-b", stage_id="stage-1", policy_fingerprint="fp-b"
                )
            )["admission_seq"]
        )

        control = await stage_admission.acquire_protection(db, owner("exec-a", "stage-1", seq_a))
        assert control["protection_owner_execution_id"] == "exec-a"
        assert int(control["revision"]) == 1
        assert control["protection_target_slots"] == {"n1": 2}
        assert (await _admission_row(db, "exec-a", "stage-1"))["protected"] is True

        # 切换 owner：旧行同事务置 false，全平台始终只有一个 protected=true。
        switched = await stage_admission.acquire_protection(db, owner("exec-b", "stage-1", seq_b))
        assert switched["protection_owner_execution_id"] == "exec-b"
        assert int(switched["revision"]) == 2
        rows = await db.fetch_all(
            "SELECT execution_id, protected FROM dfc_stage_admission ORDER BY admission_seq"
        )
        assert [(item["execution_id"], item["protected"]) for item in rows] == [
            ("exec-a", False),
            ("exec-b", True),
        ]

        # 控制行 CAS：过期修订不能覆盖当前 owner。
        stale = await stage_admission.acquire_protection(
            db, owner("exec-a", "stage-1", seq_a), expected_revision=1
        )
        assert stale == {}
        assert (await stage_admission.load_policy_control(db))["protection_owner_execution_id"] == "exec-b"

        # 撤销：目标不匹配时什么也不动。
        untouched = await stage_admission.release_protection(db, execution_id="exec-a")
        assert untouched["protection_owner_execution_id"] == "exec-b"
        released = await stage_admission.release_protection(db)
        assert released["protection_owner_execution_id"] is None
        assert released["protection_target_slots"] == {}
        assert (await _admission_row(db, "exec-b", "stage-1"))["protected"] is False
        return await db.fetch_value(
            "SELECT count(*) FROM dfc_stage_admission WHERE protected"
        )

    assert _scenario(body) == 0


# ----------------------------------------------------------------------
# 5. 求解器输入：节点 + active 预留（按唯一身份去重口径）
# ----------------------------------------------------------------------
def test_load_node_facts_reads_quota_and_active_reservations(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "facts-n1", quota=6)
        await _execution_row(db, "exec-f", flow_id="flow-f")
        ok = await _reserve_stage(
            db, execution_id="exec-f", node_ids=["facts-n1"], stage_id="stage-1", slots=2
        )
        assert ok.ok, ok.reason

        facts = await stage_admission.load_node_facts(db, ["facts-n1"])
        assert [item.node_id for item in facts] == ["facts-n1"]
        fact = facts[0]
        assert fact.quota == 6 and fact.status == "online"
        assert fact.quota_revision == 1 and fact.materials_ready is True
        assert [(item.node_id, item.slots, item.kind) for item in fact.reservations] == [
            ("facts-n1", 2, "finite")
        ]
        assert len({item.reservation_id for item in fact.reservations}) == 1
        # 求解器视角：6 配额、2 已占 → 剩 4。
        assert stage_policy.dedupe_reservations(facts) == {"facts-n1": 2}
        return fact.quota - stage_policy.dedupe_reservations(facts)["facts-n1"]

    assert _scenario(body) == 4


# ----------------------------------------------------------------------
# 6. layout.scheduling 投影：只读、不求解、不续年龄
# ----------------------------------------------------------------------
def test_layout_projection_is_read_only(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "proj-n1", quota=8)
        await _execution_row(db, "exec-p", flow_id="flow-p2")
        await _steps(db, "exec-p", ["s1", "s2"])

        # (a) 只有真实预留、没有准入行 → phase=inactive，时间字段 null。
        ok = await _reserve_stage(
            db, execution_id="exec-p", node_ids=["proj-n1"], stage_id="stage-1", slots=2
        )
        assert ok.ok, ok.reason
        layout = await exec_service.get_layout(db, _SUPER, "exec-p")
        assert [stage["stage_id"] for stage in layout["stages"]] == ["stage-1"]
        inactive = layout["stages"][0]["scheduling"]
        assert inactive["phase"] == "inactive"
        assert inactive["ready_at"] is None and inactive["colocate_deadline"] is None
        assert inactive["assignment"] is None
        assert inactive["policy_version"] is None

        # (b) 已入队但尚未授租 → queued + waiting/colocate_wait，且没有部分布局。
        await stage_admission.enqueue_admission(
            db, execution_id="exec-p", stage_id="stage-2", policy_fingerprint="fp-p"
        )
        await stage_admission.record_decision(
            db,
            execution_id="exec-p",
            stage_id="stage-2",
            decision=_decision(
                execution_id="exec-p",
                stage_id="stage-2",
                phase="waiting",
                reason="colocate_wait",
                assignment=None,
                target_slots=(("proj-n1", 2),),
                colocate_deadline=1000.0,
            ),
        )
        # (c) 已提交完整布局 → reserved + assignment 回显。
        await stage_admission.enqueue_admission(
            db, execution_id="exec-p", stage_id="stage-3", policy_fingerprint="fp-p3"
        )
        await stage_admission.record_decision(
            db,
            execution_id="exec-p",
            stage_id="stage-3",
            decision=_decision(
                execution_id="exec-p",
                stage_id="stage-3",
                assignment=(("s1", "proj-n1"), ("s2", "proj-n1")),
                target_slots=(("proj-n1", 2),),
            ),
        )

        before = {
            item["stage_id"]: (item["ready_at"], item["decision_revision"])
            for item in await db.fetch_all(
                "SELECT stage_id, ready_at, decision_revision FROM dfc_stage_admission"
                " WHERE execution_id = %s",
                ("exec-p",),
            )
        }
        layout = await exec_service.get_layout(db, _SUPER, "exec-p")
        stages = {item["stage_id"]: item for item in layout["stages"]}
        assert sorted(stages) == ["stage-1", "stage-2", "stage-3"]
        assert stages["stage-1"]["state"] == "active"
        assert stages["stage-2"]["state"] == "queued"
        assert stages["stage-2"]["resident_steps"] == []
        assert stages["stage-3"]["state"] == "queued"
        waiting = stages["stage-2"]["scheduling"]
        assert waiting["phase"] == "waiting" and waiting["reason"] == "colocate_wait"
        assert waiting["assignment"] is None, "求解中不得展示部分布局"
        assert waiting["colocate_deadline"] is not None
        reserved = stages["stage-3"]["scheduling"]
        assert reserved["phase"] == "reserved" and reserved["reason"] == "ready"
        assert reserved["assignment"] == {"s1": "proj-n1", "s2": "proj-n1"}
        assert reserved["decision_revision"] == 1

        # GET 纯读：不推进 ready_at / 修订；单例控制行是 `reserve_stage` 的串行点建的，
        # GET 只读它、不改 revision（决策提交走的是 stage 行，不是控制行）。
        after = {
            item["stage_id"]: (item["ready_at"], item["decision_revision"])
            for item in await db.fetch_all(
                "SELECT stage_id, ready_at, decision_revision FROM dfc_stage_admission"
                " WHERE execution_id = %s",
                ("exec-p",),
            )
        }
        assert after == before
        control_before = await db.fetch_value("SELECT revision FROM dfc_policy_control WHERE id = 1")
        await exec_service.get_layout(db, _SUPER, "exec-p")
        control_after = await db.fetch_value("SELECT revision FROM dfc_policy_control WHERE id = 1")
        assert control_after == control_before, "GET 不能推进全局控制修订"
        return before["stage-2"][1], control_before

    assert _scenario(body)[0] == 1


# ----------------------------------------------------------------------
# 7. 锁序：reserve_stage 先锁 policy_control，再锁 node
# ----------------------------------------------------------------------
def test_reserve_stage_takes_policy_control_before_node_locks(api_db: str) -> None:
    async def body(db: Database):
        await _node(db, "lock-n1", quota=4)
        await _execution_row(db, "exec-lock", flow_id="flow-lock")

        holder = Database(support.test_dsn(), name="dfc-admission-holder", min_size=1, max_size=1)
        # 阻断者用短 statement_timeout：被行锁挡住时干净地超时报错，不靠取消协程，
        # 免得留下半截事务影响后续断言。
        blocked = Database(
            support.test_dsn(),
            name="dfc-admission-blocked",
            min_size=1,
            max_size=1,
            statement_timeout_ms=400,
        )
        await holder.open()
        await blocked.open()
        try:
            async with holder.transaction() as conn:
                await stage_admission.lock_policy_control(conn)
                # 持有 policy_control 行时，授租必须阻塞在这行上（而不是已经拿到 node 锁）。
                with pytest.raises(Exception) as excinfo:
                    await _reserve_stage(
                        blocked,
                        execution_id="exec-lock",
                        node_ids=["lock-n1"],
                        stage_id="stage-1",
                        slots=2,
                    )
                assert "statement timeout" in str(excinfo.value).lower(), str(excinfo.value)
                leaked = await db.fetch_all(
                    "SELECT id FROM dfc_stage_node_reservation WHERE execution_id = 'exec-lock'"
                )
                assert leaked == [], "阻塞失败的授租不能留下预留行"
            # 锁释放后同一请求成功：证明它此前只是被单例串行点挡住。
            ok = await _reserve_stage(
                db, execution_id="exec-lock", node_ids=["lock-n1"], stage_id="stage-1", slots=2
            )
            assert ok.ok, ok.reason
            control = await stage_admission.load_policy_control(db)
            assert int(control["revision"]) >= 0, "锁路径会补建单例行"
            return len(ok.reservations)
        finally:
            await blocked.close()
            await holder.close()

    assert _scenario(body) == 1
