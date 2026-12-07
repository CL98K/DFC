"""worker 父进程集成测试（真实 PostgreSQL + 真实子进程，无 mock）。

覆盖：
- §6.2.1 端到端：PG 源 → 直通 → PG 目标，**父进程 final flush 且子进程退出后才提交 SUCCEEDED**；
- §6.2.2 状态机：`dfc_exec_step` 走 leased→running→succeeded，执行收尾写 succeeded；
- §10 第一条不可协商：`dfc_exec_chunk` 只有摘要，没有 payload 列；
- §6.3 旧 epoch 拒收：计划 epoch 与库内不符时根本不开跑（StaleEpoch）；
- §6.3 租约单调：换 owner 时 epoch 递增，别人还在租期内绝不抢租（LeaseHeld）；
- §6.4 DB 不可用：先背压重试，超时抛 BackpressureTimeout（由此停子进程并记 lost）；
- §8.12 IPC 帧：信封四字段、单帧 ≤64KB；
- 子进程崩溃（无终帧）→ step 记 lost 且 execution.recovery_reason 写清原因。

测试库由 `tests/conftest.py::api_db` 每次清场；表名带 `rt_worker_` 前缀，
不写迁移、不动 `dfc` 开发库。
"""

from __future__ import annotations

from rt_ports import PORTS

from datetime import datetime

import hashlib
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import support
from _row_schema_fixtures import INPUT_SCHEMA, SCHEMA, SCHEMA_DOCUMENT

from dfc.runtime.connectors.base import (
    ENCODING_VERSION,
    MAX_CHUNK_BYTES,
    decode_payload,
)
from dfc.runtime.step import SinkPlan, SourcePlan, StepPlan, TransformPlan
from dfc.runtime.worker import (
    STEP_FAILED,
    STEP_LOST,
    STEP_REJECTED,
    STEP_SUCCEEDED,
    BackpressureTimeout,
    LeaseHeld,
    StaleEpoch,
    StopEvidence,
    WorkerSupervisor,
    decide_status,
    execution_summary,
    finalize_execution,
    ipc,
)
from dfc.store.pg import Database

SRC_TABLE = "rt_worker_src"
DST_TABLE = "rt_worker_dst"
ROW_COUNT = 2500
BLOCK_ROWS = 1000


# ----------------------------------------------------------------------
# 夹具：真实表 + 真实数据
# ----------------------------------------------------------------------
def _ds(dsn: str) -> dict[str, Any]:
    info = conninfo_to_dict(dsn)
    return {
        "type": "postgresql",
        "ds_type": "postgresql",
        "config": {
            "host": info.get("host", "127.0.0.1"),
            "port": int(info.get("port", 5432)),
            "db_name": info.get("dbname", "dfc_test_rt"),
            "user": info.get("user", "postgres"),
            "ssl": False,
        },
    }


def _secret() -> str:
    return support.pg_password() or ""


def _create_tables(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{SRC_TABLE}"')
        conn.execute(f'DROP TABLE IF EXISTS "{DST_TABLE}"')
        conn.execute(
            f'CREATE TABLE "{SRC_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )
        conn.execute(
            f"INSERT INTO \"{SRC_TABLE}\" (id, name, amount) "
            "SELECT g, 'row-' || g, (g % 1000)::numeric(12,2) "
            f"FROM generate_series(1, {ROW_COUNT}) AS g"
        )
        conn.execute(
            f'CREATE TABLE "{DST_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )


def _count(dsn: str, table: str) -> int:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return int(conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])


def _build_plan(execution_id: str, step_id: str, dsn: str, *, epoch: int = 0) -> StepPlan:
    source = SourcePlan(
        execution_id=execution_id,
        step_id=step_id,
        plan_id=f"plan-{step_id}",
        source_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        read_spec={
            "schema": "public",
            "table": SRC_TABLE,
            "columns": ["id", "name", "amount"],
            "order_by": ["id"],
            "block_rows": BLOCK_ROWS,
            "block_bytes": MAX_CHUNK_BYTES,
            "block_latency_ms": 1000,
            "partition_id": "__single__",
            # §6.3.3：计划自带的冻结行 schema（封块要绑定它的摘要，不按样本猜列序/类型）
            "row_schema": SCHEMA_DOCUMENT,
        },
        source_version={"driver": "postgresql"},
        plan_hash="deadbeef",
    )
    sink = SinkPlan(
        execution_id=execution_id,
        step_id=step_id,
        target_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        write_spec={
            "schema": "public",
            "table": DST_TABLE,
            "mode": "upsert",
            "match_keys": ["id"],
            "mapping": {"id": "id", "name": "name", "amount": "amount"},
            # 接口契约「写回」A01：update_columns 必填项（空数组=不更新已有键）
            "update_columns": ["name", "amount"],
        },
        idempotency={"step": step_id},
    )
    return StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name="直通",
        epoch=epoch,
        attempt=1,
        trace_id=uuid.uuid4().hex,
        worker="rt-worker",
        source=source,
        transform=TransformPlan(
            execution_id=execution_id,
            step_id=step_id,
            operators=[],
            # 附录 C.1：算子链必须先有入边类型声明（直通链的输出行 schema 由此派生）
            input_schema=INPUT_SCHEMA,
        ),
        sink=sink,
    )


async def _prepare_execution(
    db: Database, execution_id: str, step_id: str, *, step_status: str = "running", epoch: int = 0
) -> None:
    """插执行行与 step 行。`flow_owner` 是 NOT NULL，必须给（§9.5 归属）。"""
    await db.execute(
        "INSERT INTO dfc_execution"
        " (id, flow_id, release, run_id, status, trigger_kind, trace_id, started_at, flow_owner,"
        " workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow-rt",
            "rel-1",
            "run-rt",
            "running",
            "manual",
            uuid.uuid4().hex,
            _now(),
            "admin",
            support.TEST_WORKSPACE_ID,
        ),
    )
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, %s, %s, %s)",
        (execution_id, step_id, "直通", step_status, epoch, 1),
    )


def _now() -> datetime:
    """`dfc_execution.started_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时，不能写 `timeutil.fmt()` 的 +08 墙钟串（会被会话时区 UTC 当成 UTC，整体晚 8 小时）。"""
    from dfc.common import timeutil

    return timeutil.utcnow()


# ----------------------------------------------------------------------
# 1. 端到端：PG 源 → 直通 → PG 目标
# ----------------------------------------------------------------------
def test_worker_end_to_end_pg_to_pg(api_db: str) -> None:
    _create_tables(api_db)
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "s1"
    plan = _build_plan(execution_id, step_id, api_db)

    async def scenario() -> tuple[Any, dict[str, Any]]:
        db = Database(api_db, name="dfc-worker-test", min_size=1, max_size=4)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, step_id)
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-node-e2e", ports=PORTS)
            outcome = await supervisor.run_step(plan, finalize=True)
            summary = await execution_summary(db, execution_id)
            await supervisor.release_lease()
            return outcome, summary
        finally:
            await db.close()

    outcome, summary = support.run(lambda: scenario())

    # 父进程视角：成功终态、子进程真跑完、终态真落库
    assert outcome.status == STEP_SUCCEEDED, f"{outcome.fail_kind}: {outcome.fail_reason}"
    assert outcome.ok
    assert outcome.persisted is True
    assert outcome.epoch == 0
    assert outcome.blocks_in >= 3, f"block_rows={BLOCK_ROWS} 时 2500 行应至少 3 个入块"
    assert outcome.blocks_out == outcome.blocks_in
    assert outcome.rows == ROW_COUNT
    assert outcome.bytes_out > 0
    assert outcome.events >= 2, "至少有 hello + 若干 progress + done 事件收据"
    assert outcome.child_pid and outcome.child_pid > 0
    assert outcome.child_exitcode == 0, "§6.2.1：终态只能在子进程退出后提交，退出码应为 0"

    # 库内视角
    assert summary["execution"]["status"] == "succeeded"
    assert summary["execution"]["finalized_at"] is not None
    assert summary["steps"]["done"] == 1
    assert summary["steps"]["active"] == 0
    assert summary["chunks"]["eof"] == 1

    with psycopg.connect(api_db, autocommit=True) as conn:
        step = conn.execute(
            "SELECT status, epoch, blocks_in, blocks_out, rows, fail_reason, worker, owner_instance_id,"
            " started_at, finished_at, lease_expire"
            " FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchone()
        assert step[0] == "succeeded"
        assert step[1] == 0
        assert step[2] == outcome.blocks_in
        assert step[3] == outcome.blocks_out
        assert step[4] == ROW_COUNT
        assert step[5] is None, "成功的 step 不该有 fail_reason"
        assert step[6] and step[6].startswith("rt-node-e2e")
        assert step[7] and step[7].startswith("rt-node-e2e")
        assert step[8] and step[9]

        execution = conn.execute(
            "SELECT status, rows_total, blocks_done, steps_done, steps_total, elapsed_ms, stopped_at"
            " FROM dfc_execution WHERE id = %s",
            (execution_id,),
        ).fetchone()
        assert execution[0] == "succeeded"
        assert execution[1] == ROW_COUNT
        assert execution[2] == outcome.blocks_out
        assert execution[3] == 1
        assert execution[4] == 1
        assert execution[5] is not None and execution[5] >= 0
        assert execution[6], "终态要写 stopped_at"

        # §10 第一条不可协商：块账本只有摘要
        columns = {
            row[0]
            for row in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'dfc_exec_chunk'"
            ).fetchall()
        }
        assert "payload" not in columns and "payload_bytes" not in columns

        digests = conn.execute(
            "SELECT chunk_id, kind, rows, bytes, payload_sha256 FROM dfc_exec_chunk"
            " WHERE execution_id = %s ORDER BY kind, chunk_id",
            (execution_id,),
        ).fetchall()
        data_rows = [row for row in digests if row[1] == "DATA"]
        eof_rows = [row for row in digests if row[1] == "EOF"]
        assert len(data_rows) == outcome.blocks_out, "每个已提交块都要有一条摘要"
        assert len(eof_rows) == 1
        assert sum(row[2] for row in data_rows) == ROW_COUNT
        assert all(row[4] and len(row[4]) == 64 for row in data_rows)
        assert all(row[4] == "" for row in eof_rows), "EOF 无载荷，摘要为空（附录D.3）"

        # IPC 收据：幂等身份是 (execution, step, epoch, event_seq)
        receipts = conn.execute(
            "SELECT event_seq, length(payload_hash) FROM dfc_ipc_receipt"
            " WHERE execution_id = %s AND step_id = %s AND epoch = 0 ORDER BY event_seq",
            (execution_id, step_id),
        ).fetchall()
        assert len(receipts) == outcome.events
        assert [row[0] for row in receipts] == list(range(1, outcome.events + 1))
        assert all(row[1] == 64 for row in receipts)

        # 副作用收据与块一一对应（§5 块级幂等）
        effects = conn.execute(
            "SELECT chunk_id, state FROM dfc_sink_effect WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchall()
        assert len(effects) == outcome.blocks_out
        assert {row[1] for row in effects} == {"SUCCEEDED"}

        # 执行面必须留结构化日志（契约 §9.5 logs 面）
        logs = conn.execute(
            "SELECT count(*) FROM dfc_exec_log WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchone()[0]
        assert logs >= 2

    assert _count(api_db, DST_TABLE) == ROW_COUNT
    with psycopg.connect(api_db, autocommit=True) as conn:
        row = conn.execute(f'SELECT name, amount FROM "{DST_TABLE}" WHERE id = 1').fetchone()
    assert (str(row[0]), str(row[1])) == ("row-1", "1.00")


# ----------------------------------------------------------------------
# 2. 旧 epoch 拒收
# ----------------------------------------------------------------------
def test_stale_epoch_plan_is_rejected(api_db: str) -> None:
    """库内 epoch=3、计划 epoch=0 → 立即 StaleEpoch，不开子进程、不写块（§6.3）。"""
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    plan = _build_plan(execution_id, "s1", api_db, epoch=0)

    async def scenario() -> None:
        db = Database(api_db, name="dfc-worker-stale", min_size=1, max_size=2)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, "s1", step_status="leased", epoch=3)
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-node-stale", ports=PORTS)
            with pytest.raises(StaleEpoch):
                await supervisor.run_step(plan)
            await supervisor.release_lease()
        finally:
            await db.close()

    support.run(lambda: scenario())

    with psycopg.connect(api_db, autocommit=True) as conn:
        step = conn.execute(
            "SELECT status, epoch, blocks_in, blocks_out, rows FROM dfc_exec_step"
            " WHERE execution_id = %s AND step_id = %s",
            (execution_id, "s1"),
        ).fetchone()
        assert step == ("leased", 3, 0, 0, 0), "旧 epoch 的计划不得改动 step（§6.3）"
        chunks = conn.execute(
            "SELECT count(*) FROM dfc_exec_chunk WHERE execution_id = %s", (execution_id,)
        ).fetchone()[0]
        assert chunks == 0


# ----------------------------------------------------------------------
# 3. 租约：单调 epoch + 不抢别人的租
# ----------------------------------------------------------------------
def test_lease_epoch_monotonic_and_held(api_db: str) -> None:
    async def scenario() -> tuple[int, int, bool]:
        db = Database(api_db, name="dfc-worker-lease", min_size=1, max_size=2)
        await db.open()
        try:
            first = WorkerSupervisor(db, api_db, node_id="rt-node-a", owner_instance_id="a:1", ports=PORTS)
            second = WorkerSupervisor(db, api_db, node_id="rt-node-b", owner_instance_id="b:1", ports=PORTS)
            epoch_a = await first.acquire_lease("lease-scope")
            held = False
            try:
                await second.acquire_lease("lease-scope")
            except LeaseHeld:
                held = True
            # 同一 owner 续租不涨 epoch
            again = await first.acquire_lease("lease-scope")
            assert again == epoch_a, "同一 owner 续租必须保持 epoch（§6.3 单调但不虚增）"
            await first.release_lease()
            epoch_b = await second.acquire_lease("lease-scope")
            await second.release_lease()
            return epoch_a, epoch_b, held
        finally:
            await db.close()

    epoch_a, epoch_b, held = support.run(lambda: scenario())
    assert epoch_a == 1
    assert held is True, "别人还在租期内时绝不许抢租"
    assert epoch_b == epoch_a + 1, "换 owner 必须递增 epoch（§6.3）"


# ----------------------------------------------------------------------
# 4. DB 不可用 → 背压超时
# ----------------------------------------------------------------------
class _DeadDB:
    """所有调用都报「连接不可用」的库替身：只用于验证背压边界，不参与业务断言。"""

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc
        self.calls = 0

    async def fetch_one(self, *_args: Any, **_kwargs: Any) -> Any:
        self.calls += 1
        raise self._exc

    async def fetch_value(self, *_args: Any, **_kwargs: Any) -> Any:
        self.calls += 1
        raise self._exc

    async def execute(self, *_args: Any, **_kwargs: Any) -> int:
        self.calls += 1
        raise self._exc


def test_backpressure_timeout_when_db_unavailable(api_db: str) -> None:
    """持续不可用超过 backend_seconds → BackpressureTimeout（§6.4，调用方据此停子进程记 lost）。"""
    dead = _DeadDB(psycopg.OperationalError("connection refused"))

    async def scenario() -> Any:
        supervisor = WorkerSupervisor(dead, api_db, node_id="rt-node-bp", backend_seconds=0.2, ports=PORTS)
        with pytest.raises(BackpressureTimeout):
            await supervisor.acquire_lease("bp-scope")
        return supervisor

    support.run(lambda: scenario())
    assert dead.calls >= 2, "背压必须真的重试过，而不是一次失败就放弃"


def test_transient_db_error_is_retried_then_succeeds() -> None:
    """短暂不可用要被背压重试吃掉：第三次成功即视为成功，不报错。"""
    exc = psycopg.OperationalError("temporary")

    class _FlakyDB:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_one(self, *_a: Any, **_kw: Any) -> Any:
            self.calls += 1
            if self.calls < 3:
                raise exc
            return {"epoch": 7}

    db = _FlakyDB()

    async def scenario() -> Any:
        supervisor = WorkerSupervisor(db, "postgresql://ignored", node_id="rt-node-flaky", backend_seconds=2.0, ports=PORTS)
        return await supervisor.acquire_lease("flaky-scope")

    assert support.run(lambda: scenario()) == 7
    assert db.calls == 3


# ----------------------------------------------------------------------
# 5. 子进程崩溃（无终帧）→ lost + recovery_reason
# ----------------------------------------------------------------------
def _crash_entry(conn: Any, plan: Any, dsn: str, *, worker: str = "", stage_payload: bool = False) -> None:
    """子进程替身：留个标记证明真的跑到了，然后不打招呼退出（模拟崩溃）。"""
    marker = os.environ.get("DFC_TEST_CRASH_MARKER")
    if marker:
        Path(marker).write_text(plan.step_id, encoding="utf-8")
    os._exit(3)


def test_child_crash_marks_step_lost(api_db: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _create_tables(api_db)
    marker = tmp_path / "crash.marker"
    monkeypatch.setenv("DFC_TEST_CRASH_MARKER", str(marker))
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    plan = _build_plan(execution_id, "s1", api_db)

    async def scenario() -> Any:
        db = Database(api_db, name="dfc-worker-crash", min_size=1, max_size=2)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, "s1")
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-node-crash", child_target=_crash_entry, ports=PORTS)
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            return outcome
        finally:
            await db.close()

    outcome = support.run(lambda: scenario())

    assert marker.exists(), "子进程替身必须真的被拉起并执行到 os._exit"
    assert marker.read_text(encoding="utf-8") == "s1"
    assert outcome.status == STEP_LOST
    assert outcome.fail_reason and "未提交终帧" in outcome.fail_reason
    assert outcome.child_exitcode == 3

    with psycopg.connect(api_db, autocommit=True) as conn:
        step = conn.execute(
            "SELECT status, fail_reason FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (execution_id, "s1"),
        ).fetchone()
        assert step[0] == "lost"
        assert step[1] and "未提交终帧" in step[1]
        rec = conn.execute(
            "SELECT recovery_reason, status FROM dfc_execution WHERE id = %s", (execution_id,)
        ).fetchone()
        assert rec[0] and "未提交终帧" in rec[0], "recovery_reason 必须写清为什么 lost"
        assert rec[1] == "lost"


# ----------------------------------------------------------------------
# 6. 执行收尾的状态判定
# ----------------------------------------------------------------------
def test_decide_status_matrix() -> None:
    assert decide_status({"total": 2, "done": 2, "active": 0}, "running") == "succeeded"
    assert decide_status({"total": 2, "done": 1, "active": 1}, "running") == "running"
    assert decide_status({"total": 2, "done": 1, "failed": 1, "active": 0}, "running") == "failed"
    assert decide_status({"total": 2, "done": 1, "lost": 1, "active": 0}, "running") == "lost"
    # A08：`cancelled` 只说明子进程在块边界退出了，**不是**停止的完成证明。
    # 没有证据时不许报 stopped，按未完成报 failed（设计 :2025/:2026、design-sync A08）。
    cancelled = {"total": 2, "done": 1, "cancelled": 1, "active": 0}
    assert decide_status(cancelled, "running") == "failed"
    # 证据不全（有未发布 PREPARED 块 / 边界只冻结了一部分 / 排空超时）同样只能报 failed
    assert (
        decide_status(cancelled, "running", evidence=StopEvidence(drained=True, prepared=1))
        == "failed"
    )
    assert (
        decide_status(
            cancelled,
            "running",
            evidence=StopEvidence(partitions=2, frozen=1, at_revision=1, drained=True),
        )
        == "failed"
    )
    # 排空窗口超时：`StopDrain` 超时后 `drained` 必然为 False（:2026 强制停止不宣称排空）
    assert (
        decide_status(cancelled, "running", evidence=StopEvidence(drained=False, timeout=True))
        == "failed"
    )
    # 两份证据都成立（边界全部冻结在本次 control_revision 上 + 排空完成 + 无未发布块）才报 stopped
    complete = StopEvidence(partitions=2, frozen=2, at_revision=2, prepared=0, drained=True)
    assert decide_status(cancelled, "running", evidence=complete) == "stopped"
    # 已经 stopped 的执行重算不得倒退（终态不倒退）
    assert decide_status(cancelled, "stopped") == "stopped"
    # 活跃 step 优先于任何失败判定：还在跑的执行不许提前终结
    assert decide_status({"total": 2, "done": 1, "failed": 1, "active": 1}, "running") == "running"
    assert decide_status({"total": 0, "active": 0}, "running") == "running"


def test_finalize_with_failed_step(api_db: str) -> None:
    """一个 failed step 的执行收尾后必须是 failed，且计数仍如实写库（§9.5）。"""
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"

    async def scenario() -> dict[str, Any]:
        db = Database(api_db, name="dfc-worker-fin", min_size=1, max_size=2)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, "s1", step_status="failed")
            await db.execute(
                "UPDATE dfc_exec_step SET rows = 10, blocks_in = 1, blocks_out = 0,"
                " fail_reason = '读不到源' WHERE execution_id = %s AND step_id = %s",
                (execution_id, "s1"),
            )
            summary = await finalize_execution(db, execution_id, ports=PORTS)
            again = await finalize_execution(db, execution_id, ports=PORTS)
            assert summary["status"] == again["status"] == "failed", "收尾必须幂等"
            return summary
        finally:
            await db.close()

    summary = support.run(lambda: scenario())
    assert summary["status"] == "failed"
    assert summary["steps_total"] == 1
    assert summary["steps_done"] == 0
    assert summary["blocks_done"] == 0
    assert summary["finalized"] is True

    with psycopg.connect(api_db, autocommit=True) as conn:
        row = conn.execute(
            "SELECT status, rows_total, steps_total, finalized_at FROM dfc_execution WHERE id = %s",
            (execution_id,),
        ).fetchone()
    assert row[0] == "failed"
    assert row[1] == 10
    assert row[2] == 1
    assert row[3] is not None


def test_no_active_child_cancel_is_ignored(api_db: str) -> None:
    """没有在跑的子进程时，停止意图返回 False（不许假装停成功了）。"""
    plan = _build_plan("exec-none", "s1", api_db)
    supervisor = WorkerSupervisor(_DeadDB(RuntimeError("unused")), api_db, node_id="rt-node-idle", ports=PORTS)
    assert support.run(lambda: supervisor.cancel_step(plan)) is False


def test_control_intent_stop_sends_stop_frame(api_db: str) -> None:
    """`dfc_execution.control_intent='stop'` 必须转成停止帧（§6.4）。

    此前 `control_intent` 只有写方（`stop_execution`）、没有读方，「停止」请求永远不生效。
    这里真连库写意图，再用真管道收帧，并确认第二个心跳周期不会重复发帧。
    """
    import multiprocessing as mp

    execution_id = f"exec-stop-{uuid.uuid4().hex[:8]}"

    async def _scenario() -> dict[str, Any] | None:
        db = Database(api_db, name="dfc-worker-stop", min_size=1, max_size=2)
        await db.open()
        ctx = mp.get_context("spawn")
        parent_conn, child_conn = ctx.Pipe(duplex=True)
        try:
            plan = _build_plan(execution_id, "s1", api_db)
            await _prepare_execution(db, execution_id, "s1")
            await db.execute(
                "UPDATE dfc_execution SET control_intent = 'stop' WHERE id = %s", (execution_id,)
            )
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-node-stop", ports=PORTS)
            supervisor._control_conn = parent_conn
            await supervisor._consume_control_intent(plan)
            await supervisor._consume_control_intent(plan)  # 只发一次
            assert child_conn.poll(2.0), "没有收到停止帧"
            frame = ipc.recv_frame(child_conn)
            assert not child_conn.poll(0.2), "停止帧被重复发送"
            return frame
        finally:
            parent_conn.close()
            child_conn.close()
            await db.close()

    frame = support.run(_scenario)
    assert frame is not None
    assert frame["type"] == ipc.FRAME_STOP
    assert frame["data"]["step_id"] == "s1"
    assert "control_intent=stop" in frame["data"]["reason"]


# ----------------------------------------------------------------------
# 7. IPC 帧（§8.12）
# ----------------------------------------------------------------------
def test_ipc_frame_envelope_and_size_limit() -> None:
    frame = ipc.make_frame(ipc.FRAME_PROGRESS, {"blocks_in": 2, "event_seq": 5})
    assert set(frame) == {"type", "id", "ts", "data"}
    assert frame["type"] == "progress"
    assert frame["data"] == {"blocks_in": 2, "event_seq": 5}
    assert len(frame["ts"]) == 19 and frame["ts"][4] == "-" and frame["ts"][13] == ":"  # %Y-%m-%d %H:%M:%S

    raw = ipc.encode_frame(frame)
    assert isinstance(raw, bytes)
    assert ipc.decode_frame(raw)["data"] == {"blocks_in": 2, "event_seq": 5}

    huge = ipc.make_frame(ipc.FRAME_PROGRESS, {"blob": "x" * (ipc.MAX_FRAME_BYTES + 1)})
    with pytest.raises(ipc.FrameError):
        ipc.encode_frame(huge)

    with pytest.raises(ipc.FrameError):
        ipc.decode_frame(b"[1, 2, 3]")  # 帧必须是 JSON 对象
    with pytest.raises(ipc.FrameError):
        ipc.decode_frame(b'{"id": ""}')  # 缺 type


# ----------------------------------------------------------------------
# 8. §2.2 / 附录 D.1 / §3.6.3：step 子进程不连 PG，持久化经父进程 IPC 代执行
# ----------------------------------------------------------------------
CHILD_APP_NAME = "dfc-worker-step"


def _application_names(dsn: str) -> list[str]:
    """父进程侧看 `pg_stat_activity`：当前库上所有连接的 `application_name`。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT application_name FROM pg_stat_activity WHERE datname = current_database()"
        ).fetchall()
    return [str(row[0] or "") for row in rows]


def test_child_process_has_no_pg_connection(api_db: str) -> None:
    """子进程里不许有 PG 连接（旧实现的 `Database(dsn, name="dfc-worker-step")` 必须消失）。

    证据取在**子进程活着、正在块循环中间**的时刻：每收到一帧 progress（父进程处理该帧时
    子进程一定还在跑）就从父进程侧采样一次 `pg_stat_activity`。判据三条：
    - 父进程自己的连接名必须在采样里出现（证明采样确实看到了本库的连接，不是空查询）；
    - 旧实现的 `dfc-worker-step` 一次都不许出现；
    - 同一轮里块摘要/日志/副作用收据都真的落库了（证明「不连 PG」不是靠不干活换来的）。
    """
    parent_app = "dfc-worker-pgfree"
    _create_tables(api_db)
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "s1"
    plan = _build_plan(execution_id, step_id, api_db)

    async def scenario() -> tuple[Any, list[list[str]]]:
        db = Database(api_db, name=parent_app, min_size=1, max_size=4)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, step_id)
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-node-pgfree", ports=PORTS)
            samples: list[list[str]] = []
            original = supervisor._on_progress

            async def spy(plan_: Any, outcome_: Any, data_: dict[str, Any]) -> None:
                # 同步查询放在这里：此刻子进程正在跑（它刚发完这一帧，正等父进程的下一个指令）
                samples.append(_application_names(api_db))
                await original(plan_, outcome_, data_)

            supervisor._on_progress = spy  # type: ignore[method-assign]
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            return outcome, samples
        finally:
            await db.close()

    outcome, samples = support.run(lambda: scenario())

    assert outcome.status == STEP_SUCCEEDED, f"{outcome.fail_kind}: {outcome.fail_reason}"
    assert outcome.rows == ROW_COUNT
    assert samples, "必须至少有一帧 progress 才谈得上「子进程运行期采样」"

    seen = {name for snapshot in samples for name in snapshot}
    assert parent_app in seen, f"采样里没有父进程自己的连接（{sorted(seen)}），采样不可信"
    assert CHILD_APP_NAME not in seen, f"子进程仍然开了 PG 连接：{sorted(seen)}"

    # 落库证据：块摘要、执行日志、目标表行数都得真的写进去了
    with psycopg.connect(api_db, autocommit=True) as conn:
        chunks = conn.execute(
            "SELECT count(*) FROM dfc_exec_chunk WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchone()[0]
        logs = conn.execute(
            "SELECT count(*) FROM dfc_exec_log WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchone()[0]
        effects = conn.execute(
            "SELECT count(*) FROM dfc_sink_effect WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        ).fetchone()[0]
    assert chunks >= 1, "块摘要必须经父进程落库"
    assert logs >= 1, "执行日志必须经父进程落库"
    assert effects >= 1, "副作用收据必须经父进程落库"
    assert _count(api_db, DST_TABLE) == ROW_COUNT


def test_child_module_has_no_pg_driver() -> None:
    """静态守卫：子进程入口与远端门面都不许直接碰 PG 驱动/连接池。

    spawn 会 import 测试模块本身（它顶层 `from dfc.store.pg import Database`），所以不能靠
    子进程的 `sys.modules` 判断；这里直接看源码，防止「子进程不连 PG」被悄悄改回去。
    """
    root = Path(__file__).resolve().parents[2]
    child_src = (root / "dfc" / "runtime" / "worker" / "child.py").read_text(encoding="utf-8")
    store_src = (root / "dfc" / "runtime" / "step" / "remote_store.py").read_text(encoding="utf-8")

    for forbidden in ("dfc.store.pg", "Database(", CHILD_APP_NAME):
        assert forbidden not in child_src, f"子进程入口不许出现 {forbidden!r}"
    for forbidden in ("dfc.store.pg", "Database(", "psycopg"):
        assert forbidden not in store_src, f"远端门面不许出现 {forbidden!r}"

    # 正向：子进程入口必须真的用远端门面
    assert "remote_store" in child_src and "RemoteStore" in child_src

def test_transform_payload_staged_as_bytes(api_db: str) -> None:
    """`stage_payload=True` 时 `dfc_transform_chunk.payload` 必须落**真字节**（bytea）。

    回归的既有缺陷：`dfc/runtime/step/runner.py` 原先把 `payload_bytes(out.rows)`（一个
    int 长度）当 payload 传进 SQL，真跑必炸
    `DatatypeMismatch: column "payload" is of type bytea but expression is of type integer`。
    默认 `stage_payload=False` 掩盖了它，导致 prepare/publish 半步从未被真跑过。

    这里除了「不炸」，还要证明落库内容自洽：`len(payload) == payload_bytes` 且
    `sha256(payload) == payload_sha256`，否则 `payload_sha256` 校验不了落库内容。
    另外落库字节必须是 MessagePack 信封（dfc-msgpack-rows-v1，块编码统一，架构 §1234），并且能用块编码版本
    `ENCODING_VERSION` 解回原值——否则暂存副本只是一团不可用的二进制。
    """
    _create_tables(api_db)
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "s1"
    plan = _build_plan(execution_id, step_id, api_db)

    async def scenario() -> Any:
        db = Database(api_db, name="dfc-worker-stage", min_size=1, max_size=4)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, step_id)
            supervisor = WorkerSupervisor(
                db, api_db, node_id="rt-node-stage", stage_payload=True, ports=PORTS
            )
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            return outcome
        finally:
            await db.close()

    try:
        outcome = support.run(lambda: scenario())
    finally:
        # 子进程把 payload 暂存在 DATA_DIR/spool/<execution_id>/ 下，跑完不留垃圾
        from dfc import config

        shutil.rmtree(config.DATA_DIR / "spool" / execution_id, ignore_errors=True)

    assert outcome.status == STEP_SUCCEEDED, f"{outcome.fail_kind}: {outcome.fail_reason}"
    assert outcome.rows == ROW_COUNT

    with psycopg.connect(api_db, autocommit=True) as conn:
        staged = conn.execute(
            "SELECT output_chunk_id, payload, payload_sha256, payload_bytes, row_count"
            " FROM dfc_transform_chunk WHERE execution_id = %s AND step_id = %s"
            " ORDER BY output_index",
            (execution_id, step_id),
        ).fetchall()

    assert staged, "stage_payload=True 必须有 transform 暂存行"
    total_rows = 0
    decoded_ids: list[int] = []
    for chunk_id, payload, digest, declared_bytes, row_count in staged:
        assert isinstance(payload, (bytes, bytearray, memoryview)), (
            f"{chunk_id} 的 payload 不是字节而是 {type(payload).__name__}"
        )
        blob = bytes(payload)
        assert len(blob) == declared_bytes, f"{chunk_id} 字节数对不上"
        assert hashlib.sha256(blob).hexdigest() == digest, f"{chunk_id} 摘要对不上落库字节"
        # 统一块编码：MessagePack 信封三元数组
        # [dfc-msgpack-rows-v1, schema_hash(bin 32), rows]（§6.3.3 唯一格式）——
        # 头是 fixarray(3)=0x93 + fixstr(19)=0xb3 + bin32=0xc4 0x20，共 23 字节；
        # 既不是 pickle（首字节 0x80）也不是 JSON 行数组文本
        assert blob[:2] == b"\x93\xb3" and blob[:1] != b"\x80", (
            f"{chunk_id} 的 payload 应是 MessagePack 信封 {ENCODING_VERSION!r}，"
            f"实际前 2 字节 {blob[:2]!r}"
        )
        assert blob[23:55] == SCHEMA.schema_hash_bytes, (
            f"{chunk_id} 的信封必须绑定冻结行 schema 的摘要（§6.3.3），"
            f"实际 {blob[23:55]!r}"
        )
        decoded = decode_payload(blob, ENCODING_VERSION, SCHEMA)
        assert isinstance(decoded, list), f"{chunk_id} 解码后应是行数组，实际 {type(decoded).__name__}"
        assert len(decoded) == row_count, f"{chunk_id} 解码行数 {len(decoded)} != row_count {row_count}"
        for row in decoded:
            assert isinstance(row, dict), f"{chunk_id} 的行应是映射（保留列名与键类型）"
            assert list(row) == ["id", "name", "amount"], f"{chunk_id} 列序/列名被改动：{list(row)}"
            # §C.4：numeric(12,2) 的 Decimal 落成规范十进制串，不变成 float
            assert isinstance(row["id"], int) and not isinstance(row["id"], bool)
            assert isinstance(row["name"], str)
            assert isinstance(row["amount"], str), f"amount 应编码为十进制串，实际 {type(row['amount']).__name__}"
            assert row["name"] == f"row-{row['id']}"
            assert row["amount"] == f"{row['id'] % 1000}.00"
            decoded_ids.append(row["id"])
        total_rows += row_count
    assert total_rows == ROW_COUNT, f"暂存行数合计 {total_rows} != {ROW_COUNT}"
    # 逐块解码拼回来必须是完整、不重不漏的源行（块切分与真字节序列化没丢行）
    assert sorted(decoded_ids) == list(range(1, ROW_COUNT + 1)), "解码回来的行集与源表不一致"
