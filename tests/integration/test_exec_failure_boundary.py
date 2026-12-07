"""W-FAILURE-BOUNDARY（`docs/design/测试与验收.md:240`）：打穿一条真实失败边界。

判据原文：「模拟 PG COMMIT 丢响应、sink timeout/reset/Broken pipe、NATS PubAck 丢失，
按各权威账对账，未知不盲重放/前移 checkpoint/ACK。……不形成无限重启」。

本轮打穿的一条：**派工阶段的资源输入准备异常**。注入点是派工链路自身的
`dfc/runtime/worker/dispatch.py::_register_resource_inputs`（`:568-596`）——它逐个 pointer 调
`dfc/services/exec/resource_update.py::register_lease_input`，`except Exception` 后折成
`_failure_reason`（`:546`），非空即 `fail_step_plan(reason="资源输入准备失败：…")` 并归还槽位
（`:525-543`）。这里是「租约已落库、但步骤根本不能交给子进程」的分界点：
租约与槽位是已经写下去的权威账，失败必须把账收平，不能留 `leased` 悬空。

注入方式：monkeypatch `resource_update.register_lease_input` 抛一个**已注册**的
`ApiError`（`resource.refresh_failed`）。不改产品代码、不动库数据造不一致，直接打在
内部调用上——这是实现自己就有的 `except Exception` 边界。

断言的四件事（对应判据里的「按各权威账对账」「不形成无限重启」）：

1. **不派发**：这一步不进返回给子进程的 pointer 列表（子进程不会拿到它）；
2. **步骤账收平**：`dfc_exec_step` 终态 `failed`、原因前缀 + 注入的已注册错误码、
   `finished_at` 非空、`owner_instance_id`/`lease_expire` 清空（子进程再也拿不到）；
3. **槽位账收平**：`dfc_node.running` 归零，不是「涨上去等 120s 租约过期」；
4. **执行账收平**：`finalize_ready_executions` 把执行收成终态 `failed` + `finalized_at`
   非空，且库里**没有**任何 `leased`/`running` 步骤残留。

同时钉住审计这一环（D-229 已补钩子）：判据要求「审计有记录」，实现方在
`dfc/runtime/worker/dispatch.py::fail_step_plan`（判终态同一事务内）与
`dfc/runtime/worker/finalize.py::finalize_execution`（失败收尾同一事务内）各补了一条
系统审计。本用例按 ① step 级 `target_kind='exec_step'`、`target_id='<execution>/<step>'`
② execution 级 `target_kind='execution'`、`target_id='<execution>'`
两条账分别断言，并反证审计摘要不含绝对路径 / 载荷（D-229 之前这里断言的是 `== 0`）。
"""

from __future__ import annotations

from rt_ports import PORTS

import asyncio
import json
import uuid
from types import SimpleNamespace

import psycopg
import pytest

import support

from dfc.common import errors, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.connectors.base import ConnError, WriteStats
from dfc.runtime.step import runner
from dfc.runtime.step.plan import ChunkLimits, StepPlan
from dfc.runtime.step.plan import ChunkLimits, SinkPlan, StepPlan
from dfc.runtime.worker import dispatch, finalize, supervisor
from dfc.services.auth import audit as audit_service
from dfc.services.auth import audit as audit_service
from dfc.services.exec import resource_update
from dfc.services.node import heartbeat
from dfc.store.pg import Database

EXECUTION_ID = "exec-failure-boundary-1"
STEP_ID = "s1"
NODE_ID = "node-failure-boundary-1"

#: 注入的错误码必须是**已经在 `dfc/common/errors.py` 注册过**的：判据要求错误可归因，
#: 而 `_failure_reason` 只做 `getattr(exc, "err")` 折叠，不新造码。
INJECTED_CODE = "resource.refresh_failed"
INJECTED_MESSAGE = "注入的失败：派工阶段读不到冻结版本"

#: 与 `dfc/runtime/worker/dispatch.py::fail_step_plan` 调用点的前缀一致。
REASON_PREFIX = "资源输入准备失败："


async def _scenario(dsn: str, body):
    db = Database(dsn, name="dfc-test-failure-boundary", min_size=1, max_size=2)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


def _run(dsn: str, body) -> None:
    support.run(lambda: _scenario(dsn, body))


async def _seed_execution(db: Database, execution_id: str) -> None:
    """造一条正在跑的执行（列集与既有派工测试一致）。"""
    owner = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert owner, "引导超管必须存在（api_db 已 bootstrap）"
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total,"
        " created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_failure_boundary",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            1,
            0,
            0,
            0,
            1,
            "alice",
            "alice",
            "ready",
            "ws_test",
        ),
    )


async def _seed_step(db: Database, execution_id: str, step_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, 'pending', 0, 0)",
        (execution_id, step_id, f"节点 {step_id}"),
    )


async def _seed_lease_node(db: Database, node_id: str, *, slot: int = 8) -> None:
    """造一个可授租的在线节点（架构 `:3696`「无快照不可授租」）。"""
    await db.execute(
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_at, heartbeat_policy, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', %s, 0, 1, %s, %s, %s::jsonb, '/opt/dfc/nats', %s, %s)",
        (
            node_id,
            node_id,
            "10.45.1.1",
            slot,
            timeutil.utcnow(),
            timeutil.utcnow(),
            json.dumps(
                heartbeat.build_policy(
                    revision=1,
                    node_period_seconds=60,
                    task_period_seconds=30,
                    missing_times=3,
                )
            ),
            "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
            "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
        ),
    )


def test_dispatch_input_failure_finalizes_step_slot_and_execution(api_db, monkeypatch) -> None:
    assert INJECTED_CODE in errors.ERR_SPEC, "注入码必须已在 errors.ERR_SPEC 注册"

    attempted: list[tuple[str, str]] = []

    async def _boom(_db, *, execution_id, step_id, **_kwargs):
        attempted.append((execution_id, step_id))
        raise ApiError(INJECTED_CODE, INJECTED_MESSAGE)

    monkeypatch.setattr(resource_update, "register_lease_input", _boom)

    async def body(db: Database) -> None:
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _seed_lease_node(db, NODE_ID)

        pointers = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)

        # ① 失败来自注入的这一层：内部调用确实被调过一次，且没有再试第二次（不无限重试）
        assert attempted == [(EXECUTION_ID, STEP_ID)]
        # ② 不派发：子进程拿不到这条 pointer
        assert [p.step_id for p in pointers] == []

        step = await db.fetch_one(
            "SELECT status, fail_reason, finished_at, owner_instance_id, lease_expire"
            "  FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (EXECUTION_ID, STEP_ID),
        )
        # ③ 步骤账收平
        assert step["status"] == "failed"
        assert step["fail_reason"].startswith(f"{REASON_PREFIX}{INJECTED_CODE}: ")
        assert INJECTED_MESSAGE in step["fail_reason"]
        assert step["finished_at"] is not None
        assert step["owner_instance_id"] is None
        assert step["lease_expire"] is None

        # ④ 槽位账收平：不是「占着等租约过期」
        node = await db.fetch_one("SELECT running FROM dfc_node WHERE id = %s", (NODE_ID,))
        assert node["running"] == 0

        # ⑤ 执行账收平：收尾把执行打成终态，且不留任何在途步骤
        await dispatch.finalize_ready_executions(db, ports=PORTS)
        execution = await db.fetch_one(
            "SELECT status, finalized_at FROM dfc_execution WHERE id = %s", (EXECUTION_ID,)
        )
        assert execution["status"] == finalize.EXEC_FAILED
        assert execution["status"] in finalize.EXEC_TERMINAL_STATUSES
        assert execution["finalized_at"] is not None

        in_flight = await db.fetch_value(
            "SELECT count(*) FROM dfc_exec_step WHERE execution_id = %s"
            " AND status IN ('leased', 'running')",
            (EXECUTION_ID,),
        )
        assert in_flight == 0
        pending = await db.fetch_value(
            "SELECT count(*) FROM dfc_exec_step WHERE execution_id = %s AND status = 'pending'",
            (EXECUTION_ID,),
        )
        assert pending == 0

        # ⑥ 审计：判据要求「审计有记录」。D-229 补了两处钩子，两条账分开断言——
        #    注意 step 级 target_id 是 `<execution>/<step>`，与 execution 级 target_id
        #    不同值，用同一个 WHERE target_id = EXECUTION_ID 的计数只会命中后者。
        rows = await db.fetch_all(
            "SELECT action, target_kind, target_id, result, masked_summary"
            "  FROM dfc_audit WHERE target_id IN (%s, %s) ORDER BY id",
            (EXECUTION_ID, f"{EXECUTION_ID}/{STEP_ID}"),
        )
        assert len(rows) == 2, rows

        step_row = next(row for row in rows if row["target_kind"] == "exec_step")
        assert step_row["target_id"] == f"{EXECUTION_ID}/{STEP_ID}"
        assert step_row["action"] == "步骤派工失败"
        assert step_row["result"] == audit_service.RESULT_ERROR
        step_summary = step_row["masked_summary"] or ""
        assert INJECTED_CODE in step_summary
        # 摘要只放「码: 脱敏文案」，不得出现绝对路径、计划体、载荷或凭据。
        assert "/opt/dfc" not in step_summary
        assert "AAAA" not in step_summary

        exec_row = next(row for row in rows if row["target_kind"] == "execution")
        assert exec_row["target_id"] == EXECUTION_ID
        assert exec_row["action"] == "执行失败"
        assert exec_row["result"] == audit_service.RESULT_ERROR
        exec_summary = exec_row["masked_summary"] or ""
        assert "steps_failed=1" in exec_summary
        assert "/opt/dfc" not in exec_summary

    _run(api_db, body)


UPDATE_ID = "upd-failure-boundary-1"


async def _seed_update(
    db: Database, execution_id: str, update_id: str, *, state: str = "accepted"
) -> None:
    """造一条待推进的资源更新请求（`accepted` 是 `advance_updates` 的第一类输入）。"""
    owner = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert owner, "引导超管必须存在（api_db 已 bootstrap）"
    await db.execute(
        "INSERT INTO dfc_resource_update (id, execution_id, state, request_sha256,"
        " idempotency_key, expected_control_revision, revision, requested_by, requested_at)"
        " VALUES (%s, %s, %s, %s, %s, 1, 1, %s, %s)",
        (
            update_id,
            execution_id,
            state,
            "f" * 64,
            str(uuid.uuid4()),
            owner,
            timeutil.utcnow(),
        ),
    )


def test_commit_unknown_marks_side_effect_unknown(api_db, monkeypatch) -> None:
    """PG COMMIT 丢响应：只标注「副作用未知」，绝不把可能已提交的推进当失败回滚。"""

    async def _lost_commit(*_args, **_kwargs):
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    # 注入点在「推进」的第一跳（accepted → preparing 的落库），异常类型是 psycopg 的连接级
    # 异常——`_is_unknown_commit` 只认这一类，业务异常不算（下一条用例反向钉住）。
    monkeypatch.setattr(resource_update, "mark_preparing", _lost_commit)

    async def body(db: Database) -> None:
        await _seed_execution(db, EXECUTION_ID)
        await _seed_update(db, EXECUTION_ID, UPDATE_ID)

        stats = await resource_update.advance_updates(db)

        # ① 记一次「未知」，同时仍算一次错误（这条确实没推进成功）
        assert stats["unknown"] == 1
        assert stats["errors"] == 1
        assert stats["preparing"] == 0

        # ② 状态不动：未知 ≠ 失败。请求留在 accepted 等对账，绝不自行回滚或重放
        row = await db.fetch_one(
            "SELECT state, error_code, reason, revision FROM dfc_resource_update WHERE id = %s",
            (UPDATE_ID,),
        )
        assert row["state"] == "accepted"
        assert row["error_code"] == "resource_update.side_effect_unknown"
        assert row["reason"].startswith("本次推进在提交时连接中断")
        assert "不要重复提交" in row["reason"]
        assert row["revision"] == 2

    _run(api_db, body)


def test_commit_unknown_marking_is_idempotent(api_db, monkeypatch) -> None:
    """同一条请求被反复扫到，只标注一次：revision 不重复累加，原因不被覆盖。"""

    async def _lost_commit(*_args, **_kwargs):
        raise psycopg.OperationalError("connection reset by peer")

    monkeypatch.setattr(resource_update, "mark_preparing", _lost_commit)

    async def body(db: Database) -> None:
        await _seed_execution(db, EXECUTION_ID)
        await _seed_update(db, EXECUTION_ID, UPDATE_ID)

        first = await resource_update.advance_updates(db)
        second = await resource_update.advance_updates(db)

        assert first["unknown"] == 1
        assert second["unknown"] == 0
        assert second["errors"] == 1

        row = await db.fetch_one(
            "SELECT error_code, reason, revision FROM dfc_resource_update WHERE id = %s",
            (UPDATE_ID,),
        )
        assert row["error_code"] == "resource_update.side_effect_unknown"
        assert row["revision"] == 2
        assert row["reason"].startswith("本次推进在提交时连接中断")

    _run(api_db, body)


def test_business_error_is_not_marked_unknown(api_db, monkeypatch) -> None:
    """业务冲突不是「结果未知」：只计错误，不写 side_effect_unknown（否则对账会被误触发）。"""

    async def _conflict(*_args, **_kwargs):
        raise ApiError("resource_update.state_conflict", "注入的业务冲突：状态已经变了")

    monkeypatch.setattr(resource_update, "mark_preparing", _conflict)

    async def body(db: Database) -> None:
        await _seed_execution(db, EXECUTION_ID)
        await _seed_update(db, EXECUTION_ID, UPDATE_ID)

        stats = await resource_update.advance_updates(db)

        assert stats["errors"] == 1
        assert stats["unknown"] == 0

        row = await db.fetch_one(
            "SELECT state, error_code, revision FROM dfc_resource_update WHERE id = %s",
            (UPDATE_ID,),
        )
        assert row["state"] == "accepted"
        assert row["error_code"] is None
        assert row["revision"] == 1

    _run(api_db, body)


def _sink_plan() -> SinkPlan:
    return SinkPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        write_spec={"schema": "dwd", "table": "dwd_orders"},
    )


def test_sink_write_timeout_fails_step_without_retry(monkeypatch) -> None:
    """sink 写挂住：超时判本步失败且**结果未知**（`unknown`，不可重试），并放弃那条 sink 线程。

    R18：超时不等于没写 —— 那条线程可能已经在目标端提交了这批行，所以错误类型从可重试的
    `network` 改成不可重试的 `unknown`，账本显式停在 BLOCKED_UNKNOWN（设计 A.1.5.4），
    外层不得再重放同一块。
    """
    monkeypatch.setattr(runner, "SINK_WRITE_TIMEOUT_SECONDS", 0.05)

    recorded: list[dict] = []

    async def _record(db, **kwargs):  # noqa: ANN001, ANN003
        recorded.append(kwargs)

    monkeypatch.setattr(runner.store, "record_sink_effect", _record)

    class _HangingWorker:
        def __init__(self) -> None:
            self.calls = 0

        async def call(self, fn, *args, **kwargs):
            self.calls += 1
            await asyncio.sleep(30)
            return fn(*args, **kwargs)

    class _Sink:
        def write_chunks(self, spec, chunks):
            raise AssertionError("目标端挂住时不会走到这里")

    plan = StepPlan(execution_id=EXECUTION_ID, step_id=STEP_ID, sink=_sink_plan())
    runner_obj = runner.StepRunner(None, plan)
    worker = _HangingWorker()

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner_obj._write_sink(
                worker, _Sink(), SimpleNamespace(chunk_id="c1", row_count=1), ChunkLimits()
            )
        assert caught.value.kind == "unknown"
        assert caught.value.retryable is False
        assert "写目标超时" in caught.value.message
        # 账本留一条「结果未知」，而不是什么都不记（否则事后无法按幂等键对账）
        assert len(recorded) == 1
        assert recorded[0]["state"] == runner.store.EFFECT_BLOCKED_UNKNOWN
        assert ("__single__", "c1") in runner_obj._unknown_effects
        # 已经等到超时，不再重试：写入只被调过一次
        assert worker.calls == 1
        # 线程可能还卡在写里，收尾不能再对它做 close（会跟着一起挂）
        assert runner_obj._sink_abandoned is True

    support.run(body)


def test_sink_write_succeeds_within_timeout(monkeypatch) -> None:
    """反向支路：正常写在预算内完成时照常返回耗时，超时防线不能把成功判死。"""
    monkeypatch.setattr(runner, "SINK_WRITE_TIMEOUT_SECONDS", 5.0)

    class _Worker:
        async def call(self, fn, *args, **kwargs):
            return fn(*args, **kwargs)

    class _Sink:
        def __init__(self) -> None:
            self.calls: list[tuple[object, int]] = []

        def write_chunks(self, spec, chunks):
            self.calls.append((spec, len(chunks)))
            return WriteStats(rows_written=1, batches=1, ms=3)

    sink = _Sink()
    plan = StepPlan(execution_id=EXECUTION_ID, step_id=STEP_ID, sink=_sink_plan())
    runner_obj = runner.StepRunner(None, plan)

    async def body() -> None:
        elapsed = await runner_obj._write_sink(
            _Worker(), sink, SimpleNamespace(chunk_id="c1", row_count=1), ChunkLimits()
        )
        assert isinstance(elapsed, int) and elapsed >= 0
        assert len(sink.calls) == 1
        spec, count = sink.calls[0]
        assert spec.table == "dwd_orders"
        assert count == 1
        assert runner_obj._sink_abandoned is False

    support.run(body)


async def _commit_failed_terminal(db: Database, *, reason: str):
    """把一条 step 以 failed 终态提交（不起子进程：spawn 在沙箱下会被拒）。"""
    await _seed_execution(db, EXECUTION_ID)
    await _seed_step(db, EXECUTION_ID, STEP_ID)
    await _seed_lease_node(db, NODE_ID)
    await db.execute("UPDATE dfc_node SET running = 1 WHERE id = %s", (NODE_ID,))

    sup = supervisor.WorkerSupervisor(db, "postgresql://unused/dfc", node_id=NODE_ID, ports=PORTS)
    plan = StepPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        name="s1",
        epoch=0,
        attempt=1,
        trace_id="a" * 32,
        worker=NODE_ID,
    )
    outcome = supervisor.StepOutcome(
        execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=0, status=supervisor.STEP_FAILED
    )
    await sup._commit_terminal(
        plan, outcome, supervisor.STEP_FAILED, fail_kind="network", fail_reason=reason
    )
    return outcome


def test_failed_step_writes_error_audit(api_db) -> None:
    """D-229：步骤判 failed 必须留一条 error 审计，且摘要里没有载荷/主机/路径。"""
    reason = "db.local:5432 连接被拒；payload={'orders': 1}；key=/opt/dfc/secret.key"

    async def body(db: Database) -> None:
        outcome = await _commit_failed_terminal(db, reason=reason)
        assert outcome.persisted is True

        step = await db.fetch_one(
            "SELECT status, fail_reason FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (EXECUTION_ID, STEP_ID),
        )
        assert step["status"] == supervisor.STEP_FAILED
        # fail_reason 仍然保留业务原文（运维排查要看全的），脱敏只发生在审计里
        assert step["fail_reason"] == reason

        rows = await db.fetch_all(
            "SELECT action, target_kind, target_id, result, masked_summary"
            "  FROM dfc_audit WHERE target_id = %s",
            (STEP_ID,),
        )
        assert len(rows) == 1, f"失败步骤应恰好 1 条审计，实际 {len(rows)}"
        row = rows[0]
        assert row["action"] == supervisor.FAILED_AUDIT_ACTION == "执行步骤失败"
        assert row["target_kind"] == "step"
        assert row["result"] == audit_service.RESULT_ERROR
        summary = row["masked_summary"] or ""
        assert "status=failed" in summary
        assert "fail_kind=network" in summary
        assert len(summary) <= supervisor.FAILED_AUDIT_SUMMARY_MAX
        for leaked in ("db.local", "payload", "orders", "/opt/dfc", "secret", "5432"):
            assert leaked not in summary, f"审计摘要泄露了 {leaked!r}：{summary}"

        # 槽位照常归还：审计不改变收尾行为
        node = await db.fetch_one("SELECT running FROM dfc_node WHERE id = %s", (NODE_ID,))
        assert node["running"] == 0

    _run(api_db, body)


def test_failed_step_survives_audit_failure(api_db, monkeypatch, caplog) -> None:
    """审计写不进去也不许回滚步骤状态（否则「失败查不到」又回来了）。"""
    caplog.set_level("ERROR")

    async def _boom(*_args, **_kwargs):
        raise RuntimeError("注入的审计故障")

    # 端口化后审计已从 `supervisor.audit_service`（服务直连）搬到 `ports.audit`，
    # 构造 supervisor 时传的就是同一个 PORTS 实例，故在 PORTS.audit 上注入故障。
    monkeypatch.setattr(PORTS.audit, "record", _boom)

    async def body(db: Database) -> None:
        outcome = await _commit_failed_terminal(db, reason="写目标超时（60 秒），本步判失败")
        assert outcome.persisted is True

        step = await db.fetch_one(
            "SELECT status FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (EXECUTION_ID, STEP_ID),
        )
        assert step["status"] == supervisor.STEP_FAILED, "审计失败不能把步骤状态一起回滚"
        count = await db.fetch_value("SELECT count(*) FROM dfc_audit WHERE target_id = %s", (STEP_ID,))
        assert count == 0
        node = await db.fetch_one("SELECT running FROM dfc_node WHERE id = %s", (NODE_ID,))
        assert node["running"] == 0

    _run(api_db, body)
    assert any("写步骤失败审计失败" in (rec.getMessage() or "") for rec in caplog.records)
