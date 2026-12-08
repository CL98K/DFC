"""B4 第二批 · R14：父进程的 store RPC 与心跳必须同时核「当前 owner/epoch/lease」（§6.2.3、§6.3）。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:263`）：

> `supervisor.py:878,916` store RPC 只核 scope ID，不核 owner/epoch/lease；`dispatch.py:509`
> 回收 lost 不增 epoch，`supervisor.py:1334` 终态只核 epoch。

三条断言对应三件事：

1. 心跳 `_heartbeat` 的 `UPDATE dfc_exec_step … WHERE epoch = %s` **要看 rowcount**：
   step 代次被重派推进后，旧父进程的心跳不能"成功"，必须抛 `StaleEpoch` 且不改行；
2. `_run_store_op` 在执行 `store.*` 的**副作用之前**核 `epoch + owner_instance_id`，
   旧代次/换主的计划一律 `StaleEpoch`，副作用函数一次都不许被调用；
3. `dispatch.reclaim_expired_steps` 判 `lost` 时**当场推进 `epoch`**，让旧子进程的写
   从回收那一刻起就作废（重派还会再 +1，单调跳号无害）。

为什么必须用真库：三条都落在条件 UPDATE 的 `rowcount` 与 `RETURNING t.epoch` 上，假对象
测不到「心跳有没有真的改到行」「回收后库里的 epoch 是多少」。这里复刻最小造数 helper，
不跨目录 import（单独跑本文件时 `tests/integration` 不在 `sys.path` 上）。
"""

from __future__ import annotations

from rt_ports import PORTS

import time
import zlib

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.common import timeutil
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import dispatch, supervisor
from dfc.store.pg import Database

EXECUTION_ID = "exec-b4b-fence-1"
STEP_ID = "s1"
NODE_ID = "node-b4b-fence-1"

_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


def _ip(seed: str) -> str:
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


def _run(dsn: str, body):
    async def wrapper():
        db = Database(dsn, name="dfc-test-b4b-fence", min_size=1, max_size=2)
        await db.open()
        try:
            return await body(db, dsn)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


async def _admin_id(db: Database) -> str:
    row = await db.fetch_one("SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,))
    assert row is not None, "引导超管必须存在（api_db 已 bootstrap）"
    return str(row["id"])


async def _seed_execution(db: Database, execution_id: str) -> None:
    owner = await _admin_id(db)
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, blocks_total, blocks_done, rows_total, steps_done,"
        " steps_total, created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, 'running', 'manual', %s, %s, 1, 0, 0, 0, 1, %s,"
        " 'alice', 'ready', 'ws_test')",
        (
            execution_id,
            "flow-b4b-fence",
            "v1",
            f"run-{execution_id}",
            "t" * 32,
            timeutil.utcnow(),
            owner,
        ),
    )


async def _seed_step(db: Database, execution_id: str, step_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, 'pending', 0, 0)",
        (execution_id, step_id, step_id),
    )


async def _node(db: Database, node_id: str, *, quota: int = 8) -> None:
    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_policy, install_dir, os_username_cipher,"
        " os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', %s, 0, 1, now(), %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点-{node_id}", _ip(node_id), quota, Jsonb(_POLICY)),
    )


async def _step_row(db: Database, execution_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT status, epoch, attempt, owner_instance_id, lease_expire, rev"
        " FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, "步骤行必须存在"
    return dict(row)


async def _lease(db: Database) -> dispatch.StepPointer:
    steps = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
    assert len(steps) == 1, steps
    return steps[0]


def _supervisor(db: Database, dsn: str, **kwargs) -> supervisor.WorkerSupervisor:
    return supervisor.WorkerSupervisor(
        db,
        dsn,
        node_id=NODE_ID,
        owner_instance_id=NODE_ID,
        heartbeat_seconds=1.0,
        ports=PORTS,
        **kwargs,
    )


async def _renew_ok(self) -> bool:
    """只替掉「角色租约续租」这一步：本测试关心的是 step 代次围栏，不关心 role lease。"""
    return True


# ----------------------------------------------------------------------
# ① 心跳必须看 rowcount：旧代次不能"续活"
# ----------------------------------------------------------------------
def test_heartbeat_is_fenced_when_the_step_epoch_was_advanced(api_db: str, monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        pointer = await _lease(db)
        assert (pointer.epoch, pointer.attempt) == (1, 1)
        plan = StepPlan(
            execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=pointer.epoch, attempt=pointer.attempt
        )
        sup = _supervisor(db, dsn)
        monkeypatch.setattr(supervisor.WorkerSupervisor, "renew_lease", _renew_ok)

        await sup._heartbeat(plan)
        first = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert first["lease_expire"] is not None, "本代心跳必须真的刷到 lease_expire"

        # 重派推进代次：旧父进程手里的 plan.epoch 已经作废
        await db.execute(
            "UPDATE dfc_exec_step SET epoch = epoch + 1 WHERE execution_id = %s AND step_id = %s",
            (EXECUTION_ID, STEP_ID),
        )
        before = await _step_row(db, EXECUTION_ID, STEP_ID)

        with pytest.raises(supervisor.StaleEpoch):
            await sup._heartbeat(plan)

        after = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert after == before, "旧代次的心跳不许改动任何列（含 rev / lease_expire）"

    _run(api_db, body)


# ----------------------------------------------------------------------
# ② store RPC 的副作用前必须核 epoch + owner
# ----------------------------------------------------------------------
def test_store_op_is_rejected_before_any_side_effect_when_fenced(api_db: str, monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        pointer = await _lease(db)
        plan = StepPlan(
            execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=pointer.epoch, attempt=pointer.attempt
        )
        sup = _supervisor(db, dsn)

        calls: list[dict] = []

        async def _probe(database, **kwargs):
            calls.append(dict(kwargs))
            return {"ok": True}

        monkeypatch.setitem(supervisor.STORE_OPS, "b4b_probe", _probe)

        # 反向支路：本代 + 本 owner 正常执行（否则下面的拒绝可能对任何实现都成立）
        assert await sup._run_store_op(plan, "b4b_probe", {}) == {"ok": True}
        assert len(calls) == 1

        # 核对结果按心跳周期缓存（每个块都回查会把一次往返变两次），窗口必须有界：
        # 上限就是心跳周期——也就是系统既有的「一个心跳内发现被接管」的围栏强度。
        window = sup._fence_valid_until - time.monotonic()
        assert 0 < window <= sup.heartbeat_seconds + 0.5, f"围栏缓存窗口必须 ≤ 心跳周期，实际 {window:.2f}s"

        # 代次推进 + 缓存到期：旧 plan 的写必须被拒，且副作用函数不再被调用
        await db.execute(
            "UPDATE dfc_exec_step SET epoch = epoch + 1 WHERE execution_id = %s AND step_id = %s",
            (EXECUTION_ID, STEP_ID),
        )
        sup._fence_valid_until = 0.0
        with pytest.raises(supervisor.StaleEpoch):
            await sup._run_store_op(plan, "b4b_probe", {})
        assert len(calls) == 1, "旧代次的 store 请求执行了副作用"

        # 换主（同一代次、别的 owner）：同样不许写
        await db.execute(
            "UPDATE dfc_exec_step SET epoch = %s, owner_instance_id = %s"
            " WHERE execution_id = %s AND step_id = %s",
            (pointer.epoch, "node-other:999", EXECUTION_ID, STEP_ID),
        )
        sup._fence_valid_until = 0.0
        with pytest.raises(supervisor.StaleEpoch):
            await sup._run_store_op(plan, "b4b_probe", {})
        assert len(calls) == 1, "换了 owner 的 step 还被旧父进程写"

    _run(api_db, body)


# ----------------------------------------------------------------------
# ③ 回收 lost 必须当场推进 epoch
# ----------------------------------------------------------------------
def test_reclaim_advances_epoch_so_the_old_generation_dies(api_db: str, monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        pointer = await _lease(db)
        assert (pointer.epoch, pointer.attempt) == (1, 1)

        # 让租约过期：回收只认 lease_expire < now
        await db.execute(
            "UPDATE dfc_exec_step SET lease_expire = %s WHERE execution_id = %s AND step_id = %s",
            (timeutil.utcnow(), EXECUTION_ID, STEP_ID),
        )

        reclaimed = await dispatch.reclaim_expired_steps(db)
        assert [item.step_id for item in reclaimed] == [STEP_ID], reclaimed
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "lost"
        assert row["epoch"] == pointer.epoch + 1, (
            "回收 lost 必须推进代次：否则旧子进程拿着同一 epoch 还能继续写账本（R14）"
        )
        assert reclaimed[0].epoch == row["epoch"], "回传的 pointer 必须是新代次"

    _run(api_db, body)
