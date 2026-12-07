"""租约代次（epoch）的单调递增与围栏（task-176）。

设计依据 `docs/design/数织云DFC架构设计.md:1090`：租约包含持有者及**单调递增代次**，
旧事件不能续活、回退检查点或归还新租约配额。

三条断言对应三件事：

1. 每次授租都推进 `dfc_exec_step.epoch`（首租 0→1，退回后再租 1→2），而 `attempt`
   语义不变（仍是「第几次领取」，1→2）；两代租约的 `lease_id` 必须不同；
2. 旧代次的 pointer / 计划一律被 fence：`WorkerSupervisor._ensure_step` 与
   `_set_nonterminal` 抛 `StaleEpoch`（HTTP 面映射为既有错误码 `lease.fenced`，
   `dfc/common/errors.py:288`），`requeue_step` / `fail_step_plan` 返回 False 且不改行；
3. 旧代次不得归还节点槽位 —— 调用方（`dispatch.lease_pending_steps` 尾部同一段口径）
   只在 `fail_step_plan` 返回真（本代）时才 `release_node_slots`，所以
   `dfc_node.running` 不因旧代次减少。

为什么必须用真库：代次语义落在授租 SQL 的 `UPDATE … SET epoch = t.epoch + 1 …
RETURNING t.epoch` 上，假对象测不到「同一 step 的第二代租约拿到什么 epoch」。
这里刻意复刻最小的造数 helper，而不 import `tests/integration/test_dispatch_input_paths.py`：
跨目录 import 依赖 pytest 的 rootdir 推断，单独跑本文件时那条路径不在 `sys.path` 上。
"""

from __future__ import annotations

from rt_ports import PORTS

import zlib

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.common import errors, timeutil
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import dispatch, supervisor
from dfc.store.pg import Database

#: 节点在线周期快照（与 `test_stage_reservation.py` / `test_dispatch_input_paths.py` 同口径）：
#: 60 s × 缺 3 次 = 180 s 判失联。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

EXECUTION_ID = "exec-lease-epoch-1"
STEP_ID = "s1"
NODE_ID = "node-lease-epoch-1"


def _ip(seed: str) -> str:
    """稳定测试 IP：不能用内置 hash()（进程级随机盐会让 uq_node_ip 撞车）。"""
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


def _run(dsn: str, body):
    """在 SelectorEventLoop 上跑一个真实 PG 场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(dsn, name="dfc-test-lease-epoch", min_size=1, max_size=2)
        await db.open()
        try:
            return await body(db, dsn)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


async def _admin_id(db: Database) -> str:
    row = await db.fetch_one(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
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
            "flow-lease-epoch",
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
        "SELECT status, fail_reason, finished_at, owner_instance_id, lease_expire,"
        " epoch, attempt, rev"
        " FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, "步骤行必须存在"
    return dict(row)


async def _running(db: Database, node_id: str) -> int:
    row = await db.fetch_one("SELECT running FROM dfc_node WHERE id = %s", (node_id,))
    assert row is not None
    return int(row["running"])


def _lease_id(node_id: str, pointer) -> str:
    """与 `dispatch._register_resource_inputs` 拼租约 id 的口径一致。"""
    return f"{node_id}:{pointer.epoch}:{pointer.attempt}"


# ----------------------------------------------------------------------
# ① 每次授租推进 epoch；attempt 语义不变
# ----------------------------------------------------------------------
def test_lease_advances_epoch_and_attempt(api_db: str, monkeypatch, tmp_path) -> None:
    """首租 epoch 0→1；退回 pending 后再租 1→2，两代 lease_id 不同。"""
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        first = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
        assert len(first) == 1, first
        assert (first[0].epoch, first[0].attempt) == (1, 1), first[0].to_json()
        assert await _running(db, NODE_ID) == 1

        # 编排失败的唯一善后：退回 pending（租约是数据库条件 UPDATE，计划是磁盘文件）
        assert await dispatch.requeue_step(db, first[0], node_id=NODE_ID) is True
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "pending" and row["owner_instance_id"] is None
        assert row["epoch"] == 1, "退回不该改代次，代次只在授租时推进"
        assert await _running(db, NODE_ID) == 0

        second = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
        assert len(second) == 1, second
        assert (second[0].epoch, second[0].attempt) == (2, 2), second[0].to_json()
        assert _lease_id(NODE_ID, first[0]) != _lease_id(NODE_ID, second[0]), (
            "两代租约的 lease_id 必须不同，否则 res 登记会把新一代当成上一代的重放"
        )
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert (row["epoch"], row["attempt"]) == (2, 2)
        assert row["status"] == "leased" and row["owner_instance_id"] == NODE_ID

    _run(api_db, body)


# ----------------------------------------------------------------------
# ② 旧代次被各围栏点拒绝
# ----------------------------------------------------------------------
def test_stale_epoch_is_fenced_everywhere(api_db: str, monkeypatch, tmp_path) -> None:
    """旧 pointer / 旧计划在内存侧与库侧都被 fence，且不改行。"""
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))
    assert "lease.fenced" in errors.ERR_SPEC, "围栏对外用的是既有错误码，不新造码"

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        first = (await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS))[0]
        assert await dispatch.requeue_step(db, first, node_id=NODE_ID) is True
        second = (await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS))[0]
        assert (first.epoch, second.epoch) == (1, 2)

        before = await _step_row(db, EXECUTION_ID, STEP_ID)

        # 库侧：条件 UPDATE 都带 epoch，旧 pointer 一律动不了行
        assert await dispatch.requeue_step(db, first, node_id=NODE_ID) is False
        assert await dispatch.fail_step_plan(db, first, reason="旧代次不得判死本代", ports=PORTS) is False

        # 内存侧：父进程用旧代次的计划开跑会被拒
        sup = supervisor.WorkerSupervisor(db, dsn, node_id=NODE_ID, ports=PORTS)
        stale_plan = StepPlan(
            execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=first.epoch, attempt=first.attempt
        )
        with pytest.raises(supervisor.StaleEpoch):
            await sup._ensure_step(stale_plan)
        with pytest.raises(supervisor.StaleEpoch):
            await sup._set_nonterminal(stale_plan, "running")

        after = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert after == before, "旧代次不许改动任何列（含 rev）"
        assert after["status"] == "leased" and after["fail_reason"] is None

        # 反向支路：本代 pointer 确实能推进，证明上面不是「什么都动不了」的恒真断言
        sup_ok = StepPlan(
            execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=second.epoch, attempt=second.attempt
        )
        assert await sup._ensure_step(sup_ok) == second.epoch
        await sup._set_nonterminal(sup_ok, "running")
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "running" and row["epoch"] == second.epoch

    _run(api_db, body)


# ----------------------------------------------------------------------
# ③ 旧代次不归还槽位
# ----------------------------------------------------------------------
def test_stale_epoch_does_not_release_slots(api_db: str, monkeypatch, tmp_path) -> None:
    """按调用方口径走一遍：旧代次 terminal=False ⇒ 不 release；本代才归还。"""
    monkeypatch.setenv("DFC_RESOURCE_MMAP_DIR", str(tmp_path / "mmap"))

    async def body(db: Database, dsn: str):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        first = (await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS))[0]
        assert await dispatch.requeue_step(db, first, node_id=NODE_ID) is True
        second = (await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS))[0]
        assert first.epoch == 1 and second.epoch == 2
        assert await _running(db, NODE_ID) == 1

        # 与 `dispatch.lease_pending_steps` 尾部同一段口径：只在判终态成功时归还
        terminal = await dispatch.fail_step_plan(db, first, reason="旧代次", ports=PORTS)
        if terminal:
            await dispatch.release_node_slots(db, NODE_ID, count=1)
        assert terminal is False
        assert await _running(db, NODE_ID) == 1, "旧代次把本代的槽位还掉了"
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "leased" and row["epoch"] == 2

        # 反向支路：本代判终态确实归还（否则上一条对任何实现都成立）
        terminal = await dispatch.fail_step_plan(db, second, reason="本代失败", ports=PORTS)
        if terminal:
            await dispatch.release_node_slots(db, NODE_ID, count=1)
        assert terminal is True
        assert await _running(db, NODE_ID) == 0
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "failed" and row["fail_reason"] == "本代失败"

    _run(api_db, body)