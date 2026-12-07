"""派工侧资源输入的三条路径（D-229 / D-160 残留洞，task-143）。

覆盖三类此前会「静默按空输入继续跑」的情形，判据一律是**显式失败**：

A. 租约路径（`dispatch.lease_pending_steps` → `_register_resource_inputs`）：
   ① 同一步骤留下毒清单（`ok=False`）→ 再次派工必须失败，不能当「没有输入」重跑；
   ② 已有冻结资源集行但 scope 丢了 → 失败（不能写空清单静默降级）；
   ③ 这次执行还有未结的资源更新（`accepted/preparing/ready`）→ 失败；
   ④ 真正没有绑定（既无资源集、也无未结更新）→ 仍写显式空清单并照常授租
      （证明前三条没有误伤普通步骤）。

B. 非租约路径（`placement.place_step` 落计划文件之前）：
   ① 计划文件落盘那一刻，资源输入清单**已经**在盘上，`expect_inputs` 因此为真；
   ② 输入准备失败时异常向调用方传播，且**不落**计划文件。

C. 阶段预留释放（D-229 证据项，代码已一致，不改实现）：
   ① 阶段里还有步骤在跑时不得释放预留；
   ② 只有全部步骤终态才释放，且只释放一次。
"""

from __future__ import annotations

from rt_ports import PORTS

import json
import uuid
import zlib
from pathlib import Path

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.common import errors, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import execution_inputs
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import dispatch, placement, reservation
from dfc.services.exec import resource_update
from dfc.services.node import node as node_service
from dfc.services.release import release as release_service
from dfc.store.pg import Database

#: 节点在线周期快照（与 `test_stage_reservation.py` 同口径：60 s × 缺 3 次 = 180 s）。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

EXECUTION_ID = "exec-input-paths-1"
STEP_ID = "s1"
NODE_ID = "node-input-paths-1"

#: 资源输入准备失败的统一前缀（`dispatch.lease_pending_steps` 拼的失败原因）。
REASON_PREFIX = "资源输入准备失败："

#: 首次授租坐标：``dfc_exec_step`` 的 ``epoch``/``attempt`` 初值都是 0，
#: 第一次授租时 ``dispatch.lease_pending_steps`` 把它们各加 1
#: （dfc/runtime/worker/dispatch.py:493 的 ``UPDATE`` 子句）。
#: 夹具必须用这个坐标，并由授租返回值当场断言——不许自己猜数。
FIRST_LEASE = (1, 1)


def _now():
    return timeutil.utcnow()


def _ip(seed: str) -> str:
    """稳定测试 IP：不能用内置 hash()（进程级随机盐会让 uq_node_ip 撞车）。"""
    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


def _run(dsn: str, body):
    """在 SelectorEventLoop 上跑一个真实 PG 场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(dsn, name="dfc-test-input-paths", min_size=1, max_size=2)
        await db.open()
        try:
            return await body(db)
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
        (execution_id, "flow-input-paths", "v1", f"run-{execution_id}", "t" * 32, _now(), owner),
    )


async def _seed_step(db: Database, execution_id: str, step_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, 'pending', 0, 0)",
        (execution_id, step_id, step_id),
    )


async def _node(db: Database, node_id: str, *, status: str = "online", quota: int = 8) -> None:
    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_policy, install_dir, os_username_cipher,"
        " os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, 0, 1, now(), %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点-{node_id}", _ip(node_id), status, quota, Jsonb(_POLICY)),
    )


async def _set_without_scope(db: Database, execution_id: str, step_id: str) -> str:
    """造一个「资源集行在、scope 丢了」的态（D-229 A② 的第一条判据）。"""
    set_id = f"set-{execution_id}-{step_id}"
    await db.execute(
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (set_id, execution_id, step_id, json.dumps([]), "", _now()),
    )
    return set_id


async def _open_update(db: Database, execution_id: str) -> str:
    """造一笔未结资源更新（D-229 A② 的第二条判据）。"""
    update_id = f"upd-{execution_id}"
    await db.execute(
        "INSERT INTO dfc_resource_update (id, execution_id, state, request_sha256,"
        " idempotency_key, expected_control_revision, revision, requested_by, requested_at)"
        " VALUES (%s, %s, 'accepted', %s, %s, 1, 1, %s, %s)",
        (update_id, execution_id, "f" * 64, uuid.uuid4(), await _admin_id(db), _now()),
    )
    return update_id


def _manifest_path(execution_id: str, step_id: str, *, attempt: int, epoch: int, directory: str) -> str:
    return execution_inputs.manifest_path(
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
        directory=directory,
    )

async def _first_lease(db: Database, *, node_id: str = NODE_ID, limit: int = 5):
    """授租一次，并把真实代次坐标交回：夹具不许自己猜 ``(attempt, epoch)``。

    返回 ``(pointers, attempt, epoch)``。断言恰好一条——本文件每个用例只需一步，
    「拿到的是别人那一代」这类错误必须当场炸出来，而不是靠后面的路径断言偶然发现。
    """
    pointers = await dispatch.lease_pending_steps(db, node_id=node_id, limit=limit, ports=PORTS)
    assert len(pointers) == 1, f"期望恰好授租一条，实际 {len(pointers)} 条"
    pointer = pointers[0]
    return pointers, pointer.attempt, pointer.epoch


async def _step_row(db: Database, execution_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT status, fail_reason, finished_at, owner_instance_id, lease_expire,"
        " epoch, attempt"
        " FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, "步骤行必须存在"
    return dict(row)


async def _running(db: Database, node_id: str) -> int:
    row = await db.fetch_one("SELECT running FROM dfc_node WHERE id = %s", (node_id,))
    assert row is not None
    return int(row["running"])


# ----------------------------------------------------------------------
# A. 租约路径：三条静默路径改成显式失败
# ----------------------------------------------------------------------
def test_poisoned_manifest_fails_closed(api_db: str, monkeypatch, tmp_path) -> None:
    """A①：同一步骤留过毒清单，再次派工必须失败（不能当「没有输入」重跑）。"""
    directory = str(tmp_path / "mmap")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)
    assert "resource.refresh_failed" in errors.ERR_SPEC

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        # 本代租约（attempt=1, epoch=1）上次准备输入失败，留下 ok=False 的清单：
        # 同一坐标再次派工时必须失败，不许当成「没有输入」重跑
        path = _manifest_path(
            EXECUTION_ID, STEP_ID,
            attempt=FIRST_LEASE[0], epoch=FIRST_LEASE[1],
            directory=directory,
        )
        execution_inputs.StepInputManifest(
            execution_id=EXECUTION_ID,
            step_id=STEP_ID,
            attempt=FIRST_LEASE[0],
            epoch=FIRST_LEASE[1],
            entries=(),
            ok=False,
            reason="上次准备输入失败",
        ).write(path)

        pointers = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
        assert pointers == [], "毒清单在盘上时不许再把这一步派出去"
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert (row["epoch"], row["attempt"]) == FIRST_LEASE, (
            "判失败的是本代租约（attempt=1, epoch=1），不是别的代次"
        )
        assert row["status"] == "failed"
        assert row["fail_reason"].startswith(f"{REASON_PREFIX}resource.refresh_failed: "), row["fail_reason"]
        assert "上次为该步骤准备输入失败" in row["fail_reason"]
        assert row["finished_at"] is not None
        assert row["owner_instance_id"] is None and row["lease_expire"] is None
        assert await _running(db, NODE_ID) == 0, "判终态后槽位必须归还"
        poisoned = execution_inputs.StepInputManifest.load(path)
        assert poisoned.ok is False, "失败路径不许把毒清单盖成成功清单"

    _run(api_db, body)


def test_missing_scope_with_resource_set_fails_closed(api_db: str, monkeypatch, tmp_path) -> None:
    """A②：资源集行在但 scope 丢了 → 失败，而不是写空清单静默降级。"""
    directory = str(tmp_path / "mmap")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)
        await _set_without_scope(db, EXECUTION_ID, STEP_ID)

        pointers = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
        assert pointers == [], "scope 丢了却把这一步按空输入派出去"
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert (row["epoch"], row["attempt"]) == FIRST_LEASE, (
            "判失败的是本代租约（attempt=1, epoch=1），不是别的代次"
        )
        assert row["status"] == "failed"
        assert row["fail_reason"].startswith(f"{REASON_PREFIX}resource.refresh_failed: ")
        assert "资源更新尚未准备好" in row["fail_reason"]
        assert await _running(db, NODE_ID) == 0
        path = _manifest_path(
            EXECUTION_ID, STEP_ID,
            attempt=FIRST_LEASE[0], epoch=FIRST_LEASE[1],
            directory=directory,
        )
        assert not Path(path).exists(), "判失败时不许再写一份「没有输入」的空清单"

    _run(api_db, body)


def test_open_update_without_scope_fails_closed(api_db: str, monkeypatch, tmp_path) -> None:
    """A②：这次执行还有未结资源更新 → 失败，且不把更新记录改成别的状态。"""
    directory = str(tmp_path / "mmap")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)
        update_id = await _open_update(db, EXECUTION_ID)

        pointers = await dispatch.lease_pending_steps(db, node_id=NODE_ID, limit=5, ports=PORTS)
        assert pointers == []
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "failed"
        assert "资源更新尚未准备好" in row["fail_reason"]
        state = await db.fetch_one(
            "SELECT state, error_code FROM dfc_resource_update WHERE id = %s", (update_id,)
        )
        assert state is not None
        assert state["state"] == "accepted", "输入准备失败不许顺手改资源更新的状态"
        assert state["error_code"] is None

    _run(api_db, body)


def test_step_without_resource_binding_still_leases(api_db: str, monkeypatch, tmp_path) -> None:
    """A④：真正没有绑定的步骤照常授租，并留下 ok=True 的显式空清单（不误伤）。"""
    directory = str(tmp_path / "mmap")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        pointers, attempt, epoch = await _first_lease(db)
        assert (attempt, epoch) == FIRST_LEASE, "首租坐标必须来自授租返回值"
        assert [p.step_id for p in pointers] == [STEP_ID], "没有资源绑定的步骤必须照常派出"
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "leased"
        assert await _running(db, NODE_ID) == 1
        path = _manifest_path(
            EXECUTION_ID, STEP_ID, attempt=attempt, epoch=epoch, directory=directory
        )
        manifest = execution_inputs.StepInputManifest.load(path)
        assert manifest.ok is True, "无绑定也要写「父进程已判定过：没有输入」的清单"
        assert manifest.entries == ()

    _run(api_db, body)



def test_poison_from_older_epoch_is_not_inherited(api_db: str, monkeypatch, tmp_path) -> None:
    """A⑤：毒清单只对同一 ``(attempt, epoch)`` 生效，新一代租约照常派出。

    清单文件名带 ``a{attempt}--e{epoch}``（``execution_inputs.manifest_filename``），
    ``ensure_lease_inputs`` 只读「本次代次」那一条路径；因此上一代留下的 ``ok=False``
    是**那一代**的结论，不继承给新一代——新一代重新准备、重新校验冻结版本。
    本用例同时反证「旧文件既没被删掉、也没被当成本代次的结果读走」。
    """
    directory = str(tmp_path / "mmap")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)
    old_attempt, old_epoch = FIRST_LEASE[0], FIRST_LEASE[1] - 1

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        old_path = _manifest_path(
            EXECUTION_ID, STEP_ID, attempt=old_attempt, epoch=old_epoch, directory=directory
        )
        execution_inputs.StepInputManifest(
            execution_id=EXECUTION_ID,
            step_id=STEP_ID,
            attempt=old_attempt,
            epoch=old_epoch,
            entries=(),
            ok=False,
            reason="上一次租约留下的毒清单",
        ).write(old_path)

        pointers, attempt, epoch = await _first_lease(db)
        assert (attempt, epoch) == FIRST_LEASE, "新一代租约必须拿到自己的代次坐标"
        assert pointers[0].step_id == STEP_ID
        row = await _step_row(db, EXECUTION_ID, STEP_ID)
        assert row["status"] == "leased", "上一代的毒清单不许把新一代判失败"
        assert await _running(db, NODE_ID) == 1

        new_path = _manifest_path(
            EXECUTION_ID, STEP_ID, attempt=attempt, epoch=epoch, directory=directory
        )
        assert new_path != old_path, "代次不同，清单文件必须不同名"
        assert Path(old_path).exists(), "旧代次的清单不许删（别的进程可能还在读）"
        assert execution_inputs.StepInputManifest.load(old_path).ok is False, (
            "旧文件内容不许被改写"
        )
        fresh = execution_inputs.StepInputManifest.load(new_path)
        assert fresh.ok is True, "新一代必须重新准备出 ok=True 的清单"
        assert fresh.entries == ()
        assert (fresh.attempt, fresh.epoch) == FIRST_LEASE

    _run(api_db, body)


# ----------------------------------------------------------------------
# B. 非租约路径：place_step 落计划文件之前先备输入
# ----------------------------------------------------------------------
def _bare_plan(execution_id: str, step_id: str, node_id: str) -> StepPlan:
    return StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name=step_id,
        epoch=FIRST_LEASE[1],
        attempt=FIRST_LEASE[0],
        worker=node_id,
    )


def test_place_step_prepares_inputs_before_plan_write(api_db: str, monkeypatch, tmp_path) -> None:
    """B①：`write_plan` 被调用的那一刻，清单已经在盘上，故 `expect_inputs` 为真。"""
    directory = str(tmp_path / "mmap")
    plan_root = str(tmp_path / "plans")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        async def fake_build_plan(_db, *, execution_id, step_id, node_id, **_kwargs):
            return _bare_plan(execution_id, step_id, node_id)

        monkeypatch.setattr(placement, "build_plan", fake_build_plan)

        seen: dict[str, object] = {}
        real_write = dispatch.write_plan

        def spy(path, plan):
            seen["manifest"] = Path(
                _manifest_path(
                    plan.execution_id,
                    plan.step_id,
                    attempt=plan.attempt,
                    epoch=plan.epoch,
                    directory=directory,
                )
            ).exists()
            return real_write(path, plan)

        monkeypatch.setattr(dispatch, "write_plan", spy)

        plan, path = await placement.place_step(
            db,
            execution_id=EXECUTION_ID,
            step_id=STEP_ID,
            node_id=NODE_ID,
            plan_root=plan_root, ports=PORTS,
        )
        assert seen.get("manifest") is True, "落计划文件时资源输入清单必须已经写好"
        assert plan.expect_inputs is True
        raw = json.loads(Path(path).read_text("utf-8"))
        assert raw["expect_inputs"] is True, "计划文件里必须带上 expect_inputs 盖章"
        manifest = execution_inputs.StepInputManifest.load(
            _manifest_path(
                EXECUTION_ID, STEP_ID,
                attempt=FIRST_LEASE[0], epoch=FIRST_LEASE[1],
                directory=directory,
            )
        )
        assert manifest.ok is True and manifest.entries == ()

    _run(api_db, body)


def test_place_step_propagates_input_failure(api_db: str, monkeypatch, tmp_path) -> None:
    """B②：输入准备失败时异常向上抛，且不落计划文件。"""
    directory = str(tmp_path / "mmap")
    plan_root = str(tmp_path / "plans")
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    async def body(db: Database):
        await _seed_execution(db, EXECUTION_ID)
        await _seed_step(db, EXECUTION_ID, STEP_ID)
        await _node(db, NODE_ID)

        async def fake_build_plan(_db, *, execution_id, step_id, node_id, **_kwargs):
            return _bare_plan(execution_id, step_id, node_id)

        async def _boom(*_args, **_kwargs):
            raise ApiError("resource.refresh_failed", "注入：输入准备失败")

        monkeypatch.setattr(placement, "build_plan", fake_build_plan)
        monkeypatch.setattr(resource_update, "register_lease_input", _boom)

        with pytest.raises(ApiError) as excinfo:
            await placement.place_step(
                db,
                execution_id=EXECUTION_ID,
                step_id=STEP_ID,
                node_id=NODE_ID,
                plan_root=plan_root, ports=PORTS,
            )
        assert excinfo.value.err == "resource.refresh_failed"
        plans = list(Path(plan_root, NODE_ID).glob("*.json")) if Path(plan_root, NODE_ID).exists() else []
        assert plans == [], "输入准备失败就不许落计划文件（否则子进程会按无输入开跑）"

    _run(api_db, body)


# ----------------------------------------------------------------------
# C. 阶段预留释放：证据项（实现已一致，只补断言）
# ----------------------------------------------------------------------
async def _flow_release(db: Database, flow_id: str, step_ids: list[str]) -> None:
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'published', 'v1', 'admin', %s, %s, 'ws_test', 'cat_test') ON CONFLICT (id) DO NOTHING",
        (flow_id, f"流程-{flow_id}", _now(), _now()),
    )
    snapshot = {
        "version": 1,
        "nodes": [{"step_id": step_id, "name": step_id} for step_id in step_ids],
        "edges": [
            {"from": left, "to": right, "role": release_service.ROLE_STREAM}
            for left, right in zip(step_ids, step_ids[1:])
        ],
    }
    await db.execute(
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, created_at,"
        " workspace_id)"
        " VALUES (%s, 'v1', 'running', 'admin', %s, %s, %s)",
        (flow_id, json.dumps(snapshot), _now(), support.TEST_WORKSPACE_ID),
    )


async def _stage_execution(db: Database, execution_id: str, *, flow_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, flow_owner, workspace_id, bus_placement_revision)"
        " VALUES (%s, %s, 'v1', %s, 'running', 'manual', %s, %s, 'admin', %s, 1)",
        (execution_id, flow_id, f"run-{execution_id}", uuid.uuid4().hex, _now(), support.TEST_WORKSPACE_ID),
    )
    await db.executemany(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status) VALUES (%s, %s, %s, 'pending')",
        [(execution_id, step_id, step_id) for step_id in ("a", "b")],
    )


async def _active_slots(db: Database, node_id: str) -> int:
    return (await node_service._active_slots_by_node(db, node_id)).get(node_id, 0)


def test_stage_not_released_while_steps_running(api_db: str) -> None:
    """C①：阶段里还有步骤没终态时，预留不得释放。"""
    flow_id = "flow-input-stage-1"
    execution_id = "exec-input-stage-1"
    node_id = "node-input-stage-1"

    async def body(db: Database):
        await _node(db, node_id, quota=8)
        await _flow_release(db, flow_id, ["a", "b"])
        await _stage_execution(db, execution_id, flow_id=flow_id)

        outcome = await reservation.reserve_stage(
            db, execution_id=execution_id, node_ids=[node_id], stage_id="stage-1", slots=2, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        held = outcome.reservations[0]
        assert await _active_slots(db, node_id) == 2

        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded' WHERE execution_id = %s AND step_id = 'a'",
            (execution_id,),
        )
        released = await reservation.release_finished_reservations(db, ports=PORTS)
        assert released == [], "阶段里还有 b 没终态，预留必须继续扣着"
        assert await _active_slots(db, node_id) == 2
        row = await db.fetch_one(
            "SELECT state FROM dfc_stage_node_reservation WHERE id = %s", (held.id,)
        )
        assert row is not None and row["state"] == "active"

    _run(api_db, body)


def test_stage_released_only_after_all_steps_terminal(api_db: str) -> None:
    """C②：全部步骤终态才释放，且只释放一次。"""
    flow_id = "flow-input-stage-2"
    execution_id = "exec-input-stage-2"
    node_id = "node-input-stage-2"

    async def body(db: Database):
        await _node(db, node_id, quota=8)
        await _flow_release(db, flow_id, ["a", "b"])
        await _stage_execution(db, execution_id, flow_id=flow_id)

        outcome = await reservation.reserve_stage(
            db, execution_id=execution_id, node_ids=[node_id], stage_id="stage-1", slots=2, ports=PORTS
        )
        assert outcome.ok, outcome.reason
        held = outcome.reservations[0]

        await db.execute(
            "UPDATE dfc_exec_step SET status = 'succeeded' WHERE execution_id = %s",
            (execution_id,),
        )
        released = await reservation.release_finished_reservations(db, ports=PORTS)
        assert released == [held.id], "全部步骤终态后必须释放"
        assert await _active_slots(db, node_id) == 0
        assert await reservation.release_finished_reservations(db, ports=PORTS) == [], "同一次预留只释放一次"
        row = await db.fetch_one(
            "SELECT state FROM dfc_stage_node_reservation WHERE id = %s", (held.id,)
        )
        assert row is not None and row["state"] == "released"

    _run(api_db, body)
