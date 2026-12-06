"""目标集准备的本地 IO 卸载（task-247）。

`stage_target_set` / `ensure_lease_inputs` 在 `accepted → preparing` 期间要落盘、建目录、
写清单（契约 §9.10.3 / `接口契约.md:1723`：本地校验与索引安装不得阻塞异步任务的事件
循环）。本文件用一个 50ms 的心跳计数器，把「事件循环有没有被卡住」变成一个可以直接
断言的数字：

1. 物化慢 1.2s（`materialize` 里 sleep）时，心跳仍推进 ≥10 次；
2. 清单原子写慢 1.2s（`StepInputManifest.write` 里 sleep）时，心跳仍推进 ≥10 次；
3. 摘要不符这类失败路径同样不阻塞事件循环，错误码与文案一字不变；
4. 线程里开的 mmap 不逃逸：事件循环侧拿不到句柄，`_OPEN_COUNT` 无残留，产物按
   `keep=True` 语义保留在 staging 目录。

反证方式：把 `_materialize_offloaded` / `_write_manifest_async` 改回同步直调，
第 1、2 条会以「心跳只推进 0（或 1）次」的字样变红。

用真实 PostgreSQL（`api_db`）：`dfc_resource_version.payload` 是 BYTEA、
`dfc_execution_resource_set.members` 是 JSONB，假对象测不出这条链路。
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, execution_inputs, materialize as materialize_module
from dfc.store.pg import Database

#: 心跳间隔（秒）
TICK_SECONDS = 0.05
#: 人为拖慢的一段本地 IO（秒）
SLOW_SECONDS = 1.2
#: 1.2s / 50ms ≈ 24 次；留足余量，取 10 次作为「没被卡住」的下限。
MIN_TICKS = 10

#: 卸载线程的命名前缀（`execution_inputs._IO_EXECUTOR`）
IO_THREAD_PREFIX = "dfc-res-io"

ROWS_A = [
    {"id": 1, "amt": 10},
    {"id": 2, "amt": 20},
]


# --------------------------------------------------------------------------- #
# 造数与驱动
# --------------------------------------------------------------------------- #
async def _scenario(dsn: str, body):
    db = Database(dsn, name="dfc-test-stage-offload", min_size=1, max_size=2)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


def _run(dsn: str, body) -> None:
    support.run(lambda: _scenario(dsn, body))


async def _admin_id(db: Database) -> str:
    value = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert value, "引导超管必须存在（api_db 已 bootstrap）"
    return str(value)


async def _seed_execution(db: Database, execution_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total,"
        " created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, 'running', 'manual', %s, %s, 2, 0, 0, 0, 1,"
        " 'alice', 'alice', 'ready', 'ws_test')",
        (
            execution_id,
            "flow-stage-offload",
            "r1",
            f"run_{execution_id}",
            "t" * 32,
            timeutil.utcnow(),
        ),
    )


async def _seed_version(
    db: Database, resource_id: str, version_id: str, rows: list[dict]
) -> tuple[str, int, int]:
    """资源 + 一个不可变版本；返回 `(sha256, size_bytes, row_count)`。"""
    payload = codec.encode(rows)
    sha = codec.digest(payload)
    columns = list(codec.columns_of(rows))
    owner = await _admin_id(db)
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id)"
        " VALUES (%s, %s, 'upload', 1, %s, %s, NULL, 'ws_test', 'cat_test')",
        (resource_id, f"资源-{resource_id}", owner, timeutil.utcnow()),
    )
    await db.execute(
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_by, created_at)"
        " VALUES (%s, %s, 1, %s, %s, %s, %s, %s, %s, %s)",
        (
            version_id,
            resource_id,
            payload,
            sha,
            len(payload),
            len(rows),
            json.dumps(columns),
            owner,
            timeutil.utcnow(),
        ),
    )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s", (version_id, resource_id)
    )
    return sha, len(payload), len(rows)


def _member(
    binding_id: str, resource_id: str, version_id: str, sha256: str
) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "version_id": version_id,
        "payload_sha256": sha256,
        "index_spec_sha256": "i" * 64,
    }


async def _seed_set(
    db: Database,
    execution_id: str,
    step_id: str,
    set_id: str,
    members: list[dict],
    *,
    scope: bool = True,
) -> None:
    await db.execute(
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (set_id, execution_id, step_id, json.dumps(members), f"m-{set_id}", timeutil.utcnow()),
    )
    if scope:
        await db.execute(
            "INSERT INTO dfc_execution_resource_scope (execution_id, step_id,"
            " initial_resource_set_id, active_resource_set_id, revision)"
            " VALUES (%s, %s, %s, %s, 1)",
            (execution_id, step_id, set_id, set_id),
        )


async def _seed_preparing_update(
    db: Database,
    execution_id: str,
    step_id: str,
    set_id: str,
    *,
    worker: str = "node-offload",
    update_id: str | None = None,
) -> str:
    """造一条 `state='preparing'` 的资源更新 + 本步骤的目标集指向（`stage_target_set` 的前置）。"""
    update_id = update_id or f"upd-{execution_id}"
    await db.execute(
        "INSERT INTO dfc_resource_update (id, execution_id, state, request_sha256,"
        " idempotency_key, expected_control_revision, revision, requested_by, requested_at)"
        " VALUES (%s, %s, 'preparing', %s, gen_random_uuid(), 1, 1, %s, %s)",
        (update_id, execution_id, "f" * 64, await _admin_id(db), timeutil.utcnow()),
    )
    await db.execute(
        "INSERT INTO dfc_resource_update_step (update_id, execution_id, step_id,"
        " expected_scope_revision, previous_resource_set_id, target_resource_set_id, state,"
        " frozen_candidates, preparation_receipts)"
        " VALUES (%s, %s, %s, 1, %s, %s, 'preparing', %s::jsonb, '[]'::jsonb)",
        (
            update_id,
            execution_id,
            step_id,
            set_id,
            set_id,
            json.dumps([{"worker": worker, "attempt": 1, "epoch": 1}]),
        ),
    )
    return update_id


# --------------------------------------------------------------------------- #
# 心跳 + 人为拖慢
# --------------------------------------------------------------------------- #
async def _with_ticker(work):
    """跑 `work()`，同时每 50ms 让出一拍，返回 `(结果, 心跳次数)`。"""
    ticks = {"count": 0}
    stop = asyncio.Event()

    async def tick() -> None:
        while not stop.is_set():
            await asyncio.sleep(TICK_SECONDS)
            ticks["count"] += 1

    task = asyncio.create_task(tick())
    try:
        result = await work()
    finally:
        stop.set()
        await task
    return result, ticks["count"]


def _slow_materialize(monkeypatch: pytest.MonkeyPatch, seen: list[str]) -> None:
    """把 `materialize` 拖慢 1.2s，并记下它跑在哪个线程。"""
    original = materialize_module.materialize

    def wrapper(*args, **kwargs):
        seen.append(threading.current_thread().name)
        time.sleep(SLOW_SECONDS)
        return original(*args, **kwargs)

    monkeypatch.setattr(materialize_module, "materialize", wrapper)


def _slow_manifest_write(monkeypatch: pytest.MonkeyPatch, seen: list[str]) -> None:
    """把清单原子写拖慢 1.2s，并记下它跑在哪个线程。"""
    original = execution_inputs.StepInputManifest.write

    def wrapper(self, path=None, *, overwrite=False):
        seen.append(threading.current_thread().name)
        time.sleep(SLOW_SECONDS)
        return original(self, path, overwrite=overwrite)

    monkeypatch.setattr(execution_inputs.StepInputManifest, "write", wrapper)


# --------------------------------------------------------------------------- #
# 1) 物化慢：事件循环照常推进
# --------------------------------------------------------------------------- #
def test_slow_materialize_keeps_event_loop_responsive(api_db, tmp_path, monkeypatch) -> None:
    directory = str(tmp_path / "mmap")
    threads: list[str] = []
    _slow_materialize(monkeypatch, threads)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-offload-1")
        sha, _, _ = await _seed_version(db, "res-offload-1", "ver-offload-1", ROWS_A)
        await _seed_set(
            db, "exec-offload-1", "s1", "set-offload-1",
            [_member("b1", "res-offload-1", "ver-offload-1", sha)],
        )
        await _seed_preparing_update(db, "exec-offload-1", "s1", "set-offload-1")

        staged, ticks = await _with_ticker(
            lambda: execution_inputs.stage_target_set(
                db,
                execution_id="exec-offload-1",
                step_id="s1",
                attempt=1,
                epoch=1,
                worker="node-offload",
                directory=directory,
            )
        )
        assert staged is not None, "有 preparing 更新且候选覆盖本租约时必须准备出目标集"
        assert staged.resource_set_id == "set-offload-1"
        assert staged.size_bytes > 0
        assert ticks >= MIN_TICKS, (
            f"物化 {SLOW_SECONDS}s 期间事件循环只推进了 {ticks} 次（<{MIN_TICKS}）："
            "落盘仍在事件循环里同步执行"
        )

    _run(api_db, body)
    assert threads, "物化没有被调用"
    assert all(name.startswith(IO_THREAD_PREFIX) for name in threads), (
        f"物化跑在了非受控线程上：{threads}"
    )


# --------------------------------------------------------------------------- #
# 2) 清单原子写慢：事件循环照常推进
# --------------------------------------------------------------------------- #
def test_slow_manifest_write_keeps_event_loop_responsive(api_db, tmp_path, monkeypatch) -> None:
    directory = str(tmp_path / "mmap")
    threads: list[str] = []
    _slow_manifest_write(monkeypatch, threads)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-offload-2")
        sha, _, _ = await _seed_version(db, "res-offload-2", "ver-offload-2", ROWS_A)
        await _seed_set(
            db, "exec-offload-2", "s1", "set-offload-2",
            [_member("b1", "res-offload-2", "ver-offload-2", sha)],
        )

        result, ticks = await _with_ticker(
            lambda: execution_inputs.ensure_lease_inputs(
                db,
                execution_id="exec-offload-2",
                step_id="s1",
                attempt=1,
                epoch=1,
                directory=directory,
                sweep=False,
            )
        )
        assert result["status"] == "prepared"
        assert os.path.exists(result["path"])
        assert ticks >= MIN_TICKS, (
            f"清单写入 {SLOW_SECONDS}s 期间事件循环只推进了 {ticks} 次（<{MIN_TICKS}）："
            "清单仍在事件循环里同步写"
        )

    _run(api_db, body)
    assert threads, "清单写没有被调用"
    assert all(name.startswith(IO_THREAD_PREFIX) for name in threads), (
        f"清单写跑在了非受控线程上：{threads}"
    )


# --------------------------------------------------------------------------- #
# 3) 失败路径：摘要不符仍不阻塞，错误码/文案不变
# --------------------------------------------------------------------------- #
def test_digest_mismatch_fails_closed_without_blocking(api_db, tmp_path, monkeypatch) -> None:
    directory = str(tmp_path / "mmap")
    _slow_materialize(monkeypatch, [])

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-offload-3")
        await _seed_version(db, "res-offload-3", "ver-offload-3", ROWS_A)
        await _seed_set(
            db, "exec-offload-3", "s1", "set-offload-3",
            # 冻结摘要故意写错：物化能成功，但收据核对必须失败
            [_member("b1", "res-offload-3", "ver-offload-3", "0" * 64)],
        )
        await _seed_preparing_update(db, "exec-offload-3", "s1", "set-offload-3")

        async def work():
            with pytest.raises(ApiError) as caught:
                await execution_inputs.stage_target_set(
                    db,
                    execution_id="exec-offload-3",
                    step_id="s1",
                    attempt=1,
                    epoch=1,
                    worker="node-offload",
                    directory=directory,
                )
            return caught.value

        error, ticks = await _with_ticker(work)
        assert error.err == "resource.refresh_failed"
        assert error.message == "目标材料摘要与冻结值不一致，暂不准备"
        assert ticks >= MIN_TICKS, (
            f"失败路径在事件循环里阻塞了：只推进了 {ticks} 次（<{MIN_TICKS}）"
        )

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 4) mmap 不逃逸：句柄线程内关、产物按 keep 语义保留
# --------------------------------------------------------------------------- #
def test_mmap_handle_does_not_escape_the_worker_thread(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    staging_root = os.path.join(os.path.abspath(directory), execution_inputs.STAGING_DIRNAME)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-offload-4")
        sha, size_bytes, rows = await _seed_version(
            db, "res-offload-4", "ver-offload-4", ROWS_A
        )
        await _seed_set(
            db, "exec-offload-4", "s1", "set-offload-4",
            [_member("b1", "res-offload-4", "ver-offload-4", sha)],
        )
        await _seed_preparing_update(db, "exec-offload-4", "s1", "set-offload-4")

        staged = await execution_inputs.stage_target_set(
            db,
            execution_id="exec-offload-4",
            step_id="s1",
            attempt=1,
            epoch=1,
            worker="node-offload",
            directory=directory,
            keep=True,
        )
        assert staged is not None
        assert staged.size_bytes == size_bytes
        assert staged.row_count == rows

        # 产物真的落盘了（keep=True：close 只解映射，不删文件）。
        # v1 格式的产物是一个目录（manifest/meta/offsets/rows），不是单个文件。
        artifacts = [
            os.path.join(root, name)
            for root, dirs, _names in os.walk(staging_root)
            for name in dirs
            if name.endswith(".mmap")
        ]
        assert len(artifacts) == 1, f"staging 目录里应恰好一个产物目录，实际 {artifacts}"
        for member in ("manifest.json", "rows.bin", "offsets.bin"):
            assert os.path.getsize(os.path.join(artifacts[0], member)) > 0
        # 事件循环侧能打开并读到内容，说明产物完好
        handle = materialize_module.open_artifact(artifacts[0], keep=False)
        try:
            assert handle.digest == sha
            assert handle.read_row(1) == ROWS_A[1]
        finally:
            handle.close()

        # 关键断言：线程里开的句柄已经关掉，注册表里没有被遗留在打开状态的本目录产物
        with materialize_module._REGISTRY_LOCK:
            leftovers = {
                path: count
                for path, count in materialize_module._OPEN_COUNT.items()
                if count and path.startswith(os.path.abspath(directory))
            }
        assert leftovers == {}, f"有 mmap 句柄逃出了工作线程没关：{leftovers}"

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_stage_offload_entries() -> None:
    """把上面四条的场景函数与断言口径钉在一起（防止有人只删断言不改实现）。"""
    assert TICK_SECONDS * MIN_TICKS < SLOW_SECONDS, "心跳下限必须能在慢 IO 窗口内达成"
    assert IO_THREAD_PREFIX == execution_inputs._IO_EXECUTOR._thread_name_prefix  # type: ignore[attr-defined]
    assert execution_inputs._IO_EXECUTOR._max_workers == 2  # type: ignore[attr-defined]