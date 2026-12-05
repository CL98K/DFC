"""平台侧节点失联扫描周期任务（`dfc/app.py::_node_sweep_loop`）的集成用例（真实 PostgreSQL）。

要证明的事：**平台侧（dfc-api 进程）自己会周期扫描**，不必等节点本机 agent。

设计口径（`docs/design/数织云DFC架构设计.md`）：

- `:1434`：超时扫描每 10 秒一次，按最近有效心跳索引作范围扫描，默认节点 180 秒；
- `:4511`：节点心跳超时扫描是调度面的周期任务（每 10s 一次）；
- `:1525`：`online→lost` 由正常 0—10 秒扫描发现；
- `:1487-1494`：四条状态转换里协调器只拥有 `online→lost` 与 `lost→online`，
  `pending`/`draining` 一律不碰。

缺陷背景：`dfc/services/node/coordinator.py::sweep` 实现完整，但在补上这个循环之前，
全仓唯一调用方是节点本机 agent（`dfc/cli/node_agent.py::_tick`）——API 服务从不扫描，
于是心跳断了 8 小时的节点仍挂在 `online` 上被授租（开发库 `node_83b67a4a40e5` 的实况）。

本文件只测循环本身（调度节拍、异常不拖垮服务、取消能停），`sweep` 的判定口径见
`tests/integration/test_node_agent_coordinator.py`。
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any, Callable

import psycopg
import pytest
from psycopg.types.json import Jsonb

import dfc.app
from dfc.common import timeutil
from dfc.services.node import coordinator
from dfc.store.pg import Database

import support

#: 节点心跳策略快照（架构 `:3696` 的六键闭合结构；60 s × 缺 3 次 = 180 s）。
#: `sweep` 逐行取 `node_timeout_seconds` 作判据，没有快照的在线节点既不判活也不判死。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

#: 加速用的扫描周期：真值 10 秒（`dfc.app.NODE_SWEEP_INTERVAL_SECONDS`）在用例里不可等。
_FAST_INTERVAL_SECONDS = 0.05


# --------------------------------------------------------------------------- #
# 夹具与造数
# --------------------------------------------------------------------------- #
def _seed_node(
    dsn: str,
    node_id: str,
    *,
    status: str = "online",
    heartbeat_at: Any = None,
    heartbeat_policy: Any = _POLICY,
) -> None:
    """种一行节点；`heartbeat_at` 传 `datetime` 表示「最后有效心跳」。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, heartbeat_at, quota_source, quota_revision,"
            " heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, %s, 1, 0, '2.0.0', %s, %s, 'cpu_default', 0, %s,"
            " '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (
                node_id,
                node_id,
                f"10.88.{len(node_id) % 250}.{sum(map(ord, node_id)) % 250 + 1}",
                status,
                timeutil.utcnow() - timedelta(seconds=600),
                heartbeat_at,
                Jsonb(heartbeat_policy) if heartbeat_policy is not None else None,
            ),
        )


def _node(dsn: str, node_id: str) -> dict[str, Any]:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT id, status, last_error FROM dfc_node WHERE id = %s", (node_id,)
        ).fetchone()
    assert row is not None, f"节点 {node_id} 不存在"
    return {"id": row[0], "status": row[1], "last_error": row[2]}


# --------------------------------------------------------------------------- #
# 跑循环
# --------------------------------------------------------------------------- #
async def _with_loop(
    dsn: str,
    body: Callable[[Database, asyncio.Task[None]], Any],
) -> None:
    """开一个连接池 + 一个 `_node_sweep_loop` 任务，把两者交给 `body`。"""
    db = Database(dsn, name="dfc-test-node-sweep", min_size=1, max_size=2)
    await db.open()
    task = asyncio.create_task(dfc.app._node_sweep_loop(db))
    try:
        await body(db, task)
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await db.close()


def _run_for(dsn: str, seconds: float) -> None:
    """让循环跑 `seconds` 秒再停，然后断言没有残留的取消异常。"""

    async def body(db: Database, task: asyncio.Task[None]) -> None:
        await asyncio.sleep(seconds)
        assert not task.done(), "扫描循环不应该自己退出"

    support.run(lambda: _with_loop(dsn, body))


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_sweep_loop_marks_stale_online_node_lost(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """心跳 600 s 前的 `online` 节点在一个扫描周期内被判 `lost`（架构 :1525「0—10 秒发现」）。"""
    monkeypatch.setattr(dfc.app, "NODE_SWEEP_INTERVAL_SECONDS", _FAST_INTERVAL_SECONDS)
    _seed_node(api_db, "node-sweep-stale", heartbeat_at=timeutil.utcnow() - timedelta(seconds=600))

    _run_for(api_db, 0.3)

    row = _node(api_db, "node-sweep-stale")
    assert row["status"] == "lost"
    assert row["last_error"] == coordinator.LOST_REASON


def test_sweep_loop_keeps_fresh_node_online(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """心跳 10 s 前（远低于冻结的 180 s 阈值）的在线节点不能被误判失联。"""
    monkeypatch.setattr(dfc.app, "NODE_SWEEP_INTERVAL_SECONDS", _FAST_INTERVAL_SECONDS)
    _seed_node(api_db, "node-sweep-fresh", heartbeat_at=timeutil.utcnow() - timedelta(seconds=10))

    _run_for(api_db, 0.3)

    row = _node(api_db, "node-sweep-fresh")
    assert row["status"] == "online"
    assert row["last_error"] is None


def test_sweep_loop_survives_failure(
    api_db: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """一轮扫描抛异常不能结束循环：失败记日志、下一轮照常生效（与 `_cleanup_loop` 同口径）。

    这条用例是「扫描失败不能拖垮服务」的证据：如果循环里没有 `except Exception`，
    第一次抛异常就会让任务退出，节点永远判不成失联。
    """
    monkeypatch.setattr(dfc.app, "NODE_SWEEP_INTERVAL_SECONDS", _FAST_INTERVAL_SECONDS)
    _seed_node(api_db, "node-sweep-flaky", heartbeat_at=timeutil.utcnow() - timedelta(seconds=600))

    real_sweep = coordinator.sweep
    calls = {"count": 0}

    async def flaky_sweep(target: Any, **kwargs: Any) -> coordinator.SweepResult:
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("模拟一轮扫描故障")
        return await real_sweep(target, **kwargs)

    monkeypatch.setattr(coordinator, "sweep", flaky_sweep)

    with caplog.at_level(logging.ERROR, logger="dfc.app"):
        _run_for(api_db, 0.4)

    assert calls["count"] >= 2, "第一轮失败后循环必须继续跑下一轮"
    assert _node(api_db, "node-sweep-flaky")["status"] == "lost"
    assert any(
        record.getMessage() == "节点失联扫描失败" and record.exc_info is not None
        for record in caplog.records
    ), "扫描失败必须留下带堆栈的错误日志"


def test_sweep_loop_stops_on_cancel(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """取消后任务在 1 s 内结束（`_serve` 关闭时靠这条保证不留悬挂任务）。"""
    monkeypatch.setattr(dfc.app, "NODE_SWEEP_INTERVAL_SECONDS", _FAST_INTERVAL_SECONDS)

    async def body(db: Database, task: asyncio.Task[None]) -> None:
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        assert task.done()

    support.run(lambda: _with_loop(api_db, body))
