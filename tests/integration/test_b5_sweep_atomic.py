"""失联判定与失联告警必须同事务；告警写不进去时状态仍提交且失败可见（B5 / 审计 N11，真实 PostgreSQL）。

审计结论：``dfc/services/node/coordinator.py:266-288`` 先用一条 autocommit 的
``UPDATE dfc_node SET status='lost'`` 标失联，再在 ``_raise_lost_alerts`` 里逐节点开新事务
写 ``dfc_alert``。进程正好死在这两步之间时，节点**已经是 lost 却没有一条告警**；而下一轮
扫描只选 ``status='online'``，这次跃迁再也不会被选中——那条失联告警永久丢失。

契约依据：架构设计 :1487-1494 把 ``online→lost`` 与配套告警都归协调器，并要求「同一次故障
在告警中心只应有一条未恢复记录」；丢告警就是这条一致性要求的反面。

交接表 §5.3-13 把失败窗口拆成两段，这里各钉一个用例：

1. **提交前失败**（崩溃、事务失败、告警写入报错）：``lost`` 与告警同事务，重放
   ``ALERT_ATTEMPTS`` 次仍失败就**整轮回滚**——节点仍是 ``online``、没有告警，失败原因进
   ``result.alert_failures``，下一轮扫描照常判定（自愈）。**不**单独提交 ``lost``：那样的
   「已 lost、告警一条没有」不可自愈（下一轮只选 ``online``），告警永久丢失；
2. **提交后失败**（COMMIT 回执未知、统计、通知）：事实已经落库，后续任何失败都不回滚、
   也不重复跃迁或重复告警。
"""

from __future__ import annotations

import contextlib
import itertools
import uuid
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.node import coordinator
from dfc.store.pg import Database

import support

_IP_SEQ = itertools.count(1)

_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


def _seed_node(dsn: str, node_id: str) -> None:
    """造一个 online 且心跳已过期的节点（阈值 180 s，心跳 181 s 前）。"""
    heartbeat = timeutil.utcnow() - timedelta(seconds=181)
    octet = next(_IP_SEQ)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, heartbeat_at, quota_source, quota_revision,"
            " heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', 1, 0, '2.0.0', %s, %s, 'cpu_default', 0, %s,"
            " '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (
                node_id,
                f"节点-{node_id}",
                f"10.89.{octet // 250}.{octet % 250}",
                heartbeat,
                heartbeat,
                Jsonb(_POLICY),
            ),
        )


async def _sweep(dsn: str) -> coordinator.SweepResult:
    db = Database(dsn, name="b5-sweep-atomic", min_size=1, max_size=1)
    await db.open()
    try:
        return await coordinator.sweep(db)
    finally:
        await db.close()


def _node_status(dsn: str, node_id: str) -> str:
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT status FROM dfc_node WHERE id = %s", (node_id,)).fetchone()
    assert row is not None
    return str(row[0])


def _active_alerts(dsn: str, node_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT id, condition_state FROM dfc_alert"
            " WHERE type = %s AND target = %s AND condition_state = 'active'",
            (coordinator.ALERT_TYPE, node_id),
        ).fetchall()
    return [{"id": row[0], "condition_state": row[1]} for row in rows]


def test_exhausted_alert_write_rolls_back_the_whole_transition(
    api_db: str, monkeypatch
) -> None:
    """告警写入一直报错：用尽重试后**整轮回滚**（不单独提交 ``lost``），下一轮恢复后自愈。"""
    node_id = f"b5-sweep-{uuid.uuid4().hex[:12]}"
    _seed_node(api_db, node_id)
    calls = {"n": 0}

    def explode(*args: Any, **kwargs: Any) -> Any:
        calls["n"] += 1
        raise RuntimeError("模拟：写失联告警时数据库报错")

    monkeypatch.setattr(coordinator, "_raise_lost_alerts", explode)

    result = support.run(lambda: _sweep(api_db))

    assert calls["n"] == coordinator.ALERT_ATTEMPTS, (
        f"告警写入失败必须是有界重试（{coordinator.ALERT_ATTEMPTS} 次），"
        f"实际重试 {calls['n']} 次；无限重放会把一轮扫描拖死"
    )
    assert result.marked_lost == (), (
        "提交前失败必须整体回滚（交接表 §5.3-13）：不得单独提交 lost 而告警一条没有"
    )
    assert result.alerted == (), "告警没写进去就不许声称写过"
    assert len(result.alert_failures) == coordinator.ALERT_ATTEMPTS
    assert "RuntimeError" in result.alert_failures[0]
    assert "模拟：写失联告警时数据库报错" in result.alert_failures[0]
    assert _node_status(api_db, node_id) == "online", (
        "「已 lost、告警一条没有」不可自愈（下一轮只选 online），必须整轮回滚"
    )
    assert _active_alerts(api_db, node_id) == [], "这一步本来就不该写出告警"

    # 自愈：告警写入恢复后下一轮照常判失联并写一条告警——回滚不等于「永不标失联」
    monkeypatch.undo()
    healed = support.run(lambda: _sweep(api_db))
    assert healed.marked_lost == (node_id,)
    assert healed.alerted == (node_id,)
    assert _node_status(api_db, node_id) == "lost"
    assert len(_active_alerts(api_db, node_id)) == 1


def test_commit_acknowledgement_unknown_does_not_duplicate_the_transition(
    api_db: str, monkeypatch
) -> None:
    """COMMIT 回执未知（事务已提交、调用方看到异常）：事实不回滚，重试不重复告警。"""
    node_id = f"b5-sweep-{uuid.uuid4().hex[:12]}"
    _seed_node(api_db, node_id)
    real = coordinator._marking_transaction
    seen = {"n": 0}

    def flaky(target: Any) -> Any:
        @contextlib.asynccontextmanager
        async def opener():
            async with real(target) as conn:
                yield conn
            seen["n"] += 1
            if seen["n"] == 1:
                raise RuntimeError("模拟：COMMIT 回执丢失（提交后连接断开）")

        return opener()

    monkeypatch.setattr(coordinator, "_marking_transaction", flaky)

    result = support.run(lambda: _sweep(api_db))

    assert seen["n"] == 2, f"回执未知必须重放一次，实际进入事务 {seen['n']} 次"
    assert len(result.alert_failures) == 1, "回执未知也要留痕（运维才看得出抖动）"
    assert "COMMIT 回执丢失" in result.alert_failures[0]
    assert _node_status(api_db, node_id) == "lost", (
        "事务其实已提交：提交后失败不回滚事实（交接表 §5.3-13）"
    )
    assert len(_active_alerts(api_db, node_id)) == 1, "重试不得重复跃迁或重复告警"
    assert result.marked_lost == (), "重放时已无 online 行可标（幂等：同一事务已提交）"
    assert result.alerted == ()


def test_post_commit_failure_does_not_roll_back_the_fact(
    api_db: str, monkeypatch
) -> None:
    """提交之后的统计查询失败：已提交的 ``lost`` 与告警保留，异常照常上抛。"""
    node_id = f"b5-sweep-{uuid.uuid4().hex[:12]}"
    _seed_node(api_db, node_id)
    real_fetch = coordinator._fetch_all

    async def flaky(target: Any, sql: str, params: Any = ()) -> Any:
        if "GROUP BY status" in sql:
            raise RuntimeError("模拟：提交后统计查询失败")
        return await real_fetch(target, sql, params)

    monkeypatch.setattr(coordinator, "_fetch_all", flaky)

    with pytest.raises(RuntimeError, match="提交后统计查询失败"):
        support.run(lambda: _sweep(api_db))

    assert _node_status(api_db, node_id) == "lost", "提交后失败不得回滚已提交的事实"
    assert len(_active_alerts(api_db, node_id)) == 1


def test_transient_alert_failure_is_retried_within_the_same_transition(
    api_db: str, monkeypatch
) -> None:
    """第一次写告警失败、第二次成功：状态与告警都只落一次，第一次的 ``lost`` 不残留。"""
    node_id = f"b5-sweep-{uuid.uuid4().hex[:12]}"
    _seed_node(api_db, node_id)
    real = coordinator._raise_lost_alerts
    calls = {"n": 0}

    async def flaky(*args: Any, **kwargs: Any) -> Any:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("模拟：第一次写告警失败")
        return await real(*args, **kwargs)

    monkeypatch.setattr(coordinator, "_raise_lost_alerts", flaky)

    result = support.run(lambda: _sweep(api_db))

    assert calls["n"] == 2, f"有界重试没有生效，实际尝试 {calls['n']} 次"
    assert result.marked_lost == (node_id,)
    assert result.alerted == (node_id,), "重试成功后必须真的写出告警"
    assert len(result.alert_failures) == 1, "瞬时失败也要留痕，否则运维看不出抖动"
    assert "第一次写告警失败" in result.alert_failures[0]
    assert _node_status(api_db, node_id) == "lost"
    assert len(_active_alerts(api_db, node_id)) == 1, (
        "重试成功只能有一条 active 告警（第一次失败的事务已整体回滚，不能再续一条）"
    )


def test_success_path_marks_and_alerts_exactly_once(api_db: str) -> None:
    """正常路径：一轮判失联写一条告警，下一轮不再重复标也不再重复告警。"""
    node_id = f"b5-sweep-{uuid.uuid4().hex[:12]}"
    _seed_node(api_db, node_id)

    result = support.run(lambda: _sweep(api_db))

    assert result.marked_lost == (node_id,)
    assert result.alerted == (node_id,)
    assert result.alert_failures == (), "顺利的一轮不该留下失败痕迹"
    assert _node_status(api_db, node_id) == "lost"
    assert len(_active_alerts(api_db, node_id)) == 1

    again = support.run(lambda: _sweep(api_db))
    assert again.marked_lost == (), "已经 lost 的节点不该再进榜（否则连续扫描会刷告警）"
    assert again.alerted == ()
    assert len(_active_alerts(api_db, node_id)) == 1
