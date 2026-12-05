"""依赖状态只有一个写者：monitor。

回归 A 项：四个控制进程的 ``SelfStatusReporter`` 过去每 15s 用
``evidence_source='self'`` 覆盖 ``dfc_dependency_status``，导致页面上的
``age_sec`` 永远只有 1–15s、180s 降级永不触发。设计（接口契约 §9.17）要求
依赖事实只由 monitor 每 60s 探测写入。

本文件钉住：
* 控制端 reporter 只写组件自报，不碰依赖表；
* monitor 写 ``evidence_source='monitor'``，并覆盖历史 ``'self'`` 残留；
* 依赖间隔按 60s 节流，90s 内不会出现 15s 一跳；读侧 age 由最近尝试计算。
"""

from __future__ import annotations

import inspect
from datetime import timedelta

import psycopg
import pytest

import support

from dfc.cli import monitor
from dfc.services.system import components, self_status
from dfc.store.pg import Database

COMPONENT = "postgresql"


def _row(dsn: str) -> tuple | None:
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "SELECT component, liveness, readiness, checked_at, last_success_at,"
            " evidence_source, evidence_revision, quality, quality_reason"
            " FROM public.dfc_dependency_status WHERE component = %s",
            (COMPONENT,),
        ).fetchone()


def _count(dsn: str) -> int:
    with psycopg.connect(dsn) as conn:
        return conn.execute("SELECT count(*) FROM public.dfc_dependency_status").fetchone()[0]


def test_control_reporters_never_write_dependency(api_db: str, monkeypatch) -> None:
    """四个控制端连续 90s（6×15s）心跳，依赖表必须一行都不多。"""

    async def _beats() -> None:
        db = Database(api_db, name="dep-single-writer", min_size=1, max_size=2)
        await db.open()
        try:
            reporters = [
                self_status.SelfStatusReporter(db, component)
                for component in ("dfc-api", "dfc-scheduler", "dfc-resource", "dfc-node")
            ]
            for _ in range(6):  # 90s / HEARTBEAT_SECONDS
                for reporter in reporters:
                    await reporter.beat()
        finally:
            await db.close()

    support.run(_beats)
    assert _count(api_db) == 0
    with psycopg.connect(api_db) as conn:
        alive = conn.execute(
            "SELECT count(*) FROM public.dfc_component_status"
            " WHERE component = ANY(%s) AND liveness = 'alive'",
            (["dfc-api", "dfc-scheduler", "dfc-resource", "dfc-node"],),
        ).fetchone()[0]
    assert alive == 4, "组件自报语义必须保留"


def test_self_status_module_has_no_dependency_writer() -> None:
    """结构回归：不留下任何可被再次调用的 dependency 写入口。"""

    assert not hasattr(self_status, "write_dependency")
    params = inspect.signature(self_status.SelfStatusReporter).parameters
    assert "dependency" not in params


def test_monitor_overwrites_legacy_self_row(api_db: str, monkeypatch) -> None:
    """历史 ``evidence_source='self'`` 残留由 monitor 首轮探测覆盖。"""

    with psycopg.connect(api_db) as conn:
        conn.execute(
            "INSERT INTO public.dfc_dependency_status"
            " (component, liveness, readiness, checked_at, last_success_at,"
            "  received_at, evidence_source, quality, quality_reason, evidence_revision)"
            " VALUES (%s, 'alive', 'ready', now() - interval '5 minutes',"
            "  now() - interval '5 minutes', now() - interval '5 minutes',"
            "  'self', 'valid', NULL, 1)",
            (COMPONENT,),
        )
        conn.commit()

    monkeypatch.setattr(monitor.common, "emit", lambda *a, **k: None)
    first = monitor.probe_dependency(api_db)
    row = _row(api_db)
    assert row is not None
    assert first["liveness"] == "alive" and first["quality"] == "valid"
    assert row[5] == "monitor"
    assert row[2] == "ready"
    assert row[6] >= 2, "覆盖应推进证据版本"


def test_dependency_interval_and_age_over_90s(api_db: str, monkeypatch) -> None:
    """60s 节流：90s 内只有 t=0/60 两次写；age 由 checked_at 推算且不跨 15s 跳。"""

    monkeypatch.setattr(monitor.common, "emit", lambda *a, **k: None)
    clock = [1000.0]
    writes: list[float] = []

    def _probe() -> dict:
        # 真实写库由下面的真实 monitor.probe_dependency 完成；这里只记录节拍。
        writes.append(clock[0])
        return {
            "component": COMPONENT,
            "liveness": "alive",
            "readiness": "ready",
            "quality": "valid",
            "quality_reason": None,
            "duration_ms": 0.2,
            "evidence_revision": len(writes),
        }

    supervisor = monitor.Supervisor(
        node_id="nd_a_dep",
        roles=(),
        clock=lambda: clock[0],
        probe=_probe,
        no_supervise=True,
        dependency_interval=60.0,
    )

    assert supervisor.tick(), "首轮必须探测"
    for step in (1, 2, 3):  # 15/30/45s：未到 60s，严格静默
        clock[0] += 15
        assert supervisor.tick() == []
    clock[0] += 15  # 60s
    assert supervisor.tick() == [], "满 60s 仍写库，但状态未变不应重复事件"
    assert writes == [1000.0, 1060.0], "90s 内只允许 t=0 与 t=60 两次写"

    # 真实 monitor 写入：checked_at/last_success_at 都由探测推进，读侧据此算 age。
    monitor.probe_dependency(api_db)
    row = _row(api_db)
    assert row is not None and row[5] == "monitor"
    checked_at, last_success_at = row[3], row[4]
    assert last_success_at is not None

    from dfc.services.system.components import evaluate_dependency_row

    base = {
        "component": COMPONENT,
        "liveness": row[1],
        "readiness": row[2],
        "checked_at": checked_at,
        "last_success_at": last_success_at,
        "evidence_source": row[5],
        "evidence_revision": row[6],
        "quality": row[7],
        "quality_reason": row[8],
    }
    ages = [
        evaluate_dependency_row(base, checked_at + timedelta(seconds=s))["age_sec"]
        for s in (0, 30, 59)
    ]
    assert ages == [0, 30, 59], ages
    assert evaluate_dependency_row(
        base, checked_at + timedelta(seconds=181)
    )["stale"] is True
