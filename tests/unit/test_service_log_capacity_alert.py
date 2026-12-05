"""service_log 容量告警（契约 §21 W-SERVICE-LOG-BOUNDS）的纯单测。

覆盖三层，都不连库：

1. 规则登记一致性：``write.PLATFORM_RULES`` 与 ``delta.sql`` §12.5 的库内登记表
   逐条一致（新增规则漏改任何一侧都会红）；
2. 发送限速闸门：耗尽 → 24h 内 suppress → 24h 后再次 emit → 释放到阈值以下 resolve；
3. service_log 闸门：钩子拿到真实槽位事实，且**不改变** 429 语义（钩子抛异常也照抛）。
"""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

import pytest

from dfc.cli import monitor

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.monitor import alerts as monitor_alerts
from dfc.services.monitor import write as monitor_write
from dfc.services.system import service_log

DELTA_SQL = Path(__file__).resolve().parents[2] / "dfc/store/schema/delta.sql"


def test_rule_registered_in_python_and_sql():
    rule = monitor_write.PLATFORM_RULES[monitor_alerts.SERVICE_LOG_CAPACITY_RULE]
    assert rule["target_kind"] == monitor_alerts.SERVICE_LOG_CAPACITY_TARGET_KIND
    assert rule["condition"] == "fault"
    assert rule["observed_states"] == ("budget_exceeded",)
    assert monitor_write.SERVICE_LOG_TARGET_ID == monitor_alerts.SERVICE_LOG_CAPACITY_TARGET

    sql = DELTA_SQL.read_text(encoding="utf-8")
    declared = {
        line.split("'")[1]
        for line in sql.splitlines()
        if ("IF p_rule_id = '" in line and line.strip().startswith(("IF","ELSIF")))
    }
    assert declared == set(monitor_write.PLATFORM_RULES), (
        "delta.sql §12.5 的登记表与 PLATFORM_RULES 不一致"
    )
    branch = sql.split("ELSIF p_rule_id = 'service_log_capacity' THEN", 1)[1]
    branch = branch.split("ELSE", 1)[0]
    assert "v_kind := 'host_budget';" in branch
    assert "v_target := 'service_log.spool';" in branch


def test_gate_emits_suppresses_then_emits_after_grain():
    gate = monitor_alerts.CapacityAlertGate()
    t0 = timeutil.utcnow()
    assert gate.decide(256, 256, now=t0) == "emit"
    assert gate.decide(300, 256, now=t0 + timedelta(hours=1)) == "suppress"
    assert gate.decide(256, 256, now=t0 + timedelta(hours=24)) == "emit"


def test_gate_resolves_only_below_recovery_threshold():
    gate = monitor_alerts.CapacityAlertGate()
    t0 = timeutil.utcnow()
    assert gate.decide(256, 256, now=t0) == "emit"
    # 只腾出 1 个槽位不算恢复（留余量，避免耗尽/恢复抖动）
    assert gate.decide(255, 256, now=t0) == "idle"
    assert gate.decide(240, 256, now=t0) == "idle"
    assert gate.decide(239, 256, now=t0) == "resolve"
    assert gate.active is False


def test_gate_idle_when_never_exhausted_or_bad_limit():
    gate = monitor_alerts.CapacityAlertGate()
    now = timeutil.utcnow()
    assert gate.decide(10, 256, now=now) == "idle"
    assert gate.decide(10, 0, now=now) == "idle"
    assert gate.active is False


def test_hook_sends_exhausted_then_healthy_via_writer():
    calls: list[dict] = []

    def fake_writer(dsn, **kwargs):
        calls.append(dict(kwargs))
        return {"action": "created", "id": "alert000000000001",
                "evidence_revision": kwargs.get("evidence_revision"),
                "occurrence_count": 1}

    gate = monitor_alerts.CapacityAlertGate()
    t0 = timeutil.utcnow()
    first = monitor_alerts.service_log_capacity_hook(
        256, 256, dsn="dbname=x", gate=gate, now=t0, writer=fake_writer
    )
    assert first["gate_action"] == "emit"
    assert first["action"] == "created"
    assert calls[0]["rule_id"] == "service_log_capacity"
    assert calls[0]["observed_state"] == "budget_exceeded"

    skipped = monitor_alerts.service_log_capacity_hook(
        260, 256, dsn="dbname=x", gate=gate, now=t0 + timedelta(minutes=5),
        writer=fake_writer,
    )
    assert skipped["gate_action"] == "skip"
    assert len(calls) == 1

    resolved = monitor_alerts.service_log_capacity_hook(
        100, 256, dsn="dbname=x", gate=gate, now=t0 + timedelta(hours=2),
        writer=fake_writer,
    )
    assert resolved["gate_action"] == "resolve"
    assert resolved["action"] == "created"
    assert calls[1]["observed_state"] == "healthy"


def _full_metas(count: int, *, size: int = 1) -> list[dict]:
    return [{"bytes": size, "accepted_through": 0} for _ in range(count)]


def test_register_gate_reports_slot_facts_and_keeps_429(tmp_path, monkeypatch):
    facts: list[tuple[str, int, int]] = []
    monkeypatch.setattr(service_log, "_all_metas",
                        lambda: _full_metas(service_log.MAX_SOURCES))
    monkeypatch.setattr(service_log, "_capacity_alert_hook",
                        lambda kind, used, limit: facts.append((kind, used, limit)))
    with pytest.raises(ApiError) as caught:
        service_log._register_checks(tmp_path / "src", {"bytes": 1})
    assert caught.value.err == "common.rate_limited"
    assert caught.value.http_status == 429
    assert facts == [("sources", service_log.MAX_SOURCES, service_log.MAX_SOURCES)]


def test_register_gate_reports_global_budget_facts(tmp_path, monkeypatch):
    facts: list[tuple[str, int, int]] = []
    monkeypatch.setattr(service_log, "_all_metas",
                        lambda: _full_metas(3, size=service_log.GLOBAL_QUOTA_BYTES // 2))
    monkeypatch.setattr(service_log, "_capacity_alert_hook",
                        lambda kind, used, limit: facts.append((kind, used, limit)))
    with pytest.raises(ApiError) as caught:
        service_log._register_checks(tmp_path / "src", {"bytes": 1})
    assert caught.value.err == "common.rate_limited"
    assert facts and facts[0][0] == "global_bytes"
    assert facts[0][2] == service_log.GLOBAL_QUOTA_BYTES


def test_hook_failure_never_changes_429(tmp_path, monkeypatch):
    def boom(kind, used, limit):
        raise RuntimeError("alert sink down")

    monkeypatch.setattr(service_log, "_all_metas",
                        lambda: _full_metas(service_log.MAX_SOURCES))
    monkeypatch.setattr(service_log, "_capacity_alert_hook", boom)
    with pytest.raises(ApiError) as caught:
        service_log._register_checks(tmp_path / "src", {"bytes": 1})
    assert caught.value.err == "common.rate_limited"


def test_no_hook_means_original_behaviour(tmp_path, monkeypatch):
    monkeypatch.setattr(service_log, "_all_metas",
                        lambda: _full_metas(service_log.MAX_SOURCES))
    monkeypatch.setattr(service_log, "_capacity_alert_hook", None)
    with pytest.raises(ApiError) as caught:
        service_log._register_checks(tmp_path / "src", {"bytes": 1})
    assert caught.value.err == "common.rate_limited"

def test_capacity_observation_counts_sources_and_retired_bytes(tmp_path, monkeypatch):
    """监护进程读到的容量事实：来源数 + 含退役保留的字节数（只读）。"""

    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path))
    payloads = {
        "a" * 24: {"bytes": 100, "retired_bytes": 7},
        "b" * 24: {"bytes": 5},
    }
    for digest, meta in payloads.items():
        directory = tmp_path / digest
        directory.mkdir()
        (directory / "meta.json").write_text(json.dumps(meta), encoding="utf-8")

    assert service_log.capacity_observation() == (2, 112)


class _CapacityWriter:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def __call__(self, **kwargs):
        self.calls.append(dict(kwargs))
        return {"action": "created", **kwargs}


def test_monitor_reports_healthy_observation_when_spool_recovers(monkeypatch):
    """触顶写 exhausted，容量回落后同一观测者写 healthy（告警可收口）。"""

    writer = _CapacityWriter()
    supervisor = monitor.Supervisor(
        node_id="node-abc", roles=(), clock=lambda: 1000.0, platform_writer=writer,
    )
    monkeypatch.setattr(service_log, "capacity_observation", lambda: (256, 0))
    supervisor._evaluate_service_log_capacity()
    assert writer.calls[-1]["observed_state"] == "budget_exceeded"
    assert writer.calls[-1]["rule_id"] == "service_log_capacity"

    monkeypatch.setattr(service_log, "capacity_observation", lambda: (10, 1024))
    supervisor._evaluate_service_log_capacity()
    assert writer.calls[-1]["observed_state"] == "healthy"


def test_monitor_capacity_observation_skips_without_writer_or_dsn(monkeypatch):
    """没有写者/DSN 的单测环境整段惰性，不碰库也不建告警。"""

    called: list[int] = []
    monkeypatch.setattr(
        service_log, "capacity_observation", lambda: called.append(1) or (0, 0)
    )
    supervisor = monitor.Supervisor(node_id="node-abc", roles=(), clock=lambda: 1000.0)
    assert supervisor._evaluate_service_log_capacity() == []
    assert called == []

def test_monitor_writes_healthy_without_reading_alerts(monkeypatch):
    """重启后闸门没有历史：不读 dfc_alert（监护角色无 SELECT），直接写健康观测，
    库函数对不存在的活动段返回 none，属幂等安全 no-op。"""

    writer = _CapacityWriter()
    supervisor = monitor.Supervisor(
        node_id="node-abc",
        roles=(),
        clock=lambda: 1000.0,
        platform_writer=writer,
        dsn="postgresql://monitor@example/dfc",
    )

    def _no_db(*a, **k):
        raise AssertionError("监护角色不应读取 dfc_alert")

    monkeypatch.setattr(monitor.psycopg, "connect", _no_db)
    monkeypatch.setattr(service_log, "capacity_observation", lambda: (10, 1024))

    supervisor._evaluate_service_log_capacity()

    assert supervisor._capacity_gate.active is False
    assert writer.calls[-1]["observed_state"] == "healthy"
