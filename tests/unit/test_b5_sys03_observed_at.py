"""SYS03 回归：systemd 现役事实的 ``observed_at`` 不能取单元启动时刻。

审查原文（`docs/impl/full-repository-audit-2026-12-06.md:368`）：

    `dfc/services/system/components.py:239,472` 将 systemd ExecMainStartTimestamp
    当 observed_at；健康长跑服务超过 180 秒且没有更好自报时可变 unknown。

口径：

1. ``ActiveState``/``MainPID`` 是**本轮采集**读到的事实，``observed_at`` 必须是
   「我们何时确认」，即采集时刻；否则任何活了超过 ``MAX_AGE_SECONDS``(180s) 的
   健康服务都会被 :func:`evaluate_row` 降级成 ``unknown``/``stale``。
2. ``ExecMainStartTimestamp`` 只作兜底：调用方不给采集时刻时才用启动时刻，
   并且 ``evidence_source`` 必须显式标明这条时间是启动时刻（``systemd_start``），
   不能伪装成一次新的读取。
3. 退出事实（``exited``）仍用 ``ExecMainExitTimestamp``——那是终态事实，
   读侧本来就不按年龄降级（:419）。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from dfc.services.system import components as comp

NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
#: 十天前启动、至今健康的单元：真实 systemd 上的常态。
STARTED = NOW - timedelta(days=10)
START_TEXT = "Wed 2026-11-26 12:00:00 UTC"


def _facts(**overrides: str) -> dict[str, str]:
    facts = {
        "Id": "dfc-api.service",
        "LoadState": "loaded",
        "ActiveState": "active",
        "SubState": "running",
        "MainPID": "4242",
        "InvocationID": "inv-1",
        "Result": "success",
        "ExecMainStatus": "0",
        "ExecMainExitTimestamp": "",
        "ExecMainStartTimestamp": START_TEXT,
    }
    facts.update(overrides)
    return facts


def _row(evidence: comp.Evidence) -> dict[str, object]:
    """把一条证据折算成 :func:`evaluate_row` 吃的「最新事实」行。"""
    return {
        "component": "dfc-api",
        "node_id": None,
        "instance_id": evidence.instance_id,
        "liveness": evidence.liveness,
        "readiness": evidence.readiness,
        "observed_at": evidence.observed_at,
        "received_at": NOW,
        "last_seen_at": evidence.observed_at,
        "evidence_source": evidence.evidence_source,
        "quality": evidence.quality,
        "quality_reason": evidence.quality_reason,
        "reason_code": evidence.reason_code,
        "evidence_revision": 1,
    }


def test_alive_service_observed_at_is_collection_time_not_start_time() -> None:
    evidence = comp.HostSource._from_systemd("dfc-api", _facts(), checked_at=NOW)
    assert evidence.liveness == "alive"
    assert comp._as_utc(evidence.observed_at) == NOW, (
        "observed_at 必须是本轮采集时刻，不是 ExecMainStartTimestamp"
    )
    # 启动时刻仍可从事实里解析出来，但不参与当前性判定
    assert comp._parse_systemd_time(START_TEXT) == STARTED
    assert evidence.evidence_source == "systemd"


def test_long_running_healthy_service_is_not_degraded_to_unknown() -> None:
    """红：修前 age=864000s>180s → evaluate_row 把 alive 降级成 unknown/stale。"""
    evidence = comp.HostSource._from_systemd("dfc-api", _facts(), checked_at=NOW)
    projection = comp.evaluate_row(_row(evidence), NOW)
    assert projection["liveness"] == "alive"
    assert projection["stale"] is False
    assert projection["reason_code"] is None
    assert projection["age_sec"] == 0


def test_start_time_is_fallback_only_and_marked_as_such() -> None:
    """不给采集时刻时才退到启动时刻，且来源显式标成 ``systemd_start``。"""
    fallback = comp.HostSource._from_systemd("dfc-api", _facts())
    assert comp._as_utc(fallback.observed_at) == STARTED
    assert fallback.evidence_source == "systemd_start"
    assert "启动" in (fallback.quality_reason or "") or "systemd" in (
        fallback.evidence_source
    )


def test_activating_with_main_pid_uses_collection_time() -> None:
    evidence = comp.HostSource._from_systemd(
        "dfc-scheduler", _facts(ActiveState="activating"), checked_at=NOW,
    )
    assert evidence.liveness == "alive" and evidence.reason_code == "unit_starting"
    assert comp._as_utc(evidence.observed_at) == NOW
    assert comp.evaluate_row(_row(evidence), NOW)["stale"] is False


def test_exit_fact_still_uses_exit_timestamp() -> None:
    exit_at = datetime(2026, 12, 6, 11, 0, 0, tzinfo=timezone.utc)
    evidence = comp.HostSource._from_systemd(
        "dfc-resource",
        _facts(ActiveState="failed", MainPID="0", Result="exit-code",
               ExecMainStatus="1", ExecMainExitTimestamp="Sun 2026-12-06 11:00:00 UTC"),
        checked_at=NOW,
    )
    assert evidence.liveness == "exited"
    assert comp._as_utc(evidence.observed_at) == exit_at
    assert evidence.evidence_source == "systemd"
    # exited 是终态，读侧不因年龄降级
    projection = comp.evaluate_row(_row(evidence), NOW)
    assert projection["liveness"] == "exited" and projection["stale"] is False


def test_collect_uses_one_timestamp_for_the_whole_round(monkeypatch) -> None:
    facts = {unit: _facts(Id=unit, MainPID="4242")
             for unit in comp._SYSTEMD_UNITS.values()}
    monkeypatch.setattr(
        comp.HostSource, "_systemd_facts", lambda self: facts,
    )
    monkeypatch.setattr(comp.timeutil, "utcnow", lambda: NOW)
    collected = comp.HostSource().collect()
    assert set(collected) == set(comp.SERVICE_COMPONENTS)
    assert {comp._as_utc(item.observed_at) for item in collected.values()} == {NOW}
    assert {item.evidence_source for item in collected.values()} == {"systemd"}
    # 显式传入的采集时刻优先于「现在」
    later = NOW + timedelta(seconds=5)
    explicit = comp.HostSource().collect(checked_at=later)
    assert {comp._as_utc(item.observed_at) for item in explicit.values()} == {later}
