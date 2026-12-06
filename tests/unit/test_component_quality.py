"""组件状态判定的纯单测（契约 §9.17.4）：不连库、不起 HTTP、不看真实主机。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dfc.cli import monitor
from dfc.services.system import components as comp, self_status

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _row(**overrides):
    row = {
        "component": "dfc-api", "node_id": None, "instance_id": "inv-1",
        "liveness": "alive", "readiness": "unknown",
        "observed_at": NOW - timedelta(seconds=5),
        "received_at": NOW - timedelta(seconds=5),
        "last_seen_at": NOW - timedelta(seconds=5),
        "evidence_source": "systemd", "quality": "valid",
        "quality_reason": None, "reason_code": None, "evidence_revision": 7,
    }
    row.update(overrides)
    return row


def test_fresh_alive_stays_valid():
    item = comp.evaluate_row(_row(), NOW)
    assert (item["liveness"], item["quality"], item["stale"]) == ("alive", "valid", False)
    assert item["age_sec"] == 5
    assert item["evidence_revision"] == 7
    assert isinstance(item["observed_at"], str)
    assert item["last_seen_at"] is not None


def test_old_alive_degrades_to_unknown_but_keeps_last_seen():
    item = comp.evaluate_row(
        _row(observed_at=NOW - timedelta(seconds=comp.MAX_AGE_SECONDS + 20)), NOW,
    )
    assert (item["liveness"], item["readiness"], item["quality"]) == ("unknown", "unknown", "unknown")
    assert item["reason_code"] == "stale" and item["stale"] is True
    # 水位保留：last_seen_at 取存储值，不被降级改写，也不等于失效的 observed_at
    assert item["last_seen_at"] is not None
    assert item["last_seen_at"] != item["observed_at"]


def test_exited_is_terminal():
    item = comp.evaluate_row(
        _row(liveness="exited", observed_at=NOW - timedelta(seconds=900)), NOW,
    )
    assert (item["liveness"], item["quality"], item["stale"]) == ("exited", "valid", False)


def test_future_observation_is_clock_skew():
    item = comp.evaluate_row(
        _row(observed_at=NOW + timedelta(seconds=comp.CLOCK_SKEW_SECONDS + 30)), NOW,
    )
    assert item["liveness"] == "unknown" and item["reason_code"] == "clock_skew"


def test_valid_without_observed_at_is_invalid_sample():
    item = comp.evaluate_row(_row(observed_at=None, last_seen_at=None), NOW)
    assert item["quality"] == "unknown" and item["reason_code"] == "invalid_sample"
    assert item["age_sec"] is None


def test_unknown_row_keeps_its_reason():
    item = comp.evaluate_row(
        _row(liveness="unknown", quality="unknown", observed_at=None,
             quality_reason="unit 未登记", reason_code="unit_not_found"), NOW,
    )
    assert item["quality"] == "unknown" and item["reason_code"] == "unit_not_found"
    assert item["quality_reason"] == "unit 未登记" and item["stale"] is False


def test_evidence_rejects_contradictions():
    with pytest.raises(ValueError):
        comp.Evidence(liveness="exited", readiness="ready", observed_at=NOW)
    with pytest.raises(ValueError):
        comp.Evidence(liveness="unknown", quality="unknown")
    with pytest.raises(ValueError):
        comp.Evidence(liveness="alive")


def test_as_row_advances_last_seen_only_for_trusted_evidence():
    row = comp.Evidence(liveness="alive", observed_at=NOW).as_row(
        component="dfc-api", scope="service", node_id=None, received_at=NOW,
    )
    assert row[8] == NOW
    row = comp.unknown("unit_not_found", "没有证据").as_row(
        component="dfc-api", scope="service", node_id=None, received_at=NOW,
    )
    assert row[8] is None and row[4] == "unknown" and row[10] == "unknown"


@pytest.mark.parametrize(
    ("stored_boot", "stored_seq", "boot", "seq", "expected"),
    [
        (None, None, "b1", 1, True),
        ("b1", 5, "b1", 6, True),
        ("b1", 5, "b1", 5, False),
        ("b1", 5, "b1", 4, False),
        ("b1", 5, "b2", 1, True),
        ("b1", 5, "b1", 1, False),
        ("b2", 1, "b1", 2, False),
    ],
)
def test_accept_generation(stored_boot, stored_seq, boot, seq, expected):
    assert comp.accept_generation(stored_boot, stored_seq, boot, seq) is expected


def test_process_snapshot_distinguishes_omitted_from_empty():
    usable, parsed, reason = comp._parse_process_snapshot(None)
    assert usable is False and parsed == {} and reason
    usable, parsed, reason = comp._parse_process_snapshot([])
    assert usable is True and parsed == {} and reason is None


def test_process_snapshot_rejects_illegal_rows():
    for bad in ("not-a-list", [{"component": "worker"}], [{"component": "worker", "pid": 0}],
                [{"component": "unknown", "pid": 12}], [42]):
        usable, parsed, reason = comp._parse_process_snapshot(bad)
        assert usable is False and parsed == {} and reason


def test_node_evidence_maps_worker_report_nats():
    evidence = comp._node_evidence(
        boot_id="b1", observed_at=NOW,
        processes=[{"component": "report", "pid": 100}, {"component": "worker", "pid": 200}],
        clock_skew=False,
    )
    assert evidence["report"].instance_id == "b1:100"
    assert evidence["worker"].liveness == "alive"
    assert evidence["nats"].liveness == "unknown"
    assert evidence["nats"].reason_code == "process_not_running"


def test_node_evidence_clock_skew_poisons_whole_sample():
    evidence = comp._node_evidence(
        boot_id="b1", observed_at=NOW, processes=[{"component": "worker", "pid": 200}],
        clock_skew=True,
    )
    assert {item.liveness for item in evidence.values()} == {"unknown"}
    assert {item.reason_code for item in evidence.values()} == {"clock_skew"}


def test_systemctl_show_parsing():
    output = (
        "Id=dfc-api.service\nLoadState=loaded\nActiveState=active\nMainPID=4242\n"
        "InvocationID=abc\nResult=success\n\n"
        "Id=dfc-sched.service\nLoadState=not-found\nActiveState=inactive\nMainPID=0\n"
    )
    blocks = comp._parse_systemctl_show(output)
    assert blocks["dfc-api.service"]["MainPID"] == "4242"
    assert blocks["dfc-sched.service"]["LoadState"] == "not-found"
    assert comp._parse_systemd_time("Thu 2026-01-01 12:00:00 UTC") == NOW
    assert comp._parse_systemd_time("n/a") is None


def test_systemd_alive_and_exit_facts():
    alive = comp.HostSource._from_systemd(
        "dfc-api",
        {"Id": "dfc-api.service", "LoadState": "loaded", "ActiveState": "active",
         "MainPID": "4242", "InvocationID": "abc"},
    )
    assert alive.liveness == "alive" and alive.instance_id == "abc"
    exited = comp.HostSource._from_systemd(
        "dfc-api",
        {"Id": "dfc-api.service", "LoadState": "loaded", "ActiveState": "failed", "MainPID": "0",
         "Result": "exit-code", "ExecMainStatus": "1",
         "ExecMainExitTimestamp": "Thu 2026-01-01 11:00:00 UTC"},
    )
    assert exited.liveness == "exited" and "ExecMainStatus=1" in (exited.quality_reason or "")
    unclear = comp.HostSource._from_systemd(
        "dfc-api",
        {"Id": "dfc-api.service", "LoadState": "loaded", "ActiveState": "inactive",
         "MainPID": "0", "Result": "success"},
    )
    assert unclear.liveness == "unknown" and unclear.reason_code == "no_exit_evidence"
    missing = comp.HostSource._from_systemd(
        "dfc-api", {"Id": "dfc-api.service", "LoadState": "not-found", "ActiveState": "inactive"},
    )
    assert missing.liveness == "unknown" and missing.reason_code == "unit_not_found"


def test_proc_scan_reads_fake_proc_tree(tmp_path):
    for entry, cmdline in {
        "101": b"python\x00-m\x00dfc.cli.monitor\x00",
        "202": b"python\x00-m\x00dfc.app\x00",
        "303": b"postgres\x00",
    }.items():
        directory = tmp_path / entry
        directory.mkdir()
        (directory / "cmdline").write_bytes(cmdline)
    assert comp._scan_proc(str(tmp_path)) == {"dfc-monitor": 101, "dfc-api": 202}
    collected = comp.HostSource(probe_root=str(tmp_path)).collect()
    assert collected["dfc-api"].liveness == "alive"
    assert collected["dfc-scheduler"].reason_code == "no_process_evidence"


def test_self_reported_upserts_guard_exit_by_instance() -> None:
    """自报写入的两份 SQL 都必须按实例绑定 `exited`（§9.17.4 退出证据）。

    表只有一行/组件，老进程晚到的关闭事实若无条件覆盖，会把还活着的当前实例
    写成「已退出」。两份 upsert（api 侧 `self_status` 与 monitor 自己那份）必须
    同口径，否则两条写入路径的乱序行为会不一致。
    """

    statements = (
        self_status._UPSERT,
        monitor._COMPONENT_SELF_UPSERT,
    )
    for sql in statements:
        assert "EXCLUDED.liveness <> 'exited'" in sql, sql
        assert "public.dfc_component_status.instance_id = EXCLUDED.instance_id" in sql, sql


def test_service_upsert_binds_exactly_the_placeholders_it_declares():
    """R05：`_SERVICE_UPSERT` 只留 11 个参数位，采集必须按位绑定，不能把 15 值整行塞进去。

    以前的写法把 `Evidence.as_row()` 的 15 元组直接 `executemany` 进去，真实 PG 会以
    「11 个占位符收到 15 个参数」失败，而只读 seed 行的 HTTP 测试发现不了。
    """
    import asyncio

    class _FakeDb:
        def __init__(self) -> None:
            self.rows: list[tuple] = []

        async def executemany(self, sql, rows):
            assert sql is comp._SERVICE_UPSERT
            self.rows.extend(rows)

        async def fetch_value(self, _sql):
            return 1

    db = _FakeDb()
    evidence = {
        name: comp.Evidence(liveness="alive", observed_at=NOW, instance_id="inv-1")
        for name in comp.SERVICE_COMPONENTS
    }
    asyncio.run(comp._persist_service(db, evidence, received_at=NOW))

    placeholders = comp._SERVICE_UPSERT.count("%s")
    assert placeholders == 11
    assert len(db.rows) == len(comp.SERVICE_COMPONENTS)
    for row in db.rows:
        assert len(row) == placeholders
        assert row[0] in comp.SERVICE_COMPONENTS
