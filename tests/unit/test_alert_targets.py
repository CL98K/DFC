"""§6.3 五类平台告警目标真实探测（``dfc/services/system/alert_targets.py``）。

覆盖规则（``docs/design/可观测性.md:216-233``）：

* identity / backup_chain / broker / host_budget / sampler 各有 happy path；
* 事实源缺失、不可读、空、缺行、字段类型不对 —— 一律 ``unknown`` + 闭集
  ``reason_code``，**绝不** ``healthy``（「看不见」不等于「活着」）；
* 阈值边界：sampler 恰好 180s / 恰好 2 次失败、backup 恰好 900s、host_budget
  恰好满载，均为边界内的判定，略超才降级；
* 一条真连 PG 的往返（``DFC_TEST_DB=dfc_test_t132``、``DFC_PGPW=111111``，
  由 ``tests/conftest.py::migrated_dsn`` 建库重放 schema）。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dfc.cli import monitor
from dfc.services.monitor import facts as monitor_facts
from dfc.services.system import alert_targets as targets

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)
NODE_ID = "node-alert-t132"


# ── 断言工具 ──────────────────────────────────────────────────────────────
def assert_closed(kind: str, out: dict[str, Any]) -> None:
    """所有结果必须形状正确、reason_code 落在该 kind 的闭集内。"""

    assert set(out) == {"status", "reason_code", "observed_at", "evidence"}
    assert out["status"] in targets.STATUSES
    assert out["reason_code"] in targets.reason_codes(kind), out
    assert isinstance(out["observed_at"], str) and out["observed_at"]
    assert isinstance(out["evidence"], dict)
    if out["status"] == targets.STATUS_UNKNOWN:
        assert out["reason_code"] != targets.REASON_HEALTHY
    if out["status"] == targets.STATUS_HEALTHY:
        assert out["reason_code"] == targets.REASON_HEALTHY


def identity_fact(
    node_id: str = NODE_ID,
    *,
    active: int = 2,
    total: int | None = None,
    revoked_at: datetime | None = None,
) -> dict[str, Any]:
    return {
        "node_id": node_id,
        "active_identities": active,
        "total_identities": active if total is None else total,
        "last_revoked_at": revoked_at,
    }


def budget_fact(
    node_id: str = NODE_ID,
    *,
    quota: int = 4,
    running: int = 3,
    sampled_at: datetime | None = NOW,
    resource: str = "exec_slots",
) -> dict[str, Any]:
    return {
        "node_id": node_id,
        "resource": resource,
        "quota": quota,
        "running": running,
        "sampled_at": sampled_at,
    }


def backup_fact(
    *,
    state: str = "ok",
    age: int | None = 30,
    retention_age: int | None = 3,
    drill_ok: bool | None = True,
) -> dict[str, Any]:
    return {
        "state": state,
        "last_success_at": NOW - timedelta(seconds=age) if age is not None else None,
        "age_seconds": age,
        "rpo_target_seconds": 900,
        "retention_days": 30,
        "retention_age_days": retention_age,
        "drill_at": NOW - timedelta(days=1),
        "drill_verified_ok": drill_ok,
        "evidence_revision": age or 0,
    }


# ── 闭集与形状 ────────────────────────────────────────────────────────────
def test_kind_and_reason_code_sets_are_closed() -> None:
    assert set(targets.TARGET_KINDS) == set(targets.REASON_CODES) == set(targets.PROBES)
    assert set(targets.TARGET_KINDS) == {
        "identity",
        "backup_chain",
        "broker",
        "host_budget",
        "sampler",
    }
    for kind, codes in targets.REASON_CODES.items():
        assert targets.COMMON_REASON_CODES <= codes, kind
        assert targets.REASON_HEALTHY in codes, kind
        assert codes <= targets.KNOWN_REASON_CODES
    # 非公共原因不跨类复用（避免把「备份断链」写成「身份撤销」）。
    for kind, codes in targets.REASON_CODES.items():
        extra = codes - targets.COMMON_REASON_CODES
        others = targets.KNOWN_REASON_CODES - codes
        assert not (extra & others), (kind, extra & others)
    assert targets.probe_for("sampler") is targets.probe_sampler
    with pytest.raises(targets.TargetProbeError):
        targets.probe_for("not_a_kind")


def test_validate_result_rejects_tampering() -> None:
    good = targets.probe_broker()
    assert targets.validate_result(good, kind="broker") == good
    with pytest.raises(targets.TargetProbeError):
        targets.validate_result({**good, "reason_code": "made_up"}, kind="broker")
    with pytest.raises(targets.TargetProbeError):
        targets.validate_result(
            {**good, "status": "unknown", "reason_code": "healthy"}, kind="broker"
        )
    with pytest.raises(targets.TargetProbeError):
        targets.validate_result({**good, "status": "healthy", "reason_code": "source_unreadable"})
    with pytest.raises(targets.TargetProbeError):
        targets.validate_result({"status": "healthy"})


# ── identity ──────────────────────────────────────────────────────────────
def test_identity_happy_path() -> None:
    out = targets.probe_identity(NODE_ID, facts=[identity_fact(active=2)], now=NOW)
    assert_closed("identity", out)
    assert out["status"] == targets.STATUS_HEALTHY
    assert out["evidence"]["active_identities"] == 2


def test_identity_revoked_all_is_degraded() -> None:
    out = targets.probe_identity(
        NODE_ID, facts=[identity_fact(active=0, total=1)], now=NOW
    )
    assert_closed("identity", out)
    assert out["status"] == targets.STATUS_DEGRADED
    assert out["reason_code"] == "identity_revoked_all"


def test_identity_missing_row_is_unknown_not_healthy() -> None:
    out = targets.probe_identity(
        NODE_ID, facts=[identity_fact("node-other", active=3)], now=NOW
    )
    assert_closed("identity", out)
    assert out["status"] == targets.STATUS_UNKNOWN
    assert out["reason_code"] == "identity_not_registered"


def test_identity_missing_or_wrong_typed_field_is_unknown() -> None:
    """旧实现 ``int(... or 0)`` 会把缺失字段折成 0 并误报 fault；现在必须 unknown。"""

    for bad in (
        {"node_id": NODE_ID},
        {"node_id": NODE_ID, "active_identities": None},
        {"node_id": NODE_ID, "active_identities": "3"},
        {"node_id": NODE_ID, "active_identities": -1},
        {"node_id": NODE_ID, "active_identities": True},
    ):
        out = targets.probe_identity(NODE_ID, facts=[bad], now=NOW)
        assert_closed("identity", out)
        assert out["status"] == targets.STATUS_UNKNOWN, bad
        assert out["reason_code"] == "source_malformed", bad


def test_identity_source_failure_modes() -> None:
    assert targets.probe_identity(NODE_ID, now=NOW)["reason_code"] == "source_not_configured"

    def boom() -> list[dict[str, Any]]:
        raise RuntimeError("db down")

    out = targets.probe_identity(NODE_ID, reader=boom, now=NOW)
    assert_closed("identity", out)
    assert out["reason_code"] == "source_unreadable"
    assert out["evidence"]["error_type"] == "RuntimeError"

    out = targets.probe_identity(NODE_ID, reader=lambda: None, now=NOW)
    assert out["reason_code"] == "source_unavailable"
    out = targets.probe_identity(NODE_ID, facts="not-a-sequence", now=NOW)
    assert out["reason_code"] == "source_malformed"


def test_identity_requires_node_id() -> None:
    out = targets.probe_identity("", facts=[], now=NOW)
    assert out["status"] == targets.STATUS_UNKNOWN
    assert out["reason_code"] == "source_malformed"


# ── backup_chain ─────────────────────────────────────────────────────────
def test_backup_chain_happy_path_and_retention_evidence() -> None:
    out = targets.probe_backup_chain(facts=backup_fact(age=30), now=NOW)
    assert_closed("backup_chain", out)
    assert out["status"] == targets.STATUS_HEALTHY
    assert out["evidence"]["retention_window_ok"] is True
    assert out["evidence"]["drill_verified_ok"] is True


@pytest.mark.parametrize(
    ("age", "status", "reason"),
    [
        (899, targets.STATUS_HEALTHY, targets.REASON_HEALTHY),
        (900, targets.STATUS_HEALTHY, targets.REASON_HEALTHY),
        (901, targets.STATUS_DEGRADED, "backup_rpo_exceeded"),
    ],
)
def test_backup_chain_rpo_boundary(age: int, status: str, reason: str) -> None:
    out = targets.probe_backup_chain(facts=backup_fact(age=age), now=NOW)
    assert_closed("backup_chain", out)
    assert (out["status"], out["reason_code"]) == (status, reason)


def test_backup_missing_is_unknown_not_chain_lost() -> None:
    out = targets.probe_backup_chain(facts=backup_fact(state="missing", age=None), now=NOW)
    assert_closed("backup_chain", out)
    assert out["status"] == targets.STATUS_UNKNOWN
    assert out["reason_code"] == "backup_no_success"


def test_backup_stale_without_age_still_marks_rpo_breach() -> None:
    """事实源已判定 stale 时，缺 age_seconds 不能退回 unknown（否则漏报断链）。"""

    out = targets.probe_backup_chain(facts={"state": "stale"}, now=NOW)
    assert_closed("backup_chain", out)
    assert (out["status"], out["reason_code"]) == (
        targets.STATUS_DEGRADED,
        "backup_rpo_exceeded",
    )
    assert out["evidence"]["age_seconds"] is None


def test_backup_ok_without_age_uses_authoritative_state() -> None:
    """事实源明确 ok 时，缺 age 只降低证据完整度，不编造年龄。"""

    out = targets.probe_backup_chain(facts={"state": "ok"}, now=NOW)
    assert_closed("backup_chain", out)
    assert out["status"] == targets.STATUS_HEALTHY
    assert out["evidence"]["age_seconds"] is None


def test_backup_malformed_never_healthy() -> None:
    for bad in (
        {},
        {"state": "weird", "age_seconds": 5},
        {"state": None, "age_seconds": 1},
        {"state": "ok", "age_seconds": -1},
        {"state": 123},
    ):
        out = targets.probe_backup_chain(facts=bad, now=NOW)
        assert_closed("backup_chain", out)
        assert out["status"] == targets.STATUS_UNKNOWN, bad
        assert out["reason_code"] == "source_malformed", bad


# ── broker ───────────────────────────────────────────────────────────────
def test_broker_without_trusted_source_is_unknown() -> None:
    out = targets.probe_broker(now=NOW)
    assert_closed("broker", out)
    assert out["status"] == targets.STATUS_UNKNOWN
    assert out["reason_code"] == "broker_no_trusted_source"


def test_broker_metering_and_budget_boundary() -> None:
    missing = targets.probe_broker(
        facts={"quota": 0, "used": 0, "unit": ""}, now=NOW
    )
    assert_closed("broker", missing)
    assert missing["reason_code"] == "broker_metering_missing"

    healthy = targets.probe_broker(
        facts={"quota": 100, "used": 99, "unit": "executions"}, now=NOW
    )
    assert_closed("broker", healthy)
    assert healthy["status"] == targets.STATUS_HEALTHY

    at_limit = targets.probe_broker(
        facts={"quota": 100, "used": 100, "unit": "executions"}, now=NOW
    )
    assert_closed("broker", at_limit)
    assert at_limit["status"] == targets.STATUS_DEGRADED
    assert at_limit["reason_code"] == "broker_budget_exceeded"

    rejected = targets.probe_broker(
        facts={
            "quota": 100,
            "used": 10,
            "unit": "executions",
            "write_rejected": True,
        },
        now=NOW,
    )
    assert rejected["reason_code"] == "broker_write_rejected"


# ── host_budget ──────────────────────────────────────────────────────────
def test_host_budget_happy_path() -> None:
    out = targets.probe_host_budget(NODE_ID, facts=[budget_fact(running=3)], now=NOW)
    assert_closed("host_budget", out)
    assert out["status"] == targets.STATUS_HEALTHY


def test_host_budget_full_and_over_boundary() -> None:
    full = targets.probe_host_budget(NODE_ID, facts=[budget_fact(running=4)], now=NOW)
    assert_closed("host_budget", full)
    assert (full["status"], full["reason_code"]) == (
        targets.STATUS_DEGRADED,
        "host_budget_at_capacity",
    )
    over = targets.probe_host_budget(NODE_ID, facts=[budget_fact(running=5)], now=NOW)
    assert (over["status"], over["reason_code"]) == (
        targets.STATUS_DEGRADED,
        "host_budget_exceeded",
    )
    assert over["evidence"]["over_by"] == 1


def test_host_budget_missing_metering_is_unknown_not_zero() -> None:
    cases = (
        budget_fact(sampled_at=None),
        budget_fact(quota=0),
        budget_fact(running=-1),
        budget_fact(quota="4"),  # type: ignore[arg-type]
        budget_fact(running=3.5),  # type: ignore[arg-type]
    )
    for fact in cases:
        out = targets.probe_host_budget(NODE_ID, facts=[fact], now=NOW)
        assert_closed("host_budget", out)
        assert out["status"] == targets.STATUS_UNKNOWN, fact
        assert out["reason_code"] in {
            "host_budget_metering_missing",
            "source_malformed",
        }, fact


def test_host_budget_unregistered_node_is_unknown() -> None:
    out = targets.probe_host_budget(
        "node-other", facts=[budget_fact(NODE_ID)], now=NOW
    )
    assert_closed("host_budget", out)
    assert out["reason_code"] == "host_budget_not_registered"
    # 资源不匹配同样视为「没有这条计量」。
    out = targets.probe_host_budget(
        NODE_ID, facts=[budget_fact(resource="memory_mb")], now=NOW
    )
    assert out["reason_code"] == "host_budget_not_registered"


# ── sampler ──────────────────────────────────────────────────────────────
def test_sampler_fresh_and_boundaries() -> None:
    fresh = targets.probe_sampler(
        "dependency_probe", last_success_at=NOW - timedelta(seconds=10), now=NOW
    )
    assert_closed("sampler", fresh)
    assert fresh["status"] == targets.STATUS_HEALTHY

    at_window = targets.probe_sampler(
        "dependency_probe", last_success_at=NOW - timedelta(seconds=180), now=NOW
    )
    assert at_window["status"] == targets.STATUS_HEALTHY

    stale = targets.probe_sampler(
        "dependency_probe", last_success_at=NOW - timedelta(seconds=181), now=NOW
    )
    assert_closed("sampler", stale)
    assert (stale["status"], stale["reason_code"]) == (
        targets.STATUS_UNKNOWN,
        "sampler_stale",
    )


def test_sampler_failure_threshold_boundary() -> None:
    two = targets.probe_sampler(
        "platform_facts", last_success_at=NOW, failures=2, now=NOW
    )
    assert two["status"] == targets.STATUS_HEALTHY
    three = targets.probe_sampler(
        "platform_facts", last_success_at=NOW, failures=3, now=NOW
    )
    assert_closed("sampler", three)
    assert (three["status"], three["reason_code"]) == (
        targets.STATUS_UNKNOWN,
        "sampler_failures",
    )


def test_sampler_without_anchor_is_unknown_and_reader_failure() -> None:
    out = targets.probe_sampler("node_component_scan", now=NOW)
    assert_closed("sampler", out)
    assert out["status"] == targets.STATUS_UNKNOWN
    assert out["reason_code"] == "sampler_stale"

    def boom() -> Any:
        raise ValueError("state missing")

    out = targets.probe_sampler("node_component_scan", reader=boom, now=NOW)
    assert out["reason_code"] == "source_unreadable"
    out = targets.probe_sampler("node_component_scan", reader=lambda: None, now=NOW)
    assert out["reason_code"] == "source_unavailable"


# ── 采样快照 ─────────────────────────────────────────────────────────────
def test_snapshot_covers_all_five_kinds() -> None:
    facts = {
        "identity": [identity_fact(active=1)],
        "backup": backup_fact(age=30),
        "host_budget": [budget_fact(running=2)],
    }
    broker = {"quota": 10, "used": 2, "unit": "executions", "sampled_at": NOW}
    snap = targets.probe_snapshot(
        facts=facts,
        broker_facts=broker,
        sampler_state={
            "dependency_probe": {"last_success_at": NOW, "failures": 0},
            "platform_facts": {"last_success_at": NOW, "failures": 0},
        },
        now=NOW,
    )
    assert snap["source"]["status"] == targets.STATUS_HEALTHY
    assert set(snap["targets"]) == set(targets.TARGET_KINDS)
    assert [r["status"] for r in snap["targets"]["identity"]] == [targets.STATUS_HEALTHY]
    assert [r["status"] for r in snap["targets"]["host_budget"]] == [
        targets.STATUS_HEALTHY
    ]
    assert [r["status"] for r in snap["targets"]["broker"]] == [targets.STATUS_HEALTHY]
    assert all(
        r["status"] == targets.STATUS_HEALTHY
        for r in snap["targets"]["sampler"]
    )
    for kind, results in snap["targets"].items():
        for out in results:
            assert_closed(kind, out)


def test_snapshot_without_facts_is_never_healthy() -> None:
    snap = targets.probe_snapshot(
        sampler_state={"platform_facts": {"last_success_at": NOW, "failures": 0}},
        now=NOW,
    )
    assert snap["source"]["status"] == targets.STATUS_UNKNOWN
    assert snap["source"]["reason_code"] == "source_not_configured"
    for kind, results in snap["targets"].items():
        # identity/host_budget 按节点枚举：没有事实就枚举不出目标，空列表不是健康，
        # 只是「没有可判定的目标」；backup_chain/broker 是全局目标，必须给出 unknown。
        if kind in {"identity", "host_budget"}:
            assert all(out["status"] == targets.STATUS_UNKNOWN for out in results), kind
            continue
        assert results, kind
        for out in results:
            assert_closed(kind, out)
            assert out["status"] == targets.STATUS_UNKNOWN, (kind, out)

    failed = targets.probe_snapshot(error=RuntimeError("db down"), now=NOW)
    assert failed["source"]["reason_code"] == "source_unreadable"
    assert failed["targets"]["backup_chain"][0]["reason_code"] == "source_unreadable"
    assert failed["targets"]["broker"][0]["reason_code"] == "source_unreadable"


# ── monitor 接线 ─────────────────────────────────────────────────────────
class RecordingWriter:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        return {"action": "created", "id": "alert000000000abc", "occurrence_count": 1}

    def rules(self) -> list[str]:
        return [str(call["rule_id"]) for call in self.calls]


def make_supervisor(facts_reader: Any = None) -> tuple[monitor.Supervisor, RecordingWriter]:
    writer = RecordingWriter()
    supervisor = monitor.Supervisor(
        node_id=NODE_ID,
        roles=(),
        clock=lambda: 1000.0,
        platform_writer=writer,
        platform_facts_reader=facts_reader,
    )
    return supervisor, writer


def test_monitor_evaluates_with_probe_and_records_snapshot() -> None:
    facts = {
        "identity": [identity_fact(active=0, total=1)],
        "backup": backup_fact(age=901),
        "host_budget": [budget_fact(quota=4, running=5)],
    }
    supervisor, writer = make_supervisor(lambda: facts)
    records = supervisor._evaluate_platform_targets()
    # 既有逻辑里硬预算闸门（running>=quota，立即 emit）先于软预算闸门，
    # 所以 running>quota 时只落 hard_exceeded 一条；此处不改既有行为。
    assert [r["rule"] for r in records] == [
        "identity_invalid",
        "backup_chain_invalid",
        "host_budget_hard_exceeded",
    ]
    snap = supervisor._alert_target_probes
    assert snap["source"]["status"] == targets.STATUS_HEALTHY
    assert snap["targets"]["identity"][0]["reason_code"] == "identity_revoked_all"
    assert snap["targets"]["backup_chain"][0]["reason_code"] == "backup_rpo_exceeded"
    assert snap["targets"]["host_budget"][0]["reason_code"] == "host_budget_exceeded"
    assert snap["targets"]["broker"][0]["reason_code"] == "broker_no_trusted_source"
    # 快照会出现在 report() 的采样输出里。
    report = supervisor.report(dry_run=True)
    assert report["alert_targets"]["targets"]["identity"][0]["status"] == "degraded"


def test_monitor_missing_identity_field_does_not_raise_or_fault() -> None:
    """旧实现 ``int(fact.get("active_identities") or 0)`` 会误报/抛异常。"""

    facts = {
        "identity": [{"node_id": NODE_ID, "total_identities": 1}],
        "backup": {"state": "missing"},
        "host_budget": [budget_fact(sampled_at=None)],
    }
    supervisor, writer = make_supervisor(lambda: facts)
    records = supervisor._evaluate_platform_targets()
    assert records == []
    assert writer.calls == []
    snap = supervisor._alert_target_probes["targets"]
    assert snap["identity"][0]["status"] == targets.STATUS_UNKNOWN
    assert snap["identity"][0]["reason_code"] == "source_malformed"
    assert snap["host_budget"][0]["status"] == targets.STATUS_UNKNOWN
    assert snap["backup_chain"][0]["status"] == targets.STATUS_UNKNOWN


def test_monitor_reader_failure_marks_source_unreadable() -> None:
    def boom() -> dict[str, Any]:
        raise RuntimeError("db down")

    supervisor, writer = make_supervisor(boom)
    supervisor._evaluate_platform_targets()
    assert writer.calls == []
    snap = supervisor._alert_target_probes
    assert snap["source"]["reason_code"] == "source_unreadable"
    assert snap["targets"]["backup_chain"][0]["reason_code"] == "source_unreadable"
    assert snap["targets"]["broker"][0]["reason_code"] == "source_unreadable"
    assert supervisor._platform_errors == 1


def test_monitor_report_before_any_sample_has_unknown_shape() -> None:
    supervisor, _ = make_supervisor()
    snap = supervisor.report(dry_run=True)["alert_targets"]
    assert snap["source"]["reason_code"] == "source_not_configured"
    for kind in ("broker", "backup_chain"):
        assert snap["targets"][kind][0]["status"] == targets.STATUS_UNKNOWN


def test_alert_target_kinds_match_alerts_platform_contract() -> None:
    from dfc.services.system import alerts as alerts_service

    assert set(targets.TARGET_KINDS) == set(alerts_service.PLATFORM_TARGET_PROBE_RULES)
    assert set(targets.TARGET_KINDS) <= set(alerts_service.PLATFORM_TARGET_KINDS)
    for kind in targets.TARGET_KINDS:
        probe = alerts_service.platform_target_probe(kind)
        out = (
            probe("x") if kind in {"identity", "host_budget", "sampler"} else probe()
        )
        assert out["status"] in targets.STATUSES


def test_alert_target_rules_are_registered() -> None:
    """每类目标登记的 rule_id 必须真在 ``PLATFORM_RULES`` 里，且 target_kind 对得上。

    broker 预算的三条规则在 ``PLATFORM_RULE_VERSION`` 3 登记（差异文档第 42 条），
    登记值只有 ``broker.primary`` 一个目标；monitor 侧还没有事实源，所以只登记、
    不接线评估。
    """

    from dfc.services.monitor import write as platform_write
    from dfc.services.system import alerts as alerts_service

    for kind, rules in alerts_service.PLATFORM_TARGET_PROBE_RULES.items():
        assert rules, kind
        for rule_id in rules:
            rule = platform_write.PLATFORM_RULES[rule_id]
            assert rule["target_kind"] == kind, (kind, rule_id)
    assert alerts_service.PLATFORM_TARGET_PROBE_RULES["broker"] == platform_write.BROKER_RULE_IDS
    assert platform_write.BROKER_RULE_IDS == (
        "broker_budget_exceeded",
        "broker_budget_hard_exceeded",
        "broker_unobserved",
    )


# ── 真连 PG（DFC_TEST_DB=dfc_test_t132 / DFC_PGPW=111111） ────────────────
def test_real_pg_probes_use_real_facts(migrated_dsn: str) -> None:
    """真实事实读取 → 探测：缺行/缺备份只能是 unknown，越界只能是 degraded。"""

    import psycopg

    node_id = "node-pg-t132"
    with psycopg.connect(migrated_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM public.dfc_backup_run")
        conn.execute("DELETE FROM public.dfc_backup_drill")
        conn.execute("DELETE FROM public.dfc_node WHERE id = %s", (node_id,))
        conn.execute(
            "INSERT INTO public.dfc_node"
            " (id, name, ip, status, registered_at, quota, running, sampled_at,"
            "  install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, %s, now(), %s, %s, now(), %s, %s, %s)",
            (node_id, "t132", "127.0.0.1", "online", 4, 5, "C:/dfc", "u", "p"),
        )
    try:
        facts = monitor_facts.read_platform_facts(migrated_dsn)

        # 没有任何成功备份行：事实是 missing，探测结论是 unknown（不是断链 fault）。
        assert facts["backup"]["state"] == "missing"
        backup = targets.probe_backup_chain(facts=facts["backup"])
        assert_closed("backup_chain", backup)
        assert (backup["status"], backup["reason_code"]) == (
            targets.STATUS_UNKNOWN,
            "backup_no_success",
        )

        # 真实 dfc_node 行：quota=4, running=5 → 越界 1。
        rows = {row["node_id"]: row for row in facts["host_budget"]}
        assert rows[node_id]["quota"] == 4
        assert rows[node_id]["running"] == 5
        host = targets.probe_host_budget(node_id, facts=facts["host_budget"])
        assert_closed("host_budget", host)
        assert (host["status"], host["reason_code"]) == (
            targets.STATUS_DEGRADED,
            "host_budget_exceeded",
        )
        assert host["evidence"]["over_by"] == 1

        # 身份行不存在 ≠ 健康：没有登记预期就没有目标，也绝不报 healthy。
        identity = targets.probe_identity(node_id, facts=facts["identity"])
        assert_closed("identity", identity)
        assert (identity["status"], identity["reason_code"]) == (
            targets.STATUS_UNKNOWN,
            "identity_not_registered",
        )
        assert node_id not in {row["node_id"] for row in facts["identity"]}
    finally:
        with psycopg.connect(migrated_dsn, autocommit=True) as conn:
            conn.execute("DELETE FROM public.dfc_node WHERE id = %s", (node_id,))