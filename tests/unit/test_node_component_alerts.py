"""节点组件监测：有界协调入口的判定层 + Supervisor 接线。

契约依据：``docs/design/接口契约.md:1949``「node_component 裁决（2026-12-04）」。

本文件覆盖裁决里能在**不连库**的层面验证的部分：

* 每组件独立判定 —— 三组件互不续绿，report 的新鲜度不能救别人；
* 非预期退出的 ``fault`` 只认独立 OS 监管证据，report 自报退出只能
  ``observation_unknown``；
* 恢复只提交单次新鲜正向证据，是否解除 ``fault`` 由库侧
  ``positive_streak`` 连续两次门控（此处断言「我们不自己解除」）；
* 维护意图（``maintenance`` / ``drain``）只结束匹配到的那个组件；
* Supervisor 每轮只消费一页、本地不存去重字典、读失败不阻塞监护。

「旧代次证据被拒」「两次正向才清 fault」「drain 不静音其它组件（落库）」在
``tests/integration/test_node_component_alerts_db.py`` 里用真实库验证。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dfc.cli import monitor
from dfc.services.monitor import components as component_alerts
from dfc.services.monitor import write as platform_write
from dfc.services.system import alerts as alert_service

NOW = datetime.now(timezone.utc).replace(microsecond=0)

@pytest.fixture(autouse=True)
def _freeze_component_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """把“现在”钉在 NOW。

    夹具行的 ``observed_at`` 是导入时刻的快照；全量长跑（>180s 失鲜门限）时，
    真实时钟前进会把本应“确定非预期失败”的行裁决成 ``observation_unknown``，
    让本文件的结果取决于跑多久。这里只冻结时钟，不放宽任何断言。
    """

    monkeypatch.setattr(monitor.timeutil, "utcnow", lambda: NOW)
UNAVAILABLE = "node_component_unavailable"
UNOBSERVED = "node_component_unobserved"
NODE_ID = "node-abc"
OTHER_NODE = "node-bbb"


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def row(
    component: str,
    *,
    node_id: str = NODE_ID,
    liveness: str = "alive",
    readiness: str = "ready",
    quality: str = "valid",
    quality_reason: str | None = None,
    evidence_source: str | None = "node_report",
    instance_id: str | None = "inst-1",
    evidence_revision: int | None = 7,
    observed_at: datetime | None = NOW,
    received_at: datetime | None = None,
    last_seen_at: datetime | None = None,
    intent: str | None = None,
    intent_instance_id: str | None = None,
) -> dict:
    """造一行 ``dfc_component_monitor_next_page`` 的返回行。"""

    seen = received_at if received_at is not None else observed_at
    return {
        "node_id": node_id,
        "component": component,
        "liveness": liveness,
        "readiness": readiness,
        "quality": quality,
        "quality_reason": quality_reason,
        "reason_code": None,
        "observed_at": observed_at,
        "received_at": seen,
        "last_seen_at": last_seen_at if last_seen_at is not None else seen,
        "evidence_source": evidence_source,
        "evidence_revision": evidence_revision,
        "instance_id": instance_id,
        "intent": intent,
        "intent_instance_id": intent_instance_id,
        "cursor_key": f"{node_id}.{component}",
        "round_no": 1,
        "page_rows": 1,
        "wrapped": True,
    }


def stale(component: str, **kwargs) -> dict:
    old = NOW - timedelta(seconds=component_alerts.NODE_COMPONENT_STALE_SECONDS + 220)
    return row(
        component,
        observed_at=old,
        received_at=old,
        last_seen_at=old,
        **kwargs,
    )


def page(*rows: dict, wrapped: bool = True, round_no: int = 1) -> dict:
    return {
        "rows": list(rows),
        "cursor_key": rows[-1]["cursor_key"] if rows else None,
        "round_no": round_no,
        "page_rows": len(rows),
        "wrapped": wrapped,
    }


def plan(page_rows: dict | list[dict], **kwargs):
    if isinstance(page_rows, dict) and "rows" in page_rows:
        plans = component_alerts.plan_component_page(page_rows, now=NOW, **kwargs)
        return plans[0] if len(plans) == 1 else plans
    return component_alerts.plan_component_alert(page_rows, now=NOW, **kwargs)


# ── ① 每组件独立判定：三组件互不续绿 ────────────────────────────────────


def test_three_components_never_extend_each_other() -> None:
    """report 新鲜、worker 陈旧、nats 从无证据：三者各自结论，互不续绿。"""

    plans = component_alerts.plan_component_page(
        page(
            row("report", instance_id="report-1"),
            stale("worker"),
            row(
                "nats",
                observed_at=None,
                received_at=None,
                last_seen_at=None,
                quality="unknown",
                quality_reason="从未收到 nats 观测",
                liveness="unknown",
                readiness="unknown",
            ),
        ),
        now=NOW,
    )
    by_component = {item["component"]: item for item in plans}

    # report 自己是健康的——但这不能让 worker/nats 跟着绿。
    assert by_component["report"]["observed_state"] == "healthy"
    assert by_component["worker"]["observed_state"] == "unknown"
    assert by_component["worker"]["rule_ids"] == (UNOBSERVED,)
    assert by_component["nats"]["observed_state"] == "unknown"
    assert by_component["nats"]["rule_ids"] == (UNOBSERVED,)
    # 没有一个「整节点」汇总键：三组件三条独立 target_id。
    assert {item["target_id"] for item in plans} == {
        f"node_component.{NODE_ID}.report",
        f"node_component.{NODE_ID}.worker",
        f"node_component.{NODE_ID}.nats",
    }


def test_fresh_report_alone_does_not_green_a_dead_worker() -> None:
    """report 活着 ≠ worker 活着：worker 缺证据仍是 observation_unknown。"""

    stale_worker = plan(stale("worker"))
    assert stale_worker is not None
    assert stale_worker["observed_state"] == "unknown"
    assert UNAVAILABLE not in stale_worker["rule_ids"]

    fresh_report = plan(row("report"))
    assert fresh_report is not None
    assert fresh_report["observed_state"] == "healthy"
    assert fresh_report["target_id"] != stale_worker["target_id"]


# ── ② 受限原始证据：非预期退出才 fault ──────────────────────────────────


def test_os_supervised_unexpected_exit_is_fault() -> None:
    result = plan(row("worker", liveness="exited", evidence_source="systemd"))

    assert result is not None
    assert result["observed_state"] == "unavailable"
    assert result["rule_ids"] == (UNAVAILABLE,)
    assert "systemd" in result["reason"]


@pytest.mark.parametrize("source", sorted(component_alerts.OS_SUPERVISION_SOURCES))
def test_every_os_supervision_source_may_raise_fault(source: str) -> None:
    result = plan(row("worker", liveness="exited", evidence_source=source))
    assert result is not None
    assert result["observed_state"] == "unavailable"


@pytest.mark.parametrize("source", sorted(component_alerts.SELF_REPORTED_SOURCES))
def test_self_reported_exit_is_only_observation_unknown(source: str) -> None:
    """report 自报退出不能证明死亡：只能 unknown/warning，不得 fault。"""

    result = plan(row("report", liveness="exited", evidence_source=source))

    assert result is not None
    assert result["observed_state"] == "unknown"
    assert result["rule_ids"] == (UNOBSERVED,)
    assert UNAVAILABLE not in result["rule_ids"]


def test_unknown_liveness_is_observation_unknown() -> None:
    result = plan(row("nats", liveness="unknown", readiness="unknown"))
    assert result is not None
    assert result["observed_state"] == "unknown"
    assert result["rule_ids"] == (UNOBSERVED,)


def test_quality_unknown_degrades_to_observation_unknown() -> None:
    result = plan(
        row(
            "worker",
            liveness="exited",
            evidence_source="systemd",
            quality="unknown",
            quality_reason="时钟偏移，本批证据不可信",
        )
    )
    assert result is not None
    assert result["observed_state"] == "unknown"
    assert result["rule_ids"] == (UNOBSERVED,)
    assert result["reason"] == "时钟偏移，本批证据不可信"


def test_row_without_any_evidence_is_observation_unknown() -> None:
    """从未有过组件行：只是「没看到」，不是退出证据。"""

    result = plan(
        row(
            "worker",
            observed_at=None,
            received_at=None,
            last_seen_at=None,
            quality="unknown",
            quality_reason="节点还没有上报该组件",
            liveness="unknown",
            readiness="unknown",
            evidence_source=None,
            instance_id=None,
            evidence_revision=None,
        )
    )
    assert result is not None
    assert result["evidence_source"] == "none"
    assert result["observed_state"] == "unknown"
    assert result["rule_ids"] == (UNOBSERVED,)


# ── ④ 恢复：只提交单次正向证据，门限在库侧 ─────────────────────────────


def test_alive_ready_is_a_single_positive_observation_not_a_resolution() -> None:
    result = plan(row("worker", liveness="alive", readiness="ready"))

    assert result is not None
    assert result["observed_state"] == "healthy"
    # 两条规则各自收口：fault 段与 observation_unknown 段是分开的 rule_id。
    assert set(result["rule_ids"]) == {UNAVAILABLE, UNOBSERVED}
    assert "连续两次" in result["reason"]


def test_alive_but_not_ready_is_not_positive_evidence() -> None:
    """活着但未就绪：既不是正向证据（不解除 fault），也不声称观测缺失。"""

    assert plan(row("worker", liveness="alive", readiness="not_ready")) is None


def test_future_timestamp_is_skipped_this_round() -> None:
    ahead = NOW + timedelta(
        seconds=component_alerts.NODE_COMPONENT_CLOCK_SKEW_SECONDS + 60
    )
    assert plan(row("worker", observed_at=ahead, received_at=ahead)) is None


def test_stale_evidence_never_greens() -> None:
    result = plan(stale("worker"))
    assert result is not None and result["observed_state"] == "unknown"
    assert "过期" in result["reason"]


# ── ③ 维护意图：只结束匹配组件，不静音其它组件 ────────────────────────


def test_drain_intent_ends_only_the_matching_component() -> None:
    plans = component_alerts.plan_component_page(
        page(
            row("worker", intent="drain", intent_instance_id="winsw-9"),
            row("nats"),
        ),
        now=NOW,
    )
    by_component = {item["component"]: item for item in plans}

    assert by_component["worker"]["action"] == "end"
    assert by_component["worker"]["end_reason"] == "component_drain"
    assert set(by_component["worker"]["rule_ids"]) == {UNAVAILABLE, UNOBSERVED}
    # 同节点其它组件照常观测：drain 一个不静音全部。
    assert by_component["nats"]["action"] == "write"
    assert by_component["nats"]["observed_state"] == "healthy"


def test_maintenance_intent_uses_its_own_reason_code() -> None:
    result = plan(row("report", intent="maintenance"))
    assert result is not None
    assert result["action"] == "end"
    assert result["end_reason"] == "component_maintenance"


def test_unknown_intent_is_rejected() -> None:
    with pytest.raises(ValueError, match="未登记的组件维护意图"):
        plan(row("worker", intent="mute"))


def test_unknown_component_is_rejected() -> None:
    with pytest.raises(ValueError, match="未登记的节点组件"):
        plan(row("db"))


# ── ⑤ 有界遍历：一页一判，未扫到不算健康 ──────────────────────────────


def test_page_summary_reports_cursor_facts() -> None:
    summary = component_alerts.page_summary(
        page(row("worker"), wrapped=False, round_no=3)
    )
    assert summary["page_rows"] == 1
    assert summary["wrapped"] is False
    assert summary["round_no"] == 3
    assert summary["page_limit"] == component_alerts.NODE_COMPONENT_PAGE_LIMIT


def test_page_limit_matches_schema_bounds() -> None:
    assert 1 <= component_alerts.NODE_COMPONENT_PAGE_LIMIT <= 200
    assert component_alerts.NODE_COMPONENT_PAGE_LIMIT == (
        platform_write.NODE_COMPONENT_PAGE_LIMIT
    )


def test_empty_page_yields_no_plans() -> None:
    assert component_alerts.plan_component_page({"rows": []}, now=NOW) == []
    assert component_alerts.plan_component_page({}, now=NOW) == []


def test_node_filter_keeps_only_requested_node() -> None:
    plans = component_alerts.plan_component_page(
        page(row("worker", node_id=NODE_ID), row("worker", node_id=OTHER_NODE)),
        now=NOW,
        node_filter=OTHER_NODE,
    )
    assert [item["node_id"] for item in plans] == [OTHER_NODE]


def test_scanner_id_is_stable_and_per_node() -> None:
    first = component_alerts.component_scanner_id(NODE_ID)
    assert first == component_alerts.component_scanner_id(NODE_ID)
    assert first != component_alerts.component_scanner_id(OTHER_NODE)
    assert first.startswith("dfc-monitor:")


# ── 规则登记：fault 与 observation_unknown 分开 ─────────────────────────


def test_rules_registered_in_closed_sets() -> None:
    assert component_alerts.NODE_COMPONENT_RULES == {
        "unavailable": UNAVAILABLE,
        "unobserved": UNOBSERVED,
    }
    assert platform_write.NODE_COMPONENT_RULE_IDS == (UNAVAILABLE, UNOBSERVED)

    fault = platform_write.PLATFORM_RULES[UNAVAILABLE]
    assert fault["severity"] == "critical"
    assert fault["condition"] == alert_service.PLATFORM_CONDITION_FAULT
    assert fault["observed_states"] == ("unavailable",)
    assert "节点组件异常退出" in fault["title"]

    unobserved = platform_write.PLATFORM_RULES[UNOBSERVED]
    assert unobserved["severity"] == "warning"
    assert unobserved["condition"] == alert_service.PLATFORM_CONDITION_OBSERVATION_UNKNOWN
    assert unobserved["observed_states"] == ("unknown",)
    assert "观测中断" in unobserved["title"]

    # 两条规则互不回写：各自的 observed_state 闭集不接受对方的值。
    with pytest.raises(ValueError, match="不接受 observed_state"):
        platform_write.write_component_health(
            "postgresql://x/y",
            rule_id=UNAVAILABLE,
            observed_state="unknown",
            target_id=f"node_component.{NODE_ID}.worker",
        )
    with pytest.raises(ValueError, match="不接受 observed_state"):
        platform_write.write_component_health(
            "postgresql://x/y",
            rule_id=UNOBSERVED,
            observed_state="unavailable",
            target_id=f"node_component.{NODE_ID}.worker",
        )


def test_evidence_source_closed_set() -> None:
    assert component_alerts.OS_SUPERVISION_SOURCES == frozenset(
        {"systemd", "winsw", "servicectl", "os_supervisor"}
    )
    assert "node_report" in component_alerts.COMPONENT_EVIDENCE_SOURCES
    assert "none" in component_alerts.COMPONENT_EVIDENCE_SOURCES
    assert not (component_alerts.OS_SUPERVISION_SOURCES & {"node_report", "proc"})


# ── 受限写入口的服务侧守卫（不连库即可拒绝） ────────────────────────────


def test_page_reader_rejects_out_of_range_limit() -> None:
    with pytest.raises(ValueError, match="页上限"):
        platform_write.next_component_page("postgresql://x/y", "scanner", limit=0)
    with pytest.raises(ValueError, match="页上限"):
        platform_write.next_component_page("postgresql://x/y", "scanner", limit=201)


def test_page_reader_requires_scanner_id() -> None:
    with pytest.raises(ValueError, match="scanner_id"):
        platform_write.next_component_page("postgresql://x/y", "  ")


def test_write_rejects_foreign_rule_and_target() -> None:
    with pytest.raises(ValueError, match="不是节点组件规则"):
        platform_write.write_component_health(
            "postgresql://x/y",
            rule_id="dependency_unavailable",
            observed_state="unavailable",
            target_id=f"node_component.{NODE_ID}.worker",
        )
    with pytest.raises(ValueError, match="target_id"):
        platform_write.write_component_health(
            "postgresql://x/y",
            rule_id=UNAVAILABLE,
            observed_state="unavailable",
            target_id="  ",
        )
    with pytest.raises(ValueError, match="证据来源"):
        platform_write.write_component_health(
            "postgresql://x/y",
            rule_id=UNAVAILABLE,
            observed_state="unavailable",
            target_id=f"node_component.{NODE_ID}.worker",
            evidence_source="ssh",
        )


def test_end_requires_known_rule_and_reason() -> None:
    with pytest.raises(ValueError, match="未登记的节点组件规则"):
        platform_write.end_component_monitoring(
            "postgresql://x/y",
            target_id=f"node_component.{NODE_ID}.worker",
            rule_id="dependency_unavailable",
            reason_code="component_drain",
        )
    with pytest.raises(ValueError, match="原因码"):
        platform_write.end_component_monitoring(
            "postgresql://x/y",
            target_id=f"node_component.{NODE_ID}.worker",
            rule_id=UNAVAILABLE,
            reason_code=" ",
        )


# ── Supervisor：单入口、每轮一页、无本地去重 ────────────────────────────


class RecordingWriter:
    """按调用顺序记录每次协调写入的关键字实参。"""

    def __init__(self, *, fail: bool = False, action: str = "created") -> None:
        self.calls: list[dict] = []
        self.fail = fail
        self.action = action

    def __call__(self, **kwargs) -> dict:
        if self.fail:
            raise RuntimeError("pg down")
        self.calls.append(kwargs)
        return {
            "action": self.action,
            "id": "alert000000000001",
            "evidence_revision": kwargs.get("evidence_revision"),
            "occurrence_count": 1,
            "monitoring_revision": 1,
        }


class RecordingEnder:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def __call__(self, **kwargs) -> dict:
        self.calls.append(kwargs)
        return {"action": "ended", "closed": 1, "reason": kwargs["reason_code"]}


def make_supervisor(reader, writer, *, clock: FakeClock, ender=None, **kwargs):
    return monitor.Supervisor(
        node_id="node-monitor",
        roles=(),
        clock=clock,
        component_page_reader=reader,
        component_writer=writer,
        component_ender=ender,
        component_interval=1.0,
        platform_writer=RecordingWriter(),
        **kwargs,
    )


def test_supervisor_consumes_one_page_and_writes_each_plan() -> None:
    clock = FakeClock()
    writer = RecordingWriter()
    page_reader = lambda scanner: page(  # noqa: E731 - 一行注入更清楚
        row("worker", liveness="exited", evidence_source="systemd"),
        row("nats"),
    )
    supervisor = make_supervisor(page_reader, writer, clock=clock)

    events = supervisor.tick()

    assert [
        (call["rule_id"], call["observed_state"], call["target_id"])
        for call in writer.calls
    ] == [
        (UNAVAILABLE, "unavailable", f"node_component.{NODE_ID}.worker"),
        (UNAVAILABLE, "healthy", f"node_component.{NODE_ID}.nats"),
        (UNOBSERVED, "healthy", f"node_component.{NODE_ID}.nats"),
    ]
    assert writer.calls[0]["instance_id"] == "inst-1"
    assert writer.calls[0]["evidence_source"] == "systemd"
    assert writer.calls[0]["evidence_revision"] == 7
    component_events = [e for e in events if e["event"] == "monitor_component_alert"]
    assert {e["rule"] for e in component_events} == {UNAVAILABLE, UNOBSERVED}


def test_supervisor_keeps_no_local_dedupe_dictionary() -> None:
    """同一事实第二轮照样提交：去重/代次拒绝在库侧持久协调里做。"""

    clock = FakeClock()
    writer = RecordingWriter()
    supervisor = make_supervisor(
        lambda scanner: page(row("worker", liveness="exited", evidence_source="systemd")),
        writer,
        clock=clock,
    )

    supervisor.tick()
    assert len(writer.calls) == 1
    assert not hasattr(supervisor, "_component_observed")

    clock.advance(2.0)
    supervisor.tick()
    assert len(writer.calls) == 2


def test_supervisor_ends_monitoring_on_intent_without_faking_recovery() -> None:
    clock = FakeClock()
    writer = RecordingWriter()
    ender = RecordingEnder()
    supervisor = make_supervisor(
        lambda scanner: page(row("worker", intent="drain"), row("nats")),
        writer,
        clock=clock,
        ender=ender,
    )

    events = supervisor.tick()

    assert [call["reason_code"] for call in ender.calls] == [
        "component_drain",
        "component_drain",
    ]
    # 只有 nats 被写健康；worker 走 monitoring_ended，不写 healthy（不伪造恢复）。
    assert [(c["rule_id"], c["observed_state"]) for c in writer.calls] == [
        (UNAVAILABLE, "healthy"),
        (UNOBSERVED, "healthy"),
    ]
    assert all(
        call["target_id"] == f"node_component.{NODE_ID}.worker" for call in ender.calls
    )
    ended = [e for e in events if e["event"] == "monitor_component_monitoring_ended"]
    assert len(ended) == 2 and all(e["reason"] == "component_drain" for e in ended)


def test_supervisor_retries_after_write_failure() -> None:
    clock = FakeClock()
    writer = RecordingWriter(fail=True)
    supervisor = make_supervisor(
        lambda scanner: page(row("worker", liveness="exited", evidence_source="systemd")),
        writer,
        clock=clock,
    )

    supervisor.tick()
    assert writer.calls == []
    assert supervisor._platform_errors >= 1

    writer.fail = False
    clock.advance(2.0)
    supervisor.tick()
    assert [c["rule_id"] for c in writer.calls] == [UNAVAILABLE]


def test_supervisor_read_failure_does_not_block_supervision() -> None:
    clock = FakeClock()

    def broken(scanner: str) -> dict:
        raise RuntimeError("read timeout")

    writer = RecordingWriter()
    supervisor = make_supervisor(broken, writer, clock=clock)

    events = supervisor.tick()

    assert writer.calls == []
    assert supervisor._platform_errors >= 1
    errors = [e for e in events if e["event"] == "monitor_platform_health_error"]
    assert errors and errors[0]["error_type"] == "RuntimeError"


def test_supervisor_is_lazy_without_reader_or_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    """没有组件 reader、也没有平台 DSN：tick() 不落库、不碰库、不返回事件。

    早前这条写成 ``assert supervisor.tick() == [] or writer.calls == []``，而
    ``writer`` 建了却没接进 Supervisor —— ``or`` 两侧都是空调用，恒真。这里改为
    把「真落库入口」换成会失败的探针：任何一条路径绕过惰性闸门去写库，
    本用例都会红，而不是继续绿。
    """
    forbidden: list[dict[str, object]] = []

    def spy_write(*_args: object, **kwargs: object) -> dict:
        forbidden.append(dict(kwargs))
        raise AssertionError("monitor 在既无平台写者又无 DSN 时仍试图写库")

    monkeypatch.setattr(monitor, "write_platform_health", spy_write)
    supervisor = monitor.Supervisor(node_id="node-abc", roles=(), clock=FakeClock())

    # 语义前提：本用例测的就是「没注入写者」，写者闸门应当走 DSN/惰性分支。
    assert supervisor._platform_writer is None
    assert supervisor._platform_dsn is None
    assert supervisor.tick() == []
    assert forbidden == [], forbidden
    # 写失败会被 _platform_write 吞掉并只 +1 计数：这个断言把「被吞掉的连库尝试」也抓出来。
    assert supervisor._platform_errors == 0


def test_supervisor_passes_scanner_id_and_node_filter() -> None:
    clock = FakeClock()
    seen: list[str] = []

    def reader(scanner: str) -> dict:
        seen.append(scanner)
        return page(row("worker", node_id=NODE_ID), row("worker", node_id=OTHER_NODE))

    writer = RecordingWriter()
    supervisor = make_supervisor(reader, writer, clock=clock, component_node_filter=OTHER_NODE)

    supervisor.tick()

    assert seen == [component_alerts.component_scanner_id("node-monitor")]
    assert [call["target_id"] for call in writer.calls] == [
        f"node_component.{OTHER_NODE}.worker",
        f"node_component.{OTHER_NODE}.worker",
    ]
