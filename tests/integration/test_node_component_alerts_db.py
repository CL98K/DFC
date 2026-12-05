"""节点组件监测的落库路径（node_component 裁决 2026-12-04，接口契约 §node_component）。

覆盖裁决里必须由真实 PostgreSQL 证明的部分：

- 有界遍历：一轮最多 200 个「节点+组件」，续游标、未满页才算走完（持久游标）。
- 三组件互不续绿：report 新鲜证明不了 worker/nats，各自只按自己的证据判定。
- 非预期退出：只有独立 OS 监管来源的 ``exited`` 才能开 ``fault/critical``；
  ``node_report`` 自报的退出只是 ``observation_unknown/warning``。
- 2 次证据才清 fault：第一次新鲜正向证据是 ``pending``，故障段保持 active。
- 实例代次切换：旧实例的迟到证据被 suppressed，切换时旧段按 ``monitoring_ended`` 收口。
- drain 维护意图只结束被点名的组件，不静音同节点其他组件。

规则登记见 ``dfc/services/monitor/write.py`` 的 ``PLATFORM_RULES``；协调面
（state/cursor/intent + 三个受限函数）见 ``dfc/store/schema/delta.sql`` §13。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from psycopg.rows import dict_row

from dfc.cli import monitor
from dfc.services.monitor import components as component_alerts

NODE_ID = "node_nc61aaaaaaaa"
OTHER_NODE = "node_nc61bbbbbbbb"
SCANNER = component_alerts.component_scanner_id(NODE_ID)
TARGET_WORKER = f"node_component.{NODE_ID}.worker"
TARGET_REPORT = f"node_component.{NODE_ID}.report"
TARGET_NATS = f"node_component.{NODE_ID}.nats"
UNAVAILABLE = "node_component_unavailable"
UNOBSERVED = "node_component_unobserved"
def _now() -> datetime:
    """观测时间必须在调用时取：套件跑久了 import 时的时间会超过 180s 新鲜窗。"""
    return datetime.now(timezone.utc).replace(microsecond=0)


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


# ── 造数与读回 ────────────────────────────────────────────────────────────


def _node(dsn: str, node_id: str = NODE_ID) -> None:
    """登记一个预期监测的节点（有界遍历的目标集来自 dfc_node）。"""

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            (node_id, f"节点-{node_id}", f"10.9.{abs(hash(node_id)) % 200}.1"),
        )


def _seed_many_nodes(dsn: str, count: int) -> None:
    """批量登记节点：用于证明一轮只取 200 个目标、必须续游标。"""

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " SELECT 'node_nc61s' || lpad(g::text, 3, '0'), '节点-' || g,"
            " '10.8.' || (g / 200)::int || '.' || (g %% 200 + 1)::int,"
            " 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD'"
            " FROM generate_series(0, %s) AS g",
            (count - 1,),
        )


def _component(
    dsn: str,
    component: str,
    *,
    liveness: str = "alive",
    readiness: str = "unknown",
    quality: str = "valid",
    quality_reason: str | None = None,
    source: str = "node_report",
    instance: str = "bootA",
    revision: int = 1,
    observed_at: datetime | None = None,
    node_id: str = NODE_ID,
) -> None:
    observed_at = observed_at or _now()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dfc_component_status (
                scope, component, node_id, instance_id, liveness, readiness,
                observed_at, received_at, last_seen_at, evidence_source, quality,
                quality_reason, evidence_revision
            ) VALUES (
                'node', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (node_id, component) WHERE scope = 'node' DO UPDATE SET
                instance_id = EXCLUDED.instance_id,
                liveness = EXCLUDED.liveness,
                readiness = EXCLUDED.readiness,
                observed_at = EXCLUDED.observed_at,
                received_at = EXCLUDED.received_at,
                last_seen_at = EXCLUDED.last_seen_at,
                evidence_source = EXCLUDED.evidence_source,
                quality = EXCLUDED.quality,
                quality_reason = EXCLUDED.quality_reason,
                evidence_revision = EXCLUDED.evidence_revision
            """,
            (
                component,
                node_id,
                instance,
                liveness,
                readiness,
                observed_at,
                observed_at,
                observed_at,
                source,
                quality,
                quality_reason,
                revision,
            ),
        )


def _intent(
    dsn: str,
    component: str,
    *,
    intent: str = "drain",
    instance: str | None = None,
    node_id: str = NODE_ID,
    expires_at: datetime | None = None,
) -> None:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO dfc_component_monitor_intent"
            " (target_kind, target_id, instance_id, intent, reason_code,"
            "  declared_at, expires_at)"
            " VALUES ('node_component', %s, %s, %s, 'test-intent', now(), %s)"
            " ON CONFLICT (target_kind, target_id, COALESCE(instance_id, ''))"
            " DO UPDATE SET intent = EXCLUDED.intent, expires_at = EXCLUDED.expires_at",
            (f"node_component.{node_id}.{component}", instance, intent, expires_at),
        )


def _rows(dsn: str, rule_id: str, *, target: str | None = None) -> list[dict]:
    sql = """
        SELECT id, level, type, target, component, role, scope, "condition",
               observed_state, condition_state, resolution_reason,
               rule_version, monitoring_revision,
               (evidence_json->>'evidence_revision')::int AS evidence_revision,
               evidence_json, ts
        FROM dfc_alert
        WHERE resource_kind = 'platform_health' AND rule_id = %s
    """
    params: list[object] = [rule_id]
    if target is not None:
        sql += " AND target_id = %s"
        params.append(target)
    sql += " ORDER BY ts, id"
    with psycopg.connect(dsn, row_factory=dict_row) as conn, conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return cur.fetchall()


def _write(
    dsn: str,
    *,
    rule_id: str,
    observed_state: str,
    target: str,
    revision: int,
    instance: str | None = "bootA",
    source: str | None = "systemd",
    observed_at: datetime | None = None,
) -> dict:
    return monitor.write_component_health(
        dsn,
        rule_id=rule_id,
        observed_state=observed_state,
        target_id=target,
        instance_id=instance,
        evidence_source=source,
        evidence_revision=revision,
        now=observed_at,
    )


def _plans(dsn: str, *, node_id: str = NODE_ID) -> dict[str, dict]:
    page = monitor.next_component_page(dsn, component_alerts.component_scanner_id(node_id))
    plans = component_alerts.plan_component_page(page)
    return {plan["component"]: plan for plan in plans}


# ── 1. 单轮有界 + 持久游标 ───────────────────────────────────────────────


def test_round_is_bounded_and_resumes_from_persistent_cursor(api_db: str) -> None:
    """一轮最多 200 个目标；没走完必须续游标，走完才回到下一轮。"""

    _seed_many_nodes(api_db, 67)  # 67 × 3 = 201 个「节点+组件」

    first = monitor.next_component_page(api_db, SCANNER, limit=200)
    assert first["page_rows"] == 200
    assert first["wrapped"] is False
    assert first["cursor_key"]
    assert first["round_no"] == 0, "round_no 是已走完的轮数，首轮之前是 0"

    second = monitor.next_component_page(api_db, SCANNER, limit=200)
    assert second["page_rows"] == 1
    assert second["wrapped"] is True
    assert second["cursor_key"] is None

    keys = {
        f"node_component.{row['node_id']}.{row['component']}"
        for row in list(first["rows"]) + list(second["rows"])
    }
    assert len(keys) == 201, "两页合起来必须恰好覆盖全部登记目标，不重不漏"

    third = monitor.next_component_page(api_db, SCANNER, limit=200)
    assert third["page_rows"] == 200, "游标归零后是下一轮，不是空页"
    assert third["round_no"] == 1, "第二轮还在走，页满不得加轮"

    with psycopg.connect(api_db, row_factory=dict_row) as conn:
        cursor = conn.execute(
            "SELECT last_target_key, round_no FROM dfc_component_monitor_cursor"
            " WHERE scanner_id = %s",
            (SCANNER,),
        ).fetchone()
    assert cursor is not None, "游标是持久事实，不能只存在进程内字典"
    assert int(cursor["round_no"]) == 1


# ── 2. 三组件各判各的 ────────────────────────────────────────────────────


def test_components_never_extend_each_other(api_db: str) -> None:
    """report 新鲜 + nats 健康，都不能把「没看到 worker」续成健康。"""

    _node(api_db)
    _component(
        api_db,
        "worker",
        liveness="unknown",
        quality="unknown",
        quality_reason="合法的进程快照里没有 worker",
        revision=5,
    )
    _component(api_db, "report", liveness="alive", revision=9)
    _component(api_db, "nats", liveness="alive", revision=7)

    plans = _plans(api_db)
    assert plans["worker"]["observed_state"] == "unknown"
    assert plans["nats"]["observed_state"] == "healthy"
    assert plans["report"]["observed_state"] == "healthy"

    # 把 report/nats 的「健康」都写进去，worker 的观测中断段仍必须独立存在。
    monitor.write_component_health(
        api_db,
        rule_id=UNOBSERVED,
        observed_state="unknown",
        target_id=TARGET_WORKER,
        instance_id="bootA",
        evidence_source="node_report",
        evidence_revision=5,
    )
    worker_evidence_before = _rows(api_db, UNOBSERVED, target=TARGET_WORKER)[0][
        "evidence_revision"
    ]
    for revision in (10, 11):
        _write(
            api_db,
            rule_id=UNOBSERVED,
            observed_state="healthy",
            target=TARGET_NATS,
            revision=revision,
            source="node_report",
        )

    worker_rows = _rows(api_db, UNOBSERVED, target=TARGET_WORKER)
    assert len(worker_rows) == 1
    assert worker_rows[0]["condition_state"] == "active"
    assert worker_rows[0]["observed_state"] == "unknown"
    assert worker_rows[0]["evidence_revision"] == worker_evidence_before, (
        "别的组件的新鲜值不许改写这条证据"
    )
    assert _rows(api_db, UNAVAILABLE, target=TARGET_WORKER) == [], "没看到进程不是故障"


# ── 3. 非预期退出只有 OS 监管证据能开 fault ──────────────────────────────


def test_unexpected_exit_fault_requires_os_supervision_evidence(api_db: str) -> None:
    _node(api_db)
    _component(api_db, "worker", liveness="exited", source="systemd", revision=3)
    _component(api_db, "nats", liveness="exited", source="node_report", revision=4)

    plans = _plans(api_db)
    assert plans["worker"]["observed_state"] == "unavailable"
    assert plans["worker"]["rule_ids"] == (UNAVAILABLE,)
    assert plans["nats"]["observed_state"] == "unknown", "自报的 exited 不是死亡证据"
    assert plans["nats"]["rule_ids"] == (UNOBSERVED,)

    created = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=3,
    )
    assert created["action"] == "created"
    rows = _rows(api_db, UNAVAILABLE)
    assert len(rows) == 1
    assert rows[0]["level"] == "critical"
    assert rows[0]["condition"] == "fault"
    assert rows[0]["observed_state"] == "unavailable"
    assert rows[0]["component"] == "dfc-monitor"
    assert rows[0]["role"] is None

    warned = _write(
        api_db,
        rule_id=UNOBSERVED,
        observed_state="unknown",
        target=TARGET_NATS,
        revision=4,
        source="node_report",
    )
    assert warned["action"] == "created"
    nats_rows = _rows(api_db, UNOBSERVED, target=TARGET_NATS)
    assert len(nats_rows) == 1
    assert nats_rows[0]["level"] == "warning"
    assert nats_rows[0]["condition"] == "observation_unknown"


# ── 4. 连续两次新鲜正向证据才清 fault ────────────────────────────────────


def test_fault_clears_only_after_two_positive_observations(api_db: str) -> None:
    _node(api_db)
    _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=10,
    )

    first = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="healthy",
        target=TARGET_WORKER,
        revision=11,
    )
    assert first["action"] == "pending"
    assert first["reason"] == "awaiting_second_positive"
    assert first["positive_streak"] == 1
    rows = _rows(api_db, UNAVAILABLE)
    assert len(rows) == 1 and rows[0]["condition_state"] == "active", "一次恢复不得清 fault"
    fault_revision = rows[0]["evidence_revision"]

    second = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="healthy",
        target=TARGET_WORKER,
        revision=12,
    )
    assert second["action"] == "resolved"
    rows = _rows(api_db, UNAVAILABLE)
    assert rows[0]["condition_state"] == "resolved"
    assert rows[0]["resolution_reason"] == "condition_recovered"
    assert rows[0]["evidence_revision"] == fault_revision, "收口不改写故障证据版本"

    idle = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="healthy",
        target=TARGET_WORKER,
        revision=13,
    )
    assert idle["action"] == "none"


# ── 5. 实例/修订切换拒绝旧证据 ───────────────────────────────────────────


def test_stale_instance_evidence_is_rejected(api_db: str) -> None:
    _node(api_db)
    _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=10,
        instance="bootA",
    )

    switched = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=11,
        instance="bootB",
    )
    assert switched["action"] == "created"
    assert switched["monitoring_revision"] == 2, "换实例必须换监测修订"
    old_segment = _rows(api_db, UNAVAILABLE)[0]
    assert old_segment["condition_state"] == "resolved"
    assert old_segment["resolution_reason"] == "monitoring_ended", "旧实例段按结束监测收口"

    late = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=12,
        instance="bootA",
        observed_at=_now() - timedelta(hours=1),
    )
    assert late["action"] == "suppressed"
    assert late["reason"] == "stale_instance"

    unverified = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=13,
        instance=None,
    )
    assert unverified["action"] == "suppressed"
    assert unverified["reason"] == "instance_unverified"

    duplicate = _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=11,
        instance="bootB",
    )
    assert duplicate["action"] == "suppressed"
    assert duplicate["reason"] == "duplicate_evidence"

    active = [
        row for row in _rows(api_db, UNAVAILABLE) if row["condition_state"] == "active"
    ]
    assert len(active) == 1 and active[0]["monitoring_revision"] == 2


# ── 6. drain 不静音同节点其他组件 ────────────────────────────────────────


def test_drain_intent_ends_only_the_targeted_component(api_db: str) -> None:
    _node(api_db)
    _component(api_db, "worker", liveness="exited", source="systemd", revision=5)
    _component(api_db, "nats", liveness="exited", source="systemd", revision=6)
    _intent(api_db, "worker", intent="drain")

    plans = _plans(api_db)
    assert plans["worker"]["action"] == "end"
    assert plans["worker"]["end_reason"] == "component_drain"
    assert plans["nats"]["action"] == "write", "drain 只覆盖被点名组件"
    assert plans["nats"]["observed_state"] == "unavailable"

    _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_WORKER,
        revision=5,
    )
    _write(
        api_db,
        rule_id=UNAVAILABLE,
        observed_state="unavailable",
        target=TARGET_NATS,
        revision=6,
    )

    ended = monitor.end_component_monitoring(
        api_db,
        target_id=TARGET_WORKER,
        rule_id=UNAVAILABLE,
        reason_code="component_drain",
    )
    assert ended["action"] == "ended"
    worker_rows = _rows(api_db, UNAVAILABLE, target=TARGET_WORKER)
    assert worker_rows[0]["condition_state"] == "resolved"
    assert worker_rows[0]["resolution_reason"] == "monitoring_ended"
    nats_rows = _rows(api_db, UNAVAILABLE, target=TARGET_NATS)
    assert nats_rows[0]["condition_state"] == "active", "drain 不得静音其他组件"


def test_intent_for_another_instance_does_not_pause(api_db: str) -> None:
    _node(api_db)
    _component(api_db, "worker", liveness="exited", source="systemd", revision=5, instance="bootA")
    _intent(api_db, "worker", intent="drain", instance="bootB")

    plans = _plans(api_db)
    assert plans["worker"]["action"] == "write", "维护意图必须匹配组件/实例才生效"


# ── 7. Supervisor 端到端：一轮一页 + 两次证据恢复 ────────────────────────


def test_supervisor_round_end_to_end(api_db: str) -> None:
    _node(api_db)
    _component(api_db, "worker", liveness="exited", source="systemd", revision=3, instance="bootA")
    _component(api_db, "report", liveness="alive", revision=3)
    _component(api_db, "nats", liveness="alive", revision=3)

    clock = FakeClock()
    supervisor = monitor.Supervisor(
        node_id=NODE_ID,
        roles=(),
        dsn=api_db,
        no_supervise=True,
        clock=clock,
        component_interval=1.0,
    )

    supervisor.tick()
    rows = _rows(api_db, UNAVAILABLE)
    assert len(rows) == 1
    assert rows[0]["condition_state"] == "active"
    assert rows[0]["target"] == TARGET_WORKER

    clock.advance(61.0)
    supervisor.tick()
    assert len(_rows(api_db, UNAVAILABLE)) == 1, "同一事实不重复开段"

    _component(
        api_db,
        "worker",
        liveness="alive",
        readiness="ready",
        source="systemd",
        revision=4,
        instance="bootA",
    )
    clock.advance(61.0)
    supervisor.tick()
    rows = _rows(api_db, UNAVAILABLE)
    assert len(rows) == 1 and rows[0]["condition_state"] == "active", "一次正向证据不清 fault"

    _component(
        api_db,
        "worker",
        liveness="alive",
        readiness="ready",
        source="systemd",
        revision=5,
        instance="bootA",
    )
    clock.advance(61.0)
    supervisor.tick()
    rows = _rows(api_db, UNAVAILABLE)
    assert rows[0]["condition_state"] == "resolved"
    assert rows[0]["resolution_reason"] == "condition_recovered"


def test_supervisor_covers_all_registered_nodes(api_db: str) -> None:
    """一台 monitor 一轮里为每个登记节点写各写自己的 target_id。"""

    _node(api_db, NODE_ID)
    _node(api_db, OTHER_NODE)
    _component(api_db, "worker", liveness="exited", source="systemd", revision=3)
    _component(
        api_db,
        "worker",
        liveness="exited",
        source="systemd",
        revision=3,
        node_id=OTHER_NODE,
    )

    clock = FakeClock()
    supervisor = monitor.Supervisor(
        node_id="node-monitor",
        roles=(),
        dsn=api_db,
        no_supervise=True,
        clock=clock,
        component_interval=1.0,
    )
    supervisor.tick()

    rows = _rows(api_db, UNAVAILABLE)
    assert sorted(row["target"] for row in rows) == [
        f"node_component.{NODE_ID}.worker",
        f"node_component.{OTHER_NODE}.worker",
    ]
    assert {row["condition_state"] for row in rows} == {"active"}

    clock.advance(61.0)
    supervisor.tick()
    assert len(_rows(api_db, UNAVAILABLE)) == 2, "同一事实不重复开段"


@pytest.mark.parametrize("component", ["db", "", "worker2"])
def test_unknown_component_target_is_rejected(api_db: str, component: str) -> None:
    target = f"node_component.{NODE_ID}.{component}"
    with pytest.raises(psycopg.Error):
        _write(
            api_db,
            rule_id=UNAVAILABLE,
            observed_state="unavailable",
            target=target,
            revision=1,
        )
