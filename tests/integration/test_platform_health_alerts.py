"""平台健康告警（`state_domain=platform_health`）的生产与投影。

判定权威：

* `docs/design/接口契约.md:1944`「平台健康告警裁决（2026-12-03）」——DTO 必带
  `platform_health` / `evidence_revision`，scope 恒 `platform`，`workspace_id` /
  `execution_id` / `operation_id` 全 null；`type=platform.<rule_id>`；唯一 active 身份
  是 `(platform_health, target_kind, target_id, rule_id, rule_version, monitoring_revision)`；
* `docs/design/可观测性.md:106`、`:182` 与 §6.3——monitor 是唯一可信写者；依赖连续 3 次
  **已完成**失败才 fault，连续 2 次新鲜成功才恢复；观测缺失用独立 rule 落
  `observation_unknown`；四控制非预期退出 / 启动失败立即 critical。

本文件锁四件事：

1. 依赖故障落一行 `platform_health` 告警，`GET /alerts` 的 DTO 字段/闭集/空值正确，
   且不泄漏 DSN、路径、异常原文；
2. 新鲜成功观测把同一段收口成 `healthy`（`condition_recovered`），不是删行；
3. 同 `evidence_revision` 重投/乱序旧证据**不新增行、不涨 occurrence_count**；
4. 观测缺失用独立 rule_id + `condition=observation_unknown`，不和 fault 段混写。

阈值判定（`Supervisor` 的连续失败/成功计数、控制退出/启动失败）用注入的假写者断言，
不依赖真实 PG；落库路径本身由前四组真实数据库用例覆盖。
"""

from __future__ import annotations

import json
from typing import Any

import psycopg

import dfc.web.routes as web_routes
import support
from dfc.cli import monitor
from dfc.services.monitor import write as platform_write
from dfc.services.system import alerts as alert_service
from dfc.web.handlers.ext import alerts as alerts_handler

NEW_ROUTES = list(alerts_handler.ROUTES)


def _install_routes() -> None:
    """把告警路由桥接到 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""

    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(pattern, handler) for pattern, handler in NEW_ROUTES if pattern not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


def _run(api_db: str, scenario) -> None:
    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


def _item(payload: dict, alert_id: str) -> dict:
    for item in payload["items"]:
        if item["id"] == alert_id:
            return item
    raise AssertionError(f"列表里没有 {alert_id}：{payload}")


def _rows(dsn: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn) as conn:
        conn.row_factory = psycopg.rows.dict_row
        return list(
            conn.execute(
                "SELECT id, level, type, component, role, condition_state,"
                " resolution_reason, evidence_json"
                " FROM dfc_alert WHERE resource_kind = 'platform_health'"
                " ORDER BY ts, id"
            ).fetchall()
        )


def test_dependency_fault_lands_as_platform_health_dto(api_db):
    """依赖故障：一行 platform 域告警，DTO 字段齐全、扫描里没有 DSN/异常原文。"""

    result = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=1,
    )
    assert result["action"] == "created", result

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?size=50", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, result["id"])
        assert item["state_domain"] == "platform_health", item
        assert item["scope"] == "platform", item
        assert item["workspace_id"] is None, item
        assert item["execution_id"] is None, item
        assert item["execution"] is None, item
        assert item["operation_id"] is None, item
        assert item["type"] == "platform.dependency_unavailable", item
        # `level` 是 §9.8 兼容字段里的中文标签；机器判据看 `severity`。
        assert item["severity"] == "critical", item
        assert item["component"] == "dfc-monitor", item
        assert item["role"] is None, item
        assert item["condition_state"] == "active", item
        assert item["platform_health"] == {
            "target_kind": "dependency",
            "target_id": "postgresql",
            "rule_id": "dependency_unavailable",
            # 规则版本与监测代次跟随登记常量（v2 起补了 identity/backup_chain/
            # host_budget/sampler 四类目标，见差异文档 §9.34），不再硬编码。
            "rule_version": platform_write.PLATFORM_RULE_VERSION,
            "condition": "fault",
            "observed_state": "unavailable",
            "monitoring_revision": platform_write.PLATFORM_MONITORING_REVISION,
        }, item
        assert item["evidence_revision"] == 1, item
        # 安全文案：不得带 DSN / 口令 / 主机 / 异常原文（契约 §9.15 安全约束）。
        blob = json.dumps(item, ensure_ascii=False)
        for needle in ("postgres://", "postgresql://", "password", "host="):
            assert needle not in blob, blob

        detail = await api.get(f"/alerts/{result['id']}", token=admin)
        assert detail.status == 200, detail.json
        assert detail.data["platform_health"] == item["platform_health"], detail.json
        assert detail.data["evidence_revision"] == 1, detail.json

    _run(api_db, scenario)


def test_fresh_success_closes_the_same_segment_as_healthy(api_db):
    """恢复：新鲜正向证据收口同一段（condition_recovered, observed_state=healthy）。"""

    first = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=1,
    )
    assert first["action"] == "created", first
    second = monitor.write_platform_health(
        api_db, rule_id="dependency_unavailable", observed_state="healthy"
    )
    assert second["action"] == "resolved", second
    assert second["id"] == first["id"], second

    rows = _rows(api_db)
    assert len(rows) == 1, rows
    assert rows[0]["condition_state"] == "resolved", rows
    assert rows[0]["resolution_reason"] == "condition_recovered", rows
    assert rows[0]["evidence_json"]["observed_state"] == "healthy", rows

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?size=50", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, first["id"])
        assert item["condition_state"] == "resolved", item
        assert item["resolution_reason"] == "condition_recovered", item
        assert item["platform_health"]["observed_state"] == "healthy", item

    _run(api_db, scenario)

    # 再次故障开的是新段（旧段保持 resolved，不被改写）。
    third = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=5,
    )
    assert third["action"] == "created", third
    assert third["id"] != first["id"], third
    assert len(_rows(api_db)) == 2, _rows(api_db)


def test_replayed_evidence_revision_does_not_double_count(api_db):
    """同证据修订重投 / 乱序旧证据：不新增行、不涨 occurrence_count。"""

    first = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=5,
    )
    assert first["action"] == "created", first
    replay = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=5,
    )
    assert replay["action"] == "suppressed", replay
    stale = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=3,
    )
    assert stale["action"] == "suppressed", stale

    rows = _rows(api_db)
    assert len(rows) == 1, rows
    assert rows[0]["evidence_json"]["evidence_revision"] == 5, rows
    assert rows[0]["evidence_json"]["occurrence_count"] == 1, rows

    fresh = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=6,
    )
    assert fresh["action"] == "renewed", fresh
    assert fresh["id"] == first["id"], fresh
    rows = _rows(api_db)
    assert len(rows) == 1, rows
    assert rows[0]["evidence_json"]["occurrence_count"] == 2, rows
    assert rows[0]["evidence_json"]["evidence_revision"] == 6, rows


def test_observation_unknown_uses_its_own_rule(api_db):
    """观测缺失：独立 rule_id + condition=observation_unknown，不覆盖 fault 段。"""

    unavailable = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=1,
    )
    unobserved = monitor.write_platform_health(
        api_db,
        rule_id="dependency_unobserved",
        observed_state="unknown",
        evidence_revision=2,
    )
    assert unavailable["action"] == "created", unavailable
    assert unobserved["action"] == "created", unobserved
    assert unobserved["id"] != unavailable["id"], unobserved

    rows = {row["evidence_json"]["rule_id"]: row for row in _rows(api_db)}
    assert set(rows) == {"dependency_unavailable", "dependency_unobserved"}, rows
    assert rows["dependency_unobserved"]["type"] == "platform.dependency_unobserved"
    assert rows["dependency_unobserved"]["level"] == "warning"
    assert rows["dependency_unobserved"]["evidence_json"]["condition"] == "observation_unknown"
    assert rows["dependency_unobserved"]["evidence_json"]["observed_state"] == "unknown"
    assert rows["dependency_unavailable"]["condition_state"] == "active"
    assert rows["dependency_unavailable"]["evidence_json"]["condition"] == "fault"


def test_control_service_role_and_closed_sets_are_enforced(api_db):
    """四控制：role 进 DTO 的 role 列；闭集之外的形状直接拒绝生产。"""

    exited = monitor.write_platform_health(
        api_db,
        rule_id="control_service_abnormal_exit",
        observed_state="abnormal_exit",
        control_role="api",
        evidence_revision=1,
    )
    assert exited["action"] == "created", exited

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?size=50", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, exited["id"])
        assert item["state_domain"] == "platform_health", item
        assert item["type"] == "platform.control_service_abnormal_exit", item
        assert item["role"] == "api", item
        assert item["node_id"] is None, item
        ph = item["platform_health"]
        assert ph["target_kind"] == "control_service", ph
        assert ph["target_id"] == "control_service.api", ph
        assert ph["observed_state"] == "abnormal_exit", ph

    _run(api_db, scenario)

    with psycopg.connect(api_db):
        pass
    for bad in (
        dict(target_kind="bogus", target_id="x", rule_id="dependency_unavailable",
             rule_version=1, condition="fault", observed_state="unavailable",
             monitoring_revision=1),
        dict(target_kind="dependency", target_id="x", rule_id="dependency_unavailable",
             rule_version=1, condition="fault", observed_state="bogus",
             monitoring_revision=1),
        dict(target_kind="control_service", target_id="x",
             rule_id="control_service_abnormal_exit", rule_version=1,
             condition="fault", observed_state="abnormal_exit",
             monitoring_revision=1, control_role="bogus"),
        dict(target_kind="dependency", target_id="x", rule_id="dependency_unavailable",
             rule_version=1, condition="fault", observed_state="unavailable",
             monitoring_revision=1, control_role="api"),
        dict(target_kind="dependency", target_id="x", rule_id="Bad Rule!",
             rule_version=1, condition="fault", observed_state="unavailable",
             monitoring_revision=1),
        dict(target_kind="dependency", target_id="x", rule_id="dependency_unavailable",
             rule_version=1, condition="observation_unknown", observed_state="unavailable",
             monitoring_revision=1),
    ):
        try:
            alert_service.normalize_platform_health(**bad)
        except ValueError:
            continue
        raise AssertionError(f"应当拒绝：{bad}")


class FakeChild:
    """假子进程：`code` 为 None 表示活着。"""

    def __init__(self, pid: int, code: int | None = None) -> None:
        self._pid = pid
        self.code = code

    @property
    def pid(self) -> int:
        return self._pid

    def poll(self) -> int | None:
        return self.code

    def terminate(self) -> None:
        self.code = -15


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _recording_supervisor(clock: FakeClock, *, spawn=None, roles=("api",)):
    writes: list[dict[str, Any]] = []

    def writer(**kwargs: Any) -> dict[str, Any]:
        writes.append(kwargs)
        return {"action": "created", "id": f"al_{len(writes)}"}

    supervisor = monitor.Supervisor(
        node_id="nd_platform_health",
        roles=tuple(roles),
        clock=clock,
        spawn=spawn if spawn is not None else (lambda role: FakeChild(4000)),
        platform_writer=writer,
        stable_seconds=30.0,
    )
    return supervisor, writes


def test_dependency_thresholds_need_three_failures_and_two_successes():
    """连续 3 次已完成失败才 fault；连续 2 次新鲜成功才恢复（可观测性 §6.3）。"""

    clock = FakeClock()
    supervisor, writes = _recording_supervisor(clock)

    supervisor._note_dependency_observation(healthy=False, completed=True)
    assert writes == [], writes
    supervisor._note_dependency_observation(healthy=False, completed=True)
    assert writes == [], writes
    supervisor._note_dependency_observation(healthy=False, completed=True)
    assert [w["rule_id"] for w in writes] == ["dependency_unavailable"], writes
    assert writes[0]["observed_state"] == "unavailable", writes

    supervisor._note_dependency_observation(healthy=True, completed=True)
    assert len(writes) == 1, writes
    supervisor._note_dependency_observation(healthy=True, completed=True)
    assert {"dependency_unavailable", "dependency_unobserved"} == {
        w["rule_id"] for w in writes[1:]
    }, writes

    # 未完成的探测既不计 fault 三段，也不冒充已观测：再来一次已完成失败仍不到阈值。
    written = len(writes)
    supervisor._note_dependency_observation(healthy=False, completed=False)
    assert len(writes) == written, writes
    supervisor._note_dependency_observation(healthy=False, completed=True)
    assert len(writes) == written, writes


def _control_rules(writes):
    """只看控制服务三类规则：`service_log_capacity` 是独立规则，会额外写一条 healthy。"""
    return [w for w in writes if str(w["rule_id"]).startswith("control_service_")]


def test_unexpected_exit_alerts_immediately_but_expected_stop_does_not():
    """非预期退出立即 critical；正常退出（预期停止）不报（可观测性 §6.3）。"""

    clock = FakeClock()
    supervisor, writes = _recording_supervisor(clock)

    supervisor.start("api")
    child = supervisor._children["api"]
    child.code = 1
    supervisor.tick()
    control_writes = _control_rules(writes)
    assert [w["rule_id"] for w in control_writes] == ["control_service_abnormal_exit"], writes
    assert control_writes[0]["control_role"] == "api", writes
    assert control_writes[0]["observed_state"] == "abnormal_exit", writes

    clock.advance(1)
    supervisor.tick()  # 退避：还没到重启时间，不得重复报
    assert len(_control_rules(writes)) == 1, writes

    clock.advance(monitor.EXIT_BACKOFF)
    supervisor.tick()  # 到点重启
    child = supervisor._children["api"]
    child.code = 0  # 预期停止
    supervisor.tick()
    assert [w["rule_id"] for w in _control_rules(writes)] == [
        "control_service_abnormal_exit"
    ], writes


def test_start_failure_alerts_and_still_counts_against_backoff():
    """启动失败：立即 critical(control_service_start_failed)，并计入崩溃退避。"""

    clock = FakeClock()
    attempts = {"n": 0}

    def spawn(role: str) -> FakeChild:
        attempts["n"] += 1
        raise OSError("exec failed")

    supervisor, writes = _recording_supervisor(clock, spawn=spawn)
    supervisor.start("api")
    assert [w["rule_id"] for w in writes] == ["control_service_start_failed"], writes
    assert writes[0]["control_role"] == "api", writes
    assert writes[0]["observed_state"] == "start_failed", writes
    state = supervisor.states["api"]
    assert state.consecutive_failures == 1, state
    assert state.pid is None, state
    assert state.next_start_at > clock(), state
    assert attempts["n"] == 1, attempts


def test_stable_runtime_recovers_once_per_role():
    """稳定运行满 stable_seconds：两条控制规则各收口一次，不逐轮重复写。"""

    clock = FakeClock()
    supervisor, writes = _recording_supervisor(clock)
    supervisor.start("api")
    clock.advance(31.0)
    supervisor.tick()
    stable = _control_rules(writes)
    assert {w["rule_id"] for w in stable} == {
        "control_service_abnormal_exit",
        "control_service_start_failed",
    }, writes
    assert {w["observed_state"] for w in stable} == {"healthy"}, writes
    clock.advance(31.0)
    supervisor.tick()
    assert len(_control_rules(writes)) == 2, writes
