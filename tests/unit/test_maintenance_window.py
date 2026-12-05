"""维护意图门禁：只有「匹配且有效」的窗口才证明控制服务的预期停止。

设计（可观测性 §6.3、部署与运维 §4.5）钉住四条语义，这里逐条覆盖：

1. 窗口只在 `[starts_at, ends_at)` 内、未撤销、且**组件匹配**时命中；
2. `component=None` 问的是用户级全局窗口，具体角色窗口不算；
3. 窗口最长 900 秒、不自动延长，作用域/组件/理由/授权人缺一不可；
4. `exit 0` / `SIGTERM` 单独都不豁免——门禁没命中就仍按非预期退出报。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dfc.cli import monitor
from dfc.services.system import maintenance
from dfc.services.system.alerts import clean_exit_code, expected_stop_authorized

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)


def _window(**overrides):
    fields = {
        "id": "mw_1",
        "scope": maintenance.SCOPE_CONTROL_SERVICE,
        "component": "api",
        "starts_at": NOW - timedelta(minutes=1),
        "ends_at": NOW + timedelta(minutes=5),
        "actor_id": "u_ops",
        "reason": "滚动发布 2026.12.05",
    }
    fields.update(overrides)
    return maintenance.MaintenanceWindow(**fields)


# ── 1/2. 命中判定 ────────────────────────────────────────────────────────


def test_window_covers_only_inside_its_own_span():
    window = _window()
    assert maintenance.window_covers(window, component="api", now=NOW)
    # 起点含、终点不含：结束那一刻窗口已经失效（不延长）。
    assert maintenance.window_covers(
        window, component="api", now=window.starts_at
    )
    assert not maintenance.window_covers(
        window, component="api", now=window.ends_at
    )
    # 过期窗口不算：过了结束时间就是没有意图。
    assert not maintenance.window_covers(
        window, component="api", now=window.ends_at + timedelta(seconds=1)
    )


def test_window_does_not_cover_another_role():
    window = _window(component="sched")
    assert not maintenance.window_covers(window, component="api", now=NOW)


def test_cancelled_window_never_covers():
    window = _window(cancelled_at=NOW - timedelta(seconds=1))
    assert not maintenance.window_covers(window, component="api", now=NOW)


def test_global_window_covers_every_role_but_role_window_is_not_global():
    global_window = _window(
        id="mw_all",
        scope=maintenance.SCOPE_USER_ALL,
        component=None,
        reason="整机停机维护",
    )
    assert maintenance.window_covers(global_window, component="api", now=NOW)
    assert maintenance.window_covers(global_window, component="node", now=NOW)
    # 问「有没有用户级全局窗口」时，具体角色的窗口不能冒充。
    assert maintenance.window_covers(global_window, component=None, now=NOW)
    assert not maintenance.window_covers(_window(), component=None, now=NOW)


# ── 3. 形状与不变量 ─────────────────────────────────────────────────────


def test_validate_accepts_a_legal_window():
    maintenance.validate_window(_window())
    maintenance.validate_window(
        _window(scope=maintenance.SCOPE_USER_ALL, component=None)
    )


@pytest.mark.parametrize(
    "overrides",
    [
        # 900 秒是硬上限：再长就变成长期静音开关。
        {
            "starts_at": NOW,
            "ends_at": NOW + timedelta(seconds=maintenance.MAX_WINDOW_SECONDS + 1),
        },
        {"scope": maintenance.SCOPE_USER_ALL, "component": "api"},
        {"component": "worker"},
        {"scope": "user_scope"},
        {"starts_at": NOW, "ends_at": NOW},
        {"reason": "   "},
        {"actor_id": ""},
        {"id": ""},
    ],
)
def test_validate_rejects_windows_that_would_become_a_silencer(overrides):
    with pytest.raises(ValueError):
        maintenance.validate_window(_window(**overrides))


def test_validate_rejects_naive_datetimes():
    naive = datetime(2026, 12, 5, 12, 0, 0)
    with pytest.raises(ValueError):
        maintenance.validate_window(_window(starts_at=naive))
    with pytest.raises(ValueError):
        maintenance.validate_window(_window(ends_at=naive))


@pytest.mark.parametrize("seconds", [1, 300, maintenance.MAX_WINDOW_SECONDS])
def test_validate_accepts_up_to_the_900_second_cap(seconds):
    maintenance.validate_window(
        _window(starts_at=NOW, ends_at=NOW + timedelta(seconds=seconds))
    )


# ── 窗口读取：一条 SQL 同时覆盖「全局」与「指定组件」 ─────────────────────


class _FakeDb:
    def __init__(self, row=None):
        self.row = row
        self.calls: list[tuple[str, tuple]] = []

    async def fetch_one(self, sql, params=()):
        self.calls.append((sql, params))
        return self.row


def test_active_window_maps_the_row_and_passes_component():
    row = {
        "id": "mw_1",
        "scope": "control_service",
        "component": "api",
        "owner_instance": "api@host1:4000",
        "owner_epoch": 7,
        "operation_ref": "REL-2026-12-05",
        "reason": "滚动发布",
        "actor_id": "u_ops",
        "starts_at": NOW - timedelta(minutes=1),
        "ends_at": NOW + timedelta(minutes=5),
        "cancelled_at": None,
        "created_at": NOW - timedelta(minutes=2),
    }
    db = _FakeDb(row)

    import asyncio

    window = asyncio.run(maintenance.active_window(db, "api", NOW))
    assert isinstance(window, maintenance.MaintenanceWindow)
    assert window.id == "mw_1"
    assert window.owner_instance == "api@host1:4000"
    assert window.owner_epoch == 7
    assert len(db.calls) == 1
    sql, params = db.calls[0]
    assert "dfc_maintenance_window" in sql
    assert "component IS NULL OR component = %s" in sql
    assert params == (NOW, NOW, "api")


def test_active_window_none_asks_for_the_global_window_only():
    db = _FakeDb(None)

    import asyncio

    assert asyncio.run(maintenance.active_window(db, None, NOW)) is None
    # component=None 会落到 `= NULL`（unknown），只剩全局行能命中。
    assert db.calls[-1][1][2] is None


# ── 4. 预期停止：退出码只是必要条件 ─────────────────────────────────────


@pytest.mark.parametrize("code", [0, -15])
def test_clean_exit_codes_with_a_window_are_expected_stops(code):
    assert clean_exit_code(code)
    assert expected_stop_authorized(code, "mw_1")


@pytest.mark.parametrize("code", [0, -15])
def test_clean_exit_codes_without_a_window_are_not_expected_stops(code):
    """exit 0 / SIGTERM 本身不豁免：缺意图仍是非预期退出（可观测性 §6.3）。"""

    assert not expected_stop_authorized(code, None)


@pytest.mark.parametrize("code", [-9, 1, 137])
def test_killed_or_crashing_exits_are_never_expected(code):
    """窗口不能豁免 kill -9 / 崩溃：那不是可信退出。"""

    assert not clean_exit_code(code)
    assert not expected_stop_authorized(code, "mw_1")


# ── 判定落在 Supervisor._record_exit 上（端到端到事件与写库调用）──────────


class _FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _FakeChild:
    def __init__(self, code: int | None, pid: int = 4000) -> None:
        self.pid = pid
        self._code = code

    def poll(self) -> int | None:
        return self._code

    def terminate(self) -> None:  # pragma: no cover - 不会用到
        pass

    def kill(self) -> None:  # pragma: no cover - 不会用到
        pass


def _supervisor(gate, *, code: int | None):
    writes: list[dict] = []

    def writer(**kwargs):
        writes.append(kwargs)
        return {"action": "created", "id": f"al_{len(writes)}"}

    clock = _FakeClock()
    supervisor = monitor.Supervisor(
        node_id="nd_t134",
        roles=("api",),
        clock=clock,
        spawn=lambda role: _FakeChild(code),
        platform_writer=writer,
        stable_seconds=30.0,
        maintenance_gate=gate,
    )
    supervisor.start("api")
    return supervisor, writes, clock


def _rules(writes):
    return [write["rule_id"] for write in writes]


def test_exit_zero_without_window_alerts_as_unexpected_exit():
    supervisor, writes, _ = _supervisor(lambda role: None, code=0)

    event = supervisor.check("api")

    assert _rules(writes) == ["control_service_abnormal_exit"]
    assert writes[0]["observed_state"] == "abnormal_exit"
    assert writes[0]["control_role"] == "api"
    assert event["action"] == "restart"
    assert event["maintenance_window_id"] is None


def test_sigterm_without_window_alerts_as_unexpected_exit():
    supervisor, writes, _ = _supervisor(lambda role: None, code=-15)

    event = supervisor.check("api")

    assert _rules(writes) == ["control_service_abnormal_exit"]
    assert event["action"] == "restart"


def test_exit_zero_inside_a_window_is_an_expected_stop():
    supervisor, writes, _ = _supervisor(lambda role: "mw_1", code=0)

    event = supervisor.check("api")

    # 命中的窗口冻结进事件，但不再写 critical：这才是「预期停止」。
    assert writes == []
    assert event["action"] == "stop"
    assert event["maintenance_window_id"] == "mw_1"
    assert "维护窗口 mw_1" in event["message"]


def test_sigterm_inside_a_window_is_an_expected_stop():
    supervisor, writes, _ = _supervisor(lambda role: "mw_7", code=-15)

    event = supervisor.check("api")

    assert writes == []
    assert event["action"] == "stop"
    assert event["maintenance_window_id"] == "mw_7"


def test_window_does_not_excuse_kill_or_crash():
    supervisor, writes, _ = _supervisor(lambda role: "mw_1", code=-9)

    event = supervisor.check("api")

    assert _rules(writes) == ["control_service_abnormal_exit"]
    assert event["action"] == "restart"


def test_broken_gate_fails_closed():
    """门禁读不到意图 = 没有意图：按非预期退出报，别把 critical 静默掉。"""

    def gate(role: str):
        raise RuntimeError("db down")

    supervisor, writes, _ = _supervisor(gate, code=0)

    event = supervisor.check("api")

    assert _rules(writes) == ["control_service_abnormal_exit"]
    assert event["action"] == "restart"
    assert event["maintenance_window_id"] is None
    assert supervisor._platform_errors == 1


def test_gate_is_only_asked_for_clean_exits():
    """崩溃码不必查库：窗口本来也豁免不了 kill -9 / 非零退出。"""

    asked: list[str] = []

    def gate(role: str):
        asked.append(role)
        return "mw_1"

    supervisor, writes, _ = _supervisor(gate, code=-9)

    supervisor.check("api")

    assert asked == []
    assert _rules(writes) == ["control_service_abnormal_exit"]
