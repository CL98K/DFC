"""连续两次就绪才收口：单次就绪只是 `starting`（可观测性 §6.3）。

旧口径是「进程活着 + 跑满 `stable_seconds` = healthy」，把「没退出」当成「服务好了」：
卡在启动失败、依赖探不通、端口没开、心跳还在写但 readiness 一直 not_ready 的进程
都会被静默收口。设计要求的恢复判据是**新进程身份核实 + 连续 2 次服务就绪证据**，
所以这里钉住：

1. 一次就绪 → `starting`，不写 healthy；
2. 连续两次（且间隔够）→ `healthy`；
3. 中间任何一次不健康 → 计数归零，必须重新连续两次；
4. 同一轮重复读（间隔不足）不算第二份证据；
5. 没接就绪探针时保留旧的「稳定运行即收口」，干跑与既有用例行为不变。
"""

from __future__ import annotations

import pytest

from dfc.cli import monitor


def test_ready_streak_threshold_is_two():
    """门限是设计里的「连续 2 次」，不是 1 也不是 3。"""

    assert monitor.READY_STREAK == 2
    assert monitor._HealthStreak().threshold == monitor.READY_STREAK


def test_first_ready_sample_is_only_starting():
    streak = monitor._HealthStreak(threshold=2, interval=10.0)

    assert streak.observe("api", ready=True, now=100.0) == "starting"
    assert streak.streak("api") == 1


def test_two_ready_samples_with_enough_gap_recover():
    streak = monitor._HealthStreak(threshold=2, interval=10.0)

    assert streak.observe("api", ready=True, now=100.0) == "starting"
    assert streak.observe("api", ready=True, now=110.0) == "healthy"
    assert streak.streak("api") == 2


def test_repeated_read_in_the_same_window_is_not_a_second_evidence():
    """巡检粒度比心跳短：同一份心跳不能被数成两次就绪。"""

    streak = monitor._HealthStreak(threshold=2, interval=10.0)

    assert streak.observe("api", ready=True, now=100.0) == "starting"
    assert streak.observe("api", ready=True, now=104.0) == "skipped"
    assert streak.streak("api") == 1
    # 间隔够了才算第二份证据。
    assert streak.observe("api", ready=True, now=110.0) == "healthy"


def test_any_not_ready_sample_resets_the_streak():
    """恢复必须是**连续**的：中间坏一次就从头数。"""

    streak = monitor._HealthStreak(threshold=2, interval=10.0)

    assert streak.observe("api", ready=True, now=100.0) == "starting"
    assert streak.observe("api", ready=False, now=110.0) == "not_ready"
    assert streak.streak("api") == 0
    assert streak.observe("api", ready=True, now=120.0) == "starting"
    assert streak.observe("api", ready=True, now=130.0) == "healthy"


def test_streaks_are_per_target():
    streak = monitor._HealthStreak(threshold=2, interval=10.0)

    assert streak.observe("api", ready=True, now=100.0) == "starting"
    # 另一个角色的证据不能给 api 凑数。
    assert streak.observe("sched", ready=True, now=105.0) == "starting"
    assert streak.streak("api") == 1
    assert streak.observe("api", ready=True, now=110.0) == "healthy"
    assert streak.streak("sched") == 1


def test_reset_clears_one_target_or_everything():
    streak = monitor._HealthStreak(threshold=2, interval=1.0)
    streak.observe("api", ready=True, now=100.0)
    streak.observe("sched", ready=True, now=100.0)

    streak.reset("api")
    assert streak.streak("api") == 0
    assert streak.streak("sched") == 1

    streak.reset()
    assert streak.streak("sched") == 0


# ── Supervisor 侧：收口只在连续达标时发生 ────────────────────────────────


class _FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _AliveChild:
    def __init__(self, pid: int = 4000) -> None:
        self.pid = pid

    def poll(self):
        return None

    def terminate(self) -> None:  # pragma: no cover - 不会用到
        pass

    def kill(self) -> None:  # pragma: no cover - 不会用到
        pass


def _supervisor(*, ready_probe=None, roles=("api",)):
    writes: list[dict] = []

    def writer(**kwargs):
        writes.append(kwargs)
        return {"action": "created", "id": f"al_{len(writes)}"}

    clock = _FakeClock()
    supervisor = monitor.Supervisor(
        node_id="nd_t134",
        roles=tuple(roles),
        clock=clock,
        spawn=lambda role: _AliveChild(),
        platform_writer=writer,
        stable_seconds=30.0,
        ready_probe=ready_probe,
    )
    for name in roles:
        supervisor.start(name)
    return supervisor, writes, clock


def test_single_ready_sample_does_not_close_the_alert():
    """跑满 stable_seconds 但只有一份就绪证据：不写 healthy，只记 starting。"""

    supervisor, writes, clock = _supervisor(ready_probe=lambda role: True)
    clock.advance(31.0)

    event = supervisor.check("api")

    assert event is None
    assert writes == []
    assert supervisor._health_streak.streak("api") == 1


def test_second_ready_sample_closes_the_alert_once():
    supervisor, writes, clock = _supervisor(ready_probe=lambda role: True)
    clock.advance(31.0)
    supervisor.check("api")
    # 间隔不足：同一份心跳不算第二次证据。
    clock.advance(2.0)
    supervisor.check("api")
    assert writes == []

    clock.advance(monitor.READY_SAMPLE_SECONDS)
    supervisor.check("api")

    assert [write["rule_id"] for write in writes] == [
        "control_service_abnormal_exit",
        "control_service_start_failed",
    ]
    assert {write["observed_state"] for write in writes} == {"healthy"}
    assert {write["control_role"] for write in writes} == {"api"}
    # 每个角色只收口一次。
    clock.advance(60.0)
    supervisor.check("api")
    assert len(writes) == 2


def test_not_ready_process_never_closes_the_alert():
    """活着但服务不就绪（启动失败/依赖不通）：一直停在 starting，不收口。"""

    supervisor, writes, clock = _supervisor(ready_probe=lambda role: False)
    for _ in range(5):
        clock.advance(30.0)
        supervisor.check("api")

    assert writes == []
    assert supervisor._health_streak.streak("api") == 0


def test_without_a_ready_probe_the_old_behaviour_is_kept():
    """没接就绪探针（干跑/无 DSN）：沿用「稳定运行即收口」，不改变既有行为。"""

    supervisor, writes, clock = _supervisor(ready_probe=None)
    clock.advance(31.0)

    supervisor.check("api")

    assert len(writes) == 2


def test_broken_ready_probe_does_not_recover():
    """读不到就绪证据就不收口：不能让一次查询异常把 critical 静默掉。"""

    def probe(role: str):
        raise RuntimeError("db down")

    supervisor, writes, clock = _supervisor(ready_probe=probe)
    clock.advance(31.0)
    supervisor.check("api")

    assert writes == []
    assert supervisor._health_streak.streak("api") == 0
    assert supervisor._platform_errors == 1


def test_exit_resets_the_readiness_streak():
    """进程退出=代次换了：上一代的就绪证据不能留给新进程。"""

    supervisor, writes, clock = _supervisor(ready_probe=lambda role: True)
    clock.advance(31.0)
    supervisor.check("api")
    assert supervisor._health_streak.streak("api") == 1

    # 直接记一次「在维护窗口内的预期停止」，顺带验证 streak 归零。
    supervisor._children["api"] = type(
        "C", (), {"pid": 4000, "poll": lambda self: 0}
    )()
    supervisor._maintenance_gate = lambda role: "mw_1"
    supervisor.check("api")

    assert supervisor._health_streak.streak("api") == 0


@pytest.mark.parametrize("role", ["api", "sched", "resource", "node"])
def test_every_control_role_uses_the_same_gate(role):
    """四个控制同一个判据：没有哪个角色因为「重启无所谓」被特殊对待。"""

    supervisor, writes, clock = _supervisor(
        ready_probe=lambda name: True, roles=(role,)
    )
    assert role in monitor.CONTROLS
    supervisor.start(role)
    clock.advance(31.0)
    supervisor.check(role)

    assert writes == []
