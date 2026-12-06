"""`dfc.cli.monitor` 的单元测试：有界退避、崩溃计数、干跑与看护日志字段。

全部用注入的假时钟与假子进程，不真起 api/sched/resource/node 任何一个控制进程；
`--once` 走 `main()` 直接断言退出码与 stdout 的 `monitor_report`。
"""

from __future__ import annotations

import json
import logging
import socket
import sys
from typing import Any

import pytest

from dfc.cli import monitor, preflight


class FakeChild:
    """假子进程：`code` 为 `None` 表示还活着，赋值即模拟退出。"""

    def __init__(self, pid: int) -> None:
        self._pid = pid
        self.code: int | None = None
        self.terminated = 0

    @property
    def pid(self) -> int:
        return self._pid

    def poll(self) -> int | None:
        return self.code

    def terminate(self) -> None:
        self.terminated += 1
        if self.code is None:  # 收到 SIGTERM 后收敛，避免 shutdown 等待超时
            self.code = -15


class FakeClock:
    """可推进的单调时钟。"""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_supervisor(
    clock: FakeClock,
    *,
    roles: tuple[str, ...] = ("api",),
    max_failures: int = 0,
    stable_seconds: float = monitor.STABLE_SECONDS,
) -> tuple[monitor.Supervisor, list[FakeChild]]:
    """造一个只记账不真起进程的监护器，返回它与按顺序产生的假子进程。"""

    children: list[FakeChild] = []

    def spawn(role: str) -> FakeChild:  # noqa: ARG001 - 签名对齐 ChildProcess 工厂
        child = FakeChild(pid=5000 + len(children))
        children.append(child)
        return child

    supervisor = monitor.Supervisor(
        node_id="node-test",
        roles=roles,
        python="/usr/bin/python3",
        clock=clock,
        spawn=spawn,
        max_failures=max_failures,
        stable_seconds=stable_seconds,
    )
    return supervisor, children


def emitted(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    """把 stdout 的一行一 JSON 事件全解析出来。"""

    out = capsys.readouterr().out
    return [json.loads(line) for line in out.splitlines() if line.strip()]


@pytest.fixture(autouse=True)
def _isolate_business_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """切断用例对宿主环境是否导出业务 secret 的依赖。

    `monitor.main()` 启动时会跑 `preflight.check_monitor_environment`：进程环境里
    只要有 `MONITOR_FORBIDDEN_SECRETS` 中除 `DFC_DB_DSN` 之外的 secret（例如开发者
    机器或 CI 上导出的 `DFC_SECRET_KEY`）就拒启，退出码 2。门禁本身是对的，红的是
    测试不密闭——它们只清了 `DFC_DB_DSN`。这里按门禁同一份名单逐个清空，让用例在
    「宿主干净」和「宿主已导出 secret」两种机器上表现一致。
    """

    allowed = frozenset(preflight.MONITOR_ALLOWED_SECRETS)
    for name in preflight.MONITOR_FORBIDDEN_SECRETS:
        if name in allowed:
            continue
        monkeypatch.delenv(name, raising=False)


def test_backoff_seconds_doubles_and_caps() -> None:
    assert monitor.backoff_seconds(0) == 0.0
    assert monitor.backoff_seconds(-3) == 0.0
    assert [monitor.backoff_seconds(n) for n in (1, 2, 3, 4, 5)] == [2.0, 4.0, 8.0, 16.0, 32.0]
    assert monitor.backoff_seconds(6) == monitor.BACKOFF_CAP_SECONDS == 60.0
    assert monitor.backoff_seconds(99) == 60.0
    # base/cap 可覆盖，且 cap 是硬上限
    assert monitor.backoff_seconds(2, base=1.0, cap=3.0) == 2.0
    assert monitor.backoff_seconds(4, base=1.0, cap=3.0) == 3.0


def test_control_argv_covers_the_four_controls() -> None:
    assert monitor.CONTROLS == ("api", "sched", "resource", "node")
    assert set(monitor.MODULES) == set(monitor.CONTROLS)
    for role in monitor.CONTROLS:
        assert monitor.control_argv(role, python="/usr/bin/python3") == (
            "/usr/bin/python3",
            "-m",
            monitor.MODULES[role],
        )
    # 不显式给解释器时用本进程解释器（monitor 与四控制同 venv）
    assert monitor.control_argv("api")[0] == sys.executable
    with pytest.raises(ValueError):
        monitor.control_argv("worker")  # worker 不归 monitor 管


def test_exit_code_is_recorded_and_not_swallowed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock)
    supervisor.start("api")
    assert supervisor.tick(dry_run=True) == []  # 活着：不算退出，不出事件
    assert supervisor.report(dry_run=True)["controls"][0]["state"] == "running"

    clock.advance(1.5)
    children[0].code = 7
    event = supervisor.check("api")
    assert event is not None
    assert event["exit_code"] == 7  # 退出码原样上报
    assert event["action"] == "restart"
    assert event["consecutive_failures"] == 1
    assert event["backoff_seconds"] == 2.0
    assert event["runtime_seconds"] == 1.5

    state = supervisor.states["api"]
    assert state.last_exit_code == 7
    assert state.exits == 1
    assert state.next_start_at == pytest.approx(clock.now + 2.0)

    lines = emitted(capsys)
    exits = [line for line in lines if line["event"] == "monitor_exit"]
    assert len(exits) == 1
    assert exits[0]["exit_code"] == 7
    assert exits[0]["role"] == "api"
    assert exits[0]["node_id"] == "node-test"


def test_backoff_grows_with_consecutive_crashes(capsys: pytest.CaptureFixture[str]) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock)
    delays: list[float] = []
    for index, expected in enumerate((2.0, 4.0, 8.0), start=1):
        supervisor.start("api")
        clock.advance(1.0)
        children[-1].code = 1
        event = supervisor.check("api")
        assert event is not None
        assert event["consecutive_failures"] == index
        assert event["backoff_seconds"] == expected
        delays.append(event["backoff_seconds"])
        clock.advance(expected)  # 退避期满，下一轮可以再拉起
    assert delays == [2.0, 4.0, 8.0]
    assert len(children) == 3


def test_zero_exit_is_a_normal_stop_and_is_not_restarted(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock)
    supervisor.start("api")
    clock.advance(3.0)
    children[0].code = 0
    event = supervisor.check("api")
    assert event is not None
    assert event["action"] == "stop"
    assert event["exit_code"] == 0
    assert event["backoff_seconds"] == 0.0

    state = supervisor.states["api"]
    assert state.stopped is True
    assert state.consecutive_failures == 0

    for _ in range(3):  # 之后每一轮巡检都不该再拉起
        clock.advance(monitor.BACKOFF_CAP_SECONDS)
        supervisor.tick()
    assert len(children) == 1
    assert supervisor.report(dry_run=True)["controls"][0]["state"] == "stopped"


def test_stable_runtime_resets_the_failure_counter(capsys: pytest.CaptureFixture[str]) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock)
    supervisor.start("api")
    clock.advance(1.0)
    children[0].code = 1
    assert supervisor.check("api")["consecutive_failures"] == 1  # type: ignore[index]
    clock.advance(2.0)  # 退避期满

    supervisor.start("api")
    clock.advance(monitor.STABLE_SECONDS + 0.5)  # 跑满稳定期再崩：不算崩溃循环
    children[1].code = 1
    event = supervisor.check("api")
    assert event is not None
    assert event["consecutive_failures"] == 1
    assert event["backoff_seconds"] == 2.0
    assert event["runtime_seconds"] == pytest.approx(monitor.STABLE_SECONDS + 0.5)


def test_dry_run_waits_out_the_backoff_without_spawning(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock)
    supervisor.start("api")
    clock.advance(1.0)
    children[0].code = 1
    supervisor.check("api")
    capsys.readouterr()

    events = supervisor.tick(dry_run=True)
    assert len(children) == 1  # 干跑绝不 spawn
    assert events[0]["action"] == "wait_backoff"
    assert events[0]["wait_seconds"] == pytest.approx(2.0)
    control = supervisor.report(dry_run=True)["controls"][0]
    assert control["state"] == "backoff"
    assert control["next_start_in_seconds"] == pytest.approx(2.0)

    clock.advance(2.0)
    events = supervisor.tick(dry_run=True)
    assert events[0]["action"] == "start"
    assert events[0]["argv"] == ["/usr/bin/python3", "-m", "dfc.app"]
    assert len(children) == 1


def test_plan_once_dry_run_covers_four_controls_and_spawns_nothing(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock, roles=monitor.CONTROLS)
    report = supervisor.plan_once()

    assert children == []
    assert report["dry_run"] is True
    assert report["node_id"] == "node-test"
    assert report["interval"] == monitor.DEFAULT_INTERVAL
    assert report["roles"] == list(monitor.CONTROLS)
    assert [control["role"] for control in report["controls"]] == list(monitor.CONTROLS)
    assert {control["state"] for control in report["controls"]} == {"not_started"}
    assert "未 ready 不算退出" in report["note"]
    assert "不监管 PostgreSQL/worker/NATS" in report["note"]

    plans = [line for line in emitted(capsys) if line["event"] == "monitor_plan"]
    assert len(plans) == 4
    assert {line["role"] for line in plans} == set(monitor.CONTROLS)


def test_max_failures_abandons_the_control(capsys: pytest.CaptureFixture[str]) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock, max_failures=2)
    events: list[dict[str, Any]] = []
    for _ in range(3):
        supervisor.start("api")
        clock.advance(1.0)
        children[-1].code = 1
        event = supervisor.check("api")
        assert event is not None
        events.append(event)
        clock.advance(monitor.BACKOFF_CAP_SECONDS)

    assert [event["action"] for event in events] == ["restart", "restart", "abandon"]
    assert events[-1]["backoff_seconds"] == 0.0
    assert supervisor.states["api"].consecutive_failures == 3
    assert supervisor.abandoned() is True

    supervisor.tick()
    assert len(children) == 3  # 放弃后不再拉起
    assert supervisor.report(dry_run=True)["controls"][0]["state"] == "abandoned"
    kinds = [line["event"] for line in emitted(capsys)]
    assert "monitor_abandoned" in kinds


def test_watch_events_carry_node_role_instance_and_pid(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded: list[tuple[str, dict[str, Any]]] = []

    def recorder(level: int, event: str, msg: str, **fields: Any) -> None:  # noqa: ARG001
        recorded.append((event, fields))

    monkeypatch.setattr(monitor.common, "event_log", recorder)
    clock = FakeClock()
    supervisor, _children = make_supervisor(clock)
    supervisor.start("api")

    event, fields = recorded[-1]
    assert event == "monitor_spawn"
    assert fields["node_id"] == "node-test"
    assert fields["role"] == "api"
    assert fields["instance"] == monitor.state_instance("api", 5000)
    assert fields["instance"] == f"api@{socket.gethostname()}:5000"
    assert fields["pid"] == 5000
    # 日志侧身份是进程级，被监管角色另记 control 字段
    assert fields["control"] == "api"

    line = emitted(capsys)[-1]  # stdout 事件仍用精确字段名
    assert line["event"] == "monitor_spawn"
    assert line["role"] == "api"
    assert line["pid"] == 5000


def test_main_once_is_a_dry_run_and_returns_ok(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    monkeypatch.setattr(monitor.common, "setup_logging", lambda *a, **k: None)
    # 隔离系统角色 env：本机若已安装 dfc-monitor.env，单测不能意外连库。
    monkeypatch.setenv("DFC_MONITOR_ENV_FILE", str(tmp_path / "absent-monitor.env"))
    monkeypatch.delenv("DFC_DB_DSN", raising=False)
    monkeypatch.delenv("DFC_SECRET_KEY", raising=False)
    code = monitor.main(["--once", "--role", "api", "--node-id", "node-under-test"])
    assert code == monitor.common.EXIT_OK == 0

    reports = [line for line in emitted(capsys) if line["event"] == "monitor_report"]
    assert len(reports) == 1
    report = reports[0]
    assert report["dry_run"] is True
    assert report["node_id"] == "node-under-test"
    assert [control["role"] for control in report["controls"]] == ["api"]
    assert report["controls"][0]["state"] == "not_started"


def test_main_reads_dsn_from_role_env_file_without_argv(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    monkeypatch.setattr(monitor.common, "setup_logging", lambda *a, **k: None)
    monkeypatch.delenv("DFC_DB_DSN", raising=False)
    role_env = tmp_path / "dfc-monitor.env"
    role_env.write_text(
        "DFC_MONITOR_NODE_ID=monitor-from-file\n"
        "DFC_DB_DSN=postgresql://dfc_monitor@127.0.0.1:5432/dfc\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DFC_MONITOR_ENV_FILE", str(role_env))

    captured: dict[str, Any] = {}

    class FakeSink:
        def stop(self) -> None:
            captured["sink_stopped"] = True

    class FakeSupervisor:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

        def plan_once(self, probe: bool) -> dict[str, Any]:
            captured["probe"] = probe
            return {"dry_run": not probe, "controls": []}

        def abandoned(self) -> bool:
            return False

    monkeypatch.setattr(monitor, "Supervisor", FakeSupervisor)
    from dfc.services.system import control_log

    monkeypatch.setattr(control_log, "start_control_log_sink", lambda **k: FakeSink())

    code = monitor.main(["--once", "--no-supervise", "--role", "api"])
    assert code == monitor.common.EXIT_OK
    # 命令行里没有 DSN；DSN 来自角色 env 文件并只交给探测，不进子进程环境。
    assert captured["dsn"] == "postgresql://dfc_monitor@127.0.0.1:5432/dfc"
    assert captured["probe"] is True
    assert "DFC_DB_DSN" not in captured["env"]
    assert captured["sink_stopped"] is True


def test_main_warns_that_cli_dsn_is_deprecated(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path,
) -> None:
    monkeypatch.setattr(monitor.common, "setup_logging", lambda *a, **k: None)
    monkeypatch.setenv("DFC_MONITOR_ENV_FILE", str(tmp_path / "absent.env"))
    monkeypatch.delenv("DFC_DB_DSN", raising=False)

    class FakeSupervisor:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def plan_once(self, probe: bool) -> dict[str, Any]:
            return {"dry_run": not probe, "controls": []}

        def abandoned(self) -> bool:
            return False

    monkeypatch.setattr(monitor, "Supervisor", FakeSupervisor)
    from dfc.services.system import control_log

    class FakeSink:
        def stop(self) -> None:
            pass

    monkeypatch.setattr(control_log, "start_control_log_sink", lambda **k: FakeSink())

    with caplog.at_level(logging.WARNING, logger="dfc.monitor"):
        code = monitor.main(
            ["--once", "--dsn", "postgresql://postgres:secret@127.0.0.1/dfc"]
        )
    assert code == monitor.common.EXIT_OK
    assert any("已弃用" in record.getMessage() for record in caplog.records)


def test_shutdown_terminates_running_children(capsys: pytest.CaptureFixture[str]) -> None:
    clock = FakeClock()
    supervisor, children = make_supervisor(clock, roles=("api", "sched"))
    supervisor.start("api")
    supervisor.start("sched")
    capsys.readouterr()

    supervisor.shutdown()
    assert [child.terminated for child in children] == [1, 1]
    stopped = [line for line in emitted(capsys) if line["event"] == "monitor_stopped"]
    assert len(stopped) == 1
    assert stopped[0]["roles"] == ["api", "sched"]
    assert stopped[0]["still_running"] == []
