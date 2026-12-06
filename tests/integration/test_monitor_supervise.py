"""`dfc.cli.monitor` 的真子进程验收：拉起、按退出码判定、有界退避与放弃。

与 `tests/unit/test_monitor.py` 的分工：单测用 `FakeChild` 验判定逻辑，这里走
`Supervisor` 的**默认** spawn 路径（`SubprocessChild` → `subprocess.Popen`），验的是
「真能拉起一个 OS 进程、拿到的退出码是真的、退避期间真的不并发起第二实例、放弃后
退出码真的能被上层读到」。

唯一注入的是时钟（`Supervisor(clock=...)`），把退避与「跑满 stable_seconds」压到毫秒级；
`subprocess` 本身不 mock，也不 skip。

注入点的由来：`control_argv(role, python=...)` 恒为 `(python, "-m", MODULES[role])`，
所以 `--python` 必须是一个**可执行**启动器——Windows 写 `.cmd`（`python x.py` 会被
`CreateProcess` 拒成 `WinError 193`），POSIX 写带 shebang 的 `.sh`。启动器忽略 `-m <模块>`，
只按 `DFC_SHIM_SEQ` 依次返回预设退出码，把调用次数记在 `DFC_SHIM_STATE`；模块名列在
`DFC_SHIM_HOLD` 里的角色则挂住不退（用来验「一个控制放弃不拖垮整体监管」）。

设计依据：`docs/design/数织云DFC架构设计.md:1502`——「仅对已 enabled 的异常退出服务有界
退避重启，旧进程及子树未确认退出时不得启动第二实例」。退出码语义按 `dfc/cli/monitor.py`
`:98-101` 的既定声明（0 正常、5 = 有控制被放弃重启）与 lead 的 A 裁定实现。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

import pytest

import support
from dfc.cli import common, monitor


#: 常驻 CLI 子进程专用的独立测试库：不随 `DFC_TEST_DB` 变化，避免与其他套件
#: 共用清场后的库；生产 `dfc-monitor.env` 里的 DSN 绝不能被这个子进程继承。
MONITOR_TEST_DB = "dfc_test_monitor_supervise"


def _monitor_dsn() -> str | None:
    """独立测试库 DSN；没有口令时返回 None（子进程不连库，照样验进程语义）。"""
    password = support.pg_password()
    if password is None:
        return None
    user = support._pg_env("DFC_PGUSER", "postgres")
    host = support._pg_env("DFC_PGHOST", "127.0.0.1")
    port = support._pg_env("DFC_PGPORT", "5432")
    return f"postgresql://{user}:{password}@{host}:{port}/{MONITOR_TEST_DB}"


def _ensure_monitor_db() -> str | None:
    """建库并按冻结 manifest 重建 schema；返回 DSN 供子进程注入。"""
    dsn = _monitor_dsn()
    if dsn is None:
        return None
    import psycopg

    from dfc.store import schema as db_schema

    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (MONITOR_TEST_DB,)
        ).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{MONITOR_TEST_DB}"')
    db_schema.apply_schema(dsn, rebuild=True)
    return dsn

#: 假控制进程：不依赖仓库代码，按 `DFC_SHIM_SEQ` 依次退出，或在 `DFC_SHIM_HOLD` 里挂住。
SHIM_SOURCE = '''\
"""看护验收用的最小控制进程：忽略 `-m <模块>`，按预设序列退出或挂住不退。"""

import os
import pathlib
import sys
import time

module = ""
for index, arg in enumerate(sys.argv):
    if arg == "-m" and index + 1 < len(sys.argv):
        module = sys.argv[index + 1]
hold = [name for name in os.environ.get("DFC_SHIM_HOLD", "").split(",") if name]
if module in hold:
    # 挂住的角色：活到被 monitor 终止，用来看「另一个控制被放弃时它是否还在被监管」。
    time.sleep(300.0)
    sys.exit(0)

state = pathlib.Path(os.environ["DFC_SHIM_STATE"])
runs = int(state.read_text("utf-8")) if state.exists() else 0
state.write_text(str(runs + 1), "utf-8")
codes = [int(part) for part in os.environ.get("DFC_SHIM_SEQ", "0").split(",")]
sys.exit(codes[min(runs, len(codes) - 1)])
'''


class Clock:
    """可推进的单调时钟（只替代 `time.monotonic`，进程本身是真的）。"""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _write_launcher(tmp_path: Path) -> str:
    """写一个可执行启动器，返回给 `Supervisor(python=...)` 用的绝对路径。"""

    script = tmp_path / "shim.py"
    script.write_text(SHIM_SOURCE, encoding="utf-8")
    if os.name == "nt":
        launcher = tmp_path / "shim.cmd"
        body = '@echo off\r\n"%s" "%%~dp0shim.py" %%*\r\n' % sys.executable
        launcher.write_bytes(body.encode("utf-8"))
    else:
        launcher = tmp_path / "shim.sh"
        launcher.write_text(
            '#!/bin/sh\nexec "%s" "$(dirname "$0")/shim.py" "$@"\n' % sys.executable,
            encoding="utf-8",
        )
        launcher.chmod(0o755)
    return str(launcher)


class _Launcher:
    """把 `tmp_path` 与 `monkeypatch` 绑在一起的小工厂（避免每个用例重复三行）。"""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.launcher = _write_launcher(tmp_path)

    def build(
        self,
        clock: Callable[[], float],
        *,
        seq: str = "0",
        roles: tuple[str, ...] = ("api",),
        hold: tuple[str, ...] = (),
        max_failures: int = 0,
        stable_seconds: float = monitor.STABLE_SECONDS,
    ) -> monitor.Supervisor:
        self.monkeypatch.setenv("DFC_SHIM_SEQ", seq)
        self.monkeypatch.setenv("DFC_SHIM_HOLD", ",".join(hold))
        self.monkeypatch.setenv("DFC_SHIM_STATE", str(self.tmp_path / "runs.txt"))
        role_dir = self.tmp_path / "roles"
        role_dir.mkdir(exist_ok=True)
        for role in roles:
            (role_dir / f"dfc-{role}.env").write_text("DFC_ENV=test\nDFC_DB_DSN=dbname=shim_test\n", encoding="utf-8")
        return monitor.Supervisor(
            node_id="node-supervise-test",
            roles=roles,
            python=self.launcher,
            role_env_dir=str(role_dir),
            clock=clock,
            max_failures=max_failures,
            stable_seconds=stable_seconds,
        )


def _start_one(supervisor: monitor.Supervisor) -> int:
    """走一轮巡检拉起控制，返回真子进程 pid。"""

    [event] = supervisor.tick()
    assert event["event"] == "monitor_spawn", event
    assert event["action"] == "start", event
    return int(event["pid"])


def _child(supervisor: monitor.Supervisor, role: str = "api") -> Any:
    """拿监护器手里的真子进程句柄（`ChildProcess`: `pid`/`poll`/`terminate`）。"""

    return supervisor._children[role]


def _await_exit(child: Any, timeout: float = 30.0) -> int:
    """等真子进程退出并返回它的退出码。"""

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        code = child.poll()
        if code is not None:
            return int(code)
        time.sleep(0.01)
    child.terminate()
    raise AssertionError(f"假控制进程 {child.pid} 未在 {timeout:.0f}s 内退出")


def _events(captured: str) -> list[dict[str, Any]]:
    """解析 stdout 的结构化事件（§2.4：stdout 只有结构化事件）。"""

    return [json.loads(line) for line in captured.splitlines() if line.strip()]


def test_exit_zero_is_a_normal_stop_without_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """① 真进程 exit 0：记 `monitor_exit`（action=stop），过后也不重启。"""

    clock = Clock()
    shim = _Launcher(tmp_path, monkeypatch)
    supervisor = shim.build(clock, seq="0")

    pid = _start_one(supervisor)
    assert _await_exit(_child(supervisor)) == 0

    [exit_event] = supervisor.tick()
    assert exit_event["event"] == "monitor_exit"
    assert exit_event["pid"] is None
    assert exit_event["exit_code"] == 0
    assert exit_event["action"] == "stop"
    assert exit_event["consecutive_failures"] == 0
    assert exit_event["backoff_seconds"] == 0.0

    state = supervisor.states["api"]
    assert state.stopped is True
    assert state.abandoned is False
    assert state.pid is None
    assert supervisor._children == {}

    # 再走十轮也不重启（正常退出不是崩溃）。
    clock.advance(10 * monitor.DEFAULT_INTERVAL)
    assert supervisor.tick() == []
    assert [c["state"] for c in supervisor.report(dry_run=False)["controls"]] == ["stopped"]
    assert supervisor.abandoned() is False

    emitted = _events(capsys.readouterr().out)
    assert [e["event"] for e in emitted] == ["monitor_spawn", "monitor_exit"]
    assert emitted[0]["pid"] == pid  # 拉起事件里记的是真 pid
    assert emitted[0]["argv"][-2:] == ["-m", "dfc.app"]


def test_crash_loop_backs_off_and_never_runs_two_instances(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """② 连崩 3 次：每次都换新 pid 重启，退避 2s→4s→8s，退避期间不起第二个。"""

    clock = Clock()
    shim = _Launcher(tmp_path, monkeypatch)
    supervisor = shim.build(clock, seq="7")

    pids: list[int] = []
    backoffs: list[float] = []
    for _ in range(3):
        pids.append(_start_one(supervisor))
        # 进程还活着：只 look 一眼，不并发起第二实例（设计 :1502）。
        assert supervisor.tick() == []
        assert _await_exit(_child(supervisor)) == 7

        [exit_event] = supervisor.tick()
        assert exit_event["event"] == "monitor_exit"
        assert exit_event["exit_code"] == 7
        assert exit_event["action"] == "restart"
        backoffs.append(exit_event["backoff_seconds"])

        state = supervisor.states["api"]
        assert state.next_start_at == clock.now + backoffs[-1]
        # 退避只过一半：仍不拉起。
        clock.advance(backoffs[-1] / 2)
        assert supervisor.tick() == []
        assert supervisor._children == {}
        # 越过 next_start_at，下一轮循环才拉起。
        clock.advance(backoffs[-1])

    assert pids[0] != pids[1] != pids[2]
    assert len(set(pids)) == 3
    assert backoffs == [2.0, 4.0, 8.0]
    assert supervisor.states["api"].exits == 3
    assert supervisor.states["api"].consecutive_failures == 3
    assert supervisor.abandoned() is False  # max_failures=0 表示不限
    # 有界：退避封顶 60s。
    assert monitor.backoff_seconds(10) == monitor.BACKOFF_CAP_SECONDS == 60.0
    assert monitor.backoff_seconds(0) == 0.0


def test_all_controls_abandoned_stops_the_supervisor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """③ `--max-failures 2`：第 3 次崩溃后放弃（`monitor_abandoned`），不再拉起。

    单 role 时放弃即「已无可监管对象」：`run_forever` 立即收摊并以 `EXIT_BACKOFF`（5）退出，
    让 systemd / servicectl 看到失败（`dfc/cli/monitor.py` 的退出码声明 + A 裁定）。
    """

    clock = Clock()
    shim = _Launcher(tmp_path, monkeypatch)
    supervisor = shim.build(clock, seq="7", max_failures=2)

    for attempt in range(1, 4):
        if attempt > 1:
            # 上一次崩溃后处于退避，先把时钟推过 next_start_at 才允许重新拉起。
            clock.advance(supervisor.states["api"].next_start_at - clock.now)
        _start_one(supervisor)
        assert _await_exit(_child(supervisor)) == 7
        [exit_event] = supervisor.tick()
        assert exit_event["exit_code"] == 7
        assert exit_event["consecutive_failures"] == attempt
    assert exit_event["action"] == "abandon"
    assert exit_event["backoff_seconds"] == 0.0

    state = supervisor.states["api"]
    assert state.abandoned is True
    assert supervisor.abandoned() is True

    # 放弃后再走多远都不拉起。
    clock.advance(10_000)
    assert supervisor.tick() == []
    assert supervisor._children == {}
    assert [c["state"] for c in supervisor.report(dry_run=False)["controls"]] == ["abandoned"]

    emitted = _events(capsys.readouterr().out)
    kinds = [e["event"] for e in emitted]
    assert kinds.count("monitor_spawn") == 3
    assert kinds.count("monitor_abandoned") == 1
    assert kinds[-2:] == ["monitor_exit", "monitor_abandoned"]

    # 常驻 CLI：真进程、真放弃 → 所有控制都放弃，进程自己以 EXIT_BACKOFF 退出。
    # 子进程显式连**测试库**、写**临时 spool**：`monitor_self_env()` 默认会读
    # 本机的 `dfc-monitor.env`（生产 DSN），不覆盖就会把控制日志写进生产库/
    # 生产 spool——登记被拒时每 tick 一条 warning，把 stderr 管道写满后死锁。
    test_dsn = _ensure_monitor_db()
    env = dict(
        os.environ,
        DFC_SHIM_SEQ="7",
        DFC_SHIM_STATE=str(tmp_path / "cli-runs.txt"),
        DFC_SERVICE_LOG_DIR=str(tmp_path / "cli-spool"),
        # 子进程输出 UTF-8（`common.emit()` 用 `ensure_ascii=False`，日志是中文）。
        # 与 `tests/integration/test_runtime_cli.py:39`、`test_retention.py:508` 同口径。
        PYTHONIOENCODING="utf-8",
    )
    # 没有可用测试库时显式清空：`monitor_self_env()` 里进程环境优先于 env 文件，
    # 空 DSN 会让 sink 保持关闭，绝不允许回落到 dfc-monitor.env 的生产库。
    env["DFC_DB_DSN"] = test_dsn or ""
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "dfc.cli.monitor",
            "--role",
            "api",
            "--max-failures",
            "2",
            "--interval",
            "0.2",
            "--python",
            shim.launcher,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        # Windows 控制台默认 GBK：子进程写的是 UTF-8 中文，不显式指定编码会在
        # reader 线程里抛 UnicodeDecodeError（`subprocess.py:1612 buffer.append(fh.read())`），
        # 结果是 `process.stdout.read()` 拿到 None。同 `test_runtime_cli.py:55-57`。
        encoding="utf-8",
        errors="replace",
        env=env,
    )
    stderr_lines: list[str] = []

    def _pump_stderr() -> None:
        """常驻读 stderr：父进程只读 stdout 时，子进程写满 64KB 管道即阻塞。"""
        assert process.stderr is not None
        for stderr_line in process.stderr:
            stderr_lines.append(stderr_line)

    stderr_pump = threading.Thread(
        target=_pump_stderr, name="monitor-stderr", daemon=True
    )
    stderr_pump.start()
    captured: list[str] = []
    try:
        abandoned_at = 0.0
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline:
            line = process.stdout.readline()
            if not line:
                assert process.poll() is None, f"monitor 提前退出（code={process.returncode}）"
                time.sleep(0.05)
                continue
            captured.append(line)
            if '"monitor_abandoned"' in line:
                abandoned_at = time.monotonic()
                break
        else:
            raise AssertionError("常驻 monitor 未在 60s 内发出 monitor_abandoned")
        code = process.wait(timeout=10.0)
        exited_after = time.monotonic() - abandoned_at
        captured.append(process.stdout.read())
    finally:
        if process.poll() is None:
            process.kill()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            pass
        stderr_pump.join(timeout=5)
    err = "".join(stderr_lines)
    assert code == monitor.EXIT_BACKOFF == 5, f"退出码 {code}（stderr: {err[-500:]}）"
    assert exited_after <= 1.0, f"放弃后 {exited_after:.2f}s 才退出，应立即收摊"
    cli_kinds = [e["event"] for e in _events("".join(captured))]
    assert cli_kinds.count("monitor_abandoned") == 1, cli_kinds
    assert "monitor_all_abandoned" in cli_kinds, cli_kinds
    # 收尾：先 shutdown（monitor_stopped），再由 main 发 monitor_exit_loop 后以 5 退出。
    assert cli_kinds[-2:] == ["monitor_stopped", "monitor_exit_loop"], cli_kinds

    # `--once` 干跑（部署自检）：不拉起进程，退出码因 abandoned() 恒 False 而为 0。
    once = subprocess.run(
        [
            sys.executable,
            "-m",
            "dfc.cli.monitor",
            "--once",
            "--role",
            "api",
            "--max-failures",
            "1",
            "--python",
            shim.launcher,
        ],
        capture_output=True,
        text=True,
        # 同上面的 Popen：不指定 encoding 时 Windows 用 GBK 解 UTF-8 中文，
        # reader 线程抛 UnicodeDecodeError → `once.stdout` 变成 None →
        # `_events(None)` 报 `AttributeError: 'NoneType' object has no attribute 'splitlines'`。
        encoding="utf-8",
        errors="replace",
        env=env,
        timeout=120,
    )
    assert once.returncode == common.EXIT_OK
    assert once.stdout is not None, f"`--once` 没拿到 stdout（stderr: {once.stderr[-500:] if once.stderr else ''}）"
    report = [e for e in _events(once.stdout) if e["event"] == "monitor_report"]
    assert report and [c["state"] for c in report[0]["controls"]] == ["not_started"]


def test_one_abandoned_control_does_not_stop_the_supervisor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """⑤ 双控制里只有一个崩到放弃：看护继续跑，但整体状态报不健康（停止时退出码 5）。

    钉住两件事：单个控制放弃**不拖垮**整体监管（`all_abandoned()` 为假、另一个子进程仍在被
    监管），以及 `abandoned()` 让「本次运行不健康」在上层可读（优雅停止时返回 `EXIT_BACKOFF`）。
    真起两个子进程：`api` 连崩到放弃，`sched` 挂住存活。这里用真时钟（退避 2s、4s 真等）。
    """

    shim = _Launcher(tmp_path, monkeypatch)
    supervisor = shim.build(
        time.monotonic,
        seq="7",
        roles=("api", "sched"),
        hold=(monitor.MODULES["sched"],),
        max_failures=2,
    )
    observed: dict[str, Any] = {}

    def should_stop() -> bool:
        if not supervisor.states["api"].abandoned:
            return False
        child = supervisor._children.get("sched")
        observed["sched_alive"] = child is not None and child.poll() is None
        observed["abandoned"] = supervisor.abandoned()
        observed["all_abandoned"] = supervisor.all_abandoned()
        return True

    try:
        code = supervisor.run_forever(should_stop=should_stop)
    finally:
        for role in list(supervisor._children):
            supervisor._children.pop(role).terminate()

    assert code == monitor.EXIT_BACKOFF == 5
    assert observed == {"sched_alive": True, "abandoned": True, "all_abandoned": False}, observed
    assert supervisor._children == {}  # shutdown 已收尾
    assert supervisor.states["sched"].exits == 0  # 另一个控制没被连坐重启

    kinds = [e["event"] for e in _events(capsys.readouterr().out)]
    assert kinds[0] == "monitor_ready"
    assert kinds.count("monitor_abandoned") == 1
    assert "monitor_all_abandoned" not in kinds  # 只放弃了一个，不走「全部放弃」提前收摊
    assert kinds[-1] == "monitor_stopped"


def test_running_past_stable_seconds_resets_the_failure_counter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """④ 跑满 `stable_seconds` 后再崩：失败计数清零重记，不被判成崩溃循环。"""

    clock = Clock()
    shim = _Launcher(tmp_path, monkeypatch)
    # max_failures=2：若不清零，第 3 次崩溃就会放弃。
    supervisor = shim.build(clock, seq="7", max_failures=2, stable_seconds=30.0)

    _start_one(supervisor)
    assert _await_exit(_child(supervisor)) == 7
    [first] = supervisor.tick()
    assert first["consecutive_failures"] == 1
    clock.advance(2.5)

    _start_one(supervisor)
    clock.advance(45.0)  # 真进程照常退出，但按注入时钟它已跑满 30s
    assert _await_exit(_child(supervisor)) == 7
    [second] = supervisor.tick()
    assert second["event"] == "monitor_exit"
    assert second["runtime_seconds"] == 45.0
    assert second["consecutive_failures"] == 1  # 清零后重新从 1 记
    assert second["action"] == "restart"
    assert second["backoff_seconds"] == 2.0
    assert supervisor.states["api"].abandoned is False
    assert supervisor.abandoned() is False

    emitted = _events(capsys.readouterr().out)
    assert "monitor_abandoned" not in [e["event"] for e in emitted]
