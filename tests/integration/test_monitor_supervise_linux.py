"""`dfc.cli.monitor` 真监护：**真时钟 + 真子进程**在 Linux/WSL 上的取证。

与 `tests/integration/test_monitor_supervise.py` 的分工（两份都在，缺一不可）：

====================  ==========================================  ==============================
文件                  注入                                  覆盖的问题
====================  ==========================================  ==============================
test_monitor_supervise 假时钟（`Supervisor(clock=Clock())`）     退避/清零的**判定逻辑**与边界
本文件                 什么都不注入（真 `time.monotonic`）      常驻循环 `run_forever` 在**真时间**下
                                                              的退避、`should_stop` 轮询、收尾
====================  ==========================================  ==============================

差异文档 `docs/impl/文档与实现差异.md` §4 第 2 条原先记的是「`dfc/cli/monitor.py` 只
`--once` 干跑过，没在 Linux 真跑」。本文件把这条闭合到「真起子进程、真等退避、真退出码」：

1. `test_exit_zero_is_a_normal_stop_under_run_forever`：exit 0 → `monitor_exit`（action=stop），
   此后不再拉起（子进程只被拉起 1 次，计数不增）。
2. `test_crash_loop_restarts_with_growing_real_backoff`：连崩 3 次 → 每次 `action=='restart'`、
   `exit_code==7`；**真实**重启间隔单调不减（间隔由子进程自己记的 `time.monotonic()` 算出，
   不是实现自报的字段）。
3. `test_max_failures_abandons_and_exits_with_backoff_code`：`max_failures=2` → 第 3 次崩溃
   `monitor_abandoned`，`run_forever()` 以 `EXIT_BACKOFF`（5）返回。
4. `test_stable_runtime_resets_failure_counter`：真跑满 `stable_seconds` 再崩 → 失败计数清零，
   从 1 重新记（不会被误判成崩溃循环）。
5. `test_plan_once_does_not_spawn`：`--once`/`plan_once()` 干跑一轮，一个子进程都不起。

注入点（`dfc/cli/monitor.py` 的真实签名，`grep -n` 取证）：

- `monitor.Supervisor(*, node_id, roles=CONTROLS, python=None, clock=time.monotonic,
  spawn=None, max_failures=0, interval=DEFAULT_INTERVAL, stable_seconds=STABLE_SECONDS)`
  （`dfc/cli/monitor.py:205-216`）—— 只传 `python`/`max_failures`/`interval`/`stable_seconds`，
  **不传 `clock`、不传 `spawn`**：时钟与子进程都是真的。
- `Supervisor.run_forever(*, should_stop=None) -> int`（`:521`）、`Supervisor.plan_once()`（`:466`）。
- `control_argv(role, *, python=None) -> tuple[str, ...]`（`:164`）恒为 `(python, "-m", MODULES[role])`，
  所以 `--python` 必须是一个**可执行启动器**：POSIX 写带 shebang 的 `.sh`（Windows 写 `.cmd`，
  见 `_write_launcher`）。启动器忽略 `-m <模块>`，只按 `DFC_SHIM_SEQ` 依次返回预设退出码、
  按 `DFC_SHIM_SLEEP_SEQ` 决定活多久，并把每次调用记进 `DFC_SHIM_RUNS`。

`subprocess` 不 mock、不 skip；除 `DFC_SHIM_*` 与 `tmp_path` 外不依赖任何环境（不连
PostgreSQL：监护路径只看子进程存活，`dfc/cli/monitor.py:20-24`）。
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from dfc.cli import common, monitor

#: 假控制进程：忽略 `-m <模块>`，按 `DFC_SHIM_SEQ`/`DFC_SHIM_SLEEP_SEQ` 退出或先活一会儿。
#: 每次调用都把自己的 `time.monotonic()` 与 pid 追加到 `DFC_SHIM_RUNS`——重启间隔由**子进程
#: 自己**记录，避免用被测实现自报的字段自证。
SHIM_SOURCE = '''\
# 看护取证用的最小控制进程（只用标准库，不 import 仓库代码）。
import os
import pathlib
import sys
import time

state = pathlib.Path(os.environ["DFC_SHIM_STATE"])
runs = int(state.read_text("utf-8")) if state.exists() else 0
state.write_text(str(runs + 1), "utf-8")

started = time.monotonic()
with pathlib.Path(os.environ["DFC_SHIM_RUNS"]).open("a", encoding="utf-8") as fh:
    fh.write("%.6f %d %d\\n" % (started, os.getpid(), runs))

codes = [int(part) for part in os.environ.get("DFC_SHIM_SEQ", "0").split(",") if part.strip()]
sleeps = [
    float(part)
    for part in os.environ.get("DFC_SHIM_SLEEP_SEQ", "").split(",")
    if part.strip()
]
delay = sleeps[min(runs, len(sleeps) - 1)] if sleeps else 0.0
if delay > 0:
    time.sleep(delay)
sys.exit(codes[min(runs, len(codes) - 1)])
'''


def _write_launcher(tmp_path: Path) -> str:
    """写一个可执行启动器，返回给 `Supervisor(python=...)` 的绝对路径。"""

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


def _build(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    seq: str = "7",
    sleep_seq: str = "",
    max_failures: int = 0,
    stable_seconds: float = monitor.STABLE_SECONDS,
    interval: float = 0.05,
) -> monitor.Supervisor:
    """真时钟、真子进程的监护器（只把退避之外的巡检间隔压小，让用例跑得快）。"""

    monkeypatch.setenv("DFC_SHIM_SEQ", seq)
    monkeypatch.setenv("DFC_SHIM_SLEEP_SEQ", sleep_seq)
    monkeypatch.setenv("DFC_SHIM_STATE", str(tmp_path / "runs.txt"))
    monkeypatch.setenv("DFC_SHIM_RUNS", str(tmp_path / "runs.log"))
    role_dir = tmp_path / "roles"
    role_dir.mkdir(exist_ok=True)
    (role_dir / "dfc-api.env").write_text("DFC_ENV=test\nDFC_DB_DSN=dbname=shim_test\n", encoding="utf-8")
    return monitor.Supervisor(
        node_id="node-monitor-linux",
        roles=("api",),
        python=_write_launcher(tmp_path),
        role_env_dir=str(role_dir),
        max_failures=max_failures,
        interval=interval,
        stable_seconds=stable_seconds,
    )


def _events(captured: str) -> list[dict[str, Any]]:
    """解析 stdout 的结构化事件（`dfc/cli/common.py:57` 的 `emit()`，一行一条 JSON）。"""

    return [json.loads(line) for line in captured.splitlines() if line.strip()]


def _kinds(events: list[dict[str, Any]]) -> list[str]:
    return [str(event["event"]) for event in events]


def _runs(tmp_path: Path) -> list[tuple[float, int, int]]:
    """子进程自己记的 `(monotonic, pid, 第几次)`，用于算真实重启间隔。"""

    log = tmp_path / "runs.log"
    if not log.exists():
        return []
    rows: list[tuple[float, int, int]] = []
    for line in log.read_text("utf-8").splitlines():
        if not line.strip():
            continue
        started, pid, index = line.split()
        rows.append((float(started), int(pid), int(index)))
    return rows


def test_exit_zero_is_a_normal_stop_under_run_forever(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """① 真进程 exit 0：`run_forever` 记 `monitor_exit`（action=stop），不重启。"""

    supervisor = _build(tmp_path, monkeypatch, seq="0")

    code = supervisor.run_forever(should_stop=lambda: supervisor.states["api"].stopped)
    assert code == common.EXIT_OK

    emitted = _events(capsys.readouterr().out)
    assert _kinds(emitted) == ["monitor_ready", "monitor_spawn", "monitor_exit", "monitor_stopped"], _kinds(
        emitted
    )
    exit_event = emitted[2]
    assert exit_event["exit_code"] == 0
    assert exit_event["action"] == "stop"
    assert exit_event["consecutive_failures"] == 0
    assert exit_event["backoff_seconds"] == 0.0
    assert exit_event["pid"] is None

    # 拉起事件里记的是真 pid，argv 走闭集（`python -m dfc.app`）。
    assert isinstance(emitted[1]["pid"], int) and emitted[1]["pid"] > 0
    assert list(emitted[1]["argv"][-2:]) == ["-m", "dfc.app"]
    if os.name == "posix":
        # POSIX 启动器 `exec` 掉自己，父进程看到的 pid 就是控制进程自己的 pid。
        # Windows 上 `.cmd` 会先起一层 `cmd.exe`，两者相差一个中间进程，故只断言「是个真 pid」。
        assert emitted[1]["pid"] == _runs(tmp_path)[0][1]

    state = supervisor.states["api"]
    assert state.stopped is True
    assert state.abandoned is False
    assert state.exits == 1
    assert supervisor.abandoned() is False

    # 「不重启」的可观测证据：子进程只被拉起过一次（真进程侧计数，不是内部标志）。
    assert [row[2] for row in _runs(tmp_path)] == [0]
    assert supervisor._children == {}


def test_crash_loop_restarts_with_growing_real_backoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """② 连崩 3 次：真等退避后换新 pid 重启，间隔单调不减。"""

    supervisor = _build(tmp_path, monkeypatch, seq="7")

    # 第 3 次崩溃记完账就停（第 3 次之后那 8s 退避不必真等，间隔递增已由前两次证明）。
    code = supervisor.run_forever(should_stop=lambda: supervisor.states["api"].exits >= 3)
    assert code == common.EXIT_OK  # 没到 max_failures，也没有控制被放弃

    exits = [e for e in _events(capsys.readouterr().out) if e["event"] == "monitor_exit"]
    assert [e["exit_code"] for e in exits] == [7, 7, 7]
    assert [e["action"] for e in exits] == ["restart", "restart", "restart"]
    assert [e["consecutive_failures"] for e in exits] == [1, 2, 3]
    backoffs = [e["backoff_seconds"] for e in exits]
    assert backoffs == sorted(backoffs) and backoffs[0] > 0, backoffs

    # 真进程侧证据：三次调用是三个不同 pid，且**真实**间隔单调不减（子进程自己记的时钟）。
    runs = _runs(tmp_path)
    assert [row[2] for row in runs] == [0, 1, 2]
    assert len({row[1] for row in runs}) == 3
    gaps = [runs[index + 1][0] - runs[index][0] for index in range(2)]
    assert gaps[0] > 0 and gaps[1] > 0, gaps
    assert gaps[1] >= gaps[0], f"重启间隔应单调不减（退避 2s→4s），实测 {gaps}"
    assert supervisor.states["api"].consecutive_failures == 3
    assert supervisor.abandoned() is False
    assert supervisor._children == {}


def test_max_failures_abandons_and_exits_with_backoff_code(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """③ `max_failures=2`：第 3 次崩溃即放弃，`run_forever()` 以 `EXIT_BACKOFF` 收摊。"""

    supervisor = _build(tmp_path, monkeypatch, seq="7", max_failures=2)

    # 不给 should_stop：靠「所有控制都已放弃」自己收摊，这才是常驻路径的真实退出条件。
    code = supervisor.run_forever()
    assert code == monitor.EXIT_BACKOFF == 5

    emitted = _events(capsys.readouterr().out)
    kinds = _kinds(emitted)
    assert kinds[0] == "monitor_ready"
    assert kinds.count("monitor_spawn") == 3
    assert kinds.count("monitor_abandoned") == 1
    assert kinds.count("monitor_all_abandoned") == 1
    assert kinds == [
        "monitor_ready",
        "monitor_spawn",
        "monitor_exit",
        "monitor_spawn",
        "monitor_exit",
        "monitor_spawn",
        "monitor_exit",
        "monitor_abandoned",
        "monitor_all_abandoned",
        "monitor_stopped",
    ], kinds

    abandoned = [e for e in emitted if e["event"] == "monitor_abandoned"][0]
    assert abandoned["exit_code"] == 7
    assert abandoned["consecutive_failures"] == 3

    state = supervisor.states["api"]
    assert state.abandoned is True
    assert supervisor.abandoned() is True
    assert supervisor.all_abandoned() is True
    assert supervisor._children == {}
    # 放弃后真的不再拉起：仍只有三次。
    assert [row[2] for row in _runs(tmp_path)] == [0, 1, 2]


def test_stable_runtime_resets_failure_counter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """④ 真跑满 `stable_seconds` 再崩：计数清零，从 1 重新记。

    时间余量按「并行分片/机器忙」留足：`stable_seconds=2.0`、第三次真活 2.5s，两次立刻
    崩的进程即使被调度拖慢（解释器启动 + 收尸）也不会越过 2s 被判成「稳定运行」——
    旧口径 0.4s 曾在 8 片并行时被启动开销干穿，`[1,1,1] != [1,2,1]`。
    """

    # 前两次立刻崩（记为 1、2），第三次先活 2.5s（真跑满 2.0s 的 stable_seconds）再崩。
    supervisor = _build(
        tmp_path,
        monkeypatch,
        seq="7",
        sleep_seq="0,0,2.5",
        stable_seconds=2.0,
    )

    code = supervisor.run_forever(should_stop=lambda: supervisor.states["api"].exits >= 3)
    assert code == common.EXIT_OK
    assert supervisor.abandoned() is False

    exits = [e for e in _events(capsys.readouterr().out) if e["event"] == "monitor_exit"]
    assert [e["consecutive_failures"] for e in exits] == [1, 2, 1]
    assert exits[2]["runtime_seconds"] >= 2.0  # 真活够了 stable_seconds
    assert exits[2]["action"] == "restart"
    assert exits[0]["runtime_seconds"] < 2.0
    assert [row[2] for row in _runs(tmp_path)] == [0, 1, 2]


def test_plan_once_does_not_spawn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """⑤ `--once` 干跑：算出计划与报告，但一个子进程都不起。"""

    supervisor = _build(tmp_path, monkeypatch, seq="7")

    payload = supervisor.plan_once()

    assert payload["dry_run"] is True
    assert payload["node_id"] == "node-monitor-linux"
    assert [control["state"] for control in payload["controls"]] == ["not_started"]
    assert [control["role"] for control in payload["controls"]] == ["api"]
    assert payload["max_failures"] == 0
    assert supervisor._children == {}
    assert _runs(tmp_path) == []  # 真进程侧证据：没有启动器被调用过
    assert _kinds(_events(capsys.readouterr().out)) == ["monitor_plan"]


def test_abandoned_control_keeps_starting_time_registered(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """⑥ 退避真的被等到：崩溃后、退避未到时，巡检不会拉起第二个实例。"""

    supervisor = _build(tmp_path, monkeypatch, seq="7", interval=0.02)

    supervisor.tick()  # 拉起第 1 次
    deadline = time.monotonic() + 30.0
    while supervisor.states["api"].exits < 1 and time.monotonic() < deadline:
        time.sleep(0.02)
    [exit_event] = supervisor.tick()
    assert exit_event["event"] == "monitor_exit"
    assert exit_event["action"] == "restart"
    backoff = float(exit_event["backoff_seconds"])
    assert backoff >= monitor.BACKOFF_BASE_SECONDS

    # 退避时间还没到：任何一轮巡检都不得拉起（`dfc/cli/monitor.py:404` 的 now < next_start_at）。
    started = time.monotonic()
    while time.monotonic() - started < min(0.5, backoff / 4):
        assert supervisor.tick() == []
        time.sleep(0.02)
    assert [row[2] for row in _runs(tmp_path)] == [0]

    for role in list(supervisor._children):
        supervisor._children.pop(role).terminate()
