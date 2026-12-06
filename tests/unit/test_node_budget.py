"""节点侧故障预算与启动归因（`deploy/node-source/*/dfc_budget.py`）。

对应合同：docs/design/部署与运维.md §2.1.1（节点故障与开机恢复）。
断言的是**行为**而不是实现细节：5 秒级检测之下的退避序列、5 次锁存、600 秒重置、跨重启保留、
先记账再启动、结果未知不重复扣、人工 recover 只清被请求的组件、归因字段白名单。
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import shell_cli

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATHS = (
    REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py",
    REPO_ROOT / "deploy" / "node-source" / "linux-arm64" / "dfc_budget.py",
)


def _load(path: Path):
    spec = importlib.util.spec_from_file_location(f"dfc_budget_{abs(hash(str(path)))}", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module", params=BUNDLE_PATHS, ids=lambda p: p.parent.name)
def budget(request):
    assert request.param.is_file(), f"源包里缺少预算模块：{request.param}"
    return _load(request.param)


class Clock:
    """可推进的时钟：预算里的所有时间判断都走注入的 clock。"""

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def _events(root: Path) -> list[dict]:
    path = root / "state" / "lifecycle.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_begin_records_before_start_and_writes_whitelisted_attribution(budget, tmp_path):
    clock = Clock()
    decision = budget.begin(
        tmp_path,
        "worker",
        source="supervisor_recovery",
        reason_code="supervisor_restart",
        node_id="node_abc",
        operation_id="op_1",
        intent_revision="rev-7",
        clock=clock,
    )
    assert decision["decision"] == "start"
    assert decision["attempts"] == 1

    state = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    record = state["components"]["worker"]
    assert record["pending"] is True, "先记账：状态里必须已经是一条在途尝试"
    assert record["attempts"] == 1
    assert state["intent_revision"] == "rev-7"

    events = _events(tmp_path)
    assert len(events) == 1
    event = events[0]
    assert set(event) == set(budget.EVENT_FIELDS), "归因字段必须是白名单，不能夹带额外字段"
    assert event["event"] == "start_attempt"
    assert event["source"] == "supervisor_recovery"
    assert event["node_id"] == "node_abc"
    assert event["operation_id"] == "op_1"
    assert event["intent_revision"] == "rev-7"
    assert event["attempt"] == 1
    assert event["lifecycle_event_id"] and event["lifecycle_event_id"] == decision["lifecycle_event_id"]


def test_unknown_outcome_is_not_double_counted(budget, tmp_path):
    clock = Clock()
    budget.begin(tmp_path, "report", source="supervisor_recovery", clock=clock)
    again = budget.begin(tmp_path, "report", source="supervisor_recovery", clock=clock)
    assert again["decision"] == "unknown"
    assert again["attempts"] == 1, "结果未知时不得重复扣预算"
    assert len(_events(tmp_path)) == 1


def test_backoff_schedule_is_bounded_and_monotonic(budget, tmp_path):
    clock = Clock()
    # 第 5 次失败即锁存（不再排退避），所以退避序列只到 16；上限 30 由常量与锁存共同界定
    expected = [2, 4, 8, 16, 30]
    seen = []
    for attempt_index in range(1, 5):
        decision = budget.begin(
            tmp_path, "worker", source="crash_restart", reason_code="crash_exit", clock=clock
        )
        assert decision["decision"] == "start", f"第 {attempt_index} 次尝试应被允许"
        settled = budget.end(
            tmp_path, "worker", outcome="unexpected", reason_code="unexpected_exit", clock=clock
        )
        state = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
        wait = state["components"]["worker"]["backoff_until"] - clock()
        seen.append(round(wait, 1))
        if attempt_index < 5:
            assert settled["decision"] == "settled"
            # 退避期间：check 说 wait，begin 也只给 wait，不消耗新的尝试
            assert budget.check(tmp_path, "worker", clock=clock)["decision"] == "wait"
            waiting = budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)
            assert waiting["decision"] == "wait"
            assert waiting["wait_seconds"] == pytest.approx(expected[attempt_index - 1], abs=0.2)
        clock.advance(wait + 0.5)
    assert seen == [2.0, 4.0, 8.0, 16.0]
    assert budget.BACKOFF_SECONDS[-1] == 30, "退避上限 30 秒"


def test_five_failures_latch_exhausted_and_block_auto_start(budget, tmp_path):
    clock = Clock()
    for _ in range(budget.MAX_FAILURE_ATTEMPTS):
        assert budget.begin(tmp_path, "nats", source="crash_restart", clock=clock)["decision"] == "start"
        budget.end(tmp_path, "nats", outcome="unexpected", clock=clock)
        clock.advance(120)

    state = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert state["components"]["nats"]["exhausted"] is True

    blocked = budget.begin(tmp_path, "nats", source="supervisor_recovery", clock=clock)
    assert blocked["decision"] == "exhausted"
    assert blocked["attempts"] == budget.MAX_FAILURE_ATTEMPTS, "锁存后不再记账、不再尝试"
    # 同一次锁存不牵连别的组件：report 仍然可以自动启动（它负责把 exhausted 报上去）
    assert budget.begin(tmp_path, "report", source="supervisor_recovery", clock=clock)["decision"] == "start"


def test_budget_survives_supervisor_restart(budget, tmp_path):
    clock = Clock()
    for _ in range(2):
        budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)
        budget.end(tmp_path, "worker", outcome="unexpected", clock=clock)
        clock.advance(60)
    reloaded, corrupted = budget.load(tmp_path, clock=clock)
    assert corrupted is False
    assert reloaded["components"]["worker"]["failures"] == 2, "预算必须跨监管重启保留"
    assert budget.check(tmp_path, "worker", clock=clock)["failures"] == 2


def test_600_seconds_survival_resets_budget(budget, tmp_path):
    clock = Clock()
    budget.begin(tmp_path, "report", source="crash_restart", clock=clock)
    budget.end(tmp_path, "report", outcome="unexpected", clock=clock)
    clock.advance(3)
    budget.begin(tmp_path, "report", source="supervisor_recovery", clock=clock)

    early = budget.alive(tmp_path, "report", clock=clock)
    assert early["decision"] == "not_yet"
    clock.advance(budget.RESET_AFTER_SECONDS - 1)
    assert budget.alive(tmp_path, "report", clock=clock)["decision"] == "not_yet"

    clock.advance(2)
    reset = budget.alive(tmp_path, "report", clock=clock)
    assert reset["decision"] == "reset"
    state = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert state["components"]["report"]["failures"] == 0
    assert state["components"]["report"]["attempts"] == 0
    assert [event["event"] for event in _events(tmp_path)].count("budget_reset") == 1


def test_pending_attempt_blocks_reset_until_reconciled(budget, tmp_path):
    clock = Clock()
    budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)
    clock.advance(budget.RESET_AFTER_SECONDS + 10)
    # 在途尝试尚未结算（监管被 kill，退出码没拿到）：下一次启动先对账，不重复扣预算
    assert budget.begin(tmp_path, "worker", source="supervisor_recovery", clock=clock)["decision"] == "unknown"
    # 结算为「计划内退出」后，预算不受罚
    budget.end(tmp_path, "worker", outcome="planned", clock=clock)
    assert budget.check(tmp_path, "worker", clock=clock)["decision"] == "start"


def test_manual_recover_clears_only_requested_component(budget, tmp_path):
    clock = Clock()
    for component in ("worker", "report"):
        budget.begin(tmp_path, component, source="crash_restart", clock=clock)
        budget.end(tmp_path, component, outcome="unexpected", clock=clock)
    before = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert before["components"]["worker"]["failures"] == 1
    assert before["components"]["report"]["failures"] == 1

    cleared = budget.clear(
        tmp_path,
        "worker",
        source="manual_operation",
        operation_id="op_recover",
        actor_id="user_1",
        clock=clock,
    )
    assert cleared["decision"] == "cleared"
    assert cleared["recovery_generation"] == 1
    after = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert after["components"]["worker"]["failures"] == 0
    assert after["components"]["worker"]["exhausted"] is False
    assert after["components"]["report"]["failures"] == 1, "recover 只清本次请求的组件"

    # 自动启动仍认「意图」：清预算不等于关掉自动拉起，下一次尝试还能 start
    assert budget.begin(tmp_path, "worker", source="supervisor_recovery", clock=clock)["decision"] == "start"


def test_corrupted_state_is_quarantined_not_trusted(budget, tmp_path):
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True)
    (state_dir / "node_budget.json").write_text("{not json", encoding="utf-8")
    decision = budget.begin(tmp_path, "worker", source="os_boot", reason_code="os_boot", clock=Clock())
    # 审计 D04：隔离后的空状态里 attempts/exhausted/意图全是零值，判 start 等于把预算与停用
    # 意图一起清零；损坏状态必须先对账（与 recover_gate 的 reconcile_first 同口径）。
    assert decision["decision"] == "corrupted"
    quarantined = list(state_dir.glob("node_budget.json.corrupt.*"))
    assert quarantined, "坏状态文件必须隔离留证，不能被静默覆盖"


@pytest.mark.skipif(os.name == "nt", reason="POSIX 权限位在 Windows 上不适用")
def test_state_and_lifecycle_files_are_owner_only(budget, tmp_path):
    budget.begin(tmp_path, "worker", source="crash_restart", clock=Clock())
    mode_state = (tmp_path / "state" / "node_budget.json").stat().st_mode & 0o777
    mode_events = (tmp_path / "state" / "lifecycle.jsonl").stat().st_mode & 0o777
    assert mode_state == 0o600
    assert mode_events == 0o600


def test_cli_exit_codes_match_decision(budget, tmp_path):
    script = BUNDLE_PATHS[0]
    env = dict(os.environ, PYTHONPATH="")
    root = str(tmp_path)

    def run(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(script), "--root", root, *args],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )

    first = run("begin", "nats", "--source", "crash_restart")
    assert first.returncode == 0, first.stdout + first.stderr
    assert json.loads(first.stdout)["decision"] == "start"
    run("end", "nats", "--outcome", "unexpected")

    waiting = run("begin", "nats", "--source", "crash_restart")
    assert waiting.returncode == 3, "退避未到：退出码 3，调用方等待后重试"
    status = run("status")
    assert status.returncode == 0
    payload = json.loads(status.stdout)
    assert payload["components"]["nats"]["failures"] == 1
    assert payload["components"]["worker"]["failures"] == 0


# --------------------------------------------------------------------------- #
# 与 start.sh 的 shell 契约：退出码 0=可启动 / 3=等（未知或退避）/ 4=锁存
# start.sh 里 `out="$(_budget_begin ...)" || code=$?` 直接拿这个退出码做分支，
# 所以它必须能被 shell 稳定判别（set -e 下不会因为非零就整条被吃掉）。
# --------------------------------------------------------------------------- #

BASH = shutil.which("bash")
BUNDLE = BUNDLE_PATHS[0]
PYTHON = sys.executable


def _cli(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    # 解释器/工作目录按 bash 口径转换后调用（WSL bash 不认 C:\...），见 tests/shell_cli.py
    return shell_cli.run_python_cli(BASH, PYTHON, BUNDLE, *args, root=root)  # type: ignore[arg-type]


@pytest.mark.skipif(BASH is None, reason="没有 bash，无法验 shell 退出码契约")
def test_cli_exit_codes_drive_shell_gate(tmp_path):
    assert _cli(tmp_path, "begin", "nats", "--source", "os_boot").returncode == 0, "首次：可启动"
    assert _cli(tmp_path, "begin", "nats", "--source", "crash_restart").returncode == 3, (
        "上一轮结果未知：先对账，不重复扣也不启动"
    )
    assert _cli(tmp_path, "end", "nats", "--outcome", "unexpected", "--reason-code", "unexpected_exit").returncode == 0
    assert _cli(tmp_path, "begin", "nats", "--source", "crash_restart").returncode == 3, "退避窗口内必须等"


@pytest.mark.skipif(BASH is None, reason="没有 bash，无法验 shell 退出码契约")
def test_cli_exit_code_4_after_exhaustion(tmp_path, budget):
    clock = Clock()
    for _ in range(budget.MAX_FAILURE_ATTEMPTS):
        assert budget.begin(tmp_path, "nats", source="crash_restart", clock=clock)["decision"] == "start"
        budget.end(tmp_path, "nats", outcome="unexpected", reason_code="crash_exit", clock=clock)
        clock.advance(budget.BACKOFF_SECONDS[-1] + 1.0)
    assert _cli(tmp_path, "begin", "nats", "--source", "crash_restart").returncode == 4, "锁存必须能被 shell 判别"
    assert _cli(tmp_path, "clear", "nats", "--source", "manual_operation").returncode == 0
    assert _cli(tmp_path, "begin", "nats", "--source", "manual_operation").returncode == 0, "人工 recover 后可启动"
