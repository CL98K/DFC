"""节点故障与开机恢复合同（12-04）的可测规则。

对应合同：docs/design/部署与运维.md §2.1.1（节点故障与开机恢复）与
docs/impl/文档与实现差异.md 中「12-04 节点故障与开机恢复合同」的实施缺口段。

被测对象是随源包下发的节点侧实现，不是本机正在跑的服务：

- ``deploy/node-source/<平台>/dfc_budget.py``：逐组件持久意图（installed/registered/enabled/
  意图修订）、故障预算（2/4/8/16/30 退避、5 次锁存、600 秒重置、跨监管/跨主机保留）、
  启动归因（先记账再有效果、生命周期事件白名单）、人工 recover 门禁
  （停用优先、未知先对账、自动与人工互斥、仅一次新恢复代次、重复回执不推进）；
- ``deploy/node-source/<平台>/start.sh``：监管脚本不得在局部耗尽或租约超时时停掉整组。

这里不拉真进程、不做真实故障注入（那需要真机授权窗口），所以断言分两层：
行为层（函数返回与落盘记录）与结构层（脚本里不存在 `_stop_all` 这类整组停机路径）。
"""

from __future__ import annotations

import importlib.util
import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATHS = (
    REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py",
    REPO_ROOT / "deploy" / "node-source" / "linux-arm64" / "dfc_budget.py",
)
START_SCRIPTS = (
    REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "start.sh",
    REPO_ROOT / "deploy" / "node-source" / "linux-arm64" / "start.sh",
)
BASH = shutil.which("bash")


def _load(path: Path):
    spec = importlib.util.spec_from_file_location(f"dfc_budget_{abs(hash(str(path)))}", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module", params=BUNDLE_PATHS, ids=lambda p: p.parent.name)
def bundle_path(request) -> Path:
    assert request.param.is_file(), f"源包里缺少预算模块：{request.param}"
    return request.param


@pytest.fixture(scope="module")
def budget(bundle_path):
    return _load(bundle_path)


class Clock:
    """可推进的时钟：预算里所有时间判断都走注入的 clock。"""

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


def _events_of(root: Path, event: str, component: str | None = None) -> list[dict]:
    return [
        item
        for item in _events(root)
        if item["event"] == event and (component is None or item["component"] == component)
    ]


def _install(budget, root: Path, *, component: str, clock, enabled: bool = True) -> dict:
    """模拟一次已提交的安装：归属落位 + OS 侧注册 + 明确启用意图。

    合同要求 installed 不推出 enabled，所以这里显式写 enabled，安装的默认意图是停用
    （安装不等于「该在跑」），本函数按调用方要求写。
    """
    return budget.set_intent(
        root,
        component,
        installed=True,
        registered=True,
        enabled=enabled,
        intent_revision=f"install/{component}@1",
        node_id="node_a",
        actor_id="user_installer",
        operation_id="op_install",
        clock=clock,
    )


def _exhaust(budget, root: Path, component: str, *, clock, source: str = "crash_restart") -> None:
    """把组件打到锁存：连续 MAX_FAILURE_ATTEMPTS 次非计划退出。"""
    for _ in range(budget.MAX_FAILURE_ATTEMPTS):
        decision = budget.begin(root, component, source=source, clock=clock)
        assert decision["decision"] == "start", decision
        budget.end(root, component, outcome="unexpected", clock=clock)
        clock.advance(budget.BACKOFF_SECONDS[-1] + 1.0)


# --------------------------------------------------------------------------- #
# ① 退避序列 2/4/8/16 与 30 秒上限；连续存活 600 秒才重置
# --------------------------------------------------------------------------- #
def test_backoff_sequence_reaches_thirty_second_cap(budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="worker", clock=clock)

    seen: list[float] = []
    for index, expected in enumerate((2, 4, 8, 16)):
        assert budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)["decision"] == "start"
        settled = budget.end(tmp_path, "worker", outcome="unexpected", clock=clock)
        assert settled["decision"] == "settled"
        assert settled["failures"] == index + 1
        waiting = budget.check(tmp_path, "worker", clock=clock)
        assert waiting["decision"] == "wait", "失败后必须先等退避，不能立刻重试"
        assert waiting["wait_seconds"] == pytest.approx(expected, abs=0.2)
        seen.append(waiting["wait_seconds"])
        clock.advance(expected + 0.5)

    assert seen == [2.0, 4.0, 8.0, 16.0]
    # 第五个槽位是 30 秒：合同要求「五次重启至少等 2/4/8/16/30 秒」，
    # 第 5 次失败同时触发锁存，所以 30 秒以「退避表上限」的形式存在且单调不减。
    assert budget.BACKOFF_SECONDS == (2, 4, 8, 16, 30)
    assert budget.BACKOFF_SECONDS[-1] == 30

    assert budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)["decision"] == "start"
    latched = budget.end(tmp_path, "worker", outcome="unexpected", clock=clock)
    assert latched["decision"] == "exhausted"
    assert latched["exhausted"] is True


def test_surviving_six_hundred_seconds_resets_budget(budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="report", clock=clock)
    assert budget.begin(tmp_path, "report", source="crash_restart", clock=clock)["decision"] == "start"
    budget.end(tmp_path, "report", outcome="unexpected", clock=clock)
    clock.advance(budget.BACKOFF_SECONDS[0] + 1)
    assert budget.begin(tmp_path, "report", source="crash_restart", clock=clock)["decision"] == "start"

    clock.advance(budget.RESET_AFTER_SECONDS - 1)
    assert budget.alive(tmp_path, "report", clock=clock)["decision"] == "not_yet", "差 1 秒不许重置"
    clock.advance(2)
    reset = budget.alive(tmp_path, "report", clock=clock)
    assert reset["decision"] == "reset"
    state = json.loads((tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert state["components"]["report"]["failures"] == 0
    assert state["components"]["report"]["attempts"] == 0
    assert state["components"]["report"]["exhausted"] is False
    assert len(_events_of(tmp_path, "budget_reset", "report")) == 1


# --------------------------------------------------------------------------- #
# ② exhausted 跨「监管重启」与「换主机」都保留，不因重放而放行
# --------------------------------------------------------------------------- #
def test_exhausted_survives_supervisor_and_host_restart(bundle_path, budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="nats", clock=clock)
    _exhaust(budget, tmp_path, "nats", clock=clock)
    assert budget.check(tmp_path, "nats", clock=clock)["decision"] == "exhausted"

    # 监管重启：重新加载模块 + 新的时钟（进程内状态全丢，只剩磁盘）
    restarted = _load(bundle_path)
    later = Clock(start=clock.value + 86_400)
    again = restarted.begin(tmp_path, "nats", source="os_boot", clock=later)
    assert again["decision"] == "exhausted", "锁存必须跨监管重启保留"
    assert again["attempts"] == budget.MAX_FAILURE_ATTEMPTS, "锁存后不再记账"
    assert ready_state_exists(tmp_path), "锁存状态必须已经在盘上（先记账）"

    # 换主机：整份状态目录被搬到另一台主机（新的首次开机恢复）
    other = tmp_path / "host-b"
    shutil.copytree(tmp_path / "state", other / "state")
    assert restarted.begin(other, "nats", source="os_boot", clock=later)["decision"] == "exhausted"
    moved = json.loads((other / "state" / "node_budget.json").read_text(encoding="utf-8"))
    assert moved["components"]["nats"]["exhausted"] is True
    assert moved["components"]["nats"]["failures"] == budget.MAX_FAILURE_ATTEMPTS


def ready_state_exists(root: Path) -> bool:
    return (root / "state" / "node_budget.json").is_file()


# --------------------------------------------------------------------------- #
# ③ 局部 exhausted 不得停止 report（行为层 + start.sh 结构层）
# --------------------------------------------------------------------------- #
def test_local_exhaustion_does_not_stop_report(budget, tmp_path):
    clock = Clock()
    for component in ("nats", "worker", "report"):
        _install(budget, tmp_path, component=component, clock=clock)

    _exhaust(budget, tmp_path, "nats", clock=clock)
    assert budget.check(tmp_path, "nats", clock=clock)["decision"] == "exhausted"

    # report 与 worker 的自动启动不受影响：report 要负责把 nats 的 exhausted 报上去
    assert budget.begin(tmp_path, "report", source="supervisor_recovery", clock=clock)["decision"] == "start"
    assert budget.begin(tmp_path, "worker", source="supervisor_recovery", clock=clock)["decision"] == "start"
    report_events = _events_of(tmp_path, "start_attempt", "report")
    assert report_events, "report 的启动尝试必须自己留痕，不能因为别的组件锁存而消失"
    assert report_events[-1]["source"] == "supervisor_recovery"
    # nats 的锁存与 report 的预算互不串味
    assert budget.check(tmp_path, "report", clock=clock)["failures"] == 0


def _shell_function(text: str, name: str) -> str:
    """取出 shell 函数体（按花括号配对），用于断言函数内不存在整组停机路径。"""
    marker = f"{name}() {{"
    start = text.index(marker)
    depth = 0
    for offset in range(text.index("{", start), len(text)):
        if text[offset] == "{":
            depth += 1
        elif text[offset] == "}":
            depth -= 1
            if depth == 0:
                return text[start : offset + 1]
    raise AssertionError(f"没有找到闭合的 shell 函数：{name}")


@pytest.mark.parametrize("script", START_SCRIPTS, ids=lambda p: p.parent.name)
def test_start_script_keeps_group_alive_on_exhaustion_and_lease_timeout(script):
    assert script.is_file(), f"源包里缺少监管脚本：{script}"
    text = script.read_text(encoding="utf-8")
    lines = text.splitlines()

    gate = _shell_function(text, "_budget_gate")
    assert "_stop_all" not in gate, "预算门禁不许停整组：局部耗尽只影响该组件"
    assert "WORKER_BLOCKED" in text, "租约被他人持有时只暂停 worker 重试"

    lease_conditional = [
        index for index, line in enumerate(lines) if "LEASE_RETRY_WINDOW" in line and "-ge" in line
    ]
    assert lease_conditional, "租约重试窗口必须写在条件里"
    window = "\n".join(lines[lease_conditional[0] : lease_conditional[0] + 20])
    assert "_stop_all" not in window, "租约等待到期不许停止整组（report 必须继续跑）"
    assert "exit 1" not in window, "租约等待到期不许让监管退出"
    assert "WORKER_BLOCKED=1" in window, "到期后应暂停 worker 重试并只记一次日志"
    assert 'sleep "$LEASE_RETRY_INTERVAL"' not in text, (
        "worker 重试不许额外 sleep：那会把 report 的死亡检测拉到 5 秒以外"
    )


# --------------------------------------------------------------------------- #
# ④ 停用优先、未知先对账、自动与人工互斥、仅一次新恢复代次
# --------------------------------------------------------------------------- #
def test_disabled_intent_wins_over_auto_start_and_manual_recover(budget, tmp_path):
    clock = Clock()
    view = _install(budget, tmp_path, component="worker", clock=clock, enabled=False)
    assert view["installed"] is True and view["registered"] is True and view["enabled"] is False
    assert view["state"] == "disabled"

    # installed 不推出 enabled：装好了也不许自动拉起
    blocked = budget.begin(tmp_path, "worker", source="os_boot", clock=clock)
    assert blocked["decision"] == "disabled"
    assert blocked["enabled"] is False
    assert blocked["lifecycle_event_id"] == "", "停用不该留下启动尝试记录"
    assert budget.check(tmp_path, "worker", clock=clock)["decision"] == "disabled"

    # 停用优先：人工 recover 也不许把 disabled 变成 enabled，也不许建恢复代次
    gate = budget.recover_gate(
        tmp_path, "worker", operation_id="op_recover_1", actor_id="user_7", clock=clock
    )
    assert gate["ok"] is False
    assert gate["decision"] == "refused_disabled"
    assert gate["reason_code"] == "intent_disabled"
    with pytest.raises(budget.BudgetError):
        budget.clear(
            tmp_path, "worker", source="manual_operation", operation_id="op_recover_1", clock=clock
        )
    after = budget.check(tmp_path, "worker", clock=clock)
    assert after["failures"] == 0 and after["recovery_generation"] == 0


def test_unknown_inflight_start_is_reconciled_before_anything_else(budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="worker", clock=clock)

    assert budget.begin(tmp_path, "worker", source="crash_restart", clock=clock)["decision"] == "start"
    inflight_events = len(_events(tmp_path))

    # 结果未知：不重复扣、不另起一次
    unknown = budget.begin(tmp_path, "worker", source="supervisor_recovery", clock=clock)
    assert unknown["decision"] == "unknown"
    assert len(_events(tmp_path)) == inflight_events, "结果未知时不许再写一条启动尝试"
    assert budget.check(tmp_path, "worker", clock=clock)["attempts"] == 1

    # 自动启动在途时，人工恢复必须先对账（互斥），不得抢先建立代次
    gate = budget.recover_gate(tmp_path, "worker", operation_id="op_recover_2", clock=clock)
    assert gate["ok"] is False
    assert gate["decision"] == "reconcile_first"
    assert gate["reason_code"] == "auto_start_inflight"
    assert gate["inflight_source"] == "crash_restart"
    assert gate["recovery_generation"] == 0

    # 人工启动在途时同样先对账，并标明是人工在途
    budget.end(tmp_path, "worker", outcome="planned", clock=clock)
    assert budget.begin(
        tmp_path, "worker", source="manual_operation", operation_id="op_manual_1", clock=clock
    )["decision"] == "start"
    manual_inflight = budget.recover_gate(tmp_path, "worker", operation_id="op_recover_2", clock=clock)
    assert manual_inflight["decision"] == "reconcile_first"
    assert manual_inflight["reason_code"] == "manual_start_inflight"


def test_manual_recover_needs_verification_and_builds_exactly_one_generation(budget, tmp_path):
    clock = Clock()
    for component in ("worker", "report"):
        _install(budget, tmp_path, component=component, clock=clock)
    _exhaust(budget, tmp_path, "worker", clock=clock)
    assert budget.begin(tmp_path, "report", source="crash_restart", clock=clock)["decision"] == "start"
    budget.end(tmp_path, "report", outcome="unexpected", clock=clock)

    # 没有核验事实：不许建立恢复代次
    with pytest.raises(budget.BudgetError):
        budget.recover_gate(tmp_path, "worker", operation_id="op_recover_1", clock=clock)

    # 旧进程树还在：不许启第二个实例
    alive_tree = budget.recover_gate(
        tmp_path,
        "worker",
        operation_id="op_recover_1",
        verify={"install_dir_matches": True, "process_tree_absent": False},
        clock=clock,
    )
    assert alive_tree["decision"] == "refused_old_process_alive"
    assert alive_tree["reason_code"] == "old_process_alive"
    assert budget.check(tmp_path, "worker", clock=clock)["exhausted"] is True, "核验不过不许清锁存"

    # 安装归属不符：同样拒绝
    wrong_dir = budget.recover_gate(
        tmp_path,
        "worker",
        operation_id="op_recover_1",
        verify={"install_dir_matches": False, "process_tree_absent": True},
        clock=clock,
    )
    assert wrong_dir["decision"] == "refused_not_installed"

    verified = {"install_dir_matches": True, "process_tree_absent": True}
    cleared = budget.recover_gate(
        tmp_path,
        "worker",
        operation_id="op_recover_1",
        actor_id="user_7",
        verify=verified,
        clock=clock,
    )
    assert cleared["ok"] is True
    assert cleared["decision"] == "cleared"
    assert cleared["recovery_generation"] == 1
    assert cleared["lifecycle_event_id"], "清预算必须留下生命周期事件"
    assert budget.check(tmp_path, "worker", clock=clock)["decision"] == "start"
    assert budget.check(tmp_path, "report", clock=clock)["failures"] == 1, "只清被请求的组件"

    # 同一个原 operation 重投：不再推进代次、不再清预算
    duplicate = budget.recover_gate(
        tmp_path, "worker", operation_id="op_recover_1", verify=verified, clock=clock
    )
    assert duplicate["decision"] == "duplicate"
    assert duplicate["ok"] is True
    assert duplicate["recovery_generation"] == 1
    assert budget.check(tmp_path, "worker", clock=clock)["recovery_generation"] == 1

    # 第二次真正的人工恢复（不同原操作）各自一次：代次再 +1
    _exhaust(budget, tmp_path, "worker", clock=clock)
    second = budget.recover_gate(
        tmp_path, "worker", operation_id="op_recover_2", verify=verified, clock=clock
    )
    assert second["decision"] == "cleared"
    assert second["recovery_generation"] == 2


# --------------------------------------------------------------------------- #
# ⑤ 启动归因：actor/executor/代次/尝试/事件 id 齐全，先记账
# --------------------------------------------------------------------------- #
def test_start_attribution_records_actor_executor_generation_and_attempt(budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="worker", clock=clock)

    started = budget.begin(
        tmp_path,
        "worker",
        source="os_boot",
        reason_code="os_boot",
        node_id="node_a",
        actor_id="launcher:systemd",
        operation_id="op_boot_1",
        executor="dfc-node.service",
        intent_revision="intent/worker@7",
        clock=clock,
    )
    assert started["decision"] == "start"
    assert started["lifecycle_event_id"], "先记账：返回前必须已经有事件 id"

    settled = budget.end(
        tmp_path, "worker", outcome="unexpected", node_id="node_a", executor="dfc-node.service", clock=clock
    )
    assert settled["lifecycle_event_id"] != started["lifecycle_event_id"]

    events = _events(tmp_path)
    for item in events:
        assert set(item) == set(budget.EVENT_FIELDS), "生命周期记录只许白名单字段"

    attempt = _events_of(tmp_path, "start_attempt", "worker")[-1]
    assert attempt["lifecycle_event_id"] == started["lifecycle_event_id"]
    assert attempt["source"] == "os_boot"
    assert attempt["actor_id"] == "launcher:systemd"
    assert attempt["operation_id"] == "op_boot_1"
    assert attempt["executor"] == "dfc-node.service"
    assert attempt["node_id"] == "node_a"
    assert attempt["intent_revision"] == "intent/worker@7"
    assert attempt["recovery_generation"] == 0
    assert attempt["attempt"] == 1
    assert attempt["reason_code"] == "os_boot"
    assert isinstance(attempt["boot_id"], str), "拿不到 boot 标识就记空串（标 unknown），不许编"
    assert isinstance(attempt["ts"], str) and attempt["ts"]

    close = _events_of(tmp_path, "start_settled", "worker")[-1]
    assert close["attempt"] == 1
    assert close["recovery_generation"] == 0
    assert close["reason_code"] == "unexpected_exit"
    assert close["executor"] == "dfc-node.service"

    # 事件 id 不复用
    ids = [item["lifecycle_event_id"] for item in events]
    assert len(ids) == len(set(ids))
    assert all(ids), "每条记录都必须有 lifecycle_event_id"


# --------------------------------------------------------------------------- #
# ⑥ 失败与 unknown 可追踪，且日志/状态都不落秘密
# --------------------------------------------------------------------------- #
def test_failed_and_unknown_attempts_are_traceable_without_secrets(budget, tmp_path):
    clock = Clock()
    _install(budget, tmp_path, component="nats", clock=clock)

    assert budget.begin(tmp_path, "nats", source="crash_restart", clock=clock)["decision"] == "start"
    unknown = budget.begin(tmp_path, "nats", source="supervisor_recovery", clock=clock)
    assert unknown["decision"] == "unknown"
    assert unknown["lifecycle_event_id"] == ""
    assert budget.check(tmp_path, "nats", clock=clock)["decision"] == "unknown"

    planned = budget.end(tmp_path, "nats", outcome="planned", reason_code="planned_exit", clock=clock)
    assert planned["decision"] == "settled"
    assert _events_of(tmp_path, "start_settled", "nats")[-1]["reason_code"] == "planned_exit"

    assert budget.begin(tmp_path, "nats", source="crash_restart", clock=clock)["decision"] == "start"
    budget.end(tmp_path, "nats", outcome="unexpected", reason_code="crash_exit", clock=clock)
    crash = _events_of(tmp_path, "start_settled", "nats")
    assert [item["reason_code"] for item in crash] == ["planned_exit", "crash_exit"], "失败原因必须可追踪"

    raw = (tmp_path / "state" / "lifecycle.jsonl").read_text(encoding="utf-8")
    state_raw = (tmp_path / "state" / "node_budget.json").read_text(encoding="utf-8")
    for forbidden in ("password", "passwd", "token", "secret", "dsn", "postgres://", "DFC_PGPW"):
        assert forbidden.lower() not in raw.lower(), f"生命周期日志泄密：{forbidden}"
        assert forbidden.lower() not in state_raw.lower(), f"状态文件泄密：{forbidden}"


# --------------------------------------------------------------------------- #
# start.sh 的 shell 契约：停用与锁存都要能被调用方稳定判别
# --------------------------------------------------------------------------- #
def _cli(bundle_path: Path, root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    quoted = " ".join(
        shlex.quote(item) for item in (sys.executable, str(bundle_path), "--root", str(root), *args)
    )
    return subprocess.run([BASH, "-c", quoted], capture_output=True, text=True, check=False)  # type: ignore[list-item]


@pytest.mark.skipif(BASH is None, reason="没有 bash，无法验 shell 退出码契约")
def test_cli_intent_gate_exit_codes(bundle_path, tmp_path):
    root = tmp_path
    # 没有写过意图的旧状态：按旧行为当启用（唯一兼容回退）
    assert _cli(bundle_path, root, "intent", "worker").returncode == 0

    written = _cli(
        bundle_path,
        root,
        "--intent-revision",
        "intent/worker@1",
        "intent",
        "worker",
        "--installed",
        "--registered",
        "--disabled",
    )
    assert written.returncode == 5, written.stdout + written.stderr
    assert json.loads(written.stdout)["state"] == "disabled"
    assert _cli(bundle_path, root, "intent", "worker").returncode == 5
    assert _cli(bundle_path, root, "begin", "worker", "--source", "os_boot").returncode == 5, (
        "停用必须让监管脚本的 gate 判别为「不启动」，且与 0/3/4 区分"
    )

    enabled = _cli(
        bundle_path, root, "--intent-revision", "intent/worker@2", "intent", "worker", "--enabled"
    )
    assert enabled.returncode == 0
    assert _cli(bundle_path, root, "begin", "worker", "--source", "os_boot").returncode == 0

    # 写意图必须带修订：无修订的启用/停用不接受
    assert _cli(bundle_path, root, "intent", "worker", "--disabled").returncode == 2


# ---------------------------------------------------------------------------
# ⑥ 归因的**接线**：控制面把「原 operation + 鉴权 actor」送进执行侧环境，
#    节点侧才有资格走人工恢复门禁（否则永远按非人工处理，锁存的组件无法被恢复）。
# ---------------------------------------------------------------------------
def test_executor_passes_operation_and_actor_into_step_env():
    from dfc.services.node import executor as node_executor

    # 只有安装归属时，形状与旧行为完全一致（不多带任何键）
    assert node_executor.target_env("node-a") == {"DFC_NODE_ID": "node-a"}
    assert node_executor.target_env("") == {}
    assert node_executor.target_env(None) == {}

    # 人工恢复：原 operation 与鉴权 actor 一起注入，名字与 servicectl 读取的一致
    from dfc.cli import servicectl

    assert servicectl.ENV_OPERATION_ID == node_executor.OPERATION_ID_ENV
    assert servicectl.ENV_ACTOR_ID == node_executor.ACTOR_ID_ENV
    assert node_executor.target_env("", operation_id="op-1", actor_id="user-42") == {
        servicectl.ENV_OPERATION_ID: "op-1",
        servicectl.ENV_ACTOR_ID: "user-42",
    }

    # 缺 actor 就不补默认身份：节点侧据此判「不是人工恢复」，不清预算、不建代次
    assert node_executor.target_env("node-a", operation_id="op-1") == {
        "DFC_NODE_ID": "node-a",
        servicectl.ENV_OPERATION_ID: "op-1",
    }


def test_install_pins_interpreter_into_component_launcher(tmp_path):
    """合同「固定解释器」：install 写进启动器的必须是绝对路径，不是开机才有的 PATH。"""
    from dfc.cli import servicectl

    root = tmp_path / "node"
    (root / "py").mkdir(parents=True)
    entry = root / "py" / "dfc_worker.py"
    entry.write_text("print('placeholder')\n", encoding="utf-8")

    pinned = servicectl.resolve_pinned_interpreter("linux")
    assert Path(pinned).is_absolute(), pinned
    assert Path(pinned).is_file(), pinned

    posix = servicectl.launcher_text(root, entry, "linux", interpreter=pinned)
    assert pinned in posix
    assert "DFC_NODE_PYTHON" not in posix
    windows = servicectl.launcher_text(root, entry, "windows", interpreter=pinned)
    assert pinned in windows
    assert "DFC_NODE_PYTHON" not in windows

    # 只打印、不落盘的场景保留旧写法（不写死任何路径）
    assert "DFC_NODE_PYTHON" in servicectl.launcher_text(root, entry, "linux")

    # 显式指定的解释器不存在：install 必须失败，不能猜一个
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.resolve_pinned_interpreter(
            "linux", env={"DFC_NODE_PYTHON": str(tmp_path / "nope" / "python3")}
        )
    assert "不存在" in str(excinfo.value)


def test_status_surfaces_unregistered_and_disabled_intent(bundle_path, tmp_path):
    """调用方必须能判定「未注册 / 未启用 / 已启用」，不能只看进程在不在。"""
    import shutil as _shutil

    from dfc.cli import servicectl

    root = tmp_path / "node"
    (root / "py").mkdir(parents=True)
    _shutil.copyfile(bundle_path, root / "py" / "dfc_budget.py")
    module = servicectl._load_budget_module(root)
    assert module is not None

    servicectl.record_component_intent(
        root, "nats", installed=True, registered=False, enabled=False,
        intent_revision="install/nats@1",
    )
    view = servicectl._intent_view(module, root, "nats")
    assert view["state"] == "unregistered", view
    assert view["installed"] is True and view["registered"] is False
    assert view["enabled"] is False
    assert "未注册" in servicectl._intent_text({"intent_state": view["state"]})

    servicectl.record_component_intent(
        root, "nats", registered=True, enabled=True, intent_revision="start/nats@2"
    )
    enabled_view = servicectl._intent_view(module, root, "nats")
    assert enabled_view["state"] == "enabled", enabled_view
    assert "已启用" in servicectl._intent_text({"intent_state": enabled_view["state"]})

    servicectl.record_component_intent(
        root, "nats", enabled=False, intent_revision="stop/nats@3"
    )
    disabled_view = servicectl._intent_view(module, root, "nats")
    assert disabled_view["state"] == "disabled", disabled_view
    assert "停用优先" in servicectl._intent_text({"intent_state": disabled_view["state"]})
