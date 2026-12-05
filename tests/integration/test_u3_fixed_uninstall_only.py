"""U3 真 PG/真进程证据：DELETE 的固定卸载路径，以及「worker 不自卸载」。

对应 `docs/impl/文档与实现差异.md` §4.1 U3 与 task-154 卡上的 B 项。三条判据：

1. **固定卸载唯一**：`dfc/services/node/executor.py` 的 `STEP_ORDER["stop"]` 里没有
   `remove_programs`，只有 `STEP_ORDER["uninstall"]` 有，且在本平台允许的动作闭集
   `OS_OPERATION_KINDS = ("install", "stop", "uninstall")` 之内；
2. **worker 没有自卸载通路**：`dfc/runtime/worker/` 下没有任何代码引用 `uninstall` 或
   `servicectl`（自卸载只能来自控制面登记的那条固定动作）；
3. **只有固定指令才终止**（真子进程）：受管组件按生产的判活方式占住
   `<root>/run/<component>.lock`（`dfc/cli/servicectl.py` 的 `acquire_lock`），
   不收到指令就一直活着；`stop_component` 发出固定停止指令后它才退出，退出后运行锁
   释放、程序文件**仍在**（stop 不是卸载）。

第 3 条用的是真 `servicectl` 判活与停止实现（`probe_component` / `stop_component`），
子进程是真的 `python` 进程，不是 mock。
"""

from __future__ import annotations

import ast
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from dfc.cli import servicectl as svc
from dfc.services.node import executor
from dfc.services.node import node as node_service

PROJECT_ROOT = Path(__file__).resolve().parents[2]
WORKER_DIR = PROJECT_ROOT / "dfc" / "runtime" / "worker"

CHILD_SCRIPT = '''
import os
import sys
import time
from pathlib import Path

expect = sys.argv[3]
sys.path.insert(0, expect)

from dfc.cli import servicectl as svc

root = Path(sys.argv[1])
component = sys.argv[2]
lock_path = root / "run" / f"{component}.lock"
lock_path.parent.mkdir(parents=True, exist_ok=True)
# 先写进程号再拿锁：Windows 上运行锁是独占句柄，拿到锁以后连自己都开不了写。
lock_path.write_text(str(os.getpid()), encoding="utf-8")
held = svc.acquire_lock(lock_path)
if held is None:
    print("not-ready: lock already held", flush=True)
    raise SystemExit(3)
print("ready", flush=True)
# 没有固定停止指令就一直活着：这段 sleep 就是「不自卸载」的观察窗口。
time.sleep(float(sys.argv[4]))
'''


# --------------------------------------------------------------------------- #
# 1. 固定卸载只在 uninstall 的顺序里
# --------------------------------------------------------------------------- #
def test_only_uninstall_order_removes_programs() -> None:
    stop = executor.STEP_ORDER["stop"]
    uninstall = executor.STEP_ORDER["uninstall"]

    assert "remove_programs" not in stop, stop
    assert list(uninstall).count("remove_programs") == 1, uninstall
    # 卸载顺序：先停、再删程序、最后核验退出（删完再查，才能证明真停机）。
    assert uninstall.index("remove_programs") < uninstall.index("verify_exit"), uninstall
    assert set(uninstall) == set(stop) | {"remove_programs"}, (stop, uninstall)

    for kind, steps in executor.STEP_ORDER.items():
        if kind != "uninstall":
            assert "remove_programs" not in steps, (kind, steps)

    assert executor.STEP_VERB["remove_programs"] == "uninstall --keep-data"
    assert node_service.OS_OPERATION_KINDS == ("install", "stop", "uninstall")
    assert set(node_service.OS_OPERATION_KINDS) <= set(executor.REMOTE_KINDS)


# --------------------------------------------------------------------------- #
# 2. worker 侧没有自卸载 / 不自己调用受管工具
# --------------------------------------------------------------------------- #
def test_worker_runtime_never_uninstalls_itself() -> None:
    files = sorted(WORKER_DIR.glob("*.py"))
    assert files, f"没找到 worker 运行面源码：{WORKER_DIR}"

    # 只扫**代码**（import/名字/字符串常量），注释里提一句文档不算通路。
    offenders: list[str] = []
    for path in files:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [a.name for a in node.names]
                module = getattr(node, "module", None) or ""
                if "servicectl" in module or any("servicectl" in n for n in names):
                    offenders.append(f"{path.name}:{node.lineno}: import servicectl")
            elif isinstance(node, ast.Name) and node.id == "servicectl":
                offenders.append(f"{path.name}:{node.lineno}: name servicectl")
            elif isinstance(node, ast.Attribute) and node.attr == "servicectl":
                offenders.append(f"{path.name}:{node.lineno}: attr servicectl")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                if "uninstall" in node.value.lower():
                    offenders.append(f"{path.name}:{node.lineno}: literal {node.value[:40]!r}")
    assert offenders == [], f"worker 运行面出现了自卸载通路：{offenders}"


# --------------------------------------------------------------------------- #
# 3. 真子进程：无指令存活，固定指令才终止
# --------------------------------------------------------------------------- #
@pytest.fixture()
def managed_root(tmp_path: Path) -> Path:
    root = tmp_path / "svc"
    (root / "bin").mkdir(parents=True, exist_ok=True)
    (root / "run").mkdir(parents=True, exist_ok=True)
    # 程序文件：存在即「已安装」，停完也不能消失。
    (root / "bin" / svc._program_name("worker", "windows" if os.name == "nt" else "linux")).write_bytes(b"MZ")
    return root


def _wait_lock_held(root: Path, component: str, os_name: str, deadline_s: float = 30.0):
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        state = svc.probe_component(root, component, os_name)
        if state.lock_held:
            return state
        time.sleep(0.1)
    raise AssertionError(f"{deadline_s}s 内没观察到 {component} 的运行锁被占住")


def test_managed_component_lives_until_fixed_stop_command(managed_root: Path) -> None:
    os_name = "windows" if os.name == "nt" else "linux"
    component = "worker"
    program = managed_root / "bin" / svc._program_name(component, os_name)
    assert program.exists()

    proc = subprocess.Popen(
        [
            sys.executable,
            "-c",
            CHILD_SCRIPT,
            str(managed_root),
            component,
            str(PROJECT_ROOT),
            "300",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline().strip() if proc.stdout else ""
        assert line == "ready", (line, proc.poll(), proc.stderr.read() if proc.poll() is not None else "")

        state = _wait_lock_held(managed_root, component, os_name)
        assert state.pid == proc.pid, (state, proc.pid)
        assert state.program_present is True, state

        # 观察窗口：没有任何固定指令时，它必须还活着（不自卸载、不超时退出）。
        time.sleep(2.0)
        assert proc.poll() is None, "受管组件在没有停止指令的情况下自己退出了"

        # 固定停止指令：真 `stop_component`（读运行锁里的进程号 → 发停止信号 → 等锁释放）。
        result = svc.stop_component(managed_root, component, os_name=os_name, timeout=15.0)
        assert result == "stopped", result
        proc.wait(timeout=15.0)
        assert proc.returncode is not None

        # 退出之后：运行锁释放；程序文件仍在（stop ≠ 卸载）。
        after = svc.probe_component(managed_root, component, os_name)
        assert after.lock_held is False, after
        assert program.exists(), "stop 不应该删掉已安装的程序文件"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10.0)
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                stream.close()


def test_stop_without_command_leaves_component_running(managed_root: Path) -> None:
    """反向对照：不持锁时 `stop_component` 报 `not_running`，不会去杀别的进程。"""

    os_name = "windows" if os.name == "nt" else "linux"
    assert svc.stop_component(managed_root, "worker", os_name=os_name, timeout=5.0) == "not_running"
