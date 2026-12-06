"""B5 / §5.3-14：执行隔离（Job Object / cgroup v2）与整树回收的回归用例。

覆盖三类证据：

1. **失败即拒绝（fail-closed）**：作业树建不出来、或者挂不进去，`run_local` 抛
   `os.isolation_unproven`，而且**命令根本没有跑起来**。
2. **执行前绑定 + 回读验证**：Windows 用 `CREATE_SUSPENDED` 起进程，先
   `AssignProcessToJobObject`、`IsProcessInJob` 回读为真，再 `ResumeThread`；
   作业对象只设 `KILL_ON_JOB_CLOSE`、**不设** `BREAKAWAY_OK`。
3. **整树回收**：超时回收的是整棵树（Job 对象 `TerminateJobObject` / cgroup
   `cgroup.kill`），不是单 PID；收不干净就报 `reclaim_incomplete`。
"""

from __future__ import annotations

import asyncio
import ctypes
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from dfc.services.node import executor, executor_isolation as iso


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


class FakeTree:
    """假的作业树：只看调用方怎么用它，不碰真实内核。"""

    def __init__(self, pid: int) -> None:
        self.proof = iso.BindProof(
            mechanism="fake",
            handle_ref="fake-tree",
            leader_pid=pid,
            descendants_contained=True,
            members=(pid,),
        )
        self.pid = pid
        self.killed: list[list[int]] = []
        self.closed = 0

    def kill_tree(self) -> list[int]:
        self.killed.append([self.pid])
        return [self.pid]

    def close(self) -> None:
        self.closed += 1

    def members(self) -> list[int]:
        return [self.pid]


class RecordingBinding:
    """假的 `IsolationBinding`：记录挂了谁、带什么 creationflags。"""

    def __init__(self, *, fail: Exception | None = None) -> None:
        self.mechanism = "fake"
        self.creationflags = 0
        self.preexec_fn = None
        self.handle_ref = "fake"
        self.attached: list[int] = []
        self.aborted = 0
        self.trees: list[FakeTree] = []
        self._fail = fail

    def attach(self, pid: int):
        if self._fail is not None:
            raise self._fail
        self.attached.append(pid)
        tree = FakeTree(pid)
        self.trees.append(tree)
        return tree

    def abort(self) -> None:
        self.aborted += 1


def _no_command_check(monkeypatch) -> None:
    monkeypatch.setattr(executor, "assert_fixed_command", lambda command: None)
    monkeypatch.setattr(executor, "assert_probe_command", lambda command: None)


class FakeProcess:
    def __init__(self, pid: int, *, rc: int = 0, hang: bool = False) -> None:
        self.pid = pid
        self.returncode = rc
        self._hang = hang
        self.killed = 0
        self.waited = 0

    def kill(self) -> None:
        self.killed += 1

    async def wait(self) -> int:
        self.waited += 1
        return self.returncode

    async def communicate(self):
        if self._hang:
            await asyncio.sleep(60)
        return b"out", b"err"


# ---------------------------------------------------------------------------
# 1. fail-closed
# ---------------------------------------------------------------------------


def test_executor_refuses_to_start_when_isolation_cannot_be_prepared(monkeypatch):
    """作业树建不起来 ⇒ 拒绝启动，绝不「先跑起来再说」。"""
    _no_command_check(monkeypatch)

    def _boom(**kwargs):
        raise iso.IsolationUnproven(
            "创建 Job Object 失败（WinError 5）", platform="windows", reason="create_job_failed"
        )

    monkeypatch.setattr(iso, "prepare", _boom)
    spawned: list[str] = []

    async def _spawn(*argv, **kwargs):  # pragma: no cover - 断言不该被调用
        spawned.append(argv[0])
        return FakeProcess(1)

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", _spawn)

    with pytest.raises(executor.ExecutorError) as caught:
        asyncio.run(executor.run_local(argv=("dfc-node", "--verify-running"), timeout=5.0))

    assert caught.value.code == "os.isolation_unproven"
    assert "§5.3-14" in str(caught.value)
    assert spawned == [], "隔离建不起来时不能有任何进程被启动"


def test_executor_kills_the_child_when_binding_fails_after_spawn(monkeypatch):
    """挂不进作业树 ⇒ 杀掉这条子进程并报错（不留孤儿，也不当成功）。"""
    _no_command_check(monkeypatch)
    failing = iso.IsolationUnproven(
        "回读 IsProcessInJob(1) 为假", platform="windows", reason="verify_failed"
    )
    binding = RecordingBinding(fail=failing)
    monkeypatch.setattr(iso, "prepare", lambda **kwargs: binding)
    process = FakeProcess(4242)

    async def _spawn(*argv, **kwargs):
        assert kwargs["creationflags"] == binding.creationflags
        return process

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", _spawn)

    with pytest.raises(executor.ExecutorError) as caught:
        asyncio.run(executor.run_local(argv=("dfc-node", "--verify-running"), timeout=5.0))

    assert caught.value.code == "os.isolation_unproven"
    assert process.killed == 1 and process.waited == 1


def test_blocking_fallback_refuses_when_binding_fails(monkeypatch):
    """Selector 兜底路径同样 fail-closed：挂不上就杀掉刚起的进程。"""
    binding = RecordingBinding(fail=iso.IsolationUnproven("没有 cgroup", reason="cgroup_v2_missing"))
    monkeypatch.setattr(iso, "prepare", lambda **kwargs: binding)

    with pytest.raises(executor.ExecutorError) as caught:
        asyncio.run(
            executor._run_local_blocking(
                sys.executable,
                ("-c", "import time; time.sleep(5)"),
                timeout=10.0,
                command="python -c ...",
            )
        )

    assert caught.value.code == "os.isolation_unproven"


# ---------------------------------------------------------------------------
# 2. 执行前绑定
# ---------------------------------------------------------------------------


def test_run_local_spawns_suspended_and_binds_before_communicate(monkeypatch):
    """Windows：`create_subprocess_exec` 要带 CREATE_SUSPENDED，先挂再等结果。"""
    _no_command_check(monkeypatch)
    binding = RecordingBinding()
    if os.name == "nt":
        binding.creationflags = iso.CREATE_SUSPENDED
    monkeypatch.setattr(iso, "prepare", lambda **kwargs: binding)
    seen: dict[str, object] = {}

    async def _spawn(*argv, **kwargs):
        seen.update(kwargs)
        seen["argv"] = argv
        return FakeProcess(777, rc=0)

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", _spawn)

    outcome = asyncio.run(executor.run_local(argv=("dfc-node", "--verify-running"), timeout=5.0))

    assert outcome.returncode == 0
    assert binding.attached == [777], "必须先 attach 再等 communicate"
    if os.name == "nt":
        assert seen["creationflags"] == iso.CREATE_SUSPENDED
        assert seen["preexec_fn"] is None
    else:
        assert seen["creationflags"] == 0
        assert seen["preexec_fn"] is binding.preexec_fn
    assert binding.trees[0].closed == 1


def test_windows_job_forbids_breakaway_and_kills_on_close(monkeypatch):
    """作业对象只设 KILL_ON_JOB_CLOSE；设了 BREAKAWAY_OK 就等于允许子孙逃逸。"""
    calls: list[tuple[str, object]] = []

    class Limits:
        def __init__(self) -> None:
            self.flags = 0

    limits = Limits()

    class FakeKernel32:
        def CreateJobObjectW(self, security, name):
            calls.append(("CreateJobObjectW", name))
            return 0x1000

        def SetInformationJobObject(self, job, info_class, pointer, size):
            calls.append(("SetInformationJobObject", limits.flags))
            return 1

        def OpenProcess(self, access, inherit, pid):
            calls.append(("OpenProcess", pid))
            return 0x2000

        def CloseHandle(self, handle):
            calls.append(("CloseHandle", handle))

        def AssignProcessToJobObject(self, job, handle):
            calls.append(("AssignProcessToJobObject", (job, handle)))
            return 1

        def IsProcessInJob(self, handle, job, out):
            calls.append(("IsProcessInJob", job))
            out._obj.value = 1
            return 1

        def TerminateJobObject(self, job, code):
            calls.append(("TerminateJobObject", code))
            return 1

        def QueryInformationJobObject(self, job, info_class, buffer, size, returned):
            count = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_uint32))
            count[1] = 0
            return 1

    fake = FakeKernel32()

    def _set_limits(job, info_class, pointer, size):
        # ctypes.byref 指向的结构体就在这儿，读它的 LimitFlags
        struct = pointer._obj
        limits.flags = struct.BasicLimitInformation.LimitFlags
        calls.append(("SetInformationJobObject", limits.flags, info_class))
        return 1

    fake.SetInformationJobObject = _set_limits  # type: ignore[assignment]
    monkeypatch.setattr(iso, "_kernel32", lambda: fake)
    monkeypatch.setattr(iso, "_resume_main_thread", lambda pid, k: calls.append(("resume", pid)) or [1])

    binding = iso._prepare_windows()
    tree = binding.attach(2024)

    flags = limits.flags
    assert flags & iso.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, "必须 KILL_ON_JOB_CLOSE，句柄一关整树带走"
    assert not flags & iso.JOB_OBJECT_LIMIT_BREAKAWAY_OK, "不得设 BREAKAWAY_OK：子孙不许逃逸"
    order = [name for name, *_ in calls if name in {"AssignProcessToJobObject", "IsProcessInJob", "resume"}]
    assert order == ["AssignProcessToJobObject", "IsProcessInJob", "resume"], (
        "顺序必须是「先挂、再回读验证、最后才让子进程跑」"
    )
    assert tree.proof.mechanism == "windows_job_object"
    assert tree.proof.descendants_contained is True
    tree.kill_tree()
    assert ("TerminateJobObject", 1) in calls


def test_windows_binding_refuses_when_assignment_is_denied(monkeypatch):
    """`AssignProcessToJobObject` 被拒（例如进程已被外来 job 拥有）⇒ fail-closed。"""

    class FakeKernel32:
        def CreateJobObjectW(self, security, name):
            return 0x1000

        def SetInformationJobObject(self, job, info_class, pointer, size):
            return 1

        def OpenProcess(self, access, inherit, pid):
            return 0x2000

        def CloseHandle(self, handle):
            return 1

        def AssignProcessToJobObject(self, job, handle):
            return 0

        def IsProcessInJob(self, handle, job, out):  # pragma: no cover - 不该走到
            out._obj.value = 0
            return 1

    monkeypatch.setattr(iso, "_kernel32", lambda: FakeKernel32())
    monkeypatch.setattr(iso, "_resume_main_thread", lambda pid, k: [])
    binding = iso._prepare_windows()

    with pytest.raises(iso.IsolationUnproven) as caught:
        binding.attach(31337)

    assert caught.value.reason == "assign_failed"
    assert caught.value.code == "os.isolation_unproven"


def test_real_host_binding_either_proves_containment_or_refuses():
    """本机实跑：要么拿到 Job 对象证明，要么 fail-closed —— 不许「跑了但没隔离」。

    在把解释器放进外来 job 的环境里（本机会话就是），`AssignProcessToJobObject`
    会以 WinError 5 被拒；这时正确行为是拒绝，而不是照跑。
    """

    if os.name != "nt":
        pytest.skip("Job Object 只在 Windows 上可测")
    binding = iso.prepare()
    process = subprocess.Popen(  # noqa: S603 - 固定解释器 + 固定脚本
        [sys.executable, "-c", "import time; time.sleep(30)"],
        creationflags=binding.creationflags,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        tree = binding.attach(process.pid)
    except iso.IsolationUnproven as exc:
        process.kill()
        process.wait()
        binding.abort()
        assert exc.reason in {"assign_failed", "open_process_failed", "verify_failed"}
        assert str(exc), "拒绝的时候必须说清原因"
        return
    try:
        assert tree.proof.mechanism == "windows_job_object"
        assert tree.proof.descendants_contained is True
        assert process.pid in tree.members()
        tree.kill_tree()
        process.wait(timeout=10)
        assert tree.members() == []
    finally:
        tree.close()


# ---------------------------------------------------------------------------
# 3. 整树回收
# ---------------------------------------------------------------------------


def test_run_local_timeout_reclaims_the_whole_tree(monkeypatch):
    """超时回收走 `tree.kill_tree()`（整棵树），而不是单 PID `process.kill()`。"""
    _no_command_check(monkeypatch)
    binding = RecordingBinding()
    monkeypatch.setattr(iso, "prepare", lambda **kwargs: binding)
    process = FakeProcess(909, hang=True)

    async def _spawn(*argv, **kwargs):
        return process

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", _spawn)

    outcome = asyncio.run(executor.run_local(argv=("dfc-node", "--verify-running"), timeout=0.01))

    assert outcome.timed_out is True
    assert binding.trees and binding.trees[0].killed == [[909]]
    assert binding.trees[0].closed == 1


def test_blocking_fallback_timeout_kills_the_tree_for_real(monkeypatch):
    """Selector 兜底路径超时也整树回收：真起一个子进程，超时后它必须没了。"""
    binding = RecordingBinding()
    monkeypatch.setattr(iso, "prepare", lambda **kwargs: binding)

    outcome = asyncio.run(
        executor._run_local_blocking(
            sys.executable,
            ("-c", "import time; time.sleep(30)"),
            timeout=0.3,
            command="python -c sleep(30)",
        )
    )

    assert outcome.timed_out is True
    assert binding.attached, "兜底路径也必须绑定"
    pid = binding.attached[0]
    assert binding.trees[0].killed == [[pid]]
    assert not _alive(pid), f"整树回收后 {pid} 还在"


def _alive(pid: int) -> bool:
    if os.name == "nt":
        result = subprocess.run(  # noqa: S603 - 固定 tasklist
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            check=False,
        )
        return str(pid) in result.stdout
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def test_tree_reports_reclaim_incomplete_instead_of_pretending(monkeypatch):
    """成员没收干净时不许返回「已回收」，要报 reclaim_incomplete。"""
    tree = iso.ProcessTree(
        iso.BindProof(
            mechanism="fake",
            handle_ref="fake",
            leader_pid=1,
            descendants_contained=True,
            members=(1, 2),
        )
    )
    monkeypatch.setattr(tree, "members", lambda: [2])
    monkeypatch.setattr(tree, "_terminate", lambda: None)
    monkeypatch.setattr(iso, "RECLAIM_TIMEOUT", 0.05)

    with pytest.raises(iso.IsolationUnproven) as caught:
        tree.kill_tree()

    assert caught.value.reason == "reclaim_incomplete"


# ---------------------------------------------------------------------------
# 4. Linux cgroup v2（假文件系统；真实 cgroup 需要 root 委派，本机 UNRUN）
# ---------------------------------------------------------------------------


def _fake_cgroup(monkeypatch, tmp_path: Path, platform: str = "linux"):
    base = tmp_path / "cgroup"
    base.mkdir()
    (tmp_path / "cgroup.controllers").write_text("pids\n", encoding="utf-8")
    monkeypatch.setattr(iso, "CGROUP_BASE", base)
    monkeypatch.setattr(
        iso,
        "sys",
        types.SimpleNamespace(platform=platform, getpid=os.getpid),
    )
    return base


def test_linux_binding_proves_membership_and_kills_the_group(monkeypatch, tmp_path):
    base = _fake_cgroup(monkeypatch, tmp_path)
    binding = iso._prepare_linux(base=base)
    group = Path(binding.handle_ref)
    assert group.parent == base and group.is_dir()
    assert group.name.startswith("run-")

    # preexec_fn 在 exec 前写 cgroup.procs：模拟成「子进程」自带 pid
    with open(group / "cgroup.procs", "a", encoding="utf-8") as handle:
        handle.write("4242\n")
    tree = binding.attach(4242)
    assert tree.proof.mechanism == "linux_cgroup_v2"
    assert tree.proof.members == (4242,)

    killed: list[tuple[int, int]] = []
    monkeypatch.setattr(iso.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    # 假文件系统没有内核，`cgroup.kill` 写了 1 成员也不会自己消失：这时
    # 正确行为就是报 reclaim_incomplete，而不是假装回收成功。
    with pytest.raises(iso.IsolationUnproven) as caught:
        tree.kill_tree()
    assert caught.value.reason == "reclaim_incomplete"
    assert (group / "cgroup.kill").read_text(encoding="utf-8").strip() == "1"


def test_linux_tree_returns_the_seen_members_once_the_kernel_evicts_them(monkeypatch, tmp_path):
    base = _fake_cgroup(monkeypatch, tmp_path)
    binding = iso._prepare_linux(base=base)
    group = Path(binding.handle_ref)
    with open(group / "cgroup.procs", "a", encoding="utf-8") as handle:
        handle.write("4242\n")
    tree = binding.attach(4242)
    # 模拟内核响应 `cgroup.kill`：写 1 之后成员被清空
    members = [4242]

    def _kernel_terminate() -> None:
        (group / "cgroup.kill").write_text("1", encoding="utf-8")
        members.clear()

    monkeypatch.setattr(tree, "_terminate", _kernel_terminate)
    monkeypatch.setattr(iso, "_read_pids", lambda path: list(members))
    assert tree.kill_tree() == [4242]


def test_linux_binding_refuses_when_the_pid_is_not_in_the_group(monkeypatch, tmp_path):
    base = _fake_cgroup(monkeypatch, tmp_path)
    binding = iso._prepare_linux(base=base)
    # 写不进去也回读不到 ⇒ 无法证明在组里 ⇒ 拒绝
    monkeypatch.setattr(iso.os, "write", lambda fd, data: -1)
    with pytest.raises(iso.IsolationUnproven) as caught:
        binding.attach(999)
    assert caught.value.reason == "verify_failed"


def test_linux_binding_refuses_without_a_cgroup_v2_mount(monkeypatch, tmp_path):
    base = tmp_path / "no-v2" / "dfc-exec"
    monkeypatch.setattr(iso, "CGROUP_BASE", base)
    monkeypatch.setattr(
        iso, "sys", types.SimpleNamespace(platform="linux", getpid=os.getpid)
    )
    with pytest.raises(iso.IsolationUnproven) as caught:
        iso._prepare_linux(base=base)
    assert caught.value.reason == "cgroup_v2_missing"
    assert "拒绝启动" in str(caught.value)


def test_prepare_refuses_on_platforms_without_a_mechanism(monkeypatch):
    monkeypatch.setattr(
        iso, "sys", types.SimpleNamespace(platform="darwin", getpid=os.getpid)
    )
    with pytest.raises(iso.IsolationUnproven) as caught:
        iso._prepare_linux(base=Path("/tmp/dfc-exec"))
    assert caught.value.reason == "wrong_platform"
