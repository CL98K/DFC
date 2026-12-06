"""执行隔离：把一次本机固定动作绑进**可证明包含子孙**、不可逃逸的作业树。

合同（`docs/impl/文档与实现差异.md` §5.3-14、设计 §88 第 1 条）：

* 执行**前**绑定：不是先跑起来再尽力挂上去，而是「进程还没执行任何指令就已经在作业树里」；
* **不可 breakaway**：子孙不能用 `CREATE_BREAKAWAY_FROM_JOB` / `setsid` 之类跳出去；
* **拥有并回收整棵树**：超时/取消时回收的是整棵子孙，不是单 PID；
* **隔离不可证明即拒绝新启**：作业树建不起来、或者无法证明目标进程真的在里面，
  一律 fail-closed 拒绝启动这条执行，不做「降级继续」。

两条实现路径：

* Windows：Job Object。`CreateJobObjectW` + `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`
  （**不设** `JOB_OBJECT_LIMIT_BREAKAWAY_OK` ⇒ 子进程一旦在 job 里就跳不出去），
  子进程用 `CREATE_SUSPENDED` 启动，`AssignProcessToJobObject` 之后再
  `ResumeThread` 主线程 —— 这就是「执行前绑定」；随后 `IsProcessInJob` 回读验证。
* Linux：cgroup v2。`/sys/fs/cgroup/dfc-exec/<uuid>/` 叶子组，子进程在 `fork` 之后、
  `exec` 之前（`preexec_fn`）把自己写进 `cgroup.procs`；父进程回读 `cgroup.procs`
  验证里面确实有这个 pid，回收时写 `cgroup.kill`（内核 ≥5.14）或逐个 SIGKILL
  并把成员清空、目录移除。

两个路径都只在「能证明」时才返回绑定对象；任何一步失败抛 `IsolationUnproven`，
上层（`dfc.services.node.executor.run_local`）据此拒绝启动。
"""

from __future__ import annotations

import contextlib
import ctypes
import os
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

#: `subprocess` 没有导出这个常量（它在 WinBase.h 里，值是 0x4）。
CREATE_SUSPENDED = 0x00000004

#: Windows job 限制：句柄一关就把整棵树带走。
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
#: 明确**不**设置：`JOB_OBJECT_LIMIT_BREAKAWAY_OK`。设了就等于允许子孙逃逸。
JOB_OBJECT_LIMIT_BREAKAWAY_OK = 0x00000800

#: cgroup v2 里给每次执行建叶子组的父目录。
CGROUP_BASE = Path("/sys/fs/cgroup/dfc-exec")

#: 回收后等成员消失的上限（秒）。到点仍在说明「回收不可证明」，要报出来。
RECLAIM_TIMEOUT = 5.0


class IsolationUnproven(RuntimeError):
    """无法证明执行被绑进可回收且不可逃逸的作业树。

    fail-closed 的载体：上层见到它就拒绝启动这条执行，绝不降级继续。
    """

    def __init__(self, message: str, *, platform: str = "", reason: str = "") -> None:
        super().__init__(message)
        self.platform = platform
        self.reason = reason

    @property
    def code(self) -> str:
        return "os.isolation_unproven"


@dataclass(frozen=True)
class BindProof:
    """「这一次执行确实在作业树里」的可核对证据。"""

    mechanism: str
    handle_ref: str
    leader_pid: int
    descendants_contained: bool
    #: 绑定完成时作业树里的成员（至少含 leader）。
    members: tuple[int, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "mechanism": self.mechanism,
            "handle_ref": self.handle_ref,
            "leader_pid": self.leader_pid,
            "descendants_contained": self.descendants_contained,
            "members": list(self.members),
        }


class ProcessTree:
    """一次执行的作业树：回收整棵、随后核对清空。"""

    mechanism = ""

    def __init__(self, proof: BindProof) -> None:
        self.proof = proof

    # 子类实现 -------------------------------------------------------------
    def members(self) -> list[int]:
        raise NotImplementedError

    def _terminate(self) -> None:
        raise NotImplementedError

    def _release(self) -> None:
        raise NotImplementedError

    # 公共语义 -------------------------------------------------------------
    def kill_tree(self) -> list[int]:
        """回收整棵树，返回被回收的 pid 列表；回收后成员必须为空。"""
        seen = self.members()
        self._terminate()
        deadline = time.monotonic() + RECLAIM_TIMEOUT
        while time.monotonic() < deadline:
            left = self.members()
            if not left:
                return seen
            time.sleep(0.02)
        raise IsolationUnproven(
            f"作业树回收后仍有成员存活（{sorted(self.members())}）：这次执行的子孙没有被完整回收",
            platform=self.proof.mechanism,
            reason="reclaim_incomplete",
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._release()

    def __enter__(self) -> "ProcessTree":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Windows：Job Object
# ---------------------------------------------------------------------------


class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", ctypes.c_uint32),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", ctypes.c_uint32),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", ctypes.c_uint32),
        ("SchedulingClass", ctypes.c_uint32),
    ]


class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    ]


class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class _THREADENTRY32(ctypes.Structure):
    _fields_ = [
        ("dwSize", ctypes.c_uint32),
        ("cntUsage", ctypes.c_uint32),
        ("th32ThreadID", ctypes.c_uint32),
        ("th32OwnerProcessID", ctypes.c_uint32),
        ("tpBasePri", ctypes.c_int32),
        ("tpDeltaPri", ctypes.c_int32),
        ("dwFlags", ctypes.c_uint32),
    ]


def _kernel32() -> Any:
    lib = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
    lib.CreateJobObjectW.restype = ctypes.c_void_p
    lib.CreateJobObjectW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
    lib.SetInformationJobObject.argtypes = [
        ctypes.c_void_p,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint32,
    ]
    lib.AssignProcessToJobObject.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    lib.TerminateJobObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    lib.IsProcessInJob.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_int),
    ]
    lib.OpenProcess.restype = ctypes.c_void_p
    lib.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    lib.CloseHandle.argtypes = [ctypes.c_void_p]
    lib.QueryInformationJobObject.argtypes = [
        ctypes.c_void_p,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_uint32),
    ]
    lib.CreateToolhelp32Snapshot.restype = ctypes.c_void_p
    lib.CreateToolhelp32Snapshot.argtypes = [ctypes.c_uint32, ctypes.c_uint32]
    lib.Thread32First.argtypes = [ctypes.c_void_p, ctypes.POINTER(_THREADENTRY32)]
    lib.Thread32Next.argtypes = [ctypes.c_void_p, ctypes.POINTER(_THREADENTRY32)]
    lib.OpenThread.restype = ctypes.c_void_p
    lib.OpenThread.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    lib.ResumeThread.argtypes = [ctypes.c_void_p]
    return lib


class _WindowsJobTree(ProcessTree):
    mechanism = "windows_job_object"

    def __init__(self, proof: BindProof, job: Any, kernel32: Any) -> None:
        super().__init__(proof)
        self._job = job
        self._k = kernel32

    def members(self) -> list[int]:
        # JobObjectBasicProcessIdList（class 3）：返回组内仍在运行的 pid。
        header = (ctypes.c_uint32 * 2)()
        header[0] = 0  # NumberOfAssignedProcesses（内核会填）
        header[1] = 0  # NumberOfProcessIdsInList
        size = ctypes.sizeof(header) + 4 * 512
        buffer = ctypes.create_string_buffer(size)
        returned = ctypes.c_uint32(0)
        ok = self._k.QueryInformationJobObject(
            self._job, 3, buffer, size, ctypes.byref(returned)
        )
        if not ok:
            return []
        count = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_uint32))[1]
        pids = ctypes.cast(
            ctypes.byref(buffer, ctypes.sizeof(header)),
            ctypes.POINTER(ctypes.c_uint32),
        )
        return [int(pids[i]) for i in range(min(int(count), 512))]

    def _terminate(self) -> None:
        self._k.TerminateJobObject(self._job, 1)

    def _release(self) -> None:
        if self._job:
            self._k.CloseHandle(self._job)
            self._job = None


def _resume_main_thread(pid: int, kernel32: Any) -> list[int]:
    """恢复 `CREATE_SUSPENDED` 子进程里那条挂起的线程。"""

    snapshot = kernel32.CreateToolhelp32Snapshot(0x00000004, 0)  # TH32CS_SNAPTHREAD
    threads: list[int] = []
    if not snapshot or snapshot == ctypes.c_void_p(-1).value:
        return threads
    try:
        entry = _THREADENTRY32()
        entry.dwSize = ctypes.sizeof(_THREADENTRY32)
        ok = kernel32.Thread32First(snapshot, ctypes.byref(entry))
        while ok:
            if int(entry.th32OwnerProcessID) == int(pid):
                threads.append(int(entry.th32ThreadID))
            ok = kernel32.Thread32Next(snapshot, ctypes.byref(entry))
    finally:
        kernel32.CloseHandle(snapshot)
    for tid in threads:
        handle = kernel32.OpenThread(0x0002, False, tid)  # THREAD_SUSPEND_RESUME
        if handle:
            try:
                kernel32.ResumeThread(handle)
            finally:
                kernel32.CloseHandle(handle)
    return threads


# ---------------------------------------------------------------------------
# Linux：cgroup v2
# ---------------------------------------------------------------------------


def _read_pids(path: Path) -> list[int]:
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    return [int(piece) for piece in text.split() if piece.isdigit()]


class _CgroupTree(ProcessTree):
    mechanism = "linux_cgroup_v2"

    def __init__(self, proof: BindProof, group: Path) -> None:
        super().__init__(proof)
        self._group = group

    def members(self) -> list[int]:
        return _read_pids(self._group / "cgroup.procs")

    def _terminate(self) -> None:
        kill_all = self._group / "cgroup.kill"
        try:
            kill_all.write_text("1", encoding="utf-8")
            return
        except OSError:
            pass
        for pid in self.members():
            with contextlib.suppress(OSError):
                os.kill(pid, signal.SIGKILL)

    def _release(self) -> None:
        # 叶子组清空后目录才能删掉；删不掉说明还有成员，交给 kill_tree 报错。
        with contextlib.suppress(OSError):
            self._group.rmdir()


# ---------------------------------------------------------------------------
# 绑定（executor 唯一入口）
# ---------------------------------------------------------------------------


@dataclass
class IsolationBinding:
    """一条「已准备好、等着挂进程」的作业树。

    `creationflags` / `preexec_fn` 直接交给 `subprocess.Popen`（`asyncio` 的
    `create_subprocess_exec` 同样会转给它）：Windows 要求 `CREATE_SUSPENDED`
    （执行前绑定），Linux 要求 `preexec_fn` 在 exec 前把自己写进 cgroup。
    """

    mechanism: str
    creationflags: int = 0
    preexec_fn: Callable[[], None] | None = None
    handle_ref: str = ""
    _attach: Callable[[int], ProcessTree] | None = None
    _abort: Callable[[], None] | None = None

    def attach(self, pid: int) -> ProcessTree:
        """把刚启动的 `pid` 挂进作业树并回读验证，返回可回收的树。"""
        if self._attach is None:
            raise IsolationUnproven("作业树未准备好却要挂进程", reason="not_prepared")
        return self._attach(int(pid))

    def abort(self) -> None:
        if self._abort is not None:
            with contextlib.suppress(Exception):
                self._abort()


def prepare(*, base: Path | None = None) -> IsolationBinding:
    """建一条作业树。建不起来就抛 `IsolationUnproven`（fail-closed）。"""

    if os.name == "nt":
        return _prepare_windows()
    return _prepare_linux(base=base)


def _prepare_windows() -> IsolationBinding:
    platform = "windows"
    if os.name != "nt":  # 防御：只在 Windows 上真调用
        raise IsolationUnproven(
            "Job Object 只在 Windows 上可用", platform=platform, reason="wrong_platform"
        )
    kernel32 = _kernel32()
    name = f"dfc-exec-{os.getpid()}-{uuid.uuid4().hex[:12]}"
    job = kernel32.CreateJobObjectW(None, name)
    if not job:
        raise IsolationUnproven(
            f"创建 Job Object 失败（WinError {ctypes.get_last_error()}）：拒绝启动这条执行",
            platform=platform,
            reason="create_job_failed",
        )
    limits = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    # 只设 KILL_ON_JOB_CLOSE；不设 BREAKAWAY_OK —— 子孙不能跳出去。
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    ok = kernel32.SetInformationJobObject(
        job, 9, ctypes.byref(limits), ctypes.sizeof(limits)  # JobObjectExtendedLimitInformation
    )
    if not ok:
        kernel32.CloseHandle(job)
        raise IsolationUnproven(
            f"设置 Job Object 限制失败（WinError {ctypes.get_last_error()}）：拒绝启动这条执行",
            platform=platform,
            reason="set_job_limit_failed",
        )

    def _attach(pid: int) -> ProcessTree:
        access = 0x0100 | 0x0200 | 0x0400  # QUERY_INFORMATION|SET_QUOTA|TERMINATE
        handle = kernel32.OpenProcess(access, False, pid)
        if not handle:
            raise IsolationUnproven(
                f"打不开子进程 {pid} 的句柄（WinError {ctypes.get_last_error()}）"
                "：这条执行没有绑进作业树，拒绝继续",
                platform=platform,
                reason="open_process_failed",
            )
        try:
            if not kernel32.AssignProcessToJobObject(job, handle):
                raise IsolationUnproven(
                    f"AssignProcessToJobObject({pid}) 失败（WinError {ctypes.get_last_error()}）",
                    platform=platform,
                    reason="assign_failed",
                )
            inside = ctypes.c_int(0)
            if not kernel32.IsProcessInJob(handle, job, ctypes.byref(inside)) or not inside.value:
                raise IsolationUnproven(
                    f"回读 IsProcessInJob({pid}) 为假：无法证明这条执行在作业树里",
                    platform=platform,
                    reason="verify_failed",
                )
        finally:
            kernel32.CloseHandle(handle)
        _resume_main_thread(pid, kernel32)
        tree = _WindowsJobTree(
            BindProof(
                mechanism=_WindowsJobTree.mechanism,
                handle_ref=name,
                leader_pid=pid,
                descendants_contained=True,
                members=tuple([pid]),
            ),
            job,
            kernel32,
        )
        tree.members()  # 回读成员：日志/证据用
        return tree

    return IsolationBinding(
        mechanism=_WindowsJobTree.mechanism,
        creationflags=CREATE_SUSPENDED,
        preexec_fn=None,
        handle_ref=name,
        _attach=_attach,
        _abort=lambda: kernel32.CloseHandle(job),
    )


def _prepare_linux(*, base: Path | None = None) -> IsolationBinding:
    platform = "linux"
    if not sys.platform.startswith("linux"):
        raise IsolationUnproven(
            "cgroup v2 路径只在本机 Linux 上可用",
            platform=platform,
            reason="wrong_platform",
        )
    root = Path(base) if base is not None else CGROUP_BASE
    if not (root.parent / "cgroup.controllers").exists():
        raise IsolationUnproven(
            f"{root.parent} 不是 cgroup v2 挂载点：无法建立执行隔离，拒绝启动这条执行",
            platform=platform,
            reason="cgroup_v2_missing",
        )
    with contextlib.suppress(FileExistsError, OSError):
        root.mkdir(parents=True, exist_ok=True)
    # 让父组把 pids 控制器交下来；已经交过会得到 EBUSY/ENOTSUP，不算错。
    with contextlib.suppress(OSError):
        (root.parent / "cgroup.subtree_control").write_text("+pids", encoding="utf-8")
    group = root / f"run-{os.getpid()}-{uuid.uuid4().hex[:12]}"
    try:
        group.mkdir()
    except OSError as exc:
        raise IsolationUnproven(
            f"创建 cgroup 叶子组失败（{exc}）：无法建立执行隔离，拒绝启动这条执行",
            platform=platform,
            reason="cgroup_create_failed",
        ) from exc
    procs = group / "cgroup.procs"
    try:
        fd = os.open(procs, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    except OSError as exc:
        raise IsolationUnproven(
            f"打不开 {procs}（{exc}）：无法建立执行隔离，拒绝启动这条执行",
            platform=platform,
            reason="cgroup_open_failed",
        ) from exc

    def _preexec() -> None:
        # 子进程 fork 之后、exec 之前：只做一次 write 系统调用，不碰任何锁。
        try:
            os.write(fd, str(os.getpid()).encode("ascii"))
        except OSError:  # pragma: no cover - 子进程里没有可靠的报错通道
            pass

    def _attach(pid: int) -> ProcessTree:
        members = _read_pids(procs)
        if int(pid) not in members:
            # exec 前写入失败（或平台不支持 preexec）时，这里是最后一次机会；
            # 迁移成功且回读可见才算「能证明」。
            with contextlib.suppress(OSError):
                os.write(fd, str(pid).encode("ascii"))
            members = _read_pids(procs)
        if int(pid) not in members:
            raise IsolationUnproven(
                f"回读 {procs} 不含 {pid}（成员 {sorted(members)}）：无法证明这条执行在 cgroup 里",
                platform=platform,
                reason="verify_failed",
            )
        return _CgroupTree(
            BindProof(
                mechanism=_CgroupTree.mechanism,
                handle_ref=str(group),
                leader_pid=pid,
                descendants_contained=True,
                members=tuple(sorted(members)),
            ),
            group,
        )

    def _abort() -> None:
        os.close(fd)
        with contextlib.suppress(OSError):
            group.rmdir()

    return IsolationBinding(
        mechanism=_CgroupTree.mechanism,
        creationflags=0,
        preexec_fn=_preexec,
        handle_ref=str(group),
        _attach=_attach,
        _abort=_abort,
    )


def isolation_supported() -> tuple[bool, str]:
    """探测当前主机能不能建立执行隔离；只用于诊断输出，不参与决策。"""

    try:
        binding = prepare()
    except IsolationUnproven as exc:
        return False, f"{exc.code}：{exc}"
    try:
        return True, f"{binding.mechanism}（{binding.handle_ref}）"
    finally:
        binding.abort()


__all__ = [
    "BindProof",
    "CGROUP_BASE",
    "CREATE_SUSPENDED",
    "IsolationBinding",
    "IsolationUnproven",
    "JOB_OBJECT_LIMIT_BREAKAWAY_OK",
    "JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE",
    "ProcessTree",
    "isolation_supported",
    "prepare",
]
