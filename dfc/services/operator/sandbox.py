"""用户算子试算的受限子进程执行（契约 §9.3.1、架构设计附录 E.2/E.3）。

**API 进程绝不 import / exec 用户模块。** 用户代码先落盘到
`data/operators/<op>/v<N>/operator.py`，再由这里起一个**独立子进程**执行，父进程只喂
JSON、只收 JSON：

- 5 秒硬超时（超时即杀整个进程组），
- 环境变量白名单（不含 PG DSN、密钥、集群凭据），工作目录是临时目录，
- 子进程输出走临时文件并限制字节数（防止用户代码刷屏撑爆内存），
- 子进程的 stdout 只有两行协议 JSON（先一行隔离回执，再一行结果）；**stderr 直接丢弃**，
  异常类名/栈/源码行/路径一律不回传，父进程只把 `reason` 映射成清洗后的中文 `detail`。

**隔离是准入条件，不是尽力而为。** 契约 §9.3.1 要求「环境白名单、关闭继承 FD、独立低权限
身份与临时目录、代码只读、禁网、内存/CPU/子进程数/输出字节/并发上限、5 秒硬超时；无法落实
平台隔离时禁用此入口」。所以这里的策略是 fail-closed，按平台分两条落实路径：

- **POSIX**：子进程在执行用户代码**之前**依次落 `prctl(PR_SET_NO_NEW_PRIVS)`、`setrlimit`
  （CPU / 地址空间 / 文件字节 / 进程数 / 打开文件数 / core）、`unshare(CLONE_NEWNET)` 建新
  网络命名空间、`setgroups([]) + setgid + setuid` 切到专用低权限 uid/gid，切完再回落检查仍
  是 root 就失败；任何一步做不到都只回一行 `{"isolated": false, "reason": …}` 并退出，
  **不加载用户模块**。
- **Windows**：没有 rlimit / netns / setuid，改由内核 Job Object 承担内存（进程内存上限）、
  CPU 时间（每进程用户态时间）、进程数（活动进程上限）和「关句柄即整树强杀」，父进程另做
  墙钟硬超时与输出边读边计数（字节 + 行数）。**禁网与独立低权限身份在 Windows 上做不到**，
  只能在子进程里屏蔽 socket 与「起子进程」的标准库入口——ctypes 可以绕过，所以那两项是尽力
  而为、不是内核强制，逐项记在 `platform_limitations()` 里对运维和文档公开，不假装做到。
  要内核级禁网/降权，仍应把 API 跑在 POSIX 沙箱或容器里。

- 父进程启动子进程前先做一次同样的自检（`sandbox_available()` 是入口闸门、
  `engine_runnable()` 是引擎可用性、`isolation_level()` 是分级），自检不过就直接拒绝，
  连临时目录都不建。自检结果按进程缓存，可用 `reset_availability_cache()` 重算。
- 平台落实不了（既不是 POSIX 也不是 Windows；Linux 上 API 进程没有 root 或 CAP_SYS_ADMIN、
  或没配专用 uid/gid；Windows 上 Job Object 建不起来或装不进子进程）时 `sandbox_available()`
  返回 `False`，`dfc/services/operator/operator.py` 的试算与发布入口据此明确拒绝，而不是静默
  降级成「只有进程隔离」的旧行为。

专用低权限身份由部署方给：`DFC_OP_SANDBOX_UID` / `DFC_OP_SANDBOX_GID`（都必须是正整数，
不接受 0=root）。缺省即视为未配置 → 不可用。该配置只对 POSIX 生效；Windows 上不降权运行，
子进程与 API 进程同一账户（已记入 `platform_limitations()`）。代码文件先复制进临时目录并置 0444，子进程只读
得到副本，原有落盘文件不会被用户代码改到；临时目录在起子进程前 chown 给该 uid/gid，子进程
除自己的临时目录外没有可写位置。
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dfc import config

#: 硬超时（秒）
TIMEOUT_SECONDS = 5.0
#: 子进程 stdout 上限（字节）
MAX_OUTPUT_BYTES = 256 * 1024
#: 喂给子进程的输入上限（字节）
MAX_PAYLOAD_BYTES = 1024 * 1024
#: 并发上限（同时跑几个试算子进程；超了直接拒绝，不排队占内存）
MAX_CONCURRENCY = 2
#: 子进程地址空间上限（字节）
MAX_MEMORY_BYTES = 512 * 1024 * 1024
#: 子进程可写文件大小上限（字节）
MAX_FILE_BYTES = 8 * 1024 * 1024
#: 子进程数上限（挡住 fork 炸弹）
MAX_PROCESSES = 16
#: 子进程打开文件数上限
MAX_OPEN_FILES = 64
#: 部署方给沙箱用的低权限身份（正整数，0 视为未配置）
SANDBOX_UID_ENV = "DFC_OP_SANDBOX_UID"
SANDBOX_GID_ENV = "DFC_OP_SANDBOX_GID"
#: 审计 B14：只有尽力而为隔离的环境（Windows）默认拒绝试算/发布，部署方可以显式放行
PARTIAL_ENV = "DFC_OP_SANDBOX_ALLOW_PARTIAL"
#: 隔离分级：内核强制落实契约要求的保护项 / 只有尽力而为的屏蔽 / 不可用
_LEVELS = ("enforced", "partial")
#: 子进程环境变量白名单（Windows 起解释器必需的最小集合；POSIX 上自然只命中 PATH）
ENV_WHITELIST = (
    "SYSTEMROOT",
    "SYSTEMDRIVE",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
    "PATH",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "OS",
)

#: 子进程协议里的资源上限（写死在脚本头，避免把限额当参数交给被隔离的进程）
_LIMITS = (
    f"CPU_SECONDS = {int(TIMEOUT_SECONDS) + 1}\n"
    f"MEMORY_BYTES = {MAX_MEMORY_BYTES}\n"
    f"FILE_BYTES = {MAX_FILE_BYTES}\n"
    f"PROCESSES = {MAX_PROCESSES}\n"
    f"OPEN_FILES = {MAX_OPEN_FILES}\n"
)

#: 子进程协议：读 stdin 一行 JSON → 先写一行隔离回执 → 再写一行结果 JSON。
#: 只认 E.3 的四个入口函数 `value/apply/batch/expand`。
_BODY = r"""
import json, os, sys

def _report(isolated, reason, level="", blocked=None):
    head = {"isolated": isolated, "reason": reason}
    if level:
        head["level"] = level
    if blocked is not None:
        head["blocked"] = blocked
    sys.stdout.write(json.dumps(head) + "\n")
    sys.stdout.flush()

def _fail(reason):
    _report(False, reason)
    raise SystemExit(0)

def _read_spec():
    try:
        return json.loads(sys.stdin.readline() or "{}")
    except Exception:
        return {}

def _limit(resource, name, value):
    code = getattr(resource, name, None)
    if code is None:
        return name == "RLIMIT_NPROC"
    try:
        resource.setrlimit(code, (value, value))
    except (ValueError, OSError):
        return False
    return True

def _isolate(spec):
    if os.name != "posix" or not hasattr(os, "setuid"):
        _fail("isolation_platform")
    import ctypes
    import resource
    uid = spec.get("uid")
    gid = spec.get("gid")
    if not isinstance(uid, int) or not isinstance(gid, int) or uid <= 0 or gid <= 0:
        _fail("isolation_identity")
    for name, value in (
        ("RLIMIT_CPU", CPU_SECONDS),
        ("RLIMIT_AS", MEMORY_BYTES),
        ("RLIMIT_FSIZE", FILE_BYTES),
        ("RLIMIT_NOFILE", OPEN_FILES),
        ("RLIMIT_CORE", 0),
        ("RLIMIT_NPROC", PROCESSES),
    ):
        if not _limit(resource, name, value):
            _fail("isolation_limit")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.unshare.restype = ctypes.c_int
    # CLONE_NEWNET：新网络命名空间里只剩一个未启用的 lo，外部网络一律不可达
    if libc.unshare(0x40000000) != 0:
        _fail("isolation_net")
    libc.prctl.argtypes = [
        ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong
    ]
    libc.prctl.restype = ctypes.c_int
    # PR_SET_NO_NEW_PRIVS：setuid 文件与能力位都不再能提权
    if libc.prctl(38, 1, 0, 0, 0) != 0:
        _fail("isolation_priv")
    if os.getuid() == 0:
        try:
            os.setgroups([])
        except OSError:
            _fail("isolation_identity")
    try:
        os.setgid(gid)
    except OSError:
        _fail("isolation_identity")
    try:
        os.setuid(uid)
    except OSError:
        _fail("isolation_identity")
    if os.getuid() == 0 or os.geteuid() == 0:
        _fail("isolation_identity")

def _run(spec, code_path, form, params, rows):
    import importlib.util
    try:
        loader = importlib.util.spec_from_file_location("dfc_user_operator", code_path)
        module = importlib.util.module_from_spec(loader)
        loader.loader.exec_module(module)
    except BaseException:
        print(json.dumps({"ok": False, "reason": "import_error"}))
        return
    entry = getattr(module, form, None)
    if not callable(entry):
        print(json.dumps({"ok": False, "reason": "no_entry"}))
        return
    try:
        if form in ("value", "apply"):
            out = [entry(dict(row), dict(params)) for row in rows]
        else:
            out = entry([dict(row) for row in rows], dict(params))
        payload = json.dumps({"ok": True, "out": out}, ensure_ascii=False, default=str)
    except BaseException:
        print(json.dumps({"ok": False, "reason": "exec_error"}))
        return
    sys.stdout.write(payload)

def main():
    spec = _read_spec()
    _isolate(spec)
    _report(True, "", level="enforced")
    if spec.get("mode") == "probe":
        return
    _run(
        spec,
        spec.get("code_path"),
        spec.get("form"),
        spec.get("params") or {},
        spec.get("sample_rows") or [],
    )

main()
"""

_RUNNER = _LIMITS + _BODY

#: 子进程 stdout 上限（行数）：防「很多短行」把协议行挤出可解析范围
MAX_OUTPUT_LINES = 100_000

#: Windows 子进程脚本（只用标准库）。协议与 posix 版一致：先一行隔离回执，再一行结果。
#: 内核级限额（内存 / CPU 时间 / 进程数）由父进程的 Job Object 施加，这里只做进程内能做的
#: 那部分：屏蔽 socket 与标准库「起子进程」入口。**ctypes 可以绕过**，所以这是尽力而为，
#: 不是内核强制——`platform_limitations()` 会如实写出来，不允许假装做到。
_WIN_BODY = r"""
import json, os, sys

def _report(isolated, reason, level="", blocked=None):
    head = {"isolated": isolated, "reason": reason}
    if level:
        head["level"] = level
    if blocked is not None:
        head["blocked"] = blocked
    sys.stdout.write(json.dumps(head) + "\n")
    sys.stdout.flush()

def _fail(reason):
    _report(False, reason)
    raise SystemExit(0)

def _read_spec():
    try:
        return json.loads(sys.stdin.readline() or "{}")
    except Exception:
        return {}

def _deny(kind):
    def _blocked(*args, **kwargs):
        raise PermissionError("sandbox: 试算环境不允许" + kind)
    return _blocked

def _harden():
    # 尽力而为：屏蔽最常见的联网与起子进程入口（内核级禁网要 netns，Windows 没有）
    import socket
    socket.socket = _deny("联网")
    socket.create_connection = _deny("联网")
    socket.socketpair = _deny("联网")
    import subprocess
    for name in ("Popen", "run", "call", "check_call", "check_output"):
        setattr(subprocess, name, _deny("起子进程"))
    os.system = _deny("起子进程")
    for name in (
        "execv", "execve", "execvp", "execvpe",
        "spawnv", "spawnve", "spawnl", "spawnle", "startfile",
    ):
        if hasattr(os, name):
            setattr(os, name, _deny("起子进程"))

def _verify_blocks():
    # 探针：真的去碰那两个入口，被挡住才算数（这段在 raw 字符串里，只能用注释）
    import socket
    import subprocess

    blocked = {"socket": False, "spawn": False}
    try:
        socket.socket()
    except PermissionError:
        blocked["socket"] = True
    except BaseException:
        blocked["socket"] = False
    try:
        subprocess.Popen([sys.executable, "-c", "pass"])
    except PermissionError:
        blocked["spawn"] = True
    except BaseException:
        blocked["spawn"] = False
    return blocked

def _run(spec, code_path, form, params, rows):
    import importlib.util
    try:
        loader = importlib.util.spec_from_file_location("dfc_user_operator", code_path)
        module = importlib.util.module_from_spec(loader)
        loader.loader.exec_module(module)
    except BaseException:
        print(json.dumps({"ok": False, "reason": "import_error"}))
        return
    entry = getattr(module, form, None)
    if not callable(entry):
        print(json.dumps({"ok": False, "reason": "no_entry"}))
        return
    try:
        if form in ("value", "apply"):
            out = [entry(dict(row), dict(params)) for row in rows]
        else:
            out = entry([dict(row) for row in rows], dict(params))
        payload = json.dumps({"ok": True, "out": out}, ensure_ascii=False, default=str)
    except BaseException:
        print(json.dumps({"ok": False, "reason": "exec_error"}))
        return
    sys.stdout.write(payload)

def main():
    spec = _read_spec()
    _harden()
    blocked = _verify_blocks()
    if not (blocked["socket"] and blocked["spawn"]):
        # 屏蔽没生效就别报「已隔离」：宁可整条链路不可用，也不假装做到了
        _fail("isolation_probe")
    _report(True, "", level="partial", blocked=blocked)
    if spec.get("mode") == "probe":
        return
    _run(
        spec,
        spec.get("code_path"),
        spec.get("form"),
        spec.get("params") or {},
        spec.get("sample_rows") or [],
    )

main()
"""

_WIN_RUNNER = _WIN_BODY

#: Windows 上**落实不了**的保护项（契约 §9.3.1 逐项对照，给运维与差异文档看的诚实清单）
_WINDOWS_LIMITATIONS = (
    "禁网：Windows 没有 network namespace，只能在子进程里屏蔽 socket 标准库入口，ctypes 可绕过",
    "独立低权限身份：Windows 上不降权运行，子进程与 API 进程同一账户",
    "单文件写入上限：没有 RLIMIT_FSIZE 的等价物，只限进程内存与输出字节",
    "内存上限是 Job Object 的进程内存上限，不含页表等额外开销",
)

#: Job Object 常量（Windows SDK 原文数值）
_JOB_OBJECT_LIMIT_PROCESS_TIME = 0x0002
_JOB_OBJECT_LIMIT_ACTIVE_PROCESS = 0x0008
_JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x0100
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
_CREATE_NO_WINDOW = 0x08000000


def platform_limitations() -> tuple[str, ...]:
    """本平台**落实不了**的保护项（契约 §9.3.1 逐项对照；空元组表示全部落实）。"""
    if os.name == "posix":
        return ()
    if os.name == "nt":
        return _WINDOWS_LIMITATIONS
    return ("本平台没有实现受限执行",)


class _WindowsJob:
    """装子进程的 Job Object——Windows 上唯一的内核级限额手段。

    限额：每进程用户态 CPU 时间 = `TIMEOUT_SECONDS + 1` 秒、活动进程数 = `MAX_PROCESSES`、
    进程内存 = `MAX_MEMORY_BYTES`；`KILL_ON_JOB_CLOSE` 保证句柄一关整棵树都死，父进程异常
    退出也不会留下孤儿。
    """

    def __init__(self) -> None:
        self._handle: int | None = None
        self._kernel32: Any = None

    def create(self) -> bool:
        if os.name != "nt":
            return False
        import ctypes
        from ctypes import wintypes

        class _Basic(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class _Info(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", _Basic),
                ("IoInfo", ctypes.c_ulonglong * 6),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        handle = kernel32.CreateJobObjectW(None, None)
        if not handle:
            return False
        info = _Info()
        # FILETIME 单位是 100ns，所以秒数 × 10_000_000
        info.BasicLimitInformation.PerProcessUserTimeLimit = int(TIMEOUT_SECONDS + 1) * 10_000_000
        info.BasicLimitInformation.ActiveProcessLimit = MAX_PROCESSES
        info.BasicLimitInformation.LimitFlags = (
            _JOB_OBJECT_LIMIT_PROCESS_TIME
            | _JOB_OBJECT_LIMIT_ACTIVE_PROCESS
            | _JOB_OBJECT_LIMIT_PROCESS_MEMORY
            | _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        )
        info.ProcessMemoryLimit = MAX_MEMORY_BYTES
        kernel32.SetInformationJobObject.restype = wintypes.BOOL
        kernel32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        ok = kernel32.SetInformationJobObject(
            handle,
            _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            ctypes.byref(info),
            ctypes.sizeof(info),
        )
        if not ok:
            kernel32.CloseHandle(handle)
            return False
        self._handle = int(handle)
        self._kernel32 = kernel32
        return True

    def assign(self, proc: subprocess.Popen) -> bool:
        """把子进程装进 Job（它已经在当前 Job 里时也能嵌套分配）。"""
        if self._handle is None:
            return False
        import ctypes
        from ctypes import wintypes

        raw = getattr(proc, "_handle", None)
        if raw is None:  # pragma: no cover - CPython 一定有
            return False
        assign = self._kernel32.AssignProcessToJobObject
        assign.restype = wintypes.BOOL
        assign.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        return bool(assign(self._handle, int(raw)))

    def terminate(self) -> None:
        if self._handle is None:
            return
        try:
            self._kernel32.TerminateJobObject(self._handle, 1)
        except (AttributeError, OSError):  # pragma: no cover - 句柄已失效
            pass

    def close(self) -> None:
        if self._handle is None:
            return
        try:
            self._kernel32.CloseHandle(self._handle)
        except (AttributeError, OSError):  # pragma: no cover
            pass
        self._handle = None


def _kill_tree_windows(proc: subprocess.Popen | None, job: _WindowsJob | None) -> None:
    """Windows 整树杀：Job 对象 → `taskkill /F /T` → `proc.kill()` 三级回落。"""
    if job is not None:
        job.terminate()
    if proc is not None and proc.poll() is None:
        try:
            subprocess.run(  # noqa: S603 - 参数固定，只用来杀自己起的进程树
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=5,
                creationflags=_CREATE_NO_WINDOW,
            )
        except (OSError, subprocess.SubprocessError):
            pass
        try:
            proc.kill()
        except OSError:  # pragma: no cover - 已经退出
            pass
    if proc is not None:
        try:
            proc.wait(timeout=5)
        except (subprocess.TimeoutExpired, OSError):  # pragma: no cover
            pass

#: `reason` → 给用户看的中文（不含异常类/路径/客户值，契约 §9.3.1）
_REASONS = {
    "bad_payload": "试算输入不合法",
    "import_error": "算子代码加载失败，请检查模块级代码",
    "no_entry": "算子代码缺少与 form 对应的入口函数",
    "exec_error": "算子执行失败，请检查代码与参数类型",
    "timeout": "算子执行超时（超过 5 秒），请检查是否有死循环或阻塞调用",
    "payload_too_large": "试算样例过大",
    "output_too_large": "算子输出过大",
    "bad_output": "算子输出无法序列化",
    "busy": f"同时进行的算子试算最多 {MAX_CONCURRENCY} 个，当前已满，请稍后重试",
    "isolation_unavailable": (
        "当前服务器还不能在隔离环境里执行算子代码，算子试算与发布已停用。"
        "请让平台管理员按部署要求开启低权限隔离执行后再用。"
    ),
    "isolation_platform": (
        "当前服务器所在平台不支持算子隔离执行，算子试算与发布已停用。"
        "需要在支持低权限隔离的服务器上部署，或由平台管理员接入隔离执行环境。"
    ),
    "isolation_identity": (
        "当前服务器还没有给算子执行配好专用低权限账号，算子试算与发布已停用。"
        "请让平台管理员配置后再用。"
    ),
    "isolation_net": (
        "当前服务器还无法禁止算子执行时访问网络，算子试算与发布已停用。"
        "请让平台管理员按部署要求开启网络隔离后再用。"
    ),
    "isolation_limit": (
        "当前服务器还无法给算子执行加上资源上限，算子试算与发布已停用。"
        "请让平台管理员按部署要求配置资源限额后再用。"
    ),
    "isolation_priv": (
        "当前服务器无法阻止算子执行时提权，算子试算与发布已停用。"
        "请让平台管理员按部署要求收紧执行权限后再用。"
    ),
    "isolation_partial_production": (
        "本机隔离只有尽力而为（partial）：生产口径（DFC_ENV=production 或未声明）"
        "要求完整隔离，DFC_OP_SANDBOX_ALLOW_PARTIAL 只在 dev/test 生效、不能绕过"
        "生产 fail-closed；请改用 Linux 上的完整隔离节点或在 dev/test 环境试算"
    ),
    "isolation_partial": (
        "当前服务器只能做到尽力而为的隔离：禁网靠屏蔽 socket 标准库入口（ctypes 可绕过）、"
        "算子进程与 API 进程同一账户不降权，达不到契约要求的强隔离，"
        "算子试算与发布已停用。若这是受限的开发/演示环境并接受该风险，"
        "可由管理员确认后设置 DFC_OP_SANDBOX_ALLOW_PARTIAL=1 显式放行，"
        "放行后每次试算结果都会带上降级项。"
    ),
    "isolation_probe": (
        "隔离执行环境的自检没有通过，算子试算与发布已停用。"
        "请让平台管理员检查部署配置后再用。"
    ),
}


@dataclass
class ExecResult:
    """一次子进程试算的结果；`reason` 是机器可读原因（对外只映射成中文）。"""

    ok: bool
    reason: str = ""
    out: Any = None
    ms: int = 0
    #: 本平台**落实不了**的保护项（见 `platform_limitations()`）。
    #: 契约要求「做不到的项在返回值里降级表达」，所以每次试算都把它带上，
    #: 调用方不用再去问平台：POSIX 上是空元组，Windows 上是那 4 条。
    degraded: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.degraded:
            self.degraded = platform_limitations()

    @property
    def detail(self) -> str:
        return _REASONS.get(self.reason, "算子执行失败")


def _child_env(workdir: str) -> dict[str, str]:
    """白名单环境：**不带**任何 DFC_* / PG* / 密钥 / 集群凭据。"""
    env: dict[str, str] = {}
    for key in ENV_WHITELIST:
        value = os.environ.get(key)
        if value:
            env[key] = value
    env.update(
        {
            "TEMP": workdir,
            "TMP": workdir,
            "HOME": workdir,
            "USERPROFILE": workdir,
            "PYTHONIOENCODING": "utf-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
        }
    )
    return env


def is_inside_data_dir(path: Path) -> bool:
    """落盘路径必须在 `DATA_DIR/operators` 之内（拒绝目录逃逸/越界符号链接）。"""
    try:
        base = (Path(config.DATA_DIR) / "operators").resolve()
        resolved = path.resolve()
    except OSError:
        return False
    return resolved == base or base in resolved.parents


# ---------------------------------------------------------------------------
# 隔离可用性自检（fail-closed 的闸门）
# ---------------------------------------------------------------------------
_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENCY)
_AVAILABILITY: tuple[str, str] | None = None
_AVAILABILITY_LOCK = threading.Lock()


def _identity() -> tuple[int, int] | None:
    """部署方配置的沙箱 uid/gid；没配或不合法给 `None`。"""
    raw_uid = (os.environ.get(SANDBOX_UID_ENV) or "").strip()
    raw_gid = (os.environ.get(SANDBOX_GID_ENV) or "").strip()
    if not raw_uid or not raw_gid:
        return None
    try:
        uid = int(raw_uid)
        gid = int(raw_gid)
    except ValueError:
        return None
    if uid <= 0 or gid <= 0:
        return None
    return uid, gid


def _read_receipt(raw: bytes) -> dict:
    """取子进程第一行隔离回执（解析不了给空字典）。"""
    line, _, _rest = raw.partition(b"\n")
    try:
        head = json.loads(line.decode("utf-8", "replace") or "{}")
    except ValueError:
        return {}
    return head if isinstance(head, dict) else {}


def _read_level(raw: bytes) -> str | None:
    """回执里的隔离分级；自称隔离成功却没有合法分级 = 没证明过，返回 `None`。"""
    head = _read_receipt(raw)
    if not head.get("isolated"):
        return None
    level = head.get("level")
    return level if level in _LEVELS else None


def _read_marker(raw: bytes) -> tuple[bool | None, str]:
    """取子进程第一行隔离回执；返回 `(是否隔离成功, 失败原因)`，没回执给 `(None, "")`。"""
    head = _read_receipt(raw)
    if "isolated" not in head:
        return None, ""
    if head.get("isolated"):
        return True, ""
    return False, str(head.get("reason") or "isolation_unavailable")


def _own_workdir(workdir: str, identity: tuple[int, int]) -> None:
    """把临时目录交给沙箱身份（子进程除这里之外没有可写位置）。"""
    try:
        os.chown(workdir, identity[0], identity[1])
        os.chmod(workdir, 0o700)
    except (AttributeError, OSError):
        pass


def _kill_tree(proc: subprocess.Popen | None) -> None:
    """杀掉子进程**整组**（`start_new_session` 之后子进程自成一个进程组）。"""
    if proc is None:
        return
    try:
        if os.name == "posix":
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        else:
            proc.kill()
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.wait(timeout=5)
    except (subprocess.TimeoutExpired, OSError):
        pass


def _probe(identity: tuple[int, int]) -> tuple[str, str]:
    """用一次性子进程验一遍完整隔离序列：过了才允许真的跑用户代码。

    返回 `(分级, 失败原因)`；只有子进程回执 `enforced` 才算「契约要求的保护项
    全部由内核强制」。
    """
    payload = json.dumps({"mode": "probe", "uid": identity[0], "gid": identity[1]}).encode()
    with tempfile.TemporaryDirectory(prefix="dfc-op-probe-", ignore_cleanup_errors=True) as workdir:
        _own_workdir(workdir, identity)
        try:
            done = subprocess.run(  # noqa: S603 - 参数固定，只跑本模块的脚本
                [sys.executable, "-I", "-S", "-c", _RUNNER],
                input=payload,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                cwd=workdir,
                env=_child_env(workdir),
                timeout=TIMEOUT_SECONDS,
                check=False,
                close_fds=True,
                start_new_session=True,
            )
        except (OSError, subprocess.SubprocessError):
            return "unavailable", "isolation_probe"
    ok, reason = _read_marker(done.stdout or b"")
    if ok and _read_level(done.stdout or b"") == "enforced":
        return "enforced", ""
    return "unavailable", reason or "isolation_probe"


def _windows_workdir(prefix: str) -> Any:
    """Windows 用的工作目录：建得起来就一定能往下走，清理失败也不影响结果。

    `tempfile.TemporaryDirectory` 的清理会把「删不掉」升级成异常（某些受限 ACL 的
    临时盘上 `scandir/chmod` 直接被拒），而清理失败不该把一个已经算出来的试算结果
    变成 500。所以这里自己 rmtree(ignore_errors=True)，最坏情况只是留下一个空目录。
    """
    import contextlib
    import shutil

    @contextlib.contextmanager
    def _scope() -> Any:
        path = tempfile.mkdtemp(prefix=prefix)
        try:
            yield path
        finally:
            shutil.rmtree(path, ignore_errors=True)

    return _scope()


def _probe_windows() -> tuple[str, str]:
    """Windows 自检：Job Object 建得起来、装得进去，且子进程真的挡住了联网与起子进程。

    结论只能是 `partial`：禁网靠屏蔽标准库入口（ctypes 可绕过）、不降权运行，
    资源限额不等于强隔离。审计 B14 说的就是不能拿这条探针冒充「已落实隔离」。
    """
    if os.name != "nt":  # pragma: no cover - 只有非 posix/非 nt 的怪平台会走到
        return "unavailable", "isolation_platform"
    with _windows_workdir("dfc-op-probe-") as workdir:
        job = _WindowsJob()
        try:
            if not job.create():
                return "unavailable", "isolation_limit"
            try:
                proc = subprocess.Popen(  # noqa: S603 - 参数固定，只跑本模块的脚本
                    [sys.executable, "-I", "-S", "-c", _WIN_RUNNER],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    cwd=workdir,
                    env=_child_env(workdir),
                    close_fds=True,
                    creationflags=_CREATE_NO_WINDOW,
                )
            except (OSError, ValueError):
                return "unavailable", "isolation_probe"
            if not job.assign(proc):
                _kill_tree_windows(proc, job)
                return "unavailable", "isolation_limit"
            try:
                out, _ = proc.communicate(
                    input=json.dumps({"mode": "probe"}).encode("utf-8"),
                    timeout=TIMEOUT_SECONDS,
                )
            except subprocess.TimeoutExpired:
                _kill_tree_windows(proc, job)
                return "unavailable", "isolation_probe"
        finally:
            job.close()
    ok, reason = _read_marker(out or b"")
    if ok and _read_level(out or b"") == "partial":
        return "partial", ""
    return "unavailable", reason or "isolation_probe"


def _availability() -> tuple[str, str]:
    """本机隔离分级（进程内缓存）：`(分级, 原因)`；分级见 `_LEVELS`。"""
    global _AVAILABILITY
    if _AVAILABILITY is not None:
        return _AVAILABILITY
    with _AVAILABILITY_LOCK:
        if _AVAILABILITY is not None:
            return _AVAILABILITY
        if os.name == "nt":
            # Windows：没有 rlimit/netns/setuid，用 Job Object 那条路自检（见 `_probe_windows`）；
            # 结论最高只能是 `partial`，因为禁网与降权在这里做不到内核强制。
            _AVAILABILITY = _probe_windows()
        elif os.name != "posix":
            _AVAILABILITY = ("unavailable", "isolation_platform")
        else:
            identity = _identity()
            if identity is None:
                _AVAILABILITY = ("unavailable", "isolation_identity")
            else:
                _AVAILABILITY = _probe(identity)
        return _AVAILABILITY


def isolation_level() -> str:
    """本机隔离分级：`enforced` / `partial` / `unavailable`（见 `_LEVELS`）。"""
    return _availability()[0]


def _partial_allowed() -> bool:
    """部署方是否显式放行了「只有尽力而为隔离」的环境（审计 B14 的可审计开关）。"""
    return (os.environ.get(PARTIAL_ENV) or "").strip().lower() in {"1", "true", "yes", "on"}


def _production() -> bool:
    """当前是否生产口径（`DFC_ENV` 闭集，未声明按 production；非法值也按生产处理）。"""
    try:
        return not config.is_dev_or_test()
    except config.ConfigError:
        return True


def trusted_isolation() -> bool:
    """可信隔离门禁：只有 `enforced`（契约要求的隔离真的落实）才算可信。

    生产执行必须过这道门；`partial` 永远不是可信隔离，不论有没有开关。
    """
    return _availability()[0] == "enforced"


def sandbox_available() -> bool:
    """契约 §9.3.1 的入口闸门：`False` 时试算/发布必须拒绝。

    只有 `enforced` 才算「契约要求的隔离真的落实了」。`partial`（Windows 上的
    Job Object + 尽力屏蔽）默认拒绝；`DFC_OP_SANDBOX_ALLOW_PARTIAL=1` 这个诊断开关
    **只在 dev/test 生效**——生产口径里它不能把闸门打开（§5.3 第 7 行：生产仅受信、
    完整隔离可执行；partial 开关不得绕过生产 fail-closed）。
    """
    level = _availability()[0]
    if level == "enforced":
        return True
    if level != "partial" or not _partial_allowed():
        return False
    return not _production()


def engine_runnable() -> bool:
    """引擎能不能跑（`partial` 也算能跑，只是降级）；与入口闸门分开表达。"""
    return _availability()[0] != "unavailable"


def unavailable_detail() -> str:
    """隔离不达契约要求时的客户可见说明（可用时给空串）。"""
    level, reason = _availability()
    if level == "enforced":
        return ""
    if level == "partial":
        if not _partial_allowed():
            return _REASONS["isolation_partial"]
        if _production():
            return _REASONS["isolation_partial_production"]
        return ""
    return _REASONS.get(reason, _REASONS["isolation_unavailable"])


def reset_availability_cache() -> None:
    """丢掉自检缓存（运维排查或改了隔离配置后重算用）。"""
    global _AVAILABILITY
    with _AVAILABILITY_LOCK:
        _AVAILABILITY = None


# ---------------------------------------------------------------------------
# 试算
# ---------------------------------------------------------------------------
def run_operator(
    code_path: Path,
    *,
    form: str,
    sample_rows: list[dict[str, Any]],
    params: dict[str, Any],
    target_field: str | None = None,
) -> ExecResult:
    """起独立受限子进程跑一遍算子；任何失败都只返回 `ok=False` + 机器原因。"""
    started = time.perf_counter()
    level, reason = _availability()
    if level == "unavailable":
        # fail-closed：隔离落实不了就一行用户代码都不执行（也不建临时目录）
        return ExecResult(ok=False, reason=reason or "isolation_unavailable", ms=_ms(started))
    if os.name == "nt":
        # Windows 没有 rlimit/netns/setuid：改走 Job Object 那条路（见 `_run_windows`）
        return _run_windows(
            code_path,
            form=form,
            sample_rows=sample_rows,
            params=params,
            target_field=target_field,
            started=started,
        )
    if not is_inside_data_dir(code_path):
        return ExecResult(ok=False, reason="import_error", ms=_ms(started))
    identity = _identity()
    if identity is None:  # 自检通过后配置被撤掉，仍然拒绝
        return ExecResult(ok=False, reason="isolation_identity", ms=_ms(started))
    try:
        source = Path(code_path).read_bytes()
    except OSError:
        return ExecResult(ok=False, reason="import_error", ms=_ms(started))

    payload = json.dumps(
        {
            "mode": "run",
            "uid": identity[0],
            "gid": identity[1],
            "code_path": "operator.py",
            "form": form,
            "params": params,
            "sample_rows": sample_rows,
            "target_field": target_field,
        },
        ensure_ascii=False,
        default=str,
    ).encode("utf-8")
    if len(payload) > MAX_PAYLOAD_BYTES:
        return ExecResult(ok=False, reason="payload_too_large", ms=_ms(started))

    if not _SEMAPHORE.acquire(blocking=False):
        return ExecResult(ok=False, reason="busy", ms=_ms(started))
    try:
        # `ignore_cleanup_errors=True`：子进程刚退出时可能仍持有临时目录里的句柄，
        # 清理失败不应把一次成功/失败判定变成异常。
        with tempfile.TemporaryDirectory(prefix="dfc-op-", ignore_cleanup_errors=True) as workdir:
            _own_workdir(workdir, identity)
            try:
                target = Path(workdir) / "operator.py"
                target.write_bytes(source)
                os.chmod(target, 0o444)
            except OSError:
                return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
            with tempfile.TemporaryFile() as sink:
                proc: subprocess.Popen | None = None
                try:
                    proc = subprocess.Popen(  # noqa: S603 - 参数固定，用户代码只在子进程里
                        [sys.executable, "-I", "-S", "-c", _RUNNER],
                        stdin=subprocess.PIPE,
                        stdout=sink,
                        stderr=subprocess.DEVNULL,
                        cwd=workdir,
                        env=_child_env(workdir),
                        close_fds=True,
                        start_new_session=True,
                    )
                    proc.communicate(input=payload, timeout=TIMEOUT_SECONDS)
                except subprocess.TimeoutExpired:
                    _kill_tree(proc)
                    return ExecResult(ok=False, reason="timeout", ms=_ms(started))
                except (OSError, ValueError):
                    _kill_tree(proc)
                    return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
                size = sink.seek(0, os.SEEK_END)
                if size > MAX_OUTPUT_BYTES:
                    return ExecResult(ok=False, reason="output_too_large", ms=_ms(started))
                sink.seek(0)
                raw = sink.read()
    finally:
        _SEMAPHORE.release()

    isolated, failure = _read_marker(raw)
    if isolated is None:
        # 子进程在自检之前就死了（例如被限额杀掉），没有回执可读
        return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
    if not isolated:
        return ExecResult(ok=False, reason=failure or "isolation_unavailable", ms=_ms(started))
    body = raw.partition(b"\n")[2]
    try:
        reply = json.loads(body.decode("utf-8", "replace") or "{}")
    except ValueError:
        return ExecResult(ok=False, reason="bad_output", ms=_ms(started))
    if not isinstance(reply, dict):
        return ExecResult(ok=False, reason="bad_output", ms=_ms(started))
    if not reply.get("ok"):
        return ExecResult(ok=False, reason=str(reply.get("reason") or "exec_error"), ms=_ms(started))
    return ExecResult(ok=True, out=reply.get("out"), ms=_ms(started))


def _run_windows(
    code_path: Path,
    *,
    form: str,
    sample_rows: list[dict[str, Any]],
    params: dict[str, Any],
    target_field: str | None,
    started: float,
) -> ExecResult:
    """Windows 路径：Job Object 限额 + 父进程墙钟超时 + 输出边读边计数（字节与行数）。

    与 posix 路径共用父进程侧的闸门（`is_inside_data_dir` / `MAX_PAYLOAD_BYTES` /
    `_SEMAPHORE` / 临时目录 / 只读代码副本 / 协议解析），差别只在「怎么把限额压到子进程」。
    """
    if not is_inside_data_dir(code_path):
        return ExecResult(ok=False, reason="import_error", ms=_ms(started))
    try:
        source = Path(code_path).read_bytes()
    except OSError:
        return ExecResult(ok=False, reason="import_error", ms=_ms(started))

    payload = json.dumps(
        {
            "mode": "run",
            "platform": "windows",
            "code_path": "operator.py",
            "form": form,
            "params": params,
            "sample_rows": sample_rows,
            "target_field": target_field,
        },
        ensure_ascii=False,
        default=str,
    ).encode("utf-8")
    if len(payload) > MAX_PAYLOAD_BYTES:
        return ExecResult(ok=False, reason="payload_too_large", ms=_ms(started))

    if not _SEMAPHORE.acquire(blocking=False):
        return ExecResult(ok=False, reason="busy", ms=_ms(started))
    try:
        with _windows_workdir("dfc-op-") as workdir:
            try:
                target = Path(workdir) / "operator.py"
                target.write_bytes(source)
                os.chmod(target, 0o444)
            except OSError:
                return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
            job = _WindowsJob()
            if not job.create():
                # 限额压不下去就不跑用户代码（fail-closed）
                return ExecResult(ok=False, reason="isolation_limit", ms=_ms(started))
            try:
                return _pipe_through_runner(workdir, payload, job, started)
            finally:
                job.close()
    finally:
        _SEMAPHORE.release()


def _pipe_through_runner(
    workdir: str,
    payload: bytes,
    job: _WindowsJob,
    started: float,
) -> ExecResult:
    """起子进程、立刻装进 Job，然后一边喂 stdin 一边带计数地读 stdout。"""
    try:
        proc = subprocess.Popen(  # noqa: S603 - 参数固定，用户代码只在子进程里
            [sys.executable, "-I", "-S", "-c", _WIN_RUNNER],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd=workdir,
            env=_child_env(workdir),
            close_fds=True,
            creationflags=_CREATE_NO_WINDOW,
        )
    except (OSError, ValueError):
        return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
    if not job.assign(proc):
        # 装不进 Job 就没有内存/CPU/进程数限额，宁可失败也不裸跑
        _kill_tree_windows(proc, job)
        return ExecResult(ok=False, reason="isolation_limit", ms=_ms(started))

    state = {"overflow": "", "watchdog": False}
    buffer = bytearray()

    def _reader() -> None:
        while True:
            try:
                chunk = proc.stdout.read(8192)  # type: ignore[union-attr]
            except (OSError, ValueError):  # pragma: no cover - 管道被我们关掉
                return
            if not chunk:
                return
            buffer.extend(chunk)
            if not state["overflow"]:
                if len(buffer) > MAX_OUTPUT_BYTES or buffer.count(b"\n") > MAX_OUTPUT_LINES:
                    # 契约要求「边读边计数、超限即杀」：计数一过线就从这里掐掉整棵树，
                    # 不等主线程的 wait 返回（否则一个 print 循环会一直往管道里灌）。
                    state["overflow"] = "output_too_large"
                    _kill_tree_windows(proc, job)
                    return

    def _writer() -> None:
        try:
            proc.stdin.write(payload)  # type: ignore[union-attr]
            proc.stdin.flush()  # type: ignore[union-attr]
            proc.stdin.close()  # type: ignore[union-attr]
        except (OSError, ValueError):  # pragma: no cover - 子进程提前死了
            pass

    reader = threading.Thread(target=_reader, name="dfc-op-read", daemon=True)
    writer = threading.Thread(target=_writer, name="dfc-op-write", daemon=True)
    reader.start()
    writer.start()

    def _watchdog_fire() -> None:
        """墙钟兜底的第二条腿：`wait(timeout=)` 万一没按时收口，也从外面整树杀掉。"""
        state["watchdog"] = True
        _kill_tree_windows(proc, job)

    # 契约要求「子进程 timeout= + 外层 threading.Timer 强杀」双重保证。
    # 主线程的 `wait(timeout=TIMEOUT_SECONDS)` 是第一条腿；这个 Timer 晚半秒兜底。
    watchdog = threading.Timer(TIMEOUT_SECONDS + 0.5, _watchdog_fire)
    watchdog.daemon = True
    watchdog.start()
    timed_out = False
    try:
        proc.wait(timeout=TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        timed_out = True
    finally:
        watchdog.cancel()
    if timed_out or state["overflow"] or state["watchdog"]:
        # `wait` 的墙钟超时之外还有 Job 的 CPU 时间上限兜底，这里只是主控
        _kill_tree_windows(proc, job)
    reader.join(timeout=5)
    writer.join(timeout=5)
    try:
        proc.wait(timeout=5)
    except (subprocess.TimeoutExpired, OSError):  # pragma: no cover
        _kill_tree_windows(proc, job)
    for stream in (proc.stdin, proc.stdout):
        try:
            if stream is not None:
                stream.close()
        except (OSError, ValueError):  # pragma: no cover
            pass

    if timed_out or state["watchdog"]:
        return ExecResult(ok=False, reason="timeout", ms=_ms(started))
    if state["overflow"]:
        return ExecResult(ok=False, reason=state["overflow"], ms=_ms(started))
    raw = bytes(buffer)
    isolated, failure = _read_marker(raw)
    if isolated is None:
        # 子进程在自检之前就死了（例如刚好撞上内存上限），没有回执可读
        return ExecResult(ok=False, reason="exec_error", ms=_ms(started))
    if not isolated:
        return ExecResult(ok=False, reason=failure or "isolation_unavailable", ms=_ms(started))
    body = raw.partition(b"\n")[2]
    try:
        reply = json.loads(body.decode("utf-8", "replace") or "{}")
    except ValueError:
        return ExecResult(ok=False, reason="bad_output", ms=_ms(started))
    if not isinstance(reply, dict):
        return ExecResult(ok=False, reason="bad_output", ms=_ms(started))
    if not reply.get("ok"):
        return ExecResult(ok=False, reason=str(reply.get("reason") or "exec_error"), ms=_ms(started))
    return ExecResult(ok=True, out=reply.get("out"), ms=_ms(started))


def _ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)