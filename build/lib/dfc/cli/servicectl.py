#!/usr/bin/env python3
"""节点本机固定维护工具（`dfc-servicectl`）。

平台侧执行器（`dfc/services/node/executor.py`）只拼**闭集命令**：Linux 侧
``/opt/dfc/bin/dfc-servicectl <verb>``，Windows 侧 ``C:\\Program Files\\DFC\\dfc-servicectl.exe <verb>``，
verb 取自 `STEP_VERB` 的九条固定子命令；需要指定安装目录时，在动词之后附一个
``--install-dir <绝对目录>``。本模块就是被调用的那个工具本体：它只认这九条，
不解析 shell、不接任意命令、不联网。

固定动词（唯一来源 = `executor.STEP_VERB` 的九条，多一个都不认）::

    status --json
    artifact verify
    install
    stop
    autostart disable
    stop nats
    stop worker
    stop report
    uninstall --keep-data

本版已取消 ``upgrade``：产品操作集合只有 install / stop / uninstall（另有 drain /
resume 由节点生命周期面处理，不落在本工具里）；不存在独立升级动作，也不做运行中替换。

安装目录参数位
==============
节点登记里冻结了本次安装的目录，平台侧需要把这个值传下来，否则安装只能落在默认根目录。
因此固定命令允许一个目录参数位::

    <工具路径> <固定动词> --install-dir <绝对目录>

``--install-dir`` 与 ``--root`` 是同一个参数的两个写法：平台侧用前者，后者留给人工与既有
脚本；环境变量 ``DFC_SERVICECTL_ROOT`` 仍可覆盖默认根。优先级为
``--install-dir``/``--root`` > ``DFC_SERVICECTL_ROOT`` > 平台默认根。它只接受目录值，
不接受命令、脚本或任意词元；动词之外的词元仍一律拒绝（退出码 2），闭集匹配仍是逐字比较。

退出码：0 成功、2 用法/未列动词、3 未安装、4 制品校验失败、5 执行失败或无法确认。

本机布局（默认根目录 Linux ``/opt/dfc/node``、Windows ``C:\\Program Files\\DFC\\node``）::

    <root>/bin      程序（nats-server 由本工具落位；worker/report 由节点侧源码包落位）
    <root>/conf     nats.conf、dfc-report.env（模板不写秘密）
    <root>/data     受保护数据（JetStream store_dir，卸载永不删除）
    <root>/services 服务定义（Linux systemd unit / Windows WinSW xml，本工具只写不注册）
    <root>/run      <component>.lock 运行锁（判活的唯一依据）
    <root>/logs     服务日志目录
    <root>/ownership.json  非秘密安装归属记录（无口令、无令牌）

诚实边界（本模块刻意坚持 fail-closed，不假装成功）：

- ``install`` 默认**不启动、不注册**任何服务。它只落程序、配置、服务定义与归属记录，
  方便真机与平台重复执行。
- 组件是否在运行**只看** ``<root>/run/<component>.lock`` 的独占锁：能拿到锁即未运行。
  端口可达、``*.pid`` 文件存在、进程名匹配都不作为运行证明。锁文件里的首行进程号只当
  「提示」，不是权威身份；拿不到就无法安全发送停止信号，按退出码 5 报「无法确认」。
- Windows 上的停止语义是 ``TerminateProcess``（Python 的 ``os.kill`` 只有这一条路），
  **不是优雅退出**；Linux 上是 SIGTERM。
- ``install`` 与 ``uninstall --keep-data`` 不会自己先停组件：组件仍在运行时直接拒绝
  （退出码 5），由调用方按「先 stop 再安装/卸载」的固定顺序来做。
- ``uninstall --keep-data`` 只删首次安装登记过的程序与服务定义，逐项限定在安装目录内；
  不递归删目录，conf/ 与 data/ 永远保留。
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Callable, Iterable, Sequence

# --------------------------------------------------------------------------- #
# 常量：工具身份、动词闭集、退出码、布局
# --------------------------------------------------------------------------- #

TOOL_NAME = "dfc-servicectl"

#: 随附的 NATS 版本（与 `deploy/nats/SHA256SUMS` 里可安装制品一致）
NATS_VERSION = "2.12.14"

#: 退出码（与任务约定一致）
EXIT_OK = 0
EXIT_USAGE = 2
EXIT_NOT_INSTALLED = 3
EXIT_ARTIFACT = 4
EXIT_FAILED = 5

#: **平台侧固定动词闭集**（逐条等于 `executor.STEP_VERB` 的取值，本版已去掉 upgrade）
PLATFORM_VERBS: tuple[str, ...] = (
    "status --json",
    "artifact verify",
    "install",
    "stop",
    "autostart disable",
    "stop nats",
    "stop worker",
    "stop report",
    "uninstall --keep-data",
)

_PLATFORM_VERB_SET = frozenset(PLATFORM_VERBS)

#: 受管组件（顺序无关；停机的固定顺序见 `STOP_ORDER`）
COMPONENTS: tuple[str, ...] = ("nats", "worker", "report")

#: 源包里随包下发的组件入口 → 落位后的可执行入口。
#: 依据 `接口契约.md:1767`「源包包含 NATS、`dfc_worker.py`、`dfc_report.py` 及 OS 生命周期入口」。
BUNDLE_SOURCES = {"worker": "dfc_worker.py", "report": "dfc_report.py"}

#: 随包下发的脚本本体落在 `<root>/py/`；`<root>/bin/` 只放可执行入口（启动器）。
PY_DIR = "py"

#: 中转目录里存源包**原包**的子目录名（与 `executor.SOURCE_BUNDLE_DIR`、`bootstrap` 的
#: `deploy/node-source/<os>-<arch>/` 布局同名）：`conf/` 这类非摊平内容从它里面取。
SOURCE_BUNDLE_DIR = "node-source"

#: 停机顺序（架构 §7.3.1：NATS → worker → report）
STOP_ORDER: tuple[str, ...] = ("nats", "worker", "report")

#: `stop` 的等待上限（秒）；环境变量仅供真机调参
DEFAULT_STOP_TIMEOUT = 30.0

#: 单条系统命令的超时（秒）
DEFAULT_COMMAND_TIMEOUT = 20.0

#: 可安装制品后缀（`artifact verify` 校验 dist 里这些文件的摘要）
ARTIFACT_SUFFIXES = (".tar.gz", ".zip", ".deb", ".rpm")

#: 视为受保护、任何动词都不删除的目录（相对根目录）
PROTECTED_CONTENTS: tuple[str, ...] = ("conf", "data")

#: 服务定义文件名（按 OS）
SERVICE_FILES = {
    "linux": ("dfc-nats.service", "dfc-worker.service", "dfc-report.service"),
    "windows": ("dfc-nats.xml", "dfc-worker.xml", "dfc-report.xml"),
}

#: 服务名（systemd unit / WinSW id）
SERVICE_NAMES = {"nats": "dfc-nats", "worker": "dfc-worker", "report": "dfc-report"}


def _package_version() -> str:
    """本工具版本：取已安装发行元数据，取不到退回 ``dev``（不编造版本号）。"""
    try:
        from importlib.metadata import version

        return version("dfc")
    except Exception:  # noqa: BLE001 - 元数据缺失不影响本机维护
        return "dev"


TOOL_VERSION = _package_version()


class Failure(Exception):
    """带退出码的失败（调用方只打印 message，不打印堆栈）。"""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class UsageError(Exception):
    """用法错误（exit 2）：动词不在闭集、参数多余等。"""


class HelpRequested(Exception):
    """请求帮助（exit 0）。"""


# --------------------------------------------------------------------------- #
# 平台与根目录
# --------------------------------------------------------------------------- #


def platform_os() -> str:
    """当前 OS 口径：``linux`` / ``windows``（其它平台也归到 linux 侧的 POSIX 语义）。"""
    return "windows" if sys.platform.startswith("win") else "linux"


_ARCH_ALIASES = {
    "x86_64": "amd64",
    "amd64": "amd64",
    "x64": "amd64",
    "aarch64": "arm64",
    "arm64": "arm64",
    "i386": "386",
    "i686": "386",
    "x86": "386",
    "armv7l": "arm7",
    "armv6l": "arm6",
    "armv5l": "arm6",
    "loongarch64": "loong64",
    "loong64": "loong64",
    "riscv64": "riscv64",
    "ppc64le": "ppc64le",
    "s390x": "s390x",
    "mips64": "mips64le",
}


def platform_arch() -> str:
    """把 `platform.machine()` 归一到制品命名里的架构（不认识的按原样返回）。"""
    machine = (platform.machine() or "").strip().lower()
    return _ARCH_ALIASES.get(machine, machine or "unknown")


def default_root(os_name: str | None = None) -> Path:
    """平台默认安装根目录（与执行器固定工具路径同属一套产品布局）。"""
    if (os_name or platform_os()) == "windows":
        return Path(r"C:\Program Files\DFC\node")
    return Path("/opt/dfc/node")


def resolve_root(explicit: str | None) -> Path:
    """安装根目录：``--install-dir``/``--root`` > ``DFC_SERVICECTL_ROOT`` > 平台默认。

    两个参数写法等价（D-143）：平台侧把登记的安装目录用 ``--install-dir`` 传下来，
    人工与既有脚本仍可用 ``--root``。参数只决定「对哪个目录操作」，不扩大动词闭集，
    也不引入任意命令或脚本。
    """
    if explicit:
        return Path(explicit).expanduser().absolute()
    from_env = (os.environ.get("DFC_SERVICECTL_ROOT") or "").strip()
    if from_env:
        return Path(from_env).expanduser().absolute()
    return default_root()


#: 安装根是怎么定下来的（`build_config` 填；`Config` 默认值＝「调用方已给出根」）。
ROOT_SOURCE_ARGUMENT = "argument"
ROOT_SOURCE_ENV = "env"
ROOT_SOURCE_DEFAULT = "default"

#: `status` 找不到安装目录时的原因码：**不静默**把「没找到线索」报成「没装」。
REASON_NO_INSTALL_DIR_HINT = "no_install_dir_hint"
REASON_INSTALL_DIR_MISMATCH = "install_dir_mismatch"
#: 执行器投送的 `<root>/node-id` 存在但内容不像节点 id：不采用，也不静默当没有。
REASON_INVALID_NODE_ID_FILE = "invalid_node_id_file"

#: 安装归属记录的节点 id 是从哪来的（写进 ownership.json，便于真机诊断）。
#:
#: 顺序固定：执行器进程环境 `DFC_NODE_ID` → 执行器投送的 `<root>/node-id` → 记录里既有值。
#: 为什么需要文件这一环：`asyncssh` 的 `env=` 到不到目标进程取决于目标机 sshd 的
#: `AcceptEnv`（默认只有 `LANG LC_*`），环境变量在多数发行版上会被静默丢弃，靠不住。
NODE_ID_SOURCE_ENV = "env"
NODE_ID_SOURCE_FILE = "file"
NODE_ID_SOURCE_EXISTING = "existing"
NODE_ID_SOURCE_NONE = "none"

#: 执行器投送的归属提示文件名（非秘密，权限 0644）。
NODE_ID_FILE_NAME = "node-id"


def _install_hint_candidates() -> list[Path]:
    """`status` 没有任何显式线索时，按顺序去这些位置找 `ownership.json`。

    顺序固定、来源只有本机事实，不接受任何外部输入：

    1. 本工具自己所在的那套布局（`<root>/bin/dfc-servicectl` → `<root>`）；
    2. 当前工作目录（人工在安装目录里直接调工具时命中的就是它）；
    3. 平台默认根（`/opt/dfc/node`、`C:\\Program Files\\DFC\\node`）。
    """
    roots: list[Path] = []
    script = (sys.argv[0] or "").strip() if sys.argv else ""
    if script:
        with contextlib.suppress(OSError, RuntimeError):
            resolved = Path(script).resolve()
            parent = resolved.parent
            roots.append(parent.parent if parent.name == "bin" else parent)
    with contextlib.suppress(OSError, RuntimeError):
        roots.append(Path.cwd())
    roots.append(default_root())
    seen: set[str] = set()
    unique: list[Path] = []
    for item in roots:
        key = os.path.normcase(os.path.abspath(str(item)))
        if key in seen:
            continue
        seen.add(key)
        unique.append(item)
    return unique


def resolve_status_root(cfg: Config) -> tuple[Path, str | None]:
    """`status` 该看哪个安装目录：显式根 > 安装记录登记的 `install_dir` > 默认根。

    只用于 `status`：`install` / `uninstall` / `stop` / `artifact verify` 的根仍由
    `resolve_root` 决定（参数 > `DFC_SERVICECTL_ROOT` > 默认根），不在这里兜底 ——
    否则「查状态」会顺手把写操作挪到别的目录去。

    返回 `(根目录, 原因码)`；原因码为 `None` 表示根是确定得来的。找不到任何线索时
    返回默认根 + `no_install_dir_hint`，由调用方如实报「未安装」并说明原因。
    """
    if cfg.root_source != ROOT_SOURCE_DEFAULT:
        return cfg.root, None
    for candidate in _install_hint_candidates():
        try:
            record = load_ownership(candidate)
        except Failure:
            continue
        if record is None:
            continue
        declared = record.get("install_dir")
        if isinstance(declared, str) and declared.strip():
            return Path(declared).expanduser().absolute(), None
        return candidate, None
    return default_root(cfg.os_name), REASON_NO_INSTALL_DIR_HINT


def _same_dir(left: Any, right: Path) -> bool:
    """目录比较（Windows 大小写/驱动器盘符不敏感）。"""
    if not isinstance(left, str) or not left.strip():
        return False
    return os.path.normcase(os.path.abspath(left)) == os.path.normcase(os.path.abspath(str(right)))


def _svc_path(root: str, os_name: str, *parts: str) -> str:
    """按目标平台拼路径字符串（Linux 用正斜杠，Windows 用反斜杠，与宿主无关）。"""
    if os_name == "windows":
        return str(PureWindowsPath(root, *parts))
    return str(PurePosixPath(str(root).replace("\\", "/"), *parts))


def _program_name(component: str, os_name: str) -> str:
    base = {"nats": "nats-server", "worker": "dfc-worker", "report": "dfc-report"}[component]
    return f"{base}.exe" if os_name == "windows" else base


def _utcnow() -> str:
    return (
        datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    )


@dataclass(frozen=True)
class Config:
    """一次调用的运行配置（根目录、平台口径、制品目录、停止超时）。

    ``root_source`` 记录根是怎么定下来的（`argument`/`env`/`default`）：只有 `default`
    才允许 `status` 用安装记录去兜底，直接构造 `Config(root=…)` 的调用方语义不变。
    """

    root: Path
    os_name: str
    arch: str
    artifact_dir: Path | None = None
    stop_timeout: float = DEFAULT_STOP_TIMEOUT
    root_source: str = ROOT_SOURCE_ARGUMENT


def build_config(*, root: str | None, artifact_dir: str | None) -> Config:
    os_name = platform_os()
    timeout = DEFAULT_STOP_TIMEOUT
    raw = (os.environ.get("DFC_SERVICECTL_STOP_TIMEOUT") or "").strip()
    if raw:
        try:
            timeout = float(raw)
        except ValueError:
            raise Failure(EXIT_USAGE, "环境变量 DFC_SERVICECTL_STOP_TIMEOUT 不是有效的秒数") from None
    if (root or "").strip():
        source = ROOT_SOURCE_ARGUMENT
    elif (os.environ.get("DFC_SERVICECTL_ROOT") or "").strip():
        source = ROOT_SOURCE_ENV
    else:
        source = ROOT_SOURCE_DEFAULT
    return Config(
        root=resolve_root(root),
        os_name=os_name,
        arch=platform_arch(),
        artifact_dir=Path(artifact_dir).expanduser().absolute() if artifact_dir else None,
        stop_timeout=max(1.0, min(timeout, 600.0)),
        root_source=source,
    )


# --------------------------------------------------------------------------- #
# 运行锁：判活的唯一依据
# --------------------------------------------------------------------------- #


class ExclusiveLock:
    """``<root>/run/<component>.lock`` 上的独占锁。拿到即「组件未运行」。"""

    def __init__(self, path: Path, handle: Any, kind: str) -> None:
        self.path = path
        self._handle = handle
        self._kind = kind
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        if self._kind == "win":
            import ctypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.CloseHandle(self._handle)
            return

        import fcntl

        try:
            fcntl.flock(self._handle, fcntl.LOCK_UN)
        finally:
            os.close(self._handle)


def _win_open_for_write(path: Path) -> int | None:
    """Windows：以「允许读者、不许第二个写者」的方式打开，拿不到即返回 None。"""
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create_file = kernel32.CreateFileW
    create_file.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    ]
    create_file.restype = wintypes.HANDLE

    generic_read = 0x80000000
    generic_write = 0x40000000
    share_read = 0x00000001
    open_always = 4
    file_attribute_normal = 0x80

    handle = create_file(
        str(path),
        generic_read | generic_write,
        share_read,
        None,
        open_always,
        file_attribute_normal,
        None,
    )
    invalid = wintypes.HANDLE(-1).value
    if handle in (None, invalid):
        error = ctypes.get_last_error()
        if error in (32, 33):  # 共享冲突 / 锁冲突：已有写者
            return None
        raise OSError(error, f"无法打开运行锁文件：{path}")
    return int(handle)


def acquire_lock(path: Path) -> ExclusiveLock | None:
    """尝试拿独占锁；被别的进程占着返回 None。仅供本模块内部与测试使用。"""
    path = Path(path)
    if os.name == "nt":
        handle = _win_open_for_write(path)
        return None if handle is None else ExclusiveLock(path, handle, "win")

    import fcntl

    fd = os.open(str(path), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return ExclusiveLock(path, fd, "posix")


_PID_LINE = re.compile(r"^[0-9]{1,10}$")


def _read_lock_pid(path: Path) -> int | None:
    """从锁文件首行读进程号，只当提示用（读不到就是读不到，不猜）。"""
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            first = handle.readline().strip()
    except OSError:
        return None
    if not _PID_LINE.match(first):
        return None
    pid = int(first)
    return pid if pid > 0 else None


#: 监管进程持有的**节点级**运行锁文件名。`deploy/node-source/<os>-<arch>/start.sh` 里
#: `exec 9>"$RUN_DIR/node.lock"` + `flock -n 9` 后由监管进程全寿命持有、退出即释放，
#: 是当前部署里真正满足「全寿命 OS 独占锁」的那一把（架构 §7.3.1.1）。
SUPERVISOR_LOCK_NAME = "node.lock"


@dataclass(frozen=True)
class SupervisorState:
    """监管进程的活锁状态：`held` 是 **flock 竞争**出来的结果，不是「文件存在」。"""

    lock: str
    held: bool
    pid: int | None
    lock_path: str


def probe_supervisor(root: Path) -> SupervisorState:
    """只读探测监管进程：`<root>/run/node.lock` 是否正被某个进程独占持有。

    拿不到锁 ⇒ 有进程持着它（`held=True`），再从锁文件首行读进程号当提示；能拿到锁
    说明没人持有，立刻释放并按「未运行」报。所以「锁文件存在但没人持有」不会被误报成
    运行中，也不会出现「文件在就算在跑」。
    """
    lock_path = Path(root) / "run" / SUPERVISOR_LOCK_NAME
    held = False
    pid: int | None = None
    if lock_path.is_file():
        try:
            lock = acquire_lock(lock_path)
        except OSError as err:
            raise Failure(EXIT_FAILED, f"无法访问监管锁文件 {lock_path}：{err}") from None
        if lock is None:
            held = True
            pid = _read_lock_pid(lock_path)
        else:
            lock.release()
    return SupervisorState(
        lock=SUPERVISOR_LOCK_NAME, held=held, pid=pid, lock_path=str(lock_path)
    )


@dataclass(frozen=True)
class ComponentState:
    component: str
    program_present: bool
    lock_held: bool
    pid: int | None
    lock_path: str


def probe_component(root: Path, component: str, os_name: str) -> ComponentState:
    """只读探测：程序在不在、运行锁是否被占、锁里有没有进程号提示。"""
    program = Path(root) / "bin" / _program_name(component, os_name)
    lock_path = Path(root) / "run" / f"{component}.lock"
    held = False
    pid: int | None = None
    if lock_path.is_file():
        try:
            lock = acquire_lock(lock_path)
        except OSError as err:
            raise Failure(EXIT_FAILED, f"无法访问运行锁文件 {lock_path}：{err}") from None
        if lock is None:
            held = True
            pid = _read_lock_pid(lock_path)
        else:
            lock.release()
    return ComponentState(
        component=component,
        program_present=program.is_file(),
        lock_held=held,
        pid=pid,
        lock_path=str(lock_path),
    )


def _default_terminate(pid: int) -> None:
    """向运行锁里登记的进程发停止信号。

    POSIX 是 SIGTERM（优雅退出）；Windows 的 ``os.kill`` 只有 ``TerminateProcess``，
    属强制结束，已在 README 与回报里标注。绝不向自身或系统关键进程号发信号。
    """
    if pid <= 1:
        raise Failure(EXIT_FAILED, f"运行锁记录的进程号 {pid} 不在可停止范围内，拒绝发送停止信号")
    if pid == os.getpid():
        raise Failure(EXIT_FAILED, "运行锁记录的进程号就是本工具自己，拒绝发送停止信号")
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return  # 已经退出，交给等待循环核验
    except PermissionError:
        raise Failure(EXIT_FAILED, f"没有权限向进程 {pid} 发送停止信号（请用安装时的账号或管理员执行）") from None
    except OSError as err:
        raise Failure(EXIT_FAILED, f"向进程 {pid} 发送停止信号失败：{err}") from None


def stop_component(
    root: Path,
    component: str,
    *,
    os_name: str,
    timeout: float,
    terminator: Callable[[int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.monotonic,
) -> str:
    """停止单个组件；返回 ``stopped`` / ``not_running``，无法确认时抛 `Failure(5)`。

    判活只认运行锁。锁被占但没有进程号提示时**不猜**，直接按「无法确认」失败——
    宁可让平台记 unknown，也不向一个来路不明的进程号发信号。
    """
    state = probe_component(root, component, os_name)
    if not state.lock_held:
        supervisor = probe_supervisor(root)
        if supervisor.held:
            raise Failure(
                EXIT_FAILED,
                f"本机有监管进程持有 {supervisor.lock}"
                f"（进程号 {supervisor.pid or '未知'}），{component} 由它拉起："
                "单独停一个组件会把它从监管下拉走，所以没有发送任何停止信号；"
                "请先停监管进程（或在监管侧排空）再操作",
            )
        return "not_running"
    if state.pid is None:
        raise Failure(
            EXIT_FAILED,
            f"{component} 的运行锁被占用，但锁文件里没有可核实的进程号（{state.lock_path}）；"
            "无法确认该停谁，未发送任何停止信号",
        )

    (terminator or _default_terminate)(state.pid)
    deadline = now() + max(0.0, float(timeout))
    while True:
        if not probe_component(root, component, os_name).lock_held:
            return "stopped"
        if now() >= deadline:
            raise Failure(
                EXIT_FAILED,
                f"已向 {component} 发送停止信号，但 {timeout:g} 秒内无法确认已退出；"
                "请检查该进程是否还在，确认后再执行一次",
            )
        sleep(0.25)


def stop_components(
    cfg: Config,
    components: Sequence[str],
    *,
    terminator: Callable[[int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.monotonic,
) -> dict[str, str]:
    """按给定顺序停组件（调用方给 `STOP_ORDER` 即满足架构的固定顺序）。"""
    results: dict[str, str] = {}
    for component in components:
        try:
            results[component] = stop_component(
                cfg.root,
                component,
                os_name=cfg.os_name,
                timeout=cfg.stop_timeout,
                terminator=terminator,
                sleep=sleep,
                now=now,
            )
        except Failure as exc:
            done = "、".join(name for name in components if name in results)
            if done:
                exc.message = f"{exc.message}（本次已停止：{done}）"
            raise
    return results


# --------------------------------------------------------------------------- #
# 制品校验
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ArtifactCheck:
    """一次成功的制品校验结果（install 直接复用，不重复摘要）。"""

    dist_dir: Path
    nats_root: Path
    asset: Path
    asset_name: str
    digest: str
    version: str
    platform_os: str
    platform_arch: str
    checked: tuple[str, ...]


_SUM_LINE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")
_ASSET_VERSION = re.compile(r"nats-server-v(\d+(?:\.\d+)+)-")


def expected_asset(os_name: str, arch: str) -> str:
    """该平台应安装的制品文件名（与 `deploy/nats/SHA256SUMS` 同命名）。"""
    if os_name == "windows":
        return f"nats-server-v{NATS_VERSION}-windows-{arch}.zip"
    return f"nats-server-v{NATS_VERSION}-linux-{arch}.tar.gz"


def _nats_root(dist_dir: Path) -> Path:
    """制品目录 → `deploy/nats` 根（校验清单与 conf 模板都在它下面）。"""
    dist = Path(dist_dir)
    return dist.parent if dist.name.lower() == "dist" else dist


def _default_artifact_candidates() -> list[Path]:
    candidates: list[Path] = []
    from_env = (os.environ.get("DFC_SERVICECTL_ARTIFACT_DIR") or "").strip()
    if from_env:
        candidates.append(Path(from_env).expanduser())
    if platform_os() == "windows":
        candidates.append(Path(r"C:\Program Files\DFC\deploy\nats\dist"))
        candidates.append(Path(r"C:\ProgramData\dfc\deploy\nats\dist"))
    else:
        candidates.append(Path("/opt/dfc/deploy/nats/dist"))
    # 源码仓内直跑（开发/演练）：<repo>/deploy/nats/dist
    candidates.append(Path(__file__).resolve().parents[2] / "deploy" / "nats" / "dist")
    return candidates


def resolve_artifact_dir(cfg: Config) -> Path:
    """制品目录：``--artifact-dir`` > ``DFC_SERVICECTL_ARTIFACT_DIR`` > 产品/仓库默认。"""
    if cfg.artifact_dir is not None:
        return Path(cfg.artifact_dir)
    candidates = _default_artifact_candidates()
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return candidates[0]


def _read_sums(sums_path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    try:
        text = sums_path.read_text(encoding="utf-8", errors="replace")
    except OSError as err:
        raise Failure(EXIT_ARTIFACT, f"读不到校验清单 {sums_path}：{err}") from None
    for line in text.splitlines():
        match = _SUM_LINE.match(line)
        if match:
            entries[match.group(2)] = match.group(1).lower()
    return entries


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_artifacts(dist_dir: Path, os_name: str, arch: str) -> ArtifactCheck:
    """校验 dist 里可安装制品的摘要，并确认本机平台所需制品存在。

    任何一条不满足都按退出码 4 失败，理由里写清缺哪个文件、期望与实际摘要。
    """
    dist = Path(dist_dir)
    if not dist.is_dir():
        raise Failure(
            EXIT_ARTIFACT,
            f"制品目录不存在：{dist}（本工具不联网，需先把 deploy/nats/dist 放到本机，"
            "或用 --artifact-dir 指定实际位置）",
        )
    nats_root = _nats_root(dist)
    sums_path = nats_root / "SHA256SUMS"
    if not sums_path.is_file():
        raise Failure(EXIT_ARTIFACT, f"缺少校验清单：{sums_path}（没有摘要就无法核对制品完整性）")
    entries = _read_sums(sums_path)

    present = sorted(
        (item for item in dist.iterdir() if item.is_file() and item.name.endswith(ARTIFACT_SUFFIXES)),
        key=lambda item: item.name,
    )
    if not present:
        raise Failure(EXIT_ARTIFACT, f"制品目录 {dist} 里没有可安装的制品（找不到 {', '.join(ARTIFACT_SUFFIXES)}）")

    checked: list[str] = []
    for path in present:
        expected = entries.get(path.name)
        if not expected:
            raise Failure(
                EXIT_ARTIFACT,
                f"{path.name} 在校验清单 {sums_path} 里没有摘要，无法核对完整性；"
                "请重新取得完整制品，不要使用来源不明的文件",
            )
        actual = sha256_file(path)
        if actual != expected:
            raise Failure(
                EXIT_ARTIFACT,
                f"{path.name} 摘要不匹配，制品损坏或被替换：期望 {expected}，实际 {actual}",
            )
        checked.append(path.name)

    asset_name = expected_asset(os_name, arch)
    asset = dist / asset_name
    if not asset.is_file():
        expected = entries.get(asset_name) or "（校验清单里也没有该条目）"
        raise Failure(
            EXIT_ARTIFACT,
            f"缺少本机所需制品：{asset_name}（本机 {os_name}/{arch}，期望摘要 {expected}）；"
            "请放入对应架构的制品后重试",
        )

    version_match = _ASSET_VERSION.search(asset_name)
    version = version_match.group(1) if version_match else NATS_VERSION
    return ArtifactCheck(
        dist_dir=dist,
        nats_root=nats_root,
        asset=asset,
        asset_name=asset_name,
        digest=entries[asset_name],
        version=version,
        platform_os=os_name,
        platform_arch=arch,
        checked=tuple(checked),
    )


def _atomic_write_bytes(path: Path, data: bytes, *, mode: int = 0o644) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".dfc-write-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _atomic_write_text(path: Path, text: str, *, mode: int = 0o644) -> None:
    _atomic_write_bytes(path, text.encode("utf-8"), mode=mode)


def _find_member(names: Iterable[str], wanted: str) -> str | None:
    matches = [name for name in names if not name.endswith("/") and PurePosixPath(name).name == wanted]
    if not matches:
        return None
    return sorted(matches, key=lambda name: (name.count("/"), len(name)))[0]


def install_nats_binary(check: ArtifactCheck, bin_dir: Path) -> Path:
    """把制品里的 nats-server 解到 ``<root>/bin``（覆盖同一版本无副作用）。"""
    bin_dir = Path(bin_dir)
    target_name = "nats-server.exe" if check.platform_os == "windows" else "nats-server"
    target = bin_dir / target_name
    asset_name = check.asset_name

    if asset_name.endswith(".tar.gz"):
        try:
            with tarfile.open(check.asset, "r:gz") as archive:
                member = _find_member((item.name for item in archive.getmembers()), "nats-server")
                if member is None:
                    raise Failure(EXIT_ARTIFACT, f"{asset_name} 里找不到 nats-server 可执行文件")
                extracted = archive.extractfile(member)
                if extracted is None:
                    raise Failure(EXIT_ARTIFACT, f"{asset_name} 里的 nats-server 无法读取")
                payload = extracted.read()
        except tarfile.TarError as err:
            raise Failure(EXIT_ARTIFACT, f"{asset_name} 无法解包：{err}") from None
    elif asset_name.endswith(".zip"):
        try:
            with zipfile.ZipFile(check.asset) as archive:
                member = _find_member(archive.namelist(), "nats-server.exe")
                if member is None:
                    raise Failure(EXIT_ARTIFACT, f"{asset_name} 里找不到 nats-server.exe")
                payload = archive.read(member)
        except zipfile.BadZipFile as err:
            raise Failure(EXIT_ARTIFACT, f"{asset_name} 无法解包：{err}") from None
    else:
        raise Failure(
            EXIT_ARTIFACT,
            f"本机没有可直接解包的制品（{asset_name} 是系统包格式）；"
            "请提供 tar.gz / zip 离线制品后再执行 install",
        )

    if not payload:
        raise Failure(EXIT_ARTIFACT, f"{asset_name} 里的 nats-server 是空文件，拒绝安装")
    try:
        _atomic_write_bytes(target, payload, mode=0o755)
    except OSError as err:
        raise Failure(
            EXIT_FAILED,
            f"无法写入 {target}：{err}；若程序正在运行请先执行 stop，Windows 上运行中的程序无法被替换",
        ) from None
    return target


def launcher_text(root: Path, entry: Path, os_name: str) -> str:
    """组件入口启动器的内容：用目标机上的解释器跑随包下发的脚本本体。

    解释器由 `DFC_NODE_PYTHON` 指定（用户自管 Python≥3.8.10，见契约 :1767），没设就
    退到 `python3` / 报错退出 —— 不猜解释器路径，启动器里也不写任何秘密。
    """
    if os_name == "windows":
        return (
            "@echo off\r\n"
            "rem DFC 节点组件入口：由 dfc-servicectl install 生成，不要手改。\r\n"
            'if "%DFC_NODE_PYTHON%"=="" goto dfc_no_python\r\n'
            f'"%DFC_NODE_PYTHON%" "{entry}" %*\r\n'
            "exit /b %ERRORLEVEL%\r\n"
            ":dfc_no_python\r\n"
            "echo 需要先设置 DFC_NODE_PYTHON 指向目标机上的 Python 3.8+ 解释器 1>&2\r\n"
            "exit /b 2\r\n"
        )
    return (
        "#!/bin/sh\n"
        "# DFC 节点组件入口：由 dfc-servicectl install 生成，不要手改。\n"
        'PY="${DFC_NODE_PYTHON:-python3}"\n'
        f'exec "$PY" "{entry}" "$@"\n'
    )


def _bundle_member_bytes(source_dir: Path, relative: str) -> bytes | None:
    """从 ``<source_dir>/node-source/*.tar.gz`` 里按成员名取字节；找不到返回 None。

    为什么需要回源包拿：控制面把源包投送到目标机的中转目录时，只有 `SHA256SUMS`、
    `dist/<asset>` 与两个启动器是**摊平**放着的（`executor.bundle_members`），而
    `conf/nats-*.conf` 这类其余内容只存在于源包**原包**里（契约 §9.6：源包是制品的
    唯一真相）。所以磁盘上没有的成员回原包里找一次，而不是让运维手工补文件。
    """
    directory = Path(source_dir) / SOURCE_BUNDLE_DIR
    if not directory.is_dir():
        return None
    for path in sorted(directory.glob("*.tar.gz")):
        try:
            with tarfile.open(path, "r:gz") as archive:
                for member in archive.getmembers():
                    if not member.isfile():
                        continue
                    name = PurePosixPath(member.name).as_posix()
                    if name.startswith("./"):
                        name = name[2:]
                    if name != relative:
                        continue
                    handle = archive.extractfile(member)
                    if handle is None:
                        return None
                    payload = handle.read()
                    return payload or None
        except (OSError, tarfile.TarError):
            continue
    return None


def install_bundle_programs(source_dir: Path, root: Path, os_name: str) -> list[str]:
    """把源包里的 `dfc_worker.py` / `dfc_report.py` 落成组件入口。

    返回相对安装目录的路径清单（写进归属记录的 `removable_programs`，卸载按它删）。
    源包里缺文件或是空文件就失败：契约 :1767 要求源包必须包含这两个入口，缺了就是
    制品不完整，装了也跑不起来，不能假装成功。
    """
    root = Path(root)
    py_dir = root / PY_DIR
    bin_dir = root / "bin"
    placed: list[str] = []
    for component, filename in BUNDLE_SOURCES.items():
        source = Path(source_dir) / filename
        payload = source.read_bytes() if source.is_file() else None
        if not payload:  # 摊平目录里没有：回源包原包找（中转目录只摊平了少数成员）
            payload = _bundle_member_bytes(source_dir, filename)
        if not payload:
            raise Failure(
                EXIT_ARTIFACT,
                f"制品包不完整：{source} 不存在或是空文件，源包里也没有 {filename}"
                "（契约 §9.13.1 要求源包包含该入口）；请用 deploy/node-source/"
                "gen_manifest.py 重新生成源包后再安装",
            )
        py_dir.mkdir(parents=True, exist_ok=True)
        bin_dir.mkdir(parents=True, exist_ok=True)
        script = py_dir / filename
        _atomic_write_bytes(script, payload, mode=0o644)
        placed.append(f"{PY_DIR}/{filename}")
        entry_name = (
            f"{SERVICE_NAMES[component]}.cmd"
            if os_name == "windows"
            else _program_name(component, os_name)
        )
        _atomic_write_text(
            bin_dir / entry_name,
            launcher_text(root, script, os_name),
            mode=0o644 if os_name == "windows" else 0o755,
        )
        placed.append(f"bin/{entry_name}")
    return placed


# --------------------------------------------------------------------------- #
# 配置与服务定义（只写不注册）
# --------------------------------------------------------------------------- #

_STORE_DIR_LINE = re.compile(r"^(\s*)store_dir\s*:.*$")


def render_nats_conf(template_text: str, root: str, os_name: str) -> str:
    """把 conf 模板的 ``store_dir`` 指到本安装的 ``<root>/data``，其余原样保留。

    模板里的 ``server_name`` 保持原值（每台唯一由运维在首次安装后改；本工具重复安装时
    不会覆盖已存在的 nats.conf，所以改过的值不会被冲掉）。
    """
    store = _svc_path(root, os_name, "data")
    literal = store.replace("\\", "\\\\") if os_name == "windows" else store
    replaced = False
    out: list[str] = []
    for line in template_text.splitlines(keepends=True):
        match = _STORE_DIR_LINE.match(line.rstrip("\r\n"))
        if match:
            ending = "\r\n" if line.endswith("\r\n") else "\n"
            out.append(f'{match.group(1)}store_dir: "{literal}"{ending}')
            replaced = True
        else:
            out.append(line)
    if not replaced:
        raise Failure(
            EXIT_FAILED,
            "配置模板里没有 store_dir 一行，无法把数据目录指到本安装；请检查 deploy/nats/conf 是否完整",
        )
    return "".join(out)


def _linux_service_definitions(root: str) -> dict[str, str]:
    bin_nats = _svc_path(root, "linux", "bin", "nats-server")
    bin_worker = _svc_path(root, "linux", "bin", "dfc-worker")
    bin_report = _svc_path(root, "linux", "bin", "dfc-report")
    conf = _svc_path(root, "linux", "conf", "nats.conf")
    report_env = _svc_path(root, "linux", "conf", "dfc-report.env")
    data = _svc_path(root, "linux", "data")
    logs = _svc_path(root, "linux", "logs")

    header = (
        "# 由 dfc-servicectl 生成的服务定义模板：install 只写文件，未注册、未启动。\n"
        "# 需要开机自启时由运维确认后执行：sudo cp 本文件 /etc/systemd/system/ && "
        "sudo systemctl daemon-reload && sudo systemctl enable --now <unit>\n"
    )
    nats = header + f"""
[Unit]
Description=DFC NATS Server (数织云 Data Fabric Cloud 消息总线)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
# 默认以安装者身份运行；要用专用低权账号时取消下面两行注释并改成实际账号
#User=dfc
#Group=dfc
WorkingDirectory={data}
ExecStart={bin_nats} -c {conf}
KillSignal=SIGTERM
Restart=always
RestartSec=5
TimeoutStopSec=40
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths={data}
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
"""
    worker = header + f"""
[Unit]
Description=DFC Node Worker (数织云 节点执行进程)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
# 默认以安装者身份运行；要用专用低权账号时取消下面两行注释并改成实际账号
#User=dfc
#Group=dfc
WorkingDirectory={root}
ExecStart={bin_worker}
Environment=PYTHONUNBUFFERED=1
KillSignal=SIGTERM
Restart=on-failure
RestartSec=10
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
"""
    report = header + f"""
[Unit]
Description=DFC Node Reporter (数织云 节点状态上报)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
# 默认以安装者身份运行；要用专用低权账号时取消下面两行注释并改成实际账号
#User=dfc
#Group=dfc
WorkingDirectory={root}
EnvironmentFile={report_env}
Environment=PYTHONUNBUFFERED=1
ExecStart={bin_report} --api-url ${{DFC_REPORT_API_URL}} --node-id ${{DFC_REPORT_NODE_ID}} --token-file {_svc_path(root, "linux", "conf", "node.token")} --interval 60
KillSignal=SIGTERM
Restart=on-failure
RestartSec=30
TimeoutStopSec=30
# 退出码 2 是令牌无效/节点不存在，重起只会更快地撞同一份凭据，交给人工处理
RestartPreventExitStatus=2

[Install]
WantedBy=multi-user.target
"""
    return {
        "dfc-nats.service": nats.lstrip("\n"),
        "dfc-worker.service": worker.lstrip("\n"),
        "dfc-report.service": report.lstrip("\n"),
    }


def _windows_service_definitions(root: str) -> dict[str, str]:
    bin_nats = _svc_path(root, "windows", "bin", "nats-server.exe")
    bin_worker = _svc_path(root, "windows", "bin", "dfc-worker.exe")
    bin_report = _svc_path(root, "windows", "bin", "dfc-report.exe")
    conf = _svc_path(root, "windows", "conf", "nats.conf")
    report_env = _svc_path(root, "windows", "conf", "dfc-report.env")
    data = _svc_path(root, "windows", "data")
    logs = _svc_path(root, "windows", "logs")

    comment = (
        "  <!-- 由 dfc-servicectl 生成：install 只写文件，未注册、未启动。\n"
        "       需要服务化时把 WinSW.exe 复制成同名 exe 放在本文件旁，再执行 "
        "<同名exe> install / start。\n"
        "       startmode=Manual 即不自动拉起；需要自启改为 Automatic 并人工确认。 -->\n"
    )
    nats = f"""<?xml version="1.0" encoding="utf-8"?>
<service>
{comment}  <id>dfc-nats</id>
  <name>DFC NATS Server</name>
  <description>DFC NATS Server (数织云 Data Fabric Cloud 消息总线，JetStream 单机模式)</description>
  <executable>{bin_nats}</executable>
  <arguments>-c {conf}</arguments>
  <workingdirectory>{data}</workingdirectory>
  <logpath>{logs}</logpath>
  <log mode="roll"/>
  <stoptimeout>40sec</stoptimeout>
  <startmode>Manual</startmode>
</service>
"""
    worker = f"""<?xml version="1.0" encoding="utf-8"?>
<service>
{comment}  <id>dfc-worker</id>
  <name>DFC Node Worker</name>
  <description>DFC Node Worker (数织云 节点执行进程)</description>
  <executable>{bin_worker}</executable>
  <env name="PYTHONIOENCODING" value="utf-8"/>
  <workingdirectory>{root}</workingdirectory>
  <logpath>{logs}</logpath>
  <log mode="roll"/>
  <stoptimeout>60sec</stoptimeout>
  <startmode>Manual</startmode>
</service>
"""
    report = f"""<?xml version="1.0" encoding="utf-8"?>
<service>
{comment}  <id>dfc-report</id>
  <name>DFC Node Reporter</name>
  <description>DFC Node Reporter (数织云 节点状态上报)</description>
  <executable>{bin_report}</executable>
  <!-- WinSW 按本地代码页捕获 stdout，python 侧统一 UTF-8 -->
  <env name="PYTHONIOENCODING" value="utf-8"/>
  <env name="DFC_REPORT_API_URL" value="%DFC_REPORT_API_URL%"/>
  <env name="DFC_REPORT_NODE_ID" value="%DFC_REPORT_NODE_ID%"/>
  <startarguments>--api-url %DFC_REPORT_API_URL% --node-id %DFC_REPORT_NODE_ID% --token-file {_svc_path(root, "windows", "conf", "node.token")} --interval 60</startarguments>
  <workingdirectory>{root}</workingdirectory>
  <logpath>{logs}</logpath>
  <log mode="roll"/>
  <stoptimeout>30sec</stoptimeout>
  <startmode>Manual</startmode>
</service>
"""
    return {
        "dfc-nats.xml": nats,
        "dfc-worker.xml": worker,
        "dfc-report.xml": report,
    }


def render_service_definitions(root: str, os_name: str) -> dict[str, str]:
    """返回 ``{文件名: 内容}``；纯字符串拼接，便于对两个平台分别断言。"""
    if os_name == "windows":
        return _windows_service_definitions(root)
    return _linux_service_definitions(root)


def write_service_definitions(root: Path, os_name: str) -> list[str]:
    """把三个服务定义写到 ``<root>/services``，返回相对路径清单。只写文件，不注册服务。"""
    directory = Path(root) / "services"
    directory.mkdir(parents=True, exist_ok=True)
    written: list[str] = []
    for name, content in render_service_definitions(str(root), os_name).items():
        _atomic_write_text(directory / name, content, mode=0o644)
        written.append(f"services/{name}")
    return written


def _conf_template(nats_root: Path, os_name: str) -> str:
    name = "nats-windows.conf" if os_name == "windows" else "nats-linux.conf"
    path = Path(nats_root) / "conf" / name
    if path.is_file():
        try:
            return path.read_text(encoding="utf-8", errors="replace")
        except OSError as err:
            raise Failure(EXIT_FAILED, f"读不到配置模板 {path}：{err}") from None
    # 控制面只摊平投送少数成员，`conf/` 在源包原包里（契约 §9.6：源包是制品真相）
    payload = _bundle_member_bytes(nats_root, f"conf/{name}")
    if payload is None:
        raise Failure(
            EXIT_FAILED,
            f"缺少配置模板：{path}（install 不自行编造 NATS 配置；"
            f"{Path(nats_root) / SOURCE_BUNDLE_DIR} 下的源包里也没有 conf/{name}，"
            "请用 deploy/node-source/gen_manifest.py 重新生成源包）",
        )
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError:
        raise Failure(EXIT_FAILED, f"源包里的 conf/{name} 不是 UTF-8 文本") from None


# --------------------------------------------------------------------------- #
# 安装归属记录（非秘密）
# --------------------------------------------------------------------------- #


def ownership_path(root: Path) -> Path:
    return Path(root) / "ownership.json"


def node_id_file_path(root: Path) -> Path:
    """执行器投送的归属提示文件（与 `ownership.json` 同目录，非秘密）。"""
    return Path(root) / NODE_ID_FILE_NAME


#: 归属提示文件里允许出现的节点 id 形态：单行 token，无空白、无路径分隔符。
#:
#: 设计口径说「UUID 形态」，但本仓库的节点 id 是 `node_<12 hex>`（`dfc/common/ids.py`
#: 的 `new_id("node_")`），严格 UUID 校验会把真实节点 id 全部判成非法。因此按「单行
#: ASCII token、只含 `[A-Za-z0-9_-]`、长度 3~64」校验：UUID 与 `node_xxx` 都能过，
#: 空白、换行、路径、`env A=B` 之类拼出来的东西过不了。偏差已在回报里点名。
_NODE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{2,63}$")


def read_node_id_file(root: Path) -> tuple[str | None, str | None]:
    """读 `<root>/node-id`；返回 `(节点 id, 原因码)`。

    文件不存在 → `(None, None)`（没有线索，不是错误）；存在但内容不合形态 →
    `(None, invalid_node_id_file)`，由调用方如实上报，不猜、不静默采用半截内容。
    """
    path = node_id_file_path(root)
    try:
        if not path.is_file():
            return None, None
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None, REASON_INVALID_NODE_ID_FILE
    text = raw.strip()
    if not _NODE_ID_PATTERN.match(text):
        return None, REASON_INVALID_NODE_ID_FILE
    return text, None


def resolve_node_id(
    root: Path, existing: dict[str, Any] | None
) -> tuple[str | None, str, str | None, str | None]:
    """定归属记录的 `node_id`：env → `<root>/node-id` → 记录既有值。

    返回 `(节点 id, 来源, 被覆盖掉的旧值, 原因码)`。文件与既有记录不同时**以文件为准**
    （执行器刚投送的就是本次安装的归属），旧值单独留成 `node_id_previous`，不静默覆盖。
    """
    existing = existing or {}
    from_env = (os.environ.get("DFC_NODE_ID") or "").strip()
    from_file, reason = read_node_id_file(root)
    previous = existing.get("node_id") or None
    if from_env:
        return from_env, NODE_ID_SOURCE_ENV, None, reason
    if from_file:
        overwritten = str(previous) if previous and str(previous) != from_file else None
        return from_file, NODE_ID_SOURCE_FILE, overwritten, reason
    if previous:
        return str(previous), NODE_ID_SOURCE_EXISTING, None, reason
    return None, NODE_ID_SOURCE_NONE, None, reason


def load_ownership(root: Path) -> dict[str, Any] | None:
    """读安装归属记录；不存在返回 None，内容损坏抛 `Failure(5)`（不静默当没有）。"""
    path = ownership_path(root)
    if not path.is_file():
        return None
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as err:
        raise Failure(EXIT_FAILED, f"读不到安装记录 {path}：{err}") from None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        raise Failure(
            EXIT_FAILED,
            f"安装记录 {path} 内容已损坏（不是有效 JSON）；请人工核对后删除或修复，本工具不做猜测",
        ) from None
    if not isinstance(data, dict):
        raise Failure(EXIT_FAILED, f"安装记录 {path} 结构不对（应为对象），停止处理以免误删")
    return data


def require_ownership(cfg: Config) -> dict[str, Any]:
    """需要安装记录的动词：缺失 exit 3，目录不匹配 exit 5。"""
    record = load_ownership(cfg.root)
    if record is None:
        raise Failure(
            EXIT_NOT_INSTALLED,
            f"{cfg.root} 没有安装记录（ownership.json）；本机尚未用本工具安装，请先执行 install",
        )
    if not _same_dir(record.get("install_dir"), cfg.root):
        raise Failure(
            EXIT_FAILED,
            f"安装记录指向另一个目录（{record.get('install_dir')}），与本次操作目录 {cfg.root} 不一致；"
            "请确认节点实际安装目录后再执行",
        )
    return record


def _build_record(
    cfg: Config,
    existing: dict[str, Any] | None,
    check: ArtifactCheck,
    service_files: Sequence[str],
    placed: Sequence[str] = (),
) -> dict[str, Any]:
    existing = existing or {}
    now = _utcnow()
    node_id, node_id_source, node_id_previous, _reason = resolve_node_id(cfg.root, existing)
    record = {
        "tool": TOOL_NAME,
        "record_format": 1,
        "node_id": node_id or None,
        "node_id_source": node_id_source,
        "instance_id": existing.get("instance_id") or uuid.uuid4().hex,
        "install_dir": str(cfg.root),
        "platform": cfg.os_name,
        "arch": cfg.arch,
        "artifact": {
            "name": check.asset_name,
            "version": check.version,
            "sha256": check.digest,
        },
        "removable_programs": [
            f"bin/{_program_name('nats', cfg.os_name)}",
            *list(placed),
        ],
        "service_definitions": list(service_files),
        "protected_contents": list(PROTECTED_CONTENTS),
        "created_at": existing.get("created_at") or now,
        "updated_at": now,
    }
    if node_id_previous:
        # 文件与既有记录不一致：以文件为准，但把被替换掉的旧值留在记录里（不静默覆盖）。
        record["node_id_previous"] = node_id_previous
    return record


def _write_record(root: Path, record: dict[str, Any]) -> None:
    text = json.dumps(record, ensure_ascii=False, indent=2) + "\n"
    _atomic_write_text(ownership_path(root), text, mode=0o644)


def _ensure_layout(root: Path) -> None:
    """建目录；权限不足要变成可读的失败（不能把 traceback 甩给运维）。"""
    for name in ("bin", "conf", "data", "services", "run", "logs", PY_DIR):
        directory = Path(root) / name
        try:
            directory.mkdir(parents=True, exist_ok=True)
        except OSError as err:
            raise Failure(
                EXIT_FAILED,
                f"无法创建目录 {directory}（{err.strerror or err}）；"
                "请用有写权限的账号执行（Windows 需管理员，Linux 需 root），或用 --root 指定可写目录",
            ) from None


def _refuse_if_running(cfg: Config, action: str) -> None:
    supervisor = probe_supervisor(cfg.root)
    if supervisor.held:
        raise Failure(
            EXIT_FAILED,
            f"本机有监管进程持有 {supervisor.lock}（进程号 {supervisor.pid or '未知'}），"
            f"组件由它拉起；请先停监管进程（或在监管侧排空）后再{action}",
        )
    running = [state for state in (probe_component(cfg.root, name, cfg.os_name) for name in COMPONENTS) if state.lock_held]
    if running:
        names = "、".join(state.component for state in running)
        raise Failure(
            EXIT_FAILED,
            f"{names} 仍在运行，不能执行{action}；请先执行 stop，确认退出后再{action}",
        )


def _safe_child(root: Path, rel: str) -> Path:
    """把记录里的相对路径解析成根目录内的绝对路径（越界/绝对路径一律拒绝）。"""
    if not isinstance(rel, str) or not rel.strip():
        raise Failure(EXIT_FAILED, "安装记录里有空的文件路径，停止处理以免误删")
    pure = PurePosixPath(rel.replace("\\", "/"))
    if pure.is_absolute() or any(part in ("..", "") for part in pure.parts) or not pure.parts:
        raise Failure(EXIT_FAILED, f"安装记录里的路径 {rel!r} 不在安装目录内，停止处理以免误删")
    target = Path(root).joinpath(*pure.parts)
    try:
        target.resolve().relative_to(Path(root).resolve())
    except (ValueError, OSError):
        raise Failure(EXIT_FAILED, f"安装记录里的路径 {rel!r} 指向安装目录之外，停止处理以免误删") from None
    return target


# --------------------------------------------------------------------------- #
# 动词实现
# --------------------------------------------------------------------------- #


def build_status(cfg: Config) -> dict[str, Any]:
    """`status --json` 的内容（也是人读视图的数据源）。

    没有显式根时按 `resolve_status_root` 的兜底顺序找安装目录（见那里）；找不到就把
    `installed` 判成 False **并**带上 `reason_code`，不静默假装「这台机器没装过」。
    """
    root, reason_code = resolve_status_root(cfg)
    record = None
    installed = False
    try:
        record = load_ownership(root)
    except Failure:
        record = None
    if record is not None and _same_dir(record.get("install_dir"), root):
        installed = True
    elif reason_code is None and cfg.root_source == ROOT_SOURCE_DEFAULT:
        # 找到了安装记录，但它登记的目录和当前根不一致：这是「装过、但根不对」，
        # 与「压根没找到线索」是两件事，原因码要分开。
        reason_code = REASON_INSTALL_DIR_MISMATCH
    if reason_code is None and not installed:
        # 执行器投送的归属提示文件在，但内容不像节点 id：如实报，不静默当没有。
        # 已经装好的目录不因这条线索报错（归属记录才是主证据）。
        _file_node_id, file_reason = read_node_id_file(root)
        if file_reason is not None:
            reason_code = file_reason

    components: dict[str, Any] = {}
    for name in COMPONENTS:
        if not installed:
            # 未安装时也必须有键，值明确为「不存在」，不读任何运行状态
            components[name] = {"program_present": False, "lock_held": False, "pid": None}
            continue
        state = probe_component(root, name, cfg.os_name)
        components[name] = {
            "program_present": bool(state.program_present),
            "lock_held": bool(state.lock_held),
            "pid": state.pid,
        }

    supervisor = probe_supervisor(root)
    payload = {
        "tool": TOOL_NAME,
        "version": TOOL_VERSION,
        "os": cfg.os_name,
        "root": str(root),
        "installed": installed,
        "instance_id": (record or {}).get("instance_id") if installed else None,
        "deployment": "local",
        "components": components,
        # 判活只认监管锁（node.lock，flock 竞争结果）：当前部署里没有进程去创建
        # `run/<component>.lock`，拿它当「在不在跑」会一直报 False。
        "supervisor": {
            "lock": supervisor.lock,
            "held": bool(supervisor.held),
            "pid": supervisor.pid,
        },
        # 本工具任何动词都不删除 data/conf，这个字段表达的是策略而不是本次实测
        "data_preserved": True,
    }
    if reason_code is not None:
        # 只在这条新路径上加键：显式给了根的调用方看到的键集与以前完全一致。
        payload["root_source"] = cfg.root_source
        payload["reason_code"] = reason_code
    return payload


def render_status_text(payload: dict[str, Any]) -> str:
    """人读视图（与 JSON 同一份事实，不另做一次采集）。"""
    lines = [
        f"工具：{payload['tool']} {payload['version']}",
        f"平台：{payload['os']}    安装目录：{payload['root']}",
    ]
    if payload["installed"]:
        lines.append(f"安装状态：已安装（实例 {payload['instance_id'] or '未知'}）")
    elif payload.get("reason_code") == REASON_NO_INSTALL_DIR_HINT:
        lines.append(
            "安装状态：未安装（没有指定安装目录，也没在工具所在目录 / 当前目录 /"
            " 默认目录找到 ownership.json；请用 --install-dir 指定安装目录）"
        )
    elif payload.get("reason_code") == REASON_INSTALL_DIR_MISMATCH:
        lines.append("安装状态：未安装（找到的安装记录登记的目录与当前目录不一致）")
    elif payload.get("reason_code") == REASON_INVALID_NODE_ID_FILE:
        lines.append(
            f"安装状态：未安装（{NODE_ID_FILE_NAME} 的内容不像节点 id，"
            "已忽略该线索；请检查执行器投送的归属文件或重新安装）"
        )
    else:
        lines.append("安装状态：未安装")
    supervisor = payload.get("supervisor") or {}
    if supervisor.get("held"):
        who = f"进程号 {supervisor['pid']}" if supervisor.get("pid") else "进程号未知"
        lines.append(f"监管：运行中（锁 {supervisor.get('lock')}，{who}）")
    else:
        lines.append(f"监管：未运行（锁 {supervisor.get('lock')}）")
    lines.append("组件：")
    for name in COMPONENTS:
        item = payload["components"][name]
        if not payload["installed"]:
            text = "不存在（未安装）"
        elif item["lock_held"] or supervisor.get("held"):
            text = "运行中" + (f"（进程号 {item['pid']}）" if item["pid"] else "（进程号未知）")
        elif item["program_present"]:
            text = "未运行（程序已在位）"
        else:
            text = "未运行（程序未安装）"
        lines.append(f"  {name}：{text}")
    lines.append("受保护数据：install/uninstall 都不会删除 conf 与 data（含 NATS store）")
    return "\n".join(lines)


def cmd_status(cfg: Config, *, as_json: bool) -> int:
    payload = build_status(cfg)
    if as_json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    else:
        sys.stdout.write(render_status_text(payload) + "\n")
    return EXIT_OK


def cmd_artifact_verify(cfg: Config) -> int:
    check = verify_artifacts(resolve_artifact_dir(cfg), cfg.os_name, cfg.arch)
    print(f"制品目录：{check.dist_dir}")
    for name in check.checked:
        print(f"  摘要一致：{name}")
    print(f"本机所需制品：{check.asset_name}（{check.asset.stat().st_size if check.asset.is_file() else 0} 字节，sha256 {check.digest}）")
    print("校验结果：通过")
    return EXIT_OK


def cmd_install(cfg: Config) -> int:
    existing = load_ownership(cfg.root)
    if existing is not None and not _same_dir(existing.get("install_dir"), cfg.root):
        raise Failure(
            EXIT_FAILED,
            f"{cfg.root} 里已有安装记录，但它指向另一个安装目录（{existing.get('install_dir')}）；"
            "不要用一份记录覆盖另一处安装，请确认实际安装目录后再执行",
        )
    _refuse_if_running(cfg, "安装")
    check = verify_artifacts(resolve_artifact_dir(cfg), cfg.os_name, cfg.arch)
    _ensure_layout(cfg.root)

    target = install_nats_binary(check, cfg.root / "bin")
    placed = install_bundle_programs(check.nats_root, cfg.root, cfg.os_name)

    conf_path = cfg.root / "conf" / "nats.conf"
    conf_written = False
    if not conf_path.exists():
        template = _conf_template(check.nats_root, cfg.os_name)
        _atomic_write_text(
            conf_path,
            render_nats_conf(template, str(cfg.root), cfg.os_name),
            mode=0o600,
        )
        conf_written = True

    service_files = write_service_definitions(cfg.root, cfg.os_name)
    record = _build_record(cfg, existing, check, service_files, placed)
    _write_record(cfg.root, record)

    print(f"已安装到 {cfg.root}")
    print(f"  程序：{target}（nats-server v{check.version}，sha256 {check.digest}）")
    print(f"  组件入口：{', '.join(placed)}（随包下发的 dfc_worker.py / dfc_report.py 已落位）")
    print(f"  配置：{conf_path}（{'已写入，server_name 请按机器改' if conf_written else '已存在，保持不变'}）")
    print(f"  服务定义：{len(service_files)} 个 → {', '.join(service_files)}（只写文件，未注册、未启动）")
    print(f"  受保护数据：{cfg.root / 'data'}（install/uninstall 都不删除）")
    print(f"  归属记录：{ownership_path(cfg.root)}")
    print("下一步需人工确认后执行：注册并启动服务（Linux 用 systemctl enable --now，"
          "Windows 用 WinSW 的 install/start；见 deploy/servicectl/README.md）")
    return EXIT_OK


def cmd_stop(cfg: Config, component: str | None = None) -> int:
    components: tuple[str, ...] = (component,) if component else STOP_ORDER
    record = load_ownership(cfg.root)
    outcomes = stop_components(cfg, components)
    stopped = [name for name in components if outcomes.get(name) == "stopped"]
    idle = [name for name in components if outcomes.get(name) == "not_running"]

    if stopped:
        print(f"已停止：{'、'.join(stopped)}（等待期内已确认退出）")
    if idle:
        print(f"本来就没有运行：{'、'.join(idle)}")
    if not stopped and record is None:
        raise Failure(
            EXIT_NOT_INSTALLED,
            f"{cfg.root} 没有安装记录，也没有组件在运行；本机看起来未用本工具安装过",
        )
    print("未删除任何程序、配置或数据")
    return EXIT_OK


def _run_command(argv: Sequence[str], *, timeout: float = DEFAULT_COMMAND_TIMEOUT) -> "CommandResult":
    """执行一条本机的服务管理命令（只由 `autostart disable` 使用）。"""
    try:
        completed = subprocess.run(
            list(argv),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as err:
        return CommandResult(code=127, out="", err=str(err))
    return CommandResult(code=completed.returncode, out=completed.stdout or "", err=completed.stderr or "")


@dataclass(frozen=True)
class CommandResult:
    code: int
    out: str
    err: str


def autostart_disable(
    root: Path,
    os_name: str,
    *,
    runner: Callable[..., CommandResult] | None = None,
    has_definitions: bool | None = None,
) -> dict[str, list[str]]:
    """去掉自动拉起；返回 ``{"handled": [...], "skipped": [...]}``，纯函数便于断言。

    - Linux：``systemctl is-enabled`` 判定，已启用才 ``systemctl disable``（不 stop）。
    - Windows：``sc query`` 判定，已注册才 ``sc stop`` + ``sc config ... start= disabled``；
      不删除服务注册（删除需要 WinSW 自己的卸载，属于运维动作）。
    - 没注册/没启用一律幂等成功，不报错。
    """
    run = runner or _run_command
    handled: list[str] = []
    skipped: list[str] = []
    root = Path(root)
    os_name = os_name or platform_os()

    if has_definitions is None:
        names = SERVICE_FILES["windows" if os_name == "windows" else "linux"]
        has_definitions = any((root / "services" / name).is_file() for name in names)
    if not has_definitions:
        return {"handled": handled, "skipped": [name for name in SERVICE_NAMES.values()]}

    if os_name == "windows":
        program = shutil.which("sc")
        if program is None:
            raise Failure(EXIT_FAILED, "本机找不到 sc 命令，无法核验 Windows 服务是否已注册")
        for name in SERVICE_NAMES.values():
            query = run([program, "query", name])
            if query.code != 0:
                skipped.append(name)
                continue
            # 先停当前实例（失败也给不出更多信息，接着停用自动拉起），再改启动类型
            run([program, "stop", name])
            configure = run([program, "config", name, "start=", "disabled"])
            if configure.code != 0:
                raise Failure(
                    EXIT_FAILED,
                    f"无法停用 {name} 的自动启动（{configure.err.strip() or '命令执行失败'}）；"
                    "请用管理员身份重试",
                )
            handled.append(name)
        return {"handled": handled, "skipped": skipped}

    program = shutil.which("systemctl")
    if program is None:
        raise Failure(
            EXIT_FAILED,
            "本机没有 systemd（找不到 systemctl）；如果服务是用别的方式拉起的，请按实际方式停用",
        )
    for name in SERVICE_NAMES.values():
        state = run([program, "is-enabled", name])
        if state.code != 0 or state.out.strip().lower() in ("", "not-found", "disabled", "masked"):
            skipped.append(name)
            continue
        disable = run([program, "disable", name])
        if disable.code != 0:
            raise Failure(
                EXIT_FAILED,
                f"停用 {name} 的自动拉起失败（{disable.err.strip() or '命令执行失败'}）；请用管理员身份重试",
            )
        handled.append(name)
    return {"handled": handled, "skipped": skipped}


def cmd_autostart_disable(cfg: Config) -> int:
    record = load_ownership(cfg.root)
    names = SERVICE_FILES["windows" if cfg.os_name == "windows" else "linux"]
    has_definitions = any((cfg.root / "services" / name).is_file() for name in names)
    if record is None and not has_definitions:
        print(f"{cfg.root} 没有安装记录，也没有服务定义；本机未用本工具安装过，无需处理")
        return EXIT_OK

    result = autostart_disable(cfg.root, cfg.os_name, has_definitions=True)
    if result["handled"]:
        print(f"已停用自动拉起：{'、'.join(result['handled'])}")
    if result["skipped"]:
        print(f"本就未启用自动拉起：{'、'.join(result['skipped'])}")
    print("当前实例是否仍在运行未在本步改变；需要停机请执行 stop")
    return EXIT_OK


_REMOVABLE_KEYS = ("removable_programs", "service_definitions")


def cmd_uninstall(cfg: Config) -> int:
    record = require_ownership(cfg)
    _refuse_if_running(cfg, "卸载")

    rel_entries: list[str] = []
    for key in _REMOVABLE_KEYS:
        value = record.get(key)
        if value is None:
            continue
        if not isinstance(value, list):
            raise Failure(EXIT_FAILED, f"安装记录里的 {key} 不是清单，停止处理以免误删")
        rel_entries.extend(item for item in value if isinstance(item, str))

    # 先整体校验路径，全部合法才开始删：避免删到一半因为坏条目停下
    targets = [_safe_child(cfg.root, rel) for rel in rel_entries]

    removed: list[str] = []
    missing: list[str] = []
    for rel, path in zip(rel_entries, targets):
        try:
            if path.is_symlink() or path.is_file():
                path.unlink()
                removed.append(rel)
            elif path.is_dir():
                # 绝不递归删目录：只提示，不动
                raise Failure(
                    EXIT_FAILED,
                    f"安装记录里的 {rel} 是一个目录；本工具不做递归删除，请人工确认后处理",
                )
            else:
                missing.append(rel)
        except OSError as err:
            raise Failure(EXIT_FAILED, f"删除 {path} 失败：{err}；已删除：{', '.join(removed) or '无'}") from None

    ownership_path(cfg.root).unlink(missing_ok=True)

    print(f"已卸载 {cfg.root}（保留数据模式）")
    print(f"  已删除程序与服务定义：{len(removed)} 个" + (f" → {', '.join(removed)}" if removed else ""))
    if missing:
        print(f"  本来就不存在：{', '.join(missing)}")
    kept = [str(cfg.root / name) for name in PROTECTED_CONTENTS]
    print(f"  已保留（未删除、未递归清理）：{'、'.join(kept)}")
    print("  NATS store 与恢复材料就在保留目录里；需要彻底清理请人工确认后自行处理")
    print(f"  安装记录已移除：{ownership_path(cfg.root)}")
    return EXIT_OK


# --------------------------------------------------------------------------- #
# 命令行解析（闭集：只认那九条固定动词）
# --------------------------------------------------------------------------- #

_USAGE_BODY = """\
用法：
  dfc-servicectl status --json
  dfc-servicectl artifact verify
  dfc-servicectl install
  dfc-servicectl stop
  dfc-servicectl autostart disable
  dfc-servicectl stop nats
  dfc-servicectl stop worker
  dfc-servicectl stop report
  dfc-servicectl uninstall --keep-data

全局选项（可出现在动词前后）：
  --install-dir DIR   指定安装目录（节点登记里冻结的那个；与 --root 等价）
  --root DIR          同上，供人工与既有脚本使用
  --artifact-dir DIR  指定 deploy/nats/dist 制品目录（默认按产品布局或仓库位置查找）
  -h, --help          显示本帮助

默认安装目录：Linux /opt/dfc/node、Windows C:\\Program Files\\DFC\\node；
环境变量 DFC_SERVICECTL_ROOT 可覆盖默认值，命令行参数优先于它。

只接受上面列出的固定动词。任何其它动词、多余参数一律拒绝（退出码 2）；
本工具不执行任意命令、不接收任意路径拼接、不联网。
"""


def usage_text() -> str:
    return _USAGE_BODY


@dataclass(frozen=True)
class Cli:
    """解析后的调用：固定动词原文 + 全局选项。"""

    verb: str
    root: str | None
    artifact_dir: str | None
    as_json: bool


def parse_cli(argv: Sequence[str]) -> Cli:
    """只做闭集匹配：剩余词元拼起来必须逐字等于某条固定动词。"""
    root: str | None = None
    artifact_dir: str | None = None
    as_json = False
    words: list[str] = []
    tokens = list(argv)
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token in ("-h", "--help"):
            raise HelpRequested()
        if token in ("--root", "--install-dir") or token.startswith(("--root=", "--install-dir=")):
            option, sep, inline = token.partition("=")
            if sep:
                value = inline
                index += 1
            else:
                if index + 1 >= len(tokens):
                    raise UsageError(f"{option} 需要一个目录参数")
                value = tokens[index + 1]
                index += 2
            if not value.strip():
                raise UsageError(f"{option} 需要一个目录参数")
            if root is not None and not _same_dir(root, Path(value)):
                raise UsageError(
                    "--install-dir 与 --root 是同一个参数（安装目录），不能同时给两个不同的值"
                )
            root = value
            continue
        if token == "--artifact-dir" or token.startswith("--artifact-dir="):
            if token == "--artifact-dir":
                if index + 1 >= len(tokens):
                    raise UsageError("--artifact-dir 需要一个目录参数")
                artifact_dir = tokens[index + 1]
                index += 2
                continue
            artifact_dir = token.split("=", 1)[1]
            index += 1
            continue
        if token == "--json":
            as_json = True
            index += 1
            continue
        if token.startswith("-"):
            # `--keep-data` 是固定动词里的词元（uninstall --keep-data），
            # 必须留给动词拼接；拼成别的样子会落在闭集之外，同样被拒绝。
            if token == "--keep-data":
                words.append(token)
                index += 1
                continue
            raise UsageError(f"不认识的选项：{token}")
        words.append(token)
        index += 1

    verb = " ".join(words)
    if not verb:
        raise UsageError("没有给出固定动词")
    if verb == "status" and as_json:
        verb = "status --json"
    if as_json and verb != "status --json":
        # `--json` 是 `status --json` 的拆分写法，别的动词一律不接受（多一个参数就拒绝）
        raise UsageError(f"动词 {verb} 不接受 --json（只有 status 支持）")
    if verb not in _PLATFORM_VERB_SET:
        raise UsageError(f"不认识的固定动词：{verb}")
    return Cli(verb=verb, root=root, artifact_dir=artifact_dir, as_json=as_json)


def _force_utf8_streams() -> None:
    """统一按 UTF-8 输出：平台侧按 UTF-8 收集 stdout，控制台代码页不该改变字节。"""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (OSError, ValueError):
            pass


def main(argv: Sequence[str] | None = None) -> int:
    """命令行入口；返回退出码（不抛 SystemExit 之外的异常）。"""
    _force_utf8_streams()
    tokens = list(sys.argv[1:] if argv is None else argv)
    try:
        parsed = parse_cli(tokens)
    except HelpRequested:
        sys.stdout.write(usage_text())
        return EXIT_OK
    except UsageError as err:
        sys.stderr.write(usage_text())
        sys.stderr.write(f"错误：{err}\n")
        return EXIT_USAGE

    try:
        cfg = build_config(root=parsed.root, artifact_dir=parsed.artifact_dir)
        return _dispatch(parsed, cfg)
    except Failure as err:
        sys.stderr.write(f"失败：{err.message}\n")
        return err.code


def _dispatch(parsed: Cli, cfg: Config) -> int:
    verb = parsed.verb
    if verb == "status --json":
        return cmd_status(cfg, as_json=True)
    if verb == "artifact verify":
        return cmd_artifact_verify(cfg)
    if verb == "install":
        return cmd_install(cfg)
    if verb == "stop":
        return cmd_stop(cfg)
    if verb == "autostart disable":
        return cmd_autostart_disable(cfg)
    if verb == "stop nats":
        return cmd_stop(cfg, "nats")
    if verb == "stop worker":
        return cmd_stop(cfg, "worker")
    if verb == "stop report":
        return cmd_stop(cfg, "report")
    if verb == "uninstall --keep-data":
        return cmd_uninstall(cfg)
    # parse_cli 已经守住闭集，这里只是兜底
    raise Failure(EXIT_USAGE, f"不认识的固定动词：{verb}")


if __name__ == "__main__":  # pragma: no cover - 命令行入口
    raise SystemExit(main())