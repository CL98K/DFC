#!/usr/bin/env python3
"""节点本机固定维护工具（`dfc-servicectl`）。

平台侧执行器（`dfc/services/node/executor.py`）只拼**闭集命令**：Linux 侧
``/opt/dfc/bin/dfc-servicectl <verb>``，Windows 侧 ``C:\\Program Files\\DFC\\dfc-servicectl.exe <verb>``，
verb 取自 `STEP_VERB` 的十二条固定子命令；需要指定安装目录时，在动词之后附一个
``--install-dir <绝对目录>``。本模块就是被调用的那个工具本体：它只认这十二条，
不解析 shell、不接任意命令、不联网。

固定动词（唯一来源 = `executor.STEP_VERB` 的十二条，多一个都不认）::

    status --json
    artifact verify
    install
    stop
    autostart disable
    stop nats
    stop worker
    stop report
    start nats
    start worker
    start report
    uninstall --keep-data

本版已取消 ``upgrade``：产品操作集合只有 install / stop / uninstall / recover（另有
drain / resume 由节点生命周期面处理，不落在本工具里）；不存在独立升级动作，也不做运行中
替换。``start <component>`` 是 ``recover`` 的**固定拉起入口**：只拉起已安装的实例
（不安装、不同步、不覆盖配置、不重置数据），已在跑的正确实例记 ``verified no-op``。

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
import importlib.util
import json
import os
import platform
import re
import shlex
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
from typing import Any, Callable, Iterable, NamedTuple, Sequence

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
#: `start <组件>` 是 `recover` 的固定拉起入口（契约 §9.13.3「已安装实例的启动请求」）：
#: 只拉起已安装的受管程序、不安装不覆盖配置、已在运行则记 verified no-op。
PLATFORM_VERBS: tuple[str, ...] = (
    "status --json",
    "artifact verify",
    "install",
    "stop",
    "autostart disable",
    "stop nats",
    "stop worker",
    "stop report",
    "start nats",
    "start worker",
    "start report",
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

#: 拉起顺序：NATS 先起（worker/report 都连它），report 与 worker 互不依赖。
#: `recover` 的固定步骤按「report → worker → nats」排列，最终仍由各自的运行锁核对，
#: 顺序只影响「先起谁」，不影响正确性。
START_ORDER: tuple[str, ...] = ("nats", "worker", "report")

#: 组件日志文件名（与 `start.sh` 的 `>>logs/<file>` 一致，追加不截断）
COMPONENT_LOG_FILES = {"nats": "nats.log", "worker": "worker.log", "report": "report.log"}

#: `start` 等到「进程还活着且运行锁仍被它持有」的上限（秒）
DEFAULT_START_TIMEOUT = 10.0

# 租约被占时的有界等待（契约：只对这一原因、≤100s、每 5s 探测）
LEASE_WAIT_SECONDS = 100.0
LEASE_PROBE_INTERVAL = 5.0

#: 角色侧「租约被占用」的退出码，等于 `dfc.cli.common.EXIT_LEASE`（node/worker/resource/
#: scheduler/backup 都按它退出）。角色用它表示「稍后可以」，不是失败也不是成功/HA/standby；
#: servicectl 只**读**这个码来决定是否再等一轮。
#: 注意：它与本工具的 `EXIT_ARTIFACT = 4` 同值不同义（工件校验失败），两者绝不可互推——
#: 工件错误立刻失败，不进租约重试。
LEASE_HELD_EXIT = 4

#: 租约重试的次数硬上限，与 `LEASE_WAIT_SECONDS` 的时间上界同时生效：每一轮都要重新起
#: 进程，只靠时间上界可能被「时钟不前进 / sleep 被吞」拖成无限重启，不许拿无限重启冒充可用性。
LEASE_MAX_RETRIES = int(LEASE_WAIT_SECONDS // LEASE_PROBE_INTERVAL) + 2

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
    #: `install --print`：只生成并打印自举注册描述，不建目录、不写文件、不注册（D-174 ②）
    print_only: bool = False
    #: 服务命令执行器（注册/持久启用/启动/反注册）。默认真的调 sc/systemctl/WinSW；
    #: 测试注入假实现，让「按退出码判定注册真假」可被断言而不触碰本机服务。
    service_ops: Any = None


def build_config(
    *, root: str | None, artifact_dir: str | None, print_only: bool = False
) -> Config:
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
        print_only=print_only,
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

    @property
    def fd(self) -> int | None:
        """POSIX 下的文件描述符（拉起子进程时用它做 `pass_fds`）。"""
        return self._handle if self._kind == "posix" else None

    def detach(self) -> None:
        """只关闭父进程这一份描述符，**不解锁**：锁交给继承了 fd 的子进程。

        注意不能用 `release()`：`flock` 的锁挂在「打开的文件描述」上，
        `LOCK_UN` 会把子进程持有的同一把锁一起解掉。
        """
        if self._released:
            return
        self._released = True
        if self._kind == "win":  # pragma: no cover - 只在 POSIX 上调用
            self.release()
            return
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
# 组件拉起（recover 的固定入口）
# --------------------------------------------------------------------------- #

_ENV_ASSIGN = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$")


def _unquote_env_value(value: str) -> str:
    """去掉 `node.env` 里成对的单/双引号（只去一层，不做变量展开/命令替换）。"""
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def read_env_file(path: Path) -> dict[str, str]:
    """读 `KEY=VALUE` 形式的环境文件；注释/空行/不合形态的行一律跳过，不猜。"""
    values: dict[str, str] = {}
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return values
    for line in raw.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _ENV_ASSIGN.match(line)
        if match is None:
            continue
        values[match.group(1)] = _unquote_env_value(match.group(2))
    return values


def component_environment(root: Path) -> dict[str, str]:
    """拉起组件用的环境：当前进程环境 + `<root>/conf/node.env`，日志格式默认 JSON。

    与 `start.sh` 的 `source conf/node.env` 对齐：文件里的值覆盖继承值；不展开变量、
    不执行命令。`DFC_LOG_FORMAT` 缺省给 `json`——运行日志页要能逐行解析。
    """
    env = dict(os.environ)
    env.update(read_env_file(root / "conf" / "node.env"))
    if not (env.get("DFC_LOG_FORMAT") or "").strip():
        env["DFC_LOG_FORMAT"] = "json"
    return env


def _node_id_for(root: Path, env: dict[str, str]) -> str | None:
    from_env = (env.get("DFC_NODE_ID") or "").strip()
    if from_env:
        return from_env
    node_id, _reason = read_node_id_file(root)
    return node_id


def _python_imports_dfc(candidate: str, env: dict[str, str]) -> bool:
    """该解释器能否加载节点运行时（`d`+`fc` 包）。"""
    try:
        proc = subprocess.run(
            [candidate, "-c", "import " + "d" + "fc"],
            capture_output=True,
            timeout=20,
            env=env,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return proc.returncode == 0


def _resolve_component_python(env: dict[str, str]) -> str:
    """解析 worker/report 该用哪个解释器。

    顺序：`DFC_PYTHON` → `DFC_NODE_PYTHON` → PATH 上的 `python3`。每个候选都要
    实际能加载节点运行时才算数：包内入口是薄启动器，解释器找不到 DFC 运行时
    时进程会立刻退出；与其拉起后再读日志猜，不如启动前用固定入口核实。
    部署侧应当把 `DFC_PYTHON` 写进 `conf/node.env`（`start.sh` 用的也是同一个
    解释器），否则 SSH 非登录 shell 的 `python3` 往往不是节点运行时。
    """
    candidates: list[str] = []
    for key in ("DFC_PYTHON", "DFC_NODE_PYTHON"):
        value = (env.get(key) or "").strip()
        if value:
            candidates.append(value)
    found = shutil.which("python3")
    if found:
        candidates.append(found)
    for candidate in candidates:
        if _python_imports_dfc(candidate, env):
            return candidate
    raise Failure(
        EXIT_NOT_INSTALLED,
        "找不到能加载 DFC 运行时的解释器：请在 conf/node.env 设置 DFC_PYTHON 指向节点运行时"
        "（start.sh 也用它启动组件），或把节点运行时放进 PATH",
    )


def component_argv(root: Path, component: str, env: dict[str, str]) -> list[str]:
    """组件的固定启动命令行（与 `start.sh` 的三种 `_start_*` 逐词对齐）。"""
    if component not in COMPONENTS:
        raise Failure(EXIT_USAGE, f"不认识的组件：{component}")
    if component == "nats":
        return [
            str(root / "bin" / _program_name("nats", "linux")),
            "-c",
            str(root / "conf" / "nats.conf"),
        ]
    source = BUNDLE_SOURCES[component]
    resolved = _resolve_component_python(env)
    entry = root / PY_DIR / source
    if not entry.is_file():
        raise Failure(
            EXIT_NOT_INSTALLED,
            f"{entry} 不存在：请先 install（start 只拉起已落位的程序，不安装）",
        )
    argv = [resolved, str(entry)]
    node_id = _node_id_for(root, env)
    if node_id:
        argv += ["--node-id", node_id]
    if component == "report":
        api_url = (env.get("DFC_REPORT_API_URL") or "").strip()
        if api_url:
            argv += ["--api-url", api_url]
        token_file = root / "conf" / "node.token"
        if token_file.is_file():
            argv += ["--token-file", str(token_file)]
    return argv


@dataclass(frozen=True)
class StartResult:
    """一次 `start` 的结果：`started` 或 `already_running`（verified no-op）。"""

    component: str
    status: str
    pid: int | None
    argv: tuple[str, ...]


def _write_lock_pid(lock: ExclusiveLock, pid: int) -> None:
    fd = lock.fd
    if fd is None:
        return
    payload = f"{pid}\n".encode("utf-8")
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        os.write(fd, payload)
        os.fsync(fd)
    except OSError:
        # pid 只是排障提示；写不进去不影响锁的有效性，也不该让组件起不来
        return


def _component_process_pids(root: Path, component: str) -> list[int]:
    """从 `/proc` 里找出「确实以本安装根运行」的组件进程（受信 OS 事实）。

    为什么不能只看运行锁：当前部署里 `start.sh` 拉起的 worker/report/nats 并不创建
    `run/<component>.lock`（只有 recover 自己拉起的才持有），所以锁为「未占」时
    仍可能有进程在跑。启动前如果不核实这一点，就会拉起第二个 nats/worker/report。
    只认 cmdline 里同时出现「本安装根的绝对路径」与组件特征串的进程；读不到的
    `/proc/<pid>/cmdline`（权限/竞态）一律跳过，不猜。
    """
    marker = {
        "nats": f"{root / 'bin' / 'nats-server'}",
        "worker": f"{root / 'py' / 'dfc_worker.py'}",
        "report": f"{root / 'py' / 'dfc_report.py'}",
    }.get(component, "")
    if not marker:
        return []
    pids: list[int] = []
    try:
        entries = os.listdir("/proc")
    except OSError:
        return []
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            raw = Path(f"/proc/{entry}/cmdline").read_bytes()
        except OSError:
            continue
        argv = [item.decode("utf-8", "replace") for item in raw.split(b"\0") if item]
        if any(marker == arg for arg in argv) or any(marker in arg for arg in argv):
            pids.append(int(entry))
    return pids


def start_component(
    cfg: Config,
    component: str,
    *,
    timeout: float | None = None,
    popen: Callable[..., Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.monotonic,
) -> StartResult:
    """拉起一个**已安装**的组件；已在运行记 verified no-op，绝不启第二实例。

    判活与 `stop` 用同一个事实源：`<root>/run/<component>.lock`。子进程通过
    `pass_fds` 继承锁的文件描述符，锁在进程整个生命周期内有效——父进程退出不影响，
    之后的 `probe_component`/`stop_component` 看到的就是这个 pid。
    """
    if component not in COMPONENTS:
        raise Failure(EXIT_USAGE, f"不认识的组件：{component}")
    if cfg.os_name != "linux":
        # Windows 上把进程做成「脱离父进程 + 独立会话」需要服务/作业对象；本版没做，
        # 宁可明确拒绝，也不留一个 status 看不见的野进程。
        raise Failure(
            EXIT_FAILED,
            "Windows 上的 start 尚未实现：请用服务管理器（WinSW）启动受管程序",
        )
    root = cfg.root
    require_ownership(cfg)

    supervisor = probe_supervisor(root)
    if supervisor.held:
        raise Failure(
            EXIT_FAILED,
            "本机有监管进程持有 node.lock：请先停监管（start.sh 已负责拉起组件，"
            "并持有各组件运行锁），避免同时跑两套进程",
        )

    before = probe_component(root, component, cfg.os_name)
    if before.lock_held:
        return StartResult(component, "already_running", before.pid, ())
    # 监管不在时，锁也可能为空（当前 start.sh 不建组件锁）：再从 /proc 核实一次，
    # 确认没有「本安装根的进程」在跑，避免拉起第二个实例。
    running_pids = _component_process_pids(root, component)
    if running_pids:
        return StartResult(component, "already_running", running_pids[0], ())

    program = root / "bin" / _program_name(component, cfg.os_name)
    if not program.is_file():
        raise Failure(EXIT_NOT_INSTALLED, f"{program} 不存在：请先 install（start 不安装）")
    if component == "nats" and not (root / "conf" / "nats.conf").is_file():
        raise Failure(EXIT_NOT_INSTALLED, f"{root / 'conf' / 'nats.conf'} 不存在：请先 install")

    env = component_environment(root)
    argv = component_argv(root, component, env)

    log_path = root / "logs" / COMPONENT_LOG_FILES[component]
    log_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = root / "run" / f"{component}.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    limit = DEFAULT_START_TIMEOUT if timeout is None else max(0.1, float(timeout))
    # worker 崩溃后，租约要等 TTL（90s）过期才能被新实例接管。这不是「失败」而
    # 是「稍后可以」，所以只在**租约被占**这一种原因上做有界等待；其它错误立即失败。
    lease_until = now() + LEASE_WAIT_SECONDS
    lease_attempts = 0
    lease_waited = 0.0
    while True:
        lock = acquire_lock(lock_path)
        if lock is None:
            # 与 before 探测之间被别的进程抢先：如实记 no-op，不启第二个
            after = probe_component(root, component, cfg.os_name)
            return StartResult(component, "already_running", after.pid, ())

        detached = False
        try:
            fd = lock.fd
            if fd is None:  # pragma: no cover - linux 分支外不会走到
                raise Failure(EXIT_FAILED, "运行锁没有可继承的文件描述符")
            os.set_inheritable(fd, True)
            with open(log_path, "ab") as sink:
                child = (popen or subprocess.Popen)(
                    argv,
                    cwd=str(root),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=sink,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    pass_fds=(fd,),
                    close_fds=True,
                )
            _write_lock_pid(lock, child.pid)
            # 锁随子进程走：父进程只关自己这份 fd，不 LOCK_UN
            lock.detach()
            detached = True
        except BaseException:
            if not detached:
                lock.release()
            raise

        deadline = now() + limit
        while True:
            code = child.poll()
            if code is not None:
                break
            if now() >= deadline:
                break
            sleep(0.1)
        if code is not None:
            tail = _log_tail(log_path)
            if _retryable_lease_exit(code) or _lease_held_detail(tail):
                # 租约 TTL 未到：组件本身在跑（它持锁），这里绝不抢占，只在双上限内等
                decision = _lease_retry_decision(
                    attempts=lease_attempts,
                    waited=lease_waited,
                    now=now(),
                    lease_until=lease_until,
                )
                if decision.retry:
                    pause = min(LEASE_PROBE_INTERVAL, max(0.1, lease_until - now()))
                    lease_attempts += 1
                    lease_waited += pause
                    sleep(pause)
                    continue
                raise Failure(
                    EXIT_FAILED,
                    _lease_failure_message(component, code, tail, decision),
                )
            raise Failure(
                EXIT_FAILED,
                f"{component} 启动后立即退出（退出码 {code}）：{tail}",
            )
        alive = probe_component(root, component, cfg.os_name)
        if not alive.lock_held:
            raise Failure(
                EXIT_FAILED,
                f"{component} 进程 {child.pid} 在 {limit:g} 秒内没有持有运行锁，已按失败处理",
            )
        return StartResult(component, "started", child.pid, tuple(argv))


_LEASE_HELD = re.compile(r"不抢租|租约.{0,60}持有")


def _lease_held_detail(detail: str) -> bool:
    """启动失败是否因为「另一个实例正持有该组件的租约」（唯一允许有界等待的原因）。"""
    return bool(_LEASE_HELD.search(detail))


class LeaseDecision(NamedTuple):
    """是否再等一轮租约：``retry`` 与给人看的原因。"""

    retry: bool
    reason: str


def _retryable_lease_exit(code: int | None) -> bool:
    """子进程退出码是否就是「租约被占」（角色合同里的 ``EXIT_LEASE``）。

    这是首选证据：日志可能还没落盘、被轮转或换了文件，而退出码是角色自己给出的结论。
    """
    return code is not None and int(code) == LEASE_HELD_EXIT


def _lease_retry_decision(
    *, attempts: int, waited: float, now: float, lease_until: float
) -> LeaseDecision:
    """是否再等一轮：次数上限与时间上限任一达标就收口，宁可报失败也不无限重启。"""
    if attempts >= LEASE_MAX_RETRIES:
        return LeaseDecision(False, f"已重试 {attempts} 次，达到次数上限 {LEASE_MAX_RETRIES} 次")
    if now >= lease_until:
        return LeaseDecision(
            False, f"已等待 {waited:g} 秒，达到等待上限 {LEASE_WAIT_SECONDS:g} 秒"
        )
    return LeaseDecision(True, "")


def _lease_failure_message(component: str, code: int, tail: str, decision: LeaseDecision) -> str:
    """租约占用收口时的错误：写清「不是成功」+ 持有者事实 + 日志尾，便于运维判因。"""
    return (
        f"{component} 启动失败：角色以退出码 {code}（租约被占用，非成功）退出，"
        f"持有者事实：{decision.reason}；"
        f"最后一次日志尾：{tail or '（空）'}"
    )


def _log_tail(path: Path, limit: int = 500) -> str:
    try:
        with open(path, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - limit))
            raw = handle.read().decode("utf-8", errors="replace")
    except OSError:
        return "（读不到启动日志）"
    lines = [line for line in raw.splitlines() if line.strip()]
    return lines[-1] if lines else "（启动日志为空）"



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


PINNED_INTERPRETER_ENV = "DFC_NODE_PYTHON"


def resolve_pinned_interpreter(
    os_name: str, *, env: dict[str, str] | None = None
) -> str:
    """把组件解释器**钉成绝对路径**（合同 :1767「固定解释器」）。

    为什么必须在 install 时定死：服务定义写的是 `<root>/bin/dfc-worker`，启动器里若还是
    `DFC_NODE_PYTHON` / PATH 上的 `python3`，那么「能不能起来」就取决于开机时的环境 ——
    systemd 单元没有登录 shell 的 PATH，OS 侧一重启就换了解释器，这不算可恢复的安装。

    顺序：`DFC_NODE_PYTHON` → `DFC_PYTHON` → PATH 上的 `python3`/`python`。一个都找不到就
    失败（装一个依赖环境变量的启动器等于没装），不做任何猜测。
    """
    environ = os.environ if env is None else env
    for key in (PINNED_INTERPRETER_ENV, "DFC_PYTHON"):
        explicit = (environ.get(key) or "").strip()
        if not explicit:
            continue
        path = Path(explicit)
        if path.is_file():
            return str(path.absolute())
        found = shutil.which(explicit)
        if found:
            return str(Path(found).absolute())
        raise Failure(
            EXIT_FAILED,
            f"{key}={explicit} 指向的解释器不存在；请先修正该环境变量再执行 install"
            "（启动器会写死这个绝对路径）",
        )
    names = ("python", "python3") if os_name == "windows" else ("python3", "python")
    for name in names:
        found = shutil.which(name)
        if found:
            return str(Path(found).absolute())
    raise Failure(
        EXIT_FAILED,
        "找不到可固定使用的 Python 解释器：请先设置 "
        f"{PINNED_INTERPRETER_ENV}（或 DFC_PYTHON）指向目标机上的 Python 3.8+ 绝对路径；"
        "启动器必须写死解释器，不能依赖开机时的 PATH —— 否则 OS 重启后组件可能起不来",
    )


def launcher_text(root: Path, entry: Path, os_name: str, *, interpreter: str = "") -> str:
    """组件入口启动器的内容：用**固定解释器**跑随包下发的脚本本体。

    `interpreter` 由 `resolve_pinned_interpreter` 在 install 时给出（绝对路径），写进启动器
    后就不再依赖 `DFC_NODE_PYTHON` 或 PAT 顺序；留空时保留旧的「由环境变量指定」写法，
    供只生成/打印的场景使用（那种场景不落盘，也不注册）。启动器里不写任何秘密。
    """
    if os_name == "windows":
        if interpreter:
            return (
                "@echo off\r\n"
                "rem DFC 节点组件入口：由 dfc-servicectl install 生成，不要手改。\r\n"
                f"rem 固定解释器：{interpreter}\r\n"
                f'"{interpreter}" "{entry}" %*\r\n'
                "exit /b %ERRORLEVEL%\r\n"
            )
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
    if interpreter:
        return (
            "#!/bin/sh\n"
            "# DFC 节点组件入口：由 dfc-servicectl install 生成，不要手改。\n"
            f"# 固定解释器：{interpreter}\n"
            f'exec "{interpreter}" "{entry}" "$@"\n'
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


def install_bundle_programs(
    source_dir: Path, root: Path, os_name: str, *, interpreter: str = ""
) -> list[str]:
    """把源包里的 `dfc_worker.py` / `dfc_report.py` 落成组件入口。

    返回相对安装目录的路径清单（写进归属记录的 `removable_programs`，卸载按它删）。
    源包里缺文件或是空文件就失败：契约 :1767 要求源包必须包含这两个入口，缺了就是
    制品不完整，装了也跑不起来，不能假装成功。

    `interpreter` 是 install 时钉住的解释器绝对路径（见 `resolve_pinned_interpreter`）：
    传进来就写死进启动器，不传则现场解析一次（两条写盘路径都不允许留下「开机看 PATH」）。
    """
    root = Path(root)
    py_dir = root / PY_DIR
    bin_dir = root / "bin"
    pinned = interpreter or resolve_pinned_interpreter(os_name)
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
            launcher_text(root, script, os_name, interpreter=pinned),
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
        "# 由 dfc-servicectl 生成的服务定义（§5.3-21：Linux 全生命周期 = 三个独立 systemd unit，\n"
        "# 不是整组自举脚本）。install 逐个 install -m 0644 落盘后 daemon-reload、enable、start，\n"
        "# 任一步失败整体回滚；uninstall 按相反顺序 stop → disable → 删 unit。\n"
        "# 开机自启由 install 的 systemctl enable 写入，卸载时 systemctl disable 撤销。\n"
        "# 进程退出由本文件的 Restart= 策略重拉，没有外部 watchdog。\n"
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
        "  <!-- 由 dfc-servicectl 生成（§5.3-21：Windows 全生命周期 = 三个独立 WinSW 服务，\n"
        "       不是整组计划任务）。install 逐个注册、显式持久启用并启动，任一步失败整体回滚；\n"
        "       uninstall 按相反顺序 stop → 撤启用 → 反注册。\n"
        "       startmode 保持 Manual（部署与运维.md:55：只写文件不自动拉起），开机自启由\n"
        "       install 的 sc.exe config start= auto 显式写入，卸载时改回 demand。\n"
        "       进程退出由本文件的 onfailure/resetfailure 重拉，没有外部 watchdog。 -->\n"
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
  <onfailure action="restart" delay="10 sec"/>
  <onfailure action="restart" delay="30 sec"/>
  <resetfailure>1 hour</resetfailure>
  <startmode>Manual</startmode>
</service>
"""
    worker = f"""<?xml version="1.0" encoding="utf-8"?>
<service>
{comment}  <id>dfc-worker</id>
  <name>DFC Node Worker</name>
  <description>DFC Node Worker (数织云 节点执行进程)</description>
  <executable>{bin_worker}</executable>
  <depend>dfc-nats</depend>
  <env name="PYTHONIOENCODING" value="utf-8"/>
  <workingdirectory>{root}</workingdirectory>
  <logpath>{logs}</logpath>
  <log mode="roll"/>
  <stoptimeout>60sec</stoptimeout>
  <onfailure action="restart" delay="10 sec"/>
  <onfailure action="restart" delay="30 sec"/>
  <resetfailure>1 hour</resetfailure>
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
  <onfailure action="restart" delay="10 sec"/>
  <onfailure action="restart" delay="30 sec"/>
  <resetfailure>1 hour</resetfailure>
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


# --------------------------------------------------------------------------- #
# D-174：单机自举 = 固定入口落位 + 可审计注册描述
#
# 设计判据：
# - docs/design/部署与运维.md:81 节点安装包必须带「平台启动入口」，Linux 固定
#   `start.sh`/`stop.sh`/`uninstall.sh`，Windows 用随包的固定生命周期入口；
# - 同文件 :97 install 必须在一次原操作里完成「固定入口落位 → 注册并持久启用 →
#   启动三组件」，只写文件/unit 不等于安装成功；
# - docs/design/可观测性.md:186：已正确运行按**幂等**核验成功，未知先对账、不重复拉起。
#
# 本节边界：**只落位随包入口文件、只生成描述**。一条 `sc`/`schtasks`/`systemctl`
# 都不在这里执行——注册由运维或固定 executor 在核验描述之后做（install 默认不启动）。
# --------------------------------------------------------------------------- #

#: 平台 → 固定生命周期入口（源包成员名 == 安装目录根下的文件名）。
LIFECYCLE_ENTRIES: dict[str, tuple[str, ...]] = {
    "linux": ("start.sh", "stop.sh", "uninstall.sh"),
    "windows": ("start.cmd", "stop.cmd", "uninstall.cmd"),
}

#: Windows 入口 `.cmd` 只是参数翻译层，逻辑在同目录 `dfc_node.ps1`：必须一起落位。
LIFECYCLE_SUPPORT: dict[str, tuple[str, ...]] = {"windows": ("dfc_node.ps1",)}

#: 服务依赖（= 启动顺序，与 START_ORDER 同源；WinSW 定义里写成 <depend>）。
WINSW_SERVICE_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "nats": (),
    "worker": ("dfc-nats",),
    "report": (),
}

#: 崩溃重拉策略（与 _windows_service_definitions 的 onfailure/resetfailure 同源）。
WINSW_RESTART_POLICY = "onfailure restart 10s→30s，resetfailure 1h"


def _under(path: str, root: str) -> bool:
    """``path`` 是否落在 ``root`` 之内（跨平台规范化；Windows 盘符不区分大小写）。"""
    if not path or not root:
        return False

    def norm(value: str) -> str:
        text = str(value).replace("\\", "/")
        while len(text) > 1 and text.endswith("/"):
            text = text[:-1]
        return text.lower() if re.match(r"^[a-zA-Z]:", text) else text

    candidate, base = norm(path), norm(root)
    return candidate == base or candidate.startswith(base + "/")


def _entry_path(root: str, name: str, os_name: str) -> str:
    return _svc_path(root, os_name, name)


def _linux_restart_policy(root: str) -> dict[str, str]:
    """从刚生成的 unit 里读回 `Restart=`/`RestartSec=`：自愈口径只有一份真源。"""
    policy: dict[str, str] = {}
    for filename, text in render_service_definitions(root, "linux").items():
        restart = delay = ""
        for line in text.splitlines():
            if line.startswith("Restart="):
                restart = line.split("=", 1)[1].strip()
            elif line.startswith("RestartSec="):
                delay = line.split("=", 1)[1].strip()
        policy[filename] = f"{restart}/{delay}s" if restart and delay else ""
    return policy


def winsw_exe_path(root: str, component: str) -> str:
    """WinSW 2.x 约定：可执行文件与同组件 XML 同名、同目录。"""
    return _svc_path(root, "windows", "services", f"{SERVICE_NAMES[component]}.exe")


def service_commands(root: str, os_name: str) -> dict[str, list[list[str]]]:
    """注册三组件的原子步骤（argv 逐条，不拼 shell）。

    Windows：``<id>.exe install`` → ``sc.exe config <id> start= auto``（持久启用）→
    ``<id>.exe start`` → ``<id>.exe status``（服务真在跑才算这一步成功）。
    Linux：unit 落 /etc/systemd/system → ``daemon-reload`` → ``enable`` → ``start`` →
    ``is-active --quiet``。
    """
    root = str(root)
    commands: dict[str, list[list[str]]] = {}
    if os_name == "windows":
        for name in START_ORDER:
            sid = SERVICE_NAMES[name]
            exe = winsw_exe_path(root, name)
            commands[name] = [
                [exe, "install"],
                ["sc.exe", "config", sid, "start=", "auto"],
                [exe, "start"],
                [exe, "status"],
            ]
    else:
        for name in START_ORDER:
            unit = f"{SERVICE_NAMES[name]}.service"
            commands[name] = [
                [
                    "install",
                    "-m",
                    "0644",
                    _svc_path(root, "linux", "services", unit),
                    f"/etc/systemd/system/{unit}",
                ],
                ["systemctl", "daemon-reload"],
                ["systemctl", "enable", unit],
                ["systemctl", "start", unit],
                ["systemctl", "is-active", "--quiet", unit],
            ]
    return commands


def unregistration_commands(root: str, os_name: str) -> dict[str, list[list[str]]]:
    """卸载 = 注册的反向原子步骤（按相反顺序，逐组件 stop → 撤启用 → 反注册）。"""
    root = str(root)
    commands: dict[str, list[list[str]]] = {}
    for name in reversed(list(START_ORDER)):
        if os_name == "windows":
            sid = SERVICE_NAMES[name]
            exe = winsw_exe_path(root, name)
            commands[name] = [
                [exe, "stop"],
                ["sc.exe", "config", sid, "start=", "demand"],
                [exe, "uninstall"],
            ]
        else:
            unit = f"{SERVICE_NAMES[name]}.service"
            commands[name] = [
                ["systemctl", "stop", unit],
                ["systemctl", "disable", unit],
                ["rm", "-f", f"/etc/systemd/system/{unit}"],
            ]
    return commands


@dataclass(frozen=True)
class ServiceStep:
    component: str
    argv: tuple[str, ...]

    @property
    def text(self) -> str:
        return " ".join(self.argv)


class CommandServiceOps:
    """默认实现：真的执行 sc / systemctl / WinSW；argv 逐条交给 OS，不给 shell。

    走模块内的 ``_run_command``（每次调用按模块全局解析），因此
    ``monkeypatch.setattr(servicectl, "_run_command", ...)`` 能拦住所有平台命令。
    """

    def __init__(self, timeout: float = 120.0) -> None:
        self.timeout = timeout

    def run(self, argv: Sequence[str]) -> tuple[int, str, str]:
        result = _run_command(list(argv), timeout=self.timeout)
        return result.code, result.out, result.err


def default_service_ops() -> Any:
    """没有注入执行器时用的真实实现（唯一一处真正动本机服务的地方）。"""
    return CommandServiceOps()


def _steps(commands: dict[str, list[list[str]]]) -> list[ServiceStep]:
    return [
        ServiceStep(component, tuple(argv))
        for component in commands
        for argv in commands[component]
    ]


def _missing_winsw(root: Path) -> list[str]:
    return [
        winsw_exe_path(str(root), name)
        for name in START_ORDER
        if not Path(winsw_exe_path(str(root), name)).is_file()
    ]


def _apply(
    steps: Sequence[ServiceStep], *, ops: Any, purpose: str
) -> tuple[list[ServiceStep], list[str]]:
    """逐条执行；任一失败立刻抛 Failure（附已完成的步骤与失败原文）。"""
    done: list[ServiceStep] = []
    for step in steps:
        code, out, err = ops.run(step.argv)
        tail = (err or out or "").strip().splitlines()[-1:] or [""]
        print(f"  {purpose} {step.component}：{step.text} → 退出码 {code}")
        if code != 0:
            raise Failure(
                EXIT_FAILED,
                f"{purpose} 失败：{step.component} 的 `{step.text}` 退出码 {code}"
                + (f"（{tail[0]}）" if tail[0] else "")
                + f"；已完成的步骤：{'、'.join(item.text for item in done) or '无'}",
            )
        done.append(step)
    return done, [step.text for step in done]


def register_services(root: Path, os_name: str, *, ops: Any = None) -> dict[str, Any]:
    """注册 + 持久启用 + 启动三组件；失败时反向回滚已注册项，再抛 Failure。"""
    ops = default_service_ops() if ops is None else ops
    if os_name == "windows":
        missing = _missing_winsw(root)
        if missing:
            # fail closed：缺 WinSW 可执行文件就不注册，绝不退回计划任务
            raise Failure(
                EXIT_FAILED,
                "缺少 WinSW 可执行文件，拒绝注册（§5.3-21 只有三个独立 WinSW 服务这一条路）："
                + "、".join(missing),
            )
    steps = _steps(service_commands(root, os_name))
    try:
        done, executed = _apply(steps, ops=ops, purpose="注册")
    except Failure as exc:
        # 任一步失败：按相反顺序回滚已注册项，失败原因里带上「实际撤掉了什么」
        rolled = rollback_services(root, os_name, ops=ops)
        raise Failure(
            exc.code,
            f"{exc.message}；已按相反顺序回滚：{'、'.join(rolled) or '无可回滚项'}",
        ) from exc
    return {"executed": executed, "components": list(START_ORDER), "rolled_back": [], "ok": True}


def rollback_services(root: Path, os_name: str, *, ops: Any = None) -> list[str]:
    """反向回滚（忽略单步失败，把实际结果回给调用方）。"""
    ops = default_service_ops() if ops is None else ops
    if os_name == "windows" and _missing_winsw(root):
        return []
    executed: list[str] = []
    for step in _steps(unregistration_commands(root, os_name)):
        code, out, err = ops.run(step.argv)
        executed.append(f"{step.text} → 退出码 {code}")
    return executed


def unregister_services(root: Path, os_name: str, *, ops: Any = None) -> dict[str, Any]:
    """uninstall 的反向：停 → 撤启用 → 反注册；失败抛 Failure（不静默留半撤状态）。"""
    ops = default_service_ops() if ops is None else ops
    if os_name == "windows" and _missing_winsw(root):
        return {"executed": [], "skipped": "缺少 WinSW 可执行文件：本安装从未注册过服务"}
    steps = _steps(unregistration_commands(root, os_name))
    executed: list[str] = []
    for step in steps:
        code, out, err = ops.run(step.argv)
        executed.append(f"{step.text} → 退出码 {code}")
        if code != 0:
            raise Failure(
                EXIT_FAILED,
                f"撤服务失败：{step.component} 的 `{step.text}` 退出码 {code}；"
                f"已完成：{'、'.join(executed)}",
            )
    return {"executed": executed, "skipped": None}


def render_bootstrap_plan(root: str, os_name: str) -> dict[str, Any]:
    """生成「L1 自举注册描述」：开机触发、失败重试节流、日志落地、重复启动策略。

    返回的是纯数据（可直接序列化成 `services/bootstrap.json` 供审计），其中的命令
    只是**待人工核验后执行**的描述文本，本模块不会执行它们。
    """
    root = str(root)
    entries = {
        "start": _entry_path(root, LIFECYCLE_ENTRIES[os_name][0], os_name),
        "stop": _entry_path(root, LIFECYCLE_ENTRIES[os_name][1], os_name),
        "uninstall": _entry_path(root, LIFECYCLE_ENTRIES[os_name][2], os_name),
    }
    logs = _svc_path(root, os_name, "logs")
    if os_name == "windows":
        services = [
            {
                "component": name,
                "id": SERVICE_NAMES[name],
                "definition": _svc_path(root, "windows", "services", f"{SERVICE_NAMES[name]}.xml"),
                "winsw_exe": winsw_exe_path(root, name),
                "depends": list(WINSW_SERVICE_DEPENDENCIES[name]),
                "startmode": "Manual（模板）+ install 显式 sc.exe config start= auto（持久启用）",
                "log_dir": logs,
                "restart": WINSW_RESTART_POLICY,
            }
            for name in START_ORDER
        ]
        commands = service_commands(root, "windows")
        registration = {
            "mode": "winsw_services",
            "definition": services[0]["definition"],
            "services": services,
            "commands": [
                " ".join(argv) for name in START_ORDER for argv in commands[name]
            ],
        }
        self_heal = {
            "mechanism": "winsw",
            "boot_trigger": "sc.exe config <id> start= auto（三个 WinSW 服务开机自启；不使用计划任务）",
            "restart": {SERVICE_NAMES[name]: WINSW_RESTART_POLICY for name in START_ORDER},
            "duplicates": "服务 id 单实例：重复 install 幂等，第二个实例由 SCM 拒绝",
            "systemd_units": {},
        }
    else:
        units = [f"{SERVICE_NAMES[name]}.service" for name in COMPONENTS]
        commands = [
            f"sudo cp {_svc_path(root, 'linux', 'services', unit)} /etc/systemd/system/{unit}"
            for unit in units
        ]
        commands += [
            "sudo systemctl daemon-reload",
            "sudo systemctl enable --now " + " ".join(units),
            "systemctl is-enabled " + " ".join(units),
        ]
        registration = {
            "mode": "systemd",
            "definition": _svc_path(root, "linux", "services", "dfc-nats.service"),
            "commands": commands,
            "alternates": [],
        }
        self_heal = {
            "mechanism": "systemd",
            "boot_trigger": "systemctl enable（WantedBy=multi-user.target）",
            "restart": {},
            "duplicates": "入口自身的全寿命排他锁 run/node.lock",
            "systemd_units": _linux_restart_policy(root),
        }
        self_heal["restart"] = dict(self_heal["systemd_units"])
    return {
        "platform": os_name,
        "install_dir": root,
        "order": list(START_ORDER),
        "entries": entries,
        "log_dir": logs,
        "registration": registration,
        "self_heal": self_heal,
        "entry_lock": _svc_path(root, os_name, "run", "node.lock"),
        "note": (
            "本描述就是 install 的执行口径：注册、持久启用、启动按 registration.commands "
            "逐条执行并以退出码判定成败；本文件本身不执行命令"
        ),
    }


def _absolute_tokens(command: str) -> list[str]:
    """命令里按空白切出来的绝对路径词元（`C:/x` 与 `/x` 都算），去掉引号。"""
    found: list[str] = []
    for raw in command.split():
        token = raw.strip("'\"")
        if token.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", token):
            found.append(token)
    return found


def bootstrap_problems(plan: dict[str, Any]) -> list[str]:
    """自检注册描述：结构、路径越界、命令串联、自愈与重复启动策略缺一不可。"""
    problems: list[str] = []
    platform = plan.get("platform")
    root = str(plan.get("install_dir") or "")
    if platform not in ("linux", "windows"):
        problems.append(f"平台口径不认识：{platform!r}")
    if list(plan.get("order") or []) != list(START_ORDER):
        problems.append(f"启动顺序必须是 {list(START_ORDER)}")
    entries = plan.get("entries") or {}
    for key in ("start", "stop", "uninstall"):
        path = str(entries.get(key) or "")
        if not path:
            problems.append(f"缺少固定入口：{key}")
        elif not _under(path, root):
            problems.append(f"固定入口 {key} 不在安装目录内：{path}")
    if not _under(str(plan.get("log_dir") or ""), root):
        problems.append(f"日志目录不在安装目录内：{plan.get('log_dir')!r}")
    registration = plan.get("registration") or {}
    commands = [str(command) for command in (registration.get("commands") or [])]
    if not commands:
        problems.append("没有生成任何注册命令")
    for command in commands:
        if any(token in command for token in ("&&", ";", "|", "`", "$(", "\n")):
            problems.append(f"注册命令含命令串联/替换，不能作为可审计的原子步骤：{command}")
        if platform != "linux":
            continue
        for absolute in _absolute_tokens(command):
            if not _under(absolute, root) and not absolute.startswith("/etc/systemd/system/"):
                problems.append(f"注册命令引用了安装目录外的绝对路径：{absolute}（{command}）")
    if platform == "windows":
        if registration.get("mode") != "winsw_services":
            problems.append(
                "Windows 注册描述必须是三个独立 WinSW 服务（mode=winsw_services），"
                f"不接受 {registration.get('mode')!r}"
            )
        services = registration.get("services") or []
        if [item.get("component") for item in services] != list(START_ORDER):
            problems.append(f"Windows 服务清单必须是 {list(START_ORDER)}")
        for item in services:
            definition = str(item.get("definition") or "")
            if not _under(definition, root):
                problems.append(f"服务定义不在安装目录内：{definition!r}")
            if not _under(str(item.get("winsw_exe") or ""), root):
                problems.append(f"WinSW 可执行文件不在安装目录内：{item.get('winsw_exe')!r}")
        joined = "\n".join(commands)
        for banned in ("schtasks", "BootTrigger", "dfc-node-boot"):
            if banned in joined:
                problems.append(f"Windows 注册描述仍保留计划任务口径 {banned!r}（§5.3-21 零兼容）")
        for name in START_ORDER:
            sid = SERVICE_NAMES[name]
            exe = SERVICE_NAMES[name] + ".exe"
            if not any(command.rstrip() == f"{exe} install" or command.rstrip().endswith(f"{exe} install") for command in commands):
                problems.append(f"{sid} 缺少 install 步骤（服务未注册）")
            if not any(f"sc.exe config {sid} start= auto" in command for command in commands):
                problems.append(f"{sid} 缺少持久启用（sc.exe config {sid} start= auto）")
            if not any(command.rstrip().endswith(f"{exe} start") for command in commands):
                problems.append(f"{sid} 缺少 start 步骤（注册后未启动）")
        self_heal = plan.get("self_heal") or {}
        if self_heal.get("mechanism") != "winsw":
            problems.append(
                f"Windows 自愈必须由 WinSW 的 onfailure 策略承担（mechanism={self_heal.get('mechanism')!r}）"
            )
        restart = self_heal.get("restart") or {}
        for name in START_ORDER:
            sid = SERVICE_NAMES[name]
            if not restart.get(sid):
                problems.append(f"{sid} 缺少崩溃重拉策略（onfailure/resetfailure）")
        if "start= auto" not in str(self_heal.get("boot_trigger") or ""):
            problems.append("Windows 开机自启必须写进 sc.exe config start= auto（不能用计划任务）")
    else:
        if not any("systemctl enable" in command for command in commands):
            problems.append("Linux 注册描述缺少 systemctl enable（开机不会自举）")
        units = (plan.get("self_heal") or {}).get("systemd_units") or {}
        if not units:
            problems.append("Linux 自愈缺少 unit 的 Restart= 策略")
        for unit, value in units.items():
            if not value:
                problems.append(f"{unit} 的 Restart=/RestartSec= 缺失（崩溃后不会重拉）")
    return problems


def validate_bootstrap_plan(plan: dict[str, Any]) -> None:
    problems = bootstrap_problems(plan)
    if problems:
        raise Failure(
            EXIT_FAILED,
            "自举注册描述自检未通过，已在写入前中止：\n  - " + "\n  - ".join(problems),
        )


def format_bootstrap_plan(plan: dict[str, Any]) -> list[str]:
    """把注册描述排成人工核验用的行（install 与 `--print` 共用同一份输出）。"""
    registration = plan["registration"]
    self_heal = plan["self_heal"]
    lines = [
        f"自举注册描述（{plan['platform']}）：{registration['mode']}；定义 {registration['definition']}",
        f"  启动顺序：{' → '.join(plan['order'])}",
    ]
    for key, label in (("start", "启动"), ("stop", "停止"), ("uninstall", "卸载")):
        lines.append(f"  固定入口·{label}：{plan['entries'][key]}")
    lines.append(f"  日志落地：{plan['log_dir']}（入口把组件输出重定向到这里）")
    lines.append(f"  开机触发：{self_heal['boot_trigger']}")
    restart = self_heal['restart']
    if isinstance(restart, dict) and restart:
        lines.append("  失败重试节流：")
        lines.extend(f"    {key}：{value}" for key, value in restart.items())
    else:
        lines.append(f"  失败重试节流：{restart}")
    lines.append(f"  重复启动：{self_heal['duplicates']}")
    lines.append("  注册命令（install 按此顺序逐条执行，按退出码判定成败）：")
    lines.extend(f"    {command}" for command in registration["commands"])
    lines.append(f"  {plan['note']}")
    return lines


def write_bootstrap_description(root: Path, os_name: str, plan: dict[str, Any]) -> list[str]:
    """落注册描述到 `<root>/services`：计划任务定义（Windows）+ bootstrap.json（两平台）。"""
    directory = Path(root) / "services"
    directory.mkdir(parents=True, exist_ok=True)
    written: list[str] = []
    # §5.3-21 零兼容：Windows 只留服务定义（services/dfc-*.xml）与 bootstrap.json，
    # 不再生成计划任务 XML，也不保留任何计划任务回落。
    _atomic_write_text(
        directory / "bootstrap.json",
        json.dumps(plan, ensure_ascii=False, indent=2) + "\n",
        mode=0o644,
    )
    written.append("services/bootstrap.json")
    return written


def install_budget_module(source_dir: Path, root: Path) -> list[str]:
    """把随包的 `dfc_budget.py` 落到 `<root>/py/`，返回写进归属记录的相对路径。

    该模块自己的 docstring 写明「随源包下发到 `<root>/py/dfc_budget.py`」，`_load_budget_module`
    也只认这个位置：缺了它 install/start/stop 的 `installed`/`registered`/`enabled` 意图永远
    落不了账，「注册/启用」就只能退回「看进程在不在」。所以与两个随包入口一样 fail closed：
    源包缺文件说明制品不完整，装了也记不了账，不能假装成功。
    """
    root = Path(root)
    source = Path(source_dir) / BUDGET_SOURCE
    payload = source.read_bytes() if source.is_file() else None
    if not payload:  # 摊平目录里没有：回源包原包找
        payload = _bundle_member_bytes(source_dir, BUDGET_SOURCE)
    if not payload:
        raise Failure(
            EXIT_ARTIFACT,
            f"制品包不完整：{source} 不存在或是空文件，源包里也没有 {BUDGET_SOURCE}"
            "（§5.3-12/§5.3-21 要求随包下发意图预算模块）；请用 deploy/node-source/"
            "gen_manifest.py 重新生成源包后再安装",
        )
    py_dir = root / PY_DIR
    py_dir.mkdir(parents=True, exist_ok=True)
    _atomic_write_bytes(py_dir / BUDGET_SOURCE, payload, mode=0o644)
    return [f"{PY_DIR}/{BUDGET_SOURCE}"]


def install_lifecycle_entries(
    source_dir: Path, root: Path, os_name: str
) -> tuple[list[str], list[str]]:
    """把随包固定入口落位到安装根（D-174 ②），返回 ``(已落位, 缺失)``。

    只落文件、不改权限语义之外的东西，也不注册。旧源包可能没带入口：此时**不静默**，
    把缺失名返回给调用方，由 install 打出来（是否必须硬失败见报告「设计待澄清」）。
    磁盘上没有的成员回原包（`node-source/*.tar.gz`）里取一次，与配置模板同一口径。
    """
    root = Path(root)
    names = list(LIFECYCLE_ENTRIES.get(os_name, ())) + list(LIFECYCLE_SUPPORT.get(os_name, ()))
    placed: list[str] = []
    missing: list[str] = []
    for name in names:
        payload: bytes | None = None
        source = Path(source_dir) / name
        if source.is_file():
            try:
                payload = source.read_bytes()
            except OSError:
                payload = None
        if not payload:
            payload = _bundle_member_bytes(Path(source_dir), name)
        if not payload:
            missing.append(name)
            continue
        _atomic_write_bytes(root / name, payload, mode=0o644 if os_name == "windows" else 0o755)
        placed.append(name)
    return placed, missing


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
    interpreter: str = "",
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
    if interpreter:
        # 固定解释器：写进启动器的那条绝对路径，随归属记录一起可审计（合同「固定解释器」）。
        record["interpreter"] = interpreter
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


def _protect_conf_dir(root: Path, os_name: str) -> None:
    """收紧 `conf/` 目录权限：这里放的是受保护配置（nats.conf 与 node.token）。

    POSIX 上设 0700（只对安装账号可读写）；文件本身由各自写入点控制（0600）。Windows 的
    ACL 由安装账号与服务账户决定，本工具不改（改 ACL 要管理员，且超出「写文件」边界）。
    """
    if os_name == "windows":
        return
    directory = Path(root) / "conf"
    try:
        os.chmod(directory, 0o700)
    except OSError as err:
        raise Failure(
            EXIT_FAILED,
            f"无法收紧 {directory} 的权限（{err.strerror or err}）：受保护配置必须只对安装账号"
            "可读，已在写入服务定义前中止安装",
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


#: 逐组件意图视图的兜底（旧包没有 py/dfc_budget.py，或状态文件坏了）
INTENT_UNMANAGED = "unmanaged"


def _intent_view(module: Any, root: Path, component: str) -> dict[str, Any]:
    """读一个组件的意图视图；读不到时三项都返回 ``None``，不假装「已启用/未启用」。"""
    fallback = {
        "installed": None,
        "registered": None,
        "enabled": None,
        "intent_revision": None,
        "state": INTENT_UNMANAGED,
    }
    if module is None:
        return fallback
    try:
        view = module.intent(Path(root), component)
    except Exception:  # noqa: BLE001 - 只读查询失败不能把 status 弄崩
        return fallback
    return {
        "installed": view.get("installed"),
        "registered": view.get("registered"),
        "enabled": view.get("enabled"),
        "intent_revision": view.get("intent_revision") or None,
        "state": view.get("state") or INTENT_UNMANAGED,
    }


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
    budget = _load_budget_module(root)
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

    # 逐组件持久意图（部署与运维.md §2.1.1）：installed 不推出 enabled，「只写了 unit
    # 文件」必须表现为 registered=false，不能算安装闭合。单独成表而不是塞进
    # components[name]：后者的三键形状是既有调用方依赖的契约，不能夹带。
    # 只有真的写过意图记录（state != unmanaged）才出现这张表，没有记录就不加键。
    intents: dict[str, Any] = {}
    if installed:
        for name in COMPONENTS:
            view = _intent_view(budget, root, name)
            if view.get("state") == INTENT_UNMANAGED:
                continue
            intents[name] = {
                "installed": view["installed"],
                "registered": view["registered"],
                "enabled": view["enabled"],
                "intent_state": view["state"],
                "intent_revision": view["intent_revision"],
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
    if intents:
        # 同上：没有意图记录（旧包或尚未 install 落账）时不加这个键。
        payload["intents"] = intents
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
        intent = (payload.get("intents") or {}).get(name)
        if intent is None and not payload["installed"]:
            intent = {"intent_state": "not_installed"}
        lines.append(f"  {name}：{text}；{_intent_text(intent or {})}")
    if payload["installed"]:
        lines.extend(format_acceptance(status_acceptance(payload)))
    else:
        lines.append(
            "装好判定：partial missing=installed,registered,enabled,running,first_report,ready"
        )
    lines.append("受保护数据：install/uninstall 都不会删除 conf 与 data（含 NATS store）")
    return "\n".join(lines)


def _intent_text(item: dict[str, Any]) -> str:
    """逐组件意图的一句话：未注册 / 已注册未启用 / 已启用 / 意图未知。"""
    state = item.get("state") or item.get("intent_state") or INTENT_UNMANAGED
    if state == "not_installed":
        return "意图：未安装"
    if state == INTENT_UNMANAGED:
        return "意图：未知（本安装没有 py/dfc_budget.py，无法判定注册与启用）"
    if state == "unregistered":
        return "意图：未注册（只写了服务定义文件，OS 侧未注册、未启用）"
    if state == "disabled":
        return "意图：已注册、已停用（停用优先，不自动拉起）"
    return "意图：已启用"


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
    if cfg.print_only:
        return _install_print(cfg)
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
    # 固定解释器：落启动器之前就定死，写进 bin/dfc-worker|dfc-report 并记入归属记录。
    # 这样 OS 侧开机（无登录 shell 的 PATH）与「谁执行 start」都拿到同一个解释器。
    interpreter = resolve_pinned_interpreter(cfg.os_name)
    placed = install_bundle_programs(
        check.nats_root, cfg.root, cfg.os_name, interpreter=interpreter
    )
    # §5.3-12/§5.3-21：意图预算模块必须随包落位，否则 installed/registered/enabled
    # 永远落不了账（`_load_budget_module` 只认 <root>/py/dfc_budget.py）。
    placed += install_budget_module(check.nats_root, cfg.root)
    # D-174 ②：随包的固定生命周期入口必须落到安装根；只落文件，不注册
    entries_placed, entries_missing = install_lifecycle_entries(
        check.nats_root, cfg.root, cfg.os_name
    )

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

    # 受保护配置：conf/ 只对安装账号可读写（在写服务定义之前收紧，失败即中止）
    _protect_conf_dir(cfg.root, cfg.os_name)
    service_files = write_service_definitions(cfg.root, cfg.os_name)
    # D-174 ①/③：自举注册描述（开机触发 / 重试节流 / 日志落地）先自检再落盘
    plan = render_bootstrap_plan(str(cfg.root), cfg.os_name)
    validate_bootstrap_plan(plan)
    bootstrap_files = write_bootstrap_description(cfg.root, cfg.os_name, plan)
    service_files = service_files + bootstrap_files
    record = _build_record(
        cfg, existing, check, service_files, placed + entries_placed, interpreter=interpreter
    )
    _write_record(cfg.root, record)

    # §5.3-21 / §88-3：install = 注册服务 + 持久启用 + 启动，任一步失败整体回滚。
    # 意图按实际结果落账（注册/启用的真假由 OS 命令的退出码决定，不由「写了文件」推定）。
    revision = intent_revision_for("install")
    registration: dict[str, Any] = {"executed": [], "components": [], "skipped": None}
    if entries_missing:
        # fail closed：随包入口没落位就注册，只会得到一个起不来的服务
        registration["skipped"] = "固定入口缺失：" + "、".join(entries_missing)
    else:
        try:
            registration = register_services(cfg.root, cfg.os_name, ops=cfg.service_ops)
        except Failure as exc:
            for name in COMPONENTS:
                record_component_intent(
                    cfg.root,
                    name,
                    installed=True,
                    registered=False,
                    enabled=False,
                    intent_revision=f"{revision}/{name}",
                )
            print(f"服务注册失败（已回滚）：{exc.message}")
            raise
    registered = bool(registration.get("components"))
    intents = {
        name: record_component_intent(
            cfg.root,
            name,
            installed=True,
            registered=registered,
            enabled=registered,
            intent_revision=f"{revision}/{name}",
        )
        for name in COMPONENTS
    }

    print(f"已安装到 {cfg.root}")
    print(f"  程序：{target}（nats-server v{check.version}，sha256 {check.digest}）")
    print(f"  组件入口：{', '.join(placed)}（随包下发的 dfc_worker.py / dfc_report.py 已落位）")
    print(
        f"  固定解释器：{interpreter}"
        f"（已写死进 bin/{_program_name('worker', cfg.os_name)} 与 "
        f"bin/{_program_name('report', cfg.os_name)}；OS 开机不依赖 PATH 与 DFC_NODE_PYTHON）"
    )
    print(f"  配置：{conf_path}（{'已写入，server_name 请按机器改' if conf_written else '已存在，保持不变'}）")
    print(f"  服务定义：{len(service_files)} 个 → {', '.join(service_files)}")
    if registration.get("skipped"):
        print(f"  服务注册：未注册（{registration['skipped']}）")
    else:
        print(
            f"  服务注册：已注册并启动 {len(registration.get('components') or [])} 个组件"
            f"（{'、'.join(SERVICE_NAMES[name] for name in START_ORDER)}）"
        )
    for line in registration.get("executed") or []:
        print(f"    · {line}")
    print(
        "  固定入口："
        + (f"{', '.join(entries_placed)}（已落位到安装根，未注册）" if entries_placed else "（源包未带任何入口）")
    )
    if entries_missing:
        print(
            f"  固定入口缺失：{', '.join(entries_missing)}（随包 node-source 里没有这些文件；"
            "自举链不完整，需由运维把发行包入口放到位后再注册）"
        )
    if all(intents.get(name) is not None for name in COMPONENTS):
        print(
            f"  逐组件意图：已落账（installed=true、registered={str(registered).lower()}、"
            f"enabled={str(registered).lower()}；意图修订 {revision}）"
            "——注册与启用以服务命令退出码为准"
        )
    else:
        print("  逐组件意图：未落账（本包缺少 py/dfc_budget.py，无法记录注册与启用意图）")
    print(f"  受保护数据：{cfg.root / 'data'}（install/uninstall 都不删除）")
    print(f"  归属记录：{ownership_path(cfg.root)}")
    for line in format_acceptance(install_acceptance(cfg)):
        print(line)
    for line in format_bootstrap_plan(plan):
        print(line)
    print(
        "服务由 OS 监管：三个独立 WinSW 服务（dfc-nats / dfc-worker / dfc-report），"
        "开机自启与崩溃重拉写进服务配置；stop 顺序 "
        f"{' → '.join(COMPONENTS)}，uninstall 反向撤注册"
    )
    return EXIT_OK


def _install_print(cfg: Config) -> int:
    """`install --print`：只生成并打印自举注册描述，落盘零副作用。

    设计（部署与运维.md:97）要求 install 在一次原操作里完成「固定入口落位 → 注册 →
    启动」，而真实注册是 OS 侧动作；测试与评审不能真的注册服务，所以把那份描述以
    确定性形式交出来（Windows 附带三份 WinSW 服务定义全文），并在打印前逐项自检。
    """
    plan = render_bootstrap_plan(str(cfg.root), cfg.os_name)
    validate_bootstrap_plan(plan)
    print(f"自举注册描述干跑（{cfg.os_name}，安装目录 {cfg.root}）")
    for line in format_bootstrap_plan(plan):
        print(line)
    names = list(LIFECYCLE_ENTRIES.get(cfg.os_name, ())) + list(
        LIFECYCLE_SUPPORT.get(cfg.os_name, ())
    )
    print(f"  待落位固定入口：{', '.join(names)}（源取随包 node-source，install 时落到安装根）")
    if cfg.os_name == "windows":
        definitions = render_service_definitions(str(cfg.root), "windows")
        for name in START_ORDER:
            service = SERVICE_NAMES[name]
            print(f"  WinSW 服务定义全文：services/{service}.xml")
            for line in definitions[f"{service}.xml"].splitlines():
                print(f"    {line}")
    print(
        "干跑：未校验制品、未建目录、未写任何文件、未注册、未启动"
        "（不含任何 sc / systemctl / WinSW 调用）"
    )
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
    # 停用优先：显式停止就把启用意图写成 false，节点下次开机/监管恢复不自动拉起，
    # 但不动恢复预算与已锁存状态（那是 recover 的职责）。
    revision = intent_revision_for("stop")
    written = [
        name
        for name in components
        if record_component_intent(
            cfg.root,
            name,
            enabled=False,
            intent_revision=f"{revision}/{name}",
        )
        is not None
    ]
    if written:
        print(f"启用意图：{'、'.join(written)} 记为停用（enabled=false，意图修订 {revision}）")
    else:
        print("启用意图：未落账（本包缺少 py/dfc_budget.py），停用意图无法持久记录")
    print("未删除任何程序、配置或数据")
    return EXIT_OK


BUDGET_SOURCE = "dfc_budget.py"


def _load_budget_module(root: Path):
    """加载安装目录里随包下发的 ``py/dfc_budget.py``；没有就返回 ``None``（旧包）。"""
    path = Path(root) / PY_DIR / BUDGET_SOURCE
    if not path.is_file():
        return None
    try:
        spec = importlib.util.spec_from_file_location("dfc_budget", path)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    except Exception:  # noqa: BLE001 - 预算模块坏了不能反过来挡住已经成功的启动
        return None


def clear_component_budget(
    root: Path,
    component: str,
    *,
    actor_id: str = "",
    operation_id: str = "",
) -> dict[str, Any] | None:
    """把一次**显式**手工 start 记成故障预算的清除事件（部署与运维.md §2.1.1）。

    只清被请求的组件，其它组件的失败次数与锁存原样保留；模块缺失或异常返回
    ``None``，不影响已经成功的启动结果（启动是不是成功由进程事实判定，不由记账判定）。
    """
    module = _load_budget_module(root)
    if module is None:
        return None
    try:
        return module.clear(
            Path(root),
            component,
            source="manual_operation",
            actor_id=actor_id,
            operation_id=operation_id,
        )
    except Exception:  # noqa: BLE001
        return None


#: 人工 recover 的发起者与原操作：由 node 侧鉴权后的操作执行器注入，不从命令行读，
#: 免得不带操作的本地调用把自己伪装成一次已鉴权的人工恢复。
ENV_ACTOR_ID = "DFC_ACTOR_ID"
ENV_OPERATION_ID = "DFC_OPERATION_ID"


def _operation_context(env: dict[str, str] | None = None) -> tuple[str, str]:
    """返回 ``(actor_id, operation_id)``；没有就都是空串（如实为空，不编造身份）。"""
    source = os.environ if env is None else env
    return (source.get(ENV_ACTOR_ID, "") or "", source.get(ENV_OPERATION_ID, "") or "")


def intent_revision_for(action: str, *, token: str | None = None) -> str:
    """意图修订：每次写意图都换一个新修订，供节点侧判定「这条意图是不是旧的」。"""
    suffix = token or uuid.uuid4().hex[:12]
    return f"{action}@{_utcnow()}#{suffix}"


def record_component_intent(
    root: Path,
    component: str,
    *,
    intent_revision: str,
    enabled: bool | None = None,
    installed: bool | None = None,
    registered: bool | None = None,
    actor_id: str = "",
    operation_id: str = "",
) -> dict[str, Any] | None:
    """把一次生命周期动作写进逐组件持久意图；模块缺失/异常返回 ``None``。

    写失败绝不能反过来判「启动失败」（进程事实优先），但调用方会看到 ``None`` 并在输出里
    说明「意图未落账」，不静默假装已启用。
    """
    module = _load_budget_module(root)
    if module is None:
        return None
    try:
        return module.set_intent(
            Path(root),
            component,
            enabled=enabled,
            installed=installed,
            registered=registered,
            intent_revision=intent_revision,
            actor_id=actor_id,
            operation_id=operation_id,
        )
    except Exception:  # noqa: BLE001 - 记账失败不改变已经发生的进程事实
        return None


def read_component_intent(root: Path, component: str) -> dict[str, Any] | None:
    """读逐组件意图视图；模块缺失/异常返回 ``None``（旧包或状态文件坏了）。"""
    module = _load_budget_module(root)
    if module is None:
        return None
    try:
        return module.intent(Path(root), component)
    except Exception:  # noqa: BLE001
        return None


#: 「装好」判定项（交接表 §5.3-12：注册、启用、真实进程身份、preflight、首次被接收的
#: 报告/心跳及 ready 缺一不可）。本工具只能给出本机事实；控制面事实一律 ``None``，
#: 表示 unknown——unknown 绝不等于 PASS。
ACCEPTANCE_STEPS: tuple[str, ...] = (
    "installed",
    "registered",
    "enabled",
    "running",
    "first_report",
    "ready",
)


def _acceptance_row(steps: dict[str, Any], *, intent_recorded: bool, component: str) -> dict[str, Any]:
    missing = [step for step in ACCEPTANCE_STEPS if steps.get(step) is not True]
    return {
        "component": component,
        "steps": steps,
        "missing": missing,
        "complete": not missing,
        "intent_recorded": intent_recorded,
    }


def component_acceptance(root: Path, component: str, os_name: str) -> dict[str, Any]:
    """单个组件的装好判定：能观测的给事实，观测不到的给 ``None``（不猜、不 PASS）。"""
    view = read_component_intent(root, component) or {}
    state = probe_component(root, component, os_name)
    pids = _component_process_pids(root, component) if os_name != "windows" else []
    steps: dict[str, Any] = {
        "installed": bool(view.get("installed")) and state.program_present,
        "registered": bool(view.get("registered")),
        "enabled": bool(view.get("enabled")),
        "running": bool(state.lock_held or state.pid is not None or pids),
        # 首份被接收的报告/心跳与 ready 是控制面（准入、组件状态）的事实，本机看不到
        "first_report": None,
        "ready": None,
    }
    return _acceptance_row(steps, intent_recorded=bool(view), component=component)


def status_acceptance(payload: dict[str, Any]) -> dict[str, Any]:
    """从 ``status --json`` 的同一份事实算判定（人读视图用，不另做一次采集）。"""
    components: dict[str, Any] = {}
    for name in COMPONENTS:
        item = payload["components"][name]
        view = (payload.get("intents") or {}).get(name)
        known = view is not None and view.get("state") != INTENT_UNMANAGED
        steps = {
            "installed": bool(payload["installed"]) and bool(item["program_present"]),
            "registered": bool(known and view.get("registered")),
            "enabled": bool(known and view.get("enabled")),
            "running": bool(item["lock_held"] or item["pid"] is not None),
            "first_report": None,
            "ready": None,
        }
        components[name] = _acceptance_row(steps, intent_recorded=bool(known), component=name)
    missing = sorted({step for row in components.values() for step in row["missing"]})
    return {
        "components": components,
        "missing": missing,
        "complete": all(row["complete"] for row in components.values()),
    }


def install_acceptance(cfg: Config) -> dict[str, Any]:
    """逐组件汇总装好判定（``install``/``start`` 用；``status`` 用 status_acceptance）。"""
    components = {name: component_acceptance(cfg.root, name, cfg.os_name) for name in COMPONENTS}
    missing = sorted({step for row in components.values() for step in row["missing"]})
    return {
        "components": components,
        "missing": missing,
        "complete": all(row["complete"] for row in components.values()),
    }


def format_acceptance(verdict: dict[str, Any], *, names: Sequence[str] | None = None) -> list[str]:
    """把判定渲染成可 grep 的行：``装好判定：partial missing=...``。"""
    selected = list(names or COMPONENTS)
    missing = sorted({step for name in selected for step in verdict["components"][name]["missing"]})
    lines = [f"装好判定：{'complete' if not missing else 'partial'} missing={','.join(missing) or '-'}"]
    for name in selected:
        row = verdict["components"][name]
        detail = "完整" if row["complete"] else "缺 " + (",".join(row["missing"]) or "-")
        note = "" if row["intent_recorded"] else "（意图未落账：py/dfc_budget.py 缺失或不可用）"
        lines.append(f"  {name}：{detail}{note}")
    if not missing:
        return lines
    lines.append(
        "  退出码 0 只说明本工具动作成功（文件落位 + 归属记录 + 意图落账），不等于装好，"
        "也不代替组件注册/启用/运行/ready 的整体验收；missing 里 running 之后的各项由"
        "OS 与控制面核验（首份被接收的报告/心跳、ready 需控制面证据），unknown 不判 PASS"
    )
    return lines


def _recovery_verification(cfg: Config, component: str) -> dict[str, Any]:
    """人工 recover 之前的本机核验事实（契约要求：先核验归属与旧进程树，再建代次）。

    - ``install_dir_matches``：归属记录登记的安装目录就是当前根（不是别的树）；
    - ``process_tree_absent``：当前没有持锁的旧实例（flock 探测，与判活同一口径）。

    只报本机**能观测**到的事实；OS 服务注册状态不在其中（记 ``os.target_unverified``）。
    """
    matches = False
    try:
        record = load_ownership(cfg.root)
    except Failure:
        record = None
    if record is not None:
        matches = _same_dir(record.get("install_dir"), cfg.root)
    state = probe_component(cfg.root, component, cfg.os_name)
    return {
        "install_dir_matches": bool(matches),
        "process_tree_absent": bool(not state.lock_held and state.pid is None),
    }


def gate_component_recovery(
    root: Path,
    component: str,
    *,
    actor_id: str = "",
    operation_id: str = "",
    verify: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """人工恢复门禁（停用优先 / 未知先对账 / 自动在途互斥 / 核验后才建新代次）。

    返回 ``dfc_budget.recover_gate`` 的裁决；模块缺失返回 ``None``（旧包没有这套账）。
    门禁通过且组件确实锁存时，这一次调用内原子建立新恢复代次并清该组件预算。
    """
    module = _load_budget_module(root)
    if module is None:
        return None
    try:
        return module.recover_gate(
            Path(root),
            component,
            actor_id=actor_id,
            operation_id=operation_id,
            verify=verify,
        )
    except Exception as err:  # noqa: BLE001 - 预算模块自己的拒绝理由要原样报给调用方
        raise Failure(EXIT_FAILED, f"{component} 的人工恢复门禁拒绝：{err}") from err


def cmd_start(cfg: Config, component: str) -> int:
    """固定拉起一个组件（`recover` 的执行入口，契约 §9.13.2）。

    只拉**已安装**的实例：不安装、不同步、不覆盖配置、不重置数据。已经在跑的正确实例
    记 `verified no-op`（`already_running`），不启第二个。

    故障预算与恢复代次只看两件事（部署与运维.md §2.1.1）：这一组件**当前是否锁存**、
    调用方是否带**原操作**（``DFC_OPERATION_ID``/``DFC_ACTOR_ID`` 由鉴权后的操作执行器
    注入）。只有「带原操作 + 该组件确实 exhausted + 核验通过」才建立新代次并清预算；
    `already_running` 的 verified no-op、正常自动恢复、监控轮询都不清预算。
    """
    actor_id, operation_id = _operation_context()
    cleared: dict[str, Any] | None = None
    gate: dict[str, Any] | None = None
    budget_missing = False
    if not operation_id:
        # 没有原操作 = 不是经鉴权的人工恢复：不能借一次 start 抹掉锁存或启用意图。
        # 锁存/停用的组件必须先由操作执行器注入 DFC_OPERATION_ID（契约要求可追溯）。
        budget = _load_budget_module(cfg.root)
        budget_missing = budget is None
        if budget is not None:
            verdict = budget.check(Path(cfg.root), component)
            if verdict.get("corrupted"):
                # 状态文件坏了就等于不知道这一组件是否锁存/是否停用：未知先对账，
                # 不带原操作的 start 不能踩着一个空状态把组件拉起来（审计 D04）。
                raise Failure(
                    EXIT_FAILED,
                    f"{component} 的故障预算状态文件不可信（已隔离）：无法判定是否锁存、是否停用，"
                    "请先人工核对真实实例并处理隔离文件，本次未启动任何实例",
                )
            if verdict.get("decision") == "disabled":
                raise Failure(
                    EXIT_FAILED,
                    f"{component} 的启用意图是停用（enabled=false，停用优先）：不带原操作的 "
                    "start 不得把它拉起来；要恢复请由操作执行器带 DFC_OPERATION_ID 走人工 recover",
                )
            if verdict.get("exhausted"):
                raise Failure(
                    EXIT_FAILED,
                    f"{component} 的故障预算已锁存（exhausted，连续失败 "
                    f"{verdict.get('failures', '?')} 次）：自动重启已停止；人工恢复必须带原 operation"
                    "（DFC_OPERATION_ID/DFC_ACTOR_ID 由鉴权后的操作执行器注入）与核验事实，"
                    "本次未启动任何实例，也未清预算、未建立恢复代次",
                )
    if operation_id:
        # 先过门禁再产生效果：停用优先、未知先对账、自动在途互斥、核验缺失不动手。
        gate = gate_component_recovery(
            cfg.root,
            component,
            actor_id=actor_id,
            operation_id=operation_id,
            verify=_recovery_verification(cfg, component),
        )
        if gate is not None and not gate.get("ok", False):
            raise Failure(
                EXIT_FAILED,
                f"{component} 的人工 recover 未通过门禁：{gate.get('decision')}"
                f"（{gate.get('detail') or gate.get('reason_code')}）；"
                "停用优先、未知先对账、自动启动在途时不动手，未启动第二个实例也未清预算",
            )
        if gate is not None and gate.get("decision") == "cleared":
            cleared = gate

    result = start_component(cfg, component)
    if result.status == "already_running":
        print(f"已在运行：{component}（pid {result.pid or '未知'}）—— verified no-op，未启动第二个实例")
    else:
        print(f"已拉起：{component}（pid {result.pid or '未知'}）")
        print(f"命令行：{shlex.join(result.argv)}")
    print("未安装、未同步、未覆盖配置，未重置数据与日志水位")

    if cleared is not None:
        print(
            f"故障预算：{component} 已清零并建立新恢复代次（recovery_generation="
            f"{cleared.get('recovery_generation', '?')}，原操作 {operation_id}，"
            f"生命周期事件 {cleared.get('lifecycle_event_id') or '无'}）"
        )
        record_component_intent(
            cfg.root,
            component,
            enabled=True,
            installed=True,
            intent_revision=intent_revision_for("recover"),
            actor_id=actor_id,
            operation_id=operation_id,
        )
    elif budget_missing:
        print("故障预算：本安装没有 py/dfc_budget.py（旧包），未记录预算清除")
    elif gate is not None and gate.get("decision") == "not_exhausted":
        print(
            f"故障预算：{component} 未锁存（failures={gate.get('failures', '?')}），"
            "本次不清预算、不建立新恢复代次"
        )
    else:
        print(
            "故障预算：本次调用没有原操作（未提供 DFC_OPERATION_ID），"
            "按非人工恢复处理：不清预算、不建立恢复代次，也不改写启用意图"
        )
    if result.status != "already_running":
        print(
            "OS 侧核验：本次由 dfc-servicectl 直接拉起进程（不是 systemd 单元），"
            "组件目标状态记 os.target_unverified"
        )
    for line in format_acceptance(install_acceptance(cfg), names=(component,)):
        print(line)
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
    # 停用优先：OS 侧已 disable 之后把启用意图写成 false，节点开机恢复不再拉起这三者。
    revision = intent_revision_for("autostart_disable")
    written = [
        name
        for name in COMPONENTS
        if record_component_intent(
            cfg.root,
            name,
            enabled=False,
            intent_revision=f"{revision}/{name}",
        )
        is not None
    ]
    if written:
        print(f"启用意图：{'、'.join(written)} 记为停用（enabled=false，意图修订 {revision}）")
    else:
        print("启用意图：未落账（本包缺少 py/dfc_budget.py），停用意图无法持久记录")
    print("当前实例是否仍在运行未在本步改变；需要停机请执行 stop")
    return EXIT_OK


_REMOVABLE_KEYS = ("removable_programs", "service_definitions")


def cmd_uninstall(cfg: Config) -> int:
    record = require_ownership(cfg)
    _refuse_if_running(cfg, "卸载")

    # §88-3：uninstall 是 install 的反向——先停服务、撤持久启用、反注册，再删文件。
    # 只有「意图记录说已注册」才撤；否则跳过（幂等，不因从未注册而失败）。
    registered_any = any(
        (read_component_intent(cfg.root, name) or {}).get("registered") for name in COMPONENTS
    )
    withdrawal = (
        unregister_services(cfg.root, cfg.os_name, ops=cfg.service_ops)
        if registered_any
        else {"executed": [], "skipped": "意图记录里没有 registered=true 的组件"}
    )

    rel_entries: list[str] = []
    for key in _REMOVABLE_KEYS:
        value = record.get(key)
        if value is None:
            continue
        if not isinstance(value, list):
            raise Failure(EXIT_FAILED, f"安装记录里的 {key} 不是清单，停止处理以免误删")
        rel_entries.extend(item for item in value if isinstance(item, str))

    # 先整体校验路径，全部合法才开始删：避免删到一半因为坏条目停下
    # 审计 N10：记录被改/损坏时 removable 里写一条 conf/node.token 就能删掉节点凭据。
    # conf / data 是受保护内容，任何情况下都不由本工具删除；门槛用常量 PROTECTED_CONTENTS，
    # 不读记录里的 protected_contents——那一项本身就能被改。
    for rel in rel_entries:
        parts = PurePosixPath(rel.replace("\\", "/")).parts
        if parts and parts[0].lower() in PROTECTED_CONTENTS:
            raise Failure(
                EXIT_FAILED,
                f"安装记录把受保护内容 {rel} 列成了可删条目；conf / data 下的东西"
                "（含 node.token 与 NATS store）任何情况下都不由本工具删除，"
                "请人工核对归属记录来源后再处理",
            )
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

    # 卸载后不再有归属：逐组件意图改成「未安装、未注册、未启用」，不留「已启用」的假象。
    revision = intent_revision_for("uninstall")
    for name in COMPONENTS:
        record_component_intent(
            cfg.root,
            name,
            installed=False,
            registered=False,
            enabled=False,
            intent_revision=f"{revision}/{name}",
        )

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
# 命令行解析（闭集：只认那十二条固定动词）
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
  dfc-servicectl start nats
  dfc-servicectl start worker
  dfc-servicectl start report
  dfc-servicectl uninstall --keep-data

全局选项（可出现在动词前后）：
  --install-dir DIR   指定安装目录（节点登记里冻结的那个；与 --root 等价）
  --root DIR          同上，供人工与既有脚本使用
  --artifact-dir DIR  指定 deploy/nats/dist 制品目录（默认按产品布局或仓库位置查找）
  --print             只用于 install：生成并打印自举注册描述（计划任务/unit 与注册命令），
                      不校验制品、不建目录、不写文件、不注册、不启动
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
    print_only: bool = False


def parse_cli(argv: Sequence[str]) -> Cli:
    """只做闭集匹配：剩余词元拼起来必须逐字等于某条固定动词。"""
    root: str | None = None
    artifact_dir: str | None = None
    as_json = False
    print_only = False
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
        if token == "--print":
            print_only = True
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
    if print_only and verb != "install":
        # 干跑只在 install 上有意义：别的动词不接受，多一个参数就拒绝
        raise UsageError(f"动词 {verb} 不接受 --print（只有 install 支持干跑生成注册描述）")
    return Cli(
        verb=verb,
        root=root,
        artifact_dir=artifact_dir,
        as_json=as_json,
        print_only=print_only,
    )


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
        cfg = build_config(
            root=parsed.root,
            artifact_dir=parsed.artifact_dir,
            print_only=parsed.print_only,
        )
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
    if verb == "start nats":
        return cmd_start(cfg, "nats")
    if verb == "start worker":
        return cmd_start(cfg, "worker")
    if verb == "start report":
        return cmd_start(cfg, "report")
    if verb == "uninstall --keep-data":
        return cmd_uninstall(cfg)
    # parse_cli 已经守住闭集，这里只是兜底
    raise Failure(EXIT_USAGE, f"不认识的固定动词：{verb}")


if __name__ == "__main__":  # pragma: no cover - 命令行入口
    raise SystemExit(main())