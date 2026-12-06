"""节点侧上报客户端（`dfc-report`）。

平台侧的节点只有收到**合格报告**才会从「待接入」进入「在线」——这条路径在
`dfc/services/node/identity.py` 的 `record_report` / `_advance_node_sample` 里，由
`POST /internal/nodes/{id}/reports` 驱动。此前仓库里只有接收端，没有发送端：
`dfc-worker`（`dfc/cli/worker.py`）只抢租约、跑 step 计划、把事件写 stdout，不发一个
HTTP 请求；`dfc-node`（`dfc/cli/node_agent.py`）是控制面的「接收与协调」进程。
于是「登记 → 签发令牌 → 本机部署」之后没有任何东西把状态推到「在线」，节点永远停在
待接入，也就永远不能被调度。

本模块补的就是这个发送端：按 `--interval` 秒周期把一份符合契约 §9.13 的报告发到控制面。
它刻意只依赖标准库（`urllib`），因为节点机器上只装了 `dfc` 本体时也应当能跑起来。

用法（节点机器上，令牌已写入受限文件）：

    dfc-report --api-url https://dfc.example.com --node-id <节点 ID> --token-file /etc/dfc/node.token

约定：

- `boot_id` 每次进程启动随机生成，`report_seq` 从 1 递增。同一 `boot_id` 下序号必须递增，
  服务端按「同序号同内容 = 幂等重放 / 同序号不同内容 = 冲突」处理，所以一次发送失败时
  **重试必须原样重发**（不清空、不换号），这里就是这么做的。
- 报告内容只允许结构化观测（容量、组件版本、受管进程快照、总线观测）；契约禁止把命令、
  路径、口令类字段塞进报告（`FORBIDDEN_REPORT_KEYS`），本模块不采集这些东西——进程快照只
  采 pid/名称/CPU/内存/存活秒数（外加可选的 step 标识），命令行只用于**识别**是否受管，
  绝不进 payload，环境变量与全机进程清单都不碰。
- 采集失败（拿不到内存/磁盘/进程列表）就让该字段缺省或整块缺席，服务端按「未提供 / 不可用」
  处理，不编造数字，也不把「读不到」伪装成「空数组」。
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import hashlib
import http.client
import ssl
import importlib
import json
import logging
import math
import os
import platform
import re
import secrets
import shutil
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable

from datetime import datetime, timedelta, timezone

from dfc.cli import bus_samples
from dfc.common import timeutil
from dfc.services.node import heartbeat_wire


def _package_version() -> str:
    """本包版本（上报告诉控制面「这台机器跑的是哪一版」）。

    `dfc/__init__.py` 是空文件，没有 `__version__`，所以从已安装的发行元数据取；
    以源码目录直接运行时取不到，退回 ``dev``（不编造版本号）。
    """
    try:
        from importlib.metadata import version

        return version("dfc")
    except Exception:  # noqa: BLE001 - 元数据缺失不应影响上报
        return "dev"


DFC_VERSION = _package_version()

log = logging.getLogger("dfc.report")

#: 上报协议版本（契约 §9.13 固定 1；同时见 `dfc/services/node/identity.py:REPORT_SCHEMA_VERSION`）
REPORT_SCHEMA_VERSION = 1

#: 默认上报周期（秒）。契约（`未决项.md` D-118 / `部署与运维.md:85`）要求进程快照沿
#: **既有 60 秒采样轮次**附带，所以默认周期就是 60。上线后节点失联判定按「上线时冻结的
#: 周期 × 缺失次数」，改这个值只影响新建立在线周期的节点，不影响已在线节点的心跳策略快照。
DEFAULT_INTERVAL = 60

#: 单次 HTTP 超时（秒）
DEFAULT_TIMEOUT = 10.0

#: 401 / 403 这类「凭据或权限问题」重试没有意义，直接退出让运维去修
FATAL_STATUS = (401, 403, 404)

#: 每节点最新进程快照最多条数。超上限**整份样本拒绝**（不截断、不部分成功），该轮快照
#: 质量记 `unknown`；服务端侧的同一上限见 `dfc/services/node/identity.py:MAX_REPORT_PROCESSES`。
MAX_SNAPSHOT_PROCESSES = 256

#: 快照陈旧阈值（秒）：采集器不自己盖章，服务端按 `process_sampled_at` 判陈旧，
#: 这里只把口径写在客户端一处，便于两侧对齐。
SNAPSHOT_STALE_SECONDS = 180

#: 环境预检的 Python 版本下限：与随包交付的 `dfc_preflight.py` 必须一致
#: （契约 `接口契约.md:1852`、设计收口表 D-241）。两侧都写死同一个数，任何一侧改动
#: 都要同步另一侧，否则「源包预检通过、上报预检不通过」会自相矛盾。
ENVIRONMENT_PYTHON_MIN = (3, 8, 10)

#: 环境预检的必需依赖：`(模块名, 发行元数据名, 版本下限)`。
#: 发行元数据名给 `None` 时只要求可导入；首项 `dfc` 没有下限是因为以源码目录运行时
#: 取不到发行元数据（`importlib.metadata.version("dfc")` 会抛 `PackageNotFoundError`），
#: 拿不到版本就不判版本，避免把能跑的运行时误判成 `dependency_version`。
ENVIRONMENT_REQUIRED = (
    ("dfc", None, ()),
    ("psycopg", "psycopg", (3, 1, 0)),
    ("psycopg_pool", "psycopg-pool", ()),
)

#: 采集块的键集（**本机诊断**用，不直接进上报体）：`status`/`reason_code` 是上报要的
#: 两键，其余是给运维定位的补充事实；键名一个都不落 `FORBIDDEN_REPORT_KEYS`。
ENVIRONMENT_KEYS = ("status", "reason_code", "passed", "python", "platform", "checks")

#: 上报体里 `environment_check` **只允许这两键**（`docs/design/部署与运维.md:76`：
#: preflight 回报仅含 `status` 与 `reason_code`）。诊断键一律只落本机日志。
ENVIRONMENT_REPORT_KEYS = ("status", "reason_code")

#: 上报体的 `reason_code` 闭集（`部署与运维.md:76`）。脚本 stdout 用的是契约闭集
#: （`接口契约.md:1852`），两套码不同名，进上报体前必须过 `ENVIRONMENT_REASON_MAP`。
ENVIRONMENT_REPORT_REASONS = (
    "ok",
    "python_missing",
    "python_too_old",
    "dependency_missing",
    "dependency_incompatible",
    "artifact_invalid",
    "check_failed",
    "not_reported",
)

#: 脚本闭集（左）→ 上报闭集（右）。右列已是上报闭集的码原样保留，所以对已归一化的块
#: 再做一次归一化是幂等的；认不出的码按「非法结果」处理（fail closed，不猜成 ok）。
ENVIRONMENT_REASON_MAP = {
    "ok": "ok",
    "python_missing": "python_missing",
    "python_version": "python_too_old",
    "python_too_old": "python_too_old",
    "dependency_missing": "dependency_missing",
    "dependency_version": "dependency_incompatible",
    "dependency_incompatible": "dependency_incompatible",
    "script_missing": "artifact_invalid",
    "hash_mismatch": "artifact_invalid",
    "artifact_invalid": "artifact_invalid",
    "timeout": "check_failed",
    "invalid_result": "check_failed",
    "check_failed": "check_failed",
    "not_reported": "not_reported",
}

#: 上报闭集里每个 `reason_code` 唯一允许的 `status`（`部署与运维.md:76`）：`passed` 只配
#: `ok`；版本/依赖/制品类失败记 `failed`；执行失败与未上报记 `unknown`。`status` 由
#: 归一化后的 reason **派生**，不照抄入参，避免报出自相矛盾的一对。
ENVIRONMENT_STATUS_BY_REASON = {
    "ok": "passed",
    "python_missing": "failed",
    "python_too_old": "failed",
    "dependency_missing": "failed",
    "dependency_incompatible": "failed",
    "artifact_invalid": "failed",
    "check_failed": "unknown",
    "not_reported": "unknown",
}

#: 受管组件本体（按 `comm`/可执行名识别；比较前统一小写并去掉 `.exe`）
MANAGED_EXECUTABLES = ("dfc-report", "dfc-worker")

#: 采集里用的角色名 → 上报行里的 `component`（架构 A.1.6 的 CHECK 枚举：
#: report|worker|nats|step）。角色名是本机识别用的，`component` 才是落库口径。
COMPONENT_BY_ROLE = {
    "dfc-report": "report",
    "dfc-worker": "worker",
    "nats-server": "nats",
    "step": "step",
}

#: 以 python 方式运行的受管组件在 argv 里出现的模块/脚本名（只用于识别，argv 绝不上报）
MANAGED_PYTHON_MARKERS = (
    "dfc.cli.reporter",
    "dfc.cli.worker",
    "dfc/cli/reporter.py",
    "dfc/cli/worker.py",
    # 节点包（deploy/node-source）用薄启动脚本 `py/dfc_worker.py`、`py/dfc_report.py`
    # 起组件；它们不经过 `-m dfc.cli.*`，不认这两个名字的话快照里永远没有 worker，
    # 组件状态会一直显示 unknown（E2E 实测，差异见 docs/impl/文档与实现差异.md）。
    "dfc_worker.py",
    "dfc_report.py",
)

#: step 子进程的额外识别标记（argv 或 comm 里出现即认为是 DFC step）
STEP_MARKERS = (
    "--dfc-step",
    "--dfc-step-id",
    "--step-id",
    "dfc-step-",
    "dfc.runtime.step",
)

#: `dfc-worker` 用 `multiprocessing.get_context("spawn")` 起 step 子进程，
#: 这类子进程的 argv 里带的是 multiprocessing 的引导串（不是 dfc-step-* 名字）。
MP_SPAWN_MARKERS = ("multiprocessing.spawn", "multiprocessing.resource_tracker")

#: step 标识可能出现的参数名（有就带上，没有就不写——不猜、不编造）
STEP_ID_ARGUMENTS = ("--step-id", "--dfc-step-id")
EXECUTION_ID_ARGUMENTS = ("--execution-id", "--dfc-execution-id")

#: 采集串行化：`/proc` 扫描是两遍遍历，并发调用只会互相拖慢
_SNAPSHOT_LOCK = threading.Lock()


def _mem_total_mb() -> int | None:
    """主机物理内存（MB）；取不到返回 None（绝不编造数字）。"""
    try:  # Linux
        with open("/proc/meminfo", "r", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) // 1024
    except OSError:
        pass
    if sys.platform.startswith("win"):  # Windows
        memory = _win_memory_mb()
        if memory is not None:
            return memory[0]
    return None


def _win_memory_mb() -> tuple[int, int] | None:
    """Windows 物理内存 `(总量 MB, 已用 MB)`；取不到返回 None。"""
    try:
        import ctypes

        class _MemoryStatus(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = _MemoryStatus()
        status.dwLength = ctypes.sizeof(_MemoryStatus)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return None
        total = int(status.ullTotalPhys // (1024 * 1024))
        used = int((status.ullTotalPhys - status.ullAvailPhys) // (1024 * 1024))
        return total, used
    except Exception:  # noqa: BLE001 - 采集失败就当未知，不影响上报
        return None


def _mem_used_mb() -> int | None:
    """主机已用内存（MB）= `MemTotal - MemAvailable`；取不到返回 None（绝不编造）。"""
    total_kb: int | None = None
    available_kb: int | None = None
    try:  # Linux
        with open("/proc/meminfo", "r", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("MemTotal:"):
                    total_kb = int(line.split()[1])
                elif line.startswith("MemAvailable:"):
                    available_kb = int(line.split()[1])
                if total_kb is not None and available_kb is not None:
                    break
    except (OSError, ValueError):
        # 没有 /proc（例如 Windows）就走下面的平台分支，不要在这里收摊
        total_kb = available_kb = None
    if total_kb is not None and available_kb is not None:
        used_kb = total_kb - available_kb
        used_mb = used_kb // 1024 if used_kb > 0 else 0
        # 不足 1 MB 时没有可报的整数，按「取不到」处理，不写 0
        return used_mb if used_mb > 0 else None
    if sys.platform.startswith("win"):  # Windows
        memory = _win_memory_mb()
        if memory is not None and memory[1] > 0:
            return memory[1]
    return None


def _disk_free_mb() -> int | None:
    try:
        return int(shutil.disk_usage(os.path.abspath(os.sep)).free // (1024 * 1024))
    except OSError:
        return None


#: `cpu_pct` 的跨次采样基线：平台键 -> 上一次的 `(total, idle)` 累计值。
#: 进程内只保留最后一份，正好对应 `--interval` 的周期上报。
_CPU_BASELINE: dict[str, tuple[int, int]] = {}

#: 采样与读基线必须成对，否则并发调用会互相覆盖基线（上报线程只有一个，这里防御）
_CPU_BASELINE_LOCK = threading.Lock()


def _proc_stat_cpu_sample() -> tuple[int, int] | None:
    """`/proc/stat` 第一行 `cpu ` 的累计 `(total, idle)`；单位是 jiffies。"""
    try:
        with open("/proc/stat", "r", encoding="utf-8") as handle:
            line = handle.readline()
    except OSError:
        return None
    fields = line.split()
    if not fields or fields[0] != "cpu":
        return None
    try:
        values = [int(value) for value in fields[1:]]
    except ValueError:
        return None
    if len(values) < 4:  # 至少 user nice system idle 四个
        return None
    idle = values[3] + (values[4] if len(values) > 4 else 0)  # idle + iowait
    # guest/guest_nice 已经计入 user/nice，再相加会重复计数，所以只看前八个字段
    return sum(values[:8]), idle


def _win_cpu_sample() -> tuple[int, int] | None:
    """`GetSystemTimes` 的累计 `(total, idle)`（单位 100ns）；非 Windows 返回 None。"""
    if not sys.platform.startswith("win"):
        return None
    try:
        import ctypes

        idle = ctypes.c_ulonglong()
        kernel = ctypes.c_ulonglong()
        user = ctypes.c_ulonglong()
        if not ctypes.windll.kernel32.GetSystemTimes(
            ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)
        ):
            return None
        # 内核时间包含空闲时间，所以 total = kernel + user
        return int(kernel.value) + int(user.value), int(idle.value)
    except Exception:  # noqa: BLE001 - 采集失败就当未知，不影响上报
        return None


def _cpu_sample() -> tuple[tuple[int, int] | None, str]:
    """当前累计样本，以及产出它的平台键（`linux` 的 `/proc/stat` 优先）。"""
    sample = _proc_stat_cpu_sample()
    if sample is not None:
        return sample, "linux"
    sample = _win_cpu_sample()
    if sample is not None:
        return sample, "windows"
    return None, ""


def _pct_of(total: int, idle: int) -> int:
    """`(total - idle) / total` 的百分比，四舍五入成 0..100 的整数。"""
    busy = total - idle
    if busy <= 0:
        return 0
    return max(0, min(100, int(round(busy * 100.0 / total))))


def _cpu_pct() -> int | None:
    """主机 CPU 使用率（0..100 整数）；采不到返回 None。

    使用率只能从**两次累计采样之差**算出来，所以这里跨调用保存基线（`_CPU_BASELINE`）：
    每个进程的第一次调用没有上一个采样，就按「自开机以来的平均值」给出
    （`(total - idle) / total`）而不是返回 None 或编一个 0——周期上报的第一份报告因此
    也有真实数字，从第二份开始切到真正的区间差分。两次调用落在同一 tick 内（差值不推进）
    时返回 None，宁可这个字段缺席，也不报一个假 0。
    """
    sample, platform_key = _cpu_sample()
    if sample is None:
        return None
    total, idle = sample
    if total <= 0:
        return None
    with _CPU_BASELINE_LOCK:
        previous = _CPU_BASELINE.get(platform_key)
        _CPU_BASELINE[platform_key] = sample
    if previous is None:
        return _pct_of(total, idle)
    total_delta = total - previous[0]
    idle_delta = idle - previous[1]
    if total_delta <= 0 or idle_delta < 0:
        return None
    return _pct_of(total_delta, idle_delta)


def collect_capacity() -> dict[str, Any]:
    """采集主机容量。缺项就不写该键——服务端对缺键按「未提供」处理。"""
    capacity: dict[str, Any] = {}
    cores = os.cpu_count()
    if isinstance(cores, int) and cores > 0:
        capacity["cpu_cores"] = cores
    mem = _mem_total_mb()
    if mem:
        capacity["mem_total_mb"] = mem
    disk = _disk_free_mb()
    if disk is not None:
        capacity["disk_free_mb"] = disk
    cpu_pct = _cpu_pct()
    if cpu_pct is not None:
        capacity["cpu_pct"] = cpu_pct
    mem_used = _mem_used_mb()
    if mem_used:
        capacity["mem_mb"] = mem_used
    return capacity


class _SnapshotUnavailable(RuntimeError):
    """读不到采集所需的系统信息（权限/平台不支持）。

    这种情况下**整份快照**必须记 `unknown`：读不到不等于没有，绝不返回 `[]`。
    """


def _clock_ticks() -> int:
    """`USER_HZ`（`/proc/<pid>/stat` 里 CPU 时间的单位）。Windows 没有 `os.sysconf`，回退 100。"""
    try:
        return int(os.sysconf("SC_CLK_TCK"))
    except (AttributeError, ValueError, OSError):
        return 100


def _page_size() -> int:
    """内存页大小（`stat` 的 rss 单位是页）。取不到回退 4096。"""
    try:
        return int(os.sysconf("SC_PAGE_SIZE"))
    except (AttributeError, ValueError, OSError):
        return 4096


def _read_proc_file(path: Path) -> str:
    """读 `/proc` 下的一个小文件。

    进程已退出抛 `FileNotFoundError`（调用方跳过即可）；其它读不到（权限、hidepid 等）
    抛 `_SnapshotUnavailable`——那就不能假装这台机器的受管进程已经数完了。
    """
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            return handle.read()
    except FileNotFoundError:
        raise
    except OSError as err:
        raise _SnapshotUnavailable(path.name) from err


def _parse_stat(raw: str) -> dict[str, int]:
    """解析 `/proc/<pid>/stat`。

    `comm` 里可能带空格和括号（例如 `(dfc worker)`），所以按**最后**一个 `)` 切开：
    之后的第 N 个字段对应 stat 的字段号 N+3（`rest[0]` 是 state，字段 3）。
    """
    lparen = raw.find("(")
    rparen = raw.rfind(")")
    if lparen < 0 or rparen <= lparen:
        raise ValueError("bad stat")
    rest = raw[rparen + 1 :].split()
    return {
        "ppid": int(rest[1]),  # 字段 4
        "utime": int(rest[11]),  # 字段 14
        "stime": int(rest[12]),  # 字段 15
        "starttime": int(rest[19]),  # 字段 22
        "rss_pages": int(rest[21]),  # 字段 24
    }


def _executable_name(comm: str) -> str:
    name = comm.strip().lower()
    return name[:-4] if name.endswith(".exe") else name


def _is_python(name: str) -> bool:
    return name.startswith(("python", "pypy"))


def _proc_argv(info: dict[str, Any]) -> list[str] | None:
    """按需读一次 argv（只用于识别，不进 payload）；进程已退出返回 None。"""
    if "argv" not in info:
        try:
            raw = _read_proc_file(info["dir"] / "cmdline")
        except FileNotFoundError:
            info["argv"] = None
        else:
            info["argv"] = [part for part in raw.split("\0") if part]
    return info["argv"]


def _arg_value(argv: list[str], names: tuple[str, ...]) -> str | None:
    for index, part in enumerate(argv):
        for name in names:
            if part == name and index + 1 < len(argv):
                return argv[index + 1]
            if part.startswith(name + "="):
                return part.split("=", 1)[1] or None
    return None


def _step_id_from_comm(comm: str) -> str | None:
    """`dfc-step-<step_id>` 形式的进程名（multiprocessing 的 `name=`）里带出 step_id。"""
    name = comm.strip()
    marker = "dfc-step-"
    if name.startswith(marker) and len(name) > len(marker):
        return name[len(marker) :]
    return None


def _managed_role(info: dict[str, Any], *, is_self: bool) -> str | None:
    """判断一个进程是不是「DFC 受管组件本体」，是则返回角色名。

    只认这三类：`dfc-report` / `dfc-worker` 本体（含 `python -m dfc.cli.*` 起法），
    以及指向 DFC 配置的 `nats-server`（同机别的租户/系统自带的 nats 不属本节点受管范围）。
    """
    name = _executable_name(info["comm"])
    if is_self:
        return "dfc-report"
    if name in MANAGED_EXECUTABLES:
        return name
    argv = _proc_argv(info)
    if argv is None:  # 进程刚好退出
        return None
    joined = " ".join(argv)
    if name.startswith("nats-server") or name == "nats":
        return "nats-server" if "dfc" in joined.lower() else None
    if _is_python(name):
        for marker in MANAGED_PYTHON_MARKERS:
            if marker in joined:
                return "dfc-worker" if "worker" in marker else "dfc-report"
    return None


def _step_child_role(info: dict[str, Any]) -> str | None:
    """判断「worker 启动的本机子进程」是 step 还是它自己起的 nats-server。"""
    name = _executable_name(info["comm"])
    if name.startswith("nats-server") or name == "nats":
        return "nats-server"
    if name.startswith("dfc-step"):
        return "step"
    argv = _proc_argv(info) or []
    joined = " ".join(argv)
    if any(marker in joined for marker in STEP_MARKERS):
        return "step"
    if _is_python(name) and any(marker in joined for marker in MP_SPAWN_MARKERS):
        return "step"
    return None


#: §9.6 CPU 唯一口径：**单逻辑核等价百分比**。100 = 占满一个逻辑核，多线程进程可以超过 100；
#: 不按逻辑核数归一、不截顶 100、也不靠 `100*cpu_count` 截断（台账第 80 条的平台不对称正出在这里）。
PROCESS_CPU_PERCENT_PER_CORE = 100.0

#: 相邻两次有效采样的最大间隔（秒）。间隔非正或超过它 = 时间窗口无效，本轮整份 unknown。
PROCESS_CPU_MAX_INTERVAL_S = 180.0


class _ProcessCpuSampler:
    """按 §9.6 把「进程累计 CPU 秒」换算成单逻辑核等价百分比（两个 OS 同一份减法）。

    口径（`接口契约.md` §9.6 :1350，`测试与验收.md` W-NODE-PROCESS-QUALITY）：

    1. 只用**同一采集器实例 + 同一 boot + 同一进程身份（pid + OS 启动标识）**的相邻两次
       有效采样：`100 * Δ(user + kernel 累计 CPU 秒) / Δ(monotonic 秒)`；
    2. 两个平台都取**累计差值**：Linux 取 `/proc/<pid>/stat` 的 `utime + stime`（USER_HZ），
       Windows 取 `GetProcessTimes` 的内核 + 用户累计时间（100ns）——换算成秒后是同一条公式；
    3. 首样、新进程、PID 复用（启动标识变了）、采集器重启、boot 变化、计数回退、非有限数、
       间隔非正或超过 180 秒 → **整份快照无效**：不填 0、不沿用旧值，由调用方报
       `quality=unknown` + 明确 reason；
    4. 无效轮次仍然把本轮累计值记成下一轮的基线（"首样可建立内部基线，下一轮才可形成有效
       差分"），所以只有采集器启动后的第一轮、进程刚出现的当轮、以及身份/窗口异常的那一轮
       是 unknown，下一轮就恢复有效——不会因为一次抖动永久失明。

    绝不混用「进程存活期平均」「墙钟差」「子进程累计」：这里唯一的输入就是父进程自己的
    累计 CPU 秒与本进程读取时刻的 `time.monotonic()`。
    """

    def __init__(self, clock: Callable[[], float] | None = None) -> None:
        #: 单调时钟（秒）。默认 `time.monotonic`；单测注入假时钟，避免真的等时间
        self._clock: Callable[[], float] = clock or time.monotonic
        #: 采集器实例标识：本进程重启即变（与报告里的 `boot_id` 是两个不同的东西）
        self.instance_id = secrets.token_hex(8)
        self._boot_id: str | None = None
        #: pid -> (OS 启动标识, 累计 CPU 秒, 采样时刻 monotonic 秒)
        self._last: dict[int, tuple[float, float, float]] = {}

    def reset(self) -> None:
        """丢掉全部基线（boot 变化时内部会调用；单测也用它隔离用例）。"""
        self._last.clear()
        self._boot_id = None

    def observe(
        self,
        samples: dict[int, tuple[float, float]],
        *,
        boot_id: str | None,
        monotonic: float | None = None,
    ) -> tuple[dict[int, float] | None, str | None]:
        """记录本轮采样，返回 `(pid -> 单逻辑核等价百分比 | None, reason | None)`。

        `samples` 是 `pid -> (OS 启动标识, 累计 CPU 秒)`：Linux 的启动标识是
        `starttime/USER_HZ`（开机以来的秒数），Windows 是 FILETIME 转换出的进程创建时刻。
        任一条没有可信前值就返回 `(None, reason)`——宁缺勿错，绝不拿 0 或旧值凑数。
        """
        if monotonic is None:
            monotonic = self._clock()
        if boot_id != self._boot_id:
            # boot 变了（含采集器首次采样）：跨 boot 的累计值没有可比性，旧基线全部作废
            self._last.clear()
            self._boot_id = boot_id
        previous = self._last
        # 非有限数不能作为下一轮基线：NaN/inf 一旦留在 `_last` 里，之后每轮的差值
        # 都是 NaN，会从「一次抖动」变成永久 unknown（审查 R06）。其余本轮值仍按
        # 类 docstring 第 4 条更新基线；非有限数的 pid 保留上一次有效基线不动。
        new_last: dict[int, tuple[float, float, float]] = {}
        for pid, item in samples.items():
            if math.isfinite(item[0]) and math.isfinite(item[1]):
                new_last[pid] = (item[0], item[1], monotonic)
            elif pid in previous:
                new_last[pid] = previous[pid]
        self._last = new_last
        if not samples:  # 受管范围确实为空：没有进程就没有要算的百分比，空是合法结论
            return {}, None

        percentages: dict[int, float] = {}
        for pid in sorted(samples):
            start_id, cpu_seconds = samples[pid]
            if not (math.isfinite(start_id) and math.isfinite(cpu_seconds)):
                return None, "cpu_sample_not_finite"
            prior = previous.get(pid)
            if prior is None:
                # 首样 / 进程刚出现：这一次只建基线，不编一个百分比出来
                return None, "cpu_first_sample"
            if start_id != prior[0]:
                # 同 pid 不同启动标识 = PID 被复用：旧进程的累计值绝不能算到新进程头上
                return None, "cpu_identity_changed"
            interval = monotonic - prior[2]
            if not math.isfinite(interval) or interval <= 0.0:
                return None, "cpu_interval_invalid"
            if interval > PROCESS_CPU_MAX_INTERVAL_S:
                # 窗口太长（休眠、采集器被挂起）：这段时间的差值不再代表当前负载
                return None, "cpu_interval_invalid"
            delta_seconds = cpu_seconds - prior[1]
            if delta_seconds < 0.0:
                # 计数器回退：要么是换了进程，要么是内核/平台口径变化，都不许硬算
                return None, "cpu_counter_regressed"
            percentages[pid] = PROCESS_CPU_PERCENT_PER_CORE * delta_seconds / interval
        return percentages, None


#: 进程 CPU 的跨次采样基线（模块级：与 `--interval` 的周期上报一一对应）
_PROCESS_CPU_SAMPLER = _ProcessCpuSampler()


def _linux_boot_id(root: Path) -> str | None:
    """内核 boot 标识（`/proc/sys/kernel/random/boot_id`，老内核退回 `/proc/stat` 的 `btime`）。

    取不到就返回 None：调用方按「未知」与上一次比对（None == None 不会误判成换 boot）。
    """
    try:
        return _read_proc_file(root / "sys" / "kernel" / "random" / "boot_id").strip() or None
    except (FileNotFoundError, _SnapshotUnavailable):
        pass
    try:
        raw = _read_proc_file(root / "stat")
    except (FileNotFoundError, _SnapshotUnavailable):
        return None
    for line in raw.splitlines():
        if line.startswith("btime "):
            parts = line.split()
            if len(parts) >= 2:
                return f"btime:{parts[1]}"
    return None


def _win_boot_id() -> str | None:  # pragma: no cover - Windows
    """Windows 的 boot 标识：`GetTickCount64` 反推开机时刻（同一 boot 内稳定）。

    与 Linux 的 boot_id 用途相同（判定采集器是否换了 boot），不是安全标识。
    """
    try:
        ticks_ms = int(ctypes.windll.kernel32.GetTickCount64())
    except Exception:  # noqa: BLE001 - 取不到就按未知处理，不阻止采集
        return None
    return f"boot:{int(time.time() - ticks_ms / 1000.0)}"


def collect_snapshot(
    *, proc_root: str = "/proc", max_processes: int = MAX_SNAPSHOT_PROCESSES
) -> tuple[list[dict[str, Any]] | None, str, str | None]:
    """采集本机 DFC 受管进程快照，返回 `(processes | None, quality, reason)`。

    契约（`接口契约.md:1220`、`未决项.md` D-118）：

    - 只采`dfc-report`、`dfc-worker`、worker 启动的本机 `nats-server`、以及 worker 拉起的
      DFC step 子进程；**不采全机进程**，不读环境变量，命令行只用于识别。
    - 读不到（没有 `/proc`、权限不足）→ `(None, "unknown", reason)`，不刷新任何时间。
    - 条数超 `max_processes` → 整份拒绝（`too_many_processes`），不截断。
    - 只有**本轮采集有效且确实为空**时才返回 `([] , "good", None)`——`[]` 是结论，不是兜底。
    - `cpu_pct` 走 §9.6 唯一口径（`_ProcessCpuSampler`）：同一个 boot 内、同一进程身份
      （pid + OS 启动标识）的相邻两次有效采样的累计 CPU 秒差 / 单调时间差 × 100，单位是
      **单逻辑核等价百分比**（多线程可 >100，不按核数归一、不截顶）。采集器启动后的第一轮、
      进程刚出现的那一轮、PID 复用、计数回退、间隔非正/超 180 秒、非有限数都**不给数**：
      整份快照 `(None, "unknown", <cpu 原因>)`，不填 0、不沿用旧值；下一轮用本轮基线恢复。

    行内字段严格对齐接收端 `_store_processes` 的 INSERT 列：`pid`、`component`、`step_id`、
    `execution_id`、`cpu_pct`、`mem_mb`、`uptime_s`；`component` 是落库口径的短名
    （report/worker/nats/step，见 `COMPONENT_BY_ROLE`），`name` 只是可读标签，服务端不落库。
    """
    with _SNAPSHOT_LOCK:
        if os.name == "nt" and Path(proc_root) == Path("/proc"):
            # Windows 没有 /proc：走同一套「只认受管组件」口径的进程 API 枚举
            return _collect_snapshot_windows(max_processes)
        return _collect_snapshot(Path(proc_root), max_processes)


def _collect_snapshot(
    root: Path, max_processes: int
) -> tuple[list[dict[str, Any]] | None, str, str | None]:
    try:
        entries = [entry for entry in root.iterdir() if entry.name.isdigit()]
    except OSError:
        # 没有 /proc（Windows/macOS）或不允许列举：读不到就记 unknown，绝不返回 []
        return None, "unknown", "proc_unavailable"
    try:
        uptime = float(_read_proc_file(root / "uptime").split()[0])
    except (FileNotFoundError, _SnapshotUnavailable, IndexError, ValueError):
        return None, "unknown", "uptime_unreadable"

    hz = _clock_ticks() or 100
    page_mb = max(_page_size(), 1) / (1024 * 1024)
    own_pid = os.getpid()
    # §9.6：本轮采样时刻（单调时钟）与 boot 标识。两者都只参与「同一个 boot 内的相邻有效采样」
    boot_id = _linux_boot_id(root)

    infos: dict[int, dict[str, Any]] = {}
    for entry in entries:
        pid = int(entry.name)
        try:
            comm = _read_proc_file(entry / "comm").strip()
            stat = _parse_stat(_read_proc_file(entry / "stat"))
        except FileNotFoundError:
            continue  # 采集中途退出：正常抖动，不算采集失败
        except _SnapshotUnavailable:
            return None, "unknown", f"proc_unreadable:{pid}"
        except (IndexError, ValueError):
            return None, "unknown", f"proc_unreadable:{pid}"
        infos[pid] = {"comm": comm, "stat": stat, "dir": entry}

    selected: dict[int, tuple[str, dict[str, Any]]] = {}
    for pid, info in infos.items():
        try:
            role = _managed_role(info, is_self=pid == own_pid)
        except _SnapshotUnavailable:
            return None, "unknown", f"cmdline_unreadable:{pid}"
        if role is not None:
            selected[pid] = (role, info)

    worker_pids = {pid for pid, (role, _) in selected.items() if role == "dfc-worker"}
    for parent in worker_pids:
        for pid, info in infos.items():
            if pid in selected or info["stat"]["ppid"] != parent:
                continue
            try:
                role = _step_child_role(info)
            except _SnapshotUnavailable:
                return None, "unknown", f"cmdline_unreadable:{pid}"
            if role is not None:
                selected[pid] = (role, info)

    # §9.6：先用「累计 CPU 秒」的相邻差分算百分比，再拼行；拿不到有效差分的轮次整份 unknown
    samples: dict[int, tuple[float, float]] = {}
    for pid, (_, info) in selected.items():
        stat = info["stat"]
        samples[pid] = (
            stat["starttime"] / hz,  # OS 启动标识：PID 被复用时会换成另一个值
            (stat["utime"] + stat["stime"]) / hz,  # 用户 + 内核的**累计** CPU 秒
        )
    if len(samples) > max_processes:
        # 超上限整份拒绝：不截断、不部分成功（契约 D-118）
        log.warning("受管进程 %s 条超过上限 %s，整份快照丢弃（记 unknown）", len(samples), max_processes)
        return None, "unknown", "too_many_processes"
    percentages, cpu_reason = _PROCESS_CPU_SAMPLER.observe(
        samples, boot_id=boot_id
    )
    if cpu_reason is not None:
        log.warning("进程 CPU 口径本轮无效（%s），整份快照记 unknown", cpu_reason)
        return None, "unknown", cpu_reason

    rows: list[dict[str, Any]] = []
    for pid, (role, info) in selected.items():
        stat = info["stat"]
        started_s = stat["starttime"] / hz
        alive_s = max(uptime - started_s, 0.0)
        row: dict[str, Any] = {
            "pid": pid,
            "component": COMPONENT_BY_ROLE[role],
            "name": role,
            # 单逻辑核等价百分比：100 = 占满一个核，多线程可以超过 100（不归一、不截顶）
            "cpu_pct": round(percentages[pid], 1),
            "mem_mb": int(stat["rss_pages"] * page_mb),
            "uptime_s": int(alive_s),
        }
        if role == "step":
            argv = info.get("argv") or []
            step_id = _arg_value(argv, STEP_ID_ARGUMENTS) or _step_id_from_comm(info["comm"])
            execution_id = _arg_value(argv, EXECUTION_ID_ARGUMENTS)
            if step_id:
                row["step_id"] = step_id
            if execution_id:
                row["execution_id"] = execution_id
        rows.append(row)

    rows.sort(key=lambda item: item["pid"])
    if len(rows) > max_processes:
        # 超上限整份拒绝：不截断、不部分成功（契约 D-118）
        log.warning("受管进程 %s 条超过上限 %s，整份快照丢弃（记 unknown）", len(rows), max_processes)
        return None, "unknown", "too_many_processes"
    return rows, "good", None


def _collect_snapshot_windows(
    max_processes: int,
) -> tuple[list[dict[str, Any]] | None, str, str | None]:
    """Windows 节点快照：同一份「只认受管组件」契约，枚举换成进程 API。

    Windows 没有 `/proc`，但节点侧同样要回答「本机有哪些 dfc-report/dfc-worker/nats/
    worker 拉起的 step」。这里用 `ctypes` 调 kernel32/psapi 取 pid/ppid/创建时间/
    CPU/工作集，命令行再用 PowerShell 的 `Win32_Process` 补齐——两者都是操作系统自带，
    `reporter` 仍只依赖标准库（`tests/unit/test_reporter_capacity.py` 钉住）。

    命令行拿不到时**不猜**：只要看到任何 `python*.exe`（可能是节点包里的
    `py/dfc_worker.py`），就整份记 unknown，不让「漏报 worker」伪装成 healthy。
    """
    if os.name != "nt":  # pragma: no cover - 由 collect_snapshot 分流
        return None, "unknown", "not_windows"
    try:
        table = _win_process_table()
    except Exception as exc:  # noqa: BLE001 - 进程 API 不可用就是 unknown
        return None, "unknown", f"process_api_unavailable:{exc.__class__.__name__}"
    if table is None:
        return None, "unknown", "process_api_unavailable"

    cmdlines = _win_process_cmdlines()
    python_seen = any(_is_python(str(item.get("name") or "")) for item in table)
    if cmdlines is None and python_seen:
        return None, "unknown", "process_cmdline_unavailable"

    now = time.time()
    # §9.6：Windows 也用单调时钟做分母（采样器默认 time.monotonic）；boot 标识来自 GetTickCount64
    boot_id = _win_boot_id()
    own_pid = os.getpid()
    infos = {item["pid"]: item for item in table}

    def _argv(info: dict[str, Any]) -> list[str]:
        return list((cmdlines or {}).get(info["pid"]) or [])

    def _role(info: dict[str, Any], *, is_self: bool) -> str | None:
        name = _executable_name(str(info.get("name") or ""))
        if is_self:
            return "dfc-report"
        if name in MANAGED_EXECUTABLES:
            return name
        joined = " ".join(_argv(info))
        if name.startswith("nats-server") or name == "nats":
            return "nats-server" if "dfc" in joined.lower() else None
        if _is_python(name):
            for marker in MANAGED_PYTHON_MARKERS:
                if marker in joined:
                    return "dfc-worker" if "worker" in marker else "dfc-report"
        return None

    selected: dict[int, str] = {}
    for pid, info in infos.items():
        role = _role(info, is_self=pid == own_pid)
        if role is not None:
            selected[pid] = role

    worker_pids = {pid for pid, role in selected.items() if role == "dfc-worker"}
    for pid, info in infos.items():
        if pid in selected or info.get("ppid") not in worker_pids:
            continue
        name = _executable_name(str(info.get("name") or ""))
        joined = " ".join(_argv(info))
        if name.startswith("nats-server") or name == "nats":
            selected[pid] = "nats-server"
        elif name.startswith("dfc-step") or any(
            marker in joined for marker in STEP_MARKERS
        ):
            selected[pid] = "step"
        elif _is_python(name) and any(marker in joined for marker in MP_SPAWN_MARKERS):
            selected[pid] = "step"

    # §9.6：Windows 与 Linux 走同一套减法——`GetProcessTimes` 的「用户 + 内核累计秒」相邻差分
    candidates: dict[int, tuple[float, float]] = {}
    for pid in selected:
        info = infos[pid]
        started = float(info.get("started") or 0.0)
        if started <= 0.0:  # 拿不到创建时间：没有进程身份，不猜
            continue
        candidates[pid] = (started, float(info.get("cpu_seconds") or 0.0))
    if len(candidates) > max_processes:
        # 超上限整份拒绝：不截断、不部分成功（契约 D-118）
        log.warning(
            "受管进程 %s 条超过上限 %s，整份快照丢弃（记 unknown）",
            len(candidates),
            max_processes,
        )
        return None, "unknown", "too_many_processes"
    percentages, cpu_reason = _PROCESS_CPU_SAMPLER.observe(
        candidates, boot_id=boot_id
    )
    if cpu_reason is not None:
        log.warning("进程 CPU 口径本轮无效（%s），整份快照记 unknown", cpu_reason)
        return None, "unknown", cpu_reason

    rows: list[dict[str, Any]] = []
    for pid, role in selected.items():
        info = infos[pid]
        started = float(info.get("started") or 0.0)
        if started <= 0.0:  # 拿不到创建时间就不编 uptime
            continue
        alive_s = max(now - started, 0.0)
        row: dict[str, Any] = {
            "pid": pid,
            "component": COMPONENT_BY_ROLE[role],
            "name": role,
            # 单逻辑核等价百分比：100 = 占满一个核，多线程可以超过 100（不归一、不截顶）
            "cpu_pct": round(percentages[pid], 1),
            "mem_mb": int(round(int(info.get("rss") or 0) / (1024 * 1024))),
            "uptime_s": int(alive_s),
        }
        if role == "step":
            argv = _argv(info)
            step_id = _arg_value(argv, STEP_ID_ARGUMENTS) or _step_id_from_comm(
                str(info.get("name") or "")
            )
            execution_id = _arg_value(argv, EXECUTION_ID_ARGUMENTS)
            if step_id:
                row["step_id"] = step_id
            if execution_id:
                row["execution_id"] = execution_id
        rows.append(row)

    rows.sort(key=lambda item: item["pid"])
    if len(rows) > max_processes:
        log.warning(
            "受管进程 %s 条超过上限 %s，整份快照丢弃（记 unknown）",
            len(rows),
            max_processes,
        )
        return None, "unknown", "too_many_processes"
    return rows, "good", None


class _PROCESSENTRY32W(ctypes.Structure):  # 只在 Windows 分支构造
    _fields_ = [
        ("dwSize", ctypes.c_ulong),
        ("cntUsage", ctypes.c_ulong),
        ("th32ProcessID", ctypes.c_ulong),
        ("th32DefaultHeapID", ctypes.c_void_p),
        ("th32ModuleID", ctypes.c_ulong),
        ("cntThreads", ctypes.c_ulong),
        ("th32ParentProcessID", ctypes.c_ulong),
        ("pcPriClassBase", ctypes.c_long),
        ("dwFlags", ctypes.c_ulong),
        ("szExeFile", ctypes.c_wchar * 260),
    ]


class _FILETIME(ctypes.Structure):
    _fields_ = [("dwLowDateTime", ctypes.c_ulong), ("dwHighDateTime", ctypes.c_ulong)]


class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def _filetime_to_epoch(value: "_FILETIME") -> float:
    ticks = (int(value.dwHighDateTime) << 32) | int(value.dwLowDateTime)
    # FILETIME 是 1601-01-01 起的 100ns 计数
    return ticks / 10_000_000.0 - 11644473600.0


def _win_process_table() -> list[dict[str, Any]] | None:  # pragma: no cover - Windows
    """`CreateToolhelp32Snapshot` 枚举 + 每进程 CPU/内存；失败返回 None。"""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    psapi = ctypes.WinDLL("psapi", use_last_error=True)
    TH32CS_SNAPPROCESS = 0x00000002
    INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    PROCESS_VM_READ = 0x0010

    snapshot = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    if snapshot == INVALID_HANDLE_VALUE or snapshot is None:
        return None
    entries: list[dict[str, Any]] = []
    try:
        entry = _PROCESSENTRY32W()
        entry.dwSize = ctypes.sizeof(_PROCESSENTRY32W)
        ok = kernel32.Process32FirstW(snapshot, ctypes.byref(entry))
        while ok:
            pid = int(entry.th32ProcessID)
            item: dict[str, Any] = {
                "pid": pid,
                "ppid": int(entry.th32ParentProcessID),
                "name": str(entry.szExeFile),
                "cpu_seconds": 0.0,
                "rss": 0,
                "started": 0.0,
            }
            handle = kernel32.OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, False, pid
            )
            if handle:
                try:
                    creation = _FILETIME()
                    exit_time = _FILETIME()
                    kernel = _FILETIME()
                    user = _FILETIME()
                    if kernel32.GetProcessTimes(
                        handle,
                        ctypes.byref(creation),
                        ctypes.byref(exit_time),
                        ctypes.byref(kernel),
                        ctypes.byref(user),
                    ):
                        item["started"] = _filetime_to_epoch(creation)
                        kt = (int(kernel.dwHighDateTime) << 32) | int(kernel.dwLowDateTime)
                        ut = (int(user.dwHighDateTime) << 32) | int(user.dwLowDateTime)
                        item["cpu_seconds"] = (kt + ut) / 10_000_000.0
                    counters = _PROCESS_MEMORY_COUNTERS()
                    counters.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS)
                    if psapi.GetProcessMemoryInfo(
                        handle, ctypes.byref(counters), counters.cb
                    ):
                        item["rss"] = int(counters.WorkingSetSize)
                finally:
                    kernel32.CloseHandle(handle)
            entries.append(item)
            ok = kernel32.Process32NextW(snapshot, ctypes.byref(entry))
    finally:
        kernel32.CloseHandle(snapshot)
    return entries


def _win_process_cmdlines() -> dict[int, list[str]] | None:  # pragma: no cover - Windows
    """命令行映射 `{pid: argv}`；PowerShell 不可用/超时返回 None（调用方记 unknown）。"""
    import subprocess  # noqa: PLC0415 - 仅 Windows 分支用（顶层导入约束见测试）

    script = (
        "$OutputEncoding=[Console]::OutputEncoding=[Text.Encoding]::UTF8;"
        "Get-CimInstance Win32_Process | Select-Object ProcessId,CommandLine "
        "| ConvertTo-Json -Compress -Depth 2"
    )
    try:
        completed = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
            capture_output=True,
            timeout=15,
            check=False,
        )
    except Exception:  # noqa: BLE001 - 取不到就是取不到，不猜
        return None
    if completed.returncode != 0 or not completed.stdout:
        return None
    try:
        payload = json.loads(completed.stdout.decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return None
    if isinstance(payload, dict):
        payload = [payload]
    if not isinstance(payload, list):
        return None
    mapping: dict[int, list[str]] = {}
    for row in payload:
        if not isinstance(row, dict):
            continue
        pid = row.get("ProcessId")
        line = row.get("CommandLine")
        if isinstance(pid, int) and isinstance(line, str) and line.strip():
            mapping[pid] = _split_windows_cmdline(line)
    return mapping


def _split_windows_cmdline(line: str) -> list[str]:  # pragma: no cover - Windows
    """按 Windows 规则切命令行（保留引号内的空格）。"""
    import shlex  # noqa: PLC0415 - 仅 Windows 分支用

    try:
        return shlex.split(line, posix=False)
    except ValueError:
        return [line]


def _collect_for_report() -> tuple[list[dict[str, Any]] | None, str, str | None]:
    """采一轮快照；任何意外都收敛成 `unknown`——采集失败不该让上报循环崩掉。"""
    try:
        return collect_snapshot()
    except Exception as exc:  # noqa: BLE001 - 采集是可选块，异常只影响本块
        return None, "unknown", f"collect_failed:{exc.__class__.__name__}"


def _version_tuple(value: Any) -> tuple[int, ...] | None:
    """把 `3.8.10` / `3.3.9rc1` 这类版本串截成可比较的数字元组；解析不出返回 None。"""
    match = re.match(r"^(\d+)(?:\.(\d+))?(?:\.(\d+))?", str(value or ""))
    if match is None:
        return None
    return tuple(int(part or 0) for part in match.groups())


def _module_version(module: Any, distribution: str | None) -> str | None:
    """已安装版本：先查发行元数据，取不到退回模块 `__version__`，都没有就 None。"""
    if distribution:
        try:
            from importlib.metadata import version

            return str(version(distribution))
        except Exception:  # noqa: BLE001 - 元数据缺失不是错误，退回模块属性
            pass
    value = getattr(module, "__version__", None)
    return str(value) if value else None


def _platform_os() -> str:
    return "windows" if sys.platform.startswith("win") else sys.platform


def _check_dependency(
    name: str, distribution: str | None, minimum: tuple[int, ...]
) -> dict[str, Any]:
    """一项依赖的只读检查：能否导入、版本是否满足下限。

    `detail` 只放版本串或固定词 `missing`/`importable`——不写解释器路径、不写环境变量。
    """
    try:
        module = importlib.import_module(name)
    except Exception:  # noqa: BLE001 - 导入失败就是要报的结论
        return {"name": name, "ok": False, "detail": "missing"}
    version = _module_version(module, distribution)
    if not minimum or version is None:
        return {"name": name, "ok": True, "detail": version or "importable"}
    parsed = _version_tuple(version)
    if parsed is None:
        return {"name": name, "ok": True, "detail": version}
    return {"name": name, "ok": parsed >= minimum, "detail": version}


def environment_check_block(environment: dict[str, Any] | None) -> dict[str, str]:
    """把采集块归一化成**上报体**：只留 `status`/`reason_code`，reason 换成部署闭集。

    采集（`collect_environment`）与脚本 stdout 用的是契约闭集（`接口契约.md:1852`），
    而平台侧 report 只认 `部署与运维.md:76` 的闭集；两套码不同名，必须在这里对齐，否则
    `python_version` 这类码会一路进上报体——平台只做 reason_code 格式校验（长度 + 字符集），
    不会替调用方拦闭集外的值。

    `status` 由归一化后的 reason **派生**（`ENVIRONMENT_STATUS_BY_REASON`），不照抄入参：
    入参 status 与 reason 打架时以 reason 为准，绝不让 `passed` 与 `ok` 以外的码同现。
    认不出的 reason 记 `check_failed`/`unknown`——fail closed，不把沉默当通过。
    """
    raw = ""
    if isinstance(environment, dict):
        raw = str(environment.get("reason_code") or "").strip()
    reason = ENVIRONMENT_REASON_MAP.get(raw, "check_failed")
    return {"status": ENVIRONMENT_STATUS_BY_REASON[reason], "reason_code": reason}


def collect_environment() -> dict[str, Any]:
    """本机运行环境的只读预检（Python 版本 + 必需依赖导入/版本）。

    与随包交付的 `dfc_preflight.py` 同口径（契约 `接口契约.md:1852`、设计收口表 D-241）：
    节点登记后要由固定入口只读核验「Python 版本够、必需依赖在」，把结论放进普通上报的
    `environment_check`，服务端据此决定节点是否就绪（`identity.py::_advance_node_sample`
    的 `environment_ready`）——**报告本身不授予执行权**。

    输出只含安全闭集：`status`/`reason_code` 与契约闭集一致（passed/failed/unknown ×
    ok/python_version/dependency_missing/dependency_version/…），`passed`/`python`/
    `platform`/`checks` 是给运维定位用的补充事实。函数**不装依赖、不改环境、不联网**，
    也不回报环境变量、argv、路径或凭据（键名一个都不落 `FORBIDDEN_REPORT_KEYS`）。
    """
    current = tuple(sys.version_info[:3])
    python_text = ".".join(str(part) for part in current)
    checks: list[dict[str, Any]] = [
        {"name": "python", "ok": current >= ENVIRONMENT_PYTHON_MIN, "detail": python_text}
    ]
    for name, distribution, minimum in ENVIRONMENT_REQUIRED:
        checks.append(_check_dependency(name, distribution, minimum))

    missing = [item["name"] for item in checks[1:] if item["detail"] == "missing"]
    too_old = [
        item["name"] for item in checks[1:] if item["detail"] != "missing" and not item["ok"]
    ]
    if not checks[0]["ok"]:
        status, reason = "failed", "python_version"
    elif missing:
        status, reason = "failed", "dependency_missing"
    elif too_old:
        status, reason = "failed", "dependency_version"
    else:
        status, reason = "passed", "ok"
    return {
        "status": status,
        "reason_code": reason,
        "passed": status == "passed",
        "python": python_text,
        "platform": {"os": _platform_os(), "arch": platform.machine() or "unknown"},
        "checks": checks,
    }


def build_report(
    *,
    boot_id: str,
    report_seq: int,
    monotonic_elapsed_ms: int,
    capacity: dict[str, Any] | None = None,
    components: dict[str, Any] | None = None,
    collected_at: str | None = None,
    processes: list[dict[str, Any]] | None = None,
    quality: str = "good",
    environment: dict[str, Any] | None = None,
    broker_observations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """按契约 §9.13 组装一份报告。

    纯函数，便于单测：不读时钟、不读主机（调用方给值）。`nonce` 每次新生成，用来说明
    「这是一次新的发送」，与重试时原样重发的语义不冲突（重试复用同一份 dict）。

    进程快照是**可选块**，而且「省略」与「空数组」语义不同：

    - `processes` 给了且 `quality == "good"` → 带上该块（可能是合法的 `[]`，表示受管范围为空）；
    - 采集失败 / 质量不是 good / 明确给 `None` → **不写这个键**，服务端按「未提供」处理，
      既不刷新进程采样时间，也不会把「读不到」误读成「没有受管进程」。

    `environment_check` 同理是可选块，默认**不写**（`environment=None`）：服务端把缺这个键
    记为 `unknown`/`not_reported` 且不当故障，因此旧的调用方与单测的既有口径不受影响。

    写的时候一律过 `environment_check_block`：**只留 `status`/`reason_code` 两键**，并把
    reason 从契约闭集归一化到部署闭集（诊断键不上传）。
    """
    report: dict[str, Any] = {
        "report_schema_version": REPORT_SCHEMA_VERSION,
        "boot_id": boot_id,
        "report_seq": report_seq,
        "nonce": secrets.token_hex(8),
        "collected_at": collected_at or timeutil.fmt(timeutil.utcnow()),
        "monotonic_elapsed_ms": int(monotonic_elapsed_ms),
        "components": dict(components or {}),
        "capacity": dict(capacity if capacity is not None else collect_capacity()),
    }
    if processes is not None and quality == "good":
        report["processes"] = [dict(item) for item in processes]
    if environment is not None:
        # 环境预检是**普通报告**里的一块，不是执行许可：服务端只读 status/reason_code
        # 决定节点是否就绪（`identity.py::_advance_node_sample`）。省略该键 = 未上报，
        # 服务端记 `unknown`/`not_reported` 且不因此阻断——所以调用方要每轮都带同一份。
        # 落盘前裁成两键 + 换成部署闭集：多发的 passed/python/platform/checks 不外泄。
        report["environment_check"] = environment_check_block(environment)
    # `broker_observations` 是可选块：没配总线（dev/test 直连账本）就不写这个键，
    # 服务端按「本轮未上报」处理；写了就是真实采到的两腿样本（见 `bus_samples.py`）。
    if broker_observations:
        report["broker_observations"] = [dict(item) for item in broker_observations]
    return report


_REPORT_TLS_CONTEXT: Any = None
_REPORT_TLS_REASON = ""


def report_tls_context(url: str) -> Any:
    """报告通道的 TLS 上下文；不存在时返回 `None`（仅本机回环的开发/测试）。

    设计口径（`docs/design/部署与运维.md` §3.1 / §4 行「report 经 TLS 主动采集/上报」）：
    报告由独立的 `dfc-report` 进程上送，必须验证服务端证书信任链与服务端名称；不要求
    客户端证书（不引入 mTLS）。CA 用 `DFC_REPORT_CA_FILE` 指定（与运行日志上送同一
    文件键），未配置时用系统信任。失败一律抛 `LogConfigError`，不降级明文。
    """
    global _REPORT_TLS_CONTEXT, _REPORT_TLS_REASON
    scheme = urllib.parse.urlsplit(url).scheme.lower()
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    if scheme == "http" and host not in ("127.0.0.1", "localhost", "::1"):
        raise LogConfigError("报告通道必须使用 https；明文只允许本机回环的开发/测试")
    if scheme != "https":
        return None
    if _REPORT_TLS_CONTEXT is not None:
        return _REPORT_TLS_CONTEXT
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    # 与日志上送同理：显式写死，不提供任何关闭校验的开关
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    ca_file = (os.environ.get(LOG_CA_ENV) or "").strip()
    if ca_file:
        path = Path(ca_file)
        if not path.is_file():
            raise LogConfigError("DFC_REPORT_CA_FILE 指向的 CA 文件不存在或不是普通文件")
        try:
            context.load_verify_locations(cafile=str(path))
        except (OSError, ssl.SSLError) as err:
            raise LogConfigError(
                f"DFC_REPORT_CA_FILE 无法加载（{type(err).__name__}）"
            ) from err
    _REPORT_TLS_CONTEXT = context
    _REPORT_TLS_REASON = "ca" if ca_file else "system"
    return context


def _post(
    url: str,
    token: str,
    payload: dict[str, Any],
    timeout: float,
    context: Any = None,
) -> tuple[int, Any]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json",
        },
    )
    if context is None:
        try:
            context = report_tls_context(url)
        except LogConfigError as err:
            return 0, {"code": "tls_unavailable", "message": str(err)}
    try:
        with urllib.request.urlopen(request, timeout=timeout, context=context) as response:
            raw = response.read().decode("utf-8", "replace")
            return response.status, _loads(raw)
    except urllib.error.HTTPError as err:  # 4xx/5xx：把服务端的说明原样带出来
        raw = err.read().decode("utf-8", "replace")
        return err.code, _loads(raw)
    except urllib.error.URLError as err:
        return 0, {"code": "network", "message": f"连不上控制面：{err.reason}"}
    except (OSError, http.client.HTTPException) as err:
        # 控制面重启/断连时 getresponse() 可能直接抛 RemoteDisconnected（它是 OSError
        # 子类，但 urllib 只包 request 段，不包 getresponse 段），不能让一条断链把
        # 整个上报进程带走——返回可重试的网络错误，主循环下一轮继续。
        return 0, {"code": "network", "message": f"连接中断（{type(err).__name__}）"}


def _loads(raw: str) -> Any:
    try:
        return json.loads(raw) if raw.strip() else None
    except json.JSONDecodeError:
        return {"raw": raw}


def _message(receipt: Any) -> str:
    if isinstance(receipt, dict):
        data = receipt.get("data")
        if isinstance(data, dict) and data.get("metric_quality"):
            return f"已接收（可信度 {data['metric_quality']}）"
        text = receipt.get("message") or receipt.get("err") or receipt.get("raw")
        if text:
            return str(text)
    return "已接收"


#: 上报周期环境变量（节点侧没有数据库访问，改设置项只能由运维改这里/单元文件）
INTERVAL_ENV = "DFC_REPORT_INTERVAL"


def _resolve_interval(explicit: Any) -> float:
    """解析上报周期：显式 `--interval` → `DFC_REPORT_INTERVAL` → `DEFAULT_INTERVAL`。

    节点侧进程刻意只依赖标准库、不访问数据库（`部署与运维.md:82-90`：控制面设置改动
    不得要求节点侧读库），因此这里的来源顺序固定，且非法值**如实记 warning 并回落默认**，
    不静默纠正成某个「看起来合理」的数。
    """
    if explicit is not None:
        value = _positive_float(explicit)
        if value is not None:
            return value
        log.warning("--interval 不是正数（%r），改用 %s 秒", explicit, DEFAULT_INTERVAL)
        return float(DEFAULT_INTERVAL)
    raw = (os.environ.get(INTERVAL_ENV) or "").strip()
    if raw:
        value = _positive_float(raw)
        if value is not None:
            return value
        log.warning("%s 不是正数（%r），改用 %s 秒", INTERVAL_ENV, raw, DEFAULT_INTERVAL)
    return float(DEFAULT_INTERVAL)


def _positive_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def reports_url(api_url: str, node_id: str) -> str:
    return f"{api_url.rstrip('/')}/api/v1/internal/nodes/{node_id}/reports"


# --------------------------------------------------------------------------- #
# 独立节点心跳（契约 `docs/design/接口契约.md` §9.13.0；定稿 83）
# --------------------------------------------------------------------------- #
#
# 为什么另开一条链路：上报循环里串着进程探测、驱动查询与总线采样，任何一项卡住都会让
# 「节点还活着」这件事停摆——此前在线判据只由上报表推进（`identity.py::_advance_node_sample`
# 写 `heartbeat_at`），于是「采集卡住」与「进程已死」在库里长得一样，运维只能看见节点失联。
# 定稿 83 因此规定心跳是独立端点、独立游标、封闭字段，且「普通 reports 永不推进
# `heartbeat_at` 或续租」。反过来，心跳也不携带指标/进程/探活结论，它的存活**不**证明
# worker、NATS 或任务健康。
#
# 失败处理只降级不退出：网络结果未知时**原样重发同一份 body**（服务端按内容摘要判重放，
# 换 nonce 会被判 `node.report_conflict`）；409 → 序号 +1、新 nonce；400 `clock_skew` →
# 本序号没被接受，序号不变、换新 nonce 与新 sent_at。

#: 心跳周期环境变量与内置默认值（契约 §9.13.0：默认 60s，服务端按 missing_times=3 判失联）
HEARTBEAT_INTERVAL_ENV = "DFC_HEARTBEAT_INTERVAL"
DEFAULT_HEARTBEAT_INTERVAL = 60.0
#: 心跳游标文件名（与日志水位同目录；只存 boot_id 与已确认序号，不含令牌）
HEARTBEAT_STATE_FILE = "heartbeat_state.json"
#: 单次心跳的最大尝试次数
HEARTBEAT_ATTEMPTS = 3
#: 服务端把 409 当「本序号未被接受」：换序号重发；400 只换 nonce/sent_at（序号保留）
HEARTBEAT_CONFLICT_STATUS = 409
HEARTBEAT_REJECTED_STATUS = 400


def _resolve_heartbeat_interval(explicit: Any) -> float:
    """解析心跳周期：显式 → `DFC_HEARTBEAT_INTERVAL` → `DEFAULT_HEARTBEAT_INTERVAL`。

    与 `_resolve_interval` 同一套顺序与口径（非法值如实记 warning 并回落默认，不静默纠正）。
    """
    if explicit is not None:
        value = _positive_float(explicit)
        if value is not None:
            return value
        log.warning(
            "心跳周期不是正数（%r），改用 %s 秒", explicit, DEFAULT_HEARTBEAT_INTERVAL
        )
        return float(DEFAULT_HEARTBEAT_INTERVAL)
    raw = (os.environ.get(HEARTBEAT_INTERVAL_ENV) or "").strip()
    if raw:
        value = _positive_float(raw)
        if value is not None:
            return value
        log.warning(
            "%s 不是正数（%r），改用 %s 秒", HEARTBEAT_INTERVAL_ENV, raw, DEFAULT_HEARTBEAT_INTERVAL
        )
    return float(DEFAULT_HEARTBEAT_INTERVAL)


def _default_state_dir() -> Path:
    """心跳游标目录：与运行志水位同一个状态目录（`DFC_REPORT_STATE_DIR` 或日志目录下）。"""
    explicit = _state_dir_env()
    if explicit:
        return Path(explicit)
    return _default_log_dir() / LOG_STATE_DIR_NAME


class HeartbeatLoop:
    """独立心跳发送循环：自己的线程、自己的游标文件、自己的失败计数。

    边界（契约 §9.13.0）：心跳不读取、不携带任何指标/进程/任务信息，因此它**不能**被当作
    worker/NATS/任务健康的证据；反过来它也不允许等采集完成才发。
    """

    #: 单次发送的握手状态：只有这两个算「服务端已受理」
    ACCEPTED_STATUS = (200, 202)

    def __init__(
        self,
        *,
        api_url: str,
        node_id: str,
        token: str,
        boot_id: str,
        interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        timeout: float = DEFAULT_TIMEOUT,
        state_dir: Any = None,
        post: Any = None,
    ) -> None:
        self.api_url = api_url
        self.node_id = node_id
        self.token = token
        self.boot_id = boot_id
        self.interval = max(0.001, float(interval))
        self.timeout = float(timeout)
        self.state_dir = Path(state_dir) if state_dir is not None else _default_state_dir()
        self.url = heartbeat_wire.heartbeat_url(api_url, node_id)
        self._post = post or _post
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Any = None
        self._accepted_seq = self._load_state()
        #: 上一次未被服务端确认的 body（网络结果未知/400 时原样重发；确认后清空）
        self._pending: Any = None
        #: 最近一次被确认的 body（游标文件写它的 nonce/sent_at，便于现场排障）
        self._last_accepted: Any = None
        #: 连续发送失败次数（成功一次即清零）；只用于日志与自检，不做退避计算
        self.failures = 0
        self.last_status = 0
        #: 下一次该发的时刻（monotonic 秒）。进程启动时上报主循环已先同步发过一跳，
        #: 线程不得紧接着再发一跳——否则每次启动都会连发两个序号。
        self._next_due = time.monotonic()

    # -- 游标 ------------------------------------------------------------- #
    @property
    def state_path(self) -> Path:
        return self.state_dir / HEARTBEAT_STATE_FILE

    def _load_state(self) -> int:
        """读回本 boot 已确认的序号；换 boot（或文件损坏）一律从 1 重新开始。

        损坏就重来是安全的：服务端对「未登记 boot 的旧序号」判 409 `out_of_order`，
        客户端下一跳换序号即可，不会伪造在线。
        """
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return 0
        if not isinstance(data, dict) or data.get("boot_id") != self.boot_id:
            return 0
        seq = data.get("last_seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            return 0
        return seq

    def _persist(self) -> None:
        """原子写游标（临时文件 + `os.replace`）：半截 JSON 会让重启后退回序号 1 → 409。"""
        last = self._last_accepted or {}
        record = {
            "boot_id": self.boot_id,
            "last_seq": self._accepted_seq,
            "nonce": last.get("nonce"),
            "sent_at": last.get("sent_at"),
        }
        try:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            target = self.state_path
            tmp = target.with_name(target.name + ".tmp")
            tmp.write_text(
                json.dumps(record, ensure_ascii=False, sort_keys=True), encoding="utf-8"
            )
            os.replace(tmp, target)
        except OSError as err:  # 状态目录不可写：继续发，只是重启后序号会重来
            log.warning("心跳游标落盘失败（%s）：重启后序号将从 1 重新开始", err)

    # -- 发送 ------------------------------------------------------------- #
    def _body(self, seq: int, *, nonce: Any = None, sent_at: Any = None) -> dict[str, Any]:
        return heartbeat_wire.build_body(
            boot_id=self.boot_id, seq=seq, nonce=nonce, sent_at=sent_at
        )

    def send_once(self) -> int:
        """发一跳；返回服务端状态码（0 = 传输层失败）。

        绝不抛异常：心跳失败只告警，不能把上报进程带走（节点仍在工作，只是心跳链路坏了，
        这种情况要留在日志里看，而不是让上一级 supervisor 反复重启）。
        """
        with self._lock:
            self._next_due = time.monotonic() + self.interval
            seq = self._accepted_seq + 1
            # 上一跳若留下未被确认的 body（网络结果未知、400 被拒），原样重发它：
            # 服务端按内容摘要判 200 重放；换 nonce 反而会被判 409 冲突。
            payload = self._pending or self._body(seq)
            self._pending = payload
            self.last_status = 0
            for attempt in range(1, HEARTBEAT_ATTEMPTS + 1):
                try:
                    status, receipt = self._post(self.url, self.token, payload, self.timeout)
                except Exception as exc:  # noqa: BLE001 - 心跳链路故障不得影响上报
                    log.warning("心跳发送异常（第 %s 次）：%s", attempt, exc)
                    status, receipt = 0, {"code": "transport"}
                self.last_status = int(status or 0)
                if status in self.ACCEPTED_STATUS:
                    self._accepted_seq = int(payload["heartbeat_seq"])
                    self._pending = None
                    self._last_accepted = payload
                    self.failures = 0
                    self._persist()
                    if attempt > 1:
                        log.info("心跳第 %s 次尝试成功（seq=%s）", attempt, self._accepted_seq)
                    return status
                if status in FATAL_STATUS:
                    log.error(
                        "心跳被拒绝（第 %s 次）：%s；节点令牌可能已失效或节点已删除，"
                        "心跳继续按周期尝试",
                        attempt,
                        _message(receipt),
                    )
                    break
                if status == HEARTBEAT_CONFLICT_STATUS:
                    # 409：同序号异体或序号回退。该序号已被服务端判死，换下一个序号发新 body。
                    log.warning("心跳序号冲突（第 %s 次）：%s", attempt, _message(receipt))
                    seq = int(payload["heartbeat_seq"]) + 1
                    payload = self._body(seq)
                    self._pending = payload
                elif status == HEARTBEAT_REJECTED_STATUS:
                    # 400：本序号没被接受（典型是 clock_skew）。序号保留，换新 nonce 与新 sent_at。
                    log.warning("心跳被拒绝（第 %s 次）：%s", attempt, _message(receipt))
                    payload = self._body(int(payload["heartbeat_seq"]))
                    self._pending = payload
                else:
                    # 0/5xx：结果未知，原样重发同一份 body（服务端按摘要判重放）
                    log.warning("心跳未送达（第 %s 次）：%s", attempt, _message(receipt))
            self.failures += 1
            if self.failures == 1 or self.failures % 10 == 0:
                log.warning(
                    "心跳连续 %s 次未成功（seq=%s）：节点在线判据会停在上一跳，"
                    "请检查网络与节点令牌",
                    self.failures,
                    int(payload["heartbeat_seq"]),
                )
            return self.last_status

    # -- 线程 ------------------------------------------------------------- #
    def start(self) -> None:
        thread = threading.Thread(target=self._run, name="dfc-heartbeat", daemon=True)
        self._thread = thread
        thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            delay = self._next_due - time.monotonic()
            if delay > 0:
                self._stop.wait(delay)
                if self._stop.is_set():
                    return
            self.send_once()

    def close(self, *, wait: float | None = None) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and wait:
            thread.join(wait)

    def is_alive(self) -> bool:
        return bool(self._thread is not None and self._thread.is_alive())

    def __enter__(self) -> "HeartbeatLoop":
        self.start()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close(wait=5.0)


# --------------------------------------------------------------------------- #
# 服务运行日志：固定目录 JSONL 采集 → 有界批次 → 报告身份上送（契约 §9.17）
# --------------------------------------------------------------------------- #
#
# 与上面的「节点状态报告」是两条独立链路：报告证明节点活着，运行日志用于排障。契约
# §9.17.2 把上送限定为 **report 身份的节点凭据**，且必须走 TLS；§9.17.3 规定批次边界、
# 幂等语义与退避。本节的实现刻意只依赖标准库，并可注入 transport 以便单测。
#
# 三条硬约束（不要为了「方便」放宽）：
#
# 1. **不猜目录、不读他人文件**：只读本节点已批准的两个固定源文件
#    ``<log_dir>/dfc-worker.log`` 与 ``<log_dir>/dfc-report.log``；不做 glob、不读
#    ``*.log.2026-01-01`` 这类轮转副本（那是服务端仓库的事），也不 SSH/exec/读 stdout。
# 2. **安全失败**：地址不是 https，或证书配置不可用时，**拒绝上送**并说清原因；绝不
#    降级成明文 HTTP（日志里有主机名、任务标识，明文等于外泄）。
# 3. **不丢数据、不谎报**：只有拿到 200 且 ``accepted_through`` 前进时才推进本地
#    checkpoint（``accepted_through`` + 该偏移处的内容指纹）；轮转/截断/容量丢弃一律
#    显式记 ``gaps``，让服务端把不连续暴露给读日志的人。

#: 本节点批准的两个运行日志源（与 ``dfc/common/logging.py`` 的文件名一致）
LOG_SOURCES: tuple[str, ...] = ("dfc-worker", "dfc-report")

#: 单批上限：条目 + gap 区间合计 ≤200，整请求 ≤256KiB（契约 §9.17.3）
LOG_BATCH_MAX_UNITS = 200
LOG_BATCH_MAX_BYTES = 256 * 1024

#: 单条日志编码后上限；超长只截断 ``msg`` 并置 ``truncated``（契约 §9.17.3）
LOG_ENTRY_MAX_BYTES = 8 * 1024

#: 上送超时固定 5s（契约 §9.17.3；与状态报告的 ``DEFAULT_TIMEOUT`` 不是一个口径）
LOG_SEND_TIMEOUT = 5.0

#: 退避阶梯：1 → 2 → 4 → 8 → 16 → 30 秒，封顶 30s（契约 §9.17.3）
LOG_BACKOFF_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 16.0, 30.0)

#: 待发送预算：每源 32MiB、每节点 128MiB（契约 §9.17.3）
LOG_SOURCE_PENDING_BYTES = 32 * 1024 * 1024
LOG_NODE_PENDING_BYTES = 128 * 1024 * 1024

#: 保留期：14 天（契约 §9.17.3；超期条目在采集侧丢弃并记 ``expired`` gap）
LOG_RETENTION_DAYS = 14

#: 契约允许的 level 闭集；其余映射到最近的等级，不新增枚举值
LOG_LEVELS: tuple[str, ...] = ("DEBUG", "INFO", "WARNING", "ERROR")
LOG_LEVEL_ALIASES: dict[str, str] = {
    "WARN": "WARNING",
    "CRITICAL": "ERROR",
    "FATAL": "ERROR",
    "ALERT": "ERROR",
    "EMERGENCY": "ERROR",
    "NOTICE": "INFO",
    "TRACE": "DEBUG",
}

#: 契约允许的 gap 原因闭集（§9.17.3）
LOG_GAP_REASONS: tuple[str, ...] = ("capacity", "expired", "source_truncated")

#: 状态文件版本；格式变化必须同时改 ``_load_state`` 的校验
LOG_STATE_VERSION = 1
# 单次读取窗口的下限：小于它时，尾部窗口可能连一条完整行都容不下。
MIN_READ_WINDOW = 8 * 1024 * 1024

#: 状态文件字段（写盘顺序无关，读取时按键名取）
LOG_STATE_FIELDS: tuple[str, ...] = (
    "state_version",
    "source_id",
    "generation",
    "accepted_through",
    "acked_offset",
    "next_sequence",
    "gaps",
    "pending_close",
    "pending_fallback_ts",
    "stopped",
    "file_dev",
    "file_ino",
    "acked_tail_sha256",
    "updated_at",
)

#: checkpoint 内容指纹覆盖的字节数（``acked_offset`` 之前的最后 N 字节）
LOG_FINGERPRINT_BYTES = 64

#: 截断标记：只加在 ``msg`` 末尾，让读到的人知道这条不完整
LOG_TRUNCATION_MARK = "…<truncated>"

#: 目录与 TLS 配置来源（节点侧只读环境变量，不访问数据库）
LOG_DIR_ENV = "DFC_REPORT_LOG_DIR"
LOG_STATE_ENV = "DFC_REPORT_STATE_DIR"
#: 台账/既有文档里出现过的拼写别名（多了一个 ``-ER``）。两个都认、:data:`LOG_STATE_ENV` 优先：
#: 台账 68 按别名配置时旧代码静默落到 ``<log_dir>/.reporter-state``，运维看不出配错了。
LOG_STATE_ENV_ALIAS = "DFC_REPORTER_STATE_DIR"
LOG_CA_ENV = "DFC_REPORT_CA_FILE"
LOG_STATE_DIR_NAME = ".reporter-state"

#: 状态落盘失败的结构化降级 code（日志、状态文件 ``stopped.code``、告警匹配都用这两个字面量）
STATE_DISK_FULL_CODE = "reporter.state_disk_full"
STATE_DIR_UNUSABLE_CODE = "reporter.state_dir_unusable"
#: 可自愈的降级 code：每轮重新尝试落盘，成功即复位 ``stopped``，不需要人工删状态文件
STATE_DEGRADED_CODES: tuple[str, ...] = (STATE_DISK_FULL_CODE, STATE_DIR_UNUSABLE_CODE)
#: 降级 ``stopped.message`` 模板（``%s`` = code）：措辞必须说明「会自愈」，否则读者会当成终态
STATE_DEGRADED_MESSAGE = (
    "状态文件无法持久化（%s）：本源已停止上送，水位保持在上次落盘值；"
    "每轮自动重试落盘，恢复后自动复位并从已确认位置重读"
)

#: 传输层状态（``LogUploader.status()`` 的机器可判字段；``disabled_reason`` 保留细粒度原因）
TRANSPORT_ENABLED = "enabled"
TRANSPORT_DISABLED = "transport_disabled"

#: 自述日志节流：同类问题 60s 内只说一次（避免「上送失败」刷进自己的 spool 形成回环）
LOG_THROTTLE_SECONDS = 60.0


def _state_dir_env() -> str:
    """状态目录的环境变量取值：``DFC_REPORT_STATE_DIR`` 优先，沿用台账别名兜底。

    两个都设且不同时以正式名为准（别名只为兼容既有台账，不再扩散）。
    """
    for name in (LOG_STATE_ENV, LOG_STATE_ENV_ALIAS):
        value = (os.environ.get(name) or "").strip()
        if value:
            return value
    return ""


class LogConfigError(RuntimeError):
    """运行日志上送的安全/配置前置不满足（不降级，只报告原因）。"""


class _LogResponse:
    """transport 的统一返回：状态码 + 已解析 JSON + 小写键响应头。"""

    __slots__ = ("status", "body", "headers")

    def __init__(self, status: Any, body: Any = None, headers: Any = None) -> None:
        try:
            self.status = int(status)
        except (TypeError, ValueError):
            self.status = 0
        self.body = body
        self.headers = {str(key).lower(): str(value) for key, value in dict(headers or {}).items()}

    def header(self, name: str) -> str | None:
        return self.headers.get(name.lower())


def _as_log_response(raw: Any) -> _LogResponse:
    """把注入 transport 的返回值归一成 :class:`_LogResponse`。"""
    if isinstance(raw, _LogResponse):
        return raw
    if isinstance(raw, dict):
        return _LogResponse(raw.get("status"), raw.get("body"), raw.get("headers"))
    if isinstance(raw, (tuple, list)) and raw:
        status = raw[0]
        body = raw[1] if len(raw) > 1 else None
        headers = raw[2] if len(raw) > 2 else None
        return _LogResponse(status, body, headers)
    raise TypeError("transport 返回值既不是 _LogResponse，(status, body) 也不是 dict")


def _now_iso() -> str:
    return _rfc3339(datetime.now(timezone.utc))


def _rfc3339(moment: datetime) -> str:
    """契约要求带时区的毫秒精度时间；本地日志是 ``+08:00``，上送统一换算成 UTC。"""
    utc = moment.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def _parse_ts(value: Any) -> datetime | None:
    """解析 ISO 8601（含 ``Z``/偏移）；无时区的按 UTC 解释，解析不了返回 ``None``。"""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text[-1] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _normalize_level(value: Any) -> str:
    if not isinstance(value, str):
        return "INFO"
    upper = value.strip().upper()
    upper = LOG_LEVEL_ALIASES.get(upper, upper)
    return upper if upper in LOG_LEVELS else "INFO"


def _short_text(value: Any, limit: int) -> str:
    if not isinstance(value, str):
        return ""
    text = value.strip()
    return text if len(text) <= limit else text[:limit]


def _truncate_utf8(text: str, limit: int) -> tuple[str, bool]:
    """按 UTF-8 字节截断，不切断多字节字符；返回 ``(文本, 是否截断)``。"""
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text, False
    mark = LOG_TRUNCATION_MARK.encode("utf-8")
    budget = max(0, limit - len(mark))
    head = raw[:budget]
    # 去掉尾部被切断的续字节（0b10xxxxxx），否则 decode 会丢整个字符
    while head and (head[-1] & 0xC0) == 0x80:
        head = head[:-1]
    return head.decode("utf-8", "ignore") + LOG_TRUNCATION_MARK, True


def _line_ts(line: bytes) -> Any:
    """只取一行里的 ``ts``（保留期裁剪用）；解析失败返回 ``None``。"""
    try:
        item = json.loads(line.decode("utf-8", "replace"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return item.get("ts") if isinstance(item, dict) else None


def _retry_after_seconds(value: Any) -> float | None:
    """``Retry-After`` 的秒数形式；HTTP-date 形式不解析（回退到退避阶梯）。"""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        return None
    if seconds < 0:
        return None
    return min(seconds, 300.0)


def logs_url(api_url: str, node_id: str) -> str:
    """``POST /api/v1/nodes/{id}/runtime-log-batches``（契约 §9.17.2）。"""
    return f"{api_url.rstrip('/')}/api/v1/nodes/{node_id}/runtime-log-batches"


def _default_log_dir() -> Path:
    """本机日志目录：``DFC_REPORT_LOG_DIR`` → ``dfc.config.LOG_DIR`` → 源码树 ``logs/``。

    ``dfc.config`` 在导入时会校验一堆环境变量（缺 key 直接抛 ``ConfigError``），所以
    必须延迟导入并兜底：节点侧只装了 dfc 本体时也要能定位到进程真正写的目录。
    """
    explicit = (os.environ.get(LOG_DIR_ENV) or "").strip()
    if explicit:
        return Path(explicit)
    try:
        from dfc import config as dfc_config

        return Path(str(dfc_config.LOG_DIR))
    except Exception:  # noqa: BLE001 - 配置不可用不应阻断上报
        return Path(__file__).resolve().parents[2] / "logs"


def _throttled(level: int, key: str, message: str, *args: Any) -> None:
    """同类日志按 ``LOG_THROTTLE_SECONDS`` 节流（只影响本模块自己的日志）。"""
    now = time.monotonic()
    last = _LOG_THROTTLE.get(key)
    if last is not None and now - last < LOG_THROTTLE_SECONDS:
        return
    _LOG_THROTTLE[key] = now
    log.log(level, message, *args)


_LOG_THROTTLE: dict[str, float] = {}


def _entry_from_line(
    raw: bytes,
    *,
    sequence: int,
    fallback_ts: str,
    max_bytes: int = LOG_ENTRY_MAX_BYTES,
) -> dict[str, Any] | None:
    """把一行 JSONL 归一成契约条目；无法识别为日志记录时返回 ``None``（跳过）。"""
    text = raw.decode("utf-8", "replace").strip()
    if not text:
        return None
    try:
        item = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(item, dict):
        return None
    message = item.get("msg")
    if not isinstance(message, str):
        message = item.get("message")
    if not isinstance(message, str):
        # `common.emit()` 写出的结构化事件行只有 `event`（如 worker_ready/worker_idle），
        # 没有 msg/message。它们是正经日志，用事件名当 message，不要当成坏行改写级别。
        event = item.get("event")
        if isinstance(event, str) and event.strip():
            message = event.strip()
    if not isinstance(message, str):
        return None  # 没有 msg/message/event 的行不是日志记录，宁可跳过也不编造
    stamp = _parse_ts(item.get("ts")) or _parse_ts(fallback_ts) or datetime.now(timezone.utc)
    truncated = False
    # 先按「条目总上限 - 其他字段大致开销」截断，再按实际编码长度收敛
    budget = max(1, max_bytes - 512)
    message, truncated = _truncate_utf8(message, budget)
    payload: dict[str, Any] = {
        "sequence": int(sequence),
        "ts": _rfc3339(stamp),
        "level": _normalize_level(item.get("level")),
        "logger": (
            _short_text(item.get("logger"), 200)
            or _short_text(item.get("role"), 200)
            or "dfc.unknown"
        ),
        "msg": message,
    }
    trace_id = item.get("trace_id")
    if isinstance(trace_id, str) and trace_id.strip():
        payload["trace_id"] = trace_id.strip()[:128]
    payload["truncated"] = bool(truncated)

    def _size() -> int:
        return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    while _size() > max_bytes and budget > 1:
        budget = max(1, budget - 256)
        payload["msg"], _ = _truncate_utf8(message, budget)
        payload["truncated"] = True
    if _size() > max_bytes:
        # 极端情况（超长 logger/trace_id）：这条无法在 8KiB 内表达，整条跳过
        return None
    return payload


def _merge_gap_reason(existing: str, incoming: str) -> str:
    """合并相邻 gap 的原因：保留信息量更大的那个（三种原因都是数据确实丢了）。"""
    order = {"expired": 0, "capacity": 1, "source_truncated": 2}
    if existing == incoming:
        return existing
    return existing if order.get(existing, 0) >= order.get(incoming, 0) else incoming


def _malformed_entry(
    raw: bytes,
    *,
    sequence: int,
    fallback_ts: str,
    max_bytes: int = LOG_ENTRY_MAX_BYTES,
) -> dict[str, Any]:
    """把无法解析的日志行做成一条告警条目，保住序号连续性（不伪造 gap）。"""
    text = raw.decode("utf-8", "replace").strip()
    message = "无法解析的日志行：" + text
    budget = max(1, max_bytes - 512)
    message, _ = _truncate_utf8(message, budget)
    payload: dict[str, Any] = {
        "sequence": int(sequence),
        "ts": fallback_ts,
        "level": "WARNING",
        "logger": "dfc.report",
        "msg": message,
        "truncated": True,
    }

    def _size() -> int:
        return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    while _size() > max_bytes and budget > 1:
        budget = max(1, budget - 256)
        payload["msg"], _ = _truncate_utf8(message, budget)
    if _size() > max_bytes:
        payload["msg"] = ""
    return payload


class LogUploader:
    """把一个节点的两个运行日志源按契约分批上送。

    用法与生命周期由 :func:`run` 负责；本类也可单独用于自检（``--logs-once``）。
    状态文件是**唯一**的可信进度记录：``accepted_through`` 是服务端确认过的最后序号，
    ``acked_offset`` 是对应文件偏移，``acked_tail_sha256`` 是该偏移前的内容指纹——
    三者一起才能证明「本地这个文件的这一段确实被确认过」，否则按轮转/截断处理。

    单写者假设：一个节点只跑一个 ``dfc-report``（systemd 单元保证），本类不加文件锁；
    多实例同时写同一状态目录会造成重复上送/水印回退，属于部署错误。
    """

    def __init__(
        self,
        *,
        api_url: str,
        node_id: str,
        token: str,
        log_dir: Any = None,
        state_dir: Any = None,
        ca_file: Any = None,
        sources: tuple[str, ...] = LOG_SOURCES,
        transport: Any = None,
        sleep: Any = None,
        clock: Any = None,
        source_budget: int | None = None,
        node_budget: int | None = None,
        batch_units: int | None = None,
        batch_bytes: int | None = None,
        entry_bytes: int | None = None,
        retention_days: float | None = None,
        max_attempts: int | None = None,
        backoff: tuple[float, ...] | None = None,
        timeout: float | None = None,
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.node_id = node_id
        self.token = token
        self.log_dir = Path(log_dir) if log_dir else _default_log_dir()
        explicit_state = _state_dir_env()  # DFC_REPORT_STATE_DIR 优先，兼容 DFC_REPORTER_STATE_DIR 别名
        if state_dir:
            self.state_dir = Path(state_dir)
        elif explicit_state:
            self.state_dir = Path(explicit_state)
        else:
            self.state_dir = self.log_dir / LOG_STATE_DIR_NAME
        self.ca_file = ca_file if ca_file is not None else (os.environ.get(LOG_CA_ENV) or "").strip()
        self.sources = tuple(sources)
        self.source_budget = int(source_budget or LOG_SOURCE_PENDING_BYTES)
        self.node_budget = int(node_budget or LOG_NODE_PENDING_BYTES)
        self.batch_units = int(batch_units or LOG_BATCH_MAX_UNITS)
        self.batch_bytes = int(batch_bytes or LOG_BATCH_MAX_BYTES)
        self.entry_bytes = int(entry_bytes or LOG_ENTRY_MAX_BYTES)
        self.retention_days = float(retention_days if retention_days is not None else LOG_RETENTION_DAYS)
        self.timeout = float(timeout if timeout is not None else LOG_SEND_TIMEOUT)
        self.backoff = tuple(float(item) for item in (backoff or LOG_BACKOFF_SECONDS))
        self.max_attempts = max(1, int(max_attempts or 4))
        self._sleep = sleep or time.sleep
        self._clock = clock or time.time
        self._transport = transport
        self._tls_context: Any = None
        # ``disabled_reason`` 是细粒度原因（tls_required / tls_ca_unavailable），
        # ``transport_status`` 给出机器可判的结论：链路是否可用（不再靠「日志里没说话」推断）
        self.transport_status = TRANSPORT_ENABLED
        self.disabled_reason: str | None = None
        self.disabled_detail: str = ""
        if transport is None:
            self._prepare_transport()

    def status(self) -> dict[str, Any]:
        """自检/告警用的结构化状态（不参与上送载荷，也不含令牌）。"""
        return {
            "transport": self.transport_status,
            "transport_reason": self.disabled_reason,
            "transport_detail": self.disabled_detail,
            "state_dir": str(self.state_dir),
            "log_dir": str(self.log_dir),
            "sources": list(self.sources),
        }

    # ------------------------------------------------------------------ #
    # 传输前置：TLS 配置（缺配置 = 安全失败，不降级明文）
    # ------------------------------------------------------------------ #
    def _prepare_transport(self) -> None:
        scheme = urllib.parse.urlsplit(self.api_url).scheme.lower()
        if scheme != "https":
            self.transport_status = TRANSPORT_DISABLED
            self.disabled_reason = "tls_required"
            self.disabled_detail = "控制面地址不是 https，明文上送运行日志被禁止"
            return
        try:
            self._tls_context = self._build_tls_context()
        except LogConfigError as err:
            self.transport_status = TRANSPORT_DISABLED
            self.disabled_reason = "tls_ca_unavailable"
            self.disabled_detail = str(err)

    def _build_tls_context(self) -> Any:
        context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
        # 显式写死：不允许调用方用任何开关关掉校验（降级明文/跳过校验都是禁止的）
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED
        if self.ca_file:
            path = Path(str(self.ca_file))
            if not path.is_file():
                raise LogConfigError("配置的 CA 证书文件不存在或不是普通文件")
            try:
                context.load_verify_locations(cafile=str(path))
            except (OSError, ssl.SSLError) as err:
                raise LogConfigError(f"配置的 CA 证书无法加载（{type(err).__name__}）") from err
        return context

    def _default_transport(self, url: str, token: str, body: bytes) -> _LogResponse:
        request = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json; charset=UTF-8",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout, context=self._tls_context
            ) as response:
                raw = response.read().decode("utf-8", "replace")
                return _LogResponse(response.status, _loads(raw), dict(response.headers))
        except urllib.error.HTTPError as err:  # 4xx/5xx：保留服务端的说明与响应头
            raw = err.read().decode("utf-8", "replace")
            return _LogResponse(err.code, _loads(raw), dict(err.headers or {}))
        except urllib.error.URLError as err:
            return _LogResponse(0, {"code": "network", "message": f"连不上控制面：{err.reason}"}, {})
        except (TimeoutError, OSError) as err:
            return _LogResponse(0, {"code": "network", "message": f"网络错误（{type(err).__name__}）"}, {})

    def _send(self, url: str, body: bytes) -> _LogResponse:
        if self._transport is not None:
            return _as_log_response(self._transport(url, self.token, body, self.timeout))
        return self._default_transport(url, self.token, body)

    # ------------------------------------------------------------------ #
    # 状态文件（原子写）
    # ------------------------------------------------------------------ #
    def _log_path(self, source: str) -> Path:
        return self.log_dir / f"{source}.log"

    def _state_path(self, source: str) -> Path:
        return self.state_dir / f"{source}.state.json"

    @staticmethod
    def _new_state(source: str) -> dict[str, Any]:
        return {
            "state_version": LOG_STATE_VERSION,
            "source_id": source,
            "generation": 1,
            "accepted_through": 0,
            "acked_offset": 0,
            "next_sequence": 1,
            "gaps": [],
            "pending_close": False,
            "pending_fallback_ts": None,
            "stopped": None,
            "file_dev": None,
            "file_ino": None,
            "acked_tail_sha256": None,
            "updated_at": _now_iso(),
        }

    def _load_state(self, source: str) -> dict[str, Any]:
        path = self._state_path(source)
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return self._new_state(source)
        downloaded = raw.decode("utf-8")
        try:
            data = json.loads(downloaded)
        except json.JSONDecodeError as err:
            raise ValueError("状态文件不是合法 JSON") from err
        if not isinstance(data, dict) or data.get("state_version") != LOG_STATE_VERSION:
            raise ValueError("状态文件版本不受支持")
        state = self._new_state(source)
        for key in LOG_STATE_FIELDS:
            if key in data:
                state[key] = data[key]
        # 类型兜底：坏字段按「未开始」处理会静默重发，宁可当作损坏
        for key in ("generation", "accepted_through", "acked_offset", "next_sequence"):
            value = state.get(key)
            if isinstance(value, bool) or not isinstance(value, int) or value < (0 if key != "generation" else 1):
                raise ValueError(f"状态文件字段 {key} 非法")
        if not isinstance(state.get("gaps"), list) or not isinstance(state.get("pending_close"), bool):
            raise ValueError("状态文件字段 gaps/pending_close 非法")
        return state

    def _save_state(self, source: str, state: dict[str, Any]) -> bool:
        """原子写：临时文件 + fsync + ``os.replace``，崩溃时不会留下半个状态。

        返回**是否真的落盘**。状态目录不可建、磁盘满、配额不足都属于「状态可观测地
        不可持久化」，这些不抛异常，而是按结构化 code（``reporter.state_disk_full`` /
        ``reporter.state_dir_unusable``）降级并返回 ``False``：调用方据此不再按未落盘的
        水位推进，也不再继续往服务端发送（否则恢复后重放会撞序号冲突）。
        """
        path = self._log_path(source)
        try:
            stat_result = path.stat()
        except OSError:
            stat_result = None
        state["state_version"] = LOG_STATE_VERSION
        state["source_id"] = source
        state["updated_at"] = _now_iso()
        if stat_result is not None:
            state["file_dev"] = int(stat_result.st_dev)
            state["file_ino"] = int(stat_result.st_ino)
            offset = int(state.get("acked_offset") or 0)
            if 0 < offset <= stat_result.st_size:
                state["acked_tail_sha256"] = self._tail_fingerprint(path, offset)
            elif offset == 0:
                state["acked_tail_sha256"] = None
        target = self._state_path(source)
        try:
            # mkdir 与写盘是同一件事（状态目录建不出来 = 状态落不下去），必须进同一个
            # 降级分支：放在 try 外面时，目录不可建会冒泡成「本轮本地 IO 失败」，
            # 既不写结构化 code，也不给运行期一个明确的降级状态。
            self.state_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            self._degrade_state_write(
                source, state, self._degrade_code(exc, default=STATE_DIR_UNUSABLE_CODE), exc
            )
            return False
        blob = json.dumps(
            {key: state.get(key) for key in LOG_STATE_FIELDS},
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
        try:
            self._write_state(target, blob)
        except OSError as exc:
            if exc.errno not in (errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)):
                raise
            # 磁盘满：不能把水位落盘，也不能继续按未落盘的水位推进——先停本源上送，
            # 水位保持在上次成功落盘的位置。
            self._degrade_state_write(source, state, STATE_DISK_FULL_CODE, exc)
            return False
        return True

    @staticmethod
    def _degraded_stopped(state: dict[str, Any]) -> bool:
        """本轮是否已因「状态落不了盘」进入降级：此时内存水位不可信，不能再往前走。"""
        stopped = state.get("stopped")
        if not isinstance(stopped, dict):
            return False
        return str(stopped.get("code") or "") in STATE_DEGRADED_CODES

    @staticmethod
    def _degrade_code(exc: OSError, *, default: str) -> str:
        """errno → 降级 code：满盘/超配额一律算 disk_full，其余交给调用方给的默认值。"""
        if exc.errno in (errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)):
            return STATE_DISK_FULL_CODE
        return default

    def _degrade_state_write(
        self, source: str, state: dict[str, Any], code: str, exc: OSError
    ) -> None:
        """状态落不了盘：只留内存标记 + 一条含 code 的结构化 ERROR，绝不推进水位。

        日志同时给出**磁盘上真实的 acked_offset**（上次成功落盘的值）与本轮已推进的
        内存值——两者不同正是「水位没落地」的证据，只看内存值会让读者以为已经持久化。
        不声明 gap：没有丢弃任何编号或本地日志，伪造 gap 等于谎报数据缺口。
        这里也是自愈的起点：标记可被下一轮成功的 ``_save_state`` 清除。
        """
        persisted = self._persisted_acked_offset(source)
        memory = int(state.get("acked_offset") or 0)
        if not state.get("stopped"):
            state["stopped"] = {
                "code": code,
                "message": STATE_DEGRADED_MESSAGE % code,
                "at": _now_iso(),
            }
        _throttled(
            logging.ERROR,
            f"state-degraded:{source}:{code}",
            "code=%s 源 %s 的状态文件写入失败（%s），已停止该源本轮上送：磁盘上已确认水位 %s，"
            "内存已推进至 %s（未落盘）；不伪造 gap，恢复后下一轮自动复位并从已确认位置重读",
            code,
            source,
            type(exc).__name__,
            persisted,
            memory,
        )

    def _persisted_acked_offset(self, source: str) -> int:
        """磁盘上真实落盘的 ``acked_offset``；读不到就算 0（绝不把内存值当成已持久化）。"""
        try:
            data = json.loads(self._state_path(source).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return 0
        value = data.get("acked_offset") if isinstance(data, dict) else None
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return 0
        return value

    @staticmethod
    def _write_state(target: Path, blob: bytes) -> None:
        """临时文件 + fsync + 原子替换；失败时清掉临时文件并把 OSError 交给调用方降级。"""
        tmp = target.with_name(target.name + ".tmp")
        try:
            with open(tmp, "wb") as handle:
                handle.write(blob)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, target)
        except OSError:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise

    @staticmethod
    def _tail_fingerprint(path: Path, offset: int) -> str | None:
        if offset <= 0:
            return None
        start = max(0, offset - LOG_FINGERPRINT_BYTES)
        try:
            with path.open("rb") as handle:
                handle.seek(start)
                chunk = handle.read(offset - start)
        except OSError:
            return None
        return hashlib.sha256(chunk).hexdigest()

    @staticmethod
    def _next_newline(path: Path, start: int) -> int | None:
        """返回 ``start`` 之后第一个换行的下一字节偏移；64 KiB 内没有换行则 None。"""
        with path.open("rb") as handle:
            handle.seek(start)
            head = handle.read(64 * 1024)
        index = head.find(b"\n")
        return start + index + 1 if index >= 0 else None

    @staticmethod
    def _count_lines(path: Path, start: int, end: int) -> int:
        """流式数 ``[start, end)`` 内的换行数，内存上限 1 MiB。"""
        total = 0
        remaining = max(0, end - start)
        with path.open("rb") as handle:
            handle.seek(start)
            while remaining > 0:
                chunk = handle.read(min(1024 * 1024, remaining))
                if not chunk:
                    break
                total += chunk.count(b"\n")
                remaining -= len(chunk)
        return total

    # ------------------------------------------------------------------ #
    # 序号与 gap 记账
    # ------------------------------------------------------------------ #
    @staticmethod
    def _base_sequence(state: dict[str, Any]) -> int:
        gaps = state.get("gaps") or []
        if gaps:
            return int(gaps[-1]["to_sequence"]) + 1
        return int(state["accepted_through"]) + 1

    def _record_gap(self, state: dict[str, Any], count: int, reason: str) -> None:
        """在待发送前缀处记一段缺口；与已有末段相邻时合并（区间必须不重叠）。"""
        if count <= 0:
            return
        from_sequence = self._base_sequence(state)
        to_sequence = from_sequence + count - 1
        gaps = state["gaps"]
        if gaps and int(gaps[-1]["to_sequence"]) + 1 == from_sequence:
            gaps[-1]["to_sequence"] = to_sequence
            gaps[-1]["reason"] = _merge_gap_reason(str(gaps[-1].get("reason")), reason)
        else:
            gaps.append({"from_sequence": from_sequence, "to_sequence": to_sequence, "reason": reason})

    # ------------------------------------------------------------------ #
    # 采集
    # ------------------------------------------------------------------ #
    def _rotated(self, state: dict[str, Any], path: Path, stat_result: os.stat_result) -> bool:
        if state.get("file_dev") is None or state.get("file_ino") is None:
            return False  # 首次采集：从文件头开始按预算裁剪，不当作轮转
        if (int(stat_result.st_dev), int(stat_result.st_ino)) != (
            int(state["file_dev"]),
            int(state["file_ino"]),
        ):
            return True  # 文件被换掉（日志轮转）
        offset = int(state["acked_offset"])
        if stat_result.st_size < offset:
            return True  # 原地被截断
        if offset > 0:
            current = self._tail_fingerprint(path, offset)
            if current is not None and state.get("acked_tail_sha256") and current != state["acked_tail_sha256"]:
                return True  # 同 inode 但内容被替换（copytruncate 之外的改写）
        return False

    def _begin_close(self, source: str, state: dict[str, Any], stat_result: os.stat_result) -> None:
        """轮转/截断：把「已确认之后的所有序号」收成一段 gap，并封代。

        精确值来自 ``next_sequence``（上次采集读到哪儿），再并上未知的尾部一格；
        一旦封代，本代不再读文件，只补 gap，确认后才 ``generation + 1``。
        """
        accepted = int(state["accepted_through"])
        base = self._base_sequence(state)
        next_sequence = int(state.get("next_sequence") or base)
        upper = max(next_sequence - 1, base)
        state["gaps"] = [
            {
                "from_sequence": accepted + 1,
                "to_sequence": upper,
                "reason": "source_truncated",
            }
        ]
        state["next_sequence"] = upper + 1
        state["pending_close"] = True
        state["acked_offset"] = 0
        state["acked_tail_sha256"] = None
        state["file_dev"] = int(stat_result.st_dev)
        state["file_ino"] = int(stat_result.st_ino)
        self._save_state(source, state)
        _throttled(
            logging.WARNING,
            f"rotate:{source}",
            "源 %s 发生轮转/截断（代际 %s）：补 gap %s-%s（source_truncated）",
            source,
            state["generation"],
            accepted + 1,
            upper,
        )

    def _finish_close(self, source: str, state: dict[str, Any]) -> bool:
        """gap 已被确认：开新代际，从头开始读新文件。返回「代际切换是否已落盘」。"""
        state["generation"] = int(state["generation"]) + 1
        state["accepted_through"] = 0
        state["acked_offset"] = 0
        state["next_sequence"] = 1
        state["gaps"] = []
        state["pending_close"] = False
        state["file_dev"] = None
        state["file_ino"] = None
        state["acked_tail_sha256"] = None
        if not self._save_state(source, state):
            # 新代际没落盘：磁盘上还是旧代际，不能按内存里的新代际继续读盘（否则恢复后
            # 会用错误的 generation 重发整份文件）。
            return False
        _throttled(
            logging.INFO,
            f"closed:{source}",
            "源 %s 已进入新代际 %s",
            source,
            state["generation"],
        )
        return True

    def _trim_front(
        self, source: str, state: dict[str, Any], path: Path, want_bytes: int
    ) -> None:
        """从待发送前缀丢弃约 ``want_bytes`` 字节（按整行），记 ``capacity`` gap。"""
        if want_bytes <= 0:
            return
        offset = int(state["acked_offset"])
        try:
            with path.open("rb") as handle:
                handle.seek(offset)
                data = handle.read(want_bytes)
        except OSError:
            return
        if not data:
            return
        last = data.rfind(b"\n")
        if last < 0:
            return  # 窗口里没有完整行：不拆行，下轮再裁
        consumed = last + 1
        dropped = data[:consumed].count(b"\n")
        state["acked_offset"] = offset + consumed
        self._record_gap(state, dropped, "capacity")
        self._save_state(source, state)

    def _read_entries(
        self,
        source: str,
        state: dict[str, Any],
        path: Path,
        stat_result: os.stat_result,
    ) -> list[dict[str, Any]]:
        """从 ``acked_offset`` 读出完整行，按预算/保留期丢弃前缀，再编号。

        只消费**以换行结尾**的行：写日志的进程可能正写到一半，把半行当记录会把
        后续字节永久错位（这条约束也是「重发必须原样」的前提）。
        """
        offset = int(state["acked_offset"])
        size = int(stat_result.st_size)
        if size <= offset:
            state["next_sequence"] = self._base_sequence(state)
            self._save_state(source, state)
            return []
        # 长期离线后 backlog 可能是 GB 级：先按窗口把「确定要丢的前缀」流式数
        # 出来并记 capacity gap，再只读窗口内字节。整份 read 会先 OOM 再谈预算。
        window = max(int(self.source_budget) * 2, MIN_READ_WINDOW)
        if size - offset > window:
            start = size - window
            try:
                newline = self._next_newline(path, start)
                skipped = self._count_lines(path, offset, newline) if newline is not None else 0
            except OSError:
                return []
            if newline is not None and newline > offset:
                offset = newline
                state["acked_offset"] = offset
                self._record_gap(state, skipped, "capacity")
        try:
            with path.open("rb") as handle:
                handle.seek(offset)
                data = handle.read(size - offset)
        except OSError:
            return []
        complete = data.rfind(b"\n")
        if complete < 0:
            return []  # 只有半行：等它写完
        data = data[: complete + 1]

        capacity_dropped = 0
        if len(data) > self.source_budget:
            cut = len(data) - self.source_budget
            newline = data.find(b"\n", cut)
            cut = newline + 1 if newline >= 0 else len(data)
            capacity_dropped = data[:cut].count(b"\n")
            offset += cut
            data = data[cut:]
            # 丢弃后 offset 可能已越过文件尾，下次 stat 会重新对齐
            state["acked_offset"] = offset

        entries: list[dict[str, Any]] = []
        pos = 0
        while pos < len(data):
            end = data.find(b"\n", pos)
            if end < 0:
                break
            line = data[pos:end]
            if not line.strip():
                pos = end + 1
                continue  # 空行不是日志记录，不占用序号
            entries.append({"line": line, "end_offset": offset + end + 1})
            pos = end + 1

        # 保留期：只丢时间连续的前缀（乱序时间戳不制造中间空洞）
        cutoff = datetime.fromtimestamp(self._clock(), timezone.utc) - timedelta(
            days=self.retention_days
        )
        expired = 0
        drop_end = 0
        for item in entries:
            parsed = _parse_ts(_line_ts(item["line"]))
            if parsed is not None and parsed < cutoff:
                expired += 1
                drop_end = item["end_offset"]
            else:
                break
        if expired:
            entries = entries[expired:]
            state["acked_offset"] = drop_end

        base = self._base_sequence(state)
        total_dropped = capacity_dropped + expired
        if total_dropped:
            reason = "expired" if expired else "capacity"
            self._record_gap(state, total_dropped, reason)
            _throttled(
                logging.WARNING,
                f"drop:{source}",
                "源 %s 待发送内容超预算/超保留期：丢弃 %s 条并记 %s gap",
                source,
                total_dropped,
                reason,
            )

        # 无 ts 的行走「批次回退时间」：它必须跨重试稳定，否则同一 raw/sequence
        # 两次发送的 payload 不同，服务端会判 sequence/payload 冲突。首次读这批行
        # 时生成并落盘（只多记一个时间戳，不推进任何水位），确认推进后才清除。
        fallback = state.get("pending_fallback_ts")
        if not fallback:
            fallback = _rfc3339(datetime.now(timezone.utc))
            state["pending_fallback_ts"] = fallback
            # 落盘失败时只能在本进程内沿用该时间戳：本轮照常试发第一批，但确认后
            # 不再把这轮水位写盘（`_state_dirty`），按降级停手、下轮重投同序同内容。
            if not self._save_state(source, state):
                state["_state_dirty"] = True
        sequence = base + total_dropped
        result: list[dict[str, Any]] = []
        malformed = 0
        for item in entries:
            payload = _entry_from_line(
                item["line"],
                sequence=sequence,
                fallback_ts=fallback,
                max_bytes=self.entry_bytes,
            )
            if payload is None:
                # 非空但解析不了的行不能静默造出序号洞：服务端要求序号连续（洞必须
                # 用 gap 声明），所以把它变成一条如实的告警条目，内容就是原始行。
                malformed += 1
                payload = _malformed_entry(
                    item["line"],
                    sequence=sequence,
                    fallback_ts=fallback,
                    max_bytes=self.entry_bytes,
                )
            result.append(
                {
                    "kind": "entry",
                    "sequence": sequence,
                    "payload": payload,
                    "end_offset": int(item["end_offset"]),
                }
            )
            sequence += 1
        # 未确认的推进**不落盘**：序号起点只能由「已确认水位 + 已声明 gap」推导
        # （``_base_sequence``）。发送失败/重试耗尽时同一批行会从同一 ``acked_offset``
        # 重读、重编同样的序号；把 next_sequence 提前写进状态文件会让下一轮跳过
        # 服务端还没见过的序号（现场：客户端 739 / 服务端 accepted_through 609）。
        state["next_sequence"] = sequence
        if malformed:
            _throttled(
                logging.WARNING,
                f"malformed:{source}",
                "源 %s 有 %s 行不是可识别的 JSON 日志，已跳过（序号照常占用）",
                source,
                malformed,
            )
        return result

    # ------------------------------------------------------------------ #
    # 批次与发送
    # ------------------------------------------------------------------ #
    def _unit_size(self, unit: dict[str, Any]) -> int:
        if unit["kind"] == "gap":
            payload = {
                "from_sequence": unit["from_sequence"],
                "to_sequence": unit["to_sequence"],
                "reason": unit["reason"],
            }
        else:
            payload = unit["payload"]
        return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1

    def _take_batch(self, units: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """取前缀：≤``batch_units`` 个单位、序列化后 ≤``batch_bytes``。"""
        selected: list[dict[str, Any]] = []
        total = 0
        for unit in units:
            if len(selected) >= self.batch_units:
                break
            size = self._unit_size(unit)
            if selected and total + size > self.batch_bytes:
                break
            selected.append(unit)
            total += size
        return selected

    @staticmethod
    def _batch_payload(
        node_id: str, source: str, generation: int, batch: list[dict[str, Any]]
    ) -> dict[str, Any]:
        entries = [unit["payload"] for unit in batch if unit["kind"] == "entry"]
        gaps = [
            {
                "from_sequence": unit["from_sequence"],
                "to_sequence": unit["to_sequence"],
                "reason": unit["reason"],
            }
            for unit in batch
            if unit["kind"] == "gap"
        ]
        # 顶层**严格四键**（契约 §9.17.3：多一个未知键整批拒绝）。
        # `source_id` 是服务端登记的 opaque 身份，NODE 源形如
        # `node:{node_id}:{component}`（见 dfc/services/system/service_log.py 的
        # `parse_node_source_id`）；本地 `source` 只是组件名（LOG_SOURCES），
        # 直接当 source_id 上送会被服务端 400 拒收。
        return {
            "source_id": f"node:{node_id}:{source}",
            "source_generation": int(generation),
            "entries": entries,
            "gaps": gaps,
        }

    @staticmethod
    def _error_code(body: Any) -> str:
        if not isinstance(body, dict):
            return ""
        err = body.get("err")
        if isinstance(err, str) and err:
            return err
        code = body.get("code")
        if isinstance(code, str) and code:
            return code
        data = body.get("data")
        if isinstance(data, dict):
            inner = data.get("err") or data.get("code")
            if isinstance(inner, str) and inner:
                return inner
        return ""

    @staticmethod
    def _message(body: Any) -> str:
        if isinstance(body, dict):
            data = body.get("data")
            if isinstance(data, dict):
                text = data.get("message")
                if isinstance(text, str) and text:
                    return text
            text = body.get("message")
            if isinstance(text, str) and text:
                return text
        return ""

    def _stop_source(self, source: str, state: dict[str, Any], code: str, message: str) -> int:
        state["stopped"] = {"code": code, "message": _short_text(message, 200), "at": _now_iso()}
        self._save_state(source, state)
        _throttled(
            logging.ERROR,
            f"stop:{source}",
            "源 %s 停止上送（%s）：%s；本地数据不改写，需人工处理后删除状态文件重试",
            source,
            code,
            _short_text(message, 200),
        )
        return 0

    def _backoff_delay(self, attempt: int) -> float:
        index = min(max(attempt - 1, 0), len(self.backoff) - 1)
        return self.backoff[index]

    def _apply_ack(
        self,
        source: str,
        state: dict[str, Any],
        batch: list[dict[str, Any]],
        body: Any,
    ) -> tuple[bool, str]:
        """应用一次 200：只接受本代际、不回退、不超出本批的 ``accepted_through``。"""
        inner = body.get("data") if isinstance(body, dict) else None
        if not isinstance(inner, dict):
            inner = body if isinstance(body, dict) else {}
        accepted = inner.get("accepted_through")
        if isinstance(accepted, bool) or not isinstance(accepted, int) or accepted <= 0:
            return False, "protocol.bad_ack"
        generation = inner.get("source_generation")
        if generation is not None:
            if isinstance(generation, bool) or not isinstance(generation, int):
                return False, "protocol.bad_ack"
            if generation != int(state["generation"]):
                return False, "protocol.generation_mismatch"
        if accepted < int(state["accepted_through"]):
            return False, "protocol.watermark_regression"
        highest = 0
        for unit in batch:
            if unit["kind"] == "gap":
                highest = max(highest, int(unit["to_sequence"]))
            else:
                highest = max(highest, int(unit["sequence"]))
        if accepted > highest:
            return False, "protocol.ack_beyond_batch"
        for unit in batch:
            if unit["kind"] == "entry" and int(unit["sequence"]) <= accepted:
                state["acked_offset"] = max(int(state["acked_offset"]), int(unit["end_offset"]))
        state["accepted_through"] = accepted
        state["gaps"] = [
            gap for gap in state["gaps"] if int(gap["to_sequence"]) > accepted
        ]
        # 这批行的「批次回退时间」随确认一起作废：下一批重新取时间，避免把上一批
        # 的读取时刻继续套给新行。
        state["pending_fallback_ts"] = None
        if state.pop("_state_dirty", False):
            # 本轮开始前「批次回退时间」就没能落盘：服务端虽已确认，但本地水位不可信，
            # 不能把这一轮写成已持久化；下一轮会重投同序同内容（服务端幂等接受）。
            stopped = state.get("stopped")
            code = str(stopped.get("code")) if isinstance(stopped, dict) else STATE_DISK_FULL_CODE
            return False, code
        if not self._save_state(source, state):
            # 服务端已确认，但本地记不下来：内存水位不能当已持久化用，本轮必须停手
            # （继续发下一批会让「已确认」与「已落盘」越差越远，恢复后重放必撞冲突）。
            stopped = state.get("stopped")
            code = str(stopped.get("code")) if isinstance(stopped, dict) else STATE_DISK_FULL_CODE
            return False, code
        return True, ""

    def _send_units(
        self, source: str, state: dict[str, Any], entries: list[dict[str, Any]]
    ) -> int:
        url = logs_url(self.api_url, self.node_id)
        attempts = 0
        while True:
            pending_entries = [
                unit
                for unit in entries
                if int(unit["sequence"]) > int(state["accepted_through"])
            ]
            units: list[dict[str, Any]] = [
                {
                    "kind": "gap",
                    "from_sequence": int(gap["from_sequence"]),
                    "to_sequence": int(gap["to_sequence"]),
                    "reason": str(gap["reason"]),
                }
                for gap in state["gaps"]
            ] + pending_entries
            if not units:
                return 0
            batch = self._take_batch(units)
            if not batch:
                return 0
            payload = self._batch_payload(self.node_id, source, int(state["generation"]), batch)
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            while len(batch) > 1 and len(body) > self.batch_bytes:
                # `_take_batch` 的按条估算不含顶层对象开销；仍超限就按真实编码长度
                # 回缩，保证发出的每个请求都 ≤256KiB，而不是「估算通常够准」。
                batch = batch[:-1]
                payload = self._batch_payload(self.node_id, source, int(state["generation"]), batch)
                body = json.dumps(
                    payload, ensure_ascii=False, separators=(",", ":")
                ).encode("utf-8")
            if len(body) > self.batch_bytes:
                # 单条就超限（理论上被 8KiB 单条上限挡住）：不发送，按容量 gap 处理
                _throttled(
                    logging.ERROR,
                    f"oversize:{source}",
                    "源 %s 单批序列化后超过 %s 字节，已停止本批（不发送半批）",
                    source,
                    self.batch_bytes,
                )
                return 0
            response = self._send(url, body)
            status = response.status
            if status == 200:
                ok, reason = self._apply_ack(source, state, batch, response.body)
                if not ok:
                    if reason in STATE_DEGRADED_CODES:
                        # 状态落不了盘（满盘/状态目录不可用）：`_save_state` 已按结构化 code
                        # 记了 ERROR 并在内存里立了 stopped 标记，本轮不再发下一批；
                        # 未落盘的水位继续发只会扩大「已确认」与「已持久化」的差，
                        # 恢复后重放必撞序号冲突。下一轮由自愈分支重试落盘。
                        return 0
                    return self._stop_source(source, state, reason, "服务端确认与本地不一致")
                attempts = 0
                continue
            if status in FATAL_STATUS:
                _throttled(
                    logging.ERROR,
                    f"auth:{source}",
                    "源 %s 上送被拒绝（HTTP %s）：%s；请检查 report 凭据与节点状态",
                    source,
                    status,
                    self._message(response.body),
                )
                return 2
            code = self._error_code(response.body)
            if status == 409 and code == "log.sequence_conflict":
                return self._stop_source(
                    source,
                    state,
                    "log.sequence_conflict",
                    "同序号内容与服务端不一致（本地不覆盖、不重编号）",
                )
            if status == 409 and code == "log.cursor_expired":
                return self._stop_source(
                    source,
                    state,
                    "log.cursor_expired",
                    "服务端已无该代际的重放窗口，需要人工确认后重置",
                )
            if status == 429 or status == 0 or status >= 500:
                attempts += 1
                if attempts > self.max_attempts:
                    _throttled(
                        logging.WARNING,
                        f"retry:{source}",
                        "源 %s 本轮重试 %s 次仍未成功（HTTP %s：%s），数据保留到下一轮",
                        source,
                        self.max_attempts,
                        status,
                        self._message(response.body),
                    )
                    return 0
                delay = None
                if status == 429:
                    delay = _retry_after_seconds(response.header("retry-after"))
                if delay is None:
                    delay = self._backoff_delay(attempts)
                self._sleep(delay)
                continue
            # 其余 4xx：固定四键的请求被判非法，重试不会变好 → 停该源，等人看契约
            return self._stop_source(
                source,
                state,
                code or f"http.{status}",
                self._message(response.body) or f"HTTP {status}",
            )

    # ------------------------------------------------------------------ #
    # 主入口
    # ------------------------------------------------------------------ #
    def run_once(self) -> int:
        """跑一轮：0 正常（含「已停止/源不可用」），2 凭据问题，3 配置禁止上送。"""
        if self.disabled_reason:
            # 不静默：链路被禁也要在日志里给出机器可判的 transport_disabled + 具体原因，
            # 否则「一行日志都不发」会被读成「没有日志」而不是「链路被禁」。
            _throttled(
                logging.ERROR,
                "disabled",
                "%s：运行日志链路不可用（reason=%s）；%s；不降级为明文 HTTP，状态报告不受影响",
                TRANSPORT_DISABLED,
                self.disabled_reason,
                self.disabled_detail or self.disabled_reason,
            )
            return 3
        exit_code = 0
        for source in self.sources:
            try:
                code = self._run_source(source)
            except OSError as err:
                _throttled(
                    logging.ERROR,
                    f"io:{source}",
                    "源 %s 本轮本地 IO 失败（%s），下一轮重试",
                    source,
                    type(err).__name__,
                )
                code = 0
            if code == 2:
                exit_code = 2
        return exit_code

    def _run_source(self, source: str, *, allow_close: bool = True) -> int:
        try:
            state = self._load_state(source)
        except (OSError, ValueError, UnicodeDecodeError):
            _throttled(
                logging.ERROR,
                f"state:{source}",
                "源 %s 的状态文件不可用（%s），本轮跳过；不会重置水印，请人工检查",
                source,
                self._state_path(source).name,
            )
            return 1
        if not state.get("pending_close"):
            expected = self._base_sequence(state)
            if int(state.get("next_sequence") or expected) != expected:
                # 旧版本在发送确认前就落盘了 next_sequence；留高的水位会让下一批从
                # 服务端尚未见过的序号开始（400「序列不连续，且未用 gap 显式声明缺口」）。
                state["next_sequence"] = expected
                self._save_state(source, state)
                _throttled(
                    logging.WARNING,
                    f"watermark:{source}",
                    "源 %s 的状态文件里 next_sequence 高于已确认水位，已归一到 %s",
                    source,
                    expected,
                )
        if state.get("stopped"):
            stopped = state["stopped"] if isinstance(state["stopped"], dict) else {}
            code = str(stopped.get("code") or "")
            if code in STATE_DEGRADED_CODES:
                # 满盘/状态目录不可用是**可恢复**降级，不能像协议错误那样要求人工删状态文件：
                # stopped 标记本身就是「上次没能落盘」的证据，磁盘一旦可写就该清零并续传。
                # 复位动作本身就是一次真实落盘尝试：写成功 = 空间回来了（自愈），
                # 失败则 `_degrade_state_write` 会重新立标记并记结构化 ERROR，留在降级态。
                state["stopped"] = None
                if self._save_state(source, state):
                    _throttled(
                        logging.WARNING,
                        f"resumed:{source}",
                        "源 %s 的降级停止已自动复位（原 code=%s）：状态文件可写，本轮从已确认水位 %s 续传",
                        source,
                        code,
                        int(state["accepted_through"]),
                    )
                else:
                    _throttled(
                        logging.WARNING,
                        f"stopped:{source}",
                        "源 %s 仍处于降级停止（code=%s）：状态文件仍不可写，本轮跳过，恢复后自动复位",
                        source,
                        code,
                    )
                    return 0
            else:
                _throttled(
                    logging.WARNING,
                    f"stopped:{source}",
                    "源 %s 已停止上送（%s）：需人工处理后删除状态文件重试",
                    source,
                    code or "?",
                )
                return 0
        path = self._log_path(source)
        try:
            stat_result = path.stat()
        except OSError:
            _throttled(
                logging.WARNING,
                f"missing:{source}",
                "源 %s 的日志文件不存在（%s），跳过该源",
                source,
                path.name,
            )
            return 0
        if state["pending_close"]:
            entries: list[dict[str, Any]] = []
        elif self._rotated(state, path, stat_result):
            self._begin_close(source, state, stat_result)
            entries = []
        else:
            self._enforce_node_budget(source, state, path)
            entries = self._read_entries(source, state, path, stat_result)
        code = self._send_units(source, state, entries)
        if self._degraded_stopped(state):
            # 本轮确认没落盘：不归一 next_sequence（那是给下一次成功落盘用的），更不能
            # 走 close 分支在内存里把代际/水位推上去——那些推进一旦在恢复后被写盘，
            # 就会把一次临时的磁盘满变成永久停机。
            return 0
        if entries:
            highest = max(int(unit["sequence"]) for unit in entries)
            if int(state["accepted_through"]) < highest:
                # 本轮没有把编号条目全部确认（重试耗尽/被拒/停机）：水位归一到
                # 「已确认 + 已声明 gap」，下一轮从同一 acked_offset 重读重发。
                state["next_sequence"] = self._base_sequence(state)
                self._save_state(source, state)
        if code:
            return code
        if state["pending_close"] and not state["gaps"]:
            if not self._finish_close(source, state):
                return 0
            if allow_close:
                return self._run_source(source, allow_close=False)
        return 0

    def _enforce_node_budget(self, source: str, state: dict[str, Any], path: Path) -> None:
        """每节点 128MiB：本节点只有两个源、每源 32MiB，正常不会触发。

        仍按契约检查一次：超了就从本源的待发送前缀裁掉超出部分并记 ``capacity`` gap，
        绝不因为「日志积压」把进程内存或磁盘吃穿。
        """
        total = self._pending_bytes(state, path)
        for other in self.sources:
            if other == source:
                continue
            other_path = self._log_path(other)
            try:
                other_state = self._load_state(other)
            except (OSError, ValueError, UnicodeDecodeError):
                continue
            total += self._pending_bytes(other_state, other_path)
        if total <= self.node_budget:
            return
        self._trim_front(source, state, path, total - self.node_budget)

    @staticmethod
    def _pending_bytes(state: dict[str, Any], path: Path) -> int:
        try:
            size = path.stat().st_size
        except OSError:
            return 0
        return max(0, size - int(state["acked_offset"]))


def run_logs(
    *,
    api_url: str,
    node_id: str,
    token: str,
    log_dir: Any = None,
    state_dir: Any = None,
    ca_file: Any = None,
    timeout: float = LOG_SEND_TIMEOUT,
) -> int:
    """只采一轮本机运行日志并上送（``--logs-once`` 用；返回码同 :meth:`LogUploader.run_once`）。"""
    uploader = LogUploader(
        api_url=api_url,
        node_id=node_id,
        token=token,
        log_dir=log_dir,
        state_dir=state_dir,
        ca_file=ca_file,
        timeout=timeout,
    )
    return uploader.run_once()


def run(
    *,
    api_url: str,
    node_id: str,
    token: str,
    interval: float = DEFAULT_INTERVAL,
    timeout: float = DEFAULT_TIMEOUT,
    once: bool = False,
    stop: Any = None,
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
) -> int:
    """上报主循环。返回进程退出码：0 正常结束；2 凭据/节点问题（重试无意义）。"""
    # 契约 §9.13.0 要求 boot_id 是 UUIDv4：它既是报告游标键，也是心跳游标的 boot 标识，
    # 两者必须同一个值（心跳与报告同属一个 boot 生命周期）。
    boot_id = str(uuid.uuid4())
    started = time.monotonic()
    url = reports_url(api_url, node_id)
    components = {"agent": "dfc-report", "worker_version": DFC_VERSION}
    # 环境预检**只算一次、每轮都带同一份**：本机 Python 与依赖在进程生命周期内不变，
    # 而服务端把「省略该块」记成 `reported=False`——那样后续轮次又会满足
    # `environment_ready = not reported or status == "passed"`，把已判 failed 的节点
    # 重新抬成 online（`identity.py::_advance_node_sample`）。宁可每轮重发同一份结论。
    environment = collect_environment()
    report_environment = environment_check_block(environment)
    # 诊断细节（解释器版本、逐项依赖）**只落本机日志**：设计只允许 `status`/`reason_code`
    # 两键随报告走（`部署与运维.md:76`），路径/环境/原异常一律不上传。
    log.info(
        "本机环境预检：%s（上报 %s/%s；Python %s；%s）",
        environment["status"],
        report_environment["status"],
        report_environment["reason_code"],
        environment["python"],
        "、".join(
            f"{item['name']}={'ok' if item['ok'] else 'bad'}:{item['detail']}"
            for item in environment["checks"]
        ),
    )
    if report_environment["status"] != "passed":
        log.warning(
            "本机环境预检未通过（上报 status=%s reason_code=%s）：仍按周期上报，"
            "但节点会保持未就绪、不接任务",
            report_environment["status"],
            report_environment["reason_code"],
        )
    seq = 0
    # 日志链路的安全前置在构造时判定（非 https / CA 不可用 → disabled），失败只解释原因，
    # 绝不影响节点状态报告——报告证明节点活着，日志用于排障，两者不能互相拖死。
    log_uploader = LogUploader(
        api_url=api_url,
        node_id=node_id,
        token=token,
        timeout=LOG_SEND_TIMEOUT,
    )
    # 链路被禁不是「安静」，启动时就写清 transport=… 与原因，便于现场一眼判断。
    if log_uploader.disabled_reason:
        log.error(
            "运行日志链路不可用：%s（reason=%s）：%s；不降级为明文 HTTP，状态报告照常上送",
            log_uploader.transport_status,
            log_uploader.disabled_reason,
            log_uploader.disabled_detail,
        )
    else:
        log.info(
            "运行日志链路 %s：状态目录 %s，源 %s",
            log_uploader.transport_status,
            log_uploader.state_dir,
            ", ".join(log_uploader.sources),
        )
    # 独立心跳链路：自己的线程、自己的游标文件，**不等**采集（契约 §9.13.0）。
    # 首跳同步发一次，`--once`/启动自检才能立刻看出心跳通不通；之后按周期在后台发。
    heartbeat = HeartbeatLoop(
        api_url=api_url,
        node_id=node_id,
        token=token,
        boot_id=boot_id,
        interval=heartbeat_interval,
        timeout=timeout,
    )
    heartbeat.send_once()
    heartbeat.start()
    log.info(
        "节点 %s 开始上报：%s，周期 %s 秒；独立心跳 %s，周期 %s 秒",
        node_id,
        url,
        interval,
        heartbeat.url,
        heartbeat_interval,
    )
    try:
        while True:
            seq += 1
            processes, quality, reason = _collect_for_report()
            # 总线两腿采集独立于进程快照：它失败只影响 `broker_observations` 这一块
            try:
                broker_observations = bus_samples.collect(interval=interval)
            except bus_samples.BusSampleError as exc:
                log.warning("第 %s 轮总线样本不可用（%s）：不带 broker_observations 字段上报", seq, exc)
                broker_observations = None
            if quality != "good":
                # 采集失败/超限/读不到：**不写** processes 键（而不是空数组），并保留本轮的
                # 原因给日志。服务端据此把进程快照质量记 unknown，且不刷新进程采样时间。
                log.warning("第 %s 轮进程快照不可用（%s）：不带 processes 字段上报", seq, reason)
            payload = build_report(
                boot_id=boot_id,
                report_seq=seq,
                monotonic_elapsed_ms=int((time.monotonic() - started) * 1000),
                components=components,
                processes=processes,
                quality=quality,
                environment=environment,
                broker_observations=broker_observations,
            )
            # 发送失败（网络抖动、5xx）不确定服务端是否收到，因此**原样重发**同一份 payload：
            # 服务端按 (boot_id, report_seq, payload_sha256) 判定幂等重放，不会重复记账。
            for attempt in range(1, 4):
                status, receipt = _post(url, token, payload, timeout)
                if status in (200, 202):
                    log.info("第 %s 次上报成功：%s", seq, _message(receipt))
                    break
                if status in FATAL_STATUS:
                    log.error(
                        "上报被拒绝（第 %s 次）：%s；请检查节点令牌是否有效、节点是否已被删除",
                        seq,
                        _message(receipt),
                    )
                    return 2
                if status == 0:
                    log.warning("第 %s 次上报失败：%s", seq, _message(receipt))
                else:
                    log.warning(
                        "第 %s 次上报未通过（服务端理由：%s），稍后重试", seq, _message(receipt)
                    )
                if attempt < 3:
                    time.sleep(min(5 * attempt, 15))
            else:
                log.error("第 %s 次上报连续 3 次未成功，跳过本轮", seq)
            try:
                log_code = log_uploader.run_once()
            except Exception:  # noqa: BLE001 - 日志链路故障不能拖垮状态报告
                log.exception("运行日志上送出现未预期异常，本轮跳过（状态报告不受影响）")
                log_code = 0
            if log_code == 2:
                log.error("运行日志上送被拒绝：请检查节点凭据是否具备 report 角色")
            if once:
                return 0
            if stop is not None and stop.is_set():
                log.info("收到停止信号，上报结束")
                return 0
            time.sleep(interval)
    finally:
        # 任何 return（含 once/FATAL_STATUS）都要先停掉心跳线程，不留孤儿线程
        heartbeat.close(wait=5.0)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-report",
        description="把本机（节点）的容量与组件状态周期上报给数织云 DFC 控制面。",
    )
    parser.add_argument("--api-url", required=True, help="控制面地址，如 https://dfc.example.com")
    parser.add_argument("--node-id", required=True, help="页面上「接入指引」给出的节点 ID")
    parser.add_argument(
        "--token-file",
        help="存放节点令牌的文件（推荐；建议权限 0600，放在受限目录）",
    )
    parser.add_argument(
        "--token",
        help="节点令牌明文（不推荐：会留在 shell 历史里；优先用 --token-file 或 DFC_NODE_TOKEN）",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help=(
            f"上报周期（秒），默认 {DEFAULT_INTERVAL}；"
            f"不传时依次回退到环境变量 {INTERVAL_ENV}、内置默认值"
        ),
    )
    parser.add_argument(
        "--timeout", type=float, default=DEFAULT_TIMEOUT, help="单次请求超时（秒）"
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=None,
        help=(
            f"独立心跳周期（秒），默认 {DEFAULT_HEARTBEAT_INTERVAL}；"
            f"不传时依次回退到环境变量 {HEARTBEAT_INTERVAL_ENV}、内置默认值"
        ),
    )
    parser.add_argument("--once", action="store_true", help="只上报一次就退出（用于连通性自检）")
    parser.add_argument(
        "--logs-once",
        action="store_true",
        help="只采一轮本机运行日志并上送（需要 https 与 report 凭据；用于连通性自检）",
    )
    parser.add_argument("--log-level", default="INFO", help="日志级别，默认 INFO")
    return parser


def _setup_report_logging(level: str) -> None:
    """节点侧 report 进程日志与 worker 统一为单行 JSON。

    判据（接口契约 §9.17.3 / §9.18）：采集侧逐行解析 JSON，解析不了的行只能整段跳过。
    report 的进程日志同时落在它自己采集的目录（`logs/report.log`，由 start.sh 把 stderr
    重定向过去）里，用人类可读文本时采集器会把自己收到的日志全部丢弃（现场 report.log
    720 行、0 条 JSON，dfc-report 源在运行日志页面一律 404）。这里改用与 worker 相同的
    单行 JSON 装配：文件 `logs/dfc-report.log`（与 `LOG_SOURCES` 的源名一致），控制台也按
    JSON 输出；`DFC_LOG_FORMAT` 已被显式指定时尊重它。日志目录不可写不会拦住进程启动
    （`logconf.configure` 容忍文件 handler 失败）。
    """
    os.environ.setdefault("DFC_LOG_FORMAT", "json")
    from dfc.cli import common as cli_common

    cli_common.setup_logging("dfc-report", level)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_report_logging(str(args.log_level))
    token = (args.token or "").strip()
    if not token and args.token_file:
        try:
            with open(args.token_file, "r", encoding="utf-8") as handle:
                token = handle.read().strip()
        except OSError as err:
            log.error("读不到令牌文件 %s：%s", args.token_file, err)
            return 2
    if not token:
        token = (os.environ.get("DFC_NODE_TOKEN") or "").strip()
    if not token:
        log.error("缺少节点令牌：请用 --token-file 指定令牌文件，或设置 DFC_NODE_TOKEN")
        return 2
    if args.logs_once:
        # 运行日志与节点状态报告是两条链路：自检只跑日志这一条，不伪造状态报告。
        return run_logs(api_url=args.api_url, node_id=args.node_id, token=token)

    stop = _install_stop_handlers()
    interval = _resolve_interval(args.interval)
    log.info("上报周期 %s 秒（--interval=%r，%s=%r）", interval, args.interval, INTERVAL_ENV, os.environ.get(INTERVAL_ENV))
    heartbeat_interval = _resolve_heartbeat_interval(args.heartbeat_interval)
    log.info(
        "心跳周期 %s 秒（--heartbeat-interval=%r，%s=%r）",
        heartbeat_interval,
        args.heartbeat_interval,
        HEARTBEAT_INTERVAL_ENV,
        os.environ.get(HEARTBEAT_INTERVAL_ENV),
    )
    return run(
        api_url=args.api_url,
        node_id=args.node_id,
        token=token,
        interval=interval,
        timeout=max(1.0, float(args.timeout)),
        once=bool(args.once),
        stop=stop,
        heartbeat_interval=heartbeat_interval,
    )


def _install_stop_handlers() -> Any:
    """把 Ctrl-C / SIGTERM 变成「本轮结束后退出」，避免在发送途中被打断。"""
    stop = threading.Event()

    def _handler(signum: int, frame: Any) -> None:  # noqa: ARG001 - 签名由 signal 决定
        log.info("收到信号 %s，准备结束上报", signum)
        stop.set()

    for name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handler)
            except (ValueError, OSError):  # 非主线程/平台不支持时忽略
                pass
    return stop


if __name__ == "__main__":  # pragma: no cover - 命令行入口
    raise SystemExit(main())
