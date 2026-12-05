"""备份与保留的**定时调度**（设计 §6.1 `docs/design/部署与运维.md:470-490`、§9.43）。

三块东西，都不做真备份、不注册系统计划任务、不删除任何对象：

1. **任务定义生成器**（`dfc backup schedule`）：产出 Windows Task Scheduler XML
   文本，交给部署方在授权窗口里 `schtasks /Create /XML` 注册。本模块只生成文本，
   **不调用 schtasks**，也不写进注册表。
   * 固定解释器：`<Command>` 是绝对路径 `python.exe`，且必须是存在的文件、文件名
     以 `python` 开头 —— 不允许 `python` 这种靠 PATH 解析的入口（§9.43「只调用
     发行包冻结/hash 核验的固定入口」）。
   * 受限身份：`<Principal>` 是 `<UserId>域\\账号</UserId>` + `<LogonType>`，
     `RunLevel` 恒为 `LeastPrivilege`；**不写 `<Password>`**，口令只能由注册方
     在系统对话框里输入（写进 XML 就等于落到磁盘明文）。
   * 受保护配置路径：真正的 secret 只出现在 `run_with_env.py <env-file>` 的
     **文件路径参数**里，`DFC_DB_DSN`/`PGPASSWORD`/`DFC_SECRET_KEY` 一律不进
     argv、不进 XML（`_guard_no_secrets` 强制）。
   * 不依赖 monitor：动作直接起 `python -m dfc.cli.backup guardian`，与
     `dfc-monitor` 的 WinSW 服务、子角色托管无关（§9.43 明确不把备份塞进
     monitor 子进程）。
   * 不生成 `--drill`：月度完整演练必须逐次授权，调度里出现 drill 就是越权。

2. **守护入口**（`dfc backup guardian`）：供计划任务每分钟触发，**一次调用只做一次
   判定 + 至多一次执行**。幂等靠文件回执的 `O_CREAT|O_EXCL` 抢占：同一个 due 点
   只可能有一个进程落地回执，其余进程读到回执就退出（`EXIT_OK`/`EXIT_BUSY`）。
   执行失败、错过窗口、上一次状态未知都有独立退出码，见 `EXIT_*`。

3. **retention 定时 dry-run / 审批提醒**与**月度演练清单**：前者只调用
   `backup_retention.plan()`（只读 dry-run）写提醒，绝不调用 `execute()`；后者
   只产出取回产物/人工决策/业务切换清单，绝不建库、绝不 `pg_restore`。

诚实边界（写进交付答复，别当成已达成）：
* 生成的 XML **没有**在真实主机上 `schtasks /Create` 过；schema 顺序按 Windows
  导出样例排列，注册前的最后一步真机校验属于授权窗口。
* 回执只证明「本机这个 due 点被认领过」，不证明备份产物可用；产物可信度看
  catalog 与本台账。
"""

from __future__ import annotations

import json
import logging
import os
import socket
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Sequence

from dfc.common import timeutil
from dfc.services.system import backup_catalog

log = logging.getLogger("dfc.backup.schedule")

# --------------------------------------------------------------------------- #
# 常量
# --------------------------------------------------------------------------- #
TASK_BACKUP = "backup"
TASK_RETENTION = "retention"
TASKS = (TASK_BACKUP, TASK_RETENTION)

SCHEDULE_NS = "http://schemas.microsoft.com/windows/2004/02/mit/task"
SCHEDULE_VERSION = "1.4"
# 每分钟触发：一个 due 点最多跑一次，所以触发频率高于 due 点频率是安全的，
# 反而能保证「机器晚开机几分钟也能在本 due 点窗口内补上」。
REPEAT_INTERVAL = "PT1M"
EXECUTION_LIMIT = "PT30M"

DEFAULT_DAILY_AT = "02:00"  # §6.1：每日 02:00 UTC 基础备份
DEFAULT_RETENTION_AT = "04:00"  # §6.1：每日 04:00 UTC 核 ≥30d 窗口
DEFAULT_WINDOW_DAYS = 30
DRILL_MAX_AGE_DAYS = 31

DEFAULT_USER = r"DFC\dfc-backup"
DEFAULT_ENV_FILE = r"C:\ProgramData\dfc\etc\dfc-backup.env"
DEFAULT_AUTHOR = "DFC deploy"
GUARDIAN_MODULE = "dfc.cli.backup"
LAUNCHER_RELPATH = Path("deploy") / "servicectl" / "windows" / "run_with_env.py"

LOGON_TYPES = ("Password", "S4U", "InteractiveToken", "ServiceAccount")

# 其它角色的 env 文件不得被备份任务复用（§6.1:485 独立受限备份环境）
FOREIGN_ENV_FILES = frozenset(
    {
        "dfc-monitor.env",
        "dfc-api.env",
        "dfc-sched.env",
        "dfc-resource.env",
        "dfc-node.env",
        "dfc-report.env",
    }
)

# 绝不允许出现在任务 XML / argv 里的秘密键名（出现即拒绝生成）
FORBIDDEN_ARGV_TOKENS = (
    "DFC_DB_DSN",
    "DFC_SECRET_KEY",
    "PGPASSWORD",
    "DFC_BOOTSTRAP_PASSWORD",
    "password=",
)

RECEIPT_RUNNING = "running"
RECEIPT_SUCCEEDED = "succeeded"
RECEIPT_FAILED = "failed"
RECEIPT_MISSED = "missed"
RECEIPT_UNKNOWN = "unknown"
RECEIPT_STATES = (
    RECEIPT_RUNNING,
    RECEIPT_SUCCEEDED,
    RECEIPT_FAILED,
    RECEIPT_MISSED,
    RECEIPT_UNKNOWN,
)

# 退出码：调用方（计划任务/运维脚本）只靠它判断，日志里同时有 decision。
EXIT_OK = 0  # 已执行成功 / 本 due 已执行过（幂等跳过）/ 无候选可提醒
EXIT_UNEXPECTED = 1  # 未预期异常
EXIT_CONFIG = 2  # 参数、路径、catalog 不可用
EXIT_BUSY = 3  # 同一 due 点被另一个活着的实例持有（并行重入被拒）
EXIT_MISSED = 4  # 到期点超出允许迟到窗口：记未执行，不补跑
EXIT_FAILED = 5  # 执行失败（备份/校验/演练准备失败）
EXIT_UNKNOWN = 6  # 上一次同 due 尝试状态未知：要人工对账，不盲重放

EXIT_CODES = {
    EXIT_OK: "ok",
    EXIT_UNEXPECTED: "unexpected",
    EXIT_CONFIG: "config",
    EXIT_BUSY: "busy",
    EXIT_MISSED: "missed",
    EXIT_FAILED: "failed",
    EXIT_UNKNOWN: "unknown",
}

POLICY_DAILY = "daily"
POLICY_INTERVAL = "interval"
POLICIES = (POLICY_DAILY, POLICY_INTERVAL)


class ScheduleError(Exception):
    """任务定义/守护参数不合法（一律 fail-closed，不生成可疑 XML）。"""


class GuardianError(Exception):
    """守护无法判定（缺 catalog、缺 runner 等），不是「没事可做」。"""


# --------------------------------------------------------------------------- #
# 一、Windows 任务定义
# --------------------------------------------------------------------------- #
def _quote(arg: str) -> str:
    """Task Scheduler 的 <Arguments> 走 CommandLineToArgvW 规则：有空白就加引号。"""
    if arg and all(ch not in arg for ch in ' \t"'):
        return arg
    return '"' + arg.replace('"', r"\"") + '"'


def _require_absolute(path: Path, label: str) -> Path:
    if not str(path).strip():
        raise ScheduleError(f"{label} 不能为空")
    resolved = path if path.is_absolute() else (Path.cwd() / path)
    if not resolved.is_absolute():  # pragma: no cover - Path 已保证
        raise ScheduleError(f"{label} 必须是绝对路径：{path}")
    return Path(os.path.normpath(resolved))


def _parse_hhmm(value: str, label: str) -> tuple[int, int]:
    text = (value or "").strip()
    parts = text.split(":")
    if len(parts) != 2 or not all(p.isdigit() for p in parts):
        raise ScheduleError(f"{label} 必须是 HH:MM 形式的 UTC 时刻（收到 {value!r}）")
    hour, minute = int(parts[0]), int(parts[1])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ScheduleError(f"{label} 越界：{value!r}")
    return hour, minute


def _guard_no_secrets(parts: Sequence[str]) -> None:
    """秘密不得进 argv / XML（§6.1:485）。发现可疑键名直接拒绝生成。"""
    blob = " ".join(parts)
    for token in FORBIDDEN_ARGV_TOKENS:
        if token in blob:
            raise ScheduleError(
                f"任务参数里出现了秘密键 {token}：秘密只能留在受保护的 env 文件里，"
                "不得进 argv / 任务 XML / 日志 / 台账（§6.1:485）"
            )


@dataclass(frozen=True)
class ScheduleSpec:
    """一份计划任务定义（不可变；构造后可直接出 XML）。"""

    task: str
    python: Path
    launcher: Path
    env_file: Path
    repo: Path
    user: str
    receipt_dir: Path
    start_utc: str = DEFAULT_DAILY_AT
    logon_type: str = "Password"
    author: str = DEFAULT_AUTHOR
    description: str = ""
    extra_args: tuple[str, ...] = ()

    # -- 派生 ------------------------------------------------------------- #
    @property
    def task_name(self) -> str:
        return f"dfc-backup-{self.task}"

    @property
    def uri(self) -> str:
        return f"\\DFC\\{self.task_name}"

    def guardian_argv(self) -> list[str]:
        """`run_with_env.py <env> --module dfc.cli.backup -- guardian --task X ...`"""
        argv: list[str] = [
            str(self.launcher),
            str(self.env_file),
            "--module",
            GUARDIAN_MODULE,
            "--",
            "guardian",
            "--task",
            self.task,
            "--receipt-dir",
            str(self.receipt_dir),
        ]
        argv.extend(self.extra_args)
        return argv

    def arguments(self) -> str:
        return " ".join(_quote(part) for part in self.guardian_argv())

    def start_boundary(self, now: datetime | None = None) -> str:
        """触发边界，**始终写 UTC**（`...Z`），主机按本地墙钟触发（§6.1:483）。

        Windows 把带 `Z` 的 `StartBoundary` 当 UTC 时刻，于是「UTC 存储、本地触发」
        在定义里就是同一个字符串：`2026-12-05T02:00:00Z` 在 UTC+8 主机上是本地
        10:00 触发。要给人看本地写法用 `start_boundary_local()`。
        """
        hour, minute = _parse_hhmm(self.start_utc, "start-utc")
        moment = (now or timeutil.utcnow()).astimezone(timezone.utc)
        start = moment.replace(hour=hour, minute=minute, second=0, microsecond=0)
        # 边界必须留在「今天或更早」，否则触发器第一天不会立刻生效
        if start > moment:
            start -= timedelta(days=1)
        return start.strftime("%Y-%m-%dT%H:%M:%SZ")

    def start_boundary_local(self, now: datetime | None = None) -> str:
        """同一个边界的**本地墙钟**写法（如 `2026-12-05T10:00:00+08:00`），只供核对。

        定义里存的永远是 UTC；这里按运行主机的本地时区渲染，便于部署方确认
        「UTC 02:00 = 本地 10:00」这类换算，并写进注册记录（§6.1:483）。
        """
        text = self.start_boundary(now)
        moment = datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return moment.astimezone().isoformat()

    def summary(self) -> dict[str, Any]:
        return {
            "task": self.task,
            "task_name": self.task_name,
            "uri": self.uri,
            "python": str(self.python),
            "launcher": str(self.launcher),
            "env_file": str(self.env_file),
            "repo": str(self.repo),
            "user": self.user,
            "logon_type": self.logon_type,
            "start_utc": self.start_utc,
            "start_local": self.start_boundary_local(),
            "timezone_policy": "UTC 存储、本地触发（XML 边界带 Z，主机按本地墙钟触发）",
            "repeat": REPEAT_INTERVAL,
            "receipt_dir": str(self.receipt_dir),
            "arguments": self.arguments(),
            "multiple_instances": "IgnoreNew",
            "run_level": "LeastPrivilege",
            "registers_task": False,
            "includes_drill": False,
        }

    # -- 渲染 ------------------------------------------------------------- #
    def element(self, now: datetime | None = None) -> ET.Element:
        root = ET.Element("Task", {"version": SCHEDULE_VERSION, "xmlns": SCHEDULE_NS})

        info = ET.SubElement(root, "RegistrationInfo")
        ET.SubElement(info, "Author").text = self.author
        ET.SubElement(info, "Description").text = self.description or (
            f"DFC 备份/保留守护（{self.task}）：每分钟触发一次，守护按 due 点幂等执行；"
            "秘密只在受保护 env 文件里，不注册 drill。"
        )
        ET.SubElement(info, "URI").text = self.uri

        triggers = ET.SubElement(root, "Triggers")
        trigger = ET.SubElement(triggers, "TimeTrigger")
        ET.SubElement(trigger, "StartBoundary").text = self.start_boundary(now)
        ET.SubElement(trigger, "Enabled").text = "true"
        repetition = ET.SubElement(trigger, "Repetition")
        # 不给 Duration = 无限重复；StopAtDurationEnd=false 保证跨天不断档
        ET.SubElement(repetition, "Interval").text = REPEAT_INTERVAL
        ET.SubElement(repetition, "StopAtDurationEnd").text = "false"

        principals = ET.SubElement(root, "Principals")
        principal = ET.SubElement(principals, "Principal", {"id": "Author"})
        ET.SubElement(principal, "UserId").text = self.user
        ET.SubElement(principal, "LogonType").text = self.logon_type
        ET.SubElement(principal, "RunLevel").text = "LeastPrivilege"

        settings = ET.SubElement(root, "Settings")
        ET.SubElement(settings, "MultipleInstancesPolicy").text = "IgnoreNew"
        ET.SubElement(settings, "DisallowStartIfOnBatteries").text = "false"
        ET.SubElement(settings, "StopIfGoingOnBatteries").text = "false"
        ET.SubElement(settings, "AllowHardTerminate").text = "true"
        # 错过计划不无限补跑：守护自己按迟到窗口记「未执行/有界对账」
        ET.SubElement(settings, "StartWhenAvailable").text = "false"
        ET.SubElement(settings, "RunOnlyIfNetworkAvailable").text = "false"
        idle = ET.SubElement(settings, "IdleSettings")
        ET.SubElement(idle, "StopOnIdleEnd").text = "false"
        ET.SubElement(idle, "RestartOnIdle").text = "false"
        ET.SubElement(settings, "AllowStartOnDemand").text = "true"
        ET.SubElement(settings, "Enabled").text = "true"
        ET.SubElement(settings, "Hidden").text = "false"
        ET.SubElement(settings, "RunOnlyIfIdle").text = "false"
        ET.SubElement(settings, "WakeToRun").text = "false"
        ET.SubElement(settings, "ExecutionTimeLimit").text = EXECUTION_LIMIT
        ET.SubElement(settings, "Priority").text = "7"

        actions = ET.SubElement(root, "Actions", {"Context": "Author"})
        exec_node = ET.SubElement(actions, "Exec")
        ET.SubElement(exec_node, "Command").text = str(self.python)
        ET.SubElement(exec_node, "Arguments").text = self.arguments()
        ET.SubElement(exec_node, "WorkingDirectory").text = str(self.repo)
        return root

    def xml(self, *, now: datetime | None = None, encoding: str = "utf-8") -> str:
        return ET.tostring(
            self.element(now), encoding=encoding, xml_declaration=True
        ).decode(encoding)

    def document(self, *, now: datetime | None = None, encoding: str = "utf-8") -> bytes:
        return ET.tostring(self.element(now), encoding=encoding, xml_declaration=True)


def build_spec(
    *,
    task: str = TASK_BACKUP,
    python: str | Path = sys.executable,
    env_file: str | Path = DEFAULT_ENV_FILE,
    repo: str | Path | None = None,
    launcher: str | Path | None = None,
    user: str = DEFAULT_USER,
    logon_type: str = "Password",
    receipt_dir: str | Path,
    start_utc: str | None = None,
    author: str = DEFAULT_AUTHOR,
    extra_args: Sequence[str] = (),
) -> ScheduleSpec:
    """校验并构造一份任务定义。任何一项不满足都抛 `ScheduleError`（不降级）。"""
    if task not in TASKS:
        raise ScheduleError(f"未知任务类型：{task!r}（只支持 {', '.join(TASKS)}）")
    if logon_type not in LOGON_TYPES:
        raise ScheduleError(f"未知 LogonType：{logon_type!r}（只支持 {', '.join(LOGON_TYPES)}）")

    py = _require_absolute(Path(python), "python")
    if not py.is_file():
        raise ScheduleError(f"固定解释器不存在：{py}（任务里不允许用 PATH 解析的 python）")
    if not py.name.lower().startswith("python"):
        raise ScheduleError(f"固定解释器不像 python 可执行文件：{py.name}")

    env = _require_absolute(Path(env_file), "env-file")
    if env.name.lower() in FOREIGN_ENV_FILES:
        raise ScheduleError(
            f"{env.name} 是别的角色的环境文件：备份任务必须用独立的受限备份环境，"
            "不得复用 monitor 或全量业务角色的 env（§6.1:485）"
        )
    if env.suffix.lower() != ".env":
        raise ScheduleError(f"env-file 必须是 .env 文件：{env}")

    root = _require_absolute(Path(repo) if repo is not None else _default_repo(py), "repo")
    if not (root / "dfc" / "cli" / "backup.py").is_file():
        raise ScheduleError(
            f"{root} 下没有 dfc/cli/backup.py：这不是冻结的发行包根目录，拒绝生成任务"
        )

    launcher_path = _require_absolute(
        Path(launcher) if launcher is not None else (root / LAUNCHER_RELPATH), "launcher"
    )
    if launcher_path.name != "run_with_env.py" or not launcher_path.is_file():
        raise ScheduleError(f"找不到受保护的 env 启动器 run_with_env.py：{launcher_path}")

    if not user or "\\" not in user:
        raise ScheduleError(
            f"任务身份必须是「域\\账号」形式（收到 {user!r}）：不得用本地别名或 SYSTEM 跑备份"
        )

    receipts = _require_absolute(Path(receipt_dir), "receipt-dir")

    default_at = DEFAULT_DAILY_AT if task == TASK_BACKUP else DEFAULT_RETENTION_AT
    at = start_utc or default_at
    _parse_hhmm(at, "start-utc")

    extras = tuple(str(item) for item in extra_args)
    for extra in extras:
        if extra in {"--drill", "drill"}:
            raise ScheduleError(
                "计划任务里不得出现 --drill：月度完整演练按 §6.4 逐次授权，不能自动执行"
            )

    spec = ScheduleSpec(
        task=task,
        python=py,
        launcher=launcher_path,
        env_file=env,
        repo=root,
        user=user,
        receipt_dir=receipts,
        start_utc=at,
        logon_type=logon_type,
        author=author,
        extra_args=extras,
    )
    # 秘密只能留在 env 文件里；argv 与 XML 都过一遍
    _guard_no_secrets(spec.guardian_argv())
    _guard_no_secrets([str(env), str(py), str(root), str(launcher_path)])
    return spec


def _default_repo(python: Path) -> Path:
    """从解释器位置推发行包根目录：`.venv/Scripts/python.exe` → 上两级。"""
    parent = python.parent
    if parent.name.lower() in {"scripts", "bin"}:
        return parent.parent.parent if parent.parent.name == ".venv" else parent.parent
    return parent


def write_task_files(
    specs: Sequence[ScheduleSpec],
    out: str | Path,
    *,
    now: datetime | None = None,
    encoding: str = "utf-8",
) -> list[Path]:
    """把定义落盘。`out` 是目录（写 `<task_name>.xml`）或以 `.xml` 结尾的文件（限一份）。"""
    target = Path(out)
    written: list[Path] = []
    single_file = target.suffix.lower() == ".xml"
    if single_file and len(specs) != 1:
        raise ScheduleError(
            f"{target} 是单个 .xml 文件，但这次要写 {len(specs)} 份定义：请给一个目录"
        )
    if single_file:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(specs[0].document(now=now, encoding=encoding))
        return [target]
    target.mkdir(parents=True, exist_ok=True)
    for spec in specs:
        path = target / f"{spec.task_name}.xml"
        path.write_bytes(spec.document(now=now, encoding=encoding))
        written.append(path)
    return written


def build_schedules(
    tasks: Sequence[str],
    *,
    python: str | Path = sys.executable,
    env_file: str | Path = DEFAULT_ENV_FILE,
    repo: str | Path | None = None,
    launcher: str | Path | None = None,
    user: str = DEFAULT_USER,
    logon_type: str = "Password",
    receipt_dir: str | Path,
    backup_at: str = DEFAULT_DAILY_AT,
    retention_at: str = DEFAULT_RETENTION_AT,
    extra_args: Sequence[str] = (),
) -> list[ScheduleSpec]:
    specs: list[ScheduleSpec] = []
    for task in tasks:
        if task not in TASKS:
            raise ScheduleError(f"未知任务类型：{task!r}")
        specs.append(
            build_spec(
                task=task,
                python=python,
                env_file=env_file,
                repo=repo,
                launcher=launcher,
                user=user,
                logon_type=logon_type,
                receipt_dir=receipt_dir,
                start_utc=backup_at if task == TASK_BACKUP else retention_at,
                extra_args=extra_args,
            )
        )
    return specs


# --------------------------------------------------------------------------- #
# 二、due 点与文件回执
# --------------------------------------------------------------------------- #
def _utc(now: datetime | None) -> datetime:
    moment = now or timeutil.utcnow()
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


@dataclass(frozen=True)
class DuePoint:
    """一个「应当执行一次」的时点。`key` 既是回执主键，也是台账的 `run_key`。"""

    task: str
    policy: str
    at: datetime
    key: str

    def late_minutes(self, now: datetime | None = None) -> float:
        return (_utc(now) - self.at).total_seconds() / 60.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "task": self.task,
            "policy": self.policy,
            "key": self.key,
            "at": self.at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }


def due_point(
    *,
    now: datetime | None = None,
    task: str = TASK_BACKUP,
    policy: str = POLICY_DAILY,
    at: str | None = None,
    interval_minutes: int = 15,
) -> DuePoint:
    """算当前所在的 due 点。

    * `daily`：每天 `at`（UTC）一个点；还没到今天就取昨天的那个点。
    * `interval`：以 `interval_minutes` 为桶宽取整（900s 台账口径的等价物）。

    同一个 due 点的 key 在窗口内恒定 —— 这是「每分钟触发但只跑一次」的全部秘密。
    """
    if task not in TASKS:
        raise ScheduleError(f"未知任务类型：{task!r}")
    if policy not in POLICIES:
        raise ScheduleError(f"未知调度策略：{policy!r}（只支持 {', '.join(POLICIES)}）")
    moment = _utc(now)
    if policy == POLICY_DAILY:
        hour, minute = _parse_hhmm(at or _default_at(task), "at")
        slot = moment.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if slot > moment:
            slot -= timedelta(days=1)
        key = f"{task}:daily:{slot.strftime('%Y-%m-%dT%H:%M')}Z"
        return DuePoint(task=task, policy=policy, at=slot, key=key)
    if interval_minutes <= 0:
        raise ScheduleError(f"interval-minutes 必须为正（收到 {interval_minutes}）")
    width = int(interval_minutes) * 60
    epoch = int(moment.timestamp())
    bucket = epoch - (epoch % width)
    slot = datetime.fromtimestamp(bucket, tz=timezone.utc)
    key = f"{task}:interval:{slot.strftime('%Y-%m-%dT%H:%M')}Z"
    return DuePoint(task=task, policy=policy, at=slot, key=key)


def _default_at(task: str) -> str:
    return DEFAULT_DAILY_AT if task == TASK_BACKUP else DEFAULT_RETENTION_AT


def receipt_name(due_key: str) -> str:
    safe = due_key.replace(":", "_").replace("\\", "_").replace("/", "_")
    return f"{safe}.json"


def receipt_path(directory: str | Path, due_key: str) -> Path:
    return Path(directory) / receipt_name(due_key)


def read_receipt(directory: str | Path, due_key: str) -> dict[str, Any] | None:
    path = receipt_path(directory, due_key)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"due_key": due_key, "state": RECEIPT_UNKNOWN, "error": f"回执不可读：{exc}"}
    return dict(data) if isinstance(data, Mapping) else {"due_key": due_key, "state": RECEIPT_UNKNOWN}


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + f".{os.getpid()}.tmp")
    with open(temp, "w", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2, default=str)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def claim(
    directory: str | Path,
    due_key: str,
    *,
    task: str,
    now: datetime | None = None,
    note: str = "",
    extra: Mapping[str, Any] | None = None,
) -> tuple[bool, dict[str, Any]]:
    """抢占一个 due 点。返回 `(是否抢到, 回执)`。

    `O_CREAT|O_EXCL` 保证同一个 due 点**只有一个进程**能落地 `running` 回执；并发的
    另一个进程拿到 `(False, 已有回执)`，不会第二次执行。这就是幂等的落点，不需要
    分布式锁。
    """
    path = receipt_path(directory, due_key)
    path.parent.mkdir(parents=True, exist_ok=True)
    body: dict[str, Any] = {
        "due_key": due_key,
        "task": task,
        "state": RECEIPT_RUNNING,
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "started_at": _utc(now).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "finished_at": None,
        "note": note,
    }
    if extra:
        body.update(dict(extra))
    try:
        handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        existing = read_receipt(directory, due_key)
        return False, existing or {"due_key": due_key, "state": RECEIPT_UNKNOWN}
    with os.fdopen(handle, "w", encoding="utf-8") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2, default=str)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    return True, body


def finish(
    directory: str | Path,
    due_key: str,
    *,
    state: str,
    now: datetime | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """把回执推进到终态（`succeeded/failed/missed/unknown`），保留认领时的事实。"""
    if state not in RECEIPT_STATES:
        raise ScheduleError(f"未知回执状态：{state!r}")
    body = read_receipt(directory, due_key) or {"due_key": due_key}
    body.update(
        {
            "state": state,
            "finished_at": _utc(now).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
    )
    if extra:
        body.update({k: v for k, v in dict(extra).items()})
    _write_json_atomic(receipt_path(directory, due_key), body)
    return body


def _pid_alive(pid: Any) -> bool:
    try:
        number = int(pid)
    except (TypeError, ValueError):
        return False
    if number <= 0:
        return False
    if os.name == "nt":  # pragma: no cover - 只在 Windows 主机上走这条
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)

        handle = kernel32.OpenProcess(0x1000, False, number)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = wintypes.DWORD(0)
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                # 刚退出的进程对象会短暂存活：只看句柄会把死人当活人，于是永远 busy。
                # 用退出码收口；真的查不到退出码时保守判「活着」（宁可 busy 不重放）。
                return code.value == 259  # STILL_ACTIVE
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(number, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@dataclass
class GuardianResult:
    """一次守护调用的结局。`exit_code` 就是 CLI 的进程退出码。"""

    task: str
    decision: str
    exit_code: int
    due: DuePoint
    receipt: dict[str, Any] | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.exit_code == EXIT_OK

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "task": self.task,
            "decision": self.decision,
            "exit_code": self.exit_code,
            "exit_meaning": EXIT_CODES.get(self.exit_code, "?"),
            "due": self.due.as_dict(),
            "receipt": self.receipt,
            "detail": self.detail,
        }


# --------------------------------------------------------------------------- #
# 三、备份守护：一次调用 = 一次判定 + 至多一次执行
# --------------------------------------------------------------------------- #
BackupRunner = Callable[[DuePoint], Awaitable[Mapping[str, Any]]]


def _terminal_result(
    *,
    task: str,
    due: DuePoint,
    receipt: Mapping[str, Any],
    late_minutes: float,
) -> GuardianResult:
    """把一个**已有**回执翻译成结局：同 due 点不再跑第二次。"""
    state = str(receipt.get("state") or RECEIPT_UNKNOWN)
    base = {"late_minutes": round(late_minutes, 1), "receipt_state": state}
    if state == RECEIPT_SUCCEEDED:
        return GuardianResult(
            task=task, decision="duplicate_done", exit_code=EXIT_OK,
            due=due, receipt=dict(receipt), detail=base,
        )
    if state == RECEIPT_FAILED:
        # 失败也要让调用方看到非 0：计划任务的「上次结果」不能被记成成功
        return GuardianResult(
            task=task, decision="duplicate_failed", exit_code=EXIT_FAILED,
            due=due, receipt=dict(receipt),
            detail={**base, "error": receipt.get("error"), "error_code": receipt.get("error_code")},
        )
    if state == RECEIPT_MISSED:
        return GuardianResult(
            task=task, decision="duplicate_missed", exit_code=EXIT_MISSED,
            due=due, receipt=dict(receipt), detail={**base, "reason": receipt.get("reason")},
        )
    if state == RECEIPT_RUNNING:
        pid = receipt.get("pid")
        if _pid_alive(pid):
            return GuardianResult(
                task=task, decision="busy", exit_code=EXIT_BUSY,
                due=due, receipt=dict(receipt), detail={**base, "pid": pid},
            )
        # 上一个进程已经不在了，但回执没写终态：效果未知，绝不盲目重放
        return GuardianResult(
            task=task, decision="abandoned_unknown", exit_code=EXIT_UNKNOWN,
            due=due, receipt=dict(receipt), detail={**base, "pid": pid},
        )
    return GuardianResult(
        task=task, decision="unknown_receipt", exit_code=EXIT_UNKNOWN,
        due=due, receipt=dict(receipt), detail=base,
    )


async def run_backup_guardian(
    *,
    receipt_dir: str | Path,
    runner: BackupRunner | None = None,
    task: str = TASK_BACKUP,
    now: datetime | None = None,
    policy: str = POLICY_DAILY,
    at: str | None = None,
    interval_minutes: int = 15,
    max_lateness_minutes: float = 180.0,
    dry_run: bool = False,
    note: str = "",
) -> GuardianResult:
    """备份守护的一次调用。

    * 已过期超出 `max_lateness_minutes`：记 `missed`（未执行/告警），不补跑；
    * 未执行过：抢回执 → 调 `runner(due)` → 落 `succeeded`/`failed`；
    * 已执行过：原样返回结局（`duplicate_*`），**不会**第二次调用 runner；
    * `dry_run=True`：只判定，不抢回执、不执行、不写盘。
    """
    moment = _utc(now)
    due = due_point(now=moment, task=task, policy=policy, at=at, interval_minutes=interval_minutes)
    late = due.late_minutes(moment)

    existing = read_receipt(receipt_dir, due.key)
    if existing is not None:
        return _terminal_result(task=task, due=due, receipt=existing, late_minutes=late)

    if late > max_lateness_minutes:
        if dry_run:
            return GuardianResult(
                task=task, decision="missed", exit_code=EXIT_MISSED, due=due,
                detail={"late_minutes": round(late, 1), "dry_run": True,
                        "reason": f"到期点已迟到 {late:.0f} 分钟，超过允许的 {max_lateness_minutes:.0f} 分钟"},
            )
        claimed, receipt = claim(receipt_dir, due.key, task=task, now=moment, note=note)
        if not claimed:  # 抢占失败：别人先到，按已有回执判定
            return _terminal_result(task=task, due=due, receipt=receipt, late_minutes=late)
        reason = (
            f"到期点已迟到 {late:.0f} 分钟，超过允许的 {max_lateness_minutes:.0f} 分钟："
            "记未执行，不堆积补跑（§6.1/§9.43）"
        )
        receipt = finish(
            receipt_dir, due.key, state=RECEIPT_MISSED, now=moment,
            extra={"late_minutes": round(late, 1), "reason": reason},
        )
        log.warning("备份守护 %s 未执行：%s（due=%s）", task, reason, due.key)
        return GuardianResult(
            task=task, decision="missed", exit_code=EXIT_MISSED, due=due,
            receipt=receipt, detail={"late_minutes": round(late, 1), "reason": reason},
        )

    decision = "due" if late <= 0.999 else "catchup"
    if dry_run:
        return GuardianResult(
            task=task, decision=decision, exit_code=EXIT_OK, due=due,
            detail={"late_minutes": round(late, 1), "dry_run": True, "would_run": True},
        )
    if runner is None:
        raise GuardianError("没有备份执行器（runner）：守护不能在缺执行路径时空转")

    claimed, receipt = claim(
        receipt_dir, due.key, task=task, now=moment, note=note,
        extra={"late_minutes": round(late, 1), "decision": decision},
    )
    if not claimed:
        return _terminal_result(task=task, due=due, receipt=receipt, late_minutes=late)

    log.info("备份守护认领 due=%s（%s，迟到 %.1f 分钟）", due.key, decision, late)
    try:
        outcome = await runner(due)
    except Exception as exc:  # noqa: BLE001 - 任何执行期故障都要落回执再退出
        code = getattr(exc, "error_code", None) or getattr(exc, "code", None) or type(exc).__name__
        receipt = finish(
            receipt_dir, due.key, state=RECEIPT_FAILED, now=moment,
            extra={
                "error": str(exc),
                "error_type": type(exc).__name__,
                "error_code": str(code),
            },
        )
        log.error("备份守护 %s 执行失败：%s", task, exc)
        return GuardianResult(
            task=task, decision="failed", exit_code=EXIT_FAILED, due=due,
            receipt=receipt, detail={"error": str(exc), "error_code": str(code)},
        )

    payload = dict(outcome or {})
    state = str(payload.get("state") or RECEIPT_SUCCEEDED)
    if state != RECEIPT_SUCCEEDED:
        # runner 说没成功：回执跟着它，不能替它宣布成功
        reason = str(payload.get("error_code") or payload.get("error") or state)
        receipt = finish(
            receipt_dir, due.key, state=RECEIPT_FAILED, now=moment,
            extra={
                "error": reason,
                "error_code": reason,
                "state": state,
                "run_id": payload.get("id"),
            },
        )
        log.error("备份守护 %s 未成功：state=%s", task, state)
        return GuardianResult(
            task=task, decision="failed", exit_code=EXIT_FAILED, due=due,
            receipt=receipt, detail={"state": state, "run_id": payload.get("id")},
        )

    receipt = finish(
        receipt_dir, due.key, state=RECEIPT_SUCCEEDED, now=moment,
        extra={"run_id": payload.get("id"), "catalog": payload.get("catalog")},
    )
    log.info("备份守护 %s 完成：due=%s run_id=%s", task, due.key, payload.get("id"))
    return GuardianResult(
        task=task, decision=decision, exit_code=EXIT_OK, due=due, receipt=receipt,
        detail={"run_id": payload.get("id"), "late_minutes": round(late, 1)},
    )


# --------------------------------------------------------------------------- #
# 四、retention 定时 dry-run / 审批提醒（只算不删）
# --------------------------------------------------------------------------- #
def _open_catalog(catalog: Any = None, catalog_dir: str | Path | None = None) -> Any:
    if catalog is not None:
        return catalog
    root = catalog_dir if catalog_dir is not None else backup_catalog.configured_dir()
    opened = backup_catalog.open_catalog(root)
    if opened is None:
        raise ScheduleError(
            "未配置备份 catalog：请给 --catalog-dir 或设置 DFC_BACKUP_CATALOG_DIR"
        )
    return opened


def _approvals_for(catalog: Any, plan_id: str) -> list[dict[str, Any]]:
    """只读扫描已签发审批；读不动的文件跳过（提醒里说明，不假装有审批）。"""
    directory = Path(catalog.root) / "retention" / "approvals"
    found: list[dict[str, Any]] = []
    if not directory.is_dir():
        return found
    for path in sorted(directory.glob("*.json")):
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(body, Mapping) and str(body.get("plan_id") or "") == plan_id:
            found.append(
                {
                    "approval_id": body.get("approval_id"),
                    "approver": body.get("approver"),
                    "approved_at": body.get("approved_at"),
                    "path": str(path),
                }
            )
    return found


def reminder_lines(plan: Mapping[str, Any]) -> list[str]:
    """把 dry-run 结果压成几行给日志/人看（不删除，只说事实）。"""
    summary = plan.get("summary") or {}
    lines = [
        f"plan_id={plan.get('plan_id')} window={plan.get('window_days')}d"
        f" 候选={summary.get('candidates', 0)} 阻断={summary.get('blockers', 0)}"
        f" 对象={summary.get('objects', 0)}（可删 {summary.get('deletable_objects', 0)}"
        f"，被共享引用 {summary.get('shared_objects', 0)}）"
    ]
    for item in plan.get("candidates") or []:
        lines.append(
            f"  候选 {item.get('generation_id')} created={item.get('created_at')}"
            f" entries={item.get('entries_total')}"
        )
    for item in plan.get("blockers") or []:
        lines.append(f"  阻断 {item.get('generation_id')}：{item.get('reason')}")
    return lines


async def run_retention_guardian(
    *,
    receipt_dir: str | Path,
    catalog: Any = None,
    catalog_dir: str | Path | None = None,
    reminder_dir: str | Path | None = None,
    window_days: int = DEFAULT_WINDOW_DAYS,
    object_root: str | Path | None = None,
    now: datetime | None = None,
    dry_run: bool = False,
    max_lateness_minutes: float = 180.0,
    policy: str = POLICY_DAILY,
    at: str | None = None,
    interval_minutes: int = 15,
    note: str = "",
) -> GuardianResult:
    """每日一次的 retention dry-run + 审批提醒。

    **只调用 `retention.plan()`（只读 dry-run）**，绝不调用 `execute()`：
    删不删、删哪些，永远由 SUPER 签发 + 人工 approve + 四眼执行决定。
    """
    from dfc.services.system import backup_retention as retention

    moment = _utc(now)
    due = due_point(
        now=moment,
        task=TASK_RETENTION,
        policy=policy,
        at=at or DEFAULT_RETENTION_AT,
        interval_minutes=interval_minutes,
    )
    late = due.late_minutes(moment)

    existing = read_receipt(receipt_dir, due.key)
    if existing is not None:
        return _terminal_result(task=TASK_RETENTION, due=due, receipt=existing, late_minutes=late)
    if late > max_lateness_minutes and not dry_run:
        claimed, receipt = claim(receipt_dir, due.key, task=TASK_RETENTION, now=moment, note=note)
        if not claimed:
            return _terminal_result(task=TASK_RETENTION, due=due, receipt=receipt, late_minutes=late)
        reason = f"提醒点已迟到 {late:.0f} 分钟：记未执行，不补跑"
        receipt = finish(receipt_dir, due.key, state=RECEIPT_MISSED, now=moment,
                         extra={"reason": reason, "late_minutes": round(late, 1)})
        log.warning("retention 提醒未执行：%s（due=%s）", reason, due.key)
        return GuardianResult(task=TASK_RETENTION, decision="missed", exit_code=EXIT_MISSED,
                              due=due, receipt=receipt, detail={"reason": reason})
    if dry_run:
        return GuardianResult(
            task=TASK_RETENTION, decision="due", exit_code=EXIT_OK, due=due,
            detail={"dry_run": True, "would_compute": True, "late_minutes": round(late, 1),
                    "window_days": window_days},
        )

    claimed, receipt = claim(receipt_dir, due.key, task=TASK_RETENTION, now=moment, note=note)
    if not claimed:
        return _terminal_result(task=TASK_RETENTION, due=due, receipt=receipt, late_minutes=late)

    try:
        opened = _open_catalog(catalog, catalog_dir)
        plan = retention.plan(
            opened,
            now=moment,
            window_days=window_days,
            object_root=Path(object_root) if object_root else None,
        )
        approvals = _approvals_for(opened, str(plan.get("plan_id")))
        if not plan.get("candidates"):
            decision = "no_candidates"
        elif approvals:
            decision = "approved_pending_manual_execute"
        else:
            decision = "approval_required"
        body: dict[str, Any] = {
            "kind": "dfc.backup.retention-reminder",
            "generated_at": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "due_key": due.key,
            "task": TASK_RETENTION,
            "decision": decision,
            "window_days": window_days,
            "plan_id": plan.get("plan_id"),
            "plan_hash": plan.get("plan_hash"),
            "plan_path": plan.get("plan_path"),
            "summary": plan.get("summary"),
            "candidates": plan.get("candidates"),
            "blockers": plan.get("blockers"),
            "shared_objects": [
                {"kind": item.get("kind"), "ref": item.get("ref"),
                 "shared_by": item.get("shared_by")}
                for item in plan.get("objects") or []
                if not item.get("deletable")
            ],
            "approvals": approvals,
            "executed": False,
            "deletes": 0,
            "next_steps": _reminder_next_steps(str(plan.get("plan_id") or "")),
        }
    except (retention.RetentionError, backup_catalog.CatalogError, ScheduleError) as exc:
        finish(receipt_dir, due.key, state=RECEIPT_FAILED, now=moment,
               extra={"error": str(exc), "error_code": type(exc).__name__})
        log.error("retention 提醒计算失败：%s", exc)
        return GuardianResult(task=TASK_RETENTION, decision="failed", exit_code=EXIT_FAILED,
                              due=due, detail={"error": str(exc)})

    directory = Path(reminder_dir) if reminder_dir else (Path(receipt_dir) / "retention")
    path = directory / f"{due.at.strftime('%Y%m%d')}-{plan.get('plan_id')}.json"
    _write_json_atomic(path, body)
    body["reminder_path"] = str(path)

    for line in reminder_lines(plan):
        log.info("retention dry-run %s", line)
    if decision == "approval_required":
        log.warning(
            "retention 有 %s 个候选待删代：需 SUPER 签发 + 人工 approve + 四眼执行，"
            "守护不会自动删除（plan_id=%s）",
            plan["summary"]["candidates"], plan.get("plan_id"),
        )
    receipt = finish(receipt_dir, due.key, state=RECEIPT_SUCCEEDED, now=moment,
                     extra={"plan_id": plan.get("plan_id"), "decision": decision,
                            "reminder_path": str(path)})
    return GuardianResult(
        task=TASK_RETENTION, decision=decision, exit_code=EXIT_OK, due=due,
        receipt=receipt,
        detail={
            "plan_id": plan.get("plan_id"),
            "summary": plan.get("summary"),
            "approvals": len(approvals),
            "reminder_path": str(path),
            "lines": reminder_lines(plan),
            "executed": False,
        },
    )


def _reminder_next_steps(plan_id: str) -> list[str]:
    """给人工看的下一步（守护只提醒，不代签、不代执行）。"""
    return [
        f"1. 复核 dry-run 计划：dfc-backup retention plan --catalog-dir <CATALOG>"
        f"（当前计划 {plan_id or '<无>'}）",
        f"2. SUPER 签发：dfc-backup retention approve {plan_id or '<PLAN_ID>'} "
        "--approver <SUPER账号> --dsn <DSN>",
        "3. 四眼执行（不在本守护内）：dfc-backup retention execute "
        f"{plan_id or '<PLAN_ID>'} --approval-id <APPROVAL_ID> --executor A --reviewer B",
        "4. 执行后复核 audit.log 与 HEAD，回填保留决策记录",
    ]


# --------------------------------------------------------------------------- #
# 五、每月完整演练的**清单**（--plan，只出清单，不执行）
# --------------------------------------------------------------------------- #
def _drill_retrieval_steps(artifact: str, target_db: str, restore_root: str) -> list[dict[str, str]]:
    """取回产物的步骤；`{artifact}` 等占位符由调用方/渲染器保留，operator 填空再执行。"""
    return [
        {
            "id": "R1",
            "action": "从 catalog HEAD 代取回备份对象到 restore_root（离线介质/异地副本）",
            "command": f"复制 {artifact} → {restore_root}",
            "evidence": "复制日志 + 目标文件存在 + 字节数与 manifest 一致",
        },
        {
            "id": "R2",
            "action": "校验取回产物的 sha256 与 catalog manifest 记录一致",
            "command": f"certutil -hashfile \"{artifact}\" SHA256",
            "evidence": "sha256 == manifest.sha256（不一致即中止）",
        },
        {
            "id": "R3",
            "action": "只读复核该代 catalog 状态仍可用（不 promote、不改 HEAD）",
            "command": "dfc-backup retention plan --catalog-dir <CATALOG>",
            "evidence": "state=released/usable 事实 + 该代不是被删候选",
        },
        {
            "id": "R4",
            "action": "复核归档目录可解析（证明文件头完整，不等于可还原）",
            "command": f"pg_restore --list \"{artifact}\"",
            "evidence": "TOC 条目数 + 与 manifest entries_total 对照",
        },
        {
            "id": "R5",
            "action": "在隔离实例建空库（授权后手工执行；不得连生产库）",
            "command": f"CREATE DATABASE {target_db};",
            "evidence": "隔离实例地址 + 库名 + 操手 + 时间",
        },
        {
            "id": "R6",
            "action": "恢复到隔离库并计时（RTO 片段）",
            "command": f"pg_restore --no-owner --no-privileges -d {target_db} \"{artifact}\"",
            "evidence": "退出码 + 耗时秒数 + 错误数",
        },
        {
            "id": "R7",
            "action": "核对恢复结果：表数、关键表行数、抽样查询、密文可解",
            "command": "psql -d <隔离库> -c \"\\dt\" 等核对语句",
            "evidence": "restored_tables / 行数对照 / 抽样结果截图",
        },
        {
            "id": "R8",
            "action": "回填台账与选择保留/销毁演练库",
            "command": "dfc-backup --once --drill（授权窗口内）或手工 record_drill",
            "evidence": "dfc_backup_drill 行 + verified_ok + rto_seconds",
        },
    ]


def _drill_decisions(target_db: str, operator: str) -> list[dict[str, str]]:
    return [
        {"id": "D1", "question": "谁授权、授权窗口是哪一段（UTC）？", "required": True,
         "evidence": "授权人账号 + 起止时刻（§6.4 逐次授权，不自动 --drill）"},
        {"id": "D2", "question": f"隔离库与实例确定了吗（{target_db or '<待填>'}）？",
         "required": True, "evidence": "实例地址/库名/磁盘余量，且**不是**生产库"},
        {"id": "D3", "question": "取回介质与路径（离线副本/异地）？", "required": True,
         "evidence": "介质编号 + 路径 + 可读性确认"},
        {"id": "D4", "question": "pg_restore/pg_dump 版本与恢复账号权限确认？", "required": True,
         "evidence": "版本号 + 恢复角色（非业务全权角色）"},
        {"id": "D5", "question": "数据是否含生产 PII，演练环境是否需要脱敏？", "required": True,
         "evidence": "数据分级结论 + 脱敏/隔离措施"},
        {"id": "D6", "question": "RPO/RTO 的实测口径怎么算？", "required": True,
         "evidence": "起始时间点（故障注入/开始恢复）+ 判定标准（§6 RTO 含发现、决策、取回、切换）"},
        {"id": "D7", "question": "失败处置与回退路径？", "required": True,
         "evidence": "中止条件 + 回退步骤 + 升级对象"},
        {"id": "D8", "question": "通知对象与演练报告签署人？", "required": True,
         "evidence": "通知名单 + 报告签署"},
        {"id": "D9", "question": "演练用的 catalog 引用（holder=drill）何时释放？", "required": True,
         "evidence": "释放记录（add_ref/drop_ref 对称）"},
        {"id": "D10", "question": f"本次演练负责人（{operator or '<待填>'}）与四眼复核人？",
         "required": True, "evidence": "执行者 ≠ 复核者"},
    ]


def _drill_cutover() -> dict[str, list[dict[str, str]]]:
    return {
        "before": [
            {"id": "B1", "item": "冻结变更窗口并通知业务方（演练期间禁写）"},
            {"id": "B2", "item": "确认 catalog HEAD 与最近一次 succeeded 备份、无 retention 锁"},
            {"id": "B3", "item": "确认密钥环版本齐备（DFC_SECRET_KEY / _OLD）且与备份同版本"},
            {"id": "B4", "item": "写好回切预案：切回原库的条件、步骤、责任人"},
            {"id": "B5", "item": "隔离实例与演练库就绪，生产库连接串**不**下发到演练环境"},
        ],
        "during": [
            {"id": "M1", "item": "停写并 fence 旧 writer（journal head + PID 证据，§6.4 第一步）"},
            {"id": "M2", "item": "等待在途事务收尾，记录停写时刻（RPO 起点）"},
            {"id": "M3", "item": "取回产物并校验 sha256（R1/R2）"},
            {"id": "M4", "item": "恢复到隔离库并计时（R5/R6）"},
            {"id": "M5", "item": "核对表数/行数/抽样查询/密文可解（R7）"},
            {"id": "M6", "item": "只读健康检查：API 起在演练库上能否通过 readiness"},
        ],
        "after": [
            {"id": "A1", "item": "业务方只读验收并签字（记录验收人/时间）"},
            {"id": "A2", "item": "决定保留还是销毁演练库，并记录处置"},
            {"id": "A3", "item": "回填台账（restored_tables / rto_seconds / verified_ok）"},
            {"id": "A4", "item": "释放 drill 引用（catalog drop_ref + 台账 drop_catalog_ref）"},
            {"id": "A5", "item": "复盘：实测 RPO/RTO 与目标差距、遗留项、下次演练日期（≤31d）"},
            {"id": "A6", "item": "reopen HEAD（journal head 未变才允许，§6.4）"},
        ],
    }


def drill_plan(
    *,
    catalog: Any = None,
    catalog_dir: str | Path | None = None,
    now: datetime | None = None,
    last_drill_at: datetime | str | None = None,
    target_db: str = "",
    operator: str = "",
    restore_root: str = "",
    source_db: str = "",
) -> dict[str, Any]:
    """产出月度完整演练清单。**不建库、不 pg_restore、不调用 schtasks、不删对象。**"""
    from dfc.services.system import backup as ledger

    moment = _utc(now)
    opened = _open_catalog(catalog, catalog_dir)
    head = opened.head() or {}
    generations = opened.list_generations()
    head_id = str(head.get("generation_id") or "")

    artifacts: list[dict[str, Any]] = []
    if head_id:
        try:
            manifest = json.loads(opened.manifest_path(head_id).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ScheduleError(f"HEAD 代 {head_id} 的 manifest 不可读：{exc}") from exc
        for entry in manifest.get("entries") or []:
            if not isinstance(entry, Mapping):
                continue
            artifacts.append(
                {
                    "kind": entry.get("kind"),
                    "ref": entry.get("ref"),
                    "sha256": entry.get("sha256"),
                    "size_bytes": entry.get("size_bytes"),
                    "resolve_hint": (
                        f"{restore_root.rstrip('/')}/{Path(str(entry.get('ref'))).name}"
                        if restore_root
                        else "取回后按 ref 定位（与 manifest 同构）"
                    ),
                }
            )

    age_days: float | None = None
    last_at: datetime | None = None
    if last_drill_at:
        last_at = (
            last_drill_at
            if isinstance(last_drill_at, datetime)
            else timeutil.parse(str(last_drill_at))
        )
        if last_at.tzinfo is None:
            last_at = last_at.replace(tzinfo=timezone.utc)
        age_days = round((moment - last_at.astimezone(timezone.utc)).total_seconds() / 86400.0, 2)
    overdue = age_days is None or age_days > DRILL_MAX_AGE_DAYS

    blockers = [
        "需 SUPER 签发 + 逐次授权（§6.4）：本清单不构成授权，不自动执行 `--drill`",
        "需 catalog 独占（retention 锁存在时不得演练）",
        "不得在生产库/生产实例上恢复；演练库必须是隔离实例",
        "取回产物可能来自离线介质：R1 需要有人在场",
        "实测 RTO 需包含发现/决策/取回/切换，只有 pg_restore 耗时不算 RTO",
    ]
    if not artifacts:
        blockers.insert(
            0,
            "HEAD 没有可取回产物（catalog 无 HEAD 或 manifest 无 entries）："
            "先完成一次成功备份，否则没有可演练的恢复点",
        )

    steps = _drill_retrieval_steps(
        artifacts[0]["ref"] if artifacts else "<artifact>",
        target_db or "<DRILL_DB>",
        restore_root or "<RESTORE_ROOT>",
    )
    plan: dict[str, Any] = {
        "kind": "dfc.backup.drill-plan",
        "version": 1,
        "generated_at": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "executed": False,
        "requires_authorization": True,
        "meta": {
            "catalog_root": str(opened.root),
            "catalog_head": head_id or None,
            "catalog_head_manifest_hash": head.get("manifest_hash"),
            "catalog_generations": len(generations),
            "source_db": source_db or None,
            "target_db": target_db or None,
            "operator": operator or None,
            "restore_root": restore_root or None,
            "last_drill_at": last_at.strftime("%Y-%m-%dT%H:%M:%SZ") if last_at else None,
            "drill_age_days": age_days,
            "drill_max_age_days": DRILL_MAX_AGE_DAYS,
            "drill_overdue": overdue,
            "rpo_target_seconds": int(getattr(ledger, "RPO_TARGET_SECONDS", 900)),
            "rto_target_seconds": int(getattr(ledger, "RTO_TARGET_SECONDS", 3600)),
            "protects": "postgresql-only（不含密钥环/对象存储/异地副本/连续 WAL）",
        },
        "retrieval": {
            "artifacts": artifacts,
            "steps": steps,
        },
        "decisions": _drill_decisions(target_db, operator),
        "cutover": _drill_cutover(),
        "blockers": blockers,
        "next_actions": [
            "按 §1 取回并校验产物（R1→R4）",
            "逐项拍板 §2 的 D1–D10，形成本次授权记录",
            "在授权窗口内按 §3 执行切换清单并回填台账",
        ],
    }
    plan["checklist_complete"] = _checklist_complete(plan)
    return plan


def _checklist_complete(plan: Mapping[str, Any]) -> bool:
    """清单自检：任何一段缺项都算不完整（不允许交半张清单）。"""
    if not plan.get("retrieval", {}).get("steps"):
        return False
    if not plan.get("retrieval", {}).get("artifacts"):
        return False  # 没有可取回产物 = 没有可演练的恢复点
    if not plan.get("decisions"):
        return False
    cutover = plan.get("cutover") or {}
    if not all(cutover.get(phase) for phase in ("before", "during", "after")):
        return False
    for phase in ("before", "during", "after"):
        if not all(item.get("id") and item.get("item") for item in cutover[phase]):
            return False
    return all(item.get("id") and item.get("question") for item in plan.get("decisions") or [])


def render_drill_plan(plan: Mapping[str, Any]) -> str:
    """把清单渲染成可勾选的 Markdown（人填、人执行；不含任何自动动作）。"""
    meta = plan.get("meta") or {}
    lines = [
        "# DFC 月度完整演练清单（`dfc backup drill --plan`）",
        "",
        f"- 生成时间：{plan.get('generated_at')}",
        f"- 计划状态：**未执行**（executed=false；需 SUPER 签发 + 逐次授权）",
        f"- catalog：`{meta.get('catalog_root')}`",
        f"- HEAD 代：`{meta.get('catalog_head') or '<无>'}`"
        f"（manifest_hash `{meta.get('catalog_head_manifest_hash') or '-'}`，"
        f"共 {meta.get('catalog_generations')} 代）",
        f"- 上次完整演练：`{meta.get('last_drill_at') or '<无记录>'}`"
        f"（间隔 {meta.get('drill_age_days')} 天，阈值 {meta.get('drill_max_age_days')} 天，"
        f"逾期={meta.get('drill_overdue')}）",
        f"- 目标：隔离库 `{meta.get('target_db') or '<待填>'}`，取回根 `{meta.get('restore_root') or '<待填>'}`",
        f"- 保护范围（诚实边界）：{meta.get('protects')}",
        "",
        "## 1. 取回产物",
        "",
        "| kind | ref | size | sha256 |",
        "| --- | --- | --- | --- |",
    ]
    artifacts = (plan.get("retrieval") or {}).get("artifacts") or []
    if not artifacts:
        lines.append("| - | （HEAD 无可取回产物） | - | - |")
    for item in artifacts:
        lines.append(
            f"| {item.get('kind')} | `{item.get('ref')}` | {item.get('size_bytes')} | "
            f"`{item.get('sha256')}` |"
        )
    lines.extend(["", "执行步骤："])
    for step in (plan.get("retrieval") or {}).get("steps") or []:
        lines.append(f"- [ ] **{step['id']}** {step['action']}")
        lines.append(f"  - 命令：`{step['command']}`")
        lines.append(f"  - 证据：{step['evidence']}")

    lines.extend(["", "## 2. 人工决策", "", "| ID | 待决问题 | 需要的证据 | 结论 |", "| --- | --- | --- | --- |"])
    for item in plan.get("decisions") or []:
        lines.append(f"| {item['id']} | {item['question']} | {item['evidence']} |  |")

    cutover = plan.get("cutover") or {}
    titles = {"before": "3.1 切换前", "during": "3.2 切换中", "after": "3.3 切换后"}
    for phase, title in titles.items():
        lines.extend(["", f"### {title}", ""])
        for item in cutover.get(phase) or []:
            lines.append(f"- [ ] **{item['id']}** {item['item']}")

    lines.extend(["", "## 4. 阻断条件", ""])
    for text in plan.get("blockers") or []:
        lines.append(f"- {text}")
    lines.extend(["", "## 5. 下一步", ""])
    for text in plan.get("next_actions") or []:
        lines.append(f"1. {text}")
    lines.extend(["", f"清单完整性自检：`checklist_complete={plan.get('checklist_complete')}`", ""])
    return "\n".join(lines)


def write_drill_plan(plan: Mapping[str, Any], out: str | Path) -> list[Path]:
    """落盘：Markdown + JSON（同一份事实两种视图）。"""
    target = Path(out)
    if target.suffix.lower() in {".md", ".markdown"}:
        directory, stem = target.parent, target.stem
    elif target.suffix.lower() == ".json":
        directory, stem = target.parent, target.stem
    else:
        directory, stem = target, "drill-plan"
    directory.mkdir(parents=True, exist_ok=True)
    md = directory / f"{stem}.md"
    js = directory / f"{stem}.json"
    md.write_text(render_drill_plan(plan), encoding="utf-8")
    _write_json_atomic(js, plan)
    return [md, js]
