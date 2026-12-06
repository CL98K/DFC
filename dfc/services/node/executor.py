"""节点 OS 维护执行器（架构 §7.3.1 :1460-1476、接口契约 §9.13.1 :1657-1667）。

⚠️ **验证边界：本执行器尚未在真实 Linux / Windows 目标上验证。** 到目前为止只做过
「本机无真实目标 + 单测 monkeypatch」级别的验证：ssh / WinRM 两条通道均未对一台真机
执行过安装、停止或卸载，`/opt/dfc/bin/dfc-servicectl` 这套受管程序的命令行约定
也还没有在目标机上跑过。首次上真机必须把它当**未验证代码**对待：先在可丢弃的 Linux 与
Windows 节点上各跑一次 `stop`（只停不删），核对 `dfc_node_operation_event` 的步骤时间线
与目标机进程树，再谈 install / uninstall。

口径（逐条对应设计合同）：

1. **只执行三类固定动作**。`OS_KINDS` 来自 `dfc/services/node/operations.py`，本模块不接受
   其它 kind；每一步的目标命令来自 `STEP_VERB` 固定表，**请求里没有任何命令、脚本、参数、
   路径或环境变量的位置**（合同 6）。
2. **API 事务与 GET 一概不执行 OS 动作**（合同 3）。本模块只被 `dfc-node` 调用，
   入口是 `execute_once`，默认关闭（`--execute-os-operations`）。
3. **受理即执行，没有 worker 领取/ACK 协议**（契约 :1700）：执行器在节点锁下取一条
   未结操作，并**在锁内重核**受理时冻结的 `credential_revision` 与 `host_identity`
   （合同 4、5）：不符就不连目标、直接记失败并写明冲突码
   （`os.credential_revision_changed` / `os.host_identity_changed`）。
4. **连接方式只有两条**（合同 7）：Linux 用 `asyncssh` 直连，host key 只认预置的
   `known_hosts`（不 TOFU、也没有 accept-new 这种开关），口令只作为连接参数留在内存；
   Windows 走 `winrm` 库的 `WinRM over HTTPS`（口令认证）且校验证书链与主机名，代码
   里没有 Basic-over-HTTP 的开关。两条通道都不把口令写进文件、argv、环境变量或日志。
5. **超时或副作用不明记 `unknown`，不盲重试**（合同 8）：`classify_outcome` 把超时单独
   归成 `unknown`，`may_retry` 对 `unknown` 恒为 False —— 先按 operation_id 对账。
6. **停机顺序固定**（合同 9）：`disable_auto_start` → `worker_stop_nats` → `stop_worker`
   → `stop_report` → (`remove_programs`) → `verify_exit`，每一步都写
   `dfc_node_operation_event`；最后一步由执行器自己核对退出，不依赖 report 自报。
7. **进度事件的 component/action/result 走白名单**（合同 10）：`validate_progress`。

**fail-closed**：本机没有可用的真实目标（未登记 os/ip、没有凭据、控制面没装
asyncssh / winrm、没配 known_hosts、连接或认证失败……）时一律记 `failed` 并把原因写进事件与
`safe_error_code`，**绝不静默成功**、也不把「没连上」当成「已经停好」。

**三类 OS 动作都由这个固定执行器执行**（架构 §7.3.1、契约 §9.13.1 / :1700）：install /
stop / uninstall 全部按节点登记时固定的入口与归属执行，**没有 worker 领取/ACK 协议**，
也不接受调用方给的安装目录、用户名或口令；凭据在登记时按节点加密，执行时才在内存里
解开并立刻交给适配器。节点身份只能上报**已发生的事实**（`record_local_event`），
只写 `reported_by`，不推进执行、也不改受理时冻结的归属。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import uuid
import zipfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

from psycopg import errors as pg_errors

from dfc import config as app_config
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import audit as audit_service
from dfc.services.node import bootstrap
from dfc.services.node import credentials as credential_service
from dfc.services.node import executor_isolation
from dfc.services.node import install_policy
from dfc.services.node import operations as operation_service
from dfc.services.node import preflight as preflight_service
from dfc.services.node import preflight_store

log = logging.getLogger(__name__)

#: 本模块唯一接受的操作类型（架构 :1460；闭集，不接受其它值）
OS_KINDS = operation_service.OS_KINDS

#: 事件里允许出现的进度状态（与 `dfc_node_operation_event.result` 的 CHECK 一致）
PROGRESS_RESULTS = ("running", "succeeded", "failed", "unknown")

#: 占用「单节点互斥」的操作状态（契约 §9.13.1；`unknown` 也算未结）
ACTIVE_STATES = operation_service.ACTIVE_STATES

#: 组件白名单（契约 :1657「components 仅 report/worker/nats」）
COMPONENT_VALUES = operation_service.COMPONENT_VALUES

#: 每种 kind 的**固定步骤顺序**（合同 9、10）。停机类严格按
#: 「持久禁用自动拉起 → worker 停 NATS → 停 worker → 最后停 report」排列。
STEP_ORDER: dict[str, tuple[str, ...]] = {
    "install": (
        "connect_verify",
        "artifact_transfer",
        "install_components",
        "verify_running",
    ),
    "stop": (
        "connect_verify",
        "disable_auto_start",
        "worker_stop_nats",
        "stop_worker",
        "stop_report",
        "verify_exit",
    ),
    "uninstall": (
        "connect_verify",
        "disable_auto_start",
        "worker_stop_nats",
        "stop_worker",
        "stop_report",
        "remove_programs",
        "verify_exit",
    ),
    # 拉起（recover）：只对已安装实例生效，按固定入口逐组件起，最后统一核对。
    # 已在运行的正确实例由 servicectl `start` 记 verified no-op，不会起第二个。
    "recover": (
        "connect_verify",
        "report_start",
        "worker_start",
        "nats_start",
        "verify_running",
    ),
}

#: 每一步允许出现的 component（白名单；不在表里就等于该校验失败）
STEP_COMPONENTS: dict[str, tuple[str, ...]] = {
    "connect_verify": COMPONENT_VALUES,
    "artifact_transfer": COMPONENT_VALUES,
    "install_components": COMPONENT_VALUES,
    "verify_running": COMPONENT_VALUES,
    "disable_auto_start": ("report", "worker"),
    # 顺序是固定的：先由 worker 停 NATS，再停 worker，report 最后停（架构 :1472）。
    "worker_stop_nats": ("nats",),
    "stop_worker": ("worker",),
    "stop_report": ("report",),
    "remove_programs": COMPONENT_VALUES,
    "verify_exit": COMPONENT_VALUES,
    # recover：每步只对应一个组件；connect_verify/verify_running 复用上面的全集口径。
    "report_start": ("report",),
    "worker_start": ("worker",),
    "nats_start": ("nats",),
}

#: 每一步允许出现的 action（白名单）
STEP_ACTIONS: dict[str, tuple[str, ...]] = {
    "connect_verify": ("verify",),
    "artifact_transfer": ("transfer", "verify"),
    "install_components": ("install",),
    "verify_running": ("verify",),
    "disable_auto_start": ("disable_auto_start",),
    "worker_stop_nats": ("stop",),
    "stop_worker": ("stop",),
    "stop_report": ("stop",),
    "remove_programs": ("uninstall",),
    "verify_exit": ("verify",),
    "report_start": ("start",),
    "worker_start": ("start",),
    "nats_start": ("start",),
}

#: 每一步对应的**固定子命令**（固定表，唯一来源；没有任何外部字符串拼进参数）。
STEP_VERB: dict[str, str] = {
    "connect_verify": "status --json",
    "artifact_transfer": "artifact verify",
    "install_components": "install",
    "verify_running": "status --json",
    "disable_auto_start": "autostart disable",
    "worker_stop_nats": "stop nats",
    "stop_worker": "stop worker",
    "stop_report": "stop report",
    "remove_programs": "uninstall --keep-data",
    "verify_exit": "status --json",
    "report_start": "start report",
    "worker_start": "start worker",
    "nats_start": "start nats",
}

#: 受管程序的固定路径（产品安装时落地；请求不能指定路径）
LINUX_TOOL = "/opt/dfc/bin/dfc-servicectl"
WINDOWS_TOOL = r"C:\Program Files\DFC\dfc-servicectl.exe"

#: 受管工具在目标机安装目录里的落位名：`install` 自己把它投送到 `<root>/bin/`
#: （`deposit_tool`），不再要求目标机上事先存在一个产品默认路径的副本。
TOOL_NAME = "dfc-servicectl"
WINDOWS_TOOL_NAME = "dfc-servicectl.exe"

#: SSH 连接参数（架构 :1464）。host key 只认预置的 `known_hosts`：asyncssh 在文件里
#: 找不到对应条目就抛 `HostKeyNotVerifiable`，没有 TOFU，也没有 `accept-new` 这类开关。
#: 口令只作为 `asyncssh.connect(password=...)` 的参数传进去 —— 不落文件、不进 argv、
#: 不进环境变量、不进日志。
SSH_CONNECT_TIMEOUT = 15.0
SSH_KEEPALIVE_INTERVAL = 15.0
SSH_KEEPALIVE_COUNT_MAX = 4


#: WinRM 只允许 HTTPS 5986（架构 :1464「WinRM 必须 HTTPS…禁止 Basic over HTTP」）
WINRM_PORT = 5986

#: 默认超时（秒）：超时即 `unknown`，不重试。
SSH_TIMEOUT = 120.0
WINRM_TIMEOUT = 180.0

#: 固定组件拉起（契约 §9.13.2）：只拉起已安装实例，与 OS 动作同样由固定执行器执行。
RECOVER_KINDS: tuple[str, ...] = getattr(operation_service, "RECOVER_KINDS", ("recover",))

#: 执行器处理的 kind：`OS_KINDS`（install / stop / uninstall）+ 固定拉起（recover）。
#: 全部由平台按节点登记的入口执行，**没有 worker 领取/ACK 协议**（契约 :1700）；
#: `recover` 只走固定入口，不接受命令/路径/argv。
REMOTE_KINDS: tuple[str, ...] = (*OS_KINDS, *RECOVER_KINDS)



class ExecutorError(RuntimeError):
    """执行器的失败分类：`state` 决定记 `failed` 还是 `unknown`。"""

    def __init__(self, code: str, message: str, *, state: str = "failed") -> None:
        super().__init__(message)
        self.code = code
        self.state = state if state in ("failed", "unknown") else "failed"


@dataclass(frozen=True)
class ExecutorConfig:
    """控制面侧的连接配置。`known_hosts` 为空时 ssh 目标一律 fail-closed。

    `node_id` 是这个执行器**所属的节点身份**（`dfc_node.id`）：领取操作时只领它的，
    找不对应节点就不领（见 `resolve_node_binding`）。缺省 None 表示「没有绑定」，
    由 `DFC_NODE_ID` 或本机 `ownership.json` 兜底。
    """

    known_hosts: str | None = None
    ssh_timeout: float = SSH_TIMEOUT
    winrm_timeout: float = WINRM_TIMEOUT
    worker_id: str = "dfc-node"
    component_version: str = "dfc-node-executor"
    node_id: str | None = None


@dataclass(frozen=True)
class CommandOutcome:
    """一次固定动作的原始结果。"""

    returncode: int | None
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False


@dataclass(frozen=True)
class StepOutcome:
    step_id: str
    status: str
    code: str | None = None


# --------------------------------------------------------------------------- #
# 纯逻辑：动作/步骤/白名单（单测直接覆盖这一段，不碰网络与数据库）
# --------------------------------------------------------------------------- #


def unexpected_error(exc: BaseException) -> ExecutorError:
    """未预期异常 → 可结账的失败（只用在册的码，不新造）。"""
    return ExecutorError(
        "os.transport_failed",
        f"执行固定动作时控制面出现未预期错误（{type(exc).__name__}）；"
        "这条操作没有完成，请重新受理",
        state="failed",
    )


def local_platform() -> tuple[str, str]:
    """执行器所在机器的 (os, arch)，与 `dfc_node.os/arch` 同一口径。"""
    system = (sys.platform or "").strip().lower()
    if system.startswith("win"):
        os_name = "windows"
    elif system.startswith("linux"):
        os_name = "linux"
    elif system.startswith("darwin"):
        os_name = "darwin"
    else:
        os_name = system
    machine = (platform.machine() or "").strip().lower()
    arch = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
    }.get(machine, machine)
    return os_name, arch


def same_platform(node_row: dict[str, Any] | None) -> bool:
    """节点与执行器所在机器是否同一平台。

    取不到节点 os/arch 时返回 False（保守）：宁可照常登录一次，也不要在错误的机器上
    执行目标机的动作。契约 §9.13.1 的「本机」指**同一台机器**，不是「同一个地址」。
    """
    os_name, arch = local_platform()
    row = node_row or {}
    node_os = (operation_service._text(row.get("os")) or "").strip().lower()
    node_arch = (operation_service._text(row.get("arch")) or "").strip().lower()
    return bool(node_os) and bool(node_arch) and node_os == os_name and node_arch == arch


def operation_steps(kind: str) -> tuple[str, ...]:
    """该 kind 的固定步骤序列；非 OS 动作一律拒绝（本执行器不碰 drain/resume）。"""
    steps = STEP_ORDER.get(kind)
    if not steps:
        raise ExecutorError(
            "os.kind_rejected",
            f"执行器只执行 {'/'.join(REMOTE_KINDS)} 固定动作（收到 {kind!r}）",
        )
    return steps


def step_command(
    step_id: str,
    install_dir: str | None = None,
    *,
    windows: bool = False,
    artifact_dir: str | None = None,
) -> str:
    """步骤 → 固定命令：`<解析出的工具> <逐字子命令> [--install-dir <登记目录>]`
    `[--artifact-dir <中转目录里的 dist>]`。

    子命令只来自 `STEP_VERB`；`install_dir` 只来自操作冻结值或节点登记（调用方负责取，
    执行侧永远带）。不给目录时返回不带选项的形态，仅供闭集自检使用 —— 真正执行时
    `_run_step` 一定把登记的目录带下来，否则动作会落到工具的默认根去改别人的目录。
    """
    verb = STEP_VERB.get(step_id)
    if not verb:
        raise ExecutorError("os.progress_rejected", f"未知的固定步骤 {step_id!r}")
    tool = resolve_tool(windows=windows, install_dir=install_dir)
    if install_dir is None:
        return f"{tool} {verb}"
    path = assert_install_dir_argument(install_dir, windows=windows)
    command = f"{tool} {verb} {INSTALL_DIR_OPTION} {path}"
    if artifact_dir is not None:
        source = assert_install_dir_argument(artifact_dir, windows=windows)
        command = f"{command} {ARTIFACT_DIR_OPTION} {source}"
    return command


#: 允许执行的命令闭集：只由 `STEP_VERB` 生成，没有任何一处对外部输入求值。
FIXED_COMMANDS = tuple(sorted({f"{LINUX_TOOL} {verb}" for verb in STEP_VERB.values()}))

#: 同一张子命令表在 Windows 侧的闭集（工具路径不同，子命令完全一致）。
WINDOWS_COMMANDS = tuple(
    sorted({f"{WINDOWS_TOOL} {verb}" for verb in STEP_VERB.values()})
)

#: 子命令闭集（与工具路径无关）。**只有**这些逐字子命令可以被执行。
STEP_VERBS: frozenset[str] = frozenset(STEP_VERB.values())

#: 受管工具路径的覆盖变量：控制面与目标机把 `dfc-servicectl` 装在别处时用它换**路径**。
#: 子命令闭集不受影响 —— 覆盖改不了能执行哪些动作（`assert_fixed_command` 仍逐字校验）。
SERVICECTL_ENV = "DFC_SERVICECTL"

#: 把**当次操作所属节点 id** 带给执行侧的环境变量名（`dfc-servicectl` 用它把节点号写进
#: `ownership.json` 的归属记录，见 `servicectl._build_record`）。
#: 只出现在子进程 / 远端进程的环境里：不进命令字符串（闭集闸不认它）、不进事件与审计正文。
NODE_ID_ENV = "DFC_NODE_ID"

#: 人工恢复的原 operation 与鉴权发起者：控制面经环境注入执行侧；节点侧只在二者齐备时
#: 才认这是一次人工 recover（见 `target_env`）。名字与 `dfc.cli.servicectl` 的
#: `ENV_OPERATION_ID` / `ENV_ACTOR_ID` 一致。同样不进命令字符串与审计正文。
OPERATION_ID_ENV = "DFC_OPERATION_ID"
ACTOR_ID_ENV = "DFC_ACTOR_ID"

#: 归属提示文件名：`<安装目录>/node-id`（与 `dfc.cli.servicectl.NODE_ID_FILE_NAME` 一致）。
NODE_ID_FILE_NAME = "node-id"


def target_env(
    node_id: str | None, *, operation_id: str = "", actor_id: str = ""
) -> dict[str, str]:
    """固定动作要带给执行侧的环境变量（节点 id，以及人工恢复的原操作与发起者）。

    `operation_id` / `actor_id` 只在该步属于一次**已鉴权的人工 recover** 时才给：节点侧
    `dfc-servicectl start` 拿到二者才走「核验后仅一次建立新恢复代次」的门禁；缺一即按非人工
    处理（不清预算、不建代次）—— 宁可不动，也不让无身份的调用伪装成人工恢复。
    这里只传标识引用：不带口令、不进命令字符串、不进事件与审计正文。
    """
    env: dict[str, str] = {}
    text = (node_id or "").strip()
    if text:
        env[NODE_ID_ENV] = text
    operation = (operation_id or "").strip()
    if operation:
        env[OPERATION_ID_ENV] = operation
    actor = (actor_id or "").strip()
    if actor:
        env[ACTOR_ID_ENV] = actor
    return env


def operation_node_id(
    operation: Mapping[str, Any], node_row: Mapping[str, Any] | None = None
) -> str:
    """当次操作所属节点 id —— **只从库里取**（操作冻结的 node_id，其次节点行 id）。

    不从请求或调用方参数里取：这条值决定安装归属写谁，必须与操作行一致。
    """
    text = operation_service._text(operation.get("node_id"))
    if text:
        return text
    return operation_service._text((node_row or {}).get("id"))


def _ownership_node_id() -> str:
    """本机安装归属记录（`ownership.json`）里登记的节点 id；没有就返回空串。

    只读一处本机文件，不改任何东西：这是「没被显式告知身份」时的最后一条线索 ——
    装在这台机器上的实例自己记着当初是哪个节点装的。
    """
    try:
        from dfc.cli import servicectl  # 局部导入：stdlib-only，避免执行器启动期多一条依赖
    except Exception:  # pragma: no cover - 模块一定可导入，失败也不该拦住执行器
        return ""
    roots: list[Path] = []
    raw = (os.environ.get("DFC_SERVICECTL_ROOT") or "").strip()
    if raw:
        roots.append(Path(raw).expanduser().absolute())
    roots.append(servicectl.default_root())
    for root in roots:
        try:
            record = servicectl.load_ownership(root)
        except Exception:
            continue
        if not record:
            continue
        text = operation_service._text(record.get("node_id"))
        if text:
            return text
    return ""


def resolve_node_binding(config: ExecutorConfig) -> str:
    """这个执行器属于哪个节点：显式配置 > 环境变量 > 本机安装归属记录 > 空（不领）。

    领取是**按节点**做的（契约 :1838：固定 OS 执行器只执行已提交给本节点的操作）。
    拿不到身份就不领 —— 宁可停着，也不能替别的节点执行 install/uninstall。
    """
    explicit = (getattr(config, "node_id", None) or "").strip()
    if explicit:
        return explicit
    from_env = (os.environ.get(NODE_ID_ENV) or "").strip()
    if from_env:
        return from_env
    return _ownership_node_id()


def servicectl_payload() -> bytes:
    """要投送到目标机的 `dfc-servicectl` 本体（控制面这一份，带 shebang 便于直接执行）。

    直接取当前加载的模块文件：工具必须与控制面执行器同版本，比包内副本更可靠；该模块
    只依赖标准库，目标机上不需要先装 dfc 运行时（契约 :1767 要求源包自带生命周期入口）。
    """
    from dfc.cli import servicectl as servicectl_module  # 延迟导入：避免模块级循环依赖

    body = Path(str(servicectl_module.__file__)).read_bytes()
    # 目标机是 Linux：CRLF 会让 `#!/usr/bin/env python3` 的 shebang 行带 `\r`，
    # 内核解析解释器路径时直接失败（bad interpreter），所以统一换成 LF 再投。
    body = body.replace(b"\r\n", b"\n")
    if not body.startswith(b"#!"):
        body = b"#!/usr/bin/env python3\n" + body
    return body


def tool_path(install_dir: str, *, windows: bool = False) -> str:
    """安装目录里落位的那份受管工具：`<登记的绝对目录>/bin/dfc-servicectl[.exe]`。"""
    root = assert_install_dir_argument(install_dir, windows=windows)
    name = WINDOWS_TOOL_NAME if windows else TOOL_NAME
    return _join_path(root, "bin", name, windows=windows)


def node_id_file_path(install_dir: str, *, windows: bool = False) -> str:
    """安装目录里的归属提示文件：`<登记的绝对目录>/node-id`（非秘密，0644）。

    存在的理由：`asyncssh` 的 `env=` 能不能到目标进程取决于目标机 sshd 的 `AcceptEnv`
    （默认只有 `LANG LC_*`），`DFC_NODE_ID` 在多数发行版上会被静默丢弃。所以执行器用
    「投送一个非机密文件」这条已经存在、可取证的通路把节点归属交给受管工具，工具按
    env → 文件 → 既有安装记录的顺序取值。**这个文件只是归属提示，不参与任何授权**：
    领操作的节点过滤仍以控制面操作行上的 node_id 为准。
    """
    root = assert_install_dir_argument(install_dir, windows=windows)
    return _join_path(root, NODE_ID_FILE_NAME, windows=windows)


def node_id_file_bytes(node_id: str) -> bytes:
    """归属提示文件的内容：纯 node id + 单个换行（不允许其它东西混进来）。"""
    return (node_id.strip() + "\n").encode("utf-8")


def assert_node_id_text(node_id: str) -> str:
    """发布前自检：只接受单行 ASCII token，避免把路径/空白/命令拼进目标机文件。"""
    text = (node_id or "").strip()
    if not text or len(text) > 64 or any(ch.isspace() for ch in text):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"节点 id {node_id!r} 形态不合法（应为单行 token），不能投送归属提示文件",
            state="failed",
        )
    if any(ch in text for ch in "/\\:"):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"节点 id {node_id!r} 里含路径分隔符，不能投送归属提示文件",
            state="failed",
        )
    return text


def _deployed_tool_prefix(text: str) -> tuple[str, str] | None:
    """识别 `<安装目录>/bin/dfc-servicectl <子命令…>` 形态，返回 (工具, 子命令之后的部分)。

    目录部分只能是库里的登记值（调用方无从注入），并且在这里按 OS 形态再校验一次；
    工具名逐字固定，子命令仍是 `STEP_VERB` 的常量 —— 闭集不因此扩大。
    """
    suffixes = (("/bin/" + TOOL_NAME, False), ("\\bin\\" + WINDOWS_TOOL_NAME, True))
    for suffix, windows in suffixes:
        position = text.find(suffix + " ")
        if position <= 0:
            continue
        try:
            assert_install_dir_argument(text[:position], windows=windows)
        except ExecutorError:
            continue
        return text[: position + len(suffix)], text[position + len(suffix) + 1 :]
    return None


def resolve_tool(*, windows: bool = False, install_dir: str | None = None) -> str:
    """解析受管工具路径：`DFC_SERVICECTL` 显式覆盖 > 安装目录里落位的那份 > 产品默认路径。

    给了安装目录时工具就是 `<install_dir>/bin/dfc-servicectl`：这份是 `install` 自己
    投送上去的（`deposit_tool`），**净机上没有别的副本**，所以不能回落到默认路径。

    只换**路径**，不换子命令：调用方仍必须用 `STEP_VERB` 里的固定子命令，且
    `assert_fixed_command` 只认「固定工具 + 固定子命令」形态。
    """
    override = (os.environ.get(SERVICECTL_ENV) or "").strip()
    if override:
        return override
    if install_dir is not None:
        return tool_path(install_dir, windows=windows)
    return WINDOWS_TOOL if windows else LINUX_TOOL


#: 固定命令里允许出现的**唯一**选项：登记的安装目录（`dfc-servicectl --install-dir`）。
#: 这个值只来自操作冻结的 `install_dir` 或节点登记（`dfc_node.install_dir`），绝不来自
#: 请求体 —— 受理接口根本不接受调用方传路径（契约 :1688）。
INSTALL_DIR_OPTION = "--install-dir"

#: 制品目录选项：`artifact verify` / `install` 从目标机上的中转目录取源包与制品（契约 :1773）。
ARTIFACT_DIR_OPTION = "--artifact-dir"

#: 目标机上的投送中转目录（安装目录下的隐藏子目录）：源包与 NATS 制品先落到这里，
#: 再由固定动作从它安装。放在安装目录里面，归属清楚 —— 删安装目录就一起删掉。
STAGING_DIR_NAME = ".incoming"

#: 中转目录里存源包**原包**的子目录名，与 `bootstrap` 的 `deploy/node-source/<os>-<arch>`
#: 布局同名，方便对照（契约 §9.6 的 `source_bundle.artifact` 只是文件名）。
SOURCE_BUNDLE_DIR = "node-source"

#: 需要从**已校验的原包**里摊平到中转目录根的两个启动器：目标机的
#: `servicectl install` 从 `<中转目录>` 取它们落成 `<root>/bin/dfc-worker` 等入口
#: （契约 :1767 要求源包包含 `dfc_worker.py`、`dfc_report.py` 与生命周期入口）。
BUNDLE_MEMBER_FILES: tuple[str, ...] = ("dfc_worker.py", "dfc_report.py")

#: Linux 侧安装目录的形态：绝对、逐段只含 `A-Za-z0-9._+-`。这条命令字符串要过远端
#: shell，所以空白与任何 shell 元字符都不允许出现。
_LINUX_DIR_RE = re.compile(r"^/(?:[A-Za-z0-9._+-]+/)*[A-Za-z0-9._+-]+$")

#: Windows 侧安装目录的形态：盘符 + 段。允许空格（`C:\Program Files\DFC\node` 必须
#: 能过），但引号、`;`、`&`、`|`、`$`、反引号与换行一律不允许。
_WINDOWS_DIR_RE = re.compile(
    r"^[A-Za-z]:[\\/](?:[A-Za-z0-9 ._+-]+[\\/])*[A-Za-z0-9 ._+-]+$"
)


def _looks_windows_path(path: Any) -> bool:
    """按盘符判断这是不是 Windows 形态（选校验规则用，不用于比较路径相等）。"""
    return bool(re.match(r"^[A-Za-z]:[\\/]", str(path or "").strip()))


def assert_install_dir_argument(path: Any, *, windows: bool) -> str:
    """安装目录进固定命令前的形态校验。

    与 `preflight_command` 同一口径：绝对路径、逐段合法、没有 `.` / `..`、没有引号 /
    换行 / NUL / shell 元字符。不满足就拒绝拼命令（fail closed）。
    """
    text = str(path or "").strip()
    if not text:
        raise ExecutorError(
            "node.install_dir_invalid",
            "这条操作没有可用的安装目录，执行器不会落到工具的默认根去动别人的目录",
            state="failed",
        )
    pattern = _WINDOWS_DIR_RE if windows else _LINUX_DIR_RE
    segments = [part for part in text.replace("\\", "/").split("/") if part]
    if not pattern.match(text) or any(part in (".", "..") for part in segments):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"登记的安装目录不是目标机上的规范绝对路径（{text!r}），"
            "执行器拒绝把它拼进固定命令",
            state="failed",
        )
    return text


def _execution_install_dir(
    operation: dict[str, Any], node_row: dict[str, Any] | None, *, windows: bool
) -> str:
    """执行用的安装目录：操作冻结值优先，其次节点登记值；两者都没有就不执行。

    来源只能是库里的登记值：请求体里的路径在受理时就被拒绝（契约 :1688），执行器
    也不接受调用方再传一遍 —— 否则一次「维护」就能把动作指向别人的目录。
    """
    row = node_row or {}
    for source in (operation.get("install_dir"), row.get("install_dir")):
        text = operation_service._text(source)
        if text:
            return assert_install_dir_argument(text, windows=windows)
    raise ExecutorError(
        "node.install_dir_invalid",
        "这条操作没有可用的安装目录（操作行没冻结、节点也没登记），执行器不做任何动作",
        state="failed",
    )


class _FixedCommandShapeError(Exception):
    """「固定动作」形状不合法（内部信号，由调用方翻译成各自的 os.command_rejected 文案）。"""


def _fixed_command_candidates(text: str) -> list[tuple[str, str]]:
    """可能的 (工具前缀, 去前缀后的子命令) —— 闸门与执行层共用同一份候选表。"""
    candidates: list[tuple[str, str]] = []
    for tool in {resolve_tool(), resolve_tool(windows=True)}:
        if text.startswith(tool + " "):
            candidates.append((tool, text[len(tool) + 1 :]))
    # 安装目录里落位的那份工具（`install` 自己投送）：`<登记目录>/bin/dfc-servicectl`。
    deployed = _deployed_tool_prefix(text)
    if deployed is not None:
        candidates.append(deployed)
    return candidates


def _split_fixed_tokens(tail: str) -> list[str] | None:
    """把动词之后的 `--选项 值 ...` 切成 token：选项在前、值在后。

    值里可能有空格（`C:\\Program Files\\DFC\\node`），所以不能按空格切词：逐个吃掉选项
    前缀，值取到下一个选项前缀为止，整段作为**一个** token。切不出来（某处不是选项、
    或选项后面没有值的位置）返回 None。
    """
    options = (INSTALL_DIR_OPTION, ARTIFACT_DIR_OPTION)
    tokens: list[str] = []
    remaining = tail.strip()
    while remaining:
        option = next((name for name in options if remaining.startswith(name + " ")), None)
        if option is None:
            return None
        remainder = remaining[len(option) + 1 :]
        cut = len(remainder)
        for name in options:
            position = remainder.find(f" {name} ")
            if position != -1:
                cut = min(cut, position)
        tokens.extend([option, remainder[:cut].strip()])
        remaining = remainder[cut:].strip()
    return tokens


def _parse_fixed_command(
    command: list[str], *, platform: str = "any"
) -> tuple[str, dict[str, str], str]:
    """把「固定动作」命令（token 列表）解析成 `(动词, {选项: 值}, 工具前缀)`。

    这是唯一一处判据：`assert_fixed_command`（闸门）与 `_winrm_invocation`（WinRM 侧拆
    参数）都调它，所以「闸门放过什么形态、执行层就拆什么形态」不会再次分叉。

    选项值 = 选项之后的**下一个 token**；缺值、空值或以 `-` 开头的值按形状不合法拒绝
    （含空格的目录靠「它本来就是整段一个 token」来保证，这里不做引号解析）。
    """
    if not command:
        raise _FixedCommandShapeError("命令为空")
    tool = command[0]
    tokens = list(command[1:])
    for verb in sorted(STEP_VERBS, key=lambda item: -len(item.split(" "))):
        parts = verb.split(" ")
        if tokens[: len(parts)] != parts:
            continue
        options: dict[str, str] = {}
        remaining = tokens[len(parts) :]
        while remaining:
            name = remaining[0]
            if name not in (INSTALL_DIR_OPTION, ARTIFACT_DIR_OPTION):
                raise _FixedCommandShapeError(f"不接受选项 {name!r}")
            if len(remaining) < 2:
                raise _FixedCommandShapeError(f"{name} 没有值")
            value = remaining[1]
            if not value.strip() or value.startswith("-"):
                raise _FixedCommandShapeError(f"{name} 的值不是路径")
            windows = _looks_windows_path(value) if platform == "any" else platform == "windows"
            try:
                assert_install_dir_argument(value, windows=windows)
            except ExecutorError as exc:
                raise _FixedCommandShapeError(str(exc)) from exc
            options[name] = value
            remaining = remaining[2:]
        return verb, options, tool
    raise _FixedCommandShapeError(f"不是固定动作：{tool!r} + {tokens!r}")


def _fixed_command_shape(
    text: str, *, platform: str = "any"
) -> tuple[str, dict[str, str], str]:
    """`text` → `(动词, {选项: 值}, 工具前缀)`；不是固定动作就抛 `_FixedCommandShapeError`。"""
    for tool, rest in _fixed_command_candidates(text):
        for verb in sorted(STEP_VERBS, key=lambda item: -len(item.split(" "))):
            if rest == verb:
                tokens = verb.split(" ")
            elif rest.startswith(verb + " "):
                tail = _split_fixed_tokens(rest[len(verb) :])
                if tail is None:
                    continue
                tokens = [*verb.split(" "), *tail]
            else:
                continue
            try:
                return _parse_fixed_command([tool, *tokens], platform=platform)
            except _FixedCommandShapeError:
                continue
    raise _FixedCommandShapeError(f"执行器只执行固定动作（收到 {text!r}）")


def assert_fixed_command(command: str) -> str:
    """固定动作闭集校验（合同 6）：拒绝任意命令/脚本/参数/路径/环境变量。

    这是「只允许固定动作」的最后一道闸：`run_ssh` / `run_winrm` 都先过这里，所以
    即便将来有人在别处拼了一条命令，也进不到目标。参数一律来自 `STEP_VERB`，
    不接受 shell 元字符、额外 argv、URL、路径或 env（ssh 侧只有一条固定命令字符串，
    WinRM 侧只有固定 `arguments`）。

    `DFC_SERVICECTL` 覆盖只影响**工具路径**：覆盖后仍要求「解析出的工具 + 逐字来自
    `STEP_VERB` 的子命令」这一形态，子命令闭集不因此扩大。

    唯一允许的参数是 `--install-dir <登记的绝对路径>`：参数只有一个，值只能来自库里的
    登记值（操作冻结 / `dfc_node.install_dir`），形态在这里按 OS 硬校验，闭集不因此扩大。
    """
    text = command.strip() if isinstance(command, str) else ""
    if text in FIXED_COMMANDS or text in WINDOWS_COMMANDS:
        return text
    try:
        _fixed_command_shape(text)
    except _FixedCommandShapeError:
        raise ExecutorError(
            "os.command_rejected",
            f"执行器只执行固定动作（收到 {text!r}）；不接受任意命令、参数、路径或环境变量",
        ) from None
    return text


#: 本机地址的固定别名（回环 + 通配）。主机名与网卡地址另行比对。
_LOCAL_ALIASES: frozenset[str] = frozenset(
    {"127.0.0.1", "::1", "0:0:0:0:0:0:0:1", "localhost", "localhost.localdomain", "::"}
)


def _local_addresses() -> set[str]:
    """本机所有可判定的地址：主机名、回环、以及本机网卡地址（只用于「是不是本机」）。"""
    addresses = set(_LOCAL_ALIASES)
    # Windows 上没有 os.uname（只有 POSIX 有），取不到就跳过，绝不因此抛错。
    uname = getattr(os, "uname", None)
    if uname is not None:
        with contextlib.suppress(OSError, UnicodeError, AttributeError):
            addresses.add(str(uname().nodename or "").strip().lower())
    with contextlib.suppress(OSError, UnicodeError, AttributeError):
        hostname = socket.gethostname()
        addresses.add(str(hostname or "").strip().lower())
        for info in socket.getaddrinfo(hostname, None):
            addresses.add(str(info[4][0] or "").strip().lower())
    return {item for item in addresses if item}


def is_local_target(address: str) -> bool:
    """目标地址是否就是**控制面本机**（架构 §7.3.1 第 1 条 / 契约 §9.13.1）。

    本机安装不传制品：制品就在本机安装目录里，既不建 SSH 连接，也不做 SCP/SFTP
    传送，更不需要 `known_hosts`。远程目标仍走原有的受管通道。
    """
    text = (address or "").strip().lower()
    if not text:
        return False
    if text.startswith("[") and text.endswith("]"):  # [::1]
        text = text[1:-1]
    return text in _local_addresses()


def validate_progress(
    *, kind: str, step_id: str, component: str, action: str, result: str
) -> None:
    """进度事件的 component/action/result 白名单校验（合同 10）。

    只认「该 kind 固定步骤 + 该步骤允许的组件与动作 + 四种状态」，任何自由文本都不放行。
    """
    steps = operation_steps(kind)
    if step_id not in steps:
        raise ExecutorError(
            "os.progress_rejected",
            f"{kind} 的固定步骤里没有 {step_id!r}（允许：{'/'.join(steps)}）",
        )
    allowed_components = STEP_COMPONENTS.get(step_id, ())
    if component not in allowed_components:
        raise ExecutorError(
            "os.progress_rejected",
            f"步骤 {step_id} 的组件只能是 {'/'.join(allowed_components)}（收到 {component!r}）",
        )
    allowed_actions = STEP_ACTIONS.get(step_id, ())
    if action not in allowed_actions:
        raise ExecutorError(
            "os.progress_rejected",
            f"步骤 {step_id} 的动作只能是 {'/'.join(allowed_actions)}（收到 {action!r}）",
        )
    if result not in PROGRESS_RESULTS:
        raise ExecutorError(
            "os.progress_rejected",
            f"进度状态只能是 {'/'.join(PROGRESS_RESULTS)}（收到 {result!r}）",
        )


def target_of(host_identity: dict[str, Any] | None) -> dict[str, Any]:
    """从冻结的 host identity 取连接目标；身份未验证 → fail-closed。

    冻结时 `verified` 为 False（os 未登记 / ip 缺失）说明「连到哪台机器、怎么连」都不确定，
    这里绝不猜：直接拒绝执行（架构 :1476「目标身份未验证…暂停破坏性动作」）。
    """
    if not isinstance(host_identity, dict):
        raise ExecutorError(
            "os.host_identity_missing",
            "这条操作没有冻结目标 host identity（迁移 0038 之前登记的），不能连接目标",
        )
    connection = host_identity.get("connection")
    if not isinstance(connection, dict):
        connection = {}
    transport = (connection.get("transport") or "").strip().lower()
    address = (connection.get("address") or host_identity.get("ip") or "").strip()
    port = connection.get("port")
    try:
        port = int(port) if port is not None else None
    except (TypeError, ValueError):
        port = None
    if not address or transport not in ("ssh", "winrm") or not port:
        raise ExecutorError(
            "os.target_unverified",
            "目标 host identity 不完整（缺 ip / os 未登记 / 无固定连接方式），不连接目标",
        )
    return {
        "address": address,
        "os": (host_identity.get("os") or "").strip().lower(),
        "arch": (host_identity.get("arch") or "").strip().lower(),
        "transport": transport,
        "port": port,
    }


def build_winrm_endpoint(target: dict[str, Any]) -> dict[str, Any]:
    """Windows 固定动作的 WinRM 端点：只 HTTPS 5986，校验证书链与主机名。"""
    if (target.get("transport") or "") != "winrm":
        raise ExecutorError("os.transport_rejected", "Windows 目标只允许 WinRM over HTTPS")
    address = (target.get("address") or "").strip()
    if not address:
        raise ExecutorError("os.target_unverified", "目标地址为空，不连接目标")
    endpoint = {
        "url": f"https://{address}:{WINRM_PORT}/wsman",
        "scheme": "https",
        "port": WINRM_PORT,
        "host": address,
        "server_cert_validation": "validate",
        "verify_hostname": True,
        "basic_allowed": False,
    }
    assert_secure_endpoint(endpoint)
    return endpoint


def assert_secure_endpoint(endpoint: dict[str, Any]) -> None:
    """WinRM 端点的硬门槛（合同 7）：http / 关证书校验 / 允许 Basic 全拒绝。"""
    scheme = (endpoint.get("scheme") or "").strip().lower()
    if scheme != "https":
        raise ExecutorError(
            "os.transport_rejected", "WinRM 必须走 HTTPS（禁止 Basic over HTTP）"
        )
    if endpoint.get("basic_allowed"):
        raise ExecutorError("os.transport_rejected", "不允许 Basic 认证")
    if (endpoint.get("server_cert_validation") or "").strip().lower() != "validate":
        raise ExecutorError("os.transport_rejected", "必须校验证书链")
    if not endpoint.get("verify_hostname"):
        raise ExecutorError("os.transport_rejected", "必须校验证书主机名")


def recheck_credential_revision(operation: dict[str, Any], node_row: dict[str, Any]) -> None:
    """执行前重核凭据修订：**没有冻结基线也拒绝执行**（D-172），不是放行。

    基线来自操作行的 `credential_revision` 列（迁移 0058 恢复，允许为空）。为空的行是
    0052 删列到 0058 之间受理的历史操作。裁定（`docs/impl/文档与实现差异.md:21`、
    `:103-108`）是**服务层 fail closed**：没有基线就无法确认这次执行用的是哪一版凭据，
    与「修订已变」同等处理 —— 不连接目标，操作记 `failed`（比 `unknown` 更贴合
    「拒绝执行」），调用方只能取消后重新受理。

    选码：不新增未注册码，复用「冻结的凭据事实无法确认」的
    `os.credential_revision_changed`，但消息写明真正原因是「没有冻结基线」。

    「有没有基线」只问 `operation_service.has_credential_baseline`，与读值函数同源，
    避免出现「读成 0 却又跳过比较」的双口径。
    """
    if not operation_service.has_credential_baseline(operation):
        raise ExecutorError(
            "os.credential_revision_changed",
            "这条操作没有冻结凭据基线（受理于 0058 之前），无法确认它用的是哪一版凭据；"
            "不连接目标，请取消该操作并重新受理",
        )
    frozen = operation_service.operation_credential_revision(operation)
    current = operation_service.node_credential_revision(node_row)
    if frozen != current:
        raise ExecutorError(
            "os.credential_revision_changed",
            f"凭据修订在受理后发生变化（冻结 {frozen}，当前 {current}）；不连接目标，请重新受理",
        )


def recheck_host_identity(operation: dict[str, Any], node_row: dict[str, Any]) -> None:
    """执行前重核目标身份（合同 5）：ip / os / arch / 连接方式任一变化都不连。"""
    frozen = operation_service.frozen_host_identity(operation)
    if frozen is None:
        raise ExecutorError(
            "os.host_identity_missing",
            "这条操作没有冻结目标 host identity，执行前无法核对，不连接目标",
        )
    current = operation_service.build_host_identity(node_row)
    if operation_service.host_identity_core(frozen) != operation_service.host_identity_core(current):
        raise ExecutorError(
            "os.host_identity_changed",
            "目标 host identity 在受理后发生变化（ip/os/arch 或连接方式）；不连接目标，请重新受理",
        )


def recheck_frozen(operation: dict[str, Any], node_row: dict[str, Any]) -> None:
    """节点锁下的整体重核：先凭据修订，再目标身份。"""
    if not node_row:
        raise ExecutorError("os.node_missing", "节点行不存在或已删除，不连接目标")
    recheck_credential_revision(operation, node_row)
    recheck_host_identity(operation, node_row)


def serial_conflict(
    operation: dict[str, Any], active_rows: Sequence[dict[str, Any]]
) -> ExecutorError | None:
    """单节点串行判定（合同 4）：同节点还有别的未结/unknown OS 操作就不执行。

    数据库侧有 `uq_node_active_operation` 兜底，这里再判一次是为了「拿到手也绝不并发
    连同一台机器」——锁在提交时释放，执行本身在锁外跑。
    """
    node_id = operation_service._text(operation.get("node_id"))
    operation_id = operation_service._text(operation.get("id"))
    for row in active_rows:
        if operation_service._text(row.get("id")) == operation_id:
            continue
        if operation_service._text(row.get("node_id")) != node_id:
            continue
        if operation_service._text(row.get("kind")) not in OS_KINDS:
            continue
        if operation_service._text(row.get("state")) not in ACTIVE_STATES:
            continue
        return ExecutorError(
            "os.operation_in_progress",
            f"节点 {node_id} 已有未结操作 {operation_service._text(row.get('id'))}"
            f"（{operation_service._text(row.get('kind'))}"
            f"/{operation_service._text(row.get('state'))}），不并发执行",
        )
    return None


def classify_outcome(returncode: int | None, timed_out: bool) -> str:
    """退出码 → 进度状态。**超时归 `unknown`**（副作用不明，不重试）。"""
    if timed_out:
        return "unknown"
    if returncode == 0:
        return "succeeded"
    return "failed"


def terminal_state(results: Sequence[StepOutcome]) -> str:
    """整条操作终态：有 `unknown` 就是 `unknown`（不猜成功也不猜失败）。"""
    statuses = [item.status for item in results]
    if "unknown" in statuses:
        return "unknown"
    if "failed" in statuses:
        return "failed"
    return "succeeded"


def may_retry(*, state: str, reconciled: bool = False) -> bool:
    """`unknown` 一律不盲重试（合同 8）：只有对账过（`reconciled=True`）才另起操作。"""
    if state == "unknown":
        return bool(reconciled)
    return True


def load_credentials(
    node_row: dict[str, Any], *, keyring: Any = None
) -> tuple[str, str]:
    """解出 `(username, password)`，明文只活在内存里。

    凭据在节点登记 / 改密时按节点密钥加密成 `os_username_cipher` / `os_password_cipher`
    两列（架构 :1459-1463「维护时在内存里解开」）。这里只把密文交给
    `credentials.decrypt_pair(node_id=..., username_cipher=..., password_cipher=...)`，
    拿到明文后**立刻交给适配器**：不写文件、不进命令行、不进环境变量、不进日志 /
    审计 / 回执。

    任何解不开的情况（缺列、空值、缺钥、未知密钥版本、认证失败）都 fail-closed：
    `state="unknown"`，不盲重试、不明文回退 —— 结果不明就保持 unknown 交人工对账（合同 8）。
    """
    node_id = operation_service._text(node_row.get("id"))
    username_cipher = node_row.get("os_username_cipher")
    password_cipher = node_row.get("os_password_cipher")
    if not username_cipher or not password_cipher:
        raise ExecutorError(
            "os.credential_missing",
            f"节点 {node_id} 没有登记 OS 凭据，不能连接目标（保持 unknown，等人工核对）",
            state="unknown",
        )
    try:
        username, password = credential_service.decrypt_pair(
            node_id=node_id,
            username_cipher=username_cipher,
            password_cipher=password_cipher,
            keyring=keyring,
        )
    except Exception as exc:  # 缺钥 / 未知密钥版本 / 认证失败：一律 fail closed
        raise ExecutorError(
            "os.credential_unusable",
            f"节点 {node_id} 的 OS 凭据解不开（{type(exc).__name__}），不连接目标",
            state="unknown",
        ) from None
    username = str(username or "").strip()
    password = str(password or "")
    if not username or not password:
        raise ExecutorError(
            "os.credential_unusable",
            f"节点 {node_id} 的 OS 凭据缺账号或口令，不连接目标",
            state="unknown",
        )
    return username, password


# --------------------------------------------------------------------------- #
# 远程执行：两个单点（单测 monkeypatch 这两个函数，不真连）
# --------------------------------------------------------------------------- #


def require_known_hosts(known_hosts: str | None) -> str:
    """host key 校验材料的唯一闸门：没配或文件不在都先拒绝，不做存量探测。

    所有会建 SSH 连接的地方（`run_ssh`、`deposit_tool`）都必须先过这里 —— 否则
    「文件不在」只有 asyncssh 建连时才暴露，那时已经算「尝试连接过」了。
    """
    if not known_hosts:
        raise ExecutorError(
            "os.known_hosts_missing",
            "控制面没有配置 known_hosts，无法校验目标 host key（不接受首次连接自动信任）",
        )
    if not os.path.isfile(known_hosts):
        raise ExecutorError(
            "os.known_hosts_missing",
            "控制面配置的 known_hosts 文件不存在，无法校验目标 host key（不接受首次连接自动信任）",
        )
    return known_hosts


async def run_ssh(
    *,
    address: str,
    known_hosts: str | None,
    username: str,
    password: str,
    command: str,
    port: int = 22,
    timeout: float = SSH_TIMEOUT,
    preflight: bool = False,
    probe: bool = False,
    env: Mapping[str, str] | None = None,
) -> CommandOutcome:
    """经 asyncssh 直连执行一条固定命令（口令只在内存里，作为连接参数）。

    host key 只认预置 `known_hosts`：asyncssh 找不到对应条目就 `HostKeyNotVerifiable`，
    没有 `StrictHostKeyChecking=no` / `accept-new` 这类开关；认证只允许口令
    （`client_keys=[]`、`agent_path=None`），不去读 `~/.ssh` 下的私钥或 agent。
    口令只出现在本次 `connect(password=...)` 调用里 —— 不落文件、不进 argv、
    不进环境变量、不进日志与事件；连接或认证失败一律 fail closed 成
    `os.transport_failed` + `state="unknown"`（副作用不明，不盲重试）。

    `env` 只用于把**非秘密**的执行上下文（目前仅当次操作所属节点 id）带给目标机进程
    （`conn.run(..., env=...)`），它不进命令字符串，因此不受闭集闸约束；口令永远不走这里。

    `preflight=True` 只跑一条闭集的重核命令（在目标机上解析真实路径），见
    `preflight_command`；这条命令只读，不接受任何外部拼接的参数。
    """
    if probe:
        command = assert_probe_command(command)
    elif preflight:
        command = assert_preflight_command(command)
    else:
        command = assert_fixed_command(command)
    require_known_hosts(known_hosts)
    if not address:
        raise ExecutorError("os.target_unverified", "目标地址为空，不连接目标")
    try:  # 依赖按需引入：控制面没装 asyncssh 时不该整机起不来
        import asyncssh  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            "控制面没有安装 asyncssh，无法直连 Linux 目标执行固定动作",
        ) from exc

    async def _call() -> CommandOutcome:
        async with asyncssh.connect(
            address,
            port=int(port),
            username=username or None,
            password=password,
            known_hosts=known_hosts,
            client_keys=[],
            agent_path=None,
            preferred_auth=("password", "keyboard-interactive"),
            connect_timeout=SSH_CONNECT_TIMEOUT,
            keepalive_interval=SSH_KEEPALIVE_INTERVAL,
            keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
        ) as conn:
            # env 为空就一个关键字都不传：接缝上的替身（测试、未来的兼容实现）签名
            # 只认 (command, check=...) 时也不会因为多一个 None 参数炸掉。
            extra = {"env": dict(env)} if env else {}
            result = await conn.run(command, check=False, **extra)
            return CommandOutcome(
                result.exit_status if result.exit_status is not None else -1,
                result.stdout or "",
                result.stderr or "",
            )

    try:
        return await asyncio.wait_for(_call(), timeout=timeout)
    except asyncio.TimeoutError:
        return CommandOutcome(None, "", "", timed_out=True)
    except ExecutorError:
        raise
    except asyncssh.Error as exc:
        # host key 不符、认证失败、连接中断都算「没连上」：副作用不明 → unknown。
        raise ExecutorError(
            "os.transport_failed",
            f"SSH 连接或认证失败（{type(exc).__name__}）；这条操作没有可靠结果",
            state="unknown",
        ) from exc
    except OSError as exc:
        raise ExecutorError(
            "os.transport_failed",
            f"SSH 传输失败（{type(exc).__name__}）；这条操作没有可靠结果",
            state="unknown",
        ) from exc


async def run_winrm(
    *,
    endpoint: dict[str, Any],
    username: str,
    password: str,
    command: str,
    timeout: float = WINRM_TIMEOUT,
    preflight: bool = False,
    env: Mapping[str, str] | None = None,
) -> CommandOutcome:
    """经 WinRM over HTTPS 执行一条固定命令（证书链与主机名都校验）。

    `preflight=True` 只跑一条闭集的重核命令（`powershell` 解析真实路径）。

    `env` 只带**非秘密**的执行上下文（目前仅当次操作所属节点 id），经
    `open_shell(env_vars=...)` 交给目标机进程；命令字符串本身不变，口令不走这里。
    """
    if preflight:
        command = assert_preflight_command(command)
    else:
        command = assert_fixed_command(command)
    assert_secure_endpoint(endpoint)
    try:  # 依赖按需引入：控制面没装 pywinrm 时不该整机起不来
        from winrm.protocol import Protocol  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            "控制面没有安装 pywinrm，无法用 WinRM over HTTPS 执行固定动作"
            "（拒绝降级为 HTTP 或 Basic）",
        ) from exc

    def _call() -> CommandOutcome:
        # `winrm`（pywinrm）没有单独的「口令认证」类：口令认证就是把这组登记的
        # 账号口令作为 Protocol 参数传进去（NTLM），不经过文件 / argv / 环境变量。
        protocol = Protocol(
            endpoint=endpoint["url"],
            transport="ntlm",
            username=username,
            password=password,
            server_cert_validation="validate",
            operation_timeout_sec=max(int(timeout) - 10, 10),
            read_timeout_sec=int(timeout),
        )
        shell_kwargs = {"env_vars": dict(env)} if env else {}
        shell_id = protocol.open_shell(**shell_kwargs)
        command_id: str | None = None
        try:
            # 程序与参数都来自闭集：固定动作跑 servicectl，重核只跑一条 powershell
            # 解析真实路径；没有任何外部字符串拼进来。
            program, arguments = _winrm_invocation(command)
            command_id = protocol.run_command(shell_id, program, arguments)
            stdout, stderr, status = protocol.get_command_output(shell_id, command_id)
        finally:
            if command_id:
                with contextlib.suppress(Exception):
                    protocol.cleanup_command(shell_id, command_id)
            with contextlib.suppress(Exception):
                protocol.close_shell(shell_id)
        return CommandOutcome(
            int(status),
            stdout.decode("utf-8", errors="replace") if stdout else "",
            stderr.decode("utf-8", errors="replace") if stderr else "",
        )

    try:
        return await asyncio.wait_for(asyncio.to_thread(_call), timeout=timeout + 10)
    except asyncio.TimeoutError:
        return CommandOutcome(None, "", "", timed_out=True)
    except ExecutorError:
        raise
    except Exception as exc:  # 连接/认证/证书校验失败都算「没连上」
        raise ExecutorError(
            "os.transport_failed",
            f"WinRM over HTTPS 执行失败（{type(exc).__name__}）；这条操作没有可靠结果",
            state="unknown",
        ) from exc


async def run_local(
    *,
    argv: Sequence[str],
    timeout: float = SSH_TIMEOUT,
    probe: bool = False,
    env: Mapping[str, str] | None = None,
) -> CommandOutcome:
    """在**本机**直接执行一条固定动作（不经 ssh / WinRM，也不传制品）。

    架构 §7.3.1 第 1 条：目标就是控制面本机时没有「远程登录」这一步 —— 制品本来就
    在本机安装目录里，所以既不建 SSH 连接，也不做 SCP/SFTP 传送，更不需要
    `known_hosts`；WinRM 同理。argv 只能来自 `local_argv`（工具路径 + 逐字子命令），
    这里再用 `assert_fixed_command` 过一遍闭集闸。

    `env` 是在继承宿主环境之上追加的**非秘密**执行上下文（目前仅当次操作所属节点 id）：
    合并成 `{**os.environ, **env}` 传给子进程，命令字符串不变，口令不走这里。
    """
    tool, *arguments = argv
    command = " ".join((tool, *arguments))
    if probe:
        assert_probe_command(command)
    else:
        assert_fixed_command(command)
    child_env = {**os.environ, **env} if env else None
    # §5.3-14：先备好作业树（Windows Job Object / Linux cgroup v2），建不起来就拒绝
    # 启动这条执行 —— 不降级、不「先跑起来再尽力挂」。
    try:
        binding = executor_isolation.prepare()
    except executor_isolation.IsolationUnproven as exc:
        raise ExecutorError(
            "os.isolation_unproven",
            f"无法建立执行隔离（{exc}）：按 §5.3-14 拒绝启动这条执行",
        ) from exc
    try:
        process = await asyncio.create_subprocess_exec(
            tool,
            *arguments,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=child_env,
            creationflags=binding.creationflags,
            preexec_fn=binding.preexec_fn,
        )
    except NotImplementedError:
        # Windows 上只有 Proactor 事件循环能建子进程；Selector（默认、也是不少测试框架
        # 用的那个）会在这里抛 NotImplementedError —— 上一次真机 install 就是这样一路
        # 抛到 node_agent 的 `except Exception`，操作永远停在 running。库不替宿主决定
        # 进程级事件循环策略，所以这里改用线程跑同步 subprocess，超时语义仍由 wait_for 保证。
        return await _run_local_blocking(
            tool,
            tuple(arguments),
            timeout=timeout,
            command=command,
            env=child_env,
            binding=binding,
        )
    except (OSError, ValueError) as exc:
        binding.abort()
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面无法在本机启动维护工具（{type(exc).__name__}），这条操作没有开始执行",
        ) from exc
    # 执行前绑定：Windows 子进程以 CREATE_SUSPENDED 起、挂进 job 后才 resume；
    # Linux 由 preexec_fn 在 exec 前写 cgroup.procs。挂不进去就别让它跑。
    try:
        tree = binding.attach(process.pid)
    except executor_isolation.IsolationUnproven as exc:
        with contextlib.suppress(Exception):
            process.kill()
        with contextlib.suppress(Exception):
            await process.wait()
        raise ExecutorError(
            "os.isolation_unproven",
            f"无法把子进程绑进作业树（{exc}）：这条执行没有开始，拒绝继续",
        ) from exc
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        # 回收整棵树（不是单 PID）：留下子孙就等于没停下来。
        with contextlib.suppress(executor_isolation.IsolationUnproven):
            tree.kill_tree()
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        with contextlib.suppress(Exception):
            await process.wait()
        return CommandOutcome(None, "", "", timed_out=True)
    finally:
        tree.close()
    return CommandOutcome(
        process.returncode,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


async def _run_local_blocking(
    tool: str,
    arguments: Sequence[str],
    *,
    timeout: float,
    command: str,
    env: Mapping[str, str] | None = None,
    binding: "executor_isolation.IsolationBinding | None" = None,
) -> CommandOutcome:
    """Selector 事件循环上的本机执行兜底：同步 `subprocess.Popen` 丢进线程。

    与 `create_subprocess_exec` 那条路径语义一致：同一条作业树、同样「执行前绑定」，
    超时同样**整树回收**（§5.3-14）。唯一差别是这里的回收发生在工作线程里，所以外层
    `wait_for` 给了 `RECLAIM_TIMEOUT` 的宽限；宽限期都没收完时日志明说「可能仍在运行」，
    不假装已经停掉。
    """

    tree_binding = binding or executor_isolation.prepare()

    def _call() -> tuple[Any, bytes, bytes, bool, list[int]]:
        process = subprocess.Popen(  # noqa: S603 - 固定工具 + 逐字子命令，已过闭集闸
            [tool, *arguments],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            creationflags=tree_binding.creationflags,
            preexec_fn=tree_binding.preexec_fn,
        )
        try:
            tree = tree_binding.attach(process.pid)
        except executor_isolation.IsolationUnproven:
            with contextlib.suppress(Exception):
                process.kill()
            with contextlib.suppress(Exception):
                process.communicate()
            raise
        try:
            try:
                stdout, stderr = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                reclaimed = tree.kill_tree()
                stdout, stderr = process.communicate()
                return None, stdout, stderr, True, reclaimed
            return process.returncode, stdout, stderr, False, []
        finally:
            tree.close()

    try:
        returncode, stdout, stderr, timed_out, reclaimed = await asyncio.wait_for(
            asyncio.to_thread(_call),
            timeout=timeout + executor_isolation.RECLAIM_TIMEOUT + 5.0,
        )
    except asyncio.TimeoutError:
        log.warning(
            "本机固定动作超时（%s 秒，Selector 兜底路径）：整树回收未在宽限期内完成，"
            "子进程可能仍在运行；%s",
            timeout,
            command,
        )
        return CommandOutcome(None, "", "", timed_out=True)
    except executor_isolation.IsolationUnproven as exc:
        raise ExecutorError(
            "os.isolation_unproven",
            f"无法把子进程绑进作业树（{exc}）：这条执行没有开始，拒绝继续",
        ) from exc
    except (OSError, ValueError) as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面无法在本机启动维护工具（{type(exc).__name__}），这条操作没有开始执行",
        ) from exc
    if timed_out:
        log.warning(
            "本机固定动作超时（%s 秒，Selector 兜底路径）：已整树回收 %s；%s",
            timeout,
            reclaimed,
            command,
        )
        return CommandOutcome(None, "", "", timed_out=True)
    return CommandOutcome(
        returncode,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


# --------------------------------------------------------------------------- #
# 数据库侧：领取、重核、写事件、结账
# --------------------------------------------------------------------------- #


async def _one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


async def _exec(handle: Any, sql: str, params: Sequence[Any] = ()) -> int:
    if hasattr(handle, "fetch_one"):
        return int(await handle.execute(sql, params) or 0)
    cursor = await handle.execute(sql, params)
    return int(cursor.rowcount or 0)


#: 取一条待执行操作：行锁 + `FOR UPDATE SKIP LOCKED`（合同 5）。只取状态为
#: awaiting_report 的 OS 动作 —— 控制类（drain/resume）从不连接目标。
#: 必须带 `node_id`：执行器只领**本节点**的操作（契约 :1838），否则一个执行器会把
#: 全库待执行的操作都当成自己的，包括别的节点（真机链上实测会误领其它节点的 uninstall）。
CLAIM_SQL = (
    "SELECT id, node_id, kind, state, created_by, revision, created_at, components,"
    " expected_control_revision, install_dir, artifact_version, artifact_sha256"
    " FROM dfc_node_operation"
    " WHERE state = 'awaiting_report' AND kind = ANY(%s) AND node_id = %s"
    " ORDER BY created_at, id"
    " FOR UPDATE SKIP LOCKED"
    " LIMIT 1"
)

#: 执行前的节点锁：重核就在这把锁下做（合同 5）。
NODE_LOCK_SQL = "SELECT * FROM dfc_node WHERE id = %s FOR UPDATE"

#: 同节点的未结/unknown 操作（串行判定用）
ACTIVE_SQL = (
    "SELECT id, node_id, kind, state FROM dfc_node_operation"
    " WHERE node_id = %s AND kind = ANY(%s) AND state = ANY(%s) AND id <> %s"
)

EVENT_INSERT_SQL = (
    "INSERT INTO dfc_node_operation_event"
    " (operation_id, id, step_name, result, occurred_at, received_at, reported_by,"
    " recorded_by, component_version, safe_error_code, safe_error, component, action,"
    " started_at, finished_at, result_summary, event_seq, delayed, event_sha256)"
    " VALUES (%s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
    "  COALESCE((SELECT MAX(event_seq) FROM dfc_node_operation_event"
    "    WHERE operation_id = %s), 0) + 1, %s, %s)"
)


async def claim_next_operation(
    conn: Any, *, kinds: Sequence[str] = REMOTE_KINDS, node_id: str = ""
) -> dict[str, Any] | None:
    """在调用方事务里取一条**本节点**已提交的 OS 动作（拿不到返回 None）。

    默认取 `REMOTE_KINDS`（= `OS_KINDS`：install / stop / uninstall）：三类动作都由这个
    固定执行器按节点登记的入口执行（契约 :1700）；drain / resume 是控制动作，从不连目标。

    `node_id` 为空表示这个执行器没有节点归属：这时**一条都不领**并留一条可诊断日志，
    而不是退回「谁先拿到谁执行」—— 那样会替别的节点执行 install/uninstall。
    """
    text = (node_id or "").strip()
    if not text:
        log.warning(
            "维护执行器没有节点归属（ExecutorConfig.node_id、环境变量 %s、本机 ownership.json"
            " 都拿不到节点 id），不领取任何操作；请给执行器配置所属节点",
            NODE_ID_ENV,
        )
        return None
    return await _one(conn, CLAIM_SQL, (list(kinds), text))


async def _append_event(
    conn: Any,
    operation: dict[str, Any],
    *,
    step_id: str,
    component: str,
    action: str,
    status: str,
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
    summary: str | None = None,
    code: str | None = None,
    error: str | None = None,
    config: ExecutorConfig,
) -> None:
    """写一条进度事件，并推进操作行（首次事件把 awaiting_report→running）。"""
    validate_progress(
        kind=operation_service._text(operation.get("kind")),
        step_id=step_id,
        component=component,
        action=action,
        result=status,
    )
    operation_id = operation_service._text(operation.get("id"))
    event_id = str(uuid.uuid4())
    now = timeutil.utcnow()
    occurred = started_at or now
    finished = finished_at
    if finished is not None and finished < occurred:
        # 两次读时钟的先后不是「事件时间」：表上 `ck_node_operation_event_window`
        # 要求 finished_at >= started_at。调用方（如 `_fail_event`）的时间是在进入
        # 本函数之前取的，先取 finished、后取 now 就会差出几微秒，整条结果事件插入
        # 失败，CheckViolation 会把真正的失败码（如 os.credential_revision_changed）
        # 盖掉。这里夹到下限，宁可写成「同一时刻」，也不丢真因。
        finished = occurred
    await _exec(
        conn,
        EVENT_INSERT_SQL,
        (
            operation_id,
            event_id,
            step_id,
            status,
            occurred,
            now,
            operation_service._text(operation.get("created_by")) or None,
            config.component_version,
            code,
            error,
            component,
            action,
            occurred,
            finished,
            summary,
            # 0074 的三列追加在末尾：event_seq 由同语句派生，delayed 见下，摘要覆盖正文。
            operation_id,
            # 执行器的事件是「此刻观察到的事实」，不是补报：补报只发生在节点上报面。
            False,
            operation_service._event_digest(
                operation_id=operation_id,
                event_id=event_id,
                step_name=step_id,
                status=status,
                occurred_at=occurred,
                component=component,
                action=action,
                started_at=occurred,
                finished_at=finished,
                result_summary=summary,
                safe_error_code=code,
                safe_error_message=error,
            ),
        ),
    )
    await _exec(
        conn,
        "UPDATE dfc_node_operation SET"
        " state = CASE WHEN state = 'awaiting_report' THEN 'running' ELSE state END,"
        " started_at = COALESCE(started_at, %s),"
        " last_received_at = %s, revision = revision + 1"
        " WHERE id = %s",
        (occurred, now, operation_id),
    )


async def _append_overall_event(
    conn: Any,
    operation: dict[str, Any],
    *,
    status: str,
    summary: str | None = None,
    code: str | None = None,
    config: ExecutorConfig,
) -> None:
    """补一条**整体事件**（`step_name` 为空）——`recover` 的三步都成功后才会有它。

    分步事件由 `validate_progress` 严管；整体事件的 `component/action` 是 NULL（表上
    这三列可空），表示「这条操作整体到了终态」，不冒充某个组件步骤。没有它，服务端按
    事件推进的视图会一直停在 `running`。
    """
    if status not in PROGRESS_RESULTS:
        raise ExecutorError(
            "os.progress_rejected",
            f"进度状态只能是 {'/'.join(PROGRESS_RESULTS)}（收到 {status!r}）",
        )
    operation_id = operation_service._text(operation.get("id"))
    event_id = str(uuid.uuid4())
    now = timeutil.utcnow()
    await _exec(
        conn,
        EVENT_INSERT_SQL,
        (
            operation_id,
            event_id,
            None,
            status,
            now,
            now,
            operation_service._text(operation.get("created_by")) or None,
            config.component_version,
            code,
            None,
            None,
            None,
            None,
            None,
            summary,
            operation_id,
            False,
            operation_service._event_digest(
                operation_id=operation_id,
                event_id=event_id,
                step_name="",
                status=status,
                occurred_at=now,
                component=None,
                action=None,
                started_at=None,
                finished_at=None,
                result_summary=summary,
                safe_error_code=code,
                safe_error_message=None,
            ),
        ),
    )


async def _finish(
    handle: Any,
    operation: dict[str, Any],
    *,
    state: str,
    code: str | None = None,
    message: str | None = None,
    at: datetime | None = None,
) -> None:
    """结账。`unknown` **不写 finished_at**（表上 CHECK 要求终态与 finished_at 一致）。"""
    operation_id = operation_service._text(operation.get("id"))
    now = at or timeutil.utcnow()
    if state in operation_service.TERMINAL_STATES:
        await _exec(
            handle,
            "UPDATE dfc_node_operation SET state = %s, finished_at = %s,"
            " last_received_at = %s, safe_error_code = %s, revision = revision + 1"
            " WHERE id = %s",
            (state, now, now, code, operation_id),
        )
        return
    await _exec(
        handle,
        "UPDATE dfc_node_operation SET state = %s, last_received_at = %s,"
        " safe_error_code = %s, revision = revision + 1"
        " WHERE id = %s",
        (state, now, code, operation_id),
    )


async def _fail_event(
    handle: Any,
    operation: dict[str, Any],
    *,
    step_id: str,
    component: str,
    action: str,
    exc: ExecutorError,
    config: ExecutorConfig,
) -> None:
    await _append_event(
        handle,
        operation,
        step_id=step_id,
        component=component,
        action=action,
        status=exc.state,
        finished_at=timeutil.utcnow() if exc.state == "failed" else None,
        summary=str(exc)[:500],
        code=exc.code,
        error=str(exc)[:500],
        config=config,
    )


def _step_component(step_id: str) -> str:
    allowed = STEP_COMPONENTS.get(step_id) or COMPONENT_VALUES
    return allowed[0]


def _join_path(base: str, *parts: str, windows: bool) -> str:
    """按目标平台拼绝对路径（只拼库里来的值，不做任何 shell 求值）。"""
    separator = "\\" if windows else "/"
    text = str(base).rstrip("\\/")
    for part in parts:
        piece = str(part).replace("\\", "/").strip("/")
        if piece:
            text = f"{text}{separator}{piece}"
    return text


def staging_dir(install_dir: str, *, windows: bool) -> str:
    """目标机上的投送中转目录（安装目录下的 `.incoming`）。"""
    return _join_path(install_dir, STAGING_DIR_NAME, windows=windows)


@dataclass(frozen=True)
class SourceBundle:
    """服务层算出的源包（`GET /nodes/{id}/bootstrap` 的 `source_bundle`，契约 §9.6）。"""

    artifact: str
    path: Path
    sha256: str
    size_bytes: int
    contains: tuple[str, ...]


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_source_bundle(
    node_row: dict[str, Any] | None, *, os_name: str, arch: str
) -> SourceBundle:
    """按**服务层同一处**的结果定位源包：路径与 sha256 都来自 `bootstrap.plan`。

    `source_bundle` 是唯一真相（契约 §9.6）：执行器不自己拼文件名、也不回落到
    「目录里有什么就传什么」。算不出、`available=false`、摘要对不上，一律 fail closed
    （已注册码 `os.transport_unavailable`），绝不假装成功、也不退回明文或旁路。
    """
    row = dict(node_row or {})
    row["os"] = os_name
    row["arch"] = arch
    try:
        plan = bootstrap.plan(row)
    except ApiError as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面算不出 {os_name}/{arch} 的源包（{exc.err}）；"
            "没有源包就不能安装，执行器不会假装成功",
            state="failed",
        ) from None
    bundle = plan.get("source_bundle") or {}
    artifact = str(bundle.get("artifact") or "").strip()
    if not bundle.get("available") or not artifact:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面还没有 {os_name}/{arch} 的源包（bootstrap 报 available=false）；"
            "请先放好源包再登记安装，执行器不会假装成功",
            state="failed",
        )
    declared = str(bundle.get("sha256") or "").strip().lower()
    if len(declared) != 64:
        raise ExecutorError(
            "os.transport_unavailable",
            f"服务层没有给出 {artifact} 的 sha256，无法确认投送的就是这一个包",
            state="failed",
        )
    path = Path(str(bootstrap.deploy_root())) / f"{os_name}-{arch}" / artifact
    if not path.is_file():
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面上找不到源包 {artifact}（{path}）；源包不完整就不能安装",
            state="failed",
        )
    actual = _sha256_file(path)
    if actual != declared:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面上 {artifact} 的实际摘要与 source_bundle 声明的不一致"
            f"（声明 {declared[:12]}…，实际 {actual[:12]}…）；源包不可信，不投送",
            state="failed",
        )
    return SourceBundle(
        artifact=artifact,
        path=path,
        sha256=declared,
        size_bytes=int(bundle.get("size_bytes") or path.stat().st_size),
        contains=tuple(str(item) for item in (bundle.get("contains") or ())),
    )


def _bundle_member_bytes(bundle: SourceBundle) -> dict[str, bytes]:
    """从**已校验的原包**里取出要摊平的启动器（`tar.gz` 与 `zip` 都认）。"""
    wanted = set(BUNDLE_MEMBER_FILES)
    found: dict[str, bytes] = {}
    try:
        if bundle.artifact.lower().endswith(".zip"):
            with zipfile.ZipFile(bundle.path) as archive:
                for info in archive.infolist():
                    base = info.filename.rsplit("/", 1)[-1]
                    if info.is_dir() or base not in wanted:
                        continue
                    found[base] = archive.read(info)
        else:
            with tarfile.open(bundle.path, "r:*") as archive:
                for member in archive.getmembers():
                    base = member.name.rsplit("/", 1)[-1]
                    if not member.isfile() or base not in wanted:
                        continue
                    stream = archive.extractfile(member)
                    if stream is not None:
                        found[base] = stream.read()
    except (tarfile.TarError, zipfile.BadZipFile, OSError) as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            f"源包 {bundle.artifact} 解不开（{type(exc).__name__}）；"
            "取不出随包下发的启动器，执行器不会假装成功",
            state="failed",
        ) from None
    missing = sorted(wanted - set(found))
    if missing:
        raise ExecutorError(
            "os.transport_unavailable",
            f"源包 {bundle.artifact} 里没有 {'、'.join(missing)}"
            "（契约 :1767 要求源包包含它们）；包不完整就不能安装",
            state="failed",
        )
    for base, payload in sorted(found.items()):
        if not payload.strip():
            raise ExecutorError(
                "os.transport_unavailable",
                f"源包 {bundle.artifact} 里的 {base} 是空文件；包不完整就不能安装",
                state="failed",
            )
    return found


def bundle_members(
    bundle: SourceBundle, *, os_name: str, arch: str
) -> tuple[tuple[str, Path | bytes], ...]:
    """投送清单：目标机相对路径 → 源（控制面文件路径，或直接来自原包的字节）。

    组成 = 服务层声明的源包**原包**（`node-source/<artifact>`，契约 §9.6 的单一真相）
    + 从该包取出的启动器（`dfc_worker.py` / `dfc_report.py`，供目标机 `install` 落位）
    + 本次安装要用的 NATS 制品与官方校验和。全部来自固定目录或已校验的原包，
    不接受外部路径。

    启动器是**字节**而不是先落盘的文件：投送时直接从内存上行，控制面不写临时文件
    （少一处半成品落盘，也不让临时目录的写权限决定安装成败）。
    """
    spec = bootstrap.PLATFORM_ARTIFACTS.get((os_name, arch))
    if not spec:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面没有 {os_name}/{arch} 的制品清单，无法投送源包",
            state="failed",
        )
    nats_root = Path(str(app_config.BASE_DIR)) / "deploy" / "nats"
    asset_name = Path(str(spec["artifact"])).name
    members: list[tuple[str, Path | bytes]] = [
        (str(bootstrap.SHA256SUMS_NAME), nats_root / str(bootstrap.SHA256SUMS_NAME)),
        (f"dist/{asset_name}", nats_root / "dist" / asset_name),
        (f"{SOURCE_BUNDLE_DIR}/{bundle.artifact}", bundle.path),
    ]
    for base, payload in sorted(_bundle_member_bytes(bundle).items()):
        members.append((base, payload))
    return tuple(members)


async def _sftp_write(sftp: Any, remote: str, payload: bytes) -> None:
    """把内存里的字节写进远端文件。

    asyncssh 2.24 的 `SFTPClient` **没有 `putfo`**（只有 `put`/`open`，`put` 只接本机路径），
    而控制面的临时目录在沙箱里不一定可写，所以直接 `open(..., "wb")` 流式写，
    不落临时文件。
    """
    async with sftp.open(remote, "wb") as handle:
        await handle.write(payload)


def _publish_local_file(path: str, payload: bytes, *, mode: int) -> None:
    """本机原子发布：先写同目录临时文件，再 `os.replace` 覆盖（不写半个文件）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    handle = tempfile.NamedTemporaryFile(
        dir=str(target.parent), prefix=f".{target.name}.", suffix=".tmp", delete=False
    )
    try:
        with handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        with contextlib.suppress(OSError):
            os.chmod(handle.name, mode)
        os.replace(handle.name, target)
    except OSError:
        with contextlib.suppress(OSError):
            os.unlink(handle.name)
        raise


async def _publish_remote_file(sftp: Any, remote: str, payload: bytes, *, mode: int) -> None:
    """远端原子发布：临时文件写完再 `rename` 覆盖（`rename` 在同一目录内是原子的）。

    `SFTPClient.rename` 遇到目标已存在时的行为随服务器实现而定（OpenSSH 默认覆盖），
    因此失败时先 `remove` 旧文件再重试一次；两次都失败就抛出去，让调用方 fail closed。
    """
    temp = f"{remote}.tmp-{uuid.uuid4().hex}"
    await _sftp_write(sftp, temp, payload)
    try:
        await sftp.chmod(temp, mode)
    except Exception:  # noqa: BLE001 - 权限设置失败不致命，内容已完整
        pass
    try:
        await sftp.rename(temp, remote)
    except Exception:  # noqa: BLE001 - 目标已存在时部分实现会拒
        with contextlib.suppress(Exception):
            await sftp.remove(remote)
        await sftp.rename(temp, remote)


async def transfer_artifacts(
    *,
    operation: dict[str, Any],
    node_row: dict[str, Any] | None,
    target: dict[str, Any],
    executor_config: "ExecutorConfig",
    username: str,
    password: str,
) -> str:
    """把源包与制品投送到目标机的中转目录，返回该目录的绝对路径。

    契约 :1773「install 通过 Linux SCP 或 Windows WinRM HTTPS 传送源码包」。投送的源包
    取自服务层同一处算出的 `source_bundle`（路径 + sha256 都是它的），执行器不自己决定
    传哪个文件。投送失败一律 fail closed：本机缺源包/摘要不符算控制面配置错
    （`os.transport_unavailable`），传输中断算结果不明（`os.transport_failed` +
    `state="unknown"`），都不会假装成功、也不重试。凭据只在这一次连接里用（内存），
    不落盘、不进 argv、不进环境、不进日志。
    """
    os_name = str(target.get("os") or "").strip().lower()
    arch = str(target.get("arch") or "").strip().lower()
    windows = os_name == "windows"
    install_dir = _execution_install_dir(operation, node_row, windows=windows)
    destination = staging_dir(install_dir, windows=windows)
    bundle = resolve_source_bundle(node_row, os_name=os_name, arch=arch)
    members = bundle_members(bundle, os_name=os_name, arch=arch)
    missing = [
        str(source)
        for _, source in members
        if isinstance(source, Path) and not source.is_file()
    ]
    if missing:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面缺少要投送的制品（{', '.join(missing)}）；源包不完整就不能安装，"
            "执行器不会假装成功",
            state="failed",
        )
    if target.get("local"):
        # 本机目标：直接写目标文件（不建 SSH、不传口令）。Windows 目标同样走这一段。
        try:
            for relative, source in members:
                remote = _join_path(destination, relative, windows=windows)
                os.makedirs(os.path.dirname(remote), exist_ok=True)
                if isinstance(source, bytes):
                    Path(remote).write_bytes(source)
                else:
                    shutil.copy2(str(source), remote)
        except OSError as exc:
            raise ExecutorError(
                "os.transport_failed",
                f"制品投送失败（{type(exc).__name__}）；这条操作没有可靠结果",
                state="unknown",
            ) from None
        return destination
    if str(target.get("transport")) != "ssh":
        raise ExecutorError(
            "os.transport_unavailable",
            "Windows 目标暂不支持制品投送（WinRM 没有文件上行通道），本次安装无法继续；"
            "请先把源包放到目标机，或等控制面支持后再安装",
            state="failed",
        )
    try:
        import asyncssh  # type: ignore[import-not-found]

        async with asyncssh.connect(
            str(target.get("address")),
            port=int(target.get("port") or 22),
            username=username,
            password=password,
            known_hosts=executor_config.known_hosts,
            client_keys=[],
            agent_path=None,
            preferred_auth=("password", "keyboard-interactive"),
            connect_timeout=SSH_CONNECT_TIMEOUT,
            keepalive_interval=SSH_KEEPALIVE_INTERVAL,
            keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
        ) as conn:
            async with conn.start_sftp_client() as sftp:
                await sftp.makedirs(destination, exist_ok=True)
                for relative, source in members:
                    remote = _join_path(destination, relative, windows=False)
                    parent = remote.rsplit("/", 1)[0]
                    await sftp.makedirs(parent, exist_ok=True)
                    if isinstance(source, bytes):
                        await _sftp_write(sftp, remote, source)
                    else:
                        await sftp.put(str(source), remote)
    except (asyncssh.Error, OSError) as exc:
        raise ExecutorError(
            "os.transport_failed",
            f"制品投送失败（{type(exc).__name__}）；这条操作没有可靠结果",
            state="unknown",
        ) from None
    return destination


async def deposit_tool(
    *,
    operation: dict[str, Any],
    node_row: dict[str, Any] | None,
    target: dict[str, Any],
    executor_config: "ExecutorConfig",
    username: str,
    password: str,
) -> str:
    """把 `dfc-servicectl` 投到 `<安装目录>/bin/`（0755），返回目标机上的路径。

    install 的第一步 `connect_verify` 与 `artifact_transfer` 本身都要执行这个工具，净机
    上它还不存在，所以投送必须发生在**任何步骤之前**（不是「artifact_transfer 之后」——
    那一步自己就需要工具）。凭据只在连接时解密到内存，不写文件、不进日志、不进回执。
    """
    os_name = str(target.get("os") or "").strip().lower()
    windows = os_name == "windows"
    install_dir = _execution_install_dir(operation, node_row, windows=windows)
    remote = tool_path(install_dir, windows=windows)
    node_id_file = node_id_file_path(install_dir, windows=windows)
    node_id_payload: bytes | None = None
    try:
        node_id_text = assert_node_id_text(operation_node_id(operation, node_row))
    except ExecutorError:
        node_id_text = ""
    if node_id_text:
        node_id_payload = node_id_file_bytes(node_id_text)
    else:
        # 拿不到归属（老调用方/单测只给 operation 的 install_dir）：不写归属提示文件，
        # 也不因此让安装失败 —— 领操作时已经按节点过滤，真跑时这里一定有值。
        log.warning("投送 dfc-servicectl 时没有节点归属，本次不写 %s 归属提示文件", NODE_ID_FILE_NAME)
    payload = servicectl_payload()
    if target.get("local"):
        try:
            os.makedirs(os.path.dirname(remote), exist_ok=True)
            Path(remote).write_bytes(payload)
            with contextlib.suppress(OSError):
                os.chmod(remote, 0o755)
            if node_id_payload is not None:
                _publish_local_file(node_id_file, node_id_payload, mode=0o644)
        except OSError as exc:
            raise ExecutorError(
                "os.transport_failed",
                f"投送 dfc-servicectl 失败（{type(exc).__name__}）；这条操作没有可靠结果",
                state="unknown",
            ) from None
        return remote
    if str(target.get("transport")) != "ssh":
        raise ExecutorError(
            "os.transport_unavailable",
            "Windows 目标暂不支持投送 dfc-servicectl（WinRM 没有文件上行通道），"
            "本次安装无法继续；请等控制面支持后再安装",
            state="failed",
        )
    require_known_hosts(executor_config.known_hosts)
    try:
        import asyncssh  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ExecutorError(
            "os.transport_unavailable",
            f"控制面缺少 SSH 客户端（{type(exc).__name__}），无法把 dfc-servicectl 投送到目标机",
            state="failed",
        ) from None
    try:
        async with asyncssh.connect(
            str(target.get("address")),
            port=int(target.get("port") or 22),
            username=username,
            password=password,
            known_hosts=executor_config.known_hosts,
            client_keys=[],
            agent_path=None,
            preferred_auth=("password", "keyboard-interactive"),
            connect_timeout=SSH_CONNECT_TIMEOUT,
            keepalive_interval=SSH_KEEPALIVE_INTERVAL,
            keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
        ) as conn:
            async with conn.start_sftp_client() as sftp:
                parent = remote.rsplit("/", 1)[0]
                await sftp.makedirs(parent, exist_ok=True)
                await _sftp_write(sftp, remote, payload)
                await sftp.chmod(remote, 0o755)
                # 归属提示文件与工具同一条通路、同一次投送：`DFC_NODE_ID` 经 sshd 的
                # `AcceptEnv` 会被静默丢弃，只能靠这个文件把节点归属带到目标机。
                if node_id_payload is not None:
                    await _publish_remote_file(sftp, node_id_file, node_id_payload, mode=0o644)
    except (asyncssh.Error, OSError) as exc:
        raise ExecutorError(
            "os.transport_failed",
            f"投送 dfc-servicectl 失败（{type(exc).__name__}）；这条操作没有可靠结果",
            state="unknown",
        ) from None
    return remote


def assert_installed_programs(
    operation: dict[str, Any], outcome: CommandOutcome
) -> None:
    """`verify_running` 的本机实际结果判据（契约 :1789「成功必须符合本机实际结果」）。

    操作声明的每个组件都必须在目标机的 `status --json` 里 `program_present` 为真；缺一个
    就说明装出来的东西跑不起来，这时**不能**报成功。用已注册的 `os.target_unverified`。

    审计 N09：只看 `program_present` 会把「只落了文件」当成装好——`dfc-servicectl install`
    自己写明「只写文件，未注册、未启动」（`dfc/cli/servicectl.py:2515-2533`）。契约
    `docs/design/部署与运维.md:97`：「只写文件、unit、installed/enabled 或 verify_running
    入口返回 0 均不等于安装成功」。所以这里继续要求目标机的逐组件意图
    `intents[name]` 的 `installed/registered/enabled` 全为真；`intents` 表缺失、某个组件
    没有意图记录，都按「无法确认注册启用」判失败（失败即安全）。

    `lock_held` / `pid` **不**当作运行证明：`dfc/cli/servicectl.py:2337-2339` 写明当前部署
    没有进程去创建 `run/<component>.lock`，拿它判活会一直报 False。真实启动证明与合法
    首报/心跳由控制面其余门禁核，不在本步骤重复实现。
    """
    text = outcome.stdout.strip() if outcome.stdout else ""
    if outcome.returncode != 0 or not text:
        raise ExecutorError(
            "os.target_unverified",
            "目标机没有返回可解析的运行状态，无法确认组件已经就位",
            state="failed",
        )
    try:
        payload = json.loads(text)
    except (TypeError, ValueError):
        raise ExecutorError(
            "os.target_unverified",
            "目标机返回的运行状态不是合法 JSON，无法确认组件已经就位",
            state="failed",
        ) from None
    components = payload.get("components") if isinstance(payload, dict) else None
    if not isinstance(components, dict):
        raise ExecutorError(
            "os.target_unverified",
            "目标机返回的运行状态里没有组件清单，无法确认组件已经就位",
            state="failed",
        )
    requested = [
        operation_service._text(item) for item in (operation.get("components") or [])
    ] or list(STEP_COMPONENTS.get("verify_running") or COMPONENT_VALUES)
    missing = [
        name
        for name in requested
        if not isinstance(components.get(name), dict)
        or components[name].get("program_present") is not True
    ]
    if missing:
        raise ExecutorError(
            "os.target_unverified",
            f"目标机上 {', '.join(missing)} 的可执行入口没有落到安装目录里"
            "（status 的 program_present 不是 true），本次安装不算成功",
            state="failed",
        )
    intents = payload.get("intents")
    if not isinstance(intents, dict):
        raise ExecutorError(
            "os.target_unverified",
            "目标机返回的运行状态里没有逐组件意图（status 的 intents），"
            "无法确认组件已注册启用，本次安装不算成功",
            state="failed",
        )
    inactive = []
    for name in requested:
        item = intents.get(name)
        if not isinstance(item, dict) or (
            item.get("installed") is not True
            or item.get("registered") is not True
            or item.get("enabled") is not True
        ):
            inactive.append(name)
    if inactive:
        raise ExecutorError(
            "os.target_unverified",
            f"目标机上 {', '.join(inactive)} 只写了文件，没有注册并持久启用"
            "（status 的 intents 里 installed/registered/enabled 不同时为 true）；"
            "按契约「只写文件、installed/enabled 或入口返回 0 均不等于安装成功」，"
            "本次安装不算成功",
            state="failed",
        )


async def _run_step(
    handle: Any,
    operation: dict[str, Any],
    *,
    step_id: str,
    target: dict[str, Any],
    username: str,
    password: str,
    config: ExecutorConfig,
    node_row: dict[str, Any] | None = None,
) -> StepOutcome:
    """执行一步：先写 running，再跑固定命令，按结果写终态。"""
    component = _step_component(step_id)
    action = (STEP_ACTIONS.get(step_id) or ("verify",))[0]
    started = timeutil.utcnow()
    await _append_event(
        handle,
        operation,
        step_id=step_id,
        component=component,
        action=action,
        status="running",
        started_at=started,
        config=config,
    )
    windows = str(target.get("os") or "").strip().lower() == "windows"
    try:
        # 归属只从库里来：操作冻结的 install_dir 优先，其次节点登记值；缺了就不执行。
        install_dir = _execution_install_dir(operation, node_row, windows=windows)
        artifact_dir: str | None = None
        if step_id in ("artifact_transfer", "install_components"):
            artifact_dir = _join_path(
                staging_dir(install_dir, windows=windows), "dist", windows=windows
            )
        if step_id == "artifact_transfer":
            # 契约 :1773：先投送、再让目标机校验；投送失败就在这一步失败，不甩给下一步。
            await transfer_artifacts(
                operation=operation,
                node_row=node_row,
                target=target,
                executor_config=config,
                username=username,
                password=password,
            )
        command = step_command(
            step_id, install_dir, windows=windows, artifact_dir=artifact_dir
        )
        # 当次操作的节点 id：只从库里的操作行/节点行取，作为**环境变量**交给执行侧工具，
        # 让它把安装归属（ownership.json 的 node_id）写对。不进命令字符串（闭集闸不认它），
        # 也不进事件/审计正文（那两处只写 step 与错误码）。
        # 人工恢复的原 operation 与发起者一起交给执行侧：`operation["id"]` 是操作行 id
        # （`dfc_node_operation.id`），`created_by` 是受理时登记的鉴权主体引用。
        # 两者只进子进程环境，不进命令字符串，也不进事件/审计正文（那里只写 step 与错误码）。
        step_env = target_env(
            operation_node_id(operation, node_row),
            operation_id=operation_service._text(operation.get("id")),
            actor_id=operation_service._text(operation.get("created_by")),
        )
        if target.get("local"):
            # 本机目标（架构 §7.3.1 第 1 条 / 契约 §9.13.1）：本机直跑固定动作，
            # 不建 SSH、不 SCP/SFTP 传制品、不要 known_hosts；也不需要 OS 凭据。
            outcome = await run_local(
                argv=local_argv(
                    step_id,
                    windows=windows,
                    install_dir=install_dir,
                    artifact_dir=artifact_dir,
                ),
                timeout=config.ssh_timeout
                if target["transport"] == "ssh"
                else config.winrm_timeout,
                env=step_env,
            )
        elif target["transport"] == "ssh":
            outcome = await run_ssh(
                address=target["address"],
                known_hosts=config.known_hosts,
                username=username,
                password=password,
                command=command,
                port=int(target.get("port") or 22),
                timeout=config.ssh_timeout,
                env=step_env,
            )
        else:
            outcome = await run_winrm(
                endpoint=build_winrm_endpoint(target),
                username=username,
                password=password,
                command=command,
                timeout=config.winrm_timeout,
                env=step_env,
            )
    except ExecutorError as exc:
        await _fail_event(
            handle,
            operation,
            step_id=step_id,
            component=component,
            action=action,
            exc=exc,
            config=config,
        )
        return StepOutcome(step_id=step_id, status=exc.state, code=exc.code)
    except Exception as exc:  # noqa: BLE001 - 未预期异常也必须落成失败事件，不许挂死
        failure = unexpected_error(exc)
        log.exception("固定动作 %s 出现未预期异常", step_id)
        with contextlib.suppress(Exception):
            await _fail_event(
                handle,
                operation,
                step_id=step_id,
                component=component,
                action=action,
                exc=failure,
                config=config,
            )
        return StepOutcome(step_id=step_id, status=failure.state, code=failure.code)

    status = classify_outcome(outcome.returncode, outcome.timed_out)
    if (
        status == "succeeded"
        and operation_service._text(operation.get("kind")) == "install"
        and step_id == "verify_running"
    ):
        # 契约 :1789：装完要按目标机上的真实结果确认，组件没落位就不算成功。
        try:
            assert_installed_programs(operation, outcome)
        except ExecutorError as exc:
            await _fail_event(
                handle,
                operation,
                step_id=step_id,
                component=component,
                action=action,
                exc=exc,
                config=config,
            )
            return StepOutcome(step_id=step_id, status=exc.state, code=exc.code)
    finished = timeutil.utcnow() if status != "unknown" else None
    if status == "succeeded":
        summary, code, error = "ok", None, None
    elif status == "unknown":
        summary = "命令超时，目标侧副作用不明，先按 operation_id 对账"
        code, error = "os.outcome_unknown", summary
    else:
        detail = (outcome.stderr or outcome.stdout or "").strip()[:400]
        summary = f"退出码 {outcome.returncode}：{detail}" if detail else f"退出码 {outcome.returncode}"
        code, error = "os.command_failed", summary
    await _append_event(
        handle,
        operation,
        step_id=step_id,
        component=component,
        action=action,
        status=status,
        started_at=started,
        finished_at=finished,
        summary=summary[:500],
        code=code,
        error=error,
        config=config,
    )
    return StepOutcome(step_id=step_id, status=status, code=code)


# --------------------------------------------------------------------------- #
# install 执行前重核（契约 :1211）：目标机上的真实路径 + 完整保护目录集
# --------------------------------------------------------------------------- #

#: 重核命令的超时：这是一条只读命令，不该跟整步一样长。
PREFLIGHT_TIMEOUT = 30.0

#: Linux 侧只允许这一种形态：`readlink -m/-f -- '<路径>'`。路径里禁止单引号与换行，
#: 所以转义后就是一层单引号，任何 shell 元字符都进不去。
_PREFLIGHT_LINUX_RE = re.compile(r"^readlink -[mf] -- '[^'\n\r\x00]*'$")

#: Windows 侧只允许这一种形态：一条固定的 PowerShell 表达式，整条作为一个参数。
_PREFLIGHT_WINDOWS_HEAD = "powershell.exe -NoProfile -NonInteractive -Command "
_PREFLIGHT_WINDOWS_COMMAND = _PREFLIGHT_WINDOWS_HEAD + '"[System.IO.Path]::GetFullPath(\'{path}\')"'
_PREFLIGHT_WINDOWS_RE = re.compile(
    r"^powershell\.exe -NoProfile -NonInteractive -Command "
    r"\"\[System\.IO\.Path\]::GetFullPath\('[^'\n\r\x00\"]*'\)\"$"
)


def preflight_command(path: str, *, windows: bool) -> str:
    """把登记路径包成重核命令（唯一来源，不接受外部拼接）。"""
    text = str(path or "")
    if not text or any(ch in text for ch in "'\"\n\r\x00"):
        raise ExecutorError(
            "node.install_dir_invalid",
            "登记的安装目录里有引号或换行，无法安全地在目标机上解析真实路径",
            state="failed",
        )
    if windows:
        return _PREFLIGHT_WINDOWS_COMMAND.format(path=text)
    return f"readlink -m -- '{text}'"


def assert_preflight_command(command: str) -> str:
    """重核命令的闭集闸：只放行上面两种固定形态，其余一律拒绝。"""
    text = command.strip() if isinstance(command, str) else ""
    if _PREFLIGHT_LINUX_RE.match(text) or _PREFLIGHT_WINDOWS_RE.match(text):
        return text
    raise ExecutorError(
        "os.command_rejected",
        f"执行器只执行固定动作（收到 {text!r}）；重核命令也只允许解析真实路径这一种形态",
    )


#: 受信解释器候选（固定绝对路径；不读 PATH、不读环境变量、不接受 argv）。
#: 顺序即「先用哪个」：先系统 python3，再 local 安装与带小版本的路径。
PREFLIGHT_INTERPRETERS: tuple[str, ...] = (
    "/usr/bin/python3",
    "/usr/local/bin/python3",
    "/usr/bin/python3.12",
    "/usr/bin/python3.11",
    "/usr/bin/python3.10",
    "/usr/bin/python3.9",
    "/usr/bin/python3.8",
)

#: 固定预检脚本相对安装根的位置（源包里就是 ``py/dfc_preflight.py``）。
PREFLIGHT_SCRIPT_RELATIVE = "py/dfc_preflight.py"

#: 预检探针命令的形态：登记解释器 + 安装目录里的固定脚本，**没有 argv**。
_PROBE_RE = re.compile(
    r"^(?:/usr/local/bin/python3|/usr/bin/python3(?:\.\d{1,2})?)"
    r" (/[A-Za-z0-9._/-]+/py/dfc_preflight\.py)$"
)

#: 安装目录能安全拼进命令的形态：绝对路径、无空白/引号/点段。
_PROBE_DIR_RE = re.compile(r"^/(?:[A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$")


def probe_dir_usable(install_dir: str | None) -> str | None:
    """登记目录能不能安全拼成探针命令；不能就返回 ``None``（不探测，也不落结论）。"""
    text = str(install_dir or "").strip().rstrip("/")
    if not text or not _PROBE_DIR_RE.match(text):
        return None
    if any(part in (".", "..") for part in text.split("/")):
        return None
    return text


def probe_command(install_dir: str, interpreter: str) -> str:
    """把「登记解释器 + 固定脚本」包成一条命令（唯一来源，不接受外部拼接）。"""
    directory = probe_dir_usable(install_dir)
    if directory is None:
        raise ExecutorError(
            "node.install_dir_invalid",
            "登记的安装目录含空白、引号或点段，无法安全地作为预检脚本路径",
            state="failed",
        )
    if interpreter not in PREFLIGHT_INTERPRETERS:
        raise ExecutorError(
            "os.command_rejected",
            f"预检解释器只允许受信绝对路径（收到 {interpreter!r}）",
        )
    return f"{interpreter} {directory}/{PREFLIGHT_SCRIPT_RELATIVE}"


def assert_probe_command(command: str) -> str:
    """探针命令的闭集闸：只放行「受信解释器 + 固定脚本」这一种形态。"""
    text = command.strip() if isinstance(command, str) else ""
    match = _PROBE_RE.match(text)
    if match and probe_dir_usable(match.group(1)[: -len("/" + PREFLIGHT_SCRIPT_RELATIVE)]):
        return text
    raise ExecutorError(
        "os.command_rejected",
        f"执行器只执行固定动作（收到 {text!r}）；预检探针也只允许受信解释器跑固定脚本",
    )


#: 探针超时：脚本只读、只查版本与 import，几秒就够；超时按 `timeout` 记。
PROBE_TIMEOUT = 60.0


def _classify_probe_failure(outcome: "CommandOutcome") -> dict[str, str]:
    """所有解释器都没给出合法 JSON 时，把失败归到最保守的一格。

    只看两类可判定的证据：解释器不存在（`126/127`、`not found`）与固定脚本不存在
    （`stderr` 里出现脚本路径 + `No such file`）。其余一律 `invalid_result` —— 宁可
    报「结果不可信」，也不把「没装 Python」猜成「依赖版本不对」。
    """
    stderr = (getattr(outcome, "stderr", "") or "").lower()
    code = getattr(outcome, "returncode", None)
    if getattr(outcome, "timed_out", False):
        return {"status": "unknown", "reason_code": "timeout"}
    if PREFLIGHT_SCRIPT_RELATIVE.lower() in stderr and (
        "no such file" in stderr or "cannot open" in stderr or "不存在" in stderr
    ):
        return {"status": "unknown", "reason_code": "script_missing"}
    if code in (126, 127) or "not found" in stderr or "no such file" in stderr:
        return {"status": "unknown", "reason_code": "python_missing"}
    return {"status": "unknown", "reason_code": "invalid_result"}


async def run_preflight_probe(
    install_dir: str | None,
    *,
    windows: bool,
    run_command: Any,
) -> dict[str, str] | None:
    """按受信解释器顺序跑一次固定脚本，返回 `{status, reason_code}`。

    `run_command(command, timeout=...)` 是注入的远程执行单点（ssh / 本机），这样
    合同闸、解释器顺序与结果收敛都能在单测里跑，不需要真连目标机。

    返回 `None` 表示**本次不做结论**：Windows 目标（脚本与解释器闭集还没覆盖）或
    登记目录不适合拼命令（含空白/引号）。调用方因此不会把这类节点写成 `unknown`
    而误伤在线节点 —— 它们继续走上报块那条老路，风险记在差异文档里。
    """
    if windows:
        return None
    directory = probe_dir_usable(install_dir)
    if directory is None:
        return None
    failure: dict[str, str] | None = None
    for interpreter in PREFLIGHT_INTERPRETERS:
        command = probe_command(directory, interpreter)
        outcome = await run_command(command)
        if getattr(outcome, "timed_out", False):
            failure = {"status": "unknown", "reason_code": "timeout"}
            continue
        if getattr(outcome, "returncode", None) == 0:
            return preflight_service.parse_script_stdout(getattr(outcome, "stdout", ""))
        failure = _classify_probe_failure(outcome)
        if failure["reason_code"] not in ("python_missing",):
            # 不是「解释器没装」就换解释器也没意义：脚本缺失/超时/乱输出已经判定了。
            return failure
    return failure or {"status": "unknown", "reason_code": "python_missing"}


def _winrm_invocation(command: str) -> tuple[str, list[str]]:
    """WinRM 侧把命令拆成 (程序, 参数表)：固定动作跑 servicectl，重核跑 powershell。

    判据与闸门共用 `_fixed_command_shape`（同一份候选表、同一套选项拆法），所以
    `step_command(..., windows=True)` 生成的生命周期命令既能过闸、也能在这里拆开；
    装到 `<登记目录>\\bin\\dfc-servicectl.exe` 的那份工具同样认。
    """
    text = command.strip()
    if text.startswith(_PREFLIGHT_WINDOWS_HEAD):
        return (
            "powershell.exe",
            ["-NoProfile", "-NonInteractive", "-Command", text[len(_PREFLIGHT_WINDOWS_HEAD) :]],
        )
    try:
        verb, options, tool = _fixed_command_shape(text)
    except _FixedCommandShapeError:
        raise ExecutorError(
            "os.command_rejected", f"执行器只执行固定动作（收到 {text!r}）"
        ) from None
    arguments = [*verb.split(" ")]
    for name, value in options.items():
        arguments.extend([name, value])
    return tool, arguments


def _dir_key(path: Any, *, windows: bool) -> str:
    """规范化成比较用的键：统一分隔符、去掉多余结尾分隔符、Windows 忽略大小写。"""
    text = str(path or "").strip().replace("\\", "/")
    while len(text) > 1 and text.endswith("/"):
        text = text[:-1]
    return text.lower() if windows else text


def _is_absolute(path: Any, *, windows: bool) -> bool:
    """目标机上的「绝对路径」判定：Linux 要 `/` 且不是 UNC，Windows 要盘符。"""
    text = str(path or "").strip()
    if not text:
        return False
    if windows:
        return bool(re.match(r"^[A-Za-z]:[\\/]", text))
    return text.startswith("/") and not text.startswith("//")


def _is_same_or_ancestor(outer: Any, inner: Any, *, windows: bool) -> bool:
    """按路径段判「相同或互为上级」——不做字符串前缀比较（`/opt/dfc` 不含 `/opt/dfcx`）。"""
    outside = [part for part in _dir_key(outer, windows=windows).split("/") if part]
    inside = [part for part in _dir_key(inner, windows=windows).split("/") if part]
    if not outside or len(outside) > len(inside):
        return False
    return inside[: len(outside)] == outside


def _resolve_local_path(path: str) -> str:
    """本机目标：直接在进程里解析真实路径，不起子进程、不建连接。"""
    return os.path.realpath(os.path.abspath(path))


async def _resolve_target_path(
    *,
    target: dict[str, Any],
    path: str,
    username: str,
    password: str,
    config: ExecutorConfig,
) -> str:
    """解析目标机上的真实路径：本机进程内解析 / SSH `readlink` / WinRM `GetFullPath`。"""
    windows = str(target.get("os") or "").strip().lower() == "windows"
    # 是否在本机进程内解析，取决于 `execute_once` 定下的 `local`（地址是本机 **且**
    # 节点平台与控制面一致），不能只看地址：127.0.0.1 可能只是通往另一台机器（WSL、
    # 容器、SSH 隧道）的入口，那样必须去目标机上解析，否则会把 Linux 路径当 Windows
    # 路径解析成 `C:\home\...`。
    if target.get("local"):
        return _resolve_local_path(path)
    command = preflight_command(path, windows=windows)
    if target["transport"] == "ssh":
        outcome = await run_ssh(
            address=target["address"],
            known_hosts=config.known_hosts,
            username=username,
            password=password,
            command=command,
            port=int(target.get("port") or 22),
            timeout=min(float(config.ssh_timeout), PREFLIGHT_TIMEOUT),
            preflight=True,
        )
    else:
        outcome = await run_winrm(
            endpoint=build_winrm_endpoint(target),
            username=username,
            password=password,
            command=command,
            timeout=min(float(config.winrm_timeout), PREFLIGHT_TIMEOUT),
            preflight=True,
        )
    if outcome.timed_out:
        raise ExecutorError(
            "node.install_dir_invalid",
            f"目标机解析安装目录 {path} 超时，无法确认真实路径；停在连接校验这一步",
            state="failed",
        )
    if outcome.returncode != 0:
        detail = (outcome.stderr or outcome.stdout or "").strip()[:200]
        raise ExecutorError(
            "node.install_dir_invalid",
            f"目标机无法解析登记的安装目录 {path}（{detail or '命令失败'}）；"
            "路径不存在或不可解析时不装",
            state="failed",
        )
    return (outcome.stdout or "").strip()


async def _resolve_protected_on_target(
    item: str,
    *,
    target: dict[str, Any],
    username: str,
    password: str,
    config: ExecutorConfig,
) -> str:
    """在目标机上解析一条受保护目录的真实路径；解析不了就 fail closed。

    受保护目录可能是符号链接、卷挂载点或 reparse 点（§5.3-26）：只按字面比较会漏掉
    「装到链接目标里」这条逃逸路径。这里只读（`readlink -m` / `GetFullPath`），失败一律
    拒绝安装，绝不退回字面比较硬放行。
    """
    try:
        return await _resolve_target_path(
            target=target,
            path=item,
            username=username,
            password=password,
            config=config,
        )
    except ExecutorError as exc:
        raise ExecutorError(
            "node.install_dir_invalid",
            f"目标机上无法解析受保护目录 {item}（{exc}）；"
            "确认不了安装目录碰不到它，因此不装",
            state="failed",
        ) from exc


async def preflight_install_dir(
    operation: dict[str, Any],
    node_row: dict[str, Any],
    *,
    target: dict[str, Any],
    username: str,
    password: str,
    config: ExecutorConfig,
) -> None:
    """install 落地前在目标机再核一次（契约 :1211「失败 fail closed」）。

    三项：① 冻结在操作行上的安装目录必须是目标机的绝对路径；② 目标机上解析出的真实
    路径必须与登记值一致（链接逃逸 / 挂载换位都算不一致）；③ 真实路径不能等于、包含
    或落在该节点任一受保护目录里（**完整**保护目录集，含登记条目里的额外保留位置）。

    只读、无副作用：任何一项不成立都抛 `ExecutorError`，操作停在 `connect_verify`，
    不进入制品传输与安装，也不盲重试。
    """
    node_id = operation_service._text(operation.get("node_id"))
    windows = str(target.get("os") or "").strip().lower() == "windows"
    registered_raw = operation_service._text(operation.get("install_dir"))
    registered = registered_raw.strip() if isinstance(registered_raw, str) else registered_raw
    if not registered:
        raise ExecutorError(
            "node.install_dir_invalid",
            f"节点 {node_id} 的这条安装操作没有冻结安装目录，无法确认装在哪里，因此不装",
            state="failed",
        )
    if not _is_absolute(registered, windows=windows):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"登记的安装目录 {registered} 不是目标机上的绝对路径，因此不装",
            state="failed",
        )
    resolved = await _resolve_target_path(
        target=target,
        path=registered,
        username=username,
        password=password,
        config=config,
    )
    if not _is_absolute(resolved, windows=windows):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"目标机把登记的安装目录 {registered} 解析成 {resolved or '空'}，"
            "不是绝对路径，因此不装",
            state="failed",
        )
    if _dir_key(resolved, windows=windows) != _dir_key(registered, windows=windows):
        raise ExecutorError(
            "node.install_dir_invalid",
            f"目标机上 {registered} 解析为 {resolved}，与登记的安装目录不一致"
            "（符号链接或挂载把它指到了别处），因此不装",
            state="failed",
        )
    try:
        blocked = install_policy.protected_paths(
            node_id,
            registered=install_policy.registered_paths_from_node(node_row),
        )
    except install_policy.InstallPolicyError as exc:
        raise ExecutorError("node.install_dir_invalid", str(exc), state="failed") from exc
    blocked_real: dict[str, str] = {}
    for item in blocked:
        blocked_real[item] = await _resolve_protected_on_target(
            item,
            target=target,
            username=username,
            password=password,
            config=config,
        )
    try:
        comparison = install_policy.protection_comparison_keys(
            blocked, windows=windows, resolved=blocked_real
        )
    except install_policy.InstallPolicyError as exc:
        raise ExecutorError("node.install_dir_invalid", str(exc), state="failed") from exc
    for item in comparison:
        if _is_same_or_ancestor(item, resolved, windows=windows) or _is_same_or_ancestor(
            resolved, item, windows=windows
        ):
            raise ExecutorError(
                "node.install_dir_invalid",
                f"目标机上的安装目录 {resolved} 与该节点的受保护目录 {item} 相同或互为"
                "上级/下级（数据目录、NATS 数据目录、配置目录、恢复目录都要保留），因此不装",
                state="failed",
            )


async def _run_steps(
    handle: Any,
    operation: dict[str, Any],
    *,
    target: dict[str, Any],
    username: str,
    password: str,
    config: ExecutorConfig,
    node_row: dict[str, Any] | None = None,
) -> list[StepOutcome]:
    """按固定顺序跑完步骤；一旦 `unknown` 立刻停手（不盲重试、不继续破坏性动作）。"""
    kind = operation_service._text(operation.get("kind"))
    results: list[StepOutcome] = []
    if kind == "install":
        # 门禁必须先于写盘：`deposit_tool` 会往 `<安装目录>/bin` 落文件，而安装目录的
        # 真实路径与完整保护目录集（数据目录、NATS 数据目录、配置目录、恢复目录）就是
        # 靠这一步核的（契约 :1211「install 执行前再验证…失败 fail closed」）。先写后拒
        # 等于已经把文件写进了目标机上不该写的目录。挂在 connect_verify 之后也不行：
        # 那一刻 bin 已经落地了。所以这里紧贴投送之前核，且只核一次。
        await preflight_install_dir(
            operation,
            node_row or {},
            target=target,
            username=username,
            password=password,
            config=config,
        )
        # 引导投送：第一步 `connect_verify` 与 `artifact_transfer` 都要执行受管工具本身，
        # 净机上它还不存在，所以投送必须先于所有步骤（不是「artifact_transfer 之后」）。
        await deposit_tool(
            operation=operation,
            node_row=node_row,
            target=target,
            executor_config=config,
            username=username,
            password=password,
        )
    # `recover` 的 components 是「本次补起哪几个」：没被请求的组件不跑它的 start 步骤，
    # 也不写该步的事件（否则等于替调用方「顺手」拉起它没要求的组件）。
    requested = (
        set(operation_service._components_of_row(operation))
        if kind in RECOVER_KINDS
        else set()
    )
    for step_id in operation_steps(kind):
        step_components = STEP_COMPONENTS.get(step_id, ())
        if (
            kind in RECOVER_KINDS
            and len(step_components) == 1
            and step_components[0] not in requested
        ):
            continue
        outcome = await _run_step(
            handle,
            operation,
            step_id=step_id,
            target=target,
            username=username,
            password=password,
            config=config,
            node_row=node_row,
        )
        results.append(outcome)
        if outcome.status != "succeeded":
            break
    return results


#: 预检探针只在「源包已经落到目标机」的两个动作后跑：装上之后目录里才有那份脚本。
PREFLIGHT_PROBE_KINDS = frozenset({"install", "upgrade"})


async def _persist_preflight(
    handle: Any,
    operation: dict[str, Any],
    *,
    target: dict[str, Any],
    username: str,
    password: str,
    config: ExecutorConfig,
    node_row: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """装上之后用**受信解释器**跑一次源包里那份固定脚本，把结论落库（契约 §2.2）。

    分工是这次收口的核心：解释器位置由执行器在目标机上按闭集候选找（找不到就是
    `python_missing`），脚本内容由源包给定（缺失/被改就是 `script_missing` /
    `hash_mismatch`），**只有脚本自己**能给出 `python_version` 之类的环境结论。节点侧
    因此不再是判定者，只是把执行器拿到的那份结构化结果转发上来。

    预检结论是「节点的环境事实」，不是这次操作的结果：探针或落库失败只记日志，绝不把
    已经成功的安装翻成失败（那会让重试变成不可收敛的循环）。
    """
    if operation_service._text(operation.get("kind")) not in PREFLIGHT_PROBE_KINDS:
        return None
    node_id = operation_service._text(operation.get("node_id"))
    if not node_id:
        return None
    windows = str(target.get("os") or "").strip().lower() == "windows"
    install_dir = operation_service._text(operation.get("install_dir")) or (
        operation_service._text((node_row or {}).get("install_dir"))
    )
    if target.get("local"):
        # 本机目标：闭集解释器候选就是本机路径，直接跑（不经 ssh 隧道）。
        async def run_command(command: str) -> Any:
            tool, *arguments = command.split(" ")
            return await run_local(
                argv=[tool, *arguments], timeout=PROBE_TIMEOUT, probe=True
            )

    elif (target.get("transport") or "") == "ssh" and not windows:
        async def run_command(command: str) -> Any:  # type: ignore[misc]
            return await run_ssh(
                address=target["address"],
                known_hosts=config.known_hosts,
                username=username,
                password=password,
                command=command,
                port=int(target.get("port") or 22),
                timeout=PROBE_TIMEOUT,
                probe=True,
            )

    else:
        # Windows 目标与 WinRM：脚本/解释器闭集还没覆盖，本次不做结论（差异文档记录）。
        return None
    try:
        report = await run_preflight_probe(
            install_dir, windows=windows, run_command=run_command
        )
        if report is None:
            return None
        return await preflight_store.save(
            handle,
            node_id,
            status=str(report.get("status") or ""),
            reason_code=str(report.get("reason_code") or ""),
        )
    except Exception:  # noqa: BLE001 - 环境结论失败不能翻转安装结果
        log.exception("节点 %s 的预检探针未产生结论，本次不写环境检查", node_id)
        return None


async def execute_once(
    db: Any, *, config: ExecutorConfig, keyring: Any = None
) -> dict[str, Any]:
    """领取并执行**一条** OS 操作；返回本轮摘要（给 `dfc-node` 的事件日志）。

    串行：每轮最多一条，靠行锁 + 节点锁 + 单节点互斥保证同一节点不并发。
    """
    async with db.transaction() as conn:
        operation = await claim_next_operation(conn, node_id=resolve_node_binding(config))
        if operation is None:
            return {"claimed": False}
        # 不变量兜底：领到的只可能是 OS_KINDS 里的固定动作（drain / resume 不在这里）。
        assert_remote_kind(operation_service._text(operation.get("kind")))
        operation = {
            **operation,
            **await operation_service._read_optional_columns(conn, operation["id"]),
        }
        node_row = await _one(conn, NODE_LOCK_SQL, (operation["node_id"],))
        await _exec(
            conn,
            "UPDATE dfc_node_operation SET state = 'running',"
            " started_at = COALESCE(started_at, %s), revision = revision + 1"
            " WHERE id = %s",
            (timeutil.utcnow(), operation["id"]),
        )
        operation = {**operation, "state": "running"}
        step_id = operation_steps(operation_service._text(operation.get("kind")))[0]
        component = _step_component(step_id)
        action = (STEP_ACTIONS.get(step_id) or ("verify",))[0]
        try:
            recheck_frozen(operation, node_row or {})
            target = target_of(operation_service.frozen_host_identity(operation))
            active = await _all(
                conn,
                ACTIVE_SQL,
                (operation["node_id"], list(OS_KINDS), list(ACTIVE_STATES), operation["id"]),
            )
            conflict = serial_conflict(operation, active)
            if conflict is not None:
                raise conflict
            # 「本机」不只是地址相同：控制面与节点必须是同一平台。节点的 os/arch 与
            # 执行器所在机器不一致时（例如节点是 linux/amd64、控制面是 windows），
            # 127.0.0.1 只是隧道的入口，必须照常登录 —— 否则会在控制面本机去跑目标机的
            # 动作（真机 install 挂死就是这么发生的）。
            local = is_local_target(target["address"]) and same_platform(node_row)
            target = {**target, "local": local}
            if local:
                # 本机目标没有「远程登录」这一步（架构 §7.3.1 第 1 条）：不取 OS 凭据，
                # 也就不存在凭据缺失/失效的失败面；固定动作由本机直接执行。
                username, password = "", ""
            else:
                username, password = load_credentials(
                    node_row or {}, keyring=keyring
                )
        except ExecutorError as exc:
            # 一切门槛类失败都在锁内结账：操作行与事件同一事务，不留半截状态。
            await _fail_event(
                conn,
                operation,
                step_id=step_id,
                component=component,
                action=action,
                exc=exc,
                config=config,
            )
            await _finish(conn, operation, state=exc.state, code=exc.code, message=str(exc))
            return {
                "claimed": True,
                "operation_id": operation["id"],
                "kind": operation["kind"],
                "state": exc.state,
                "code": exc.code,
                "message": str(exc),
            }
        operation = {**operation, "target": target}

    # 远程 I/O 在锁外：不把数据库事务挂在 ssh / WinRM 上。
    try:
        results = await _run_steps(
            db,
            operation,
            target=target,
            username=username,
            password=password,
            config=config,
            node_row=node_row,
        )
    except ExecutorError as exc:  # 兜底：任何未分类失败都不许「当成功」
        await _fail_event(
            db,
            operation,
            step_id=step_id,
            component=component,
            action=action,
            exc=exc,
            config=config,
        )
        await _finish(db, operation, state=exc.state, code=exc.code, message=str(exc))
        return {
            "claimed": True,
            "operation_id": operation["id"],
            "kind": operation["kind"],
            "state": exc.state,
            "code": exc.code,
            "message": str(exc),
        }
    except Exception as exc:  # noqa: BLE001 - 未预期异常也必须结账，绝不留在 running
        failure = unexpected_error(exc)
        log.exception("执行维护操作 %s 时出现未预期异常", operation["id"])
        with contextlib.suppress(Exception):
            await _fail_event(
                db,
                operation,
                step_id=step_id,
                component=component,
                action=action,
                exc=failure,
                config=config,
            )
        await _finish(
            db, operation, state=failure.state, code=failure.code, message=str(failure)
        )
        return {
            "claimed": True,
            "operation_id": operation["id"],
            "kind": operation["kind"],
            "state": failure.state,
            "code": failure.code,
            "message": str(failure),
        }

    state = terminal_state(results)
    code = next((item.code for item in results if item.code), None)
    if state == "succeeded":
        # 装上之后立刻探一次环境事实（契约 §2.2）：成功才探，探针失败不影响终态。
        await _persist_preflight(
            db,
            operation,
            target=target,
            username=username,
            password=password,
            config=config,
            node_row=node_row,
        )
    if operation_service._text(operation.get("kind")) in RECOVER_KINDS:
        # `recover` 的终态要有一条 step_name 为空的整体事件，服务端按事件推进的视图
        # 才不会停在 running（分步事件只覆盖三个组件步骤）。
        await _append_overall_event(
            db, operation, status=state, code=code, config=config
        )
    await _finish(db, operation, state=state, code=code)
    return {
        "claimed": True,
        "operation_id": operation["id"],
        "kind": operation["kind"],
        "state": state,
        "steps": [item.step_id for item in results],
    }


# --------------------------------------------------------------------------- #
# 本机上报面：节点身份只登记**已经发生的事实**（架构 §7.3.1；契约 §9.13.1 / :1700）
# --------------------------------------------------------------------------- #
#
# 分工：
#   * 执行面（install / stop / uninstall）：`execute_once` 取自己 kind 的队列行，按节点登记的
#     入口登录目标执行固定动作；
#   * 上报面（同一个节点身份）：平台不把执行权交给节点身份。节点只能上报执行事实，
#     执行器自己执行已提交的操作（契约 :1700「固定 OS 执行器执行已提交操作，没有 worker
#     领取 / ACK 协议」），节点身份只能**上报已经发生的事实**，没有「领取」这一步，
#     也就没有领取绑定 / 回执 / 换绑这些概念。
#
# 事实归属：`dfc_node_operation_event` 的 CHECK 要求 `reported_by` 与 `recorded_by` 恰有
# 一个非空。本机上报一律 `reported_by=<identity.principal>`、`recorded_by=NULL`，与 super
# 人工补录（`recorded_by=<user.id>`）在数据层就分得开。

#: 本机上报：`reported_by` 由参数给（节点身份），`recorded_by` 固定 NULL。
LOCAL_EVENT_INSERT_SQL = (
    "INSERT INTO dfc_node_operation_event"
    " (operation_id, id, step_name, result, occurred_at, received_at, reported_by,"
    " recorded_by, component_version, safe_error_code, safe_error, component, action,"
    " started_at, finished_at, result_summary, event_seq, delayed, event_sha256)"
    " VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s,"
    "  COALESCE((SELECT MAX(event_seq) FROM dfc_node_operation_event"
    "    WHERE operation_id = %s), 0) + 1, %s, %s)"
)

_LOCAL_OP_LOCK_SQL = (
    f"SELECT {operation_service._OP_COLUMNS} FROM dfc_node_operation"
    " WHERE id = %s AND node_id = %s FOR UPDATE"
)

_LOCAL_OP_SQL = f"SELECT {operation_service._OP_COLUMNS} FROM dfc_node_operation WHERE id = %s"


def assert_remote_kind(kind: str) -> str:
    """执行器只承接 `OS_KINDS`（install / stop / uninstall）；drain / resume 不在这里。"""
    text = operation_service._text(kind)
    if text not in REMOTE_KINDS:
        raise ExecutorError(
            "os.remote_not_allowed",
            f"执行器只处理 {'/'.join(REMOTE_KINDS)}；{text or '(空)'} 不是 OS 维护动作，"
            "由维护操作受理接口负责",
            state="failed",
        )
    return text


def local_argv(
    step_id: str,
    *,
    windows: bool = False,
    install_dir: str | None = None,
    artifact_dir: str | None = None,
) -> tuple[str, ...]:
    """固定步骤 → 本机 argv（子命令取自闭集表，唯一的参数是登记的安装目录）。

    工具路径可被 `DFC_SERVICECTL` 覆盖（本机装在哪就在哪），但子命令永远是
    `STEP_VERB` 里的逐字常量：调用方无法借覆盖注入参数。`install_dir` 同样只能是库里
    的登记值，且要过 `assert_install_dir_argument` 的形态校验。
    """
    verb = STEP_VERB.get(step_id)
    if not verb:
        raise ExecutorError("os.progress_rejected", f"未知的固定步骤 {step_id!r}")
    tool = resolve_tool(windows=windows, install_dir=install_dir)
    command = f"{tool} {verb}"
    if verb not in STEP_VERBS or command not in (FIXED_COMMANDS + WINDOWS_COMMANDS):
        # 默认路径下必须命中双闭集；覆盖路径下子命令仍必须在 `STEP_VERBS` 里。
        if verb not in STEP_VERBS:
            raise ExecutorError(
                "os.command_rejected",
                f"本机只执行固定动作（收到 {command!r}）；不接受任意命令、参数、路径或环境变量",
            )
    if install_dir is None:
        # Windows 的工具路径本身含空格，所以只对子命令 split，绝不能整条 split。
        return (tool, *verb.split(" "))
    path = assert_install_dir_argument(install_dir, windows=windows)
    argv = (tool, *verb.split(" "), INSTALL_DIR_OPTION, path)
    if artifact_dir is None:
        return argv
    source = assert_install_dir_argument(artifact_dir, windows=windows)
    return (*argv, ARTIFACT_DIR_OPTION, source)


def _node_principal(identity: dict[str, Any]) -> str:
    principal = operation_service._text(identity.get("principal"))
    if not principal:  # authenticate_node 已保证，这里只是不变量兜底
        raise ApiError("auth.required", "节点身份缺少主体标识，不能上报维护进度")
    return principal


def _node_actor(identity: dict[str, Any]) -> dict[str, Any]:
    """审计主体：账号前缀 `node:` 标明这是节点身份而不是用户（「区分主体类型」）。"""
    principal = _node_principal(identity)
    return {"account": f"node:{principal}", "name": principal, "role": "node"}


def _instance_key(value: Any) -> str:
    """安装实例标识的比较键：去横线、去空白、小写。

    `dfc_node_installation.instance_id` 是本平台生成的带横线 UUID，而节点侧
    `<root>/ownership.json` 记的是 32 位十六进制，两者必须归一后才能比。
    """
    return operation_service._text(value).strip().replace("-", "").lower()


async def record_local_event(
    conn: Any,
    *,
    identity: dict[str, Any],
    node_id: str,
    operation_id: str,
    payload: Any,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """节点身份上报一条进度事件（契约 §9.13.1：绑定本 node/operation 的 report 身份）。

    与 super 人工补录（`operation_service.record_event`）同口径——字段白名单、幂等
    （同 event_id 同内容 202、异内容 409）、`delayed` 派生、状态推进规则一致；区别只有
    两点：只承接 OS 维护动作（install / stop / uninstall）的进度，事实写进
    `reported_by`（节点主体）；没有领取绑定，只核对安装归属。
    """
    principal = _node_principal(identity)
    body = operation_service._require_object(payload)
    operation_service._reject_forbidden(body)

    event_id = operation_service._uuid_field(body, "event_id")
    status = operation_service._enum_field(body, "status", operation_service.EVENT_STATUSES)
    step_id = operation_service._opt_text(body, "step_id")
    component = operation_service._opt_text(body, "component")
    action = operation_service._opt_text(body, "action")
    occurred_at = operation_service._time_field(body, "occurred_at", required=True)
    started_at = operation_service._time_field(body, "started_at")
    finished_at = operation_service._time_field(body, "finished_at")
    result_text = operation_service._opt_text(body, "result")
    safe_error_code = operation_service._opt_text(body, "safe_error_code", limit=120)
    safe_error_message = operation_service._opt_text(body, "safe_error_message")
    delayed_flag = operation_service._bool_field(body, "delayed")
    # 契约 §9.13.1：本机上报进度必须带安装实例与本次启动标识，否则无法证明
    # 「这条进度来自平台登记的那个安装、那一次启动」。report 身份没有执行权，
    # 它的进度走 operation_service.record_event（人工补录口径）。
    instance_id = operation_service._opt_text(body, "instance_id", limit=64)
    boot_id = operation_service._opt_text(body, "boot_id", limit=64)
    if not instance_id or not boot_id:
        raise operation_service._invalid(
            "本机上报进度必须带上安装实例与本次启动标识："
            "缺少就无法证明这条进度来自平台登记的那个安装、那一次启动"
        )
    if started_at is not None and finished_at is not None and finished_at < started_at:
        raise operation_service._invalid("finished_at 不能早于 started_at")

    operation = await _one(conn, _LOCAL_OP_LOCK_SQL, (operation_id, node_id))
    if operation is None:
        raise ApiError(
            "node.operation_not_found", f"节点 {node_id} 下没有维护操作 {operation_id}"
        )
    kind = operation_service._text(operation.get("kind"))
    if kind not in OS_KINDS:
        raise ApiError(
            "node.operation_conflict",
            f"维护操作 {operation_id}（{kind or '未知类型'}）不是 OS 维护动作，"
            "节点身份不能上报它的进度",
        )

    # 契约 :1700：没有领取绑定。上报只要求证明「这条进度来自平台登记的那个安装实例」——
    # 安装归属在节点登记时固定，与受理时冻结的归属一致；对不上就拒绝，绝不接受换一个实例接着报。
    installation = await operation_service._load_installation(conn, node_id)
    registered_instance = operation_service._text((installation or {}).get("instance_id"))
    if registered_instance and _instance_key(registered_instance) != _instance_key(instance_id):
        raise ApiError(
            "node.operation_conflict",
            f"维护操作 {operation_id} 的安装归属与本次上报的安装实例不一致；"
            "只有一个安装实例可以上报本机维护进度",
        )

    step_name = step_id or ""
    if step_id:
        try:
            validate_progress(
                kind=kind,
                step_id=step_id,
                component=component or "",
                action=action or "",
                result=status,
            )
        except ExecutorError as exc:
            raise operation_service._invalid(str(exc)) from None
    elif component or action:
        raise operation_service._invalid(
            "整体进度事件（不带 step_id）不能声明 component / action：组件与动作只属于固定步骤"
        )

    existing = await _one(
        conn,
        f"SELECT {operation_service._EVENT_COLUMNS} FROM dfc_node_operation_event"
        " WHERE operation_id = %s AND id = %s",
        (operation_id, event_id),
    )
    if existing is not None:
        same = operation_service._same_content(
            existing,
            step_name=step_name,
            status=status,
            occurred_at=occurred_at,
            component=component,
            action=action,
            started_at=started_at,
            finished_at=finished_at,
            result_summary=result_text,
            safe_error_code=safe_error_code,
            safe_error_message=safe_error_message,
        )
        if same:
            seq = await operation_service._event_seq_of(
                conn, operation_id, existing["received_at"], event_id
            )
            return 202, {
                "operation_id": operation_id,
                "event_id": event_id,
                "event_seq": seq,
                "received_at": operation_service._ts(existing["received_at"]),
                "state": operation_service._text(operation.get("state")),
                "revision": int(operation.get("revision") or 0),
            }
        raise ApiError(
            "node.operation_conflict",
            f"事件号 {event_id} 已记录，但本次内容与已记录的不一致"
            "（步骤/状态/发生时间/失败原因不同）",
        )

    current_state = operation_service._text(operation.get("state"))
    if current_state in operation_service.TERMINAL_STATES:
        raise ApiError(
            "node.operation_conflict",
            f"维护操作 {operation_id} 已结为 {current_state}，新的进度事件不再改写已结结果"
            "（若结果实际不明，请登记一条新的维护操作并说明原因）",
        )

    received_at = timeutil.utcnow()
    derived_delayed = (
        received_at - occurred_at
    ).total_seconds() > operation_service.DELAYED_SECONDS
    if delayed_flag is not None and delayed_flag != derived_delayed:
        raise operation_service._invalid(
            "delayed 是派生量，不能由上报方改写（与实际接收延迟不一致）"
        )

    try:
        await _exec(
            conn,
            LOCAL_EVENT_INSERT_SQL,
            (
                operation_id,
                event_id,
                step_name,
                status,
                occurred_at,
                received_at,
                principal,
                None,
                safe_error_code,
                safe_error_message,
                component or None,
                action or None,
                started_at,
                finished_at,
                result_text,
                operation_id,
                derived_delayed,
                operation_service._event_digest(
                    operation_id=operation_id,
                    event_id=event_id,
                    step_name=step_name,
                    status=status,
                    occurred_at=occurred_at,
                    component=component or None,
                    action=action or None,
                    started_at=started_at,
                    finished_at=finished_at,
                    result_summary=result_text,
                    safe_error_code=safe_error_code,
                    safe_error_message=safe_error_message,
                ),
            ),
        )
    except pg_errors.UniqueViolation:
        raise ApiError(
            "node.operation_conflict",
            f"事件号 {event_id} 刚被另一请求登记，内容与本次不同，请重新读取后补报",
        ) from None

    if step_name:
        await _exec(
            conn,
            "UPDATE dfc_node_operation SET revision = revision + 1,"
            " state = CASE WHEN state = 'awaiting_report' THEN 'running' ELSE state END,"
            " started_at = COALESCE(started_at, %s), last_received_at = %s WHERE id = %s",
            (occurred_at, received_at, operation_id),
        )
    else:
        terminal = status in operation_service.TERMINAL_STATES
        await _exec(
            conn,
            "UPDATE dfc_node_operation SET revision = revision + 1, state = %s,"
            " started_at = COALESCE(started_at, %s), last_received_at = %s,"
            " finished_at = COALESCE(finished_at, %s),"
            " safe_error_code = COALESCE(safe_error_code, %s) WHERE id = %s",
            (
                status,
                occurred_at,
                received_at,
                (finished_at or occurred_at) if terminal else None,
                safe_error_code,
                operation_id,
            ),
        )

    updated = await _one(conn, _LOCAL_OP_SQL, (operation_id,))
    seq = await operation_service._event_seq_of(conn, operation_id, received_at, event_id)
    detail = (
        f"{node_id} operation={operation_id} event={event_id}"
        f" step={step_name or '(操作整体)'} status={status}"
    )
    if component:
        detail += f" component={component}"
    if action:
        detail += f" action={action}"
    if result_text:
        detail += f" result={result_text}"
    if safe_error_code:
        detail += f" error={safe_error_code}"
    await audit_service.record_for(
        db=None,
        user=_node_actor(identity),
        action="节点本机报告维护进度",
        target=detail,
        ip=ip or "",
        conn=conn,
    )
    return 202, {
        "operation_id": operation_id,
        "event_id": event_id,
        "event_seq": seq,
        "received_at": operation_service._ts(received_at),
        "state": operation_service._text((updated or operation).get("state")),
        "revision": int((updated or operation).get("revision") or 0),
    }
