"""`dfc-monitor`：服务主机上的控制进程监护入口（部署与运维 §2.1、§5.2）。

管什么
------
只监管四个**控制**进程，命令闭集（与 `deploy/systemd/` 里的单元一一对应）：

======================  ==========================================
角色                    拉起命令
======================  ==========================================
``api``                 ``python -m dfc.app``
``sched``               ``python -m dfc.cli.scheduler``
``resource``            ``python -m dfc.cli.resource``
``node``                ``python -m dfc.cli.node_agent``
======================  ==========================================

**不监管** PostgreSQL、NATS、worker、reporter：前两者不是本进程拉起的（PG 由 OS 管、
NATS 由节点的 `dfc-servicectl` 管），worker/reporter 是节点侧常驻程序，控制面这边没有
它们的生命周期（`docs/design/部署与运维.md:12`）。要管它们得另有入口，不在这里假装管了。

数据库存活上报（设计缺口补位）
------------------------------
不重启、不接管 PG，但**要让人看得见它死没死**：monitor 从自己的角色 env 文件
``dfc-monitor.env`` 读取 ``DFC_DB_DSN``（Linux 默认 ``/etc/dfc/dfc-monitor.env``，
Windows 默认 ``C:\\ProgramData\\dfc\\etc\\dfc-monitor.env``，可用
``DFC_MONITOR_ENV_FILE`` 覆盖），再每轮巡检用一条独立短连接执行 ``SELECT 1``，
把结果写进 ``public.dfc_dependency_status``（组件名 ``postgresql``，只留最近一次
事实 + 证据版本，不存时间序列）。DSN 是 monitor 唯一允许持有的业务 secret，
且只授予专用最小权限身份（见 ``deploy/pg/dfc_monitor_role.sql``），**不放进
进程参数**；``--dsn`` 仅为兼容旧部署保留，已不推荐。

- 成功：``liveness=alive``、``readiness=ready``、``quality=valid``、``checked_at=本次时刻``；
- 失败：``liveness/readiness=unknown``、``quality=unknown``、写 ``quality_reason``，
  **``checked_at`` 保留上一次成功时刻**（旧时间不冒充当前），只推进 ``received_at``；
- 连不上库时写不进去：只记一条 ``monitor_dependency`` 事件，表里保留上次事实；
- 没配 DSN（角色 env 文件与环境变量都没有）就整段跳过（monitor 可以不管数据库，
  行为与旧版一致）。

同一条连接顺带上报 **monitor 自己**的组件状态：写 ``public.dfc_component_status``
（``scope='service'``、``component='dfc-monitor'``、``evidence_source='self'``），
``liveness=alive``（能探测就说明本进程活着），``readiness`` 取探测结果
（成功 ``ready`` / 失败 ``not_ready`` + ``reason_code='dependency_unavailable'``）。
否则系统状态页里第 5 个控制永远显示「未启动」——那只是 monitor 没有库连接，不是它没跑。

``--no-supervise``：只做「探测 + 自报」，**不拉起**四个控制（四个控制由人工或
systemd 起的机器上用这个模式，避免同机双份监管）。默认行为不变，仍是四控制监护。

每角色附加 argv
----------------
四个控制的模块入口是闭集（``MODULES``），但各自的开关并不相同：``resource`` 的
采样间隔默认 300s，而角色租约 TTL 只有 90s（``dfc/cli/common.py`` 的
``DEFAULT_LEASE_SECONDS``），不显式 ``--interval 60`` 就会在正常运行时丢租约。
因此 ``ROLE_ARGS`` 给每个角色一份默认附加 argv，``DFC_MONITOR_ROLE_ARGS`` 可以
覆盖（格式 ``role=--flag value;role=...``，只接受 ``ROLE_ARG_FLAGS`` 里列出的
开关；省略某角色表示用它自己的默认值）。默认值不影响既有调用方：不传时
``control_argv`` 仍然只返回 ``(python, "-m", module)``。

DSN 放角色 env 文件而不是进程参数，既避免口令出现在 ``ps``/``wmic`` 的命令行里，
也让四个控制子进程不继承它（``monitor_child_environment`` 只保留监控前缀变量，
``DFC_DB_DSN`` 会被剥掉）。因此 monitor 的环境允许且只允许 ``DFC_DB_DSN`` 这
一个业务 secret；``DFC_SECRET_KEY`` 等主密钥仍然禁止，因为探测数据库不需要、
也不应该拿到它们。这条探测只上报，不参与「该不该重启控制」的判定。

怎么判定「该重启」
------------------
1. 只看**进程存活**：`poll()` 返回非 `None` 才算退出。进程活着但业务还没 ready
   （等 NATS、等 PG、等迁移）**不算退出**，不重启、不计崩溃 —— 这正是设计 §2.1
   「控制退出」一栏要求的语义。
2. 没吞子进程退出码：退出码原样进 `monitor_exit` 事件的 ``exit_code`` 字段和日志，
   ``action`` 字段说明下一步（``restart`` / ``stop`` / ``abandon``）。
3. **有界退避**：第 n 次连续崩溃后等 ``min(60s, 2s × 2^(n-1))`` 再拉起，
   2/4/8/16/32/60/60… 秒；跑满 ``--stable-seconds``（默认 60s）之后再崩，
   之前的计数清零（稳定运行过就不是「崩溃循环」）。
4. 退出码 0 视为**正常退出**（收到信号、配置错误自行退出等）：记一条 `monitor_exit`
   + 原因，不重启 —— 一直重启一个「自己会干净退出」的进程只会刷日志。
   `--max-failures N` 可以给崩溃循环设硬上限，超过就不再拉起并记 `monitor_abandoned`，
   让 SRE 在报警里看见「monitor 已经放弃」，而不是静默地无限重启。

看护日志字段
------------
每条事件都带 ``ts / level / logger / msg``（`common.setup_logging` 的 `JsonFormatter`）
以及 ``node_id / role / instance / pid``（`docs/design/可观测性.md` §3 的最低字段要求）。
``instance`` 取 ``<role>@<host>:<pid>``，与各控制自己 emit 的实例 id 同口径，可直接对齐。

`--once` 是**干跑**
------------------
不拉起任何进程，只把「这一轮会做什么」算出来（每个角色一行 `monitor_plan`
加一条 `monitor_report`）然后退出。这样退避/计数/日志字段都能在单测里直接断言，
不需要真的起四个解释器，也不会在 CI 里连上真实数据库。

给了 DSN（角色 env 文件或兼容的 `--dsn`）时例外：除干跑计划外还会真探一次
依赖库、自报 monitor 心跳（`--once` 的部署自检，以及 `--once --no-supervise`
的「只上报不起进程」用法）；`--no-supervise` 下连计划行都不出，只上报。

与其他监管者的关系（重要）
------------------------
`deploy/systemd/` 里四个控制各有自己的单元，`Restart=on-failure` 已经会重启它们。
**同机不要同时用 systemd 的 `Restart=` 和本入口管同一个控制**，否则一次崩溃会被
重启两次、退避算两套。二选一：

- 按单元托管（推荐，能按角色单独 `systemctl status`）：四个单元 + systemd 的 `Restart=`；
- 单进程托管全部控制：只跑 `dfc-monitor`，四个控制由它拉起。

本入口 import `dfc.cli.common`（连带 psycopg），因为它跑在服务主机上、用的就是
`/opt/dfc/.venv` 那个解释器；节点侧的 `dfc-servicectl` 不依赖它。
"""

from __future__ import annotations

import argparse
import itertools
import logging
import math
import ntpath
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Protocol, Sequence

import psycopg
from psycopg.rows import dict_row

from dfc import config
from dfc.cli import common, preflight
from dfc.common import timeutil

from dfc.services.monitor.components import (
    NODE_COMPONENT_INTERVAL_SECONDS,
    component_scanner_id,
    page_summary,
    plan_component_page,
)
from dfc.services.monitor.alerts import (
    PLATFORM_BUDGET_EXCEED_THRESHOLD,
    PLATFORM_FACTS_INTERVAL_SECONDS,
    PLATFORM_RECOVERY_THRESHOLD,
    PLATFORM_SAMPLE_FRESH_SECONDS,
    CapacityAlertGate,
    ConsecutiveRuleGate,
    SamplerChannelGate,
    service_log_capacity_hook,
)
from dfc.services.monitor.facts import read_platform_facts
from dfc.services.system import maintenance
from dfc.services.system.alert_targets import (
    probe_backup_chain,
    probe_host_budget,
    probe_identity,
    probe_snapshot,
)
from dfc.services.system.alerts import clean_exit_code, expected_stop_authorized
from dfc.services.monitor.write import (
    BACKUP_CHAIN_TARGET_ID,
    DEPENDENCY_TARGET_ID,
    HOST_BUDGET_RESOURCE_EXEC_SLOTS,
    NODE_COMPONENT_PAGE_LIMIT,
    PLATFORM_MONITORING_REVISION,
    PLATFORM_RULES,
    PLATFORM_RULE_VERSION,
    SAMPLER_CHANNELS,
    end_component_monitoring,
    host_budget_target,
    identity_target,
    next_component_page,
    platform_control_target_id,
    sampler_target,
    write_component_health,
    write_platform_health,
)

#: 日志与 `logs/<service>.log` 用的服务名。
SERVICE = "dfc-monitor"
# 依赖探测的连续证据阈值：Supervisor 判定；写者只消费判定结果。
DEPENDENCY_FAILURE_THRESHOLD = 3
DEPENDENCY_RECOVERY_THRESHOLD = 2
DEPENDENCY_OBSERVATION_TIMEOUT_SECONDS = 180.0

#: §6.3「任一上述目标的采样/监管通道」的三条通道名（与
#: ``write.SAMPLER_CHANNELS`` 逐字一致；target_id 由 ``sampler_target`` 拼）。
PLATFORM_SAMPLER_DEPENDENCY_CHANNEL = "dependency_probe"
PLATFORM_SAMPLER_COMPONENT_CHANNEL = "node_component_scan"
PLATFORM_SAMPLER_FACTS_CHANNEL = "platform_facts"


log = logging.getLogger(SERVICE)

#: 监管的控制角色（顺序即日志顺序，无业务含义）。
CONTROLS: tuple[str, ...] = ("api", "sched", "resource", "node")

#: 角色 → 模块入口。闭集：不拼任意命令，也不接外部传入的命令行。
MODULES: dict[str, str] = {
    "api": "dfc.app",
    "sched": "dfc.cli.scheduler",
    "resource": "dfc.cli.resource",
    "node": "dfc.cli.node_agent",
}

#: 角色 → 默认附加 argv（模块自己的开关，闭集校验见 `ROLE_ARG_FLAGS`）。
#: `resource` 的采样间隔默认 300s，晚于角色租约 90s TTL 的续租点
#: （`dfc/cli/common.py` 的 `DEFAULT_LEASE_SECONDS`），必须以 60s 运行。
ROLE_ARGS: dict[str, tuple[str, ...]] = {
    "resource": ("--interval", "60"),
}

#: 允许通过 `DFC_MONITOR_ROLE_ARGS` 覆盖的开关：只放行本模块自己的非秘密开关，
#: 不放行 `--dsn` 之类能把凭据带进 argv 的开关（argv 里不许出现口令）。
#: `node` 的两个开关是 2026-12-04 登记（部署与运维 §5.1 与差异文档 task-57）：
#: 受监管 node 只有拿到固定执行器开关才能在 Windows→WSL 安装里执行固定 OS 动作。
ROLE_ARG_FLAGS: dict[str, frozenset[str]] = {
    "resource": frozenset({"--interval"}),
    "node": frozenset({"--execute-os-operations", "--known-hosts"}),
}

#: 白名单开关的取值类型：`positive_int`（正整数秒）、`bool`（裸开关，出现即 true）、
#: `absolute_path`（绝对路径；仅非秘密路径）。`parse_role_args` 只接受
#: `--flag <值>` 两个 token 的写法（bool 除外，它是单 token），
#: `--interval=60` 或位置参数一律拒绝。
ROLE_ARG_SPEC: dict[str, dict[str, str]] = {
    "resource": {"--interval": "positive_int"},
    "node": {
        "--execute-os-operations": "bool",
        "--known-hosts": "absolute_path",
    },
}

#: 覆盖 `ROLE_ARGS` 的环境变量：`role=--flag value;role=...`（分号分隔，
#: 值里可以有空格；省略某角色表示用它自己的默认值）。
ROLE_ARGS_ENV = "DFC_MONITOR_ROLE_ARGS"

#: 巡检间隔（秒）。比退避小一个量级，够及时也在 pgrep 级别不吵。
DEFAULT_INTERVAL = 5.0

#: 退避首项与上限（秒）。
BACKOFF_BASE_SECONDS = 2.0
BACKOFF_CAP_SECONDS = 60.0

#: 跑满这么久才算「稳定」，之前的崩溃计数清零。
STABLE_SECONDS = 60.0

#: 控制服务「恢复」要的**连续就绪证据**次数（可观测性 §6.3：恢复须新进程身份核实
#: 且连续 2 次服务就绪证据通过）。单次就绪只算 `starting`——活着并跑满
#: `stable_seconds` 只证明进程没退出，不证明服务真的能服务。
READY_STREAK = 2

#: 两次就绪采样之间的最小间隔（秒）。自报心跳是 15s，同一轮重复读不算第二次证据；
#: 与巡检粒度（5s）错开，避免把一次心跳当两次。
READY_SAMPLE_SECONDS = 15.0

#: 就绪证据的新鲜度上限（秒）：超过这个值当「没有证据」，不收口也不判有罪。
READY_EVIDENCE_MAX_AGE_SECONDS = 180.0

#: 控制角色 → `dfc_component_status.component`（与 `self_status.SELF_COMPONENTS` 同名）。
CONTROL_COMPONENTS = {
    "api": "dfc-api",
    "sched": "dfc-scheduler",
    "resource": "dfc-resource",
    "node": "dfc-node",
}

#: 该角色最新自报的组件事实：只取登记为服务的那一行（库侧唯一索引保证最多一行）。
_CONTROL_STATUS_SQL = """
SELECT instance_id, liveness, readiness, quality, received_at
  FROM public.dfc_component_status
 WHERE scope = 'service' AND component = %s
"""

#: 退出码：0 正常；5 = 有控制已被放弃重启（与 `common.EXIT_*` 不冲突）。
#: 触发条件有二：受监管的控制**全部**被放弃 → 常驻循环立即以 5 退出（已无监管对象，
#: 空转只会掩盖故障，服务管理器需要看到失败）；或收到停止信号时**仍有**控制处于放弃态
#: → 正常退出但以 5 报「本次运行不健康」。
EXIT_BACKOFF = 5

#: 巡检循环里等停止信号的粒度（秒）。
POLL_STEP_SECONDS = 0.2

#: monitor 自己退出时，等子进程收敛的宽限（秒）。
STOP_GRACE_SECONDS = 10.0


class ChildProcess(Protocol):
    """够用的子进程协议：只要求「能问 pid、能问是否退出、能请求终止」。"""

    @property
    def pid(self) -> int: ...

    def poll(self) -> int | None: ...

    def terminate(self) -> None: ...


class SubprocessChild:
    """真实子进程：独立解释器进程，标准输入接 `DEVNULL`。

    - `stdin=DEVNULL`：控制进程不该读控制台，也不该和 monitor 抢 stdin；
    - `stdout`/`stderr` 继承：控制自己 emit 的结构化事件直接进同一个 journal；
    - 环境变量继承单元环境（`EnvironmentFile` 已由 systemd 注入），这里不裁剪，
      否则控制反而拿不到 DSN —— monitor 不做环境隔离，隔离是 `servicectl` 的事。
    """

    def __init__(
        self,
        argv: Sequence[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._proc = subprocess.Popen(
            list(argv),
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            env=dict(env) if env is not None else os.environ.copy(),
        )

    @property
    def pid(self) -> int:
        return int(self._proc.pid)

    def poll(self) -> int | None:
        return self._proc.poll()

    def terminate(self) -> None:
        self._proc.terminate()


def backoff_seconds(
    failures: int,
    *,
    base: float = BACKOFF_BASE_SECONDS,
    cap: float = BACKOFF_CAP_SECONDS,
) -> float:
    """连续失败 `failures` 次后应当等待的秒数（0 次 = 0，指数增长、封顶）。

    指数项要**先判封顶**再算：`2.0 ** (failures - 1)` 在 `failures=1025` 时直接抛
    `OverflowError`，而结果本来就会被 `cap` 挡住。`--max-failures 0`（不限次数）下
    这是真能走到的路径 —— 控制进程崩了一千多次以后，monitor 自己会被这个异常打断，
    重启循环停摆。封顶之内的取值与原来的式子逐值相同。
    """

    if failures <= 0:
        return 0.0
    if base > 0.0 and cap > 0.0:
        ratio = cap / base
        if not math.isfinite(ratio) or ratio <= 1.0:
            return float(cap)  # 第一档就已经够到封顶（或 base 小到 ratio 溢出）
        # `base * 2**(failures-1) >= cap` 的临界次数：到这一步就直接返回封顶值，
        # 不再把指数算出来（那里会溢出）。
        steps_to_cap = math.ceil(math.log2(ratio))
        if failures - 1 >= steps_to_cap:
            return float(cap)
    return float(min(cap, base * (2.0 ** (failures - 1))))


def _is_absolute_path(value: str) -> bool:
    """Windows 与 POSIX 两种绝对路径都认（monitor 在目标主机上跑，测试在任一宿主上都成立）。"""

    return bool(value) and (os.path.isabs(value) or ntpath.isabs(value))


def _check_absolute_path(role: str, name: str, value: str) -> None:
    """`--known-hosts` 这类路径开关只接受绝对路径，且不许带逗号/控制字符。"""

    if not _is_absolute_path(value):
        raise config.ConfigError(
            f"{ROLE_ARGS_ENV} 的 {role} {name} 必须是绝对路径，当前为 {value!r}"
        )
    if "," in value or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise config.ConfigError(
            f"{ROLE_ARGS_ENV} 的 {role} {name} 不能含逗号或控制字符，当前为 {value!r}"
        )


def parse_role_args(value: str | None) -> dict[str, tuple[str, ...]]:
    """解析 `DFC_MONITOR_ROLE_ARGS`：`role=--flag value;role=...`。

    省略某角色表示用它自己的默认值。这里做**结构解析**（`shlex` 切成 argv，
    不经过 shell），不做 shell 展开；反斜杠按字面量保留（Windows 路径不被当转义
    吃掉），但引号仍可用于值里带空格。角色必须在闭集 `CONTROLS` 里，开关必须在
    `ROLE_ARG_FLAGS` 里，取值必须符合 `ROLE_ARG_SPEC` 登记的类型：

    - ``positive_int``：``--flag <正整数秒>``；
    - ``bool``：裸开关，出现即 true，**不接受** ``--flag=true``；
    - ``absolute_path``：``--flag <绝对路径>``，非空、不含逗号/控制字符。

    未知/重复角色、白名单外/重复开关、位置参数、缺值、空值、``--flag=value``
    合写（bool 的 ``=…`` 也拒绝）、非法数值/路径一律抛 `config.ConfigError`，
    在启动阶段失败，而不是静默退回默认间隔（`resource` 默认 300s 会丢 90s 租约）。
    """

    if value is None or not value.strip():
        return {}
    parsed: dict[str, tuple[str, ...]] = {}
    seen_roles: set[str] = set()
    for entry in value.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        role, sep, raw = entry.partition("=")
        role = role.strip()
        if not sep or not role:
            raise config.ConfigError(
                f"{ROLE_ARGS_ENV} 语法错误：{entry!r}（应为 role=--flag value）"
            )
        if role not in MODULES:
            raise config.ConfigError(
                f"{ROLE_ARGS_ENV} 含未知控制角色：{role}"
                f"（只有 {'、'.join(CONTROLS)}）"
            )
        if role in seen_roles:
            raise config.ConfigError(f"{ROLE_ARGS_ENV} 重复指定角色：{role}")
        seen_roles.add(role)
        raw = raw.strip()
        if not raw:
            raise config.ConfigError(f"{ROLE_ARGS_ENV} 的 {role} 没有给开关")
        # 反斜杠按字面量保留：Windows 的 `C:\ProgramData\...` 不能被 shlex 当转义。
        lexer = shlex.shlex(raw, posix=True)
        lexer.whitespace_split = True
        lexer.escape = ""
        lexer.commenters = ""
        try:
            tokens = list(lexer)
        except ValueError as exc:
            raise config.ConfigError(
                f"{ROLE_ARGS_ENV} 的 {role} 无法结构化解析：{exc}"
            ) from None
        spec = ROLE_ARG_SPEC.get(role, {})
        allowed = ROLE_ARG_FLAGS.get(role, frozenset())
        argv: list[str] = []
        used: set[str] = set()
        index = 0
        while index < len(tokens):
            token = tokens[index]
            if not token.startswith("--"):
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 含位置参数：{token!r}"
                    "（只接受白名单开关及其值）"
                )
            name, eq, _inline = token.partition("=")
            if name not in allowed:
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 不允许给 {role} 传 {name}"
                    f"（只允许：{'、'.join(sorted(allowed)) or '无'}）"
                )
            kind = spec.get(name, "")
            if eq:
                if kind == "bool":
                    raise config.ConfigError(
                        f"{ROLE_ARGS_ENV} 的 {role} {name} 是裸开关，"
                        "不接受 =… 合写（出现即 true，去掉 =… 即可）"
                    )
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 不接受 {name}=… 合写，"
                    f"请写成 {name} <值>"
                )
            if name in used:
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 重复指定开关：{name}"
                )
            used.add(name)
            if kind == "bool":
                argv.append(name)
                index += 1
                continue
            if index + 1 >= len(tokens):
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 缺少 {name} 的值"
                )
            raw_value = tokens[index + 1]
            if kind == "positive_int":
                if not raw_value.isdigit() or int(raw_value) <= 0:
                    raise config.ConfigError(
                        f"{ROLE_ARGS_ENV} 的 {role} {name} 必须是正整数秒，"
                        f"当前为 {raw_value!r}"
                    )
            elif kind == "absolute_path":
                _check_absolute_path(role, name, raw_value)
            else:
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} {name} 没有登记取值类型"
                )
            argv.extend((name, raw_value))
            index += 2
        if not argv:
            raise config.ConfigError(f"{ROLE_ARGS_ENV} 的 {role} 没有给开关")
        parsed[role] = tuple(argv)
    return parsed


def resolve_role_args(env: Mapping[str, str] | None = None) -> dict[str, tuple[str, ...]]:
    """默认附加 argv（`ROLE_ARGS`）+ `DFC_MONITOR_ROLE_ARGS` 覆盖。"""

    merged = {role: tuple(argv) for role, argv in ROLE_ARGS.items()}
    if env:
        merged.update(parse_role_args(env.get(ROLE_ARGS_ENV)))
    return merged


def control_argv(
    role: str, *, python: str | None = None, extra: Sequence[str] = ()
) -> tuple[str, ...]:
    """角色 → 拉起命令（闭集，非白名单角色直接报错）。

    `extra` 是该角色模块自己的附加开关（见 `ROLE_ARGS`）。默认空，所以不传时
    仍然是 `(python, "-m", module)` 这一既有口径，调用方显式传入才追加。
    """

    try:
        module = MODULES[role]
    except KeyError:
        raise ValueError(
            f"未知控制角色：{role}（只有 {'、'.join(CONTROLS)}）"
        ) from None
    return (python or sys.executable, "-m", module, *tuple(extra))


def state_instance(role: str, pid: int | None) -> str:
    """`<role>@<host>:<pid>`；还没拉起时 pid 位写 `-`，与 `common.instance_id` 同口径。"""

    return f"{role}@{socket.gethostname()}:{pid if pid is not None else '-'}"


def _as_utc(value: Any) -> Any:
    """把 PG 回来的时间统一成 UTC 再交给 `timeutil.fmt`（它负责转 +08:00 展示）。

    无时区的时间按 UTC 解释：库里这一列是 TIMESTAMPTZ，psycopg 回带 tzinfo，
    这里只是兜底，与 `dfc/services/system/components.py:_as_utc` 同口径。
    """

    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# 依赖数据库存活探测（设计缺口：契约 §9.17 目前没有依赖组件状态口径）
# ---------------------------------------------------------------------------

#: 状态表里的组件名：与 `/readiness` 的 `dependencies.postgresql` 同口径，全小写。
DEPENDENCY_COMPONENT = "postgresql"

#: 写入 `dfc_dependency_status.evidence_source` 的来源标识（谁探的）。
DEPENDENCY_SOURCE = "monitor"

#: 探测语句：只证明「连得上且能执行查询」，不读业务数据、不加锁、不留事务。
DEPENDENCY_PROBE_SQL = "SELECT 1"

#: 探测短连接的建连超时（秒）：探测必须远快于巡检间隔，不能把一轮巡检拖住。
DEPENDENCY_CONNECT_TIMEOUT = 3

#: 探测失败时写进 `quality_reason` 的稳定原因码（细节只进事件日志，不入库/不回传）。
DEPENDENCY_FAILED_REASON = "probe_failed"

#: 依赖采集间隔（秒）：控制巡检可以 5s 一轮，依赖事实默认 60s 采一次即可。
DEPENDENCY_INTERVAL_SECONDS = 60.0

#: 探测语句与容量查询的单次语句上限（毫秒）。契约 §9.17.2 的采集预算是「单次 ≤1s」；
#: 本机实测 `pg_database_size`（~15MB 库）要 1.2–3.7s（2026-12-04，见差异文档），
#: 硬压 1s 会让容量恒判失败，所以默认给 5000ms，并留 `DFC_DEPENDENCY_STORAGE_TIMEOUT_MS`
#: 让能满足预算的部署收紧到 1000。基本连接探测只跑 `SELECT 1`，1s 足够。
DEPENDENCY_QUERY_TIMEOUT_MS = 1000
DEPENDENCY_STORAGE_TIMEOUT_MS = int(
    os.environ.get("DFC_DEPENDENCY_STORAGE_TIMEOUT_MS", "5000")
)

#: 容量采集的唯一口径（契约 §9.17.2）：当前登记控制数据库的
#: `pg_database_size(current_database())` 字节数；不采主机磁盘/剩余空间/WAL/备份总量，
#: 也不跨库合计。
DEPENDENCY_STORAGE_SQL = "SELECT pg_database_size(current_database()) AS storage_bytes"

#: 本进程的生产者实例标识：`monitor@host:pid#随机后缀` —— 进程一重启就变，
#: 于是「同一实例」的判定不会被 pid 复用骗过。
_PRODUCER = f"{state_instance('monitor', os.getpid())}#{uuid.uuid4().hex[:8]}"

#: 冻结尝试序号：同代次内严格单调。重启后代次 +1、序号从 1 重来，
#: 两者合起来（先比代次、再比序号）仍保证库里的事实只向前走。
_PRODUCER_SEQ = itertools.count(1)

#: 单飞：上一轮采集还没结束就跳过本轮，不排队、不积压（契约 §9.17.2）。
_DEPENDENCY_LOCK = threading.Lock()

#: 读本组件当前事实的列：登记代次、重投/迟到判定都只看这一行，不建历史序列。
_DEPENDENCY_READ_COLUMNS = """
    component, liveness, readiness, checked_at, last_success_at, received_at,
    evidence_source, quality, quality_reason, evidence_revision, attempt_id,
    producer, producer_generation, producer_seq, attempt_count, success_count,
    storage_bytes, storage_checked_at, storage_received_at, storage_quality,
    storage_reason, storage_revision, storage_attempt_id, storage_seq
"""
_DEPENDENCY_SELECT = (
    f"SELECT {_DEPENDENCY_READ_COLUMNS}"
    "  FROM public.dfc_dependency_status"
    " WHERE component = %s"
)

#: 一次尝试的写入（契约 §9.17.2 的「尝试与事实」协议，列见 `delta.sql` §14）。
#:
#: - ``received_at``/``storage_received_at`` 一律库侧 ``now()``（落库时刻），
#:   ``checked_at``/``storage_checked_at`` 用探测发起时刻，不用进程时钟冒充落库时刻。
#: - ``WHERE`` 子句就是「迟到者不覆盖」：代次更大，或同代次序号更大才接受；
#:   被拒绝时 ``RETURNING`` 无行，调用方再读一次区分「同身份重投」与「迟到尝试」。
#: - 每次被接受的尝试（**含失败**）都推进 ``evidence_revision`` 与
#:   ``storage_revision``（2026-12-04 裁决：失败也是新事实，不让修订停在旧值）；
#:   被拒绝的尝试不会走到 SET 求值，因此不会白烧序列。
#: - ``last_success_at`` 只在成功时前进，失败保留旧值；从未成功就是 NULL。
#: - 容量失败只把 ``storage_*`` 置 unknown/probe_failed 并清空字节数，绝不用旧成功值
#:   冒充当前容量，也不影响 liveness/readiness（两者是独立事实）。
_DEPENDENCY_UPSERT = """
INSERT INTO public.dfc_dependency_status
    (component, liveness, readiness, checked_at, last_success_at, received_at,
     evidence_source, quality, quality_reason, attempt_id, producer,
     producer_generation, producer_seq, attempt_count, success_count,
     storage_bytes, storage_checked_at, storage_received_at,
     storage_quality, storage_reason, storage_attempt_id, storage_seq)
VALUES (%s, %s, %s, %s, %s, now(),
        %s, %s, %s, %s, %s,
        %s, %s, 1, %s,
        %s, %s, now(),
        %s, %s, %s, %s)
ON CONFLICT (component) DO UPDATE SET
    liveness = EXCLUDED.liveness,
    readiness = EXCLUDED.readiness,
    checked_at = EXCLUDED.checked_at,
    last_success_at = COALESCE(
        EXCLUDED.last_success_at, public.dfc_dependency_status.last_success_at
    ),
    received_at = EXCLUDED.received_at,
    evidence_source = EXCLUDED.evidence_source,
    quality = EXCLUDED.quality,
    quality_reason = EXCLUDED.quality_reason,
    attempt_id = EXCLUDED.attempt_id,
    producer = EXCLUDED.producer,
    producer_generation = EXCLUDED.producer_generation,
    producer_seq = EXCLUDED.producer_seq,
    attempt_count = public.dfc_dependency_status.attempt_count + 1,
    success_count = public.dfc_dependency_status.success_count + EXCLUDED.success_count,
    evidence_revision = nextval('public.dfc_dependency_status_revision_seq'),
    storage_bytes = EXCLUDED.storage_bytes,
    storage_checked_at = EXCLUDED.storage_checked_at,
    storage_received_at = EXCLUDED.storage_received_at,
    storage_quality = EXCLUDED.storage_quality,
    storage_reason = EXCLUDED.storage_reason,
    storage_revision = nextval('public.dfc_dependency_status_revision_seq'),
    storage_attempt_id = EXCLUDED.storage_attempt_id,
    storage_seq = EXCLUDED.storage_seq
WHERE public.dfc_dependency_status.producer_generation IS NULL
   OR public.dfc_dependency_status.producer_generation < EXCLUDED.producer_generation
   OR (public.dfc_dependency_status.producer_generation = EXCLUDED.producer_generation
       AND public.dfc_dependency_status.producer_seq < EXCLUDED.producer_seq)
RETURNING component, liveness, readiness, checked_at, last_success_at, received_at,
    evidence_source, quality, quality_reason, evidence_revision, attempt_id,
    producer_generation, producer_seq, attempt_count, success_count,
    storage_bytes, storage_checked_at, storage_received_at, storage_quality,
    storage_reason, storage_revision
"""

#: 判定「同身份重投」时逐字段比对的事实键（不含修订、接收时刻、计数）。
_FACT_KEYS = (
    "liveness",
    "readiness",
    "evidence_source",
    "quality",
    "quality_reason",
    "storage_bytes",
    "storage_quality",
    "storage_reason",
)

#: 同上，但比较时刻（统一到 UTC）。
_FACT_TIME_KEYS = ("checked_at", "last_success_at", "storage_checked_at")


def _resolve_dependency_generation(conn, producer: str) -> int:
    """探测**之前**核定生产者代次：同实例沿用，换实例（含重启）+1。

    读不到登记（无行 / 无代次 / 读失败）时按首代 1 处理；读失败会向上抛，
    因为「无法核实代次」时按契约不得写。
    """
    row = conn.execute(_DEPENDENCY_SELECT, (DEPENDENCY_COMPONENT,)).fetchone()
    if row is None or row["producer_generation"] is None:
        return 1
    generation = int(row["producer_generation"])
    return generation if row["producer"] == producer else generation + 1


def _same_dependency_fact(row: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
    """同身份重投的判定：事实逐字段相等（时刻统一到 UTC 再比）。"""
    for key in _FACT_KEYS:
        if row[key] != payload[key]:
            return False
    for key in _FACT_TIME_KEYS:
        stored = row[key]
        stored = _as_utc(stored) if stored is not None else None
        if stored != payload[key]:
            return False
    return True


#: monitor 自己的组件行（`dfc_component_status`，`scope='service'`）：与
#: `dfc/services/system/self_status.py::_UPSERT` 同一口径、同一张表，不另开存储。
#: `last_seen_at` 只在 alive 时推进，避免「进程没了却还在续命」。
_COMPONENT_SELF_UPSERT = """
INSERT INTO public.dfc_component_status (
    scope, component, node_id, instance_id, liveness, readiness,
    observed_at, received_at, last_seen_at, evidence_source, quality,
    quality_reason, reason_code, source_boot_id, source_seq
) VALUES (
    'service', %s, NULL, %s, %s, %s,
    %s, %s, %s, 'self', 'valid',
    NULL, %s, NULL, NULL
)
ON CONFLICT (component) WHERE scope = 'service'
DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    liveness = EXCLUDED.liveness,
    readiness = EXCLUDED.readiness,
    observed_at = EXCLUDED.observed_at,
    received_at = EXCLUDED.received_at,
    last_seen_at = CASE
        WHEN EXCLUDED.liveness = 'alive' THEN EXCLUDED.last_seen_at
        ELSE public.dfc_component_status.last_seen_at
    END,
    quality = 'valid',
    quality_reason = NULL,
    reason_code = EXCLUDED.reason_code,
    evidence_revision = nextval('public.dfc_component_status_revision_seq')
-- 与 `self_status.py::_UPSERT` 同一条守卫：退出事实必须针对同一创建身份，
-- 老实例迟到的 `exited` 不许把当前实例写成「已退出」（契约 §9.17.4）。
WHERE public.dfc_component_status.instance_id = EXCLUDED.instance_id
   OR EXCLUDED.liveness <> 'exited'
RETURNING component, liveness, readiness, observed_at, received_at,
    quality, quality_reason, evidence_revision
"""


# ── 平台健康告警（`state_domain = platform_health`）───────────
#
# 规则登记、身份拼装与落库只在 `dfc/services/monitor/write.py`：monitor 角色没有
# `dfc_alert` 任何表权限，只经 `SECURITY DEFINER` 函数
# `public.dfc_platform_health_alert_write(...)` 写，唯一身份由部分唯一约束
# `uq_alert_platform_health_active` 兜底（见 `dfc/store/schema/delta.sql` §12）。
# 本文件上方集中 import 并原样再导出这组名字，Supervisor 与既有测试的入口不变。


def probe_dependency(
    dsn: str,
    *,
    source: str = DEPENDENCY_SOURCE,
    probe_sql: str = DEPENDENCY_PROBE_SQL,
    now: datetime | None = None,
    connect_timeout: int = DEPENDENCY_CONNECT_TIMEOUT,
    report_self: bool = True,
    producer: str | None = None,
    seq: int | None = None,
) -> dict[str, Any] | None:
    """独立短连接探测一次依赖数据库，并把**这一次尝试**作为事实写回。

    行为按契约 §9.17.2（2026-12-04 裁决）：

    - **尝试身份在探测之前冻结**：``attempt_id``（本次尝试唯一）、``producer``（实例，
      默认 `monitor@host:pid#随机后缀`，进程重启即变）、``producer_generation``（先读库中
      登记：同实例沿用、换实例 +1）、``producer_seq``（同代次单调序号）。
    - **一次连接既探测又落库**：`SELECT 1` 证明「连得上且能执行查询」；成功后在同一连接
      上采 ``pg_database_size(current_database())`` 作为容量事实。容量失败只把
      ``storage_*`` 置 unknown/probe_failed，**不动** liveness/readiness。
    - **每个被接受的完成尝试（含失败）都推进 `evidence_revision` 与 `storage_revision`**，
      并刷新 ``checked_at``/``storage_checked_at``/``received_at`` 与尝试/成功计数；
      ``last_success_at`` 只在成功时前进，从未成功就是 NULL（不拿当前时刻补）。
    - **同身份重投**（attempt_id 相同且事实逐字段相同）返回原修订、不改 received_at 与
      计数；**同身份异事实**、**迟到旧代次/旧序号**一律不覆盖（``stale_attempt=True``）。
    - 上一次还没结束就跳过本轮（单飞，不排队）；建连本身失败直接抛异常 —— 那时也写不进
      去，由调用方记事件并保留表里上次事实，绝不伪造一行当前时间。

    返回已落库（或判定为重投/迟到）的那一行加上尝试身份；时间按 ``timeutil.fmt`` 转成
    +08:00 字符串。不返回、不记录 DSN。
    """

    if not _DEPENDENCY_LOCK.acquire(blocking=False):
        return None  # 上一轮还没结束：跳过本轮，不排队
    try:
        return _probe_dependency_once_locked(
            dsn,
            source=source,
            probe_sql=probe_sql,
            now=now,
            connect_timeout=connect_timeout,
            report_self=report_self,
            producer=producer,
            seq=seq,
        )
    finally:
        _DEPENDENCY_LOCK.release()


def _probe_dependency_once_locked(
    dsn: str,
    *,
    source: str,
    probe_sql: str,
    now: datetime | None,
    connect_timeout: int,
    report_self: bool,
    producer: str | None,
    seq: int | None,
) -> dict[str, Any]:
    """`probe_dependency` 的本体（调用方已持有单飞锁，见上）。"""

    observed = now or timeutil.utcnow()
    attempt_id = uuid.uuid4().hex
    producer_name = producer or _PRODUCER
    attempt_seq = int(seq) if seq is not None else next(_PRODUCER_SEQ)

    with psycopg.connect(
        dsn,
        connect_timeout=connect_timeout,
        autocommit=True,
        row_factory=dict_row,
    ) as conn:
        # 代次必须在探测之前核定（读失败就抛，不写）。
        generation = _resolve_dependency_generation(conn, producer_name)
        conn.execute(f"SET statement_timeout = {DEPENDENCY_QUERY_TIMEOUT_MS}")

        started = time.monotonic()
        failure: str | None = None
        try:
            conn.execute(probe_sql)
        except psycopg.errors.QueryCanceled:
            failure = f"{DEPENDENCY_FAILED_REASON}: timed_out"
        except Exception:  # noqa: BLE001 —— 探测失败是事实，不是本函数的异常
            failure = f"{DEPENDENCY_FAILED_REASON}: query_failed"
        duration_ms = round((time.monotonic() - started) * 1000.0, 1)
        healthy = failure is None

        # 容量：独立事实，失败不影响 liveness/readiness，也不用旧值冒充。
        storage_bytes: int | None = None
        storage_reason = "probe_failed"
        storage_started = time.monotonic()
        try:
            conn.execute(f"SET statement_timeout = {DEPENDENCY_STORAGE_TIMEOUT_MS}")
            raw = conn.execute(DEPENDENCY_STORAGE_SQL).fetchone()
            value = None if raw is None else int(raw["storage_bytes"])
            if value is not None and value >= 0:
                storage_bytes = value
                storage_reason = "ok"
        except Exception:  # noqa: BLE001 —— 容量采不到就是未知，绝不编数字
            storage_bytes = None
            storage_reason = "probe_failed"
        storage_duration_ms = round((time.monotonic() - storage_started) * 1000.0, 1)

        payload: dict[str, Any] = {
            "liveness": "alive" if healthy else "unknown",
            "readiness": "ready" if healthy else "unknown",
            "checked_at": observed,
            "last_success_at": observed if healthy else None,
            "evidence_source": source,
            "quality": "valid" if healthy else "unknown",
            "quality_reason": None if healthy else failure,
            "storage_bytes": storage_bytes,
            "storage_checked_at": observed,
            "storage_quality": "valid" if storage_reason == "ok" else "unknown",
            "storage_reason": storage_reason,
        }

        row = conn.execute(
            _DEPENDENCY_UPSERT,
            (
                DEPENDENCY_COMPONENT,
                payload["liveness"],
                payload["readiness"],
                observed,
                payload["last_success_at"],
                source,
                payload["quality"],
                payload["quality_reason"],
                attempt_id,
                producer_name,
                generation,
                attempt_seq,
                1 if healthy else 0,
                storage_bytes,
                observed,
                payload["storage_quality"],
                storage_reason,
                attempt_id,
                attempt_seq,
            ),
        ).fetchone()

        replay = False
        stale_attempt = False
        if row is None:
            # 没写进去：要么是同身份重投（同 attempt_id 且事实相同 → 返回原修订），
            # 要么是迟到/异事实（旧代次、旧序号、或同身份换了结果 → 一律不覆盖）。
            current = conn.execute(_DEPENDENCY_SELECT, (DEPENDENCY_COMPONENT,)).fetchone()
            if current is None:  # pragma: no cover —— 有行才会进 ON CONFLICT
                raise RuntimeError("dependency status vanished during upsert")
            row = current
            replay = current["attempt_id"] == attempt_id and _same_dependency_fact(
                current, payload
            )
            stale_attempt = not replay

        # monitor 自己的组件自报：同一连接、同一时刻，不另开往返。
        # 自报失败（例如老库还没补表）只记在返回值里，不影响依赖状态这条事实。
        self_row: Mapping[str, Any] | None = None
        self_error: str | None = None
        if report_self:
            stamp = timeutil.utcnow()
            try:
                self_row = conn.execute(
                    _COMPONENT_SELF_UPSERT,
                    (
                        SERVICE,
                        state_instance("monitor", os.getpid()),
                        "alive",
                        "ready" if healthy else "not_ready",
                        observed if healthy else None,
                        stamp,
                        stamp,
                        None if healthy else "dependency_unavailable",
                    ),
                ).fetchone()
            except Exception as exc:  # noqa: BLE001 —— 自报失败不能连累依赖状态
                self_error = f"{type(exc).__name__}"[:120]

    def _stamp(value: datetime | None) -> str | None:
        return timeutil.fmt(_as_utc(value)) if value is not None else None

    return {
        "component": row["component"],
        "liveness": row["liveness"],
        "readiness": row["readiness"],
        "checked_at": _stamp(row["checked_at"]),
        "last_success_at": _stamp(row["last_success_at"]),
        "received_at": _stamp(row["received_at"]),
        "evidence_source": row["evidence_source"],
        "quality": row["quality"],
        "quality_reason": row["quality_reason"],
        "evidence_revision": int(row["evidence_revision"]),
        "attempt_id": row["attempt_id"],
        "producer": producer_name,
        "producer_generation": int(row["producer_generation"]),
        "producer_seq": int(row["producer_seq"]),
        "attempt_count": int(row["attempt_count"]),
        "success_count": int(row["success_count"]),
        "replay": replay,
        "stale_attempt": stale_attempt,
        "storage_bytes": None if row["storage_bytes"] is None else int(row["storage_bytes"]),
        "storage_checked_at": _stamp(row["storage_checked_at"]),
        "storage_received_at": _stamp(row["storage_received_at"]),
        "storage_quality": row["storage_quality"],
        "storage_reason": row["storage_reason"],
        "storage_revision": (
            None if row["storage_revision"] is None else int(row["storage_revision"])
        ),
        "duration_ms": duration_ms,
        "storage_duration_ms": storage_duration_ms,
        "component_self": (
            None
            if self_row is None
            else {
                "component": self_row["component"],
                "liveness": self_row["liveness"],
                "readiness": self_row["readiness"],
                "received_at": _stamp(self_row["received_at"]),
                "evidence_revision": int(self_row["evidence_revision"]),
            }
        ),
        "component_self_error": self_error,
    }


class _HealthStreak:
    """按目标的连续就绪采样计数（可观测性 §6.3 的「恢复」判据）。

    `observe()` 一次采样返回四种结论：`healthy`（连续满阈值，可以收口）、
    `starting`（就绪但还不够次）、`not_ready`（不健康，计数归零）、`skipped`
    （距上次采样不足 `interval`，同一轮重复读不算第二次证据）。任何一次不健康
    立即归零：恢复必须是**连续**的。

    状态只在内存里（与 `ControlState` 同口径：monitor 重启后从零开始数），
    测试可用 :meth:`reset` 清空。
    """

    def __init__(
        self,
        *,
        threshold: int = READY_STREAK,
        interval: float = READY_SAMPLE_SECONDS,
    ) -> None:
        self.threshold = max(1, int(threshold))
        self.interval = max(0.0, float(interval))
        self._streak: dict[str, int] = {}
        self._last: dict[str, float] = {}

    def streak(self, target: str) -> int:
        return self._streak.get(target, 0)

    def reset(self, target: str | None = None) -> None:
        """清空某个目标（或全部）的计数，供测试与角色重启使用。"""

        if target is None:
            self._streak.clear()
            self._last.clear()
            return
        self._streak.pop(target, None)
        self._last.pop(target, None)

    def observe(self, target: str, *, ready: bool, now: float) -> str:
        """记一次采样并返回 `healthy|starting|not_ready|skipped`。"""

        if not ready:
            self._streak[target] = 0
            self._last[target] = now
            return "not_ready"
        last = self._last.get(target)
        if last is not None and now - last < self.interval:
            return "skipped"
        self._last[target] = now
        count = self._streak.get(target, 0) + 1
        self._streak[target] = count
        return "healthy" if count >= self.threshold else "starting"


@dataclass
class ControlState:
    """单个控制的监护状态（只有内存，不落盘：monitor 重启后从零开始数）。"""

    role: str
    instance: str
    pid: int | None = None
    started_at: float | None = None
    exits: int = 0
    consecutive_failures: int = 0
    last_exit_code: int | None = None
    next_start_at: float = 0.0
    stopped: bool = False
    abandoned: bool = False
    config_blocked: bool = False
    config_reason: str | None = None
    config_retry_at: float = 0.0


class Supervisor:
    """四控制的监护器。

    `clock` 与 `spawn` 都可注入：单测里用假时钟 + 假子进程就能把退避、计数、事件
    字段全部断言掉，不需要真起进程（卡面「`--once` 可被单测直接调用」的要求）。
    """

    def __init__(
        self,
        *,
        node_id: str,
        roles: Sequence[str] = CONTROLS,
        python: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        spawn: Callable[[str], ChildProcess] | None = None,
        max_failures: int = 0,
        interval: float = DEFAULT_INTERVAL,
        dependency_interval: float = DEPENDENCY_INTERVAL_SECONDS,
        stable_seconds: float = STABLE_SECONDS,
        env: Mapping[str, str] | None = None,
        dsn: str | None = None,
        probe: Callable[[], dict[str, Any]] | None = None,
        no_supervise: bool = False,
        role_env_dir: str | None = None,
        role_args: Mapping[str, Sequence[str]] | None = None,
        platform_writer: Callable[..., dict[str, Any]] | None = None,
        component_page_reader: Callable[[str], dict[str, Any]] | None = None,
        component_writer: Callable[..., dict[str, Any]] | None = None,
        component_ender: Callable[..., dict[str, Any]] | None = None,
        component_node_filter: str | None = None,
        component_interval: float = NODE_COMPONENT_INTERVAL_SECONDS,
        platform_facts_reader: Callable[..., dict[str, Any]] | None = None,
        platform_facts_interval: float = PLATFORM_FACTS_INTERVAL_SECONDS,
        maintenance_gate: Callable[[str], str | None] | None = None,
        ready_probe: Callable[[str], bool] | None = None,
    ) -> None:
        self.node_id = node_id
        self.roles: tuple[str, ...] = tuple(roles)
        self.interval = float(interval)
        self.dependency_interval = max(1.0, float(dependency_interval))
        self._last_dependency_probe: float | None = None
        self.stable_seconds = float(stable_seconds)
        self._python = python
        self._role_env_dir = role_env_dir
        # 每角色附加 argv：默认用 ROLE_ARGS（resource 固定 --interval 60，避免丢租约）；
        # main() 传入 DFC_MONITOR_ROLE_ARGS 解析后的合并结果。
        self._role_args: dict[str, tuple[str, ...]] = {
            role: tuple(argv)
            for role, argv in (
                ROLE_ARGS if role_args is None else role_args
            ).items()
        }
        self._clock = clock
        self._spawn = spawn or self._default_spawn
        self._max_failures = int(max_failures)
        self._env = dict(env) if env is not None else None
        # 依赖数据库探测：调用方要么注入现成的 probe（测试用），要么给 DSN 由这里造。
        # 两者都没有就是「不探」，行为与旧版完全一致（monitor 可以不关心 PG）。
        # DSN 只留在本对象里，绝不写进 self._env，免得被四个控制继承。
        self._probe = probe
        self._dependency_dsn = None if probe is not None else dsn
        self.dependency: dict[str, Any] | None = None
        # 上一轮上报过的依赖状态签名：正常轮次不重复打日志/事件，只在
        # liveness/readiness/quality/失败原因发生变化时各记一行（C 项）。
        self._dependency_signature: tuple[Any, ...] | None = None
        # 只上报不监护：给「四个控制已由服务管理器/手工拉起」的机器用，
        # 这时 monitor 只探依赖库 + 自报自己，不 spawn、不重启任何子进程。
        self.no_supervise = bool(no_supervise)
        self._children: dict[str, ChildProcess] = {}
        self.states: dict[str, ControlState] = {
            role: ControlState(role=role, instance=state_instance(role, None))
            for role in self.roles
        }
        # 平台健康告警（state_domain=platform_health）：monitor 是唯一可信写者。
        # 只有拿到 DSN（或测试注入 writer）才真的落库；两者都没有时整段惰性——
        # 单测里 Supervisor 不带 DSN，不能因为告警写者去碰数据库。
        self._platform_dsn = dsn
        self._platform_writer = platform_writer
        self._platform_errors = 0
        # 依赖连续失败/成功计数：连续失败满 3 才判 fault，连续成功满 2 才恢复。
        self._dependency_failures = 0
        self._dependency_successes = 0
        self._monitor_started = self._clock()
        self._last_dependency_success: float | None = None
        # 控制服务「已稳定运行并收口过」的角色：避免每轮巡检重复写 healthy。
        self._platform_control_stable: set[str] = set()
        # 「预期停止」门禁：退出码不再是唯一判据，必须命中冻结的维护意图
        # （可观测性 §6.3）。注入优先；只有拿到平台 DSN 时才装默认实现
        # （同步短连接查 `dfc_maintenance_window`），否则保持既有判定——没有平台
        # 写者就没有平台告警，也不该为一个不落库的判定去连库。
        self._maintenance_gate = (
            maintenance_gate
            if maintenance_gate is not None
            else (self._default_maintenance_gate if self._platform_dsn else None)
        )
        # 「恢复」的就绪证据：连续 READY_STREAK 次就绪才收口。没接探针时保留既有
        # 「稳定运行即收口」口径（干跑与单测行为不变）。
        self._ready_probe = (
            ready_probe
            if ready_probe is not None
            else (self._default_ready_probe if self._platform_dsn else None)
        )
        self._health_streak = _HealthStreak()
        self._readiness_state: dict[str, str] = {}
        # 节点组件观测（platform_health / node_component）：按契约 §9.15 裁决 ⑤ 走
        # **单一受限协调写入口** —— 库侧 `dfc_component_monitor_next_page` 有界取一页
        # （≤200 目标、持久游标），判定后经 `dfc_component_monitor_write` /
        # `dfc_component_monitor_end` 落库。这里不再有「节点清单 + 每节点 reader」，
        # 也没有本地去重字典：协调事实（实例/代次/证据游标/streak）全在库里持久化。
        self._component_page_reader = component_page_reader
        self._component_writer = component_writer
        self._component_ender = component_ender
        # 只观测指定节点（None=按库侧游标遍历全平台已登记目标）。全平台遍历是必须的：
        # 一个 monitor 实例要替所有节点开/收段，不能只看自己那台。
        self._component_node_filter = (
            str(component_node_filter) if component_node_filter else None
        )
        self._component_interval = max(1.0, float(component_interval))
        self._last_component_evaluation: float | None = None
        # 持久游标键：按节点固定，重启后从上次游标继续，不靠进程内状态。
        self._component_scanner_id = component_scanner_id(node_id)
        # §6.3 四类目标（身份 / 备份链 / 主机预算）的事实采样：默认按平台 DSN 读
        # `facts.read_platform_facts`；单测注入 reader、不碰库。都没有时整段惰性。
        self._platform_facts_reader = platform_facts_reader
        self._platform_facts_interval = max(1.0, float(platform_facts_interval))
        self._last_platform_facts: float | None = None
        # spool 容量事实（256 槽 / 1GiB）：429 只在触顶时写库，恢复后没有任何人
        # 再报健康，告警就永久 open。监护进程按同一间隔读一次目录并按 gate 收口。
        self._capacity_gate = CapacityAlertGate()
        self._capacity_interval = max(1.0, float(platform_facts_interval))
        self._last_capacity_observation: float | None = None
        # 每目标连续证据状态机：键 = (rule_id, target_id)。
        self._platform_gates: dict[tuple[str, str], ConsecutiveRuleGate] = {}
        # 每目标单调证据修订号（库侧再用 GREATEST 兜底，这里只保证不倒退）。
        self._platform_evidence: dict[tuple[str, str], int] = {}
        # 每目标最后一次「有效观测」的可信时刻：判 180s 失鲜（observation_unknown）。
        self._platform_measured: dict[tuple[str, str], datetime] = {}
        # 上一轮真正观测到的目标集合（按族）：目标从登记表消失=不再监测，不宣布故障。
        self._platform_known: dict[str, set[tuple[str, str]]] = {
            "identity": set(),
            "backup_chain": set(),
            "host_budget": set(),
        }
        self._platform_started = timeutil.utcnow()
        # 采样通道：三条通道各自独立判「无有效观测」；since 是启用时刻（用来算首轮
        # 180s 窗口），不因重启清零（重启后从头算窗口，仍在 180s 内不误报）。
        self._sampler_gates: dict[str, SamplerChannelGate] = {
            channel: SamplerChannelGate() for channel in SAMPLER_CHANNELS
        }
        self._sampler_since: dict[str, datetime] = {
            channel: self._platform_started for channel in SAMPLER_CHANNELS
        }
        # §6.3 五类目标（identity/backup_chain/broker/host_budget/sampler）的真实
        # 探测快照：每轮平台事实评估后刷新，`report()` 与排障直接读。它只是派生
        # 视图——落库/开段/恢复仍由上面的闸门决定。broker 已登记三条预算规则
        # （write.py PLATFORM_RULE_VERSION=3、delta.sql §12.5），但本机无配额事实源，
        # 因此只在这里以 unknown/evidence 暴露，不伪造配额。
        self._alert_target_probes: dict[str, Any] = {}

    # ── 内部工具 ──────────────────────────────────────────────────────────

    def argv_for(self, role: str) -> tuple[str, ...]:
        """该角色实际拉起的 argv（模块入口 + `ROLE_ARGS` 里的附加开关）。"""

        return control_argv(
            role, python=self._python, extra=self._role_args.get(role, ())
        )

    def _default_spawn(self, role: str) -> ChildProcess:
        from dfc.cli import preflight as startup_gate

        return SubprocessChild(
            self.argv_for(role),
            cwd=os.getcwd(),
            env=startup_gate.role_child_environment(
                role, env=self._env, directory=self._role_env_dir
            ),
        )

    def _fields(self, role: str, *, pid: int | None = None, **extra: Any) -> dict[str, Any]:
        state = self.states[role]
        fields: dict[str, Any] = {
            "node_id": self.node_id,
            "role": role,
            "instance": state.instance,
            "pid": pid if pid is not None else state.pid,
        }
        fields.update(extra)
        return fields

    def _event(
        self,
        event: str,
        message: str,
        *,
        level: int = logging.INFO,
        **fields: Any,
    ) -> dict[str, Any]:
        """一条看护事件：stdout 一行 JSON + logger（带 event/fields，字段同源）。"""

        common.emit(event, **fields)
        logged = dict(fields)
        role = logged.get("role")
        if isinstance(role, str):
            # 日志侧 `node_id/role/instance/pid` 是**进程级**身份（`logconf.RESERVED_KEYS`
            # 会丢掉逐事件的同名扩展字段，再用本进程身份覆盖），所以被监管控制的角色
            # 另记一个 `control` 字段：`jq 'select(.control=="api")' logs/dfc-monitor.log`。
            logged["control"] = role
        common.event_log(level, event, message, **logged)
        return {"event": event, "message": message, **fields}

    # ── 平台健康告警：只写自己观测到的事实 ────────────────────────────────

    def _platform_write(
        self,
        rule_id: str,
        observed_state: str,
        *,
        control_role: str | None = None,
        target_id: str | None = None,
        evidence_revision: int | None = None,
    ) -> dict[str, Any] | None:
        """写一条平台健康告警；没配 DSN/没注入 writer 时静默跳过。

        写库失败**不阻塞监护**：只记一条带安全原因码的事件，不排队、不重试无界队列
        （PG 本身不可用时告警也写不进去，这是设计里承认的盲区，见差异文档）。
        """

        if self._platform_writer is not None:
            writer: Callable[..., dict[str, Any]] = self._platform_writer
        elif self._platform_dsn:
            dsn = self._platform_dsn

            def writer(**kwargs: Any) -> dict[str, Any]:
                return write_platform_health(dsn, **kwargs)

        else:
            return None
        kwargs: dict[str, Any] = {
            "rule_id": rule_id,
            "observed_state": observed_state,
            "control_role": control_role,
            "target_id": target_id,
        }
        # 只有真的算出单调证据修订号时才透传：老写者/老用例不接受这个参数。
        if evidence_revision is not None:
            kwargs["evidence_revision"] = int(evidence_revision)
        try:
            result = writer(**kwargs)
        except Exception as exc:  # noqa: BLE001 —— 写不进去是运维事实，不是监护崩溃
            self._platform_errors += 1
            self._event(
                "monitor_platform_health_error",
                "平台健康告警写库失败（只记安全原因码，不阻塞监护）",
                level=logging.WARNING,
                node_id=self.node_id,
                rule=rule_id,
                error_type=type(exc).__name__,
            )
            return None
        action = (result or {}).get("action")
        if action in (None, "none"):
            return result
        self._event(
            "monitor_platform_alert",
            f"平台健康告警 {rule_id}：{action}",
            node_id=self.node_id,
            rule=rule_id,
            action=action,
            observed_state=observed_state,
            alert_id=result.get("id"),
            evidence_revision=result.get("evidence_revision"),
        )
        return result

    def _note_dependency_observation(self, *, healthy: bool, completed: bool) -> None:
        """把一次依赖探测的完成情况折进告警计数（仅在本进程是写者时生效）。"""

        if self._platform_writer is None and not self._platform_dsn:
            return
        now = self._clock()
        # 采样通道新鲜度（§6.3 第 6 行）：探测**完成**即一次有效观测（好坏由依赖
        # 规则自己判）；连不上/没完成只累计通道失败，不冒充已观测。
        if completed:
            self._sampler_success(PLATFORM_SAMPLER_DEPENDENCY_CHANNEL)
        else:
            self._sampler_failure(PLATFORM_SAMPLER_DEPENDENCY_CHANNEL)
        if healthy:
            self._dependency_failures = 0
            self._dependency_successes += 1
            self._last_dependency_success = now
            # 恢复要「连续 2 次新鲜完整成功」，单次抖动不恢复。
            if self._dependency_successes >= DEPENDENCY_RECOVERY_THRESHOLD:
                self._platform_write("dependency_unavailable", "healthy")
                self._platform_write("dependency_unobserved", "healthy")
            return
        self._dependency_successes = 0
        if completed:
            # 只有**已完成**的失败才计数；到阈值判 fault（单次抖动不报）。
            self._dependency_failures += 1
            if self._dependency_failures >= DEPENDENCY_FAILURE_THRESHOLD:
                self._platform_write("dependency_unavailable", "unavailable")
            return
        # 未完成（建连就失败）：不计入 fault 阈值，也不冒充已观测；
        # 超过观测超时后落独立 observation_unknown（warning）。
        last = (
            self._last_dependency_success
            if self._last_dependency_success is not None
            else self._monitor_started
        )
        if now - last >= DEPENDENCY_OBSERVATION_TIMEOUT_SECONDS:
            self._platform_write("dependency_unobserved", "unknown")

    def _control_fault(self, role: str, rule_id: str, observed_state: str) -> None:
        """控制进程非预期退出/启动失败：立即 critical（不等崩溃循环计数）。"""

        self._platform_control_stable.discard(role)
        self._platform_write(rule_id, observed_state, control_role=role)

    def _control_recovered(self, role: str) -> None:
        """控制稳定运行满 `stable_seconds` 后收口（每角色只写一次 healthy）。"""

        if role in self._platform_control_stable:
            return
        self._platform_control_stable.add(role)
        self._platform_write(
            "control_service_abnormal_exit", "healthy", control_role=role
        )
        self._platform_write(
            "control_service_start_failed", "healthy", control_role=role
        )

    # ── 「预期停止」门禁与「恢复」就绪证据（可观测性 §6.3）────────────────

    def _default_maintenance_gate(self, role: str) -> str | None:
        """按平台 DSN 读一次该角色此刻的维护意图，命中返回窗口 id。

        一条 SQL 同时覆盖「该角色的窗口」和「用户级全局窗口」（`component IS
        NULL` 的行恒命中），具体角色优先（见 `maintenance.ACTIVE_WINDOW_SQL`）。
        代次匹配在这里做：窗口登记了 `owner_instance` 就必须等于当前进程身份
        `role@host:pid`，否则这次停止不能拿它豁免——旧窗口不能证明新进程的退出。
        """

        if not self._platform_dsn:
            return None
        window = maintenance.active_window_sync(self._platform_dsn, role)
        if window is None:
            return None
        state = self.states.get(role)
        instance = None if state is None else state.instance
        if window.owner_instance and window.owner_instance != instance:
            self._event(
                "monitor_maintenance_mismatch",
                f"维护窗口 {window.id} 登记的是 {window.owner_instance}，"
                f"与当前 {instance} 不匹配，不豁免本次退出",
                level=logging.WARNING,
                **self._fields(role, action="gate", maintenance_window_id=window.id),
            )
            return None
        return window.id

    def _maintenance_window(self, role: str) -> str | None:
        """取本次退出可用的维护意图 id；读不到一律 fail-closed（返回 None）。

        「读不到意图」不能等价于「有意图」：门禁本身出错时按非预期退出报警，
        并记一条事件，别让一个坏掉的查询把 critical 静默掉。
        """

        gate = self._maintenance_gate
        if gate is None:
            return None
        try:
            return gate(role) or None
        except Exception as exc:  # noqa: BLE001 —— 门禁失败必须可见且不放行
            self._platform_errors += 1
            self._event(
                "monitor_maintenance_gate_error",
                "读取维护意图失败，本次退出按非预期退出处理",
                level=logging.ERROR,
                error_type=type(exc).__name__,
                **self._fields(role, action="gate_error"),
            )
            return None

    def _default_ready_probe(self, role: str) -> bool:
        """读一次该角色最新自报的组件事实，判断「服务就绪」。

        四个条件同时成立才算就绪：身份一致（同一进程代次）、`liveness=alive`、
        `readiness=ready`、证据新鲜（`received_at` 在
        `READY_EVIDENCE_MAX_AGE_SECONDS` 内）且 `quality=valid`。缺一项都是
        「没有就绪证据」——不能拿上一代进程的心跳给新进程背锅，也不能拿过期
        心跳冒充当前就绪。
        """

        if not self._platform_dsn:
            return False
        component = CONTROL_COMPONENTS.get(role)
        if component is None:
            return False
        state = self.states.get(role)
        expected = None if state is None else state.instance
        with psycopg.connect(
            self._platform_dsn,
            connect_timeout=maintenance.CONNECT_TIMEOUT,
            autocommit=True,
            row_factory=dict_row,
        ) as conn:
            conn.execute(
                f"SET statement_timeout = {int(maintenance.STATEMENT_TIMEOUT_MS)}"
            )
            row = conn.execute(_CONTROL_STATUS_SQL, (component,)).fetchone()
        if row is None:
            return False
        if expected and row["instance_id"] != expected:
            return False
        if row["liveness"] != "alive" or row["readiness"] != "ready":
            return False
        if row["quality"] != "valid":
            return False
        age = (timeutil.utcnow() - row["received_at"]).total_seconds()
        return age <= READY_EVIDENCE_MAX_AGE_SECONDS

    def _ready_evidence(self, role: str) -> bool | None:
        """就绪证据：True/False 为事实，None 表示没接探针（沿用旧的收口口径）。"""

        probe = self._ready_probe
        if probe is None:
            return None
        try:
            return bool(probe(role))
        except Exception as exc:  # noqa: BLE001 —— 读不到就绪证据就不收口
            self._platform_errors += 1
            self._event(
                "monitor_control_ready_error",
                "读取控制就绪证据失败（本轮不收口，下轮重试）",
                level=logging.WARNING,
                error_type=type(exc).__name__,
                **self._fields(role, action="ready_error"),
            )
            return False

    def _note_control_readiness(self, role: str, *, now: float) -> None:
        """进程已跑满 `stable_seconds` 后记一次就绪采样，连续达标才收口。

        旧口径是「活着 + 跑够 stable_seconds 就写 healthy」，等于把「没退出」当成
        「服务好了」：进程卡在启动失败、依赖探不通、端口没开也会被收口。这里按
        设计改成连续 `READY_STREAK` 次就绪证据（§6.3），单次只记 `starting`。
        """

        ready = self._ready_evidence(role)
        if ready is None:
            # 没接就绪探针：保留既有「稳定运行即收口」，干跑与单测行为不变。
            self._control_recovered(role)
            return
        verdict = self._health_streak.observe(role, ready=ready, now=now)
        if verdict == "healthy":
            self._control_recovered(role)
            return
        if verdict == "starting":
            if self._readiness_state.get(role) == "starting":
                return
            self._readiness_state[role] = "starting"
            self._event(
                "monitor_control_starting",
                f"控制 {role} 进程已稳定但只有 {self._health_streak.streak(role)} 次"
                f"就绪证据，等连续 {READY_STREAK} 次再收口",
                level=logging.INFO,
                **self._fields(role, action="starting"),
            )
        elif verdict == "not_ready":
            self._readiness_state[role] = "not_ready"

    # ── 节点组件观测：组件异常≠节点离线 ──────────────────────────────────

    def _component_evaluation_due(self, now: float) -> bool:
        last = self._last_component_evaluation
        return last is None or now - last >= self._component_interval

    def _component_page(self) -> dict[str, Any]:
        """取本轮的一页目标（≤200 个「节点+组件」）。

        读取失败算本轮观测失败：只记事件、不阻塞监护，下一轮从同一游标重试。
        未接库（没有 DSN 也没有注入 reader）时整段惰性。
        """

        if self._component_page_reader is not None:
            page = self._component_page_reader(self._component_scanner_id)
            return dict(page or {})
        if not self._platform_dsn:
            return {}
        return next_component_page(
            self._platform_dsn,
            self._component_scanner_id,
            limit=NODE_COMPONENT_PAGE_LIMIT,
        )

    def _component_write(self, **fields: Any) -> dict[str, Any] | None:
        """经单一受限协调入口提交一条组件事实；未接库返回 ``None``。"""

        if self._component_writer is not None:
            return self._component_writer(**fields)
        if not self._platform_dsn:
            return None
        return write_component_health(self._platform_dsn, **fields)

    def _component_end(self, **fields: Any) -> dict[str, Any] | None:
        """按 ``monitoring_ended`` 结束一个组件的监测段；未接库返回 ``None``。"""

        if self._component_ender is not None:
            return self._component_ender(**fields)
        if not self._platform_dsn:
            return None
        return end_component_monitoring(self._platform_dsn, **fields)

    def _evaluate_node_components(self) -> list[dict[str, Any]]:
        """做**一轮**有界组件评估（每轮 ≤200 目标，游标持久续走）。

        契约依据：``docs/design/接口契约.md:1949``「node_component 裁决」。

        - 逐目标独立判定（``plan_component_page``）：worker/report/nats 各用自己的
          时间戳、实例与证据修订，**没有**三组件 ``MAX(received_at)``、**没有**
          「report 活着所以别人活着」、也没有一项新鲜值续绿另一项。
        - 缺样 → ``observation_unknown``/warning（``node_component_unobserved``）；
          只有独立 OS 监管证据判定的确定非预期失败 → ``fault``/critical
          （``node_component_unavailable``）。节点自然失联仍走 ``node.offline``。
        - 恢复门限（连续两次新鲜正向）与旧实例/旧证据拒绝都在库函数里完成：
          本处不做本地字典去重，也不自行判断恢复。
        - 匹配到已持久维护/``drain`` 意图 → 按 ``monitoring_ended`` 收口该组件，
          不伪造恢复，也不静音同节点其它组件。
        - **未扫到的目标本轮不写任何东西**：既不算健康，也不算故障。
        """

        try:
            page = self._component_page()
        except Exception as exc:  # noqa: BLE001 —— 读不到只记事件，不阻塞监护
            self._platform_errors += 1
            # 采样通道（§6.3 第 6 行）：读不到一页=一次已完成但失败的采样。
            self._sampler_failure(PLATFORM_SAMPLER_COMPONENT_CHANNEL)
            return [
                self._event(
                    "monitor_platform_health_error",
                    "节点组件有界遍历失败（本轮跳过，游标保留）",
                    level=logging.WARNING,
                    node_id=self.node_id,
                    rule="node_component",
                    error_type=type(exc).__name__,
                )
            ]
        self._sampler_success(PLATFORM_SAMPLER_COMPONENT_CHANNEL)
        if not page or not page.get("rows"):
            return []

        now = timeutil.utcnow()
        plans = plan_component_page(
            page, now=now, node_filter=self._component_node_filter
        )
        events: list[dict[str, Any]] = []
        for plan in plans:
            if plan.get("action") == "end":
                events.extend(self._end_component_plans(plan, now=now))
                continue
            for rule_id in plan["rule_ids"]:
                try:
                    result = self._component_write(
                        rule_id=rule_id,
                        observed_state=plan["observed_state"],
                        target_id=plan["target_id"],
                        instance_id=plan["instance_id"],
                        evidence_source=plan["evidence_source"],
                        evidence_revision=plan["evidence_revision"],
                        now=now,
                    )
                except Exception as exc:  # noqa: BLE001 —— 写失败下轮重试
                    self._platform_errors += 1
                    self._event(
                        "monitor_platform_health_error",
                        "节点组件协调写入失败（本轮跳过，下轮重试）",
                        level=logging.WARNING,
                        node_id=self.node_id,
                        rule=rule_id,
                        observed_node_id=plan["node_id"],
                        target_id=plan["target_id"],
                        error_type=type(exc).__name__,
                    )
                    continue
                if result is None:
                    continue
                action = str(result.get("action") or "none")
                if action == "none":
                    continue
                events.append(
                    {
                        "event": "monitor_component_alert",
                        "component": plan["component"],
                        "component_node_id": plan["node_id"],
                        "rule": rule_id,
                        "action": action,
                        "reason": result.get("reason"),
                        "observed_state": plan["observed_state"],
                        "target_id": plan["target_id"],
                        "evidence_source": plan["evidence_source"],
                        "monitoring_revision": result.get("monitoring_revision"),
                        "positive_streak": result.get("positive_streak"),
                    }
                )
        summary = page_summary(page)
        if summary["wrapped"]:
            # 一轮扫完才记一行：便于核对「这轮覆盖了多少目标、游标回到哪」。
            self._event(
                "monitor_component_round",
                "节点组件遍历完成一轮",
                level=logging.DEBUG,
                node_id=self.node_id,
                **summary,
            )
        return events

    def _end_component_plans(
        self, plan: dict[str, Any], *, now: Any
    ) -> list[dict[str, Any]]:
        """把一条「维护意图」计划折成按 ``monitoring_ended`` 收口的事件。"""

        events: list[dict[str, Any]] = []
        for rule_id in plan["rule_ids"]:
            try:
                result = self._component_end(
                    target_id=plan["target_id"],
                    rule_id=rule_id,
                    reason_code=plan["end_reason"],
                    now=now,
                )
            except Exception as exc:  # noqa: BLE001 —— 结束失败下轮重试
                self._platform_errors += 1
                self._event(
                    "monitor_platform_health_error",
                    "节点组件监测结束失败（本轮跳过，下轮重试）",
                    level=logging.WARNING,
                    node_id=self.node_id,
                    rule=rule_id,
                    observed_node_id=plan["node_id"],
                    target_id=plan["target_id"],
                    error_type=type(exc).__name__,
                )
                continue
            if result is None:
                continue
            events.append(
                {
                    "event": "monitor_component_monitoring_ended",
                    "component": plan["component"],
                    "component_node_id": plan["node_id"],
                    "rule": rule_id,
                    "action": result.get("action"),
                    "closed": result.get("closed"),
                    "reason": plan["end_reason"],
                    "intent": plan["intent"],
                    "target_id": plan["target_id"],
                }
            )
        return events

    # ── 生命周期 ─────────────────────────────────────────────────────────

    def start(self, role: str) -> dict[str, Any]:
        """拉起一个控制；已经监管的实例不会被重复创建。"""

        if role in self._children:
            return self._plan(role, action="already_running")

        try:
            child = self._spawn(role)
        except preflight.StartupGateError as exc:
            state = self.states[role]
            changed = not state.config_blocked
            state.config_blocked = True
            state.config_retry_at = self._clock() + 60.0
            if changed:
                self._control_fault(role, "control_service_start_failed", "config_blocked")
            reasons = {"role_env_unavailable", "role_env_invalid", "role_env_invalid_config", "role_env_unknown_role"}
            state.config_reason = str(exc) if str(exc) in reasons else "role_env_invalid_config"
            return self._event(
                "monitor_config_blocked",
                f"Role {role} configuration rejected before spawn",
                level=logging.ERROR,
                **self._fields(role, action="config_blocked", reason=state.config_reason),
            )
        except Exception:  # noqa: BLE001 —— 启动失败是事实：落告警后走同一套退避
            self._control_fault(role, "control_service_start_failed", "start_failed")
            return self._record_exit(role, 1, notify=False)
        pid = getattr(child, "pid", None)
        now = self._clock()
        self._children[role] = child
        state = self.states[role]
        state.pid = pid
        state.instance = state_instance(role, pid)
        state.started_at = now
        state.config_blocked = False
        state.config_reason = None
        state.config_retry_at = 0.0
        state.next_start_at = 0.0
        state.stopped = False
        fields = self._fields(
            role,
            pid=pid,
            argv=list(self.argv_for(role)),
            action="start",
        )
        return self._event("monitor_spawn", f"拉起控制 {role}（pid={pid}）", **fields)

    def check(self, role: str) -> dict[str, Any] | None:
        """看一眼控制是否退出；活着返回 `None`，退出则记账并返回事件。"""

        child = self._children.get(role)
        if child is None:
            return None
        code = child.poll()
        if code is None:
            # 活着且已稳定运行满 stable_seconds：收口历史告警（每角色只写一次）。
            state = self.states[role]
            started = state.started_at
            if started is not None and self._clock() - started >= self.stable_seconds:
                self._note_control_readiness(role, now=self._clock())
            return None
        return self._record_exit(role, int(code))

    def _record_exit(
        self, role: str, code: int, *, notify: bool = True
    ) -> dict[str, Any]:
        state = self.states[role]
        now = self._clock()
        runtime = 0.0 if state.started_at is None else max(0.0, now - state.started_at)
        self._children.pop(role, None)
        state.exits += 1
        state.last_exit_code = code
        state.pid = None
        state.started_at = None

        # 平台健康：「预期停止」不再由退出码一个人说了算——必须是可信退出（0 /
        # SIGTERM）**并且**命中冻结的、与本进程身份匹配的维护意图（可观测性 §6.3）。
        # 缺该意图的可信退出仍按非预期退出报 critical；窗口过期/撤销后的下一次
        # 退出立即回到报警。启动失败路径（notify=False）已由调用方报过
        # start_failed，这里不重复判，也不再假装「正常退出」。
        self._health_streak.reset(role)
        self._readiness_state.pop(role, None)
        if self._maintenance_gate is None:
            # 没有门禁（既没配 DSN 也没注入）：读不到维护意图，本进程也没有平台
            # 告警出口可写。这时保留旧口径——可信退出即运维主动停止，不进退避
            # 重启循环；否则一次 `systemctl stop` 会被无限拉起。生产路径
            # `main()` 有 DSN 就装默认门禁，不走这里。
            window_id = None
            expected_stop = code == 0
        else:
            window_id = (
                self._maintenance_window(role)
                if notify and clean_exit_code(code)
                else None
            )
            expected_stop = notify and expected_stop_authorized(code, window_id)
        if expected_stop:
            self._platform_control_stable.discard(role)
        elif notify:
            self._control_fault(
                role, "control_service_abnormal_exit", "abnormal_exit"
            )

        if expected_stop:
            state.consecutive_failures = 0
            state.stopped = True
            state.next_start_at = 0.0
            fields = self._fields(
                role,
                pid=None,
                exit_code=code,
                runtime_seconds=round(runtime, 3),
                exits=state.exits,
                consecutive_failures=0,
                backoff_seconds=0.0,
                action="stop",
                maintenance_window_id=window_id,
            )
            reason = (
                f"在维护窗口 {window_id} 内退出"
                if window_id
                else "正常退出（无门禁，按既有口径）"
            )
            return self._event(
                "monitor_exit",
                f"控制 {role} {reason}（exit={code}，累计退出 {state.exits} 次），"
                "按预期停止不重启",
                level=logging.WARNING,
                **fields,
            )

        # 跑满 stable_seconds 再崩，说明不是崩溃循环，计数从 1 重新开始。
        if runtime >= self.stable_seconds:
            state.consecutive_failures = 0
        state.consecutive_failures += 1
        delay = backoff_seconds(state.consecutive_failures)
        abandon = self._max_failures > 0 and state.consecutive_failures > self._max_failures
        state.abandoned = abandon
        state.next_start_at = 0.0 if abandon else now + delay

        fields = self._fields(
            role,
            pid=None,
            exit_code=code,
            runtime_seconds=round(runtime, 3),
            exits=state.exits,
            consecutive_failures=state.consecutive_failures,
            backoff_seconds=delay if not abandon else 0.0,
            action="abandon" if abandon else "restart",
            maintenance_window_id=window_id,
        )
        if abandon:
            event = self._event(
                "monitor_exit",
                f"控制 {role} 退出（exit={code}），连续失败 {state.consecutive_failures} 次"
                f"超过上限 {self._max_failures}，不再重启",
                level=logging.ERROR,
                **fields,
            )
            self._event(
                "monitor_abandoned",
                f"已放弃重启控制 {role}（exit={code}，连续失败 {state.consecutive_failures} 次）",
                level=logging.ERROR,
                **fields,
            )
            return event
        return self._event(
            "monitor_exit",
            f"控制 {role} 退出（exit={code}），连续失败 {state.consecutive_failures} 次，"
            f"{delay:.1f}s 后重启",
            level=logging.WARNING,
            **fields,
        )

    def _plan(self, role: str, *, action: str, wait_seconds: float | None = None) -> dict[str, Any]:
        fields = self._fields(role, action=action)
        if wait_seconds is not None:
            fields["wait_seconds"] = wait_seconds
        if action == "start":
            fields["argv"] = list(self.argv_for(role))
        message = {
            "start": f"计划：拉起控制 {role}",
            "wait_backoff": f"计划：控制 {role} 仍在退避，{wait_seconds or 0.0:.1f}s 后再拉起",
            "skip": f"计划：控制 {role} 已停止或已放弃，不拉起",
        }.get(action, f"计划：控制 {role} → {action}")
        return self._event("monitor_plan", message, level=logging.INFO, **fields)

    def _dependency_probe_due(self, now: float) -> bool:
        """依赖采集按 ``dependency_interval`` 节流：首轮必探，之后到期才探。"""
        if self._probe is None and not self._dependency_dsn:
            return False
        if self._last_dependency_probe is None:
            return True
        return (now - self._last_dependency_probe) >= self.dependency_interval

    def _probe_dependency_once(self) -> dict[str, Any] | None:
        """每轮巡检探一次依赖数据库，并把事实落到 `dfc_dependency_status`。

        只在**非干跑**的巡检轮里跑；`--once` 默认也不连库，只有给了 DSN
        （`plan_once(probe=True)`）才额外真探一次。没配 DSN 也没注入
        probe 时整段跳过，返回 `None`。连不上（建连就失败）时只记一条 WARNING 事件：
        表里保留上次事实，事件里写 `probe_failed`，绝不写一行当前时间冒充探测成功。

        探测结果只上报，**不参与**「该不该重启控制」的判定（`tick` 的决策与它无关）。

        日志纪律（C 项）：每 60s 都探测，但只有状态签名变化时才发事件/日志；
        数据库一直健康时，正常轮次完全静默，不刷 `monitor_dependency`。
        """

        probe_fn = self._probe
        if probe_fn is None:
            if not self._dependency_dsn:
                return None
            dsn = self._dependency_dsn

            def probe_fn() -> dict[str, Any]:
                return probe_dependency(dsn)

        try:
            result = probe_fn()
        except Exception as exc:  # noqa: BLE001 —— 连不上库是事实，不是 monitor 的崩溃
            # 建连就失败时写不进库，但「确实尝试过」仍要进事件：只记稳定原因码 + 类名，
            # 不把异常文本、DSN、主机/端口/账号带进日志或上报。
            self.dependency = {
                "component": DEPENDENCY_COMPONENT,
                "liveness": "unknown",
                "readiness": "unknown",
                "checked_at": None,
                "last_success_at": None,
                "quality": "unknown",
                "quality_reason": f"{DEPENDENCY_FAILED_REASON}: connect_failed",
                "evidence_source": DEPENDENCY_SOURCE,
                "evidence_revision": None,
                # 建连都失败时容量同样没有新事实：形状与成功路径一致，但一律未知。
                "storage_bytes": None,
                "storage_checked_at": None,
                "storage_received_at": None,
                "storage_quality": "unknown",
                "storage_reason": "probe_failed",
                "storage_revision": None,
                "error_type": type(exc).__name__,
                "written": False,
            }
            # 建连失败属于「未完成」：不冒充观测，也不计入 fault 三段计数；
            # 超过观测超时后由独立 rule 落 observation_unknown。
            self._note_dependency_observation(healthy=False, completed=False)
            signature = (
                "unknown",
                "unknown",
                "unknown",
                f"{DEPENDENCY_FAILED_REASON}: connect_failed",
                False,
                type(exc).__name__,
            )
            changed = signature != self._dependency_signature
            self._dependency_signature = signature
            if not changed:
                # 连续失败且失败形态没变：库里保留上次事实，这里不再重复刷 WARNING。
                return None
            self._event(
                "monitor_dependency",
                "依赖数据库探测失败（连不上，状态表未更新，保留上次事实）",
                level=logging.WARNING,
                node_id=self.node_id,
                written=False,
                **{k: v for k, v in self.dependency.items() if k != "written"},
            )
            return self.dependency

        self.dependency = dict(result)
        healthy = result["liveness"] == "alive" and result["quality"] == "valid"
        # 完成了的探测才是证据：成功参与恢复计数，失败参与 fault 三段计数。
        self._note_dependency_observation(healthy=healthy, completed=True)
        signature = (
            result.get("liveness"),
            result.get("readiness"),
            result.get("quality"),
            result.get("quality_reason"),
            True,
        )
        changed = signature != self._dependency_signature
        self._dependency_signature = signature
        if not changed:
            # 依赖仍健康（或仍是同一异常形态）：本轮只写库、不重复上报。
            return None
        self._event(
            "monitor_dependency",
            (
                f"依赖数据库探测成功（{result.get('duration_ms')}ms，证据版本 "
                f"{result.get('evidence_revision')}）"
                if healthy
                else f"依赖数据库探测异常：{result.get('quality_reason')}"
            ),
            level=logging.INFO if healthy else logging.WARNING,
            node_id=self.node_id,
            written=True,
            **result,
        )
        return self.dependency

    # ── §6.3 四类目标：身份 / 备份链 / 主机预算 / 采样通道 ──────────────────
    #
    # 生产者只读既有事实来源（`facts.read_platform_facts`：身份表、备份台账、主机
    # 容量评估），判定结果经 `_platform_write` 走库侧幂等登记——同一个
    # (rule_id, target_id) 反复观测只推进 evidence_revision / occurrence_count，
    # 不重复注册、不覆盖人工修改。采样失败一律只记 observation_unknown：
    # 不把「读不到」写成 alive，也不把缺失的计量当 0（§6.3 第 5–6 行）。

    def _sampler_gate(self, channel: str) -> SamplerChannelGate:
        gate = self._sampler_gates.get(channel)
        if gate is None:
            gate = SamplerChannelGate()
            self._sampler_gates[channel] = gate
        return gate

    def _sampler_success(self, channel: str, moment: datetime | None = None) -> None:
        """一次有效观测：刷新通道的新鲜度（连续 2 次才收口）。"""

        self._sampler_gate(channel).success(moment or timeutil.utcnow())

    def _sampler_failure(self, channel: str) -> None:
        """一次已完成但失败的采样：只累计失败次数（连续 3 次才判 unknown）。"""

        self._sampler_gate(channel).failure()

    def _sampler_states(self) -> dict[str, dict[str, Any]]:
        """各采样通道的本地状态（探测快照用；不读库、不改状态）。"""

        return {
            channel: {
                "last_success_at": gate.last_success_at,
                "failures": gate.failures,
            }
            for channel, gate in self._sampler_gates.items()
        }

    def _platform_gate(
        self,
        rule_id: str,
        target_id: str,
        *,
        exceed_threshold: int = PLATFORM_BUDGET_EXCEED_THRESHOLD,
        recovery_threshold: int = PLATFORM_RECOVERY_THRESHOLD,
    ) -> ConsecutiveRuleGate:
        key = (rule_id, target_id)
        gate = self._platform_gates.get(key)
        if gate is None:
            gate = ConsecutiveRuleGate(
                exceed_threshold=exceed_threshold,
                recovery_threshold=recovery_threshold,
            )
            self._platform_gates[key] = gate
        return gate

    def _platform_record(
        self,
        rule_id: str,
        target_id: str,
        observed_state: str,
        *,
        evidence_revision: int | None = None,
    ) -> dict[str, Any]:
        """写一条判定结果，并返回本轮判定摘要（给 `--once` 与单测断言用）。

        证据修订号按 (rule, target) 单调自增；库侧仍会取 GREATEST 兜底，
        所以重启后从 1 重新数也不会倒退。
        """

        key = (rule_id, target_id)
        if evidence_revision is None:
            evidence_revision = self._platform_evidence.get(key, 0) + 1
            self._platform_evidence[key] = evidence_revision
        result = self._platform_write(
            rule_id,
            observed_state,
            target_id=target_id,
            evidence_revision=evidence_revision,
        )
        return {
            "rule": rule_id,
            "target": target_id,
            "observed_state": observed_state,
            "action": (result or {}).get("action"),
            "evidence_revision": evidence_revision,
        }

    def _platform_measurement_stale(self, key: tuple[str, str], now: datetime) -> bool:
        anchor = self._platform_measured.get(key) or self._platform_started
        return (now - anchor).total_seconds() > PLATFORM_SAMPLE_FRESH_SECONDS

    def _judge_unknown(
        self,
        rule_id: str,
        target_id: str,
        key: tuple[str, str],
        now: datetime,
        *,
        measured: bool,
    ) -> dict[str, Any] | None:
        """观测未知规则：新鲜观测连续 2 次收口，失鲜超 180s 才判 unknown。"""

        gate = self._platform_gate(rule_id, target_id, exceed_threshold=1)
        if measured:
            self._platform_measured[key] = now
            if gate.observe(False) == "resolve":
                return self._platform_record(rule_id, target_id, "healthy")
            return None
        if not self._platform_measurement_stale(key, now):
            return None
        if gate.observe(True) == "emit":
            return self._platform_record(rule_id, target_id, "unknown")
        return None

    def _evaluate_identity_targets(
        self, facts: Sequence[Mapping[str, Any]], now: datetime
    ) -> list[dict[str, Any]]:
        """身份：``active_identities == 0`` 即「权威撤销/到期」的可见后果 → 立即 fault。

        没有身份行的节点不出现在事实里：没有登记预期就没有目标，绝不凭缺失判故障
        （差异文档 §9.34 取值假设 A1）。
        """

        records: list[dict[str, Any]] = []
        measured: set[tuple[str, str]] = set()
        for fact in facts:
            try:
                target_id = identity_target(str(fact.get("node_id") or ""))
            except ValueError:
                continue
            key = ("identity", target_id)
            measured.add(key)
            # 真实探测口径：active_identities 缺失/类型不对 → unknown，绝不折成 0
            # 再报 identity_invalid（旧写法 ``int(... or 0)`` 会误报故障）。
            probe = probe_identity(
                str(fact.get("node_id") or ""), facts=[fact], now=now
            )
            record = self._judge_unknown(
                "identity_unobserved",
                target_id,
                key,
                now,
                measured=probe["status"] != "unknown",
            )
            if record is not None:
                records.append(record)
            if probe["status"] == "unknown":
                continue
            gate = self._platform_gate("identity_invalid", target_id, exceed_threshold=1)
            if probe["status"] == "degraded":
                if gate.observe(True) == "emit":
                    records.append(
                        self._platform_record(
                            "identity_invalid", target_id, "identity_invalid"
                        )
                    )
                continue
            if gate.observe(False) == "resolve":
                records.append(
                    self._platform_record("identity_invalid", target_id, "healthy")
                )
        self._platform_known["identity"] = measured
        return records

    def _evaluate_backup_target(
        self, fact: Mapping[str, Any], now: datetime
    ) -> list[dict[str, Any]]:
        """备份链：RPO 目标超时 → chain_invalid；没有任何成功备份行 ≠ 链丢失。

        设计原文「无观测不直接宣布链丢失，交给已登记 D05 检查」：``missing`` 只落
        observation_unknown（超出 180s 观测窗口后），不判 fault。
        """

        records: list[dict[str, Any]] = []
        target_id = BACKUP_CHAIN_TARGET_ID
        key = ("backup_chain", target_id)
        self._platform_known["backup_chain"] = {key}
        # 真实探测口径：state 缺失/非法或 age_seconds 不可读 → unknown，不当 healthy。
        probe = probe_backup_chain(facts=fact, now=now)
        record = self._judge_unknown(
            "backup_chain_unobserved",
            target_id,
            key,
            now,
            measured=probe["status"] != "unknown",
        )
        if record is not None:
            records.append(record)
        if probe["status"] == "unknown":
            return records
        gate = self._platform_gate("backup_chain_invalid", target_id, exceed_threshold=1)
        if probe["status"] == "degraded":
            if gate.observe(True) == "emit":
                records.append(
                    self._platform_record(
                        "backup_chain_invalid", target_id, "chain_invalid"
                    )
                )
        elif gate.observe(False) == "resolve":
            records.append(
                self._platform_record("backup_chain_invalid", target_id, "healthy")
            )
        return records

    def _evaluate_host_budget_targets(
        self, facts: Sequence[Mapping[str, Any]], now: datetime
    ) -> list[dict[str, Any]]:
        """主机预算：连续 3 次超限 → warning；配额用满（拒绝新执行）→ 立即 critical。

        计量的可信度由 ``quota>0`` 与 ``sampled_at`` 共同决定：缺一个都不当 0，
        而是走 host_budget_unobserved（180s 失鲜 → unknown）。
        """

        records: list[dict[str, Any]] = []
        measured: set[tuple[str, str]] = set()
        for fact in facts:
            try:
                target_id = host_budget_target(
                    str(fact.get("node_id") or ""),
                    str(fact.get("resource") or HOST_BUDGET_RESOURCE_EXEC_SLOTS),
                )
            except ValueError:
                continue
            key = ("host_budget", target_id)
            measured.add(key)
            # 真实探测口径：quota/running/sampled_at 缺一不可信 → unknown（不当 0）。
            probe = probe_host_budget(
                str(fact.get("node_id") or ""),
                facts=[fact],
                resource=str(fact.get("resource") or HOST_BUDGET_RESOURCE_EXEC_SLOTS),
                now=now,
            )
            record = self._judge_unknown(
                "host_budget_unobserved",
                target_id,
                key,
                now,
                measured=probe["status"] != "unknown",
            )
            if record is not None:
                records.append(record)
            if probe["status"] == "unknown":
                continue
            quota_i = int(fact["quota"])
            running_i = int(fact["running"])
            soft = self._platform_gate("host_budget_exceeded", target_id)
            action = soft.observe(running_i > quota_i)
            if action == "emit":
                records.append(
                    self._platform_record(
                        "host_budget_exceeded", target_id, "budget_exceeded"
                    )
                )
            elif action == "resolve":
                records.append(
                    self._platform_record("host_budget_exceeded", target_id, "healthy")
                )
            hard = self._platform_gate(
                "host_budget_hard_exceeded", target_id, exceed_threshold=1
            )
            hard_action = hard.observe(running_i >= quota_i)
            if hard_action == "emit":
                records.append(
                    self._platform_record(
                        "host_budget_hard_exceeded", target_id, "budget_exceeded"
                    )
                )
            elif hard_action == "resolve":
                records.append(
                    self._platform_record(
                        "host_budget_hard_exceeded", target_id, "healthy"
                    )
                )
        self._platform_known["host_budget"] = measured
        return records

    def _evaluate_unobservable_targets(self, now: datetime) -> list[dict[str, Any]]:
        """采样整段失败时：已登记目标的观测超 180s 才落 unknown（不冒充 alive）。"""

        rules = {
            "identity": "identity_unobserved",
            "backup_chain": "backup_chain_unobserved",
            "host_budget": "host_budget_unobserved",
        }
        records: list[dict[str, Any]] = []
        for family, rule_id in rules.items():
            for key in self._platform_known[family]:
                record = self._judge_unknown(
                    rule_id, key[1], key, now, measured=False
                )
                if record is not None:
                    records.append(record)
        return records

    def _evaluate_sampler_channels(self, now: datetime) -> list[dict[str, Any]]:
        """采样通道：180s 无有效观测或连续 3 次已完成采样失败 → observation_unknown。"""

        records: list[dict[str, Any]] = []
        for channel in SAMPLER_CHANNELS:
            try:
                target_id = sampler_target(self.node_id, channel)
            except ValueError:
                continue
            # since 缺省回落到监护启动时刻：通道启用即监护启动，窗口从这里算
            # （重启后从头算，仍在 180s 内不误报）。
            since = self._sampler_since.get(channel) or self._platform_started
            outcome = self._sampler_gate(channel).decide(now, since=since)
            if outcome == "emit":
                records.append(
                    self._platform_record("sampler_unobserved", target_id, "unknown")
                )
            elif outcome == "resolve":
                records.append(
                    self._platform_record("sampler_unobserved", target_id, "healthy")
                )
        return records

    def _platform_targets_due(self, now: float) -> bool:
        last = self._last_platform_facts
        return last is None or now - last >= self._platform_facts_interval

    def _evaluate_platform_targets(self) -> list[dict[str, Any]]:
        """一轮 §6.3 四类目标采样 + 判定；返回本轮实际判定摘要。

        没有写者也没有平台 DSN 时整段惰性（单测里 Supervisor 不带 DSN 不能碰库）。
        采样异常只记 `monitor_platform_facts_error` + 通道失败，不阻塞监护。
        """

        if self._platform_writer is None and not self._platform_dsn:
            # 整段惰性：快照仍标记「事实源未配置」，调用方不会把空当健康。
            self._alert_target_probes = probe_snapshot(
                sampler_state=self._sampler_states()
            )
            return []
        now = self._clock()
        self._last_platform_facts = now
        wall = timeutil.utcnow()
        facts_reader = self._platform_facts_reader
        if facts_reader is None and self._platform_dsn:
            dsn = self._platform_dsn

            def facts_reader() -> dict[str, Any]:
                return read_platform_facts(dsn)  # pragma: no cover - 真库路径

        records: list[dict[str, Any]] = []
        if facts_reader is None:
            self._alert_target_probes = probe_snapshot(
                sampler_state=self._sampler_states(), now=wall
            )
            return records
        try:
            facts = dict(facts_reader() or {})
        except Exception as exc:  # noqa: BLE001 —— 采样失败只能是观测未知
            self._sampler_failure(PLATFORM_SAMPLER_FACTS_CHANNEL)
            self._platform_errors += 1
            self._alert_target_probes = probe_snapshot(
                error=exc, sampler_state=self._sampler_states(), now=wall
            )
            self._event(
                "monitor_platform_facts_error",
                "平台事实采样失败（只记观测未知，不伪造 alive）",
                level=logging.WARNING,
                node_id=self.node_id,
                error_type=type(exc).__name__,
            )
            records.extend(self._evaluate_unobservable_targets(wall))
            records.extend(self._evaluate_sampler_channels(wall))
            return records
        self._sampler_success(PLATFORM_SAMPLER_FACTS_CHANNEL, wall)
        self._alert_target_probes = probe_snapshot(
            facts=facts, sampler_state=self._sampler_states(), now=wall
        )
        records.extend(
            self._evaluate_identity_targets(facts.get("identity") or [], wall)
        )
        records.extend(self._evaluate_backup_target(facts.get("backup") or {}, wall))
        records.extend(
            self._evaluate_host_budget_targets(facts.get("host_budget") or [], wall)
        )
        records.extend(self._evaluate_sampler_channels(wall))
        return records

    def _capacity_evaluation_due(self, now: float) -> bool:
        last = self._last_capacity_observation
        return last is None or now - last >= self._capacity_interval

    def _write_capacity_fact(self, dsn: str, **kwargs: Any) -> dict[str, Any]:
        """容量告警写者：优先用注入的假写者，生产走平台健康写入口。"""

        if self._platform_writer is not None:
            return self._platform_writer(**kwargs)
        return write_platform_health(dsn or self._platform_dsn or "", **kwargs)

    def _evaluate_service_log_capacity(self) -> list[dict[str, Any]]:
        """把 spool 现状写成一次「触顶/健康」观测（告警恢复的观测者）。

        规则只有一个目标 `service_log.spool`（schema 里固定），槽位与全局字节
        任一触顶即 exhausted；否则 healthy。恢复由 gate 的连续阈值决定，不手改库。
        """

        if self._platform_writer is None and not self._platform_dsn:
            return []
        from dfc.services.system import service_log

        try:
            sources, total_bytes = service_log.capacity_observation()
        except Exception as exc:  # noqa: BLE001 —— 观测失败只记未知，不伪造健康
            self._event(
                "monitor_service_log_capacity_error",
                "日志容量观测失败（本轮只记未知，不伪造健康）",
                level=logging.WARNING,
                node_id=self.node_id,
                error_type=type(exc).__name__,
            )
            return []
        exhausted = (
            sources >= service_log.MAX_SOURCES
            or total_bytes >= service_log.GLOBAL_QUOTA_BYTES
        )
        # gate 只判「是否触顶」：used/limit 合成 0/1；evidence 仍取真实占用
        # （来源数远超 1GiB 的字节量级，保证每轮单调不减）。
        evidence = sources * (service_log.GLOBAL_QUOTA_BYTES + 1) + total_bytes
        try:
            result = service_log_capacity_hook(
                1 if exhausted else 0,
                1,
                dsn=self._platform_dsn or "",
                gate=self._capacity_gate,
                kind="service_log.spool",
                resolve_when_idle=True,
                evidence=evidence,
                writer=self._write_capacity_fact,
            )
        except Exception:  # noqa: BLE001 —— 告警面故障不阻塞监护
            log.exception("monitor: 日志容量告警写入失败（不阻塞监护）")
            return []
        return [result]

    def tick(self, *, dry_run: bool = False) -> list[dict[str, Any]]:
        """走一轮巡检：按依赖采集间隔探一次依赖库（可选），再看活着的/该拉起的控制。"""

        events: list[dict[str, Any]] = []
        now = self._clock()
        if not dry_run and self._dependency_probe_due(now):
            self._last_dependency_probe = now
            probe_event = self._probe_dependency_once()
            if probe_event is not None:
                events.append(probe_event)
        if not dry_run and self._component_evaluation_due(now):
            # 组件观测与「是否监护控制」无关：--no-supervise 的机器同样要报。
            self._last_component_evaluation = now
            events.extend(self._evaluate_node_components())
        if not dry_run and self._platform_targets_due(now):
            # §6.3 身份/备份链/主机预算：低频事实（默认 60s 一轮），判定结果直接
            # 落库（`_evaluate_platform_targets` 内已记事件），不并入本轮 events。
            self._evaluate_platform_targets()
        if not dry_run and self._capacity_evaluation_due(now):
            # spool 预算与上面同频：只有真实触顶才 emit；恢复后由这里报 healthy，
            # 否则 429 告警会在容量下降后仍永久 open（旧的实现缺口）。
            self._last_capacity_observation = now
            self._evaluate_service_log_capacity()
        if self.no_supervise:
            # --no-supervise：只做探测与自报，四个控制由服务管理器/手工拉起，这里不碰。
            return events
        for role in self.roles:
            if role in self._children:
                event = self.check(role)
                if event is not None:
                    events.append(event)
                continue
            state = self.states[role]
            if state.abandoned or state.stopped or (state.config_blocked and now < state.config_retry_at):
                if dry_run:
                    events.append(self._plan(role, action="skip"))
                continue
            if now < state.next_start_at:
                if dry_run:
                    events.append(
                        self._plan(
                            role,
                            action="wait_backoff",
                            wait_seconds=round(state.next_start_at - now, 3),
                        )
                    )
                continue
            if dry_run:
                events.append(self._plan(role, action="start"))
            else:
                events.append(self.start(role))
        return events

    def report(self, *, dry_run: bool) -> dict[str, Any]:
        """一份可断言的快照：每个控制的实例、pid、状态、计数、下次拉起时间。"""

        now = self._clock()
        controls: list[dict[str, Any]] = []
        for role in self.roles:
            state = self.states[role]
            if role in self._children:
                status = "running"
            elif state.config_blocked:
                status = "config_blocked"
            elif state.abandoned:
                status = "abandoned"
            elif state.stopped:
                status = "stopped"
            elif state.next_start_at > now:
                status = "backoff"
            else:
                status = "not_started"
            controls.append(
                {
                    "role": role,
                    "instance": state.instance,
                    "pid": state.pid,
                    "state": status,
                    "exits": state.exits,
                    "consecutive_failures": state.consecutive_failures,
                    "last_exit_code": state.last_exit_code,
                    "config_reason": state.config_reason,
                    "config_retry_in_seconds": round(max(0.0, state.config_retry_at - now), 3),
                    "backoff_seconds": backoff_seconds(state.consecutive_failures)
                    if state.consecutive_failures
                    else 0.0,
                    "next_start_in_seconds": round(max(0.0, state.next_start_at - now), 3),
                }
            )
        return {
            "node_id": self.node_id,
            "dry_run": dry_run,
            "interval": self.interval,
            "stable_seconds": self.stable_seconds,
            "max_failures": self._max_failures,
            "roles": list(self.roles),
            "controls": controls,
            "supervise": not self.no_supervise,
            "configuration_blocked": any(state.config_blocked for state in self.states.values()),
            "dependency": self.dependency,
            # §6.3 五类目标的最新探测快照（数据源缺失一律 unknown + reason_code，
            # 不因「没有行」而显示健康）。
            "alert_targets": dict(self._alert_target_probes)
            or probe_snapshot(sampler_state=self._sampler_states()),
            "note": (
                "只按进程存活判定（未 ready 不算退出）；不监管 PostgreSQL/worker/NATS；"
                "同机不要与 systemd 的 Restart= 同时管同一个控制；"
                "配了 DSN（dfc-monitor.env 或兼容的 --dsn）时只探测并上报数据库存活与自身心跳，"
                "不接管它们的生命周期"
            ),
        }

    def plan_once(self, *, probe: bool = False) -> dict[str, Any]:
        """干跑一轮：不 spawn，返回报告（调用方负责 emit `monitor_report`）。

        `probe=True` 时额外做**一次真探测**（给了 DSN，或 `--no-supervise`
        自检用）：默认干跑不连库，保持 `--once` 可被单测直接调用的旧行为。
        """

        self.tick(dry_run=True)
        if probe:
            self._probe_dependency_once()
        return self.report(dry_run=True)

    def abandoned(self) -> bool:
        """是否有控制已被放弃重启（决定退出码是否报 5）。"""

        return any(state.abandoned for state in self.states.values())

    def all_abandoned(self) -> bool:
        """是否**所有**受监管的控制都已被放弃重启（决定常驻循环是否提前收摊）。

        `abandoned()` 只要有一个控制被放弃就为真——单个控制崩到放弃仍应继续监管其余控制；
        全部放弃时已无可监管对象，继续常驻只是空转，必须让服务管理器看到失败。
        """

        return bool(self.states) and all(state.abandoned for state in self.states.values())

    # ── 常驻循环 ─────────────────────────────────────────────────────────

    def _wait(self, seconds: float, should_stop: Callable[[], bool]) -> None:
        deadline = self._clock() + max(0.0, seconds)
        while not should_stop() and self._clock() < deadline:
            time.sleep(min(POLL_STEP_SECONDS, max(0.0, deadline - self._clock())))

    def shutdown(self) -> None:
        """退出前给仍在跑的控制发 SIGTERM，等一小会儿，然后记账。"""

        pending: list[tuple[str, ChildProcess]] = []
        for role in list(self._children):
            child = self._children.pop(role)
            try:
                child.terminate()
            except OSError:
                pass
            pending.append((role, child))
        deadline = self._clock() + STOP_GRACE_SECONDS
        still: list[str] = []
        for role, child in pending:
            while self._clock() < deadline:
                if child.poll() is not None:
                    break
                time.sleep(min(POLL_STEP_SECONDS, max(0.0, deadline - self._clock())))
            if child.poll() is None:
                still.append(role)
        self._event(
            "monitor_stopped",
            f"monitor 停止：已请求 {len(pending)} 个控制退出，仍有 {len(still)} 个未收敛",
            node_id=self.node_id,
            roles=[role for role, _ in pending],
            still_running=still,
        )

    def run_forever(self, *, should_stop: Callable[[], bool] | None = None) -> int:
        """常驻巡检，直到 `should_stop()` 为真（SIGTERM/SIGINT）或所有控制都被放弃。

        返回值：所有控制都被放弃 → `EXIT_BACKOFF`；`should_stop()` 收尾时只要有控制处于
        放弃态 → `EXIT_BACKOFF`；配置仍阻塞 → `common.EXIT_CONFIG`；否则成功。
        """

        stop = should_stop or (lambda: False)
        exhausted = False
        self._event(
            "monitor_ready",
            (
                f"monitor 就绪：只上报（不监护控制），巡检间隔 {self.interval:g}s"
                if self.no_supervise
                else f"monitor 就绪：监管 {'、'.join(self.roles)}，巡检间隔 {self.interval:g}s"
            ),
            node_id=self.node_id,
            roles=list(self.roles),
            supervise=not self.no_supervise,
            readiness_scope="monitor_loop",
            interval=self.interval,
            pid=os.getpid(),
        )
        try:
            while not stop():
                self.tick()
                if self.all_abandoned():
                    exhausted = True
                    self._event(
                        "monitor_all_abandoned",
                        "monitor 收摊：所有受监管的控制都已放弃重启，以退出码 "
                        f"{EXIT_BACKOFF} 交给服务管理器处理",
                        level=logging.ERROR,
                        node_id=self.node_id,
                        roles=list(self.roles),
                    )
                    break
                self._wait(self.interval, stop)
        finally:
            self.shutdown()
        if exhausted or self.abandoned():
            return EXIT_BACKOFF
        if any(state.config_blocked for state in self.states.values()):
            return common.EXIT_CONFIG
        return common.EXIT_OK


class _StopFlag:
    """最小停止信号：设标志即可，不需要 asyncio。"""

    def __init__(self) -> None:
        self.requested = False
        self.signame: str | None = None

    def handler(self, signum: int, frame: Any) -> None:  # noqa: ARG002 - 签名由 signal 定
        self.requested = True
        try:
            self.signame = signal.Signals(signum).name
        except (ValueError, AttributeError):
            self.signame = str(signum)


def build_parser(settings: Mapping[str, Any] | None = None) -> argparse.ArgumentParser:
    defaults = dict(settings or {})
    parser = argparse.ArgumentParser(
        prog="dfc-monitor",
        description=(
            "控制进程监护：只监管 api/sched/resource/node 四个控制；"
            "不监管 PostgreSQL、worker、NATS"
        ),
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=defaults.get("interval", DEFAULT_INTERVAL),
        metavar="SECONDS",
        help=f"巡检间隔（秒），默认 {defaults.get('interval', DEFAULT_INTERVAL):g}",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="干跑一轮：不拉起任何进程，只输出计划与报告后退出（部署自检与测试用）",
    )
    parser.add_argument("--log-level", default="INFO", metavar="LEVEL", help="日志级别，默认 INFO")
    parser.add_argument(
        "--node-id",
        default=defaults.get("node_id"),
        metavar="ID",
        help="实例 id，默认 DFC_MONITOR_NODE_ID 或 <host>:<pid>",
    )
    parser.add_argument(
        "--role",
        action="append",
        choices=list(CONTROLS),
        default=None,
        metavar="ROLE",
        help="只监管指定控制（可重复），默认四个都监管",
    )
    parser.add_argument(
        "--max-failures",
        type=int,
        default=defaults.get("max_failures", 0),
        metavar="N",
        help="连续失败超过 N 次后不再重启该控制；0（默认）表示不限",
    )
    parser.add_argument(
        "--python",
        default=defaults.get("python"),
        metavar="PATH",
        help="拉起控制用的解释器路径，默认 DFC_MONITOR_PYTHON 或当前解释器",
    )
    parser.add_argument(
        "--stable-seconds",
        type=float,
        default=defaults.get("stable_seconds", STABLE_SECONDS),
        metavar="SECONDS",
        help=f"跑满这么久才算稳定、之前的崩溃不累计，默认 {defaults.get('stable_seconds', STABLE_SECONDS):g}",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        metavar="DSN",
        help=(
            "依赖数据库连接串。兼容路径（已弃用）：口令会出现在进程参数里；"
            "生产请把 DFC_DB_DSN 放进 dfc-monitor.env（DFC_MONITOR_ENV_FILE "
            "可覆盖路径），并使用 deploy/pg/dfc_monitor_role.sql 创建的最小权限身份。"
            "DSN 不会传给子进程"
        ),
    )
    parser.add_argument(
        "--no-supervise",
        action="store_true",
        help="只探测依赖库并自报，不拉起/不重启任何控制（四个控制由服务管理器或手工启动时用）",
    )
    parser.add_argument(
        "--component-node",
        default=None,
        metavar="NODE_ID",
        help=(
            "只观测这个节点的组件（worker/report/nats）健康；默认空=观测全平台所有"
            "有组件报告的节点。与 --node-id（本实例身份）无关"
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    from dfc.cli import preflight as startup_gate

    try:
        # monitor 自己的配置与 DSN 只在 dfc-monitor.env（+ 显式进程环境）里，
        # 不进 argv；DSN 允许（最小权限身份），业务主密钥仍拒启。
        monitor_env = startup_gate.monitor_self_env()
        # `DFC_ENV` 闭集：monitor 自己的 env 文件里写错也必须在启动阶段失败。
        config.environment(monitor_env)
        settings = startup_gate.load_monitor_settings(monitor_env)
        startup_gate.check_monitor_environment(monitor_env)
        # 每角色附加 argv（DFC_MONITOR_ROLE_ARGS 可覆盖 ROLE_ARGS）：配置错误在
        # 启动阶段就失败，不要带着错误的采样间隔把 resource 拉起来。
        role_args = resolve_role_args(monitor_env)
    except config.ConfigError as exc:
        sys.stderr.write(f"配置错误：{exc}\n")
        sys.stderr.flush()
        return common.EXIT_CONFIG
    args = build_parser(settings).parse_args(argv)
    common.setup_logging(SERVICE, args.log_level)
    from dfc.services.system.control_log import start_control_log_sink

    dependency_dsn, dsn_source = startup_gate.resolve_dependency_dsn(
        args.dsn, monitor_env
    )
    if dsn_source == "cli_compat":
        # 兼容路径：不拒绝（老部署还能启动），但必须让运维看到风险与迁移方向。
        log.warning(
            "--dsn 已弃用（兼容路径）：口令会留在进程参数中；请把 DFC_DB_DSN 放进 %s，"
            "并使用 deploy/pg/dfc_monitor_role.sql 创建的最小权限身份",
            startup_gate.default_monitor_env_path(monitor_env),
        )

    instance = common.instance_id("monitor")
    sink = start_control_log_sink(
        component="dfc-monitor", instance_id=instance
    ) if dependency_dsn else None
    node_id = args.node_id or instance
    roles = tuple(args.role) if args.role else settings["roles"]

    supervisor = Supervisor(
        node_id=node_id,
        roles=roles,
        python=args.python,
        max_failures=args.max_failures,
        interval=args.interval,
        stable_seconds=args.stable_seconds,
        env=startup_gate.monitor_child_environment(monitor_env),
        role_env_dir=startup_gate.monitor_role_env_dir(monitor_env),
        dsn=dependency_dsn,
        no_supervise=args.no_supervise,
        role_args=role_args,
        component_node_filter=args.component_node,
    )

    if args.once:
        # 没配 DSN 时仍是纯干跑（不连库）；配了就真探一次，供部署自检与测试断言。
        try:
            payload = supervisor.plan_once(probe=bool(dependency_dsn))
        finally:
            if sink is not None:
                sink.stop()
        common.emit("monitor_report", **payload)
        return EXIT_BACKOFF if supervisor.abandoned() else common.EXIT_OK

    stop = _StopFlag()
    signal.signal(signal.SIGINT, stop.handler)
    signal.signal(signal.SIGTERM, stop.handler)
    try:
        code = supervisor.run_forever(should_stop=lambda: stop.requested)
    finally:
        if sink is not None:
            sink.stop()
    common.emit("monitor_exit_loop", **{"node_id": node_id, "signame": stop.signame})
    return code


if __name__ == "__main__":
    raise SystemExit(main())
