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
import json
import logging
import os
import shlex
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Protocol, Sequence

import psycopg
from psycopg.rows import dict_row

from dfc import config
from dfc.cli import common
from dfc.common import ids, timeutil

#: 日志与 `logs/<service>.log` 用的服务名。
SERVICE = "dfc-monitor"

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

#: 允许通过 `DFC_MONITOR_ROLE_ARGS` 覆盖的开关：只放行本模块的采样间隔，
#: 不放行 `--dsn` 之类能把凭据带进 argv 的开关（argv 里不许出现口令）。
ROLE_ARG_FLAGS: dict[str, frozenset[str]] = {
    "resource": frozenset({"--interval"}),
}

#: 白名单开关的取值类型：目前只有「正整数秒」。`parse_role_args` 只接受
#: `--flag <值>` 两个 token 的写法，`--interval=60` 或位置参数一律拒绝。
ROLE_ARG_SPEC: dict[str, dict[str, str]] = {
    "resource": {"--interval": "positive_int"},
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
    """连续失败 `failures` 次后应当等待的秒数（0 次 = 0，指数增长、封顶）。"""

    if failures <= 0:
        return 0.0
    return float(min(cap, base * (2.0 ** (failures - 1))))


def parse_role_args(value: str | None) -> dict[str, tuple[str, ...]]:
    """解析 `DFC_MONITOR_ROLE_ARGS`：`role=--flag value;role=...`。

    省略某角色表示用它自己的默认值。这里做**结构解析**（`shlex` 切成 argv，
    不经过 shell），不做 shell 展开；角色必须在闭集 `CONTROLS` 里，开关必须在
    `ROLE_ARG_FLAGS` 里，且只接受 `--flag <正整数秒>` 两个 token 的写法——
    未知/重复角色、白名单外/重复开关、位置参数、缺值、空值、`--flag=value`
    合写、非法数值一律抛 `config.ConfigError`，在启动阶段失败，而不是静默退回
    默认间隔（`resource` 默认 300s 会丢 90s 租约）。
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
        try:
            tokens = shlex.split(raw, posix=True)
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
            if eq:
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 不接受 {name}=… 合写，"
                    f"请写成 {name} <值>"
                )
            if name in used:
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 重复指定开关：{name}"
                )
            used.add(name)
            if index + 1 >= len(tokens):
                raise config.ConfigError(
                    f"{ROLE_ARGS_ENV} 的 {role} 缺少 {name} 的值"
                )
            raw_value = tokens[index + 1]
            if spec.get(name) == "positive_int":
                if not raw_value.isdigit() or int(raw_value) <= 0:
                    raise config.ConfigError(
                        f"{ROLE_ARGS_ENV} 的 {role} {name} 必须是正整数秒，"
                        f"当前为 {raw_value!r}"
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

#: 一次探测的写入：成功同时刷新 checked_at 与 last_success_at；失败只推进
#: checked_at（最近尝试）并保留 last_success_at（上次成功），不再用 COALESCE 掩盖失败。
_DEPENDENCY_UPSERT = """
INSERT INTO public.dfc_dependency_status
    (component, liveness, readiness, checked_at, last_success_at, received_at,
     evidence_source, quality, quality_reason)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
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
    evidence_revision = nextval('public.dfc_dependency_status_revision_seq')
RETURNING component, liveness, readiness, checked_at, last_success_at, received_at,
    evidence_source, quality, quality_reason, evidence_revision
"""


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
RETURNING component, liveness, readiness, observed_at, received_at,
    quality, quality_reason, evidence_revision
"""


# ── 平台健康告警（`state_domain = platform_health`）───────────────────────────
#
# 裁决原文：`docs/design/接口契约.md:1944`「平台健康告警裁决（2026-12-03）」、
# `docs/design/可观测性.md:166-190` §6.3。
#
# monitor 是**唯一可信写者**：只写自己观测到的事实（依赖探测、控制进程生命周期），
# 不替业务/用户编造告警；标题/正文/证据里绝不出现 DSN、路径、主机名、命令行、
# 账户名或异常原文（契约要求固定模板 + 安全原因码）。
#
# 落库形状（与 `dfc/services/system/alerts.py` 共用同一份闭集）：
#
#   type          = `platform.<rule_id>`
#   scope         = 'platform'，workspace_id / execution_id 恒 null
#   resource_kind = 'platform_health'
#   evidence_json = target_kind/target_id/rule_id/rule_version/condition/
#                   observed_state/monitoring_revision/evidence_revision/
#                   occurrence_count（扁平标量，GET 时原样投影，不做探测/补写）
#
# 去重身份 = (target_kind, target_id, rule_id, rule_version, monitoring_revision)；
# control_service 另把 role 计入（四个控制共用 target_kind+rule 也不能互相顶掉）。
# 库里没有对应的部分唯一索引（不改 schema、不加迁移），所以用
# `pg_advisory_xact_lock` + `SELECT ... FOR UPDATE` 在同一事务里串行「查-改-插」，
# 保证同一持续段只有一行 active、恢复只收口同一段、重投不涨 occurrence_count。

#: 规则登记版本：改规则集合/语义时 +1（进唯一身份，旧段不会被新规则复用）。
PLATFORM_RULE_VERSION = 1
#: 观测规则代次：布置新规则集合/阈值时 +1；切换时旧段先按 `monitoring_ended`
#: 收口再开新段 —— **代次变更不是恢复**（`接口契约.md:1954`）。
PLATFORM_MONITORING_REVISION = 1

#: 依赖数据库：连续 3 次**已完成**的失败才判 fault（未完成/缺样不计失败）；
#: 恢复需要连续 2 次新鲜完整成功（`可观测性.md:168-172`）。
DEPENDENCY_FAILURE_THRESHOLD = 3
DEPENDENCY_RECOVERY_THRESHOLD = 2
#: 最后可信观测超过该秒数即视为「观测缺失」，落 independent observation_unknown。
DEPENDENCY_OBSERVATION_TIMEOUT_SECONDS = 180.0
#: 依赖目标的不透明登记 ID（不是 DSN / 主机名 / 端口）。
DEPENDENCY_TARGET_ID = "postgresql"

#: 平台健康规则登记表。生产者只能从这里取 (target_kind, condition, observed_state)，
#: 不接受任意表达式 / URL / 在线 settings（契约 §9.15 最后一段）。
PLATFORM_RULES: dict[str, dict[str, Any]] = {
    "dependency_unavailable": {
        "target_kind": "dependency",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("unavailable",),
        "title": "平台依赖不可用：{target}",
    },
    # 观测缺失用**独立 rule_id**（condition=observation_unknown），不回写 fault 段。
    "dependency_unobserved": {
        "target_kind": "dependency",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "平台依赖观测中断：{target}",
    },
    "control_service_abnormal_exit": {
        "target_kind": "control_service",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("abnormal_exit",),
        "title": "控制服务异常退出：{role}",
    },
    "control_service_start_failed": {
        "target_kind": "control_service",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("start_failed",),
        "title": "控制服务启动失败：{role}",
    },
}


def platform_control_target_id(role: str) -> str:
    """控制服务目标的不透明登记 ID（四个控制各一个，role 另列在 `role` 列）。"""

    return f"control_service.{role}"


#: 同一持续段内的身份谓词（不含 condition：一段只有一种 condition）。
_PLATFORM_IDENTITY_SQL = (
    "scope = 'platform' AND type = %s"
    " AND evidence_json->>'target_kind' = %s"
    " AND evidence_json->>'target_id' = %s"
    " AND evidence_json->>'rule_id' = %s"
    " AND COALESCE(evidence_json->>'rule_version', '') = %s"
    " AND COALESCE(evidence_json->>'monitoring_revision', '') = %s"
    " AND COALESCE(role, '') = %s"
)

#: 旧代次（monitoring_revision 不同）的 active 段：按 monitoring_ended 收口，保住最后事实。
_PLATFORM_STALE_SQL = (
    "UPDATE dfc_alert"
    " SET condition_state = 'resolved', resolved_at = %s,"
    " resolution_reason = 'monitoring_ended', revision = revision + 1,"
    " last_seen_at = %s"
    " WHERE scope = 'platform' AND type = %s"
    " AND evidence_json->>'target_kind' = %s"
    " AND evidence_json->>'target_id' = %s"
    " AND evidence_json->>'rule_id' = %s"
    " AND COALESCE(evidence_json->>'rule_version', '') = %s"
    " AND COALESCE(evidence_json->>'monitoring_revision', '') <> %s"
    " AND condition_state = 'active'"
)

_PLATFORM_ACTIVE_SQL = (
    "SELECT id, evidence_json FROM dfc_alert WHERE "
    + _PLATFORM_IDENTITY_SQL
    + " AND condition_state = 'active'"
    " ORDER BY ts DESC, id DESC LIMIT 1 FOR UPDATE"
)

_PLATFORM_INSERT_SQL = (
    "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
    " component, role, resource_kind, resource_id, safe_message, evidence_json,"
    " condition_state, last_seen_at, revision)"
    " VALUES (%s, %s, %s, %s, %s, %s, 'open', 'platform', %s, %s,"
    " 'platform_health', %s, %s, %s::jsonb, 'active', %s, 1)"
)

_PLATFORM_RENEW_SQL = (
    "UPDATE dfc_alert"
    " SET last_seen_at = %s, revision = revision + 1, level = %s, title = %s,"
    " safe_message = %s, evidence_json = %s::jsonb"
    " WHERE id = %s"
)

#: 恢复只收口同一段：resolution_reason=condition_recovered，observed_state 记 healthy。
_PLATFORM_CLOSE_SQL = (
    "UPDATE dfc_alert"
    " SET condition_state = 'resolved', resolved_at = %s,"
    " resolution_reason = %s, revision = revision + 1, last_seen_at = %s,"
    " evidence_json = jsonb_set(COALESCE(evidence_json, '{}'::jsonb),"
    " '{observed_state}', to_jsonb(%s::text), true)"
    " WHERE id = %s"
)

#: evidence_revision 的库内单调兜底：重启后本地计数归零也不会写出倒退的修订号。
_PLATFORM_MAX_REVISION_SQL = (
    "SELECT COALESCE(MAX((evidence_json->>'evidence_revision')::bigint), 0)"
    " AS revision FROM dfc_alert WHERE resource_kind = 'platform_health'"
)


def write_platform_health(
    dsn: str,
    *,
    rule_id: str,
    observed_state: str,
    control_role: str | None = None,
    evidence_revision: int | None = None,
    now: datetime | None = None,
    monitoring_revision: int = PLATFORM_MONITORING_REVISION,
    rule_version: int = PLATFORM_RULE_VERSION,
) -> dict[str, Any]:
    """写入 / 续写 / 收口一条平台健康告警。

    返回 ``{action, id, evidence_revision, occurrence_count}``，``action`` 取值：

    - ``created``：新开一个持续段；
    - ``renewed``：同一段续写（last_seen_at、occurrence_count 前进）；
    - ``suppressed``：旧证据或同修订重投 —— 只推进 last_seen_at，不涨 occurrence_count；
    - ``resolved``：新鲜正向证据收口（``condition_recovered``，observed_state=healthy）；
    - ``none``：healthy 但没有 active 段，无需动作。

    所有步骤在**一个事务**里：先拿该身份的 advisory 锁 → 旧代次按 monitoring_ended
    收口 → 查当前 active 段 → 据 observed_state 收口或续写。调用方（Supervisor）
    负责只在该报的时候调它；这里不做阈值判断，也不推测未观测到的状态。
    """

    from dfc.services.system import alerts as alert_service

    rule = PLATFORM_RULES.get(str(rule_id))
    if rule is None:
        raise ValueError(f"未登记的平台健康规则：{rule_id}")
    kind = str(rule["target_kind"])
    target = (
        DEPENDENCY_TARGET_ID
        if kind == "dependency"
        else platform_control_target_id(str(control_role or ""))
    )
    fields = alert_service.normalize_platform_health(
        target_kind=kind,
        target_id=target,
        rule_id=rule_id,
        rule_version=rule_version,
        condition=rule["condition"],
        observed_state=observed_state,
        monitoring_revision=monitoring_revision,
        control_role=control_role,
    )
    observed = str(fields["observed_state"])
    healthy = observed == alert_service.PLATFORM_OBSERVED_HEALTHY
    if not healthy and observed not in rule["observed_states"]:
        raise ValueError(f"规则 {rule_id} 不接受 observed_state={observed}")

    type_ = alert_service.platform_health_type(str(fields["rule_id"]))
    role = fields["role"]
    stamp = now or timeutil.utcnow()
    severity = str(rule["severity"])
    title = str(rule["title"]).format(role=role or "", target=target)
    message = (
        f"平台健康规则 {fields['rule_id']}：{observed}（目标 {target}）"
        if not healthy
        else f"平台健康规则 {fields['rule_id']} 已恢复（目标 {target}）"
    )
    identity = (
        type_,
        kind,
        target,
        str(fields["rule_id"]),
        str(fields["rule_version"]),
        str(fields["monitoring_revision"]),
        role or "",
    )

    with psycopg.connect(
        dsn,
        connect_timeout=DEPENDENCY_CONNECT_TIMEOUT,
        autocommit=False,
        row_factory=dict_row,
    ) as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"platform_health:{type_}:{kind}:{target}:{role or '-'}",),
        )
        # 代次切换：旧 monitoring_revision 的 active 段先按 monitoring_ended 收口，
        # 绝不能当成「恢复」（condition 不同段、rule_id 也可能不同）。
        conn.execute(
            _PLATFORM_STALE_SQL,
            (
                stamp,
                stamp,
                type_,
                kind,
                target,
                str(fields["rule_id"]),
                str(fields["rule_version"]),
                str(fields["monitoring_revision"]),
            ),
        )
        active = conn.execute(_PLATFORM_ACTIVE_SQL, identity).fetchone()

        if healthy:
            if active is None:
                return {"action": "none", "id": None, "evidence_revision": None,
                        "occurrence_count": 0}
            conn.execute(
                _PLATFORM_CLOSE_SQL,
                (
                    stamp,
                    alert_service.RESOLUTION_CONDITION_RECOVERED,
                    stamp,
                    observed,
                    active["id"],
                ),
            )
            return {"action": "resolved", "id": active["id"],
                    "evidence_revision": None, "occurrence_count": None}

        previous = dict(active.get("evidence_json") or {}) if active is not None else {}
        stored = int(previous.get("evidence_revision") or 0)
        if evidence_revision is not None and int(evidence_revision) <= stored:
            # 乱序旧证据 / 同修订重投：只推进 last_seen_at，不覆盖更新的观测，
            # 也不增加 occurrence_count（契约 §9.15「ACF-ALERT-03」）。
            conn.execute(
                "UPDATE dfc_alert SET last_seen_at = %s WHERE id = %s",
                (stamp, active["id"]),
            )
            return {"action": "suppressed", "id": active["id"],
                    "evidence_revision": stored,
                    "occurrence_count": previous.get("occurrence_count")}
        revision = (
            int(evidence_revision)
            if evidence_revision is not None
            else int(conn.execute(_PLATFORM_MAX_REVISION_SQL).fetchone()["revision"])
        )
        revision = max(revision, stored + 1)
        occurrence = int(previous.get("occurrence_count") or 0) + 1
        evidence = {
            "target_kind": kind,
            "target_id": target,
            "rule_id": fields["rule_id"],
            "rule_version": fields["rule_version"],
            "condition": fields["condition"],
            "observed_state": observed,
            "monitoring_revision": fields["monitoring_revision"],
            "evidence_revision": revision,
            "occurrence_count": occurrence,
        }
        payload = json.dumps(evidence, ensure_ascii=False)
        if active is not None:
            conn.execute(
                _PLATFORM_RENEW_SQL,
                (stamp, severity, title, message, payload, active["id"]),
            )
            return {"action": "renewed", "id": active["id"],
                    "evidence_revision": revision, "occurrence_count": occurrence}
        alert_id = ids.new_id("alert")
        conn.execute(
            _PLATFORM_INSERT_SQL,
            (
                alert_id,
                severity,
                type_,
                title,
                target,
                stamp,
                SERVICE,
                role,
                target,
                message,
                payload,
                stamp,
            ),
        )
        return {"action": "created", "id": alert_id,
                "evidence_revision": revision, "occurrence_count": occurrence}


def probe_dependency(
    dsn: str,
    *,
    source: str = DEPENDENCY_SOURCE,
    probe_sql: str = DEPENDENCY_PROBE_SQL,
    now: datetime | None = None,
    connect_timeout: int = DEPENDENCY_CONNECT_TIMEOUT,
    report_self: bool = True,
) -> dict[str, Any]:
    """独立短连接探测一次依赖数据库，并把事实写回 `dfc_dependency_status`。

    探测成功写 ``alive + ready + quality=valid``，并同时刷新 ``checked_at``（最近尝试）
    与 ``last_success_at``（上次成功）；查询失败写 ``unknown + quality=unknown`` 与稳定
    原因码 ``probe_failed: query_failed``，``checked_at`` 前进到本次尝试、``last_success_at``
    保留上次成功值（不冒充当前），只推进 ``received_at`` 与证据版本。异常文本只进
    事件日志，不写库、不回传。

    一次连接同时承担「探测」与「写回」：查询失败时连接仍可用（autocommit），所以失败
    也能落库。**建连本身就失败**（PG 真的死了）时这里直接抛异常 —— 那时本来也写不进去，
    由调用方记事件并保留表里上次事实，绝不伪造一行当前时间。

    返回写回后的那一行（时间已按 ``timeutil.fmt`` 转成 +08:00 字符串），供事件日志与
    报告使用；不返回/不记录 DSN。
    """

    observed = now or timeutil.utcnow()
    with psycopg.connect(
        dsn,
        connect_timeout=connect_timeout,
        autocommit=True,
        row_factory=dict_row,
    ) as conn:
        started = time.monotonic()
        failure: str | None = None
        try:
            conn.execute(probe_sql)
        except Exception:  # noqa: BLE001 —— 探测失败是事实，不是本函数的异常
            failure = f"{DEPENDENCY_FAILED_REASON}: query_failed"
        duration_ms = round((time.monotonic() - started) * 1000.0, 1)
        healthy = failure is None
        row = conn.execute(
            _DEPENDENCY_UPSERT,
            (
                DEPENDENCY_COMPONENT,
                "alive" if healthy else "unknown",
                "ready" if healthy else "unknown",
                observed,
                observed if healthy else None,
                timeutil.utcnow(),
                source,
                "valid" if healthy else "unknown",
                None if healthy else failure,
            ),
        ).fetchone()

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
        "duration_ms": duration_ms,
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
        try:
            result = writer(
                rule_id=rule_id,
                observed_state=observed_state,
                control_role=control_role,
            )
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

    # ── 生命周期 ─────────────────────────────────────────────────────────

    def start(self, role: str) -> dict[str, Any]:
        """拉起一个控制。"""

        try:
            child = self._spawn(role)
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
                self._control_recovered(role)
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

        # 平台健康：非预期退出立即 critical（预期停止/启动失败已由调用方另行处理）。
        if code == 0:
            self._platform_control_stable.discard(role)
        elif notify:
            self._control_fault(
                role, "control_service_abnormal_exit", "abnormal_exit"
            )

        if code == 0:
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
            )
            return self._event(
                "monitor_exit",
                f"控制 {role} 正常退出（exit=0，累计退出 {state.exits} 次），不重启",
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

    def tick(self, *, dry_run: bool = False) -> list[dict[str, Any]]:
        """走一轮巡检：按依赖采集间隔探一次依赖库（可选），再看活着的/该拉起的控制。"""

        events: list[dict[str, Any]] = []
        now = self._clock()
        if not dry_run and self._dependency_probe_due(now):
            self._last_dependency_probe = now
            probe_event = self._probe_dependency_once()
            if probe_event is not None:
                events.append(probe_event)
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
            if state.abandoned or state.stopped:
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
            "dependency": self.dependency,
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
        放弃态 → `EXIT_BACKOFF`；否则 `common.EXIT_OK`。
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
