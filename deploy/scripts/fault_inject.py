#!/usr/bin/env python3
"""DFC NODE 故障注入实验台（`docs/impl/文档与实现差异.md` §3.7 第 36 条）。

设计目标只有一个：把「八类运行证据矩阵」变成**可重复执行、默认不执行**的材料。
脚本本身不是验收结论；它只负责按固定顺序打印（或在显式授权后执行）命令，
并把结果写进 `deploy/evidence/task36-<场景>.txt` 模板。

安全边界：

* **默认 dry-run**：只打印命令列表，不构造 subprocess、不发起 HTTP、不 sleep。
* 任何执行都需要 `--execute --confirm`；缺一个就拒绝（退出码 2）。
* `--env prod` 还必须显式加 `--allow-production`（退出码 3），否则拒绝。
* 真机命令全部以 argv 列表给出，绝不经过 shell 拼接；`--pid` 等参数只接受数字。
* 本脚本不读口令；HTTP 只从环境变量取 Bearer token（默认 `DFC_TOKEN`）。

场景（子命令）：
    kill-single / kill-all / launcher-fault / host-reboot / network-partition /
    pg-fault / crash-loop / disabled-boot / concurrent-recover / ack-loss

用法示例：
    python deploy/scripts/fault_inject.py --list
    python deploy/scripts/fault_inject.py --scenario kill-single --node-id node-a --pid 4321
    python deploy/scripts/fault_inject.py --scenario kill-all --node-id node-a \
        --execute --confirm --evidence-out deploy/evidence/task36-kill-all-$(date +%Y%m%d-%H%M%S).txt

真机执行前先读 `deploy/evidence/task36-<场景>.txt` 模板；执行后逐项填写，
`结论` 只能填 PASS/FAIL/PARTIAL，dry-run 不得填 PASS。
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

SCRIPT_VERSION = "1.0"
DEFAULT_API_BASE = "http://127.0.0.1:8000"
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2
EXIT_REFUSED = 3

#: 场景 → 必须在 CLI 上给出的参数（属性名）。`node_id` 对所有场景都必需，单独检查。
REQUIRED_PARAMS: dict[str, tuple[str, ...]] = {
    "kill-single": ("pid",),
    "kill-all": (),
    "launcher-fault": (),
    "host-reboot": (),
    "network-partition": ("peer_host",),
    "pg-fault": ("pg_service",),
    "crash-loop": (),
    "disabled-boot": (),
    "concurrent-recover": ("control_revision",),
    "ack-loss": (),
}

#: 只有重启类场景有 post 阶段（重启/禁用开机后的接线核对）。
POST_SCENARIOS = frozenset({"host-reboot", "disabled-boot"})

#: 场景中文标题。
TITLES: dict[str, str] = {
    "kill-single": "单组件 KILL（worker/report/NATS 之一）",
    "kill-all": "全 KILL（worker + report + NATS 同时停）",
    "launcher-fault": "launcher 故障（错误安装目录/入口失败）",
    "host-reboot": "主机重启",
    "network-partition": "断网（防火墙隔离控制面/DB/NATS 对端）",
    "pg-fault": "PG 故障（数据库服务停止）",
    "crash-loop": "崩溃循环（连续启停 worker）",
    "disabled-boot": "禁用后开机（boot 任务禁用后重启）",
    "concurrent-recover": "并发 recover（同一节点两个 recover 操作）",
    "ack-loss": "丢 ACK（JetStream PubAck 丢失演练）",
}


# --------------------------------------------------------------------------- #
# 计划模型：step 只描述「做什么」，不描述「怎么做」
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Exec:
    """一条 OS 命令。`expect` 取 any|zero|nonzero。"""

    argv: tuple[str, ...]
    note: str = ""
    expect: str = "any"
    env: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Http:
    """一次 HTTP 调用。`parallel` 相同的相邻步骤并发发出。"""

    method: str
    path: str
    body: Mapping[str, Any] | None = None
    expect: tuple[int, ...] = (200,)
    note: str = ""
    parallel: str | None = None
    expect_unreachable: bool = False


@dataclass(frozen=True)
class Sleep:
    seconds: float
    note: str = ""


@dataclass(frozen=True)
class Note:
    text: str


Step = Exec | Http | Sleep | Note


@dataclass(frozen=True)
class Scenario:
    key: str
    clause: str
    intent: str
    inject: tuple[Step, ...]
    observe: tuple[Step, ...] = ()
    verify: tuple[Step, ...] = ()
    recover: tuple[Step, ...] = ()
    post: tuple[Step, ...] = ()


@dataclass(frozen=True)
class Params:
    platform: str
    node_id: str
    api_base: str
    pid: int | None
    component: str
    install_dir: str
    service_prefix: str
    pg_service: str | None
    loops: int
    peer_host: str | None
    peer_port: int
    boot_task: str
    control_revision: int | None
    rule_name: str
    token_env: str
    drill_path: str
    drill_python: str


# --------------------------------------------------------------------------- #
# 平台命令
# --------------------------------------------------------------------------- #
def _svc(p: Params, name: str) -> str:
    return f"{p.service_prefix}-{name}"


def _stop(p: Params, name: str) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("sc.exe", "stop", _svc(p, name))
    return ("systemctl", "stop", _svc(p, name))


def _start(p: Params, name: str) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("sc.exe", "start", _svc(p, name))
    return ("systemctl", "start", _svc(p, name))


def _query(p: Params, name: str) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("sc.exe", "query", _svc(p, name))
    return ("systemctl", "status", "--no-pager", _svc(p, name))


def _kill_pid(p: Params, pid: int) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("taskkill", "/PID", str(pid), "/F")
    return ("kill", "-9", str(pid))


def _launcher(p: Params) -> tuple[str, ...]:
    if p.platform == "windows":
        return (f"{p.install_dir}\\start.cmd",)
    return (f"{p.install_dir}/start.sh",)


def _missing_dir(p: Params) -> str:
    return (
        f"{p.install_dir}\\__missing_launcher_target__"
        if p.platform == "windows"
        else f"{p.install_dir}/__missing_launcher_target__"
    )


def _firewall_add(p: Params) -> tuple[str, ...]:
    if p.platform == "windows":
        return (
            "netsh",
            "advfirewall",
            "firewall",
            "add",
            "rule",
            f"name={p.rule_name}",
            "dir=out",
            "action=block",
            "protocol=TCP",
            f"remoteip={p.peer_host}",
            f"remoteport={p.peer_port}",
        )
    return (
        "iptables",
        "-I",
        "OUTPUT",
        "1",
        "-p",
        "tcp",
        "-d",
        str(p.peer_host),
        "--dport",
        str(p.peer_port),
        "-j",
        "DROP",
    )


def _firewall_del(p: Params) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("netsh", "advfirewall", "firewall", "delete", "rule", f"name={p.rule_name}")
    return (
        "iptables",
        "-D",
        "OUTPUT",
        "-p",
        "tcp",
        "-d",
        str(p.peer_host),
        "--dport",
        str(p.peer_port),
        "-j",
        "DROP",
    )


def _firewall_note(p: Params) -> str:
    if p.platform == "windows":
        return "需要管理员 PowerShell；规则名固定，便于 --phase recover 精确删除。"
    return (
        "需要 root；iptables 规则不持久，重启即失效。用 iptables -D 精确删除，"
        "不要 flush 整张表（会同时放开其他隔离）。"
    )


def _readiness(p: Params, note: str = "", expect: tuple[int, ...] = (200, 503)) -> Http:
    return Http("GET", "/api/v1/readiness", expect=expect, note=note)


def _operations(p: Params, note: str = "") -> Http:
    return Http("GET", f"/api/v1/nodes/{p.node_id}/operations", note=note)


def _alerts(p: Params, note: str = "") -> Http:
    return Http("GET", "/api/v1/ops/alerts?scope=platform&size=100", note=note)


def _boot_task_cmd(p: Params, action: str) -> tuple[str, ...]:
    if p.platform == "windows":
        return ("schtasks", "/Change", "/TN", p.boot_task, f"/{action}")
    unit = _svc(p, "node")
    return ("systemctl", "enable" if action == "ENABLE" else "disable", unit)


# --------------------------------------------------------------------------- #
# 场景定义
# --------------------------------------------------------------------------- #
def build_scenario(key: str, p: Params) -> Scenario:
    if key == "kill-single":
        component = p.component
        return Scenario(
            key=key,
            clause="§3.7 36 / W-OPS-BOUNDARY",
            intent=f"只杀死 {component} 一个组件，验证 OS supervisor 独立补起、其余组件不受影响。",
            inject=(
                Note("前置：确认该 PID 属于本节点受管组件，不是控制面/数据库进程。"),
                Exec(_kill_pid(p, p.pid or 0), note=f"强制终止 {component}；不得先 stop_all。"),
            ),
            observe=(
                _readiness(p, note="kill 后 readiness 可能仍 200（API 未受损），不能据此断言组件已恢复。"),
                Exec(
                    ("tasklist", "/FI", f"PID eq {p.pid}") if p.platform == "windows"
                    else ("ps", "-p", str(p.pid), "-o", "pid=,stat=,comm="),
                    note="PID 消失只证明进程不在，不证明退出原因；以 OS supervisor 事件为准。",
                ),
                Sleep(5.0, note="给 supervisor 一个检测周期（默认 ≤5s）。"),
            ),
            verify=(
                _readiness(p, note="期望 supervisor 已补起且 readiness 200；否则记未通过。"),
                Exec(_query(p, component), note="服务应 running；记录新 PID 与启动时间。"),
                Note(
                    "断言：同一时刻只有一个新实例；旧 PID 不复用为唯一证据；"
                    "恢复时间从 supervisor 日志反查，入口 succeeded 不算恢复。"
                ),
            ),
            recover=(
                Exec(_start(p, component), note="若 supervisor 未补起，人工拉起并记录为什么。"),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "kill-all":
        return Scenario(
            key=key,
            clause="§3.7 36 / W-OPS-BOUNDARY",
            intent="worker、report、NATS 同时停，验证 report 不等待依赖、单组件耗尽不 stop_all、恢复顺序正确。",
            inject=(
                Note("顺序：worker → report → NATS（先摘消费者，最后停 broker）。"),
                Exec(_stop(p, "worker"), note="停 worker。"),
                Exec(_stop(p, "report"), note="停 report；report 不应因 worker/NATS 缺席而无限等待。"),
                Exec(_stop(p, "nats"), note="最后停 NATS；不清理 store/预留。"),
            ),
            observe=(
                _readiness(p, note="三组件全停后 readiness 通常 503；记录 blocked_reasons。"),
                Exec(_query(p, "worker"), note="确认已停。"),
                Exec(_query(p, "report"), note="确认已停。"),
                Exec(_query(p, "nats"), note="确认已停。"),
                Note("node.offline 需 180s+扫描后才出现；本场景不等待，另跑 node_offline_timing.py。"),
            ),
            verify=(
                Note(
                    "断言：控制面不因单组件耗尽 stop_all；恢复后角色只有 node 一项 active，"
                    "worker 不在 roles 里是设计（identity.py:2405-2409），不是隔离证明。"
                ),
                _operations(p, note="确认没有额外 stop/recover 操作被自动创建。"),
            ),
            recover=(
                Exec(_start(p, "nats"), note="先起 broker。"),
                Sleep(2.0),
                Exec(_start(p, "worker")),
                Exec(_start(p, "report")),
                _readiness(p, expect=(200,), note="期望最终 readiness 200；roles 四项齐全。"),
            ),
        )

    if key == "launcher-fault":
        return Scenario(
            key=key,
            clause="§3.7 36 / 启动归因",
            intent="launcher 失败（错误安装目录）时不得留下半启动树/双实例，且失败要可归因。",
            inject=(
                Note("前置：本节点所有 DFC 服务已停，避免把旧实例当成新实例。"),
                Exec(
                    _launcher(p) + ("--install-dir", _missing_dir(p)),
                    note="故意给不存在的安装目录；期望 launcher 非零退出并在 stderr 说明原因。",
                    expect="nonzero",
                ),
            ),
            observe=(
                _readiness(p, note="控制面可能仍 200；节点侧应为不可用，记录实际值。"),
                Exec(_query(p, "node"), note="期望 node 服务未 running。"),
                Exec(_query(p, "worker"), note="期望 worker 服务未 running。"),
            ),
            verify=(
                Note(
                    "断言：launcher 失败后没有新进程/新服务、无双 store writer；"
                    "从 launcher 日志反查发起者/执行者/原操作，不伪造 actor。"
                ),
            ),
            recover=(
                Exec(_launcher(p) + ("--install-dir", p.install_dir), note="用正确目录重新启动。"),
                Sleep(5.0),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "host-reboot":
        reboot = (
            ("shutdown", "/r", "/t", "60", "/c", "DFC fault injection: host reboot")
            if p.platform == "windows"
            else ("systemctl", "reboot")
        )
        return Scenario(
            key=key,
            clause="§3.7 36 / 主机重启",
            intent="整机重启后 OS 开机项把 node 拉起一次，不产生双实例、不丢持久状态。",
            inject=(
                Note("前置：证据已落盘；60 秒倒计时可用 shutdown /a 取消。"),
                Exec(reboot, note="重启主机；Linux 需要 root。"),
            ),
            observe=(),
            verify=(),
            post=(
                _readiness(p, note="开机后 readiness；未就绪时记录 blocked_reasons。"),
                Exec(_query(p, "node")),
                Exec(_query(p, "worker")),
                Exec(_query(p, "report")),
                Exec(
                    ("schtasks", "/Query", "/TN", p.boot_task, "/V", "/FO", "LIST")
                    if p.platform == "windows"
                    else ("systemctl", "status", "--no-pager", _svc(p, "node")),
                    note="核对开机项最后运行时间/结果，反查发起者与恢复代次。",
                ),
                _operations(p, note="确认没有重复的 recover/install 操作。"),
                _alerts(p, note="确认只有一段 node.offline（若重启前已失联）。"),
            ),
            recover=(
                Note("重启后由 OS 自动拉起，没有额外 recover 命令；拉起失败走 disabled-boot 的恢复路径。"),
            ),
        )

    if key == "network-partition":
        return Scenario(
            key=key,
            clause="§3.7 36 / 断网",
            intent="隔离节点到控制面/DB/NATS 的对端，验证不杀仍活进程、不清 store、不抢租、不重放未知效果。",
            inject=(
                Note(_firewall_note(p)),
                Exec(_firewall_add(p), note=f"阻断到 {p.peer_host}:{p.peer_port} 的出站 TCP。"),
            ),
            observe=(
                Sleep(5.0, note="等一个报告周期；失联判定要 180s，别把 5s 当失联。"),
                _readiness(p, note="本机 readiness 可能仍 200；节点健康看告警/节点列表，不看这里。"),
                _alerts(p, note="刚断 5s 不应有 node.offline；有就是提前判死。"),
            ),
            verify=(
                Note(
                    "断言：进程仍活着、store/预留未清理、未抢占租约、未知外部效果未重放；"
                    "node.offline 时序交给 node_offline_timing.py（180s 起、只一条）。"
                ),
            ),
            recover=(
                Exec(_firewall_del(p), note="删除精确规则；不要 flush。"),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "pg-fault":
        pg = p.pg_service or "<pg-service>"
        return Scenario(
            key=key,
            clause="§3.7 36 / PG 故障",
            intent="数据库不可用时控制面显式报 dependency failed，不杀 worker、不清预留。",
            inject=(
                Exec(
                    ("sc.exe", "stop", pg) if p.platform == "windows"
                    else ("systemctl", "stop", pg),
                    note="停 PG 服务（只停数据库，不停 NODE 组件）。",
                ),
            ),
            observe=(
                _readiness(p, note="期望 503，blocked_reasons 含 postgresql，dependencies.postgresql.state=failed。"),
                Exec(_query(p, "worker"), note="worker 应仍 running：PG 不可用不杀仍活进程。"),
            ),
            verify=(
                Note(
                    "断言：不清理 store/预留、不抢租、不重放 unknown；"
                    "PG 恢复后不自动补跑未知外部效果。"
                ),
            ),
            recover=(
                Exec(
                    ("sc.exe", "start", pg) if p.platform == "windows"
                    else ("systemctl", "start", pg),
                ),
                Sleep(5.0),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "crash-loop":
        kill_worker = (
            ("taskkill", "/IM", "dfc-worker.exe", "/F") if p.platform == "windows"
            else ("pkill", "-9", "-f", "dfc-worker")
        )
        inject: list[Step] = [
            Note(
                "按镜像名杀进程可能误伤同名进程；执行前用 tasklist/ps 核对只有本节点的 worker。"
            )
        ]
        for index in range(1, p.loops + 1):
            inject.append(Exec(_start(p, "worker"), note=f"第 {index}/{p.loops} 次启动。"))
            inject.append(Sleep(2.0))
            inject.append(Exec(kill_worker, note=f"第 {index}/{p.loops} 次强杀。"))
        return Scenario(
            key=key,
            clause="§3.7 36 / 崩溃循环",
            intent="连续启停触发 supervisor 退避，验证 2/4/8/16/30s 退避、600s 连续存活重置、第五次成功实例不被强停。",
            inject=tuple(inject),
            observe=(
                _readiness(p, note="连续崩溃后可能 503；记录实际状态。"),
                Exec(
                    ("dir", f"{p.install_dir}\\logs")
                    if p.platform == "windows"
                    else ("ls", "-l", f"{p.install_dir}/logs"),
                    note="supervisor 日志是退避/尝试次数的唯一可信来源（本脚本不解析）。",
                ),
            ),
            verify=(
                Note(
                    "断言：退避序列 2/4/8/16/30 秒；600s 连续存活后才重置预算；"
                    "预算耗尽后 OS/监管重启仍锁存；第五次已成功实例不得被强停。"
                ),
                Note("脚本只制造 3 次崩溃，用于取证，不判定退避是否合规。"),
            ),
            recover=(
                Exec(_start(p, "worker")),
                Sleep(5.0),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "disabled-boot":
        return Scenario(
            key=key,
            clause="§3.7 36 / 禁用后开机",
            intent="boot 任务被禁用后重启，节点不应被拉起；恢复启用后只拉起一次。",
            inject=(
                Exec(_boot_task_cmd(p, "DISABLE"), note="禁用 node 开机任务/unit。"),
                Note("然后手工重启主机，再运行：--scenario disabled-boot --phase post。"),
            ),
            observe=(),
            verify=(),
            post=(
                Exec(
                    ("schtasks", "/Query", "/TN", p.boot_task, "/V", "/FO", "LIST")
                    if p.platform == "windows"
                    else ("systemctl", "is-enabled", _svc(p, "node")),
                    note="期望 Disabled/disabled；非零退出也可能是 disabled，记录原文。",
                ),
                Exec(_query(p, "node"), note="期望未 running（禁用不得被开机覆盖）。"),
                Exec(_query(p, "worker"), note="期望未 running。"),
                _readiness(
                    p,
                    note="若 API 与节点同机，预期连接失败；不可达本身符合预期。",
                    expect=(200, 503),
                ),
            ),
            recover=(
                Exec(_boot_task_cmd(p, "ENABLE"), note="恢复开机任务/unit。"),
                Exec(
                    ("schtasks", "/Run", "/TN", p.boot_task)
                    if p.platform == "windows"
                    else ("systemctl", "start", _svc(p, "node")),
                    note="立即拉起一次，不必等下一次开机。",
                ),
                Sleep(5.0),
                _readiness(p, expect=(200,)),
            ),
        )

    if key == "concurrent-recover":
        op_a, op_b = str(uuid.uuid4()), str(uuid.uuid4())
        body = {
            "kind": "recover",
            "expected_control_revision": p.control_revision,
        }
        return Scenario(
            key=key,
            clause="§3.7 36 / 并发 recover",
            intent="同一节点并发两个 recover，只允许一个建新恢复代次，不得多开实例/多清预算。",
            inject=(
                Note("两个请求使用不同 operation_id；不复用同一 id 来伪造幂等。"),
                Http(
                    "POST",
                    f"/api/v1/nodes/{p.node_id}/operations",
                    body={**body, "operation_id": op_a},
                    expect=(200, 202, 409),
                    parallel="recover",
                    note="并发 recover #1。",
                ),
                Http(
                    "POST",
                    f"/api/v1/nodes/{p.node_id}/operations",
                    body={**body, "operation_id": op_b},
                    expect=(200, 202, 409),
                    parallel="recover",
                    note="并发 recover #2。",
                ),
            ),
            observe=(
                _operations(p, note="列出该节点的操作；核对 recover 只有一条被接受。"),
            ),
            verify=(
                Note(
                    "断言：恰好一个请求 2xx，另一个 409 node.operation_conflict；"
                    "若两个都 2xx，或多出恢复代次/实例，本场景 FAIL。"
                ),
            ),
            recover=(
                Note("若出现双 recover，按运维手册撤销多余代次并记录未通过；脚本不自动删。"),
            ),
        )

    if key == "ack-loss":
        return Scenario(
            key=key,
            clause="§3.7 36 / 丢 ACK",
            intent="JetStream PubAck 丢失时按同一 Nats-Msg-Id 至多重试 1 次，仍失败报 outcome=unknown，不静默无限重试。",
            inject=(
                Note(
                    "复用仓库已有受守卫演练（DFC_NATS_DRILL=1）；它只在显式环境变量下运行，"
                    "不会污染常规单测。"
                ),
                Exec(
                    (p.drill_python, "-m", "pytest", p.drill_path, "-q"),
                    note="运行受 DFC_NATS_DRILL=1 守卫的 JetStream 丢 ACK 演练。",
                    env={"DFC_NATS_DRILL": "1"},
                    expect="zero",
                ),
            ),
            observe=(
                Note(
                    "从 drill 输出核对：发布成功但 PubAck 丢 → 同 msg id 重试 ≤1 次；"
                    "stream 去重窗口内同 id 只存一条。"
                ),
            ),
            verify=(
                Note(
                    "断言：拿不到 PubAck 最终抛 nats_publish_failed/outcome=unknown；"
                    "不把重试当 exactly-once，不无限重试，失败由调用方补账。"
                ),
            ),
            recover=(
                Note("broker 可达后重建连接即可；丢 ACK 本身不需要恢复动作，禁止伪造 ACK。"),
            ),
        )

    raise KeyError(f"未知场景：{key}")


# --------------------------------------------------------------------------- #
# 参数校验
# --------------------------------------------------------------------------- #
class UsageError(Exception):
    """参数不合法（退出码 2）。"""


class Refused(Exception):
    """安全边界拒绝（退出码 3）。"""


def _platform(value: str) -> str:
    if value != "auto":
        return value
    return "windows" if os.name == "nt" else "linux"


def make_params(args: argparse.Namespace) -> Params:
    platform = _platform(args.platform)
    token_env = args.token_env
    if not token_env or not all(ch.isalnum() or ch == "_" for ch in token_env):
        raise UsageError("--token-env 必须是合法的环境变量名")
    return Params(
        platform=platform,
        node_id=args.node_id or "",
        api_base=args.api_base.rstrip("/"),
        pid=args.pid,
        component=args.component,
        install_dir=args.install_dir or (
            r"C:\ProgramData\dfc" if platform == "windows" else "/opt/dfc"
        ),
        service_prefix=args.service_prefix,
        pg_service=args.pg_service,
        loops=args.loops,
        peer_host=args.peer_host,
        peer_port=args.peer_port,
        boot_task=args.boot_task,
        control_revision=args.control_revision,
        rule_name=args.rule_name,
        token_env=token_env,
        drill_path=args.drill_path,
        drill_python=args.drill_python or sys.executable,
    )


def validate(args: argparse.Namespace, params: Params) -> str:
    """返回平台化后的场景 key；任何不合法输入抛 UsageError/Refused。"""
    if args.scenario not in TITLES:
        raise UsageError(f"未知场景 {args.scenario!r}；用 --list 查看")
    if not params.node_id.strip():
        raise UsageError("--node-id 是必需参数（所有场景都要定位节点）")
    if not (params.api_base.startswith("http://") or params.api_base.startswith("https://")):
        raise UsageError("--api-base 必须是 http(s) 地址")
    if params.pid is not None and params.pid <= 0:
        raise UsageError("--pid 必须是正整数")
    if params.loops < 1 or params.loops > 20:
        raise UsageError("--loops 必须在 1..20")
    if params.peer_port < 1 or params.peer_port > 65535:
        raise UsageError("--peer-port 必须在 1..65535")
    if args.timeout <= 0:
        raise UsageError("--timeout 必须为正数秒")
    if args.phase not in ("before", "post", "recover"):
        raise UsageError("--phase 只能是 before|post|recover")
    if args.phase == "post" and args.scenario not in POST_SCENARIOS:
        raise UsageError(f"{args.scenario} 没有 post 阶段；只有 {sorted(POST_SCENARIOS)} 有")
    if args.confirm and not args.execute:
        raise UsageError("--confirm 只与 --execute 一起使用；默认 dry-run 不需要确认")
    if args.execute and not args.confirm:
        raise UsageError("执行故障注入必须显式 --execute --confirm（默认 dry-run）")
    if args.env == "prod" and not args.allow_production:
        raise Refused("生产环境（--env prod）必须再加 --allow-production；拒绝执行")
    missing = [
        name
        for name in REQUIRED_PARAMS[args.scenario]
        if getattr(params, name) in (None, "")
    ]
    if missing:
        flags = "、".join("--" + name.replace("_", "-") for name in missing)
        raise UsageError(f"场景 {args.scenario} 缺少必需参数：{flags}")
    if params.control_revision is not None and params.control_revision < 0:
        raise UsageError("--control-revision 不能为负")
    return args.scenario


# --------------------------------------------------------------------------- #
# 计划展开
# --------------------------------------------------------------------------- #
def plan_steps(scenario: Scenario, phase: str) -> list[tuple[str, Step]]:
    if phase == "recover":
        return [("recover", s) for s in scenario.recover]
    if phase == "post":
        return [("post", s) for s in scenario.post]
    steps: list[tuple[str, Step]] = []
    steps += [("inject", s) for s in scenario.inject]
    steps += [("observe", s) for s in scenario.observe]
    steps += [("verify", s) for s in scenario.verify]
    if scenario.key in POST_SCENARIOS:
        steps.append(("verify", Note("重启/开机后运行：--phase post")))
    return steps


def format_argv(argv: Sequence[str]) -> str:
    """跨平台可读的命令行展示；只用于打印/证据，不用于执行。"""
    rendered = []
    for arg in argv:
        text = str(arg)
        if not text or any(ch in text for ch in ' \t"'):
            rendered.append('"' + text.replace('"', '\\"') + '"')
        else:
            rendered.append(text)
    return " ".join(rendered)


def _curl(p: Params, step: Http) -> str:
    parts = ["curl", "-sS", "-X", step.method, "-H", f'"Authorization: Bearer ${p.token_env}"']
    if step.body is not None:
        parts += ["-H", '"Content-Type: application/json"', "--data", json.dumps(step.body, ensure_ascii=False)]
    parts.append(f"{p.api_base}{step.path}")
    return " ".join(parts)


def render_plan(
    scenario: Scenario,
    params: Params,
    steps: Sequence[tuple[str, Step]],
    *,
    mode: str,
    argv: Sequence[str],
) -> str:
    lines = [
        f"# DFC fault_inject v{SCRIPT_VERSION}  场景={scenario.key}  阶段={argv_phase(argv)}",
        f"# 标题：{TITLES[scenario.key]}",
        f"# 条款：{scenario.clause}",
        f"# 目的：{scenario.intent}",
        f"# 模式：{mode}",
        f"# 平台：{params.platform}  API：{params.api_base}  节点：{params.node_id}",
    ]
    if mode == "dry-run":
        lines += [
            "# 默认 dry-run：以下命令只打印，未执行、未联网、未 sleep。",
            "# 真正执行：--execute --confirm；生产再加 --env prod --allow-production。",
        ]
    for phase, step in steps:
        if isinstance(step, Note):
            lines.append(f"[{phase}] # {step.text}")
        elif isinstance(step, Exec):
            env = " ".join(f"{k}={v}" for k, v in sorted(step.env.items()))
            prefix = f"{env} " if env else ""
            lines.append(f"[{phase}] {prefix}{format_argv(step.argv)}")
            if step.note:
                lines.append(f"[{phase}]   # {step.note}")
        elif isinstance(step, Http):
            lines.append(f"[{phase}] {_curl(params, step)}")
            if step.note:
                lines.append(f"[{phase}]   # {step.note}（期望 HTTP {step.expect}）")
        elif isinstance(step, Sleep):
            lines.append(f"[{phase}] sleep {step.seconds:g}s  # {step.note}")
    return "\n".join(lines) + "\n"


def argv_phase(argv: Sequence[str]) -> str:
    for index, item in enumerate(argv):
        if item == "--phase" and index + 1 < len(argv):
            return argv[index + 1]
    return "before"


def plan_json(
    scenario: Scenario, params: Params, steps: Sequence[tuple[str, Step]], *, mode: str
) -> dict[str, Any]:
    def encode(step: Step) -> dict[str, Any]:
        if isinstance(step, Note):
            return {"kind": "note", "text": step.text}
        if isinstance(step, Exec):
            return {
                "kind": "exec",
                "argv": list(step.argv),
                "env": dict(step.env),
                "expect": step.expect,
                "note": step.note,
            }
        if isinstance(step, Http):
            return {
                "kind": "http",
                "method": step.method,
                "path": step.path,
                "body": step.body,
                "expect": list(step.expect),
                "parallel": step.parallel,
                "note": step.note,
            }
        return {"kind": "sleep", "seconds": step.seconds, "note": step.note}

    return {
        "script": "fault_inject",
        "version": SCRIPT_VERSION,
        "scenario": scenario.key,
        "title": TITLES[scenario.key],
        "clause": scenario.clause,
        "intent": scenario.intent,
        "mode": mode,
        "platform": params.platform,
        "node_id": params.node_id,
        "api_base": params.api_base,
        "steps": [{"phase": phase, **encode(step)} for phase, step in steps],
    }


# --------------------------------------------------------------------------- #
# 执行器（只在 --execute 时构造）
# --------------------------------------------------------------------------- #
@dataclass
class CommandResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""


class Runner:
    def run(
        self, argv: Sequence[str], *, timeout: float, env: Mapping[str, str] | None = None
    ) -> CommandResult:  # pragma: no cover - 接口
        raise NotImplementedError


class SubprocessRunner(Runner):
    def run(self, argv, *, timeout, env=None) -> CommandResult:
        child_env = dict(os.environ)
        if env:
            child_env.update(env)
        try:
            completed = subprocess.run(
                list(argv),
                capture_output=True,
                text=True,
                timeout=timeout,
                env=child_env,
                shell=False,
            )
            return CommandResult(completed.returncode, completed.stdout, completed.stderr)
        except FileNotFoundError as exc:
            return CommandResult(127, "", str(exc))
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout or ""
            err = exc.stderr or ""
            if isinstance(out, bytes):
                out = out.decode("utf-8", "replace")
            if isinstance(err, bytes):
                err = err.decode("utf-8", "replace")
            return CommandResult(124, out, err + f"\n[timeout after {timeout}s]")


@dataclass
class HttpResult:
    status: int
    payload: Any = None
    error: str = ""


class HttpClient:
    def __init__(self, base_url: str, token: str | None, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def request(self, method: str, path: str, body: Mapping[str, Any] | None) -> HttpResult:
        import urllib.error
        import urllib.request

        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read().decode("utf-8", "replace")
                return HttpResult(response.status, _maybe_json(raw))
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            return HttpResult(exc.code, _maybe_json(raw), error=str(exc.reason))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return HttpResult(0, None, error=str(exc))


def _maybe_json(raw: str) -> Any:
    try:
        return json.loads(raw) if raw else None
    except json.JSONDecodeError:
        return raw


@dataclass
class StepOutcome:
    phase: str
    kind: str
    description: str
    status: str
    detail: str = ""


def execute(
    steps: Sequence[tuple[str, Step]],
    params: Params,
    *,
    runner: Runner,
    http: HttpClient,
    timeout: float,
    sleep: Callable[[float], None] = time.sleep,
) -> list[StepOutcome]:
    outcomes: list[StepOutcome] = []
    index = 0
    while index < len(steps):
        phase, step = steps[index]
        if isinstance(step, Http) and step.parallel:
            group = []
            while index < len(steps):
                next_phase, next_step = steps[index]
                if not (
                    isinstance(next_step, Http)
                    and next_step.parallel == step.parallel
                    and next_phase == phase
                ):
                    break
                group.append((next_phase, next_step))
                index += 1
            outcomes.extend(_run_parallel(group, params, http=http))
            if any(outcome.status == "failed" for outcome in outcomes):
                break
            continue
        outcomes.append(_run_one(phase, step, params, runner=runner, http=http, timeout=timeout, sleep=sleep))
        index += 1
        if outcomes[-1].status == "failed":
            break
    return outcomes


def _run_parallel(
    group: Sequence[tuple[str, Http]], params: Params, *, http: HttpClient
) -> list[StepOutcome]:
    from concurrent.futures import ThreadPoolExecutor

    def call(item: tuple[str, Http]) -> StepOutcome:
        phase, step = item
        result = http.request(step.method, step.path, step.body)
        ok = result.status in step.expect or (step.expect_unreachable and result.status == 0)
        return StepOutcome(
            phase,
            "http",
            f"{step.method} {step.path}",
            "ok" if ok else "failed",
            f"HTTP {result.status} {result.error}".strip(),
        )

    with ThreadPoolExecutor(max_workers=len(group)) as pool:
        return list(pool.map(call, group))


def _run_one(
    phase: str,
    step: Step,
    params: Params,
    *,
    runner: Runner,
    http: HttpClient,
    timeout: float,
    sleep: Callable[[float], None],
) -> StepOutcome:
    if isinstance(step, Note):
        return StepOutcome(phase, "note", step.text[:80], "ok", step.text)
    if isinstance(step, Sleep):
        sleep(step.seconds)
        return StepOutcome(phase, "sleep", f"sleep {step.seconds:g}s", "ok")
    if isinstance(step, Exec):
        result = runner.run(step.argv, timeout=timeout, env=step.env)
        if step.expect == "zero" and result.returncode != 0:
            status = "failed"
        elif step.expect == "nonzero" and result.returncode == 0:
            status = "failed"
        else:
            status = "ok"
        detail = f"exit={result.returncode}"
        if result.stderr.strip():
            detail += f" stderr={result.stderr.strip()[:500]}"
        return StepOutcome(phase, "exec", format_argv(step.argv), status, detail)
    result = http.request(step.method, step.path, step.body)
    ok = result.status in step.expect or (step.expect_unreachable and result.status == 0)
    return StepOutcome(
        phase,
        "http",
        f"{step.method} {step.path}",
        "ok" if ok else "failed",
        f"HTTP {result.status} {result.error}".strip(),
    )


# --------------------------------------------------------------------------- #
# 证据骨架
# --------------------------------------------------------------------------- #
EVIDENCE_FIELDS = ("时间", "版本", "环境", "命令", "观测", "结论", "未通过项")


def write_evidence(
    path: str,
    scenario: Scenario,
    params: Params,
    steps: Sequence[tuple[str, Step]],
    outcomes: Sequence[StepOutcome],
    *,
    mode: str,
) -> None:
    stamp = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S%z")
    lines = [
        f"# DFC §3.7 36 故障注入证据：{scenario.key}（{TITLES[scenario.key]}）",
        f"# 生成：fault_inject v{SCRIPT_VERSION}  mode={mode}",
        f"时间: {stamp}",
        f"版本: fault_inject={SCRIPT_VERSION} dfc_version={os.environ.get('DFC_VERSION', 'unknown')}",
        f"环境: 平台={params.platform} 节点={params.node_id} API={params.api_base} "
        f"部署根={params.install_dir}",
        "命令:",
    ]
    for phase, step in steps:
        if isinstance(step, Note):
            lines.append(f"  [{phase}] # {step.text}")
        elif isinstance(step, Exec):
            lines.append(f"  [{phase}] {format_argv(step.argv)}")
        elif isinstance(step, Http):
            lines.append(f"  [{phase}] {_curl(params, step)}")
        else:
            lines.append(f"  [{phase}] sleep {step.seconds:g}s")
    lines.append("观测:")
    if outcomes:
        for outcome in outcomes:
            lines.append(f"  [{outcome.phase}/{outcome.kind}] {outcome.status}: {outcome.detail}")
    else:
        lines.append("  （dry-run 未执行；真机执行后粘贴 readiness/roles/dependencies/组件/告警/收敛时间）")
    lines.append(f"结论: {'UNRUN（dry-run，未执行）' if mode != 'execute' else 'PARTIAL（待人工核对断言后改 PASS/FAIL）'}")
    lines.append("未通过项: （逐条列出失败断言；无则写“无”）")
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fault_inject.py",
        description="DFC NODE 故障注入实验台（默认 dry-run，只打印命令）。",
    )
    parser.add_argument("--scenario", choices=sorted(TITLES), help="故障场景")
    parser.add_argument("--list", action="store_true", help="列出场景与条款")
    parser.add_argument("--node-id", help="目标节点 id")
    parser.add_argument("--api-base", default=DEFAULT_API_BASE)
    parser.add_argument("--token-env", default="DFC_TOKEN", help="Bearer token 环境变量名")
    parser.add_argument("--platform", choices=("auto", "windows", "linux"), default="auto")
    parser.add_argument("--component", choices=("worker", "report", "nats"), default="worker")
    parser.add_argument("--pid", type=int, help="kill-single 的目标 PID")
    parser.add_argument("--install-dir", help="DFC 部署根（默认 Windows C:\\ProgramData\\dfc）")
    parser.add_argument("--service-prefix", default="dfc", help="服务名前缀（默认 dfc）")
    parser.add_argument("--pg-service", help="pg-fault 的 PG 服务名（必需）")
    parser.add_argument("--loops", type=int, default=3, help="crash-loop 次数（1..20）")
    parser.add_argument("--peer-host", help="network-partition 的对端主机/IP（必需）")
    parser.add_argument("--peer-port", type=int, default=8000)
    parser.add_argument("--boot-task", default="DFC Node Boot")
    parser.add_argument("--control-revision", type=int, help="concurrent-recover 的 expected_control_revision")
    parser.add_argument("--rule-name", default="DFC-fault-inject-block")
    parser.add_argument("--drill-path", default="tests/integration/test_jetstream_ack_loss.py")
    parser.add_argument("--drill-python", help="运行丢 ACK 演练的 Python（默认当前解释器）")
    parser.add_argument("--phase", choices=("before", "post", "recover"), default="before")
    parser.add_argument("--env", choices=("dev", "staging", "prod"), default="dev")
    parser.add_argument("--execute", action="store_true", help="真正执行（需同时 --confirm）")
    parser.add_argument("--confirm", action="store_true", help="确认已读模板并接受风险")
    parser.add_argument("--allow-production", action="store_true")
    parser.add_argument("--timeout", type=float, default=60.0, help="单条命令超时秒")
    parser.add_argument("--json", action="store_true", help="输出机器可读计划")
    parser.add_argument("--evidence-out", help="写证据骨架到该路径")
    return parser


def _list_text() -> str:
    lines = ["场景                条款/用途"]
    for key in TITLES:
        lines.append(f"{key:20s} {TITLES[key]}")
    lines.append("")
    lines.append("所有场景默认 dry-run；执行需 --execute --confirm。")
    return "\n".join(lines)


def main(
    argv: Sequence[str] | None = None,
    *,
    runner: Runner | None = None,
    http: HttpClient | None = None,
    out: Any = None,
    err: Any = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    out = out or sys.stdout
    err = err or sys.stderr
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:  # argparse 自己打印错误
        return int(exc.code or 0)
    if args.list:
        print(_list_text(), file=out)
        return EXIT_OK
    if not args.scenario:
        print("必须给出 --scenario 或 --list", file=err)
        print(_list_text(), file=err)
        return EXIT_USAGE

    try:
        params = make_params(args)
        scenario_key = validate(args, params)
    except UsageError as exc:
        print(f"参数错误：{exc}", file=err)
        return EXIT_USAGE
    except Refused as exc:
        print(f"拒绝执行：{exc}", file=err)
        return EXIT_REFUSED

    scenario = build_scenario(scenario_key, params)
    steps = plan_steps(scenario, args.phase)
    mode = "execute" if args.execute else "dry-run"

    if args.json:
        print(json.dumps(plan_json(scenario, params, steps, mode=mode), ensure_ascii=False, indent=2), file=out)
    else:
        print(render_plan(scenario, params, steps, mode=mode, argv=argv), file=out)

    outcomes: list[StepOutcome] = []
    if args.execute:
        if http is None:
            token = os.environ.get(params.token_env)
            if token is None and any(isinstance(step, Http) for _, step in steps):
                print(
                    f"拒绝执行：场景包含 HTTP 调用，但环境变量 {params.token_env} 未设置",
                    file=err,
                )
                return EXIT_REFUSED
            http = HttpClient(params.api_base, token, timeout=args.timeout)
        runner = runner or SubprocessRunner()
        outcomes = execute(
            steps, params, runner=runner, http=http, timeout=args.timeout, sleep=sleep
        )
        for outcome in outcomes:
            print(
                f"[{outcome.phase}/{outcome.kind}] {outcome.status.upper()}: {outcome.description}"
                + (f"  ({outcome.detail})" if outcome.detail else ""),
                file=out,
            )
        failed = [o for o in outcomes if o.status == "failed"]
        if failed:
            print(f"结果：FAIL（{len(failed)} 步不符合预期）", file=err)
        else:
            print("结果：OK（仍需人工核对断言后才能填 PASS）", file=out)

    if args.evidence_out:
        write_evidence(
            args.evidence_out,
            scenario,
            params,
            steps,
            outcomes,
            mode=mode,
        )
        print(f"证据骨架：{args.evidence_out}", file=out)

    return EXIT_FAIL if any(o.status == "failed" for o in outcomes) else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
