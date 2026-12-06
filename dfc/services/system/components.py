"""组件状态与存活（契约 §9.17.4、可观测性 §4.3）。

这个模块回答两个问题，且只回答这两个：

1. 本机五个控制服务（``dfc-api`` / ``dfc-scheduler`` / ``dfc-resource`` /
   ``dfc-node`` / ``dfc-monitor``）现在是什么状态；
2. 某个 NODE 的 ``worker`` / ``report`` / ``nats`` 三项现在是什么状态。

**状态从哪来（取证）**
----------------------
控制服务的唯一合法取证入口是「本机固定 OS 监管入口」：Linux 上是 systemd 单元
（``deploy/systemd/*.service``），Windows 上是 WinSW 服务；没有 systemd 时退化为
``/proc`` 进程身份比对（标准库，不用 psutil）。**拿不到证据就是 unknown**——端口
能连、日志在刷、心跳没断都**不是**存活证据（§9.17.4）。NODE 三项只来自 NODE 自己
按 60s 上送的报告（:func:`update_from_report`），控制面不主动扫描节点。

**为什么只存一行**
------------------
PG 只保存每个组件的「当前最新安全事实」+ ``evidence_revision``（表
``dfc_component_status``），不保存时间序列。``last_seen_at`` 是最近一次可信观测的
水位，不是当前状态；证据陈旧（>180s）时 ``quality=unknown``，``last_seen_at``
原样保留但不续期，也**不冒充**当前 liveness/readiness。

**采集节奏**
------------
默认 ``COLLECT_INTERVAL_SECONDS=60`` 一轮；每轮最多 ``COLLECT_BUDGET_SECONDS=3``
秒；进程内 single-flight；全局最多 ``MAX_IN_FLIGHT=8`` 轮在途。超时/过载只把这一轮
置为 unknown，不阻塞、不重试风暴。**GET 端点只读库，绝不触发探测**
（契约 §9.17.4 最后一句）；采集由 ``python -m dfc.services.system.components --once``
的定时器或显式 ``refresh_services`` 触发。
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

from dfc.common import timeutil

#: 五控制服务：契约 §9.17.4 的固定登记范围，按角色各唯一当前实例。
SERVICE_COMPONENTS: tuple[str, ...] = (
    "dfc-api",
    "dfc-scheduler",
    "dfc-resource",
    "dfc-node",
    "dfc-monitor",
)

#: NODE 上固定三项（:340 起「NODE 固定 worker/report/nats 三项」）。
NODE_COMPONENTS: tuple[str, ...] = ("worker", "report", "nats")

#: 组件 → systemd 单元名。monitor 由独立 OS 监督者证明，因此它自己的单元就是证据。
_SYSTEMD_UNITS: dict[str, str] = {
    "dfc-api": "dfc-api.service",
    "dfc-scheduler": "dfc-sched.service",
    "dfc-resource": "dfc-resource.service",
    "dfc-node": "dfc-node.service",
    "dfc-monitor": "dfc-monitor.service",
}

#: 无 systemd 时的 /proc 进程身份标记（命令行里出现的、由部署入口拉起的模块名）。
_PROC_MARKERS: dict[str, tuple[str, ...]] = {
    "dfc-api": ("dfc.app", "dfc/app.py"),
    "dfc-scheduler": ("dfc.cli.scheduler", "dfc/cli/scheduler.py"),
    "dfc-resource": ("dfc.cli.resource", "dfc/cli/resource.py"),
    "dfc-node": ("dfc.cli.node_agent", "dfc/cli/node_agent.py"),
    "dfc-monitor": ("dfc.cli.monitor", "dfc/cli/monitor.py"),
}

#: 契约 §9.17.4 的固定阈值。
MAX_AGE_SECONDS = 180
CLOCK_SKEW_SECONDS = 30
COLLECT_INTERVAL_SECONDS = 60.0
COLLECT_BUDGET_SECONDS = 3.0
MAX_IN_FLIGHT = 8

#: NODE 上报的宿主机时钟与服务器时钟允许的偏差（与 §9.17.4 同值，独立常量便于单测）。
REPORT_CLOCK_SKEW_SECONDS = 30

#: reporter 的 fixed 进程组件集合（`dfc/cli/reporter.py` 的 COMPONENT_BY_ROLE）。
_KNOWN_PROCESS_COMPONENTS = frozenset({"report", "worker", "nats", "step"})

_LIVENESS = frozenset({"alive", "exited", "unknown"})
_READINESS = frozenset({"ready", "not_ready", "unknown"})


# ----------------------------------------------------------------------
# 证据模型（纯数据，便于单测）
# ----------------------------------------------------------------------
@dataclass(frozen=True)
class Evidence:
    """一次取证得到的组件事实。``unknown`` 必须带 ``quality_reason``。"""

    liveness: str
    readiness: str = "unknown"
    observed_at: datetime | None = None
    instance_id: str | None = None
    evidence_source: str = "none"
    quality: str = "valid"
    quality_reason: str | None = None
    reason_code: str | None = None

    def __post_init__(self) -> None:
        if self.liveness not in _LIVENESS or self.readiness not in _READINESS:
            raise ValueError(f"非法枚举：{self.liveness}/{self.readiness}")
        if self.quality not in {"valid", "unknown"}:
            raise ValueError(f"非法 quality：{self.quality}")
        if self.quality == "valid" and self.observed_at is None:
            raise ValueError("quality=valid 必须带 observed_at")
        if self.quality == "unknown" and not self.quality_reason:
            raise ValueError("quality=unknown 必须带 quality_reason")
        # exited 与 ready 不能同时成立（§9.17.4）。
        if self.liveness == "exited" and self.readiness == "ready":
            raise ValueError("exited 组件不可能 ready")

    def as_row(self, *, component: str, scope: str, node_id: str | None,
               received_at: datetime, boot_id: str | None = None,
               report_seq: int | None = None) -> tuple:
        """折算成 ``dfc_component_status`` 的一行（``last_seen_at`` 只随可信证据推进）。"""
        last_seen = self.observed_at if self.quality == "valid" else None
        return (
            scope,
            component,
            node_id,
            self.instance_id,
            self.liveness,
            self.readiness,
            _as_utc(self.observed_at),
            _as_utc(received_at),
            _as_utc(last_seen),
            self.evidence_source,
            self.quality,
            self.quality_reason,
            self.reason_code,
            boot_id,
            report_seq,
        )


def unknown(reason_code: str, quality_reason: str, *,
            source: str = "none", observed_at: datetime | None = None,
            instance_id: str | None = None) -> Evidence:
    """一条 unknown 证据（带安全原因，不伪造 PID 或时间）。"""
    return Evidence(
        liveness="unknown",
        readiness="unknown",
        observed_at=observed_at,
        instance_id=instance_id,
        evidence_source=source,
        quality="unknown",
        quality_reason=quality_reason,
        reason_code=reason_code,
    )


# ----------------------------------------------------------------------
# 取证：本机 OS 监管入口
# ----------------------------------------------------------------------
class HostSource:
    """本机固定 OS 监管入口的只读取证器。

    systemd 可用则读单元事实（``ActiveState`` / ``MainPID`` / ``InvocationID`` /
    ``ExecMainExitTimestamp`` / ``Result``）；不可用则退化为 ``/proc`` 进程身份。
    两者都拿不到就全部 ``unknown``——**不猜**。
    """

    def __init__(self, *, probe_root: str | None = None) -> None:
        #: 允许测试把 /proc 指到假目录（不碰真实主机）。
        self._probe_root = probe_root

    # -- 对外入口 ------------------------------------------------------
    def collect(self, *, checked_at: datetime | None = None) -> dict[str, Evidence]:
        """采集各服务的宿主事实；systemd 在前，``/proc`` 兜底。

        ``checked_at`` 是本轮采集时刻（缺省取 ``timeutil.utcnow()``）。现役事实的
        ``observed_at`` 必须用它：systemd 的 ``ExecMainStartTimestamp`` 只说明「何时
        启动」，长跑健康服务会被写成十天前，读侧按 180s 陈旧门把它降级成 unknown
        （SYS03）。
        """
        checked = _as_utc(checked_at) or timeutil.utcnow()
        systemd = self._systemd_facts()
        if systemd is not None:
            return {
                name: self._from_systemd(
                    name, systemd.get(_SYSTEMD_UNITS[name]), checked_at=checked,
                )
                for name in SERVICE_COMPONENTS
            }
        return self._from_proc()

    # -- systemd -------------------------------------------------------
    def _systemd_facts(self) -> dict[str, dict[str, str]] | None:
        """读所有单元的事实；systemd 不可用/超时/解析失败返回 None。"""
        root = "/run/systemd/system"
        if self._probe_root is None and not os.path.isdir(root):
            return None
        systemctl = shutil.which("systemctl")
        if systemctl is None:
            return None
        units = [_SYSTEMD_UNITS[name] for name in SERVICE_COMPONENTS]
        props = (
            "Id", "LoadState", "ActiveState", "SubState", "MainPID", "InvocationID",
            "Result", "ExecMainStatus", "ExecMainExitTimestamp", "ExecMainStartTimestamp",
        )
        command = [systemctl, "show", *units, *[f"-p={item}" for item in props]]
        try:
            completed = subprocess.run(
                command, capture_output=True, text=True, timeout=2.5, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if completed.returncode != 0:
            return None
        return _parse_systemctl_show(completed.stdout)

    @staticmethod
    def _from_systemd(
        name: str,
        facts: Mapping[str, str] | None,
        *,
        checked_at: datetime | None = None,
    ) -> Evidence:
        if not facts:
            return unknown(
                "unit_not_found",
                f"{_SYSTEMD_UNITS[name]} 未在任何可读的 OS 监管入口登记，无法证明存活或退出",
                source="systemd",
            )
        unit = _SYSTEMD_UNITS[name]
        active = (facts.get("ActiveState") or "").strip()
        load = (facts.get("LoadState") or "").strip()
        main_pid = _int_or_none(facts.get("MainPID"))
        invocation = (facts.get("InvocationID") or "").strip() or None
        if load == "not-found" or active == "":
            return unknown(
                "unit_not_found",
                f"{unit} 未登记（LoadState={load or 'missing'}），没有可核验的监管事实",
                source="systemd",
            )
        started = _parse_systemd_time(facts.get("ExecMainStartTimestamp"))
        # 现役事实的观测时刻 = 本轮读取时刻；启动时刻只在调用方没给读取时刻时兜底，
        # 且来源显式标成 systemd_start，不冒充一次新的读取（SYS03）。
        if checked_at is not None:
            observed_now: datetime = _as_utc(checked_at) or timeutil.utcnow()
            observed_source = "systemd"
        elif started is not None:
            observed_now, observed_source = started, "systemd_start"
        else:
            observed_now, observed_source = timeutil.utcnow(), "systemd"
        if active in {"active", "reloading"} and main_pid:
            return Evidence(
                liveness="alive",
                readiness="unknown",
                observed_at=observed_now,
                instance_id=invocation,
                evidence_source=observed_source,
            )
        if active == "activating" and main_pid:
            # 进程已起、业务可能未 ready：alive 成立，readiness 不猜。
            return Evidence(
                liveness="alive",
                readiness="unknown",
                observed_at=observed_now,
                instance_id=invocation,
                evidence_source=observed_source,
                reason_code="unit_starting",
            )
        if active == "activating":
            return unknown(
                "unit_starting",
                f"{unit} 正在启动且尚无主进程，不能当作存活",
                source="systemd",
            )
        exit_at = _parse_systemd_time(facts.get("ExecMainExitTimestamp"))
        result = (facts.get("Result") or "").strip()
        exit_code = _int_or_none(facts.get("ExecMainStatus"))
        # 只有「明确退出事实」才算 exited：退出时刻 + systemd 认账的退出结果。
        if exit_at is not None and result in {"success", "exit-code", "signal", "timeout",
                                              "resources", "watchdog", "core-dump"}:
            reason = f"{unit} 已由 OS 监管入口记录退出（Result={result}"
            if exit_code is not None:
                reason += f", ExecMainStatus={exit_code}"
            reason += "）"
            return Evidence(
                liveness="exited",
                readiness="unknown",
                observed_at=exit_at,
                instance_id=invocation,
                evidence_source="systemd",
                reason_code="os_exit",
                quality_reason=reason,
            )
        return unknown(
            "no_exit_evidence",
            f"{unit} 当前既无主进程也无明确退出事实（Result={result or 'none'}），状态不可判定",
            source="systemd",
        )

    # -- /proc ---------------------------------------------------------
    def _from_proc(self) -> dict[str, Evidence]:
        root = self._probe_root or "/proc"
        if not os.path.isdir(root):
            return {
                name: unknown(
                    "evidence_unavailable",
                    "本机没有可读的 OS 监管入口（systemd/WinSW/proc 均不可用），组件状态未知",
                    source="none",
                )
                for name in SERVICE_COMPONENTS
            }
        found = _scan_proc(root)
        return {
            name: _from_proc_marker(name, found.get(name))
            for name in SERVICE_COMPONENTS
        }


def _from_proc_marker(name: str, pid: int | None) -> Evidence:
    if pid is None:
        # /proc 里没有该进程不等于「退出」：没有退出证据，只能 unknown。
        return unknown(
            "no_process_evidence",
            f"/proc 未看到 {name} 的进程身份，且没有独立退出证据，不能断定退出",
            source="proc",
        )
    return Evidence(
        liveness="alive",
        readiness="unknown",
        observed_at=timeutil.utcnow(),
        instance_id=f"proc:{pid}",
        evidence_source="proc",
    )


def _scan_proc(root: str) -> dict[str, int]:
    """扫 /proc 的 cmdline，按固定标记识别组件；返回 组件→pid（取最小 pid）。"""
    try:
        entries = os.listdir(root)
    except OSError:
        return {}
    found: dict[str, int] = {}
    for entry in entries:
        if not entry.isdigit():
            continue
        pid = int(entry)
        cmdline = _read_cmdline(os.path.join(root, entry))
        if not cmdline:
            continue
        for name, markers in _PROC_MARKERS.items():
            if any(marker in cmdline for marker in markers):
                if name not in found or pid < found[name]:
                    found[name] = pid
    return found


def _read_cmdline(path: str) -> str:
    try:
        with open(os.path.join(path, "cmdline"), "rb") as handle:
            raw = handle.read(4096)
    except OSError:
        return ""
    return raw.replace(b"\x00", b" ").decode("utf-8", "replace")


def _parse_systemctl_show(output: str) -> dict[str, dict[str, str]]:
    """解析 ``systemctl show`` 的多单元输出（空行分隔，首行 Id=）。"""
    blocks: dict[str, dict[str, str]] = {}
    current: dict[str, str] = {}
    for line in output.splitlines():
        stripped = line.strip()
        if not stripped:
            if current.get("Id"):
                blocks[current["Id"]] = current
            current = {}
            continue
        key, sep, value = stripped.partition("=")
        if sep:
            current[key] = value
    if current.get("Id"):
        blocks[current["Id"]] = current
    return blocks


def _parse_systemd_time(value: str | None) -> datetime | None:
    """``systemctl show`` 的时间形如 ``Thu 2024-05-02 10:00:00 CST``。"""
    if not value or value.strip() in {"", "n/a"}:
        return None
    text = value.strip()
    parts = text.split()
    for candidate in (" ".join(parts[1:]), text):
        for fmt in ("%Y-%m-%d %H:%M:%S %Z", "%Y-%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(candidate, fmt)
            except ValueError:
                continue
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
    return None


def _int_or_none(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


# ----------------------------------------------------------------------
# 读：把库里的最新事实折算成当前 DTO
# ----------------------------------------------------------------------
def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _age_seconds(observed_at: datetime | None, now: datetime) -> int | None:
    observed = _as_utc(observed_at)
    if observed is None:
        return None
    return int((_as_utc(now) - observed).total_seconds())


def evaluate_row(
    row: Mapping[str, Any], now: datetime, *, stale_threshold_s: int = MAX_AGE_SECONDS
) -> dict[str, Any]:
    """把一行「最新事实」折算成当前 ComponentStatus（纯函数，可单测）。

    规则（§9.17.4）：

    * 年龄 >180s：当前 liveness/readiness 只能是 unknown，``last_seen_at`` 保留；
    * 观测时刻比服务器晚 >30s（跨钟）或大幅倒退：``clock_skew``，同样不冒充当前；
    * ``exited`` 是终态事实，不因年龄变 unknown——它记录的是「确实退了」；
    * ``alive`` 不代表 ready：readiness 只照抄取证结论，不在读侧推导。

    投影字段来源（DTO 不是表结构镜像，四字段各有出处）：

    * ``received_at``：证据接收时刻，取 ``dfc_component_status.received_at``（服务端落库时间，
      与生产者自报的 ``observed_at`` 分开，用于识别迟到/重放）；
    * ``age_sec``：``observed_at`` 到读侧 ``now`` 的整秒差，缺失/非法为 ``None``；
    * ``stale``：读侧降级标记，只在「证据陈旧 >180s」或「无可信观测时刻」时为 ``True``，
      与 ``quality`` 一起看，避免把陈旧值当当前事实；
    * ``last_success_at``：只有 DependencyStatus 有，取 ``dfc_dependency_status.last_success_at``，
      读侧绝不回填（2026-12-04 裁决）。

    ``stale_threshold_s`` 是「这一行实际按多少秒判陈旧」：失联阈值每节点冻结在
    ``heartbeat_policy.node_timeout_seconds``（默认 60×3），读侧不得用今天的常量替它判断，
    也不得写一个值、用另一个值。
    """
    threshold = int(stale_threshold_s)
    item: dict[str, Any] = {
        "component": row["component"],
        "node_id": row.get("node_id"),
        "instance_id": row.get("instance_id"),
        "liveness": row["liveness"],
        "readiness": row["readiness"],
        "observed_at": _fmt(row.get("observed_at")),
        "received_at": _fmt(row.get("received_at")),
        "last_seen_at": _fmt(row.get("last_seen_at")),
        "age_sec": _age_seconds(row.get("observed_at"), now),
        "stale": False,
        "evidence_source": row["evidence_source"],
        "quality": row["quality"],
        "quality_reason": row.get("quality_reason"),
        "reason_code": row.get("reason_code"),
        "evidence_revision": int(row.get("evidence_revision") or 0),
        "stale_threshold_s": threshold,
    }
    quality = item["quality"]
    age = item["age_sec"]
    if quality != "valid":
        item["stale"] = age is not None and age > threshold
        return item
    if item["liveness"] == "exited":
        item["readiness"] = "unknown" if item["readiness"] == "ready" else item["readiness"]
        item["stale"] = False
        return item
    if age is None:
        item.update(liveness="unknown", readiness="unknown", quality="unknown",
                    reason_code="invalid_sample",
                    quality_reason="证据缺少观测时刻，不能作为当前事实", stale=True)
        return item
    if age < -CLOCK_SKEW_SECONDS:
        item.update(liveness="unknown", readiness="unknown", quality="unknown",
                    reason_code="clock_skew",
                    quality_reason="观测时刻超前服务器时钟，按跨钟处理，不冒充当前状态",
                    stale=False)
        return item
    if age < 0:
        item["age_sec"] = 0
        return item
    if age > threshold:
        item.update(liveness="unknown", readiness="unknown", quality="unknown",
                    reason_code="stale",
                    quality_reason=f"证据已陈旧（{age}s > {threshold}s），不冒充当前状态",
                    stale=True)
        return item
    if item["readiness"] == "ready" and item["liveness"] != "alive":
        item.update(readiness="unknown", reason_code="inconsistent_sample",
                    quality_reason="readiness=ready 与当前 liveness 矛盾，按样本非法处理",
                    quality="unknown", stale=False)
    return item


def _fmt(value: datetime | None) -> str | None:
    return timeutil.fmt(_as_utc(value)) if value is not None else None


def _placeholders(
    components: Iterable[str], node_id: str | None, *, stale_threshold_s: int = MAX_AGE_SECONDS
) -> list[dict[str, Any]]:
    return [
        {
            "component": name,
            "node_id": node_id,
            "instance_id": None,
            "liveness": "unknown",
            "readiness": "unknown",
            "observed_at": None,
            "received_at": None,
            "last_seen_at": None,
            "age_sec": None,
            "stale": False,
            "evidence_source": "none",
            "quality": "unknown",
            "quality_reason": "尚未收到该组件心跳（进程未运行或采集未启用）",
            "reason_code": "not_collected",
            "evidence_revision": 0,
            "stale_threshold_s": int(stale_threshold_s),
        }
        for name in components
    ]


async def service_items(db: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """``GET /services/status`` 的数据：五种控制服务，缺失也返回 unknown 项。"""
    now = _as_utc(now or timeutil.utcnow())
    rows = await db.fetch_all(
        "SELECT component, node_id, instance_id, liveness, readiness, observed_at,"
        " received_at, last_seen_at, evidence_source, quality, quality_reason,"
        " reason_code, evidence_revision"
        " FROM public.dfc_component_status WHERE scope = 'service'"
    )
    by_component = {row["component"]: row for row in rows}
    items = [
        evaluate_row(by_component[name], now) if name in by_component else placeholder
        for name, placeholder in zip(SERVICE_COMPONENTS, _placeholders(SERVICE_COMPONENTS, None))
    ]
    revision = max((int(row.get("evidence_revision") or 0) for row in rows), default=0)
    return {"items": items, "snapshot_revision": revision}


async def _node_stale_threshold(db: Any, node_id: str) -> int:
    """节点冻结的失联阈值（秒）；缺失/非法一律退回 ``MAX_AGE_SECONDS``。"""
    rows = await db.fetch_all(
        "SELECT heartbeat_policy FROM public.dfc_node WHERE id = %s", (node_id,)
    )
    if not rows:
        return MAX_AGE_SECONDS
    policy = rows[0].get("heartbeat_policy") if hasattr(rows[0], "get") else None
    if isinstance(policy, str):
        try:
            policy = json.loads(policy)
        except ValueError:
            return MAX_AGE_SECONDS
    if not isinstance(policy, Mapping):
        return MAX_AGE_SECONDS
    value = policy.get("node_timeout_seconds")
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        return MAX_AGE_SECONDS
    return seconds if seconds > 0 else MAX_AGE_SECONDS


async def node_items(db: Any, node_id: str, *, now: datetime | None = None) -> dict[str, Any]:
    """``GET /nodes/{id}/components/status`` 的数据：固定 worker/report/nats 三项。

    陈旧阈值取该节点**冻结**的 ``heartbeat_policy.node_timeout_seconds``；节点还没有快照
    （从未上线或配置不可用）时按 ``MAX_AGE_SECONDS`` 兜底，并在每一项里如实回报。
    """
    now = _as_utc(now or timeutil.utcnow())
    threshold = await _node_stale_threshold(db, node_id)
    rows = await db.fetch_all(
        "SELECT component, node_id, instance_id, liveness, readiness, observed_at,"
        " received_at, last_seen_at, evidence_source, quality, quality_reason,"
        " reason_code, evidence_revision"
        " FROM public.dfc_component_status WHERE scope = 'node' AND node_id = %s",
        (node_id,),
    )
    by_component = {row["component"]: row for row in rows}
    items = [
        evaluate_row(by_component[name], now, stale_threshold_s=threshold)
        if name in by_component
        else placeholder
        for name, placeholder in zip(
            NODE_COMPONENTS, _placeholders(NODE_COMPONENTS, node_id, stale_threshold_s=threshold)
        )
    ]
    revision = max((int(row.get("evidence_revision") or 0) for row in rows), default=0)
    return {"items": items, "snapshot_revision": revision}


#: 依赖状态里允许回传的稳定原因码；历史行可能存过异常文本，读侧一律收敛，避免泄漏。
_DEPENDENCY_SAFE_REASONS = frozenset(
    {
        "probe_failed",
        "probe_failed: connect_failed",
        "probe_failed: query_failed",
        "probe_failed: timed_out",
        "stale",
        "not_reported",
        "invalid_evidence",
        # 读侧生成（不来自库）：有检查时刻但库里没有任何成功时刻。见 2026-12-04 裁决。
        "never_succeeded",
        # 读侧生成（不来自库）：缺成功事实，且连「尝试过但都失败」都没证据。见 §9.17.1。
        "evidence_incomplete",
    }
)


def _safe_dependency_reason(value: Any) -> str:
    text = "probe_failed" if not value else str(value).strip()
    if text in _DEPENDENCY_SAFE_REASONS:
        return text
    # 兼容旧实现写入的 ``probe_failed: <异常类>: <异常文本>``：只保留稳定前缀。
    if text.startswith("probe_failed"):
        return "probe_failed"
    # 其它历史自由文本一律收敛为闭集原因，不回传异常/DSN/客户值。
    return "invalid_evidence"


def _non_negative_int(value: Any) -> int | None:
    """把库里的计数/字节数折成非负整数；``None``/布尔/负数/非法文本一律 ``None``。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number >= 0 else None


def _missing_success_reason(row: Mapping[str, Any]) -> str:
    """缺 ``last_success_at`` 时区分「已证明从未成功」与「缺成功证据」（§9.17.1）。

    只有生产者的尝试/成功计数都在、且确实尝试过却一次没成功，才能断言「从未成功」；
    历史行（计数缺失或 0 次尝试）没有这个证据，只能说「证据不完整」。
    """
    attempts = _non_negative_int(row.get("attempt_count"))
    successes = _non_negative_int(row.get("success_count"))
    if attempts is not None and attempts > 0 and successes == 0:
        return "never_succeeded"
    return "evidence_incomplete"


def evaluate_dependency_row(row: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    """把一行依赖事实折算成当前 DependencyStatus（纯函数，可单测）。

    口径（§9.17.2，2026-12-03 裁决）：

    * ``checked_at`` 是最近一次尝试（含失败），``last_success_at`` 是上次成功；
    * 检查时刻缺失/非法：liveness/readiness/quality 全部 unknown、``stale=True``；
    * 年龄 >180s：读侧降级 unknown + ``stale=True``，不冒充当前；
    * 检查时刻超前服务器 >30s：按跨钟降级 unknown + ``stale=True``；
    * 写入方已判 unknown 的行：照抄 unknown，原因收敛为稳定原因码（不回传异常文本）。
    """

    checked_raw = row.get("checked_at")
    checked = _as_utc(checked_raw) if isinstance(checked_raw, datetime) else None
    success_raw = row.get("last_success_at")
    success = _as_utc(success_raw) if isinstance(success_raw, datetime) else None
    quality = str(row.get("quality") or "unknown")
    # 2026-12-04 裁决（task-54）：`last_success_at` 只认写入方落库的事实，读侧**绝不回填**
    # （此前用 checked_at 回填，把「最近一次尝试」冒充成「上次成功」）。历史行缺这一列时
    # 一律返回 null，由 ``quality_reason`` 说明「从未记录到成功」。

    age = _age_seconds(checked, now)
    item: dict[str, Any] = {
        "component": row["component"],
        "liveness": row["liveness"],
        "readiness": row["readiness"],
        "checked_at": _fmt(checked),
        "last_success_at": _fmt(success),
        "received_at": _fmt(
            row.get("received_at") if isinstance(row.get("received_at"), datetime) else None
        ),
        "age_sec": age,
        "stale": False,
        "evidence_source": row.get("evidence_source") or "none",
        "quality": quality,
        "quality_reason": row.get("quality_reason"),
        "evidence_revision": int(row.get("evidence_revision") or 0),
    }
    if checked is None:
        item.update(
            liveness="unknown",
            readiness="unknown",
            quality="unknown",
            quality_reason="invalid_evidence",
            stale=True,
        )
        return item
    if age is not None and age < -CLOCK_SKEW_SECONDS:
        item.update(
            liveness="unknown",
            readiness="unknown",
            quality="unknown",
            quality_reason="invalid_evidence",
            stale=True,
        )
        return item
    if age is not None and age > MAX_AGE_SECONDS:
        item.update(
            liveness="unknown",
            readiness="unknown",
            quality="unknown",
            quality_reason="stale",
            stale=True,
        )
        return item
    if age is not None and age < 0:
        item["age_sec"] = 0
    if item["quality"] != "valid":
        item["quality_reason"] = _safe_dependency_reason(item["quality_reason"])
    elif item["last_success_at"] is None:
        # 2026-12-04 裁决（§9.17.1，task-54）：没有成功事实的行**不得**投影
        # valid/ready/alive。此前只换原因码、质量与存活仍照抄库里的 valid，等于用
        # 「最近一次尝试」冒充「这项依赖确实可用」；现在三项一并降级为 unknown，
        # 只保留原始历史时间，且区分「已证明从未成功」与「根本没有成功证据」。
        item.update(
            liveness="unknown",
            readiness="unknown",
            quality="unknown",
            quality_reason=_missing_success_reason(row),
        )
    return item


# ----------------------------------------------------------------------
# 读：容量事实投影（只读库事实，绝不在 GET 里采集）
# ----------------------------------------------------------------------
#: 容量原因码闭集（与 ``deploy/pg/dfc_dependency_storage.sql`` 的 CHECK 约束同值）。
_DEPENDENCY_STORAGE_REASONS = frozenset(
    {"ok", "not_reported", "probe_failed", "stale", "invalid_evidence"}
)

#: 2026-12-04 裁决（§9.17.3，task-54）：``GET /system-status/dependencies`` 只投影受控后台
#: 生产者（``dfc/cli/monitor.py``）落库的容量事实。读侧原有的 ``pg_database_size`` 查询、
#: 5s 查询预算与 300s 进程内缓存（``database_storage_bytes`` / ``STORAGE_CACHE_SECONDS`` /
#: ``STORAGE_TIMEOUT_SECONDS`` / ``_STORAGE_SQL`` / ``_STORAGE_CACHE`` / ``_storage_cache_key`` /
#: ``_cached_storage_bytes`` / ``_remember_storage_bytes``）已整体删除——GET 不再产生任何
#: 容量查询，也不再用旧成功值冒充当前值。


def evaluate_storage_row(row: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    """把一行容量事实折算成 ``storage_*`` 投影（纯函数，可单测；不查询、不回填）。

    口径（§9.17.3）：缺时间、>180s 过期、未来偏差 >30s、或库里写着 valid 却缺数值的
    事实一律投影 ``storage_quality="unknown"`` + ``storage_bytes=None``；原始历史时间
    照原样返回，不用旧成功值、也不用 0 补值。修订号照抄库里的 ``storage_revision``。
    """

    checked_raw = row.get("storage_checked_at")
    checked = _as_utc(checked_raw) if isinstance(checked_raw, datetime) else None
    received_raw = row.get("storage_received_at")
    received = _as_utc(received_raw) if isinstance(received_raw, datetime) else None
    quality = "valid" if str(row.get("storage_quality") or "unknown") == "valid" else "unknown"
    reason = str(row.get("storage_reason") or "not_reported")
    if reason not in _DEPENDENCY_STORAGE_REASONS:
        reason = "invalid_evidence"
    size = _non_negative_int(row.get("storage_bytes"))
    revision = _non_negative_int(row.get("storage_revision"))

    def _projected(quality_value: str, reason_value: str, size_value: int | None) -> dict[str, Any]:
        return {
            "storage_bytes": size_value,
            "storage_checked_at": _fmt(checked),
            "storage_received_at": _fmt(received),
            "storage_quality": quality_value,
            "storage_reason": reason_value,
            "storage_revision": revision,
        }

    if checked is None:
        # 没有任何容量观测时间：只能说「没上报过」，不能把库里的 valid 当真。
        return _projected("unknown", reason if reason != "ok" else "not_reported", None)
    age = _age_seconds(checked, now)
    if age is not None and age < -CLOCK_SKEW_SECONDS:
        return _projected("unknown", "invalid_evidence", None)
    if received is not None and (checked - received).total_seconds() > CLOCK_SKEW_SECONDS:
        # 观测时刻晚于持久接收时刻 >30s：两个时间对不上（跨钟/伪造），不可信（§9.17.4）。
        return _projected("unknown", "invalid_evidence", None)
    if age is not None and age > MAX_AGE_SECONDS:
        return _projected("unknown", "stale", None)
    if quality == "valid" and (reason != "ok" or size is None):
        # 库里写了 valid 但缺数值或原因不符：按未知投影，绝不拿半截事实冒充。
        return _projected("unknown", reason if reason != "ok" else "invalid_evidence", None)
    if quality != "valid":
        return _projected("unknown", reason, None)
    return _projected("valid", "ok", size)


async def dependencies_items(db: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """``GET /system-status/dependencies`` 的数据：依赖组件的存活状态与容量投影。

    纯读：只读 ``public.dfc_dependency_status``，**不触发探测、不做容量查询**、不连被监控的
    依赖、不写库。表里只存最近一次安全事实 + 证据版本；没有行就返回空 ``items``。

    DTO 把最近尝试 ``checked_at`` 与上次成功 ``last_success_at`` 分开，读侧按 §9.17.2 做
    陈旧/跨钟/无可信时间折算（>180s 或未来 >30s 一律降级 unknown）。``component=postgresql``
    的项**恒定**带 ``storage_bytes/storage_checked_at/storage_received_at/storage_quality/
    storage_reason/storage_revision``（无事实时 null/unknown/not_reported，与 liveness 无关）。
    ``snapshot_revision`` 取 ``evidence_revision`` 与 ``storage_revision`` 的最大值。
    """
    rows = await db.fetch_all(
        "SELECT component, liveness, readiness, checked_at, last_success_at,"
        " received_at, evidence_source, quality, quality_reason, evidence_revision,"
        " attempt_count, success_count, storage_bytes, storage_checked_at,"
        " storage_received_at, storage_quality, storage_reason, storage_revision"
        " FROM public.dfc_dependency_status ORDER BY component"
    )
    moment = now or timeutil.utcnow()
    items: list[dict[str, Any]] = []
    revisions: list[int] = []
    for row in rows:
        item = evaluate_dependency_row(row, moment)
        revisions.append(int(item["evidence_revision"] or 0))
        if item["component"] == "postgresql":
            storage = evaluate_storage_row(row, moment)
            item.update(storage)
            revisions.append(int(storage["storage_revision"] or 0))
        items.append(item)
    return {"items": items, "snapshot_revision": max(revisions, default=0)}


# ----------------------------------------------------------------------
# 写：控制服务采集
# ----------------------------------------------------------------------
_SERVICE_UPSERT = """
INSERT INTO public.dfc_component_status
    (scope, component, node_id, instance_id, liveness, readiness, observed_at,
     received_at, last_seen_at, evidence_source, quality, quality_reason, reason_code,
     source_boot_id, source_seq)
VALUES ('service', %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL)
ON CONFLICT (component) WHERE scope = 'service' DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    liveness = EXCLUDED.liveness,
    readiness = EXCLUDED.readiness,
    observed_at = EXCLUDED.observed_at,
    received_at = EXCLUDED.received_at,
    last_seen_at = COALESCE(EXCLUDED.last_seen_at, public.dfc_component_status.last_seen_at),
    evidence_source = EXCLUDED.evidence_source,
    quality = EXCLUDED.quality,
    quality_reason = EXCLUDED.quality_reason,
    reason_code = EXCLUDED.reason_code,
    evidence_revision = nextval('public.dfc_component_status_revision_seq')
"""

_NODE_UPSERT = """
INSERT INTO public.dfc_component_status
    (scope, component, node_id, instance_id, liveness, readiness, observed_at,
     received_at, last_seen_at, evidence_source, quality, quality_reason, reason_code,
     source_boot_id, source_seq)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (node_id, component) WHERE scope = 'node' DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    liveness = EXCLUDED.liveness,
    readiness = EXCLUDED.readiness,
    observed_at = EXCLUDED.observed_at,
    received_at = EXCLUDED.received_at,
    last_seen_at = COALESCE(EXCLUDED.last_seen_at, public.dfc_component_status.last_seen_at),
    evidence_source = EXCLUDED.evidence_source,
    quality = EXCLUDED.quality,
    quality_reason = EXCLUDED.quality_reason,
    reason_code = EXCLUDED.reason_code,
    source_boot_id = EXCLUDED.source_boot_id,
    source_seq = EXCLUDED.source_seq,
    evidence_revision = nextval('public.dfc_component_status_revision_seq')
"""


async def _persist_service(db: Any, evidence: Mapping[str, Evidence], *,
                           received_at: datetime) -> int:
    rows = []
    for component in SERVICE_COMPONENTS:
        row = evidence[component].as_row(
            component=component, scope="service", node_id=None, received_at=received_at,
        )
        # `_SERVICE_UPSERT` 的 VALUES 已内定 scope='service'、node_id/source_boot_id/
        # source_seq 为 NULL，参数位只有 11 个；不能把 15 值的整行直接绑进去，
        # 否则 11 个占位符收到 15 个参数，采集写入必然失败（审查 R05）。
        rows.append((row[1],) + row[3:13])
    await db.executemany(_SERVICE_UPSERT, rows)
    return int(await db.fetch_value(
        "SELECT COALESCE(max(evidence_revision), 0) FROM public.dfc_component_status"
        " WHERE scope = 'service'"
    ) or 0)


# -- 进程内采集闸门 -----------------------------------------------------
_lock: asyncio.Lock | None = None
_lock_loop: Any = None
_last_collect_at: float | None = None
_in_flight = 0


def reset_collect_state() -> None:
    """清掉进程内采集闸门（只给测试与 CLI 冷启动用）。"""
    global _lock, _lock_loop, _last_collect_at, _in_flight
    _lock = None
    _lock_loop = None
    _last_collect_at = None
    _in_flight = 0


def _gate() -> asyncio.Lock:
    global _lock, _lock_loop
    loop = asyncio.get_running_loop()
    if _lock is None or _lock_loop is not loop:
        _lock = asyncio.Lock()
        _lock_loop = loop
    return _lock


async def refresh_services(db: Any, *, now: datetime | None = None,
                           source: Any | None = None, force: bool = False,
                           received_at: datetime | None = None) -> dict[str, Any]:
    """采集一轮控制服务状态并落库（single-flight、≤3s、60s 节流）。

    返回 ``{"collected": bool, "skipped": reason|None, "revision": int}``。
    跳过不是失败：过载/节流时只说明这一轮没采，读侧沿用上一轮事实（陈旧自会降级）。
    """
    global _last_collect_at, _in_flight
    now = _as_utc(now or timeutil.utcnow())
    received = _as_utc(received_at or now)
    async with _gate():
        if not force and _last_collect_at is not None:
            elapsed = time.monotonic() - _last_collect_at
            if elapsed < COLLECT_INTERVAL_SECONDS:
                return {"collected": False, "skipped": "interval",
                        "revision": await _current_revision(db)}
        if _in_flight >= MAX_IN_FLIGHT:
            return {"collected": False, "skipped": "overloaded",
                    "revision": await _current_revision(db)}
        _in_flight += 1
        try:
            collector = source or HostSource()
            try:
                evidence = await asyncio.wait_for(
                    _run_collector(collector), timeout=COLLECT_BUDGET_SECONDS,
                )
            except asyncio.TimeoutError:
                evidence = {
                    name: unknown(
                        "collection_timeout",
                        f"采集超过 {COLLECT_BUDGET_SECONDS:.0f}s 预算，本轮状态未知",
                        source="collector",
                    )
                    for name in SERVICE_COMPONENTS
                }
            revision = await _persist_service(db, evidence, received_at=received)
            _last_collect_at = time.monotonic()
            return {"collected": True, "skipped": None, "revision": revision}
        finally:
            _in_flight -= 1


async def _run_collector(collector: Any) -> dict[str, Evidence]:
    """取证器可以是同步（默认，跑在线程里）或异步（测试替身）。"""
    collect = collector.collect
    if asyncio.iscoroutinefunction(collect):
        return await collect()
    return await asyncio.to_thread(collect)


async def _current_revision(db: Any) -> int:
    value = await db.fetch_value(
        "SELECT COALESCE(max(evidence_revision), 0) FROM public.dfc_component_status"
        " WHERE scope = 'service'"
    )
    return int(value or 0)


# ----------------------------------------------------------------------
# 写：NODE 上报（由 report 端点调用；本模块不碰上报入口）
# ----------------------------------------------------------------------
def accept_generation(stored_boot: str | None, stored_seq: int | None,
                      boot_id: str, report_seq: int) -> bool:
    """代际/序列防乱序（§9.17.4「源重启代际与序列防乱序」）。

    * 没有历史：接受；
    * 同一 boot：序号必须严格递增；
    * 换了 boot（进程重启）：新代际从 ``report_seq=1`` 重新计数，只接受 1；
      此后旧 boot 的迟到报告（seq>1）一律忽略，不覆盖当前实例。
    """
    if stored_boot is None:
        return True
    if boot_id == stored_boot:
        return report_seq > int(stored_seq or 0)
    return report_seq == 1


def _parse_process_snapshot(processes: Any) -> tuple[bool, dict[str, dict[str, Any]], str | None]:
    """校验 reporter 进程快照。返回 (是否可用, 组件→行, 非法原因)。

    ``None``（省略）与 ``[]``（合法的「没看到」）语义不同：前者是缺证据，后者是
    合法空快照——两者都不能证明退出。
    """
    if processes is None:
        return False, {}, "报告未携带进程快照，不能推断 NODE 组件存活"
    if not isinstance(processes, list):
        return False, {}, "进程快照不是数组，样本非法"
    parsed: dict[str, dict[str, Any]] = {}
    for entry in processes:
        if not isinstance(entry, Mapping):
            return False, {}, "进程快照条目不是对象，样本非法"
        component = entry.get("component")
        pid = entry.get("pid")
        if component not in _KNOWN_PROCESS_COMPONENTS or not isinstance(pid, int) or pid <= 0:
            return False, {}, "进程快照条目缺少合法 component/pid，样本非法"
        parsed.setdefault(component, dict(entry))
    return True, parsed, None


def _skew_seconds(collected_at: datetime | None, now: datetime) -> float | None:
    if collected_at is None:
        return None
    return (_as_utc(collected_at) - _as_utc(now)).total_seconds()


def _node_evidence(*, boot_id: str, observed_at: datetime,
                   processes: Any, clock_skew: bool) -> dict[str, Evidence]:
    """把一条 report 折算成 worker/report/nats 三项证据。"""
    usable, parsed, invalid_reason = _parse_process_snapshot(processes)
    if clock_skew:
        return {
            name: unknown(
                "clock_skew",
                "节点时间与服务器时钟偏差超过 30s，本轮样本不参与当前状态判定",
                source="node_report",
            )
            for name in NODE_COMPONENTS
        }
    report_pid = parsed.get("report", {}).get("pid")
    report_instance = f"{boot_id}:{report_pid}" if report_pid else f"{boot_id}:report"
    evidence: dict[str, Evidence] = {
        # report 自身活着由「这份报告到了」证明；它死了则在没有独立监督者证据时只能 unknown。
        "report": Evidence(
            liveness="alive",
            readiness="unknown",
            observed_at=observed_at,
            instance_id=report_instance,
            evidence_source="node_report",
            reason_code="report_received",
        )
    }
    for name in ("worker", "nats"):
        if not usable:
            evidence[name] = unknown(
                "process_snapshot_invalid" if invalid_reason else "process_snapshot_missing",
                invalid_reason or "报告未携带进程快照，不能推断组件存活",
                source="node_report",
            )
            continue
        row = parsed.get(name)
        if row is None:
            evidence[name] = unknown(
                "process_not_running",
                f"合法的进程快照里没有 {name}，但这只是「没看到进程」，不是退出证据",
                source="node_report",
            )
            continue
        evidence[name] = Evidence(
            liveness="alive",
            readiness="unknown",
            observed_at=observed_at,
            instance_id=f"{boot_id}:{row['pid']}",
            evidence_source="node_report",
        )
    return evidence


def _is_awaitable(value: Any) -> bool:
    return inspect.isawaitable(value)


async def _db_fetch_all(db: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    """在 ``Database`` / 异步事务连接 / psycopg 同步连接上取多行。"""
    if hasattr(db, "fetch_all"):
        return await db.fetch_all(sql, params)
    cursor = db.execute(sql, params)
    if _is_awaitable(cursor):
        cursor = await cursor
    try:
        rows = cursor.fetchall()
        if _is_awaitable(rows):
            rows = await rows
        rows = list(rows)
        if rows and isinstance(rows[0], dict):
            return rows
        names = [getattr(d, "name", None) or d[0] for d in (cursor.description or ())]
        return [dict(zip(names, row)) for row in rows]
    finally:
        closer = getattr(cursor, "close", None)
        if closer is not None:
            result = closer()
            if _is_awaitable(result):
                await result


async def _db_executemany(db: Any, sql: str, params_seq: Sequence[Sequence[Any]]) -> int:
    """批量写（同一连接/事务内）；空序列不借连接。同步/异步连接都支持。"""
    if not params_seq:
        return 0
    if hasattr(db, "executemany"):
        return await db.executemany(sql, params_seq)
    cursor = db.cursor()
    if _is_awaitable(cursor):
        cursor = await cursor
    try:
        if hasattr(cursor, "__aenter__"):
            async with cursor as entered:
                result = entered.executemany(sql, params_seq)
                if _is_awaitable(result):
                    await result
                return entered.rowcount
        with cursor as entered:
            result = entered.executemany(sql, params_seq)
            if _is_awaitable(result):
                await result
            return entered.rowcount
    finally:
        closer = getattr(cursor, "close", None)
        if closer is not None:
            try:
                result = closer()
                if _is_awaitable(result):
                    await result
            except Exception:
                pass


async def _db_fetch_value(db: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    """取单值；同样的多连接类型适配。"""
    if hasattr(db, "fetch_value"):
        return await db.fetch_value(sql, params)
    rows = await _db_fetch_all(db, sql, params)
    if not rows:
        return None
    return next(iter(rows[0].values()))


async def update_from_report(db: Any, *, node_id: str, boot_id: str, report_seq: int,
                             collected_at: datetime | str | None = None,
                             processes: Any = None,
                             received_at: datetime | None = None) -> dict[str, Any]:
    """NODE 报告落库（契约 §9.17.4；上报入口由 report 端点负责调用）。

    只接受「当前代际」的报告：同 boot 序号递增、换 boot 只收 seq=1，晚到的旧实例
    报告被忽略（:func:`accept_generation`）。节点时钟与服务器偏差 >30s 时整份样本
    不参与当前状态判定，且**不推进** ``last_seen_at``。
    """
    if not isinstance(node_id, str) or not node_id:
        raise ValueError("node_id 必须是非空字符串")
    if not isinstance(boot_id, str) or not boot_id:
        raise ValueError("boot_id 必须是非空字符串")
    if not isinstance(report_seq, int) or report_seq < 1:
        raise ValueError("report_seq 必须是正整数")
    now = _as_utc(received_at or timeutil.utcnow())
    observed = _parse_dt(collected_at)
    skew = _skew_seconds(observed, now)
    clock_skew = skew is not None and abs(skew) > REPORT_CLOCK_SKEW_SECONDS
    observed_at = observed or now

    stored = await _db_fetch_all(
        db,
        "SELECT component, source_boot_id, source_seq FROM public.dfc_component_status"
        " WHERE scope = 'node' AND node_id = %s",
        (node_id,),
    )
    stored_boot = None
    stored_seq = 0
    for row in stored:
        if row["source_boot_id"] is None:
            continue
        if stored_boot is None or row["source_boot_id"] == boot_id:
            stored_boot = row["source_boot_id"]
            stored_seq = max(stored_seq, int(row["source_seq"] or 0))
    if not accept_generation(stored_boot, stored_seq, boot_id, report_seq):
        return {"applied": False, "reason": "out_of_order", "node_id": node_id,
                "snapshot_revision": await _node_revision(db, node_id)}

    evidence = _node_evidence(
        boot_id=boot_id, observed_at=observed_at,
        processes=processes, clock_skew=clock_skew,
    )
    rows = [
        evidence[name].as_row(
            component=name, scope="node", node_id=node_id, received_at=now,
            boot_id=boot_id, report_seq=report_seq,
        )
        for name in NODE_COMPONENTS
    ]
    await _db_executemany(db, _NODE_UPSERT, rows)
    return {"applied": True, "reason": None, "node_id": node_id,
            "snapshot_revision": await _node_revision(db, node_id)}


async def _node_revision(db: Any, node_id: str) -> int:
    value = await _db_fetch_value(
        db,
        "SELECT COALESCE(max(evidence_revision), 0) FROM public.dfc_component_status"
        " WHERE scope = 'node' AND node_id = %s",
        (node_id,),
    )
    return int(value or 0)


def _parse_dt(value: datetime | str | None) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return _as_utc(value)
    if isinstance(value, str):
        try:
            return _as_utc(timeutil.parse(value))
        except ValueError:
            return None
    return None


# ----------------------------------------------------------------------
# CLI：独立的定时采集入口（GET 端点绝不触发探测）
# ----------------------------------------------------------------------
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m dfc.services.system.components",
        description="组件状态采集（控制服务，契约 §9.17.4）",
    )
    parser.add_argument("--once", action="store_true", help="只采一轮就退出")
    parser.add_argument("--interval", type=float, default=COLLECT_INTERVAL_SECONDS,
                        help="轮询间隔秒数（默认 60）")
    args = parser.parse_args(argv)

    async def _run() -> None:
        from dfc.config import require_dsn
        from dfc.store.pg import Database

        async with Database(require_dsn(), name="dfc-components") as db:
            while True:
                result = await refresh_services(db, force=True)
                print(f"components: {result}", file=sys.stderr)
                if args.once:
                    return
                await asyncio.sleep(max(1.0, args.interval))

    asyncio.run(_run())
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI 入口
    raise SystemExit(main())
