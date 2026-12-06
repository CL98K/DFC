#!/usr/bin/env python3
"""按组件的故障预算与启动归因（docs/design/部署与运维.md §2.1.1）。

设计判据（节点故障与开机恢复合同）：

- **持久意图**：哪些组件该运行由「enabled + 意图修订」决定，不靠进程在不在。本模块同时
  维护**按组件的持久意图记录**（`installed`/`registered`/`enabled`/`intent_revision`）与
  「按组件的启动预算」：`installed` 不推出 `enabled`，两者都落在同一个受保护状态文件里，
  由 `dfc-servicectl`（install/start/stop）写入，节点侧只读判定。
- **启动顺序**：report 不依赖 worker/NATS/PG；这里不做顺序裁决，只保证「每个组件各有自己的
  预算」，一个组件耗尽不连带阻断其它组件（report 因此能一直上报 `exhausted`）。
- **故障预算**：检测间隔 ≤5 秒；失败后 2/4/8/16/30 秒有界退避；5 次确定失败后锁存
  `exhausted`——**只阻断自动启动，不杀仍在运行的实例**；连续存活 600 秒且无在途尝试才清空
  预算；状态跨监管重启 / OS 重启 / 发行版重启保留（`run/state` 下的受保护文件）。
- **先记账再启动**：每次自动启动尝试先原子落盘再执行；结果未知（监管自己被杀、记账后没拿到
  退出码）**不重复扣预算**，下一次由调用方先对账（`begin` 返回 `unknown`）。
- **只对确定退出补起**：readiness 探测/端口/PG 失败不在这里判定，也绝不触发杀进程——本模块
  没有任何 kill/停止入口，只有记账与决策。
- **归因**：每次启动尝试与控制动作落一条 JSONL 生命周期记录（来源闭集
  `manual_operation|os_boot|crash_restart|supervisor_recovery`），字段白名单写死，token/DSN/
  完整 env 永远不进这些记录。

本文件是节点侧启动器（`start.sh`）与 `dfc-servicectl start` 共用的**唯一**预算实现；它只依赖
标准库，随源包下发到 `<root>/py/dfc_budget.py`，不 import `dfc` 包（净机也要能跑）。

命令行（供 `start.sh` 使用；stdout 只有一个 JSON 对象）：

    dfc_budget.py --root R check  <component>
    dfc_budget.py --root R begin  <component> --source S --reason-code C [--node-id N]
                                             [--operation-id O] [--actor-id A]
                                             [--intent-revision V]
    dfc_budget.py --root R end    <component> --outcome unexpected|planned --reason-code C
    dfc_budget.py --root R alive  <component>
    dfc_budget.py --root R clear  <component> --source S [--node-id N] [--operation-id O]
    dfc_budget.py --root R intent <component>
    dfc_budget.py --root R status [<component>]

退出码：0 = 可以启动（`begin` 已记账）/ 组件已启用（`intent`）；3 = 需等待（退避未到/在途尝试
结果未知，先对账）；4 = 预算已耗尽，只阻断自动启动；5 = 该组件意图为停用（enabled=false），
不自动启动；6 = 状态文件不可信（已隔离）：先对账真实实例，不自动拉起、不建恢复代次。

人工恢复的门禁是 `recover_gate()`（**不是** `clear()`）：只有「已安装 + enabled + 无在途未知
尝试 + 旧进程树已核实不存在」的 **exhausted** 组件，才为**同一个原 operation** 建立一次新的
恢复代次并清该组件预算；停用优先、未知先对账、自动与人工启动互斥。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

#: 受管组件（与契约 :1657「components 仅 report/worker/nats」一致）
COMPONENTS = ("nats", "worker", "report")

#: 失败后的有界退避（秒）；超过 5 次就锁存，不再退避
BACKOFF_SECONDS = (2, 4, 8, 16, 30)

#: 确定失败次数上限；达到即 `exhausted`
MAX_FAILURE_ATTEMPTS = 5

#: 连续存活这么久且无在途尝试才清空预算（秒）
RESET_AFTER_SECONDS = 600.0

#: 归因来源闭集
SOURCES = ("manual_operation", "os_boot", "crash_restart", "supervisor_recovery")

#: **自动**来源（人工 recover 与这些来源互斥：自动启动在途时人工只能先对账）
AUTO_SOURCES = ("os_boot", "crash_restart", "supervisor_recovery")

#: 原因码闭集（启动尝试、退出判定、意图修订与恢复门禁）
REASONS = (
    "crash_exit",
    "unexpected_exit",
    "planned_exit",
    "supervisor_restart",
    "os_boot",
    "manual_recover",
    "outcome_unknown",
    "intent_enabled",
    "intent_disabled",
    "not_installed",
    "auto_start_inflight",
    "manual_start_inflight",
    "state_corrupted",
    "old_process_alive",
)

STATE_VERSION = 1

#: 状态文件相对安装根的位置（`run/` 与既有 `node.lock` 同级，便于排障；目录 0700、文件 0600）
STATE_DIR = "state"
STATE_FILE = "node_budget.json"
LIFECYCLE_FILE = "lifecycle.jsonl"
CORRUPT_SUFFIX = ".corrupt"

#: 生命周期记录字段白名单（顺序即落盘顺序；**不得**加入 token/DSN/env 一类）
EVENT_FIELDS = (
    "lifecycle_event_id",
    "ts",
    "event",
    "node_id",
    "component",
    "source",
    "actor_id",
    "operation_id",
    "executor",
    "boot_id",
    "intent_revision",
    "recovery_generation",
    "attempt",
    "reason_code",
)

STARTABLE = 0
WAIT = 3
EXHAUSTED = 4
#: 意图为停用：阻断自动启动，且与「预算耗尽」分开报（调用方据此打印不同结论）
NOT_ENABLED = 5
#: 状态文件不可信（已隔离）：先对账真实实例，不自动拉起、不建恢复代次（审计 D04）
CORRUPTED = 6


class BudgetError(Exception):
    """参数或状态不可用（调用方据此放弃自动启动并交人工）。"""


def _now() -> float:
    return time.time()


def boot_id() -> str:
    """内核 boot_id；读不到（非 Linux/容器裁剪）时给空串，绝不编造。"""
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


def state_dir(root: Path) -> Path:
    return Path(root) / STATE_DIR


def state_path(root: Path) -> Path:
    return state_dir(root) / STATE_FILE


def lifecycle_path(root: Path) -> Path:
    return state_dir(root) / LIFECYCLE_FILE


def _secure_dir(path: Path) -> Path:
    """建目录并收紧到 0700；已存在时只校验它**不是符号链接**。"""
    path = Path(path)
    if path.is_symlink():
        raise BudgetError(f"状态目录不能是符号链接：{path}")
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def _atomic_write(path: Path, text: str, mode: int = 0o600) -> None:
    """同目录临时文件 → fsync → rename：断电也不会留下半份状态。"""
    path = Path(path)
    if path.is_symlink():
        raise BudgetError(f"状态文件不能是符号链接：{path}")
    tmp = path.with_name(path.name + f".tmp.{os.getpid()}")
    data = text.encode("utf-8")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(str(tmp), str(path))
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def _empty_component() -> dict:
    return {
        # ---- 逐组件持久意图（部署与运维.md §2.1.1「持久意图」） ----
        # installed 是归属（程序落位 + 归属记录），registered 是 OS 管理器登记核实结果，
        # enabled 是启用意图：三者分开记，installed 不推出 enabled。
        "installed": False,
        "registered": False,
        "enabled": False,
        # 意图是否被显式写过：没写过（升级前的旧状态文件）按「兼容旧行为」当已启用；
        # 一旦 install/start/stop 写过意图，就只认写入值，不再回退。
        "intent_recorded": False,
        "intent_revision": "",
        # 最近一次建立恢复代次的原操作：同一个原操作重投不得再建立代次
        "manual_operation_id": "",
        # ---- 故障预算 ----
        "attempts": 0,
        "failures": 0,
        "exhausted": False,
        "pending": False,
        "started_at": 0.0,
        "backoff_until": 0.0,
        "recovery_generation": 0,
        "last_source": "",
        "last_reason_code": "",
        "updated_at": 0.0,
    }


def _empty_state(root: Path) -> dict:
    return {
        "version": STATE_VERSION,
        "root": str(root),
        "boot_id": boot_id(),
        "intent_revision": "",
        "components": {name: _empty_component() for name in COMPONENTS},
    }


def load(root: Path, *, clock=_now) -> tuple[dict, bool]:
    """读状态；返回 ``(state, corrupted)``。坏文件先隔离再当空状态用。"""
    path = state_path(root)
    if not path.exists():
        return _empty_state(root), False
    try:
        raw = path.read_text(encoding="utf-8")
        state = json.loads(raw)
        if not isinstance(state, dict) or state.get("version") != STATE_VERSION:
            raise ValueError("状态版本不符")
        components = state.get("components")
        if not isinstance(components, dict):
            raise ValueError("缺少 components")
        merged = {name: _empty_component() for name in COMPONENTS}
        for name in COMPONENTS:
            record = components.get(name)
            if isinstance(record, dict):
                merged[name].update(
                    {
                        key: value
                        for key, value in record.items()
                        if key in merged[name] and isinstance(value, type(merged[name][key]))
                    }
                )
        state["components"] = merged
        state.setdefault("root", str(root))
        state.setdefault("boot_id", boot_id())
        state.setdefault("intent_revision", "")
        return state, False
    except (OSError, ValueError, TypeError):
        quarantine = path.with_name(f"{path.name}{CORRUPT_SUFFIX}.{int(clock())}")
        try:
            os.replace(str(path), str(quarantine))
        except OSError:
            pass
        return _empty_state(root), True


def save(root: Path, state: dict) -> None:
    _secure_dir(state_dir(root))
    payload = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    _atomic_write(state_path(root), payload + "\n")


def _event(
    root: Path,
    *,
    event: str,
    component: str,
    source: str,
    node_id: str = "",
    actor_id: str = "",
    operation_id: str = "",
    executor: str = "",
    intent_revision: str = "",
    recovery_generation: int = 0,
    attempt: int = 0,
    reason_code: str = "",
    clock=_now,
) -> dict:
    """写一条生命周期记录（append + fsync），返回落盘的字段字典。"""
    record = {
        "lifecycle_event_id": str(uuid.uuid4()),
        "ts": _fmt_ts(clock()),
        "event": event,
        "node_id": node_id,
        "component": component,
        "source": source,
        "actor_id": actor_id,
        "operation_id": operation_id,
        "executor": executor,
        "boot_id": boot_id(),
        "intent_revision": intent_revision,
        "recovery_generation": int(recovery_generation),
        "attempt": int(attempt),
        "reason_code": reason_code,
    }
    _secure_dir(state_dir(root))
    path = lifecycle_path(root)
    line = json.dumps({key: record[key] for key in EVENT_FIELDS}, ensure_ascii=False) + "\n"
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, line.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    return record


def _fmt_ts(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def _validate(component: str, source: str | None, reason_code: str | None) -> None:
    if component not in COMPONENTS:
        raise BudgetError(f"不认识的组件：{component}（只接受 {', '.join(COMPONENTS)}）")
    if source is not None and source not in SOURCES:
        raise BudgetError(f"来源不在闭集：{source}（只接受 {', '.join(SOURCES)}）")
    if reason_code is not None and reason_code not in REASONS:
        raise BudgetError(f"原因码不在闭集：{reason_code}")


def intent_enabled(record: dict) -> bool:
    """该组件是否应当由自动监管拉起。

    显式写过意图就只认写入值；没写过（升级前的旧状态文件）按旧行为当已启用——这是唯一
    的兼容回退，且一旦 `set_intent` 落盘就不再出现。`installed` 从不参与这个判断。
    """
    if not record.get("intent_recorded"):
        return True
    return bool(record.get("enabled"))


def intent_view(record: dict) -> dict:
    """逐组件意图的只读视图（调用方据此判定「未注册 / 未启用 / 已启用未启动」）。"""
    installed = bool(record.get("installed"))
    registered = bool(record.get("registered"))
    enabled = intent_enabled(record)
    if not installed:
        state = "not_installed"
    elif not registered:
        state = "unregistered"
    elif not enabled:
        state = "disabled"
    else:
        state = "enabled"
    return {
        "installed": installed,
        "registered": registered,
        "enabled": enabled,
        "intent_recorded": bool(record.get("intent_recorded")),
        "intent_revision": str(record.get("intent_revision", "")),
        "state": state,
    }


def intent(root: Path, component: str, *, clock=_now) -> dict:
    """读一个组件的意图视图（只读、不写盘）。

    ``dfc-servicectl`` 的 ``status`` 与 CLI 的 ``intent`` 共用这个入口：调用方据此判定
    「未安装 / 未注册 / 已停用 / 已启用」，而不是只看进程在不在。
    """
    _validate(component, None, None)
    state, _ = load(root, clock=clock)
    view = intent_view(state["components"][component])
    view["component"] = component
    return view


def set_intent(
    root: Path,
    component: str,
    *,
    enabled: bool | None = None,
    installed: bool | None = None,
    registered: bool | None = None,
    intent_revision: str = "",
    node_id: str = "",
    actor_id: str = "",
    operation_id: str = "",
    executor: str = "dfc-servicectl",
    clock=_now,
) -> dict:
    """原子写一个组件的持久意图（install/start/stop 的唯一写入口）。

    **必须带意图修订**：启用/停用是控制面的 I/CAS 决策，节点侧不接受「无修订的意图变更」，
    否则跨主机的启用意图无法比较新旧。`installed` 只表达归属落位，写它不会打开 `enabled`。
    """
    _validate(component, None, None)
    if not str(intent_revision or "").strip():
        raise BudgetError("写意图必须带意图修订（intent_revision）：节点侧不接受无修订的启用/停用")
    state, _corrupted = load(root, clock=clock)
    record = state["components"][component]
    if installed is not None:
        record["installed"] = bool(installed)
    if registered is not None:
        record["registered"] = bool(registered)
    if enabled is not None:
        record["enabled"] = bool(enabled)
    record["intent_recorded"] = True
    record["intent_revision"] = str(intent_revision)
    record["updated_at"] = clock()
    state["intent_revision"] = str(intent_revision)
    save(root, state)
    view = intent_view(record)
    event = _event(
        root,
        event="intent_set",
        component=component,
        source="manual_operation",
        node_id=node_id,
        actor_id=actor_id,
        operation_id=operation_id,
        executor=executor,
        intent_revision=str(intent_revision),
        recovery_generation=int(record["recovery_generation"]),
        attempt=0,
        reason_code="intent_enabled" if view["enabled"] else "intent_disabled",
        clock=clock,
    )
    return dict(view, component=component, lifecycle_event_id=event["lifecycle_event_id"])


def _decision(
    kind: str,
    component: str,
    record: dict,
    *,
    wait_seconds: float = 0.0,
    event: "dict | None" = None,
) -> dict:
    return {
        "decision": kind,
        "component": component,
        "attempts": int(record.get("attempts", 0)),
        "failures": int(record.get("failures", 0)),
        "recovery_generation": int(record.get("recovery_generation", 0)),
        "wait_seconds": round(max(0.0, float(wait_seconds)), 1),
        "exhausted": bool(record.get("exhausted", False)),
        "enabled": intent_enabled(record),
        "lifecycle_event_id": (event or {}).get("lifecycle_event_id", ""),
    }


def begin(
    root: Path,
    component: str,
    *,
    source: str,
    reason_code: str = "supervisor_restart",
    node_id: str = "",
    actor_id: str = "",
    operation_id: str = "",
    executor: str = "start.sh",
    intent_revision: str = "",
    clock=_now,
) -> dict:
    """记一次自动启动尝试（**先记账再执行**）；返回决策字典。"""
    _validate(component, source, reason_code)
    state, corrupted = load(root, clock=clock)
    record = state["components"][component]
    now = clock()

    # 未知先对账（与 recover_gate 同口径）：状态文件损坏时已隔离成空状态，attempts/exhausted/
    # 意图全部不可信；此时判 start 等于用「空」把预算与停用意图一起清零（审计 D04）。
    if corrupted:
        return _decision("corrupted", component, record)

    # 停用优先：enabled=false 的组件不由自动监管拉起，也不因「看起来该在跑」而被补起。
    if not intent_enabled(record):
        return _decision("disabled", component, record)
    if record["exhausted"]:
        return _decision("exhausted", component, record)
    if record["pending"]:
        # 上一次尝试的结果未知（监管自己被 kill 等）：不重复扣预算，交调用方先对账。
        return _decision("unknown", component, record)
    if record["backoff_until"] > now:
        return _decision("wait", component, record, wait_seconds=record["backoff_until"] - now)

    record["attempts"] = int(record["attempts"]) + 1
    record["pending"] = True
    record["started_at"] = now
    record["backoff_until"] = 0.0
    record["last_source"] = source
    record["last_reason_code"] = reason_code
    record["updated_at"] = now
    if intent_revision:
        state["intent_revision"] = intent_revision
    save(root, state)
    event = _event(
        root,
        event="start_attempt",
        component=component,
        source=source,
        node_id=node_id,
        actor_id=actor_id,
        operation_id=operation_id,
        executor=executor,
        intent_revision=state.get("intent_revision", ""),
        recovery_generation=record["recovery_generation"],
        attempt=record["attempts"],
        reason_code=reason_code,
        clock=clock,
    )
    return _decision("start", component, record, event=event)


def end(
    root: Path,
    component: str,
    *,
    outcome: str = "unexpected",
    reason_code: str = "",
    node_id: str = "",
    operation_id: str = "",
    executor: str = "start.sh",
    clock=_now,
) -> dict:
    """结算一次在途尝试：`planned` 不计失败；`unexpected` 记一次失败并排退避。"""
    if outcome not in ("unexpected", "planned"):
        raise BudgetError(f"outcome 只接受 unexpected/planned：{outcome}")
    _validate(component, None, reason_code or None)
    state, _ = load(root, clock=clock)
    record = state["components"][component]
    now = clock()
    if not record["pending"]:
        return dict(_decision("no_pending", component, record), planned=(outcome == "planned"))

    record["pending"] = False
    record["updated_at"] = now
    if outcome == "unexpected":
        record["failures"] = int(record["failures"]) + 1
        failures = int(record["failures"])
        delay = BACKOFF_SECONDS[min(failures, len(BACKOFF_SECONDS)) - 1]
        record["backoff_until"] = now + delay
        if failures >= MAX_FAILURE_ATTEMPTS:
            record["exhausted"] = True
            record["backoff_until"] = now
    else:
        record["backoff_until"] = 0.0
    save(root, state)
    event = _event(
        root,
        event="start_settled",
        component=component,
        source=record.get("last_source", "") or "supervisor_recovery",
        node_id=node_id,
        operation_id=operation_id,
        executor=executor,
        intent_revision=state.get("intent_revision", ""),
        recovery_generation=record["recovery_generation"],
        attempt=record["attempts"],
        reason_code=reason_code or ("unexpected_exit" if outcome == "unexpected" else "planned_exit"),
        clock=clock,
    )
    return dict(_decision("exhausted" if record["exhausted"] else "settled", component, record), event=event)


def alive(root: Path, component: str, *, clock=_now) -> dict:
    """连续存活 ≥600 秒且无在途尝试 → 清空该组件预算（含 `exhausted`）。"""
    _validate(component, None, None)
    state, _ = load(root, clock=clock)
    record = state["components"][component]
    now = clock()
    if not record["started_at"] or not record["pending"]:
        # 没有在跑的实例（从未启动或已结算）：没有「存活」可言
        return _decision("no_pending", component, record)
    lived = now - float(record["started_at"])
    if lived < RESET_AFTER_SECONDS:
        return dict(_decision("not_yet", component, record), lived_seconds=round(lived, 1))
    reset = bool(int(record["failures"]) or record["exhausted"]) or int(record["attempts"]) > 1
    record["attempts"] = 0
    record["failures"] = 0
    record["exhausted"] = False
    record["backoff_until"] = 0.0
    record["updated_at"] = now
    save(root, state)
    event = None
    if reset:
        event = _event(
            root,
            event="budget_reset",
            component=component,
            source=record.get("last_source", "") or "supervisor_recovery",
            intent_revision=state.get("intent_revision", ""),
            recovery_generation=record["recovery_generation"],
            attempt=0,
            reason_code="survived_600s",
            clock=clock,
        )
    return dict(_decision("reset" if reset else "stable", component, record), event=event, lived_seconds=round(lived, 1))


def clear(
    root: Path,
    component: str,
    *,
    source: str = "manual_operation",
    actor_id: str = "",
    operation_id: str = "",
    node_id: str = "",
    executor: str = "dfc-servicectl",
    clock=_now,
) -> dict:
    """人工 recover / 人工停止后清空**该组件**预算，并推进恢复代次（其它组件不受影响）。

    **不是**合同里的人工恢复门禁：`recover` 必须先过 `recover_gate()`。这里保留 `clear()` 只给
    已经过门禁的调用方落账（以及旧调用方），它自己会拒绝停用组件——停用优先。
    """
    _validate(component, source, None)
    state, corrupted = load(root, clock=clock)
    record = state["components"][component]
    if corrupted:
        # 空状态上的「清预算」会凭空造一个恢复代次：这类结论必须先对账（审计 D04）。
        raise BudgetError("状态文件不可信（已隔离）：先对账真实实例，再谈恢复")
    if source == "manual_operation" and not intent_enabled(record):
        raise BudgetError(
            f"{component} 的意图是停用（enabled=false）：人工 recover 不得把 disabled 改成 "
            "enabled，也不得为停用组件建立恢复代次；请先用 dfc-servicectl start 显式启用"
        )
    record["attempts"] = 0
    record["failures"] = 0
    record["exhausted"] = False
    record["pending"] = False
    record["backoff_until"] = 0.0
    record["started_at"] = 0.0
    record["recovery_generation"] = int(record["recovery_generation"]) + 1
    record["last_source"] = source
    record["updated_at"] = clock()
    save(root, state)
    event = _event(
        root,
        event="budget_cleared",
        component=component,
        source=source,
        node_id=node_id,
        actor_id=actor_id,
        operation_id=operation_id,
        executor=executor,
        intent_revision=state.get("intent_revision", ""),
        recovery_generation=record["recovery_generation"],
        attempt=0,
        reason_code="manual_recover",
        clock=clock,
    )
    return _decision("cleared", component, record, event=event)


def _gate(
    kind: str,
    component: str,
    record: dict,
    *,
    ok: bool = False,
    reason_code: str = "",
    detail: str = "",
    inflight_source: str = "",
    event: "dict | None" = None,
) -> dict:
    """门禁裁决的统一形状（`ok` 是调用方唯一需要看的布尔）。"""
    return {
        "ok": ok,
        "decision": kind,
        "component": component,
        "reason_code": reason_code,
        "detail": detail,
        "exhausted": bool(record.get("exhausted", False)),
        "attempts": int(record.get("attempts", 0)),
        "failures": int(record.get("failures", 0)),
        "enabled": intent_enabled(record),
        "installed": bool(record.get("installed", False)),
        "registered": bool(record.get("registered", False)),
        "intent_revision": str(record.get("intent_revision", "")),
        "recovery_generation": int(record.get("recovery_generation", 0)),
        "inflight_source": inflight_source,
        "lifecycle_event_id": (event or {}).get("lifecycle_event_id", ""),
    }


def recover_gate(
    root: Path,
    component: str,
    *,
    operation_id: str,
    actor_id: str = "",
    node_id: str = "",
    executor: str = "dfc-servicectl",
    verify: "dict | None" = None,
    clock=_now,
) -> dict:
    """人工 recover 的门禁（部署与运维.md §2.1.1，「人工恢复」段）。

    规则固定成这个顺序，且**只在本函数里**：

    1. **停用优先**：`enabled=false` 直接拒绝——recover 不把 disabled 改成 enabled；
    2. 未安装 / 归属不符直接拒绝；
    3. **未知先对账**：状态文件不可信、或上一次尝试在途（`pending`）时，先核实真实实例，
       不产生任何新效果；在途尝试的来源是自动的（os_boot/crash_restart/supervisor_recovery）
       就报互斥（自动与人工不得并行启动），是人工的就报「人工在途」；
    4. 同一个原 operation 重投：`duplicate`，不再推进代次、不再清预算（重复回执不是新恢复）；
    5. 非 exhausted：允许照常启动，但**不**建立新代次、**不**清预算（没有需要清的东西）；
    6. exhausted：必须带核验事实（`verify`：安装归属一致、旧进程树确实不存在），核验不过
       就拒绝（不启第二个实例）；核验通过才**为这个原 operation 建立一次**新恢复代次并清
       该组件预算。

    本函数只写状态与生命周期记录，不启动、不停止、不杀任何进程。
    """
    _validate(component, None, None)
    if not str(operation_id or "").strip():
        raise BudgetError("建立恢复代次必须带原 operation_id：无原操作的人工恢复不接受")
    state, corrupted = load(root, clock=clock)
    record = state["components"][component]

    if corrupted:
        return _gate(
            "reconcile_first",
            component,
            record,
            reason_code="state_corrupted",
            detail="状态文件不可信（已隔离）：先对账真实实例，再谈恢复",
        )
    if not record.get("installed"):
        return _gate(
            "refused_not_installed",
            component,
            record,
            reason_code="not_installed",
            detail="该组件没有已提交的安装归属：先 install（只拉起进程不算安装）",
        )
    if not intent_enabled(record):
        return _gate(
            "refused_disabled",
            component,
            record,
            reason_code="intent_disabled",
            detail="意图为停用（enabled=false）：停用优先，recover 不改启用意图",
        )
    if record["pending"]:
        inflight = str(record.get("last_source", ""))
        auto = inflight in AUTO_SOURCES
        return _gate(
            "reconcile_first",
            component,
            record,
            reason_code="auto_start_inflight" if auto else "manual_start_inflight",
            detail=(
                "上一次自动启动的结果未知且仍在途：自动与人工启动互斥，先对账实际实例"
                if auto
                else "上一次人工启动的结果未知且仍在途：先对账实际实例"
            ),
            inflight_source=inflight,
        )
    if str(record.get("manual_operation_id", "")) == str(operation_id):
        return _gate(
            "duplicate",
            component,
            record,
            ok=True,
            detail="同一个原 operation 已经建立过恢复代次：重复回执不再推进代次、不再清预算",
        )
    if not record["exhausted"]:
        return _gate(
            "not_exhausted",
            component,
            record,
            ok=True,
            detail="预算未耗尽：照常启动即可，不建立新恢复代次、不清预算",
        )

    facts = verify if isinstance(verify, dict) else None
    if facts is None:
        raise BudgetError(
            "对 exhausted 组件恢复必须先核验（verify：install_dir_matches / process_tree_absent），"
            "核验缺失时不得建立恢复代次"
        )
    if facts.get("install_dir_matches") is not True:
        return _gate(
            "refused_not_installed",
            component,
            record,
            reason_code="not_installed",
            detail="核验未过：安装归属与当前安装目录不一致",
        )
    if facts.get("process_tree_absent") is not True:
        return _gate(
            "refused_old_process_alive",
            component,
            record,
            ok=False,
            reason_code="old_process_alive",
            detail="核验未过：上一实例的进程树仍可能存在，先对账再恢复（不启第二个实例）",
        )

    now = clock()
    record["attempts"] = 0
    record["failures"] = 0
    record["exhausted"] = False
    record["pending"] = False
    record["backoff_until"] = 0.0
    record["started_at"] = 0.0
    record["recovery_generation"] = int(record["recovery_generation"]) + 1
    record["manual_operation_id"] = str(operation_id)
    record["last_source"] = "manual_operation"
    record["updated_at"] = now
    save(root, state)
    event = _event(
        root,
        event="budget_cleared",
        component=component,
        source="manual_operation",
        node_id=node_id,
        actor_id=actor_id,
        operation_id=str(operation_id),
        executor=executor,
        intent_revision=str(record.get("intent_revision", "")),
        recovery_generation=record["recovery_generation"],
        attempt=0,
        reason_code="manual_recover",
        clock=clock,
    )
    return _gate(
        "cleared",
        component,
        record,
        ok=True,
        detail="核验通过：为本次原 operation 建立了一次新恢复代次并清空该组件预算",
        event=event,
    )


def check(root: Path, component: str, *, clock=_now) -> dict:
    _validate(component, None, None)
    state, corrupted = load(root, clock=clock)
    record = state["components"][component]
    result = _decision("start", component, record)
    if corrupted:
        # 损坏的状态文件已被隔离：exhausted/意图/退避都是空值的猜测，不能据此放行启动。
        result["decision"] = "corrupted"
        result["corrupted"] = True
        return result
    if not intent_enabled(record):
        # 停用优先于一切：停用组件既不自动起，也不因为「预算没耗尽」被拉起
        result["decision"] = "disabled"
    elif record["exhausted"]:
        result["decision"] = "exhausted"
    elif record["pending"]:
        result["decision"] = "unknown"
    elif record["backoff_until"] > clock():
        result["decision"] = "wait"
        result["wait_seconds"] = round(record["backoff_until"] - clock(), 1)
    else:
        result["decision"] = "start"
    result["corrupted"] = corrupted
    return result


def status(root: Path, *, clock=_now) -> dict:
    state, corrupted = load(root, clock=clock)
    return {
        "version": STATE_VERSION,
        "boot_id": state.get("boot_id", ""),
        "intent_revision": state.get("intent_revision", ""),
        "corrupted": corrupted,
        "components": {
            name: dict(
                {
                    key: state["components"][name][key]
                    for key in (
                        "attempts",
                        "failures",
                        "exhausted",
                        "pending",
                        "backoff_until",
                        "recovery_generation",
                        "last_source",
                    )
                },
                **intent_view(state["components"][name]),
            )
            for name in COMPONENTS
        },
    }


_EXIT_BY_DECISION = {
    "start": STARTABLE,
    "corrupted": CORRUPTED,
    "wait": WAIT,
    "unknown": WAIT,
    "exhausted": EXHAUSTED,
    "disabled": NOT_ENABLED,
}


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="按组件故障预算（节点侧，只用标准库）")
    parser.add_argument("--root", required=True, help="安装根（如 /opt/dfc/node）")
    parser.add_argument("--node-id", default="")
    parser.add_argument("--operation-id", default="")
    parser.add_argument("--actor-id", default="")
    parser.add_argument("--intent-revision", default="")
    sub = parser.add_subparsers(dest="command", required=True)

    p_check = sub.add_parser("check")
    p_check.add_argument("component")

    p_begin = sub.add_parser("begin")
    p_begin.add_argument("component")
    p_begin.add_argument("--source", required=True)
    p_begin.add_argument("--reason-code", default="supervisor_restart")

    p_end = sub.add_parser("end")
    p_end.add_argument("component")
    p_end.add_argument("--outcome", default="unexpected")
    p_end.add_argument("--reason-code", default="")

    p_alive = sub.add_parser("alive")
    p_alive.add_argument("component")

    p_clear = sub.add_parser("clear")
    p_clear.add_argument("component")
    p_clear.add_argument("--source", default="manual_operation")

    p_intent = sub.add_parser("intent", help="读/写逐组件持久意图（写必须带 --intent-revision）")
    p_intent.add_argument("component")
    p_intent.add_argument("--enabled", dest="enabled", action="store_true", default=None)
    p_intent.add_argument("--disabled", dest="enabled", action="store_false")
    p_intent.add_argument("--installed", dest="installed", action="store_true", default=None)
    p_intent.add_argument("--uninstalled", dest="installed", action="store_false")
    p_intent.add_argument("--registered", dest="registered", action="store_true", default=None)
    p_intent.add_argument("--unregistered", dest="registered", action="store_false")

    p_status = sub.add_parser("status")
    p_status.add_argument("component", nargs="?")

    args = parser.parse_args(argv)
    root = Path(args.root)

    try:
        if args.command == "check":
            result = check(root, args.component)
        elif args.command == "begin":
            result = begin(
                root,
                args.component,
                source=args.source,
                reason_code=args.reason_code,
                node_id=args.node_id,
                actor_id=args.actor_id,
                operation_id=args.operation_id,
                intent_revision=args.intent_revision,
            )
        elif args.command == "end":
            result = end(
                root,
                args.component,
                outcome=args.outcome,
                reason_code=args.reason_code,
                node_id=args.node_id,
                operation_id=args.operation_id,
            )
        elif args.command == "alive":
            result = alive(root, args.component)
        elif args.command == "clear":
            result = clear(
                root,
                args.component,
                source=args.source,
                node_id=args.node_id,
                actor_id=args.actor_id,
                operation_id=args.operation_id,
            )
        elif args.command == "intent":
            writable = any(
                value is not None
                for value in (args.enabled, args.installed, args.registered)
            )
            if writable:
                result = set_intent(
                    root,
                    args.component,
                    enabled=args.enabled,
                    installed=args.installed,
                    registered=args.registered,
                    intent_revision=args.intent_revision,
                    node_id=args.node_id,
                    actor_id=args.actor_id,
                    operation_id=args.operation_id,
                )
            else:
                _state, _corrupted = load(root)
                result = dict(
                    intent_view(_state["components"][args.component]),
                    component=args.component,
                )
        else:  # status
            result = status(root)
    except BudgetError as err:
        print(json.dumps({"error": str(err)}, ensure_ascii=False))
        return 2

    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    if args.command == "intent" and not result.get("enabled", False):
        return NOT_ENABLED
    return _EXIT_BY_DECISION.get(result.get("decision", ""), 0)


if __name__ == "__main__":
    sys.exit(_main())
