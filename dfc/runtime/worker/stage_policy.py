"""运行调度策略 `stage_fifo_fit_v1` 的纯函数求解器（架构 §6.2.5.1）。

本模块**不碰数据库、不碰时钟、不碰随机数**：输入是候选/配额/占用/预留的不可变快照，
输出要么是确定性布局（assignment 按 step ID 升序），要么是明确的等待原因码。这样
调度决策可以单测、可以重放，也让「同一输入多次求解结果一致」成为可验证的性质。

设计对应关系（`docs/design/数织云DFC架构设计.md:1178-1215`）：

- 三层可行性：`structural`（冻结候选的当前有效配额，不扣运行预留）→ `eligible`
  （再排除离线/未就绪/材料与恢复证据不满足）→ `available`（再扣全部未释放预留与
  其它 stage 的老任务保护）。三层各自满流失败对应不同的原因码，**不得混用**：
  structural 失败才是 `capacity_infeasible`，eligible 不足是 `candidate_not_ready`，
  available 不足是 `slots_busy`（被老任务保护挤掉时是 `long_lived_occupied`）。
- 整装：所有 step 存在共同合法节点且 structural 放得下整装，但当前没有共同节点有
  足够空槽 → 固定 `colocate_deadline`（首次进入该状态 + 60s），到期前 `colocate_wait`；
  到期后仍先试整装，失败才跨机拆分。共同节点结构上放不下/交集为空 → 立即允许拆分。
- 优化：整装取「放置后剩余槽最少」的共同节点（node ID 破平局）；拆分从一个确定性
  满流开始，按 `(cut_weight, used_nodes, assignment_vector)` 字典序做单 step 移动改善，
  **最多检查 4096 个移动候选**。预算耗尽仍返回已证明的完整布局，不退回等待；只有
  搜索被中断/快照失效才 `search_deferred`（`SolveOptions.defer_on_budget` 用于表达
  「这一轮只接受预算内证明」的调用方）。
- 老任务保护：`select_protection_owner` 单 owner、按队列顺序选最老的「可积累到完整
  容量」stage；年龄（ready_at 起 60s）与当前整装 deadline 两个条件**分别**核验。
  保护不是 reservation：不写预留账、不建 lease，只在其它 stage 的 available 上做
  `max(0, free - target_slots)`。owner 自身用真实 available（忽略自己的保护），因此
  可以落到与 target 不同的完整布局上。
- 预留按唯一身份取并集、只减一次；continuous（含未启动的 reserved/preparing）与
  unknown 一律不抢占，只作为不可用容量扣掉；所有余量钳到 0。

契约字段（`docs/design/接口契约.md:1287`）的 `scheduling.phase` 只取
`waiting|protected|reserved|inactive`；`reason` 取下面 `REASONS` 里的闭集。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

__all__ = [
    "POLICY_VERSION",
    "POLICY_FIRST_FIT",
    "SUPPORTED_POLICIES",
    "DEFAULT_POLICY",
    "PolicyError",
    "resolve_policy_version",
    "MAX_MOVE_CHECKS",
    "COLOCATE_WAIT_SECONDS",
    "PROTECT_AGE_SECONDS",
    "REASONS",
    "REASON_DEPENDENCY_WAIT",
    "REASON_RECOVERY_BLOCKED",
    "REASON_CANDIDATE_NOT_READY",
    "REASON_CAPACITY_INFEASIBLE",
    "REASON_SLOTS_BUSY",
    "REASON_COLOCATE_WAIT",
    "REASON_LONG_LIVED_OCCUPIED",
    "REASON_SEARCH_DEFERRED",
    "REASON_READY",
    "Reservation",
    "NodeFacts",
    "StepFacts",
    "StageFacts",
    "ProtectionOwner",
    "SolveOptions",
    "StageDecision",
    "solve_stage",
    "select_protection_owner",
    "accumulable_target_slots",
    "dedupe_reservations",
    "stage_fingerprint",
]

#: 冻结的首发策略名（设计 §6.2.5.1）
POLICY_VERSION = "stage_fifo_fit_v1"

#: 回退策略名：仍走旧的 `running < quota` first fit 派工，不做准入队列/求解
POLICY_FIRST_FIT = "first_fit"

#: 支持的策略版本闭集。未知值一律拒启动（`docs/design/部署与运维.md:148`：
#: 「均为版本化算法常量，不增 EXACT25、不提供在线覆盖或新环境变量」；不支持的旧版本
#: 标未就绪并告警，不静默套新策略）。
SUPPORTED_POLICIES = (POLICY_VERSION, POLICY_FIRST_FIT)

#: 默认策略 = 设计冻结的首发策略
DEFAULT_POLICY = POLICY_VERSION


class PolicyError(ValueError):
    """策略版本不可识别：调度必须拒启动/告警，不能静默套用别的策略。"""


def resolve_policy_version(value: str | None = None) -> str:
    """把「未指定」解析成默认版本，并拒绝闭集外的值。

    策略开关是**代码级显式参数**，不是环境变量：设计明确不提供在线覆盖或新环境变量
    （`docs/design/部署与运维.md:148`），所以回退到 `first_fit` 只能由调用方显式传入
    （测试、灰度代码分支），运维侧不能在线切换。
    """
    name = str(value if value is not None else DEFAULT_POLICY).strip() or DEFAULT_POLICY
    if name not in SUPPORTED_POLICIES:
        raise PolicyError(
            f"unsupported stage policy {name!r}; supported: {', '.join(SUPPORTED_POLICIES)}"
        )
    return name

#: 单 step 移动候选检查上限（设计 :1200）
MAX_MOVE_CHECKS = 4096

#: 整装等待（设计 :1195）
COLOCATE_WAIT_SECONDS = 60.0

#: 老任务保护年龄（设计 :1202）
PROTECT_AGE_SECONDS = 60.0

REASON_DEPENDENCY_WAIT = "dependency_wait"
REASON_RECOVERY_BLOCKED = "recovery_blocked"
REASON_CANDIDATE_NOT_READY = "candidate_not_ready"
REASON_CAPACITY_INFEASIBLE = "capacity_infeasible"
REASON_SLOTS_BUSY = "slots_busy"
REASON_COLOCATE_WAIT = "colocate_wait"
REASON_LONG_LIVED_OCCUPIED = "long_lived_occupied"
REASON_SEARCH_DEFERRED = "search_deferred"
REASON_READY = "ready"

#: 契约闭集（顺序即展示优先级，不参与决策）
REASONS = (
    REASON_DEPENDENCY_WAIT,
    REASON_RECOVERY_BLOCKED,
    REASON_CANDIDATE_NOT_READY,
    REASON_CAPACITY_INFEASIBLE,
    REASON_SLOTS_BUSY,
    REASON_COLOCATE_WAIT,
    REASON_LONG_LIVED_OCCUPIED,
    REASON_SEARCH_DEFERRED,
    REASON_READY,
)

PHASE_WAITING = "waiting"
PHASE_PROTECTED = "protected"
PHASE_RESERVED = "reserved"
PHASE_INACTIVE = "inactive"
PHASES = (PHASE_WAITING, PHASE_PROTECTED, PHASE_RESERVED, PHASE_INACTIVE)

#: 不能自动抢占、只能当作不可用容量扣掉的预留种类。`preparing` 是 continuous 的
#: 「已预留但 worker 还没启动」状态（设计 :1206「含 reserved/preparing 未启动」）。
LONG_LIVED_KINDS = ("continuous", "preparing", "unknown")

#: 节点状态里不参与签发的取值（offline/draining/deleting 与未报到）
INELIGIBLE_STATUSES = ("offline", "draining", "deleting", "pending", "not-ready", "unknown")


# --------------------------------------------------------------------------- #
# 输入快照
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Reservation:
    """一笔未释放预留（来自 `dfc_stage_node_reservation` 或 continuous 保护账）。"""

    reservation_id: str
    node_id: str
    slots: int
    kind: str = "finite"  # finite | continuous | preparing | unknown


@dataclass(frozen=True)
class NodeFacts:
    """节点事实：配额 + 状态 + 身份/材料/恢复证据 + 未释放预留。"""

    node_id: str
    quota: int
    status: str = "online"
    quota_revision: int = 1
    materials_ready: bool = True
    recovery_blocked: bool = False
    reservations: tuple[Reservation, ...] = ()


@dataclass(frozen=True)
class StepFacts:
    step_id: str
    candidates: tuple[str, ...]


@dataclass(frozen=True)
class StageFacts:
    execution_id: str
    stage_id: str
    steps: tuple[StepFacts, ...]
    edges: tuple[tuple[str, str, int], ...] = ()  # (from_step, to_step, weight)
    admission_seq: int | None = None
    ready_at: float | None = None  # epoch 秒；未入队为 None
    colocate_deadline: float | None = None  # 已记录的整装 deadline（不后移）
    dependency_ready: bool = True
    protected: bool = False
    protection_revision: int = 0


@dataclass(frozen=True)
class ProtectionOwner:
    """全平台唯一的老任务保护 owner（设计 :1204-1208）。"""

    execution_id: str
    stage_id: str
    admission_seq: int
    revision: int
    created_at: float
    target_slots: tuple[tuple[str, int], ...]
    input_fingerprint: str = ""
    colocate_deadline: float | None = None

    def as_map(self) -> dict[str, int]:
        return {node_id: slots for node_id, slots in self.target_slots}


@dataclass(frozen=True)
class SolveOptions:
    now: float
    max_move_checks: int = MAX_MOVE_CHECKS
    colocate_wait_seconds: float = COLOCATE_WAIT_SECONDS
    #: True 时预算耗尽/搜索中断返回 `search_deferred`；默认 False（保住已证明布局）。
    defer_on_budget: bool = False
    #: 当前全局 owner；若 owner 是本 stage，则忽略自身保护。
    protection_owner: ProtectionOwner | None = None


@dataclass(frozen=True)
class StageDecision:
    execution_id: str
    stage_id: str
    phase: str
    reason: str
    assignment: tuple[tuple[str, str], ...] | None
    used_nodes: tuple[str, ...]
    target_slots: tuple[tuple[str, int], ...]
    colocate_deadline: float | None
    protected: bool
    protection_revision: int
    decision_revision: int
    move_checks: int
    cut_weight: int
    budget_exhausted: bool = False
    #: 是否可用于签发：只有 ready 且 assignment 非空才是完整布局。
    admitted: bool = False

    def as_map(self) -> dict[str, str]:
        return dict(self.assignment or ())


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #
def _clamp(value: Any) -> int:
    """容量一律钳到 0：负配额/负预留都不能变成负容量（设计 :1194/:1206）。"""
    try:
        number = int(value)
    except (TypeError, ValueError):
        return 0
    return number if number > 0 else 0


def _collect_reservations(nodes: Sequence[NodeFacts]) -> dict[str, Reservation]:
    """按 reservation_id 取并集：同一预留出现在多处也只算一次（设计 :1206）。"""
    union: dict[str, Reservation] = {}
    for node in nodes:
        for item in node.reservations:
            key = item.reservation_id or f"{item.node_id}:{item.kind}:{item.slots}"
            known = union.get(key)
            if known is None:
                union[key] = Reservation(key, item.node_id, _clamp(item.slots), item.kind)
                continue
            # 同身份不同数值 = 输入不一致；取确定性的较大槽位与较小 node_id。
            union[key] = Reservation(
                key,
                min(known.node_id, item.node_id),
                max(known.slots, _clamp(item.slots)),
                known.kind,
            )
    return union


def dedupe_reservations(nodes: Sequence[NodeFacts], *, kinds: Iterable[str] | None = None) -> dict[str, int]:
    """`{node_id: 计入的槽位}`；`kinds=None` 表示全部预留，否则只看指定种类。"""
    wanted = None if kinds is None else set(kinds)
    totals: dict[str, int] = {}
    for item in _collect_reservations(nodes).values():
        if wanted is not None and item.kind not in wanted:
            continue
        totals[item.node_id] = totals.get(item.node_id, 0) + max(0, item.slots)
    return totals


def _structural_capacity(nodes: Sequence[NodeFacts], candidates: set[str]) -> tuple[dict[str, int], bool]:
    """冻结候选的当前有效配额（不扣预留）。返回 `(容量, 证据是否完整)`。"""
    capacity: dict[str, int] = {}
    complete = True
    for node in nodes:
        if node.node_id not in candidates:
            continue
        if _clamp(node.quota_revision) < 1:
            # 首次配额初始化没完成：不是 0 容量，而是「没有证据」。
            complete = False
            continue
        capacity[node.node_id] = _clamp(node.quota)
    return capacity, complete


def _eligible_capacity(nodes: Sequence[NodeFacts], candidates: set[str]) -> dict[str, int]:
    capacity: dict[str, int] = {}
    for node in nodes:
        if node.node_id not in candidates:
            continue
        if _clamp(node.quota_revision) < 1:
            continue
        if str(node.status or "").lower() in INELIGIBLE_STATUSES:
            continue
        if not node.materials_ready or node.recovery_blocked:
            continue
        capacity[node.node_id] = _clamp(node.quota)
    return capacity


def _recovery_blocked_only(nodes: Sequence[NodeFacts], candidates: set[str]) -> bool:
    """候选节点全部因恢复证据被挡（且配额/状态本身没问题）→ 归因 `recovery_blocked`。"""
    seen = False
    for node in nodes:
        if node.node_id not in candidates:
            continue
        if _clamp(node.quota_revision) < 1 or _clamp(node.quota) <= 0:
            continue
        if str(node.status or "").lower() in INELIGIBLE_STATUSES:
            continue
        seen = True
        if not node.recovery_blocked:
            return False
    return seen


def _available_capacity(
    nodes: Sequence[NodeFacts],
    eligible: dict[str, int],
    *,
    protection: dict[str, int] | None,
    kinds: Iterable[str] | None = None,
) -> dict[str, int]:
    """`available` = eligible − 全部未释放预留（按唯一身份去重）− 其它保护。

    `kinds` 只用于归因（例如只扣 `finite` 来判定「是不是长驻预留挡住的」），
    正常求解用默认值 `None`＝所有种类都扣（含 continuous/preparing/unknown）。
    """
    blocked = dedupe_reservations(nodes, kinds=kinds)
    shield = protection or {}
    capacity: dict[str, int] = {}
    for node_id, quota in eligible.items():
        free = quota - blocked.get(node_id, 0) - shield.get(node_id, 0)
        capacity[node_id] = _clamp(free)
    return capacity


# --------------------------------------------------------------------------- #
# 确定性最大流（Dinic，邻接表按 ID 排序插入）
# --------------------------------------------------------------------------- #
class _Dinic:
    def __init__(self) -> None:
        self._index: dict[str, int] = {}
        self._names: list[str] = []
        self._adj: list[list[int]] = []
        self.to: list[int] = []
        self.cap: list[int] = []

    def node(self, name: str) -> int:
        known = self._index.get(name)
        if known is not None:
            return known
        index = len(self._names)
        self._index[name] = index
        self._names.append(name)
        self._adj.append([])
        return index

    def edge(self, source: str, target: str, capacity: int) -> int:
        u, v = self.node(source), self.node(target)
        edge_id = len(self.to)
        self.to.append(v)
        self.cap.append(capacity)
        self._adj[u].append(edge_id)
        self.to.append(u)
        self.cap.append(0)
        self._adj[v].append(edge_id + 1)
        return edge_id

    def max_flow(self, source: str, sink: str) -> int:
        # 容量全为 0 时 sink 可能一条边都没建；两端仍要注册，让无解干净地返回 0。
        s, t = self.node(source), self.node(sink)
        total = 0
        while True:
            level = [-1] * len(self._names)
            level[s] = 0
            queue = [s]
            for current in queue:
                for edge_id in self._adj[current]:
                    nxt = self.to[edge_id]
                    if self.cap[edge_id] > 0 and level[nxt] < 0:
                        level[nxt] = level[current] + 1
                        queue.append(nxt)
            if level[t] < 0:
                return total
            cursor = [0] * len(self._names)

            def push(current: int, limit: int) -> int:
                if current == t:
                    return limit
                edges = self._adj[current]
                while cursor[current] < len(edges):
                    edge_id = edges[cursor[current]]
                    nxt = self.to[edge_id]
                    if self.cap[edge_id] > 0 and level[nxt] == level[current] + 1:
                        sent = push(nxt, min(limit, self.cap[edge_id]))
                        if sent > 0:
                            self.cap[edge_id] -= sent
                            self.cap[edge_id ^ 1] += sent
                            return sent
                    cursor[current] += 1
                return 0

            while True:
                sent = push(s, 1 << 30)
                if sent <= 0:
                    break
                total += sent


def _maxflow_layout(
    steps: Sequence[StepFacts],
    capacity: dict[str, int],
) -> tuple[dict[str, str], dict[str, int], int] | None:
    """在给定节点容量上求完整布局；返回 `(step→node, node→用量, 满流量)`。"""
    ordered = sorted(steps, key=lambda item: item.step_id)
    flow = _Dinic()
    source, sink = "\x00source", "\x00sink"
    links: list[tuple[str, str, int]] = []
    for step in ordered:
        flow.edge(source, f"step:{step.step_id}", 1)
        for node_id in sorted({str(item) for item in step.candidates}):
            if node_id not in capacity:
                continue
            links.append((step.step_id, node_id, flow.edge(f"step:{step.step_id}", f"node:{node_id}", 1)))
    sink_edges: dict[str, tuple[int, int]] = {}
    for node_id in sorted(capacity):
        slots = capacity[node_id]
        if slots <= 0:
            continue
        sink_edges[node_id] = (flow.edge(f"node:{node_id}", sink, slots), slots)
    value = flow.max_flow(source, sink)
    if value < len(ordered):
        return None
    assignment: dict[str, str] = {}
    for step_id, node_id, edge_id in links:
        if flow.cap[edge_id] == 0:
            assignment[step_id] = node_id
    if len(assignment) != len(ordered):
        return None
    usage: dict[str, int] = {}
    for node_id, (edge_id, original) in sink_edges.items():
        used = original - flow.cap[edge_id]
        if used > 0:
            usage[node_id] = used
    return assignment, usage, value


def _cut_weight(
    assignment: dict[str, str],
    edges: Sequence[tuple[str, str, int]],
) -> int:
    total = 0
    for source, target, weight in edges:
        left, right = assignment.get(str(source)), assignment.get(str(target))
        if left is None or right is None:
            continue
        if left != right:
            total += max(0, int(weight))
    return total


def _objective(
    assignment: dict[str, str],
    steps: Sequence[StepFacts],
    edges: Sequence[tuple[str, str, int]],
) -> tuple[int, int, tuple[str, ...]]:
    used = tuple(sorted({assignment[item.step_id] for item in steps if item.step_id in assignment}))
    vector = tuple(assignment.get(item.step_id, "") for item in sorted(steps, key=lambda s: s.step_id))
    return _cut_weight(assignment, edges), len(used), vector


# --------------------------------------------------------------------------- #
# 主求解
# --------------------------------------------------------------------------- #
def _decision(
    stage: StageFacts,
    *,
    phase: str,
    reason: str,
    assignment: dict[str, str] | None = None,
    deadline: float | None = None,
    options: SolveOptions,
    move_checks: int = 0,
    budget_exhausted: bool = False,
    target: dict[str, int] | None = None,
) -> StageDecision:
    admitted = reason == REASON_READY and assignment is not None and not (
        budget_exhausted and options.defer_on_budget
    )
    return StageDecision(
        execution_id=stage.execution_id,
        stage_id=stage.stage_id,
        phase=phase,
        reason=reason,
        assignment=tuple(sorted(assignment.items())) if assignment and admitted else None,
        used_nodes=tuple(sorted(set(assignment.values()))) if assignment and admitted else (),
        target_slots=tuple(sorted((target or {}).items())),
        colocate_deadline=deadline if deadline is not None else stage.colocate_deadline,
        protected=bool(stage.protected),
        protection_revision=_clamp(stage.protection_revision),
        decision_revision=0,
        move_checks=move_checks,
        cut_weight=_cut_weight(assignment or {}, stage.edges),
        budget_exhausted=budget_exhausted,
        admitted=admitted,
    )


def _initial_deadline(stage: StageFacts, options: SolveOptions) -> float | None:
    """已记录 deadline 不后移；只有首次进入整装等待才新算（设计 :1195）。"""
    if stage.colocate_deadline is not None:
        return stage.colocate_deadline
    return options.now + options.colocate_wait_seconds


def _colocate_candidates(steps: Sequence[StepFacts]) -> set[str]:
    if not steps:
        return set()
    common: set[str] | None = None
    for step in steps:
        candidates = {str(item) for item in step.candidates}
        common = candidates if common is None else (common & candidates)
        if not common:
            return set()
    return common or set()


def solve_stage(
    stage: StageFacts,
    nodes: Sequence[NodeFacts],
    *,
    options: SolveOptions,
) -> StageDecision:
    """对一个 stage 求确定性布局或等待原因。

    判定顺序（每条都对应契约闭集里唯一的原因码）：

    1. 外部屏障未满足 → `dependency_wait`。
    2. 冻结候选 structural 满流失败：证据完整 → `capacity_infeasible`；
       证据不完整（配额未初始化/候选为空）→ `candidate_not_ready`。
    3. eligible 满流失败：恢复证据归因 → `recovery_blocked`，其余 → `candidate_not_ready`。
    4. 整装可行但当前没有共同节点空槽足够 → `colocate_wait`（deadline 前）。
    5. available 满流失败：仅因老任务保护而失败 → `long_lived_occupied`，否则 `slots_busy`。
    6. 求布局：整装 best fit，否则确定性满流 + 4096 次移动预算内改善。
    """
    # R17：候选为空的 step 不能悄悄从布局里消失。它是 stage 的必需成员，
    # 只是证据还没到（配额未初始化/候选未算出来），按 docstring 第 2 条报
    # `candidate_not_ready`，否则「少一个成员」的布局也会被判 admitted。
    steps = tuple(stage.steps)
    if not steps or any(not item.candidates for item in steps):
        return _decision(stage, phase=PHASE_WAITING, reason=REASON_CANDIDATE_NOT_READY, options=options)
    if not stage.dependency_ready:
        return _decision(stage, phase=PHASE_WAITING, reason=REASON_DEPENDENCY_WAIT, options=options)

    ordered = sorted(steps, key=lambda item: item.step_id)
    all_candidates = {str(node_id) for step in ordered for node_id in step.candidates}
    # 未在本快照里的候选节点：结构上不可判定，按证据缺失处理（不编造容量）。
    known = {node.node_id for node in nodes}
    evidence_complete = all_candidates <= known

    structural, quota_complete = _structural_capacity(nodes, all_candidates)
    evidence_complete = evidence_complete and quota_complete
    if _maxflow_layout(ordered, structural) is None:
        if evidence_complete:
            return _decision(
                stage, phase=PHASE_WAITING, reason=REASON_CAPACITY_INFEASIBLE, options=options
            )
        return _decision(
            stage, phase=PHASE_WAITING, reason=REASON_CANDIDATE_NOT_READY, options=options
        )

    eligible = _eligible_capacity(nodes, all_candidates)
    if _maxflow_layout(ordered, eligible) is None:
        if _recovery_blocked_only(nodes, all_candidates):
            return _decision(
                stage, phase=PHASE_WAITING, reason=REASON_RECOVERY_BLOCKED, options=options
            )
        return _decision(
            stage, phase=PHASE_WAITING, reason=REASON_CANDIDATE_NOT_READY, options=options
        )

    owner = options.protection_owner
    shield: dict[str, int] | None = None
    if owner is not None and not (
        owner.execution_id == stage.execution_id and owner.stage_id == stage.stage_id
    ):
        shield = owner.as_map()

    available = _available_capacity(nodes, eligible, protection=shield)

    # ---- 整装判定 ------------------------------------------------------- #
    # 只有一个 step 的 stage 没有「整装」可言：它只要有一个空槽就该直接跑，
    # 不占用 60s 整装等待窗口。
    common = _colocate_candidates(ordered)
    colocate_structurally_possible = len(ordered) >= 2 and any(
        structural.get(node_id, 0) >= len(ordered) for node_id in common
    )
    colocate_node: str | None = None
    for node_id in sorted(common):
        if available.get(node_id, 0) >= len(ordered):
            colocate_node = node_id
            break
    deadline: float | None = stage.colocate_deadline

    if colocate_structurally_possible and colocate_node is None:
        deadline = _initial_deadline(stage, options)
        if options.now < deadline:
            return _decision(
                stage,
                phase=PHASE_WAITING,
                reason=REASON_COLOCATE_WAIT,
                deadline=deadline,
                options=options,
            )

    if colocate_node is not None:
        # best fit：放置后剩余槽最少的共同节点，node ID 破平局。
        best = min(
            (node_id for node_id in common if available.get(node_id, 0) >= len(ordered)),
            key=lambda node_id: (available.get(node_id, 0) - len(ordered), node_id),
        )
        assignment = {step.step_id: best for step in ordered}
        return _decision(
            stage,
            phase=PHASE_RESERVED,
            reason=REASON_READY,
            assignment=assignment,
            deadline=deadline,
            options=options,
            target={best: len(ordered)},
        )

    layout = _maxflow_layout(ordered, available)
    if layout is None:
        # 归因按「去掉哪一类阻塞就可行」判断，不把两种阻塞混成一个码：
        # 只扣 finite 就可行 → 是 continuous/preparing/unknown 挡住的（long_lived_occupied）；
        # 否则是有限任务/保护空槽占满 → slots_busy。保护（shield）也算进有限账，
        # 因为它只压制后来者，不是长驻预留。
        finite_only = _available_capacity(nodes, eligible, protection=shield, kinds=("finite",))
        if _maxflow_layout(ordered, finite_only) is not None:
            return _decision(
                stage, phase=PHASE_WAITING, reason=REASON_LONG_LIVED_OCCUPIED, options=options
            )
        return _decision(stage, phase=PHASE_WAITING, reason=REASON_SLOTS_BUSY, options=options)

    assignment, _usage, _value = layout
    assignment, checks, exhausted = _improve(
        ordered, available, assignment, stage.edges, options.max_move_checks
    )
    if exhausted and options.defer_on_budget:
        return _decision(
            stage,
            phase=PHASE_WAITING,
            reason=REASON_SEARCH_DEFERRED,
            deadline=deadline,
            options=options,
            move_checks=checks,
            budget_exhausted=True,
        )
    return _decision(
        stage,
        phase=PHASE_RESERVED,
        reason=REASON_READY,
        assignment=assignment,
        deadline=deadline,
        options=options,
        move_checks=checks,
        budget_exhausted=exhausted,
    )


def _improve(
    steps: Sequence[StepFacts],
    capacity: dict[str, int],
    assignment: dict[str, str],
    edges: Sequence[tuple[str, str, int]],
    budget: int,
) -> tuple[dict[str, str], int, bool]:
    """单 step 移动改善：字典序 `(cut_weight, used_nodes, assignment_vector)`。

    返回 `(布局, 已检查移动数, 是否耗尽预算)`。预算耗尽时布局仍然完整有效——
    设计明确「已经产出的当前有效完整布局不因优化耗尽失效」。
    """
    limit = _clamp(budget)
    current = dict(assignment)
    checks = 0
    while checks < limit:
        usage: dict[str, int] = {}
        for node_id in current.values():
            usage[node_id] = usage.get(node_id, 0) + 1
        best_objective = _objective(current, steps, edges)
        best_pair: tuple[str, str] | None = None
        for step in sorted(steps, key=lambda item: item.step_id):
            step_id = step.step_id
            here = current[step_id]
            for target in sorted({str(item) for item in step.candidates}):
                if checks >= limit:
                    break
                checks += 1
                if target == here or target not in capacity:
                    continue
                if usage.get(target, 0) + 1 > capacity[target]:
                    continue
                trial = dict(current)
                trial[step_id] = target
                objective = _objective(trial, steps, edges)
                if objective < best_objective:
                    best_objective = objective
                    best_pair = (step_id, target)
            if checks >= limit:
                break
        if best_pair is None:
            # 这一轮没有严格改善。若它恰好是在预算耗尽时被截断的，就不能宣称「已收敛」：
            # 预算是否够用本身是未知的，如实报 exhausted（布局仍然有效）。
            return current, checks, checks >= limit
        current[best_pair[0]] = best_pair[1]
    return current, checks, checks >= limit


# --------------------------------------------------------------------------- #
# 老任务保护
# --------------------------------------------------------------------------- #
def accumulable_target_slots(
    stage: StageFacts,
    nodes: Sequence[NodeFacts],
) -> dict[str, int] | None:
    """「可积累容量」上的完整目标：eligible 配额 − 阻塞预留（并集），钳 0。

    普通已运行的有限任务不扣（它们的槽位可以算作未来容量），但谁也承诺不了完成时间；
    因此这里只减 continuous（含 preparing）与 unknown。返回 None = 攒不到完整容量。
    """
    all_candidates = {str(node_id) for step in stage.steps for node_id in step.candidates}
    eligible = _eligible_capacity(nodes, all_candidates)
    blocked = dedupe_reservations(nodes, kinds=LONG_LIVED_KINDS)
    accumulable = {
        node_id: _clamp(quota - blocked.get(node_id, 0)) for node_id, quota in eligible.items()
    }
    layout = _maxflow_layout(tuple(item for item in stage.steps if item.candidates), accumulable)
    if layout is None:
        return None
    _assignment, usage, _value = layout
    return usage


def stage_fingerprint(stage: StageFacts, nodes: Sequence[NodeFacts]) -> str:
    """输入指纹：候选/边权/配额/预留身份的有序摘要（用于快照失效判定）。"""
    payload = {
        "policy": POLICY_VERSION,
        "execution_id": stage.execution_id,
        "stage_id": stage.stage_id,
        "steps": [
            [item.step_id, sorted(str(node_id) for node_id in item.candidates)]
            for item in sorted(stage.steps, key=lambda s: s.step_id)
        ],
        "edges": sorted([list(edge) for edge in stage.edges]),
        "nodes": [
            [
                node.node_id,
                _clamp(node.quota),
                _clamp(node.quota_revision),
                str(node.status or "").lower(),
                bool(node.materials_ready),
                bool(node.recovery_blocked),
                sorted(
                    [item.reservation_id, item.node_id, _clamp(item.slots), item.kind]
                    for item in _collect_reservations([node]).values()
                ),
            ]
            for node in sorted(nodes, key=lambda item: item.node_id)
        ],
    }
    text = json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def select_protection_owner(
    stages: Sequence[StageFacts],
    nodes: Sequence[NodeFacts],
    *,
    options: SolveOptions,
    current: ProtectionOwner | None = None,
) -> ProtectionOwner | None:
    """按队列顺序选全平台唯一的老任务保护 owner（设计 :1202-1208）。

    条件全部满足才是候选：外部屏障已满足、可积累容量攒得到完整布局、年龄（ready_at 起）
    达到 60s，且当前适用整装 deadline 已过（结构上不能整装的 stage 没有这个门禁）。
    既有 owner 仍然有效就保持不变（后来的更老任务也不替换）；失效则本轮重选。
    """
    if current is not None:
        for stage in stages:
            if stage.execution_id != current.execution_id or stage.stage_id != current.stage_id:
                continue
            target = accumulable_target_slots(stage, nodes)
            if target is not None and _protection_ready(stage, options, colocate_possible=_colocate_possible(stage, nodes)):
                return ProtectionOwner(
                    execution_id=stage.execution_id,
                    stage_id=stage.stage_id,
                    admission_seq=current.admission_seq,
                    revision=current.revision,
                    created_at=current.created_at,
                    target_slots=tuple(sorted(target.items())),
                    input_fingerprint=stage_fingerprint(stage, nodes),
                    colocate_deadline=stage.colocate_deadline,
                )
        return None

    ordered = sorted(
        stages,
        key=lambda item: (item.admission_seq if item.admission_seq is not None else 1 << 62,
                          item.execution_id, item.stage_id),
    )
    for stage in ordered:
        if stage.admission_seq is None or stage.ready_at is None:
            continue
        if not _protection_ready(stage, options, colocate_possible=_colocate_possible(stage, nodes)):
            continue
        target = accumulable_target_slots(stage, nodes)
        if target is None:
            continue
        return ProtectionOwner(
            execution_id=stage.execution_id,
            stage_id=stage.stage_id,
            admission_seq=int(stage.admission_seq),
            revision=1,
            created_at=options.now,
            target_slots=tuple(sorted(target.items())),
            input_fingerprint=stage_fingerprint(stage, nodes),
            colocate_deadline=stage.colocate_deadline,
        )
    return None


def _colocate_possible(stage: StageFacts, nodes: Sequence[NodeFacts]) -> bool:
    steps = tuple(item for item in stage.steps if item.candidates)
    if len(steps) < 2:
        return False  # 单 step 没有整装可言，也就没有整装 deadline 门禁
    all_candidates = {str(node_id) for step in steps for node_id in step.candidates}
    structural, _complete = _structural_capacity(nodes, all_candidates)
    common = _colocate_candidates(steps)
    return any(structural.get(node_id, 0) >= len(steps) for node_id in common)


def _protection_ready(stage: StageFacts, options: SolveOptions, *, colocate_possible: bool) -> bool:
    """年龄与整装 deadline 是两个独立条件，必须分别满足（设计 :1202）。"""
    if not stage.dependency_ready or stage.ready_at is None:
        return False
    if options.now - float(stage.ready_at) < PROTECT_AGE_SECONDS:
        return False
    if not colocate_possible:
        return True
    if stage.colocate_deadline is None:
        return False
    return options.now >= float(stage.colocate_deadline)
