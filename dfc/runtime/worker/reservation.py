"""阶段级配额预留账（设计 §7.4「配额借出与归还」，架构审计 P0-1）。

配额权威是「未释放的阶段节点预留账」`dfc_stage_node_reservation`，不是 `dfc_node.running`
这个展示快照（`docs/design/数织云DFC架构设计.md:1439-1445`）：

- **阶段**：发布快照里的 stream 边连通分量就是一个阶段；阶段内驻留的 step 全部同时占槽，
  所以单机 A→B→C 占 3 槽（不是反链宽度 1）。切分直接复用发布域的
  `release._snapshot_edges/_components/_order_within`，不另写一套算法。
- **授租**：一次事务里按 `node_id` 升序 `FOR UPDATE` 锁全部目标节点，再在**新的语句快照**里
  汇总这些节点的未释放预留，确认 `已预留 + 候选阶段槽位 <= quota`，然后按
  `(execution_id, stage_id, node_id, placement_revision, generation)` 插唯一预留；
  任一节点不足则整笔回滚（跨节点全成或全不成）。`status='pending'`（还没报到）或
  `quota_revision=0`（首次初始化未完成）一律拒绝（:1337/:1440）。
- **领取**：step 租约只引用预留 id（`dispatch.lease_pending_steps(reservation_id=...)`），
  不再二次扣槽。
- **归还**：只有阶段内全部 step 进终态才释放，且以「比较后更新」只释放一次；带 generation
  条件，旧代次/迟到事件不能释放新一代预留（:1443）。
- **对账**：每 60 秒按同一节点顺序加锁，在新语句快照里汇总未释放预留槽位与活跃 step 数
  （两个量分别统计），并自愈「全终态但仍 active」的预留（:1445）。派生展示值
  `dfc_node.running` 仍由 `dispatch.sync_node_running` 按**活跃 step 数**维护——它表示
  「正在跑的 step 数」，与预留槽位是两个量（`docs/design/接口契约.md:1161`）。
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, replace
from typing import Any, Sequence

from dfc.common import ids
from dfc.runtime import ports as runtime_ports
from dfc.runtime.worker import stage_admission, stage_policy

log = logging.getLogger(__name__)

__all__ = [
    "TERMINAL_STATUSES",
    "CURSOR_START",
    "StageReservation",
    "ReservationOutcome",
    "stage_slots",
    "stage_index",
    "load_execution_snapshot",
    "pick_node_for_stage",
    "candidate_node_ids",
    "resolve_policy",
    "reserve_stage",
    "release_stage",
    "release_finished_reservations",
    "lease_stage_steps",
    "dispatch_stage_steps",
    "reconcile_reservations",
]

#: step 终态词表（`dfc/store/migrations/0008_runtime_exec.sql:64`）
TERMINAL_STATUSES = ("succeeded", "failed", "rejected", "lost", "cancelled")

#: 预留 id 前缀
RESERVATION_PREFIX = "rsv_"


# --------------------------------------------------------------------------- #
# 阶段切分（纯计算，复用发布域算法）
# --------------------------------------------------------------------------- #
def stage_slots(
    snapshot: dict[str, Any], *, ports: runtime_ports.RuntimePorts
) -> dict[str, list[str]]:
    """把发布快照切成阶段：`{stage_id: [stage 内按拓扑序排好的 step_id]}`。

    阶段 = `role='stream'` 边的弱连通分量；阶段槽位 = 该阶段驻留步数（`len(ordered)`）。
    stage_id 与 `release.release_layout` 完全一致（`stage-1`、`stage-2`…），这样预留账里的
    stage_id 与发布期布局模拟同一套编号。
    """
    nodes_snap = snapshot.get("nodes") or []
    step_ids = [str(node.get("step_id")) for node in nodes_snap]
    edges = ports.release.snapshot_edges(snapshot)
    stream_edges = [edge for edge in edges if edge["role"] == ports.release.ROLE_STREAM]
    stages: dict[str, list[str]] = {}
    for index, members in enumerate(ports.release.components(step_ids, stream_edges), start=1):
        stages[f"stage-{index}"] = ports.release.order_within(members, stream_edges)
    return stages


def stage_index(
    snapshot: dict[str, Any], *, ports: runtime_ports.RuntimePorts
) -> dict[str, str]:
    """`{step_id: stage_id}` 反查表，供「这个 step 属于哪个阶段」的判定使用。"""
    return {
        step_id: stage_id
        for stage_id, members in stage_slots(snapshot, ports=ports).items()
        for step_id in members
    }


async def load_execution_snapshot(db: Any, execution_id: str, conn: Any = None) -> dict[str, Any] | None:
    """取执行所属发布的冻结快照；没有释放快照时返回 None（调用方必须回退旧路径）。

    返回 `{"snapshot": dict, "placement_revision": int}`，`snapshot` 为空表示该执行
    （`flow_id` + `release`）没有 `dfc_flow_release` 行——例如测试或手工构造的执行。
    """
    sql = (
        "SELECT e.flow_id, e.release, e.bus_placement_revision, r.snapshot_json"
        " FROM dfc_execution e"
        " LEFT JOIN dfc_flow_release r ON r.flow_id = e.flow_id AND r.release = e.release"
        " WHERE e.id = %s"
    )
    if conn is not None:
        row = await (await conn.execute(sql, (execution_id,))).fetchone()
    else:
        row = await db.fetch_one(sql, (execution_id,))
    if not row:
        return None
    raw = row.get("snapshot_json")
    if not raw:
        return {"snapshot": {}, "placement_revision": _int(row.get("bus_placement_revision"))}
    try:
        snapshot = json.loads(raw)
    except (TypeError, ValueError):
        log.warning("release 快照无法解析 execution=%s", execution_id)
        snapshot = {}
    return {
        "snapshot": snapshot if isinstance(snapshot, dict) else {},
        "placement_revision": _int(row.get("bus_placement_revision")),
    }


def _int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


# --------------------------------------------------------------------------- #
# 授租
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class StageReservation:
    """一条已生效（或复用）的阶段节点预留。"""

    id: str
    node_id: str
    stage_id: str
    slots: int
    generation: int
    placement_revision: int
    reused: bool = False


@dataclass(frozen=True)
class ReservationOutcome:
    """授租结果：要么拿到全部节点的预留，要么整笔没发生。"""

    ok: bool
    reservations: tuple[StageReservation, ...] = ()
    reason: str = ""

    def by_node(self) -> dict[str, StageReservation]:
        return {item.node_id: item for item in self.reservations}


async def pick_node_for_stage(
    db: Any, conn: Any, *, ports: runtime_ports.RuntimePorts, slots: int
) -> dict[str, Any] | None:
    """只按**预留账**挑节点：`quota - 未释放预留槽位 >= 阶段槽位` 才有资格接这个阶段。

    与旧的 `dispatch.pick_node` 的区别就在这里：旧函数用 `running < quota` 判准入，
    `running` 只是展示快照（派工时 `+n`、终态 `-n`、对账重算），拿它当权威会漏掉
    「已授租但 step 还没领」的占位。`status='online'` 与 `quota_revision >= 1` 都要满足
    ——`pending` 还没报到、`quota_revision=0` 表示首次配额初始化没完成（:1337/:1440）。

    **隔离门禁**（D-035）：存在「已撤销但隔离未确认」身份（`isolation_state` 为
    `pending`/`unknown`）的节点一律不参与挑选——PG `state='revoked'` 不等于数据面隔离
    （契约 :1637「pending/unknown 均禁止相关新任务」）；只有登记了外部撤销确认
    （`isolation_state='confirmed'`）之后才重新可派工。
    """
    limit = max(1, _int(slots))
    row = await (
        await conn.execute(
            "SELECT n.id, n.quota, n.running, COALESCE(r.slots, 0) AS reserved_slots"
            "  FROM dfc_node n"
            "  LEFT JOIN ("
            "    SELECT node_id, COALESCE(sum(slots), 0) AS slots"
            "      FROM dfc_stage_node_reservation WHERE state = 'active' GROUP BY node_id"
            "  ) r ON r.node_id = n.id"
            " WHERE n.status = 'online' AND n.quota > 0 AND n.quota_revision >= 1"
            "   AND NOT "
            + ports.identity.isolation_block_sql("n.id")
            + "   AND n.quota - COALESCE(r.slots, 0) >= %s"
            " ORDER BY COALESCE(r.slots, 0) ASC, n.id ASC LIMIT 1",
            (limit,),
        )
    ).fetchone()
    return dict(row) if row else None


async def candidate_node_ids(db: Any, *, ports: runtime_ports.RuntimePorts) -> list[str]:
    """当前可作为 stage 候选的节点集合（与 `pick_node_for_stage` 同一套节点门禁）。

    设计 §6.2.5.1 把候选定义为「冻结候选 ∩ 能力/制品约束」。仓库目前**没有**逐 step 的
    能力/制品候选派生（节点能力只体现在 `dfc_node` 的在线/配额/隔离状态上），所以这里
    取「通过节点门禁的全部节点」作为每个 step 共用的候选集；逐 step 能力门禁的接入属于
    未完成项（见 `docs/impl/subagents/stage-switch.md`）。隔离门禁复用 D-035 的谓词，
    与旧派工口径一致：已撤销但隔离未确认的节点不参与任何新任务。
    """
    rows = await db.fetch_all(
        "SELECT n.id FROM dfc_node n"
        " WHERE n.status = 'online' AND n.quota > 0 AND n.quota_revision >= 1"
        "   AND NOT "
        + ports.identity.isolation_block_sql("n.id")
        + " ORDER BY n.id"
    )
    return [str(row["id"]) for row in rows]


def resolve_policy(policy: str | None = None) -> str:
    """解析调度策略版本（未知值直接抛 `stage_policy.PolicyError`，不静默回退）。"""
    return stage_policy.resolve_policy_version(policy)


async def reserve_stage(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    execution_id: str,
    node_ids: Sequence[str],
    stage_id: str,
    slots: int,
    placement_revision: int = 0,
) -> ReservationOutcome:
    """为一个阶段在指定节点上借出配额（一次事务，全成或全不成）。

    事务内顺序固定（设计 §6.2.5.1 锁序，`:1214`）：
    0. `SELECT ... FROM dfc_policy_control WHERE id = 1 FOR UPDATE`——准入/预留/保护
       的统一串行点，必须在任何 node/execution 锁之前取；持 node 锁后再补取它会造成
       与准入路径相反的锁序，直接死锁。
    1. `SELECT ... FROM dfc_node WHERE id = ANY(%s) ORDER BY id FOR UPDATE`——固定
       `node_id` 升序锁全部目标节点，和 `reconcile_reservations`/手动改配额同序，避免死锁。
    2. 锁内**新语句**汇总这些节点的 `state='active'` 预留（此刻的快照才看得见并发新增的账）。
    3. 逐节点核验 `status='online'`、`quota_revision >= 1`、**隔离未确认即拒**
       （`node-isolation-unconfirmed:<node>`，D-035：撤销后未取得确认的节点不接新任务）、
       `已预留 + slots <= quota`。
    4. 插预留：`(execution_id, stage_id, node_id, placement_revision, generation)` 唯一；
       `generation` 取该 `(execution_id, stage_id)` 现有 `max(generation) + 1`。同一请求重放
       （同一节点已有相同组合的预留）不重复扣槽，直接把原行返回。

    任一节点核验失败 → 整笔回滚（不留任何 active 行）。
    """
    wanted = [str(node_id) for node_id in node_ids if str(node_id)]
    if not wanted or not execution_id or not stage_id:
        return ReservationOutcome(False, reason="invalid-request")
    need = _int(slots)
    if need <= 0:
        return ReservationOutcome(False, reason="invalid-slots")
    keys = sorted(set(wanted))
    async with db.transaction() as conn:
        # 0. 全局串行点：锁序第一段，先于任何 node/execution 行锁。
        await stage_admission.lock_policy_control(conn)
        node_rows = await (
            await conn.execute(
                "SELECT id, name, status, quota, quota_revision, running, "
                + ports.identity.isolation_block_sql("dfc_node.id")
                + " AS isolation_blocked"
                " FROM dfc_node"
                " WHERE id = ANY(%s) AND deleted_at IS NULL ORDER BY id FOR UPDATE",
                (keys,),
            )
        ).fetchall()
        nodes = {str(row["id"]): dict(row) for row in node_rows}
        if len(nodes) != len(keys):
            missing = [key for key in keys if key not in nodes]
            return ReservationOutcome(False, reason=f"node-not-found:{','.join(missing)}")

        # 锁内新语句快照：只信这一刻的预留账，不读任何旧的计数。
        reserved_rows = await (
            await conn.execute(
                "SELECT node_id AS node_id, COALESCE(sum(slots), 0) AS slots"
                " FROM dfc_stage_node_reservation"
                " WHERE state = 'active' AND node_id = ANY(%s) GROUP BY node_id",
                (keys,),
            )
        ).fetchall()
        reserved = {str(row["node_id"]): _int(row["slots"]) for row in reserved_rows}

        existing_rows = await (
            await conn.execute(
                "SELECT id, node_id, slots, generation, placement_revision, state"
                " FROM dfc_stage_node_reservation"
                " WHERE execution_id = %s AND stage_id = %s AND node_id = ANY(%s)"
                "   AND state = 'active'",
                (execution_id, stage_id, keys),
            )
        ).fetchall()
        existing = {str(row["node_id"]): dict(row) for row in existing_rows}

        for key in keys:
            node = nodes[key]
            if str(node.get("status")) != "online":
                return ReservationOutcome(False, reason=f"node-not-online:{key}")
            if bool(node.get("isolation_blocked")):
                # 撤销后隔离未确认（pending/unknown）的节点不得接新任务：PG revoked 不等于
                # 数据面隔离（契约 :1637）。与 `pick_node_for_stage` 同一判据（D-035）。
                return ReservationOutcome(False, reason=f"node-isolation-unconfirmed:{key}")
            if _int(node.get("quota_revision")) < 1:
                return ReservationOutcome(False, reason=f"node-quota-uninitialized:{key}")
            held = reserved.get(key, 0)
            if key in existing:
                # 同请求重放：这一节点已经为同一阶段借过，不再扣一次。
                continue
            if held + need > _int(node.get("quota")):
                return ReservationOutcome(False, reason=f"quota-insufficient:{key}")

        generation_row = await (
            await conn.execute(
                "SELECT COALESCE(max(generation), 0) + 1 AS generation"
                " FROM dfc_stage_node_reservation WHERE execution_id = %s AND stage_id = %s",
                (execution_id, stage_id),
            )
        ).fetchone()
        generation = _int((generation_row or {}).get("generation")) or 1
        revision = _int(placement_revision)

        made: list[StageReservation] = []
        for key in keys:
            if key in existing:
                row = existing[key]
                made.append(
                    StageReservation(
                        id=str(row["id"]),
                        node_id=key,
                        stage_id=stage_id,
                        slots=_int(row["slots"]),
                        generation=_int(row["generation"]),
                        placement_revision=_int(row["placement_revision"]),
                        reused=True,
                    )
                )
                continue
            reservation_id = ids.new_id(RESERVATION_PREFIX)
            inserted = await (
                await conn.execute(
                    "INSERT INTO dfc_stage_node_reservation"
                    " (id, execution_id, stage_id, node_id, placement_revision, generation,"
                    "  slots, cpu_units, memory_bytes, state)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 0, 'active')"
                    " ON CONFLICT (execution_id, stage_id, node_id, placement_revision, generation)"
                    " DO NOTHING"
                    " RETURNING id",
                    (reservation_id, execution_id, stage_id, key, revision, generation, need),
                )
            ).fetchone()
            if inserted is None:
                # 唯一键冲突 = 并发/重放的同一次请求：拿回既有行，不重复扣槽。
                row = await (
                    await conn.execute(
                        "SELECT id, slots, generation, placement_revision"
                        " FROM dfc_stage_node_reservation"
                        " WHERE execution_id = %s AND stage_id = %s AND node_id = %s"
                        "   AND placement_revision = %s AND generation = %s",
                        (execution_id, stage_id, key, revision, generation),
                    )
                ).fetchone()
                if row is None:
                    return ReservationOutcome(False, reason=f"reservation-conflict:{key}")
                made.append(
                    StageReservation(
                        id=str(row["id"]),
                        node_id=key,
                        stage_id=stage_id,
                        slots=_int(row["slots"]),
                        generation=_int(row["generation"]),
                        placement_revision=_int(row["placement_revision"]),
                        reused=True,
                    )
                )
                continue
            made.append(
                StageReservation(
                    id=str(inserted["id"]),
                    node_id=key,
                    stage_id=stage_id,
                    slots=need,
                    generation=generation,
                    placement_revision=revision,
                )
            )
        return ReservationOutcome(True, reservations=tuple(made))


# --------------------------------------------------------------------------- #
# 归还
# --------------------------------------------------------------------------- #
async def release_stage(db: Any, *, reservation_id: str, generation: int) -> bool:
    """比较后更新：只把「还是这一代、还没释放」的预留置为 `released`，返回是否真的改了。

    带 `generation` 条件是设计要求（:1443）：旧执行者、重复终态、迟到事件都不得释放新一代
    预留。第二次调用因为 `state='active'` 条件已经不再成立，返回 False（恰好只释放一次）。
    """
    if not reservation_id:
        return False
    changed = await db.execute(
        "UPDATE dfc_stage_node_reservation SET state = 'released'"
        " WHERE id = %s AND generation = %s AND state = 'active'",
        (reservation_id, _int(generation)),
    )
    return int(changed or 0) > 0


async def release_finished_reservations(
    db: Any, *, ports: runtime_ports.RuntimePorts, limit: int = 50
) -> list[str]:
    """补释放「阶段内全部 step 已终态但仍 active」的预留（自愈，返还有效预留 id）。"""
    async with db.transaction() as conn:
        released = await _release_finished_within(conn, ports=ports, limit=limit)
    for reservation_id in released:
        log.info("stage reservation released id=%s", reservation_id)
    return released


async def _release_finished_within(
    conn: Any, *, ports: runtime_ports.RuntimePorts, limit: int = 50
) -> list[str]:
    rows = await (
        await conn.execute(
            "SELECT id, execution_id, stage_id, node_id, generation"
            " FROM dfc_stage_node_reservation WHERE state = 'active'"
            " ORDER BY execution_id, stage_id, node_id LIMIT %s FOR UPDATE",
            (max(1, _int(limit)),),
        )
    ).fetchall()
    released: list[str] = []
    snapshots: dict[str, dict[str, Any]] = {}
    for row in rows:
        execution_id = str(row["execution_id"])
        stage_id = str(row["stage_id"])
        if execution_id not in snapshots:
            loaded = await load_execution_snapshot(None, execution_id, conn=conn)
            snapshots[execution_id] = (loaded or {}).get("snapshot") or {}
        members = stage_slots(snapshots[execution_id], ports=ports).get(stage_id)
        if members:
            counts = await (
                await conn.execute(
                    "SELECT count(*) AS total,"
                    "       count(*) FILTER (WHERE status <> ALL(%s::text[])) AS live"
                    " FROM dfc_exec_step WHERE execution_id = %s AND step_id = ANY(%s)",
                    (list(TERMINAL_STATUSES), execution_id, members),
                )
            ).fetchone()
        else:
            # 没有快照（手工构造的执行）时退一步：用挂在这次预留上的 step 判定。
            counts = await (
                await conn.execute(
                    "SELECT count(*) AS total,"
                    "       count(*) FILTER (WHERE status <> ALL(%s::text[])) AS live"
                    " FROM dfc_exec_step WHERE execution_id = %s AND reservation_id = %s",
                    (list(TERMINAL_STATUSES), execution_id, str(row["id"])),
                )
            ).fetchone()
        total = _int((counts or {}).get("total"))
        live = _int((counts or {}).get("live"))
        if total <= 0 or live > 0:
            continue
        cursor = await conn.execute(
            "UPDATE dfc_stage_node_reservation SET state = 'released'"
            " WHERE id = %s AND generation = %s AND state = 'active'",
            (str(row["id"]), _int(row["generation"])),
        )
        if int(cursor.rowcount or 0) > 0:
            released.append(str(row["id"]))
    return released


# --------------------------------------------------------------------------- #
# 按预留账派工（scheduler 用）
# --------------------------------------------------------------------------- #
async def lease_stage_steps(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    limit: int = 20,
    lease_seconds: float = 120.0,
    node_id: str | None = None,
) -> dict[str, Any] | None:
    """按预留账挑节点 → 授租 → 领走该阶段的 pending step，返回本轮派工描述。

    返回 `{"node_id", "stage_id", "execution_id", "reservations", "pointers"}`；
    返回 None 表示「走不了预留路径」——没有任何可授租的阶段，或这些执行没有 release
    快照（例如手工构造的执行）。调用方（`dfc/cli/scheduler.py::_tick`）此时**必须回退**
    旧的 `dispatch.pick_node` + `dispatch.lease_pending_steps` 路径，否则会打断既有场景。
    """
    from dfc.runtime.worker import dispatch

    if _int(limit) <= 0:
        return None
    candidates = await db.fetch_all(
        "SELECT s.execution_id, s.step_id FROM dfc_exec_step s"
        "  JOIN dfc_execution e ON e.id = s.execution_id"
        " WHERE s.status = 'pending' AND s.owner_instance_id IS NULL"
        "   AND e.status IN ('queued', 'running')"
        " ORDER BY s.execution_id, s.step_id LIMIT %s",
        (max(1, _int(limit)) * 5,),
    )
    if not candidates:
        return None
    by_execution: dict[str, list[str]] = {}
    for row in candidates:
        by_execution.setdefault(str(row["execution_id"]), []).append(str(row["step_id"]))

    for execution_id, step_ids in by_execution.items():
        loaded = await load_execution_snapshot(db, execution_id)
        if not loaded or not loaded.get("snapshot"):
            continue  # 没有冻结快照 → 交给调用方回退旧路径
        stages = stage_slots(loaded["snapshot"], ports=ports)
        if not stages:
            continue
        pending = set(step_ids)
        for stage_id, members in stages.items():
            ready = [step_id for step_id in members if step_id in pending]
            if not ready:
                continue
            need = len(members)
            async with db.transaction() as conn:
                node = None
                if node_id:
                    node = await pick_node_for_stage(db, conn, ports=ports, slots=need)
                    if node is not None and str(node["id"]) != node_id:
                        node = None
                else:
                    node = await pick_node_for_stage(db, conn, ports=ports, slots=need)
            if node is None:
                continue
            outcome = await reserve_stage(
                db,
                ports=ports,
                execution_id=execution_id,
                node_ids=[str(node["id"])],
                stage_id=stage_id,
                slots=need,
                placement_revision=_int(loaded.get("placement_revision")),
            )
            if not outcome.ok:
                log.info(
                    "stage reserve skipped execution=%s stage=%s node=%s reason=%s",
                    execution_id,
                    stage_id,
                    node.get("id"),
                    outcome.reason,
                )
                continue
            reservation = outcome.by_node()[str(node["id"])]
            pointers = await dispatch.lease_pending_steps(
                db,
                node_id=str(node["id"]),
                limit=min(_int(limit), len(members)),
                lease_seconds=lease_seconds,
                reservation_id=reservation.id,
                execution_id=execution_id,
                step_ids=members,
                ports=ports,
            )
            if not pointers:
                # 一个 step 都没领到（别人抢先了）：把这一笔预留还原，不留悬空占位。
                await release_stage(db, reservation_id=reservation.id, generation=reservation.generation)
                continue
            return {
                "node_id": str(node["id"]),
                "execution_id": execution_id,
                "stage_id": stage_id,
                "slots": need,
                "reservations": [reservation],
                "pointers": pointers,
            }
    return None


# --------------------------------------------------------------------------- #
# 准入队列派工（stage_fifo_fit_v1，设计 §6.2.5.1）
# --------------------------------------------------------------------------- #
#: 队列 keyset 游标起点 `(admission_seq, execution_id, stage_id)`（设计 :1198）
CURSOR_START: tuple[int, str, str] = (0, "", "")

#: 按 `(admission_seq, execution_id, stage_id)` 顺序扫准入队列；到尾由调用方重开。
_QUEUE_SCAN_SQL = (
    # 整行读：求解要 ready_at / colocate_deadline / protected，CAS 要 decision_revision。
    "SELECT * FROM dfc_stage_admission"
    " WHERE phase IN ('waiting', 'protected')"
    "   AND (admission_seq, execution_id, stage_id) > (%s, %s, %s)"
    " ORDER BY admission_seq, execution_id, stage_id LIMIT %s"
)

#: 「外部屏障已满足、可被授租」的 step：pending 且无人持有（与租约口径一致）。
_PENDING_STEP_SQL = (
    "SELECT s.execution_id, s.step_id FROM dfc_exec_step s"
    "  JOIN dfc_execution e ON e.id = s.execution_id"
    " WHERE s.status = 'pending' AND s.owner_instance_id IS NULL"
    "   AND e.status IN ('queued', 'running')"
    " ORDER BY s.execution_id, s.step_id LIMIT %s"
)


def _cursor(value: Any) -> tuple[int, str, str]:
    if not value:
        return CURSOR_START
    items = list(value) + ["", "", ""]
    return (_int(items[0]), str(items[1] or ""), str(items[2] or ""))


def _epoch(value: Any) -> float | None:
    """DB 时间 → epoch 秒：`StageFacts.ready_at/colocate_deadline` 与 `SolveOptions.now` 同钟。"""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    stamp = getattr(value, "timestamp", None)
    if callable(stamp):
        try:
            return float(stamp())
        except (OverflowError, OSError, ValueError):  # pragma: no cover - 病态时间值
            return None
    return None


async def _pending_steps(db: Any, execution_id: str) -> set[str]:
    rows = await db.fetch_all(
        "SELECT s.step_id FROM dfc_exec_step s"
        "  JOIN dfc_execution e ON e.id = s.execution_id"
        " WHERE s.execution_id = %s AND s.status = 'pending'"
        "   AND s.owner_instance_id IS NULL AND e.status IN ('queued', 'running')"
        " ORDER BY s.step_id",
        (execution_id,),
    )
    return {str(row["step_id"]) for row in rows}


def _stage_edges(
    snapshot: dict[str, Any], members: Sequence[str]
) -> tuple[tuple[str, str, int], ...]:
    """stage 内跨 step 边权：快照没有字节估计，按设计用代理权重 1（设计 :1200）。"""
    inside = {str(item) for item in members}
    edges: set[tuple[str, str, int]] = set()
    for edge in snapshot.get("edges") or []:
        if isinstance(edge, dict):
            left, right = str(edge.get("from")), str(edge.get("to"))
        elif isinstance(edge, (list, tuple)) and len(edge) >= 2:
            left, right = str(edge[0]), str(edge[1])
        else:
            continue
        if left in inside and right in inside:
            edges.add((left, right, 1))
    return tuple(sorted(edges))


def _stage_facts(
    *,
    execution_id: str,
    stage_id: str,
    members: Sequence[str],
    pending: set[str],
    snapshot: dict[str, Any],
    node_ids: Sequence[str],
    admission: dict[str, Any] | None = None,
) -> stage_policy.StageFacts:
    """把库里的准入行 + 冻结快照读成求解器输入（纯组装，不做决策）。"""
    row = admission or {}
    return stage_policy.StageFacts(
        execution_id=execution_id,
        stage_id=stage_id,
        steps=tuple(
            stage_policy.StepFacts(
                step_id=str(step_id), candidates=tuple(str(item) for item in node_ids)
            )
            for step_id in members
        ),
        edges=_stage_edges(snapshot, members),
        admission_seq=None if row.get("admission_seq") is None else _int(row["admission_seq"]),
        ready_at=_epoch(row.get("ready_at")),
        colocate_deadline=_epoch(row.get("colocate_deadline")),
        dependency_ready=any(str(step_id) in pending for step_id in members),
        protected=bool(row.get("protected")),
        protection_revision=_int(row.get("protection_revision")),
    )


async def _enqueue_ready_stages(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    nodes: Sequence[stage_policy.NodeFacts],
    node_ids: Sequence[str],
    limit: int,
) -> None:
    """把「外部屏障已满足」且还没入队的 stage 追加进持久队列（幂等，不改序号）。"""
    rows = await db.fetch_all(_PENDING_STEP_SQL, (max(1, _int(limit)) * 5,))
    if not rows:
        return
    by_execution: dict[str, list[str]] = {}
    for row in rows:
        by_execution.setdefault(str(row["execution_id"]), []).append(str(row["step_id"]))
    for execution_id, step_ids in by_execution.items():
        loaded = await load_execution_snapshot(db, execution_id)
        if not loaded or not loaded.get("snapshot"):
            continue
        stages = stage_slots(loaded["snapshot"], ports=ports)
        if not stages:
            continue
        known = await stage_admission.load_admissions(db, execution_id)
        pending = set(step_ids)
        for stage_id, members in stages.items():
            if stage_id in known:
                continue
            if not any(step_id in pending for step_id in members):
                continue
            facts = _stage_facts(
                execution_id=execution_id,
                stage_id=stage_id,
                members=members,
                pending=pending,
                snapshot=loaded["snapshot"],
                node_ids=node_ids,
            )
            await stage_admission.enqueue_admission(
                db,
                execution_id=execution_id,
                stage_id=stage_id,
                policy_fingerprint=stage_policy.stage_fingerprint(facts, nodes),
            )


def _owner_from_control(control: dict[str, Any] | None) -> stage_policy.ProtectionOwner | None:
    """把 `dfc_policy_control` 单例行还原成当前保护 owner（没有则 None）。"""
    row = control or {}
    execution_id = row.get("protection_owner_execution_id")
    stage_id = row.get("protection_owner_stage_id")
    if not execution_id or not stage_id:
        return None
    raw = row.get("protection_target_slots") or {}
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            raw = {}
    target = tuple(sorted((str(key), _int(value)) for key, value in (raw or {}).items()))
    return stage_policy.ProtectionOwner(
        execution_id=str(execution_id),
        stage_id=str(stage_id),
        admission_seq=0,  # 由调用方用准入行补齐；只用于报告，不参与容量计算
        revision=_int(row.get("protection_revision")),
        created_at=_epoch(row.get("protection_created_at")) or 0.0,
        target_slots=target,
        input_fingerprint=str(row.get("protection_input_fingerprint") or ""),
        colocate_deadline=_epoch(row.get("protection_deadline")),
    )


async def dispatch_stage_steps(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    limit: int = 20,
    lease_seconds: float = 120.0,
    node_id: str | None = None,
    policy: str | None = None,
    cursor: Any = None,
    now: float | None = None,
) -> dict[str, Any] | None:
    """按准入队列派工一拍（`stage_fifo_fit_v1`），或按策略回退旧 first fit。

    流程（每一步都只读/只写自己有界的那部分，求解在 tick 内单阶段进行）：
    入队就绪 stage → 按持久 keyset 扫队列 → 还原保护 owner → 逐 stage 求解并写回决议
    → 对 admitted 的布局按节点 `reserve_stage` 借出配额 → `lease_pending_steps` 领走该节点
    上的 step。返回 `{"node_id","execution_id","stage_id","slots","reservations","pointers",
    "step_nodes","policy","admissions","deferred","admission_seq","cursor"}`；`step_nodes`
    是 `{step_id: node_id}`，多节点布局时调度方按它落计划。

    返回 None 表示「走不了策略路径」：扫描范围内没有任何可求解的 stage（典型是没有
    release 快照的手工执行），调用方此时**必须回退**旧的 `dispatch.pick_node` +
    `dispatch.lease_pending_steps` 路径。**有 stage 但全部在等待时返回空布局而不是 None**
    ——否则回退路径会绕过容量可行性把 step 派出去。
    """
    from dfc.runtime.worker import dispatch

    version = resolve_policy(policy)
    if version == stage_policy.POLICY_FIRST_FIT:
        legacy = await lease_stage_steps(
            db, ports=ports, limit=limit, lease_seconds=lease_seconds, node_id=node_id
        )
        if legacy is None:
            return None
        described = dict(legacy)
        described.update(
            {
                "policy": version,
                "admissions": (),
                "deferred": 0,
                "admission_seq": None,
                "step_nodes": {},
                "cursor": _cursor(cursor),
            }
        )
        return described

    if _int(limit) <= 0:
        return None

    node_facts = await stage_admission.load_node_facts(db)
    candidates = await candidate_node_ids(db, ports=ports)
    await _enqueue_ready_stages(
        db, ports=ports, nodes=node_facts, node_ids=candidates, limit=limit
    )

    stamp = float(now) if now is not None else time.time()
    batch = max(1, _int(limit))
    start = _cursor(cursor)
    rows = await db.fetch_all(_QUEUE_SCAN_SQL, (start[0], start[1], start[2], batch))
    next_cursor = CURSOR_START
    if rows and len(rows) >= batch:
        last = rows[-1]
        next_cursor = (
            int(last["admission_seq"]),
            str(last["execution_id"]),
            str(last["stage_id"]),
        )
    if not rows and start != CURSOR_START:
        # 上一轮已经扫到尾：本轮重开（设计 :1198「到尾重开」）。
        rows = await db.fetch_all(
            _QUEUE_SCAN_SQL, (CURSOR_START[0], CURSOR_START[1], CURSOR_START[2], batch)
        )
        if rows and len(rows) >= batch:
            last = rows[-1]
            next_cursor = (
                int(last["admission_seq"]),
                str(last["execution_id"]),
                str(last["stage_id"]),
            )
    if not rows:
        return None

    contexts: list[dict[str, Any]] = []
    snapshots: dict[str, dict[str, Any] | None] = {}
    pendings: dict[str, set[str]] = {}
    for row in rows:
        execution_id = str(row["execution_id"])
        stage_id = str(row["stage_id"])
        if execution_id not in snapshots:
            snapshots[execution_id] = await load_execution_snapshot(db, execution_id)
        loaded = snapshots[execution_id]
        if not loaded or not loaded.get("snapshot"):
            continue
        members = stage_slots(loaded["snapshot"], ports=ports).get(stage_id)
        if not members:
            continue
        if execution_id not in pendings:
            pendings[execution_id] = await _pending_steps(db, execution_id)
        facts = _stage_facts(
            execution_id=execution_id,
            stage_id=stage_id,
            members=members,
            pending=pendings[execution_id],
            snapshot=loaded["snapshot"],
            node_ids=candidates,
            admission=row,
        )
        if not facts.dependency_ready:
            continue  # 外部屏障未满足：保持 waiting，不求解、不占槽
        contexts.append(
            {
                "execution_id": execution_id,
                "stage_id": stage_id,
                "row": dict(row),
                "facts": facts,
                "placement_revision": _int(loaded.get("placement_revision")),
            }
        )
    if not contexts:
        return None

    # 老任务保护：既有 owner 仍有效就沿用，只有失效才重选；全平台至多一个 owner。
    control = await stage_admission.load_policy_control(db)
    current = _owner_from_control(control)
    if current is not None:
        for ctx in contexts:
            if (ctx["execution_id"], ctx["stage_id"]) == (current.execution_id, current.stage_id):
                current = replace(current, admission_seq=_int(ctx["row"].get("admission_seq")))
                break
    select_options = stage_policy.SolveOptions(now=stamp)
    owner = stage_policy.select_protection_owner(
        [ctx["facts"] for ctx in contexts], node_facts, options=select_options, current=current
    )
    revision = _int((control or {}).get("protection_revision"))
    effective = owner
    if owner is None:
        if current is not None:
            await stage_admission.release_protection(
                db,
                execution_id=current.execution_id,
                stage_id=current.stage_id,
                expected_revision=revision,
            )
    else:
        same_stage = current is not None and (
            owner.execution_id,
            owner.stage_id,
        ) == (current.execution_id, current.stage_id)
        if same_stage and tuple(sorted(owner.target_slots)) == tuple(sorted(current.target_slots)):
            effective = current  # 目标没变：不每拍重写保护行
        else:
            await stage_admission.acquire_protection(db, owner, expected_revision=revision)

    options = stage_policy.SolveOptions(
        now=stamp, protection_owner=effective, defer_on_budget=True
    )
    admissions: list[dict[str, Any]] = []
    deferred = 0
    for ctx in contexts:
        decision = stage_policy.solve_stage(ctx["facts"], node_facts, options=options)
        stored = await stage_admission.record_decision(
            db,
            execution_id=ctx["execution_id"],
            stage_id=ctx["stage_id"],
            decision=decision,
            expected_revision=_int(ctx["row"].get("decision_revision")),
        )
        ctx["decision"] = decision
        ctx["stored"] = stored
        admissions.append(
            {
                "execution_id": ctx["execution_id"],
                "stage_id": ctx["stage_id"],
                "phase": decision.phase,
                "reason": decision.reason,
                "admitted": decision.admitted,
                "admission_seq": ctx["facts"].admission_seq,
            }
        )
        if not decision.admitted:
            deferred += 1

    for ctx in contexts:
        decision = ctx.get("decision")
        if decision is None or not decision.admitted or decision.assignment is None:
            continue
        if not ctx.get("stored"):
            # R17：决议 CAS 落空 = 另一拍已经写过这一阶段的新修订（`record_decision` 返回空
            # dict 让调用方重读重算）。这时本拍的 assignment 是**基于旧修订**算出来的，
            # 拿它去授租会覆盖并发写者的结论，并把 step 领到别人已经重新布局的节点上。
            log.info(
                "stage admission CAS lost, skip leasing execution=%s stage=%s",
                ctx["execution_id"],
                ctx["stage_id"],
            )
            continue
        by_node: dict[str, list[str]] = {}
        for step_id, target in decision.assignment:
            by_node.setdefault(str(target), []).append(str(step_id))
        if node_id and any(target != node_id for target in by_node):
            continue
        leases: list[tuple[str, int, StageReservation, list[Any]]] = []
        failed = False
        for target, step_ids in sorted(by_node.items()):
            outcome = await reserve_stage(
                db,
                ports=ports,
                execution_id=ctx["execution_id"],
                node_ids=[target],
                stage_id=ctx["stage_id"],
                slots=len(step_ids),
                placement_revision=ctx["placement_revision"],
            )
            if not outcome.ok:
                log.info(
                    "stage reserve skipped execution=%s stage=%s node=%s reason=%s",
                    ctx["execution_id"],
                    ctx["stage_id"],
                    target,
                    outcome.reason,
                )
                failed = True
                break
            reservation = outcome.by_node()[target]
            pointers = await dispatch.lease_pending_steps(
                db,
                node_id=target,
                limit=min(batch, len(step_ids)),
                lease_seconds=lease_seconds,
                reservation_id=reservation.id,
                execution_id=ctx["execution_id"],
                step_ids=sorted(step_ids),
                ports=ports,
            )
            if not pointers:
                # 别人抢先领走了：把这一笔预留还原，不留悬空占位。
                await release_stage(
                    db, reservation_id=reservation.id, generation=reservation.generation
                )
                failed = True
                break
            leases.append((target, len(step_ids), reservation, list(pointers)))
        if failed:
            for target, _slots, reservation, group in leases:
                # R17：先把已经领走的 step 退回 pending，再撤预留。只撤预留的话，指针留在
                # `dfc_exec_step` 里还是 `leased`，节点侧 running 计数也没还——step 要白等
                # 租约到期被判 `lost` 才回到队列。
                for pointer in group:
                    await dispatch.requeue_step(db, pointer, node_id=target)
                await release_stage(
                    db, reservation_id=reservation.id, generation=reservation.generation
                )
            # 决议已写成 reserved 但没真授租：退回 waiting，别让队列里这一行卡住。
            await stage_admission.record_decision(
                db,
                execution_id=ctx["execution_id"],
                stage_id=ctx["stage_id"],
                decision=replace(
                    decision,
                    phase=stage_policy.PHASE_WAITING,
                    reason=stage_policy.REASON_SLOTS_BUSY,
                    decision_revision=0,
                ),
                expected_revision=_int(ctx["row"].get("decision_revision")) + 1,
            )
            continue
        pointers = [item for _target, _slots, _reservation, group in leases for item in group]
        step_nodes = {
            str(getattr(pointer, "step_id", "")): target
            for target, _slots, _reservation, group in leases
            for pointer in group
        }
        return {
            "node_id": leases[0][0],
            "execution_id": ctx["execution_id"],
            "stage_id": ctx["stage_id"],
            "slots": sum(item[1] for item in leases),
            "reservations": [item[2] for item in leases],
            "pointers": pointers,
            "step_nodes": step_nodes,
            "policy": version,
            "admissions": tuple(admissions),
            "deferred": deferred,
            "admission_seq": ctx["facts"].admission_seq,
            "cursor": next_cursor,
        }
    return {
        "node_id": None,
        "execution_id": None,
        "stage_id": None,
        "slots": 0,
        "reservations": (),
        "pointers": (),
        "step_nodes": {},
        "policy": version,
        "admissions": tuple(admissions),
        "deferred": deferred,
        "admission_seq": None,
        "cursor": next_cursor,
    }


# --------------------------------------------------------------------------- #
# 每 60 秒对账
# --------------------------------------------------------------------------- #
async def reconcile_reservations(
    db: Any, *, ports: runtime_ports.RuntimePorts, limit: int = 50
) -> dict[str, Any]:
    """按设计 :1445 对账：锁节点 → 新语句快照汇总预留槽位与活跃 step 数 → 自愈补释放。

    两个量分别统计、分别记录（`reserved` 是预留槽位、`active_steps` 是活跃 step 数），
    互不替代。`dfc_node.running` 的修正复用既有的 `dispatch.sync_node_running`——它按活跃
    step 数条件更新，语义不变（`running` 是展示值，不是配额权威）。
    """
    from dfc.runtime.worker import dispatch

    async with db.transaction() as conn:
        node_ids = [
            str(row["id"])
            for row in (
                await (await conn.execute("SELECT id FROM dfc_node ORDER BY id FOR UPDATE")).fetchall()
            )
        ]
        # 先自愈补释放（比较后更新），再在新语句快照里汇总——这样报出的 reserved 就是
        # 补释放之后的真实占用，不会把刚释放的槽位仍算作已占。
        released = await _release_finished_within(conn, ports=ports, limit=limit)
        reserved = {
            str(row["node_id"]): _int(row["slots"])
            for row in (
                await (
                    await conn.execute(
                        "SELECT node_id AS node_id, COALESCE(sum(slots), 0) AS slots"
                        " FROM dfc_stage_node_reservation WHERE state = 'active' GROUP BY node_id"
                    )
                ).fetchall()
            )
        }
        active_steps = {
            str(row["node_id"]): _int(row["cnt"])
            for row in (
                await (
                    await conn.execute(
                        "WITH live AS ("
                        "  SELECT split_part(owner_instance_id, ':', 1) AS node_id, count(*) AS cnt"
                        "    FROM dfc_exec_step"
                        "   WHERE status IN ('leased', 'running') AND owner_instance_id IS NOT NULL"
                        "   GROUP BY 1)"
                        " SELECT node_id, cnt FROM live"
                    )
                ).fetchall()
            )
        }
        # 缺省即 0：对每个已锁定节点都报出两个量，便于调度日志逐节点比对。
        reserved = {node_id: reserved.get(node_id, 0) for node_id in node_ids}
        active_steps = {node_id: active_steps.get(node_id, 0) for node_id in node_ids}

    for node_id in node_ids:
        log.info(
            "reservation reconcile node=%s reserved=%s active_steps=%s",
            node_id,
            reserved.get(node_id, 0),
            active_steps.get(node_id, 0),
        )
    fixed = await dispatch.sync_node_running(db)
    return {
        "nodes": node_ids,
        "reserved": reserved,
        "active_steps": active_steps,
        "released": released,
        "running_fixed": fixed,
    }