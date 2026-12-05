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
from dataclasses import dataclass
from typing import Any, Sequence

from dfc.common import ids
from dfc.services.node import identity as identity_service
from dfc.services.release import release as release_service

log = logging.getLogger(__name__)

__all__ = [
    "TERMINAL_STATUSES",
    "StageReservation",
    "ReservationOutcome",
    "stage_slots",
    "stage_index",
    "load_execution_snapshot",
    "pick_node_for_stage",
    "reserve_stage",
    "release_stage",
    "release_finished_reservations",
    "lease_stage_steps",
    "reconcile_reservations",
]

#: step 终态词表（`dfc/store/migrations/0008_runtime_exec.sql:64`）
TERMINAL_STATUSES = ("succeeded", "failed", "rejected", "lost", "cancelled")

#: 预留 id 前缀
RESERVATION_PREFIX = "rsv_"


# --------------------------------------------------------------------------- #
# 阶段切分（纯计算，复用发布域算法）
# --------------------------------------------------------------------------- #
def stage_slots(snapshot: dict[str, Any]) -> dict[str, list[str]]:
    """把发布快照切成阶段：`{stage_id: [stage 内按拓扑序排好的 step_id]}`。

    阶段 = `role='stream'` 边的弱连通分量；阶段槽位 = 该阶段驻留步数（`len(ordered)`）。
    stage_id 与 `release.release_layout` 完全一致（`stage-1`、`stage-2`…），这样预留账里的
    stage_id 与发布期布局模拟同一套编号。
    """
    nodes_snap = snapshot.get("nodes") or []
    step_ids = [str(node.get("step_id")) for node in nodes_snap]
    edges = release_service._snapshot_edges(snapshot)
    stream_edges = [edge for edge in edges if edge["role"] == release_service.ROLE_STREAM]
    stages: dict[str, list[str]] = {}
    for index, members in enumerate(release_service._components(step_ids, stream_edges), start=1):
        stages[f"stage-{index}"] = release_service._order_within(members, stream_edges)
    return stages


def stage_index(snapshot: dict[str, Any]) -> dict[str, str]:
    """`{step_id: stage_id}` 反查表，供「这个 step 属于哪个阶段」的判定使用。"""
    return {
        step_id: stage_id
        for stage_id, members in stage_slots(snapshot).items()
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


async def pick_node_for_stage(db: Any, conn: Any, *, slots: int) -> dict[str, Any] | None:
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
            + identity_service.isolation_block_sql("n.id")
            + "   AND n.quota - COALESCE(r.slots, 0) >= %s"
            " ORDER BY COALESCE(r.slots, 0) ASC, n.id ASC LIMIT 1",
            (limit,),
        )
    ).fetchone()
    return dict(row) if row else None


async def reserve_stage(
    db: Any,
    *,
    execution_id: str,
    node_ids: Sequence[str],
    stage_id: str,
    slots: int,
    placement_revision: int = 0,
) -> ReservationOutcome:
    """为一个阶段在指定节点上借出配额（一次事务，全成或全不成）。

    事务内顺序固定：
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
        node_rows = await (
            await conn.execute(
                "SELECT id, name, status, quota, quota_revision, running, "
                + identity_service.isolation_block_sql("dfc_node.id")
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


async def release_finished_reservations(db: Any, *, limit: int = 50) -> list[str]:
    """补释放「阶段内全部 step 已终态但仍 active」的预留（自愈，返还有效预留 id）。"""
    async with db.transaction() as conn:
        released = await _release_finished_within(conn, limit=limit)
    for reservation_id in released:
        log.info("stage reservation released id=%s", reservation_id)
    return released


async def _release_finished_within(conn: Any, *, limit: int = 50) -> list[str]:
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
        members = stage_slots(snapshots[execution_id]).get(stage_id)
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
        stages = stage_slots(loaded["snapshot"])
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
                    node = await pick_node_for_stage(db, conn, slots=need)
                    if node is not None and str(node["id"]) != node_id:
                        node = None
                else:
                    node = await pick_node_for_stage(db, conn, slots=need)
            if node is None:
                continue
            outcome = await reserve_stage(
                db,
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
# 每 60 秒对账
# --------------------------------------------------------------------------- #
async def reconcile_reservations(db: Any, *, limit: int = 50) -> dict[str, Any]:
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
        released = await _release_finished_within(conn, limit=limit)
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