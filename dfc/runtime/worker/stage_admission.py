"""调度策略事实的持久化：准入队列、决策修订、单 owner 保护（设计 §6.2.5.1）。

与 `stage_policy`（纯函数）的分工：本模块只做「读什么、写什么、按什么顺序加锁」，
不含任何选址判断。所有写路径都遵守统一锁序：

    policy_control（单例行） → execution/control/队列身份 → 按 ID 的 node → step → reservation

单例 `dfc_policy_control` 行是全局短事务串行点：准入入队、决策提交、保护建立/切换/
撤销都先 `SELECT ... FOR UPDATE` 它；锁内只做有界读写，不求最大流、不做远端 IO。
"""

from __future__ import annotations

import json
from typing import Any, Sequence

from dfc.runtime.worker import stage_policy

__all__ = [
    "ADMISSION_TABLE",
    "CONTROL_TABLE",
    "lock_policy_control",
    "load_policy_control",
    "enqueue_admission",
    "load_admissions",
    "record_decision",
    "acquire_protection",
    "release_protection",
    "load_node_facts",
]

ADMISSION_TABLE = "dfc_stage_admission"
CONTROL_TABLE = "dfc_policy_control"

#: 契约 §9.7 的 `reason` 闭集：写库前先校验，避免把内部枚举漏进持久层。
REASONS = frozenset(stage_policy.REASONS)
PHASES = frozenset(stage_policy.PHASES)


async def lock_policy_control(conn: Any) -> dict[str, Any]:
    """取单例行锁（锁序第一段）。行不存在时先补建，再在同一事务里锁住。

    必须先 INSERT ... ON CONFLICT DO NOTHING 再 SELECT ... FOR UPDATE：并发首次调用时
    后到者会阻塞在唯一键冲突上，等前者提交后什么也不做，然后拿到同一行。
    """
    await conn.execute(
        f"INSERT INTO {CONTROL_TABLE} (id, revision) VALUES (1, 0) ON CONFLICT (id) DO NOTHING"
    )
    row = await (
        await conn.execute(f"SELECT * FROM {CONTROL_TABLE} WHERE id = 1 FOR UPDATE")
    ).fetchone()
    if row is None:  # pragma: no cover - 唯一键保证存在
        raise RuntimeError("policy_control 单例行缺失")
    return dict(row)


async def load_policy_control(db: Any) -> dict[str, Any]:
    """只读当前全局控制行；没有行时返回空 dict（GET 不补建任何东西）。"""
    row = await db.fetch_one(f"SELECT * FROM {CONTROL_TABLE} WHERE id = 1")
    return dict(row) if row else {}


async def _next_seq(conn: Any) -> int:
    row = await (
        await conn.execute(
            f"SELECT COALESCE(max(admission_seq), 0) + 1 AS seq FROM {ADMISSION_TABLE}"
        )
    ).fetchone()
    return int((row or {}).get("seq") or 1)


async def enqueue_admission(
    db: Any,
    *,
    execution_id: str,
    stage_id: str,
    policy_fingerprint: str,
    policy_version: str = stage_policy.POLICY_VERSION,
    graph_digest: str | None = None,
) -> dict[str, Any]:
    """首次满足外部屏障时入队：分配唯一递增 `admission_seq`，同事务持久 `ready_at`。

    幂等：同一 `(execution_id, stage_id)` 已有行就原样返回，序号/ready_at 都不重排
    （设计 :1189「重新采样/重启不重排」）。暂停撤出后恢复由调用方用新 stage 身份重入队。
    """
    if not execution_id or not stage_id:
        raise ValueError("execution_id/stage_id 不能为空")
    async with db.transaction() as conn:
        await lock_policy_control(conn)
        existing = await (
            await conn.execute(
                f"SELECT * FROM {ADMISSION_TABLE} WHERE execution_id = %s AND stage_id = %s",
                (execution_id, stage_id),
            )
        ).fetchone()
        if existing is not None:
            return dict(existing)
        seq = await _next_seq(conn)
        row = await (
            await conn.execute(
                f"INSERT INTO {ADMISSION_TABLE}"
                " (execution_id, stage_id, admission_seq, policy_version, policy_fingerprint,"
                "  graph_digest, phase, reason)"
                " VALUES (%s, %s, %s, %s, %s, %s, 'waiting', 'dependency_wait')"
                " RETURNING *",
                (execution_id, stage_id, seq, policy_version, policy_fingerprint, graph_digest),
            )
        ).fetchone()
        return dict(row or {})


async def load_admissions(db: Any, execution_id: str) -> dict[str, dict[str, Any]]:
    rows = await db.fetch_all(
        f"SELECT * FROM {ADMISSION_TABLE} WHERE execution_id = %s ORDER BY stage_id",
        (execution_id,),
    )
    return {str(row["stage_id"]): dict(row) for row in rows}


async def record_decision(
    db: Any,
    *,
    execution_id: str,
    stage_id: str,
    decision: stage_policy.StageDecision,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """提交一次调度决策：`decision_revision` 单调 +1，并写回已证明的完整布局。

    `expected_revision` 给了就做 CAS：不是当前修订说明有并发写，返回空 dict 让调用方
    重读重算，而不是覆盖别人的结论。
    """
    if decision.reason not in REASONS:
        raise ValueError(f"未知 reason: {decision.reason}")
    if decision.phase not in PHASES:
        raise ValueError(f"未知 phase: {decision.phase}")
    assignment = dict(decision.assignment or ())
    target = dict(decision.target_slots or ())
    async with db.transaction() as conn:
        await lock_policy_control(conn)
        row = await (
            await conn.execute(
                f"SELECT decision_revision FROM {ADMISSION_TABLE}"
                " WHERE execution_id = %s AND stage_id = %s FOR UPDATE",
                (execution_id, stage_id),
            )
        ).fetchone()
        if row is None:
            return {}
        current = int(row.get("decision_revision") or 0)
        if expected_revision is not None and expected_revision != current:
            return {}
        updated = await (
            await conn.execute(
                f"UPDATE {ADMISSION_TABLE} SET phase = %s, reason = %s,"
                "  assignment_json = %s::jsonb, colocate_deadline ="
                "    COALESCE(colocate_deadline, to_timestamp(%s)),"
                "  decision_revision = decision_revision + 1, decided_at = now(),"
                "  policy_version = %s, updated_at = now()"
                " WHERE execution_id = %s AND stage_id = %s RETURNING *",
                (
                    decision.phase,
                    decision.reason,
                    json.dumps(assignment, sort_keys=True),
                    decision.colocate_deadline,
                    stage_policy.POLICY_VERSION,
                    execution_id,
                    stage_id,
                ),
            )
        ).fetchone()
        return dict(updated or {})


async def acquire_protection(
    db: Any,
    owner: stage_policy.ProtectionOwner,
    *,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """建立/续租保护：先撤销旧 owner（若不同），再写单例行的 owner 与目标。

    返回更新后的控制行；CAS 失败返回空 dict。全平台只有一个 owner：写这行即等价于
    「切换 owner」，旧保护在同一事务里被覆盖，不存在两个 owner 同时压制别人。
    """
    async with db.transaction() as conn:
        control = await lock_policy_control(conn)
        if expected_revision is not None and int(control.get("revision") or 0) != expected_revision:
            return {}
        await conn.execute(
            f"UPDATE {ADMISSION_TABLE} SET protected = false, protection_revision ="
            "  protection_revision + 1, updated_at = now()"
            " WHERE protected AND NOT (execution_id = %s AND stage_id = %s)",
            (owner.execution_id, owner.stage_id),
        )
        await conn.execute(
            f"UPDATE {ADMISSION_TABLE} SET protected = true,"
            "  protection_revision = protection_revision + 1,"
            "  protection_target_slots = %s::jsonb, updated_at = now()"
            " WHERE execution_id = %s AND stage_id = %s",
            (json.dumps(dict(owner.target_slots), sort_keys=True), owner.execution_id, owner.stage_id),
        )
        updated = await (
            await conn.execute(
                f"UPDATE {CONTROL_TABLE} SET revision = revision + 1,"
                "  protection_owner_execution_id = %s, protection_owner_stage_id = %s,"
                "  protection_revision = %s, protection_target_slots = %s::jsonb,"
                "  protection_input_fingerprint = %s,"
                "  protection_deadline = to_timestamp(%s), updated_at = now()"
                " WHERE id = 1 RETURNING *",
                (
                    owner.execution_id,
                    owner.stage_id,
                    owner.revision,
                    json.dumps(dict(owner.target_slots), sort_keys=True),
                    owner.input_fingerprint,
                    owner.colocate_deadline,
                ),
            )
        ).fetchone()
        return dict(updated or {})


async def release_protection(
    db: Any,
    *,
    execution_id: str | None = None,
    stage_id: str | None = None,
    expected_revision: int | None = None,
) -> dict[str, Any]:
    """撤销保护（目标离线/drain/配额变化/准备失效/暂停停止/新未知阻塞）。

    `execution_id/stage_id` 为空表示无条件撤销当前 owner（例如所有候选节点都失效）。
    """
    async with db.transaction() as conn:
        control = await lock_policy_control(conn)
        if expected_revision is not None and int(control.get("revision") or 0) != expected_revision:
            return {}
        holder_exec = control.get("protection_owner_execution_id")
        if holder_exec is None:
            return dict(control)
        if execution_id is not None and str(holder_exec) != execution_id:
            return dict(control)
        if stage_id is not None and str(control.get("protection_owner_stage_id")) != stage_id:
            return dict(control)
        await conn.execute(
            f"UPDATE {ADMISSION_TABLE} SET protected = false,"
            "  protection_revision = protection_revision + 1,"
            "  protection_target_slots = '{}'::jsonb, updated_at = now()"
            " WHERE protected",
        )
        updated = await (
            await conn.execute(
                f"UPDATE {CONTROL_TABLE} SET revision = revision + 1,"
                "  protection_owner_execution_id = NULL, protection_owner_stage_id = NULL,"
                "  protection_revision = protection_revision + 1,"
                "  protection_target_slots = '{}'::jsonb,"
                "  protection_input_fingerprint = NULL, protection_deadline = NULL,"
                "  protection_created_at = NULL, updated_at = now()"
                " WHERE id = 1 RETURNING *",
            )
        ).fetchone()
        return dict(updated or {})


async def load_node_facts(db: Any, node_ids: Sequence[str] | None = None) -> list[stage_policy.NodeFacts]:
    """把节点与未释放预留读成求解器输入（只读，不持锁）。

    `continuous/preparing/unknown` 目前与有限预留同表存储，靠 `kind` 区分；没有该列时
    一律按 `finite`（普通已运行任务，可计入未来容量但不抢占）。
    """
    nodes = await db.fetch_all(
        "SELECT id, quota, status, quota_revision FROM dfc_node ORDER BY id"
    )
    reserved = await db.fetch_all(
        "SELECT id, node_id, slots, state FROM dfc_stage_node_reservation"
        " WHERE state = 'active' ORDER BY node_id, id"
    )
    by_node: dict[str, list[stage_policy.Reservation]] = {}
    for row in reserved:
        node_id = str(row.get("node_id"))
        by_node.setdefault(node_id, []).append(
            stage_policy.Reservation(
                reservation_id=str(row.get("id")),
                node_id=node_id,
                slots=int(row.get("slots") or 0),
                kind="finite",
            )
        )
    wanted = None if node_ids is None else {str(item) for item in node_ids}
    facts: list[stage_policy.NodeFacts] = []
    for row in nodes:
        node_id = str(row.get("id"))
        if wanted is not None and node_id not in wanted:
            continue
        facts.append(
            stage_policy.NodeFacts(
                node_id=node_id,
                quota=int(row.get("quota") or 0),
                status=str(row.get("status") or ""),
                quota_revision=int(row.get("quota_revision") or 0),
                reservations=tuple(by_node.get(node_id, ())),
            )
        )
    return facts
