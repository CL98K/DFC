"""执行收尾：把 step 结果聚合成 `dfc_execution` 的终态与统计（契约 §9.5、§6.2.2）。

三条不可协商（§10）：
- **事务内禁止 NATS 与源库 IO**：这里只读 `dfc_exec_*` 表、只写 `dfc_execution`，
  聚合与更新放在同一个 PG 事务里，中途绝不碰总线或业务源库。
- **未终结的执行不许伪装成终结**：还有 leased/running 的 step 时只更新计数，
  `status` 保持 running、`finalized_at` 不动。
- **`dfc_exec_chunk` 只读摘要**：块统计只数行，不取载荷（表里本来也没有 payload 列）。
"""

from __future__ import annotations

import logging
from typing import Any

from dfc.common import timeutil
from dfc.services.auth import audit as audit_service

log = logging.getLogger("dfc.runtime.worker.finalize")

#: 执行级状态。契约 §9.5 对外的公开值只有 running/succeeded/failed/stopped，
#: 库内额外保留 lost 作为「可重派」的内部真相（§6.2.2）
EXEC_RUNNING = "running"
EXEC_SUCCEEDED = "succeeded"
EXEC_FAILED = "failed"
EXEC_LOST = "lost"
EXEC_STOPPED = "stopped"

EXEC_TERMINAL_STATUSES = (EXEC_SUCCEEDED, EXEC_FAILED, EXEC_LOST, EXEC_STOPPED)


class FinalizeError(RuntimeError):
    """收尾失败（执行不存在等）。"""


_STEP_AGGREGATE_SQL = """
SELECT count(*)                                                        AS total,
       count(*) FILTER (WHERE status = 'succeeded')                    AS done,
       count(*) FILTER (WHERE status IN ('failed', 'rejected'))        AS failed,
       count(*) FILTER (WHERE status = 'lost')                         AS lost,
       count(*) FILTER (WHERE status = 'cancelled')                    AS cancelled,
       count(*) FILTER (WHERE status IN ('pending', 'leased', 'running')) AS active,
       coalesce(sum(blocks_in), 0)                                     AS blocks_in,
       coalesce(sum(blocks_out), 0)                                    AS blocks_out,
       coalesce(sum(rows), 0)                                          AS rows
  FROM dfc_exec_step
 WHERE execution_id = %s
"""

_CHUNK_AGGREGATE_SQL = """
SELECT count(*) FILTER (WHERE kind IN ('DATA', 'ZERO')) AS data_chunks,
       count(*) FILTER (WHERE kind = 'EOF')             AS eof_chunks,
       coalesce(sum(rows), 0)                           AS chunk_rows
  FROM dfc_exec_chunk
 WHERE execution_id = %s
"""


def decide_status(steps: dict[str, Any], current: str) -> str:
    """按 step 状态决定执行终态（§6.2.2）；活跃 step 还在时绝不终结。"""
    total = int(steps.get("total") or 0)
    if int(steps.get("active") or 0) > 0:
        return EXEC_RUNNING
    if total == 0:
        return current or EXEC_RUNNING
    if int(steps.get("failed") or 0) > 0:
        return EXEC_FAILED
    if int(steps.get("lost") or 0) > 0:
        return EXEC_LOST
    if int(steps.get("cancelled") or 0) > 0:
        return EXEC_STOPPED
    if int(steps.get("done") or 0) == total:
        return EXEC_SUCCEEDED
    return current or EXEC_RUNNING


async def execution_summary(db: Any, execution_id: str) -> dict[str, Any]:
    """只读汇总：执行行 + step 聚合 + 块计数（给收尾与运维排查共用）。"""
    head = await db.fetch_one(
        "SELECT id, status, started_at, stopped_at, finalized_at, blocks_done, rows_total,"
        " steps_done, steps_total, elapsed_ms FROM dfc_execution WHERE id = %s",
        (execution_id,),
    )
    if head is None:
        raise FinalizeError(f"执行不存在：{execution_id}")
    steps = await db.fetch_one(_STEP_AGGREGATE_SQL, (execution_id,)) or {}
    chunks = await db.fetch_one(_CHUNK_AGGREGATE_SQL, (execution_id,)) or {}
    # 块计数键名与 `finalize_execution` 的返回值保持一致（data/eof/rows），
    # 免得调用方拿到两套名字。
    execution = dict(head)
    # 0081 起这两列是 TIMESTAMPTZ；汇总出参仍按契约给 `YYYY-MM-DD HH:MM:SS` 墙钟串。
    for key in ("started_at", "stopped_at"):
        if execution.get(key) is not None:
            execution[key] = timeutil.fmt(execution[key])
    return {
        "execution": execution,
        "steps": dict(steps),
        "chunks": {
            "data": int(chunks.get("data_chunks") or 0),
            "eof": int(chunks.get("eof_chunks") or 0),
            "rows": int(chunks.get("chunk_rows") or 0),
        },
    }


async def finalize_execution(
    db: Any,
    execution_id: str,
    *,
    status: str | None = None,
    trace_id: str = "",
) -> dict[str, Any]:
    """聚合 step 结果并提交执行终态；返回收尾后的执行摘要。

    `status` 显式给值时以它为准（停止意图、外部取消），否则按 step 状态推导。
    """
    # `dfc_execution.started_at/stopped_at` 自迁移 0081 起是 TIMESTAMPTZ：
    # 与 `finalized_at` 一样写 aware 瞬时（会话时区 UTC），不能写 `timeutil.fmt`
    # 的 +08 墙钟串（会话时区 UTC 会把它当成 UTC，整体早 8 小时）。
    now_dt = timeutil.utcnow()

    async with db.transaction() as conn:
        cur = await conn.execute(
            "SELECT status, started_at, elapsed_ms FROM dfc_execution WHERE id = %s FOR UPDATE",
            (execution_id,),
        )
        head = await cur.fetchone()
        if head is None:
            raise FinalizeError(f"执行不存在：{execution_id}")

        cur = await conn.execute(_STEP_AGGREGATE_SQL, (execution_id,))
        steps = dict(await cur.fetchone() or {})
        cur = await conn.execute(_CHUNK_AGGREGATE_SQL, (execution_id,))
        chunks = dict(await cur.fetchone() or {})

        final_status = status or decide_status(steps, str(head["status"] or ""))
        terminal = final_status in EXEC_TERMINAL_STATUSES

        elapsed_ms = int(head["elapsed_ms"] or 0)
        started_raw = head["started_at"]
        if started_raw:
            try:
                delta = timeutil.now() - timeutil.parse(started_raw)
                elapsed_ms = max(0, int(delta.total_seconds() * 1000))
            except (ValueError, TypeError) as exc:  # 格式坏了不能挡住收尾
                log.warning("解析 started_at 失败（%r）：%s", started_raw, exc)
        await conn.execute(
            """
            UPDATE dfc_execution
               SET status = %s,
                   blocks_done = %s,
                   blocks_total = GREATEST(blocks_total, %s),
                   rows_total = %s,
                   steps_done = %s,
                   steps_total = %s,
                   elapsed_ms = %s,
                   stopped_at = CASE WHEN %s THEN %s ELSE stopped_at END,
                   finalized_at = CASE WHEN %s THEN %s ELSE finalized_at END,
                   rev = rev + 1
             WHERE id = %s
            """,
            (
                final_status,
                int(steps.get("blocks_out") or 0),
                int(steps.get("blocks_out") or 0),
                int(steps.get("rows") or 0),
                int(steps.get("done") or 0),
                int(steps.get("total") or 0),
                elapsed_ms,
                terminal,
                now_dt,
                terminal,
                now_dt,
                execution_id,
            ),
        )
        # 执行结束（成功/失败/丢失/停止）：同一事务内把仍打开的更新请求收敛为 finished，
        # 已 adopted 的步骤保留 applied，其余 not_applied 并写入结束原因（设计 :4293）。
        if terminal:
            from dfc.services.exec.resource_update import finish_open_updates

            await finish_open_updates(
                conn,
                execution_id,
                reason=f"execution {final_status}",
                trace_id=trace_id or None,
            )
            # 执行域此前没有审计（D-229）：失败收尾最需要人追，在同一事务补一条
            # execution 级审计。只写状态与错误计数，不写快照、载荷或路径。
            if final_status == EXEC_FAILED:
                await audit_service.record(
                    None,
                    conn=conn,
                    account="",
                    name="",
                    role="system",
                    action="执行失败",
                    target=execution_id,
                    result=audit_service.RESULT_ERROR,
                    trace_id=trace_id or None,
                    target_kind="execution",
                    target_id=execution_id,
                    masked_summary=(
                        f"status={final_status} steps_failed={int(steps.get('failed') or 0)}"
                        f" steps_total={int(steps.get('total') or 0)}"
                    )[: audit_service.SUMMARY_MAX],
                )

    summary = {
        "execution_id": execution_id,
        "status": final_status,
        "steps_total": int(steps.get("total") or 0),
        "steps_done": int(steps.get("done") or 0),
        "blocks_in": int(steps.get("blocks_in") or 0),
        "blocks_done": int(steps.get("blocks_out") or 0),
        "rows_total": int(steps.get("rows") or 0),
        "chunks": {
            "data": int(chunks.get("data_chunks") or 0),
            "eof": int(chunks.get("eof_chunks") or 0),
        },
        "elapsed_ms": elapsed_ms,
        "finalized": terminal,
        "trace_id": trace_id,
    }
    log.info(
        "执行收尾：%s status=%s steps=%s/%s blocks=%s rows=%s",
        execution_id,
        final_status,
        summary["steps_done"],
        summary["steps_total"],
        summary["blocks_done"],
        summary["rows_total"],
    )
    # 血缘回填（§6.3.7）：只在执行真正成功时算一次，静态解析 release 快照 + 包 manifest。
    # 纪律：血缘是旁路产物，任何异常都只告警，绝不能让执行收尾失败。
    if final_status == EXEC_SUCCEEDED:
        try:
            from dfc.services.lineage.writer import backfill_for_execution

            counts = await backfill_for_execution(db, execution_id)
            log.info(
                "血缘回填：执行 %s → release=%s steps=%s fields=%s unknown=%s",
                execution_id,
                counts.get("release_id", ""),
                counts.get("steps", 0),
                counts.get("fields", 0),
                counts.get("unknown", 0),
            )
        except Exception as exc:  # noqa: BLE001 —— 血缘不允许拖垮收尾
            log.warning("血缘回填失败（忽略，不影响执行收尾）：%s: %s", type(exc).__name__, exc)
    return summary
