"""SYS11 第三子缺陷的真库验证：执行记录候选必须在删除事务内重验。

审计 `dfc/services/retention.py:368,372-376`：修前候选在事务外 `fetch_all` 读出，随后
直接按这批 id 删子表与父行，候选到删除之间没有重验/重锁（新落一条 `PREPARED` 块、被
pin 钉住、恢复态变 unknown 都拦不住）。修后 `_EXECUTION_RELOCK_SQL` 用同一份谓词 +
`FOR UPDATE` 在事务内重验，只删重验通过（且被本事务锁住）的行。

单测（`tests/unit/test_b5_sys11_retention.py`）用的 `_FakeDb` 只能证明「传给 DELETE 的是
locked」，证明不了 `FOR UPDATE` / `id = ANY(%s)` / `cursor.fetchall()` 在真实 PG 上选出
什么 —— 所以这里补真库断言。
"""

from __future__ import annotations

import datetime as dt

from dfc.common import timeutil
from dfc.services import retention
from dfc.store.pg import Database

import support


def _run_plain(api_db: str, scenario) -> None:
    """只给数据库连接（不需要 HTTP 服务）的场景。"""

    async def _main() -> None:
        db = Database(api_db, name="b5-retention-relock", min_size=1, max_size=1)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


async def _seed_execution(
    db: Database, execution_id: str, *, finalized_at, recovery_state: str = "ready"
) -> None:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, blocks_total, blocks_done, rows_total, steps_done,"
        " steps_total, created_by, flow_owner, recovery_state, finalized_at, workspace_id)"
        " VALUES (%s, 'flow-b5-retention', 'v1', %s, 'finalized', 'manual', %s, %s,"
        " 1, 1, 0, 1, 1, 'u_b5', 'alice', %s, %s, 'ws_test')",
        (
            execution_id,
            f"run-{execution_id}",
            "t" * 32,
            finalized_at - dt.timedelta(minutes=5),
            recovery_state,
            finalized_at,
        ),
    )
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, 's1', 'done', 0, 1)",
        (execution_id, f"step-{execution_id}"),
    )


async def _count(db: Database, sql: str) -> int:
    row = await db.fetch_one(sql, ())
    assert row is not None
    return int(next(iter(row.values())))


def test_finalized_execution_is_deleted_with_its_children(api_db: str) -> None:
    """正向：重验 SQL 在真库上选出到期行，子表先删、父行后删。"""

    async def _scenario(db: Database) -> None:
        now = timeutil.utcnow()
        await _seed_execution(db, "exec-old", finalized_at=now - dt.timedelta(days=100))
        await _seed_execution(db, "exec-new", finalized_at=now - dt.timedelta(days=1))
        budget = retention._GcBudget(batch_size=10, pause_seconds=0.0)

        total = await retention._delete_expired_executions(
            db, now - dt.timedelta(days=30), budget=budget
        )

        assert total == 1
        assert await _count(db, "SELECT count(*) FROM dfc_execution") == 1
        assert (
            await _count(db, "SELECT count(*) FROM dfc_execution WHERE id = 'exec-old'")
            == 0
        )
        assert (
            await _count(db, "SELECT count(*) FROM dfc_execution WHERE id = 'exec-new'")
            == 1
        )
        # 子表：过期执行的步骤跟着删，未到期的原样保留。
        assert await _count(db, "SELECT count(*) FROM dfc_exec_step") == 1
        assert (
            await _count(
                db,
                "SELECT count(*) FROM dfc_exec_step WHERE execution_id = 'exec-new'",
            )
            == 1
        )

    _run_plain(api_db, _scenario)


#: 放宽的候选查询：只保留「已 finalize 且早于 cutoff」，丢掉恢复态/pin/未确认产物等
#: 全部条件 —— 用来模拟「事务外读到候选、之后条件变了」这种修前会误删的情形。
_LOOSE_CANDIDATES_SQL = """
SELECT e.id FROM dfc_execution e
 WHERE e.finalized_at IS NOT NULL
   AND e.finalized_at < %s
 ORDER BY e.finalized_at
 LIMIT %s
"""


def test_relock_rejects_rows_that_stopped_satisfying_the_predicate(
    api_db: str, monkeypatch
) -> None:
    """候选查询通过、真谓词不通过的行必须被事务内重验拦下：一条都不许删。

    「候选确实被选中过」由测试自己用同一份放宽 SQL 断言，避免 `total == 0` 因为
    「候选查询本来就没选中」而变成空断言。
    """

    async def _scenario(db: Database) -> None:
        now = timeutil.utcnow()
        cutoff = now - dt.timedelta(days=30)
        # 到期了，但恢复态已从 ready 变成 blocked_unknown —— 修前的宽候选会被选中，
        # 修后的事务内重验（要求 recovery_state = 'ready'）必须拦下。
        await _seed_execution(
            db,
            "exec-drifted",
            finalized_at=now - dt.timedelta(days=100),
            recovery_state="blocked_unknown",
        )
        monkeypatch.setattr(
            retention, "_EXECUTION_CANDIDATES_SQL", _LOOSE_CANDIDATES_SQL
        )
        selected = await db.fetch_all(_LOOSE_CANDIDATES_SQL, (cutoff, 10))
        assert [row["id"] for row in selected] == ["exec-drifted"]
        budget = retention._GcBudget(batch_size=10, pause_seconds=0.0)

        total = await retention._delete_expired_executions(db, cutoff, budget=budget)

        assert total == 0
        assert await _count(db, "SELECT count(*) FROM dfc_execution") == 1
        assert await _count(db, "SELECT count(*) FROM dfc_exec_step") == 1

    _run_plain(api_db, _scenario)
