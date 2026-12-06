"""SYS11（P2）：保留期清理的三处「看不见的失败」。

审计 `docs/impl/full-repository-audit-2026-12-06.md` §14 SYS11 指出三件事，都用隔离的
内存替身锁住（不依赖真实 PostgreSQL）：

1. `dfc/services/retention.py:551-562` 审计归档失败被降级成 `dfc_audit = 0` 继续往下走：
   这一轮于是**看起来成功**——`run_once` 不累加失败轮数、不发 P2 告警、还照样写
   `RESULT_OK` 审计。现在失败留到轮末汇总抛出（`RetentionPassIncomplete`），其余类别
   该删的照删。
2. `:472-481` 发完告警就把 `_failed_passes` 清零，于是「连续失败」永远只显示 3，
   连续 6 轮和连续 3 轮在告警上看不出区别。现在计数器只增不减、成功才清零，告警按
   阈值整数倍（3、6、9…）节流。
3. `:368,372-376` 执行记录候选在事务外读、删子表前不重验也不重锁：候选到删除之间
   状态一变（新落 `PREPARED` 块、被 pin 钉住、恢复态不再是 ready），就会删掉此刻已
   不合格的执行记录的子行。现在事务内先按同一份谓词 `FOR UPDATE` 重验，只删通过者。

真实库上的并发重验用例未跑（UNRUN），见交付报告。
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone
from typing import Any

import pytest

from dfc.services import retention

NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)


def _run(coro):
    return asyncio.run(coro)


@contextlib.asynccontextmanager
async def _guard(db, acquired: bool = True):
    """替掉 advisory lock：单实例守卫在本机没有真实库也要能进主流程。"""
    yield acquired


# ---------------------------------------------------------------------------
# 1) 审计归档失败不能变成 dfc_audit = 0
# ---------------------------------------------------------------------------
def test_audit_archive_failure_is_reported_not_turned_into_zero(monkeypatch):
    """归档失败 ⇒ 整轮按失败上报，且**其余类别照删**（不是静默 0 行）。"""
    days = {"retention_audit_days": 180, "retention_execution_days": 365}
    exec_calls: list[int] = []

    async def fake_retention_days(db):
        return days, {}

    async def fake_budget(db):
        return retention._GcBudget(10, 0.0)

    async def fake_archive(*args, **kwargs):
        raise RuntimeError("模拟：审计归档导出失败（S3 不可达）")

    async def fake_delete_exec(db, cutoff, *, budget):
        exec_calls.append(1)
        return 7

    monkeypatch.setattr(retention.setting_service, "retention_days", fake_retention_days)
    monkeypatch.setattr(retention, "_gc_budget", fake_budget)
    monkeypatch.setattr(retention, "_archive_and_delete_audit", fake_archive)
    monkeypatch.setattr(retention, "_delete_expired_executions", fake_delete_exec)

    with pytest.raises(retention.RetentionPassIncomplete) as caught:
        _run(retention._run_pass(object(), NOW))

    reported = caught.value
    assert [key for key, _exc in reported.failures] == ["dfc_audit"]
    assert isinstance(reported.failures[0][1], RuntimeError)
    # 修前这里是 counts["dfc_audit"] == 0，且异常被吞掉（不抛）。
    assert "dfc_audit" not in reported.counts
    # 审计坏掉不该拖住别的类别：执行记录这一轮仍然清理过。
    assert exec_calls == [1]
    assert reported.counts["dfc_execution"] == 7


def test_clean_pass_still_returns_counts(monkeypatch):
    """反面对照：没失败时不该抛，返回值仍是「表名 → 删除行数」。"""
    days = {"retention_audit_days": 180}

    async def fake_retention_days(db):
        return days, {}

    async def fake_budget(db):
        return retention._GcBudget(10, 0.0)

    async def fake_archive(*args, **kwargs):
        return 3

    monkeypatch.setattr(retention.setting_service, "retention_days", fake_retention_days)
    monkeypatch.setattr(retention, "_gc_budget", fake_budget)
    monkeypatch.setattr(retention, "_archive_and_delete_audit", fake_archive)

    assert _run(retention._run_pass(object(), NOW)) == {"dfc_audit": 3}


# ---------------------------------------------------------------------------
# 2) 连续失败轮数不能被告警清掉
# ---------------------------------------------------------------------------
def test_failed_passes_keep_counting_and_alert_is_throttled(monkeypatch):
    """连续 6 轮失败：告警在 3 和 6 各一次，计数器第 6 轮是 6，成功后归零。"""
    alerts: list[int] = []
    state = {"fail": True}

    async def fake_run_pass(db, moment):
        if state["fail"]:
            raise RuntimeError("模拟：库不可用")
        return {"dfc_exec_log": 1}

    async def fake_alert(db, failures):
        alerts.append(failures)

    async def fake_record(*args, **kwargs):
        return None

    monkeypatch.setattr(retention, "_single_instance_guard", _guard)
    monkeypatch.setattr(retention, "_run_pass", fake_run_pass)
    monkeypatch.setattr(retention, "_raise_failure_alert", fake_alert)
    monkeypatch.setattr(retention.audit_service, "record", fake_record)
    monkeypatch.setattr(retention, "_failed_passes", 0)

    for _ in range(6):
        with pytest.raises(RuntimeError):
            _run(retention.run_once(object()))

    # 修前：告警参数是 [3, 3]（发完就清零），计数器停在 3。
    assert alerts == [3, 6]
    assert retention._failed_passes == 6

    state["fail"] = False
    assert _run(retention.run_once(object())) == {"dfc_exec_log": 1}
    assert retention._failed_passes == 0


# ---------------------------------------------------------------------------
# 3) 候选到删子表之间必须重验并重锁
# ---------------------------------------------------------------------------
class _Cursor:
    def __init__(self, rows: list[dict[str, Any]] | None = None, rowcount: int = -1) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    async def fetchall(self):
        return list(self._rows)


class _TxConn:
    """事务内连接：`_EXECUTION_RELOCK_SQL` 只放行 db.relock 里列出的 id。"""

    def __init__(self, db: "_FakeDb") -> None:
        self._db = db

    async def execute(self, sql: str, params: tuple[Any, ...]):
        if "FOR UPDATE" in sql:
            self._db.relock_sqls.append(sql)
            allowed = [row_id for row_id in params[1] if row_id in self._db.still_valid]
            return _Cursor([{"id": row_id} for row_id in allowed])
        self._db.deletes.append((sql, params[0]))
        return _Cursor(rowcount=1 if sql.startswith("DELETE FROM dfc_execution ") else 0)


class _FakeDb:
    def __init__(self, candidates: list[dict[str, Any]], still_valid: set[int]) -> None:
        self._batches = [candidates, []]
        self.still_valid = still_valid
        self.relock_sqls: list[str] = []
        self.deletes: list[tuple[str, list[int]]] = []

    async def fetch_all(self, sql: str, params: tuple[Any, ...]):
        return self._batches.pop(0) if self._batches else []

    @contextlib.asynccontextmanager
    async def transaction(self):
        yield _TxConn(self)


def test_candidates_are_revalidated_inside_the_delete_transaction(caplog):
    """候选 [1, 2]，但事务内重验只有 1 仍合格 ⇒ 子表与父表都只删 1。"""
    db = _FakeDb([{"id": 1}, {"id": 2}], still_valid={1})
    budget = retention._GcBudget(2, 0.0)

    with caplog.at_level("INFO"):
        total = _run(retention._delete_expired_executions(db, NOW, budget=budget))

    assert total == 1
    assert db.relock_sqls, "事务内必须跑重验语句"
    # 修前：子表与父表都收到 [1, 2]，2 的子行被删掉而父行还在。
    assert db.deletes, "应当有删除语句"
    for sql, ids in db.deletes:
        assert ids == [1], (sql, ids)
    assert any("重验" in record.getMessage() for record in caplog.records)


def test_all_candidates_invalid_means_no_delete_at_all():
    """候选全部失效 ⇒ 这一批一行都不删（下一轮重选），不是「删一半」。"""
    db = _FakeDb([{"id": 1}, {"id": 2}], still_valid=set())
    budget = retention._GcBudget(2, 0.0)

    total = _run(retention._delete_expired_executions(db, NOW, budget=budget))

    assert total == 0
    assert db.deletes == []
