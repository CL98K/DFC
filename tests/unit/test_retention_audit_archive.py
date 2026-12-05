"""A12（P1）：审计归档必须保存完整当前事件列，确认持久化后才删除原行。

设计依据 `docs/impl/design-sync-20261205.md` 第 3 节 A12：`dfc_audit` 归档若只
SELECT 旧十列就删原行，新增的 `trace_id` / `workspace_id` / `target_kind` /
`target_id` / 版本号 / 摘要 / 原始输入帧会随删除永久丢失。这里用**隔离的内存
DB 替身**锁住三条行为（不依赖真实 PostgreSQL）：

1. 归档行键集合等于审计表当前全列，且新增列的值真实写入 JSONL；
2. 归档行缺任一列时立即失败，既不写盘也不删除原行；
3. 删除语句影响行数与归档行数不符时，显式事务回滚，原行保留。

真实库上的归档/恢复演练未跑（UNRUN），见交付报告。
"""

from __future__ import annotations

import base64
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

import support

from dfc.common import timeutil
from dfc.services import retention

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=180)
ANCIENT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
CHANGE_SUMMARY = {"status": "active", "revision": 4}
RAW_FRAME = b"\x00\x01raw-frame\xff"


def _row(row_id: int, **overrides: Any) -> dict[str, Any]:
    """按审计表当前 19 列造一行；overrides 用来覆盖/删除单列。"""
    row: dict[str, Any] = {
        "id": row_id,
        "ts": ANCIENT + timedelta(seconds=row_id),
        "user_id": f"u-{row_id}",
        "account": "alice",
        "name": "爱丽丝",
        "role": "normal",
        "action": "user.update",
        "target": f"user:{row_id}",
        "result": "ok",
        "ip": "127.0.0.1",
        "trace_id": "trace-a12",
        "workspace_id": "ws-a12",
        "target_kind": "user",
        "target_id": f"u-{row_id}",
        "before_revision": 3,
        "after_revision": 4,
        "masked_summary": "修改账号状态",
        "change_summary": dict(CHANGE_SUMMARY),
        "input_frame": RAW_FRAME,
    }
    row.update(overrides)
    for column in overrides:
        if overrides[column] is _MISSING:
            row.pop(column, None)
    return row


_MISSING = object()


class _Cursor:
    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount


class _FakeConn:
    def __init__(self, db: "_FakeDb") -> None:
        self._db = db

    async def execute(self, sql: str, params: tuple[Any, ...]) -> _Cursor:
        assert "DELETE FROM dfc_audit" in sql, sql
        self._db.delete_sqls.append(sql)
        ids = set(params[0])
        before = self._db.rows
        self._db.rows = [row for row in before if row["id"] not in ids]
        if self._db.forced_rowcount is not None:
            removed = self._db.forced_rowcount
        else:
            removed = len(before) - len(self._db.rows)
        return _Cursor(removed)


class _FakeDb:
    """只实现本函数用到的 fetch_all / transaction；删除走显式事务快照回滚。"""

    def __init__(self, rows: list[dict[str, Any]], *, forced_rowcount: int | None = None):
        self.rows = [dict(row) for row in rows]
        self.forced_rowcount = forced_rowcount
        self.select_sqls: list[str] = []
        self.delete_sqls: list[str] = []
        self.transactions = 0
        self.rolled_back = False

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cutoff, limit = params
        self.select_sqls.append(sql)
        matched = [dict(row) for row in self.rows if row["ts"] < cutoff]
        matched.sort(key=lambda row: row["id"])
        return matched[:limit]

    @asynccontextmanager
    async def transaction(self):
        self.transactions += 1
        snapshot = [dict(row) for row in self.rows]
        try:
            yield _FakeConn(self)
        except BaseException:
            self.rows = snapshot
            self.rolled_back = True
            raise


def _archive_lines(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_archive_covers_every_current_audit_column(monkeypatch, tmp_path: Path) -> None:
    """新增空间/事件列必须原值进归档；SELECT 是显式全列而不是 `*`。"""
    path = tmp_path / "dfc_audit-20261205.jsonl"
    monkeypatch.setattr(retention, "_archive_path", lambda table, now: path)
    db = _FakeDb([_row(1), _row(2)])

    removed = support.run(
        lambda: retention._archive_and_delete_audit(db, CUTOFF, now=NOW)
    )

    assert removed == 2
    assert db.rows == []
    assert db.transactions == 1
    assert len(db.select_sqls) == 1
    sql = db.select_sqls[0]
    assert "*" not in sql, sql
    for column in retention.AUDIT_ARCHIVE_COLUMNS:
        assert column in sql, (column, sql)

    archived = _archive_lines(path)
    assert len(archived) == 2
    assert set(archived[0]) == set(retention.AUDIT_ARCHIVE_COLUMNS)
    first = archived[0]
    assert first["id"] == 1
    assert first["trace_id"] == "trace-a12"
    assert first["workspace_id"] == "ws-a12"
    assert first["target_kind"] == "user"
    assert first["target_id"] == "u-1"
    assert first["before_revision"] == 3
    assert first["after_revision"] == 4
    assert first["masked_summary"] == "修改账号状态"
    assert first["change_summary"] == CHANGE_SUMMARY
    # bytea 用可还原的 base64 信封，不能退化成 "b'...'"
    assert first["input_frame"] == {
        "encoding": "base64",
        "data": base64.b64encode(RAW_FRAME).decode("ascii"),
    }
    # ts 归一成契约时间串，保持归档历史形状
    assert first["ts"] == timeutil.fmt(ANCIENT + timedelta(seconds=1))


def test_missing_column_fails_before_write_and_delete(monkeypatch, tmp_path: Path) -> None:
    """归档行缺列即失败：不写盘、不删除，原行完整保留。"""
    path = tmp_path / "dfc_audit-20261205.jsonl"
    monkeypatch.setattr(retention, "_archive_path", lambda table, now: path)
    broken = _row(1, workspace_id=_MISSING)
    db = _FakeDb([broken])

    with pytest.raises(retention.AuditArchiveError, match="缺列"):
        support.run(lambda: retention._archive_and_delete_audit(db, CUTOFF, now=NOW))

    assert db.transactions == 0, "缺列必须在进入删除事务前失败"
    assert db.delete_sqls == []
    assert db.rows == [broken]
    assert not path.exists(), "缺列时不应写出半截归档"


def test_partial_archive_tail_refuses_to_append_and_delete(
    monkeypatch, tmp_path: Path
) -> None:
    """旧归档尾部是半行 JSON 时拒绝追加：不写坏文件，也不删除原行。"""
    path = tmp_path / "dfc_audit-20261205.jsonl"
    path.write_bytes(b'{"id": 99, "ts": "2026-01-0')  # 上次写盘中断留下的半行
    monkeypatch.setattr(retention, "_archive_path", lambda table, now: path)
    original = [_row(1)]
    db = _FakeDb(original)

    with pytest.raises(retention.AuditArchiveError, match="尾部"):
        support.run(lambda: retention._archive_and_delete_audit(db, CUTOFF, now=NOW))

    assert db.transactions == 0
    assert db.rows == original
    assert path.read_bytes() == b'{"id": 99, "ts": "2026-01-0'


def test_delete_rowcount_mismatch_rolls_back_and_keeps_rows(
    monkeypatch, tmp_path: Path
) -> None:
    """删除影响行数与归档行数不符：显式事务回滚，原行保留供下一轮重试。"""
    path = tmp_path / "dfc_audit-20261205.jsonl"
    monkeypatch.setattr(retention, "_archive_path", lambda table, now: path)
    original = [_row(1), _row(2)]
    # 模拟 DELETE 实际动了行、但驱动报告 0 行：必须回滚而不是「少删算了」
    db = _FakeDb(original, forced_rowcount=0)

    with pytest.raises(retention.AuditArchiveError, match="不一致"):
        support.run(lambda: retention._archive_and_delete_audit(db, CUTOFF, now=NOW))

    assert db.transactions == 1
    assert db.rolled_back is True
    assert db.rows == original, "回滚后过期行必须仍在库里"
    # 归档先于删除，允许留下重复行；下次重试宁可重复归档，不可少归档后删除
    assert len(_archive_lines(path)) == 2
