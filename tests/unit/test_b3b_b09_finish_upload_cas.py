"""B09：`finish_upload` 只对「预期 state/revision」生效。

审计依据 `docs/impl/full-repository-audit-2026-12-06.md:204`：

- `file_input.py:505-563` 的 finish **不按预期 state/revision 做 CAS**，而是先
  `part.replace(target)` 落内容，再无条件 `state=uploaded`：并发 `complete/delete` 或
  DB 失败都能把冻结字节覆盖、把状态倒退（`deleted` 又被写回 `uploaded`）；
- 内容替换失败时状态照样被改掉，客户端从此看不到可重试的 `uploaded` 状态。

用例用假事务连接表达「SQL 执行顺序 + 影响行数 + 提交/回滚」，断言的是契约行为：
**先 CAS（带 state 与 rev 条件）、再落内容、失败回滚且不留残状态**。
"""

from __future__ import annotations

import asyncio
import pathlib
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.services.meta import file_input as fi

INPUT_ID = "fi_0123456789abcdef0123456789abcdef"
DS_ID = "ds_test"
DATA = b"id,name\n1,one\n"
DIGEST = "9f2c0d3b1a5e4f60718293a4b5c6d7e8"


class _Tx:
    def __init__(self, conn, log) -> None:
        self.conn = conn
        self.log = log

    async def __aenter__(self):
        self.log.append(("begin",))
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        self.log.append(("rollback" if exc_type is not None else "commit",))
        return False


class _SqlResult:
    """psycopg 游标的最小替身：**不是 int**，行数只在 `rowcount` 上。

    真实事务里 `await conn.execute(...)` 返回游标对象，`cursor != 1` 恒真；假实现
    若回 int，「把返回值当受影响行数」的错误在单测里就永远跑不红。
    """

    def __init__(self, count: int) -> None:
        self.rowcount = count


class _Conn:
    def __init__(self, affected: int, log) -> None:
        self.affected = affected
        self.log = log
        self.on_execute = None

    async def execute(self, sql: str, params=()):
        self.log.append(("sql", " ".join(sql.split()), tuple(params or ())))
        if self.on_execute is not None:
            self.on_execute(" ".join(sql.split()))
        return _SqlResult(self.affected)

    def cursor(self):
        """psycopg 口径：行数在游标的 `rowcount` 上（`dfc/store/pg.py:106-123`）。

        真实事务里 `conn` 是 psycopg 连接，`await conn.execute(...)` 返回游标；假连接
        若直接回 int，就会让「拿返回值当行数」的错误在单测里看不见。
        """
        return _CursorCtx(self)


class _CursorCtx:
    def __init__(self, conn: _Conn) -> None:
        self.conn = conn
        self.rowcount = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def execute(self, sql: str, params=()):
        result = await self.conn.execute(sql, params)
        self.rowcount = int(getattr(result, "rowcount", 0) or 0)
        return result


class _Db:
    def __init__(self, affected: int = 1) -> None:
        self.log: list[tuple[Any, ...]] = []
        self.conn = _Conn(affected, self.log)

    def transaction(self) -> _Tx:
        return _Tx(self.conn, self.log)


@pytest.fixture()
def paths(tmp_path, monkeypatch):
    target = tmp_path / "inputs" / INPUT_ID / "content.bin"
    part = tmp_path / "inputs" / INPUT_ID / "content.part"
    part.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(fi, "content_path", lambda _id: target)
    monkeypatch.setattr(fi, "upload_path", lambda _id: part)
    return target, part


@pytest.fixture(autouse=True)
def _stub_row(monkeypatch):
    row = {
        "id": INPUT_ID,
        "ds_id": DS_ID,
        "state": fi.STATE_STAGING,
        "rev": 7,
        "byte_size": len(DATA),
        "sha256": DIGEST,
        "storage_ref": "file_inputs/x/content.bin",
    }

    async def _require(_db, _ds_id, _input_id):
        return dict(row)

    async def _object(_db, _row):
        return {"ok": True}

    monkeypatch.setattr(fi, "_require_input", _require)
    monkeypatch.setattr(fi, "_object", _object)


def _finish(db):
    return asyncio.run(
        fi.finish_upload(db, ds_id=DS_ID, input_id=INPUT_ID, written=len(DATA), digest=DIGEST)
    )


def test_finish_cas_includes_expected_state_and_rev(paths) -> None:
    target, part = paths
    part.write_bytes(DATA)
    db = _Db()
    _finish(db)
    sqls = [entry[1] for entry in db.log if entry[0] == "sql"]
    assert sqls, "没有写库"
    update = next(sql for sql in sqls if sql.startswith("UPDATE dfc_file_input"))
    assert "AND state = %s" in update and "AND rev = %s" in update, (
        "收尾必须是对「预期 state/rev」的条件更新，否则并发 delete/complete 会被覆盖："
        + update
    )
    params = next(entry[2] for entry in db.log if entry[0] == "sql")
    assert fi.STATE_STAGING in params and 7 in params, params
    assert target.exists() and target.read_bytes() == DATA


def test_finish_replaces_content_only_after_cas(paths, monkeypatch) -> None:
    target, part = paths
    part.write_bytes(DATA)
    order: list[str] = []
    real_replace = pathlib.Path.replace

    def _record(self, dst):
        order.append("replace")
        return real_replace(self, dst)

    monkeypatch.setattr(pathlib.Path, "replace", _record)
    db = _Db()
    db.conn.on_execute = lambda _sql: order.append("sql")
    _finish(db)
    assert order == ["sql", "replace"], (
        "必须先按预期 state/rev 占住这一行，再把内容落到 content.bin；实际顺序：" + repr(order)
    )
    assert target.exists(), "内容没落到 content.bin"


def test_finish_cas_miss_is_conflict_and_keeps_state(paths) -> None:
    target, part = paths
    part.write_bytes(DATA)
    db = _Db(affected=0)
    with pytest.raises(ApiError) as info:
        _finish(db)
    assert info.value.err == "file_input.state_conflict", info.value.err
    assert ("rollback",) in db.log, "CAS 没命中必须回滚，不能把状态写成 uploaded"
    assert "commit" not in [entry[0] for entry in db.log]
    assert not target.exists(), "CAS 没命中却已经动了 content.bin"


def test_finish_content_replace_failure_rolls_back(paths, monkeypatch) -> None:
    target, part = paths
    part.write_bytes(DATA)

    def _boom(self, _dst):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(pathlib.Path, "replace", _boom)
    db = _Db()
    # 错误码表（`dfc/common/errors.py`）不在本批写域：不新增 `file_input.write_failed`，
    # 落盘异常原样抛出 → 事务回滚 + 框架 500。
    with pytest.raises(OSError):
        _finish(db)
    assert ("rollback",) in db.log, "内容落盘失败必须回滚，状态留在可重试的那一档"
    assert "commit" not in [entry[0] for entry in db.log]
