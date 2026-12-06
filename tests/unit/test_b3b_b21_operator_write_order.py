"""B21：算子版本的「先提交、后落文件」与 `latest_version` 的 CAS/行锁。

审计依据 `docs/impl/full-repository-audit-2026-12-06.md:216`：

- `operator.py:1614` 在 DB 提交前写 code 文件 → 事务回滚会留下库里并不存在的版本副本，
  而且这份副本还会在后续试算里被当成「文件已存在」盖掉真正的代码；
- `:1682,1704,1746,1768` 更新读头不锁、`latest+1` 插入后没有头行 CAS → 并发 PUT 会先
  暴露唯一约束错误（500）而不是契约的 409 `operator.version_conflict`。

这些用例不连真库：事务连接的语义（`execute` 返回 rowcount 或游标）用假连接表达，
断言的是**执行了哪些 SQL、以什么顺序/条件**，而不是协议层的返回值。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from psycopg import errors as pg_errors

from dfc.common.errors import ApiError
from dfc.services.operator import operator as svc


class _Cursor:
    """psycopg 游标的最小替身：**不是 int**，行数只在 `rowcount` 上。

    真实事务里 `await conn.execute(...)` 给的是游标对象，所以 `cursor != 1` 恒真；
    假实现若直接回 int，「把 execute 的返回值当受影响行数」这种错误在单测里永远
    看不见（B09/B21 各踩过一次，都是集成测试才暴露）。
    """

    def __init__(self, count: int = 1, row: dict[str, Any] | None = None, rows=None):
        self.rowcount = count
        self.row = row
        self.rows = list(rows or [])

    async def fetchone(self):
        return self.row

    async def fetchall(self):
        return list(self.rows)


class _FakeConn:
    """按 SQL 前缀回答；`executed` 记录 (sql, params) 供断言。"""

    def __init__(
        self,
        *,
        head: dict[str, Any] | None = None,
        previous: dict[str, Any] | None = None,
        taken: dict[str, Any] | None = None,
        raise_unique: bool = False,
        head_update_affected: int = 1,
    ) -> None:
        self.head = head
        self.previous = previous
        self.taken = taken
        self.raise_unique = raise_unique
        self.head_update_affected = head_update_affected
        self.executed: list[tuple[str, tuple]] = []

    async def execute(self, sql: str, params=()):
        self.executed.append((sql, tuple(params or ())))
        flat = " ".join(sql.split())
        if flat.startswith("SELECT op FROM dfc_operator"):
            return _Cursor(1, row=self.taken)
        if flat.startswith("SELECT workspace_id FROM dfc_operator"):
            return _Cursor(1, row={"workspace_id": "ws_test"})
        if flat.startswith("SELECT op, owner, display_name"):
            return _Cursor(1, row=self.head)
        if flat.startswith("SELECT form, rows_effect, params_json"):
            return _Cursor(1, row=self.previous)
        if flat.startswith("INSERT INTO dfc_operator_version") and self.raise_unique:
            raise pg_errors.UniqueViolation()
        if flat.startswith("UPDATE dfc_operator"):
            return _Cursor(self.head_update_affected)
        return _Cursor(1)

    def statements(self, needle: str) -> list[str]:
        return [sql for sql, _p in self.executed if needle in " ".join(sql.split())]

    def cursor(self):
        """psycopg 口径：事务里的连接只能开游标，行数在 `cursor.rowcount`。

        `dfc/store/pg.py:83-87` 的 `transaction()` 直接产出 psycopg 连接，因此真实
        代码必须 `async with conn.cursor() as cursor: await cursor.execute(...)` 再读
        `cursor.rowcount`。假连接不提供这个入口，就会让「直接比对 execute 返回值」
        这类错误在单测里永远跑不红（B09/B21 各出过一次）。
        """
        return _FakeCursorCtx(self)


class _FakeCursorCtx:
    def __init__(self, conn: _FakeConn) -> None:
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


def _user() -> dict[str, Any]:
    return {"id": "u1", "account": "tester", "role": "super"}


def _create_body() -> dict[str, Any]:
    return {
        "op_name": "amount_conv",
        "name": "金额换算",
        "code": "def value(row, params):\n    return row['a']\n",
        "form": "value",
        "rows_effect": "one_to_one",
        "doc": "把金额换算一下",
        "params": {"factor": {"type": "float", "default": 1}},
        "input_spec": {"fields": [{"name": "a", "type": "int"}]},
        "output_spec": {"fields": [{"name": "b", "type": "int"}]},
        "workspace_id": "ws_test",
        "category_id": "cat_test",
    }


def _update_body(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "base_version": 1,
        "code": "def value(row, params):\n    return row['a']\n",
        "form": "value",
        "rows_effect": "one_to_one",
        "input_spec": {"fields": [{"name": "a", "type": "int"}]},
        "output_spec": {"fields": [{"name": "b", "type": "int"}]},
    }
    body.update(overrides)
    return body


def _head() -> dict[str, Any]:
    return {
        "op": "u.tester.amount_conv",
        "owner": "u1",
        "display_name": "金额换算",
        "latest_version": 1,
        "deleted_at": None,
        "workspace_id": "ws_test",
        "category_id": "cat_test",
    }


def _previous() -> dict[str, Any]:
    return {
        "form": "value",
        "rows_effect": "one_to_one",
        "params_json": {"factor": {"type": "float", "default": 1}},
        "doc": "把金额换算一下",
        "code": "def value(row, params):\n    return row['a']\n",
        "input_schema": {"fields": [{"name": "a", "type": "int"}]},
        "output_schema": {"fields": [{"name": "b", "type": "int"}]},
    }


@pytest.fixture(autouse=True)
def _patched(monkeypatch):
    """把空间判定与审计换成常量：这里只关心写文件的时机与读头的条件。"""

    async def _workspace_for_write(conn, user, body):
        return ("ws_test", "cat_test")

    async def _visible(conn, user, workspace_id):
        return True

    async def _no_audit(**_kwargs):
        return None

    monkeypatch.setattr(svc, "_workspace_for_write", _workspace_for_write)
    monkeypatch.setattr(svc, "_workspace_visible", _visible)
    monkeypatch.setattr(svc.audit_service, "record_for", _no_audit)


def _forbid_write_code(monkeypatch) -> None:
    def _boom(*_a, **_k):
        raise AssertionError("创建/修改版本不应在事务提交路径里落盘 code 文件（审计 B21）")

    monkeypatch.setattr(svc, "_write_code", _boom)


def test_create_does_not_materialise_code_inside_transaction(monkeypatch) -> None:
    _forbid_write_code(monkeypatch)
    conn = _FakeConn(taken=None)
    status, payload = asyncio.run(svc.create_operator(conn, _user(), _create_body()))
    assert status == 201, payload
    assert payload["version"] == "v1"


def test_update_does_not_materialise_code_inside_transaction(monkeypatch) -> None:
    _forbid_write_code(monkeypatch)
    conn = _FakeConn(head=_head(), previous=_previous())
    status, payload = asyncio.run(
        svc.update_operator(conn, _user(), "u.tester.amount_conv", _update_body())
    )
    assert status == 200, payload
    assert payload["version"] == "v2"


def test_update_locks_operator_head() -> None:
    conn = _FakeConn(head=_head(), previous=_previous())
    asyncio.run(svc.update_operator(conn, _user(), "u.tester.amount_conv", _update_body()))
    heads = [sql for sql in conn.statements("FROM dfc_operator") if "latest_version" in sql]
    assert heads, "没有读到头行"
    assert any("FOR UPDATE" in " ".join(sql.split()) for sql in heads), (
        "读 latest_version 时必须锁住头行，否则两个同 base_version 的 PUT 会插出同一个版本号："
        + repr(heads)
    )


def test_update_cas_on_latest_version() -> None:
    conn = _FakeConn(head=_head(), previous=_previous())
    asyncio.run(svc.update_operator(conn, _user(), "u.tester.amount_conv", _update_body()))
    updates = conn.statements("UPDATE dfc_operator")
    assert updates, "没有写头行"
    assert any("latest_version = %s" in " ".join(sql.split()) and "AND latest_version" in " ".join(sql.split()) for sql in updates), (
        "头行写入必须带基线 CAS：" + repr(updates)
    )


def test_update_head_cas_miss_is_conflict() -> None:
    conn = _FakeConn(head=_head(), previous=_previous(), head_update_affected=0)
    with pytest.raises(ApiError) as info:
        asyncio.run(svc.update_operator(conn, _user(), "u.tester.amount_conv", _update_body()))
    assert info.value.err == "operator.version_conflict", info.value.err


def test_update_maps_unique_violation_to_conflict() -> None:
    conn = _FakeConn(head=_head(), previous=_previous(), raise_unique=True)
    with pytest.raises(ApiError) as info:
        asyncio.run(svc.update_operator(conn, _user(), "u.tester.amount_conv", _update_body()))
    assert info.value.err == "operator.version_conflict", info.value.err
