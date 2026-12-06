"""O07 回归：SQL keyset 分页必须用全部键列（含 tie-breaker）、游标列必须可投影、
探测语句超时必须跟随更短预算。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O07）：

- `sql.py:395-421,314-324`：`spec.order_by` 只声明了复合/非唯一键的一部分时，续读谓词
  `WHERE (a) > (x)` 会跳过 `a=x` 的其余行 —— 静默丢数据。复合键必须用**全部键列**
  （缺的键列按主键补齐成 tie-breaker），否则「可从任意块续读」的承诺是假的。
- `sql.py:690-695`：`_key_of` 用 `record.get(field)`，投影里没有游标列时静默得到
  `None`，下一页 `WHERE (id) > (None)` 会把整段读成空。缺列必须**明确拒绝**。
- `sql.py:802,902-914`：连接级 `statement_timeout` / `read_timeout` 被抬到
  `max(query_timeout, 30)`，而探测预算是 `query_timeout`（默认 10s）—— 下限大于预算，
  探测会挂到 30s 才失败。探测必须在自己的作用域里按探测预算计时，且不得抬高读预算。

全部用隔离假驱动：不 import psycopg / pymysql，不连真实库。
"""

from __future__ import annotations

import contextlib
from typing import Any, Iterator

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    ColumnMeta,
    ConnError,
    ReadSpec,
    TableMeta,
)
from dfc.runtime.connectors.sql import PostgresConnector


def _schema(*names: str) -> RowSchema:
    return RowSchema.from_fields(
        [
            {
                "field_id": name,
                "name": name,
                "nullable": True,
                "missing": False,
                "type": {"kind": "int64"},
            }
            for name in names
        ]
    )


def _where_columns(sql: str) -> list[str]:
    """从续读谓词里取排序列：`WHERE ("a", "b") > (%s, %s)` → `["a", "b"]`。"""
    marker = " WHERE ("
    if marker not in sql:
        return []
    body = sql.split(marker, 1)[1].split(") >", 1)[0]
    return [part.strip().strip('"') for part in body.split(",")]


class _PagingConn(PostgresConnector):
    """有主键的替身：按 `WHERE (cols) > (params)` 真做元组比较，能复现丢行。"""

    def __init__(self, rows: list[dict[str, Any]], primary_key: tuple[str, ...]) -> None:
        super().__init__()
        self.primary_key = tuple(primary_key)
        self.columns_meta = [
            ColumnMeta(
                name=name,
                type="integer",
                nullable=False,
                key="pk" if name in self.primary_key else "",
            )
            for name in rows[0]
        ]
        self.table_rows = list(rows)
        self.queries: list[tuple[str, list[Any]]] = []
        self._conn = object()

    def describe_table(self, schema: str, table: str) -> TableMeta:  # noqa: ARG002
        return TableMeta(
            schema="s",
            name="t",
            primary_key=list(self.primary_key),
            columns=self.columns_meta,
        )

    def _query_full(
        self, conn: Any, sql: str, params: list[Any]  # noqa: ARG002
    ) -> tuple[list[Any], list[str], list[Any]]:
        self.queries.append((sql, list(params)))
        names = [column.name for column in self.columns_meta]
        pool = self.table_rows
        columns = _where_columns(sql)
        if columns and params:
            pool = [
                row
                for row in pool
                if tuple(row[name] for name in columns) > tuple(params)
            ]
        limit = int(sql.rsplit("LIMIT", 1)[1].strip())
        picked = pool[:limit]
        description = [(name, 23, None, None, None, None, None) for name in names]
        return (
            [tuple(row[name] for name in names) for row in picked],
            names,
            description,
        )


def test_composite_key_pages_over_every_key_column() -> None:
    """`order_by=["a"]` + 主键 (a,b)：必须用 (a,b) 分页，不能跳过同 a 的其它行。"""
    rows = [
        {"a": 1, "b": 1},
        {"a": 1, "b": 2},
        {"a": 2, "b": 1},
        {"a": 2, "b": 2},
    ]
    connector = _PagingConn(rows, ("a", "b"))
    spec = ReadSpec(
        schema="s", table="t", columns=[], order_by=["a"], block_rows=1, row_schema=_schema("a", "b")
    )

    chunks = list(connector.read_chunks(spec))
    data = [chunk for chunk in chunks if chunk.kind == CHUNK_KIND_DATA]
    seen = [(row["a"], row["b"]) for chunk in data for row in chunk.rows]

    assert chunks[-1].kind == CHUNK_KIND_EOF
    assert seen == [(1, 1), (1, 2), (2, 1), (2, 2)], f"复合键必须用全部键列翻页，实际读到 {seen}"
    assert len(set(seen)) == 4, "不得重复读同一行"
    cursor_params = [params for sql, params in connector.queries if params]
    assert all(len(params) == 2 for params in cursor_params), (
        f"续读谓词必须带上全部键列，实际参数 {cursor_params}"
    )


def test_keyset_without_declared_order_appends_primary_key_tiebreak() -> None:
    """未声明 order_by 时同样按主键整列建序（既有行为不能回退）。"""
    rows = [{"a": 1, "b": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 1}]
    connector = _PagingConn(rows, ("a", "b"))
    spec = ReadSpec(schema="s", table="t", columns=[], block_rows=1, row_schema=_schema("a", "b"))

    chunks = list(connector.read_chunks(spec))
    seen = [
        (row["a"], row["b"]) for chunk in chunks if chunk.kind == CHUNK_KIND_DATA for row in chunk.rows
    ]

    assert seen == [(1, 1), (1, 2), (2, 1)]


def test_projection_missing_cursor_column_is_rejected() -> None:
    """投影里没有游标列 → 明确拒绝（否则续读位点变 None，下一页读成空）。"""
    connector = _PagingConn([{"id": 1, "value": 2}], ("id",))
    spec = ReadSpec(
        schema="s", table="t", columns=["value"], block_rows=10, row_schema=_schema("value")
    )

    with pytest.raises(ConnError) as excinfo:
        list(connector.read_chunks(spec))

    assert excinfo.value.kind == "bad_request", excinfo.value.kind
    assert "id" in str(excinfo.value), str(excinfo.value)
    assert connector.queries == [], "缺游标列应在发 SQL 之前就拒绝"


class _FakeCur:
    def __init__(self, log: list[tuple[str, Any]]) -> None:
        self._log = log
        self.description: list[Any] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self._log.append((sql, params))

    def fetchone(self) -> tuple[int]:
        return (1,)

    def fetchall(self) -> list[tuple[int]]:
        return [(1,)]

    def close(self) -> None:
        pass


class _FakeProbeConn:
    def __init__(self) -> None:
        self.log: list[tuple[str, Any]] = []

    def cursor(self, name: str | None = None) -> _FakeCur:  # noqa: ARG002
        return _FakeCur(self.log)

    @contextlib.contextmanager
    def transaction(self) -> Iterator["_FakeProbeConn"]:
        self.log.append(("BEGIN", None))
        try:
            yield self
        finally:
            self.log.append(("COMMIT", None))

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class _ProbeConnector(PostgresConnector):
    """探测路径替身：连接级语句超时是读预算，探测必须自己收紧到探测预算。"""

    def __init__(self, query_timeout: int) -> None:
        super().__init__()
        self.query_timeout = query_timeout
        self.conn = _FakeProbeConn()
        self._conn = self.conn

    def _open(self) -> Any:  # 不走 psycopg
        return self.conn

    def _version(self, cur: Any) -> str:  # noqa: ARG002
        return "16.0"

    def _metadata_tables_sql(self, schema: str | None) -> tuple[str, list[Any]]:  # noqa: ARG002
        return ("SELECT nspname FROM pg_namespace", [])


def test_probe_statement_timeout_follows_the_shorter_budget() -> None:
    """探测预算 5s：探测语句必须按 5000ms 计时，而不是被 30s 下限拖长。"""
    connector = _ProbeConnector(query_timeout=5)

    result = connector.probe()

    assert result.ok is True
    sent = [(sql, params) for sql, params in connector.conn.log]
    budget = [(sql, params) for sql, params in sent if "statement_timeout" in sql]
    assert budget, f"探测必须显式收紧语句超时，实际语句 {[sql for sql, _ in sent]}"
    assert budget[0][1] == [5000] or budget[0][1] == (5000,), (
        f"探测语句超时必须等于探测预算 5000ms，实际 {budget[0][1]}"
    )
    order = [sql for sql, _ in sent]
    assert order.index(budget[0][0]) < order.index("SELECT 1"), "必须在探测语句之前收紧"
    assert "BEGIN" in order[0] or order.index("BEGIN") < order.index(budget[0][0])
