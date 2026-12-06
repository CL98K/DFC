"""SQL connector 三处 P1 的单元测试（设计审计 A01 / A02 / A04）。

对应 `docs/impl/design-sync-20261205.md` §3 与接口契约「写回」：

- **A01** `update_columns` 是必填项、可为空数组：空数组 = 插入新键、已有键一律保留；
  未给 = 缺必填项，直接拒绝。旧实现 `spec.update_columns or columns` 会把两者都当成
  「更新所有已映射非键列」，运维以为只改一列、实际覆盖整行。
- **A02** 没有可靠全序（无主键 / 无经校验的唯一排序列）时不得用无 ORDER BY 的
  LIMIT/OFFSET 分页：整表单次流式扫描、读到游标尾才产出 EOF（设计 §:91）。资源刷新
  只认 EOF 为「整表读完」的凭据，缺 EOF 的块流一次都不许定版。
- **A04** 写回缺字段 ≠ 显式 NULL：缺字段是可定位的失败，只有映射里真有这个键且值
  为 `None` 才按显式 NULL 写出（键列 NULL 仍拒绝）。

全部用隔离假驱动：不 import psycopg / pymysql，不连真实 PostgreSQL / MySQL，
不读凭据、不起子进程。
"""

from __future__ import annotations

import contextlib
from typing import Any, Iterator

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    Chunk,
    ColumnMeta,
    ConnError,
    ReadSpec,
    TableMeta,
    WriteSpec,
    eof_chunk,
)
from dfc.runtime.connectors.sql import MySQLConnector, PostgresConnector
from dfc.runtime.resources import refresh as refresh_mod
from dfc.runtime.resources.store import ResourceError


# ----------------------------------------------------------------------
# 隔离假驱动：只提供 connector 真正调用的那几个方法
# ----------------------------------------------------------------------
class _FakeStream:
    """服务端游标的替身：`execute` + `fetchmany` + `description`。"""

    def __init__(self, names: list[str], rows: list[tuple[Any, ...]]) -> None:
        self._names = names
        self._rows = rows
        self._pos = 0
        self.executed: list[str] = []
        self.closed = False

    @property
    def description(self) -> Any:
        return [(name, None) for name in self._names]

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        batch = self._rows[self._pos : self._pos + size]
        self._pos += len(batch)
        return batch

    def close(self) -> None:
        self.closed = True

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeReadConn:
    """只够 `_scan_stream` 用的连接：命名游标 + 事务作用域 + 收尾。"""

    def __init__(self, stream: _FakeStream) -> None:
        self.stream = stream
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self, name: str | None = None) -> _FakeStream:
        return self.stream

    @contextlib.contextmanager
    def transaction(self) -> Iterator["_FakeReadConn"]:
        yield self

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _meta(primary_key: tuple[str, ...] = ()) -> TableMeta:
    columns = [
        ColumnMeta(name="id", type="integer", nullable=False, key="pk" if primary_key else ""),
        ColumnMeta(name="value", type="text", nullable=True),
    ]
    return TableMeta(schema="s", name="t", primary_key=list(primary_key), columns=columns)


# §6.3.3：载荷必须绑定冻结行 schema（列序/类型来自冻结计划，不按样本猜）。
SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "id",
            "name": "id",
            "nullable": True,
            "missing": False,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "value",
            "name": "value",
            "nullable": True,
            "missing": False,
            "type": {"kind": "string", "max_length": None},
        },
    ]
)


def _rows(count: int) -> list[dict[str, Any]]:
    return [{"id": index, "value": f"v{index}"} for index in range(1, count + 1)]


def _project(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return [(row["id"], row["value"]) for row in rows]


class _StreamConnector(PostgresConnector):
    """无可靠全序的表：`describe_table` 给不出主键，应走单次流式扫描。"""

    def __init__(self, rows: list[dict[str, Any]], *, primary_key: tuple[str, ...] = ()) -> None:
        super().__init__()
        self.meta = _meta(primary_key)
        self.stream = _FakeStream(["id", "value"], _project(rows))
        self.conn = _FakeReadConn(self.stream)
        self._conn = self.conn

    def describe_table(self, schema: str, table: str) -> TableMeta:  # noqa: ARG002
        return self.meta


class _PagingConnector(PostgresConnector):
    """有主键的表：`_read_keyset` 必须仍走 keyset 分页（不能被 A02 的改动带走）。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        super().__init__()
        self.meta = _meta(("id",))
        self.table_rows = list(rows)
        self.queries: list[tuple[str, list[Any]]] = []
        self._conn = object()

    def describe_table(self, schema: str, table: str) -> TableMeta:  # noqa: ARG002
        return self.meta

    def _query_full(  # noqa: ARG002
        self, conn: Any, sql: str, params: list[Any]
    ) -> tuple[list[Any], list[str], list[Any]]:
        """读取路径已经改走 `_query_full`（列类型判定需要 description），替身跟着升级。

        描述按 psycopg 的形如 `(name, type_code, ...)` 给：int4=23、text=25，
        都不在 uuid/interval/json 的边界上，因此分页语义是这份用例真正要钉的东西。
        """
        self.queries.append((sql, list(params)))
        limit = int(sql.rsplit("LIMIT", 1)[1].strip())
        pool = self.table_rows
        if params:
            pool = [row for row in pool if row["id"] > params[0]]
        picked = pool[:limit]
        description = [("id", 23, None, None, None, None, None),
                       ("value", 25, None, None, None, None, None)]
        return _project(picked), ["id", "value"], description


# ----------------------------------------------------------------------
# A02：无排序键 → 整表流式读完，不以首批充当完整资源
# ----------------------------------------------------------------------
def test_a02_without_order_key_reads_whole_table_in_blocks() -> None:
    connector = _StreamConnector(_rows(250))
    spec = ReadSpec(
        schema="s", table="t", columns=["id", "value"], block_rows=100, row_schema=SCHEMA
    )

    chunks = list(connector.read_chunks(spec))
    data = [chunk for chunk in chunks if chunk.kind == CHUNK_KIND_DATA]

    assert [len(chunk.rows) for chunk in data] == [100, 100, 50], "无排序键时必须把整表读完"
    assert sum(len(chunk.rows) for chunk in data) == 250
    assert chunks[-1].kind == CHUNK_KIND_EOF, "只有游标取空后才允许 EOF"


def test_a02_without_order_key_does_not_fake_paging() -> None:
    connector = _StreamConnector(_rows(5))
    spec = ReadSpec(
        schema="s", table="t", columns=["id", "value"], block_rows=100, row_schema=SCHEMA
    )

    list(connector.read_chunks(spec))

    (sql,) = connector.stream.executed
    assert sql == 'SELECT "id", "value" FROM "s"."t"'
    assert "LIMIT" not in sql, "无 ORDER BY 的 LIMIT 会静默截断（设计 §:91）"
    assert "ORDER BY" not in sql, "不得伪造顺序"


def test_a02_raw_sql_streams_to_cursor_tail_without_injecting_paging() -> None:
    connector = _StreamConnector(_rows(250))
    sql = "SELECT id, value FROM s.t"
    spec = ReadSpec(
        sql=sql, columns=["id", "value"], block_rows=100, row_schema=SCHEMA
    )

    chunks = list(connector.read_chunks(spec))
    data = [chunk for chunk in chunks if chunk.kind == CHUNK_KIND_DATA]

    assert sum(len(chunk.rows) for chunk in data) == 250
    assert chunks[-1].kind == CHUNK_KIND_EOF
    assert connector.stream.executed == [sql], "raw SQL 原样下发，不注入分页/排序"


def test_a02_primary_key_still_uses_keyset_paging() -> None:
    connector = _PagingConnector(_rows(250))
    spec = ReadSpec(
        schema="s", table="t", columns=["id", "value"], block_rows=100, row_schema=SCHEMA
    )

    chunks = list(connector.read_chunks(spec))
    data = [chunk for chunk in chunks if chunk.kind == CHUNK_KIND_DATA]

    assert [len(chunk.rows) for chunk in data] == [100, 100, 50]
    assert all("ORDER BY" in sql and "LIMIT 100" in sql for sql, _ in connector.queries)
    assert connector.queries[-1][1] == [200], "第二页起必须用上一块最后一行续读"
    assert chunks[-1].kind == CHUNK_KIND_EOF


# ----------------------------------------------------------------------
# A02：资源刷新只认 EOF —— 截断的块流一次都不许定版
# ----------------------------------------------------------------------
def _data_chunk(rows: list[dict[str, Any]]) -> Chunk:
    return Chunk(
        kind=CHUNK_KIND_DATA,
        chunk_id="p-000000",
        ordinal=0,
        rows=rows,
        row_count=len(rows),
        partition_id="p",
        close_reason="rows",
        schema=SCHEMA,
    ).seal()


def _eof_chunk() -> Chunk:
    return eof_chunk(chunk_id="p-eof", partition_id="p", rebuild_spec={})


class _FakeChunkSource:
    def __init__(self, chunks: list[Chunk]) -> None:
        self.chunks = chunks

    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:  # noqa: ARG002
        yield from self.chunks


def test_a02_refresh_rejects_stream_that_stops_before_eof() -> None:
    source = _FakeChunkSource([_data_chunk(_rows(3))])

    with pytest.raises(ResourceError) as caught:
        refresh_mod._drain_chunks(
            source, ReadSpec(table="t"), resource_id="res-1", max_rows=100
        )

    assert caught.value.kind == "incomplete_read"
    assert "EOF" in str(caught.value) and "res-1" in str(caught.value)


def test_a02_refresh_accepts_stream_that_ends_with_eof() -> None:
    source = _FakeChunkSource([_data_chunk(_rows(2)), _eof_chunk()])

    rows = refresh_mod._drain_chunks(
        source, ReadSpec(table="t"), resource_id="res-1", max_rows=10
    )

    assert rows == _rows(2)


def test_a02_refresh_still_rejects_oversized_stream() -> None:
    source = _FakeChunkSource([_data_chunk(_rows(5)), _eof_chunk()])

    with pytest.raises(ResourceError) as caught:
        refresh_mod._drain_chunks(
            source, ReadSpec(table="t"), resource_id="res-1", max_rows=3
        )

    assert caught.value.kind == "too_large"


# ----------------------------------------------------------------------
# A01：显式空 update_columns / 缺省 update_columns
# ----------------------------------------------------------------------
def _write_spec(**overrides: Any) -> WriteSpec:
    fields: dict[str, Any] = {
        "schema": "s",
        "table": "t",
        "match_keys": ["id"],
        "mapping": {"id": "id", "value": "value"},
        "update_columns": ["value"],
    }
    fields.update(overrides)
    return WriteSpec(**fields)


def test_a01_postgres_empty_update_columns_does_nothing() -> None:
    sql = PostgresConnector()._upsert_sql(_write_spec(update_columns=[]), ["id", "value"], 1)

    assert sql.startswith('INSERT INTO "s"."t" ("id", "value") VALUES (%s, %s)')
    assert sql.endswith("DO NOTHING"), "显式空数组 = 已有键一律保留"
    assert "EXCLUDED" not in sql


def test_a01_postgres_updates_only_the_listed_column() -> None:
    sql = PostgresConnector()._upsert_sql(
        _write_spec(update_columns=["value"]), ["id", "value"], 1
    )

    assert 'DO UPDATE SET "value" = EXCLUDED."value"' in sql
    assert sql.count("EXCLUDED") == 1, "未列出的列不得出现在 SET 里"


def test_a01_missing_update_columns_is_rejected() -> None:
    with pytest.raises(ConnError) as caught:
        PostgresConnector()._upsert_sql(_write_spec(update_columns=None), ["id", "value"], 1)

    assert caught.value.kind == "bad_request"
    assert "update_columns" in str(caught.value)


@pytest.mark.parametrize("column", ["missing", "id"])
def test_a01_update_columns_must_be_mapped_non_key_columns(column: str) -> None:
    with pytest.raises(ConnError) as caught:
        PostgresConnector()._upsert_sql(
            _write_spec(update_columns=[column]), ["id", "value"], 1
        )

    assert caught.value.kind == "bad_request"


def test_a01_write_chunks_rejects_bad_spec_before_touching_the_driver() -> None:
    # 没有任何数据块也必须先拒绝：连接参数全是空的，一旦真的去连就必然报网络错误，
    # 所以这里能拿到 bad_request 就证明校验发生在驱动之前。
    connector = PostgresConnector()

    with pytest.raises(ConnError) as caught:
        connector.write_chunks(_write_spec(update_columns=None), [])

    assert caught.value.kind == "bad_request"


class _MySQLWrite(MySQLConnector):
    """MySQL UPSERT：只需要 `describe_table` 报告唯一约束。"""

    def describe_table(self, schema: str, table: str) -> TableMeta:  # noqa: ARG002
        return _meta(("id",))


def test_a01_mysql_empty_update_columns_is_a_noop_assignment() -> None:
    sql = _MySQLWrite()._upsert_sql(_write_spec(update_columns=[]), ["id", "value"], 1)

    assert sql.endswith("ON DUPLICATE KEY UPDATE `id` = `id`")
    assert "`value` = VALUES" not in sql, "MySQL 分支不得偷偷更新未列出的列"


def test_a01_mysql_updates_only_the_listed_column() -> None:
    sql = _MySQLWrite()._upsert_sql(_write_spec(update_columns=["value"]), ["id", "value"], 1)

    assert "`value` = VALUES(`value`)" in sql
    assert "`id` = VALUES" not in sql


# ----------------------------------------------------------------------
# A04：缺字段不得静默写成 NULL
# ----------------------------------------------------------------------
class _FakeWriteCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, list[Any]]] = []
        self.rowcount = 1

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        self.executed.append((sql, list(params or [])))

    def close(self) -> None:
        pass


class _FakeWriteConn:
    def __init__(self) -> None:
        self.cursor_obj = _FakeWriteCursor()
        self.commits = 0

    def cursor(self, name: str | None = None) -> _FakeWriteCursor:  # noqa: ARG002
        return self.cursor_obj

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class _WriteConnector(PostgresConnector):
    def __init__(self) -> None:
        super().__init__()
        self.conn = _FakeWriteConn()
        self._conn = self.conn


def _flush(connector: _WriteConnector, batch: list[dict[str, Any]]) -> int:
    return connector._flush(
        connector.conn,
        _write_spec(),
        ["id", "value"],
        ["id", "value"],
        batch,
    )


def test_a04_explicit_none_is_written_as_null() -> None:
    connector = _WriteConnector()

    written = _flush(connector, [{"id": 1, "value": None}])

    assert written == 1
    (_sql, params) = connector.conn.cursor_obj.executed[0]
    assert params == [1, None], "显式 NULL 必须原样写出，交给目标列约束校验"


def test_a04_missing_field_fails_before_any_write() -> None:
    connector = _WriteConnector()

    with pytest.raises(ConnError) as caught:
        _flush(connector, [{"id": 7}])

    message = str(caught.value)
    assert caught.value.kind == "bad_request"
    assert "第 1 行" in message and "value" in message, "错误必须能定位到行与字段"
    assert connector.conn.cursor_obj.executed == [], "缺字段时一条 SQL 都不许发"
    assert connector.conn.commits == 0


def test_a04_null_match_key_is_rejected() -> None:
    connector = _WriteConnector()

    with pytest.raises(ConnError) as caught:
        _flush(connector, [{"id": None, "value": "v"}])

    assert caught.value.kind == "bad_request"
    assert "匹配键" in str(caught.value)
    assert connector.conn.cursor_obj.executed == []
