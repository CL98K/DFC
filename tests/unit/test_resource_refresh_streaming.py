"""A17：资源刷新分批读取、分批物化与内存预算的单元测试。

设计依据：
- ``docs/design/数织云DFC架构设计.md`` §3.2.1（:234-246）：顺序读原 payload，
  不整表 unpack、不构造整表 list[dict]；有限批次 + 磁盘外排。
- 同文件 §3.2.2（:248-250）：资源版本不设行数/驻留内存门禁，按块处理。
- 同文件 §6.3.3（:1340）：单块行数/字节有界，但快照不设总行数门禁。
- 同文件 :5370-5372：展开行数爆炸须在分配前拒绝，而不是先物化 500 万行。

这里只验证资源层的流式合同，不连真实 PostgreSQL / 数据源；真实大表与
``executemany`` 往临时表灌 payload 的集成分支未运行（UNRUN）。
"""

from __future__ import annotations

import os
from typing import Any, Iterator

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import CHUNK_KIND_DATA, Chunk, eof_chunk
from dfc.runtime.resources import codec
from dfc.runtime.resources import refresh as refresh_mod
from rt_ports import PORTS
from dfc.runtime.resources import store as store_mod
from dfc.runtime.resources.store import ResourceError


# §6.3.3：载荷必须绑定冻结行 schema，否则封块只能 fail-closed。
SCHEMA = RowSchema.from_fields(
    [
        {"field_id": "id", "name": "id", "nullable": True, "missing": False, "type": {"kind": "int64"}},
        {"field_id": "name", "name": "name", "nullable": True, "missing": False, "type": {"kind": "string", "max_length": None}},
    ]
)



def read_snapshot(*args, **kwargs):
    return refresh_mod.read_snapshot(*args, ports=PORTS, **kwargs)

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


class _FakeConnector:
    def __init__(self, chunks: list[Chunk]) -> None:
        self._chunks = chunks
        self.closed = False

    def read_chunks(self, spec: Any) -> Iterator[Chunk]:
        yield from self._chunks

    def close(self) -> None:
        self.closed = True


def _rows(count: int) -> list[dict[str, Any]]:
    return [{"id": index, "name": f"n{index}"} for index in range(count)]


def test_snapshot_builder_spools_to_disk_and_cleans_up(tmp_path: Any) -> None:
    rows = _rows(2500)
    builder = codec.SnapshotBuilder(batch_rows=1000)
    builder.add(rows[:1000])
    builder.add(rows[1000:2000])
    builder.add(rows[2000:])

    snapshot = builder.finish()

    assert snapshot.payload == b"", "默认物化到磁盘，不在内存留整份字节"
    assert snapshot.payload_path
    assert os.path.exists(snapshot.payload_path)
    assert snapshot.row_count == len(rows)
    assert snapshot.columns == ("id", "name")
    assert codec.decode(snapshot.payload_bytes()) == rows

    encoded = codec.encode(rows)
    assert snapshot.payload_bytes() == encoded
    assert snapshot.sha256 == codec.digest(encoded)

    snapshot.cleanup()
    assert not os.path.exists(snapshot.payload_path)
    snapshot.cleanup()  # 幂等


def test_default_row_cap_is_unlimited() -> None:
    assert refresh_mod.DEFAULT_MAX_ROWS == 0


def test_encode_sorts_keys_across_batches() -> None:
    rows = [{"b": 1, "a": 2}, {"a": 3, "c": 4}]

    decoded = codec.decode(codec.encode(rows))

    assert decoded == rows
    assert [list(row) for row in decoded] == [["a", "b"], ["a", "c"]]


def test_snapshot_builder_abort_removes_spool_file() -> None:
    builder = codec.SnapshotBuilder(batch_rows=2)
    builder.add(_rows(4))
    path = builder._path  # noqa: SLF001 - 测试要确认失败路径不残留文件
    assert os.path.exists(path)

    builder.abort()

    assert not os.path.exists(path)


def test_chunks_of_is_lazy_and_has_no_default_row_cap() -> None:
    connector = _FakeConnector(
        [_data_chunk(_rows(1000)), _data_chunk(_rows(1000)), eof_chunk(
            chunk_id="p-eof", partition_id="p", rebuild_spec={}
        )]
    )
    chunks = refresh_mod._chunks_of(  # noqa: SLF001
        connector, object(), resource_id="res-1", max_rows=0
    )

    first = next(chunks)
    assert len(first) == 1000
    second = next(chunks)
    assert len(second) == 1000
    with pytest.raises(StopIteration):
        next(chunks)


def test_chunks_of_still_rejects_explicit_row_cap() -> None:
    connector = _FakeConnector(
        [_data_chunk(_rows(6)), eof_chunk(
            chunk_id="p-eof", partition_id="p", rebuild_spec={}
        )]
    )

    with pytest.raises(ResourceError) as excinfo:
        list(
            refresh_mod._chunks_of(  # noqa: SLF001
                connector, object(), resource_id="res-1", max_rows=5
            )
        )

    assert excinfo.value.kind == "too_large"


def test_chunks_of_still_requires_eof() -> None:
    connector = _FakeConnector([_data_chunk(_rows(2))])

    with pytest.raises(ResourceError) as excinfo:
        list(
            refresh_mod._chunks_of(  # noqa: SLF001
                connector, object(), resource_id="res-1", max_rows=0
            )
        )

    assert excinfo.value.kind == "incomplete_read"


@pytest.mark.asyncio
async def test_stage_payload_streams_parts_into_temp_table(
    monkeypatch: Any, tmp_path: Any
) -> None:
    rows = _rows(20)
    builder = codec.SnapshotBuilder(batch_rows=3)
    builder.add(rows)
    snapshot = builder.finish()
    monkeypatch.setattr(store_mod, "PAYLOAD_CHUNK_BYTES", 7)

    class _Cursor:
        def __init__(self) -> None:
            self.parts: list[tuple[int, bytes]] = []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args: Any) -> bool:
            return False

        async def executemany(self, sql: str, params: Any) -> None:
            self.sql = sql
            self.parts.extend(params)

    class _Connection:
        def __init__(self) -> None:
            self.ddl = ""
            self._cursor = _Cursor()

        async def execute(self, sql: str) -> None:
            self.ddl = sql

        def cursor(self) -> _Cursor:
            return self._cursor

    conn = _Connection()
    payload_sql = await store_mod._stage_payload(conn, snapshot)  # noqa: SLF001

    assert payload_sql and "string_agg" in payload_sql
    assert "_dfc_payload_parts" in conn.ddl
    assert [seq for seq, _ in conn._cursor.parts] == list(
        range(len(conn._cursor.parts))
    )
    assert all(len(part) <= 7 for _, part in conn._cursor.parts)
    assert codec.decode(b"".join(part for _, part in conn._cursor.parts)) == rows
    snapshot.cleanup()


@pytest.mark.asyncio
async def test_read_snapshot_streams_batches_to_disk(monkeypatch: Any) -> None:
    async def fake_stream(*args: Any, **kwargs: Any):
        yield _rows(2)
        yield _rows(2)[:1]

    monkeypatch.setattr(refresh_mod, "_stream_rows", fake_stream)

    snapshot = await read_snapshot(
        object(), {"id": 1}, keyring=None, limits=None, max_rows=0
    )

    assert snapshot.payload == b""
    assert snapshot.payload_path and os.path.exists(snapshot.payload_path)
    assert snapshot.row_count == 3
    assert snapshot.columns == ("id", "name")
    assert codec.decode(snapshot.payload_bytes()) == _rows(2) + _rows(1)
    assert snapshot.payload_bytes() == codec.encode(_rows(2) + _rows(1))
    snapshot.cleanup()
    assert not os.path.exists(snapshot.payload_path)


@pytest.mark.asyncio
async def test_read_snapshot_bytes_match_encode_across_batches(monkeypatch: Any) -> None:
    rows = _rows(2501)

    async def fake_stream(*args: Any, **kwargs: Any):
        for start in range(0, len(rows), 700):
            yield rows[start : start + 700]

    monkeypatch.setattr(refresh_mod, "_stream_rows", fake_stream)

    snapshot = await read_snapshot(
        object(), {"id": 1}, keyring=None, limits=None, max_rows=0
    )

    assert snapshot.payload_bytes() == codec.encode(rows)
    snapshot.cleanup()


@pytest.mark.asyncio
async def test_read_snapshot_abort_on_stream_failure(monkeypatch: Any) -> None:
    created: list[codec.SnapshotBuilder] = []

    class _TrackingBuilder(codec.SnapshotBuilder):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    async def broken_stream(*args: Any, **kwargs: Any):
        yield _rows(2)
        raise RuntimeError("source dropped")

    monkeypatch.setattr(refresh_mod, "SnapshotBuilder", _TrackingBuilder)
    monkeypatch.setattr(refresh_mod, "_stream_rows", broken_stream)

    with pytest.raises(RuntimeError):
        await read_snapshot(
            object(), {"id": 1}, keyring=None, limits=None, max_rows=0
        )

    assert created, "read_snapshot 必须用 SnapshotBuilder 物化"
    assert not os.path.exists(created[0]._path)  # noqa: SLF001
