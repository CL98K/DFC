"""MongoDB 连接器的冻结 I/O 声明接线（lead m01939 第 3 项）。

本机没有 `pymongo`：这里用桩模块验证**调用形状**，不连真库（未真机验证在回报里注明）。

覆盖：
1. 没有冻结声明时保持历史行为：按 `match_keys` 直接 `ReplaceOne`；
2. 声明是 `many` 的写回**明确拒绝**（不把整包静默拆成多次 upsert）；
3. 声明是 `one` 但一块里有 >1 行 → 拒绝（一条记录一条文档，不整块拼一条）；
4. 声明形状不对（`structure`/`mapping` 是坏的）→ `ConnError bad_request` 包住适配层错误，
   不把适配失败漏成 500；
5. 读侧声明坏 → `ConnError bad_request`，而不是静默交付原始文档。
"""

from __future__ import annotations

import sys
import types
from typing import Any, Iterable, Iterator

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import Chunk, ConnError, ReadSpec, WriteSpec
from dfc.runtime.connectors.mongodb import MongoConnector

#: 与本文件夹具里的文档同形：`_id` + `region`。
SCHEMA = RowSchema(
    fields=(
        {"field_id": "f_id", "name": "_id", "nullable": False, "missing": False,
         "type": {"kind": "int64"}},
        {"field_id": "f_region", "name": "region", "nullable": True, "missing": False,
         "type": {"kind": "string", "max_length": 200}},
    )
)


# --------------------------------------------------------------------------- #
# 桩：假 pymongo + 假集合
# --------------------------------------------------------------------------- #
class _FakeCollection:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self.documents = documents
        self.bulk_writes: list[list[Any]] = []

    def find(self, query: dict[str, Any] | None = None, **_kwargs: Any) -> "_FakeCursor":
        query = query or {}
        rows = self.documents
        last = (query.get("_id") or {}).get("$gt") if isinstance(query.get("_id"), dict) else None
        if last is not None:
            rows = [row for row in rows if row.get("_id") > last]
        return _FakeCursor(rows)

    def bulk_write(self, operations: Iterable[Any], ordered: bool = True) -> Any:
        ops = list(operations)
        self.bulk_writes.append(ops)
        return types.SimpleNamespace(modified_count=len(ops), upserted_count=len(ops))


class _FakeCursor(list):
    def sort(self, *_args: Any, **_kwargs: Any) -> "_FakeCursor":
        return self

    def limit(self, size: int) -> "_FakeCursor":
        return _FakeCursor(self[:size])


class _FakeDb(dict):
    def __getitem__(self, name: str) -> Any:
        return dict.__getitem__(self, name)


@pytest.fixture()
def database(monkeypatch: pytest.MonkeyPatch) -> _FakeDb:
    replace_one = lambda filter_doc, doc, upsert=False: ("replace", filter_doc, doc, upsert)  # noqa: E731
    fake = types.SimpleNamespace(ReplaceOne=replace_one)
    monkeypatch.setitem(sys.modules, "pymongo", fake)
    return _FakeDb({"events": _FakeCollection([{"_id": 1, "region": "east"}])})


@pytest.fixture()
def connector(database: _FakeDb) -> MongoConnector:
    instance = MongoConnector()
    instance.database = "dfc"
    instance._client = None
    instance._db = lambda: database  # type: ignore[method-assign]
    return instance


def _chunk(rows: list[dict[str, Any]], *, ordinal: int = 0) -> Chunk:
    return Chunk(
        kind="data",
        chunk_id=f"p-{ordinal:06d}",
        ordinal=ordinal,
        rows=rows,
        partition_id="p",
        record_range={"order_by": ["_id"], "first": [], "last": [], "rows": len(rows)},
        close_reason="rows",
        source_version={"database": "dfc", "collection": "events"},
        schema=SCHEMA,
    ).seal()


def _write_spec(**extra: Any) -> WriteSpec:
    spec = WriteSpec(table="events", match_keys=["_id"], update_columns=[])
    for key, value in extra.items():
        setattr(spec, key, value)
    return spec


def _read_spec(**extra: Any) -> ReadSpec:
    spec = ReadSpec(table="events", partition_id="p", row_schema=SCHEMA)
    for key, value in extra.items():
        setattr(spec, key, value)
    return spec


# --------------------------------------------------------------------------- #
# 1. 没有声明 → 历史行为
# --------------------------------------------------------------------------- #
def test_write_without_binding_keeps_legacy_upsert(connector: MongoConnector) -> None:
    stats = connector.write_chunks(_write_spec(), [_chunk([{"_id": 1, "region": "east"}])])
    assert stats.rows_written == 1
    collection = connector._db()["events"]
    assert collection.bulk_writes[0][0] == ("replace", {"_id": 1}, {"_id": 1, "region": "east"}, True)


# --------------------------------------------------------------------------- #
# 2. many 写回明确拒绝
# --------------------------------------------------------------------------- #
def test_write_many_binding_is_rejected_explicitly(connector: MongoConnector) -> None:
    binding = {
        "node_id": "o1",
        "structure": {"version": "dfc-io-tree-v1", "kind": "table", "fields": [{"name": "_id", "type": "int"}]},
        "mapping": {"cardinality": "many", "record_path": [], "bindings": [
            {"column": "_id", "path": [{"index": 0}]}
        ]},
    }
    with pytest.raises(ConnError) as caught:
        connector.write_chunks(_write_spec(io_binding=binding), [_chunk([{"_id": 1}])])
    assert caught.value.kind == "bad_request"
    assert "many" in caught.value.message
    assert "静默" in caught.value.message


# --------------------------------------------------------------------------- #
# 3. one 但一块多行 → 拒绝
# --------------------------------------------------------------------------- #
def test_write_one_binding_rejects_multi_row_block(connector: MongoConnector) -> None:
    binding = {
        "node_id": "o1",
        "structure": {"version": "dfc-io-tree-v1", "kind": "json",
                      "root": {"type": "object", "children": [{"key": "_id", "node": {"type": "int"}}]}},
        "mapping": {"cardinality": "one", "record_path": [], "bindings": [
            {"column": "_id", "path": [{"key": "_id"}]}
        ]},
    }
    with pytest.raises(ConnError) as caught:
        connector.write_chunks(_write_spec(io_binding=binding), [_chunk([{"_id": 1}, {"_id": 2}])])
    assert caught.value.kind == "bad_request"
    assert "1 条文档" in caught.value.message or "一条记录对应一条文档" in caught.value.message


# --------------------------------------------------------------------------- #
# 4. 声明坏了 → bad_request（不冒成 500）
# --------------------------------------------------------------------------- #
def test_write_broken_binding_reports_bad_request(connector: MongoConnector) -> None:
    binding = {"node_id": "o1", "structure": {"kind": "nope"}, "mapping": {"cardinality": "one"}}
    with pytest.raises(ConnError) as caught:
        connector.write_chunks(_write_spec(io_binding=binding), [_chunk([{"_id": 1}])])
    assert caught.value.kind == "bad_request"
    assert "冻结 I/O 声明" in caught.value.message


def test_write_non_dict_binding_rejected(connector: MongoConnector) -> None:
    with pytest.raises(ConnError) as caught:
        connector.write_chunks(_write_spec(io_binding=["not", "a", "dict"]), [_chunk([{"_id": 1}])])
    assert caught.value.kind == "bad_request"
    assert "必须是对象" in caught.value.message


# --------------------------------------------------------------------------- #
# 5. 读侧声明坏 → bad_request
# --------------------------------------------------------------------------- #
def test_read_broken_binding_reports_bad_request(connector: MongoConnector) -> None:
    spec = _read_spec()
    spec.io_binding = {"node_id": "i1", "structure": {"kind": "nope"}, "mapping": {}}  # type: ignore[attr-defined]
    with pytest.raises(ConnError) as caught:
        list(connector.read_chunks(spec))
    assert caught.value.kind == "bad_request"
    assert "冻结 I/O 声明" in caught.value.message


def test_read_without_binding_keeps_documents(connector: MongoConnector) -> None:
    chunks: Iterator[Chunk] = connector.read_chunks(_read_spec())
    data = [chunk for chunk in chunks if not chunk.is_eof]
    assert [row["region"] for chunk in data for row in chunk.rows] == ["east"]
