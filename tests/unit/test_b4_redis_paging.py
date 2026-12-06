"""O01 回归：Redis 读路径不能因为块上限丢掉 SCAN 页里剩下的键。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O01）：
`dfc/runtime/connectors/redis.py:279-297` 的 `read_chunks` 把整页键取回后按块上限截断，
剩下的键既不进块、也不重扫，游标却已经前进 —— 一页 3 个键、`block_rows=1` 时只产出 1 行
就 EOF，数据静默丢失。

用隔离假驱动（不连真 Redis）：`scan` 第一页返回 3 个键 + 非零游标，第二页返回空 + 游标 0。
修复后必须 3 行全部出现，且行数/顺序与键顺序一致。
"""

from __future__ import annotations

from typing import Any

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import MAX_CHUNK_BYTES, ReadSpec, decode_payload
from dfc.runtime.connectors.redis import RedisConnector


def schema_of(columns: list[tuple[str, str]], *, semantics: str = "wall") -> RowSchema:
    """按声明文本建冻结 schema（与运行期同一条 `from_platform_schema` 映射）。"""
    return RowSchema.from_platform_schema(
        {"fields": [{"name": name, "type": text, "nullable": True} for name, text in columns]},
        datetime_semantics=semantics,
    )


class _PagedRedis:
    """替身：`scan` 按页返回，模拟「一页比块上限大」的情形。"""

    def __init__(self, pages: list[tuple[int, list[str]]], values: dict[str, bytes]) -> None:
        self.pages = list(pages)
        self.values = values
        self.scan_calls: list[int] = []

    def scan(self, cursor: int = 0, match: str | None = None, count: int | None = None) -> Any:
        self.scan_calls.append(int(cursor))
        if not self.pages:
            return 0, []
        next_cursor, keys = self.pages.pop(0)
        return next_cursor, [key.encode("utf-8") for key in keys]

    def get(self, key: str) -> bytes:
        return self.values[key]


def _read(connector: RedisConnector, *, block_rows: int) -> tuple[list[dict[str, Any]], Any]:
    schema = schema_of([("_key", "string(8)"), ("value", "string(8)")])
    spec = ReadSpec(
        partition_id="p",
        block_rows=block_rows,
        block_bytes=MAX_CHUNK_BYTES,
        row_schema=schema,
    )
    chunks = list(connector.read_chunks(spec))
    rows: list[dict[str, Any]] = []
    for chunk in chunks:
        if chunk.is_eof:
            continue
        rows.extend(decode_payload(chunk.payload, chunk.encoding_version, schema))
    return rows, [chunk for chunk in chunks if chunk.is_eof]


def test_mid_page_remainder_is_not_dropped() -> None:
    """一页 3 键、每块只放 1 行：3 行都要出来（原实现只出 k1）。"""
    connector = RedisConnector()
    client = _PagedRedis([(5, ["k1", "k2", "k3"]), (0, [])], {"k1": b"a", "k2": b"b", "k3": b"c"})
    connector._client = client

    rows, eofs = _read(connector, block_rows=1)

    assert [row["_key"] for row in rows] == ["k1", "k2", "k3"], (
        f"SCAN 页里没进块的键被丢掉了，实际只读到 {[row['_key'] for row in rows]}"
    )
    assert len(eofs) == 1


def test_page_bigger_than_block_keeps_order_and_cursor_progress() -> None:
    """多页 + 小块的组合：全部行按 SCAN 顺序出现，游标单调前进直到 0。"""
    connector = RedisConnector()
    client = _PagedRedis(
        [(3, ["k1", "k2"]), (0, ["k3"])],
        {"k1": b"a", "k2": b"b", "k3": b"c"},
    )
    connector._client = client

    rows, eofs = _read(connector, block_rows=2)

    assert [row["_key"] for row in rows] == ["k1", "k2", "k3"]
    assert client.scan_calls == [0, 3], f"游标推进不对：{client.scan_calls}"
    assert len(eofs) == 1
