"""B4/R12：冻结读只认已发布（`PUBLISHED`）的块，且封口只认已发布的 EOF。

审查条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R12）：
`store.read_frozen_inputs` 的 DATA 查询没有 state 条件，封口查询 `kind='EOF'` 也没有
state 条件，于是：

- 一条 PREPARED（已落库、**还没拿到 PubAck**）的块会被下游当作冻结输入读走——「首次发布
  之后才允许下游读」的边界被绕过；
- 一条 PREPARED 的 EOF 就能把上游判成 sealed，下游在最后一块其实没发布时照常收尾。

这里的假库只按 SQL 形状回应：查询参数里带了状态值就按该状态过滤，没带就全返回。
所以它证明的是**SQL 形状**（审查条目本身也只声称这一点），不证 PG 并发语义。
"""

from __future__ import annotations

import pytest

from dfc.runtime.step import store


class _LedgerDb:
    """假库：`dfc_source_plan` 一行；`dfc_source_chunk` 按行给。"""

    is_remote_store = False

    def __init__(self, rows: list[dict], *, eof_rows: list[dict]) -> None:
        self.rows = [dict(row) for row in rows]
        self.eof_rows = [dict(row) for row in eof_rows]
        self.queries: list[tuple[str, tuple]] = []

    @staticmethod
    def _state(params: tuple) -> str | None:
        return next(
            (item for item in params if item in (store.STAGE_PREPARED, store.STAGE_PUBLISHED)),
            None,
        )

    @staticmethod
    def _split(params: tuple) -> tuple[list[str], list[int]]:
        texts = [item for item in params if isinstance(item, str)]
        numbers = [item for item in params if isinstance(item, int) and not isinstance(item, bool)]
        return texts, numbers

    async def fetch_all(self, sql: str, params: tuple = ()) -> list[dict]:
        self.queries.append((sql, params))
        if "dfc_source_plan" in sql:
            return [{"plan_id": "p1", "step_id": "up"}]
        state = self._state(params)
        texts, numbers = self._split(params)
        after_partition = texts[-1] if len(texts) > 1 else ""
        after_ordinal = numbers[0] if numbers else -1
        limit = numbers[1] if len(numbers) > 1 else 32
        rows = [
            row
            for row in self.rows
            if row["kind"] == "DATA"
            and (state is None or row["state"] == state)
            and (row["partition_id"], row["ordinal"]) > (after_partition, after_ordinal)
        ]
        rows.sort(key=lambda row: (row["partition_id"], row["ordinal"]))
        return rows[:limit]

    async def fetch_value(self, sql: str, params: tuple = ()) -> int | None:
        self.queries.append((sql, params))
        state = self._state(params)
        hits = [row for row in self.eof_rows if state is None or row["state"] == state]
        return 1 if hits else None


def _chunk_row(*, ordinal: int, state: str, chunk_id: str = "c0") -> dict:
    return {
        "chunk_id": chunk_id,
        "partition_id": "p0",
        "kind": "DATA",
        "ordinal": ordinal,
        "record_range": {"rows": 2},
        "source_version": {"v": 1},
        "encoding_version": "dfc-msgpack-rows-v1",
        "payload_sha256": "0" * 64,
        "payload_bytes": 8,
        "row_count": 2,
        "payload": b"payload",
        "state": state,
    }


def _eof_row(*, state: str) -> dict:
    return {"chunk_id": "p0-eof", "partition_id": "p0", "kind": "EOF", "state": state}


def _read(db: _LedgerDb) -> dict:
    import asyncio

    return asyncio.run(
        store.read_frozen_inputs(db, execution_id="e1", step_id="s1", limit=8)
    )


def test_prepared_chunk_is_not_a_frozen_input() -> None:
    """PREPARED 块还没发布，下游不能读到它——宁可报「还没有冻结块」。"""
    db = _LedgerDb([_chunk_row(ordinal=0, state=store.STAGE_PREPARED)], eof_rows=[])

    with pytest.raises(ValueError, match="还没有冻结块"):
        _read(db)


def test_prepared_eof_does_not_seal_the_upstream() -> None:
    """EOF 还停在 PREPARED 时不算封口，`sealed` 必须为 False。"""
    db = _LedgerDb(
        [_chunk_row(ordinal=0, state=store.STAGE_PUBLISHED)],
        eof_rows=[_eof_row(state=store.STAGE_PREPARED)],
    )

    result = _read(db)

    assert result["sealed"] is False
    assert [entry["chunk_id"] for entry in result["chunks"]] == ["c0"]


def test_published_chunk_and_eof_are_visible() -> None:
    """已发布块 + 已发布 EOF：正常读到一块并判为封口。"""
    db = _LedgerDb(
        [_chunk_row(ordinal=0, state=store.STAGE_PUBLISHED)],
        eof_rows=[_eof_row(state=store.STAGE_PUBLISHED)],
    )

    result = _read(db)

    assert result["sealed"] is True
    assert result["final"] is True
    assert [entry["chunk_id"] for entry in result["chunks"]] == ["c0"]
    assert result["next_ordinal"] == 0
