"""监控事实读取的游标分页（审查 C05，临时连接不连 PostgreSQL）。

旧实现单次 `LIMIT 200` 且无游标：第 201 个身份集合/预算目标永远进不了采样，
既不报错也不会被任何断言发现。这里用假连接验证「按主键游标翻页读全、
批大小固定、下一批从上一批最后一行的主键之后开始」。
"""

from __future__ import annotations

from typing import Any

import pytest

from dfc.services.monitor import facts


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[dict[str, Any]]:
        return self._rows


class _Conn:
    """只实现 execute/with，记录每次 SQL 与参数。"""

    def __init__(self, produce) -> None:
        self._produce = produce
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, params: tuple[Any, ...]) -> _Result:
        self.calls.append((sql, params))
        return _Result(self._produce(sql, params))

    def __enter__(self) -> "_Conn":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False


def test_identity_paging_reads_every_node_beyond_first_batch(monkeypatch):
    total = 450
    ids = [f"nd_{index:04d}" for index in range(total)]

    def produce(_sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        cursor, limit = params
        picked = [node_id for node_id in ids if node_id > cursor][: int(limit)]
        return [
            {
                "node_id": node_id,
                "active_identities": 1,
                "total_identities": 1,
                "last_revoked_at": None,
            }
            for node_id in picked
        ]

    conn = _Conn(produce)
    monkeypatch.setattr(facts, "_connect", lambda _dsn: conn)

    rows = facts.read_identity_facts("postgresql://ignored")

    assert [row["node_id"] for row in rows] == ids
    assert len(conn.calls) == 3  # 200 + 200 + 50
    assert conn.calls[0][1] == ("", facts.FACT_TARGET_LIMIT)
    assert conn.calls[1][1] == ("nd_0199", facts.FACT_TARGET_LIMIT)
    assert conn.calls[2][1] == ("nd_0399", facts.FACT_TARGET_LIMIT)


def test_host_budget_paging_reads_every_node_beyond_first_batch(monkeypatch):
    total = 205
    ids = [f"nd_{index:04d}" for index in range(total)]

    def produce(_sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        cursor, limit = params
        picked = [node_id for node_id in ids if node_id > cursor][: int(limit)]
        return [
            {
                "node_id": node_id,
                "quota": 4,
                "running": 1,
                "sampled_at": "2026-01-01T00:00:00Z",
            }
            for node_id in picked
        ]

    conn = _Conn(produce)
    monkeypatch.setattr(facts, "_connect", lambda _dsn: conn)

    rows = facts.read_host_budget_facts("postgresql://ignored")

    assert [row["node_id"] for row in rows] == ids
    assert len(conn.calls) == 2
    assert conn.calls[1][1][0] == "nd_0199"
