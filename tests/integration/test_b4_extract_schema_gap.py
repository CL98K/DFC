"""R09 真库证据：自动 extract 计划没有冻结行 schema 时，真源读会明确失败（§6.3.3）。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R09）要求「验证真实
source→codec 的冻结 schema，不以手填 schema 测试替代；未跑真实源」。这里用真 PostgreSQL
补上这一步：

- 放置期（`placement._read_spec`）产出的 `read_spec.row_schema` 在快照没声明时是 None；
- runner 的回退（`_plan_row_schema`）对**纯 extract** 无计可施（没有变换链入边声明）；
- 于是真源读取在封块那一刻失败，错误类型是 `ConnError`，分类 `encoding`，消息点名
  「冻结行 schema」，即 fail-closed 而不是按样本猜列序/类型。

同一张表补上冻结 schema 就能正常读，说明失败原因确实是缺 schema，而不是表/连接问题。
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import support
from _row_schema_fixtures import COLUMNS, SCHEMA

from dfc.runtime.connectors.base import MAX_CHUNK_BYTES, ConnError, ReadSpec
from dfc.runtime.step.connectors import build_connector

TABLE = "b4_r09_probe"


def _ds(dsn: str) -> dict[str, Any]:
    info = conninfo_to_dict(dsn)
    return {
        "type": "postgresql",
        "ds_type": "postgresql",
        "config": {
            "host": info.get("host", "127.0.0.1"),
            "port": int(info.get("port", 5432)),
            "db_name": info.get("dbname", "dfc_test9"),
            "user": info.get("user", "postgres"),
            "ssl": False,
        },
    }


def _spec(dsn: str, *, row_schema: Any) -> ReadSpec:
    return ReadSpec(
        schema="public",
        table=TABLE,
        columns=list(COLUMNS),
        order_by=["id"],
        block_rows=100,
        block_bytes=MAX_CHUNK_BYTES,
        partition_id="__single__",
        row_schema=row_schema,
    )


@pytest.fixture()
def probe_table(api_db: str):
    with psycopg.connect(api_db, autocommit=True) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{TABLE}"')
        conn.execute(
            f'CREATE TABLE "{TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{TABLE}" (id, name, amount) VALUES (1, \'a\', 1.00), (2, \'b\', 2.00)'
        )
    try:
        yield api_db
    finally:
        with psycopg.connect(api_db, autocommit=True) as conn:
            conn.execute(f'DROP TABLE IF EXISTS "{TABLE}"')


def test_auto_extract_without_frozen_schema_fails_closed(probe_table: str) -> None:
    """row_schema=None（自动放置的默认产物）→ 真源读在封块处失败，不猜列序。"""
    connector = build_connector("postgresql")
    try:
        connector.connect(_ds(probe_table), support.pg_password() or "")
        with pytest.raises(ConnError) as excinfo:
            list(connector.read_chunks(_spec(probe_table, row_schema=None)))
    finally:
        connector.close()

    error = excinfo.value
    assert error.kind == "encoding", f"缺冻结 schema 应归为 encoding，实际 {error.kind}"
    assert "冻结行 schema" in str(error), str(error)


def test_same_source_reads_once_frozen_schema_is_present(probe_table: str) -> None:
    """同一张表 + 冻结 schema → 正常切块；证明上一条失败的唯一原因是缺 schema。"""
    connector = build_connector("postgresql")
    try:
        connector.connect(_ds(probe_table), support.pg_password() or "")
        chunks = list(connector.read_chunks(_spec(probe_table, row_schema=SCHEMA)))
    finally:
        connector.close()

    data = [chunk for chunk in chunks if not chunk.is_eof]
    assert sum(chunk.row_count for chunk in data) == 2
    assert [chunk for chunk in chunks if chunk.is_eof], "上游结束必须广播一个 EOF"
