"""C-CONNECTOR-TYPE-BOUNDARY：真实 PG/MySQL 的驱动边界（台账第 54 条）。

验收原文见 `docs/design/测试与验收.md:88`：真实 PG/MySQL 冻结服务端/驱动/会话；
PG `json/jsonb` 走文本读取（不以 dict repr 替代），`uuid/bytea/interval` 未支持映射
必须失败且不推进位点；MySQL `TIMESTAMP` 是 UTC 瞬时、`DATETIME` 是墙钟；NULL、微秒、
边界值与写回往返分测；不扩 binary 声明、不自动强转。

本文件只连本机实例，凭据只从环境变量取：
``DFC_PGPW``（PG，缺失即跳过）；``DFC_MYSQL_PW``（MySQL root，缺失即跳过）。
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import os
import uuid
from typing import Any, Iterator

import pytest

from dfc.common.rowschema import RowSchema, encode_payload
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    Chunk,
    ConnError,
    ReadSpec,
    WriteSpec,
)
from dfc.runtime.connectors.sql import MySQLConnector, PostgresConnector

# 表名/库名带本次运行独占后缀：测试只动自己建的对象，不在共用实例上抢固定名字。
# （审计 T09：固定名会与真实库/并行测试撞名，DROP 掉别人的表。）
_SUFFIX = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
PG_TABLE = f"dfc_type_boundary_pg_{_SUFFIX}"
PG_ID = 1


def _require(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"缺少环境变量 {name}")
    return value


def _schema(semantics: str = "wall", **types: str) -> RowSchema:
    fields = [{"name": name, "type": kind} for name, kind in types.items()]
    return RowSchema.from_platform_schema({"fields": fields}, datetime_semantics=semantics)


def _rows(spec: ReadSpec, connector: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for chunk in connector.read_chunks(spec):
        if chunk.kind == CHUNK_KIND_DATA:
            out.extend(chunk.rows)
    return out


def _raw(sql: str, schema: RowSchema) -> ReadSpec:
    return ReadSpec(sql=sql, row_schema=schema)


# --------------------------------------------------------------------------- #
# PostgreSQL
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def pg() -> Iterator[dict[str, Any]]:
    password = _require("DFC_PGPW")
    psycopg = pytest.importorskip("psycopg")
    conn = psycopg.connect(
        host=os.environ.get("DFC_PGHOST", "127.0.0.1"),
        port=int(os.environ.get("DFC_PGPORT", "5432")),
        dbname=os.environ.get("DFC_TEST_DB", "dfc_test"),
        user=os.environ.get("DFC_PGUSER", "postgres"),
        password=password,
        autocommit=True,
    )
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {PG_TABLE}")
    cur.execute(
        f"""
        CREATE TABLE {PG_TABLE} (
            id integer PRIMARY KEY,
            amount numeric(12, 2) NOT NULL,
            payload jsonb,
            note text,
            uid uuid,
            wait interval,
            at timestamptz,
            wall timestamp
        )
        """
    )
    cur.execute(
        f"INSERT INTO {PG_TABLE} VALUES (%s, %s, %s::jsonb, %s, %s, %s::interval, %s, %s)",
        (
            PG_ID,
            decimal.Decimal("1.23"),
            json.dumps({"a": 1}),
            "hello",
            uuid.uuid4(),
            "1 day 02:03:04",
            dt.datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=dt.timezone.utc),
            dt.datetime(2026, 1, 2, 3, 4, 5, 654321),
        ),
    )
    host = os.environ.get("DFC_PGHOST", "127.0.0.1")
    port = int(os.environ.get("DFC_PGPORT", "5432"))
    dbname = os.environ.get("DFC_TEST_DB", "dfc_test")
    user = os.environ.get("DFC_PGUSER", "postgres")
    yield {"password": _require("DFC_PGPW"), "host": host, "port": port, "db_name": dbname, "user": user}
    cur.execute(f"DROP TABLE IF EXISTS {PG_TABLE}")
    conn.close()


def _pg_connector(pg: dict[str, Any]) -> PostgresConnector:
    connector = PostgresConnector()
    connector.connect(
        {"config": {"host": pg["host"], "port": pg["port"], "db_name": pg["db_name"], "user": pg["user"]}},
        pg["password"],
    )
    return connector


def test_pg_decimal_and_temporal_semantics(pg: dict[str, Any]) -> None:
    connector = _pg_connector(pg)
    try:
        instant = _rows(
            _raw(
                f"SELECT id, amount, note, at FROM {PG_TABLE}",
                _schema("instant", id="int", amount="decimal(12,2)", note="string", at="datetime"),
            ),
            connector,
        )
        assert instant[0]["amount"] == decimal.Decimal("1.23")
        assert instant[0]["note"] == "hello"
        assert instant[0]["at"].utcoffset() == dt.timedelta(0)

        wall = _rows(
            _raw(
                f"SELECT id, wall FROM {PG_TABLE}",
                _schema(id="int", wall="datetime"),
            ),
            connector,
        )
        assert wall[0]["wall"].utcoffset() is None
        assert wall[0]["wall"].microsecond == 654321
    finally:
        connector.close()


def test_pg_jsonb_must_be_cast_to_text(pg: dict[str, Any]) -> None:
    connector = _pg_connector(pg)
    try:
        with pytest.raises(ConnError) as caught:
            _rows(_raw(f"SELECT payload FROM {PG_TABLE}", _schema(payload="string")), connector)
        assert caught.value.kind == "encoding"
        assert "::text" in str(caught.value)

        rows = _rows(_raw(f"SELECT payload::text AS payload FROM {PG_TABLE}", _schema(payload="string")), connector)
        assert json.loads(rows[0]["payload"]) == {"a": 1}
    finally:
        connector.close()


def test_pg_uuid_and_interval_are_rejected(pg: dict[str, Any]) -> None:
    connector = _pg_connector(pg)
    try:
        with pytest.raises(ConnError) as caught:
            _rows(_raw(f"SELECT uid FROM {PG_TABLE}", _schema(uid="string")), connector)
        assert caught.value.kind == "encoding"
        assert "::text" in str(caught.value)

        with pytest.raises(ConnError) as caught:
            _rows(_raw(f"SELECT wait FROM {PG_TABLE}", _schema(wait="string")), connector)
        assert caught.value.kind == "encoding"
    finally:
        connector.close()


def test_pg_write_then_read_round_trip(pg: dict[str, Any]) -> None:
    connector = _pg_connector(pg)
    try:
        schema = _schema(id="int", amount="decimal(12,2)", note="string")
        rows = [{"id": PG_ID, "amount": decimal.Decimal("9.87"), "note": "回写"}]
        payload = encode_payload(schema, rows)
        chunk = Chunk(
            kind=CHUNK_KIND_DATA,
            chunk_id="c-once",
            ordinal=0,
            rows=rows,
            row_count=len(rows),
            bytes=len(payload),
            payload=payload,
            schema=schema,
        )
        spec = WriteSpec(
            table=PG_TABLE,
            match_keys=["id"],
            mapping={"id": "id", "amount": "amount", "note": "note"},
            update_columns=["amount", "note"],
        )
        stats = connector.write_chunks(spec, [chunk])
        assert stats.rows_written == 1

        back = _rows(
            _raw(
                f"SELECT id, amount, note FROM {PG_TABLE}",
                _schema(id="int", amount="decimal(12,2)", note="string"),
            ),
            connector,
        )
        assert back[0]["amount"] == decimal.Decimal("9.87")
        assert back[0]["note"] == "回写"
    finally:
        connector.close()


# --------------------------------------------------------------------------- #
# MySQL
# --------------------------------------------------------------------------- #
MYSQL_DB = f"dfc_type_boundary_{_SUFFIX}"


@pytest.fixture(scope="module")
def mysql() -> Iterator[dict[str, Any]]:
    password = _require("DFC_MYSQL_PW")
    pymysql = pytest.importorskip("pymysql")
    host = os.environ.get("DFC_MYSQL_HOST", "127.0.0.1")
    port = int(os.environ.get("DFC_MYSQL_PORT", "3306"))
    conn = pymysql.connect(
        host=host,
        port=port,
        user=os.environ.get("DFC_MYSQL_USER", "root"),
        password=password,
        autocommit=True,
        charset="utf8mb4",
    )
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE `{MYSQL_DB}`")
    cur.execute(f"DROP TABLE IF EXISTS `{MYSQL_DB}`.`t`")
    cur.execute(
        f"""
        CREATE TABLE `{MYSQL_DB}`.`t` (
            id int PRIMARY KEY,
            ts TIMESTAMP(6) NOT NULL,
            dt DATETIME(6) NOT NULL,
            amount DECIMAL(10,2) NOT NULL,
            js JSON NOT NULL
        )
        """
    )
    cur.execute(f"SET time_zone = '+00:00'")
    cur.execute(
        f"INSERT INTO `{MYSQL_DB}`.`t` VALUES (%s, %s, %s, %s, %s)",
        (1, "2026-01-02 03:04:05.123456", "2026-01-02 03:04:05.654321", decimal.Decimal("1.23"), json.dumps({"a": 1})),
    )
    yield {
        "password": password,
        "host": host,
        "port": port,
        "db_name": MYSQL_DB,
        "user": os.environ.get("DFC_MYSQL_USER", "root"),
    }
    cur.execute(f"DROP DATABASE IF EXISTS `{MYSQL_DB}`")
    conn.close()


def test_mysql_timestamp_utc_vs_datetime_wall(mysql: dict[str, Any]) -> None:
    connector = MySQLConnector()
    connector.connect(
        {
            "config": {
                "host": mysql["host"],
                "port": mysql["port"],
                "db_name": mysql["db_name"],
                "user": mysql["user"],
            }
        },
        mysql["password"],
    )
    try:
        ts_rows = _rows(
            _raw("SELECT id, ts FROM t", _schema("instant", id="int", ts="datetime")),
            connector,
        )
        assert ts_rows[0]["ts"].utcoffset() == dt.timedelta(0)
        assert ts_rows[0]["ts"].microsecond == 123456

        wall_rows = _rows(
            _raw(
                "SELECT id, dt, amount, js FROM t",
                _schema(id="int", dt="datetime", amount="decimal(10,2)", js="string"),
            ),
            connector,
        )
        assert wall_rows[0]["dt"].utcoffset() is None
        assert wall_rows[0]["dt"].microsecond == 654321
        assert wall_rows[0]["amount"] == decimal.Decimal("1.23")
        assert json.loads(wall_rows[0]["js"]) == {"a": 1}
    finally:
        connector.close()
