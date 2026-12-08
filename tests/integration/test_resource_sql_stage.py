"""W-RU-SQL：只读 SQL 资源刷新在 stage 槽上的自动化验收（task-160）。

验收判据（`docs/impl/验收报告-L1L2L3-Windows.md` 的 W-RU-SQL）：只读 SQL 资源刷新
能得到「一份定版的快照」，且快照的账目字段（sha256 / size_bytes / row_count / columns）
与编解码器对一个真实结果集算出来的完全一致；同一份来源重复刷新不产生重复版本；
两个数据源各自的数据不会串到对方的快照里。

**这里同时钉住一条设计缺口（不是本用例的失败）**：`docs/design/测试与验收.md:276`
的「阶段槽」指的是执行面节点配额账 `dfc_stage_node_reservation`（`slots>0`、
`state ∈ active|released`，见 `dfc/store/migrations/0008_runtime_exec.sql:42-50`），
而资源刷新走的是控制面进程里的 `dfc/runtime/resources/refresh.py:395`
`refresh_resource()` → `:251 read_all()`：它自己连数据源（
`dfc/runtime/connectors/sql.py:605 PostgresConnector`），全程不经 node / executor /
预留表。`refresh.py` 里出现的 `slots` 是 **cron 时间槽**（`:550 due_slots`、
`:584 slots.append(step)`），与预留表的 `slots` 同名不同物。因此
`test_query_refresh_publishes_snapshot_matching_codec_pack` 断言的「刷新前后预留表
行数与 active 计数不变」是**当前实现的真实语义**，不是通过条件；要真正「在阶段槽上
跑 SQL」，得先有设计层的执行接入，本文件不为它造桩。

验证边界：真实 PG 已连（同一实例的两个数据库），但没有跨库事务、没有大结果集/分页
续传，也没有慢查询超时路径。
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any, Iterator

import pytest
import support
from psycopg.types.json import Jsonb

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources import refresh as refresh_mod
import functools
from rt_ports import PORTS

_refresh_resource = functools.partial(refresh_mod.refresh_resource, ports=PORTS)
from dfc.services.crypto import pack_credentials
from dfc.services.resource import sources as sources_service
from dfc.store.pg import Database

#: 第二个数据库：同一个 PG 实例、独立库名，用来证明两份来源互不串味。
SECOND_DB = "dfc_ru_sql1_b"

#: 来源表名带本次运行独占后缀：只 DROP 自己建的表，不在共用测试库里抢固定名（审计 T09）。
_SUFFIX = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
SRC_TABLE = f"src_a_{_SUFFIX}"


def _test_db_name() -> str:
    """测试库名，必须与 `tests/support.py::test_dsn` 的默认值一致。

    历史上这里用 `dfc_ru_sql1` 当兜底：未显式设置 `DFC_TEST_DB` 时，`src_a` 会被
    建到另一条库上，而「拒绝写语句不打库」最后又回 `api_db` 查 `src_a`，于是假失败。
    """

    return os.environ.get("DFC_TEST_DB") or "dfc_test"

#: 表结构与行都写死，好让期望值可以用 `codec.pack` 手工算出来再和落库值比。
ROWS = [
    {"code": 1, "name": "alpha"},
    {"code": 2, "name": "beta"},
    {"code": 3, "name": "gamma"},
]
SECOND_ROWS = [
    {"code": 7, "name": "zeta"},
    {"code": 8, "name": "eta"},
]

SQL_MAIN = f"SELECT code, name FROM {SRC_TABLE} ORDER BY code"

#: 资源字典的列定义（刷新定版要按它冻结行 schema，§6.3.3）。
#: 字段名必须等于**来源列名**：connector 交出来的行是按结果集列名做键的，而
#: `refresh.row_schema_of_contract` 直接拿 `field_id` 当载荷键（显示名不算身份）。
DRAFT_SCHEMA = {
    "fields": [
        {"field_id": "code", "name": "code", "type": "int64", "nullable": False, "default": None},
        {"field_id": "name", "name": "name", "type": "string", "nullable": False, "default": None},
    ],
    "codec_version": 1,
}
#: 来源表 `code` 列是主键，字典的唯一键就取它。
DRAFT_UNIQUE_KEY = ["code"]


def _conninfo(db_name: str) -> dict[str, Any]:
    """按 tests 既有的环境变量口径拼连接参数（不新增配置键）。"""
    return {
        "host": os.environ.get("DFC_PGHOST") or "127.0.0.1",
        "port": int(os.environ.get("DFC_PGPORT") or 5432),
        "user": os.environ.get("DFC_PGUSER") or "postgres",
        "password": os.environ.get("DFC_PGPW") or "",
        "dbname": db_name,
    }


async def _db(dsn: str) -> Database:
    database = Database(dsn, name="dfc-test-ru-sql", min_size=1, max_size=2)
    await database.open()
    return database


async def _execute(dsn: str, sql: str, params: tuple = ()) -> int:
    database = await _db(dsn)
    try:
        return await database.execute(sql, params)
    finally:
        await database.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    database = await _db(dsn)
    try:
        return await database.fetch_all(sql, params)
    finally:
        await database.close()


def _ensure_database(db_name: str) -> None:
    """库不存在就建：测试库与第二库都走这里，避免依赖开发机上的历史库。"""
    import psycopg

    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db_name,)).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{db_name}"')


def _create_source_table(db_name: str, rows: list[dict[str, Any]]) -> None:
    """在指定库里建一张真实的业务表并填数据（刷新时由 connector 真连真读）。"""
    import psycopg

    _ensure_database(db_name)
    with psycopg.connect(**_conninfo(db_name)) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {SRC_TABLE}")
            cursor.execute(
                f"CREATE TABLE {SRC_TABLE} (code INTEGER PRIMARY KEY, name TEXT NOT NULL)"
            )
            for row in rows:
                cursor.execute(
                    f"INSERT INTO {SRC_TABLE} (code, name) VALUES (%s, %s)",
                    (row["code"], row["name"]),
                )
        conn.commit()


@pytest.fixture(scope="module", autouse=True)
def _drop_source_tables_after_run() -> Iterator[None]:
    """收尾删掉本次运行独占的来源表（名字带后缀，删掉的只可能是本测试建的）。"""
    yield
    import psycopg

    for db_name in {_test_db_name(), SECOND_DB}:
        try:
            with psycopg.connect(**_conninfo(db_name), autocommit=True) as conn:
                conn.execute(f"DROP TABLE IF EXISTS {SRC_TABLE}")
        except Exception:  # noqa: BLE001 - 收尾尽力而为，不改变用例结论
            pass


async def _seed_datasource(dsn: str, ds_id: str, *, name: str, db_name: str) -> str:
    """插一条真实可用的数据源行：口令用 `pack_credentials` 加密，刷新时能解开。"""
    cipher = pack_credentials(
        support.KEYRING,
        ds_id,
        {"username": os.environ.get("DFC_PGUSER") or "postgres", "password": os.environ.get("DFC_PGPW") or ""},
    )
    assert cipher, "凭据加密失败：pack_credentials 返回空"
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " cred_cipher, status, table_count, last_probe, remark, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'postgresql', 'PostgreSQL', %s, %s, %s, %s, 'connected', 1, NULL, NULL,"
        " now(), now(), 'ws_test', 'cat_test')",
        (
            ds_id,
            name,
            os.environ.get("DFC_PGHOST") or "127.0.0.1",
            db_name,
            os.environ.get("DFC_PGUSER") or "postgres",
            cipher,
        ),
    )
    return ds_id


async def _seed_user(dsn: str) -> str:
    row = await _fetch_all(dsn, "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1")
    assert row, "测试库里没有 dfc_user：bootstrap 没跑起来"
    return str(row[0]["id"])


async def _seed_resource(
    dsn: str, resource_id: str, *, name: str, ds_id: str, sql: str, created_by: str
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, remark, source_kind, source_revision, source_ds_id, source_ref,"
        " source_sql, refresh_cron, current_version_id, last_checked_at, created_by, created_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, NULL, 'query', 1, %s, NULL, %s, NULL, NULL, NULL, %s, now(), 'ws_test', 'cat_test')",
        (resource_id, name, ds_id, sql, created_by),
    )
    # 建资源时接口面会同时落一行字典契约（`dictionary.create_resource` 的 INSERT），
    # 刷新定版按它派生冻结行 schema；不 seed 就会以「缺 schema」失败。
    await _execute(
        dsn,
        "INSERT INTO dfc_resource_draft (resource_id, schema_json, unique_key_json,"
        " draft_revision, updated_by, updated_at) VALUES (%s, %s, %s, 1, %s, now())",
        (resource_id, Jsonb(DRAFT_SCHEMA), Jsonb(DRAFT_UNIQUE_KEY), created_by),
    )
    return resource_id


async def _versions(dsn: str, resource_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT id, version_no, payload, sha256, size_bytes, row_count, columns"
        "  FROM dfc_resource_version WHERE resource_id = %s ORDER BY version_no",
        (resource_id,),
    )


async def _slot_snapshot(dsn: str) -> tuple[int, int]:
    rows = await _fetch_all(
        dsn,
        "SELECT count(*) AS total, count(*) FILTER (WHERE state = 'active') AS active"
        "  FROM dfc_stage_node_reservation",
    )
    return int(rows[0]["total"]), int(rows[0]["active"])


def _super_user() -> dict[str, Any]:
    return {"id": "u-super", "account": "admin", "name": "admin", "role": "super"}


def _assert_snapshot_matches(version: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    """落库快照与「对同一结果集手工算出来的快照」逐字段对齐。"""
    expected = codec.pack(rows)
    assert int(version["row_count"]) == len(rows), version
    assert version["sha256"] == expected.sha256, (version["sha256"], expected.sha256)
    assert int(version["size_bytes"]) == expected.size_bytes, version
    assert json.loads(version["columns"]) == list(expected.columns), version
    assert codec.decode(version["payload"]) == rows, version


def test_query_refresh_publishes_snapshot_matching_codec_pack(api_db: str) -> None:
    """单库基线：真连库跑只读 SQL，快照账目与 `codec.pack` 完全一致，且不占 stage 槽。"""

    async def scenario() -> None:
        _create_source_table(_test_db_name(), ROWS)
        user_id = await _seed_user(api_db)
        await _seed_datasource(
            api_db, "ds_sql_a", name="只读 SQL 源", db_name=_test_db_name()
        )
        await _seed_resource(
            api_db,
            "r_sql_a",
            name="只读 SQL 资源",
            ds_id="ds_sql_a",
            sql=SQL_MAIN,
            created_by=user_id,
        )
        await _execute(
            api_db,
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES ('nd_sql', 'nd_sql', '10.9.0.1', 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        )
        slots_before = await _slot_snapshot(api_db)
        node_before = await _fetch_all(
            api_db, "SELECT running, quota FROM dfc_node WHERE id = 'nd_sql'"
        )

        database = await _db(api_db)
        try:
            outcome = await _refresh_resource(database, "r_sql_a", keyring=support.KEYRING)
        finally:
            await database.close()

        assert outcome.status == "refreshed", outcome.to_json()
        assert outcome.row_count == len(ROWS), outcome.to_json()

        versions = await _versions(api_db, "r_sql_a")
        assert len(versions) == 1, versions
        _assert_snapshot_matches(versions[0], ROWS)
        assert versions[0]["sha256"] == outcome.sha256, (versions[0]["sha256"], outcome.sha256)

        # 资源刷新是控制面直连，不经过执行面：预留表与节点配额账都不该被碰。
        assert await _slot_snapshot(api_db) == slots_before, "资源刷新不应改动 stage 槽预留"
        node_after = await _fetch_all(api_db, "SELECT running, quota FROM dfc_node WHERE id = 'nd_sql'")
        assert node_after == node_before, "资源刷新不应改动节点配额账"

    support.run(scenario)


def test_two_datasources_keep_their_own_snapshots(api_db: str) -> None:
    """两个独立数据源（同实例两个库）：各自快照与自己的结果集一致，互不串味。"""

    async def scenario() -> None:
        main_db = _test_db_name()
        _create_source_table(main_db, ROWS)
        _create_source_table(SECOND_DB, SECOND_ROWS)
        user_id = await _seed_user(api_db)
        await _seed_datasource(api_db, "ds_sql_a", name="只读 SQL 源 A", db_name=main_db)
        await _seed_datasource(api_db, "ds_sql_b", name="只读 SQL 源 B", db_name=SECOND_DB)
        await _seed_resource(
            api_db, "r_sql_a", name="资源 A", ds_id="ds_sql_a", sql=SQL_MAIN, created_by=user_id
        )
        await _seed_resource(
            api_db, "r_sql_b", name="资源 B", ds_id="ds_sql_b", sql=SQL_MAIN, created_by=user_id
        )

        database = await _db(api_db)
        try:
            first = await _refresh_resource(database, "r_sql_a", keyring=support.KEYRING)
            second = await _refresh_resource(database, "r_sql_b", keyring=support.KEYRING)
        finally:
            await database.close()

        assert first.status == "refreshed", first.to_json()
        assert second.status == "refreshed", second.to_json()

        versions_a = await _versions(api_db, "r_sql_a")
        versions_b = await _versions(api_db, "r_sql_b")
        assert len(versions_a) == 1 and len(versions_b) == 1, (versions_a, versions_b)
        _assert_snapshot_matches(versions_a[0], ROWS)
        _assert_snapshot_matches(versions_b[0], SECOND_ROWS)
        # 同一个 SQL 文本、不同库 → 指纹必须不同，否则说明有一侧读错了库。
        assert versions_a[0]["sha256"] != versions_b[0]["sha256"]

    support.run(scenario)


def test_unchanged_source_does_not_create_a_second_version(api_db: str) -> None:
    """同一份来源重复刷新：第二次如实回报「无变化」，版本表只有一条。"""

    async def scenario() -> None:
        main_db = _test_db_name()
        _create_source_table(main_db, ROWS)
        user_id = await _seed_user(api_db)
        await _seed_datasource(api_db, "ds_sql_a", name="只读 SQL 源", db_name=main_db)
        await _seed_resource(
            api_db, "r_sql_a", name="只读 SQL 资源", ds_id="ds_sql_a", sql=SQL_MAIN, created_by=user_id
        )

        database = await _db(api_db)
        try:
            first = await _refresh_resource(database, "r_sql_a", keyring=support.KEYRING)
            again = await _refresh_resource(database, "r_sql_a", keyring=support.KEYRING)
        finally:
            await database.close()

        assert first.status == "refreshed", first.to_json()
        assert again.status == "unchanged", again.to_json()
        assert again.sha256 == first.sha256, (again.sha256, first.sha256)
        versions = await _versions(api_db, "r_sql_a")
        assert len(versions) == 1, versions
        _assert_snapshot_matches(versions[0], ROWS)

    support.run(scenario)


def test_write_statement_is_rejected_before_any_query_runs(api_db: str) -> None:
    """写语句在规范化入口就被拒（不是等到连库）：`source.sql` 只允许单条 SELECT / WITH。"""

    async def scenario() -> None:
        main_db = _test_db_name()
        _create_source_table(main_db, ROWS)
        await _seed_datasource(api_db, "ds_sql_a", name="只读 SQL 源", db_name=main_db)

        database = await _db(api_db)
        try:
            # 三道闸各撞一次：不以 SELECT/WITH 开头、多语句、含写/管理关键字。
            for bad, hint in (
                (f"DELETE FROM {SRC_TABLE}", "只允许单条只读查询（SELECT / WITH）"),
                (f"SELECT 1; DELETE FROM {SRC_TABLE}", "只允许单条只读查询"),
                (f"SELECT * FROM {SRC_TABLE} FOR UPDATE", "查询里不能包含写操作或管理语句"),
            ):
                with pytest.raises(ApiError) as caught:
                    await sources_service.normalize_source(
                        database,
                        "ws_test",
                        "query",
                        {"datasource_id": "ds_sql_a", "sql": bad},
                        user=_super_user(),
                    )
                assert caught.value.err == "common.bad_param", (bad, caught.value.err)
                assert hint in caught.value.message, (bad, caught.value.message)
        finally:
            await database.close()

        # 表还在、行数没变：拒绝发生在执行之前，而不是执行后才报错。
        rows = await _fetch_all(api_db, f"SELECT code FROM {SRC_TABLE} ORDER BY code")
        assert [row["code"] for row in rows] == [1, 2, 3], rows

    support.run(scenario)
