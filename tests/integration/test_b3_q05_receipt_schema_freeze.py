"""B3 Q05：刷新执行侧必须按回执冻结的字典结构发布版本（审计 §10 Q06）。

回执在 `_publish_refresh`（`dfc/services/resource/dictionary.py:3196-3222`）里冻结了
`source_revision` / `source_view` / `refresh_schedule` / `schema_digest`，但执行侧
`dfc/runtime/resources/refresh.py` 只 `_draft_contract()` 读**当前** draft，从不比对
冻结值。于是回执开出后如果有人改了字典结构，新来源的数据会被挂到旧回执下：回执说
「按 S1 刷新」，落库版本的 `schema_digest` 却是 S2，回执的存证意义被抹掉。

本文件用真库闭环三件事：

1. draft 结构在回执开出后被改 → 刷新**不**发布新版本；
2. 回执以 `schema_changed` 收尾，客户可读说明，不抛裸异常、不伪造成功；
3. 结构没变时刷新照常发布（证明拦截不是「一律拒绝」）。
"""

from __future__ import annotations

import contextlib
import os
import uuid
from typing import Any, AsyncIterator, Iterator

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.common import jsonx
from dfc.runtime.resources import refresh as refresh_mod
import functools
from rt_ports import PORTS

_refresh_resource = functools.partial(refresh_mod.refresh_resource, ports=PORTS)
from dfc.runtime.resources import store as store_mod
from dfc.services.auth import perm
from dfc.services.crypto import pack_credentials
from dfc.services.resource import receipts as receipts_service
from dfc.store.pg import Database

#: 来源表名带本次运行独占后缀：只碰本测试建的表，不在共用测试库里抢固定名。
_SUFFIX = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
SRC_TABLE = f"src_q05_{_SUFFIX}"

ROWS = [{"code": 1, "name": "alpha"}, {"code": 2, "name": "beta"}]
SQL_MAIN = f"SELECT code, name FROM {SRC_TABLE} ORDER BY code"

#: 字典列定义：字段名等于来源列名（connector 按结果集列名做键，`refresh` 用 field_id 当载荷键）。
DRAFT_SCHEMA = {
    "fields": [
        {"field_id": "code", "name": "code", "type": "int64", "nullable": False, "default": None},
        {"field_id": "name", "name": "name", "type": "string", "nullable": False, "default": None},
    ],
    "codec_version": 1,
}
DRAFT_UNIQUE_KEY = ["code"]

#: 回执开出后发生的「有人改了字典结构」：只改显示名，field_id/类型不动，
#: 这样 connector 仍能按 field_id 绑行，漂移只体现在 `schema_digest` 上。
DRIFTED_SCHEMA = {
    "fields": [
        {"field_id": "code", "name": "编码", "type": "int64", "nullable": False, "default": None},
        {"field_id": "name", "name": "名称", "type": "string", "nullable": False, "default": None},
    ],
    "codec_version": 1,
}


def _test_db_name() -> str:
    """测试库名，与 `tests/support.py` 的口径一致（来源表建在同一个库上）。"""

    return os.environ.get("DFC_TEST_DB") or "dfc_test"


def _conninfo(db_name: str) -> dict[str, Any]:
    return {
        "host": os.environ.get("DFC_PGHOST") or "127.0.0.1",
        "port": int(os.environ.get("DFC_PGPORT") or 5432),
        "user": os.environ.get("DFC_PGUSER") or "postgres",
        "password": os.environ.get("DFC_PGPW") or "",
        "dbname": db_name,
    }


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    database = Database(dsn, min_size=1, max_size=2)
    await database.open()
    try:
        return await database.fetch_all(sql, params)
    finally:
        await database.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> int:
    database = Database(dsn, min_size=1, max_size=2)
    await database.open()
    try:
        return await database.execute(sql, params)
    finally:
        await database.close()


@contextlib.asynccontextmanager
async def _database(dsn: str) -> AsyncIterator[Database]:
    database = Database(dsn, min_size=1, max_size=2)
    await database.open()
    try:
        yield database
    finally:
        await database.close()


def _create_source_table(db_name: str) -> None:
    import psycopg

    with psycopg.connect(**_conninfo(db_name)) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {SRC_TABLE}")
            cursor.execute(
                f"CREATE TABLE {SRC_TABLE} (code INTEGER PRIMARY KEY, name TEXT NOT NULL)"
            )
            for row in ROWS:
                cursor.execute(
                    f"INSERT INTO {SRC_TABLE} (code, name) VALUES (%s, %s)",
                    (row["code"], row["name"]),
                )
        conn.commit()


@pytest.fixture(scope="module", autouse=True)
def _source_table() -> Iterator[None]:
    """建本次运行独占的来源表，收尾时删掉（删的只可能是本测试建的）。"""
    _create_source_table(_test_db_name())
    yield
    import psycopg

    try:
        with psycopg.connect(**_conninfo(_test_db_name()), autocommit=True) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {SRC_TABLE}")
    except Exception:  # noqa: BLE001 - 收尾尽力而为，不改变用例结论
        pass


async def _seed_user(dsn: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1")
    assert rows, "测试库里没有 dfc_user：bootstrap 没跑起来"
    return str(rows[0]["id"])


async def _seed_datasource(dsn: str, ds_id: str, *, db_name: str) -> None:
    cipher = pack_credentials(
        support.KEYRING,
        ds_id,
        {
            "username": os.environ.get("DFC_PGUSER") or "postgres",
            "password": os.environ.get("DFC_PGPW") or "",
        },
    )
    assert cipher, "凭据加密失败：pack_credentials 返回空"
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " cred_cipher, status, table_count, last_probe, remark, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'postgresql', 'PostgreSQL', %s, %s, %s, %s, 'connected', 1, NULL, NULL,"
        " now(), now(), 'ws_test', 'cat_test')",
        (
            ds_id,
            f"q05-{ds_id}",
            os.environ.get("DFC_PGHOST") or "127.0.0.1",
            db_name,
            os.environ.get("DFC_PGUSER") or "postgres",
            cipher,
        ),
    )


async def _seed_resource(dsn: str, rid: str, *, ds_id: str, created_by: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, remark, source_kind, source_revision, source_ds_id,"
        " source_ref, source_sql, refresh_cron, current_version_id, last_checked_at, created_by,"
        " created_at, workspace_id, category_id)"
        " VALUES (%s, %s, NULL, 'query', 1, %s, NULL, %s, NULL, NULL, NULL, %s, now(),"
        " 'ws_test', 'cat_test')",
        (rid, f"q05-{rid}", ds_id, SQL_MAIN, created_by),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_resource_draft (resource_id, schema_json, unique_key_json,"
        " draft_revision, updated_by, updated_at) VALUES (%s, %s, %s, 1, %s, now())",
        (rid, Jsonb(DRAFT_SCHEMA), Jsonb(DRAFT_UNIQUE_KEY), created_by),
    )


async def _open_receipt(dsn: str, rid: str, *, requested_by: str, tag: str) -> str:
    """按 `_publish_refresh` 的口径开一条手动刷新回执（冻结当前 draft 的 digest）。"""
    async with _database(dsn) as database:
        schema, key_ids = await refresh_mod._draft_contract(database, rid)
        ds_row = await database.fetch_one(
            "SELECT revision FROM dfc_datasource WHERE id = %s", (f"ds_q05_{_SUFFIX}_{tag}",)
        )
        snapshot = {
            "source_revision": 1,
            "source": {"kind": "query", "datasource_id": f"ds_q05_{_SUFFIX}_{tag}", "sql": SQL_MAIN},
            "refresh_schedule": None,
            "schema_digest": store_mod.schema_fingerprint(schema, key_ids),
            "datasource_revision": int((ds_row or {}).get("revision") or 0),
            "note": "b3-q05",
        }
        refresh_id = f"rf_{uuid.uuid4().hex}"
        async with database.transaction() as conn:
            await receipts_service.open_receipt(
                conn,
                resource_id=rid,
                source_revision=1,
                trigger="manual",
                source_snapshot=snapshot,
                request_sha256=jsonx.canonical_digest(snapshot),
                refresh_id=refresh_id,
                requested_by=requested_by,
                permission_revision=await perm.current_revision(conn),
            )
    return refresh_id


async def _drift_draft(dsn: str, rid: str, *, updated_by: str) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_resource_draft SET schema_json = %s,"
        " draft_revision = draft_revision + 1, updated_by = %s, updated_at = now()"
        " WHERE resource_id = %s",
        (Jsonb(DRIFTED_SCHEMA), updated_by, rid),
    )


async def _receipt(dsn: str, refresh_id: str) -> dict[str, Any]:
    rows = await _fetch_all(
        dsn,
        "SELECT state, safe_error_code, safe_error_message"
        "  FROM dfc_resource_refresh WHERE id = %s",
        (refresh_id,),
    )
    assert rows, f"回执不存在：{refresh_id}"
    return rows[0]


async def _versions(dsn: str, rid: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT id, version_no, schema_digest FROM dfc_resource_version"
        " WHERE resource_id = %s ORDER BY version_no",
        (rid,),
    )


async def _run(api_db: str, *, drift: bool, ds_bump: bool = False) -> dict[str, Any]:
    tag = "d" if drift else ("c" if ds_bump else "b")
    rid = f"r_q05_{_SUFFIX}_{tag}"
    ds_id = f"ds_q05_{_SUFFIX}_{tag}"
    created_by = await _seed_user(api_db)
    await _seed_datasource(api_db, ds_id, db_name=_test_db_name())
    await _seed_resource(api_db, rid, ds_id=ds_id, created_by=created_by)
    refresh_id = await _open_receipt(api_db, rid, requested_by=created_by, tag=tag)
    if drift:
        await _drift_draft(api_db, rid, updated_by=created_by)
    if ds_bump:
        await _bump_datasource(api_db, ds_id)
    async with _database(api_db) as database:
        outcome = await _refresh_resource(
            database, rid, refresh_id=refresh_id, keyring=support.KEYRING
        )
    return {
        "outcome": outcome,
        "receipt": await _receipt(api_db, refresh_id),
        "versions": await _versions(api_db, rid),
    }


def test_refresh_refuses_when_draft_schema_drifted_after_receipt(api_db: str) -> None:
    """draft 在回执开出后被改：不发布版本，回执记 `schema_changed`。"""

    async def scenario() -> None:
        result = await _run(api_db, drift=True)
        outcome = result["outcome"]
        receipt = result["receipt"]
        assert not result["versions"], f"结构已漂移却照样发布了版本：{result['versions']}"
        assert outcome.status != "refreshed", outcome
        assert outcome.version_id is None, outcome
        assert str(receipt["state"]) == "failed", receipt
        assert str(receipt["safe_error_code"]) == "schema_changed", receipt
        assert "结构" in str(receipt["safe_error_message"]), receipt

    asyncio_run(scenario())


def test_refresh_publishes_when_schema_is_unchanged(api_db: str) -> None:
    """对照：结构没动时照常发布，回执成功——证明拦截不是「一律拒绝」。"""

    async def scenario() -> None:
        result = await _run(api_db, drift=False)
        outcome = result["outcome"]
        receipt = result["receipt"]
        assert outcome.status == "refreshed", outcome
        assert len(result["versions"]) == 1, result["versions"]
        assert str(receipt["state"]) == "succeeded", receipt
        assert str(receipt["safe_error_code"] or "") == "", receipt

    asyncio_run(scenario())


async def _bump_datasource(dsn: str, ds_id: str) -> None:
    """模拟「回执开出后有人改了数据源连接/凭据」：数据源编辑必 +1 revision。"""
    changed = await _execute(
        dsn,
        "UPDATE dfc_datasource SET revision = COALESCE(revision, 0) + 1 WHERE id = %s",
        (ds_id,),
    )
    assert changed == 1, f"数据源 revision 没更新到（rowcount={changed}）"


def test_refresh_refuses_when_datasource_config_changed_after_receipt(api_db: str) -> None:
    """数据源连接/凭据在回执开出后被改：不发布版本，回执记 `source_changed`。"""

    async def scenario() -> None:
        result = await _run(api_db, drift=False, ds_bump=True)
        outcome = result["outcome"]
        receipt = result["receipt"]
        assert not result["versions"], f"数据源已漂移却照样发布了版本：{result['versions']}"
        assert outcome.status != "refreshed", outcome
        assert outcome.version_id is None, outcome
        assert str(receipt["state"]) == "failed", receipt
        assert str(receipt["safe_error_code"]) == "source_changed", receipt
        assert "凭据" in str(receipt["safe_error_message"]), receipt

    asyncio_run(scenario())


def asyncio_run(coro: Any) -> Any:
    """跑一个协程场景（与同目录其它真库用例一致：一条用例一个事件循环）。"""
    import asyncio

    return asyncio.run(coro)
