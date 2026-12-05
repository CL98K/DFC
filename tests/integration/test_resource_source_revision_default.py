"""`dfc_resource.source_revision` 没有列默认值（D-239，契约 :1661 / :1663）。

`0046_resource_source_revision_and_version_freeze.sql` 把语义写成约束

    ck_resource_source_revision CHECK ((source_kind='manual') = (source_revision IS NULL))

即人工字典必须为 NULL、非人工必须有值；但列本身在建表（`0011`）与加列（`0046:28`）时都
带 `DEFAULT 1`。这个默认值对非人工 kind 恰好合法、对 manual kind 必然违约，等于把「漏写
这一列」变成一个与内容无关的约束冲突——写库的人看到的是 CHECK 报错，而不是「你少写了
一列」。`0086_resource_source_revision_default.sql` 去掉该默认值，本文件锁四件事：

1. 列默认值确实为 NULL（迁移生效，且没被后续迁移悄悄加回来）；
2. **不写 `source_revision` 直插 manual 现在成功**——这是本卡的核心价值：满足 CHECK 的
   那条路径（NULL）不再被默认值破坏；
3. 不写 `source_revision` 直插 upload / query 仍被 CHECK 拒——去掉默认值不是放宽约束，
   非人工仍然必须显式给值；
4. 走 API 创建的 manual / upload / query 落库分别是 `NULL` / `1` / `1`，与契约 :1661 的
   响应口径一致（应用层 `dfc/services/resource/dictionary.py:1162` 显式给值，本卡不改它）。
"""

from __future__ import annotations

import contextlib
import uuid
from typing import Any, Iterator

import psycopg
import pytest

import support

from dfc.web.handlers.ext import resources as resource_handlers

CONSTRAINT = "ck_resource_source_revision"
DEFAULT_WORKSPACE = "ws_test"
ROLE_KEY = "role_srcrev"
USER_ID = "u_srcrev"

DOMAIN_ROUTES = list(resource_handlers.ROUTES)


# --------------------------------------------------------------------------- #
# 库侧基础设施
# --------------------------------------------------------------------------- #
@contextlib.contextmanager
def _tx(dsn: str) -> Iterator[psycopg.Cursor]:
    """一个事务内的游标；退出即回滚，直插用例不往测试库留数据。"""
    with psycopg.connect(dsn) as conn:
        conn.autocommit = False
        with conn.cursor() as cur:
            try:
                yield cur
            finally:
                conn.rollback()


def _seed_actor(cur: psycopg.Cursor) -> None:
    """dfc_resource.created_by 有 FK，直插前先造一个角色 + 用户（幂等）。"""
    cur.execute(
        "INSERT INTO dfc_role(key, name, builtin, created_at) VALUES (%s, %s, 0, now())"
        " ON CONFLICT (key) DO NOTHING",
        (ROLE_KEY, ROLE_KEY),
    )
    cur.execute(
        "INSERT INTO dfc_user(id, account, name, role, password_hash, created_at)"
        " VALUES (%s, %s, %s, %s, 'x', now()) ON CONFLICT (id) DO NOTHING",
        (USER_ID, USER_ID, USER_ID, ROLE_KEY),
    )


def _insert_without_revision(cur: psycopg.Cursor, rid: str, kind: str) -> None:
    """直插一行资源头，**故意不写 `source_revision`**（本文件的前提）。"""
    cur.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, created_by, created_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, now(), 'ws_test', 'cat_test')",
        (rid, rid, kind, USER_ID),
    )


def _rid() -> str:
    return "res_" + uuid.uuid4().hex[:16]


def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


# --------------------------------------------------------------------------- #
# 1. 列默认值已去掉
# --------------------------------------------------------------------------- #
def test_column_has_no_default(migrated_dsn: str) -> None:
    rows = _fetch(
        migrated_dsn,
        "SELECT column_default, is_nullable, data_type"
        "  FROM information_schema.columns"
        " WHERE table_schema = current_schema()"
        "   AND table_name = 'dfc_resource' AND column_name = 'source_revision'",
    )
    assert len(rows) == 1, "dfc_resource.source_revision 不存在：0046 没被 apply"
    column_default, is_nullable, data_type = rows[0]
    assert column_default is None, (
        f"列默认值必须为 NULL（0086 的 DROP DEFAULT 没生效或被加回来了），实际 {column_default!r}"
    )
    # 去掉默认值不改变可空性（D-237 可空 vs NOT NULL 不在本卡范围）
    assert is_nullable == "YES"
    assert data_type == "bigint"


# --------------------------------------------------------------------------- #
# 2. 核心价值：不写 source_revision 直插 manual 现在成功
# --------------------------------------------------------------------------- #
def test_manual_insert_without_revision_succeeds(migrated_dsn: str) -> None:
    """manual 的正确取值就是 NULL，去掉默认值后「漏写」正好落在合法值上。

    改前（列带 DEFAULT 1）同一句 SQL 会撞 ck_resource_source_revision——这正是 D-239
    记录的自相矛盾。
    """
    rid = _rid()
    with _tx(migrated_dsn) as cur:
        _seed_actor(cur)
        _insert_without_revision(cur, rid, "manual")
        cur.execute(
            "SELECT source_kind, source_revision FROM dfc_resource WHERE id = %s", (rid,)
        )
        assert cur.fetchone() == ("manual", None)


# --------------------------------------------------------------------------- #
# 3. 非人工 kind 仍必须显式给值
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", ["upload", "query"])
def test_non_manual_insert_without_revision_is_rejected(
    migrated_dsn: str, kind: str
) -> None:
    """去掉默认值不是放宽约束：非人工漏写照样被 CHECK 拒。"""
    rid = _rid()
    with _tx(migrated_dsn) as cur:
        _seed_actor(cur)
        with pytest.raises(psycopg.errors.CheckViolation) as excinfo:
            _insert_without_revision(cur, rid, kind)
    assert excinfo.value.diag.constraint_name == CONSTRAINT, (
        f"被拒的理由必须正是 source_revision 约束，实际是 {excinfo.value.diag.constraint_name!r}"
    )


@pytest.mark.parametrize("kind", ["upload", "query"])
def test_non_manual_insert_with_explicit_value_succeeds(
    migrated_dsn: str, kind: str
) -> None:
    """显式写 1 就是非人工 kind 的正确姿势（写路径必须自己声明意图）。"""
    rid = _rid()
    with _tx(migrated_dsn) as cur:
        _seed_actor(cur)
        cur.execute(
            "INSERT INTO dfc_resource"
            " (id, name, source_kind, source_revision, created_by, created_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, 1, %s, now(), 'ws_test', 'cat_test')",
            (rid, rid, kind, USER_ID),
        )
        cur.execute("SELECT source_revision FROM dfc_resource WHERE id = %s", (rid,))
        assert cur.fetchone() == (1,)


# --------------------------------------------------------------------------- #
# 4. 走 API 建资源：落库 NULL / 1 / 1（契约 :1661 的响应口径）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _schema() -> dict[str, Any]:
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
        ],
        "codec_version": 1,
    }


def test_api_created_resources_get_expected_revision(api_db: str, monkeypatch) -> None:
    """manual → NULL，upload/query → 1；应用层显式给值，本卡不改它。"""
    suffix = uuid.uuid4().hex[:8]
    ds_id = f"ds_{suffix}"
    input_id = f"fi_{suffix}"

    admin = _fetch(api_db, "SELECT id FROM dfc_user ORDER BY created_at LIMIT 1")
    assert admin, "api_db 应已 bootstrap 出引导超管"
    owner = admin[0][0]

    _execute(
        api_db,
        "INSERT INTO dfc_datasource"
        " (id, name, type, type_label, host, db_user, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'postgresql', 'PostgreSQL', '127.0.0.1', 'u', now(), now(), 'ws_test', 'cat_test')",
        (ds_id, f"ds-{suffix}"),
    )
    _execute(
        api_db,
        "INSERT INTO dfc_file_input"
        " (id, ds_id, owner, filename, state, byte_size, sha256, format, compression,"
        "  parse_options, schema_json, parser_version, manifest_hash, storage_ref,"
        "  created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, 'f.csv', 'ready', 1, %s, 'csv', 'none', '{}',"
        "  '{\"fields\": []}', 'test-1', %s, %s, now(), now(), 'ws_test', 'cat_test')",
        (input_id, ds_id, owner, "0" * 64, "0" * 64, f"mem://{suffix}"),
    )

    _mount_routes(monkeypatch)

    async def _scenario() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            bodies = {
                "manual": {},
                "upload": {"source": {"datasource_id": ds_id, "input_id": input_id}},
                "query": {
                    "source": {"datasource_id": ds_id, "sql": "select 1 as sku, 't' as title"}
                },
            }
            for kind, extra in bodies.items():
                resp = await api.post(
                    "/resources",
                    token=token,
                    headers={"Idempotency-Key": str(uuid.uuid4())},
                    body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
                        "workspace_id": DEFAULT_WORKSPACE,
                        "name": f"srcrev-{kind}-{suffix}",
                        "source_kind": kind,
                        "schema": _schema(),
                        "unique_key": ["sku"],
                        **extra,
                    },
                )
                assert resp.status == 201, f"{kind}: {resp.raw}"
                expected = None if kind == "manual" else 1
                assert resp.data.get("source_revision") == expected, (
                    f"{kind} 的响应 source_revision 应为 {expected!r}：{resp.raw}"
                )

    support.run(_scenario)

    rows = dict(
        _fetch(
            api_db,
            "SELECT source_kind, source_revision FROM dfc_resource WHERE name LIKE %s",
            (f"srcrev-%-{suffix}",),
        )
    )
    assert rows == {"manual": None, "upload": 1, "query": 1}, f"落库值不符：{rows}"
