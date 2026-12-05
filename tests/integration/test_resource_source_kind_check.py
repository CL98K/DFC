"""`dfc_resource.source_kind` 闭集 CHECK（D-195，架构 :4216）。

`dfc/store/migrations/0085_resource_source_kind_check.sql` 加了

    CHECK (source_kind IN ('manual', 'upload', 'query', 'objects')) NOT VALID

这把「来源类型」从应用层约定升成数据字典：`dfc/services/resource/dictionary.py:1097-1100`
只在 HTTP 入口校验，绕过 API 的写库（数据修复脚本、资产复制、将来的批量导入）原本可以
落进任意字符串。本文件锁四件事：

1. 约束真的在库里，且是 `NOT VALID`（只豁免存量行，新写入照检——正是设计要的语义）；
2. 闭集四值都能写，含**实现尚未产出**的 `objects`（约束按设计走，不按当下实现走；
   实现侧 `dfc/services/resource/sources.py:37` 只产三值，见用例 5）；
3. 闭集外的值被拒：`unknown`、空串、大小写变体、带空白——空串是最容易被「顺手拼出来」
   的脏值（`dfc/services/workspace/transfer.py:677` 的 `or ""` 兜底印证这条路存在）；
4. API 创建的 manual / upload / query 三类资源，落库的 `source_kind` 都在闭集内，
   即 0085 不会把现有实现写红。
"""

from __future__ import annotations

import contextlib
import uuid
from typing import Any, Iterator

import psycopg
import pytest

import support

from dfc.services.resource import sources as sources_service
from dfc.web.handlers.ext import resources as resource_handlers

#: 架构 :4216 的闭集原文（顺序即 DDL 顺序，便于对照）
CLOSED_SET = ("manual", "upload", "query", "objects")
CONSTRAINT = "ck_resource_source_kind"
DEFAULT_WORKSPACE = "ws_test"
ROLE_KEY = "role_srckind"
USER_ID = "u_srckind"

DOMAIN_ROUTES = list(resource_handlers.ROUTES)


# --------------------------------------------------------------------------- #
# 库侧基础设施（直插用例）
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


def _insert_resource(cur: psycopg.Cursor, rid: str, kind: str) -> None:
    """按闭集直插一行资源头。

    `source_revision` 显式给值：列默认 1，而 0046 的
    `ck_resource_source_revision CHECK ((source_kind='manual') = (source_revision IS NULL))`
    要求 manual 必须为 NULL——默认值只对非 manual 成立，所以这里不能省。
    """
    cur.execute(
        "INSERT INTO dfc_resource"
        " (id, name, source_kind, source_revision, created_by, created_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, %s, now(), 'ws_test', 'cat_test')",
        (rid, rid, kind, None if kind == "manual" else 1, USER_ID),
    )


def _rid() -> str:
    return "res_" + uuid.uuid4().hex[:16]


# --------------------------------------------------------------------------- #
# 1. 约束本身
# --------------------------------------------------------------------------- #
def test_constraint_exists_and_is_not_valid(migrated_dsn: str) -> None:
    """约束在库里、覆盖设计四值、且保持 NOT VALID（存量行豁免）。"""
    with _tx(migrated_dsn) as cur:
        cur.execute(
            "SELECT convalidated, pg_get_constraintdef(oid)"
            "  FROM pg_constraint"
            " WHERE conrelid = 'dfc_resource'::regclass AND conname = %s",
            (CONSTRAINT,),
        )
        row = cur.fetchone()

    assert row is not None, (
        f"dfc_resource 上找不到约束 {CONSTRAINT}：0085_resource_source_kind_check.sql 没被 apply，"
        "source_kind 又回到只有应用层校验的状态"
    )
    convalidated, definition = row
    assert convalidated is False, "0085 只加 NOT VALID 约束，不应被后续迁移悄悄 VALIDATE"
    assert "source_kind" in definition
    for value in CLOSED_SET:
        assert f"'{value}'" in definition, f"约束定义缺设计闭集值 {value!r}：{definition}"


# --------------------------------------------------------------------------- #
# 2. 闭集内可写（含设计预留的 objects）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", CLOSED_SET)
def test_closed_set_values_are_writable(migrated_dsn: str, kind: str) -> None:
    rid = _rid()
    with _tx(migrated_dsn) as cur:
        _seed_actor(cur)
        _insert_resource(cur, rid, kind)
        cur.execute("SELECT source_kind FROM dfc_resource WHERE id = %s", (rid,))
        assert cur.fetchone() == (kind,)


# --------------------------------------------------------------------------- #
# 3. 闭集外被拒
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", ["unknown", "", "MANUAL", " manual", "object"])
def test_values_outside_closed_set_are_rejected(migrated_dsn: str, kind: str) -> None:
    rid = _rid()
    with _tx(migrated_dsn) as cur:
        _seed_actor(cur)
        with pytest.raises(psycopg.errors.CheckViolation) as excinfo:
            _insert_resource(cur, rid, kind)
    assert excinfo.value.diag.constraint_name == CONSTRAINT, (
        f"被拒的理由必须正是闭集约束，实际是 {excinfo.value.diag.constraint_name!r}"
    )


# --------------------------------------------------------------------------- #
# 4. 实现只产闭集内三值（约束按设计四值落地不会写红现有代码）
# --------------------------------------------------------------------------- #
def test_implementation_kinds_are_subset_of_closed_set() -> None:
    assert set(sources_service.SOURCE_KINDS) <= set(CLOSED_SET), (
        "实现新产出了闭集外的 source_kind：0085 的约束会让这条写路径 500"
    )
    assert set(sources_service.KIND_LABELS) <= set(CLOSED_SET)


# --------------------------------------------------------------------------- #
# 5. API 创建三类资源，落库值都在闭集内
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


def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def test_api_created_resources_stay_inside_closed_set(api_db: str, monkeypatch) -> None:
    """三种来源类型各建一个资源，落库 `source_kind` 必须是闭集内值。"""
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
        # state='ready' 必须齐 schema_json / parser_version / manifest_hash
        # （dfc_file_input_check1），否则 load_file_input 也不会认这个输入。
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
                "query": {"source": {"datasource_id": ds_id, "sql": "select 1 as sku, 't' as title"}},
            }
            for kind, extra in bodies.items():
                body = {
                    "workspace_id": DEFAULT_WORKSPACE,
                    "category_id": support.TEST_CATEGORY_ID,
                    "name": f"srckind-{kind}-{suffix}",
                    "source_kind": kind,
                    "schema": _schema(),
                    "unique_key": ["sku"],
                    **extra,
                }
                resp = await api.post(
                    "/resources",
                    token=token,
                    headers={"Idempotency-Key": str(uuid.uuid4())},
                    body=body,
                )
                assert resp.status == 201, f"{kind}: {resp.raw}"

    support.run(_scenario)

    rows = _fetch(
        api_db,
        "SELECT source_kind FROM dfc_resource WHERE name LIKE %s ORDER BY name",
        (f"srckind-%-{suffix}",),
    )
    assert len(rows) == 3, f"三种来源类型应各落一行，实际 {rows}"
    for (kind,) in rows:
        assert kind in CLOSED_SET, f"API 写出了闭集外的 source_kind：{kind!r}"
    assert {kind for (kind,) in rows} == {"manual", "upload", "query"}
