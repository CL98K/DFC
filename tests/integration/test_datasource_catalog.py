"""数据源对象清单两端点的端到端回归（真实 PG + 真实 HTTP）。

覆盖：

- `GET /api/v1/datasources/{id}/tables`：已探测缓存的对象清单、平台表过滤、
  展示名（`public`/空 schema 用裸表名，其余 `schema.table`）、`column_count`、
  `probed`/`probed_at` 与 `count` 的口径；
- `GET /api/v1/datasources/{id}/tables/{table}/columns`：单表列清单的完整形状、
  `public.` 前缀退化裸名、跨 schema 的裸名不得误命中、未命中 404
  `datasource.table_not_found`；
- `supported=false` 的两类客户可见原因（只写不读 / 服务端缺驱动）；
- 两个端点的可见性口径：不可见空间与不存在同为 404 `datasource.not_found`；
- 两个端点都要求（数据源 / 连接 / 探测结构）read，自定义角色未授予时 403
  `auth.forbidden`。

契约与实现依据：`dfc/web/handlers/ext/datasource_catalog.py`（两个 handler 的
docstring：只读已探测缓存、不发起外部连接，契约 `docs/design/接口契约.md:788`；
不可见一律 404 不泄露存在性）；路由表当时只登记了 preview，这两个端点登记在
`docs/impl/文档与实现差异.md` §1 D-170。

说明：表结构缓存（`dfc_ds_table` / `dfc_ds_column`）由探测写入，这里直接落库造数，
不连任何外部数据源 —— 本文件断言的是「缓存怎么被读出来」，不是「探测怎么写进去」。
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import support

from dfc.services.auth import perm

from dfc import config
from dfc.services.meta import datasource as datasource_service
from dfc.services.meta import drivers
from dfc.store.pg import Database

KEYRING = config.SecretKeyring("k1", bytes(range(32)))

#: `GET /datasources/{id}/tables` 的响应键（实现的 `object_catalog` 返回 10 键）。
TABLE_LIST_KEYS = {
    "datasource_id",
    "type",
    "type_label",
    "source_class",
    "supported",
    "reason",
    "probed",
    "probed_at",
    "count",
    "tables",
}

#: 清单里每一项的键（只给列数，列由单表端点取；`column_count` 不是 `columns`）。
CATALOG_ITEM_KEYS = {"name", "comment", "row_est", "primary_key", "column_count"}

#: `GET /datasources/{id}/tables/{table}/columns` 的响应键（实现的 `table_columns` 返回 8 键）。
COLUMN_LIST_KEYS = {
    "datasource_id",
    "type",
    "type_label",
    "source_class",
    "probed_at",
    "table",
    "count",
    "columns",
}

#: 单表响应里 `table` 的键（不含 `columns` / `column_count`）。
TABLE_META_KEYS = {"name", "comment", "row_est", "primary_key"}

#: 单个列的键（`key` 取 `key_kind`，没有索引时是空串）。
COLUMN_KEYS = {"name", "type", "nullable", "key", "comment"}

#: 造数用的探测时刻：写入带时区的字面量，断言控制面统一格式化的输出。
PROBED_AT = "2026-11-20 10:00:00+08"
PROBED_AT_TEXT = "2026-11-20 10:00:00"


# --------------------------------------------------------------------------- #
# 夹具辅助
# --------------------------------------------------------------------------- #
def _run(api_db: str, monkeypatch, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db, keyring=KEYRING) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-catalog", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-catalog", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _seed_datasource(
    dsn: str,
    ds_id: str = "ds_catalog",
    *,
    name: str = "订单库",
    ds_type: str = "postgresql",
    type_label: str = "PostgreSQL",
    source_class: str = "sql",
    workspace_id: str = "ws_test",
    last_probe: str | None = PROBED_AT,
) -> None:
    """登记一个数据源（只造 `dfc_datasource` 行，不造缓存）。"""
    await _execute(
        dsn,
        """INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,
                                      status, table_count, last_probe, created_at, updated_at,
                                      source_class, workspace_id, category_id)
           VALUES (%s, %s, %s, %s, '10.0.0.31', 'shop', 'reader',
                   'connected', 0, %s, now(), now(), %s, %s, 'cat_test')""",
        (ds_id, name, ds_type, type_label, last_probe, source_class, workspace_id),
    )


async def _seed_table(
    dsn: str,
    ds_id: str,
    table: str,
    *,
    schema: str = "",
    comment: str | None = None,
    row_est: int | None = None,
    primary_key: str | None = None,
    columns: tuple[tuple[str, str, bool, str, str | None], ...] = (),
) -> None:
    """写一条探测缓存的表 + 它的列。

    `columns` 的每一项是 `(列名, 类型, 是否可空, key_kind, 注释)`，下标即 ordinal。
    """
    await _execute(
        dsn,
        """INSERT INTO dfc_ds_table (ds_id, table_name, schema_name, comment, row_est,
                                     primary_key, probed_at)
           VALUES (%s, %s, %s, %s, %s, %s, '2026-11-20 10:00:00')""",
        (ds_id, table, schema, comment, row_est, primary_key),
    )
    for ordinal, (col_name, data_type, nullable, key_kind, col_comment) in enumerate(
        columns, start=1
    ):
        await _execute(
            dsn,
            """INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name,
                                          data_type, nullable, key_kind, comment)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (ds_id, schema, table, ordinal, col_name, data_type, 1 if nullable else 0,
             key_kind, col_comment),
        )


def _fake_capabilities(*, can_read: bool, driver_installed: bool = True):
    """替换 `drivers.capabilities`，定向制造「列不出对象」的两类状态。"""

    def fake(ds_type: str) -> dict[str, Any]:
        return {
            "can_read": can_read,
            "can_write": True,
            "stable_order": True,
            "checkpoint_kind": "none",
            "block_atomic": False,
            "driver_installed": driver_installed,
        }

    return fake


# --------------------------------------------------------------------------- #
# GET /datasources/{id}/tables
# --------------------------------------------------------------------------- #
def test_tables_lists_the_probed_cache_with_platform_tables_filtered(api_db: str, monkeypatch) -> None:
    """清单读的是探测缓存：平台表被过滤、展示名按 schema、顺序稳定、列数只给计数。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        # 空 schema 的两张业务/平台表 + `task_state` + 非 public schema + public schema
        await _seed_table(
            dsn, "ds_catalog", "users",
            comment="用户表", row_est=128, primary_key="id",
            columns=(
                ("id", "bigint", False, "pk", "主键"),
                ("email", "text", False, "uk", None),
                ("nickname", "text", True, "", "昵称"),
            ),
        )
        await _seed_table(dsn, "ds_catalog", "dfc_internal_marker", comment="平台表不该出现")
        await _seed_table(dsn, "ds_catalog", "task_state", comment="平台表不该出现")
        await _seed_table(dsn, "ds_catalog", "products", schema="public", row_est=7)
        await _seed_table(dsn, "ds_catalog", "orders", schema="sales", comment="销售订单")

        resp = await api.get("/datasources/ds_catalog/tables", token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == TABLE_LIST_KEYS
        assert resp.data["datasource_id"] == "ds_catalog"
        assert resp.data["type"] == "postgresql"
        assert resp.data["type_label"] == "PostgreSQL"
        assert resp.data["source_class"] == "sql"
        assert resp.data["supported"] is True
        assert resp.data["reason"] is None
        assert resp.data["probed"] is True
        assert resp.data["probed_at"] == PROBED_AT_TEXT

        # ORDER BY schema_name, table_name：空 schema 在前，然后 public，然后 sales；
        # `dfc_*` 与 `task_state` 已被过滤，所以不该出现在 name 里。
        assert [item["name"] for item in resp.data["tables"]] == [
            "users",
            "products",
            "sales.orders",
        ]
        assert resp.data["count"] == 3
        for item in resp.data["tables"]:
            assert set(item) == CATALOG_ITEM_KEYS
        users = resp.data["tables"][0]
        assert users["comment"] == "用户表"
        assert users["row_est"] == 128
        assert users["primary_key"] == "id"
        assert users["column_count"] == 3
        # 清单只给列数，不把列全带出来（几百列不该进列表）
        assert "columns" not in users
        sales_orders = resp.data["tables"][2]
        assert sales_orders["comment"] == "销售订单"
        assert sales_orders["row_est"] is None
        assert sales_orders["primary_key"] == ""
        assert sales_orders["column_count"] == 0
        assert "dfc_internal_marker" not in resp.raw and "task_state" not in resp.raw

        # 落库的 `source_class` 原样回显（不能按 type 再猜一次）。
        # 实现里 `row["source_class"] or spec.source_class` 的回退分支在当前 schema 上不可达：
        # `ck_datasource_source_class` 只允许 ('sql','nosql','mq','object','file')，且列是
        # NOT NULL DEFAULT 'sql' —— 空串、空白串、NULL 都进不来，所以这里只钉住「照实回显」。
        await _seed_datasource(
            dsn, "ds_cache", name="缓存库", ds_type="redis", type_label="Redis", source_class="nosql"
        )
        cache_view = await api.get("/datasources/ds_cache/tables", token=admin)
        assert cache_view.status == 200, cache_view.raw
        assert cache_view.data["source_class"] == "nosql"

    _run(api_db, monkeypatch, _scenario)


def test_tables_reports_probed_false_before_the_first_probe(api_db: str, monkeypatch) -> None:
    """类型支持但还没探测：`probed=false` + 空清单，不能说成「不支持」。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_fresh", last_probe=None)

        resp = await api.get("/datasources/ds_fresh/tables", token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == TABLE_LIST_KEYS
        assert resp.data["supported"] is True
        assert resp.data["reason"] is None
        assert resp.data["probed"] is False
        assert resp.data["probed_at"] is None
        assert resp.data["tables"] == []
        assert resp.data["count"] == 0

    _run(api_db, monkeypatch, _scenario)


@pytest.mark.parametrize(
    ("can_read", "driver_installed", "expected_reason"),
    [
        (False, True, datasource_service.NO_READ_REASON),
        (True, False, datasource_service.DRIVER_MISSING_REASON),
    ],
)
def test_tables_reports_unsupported_with_a_customer_readable_reason(
    api_db: str, monkeypatch, can_read: bool, driver_installed: bool, expected_reason: str
) -> None:
    """列不出对象的两种状态：只写不读、服务端缺驱动，都必须 supported=false 且给原因。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_unsupported", last_probe=PROBED_AT)
        monkeypatch.setattr(
            drivers,
            "capabilities",
            _fake_capabilities(can_read=can_read, driver_installed=driver_installed),
        )

        resp = await api.get("/datasources/ds_unsupported/tables", token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == TABLE_LIST_KEYS
        assert resp.data["supported"] is False
        assert resp.data["reason"] == expected_reason
        assert expected_reason.strip(), "不支持的原因不能是空串"
        assert resp.data["probed"] is True
        assert resp.data["count"] == 0

    _run(api_db, monkeypatch, _scenario)


def test_tables_is_404_for_a_missing_or_invisible_datasource(api_db: str, monkeypatch) -> None:
    """不存在与「存在但不可见」一律 404 `datasource.not_found`（不泄露存在性）。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(dsn, "ds_catalog", "users", columns=(("id", "bigint", False, "pk", None),))

        missing = await api.get("/datasources/ds_not_there/tables", token=admin)
        assert missing.status == 404, missing.raw
        assert missing.err == "datasource.not_found"

        # normal 不是 ws_test 成员 → 同一个 id 也必须是 404（不是 403、不是空清单）
        await api.create_user(admin, "catalog_outsider", role="normal", password="Normal#2026aa")
        outsider = await api.login_token("catalog_outsider", "Normal#2026aa")
        invisible = await api.get("/datasources/ds_catalog/tables", token=outsider)
        assert invisible.status == 404, invisible.raw
        assert invisible.err == "datasource.not_found"
        assert invisible.json["code"] == missing.json["code"] == 404
        assert invisible.json["message"] == missing.json["message"]
        assert "users" not in invisible.raw

        # 加入 ws_test 后同一个请求变成 200：可见性是唯一变量
        user_id = (
            await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", ("catalog_outsider",))
        )["id"]
        await _execute(
            dsn,
            "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
            " added_at, module_actions) VALUES ('ws_test', %s, 'active', 1, 'system', now(),"
            " %s::jsonb)"
            " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active',"
            " removed_at = NULL, module_actions = EXCLUDED.module_actions",
            (user_id, json.dumps({"datasource": ["read"]})),
        )
        perm.gate().reset()
        visible = await api.get("/datasources/ds_catalog/tables", token=outsider)
        assert visible.status == 200, visible.raw
        assert [item["name"] for item in visible.data["tables"]] == ["users"]

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# GET /datasources/{id}/tables/{table}/columns
# --------------------------------------------------------------------------- #
def test_table_columns_returns_the_full_cached_shape(api_db: str, monkeypatch) -> None:
    """单表端点给完整列：类型原文、可空布尔、索引种类、注释，按 ordinal 排序。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(
            dsn, "ds_catalog", "users",
            comment="用户表", row_est=128, primary_key="id",
            columns=(
                ("id", "bigint", False, "pk", "主键"),
                ("email", "character varying(255)", False, "uk", "登录邮箱"),
                ("nickname", "text", True, "", None),
            ),
        )
        await _seed_table(
            dsn, "ds_catalog", "orders", schema="sales",
            comment="销售订单", columns=(("order_no", "text", False, "pk", None),),
        )

        resp = await api.get("/datasources/ds_catalog/tables/users/columns", token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == COLUMN_LIST_KEYS
        assert resp.data["datasource_id"] == "ds_catalog"
        assert resp.data["type"] == "postgresql"
        assert resp.data["type_label"] == "PostgreSQL"
        assert resp.data["source_class"] == "sql"
        assert resp.data["probed_at"] == PROBED_AT_TEXT
        assert set(resp.data["table"]) == TABLE_META_KEYS
        assert resp.data["table"] == {
            "name": "users",
            "comment": "用户表",
            "row_est": 128,
            "primary_key": "id",
        }
        assert resp.data["count"] == 3
        assert [col["name"] for col in resp.data["columns"]] == ["id", "email", "nickname"]
        for col in resp.data["columns"]:
            assert set(col) == COLUMN_KEYS
        assert resp.data["columns"][0] == {
            "name": "id",
            "type": "bigint",
            "nullable": False,
            "key": "pk",
            "comment": "主键",
        }
        # 类型保留驱动探测的原文（不归一、不截断）
        assert resp.data["columns"][1]["type"] == "character varying(255)"
        assert resp.data["columns"][1]["key"] == "uk"
        # 可空是 JSON 布尔；没有索引时 key 是空串而不是 None；没注释是空串
        assert resp.data["columns"][2]["nullable"] is True
        assert resp.data["columns"][2]["key"] == ""
        assert resp.data["columns"][2]["comment"] == ""
        # 单表端点同样不带凭据 / 连接配置
        assert "cred_cipher" not in resp.raw and "password" not in resp.raw

    _run(api_db, monkeypatch, _scenario)


def test_table_columns_accepts_public_prefix_and_non_public_display_name(api_db: str, monkeypatch) -> None:
    """`public.` 前缀退化裸名；非 public schema 的展示名是 `schema.table`，裸名不得误命中。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(
            dsn, "ds_catalog", "users", schema="public",
            columns=(("id", "bigint", False, "pk", None),),
        )
        await _seed_table(
            dsn, "ds_catalog", "orders", schema="sales",
            columns=(("order_no", "text", False, "pk", None),),
        )

        bare = await api.get("/datasources/ds_catalog/tables/users/columns", token=admin)
        prefixed = await api.get("/datasources/ds_catalog/tables/public.users/columns", token=admin)
        assert bare.status == 200, bare.raw
        assert prefixed.status == 200, prefixed.raw
        assert prefixed.data["table"] == bare.data["table"]
        assert prefixed.data["table"]["name"] == "users"

        qualified = await api.get("/datasources/ds_catalog/tables/sales.orders/columns", token=admin)
        assert qualified.status == 200, qualified.raw
        assert qualified.data["table"]["name"] == "sales.orders"
        assert qualified.data["count"] == 1

        # 跨 schema 的裸名不认：`orders` 只存在于 sales.orders，展示名是 `sales.orders`
        wrong = await api.get("/datasources/ds_catalog/tables/orders/columns", token=admin)
        assert wrong.status == 404, wrong.raw
        assert wrong.err == "datasource.table_not_found"

    _run(api_db, monkeypatch, _scenario)


@pytest.mark.parametrize("table", ["nope", "public.nope", "sales.orders_extra", "users_"])
def test_table_columns_is_404_when_the_table_is_not_in_the_cache(
    api_db: str, monkeypatch, table: str
) -> None:
    """缓存里没有这张表 → 404 `datasource.table_not_found`（不返回空列冒充「没有列」）。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(dsn, "ds_catalog", "users", columns=(("id", "bigint", False, "pk", None),))

        resp = await api.get(f"/datasources/ds_catalog/tables/{table}/columns", token=admin)
        assert resp.status == 404, resp.raw
        assert resp.err == "datasource.table_not_found"
        assert resp.json["code"] == 404
        # 失败响应不把缓存内容或列名带出来
        assert "bigint" not in resp.raw

    _run(api_db, monkeypatch, _scenario)


def test_table_columns_is_404_for_a_missing_or_invisible_datasource(api_db: str, monkeypatch) -> None:
    """单表端点先按数据源可见性拦：不存在与不可见同为 404 `datasource.not_found`。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(dsn, "ds_catalog", "users", columns=(("id", "bigint", False, "pk", None),))

        missing = await api.get("/datasources/ds_not_there/tables/users/columns", token=admin)
        assert missing.status == 404, missing.raw
        assert missing.err == "datasource.not_found"

        await api.create_user(admin, "catalog_cols_outsider", role="normal", password="Normal#2026aa")
        outsider = await api.login_token("catalog_cols_outsider", "Normal#2026aa")
        invisible = await api.get("/datasources/ds_catalog/tables/users/columns", token=outsider)
        assert invisible.status == 404, invisible.raw
        assert invisible.err == "datasource.not_found"
        assert invisible.json["code"] == missing.json["code"] == 404
        assert invisible.json["message"] == missing.json["message"]
        assert "bigint" not in invisible.raw

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# 权限
# --------------------------------------------------------------------------- #
def test_catalog_endpoints_require_the_probe_permission(api_db: str, monkeypatch) -> None:
    """（数据源 / 连接 / 探测结构）read 是硬门：自定义角色被置 none 后两个端点都 403。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(dsn, "ds_catalog", "users", columns=(("id", "bigint", False, "pk", None),))

        created = await api.post(
            "/roles",
            token=admin,
            body={
                "key": "catalog_none",
                "name": "目录只读占位",
                "copy_from": "normal",
                "expected_permission_revision": await api.permission_revision(admin),
            },
        )
        assert created.status == 201, created.raw

        # 契约 §9.7：权限只由 16 个模块布尔表达——把 datasource 关掉，目录访问即被拒
        saved = await api.put(
            "/permissions/catalog_none",
            token=admin,
            body={
                "modules": {module_id: False for module_id in perm.MODULE_IDS},
                "expected_permission_revision": await api.permission_revision(admin),
            },
        )
        assert saved.status == 200, saved.raw
        assert saved.data["modules"]["datasource"] is False

        # 自定义角色只能有一个账号（roles/accounts 的既有约束），所以这里单独建号
        made = await api.create_user(
            admin, "catalog_viewer", role="catalog_none", password="Catalog#2026aa"
        )
        assert made.status == 201, made.raw
        token = await api.login_token("catalog_viewer", "Catalog#2026aa")

        for path in (
            "/datasources/ds_catalog/tables",
            "/datasources/ds_catalog/tables/users/columns",
        ):
            denied = await api.get(path, token=token)
            assert denied.status == 403, denied.raw
            assert denied.err == "auth.forbidden"
            assert "bigint" not in denied.raw and "users" not in denied.raw

    _run(api_db, monkeypatch, _scenario)


def test_catalog_does_not_accept_non_get_methods(api_db: str, monkeypatch) -> None:
    """两个端点都是只读 GET：写入方法一律 405，不会顺手触发探测或改缓存。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_datasource(dsn, "ds_catalog")
        await _seed_table(dsn, "ds_catalog", "users", columns=(("id", "bigint", False, "pk", None),))

        for method, path in (
            ("POST", "/datasources/ds_catalog/tables"),
            ("PUT", "/datasources/ds_catalog/tables/users/columns"),
        ):
            resp = await api.request(method, path, token=admin, body={})
            assert resp.status == 405, resp.raw
            assert resp.err == "common.method_not_allowed"

        # 405 之后缓存原样未动
        rows = await _fetch_all(
            dsn, "SELECT table_name FROM dfc_ds_table WHERE ds_id = %s", ("ds_catalog",)
        )
        assert [row["table_name"] for row in rows] == ["users"]
        # 审计里不该出现「被 POST/PUT 触发过探测」的痕迹：这里只钉住响应体不含明文
        assert "bigint" not in json.dumps(resp.json, ensure_ascii=False)

    _run(api_db, monkeypatch, _scenario)
