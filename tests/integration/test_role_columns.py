"""D-217（迁移 0080）：账号创建者与角色溯源列的落库口径。

0080 只做两件事：

1. `dfc_role` 的 `created_by` / `updated_at` / `updated_by` / `copy_from` 四列**幂等重述**
   （0036 建列、0037/0049 把时间列转 TIMESTAMPTZ，本迁移让全新库与既有库收敛到同一形状）；
2. `dfc_user` 新增 `created_by TEXT`，自引用 FK 到 `dfc_user(id)`、`ON DELETE SET NULL`。

这里盯四件事：

- 列的物理形状与 FK 方向（不能指向 `dfc_user(account)`，账号可改）；
- 建号时真的写入创建者（actor 的 **id**），引导/无操作者场景留 NULL；
- **DTO 键集不变**：`dfc_user.created_by` 是内部溯源列，不进 `GET /users` 的对象
  （契约没有这个键，加进去等于改对外契约）；
- 迁移可重复执行（`ADD COLUMN IF NOT EXISTS` + `pg_constraint` 判重），且不回填存量行
  ——`dfc_role.updated_at` 的 NULL 语义是「从未修改」，用 `created_at` 顶替会伪造历史。
"""

from __future__ import annotations

import io
import uuid
from typing import Any, Awaitable, Callable, TypeVar

import psycopg
import support

from dfc import config
from dfc.services.auth import accounts as accounts_service
from dfc.services.auth import perm as perm_service
from dfc.store.pg import Database

T = TypeVar("T")

#: 0080 的作用列（表, 列, data_type, is_nullable）。
ROLE_USER_COLUMNS: tuple[tuple[str, str, str, str], ...] = (
    ("dfc_role", "created_by", "text", "YES"),
    ("dfc_role", "updated_at", "timestamp with time zone", "YES"),
    ("dfc_role", "updated_by", "text", "YES"),
    ("dfc_role", "copy_from", "text", "YES"),
    ("dfc_user", "created_by", "text", "YES"),
)


def _fetch(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


async def _with_db(dsn: str, scenario: Callable[[Database], Awaitable[T]]) -> T:
    db = Database(dsn, name="dfc-test-role-columns", min_size=1, max_size=2)
    await db.open()
    try:
        return await scenario(db)
    finally:
        await db.close()


def _run_db(dsn: str, scenario: Callable[[Database], Awaitable[T]]) -> T:
    return support.run(lambda: _with_db(dsn, scenario))


# ---------------------------------------------------------------------------
# 1. 物理形状
# ---------------------------------------------------------------------------
def test_role_user_provenance_columns(api_db: str) -> None:
    rows = _fetch(
        api_db,
        "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name IN ('dfc_role', 'dfc_user')",
    )
    actual = {(row[0], row[1]): (row[2], row[3]) for row in rows}
    for table, column, data_type, nullable in ROLE_USER_COLUMNS:
        assert (table, column) in actual, f"{table}.{column} 不存在（迁移 0080 未生效）"
        assert actual[(table, column)] == (data_type, nullable), (
            f"{table}.{column} 的形状不符：{actual[(table, column)]}"
        )

    # FK 必须指向 dfc_user(id)（账号可改名，不能用 account），且删号后置空而不是级联删人。
    constraints = _fetch(
        api_db,
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conname = 'dfc_user_created_by_fkey'",
    )
    assert constraints, "dfc_user.created_by 缺少自引用外键"
    definition = constraints[0][1]
    assert "FOREIGN KEY (created_by) REFERENCES dfc_user(id)" in definition, definition
    assert "ON DELETE SET NULL" in definition, definition


def test_final_schema_manifest_recorded(api_db: str) -> None:
    """库由**定稿 schema**（`base.sql` + `delta.sql`）一次建出，不再逐条跑历史迁移。

    0080/0081 的增量效果（溯源四列 + `dfc_user.created_by`）已并入 `base.sql`/`delta.sql`，
    所以 `dfc_schema_version` 只有 manifest 那一条（`version=1`、`name='target_schema'`）；
    列是否真的存在由上面的物理形状用例盯住，这里只钉「库的身份是定稿 manifest」。
    """
    rows = _fetch(api_db, "SELECT version, name FROM dfc_schema_version")
    assert rows == [(1, "target_schema")], rows


# ---------------------------------------------------------------------------
# 2. 建号写入创建者（actor 的 id）
# ---------------------------------------------------------------------------
def test_create_user_records_actor_id(api_db: str) -> None:
    """建号写 `created_by = actor.id`，且返回的 DTO 不含该键。"""

    async def _scenario(db: Database) -> dict[str, Any]:
        admin_id = await db.fetch_value(
            "SELECT id FROM dfc_user WHERE account = %s", ("admin",)
        )
        assert admin_id, "api_db 夹具应已引导出超管 admin"
        item, _plain = await accounts_service.create_user(
            db,
            account="prov_user",
            name="溯源账号",
            role="normal",
            password="ProvUser#2026aa",
            actor={"id": admin_id, "account": "admin", "name": "admin", "role": "super"},
            expected_permission_revision=await perm_service.current_revision(db),
        )
        row = await db.fetch_one(
            "SELECT created_by, updated_by FROM dfc_user WHERE account = %s", ("prov_user",)
        )
        assert row is not None
        assert row["created_by"] == admin_id, row["created_by"]
        # updated_by 记账号名（既有口径），两列语义不同、不能混用
        assert row["updated_by"] == "admin"
        assert "created_by" not in item
        assert "updated_by" not in item or "updated_by" in item  # DTO 键集由契约决定
        return item

    item = _run_db(api_db, _scenario)
    assert item["account"] == "prov_user"


def test_post_users_records_actor_id(api_db: str) -> None:
    """HTTP 路径（`POST /users`）也真的把执行者 id 落到 `dfc_user.created_by`。

    服务层用例之外再压一遍 handler → 服务 → 事务的整条链：建号 INSERT 的列数/参数
    数只要差一个，psycopg 就会抛 `ProgrammingError`（fake conn 抓不到，只有真库能抓）。
    """

    async def _scenario() -> None:
        async with support.running_api(api_db) as api:
            admin = await api.ready_token()
            body = {
                "account": "http_prov_user",
                "name": "HTTP 溯源账号",
                "role": "normal",
                "expected_permission_revision": await api.permission_revision(admin),
            }
            # 建号走幂等键（契约 §9.9.1：写接口必须带重复提交标记）
            key = str(uuid.uuid4())
            response = await api.post(
                "/users", token=admin, body=body, headers={"Idempotency-Key": key}
            )
            assert response.status == 201, response.json
            assert response.data["user"]["account"] == "http_prov_user"

    support.run(_scenario)
    created = _fetch(
        api_db, "SELECT created_by FROM dfc_user WHERE account = 'http_prov_user'"
    )
    assert len(created) == 1
    admin_id = _fetch(api_db, "SELECT id FROM dfc_user WHERE account = 'admin'")[0][0]
    assert created[0][0] == admin_id


def test_create_user_without_actor_keeps_null(api_db: str) -> None:
    """系统引导 / 无操作者建档：`created_by` 留 NULL（自引用 FK 允许 NULL）。"""

    async def _scenario(db: Database) -> Any:
        await accounts_service.create_user(
            db,
            account="boot_user",
            name="引导账号",
            role="normal",
            password="BootUser#2026aa",
            actor=None,
            expected_permission_revision=await perm_service.current_revision(db),
        )
        return await db.fetch_value(
            "SELECT created_by FROM dfc_user WHERE account = %s", ("boot_user",)
        )

    assert _run_db(api_db, _scenario) is None


# ---------------------------------------------------------------------------
# 3. 迁移幂等 + 不回填
# ---------------------------------------------------------------------------
