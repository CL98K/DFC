"""`source.sql` 单条只读 SELECT 守卫（契约 §9.10.2 `:1686`、差异文档 §9.28.3 `:1499`）。

覆盖三件事：
1. 形状/语法类拒绝保持既有 400 `common.bad_param` 文案（集成用例锁死，纯文本检查不连库）。
2. 只读语义类拒绝（UNION、子查询、函数黑名单、平台自建表）走 422 `resource.source_invalid`。
3. 表/列白名单只在探测缓存给出结构时生效；缓存空时 fail-open，只做结构与语义检查。
"""

from __future__ import annotations

import inspect

import pytest

from dfc.common.errors import ERR_SPEC, ApiError, http_status_of
from dfc.services.resource import sql_guard
from dfc.services.resource.sources import SQL_MAX_LENGTH, _read_only_sql

#: 一张「已探测」的表：`orders(id, name, amount)`。
ORDERS = {"orders": frozenset({"id", "name", "amount"})}
#: 第二张表，用来覆盖多表联查。
USERS = {"users": frozenset({"id", "email"})}
BOTH = {**ORDERS, **USERS}


def _err(sql: str, authorized=None) -> ApiError:
    with pytest.raises(ApiError) as caught:
        sql_guard.validate_sql(sql, authorized=authorized)
    return caught.value


# ---- ① 合法输入：词法/结构解析不能误杀 -------------------------------------
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "select 1",
        "SELECT id, name FROM orders",
        "SELECT id, name FROM orders WHERE id = %s AND name <> ''",
        "SELECT 'a;b' AS s",  # 字符串里的分号不是语句分隔符
        "SELECT '-- not a comment' AS s",
        "SELECT /* inline */ id FROM orders",
        "  SELECT id FROM orders ; ",
        "SELECT t.* FROM orders AS t",
        "SELECT o.amount FROM orders o WHERE o.id = 7",
        "SELECT count(*) AS n, sum(amount) AS total FROM orders ORDER BY total",
        "SELECT date_trunc('day', now()) AS d FROM orders",
        "WITH recent AS (SELECT id FROM orders) SELECT * FROM recent",
        "WITH a AS (SELECT id FROM orders), b AS (SELECT id FROM users) "
        "SELECT * FROM a JOIN b ON a.id = b.id",
    ],
)
def test_accepts_single_read_only_select(sql: str) -> None:
    assert sql_guard.validate_sql(sql, authorized=BOTH).strip()


def test_structured_query_passes_whitelist() -> None:
    assert sql_guard.validate_sql("SELECT o.id FROM orders o", authorized=ORDERS) == "SELECT o.id FROM orders o"


def test_trailing_semicolon_is_stripped() -> None:
    assert sql_guard.validate_sql("  SELECT 1 ; ", authorized=None) == "SELECT 1"


def test_quoted_identifiers_are_not_statement_keywords() -> None:
    # 双引号包起来的是标识符而不是语句关键字：结构未知时放行
    assert sql_guard.validate_sql('SELECT "insert" FROM orders', authorized=None)
    # 有结构信息时按列白名单判定：orders 里没有 `"insert"` 列 → 422
    error = _err('SELECT "insert" FROM orders', authorized=ORDERS)
    assert error.err == "resource.source_invalid"
    assert "insert" in error.message


# ---- ② 形状/语法 → 400 common.bad_param（文案与既有集成用例一致） ----------
@pytest.mark.parametrize(
    ("sql", "detail"),
    [
        ("", "只允许单条只读查询（SELECT / WITH）"),
        ("   ", "只允许单条只读查询（SELECT / WITH）"),
        ("DELETE FROM orders", "只允许单条只读查询（SELECT / WITH）"),
        (
            "SELECT 1; DELETE FROM orders",
            "只允许单条只读查询",
        ),
        ("SELECT * FROM orders FOR UPDATE", "查询里不能包含写操作或管理语句"),
        ("SELECT * INTO backup FROM orders", "查询里不能包含写操作或管理语句"),
        ("SELECT 1 /* 没闭合的注释", "SQL 语法错误"),
        ("SELECT '没闭合的字符串", "SQL 语法错误"),
        ('SELECT "没闭合的标识符', "SQL 语法错误"),
    ],
)
def test_shape_violations_are_bad_param(sql: str, detail: str) -> None:
    error = _err(sql)
    assert error.err == "common.bad_param"
    assert error.http_status == 400
    assert detail in error.message


def test_non_string_is_rejected() -> None:
    error = _err(None)  # type: ignore[arg-type]
    assert error.err == "common.bad_param"
    assert error.http_status == 400


def test_over_long_sql_is_rejected() -> None:
    error = _err("SELECT " + "a" * (sql_guard.MAX_SQL_LENGTH + 1))
    assert error.err == "common.bad_param"
    assert str(sql_guard.MAX_SQL_LENGTH) in error.message


def test_length_limits_of_guard_and_sources_agree() -> None:
    assert sql_guard.MAX_SQL_LENGTH == SQL_MAX_LENGTH


# ---- ③ 只读语义 → 422 resource.source_invalid ------------------------------
@pytest.mark.parametrize(
    ("sql", "detail"),
    [
        ("SELECT 1 UNION SELECT 2", "UNION"),
        ("SELECT 1 union all SELECT 2", "UNION"),
        ("SELECT 1 INTERSECT SELECT 2", "UNION / INTERSECT / EXCEPT"),
        ("SELECT 1 EXCEPT SELECT 2", "UNION / INTERSECT / EXCEPT"),
        ("SELECT id FROM orders WHERE id IN (SELECT id FROM users)", "子查询"),
        ("SELECT * FROM (SELECT 1) AS t", "子查询"),
        ("SELECT (SELECT max(id) FROM orders) AS m", "子查询"),
        ("SELECT 1 WHERE EXISTS (SELECT 1)", "子查询"),
        ("SELECT pg_sleep(10)", "函数 pg_sleep"),
        ("SELECT * FROM pg_read_file('/etc/passwd')", "函数 pg_read_file"),
        ("SELECT pg_catalog.pg_read_file('/etc/passwd')", "函数 pg_read_file"),
        ('SELECT "pg_read_file"(\'/etc/passwd\')', "函数 pg_read_file"),
        ("SELECT nextval('order_id_seq')", "函数 nextval"),
        ("SELECT dblink_exec('x', 'drop table t')", "函数 dblink_exec"),
        ("SELECT * FROM dfc_datasource", "平台自建表"),
        ("SELECT * FROM task_state", "平台自建表"),
    ],
)
def test_read_only_violations_are_source_invalid(sql: str, detail: str) -> None:
    error = _err(sql, authorized=BOTH)
    assert error.err == "resource.source_invalid"
    assert error.http_status == 422
    assert detail in error.message


def test_error_code_is_registered_in_closed_set() -> None:
    assert ERR_SPEC["resource.source_invalid"][0] == 422
    assert http_status_of("resource.source_invalid") == 422


# ---- ④ 授权面：表/列白名单 ------------------------------------------------
def test_unknown_table_is_rejected_when_structure_known() -> None:
    error = _err("SELECT * FROM secret_table", authorized=ORDERS)
    assert error.err == "resource.source_invalid"
    assert "secret_table" in error.message
    assert "授权表集合" in error.message


def test_known_table_with_schema_prefix_passes() -> None:
    assert sql_guard.validate_sql("SELECT id FROM public.orders", authorized=ORDERS)


def test_unknown_column_is_rejected_bare() -> None:
    error = _err("SELECT password FROM orders", authorized=ORDERS)
    assert error.err == "resource.source_invalid"
    assert "password" in error.message
    assert "授权列集合" in error.message


def test_unknown_column_is_rejected_qualified() -> None:
    error = _err("SELECT o.password FROM orders o", authorized=ORDERS)
    assert error.err == "resource.source_invalid"
    assert "授权列集合" in error.message


def test_join_columns_are_checked_per_table() -> None:
    join_sql = "SELECT {cols} FROM orders o JOIN users u ON o.id = u.id"
    assert sql_guard.validate_sql(join_sql.format(cols="o.id, u.email"), authorized=BOTH)
    assert sql_guard.validate_sql(join_sql.format(cols="o.amount, u.email"), authorized=BOTH)
    # amount 只在 orders 里有，限定在 users 上就是越权列
    error = _err("SELECT u.amount FROM users u JOIN orders o ON o.id = u.id", authorized=BOTH)
    assert error.err == "resource.source_invalid"
    assert "amount" in error.message
    assert "授权列集合" in error.message


def test_whitelist_fails_open_when_structure_unknown() -> None:
    # 探测缓存为空：不下发表列放行结论，结构/语义检查照旧
    assert sql_guard.validate_sql("SELECT * FROM anything", authorized=None)
    assert sql_guard.validate_sql("SELECT * FROM anything", authorized={})
    # 但语义规则不受影响
    assert _err("SELECT * FROM dfc_run", authorized=None).err == "resource.source_invalid"


def test_cte_name_is_not_treated_as_unauthorized_table() -> None:
    sql = "WITH recent AS (SELECT id FROM orders) SELECT id FROM recent"
    assert sql_guard.validate_sql(sql, authorized=ORDERS)


# ---- ⑤ 语句计数：分号只在字面量之外才算分隔符 -----------------------------
@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1", 1),
        ("SELECT 1;", 1),
        ("SELECT 1; ", 1),
        ("SELECT 'a;b'", 1),
        ("SELECT 'a;b';", 1),
        ("SELECT 1; SELECT 2", 2),
        ("SELECT 1;;SELECT 2", 2),
        ("", 0),
    ],
)
def test_statement_count(sql: str, expected: int) -> None:
    assert sql_guard.statement_count(sql) == expected


# ---- ⑥ 接入点：sources._read_only_sql 的既有 400 文案不变，新规则走 422 ----
def test_sources_gate_keeps_legacy_messages() -> None:
    with pytest.raises(ApiError) as delete_gate:
        _read_only_sql("DELETE FROM src_a")
    assert delete_gate.value.err == "common.bad_param"
    assert "只允许单条只读查询（SELECT / WITH）" in delete_gate.value.message

    with pytest.raises(ApiError) as multi_gate:
        _read_only_sql("SELECT 1; DELETE FROM src_a")
    assert multi_gate.value.err == "common.bad_param"
    assert multi_gate.value.message.endswith("只允许单条只读查询")

    with pytest.raises(ApiError) as lock_gate:
        _read_only_sql("SELECT * FROM src_a FOR UPDATE")
    assert lock_gate.value.err == "common.bad_param"
    assert "查询里不能包含写操作或管理语句" in lock_gate.value.message


def test_sources_gate_reaches_guard_policy_layer() -> None:
    with pytest.raises(ApiError) as union_gate:
        _read_only_sql("SELECT 1 UNION SELECT 2")
    assert union_gate.value.err == "resource.source_invalid"
    assert union_gate.value.http_status == 422

    with pytest.raises(ApiError) as func_gate:
        _read_only_sql("SELECT pg_sleep(1)")
    assert func_gate.value.err == "resource.source_invalid"


def test_sources_gate_accepts_legal_sql_with_semicolon_literal() -> None:
    assert _read_only_sql("  SELECT 'a;b' AS s ; ") == "SELECT 'a;b' AS s"


def test_sources_gate_applies_authorized_whitelist() -> None:
    with pytest.raises(ApiError) as table_gate:
        _read_only_sql("SELECT * FROM secret_table", authorized=ORDERS)
    assert table_gate.value.err == "resource.source_invalid"
    assert _read_only_sql("SELECT id FROM orders", authorized=ORDERS) == "SELECT id FROM orders"


def test_guard_validation_is_pure_text() -> None:
    source = inspect.getsource(sql_guard.validate_sql)
    assert "psycopg" not in source
    assert "connect(" not in source
    assert list(inspect.signature(sql_guard.validate_sql).parameters) == ["sql", "authorized"]


# ---- ⑦ 授权面读取：兼容 PgStore(dict 行) 与裸 AsyncConnection(元组行) --------
class _StoreDb:
    """`dfc.store.pg.PgStore` 形状：`fetch_all` 返回 dict 行。"""

    def __init__(self, tables: list[str], columns: dict[str, list[str]]) -> None:
        self.tables = tables
        self.columns = columns
        self.sqls: list[str] = []

    async def fetch_all(self, sql: str, params=()) -> list[dict]:
        self.sqls.append(sql)
        if "dfc_ds_column" in sql:
            return [
                {"table_name": table, "col_name": col}
                for table, cols in self.columns.items()
                for col in cols
            ]
        return [{"table_name": table} for table in self.tables]


class _Cursor:
    def __init__(self, db: "_ConnDb") -> None:
        self.db = db
        self.result: list[tuple] = []

    async def __aenter__(self) -> "_Cursor":
        return self

    async def __aexit__(self, *exc_info) -> None:
        return None

    async def execute(self, sql: str, params=()) -> None:
        self.db.sqls.append(sql)
        if "dfc_ds_column" in sql:
            self.result = [(table, col) for table, cols in self.db.columns.items() for col in cols]
        else:
            self.result = [(table,) for table in self.db.tables]

    async def fetchall(self) -> list[tuple]:
        return self.result


class _ConnDb:
    """裸 `AsyncConnection` 形状：`cursor()` 异步上下文 + 元组行，没有 fetch_all。"""

    def __init__(self, tables: list[str], columns: dict[str, list[str]]) -> None:
        self.tables = tables
        self.columns = columns
        self.sqls: list[str] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self)


@pytest.mark.asyncio
async def test_authorized_tables_reads_pg_store_rows() -> None:
    db = _StoreDb(["orders", "task_state", "dfc_user"], {"orders": ["id", "amount"]})
    assert await sql_guard.authorized_tables(db, "ds-1") == {"orders": frozenset({"id", "amount"})}
    assert all("dfc_ds_table" in sql or "dfc_ds_column" in sql for sql in db.sqls)


@pytest.mark.asyncio
async def test_authorized_tables_reads_raw_connection_rows() -> None:
    db = _ConnDb(["Orders", "task_state"], {"orders": ["ID", "amount"]})
    assert await sql_guard.authorized_tables(db, "ds-1") == {"orders": frozenset({"id", "amount"})}


@pytest.mark.asyncio
async def test_authorized_tables_is_empty_when_cache_absent() -> None:
    class UndefinedTable(Exception):
        sqlstate = "42P01"

    class _BrokenDb:
        async def fetch_all(self, sql: str, params=()):
            raise UndefinedTable('relation "dfc_ds_table" does not exist')

    assert await sql_guard.authorized_tables(_BrokenDb(), "ds-1") == {}


@pytest.mark.asyncio
async def test_authorized_tables_does_not_swallow_real_errors() -> None:
    class _BrokenDb:
        async def fetch_all(self, sql: str, params=()):
            raise RuntimeError("连接已断开")

    with pytest.raises(RuntimeError):
        await sql_guard.authorized_tables(_BrokenDb(), "ds-1")


@pytest.mark.asyncio
async def test_authorized_tables_respects_whitelist_end_to_end() -> None:
    db = _ConnDb(["orders"], {"orders": ["id", "amount"]})
    authorized = await sql_guard.authorized_tables(db, "ds-1")
    assert sql_guard.validate_sql("SELECT amount FROM orders", authorized=authorized) == (
        "SELECT amount FROM orders"
    )
    with pytest.raises(ApiError) as blocked:
        sql_guard.validate_sql("SELECT name FROM orders", authorized=authorized)
    assert blocked.value.err == "resource.source_invalid"

