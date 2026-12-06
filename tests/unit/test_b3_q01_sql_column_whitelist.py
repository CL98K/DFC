"""Q01 回归：列白名单不能被 cast/函数/多表裸列绕过（契约 §9.10.2）。

审计 Q01：`dfc/services/resource/sql_guard.py:600-624` 的 `_check_columns` 有两处放行
——① 名字后面紧跟 `::` 时整段跳过（`password::text` 的 `password` 不校验）；
② 裸列只在 `len(scoped) == 1`（单表）时校验，多表联查里裸列一律跳过。
两处都让「授权列集合」在真实查询上失效：`orders={id}` 时
`SELECT password::text FROM orders` 仍被接受。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services.resource import sql_guard

ORDERS = {"orders": frozenset({"id", "name", "amount"})}
USERS = {"users": frozenset({"id", "email"})}
BOTH = {**ORDERS, **USERS}


def _err(sql: str, authorized=None) -> ApiError:
    with pytest.raises(ApiError) as caught:
        sql_guard.validate_sql(sql, authorized=authorized)
    return caught.value


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT password::text FROM orders",
        "SELECT id, password::text FROM orders",
        "SELECT lower(password) AS p FROM orders",
        "SELECT coalesce(password, 'x') FROM orders",
    ],
)
def test_expression_over_unauthorized_column_is_rejected(sql: str) -> None:
    error = _err(sql, authorized=ORDERS)
    assert error.err == "resource.source_invalid"
    assert "password" in error.message


def test_secret_bare_column_in_join_is_rejected() -> None:
    """多表联查里裸列也要落到白名单：`secret` 谁都没有授权。"""
    error = _err(
        "SELECT secret FROM orders o JOIN users u ON o.id = u.id", authorized=BOTH
    )
    assert error.err == "resource.source_invalid"
    assert "secret" in error.message


def test_authorized_columns_still_pass() -> None:
    """白名单内的 cast / 函数 / 联查不能被误杀。"""
    assert sql_guard.validate_sql("SELECT amount::text FROM orders", authorized=ORDERS)
    assert sql_guard.validate_sql(
        "SELECT lower(name) AS n FROM orders", authorized=ORDERS
    )
    assert sql_guard.validate_sql(
        "SELECT id, email FROM orders o JOIN users u ON o.id = u.id", authorized=BOTH
    )
    assert sql_guard.validate_sql(
        "SELECT o.id, u.email FROM orders o JOIN users u ON o.id = u.id", authorized=BOTH
    )
    # 表名/别名本身不是列引用，改多表并集校验后也不能被当成越权列
    assert sql_guard.validate_sql(
        "SELECT o.amount, u.email FROM orders o JOIN users u ON o.id = u.id",
        authorized=BOTH,
    )


def test_whitelist_still_fails_open_without_structure() -> None:
    """探测缓存为空时保持原有 fail-open 口径（只做结构/语义检查）。"""
    assert sql_guard.validate_sql("SELECT password::text FROM orders", authorized=None)
    assert sql_guard.validate_sql("SELECT password::text FROM orders", authorized={})
