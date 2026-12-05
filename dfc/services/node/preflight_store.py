"""预检结论的持久化（`dfc_node_preflight`，《部署与运维》§2.2 :100-102）。

分工再强调一次：**结论由执行器写**，节点只能转发同一份两字段结果。所以本模块的
写入口只接受已收敛过的 `{status, reason_code}`（`:mod:`dfc.services.node.preflight`
的闭集），入库前再按 `STATUS_BY_REASON` 复核一次配对 —— 数据库里的 CHECK 是最后一道
闸，代码不把越界值交出去等它报错。

读侧允许表不存在（老库还没应用 delta §15）：返回 `None`，调用方回落到上报块，
不因为「新表缺失」把节点永久卡成未就绪。
"""

from __future__ import annotations

from typing import Any

from dfc.common import timeutil
from dfc.services.node import preflight

#: 表名（唯一出现处，避免字符串散落）。
TABLE = "dfc_node_preflight"

_LOAD_SQL = (
    f"SELECT node_id, status, reason_code, checked_at FROM {TABLE} WHERE node_id = %s"
)
_UPSERT_SQL = (
    f"INSERT INTO {TABLE} (node_id, status, reason_code, checked_at, updated_at)"
    " VALUES (%s, %s, %s, %s, %s)"
    " ON CONFLICT (node_id) DO UPDATE SET"
    " status = EXCLUDED.status, reason_code = EXCLUDED.reason_code,"
    " checked_at = EXCLUDED.checked_at, updated_at = EXCLUDED.updated_at"
)


class PreflightStoreError(ValueError):
    """写入口收到越界结论（闭集外或 status/reason 不配对）。"""


def _validate(status: str, reason_code: str) -> tuple[str, str]:
    status = str(status or "").strip().lower()
    code = str(reason_code or "").strip()
    if status not in preflight.ENVIRONMENT_STATUSES:
        raise PreflightStoreError(f"status 只能是 passed、failed 或 unknown（收到 {status!r}）")
    if code not in preflight.REASON_CODES:
        raise PreflightStoreError(f"reason_code 不在契约闭集内（收到 {code!r}）")
    if preflight.STATUS_BY_REASON[code] != status:
        raise PreflightStoreError(f"status={status} 与 reason_code={code} 不配对")
    return status, code


async def save(
    conn: Any,
    node_id: str,
    *,
    status: str,
    reason_code: str,
    checked_at: Any = None,
) -> dict[str, Any]:
    """写入（或覆盖）某节点的预检结论；跳过表缺失，返回落库的那一行。"""
    status, reason_code = _validate(status, reason_code)
    now = timeutil.utcnow()
    moment = checked_at or now
    try:
        await _execute(conn, _UPSERT_SQL, (node_id, status, reason_code, moment, now))
    except Exception as exc:  # noqa: BLE001 - 表还没建时不影响操作结账
        if not _is_missing_table(exc):
            raise
        return {"node_id": node_id, "status": status, "reason_code": reason_code,
                "checked_at": moment, "persisted": False}
    return {"node_id": node_id, "status": status, "reason_code": reason_code,
            "checked_at": moment, "persisted": True}


async def load(conn: Any, node_id: str) -> dict[str, Any] | None:
    """读某节点的预检结论；没有记录（或表还没建）返回 `None`。"""
    try:
        row = await _fetchone(conn, _LOAD_SQL, (node_id,))
    except Exception as exc:  # noqa: BLE001 - 老库没这张表时回落到上报块
        if _is_missing_table(exc):
            return None
        raise
    return dict(row) if row else None


def _is_missing_table(exc: BaseException) -> bool:
    name = type(exc).__name__
    if name in ("UndefinedTable", "ProgrammingError"):
        text = str(exc)
        return TABLE in text or "does not exist" in text or "不存在" in text
    return False


async def _execute(conn: Any, sql: str, params: tuple[Any, ...]) -> Any:
    execute = getattr(conn, "execute", None)
    if execute is not None:
        return await execute(sql, params)
    cursor = conn.cursor()
    try:
        await cursor.execute(sql, params)
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if hasattr(result, "__await__"):
                await result
    return None


async def _fetchone(conn: Any, sql: str, params: tuple[Any, ...]) -> Any:
    execute = getattr(conn, "execute", None)
    if execute is not None:
        cursor = await execute(sql, params)
        fetchone = getattr(cursor, "fetchone", None)
        return await fetchone() if fetchone is not None else None
    cursor = conn.cursor()
    try:
        await cursor.execute(sql, params)
        return await cursor.fetchone()
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if hasattr(result, "__await__"):
                await result
