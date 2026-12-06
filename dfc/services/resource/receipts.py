"""刷新回执（`dfc_resource_refresh`）的读写。

契约 §9.10.2 把「刷新」做成**可查询的意图 + 回执**：客户端发起时拿到一个
`refresh_id`，之后既能按 id 查单条，也能翻历史；回执里只出现状态机、版本指针和
脱敏后的失败原因，不出现连接串、SQL 明文或内部异常栈。

状态机（表上的 CHECK 已经钉死，这里只负责按它走）：

    pending → running → succeeded | failed
    pending/running → skipped      （仅定时触发、且启动前就被合并掉）

三个地方会用到：
- `dictionary.request_refresh`：发布 upload/query 资源时写 pending 意图；
- `dictionary.get_resource` / `delete_resource`：读单条 / 找未结束的刷新；
- `dfc.runtime.resources.refresh`：拿 pending 回执执行，完结时写结果。

**幂等**：同一 `source_revision` 的手动刷新只保留一条回执（重试拿回同一个
`refresh_id`，不重复读源）；同一资源同时只允许一条未结束回执（唯一索引兜底）。
"""

from __future__ import annotations

import datetime as dt
from typing import Any, Mapping, Sequence

from dfc.common import timeutil
from dfc.common.errors import ApiError

#: 未结束的状态（PUT 改源与 DELETE 都要拿它做闸门）。
ACTIVE_STATES = ("pending", "running")
FINISHED_STATES = ("succeeded", "failed", "skipped")
RECEIPT_COLUMNS = (
    "id, resource_id, source_revision, trigger, scheduled_at_utc, state, revision,"
    " attempt, created_at, started_at, finished_at, result_version_id,"
    " safe_error_code, safe_error_message, permission_revision, requested_by"
)


def _ts(value: Any) -> str:
    if isinstance(value, dt.datetime):
        return timeutil.fmt(value)
    return str(value or "")


def receipt_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    """库行 → 契约的 refresh receipt（缺省字段按「没有」省略，不写 null 占位）。"""
    payload: dict[str, Any] = {
        "refresh_id": str(row["id"]),
        "resource_id": str(row["resource_id"]),
        "source_revision": int(row["source_revision"]),
        "trigger": str(row["trigger"]),
        "state": str(row["state"]),
        "revision": int(row.get("revision") or 1),
        "created_at": _ts(row.get("created_at")),
    }
    if row.get("scheduled_at_utc") is not None:
        payload["scheduled_at"] = _ts(row["scheduled_at_utc"])
    if row.get("started_at") is not None:
        payload["started_at"] = _ts(row["started_at"])
    if row.get("finished_at") is not None:
        payload["finished_at"] = _ts(row["finished_at"])
    if row.get("result_version_id"):
        payload["resource_version_id"] = str(row["result_version_id"])
    if row.get("safe_error_code"):
        payload["safe_error_code"] = str(row["safe_error_code"])
    if row.get("safe_error_message"):
        payload["safe_error_message"] = str(row["safe_error_message"])
    return payload


async def _rows(db: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(db, "fetch_all"):
        return list(await db.fetch_all(sql, params))
    cursor = await db.execute(sql, params)
    return [dict(item) for item in await cursor.fetchall()]


async def _one(db: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(db, "fetch_one"):
        found = await db.fetch_one(sql, params)
    else:
        cursor = await db.execute(sql, params)
        found = await cursor.fetchone()
    return dict(found) if found is not None else None


async def get_receipt(db: Any, resource_id: str, refresh_id: str) -> dict[str, Any] | None:
    return await _one(
        db,
        f"SELECT {RECEIPT_COLUMNS} FROM dfc_resource_refresh WHERE id = %s AND resource_id = %s",
        (refresh_id, resource_id),
    )


async def frozen_snapshot(db: Any, refresh_id: str) -> dict[str, Any] | None:
    """回执冻结的来源快照（`source_snapshot` JSONB），只读。

    执行侧要拿它核对「回执开出时冻结的口径」——`RECEIPT_COLUMNS` 不带这一列（对外
    响应不需要它，也不该顺手把它发给客户），所以单独读。缺失（0048 之前的历史回执）
    返回 `None`，调用方按「没有冻结值」处理，不凭猜测拒绝。
    """
    row = await _one(
        db,
        "SELECT source_snapshot FROM dfc_resource_refresh WHERE id = %s",
        (str(refresh_id),),
    )
    if not row:
        return None
    snapshot = row.get("source_snapshot")
    return dict(snapshot) if isinstance(snapshot, Mapping) else None


async def list_receipts(
    db: Any, resource_id: str, *, limit: int, offset: int
) -> tuple[list[dict[str, Any]], int]:
    rows = await _rows(
        db,
        f"SELECT {RECEIPT_COLUMNS} FROM dfc_resource_refresh WHERE resource_id = %s"
        " ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
        (resource_id, limit, offset),
    )
    total = await _one(
        db,
        "SELECT count(*) AS n FROM dfc_resource_refresh WHERE resource_id = %s",
        (resource_id,),
    )
    return rows, int((total or {}).get("n") or 0)


async def active_receipt(db: Any, resource_id: str) -> dict[str, Any] | None:
    return await _one(
        db,
        f"SELECT {RECEIPT_COLUMNS} FROM dfc_resource_refresh"
        " WHERE resource_id = %s AND state IN ('pending','running')"
        " ORDER BY created_at DESC, id DESC LIMIT 1",
        (resource_id,),
    )


async def latest_receipt(
    db: Any, resource_id: str, *, source_revision: int | None = None
) -> dict[str, Any] | None:
    if source_revision is None:
        return await _one(
            db,
            f"SELECT {RECEIPT_COLUMNS} FROM dfc_resource_refresh WHERE resource_id = %s"
            " ORDER BY created_at DESC, id DESC LIMIT 1",
            (resource_id,),
        )
    return await _one(
        db,
        f"SELECT {RECEIPT_COLUMNS} FROM dfc_resource_refresh"
        " WHERE resource_id = %s AND source_revision = %s AND trigger = 'manual'"
        " ORDER BY created_at DESC, id DESC LIMIT 1",
        (resource_id, source_revision),
    )


def _duplicate(exc: Exception) -> bool:
    return exc.__class__.__name__ in ("UniqueViolation", "UniqueViolationError")


async def open_receipt(
    conn: Any,
    *,
    resource_id: str,
    source_revision: int,
    trigger: str,
    source_snapshot: Mapping[str, Any],
    request_sha256: str,
    refresh_id: str,
    requested_by: str,
    scheduled_at_utc: Any = None,
    permission_revision: int | None = None,
    when: dt.datetime | None = None,
) -> tuple[dict[str, Any], bool]:
    """写一条 pending 回执；**同一 source_revision 的手动刷新复用原回执**。

    返回 `(回执行, 是否新建)`。已有未结束回执（不同 source_revision）时按契约回
    409 `resource.refresh_conflict`——一个资源同时只允许一次刷新在跑。

    `permission_revision` 是发起这一刻的权限修订（0048）。契约 §9.10.2 要求回执
    冻结「操作者及其授权修订」，这样授权被收回之后执行侧才能发现「当初那份许可
    已经不成立」，不至于拿旧权限继续读源。取不到修订时传 None（表示未冻结），
    执行侧遇到 None 会无条件按当前权限复核。
    """
    existing = await latest_receipt(
        conn, resource_id, source_revision=source_revision if trigger == "manual" else None
    )
    if existing is not None and trigger == "manual":
        return existing, False
    active = await active_receipt(conn, resource_id)
    if active is not None:
        raise ApiError(
            "resource.refresh_conflict",
            "该资源还有未结束的刷新，请等它完成后再试",
            data={"refresh_id": str(active["id"]), "state": str(active["state"])},
        )
    stamp = when or timeutil.now()
    from psycopg.types.json import Jsonb

    try:
        cursor = await conn.execute(
            "INSERT INTO dfc_resource_refresh (id, resource_id, source_revision, trigger,"
            " scheduled_at_utc, source_snapshot, requested_by, request_sha256, state,"
            " revision, attempt, created_at, permission_revision)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending', 1, 0, %s, %s)",
            (
                refresh_id,
                resource_id,
                source_revision,
                trigger,
                scheduled_at_utc,
                Jsonb(dict(source_snapshot)),
                requested_by,
                request_sha256,
                stamp,
                None if permission_revision is None else int(permission_revision),
            ),
        )
    except Exception as exc:  # noqa: BLE001 - 唯一索引是并发下的闸门
        if _duplicate(exc):
            raise ApiError(
                "resource.refresh_conflict", "该资源还有未结束的刷新，请等它完成后再试"
            ) from None
        raise
    if not getattr(cursor, "rowcount", 1):
        raise ApiError("resource.refresh_conflict", "该资源还有未结束的刷新，请等它完成后再试")
    created = await get_receipt(conn, resource_id, refresh_id)
    if created is None:  # pragma: no cover - 插入刚成功，读不到属于并发删除
        raise ApiError("resource.refresh_conflict", "刷新回执写入后不可读，请重试")
    return created, True


async def mark_running(
    conn: Any,
    refresh_id: str,
    *,
    owner_instance: str | None = None,
    when: dt.datetime | None = None,
) -> dict[str, Any] | None:
    stamp = when or timeutil.now()
    cursor = await conn.execute(
        "UPDATE dfc_resource_refresh SET state = 'running', started_at = %s,"
        " attempt = attempt + 1, owner_instance = COALESCE(%s, owner_instance),"
        " revision = revision + 1"
        " WHERE id = %s AND state = 'pending' RETURNING id",
        (stamp, owner_instance, refresh_id),
    )
    row = await cursor.fetchone()
    return dict(row) if row is not None else None


async def finish_receipt(
    conn: Any,
    refresh_id: str,
    *,
    state: str,
    version_id: str | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    when: dt.datetime | None = None,
) -> dict[str, Any] | None:
    """完结回执。`succeeded` 必须带版本指针（表上的 CHECK 会拒）。"""
    if state not in FINISHED_STATES:
        raise ValueError(f"非法回执终态：{state}")
    stamp = when or timeutil.now()
    cursor = await conn.execute(
        "UPDATE dfc_resource_refresh SET state = %s, finished_at = %s,"
        " result_version_id = %s, safe_error_code = %s, safe_error_message = %s,"
        " revision = revision + 1"
        " WHERE id = %s AND state IN ('pending','running') RETURNING id",
        (state, stamp, version_id, error_code, error_message, refresh_id),
    )
    row = await cursor.fetchone()
    return dict(row) if row is not None else None


async def mark_failed(
    conn: Any,
    refresh_id: str,
    *,
    code: str,
    message: str,
    when: dt.datetime | None = None,
) -> dict[str, Any] | None:
    """失败回执：`code` 是稳定分类（如 `source_unavailable`），不带栈。"""
    return await finish_receipt(
        conn, refresh_id, state="failed", error_code=code, error_message=message, when=when
    )


async def record_skipped(
    conn: Any,
    *,
    resource_id: str,
    source_revision: int,
    source_snapshot: Mapping[str, Any],
    request_sha256: str,
    refresh_id: str,
    requested_by: str,
    scheduled_at_utc: Any,
    code: str,
    message: str,
    when: dt.datetime | None = None,
) -> dict[str, Any] | None:
    """直接写一条**终态 skipped** 的定时回执（一次 INSERT，不经过 pending）。

    为什么不能用 `open_receipt` + `finish_receipt`：跳过的三种原因里有两种恰恰是
    「已经有另一条 pending/running」——`open_receipt` 见到 active 就回 409，写不进
    跳过记录。而表上 CHECK 要求 `skipped` 只能是 scheduled、`attempt = 0`、
    `started_at`/`owner_instance` 为空，也就是「受理了、但启动前就被合并掉」。
    重复时点由 `uq_resource_refresh_schedule` 拦住，这里吞掉冲突并返回 None，
    同一个计划时点不会记两条账。
    """
    stamp = when or timeutil.now()
    from psycopg.types.json import Jsonb

    try:
        cursor = await conn.execute(
            "INSERT INTO dfc_resource_refresh (id, resource_id, source_revision, trigger,"
            " scheduled_at_utc, source_snapshot, requested_by, request_sha256, state,"
            " revision, attempt, created_at, finished_at, safe_error_code, safe_error_message)"
            " VALUES (%s, %s, %s, 'scheduled', %s, %s, %s, %s, 'skipped', 1, 0, %s, %s, %s, %s)",
            (
                refresh_id,
                resource_id,
                source_revision,
                scheduled_at_utc,
                Jsonb(dict(source_snapshot)),
                requested_by,
                request_sha256,
                stamp,
                stamp,
                code,
                message,
            ),
        )
    except Exception as exc:  # noqa: BLE001 - 唯一索引是并发下的闸门
        if _duplicate(exc):
            return None
        raise
    if not getattr(cursor, "rowcount", 1):
        return None
    return await get_receipt(conn, resource_id, refresh_id)
