"""执行块视图（契约 §9.5）：step 下的块清单与单块内容（只读）。

`dfc_exec_chunk` 只存摘要（`payload_sha256` / 行数 / 字节数），内容必须来自库内副本：

- 边上的块 → `dfc_transform_chunk.payload`
- 源上的块 → `dfc_source_chunk.payload`（经 `dfc_source_plan` 归到 execution 与 step）

两份都取不到（未落库或已过保留期）→ `execution.chunk_expired`。
本实现没有 broker 客户端，绝不假装去 NATS 取内容。

字节按**记录在块 / 冻结计划上的** `encoding_version` 解码（`pickle5-v1` 为当前口径，
`utf8-json-v1` 为历史口径；版本缺失时才按 pickle 协议标记嗅探），未知版本明确报错、
不按猜测解码。对外一律还原成 JSON 可表达的行列（接口契约禁止对外返回 pickle 字节）。
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from dfc.common.codec import CodecError, encode_value
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged
from dfc.runtime.connectors.base import (
    ENCODING_VERSION,
    LEGACY_ENCODING_VERSION,
    ConnError,
    decode_payload,
)
from dfc.services.exec import execution

log = logging.getLogger(__name__)

#: 对外可见的块状态
CHUNK_STATUSES = ("committed", "producing", "discarded")
#: 无上游边的默认 edge
SOURCE_EDGE = "__source__"
#: 内容行数默认值与上限
CONTENT_DEFAULT_LIMIT = 20
CONTENT_MAX_LIMIT = 200
#: 认得的块编码版本；账本里的版本不在此列时明确报错，不按猜测解码
SUPPORTED_ENCODING_VERSIONS = (ENCODING_VERSION, LEGACY_ENCODING_VERSION)


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _opt_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def _require_step(db: Any, execution_id: str, step_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT step_id, name, status FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    if row is None:
        raise ApiError("execution.step_not_found", f"执行 {execution_id} 下没有 step {step_id}")
    return row


# ---- 块清单 ----------------------------------------------------------------


async def list_chunks(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    step_id: str,
    *,
    page: int,
    size: int,
    status: str | None = None,
    partition_id: str | None = None,
    edge_id: str | None = None,
    attempt: int | None = None,
    epoch: int | None = None,
) -> dict[str, Any]:
    await execution.load_execution(db, user, execution_id)
    await _require_step(db, execution_id, step_id)

    where = " WHERE execution_id = %s AND step_id = %s"
    params: list[Any] = [execution_id, step_id]

    status = (status or "").strip()
    if status:
        if status not in CHUNK_STATUSES:
            raise bad_param("status", f"必须是 {'/'.join(CHUNK_STATUSES)} 之一")
        where += " AND status = %s"
        params.append(status)

    for name, value in (
        ("partition_id", partition_id),
        ("edge_id", edge_id),
        ("attempt", attempt),
        ("epoch", epoch),
    ):
        if value is None:
            continue
        where += f" AND {name} = %s"
        params.append(value)

    total = await db.fetch_value(
        f"SELECT count(*) AS n FROM dfc_exec_chunk{where}",
        tuple(params),
    )
    rows = await db.fetch_all(
        f"SELECT * FROM dfc_exec_chunk{where}"
        " ORDER BY created_at DESC, edge_id DESC, partition_id DESC, chunk_id DESC,"
        " attempt DESC, epoch DESC LIMIT %s OFFSET %s",
        tuple(params + [size, (page - 1) * size]),
    )
    return paged([execution.chunk_item(row) for row in rows], _int(total), page, size)


# ---- 单块内容 --------------------------------------------------------------


def _clamp_limit(limit: Any) -> int:
    if limit is None:
        return CONTENT_DEFAULT_LIMIT
    try:
        value = int(limit)
    except (TypeError, ValueError):
        raise bad_param("limit", "必须是整数") from None
    if value < 1:
        raise bad_param("limit", f"必须在 1 到 {CONTENT_MAX_LIMIT} 之间")
    return min(value, CONTENT_MAX_LIMIT)


async def _ledger_rows(
    db: Any,
    execution_id: str,
    step_id: str | None,
    chunk_ref: Any,
    *,
    edge_id: str | None = None,
    partition_id: str | None = None,
    attempt: int | None = None,
    epoch: int | None = None,
) -> list[dict[str, Any]]:
    where = " WHERE execution_id = %s"
    params: list[Any] = [execution_id]
    if step_id:
        where += " AND step_id = %s"
        params.append(step_id)

    ref = _text(chunk_ref).strip()
    if not ref:
        raise bad_param("chunk", "块标识不能为空")
    if ref.isdigit():
        # 兼容按 chunk_no（分区内序号）定位
        where += " AND (chunk_id = %s OR chunk_no = %s)"
        params.extend([ref, int(ref)])
    else:
        where += " AND chunk_id = %s"
        params.append(ref)

    for name, value in (
        ("edge_id", edge_id),
        ("partition_id", partition_id),
        ("attempt", attempt),
        ("epoch", epoch),
    ):
        if value is None:
            continue
        where += f" AND {name} = %s"
        params.append(value)

    return await db.fetch_all(
        f"SELECT * FROM dfc_exec_chunk{where}"
        " ORDER BY attempt DESC, epoch DESC, output_index DESC",
        tuple(params),
    )


def _encoding_version(*candidates: Any) -> str:
    """取第一个非空编码版本：块账已记的版本 > 冻结计划 > `""`（空表示账本未记录，按隔离处理）。"""
    for candidate in candidates:
        text = _text(candidate).strip()
        if text:
            return text
    return ""


async def _transform_payload(
    db: Any, execution_id: str, row: dict[str, Any]
) -> tuple[bytes | None, str]:
    """变换块的字节副本与编码版本；取不到副本返回 `(None, 版本)`。

    设计 `数织云DFC架构设计.md:1238` 要求展示账持久化非空编码版本（迁移 0029 已补列），
    因此版本优先取 `dfc_transform_chunk.encoding_version`。历史行该列为 NULL，
    此时版本留空，交给 `_decode` 按「账本未记录、无法确认编码」隔离，不猜。
    """
    step_id = _text(row.get("step_id"))
    attempt = _int(row.get("attempt"))
    epoch = _int(row.get("epoch"))
    chunk_id = _text(row.get("chunk_id"))
    found = await db.fetch_one(
        "SELECT payload, encoding_version FROM dfc_transform_chunk"
        " WHERE execution_id = %s AND step_id = %s AND attempt = %s AND epoch = %s"
        " AND output_chunk_id = %s LIMIT 1",
        (execution_id, step_id, attempt, epoch, chunk_id),
    )
    if found is not None and found.get("payload") is not None:
        return bytes(found["payload"]), _encoding_version(
            found.get("encoding_version"), row.get("encoding_version")
        )
    output_index = _opt_int(row.get("output_index"))
    if output_index is None:
        return None, _encoding_version(row.get("encoding_version"))
    # 仅当该位置的下游账本没记 chunk_id（老账本）时才允许按 output_index 兜底，
    # 否则会把同位置另一块的内容当成这一块返回。
    found = await db.fetch_one(
        "SELECT payload, encoding_version FROM dfc_transform_chunk"
        " WHERE execution_id = %s AND step_id = %s AND attempt = %s AND epoch = %s"
        " AND output_index = %s AND (output_chunk_id IS NULL OR output_chunk_id = %s) LIMIT 1",
        (execution_id, step_id, attempt, epoch, output_index, chunk_id),
    )
    if found is None or found.get("payload") is None:
        return None, _encoding_version(row.get("encoding_version"))
    return bytes(found["payload"]), _encoding_version(
        found.get("encoding_version"), row.get("encoding_version")
    )


async def _source_payload(
    db: Any, execution_id: str, row: dict[str, Any]
) -> tuple[bytes | None, str]:
    """源块的字节副本与编码版本：版本先取块元数据，再退冻结计划（设计 §1234）。"""
    plans = await db.fetch_all(
        "SELECT plan_id, encoding_version FROM dfc_source_plan"
        " WHERE execution_id = %s AND step_id = %s",
        (execution_id, _text(row.get("step_id"))),
    )
    plan_ids = [_text(item.get("plan_id")) for item in plans]
    if not plan_ids:
        return None, ""
    plan_versions = {
        _text(item.get("plan_id")): _text(item.get("encoding_version")) for item in plans
    }
    found = await db.fetch_one(
        "SELECT plan_id, payload, encoding_version FROM dfc_source_chunk"
        " WHERE plan_id = ANY(%s) AND chunk_id = %s LIMIT 1",
        (plan_ids, _text(row.get("chunk_id"))),
    )
    if found is None or found.get("payload") is None:
        return None, ""
    version = _encoding_version(
        found.get("encoding_version"),
        plan_versions.get(_text(found.get("plan_id"))),
    )
    return bytes(found["payload"]), version


async def _payload_for(db: Any, execution_id: str, row: dict[str, Any]) -> tuple[bytes | None, str]:
    """内容副本只可能来自下游 transform 账本或上游 source 账本，按块身份依次查。"""
    payload, version = await _transform_payload(db, execution_id, row)
    if payload is not None:
        return payload, version
    return await _source_payload(db, execution_id, row)


# ---- 载荷解码 --------------------------------------------------------------

#: 解码失败哨兵：合法载荷本身可能是 `None`，不能拿 `None` 当失败标记
_DECODE_FAILED = object()


def _decode(payload: bytes, encoding_version: str, label: Any) -> Any:
    """统一解码入口（设计 §1234）：只走 `decode_payload`，未知版本明确报错不猜。

    契约 `接口契约.md:1149-1151` 把「块编码版本不受支持」独立为 409
    `execution.chunk_encoding_unsupported`（原块与恢复材料保留），**不得**复用 404
    `execution.chunk_expired`。账本没记版本同样属于「无法确认编码」，按隔离处理，
    也不按首字节嗅探——嗅探会把未知格式强行解成看似合理的值。
    """
    version = (encoding_version or "").strip()
    if not version:
        raise ApiError(
            "execution.chunk_encoding_unsupported",
            f"第 {label} 块未记录编码版本，无法确认编码，按隔离处理（原块与恢复材料保留）",
        )
    try:
        return decode_payload(payload, version)
    except ConnError as exc:
        if exc.kind != "encoding":
            raise
        raise ApiError(
            "execution.chunk_encoding_unsupported",
            f"块编码版本不受支持（当前 {version}），原块与恢复材料保留",
        ) from None
    except Exception:  # noqa: BLE001 - 字节损坏/版本与字节不符：按内容取不到处理
        log.warning(
            "块载荷解码失败（第 %s 块，编码版本 %r）", label, version, exc_info=True
        )
        return _DECODE_FAILED


def _encode(value: Any) -> Any:
    try:
        return encode_value(value)
    except CodecError:
        return _text(value)


def _column_names(raw: Any) -> list[str]:
    names: list[str] = []
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict):
                names.append(_text(item.get("name")))
            else:
                names.append(_text(item))
    return names


def _normalise(value: Any, label: Any) -> tuple[list[str], list[list[Any]]]:
    if isinstance(value, dict):
        raw_columns = value.get("columns")
        raw_rows = value.get("rows")
    elif isinstance(value, list):
        raw_columns, raw_rows = None, value
    else:
        raise ApiError(
            "execution.chunk_expired",
            f"第 {label} 块的内容已过保留期（内容副本无法解码），账本仍在，内容取不到",
        )

    columns = _column_names(raw_columns)
    if not isinstance(raw_rows, list):
        raise ApiError(
            "execution.chunk_expired",
            f"第 {label} 块的内容已过保留期（内容副本无法解码），账本仍在，内容取不到",
        )

    if raw_rows and all(isinstance(row, dict) for row in raw_rows):
        if not columns:
            seen: list[str] = []
            for row in raw_rows:
                for key in row.keys():
                    name = _text(key)
                    if name not in seen:
                        seen.append(name)
            columns = seen
        rows = [[_encode(row.get(name)) for name in columns] for row in raw_rows]
    else:
        rows = []
        width = len(columns)
        for row in raw_rows:
            if isinstance(row, (list, tuple)):
                values = [_encode(item) for item in row]
            else:
                values = [_encode(row)]
            width = max(width, len(values))
            rows.append(values)
        if not columns and width:
            columns = [f"column_{index + 1}" for index in range(width)]
    return columns, rows


async def chunk_content(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    step_id: str | None,
    chunk_ref: Any,
    *,
    limit: Any = None,
    edge_id: str | None = None,
    partition_id: str | None = None,
    attempt: int | None = None,
    epoch: int | None = None,
) -> dict[str, Any]:
    """读取单块业务内容：`columns` 是列名数组，`rows` 是按列序排列的行数组。"""
    await execution.load_execution(db, user, execution_id)
    if step_id is not None:
        await _require_step(db, execution_id, step_id)
    max_rows = _clamp_limit(limit)

    ledger = await _ledger_rows(
        db,
        execution_id,
        step_id,
        chunk_ref,
        edge_id=edge_id,
        partition_id=partition_id,
        attempt=attempt,
        epoch=epoch,
    )
    if not ledger:
        raise ApiError("execution.chunk_not_found", f"该 step 下没有第 {chunk_ref} 块")
    if len(ledger) > 1:
        raise bad_param(
            "chunk",
            "命中多个块（同一块存在多次尝试或多个分区），请用 edge_id / partition_id / attempt / epoch 收窄",
        )

    row = ledger[0]
    payload, encoding_version = await _payload_for(db, execution_id, row)
    if payload is None:
        raise ApiError(
            "execution.chunk_expired",
            f"第 {chunk_ref} 块的内容已过保留期（内容副本不在库内），账本仍在，内容取不到",
        )

    value = _decode(payload, encoding_version, chunk_ref)
    if value is _DECODE_FAILED:
        raise ApiError(
            "execution.chunk_expired",
            f"第 {chunk_ref} 块的内容已过保留期（内容副本无法解码），账本仍在，内容取不到",
        )
    columns, rows = _normalise(value, chunk_ref)
    total = len(rows)
    return {
        "execution_id": _text(row.get("execution_id")),
        "edge_id": _text(row.get("edge_id")),
        "step_id": _text(row.get("step_id")),
        "partition_id": _text(row.get("partition_id")),
        "chunk_id": _text(row.get("chunk_id")),
        "attempt": _int(row.get("attempt")),
        "epoch": _int(row.get("epoch")),
        "revision": _int(row.get("revision")),
        "chunk_no": _opt_int(row.get("chunk_no")),
        "kind": _text(row.get("kind")),
        "columns": columns,
        "rows": rows[:max_rows],
        "total": total,
        "truncated": total > max_rows,
    }
