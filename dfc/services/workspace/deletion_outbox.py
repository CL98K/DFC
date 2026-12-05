"""删除意图 outbox：冻结、派发、回读确认（部署与运维 §6.2 / D-05 上半）。

分工（严格按设计）：

- `enqueue`   —— 在**业务事务内**写 `dfc_workspace_deletion_outbox`，不做任何 IO；
                 outbox 只保证「待派发」，它不是独立日志的持久证明。
- `confirm_inline` —— 同步确认一条事件：提交通知独立日志 → 回读权威记录 → 逐字段
                 核对冻结内容/规范 hash/签名/前序/游标 → 再回 PG 以原
                 `workspace_revision` + `operation_id` + outbox 状态做 CAS 置
                 `confirmed`。三者都过，调用方才可以返回 202。
- `dispatch_once` —— 后台补投：短租约领取 `pending`/过期租约的事件，走同一确认
                 路径；确认成功且收尾可归因时把该次删除真正收尾（空间已删、
                 审计、版本递增），否则按对账口径 blocked/quarantine。
- `quarantine` —— 断链、签名错误、内容冲突一律隔离，禁止清理或重投掩盖。

为什么确认失败时不把冻结一起回滚：设计要求「保留冻结、原意图/幂等占位和
outbox，响应 503 common.not_ready，不释放 key 另建删除」。所以调用方拿到
`JournalUnavailable`/`JournalIntegrityError` 后应当**保留**墓碑与 outbox 行，
返回 503 让事务提交，由后台 dispatcher 按原 event_id 重试。
"""

from __future__ import annotations

import contextlib
import json
import logging
import uuid
from datetime import datetime
from typing import Any, AsyncIterator, Sequence

from dfc.common.errors import ApiError
from dfc.common.timeutil import fmt, utcnow
from dfc.services.workspace import journal_service

#: 补投/自愈的日志出口（不在这里配 handler，由 app 的统一日志配置接管）。
log = logging.getLogger(__name__)

#: 事件类型（独立日志里的 event_type）。
EVENT_BLOCKED = "workspace.deletion.blocked"
EVENT_COMPLETED = "workspace.deletion.completed"

#: outbox 状态机。
PENDING = "pending"
LEASED = "leased"
APPENDED = "appended"
CONFIRMED = "confirmed"
QUARANTINE = "quarantine"

OPEN_STATES = (PENDING, LEASED, APPENDED)

#: 租约时长：远长于一次本地 append（毫秒级），又短到崩溃后能很快被接管。
LEASE_SECONDS = 30

#: 单轮最多处理多少条，避免后台循环长时间占住连接。
DISPATCH_BATCH = 20

#: 漂移推进证据链的 schema 标记。它同时写进墓碑 `audit_snapshot.deletion_evidence`
#: 与收尾审计的 `change_summary.drift_evidence`，也是保留期清理（purge）在
#: 「墓碑版本 ≠ 完成事件下一版」时唯一接受的凭据（见 dfc/services/workspace/purge.py）。
DRIFT_EVIDENCE_SCHEMA = "workspace.deletion.drift_evidence/v1"

#: 删除流程自己的审计动作（与 space.py 里的字面量一致）。
DELETE_ACTION = "永久删除业务空间"

#: 墓碑被判定「不可归因」时，phase 用 PENDING 表示仍在清理队列里等人工。
DELETION_STATE_UNKNOWN = "unknown"

#: 意图登记之后，会让业务空间版本前进、从而打断「版本恰好 +1」归因的业务动作。
#: 这些动作出现在登记之后，就不能再说漂移来自删除流程自身，判为不可归因。
DRIFT_BLOCKING_ACTIONS = (
    "新建业务空间",
    "修改业务空间",
    "归档业务空间",
    "移动资产",
    "添加空间成员",
    "移除空间成员",
)

_TABLE = "dfc_workspace_deletion_outbox"


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _payload_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


# --------------------------------------------------------------------------- #
# 连接适配：`Database`（后台派发）与 `idempotency` 交来的事务连接（同步路径）
# 都可用。冻结与确认都要落在调用方那个事务里，不能另开连接。
# --------------------------------------------------------------------------- #
async def _row(source: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(source, "fetch_one"):
        return await source.fetch_one(sql, params)
    cursor = await source.execute(sql, params)
    return await cursor.fetchone()


async def _rows(source: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(source, "fetch_all"):
        return list(await source.fetch_all(sql, params))
    cursor = await source.execute(sql, params)
    return list(await cursor.fetchall())


# --------------------------------------------------------------------------- #
# 1. 冻结（事务内，无 IO）
# --------------------------------------------------------------------------- #


async def enqueue(
    db,
    *,
    event_id: str,
    operation_id: str,
    workspace_id: str,
    workspace_revision: int,
    request_hash: str,
    event_type: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """把一次派发意图登记进 outbox；同 event_id 重复登记是幂等的。"""
    stamp = utcnow()
    row = await _row(db,
        f"""
        INSERT INTO {_TABLE} (
            event_id, operation_id, workspace_id, workspace_revision, request_hash,
            event_type, payload, state, attempts, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, 0, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id, operation_id, workspace_id, workspace_revision,
                  request_hash, event_type, payload, state
        """,
        (
            event_id,
            operation_id,
            workspace_id,
            int(workspace_revision),
            request_hash,
            event_type,
            _json(payload),
            PENDING,
            stamp,
            stamp,
        ),
    )
    if row is not None:
        return row
    found = await _row(db,
        f"SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        f" event_type, payload, state FROM {_TABLE} WHERE event_id = %s",
        (event_id,),
    )
    if found is None:  # pragma: no cover - 只可能被并发删除
        raise ApiError("common.not_ready", "删除意图登记失败，请稍后重试")
    if str(found["event_type"]) != event_type or _payload_dict(found["payload"]) != payload:
        raise ApiError(
            "idempotency.conflict", "同一次删除的目标状态已变化，请重新发起删除"
        )
    return found


# --------------------------------------------------------------------------- #
# 2. 确认（独立持久 + 回读校验 + PG CAS）
# --------------------------------------------------------------------------- #


def _record(row: dict[str, Any]) -> dict[str, Any]:
    payload = _payload_dict(row.get("payload"))
    return {
        "event_type": str(row["event_type"]),
        "event_id": str(row["event_id"]),
        "workspace_id": str(row["workspace_id"]),
        "operation_id": str(row["operation_id"]),
        "workspace_revision": int(row["workspace_revision"]),
        "requested_at": str(payload.get("requested_at") or ""),
        "requested_by": str(payload.get("requested_by") or ""),
        "request_hash": str(row["request_hash"]),
        "audit_snapshot": payload.get("audit_snapshot") or {},
    }


def _check_readback(row: dict[str, Any], record: dict[str, Any]) -> None:
    """回读到的记录必须与 PG 里冻结的字段逐项相同，否则不许确认。"""
    expected = _record(row)
    for field, value in expected.items():
        if field == "audit_snapshot":
            if _payload_dict(record.get(field)) != _payload_dict(value):
                raise journal_service.JournalIntegrityError(
                    f"回读记录 {row['event_id']} 的 audit_snapshot 与冻结内容不一致"
                )
            continue
        if str(record.get(field)) != str(value):
            raise journal_service.JournalIntegrityError(
                f"回读记录 {row['event_id']} 的 {field} 与冻结内容不一致"
            )


async def _load(db, event_id: str) -> dict[str, Any] | None:
    return await _row(db,
        f"SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        f" event_type, payload, state, attempts, journal_ref, journal_hash, journal_sequence,"
        f" journaled_at"
        f" FROM {_TABLE} WHERE event_id = %s",
        (event_id,),
    )


async def _mark_quarantine(db, event_id: str, reason: str) -> None:
    await db.execute(
        f"UPDATE {_TABLE} SET state = %s, last_error = %s, lease_owner = NULL,"
        f" lease_until = NULL, updated_at = %s"
        f" WHERE event_id = %s AND state = ANY(%s)",
        (QUARANTINE, reason[:500], utcnow(), event_id, list(OPEN_STATES)),
    )


async def _mark_pending_error(db, event_id: str, reason: str) -> None:
    await db.execute(
        f"UPDATE {_TABLE} SET state = %s, attempts = attempts + 1, last_error = %s,"
        f" lease_owner = NULL, lease_until = NULL, updated_at = %s"
        f" WHERE event_id = %s AND state = ANY(%s)",
        (PENDING, reason[:500], utcnow(), event_id, list(OPEN_STATES)),
    )


async def _confirmed_readback(
    db,
    row: dict[str, Any],
    event_id: str,
    *,
    receipt: dict[str, Any] | None = None,
    stored: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """对一条“声称已确认”的 outbox 行做独立日志回读 + 独立 PG 回读。

    `receipt`/`stored` 是刚完成 append+日志回读的凭据；缺省时（早返回路径）
    以 PG 行上的 journal_ref/hash/sequence 为待核凭据，但仍必须重新读日志。
    返回的是 PG 独立回读得到的完整行，绝不返回调用方传入的内存快照。
    """
    if stored is None:
        stored = await journal_service.fetch(event_id)
    if stored is None:
        raise journal_service.JournalUnavailable(f"独立日志回读不到事件 {event_id}")
    _check_readback(row, stored)

    if receipt is not None:
        expected_hash = str(receipt.get("record_hash") or "")
        expected_sequence = int(receipt.get("sequence") or 0)
        expected_ref = str(receipt.get("journal_ref") or "")
    else:
        expected_hash = str(row.get("journal_hash") or "")
        expected_sequence = int(row.get("journal_sequence") or 0)
        expected_ref = str(row.get("journal_ref") or "")

    if str(stored.get("record_hash") or "") != expected_hash:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的日志回读 hash 与确认凭据不一致"
        )
    if int(stored.get("sequence") or 0) != expected_sequence:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的日志回读游标与确认凭据不一致"
        )

    fresh = await _load(db, event_id)
    if fresh is None:
        raise journal_service.JournalUnavailable(f"PG 确认后回读不到事件 {event_id}")
    if str(fresh["state"]) != CONFIRMED:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认后回读 state={fresh['state']}，不是 confirmed"
        )
    if str(fresh.get("journal_ref") or "") != expected_ref:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认后回读 journal_ref 与独立日志不一致"
        )
    if str(fresh.get("journal_hash") or "") != expected_hash:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认后回读 journal_hash 与独立日志不一致"
        )
    if int(fresh.get("journal_sequence") or 0) != expected_sequence:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认后回读 journal_sequence 与独立日志不一致"
        )
    if fresh.get("journaled_at") is None:
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认后回读缺少 journaled_at"
        )
    # 回读到的 PG 行也必须与权威日志里的冻结字段一致，不能只核 journal_* 三列。
    _check_readback(fresh, stored)
    return fresh


async def confirm_inline(db, event_id: str) -> dict[str, Any]:
    """把一条 outbox 事件确认到独立日志。失败抛 Journal* 异常，由调用方决定降级。

    确认的权威顺序：独立日志 append + 独立回读 → PG CAS → PG 独立回读 confirmed 行。
    任何“读到的状态”都必须来自独立查询或独立介质，不能只用本次内存快照。
    """
    row = await _load(db, event_id)
    if row is None:
        raise journal_service.JournalUnavailable(f"outbox 事件 {event_id} 不存在")
    if str(row["state"]) == CONFIRMED:
        # 不能只凭本次 SELECT 的 confirmed 快照返回：日志记录必须真实存在且对得上。
        return await _confirmed_readback(db, row, event_id)
    if str(row["state"]) == QUARANTINE:
        raise journal_service.JournalIntegrityError(
            f"outbox 事件 {event_id} 已被隔离：{row.get('journal_hash') or ''}"
        )

    record_in = _record(row)
    receipt = await journal_service.append(record_in)
    stored = await journal_service.fetch(event_id)
    if stored is None:
        raise journal_service.JournalUnavailable(
            f"独立日志回读不到事件 {event_id}"
        )
    _check_readback(row, stored)
    if str(stored.get("record_hash") or "") != str(receipt.get("record_hash") or ""):
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的回读 hash 与 append 收据不一致"
        )
    # 前序/游标必须与 append 返回的收据一致，防止并发写入把链换掉。
    if int(stored.get("sequence") or 0) != int(receipt.get("sequence") or 0):
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的回读游标与收据不一致"
        )

    updated = await _row(db,
        f"""
        UPDATE {_TABLE}
           SET state = %s, journal_ref = %s, journal_hash = %s,
               journal_sequence = %s, journaled_at = %s, last_error = NULL,
               lease_owner = NULL, lease_until = NULL, updated_at = %s
         WHERE event_id = %s AND operation_id = %s AND workspace_revision = %s
           AND state = ANY(%s)
        RETURNING event_id, operation_id, workspace_id, workspace_revision, state
        """,
        (
            CONFIRMED,
            receipt.get("journal_ref"),
            stored.get("record_hash"),
            int(stored.get("sequence") or 0),
            utcnow(),
            utcnow(),
            event_id,
            str(row["operation_id"]),
            int(row["workspace_revision"]),
            list(OPEN_STATES),
        ),
    )
    if updated is None:
        # 并发 DELETE 的已知窗口：两个请求都读到「未确认」快照，都走完幂等 append，
        # 先到的那次把 state 改成 confirmed，后到的这次 CAS 就必然落空。这属于
        # 「同一 event_id 已被确认」，不是完整性受损：回读确认一致后按成功返回，
        # 契约（DELETE /workspaces/{wid}）只允许 202/409，不能把它暴露成 503。
        fresh = await _load(db, event_id)
        if (
            fresh is not None
            and str(fresh["state"]) == CONFIRMED
            and str(fresh.get("journal_ref") or "") == str(receipt.get("journal_ref") or "")
            and str(fresh.get("journal_hash") or "") == str(stored.get("record_hash") or "")
            and int(fresh.get("journal_sequence") or 0)
            == int(stored.get("sequence") or 0)
        ):
            return await _confirmed_readback(db, fresh, event_id, stored=stored)
        raise journal_service.JournalIntegrityError(
            f"事件 {event_id} 的 PG 确认 CAS 未命中（冻结状态已被改动）"
        )
    # CAS 成功后仍要独立重读 PG；RETURNING 的 6 列既不完整也不是回读证据。
    # 冻结字段核对以最初的完整 row 为准，返回值以独立回读的 fresh 为准。
    return await _confirmed_readback(
        db, row, event_id, receipt=receipt, stored=stored
    )


async def freeze_and_confirm(db, event_id: str) -> dict[str, Any] | None:
    """确认一条事件；失败时把错误记进 outbox 并原样抛出，冻结行保持不变。"""
    try:
        return await confirm_inline(db, event_id)
    except journal_service.JournalIntegrityError as exc:
        await _mark_quarantine(db, event_id, str(exc))
        raise
    except journal_service.JournalConflict as exc:
        # 运维 `:402`：同一 event_id 出现异内容属「禁止清理/重投掩盖」的情形，进 quarantine。
        await _mark_quarantine(db, event_id, str(exc))
        raise journal_service.JournalIntegrityError(str(exc)) from exc
    except journal_service.JournalUnavailable as exc:
        await _mark_pending_error(db, event_id, str(exc))
        raise


# --------------------------------------------------------------------------- #
# 3. 收尾（确认之后的真正清理）
# --------------------------------------------------------------------------- #


async def complete_deletion(
    db,
    row: dict[str, Any],
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
    drift_evidence: dict[str, Any] | None = None,
) -> bool:
    """把已确认的完成事件落成实际的永久删除。返回是否本次完成。

    `drift_evidence` 是 `_settle_confirmed` 在锁内生成的推进证据（schema
    `DRIFT_EVIDENCE_SCHEMA`）：意图登记之后 head 推进过时，`finalize_deletion`
    只接受「observed_head_revision 与锁内 head 一致、漂移逐项可归因」的证据，
    绝不无条件放水；没有证据的漂移必须走 blocked/quarantine 等人工对账。
    """

    from dfc.services.workspace import space  # 延迟导入：space 依赖本模块

    payload = _payload_dict(row.get("payload")) if "payload" in row else {}
    return await space.finalize_deletion(
        db,
        workspace_id=str(row["workspace_id"]),
        operation_id=str(row["operation_id"]),
        workspace_revision=int(row["workspace_revision"]),
        before_revision=int(payload.get("previous_revision") or 0),
        requested_by=str(payload.get("requested_by") or ""),
        blocked_reasons=payload.get("blocked_reasons") or [],
        event_id=str(row["event_id"]),
        ip=ip,
        user=user,
        drift_evidence=drift_evidence,
    )
async def settle_inline(
    db, workspace_id: str, operation_id: str, *, user: dict[str, Any] | None = None,
    ip: str | None = None, replay: bool = False,
) -> dict[str, Any] | None:
    """同步路径：日志确认后立刻尝试收尾（失败保留意图，后台按同一判据重试）。

    - 事件不存在 → 返回 None，调用方照常响应（重放同样不补建任何行）；
    - 事件已确认且是完成事件 → 走严格自愈 `_settle_confirmed`：可归因才收尾，
      不可归因/证据缺口抛 `ApiError("common.not_ready", …)`，handler 继续回 503
      并保留本次删除意图（fail-closed，不放宽）；重放（``replay=True``）只做只读
      判定，已落定的删除照常回放原回执，不因对账缺证据二次 503；
    - 事件仍是待派发状态 → 走 `freeze_and_confirm`，失败原样抛出（既有口径）。
    """

    row = await _row(
        db,
        f"SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        f" event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
        f" journaled_at FROM {_TABLE}"
        f" WHERE workspace_id = %s AND (event_id = %s OR operation_id = %s)"
        f" ORDER BY (state = %s), created_at DESC LIMIT 1",
        (str(workspace_id), str(operation_id), str(operation_id), CONFIRMED),
    )
    if row is None:
        return None
    if str(row["state"]) == CONFIRMED and str(row["event_type"]) == EVENT_COMPLETED:
        _raise_settle_outcome(
            await _settle_confirmed(db, row, user=user, ip=ip, replay=replay)
        )
        return row
    try:
        settled = await freeze_and_confirm(db, str(row["event_id"]))
    except journal_service.JournalIntegrityError:
        # 并发请求已经确认了同一事件：`freeze_and_confirm` 的 CAS 会未命中。重新
        # 读取后按「已确认」路径收尾；现场已落定时直接回放原回执（不重复写日志，
        # 也不把并发成功误报成 503）。真的读不到已确认行才原样抛出。
        fresh = await _row(
            db,
            f"SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
            f" event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
            f" journaled_at FROM {_TABLE} WHERE event_id = %s",
            (str(row["event_id"]),),
        )
        if fresh is None or str(fresh["state"]) != CONFIRMED:
            raise
        if str(fresh["event_type"]) != EVENT_COMPLETED:
            return fresh
        if await _replay_settled(db, fresh):
            return fresh
        outcome = await _settle_confirmed(db, fresh, user=user, ip=ip, replay=replay)
        if outcome == "completed" or await _replay_settled(db, fresh):
            return fresh
        _raise_settle_outcome(outcome)
        return fresh
    if settled is not None and str(row["event_type"]) == EVENT_COMPLETED:
        fresh = await _row(
            db,
            f"SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
            f" event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
            f" journaled_at FROM {_TABLE} WHERE event_id = %s",
            (str(row["event_id"]),),
        )
        outcome = await _settle_confirmed(
            db, fresh or row, user=user, ip=ip, replay=replay
        )
        _raise_settle_outcome(outcome)
    return settled


def _raise_settle_outcome(outcome: str) -> None:
    """把自愈结论翻译成同步路径的异常口径（fail-closed，不放宽）。"""

    if outcome == "blocked":
        raise ApiError(
            "common.not_ready",
            "删除日志已确认，但空间状态变更无法归因到本次删除；本次删除意图已保留，等待人工对账",
        )
    if outcome == "quarantine":
        raise journal_service.JournalIntegrityError(
            "已确认的删除意图与墓碑/独立日志对不上，已隔离待人工核对"
        )
    if outcome == "retry":
        raise journal_service.JournalUnavailable(
            "独立恢复日志暂不可用，本次删除意图已保留"
        )


# --------------------------------------------------------------------------- #
# 4. 后台派发（租约 + 同一确认路径）
# --------------------------------------------------------------------------- #


async def claim(db, *, owner: str, limit: int = DISPATCH_BATCH) -> list[dict[str, Any]]:
    """领取一个批次的待派发事件（短租约，过期可被接管）。"""
    stamp = utcnow()
    rows = await _rows(db,
        f"""
        WITH picked AS (
            SELECT event_id FROM {_TABLE}
             WHERE state = ANY(%s)
               AND (lease_until IS NULL OR lease_until < %s)
             ORDER BY created_at
             LIMIT %s
             FOR UPDATE SKIP LOCKED
        )
        UPDATE {_TABLE} o
           SET state = %s, lease_owner = %s, lease_until = %s + (%s || ' seconds')::interval,
               updated_at = %s
          FROM picked
         WHERE o.event_id = picked.event_id
        RETURNING o.event_id, o.operation_id, o.workspace_id, o.workspace_revision,
                  o.request_hash, o.event_type, o.payload, o.state
        """,
        (list(OPEN_STATES), stamp, int(limit), LEASED, owner, stamp, LEASE_SECONDS, stamp),
    )
    return list(rows or [])


async def dispatch_once(db, *, owner: str | None = None) -> dict[str, int]:
    """一轮对账：领取 → 确认 → 收尾。返回计数，供日志与测试断言。"""
    if not journal_service.configured():
        return {"claimed": 0, "confirmed": 0, "completed": 0, "quarantine": 0, "retry": 0}
    owner = owner or f"dispatcher-{uuid.uuid4().hex[:8]}"
    rows = await claim(db, owner=owner)
    counts = {"claimed": len(rows), "confirmed": 0, "completed": 0, "quarantine": 0, "retry": 0}
    for row in rows:
        event_id = str(row["event_id"])
        try:
            await confirm_inline(db, event_id)
        except journal_service.JournalIntegrityError:
            await _mark_quarantine(db, event_id, "独立日志校验失败")
            counts["quarantine"] += 1
            continue
        except journal_service.JournalUnavailable as exc:
            await _mark_pending_error(db, event_id, str(exc))
            counts["retry"] += 1
            continue
        counts["confirmed"] += 1
        if str(row["event_type"]) == EVENT_COMPLETED:
            try:
                if await complete_deletion(db, row):
                    counts["completed"] += 1
            except ApiError as exc:
                # 收尾被版本/状态条件挡下（例如意图登记后空间又推进过）：确认结果
                # 保留，交给 reconcile_confirmed 自愈；不要把异常抛出去打断整轮补投，
                # 否则同一批里其它事件也发不出去。
                await _note_retry_error(db, event_id, str(exc))
                counts["retry"] += 1
    return counts


# --------------------------------------------------------------------------- #
# 5. 自愈：日志已确认、收尾却没落地的意图（task-36）
# --------------------------------------------------------------------------- #


#: 墓碑「已完成」态，与 `space.DELETION_STATE_COMPLETED` 同值。这里另立常量是为了
#: 不在模块顶层 import space（space 延迟导入本模块，避免循环导入）。
_TOMBSTONE_COMPLETED = "completed"


@contextlib.asynccontextmanager
async def _tx(handle: Any) -> AsyncIterator[Any]:
    """拿到可执行语句的连接：`Database` 开新事务，已经是事务连接就直接用。

    与 `purge._transaction` 同形：`Database` 有 `fetch_one` 快捷方法，psycopg 的
    事务连接只有 `execute` + 游标。自愈要「读 head + 收尾」在同一事务里完成。
    """
    if hasattr(handle, "fetch_one"):
        async with handle.transaction() as conn:
            yield conn
        return
    yield handle


async def _quarantine_confirmed(db, event_id: str, reason: str) -> None:
    """把一条已确认的事件隔离（`_mark_quarantine` 只动 OPEN_STATES，这里要动 confirmed）。"""
    log.warning("删除意图隔离：event_id=%s 原因=%s", event_id, reason)
    await db.execute(
        f"UPDATE {_TABLE} SET state = %s, last_error = %s, lease_owner = NULL,"
        f" lease_until = NULL, updated_at = %s WHERE event_id = %s AND state = %s",
        (QUARANTINE, reason[:500], utcnow(), event_id, CONFIRMED),
    )


async def _note_retry_error(db, event_id: str, reason: str) -> None:
    """记下这次收尾没成功，但**保持 confirmed**：回退 pending 会触发日志重复追加。"""
    await db.execute(
        f"UPDATE {_TABLE} SET attempts = attempts + 1, last_error = %s, updated_at = %s"
        f" WHERE event_id = %s AND state = %s",
        (reason[:500], utcnow(), event_id, CONFIRMED),
    )


async def _align_tombstone_completed(
    conn: Any, row: dict[str, Any], evidence: dict[str, Any] | None = None
) -> None:
    """空间行已消失或已按本次操作收尾：把墓碑补成 completed。

    `workspace_revision` 只在证据能证明「收尾当时落下的版本」时补齐（例如
    空间行已按本次操作推进且审计记录了 before→after），否则保持原值不重算。
    补记同样要带证据（`audit_snapshot.deletion_evidence`）——保留期清理只认这条链。
    """
    stamp = utcnow()
    evidence_patch = (
        json.dumps({"deletion_evidence": evidence}, ensure_ascii=False)
        if evidence
        else "{}"
    )
    attribution = (evidence or {}).get("attribution") or {}
    completed_revision: int | None = None
    if (
        (evidence or {}).get("result") == "attributable"
        and str(attribution.get("kind") or "") == "own_finalize_bump"
        and (evidence or {}).get("observed_head_revision") is not None
    ):
        completed_revision = int(evidence["observed_head_revision"])
    await conn.execute(
        "UPDATE dfc_workspace_tombstone"
        " SET state = %s, phase = %s, completed_at = COALESCE(completed_at, %s),"
        " workspace_revision = COALESCE(%s, workspace_revision),"
        " recovery_journal_ref = COALESCE(recovery_journal_ref, %s),"
        " recovery_journal_hash = COALESCE(recovery_journal_hash, %s),"
        " recovery_journaled_at = COALESCE(recovery_journaled_at, %s),"
        " audit_snapshot = COALESCE(audit_snapshot, '{}'::jsonb) || %s::jsonb,"
        " revision = revision + 1, updated_at = %s"
        " WHERE workspace_id = %s AND state <> %s",
        (
            _TOMBSTONE_COMPLETED,
            _TOMBSTONE_COMPLETED,
            stamp,
            completed_revision,
            row.get("journal_ref"),
            row.get("journal_hash"),
            row.get("journaled_at"),
            evidence_patch,
            stamp,
            str(row["workspace_id"]),
            _TOMBSTONE_COMPLETED,
        ),
    )


async def _replay_settled(db, row: dict[str, Any]) -> bool:
    """只读判断：这条完成事件是否已经按本次操作落定（重放路径专用，不写任何东西）。

    保留期清理（purge）会在完成之后移除墓碑与 outbox 行；重放一个已经成功的删除
    不能因此再判 503，也不能补建墓碑——空间行上的 `deletion_operation_id` 是评判
    「本次操作确实收尾过」的最小事实。
    """

    workspace_key = str(row["workspace_id"])
    operation_id = str(row["operation_id"])
    tomb = await _row(
        db,
        "SELECT state, workspace_revision FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_key,),
    )
    if tomb is not None and str(tomb.get("state") or "") == _TOMBSTONE_COMPLETED:
        return True
    live = await _row(
        db,
        "SELECT deleted_at, deletion_operation_id FROM dfc_workspace WHERE id = %s",
        (workspace_key,),
    )
    return (
        live is not None
        and live.get("deleted_at") is not None
        and str(live.get("deletion_operation_id") or "") == operation_id
    )


async def _settle_confirmed(
    db,
    row: dict[str, Any],
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
    replay: bool = False,
) -> str:
    """对一条已确认的完成事件做「锁内取证 → 判定 → 收尾」，返回结论。

    结论取值：

    - ``completed``  证据链可归因且收尾成功（幂等：重复调用返回 completed，不写第二遍账）；
    - ``blocked``    漂移/证据缺口，**不收尾**，墓碑置 unknown 并在 `blocked_reasons`
                     写下可核对的证据与原因，等人工对账；
    - ``quarantine`` 墓碑缺失 / operation_id 与冻结版本对不上 / 日志链核验不通过；
    - ``retry``      被并发或暂时性错误挡下，下一轮再来。

    整个判定与收尾在**同一个事务、同一把行锁**内完成：只有同一墓碑、同一 operation、
    独立日志已核验、空间持续冻结、且 head 的推进能逐项归因到本次删除流程时，才允许
    在当前 head 上 CAS 收尾（部署与运维 §6.2「confirmed 收尾与 revision 漂移裁决」）。
    重放请求（``replay=True``）只做只读判定，不补账、不改状态。
    """

    from dfc.services.workspace import space  # 延迟导入：space 依赖本模块

    event_id = str(row["event_id"])
    workspace_key = str(row["workspace_id"])
    operation_id = str(row["operation_id"])

    if replay and await _replay_settled(db, row):
        return "completed"

    # 1) 独立日志：只回读已确认的那条记录，逐字段核对（不 append、不改 hash）。
    try:
        record = await journal_service.fetch(event_id)
    except journal_service.JournalIntegrityError as exc:
        await _quarantine_confirmed(db, event_id, f"独立日志链核验不通过：{exc}")
        return "quarantine"
    except journal_service.JournalUnavailable:
        await _note_retry_error(db, event_id, "独立恢复日志暂不可用")
        return "retry"
    if record is None:
        await _quarantine_confirmed(db, event_id, "独立日志里找不到这条已确认事件")
        return "quarantine"
    expected = {
        "event_type": EVENT_COMPLETED,
        "workspace_id": workspace_key,
        "operation_id": operation_id,
        "request_hash": str(row["request_hash"]),
        "record_hash": str(row["journal_hash"]),
        "sequence": int(row.get("journal_sequence") or 0),
        "workspace_revision": int(row["workspace_revision"]),
    }
    actual = {
        "event_type": str(record.get("event_type") or ""),
        "workspace_id": str(record.get("workspace_id") or ""),
        "operation_id": str(record.get("operation_id") or ""),
        "request_hash": str(record.get("request_hash") or ""),
        "record_hash": str(record.get("record_hash") or ""),
        "sequence": int(record.get("sequence") or 0),
        "workspace_revision": int(record.get("workspace_revision") or 0),
    }
    mismatched = [key for key, value in expected.items() if actual[key] != value]
    if mismatched:
        await _quarantine_confirmed(
            db, event_id, "独立日志记录与 outbox 冻结内容不一致：" + "、".join(mismatched)
        )
        return "quarantine"

    # 2) 锁内取证 + 判定 + 收尾（同一事务）。
    try:
        async with _tx(db) as conn:
            # 锁序统一成「先空间行、后墓碑」：space.finalize_deletion 也是先锁
            # dfc_workspace 再锁墓碑。反过来（先墓碑后空间）会和并发 DELETE 形成
            # ABBA 死锁（PG DeadlockDetected），两个请求里总有一个被回滚成 503。
            await _row(
                conn,
                "SELECT id FROM dfc_workspace WHERE id = %s FOR UPDATE",
                (workspace_key,),
            )
            tomb = await _row(
                conn,
                "SELECT * FROM dfc_workspace_tombstone WHERE workspace_id = %s FOR UPDATE",
                (workspace_key,),
            )
            if tomb is None:
                await _quarantine_confirmed(db, event_id, "墓碑缺失：已确认的删除找不到对应意图")
                return "quarantine"
            tomb_op = str(tomb.get("deletion_operation_id") or "")
            frozen = int(row["workspace_revision"])
            if tomb_op not in ("", operation_id):
                await _quarantine_confirmed(db, event_id, "墓碑冻结的 operation_id 与事件不一致")
                return "quarantine"
            if str(tomb.get("state") or "") == _TOMBSTONE_COMPLETED:
                # 已有工作者收尾：幂等回读，不重复写审计/日志。放在版本校验之前——
                # 收尾后墓碑落的是冻结版本 + 1，与事件里的冻结版本天然不等。
                return "completed"
            if int(tomb.get("workspace_revision") or 0) != frozen:
                await _quarantine_confirmed(db, event_id, "墓碑冻结的 workspace_revision 与事件不一致")
                return "quarantine"

            evidence = await _assess_evidence(conn, row, tomb, record)
            if evidence["result"] != "attributable":
                detail = "；".join(evidence["attribution"]["blocking"]) or evidence["result"]
                await _mark_unsettled(conn, row, tomb, evidence, detail=detail)
                return "blocked"
            kind = str((evidence.get("attribution") or {}).get("kind") or "")
            if kind in ("own_finalize_bump", "row_missing_finalize_chain"):
                # 空间已经按本次操作收尾（或行已消失），审计里也有收尾证据：
                # 只补记墓碑，不再跑一遍 finalize——重复 bump 版本、重复写审计都不对。
                await _align_tombstone_completed(conn, row, evidence)
                return "completed"
            if await complete_deletion(conn, row, user=user, ip=ip, drift_evidence=evidence):
                return "completed"
            # False 只可能来自 space.finalize_deletion 的「同一 operation 已删过」分支：
            # 并发请求/后台已经完成收尾，这是完成而不是失败（幂等回读，不重写账）。
            return "completed"
    except ApiError as exc:
        await _note_retry_error(db, event_id, str(exc))
        return "retry"
    except journal_service.JournalUnavailable:
        # 独立日志暂时读不到：保留意图等下一轮，不算证据缺口。
        await _note_retry_error(db, event_id, "独立恢复日志暂不可用")
        return "retry"
    except Exception as exc:  # noqa: BLE001 - 自愈任务不能拖垮后台循环
        log.exception("删除意图取证失败：event_id=%s", event_id)
        await _note_retry_error(db, event_id, f"{type(exc).__name__}: {exc}")
        return "retry"


def _parse_stamp(value: Any) -> Any:
    """把 payload 里的时间戳字符串转成 naive datetime（与 dfc_audit.ts 比较用）。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo is not None else value
    try:
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=None) if parsed.tzinfo is not None else parsed


async def _assess_evidence(conn, row, tomb, record) -> dict[str, Any]:
    """在行锁内收集「推进可归因」证据并给出判定。

    只读：不改墓碑/空间，不写日志。返回的 dict 会原样进审计 `change_summary` 与
    墓碑 `audit_snapshot.deletion_evidence`，必须自足、可复核。
    """

    workspace_key = str(row["workspace_id"])
    operation_id = str(row["operation_id"])
    frozen_revision = int(row["workspace_revision"])
    payload = _payload_dict(row.get("payload"))
    requested_at = _parse_stamp(payload.get("requested_at"))
    # payload 里的时间戳是登记时的本地时刻字符串；dfc_audit.ts 是 timestamptz。
    # 直接拿本地 naive 时间去和时间戳比较会因会话时区产生偏移，优先用墓碑里的
    # timestamptz 作为「意图登记之后」的切分点（同一来源、带时区、权威可复核）。
    tomb_requested_at = tomb.get("requested_at") if tomb is not None else None
    if isinstance(tomb_requested_at, datetime) and tomb_requested_at.tzinfo is not None:
        requested_at = tomb_requested_at

    live = await _row(
        conn,
        "SELECT id, revision, deleted_at, deletion_operation_id, deletion_phase"
        " FROM dfc_workspace WHERE id = %s FOR UPDATE",
        (workspace_key,),
    )
    audit_sql = (
        "SELECT action, before_revision, after_revision, change_summary, ts"
        " FROM dfc_audit WHERE target_kind = 'workspace' AND target_id = %s"
    )
    if requested_at is None:
        # 没有 requested_at 无法切分「登记之后」，只能看全量；保守起见按全量核对。
        audits = await _rows(conn, audit_sql + " ORDER BY ts", (workspace_key,))
    else:
        audits = await _rows(
            conn,
            audit_sql + " AND (ts IS NULL OR ts >= %s) ORDER BY ts",
            (workspace_key, requested_at),
        )

    observed_head = int(live["revision"]) if live is not None else None
    stage_failure: list[str] = []
    blocking: list[str] = []

    stages = {
        "journal": "ok" if record else "missing",
        "tombstone": "ok",
        "freeze": "ok",
        "attribution": "pending",
    }

    def audit_for(action: str) -> list[dict[str, Any]]:
        return [item for item in audits if str(item.get("action") or "") == action]

    # 3) 意图登记之后，本空间上是否有人改过业务数据（漂移来源）。
    own_changes = [
        item
        for item in audits
        if str(item.get("action") or "") in DRIFT_BLOCKING_ACTIONS
    ]
    own_finalize = [
        item
        for item in audit_for(DELETE_ACTION)
        if int(item.get("after_revision") or -1) == observed_head
        and str((item.get("change_summary") or {}).get("deletion_operation_id") or "")
        == operation_id
    ]

    kind = "no_drift"
    result = "attributable"
    deletion_evidence_ref: str | None = None

    if live is None:
        if own_finalize:
            kind = "row_missing_finalize_chain"
            deletion_evidence_ref = f"audit:{workspace_key}:{DELETE_ACTION}"
        else:
            kind = "row_missing_without_evidence"
            result = "unattributable"
            blocking.append("空间行已不存在，但审计里没有本次删除的收尾证据（不足以判完成）")
            stage_failure.append("freeze:行缺失")
            stages["freeze"] = "missing"
    else:
        deleted_at = live.get("deleted_at")
        row_op = str(live.get("deletion_operation_id") or "")
        head = int(live["revision"])
        if deleted_at is None:
            if head == frozen_revision:
                kind = "no_drift"
                if row_op not in ("", operation_id):
                    kind = "foreign_operation"
                    result = "unattributable"
                    blocking.append(f"空间已登记另一个删除操作 {row_op}")
                    stage_failure.append("freeze:异操作")
                    stages["freeze"] = "foreign"
            else:
                kind = "head_revision_drift_unattributed"
                result = "unattributable"
                blocking.append(
                    f"空间 head revision 已从冻结的 {frozen_revision} 推进到 {head}，"
                    "且没有本次删除流程的收尾证据可以解释这次推进"
                )
                stage_failure.append(f"freeze:无法归因（{frozen_revision}→{head}）")
                stages["freeze"] = "drift"
                if own_changes:
                    blocking.append(
                        "登记之后的业务写审计："
                        + "、".join(
                            f"{item.get('action')}（r{item.get('before_revision')}→"
                            f"r{item.get('after_revision')}）"
                            for item in own_changes
                        )
                    )
        else:
            if row_op == operation_id and head == frozen_revision + 1 and own_finalize:
                kind = "own_finalize_bump"
                deletion_evidence_ref = (
                    f"audit:{workspace_key}:{DELETE_ACTION}:r{frozen_revision}->r{head}"
                )
            else:
                kind = "finalize_evidence_missing"
                result = "unattributable"
                blocking.append(
                    f"空间已标记 deleted_at，但收尾证据对不上（head={head}、"
                    f"deletion_operation_id={row_op or '空'}、"
                    f"冻结版本={frozen_revision}）"
                )
                stage_failure.append("freeze:收尾证据缺口")
                stages["freeze"] = "missing"

    # 4) 墓碑与 outbox 冻结版本一致性（evidence 自身的可信前提）。收尾成功后墓碑落
    #    的是冻结版本 + 1，属于同一 operation 的合法留痕，不算版本被改写。
    if int(tomb.get("workspace_revision") or 0) not in (frozen_revision, frozen_revision + 1):
        result = "unattributable"
        blocking.append("墓碑冻结版本与完成事件不一致")
        stage_failure.append("tombstone:版本不同")
        stages["tombstone"] = "drift"

    if not record.get("record_hash"):
        result = "unattributable"
        blocking.append("独立日志记录缺少 record_hash")
        stage_failure.append("journal:摘要缺失")
        stages["journal"] = "missing"

    attribution_ok = result == "attributable" and not blocking
    stages["attribution"] = kind if result == "attributable" else "blocked"

    evidence: dict[str, Any] = {
        "schema": DRIFT_EVIDENCE_SCHEMA,
        "operation_id": operation_id,
        "event_id": str(row["event_id"]),
        "workspace_id": workspace_key,
        "frozen_revision": frozen_revision,
        "observed_head_revision": observed_head,
        "deleted_at": fmt(live.get("deleted_at")) if live is not None and live.get("deleted_at") else None,
        "continuously_frozen": bool(
            live is not None
            and live.get("deleted_at") is None
            and str(live.get("deletion_operation_id") or "") in ("", operation_id)
            and str(live.get("deletion_phase") or "") in ("", "cleaning", "completed")
            and not own_changes
        ),
        "attribution": {
            "ok": attribution_ok,
            "kind": kind,
            "items": [
                {
                    "from": frozen_revision,
                    "to": observed_head,
                    "reason": kind,
                    "evidence": deletion_evidence_ref or "",
                }
            ]
            if observed_head is not None and observed_head != frozen_revision
            else [],
            "blocking": blocking,
        },
        "journal": {
            "event_type": str(record.get("event_type") or ""),
            "ref": str(row.get("journal_ref") or ""),
            "record_hash": str(record.get("record_hash") or ""),
            "sequence": int(record.get("sequence") or 0),
            "workspace_revision": int(record.get("workspace_revision") or 0),
            "key_version": str(record.get("key_version") or ""),
        },
        "stages": stages,
        "result": "attributable" if attribution_ok else "unattributable",
        "checked_at": fmt(utcnow()),
    }
    if stage_failure:
        evidence["stage_failure"] = stage_failure
    return evidence


async def _mark_unsettled(conn, row, tomb, evidence, *, detail: str) -> None:
    """把不可归因的结论落到墓碑：state=unknown、blocked_reasons 追加可核对证据。

    幂等：同一 (code, observed_head_revision) 已经在 `blocked_reasons` 里就不再重复
    写审计，重复跑对账只更新检查时间。
    """

    workspace_key = str(row["workspace_id"])
    operation_id = str(row["operation_id"])
    frozen_revision = int(row["workspace_revision"])
    reasons = tomb.get("blocked_reasons") or []
    if not isinstance(reasons, list):
        reasons = [dict(reasons)] if isinstance(reasons, dict) else []
    code = "head_revision_drift_unattributed"
    observed_head = evidence.get("observed_head_revision")
    entry = {
        "code": code,
        "detail": detail,
        "observed_head_revision": observed_head,
        "frozen_revision": frozen_revision,
        "deletion_operation_id": operation_id,
        "result": evidence.get("result"),
        "evidence": "audit_snapshot.deletion_evidence",
        "checked_at": evidence.get("checked_at"),
    }
    known = any(
        isinstance(item, dict)
        and str(item.get("code") or "") == code
        and item.get("observed_head_revision") == observed_head
        and str(item.get("deletion_operation_id") or "") == operation_id
        for item in reasons
    )
    reasons = reasons + [entry] if not known else reasons
    snapshot = tomb.get("audit_snapshot") or {}
    if not isinstance(snapshot, dict):
        snapshot = {}
    snapshot = dict(snapshot)
    snapshot["deletion_evidence"] = evidence
    await conn.execute(
        "UPDATE dfc_workspace_tombstone"
        " SET state = %s, phase = %s, blocked_reasons = %s::jsonb,"
        "     audit_snapshot = %s::jsonb, revision = revision + 1, updated_at = now()"
        " WHERE workspace_id = %s",
        (
            DELETION_STATE_UNKNOWN,
            "cleaning",
            json.dumps(reasons, ensure_ascii=False),
            json.dumps(snapshot, ensure_ascii=False),
            workspace_key,
        ),
    )
    if known:
        return
    from dfc.services.auth import audit as audit_service

    await audit_service.record_for(
        None,
        None,
        "删除意图对账",
        target=f"{tomb.get('workspace_name') or ''}（{workspace_key}）",
        target_kind="workspace",
        target_id=workspace_key,
        workspace_id=workspace_key,
        before_revision=frozen_revision,
        after_revision=observed_head,
        change_summary={"deletion_operation_id": operation_id, "drift_evidence": evidence},
        conn=conn,
    )


async def reconcile_confirmed(db, *, limit: int = DISPATCH_BATCH) -> dict[str, int]:
    """后台自愈：把「日志已确认、收尾没落地」的完成事件推到终态（task-36/42）。

    与 task-36 的初版不同：不再无条件按锁内最新 head 收尾。每一行都走
    `_settle_confirmed`——同一墓碑、同一 operation、日志逐字段核验、空间持续冻结、
    且 head 推进能逐项归因时，才允许 CAS 收尾；否则墓碑置 `unknown` 并把证据写进
    `blocked_reasons`/`audit_snapshot.deletion_evidence`，等人工对账（设计 §6.2
    「confirmed 收尾与 revision 漂移裁决」）。

    自愈是幂等的，也不重复写账：日志只回读不 append；收尾后墓碑 state=completed
    的行不会再被扫到；审计只在首次判定「不可归因」时写一条。

    返回 {"scanned","completed","quarantine","blocked","retry"}。
    """

    if not journal_service.configured():
        return {"scanned": 0, "completed": 0, "quarantine": 0, "blocked": 0, "retry": 0}
    rows = await _rows(
        db,
        f"""
        SELECT o.event_id, o.operation_id, o.workspace_id, o.workspace_revision,
               o.request_hash, o.event_type, o.payload, o.state,
               o.journal_ref, o.journal_hash, o.journal_sequence, o.journaled_at,
               t.state AS tombstone_state
          FROM {_TABLE} o
          LEFT JOIN dfc_workspace_tombstone t ON t.workspace_id = o.workspace_id
         WHERE o.event_type = %s AND o.state = %s
           AND (t.workspace_id IS NULL OR t.state <> %s)
         ORDER BY o.created_at
         LIMIT %s
        """,
        (EVENT_COMPLETED, CONFIRMED, _TOMBSTONE_COMPLETED, int(limit)),
    )
    stats = {
        "scanned": len(rows or []),
        "completed": 0,
        "quarantine": 0,
        "blocked": 0,
        "retry": 0,
    }
    for row in rows or []:
        event_id = str(row["event_id"])
        if not str(row.get("tombstone_state") or "").strip():
            await _quarantine_confirmed(db, event_id, "墓碑缺失：已确认的删除找不到对应意图")
            stats["quarantine"] += 1
            continue
        outcome = await _settle_confirmed(db, row)
        stats[outcome] += 1
    return stats


async def pending_count(db) -> int:
    value = await db.fetch_value(
        f"SELECT count(*) FROM {_TABLE} WHERE state = ANY(%s)", (list(OPEN_STATES),)
    )
    return int(value or 0)


__all__ = [
    "DRIFT_EVIDENCE_SCHEMA",
    "EVENT_BLOCKED",
    "EVENT_COMPLETED",
    "CONFIRMED",
    "PENDING",
    "QUARANTINE",
    "claim",
    "complete_deletion",
    "confirm_inline",
    "dispatch_once",
    "enqueue",
    "freeze_and_confirm",
    "pending_count",
    "reconcile_confirmed",
    "settle_inline",
]