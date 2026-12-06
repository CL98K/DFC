"""独立节点心跳的入库（接口 §9.13.0，定稿 83；`POST /internal/nodes/{id}/heartbeat`）。

为什么单独一条通道：报告链一旦停摆（指标采集卡住、驱动查询挂住），`reports` 就发不出来，
而「这台机器还活着」这件事不该跟着指标一起断。定稿因此把节点在线心跳从报告序列里剥出来，
同时立了两条硬约束，本模块就是它们的落地点：

1. **普通 reports 永不推进 `heartbeat_at` 或续租**。报告侧重采样链已删掉该列写入
   （`identity._advance_node_sample`），`heartbeat_at` 的唯一写入方是本模块。
2. **防重放游标独立于 `report_seq`**：键 `(node_id, principal, boot_id)`，存
   `last_heartbeat_seq / last_nonce / payload_sha256 / last_receipt`，闭 boot 留 tombstone。
   没有它就无法区分「同序号重放」（该回 200 原回执、且不推进任何时间）与「同序号异体」
   （该 409 `node.report_conflict`）。

锁序按定稿固定为 node → 心跳游标；`received_at` 在取完锁之后用数据库实际时钟
（`clock_timestamp()`，不是事务开始时刻的 `now()`）取，避免长事务把「收到时间」算早，
让过期心跳继续续命。
"""

from __future__ import annotations

from typing import Any

from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.common.errors import BAD_PARAM_MESSAGE, ApiError
from dfc.services.node import heartbeat_wire, identity as identity_service
from dfc.services.node import preflight_store
from dfc.services.node import offline as offline_service

#: 心跳复活时收口 `node.offline` 告警用的实现（与 coordinator 同一条链路）。
_resolve_alerts = offline_service.resolve

#: 心跳只允许把「曾经在线过、且预检没被判 failed」的节点拉回 online。
#: 从未建立在线周期的节点仍由合格报告建立（环境预检门禁在报告链，心跳体不携带它）。
_PROMOTE_SQL = (
    "UPDATE dfc_node SET heartbeat_at = GREATEST(heartbeat_at, %s), "
    "status = CASE WHEN status IN ('pending', 'lost') AND %s AND heartbeat_policy IS NOT NULL "
    "THEN 'online' ELSE status END "
    "WHERE id = %s "
    "RETURNING status"
)
_ADVANCE_SQL = "UPDATE dfc_node SET heartbeat_at = GREATEST(heartbeat_at, %s) WHERE id = %s"
_CURSOR_SELECT = (
    "SELECT * FROM dfc_node_heartbeat_cursor"
    " WHERE node_id = %s AND principal = %s AND boot_id = %s FOR UPDATE"
)
_CURSOR_RESERVE = (
    "INSERT INTO dfc_node_heartbeat_cursor"
    " (node_id, principal, boot_id, last_heartbeat_seq, last_nonce, payload_sha256,"
    " last_received_at, last_receipt)"
    " VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp(), '{}'::jsonb)"
    " ON CONFLICT (node_id, principal, boot_id) DO NOTHING RETURNING 1"
)
_CURSOR_CLOSE_OTHERS = (
    "UPDATE dfc_node_heartbeat_cursor SET closed_at = %s"
    " WHERE node_id = %s AND principal = %s AND boot_id <> %s AND closed_at IS NULL"
)
_CURSOR_UPDATE = (
    "UPDATE dfc_node_heartbeat_cursor SET last_heartbeat_seq = %s, last_nonce = %s,"
    " payload_sha256 = %s, last_received_at = %s, last_receipt = %s"
    " WHERE node_id = %s AND principal = %s AND boot_id = %s"
)
_NODE_LOCK_SQL = "SELECT * FROM dfc_node WHERE id = %s AND deleted_at IS NULL FOR UPDATE"
_CLOCK_SQL = "SELECT clock_timestamp() AS now"


async def accept_heartbeat(
    conn: Any,
    node_id: str,
    identity: dict[str, Any],
    payload: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    """`POST /internal/nodes/{id}/heartbeat`：202 首次接受；200 同序号重放（原回执、不动时间）。"""
    body = heartbeat_wire.normalize_body(payload)
    principal = identity_service._text(identity.get("principal"))
    current_key_id = identity_service._key_id(identity)
    if body.key_id and current_key_id and body.key_id != current_key_id:
        raise ApiError("identity.invalid", "key_id 不是该身份的当前密钥代次")

    node = await identity_service._fetch_one(conn, _NODE_LOCK_SQL, (node_id,))
    if node is None:
        raise ApiError("node.not_found")

    cursor, reserved = await _lock_cursor(conn, node_id, principal, body)
    if not reserved:
        verdict = heartbeat_wire.classify(cursor, body)
        if verdict == heartbeat_wire.REPLAY:
            # 重放：原回执逐字返回，且**不**推进 heartbeat_at、不刷新 last_received_at、
            # 不重复收口告警——「重放延命」正是定稿要堵的口子。
            return 200, identity_service._json_obj(cursor.get("last_receipt"))
        if verdict == heartbeat_wire.CONFLICT:
            raise ApiError("node.report_conflict", "同一心跳序号的内容与已收记录不一致")
        if verdict == heartbeat_wire.OUT_OF_ORDER:
            raise ApiError("node.report_out_of_order", "心跳序号不递增或该 boot 已封闭")

    received_at = await _db_clock(conn)
    skew = abs((received_at - body.sent_at).total_seconds())
    if skew > heartbeat_wire.CLOCK_SKEW_SECONDS:
        # 不写游标、不推进心跳：本事务随异常回滚，客户端换新序号与新的 sent_at 重发。
        raise ApiError(
            "common.bad_param",
            f"{BAD_PARAM_MESSAGE}：心跳发送时间与服务器相差 {skew:.0f} 秒，请校准时钟后重发",
            data={"reason": "clock_skew"},
        )

    promote = await _promotion_allowed(conn, node_id)
    if promote:
        row = await identity_service._fetch_one(conn, _PROMOTE_SQL, (received_at, True, node_id))
    else:
        row = await identity_service._fetch_one(conn, _ADVANCE_SQL, (received_at, node_id))
    status = identity_service._text((row or {}).get("status")) if promote else ""

    receipt = {
        "node_id": node_id,
        "principal_id": principal,
        "boot_id": body.boot_id,
        "heartbeat_seq": body.seq,
        "received_at": timeutil.fmt(received_at),
        "accepted": True,
    }
    await identity_service._execute(
        conn,
        _CURSOR_UPDATE,
        (body.seq, body.nonce, body.digest, received_at, Jsonb(receipt),
         node_id, principal, body.boot_id),
    )
    if status == "online":
        # 与 coordinator 同一条实现：节点状态已是 online 且 heartbeat_at 晚于告警 last_seen_at
        # 才收口；重放/迟到心跳走不到这里，因此不会误清告警。
        await _resolve_alerts(conn, node_id, now=received_at)
    return 202, receipt


async def _lock_cursor(
    conn: Any, node_id: str, principal: str, body: heartbeat_wire.Heartbeat
) -> tuple[dict[str, Any] | None, bool]:
    """锁本 boot 的心跳游标；不存在则先封旧 boot 再占位。返回 `(行, 是否本次新建)`。"""
    cursor = await identity_service._fetch_one(
        conn, _CURSOR_SELECT, (node_id, principal, body.boot_id)
    )
    if cursor is not None:
        return cursor, False
    await identity_service._execute(
        conn, _CURSOR_CLOSE_OTHERS, (timeutil.utcnow(), node_id, principal, body.boot_id)
    )
    inserted = await identity_service._fetch_one(
        conn,
        _CURSOR_RESERVE,
        (node_id, principal, body.boot_id, body.seq, body.nonce, body.digest),
    )
    cursor = await identity_service._fetch_one(
        conn, _CURSOR_SELECT, (node_id, principal, body.boot_id)
    )
    return cursor, inserted is not None


async def _db_clock(conn: Any) -> Any:
    """取锁之后的数据库实际时钟（`clock_timestamp()`，不是语句/事务开始时刻）。"""
    value = await identity_service._fetch_value(conn, _CLOCK_SQL, ())
    return identity_service._as_aware(value) if value is not None else timeutil.utcnow()


async def _promotion_allowed(conn: Any, node_id: str) -> bool:
    """心跳能否把 `pending|lost` 拉回 online：预检没被判 failed 才算合格证据。"""
    verdict = await preflight_store.load(conn, node_id)
    if verdict is None:
        # 老库没有预检表 / 从未预检：沿用报告链的回落口径（不在心跳里新造门禁）。
        return True
    return identity_service._text(verdict.get("status")) != "failed"
