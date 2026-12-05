"""自然节点失联的 `node.offline` 条件事件（platform / `state_domain=node_health`）。

设计口径见 `docs/impl/文档与实现差异.md` §94-96 与 `docs/design/接口契约.md:1809`：

* 事件域固定为「节点健康」（`state_domain=node_health`），`scope='platform'`，
  `operation_id=null`，`data` 至少含 `node_id` 与 `state=lost|online`；
* 同一 `(node_id, type)` 只能有一条 `active`：同一持续失联段只落一条，后续扫描只续
  `last_seen_at`/`revision`，不新开故障；
* 恢复只由「可信且足够新的心跳」触发：ACK、维护成功、迟到旧心跳、逻辑删除都不得把
  告警写成 `online`；逻辑删除用 `monitoring_ended` 收口并保留 `lost`；
* 恢复后再次失联属于新一段故障，新开一条记录（旧记录保持 `resolved`）。

本模块只写 `dfc_alert`，不改 `dfc_node`：节点状态由 `coordinator.sweep` 与
`identity._advance_node_sample` 各自负责（架构设计 :1487-1494）。
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any, Sequence

from dfc.common import ids
from dfc.services.system import alerts as alert_service

log = logging.getLogger("dfc.node.offline")

#: 告警身份：与协调器既有的 `node.offline` 完全一致，保证告警中心/接口口径不变。
ALERT_TYPE = "node.offline"
ALERT_SCOPE = "platform"
ALERT_LEVEL = "warning"

#: `data.state_domain` 的取值（契约 §告警事件）。
STATE_DOMAIN = "node_health"
STATE_LOST = "lost"
STATE_ONLINE = "online"

#: 恢复原因封闭取值：合格心跳恢复 vs 逻辑删除终止监控。
RESOLUTION_HEARTBEAT_RECOVERED = alert_service.RESOLUTION_HEARTBEAT_RECOVERED
RESOLUTION_MONITORING_ENDED = alert_service.RESOLUTION_MONITORING_ENDED
#: 兼容旧名字：协调器历史上把它叫 `ALERT_RESOLUTION_REASON`。
ALERT_RESOLUTION_REASON = RESOLUTION_HEARTBEAT_RECOVERED

#: 库里此刻处于「心跳回来了」的状态；`draining` 是授权下线，不算恢复。
RECOVERED_STATUSES = ("online", "pending")


# --------------------------------------------------------------------------- #
# 适配层：`Database`（逐语句自带事务）与 `psycopg` 连接（调用方开事务）都支持
# --------------------------------------------------------------------------- #
def _is_database(target: Any) -> bool:
    return callable(getattr(target, "fetch_all", None))


async def _fetch_all(
    target: Any, sql: str, params: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    if _is_database(target):
        return [dict(row) for row in await target.fetch_all(sql, params)]
    cursor = await target.execute(sql, params)
    return [dict(row) for row in await cursor.fetchall()]


async def _fetch_one(
    target: Any, sql: str, params: Sequence[Any] = ()
) -> dict[str, Any] | None:
    rows = await _fetch_all(target, sql, params)
    return rows[0] if rows else None


async def _execute(target: Any, sql: str, params: Sequence[Any] = ()) -> int:
    if _is_database(target):
        return int(await target.execute(sql, params) or 0)
    cursor = await target.execute(sql, params)
    return int(cursor.rowcount or 0)


# --------------------------------------------------------------------------- #
# 证据与 SQL
# --------------------------------------------------------------------------- #
def build_evidence(
    node_id: str,
    *,
    state: str,
    timeout_seconds: int | None = None,
    last_heartbeat_at: str | None = None,
) -> dict[str, Any]:
    """`data` 里只放脱敏事实：节点、状态、阈值、最后心跳时刻。"""
    evidence: dict[str, Any] = {"node_id": node_id, "state": state}
    if timeout_seconds is not None:
        evidence["timeout_seconds"] = timeout_seconds
    if last_heartbeat_at is not None:
        evidence["last_heartbeat_at"] = last_heartbeat_at
    return evidence


_INSERT_ALERT_SQL = (
    "INSERT INTO dfc_alert ("
    "  id, level, type, title, target, ts, status, scope, node_id, safe_message,"
    "  evidence_json, condition_state, last_seen_at"
    ") VALUES (%s, %s, %s, %s, %s, %s, 'open', %s, %s, %s, %s::jsonb, 'active', %s)"
)

_RENEW_ALERT_SQL = (
    "UPDATE dfc_alert SET"
    "  last_seen_at = %s,"
    "  revision = revision + 1,"
    "  title = %s,"
    "  safe_message = %s,"
    "  evidence_json = %s::jsonb"
    " WHERE id = %s"
)

_ACTIVE_ALERT_SQL = (
    "SELECT id FROM dfc_alert"
    " WHERE type = %s AND target = %s AND lower(condition_state) = 'active'"
    " ORDER BY ts DESC, id DESC LIMIT 1"
)

_CLOSE_ALERT_SQL = (
    "UPDATE dfc_alert AS a SET"
    "  condition_state = 'resolved',"
    "  resolved_at = %s,"
    "  resolution_reason = %s,"
    "  revision = a.revision + 1,"
    "  evidence_json = jsonb_set("
    "    COALESCE(a.evidence_json, '{}'::jsonb), '{state}', %s::jsonb)"
    " WHERE a.type = %s AND a.target = %s AND lower(a.condition_state) = 'active'"
)

#: 逻辑删除后收口该节点仍 active 的组件平台健康段（与库侧
#: `dfc_component_monitor_end` 同语义：只改条件态，不改确认态，不伪造恢复）。
_CLOSE_COMPONENT_ALERTS_SQL = (
    "UPDATE dfc_alert SET"
    "  condition_state = 'resolved',"
    "  resolved_at = %s,"
    "  resolution_reason = %s,"
    "  revision = revision + 1,"
    "  last_seen_at = %s"
    " WHERE state_domain = 'platform_health' AND scope = 'platform'"
    "   AND target_kind = 'node_component' AND target_id LIKE %s"
    "   AND condition_state = 'active'"
)

#: 组件监测状态回到「待观测」，避免节点删除后游标/证据继续对该目标写段。
_RESET_COMPONENT_STATE_SQL = (
    "UPDATE dfc_component_monitor_state SET"
    "  observed_state = 'pending',"
    "  positive_streak = 0,"
    "  last_evidence_at = %s,"
    "  updated_at = now()"
    " WHERE target_kind = 'node_component' AND target_id LIKE %s"
)


# --------------------------------------------------------------------------- #
# 写入：一次持续失联只一条 active
# --------------------------------------------------------------------------- #
async def raise_lost(
    target: Any,
    rows: Sequence[dict[str, Any]],
    *,
    now: datetime,
    reason: str,
) -> tuple[str, ...]:
    """给本轮**真正跃迁**成 `lost` 的节点写/续一条 `node.offline` 告警。

    `rows` 是 `sweep` 的 `RETURNING n.id, n.name, j.timeout_s, j.last_seen`。
    每个节点单独一个事务并先锁节点行：并发的两轮扫描在同一 `(node_id,type)` 上
    串行化，第二个事务能看到第一个已提交的 `active`，因此不会写出第二条。
    """
    alerted: list[str] = []
    for row in rows:
        node_id = str(row.get("id") or "").strip()
        if not node_id:
            continue
        if _is_database(target):
            async with target.transaction() as conn:
                changed = await _raise_one(conn, row, now=now, reason=reason)
        else:
            changed = await _raise_one(target, row, now=now, reason=reason)
        if changed:
            alerted.append(node_id)
    return tuple(sorted(alerted))


async def _raise_one(
    conn: Any, row: dict[str, Any], *, now: datetime, reason: str
) -> bool:
    node_id = str(row.get("id") or "").strip()
    node = await _fetch_one(
        conn,
        "SELECT id, deleted_at FROM dfc_node WHERE id = %s FOR UPDATE",
        (node_id,),
    )
    if node is None or node.get("deleted_at") is not None:
        # 节点已被逻辑删除：不再新开故障；删除路径自己用 monitoring_ended 收口。
        return False
    name = str(row.get("name") or "").strip() or node_id
    title = f"节点失联：{name}"
    evidence = json.dumps(
        build_evidence(
            node_id,
            state=STATE_LOST,
            timeout_seconds=_int_or_none(row.get("timeout_s")),
            last_heartbeat_at=_text_or_none(row.get("last_seen")),
        ),
        ensure_ascii=False,
    )
    active = await _fetch_one(conn, _ACTIVE_ALERT_SQL, (ALERT_TYPE, node_id))
    if active is not None:
        await _execute(
            conn,
            _RENEW_ALERT_SQL,
            (now, title, reason, evidence, active["id"]),
        )
        return True
    await _execute(
        conn,
        _INSERT_ALERT_SQL,
        (
            ids.new_id("alert"),
            ALERT_LEVEL,
            ALERT_TYPE,
            title,
            node_id,
            now,
            ALERT_SCOPE,
            node_id,
            reason,
            evidence,
            now,
        ),
    )
    return True


# --------------------------------------------------------------------------- #
# 收口：只认「可信且足够新」的心跳
# --------------------------------------------------------------------------- #
async def resolve(
    target: Any,
    node_id: str,
    *,
    now: datetime,
    reason: str = RESOLUTION_HEARTBEAT_RECOVERED,
) -> tuple[str, ...]:
    """心跳确认回来之后收口该节点仍 `active` 的失联告警。

    三道闸门，缺一不可：

    1. 库里节点状态必须是 `online`/`pending`（幂等重放、迟到旧心跳、维护操作都不会
       把 `lost` 拉回在线，因此到不了这里）；
    2. `heartbeat_at`（无则 `registered_at`）必须 **晚于** 告警的 `last_seen_at`：
       反过来说明这次「心跳」比失联判定还旧，是迟到补报，不得恢复；
    3. 节点未被逻辑删除；删除路径走 `terminate_deleted`（`monitoring_ended`）。
    """
    if _is_database(target):
        async with target.transaction() as conn:
            return await _resolve_one(conn, node_id, now=now, reason=reason)
    return await _resolve_one(target, node_id, now=now, reason=reason)


async def _resolve_one(
    conn: Any, node_id: str, *, now: datetime, reason: str
) -> tuple[str, ...]:
    node = await _fetch_one(
        conn,
        "SELECT id, status, deleted_at,"
        " COALESCE(heartbeat_at, registered_at) AS last_seen"
        "  FROM dfc_node WHERE id = %s FOR UPDATE",
        (node_id,),
    )
    if node is None:
        return ()
    if node.get("deleted_at") is not None:
        return await terminate_deleted(conn, node_id, now=now)
    if str(node.get("status") or "") not in RECOVERED_STATUSES:
        return ()
    rows = await _fetch_all(
        conn,
        _CLOSE_ALERT_SQL
        + " AND COALESCE(a.last_seen_at, a.ts) < %s RETURNING a.id",
        (now, reason, json.dumps(STATE_ONLINE), ALERT_TYPE, node_id, node.get("last_seen")),
    )
    return tuple(sorted(str(row["id"]) for row in rows))


async def terminate_deleted(
    conn: Any, node_id: str, *, now: datetime | None = None
) -> tuple[str, ...]:
    """逻辑删除终止监控：收口为 `monitoring_ended`，证据保持 `lost`、绝不写 `online`。

    设计口径（`接口契约.md:1959`「结束监测以 monitoring_ended 关闭，不伪造恢复」）：
    节点逻辑删除后，该节点仍 active 的 **node.offline** 与 **node_component 平台健康**
    段都要按 `monitoring_ended` 收口，否则组件段会永远挂在告警中心（组件监测只按
    「已登记预期目标」有界遍历，节点删除后不会再有新证据来收口）。组件段的收口与
    库侧 `dfc_component_monitor_end` 同语义，只改 `condition_state`，不改 `status`。
    """
    now = now or datetime.now(tz=None)
    rows = await _fetch_all(
        conn,
        _CLOSE_ALERT_SQL + " RETURNING a.id",
        (now, RESOLUTION_MONITORING_ENDED, json.dumps(STATE_LOST), ALERT_TYPE, node_id),
    )
    component_prefix = f"node_component.{node_id}.%"
    closed_components = await _execute(
        conn,
        _CLOSE_COMPONENT_ALERTS_SQL,
        (now, RESOLUTION_MONITORING_ENDED, now, component_prefix),
    )
    if closed_components:
        await _execute(conn, _RESET_COMPONENT_STATE_SQL, (now, component_prefix))
        log.info(
            "节点 %s 删除终止组件监测，收口组件告警 %s 条", node_id, closed_components
        )
    return tuple(sorted(str(row["id"]) for row in rows))


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _text_or_none(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None
