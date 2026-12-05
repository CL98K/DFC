"""自动清理「从未安装成功、从未上报」的节点（内部 helper，DELETE 自动分流调用）。

为什么需要（用户 2026-12-03 的真机现场）：注册节点时平台/架构可以是空的
（`node.create_node` 允许未提供），而登记 `install` 需要平台来决定安装包
（`operations._frozen_artifact` → `bootstrap.plan` 对空平台回 409
`node.platform_unset`）。于是这类节点卡在死锁里：没有平台 → 部署被拒 → 目标机上
从来没有执行器 → 永远不上报平台。它既不是「在线节点」（不能下线），也没有任何
执行事实（没有可卸载的东西）。

产品裁决（2026-12-04）：DELETE 不再让前端选择处理方式，由服务端按节点事实自动分流 ——
「从未安装成功、从未上报、且没有进行中操作」的节点直接清理记录（不连目标、无远端
动作），其余节点登记 `uninstall` 意图由控制面执行。本模块只负责前一种。

清理口径是**不伪造执行事实**：

  * 未结意图（`awaiting_report` / `unknown`，且从未收到执行器事件）标成
    `state='failed'` + `safe_error_code='node.abandoned'`，`blocked_reasons` 写明
    「控制面主动清理，从未派发到目标机」；
  * 节点写 `deleted_at`/`deleted_by`（与逻辑删除同口径：从在册列表、调度与远程维护
    入口消失），`last_error` 留一句可读原因，`status='lost'`、
    `scheduling_disabled=TRUE`，撤销身份、关上报游标；
  * 绝不声称卸载成功：不写 `service_action`、不写 `succeeded`、不连接目标机。

守卫（任一成立就不走直接清理，改回卸载意图或 409）：节点上报过心跳、状态已
`online`/`draining`、存在 `succeeded` 的生命周期操作、存在进行中操作、或任何操作收到过
执行器事件（`last_received_at` 非空，说明目标机上确实有执行器）。
"""

from __future__ import annotations

import logging
import uuid
from typing import Any, Sequence

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import audit as audit_service
from dfc.services.node import node as node_service
from dfc.services.node import operations as operation_service

log = logging.getLogger(__name__)

#: 清理时写进未结意图 `safe_error_code` 的值（页面据此显示「已清理」）。
ABANDON_SAFE_ERROR_CODE = "node.abandoned"

#: 可以被清理动作结掉的意图状态：还没开始执行（等执行器）或结果未知但从未收到事件。
#: `running` 不在此列——正在跑的东西不能凭一次删除宣布结束。
CANCELLABLE_STATES = ("awaiting_report", "unknown")

#: 清理后写进 `dfc_node.last_error` 的可读原因（详情页直接展示）。
ABANDON_NODE_REASON = (
    "已自动清理（从未安装成功、从未上报）：平台没有连接目标机，"
    "也没有卸载或清理任何远端内容"
    f"（错误码 {ABANDON_SAFE_ERROR_CODE}）"
)


async def _fetch_one(conn: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    cursor = await conn.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cursor = await conn.execute(sql, params)
    return list(await cursor.fetchall())


def _actor_ref(actor: Any) -> str | None:
    if isinstance(actor, dict):
        value = actor.get("id") or actor.get("account")
        return None if value is None else str(value)
    return None if actor is None else str(actor)


def _text(value: Any) -> str:
    return "" if value is None else str(value)


async def has_installation_facts(conn: Any, node_id: str, node_row: dict[str, Any]) -> bool:
    """目标机上是否存在「装过/跑过」的证据（任一成立就不能直接清理）。"""
    if node_row.get("heartbeat_at") is not None:
        return True
    if str(node_row.get("status") or "").strip().lower() in ("online", "draining"):
        return True
    succeeded = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation"
        " WHERE node_id = %s AND kind = ANY(%s) AND state = 'succeeded' LIMIT 1",
        (node_id, list(operation_service.OS_KINDS)),
    )
    if succeeded is not None:
        return True
    executed = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation"
        " WHERE node_id = %s AND last_received_at IS NOT NULL LIMIT 1",
        (node_id,),
    )
    return executed is not None


async def has_in_progress_operation(conn: Any, node_id: str) -> bool:
    """是否还有进行中的操作（有就不能直接清理记录）。"""
    row = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation"
        " WHERE node_id = %s AND state = ANY(%s) LIMIT 1",
        (node_id, list(operation_service.ACTIVE_STATES)),
    )
    return row is not None


async def cleanup_unusable_node(
    conn: Any,
    node_id: str,
    *,
    expected_control_revision: Any,
    actor: Any,
    now: Any = None,
) -> dict[str, Any]:
    """直接清理一台从未安装成功的节点（事务内完成，调用方持连接）。

    返回 `{node_id, state:"deleted", cancelled_operations[], deleted_at,
    control_revision}`，对应 DELETE 的 `200`。
    """
    expected = operation_service._baseline_value(expected_control_revision)
    if expected is None:
        raise operation_service._invalid(
            "删除节点要带上节点当前的控制版本号（详情里读到的控制版本号）"
        )
    node_row = await node_service.load_alive_node(conn, node_id, for_update=True)
    operation_service.assert_control_baseline(node_row, expected)
    if await has_installation_facts(conn, node_id, node_row) or await has_in_progress_operation(
        conn, node_id
    ):
        raise ApiError(
            "node.operation_conflict",
            "节点的状态在提交过程中发生了变化，这次删除没有生效；请刷新节点详情后重试",
        )

    finished_at = now or timeutil.utcnow()
    actor_id = _actor_ref(actor)
    intent_id = uuid.uuid4().hex
    # 墓碑必须挂一条删除意图（DDL 约束 `ck_node_tombstone_not_schedulable`），但清理
    # 从未安装过的节点没有可派发的卸载：登记一条同节点的 `uninstall` 终态记录，明确
    # 标成 failed + `node.abandoned`，组件为空、没有任何执行器事件。它只是「这次清理
    # 的依据」，不会被派发，也不代表远端做过任何事。
    await conn.execute(
        "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
        " created_at, finished_at, expected_control_revision, components, host_identity,"
        " service_action, install_dir, safe_error_code, blocked_reasons)"
        " VALUES (%s, %s, 'uninstall', 'failed', %s, 1, %s, %s, %s, %s, %s, 'uninstall', %s,"
        " %s, %s)",
        (
            intent_id,
            node_id,
            actor_id,
            finished_at,
            finished_at,
            expected,
            operation_service.Jsonb([]),
            operation_service.Jsonb({"node_id": node_id, "verified": False}),
            node_row.get("install_dir"),
            ABANDON_SAFE_ERROR_CODE,
            operation_service.Jsonb(
                [
                    {
                        "code": "abandoned",
                        "detail": "控制面主动清理未安装节点，该意图从未派发到目标机",
                    }
                ]
            ),
        ),
    )

    # 与逻辑删除同口径：撤销身份、关上报游标、写墓碑。清理不删远端任何东西，
    # 只是把这台「注册了但从未装上」的节点从在册集合里摘掉，保留全部历史。
    await conn.execute(
        "UPDATE dfc_node_identity SET state = 'revoked', revoked_at = %s,"
        " revision = revision + 1"
        " WHERE node_id = %s AND state = 'active'",
        (finished_at, node_id),
    )
    await conn.execute(
        "UPDATE dfc_node_report_cursor SET closed_at = %s"
        " WHERE node_id = %s AND closed_at IS NULL",
        (finished_at, node_id),
    )
    cursor = await conn.execute(
        "UPDATE dfc_node SET deleted_at = %s, deleted_by = %s, status = 'lost',"
        " scheduling_disabled = TRUE, last_error = %s,"
        " identity_set_revision = identity_set_revision + 1,"
        " control_revision = control_revision + 1, active_drain_operation_id = NULL,"
        " delete_operation_id = %s"
        " WHERE id = %s AND deleted_at IS NULL AND control_revision = %s"
        " RETURNING control_revision",
        (
            finished_at,
            actor_id,
            ABANDON_NODE_REASON,
            intent_id,
            node_id,
            expected,
        ),
    )
    updated = await cursor.fetchone()
    if updated is None:
        raise operation_service._control_conflict(
            "节点控制版本号在提交过程中变化，这次删除没有生效；请刷新节点详情后重试"
        )

    detail = f"{node_id} name={node_row.get('name') or ''} intent={intent_id}"
    await audit_service.record_for(
        db=None,
        user=actor if isinstance(actor, dict) else {"id": None},
        action="自动清理未安装节点",
        target=detail,
        ip="",
        conn=conn,
        target_kind="node",
        target_id=node_id,
        before_revision=int(node_row.get("control_revision") or 0),
        after_revision=int(updated.get("control_revision") or 0),
        change_summary={"reason": "never_installed", "intent_operation_id": intent_id},
    )
    log.info(
        "节点 %s 按未安装自动清理：清理意图 %s（failed/%s），墓碑 %s",
        node_id,
        intent_id,
        ABANDON_SAFE_ERROR_CODE,
        finished_at,
    )
    return {
        "node_id": node_id,
        "state": "deleted",
        "cancelled_operations": [],
        "deleted_at": timeutil.fmt(finished_at),
        "control_revision": int(updated.get("control_revision") or 0),
    }
