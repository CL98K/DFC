"""放弃「从未安装成功」的节点（task-47）。

为什么需要这个动作（用户 2026-12-03 的真机现场）：

    注册节点时平台/架构可以是空的（`node.create_node` 允许未提供，页面文案也写
    「不确定可留空，节点自报后补上」），而登记 `install` 需要平台来决定安装包
    （`operations._frozen_artifact` → `bootstrap.plan` 对空平台回 409
    `node.platform_unset`）。于是这类节点卡在死锁里：没有平台 → 部署被拒 → 目标机上
    从来没有执行器 → 永远不上报平台。它既不是「在线节点」（不能下线），也没有任何
    执行事实（没有可卸载的东西），已有的 DELETE 路径要求卸载意图真的跑成功
    （`node._delete_intent_blockers`），于是一条 stuck 的 `awaiting_report` 卸载意图
    会把节点永久钉在列表里。

设计缺口（见 `docs/impl/文档与实现差异.md` 对应小节）：`dfc_node_operation.state` 的
闭集是 `awaiting_report|running|succeeded|failed|unknown`，没有 `cancelled`；
`ck_node_operation_service_action` 也只允许 `stop`/`uninstall`。所以「放弃」不能落成
一个独立的操作终态或 `service_action`，本模块的口径是**不伪造执行事实**：

  * 未结意图标成 `state='failed'` + `safe_error_code='node.abandoned'` +
    `finished_at=放弃时刻`，`blocked_reasons` 写明「控制面主动放弃，从未派发到目标机」；
  * 节点写 `deleted_at`/`deleted_by`（与逻辑删除同口径：从在册列表、调度与远程维护
    入口消失），`last_error` 留一句可读原因（详情抽屉直接展示），`status='lost'`、
    `scheduling_disabled=TRUE`；
  * 绝不声称卸载成功：不写 `service_action`、不写 `succeeded`、不连接目标机。

守卫（任一成立就拒绝，错误码 `node.abandon_rejected`）：节点上报过心跳、状态已
`online`/`draining`、存在 `succeeded` 的生命周期操作、存在 `running` 的操作、或任何
操作收到过执行器事件（`last_received_at` 非空，说明目标机上确实有执行器）。
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import audit as audit_service
from dfc.services.node import node as node_service
from dfc.services.node import operations as operation_service

log = logging.getLogger(__name__)

#: 放弃时写进未结意图 `safe_error_code` 的值（页面据此显示「已放弃」）。
ABANDON_SAFE_ERROR_CODE = "node.abandoned"

#: 可以被放弃动作结掉的意图状态：还没开始执行（等执行器）或结果未知但从未收到事件。
#: `running` 不在此列——正在跑的东西不能凭一次点击宣布结束。
CANCELLABLE_STATES = ("awaiting_report", "unknown")

#: 放弃后写进 `dfc_node.last_error` 的可读原因（详情页直接展示）。
#: 末尾带上错误码：详情抽屉只渲染这段文本，用户要能一眼对上契约里的码。
ABANDON_NODE_REASON = (
    "已放弃（未安装，未产生执行事实）：该节点从未完成安装、从未上报心跳，"
    "由管理员解除死锁；控制面没有连接目标机，也没有卸载或清理任何远端内容"
    f"（错误码 {ABANDON_SAFE_ERROR_CODE}）"
)

#: 拒绝原因 → 给用户的中文说明。`reason` 同时进 `data.reason`，供前端分流。
_REJECTIONS = {
    "reported": (
        "这台节点已经上报过心跳，不是「从未安装」的节点；"
        "请按正常下线流程处理（先停服务或卸载，再删除）"
    ),
    "online": (
        "这台节点还在线（或正在排空），不能按未安装节点放弃；"
        "请先按正常下线流程停服务/卸载"
    ),
    "installed": (
        "这台节点已经安装成功过，放弃会掩盖真实的远端状态；"
        "请按正常下线流程卸载后再删除"
    ),
    "running": (
        "这台节点上还有正在执行的维护操作，等它结束后再放弃"
    ),
    "executed": (
        "这台节点上的操作已经收到执行器回报，说明目标机上真的有执行器；"
        "请按正常下线流程处理"
    ),
}


async def _fetch_one(conn: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    cursor = await conn.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cursor = await conn.execute(sql, params)
    return list(await cursor.fetchall())


def _reject(reason: str) -> ApiError:
    return ApiError(
        "node.abandon_rejected",
        _REJECTIONS.get(reason, "这台节点不能按未安装节点放弃"),
        data={"reason": reason},
    )


def _actor_ref(actor: Any) -> str | None:
    if isinstance(actor, dict):
        value = actor.get("id") or actor.get("account")
        return None if value is None else str(value)
    return None if actor is None else str(actor)


async def _assert_never_installed(conn: Any, node_id: str, node_row: dict[str, Any]) -> None:
    """放弃前置守卫：只有「从未安装成功、从未上报」的节点能走这条路。"""
    if node_row.get("heartbeat_at") is not None:
        raise _reject("reported")
    if str(node_row.get("status") or "").strip().lower() in ("online", "draining"):
        raise _reject("online")
    succeeded = await _fetch_one(
        conn,
        "SELECT id, kind FROM dfc_node_operation"
        " WHERE node_id = %s AND kind = ANY(%s) AND state = 'succeeded' LIMIT 1",
        (node_id, list(operation_service.OS_KINDS)),
    )
    if succeeded is not None:
        raise _reject("installed")
    running = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation WHERE node_id = %s AND state = 'running' LIMIT 1",
        (node_id,),
    )
    if running is not None:
        raise _reject("running")
    executed = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation"
        " WHERE node_id = %s AND last_received_at IS NOT NULL LIMIT 1",
        (node_id,),
    )
    if executed is not None:
        raise _reject("executed")


async def abandon_node(
    conn: Any,
    node_id: str,
    *,
    expected_control_revision: Any,
    actor: Any,
    now: Any = None,
) -> dict[str, Any]:
    """放弃一台从未安装成功的节点（事务内完成，调用方持连接）。

    返回 `{node_id, state:"abandoned", cancelled_operations[], deleted_at,
    control_revision}`。调用方必须是 super（路由层已经断言）。
    """
    expected = operation_service._baseline_value(expected_control_revision)
    if expected is None:
        raise operation_service._invalid(
            "放弃节点要带上节点当前的控制版本号（详情里读到的控制版本号）"
        )
    node_row = await node_service.load_alive_node(conn, node_id, for_update=True)
    operation_service.assert_control_baseline(node_row, expected)
    await _assert_never_installed(conn, node_id, node_row)

    finished_at = now or timeutil.utcnow()
    cancelled = await _fetch_all(
        conn,
        "UPDATE dfc_node_operation SET state = 'failed', finished_at = %s,"
        " safe_error_code = %s, blocked_reasons = %s, revision = revision + 1"
        " WHERE node_id = %s AND state = ANY(%s)"
        " RETURNING id, kind",
        (
            finished_at,
            ABANDON_SAFE_ERROR_CODE,
            operation_service.Jsonb(
                [
                    {
                        "code": "abandoned",
                        "detail": "控制面主动放弃未安装节点，该意图从未派发到目标机",
                    }
                ]
            ),
            node_id,
            list(CANCELLABLE_STATES),
        ),
    )

    # 与逻辑删除同口径：撤销身份、关上报游标、写墓碑。放弃不删远端任何东西，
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
        " control_revision = control_revision + 1, active_drain_operation_id = NULL"
        " WHERE id = %s AND deleted_at IS NULL AND control_revision = %s"
        " RETURNING control_revision",
        (finished_at, _actor_ref(actor), ABANDON_NODE_REASON, node_id, expected),
    )
    updated = await cursor.fetchone()
    if updated is None:
        raise operation_service._control_conflict(
            "节点控制版本号在提交过程中变化，本次放弃没有生效；请刷新节点详情后重试"
        )

    detail = (
        f"{node_id} name={node_row.get('name') or ''}"
        f" cancelled={','.join(str(_text(row.get('id'))) for row in cancelled) or '-'}"
    )
    await audit_service.record_for(
        db=None,
        user=actor if isinstance(actor, dict) else {"id": None},
        action="放弃节点",
        target=detail,
        ip="",
        conn=conn,
        target_kind="node",
        target_id=node_id,
        before_revision=int(node_row.get("control_revision") or 0),
        after_revision=int(updated.get("control_revision") or 0),
        change_summary={"reason": "never_installed", "cancelled_operations": len(cancelled)},
    )
    log.info(
        "节点 %s 按未安装放弃：撤销意图 %s 条，墓碑 %s",
        node_id,
        len(cancelled),
        finished_at,
    )
    return {
        "node_id": node_id,
        "state": "abandoned",
        "cancelled_operations": [
            {"operation_id": _text(row.get("id")), "kind": _text(row.get("kind"))}
            for row in cancelled
        ],
        "deleted_at": timeutil.fmt(finished_at),
        "control_revision": int(updated.get("control_revision") or 0),
    }


def _text(value: Any) -> str:
    return "" if value is None else str(value)
