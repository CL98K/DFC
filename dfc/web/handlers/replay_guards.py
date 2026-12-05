"""幂等重放的可见性复核（差异 D-155）。

`dfc.services.idempotency.run` 命中「已完成且未过期」分支时不再执行 `action`，
只把首放响应原样写回。若目标对象随后被删除、或被移出当前用户可见的空间，同键
重放仍会回 200 + 旧结果——既把已经不可见的对象回给了客户端，也绕过了「不存在与
无权同一响应」的不泄露约定（§9.9.1 把 403 本身视为存在性泄露）。`replay_guard`
就是这条分支上的复核点：**只有重放会调用**，对象不再存在/不可见就抛与「对象
不存在」同形的 404，文案不暗示它曾经存在。幂等行保持 completed，客户端带上新键
重试才重跑 `action`。

本模块只做一件事：把各端点 GET 路径已有的可见性入口包成无参协程。三条取舍：

1. 守卫复用服务层公开 loader（`scope.visible_workspace_row`、
   `dictionary.get_resource`、`execution.load_execution`…），不另写权限判断。
   服务层没有公开单行读取的三类（账号、目录、算子）在这里用一条只读 SELECT
   补齐：`accounts._fetch_user` / `space._folder_row` 是私有函数，跨模块调用不可取；
   `operator.get_operator` 对非 super 只返回已发布版本（`dfc/services/operator/
   operator.py:553-555`），会把 draft 误判成不存在；`scope.assert_member_of_asset`
   不检查 `deleted_at`，抓不到软删。
2. **删除类端点不接守卫**：DELETE 的首放响应本来就是「已删除」回执，重放时对象
   必须不存在，接了守卫会把合法重放变成 404。
3. 对象主键由服务端在首放时才生成的新建端点（`POST /users`、`POST /resources`、
   `POST /workspaces`、`POST /operators`）在重放前拿不到 id，保持 `None`。

守卫在 `idempotency.run` 里于事务**外**执行（`dfc/services/idempotency.py:427-430`），
所以这里用普通读句柄 `self.db`，不加锁、不参与首放的事务。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any

from dfc.common.errors import ApiError
from dfc.services.delivery import delivery as delivery_service
from dfc.services.exec import execution as execution_service
from dfc.services.flow import flow as flow_service
from dfc.services.meta import datasource as datasource_service
from dfc.services.meta import file_input as file_input_service
from dfc.services.model import model as model_service
from dfc.services.node import node as node_service
from dfc.services.node import operations as node_operations_service
from dfc.services.publication import gate
from dfc.services.resource import dictionary
from dfc.services.system import alerts as alerts_service
from dfc.services.workspace import scope

#: `idempotency.run(replay_guard=...)` 的形状：无参、无返回、失败就抛 `ApiError`。
ReplayGuard = Callable[[], Awaitable[None]]

__all__ = [
    "ReplayGuard",
    "account_present",
    "alert_visible",
    "datasource_visible",
    "delivery_visible",
    "draft_row_visible",
    "execution_visible",
    "file_input_visible",
    "flow_visible",
    "model_version_visible",
    "model_visible",
    "node_alive",
    "node_operation_visible",
    "operator_present",
    "publication_operation_visible",
    "resource_visible",
    "workspace_visible",
]


def _wrap(check: Callable[[], Awaitable[Any]]) -> ReplayGuard:
    """把「会返回值」的 loader 收成 `ReplayGuard`（显式丢弃返回值）。"""

    async def guard() -> None:
        await check()

    return guard


async def _row(db: Any, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    """只读取一行；与 `scope.row` 同一套句柄约定（`Database` 或事务连接都行）。"""
    return await scope.row(db, sql, params)


# --------------------------------------------------------------------------- #
# 平台对象（无空间归属，只有存在性）
# --------------------------------------------------------------------------- #
def account_present(db: Any, user_id: Any) -> ReplayGuard:
    """账号仍在（`POST /users/{id}/reset`、离场移交的重放复核）。"""

    async def check() -> None:
        found = await _row(
            db, "SELECT id FROM dfc_user WHERE id = %s", (str(user_id or ""),)
        )
        if found is None:
            raise ApiError("user.not_found", "账号不存在")

    return _wrap(check)


def alert_visible(db: Any, user: dict[str, Any] | None, alert_id: Any) -> ReplayGuard:
    """告警仍存在且当前账号可见（`alerts.detail` 已把无权与不存在并成 404）。"""
    return _wrap(partial(alerts_service.detail, db, user=user, alert_id=str(alert_id)))


def node_alive(db: Any, node_id: Any) -> ReplayGuard:
    """节点未下线、未删除；已删与不存在同一响应。"""
    return _wrap(partial(node_service.load_alive_node, db, str(node_id)))


def node_operation_visible(
    db: Any, user: dict[str, Any] | None, node_id: Any, operation_id: Any
) -> ReplayGuard:
    """节点操作仍在（含运维读权限判定）。"""
    return _wrap(
        partial(
            node_operations_service.get_operation,
            db,
            user,
            str(node_id),
            str(operation_id),
        )
    )


def operator_present(db: Any, user: dict[str, Any] | None, op: Any) -> ReplayGuard:
    """算子未删除且其所属空间对当前账号可见。

    不用 `operator_service.get_operator`：非 super 只看得见已发布版本，draft 会被
    误判成不存在（`dfc/services/operator/operator.py:553-555`）；也不用
    `scope.assert_member_of_asset`：它不查 `deleted_at`，软删的算子会漏过。
    """

    async def check() -> None:
        head = await _row(
            db,
            "SELECT op, workspace_id, deleted_at FROM dfc_operator WHERE op = %s",
            (str(op or ""),),
        )
        if head is None or head.get("deleted_at") is not None:
            raise ApiError("operator.not_found", f"算子不存在：{op}")
        await scope.assert_member(db, user, str(head["workspace_id"]))

    return _wrap(check)


# --------------------------------------------------------------------------- #
# 业务空间 / 目录
# --------------------------------------------------------------------------- #
def workspace_visible(
    db: Any, user: dict[str, Any] | None, workspace_id: Any
) -> ReplayGuard:
    """空间仍存在且是当前账号的可见空间（不存在与无权同为 404）。"""
    return _wrap(partial(scope.visible_workspace_row, db, user, str(workspace_id)))


# --------------------------------------------------------------------------- #
# 资产（可见性口径与各自 GET 端点一致）
# --------------------------------------------------------------------------- #
def resource_visible(
    db: Any, user: dict[str, Any] | None, resource_id: Any
) -> ReplayGuard:
    """资源仍存在且当前账号可见。"""
    return _wrap(partial(dictionary.get_resource, db, user, str(resource_id)))


def draft_row_visible(
    db: Any, user: dict[str, Any] | None, resource_id: Any, row_id: Any
) -> ReplayGuard:
    """草稿行仍在该资源的草稿里（先复核资源本身）。"""

    async def check() -> None:
        await dictionary.get_resource(db, user, str(resource_id))
        found = await _row(
            db,
            "SELECT row_id FROM dfc_resource_draft_row"
            " WHERE resource_id = %s AND row_id = %s",
            (str(resource_id), str(row_id)),
        )
        if found is None:
            raise ApiError("dictionary.row_not_found", "草稿里没有这一行")

    return _wrap(check)


def datasource_visible(
    db: Any, user: dict[str, Any] | None, ds_id: Any
) -> ReplayGuard:
    """数据源仍存在且在当前账号可见的空间里。"""
    return _wrap(partial(datasource_service.visible_row, db, user, str(ds_id)))


def file_input_visible(db: Any, ds_id: Any, input_id: Any) -> ReplayGuard:
    """文件输入仍属于该数据源（`file_input.get` 同时复核数据源）。"""
    return _wrap(
        partial(
            file_input_service.get, db, ds_id=str(ds_id), input_id=str(input_id)
        )
    )


def model_visible(db: Any, user: dict[str, Any] | None, model_id: Any) -> ReplayGuard:
    """模型仍存在且当前账号可见。"""
    return _wrap(partial(model_service.get_model, db, user, str(model_id)))


def model_version_visible(
    db: Any, user: dict[str, Any] | None, model_id: Any, version: Any
) -> ReplayGuard:
    """模型版本仍在（发布/回滚类端点返回的对象就是这个版本）。"""
    return _wrap(
        partial(
            gate.get_model_version, db, user, str(model_id), str(version)
        )
    )


def flow_visible(db: Any, user: dict[str, Any] | None, flow_id: Any) -> ReplayGuard:
    """流程仍存在且当前账号可见。"""
    return _wrap(partial(flow_service.get_flow, db, str(flow_id), user))


# --------------------------------------------------------------------------- #
# 执行 / 交付 / 发布操作
# --------------------------------------------------------------------------- #
def execution_visible(
    db: Any, user: dict[str, Any] | None, execution_id: Any
) -> ReplayGuard:
    """执行仍存在且在该执行的**冻结空间**内可见（不可见与不存在同为 404）。"""
    return _wrap(
        partial(execution_service.load_execution, db, user, str(execution_id))
    )


def delivery_visible(
    db: Any, user: dict[str, Any] | None, execution_id: Any, delivery_id: Any
) -> ReplayGuard:
    """交付仍挂在这次执行下（`get_delivery` 同时复核执行可见）。"""
    return _wrap(
        partial(
            delivery_service.get_delivery,
            db,
            user,
            str(execution_id),
            str(delivery_id),
        )
    )


def publication_operation_visible(
    db: Any, user: dict[str, Any] | None, operation_id: Any
) -> ReplayGuard:
    """发布操作仍在且其空间/资产对当前账号可读。"""
    return _wrap(
        partial(gate.get_operation, db, user, str(operation_id))
    )
