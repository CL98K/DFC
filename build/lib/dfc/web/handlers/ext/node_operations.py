"""节点维护操作与进度事件（契约 §9.13.1 五条端点）。

**为什么单独一个模块。** §9.13.1 是「本机安装器上报、平台只记账」的子协议，与
`node_ops.py`（进程/日志/配额这些平台侧运维动作）不是同一件事：前者写两张新表
（`dfc_node_operation` / `dfc_node_operation_event`）且必须幂等，后者只读节点或改配额。
按 `ext/__init__.py` 的约定，新领域放进本目录的新子模块即可被发现，**不需要改
`ext/__init__.py`**（该文件只是自动汇总 `ROUTES`）。

**权限声明（逐方法，缺声明一律拒绝）。**
- 写入（POST operations / POST events）：`("node","node.operate","maintenance")`
  —— §9.9.1 把 `node.operate` 定为平台安全动作（服务端锁定仅 super）；服务层
  `scope.assert_super` 再叠一次，两条都在才放行。
- 读（列表 / 详情 / 事件）：`("node","node.read","read")` —— 契约「查询仅 O
  （super/auditor）」。声明只说「这是一次节点读」；角色集合由 handler / 服务层复核。

**信封与错误码。** 一律 `write_json`；错误用 `ApiError` + 已登记的错误码
（`node.operation_conflict` 409 / `node.control_conflict` 409 / `node.operation_not_found`
404 / `node.operation_invalid` 400 / `node.not_found` 404）。不自定义 message 细节
（日志、SQL、路径不进响应）。

**状态码不在这里发明。** POST 的成功码由服务层给定（契约 §9.13.1 成功列：`install` 201；
`stop` / `uninstall` / `drain` 202；`resume` 200 —— 唯一出处是
`operations.CREATED_STATUS`），本类把 `idempotency.run` 的结果 `status` 原样透传；handler 只做
鉴权、幂等与信封，不判断控制语义。

**不派发、不推断。** 本模块只登记与审计：不触发任何命令执行、不改节点心跳/采样、
不动任务 lease；没有报告就保持 `awaiting_report`，不替安装器猜失败或成功。控制操作
（drain/resume）同理：只持久化「禁用/恢复 intent」，**不派发 OS 命令**，也不把
「intent 已持久」说成「OS 已停止」。
"""

from __future__ import annotations

import logging
from typing import Any

from dfc.common.errors import ApiError
from dfc.common.ids import new_trace_id
from dfc.services import idempotency
from dfc.services.auth import audit as audit_service
from dfc.services.auth import session as sessions
from dfc.services.node import executor
from dfc.services.node import identity as identity_service
from dfc.services.node import operations as operation_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

log = logging.getLogger(__name__)

#: 与 dfc/web/routes.py 的 API_PREFIX 一致；本地定义避免循环导入。
API_PREFIX = r"/api/v1"

#: 「受理前就被拒」的 install 错误码（task-47）：节点侧前置不满足，不是请求字段非法。
#: 这些拒绝不会留下任何 `dfc_node_operation` 行，用户隔天再看就什么都找不到，
#: 所以在 handler 层补一次节点行 + 审计留痕，见 `_record_install_refusal`。
_VISIBLE_REFUSALS = ("node.platform_unset", "node.platform_unsupported")


async def _record_install_refusal(
    db: Any,
    *,
    user: dict[str, Any],
    node_id: str,
    payload: dict[str, Any],
    exc: ApiError,
    ip: str | None,
) -> None:
    """把「部署在受理前被拒」写进 `dfc_node.last_error` 与审计（task-47）。

    为什么不在 `action` 里写：`idempotency.run` 在 `action` 抛错时回滚整个事务，
    写在里面的东西一定丢。为什么另开事务而不是加 schema：`dfc_node_operation` 的
    CHECK 要求 install 行必须带制品/摘要/控制基线，被拒时根本没有制品可冻结，
    硬写一行就是伪造执行意图。所以留痕只落在节点行（详情页直接显示 `last_error`）
    与审计，两类失败因此可以区分：这里的 code 是「从未安装（前置不满足）」，
    执行器回报的 `safe_error_code` 才是「安装失败」。
    """
    if str(payload.get("kind") or "").strip().lower() != "install":
        return
    message = str(exc.message or "").strip() or str(exc.err)
    try:
        async with db.transaction() as conn:
            cursor = await conn.execute(
                "UPDATE dfc_node SET last_error = %s"
                " WHERE id = %s AND deleted_at IS NULL"
                " RETURNING control_revision",
                (f"{message}（错误码 {exc.err}；本次部署未登记）", node_id),
            )
            row = await cursor.fetchone()
            if row is None:
                return
            await audit_service.record_for(
                db=None,
                user=user,
                action="受理节点部署被拒",
                target=f"{node_id} kind=install code={exc.err}",
                result=audit_service.RESULT_ERROR,
                ip=ip or "",
                conn=conn,
                target_kind="node",
                target_id=node_id,
                after_revision=row.get("control_revision"),
                change_summary={
                    "kind": "install",
                    "safe_error_code": exc.err,
                    "install_registered": False,
                },
            )
    except Exception:  # 留痕失败不能盖住原始 409，也不能让请求变成 500
        log.warning(
            "记录 install 受理拒绝失败 node=%s code=%s", node_id, exc.err, exc_info=True
        )

#: 受理维护操作是锁定动作（§9.9.1 `node.operate`，仅 super）；`S` 仍由服务层断言
NODE_WRITE_PERM = ("node", "")
#: 整节点运维读（§9.9.1 `node.read`）
NODE_READ_PERM = ("node", "")
class NodeOperationListHandler(ApiHandler):
    """`/api/v1/nodes/{id}/operations`。

    - `POST`：登记一条维护操作（`install` 201、`stop` / `uninstall` 202；只登记与审计，
      不派发命令；需 `Idempotency-Key`）；
    - `GET`：授权节点操作摘要列表（200，`size ≤ 100`，按 `created_at,id` 稳定排序）。

    两个方法同路径，按 `handler-conventions` 必须由**同一个类**实现（Tornado 不按方法回退）。
    """

    required_perms = {
        "POST": NODE_WRITE_PERM,
        "GET": NODE_READ_PERM,
    }

    async def post(self, node_id: str) -> None:
        body = self.body_json()
        # Idempotency-Key 先取：缺头/非 UUIDv4 由 extract_key 统一 400 common.bad_param，
        # 这样「重放」在进入业务前就被拦住，同 key 同内容不会再写第二行。
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        user = self.current_user
        ip = self.client_ip

        async def action(conn):
            return await operation_service.create_operation(
                conn, user, node_id, payload, ip=ip
            )

        try:
            result = await idempotency.run(
                self.db,
                user=user,
                method="POST",
                # canonical_path 用**真实对象 id**（不是 pattern）：不同节点的同一次登记
                # 必须是不同的幂等作用域，否则 A 节点的 key 会挡住 B 节点。
                canonical_path=f"/nodes/{node_id}/operations",
                key=key,
                request_body=payload,
                action=action,
                replay_guard=replay_guards.node_alive(self.db, node_id),
            )
        except ApiError as exc:
            # 部署在受理前被拒（task-47）：幂等事务已回滚，所以留痕必须另开事务。
            if exc.err in _VISIBLE_REFUSALS:
                await _record_install_refusal(
                    self.db, user=user, node_id=node_id, payload=payload, exc=exc, ip=ip
                )
            raise
        if result.status >= 400:  # pragma: no cover - 业务错误一律抛 ApiError，不回错误 Result
            raise ApiError("node.operation_invalid", result.message or "登记维护操作失败",
                           data=result.data)
        self.write_json(result.data, status=result.status, message=result.message)

    async def get(self, node_id: str) -> None:
        self.write_json(
            await operation_service.list_operations(self.db, self.current_user, node_id, self)
        )


class NodeOperationHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}/operations/{operation_id}`：单条操作 + `steps[]`（O）。

    路径与操作不匹配（操作存在但属于别的节点，或根本不存在）→ 404
    `node.operation_not_found`，不借状态码确认「别的节点上有这个操作号」。
    """

    required_perms = {"GET": NODE_READ_PERM}

    async def get(self, node_id: str, operation_id: str) -> None:
        self.write_json(
            await operation_service.get_operation(
                self.db, self.current_user, node_id, operation_id
            )
        )


class NodeOperationEventsHandler(ApiHandler):
    """`/api/v1/nodes/{id}/operations/{operation_id}/events`。

    - `GET`：按服务器 event_seq 分页的进度事件（`after_seq?`、`limit ≤ 100`）；
    - `POST`：登记一条本机进度事件（202，需 `Idempotency-Key`，单请求 ≤ 16KiB）。

    POST **不推进节点心跳、采样或任务 lease**（契约原文），因此本类不触碰 `dfc_node`；
    `received_at` 只表示「接收事实」，本机发生时间另存 `occurred_at`。
    """

    required_perms = {
        "GET": NODE_READ_PERM,
        "POST": NODE_WRITE_PERM,
    }

    #: 上报方向对机器身份开放（见 `prepare()` 与 `post()`），所以跳过基类的会话必填。
    perm_free = True

    async def prepare(self) -> None:  # noqa: D401 - Tornado 钩子
        """双通道认证：授权用户会话，或绑定本节点/本操作的节点身份 Bearer。

        契约 §9.13.1 允许「绑定 `node`/`operation` 且具 report 角色的节点 Bearer」上报
        进度；基类 `prepare()` 只认用户会话，会把节点上报挡在 401。这里保留用户会话
        的全部语义（强制改密拦截 + 权限矩阵），只把「没有用户会话」的 POST 留给
        `post()` 用节点身份自证。**读方向不开放机器身份**：事件列表仍是 O。
        """
        self.trace_id = new_trace_id()
        self.set_header("X-Trace-ID", self.trace_id)
        self.current_user = None
        self.token = None
        if self.request.method == "OPTIONS":
            return

        token = self._bearer_token()
        user = await sessions.resolve(self.ctx.db, token) if token else None
        if user is not None:
            self.token = token
            self.current_user = user
            if user.get("must_change_password") and not self.allow_must_change_password:
                raise ApiError("auth.must_change_password", "请先修改初始口令再继续操作")
            await self._check_permission()
            return
        if self.request.method != "POST":
            raise ApiError("auth.required", "未登录或会话已过期，请重新登录")

    async def _node_identity(self, node_id: str) -> dict:
        """校验调用方是绑定本 node 的 active 节点身份，且带受管进程角色。"""
        identity = await identity_service.authenticate_node(
            self.db,
            node_id,
            token=self.request.headers.get(identity_service.NODE_TOKEN_HEADER),
            key_id=self.request.headers.get(identity_service.NODE_KEY_ID_HEADER),
        )
        roles = set(identity_service._allowed_roles(identity)) & set(
            identity_service.SERVER_ROLE_ALLOWLIST
        )
        if not roles:
            raise ApiError(
                "auth.forbidden",
                "该节点身份不含 worker / sampler 角色，不能上报维护进度；"
                "请让超级管理员为该节点签发含 worker 角色的身份后再试",
            )
        return identity

    async def get(self, node_id: str, operation_id: str) -> None:
        self.write_json(
            await operation_service.list_events(
                self.db, self.current_user, node_id, operation_id, self
            )
        )

    async def post(self, node_id: str, operation_id: str) -> None:
        # 契约「单请求 ≤ 16KiB」。必须在解析 JSON 之前按**原始字节**判定：解析后再量
        # 长度没有意义（超大体会先被解析器吃掉），而 `body_json()` 只挡非法 JSON。
        # 超限用 §9.13.1 指定的 `node.operation_invalid`（400），不用通用 413。
        if len(self.request.body or b"") > operation_service.MAX_EVENT_BYTES:
            raise ApiError(
                "node.operation_invalid",
                f"进度事件单请求不能超过 {operation_service.MAX_EVENT_BYTES} 字节"
                "（只收状态与脱敏原因，不收命令输出）",
            )
        body = self.body_json()
        if self.current_user is None:
            # 节点身份通道：不接受 Idempotency-Key（幂等靠 event_id），也不接受
            # 远程类操作（stop/uninstall 之外的 kind 由平台远程执行器负责）。
            identity = await self._node_identity(node_id)
            async with self.db.transaction() as conn:
                status, payload = await executor.record_local_event(
                    conn,
                    identity=identity,
                    node_id=node_id,
                    operation_id=operation_id,
                    payload=body,
                    ip=self.client_ip,
                )
            self.write_json(payload, status=status)
            return
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        user = self.current_user
        ip = self.client_ip

        async def action(conn):
            return await operation_service.record_event(
                conn, user, node_id, operation_id, payload, ip=ip
            )

        result = await idempotency.run(
            self.db,
            user=user,
            method="POST",
            canonical_path=f"/nodes/{node_id}/operations/{operation_id}/events",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.node_operation_visible(self.db, self.current_user, node_id, operation_id),
        )
        if result.status >= 400:  # pragma: no cover - 业务错误一律抛 ApiError，不回错误 Result
            raise ApiError("node.operation_invalid", result.message or "登记维护进度失败",
                           data=result.data)
        self.write_json(result.data, status=result.status, message=result.message)


#: 路由表（`ext/__init__.py` 自动发现；pattern 与 `node_ops.py` 的
#: `/nodes/([^/]+)/processes|logs|quota` 以及 `node.py` 的 `/nodes/([^/]+)` 都不重叠）
ROUTES = [
    (API_PREFIX + r"/nodes/([^/]+)/operations", NodeOperationListHandler),
    (API_PREFIX + r"/nodes/([^/]+)/operations/([^/]+)", NodeOperationHandler),
    (API_PREFIX + r"/nodes/([^/]+)/operations/([^/]+)/events", NodeOperationEventsHandler),
]