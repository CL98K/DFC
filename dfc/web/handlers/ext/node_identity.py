"""节点身份与内部上报（契约 §8「9.13」行 / §9.13）。

契约 `docs/design/接口契约.md:1615` 的口径是 super 直接签发：**没有 enrollment、
exchange、CSR、证链上传、rotate 或 pending activate 流程**，因此这里只有
`GET|POST /nodes/{id}/identities` 与 `.../revoke`。

权限口径（契约 §8.10 `:664-666`，稳定动作 ID 见 §9.9.1）：
- `GET /nodes/{id}/identities` → `("identity", "")`（契约原文「`identity.read`，仅 super/auditor」）。
- `POST /nodes/{id}/identities`、`.../{principal_id}/revoke`、
  `.../{principal_id}/isolation-confirm` → `("identity", "")`（锁定动作，服务端无法授予非 super）。
签发/吊销改变的是「谁能以这个节点身份上报」，属平台安全动作，所以管理端点
一律走锁定动作：auditor（`identity.read`）能看不能签，普通用户两边都进不去。
每个方法单独声明权限：`required_perms` 里没有的 HTTP 方法由基类默认拒绝
（缺声明 → 403 `auth.forbidden`），不靠 `get`/`post` 名字猜。

机器端点（`POST /internal/nodes/**`）不走用户会话：
- 它们用 `perm_free = True` + 覆写 `prepare()` 跳过 bearer 会话，改由处理器自己用
  `dfc.services.node.identity.authenticate_node` 校验节点身份，**不越权**：
  请求头 `Authorization: Bearer <token>` 里的明文令牌经 sha256 后查
  `dfc_node_identity.token_hash`，命中且该行 `state='active'`、`node_id` 与路径一致
  才放行；任一条不满足一律 401（`auth.required`），且节点只能读写自己 `node_id` 的
  资源（路径里的 `{id}` 必须与身份所属节点一致）。
- 没有用 `anonymous = True`：那会把端点标成「免登录」，与「只允许 LoginHandler
  免登录」的单测守卫冲突，也与「机器调用方必须有凭据」的语义不符。
- 设计口径是「普通 HTTPS 服务端 TLS + 每节点独立 Bearer token」，不要求客户端证书、
  CSR 或证链管理；本仓库没有 TLS 监听器与 CA 材料，服务端证书信任链的落地缺口在
  服务层模块 docstring 与交付报告里显式记录，不做任何「已启用 mTLS」的宣称。

秘密处理：
- 身份明文 token 只在**首次成功交付**的 201 响应里出现一次（字段 `token_once`），
  库里只有 sha256；同一 `Idempotency-Key` 重放只回不含秘密的回执
  （`secret_available: false`），`GET /nodes/{id}/identities` 永不返令牌。
- `ApiHandler.set_default_headers()` 已统一设 `Cache-Control: no-store`，带秘密的
  首响应不会被任何中间层缓存；本模块不额外放宽。

隔离确认（D-035 / D-110）：撤销回执里的 `isolation_state` 是**外部事实**（NATS 独立主体
凭据/ACL 是否已实际撤销），本仓库没有 NATS 账户/ACL 管理面，因此这里**不撤销也不验证**它，
只如实回 `pending`（默认）/`confirmed`/`unknown`。撤销后该节点由派工门禁挡住（
`dispatch.pick_node`/`lease_pending_steps`、`reservation.pick_node_for_stage`/
`reserve_stage` 同一谓词），直到登记确认。

D-110 裁决为该外部事实补了唯一的登记端点
`POST /nodes/{id}/identities/{principal_id}/isolation-confirm`（S；I，body
`{expected_identity_revision?, evidence}`；400 `common.bad_param`、409
`identity.version_conflict`、404 `node.not_found`，见 `NodeIdentityIsolationConfirmHandler`）。
它只**登记**已取得的确认结论，不连 NATS、不撤销、不验证。

**回执是一次性固定事实**：首次成功由服务层在同一条 UPDATE 里把 `evidence` 与
`confirmed_at` 原子固化进 `dfc_node_identity.isolation_evidence/isolation_confirmed_at`
（迁移 0036，含 CHECK `ck_identity_isolation_receipt`）；此后重放逐字段返回那次固化的
回执并置 `replayed: true`，哪怕本次请求带了不同的 `evidence`。**未登记确认的节点只能靠
受控 resume 恢复派工，本端点没有反向「解除隔离」能力**。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import ApiError
from dfc.common.ids import new_trace_id
from dfc.common.paging import LOG_PAGE_SIZE, parse_paging
from dfc.services import idempotency
from dfc.services.node import coordinator as coordinator_service
from dfc.services.node import heartbeat_ingest
from dfc.services.node import identity as identity_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

#: 契约 §8.10 `:664-666`：读身份清单是 `identity.read`（仅 super/auditor）；
#: 签发与吊销/隔离确认是锁定动作 `identity.manage`（服务端锁定，仅 super）。
IDENTITY_READ = ("identity", "")
IDENTITY_WRITE = ("identity", "")
#: 契约 `:1764`「`identity.read`，仅 super/auditor」：`required_perms` 一条装不下
#: 「动作 + 角色集合」两维（`base.py:53`），所以角色集合在这里单列一份。
IDENTITY_READ_ROLES = ("super", "auditor")


def _assert_identity_read(user: dict[str, Any] | None) -> None:
    """身份清单（含按 `idempotency_key` 查回执）只对 super / auditor 开放。

    与 `dfc/web/handlers/ext/node_ops.py::_assert_ops_read` 同一范式：路由层已按
    `identity.read` 判过权限，这里再按角色收口，让普通账号稳定 403，不依赖权限矩阵
    出厂值兜底（D-185）。
    """
    role = (user or {}).get("role")
    if role not in IDENTITY_READ_ROLES:
        raise ApiError("auth.forbidden", "节点身份清单只对超级管理员与审计员开放")

#: 签发路径：既是幂等键的作用域，也与 `dfc_node_identity.issuance_path` 一致。
_ISSUANCE_PATH = "/nodes/{node_id}/identities"
_REVOKE_PATH = "/nodes/{node_id}/identities/{principal_id}/revoke"
_CONFIRM_PATH = "/nodes/{node_id}/identities/{principal_id}/isolation-confirm"


class _MachineHandler(ApiHandler):
    """机器端点基类：跳过用户会话，由子类用节点身份自证。

    `perm_free = True` 只影响权限矩阵判定；`prepare()` 被整体覆写，所以连
    bearer 会话都不解析——机器调用方本来就没有用户会话。
    """

    perm_free = True

    async def prepare(self) -> None:  # noqa: D401 - Tornado 钩子
        self.trace_id = new_trace_id()
        self.set_header("X-Trace-ID", self.trace_id)
        self.current_user = None
        self.token = None
        if self.request.method == "OPTIONS":
            return

    async def node_identity(self, node_id: str) -> dict[str, Any]:
        """校验调用方是该节点的 active 身份，返回身份行。

        `Authorization` 原样传给服务层解析（`Bearer <token>`）；`X-Node-Key-Id` 只作
        排障用的可选断言——填了就必须等于该身份当前代次，不填不影响认证。
        """
        return await identity_service.authenticate_node(
            self.db,
            node_id,
            token=self.request.headers.get(identity_service.NODE_TOKEN_HEADER),
            key_id=self.request.headers.get(identity_service.NODE_KEY_ID_HEADER),
        )


class NodeIdentitiesHandler(ApiHandler):
    """`/api/v1/nodes/{id}/identities`（S）。

    - `POST`（I）：签发每节点独立 Bearer token。201 回执含 `token_once`（**唯一一次**
      出现），并 `Cache-Control: no-store`；同一 `Idempotency-Key` 重放回同一主体、
      不带秘密（`secret_available: false`）。`issuance_*` 六列 + `dfc_node_identity_binding`
      与 `dfc_node.identity_set_revision+1` 在同一事务里完成。
    - `GET`：身份清单（分页，纯读，不含令牌/哈希），仅超级管理员与审计员可取。带
      `?idempotency_key=` 时只回那次签发的回执（同样不含秘密），便于调用方在丢响应后对账。
    """

    required_perms = {"GET": IDENTITY_READ, "POST": IDENTITY_WRITE}

    async def get(self, node_id: str) -> None:
        # 两个分支（列清单 / 按 idempotency_key 查回执）都先过角色收口：普通账号稳定
        # 403，不依赖权限矩阵出厂值兜底（D-185）。
        _assert_identity_read(self.current_user)
        query_key = self.get_query_argument("idempotency_key", default="").strip()
        if query_key:
            payload = await identity_service.identity_receipt_for_key(
                self.db,
                self.current_user,
                node_id,
                query_key,
                issuance_path=_ISSUANCE_PATH.format(node_id=node_id),
            )
            self.write_json(payload)
            return
        page, size = parse_paging(self, default_size=LOG_PAGE_SIZE)
        payload = await identity_service.list_identities(
            self.db, self.current_user, node_id, page=page, size=size
        )
        self.write_json(payload)

    async def post(self, node_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)
        issuance_path = _ISSUANCE_PATH.format(node_id=node_id)

        async def action(conn: Any):
            return await identity_service.issue_identity(
                conn,
                self.current_user,
                node_id,
                request_body,
                idempotency_key=key,
                issuance_path=issuance_path,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=issuance_path,
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.node_alive(self.db, node_id),
        )
        # 首响应带秘密：显式重申 no-store（基类默认已设，这里防止被中间层覆盖）。
        self.set_header("Cache-Control", "no-store")
        self.write_json(result.data, status=result.status, message=result.message)


class NodeIdentityRevokeHandler(ApiHandler):
    """`POST /api/v1/nodes/{id}/identities/{principal_id}/revoke`（S；I）。

    200 `{principal_id,state:"revoked",revoked_at,revision,identity_set_revision}`；重复撤销
    返回 200 同事实（幂等，不重复递增版本）。撤销后该 token 的 HTTP 请求立即 401，该身份
    的 boot 上报游标被封闭，`dfc_node.identity_set_revision` 递增。撤销不可恢复。

    回执里的 `isolation_state` 只是外部结论（默认 `pending`）：撤销**不等于**数据面已隔离，
    该节点因此被派工门禁挡住，直到服务层 `identity_service.confirm_isolation` 登记确认
    （契约无确认端点，见模块 docstring「隔离确认（D-035）」）。
    """

    required_perms = {"POST": IDENTITY_WRITE}

    async def post(self, node_id: str, principal_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any):
            return await identity_service.revoke_identity(
                conn,
                self.current_user,
                node_id,
                principal_id,
                request_body,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=_REVOKE_PATH.format(node_id=node_id, principal_id=principal_id),
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.node_alive(self.db, node_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class NodeIdentityIsolationConfirmHandler(ApiHandler):
    """`POST /api/v1/nodes/{id}/identities/{principal_id}/isolation-confirm`（S；I，D-110）。

    登记「该身份的独立 NATS 主体凭据/ACL 已实际撤销」这一外部事实。200
    `{principal_id,node_id,state,isolation_state:"confirmed",revision,identity_set_revision,
    evidence,confirmed_at,confirmed_by,replayed}`。

    只接受已 `revoked` 的身份（活跃身份 400 `common.bad_param`）。首次成功把 `evidence`
    与 `confirmed_at` **原子固化**为回执（迁移 0036 三列 + CHECK）；重放逐字段回那次固定
    的回执并置 `replayed: true`——本次请求换了 `evidence` 也不改写历史事实，且**不写审计**、
    不改任何列。`confirmed_at` 永远取首次确认时刻，不会拿 `revoked_at` 顶替。

    本处理器不撤销、不验证、不连接 NATS：它只登记运维已取得的结论（证据来源/时间/执行人/
    工具回执编号），证据必填。没有反向「解除隔离」接口，排空解除走受控 resume。
    """

    required_perms = {"POST": IDENTITY_WRITE}

    async def post(self, node_id: str, principal_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any):
            return await identity_service.confirm_isolation(
                conn,
                self.current_user,
                node_id,
                principal_id,
                request_body,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=_CONFIRM_PATH.format(node_id=node_id, principal_id=principal_id),
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.node_alive(self.db, node_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class InternalNodeReportHandler(_MachineHandler):
    """`POST /api/v1/internal/nodes/{id}/reports`：节点运行上报（幂等 + 顺序控制）。

    202 `{node_id,principal_id,boot_id,report_seq,received_at,accepted,metric_quality,
    quality_reason}`；同 `(node_id, principal, boot_id, report_seq)` 且内容摘要相同 → 200
    回原 receipt 且不推进任何 last_seen；内容不同 → 409 `node.report_conflict`；
    `report_seq` 回退 → 409 `node.report_out_of_order`；`collected_at` 偏差 > 60s 的上报
    记 `metric_quality=unknown / quality_reason=clock_skew`，**不**推进 sampled_at /
    heartbeat_at / lease，也不初始化配额——节点心跳只能由独立通过身份/序列/时间校验的
    合法心跳消息确认。
    """

    async def post(self, node_id: str) -> None:
        identity = await self.node_identity(node_id)
        body = self.body_json()
        async with self.db.transaction() as conn:
            # 必须走 coordinator.accept_report：它在同一事务里先落报告，再按
            # 「库里的状态 + 足够新的心跳」收口该节点仍 active 的 node.offline
            # 告警（契约 §9.26/heartbeat_recovered）。只调 record_report 会让
            # 恢复后的失联告警永远挂着 active（现场 alert87b50a24687f）。
            status, payload = await coordinator_service.accept_report(
                conn, node_id, identity, body, ip=self.client_ip
            )
        self.write_json(payload, status=status)


class InternalNodeHeartbeatHandler(_MachineHandler):
    """`POST /api/v1/internal/nodes/{id}/heartbeat`：独立节点心跳（定稿 83 / §9.13.0）。

    与 `.../reports` 并列但**互不代替**：报告链停摆时心跳仍要能推进（反之亦然，
    普通 reports 永不推进 `heartbeat_at`）。202 `{node_id,principal_id,boot_id,
    heartbeat_seq,received_at,accepted}`；同序号同内容重放 200 回原回执且不推进任何时间；
    同序号异体 409 `node.report_conflict`；序号回退或 boot 已封闭 409
    `node.report_out_of_order`；发送时间偏差 > 60s → 400 `common.bad_param`
    （`data.reason="clock_skew"`，不写游标）；身份/密钥代次不符 403 `identity.invalid`。
    """

    async def post(self, node_id: str) -> None:
        identity = await self.node_identity(node_id)
        body = self.body_json()
        async with self.db.transaction() as conn:
            status, payload = await heartbeat_ingest.accept_heartbeat(
                conn, node_id, identity, body
            )
        self.write_json(payload, status=status)


class InternalNodeTaskHeartbeatHandler(_MachineHandler):
    """`POST /api/v1/internal/nodes/{id}/tasks/{task}/heartbeat`：任务心跳 + 租约代次校验。

    202 `{accepted,received_at,task_revision}`；携带的 epoch 落后于当前 `dfc_exec_step.epoch`
    即为过期持有者，拒绝更新（契约 §9.13：409 `lease.fenced`）。
    """

    async def post(self, node_id: str, task_id: str) -> None:
        identity = await self.node_identity(node_id)
        body = self.body_json()
        async with self.db.transaction() as conn:
            status, payload = await identity_service.record_heartbeat(
                conn, node_id, identity, task_id, body, ip=self.client_ip
            )
        self.write_json(payload, status=status)


class InternalNodeTaskEventHandler(_MachineHandler):
    """`POST /api/v1/internal/nodes/{id}/tasks/{task}/events`：任务事件（有限枚举）。

    202 `{accepted,event_revision,received_at}`；同 `event_id` 不同内容 → 409。事件只接受
    契约枚举内的类型，不接受命令、脚本、凭据类字段（服务层拒收）。
    """

    async def post(self, node_id: str, task_id: str) -> None:
        identity = await self.node_identity(node_id)
        body = self.body_json()
        async with self.db.transaction() as conn:
            status, payload = await identity_service.record_events(
                conn, node_id, identity, task_id, body, ip=self.client_ip
            )
        self.write_json(payload, status=status)


ROUTES = [
    (
        API_PREFIX + r"/nodes/([^/]+)/identities",
        NodeIdentitiesHandler,
    ),
    (
        API_PREFIX + r"/nodes/([^/]+)/identities/([^/]+)/revoke",
        NodeIdentityRevokeHandler,
    ),
    (
        API_PREFIX + r"/nodes/([^/]+)/identities/([^/]+)/isolation-confirm",
        NodeIdentityIsolationConfirmHandler,
    ),
    (
        API_PREFIX + r"/internal/nodes/([^/]+)/reports",
        InternalNodeReportHandler,
    ),
    (
        # 独立节点心跳（定稿 83）：与 `.../tasks/{task}/heartbeat`（任务租约心跳）
        # 是两条通道，模式不重叠，_collect 的重复注册守卫不会误报。
        API_PREFIX + r"/internal/nodes/([^/]+)/heartbeat",
        InternalNodeHeartbeatHandler,
    ),
    (
        API_PREFIX + r"/internal/nodes/([^/]+)/tasks/([^/]+)/heartbeat",
        InternalNodeTaskHeartbeatHandler,
    ),
    (
        API_PREFIX + r"/internal/nodes/([^/]+)/tasks/([^/]+)/events",
        InternalNodeTaskEventHandler,
    ),
]
