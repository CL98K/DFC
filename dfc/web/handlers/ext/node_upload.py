"""节点文件上传端点（契约 §9.13.3 分阶段五条，D-234 / task-214）。

**为什么是分阶段而不是一次 POST 带文件。** 契约 §9.13.3 把一次上传拆成
「登记 → 传字节 → 受理 → （后台）投送 → 查询」五步：字节可能在 API 进程内存里
只出现一次（流式，不进内存整份），而目标机的 SFTP 投送必须在「唯一 submission
intent + 元数据审计已持久确认」之后才允许发生，并且**响应之前不做 SFTP**。
一次 POST 无法同时满足这三点，所以按契约拆开：

- `POST /nodes/{id}/uploads`：登记一条 `receiving` 记录并预留单文件/全局暂存/并发预算，
  返回 201；同一个 `Idempotency-Key` 重放原回执，内容不同 409 `idempotency.conflict`。
- `PUT  /nodes/{id}/uploads/{upload_id}/content`：`application/octet-stream`，
  `Content-Length` 必须精确等于声明大小；长度与 sha256 都对上、且本地暂存已持久确认，
  才把状态推到 `ready`（202）。重复/并发 PUT 一律 409，中断不支持续传。
- `POST /nodes/{id}/uploads/{upload_id}/complete`：只受理。持久化唯一 submission intent
  与元数据审计后回 202，**然后在后台**用 SFTP 投送；投送结果落 `committed`/`failed`/
  `unknown`，不改变已发出的 202。
- `GET  /nodes/{id}/uploads`、`GET /nodes/{id}/uploads/{upload_id}`：只读查询
  （`node.read`，node 模块安全只读政策），不触发 SFTP、重试、清理或对账。

**权限口径**（契约 §9.13.3 GET 行、架构「平台安全摘要」段）：

- `required_perms` 声明动作位：写用 `node.operate`（§9.9.1 平台安全动作，服务端锁定，
  普通角色出厂 `none`），读用 `node.read`（node 模块安全只读政策，即「对应模块授权者」）；
- 写路径另用 `scope.assert_super` 复核账号仍是内置 super——动作位装不下「角色维度」；
  读路径不叠加角色白名单：AUDITOR 出厂只开 audit 模块（`bootstrap.ensure_role_modules`），
  在模块闸就 403，正合「AUDITOR 仅审计、不得借平台模块读」的固定政策。

**不返回的东西**：文件内容、凭据、物理根、临时路径都不进响应，也不进审计/日志
（契约 §9.13.3「文件内容绝不进 DB/审计/日志」）。错误一律用已登记错误码，
不把 SQL/路径细节透出去。
"""

from __future__ import annotations

from dfc import config
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.node import upload as upload_service
from dfc.services.workspace import scope
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

#: §9.9.1：`node.operate` 是平台安全动作（服务端锁定，只有内置 super 能持有）
NODE_OPERATE = ("node", "")
#: §9.13.3 GET 行：node 模块安全只读政策（「仅 对应模块授权者」）。动作位留空，
#: 由 `perm.can_platform` 按模块布尔与固定只读政策判；AUDITOR 无 node 模块。
NODE_READ = ("node", "")

#: host key 的部署期来源，与 `dfc/cli/node_agent.py` 的 `DFC_KNOWN_HOSTS` 同名同义。
#: 没配置时服务层 fail closed（503），不会退化成「首次连接自动信任」。
KNOWN_HOSTS_ENV = "DFC_KNOWN_HOSTS"


def _known_hosts() -> str | None:
    """取部署期 known_hosts 路径（未配置返回 None，由服务层 fail closed）。"""
    return config.deploy_env(KNOWN_HOSTS_ENV)


def _paging(handler: ApiHandler) -> dict[str, int]:
    """读 `page` / `size` 查询参数，缺省交给服务层默认值。

    只做「数字化」这一件属于 HTTP 层的事；范围校验（`page ≥ 1`、`1 ≤ size ≤ 100`）
    留在服务层，避免两处各写一遍口径。
    """
    parsed: dict[str, int] = {}
    raw_page = (handler.get_query_argument("page", "") or "").strip()
    raw_size = (handler.get_query_argument("size", "") or "").strip()
    if raw_page:
        try:
            parsed["page"] = int(raw_page)
        except ValueError:
            raise ApiError("common.bad_param", "分页参数 page 必须是整数") from None
    if raw_size:
        try:
            parsed["size"] = int(raw_size)
        except ValueError:
            raise ApiError("common.bad_param", "分页参数 size 必须是整数") from None
    return parsed


class NodeUploadListHandler(ApiHandler):
    """`/api/v1/nodes/{id}/uploads`。

    - `POST`：登记一次上传（201，需 `Idempotency-Key`，只预留预算，不传字节）；
    - `GET`：该节点的上传记录分页（200，`{items,total,page,size}`）。

    同路径两个方法必须由**同一个类**实现（Tornado 不按方法回退，
    见 `docs/impl/handler-conventions.md`）。
    """

    required_perms = {"POST": NODE_OPERATE, "GET": NODE_READ}

    async def post(self, node_id: str) -> None:
        body = self.body_json()
        # 幂等键先取：缺头/非 UUIDv4 由 extract_key 统一 400，重放在进入业务前拦住。
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        scope.assert_super(self.current_user)

        record = await upload_service.create_upload(
            self.db,
            node_id,
            user=self.current_user,
            relative_path=payload.get("path"),
            size_bytes=payload.get("size_bytes"),
            sha256=payload.get("sha256"),
            idempotency_key=key,
            ip=self.client_ip,
        )
        self.write_json(record, status=201)

    async def get(self, node_id: str) -> None:
        data = await upload_service.list_uploads(self.db, node_id, **_paging(self))
        self.write_json(data)


class NodeUploadContentHandler(ApiHandler):
    """`PUT /api/v1/nodes/{id}/uploads/{upload_id}/content`：只收字节（202 → `ready`）。

    `Content-Length` 必须存在且**精确等于**登记时声明的大小：契约要求先按长度拒绝，
    再谈摘要，避免把超限的体读进内存。
    """

    required_perms = {"PUT": NODE_OPERATE}

    async def put(self, node_id: str, upload_id: str) -> None:
        scope.assert_super(self.current_user)
        raw_length = (self.request.headers.get("Content-Length") or "").strip()
        content_length: int | None
        try:
            content_length = int(raw_length) if raw_length else None
        except ValueError:
            raise ApiError("common.bad_param", "Content-Length 不是合法整数") from None

        record = await upload_service.receive_content(
            self.db,
            node_id,
            upload_id,
            user=self.current_user,
            payload=self.request.body,
            content_length=content_length,
            ip=self.client_ip,
        )
        self.write_json(record, status=202)


class NodeUploadCompleteHandler(ApiHandler):
    """`POST /api/v1/nodes/{id}/uploads/{upload_id}/complete`：只受理（202）。

    受理 = 记录唯一 submission intent + 元数据审计**已持久确认**；响应之前不做 SFTP。
    真正的投送排到后台，结果落 `committed`/`failed`/`unknown`（unknown 保留暂存与证据，
    禁止自动重发）。
    """

    required_perms = {"POST": NODE_OPERATE}

    async def post(self, node_id: str, upload_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        scope.assert_super(self.current_user)

        accepted, new_intent = await upload_service.complete_upload(
            self.db,
            node_id,
            upload_id,
            user=self.current_user,
            idempotency_key=key,
            ip=self.client_ip,
        )
        # 只有本次确实新建了 intent 才排投送（重放直接回原回执，不产生第二次副作用）。
        if new_intent:
            upload_service.schedule_delivery(
                self.db,
                node_id,
                upload_id,
                user=self.current_user,
                keyring=getattr(self.ctx, "keyring", None),
                known_hosts=_known_hosts(),
                ip=self.client_ip,
            )
        self.write_json(accepted, status=202)


class NodeUploadHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}/uploads/{upload_id}`：单条上传记录（O）。

    不存在 / 不属于该节点 / 不可见三者统一 404 `node.not_found`，
    不借状态码确认「别的节点上有这个 upload_id」。
    """

    required_perms = {"GET": NODE_READ}

    async def get(self, node_id: str, upload_id: str) -> None:
        self.write_json(await upload_service.get_upload(self.db, node_id, upload_id))


ROUTES = [
    (API_PREFIX + r"/nodes/([^/]+)/uploads", NodeUploadListHandler),
    (API_PREFIX + r"/nodes/([^/]+)/uploads/([^/]+)/content", NodeUploadContentHandler),
    (API_PREFIX + r"/nodes/([^/]+)/uploads/([^/]+)/complete", NodeUploadCompleteHandler),
    (API_PREFIX + r"/nodes/([^/]+)/uploads/([^/]+)", NodeUploadHandler),
]
