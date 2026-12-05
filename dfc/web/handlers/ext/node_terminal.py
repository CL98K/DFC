"""交互终端的 HTTP 受理端点与独立 WS 端点（契约 §9.13.2，差异项 D-234）。

两个端点，**都不是** `/api/v1/ws`：

- `POST /api/v1/nodes/{id}/terminal-sessions` —— 登记一个短时会话，返回 `session_id`
  与专属 WS 地址（契约 `接口契约.md:693`）。这里不连接目标：连接发生在 WS 首帧认证之后。
- `WS /api/v1/node-terminal/{session_id}` —— 首帧认证并绑定创建者/节点/会话，之后只
  接受带类型的 JSON 控制帧（`resize`、`close`）与 UTF-8 文本输入帧（`:694`）。

请求只带「想给哪个节点开终端」这一件事：**地址/端口/操作系统账户/凭据/known_hosts/
cwd/命令一概不接受**，出现即 400（`common.bad_param`）。目标一切取自 `dfc_node` 登记行
与部署配置 `DFC_KNOWN_HOSTS`。

路由靠 `dfc/web/handlers/ext/__init__.py` 的 `pkgutil` 自动发现，本文件不需要在
`dfc/web/routes.py` 里登记（那个文件里一行都不用改）。
"""

from __future__ import annotations

import json
import logging
from typing import Any

import tornado.ioloop
import tornado.websocket

from dfc.common.errors import ApiError
from dfc.services.auth import session as session_service
from dfc.services.node import terminal
from dfc.web.handlers.base import ApiHandler

log = logging.getLogger(__name__)

API_PREFIX = r"/api/v1"

#: 契约 §9.13.1 的 `node.operate`：权限列是 `S`（仅超级用户），intent 是 maintenance。
NODE_OPERATE_PERM = ("node", "")
#: 契约 §9.13.2 的会话元数据只读：`node` 模块安全只读政策，对应模块授权者即可。
NODE_READ_PERM = ("node", "")
#: 显式拒收的连接覆盖字段（契约 :1832「请求不接受 host/username/password/cwd/命令/
#: 影响等级」）。真出现一个就 400 —— 静默忽略会让调用方以为覆盖生效了。
FORBIDDEN_FIELDS = frozenset(
    {
        "host",
        "hostname",
        "ip",
        "port",
        "ssh_port",
        "username",
        "user",
        "password",
        "passwd",
        "secret",
        "private_key",
        "client_keys",
        "known_hosts",
        "cwd",
        "dir",
        "command",
        "cmd",
        "shell",
        "term_type",
        "term_size",
        "impact",
        "impact_level",
        "node_id",
        "created_by",
    }
)

#: 首帧（`auth`）的体积上限：认证帧只该有一个 token。
MAX_AUTH_FRAME_BYTES = 8 * 1024

#: WS 关闭码（RFC 6455）：1008 = 策略/权限类，1011 = 服务端内部失败。
CLOSE_POLICY = 1008
CLOSE_INTERNAL = 1011

#: 未认证连接的存活上限（与既有 `/ws` 的 5 秒同口径）。
AUTH_TIMEOUT_SECONDS = 5.0


class NodeTerminalSessionHandler(ApiHandler):
    """`POST /nodes/{id}/terminal-sessions`：登记会话，返回 WS 地址。"""

    required_perms = {"POST": NODE_OPERATE_PERM}

    async def post(self, node_id: str) -> None:
        body = self.body_json()
        rejected = sorted(key for key in body if str(key) in FORBIDDEN_FIELDS)
        if rejected:
            raise ApiError(
                "common.bad_param",
                "交互终端只按节点登记信息连接目标，不接受这些字段："
                + "、".join(rejected)
                + "（目标地址、账号、凭据都在节点登记里固定）",
            )
        data = await terminal.create_session(
            self.db,
            self.current_user,
            node_id,
            ip=self.client_ip,
        )
        # 契约 §2.1：提示放 data 的业务字段，信封 message 恒 "ok"。
        session = data if isinstance(data, dict) else {}
        self.write_json(
            {**session, "message": "终端会话已创建，请用返回的地址建立连接"},
            status=201,
        )


class NodeTerminalSessionMetaHandler(ApiHandler):
    """`GET /nodes/{id}/terminal-sessions/{session_id}`：纯元数据只读（契约 §9.13.2）。

    返回登记行的状态、过期/关闭时间与创建者，不含任何终端输入输出；`node_id` 与
    登记行不符按 404 处理，避免借会话 id 探测其它节点。
    """

    required_perms = {"GET": NODE_READ_PERM}

    async def get(self, node_id: str, session_id: str) -> None:
        data = await terminal.session_metadata(self.db, node_id, session_id)
        self.write_json(data)


class NodeTerminalWSHandler(tornado.websocket.WebSocketHandler):
    """`WS /node-terminal/{session_id}`：首帧认证，之后逐帧复验、先审计后转发。"""

    # 终端是交互式的：心跳由浏览器 TCP 保活兜底，Tornado 层 ping 保留默认节奏。
    websocket_ping_interval = 25
    websocket_ping_timeout = 15

    def initialize(self, session_id: str | None = None, **kwargs: Any) -> None:
        self.ctx = self.settings.get("dfc")
        self.session_id = str(session_id or "")
        self.user: dict[str, Any] | None = None
        self.token: str | None = None
        self.session: terminal.TerminalSession | None = None
        self.authenticated = False
        self._closed = False
        self._frame_limit = 0
        self._auth_timer: Any = None

    # -- 连接生命周期 ---------------------------------------------------------

    def check_origin(self, origin: str) -> bool:
        """只允许同源（与既有 `/ws` 同纪律，见 `dfc/web/handlers/ws.py:226`）。"""
        if not origin:
            return True
        host = self.request.headers.get("Host", "")
        return bool(host) and origin.split("://")[-1].split("/")[0] == host

    def open(self, session_id: str | None = None, **kwargs: Any) -> None:
        # Tornado 把路由正则的捕获组作为位置参数交给 `get()`→`open()`；`initialize()`
        # 只拿到 URLSpec 第四项里的 kwargs。两种挂载方式都支持，缺一就拒连。
        if session_id and not self.session_id:
            self.session_id = str(session_id)
        if not self.session_id:
            self.close(CLOSE_POLICY, "unknown session")
            return
        self._auth_timer = tornado.ioloop.IOLoop.current().call_later(
            AUTH_TIMEOUT_SECONDS, self._auth_timeout
        )

    def _auth_timeout(self) -> None:
        self._auth_timer = None
        if not self.authenticated and not self._closed:
            self.close(CLOSE_POLICY, "not authenticated")

    def on_close(self) -> None:
        self._closed = True
        if self._auth_timer is not None:
            try:
                tornado.ioloop.IOLoop.current().remove_timeout(self._auth_timer)
            except Exception:  # pragma: no cover - 事件循环已关时无妨
                pass
            self._auth_timer = None
        if self.session is not None:
            # 断线即关闭会话（约束⑨：不重连、不重放）。
            tornado.ioloop.IOLoop.current().add_callback(
                self._close_session, terminal.REASON_CHANNEL
            )

    async def _close_session(self, reason: str) -> None:
        session = self.session
        if session is not None and not session.closed:
            await session.close(reason)

    # -- 帧 ------------------------------------------------------------------

    def on_message(self, message: Any) -> None:
        if self._closed:
            return
        raw = message.encode("utf-8") if isinstance(message, str) else message
        if not isinstance(raw, (bytes, bytearray)):
            self.close(CLOSE_POLICY, "bad frame")
            return
        if not self.authenticated:
            if len(raw) > MAX_AUTH_FRAME_BYTES:
                self.close(CLOSE_POLICY, "not authenticated")
                return
            tornado.ioloop.IOLoop.current().add_callback(self._handle_auth, bytes(raw))
            return
        if self._frame_limit and len(raw) > self._frame_limit:
            # 粗粒度护栏：先按线上字节挡一次，精确的字节预算由服务层按解码后的原始
            # UTF-8 字节再判（契约要求按原始字节计）。
            self.close(CLOSE_POLICY, terminal.REASON_TOO_MANY)
            return
        tornado.ioloop.IOLoop.current().add_callback(self._handle_frame, bytes(raw))

    async def _handle_auth(self, raw: bytes) -> None:
        """首帧认证：解析 token → 校验会话归属 → 连目标。失败即关，不重试。"""
        frame = terminal._parse_frame(raw)  # 与后续帧同一套严格解析
        if frame is None or str(frame.get("type")) != "auth":
            self.close(CLOSE_POLICY, "not authenticated")
            return
        data = frame.get("data")
        token = data.get("token") if isinstance(data, dict) else frame.get("token")
        if not isinstance(token, str) or not token.strip():
            self.close(CLOSE_POLICY, "not authenticated")
            return
        token = token.strip()
        user = await session_service.resolve(self.ctx.db, token)
        if not user:
            self.close(CLOSE_POLICY, "auth failed")
            return
        try:
            session = await terminal.attach(
                self.ctx.db,
                session_id=self.session_id,
                user=user,
                keyring=getattr(self.ctx, "keyring", None),
                send=self._send_frame,
                ip=self.request.remote_ip,
                revalidate=self._revalidate,
            )
            limits = terminal.budget()
        except ApiError as exc:
            # 关闭帧只给短原因，错误码进日志（关闭帧不是 HTTP 响应，没有 code 字段）。
            log.info(
                "node_terminal_attach_denied session=%s code=%s", self.session_id, exc.code
            )
            await self._send_frame({"type": "closed", "reason": _short_reason(exc)})
            self.close(CLOSE_POLICY, "session unavailable")
            return

        self.user = user
        self.token = token
        self.session = session
        self.authenticated = True
        self._frame_limit = limits.max_frame_bytes * 2 + 1024
        if self._auth_timer is not None:
            tornado.ioloop.IOLoop.current().remove_timeout(self._auth_timer)
            self._auth_timer = None

        if not await session.start():
            # 会话自己已发过 `closed` 帧并落库；这里只收连接。
            self.close(CLOSE_POLICY, "terminal unavailable")
            return
        await self._send_frame(
            {
                "type": "ready",
                "session_id": session.session_id,
                "node_id": session.node_id,
                "transport": "asyncssh-pty",
                "expires_at": _ts(session.expires_at),
                "audit_is_not_isolation": True,
                "notice": terminal.ISOLATION_NOTICE,
            }
        )

    async def _handle_frame(self, raw: bytes) -> None:
        session = self.session
        if session is None or session.closed:
            return
        await session.handle_frame(raw)
        if session.closed and not self._closed:
            self.close(CLOSE_POLICY, session.close_reason or terminal.REASON_SESSION_GONE)

    async def _revalidate(self) -> dict[str, Any] | None:
        """每帧复验登录态（登出/禁用/过期都算失效）。"""
        if not self.token:
            return None
        return await session_service.resolve(self.ctx.db, self.token)

    async def _send_frame(self, frame: dict[str, Any]) -> None:
        if self._closed:
            return
        try:
            self.write_message(json.dumps(frame, ensure_ascii=False))
        except tornado.websocket.WebSocketClosedError:
            self._closed = True
        except Exception:  # pragma: no cover - 写失败等价于断线
            self._closed = True


def _short_reason(exc: ApiError) -> str:
    """把已登记错误折成关闭帧的短原因（≤24 字，不带错误码标识符）。"""
    code = str(getattr(exc, "code", "") or "")
    if code == "node.not_found":
        return terminal.REASON_SESSION_GONE
    if code == "common.not_ready":
        return terminal.REASON_BUDGET
    return terminal.REASON_SESSION_GONE


def _ts(value: Any) -> str:
    from dfc.common import timeutil

    return timeutil.fmt(value) if value is not None else ""


#: 路由表：由 `dfc/web/handlers/ext/__init__.py` 自动汇总，`routes.py` 无需改动。
ROUTES = [
    (API_PREFIX + r"/nodes/([^/]+)/terminal-sessions", NodeTerminalSessionHandler),
    (
        API_PREFIX + r"/nodes/([^/]+)/terminal-sessions/([^/]+)",
        NodeTerminalSessionMetaHandler,
    ),
    (API_PREFIX + r"/node-terminal/([^/]+)", NodeTerminalWSHandler),
]
