"""`/api/v1/ws` 实时推送端点（架构 §8.11–§8.18）。

与 HTTP handler 的关键差异（都是契约明写的）：
- **不做** `required_perms` 声明：认证发生在首帧 `auth` 里（§8.11.2），不是 Bearer 头；
- 不套 HTTP 三层信封，只用 §8.12.1 的两层帧 `{type,id?,ts,data}`；
- 错误帧不关连接（`error`），只有 §8.11–§8.18 明确列的四种情况才 `close(code, reason)`。

进程级共享状态只在这里持有：一个 `Hub`（订阅中心）、一个 50ms 的滴答（合并窗口 flush +
慢消费者扫描 + 终态 topic 清理）、一张 `conn_id → handler` 表（用于 `write_message`
与 `permission_revision` 复查）。
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import tornado.ioloop
import tornado.websocket

from dfc.services.auth import perm as perm_service
from dfc.services.auth import service as auth_service
from dfc.services.auth import session as session_service
from dfc.services.realtime import protocol as ws
from dfc.services.realtime import snapshot as snapshot_provider
from dfc.services.realtime.hub import Hub, HubError
from dfc.services.realtime.watcher import WATCH_INTERVAL_SECONDS, Watcher
from dfc.common.ids import new_trace_id

log = logging.getLogger(__name__)

#: 滴答间隔：要短于最小的合并窗口（200ms），取 50ms 让合并窗口误差不超过 25%。
TICK_MS = 50
#: `permission_revision` 复查间隔（§8.14.4 要求跨实例 ≤60s 失效）。
REVISION_CHECK_SECONDS = 5.0
#: 会话复查间隔（§8.11.3 要求每 ≤60s 复查一次 absolute/idle 到期、登出、禁用）。
SESSION_CHECK_SECONDS = 30.0


# ---- 进程级共享状态 ----------------------------------------------------------


class _Runtime:
    """一个 API 进程内的实时推送运行时。"""

    def __init__(self) -> None:
        self.hub: Hub | None = None
        self.ticker: tornado.ioloop.PeriodicCallback | None = None
        self.connections: dict[str, "WSHandler"] = {}
        self.permission_revision = 0
        self.last_revision_check = 0.0
        #: 会话复查节流时间戳（§8.17：`_check_session` 由滴答按 30s 调度）
        self.last_session_check = 0.0
        #: 已连上但尚未认证的连接数（§8.11.4 的全局上限对它们同样生效）
        self.pending = 0
        #: 库扫描 watcher（§8.19.1）：进程内唯一的事件生产者，每 500ms 一轮
        self.watcher: Watcher | None = None
        #: 滴答绑定的 IOLoop（换 loop 必须重建 PeriodicCallback）
        self.ticker_loop: Any = None
        self.last_scan = 0.0

    def ensure(self, db: Any) -> Hub:
        # 换了连接池（进程内重启、集成测试换库）就必须重建：Hub 的快照与
        # revision 闭包绑着旧 db，继续用会读到已关闭的连接池。
        if self.hub is not None and getattr(self.hub, "_db", None) is not db:
            self.hub = None
            self.watcher = None
            self.permission_revision = 0
            self.last_revision_check = 0.0
            self.last_scan = 0.0
            self.last_session_check = 0.0
        if self.hub is None:

            async def _snapshot(user: dict, ref: ws.TopicRef) -> Any:
                return await snapshot_provider.snapshot(db, user, ref)

            async def _revision() -> int:
                return await snapshot_provider.revision(db)

            async def _can_view_entity(user: dict, ref: ws.TopicRef) -> bool:
                # 实体级复核（审计 R02）：delta 重放与周期复核都要过它
                return await snapshot_provider.can_view_entity(db, user, ref)

            async def _alert_visibility(user: dict) -> frozenset[str] | None:
                return await snapshot_provider.alert_visibility(db, user)

            async def _node_page(user: dict, spec: ws.TopicSpec) -> dict:
                return await snapshot_provider.node_page(db, user, spec)

            self.hub = Hub(
                snapshot_provider=_snapshot,
                authorizer=snapshot_provider.authorize,
                entity_authorizer=_can_view_entity,
                revision_provider=_revision,
                alert_visibility=_alert_visibility,
                node_page_provider=_node_page,
            )
            self.hub._db = db  # 滴答里复查 revision 用，不参与 hub 逻辑
        if self.watcher is None:
            # watcher 与 hub 同寿命：它把库里的变化 publish 到这个 hub 上
            self.watcher = Watcher(db, self.hub)
            self.last_scan = 0.0
        return self.hub

    def start(self) -> None:
        # 滴答必须绑在当前 IOLoop 上：进程内换库/测试各自 asyncio.run 会换 loop，
        # 旧 PeriodicCallback 留在已关闭的 loop 上，is_running 仍是 True 但永不触发，
        # 结果是 WS 一条增量都发不出来（真实服务单 loop 时无影响）。
        loop = tornado.ioloop.IOLoop.current()
        if self.ticker is not None and self.ticker_loop is not loop:
            try:
                self.ticker.stop()
            except Exception:  # 旧 loop 已关时 stop 可能报错，无妨
                pass
            self.ticker = None
        if self.ticker is not None:
            return
        self.ticker = tornado.ioloop.PeriodicCallback(_tick, TICK_MS)
        self.ticker_loop = loop
        self.ticker.start()

    def stop(self) -> None:
        """停掉滴答并清空进程级状态（服务关闭时调用）。"""
        if self.ticker is not None:
            try:
                self.ticker.stop()
            except Exception:  # 事件循环已关时 stop 可能报错，无妨
                pass
            self.ticker = None
        self.ticker_loop = None
        for handler in list(self.connections.values()):
            handler._closed = True
        self.connections.clear()
        self.hub = None
        self.watcher = None
        self.last_scan = 0.0
        self.pending = 0
        self.permission_revision = 0
        self.last_revision_check = 0.0
        self.last_session_check = 0.0


_RUNTIME = _Runtime()


def runtime() -> _Runtime:
    return _RUNTIME


def _tick() -> None:
    """50ms 滴答：合并窗口落到 seq、慢消费者扫描、按需发帧。"""
    hub = _RUNTIME.hub
    if hub is None:
        return
    try:
        hub.flush()
        hub.sweep()
    except Exception:  # 滴答必须自愈，不能把整个进程拖死
        log.exception("WS 滴答失败（flush/sweep）")
    for conn_id, handler in list(_RUNTIME.connections.items()):
        # `_pump` 现在要在出队前 `await` 实体谓词（契约 §496），滴答本身是同步回调
        tornado.ioloop.IOLoop.current().add_callback(handler._pump)
    _maybe_recheck_revision()
    _maybe_check_session()
    _maybe_scan()


def _maybe_scan() -> None:
    """每 500ms 跑一轮库扫描（§8.19.1），把库里的变化变成 §8.15 的 event 帧。

    扫描是 IO，不能在这里同步等：丢给事件循环排队，`Watcher.busy` 保证上一轮没完
    时本轮直接跳过，绝不把查询堆起来（§8.19.2）。
    """
    now = time.monotonic()
    if now - _RUNTIME.last_scan < WATCH_INTERVAL_SECONDS:
        return
    watcher = _RUNTIME.watcher
    if watcher is None or watcher.busy:
        return
    _RUNTIME.last_scan = now
    tornado.ioloop.IOLoop.current().add_callback(_scan_once, watcher)


async def _scan_once(watcher: Watcher) -> None:
    try:
        stats = await watcher.tick()
    except Exception:  # 扫描失败只影响本轮推送，下一轮继续
        log.exception("WS 库扫描失败")
        return
    if stats:
        log.debug("WS 库扫描事件：%s", stats)


def _maybe_check_session() -> None:
    """每 `SESSION_CHECK_SECONDS` 复查一次会话（§8.17 第二层）。

    `WSHandler._check_session()` 一直存在但从未被调度——会话过期/账号被禁用后连接会
    一直活着。这里把它接进 50ms 滴答，按 `SESSION_CHECK_SECONDS` 节流。
    """
    now = time.monotonic()
    if now - _RUNTIME.last_session_check < SESSION_CHECK_SECONDS:
        return
    _RUNTIME.last_session_check = now
    handlers = list(_RUNTIME.connections.values())
    if not handlers:
        return
    tornado.ioloop.IOLoop.current().add_callback(_check_sessions, handlers)


async def _check_sessions(handlers: list[Any]) -> None:
    for handler in handlers:
        try:
            await handler._check_session()
        except Exception:  # 单个连接复查失败不影响其它连接
            log.exception("WS 会话复查失败：%s", getattr(handler, "conn_id", ""))


def _maybe_recheck_revision() -> None:
    now = time.monotonic()
    if now - _RUNTIME.last_revision_check < REVISION_CHECK_SECONDS:
        return
    _RUNTIME.last_revision_check = now
    hub = _RUNTIME.hub
    db = getattr(hub, "_db", None)
    if db is None:
        return
    tornado.ioloop.IOLoop.current().add_callback(_recheck_revision, db)


async def _recheck_revision(db: Any) -> None:
    """权限版本/缓存变了就重算全部连接的订阅（§8.14.4、契约 §8 撤权屏障）。

    只读 `dfc_setting` 的版本号不够：本进程的 `perm.gate()` 缓存可能仍是旧矩阵
    （典型场景是本实例只承载 WS、从未走过 HTTP 的 `prepare()`，那唯一一处
    `ensure_fresh()` 不会执行）。所以先 `ensure_fresh()` 把缓存刷到当前修订，
    再按「缓存刚重载 或 版本号变化」决定是否重算订阅。
    """
    hub = _RUNTIME.hub
    if hub is None:
        return
    try:
        refreshed = await perm_service.gate().ensure_fresh(db)
        current = await snapshot_provider.revision(db)
    except Exception:
        # 契约：权限缓存无法核验 / 版本读取失败 → fail closed，不得继续用旧矩阵推送。
        log.exception("权限版本复查失败，撤销全部实时订阅")
        _close_all(ws.CLOSE_POLICY, "permission unverifiable")
        return
    if not refreshed and current == _RUNTIME.permission_revision:
        return
    _RUNTIME.permission_revision = current
    for conn_id, handler in list(_RUNTIME.connections.items()):
        try:
            revoked, must_close = await hub.revalidate(conn_id)
        except Exception:
            log.exception("WS 订阅复查失败：%s", conn_id)
            continue
        if revoked:
            handler._send(ws.topic_revoked_frame(revoked[0]))
        if must_close:
            handler._send(ws.closing_frame("permission revoked", ws.CLOSE_POLICY))
            handler.close(ws.CLOSE_POLICY, "permission revoked")


def _close_all(code: int, reason: str) -> None:
    """按 fail closed 断开全部实时连接（权限无法核验时的唯一安全动作）。"""
    for handler in list(_RUNTIME.connections.values()):
        try:
            handler._send(ws.closing_frame(reason, code))
        except Exception:  # noqa: BLE001 - 关闭路径不因单条连接失败而中断
            log.exception("WS 关闭帧发送失败：%s", getattr(handler, "conn_id", ""))
        try:
            handler.close(code, reason)
        except Exception:  # noqa: BLE001
            log.exception("WS 关闭失败：%s", getattr(handler, "conn_id", ""))


# ---- Handler -----------------------------------------------------------------


class WSHandler(tornado.websocket.WebSocketHandler):
    """实时推送端点。认证在首帧，故没有 `required_perms`（见模块 docstring）。"""

    #: §8.17 双层心跳的第一层（Tornado 层 ping/pong）
    websocket_ping_interval = ws.PING_INTERVAL_SECONDS
    websocket_ping_timeout = ws.PING_TIMEOUT_SECONDS

    def initialize(self, **kwargs: Any) -> None:
        self.ctx = self.settings.get("dfc")
        self.conn_id = new_trace_id()
        self.user: dict[str, Any] | None = None
        self.token: str | None = None
        self.authenticated = False
        self._auth_timer: Any = None
        self._closed = False
        self._pumping = False
        self._last_session_check = 0.0

    # -- 连接生命周期 ---------------------------------------------------------

    def check_origin(self, origin: str) -> bool:
        """只允许同源。WS 不走 Bearer 头之外的凭据，但仍按 §9.3 的 CSRF 纪律收口。"""
        if not origin:
            return True
        host = self.request.headers.get("Host", "")
        return bool(host) and origin.split("://")[-1].split("/")[0] == host

    def open(self) -> None:
        hub = _RUNTIME.ensure(self.ctx.db)
        _RUNTIME.start()
        # §8.11.4 全局 500 条上限：未认证连接也要计入，否则可被匿名连接打满。
        if hub.connection_count + _RUNTIME.pending >= ws.MAX_CONNECTIONS_GLOBAL:
            self.close(ws.CLOSE_SERVER_BUSY, "server busy")
            return
        _RUNTIME.pending += 1
        _RUNTIME.connections[self.conn_id] = self
        self._auth_timer = tornado.ioloop.IOLoop.current().call_later(
            ws.AUTH_TIMEOUT_SECONDS, self._auth_timeout
        )

    def _auth_timeout(self) -> None:
        """§8.11.2：5 秒内没收到 auth 帧就断开。"""
        self._auth_timer = None
        if not self.authenticated and not self._closed:
            self.close(ws.CLOSE_POLICY, "auth timeout")

    def on_close(self) -> None:
        self._closed = True
        _RUNTIME.connections.pop(self.conn_id, None)
        if not self.authenticated:
            _RUNTIME.pending = max(0, _RUNTIME.pending - 1)
        hub = _RUNTIME.hub
        if hub is not None:
            try:
                hub.unregister(self.conn_id)
            except Exception:
                log.exception("WS 注销失败：%s", self.conn_id)
        if self._auth_timer is not None:
            try:
                tornado.ioloop.IOLoop.current().remove_timeout(self._auth_timer)
            except Exception:
                pass
            self._auth_timer = None

    # -- 帧处理 ---------------------------------------------------------------

    def on_message(self, message: Any) -> None:
        if self._closed:
            return
        raw = message.encode("utf-8") if isinstance(message, str) else message
        try:
            frame = ws.parse_client_frame(raw)
        except ws.FrameError as exc:
            if getattr(exc, "code", "") == ws.ERR_BAD_FRAME and len(raw) > ws.MAX_FRAME_BYTES:
                self.close(ws.CLOSE_FRAME_TOO_BIG, "frame too big")
                return
            self._send(ws.error_frame(exc.code, str(exc)))
            return

        if not self.authenticated:
            if frame.type != ws.TYPE_AUTH:
                # §8.11.2：认证前收到非 auth 帧直接断开，不回错误帧
                self.close(ws.CLOSE_POLICY, "not authenticated")
                return
            tornado.ioloop.IOLoop.current().add_callback(self._handle_auth, frame)
            return

        handler = {
            ws.TYPE_SUBSCRIBE: self._handle_subscribe,
            ws.TYPE_UNSUBSCRIBE: self._handle_unsubscribe,
            ws.TYPE_PING: self._handle_ping,
            ws.TYPE_RESYNC: self._handle_resync,
        }.get(frame.type)
        if handler is None:
            if frame.type == ws.TYPE_AUTH:
                self._send(ws.error_frame(ws.ERR_BAD_FRAME, "连接已认证，无需重复 auth"))
            else:
                self._send(ws.error_frame(ws.ERR_BAD_FRAME, f"未知帧类型「{frame.type}」"))
            return
        tornado.ioloop.IOLoop.current().add_callback(handler, frame)

    async def _handle_auth(self, frame: ws.ClientFrame) -> None:
        token = frame.data.get("token") if isinstance(frame.data, dict) else None
        if not isinstance(token, str) or not token.strip():
            self._send(ws.error_frame(ws.ERR_BAD_PARAM, "auth 帧必须带 token", reply_id=frame.reply_id))
            self.close(ws.CLOSE_POLICY, "not authenticated")
            return
        user = await session_service.resolve(self.ctx.db, token.strip())
        if not user:
            self._send(ws.error_frame(ws.ERR_AUTH_REQUIRED, "未登录或会话已过期", reply_id=frame.reply_id))
            self.close(ws.CLOSE_POLICY, "auth failed")
            return
        # 认证即判权：先把进程内权限缓存刷到当前修订，别让只用 WS 的实例带着旧矩阵订阅。
        try:
            await perm_service.gate().ensure_fresh(self.ctx.db)
        except Exception:
            log.exception("WS 认证时刷新权限缓存失败")
            self._close_unverifiable()
            return
        self.user = user
        self.token = token.strip()
        self.authenticated = True
        _RUNTIME.pending = max(0, _RUNTIME.pending - 1)
        if self._auth_timer is not None:
            try:
                tornado.ioloop.IOLoop.current().remove_timeout(self._auth_timer)
            except Exception:
                pass
            self._auth_timer = None
        # 用真实 user 重新注册（open 时只是占位，以便计数不通过）
        hub = _RUNTIME.hub
        assert hub is not None
        hub.unregister(self.conn_id)
        try:
            hub.register(self.conn_id, user, permission_revision=_RUNTIME.permission_revision)
        except HubError as exc:
            self._send(ws.error_frame(exc.code, str(exc), reply_id=frame.reply_id))
            self.close(exc.close_code or ws.CLOSE_SERVER_BUSY, str(exc))
            return
        self._send(
            ws.ready_frame(
                user=auth_service.me(user), instance_id=hub.instance_id, reply_id=frame.reply_id
            )
        )
        self._last_session_check = time.monotonic()

    async def _handle_subscribe(self, frame: ws.ClientFrame) -> None:
        hub = _RUNTIME.hub
        if hub is None:
            self._send(ws.error_frame(ws.ERR_BAD_FRAME, "服务未就绪", reply_id=frame.reply_id))
            return
        try:
            # 每次订阅都按当前修订判权（缓存窗口内撤权也不得放行，契约 §8.14）。
            await perm_service.gate().ensure_fresh(self.ctx.db)
        except Exception:
            log.exception("WS 订阅时刷新权限缓存失败")
            self._close_unverifiable()
            return
        try:
            specs = ws.parse_subscribe(frame)
            answer = await hub.subscribe(self.conn_id, specs)
        except ws.FrameError as exc:
            self._send(ws.error_frame(exc.code, str(exc), reply_id=frame.reply_id))
            return
        except HubError as exc:
            self._send(ws.error_frame(exc.code, str(exc), reply_id=frame.reply_id))
            if exc.close_code:
                self.close(exc.close_code, str(exc))
            return
        self._send(ws.frame(ws.TYPE_SUBSCRIBED, {"topics": answer}, reply_id=frame.reply_id))
        await self._pump()

    async def _handle_unsubscribe(self, frame: ws.ClientFrame) -> None:
        hub = _RUNTIME.hub
        if hub is None:
            return
        names = ws.parse_unsubscribe(frame)
        removed = hub.unsubscribe(self.conn_id, names)
        self._send(
            ws.frame(ws.TYPE_SUBSCRIBED, {"topics": {name: {"seq": 0, "replay": "removed"} for name in removed}},
                     reply_id=frame.reply_id)
        )

    async def _handle_ping(self, frame: ws.ClientFrame) -> None:
        self._send(ws.pong_frame(reply_id=frame.reply_id))

    async def _handle_resync(self, frame: ws.ClientFrame) -> None:
        topic = frame.data.get("topic") if isinstance(frame.data, dict) else None
        if not isinstance(topic, str) or not topic:
            self._send(ws.error_frame(ws.ERR_BAD_PARAM, "resync 帧必须带 topic", reply_id=frame.reply_id))
            return
        try:
            ref = ws.parse_topic(topic)
        except ws.FrameError as exc:
            self._send(ws.error_frame(exc.code, str(exc), reply_id=frame.reply_id))
            return
        try:
            # 重发快照同样现查权限：撤权后不得用旧缓存重发敏感视图。
            await perm_service.gate().ensure_fresh(self.ctx.db)
        except Exception:
            log.exception("WS 重发快照时刷新权限缓存失败")
            self._close_unverifiable()
            return
        if not snapshot_provider.authorize(self.user, ref):
            self._send(ws.error_frame(ws.ERR_FORBIDDEN, f"没有订阅「{ref.name}」的权限", reply_id=frame.reply_id))
            return
        try:
            payload = await snapshot_provider.snapshot(self.ctx.db, self.user, ref)
        except HubError as exc:
            self._send(ws.error_frame(exc.code, str(exc), reply_id=frame.reply_id))
            return
        hub = _RUNTIME.hub
        seq = hub.topic_seq(ref.name) if hub is not None else 0
        self._send(
            ws.frame(ws.TYPE_RESYNC, {"topic": ref.name, "seq": seq, "payload": payload},
                     reply_id=frame.reply_id)
        )

    # -- 定时复查 -------------------------------------------------------------

    async def _check_session(self) -> None:
        """§8.11.3：定期确认会话仍有效（登出、禁用、到期都要断）。"""
        if not self.authenticated or self._closed or not self.token:
            return
        now = time.monotonic()
        if now - self._last_session_check < SESSION_CHECK_SECONDS:
            return
        self._last_session_check = now
        user = await session_service.resolve(self.ctx.db, self.token)
        if user is None:
            self._send(ws.closing_frame("session expired", ws.CLOSE_SESSION_EXPIRED))
            self.close(ws.CLOSE_SESSION_EXPIRED, "session expired")
            return
        if (user.get("status") or "active") != "active":
            self._send(ws.closing_frame("account disabled", ws.CLOSE_ACCOUNT_DISABLED))
            self.close(ws.CLOSE_ACCOUNT_DISABLED, "account disabled")
            return
        self.user = user

    # -- 发送 -----------------------------------------------------------------

    def _close_unverifiable(self) -> None:
        """权限缓存无法核验 → fail closed 断开（契约 §5.5.4，不回退旧角色动作）。"""
        if self._closed:
            return
        self._send(ws.closing_frame("permission unverifiable", ws.CLOSE_POLICY))
        self.close(ws.CLOSE_POLICY, "permission unverifiable")

    def _send(self, text: str) -> None:
        if self._closed:
            return
        try:
            self.write_message(text)
        except tornado.websocket.WebSocketClosedError:
            self._closed = True
        except Exception:
            log.exception("WS 写帧失败：%s", self.conn_id)

    async def _pump(self) -> None:
        """把队列里的帧尽量发出去；慢消费者按 §8.18.1 处理。

        帧经 `hub.take_frames()` 出队：execution topic 的每一帧在下发前重新过实体
        谓词（契约 §496），撤权后排队中的 delta 被丢弃；同一连接串行 pump，避免
        两次排队的帧交错。
        """
        if self._pumping:
            return
        hub = _RUNTIME.hub
        if hub is None or self._closed:
            return
        sub = hub.subscriber(self.conn_id)
        if sub is None:
            return
        if sub.queue.slow:
            # §8.18.1 :2218 溢出/超限即关闭，客户端按 closing 原因重新取快照（不回放补偿）
            reason = sub.queue.slow_reason or "consumer too slow"
            self._send(ws.closing_frame(reason, ws.CLOSE_CONSUMER_TOO_SLOW))
            self.close(ws.CLOSE_CONSUMER_TOO_SLOW, reason)
            return
        self._pumping = True
        try:
            for text in await hub.take_frames(self.conn_id):
                self._send(text)
        finally:
            self._pumping = False


#: 路由表（Lead 在 `dfc/web/routes.py` 里合并）。WS 不做 required_perms，故不参与
#: `tests/unit/test_routes_perms.py` 的权限声明断言。
ROUTES = [(ws.WS_PATH, WSHandler)]