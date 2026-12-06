"""API 处理器基类：统一信封、认证（L1）、授权（L2）、错误体（契约 §2、§9.7）。

纪律：
- 成功体 `{code:0, message:"ok", data:...}`；失败体 `{code, message, data, err, trace_id}`；
- 失败 `code` 与 HTTP 状态同值；`message` 不泄露 SQL/堆栈/绝对路径/异常类名；
- 每个 HTTP 方法必须在 `required_perms` 里显式声明权限，**缺声明一律拒绝**（403）。
"""

from __future__ import annotations

import json
import logging
from typing import Any

import tornado.web

from dfc.common import jsonx
from dfc.common import logging as logconf
from dfc.common.errors import (
    ERR_SPEC,
    INTERNAL_ERR,
    INTERNAL_MESSAGE,
    INTERNAL_ONLY_CODES,
    ApiError,
)
from dfc.common.ids import new_trace_id
from dfc.services.auth import perm
from dfc.services.auth import session as sessions

log = logging.getLogger(__name__)

#: 成功信封 `message` 的唯一合法值（契约 §2.1 / I-1）。
OK_MESSAGE = "ok"

JSON_CONTENT_TYPE = "application/json; charset=UTF-8"

#: API 响应统一安全头（部署与运维 §4）。
#:
#: CSP 取值理由：
#: - `default-src 'self'` + `script-src 'self'`：前端产物只从本站加载，不引外部 CDN
#:   （引入 CDN 就得放开 `script-src`，等于把 XSS 的供应链面也一起放开）；
#: - `style-src 'self' 'unsafe-inline'`：Vue 运行时会给元素写 `style` 属性，未构建时
#:   的提示页也内联 `<style>`；丢掉 `'unsafe-inline'` 会让页面样式直接失效，而样式注入
#:   的危害面远小于脚本注入；
#: - `img-src 'self' data:`：图标以内联 data URI 打包；
#: - `connect-src 'self' ws: wss:`：REST 同源，WS 走同主机（开发期 Vite 代理也是 ws:）；
#: - `object-src 'none'` / `base-uri 'self'` / `frame-ancestors 'none'` /
#:   `form-action 'self'`：禁止插件内容、防 `base` 标签劫持、防被嵌框、限制表单外发。
CSP_POLICY = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "font-src 'self' data:; "
    "connect-src 'self' ws: wss:; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "frame-ancestors 'none'; "
    "form-action 'self'"
)


def security_headers(*, tls_enabled: bool | None = None) -> dict[str, str]:
    """安全响应头集合；`Strict-Transport-Security` 只在 TLS 启用时下发。

    HSTS 一旦下发，浏览器会对该主机名强制 HTTPS（max-age 期间无法回退），所以必须先
    确认监听真的带证书（`DFC_TLS_ENABLED=1`），否则等于把明文端口锁死。
    """
    from dfc import config

    tls = config.TLS_ENABLED if tls_enabled is None else tls_enabled
    headers = {
        "Content-Security-Policy": CSP_POLICY,
        "X-Frame-Options": "DENY",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
    }
    if tls:
        headers["Strict-Transport-Security"] = "max-age=31536000"
    return headers


def apply_security_headers(handler: Any, *, tls_enabled: bool | None = None) -> None:
    """把 `security_headers()` 逐条 `set_header`；静态页与 API 共用同一份取值。"""
    for name, value in security_headers(tls_enabled=tls_enabled).items():
        handler.set_header(name, value)

#: 传输/框架层状态 → 已登记的 `err`。契约 §3.2 要求任何失败响应都带登记过的 `err`；
#: 以前这三条只回 message，客户端拿不到可分流的机器码。
_FRAMEWORK_ERRS = {
    404: "common.route_not_found",
    405: "common.method_not_allowed",
    413: "common.request_too_large",
}

#: 信封允许出现的状态（契约 §3.1 的封闭集合），不在表内一律折成 500。
#: 这三条的文案取 `ERR_SPEC`，与 `_FRAMEWORK_ERRS` 同源，避免两处说法漂移。
_HTTP_FALLBACK_MESSAGES = {
    400: "请求不合法",
    401: "未登录或会话已过期，请重新登录",
    403: "当前账号没有执行该操作的权限",
    404: ERR_SPEC["common.route_not_found"][1],
    405: ERR_SPEC["common.method_not_allowed"][1],
    413: ERR_SPEC["common.request_too_large"][1],
    415: "请求体类型不受支持",
}

#: 请求体形状不对时的固定客户文案：解析器原文（重复键名、UTF-8/JSON 细节）只进日志。
_BAD_BODY_MESSAGE = "提交的内容格式不对，请检查后重新提交"


def implements(handler_cls: type, method: str) -> bool:
    """该处理器是否真的实现了这个方法。

    `tornado.web.RequestHandler` 给每个 HTTP 方法都留了抛 405 的默认实现，
    所以「有这个方法」不等于「支持这个方法」——必须与默认实现比较。

    大小写：Tornado 的「处理器方法名」是小写（`get` / `post` …，它按
    `self.request.method.lower()` 分发），而 `self.request.method` 是大写
    （`GET` / `POST` …）。本函数两个入口都收：**内部一律折成小写**再用
    `getattr` 取属性。此前直接把调用方给的方法名丢给 `getattr`，`base.py`
    传进来的是大写 `self.request.method`，`getattr(cls, "GET")` 永远是 `None`
    ⇒ 本函数恒为 `False`，于是「漏声明权限」的路由被当成「没实现这个方法」
    回 405，把真实的权限缺口掩盖成 405（差异文档 D-202）。
    """
    name = method.strip().lower()
    if not name:
        return False
    impl = getattr(handler_cls, name, None)
    default = getattr(tornado.web.RequestHandler, name, None)
    return impl is not None and impl is not default


class ApiHandler(tornado.web.RequestHandler):
    """所有 /api/v1 处理器的基类。"""

    #: {HTTP 方法: (模块 ID, 动作)}，例如 `("datasource", "read")`、`("audit", "")`。
    #: 模块 ID 取契约 §9.9.1 的 17 个稳定标识，动作取该业务模块的动作词表；平台模块
    #: 的动作位留空串（平台侧是固定政策，不存在空间动作）。这里只做**模块级**判定：
    #: 业务模块看角色 34 个动作布尔，平台模块看固定政策；对象所属空间上的动作判定由服务层
    #: `perm.assert_space` 完成（handler 拿不到可靠的 workspace_id）。
    required_perms: dict[str, tuple[str, str]] = {}
    #: 免鉴权端点（仅登录）
    anonymous = False
    #: 免权限矩阵，但要求已登录（如 logout / me / password）
    perm_free = False
    #: 逐方法「只要求登录」：这些方法不做动作权限判定，由服务层按多维条件
    #: （空间成员身份、逐资产动作权限）自己判，判不过一律 403。
    #:
    #: 存在的理由：契约 §9.9.1 改成了两层授权，`required_perms` 只装得下
    #: 一条 `(组, 动作, intent)`，装不下「该空间的任一业务 W」或「逐资产查
    #: DS-W / M-W / F-W」。与其在处理器里假装声明一条并不成立的权限，
    #: 不如显式写「此处只要求登录」，把判定放在唯一有足够信息的地方。
    #: 只允许在服务层确有授权判定的端点使用，其余仍必须写 `required_perms`。
    auth_only_methods: frozenset[str] = frozenset()
    #: 强制改密期间仍允许访问（仅 me / logout / password）
    allow_must_change_password = False

    def initialize(self, **kwargs: Any) -> None:
        self.ctx = self.settings.get("dfc")
        self.trace_id = new_trace_id()
        # 绑定到日志上下文：本请求内产生的每条日志（含 await 之后、后台任务）
        # 都带同一个 trace_id，采集侧才能按请求串联（设计 可观测性.md:49/:71）。
        logconf.set_trace_id(self.trace_id)
        self.current_user = None
        self.token = None

    # ------------------------------------------------------------------
    # 认证 / 授权
    # ------------------------------------------------------------------

    def set_default_headers(self) -> None:
        self.set_header("Content-Type", JSON_CONTENT_TYPE)
        self.set_header("Cache-Control", "no-store")
        apply_security_headers(self)

    async def prepare(self) -> None:  # noqa: D401 - Tornado 钩子
        self.trace_id = new_trace_id()
        self.set_header("X-Trace-ID", self.trace_id)
        logconf.set_trace_id(self.trace_id)

        self.current_user = None
        self.token = None
        if self.request.method == "OPTIONS":
            return
        if self.anonymous:
            return

        token = self._bearer_token()
        user = await sessions.resolve(self.ctx.db, token) if token else None
        if user is None:
            raise ApiError("auth.required", "未登录或会话已过期，请重新登录")
        self.token = token
        self.current_user = user

        if user.get("must_change_password") and not self.allow_must_change_password:
            raise ApiError("auth.must_change_password", "请先修改初始口令再继续操作")

        if not self.perm_free:
            # 判权前统一刷新进程内权限缓存：建用户/改角色权限会 bump 全局
            # permission_revision 并把缓存置为过期（revision=-1），不刷新的话
            # 「判权下移」的端点（auth_only_methods）第一次必 403。
            await perm.gate().ensure_fresh(self.ctx.db)
            await self._check_permission()

    def on_finish(self) -> None:  # noqa: D401 - Tornado 钩子
        """请求结束即解绑，避免 keep-alive 把 trace_id 串到下一个请求。"""
        logconf.set_trace_id("")

    def _bearer_token(self) -> str | None:
        header = self.request.headers.get("Authorization") or ""
        parts = header.split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        return None

    async def _check_permission(self) -> None:
        spec = self.required_perms.get(self.request.method)
        if spec is None and self.request.method in self.auth_only_methods:
            # 该方法的授权是多维的（逐空间成员身份 / 逐资产动作权限），由服务层判定；
            # 进程内权限缓存已由 prepare() 在判权前刷新。
            return
        if spec is None:
            if not implements(type(self), self.request.method):
                # 该处理器没有实现这个方法：属于「接口不支持此方法」，不是权限问题
                raise tornado.web.HTTPError(405)
            log.error("路由缺少权限声明：%s %s", self.request.method, self.request.path)
            raise ApiError("auth.forbidden", "该接口未声明访问权限，已拒绝访问")
        group = str(spec[0])
        action = str(spec[1]) if len(spec) > 1 else ""
        module = perm.MODULE_INDEX.get(group)
        if module is None:
            # 迁移期兜底：旧声明是 (组, 动作, intent)，交给 perm.can 的模块级 shim，
            # 未知组名一律判不过（拒绝优先，不猜语义）。
            intent = str(spec[2]) if len(spec) > 2 else "read"
            log.error("权限声明用了未知模块：%s / %s", group, action)
            if not perm.can(self.current_user, group, action, intent):
                raise ApiError("auth.forbidden", "该接口未声明可识别的访问权限，已拒绝访问")
            return
        if module.module_type == "platform":
            # 平台模块的读取由模块布尔决定；锁定动作（`node.operate`、`settings.write` 等）仍只有 SUPER 能过。
            # 声明里带非空动作时先核登记，再要求只有 SUPER 能过；只读声明（动作空串）只看模块布尔。
            if action:
                if action not in perm.PLATFORM_LOCKED_ACTIONS.get(group, frozenset()):
                    log.error("权限声明用了未登记的平台动作：%s / %s", group, action)
                    raise ApiError(
                        "auth.forbidden",
                        "该接口未声明可识别的访问权限，已拒绝访问",
                        data={"module_id": group, "action": action},
                    )
                if not perm.is_super(self.current_user):
                    raise ApiError(
                        "auth.forbidden",
                        f"当前账号没有「{module.label}」的「{action}」动作权限",
                        data={"module_id": group, "action": action},
                    )
            if not perm.can_platform(self.current_user, group):
                raise ApiError(
                    "auth.forbidden",
                    f"当前账号没有「{module.label}」的访问权限",
                    data={"module_id": group},
                )
            return
        if action not in perm.ACTIONS_BY_MODULE.get(group, frozenset()):
            log.error("权限声明用了未知动作：%s / %s", group, action)
            raise ApiError(
                "auth.forbidden",
                "该接口未声明可识别的访问权限，已拒绝访问",
                data={"module_id": group, "action": action},
            )
        # 业务模块只判角色 34 个动作布尔（契约 §9.9.1）：具体空间与对象上的动作由服务层 assert_space 判定
        # （契约 §9.7 的 L2 只负责模块级，L3 才看 workspace_id）。
        if group not in perm.role_modules(self.current_user):
            raise ApiError(
                "auth.forbidden",
                f"当前账号的角色没有「{module.label}」模块权限",
                data={"module_id": group, "action": action},
            )

    def options(self, *args: Any, **kwargs: Any) -> None:
        """预检：不鉴权、不返回内容。"""
        self.set_status(204)
        self.finish()

    # ------------------------------------------------------------------
    # 响应
    # ------------------------------------------------------------------

    def write_json(self, data: Any = None, *, code: int = 0, message: str = "ok", status: int = 200) -> None:
        # 契约 §2.1 / 不变量 I-1：成功信封的 `message` 恒为字面量 "ok"，业务提示放 data 的
        # 业务字段（例如 `{"execution": …, "message": "停止请求已受理，等待有界排空"}`）。
        # 这里做结构性兜底：调用方一旦把业务文案塞进信封，就按契约改回 "ok" 并留日志，
        # 免得这条不变量只靠每个处理器自觉维护（历史上 exec / flow_offline /
        # node_command / node_terminal 都直接回填过业务文案）。
        # 失败体不走这里（走 `write_error`），`message` 的安全可变文本不受影响。
        if code == 0 and status < 400 and message != OK_MESSAGE:
            log.warning(
                "成功响应的信封 message 必须是 %r，已按契约丢弃 %r（提示请放 data 字段）",
                OK_MESSAGE,
                message,
            )
            message = OK_MESSAGE
        self.set_status(status)
        self.set_header("Content-Type", JSON_CONTENT_TYPE)
        self.set_header("X-Trace-ID", self.trace_id)
        self.finish(json.dumps({"code": code, "message": message, "data": data}, ensure_ascii=False))

    def compute_etag(self) -> str | None:
        """关掉 Tornado 自动生成的 ETag。

        两个原因：
        1. 契约只在一个地方要强 ETag（`PUT /flows/{id}/schedule` 的 `"schedule-<revision>"`，
           由处理器自己 `set_header`）。自动 ETag 是响应体的哈希，客户端误拿它当并发前置
           条件会得到 `400 common.bad_param`，比没有 ETag 更容易误导。
        2. 带 ``If-None-Match`` 的请求会被 Tornado 变成 **304 空响应**，那就破坏
           「任何响应都是三键信封」的约定，前端拿不到 code/message/data。
        """
        return None

    def write_error(self, status_code: int, **kwargs: Any) -> None:
        """把异常翻译成对外错误体；绝不把异常文本直接当 message。"""
        exc = kwargs.get("exc")
        if exc is None:
            exc_info = kwargs.get("exc_info")
            if exc_info:
                exc = exc_info[1]

        if isinstance(exc, ApiError):
            status = exc.http_status
            err: str | None = exc.err
            message = exc.message
            data = exc.data
            if exc.err in INTERNAL_ONLY_CODES:
                # 契约 §3.2.1：内部七条不得成为公开顶层 `err`。命中即降级成通用 500——
                # 状态码不再暴露「403/409/503 中的哪一个」，`data` 一并清空；原码与
                # 调用方给的 detail 只进服务端日志（`log_exception` 已记过一行摘要，
                # 这里补 detail 供排障，二者都不出现在响应体里）。
                log.error(
                    "内部错误码不外泄 %s %s trace_id=%s code=%s detail=%s",
                    self.request.method,
                    self.request.path,
                    self.trace_id,
                    exc.err,
                    exc.message,
                )
                status = 500
                err = INTERNAL_ERR
                message = INTERNAL_MESSAGE
                data = None
        else:
            status = status_code if status_code in _HTTP_FALLBACK_MESSAGES else 500
            err = INTERNAL_ERR if status >= 500 else _FRAMEWORK_ERRS.get(status)
            message = _HTTP_FALLBACK_MESSAGES.get(status, INTERNAL_MESSAGE)
            data = None
            if exc is not None:
                # 日志必须带 `code=`：响应体只有安全信封（`err` 可能为 None 的 4xx），
                # 排障时靠这一行把「哪条码」与堆栈对上；`detail` 只进日志不进响应。
                log.exception(
                    "未处理异常 %s %s trace_id=%s code=%s",
                    self.request.method,
                    self.request.path,
                    self.trace_id,
                    err or "common.internal_error",
                    exc_info=(type(exc), exc, exc.__traceback__),
                )

        self.set_status(status)
        self.set_header("Content-Type", JSON_CONTENT_TYPE)
        self.set_header("X-Trace-ID", self.trace_id)
        body: dict[str, Any] = {"code": status, "message": message, "data": data}
        if err:
            body["err"] = err
        body["trace_id"] = self.trace_id
        self.finish(json.dumps(body, ensure_ascii=False))

    def log_exception(
        self, typ: type[BaseException] | None, value: BaseException | None, tb: Any
    ) -> None:
        """业务拒绝不是异常：单行记录，不打 Traceback、不占 ERROR。

        设计 §3 把 ERROR 留给「终局失败/人工介入」，业务 4xx 是正常请求结果；
        此前 `ApiError` 走 Tornado 默认实现，每条业务拒绝都写一条
        `tornado.application Uncaught exception ...` + 完整 Traceback，把
        api.log 刷成噪声。响应的状态码/信封/错误码不受影响（由 `write_error` 决定）。
        """
        if isinstance(value, ApiError):
            # 5xx 的业务错误（如 common.not_ready）对服务端仍是可恢复异常 → WARNING；
            # 其余 4xx 业务拒绝是正常结果 → INFO。只记路径，不带 query/body。
            line = "业务拒绝 %s %s status=%d err=%s trace_id=%s"
            args = (
                self.request.method,
                self.request.path,
                value.http_status,
                value.err,
                self.trace_id,
            )
            if value.http_status >= 500:
                log.warning(line, *args)
            else:
                log.info(line, *args)
            return
        super().log_exception(typ, value, tb)

    # ------------------------------------------------------------------
    # 请求体
    # ------------------------------------------------------------------

    def body_json(self) -> dict[str, Any]:
        """严格解析 JSON 请求体（契约 §7.2：只接受 application/json 对象）。"""
        raw = self.request.body
        if not raw:
            return {}
        content_type = (self.request.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if content_type != "application/json":
            raise ApiError(
                "common.unsupported_media_type",
                "提交的内容格式不受支持，请按页面提示的方式重新提交",
            )
        try:
            value = jsonx.loads_strict(raw)
        except jsonx.JsonBodyError as exc:
            # 解析器原文含重复键名、UTF-8/JSON 细节（契约 §3.3、§10：不得进 message），
            # 只进受控日志；回给客户的是固定文案。
            log.warning(
                "请求体 JSON 解析失败 %s %s trace_id=%s：%s",
                self.request.method,
                self.request.path,
                self.trace_id,
                exc,
            )
            raise ApiError("common.bad_json", _BAD_BODY_MESSAGE) from exc
        if not isinstance(value, dict):
            log.warning(
                "请求体不是 JSON 对象 %s %s trace_id=%s：%s",
                self.request.method,
                self.request.path,
                self.trace_id,
                type(value).__name__,
            )
            raise ApiError("common.bad_json", _BAD_BODY_MESSAGE)
        return value

    # ------------------------------------------------------------------
    # 便捷属性
    # ------------------------------------------------------------------

    @property
    def db(self):
        return self.ctx.db

    @property
    def client_ip(self) -> str:
        return self.ctx.client_ip(self) if self.ctx else (self.request.remote_ip or "")


class ApiNotFoundHandler(tornado.web.RequestHandler):
    """`/api/v1/*` 兜底：未注册的路径按契约返回 404 失败体（不是 SPA 首页）。"""

    def set_default_headers(self) -> None:
        # `RequestHandler.__init__` 会先调 `clear()` → `set_default_headers()`，
        # 之后才调 `initialize()`，所以这里不能假定 `trace_id` 已存在。
        if not getattr(self, "trace_id", None):
            self.trace_id = new_trace_id()
        self.set_header("Content-Type", JSON_CONTENT_TYPE)
        self.set_header("Cache-Control", "no-store")
        self.set_header("X-Trace-ID", self.trace_id)
        apply_security_headers(self)

    def _not_found(self) -> None:
        # 信封与 `ApiHandler.write_error` 同形：`err` 用登记过的码（契约 §2.2、§3.2），
        # 不能只有 message——客户端要按机器码分流。
        err = _FRAMEWORK_ERRS[404]
        self.set_status(404)
        self.set_header("Content-Type", JSON_CONTENT_TYPE)
        self.set_header("X-Trace-ID", self.trace_id)
        body = {
            "code": 404,
            "message": ERR_SPEC[err][1],
            "data": None,
            "err": err,
            "trace_id": self.trace_id,
        }
        self.finish(json.dumps(body, ensure_ascii=False))

    def get(self, *args: Any, **kwargs: Any) -> None:
        self._not_found()

    post = put = patch = delete = head = get
