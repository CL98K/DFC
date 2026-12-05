"""HTTP 请求体闸门：超过上限一律回 413 + 安全错误信封（task-27，契约 §3.2）。

**为什么不直接用 tornado 的 `max_body_size`**：tornado 6.5.7 在
`HTTP1Connection._read_body` 里发现 `Content-Length` 或 chunked 累计字节超限后抛
`HTTPInputError`，由 `_read_message` 统一写成 ``HTTP/1.1 400 Bad Request\\r\\n\\r\\n``
空响应并直接断连（`tornado/http1connection.py:298-304`、`:623-624`、`:679-680`）。
那条分支发生在 `delegate.headers_received()` 之后，会覆盖 API 层本来能写的 413；而
400 空体既不在契约 §3.2 的合法响应集合里，客户端也拿不到 `err` 机器码
（`docs/design/接口契约.md:87`、`:1678`：「400 空体/断连不是合法替代」）。

所以本模块把 tornado 自带的检查让开（传一个足够大的整数，见
:data:`TORNADO_BODY_SIZE_PLACEHOLDER`），在 `HTTPMessageDelegate` 这一层按
`MAX_BODY_SIZE` 自己计字节：

- 声明了 `Content-Length` 且超限：在 `headers_received()` 里就回 413，此时**一个
  body 字节都还没读**，请求也不会进入任何 handler；
- 未声明长度（chunked / read-until-close）：累计 `data_received()` 的字节数，越过
  上限的那一块起不再交给内层 delegate，立即回 413；
- 已回 413 之后继续把 body 读掉再关连接（丢弃、不缓存），否则客户端还在发 body 时
  关 socket 会触发 RST，把 413 冲掉（Windows 上表现为
  `ConnectionResetError [WinError 10054]`）。排水有上限
  :data:`DRAIN_OVERSPEND_BYTES`，避免被超大 body 长期占用连接。

**分级上限**（契约 §3.2 `:89`、§9.10.2 `:1697-1699`、§9.2.1 `:867-890`）：默认上限仍是
8 MiB，即 JSON 请求体上限不变；只有两类入口由 :class:`BodyLimitPolicy` 放宽——

- 字典文件导入的**两个** multipart 入口（`POST /api/v1/resources/{rid}/draft/import`、
  `POST /api/v1/resources/from-file`，`Content-Type: multipart/form-data`）→
  :data:`DICTIONARY_MULTIPART_LIMIT`（72 MiB，契约的「完整 multipart ≤72 MiB」）；
- FILE 输入内容上传（`PUT /api/v1/datasources/{id}/file-inputs/{input_id}/content`，
  `Content-Type: application/octet-stream`）→ `dfc.config.FILE_UPLOAD_MAX_BYTES`
  （部署配置，默认 200 MiB）。

判定在 `headers_received()` 里完成：此时 `RequestStartLine` 已给出 method / path，
`Content-Type` 也在 headers 里，所以**一个 body 字节都还没读**就能定上限。判不出来
（异常、路径不认识、Content-Type 不符、上限配成非正数）一律退回默认 8 MiB——闸门只
放宽上面两类入口，绝不因为判定失败而放大其他路由。
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any, Optional

import tornado.httputil
from tornado.httpserver import HTTPServer

from dfc.common.errors import ERR_SPEC
from dfc.common.ids import new_trace_id

log = logging.getLogger(__name__)

#: 契约 §3.2 登记的 413 机器码。
REQUEST_TOO_LARGE_ERR = "common.request_too_large"

JSON_CONTENT_TYPE = "application/json; charset=UTF-8"

#: 已拒绝后还愿意继续「排水」的额外字节预算（上限之上再加 1 MiB）。
#:
#: 排水是为了让 413 能真正到达客户端：客户端往往在发完整个请求体后才读响应，服务端
#: 若提前关 socket，未读数据会触发 RST 把已写出的 413 冲掉（Windows 上实测
#: `ConnectionResetError [WinError 10054]`）。但排水不能无限：超过「上限 + 预算」即断开，
#: 防止一个声明了 100 GiB 的请求把连接和带宽长期占住。
DRAIN_OVERSPEND_BYTES = 1024 * 1024

#: 传给 tornado 自带检查的占位上限：必须远大于任何真实请求体，让 `_read_body` 的
#: `HTTPInputError` 分支永远不触发（真正的闸门在 :class:`_BodyLimitDelegate`）。
#:
#: 为什么不是 `None`：tornado 6.5.7 `HTTP1Connection.__init__` 会把 `None` 回落成
#: `stream.max_buffer_size`（`httpserver.HTTPServer` 默认 100 MiB，
#: `tornado/http1connection.py:139-143`），100 MiB 以上仍会走裸 400。`math.inf` 也不行：
#: 该字段的类型是 `Optional[int]`，`_GzipMessageDelegate` 等处直接做整数比较。
TORNADO_BODY_SIZE_PLACEHOLDER = 2**62

#: 字典文件导入的完整 multipart 请求体上限（契约 §9.10.2：≤72 MiB = 75497472 字节）。
#:
#: 72 MiB 而不是 64 MiB：64 MiB 是**单个 CSV/XLSX** 的上限，multipart 还要留出边界、
#: `options`/文本字段（合计 ≤1 MiB）、分隔符与头部开销。真正 64 MiB 的单文件预算
#: 由 `dfc.services.resource.dictionary` 在解析时核。
DICTIONARY_MULTIPART_LIMIT = 72 * 1024 * 1024

MULTIPART_CONTENT_TYPE = "multipart/form-data"

#: FILE 输入内容上传的媒体类型（`web/src/views/prod/Datasources.vue` 固定发这个）。
FILE_CONTENT_CONTENT_TYPE = "application/octet-stream"

#: 字典文件导入的两个入口（`dfc/web/handlers/ext/resources.py` 的路由）。
DICTIONARY_MULTIPART_PATHS = (
    re.compile(r"/api/v1/resources/from-file"),
    re.compile(r"/api/v1/resources/[^/]+/draft/import"),
)

#: FILE 输入内容上传入口：`PUT /api/v1/datasources/{id}/file-inputs/{input_id}/content`。
FILE_CONTENT_PATH = re.compile(r"/api/v1/datasources/[^/]+/file-inputs/[^/]+/content")


def _request_path(target: str) -> str:
    """去掉 query / fragment，只留路径（`RequestStartLine.path` 可能带 `?a=b`）。"""
    path = target.split("?", 1)[0].split("#", 1)[0]
    return path


def _media_type(content_type: Optional[str]) -> str:
    """`application/octet-stream; charset=...` → `application/octet-stream`（小写）。"""
    return (content_type or "").split(";", 1)[0].strip().lower()


def _configured_file_upload_limit() -> Optional[int]:
    """读 `DFC_FILE_UPLOAD_MAX_BYTES`（`dfc.config.FILE_UPLOAD_MAX_BYTES`，默认 200 MiB）。

    延迟导入 `dfc.config`：本模块被 `dfc.app` 在装配期导入，保持导入面无副作用。
    非正数（0 表示入口关闭）返回 `None`，让闸门退回默认上限而不是放宽。
    """
    from dfc import config

    value = int(getattr(config, "FILE_UPLOAD_MAX_BYTES", 0) or 0)
    return value if value > 0 else None


class BodyLimitPolicy:
    """按「方法 + 路径 + Content-Type」选请求体上限（契约 §3.2 分级表）。

    只认「放宽」不认「收紧」：任何不认识的方法/路径/媒体类型、以及任何小于默认上限的
    配置值，都退回 ``default_limit``（生产是 `dfc.app.MAX_BODY_SIZE` = 8 MiB）。这样
    「判定错误」的失败方向永远是更严的一侧。
    """

    def __init__(
        self,
        *,
        default_limit: int,
        dictionary_multipart_limit: int = DICTIONARY_MULTIPART_LIMIT,
        file_content_limit: Optional[int] = None,
    ) -> None:
        self.default_limit = int(default_limit)
        self.dictionary_multipart_limit = int(dictionary_multipart_limit)
        #: `None` ⇒ 该入口不放宽（未配置 / 配成 0）。
        self.file_content_limit = file_content_limit

    @classmethod
    def from_config(cls, default_limit: int) -> "BodyLimitPolicy":
        """生产用法：FILE 内容上传上限取部署配置 `DFC_FILE_UPLOAD_MAX_BYTES`。"""
        return cls(default_limit=default_limit, file_content_limit=_configured_file_upload_limit())

    def limit_for(self, method: str, target: str, content_type: Optional[str]) -> int:
        """给出这条请求的上限（纯函数，不读 IO）。"""
        verb = (method or "").upper()
        media_type = _media_type(content_type)
        path = _request_path(target or "")
        if (
            verb == "PUT"
            and media_type == FILE_CONTENT_CONTENT_TYPE
            and FILE_CONTENT_PATH.fullmatch(path)
        ):
            return self._file_content_limit()
        if (
            verb == "POST"
            and media_type == MULTIPART_CONTENT_TYPE
            and any(p.fullmatch(path) for p in DICTIONARY_MULTIPART_PATHS)
        ):
            return max(self.default_limit, self.dictionary_multipart_limit)
        return self.default_limit

    def resolve(
        self,
        method: str,
        target: str,
        headers: Optional[tornado.httputil.HTTPHeaders],
    ) -> int:
        """`headers_received()` 用的入口：判定失败按默认上限兜底，绝不放宽。"""
        try:
            content_type = None if headers is None else headers.get("Content-Type")
            limit = int(self.limit_for(method, target, content_type))
        except Exception:  # noqa: BLE001 - 闸门不能因为策略异常而放行大 body
            log.exception("请求体上限判定失败，按默认上限兜底：method=%s path=%s", method, target)
            return self.default_limit
        if limit <= 0:
            log.warning("请求体上限判定为非正数（%s），按默认上限兜底", limit)
            return self.default_limit
        return limit

    def _file_content_limit(self) -> int:
        value = self.file_content_limit
        if value is None or value <= self.default_limit:
            # 未配置或配得比默认还小：不放宽（收紧交给业务层 `file_input.too_large`）。
            return self.default_limit
        return value


def too_large_envelope(trace_id: str) -> dict[str, Any]:
    """413 失败体：与 `dfc/web/handlers/base.py` 的 `write_error` 同形，不泄漏内部细节。"""
    return {
        "code": 413,
        "message": ERR_SPEC[REQUEST_TOO_LARGE_ERR][1],
        "data": None,
        "err": REQUEST_TOO_LARGE_ERR,
        "trace_id": trace_id,
    }


_SECURITY_HEADERS: Optional[dict[str, str]] = None


def _security_headers() -> dict[str, str]:
    """与 API 同源的安全头；延迟导入 `dfc.web.handlers.base` 以免装配期循环导入。"""
    global _SECURITY_HEADERS
    if _SECURITY_HEADERS is None:
        from dfc.web.handlers.base import security_headers

        _SECURITY_HEADERS = security_headers()
    return _SECURITY_HEADERS


def _declared_length(headers: tornado.httputil.HTTPHeaders) -> Optional[int]:
    """解析 `Content-Length`；非法/重复值交给 tornado 自己按 400 处理（本闸门不猜）。"""
    raw = headers.get("Content-Length")
    if raw is None:
        return None
    raw = raw.strip()
    if not raw.isdigit():
        return None
    return int(raw)


class _BodyLimitDelegate(tornado.httputil.HTTPMessageDelegate):
    """包在 tornado 自带 delegate 外层的字节闸门。"""

    def __init__(
        self,
        delegate: tornado.httputil.HTTPMessageDelegate,
        connection: tornado.httputil.HTTPConnection,
        limit: int,
        policy: Optional[BodyLimitPolicy] = None,
    ) -> None:
        self._delegate = delegate
        self._connection = connection
        #: 每次请求在 `headers_received()` 里按 :class:`BodyLimitPolicy` 重算；
        #: 初值/兜底值就是默认上限（生产 8 MiB）。
        self._limit = int(limit)
        self._default_limit = int(limit)
        self._policy = policy
        self._rejected = False
        self._response_finished = False
        self._received = 0
        self._declared: Optional[int] = None

    # ------------------------------------------------------------------
    # HTTPMessageDelegate
    # ------------------------------------------------------------------

    def headers_received(
        self,
        start_line: Any,
        headers: tornado.httputil.HTTPHeaders,
    ) -> Optional[Any]:
        if not isinstance(start_line, tornado.httputil.RequestStartLine):
            # 防御：本闸门只装在服务端；万一收到响应方向的消息就原样放行。
            return self._delegate.headers_received(start_line, headers)
        self._limit = self._default_limit
        if self._policy is not None:
            # 分级判定：此时只有请求行 + 头，body 一个字节都没读。
            self._limit = self._policy.resolve(start_line.method, start_line.path, headers)
        self._declared = _declared_length(headers)
        if self._declared is not None and self._declared > self._limit:
            # 定长且超限：此刻 body 一个字节都没读，直接把 413 写出去。
            # 不把 headers 交给内层 delegate ⇒ 不会构造 `HTTPServerRequest`，
            # 请求永远到不了 handler。
            self._reject(expect_continue=headers.get("Expect") == "100-continue")
            return None
        return self._delegate.headers_received(start_line, headers)

    def data_received(self, chunk: bytes) -> Optional[Any]:
        self._received += len(chunk)
        if self._rejected:
            self._drain()
            return None
        if self._received > self._limit:
            # 只有「没声明 Content-Length」的请求会走到这里（chunked / read-until-close）。
            self._reject(expect_continue=False)
            return None
        return self._delegate.data_received(chunk)

    def finish(self) -> Optional[Any]:
        if self._rejected:
            self._finish_response()
            return None
        return self._delegate.finish()

    def on_connection_close(self) -> None:
        return self._delegate.on_connection_close()

    # ------------------------------------------------------------------
    # 内部
    # ------------------------------------------------------------------

    def _reject(self, *, expect_continue: bool) -> None:
        self._rejected = True
        trace_id = new_trace_id()
        payload = json.dumps(too_large_envelope(trace_id), ensure_ascii=False).encode("utf-8")
        headers = tornado.httputil.HTTPHeaders()
        headers.add("Content-Type", JSON_CONTENT_TYPE)
        headers.add("Content-Length", str(len(payload)))
        headers.add("X-Trace-ID", trace_id)
        headers.add("Cache-Control", "no-store")
        headers.add("Connection", "close")
        for name, value in _security_headers().items():
            headers.add(name, value)
        self._connection.write_headers(
            tornado.httputil.ResponseStartLine("HTTP/1.1", 413, "Request Entity Too Large"),
            headers,
        )
        self._connection.write(payload)
        log.info(
            "请求体超过上限，已回 413：limit=%d declared=%s",
            self._limit,
            self._declared,
        )
        if expect_continue:
            # 客户端在等 100-continue，一个 body 字节都不会再发，立即收尾是安全的；
            # 而且必须现在 finish() 把 `_write_finished` 置真，否则 tornado 会在 413
            # 之后追加一行 `HTTP/1.1 100 (Continue)`（http1connection.py:259-260）。
            self._finish_response()

    def _drain(self) -> None:
        """413 已写出后把剩余 body 读掉并丢弃，避免 RST 冲掉响应（有界）。"""
        if self._received > self._limit + DRAIN_OVERSPEND_BYTES:
            log.warning(
                "请求体超过上限后仍在持续发送，断开连接：limit=%d received=%d",
                self._limit,
                self._received,
            )
            self._connection.close()
            return
        if self._declared is not None and self._received >= self._declared:
            # 定长 body 已全部读掉：在 `_read_finished` 置真之前 finish()，
            # tornado 会把 `_disconnect_on_finish` 置真并在响应写完后干净关闭连接。
            self._finish_response()

    def _finish_response(self) -> None:
        if self._response_finished:
            return
        self._response_finished = True
        self._connection.finish()


class RequestBodyLimitServer(HTTPServer):
    """把请求体上限做成 413 信封的 `HTTPServer`。

    默认上限是构造时传入的 ``body_limit``（生产传 `dfc.app.MAX_BODY_SIZE` = 8 MiB）；
    按路由放宽的规则由 ``policy`` 决定（省略时用 :meth:`BodyLimitPolicy.from_config`
    从部署配置装配）。
    """

    def initialize(
        self,
        application: Any,
        *,
        body_limit: int,
        policy: Optional[BodyLimitPolicy] = None,
        **kwargs: Any,
    ) -> None:
        # tornado 的 `Configurable.__new__` 走 `initialize()` 而不是 `__init__`
        # （`tornado/util.py:242-260`），且 `HTTPServer.__init__` 故意吞掉全部参数，
        # 所以上限只能挂在 `initialize` 上。
        self.body_limit = body_limit
        self.body_limit_policy = policy if policy is not None else BodyLimitPolicy.from_config(body_limit)
        super().initialize(application, **kwargs)

    def start_request(self, server_conn: Any, request_conn: Any) -> Any:
        delegate = super().start_request(server_conn, request_conn)
        return _BodyLimitDelegate(delegate, request_conn, self.body_limit, self.body_limit_policy)
