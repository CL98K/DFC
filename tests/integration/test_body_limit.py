"""HTTP 请求体上限：超过 8 MiB 必须回 413 + 安全错误信封（D-242 / 契约 §3.2）。

闸门在 `dfc/web/body_limit.py`（`RequestBodyLimitServer` + `_BodyLimitDelegate`），由
`dfc/app.py` 的 `make_http_server()` 装配到生产监听上。它刻意关掉 tornado 自带的
`max_body_size` 检查：那条分支只写 ``HTTP/1.1 400 Bad Request`` 空响应再断连
（`tornado/http1connection.py:298-304`），既不是契约要求的 413
（`docs/design/接口契约.md:87`），客户端也拿不到 `common.request_too_large` 机器码
（`:1678` 明确「400 空体/断连不是合法替代」）。

本文件钉住四件事：

1. 生产配置确实把上限从 tornado 手里拿走（`MAX_BODY_SIZE` 是唯一权威，占位值远大于它）；
2. 恰好 8 MiB 放行：声明的 `Content-Length` 与 chunked 两条路径都走到业务层（返回 401
   业务信封），而不是被闸门拦下；
3. 8 MiB + 1 拒绝：声明长度与 chunked 都返回 413 信封，且信封字段与 `write_error`
   同形、不泄漏内部细节；
4. 不带请求体的端点（`GET /healthz`）不受影响。

为什么本文件自己起服务器：`tests/support.py::running_api` 用裸 `HTTPServer(...)` 装配
（共享夹具不在本卡写域内），经它观察不到闸门。这里用**生产同一个** `make_http_server`
装配，既验证闸门行为，也验证生产装配本身。
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import AsyncIterator
from urllib.parse import urlsplit

from tornado.httpclient import AsyncHTTPClient
from tornado.netutil import bind_sockets

import support

from dfc.app import (
    HTTP_SERVER_KWARGS,
    MAX_BODY_SIZE,
    make_app,
    make_http_server,
)
from dfc.context import AppContext
from dfc.store.pg import Database
from dfc.web.body_limit import TORNADO_BODY_SIZE_PLACEHOLDER, RequestBodyLimitServer

#: 无副作用的写端点：口令错只会得到 401，不建任何东西。
_LOGIN_PATH = "/auth/login"
#: 原始 socket 直接发请求行，需要带 `/api/v1` 前缀。
_LOGIN_FULL_PATH = "/api/v1" + _LOGIN_PATH

#: 413 信封的消息文案（契约 `common.request_too_large`）。
_TOO_LARGE_MESSAGE = "请求体超过允许上限"


def _padded_login_body(total_bytes: int) -> dict:
    """拼一个序列化后**精确** `total_bytes` 字节的登录请求体。"""
    skeleton = json.dumps({"account": support.ADMIN_ACCOUNT, "password": ""}).encode("utf-8")
    pad = total_bytes - len(skeleton)
    assert pad > 0, total_bytes
    body = {"account": support.ADMIN_ACCOUNT, "password": "x" * pad}
    assert len(json.dumps(body).encode("utf-8")) == total_bytes
    return body


def _login_body_bytes(total_bytes: int) -> bytes:
    payload = json.dumps(_padded_login_body(total_bytes), ensure_ascii=False).encode("utf-8")
    assert len(payload) == total_bytes, (len(payload), total_bytes)
    return payload


@asynccontextmanager
async def _running_gated_api(dsn: str) -> AsyncIterator[support.Api]:
    """按生产同一份装配起一个真实 HTTP 服务（随机端口）。"""
    db = Database(dsn, name="dfc-test-body-limit", min_size=1, max_size=2)
    await db.open()
    client = AsyncHTTPClient()
    server = make_http_server(make_app(AppContext(db=db, keyring=support.KEYRING)))
    # 生产装配本身也要被钉住：闸门值只能来自 MAX_BODY_SIZE，且必须是带闸门的服务器。
    assert isinstance(server, RequestBodyLimitServer), type(server)
    assert server.body_limit == MAX_BODY_SIZE, server.body_limit
    sockets = bind_sockets(0, address="127.0.0.1")
    server.add_sockets(sockets)
    port = sockets[0].getsockname()[1]
    try:
        yield support.Api(f"http://127.0.0.1:{port}", client)
    finally:
        client.close()
        server.stop()
        await db.close()


def _gate_is_wired() -> None:
    """上限只经 HTTP 服务器传参，且 tornado 自带的裸 400 检查必须让位。"""
    assert MAX_BODY_SIZE == 8 * 1024 * 1024, MAX_BODY_SIZE
    # 占位值远大于上限 ⇒ tornado 的 `_read_body` 永远不会先抛 `HTTPInputError`
    # （它只会写 400 空响应），413 才能由我们的 delegate 写出去。
    assert HTTP_SERVER_KWARGS == {"max_body_size": TORNADO_BODY_SIZE_PLACEHOLDER}, (
        HTTP_SERVER_KWARGS
    )
    assert TORNADO_BODY_SIZE_PLACEHOLDER > MAX_BODY_SIZE * 1024, TORNADO_BODY_SIZE_PLACEHOLDER


async def _scenario_production_listen_shape() -> None:
    """生产监听路径必须真的能起来：tornado 6.5 的 `TCPServer.listen()` 不收 `ssl_options`
    （它只走 `HTTPServer.initialize()`），把它透传给 `listen()` 会直接 `TypeError` 让 API
    无法启动。这里用与 `serve()` 相同的调用形状钉住。"""
    server = make_http_server(make_app(), ssl_options=None)
    try:
        server.listen(0, "127.0.0.1")
    finally:
        server.stop()


def _assert_safe_413(status: int, headers: dict[str, str], body: bytes) -> None:
    """413 响应必须是 `common.request_too_large` 的安全信封，且不泄漏内部细节。"""
    assert status == 413, (status, body[:300])
    assert headers["content-type"].startswith("application/json"), headers
    assert int(headers["content-length"]) == len(body), (headers, len(body))
    envelope = json.loads(body.decode("utf-8"))
    assert set(envelope) == {"code", "message", "data", "err", "trace_id"}, envelope
    assert envelope["code"] == 413, envelope
    assert envelope["err"] == "common.request_too_large", envelope
    assert envelope["message"] == _TOO_LARGE_MESSAGE, envelope
    assert envelope["data"] is None, envelope
    trace_id = envelope["trace_id"]
    assert isinstance(trace_id, str) and len(trace_id) == 32, trace_id
    assert headers.get("x-trace-id") == trace_id, (headers, trace_id)
    assert headers.get("connection") == "close", headers
    text = body.decode("utf-8")
    for leak in ("Traceback", "tornado", "dfc/", ".py"):
        assert leak not in text, (leak, text)


def _host_port(api: support.Api) -> tuple[str, int]:
    parsed = urlsplit(api.base_url)
    assert parsed.hostname is not None and parsed.port is not None, api.base_url
    return parsed.hostname, parsed.port


def _parse_raw_response(raw: bytes) -> tuple[int, dict[str, str], bytes]:
    head, sep, body = raw.partition(b"\r\n\r\n")
    assert sep, raw[:300]
    lines = head.split(b"\r\n")
    status = int(lines[0].split(b" ")[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, _, value = line.decode("latin-1").partition(":")
        headers[name.strip().lower()] = value.strip()
    return status, headers, body


async def _post_chunked(host: str, port: int, path: str, body: bytes, *, chunk_size: int = 65536) -> tuple[int, dict[str, str], bytes]:
    """用原始连接发 chunked 请求（`AsyncHTTPClient` 总是带 `Content-Length`）。

    带 `Connection: close`，这样服务端收尾后关闭连接，客户端可以安全地读到 EOF。
    """
    reader, writer = await asyncio.open_connection(host, port)
    try:
        writer.write(
            (
                f"POST {path} HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                "Content-Type: application/json\r\n"
                "Transfer-Encoding: chunked\r\n"
                "Connection: close\r\n"
                "\r\n"
            ).encode("ascii")
        )
        for start in range(0, len(body), chunk_size):
            piece = body[start : start + chunk_size]
            writer.write(f"{len(piece):x}\r\n".encode("ascii") + piece + b"\r\n")
            await writer.drain()
        writer.write(b"0\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:  # pragma: no cover - 已被服务端关闭
            pass
    return _parse_raw_response(raw)


async def _scenario_exactly_limit_passes(api: support.Api) -> None:
    # (a) 声明 Content-Length == 8 MiB：闸门放行，业务层给 401 信封。
    body = _login_body_bytes(MAX_BODY_SIZE)
    response = await api.post(_LOGIN_PATH, body=json.loads(body))
    assert response.status == 401, (response.status, response.raw[:300])
    assert response.err == "auth.bad_credentials", response.raw[:300]

    # (b) chunked 累计 == 8 MiB：同样放行。
    host, port = _host_port(api)
    status, headers, raw = await _post_chunked(host, port, _LOGIN_FULL_PATH, body)
    assert status == 401, (status, raw[:300])
    assert json.loads(raw.decode("utf-8"))["err"] == "auth.bad_credentials", raw[:300]
    assert headers["content-type"].startswith("application/json"), headers


async def _scenario_declared_over_limit_returns_413(api: support.Api) -> None:
    body = _padded_login_body(MAX_BODY_SIZE + 1)
    # 关键回归：以前这里会抛 ConnectionResetError（服务端还在收 body 就断连，RST 冲掉
    # 响应），或拿到 400 空体。现在必须拿到 413 信封——没有任何 except 兜底。
    response = await api.post(_LOGIN_PATH, body=body)
    _assert_safe_413(
        response.status,
        {name.lower(): value for name, value in response.headers.items()},
        response.raw.encode("utf-8"),
    )


async def _scenario_chunked_over_limit_returns_413(api: support.Api) -> None:
    host, port = _host_port(api)
    # 8 MiB + 1 字节；服务端在第 129 个 chunk 上越限，之后把剩余字节排水后收尾。
    status, headers, raw = await _post_chunked(host, port, _LOGIN_FULL_PATH, b"x" * (MAX_BODY_SIZE + 1))
    _assert_safe_413(status, headers, raw)


async def _scenario_bodyless_endpoint_unaffected(api: support.Api) -> None:
    health = await api.get("/healthz", path_prefix="")
    assert health.status == 200, health.raw
    # `/healthz` 是运维原始 JSON（`dfc/web/handlers/health.py:106`），不走业务信封，
    # 所以 `Response.data` 为 None，只能读原文。
    assert json.loads(health.raw)["ok"] is True, health.raw


def test_gate_is_wired_from_production_config() -> None:
    _gate_is_wired()


def test_production_listen_shape_works() -> None:
    support.run(_scenario_production_listen_shape)


def test_body_at_limit_is_accepted(api_db) -> None:
    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_exactly_limit_passes(api)

    support.run(_main)


def test_declared_over_limit_returns_413(api_db) -> None:
    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_declared_over_limit_returns_413(api)

    support.run(_main)


def test_chunked_over_limit_returns_413(api_db) -> None:
    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_chunked_over_limit_returns_413(api)

    support.run(_main)


def test_bodyless_endpoint_unaffected(api_db) -> None:
    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_bodyless_endpoint_unaffected(api)

    support.run(_main)
