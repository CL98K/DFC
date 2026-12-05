"""HTTP 请求体闸门的**分级**上限（契约 §3.2 `:89`、§9.10.2 `:1697-1699`、§9.2.1 `:867-890`）。

闸门本体在 `dfc/web/body_limit.py`（`RequestBodyLimitServer` + `_BodyLimitDelegate`），
分级策略是 `BodyLimitPolicy`：

- 默认 8 MiB（`dfc.app.MAX_BODY_SIZE`）——JSON 请求体上限不变，**绝不**放宽其他路由；
- 字典文件导入的两个 multipart 入口 → 72 MiB（`DICTIONARY_MULTIPART_LIMIT`）；
- FILE 内容上传（`PUT .../file-inputs/{id}/content`，`application/octet-stream`）→
  `dfc.config.FILE_UPLOAD_MAX_BYTES`（部署配置，默认 200 MiB）。

本文件钉住两件事：

1. `BodyLimitPolicy.limit_for()` 的判定表（纯函数，不连数据库、不起服务）；
2. 闸门在真实 socket 上的行为：默认上限仍然生效（JSON / 未知路由 8 MiB+1 → 413），
   而字典 multipart 10 MiB 放行、FILE 内容上传超过配置上限 → 413。

为什么在这里自起服务：`tests/integration/test_body_limit.py` 用的是生产装配（真实 PG），
本文件只需要闸门本身，所以用假 handler 起一个最小 tornado app——没有数据库依赖，跑得快，
同时仍然是「真实 HTTP + 真实闸门」，而不是直接调 delegate。
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Mapping, Optional

import pytest
import tornado.httputil
import tornado.web
from tornado.netutil import bind_sockets

from dfc import config
from dfc.services.resource import dictionary as dictionary_service
from dfc.web.body_limit import (
    DICTIONARY_MULTIPART_LIMIT,
    FILE_CONTENT_PATH,
    TORNADO_BODY_SIZE_PLACEHOLDER,
    BodyLimitPolicy,
    RequestBodyLimitServer,
)

DEFAULT_LIMIT = 8 * 1024 * 1024
#: `dfc.app.MAX_BODY_SIZE`：默认上限只能是 8 MiB。
MAX_BODY_SIZE = DEFAULT_LIMIT

DICT_FROM_FILE = "/api/v1/resources/from-file"
DICT_DRAFT_IMPORT = "/api/v1/resources/rid_1/draft/import"
FILE_CONTENT = "/api/v1/datasources/ds_1/file-inputs/in_1/content"

_TOO_LARGE_ERR = "common.request_too_large"


# ----------------------------------------------------------------------
# 1. 判定表（纯函数）
# ----------------------------------------------------------------------


def _policy(file_content_limit: Optional[int] = DEFAULT_LIMIT * 25) -> BodyLimitPolicy:
    return BodyLimitPolicy(default_limit=DEFAULT_LIMIT, file_content_limit=file_content_limit)


def test_json_path_keeps_default_limit() -> None:
    policy = _policy()
    for method, path in (
        ("POST", "/api/v1/auth/login"),
        ("POST", "/api/v1/resources/rid_1/draft/import"),  # JSON 入口不放宽
        ("PUT", "/api/v1/resources/rid_1/draft/rows"),
        ("GET", "/api/v1/resources"),
    ):
        assert policy.limit_for(method, path, "application/json") == DEFAULT_LIMIT, (method, path)
    # 没有 Content-Type 也不能放宽。
    assert policy.limit_for("POST", DICT_FROM_FILE, None) == DEFAULT_LIMIT


def test_dictionary_multipart_entries_get_72mib() -> None:
    policy = _policy()
    assert policy.limit_for("POST", DICT_FROM_FILE, "multipart/form-data; boundary=xyz") == (
        DICTIONARY_MULTIPART_LIMIT
    )
    assert policy.limit_for("POST", DICT_DRAFT_IMPORT, "multipart/form-data") == (
        DICTIONARY_MULTIPART_LIMIT
    )
    # 查询串不影响路径匹配。
    assert policy.limit_for("POST", DICT_FROM_FILE + "?x=1", "multipart/form-data") == (
        DICTIONARY_MULTIPART_LIMIT
    )
    # 大小写/参数化都要认。
    assert policy.limit_for("POST", DICT_FROM_FILE, "Multipart/Form-Data; charset=utf-8") == (
        DICTIONARY_MULTIPART_LIMIT
    )
    # 方法不对（PUT/DELETE）或 Content-Type 不对（JSON / octet-stream）⇒ 默认。
    assert policy.limit_for("PUT", DICT_FROM_FILE, "multipart/form-data") == DEFAULT_LIMIT
    assert policy.limit_for("POST", DICT_FROM_FILE, "application/json") == DEFAULT_LIMIT
    assert policy.limit_for("POST", DICT_FROM_FILE, "application/octet-stream") == DEFAULT_LIMIT
    # 只认这两个入口：别的 multipart 路由不放宽（节点上传、业务块上传等）。
    assert policy.limit_for("POST", "/api/v1/resources/rid_1/draft/export", "multipart/form-data") == (
        DEFAULT_LIMIT
    )
    assert policy.limit_for("POST", "/api/v1/nodes/n1/upload", "multipart/form-data") == DEFAULT_LIMIT


def test_dictionary_limit_matches_contract_bytes() -> None:
    """契约 §9.10.2：完整 multipart ≤72 MiB（75497472），单个 CSV/XLSX ≤64 MiB（67108864）。"""
    assert DICTIONARY_MULTIPART_LIMIT == 75497472 == 72 * 1024 * 1024
    assert dictionary_service.FILE_IMPORT_MAX_BYTES == 67108864 == 64 * 1024 * 1024
    # JSON 入口的字节上限仍然是 8 MiB（不能跟着文件入口一起放大）。
    assert dictionary_service.IMPORT_MAX_BYTES == 8 * 1024 * 1024


def test_file_content_upload_uses_configured_limit() -> None:
    policy = _policy(file_content_limit=200 * 1024 * 1024)
    assert policy.limit_for("PUT", FILE_CONTENT, "application/octet-stream") == 200 * 1024 * 1024
    # 查询串、参数化、大小写都要认。
    assert policy.limit_for("PUT", FILE_CONTENT + "?part=1", "Application/Octet-Stream") == (
        200 * 1024 * 1024
    )
    # 方法不对：GET（下载）不该按上传上限放行。
    assert policy.limit_for("GET", FILE_CONTENT, "application/octet-stream") == DEFAULT_LIMIT
    # Content-Type 不对：不能靠改 Content-Type 绕过 8 MiB 上限。
    assert policy.limit_for("PUT", FILE_CONTENT, "application/json") == DEFAULT_LIMIT
    # 路径形状不对（多一段 / 少一段）。
    assert policy.limit_for("PUT", FILE_CONTENT + "/extra", "application/octet-stream") == (
        DEFAULT_LIMIT
    )
    assert FILE_CONTENT_PATH.fullmatch("/api/v1/datasources/ds_1/file-inputs/in_1/content")


def test_file_content_limit_never_tightens_default() -> None:
    """部署把 FILE 上限配成比 8 MiB 更小时，闸门不收紧（收紧是业务层 `file_input.too_large`）。"""
    assert _policy(file_content_limit=1024).limit_for(
        "PUT", FILE_CONTENT, "application/octet-stream"
    ) == DEFAULT_LIMIT
    # 0 / 未配置（None）⇒ 不放宽。
    assert _policy(file_content_limit=0).limit_for(
        "PUT", FILE_CONTENT, "application/octet-stream"
    ) == DEFAULT_LIMIT
    assert _policy(file_content_limit=None).limit_for(
        "PUT", FILE_CONTENT, "application/octet-stream"
    ) == DEFAULT_LIMIT


def test_policy_reads_file_upload_limit_from_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "FILE_UPLOAD_MAX_BYTES", 300 * 1024 * 1024, raising=False)
    policy = BodyLimitPolicy.from_config(MAX_BODY_SIZE)
    assert policy.limit_for("PUT", FILE_CONTENT, "application/octet-stream") == 300 * 1024 * 1024
    monkeypatch.setattr(config, "FILE_UPLOAD_MAX_BYTES", 0, raising=False)
    assert BodyLimitPolicy.from_config(MAX_BODY_SIZE).limit_for(
        "PUT", FILE_CONTENT, "application/octet-stream"
    ) == DEFAULT_LIMIT


def test_resolve_falls_back_to_default_on_error() -> None:
    """判定炸了（畸形 headers / 畸形目标）必须退回 8 MiB，不能因此放大。"""

    class _BrokenHeaders:
        def get(self, name: str, default: Any = None) -> Any:
            raise RuntimeError("boom")

    policy = _policy()
    assert policy.resolve("PUT", FILE_CONTENT, _BrokenHeaders()) == DEFAULT_LIMIT  # type: ignore[arg-type]
    assert policy.resolve("POST", DICT_FROM_FILE, _BrokenHeaders()) == DEFAULT_LIMIT  # type: ignore[arg-type]
    assert policy.resolve("POST", None, tornado.httputil.HTTPHeaders()) == DEFAULT_LIMIT  # type: ignore[arg-type]
    # 正常路径仍然生效。
    headers = tornado.httputil.HTTPHeaders({"Content-Type": "multipart/form-data; boundary=b"})
    assert policy.resolve("POST", DICT_FROM_FILE, headers) == DICTIONARY_MULTIPART_LIMIT


# ----------------------------------------------------------------------
# 2. 真实 socket：闸门分级行为
# ----------------------------------------------------------------------


class _EchoHandler(tornado.web.RequestHandler):
    """假端点：只把「收到了多少字节」写回去，证明请求真的穿过了闸门。"""

    def post(self, *args: str) -> None:
        self.write(self._echo())

    def put(self, *args: str) -> None:
        self.write(self._echo())

    def get(self, *args: str) -> None:
        self.write(self._echo())

    def _echo(self) -> dict[str, Any]:
        return {
            "path": self.request.path,
            "bytes": len(self.request.body or b""),
            "content_type": self.request.headers.get("Content-Type"),
        }


_FAKE_APP = tornado.web.Application(
    [
        (r"/api/v1/resources/from-file", _EchoHandler),
        (r"/api/v1/resources/([^/]+)/draft/import", _EchoHandler),
        (r"/api/v1/datasources/([^/]+)/file-inputs/([^/]+)/content", _EchoHandler),
        (r"/api/v1/auth/login", _EchoHandler),
    ]
)


@asynccontextmanager
async def _gated_server(policy: Optional[BodyLimitPolicy] = None) -> AsyncIterator[tuple[str, int]]:
    server = RequestBodyLimitServer(
        _FAKE_APP,
        body_limit=MAX_BODY_SIZE,
        policy=policy,
        max_body_size=TORNADO_BODY_SIZE_PLACEHOLDER,
    )
    sockets = bind_sockets(0, address="127.0.0.1")
    server.add_sockets(sockets)
    port = sockets[0].getsockname()[1]
    try:
        yield "127.0.0.1", port
    finally:
        server.stop()


async def _read_response(reader: asyncio.StreamReader) -> tuple[int, dict[str, str], bytes]:
    head = b""
    while b"\r\n\r\n" not in head:
        chunk = await reader.read(4096)
        assert chunk, f"连接在响应头之前就断了：{head[:300]!r}"
        head += chunk
    head, _, rest = head.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = int(lines[0].split(b" ")[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, _, value = line.decode("latin-1").partition(":")
        headers[name.strip().lower()] = value.strip()
    length = int(headers.get("content-length", "0"))
    body = rest
    while len(body) < length:
        chunk = await reader.read(length - len(body))
        assert chunk, f"响应体被截断：{len(body)}/{length}"
        body += chunk
    return status, headers, body[:length]


async def _request(
    host: str,
    port: int,
    method: str,
    path: str,
    *,
    headers: Optional[Mapping[str, str]] = None,
    body: bytes = b"",
    send_body: bool = True,
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection(host, port)
    try:
        lines = [f"{method} {path} HTTP/1.1", f"Host: {host}:{port}", "Connection: close"]
        for name, value in (headers or {}).items():
            lines.append(f"{name}: {value}")
        writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1"))
        if send_body and body:
            writer.write(body)
        await writer.drain()
        return await asyncio.wait_for(_read_response(reader), timeout=timeout)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:  # pragma: no cover - 服务端已关闭
            pass


def _assert_413(status: int, headers: Mapping[str, str], body: bytes) -> None:
    assert status == 413, (status, body[:300])
    envelope = json.loads(body.decode("utf-8"))
    assert envelope["err"] == _TOO_LARGE_ERR, envelope
    assert envelope["code"] == 413, envelope
    assert envelope["data"] is None, envelope
    assert headers.get("x-trace-id") == envelope["trace_id"], headers
    assert headers.get("connection") == "close", headers


def _run(coro: Any) -> None:
    asyncio.run(coro)


def test_gate_declares_8mib_plus_one_json_413() -> None:
    """JSON 请求体 8 MiB + 1：声明长度就回 413（一个 body 字节都没读）。"""

    async def scenario() -> None:
        async with _gated_server() as (host, port):
            status, headers, body = await _request(
                host,
                port,
                "POST",
                "/api/v1/auth/login",
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(MAX_BODY_SIZE + 1),
                },
                send_body=False,
            )
            _assert_413(status, headers, body)

    _run(scenario())


def test_gate_unknown_route_8mib_plus_one_413() -> None:
    """未知路由沿用默认 8 MiB：不能靠「随便找个路径」把上限放大。"""

    async def scenario() -> None:
        async with _gated_server() as (host, port):
            status, headers, body = await _request(
                host,
                port,
                "POST",
                "/api/v1/does-not-exist",
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(MAX_BODY_SIZE + 1),
                },
                send_body=False,
            )
            _assert_413(status, headers, body)
            # 同一路径、8 MiB 以内：闸门放行（走到 tornado 的 404，而不是 413）。
            status2, _, body2 = await _request(
                host,
                port,
                "POST",
                "/api/v1/does-not-exist",
                headers={"Content-Type": "application/json"},
                body=b"{}",
            )
            assert status2 == 404, (status2, body2[:200])

    _run(scenario())


def _multipart_body(total_bytes: int, boundary: str = "BoUnDaRy") -> bytes:
    """拼一个**语法合法**的 multipart 请求体，总长正好 `total_bytes`。

    假端点的 `_echo()` 会读 `request.body`，tornado 那时才解析 multipart，
    所以这里的请求体必须是合法的（要有结束边界），否则拿到的是 400 而不是闸门行为。
    """
    head = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="big.csv"\r\n'
        "Content-Type: text/csv\r\n\r\n"
    ).encode("ascii")
    tail = f"\r\n--{boundary}--\r\n".encode("ascii")
    filler = total_bytes - len(head) - len(tail)
    assert filler > MAX_BODY_SIZE, filler
    return head + b"x" * filler + tail


def test_gate_dictionary_multipart_10mib_passes() -> None:
    """字典 multipart 声明并发送 10 MiB：旧实现（全局 8 MiB）会 413，现在必须放行。"""

    async def scenario() -> None:
        payload = _multipart_body(10 * 1024 * 1024)
        assert len(payload) > MAX_BODY_SIZE
        async with _gated_server() as (host, port):
            for path in (DICT_FROM_FILE, DICT_DRAFT_IMPORT):
                status, headers, body = await _request(
                    host,
                    port,
                    "POST",
                    path,
                    headers={
                        "Content-Type": "multipart/form-data; boundary=BoUnDaRy",
                        "Content-Length": str(len(payload)),
                    },
                    body=payload,
                )
                assert status == 200, (path, status, body[:300])
                echoed = json.loads(body.decode("utf-8"))
                assert echoed["bytes"] == len(payload), echoed
                assert echoed["path"] == path, echoed

    _run(scenario())


def test_gate_dictionary_multipart_over_72mib_413() -> None:
    """字典入口放宽到 72 MiB，但不是无限：72 MiB + 1 仍然 413。"""

    async def scenario() -> None:
        async with _gated_server() as (host, port):
            status, headers, body = await _request(
                host,
                port,
                "POST",
                DICT_FROM_FILE,
                headers={
                    "Content-Type": "multipart/form-data; boundary=BoUnDaRy",
                    "Content-Length": str(DICTIONARY_MULTIPART_LIMIT + 1),
                },
                send_body=False,
            )
            _assert_413(status, headers, body)

    _run(scenario())


def test_gate_file_content_over_configured_limit_413() -> None:
    """FILE 内容上传：声明 > `DFC_FILE_UPLOAD_MAX_BYTES`（默认 200 MiB）→ 413。"""

    async def scenario() -> None:
        configured = config.FILE_UPLOAD_MAX_BYTES
        assert configured == 200 * 1024 * 1024, configured
        async with _gated_server() as (host, port):
            status, headers, body = await _request(
                host,
                port,
                "PUT",
                FILE_CONTENT,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(configured + 1),
                },
                send_body=False,
            )
            _assert_413(status, headers, body)

    _run(scenario())


def test_gate_file_content_above_default_passes() -> None:
    """FILE 内容上传超过 8 MiB 但不超过配置上限：放行（旧实现在这里就被砍了）。"""

    async def scenario() -> None:
        configured = 12 * 1024 * 1024
        policy = BodyLimitPolicy(default_limit=MAX_BODY_SIZE, file_content_limit=configured)
        payload = b"y" * (configured - 1024)
        assert len(payload) > MAX_BODY_SIZE
        async with _gated_server(policy) as (host, port):
            status, headers, body = await _request(
                host,
                port,
                "PUT",
                FILE_CONTENT,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(len(payload)),
                },
                body=payload,
            )
            assert status == 200, (status, body[:300])
            assert json.loads(body.decode("utf-8"))["bytes"] == len(payload)

    _run(scenario())
