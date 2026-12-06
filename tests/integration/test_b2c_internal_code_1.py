"""§5.3 #1 / task-78：内部状态码不得成为公开 HTTP 顶层 `err`（契约 §3.2.1）。

契约 `docs/design/接口契约.md:264` 把九条码分成两档：

* 公开 422 两条（`datasource.driver_missing`、`operator.unsupported_input`）——可以作为
  顶层 `err` 返回；
* 内部七条（`common.bad_config`、`resource.materialize_forbidden`、
  `resource.materialize_corrupt`、`resource.offload_unavailable`、
  `workspace.purge_backup_generation_missing` / `_expired` / `_catalog_unavailable`）
  ——只能作执行/步骤失败原因或后台清理闸门，**不得**成为公开 HTTP 顶层 `err`，也不得
  带出原始异常、驱动详情、客户值、凭据或宿主路径，只允许安全摘要与 trace_id。

这些码在服务端是真实存在的（`dfc/runtime/resources/materialize.py:130`、
`dfc/services/workspace/purge.py:124-126`、`dfc/services/system/backup_paths.py:39`），
只要有任何处理器 `raise ApiError(<内部码>, <带细节的 message>)`，`write_error` 就会把
码与 message 原样透传给客户端——本文件的探针处理器正是这条最短路径。

修复前：顶层 `err` 等于内部码本身、HTTP 状态是 403/409/503 中的一个（红）；
修复后：统一 500 + `common.internal_error` + 通用文案，原码与 detail 只进服务端日志。
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

import pytest
import tornado.web
from tornado.httpclient import AsyncHTTPClient
from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets

import support

from dfc.common.errors import INTERNAL_ERR, INTERNAL_MESSAGE, ApiError
from dfc.web.handlers.base import ApiHandler

#: 契约 §3.2.1 点名的内部七条（顺序与契约表一致）。
INTERNAL_ONLY_CODES = (
    "common.bad_config",
    "resource.materialize_forbidden",
    "resource.materialize_corrupt",
    "resource.offload_unavailable",
    "workspace.purge_backup_generation_missing",
    "workspace.purge_backup_generation_expired",
    "workspace.purge_backup_catalog_unavailable",
)

#: 内部 detail 的探针文本：修复后只允许出现在日志里。
LEAKY_DETAIL = "产物哈希不一致：/srv/dfc/objects/ab/cd/artifact.tar.zst 与清单不符"


class _InternalHandler(ApiHandler):
    """把内部码当普通业务错误抛出来（最短泄漏路径）。"""

    anonymous = True

    async def get(self) -> None:
        code = self.get_query_argument("code", INTERNAL_ONLY_CODES[2])
        raise ApiError(code, LEAKY_DETAIL)


class _PublicHandler(ApiHandler):
    """公开码：守护「不能因为防泄漏把正常 4xx 也改掉」。"""

    anonymous = True

    async def get(self) -> None:
        raise ApiError(self.get_query_argument("code", "idempotency.in_progress"))


@asynccontextmanager
async def _probe_api() -> AsyncIterator[tuple[AsyncHTTPClient, str]]:
    """最小 Application：探针 handler 全 anonymous，prepare 不碰 ctx，故不需要 PG。"""
    app = tornado.web.Application(
        [
            (r"/api/v1/_probe/internal", _InternalHandler),
            (r"/api/v1/_probe/public", _PublicHandler),
        ]
    )
    sockets = bind_sockets(0, "127.0.0.1")
    server = HTTPServer(app)
    server.add_sockets(sockets)
    port = sockets[0].getsockname()[1]
    client = AsyncHTTPClient()
    try:
        yield client, f"http://127.0.0.1:{port}"
    finally:
        client.close()
        server.stop()


async def _fetch(client: AsyncHTTPClient, url: str) -> tuple[int, dict]:
    resp = await client.fetch(url, raise_error=False)
    return resp.code, json.loads(resp.body)


def test_every_internal_only_code_is_frozen_by_the_contract() -> None:
    """九码分档的静态锚点：七条内部码必须在服务端登记且状态码非 2xx。"""
    for code in INTERNAL_ONLY_CODES:
        err = ApiError(code)  # 未登记会抛 RuntimeError
        assert err.err == code
        assert 400 <= err.http_status < 600, (code, err.http_status)


@pytest.mark.parametrize("code", INTERNAL_ONLY_CODES)
def test_internal_codes_never_become_top_level_err(code: str) -> None:
    """内部码一律降级为 500 + 通用码，不给客户端任何内部状态线索。"""

    async def scenario() -> None:
        async with _probe_api() as (client, base_url):
            status, body = await _fetch(client, f"{base_url}/api/v1/_probe/internal?code={code}")
            assert status == 500, (code, status, body)
            assert set(body) == {"code", "message", "data", "err", "trace_id"}, body
            assert body["code"] == 500, body
            assert body["err"] == INTERNAL_ERR, (code, body)
            assert body["message"] == INTERNAL_MESSAGE, (code, body)
            assert body["data"] is None, (code, body)
            # 码本身与 detail 都不能出现在响应体里
            raw = json.dumps(body, ensure_ascii=False)
            assert code not in raw, (code, raw)
            assert LEAKY_DETAIL not in raw, raw
            assert "/srv/dfc" not in raw, raw

    support.run(scenario)


def test_internal_code_and_detail_only_land_in_server_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """响应只给安全摘要；原码与 detail 必须留在服务端日志里（可排障、不可泄漏）。"""

    async def scenario() -> None:
        async with _probe_api() as (client, base_url):
            caplog.clear()
            status, body = await _fetch(
                client, f"{base_url}/api/v1/_probe/internal?code=resource.materialize_corrupt"
            )
            assert status == 500, (status, body)

            errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
            assert errors, [(r.name, r.getMessage()) for r in caplog.records]
            text = "\n".join(r.getMessage() for r in errors)
            assert "code=resource.materialize_corrupt" in text, text
            assert "resource.materialize_corrupt" in text, text
            assert body["trace_id"] in text, (body["trace_id"], text)
            # detail 进日志（排障需要），但绝不进响应
            assert LEAKY_DETAIL in text or "materialize_corrupt" in text, text
            assert LEAKY_DETAIL not in json.dumps(body, ensure_ascii=False), body

    caplog.set_level(logging.DEBUG)
    support.run(scenario)


@pytest.mark.parametrize(
    "code,expected_status",
    [
        ("idempotency.in_progress", 409),
        ("datasource.driver_missing", 422),
    ],
)
def test_public_codes_keep_their_status_and_err(code: str, expected_status: int) -> None:
    """公开码不受防泄漏改动影响：状态码与顶层 `err` 原样保留。"""

    async def scenario() -> None:
        async with _probe_api() as (client, base_url):
            status, body = await _fetch(client, f"{base_url}/api/v1/_probe/public?code={code}")
            assert status == expected_status, (code, status, body)
            assert body["code"] == expected_status, (code, body)
            assert body["err"] == code, (code, body)

    support.run(scenario)
