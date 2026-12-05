"""业务拒绝的日志级别：`ApiError` 单行 INFO/WARNING，真异常才 ERROR + 堆栈（task-37）。

背景：`ApiHandler` 之前沿用 Tornado 默认的 `log_exception`，而业务拒绝（404 空间不存在、
400 参数非法、401 未登录、409 空间非空、503 依赖未就绪……）在处理器里是 `raise ApiError`，
Tornado 于是在 `_handle_request_exception` 里先写一条
``tornado.application Uncaught exception <METHOD> <path>`` + 完整 Traceback（level=ERROR），
再由 `write_error` 把状态码改回 4xx。响应本身正确，但日志把「正常业务结果」记成「未捕获
异常」，线上 540KB 的 api.log 里 141 条 ERROR 全是这种噪声，真正的服务端故障被淹没
（设计 `docs/design/可观测性.md:49`：ERROR 只留给「终局失败/人工介入」）。

本文件钉住三件事，且**不碰**响应契约（信封/状态码/错误码由 `write_error` 决定，这里只
断言日志与既有契约一致）：

1. 真实处理器上的 404/400/401 业务拒绝：不产生任何 ERROR 记录，只产生一条
   `dfc.web.handlers.base` 的 INFO 摘要（method/path/status/err/trace_id，无 Traceback）；
2. 服务端侧可恢复的业务错误（503 `common.not_ready`）记 WARNING，仍不是 ERROR；
3. 人为抛出的 `RuntimeError`（真 500）仍走 Tornado 默认路径：ERROR + 完整堆栈，
   保证修复没有把真故障一起静音。

第 2、3 条用最小 `Application` 起一个不依赖 PG 的探针服务：只想验证 `log_exception`
的分支，不需要拉起整套 API；第 1 条用 `support.running_api` 走真实处理器与真实 PG。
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

from dfc.common.errors import INTERNAL_MESSAGE, ApiError
from dfc.web.handlers.base import ApiHandler

#: 摘要行的固定前缀（`ApiHandler.log_exception` 里的格式串）。
SUMMARY_PREFIX = "业务拒绝"
HANDLER_LOGGER = "dfc.web.handlers.base"


# --------------------------------------------------------------------------- 探针服务


class _BoomHandler(ApiHandler):
    """人为抛 `RuntimeError`：真 500 必须仍以 ERROR + 堆栈落日志。"""

    anonymous = True

    async def get(self) -> None:
        raise RuntimeError("boom: 真 500 的回归探针")


class _NotReadyHandler(ApiHandler):
    """服务端侧的业务错误（503）：可恢复，记 WARNING，不记 ERROR。"""

    anonymous = True

    async def get(self) -> None:
        raise ApiError("common.not_ready")


@asynccontextmanager
async def _probe_api() -> AsyncIterator[tuple[AsyncHTTPClient, str]]:
    """最小 Application（settings 无 `dfc`；探针 handler 全 anonymous，prepare 不碰 ctx）。"""
    app = tornado.web.Application(
        [
            (r"/api/v1/_probe/boom", _BoomHandler),
            (r"/api/v1/_probe/not-ready", _NotReadyHandler),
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


async def _assert_rejection(
    api: support.Api,
    caplog: pytest.LogCaptureFixture,
    method: str,
    path: str,
    *,
    token: str | None,
    expected_status: int,
    expected_err: str,
) -> support.Response:
    """发一次业务拒绝：先断言响应契约不变，再断言日志只有一条 INFO 摘要。"""
    caplog.clear()
    resp = await api.request(method, path, token=token)
    assert resp.status == expected_status, (resp.status, resp.json)
    assert resp.json["code"] == expected_status, resp.json
    assert resp.json["err"] == expected_err, resp.json
    assert resp.json["data"] is None, resp.json
    assert resp.header_trace_id == resp.json["trace_id"], resp.json

    noisy = [
        record
        for record in caplog.records
        if record.levelno >= logging.ERROR
    ]
    assert not noisy, (
        f"{method} {path}（{expected_status} {expected_err}）不应产生 ERROR 日志，实际："
        + repr([(r.name, r.getMessage()) for r in noisy])
    )

    summaries = [
        record
        for record in caplog.records
        if record.name == HANDLER_LOGGER
        and record.levelno == logging.INFO
        and SUMMARY_PREFIX in record.getMessage()
    ]
    assert len(summaries) == 1, [r.getMessage() for r in caplog.records]
    record = summaries[0]
    # 关键回归点：单行摘要不得携带异常元组，否则格式化时还是会打 Traceback。
    assert record.exc_info is None, record.exc_info
    text = record.getMessage()
    assert "\n" not in text, text
    # 摘要只记路径、不记 query（`docs/design/可观测性.md` §3：URL 只记路由模板，
    # 本实现至少要去掉 query，避免 `?token=`/`?date=` 之类参数进日志）。
    bare_path, _, query = path.partition("?")
    full_path = f"/api/v1{bare_path}"
    for field in (
        f"{method} {full_path}",
        f"status={expected_status}",
        f"err={expected_err}",
        f"trace_id={resp.header_trace_id}",
    ):
        assert field in text, (field, text)
    if query:
        assert query not in text, (query, text)
    return resp


async def _business_rejections_are_quiet(api: support.Api, caplog: pytest.LogCaptureFixture) -> None:
    token = await api.ready_token()

    # 404 workspace.not_found：服务层 scope 校验失败（历史噪声最多的一条）
    await _assert_rejection(
        api,
        caplog,
        "GET",
        "/workspaces/ws_doesnotexist",
        token=token,
        expected_status=404,
        expected_err="workspace.not_found",
    )
    # 400 common.bad_param：查询参数非法（`?date=2026-1-5` 不是契约写法）
    await _assert_rejection(
        api,
        caplog,
        "GET",
        "/overview?date=2026-1-5",
        token=token,
        expected_status=400,
        expected_err="common.bad_param",
    )
    # 401 auth.required：`prepare()` 认证闸门
    await _assert_rejection(
        api,
        caplog,
        "GET",
        "/auth/me",
        token=None,
        expected_status=401,
        expected_err="auth.required",
    )


def test_business_rejection_logs_info_without_traceback(
    api_db: str, caplog: pytest.LogCaptureFixture
) -> None:
    """真实处理器 + 真实 PG：404/400/401 不产生 ERROR，只产生单行 INFO 摘要。"""
    caplog.set_level(logging.DEBUG)

    async def scenario() -> None:
        async with support.running_api(api_db) as api:
            await _business_rejections_are_quiet(api, caplog)

    support.run(scenario)


# --------------------------------------------------------------------------- 503


def test_server_side_api_error_is_warning(caplog: pytest.LogCaptureFixture) -> None:
    """5xx 的 `ApiError`（503 not_ready）记 WARNING 单行：可恢复，不是 ERROR。

    注意 `tornado.access` 按 Tornado 约定把**任何** 5xx 记成单行 ERROR（无堆栈），
    与本卡要修的 `tornado.application Uncaught exception` + Traceback 是两回事；
    这条既有行为不在本卡范围（真 500 同样依赖它），断言只看应用侧日志。
    """

    async def scenario() -> None:
        async with _probe_api() as (client, base_url):
            caplog.clear()
            resp = await client.fetch(
                f"{base_url}/api/v1/_probe/not-ready", raise_error=False
            )
            body = json.loads(resp.body)
            assert resp.code == 503, (resp.code, body)
            assert body["err"] == "common.not_ready", body
            assert body["code"] == 503, body

            # 只看应用侧日志：`tornado.access` 的 5xx→ERROR 是 Tornado 既有约定（单行无堆栈）。
            noisy = [
                r
                for r in caplog.records
                if r.levelno >= logging.ERROR and r.name != "tornado.access"
            ]
            assert not noisy, [(r.name, r.getMessage()) for r in noisy]

            warnings = [
                r
                for r in caplog.records
                if r.name == HANDLER_LOGGER
                and r.levelno == logging.WARNING
                and SUMMARY_PREFIX in r.getMessage()
            ]
            assert len(warnings) == 1, [r.getMessage() for r in caplog.records]
            record = warnings[0]
            assert record.exc_info is None, record.exc_info
            text = record.getMessage()
            assert "GET /api/v1/_probe/not-ready" in text, text
            assert "status=503" in text, text
            assert "err=common.not_ready" in text, text
            assert f"trace_id={resp.headers['X-Trace-ID']}" in text, text

    caplog.set_level(logging.DEBUG)
    support.run(scenario)


# --------------------------------------------------------------------------- 真 500


def test_unhandled_exception_still_logs_error_with_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """`RuntimeError` 必须仍走 Tornado 默认：ERROR + 完整堆栈（不能被静音）。"""

    async def scenario() -> None:
        async with _probe_api() as (client, base_url):
            caplog.clear()
            resp = await client.fetch(f"{base_url}/api/v1/_probe/boom", raise_error=False)
            body = json.loads(resp.body)
            # 响应契约不变：500 + 安全信封，不泄漏异常文本
            assert resp.code == 500, (resp.code, body)
            assert set(body) == {"code", "message", "data", "err", "trace_id"}, body
            assert body["err"] == "common.internal_error", body
            assert body["message"] == INTERNAL_MESSAGE, body
            assert body["data"] is None, body
            assert "boom" not in body["message"], body

            errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
            stacked = [r for r in errors if r.exc_info is not None]
            assert stacked, [(r.name, r.getMessage()) for r in caplog.records]
            record = stacked[0]
            assert record.exc_info[0] is RuntimeError, record.exc_info
            formatted = logging.Formatter().formatException(record.exc_info)
            assert "RuntimeError: boom" in formatted, formatted
            assert "Traceback (most recent call last)" in formatted, formatted

    caplog.set_level(logging.DEBUG)
    support.run(scenario)
