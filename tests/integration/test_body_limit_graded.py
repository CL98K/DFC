"""请求体分级上限的端到端验收（真实 PostgreSQL + 真实 TCP + 生产同一份装配）。

分级规则（契约 §3.2 `:89`、§9.10.2 `:1697-1699`、§9.2.1 `:867-890`）：

- 普通 JSON 请求体仍是 8 MiB（`dfc.app.MAX_BODY_SIZE`），本文件不改它；
- 字典文件导入的两个 multipart 入口 → 72 MiB（`DICTIONARY_MULTIPART_LIMIT`）；
- FILE 内容上传（`PUT .../file-inputs/{id}/content`，`application/octet-stream`）→
  `dfc.config.FILE_UPLOAD_MAX_BYTES`（部署配置，默认 200 MiB）。

为什么单独成文件：`tests/integration/test_body_limit.py` 钉的是「8 MiB 这个默认值」，
`tests/unit/test_body_limit.py` 用假端点钉判定表；这里只回答一个问题——**分级上限在
生产装配上真的生效吗**：9.x MiB 的 CSV 能建出字典（旧实现在 8 MiB 处就 413），
9 MiB 的 FILE 内容能上传完（旧实现同样被砍），而闸门对字典入口仍然是**有界**的。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import support
from tornado.httpclient import AsyncHTTPClient
from tornado.netutil import bind_sockets

from dfc import config
from dfc.app import MAX_BODY_SIZE, make_app, make_http_server
from dfc.context import AppContext
from dfc.store.pg import Database
from dfc.web.body_limit import DICTIONARY_MULTIPART_LIMIT, RequestBodyLimitServer

DEFAULT_WORKSPACE = "ws_test"

#: 旧实现的全局上限：所有「超过 8 MiB 仍然成功」的断言都以此为基线。
OLD_GLOBAL_LIMIT = 8 * 1024 * 1024


def _mount_ext_routes(monkeypatch: Any) -> None:
    """ext 资源路由不在 `dfc.app.ROUTES` 的默认表里（按功能挂载），这里补上。

    必须在 `make_app()` 之前生效——`make_app` 在调用时读取 `app_module.ROUTES`。
    """
    import dfc.app as app_module
    from dfc.web.handlers.ext import resources as resource_handlers

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in resource_handlers.ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


@asynccontextmanager
async def _running_gated_api(dsn: str) -> AsyncIterator[support.Api]:
    """按生产同一份装配起真实 HTTP 服务（随机端口），并钉住闸门接线。"""
    db = Database(dsn, name="dfc-test-body-limit-graded", min_size=1, max_size=2)
    await db.open()
    client = AsyncHTTPClient()
    server = make_http_server(make_app(AppContext(db=db, keyring=support.KEYRING)))
    assert isinstance(server, RequestBodyLimitServer), type(server)
    # 默认上限只能来自 MAX_BODY_SIZE，FILE 上限只能来自部署配置。
    assert server.body_limit == MAX_BODY_SIZE == OLD_GLOBAL_LIMIT, server.body_limit
    assert server.body_limit_policy.file_content_limit == config.FILE_UPLOAD_MAX_BYTES, (
        server.body_limit_policy.file_content_limit,
        config.FILE_UPLOAD_MAX_BYTES,
    )
    assert DICTIONARY_MULTIPART_LIMIT == 72 * 1024 * 1024, DICTIONARY_MULTIPART_LIMIT
    sockets = bind_sockets(0, address="127.0.0.1")
    server.add_sockets(sockets)
    port = sockets[0].getsockname()[1]
    try:
        yield support.Api(f"http://127.0.0.1:{port}", client)
    finally:
        client.close()
        server.stop()
        await db.close()


def _key() -> str:
    return str(uuid.uuid4())


def _big_csv(target_bytes: int) -> bytes:
    """造一份 >8 MiB 的合法 CSV：`code` 唯一（自动成为唯一键），`note` 撑体积。

    受 `IMPORT_MAX_ROWS`（10000 行）与 `max_cells`（1e6）约束，这里用 2 KB 的 note，
    约 5200 行即可到 10 MiB 级别：行数、单元格数都远低于上限。
    """
    header = "code,note\n"
    value = "x" * 2000
    parts = [header]
    size = len(header)
    index = 0
    while size < target_bytes:
        index += 1
        line = f"r{index:06d},{value}\n"
        parts.append(line)
        size += len(line)
    assert index <= 10000, index
    assert size > OLD_GLOBAL_LIMIT, size
    return "".join(parts).encode("utf-8")


async def _upload_dictionary(
    api: support.Api, token: str, *, fields: dict[str, str], payload: bytes, filename: str
) -> tuple[int, Any]:
    """multipart/form-data 上传建字典（`support.Api` 只发 JSON，这里走底层 client）。"""
    boundary = f"----dfc{_key().replace('-', '')}"
    chunks: list[bytes] = []
    for field, value in fields.items():
        chunks.extend(
            [
                f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"\r\n\r\n'.encode(),
                str(value).encode("utf-8"),
                b"\r\n",
            ]
        )
    chunks.extend(
        [
            (
                f'--{boundary}\r\nContent-Disposition: form-data; name="file";'
                f' filename="{filename}"\r\nContent-Type: application/octet-stream\r\n\r\n'
            ).encode(),
            payload,
            b"\r\n",
            f"--{boundary}--\r\n".encode(),
        ]
    )
    response = await api._client.fetch(
        api.base_url + "/api/v1/resources/from-file",
        method="POST",
        body=b"".join(chunks),
        headers={
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {token}",
            "Idempotency-Key": _key(),
        },
        allow_nonstandard_methods=True,
        raise_error=False,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    return response.code, (json.loads(raw) if raw else None)


async def _raw_request(host: str, port: int, head: str, *, timeout: float = 30.0) -> tuple[int, bytes]:
    """只发请求头（带声明的 Content-Length）读回响应：用来验证「读到正文之前就判定」。

    按响应的 `Content-Length` 读完就停：闸门回 413 后仍在等客户端把声明的正文发完
    （排水逻辑），读到 EOF 会一直等到超时。
    """
    reader, writer = await asyncio.open_connection(host, port)
    try:
        writer.write(head.encode("latin-1"))
        await writer.drain()
        raw = b""
        while b"\r\n\r\n" not in raw:
            chunk = await asyncio.wait_for(reader.read(4096), timeout)
            assert chunk, raw[:300]
            raw += chunk
        head_bytes, _, body = raw.partition(b"\r\n\r\n")
        status_line = head_bytes.split(b"\r\n", 1)[0]
        status = int(status_line.split(b" ")[1])
        length = None
        for line in head_bytes.split(b"\r\n")[1:]:
            name, _, value = line.decode("latin-1").partition(":")
            if name.strip().lower() == "content-length":
                length = int(value.strip())
        if length is not None:
            while len(body) < length:
                chunk = await asyncio.wait_for(reader.read(length - len(body)), timeout)
                assert chunk, body[:300]
                body += chunk
            body = body[:length]
        return status, head_bytes + b"\r\n\r\n" + body
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:  # pragma: no cover - 服务端已断开
            pass


# --------------------------------------------------------------------------- #
# 1. 字典 multipart：10 MiB 级别必须能建出字典（旧实现 413）
# --------------------------------------------------------------------------- #
async def _scenario_dictionary_csv_above_8mib(api: support.Api) -> None:
    token = await api.ready_token()
    payload = _big_csv(10 * 1024 * 1024)
    assert len(payload) > OLD_GLOBAL_LIMIT, len(payload)
    # 单文件 64 MiB 上限之内（契约 §9.10.2）。
    assert len(payload) < 64 * 1024 * 1024, len(payload)

    status, data = await _upload_dictionary(
        api,
        token,
        fields={
            "workspace_id": DEFAULT_WORKSPACE,
            "name": "大文件字典",
            "category_id": support.TEST_CATEGORY_ID,
        },
        payload=payload,
        filename="big.csv",
    )
    assert status == 201, (status, data)
    data = data["data"]
    assert data["name"] == "大文件字典", data
    expected_rows = payload.count(b"\n") - 1
    assert data["row_count"] == expected_rows, (data["row_count"], expected_rows)
    assert data["draft_revision"] == 2, data
    assert [item["field_id"] for item in data["schema"]["fields"]] == ["c1", "c2"], data["schema"]
    assert data["unique_key"] == ["c1"], data["unique_key"]


# --------------------------------------------------------------------------- #
# 2. FILE 内容上传：9 MiB 必须能被闸门放行并流式落盘（旧实现 413/断开）
# --------------------------------------------------------------------------- #
async def _scenario_file_content_above_8mib(api: support.Api) -> None:
    token = await api.ready_token()
    created = await api.post(
        "/datasources",
        token=token,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "大文件落地区",
            "type": "file",
            "config": {},
            "remark": "FILE",
        },
    )
    assert created.status == 201, created.raw
    ds_id = created.data["id"]

    payload = b"x" * (9 * 1024 * 1024)
    assert len(payload) > OLD_GLOBAL_LIMIT
    assert len(payload) <= config.FILE_UPLOAD_MAX_BYTES
    digest = hashlib.sha256(payload).hexdigest()

    pending = await api.post(
        f"/datasources/{ds_id}/file-inputs",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={
            "filename": "big.bin",
            "byte_size": len(payload),
            "sha256": digest,
            "format": "csv",
            "compression": "none",
            "parse_options": {},
        },
    )
    assert pending.status == 201, pending.raw
    input_id = pending.data["input_id"]

    uploaded = await api._client.fetch(
        api.base_url + f"/api/v1/datasources/{ds_id}/file-inputs/{input_id}/content",
        method="PUT",
        body=payload,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/octet-stream",
            "Authorization": "Bearer " + token,
        },
        allow_nonstandard_methods=True,
        raise_error=False,
    )
    raw = uploaded.body.decode("utf-8", "replace") if uploaded.body else ""
    parsed = json.loads(raw) if raw else None
    assert uploaded.code == 200, (uploaded.code, raw[:300])
    assert parsed["data"]["state"] == "uploaded", parsed
    assert parsed["data"]["byte_size"] == len(payload), parsed
    assert parsed["data"]["sha256"] == digest, parsed


# --------------------------------------------------------------------------- #
# 3. 放宽是有界的：字典入口声明 72 MiB + 1 仍然 413（只凭请求头判定，不读正文）
# --------------------------------------------------------------------------- #
async def _scenario_dictionary_over_72mib_still_413(api: support.Api) -> None:
    host, _, port_text = api.base_url.partition("://")[2].partition(":")
    port = int(port_text)
    head = (
        "POST /api/v1/resources/from-file HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Content-Type: multipart/form-data; boundary=BoUnDaRy\r\n"
        f"Content-Length: {DICTIONARY_MULTIPART_LIMIT + 1}\r\n"
        "Connection: close\r\n\r\n"
    )
    status, raw = await _raw_request(host, port, head)
    assert status == 413, (status, raw[:300])
    body = raw.split(b"\r\n\r\n", 1)[1]
    envelope = json.loads(body.decode("utf-8"))
    assert envelope["err"] == "common.request_too_large", envelope
    assert envelope["code"] == 413, envelope
    assert b"Traceback" not in raw and b".py" not in raw, raw[:300]


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_dictionary_from_file_accepts_csv_above_8mib(api_db: str, monkeypatch) -> None:
    _mount_ext_routes(monkeypatch)

    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_dictionary_csv_above_8mib(api)

    support.run(_main)


def test_file_content_upload_accepts_bytes_above_8mib(api_db: str, monkeypatch) -> None:
    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_file_content_above_8mib(api)

    support.run(_main)


def test_dictionary_multipart_still_bounded_by_72mib(api_db: str, monkeypatch) -> None:
    _mount_ext_routes(monkeypatch)

    async def _main() -> None:
        async with _running_gated_api(api_db) as api:
            await _scenario_dictionary_over_72mib_still_413(api)

    support.run(_main)
