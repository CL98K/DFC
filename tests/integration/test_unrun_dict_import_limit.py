"""UNRUN R1（台账 §4.2「真实超大文件上传与 413 分档」）——补测：两个上限的**恰好边界**。

契约口径（`docs/design/测试与验收.md:249`）：字典文件导入有两个互不相同的上限——

- 单文件字节 ≤ 64 MiB（`dfc/services/resource/dictionary.py:100 FILE_IMPORT_MAX_BYTES`），
  超出回 `dictionary.import_too_large`（服务层 413，`limit="bytes"`）；
- 完整 multipart 请求体 ≤ 72 MiB（`dfc/web/body_limit.py:82 DICTIONARY_MULTIPART_LIMIT`），
  超出回 `common.request_too_large`（请求闸门 413，只凭 Content-Length 判定）。

已有覆盖（`tests/integration/test_body_limit_graded.py`）只钉了「10 MiB 能建库」与
「声明 72 MiB + 1 → 413」。本文件补齐**恰好边界**这一档：

1. 文件恰好 64 MiB（67 108 864 B，10 000 行）→ 201，`row_count` 与草稿版本正确；
2. 同一份文件 +1 字节（67 108 865 B）→ 请求闸门放行（因为它 < 72 MiB）、服务层 413
   `dictionary.import_too_large`，且回 `max_bytes=64 MiB`；
3. 声明 Content-Length = 72 MiB + 1 → 请求闸门 413 `common.request_too_large`。

1 与 2 的对照同时证明了「分档」本身：同样是超限，超的是**文件**上限就落到业务错误码，
超的是**请求体**上限就落到传输层错误码，两者不会互相吞掉。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `migrated_dsn` 整文件跳过。
"""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import support
from tornado.httpclient import AsyncHTTPClient
from tornado.netutil import bind_sockets

from dfc.app import make_app, make_http_server
from dfc.context import AppContext
from dfc.store.pg import Database
from dfc.web.body_limit import DICTIONARY_MULTIPART_LIMIT

#: 与实现同一口径的常量（断言为字面值，防止实现悄悄改小/改大）。
FILE_LIMIT = 64 * 1024 * 1024
REQUEST_LIMIT = 72 * 1024 * 1024
MAX_ROWS = 10000

DEFAULT_WORKSPACE = "ws_test"


def _mount_ext_routes(monkeypatch: Any) -> None:
    """ext 资源路由不在默认 `dfc.app.ROUTES` 里，必须在 `make_app()` 之前补上。"""
    import dfc.app as app_module
    from dfc.web.handlers.ext import resources as resource_handlers

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in resource_handlers.ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


@asynccontextmanager
async def _running_api(dsn: str) -> AsyncIterator[support.Api]:
    """生产同一份装配 + 真实 TCP（随机端口）。"""
    db = Database(dsn, name="dfc-test-unrun-dict-limit", min_size=1, max_size=2)
    await db.open()
    client = AsyncHTTPClient()
    server = make_http_server(make_app(AppContext(db=db, keyring=support.KEYRING)))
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


def _csv_of_size(target: int) -> bytes:
    """造一份**恰好** `target` 字节的合法 CSV：10 000 行，`code` 唯一（自动唯一键）。

    行数（10 000）、列数（2）、单值长度（< 65 536）都在导入上限之内——唯一被推到
    边界的只有「文件字节数」本身，这样 413 只可能来自字节上限。
    """
    header = "code,note\n"
    rows = MAX_ROWS
    prefix = 8  # "r000001," 的长度
    tail = 1  # "\n"
    # 先按固定 note 长度铺满，再把差值全部加到最后一行的 note 上（仍远小于 65 536）。
    base_note = (target - len(header) - rows * (prefix + tail)) // rows
    assert base_note > 0, base_note
    lines = [f"r{index:06d},{'x' * base_note}\n" for index in range(1, rows + 1)]
    total = len(header) + sum(len(line) for line in lines)
    delta = target - total
    assert delta >= 0, delta
    assert base_note + delta < 65536, (base_note, delta)
    lines[-1] = f"r{rows:06d},{'y' * (base_note + delta)}\n"
    payload = (header + "".join(lines)).encode("utf-8")
    assert len(payload) == target, (len(payload), target)
    return payload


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
    body = b"".join(chunks)
    # 请求体 = 文件字节 + multipart 头尾；断言它确实落在 72 MiB 之内，
    # 否则下面「服务层 413」就会被传输层抢答，对照实验失去意义。
    assert len(body) <= REQUEST_LIMIT, (len(body), REQUEST_LIMIT)
    response = await api._client.fetch(
        api.base_url + "/api/v1/resources/from-file",
        method="POST",
        body=body,
        headers={
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {token}",
            "Idempotency-Key": _key(),
        },
        allow_nonstandard_methods=True,
        raise_error=False,
        request_timeout=300.0,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    return response.code, (json.loads(raw) if raw else None)


async def _raw_head_status(host: str, port: int, content_length: int, *, timeout: float = 30.0) -> tuple[int, Any]:
    """只发请求头（带声明的 Content-Length）读回响应：验证闸门「读正文之前」就判定。"""
    head = (
        "POST /api/v1/resources/from-file HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Content-Type: multipart/form-data; boundary=BoUnDaRy\r\n"
        f"Content-Length: {content_length}\r\n"
        "Connection: close\r\n\r\n"
    )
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
        status = int(head_bytes.split(b"\r\n", 1)[0].split(b" ")[1])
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
        text = body.decode("utf-8", "replace")
        return status, (json.loads(text) if text else None)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:  # pragma: no cover - 服务端已断开
            pass


# --------------------------------------------------------------------------- #
# 1. 恰好 64 MiB：必须建库成功（上限是「大于」才拒）
# --------------------------------------------------------------------------- #
async def _scenario_exactly_64mib_accepted(api: support.Api) -> None:
    assert FILE_LIMIT == 64 * 1024 * 1024 and REQUEST_LIMIT == DICTIONARY_MULTIPART_LIMIT == 72 * 1024 * 1024
    token = await api.ready_token()
    payload = _csv_of_size(FILE_LIMIT)
    status, body = await _upload_dictionary(
        api,
        token,
        fields={
            "workspace_id": DEFAULT_WORKSPACE,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "恰好64MiB字典",
        },
        payload=payload,
        filename="exact64mib.csv",
    )
    assert status == 201, (status, body if not isinstance(body, dict) else body)
    data = body["data"]
    assert data["name"] == "恰好64MiB字典", data
    assert data["row_count"] == MAX_ROWS, data["row_count"]
    assert data["draft_revision"] == 2, data["draft_revision"]
    assert [item["field_id"] for item in data["schema"]["fields"]] == ["c1", "c2"], data["schema"]
    assert data["unique_key"] == ["c1"], data["unique_key"]


# --------------------------------------------------------------------------- #
# 2. 恰好 64 MiB + 1：闸门放行、服务层 413 `dictionary.import_too_large`
# --------------------------------------------------------------------------- #
async def _scenario_64mib_plus_one_rejected(api: support.Api) -> None:
    token = await api.ready_token()
    payload = _csv_of_size(FILE_LIMIT + 1)
    assert len(payload) == FILE_LIMIT + 1
    status, body = await _upload_dictionary(
        api,
        token,
        fields={
            "workspace_id": DEFAULT_WORKSPACE,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "超1字节字典",
        },
        payload=payload,
        filename="over64mib.csv",
    )
    assert status == 413, (status, body)
    assert body["err"] == "dictionary.import_too_large", body
    assert body["code"] == 413, body
    assert body["data"]["max_bytes"] == FILE_LIMIT, body["data"]
    assert body["data"]["limit"] == "bytes", body["data"]


# --------------------------------------------------------------------------- #
# 3. 请求体恰好 72 MiB + 1：传输层 413 `common.request_too_large`
# --------------------------------------------------------------------------- #
async def _scenario_request_72mib_plus_one_rejected(api: support.Api) -> None:
    host, _, port_text = api.base_url.partition("://")[2].partition(":")
    status, body = await _raw_head_status(host, int(port_text), REQUEST_LIMIT + 1)
    assert status == 413, (status, body)
    assert body["err"] == "common.request_too_large", body
    assert body["code"] == 413, body


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_dictionary_import_accepts_exactly_64mib(api_db: str, monkeypatch: Any) -> None:
    _mount_ext_routes(monkeypatch)

    async def _main() -> None:
        async with _running_api(api_db) as api:
            await _scenario_exactly_64mib_accepted(api)

    support.run(_main)


def test_dictionary_import_rejects_64mib_plus_one_byte(api_db: str, monkeypatch: Any) -> None:
    _mount_ext_routes(monkeypatch)

    async def _main() -> None:
        async with _running_api(api_db) as api:
            await _scenario_64mib_plus_one_rejected(api)

    support.run(_main)


def test_dictionary_multipart_rejects_72mib_plus_one_byte(api_db: str, monkeypatch: Any) -> None:
    _mount_ext_routes(monkeypatch)

    async def _main() -> None:
        async with _running_api(api_db) as api:
            await _scenario_request_72mib_plus_one_rejected(api)

    support.run(_main)
