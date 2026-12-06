"""B4：总线 EOF 识别（R10）。

审查发现（`docs/impl/full-repository-audit-2026-12-06.md` §12 R10）：发布侧
（`runner._publish_source_block`）把块类型写在 `chunk_kind` 头里，而两个后端判 EOF 时
读的是 `kind` —— 于是 EOF 序号永远登记不上，`follow=True` 的消费循环永不结束、
`eof()` 永远 False，下游只能靠超时失败。这不是「本地后端的小毛病」，NATS 后端同样
用 `kind` 判 EOF 并写 KV。

用例分两层：
1. 语义层：`protocol.is_eof_message()` 认 `chunk_kind`（发布侧真正写的键），并兼容
   历史的 `kind`；
2. 行为层：`LocalBus` 收到 `chunk_kind=EOF` 的消息后，`consume(follow=True)` 必须
   自己结束、`eof()` 必须为真（修复前这里会一直挂着）。
"""

from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator

from dfc.common import rowschema
from dfc.runtime.connectors.base import CHUNK_KIND_DATA, CHUNK_KIND_EOF, ENCODING_VERSION, payload_blob, payload_digest
from dfc.runtime.step.runner import (
    HDR_CHUNK_ID,
    HDR_ENCODING,
    HDR_KIND,
    HDR_ORDINAL,
    HDR_PARTITION,
    HDR_SHA256,
)
from dfc.runtime.transport.local_backend import LocalBus
from dfc.runtime.transport.protocol import is_eof_message, subject_for
from support import run

_EXECUTION = "exec-b4-r10"
_SUBJECT = subject_for(_EXECUTION, "step-up", "out")
_GROUP = "step-down-out"


def _schema() -> rowschema.RowSchema:
    return rowschema.RowSchema.from_platform_schema([{"name": "i", "type": "int"}])


def _data_headers(blob: bytes) -> dict[str, Any]:
    return {
        HDR_KIND: CHUNK_KIND_DATA,
        HDR_CHUNK_ID: "up-000000",
        HDR_ORDINAL: "0",
        HDR_ENCODING: ENCODING_VERSION,
        HDR_SHA256: payload_digest(blob),
        HDR_PARTITION: "__single__",
    }


def _eof_headers() -> dict[str, Any]:
    return {HDR_KIND: CHUNK_KIND_EOF, HDR_CHUNK_ID: "up-eof", HDR_PARTITION: "__single__"}


def test_is_eof_message_reads_runner_header() -> None:
    """发布侧写的键是 `chunk_kind`；判 EOF 必须认它。"""
    assert is_eof_message(_eof_headers()) is True
    assert is_eof_message(_data_headers(b"\x00")) is False


def test_is_eof_message_tolerates_legacy_kind() -> None:
    """历史消息里是 `kind`：读旧数据仍要认，不能让老消息永远等不到 EOF。"""
    assert is_eof_message({"kind": "EOF"}) is True
    assert is_eof_message({"kind": "DATA"}) is False
    assert is_eof_message(None) is False


def test_local_bus_follow_consume_terminates_at_eof(tmp_path: Any) -> None:
    """`follow=True` 的消费必须在 EOF 处结束（修复前会一直挂着直到超时）。"""
    blob = payload_blob([{"i": 1}], _schema())

    async def scenario() -> None:
        bus = LocalBus(tmp_path, warn=False)
        await bus.provision(_EXECUTION, [_SUBJECT])
        await bus.publish(_SUBJECT, blob, headers=_data_headers(blob))
        await bus.publish(_SUBJECT, b"", headers=_eof_headers())

        seen: list[int] = []

        async def drain() -> None:
            async for seq, _payload, _headers in bus.consume(
                _SUBJECT, _GROUP, follow=True, idle_timeout=0.02
            ):
                seen.append(int(seq))

        await asyncio.wait_for(drain(), timeout=5)
        assert seen == [1, 2], "消费腿没有在 EOF 处结束（R10）"

    run(scenario)


def test_local_bus_eof_reports_true_after_consuming(tmp_path: Any) -> None:
    """消费到 EOF 之后 `eof()` 必须为真（修复前永远是 False）。"""
    blob = payload_blob([{"i": 2}], _schema())

    async def scenario() -> None:
        bus = LocalBus(tmp_path, warn=False)
        await bus.provision(_EXECUTION, [_SUBJECT])
        await bus.publish(_SUBJECT, blob, headers=_data_headers(blob))
        await bus.publish(_SUBJECT, b"", headers=_eof_headers())

        async def drain() -> None:
            async for _seq, _payload, _headers in bus.consume(
                _SUBJECT, _GROUP, follow=True, idle_timeout=0.02
            ):
                pass

        await asyncio.wait_for(drain(), timeout=5)
        assert await bus.eof(_SUBJECT, _GROUP) is True

    run(scenario)
