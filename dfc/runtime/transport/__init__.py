"""块传输（chunk transport）：执行面唯一的数据通路（架构设计 §8.2 / §8.4）。

对外只暴露三件事：`Bus` 协议、`TransportError`、`build_bus`。具体后端按 `DFC_BUS` 选：
`nats` 走 JetStream（生产）、`local` 走本机文件日志（单机开发/测试）。
"""

from __future__ import annotations

from dfc.runtime.transport.factory import build_bus, bus_kind
from dfc.runtime.transport.protocol import (
    MAX_CONTROL_LINE_BYTES,
    MAX_HEADER_BYTES,
    MAX_PAYLOAD_BYTES,
    MAX_WIRE_MESSAGE_BYTES,
    SUBJECT_ROOT,
    Bus,
    BusManifest,
    TransportError,
    check_wire_budget,
    decode_headers,
    durable_name,
    encode_headers,
    header_block_bytes,
    parse_subject,
    stream_name,
    subject_for,
    validate_wire_budget,
    verify_backend_limit,
    wire_bytes,
)

__all__ = [
    "Bus",
    "BusManifest",
    "TransportError",
    "build_bus",
    "bus_kind",
    "subject_for",
    "parse_subject",
    "stream_name",
    "durable_name",
    "encode_headers",
    "decode_headers",
    "SUBJECT_ROOT",
    "MAX_PAYLOAD_BYTES",
    "MAX_HEADER_BYTES",
    # wire 预算：冻结上限（`max_wire_message_bytes`）与它的核验工具。
    "MAX_CONTROL_LINE_BYTES",
    "MAX_WIRE_MESSAGE_BYTES",
    "header_block_bytes",
    "wire_bytes",
    "check_wire_budget",
    "validate_wire_budget",
    "verify_backend_limit",
]