"""标识生成：业务主键用「前缀 + 十六进制」，追踪号用随机串。"""

from __future__ import annotations

import secrets


def new_id(prefix: str, size: int = 12) -> str:
    """生成带前缀的随机标识，例如 `u1f2c…`、`r9ab0…`。"""
    return f"{prefix}{secrets.token_hex(size // 2)}"


def new_trace_id() -> str:
    """请求追踪号（32 位十六进制），写入响应头 `X-Trace-ID` 与失败体。"""
    return secrets.token_hex(16)
