"""step 子进程 ↔ worker 父进程的帧协议（§8.12 帧格式）。

为什么复用 §8.12 的信封而不是自造二进制格式：父进程↔子进程的帧和浏览器↔ws 端点的帧，
本质都是「进程边界上的一次性结构化消息」，统一成 `{"type","id","ts","data"}`、单帧
≤64KB、ts 走 `%Y-%m-%d %H:%M:%S`，运维只需要认一套帧格式；契约 §9.5 把 step 的
logs/chunks 面按 type 派发，正好与之一一对应。

父进程 → 子进程有：`stop`（取消意图）、`store_result`（对 `store_call` 的应答，
§3.6.3 的 `PREPARED_ACK` 走它）。子进程 → 父进程有：
`hello`（自检报告）、`progress`（每提交一个块）、`done`（终态结果）、`error`（致命错误）、
`store_call`（请父进程代执行一次持久化，子进程自己不连 PG，§2.2/附录 D.1）。

`store_call`/`store_result` 的一次问答就是 §3.6.3 的 PREPARE → PREPARED_ACK：子进程
发完请求就阻塞等应答，父进程落库成功才回 `ok:true`；父进程报错或管道断开时子进程必须
失败，不许跳过。大块 payload（`bytes`）**不进帧**（单帧 ≤64KB），走 spool 文件，
帧里只放路径 + 摘要 + 长度，见 `dfc/runtime/step/remote_store.py`。
"""

from __future__ import annotations

import logging
from typing import Any

from dfc.common import jsonx, timeutil

log = logging.getLogger("dfc.runtime.worker.ipc")

#: §8.12：单帧上限 64KB，超限必须拒绝而不是硬塞（超了 ws 侧是 close(1009)）
MAX_FRAME_BYTES = 64 * 1024

FRAME_HELLO = "hello"
FRAME_PROGRESS = "progress"
FRAME_DONE = "done"
FRAME_ERROR = "error"
FRAME_STOP = "stop"
FRAME_ACK = "ack"
#: 子 → 父：请父进程代执行一次持久化（§3.6.3 PREPARE）
FRAME_STORE_CALL = "store_call"
#: 父 → 子：`store_call` 的应答（§3.6.3 PREPARED_ACK）
FRAME_STORE_RESULT = "store_result"
#: 子 → 父：`lookup` 算子要查一次维表（C.2.4.3：算子不做 IO，解析器在连库的父进程侧）
FRAME_LOOKUP_CALL = "lookup_call"
#: 父 → 子：`lookup_call` 的应答；`ok:false` 时带 `kind`（`lookup_*`）而不是空行集
FRAME_LOOKUP_RESULT = "lookup_result"


class FrameError(ValueError):
    """帧不合法（超长、不是对象、type 缺失）。"""


def make_frame(type_: str, data: Any = None, *, id_: str = "", ts: str = "") -> dict[str, Any]:
    """构造一帧；`ts` 留空则取当前时间（§8.12 服务端→客户端必须带 ts）。"""
    return {
        "type": str(type_),
        "id": str(id_ or ""),
        "ts": ts or timeutil.fmt(),
        "data": {} if data is None else data,
    }


def encode_frame(frame: dict[str, Any]) -> bytes:
    """编码成规范 JSON 字节；长度超限直接报错，不做截断。"""
    raw = jsonx.canonical_bytes(frame)
    if len(raw) > MAX_FRAME_BYTES:
        raise FrameError(f"帧超过 {MAX_FRAME_BYTES} 字节上限（{len(raw)} 字节，type={frame.get('type')}）")
    return raw


def decode_frame(raw: bytes) -> dict[str, Any]:
    """解码并做最小校验：必须是带 `type` 的 JSON 对象。"""
    if len(raw) > MAX_FRAME_BYTES:
        raise FrameError(f"帧超过 {MAX_FRAME_BYTES} 字节上限（{len(raw)} 字节）")
    value = jsonx.loads_strict(raw)
    if not isinstance(value, dict):
        raise FrameError("帧必须是 JSON 对象")
    if not value.get("type"):
        raise FrameError("帧缺少 type 字段")
    value.setdefault("id", "")
    value.setdefault("ts", "")
    value.setdefault("data", {})
    return value


def send_frame(conn: Any, frame: dict[str, Any]) -> None:
    """把一帧写进 `multiprocessing.Pipe` 的一端。"""
    conn.send_bytes(encode_frame(frame))


def recv_frame(conn: Any) -> dict[str, Any] | None:
    """读一帧；对端已关闭（EOFError/OSError）时返回 None。"""
    try:
        raw = conn.recv_bytes()
    except (EOFError, OSError):
        return None
    return decode_frame(raw)
