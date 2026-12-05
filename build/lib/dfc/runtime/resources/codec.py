"""资源快照的编解码（§3.2 资源快照格式）。

设计定死的一条：**一个版本一份快照，`pickle` protocol 5 的 `list[dict]`，直接存
`dfc_resource_version.payload`（BYTEA，超长由 TOAST 自动外置）**；不存原始文件。
理由（§3.2）：编码、分隔符、类型推断、列序在入库那一刻就定死了，后面无论哪个
worker 装载都得到同一份数据；如果把原始 CSV/JSON 存进去，每次装载都要重新推断
类型，一旦推断规则改了，同一个 `resource_version_id` 会算出两种结果，血缘就断了。

为什么每行键要排序：哈希定版靠 `sha256(payload)`（§3.2「哈希定版 resource_version_id」）。
psycopg 返回的 dict 键序取决于 SELECT 列序，两次刷新只要列序变了就会产生不同字节，
于是「数据没变却多了个新版本」。排序键让 payload 只取决于内容。
"""

from __future__ import annotations

import hashlib
import pickle
from dataclasses import dataclass
from typing import Any, Iterable, Sequence

FORMAT_VERSION = 1
PICKLE_PROTOCOL = 5


class CodecError(RuntimeError):
    """快照字节无法解释成 `list[dict]`。"""


@dataclass(frozen=True)
class Snapshot:
    """一份待定版的快照字节与它的账目字段（字段名与 `dfc_resource_version` 对齐）。"""

    payload: bytes
    sha256: str
    size_bytes: int
    row_count: int
    columns: tuple[str, ...]

    def to_json(self) -> dict[str, Any]:
        return {
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "row_count": self.row_count,
            "columns": list(self.columns),
            "format_version": FORMAT_VERSION,
        }


def encode(rows: Iterable[dict[str, Any]]) -> bytes:
    """把行序列化成规范字节：键排序、protocol 5、不做额外压缩。"""
    normalised = [{str(key): row[key] for key in sorted(row)} for row in rows]
    return pickle.dumps(normalised, protocol=PICKLE_PROTOCOL)


def decode(payload: bytes) -> list[dict[str, Any]]:
    """反序列化并校验形状；形状不对就是坏版本，不能悄悄当空表用。"""
    if not payload:
        raise CodecError("快照 payload 为空")
    try:
        value = pickle.loads(payload)
    except Exception as exc:  # noqa: BLE001 - pickle 的异常类型很杂，统一折成 CodecError
        raise CodecError(f"快照字节无法反序列化：{exc}") from exc
    if not isinstance(value, list):
        raise CodecError(f"快照应为行列表，实际是 {type(value).__name__}")
    rows: list[dict[str, Any]] = []
    for index, row in enumerate(value):
        if not isinstance(row, dict):
            raise CodecError(f"第 {index} 行不是对象，实际是 {type(row).__name__}")
        rows.append(row)
    return rows


def digest(payload: bytes) -> str:
    """快照指纹（十六进制 sha256，与 `dfc_resource_version.sha256` 同义）。"""
    return hashlib.sha256(payload).hexdigest()


def columns_of(rows: Sequence[dict[str, Any]]) -> tuple[str, ...]:
    """列名列表：按首行顺序（已排序），缺列的行不影响列集完整性判断。"""
    seen: dict[str, None] = {}
    for row in rows:
        for name in row:
            seen.setdefault(str(name), None)
    return tuple(seen)


def pack(rows: Iterable[dict[str, Any]]) -> Snapshot:
    """行 → 快照（编码一次，账目字段一次算清）。"""
    materialised = list(rows)
    payload = encode(materialised)
    return Snapshot(
        payload=payload,
        sha256=digest(payload),
        size_bytes=len(payload),
        row_count=len(materialised),
        columns=columns_of(materialised),
    )
