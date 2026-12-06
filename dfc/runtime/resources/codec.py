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
import os
import pickle
import tempfile
from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from dfc.common import codec as _common_codec

from dfc.runtime.resources.restricted import (
    ResourceWorksetError,
    RestrictedPickleError,
    loads_rows,
)

FORMAT_VERSION = 1
PICKLE_PROTOCOL = 5

#: 流式编码时每批落盘/清空 memo 的行数（§3.2.1「有限批次 + 索引外排」的同一取舍）。
#: memo 只在批内生效，批末清空，因此编码器的常驻内存不随资源总行数增长。
BATCH_ROWS = 1000
#: 单批只按行数切；行宽由源块 `MAX_CHUNK_BYTES` 约束，这里不再按字节拆行。
#: 兼容旧调用方的预算参数；当前实现始终写临时文件，不再用它决定是否落盘。
SPOOL_BYTES = 8 * 1024 * 1024
#: CPython 的纯 Python Pickler 提供逐对象 `save`；C 实现只能一次 dump 整对象。
#: 缺少它时退化成整表编码（老环境兼容，不影响当前解释器）。
_INCREMENTAL_PICKLER = getattr(pickle, "_Pickler", None)


class CodecError(RuntimeError):
    """快照字节无法解释成 `list[dict]`。"""


def _basic_value(value: Any) -> Any:
    """把业务值降成快照的基础值（§3.2：快照只存 pickle 基础标量）。

    审计 R08：此前 `SnapshotBuilder.add()` 只把键转成字符串并排序，`Decimal` /
    `date` / `datetime` 等原生对象直接进 pickle；而读取侧 `restricted` 只认基础
    标量（`REDUCE`/`GLOBAL` 一律拒绝），于是「刷新 → 定版 → 读取」在基础值以外
    的列上必然失败。这里统一按 `dfc.common.codec.encode_value` 的既有约定编码
    （十进制文本、`dfc-temporal-v1` 文本、UUID 文本、二进制 `$binary` 包装）。
    """

    if isinstance(value, (bytes, bytearray, memoryview)):
        # 二进制列保持 `bytes`；`$binary` 包装只用于嵌在 dict/list 里的场景。
        return bytes(value)
    if isinstance(value, dict):
        return {
            str(key): _basic_value(item) for key, item in sorted(value.items(), key=lambda kv: str(kv[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_basic_value(item) for item in value]
    try:
        return _common_codec.encode_value(value)
    except _common_codec.CodecError as exc:
        raise CodecError(f"行值不能编码进快照：{exc}") from None


@dataclass(frozen=True)
class Snapshot:
    """一份待定版的快照字节与它的账目字段（字段名与 `dfc_resource_version` 对齐）。"""

    payload: bytes
    sha256: str
    size_bytes: int
    row_count: int
    columns: tuple[str, ...]
    #: 大快照的字节落在临时文件里，`payload` 为空；定版时按块流进 PG，避免整份回读。
    payload_path: str | None = None

    def payload_bytes(self) -> bytes:
        """读出完整字节（小快照直接返回内存副本，大快照读临时文件）。"""
        if self.payload:
            return bytes(self.payload)
        if not self.payload_path:
            return b""
        with open(self.payload_path, "rb") as handle:
            return handle.read()

    def cleanup(self) -> None:
        """删除大快照的临时文件；`payload{,_path}` 都为空时是空操作。"""
        path = self.payload_path
        if not path:
            return
        try:
            os.unlink(path)
        except OSError:
            pass

    def to_json(self) -> dict[str, Any]:
        return {
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "row_count": self.row_count,
            "columns": list(self.columns),
            "format_version": FORMAT_VERSION,
        }


class _HashingSink:
    """写文件的同时累计 sha256 与字节数；编码器边写边记账，不用回读整份 payload。"""

    def __init__(self, handle: Any) -> None:
        self._handle = handle
        self._hash = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        self._hash.update(data)
        self.size += len(data)
        return self._handle.write(data)

    def flush(self) -> None:
        self._handle.flush()

    def digest(self) -> str:
        return self._hash.hexdigest()


class SnapshotBuilder:
    """分批接收行并增量编码成一份标准 `pickle` protocol 5 的 `list[dict]`。

    设计依据（§3.2.1 `:234-246`、§3.2.2 `:248-250`）：

    - 不把整表收进 `list[dict]`，也不做 `pack(rows)` 那样的整表复制；行到一批就编码一批；
    - 编码流直接写临时文件，内存里只留当前批次与 pickle 工作集；
    - memo 批末清空，避免 pickle 为去重把全量字符串/对象常驻在内存里；
    - 最终字节仍是「一个 `list[dict]` 的 pickle 流」，`decode` / 物化路径不需改格式。

    编码失败必须 `abort()`（或走上下文管理器），临时文件不会留在磁盘上。
    """

    def __init__(
        self,
        *,
        batch_rows: int = BATCH_ROWS,
        spool_bytes: int = SPOOL_BYTES,
    ) -> None:
        if int(batch_rows) <= 0:
            raise ValueError("batch_rows 必须为正数")
        self._batch_rows = int(batch_rows)
        del spool_bytes  # 保留参数是为了兼容调用方；落盘阈值不再决定「是否整份进内存」
        self._spool = tempfile.NamedTemporaryFile(delete=False, mode="w+b")
        self._path = os.fspath(self._spool.name)
        self._sink = _HashingSink(self._spool)
        self._pickler: Any = None
        self._fallback: list[dict[str, Any]] = []
        self._columns: dict[str, None] = {}
        self._rows = 0
        self._pending: list[dict[str, Any]] = []
        self._finished = False
        self._closed = False
        if _INCREMENTAL_PICKLER is not None:
            self._pickler = _INCREMENTAL_PICKLER(self._sink, protocol=PICKLE_PROTOCOL)
            self._sink.write(pickle.PROTO + bytes([PICKLE_PROTOCOL]))
            self._sink.write(pickle.EMPTY_LIST)

    # -- 写入 --------------------------------------------------------------- #
    def add(self, rows: Iterable[dict[str, Any]]) -> None:
        """接收一批行；只保留规范化后的一小批，编码完立即释放。"""
        if self._finished or self._closed:
            raise CodecError("快照已经收尾，不能再追加行")
        for row in rows:
            # 列顺序记源表头顺序（第一条出现的顺序），排序只用于编码确定性，
            # 不能拿来当契约列顺序（`dfc_resource_version.columns` 要按源列序冻结）。
            self._note_columns(row)
            normalised = {str(key): _basic_value(row[key]) for key in sorted(row)}
            if self._pickler is None:
                self._fallback.append(normalised)
                self._rows += 1
                continue
            self._pending.append(normalised)
            self._rows += 1
            if len(self._pending) >= self._batch_rows:
                self._flush()

    def _note_columns(self, row: dict[str, Any]) -> None:
        for name in row:
            self._columns.setdefault(str(name), None)

    def _flush(self) -> None:
        if not self._pending:
            return
        self._sink.write(pickle.MARK)
        for row in self._pending:
            self._pickler.save(row)
        self._sink.write(pickle.APPENDS)
        # memo 只服务本批；清空后编码器不再持有历史行的对象引用
        self._pickler.memo.clear()
        self._pending.clear()

    def finish(self, *, inline: bool = False) -> Snapshot:
        """收尾；默认只把字节留在临时文件里，``inline=True`` 才整份读回内存。

        刷新定版走默认（按块流进 PG），`encode` / `pack` 这种「调用方本来就要字节」
        的入口显式要 ``inline=True``。
        """
        if self._finished:
            raise CodecError("快照已经收尾")
        if self._closed:
            raise CodecError("快照已经中止")
        if self._pickler is None:
            # 回退路径同样只落 `add()` 已规范化的基础值，不回到原生对象。
            payload = pickle.dumps(self._fallback, protocol=PICKLE_PROTOCOL)
            self._sink.write(payload)
        else:
            self._flush()
            self._sink.write(pickle.STOP)
        self._sink.flush()
        self._finished = True
        self._spool.close()
        payload = b""
        if inline:
            with open(self._path, "rb") as handle:
                payload = handle.read()
            self.cleanup()
        return Snapshot(
            payload=payload,
            sha256=self._sink.digest(),
            size_bytes=self._sink.size,
            row_count=self._rows,
            columns=tuple(self._columns),
            payload_path=None if inline else self._path,
        )

    def cleanup(self) -> None:
        try:
            os.unlink(self._path)
        except OSError:
            pass

    def abort(self) -> None:
        """丢弃未完成的编码流（失败路径必须调用）。"""
        if self._finished:
            return
        self._closed = True
        self._pending.clear()
        self._fallback.clear()
        self._close_spool()
        self.cleanup()

    def _close_spool(self) -> None:
        try:
            self._spool.close()
        except OSError:
            pass

    def __enter__(self) -> "SnapshotBuilder":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if exc_type is None and not self._finished:
            self.abort()
        elif exc_type is not None:
            self.abort()


def encode(rows: Iterable[dict[str, Any]]) -> bytes:
    """把行序列化成规范字节：键排序、protocol 5、不做额外压缩。

    走 `SnapshotBuilder` 是为了与刷新路径共用同一份字节口径；调用方若已持有整表，
    这里仍会逐批复制，因而不会额外产生「整表 list + 整表字节」两份大对象。
    """
    builder = SnapshotBuilder()
    try:
        builder.add(rows)
        return builder.finish(inline=True).payload
    except BaseException:
        builder.abort()
        raise


def decode(payload: bytes) -> list[dict[str, Any]]:
    """反序列化并校验形状；形状不对就是坏版本，不能悄悄当空表用。

    读取走受限读取器（`dfc/runtime/resources/restricted.py`）：持久格式仍是
    `dfc-resource-pickle5-v1`，但不再用通用 `pickle.loads`——只放行行字典里的
    标量类型，栈/memo/单值/当前解析窗口有界，越权形状一律 `CodecError`。

    唯一的例外是**当前解析窗口/工作集不足**：`ResourceWorksetError` 原样向上抛，
    因为它不是内容损坏（架构 `:256`/`:248`）。若在这里折成 `CodecError`，调用方就会
    把「本机能力不足」当成「字节坏了」并建议重新发布同一版本，正是设计禁止的说法。
    """
    if not payload:
        raise CodecError("快照 payload 为空")
    try:
        return loads_rows(payload)
    except RestrictedPickleError as exc:
        raise CodecError(f"快照字节无法反序列化：{exc}") from exc
    except ResourceWorksetError:
        # 容量/工作集不足：调用方要按「实现能力不足」复述，不套用损坏措辞
        raise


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
    """行 → 快照（分批编码，账目字段随写随算，不整表复制）。"""
    builder = SnapshotBuilder()
    try:
        builder.add(rows)
        return builder.finish(inline=True)
    except BaseException:
        builder.abort()
        raise
