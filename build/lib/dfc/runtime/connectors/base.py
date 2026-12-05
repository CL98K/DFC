"""Connector SPI 的公共形状（架构设计 §3.3、附录 D.1/D.3）。

这里是**唯一**定义「一个 connector 输出什么形状」的地方：

- `Chunk` 的控制元数据由执行模型定义（§3.3.2 / 附录 D.3），connector 不自定
  容器形状，也不能把控制字段塞进业务行；
- `ConnError` 分类照 §3.9 的失败分类表：网络瞬断与源库过载可重试（1s/4s/16s
  三次退避），认证/权限/表列不存在/类型不符立即失败；
- 探测与采样走接口面短超时池（连接 5s / 查询 10s），读写走 worker 长连接池。
  两者的超时预算由常量分开表达，**不共用一个连接池**（§3.8 硬规则一）。

模块内部只用标准库，第三方驱动由各实现模块按需导入（缺驱动报
`ConnError(kind="driver_missing")`，不在 import 期炸掉整个进程）。
"""

from __future__ import annotations

import hashlib
import json
import pickle
from dataclasses import dataclass, field
from typing import Any, Iterable, Iterator, Mapping, Protocol, Sequence, runtime_checkable

#: 块上限（§3.6.2）：所有源一律受这两条约束。
MAX_CHUNK_ROWS = 100_000
MAX_CHUNK_BYTES = 8 * 1024 * 1024

#: 持续产出源的时间封口（毫秒），从首条记录进入非空块开始计时。
DEFAULT_BLOCK_LATENCY_MS = 1000

#: 采样上限（§3.5.4）：服务端夹取，越界不报错。
MAX_SAMPLE_ROWS = 200
DEFAULT_SAMPLE_ROWS = 50

#: 接口面与执行面的超时预算（秒），见 §3.3.1。
PROBE_CONNECT_TIMEOUT = 5
PROBE_QUERY_TIMEOUT = 10
WORKER_QUERY_TIMEOUT = 30

#: 写入批大小（§3.7.2）。
WRITE_BATCH_ROWS = 800
WRITE_BATCH_BYTES = 1024 * 1024
WRITE_TIMEOUT = 30

#: 可重试失败的退避序列（§3.9）。
RETRY_BACKOFF_SECONDS = (1, 4, 16)

CHUNK_KIND_DATA = "DATA"
CHUNK_KIND_EOF = "EOF"
CLOSE_REASONS = ("rows", "bytes", "time", "eof")

#: 块编码版本（架构 §1234 / §1338：内部块一律 pickle protocol 5 封装冻结 schema 的
#: 规范值）。版本既写进冻结计划（`dfc_source_plan.encoding_version`）也写进块元数据
#: （`dfc_source_chunk.encoding_version`），恢复解码必须用**原版本**。
ENCODING_VERSION = "pickle5-v1"

#: 历史块编码（JSON 文本）。既有恢复载荷保留原编码版本、原字节、摘要与字节数，
#: 不得换编码后复用旧恢复绑定（架构 §1234），所以解码端必须按版本分流而不是一律解 pickle。
LEGACY_ENCODING_VERSION = "utf8-json-v1"

#: pickle 首字节（协议标记 0x80）。仅在块记录缺 `encoding_version` 时用于嗅探。
PICKLE_PREFIX = b"\x80"


class ConnError(RuntimeError):
    """客户库侧的失败。`kind` 决定能不能重试（§3.9）。"""

    #: 可重试：网络瞬断、源库过载。
    RETRYABLE_KINDS = frozenset({"network", "overload"})

    #: 需要额外产生 warn 级告警的唯一一类（§3.9）。
    ALERT_KIND = "not_found"

    def __init__(self, kind: str, message: str, *, detail: str | None = None) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        #: 已脱敏的原始异常文本，只进日志与 `remark`，不进 HTTP message。
        self.detail = detail

    @property
    def retryable(self) -> bool:
        return self.kind in self.RETRYABLE_KINDS

    @property
    def needs_alert(self) -> bool:
        return self.kind == self.ALERT_KIND

    def __str__(self) -> str:  # pragma: no cover - 仅日志用
        return f"{self.kind}: {self.message}"


# --------------------------------------------------------------------------- #
# 元数据
# --------------------------------------------------------------------------- #
@dataclass
class ColumnMeta:
    name: str
    type: str
    nullable: bool = True
    key: str = ""  # pk | uk | idx | ""
    ordinal: int = 0
    comment: str = ""


@dataclass
class TableMeta:
    schema: str
    name: str
    comment: str = ""
    row_est: int | None = None
    primary_key: list[str] = field(default_factory=list)
    columns: list[ColumnMeta] = field(default_factory=list)

    @property
    def qualified(self) -> str:
        return f"{self.schema}.{self.name}" if self.schema else self.name


@dataclass
class ProbeResult:
    ok: bool
    latency_ms: int | None = None
    server_version: str = ""
    message: str = ""
    #: 探测必须真的跑一次 `list_tables`（限 1 条），失败就是「已连接但无元数据权限」。
    can_metadata: bool = False


@dataclass
class SampleResult:
    columns: list[dict[str, Any]] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    order_by: list[str] = field(default_factory=list)
    stable_order: bool = False
    ms: int = 0
    #: 切块候选列建议（主键 → 唯一索引 → 有索引的时间列 → 不可空整型列）。
    chunk_hint: str = ""

    def as_payload(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
            "order_by": list(self.order_by),
            "stable_order": self.stable_order,
            "ms": self.ms,
        }


@dataclass
class WriteStats:
    rows_written: int = 0
    batches: int = 0
    ms: int = 0


# --------------------------------------------------------------------------- #
# 块
# --------------------------------------------------------------------------- #
def canonical_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """按冻结 schema 的规范值形状落一行（键顺序 = 入参字典的键顺序）。

    - `decimal`/`date`/`datetime`/`time`/`UUID`/`bytes` 先按 §C.4 codec 编成规范表示，
      不把 `Decimal` 对象塞进 pickle（§1240：数值仍按冻结 schema，不因 pickle 装得下
      Decimal 就改算子表示）；
    - `None`/`NaN`/`±inf` 原样保留（§1242）：pickle 能无损装浮点，而 `encode_value`
      对非有限数会抛 `CodecError`，所以这里回落原值而不是让整块封不出来；
    - 键顺序保留（§1239）：调用方按 schema 字段顺序构造 dict，pickle 保留插入序，
      同一批 rows 的字节因此可复现。
    """
    from dfc.common.codec import CodecError, encode_value

    canonical: dict[str, Any] = {}
    for key, value in row.items():
        try:
            canonical[str(key)] = encode_value(value)
        except CodecError:
            canonical[str(key)] = value
    return canonical


def payload_blob(rows: Sequence[Mapping[str, Any]]) -> bytes:
    """把块编码成 payload 字节（`dfc_source_chunk.payload` 是 bytea，要真字节）。

    这里是块编码的**唯一**入口：`payload_bytes` / `payload_sha256` / `Chunk.seal`
    全部走它，所以「封块校验的字节 = 摘要的字节 = 待发送的字节 = 恢复解码的字节」
    （架构 §1234）。UTF-8 JSON 路径已退役（`:1232` 承认过那是现状），改
    pickle protocol 5（§1338）：保留 `None`/`NaN` 与键类型，不再出现 `bytes` 被
    `default=str` 写成 `"b'...'"` 这种语义损失。
    """
    if not rows:
        return b""
    return pickle.dumps([canonical_row(row) for row in rows], protocol=5)


def payload_bytes(rows: Sequence[Mapping[str, Any]]) -> int:
    """编码后 payload 的准确字节数（块上限按这个判，不按行数猜）。"""
    return len(payload_blob(rows))


def payload_sha256(rows: Sequence[Mapping[str, Any]]) -> str:
    """块载荷摘要：与 `payload_blob` 同一份字节，不另算一遍（否则校验不了落库内容）。"""
    return hashlib.sha256(payload_blob(rows)).hexdigest()


def decode_payload(blob: bytes | bytearray | memoryview | None, encoding_version: str = "") -> Any:
    """按块记录里的编码版本解码块载荷（恢复路径唯一入口）。

    - `pickle5-v1` → `pickle.loads`；`utf8-json-v1` → JSON 文本（老块保留原编码版本、
      原字节与摘要，不得换编码后复用旧恢复绑定，§1234）；
    - 版本缺失（老账本 / 没有该列的账本）→ 只按 pickle 首字节嗅探，认不出就按 JSON；
    - 其它版本一律报 `encoding` 错，绝不猜——猜错等于把另一份字节当成这块的内容。

    安全边界（§1244-1248）：进到这里的字节只能是 DFC 自己编码并落库的内部块；
    用户上传的 CSV/Excel/Parquet 走各自解析器，**绝不** `pickle.loads`。
    """
    if not blob:
        return []
    raw = bytes(blob)
    version = (encoding_version or "").strip()
    if version == LEGACY_ENCODING_VERSION:
        return json.loads(raw.decode("utf-8"))
    if version and version != ENCODING_VERSION:
        raise ConnError("encoding", f"未知的块编码版本 {version!r}，拒绝按猜测解码")
    if version == ENCODING_VERSION or raw[:1] == PICKLE_PREFIX:
        return pickle.loads(raw)
    return json.loads(raw.decode("utf-8"))


def fit_block(
    rows: Sequence[Mapping[str, Any]],
    *,
    max_rows: int = MAX_CHUNK_ROWS,
    max_bytes: int = MAX_CHUNK_BYTES,
) -> tuple[list[dict[str, Any]], bytes, list[dict[str, Any]]]:
    """按**真实序列化**给块封口：返回 `(本块 rows, 本块字节, 退回的尾部 rows)`。

    设计口径（数据源块切分设计 §:33）：每次封口前对完整候选 rows 做一次实际
    pickle protocol 5 序列化，只有 `row_count ≤ 100000` 且**实际 payload 长度**
    ≤ 8×1024×1024 才可发布；逐行 / 每 32 行的估算只能当提前触发信号，不能替代
    最终条件。所以这里用 `payload_blob`（真实字节）判定，而不是逐行估长求和。

    pickle 大小对前缀不严格单调（容器头、共享前缀、framing），所以退回按
    「先按平均行长估一步、再逐条收敛」的保守做法，退到真实长度满足上限为止；
    退回去的尾部行由调用方作为下一块的前缀继续处理（不丢行、不静默跳过）。
    单行仍超限时按 D-12 立即失败。
    """
    kept = list(rows)
    if len(kept) > max_rows:
        spilled: list[dict[str, Any]] = kept[max_rows:]
        kept = kept[:max_rows]
    else:
        spilled = []
    blob = payload_blob(kept) if kept else b""
    while kept and len(blob) > max_bytes:
        over = len(blob) - max_bytes
        average = max(1, len(blob) // len(kept))
        step = min(len(kept) - 1, max(1, -(-over // average)))
        if step <= 0:
            break
        spilled = kept[-step:] + spilled
        kept = kept[:-step]
        blob = payload_blob(kept) if kept else b""
    if kept and len(blob) > max_bytes:
        raise ConnError(
            "too_large",
            f"单行记录序列化后 {len(blob)} 字节，超过块上限 {max_bytes} 字节，无法封块",
            detail="single-record-overflow",
        )
    return kept, blob, spilled


@dataclass
class Chunk:
    """一个块。控制元数据齐全，业务载荷只放 `rows`。"""

    kind: str
    chunk_id: str
    ordinal: int | None
    rows: list[dict[str, Any]] = field(default_factory=list)
    row_count: int = 0
    bytes: int = 0
    partition_id: str = "__single__"
    record_range: dict[str, Any] = field(default_factory=dict)
    close_reason: str = "rows"
    source_version: dict[str, Any] = field(default_factory=dict)
    encoding_version: str = ENCODING_VERSION
    payload_sha256: str = ""
    #: 封口时已经序列化好的字节（只有调用方传入才驻留）：prepare/publish/恢复解码
    #: 共用这一份，避免「校验算一份、发送另一份」（架构 §1234）。
    payload: bytes | None = field(default=None, compare=False, repr=False)

    @property
    def is_eof(self) -> bool:
        return self.kind == CHUNK_KIND_EOF

    def seal(self, blob: bytes | None = None) -> "Chunk":
        """补齐派生字段（摘要、字节数、行数），并让它们与**实际要发送的字节**一致。

        `blob` 是调用方按块上限已经真实序列化过的字节（见 `fit_block`）：传进来就
        直接按它算长度与摘要，不再重新编码一遍，于是封块校验、摘要、发送、恢复解码
        用的是同一份字节。不传就现算一份（DATA 块才会，EOF 块没有载荷）。
        """
        if self.kind == CHUNK_KIND_DATA:
            if blob is None:
                raw = payload_blob(self.rows)
            else:
                raw = bytes(blob)
                self.payload = raw
            self.row_count = len(self.rows)
            self.bytes = len(raw)
            self.payload_sha256 = hashlib.sha256(raw).hexdigest()
        else:
            self.row_count = 0
            self.bytes = 0
        return self


def eof_chunk(*, chunk_id: str, partition_id: str, rebuild_spec: dict[str, Any]) -> Chunk:
    """EOF 独立且不占 DATA ordinal（§3.3.2）。"""
    return Chunk(
        kind=CHUNK_KIND_EOF,
        chunk_id=chunk_id,
        ordinal=None,
        partition_id=partition_id,
        record_range=rebuild_spec,
        close_reason="eof",
    ).seal()


# --------------------------------------------------------------------------- #
# 读写规格
# --------------------------------------------------------------------------- #
@dataclass
class ReadSpec:
    """抽取规格。`sql`（raw 模式）与 `table` 二选一，见 §3.6.4。"""

    schema: str = ""
    table: str = ""
    sql: str = ""
    columns: list[str] = field(default_factory=list)
    #: 显式 keyset 模式的排序键；为空表示不可证明全序（仍按驱动自然序读，但
    #: 不承诺可恢复位点）。
    order_by: list[str] = field(default_factory=list)
    start_after: list[Any] | None = None
    end_at: list[Any] | None = None
    partition_id: str = "__single__"
    block_rows: int = MAX_CHUNK_ROWS
    block_bytes: int = MAX_CHUNK_BYTES
    block_latency_ms: int = DEFAULT_BLOCK_LATENCY_MS
    params: dict[str, Any] = field(default_factory=dict)

    def limits(self) -> tuple[int, int]:
        rows = min(max(1, int(self.block_rows or MAX_CHUNK_ROWS)), MAX_CHUNK_ROWS)
        size = min(max(1, int(self.block_bytes or MAX_CHUNK_BYTES)), MAX_CHUNK_BYTES)
        return rows, size


@dataclass
class WriteSpec:
    """写回规格：只有一种语义——按匹配键 UPSERT（§3.7.1）。"""

    schema: str = ""
    table: str = ""
    mode: str = "upsert"
    match_keys: list[str] = field(default_factory=list)
    #: 模型输出字段 → 目标列（方向固定，见 §3.7.1）。
    mapping: dict[str, str] = field(default_factory=dict)
    update_columns: list[str] = field(default_factory=list)
    batch_rows: int = WRITE_BATCH_ROWS
    batch_bytes: int = WRITE_BATCH_BYTES


@runtime_checkable
class Connector(Protocol):
    """八方法同签名（§3.3）。"""

    def connect(self, ds: dict[str, Any], secret: str) -> None: ...

    def close(self) -> None: ...

    def probe(self) -> ProbeResult: ...

    def list_tables(self) -> list[TableMeta]: ...

    def describe_table(self, schema: str, table: str) -> TableMeta: ...

    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult: ...

    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]: ...

    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats: ...


class BaseConnector:
    """实现 `close()` 与超时策略的骨架；子类实现其余七个方法。"""

    #: 接口面短超时池（§3.3.1）。
    connect_timeout = PROBE_CONNECT_TIMEOUT
    query_timeout = PROBE_QUERY_TIMEOUT

    def __init__(self) -> None:
        self.ds: dict[str, Any] = {}
        self._closed = False
        #: 最近一次源读取轮询的**逐分区读取事实**（D-115）。持续源（如 Kafka）的
        #: `read_chunks` 每推进一轮就刷新它，runner 在进度上报里带上，父进程据此
        #: 判断「是否有可信的空轮询观测」——而不是拿出站行数猜空读。
        #: 每项形如 `{"partition": str, "assigned": bool, "poll_ok": bool,
        #: "records": int | None, "paused": bool, "backpressure": bool}`；
        #: `None` 表示没有可信事实（批式源、旧 connector、读取失败）。
        self.read_facts: list[dict[str, Any]] | None = None
        #: 事实对应的 wall-clock 观测时间（秒，`time.time()`），供聚合侧判新鲜度。
        self.read_facts_at: float | None = None

    def doc(self, ds: dict[str, Any]) -> None:
        self.ds = dict(ds or {})

    def close(self) -> None:  # pragma: no cover - 子类覆盖
        self._closed = True

    # 子类共用的脱敏与安全工具 ------------------------------------------------
    @staticmethod
    def desensitize(text: str) -> str:
        """把异常文本里的口令替换成 `***`（§3.4.1 第三条纪律）。

        刻意不走 `dfc.services.meta.drivers`：执行面（`runtime`）不能反向依赖
        配置面（`services`），否则 §2.4 的依赖方向会成环。
        """
        return redact(text)


def redact(text: str) -> str:
    """模块级脱敏入口，避免 connector 直接依赖 services。"""
    import re

    cleaned = str(text or "")
    for pattern, repl in (
        (r"(?i)(password|passwd|pwd)\s*=\s*[^ ;,)]*", r"\1=***"),
        (r"(?i)(sasl_password|secret|token)\s*=\s*[^ ;,)]*", r"\1=***"),
        (r"(?i)//([^:/@\s]+):([^@/\s]+)@", r"//\1:***@"),
    ):
        cleaned = re.sub(pattern, repl, cleaned)
    return cleaned