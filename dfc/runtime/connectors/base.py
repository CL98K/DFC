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

#: 块编码版本（架构 §1338 / 接口契约 `:1265`：内部运行块**只**接受 MessagePack 封装冻结
#: schema 的规范值）。版本既写进冻结计划（`dfc_source_plan.encoding_version`）也写进块
#: 元数据（`dfc_source_chunk.encoding_version`），恢复解码必须用**原版本**且与读取器一致。
ENCODING_VERSION = "dfc-msgpack-rows-v1"

#: 历史块编码（JSON 文本）。既有恢复载荷保留原编码版本、原字节、摘要与字节数，不得换编码
#: 后复用旧恢复绑定（架构 §1234），所以这里**没有**旧格式解码分支：命中即按 `encoding`
#: 报错，绝不试解、不嗅探、不回落（§1338、接口契约 `:1265`）。
LEGACY_ENCODING_VERSION = "utf8-json-v1"

#: 历史块编码（pickle protocol 5）。同上：只作为「已退役、必须拒绝」的标识留在错误信息里，
#: 解码端不 import pickle、不按首字节嗅探（设计审计 A09）。
LEGACY_PICKLE_ENCODING_VERSION = "pickle5-v1"

#: 解码端的结构上限（§1338 严格格式校验）：嵌套深度超过即判损坏，避免畸形载荷
#: 递归撑爆解释器栈。
MAX_PAYLOAD_DEPTH = 64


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
    """把一行归一成「字段名 → 原生值」的映射（键序保留）。

    这个函数**不再定义线上格式**：`dfc-msgpack-rows-v1` 的行由
    `dfc.common.rowschema` 冻结的 schema 逐列编码——列序、类型、NULL/missing 语义
    全部由 schema 说了算，不再按「先编成 JSON 规范值再塞进 MessagePack map」的老做法
    拼装（架构 §6.3.3：map 一律禁止，行必须是按冻结列序的数组）。
    """
    return {str(key): value for key, value in row.items()}


def _require_schema(schema: Any, *, what: str) -> Any:
    """封块/解码必须绑定冻结行 schema：没有就拒绝，绝不按猜测的列序/类型走。"""
    from dfc.common import rowschema

    if not isinstance(schema, rowschema.RowSchema):
        raise ConnError(
            "encoding",
            f"{what}缺少冻结行 schema（§6.3.3 要求 payload 绑定 dfc-row-schema-v1 摘要），"
            "拒绝按猜测的列序/类型编码或解码",
        )
    return schema


def payload_blob(rows: Sequence[Mapping[str, Any]], schema: Any) -> bytes:
    """把块编码成 payload 字节（**完整 payload**，含版本、schema 摘要与行数组头）。

    这是块编码的**唯一**入口：`payload_bytes` / `payload_sha256` / `Chunk.seal`
    全部走它，所以「封块校验的字节 = 摘要的字节 = 待发送的字节 = 恢复解码的字节」
    （架构 §1234、§6.3.3）。格式只有一种：`[ENVELOPE_VERSION, schema_hash, rows]`，
    rows 是按冻结列序的行数组；没有 pickle、没有 JSON、没有可选项。
    """
    from dfc.common import rowschema

    if not rows:
        return b""
    bound = _require_schema(schema, what="封块")
    try:
        return rowschema.encode_payload(bound, rows)
    except rowschema.RowCodecError as exc:
        raise ConnError(
            "encoding", f"块载荷编码失败（{exc.code}）：{exc.message}"
        ) from None


def payload_bytes(rows: Sequence[Mapping[str, Any]], schema: Any) -> int:
    """完整 payload 的准确字节数（块上限按这个判，不按行数或单行字节求和猜）。"""
    return len(payload_blob(rows, schema))


def payload_digest(blob: bytes) -> str:
    """对**已经冻结的最终字节**取摘要（§6.3.3：sha256 算在最终 payload 上）。"""
    return hashlib.sha256(bytes(blob)).hexdigest()


def payload_sha256(rows: Sequence[Mapping[str, Any]], schema: Any) -> str:
    """块载荷摘要：与 `payload_blob` 同一份字节，不另算一遍。"""
    return hashlib.sha256(payload_blob(rows, schema)).hexdigest()


#: `rowschema` 错误码 → `ConnError.kind`（版本不合约是 `encoding`，其余都是坏块）。
_CORRUPT_CODES = frozenset(
    {
        "rowschema.envelope",
        "rowschema.schema_mismatch",
        "rowschema.truncated",
        "rowschema.trailing",
        "rowschema.oversize",
        "rowschema.depth",
        "rowschema.element_budget",
        "rowschema.work_set",
        "rowschema.noncanonical",
        "rowschema.map_forbidden",
        "rowschema.extension_forbidden",
        "rowschema.missing_forbidden",
        "rowschema.null_forbidden",
        "rowschema.arity",
        "rowschema.type_mismatch",
        "rowschema.value_range",
        "rowschema.value_missing",
        "rowschema.extra_field",
        "rowschema.utf8",
        "rowschema.temporal_invalid",
        "rowschema.decimal_invalid",
        "rowschema.decimal_scale",
        "rowschema.decimal_precision",
    }
)


def decode_payload(
    blob: bytes | bytearray | memoryview | None,
    encoding_version: str,
    schema: Any,
) -> list[dict[str, Any]]:
    """按块记录里的编码版本 + 绑定 schema 解码块载荷（恢复路径唯一入口）。

    - 只接受 `ENCODING_VERSION`（`dfc-msgpack-rows-v1`）：信封必须恰好是
      ``[ENCODING_VERSION, schema_hash, rows]``，且 `schema_hash` 必须等于传入
      schema 的 JCS 摘要（§6.3.3：伪造/串用 schema 一律拒绝）；
    - 历史 `pickle5-v1` / `utf8-json-v1`、未知版本、缺版本一律报 `encoding` 错：**没有**
      pickle 反序列化、没有 JSON 回落、也没有首字节嗅探（架构 §1338、接口契约 `:1265`）；
    - 分配前核长度/深度/累计元素/工作集预算；字节损坏或结构不符报 `corrupt`。

    安全边界（§1244-1248）：进到这里的字节只能是 DFC 自己编码并落库的内部块；
    用户上传的 CSV/Excel/Parquet 走各自解析器，**绝不**反序列化外部字节。
    """
    from dfc.common import rowschema

    if not blob:
        return []
    version = (encoding_version or "").strip()
    if not version:
        raise ConnError("encoding", "块记录缺少编码版本，拒绝按猜测解码（架构 §1338）")
    if version != ENCODING_VERSION:
        if version in (LEGACY_ENCODING_VERSION, LEGACY_PICKLE_ENCODING_VERSION):
            raise ConnError(
                "encoding",
                f"块编码版本 {version!r} 已退役（只接受 {ENCODING_VERSION}），拒绝解码",
            )
        raise ConnError("encoding", f"未知的块编码版本 {version!r}，拒绝按猜测解码")
    bound = _require_schema(schema, what="解码")
    try:
        return rowschema.decode_payload(blob, bound)
    except rowschema.RowCodecError as exc:
        kind = "corrupt" if exc.code in _CORRUPT_CODES else "encoding"
        raise ConnError(kind, f"块载荷不合 {ENCODING_VERSION} 合约（{exc.code}）：{exc.message}") from None


def fit_block(
    rows: Sequence[Mapping[str, Any]],
    schema: Any,
    *,
    max_rows: int = MAX_CHUNK_ROWS,
    max_bytes: int = MAX_CHUNK_BYTES,
) -> tuple[list[dict[str, Any]], bytes, list[dict[str, Any]]]:
    """按**完整 payload 实际字节**给块封口：返回 `(本块 rows, 本块字节, 退回的尾部 rows)`。

    设计口径（数据源块切分设计 §:33）：封口条件只有两条——`row_count ≤ 100000` 且
    **完整 payload 实际字节** ≤ 8×1024×1024（含版本、schema 摘要与行数组头）。
    逐行字节只能当提前触发信号，不能替代最终条件（数组头与共享前缀让二者不守恒）。
    `rowschema.fit_rows` 每行只编码一次、最终字节只拼一次，退回去的尾部行由调用方
    作为下一块的前缀继续处理（不丢行、不静默跳过）。单行仍超限按 D-12 立即失败。
    """
    from dfc.common import rowschema

    bound = _require_schema(schema, what="封块")
    if not rows:
        return [], b"", []
    try:
        kept, blob = rowschema.fit_rows(bound, list(rows), max_rows=max_rows, max_bytes=max_bytes)
    except rowschema.RowCodecError as exc:
        if exc.code == "rowschema.single_record_overflow":
            raise ConnError(
                "too_large",
                f"单行记录超过块上限 {max_bytes} 字节，无法封块",
                detail="single-record-overflow",
            ) from None
        raise ConnError("encoding", f"块载荷编码失败（{exc.code}）：{exc.message}") from None
    spilled = list(rows[len(kept) :])
    return list(kept), blob, spilled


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
    #: 本块绑定的冻结行 schema（`dfc.common.rowschema.RowSchema`）。DATA 块必须给，
    #: 否则拒绝封块：没有 schema 就没法按冻结列序编码/校验摘要（§6.3.3）。
    schema: Any = field(default=None, compare=False, repr=False)

    @property
    def is_eof(self) -> bool:
        return self.kind == CHUNK_KIND_EOF

    def seal(self, blob: bytes | None = None) -> "Chunk":
        """补齐派生字段（摘要、字节数、行数），并让它们与**实际要发送的字节**一致。

        字节只生成一次：`blob` 传进来就直接用它（`fit_block` 已经按上限真实编码过），
        已经 `seal` 过且带 `payload` 的块再次 `seal` 也复用同一份；都没有才现编码
        一次（DATA 块才会，EOF 块没有载荷）。于是封块校验、摘要、PREPARE、首发、
        重投、恢复解码用的是**同一份字节**（§1234、§6.3.3）。
        """
        if self.kind == CHUNK_KIND_DATA:
            if blob is not None:
                raw = bytes(blob)
            elif self.payload is not None:
                raw = self.payload
            else:
                raw = payload_blob(self.rows, self.schema)
            self.payload = raw
            self.row_count = len(self.rows)
            self.bytes = len(raw)
            self.payload_sha256 = hashlib.sha256(raw).hexdigest()
        else:
            self.row_count = 0
            self.bytes = 0
            self.payload_sha256 = ""
            self.payload = None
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
    #: 本读取绑定的冻结行 schema（`dfc.common.rowschema.RowSchema`，§6.3.3）。
    #: 空表示该读取路径还没接上 schema —— 那么它封块时会**明确报错**，绝不按猜测列序
    #: 编出一份无法与 schema 对上号的载荷。
    row_schema: Any = field(default=None, compare=False, repr=False)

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
    #: 写回要更新的非键目标列。接口契约「写回」：必填、可为空数组；`None` 只表示
    #: **规格没给这个必填项**（拒绝写回），不能当成「更新所有已映射列」（A01）。
    update_columns: list[str] | None = None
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