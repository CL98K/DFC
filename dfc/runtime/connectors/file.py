"""FILE 类 Connector（首发只读文件输入，架构 §3.3、契约 §9.2.1）。

数据源实体对 FILE 只接受 `input_id`（`drivers.normalize_config` 明确拒绝 path/url/
bucket），物理位置由文件输入服务解析后以 `storage_ref` 传给本 connector，因此
**这里不接受任何客户端给出的路径**，也不回显路径。

支持格式：CSV / JSONL / XLSX / Parquet；gzip 只允许包 CSV、JSONL（契约 §9.2.1）。
读取是有界的：单文件按行块读取，块上限沿用 SPI 的 100000 行 / 8 MiB。

写回不支持：FILE 在首发是**只读输入**，`write_chunks` 一律拒绝（不做静默降级）。
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import os
import time
from typing import Any, Iterable, Iterator

from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    MAX_SAMPLE_ROWS,
    BaseConnector,
    Chunk,
    ColumnMeta,
    ConnError,
    ProbeResult,
    ReadSpec,
    SampleResult,
    TableMeta,
    WriteSpec,
    WriteStats,
    eof_chunk,
    fit_block,
    payload_bytes,
)
from dfc.runtime.connectors.type_map import adapt_rows, infer_declaration, row_adaptor

FORMAT_CSV = "csv"
FORMAT_JSONL = "jsonl"
FORMAT_XLSX = "xlsx"
FORMAT_PARQUET = "parquet"
SUPPORTED_FORMATS = (FORMAT_CSV, FORMAT_JSONL, FORMAT_XLSX, FORMAT_PARQUET)
GZIP_FORMATS = (FORMAT_CSV, FORMAT_JSONL)

#: parquet 流式读取的批大小（行）。与原来 `to_batches(max_chunksize=2048)` 同量级。
PARQUET_BATCH_ROWS = 2048

#: 只用于推断列类型与表头，不读整文件（大文件不能进 API 内存）。
HEADER_PROBE_LINES = 200


def _detect_format(path: str) -> tuple[str, bool]:
    """返回 `(format, zipped)`；不支持的格式报 `ConnError(unsupported_format)`。"""
    name = os.path.basename(path).lower()
    zipped = name.endswith(".gz")
    if zipped:
        name = name[: -len(".gz")]
    for fmt in SUPPORTED_FORMATS:
        if name.endswith("." + fmt):
            if zipped and fmt not in GZIP_FORMATS:
                raise ConnError("unsupported_format", f"{fmt} 不允许 gzip 压缩")
            return fmt, zipped
    raise ConnError("unsupported_format", "只支持 CSV / JSONL / XLSX / Parquet（gzip 仅限 CSV、JSONL）")


def _open_text(path: str, zipped: bool) -> io.TextIOBase:
    if zipped:
        return gzip.open(path, "rt", encoding="utf-8-sig", newline="")
    return open(path, "rt", encoding="utf-8-sig", newline="")


def _column_type(rows: list[dict[str, Any]], name: str) -> tuple[str, str | None]:
    """抽样一列的声明文本（`type_map.infer_declaration`，闭集内、无 `str`/`null`）。"""
    return infer_declaration(
        (row.get(name) for row in rows[:50]),
        where=name,
    )


class FileConnector(BaseConnector):
    """只读文件输入。`ds` 需带 `storage_ref`（服务端解析出的绝对路径）。"""

    db_type = "file"
    can_write = False

    def __init__(self) -> None:
        super().__init__()
        self.path: str = ""
        self.format: str = FORMAT_CSV
        self.zipped: bool = False
        self.byte_size: int = 0

    # -- 生命周期 ----------------------------------------------------------- #
    def connect(self, ds: dict[str, Any], secret: str) -> None:
        self.doc(ds)
        raw = ds.get("storage_ref") or (ds.get("config") or {}).get("storage_ref")
        if not raw:
            raise ConnError("bad_request", "文件输入缺少 storage_ref（应由文件输入服务解析）")
        path = str(raw)
        if not os.path.isfile(path):
            raise ConnError("not_found", "文件输入内容不存在")
        self.path = path
        self.format, self.zipped = _detect_format(path)
        self.byte_size = os.path.getsize(path)

    def close(self) -> None:
        self._closed = True

    def _require(self) -> None:
        if not self.path:
            raise ConnError("bad_request", "connector 未连接")

    # -- 元数据 ------------------------------------------------------------- #
    def probe(self) -> ProbeResult:
        started = time.monotonic()
        try:
            self._require()
            head = self._read_rows(limit=1)
        except ConnError as err:
            return ProbeResult(ok=False, message=err.message)
        except Exception as exc:  # noqa: BLE001
            return ProbeResult(ok=False, message=f"文件读取失败：{str(exc)[:120]}")
        latency = int((time.monotonic() - started) * 1000)
        ok = bool(head)
        return ProbeResult(
            ok=ok,
            latency_ms=latency,
            server_version=f"{self.format}{' (gzip)' if self.zipped else ''}",
            message=f"连接成功（{latency} ms）" if ok else "文件为空",
            can_metadata=ok,
        )

    def list_tables(self) -> list[TableMeta]:
        self._require()
        return [TableMeta(schema="", name=os.path.basename(self.path), row_est=None)]

    def describe_table(self, schema: str, table: str) -> TableMeta:
        self._require()
        rows = self._read_rows(limit=HEADER_PROBE_LINES)
        names: list[str] = []
        for row in rows:
            for key in row:
                if key not in names:
                    names.append(key)
        columns: list[ColumnMeta] = []
        for name in names:
            kind, note = _column_type(rows, name)
            columns.append(
                ColumnMeta(
                    name=name,
                    type=kind,
                    nullable=True,
                    ordinal=len(columns) + 1,
                    comment=note or "",
                )
            )
        return TableMeta(schema="", name=table or os.path.basename(self.path), columns=columns)

    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult:
        """文件天然有序（行序即物理序），`order_by` 只校验列存在，不改变读取顺序。"""
        self._require()
        size = max(1, min(int(limit or 0) or 50, MAX_SAMPLE_ROWS))
        started = time.monotonic()
        meta = self.describe_table(schema, table)
        known = [column.name for column in meta.columns]
        if order_by:
            for field in order_by:
                if field not in known:
                    raise ConnError("bad_request", f"排序字段 {field} 不在文件里")
        rows = self._read_rows(limit=size + 1)
        truncated = len(rows) > size
        rows = rows[:size]
        from dfc.common.codec import encode_value

        columns = [
            {"name": column.name, "type": column.type, "nullable": column.nullable}
            for column in meta.columns
        ]
        return SampleResult(
            columns=columns,
            rows=[[encode_value(row.get(name)) for name in known] for row in rows],
            row_count=len(rows),
            truncated=truncated,
            order_by=list(order_by or []),
            stable_order=True,
            ms=int((time.monotonic() - started) * 1000),
            chunk_hint="",
        )

    # -- 读（执行面） ------------------------------------------------------- #
    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:
        self._require()
        block_rows, block_bytes = spec.limits()
        started = time.monotonic()
        ordinal = 0
        pending: list[dict[str, Any]] = []
        pending_bytes = 0
        pending_start = 0  # pending[0] 的绝对行号（record_range 用它）
        row_index = 0
        adapt_row = row_adaptor(spec.row_schema) if spec.row_schema is not None else None
        for row in self._iter_rows():
            if adapt_row is not None:
                # 先适配再估字节：估算与封块必须用同一套值，否则源值的 Decimal/日期/结构体
                # 会让「估算按原值编码、封块按适配值编码」变成两种口径（台账 §3.3 第 52 条）。
                row = adapt_row(row)
            pending.append(row)
            # 逐行估算**只**用来提前触发一次封口检查（设计 §:33）；是否真的能封、要不要
            # 退回尾部行，由 `_seal_pending` 里的 `fit_block` 按真实序列化字节判定。
            pending_bytes += payload_bytes([row], spec.row_schema)
            row_index += 1
            if len(pending) >= block_rows or pending_bytes >= block_bytes:
                chunk, spilled = self._seal_pending(spec, ordinal, pending, pending_start)
                ordinal += 1
                yield chunk
                pending_start += len(pending) - len(spilled)
                pending, pending_bytes = list(spilled), 0
        while pending:
            chunk, spilled = self._seal_pending(spec, ordinal, pending, pending_start)
            ordinal += 1
            yield chunk
            pending_start += len(pending) - len(spilled)
            pending = list(spilled)
        yield eof_chunk(
            chunk_id=f"{spec.partition_id}-eof",
            partition_id=spec.partition_id,
            rebuild_spec={
                "format": self.format,
                "gzip": self.zipped,
                "input_id": (self.ds.get("config") or {}).get("input_id"),
                "rows": row_index,
                "elapsed_ms": int((time.monotonic() - started) * 1000),
            },
        )

    def _seal_pending(
        self,
        spec: ReadSpec,
        ordinal: int,
        rows: list[dict[str, Any]],
        start_index: int,
    ) -> tuple[Chunk, list[dict[str, Any]]]:
        """按**实际序列化字节**封一块，返回 `(块, 退回的尾部行)`（设计 §:31/:33）。"""
        max_rows, max_bytes = spec.limits()
        if spec.row_schema is not None:
            # 源值先按冻结 kind 适配（parquet 的 Decimal/日期、JSONL 的结构体等），
            # 做不到就失败关闭；编码层只认平台值，不做隐式转换（台账 §3.3 第 52 条）。
            rows = adapt_rows(rows, spec.row_schema)
        kept, blob, spilled = fit_block(
            rows, spec.row_schema, max_rows=max_rows, max_bytes=max_bytes
        )
        reason = "rows" if len(kept) >= max_rows else ("bytes" if spilled else "rows")
        return self._data_chunk(spec, ordinal, kept, start_index, reason, blob), spilled

    def _data_chunk(
        self,
        spec: ReadSpec,
        ordinal: int,
        rows: list[dict[str, Any]],
        start_index: int,
        reason: str,
        blob: bytes | None = None,
    ) -> Chunk:
        return Chunk(
            kind=CHUNK_KIND_DATA,
            chunk_id=f"{spec.partition_id}-{ordinal:06d}",
            ordinal=ordinal,
            rows=rows,
            partition_id=spec.partition_id,
            record_range={
                "first": [start_index],
                "last": [start_index + len(rows) - 1],
                "order_by": ["__row_index__"],
                "rows": len(rows),
            },
            close_reason=reason,
            source_version={"format": self.format, "gzip": self.zipped},
            schema=spec.row_schema,
        ).seal(blob)

    # -- 写 ----------------------------------------------------------------- #
    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats:
        raise ConnError("readonly", "文件输入在首发是只读的，不支持写回")

    # -- 读取实现 ----------------------------------------------------------- #
    def _iter_rows(self) -> Iterator[dict[str, Any]]:
        if self.format in (FORMAT_CSV, FORMAT_JSONL):
            if self.format == FORMAT_CSV:
                with _open_text(self.path, self.zipped) as handle:
                    reader = csv.DictReader(handle)
                    for row in reader:
                        yield dict(row)
            else:
                with _open_text(self.path, self.zipped) as handle:
                    for line in handle:
                        text = line.strip()
                        if not text:
                            continue
                        value = json.loads(text)
                        yield value if isinstance(value, dict) else {"value": value}
            return
        if self.format == FORMAT_XLSX:
            import openpyxl

            book = openpyxl.load_workbook(self.path, read_only=True, data_only=True)
            try:
                sheet = book.worksheets[0]
                header: list[str] = []
                for index, row in enumerate(sheet.iter_rows(values_only=True)):
                    if index == 0:
                        header = [str(cell) if cell is not None else f"col{pos + 1}" for pos, cell in enumerate(row)]
                        continue
                    yield {name: row[pos] if pos < len(row) else None for pos, name in enumerate(header)}
            finally:
                book.close()
            return
        if self.format == FORMAT_PARQUET:
            import pyarrow.parquet as pq

            # O06：必须流式。`pq.read_table` 会把整个文件读进内存再切片，probe/describe
            # 只要一行也得先吃下全文件；`ParquetFile.iter_batches` 是惰性的，
            # 上游 `_read_rows` 达到 limit 就 break，剩下的批根本不会被拉。
            handle = pq.ParquetFile(self.path)
            names: list[str] = list(handle.schema_arrow.names) if hasattr(handle, "schema_arrow") else []
            for batch in handle.iter_batches(batch_size=PARQUET_BATCH_ROWS):
                payload = batch.to_pylist()
                if not names:
                    names = list(payload[0].keys()) if payload else []
                for record in payload:
                    yield {name: record.get(name) for name in names}
            return
        raise ConnError("unsupported_format", f"未实现的格式 {self.format}")

    def _read_rows(self, *, limit: int) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for row in self._iter_rows():
            rows.append(row)
            if len(rows) >= limit:
                break
        return rows


__all__ = ["FileConnector", "SUPPORTED_FORMATS"]