"""NoSQL 类 Connector：MongoDB（架构 §3.3，附录 D.1 八方法）。

- 集合相当于「表」，`_id` 是天然主键，也是唯一可证明的全序游标（`checkpoint_kind="none"`
  之外本实现按 `_id` 做 keyset 续读，因此 `stable_order=True` 仅当服务端确认 `_id` 有索引；
  这里保守声明 `stable_order=True` 因为 `_id` 索引总是存在）。
- 写回只做按主键 upsert（§3.7）：`replace_one(filter, doc, upsert=True)`；不下发 DDL。
- 驱动 `pymongo` 未安装时报 `ConnError("driver_missing")`。
"""

from __future__ import annotations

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
    payload_bytes,
)
from dfc.runtime.connectors.type_map import infer_declaration, row_adaptor


def _pymongo() -> Any:
    try:
        import pymongo  # type: ignore

        return pymongo
    except Exception as exc:  # noqa: BLE001
        raise ConnError(
            "driver_missing",
            "服务端未安装 MongoDB 驱动（pymongo），该数据源只能保存、不能探测或读写",
            detail=str(exc)[:200],
        ) from exc




def _io_binding_ops() -> Any:
    """按需导入 `dfc.runtime.step.io_binding`。

    顶层导入会成环：`step.io_binding` → `step/__init__` → `resources` → 连接器注册表 →
    本模块。运行期真正用到冻结声明时再导入，环在那一刻早已解开。
    """
    from importlib import import_module

    return import_module("dfc.runtime.step.io_binding")


def _frozen_binding(spec: Any) -> dict[str, Any] | None:
    """取步骤层挂上来的冻结 I/O 声明（架构 §4.2.1）。

    `ReadSpec`/`WriteSpec` 是连接器公共形状，没有绑定字段：步骤层构规格时把冻结条目
    挂成额外属性 `io_binding`，连接器只在**有**的时候按声明适配，没有就沿用历史行为
    （不猜映射、不把缺失当空）。形状不对由 `io_binding` 层自己报错。
    """
    binding = getattr(spec, "io_binding", None)
    if binding is None:
        return None
    if not isinstance(binding, dict):
        raise ConnError(
            "bad_request",
            f"冻结 I/O 声明必须是对象，实际 {type(binding).__name__}",
        )
    return binding


def _io_binding_errors(ops: Any) -> tuple[type[BaseException], ...]:
    """适配层抛的两类错误：`io_binding` 自己的接线错误与 `io_adapter` 的形状错误。

    两者都带 `message`，且都表示「外部值与冻结声明对不上」——给客户库侧的调用方看时
    是同一个 `bad_request`，所以统一按它们包成 `ConnError`，不让适配层的异常裸奔。
    """
    from dfc.runtime.io_adapter import IoAdapterError

    return (ops.IoBindingError, IoAdapterError)


class MongoConnector(BaseConnector):
    db_type = "mongodb"
    can_write = True
    time_seal = False

    def __init__(self) -> None:
        super().__init__()
        self.config: dict[str, Any] = {}
        self.database: str = ""
        self._client: Any = None

    # -- 连接 --------------------------------------------------------------- #
    def connect(self, ds: dict[str, Any], secret: str) -> None:
        self.doc(ds)
        pymongo = _pymongo()
        config = dict(ds.get("config") or {})
        self.config = config
        self.database = str(config.get("database") or "")
        if not self.database:
            raise ConnError("bad_request", "MongoDB 必须指定 database")
        mode = str(config.get("auth_mode") or "none")
        timeout_ms = max(self.connect_timeout, 5) * 1000
        try:
            if mode == "uri":
                uri = str(config.get("uri") or "")
                if not uri:
                    raise ConnError("bad_request", "auth_mode=uri 时必须给 uri")
                self._client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=timeout_ms)
            else:
                hosts = config.get("endpoints") or []
                if not isinstance(hosts, list):
                    hosts = [hosts]
                kwargs: dict[str, Any] = {"serverSelectionTimeoutMS": timeout_ms}
                if mode == "password":
                    kwargs["username"] = config.get("username")
                    kwargs["password"] = secret or None
                self._client = pymongo.MongoClient([str(item) for item in hosts], **kwargs)
            self._client.admin.command("ping")
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConnError("network", f"连接 MongoDB 失败：{self.desensitize(str(exc))[:160]}") from exc

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:  # noqa: BLE001
                pass
            self._client = None
        self._closed = True

    def _db(self) -> Any:
        if self._client is None:
            raise ConnError("bad_request", "connector 未连接")
        return self._client[self.database]

    # -- 元数据 ------------------------------------------------------------- #
    def probe(self) -> ProbeResult:
        started = time.monotonic()
        _pymongo()
        try:
            info = self._client.server_info()
            names = self._db().list_collection_names()
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            return ProbeResult(ok=False, message=f"探测失败：{self.desensitize(str(exc))[:160]}")
        latency = int((time.monotonic() - started) * 1000)
        version = str(info.get("version") or "")
        return ProbeResult(
            ok=True,
            latency_ms=latency,
            server_version=f"MongoDB {version}".strip(),
            message=f"连接成功（{latency} ms），可见 {len(names)} 个集合",
            can_metadata=True,
        )

    def list_tables(self) -> list[TableMeta]:
        names = sorted(self._db().list_collection_names())
        return [TableMeta(schema=self.database, name=name) for name in names]

    def describe_table(self, schema: str, table: str) -> TableMeta:
        if not table:
            raise ConnError("bad_request", "集合名不能为空")
        collection = self._db()[table]
        docs = list(collection.find().limit(20))
        names: list[str] = []
        for document in docs:
            for key in document:
                if key not in names:
                    names.append(key)
        columns = []
        for index, name in enumerate(names):
            kind, note = infer_declaration((document.get(name) for document in docs), where=name)
            columns.append(
                ColumnMeta(
                    name=name,
                    type=kind,
                    nullable=True,
                    key="pk" if name == "_id" else "",
                    ordinal=index + 1,
                    comment=note or "",
                )
            )
        if not columns:
            raise ConnError("not_found", f"集合 {table} 没有可推断的字段")
        return TableMeta(schema=self.database, name=table, primary_key=["_id"], columns=columns)

    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult:
        if not table:
            raise ConnError("bad_request", "集合名不能为空")
        size = max(1, min(int(limit or 0) or 50, MAX_SAMPLE_ROWS))
        started = time.monotonic()
        collection = self._db()[table]
        order = list(order_by or ["_id"])
        cursor = collection.find().sort([(field, 1) for field in order]).limit(size + 1)
        documents = list(cursor)
        truncated = len(documents) > size
        documents = documents[:size]
        names: list[str] = []
        for document in documents:
            for key in document:
                if key not in names:
                    names.append(key)
        from dfc.common.codec import encode_value

        columns = [
            {
                "name": name,
                "type": infer_declaration((document.get(name) for document in documents), where=name)[0],
                "nullable": True,
            }
            for name in names
        ]
        return SampleResult(
            columns=columns,
            rows=[[encode_value(document.get(name)) for name in names] for document in documents],
            row_count=len(documents),
            truncated=truncated,
            order_by=order,
            stable_order=True,
            ms=int((time.monotonic() - started) * 1000),
            chunk_hint="_id",
        )

    # -- 读（执行面） ------------------------------------------------------- #
    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:
        table = spec.table
        if not table:
            raise ConnError("bad_request", "MongoDB 读取必须指定集合（table）")
        block_rows, block_bytes = spec.limits()
        binding = _frozen_binding(spec)
        collection = self._db()[table]
        started = time.monotonic()
        ordinal = 0
        # BSON 规定不带时区的 datetime 就是 UTC，这里作为**显式**口径传给适配层；
        # 适配只作用于进块的副本，游标仍用原始 `_id`（字符串与 ObjectId 的排序不同，混用会破坏分页）。
        adapt_row = (
            row_adaptor(spec.row_schema, assume_utc=True)
            if spec.row_schema is not None
            else None
        )
        last_key = spec.start_after[0] if spec.start_after else None
        while True:
            query: dict[str, Any] = {}
            if last_key is not None:
                query["_id"] = {"$gt": last_key}
            documents = list(collection.find(query).sort([("_id", 1)]).limit(block_rows))
            if not documents:
                break
            block: list[dict[str, Any]] = []
            block_size = 0
            reason = "rows"
            raw_last: dict[str, Any] | None = None
            for document in documents:
                row = adapt_row(document) if adapt_row is not None else document
                size = payload_bytes([row], spec.row_schema)
                if block and block_size + size > block_bytes:
                    reason = "bytes"
                    break
                block.append(row)
                raw_last = document
                block_size += size
                if len(block) >= block_rows:
                    break
                if block_size >= block_bytes:
                    reason = "bytes"
                    break
            if not block:
                break
            if binding is not None:
                ops = _io_binding_ops()
                try:
                    block = ops.rows_in(binding, block)
                except _io_binding_errors(ops) as exc:
                    raise ConnError("bad_request", f"MongoDB 读取不符合冻结 I/O 声明：{exc.message}") from exc
                if not block:
                    # 声明把整块都映射掉了：没有可交付的行，继续下一页而不是封空块
                    last_key = (raw_last or documents[-1]).get("_id")
                    if len(documents) < block_rows:
                        break
                    continue
                block_size = sum(payload_bytes([row], spec.row_schema) for row in block)
            yield Chunk(
                kind=CHUNK_KIND_DATA,
                chunk_id=f"{spec.partition_id}-{ordinal:06d}",
                ordinal=ordinal,
                rows=block,
                partition_id=spec.partition_id,
                record_range={
                    "order_by": ["_id"],
                    "first": [str(block[0].get("_id"))],
                    "last": [str(block[-1].get("_id"))],
                    "rows": len(block),
                },
                close_reason=reason,
                source_version={"database": self.database, "collection": table},
                schema=spec.row_schema,
            ).seal()
            ordinal += 1
            last_key = (raw_last or block[-1]).get("_id")
            if len(documents) < block_rows and len(block) == len(documents):
                break
        yield eof_chunk(
            chunk_id=f"{spec.partition_id}-eof",
            partition_id=spec.partition_id,
            rebuild_spec={
                "database": self.database,
                "collection": table,
                "last_id": str(last_key) if last_key is not None else None,
                "chunks": ordinal,
                "elapsed_ms": int((time.monotonic() - started) * 1000),
            },
        )

    # -- 写（执行面） ------------------------------------------------------- #
    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats:
        pymongo = _pymongo()
        table = spec.table
        if not table:
            raise ConnError("bad_request", "MongoDB 写回必须指定集合（table）")
        match_keys = list(spec.match_keys)
        if not match_keys:
            raise ConnError("bad_request", "NoSQL 写回必须指定主键（match_keys），否则无法 upsert")
        binding = _frozen_binding(spec)
        if binding is not None:
            mapping = binding.get("mapping")
            cardinality = mapping.get("cardinality") if isinstance(mapping, dict) else None
            if cardinality == "many":
                raise ConnError(
                    "bad_request",
                    "MongoDB 写回的边界是一行一条文档：冻结声明是 many（整包一个值），"
                    "本连接器不支持把整包静默拆成多次 upsert，请改成 one 再写回",
                )
            if cardinality != "one":
                raise ConnError(
                    "bad_request",
                    f"MongoDB 写回要求冻结声明的 cardinality 是 one，实际 {cardinality!r}",
                )
        collection = self._db()[table]
        started = time.monotonic()
        written = 0
        batches = 0
        try:
            for chunk in chunks:
                if chunk.is_eof:
                    continue
                rows = list(chunk.rows)
                if binding is not None:
                    if len(rows) != 1:
                        raise ConnError(
                            "bad_request",
                            f"MongoDB 写回一条记录对应一条文档：本块有 {len(rows)} 行，"
                            "声明是 one，不能整块拼成一条",
                        )
                    ops = _io_binding_ops()
                    try:
                        document = ops.value_out(binding, rows)
                    except _io_binding_errors(ops) as exc:
                        raise ConnError(
                            "bad_request",
                            f"MongoDB 写回不符合冻结 I/O 声明：{exc.message}",
                        ) from exc
                    if not isinstance(document, dict):
                        raise ConnError(
                            "bad_request",
                            f"冻结声明把一行映射成了 {type(document).__name__}，写回只接受文档",
                        )
                    rows = [document]
                operations = []
                for record in rows:
                    filter_doc = {field: record.get(field) for field in match_keys}
                    operations.append(
                        pymongo.ReplaceOne(filter_doc, record, upsert=True)
                    )
                if not operations:
                    continue
                collection.bulk_write(operations, ordered=True)
                written += len(operations)
                batches += 1
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            # 结果未知：按 §3.7 停止并交人工对账，不做自动重跑
            raise ConnError(
                "unknown",
                f"写回结果未知，需人工对账：{self.desensitize(str(exc))[:160]}",
            ) from exc
        return WriteStats(rows_written=written, batches=batches, ms=int((time.monotonic() - started) * 1000))


__all__ = ["MongoConnector"]