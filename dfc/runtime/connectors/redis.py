"""NoSQL 类 Connector：Redis（架构 §3.3，附录 D.1 八方法）。

Redis 没有「表」的概念：这里把 **key 前缀**当作逻辑表（`table` = 前缀，空串表示全库），
`SCAN` 游标即续读位点（`checkpoint_kind="none"`，`stable_order=False`，因为 SCAN 顺序
不保证稳定）。写回只做按 key 覆盖（`SET`/`HSET`），不下发任何管理型命令。

驱动 `redis` 未安装时报 `ConnError("driver_missing")`。
"""

from __future__ import annotations

import json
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
from dfc.runtime.connectors.type_map import field_kinds, infer_declaration

SCAN_BATCH = 500

#: 这些冻结类型的值必须是「文本原文」：JSON 解析会把 ``12.30`` 变成 float、把日期串
#: 拆掉精度，再交给 rowschema 就只有拒绝一条路（`dfc-decimal-v1` 要求精确串）。
_TEXTUAL_KINDS = frozenset({"string", "decimal", "date", "datetime", "binary"})


def _redis() -> Any:
    try:
        import redis  # type: ignore

        return redis
    except Exception as exc:  # noqa: BLE001
        raise ConnError(
            "driver_missing",
            "服务端未安装 Redis 驱动（redis），该数据源只能保存、不能探测或读写",
            detail=str(exc)[:200],
        ) from exc


def _decode(raw: Any) -> Any:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", "replace")
        try:
            return json.loads(text)
        except Exception:  # noqa: BLE001
            return text
    return raw


def _decode_as(raw: Any, kind: str | None) -> Any:
    """按冻结类型解值：文本类按 UTF-8 原文，其余走 `_decode`（JSON 解析）。

    **不要用 JSON 解析文本类**：``SET k 12.30`` 经 `json.loads` 变成 float ``12.3``，
    decimal 列会以「拒绝用浮点中转 decimal」失败关闭；日期串同样会被拆散。
    """
    if kind in _TEXTUAL_KINDS and isinstance(raw, (bytes, bytearray)):
        return bytes(raw).decode("utf-8", "replace")
    return _decode(raw)


class RedisConnector(BaseConnector):
    db_type = "redis"
    can_write = True
    time_seal = False

    def __init__(self) -> None:
        super().__init__()
        self.config: dict[str, Any] = {}
        self._client: Any = None

    # -- 连接 --------------------------------------------------------------- #
    def connect(self, ds: dict[str, Any], secret: str) -> None:
        self.doc(ds)
        redis = _redis()
        config = dict(ds.get("config") or {})
        self.config = config
        endpoints = config.get("endpoints") or []
        if not isinstance(endpoints, list):
            endpoints = [endpoints]
        if not endpoints:
            raise ConnError("bad_request", "Redis 必须给 endpoints")
        host, _, port = str(endpoints[0]).partition(":")
        mode = str(config.get("auth_mode") or "none")
        kwargs: dict[str, Any] = {
            "host": host or "127.0.0.1",
            "port": int(port or 6379),
            "socket_connect_timeout": max(self.connect_timeout, 5),
            "socket_timeout": max(self.query_timeout, 10),
            "decode_responses": False,
        }
        if mode == "password":
            kwargs["password"] = secret or None
            if config.get("username"):
                kwargs["username"] = config["username"]
        if int(config.get("db") or 0):
            kwargs["db"] = int(config["db"])
        try:
            self._client = redis.Redis(**kwargs)
            self._client.ping()
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConnError("network", f"连接 Redis 失败：{self.desensitize(str(exc))[:160]}") from exc

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:  # noqa: BLE001
                pass
            self._client = None
        self._closed = True

    def _require(self) -> Any:
        if self._client is None:
            raise ConnError("bad_request", "connector 未连接")
        return self._client

    # -- 元数据 ------------------------------------------------------------- #
    def probe(self) -> ProbeResult:
        started = time.monotonic()
        _redis()
        client = self._require()
        try:
            info = client.info()
            size = int(client.dbsize())
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            return ProbeResult(ok=False, message=f"探测失败：{self.desensitize(str(exc))[:160]}")
        latency = int((time.monotonic() - started) * 1000)
        version = str(info.get("redis_version") or "")
        return ProbeResult(
            ok=True,
            latency_ms=latency,
            server_version=f"Redis {version}".strip(),
            message=f"连接成功（{latency} ms），当前库有 {size} 个键",
            can_metadata=True,
        )

    def list_tables(self) -> list[TableMeta]:
        client = self._require()
        prefixes: dict[str, int] = {}
        cursor = 0
        while True:
            cursor, keys = client.scan(cursor=cursor, count=SCAN_BATCH)
            for key in keys:
                text = key.decode("utf-8", "replace") if isinstance(key, bytes) else str(key)
                prefix = text.split(":", 1)[0] if ":" in text else text
                prefixes[prefix] = prefixes.get(prefix, 0) + 1
            if int(cursor) == 0:
                break
        return [TableMeta(schema="", name=name, row_est=count) for name, count in sorted(prefixes.items())]

    def describe_table(self, schema: str, table: str) -> TableMeta:
        rows = self._scan_rows(table, limit=20)
        names: list[str] = []
        for row in rows:
            for key in row:
                if key not in names:
                    names.append(key)
        if not names:
            raise ConnError("not_found", f"前缀 {table or '*'} 下没有可读的键")
        columns = []
        for index, name in enumerate(names):
            # `_scan_rows` 的行是按 Redis 类型组装过的（hash 展开成字段、string/list 落在
            # `value`），所以按**抽样值**推声明，不能再一律写 "str"。
            kind, note = infer_declaration((row.get(name) for row in rows), where=name)
            columns.append(
                ColumnMeta(
                    name=name,
                    type=kind,
                    nullable=True,
                    key="pk" if name == "_key" else "",
                    ordinal=index + 1,
                    comment=note or "",
                )
            )
        return TableMeta(schema="", name=table or "*", primary_key=["_key"], columns=columns)

    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult:
        size = max(1, min(int(limit or 0) or 50, MAX_SAMPLE_ROWS))
        started = time.monotonic()
        rows = self._scan_rows(table, limit=size + 1)
        truncated = len(rows) > size
        rows = rows[:size]
        names: list[str] = []
        for row in rows:
            for key in row:
                if key not in names:
                    names.append(key)
        from dfc.common.codec import encode_value

        columns = [
            {
                "name": name,
                "type": infer_declaration((row.get(name) for row in rows), where=name)[0],
                "nullable": True,
            }
            for name in names
        ]
        return SampleResult(
            columns=columns,
            rows=[[encode_value(row.get(name)) for name in names] for row in rows],
            row_count=len(rows),
            truncated=truncated,
            order_by=[],
            stable_order=False,
            ms=int((time.monotonic() - started) * 1000),
            chunk_hint="",
        )

    def _scan_rows(self, prefix: str, *, limit: int) -> list[dict[str, Any]]:
        client = self._require()
        pattern = f"{prefix}*" if prefix else "*"
        rows: list[dict[str, Any]] = []
        cursor = 0
        while len(rows) < limit:
            cursor, keys = client.scan(cursor=cursor, match=pattern, count=SCAN_BATCH)
            for key in keys[: limit - len(rows)]:
                text = key.decode("utf-8", "replace") if isinstance(key, bytes) else str(key)
                kind = client.type(text)
                kind_text = kind.decode() if isinstance(kind, bytes) else str(kind)
                if kind_text == "hash":
                    payload = {k.decode("utf-8", "replace"): _decode(v) for k, v in client.hgetall(text).items()}
                elif kind_text == "string":
                    payload = {"value": _decode(client.get(text))}
                elif kind_text == "list":
                    payload = {"value": [_decode(item) for item in client.lrange(text, 0, 49)]}
                elif kind_text == "set":
                    payload = {"value": [_decode(item) for item in list(client.sscan_iter(text))[:50]]}
                elif kind_text == "zset":
                    payload = {"value": [_decode(item) for item, _ in client.zscan_iter(text)][:50]}
                else:
                    payload = {"value": None}
                payload["_key"] = text
                payload["_type"] = kind_text
                rows.append(payload)
            if int(cursor) == 0:
                break
        return rows

    # -- 读（执行面） ------------------------------------------------------- #
    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:
        client = self._require()
        prefix = spec.table or ""
        pattern = f"{prefix}*" if prefix else "*"
        block_rows, block_bytes = spec.limits()
        started = time.monotonic()
        cursor = int(spec.start_after[0]) if spec.start_after else 0
        # 读路径按冻结 schema 解值：文本类不做 JSON 解析（见 `_decode_as`）。
        kinds = field_kinds(spec.row_schema) if spec.row_schema is not None else {}
        value_kind = kinds.get("value")
        ordinal = 0
        total = 0
        #: 当前 SCAN 页里还没进块的键。块上限（行数/字节）会在页中间截断，剩下的键必须留到
        #: 下一块，不能随游标前进丢掉（O01：一页 3 键、`block_rows=1` 时曾只剩第一行）。
        pending: list[Any] = []
        #: 产生 `pending` 的那次 SCAN 的入参游标：块在页中间截断时，重建要从这里重扫，
        #: 因为页内剩余键只在内存里。
        page_cursor = cursor
        while True:
            if not pending:
                page_cursor = cursor
                cursor, keys = client.scan(cursor=cursor, match=pattern, count=SCAN_BATCH)
                pending = list(keys)
            block: list[dict[str, Any]] = []
            block_size = 0
            reason = "rows"
            while pending:
                key = pending[0]
                text = key.decode("utf-8", "replace") if isinstance(key, bytes) else str(key)
                value = _decode_as(client.get(text), value_kind)
                record = {"_key": text, "value": value}
                size = payload_bytes([record], spec.row_schema)
                if block and block_size + size > block_bytes:
                    reason = "bytes"
                    break
                pending.pop(0)
                block.append(record)
                block_size += size
                if len(block) >= block_rows:
                    break
                if block_size >= block_bytes:
                    reason = "bytes"
                    break
            if block:
                resume = page_cursor if pending else cursor
                yield Chunk(
                    kind=CHUNK_KIND_DATA,
                    chunk_id=f"{spec.partition_id}-{ordinal:06d}",
                    ordinal=ordinal,
                    rows=block,
                    partition_id=spec.partition_id,
                    record_range={"scan_cursor": int(resume), "rows": len(block)},
                    close_reason=reason,
                    source_version={"pattern": pattern},
                    schema=spec.row_schema,
                ).seal()
                ordinal += 1
                total += len(block)
            if not pending and int(cursor) == 0:
                break
        yield eof_chunk(
            chunk_id=f"{spec.partition_id}-eof",
            partition_id=spec.partition_id,
            rebuild_spec={
                "pattern": pattern,
                "scan_cursor": int(cursor),
                "chunks": ordinal,
                "rows": total,
                "elapsed_ms": int((time.monotonic() - started) * 1000),
            },
        )

    # -- 写（执行面） ------------------------------------------------------- #
    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats:
        client = self._require()
        match_keys = list(spec.match_keys)
        if not match_keys:
            raise ConnError("bad_request", "Redis 写回必须指定主键字段（match_keys），用作 key")
        if match_keys != ["_key"] and "_key" not in match_keys:
            raise ConnError("bad_request", "Redis 写回的主键必须是 _key（键名）")
        started = time.monotonic()
        written = 0
        batches = 0
        try:
            for chunk in chunks:
                if chunk.is_eof:
                    continue
                batch: list[str] = []
                for record in chunk.rows:
                    key = record.get("_key")
                    if not key:
                        raise ConnError("bad_request", "写回记录缺少 _key")
                    if "value" in record and len(record) <= 2:
                        client.set(str(key), json.dumps(record["value"], ensure_ascii=False, default=str))
                    else:
                        payload = {
                            name: json.dumps(value, ensure_ascii=False, default=str)
                            for name, value in record.items()
                            if name not in ("_key", "_type")
                        }
                        client.hset(str(key), mapping=payload)
                    batch.append(str(key))
                if batch:
                    written += len(batch)
                    batches += 1
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConnError(
                "unknown",
                f"写回结果未知，需人工对账：{self.desensitize(str(exc))[:160]}",
            ) from exc
        return WriteStats(rows_written=written, batches=batches, ms=int((time.monotonic() - started) * 1000))


__all__ = ["RedisConnector"]