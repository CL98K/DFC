"""SQL 类 Connector（PostgreSQL / MySQL），架构设计 §3.3、§3.5–§3.7、附录 D.1。

一处实现覆盖两个驱动：SQL 的元数据查询、keyset 分页、UPSERT 都是同一套逻辑，
差异只在占位符风格、标识符引号、系统表与 UPSERT 语法上，由子类覆盖若干钩子。

纪律（与设计文档逐条对应）：

1. `connect/probe/list_tables/describe_table/sample` 用短超时（连接 5s / 查询 10s），
   `read_chunks/write_chunks` 用长超时池——两类由两个独立的 connector 实例承担，
   调用方（接口面 / worker）分别构造，**本模块内部不共用连接**（§3.8 硬规则一）。
2. 探测必须真的跑一次 `list_tables`（限 1 条），否则「已连接但无元数据权限」会被
   误报成成功（§3.5.1）。
3. 采样有界（1..200，越界夹取不报错）、有确定序、序列化安全，并把切块候选列建议
   一并返回（§3.5.4）。
4. 表模式读取走 **keyset 分页**（有稳定全序时），因此内存有界且可从任意块续读；
   没有可靠全序时整表单次流式扫描、必须读到游标尾，绝不拿一个受限批次充当整表
   （设计 §:91「无稳定全序时不使用无 ORDER BY 的 LIMIT/OFFSET」）；
   raw SQL 模式只发一条 SELECT，用服务端游标流式取，不隐式注入分页/排序（§3.6.4）。
5. 写回只有 UPSERT 一种语义；本模块不下发 DDL、不清空目标、不加隐藏去重键，
   MySQL 出现多个唯一约束导致 ON DUPLICATE KEY 语义有歧义时直接拒绝（§3.7.1）。
6. 异常一律转成 `ConnError`，`detail` 已脱敏；「表或列不存在」额外带
   `needs_alert=True`，让上层产生 warn 级告警（§3.9）。
"""

from __future__ import annotations

import contextlib
import datetime as dt
import decimal
import time
import uuid
from collections.abc import Mapping as _Mapping
from typing import Any, Iterable, Iterator, Sequence

from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    MAX_SAMPLE_ROWS,
    WORKER_QUERY_TIMEOUT,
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
    redact,
)
from dfc.runtime.connectors.type_map import adapt_value, field_kinds

#: 驱动异常 → ConnError.kind。按类名/文本匹配，缺驱动的环境不会因 import 而崩。
_OVERLOAD_HINTS = ("TooManyConnections", "Too many connections", "Lock wait timeout", "deadlock")
_NOT_FOUND_HINTS = (
    "UndefinedTable",
    "UndefinedColumn",
    "ProgrammingError",
    "doesn't exist",
    "Unknown column",
    "Unknown table",
    "Unknown database",
)
_AUTH_HINTS = ("access denied", "authentication failed", "password authentication failed", "role ")
_NETWORK_CLASSES = ("OperationalError", "InterfaceError", "TimeoutError", "PoolTimeout")
_TYPE_HINTS = ("invalid input syntax", "cannot be cast", "DataError", "Incorrect")


def _classify(exc: Exception, *, action: str) -> ConnError:
    """把驱动异常映射成 §3.9 的失败分类（可重试 / 立即失败 / 需告警）。"""
    name = type(exc).__name__
    text = f"{name}: {exc}"
    lowered = text.lower()
    detail = redact(text)

    if any(hint in text for hint in _OVERLOAD_HINTS):
        return ConnError("overload", f"源库繁忙，{action}失败，稍后重试", detail=detail)
    if any(hint in lowered for hint in _AUTH_HINTS):
        return ConnError("auth", f"认证失败：{action}被源库拒绝，请检查账号或口令", detail=detail)
    if any(hint in text for hint in _NOT_FOUND_HINTS):
        return ConnError("not_found", f"目标表或列不存在（{action}）", detail=detail)
    if any(name == token or name.startswith(token) for token in _NETWORK_CLASSES):
        return ConnError("network", f"与源库的网络连接中断（{action}）", detail=detail)
    if any(hint in text for hint in _TYPE_HINTS):
        return ConnError("type", f"字段类型不匹配（{action}）", detail=detail)
    return ConnError("unknown", f"{action}失败：{redact(str(exc))[:200]}", detail=detail)


class _CursorCtx:
    """pymysql 游标不支持 `with`，统一包一层上下文管理器。"""

    def __init__(self, cursor: Any) -> None:
        self._cursor = cursor

    def __enter__(self) -> Any:
        return self._cursor

    def __exit__(self, *_exc: Any) -> None:
        try:
            self._cursor.close()
        except Exception:  # noqa: BLE001
            pass


@contextlib.contextmanager
def _local_statement_timeout(conn: Any, milliseconds: int) -> Iterator[Any]:
    """事务内收紧语句超时（PG 的 `SET LOCAL`：提交即还原，不污染后续读取预算）。"""
    with conn.transaction():
        with _CursorCtx(conn.cursor()) as cur:
            cur.execute("SET LOCAL statement_timeout = %s", [milliseconds])
        yield conn


@contextlib.contextmanager
def _session_statement_timeout(conn: Any, milliseconds: int) -> Iterator[Any]:
    """会话级语句超时（MySQL 的 `max_execution_time`），退出时复位为 0（不限制）。"""
    with _CursorCtx(conn.cursor()) as cur:
        cur.execute("SET SESSION max_execution_time = %s", [milliseconds])
    try:
        yield conn
    finally:
        try:
            with _CursorCtx(conn.cursor()) as cur:
                cur.execute("SET SESSION max_execution_time = %s", [0])
        except Exception:  # noqa: BLE001
            pass


class SqlConnector(BaseConnector):
    """SQL 公共实现。子类覆盖驱动相关的钩子。"""

    db_type = "sql"
    can_write = True
    #: 批式源没有时间封口（§3.6.2）；持续源（MQ/FILE 尾随）在子类里打开。
    time_seal = False

    def __init__(self) -> None:
        super().__init__()
        self.config: dict[str, Any] = {}
        self.secret: str = ""
        self._conn: Any = None

    # -- 钩子（子类覆盖） --------------------------------------------------- #
    def _open(self) -> Any:  # pragma: no cover - 子类覆盖
        raise NotImplementedError

    def _quote(self, ident: str) -> str:  # pragma: no cover
        raise NotImplementedError

    def _placeholder(self, index: int) -> str:  # pragma: no cover
        raise NotImplementedError

    def _metadata_tables_sql(self, schema: str | None) -> tuple[str, list[Any]]:  # pragma: no cover
        raise NotImplementedError

    def _metadata_columns_sql(self, schema: str, table: str) -> tuple[str, list[Any]]:  # pragma: no cover
        raise NotImplementedError

    def _version(self, cur: Any) -> str:  # pragma: no cover
        raise NotImplementedError

    def _upsert_sql(self, spec: WriteSpec, columns: list[str], nrows: int) -> str:  # pragma: no cover
        raise NotImplementedError

    def _stream_cursor(self, conn: Any, label: str) -> Any:
        """服务端游标（PG 用命名游标，MySQL 用 SSCursor）。"""
        return conn.cursor()

    def _stream_scope(self, conn: Any) -> Any:
        """流式读期间的作用域：MySQL 的 SSCursor 直接可用，不需要事务。"""
        return contextlib.nullcontext()

    def _instant_fields(self, description: Sequence[Any]) -> frozenset[str]:
        """哪些列的值需要按「瞬时」解释（默认没有）。

        PG 的 `timestamptz` 由驱动直接给带时区的 `datetime`，不需要额外补；
        MySQL 的 `TIMESTAMP` 给 naive 值、语义却是 UTC 瞬时，故在子类里覆盖。
        """
        return frozenset()

    def _query(self, conn: Any, sql: str, params: list[Any]) -> tuple[list[Any], list[str]]:
        rows, names, _description = self._query_full(conn, sql, params)
        return rows, names

    def _query_full(
        self, conn: Any, sql: str, params: list[Any]
    ) -> tuple[list[Any], list[str], Sequence[Any]]:
        """带 `description` 的查询（读取路径要按列类型区分 wall/instant）。

        `description` 只在读路径用：类型适配需要知道「这一列是不是 MySQL TIMESTAMP」，
        而 `_query` 的其它调用方（探测/采样/元数据）不关心类型，故拆出 `_query_full`。
        """
        with self._cursor(conn) as cur:
            cur.execute(sql, params) if params else cur.execute(sql)
            rows = cur.fetchall()
            description = list(cur.description or [])
            names = [item[0] for item in description]
        return rows, names, description

    def _cursor(self, conn: Any = None):
        target = conn if conn is not None else self._ensure_conn()
        return _CursorCtx(target.cursor())

    # -- 生命周期 ----------------------------------------------------------- #
    def connect(self, ds: dict[str, Any], secret: str) -> None:
        """凭据只从 `secret` 来：不读环境变量，也让 `config` 里可能残留的口令键失效。"""
        self.doc(ds)
        cfg = dict(ds.get("config") or {})
        for field in ("host", "port", "db_name", "database", "user", "username", "ssl"):
            if field in ds and field not in cfg:
                cfg[field] = ds[field]
        for key in ("password", "passwd", "pwd"):
            cfg.pop(key, None)
        self.config = cfg
        self.secret = secret if isinstance(secret, str) else ""
        self._close_quietly()
        try:
            self._conn = self._open()
        except Exception as exc:  # noqa: BLE001 - 统一分类
            raise _classify(exc, action="连接") from exc

    def _close_quietly(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def close(self) -> None:
        self._close_quietly()
        self._closed = True

    def _ensure_conn(self) -> Any:
        if self._conn is None:
            self.connect(self.ds, self.secret)
        return self._conn

    # -- 探测 --------------------------------------------------------------- #
    def _probe_scope(self) -> Any:
        """探测期间的语句超时作用域（默认不额外收紧）。

        连接级超时按**读预算**设（`max(query_timeout, WORKER_QUERY_TIMEOUT)`），
        探测预算更短（`query_timeout`，默认 10s）：下限大于预算等于探测永远等到
        读预算才失败。子类在探测期间把语句超时收紧到探测预算、退出即还原，
        读路径的预算不受影响（审计 O07）。
        """
        return contextlib.nullcontext()

    def probe(self) -> ProbeResult:
        started = time.monotonic()
        try:
            with self._probe_scope(), self._cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
                latency = int((time.monotonic() - started) * 1000)
                version = self._version(cur)
                # 探测必须真的读一次元数据（限 1 条），否则「有连接无权限」会误判成功
                sql, params = self._metadata_tables_sql(None)
                cur.execute(sql + self._limit_clause(1), params)
                cur.fetchall()
        except Exception as exc:  # noqa: BLE001
            err = _classify(exc, action="探测")
            if err.kind == "not_found":
                err = ConnError(
                    "permission", "已连接，但读不到表清单（缺少元数据权限）", detail=err.detail
                )
            return ProbeResult(ok=False, latency_ms=None, message=err.message)
        return ProbeResult(
            ok=True,
            latency_ms=latency,
            server_version=version,
            message=f"连接成功（{latency} ms）",
            can_metadata=True,
        )

    # -- 元数据 ------------------------------------------------------------- #
    def list_tables(self) -> list[TableMeta]:
        sql, params = self._metadata_tables_sql(None)
        try:
            rows, _names = self._query(self._ensure_conn(), sql, params)
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, action="读取表清单") from exc
        return [
            TableMeta(
                schema=str(row[0] or ""),
                name=str(row[1]),
                comment=str(row[2] or ""),
                row_est=int(row[3]) if len(row) > 3 and row[3] is not None else None,
            )
            for row in rows
        ]

    def describe_table(self, schema: str, table: str) -> TableMeta:
        if not table:
            raise ConnError("bad_request", "缺少表名")
        sql, params = self._metadata_columns_sql(schema or "", table)
        try:
            rows, _names = self._query(self._ensure_conn(), sql, params)
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, action="读取表结构") from exc
        if not rows:
            raise ConnError("not_found", f"表 {schema + '.' if schema else ''}{table} 不存在")
        columns: list[ColumnMeta] = []
        primary: list[str] = []
        for ordinal, row in enumerate(rows, start=1):
            name = str(row[0])
            key = str(row[3] or "").lower() if len(row) > 3 else ""
            columns.append(
                ColumnMeta(
                    name=name,
                    type=str(row[1] or ""),
                    nullable=bool(row[2]),
                    key=key,
                    ordinal=ordinal,
                    comment=str(row[4] or "") if len(row) > 4 else "",
                )
            )
            if key == "pk":
                primary.append(name)
        return TableMeta(schema=schema or "", name=table, primary_key=primary, columns=columns)

    # -- 采样 --------------------------------------------------------------- #
    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult:
        """有界只读采样（§3.5.4）：limit 夹取 1..200，越界不报错。"""
        size = max(1, min(int(limit or 0) or 50, MAX_SAMPLE_ROWS))
        meta = self.describe_table(schema, table)
        known = {column.name for column in meta.columns}
        requested = [str(item).strip() for item in (order_by or []) if str(item).strip()]
        for field in requested:
            if field not in known:
                raise ConnError("bad_request", f"排序字段 {field} 不在表里")
        chunk_hint = _chunk_hint(meta)
        effective = list(requested)
        # 只有主键（或唯一键）才能证明全序；其余排序键给 stable_order=false
        stable = bool(effective) and all(
            any(column.name == field and column.key in ("pk", "uk") for column in meta.columns)
            for field in effective
        )
        if not effective:
            if meta.primary_key:
                effective = list(meta.primary_key)
                stable = True
            elif chunk_hint:
                effective = [chunk_hint]
                stable = True
        sql = f"SELECT * FROM {self._qualified(schema, table)}"
        if effective:
            sql += " ORDER BY " + ", ".join(self._quote(field) for field in effective)
        sql += self._limit_clause(size + 1)
        started = time.monotonic()
        try:
            rows, names = self._query(self._ensure_conn(), sql, [])
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, action="采样") from exc
        truncated = len(rows) > size
        rows = rows[:size]
        types = {column.name: column.type for column in meta.columns}
        nullable = {column.name: column.nullable for column in meta.columns}
        columns = [
            {"name": name, "type": types.get(name, ""), "nullable": nullable.get(name, True)}
            for name in names
        ]
        return SampleResult(
            columns=columns,
            rows=[_row_values(row) for row in rows],
            row_count=len(rows),
            truncated=truncated,
            order_by=effective,
            stable_order=bool(stable),
            ms=int((time.monotonic() - started) * 1000),
            chunk_hint=chunk_hint,
        )

    # -- 读（执行面） ------------------------------------------------------- #
    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:
        """按块产出 DATA，末尾产出独立 EOF（§3.3.2、§3.6）。"""
        if spec.sql:
            yield from self._read_raw(spec)
        else:
            yield from self._read_keyset(spec)

    def _read_keyset(self, spec: ReadSpec) -> Iterator[Chunk]:
        """表模式：keyset 分页，内存有界、可从任意块续读（§3.6.6）。"""
        if not spec.table:
            raise ConnError("bad_request", "读取规格缺少表名或 SQL")
        conn = self._ensure_conn()
        block_rows, block_bytes = spec.limits()
        declared = [str(item) for item in (spec.order_by or [])]
        order = list(declared)
        if order:
            # 声明的排序键不一定构成全序（非唯一列，或复合主键的一部分）：续读谓词
            # `WHERE (a) > (x)` 会跳过 `a = x` 的其余行 —— 静默丢数据。主键里缺的列
            # 按主键顺序补成 tie-breaker；主键本身唯一且非空，补完才是真全序
            # （设计 §:87「排序分量必须唯一且非空」+ §3.6.6「可从任意块续读」）。
            meta = self.describe_table(spec.schema, spec.table)
            for column in meta.primary_key:
                name = str(column)
                if name not in order:
                    order.append(name)
        else:
            # 自动排序键只认主键：时间列 / 普通索引列有重复值，拿它们翻页会静默丢行；
            # 「唯一但可空」的列也不构成全序（设计 §:87「排序分量必须唯一且非空」）。
            meta = self.describe_table(spec.schema, spec.table)
            order = [str(item) for item in meta.primary_key]
        if not order:
            # 没有可靠全序：不伪造 ORDER BY，也不用无 ORDER BY 的 LIMIT/OFFSET 分页，
            # 整表单次流式扫描、按实际序列化字节封块，必须读到游标尾才产出 EOF
            # （设计 §:91）。失败只能整次重跑，可从任意块续读的承诺只属于 keyset。
            started = time.monotonic()
            projection = (
                ", ".join(self._quote(column) for column in spec.columns)
                if spec.columns
                else "*"
            )
            sql = f"SELECT {projection} FROM {self._qualified(spec.schema, spec.table)}"
            yield from self._scan_stream(sql, spec, [])
            yield self._eof(spec, started)
            return
        cursor_key = list(spec.start_after) if spec.start_after else None
        adapt_one = None
        projection = ", ".join(self._quote(column) for column in spec.columns) if spec.columns else "*"
        if spec.columns:
            # 游标列必须在投影里：`_key_of` 从块末行取位点，缺列会退化成 None，
            # 下一页 `WHERE (id) > (NULL)` 读成空 —— 整段数据静默丢失。发 SQL 前就拒绝。
            missing = [field for field in order if field not in {str(item) for item in spec.columns}]
            if missing:
                raise ConnError(
                    "bad_request",
                    f"投影缺少游标列 {', '.join(missing)}：keyset 分页要求排序列同时在读取列里",
                )
        ordinal = 0
        started = time.monotonic()
        while True:
            sql = f"SELECT {projection} FROM {self._qualified(spec.schema, spec.table)}"
            params: list[Any] = []
            if cursor_key:
                placeholders = ", ".join(self._placeholder(i + 1) for i in range(len(order)))
                sql += " WHERE (" + ", ".join(self._quote(field) for field in order) + f") > ({placeholders})"
                params.extend(cursor_key)
            sql += " ORDER BY " + ", ".join(self._quote(field) for field in order)
            sql += self._limit_clause(block_rows)
            try:
                rows, names, description = self._query_full(conn, sql, params)
            except Exception as exc:  # noqa: BLE001
                raise _classify(exc, action="读取") from exc
            if not rows:
                break
            if adapt_one is None:
                adapt_one = _sql_adaptor(spec.row_schema, self._instant_fields(description))
            records = [adapt_one(dict(zip(names, row))) for row in rows]

            # 一页就是候选块：按**实际序列化字节**判上限（设计 §:31/:33）。逐行估长会
            # 低估整块开销（容器头 + 每行独立 pickling 时缺的共享前缀），可能让整块越过
            # 8MiB 而被 `dfc_source_chunk` 的 CHECK 拒绝。超限的尾部行退回去，位点停在
            # 本块最后一行，下轮从那里重取（不丢行）。
            kept, blob, spilled = fit_block(
                records, spec.row_schema, max_rows=block_rows, max_bytes=block_bytes
            )
            reason = "rows" if len(kept) >= block_rows else ("bytes" if spilled else "rows")
            yield self._data_chunk(spec, ordinal, kept, order, reason, blob)
            ordinal += 1
            cursor_key = _key_of(kept[-1], order)
            if len(records) < block_rows and not spilled:
                break
        yield self._eof(spec, started, order)

    def _read_raw(self, spec: ReadSpec) -> Iterator[Chunk]:
        """raw 模式：一条 SELECT，服务端游标流式读，不加时间封口（§3.6.4）。"""
        started = time.monotonic()
        order = [str(item) for item in (spec.order_by or [])]
        yield from self._scan_stream(spec.sql, spec, order)
        yield self._eof(spec, started)

    def _scan_stream(
        self, sql: str, spec: ReadSpec, order_keys: Sequence[str]
    ) -> Iterator[Chunk]:
        """执行一条查询并用服务端游标整条读完，边读边按块封口（§3.6.4 / 设计 §:91）。

        块产完不代表读完：本方法只在游标真的取空后才返回，调用方随后才产出 EOF。
        """
        conn = self._ensure_conn()
        block_rows, block_bytes = spec.limits()
        ordinal = 0
        # 服务端游标（PG 命名游标 = `DECLARE ... CURSOR`）**只能在事务块内创建**：
        # 连接是 autocommit=True，不显式开事务就会报
        # 「DECLARE CURSOR can only be used in transaction blocks」。
        # `_stream_scope` 负责这段作用域：PG 开一个只读事务，MySQL 是 nullcontext。
        try:
            with self._stream_scope(conn):
                stream = self._stream_cursor(conn, spec.partition_id)
                try:
                    try:
                        stream.execute(sql)
                    except Exception as exc:  # noqa: BLE001
                        raise _classify(exc, action="读取") from exc
                    names: list[str] = []
                    adapt_one = None
                    pending: list[dict[str, Any]] = []
                    pending_bytes = 0
                    while True:
                        try:
                            batch = stream.fetchmany(min(block_rows, 2000))
                        except Exception as exc:  # noqa: BLE001
                            raise _classify(exc, action="读取") from exc
                        if not batch:
                            break
                        if not names:
                            description = list(stream.description or [])
                            names = [item[0] for item in description]
                            adapt_one = _sql_adaptor(spec.row_schema, self._instant_fields(description))
                        for row in batch:
                            record = adapt_one(dict(zip(names, row)))
                            pending.append(record)
                            # 逐行估算**只**用来提前触发一次封口检查（设计 §:33），真实字节
                            # 与是否退回尾部行由 `_seal_pending` 里的 `fit_block` 决定。
                            pending_bytes += payload_bytes([record], spec.row_schema)
                            if len(pending) >= block_rows or pending_bytes >= block_bytes:
                                chunk, pending = self._seal_pending(spec, ordinal, pending, order_keys)
                                ordinal += 1
                                yield chunk
                                pending_bytes = 0
                    while pending:
                        chunk, pending = self._seal_pending(spec, ordinal, pending, order_keys)
                        ordinal += 1
                        yield chunk
                finally:
                    try:
                        stream.close()
                    except Exception:  # noqa: BLE001
                        pass
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise _classify(exc, action="读取") from exc

    def _seal_pending(
        self, spec: ReadSpec, ordinal: int, rows: list[dict[str, Any]], order_keys: Sequence[str]
    ) -> tuple[Chunk, list[dict[str, Any]]]:
        """把待发 rows 按**实际序列化字节**封一块，返回 `(块, 退回的尾部行)`。

        行数与字节上限都按真实 pickle protocol 5 字节判（设计 §:31/:33）；退回去的
        尾部行由调用方保留为下一块的前缀，做到「保守逐条退回、不丢行、不静默跳过」，
        单行仍超限时 `fit_block` 抛 `too_large`（附录 D-12）。
        """
        max_rows, max_bytes = spec.limits()
        kept, blob, spilled = fit_block(
            rows, spec.row_schema, max_rows=max_rows, max_bytes=max_bytes
        )
        reason = "rows" if len(kept) >= max_rows else ("bytes" if spilled else "rows")
        return self._data_chunk(spec, ordinal, kept, order_keys, reason, blob), spilled

    def _data_chunk(
        self,
        spec: ReadSpec,
        ordinal: int,
        rows: list[dict[str, Any]],
        order_keys: Sequence[str],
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
                "first": _key_of(rows[0], order_keys, strict=False),
                "last": _key_of(rows[-1], order_keys, strict=False),
                "order_by": list(order_keys),
                "rows": len(rows),
            },
            close_reason=reason,
            source_version={"driver": self.db_type},
            schema=spec.row_schema,
        ).seal(blob)

    def _eof(
        self, spec: ReadSpec, started: float, order_by: Sequence[str] | None = None
    ) -> Chunk:
        """EOF 重建规格：续读用的排序列必须与实际分页一致（含补上的 tie-breaker）。"""
        return eof_chunk(
            chunk_id=f"{spec.partition_id}-eof",
            partition_id=spec.partition_id,
            rebuild_spec={
                "schema": spec.schema,
                "table": spec.table,
                "sql": spec.sql,
                "columns": list(spec.columns or []),
                "order_by": list(spec.order_by or []) if order_by is None else list(order_by),
                "elapsed_ms": int((time.monotonic() - started) * 1000),
                "driver": self.db_type,
            },
        )

    # -- 写（执行面） ------------------------------------------------------- #
    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats:
        """批量 UPSERT（§3.7）：按行数/字节切批，单批 30s 超时。"""
        if not spec.match_keys:
            raise ConnError("bad_request", "写回必须给匹配键（只允许 UPSERT）")
        if spec.mapping:
            source_fields = [key for key, _ in sorted(spec.mapping.items())]
            target_columns = [spec.mapping[key] for key in source_fields]
        else:
            source_fields = list(spec.match_keys)
            target_columns = list(spec.match_keys)
        # 规格问题在动手写之前就暴露：没有数据块时也要拒绝缺 update_columns 的写回，
        # 不能等某个非空批次才第一次报错（接口契约「写回」A01）。
        _update_targets(spec, target_columns)
        conn = self._ensure_conn()
        stats = WriteStats()
        started = time.monotonic()
        for chunk in chunks:
            if chunk.is_eof or not chunk.rows:
                continue
            batch: list[dict[str, Any]] = []
            batch_bytes = 0

            def flush() -> None:
                nonlocal batch, batch_bytes
                if not batch:
                    return
                stats.rows_written += self._flush(conn, spec, source_fields, target_columns, batch)
                stats.batches += 1
                batch, batch_bytes = [], 0

            # 切批口径跟块走，不跟 WriteSpec 走：`WriteSpec` 没有 `row_schema` 字段
            # （`base.py:431-444`），而且块封口时算字节用的就是 `chunk.schema`
            # （`base.py:353`/`:373`），写侧再拿别的 schema 去量会与块自身字节口径不一致。
            schema = getattr(chunk, "schema", None)
            if schema is None:
                raise ConnError(
                    "encoding",
                    "写回块缺少冻结行 schema（§6.3.3 要求按冻结列序编码），拒绝按猜测的列序/类型编码",
                )
            for row in chunk.rows:
                size = payload_bytes([row], schema)
                if batch and batch_bytes + size > spec.batch_bytes:
                    flush()
                batch.append(row)
                batch_bytes += size
                if len(batch) >= spec.batch_rows:
                    flush()
            flush()
        stats.ms = int((time.monotonic() - started) * 1000)
        return stats

    def _flush(
        self,
        conn: Any,
        spec: WriteSpec,
        source_fields: Sequence[str],
        target_columns: Sequence[str],
        batch: list[dict[str, Any]],
    ) -> int:
        sql = self._upsert_sql(spec, list(target_columns), len(batch))
        params: list[Any] = []
        for position, row in enumerate(batch, start=1):
            params.extend(
                _mapped_values(row, position, source_fields, target_columns, spec.match_keys)
            )
        try:
            with self._cursor(conn) as cur:
                cur.execute(sql, params)
                affected = cur.rowcount
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            raise _classify(exc, action="写回") from exc
        return max(0, int(affected or 0))

    # -- 内部 --------------------------------------------------------------- #
    def _qualified(self, schema: str, table: str) -> str:
        parts = [self._quote(schema), self._quote(table)] if schema else [self._quote(table)]
        return ".".join(parts)

    def _limit_clause(self, count: int) -> str:
        return f" LIMIT {int(count)}"


#: SQL 驱动会给到的、平台没有映射的原生类型：uuid / interval（timedelta）。
#: 设计 C.4 要求「未支持映射拒选/失败」，所以这里不借用 `_as_text` 对 UUID 的宽松处理，
#: 而是明确失败：需要时请显式 `::text` 读取或在目标侧改声明。
_UNMAPPED_SQL_TYPES = (uuid.UUID, dt.timedelta)


def _sql_adaptor(schema: Any, instant_fields: Iterable[str]) -> Any:
    """按冻结行 schema + 逐列时间语义，返回「一行 → 冻结值」的适配器。

    与 `type_map.row_adaptor` 的差别只有两处，正是 SQL 的合同边界：
    - `uuid`/`timedelta`（interval）不静默字符串化，直接 `ConnError("encoding")`；
    - `Mapping`/`list`/`tuple`（PG `json/jsonb` 原生值）若声明不是 list/object，
      明确要求 `::text` 读取，避免把「驱动对象的 repr/重序列化」当成文本。
    """
    kinds = field_kinds(schema)
    instant = frozenset(str(item) for item in instant_fields)

    def adapt(row: _Mapping[str, Any]) -> dict[str, Any]:
        item: dict[str, Any] = {}
        for name, value in row.items():
            key = str(name)
            kind = kinds.get(key)
            if kind is None:
                item[key] = value
                continue
            if isinstance(value, _UNMAPPED_SQL_TYPES):
                raise ConnError(
                    "encoding",
                    f"列 {key} 的值是 {type(value).__name__}：uuid/interval 没有映射，"
                    "请显式转换（如 `::text`）后再读，或改声明",
                )
            if isinstance(value, (_Mapping, list, tuple)) and kind not in ("list", "object"):
                raise ConnError(
                    "encoding",
                    f"列 {key} 的值是 json/jsonb 原生对象（{type(value).__name__}），"
                    f"声明为 {kind} 的列要求文本；请在查询里显式 `::text` 读取",
                )
            item[key] = adapt_value(value, kind, where=f"sql.{key}", assume_utc=key in instant)
        return item

    return adapt


def _row_values(row: Sequence[Any]) -> list[Any]:
    """一行 → JSON 安全的数组（与 `dfc.common.codec` 同一套编码）。"""
    from dfc.common.codec import encode_value

    return [encode_value(value) for value in row]


def _key_of(
    record: dict[str, Any], order_keys: Sequence[str], *, strict: bool = True
) -> list[Any]:
    """块末行的续读位点。

    `strict=True`（续读位点）：缺列直接拒绝 —— 位点退化成 `None` 会让下一页
    `WHERE (...) > (NULL)` 读成空、整段数据静默丢失。
    `strict=False`（块头尾展示用 record_range）：raw 模式的 SQL 可能没选排序键，
    这里只如实记 `None`，不改变读取结果。
    """
    if not order_keys:
        return []
    from dfc.common.codec import encode_value

    keys: list[Any] = []
    for field in order_keys:
        if field not in record:
            if not strict:
                keys.append(None)
                continue
            raise ConnError(
                "bad_request",
                f"游标列 {field} 不在投影里：keyset 分页要求排序列同时在读取列里",
            )
        keys.append(encode_value(record[field]))
    return keys


def _update_targets(spec: WriteSpec, columns: Sequence[str]) -> list[str]:
    """写回要更新的目标列（接口契约「写回」A01）。

    `update_columns` 是**必填项**、可为空数组：空数组是明确语义——插入新键、已有键
    一律保留；未给（`None`）不是「沿用所有列」，而是缺必填项，直接拒绝。旧分支
    `spec.update_columns or columns` 把这两种情况都当成「更新所有已映射非键列」，
    会让运维以为只更新一列、实际覆盖了整行。
    """
    if spec.update_columns is None:
        raise ConnError(
            "bad_request",
            "写回规格缺少 update_columns（接口契约：必填，空数组表示不更新任何列）",
        )
    updates = list(dict.fromkeys(str(column) for column in spec.update_columns))
    keys = set(str(key) for key in spec.match_keys)
    mapped = set(str(column) for column in columns)
    unmapped = [column for column in updates if column not in mapped]
    if unmapped:
        raise ConnError(
            "bad_request",
            "update_columns 里有未映射的目标列：" + "、".join(unmapped),
        )
    keyed = [column for column in updates if column in keys]
    if keyed:
        raise ConnError(
            "bad_request",
            "update_columns 不能包含匹配键：" + "、".join(keyed) + "（键列只在 CONFLICT 里用）",
        )
    return updates


def _mapped_values(
    row: dict[str, Any],
    position: int,
    source_fields: Sequence[str],
    target_columns: Sequence[str],
    match_keys: Sequence[str],
) -> list[Any]:
    """按映射取一行写回值：字段缺失 ≠ 显式 NULL（接口契约「写回」A04）。

    `row.get(field)` 会把「上游根本没产出这个字段」写成 NULL，静默清空目标列。
    缺字段必须是可定位的失败；只有映射里真的有这个键、且值为 `None` 时才按显式
    NULL 写出，交给目标列约束校验。
    """
    values: list[Any] = []
    keys = set(match_keys)
    for field, column in zip(source_fields, target_columns):
        if field not in row:
            raise ConnError(
                "bad_request",
                f"写回批次第 {position} 行缺少字段 {field}（目标列 {column}）："
                "缺字段不能当 NULL 写出",
            )
        value = row[field]
        if value is None and column in keys:
            raise ConnError(
                "bad_request",
                f"写回批次第 {position} 行的匹配键 {column} 为 NULL（键值必须非空）",
            )
        values.append(value)
    return values


def _chunk_hint(meta: TableMeta) -> str:
    """切块候选列建议：主键 → 唯一键 → 有索引的时间列 → 不可空整型列（§3.5.4）。"""
    if meta.primary_key:
        return meta.primary_key[0]
    for column in meta.columns:
        if column.key == "uk":
            return column.name
    for column in meta.columns:
        if column.key == "idx" and any(token in column.type.lower() for token in ("time", "date")):
            return column.name
    for column in meta.columns:
        if not column.nullable and any(token in column.type.lower() for token in ("int", "serial")):
            return column.name
    return ""


# --------------------------------------------------------------------------- #
# PostgreSQL
# --------------------------------------------------------------------------- #
class PostgresConnector(SqlConnector):
    def _instant_fields(self, description: Sequence[Any]) -> frozenset[str]:
        """PG 的 `timestamptz`（OID 1184）是 UTC 瞬时，交给适配层归一到 UTC；`timestamp` 是墙钟。"""
        names: set[str] = set()
        for item in description:
            if len(item) >= 2 and int(item[1] or 0) == 1184:
                names.add(str(item[0]))
        return frozenset(names)

    db_type = "postgresql"

    def _open(self) -> Any:
        import psycopg

        cfg = self.config
        return psycopg.connect(
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 5432),
            dbname=str(cfg.get("db_name") or cfg.get("database") or ""),
            user=str(cfg.get("user") or cfg.get("username") or ""),
            password=self.secret or None,
            connect_timeout=self.connect_timeout,
            options=f"-c statement_timeout={int(max(self.query_timeout, WORKER_QUERY_TIMEOUT) * 1000)}",
            application_name="dfc-connector",
            autocommit=True,
        )

    def _quote(self, ident: str) -> str:
        return '"' + str(ident).replace('"', '""') + '"'

    def _stream_scope(self, conn: Any) -> Any:
        """PG 命名游标（`DECLARE ... CURSOR`）必须在事务块内创建，而连接是 autocommit。
        `conn.transaction()` 在 autocommit 连接上会显式 `BEGIN`、退出时 `COMMIT`；
        这段只发一条只读 SELECT，提交只读事务没有副作用，但能让 `DECLARE CURSOR` 合法。
        不这么做会得到「DECLARE CURSOR can only be used in transaction blocks」，
        raw SQL 的抽取步骤一个块都读不出来（端到端实测踩到过）。
        """
        return conn.transaction()

    def _probe_scope(self) -> Any:
        """探测按探测预算计时：连接级 `statement_timeout` 是读预算（≥30s），
        而探测预算 `query_timeout` 默认 10s —— 不收紧就等于探测等到 30s 才失败。"""
        return _local_statement_timeout(
            self._ensure_conn(), int(self.query_timeout * 1000)
        )

    def _placeholder(self, index: int) -> str:
        # psycopg3 的 `execute(sql, params)` 只认位置占位符 `%s`（`%(name)s` 仅用于映射参数），
        # 传 PostgreSQL 原生的 `$1` 会报「the query has 0 placeholders」。历史实现返回 `$n`
        # 导致 `_read_keyset` 续读谓词第 2 页起必崩、`_upsert_sql` 完全不通；
        # `dfc/runtime/step/connectors.py` 曾用实例级垫片绕过，现已可从源头修掉。
        return "%s"

    def _metadata_tables_sql(self, schema: str | None) -> tuple[str, list[Any]]:
        base = (
            "SELECT n.nspname, c.relname, obj_description(c.oid), "
            "CASE WHEN c.reltuples < 0 THEN NULL ELSE c.reltuples::bigint END "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('r','p','v','m','f') "
            "AND n.nspname NOT IN ('pg_catalog','information_schema') "
            "AND n.nspname NOT LIKE 'pg_toast%'"
        )
        if schema:
            return base + " AND n.nspname = %s ORDER BY 1, 2", [schema]
        return base + " ORDER BY 1, 2", []

    def _metadata_columns_sql(self, schema: str, table: str) -> tuple[str, list[Any]]:
        sql = (
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, "
            "CASE WHEN pk.attnum IS NOT NULL THEN 'pk' "
            "     WHEN uk.attnum IS NOT NULL THEN 'uk' "
            "     WHEN ix.attnum IS NOT NULL THEN 'idx' ELSE '' END, "
            "col_description(a.attrelid, a.attnum) "
            "FROM pg_attribute a "
            "JOIN pg_class c ON c.oid = a.attrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN (SELECT conrelid, unnest(conkey) AS attnum FROM pg_constraint WHERE contype='p') pk "
            "  ON pk.conrelid = a.attrelid AND pk.attnum = a.attnum "
            "LEFT JOIN (SELECT conrelid, unnest(conkey) AS attnum FROM pg_constraint WHERE contype='u') uk "
            "  ON uk.conrelid = a.attrelid AND uk.attnum = a.attnum "
            "LEFT JOIN (SELECT indrelid, unnest(indkey) AS attnum FROM pg_index WHERE indisunique = false) ix "
            "  ON ix.indrelid = a.attrelid AND ix.attnum = a.attnum "
            "WHERE a.attnum > 0 AND NOT a.attisdropped "
            "AND n.nspname = COALESCE(NULLIF(%s,''), current_schema()) AND c.relname = %s "
            "ORDER BY a.attnum"
        )
        return sql, [schema or "", table]

    def _version(self, cur: Any) -> str:
        cur.execute("SHOW server_version")
        raw = str(cur.fetchone()[0])
        parts = raw.split(".")
        return f"PostgreSQL {parts[0]}.{parts[1] if len(parts) > 1 else 0}"

    def _stream_cursor(self, conn: Any, label: str) -> Any:
        return conn.cursor(name=f"dfc_{label}"[:60])

    def _upsert_sql(self, spec: WriteSpec, columns: list[str], nrows: int) -> str:
        quoted = ", ".join(self._quote(column) for column in columns)
        tuples = ", ".join(
            "("
            + ", ".join(self._placeholder(row * len(columns) + col + 1) for col in range(len(columns)))
            + ")"
            for row in range(nrows)
        )
        keys = ", ".join(self._quote(key) for key in spec.match_keys)
        updates = _update_targets(spec, columns)
        if not updates:
            body = "DO NOTHING"
        else:
            body = "DO UPDATE SET " + ", ".join(
                f"{self._quote(column)} = EXCLUDED.{self._quote(column)}" for column in updates
            )
        return (
            f"INSERT INTO {self._qualified(spec.schema, spec.table)} ({quoted}) VALUES {tuples} "
            f"ON CONFLICT ({keys}) {body}"
        )


# --------------------------------------------------------------------------- #
# MySQL
# --------------------------------------------------------------------------- #
class MySQLConnector(SqlConnector):
    db_type = "mysql"

    def _open(self) -> Any:
        import pymysql

        cfg = self.config
        return pymysql.connect(
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 3306),
            database=str(cfg.get("db_name") or cfg.get("database") or "") or None,
            user=str(cfg.get("user") or cfg.get("username") or ""),
            password=self.secret or "",
            connect_timeout=self.connect_timeout,
            read_timeout=max(self.query_timeout, WORKER_QUERY_TIMEOUT),
            write_timeout=max(self.query_timeout, WORKER_QUERY_TIMEOUT),
            charset="utf8mb4",
            autocommit=True,
            cursorclass=pymysql.cursors.SSCursor,
        )

    def _quote(self, ident: str) -> str:
        return "`" + str(ident).replace("`", "``") + "`"

    def _placeholder(self, index: int) -> str:
        return "%s"

    def _probe_scope(self) -> Any:
        """探测按探测预算计时：连接级 `read_timeout` 是读预算（≥30s），
        探测预算 `query_timeout` 默认 10s；`max_execution_time` 是 MySQL 的服务端
        语句上限（毫秒），退出时复位。"""
        return _session_statement_timeout(
            self._ensure_conn(), int(self.query_timeout * 1000)
        )

    def _metadata_tables_sql(self, schema: str | None) -> tuple[str, list[Any]]:
        db = schema or self.config.get("db_name") or self.config.get("database") or ""
        sql = (
            "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_COMMENT, TABLE_ROWS "
            "FROM information_schema.TABLES WHERE TABLE_TYPE='BASE TABLE'"
        )
        if db:
            return sql + " AND TABLE_SCHEMA = %s ORDER BY 1, 2", [db]
        return sql + " ORDER BY 1, 2", []

    def _metadata_columns_sql(self, schema: str, table: str) -> tuple[str, list[Any]]:
        sql = (
            "SELECT COLUMN_NAME, COLUMN_TYPE, (IS_NULLABLE = 'YES'), "
            "CASE WHEN COLUMN_KEY = 'PRI' THEN 'pk' WHEN COLUMN_KEY = 'UNI' THEN 'uk' "
            "     WHEN COLUMN_KEY = 'MUL' THEN 'idx' ELSE '' END, COLUMN_COMMENT "
            "FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = COALESCE(NULLIF(%s,''), DATABASE()) AND TABLE_NAME = %s "
            "ORDER BY ORDINAL_POSITION"
        )
        return sql, [schema or "", table]

    def _version(self, cur: Any) -> str:
        cur.execute("SELECT VERSION()")
        raw = str(cur.fetchone()[0])
        parts = raw.split(".")
        return f"MySQL {parts[0]}.{parts[1]}" if len(parts) >= 2 else f"MySQL {raw}"

    def _upsert_sql(self, spec: WriteSpec, columns: list[str], nrows: int) -> str:
        self._assert_unambiguous_unique_keys(spec)
        quoted = ", ".join(self._quote(column) for column in columns)
        tuples = ", ".join(
            "("
            + ", ".join(self._placeholder(index) for index in range(1, len(columns) + 1))
            + ")"
            for _ in range(nrows)
        )
        updates = _update_targets(spec, columns)
        if not updates:
            first = self._quote(spec.match_keys[0])
            body = f"{first} = {first}"
        else:
            body = ", ".join(f"{self._quote(column)} = VALUES({self._quote(column)})" for column in updates)
        return (
            f"INSERT INTO {self._qualified(spec.schema, spec.table)} ({quoted}) VALUES {tuples} "
            f"ON DUPLICATE KEY UPDATE {body}"
        )

    def _instant_fields(self, description: Sequence[Any]) -> frozenset[str]:
        """MySQL 中 `TIMESTAMP` 是 UTC 瞬时、`DATETIME` 是墙钟：只给 TIMESTAMP 补 UTC。

        `pymysql` 的 `description` 形如 `(name, type_code, ...)`，TIMESTAMP 的字段类型码
        是 7（`MySQLdb.constants.FIELD_TYPE.TIMESTAMP`）。用数字而不是 import 常量，
        是为了在没有 `MySQLdb` 的环境也能导入本模块（驱动缺失只在连接时才报错）。
        """
        names = set()
        for item in description:
            if len(item) >= 2 and int(item[1] or 0) == 7:
                names.add(str(item[0]))
        return frozenset(names)

    def _assert_unambiguous_unique_keys(self, spec: WriteSpec) -> None:
        """MySQL 的 ON DUPLICATE KEY 对多个唯一约束有歧义，必须拒绝（§3.7.1）。"""
        meta = self.describe_table(spec.schema, spec.table)
        unique = [column.name for column in meta.columns if column.key in ("pk", "uk")]
        extra = sorted(set(unique) - set(spec.match_keys))
        if extra:
            raise ConnError(
                "bad_request",
                "目标表还有其它唯一约束（" + "、".join(extra) + "），MySQL 的 UPSERT 会歧义，已拒绝写回",
            )


__all__ = ["MySQLConnector", "PostgresConnector", "SqlConnector"]