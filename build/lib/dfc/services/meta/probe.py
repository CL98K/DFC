"""数据源探测与表预览（接口契约 §9.2、架构设计 §3.5）。

纪律：
- 每次探测 / 预览都用**独立的短超时连接**（连接 5s、查询 10s），绝不复用 worker 池，
  也不在数据库事务里做外部 IO；
- 连接前用 `drivers.assert_allowed_target` 对解析后的每个 IP 复核目标地址；
- 关系型（`source_class = sql`）走驱动直连探测；MQ / NoSQL / 文件类走 connector 的
  `probe` / `list_tables` / `sample`（`registry.build` 每次新建，请求结束即 `close`）；
- 驱动未安装 → 返回 `ok:false` + 安全中文提示，**不抛未捕获异常**；
- 上游异常的原始文本可能带完整 DSN，只做关键词映射，不回显给调用方。
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from typing import Any, NoReturn

from dfc import config
from dfc.common import codec, timeutil
from dfc.common.codec import CodecError
from dfc.common.errors import ApiError, bad_param
from dfc.runtime.connectors import registry as connector_registry
from dfc.runtime.connectors.base import ConnError
from dfc.services.auth import audit as audit_service
from dfc.services.meta import datasource as datasource_service
from dfc.services.meta import drivers

log = logging.getLogger(__name__)

#: 接口面短超时池口径（架构第 3 章：连接 5s / 查询 10s），来自 DFC_PROBE_* 配置
CONNECT_TIMEOUT = config.PROBE_CONNECT_TIMEOUT
QUERY_TIMEOUT_MS = config.PROBE_QUERY_TIMEOUT_MS
DEFAULT_PREVIEW_LIMIT = 50
MAX_PREVIEW_LIMIT = 200
MAX_TABLES = 200
MAX_COLUMNS_PER_TABLE = 500
MAX_ORDER_BY = 16
DEFAULT_SCHEMA = "public"

PG_SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast")


# --------------------------------------------------------------------------- #
# 目标地址 / 错误文案
# --------------------------------------------------------------------------- #
_ERROR_HINTS: tuple[tuple[str, str], ...] = (
    ("could not translate", "域名解析失败"),
    ("getaddrinfo", "域名解析失败"),
    ("name or service not known", "域名解析失败"),
    ("unknown database", "目标数据库不存在"),
    ("authentication failed", "账号或口令不正确"),
    ("password authentication", "账号或口令不正确"),
    ("access denied", "账号或口令不正确"),
    ("timed out", "连接超时（5 秒）"),
    ("timeout", "连接超时（5 秒）"),
    ("connection refused", "目标端口拒绝连接"),
    ("does not exist", "目标对象不存在"),
    ("permission denied", "账号没有访问权限"),
    ("server closed the connection", "目标服务中断了连接"),
)


def _error_hint(exc: BaseException) -> str:
    """把驱动异常收敛成一句安全中文，不携带 DSN、账号或异常类名。"""
    text = drivers.desensitize_text(exc).lower()
    for needle, hint in _ERROR_HINTS:
        if needle in text:
            return hint
    if "timeout" in type(exc).__name__.lower():
        return "连接超时（5 秒）"
    if isinstance(exc, (socket.gaierror, UnicodeError)):
        return "域名解析失败"
    return "目标服务不可用或拒绝了请求"


def _missing_driver_message(spec: drivers.DriverSpec) -> str:
    return (
        f"服务端未安装 {spec.label} 驱动（{spec.driver_module}），"
        "暂不支持连接测试；请联系部署方安装驱动后重试"
    )


def _connector_document(row: dict[str, Any], host: str, port: int | None) -> dict[str, Any]:
    """配置面的 connector 入参，与执行面 `ds_document` 同形（`type` + `config` 齐全即可）。"""
    config = dict(row.get("config") or {})
    config.setdefault("host", host)
    if port is not None:
        config.setdefault("port", port)
    config.setdefault("db_name", row.get("db_name"))
    config.setdefault("user", row.get("db_user"))
    ds_type = str(row.get("type") or "").strip().lower()
    return {
        "id": row.get("id"),
        "name": row.get("name"),
        "type": ds_type,
        "ds_type": ds_type,
        "source_class": row.get("source_class"),
        "config": config,
    }


def _secret_of(credentials: dict[str, str]) -> str:
    """connector 只收单个口令字符串（`connect(ds, secret)`），键名与执行面一致。"""
    for key in ("password", "passwd", "pwd", "token"):
        value = credentials.get(key)
        if value:
            return str(value)
    return ""


def _target_of(row: dict[str, Any]) -> tuple[str, int | None]:
    host, port = drivers.split_target(row["host"])
    if not host:
        raise bad_param("host", "数据源没有可用的目标地址")
    drivers.assert_allowed_target(host, port)
    return host, port


# --------------------------------------------------------------------------- #
# 连接测试
# --------------------------------------------------------------------------- #
async def test(
    db, *, keyring, user, ds_id: str, ip: str | None = None
) -> dict[str, Any]:
    """`POST /datasources/{id}/test`：真实连一次源库并抓一份表结构。

    无论成功失败都返回 HTTP 200，失败时 `ok:false` 且 `latency_ms:null`（契约 §9.2）。
    不可见的数据源在**构造连接器之前**就按 404 拒绝（§9.9.1 统一 404 + :745 授权先于外部 I/O）。
    """
    # 探测要真实发起外部连接：走 probe_row，补「该空间 datasource.probe 动作」（契约 :832，
    # probe 不隐含 read，且授权先于外部 I/O）。
    row = await datasource_service.probe_row(db, user, ds_id)
    spec = drivers.spec_of(row["type"])
    checked_at = timeutil.fmt()
    started = time.perf_counter()
    ok = False
    message = ""
    server_version: str | None = None
    tables: list[dict[str, Any]] = []
    latency: int | None = None

    if not drivers.driver_installed(spec):
        message = _missing_driver_message(spec)
    else:
        host, port = _target_of(row)
        credentials = await datasource_service.credentials_of(row, keyring)
        try:
            if spec.source_class == drivers.SOURCE_CLASS_SQL:
                probed = await asyncio.to_thread(
                    _probe_sync, spec, row["config"] or {}, host, port, credentials
                )
            else:
                # MQ / NoSQL / 文件类：按驱动能力分派到 connector 的 probe + list_tables
                probed = await asyncio.to_thread(
                    _probe_via_connector, spec, row, host, port, credentials
                )
        except ApiError:
            raise
        except ConnError as exc:  # 探测失败不是 5xx：契约要求 200 + ok:false
            log.warning(
                "数据源探测失败 ds=%s type=%s kind=%s detail=%s",
                ds_id,
                spec.key,
                exc.kind,
                (exc.detail or "")[:160],
            )
            message = "连接失败：" + (exc.message or _error_hint(exc))
        except Exception as exc:  # noqa: BLE001
            log.warning("数据源探测失败 ds=%s type=%s: %s", ds_id, spec.key, _error_hint(exc))
            message = "连接失败：" + _error_hint(exc)
        else:
            latency = int((time.perf_counter() - started) * 1000)
            ok = True
            server_version = probed["server_version"]
            tables = probed["tables"]
            message = probed.get("message") or f"连接成功（{latency} ms）"

    table_count: int | None = None
    if ok:
        table_count = await _replace_metadata(db, ds_id, tables)
    await _save_status(
        db,
        ds_id,
        datasource_service.STATUS_CONNECTED if ok else datasource_service.STATUS_ERROR,
        checked_at,
        table_count,
    )
    await audit_service.record_for(
        db,
        user,
        "测试连接",
        f"{row['name']}（{ds_id}）",
        result=audit_service.RESULT_OK if ok else audit_service.RESULT_ERROR,
        ip=ip,
    )
    return {
        "ok": ok,
        "latency_ms": latency,
        "message": message,
        "server_version": server_version,
        "checked_at": checked_at,
    }


async def _save_status(
    db, ds_id: str, status: str, probed_at: str, table_count: int | None
) -> None:
    # `probed_at` 是响应字段 `checked_at`（`YYYY-MM-DD HH:MM:SS` Asia/Shanghai 展示串），
    # `last_probe`/`updated_at` 是 TIMESTAMPTZ：必须先解析成瞬时再写，不能把 +08
    # 墙钟串直接塞进 tz 列（会话时区是 UTC，会被当成 UTC 再偏 8 小时）。
    probed = timeutil.parse(probed_at)
    if table_count is None:
        await db.execute(
            "UPDATE dfc_datasource SET status = %s, last_probe = %s, updated_at = %s WHERE id = %s",
            (status, probed, timeutil.utcnow(), ds_id),
        )
        return
    await db.execute(
        "UPDATE dfc_datasource SET status = %s, last_probe = %s, table_count = %s, updated_at = %s"
        " WHERE id = %s",
        (status, probed, table_count, timeutil.utcnow(), ds_id),
    )


async def _replace_metadata(db, ds_id: str, tables: list[dict[str, Any]]) -> int:
    """用本次探测结果整体替换表结构缓存（探测是唯一的写入口）。

    平台自建表（`dfc_*`、`task_state`）在落库前剔除：SQL 探测的 SQL 里已过滤，但 MQ /
    NoSQL / 文件类走 connector 的 `list_tables`，那里没有平台语义，必须在这道统一关口拦
    （用户裁决 2026-11-22「过滤平台自建表」）。
    """
    kept = [
        table
        for table in tables
        if not datasource_service.is_platform_table(table.get("table_name"))
    ][:MAX_TABLES]
    # `dfc_ds_table.probed_at` 自迁移 0081 起是 TIMESTAMPTZ：写 aware 瞬时，
    # 不能再塞 `timeutil.fmt()` 的 +08 墙钟串（会话时区 UTC 会当成 UTC，整体早 8 小时）。
    probed_at = timeutil.utcnow()
    async with db.transaction() as conn:
        await conn.execute("DELETE FROM dfc_ds_column WHERE ds_id = %s", (ds_id,))
        await conn.execute("DELETE FROM dfc_ds_table WHERE ds_id = %s", (ds_id,))
        for table in kept:
            await conn.execute(
                "INSERT INTO dfc_ds_table"
                " (ds_id, schema_name, table_name, comment, row_est, primary_key, probed_at)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (
                    ds_id,
                    table["schema_name"],
                    table["table_name"],
                    table["comment"],
                    table["row_est"],
                    table["primary_key"],
                    probed_at,
                ),
            )
            for column in table["columns"][:MAX_COLUMNS_PER_TABLE]:
                await conn.execute(
                    "INSERT INTO dfc_ds_column"
                    " (ds_id, schema_name, table_name, ordinal, col_name, data_type,"
                    "  nullable, key_kind, comment)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        ds_id,
                        table["schema_name"],
                        table["table_name"],
                        column["ordinal"],
                        column["col_name"],
                        column["data_type"],
                        1 if column["nullable"] else 0,
                        column["key_kind"],
                        column["comment"],
                    ),
                )
    return len(kept)


def _probe_via_connector(
    spec: drivers.DriverSpec,
    row: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
) -> dict[str, Any]:
    """非关系型源（MQ / NoSQL / 文件）的真实探测：connector 的 `probe` + `list_tables`。

    配置面纪律（架构 §3.8 硬规则一）：每次 `registry.build` 新实例，请求结束即 `close()`，
    绝不复用执行面的常驻连接。
    """
    connector = connector_registry.build(spec.key)
    try:
        connector.connect(_connector_document(row, host, port), _secret_of(credentials))
        probed = connector.probe()
        if not probed.ok:
            raise ConnError("upstream", probed.message or "连接失败")
        tables: list[dict[str, Any]] = []
        if probed.can_metadata:
            for meta in connector.list_tables()[:MAX_TABLES]:
                tables.append(
                    {
                        "schema_name": meta.schema or "",
                        "table_name": meta.name,
                        "comment": meta.comment or "",
                        "row_est": int(meta.row_est or 0),
                        "primary_key": ",".join(meta.primary_key or []),
                        "columns": [
                            {
                                "col_name": column.name,
                                "data_type": column.type,
                                "nullable": bool(column.nullable),
                                "ordinal": int(column.ordinal or index + 1),
                                "key_kind": column.key or "",
                                "comment": column.comment or "",
                            }
                            for index, column in enumerate(meta.columns or [])
                        ],
                    }
                )
        return {
            "server_version": probed.server_version or spec.label,
            "message": probed.message,
            "tables": tables,
        }
    finally:
        connector.close()


def _probe_sync(
    spec: drivers.DriverSpec,
    config: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
) -> dict[str, Any]:
    if spec.key == "postgresql":
        return _probe_postgresql(config, host, port, credentials)
    if spec.key == "mysql":
        return _probe_mysql(config, host, port, credentials)
    raise ApiError("datasource.unsupported_type", f"{spec.label} 类型暂不支持连接测试")


def _connect_kwargs_pg(
    config: dict[str, Any], host: str, port: int | None, credentials: dict[str, str]
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "host": host,
        "port": port or 5432,
        "dbname": config["db_name"],
        "user": config["user"],
        "connect_timeout": CONNECT_TIMEOUT,
        # 服务端再兜一层：整条连接默认只读 + 语句超时
        "options": f"-c statement_timeout={QUERY_TIMEOUT_MS} -c default_transaction_read_only=on",
    }
    password = credentials.get("password")
    if password:
        kwargs["password"] = password
    sslmode = config.get("sslmode")
    if not sslmode and config.get("ssl"):
        sslmode = "require"
    if sslmode:
        kwargs["sslmode"] = sslmode
    return kwargs


_PG_TABLES_SQL = """
SELECT c.oid AS oid,
       n.nspname AS schema_name,
       c.relname AS table_name,
       COALESCE(obj_description(c.oid, 'pg_class'), '') AS comment,
       GREATEST(c.reltuples, 0)::bigint AS row_est
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r', 'p')
   AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
   AND n.nspname NOT LIKE 'pg\\_temp%%'
   AND n.nspname NOT LIKE 'pg\\_toast%%'
   AND c.relname NOT LIKE 'dfc\\_%%'
   AND c.relname <> 'task_state'
 ORDER BY n.nspname, c.relname
 LIMIT %s
"""

_PG_COLUMNS_SQL = """
SELECT a.attrelid AS oid,
       a.attname AS col_name,
       format_type(a.atttypid, a.atttypmod) AS data_type,
       (NOT a.attnotnull) AS nullable,
       a.attnum AS ordinal,
       COALESCE(col_description(a.attrelid, a.attnum), '') AS comment
  FROM pg_attribute a
 WHERE a.attrelid = ANY(%s)
   AND a.attnum > 0
   AND NOT a.attisdropped
 ORDER BY a.attrelid, a.attnum
"""

_PG_INDEXES_SQL = """
SELECT i.indrelid AS oid,
       i.indisprimary AS is_primary,
       i.indisunique AS is_unique,
       (
         SELECT array_agg(a.attname ORDER BY k.ord)
           FROM unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
       ) AS cols
  FROM pg_index i
 WHERE i.indrelid = ANY(%s)
"""


def _probe_postgresql(
    config: dict[str, Any], host: str, port: int | None, credentials: dict[str, str]
) -> dict[str, Any]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(**_connect_kwargs_pg(config, host, port, credentials), row_factory=dict_row) as conn:
        version = conn.execute("SHOW server_version").fetchone()["server_version"] or ""
        table_rows = conn.execute(_PG_TABLES_SQL, (MAX_TABLES,)).fetchall()
    oids = [row["oid"] for row in table_rows]
    columns_map: dict[int, list[dict[str, Any]]] = {}
    keys_map: dict[int, tuple[list[str], list[str], list[str]]] = {}
    if oids:
        with psycopg.connect(**_connect_kwargs_pg(config, host, port, credentials), row_factory=dict_row) as conn:
            for column in conn.execute(_PG_COLUMNS_SQL, (oids,)).fetchall():
                columns_map.setdefault(column["oid"], []).append(column)
            for index in conn.execute(_PG_INDEXES_SQL, (oids,)).fetchall():
                pk, uk, idx = keys_map.setdefault(index["oid"], ([], [], []))
                cols = [name for name in (index["cols"] or []) if name]
                if not cols:
                    continue
                if index["is_primary"]:
                    pk.extend(c for c in cols if c not in pk)
                elif index["is_unique"]:
                    uk.extend(c for c in cols if c not in uk)
                else:
                    idx.extend(c for c in cols if c not in idx)
    tables: list[dict[str, Any]] = []
    for row in table_rows:
        oid = row["oid"]
        pk, uk, idx = keys_map.get(oid, ([], [], []))
        columns = []
        for column in columns_map.get(oid, []):
            name = column["col_name"]
            if name in pk:
                key_kind = "pk"
            elif name in uk:
                key_kind = "uk"
            elif name in idx:
                key_kind = "idx"
            else:
                key_kind = ""
            columns.append(
                {
                    "col_name": name,
                    "data_type": column["data_type"],
                    "nullable": bool(column["nullable"]),
                    "ordinal": int(column["ordinal"]),
                    "key_kind": key_kind,
                    "comment": column["comment"] or "",
                }
            )
        tables.append(
            {
                "schema_name": row["schema_name"],
                "table_name": row["table_name"],
                "comment": row["comment"] or "",
                "row_est": int(row["row_est"] or 0),
                "primary_key": ",".join(pk),
                "columns": columns,
            }
        )
    return {"server_version": str(version), "tables": tables}


def _probe_mysql(
    config: dict[str, Any], host: str, port: int | None, credentials: dict[str, str]
) -> dict[str, Any]:
    import pymysql

    conn = pymysql.connect(
        host=host,
        port=port or 3306,
        user=config["user"],
        password=credentials.get("password") or "",
        database=config.get("db_name") or None,
        charset=config.get("charset") or "utf8mb4",
        connect_timeout=CONNECT_TIMEOUT,
        read_timeout=QUERY_TIMEOUT_MS // 1000,
        write_timeout=QUERY_TIMEOUT_MS // 1000,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT VERSION()")
            version = cur.fetchone()[0]
            cur.execute(
                "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_COMMENT, TABLE_ROWS"
                " FROM information_schema.TABLES"
                " WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = %s"
                " ORDER BY TABLE_NAME LIMIT %s",
                (config.get("db_name") or "", MAX_TABLES),
            )
            table_rows = cur.fetchall()
            cur.execute(
                "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, ORDINAL_POSITION,"
                " COLUMN_KEY, COLUMN_COMMENT"
                " FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s"
                " ORDER BY TABLE_NAME, ORDINAL_POSITION",
                (config.get("db_name") or "",),
            )
            column_rows = cur.fetchall()
    finally:
        conn.close()

    key_labels = {"PRI": "pk", "UNI": "uk", "MUL": "idx"}
    grouped: dict[str, list[dict[str, Any]]] = {}
    pk_map: dict[str, list[str]] = {}
    for table_name, col_name, col_type, nullable, ordinal, col_key, comment in column_rows:
        grouped.setdefault(table_name, []).append(
            {
                "col_name": col_name,
                "data_type": col_type,
                "nullable": str(nullable).upper() == "YES",
                "ordinal": int(ordinal),
                "key_kind": key_labels.get(str(col_key or "").upper(), ""),
                "comment": comment or "",
            }
        )
        if str(col_key or "").upper() == "PRI":
            pk_map.setdefault(table_name, []).append(col_name)

    tables = [
        {
            "schema_name": table_schema or config.get("db_name") or "",
            "table_name": table_name,
            "comment": comment or "",
            "row_est": int(table_rows_count or 0),
            "primary_key": ",".join(pk_map.get(table_name, [])),
            "columns": grouped.get(table_name, []),
        }
        for table_schema, table_name, comment, table_rows_count in table_rows
    ]
    return {"server_version": str(version), "tables": tables}


# --------------------------------------------------------------------------- #
# 表预览
# --------------------------------------------------------------------------- #
def _clamp_limit(limit: Any) -> int:
    if limit is None or limit == "":
        return DEFAULT_PREVIEW_LIMIT
    if isinstance(limit, bool):
        raise bad_param("limit", "必须是整数")
    try:
        value = int(str(limit).strip())
    except (TypeError, ValueError):
        raise bad_param("limit", "必须是整数") from None
    return max(1, min(MAX_PREVIEW_LIMIT, value))


def _parse_order_by(order_by: Any) -> list[str]:
    if order_by is None:
        return []
    if isinstance(order_by, (list, tuple)):
        raw_items = [str(item) for item in order_by]
    else:
        raw_items = str(order_by).split(",")
    ordered: list[str] = []
    for item in raw_items:
        name = item.strip()
        if not name or name in ordered:
            continue
        ordered.append(name)
    if len(ordered) > MAX_ORDER_BY:
        raise bad_param("order_by", f"最多指定 {MAX_ORDER_BY} 列")
    return ordered


def _split_table_name(table: Any) -> tuple[str | None, str]:
    text = "" if table is None else str(table).strip()
    if not text:
        raise bad_param("table", "表名不能为空")
    if "." in text:
        schema, _, name = text.rpartition(".")
        if not name:
            raise bad_param("table", "表名不合法")
        return (schema, name)
    return (None, text)


async def _cached_table(db, ds_id: str, schema_hint: str | None, table_name: str):
    """在探测缓存里定位表；平台自建表一律视作不存在（防止绕过列表直接抽样元数据表）。"""
    if datasource_service.is_platform_table(table_name):
        return None
    if schema_hint:
        return await db.fetch_one(
            "SELECT schema_name, table_name FROM dfc_ds_table"
            " WHERE ds_id = %s AND table_name = %s AND schema_name = %s",
            (ds_id, table_name, schema_hint),
        )
    row = await db.fetch_one(
        "SELECT schema_name, table_name FROM dfc_ds_table"
        " WHERE ds_id = %s AND table_name = %s AND schema_name IN ('', 'public')"
        " ORDER BY schema_name LIMIT 1",
        (ds_id, table_name),
    )
    if row is not None:
        return row
    return await db.fetch_one(
        "SELECT schema_name, table_name FROM dfc_ds_table"
        " WHERE ds_id = %s AND table_name = %s ORDER BY schema_name LIMIT 1",
        (ds_id, table_name),
    )


# --------------------------------------------------------------------------- #
# 预览门禁（契约 §9.9.1「授权先于外部 I/O」+ §9.2 意图矩阵 `:766-776`）
#
# 顺序固定为：平台身份（内置审计账号不得读行）→ 空间可见性（不可见按统一 404 隐藏）
# → 驱动读取 capability → 建连取行。三层都在构造连接器之前完成。
# --------------------------------------------------------------------------- #
_PREVIEW_ACTION = "查看数据"

_METADATA_ONLY_MESSAGE = (
    "审计账号只能看元信息，不能读取数据行；如需读取业务数据，请换用有读取权限的账号"
)

_NO_READ_MESSAGE = "该类型数据源暂不支持读取数据行，请改用支持读取的数据源"


def _metadata_only(user: dict[str, Any] | None) -> bool:
    """内置审计账号：全局只读只覆盖元信息，不能扩展到业务数据行（契约 `:772`）。"""
    return str((user or {}).get("role") or "") == "auditor"


async def _refuse_preview(
    db, user, ds_id: str, table: Any, ip: str | None, message: str
) -> NoReturn:
    """预览的拒绝路径：先落 `denied` 审计，再按 403 拒绝（契约 `:776`）。

    不新造错误码——`dfc/common/errors.py` 对未登记的 err 直接抛 RuntimeError；
    文案只服务客户，不带错误码标识符与字段名（`docs/impl/handler-conventions.md` §5）。
    """
    await audit_service.record_for(
        db,
        user,
        _PREVIEW_ACTION,
        f"{ds_id} / {'' if table is None else str(table).strip()}",
        result=audit_service.RESULT_DENIED,
        ip=ip,
    )
    raise ApiError("auth.forbidden", message)


async def preview(
    db,
    *,
    keyring,
    user,
    ds_id: str,
    table: Any,
    limit: Any = None,
    order_by: Any = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """`GET /datasources/{id}/tables/{table}/preview`：有界抽样，必写审计。"""
    if _metadata_only(user):
        await _refuse_preview(db, user, ds_id, table, ip, _METADATA_ONLY_MESSAGE)
    # 不可见的数据源一律按 404 隐藏，且必须在构造连接器之前判定（契约 `:98` / `:801`）；
    # 可见后再判该空间 datasource.read（契约 `:833` 预览/读业务 rows 需 read∩活动成员）。
    row = await datasource_service.readable_row(db, user, ds_id)
    spec = drivers.spec_of(row["type"])
    if not spec.can_read:
        await _refuse_preview(db, user, ds_id, table, ip, _NO_READ_MESSAGE)
    if spec.source_class != drivers.SOURCE_CLASS_SQL:
        # MQ / NoSQL / 文件类：抽样交给 connector（`sample` 就是一次有界只读）
        return await _preview_via_connector(
            db,
            keyring=keyring,
            user=user,
            row=row,
            spec=spec,
            table=table,
            size=_clamp_limit(limit),
            order_by=order_by,
            ip=ip,
        )

    schema_hint, table_name = _split_table_name(table)
    cached = await _cached_table(db, ds_id, schema_hint, table_name)
    if cached is None:
        raise ApiError("datasource.table_not_found")

    size = _clamp_limit(limit)
    requested = _parse_order_by(order_by)
    display = datasource_service.table_display_name(cached["schema_name"], table_name)
    host, port = _target_of(row)
    credentials = await datasource_service.credentials_of(row, keyring)

    started = time.perf_counter()
    try:
        result = await asyncio.to_thread(
            _preview_sync,
            spec,
            row["config"] or {},
            host,
            port,
            credentials,
            cached["schema_name"] or "",
            table_name,
            requested,
            size,
        )
        rows = [codec.encode_row(tuple(item)) for item in result["rows"]]
    except ApiError:
        raise
    except CodecError:
        raise ApiError("datasource.upstream_error", "源数据包含无法序列化的值") from None
    except Exception as exc:
        log.warning("数据源预览失败 ds=%s table=%s: %s", ds_id, display, _error_hint(exc))
        raise ApiError("datasource.upstream_error", "读取源表失败：" + _error_hint(exc)) from None
    ms = int((time.perf_counter() - started) * 1000)

    payload: dict[str, Any] = {
        "columns": result["columns"],
        "rows": rows,
        "row_count": len(rows),
        "truncated": bool(result["truncated"]),
        "order_by": result["order_by"],
        "ms": ms,
        "stable_order": bool(result["stable_order"]),
    }
    if not result["stable_order"] and result.get("note"):
        payload["note"] = result["note"]
    await audit_service.record_for(
        db, user, "查看数据", f"{row['name']} / {display} / {len(rows)} 行", ip=ip
    )
    return payload


def _sample_via_connector(
    spec: drivers.DriverSpec,
    row: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
    schema: str,
    table: str,
    limit: int,
) -> dict[str, Any]:
    """connector 的一次有界抽样（MQ 是只读 peek，不改动消费组的 committed offset）。"""
    connector = connector_registry.build(spec.key)
    try:
        connector.connect(_connector_document(row, host, port), _secret_of(credentials))
        return connector.sample(schema, table, limit).as_payload()
    finally:
        connector.close()


async def _preview_via_connector(
    db,
    *,
    keyring,
    user,
    row: dict[str, Any],
    spec: drivers.DriverSpec,
    table: Any,
    size: int,
    order_by: Any,
    ip: str | None,
) -> dict[str, Any]:
    """非关系型源的预览：主题 / 集合名由 connector 自己解析，抽样必写审计。"""
    # MQ 主题名允许带点（如 `dfc.smoke`），不能按 `schema.table` 切分
    table_name = "" if table is None else str(table).strip()
    if not table_name:
        raise bad_param("table", "主题名不能为空")
    schema_hint = ""
    requested = _parse_order_by(order_by)
    if requested:
        raise bad_param("order_by", f"{spec.label} 类型不支持指定排序（顺序由分区位点决定）")
    display = datasource_service.table_display_name(schema_hint, table_name)
    host, port = _target_of(row)
    credentials = await datasource_service.credentials_of(row, keyring)
    try:
        result = await asyncio.to_thread(
            _sample_via_connector,
            spec,
            row,
            host,
            port,
            credentials,
            schema_hint or "",
            table_name,
            size,
        )
        rows = [codec.encode_row(tuple(item)) for item in result["rows"]]
    except ApiError:
        raise
    except ConnError as exc:
        if exc.kind == "not_found":
            raise ApiError("datasource.table_not_found") from None
        if exc.kind == "bad_request":
            raise bad_param("table", exc.message) from None
        log.warning("数据源预览失败 ds=%s table=%s kind=%s detail=%s", row["id"], display, exc.kind, (exc.detail or "")[:160])
        raise ApiError("datasource.upstream_error", "读取源数据失败：" + (exc.message or "目标服务不可用或拒绝了请求")) from None
    except CodecError:
        raise ApiError("datasource.upstream_error", "源数据包含无法序列化的值") from None
    except Exception as exc:  # noqa: BLE001
        log.warning("数据源预览失败 ds=%s table=%s: %s", row["id"], display, _error_hint(exc))
        raise ApiError("datasource.upstream_error", "读取源数据失败：" + _error_hint(exc)) from None

    payload: dict[str, Any] = {
        "columns": result["columns"],
        "rows": rows,
        "row_count": len(rows),
        "truncated": bool(result["truncated"]),
        "order_by": [],
        "ms": int(result["ms"]),
        "stable_order": False,
        "note": f"{spec.label} 按分区位点追加，抽样顺序不稳定，不做全序保证",
    }
    await audit_service.record_for(
        db, user, "查看数据", f"{row['name']} / {display} / {len(rows)} 条", ip=ip
    )
    return payload


def _preview_sync(
    spec: drivers.DriverSpec,
    config: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
    schema: str,
    table: str,
    requested: list[str],
    limit: int,
) -> dict[str, Any]:
    if spec.key == "postgresql":
        return _preview_postgresql(config, host, port, credentials, schema, table, requested, limit)
    if spec.key == "mysql":
        return _preview_mysql(config, host, port, credentials, schema, table, requested, limit)
    raise bad_param("table", f"{spec.label} 类型暂不支持表预览")


def _order_plan(
    names: list[str], requested: list[str], unique: list[str], table_label: str
) -> tuple[list[str], bool, str | None]:
    """算排序计划：请求列必须存在，末尾补唯一键才能保证全序。"""
    for name in requested:
        if name not in names:
            raise bad_param("order_by", f"列 {name} 不存在于表 {table_label}")
    tiebreaker = [name for name in unique if name in names]
    if tiebreaker:
        order = list(requested) + [name for name in tiebreaker if name not in requested]
        return (order, True, None)
    if requested:
        note = "该表没有主键或唯一键，order_by 无法保证稳定全序，行序可能不稳定"
    else:
        note = "该表没有主键或唯一键，未指定 order_by 时无法保证稳定全序，行序可能不稳定"
    return (list(requested), False, note)


def _quote_pg(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _quote_mysql(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


_PG_TABLE_COLUMNS_SQL = """
SELECT a.attname AS col_name,
       format_type(a.atttypid, a.atttypmod) AS data_type,
       (NOT a.attnotnull) AS nullable,
       a.attnum AS ordinal
  FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p')
   AND a.attnum > 0 AND NOT a.attisdropped
 ORDER BY a.attnum
"""

_PG_TABLE_KEYS_SQL = """
SELECT i.indisprimary AS is_primary,
       i.indisunique AS is_unique,
       a.attname AS col_name
  FROM pg_index i
  JOIN unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
       ON TRUE
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = %s AND c.relname = %s
 ORDER BY i.indexrelid, k.ord
"""


def _preview_postgresql(
    config: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
    schema: str,
    table: str,
    requested: list[str],
    limit: int,
) -> dict[str, Any]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(**_connect_kwargs_pg(config, host, port, credentials), row_factory=dict_row) as conn:
        column_rows = conn.execute(_PG_TABLE_COLUMNS_SQL, (schema, table)).fetchall()
        if not column_rows:
            raise ApiError("datasource.table_not_found")
        pk: list[str] = []
        uk: list[str] = []
        for index in conn.execute(_PG_TABLE_KEYS_SQL, (schema, table)).fetchall():
            if index["is_primary"]:
                pk.append(index["col_name"])
            elif index["is_unique"]:
                uk.append(index["col_name"])
        names = [column["col_name"] for column in column_rows]
        order, stable, note = _order_plan(
            names, requested, pk or uk, datasource_service.table_display_name(schema, table)
        )
        columns = [
            {
                "name": column["col_name"],
                "type": column["data_type"],
                "nullable": bool(column["nullable"]),
            }
            for column in column_rows
        ]
        select_list = ", ".join(_quote_pg(name) for name in names)
        target = f"{_quote_pg(schema)}.{_quote_pg(table)}"
        sql = f"SELECT {select_list} FROM {target}"
        if order:
            sql += " ORDER BY " + ", ".join(_quote_pg(name) for name in order)
        sql += " LIMIT %s"
        fetched = conn.execute(sql, (limit + 1,)).fetchall()
    rows = [tuple(item[name] for name in names) for item in fetched]
    return _preview_result(columns, rows, order, stable, note, limit)


def _preview_mysql(
    config: dict[str, Any],
    host: str,
    port: int | None,
    credentials: dict[str, str],
    schema: str,
    table: str,
    requested: list[str],
    limit: int,
) -> dict[str, Any]:
    import pymysql

    db_name = schema or config.get("db_name") or ""
    conn = pymysql.connect(
        host=host,
        port=port or 3306,
        user=config["user"],
        password=credentials.get("password") or "",
        database=db_name or None,
        charset=config.get("charset") or "utf8mb4",
        connect_timeout=CONNECT_TIMEOUT,
        read_timeout=QUERY_TIMEOUT_MS // 1000,
        write_timeout=QUERY_TIMEOUT_MS // 1000,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY"
                " FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s"
                " ORDER BY ORDINAL_POSITION",
                (db_name, table),
            )
            column_rows = cur.fetchall()
            if not column_rows:
                raise ApiError("datasource.table_not_found")
            names = [str(item[0]) for item in column_rows]
            pk = [str(item[0]) for item in column_rows if str(item[3] or "").upper() == "PRI"]
            uk = [str(item[0]) for item in column_rows if str(item[3] or "").upper() == "UNI"]
            order, stable, note = _order_plan(
                names, requested, pk or uk, datasource_service.table_display_name(db_name, table)
            )
            columns = [
                {
                    "name": str(item[0]),
                    "type": str(item[1]),
                    "nullable": str(item[2]).upper() == "YES",
                }
                for item in column_rows
            ]
            select_list = ", ".join(_quote_mysql(name) for name in names)
            sql = f"SELECT {select_list} FROM {_quote_mysql(db_name)}.{_quote_mysql(table)}"
            if order:
                sql += " ORDER BY " + ", ".join(_quote_mysql(name) for name in order)
            sql += " LIMIT %s"
            cur.execute(sql, (limit + 1,))
            fetched = cur.fetchall()
    finally:
        conn.close()
    rows = [tuple(item) for item in fetched]
    return _preview_result(columns, rows, order, stable, note, limit)


def _preview_result(
    columns: list[dict[str, Any]],
    rows: list[tuple[Any, ...]],
    order: list[str],
    stable: bool,
    note: str | None,
    limit: int,
) -> dict[str, Any]:
    truncated = len(rows) > limit
    return {
        "columns": columns,
        "rows": rows[:limit],
        "order_by": order,
        "stable_order": stable,
        "note": note,
        "truncated": truncated,
    }