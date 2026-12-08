"""资源快照刷新（§3.2 快照格式、§289 按 `refresh_cron` 定时拉、§500 用 connector 遍历整表）。

`dfc-resource` 干的就是这一件事：**连客户源库，把整表按块读完，哈希定版**。它单列
成一个进程（§133），因为它连的是客户库，一次慢查询能拖住进程几分钟；塞进 sched
就会让全平台 step 停摆。

三条边界：
- **只走 connector SPI**（`read_chunks`），不自己拼 SQL：分块、类型、失败分类都归
  connector（§3.3、§3.8「四个调用者」里的同步面），这里重复实现一遍必然发散。
- **超限保留旧版本**（§500）：调用方显式设了行数上限时，超过就报错退出，
  `current_version_id` 保持原样；默认不设资源总行数门禁（§3.2.2 `:248-250`）。
  读取没有读到流结束（EOF）说明拿到的是截断结果，同样作废、保留旧版本。
  宁可让资源停在旧版本，也不能把半份数据定版。
- **凭据只在内存里过一手**：口令从 `dfc_datasource.cred_cipher` 解出来直接交给
  connector，不落日志、不进 payload（§3.4.1）。
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Iterator

from dfc.common import ids, jsonx, rowschema, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    MAX_CHUNK_BYTES,
    MAX_CHUNK_ROWS,
    ReadSpec,
)
from dfc.runtime.resources import store as store_mod
from dfc.runtime.resources.codec import Snapshot, SnapshotBuilder
from dfc.runtime.resources.store import PublishResult, ResourceError
from dfc.runtime.step.connectors import build_connector
from dfc.runtime.step.plan import ChunkLimits, load_limits
from dfc.runtime import ports as runtime_ports

# 执行层不认识服务模块：权限、回执、来源视图、临时目录、文件输入、凭据解密、
# 设置项、cron 解析都经 `RuntimePorts` 由调用方（`dfc/runtime/assembly.py` 装配）传入。

#: 需要连源库 / 读来源文件的类型；`upload` 读的就是文件输入的那份文件
#: 计划刷新单轮最多补多少个时点；超出的更早时点丢弃，但必须留痕（不许静默）
MAX_CATCHUP = 50
#: 计划刷新最多回溯多少小时；游标更早时夹到窗口起点，并留痕
MAX_LOOKBACK_HOURS = 720
#: 上面两条上限被触发时的事件名（runtime 不 import cli，由调用方把 `common.emit` 传进来）
CATCHUP_TRUNCATED_EVENT = "resource_catchup_truncated"
LOOKBACK_CLAMPED_EVENT = "resource_lookback_clamped"
#: `concurrency_policy="queue"` 时忙期的待命说明：不写跳过回执，等活跃回执结束后补
REFRESH_QUEUED_DETAIL = (
    "这个资源上一次刷新还没结束，按排队策略先等它结束，下一拍再按计划补上"
)

log = logging.getLogger("dfc.runtime.resources.refresh")

SUPPORTED_SOURCE_KINDS = ("upload", "query", "objects")
MANUAL_SOURCE_KIND = "manual"
#: 单次刷新的可选行数上限；0 / None = 不设资源总行数门禁（§3.2.2 `:248-250`）。
#: 保留这个名字是因为 `dfc/cli/resource.py:62` 的 `--max-rows` 默认值直接引用它。
DEFAULT_MAX_ROWS = 0
#: 刷新产出的版本备注（版本表的 `note` 是冻结值，读者据此分辨「谁产生了这一版」）
AUTO_VERSION_NOTE = "来源刷新自动生成"
#: 执行侧复核授权用的权限点：数据源读 `datasource.read`（契约 §9.9.1 稳定动作 ID）
RESOURCE_PERM = ("datasource", "datasource.read")
#: 复核不通过时的安全分类（客户看到的是 safe_error_message，不是这个机器码）
PERMISSION_REVOKED_CODE = "permission_revoked"
#: 授权被收回时的客户可读说明：说清发生了什么、要他做什么，不出现码与字段名
PERMISSION_REVOKED_MESSAGE = "发起这次刷新的账号已经不能再读这个数据源，刷新已停下，请重新授权后再发起"
#: 同一资源上一次刷新还没结束，这次计划时点按契约合并成 skipped
REFRESH_MERGED_CODE = "refresh_merged"
REFRESH_MERGED_MESSAGE = "这个资源上一次刷新还没结束，这一次按计划跳过，等它完成后再刷新"
DEFAULT_PORTS = {
    "postgresql": 5432,
    "mysql": 3306,
    "mongodb": 27017,
    "redis": 6379,
    "kafka": 9092,
}


@dataclass(frozen=True)
class RefreshOutcome:
    """一次刷新的结果（结构化事件用，不靠自然语言描述成败）。"""

    resource_id: str
    status: str  # refreshed | unchanged | skipped | failed
    detail: str = ""
    version_id: str | None = None
    version_no: int | None = None
    row_count: int = 0
    sha256: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "resource_id": self.resource_id,
            "status": self.status,
            "detail": self.detail,
            "version_id": self.version_id,
            "version_no": self.version_no,
            "row_count": self.row_count,
            "sha256": self.sha256,
        }


def ds_document(row: dict[str, Any]) -> dict[str, Any]:
    """`dfc_datasource` 行 → connector 认的 `ds` 文档（不含口令，口令走 `secret`）。"""
    ds_type = str(row.get("type") or "")
    config = dict(row.get("config") or {})
    if not config.get("port"):
        config["port"] = DEFAULT_PORTS.get(ds_type)
    config.setdefault("host", row.get("host"))
    config.setdefault("db_name", row.get("db_name"))
    config.setdefault("user", row.get("db_user"))
    config.setdefault("ssl", False)
    return {
        "id": row.get("id"),
        "name": row.get("name"),
        "type": ds_type,
        "ds_type": ds_type,
        "source_class": row.get("source_class"),
        "config": config,
    }


def secret_of(creds: dict[str, str]) -> str:
    """connector 的口令入参是单个字符串（`SqlConnector.connect(ds, secret)`）。"""
    for key in ("password", "passwd", "pwd", "token"):
        value = creds.get(key)
        if value:
            return str(value)
    return ""


def build_spec(
    row: dict[str, Any], limits: ChunkLimits, *, row_schema: Any = None
) -> ReadSpec:
    """`dfc_resource` 行 → `ReadSpec`：`source_sql` 优先，否则按 `source_ref` 当表名。

    `row_schema` 从资源字典的列定义派生（见 `row_schema_of_contract`），原样透传给
    connector：封块必须绑定冻结行 schema（§6.3.3），缺了就只能明确报错。
    """
    sql = str(row.get("source_sql") or "").strip()
    ref = str(row.get("source_ref") or "").strip()
    if not sql and not ref:
        raise ResourceError("no_source", f"资源 {row.get('id')} 既没有 source_sql 也没有 source_ref")
    schema, table = "", ref
    if ref and "." in ref:
        schema, table = ref.split(".", 1)
    return ReadSpec(
        schema=schema if not sql else "",
        table="" if sql else table,
        sql=sql,
        order_by=[],
        partition_id="__single__",
        block_rows=min(MAX_CHUNK_ROWS, limits.block_rows),
        block_bytes=min(MAX_CHUNK_BYTES, limits.block_bytes),
        block_latency_ms=limits.block_latency_ms,
        # 资源刷新是有界快照：Kafka 等到截止点必须收口并发 EOF，不能像持续订阅
        # 那样把空闲超时当作中间轮次（A03）。
        params={"read_mode": "bounded"},
        row_schema=row_schema,
    )


#: 字典 codec 类型（§9.10.1 八种）→ 平台类型文本（`dfc.common.fieldtype` 的闭集）。
#: 行 schema 的封闭类型联合只认平台 7 类型，这层换算是显式表、不是推断：按数据样本
#: 猜类型会让封块摘要描述一份与列定义不一致的 schema（§6.3.3 要拦的正是这个）。
_CODEC_TO_PLATFORM_TYPE = {
    "string": "string",
    "int64": "int",
    "decimal": "decimal",
    "bool": "bool",
    "date": "date",
    "datetime": "datetime",
    "timestamptz": "datetime",
}


def _has_default(value: Any) -> bool:
    """字典字段是否带默认值（`{"present": bool, "value": …}`；兼容裸值写法）。"""
    if isinstance(value, dict):
        return value.get("present") is True
    return value is not None


def _platform_type_text(field: dict[str, Any], *, where: str) -> str:
    """字典字段的类型声明 → 平台类型文本；不在闭集里的直接报错，不降级成别的类型。"""
    kind = str(field.get("type") or "").strip().lower()
    base = _CODEC_TO_PLATFORM_TYPE.get(kind)
    if base is None:
        raise ResourceError(
            "schema_unbindable",
            f"{where} 的类型 {kind or '(空)'} 无法绑定行 schema："
            "§6.3.3 的封闭类型联合没有这一支",
        )
    precision = field.get("precision")
    scale = field.get("scale")
    sized = isinstance(precision, int) and not isinstance(precision, bool) and precision > 0
    if base == "decimal" and sized:
        if isinstance(scale, int) and not isinstance(scale, bool) and 0 <= scale <= precision:
            return f"decimal({precision},{scale})"
    if base == "string" and sized:
        return f"string({precision})"
    return base


def row_schema_of_contract(
    schema: Any, key_ids: Any = ()
) -> rowschema.RowSchema | None:
    """从资源字典的列定义派生封块要绑定的行 schema（§6.3.3）。

    行 schema 的字段 `name` 取字典的 `field_id` 而不是显示名：connector 交出来的行是
    按**来源列**做键的（CSV 表头、结果集列名），`field_id` 就是这根列的身份
    （`tabular.column_fields` 认列用的也是 `field_id`）；显示名随语言和改名变动，
    拿它当载荷键会让同一份数据在改名后解不出来。

    没有契约（`schema` 为空）时返回 `None`：调用方保持「缺 schema 明确报错」的现状，
    绝不按列序或样本兜底。
    """
    if not isinstance(schema, dict):
        return None
    raw_fields = [item for item in (schema.get("fields") or []) if isinstance(item, dict)]
    if not raw_fields:
        return None
    fields: list[dict[str, Any]] = []
    has_instant = False
    for raw in raw_fields:
        name = str(raw.get("field_id") or "").strip()
        if not name:
            raise ResourceError(
                "schema_unbindable", "资源字典里有字段缺 field_id，无法绑定行 schema"
            )
        where = f"资源字典字段 {name}"
        if str(raw.get("type") or "").strip().lower() == "timestamptz":
            has_instant = True
        fields.append(
            {
                "field_id": name,
                "name": name,
                "type": _platform_type_text(raw, where=where),
                "nullable": bool(raw.get("nullable", True)),
                # 有默认值的列允许整列缺省（CSV / 结果集里没这列也能封块）。
                "optional": _has_default(raw.get("default")),
            }
        )
    key = tuple(str(item) for item in (key_ids or ()))
    try:
        return rowschema.RowSchema.from_platform_schema(
            fields,
            unique_key=key,
            datetime_semantics="instant" if has_instant else "wall",
        )
    except (rowschema.RowCodecError, ValueError) as exc:
        code = getattr(exc, "code", "schema_invalid")
        message = getattr(exc, "message", str(exc))
        raise ResourceError(
            "schema_unbindable",
            f"资源字典的列定义无法派生行 schema（{code}）：{message}",
        ) from None


async def load_datasource(db: Any, ds_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT id, name, type, type_label, host, db_name, db_user, cred_cipher,"
        "       source_class, config, revision FROM dfc_datasource WHERE id = %s",
        (ds_id,),
    )
    if not row:
        raise ResourceError("ds_not_found", f"数据源不存在：{ds_id}")
    return row


async def _file_input_row(db: Any, ds_id: str, input_id: str) -> dict[str, Any]:
    """取来源文件输入的元数据；只有 `ready` 的文件才能参与刷新。"""
    row = await db.fetch_one(
        "SELECT id, ds_id, filename, state, byte_size, sha256, format, compression,"
        "       parse_options, storage_ref"
        "  FROM dfc_file_input WHERE id = %s AND ds_id = %s",
        (input_id, ds_id),
    )
    if not row:
        raise ResourceError("source_invalid", "来源文件输入不存在或不属于该数据源")
    if str(row.get("state") or "") != "ready":
        raise ResourceError("source_invalid", "来源文件输入尚未就绪，不能刷新")
    return row


def _stage_upload_file(
    input_row: dict[str, Any], *, ports: runtime_ports.RuntimePorts
) -> tuple[str, str]:
    """把只读的 `content.bin` 复制成带正确后缀的临时文件。

    file connector 按**路径后缀**判格式（`_detect_format`），而文件输入持久化的内容
    名固定是 `content.bin`，冻结后还是只读——只能复制一份到临时目录，用完即删，
    不动来源文件本身。
    """
    input_id = str(input_row.get("id") or "")
    source = ports.file_input.content_path(input_id)
    if not source.is_file():
        raise ResourceError("source_invalid", "来源文件内容不存在，不能刷新")
    fmt = str(input_row.get("format") or "csv")
    compression = str(input_row.get("compression") or "none")
    suffix = f".{fmt}" + (".gz" if compression == "gzip" else "")
    # D-211：0700 在受控沙箱 / 加固 Windows 上可能写不进去；统一走降级链，
    # 全失败抛已注册的「依赖未就绪」，不把权限问题伪装成来源文件损坏。
    tmp_dir = ports.temp.make_writable_temp_dir(
        "dfc-resource-", purpose="资源刷新用的临时目录"
    )
    target = Path(tmp_dir) / f"content{suffix}"
    try:
        shutil.copyfile(source, target)
    except OSError as exc:  # noqa: BLE001 - 磁盘问题按来源不可用报，不冒泡成 500
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise ResourceError("source_invalid", "来源文件读取失败，不能刷新") from exc
    return tmp_dir, str(target)


def _chunks_of(
    connector: Any, spec: ReadSpec, *, resource_id: Any, max_rows: int | None
) -> Iterator[list[dict[str, Any]]]:
    """逐块产出 connector 的 DATA 行，且**必须读到 EOF** 才算完整（A02 / §500）。

    "整表读完"的唯一凭据是块流末尾那个 EOF 块：没有它说明 connectors 中途停下了
    （典型是无排序键的源只返回一个受限批次），这时不能按完整资源定版，否则截断的
    数据会被当成全量发布出去。

    不在这里累积整表：调用方拿一块处理一块。`max_rows` 只是调用方显式给出的可选
    上限（0 / None 表示不设行数门禁，§3.2.2），不是固定硬限；超限报错退出、保留旧版本。
    """
    total = 0
    saw_eof = False
    for chunk in connector.read_chunks(spec):
        if chunk.kind == CHUNK_KIND_EOF:
            saw_eof = True
            continue
        if chunk.kind != CHUNK_KIND_DATA:
            continue
        rows = chunk.rows
        total += len(rows)
        if max_rows and total > int(max_rows):
            raise ResourceError(
                "too_large",
                f"资源 {resource_id} 超过 {max_rows} 行上限，保留旧版本（§500）",
            )
        yield rows
    if not saw_eof:
        raise ResourceError(
            "incomplete_read",
            f"资源 {resource_id} 的读取没有读到流结束标记（EOF），这次刷新作废、保留旧版本（§500）",
        )


def _drain_chunks(
    connector: Any, spec: ReadSpec, *, resource_id: Any, max_rows: int | None = None
) -> list[dict[str, Any]]:
    """兼容「确实要整表行」的调用方；刷新定版走 `read_snapshot`，不经过这里。"""
    return [row for rows in _chunks_of(
        connector, spec, resource_id=resource_id, max_rows=max_rows
    ) for row in rows]


async def _stream_rows(
    db: Any,
    row: dict[str, Any],
    *,
    keyring: Any,
    limits: ChunkLimits,
    max_rows: int | None,
    row_schema: Any = None,
    ports: runtime_ports.RuntimePorts,
) -> AsyncIterator[list[dict[str, Any]]]:
    """按源类型连上去，把每个 DATA 块原样交给调用方（upload 的临时目录随流清理）。

    `row_schema` 原样进 `ReadSpec`：connector 封块时据此绑定冻结行 schema（§6.3.3），
    缺了它就明确报错，不接受按列序/样本兜底。
    """
    kind = str(row.get("source_kind") or "")
    if kind == "upload":
        input_row = await _file_input_row(
            db, str(row.get("source_ds_id") or ""), str(row.get("source_ref") or "")
        )
        tmp_dir, staged = _stage_upload_file(input_row, ports=ports)
        doc = {
            "id": f"file:{input_row.get('id')}",
            "name": str(input_row.get("filename") or ""),
            "type": "file",
            "ds_type": "file",
            "source_class": "file",
            "storage_ref": staged,
            "config": {"storage_ref": staged, "input_id": str(input_row.get("id") or "")},
        }
        connector = build_connector("file")
        try:
            connector.connect(doc, "")
            spec = ReadSpec(
                schema="",
                table=str(input_row.get("filename") or ""),
                partition_id="__single__",
                block_rows=min(MAX_CHUNK_ROWS, int(limits.block_rows or MAX_CHUNK_ROWS)),
                block_bytes=min(MAX_CHUNK_BYTES, int(limits.block_bytes or MAX_CHUNK_BYTES)),
                block_latency_ms=int(getattr(limits, "block_latency_ms", 0) or 0),
                row_schema=row_schema,
            )
            for rows in _chunks_of(
                connector, spec, resource_id=row.get("id"), max_rows=max_rows
            ):
                yield rows
        finally:
            try:
                connector.close()
            finally:
                shutil.rmtree(tmp_dir, ignore_errors=True)
        return

    ds_id = str(row.get("source_ds_id") or "")
    ds_row = row.get("_ds_row") or {}
    if not ds_row:
        raise ResourceError("ds_not_found", f"资源 {row.get('id')} 没有可用的数据源行")
    creds = ports.crypto.unpack_credentials(keyring, ds_id, ds_row.get("cred_cipher"))
    spec = build_spec(row, limits, row_schema=row_schema)
    connector = build_connector(str(ds_row.get("type") or ""))
    try:
        connector.connect(ds_document(ds_row), secret_of(creds))
        for rows in _chunks_of(connector, spec, resource_id=row.get("id"), max_rows=max_rows):
            yield rows
    finally:
        connector.close()


async def read_all(
    db: Any,
    row: dict[str, Any],
    *,
    keyring: Any,
    limits: ChunkLimits,
    max_rows: int | None = DEFAULT_MAX_ROWS,
    row_schema: Any = None,
    ports: runtime_ports.RuntimePorts,
) -> list[dict[str, Any]]:
    """把资源对应的源整表读成行列表（给确实需要整表行的调用方；刷新定版不用）。"""
    rows: list[dict[str, Any]] = []
    async for chunk in _stream_rows(
        db,
        row,
        keyring=keyring,
        limits=limits,
        max_rows=max_rows,
        row_schema=row_schema,
        ports=ports,
    ):
        rows.extend(chunk)
    return rows


async def read_snapshot(
    db: Any,
    row: dict[str, Any],
    *,
    keyring: Any,
    limits: ChunkLimits,
    max_rows: int | None = DEFAULT_MAX_ROWS,
    row_schema: Any = None,
    ports: runtime_ports.RuntimePorts,
) -> Snapshot:
    """边读边编码出一份快照：内存峰值只有当前块与编码批次，不随总行数增长。

    完整性仍由 `_chunks_of` 的 EOF 凭据保证；编码中途失败会关掉临时流，不留下半份
    payload。设计依据：§3.2.1 `:234-246`（有限输入窗口、有限批次）与 §3.2.2 `:248-250`
    （不设资源总行数门禁，按块处理）。
    """
    builder = SnapshotBuilder()
    stream = _stream_rows(
        db,
        row,
        keyring=keyring,
        limits=limits,
        max_rows=max_rows,
        row_schema=row_schema,
        ports=ports,
    )
    try:
        async for chunk in stream:
            builder.add(chunk)
    except BaseException:
        builder.abort()
        raise
    finally:
        await stream.aclose()
    try:
        return builder.finish()
    except BaseException:
        builder.abort()
        raise


async def _min_versions(db: Any, *, ports: runtime_ports.RuntimePorts) -> int:
    """`resource_min_versions`：保留版本数由设置项决定，读不到就用代码默认值。"""
    try:
        keep = await ports.settings.get_int(db, "resource_min_versions")
    except Exception:  # noqa: BLE001 - 设置读失败不该让刷新整体不可用
        return store_mod.KEEP_VERSIONS
    return max(1, min(10_000, int(keep)))


async def _close_receipt(
    db: Any,
    receipt: dict[str, Any] | None,
    code: str,
    message: str,
    *,
    when: datetime | None,
    ports: runtime_ports.RuntimePorts,
) -> None:
    """把回执按失败收尾；没有回执就什么也不写（不伪造触发存证）。"""
    if not receipt:
        return
    async with db.transaction() as conn:
        await ports.receipts.mark_failed(
            conn, str(receipt["id"]), code=code, message=message, when=when
        )


async def _actor_of(db: Any, user_id: str) -> dict[str, Any] | None:
    """复核授权只需要操作者的身份与角色，不把整行用户交出去。"""
    if not user_id:
        return None
    return await db.fetch_one(
        "SELECT id, account, name, role, status FROM dfc_user WHERE id = %s", (str(user_id),)
    )


async def _authorization_problem(
    db: Any,
    row: dict[str, Any],
    receipt: dict[str, Any],
    *,
    ports: runtime_ports.RuntimePorts,
) -> str | None:
    """刷新真正读源之前的授权复核（契约 §9.10.2「受理与真正读取前均复核当前授权」）。

    回执里冻结的权限修订与当前一致时，说明角色矩阵自发起以来没动过，冻结的那份
    许可仍然成立，直接放行；修订变了或者当时没冻结（0048 之前的历史回执），就按
    当前状态重核三件事：账号还在用、角色仍有数据源读取权限、仍是资源所在空间的
    成员。任何一项不成立都返回客户可读的说明，由调用方把这次刷新收成终态——
    **不能拿一份已经被收回的许可继续读客户数据**。
    """
    user_id = str(receipt.get("requested_by") or "")
    if not user_id:
        return PERMISSION_REVOKED_MESSAGE
    frozen = receipt.get("permission_revision")
    current = await ports.permissions.current_revision(db)
    if frozen is not None and int(frozen) == int(current):
        return None
    actor = await _actor_of(db, user_id)
    if actor is None or str(actor.get("status") or "") != "active":
        return PERMISSION_REVOKED_MESSAGE
    who = {"id": str(actor.get("id") or ""), "role": str(actor.get("role") or "")}
    await ports.permissions.gate_ensure_fresh(db)
    if not ports.permissions.can(who, RESOURCE_PERM[0], RESOURCE_PERM[1], "read"):
        return PERMISSION_REVOKED_MESSAGE
    spaces = await ports.workspace.member_workspace_ids(db, who)
    if not ports.workspace.filter_visible(spaces, str(row.get("workspace_id") or "")):
        return PERMISSION_REVOKED_MESSAGE
    return None


async def _refuse_receipt(
    db: Any,
    receipt: dict[str, Any],
    *,
    message: str,
    when: datetime | None,
    ports: runtime_ports.RuntimePorts,
) -> str:
    """授权不成立时收尾：能跳过的按 skipped，其余按 failed（表上 CHECK 决定哪种）。

    `skipped` 只能给「scheduled + 还没启动」的回执；已经 running 的（attempt ≥ 1）
    或手动发起的回执只能记 failed，否则违反 0028 的 CHECK。
    """
    state = (
        "skipped"
        if str(receipt.get("trigger")) == "scheduled"
        and str(receipt.get("state")) == "pending"
        and int(receipt.get("attempt") or 0) == 0
        else "failed"
    )
    async with db.transaction() as conn:
        await ports.receipts.finish_receipt(
            conn,
            str(receipt["id"]),
            state=state,
            error_code=PERMISSION_REVOKED_CODE,
            error_message=message,
            when=when,
        )
    return state


async def _draft_contract(db: Any, resource_id: str) -> tuple[dict[str, Any] | None, list[str]]:
    """取这份资源的契约（`schema` 与有序唯一键），用于刷新定版时冻结版本账目。

    契约存在 `dfc_resource_draft` 里（所有来源类型建资源时都会落一行），刷新只读它、
    不改它：刷新产出的版本必须能说清「按什么字段去重、按哪版 schema 解释」，否则读侧
    只能把该版本判成未冻结的 `legacy`。
    """
    row = await db.fetch_one(
        "SELECT schema_json, unique_key_json FROM dfc_resource_draft WHERE resource_id = %s",
        (resource_id,),
    )
    if not row:
        return None, []
    schema = row.get("schema_json") if isinstance(row.get("schema_json"), dict) else None
    keys = [str(item) for item in (row.get("unique_key_json") or []) if isinstance(item, str)]
    return schema, keys


def _contract_drift_problem(
    snapshot: dict[str, Any] | None,
    schema: dict[str, Any] | None,
    key_ids: list[str],
    ds_row: dict[str, Any] | None,
) -> tuple[str, str] | None:
    """回执冻结的发布口径与执行时实际口径不一致时，返回 `(code, 客户可读说明)`。

    回执开出时冻结了两件事（`dfc/services/resource/dictionary.py` 的 `_publish_refresh`）：

    * `schema_digest`——按哪版字典结构发布；
    * `datasource_revision`——按哪版数据源配置（连接/凭据，审计 §10 Q06）读数据。

    执行侧若照当前 draft / 当前数据源发布，回执说的和落库版本就不是同一件事：同一个
    `receipt_hash` 会兑出结构或连接不同的版本，存证失效。所以判据只认冻结值。

    冻结值缺失时逐项跳过（保持旧行为）：0048 之前开出的历史回执没有这些项，凭缺失就
    拒绝会把正常刷新打成「作废」，与「不伪造失败」同一条纪律。
    """
    snapshot = snapshot or {}
    expected_digest = str(snapshot.get("schema_digest") or "")
    if expected_digest and expected_digest != store_mod.schema_fingerprint(schema, key_ids):
        return "schema_changed", "字典结构在回执开出后被修改，这次刷新作废，请按最新结构重新发起"
    frozen_ds = snapshot.get("datasource_revision")
    if frozen_ds is not None and ds_row is not None:
        current_ds = int(ds_row.get("revision") or 0)
        if int(frozen_ds) != current_ds:
            return (
                "source_changed",
                "数据源的连接或凭据在回执开出后被修改，这次刷新作废，请按最新配置重新发起",
            )
    return None


async def refresh_resource(
    db: Any,
    resource_id: str,
    *,
    ports: runtime_ports.RuntimePorts,
    refresh_id: str | None = None,
    keyring: Any = None,
    limits: ChunkLimits | None = None,
    max_rows: int | None = DEFAULT_MAX_ROWS,
    when: datetime | None = None,
    owner_instance: str | None = None,
) -> RefreshOutcome:
    """刷新一个资源：读 → 定版 / 无变化只记时间。

    发布 upload/query 资源会先写一条 `pending` 回执（§9.10.2），这里拿到回执后
    `running` → `succeeded | failed`；回执的 `source_revision` 与资源当前值不一致时
    按 CAS 作废这次刷新，绝不把新来源的数据挂到旧回执下。
    """
    row = await db.fetch_one(
        "SELECT id, name, source_kind, source_ds_id, source_ref, source_sql, refresh_cron,"
        "       source_revision, current_version_id, last_checked_at, created_by, workspace_id"
        "  FROM dfc_resource WHERE id = %s AND deleted_at IS NULL",
        (resource_id,),
    )
    if not row:
        raise ResourceError("not_found", f"资源不存在：{resource_id}")
    kind = str(row.get("source_kind") or "")
    if kind == MANUAL_SOURCE_KIND:
        # 人工维护的字典没有可拉的来源：如实回报，不伪造版本。
        return RefreshOutcome(
            resource_id=resource_id,
            status="skipped",
            detail="人工维护的资源没有来源可刷新，内容请走字典草稿接口",
        )
    if kind not in SUPPORTED_SOURCE_KINDS:
        raise ResourceError("unsupported_source", f"不支持的 source_kind：{kind!r}")
    if not row.get("source_ds_id"):
        raise ResourceError("no_source", f"资源 {resource_id} 缺少 source_ds_id")

    receipt: dict[str, Any] | None = None
    if refresh_id:
        receipt = await ports.receipts.get_receipt(db, resource_id, str(refresh_id))
        if receipt is None:
            raise ResourceError("refresh_not_found", f"刷新回执不存在：{refresh_id}")
    else:
        receipt = await ports.receipts.active_receipt(db, resource_id)

    if receipt is not None:
        if int(receipt.get("source_revision") or 0) != int(row.get("source_revision") or 0):
            await _close_receipt(
                db,
                receipt,
                "source_changed",
                "资源来源已变更，这次刷新作废，请按最新来源重新发起",
                when=when,
                ports=ports,
            )
            return RefreshOutcome(
                resource_id=resource_id,
                status="cancelled",
                detail="资源来源已变更，这次刷新作废",
            )
        if str(receipt.get("state")) in ports.receipts.FINISHED_STATES:
            return RefreshOutcome(
                resource_id=resource_id, status="stale", detail="这次刷新已有结果，不重复执行"
            )
        problem = await _authorization_problem(db, row, receipt, ports=ports)
        if problem is not None:
            state = await _refuse_receipt(
                db, receipt, message=problem, when=when, ports=ports
            )
            return RefreshOutcome(resource_id=resource_id, status=state, detail=problem)
        if str(receipt.get("state")) == "pending":
            async with db.transaction() as conn:
                claimed = await ports.receipts.mark_running(
                    conn,
                    str(receipt["id"]),
                    owner_instance=owner_instance,
                    when=when,
                )
            if claimed is None:
                receipt = await ports.receipts.get_receipt(
                    db, resource_id, str(receipt["id"])
                )
                if (
                    receipt is None
                    or str(receipt.get("state")) in ports.receipts.FINISHED_STATES
                ):
                    return RefreshOutcome(
                        resource_id=resource_id,
                        status="stale",
                        detail="这次刷新已被其它实例接走并结束，不重复执行",
                    )

    resolved_limits = limits or await load_limits(db)
    snapshot: Snapshot | None = None
    try:
        work = dict(row)
        if kind != "upload":
            work["_ds_row"] = await load_datasource(db, str(row["source_ds_id"]))
        schema, key_ids = await _draft_contract(db, resource_id)
        if receipt is not None:
            frozen = await ports.receipts.frozen_snapshot(db, str(receipt["id"]))
            drift = _contract_drift_problem(frozen, schema, key_ids, work.get("_ds_row"))
            if drift is not None:
                code, detail = drift
                await _close_receipt(db, receipt, code, detail, when=when, ports=ports)
                return RefreshOutcome(resource_id=resource_id, status="cancelled", detail=detail)
        # 封块要绑定的行 schema 从这份资源的字典列定义派生（§6.3.3）。没有契约时
        # `bound` 是 None，connector 会明确报错退出——不按列序或数据样本兜底。
        bound = row_schema_of_contract(schema, key_ids)
        snapshot = await read_snapshot(
            db,
            work,
            keyring=keyring,
            limits=resolved_limits,
            max_rows=max_rows,
            row_schema=bound,
            ports=ports,
        )
        created_by = None
        if receipt is not None:
            created_by = str(receipt.get("requested_by") or "") or None
        if created_by is None and row.get("created_by"):
            created_by = str(row["created_by"])
        result: PublishResult = await store_mod.publish(
            db,
            resource_id=resource_id,
            snapshot=snapshot,
            created_by=created_by,
            keep=await _min_versions(db, ports=ports),
            when=when,
            unique_key=key_ids,
            schema_digest=store_mod.schema_fingerprint(schema, key_ids),
            note=AUTO_VERSION_NOTE,
        )
    except ResourceError as exc:
        await _close_receipt(
            db, receipt, exc.kind or "refresh_failed", str(exc), when=when, ports=ports
        )
        raise
    except Exception:  # noqa: BLE001 - 具体栈留给日志，回执只记安全分类
        await _close_receipt(
            db, receipt, "refresh_failed", "刷新失败，请稍后重试", when=when, ports=ports
        )
        raise
    finally:
        # 文件背存的快照只在 publish 期间需要；成功、失败、取消都要删临时文件。
        if snapshot is not None:
            snapshot.cleanup()

    if receipt is not None:
        async with db.transaction() as conn:
            await ports.receipts.finish_receipt(
                conn,
                str(receipt["id"]),
                state="succeeded",
                version_id=result.version.id,
                when=when,
            )
    return RefreshOutcome(
        resource_id=resource_id,
        status="refreshed" if result.created else "unchanged",
        detail=f"{snapshot.row_count} 行",
        version_id=result.version.id,
        version_no=result.version.version_no,
        row_count=snapshot.row_count,
        sha256=snapshot.sha256,
    )


def next_due(
    row: dict[str, Any], *, ports: runtime_ports.RuntimePorts
) -> datetime | None:
    """算出该资源下次该刷新的时刻；计划没启用返回 None（只能手动刷新，§289）。"""
    plan = ports.sources.schedule_enabled(row)
    if plan is None:
        return None
    cron = str(plan.get("cron") or "").strip()
    if not cron:
        return None
    spec = ports.schedule.parse_cron(cron)
    last = row.get("last_checked_at")
    after = None
    if last:
        try:
            # D-092：last_checked_at 已是 TIMESTAMPTZ，驱动交回 datetime；
            # str(datetime) 会带上 '+00:00'，`parse` 会 ValueError。
            after = timeutil.parse(last)
        except Exception:  # noqa: BLE001 - 时间值坏掉就当作从没刷过
            after = None
    return ports.schedule.next_run(spec, after, tz=ports.sources.timezone_of(plan))


def due_slots(
    row: dict[str, Any],
    *,
    ports: runtime_ports.RuntimePorts,
    cursor: datetime | None = None,
    now: datetime | None = None,
    plan: dict[str, Any] | None = None,
) -> tuple[list[datetime], int, bool]:
    """算出「持久游标 → 现在」之间到期的计划时点，按时间升序返回（契约 §9.10）。

    返回 `(slots, dropped, clamped)`：

    - `slots`：到期时点，只保留**最新** `MAX_CATCHUP` 个；
    - `dropped`：被这条上限丢掉的更早时点个数，调用方必须留痕，不许静默；
    - `clamped`：游标早于 `now - MAX_LOOKBACK_HOURS`，已夹到窗口起点。

    游标为空表示「从没跑过」：从 `now` 前一分钟起算，只认之后到期的时点，不追补计划
    生效前的历史。这里纯时间推算：不读库、不看回执，也不决定补偿/并发策略。
    """
    schedule = plan if plan is not None else ports.sources.schedule_enabled(row)
    if schedule is None:
        return ([], 0, False)
    cron = str(schedule.get("cron") or "").strip()
    if not cron:
        return ([], 0, False)
    spec = ports.schedule.parse_cron(cron)
    zone = ports.sources.timezone_of(schedule)
    moment = now or timeutil.now()
    floor = moment - timedelta(hours=MAX_LOOKBACK_HOURS)
    anchor = cursor if cursor is not None else moment - timedelta(minutes=1)
    clamped = False
    if anchor < floor:
        anchor, clamped = floor, True
    slots: list[datetime] = []
    dropped = 0
    probe = anchor
    while True:
        step = ports.schedule.next_run(spec, probe, tz=zone)
        if step > moment:
            break
        slots.append(step)
        probe = step
        if len(slots) > MAX_CATCHUP:
            slots.pop(0)
            dropped += 1
    return (slots, dropped, clamped)


def _merge_cursor(row: dict[str, Any], receipt_slot: datetime | None) -> datetime | None:
    """持久游标 = max(last_checked_at, 该资源最后一条计划回执的 scheduled_at_utc)。

    游标不写进 `refresh_schedule` JSONB：那份 JSONB 由 `schedule_view` 原样下发、
    还计入 `source_digest`，塞内部键会污染接口响应，也会让 `source_revision` 误增。
    """
    last = row.get("last_checked_at")
    from_last: datetime | None = None
    if last:
        try:
            from_last = timeutil.parse(last)
        except Exception:  # noqa: BLE001 - 坏值当作没有
            from_last = None
    candidates = [moment for moment in (from_last, receipt_slot) if moment is not None]
    return max(candidates) if candidates else None


async def _receipt_cursor(db: Any, resource_ids: list[str], *, now: datetime) -> dict[str, datetime]:
    """批量取每个资源最后受理过的计划时点（只认不晚于 `now` 的，未来时点不挡推进）。"""
    if not resource_ids:
        return {}
    rows = await db.fetch_all(
        "SELECT resource_id, max(scheduled_at_utc) AS last_slot FROM dfc_resource_refresh"
        " WHERE resource_id = ANY(%s::text[]) AND scheduled_at_utc IS NOT NULL"
        "   AND scheduled_at_utc <= %s GROUP BY resource_id",
        (list(resource_ids), now),
    )
    cursors: dict[str, datetime] = {}
    for row in rows:
        slot = row.get("last_slot")
        if slot is not None:
            cursors[str(row["resource_id"])] = slot
    return cursors


async def due_resources(
    db: Any, *, ports: runtime_ports.RuntimePorts, now: datetime | None = None, limit: int = 50
) -> list[dict[str, Any]]:
    """列出到期的资源；行上带 `_plan` / `_slots` / `_dropped` / `_clamped`。

    到不到期由 `refresh_schedule` 说了算（`sources.schedule_enabled`）：`refresh_cron`
    只是派生出来给历史轮询看的文本，计划停用后即使残留 cron 也不再算到点。
    """
    rows = await db.fetch_all(
        "SELECT id, name, source_kind, source_ds_id, source_ref, source_sql, refresh_cron,"
        "       refresh_schedule, source_revision, current_version_id, last_checked_at,"
        "       created_by, workspace_id"
        "  FROM dfc_resource WHERE deleted_at IS NULL AND source_kind <> 'manual'"
        " ORDER BY last_checked_at NULLS FIRST, id LIMIT %s",
        (int(limit),),
    )
    moment = now or timeutil.now()
    candidates: list[dict[str, Any]] = []
    for row in rows:
        plan = ports.sources.schedule_enabled(row)
        if plan is None:
            continue
        candidates.append({**row, "_plan": plan})
    cursors = await _receipt_cursor(db, [str(item["id"]) for item in candidates], now=moment)
    due: list[dict[str, Any]] = []
    for row in candidates:
        try:
            cursor = _merge_cursor(row, cursors.get(str(row["id"])))
            slots, dropped, clamped = due_slots(
                row, ports=ports, cursor=cursor, now=moment, plan=row["_plan"]
            )
        except Exception:  # noqa: BLE001 - cron 写坏了只报这一条，不打断整轮
            due.append({**row, "_cron_error": str(row.get("refresh_cron"))})
            continue
        if not slots:
            continue
        due.append({**row, "_slots": slots, "_dropped": dropped, "_clamped": clamped})
    return due


def _scheduled_snapshot(
    row: dict[str, Any],
    *,
    scheduled_at: datetime,
    schema_digest: str,
    ports: runtime_ports.RuntimePorts,
) -> dict[str, Any]:
    """定时刷新的冻结来源合同：和手动路径同一份形状，读者不必区分是谁发起的。

    `scheduled_at` 也一起冻结：回执是按（资源, 来源修订, 计划时点）唯一记账的，
    跳过记录与真实刷新必须落在同一个计划时点上，否则复算时会重复计一次。
    """
    return {
        "source_revision": int(row.get("source_revision") or 0),
        "source": ports.sources.source_view(row),
        "refresh_schedule": ports.sources.schedule_view(row),
        "schema_digest": schema_digest,
        "scheduled_at": timeutil.fmt(scheduled_at),
    }


async def _skipped_outcome(
    db: Any,
    row: dict[str, Any],
    *,
    scheduled_at: datetime,
    code: str,
    message: str,
    when: datetime | None,
    ports: runtime_ports.RuntimePorts,
) -> RefreshOutcome:
    """记一条「这个计划时点跳过」的终态回执（契约 §9.10.2）。

    跳过的两种成因（上一次刷新还没结束、发起人的授权被收回）都必须留下持久记录：
    没有它，客户在回执列表里只看到「这个时点什么都没发生」，运维也无从判断是
    调度没跑还是被主动跳过。
    """
    resource_id = str(row["id"])
    requested_by = str(row.get("created_by") or "")
    snapshot = _scheduled_snapshot(
        row, scheduled_at=scheduled_at, schema_digest="", ports=ports
    )
    if not requested_by:
        return RefreshOutcome(
            resource_id=resource_id,
            status="failed",
            detail="这个资源没有记录发起人，无法按计划刷新，请先手动刷新一次",
        )
    async with db.transaction() as conn:
        written = await ports.receipts.record_skipped(
            conn,
            resource_id=resource_id,
            source_revision=int(row.get("source_revision") or 0),
            source_snapshot=snapshot,
            request_sha256=jsonx.canonical_digest(snapshot),
            refresh_id=ids.new_id("rf"),
            requested_by=requested_by,
            scheduled_at_utc=scheduled_at,
            code=code,
            message=message,
            when=when,
        )
    return RefreshOutcome(
        resource_id=resource_id,
        status="skipped",
        detail=message if written else "这个计划时点已经记过跳过，不重复记录",
    )


async def _busy_outcome(
    db: Any,
    row: dict[str, Any],
    *,
    scheduled_at: datetime,
    concurrency: str,
    when: datetime | None,
    ports: runtime_ports.RuntimePorts,
) -> RefreshOutcome:
    """同资源已有活跃回执时怎么办：只由 `concurrency_policy` 决定（契约 §9.10）。

    - `skip`：写终态 skipped（`attempt=0`、不读源、不出版本），这是默认行为；
    - `queue`：什么都不写，游标也不前进，等活跃回执结束后下一拍再落这个时点。
    """
    if concurrency == "queue":
        return RefreshOutcome(
            resource_id=str(row["id"]),
            status="skipped",
            detail=REFRESH_QUEUED_DETAIL,
        )
    return await _skipped_outcome(
        db,
        row,
        scheduled_at=scheduled_at,
        code=REFRESH_MERGED_CODE,
        message=REFRESH_MERGED_MESSAGE,
        when=when,
        ports=ports,
    )


async def _scheduled_refresh(
    db: Any,
    row: dict[str, Any],
    *,
    scheduled_at: datetime,
    keyring: Any,
    limits: ChunkLimits,
    max_rows: int | None,
    when: datetime | None,
    ports: runtime_ports.RuntimePorts,
    concurrency: str = "skip",
    owner_instance: str | None = None,
) -> RefreshOutcome:
    """定时刷新：先写意图回执，再走和手动刷新完全同一条执行路径。

    契约 §9.10.2 要求每次同步都有持久意图，所以这里先落一条 `trigger=scheduled`
    的回执，冻结源、计划、时点与当时的权限修订，之后的读取、出版本、错误分类全部由
    `refresh_resource` 用同一个状态机推进。同资源已有活跃回执时交给 `_busy_outcome`
    按并发策略处理：默认落一条 skipped，`queue` 则留给下一拍。
    """
    resource_id = str(row["id"])
    active = await ports.receipts.active_receipt(db, resource_id)
    if active is not None:
        return await _busy_outcome(
            db,
            row,
            scheduled_at=scheduled_at,
            concurrency=concurrency,
            when=when,
            ports=ports,
        )
    schema, key_ids = await _draft_contract(db, resource_id)
    snapshot = _scheduled_snapshot(
        row,
        scheduled_at=scheduled_at,
        schema_digest=store_mod.schema_fingerprint(schema, key_ids),
        ports=ports,
    )
    requested_by = str(row.get("created_by") or "")
    if not requested_by:
        return RefreshOutcome(
            resource_id=resource_id,
            status="failed",
            detail="这个资源没有记录发起人，无法按计划刷新，请先手动刷新一次",
        )
    try:
        async with db.transaction() as conn:
            receipt, _created = await ports.receipts.open_receipt(
                conn,
                resource_id=resource_id,
                source_revision=int(row.get("source_revision") or 0),
                trigger="scheduled",
                source_snapshot=snapshot,
                request_sha256=jsonx.canonical_digest(snapshot),
                refresh_id=ids.new_id("rf"),
                requested_by=requested_by,
                scheduled_at_utc=scheduled_at,
                permission_revision=await ports.permissions.current_revision(conn),
                when=when,
            )
    except ApiError as exc:
        if getattr(exc, "err", "") == "resource.refresh_conflict":
            return await _busy_outcome(
                db,
                row,
                scheduled_at=scheduled_at,
                concurrency=concurrency,
                when=when,
                ports=ports,
            )
        raise
    return await refresh_resource(
        db,
        resource_id,
        ports=ports,
        refresh_id=str(receipt["id"]),
        keyring=keyring,
        limits=limits,
        max_rows=max_rows,
        when=when,
        owner_instance=owner_instance,
    )


def _report_slot_loss(
    emit_event: Callable[..., Any] | None,
    row: dict[str, Any],
    *,
    dropped: int,
    clamped: bool,
) -> None:
    """把「被上限砍掉的时点」与「回溯窗口夹取」留痕：这两类丢弃不许静默发生。"""
    resource_id = str(row.get("id") or "")
    if dropped:
        log.warning(
            "资源 %s 有 %s 个计划时点超出单轮补跑上限 %s，只补最新的一批",
            resource_id,
            dropped,
            MAX_CATCHUP,
        )
        if emit_event is not None:
            emit_event(
                CATCHUP_TRUNCATED_EVENT,
                resource_id=resource_id,
                dropped=int(dropped),
                limit=MAX_CATCHUP,
            )
    if clamped:
        log.warning(
            "资源 %s 的计划游标早于回溯窗口 %s 小时，已夹到窗口起点",
            resource_id,
            MAX_LOOKBACK_HOURS,
        )
        if emit_event is not None:
            emit_event(
                LOOKBACK_CLAMPED_EVENT,
                resource_id=resource_id,
                lookback_hours=MAX_LOOKBACK_HOURS,
            )


async def refresh_due(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    keyring: Any = None,
    max_rows: int | None = DEFAULT_MAX_ROWS,
    limit: int = 10,
    now: datetime | None = None,
    when: datetime | None = None,
    owner_instance: str | None = None,
    emit_event: Callable[..., Any] | None = None,
) -> list[RefreshOutcome]:
    """刷新所有到期资源；单个失败不影响其它（同步面按资源逐条处理）。

    每行先按 `misfire_policy` 决定处理哪些时点（`coalesce_latest` 只要最新一个、
    `run_all` 从早到晚补），每个时点再按 `concurrency_policy` 决定忙时怎么办（见
    `_busy_outcome`）。两个策略互不影响，也不与「同一条执行路径」冲突。

    `emit_event` 是给调用方（`dfc.cli.scheduler` / `dfc.cli.resource`）的留痕出口：
    runtime 不 import cli，截断与夹取这两类静默风险必须由上层记进可观测输出。
    """
    limits = await load_limits(db)
    outcomes: list[RefreshOutcome] = []
    for row in await due_resources(db, ports=ports, now=now, limit=limit):
        resource_id = str(row["id"])
        if row.get("_cron_error"):
            outcomes.append(
                RefreshOutcome(
                    resource_id=resource_id,
                    status="failed",
                    detail=f"refresh_cron 非法：{row['_cron_error']!r}",
                )
            )
            continue
        slots = list(row.get("_slots") or ())
        if not slots:
            continue
        _report_slot_loss(
            emit_event,
            row,
            dropped=int(row.get("_dropped") or 0),
            clamped=bool(row.get("_clamped")),
        )
        plan = row.get("_plan") or {}
        misfire = ports.sources.policy_of(plan, "misfire_policy")
        concurrency = ports.sources.policy_of(plan, "concurrency_policy")
        targets = slots if misfire == "run_all" else slots[-1:]
        try:
            for scheduled_at in targets:
                outcome = await _scheduled_refresh(
                    db,
                    row,
                    scheduled_at=scheduled_at,
                    keyring=keyring,
                    limits=limits,
                    max_rows=max_rows,
                    when=when,
                    ports=ports,
                    concurrency=concurrency,
                    owner_instance=owner_instance,
                )
                outcomes.append(outcome)
                if concurrency == "queue" and outcome.status == "skipped":
                    # 排队策略下忙就停手：这个资源的后续时点留给下一拍，不写跳过回执
                    break
        except ResourceError as exc:
            outcomes.append(RefreshOutcome(resource_id=resource_id, status="failed", detail=f"[{exc.kind}] {exc}"))
        except Exception as exc:  # noqa: BLE001 - connector 抛的各种 ConnError 都在这层收口
            outcomes.append(
                RefreshOutcome(resource_id=resource_id, status="failed", detail=f"{type(exc).__name__}: {exc}")
            )
    return outcomes
