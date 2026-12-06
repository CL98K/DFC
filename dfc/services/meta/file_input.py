"""FILE 文件输入状态机（接口契约 §9.2.1）。

状态：`staging` → `uploaded` → `validating` → `ready`，失败置 `failed`；
删除走 `deleting` → `deleted`（进入 `deleting` 后不再允许上传/确认/分发）。

纪律：
- 内容落盘到 `config.DATA_DIR/file_inputs/<input_id>/content.bin`，上传中写 `content.part`；
  **不把整文件读进内存**：上传按块写盘 + 增量 sha256，校验按行流式读并限行数/字节数；
- `complete` 只把状态 CAS 到 `validating` 并返回 202（+ `status_url` 轮询地址），
  **有界解析放在后台任务里**（契约 §9.2.1：不在 API 进程解析不可信文件）；后台成功先把
  内容原子固化成只读，再 CAS 提交 `ready` 清单；失败转 `failed` 并留安全错误与审计；
- `delete` 先在库里互斥进入 `deleting`，再由后台任务核销磁盘副本并置 `deleted`；
  失败保留 `deleting`（可重试），不会出现「已删行但副本还在」的悬挂状态；
- 响应里不出现 `storage_ref`、物理路径、租约等内部字段。
"""

from __future__ import annotations

import asyncio
import base64
import csv
import gzip
import hashlib
import io
import json
import logging
import os
import re
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

from psycopg.types.json import Jsonb

from dfc import config
from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.timeutil import fmt, now
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.meta import datasource as datasource_service

log = logging.getLogger(__name__)

STATE_STAGING = "staging"
STATE_UPLOADED = "uploaded"
STATE_VALIDATING = "validating"
STATE_READY = "ready"
STATE_FAILED = "failed"
STATE_DELETING = "deleting"
STATE_DELETED = "deleted"

UPLOAD_STATES = (STATE_STAGING, STATE_UPLOADED)

#: 不能上传内容时给客户看的原因（handler-conventions §5：说清为什么 + 怎么办，不暴露状态值）。
_UPLOAD_BLOCKED = {
    STATE_VALIDATING: "这个文件正在校验，等校验结束后才能重新上传内容",
    STATE_READY: "这个文件已经校验通过，不需要再上传内容",
    STATE_FAILED: "这个文件没有通过校验，请重新创建一次上传",
    STATE_DELETING: "这个文件正在删除，请重新创建一次上传",
    STATE_DELETED: "这个文件已删除，请重新创建一次上传",
}

#: 不能确认校验时给客户看的原因。
_CONFIRM_BLOCKED = {
    STATE_STAGING: "这个文件还没有上传内容，请先上传文件内容再确认",
    STATE_FAILED: "这个文件没有通过校验，请重新创建一次上传",
    STATE_DELETING: "这个文件正在删除，请重新创建一次上传",
    STATE_DELETED: "这个文件已删除，请重新创建一次上传",
}


def _blocked_reason(state: str, table: dict[str, str], fallback: str) -> str:
    """把内部状态翻成客户文案；状态值只进日志，不出现在响应里。"""
    log.warning("文件输入状态不接受该操作 state=%s", state)
    return table.get(state, fallback)

FORMATS = ("csv", "jsonl", "xlsx", "parquet")
COMPRESSIONS = ("none", "gzip")
GZIP_FORMATS = ("csv", "jsonl")

#: 单次上传上限（超出 → 413 `file_input.too_large`）。
#: 来自 `DFC_FILE_UPLOAD_MAX_BYTES`；**设为 0 即关闭上传入口**（契约 §9.2.1 fail closed）。
MAX_UPLOAD_BYTES = config.FILE_UPLOAD_MAX_BYTES
#: 同步校验上限：超过这个大小的 CSV/JSONL 只抽样前 N 行，其余格式直接判失败。
#: 来自 `DFC_FILE_VALIDATE_MAX_BYTES`；0 = 关闭校验入口（complete 一律失败并说明原因）。
MAX_VALIDATE_BYTES = config.FILE_VALIDATE_MAX_BYTES
#: 同步校验采样行上限；0 = 不限制。来自 `DFC_FILE_VALIDATE_MAX_ROWS`。
MAX_VALIDATE_ROWS = config.FILE_VALIDATE_MAX_ROWS
#: 采样行上限为 0 时用于判断「是否已采样」的哨兵上界
_ROW_LIMIT = MAX_VALIDATE_ROWS if MAX_VALIDATE_ROWS > 0 else 2**62
MAX_COLUMNS = 256
CHUNK_SIZE = 1024 * 1024

PARSER_VERSION = "dfc-file-parser/1"

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
INPUT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

DEFAULT_PARSE_OPTIONS: dict[str, dict[str, Any]] = {
    "csv": {"encoding": "utf-8", "delimiter": ",", "quotechar": '"', "has_header": True},
    "jsonl": {"encoding": "utf-8"},
    "xlsx": {"sheet_index": 0, "has_header": True},
    "parquet": {},
}

_COLUMNS = (
    "id, ds_id, owner, filename, state, byte_size, sha256, format, compression,"
    " parse_options, schema_json, parser_version, storage_ref, manifest_hash,"
    " generation, rev, last_error, created_at, updated_at"
)


# --------------------------------------------------------------------------- #
# 执行器适配：幂等 action 里拿到的连接与 Database 用同一套 fetch/execute 形状
# --------------------------------------------------------------------------- #
class _ConnRunner:
    """把 psycopg 事务连接包成 Database 的子集接口（sql 一律参数化）。"""

    def __init__(self, conn) -> None:
        self._conn = conn

    async def fetch_one(self, sql: str, params: tuple | list = ()):
        cur = await self._conn.execute(sql, params)
        return await cur.fetchone()

    async def fetch_all(self, sql: str, params: tuple | list = ()):
        cur = await self._conn.execute(sql, params)
        return await cur.fetchall()

    async def fetch_value(self, sql: str, params: tuple | list = ()):
        row = await self.fetch_one(sql, params)
        if not row:
            return None
        return next(iter(row.values()))

    async def execute(self, sql: str, params: tuple | list = ()) -> int:
        cur = await self._conn.execute(sql, params)
        return cur.rowcount


def _runner(db, conn):
    return _ConnRunner(conn) if conn is not None else db


# --------------------------------------------------------------------------- #
# 落盘路径
# --------------------------------------------------------------------------- #
def input_dir(input_id: str) -> Path:
    return Path(config.DATA_DIR) / "file_inputs" / input_id


def content_path(input_id: str) -> Path:
    return input_dir(input_id) / "content.bin"


def upload_path(input_id: str) -> Path:
    return input_dir(input_id) / "content.part"


def storage_ref(input_id: str) -> str:
    """相对路径引用（不对外回显，只落库给运行面用）。"""
    return f"file_inputs/{input_id}/content.bin"


def purge_files(input_id: str) -> None:
    """删掉该输入的全部落盘内容。

    校验成功的 `content.bin` 已按契约 §9.2.1 固化成只读，而 Windows 上只读文件删不掉
    （`rmtree(ignore_errors=True)` 会静默留下目录），所以先清只读位再删。删不干净不吞异常：
    调用方保留 `deleting` 状态等重试，避免出现「库里说已删、盘上还在」。
    """
    if not INPUT_ID_RE.match(input_id):
        return
    directory = input_dir(input_id)
    if not directory.exists():
        return
    for path in directory.rglob("*"):
        try:
            os.chmod(path, 0o666)
        except OSError:  # pragma: no cover - 文件系统异常
            pass
    try:
        shutil.rmtree(directory)
    except OSError as exc:
        log.warning("清理文件输入落盘失败 input=%s: %s", input_id, exc)
        raise


# --------------------------------------------------------------------------- #
# 读取 / 校验辅助
# --------------------------------------------------------------------------- #
async def _require_datasource(runner, ds_id: str, *, require_file: bool) -> dict[str, Any]:
    row = await runner.fetch_one(
        "SELECT id, name, type FROM dfc_datasource WHERE id = %s AND deleted_at IS NULL", (ds_id,)
    )
    if row is None:
        raise ApiError("datasource.not_found")
    if require_file and row["type"] != "file":
        raise bad_param("datasource", "只有「文件输入（file）」类型的数据源可以创建文件输入")
    return row


async def _require_input(runner, ds_id: str, input_id: str) -> dict[str, Any]:
    if not INPUT_ID_RE.match(input_id or ""):
        raise ApiError("file_input.not_found")
    row = await runner.fetch_one(
        f"SELECT {_COLUMNS} FROM dfc_file_input WHERE id = %s AND ds_id = %s",
        (input_id, ds_id),
    )
    if row is None:
        raise ApiError("file_input.not_found")
    return row


async def _receipts(runner, input_id: str) -> dict[str, int]:
    rows = await runner.fetch_all(
        "SELECT state, count(*) AS c FROM dfc_file_input_distribution"
        " WHERE input_id = %s GROUP BY state",
        (input_id,),
    )
    counts = {str(row["state"]): int(row["c"]) for row in rows}
    total = sum(counts.values())
    ready = counts.get("ready", 0)
    failed = counts.get("failed", 0)
    deleted = counts.get("deleted", 0)
    return {
        "total": total,
        "ready": ready,
        "failed": failed,
        "pending": max(0, total - ready - failed - deleted),
    }


def _input_object(row: dict[str, Any], receipts: dict[str, int]) -> dict[str, Any]:
    return {
        "input_id": row["id"],
        "state": row["state"],
        "filename": row["filename"],
        "byte_size": int(row["byte_size"] or 0),
        "sha256": row["sha256"],
        "format": row["format"],
        "compression": row["compression"],
        "parse_options": row["parse_options"] or {},
        "schema": row["schema_json"],
        "parser_version": row["parser_version"],
        "manifest_hash": row["manifest_hash"],
        "last_error": row["last_error"],
        "created_at": fmt(row["created_at"]) if row["created_at"] else None,
        "updated_at": fmt(row["updated_at"]) if row["updated_at"] else None,
        "receipts": receipts,
    }


async def _object(runner, row: dict[str, Any]) -> dict[str, Any]:
    return _input_object(row, await _receipts(runner, row["id"]))


# --------------------------------------------------------------------------- #
# 列表（选择器用：不暴露文件名、解析配置、内部路径）
# --------------------------------------------------------------------------- #
LIST_DEFAULT_LIMIT = 20
LIST_MAX_LIMIT = 100

#: 列表项只回固定六键；`sha256` / `byte_size` 是重申上传时的对账依据。
_LIST_COLUMNS = "id, state, byte_size, sha256, created_at"
#: 翻页位置的长度上限：超出即视为非法输入，不做解码。
_CURSOR_MAX_LENGTH = 512


def _list_limit(raw: Any) -> int:
    """`limit` 缺省 20、上限 100；非整数 / 非正数 → 400 `common.bad_param`。"""
    if raw is None or raw == "":
        return LIST_DEFAULT_LIMIT
    if isinstance(raw, bool):
        raise bad_param("limit", "必须是大于 0 的整数")
    try:
        number = int(str(raw).strip())
    except (TypeError, ValueError):
        raise bad_param("limit", "必须是大于 0 的整数") from None
    if number <= 0:
        raise bad_param("limit", "必须是大于 0 的整数")
    return min(number, LIST_MAX_LIMIT)


def _encode_cursor(ds_id: str, row: dict[str, Any]) -> str:
    """把「上一页最后一行的位置」编码成不透明串（含 ds_id，跨数据源不能混用）。"""
    created_at = row["created_at"]
    payload = {
        "d": ds_id,
        "t": created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at),
        "i": str(row["id"]),
    }
    blob = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return base64.urlsafe_b64encode(blob).decode("ascii").rstrip("=")


def _decode_cursor(raw: str, ds_id: str) -> tuple[datetime, str]:
    """严格解码翻页位置；任何异常都按 `common.bad_param` 回 400，不猜、不跳过。"""
    text = (raw or "").strip()
    if not text or len(text) > _CURSOR_MAX_LENGTH:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    try:
        blob = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
        data = json.loads(blob)
    except (ValueError, TypeError, UnicodeError):
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始") from None
    if not isinstance(data, dict) or data.get("d") != ds_id:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    input_id = data.get("i")
    stamp = data.get("t")
    if (
        not isinstance(input_id, str)
        or not INPUT_ID_RE.match(input_id)
        or not isinstance(stamp, str)
    ):
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    try:
        created_at = datetime.fromisoformat(stamp)
    except ValueError:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始") from None
    if created_at.tzinfo is None:
        raise bad_param("cursor", "翻页位置不合法，请从第一页重新开始")
    return created_at, input_id


def _list_object(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "input_id": row["id"],
        "state": row["state"],
        "byte_size": int(row["byte_size"] or 0),
        "sha256": row["sha256"],
        "created_at": fmt(row["created_at"]) if row["created_at"] else None,
        # `dfc_file_input` 目前没有有效期列（0007 建表、0016 只加了空间/目录列）：
        # 不虚构一个时间，明确回空；将来有清理策略时再补真实值。
        "expires_at": None,
    }


async def list_inputs(
    db, *, user: dict[str, Any] | None, ds_id: str, limit: Any = None, cursor: Any = None
) -> dict[str, Any]:
    """`GET /datasources/{id}/file-inputs`：可见数据源下的输入，创建时间倒序分页。

    可见性以数据源为界（`datasource.not_found`，契约 §9.9.1 统一 404）：数据源不可见时，
    它的输入也不可见；**过滤在服务层做**，不依赖前端。
    """
    # 不可见 404；可见后判该空间 datasource.read（契约 :874 查询/预览 = read∩成员）。
    await datasource_service.readable_row(db, user, ds_id)
    size = _list_limit(limit)

    where = ["ds_id = %s", "deleted_at IS NULL"]
    params: list[Any] = [ds_id]
    if cursor:
        created_at, cursor_id = _decode_cursor(str(cursor), ds_id)
        where.append("(created_at < %s OR (created_at = %s AND id < %s))")
        params.extend([created_at, created_at, cursor_id])
    params.append(size + 1)

    found = list(
        await db.fetch_all(
            f"SELECT {_LIST_COLUMNS} FROM dfc_file_input WHERE {' AND '.join(where)}"
            " ORDER BY created_at DESC, id DESC LIMIT %s",
            tuple(params),
        )
    )
    page = found[:size]
    payload: dict[str, Any] = {"items": [_list_object(row) for row in page]}
    if len(found) > size and page:
        payload["next_cursor"] = _encode_cursor(ds_id, page[-1])
    return payload


# --------------------------------------------------------------------------- #
# 请求体
# --------------------------------------------------------------------------- #
def _clean_filename(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise bad_param("filename", "文件名必填")
    name = value.strip().replace("\\", "/")
    base = name.rsplit("/", 1)[-1]
    if not base or base in (".", "..") or ".." in base:
        raise bad_param("filename", "文件名不合法")
    if len(base) > 200:
        raise bad_param("filename", "长度不能超过 200 个字符")
    return base


def _clean_byte_size(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        if isinstance(value, str) and value.strip().isdigit():
            value = int(value.strip())
        else:
            raise bad_param("byte_size", "必须是字节数（非负整数）")
    if value < 0:
        raise bad_param("byte_size", "必须是非负整数")
    if MAX_UPLOAD_BYTES <= 0:
        raise ApiError("file_input.too_large", "文件上传入口已关闭（未配置上传限额）")
    if value > MAX_UPLOAD_BYTES:
        raise ApiError(
            "file_input.too_large",
            f"文件超过上传上限（{MAX_UPLOAD_BYTES // (1024 * 1024)} MiB）",
        )
    return int(value)


def _clean_sha256(value: Any) -> str:
    if not isinstance(value, str) or not SHA256_RE.match(value.strip().lower()):
        raise bad_param("sha256", "必须是 64 位十六进制摘要")
    return value.strip().lower()


def _clean_format(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text not in FORMATS:
        raise ApiError("file_input.unsupported_format", "只支持 csv、jsonl、xlsx、parquet 四种格式")
    return text


def _clean_compression(value: Any, fmt_name: str) -> str:
    text = str(value or "none").strip().lower() or "none"
    if text not in COMPRESSIONS:
        raise ApiError("file_input.unsupported_format", "压缩方式只支持 none 或 gzip")
    if text == "gzip" and fmt_name not in GZIP_FORMATS:
        raise ApiError("file_input.unsupported_format", "gzip 压缩只支持 csv 与 jsonl 格式")
    return text


def _clean_parse_options(value: Any, fmt_name: str) -> dict[str, Any]:
    merged = dict(DEFAULT_PARSE_OPTIONS.get(fmt_name, {}))
    if value is None:
        return merged
    if not isinstance(value, dict):
        raise bad_param("parse_options", "必须是对象")
    unknown = [key for key in value if key not in merged]
    if unknown:
        raise bad_param("parse_options", f"暂不支持选项 {unknown[0]}")
    merged.update(value)
    return merged


# --------------------------------------------------------------------------- #
# 创建 / 上传 / 确认 / 查询 / 删除
# --------------------------------------------------------------------------- #
async def create(
    db, *, conn, user, ds_id: str, body: Any, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /datasources/{id}/file-inputs` → 201 + `state=staging`。"""
    if not isinstance(body, dict):
        raise bad_param("body", "必须是 JSON 对象")
    runner = _runner(db, conn)
    # 可见性以数据源为界（与列表 / 单条读同一口径）：不可见按 `datasource.not_found`
    # 回 404，不在错误里区分「不存在」与「无权」——403 本身就是存在性泄露。
    ds = await datasource_service.visible_row(runner, user, ds_id)
    # 可见后判该空间 datasource.update（契约 :487 创建文件输入 = update∩成员；写入不隐含 read）。
    perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "update")
    if ds["type"] != "file":
        raise bad_param("datasource", "只有「文件输入（file）」类型的数据源可以创建文件输入")

    filename = _clean_filename(body.get("filename"))
    byte_size = _clean_byte_size(body.get("byte_size"))
    sha256 = _clean_sha256(body.get("sha256"))
    fmt_name = _clean_format(body.get("format"))
    compression = _clean_compression(body.get("compression"), fmt_name)
    parse_options = _clean_parse_options(body.get("parse_options"), fmt_name)

    input_id = new_id("fi_")
    timestamp = now()
    await runner.execute(
        "INSERT INTO dfc_file_input"
        " (id, ds_id, workspace_id, category_id, owner, filename, state, byte_size, sha256,"
        "  format, compression, parse_options, schema_json, parser_version, storage_ref,"
        "  manifest_hash, generation, rev, last_error, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s, NULL,"
        "         0, 0, NULL, %s, %s)",
        (
            input_id,
            ds_id,
            # 输入跟着数据源的空间与业务分类走：按行判定的路径（空间删除 / 导出 / 审计）
            # 才不会算错归属
            ds["workspace_id"],
            ds["category_id"],
            (user or {}).get("id"),
            filename,
            STATE_STAGING,
            byte_size,
            sha256,
            fmt_name,
            compression,
            Jsonb(parse_options),
            PARSER_VERSION,
            storage_ref(input_id),
            timestamp,
            timestamp,
        ),
    )
    await audit_service.record_for(
        db, user, "创建文件输入", f"{filename}（{input_id}）", ip=ip, conn=conn
    )
    row = await _require_input(runner, ds_id, input_id)
    return (201, await _object(runner, row))


async def prepare_upload(
    db, *, ds_id: str, input_id: str, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """上传前的状态校验（流式写入前调用）。

    带上 `user` 时先按数据源判空间可见与 `datasource.update` 动作（契约 :488
    传输内容 = update∩成员）；为 `None` 时只做状态校验（内部调用）。
    """
    if user is not None:
        ds = await datasource_service.visible_row(db, user, ds_id)
        perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "update")
    row = await _require_input(db, ds_id, input_id)
    if row["state"] not in UPLOAD_STATES:
        raise ApiError(
            "file_input.state_conflict",
            _blocked_reason(
                row["state"],
                _UPLOAD_BLOCKED,
                "这个文件现在不能上传内容，请刷新状态后再试",
            ),
        )
    return row


async def finish_upload(
    db,
    *,
    ds_id: str,
    input_id: str,
    written: int,
    digest: str,
    user: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """上传收尾：核对长度与 SHA-256，然后置 `uploaded`。

    带上 `user` 时先判空间可见与 `datasource.update` 动作（契约 :488）；为 `None`
    时只做收尾（内部调用）。
    """
    if user is not None:
        ds = await datasource_service.visible_row(db, user, ds_id)
        perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "update")
    row = await _require_input(db, ds_id, input_id)
    expected_bytes = int(row["byte_size"] or 0)
    if digest != row["sha256"] or written != expected_bytes:
        discard_upload(input_id)
        raise ApiError(
            "file_input.state_conflict",
            "这次上传的内容和创建时登记的文件信息不一致，请重新创建一次上传后再传",
        )
    target = content_path(input_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    part = upload_path(input_id)
    # 审计 B09（`docs/impl/full-repository-audit-2026-12-06.md:204`）：收尾必须是
    # 「按预期 state/rev 占住这一行 → 再落内容」。原先先 `part.replace(target)` 再无
    # 条件写 `state=uploaded`，并发 `complete` / `delete` 或 DB 失败都能把已冻结的
    # content.bin 覆盖掉、把 `deleted` 倒退成 `uploaded`。CAS 条件用读到的 state 与
    # rev（rev 是这一步的状态版本号，写成功即自增，其它写路径也照此递增）。
    expected_state = str(row["state"])
    expected_rev = int(row["rev"] or 0)
    async with db.transaction() as conn:
        # `conn` 是 psycopg 连接：`await conn.execute(...)` 返回的是**游标**，受影响
        # 行数在 `cursor.rowcount` 上（`dfc/store/pg.py:106-123` 即此口径）。早期版本
        # 直接拿返回值比 `!= 1`，游标永远不等于 1，于是每次收尾都被判成冲突。
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE dfc_file_input"
                "   SET state = %s, storage_ref = %s, updated_at = %s, rev = rev + 1"
                " WHERE id = %s AND ds_id = %s AND state = %s AND rev = %s",
                (
                    STATE_UPLOADED,
                    storage_ref(input_id),
                    now(),
                    input_id,
                    ds_id,
                    expected_state,
                    expected_rev,
                ),
            )
            affected = cursor.rowcount
        if affected != 1:
            raise ApiError(
                "file_input.state_conflict",
                "这个文件的状态已经变了（可能被删除或已在处理），请刷新后再试",
            )
        try:
            if part.exists():
                part.replace(target)
        except OSError as exc:
            # 内容没落成 → 让事务回滚，状态留在可重试的那一档；分片还在，重传即可。
            # 这里不新增错误码（`dfc/common/errors.py` 不在本批写域），交给框架把未预期
            # 异常收敛成 500 `common.internal_error`，日志里有 path 与 errno 可查。
            log.warning("文件内容落盘失败 input=%s: %s", input_id, exc)
            raise
    return await _object(db, await _require_input(db, ds_id, input_id))


def discard_upload(input_id: str) -> None:
    """只删掉未完成的上传分片（保留已有的 content.bin）。"""
    if not INPUT_ID_RE.match(input_id):
        return
    try:
        upload_path(input_id).unlink(missing_ok=True)
    except OSError as exc:  # pragma: no cover - 文件系统异常
        log.warning("清理未完成上传失败 input=%s: %s", input_id, exc)


async def complete(
    db, *, conn, user, ds_id: str, input_id: str, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST .../complete`：受理确认（202 + `validating`），校验交给后台任务。

    契约 §9.2.1：响应用 202 表示「已受理」，不代表已就绪；调用方按 `status_url`
    轮询到 `ready` / `failed`。已 `ready` 的同身份确认仍返回 200（幂等友好）。

    能在请求内同步判定的「内容不符合声明的格式 / 校验规则」当场以 422 拒绝（契约 §4.2
    与 §9.2.1 的「同步内容拒绝」），状态不动、同一请求可重试；判不了的（超出同步校验
    上限、校验入口关闭、格式不支持）仍走 202 + 后台校验，行为与之前一致。
    """
    runner = _runner(db, conn)
    # 不可见 404；可见后判该空间 datasource.update（契约 :489 确认 = update∩成员）。
    ds = await datasource_service.visible_row(runner, user, ds_id)
    perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "update")
    row = await _require_input(runner, ds_id, input_id)
    state = row["state"]
    if state == STATE_READY:
        return (200, await _object(runner, row))
    if state not in (STATE_UPLOADED, STATE_VALIDATING):
        raise ApiError(
            "file_input.state_conflict",
            _blocked_reason(
                state,
                _CONFIRM_BLOCKED,
                "这个文件现在不能确认，请刷新状态后再试",
            ),
        )
    if not content_path(input_id).is_file():
        raise ApiError("file_input.state_conflict", "内容尚未上传完成，请先上传文件内容")

    if state == STATE_UPLOADED:
        # 首次确认：先做一次有界的同步校验，把「内容确实不合规」当场转成 422。
        # 已 validating（重放）时不重复解析，交给正在跑的后台任务。
        rejected = await asyncio.to_thread(
            _sync_reject_reason,
            content_path(input_id),
            row["format"],
            row["compression"],
            row["parse_options"] or {},
            int(row["byte_size"] or 0),
        )
        if rejected:
            raise ApiError("file_input.validation_failed", rejected)

    # CAS：只有「读到的还是这个状态」才算进入校验，避免把已被并发置成 failed/deleted 的行拖回 validating。
    moved = await runner.execute(
        "UPDATE dfc_file_input SET state = %s, last_error = NULL, updated_at = %s"
        " WHERE id = %s AND ds_id = %s AND state = %s AND sha256 = %s",
        (STATE_VALIDATING, now(), input_id, ds_id, state, row["sha256"]),
    )
    if not moved:  # pragma: no cover - 只有并发写才会走到
        current = await _require_input(runner, ds_id, input_id)
        if current["state"] == STATE_READY:
            return (200, await _object(runner, current))
        raise ApiError("file_input.state_conflict", "文件输入状态已变化，请刷新后重试")

    await audit_service.record_for(
        db,
        user,
        "确认文件输入",
        f"{row['filename']}（{input_id}）已受理，等待后台校验",
        ip=ip,
        conn=conn,
    )
    payload = await _object(runner, await _require_input(runner, ds_id, input_id))
    payload["status_url"] = input_status_url(ds_id, input_id)
    return (202, payload)


def input_status_url(ds_id: str, input_id: str) -> str:
    """202 回给调用方的轮询地址（与 `dfc/web/handlers/file_input.py` 的路由前缀一致）。"""
    return f"/api/v1/datasources/{ds_id}/file-inputs/{input_id}"


async def get(
    db, *, ds_id: str, input_id: str, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET .../file-inputs/{input_id}`：只读状态，不回显物理路径。

    带上 `user` 时先判数据源可见与该空间 `datasource.read` 动作（契约 :490 查询 = read∩成员）；
    为 `None` 时只做可见性判定（供重放守卫 `replay_guards.file_input_visible` 使用）。
    """
    if user is not None:
        ds = await datasource_service.visible_row(db, user, ds_id)
        perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "read")
    else:
        await _require_datasource(db, ds_id, require_file=False)
    row = await _require_input(db, ds_id, input_id)
    return await _object(db, row)


async def delete(
    db, *, conn, user, ds_id: str, input_id: str, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`DELETE .../file-inputs/{input_id}`：进入可审计删除流程（202 + `deleting`）。

    契约 §9.2.1：先在库里以行锁互斥进入 `deleting`（此后 pin / 上传 / 分发都被拒绝），
    副本核销交给后台任务；已 `deleted` 的同身份请求返回 200。被引用 → 409。
    """
    runner = _runner(db, conn)
    # 不可见 404；可见后判该空间 datasource.update（契约 :491 删除 = update∩成员）。
    ds = await datasource_service.visible_row(runner, user, ds_id)
    perm.assert_space(user, str(ds["workspace_id"] or ""), "datasource", "update")
    # 行锁：把「进入删除」与「新增 pin / 分发」串行化，避免检查与置位之间的竞态。
    row = await runner.fetch_one(
        f"SELECT {_COLUMNS} FROM dfc_file_input WHERE id = %s AND ds_id = %s FOR UPDATE",
        (input_id, ds_id),
    )
    if row is None:
        raise ApiError("file_input.not_found")
    if row["state"] == STATE_DELETED:
        return (200, await _object(runner, row))

    pins = await runner.fetch_value(
        "SELECT count(*) FROM dfc_file_input_pin WHERE input_id = %s", (input_id,)
    )
    if pins:
        raise ApiError(
            "file_input.in_use",
            f"文件输入仍被 {int(pins)} 个对象引用，请先解除引用",
        )
    active = await runner.fetch_value(
        "SELECT count(*) FROM dfc_file_input_distribution"
        " WHERE input_id = %s AND state NOT IN ('deleted', 'failed')",
        (input_id,),
    )
    if active:
        raise ApiError(
            "file_input.in_use",
            f"仍有 {int(active)} 个分发实例在使用该文件输入",
        )
    # 数据源配置里绑定的 `config.input_id`（契约 §9.2.1：FILE 数据源指向的受控输入）
    # 也是活动引用：pin / 分发都没有记录它，只查那两张表会留下悬空的绑定。
    bound = await runner.fetch_value(
        "SELECT count(*) FROM dfc_datasource"
        " WHERE deleted_at IS NULL AND config->>'input_id' = %s",
        (input_id,),
    )
    if bound:
        raise ApiError(
            "file_input.in_use",
            f"这个文件还被 {int(bound)} 个数据源使用，请先在数据源里解除绑定再删除",
        )

    if row["state"] != STATE_DELETING:
        await runner.execute(
            "UPDATE dfc_file_input SET state = %s, updated_at = %s"
            " WHERE id = %s AND ds_id = %s AND state = %s",
            (STATE_DELETING, now(), input_id, ds_id, row["state"]),
        )
        await audit_service.record_for(
            db,
            user,
            "删除文件输入",
            f"{row['filename']}（{input_id}）已进入删除",
            ip=ip,
            conn=conn,
        )
    # 已是 deleting（上次删除未收尾）：同一身份重试，仍然 202 并把收尾再调度一次。
    return (202, await _object(runner, await _require_input(runner, ds_id, input_id)))


# --------------------------------------------------------------------------- #
# 后台收尾：complete 的解析、delete 的副本核销
#
# 本进程内没有独立 worker，用 asyncio 任务承接（与 `dfc/app.py` 的清理循环同一路数）。
# 任务在请求事务提交后由 handler 调度，所以后台一定能看到已提交的 validating / deleting。
# --------------------------------------------------------------------------- #
_BACKGROUND_TASKS: set[asyncio.Task] = set()


def _spawn(coro) -> asyncio.Task:
    task = asyncio.ensure_future(coro)
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_TASKS.discard)
    return task


async def settle() -> None:
    """等所有后台任务收尾（测试轮询与关服前收尾用）。"""
    while _BACKGROUND_TASKS:
        await asyncio.gather(*list(_BACKGROUND_TASKS), return_exceptions=True)


def schedule_validation(
    db, *, user, ds_id: str, input_id: str, ip: str | None = None
) -> None:
    """在请求事务提交后调度后台校验（幂等重放也会再调度，后台看到非 validating 会直接退出）。"""
    _spawn(
        _validate_in_background(db, user=user, ds_id=ds_id, input_id=input_id, ip=ip)
    )


def schedule_deletion(
    db, *, user, ds_id: str, input_id: str, ip: str | None = None
) -> None:
    """在请求事务提交后调度后台删除收尾；失败保留 `deleting`，重试再调度。"""
    _spawn(_purge_in_background(db, user=user, ds_id=ds_id, input_id=input_id, ip=ip))


def _freeze(path: Path) -> None:
    """把已校验内容固化成只读（契约：先固化副本，再 CAS 提交 ready 清单）。

    审计 B10：固化失败必须让调用方知道（抛 `OSError`），不能吞成 warning——否则
    `ready` 会落在仍可写的文件上。
    """
    os.chmod(path, 0o444)


async def _validate_in_background(
    db, *, user, ds_id: str, input_id: str, ip: str | None = None
) -> None:
    """后台校验入口：任何未预期异常都要收敛成 `failed`。

    审计 B19（`docs/impl/full-repository-audit-2026-12-06.md:214`）：`_spawn` 的
    done 回调只 discard 任务，异常会静默消失、行永远停在 `validating`（客户既拿不到
    失败原因，也无法重试）。这里兜住所有非预期异常，并把状态写成可重试的 `failed`。
    """
    try:
        await _validate_and_settle(db, user=user, ds_id=ds_id, input_id=input_id, ip=ip)
    except Exception:  # noqa: BLE001 - 后台任务边界：任何异常都不能留 validating
        log.exception("后台校验异常 input=%s", input_id)
        try:
            await db.execute(
                "UPDATE dfc_file_input SET state = %s, last_error = %s, updated_at = %s"
                " WHERE id = %s AND ds_id = %s AND state = %s",
                (
                    STATE_FAILED,
                    Jsonb(
                        {
                            "code": "file_input.validation_failed",
                            "message": "文件内容校验没有完成，请重新上传后再试",
                        }
                    ),
                    now(),
                    input_id,
                    ds_id,
                    STATE_VALIDATING,
                ),
            )
        except Exception:  # pragma: no cover - 写失败状态也失败，只能留日志对账
            log.exception("后台校验失败状态未能写回 input=%s", input_id)


async def _validate_and_settle(
    db, *, user, ds_id: str, input_id: str, ip: str | None = None
) -> None:
    """有界解析内容：成功 → `ready`（先固化再 CAS），失败 → `failed` + 安全错误。"""
    try:
        row = await _require_input(db, ds_id, input_id)
    except ApiError:
        return
    if row["state"] != STATE_VALIDATING:
        return
    path = content_path(input_id)
    if not path.is_file():
        message = "内容尚未上传完成，请先上传文件内容"
        schema, error_message = None, message
    else:
        schema, error_message = await asyncio.to_thread(
            _validate_file,
            path,
            row["format"],
            row["compression"],
            row["parse_options"] or {},
            int(row["byte_size"] or 0),
        )
    if schema is None:
        message = error_message or "文件内容校验未通过"
        await db.execute(
            "UPDATE dfc_file_input SET state = %s, last_error = %s, updated_at = %s"
            " WHERE id = %s AND ds_id = %s AND state = %s",
            (
                STATE_FAILED,
                Jsonb({"code": "file_input.validation_failed", "message": message}),
                now(),
                input_id,
                ds_id,
                STATE_VALIDATING,
            ),
        )
        await audit_service.record_for(
            db,
            user,
            "确认文件输入",
            f"{row['filename']}（{input_id}）校验失败",
            result=audit_service.RESULT_ERROR,
            ip=ip,
        )
        return

    # 先固化只读，再提交清单：崩溃后能按 input_id / sha256 对账，不会把孤儿文件当就绪。
    # 审计 B10（`docs/impl/full-repository-audit-2026-12-06.md:205`）：固化失败不能只
    # warning 后照旧提交 ready——那样对外宣告的是「不可变回执」，实际文件仍可写。
    # 失败 → 退回 uploaded（同一回执可以重试 complete），带原因，并留审计失败记录。
    try:
        await asyncio.to_thread(_freeze, path)
    except OSError as exc:
        message = "文件内容的只读保护没生效（固化失败），请重新上传后再试"
        log.warning("固化只读失败 input=%s path=%s: %s", input_id, path, exc)
        await db.execute(
            "UPDATE dfc_file_input SET state = %s, last_error = %s, updated_at = %s"
            " WHERE id = %s AND ds_id = %s AND state = %s",
            (
                STATE_UPLOADED,
                Jsonb({"code": "file_input.validation_failed", "message": message}),
                now(),
                input_id,
                ds_id,
                STATE_VALIDATING,
            ),
        )
        await audit_service.record_for(
            db,
            user,
            "确认文件输入",
            f"{row['filename']}（{input_id}）固化只读失败",
            result=audit_service.RESULT_ERROR,
            ip=ip,
        )
        return
    manifest_hash = _manifest_hash(schema, input_id, row["sha256"])
    affected = await db.execute(
        "UPDATE dfc_file_input SET state = %s, schema_json = %s, parser_version = %s,"
        " manifest_hash = %s, last_error = NULL, updated_at = %s"
        " WHERE id = %s AND ds_id = %s AND state = %s AND sha256 = %s",
        (
            STATE_READY,
            Jsonb(schema),
            PARSER_VERSION,
            manifest_hash,
            now(),
            input_id,
            ds_id,
            STATE_VALIDATING,
            row["sha256"],
        ),
    )
    if not affected:
        # 校验期间行被别人改过（删除/重新上传）：不覆盖，留给对账。
        log.warning("后台校验结果未能提交（状态已变化） input=%s", input_id)
        return
    await audit_service.record_for(
        db, user, "确认文件输入", f"{row['filename']}（{input_id}）", ip=ip
    )


async def _purge_in_background(
    db, *, user, ds_id: str, input_id: str, ip: str | None = None
) -> None:
    """核销磁盘副本后把 `deleting` 收尾成 `deleted`；失败保留 `deleting` 以便重试。"""
    try:
        row = await _require_input(db, ds_id, input_id)
    except ApiError:
        return
    if row["state"] not in (STATE_DELETING, STATE_DELETED):
        return
    if row["state"] == STATE_DELETING:
        try:
            await asyncio.to_thread(purge_files, input_id)
        except Exception:  # pragma: no cover - 文件系统异常
            log.exception("文件输入副本删除失败，保留 deleting 待重试 input=%s", input_id)
            return
    affected = await db.execute(
        "UPDATE dfc_file_input SET state = %s, deleted_at = %s, updated_at = %s"
        " WHERE id = %s AND ds_id = %s AND state = %s",
        (STATE_DELETED, now(), now(), input_id, ds_id, STATE_DELETING),
    )
    if affected:
        await audit_service.record_for(
            db,
            user,
            "完成删除文件输入",
            f"{row['filename']}（{input_id}）",
            ip=ip,
        )


# --------------------------------------------------------------------------- #
# 同步有界校验
# --------------------------------------------------------------------------- #
def _manifest_hash(schema: dict[str, Any], input_id: str, sha256: str) -> str:
    payload = json.dumps(
        {"input_id": input_id, "sha256": sha256, "schema": schema, "parser": PARSER_VERSION},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _open_binary(path: Path, compression: str):
    if compression == "gzip":
        return gzip.open(path, "rb")
    return path.open("rb")


class _BudgetStream(io.RawIOBase):
    """按「解压后实际字节」计量、超限即拒的原始流（审计 B19）。

    `MAX_VALIDATE_BYTES` 是解析成本的限额，压缩前的字节数完全不能代表它（一个
    1 MiB 的 gzip 能解出上百 MiB），所以预算必须在解压这一侧累计。
    """

    def __init__(self, raw, limit: int) -> None:
        self._raw = raw
        self._limit = limit
        self.seen = 0

    def readable(self) -> bool:  # pragma: no cover - 框架探针
        return True

    def readinto(self, buffer) -> int:
        remaining = self._limit - self.seen
        if remaining <= 0:
            raise _ValidationError(
                f"文件解压后超过校验上限（{MAX_VALIDATE_BYTES // (1024 * 1024)} MiB），"
                "请拆分后重新上传"
            )
        chunk = self._raw.read(min(len(buffer), remaining))
        if not chunk:
            return 0
        buffer[: len(chunk)] = chunk
        self.seen += len(chunk)
        if self.seen >= self._limit:
            raise _ValidationError(
                f"文件解压后超过校验上限（{MAX_VALIDATE_BYTES // (1024 * 1024)} MiB），"
                "请拆分后重新上传"
            )
        return len(chunk)

    def close(self) -> None:
        try:
            self._raw.close()
        finally:
            super().close()


def _sync_reject_reason(
    path: Path,
    fmt_name: str,
    compression: str,
    parse_options: dict[str, Any],
    byte_size: int,
) -> str | None:
    """请求内能判定的内容校验：只有「内容确实不符合声明格式 / 校验规则」才返回原因。

    返回 `None` 有两种意思：内容已合格，或者本请求判不了（超出同步校验上限、校验入口
    关闭、格式不支持）——后者交给后台校验，保持 202 + `failed` 的既有语义。
    """
    if not path.is_file() or MAX_VALIDATE_BYTES <= 0:
        return None
    if byte_size > MAX_VALIDATE_BYTES and fmt_name not in GZIP_FORMATS:
        return None
    if fmt_name not in FORMATS:
        return None
    schema, message = _validate_file(
        path, fmt_name, compression, parse_options, byte_size
    )
    if schema is not None:
        return None
    # 客户文案要「为什么 + 怎么办」：解析器的位置说明只说为什么，补上该怎么处理。
    reason = message or "表头或首行与声明的格式不一致"
    return f"文件内容不符合声明的格式或校验规则：{reason}。请检查文件后重新上传"


def _validate_file(
    path: Path,
    fmt_name: str,
    compression: str,
    parse_options: dict[str, Any],
    byte_size: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """返回 `(schema, None)` 或 `(None, 安全中文错误)`；有界、流式。"""
    if not path.is_file():
        return (None, "内容文件不存在，请重新上传")
    if MAX_VALIDATE_BYTES <= 0:
        return (None, "内容校验入口已关闭（未配置校验限额）")
    if byte_size > MAX_VALIDATE_BYTES and fmt_name not in GZIP_FORMATS:
        return (
            None,
            f"文件超过同步校验上限（{MAX_VALIDATE_BYTES // (1024 * 1024)} MiB），请拆分后重新上传",
        )
    try:
        if fmt_name == "csv":
            return (_validate_csv(path, compression, parse_options), None)
        if fmt_name == "jsonl":
            return (_validate_jsonl(path, compression, parse_options), None)
        if fmt_name == "xlsx":
            return (_validate_xlsx(path, parse_options), None)
        if fmt_name == "parquet":
            return (_validate_parquet(path), None)
    except _ValidationError as exc:
        return (None, str(exc))
    except Exception as exc:  # 解析库抛错时只回安全文案
        log.warning("文件解析失败 input=%s: %s", path.parent.name, type(exc).__name__)
        return (None, "文件内容无法按声明的格式解析，请检查文件是否完整或改选正确格式")
    return (None, "暂不支持该格式的校验")


class _ValidationError(Exception):
    """内部校验失败（消息本身就是安全中文）。"""


_TYPE_SAMPLES = {
    "integer": re.compile(r"^[+-]?\d+$"),
    "number": re.compile(r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$"),
    "boolean": re.compile(r"^(true|false)$", re.IGNORECASE),
    "date": re.compile(r"^\d{4}-\d{2}-\d{2}$"),
    "datetime": re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?.*$"),
}

_TYPE_ORDER = ("boolean", "integer", "number", "date", "datetime", "string")


def _infer_type(values: list[str]) -> str:
    candidate = "boolean"
    seen = [value for value in values if value not in ("", None)]
    if not seen:
        return "string"
    for kind in _TYPE_ORDER[:-1]:
        pattern = _TYPE_SAMPLES[kind]
        if all(pattern.match(value) for value in seen):
            candidate = kind
            break
    else:
        return "string"
    if candidate == "integer" and any(_TYPE_SAMPLES["datetime"].match(v) for v in seen):
        return "string"
    return candidate


def _validate_csv(path: Path, compression: str, options: dict[str, Any]) -> dict[str, Any]:
    encoding = str(options.get("encoding") or "utf-8")
    delimiter = str(options.get("delimiter") or ",")
    quotechar = str(options.get("quotechar") or '"')
    has_header = bool(options.get("has_header", True))
    if len(delimiter) != 1 or len(quotechar) != 1:
        raise _ValidationError("分隔符与引号必须是单个字符")

    with _open_binary(path, compression) as raw:
        budget = _BudgetStream(raw, MAX_VALIDATE_BYTES)
        text = io.TextIOWrapper(io.BufferedReader(budget), encoding=encoding, newline="")
        reader = csv.reader(text, delimiter=delimiter, quotechar=quotechar)
        names: list[str] = []
        samples: dict[str, list[str]] = {}
        rows = 0
        try:
            for index, record in enumerate(reader, start=1):
                if index == 1 and has_header:
                    names = [item.strip() for item in record]
                    if not names or any(not name for name in names):
                        raise _ValidationError("表头存在空列名")
                    if len(names) > MAX_COLUMNS:
                        raise _ValidationError(f"列数超过上限（{MAX_COLUMNS}）")
                    samples = {name: [] for name in names}
                    continue
                if not record or all(not item.strip() for item in record):
                    continue
                if not names:
                    names = [f"col_{position}" for position in range(1, len(record) + 1)]
                    if len(names) > MAX_COLUMNS:
                        raise _ValidationError(f"列数超过上限（{MAX_COLUMNS}）")
                    samples = {name: [] for name in names}
                if len(record) != len(names):
                    raise _ValidationError(
                        f"第 {index} 行有 {len(record)} 列，与表头 {len(names)} 列不一致"
                    )
                rows += 1
                if rows <= 200:
                    for name, value in zip(names, record):
                        samples[name].append(value.strip())
                if rows >= _ROW_LIMIT:
                    break
        except UnicodeDecodeError:
            raise _ValidationError(f"文件不是合法的 {encoding} 文本") from None
    if not names:
        raise _ValidationError("文件没有可用内容")
    return _schema_payload(names, samples, rows, sampled=rows >= _ROW_LIMIT, fmt_name="csv")


def _validate_jsonl(
    path: Path, compression: str, options: dict[str, Any]
) -> dict[str, Any]:
    encoding = str(options.get("encoding") or "utf-8")
    names: list[str] = []
    samples: dict[str, list[str]] = {}
    rows = 0
    sampled = False
    with _open_binary(path, compression) as raw:
        # 审计 B19：预算按解压后的实际字节算（原先拿压缩后的 byte_size 判，压缩包能
        # 绕过限额）；切到最后一个完整行，避免把半行当成坏 JSON 拒掉。
        data = raw.read(MAX_VALIDATE_BYTES + 1)
        if len(data) > MAX_VALIDATE_BYTES:
            data = data[:MAX_VALIDATE_BYTES]
            cut = data.rfind(b"\n")
            data = data[: cut + 1] if cut >= 0 else data
            sampled = True
        text = io.TextIOWrapper(io.BytesIO(data), encoding=encoding, newline="")
        try:
            for index, line in enumerate(text, start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    item = json.loads(stripped)
                except json.JSONDecodeError:
                    raise _ValidationError(f"第 {index} 行不是合法的 JSON") from None
                if not isinstance(item, dict):
                    raise _ValidationError(f"第 {index} 行不是 JSON 对象")
                for key in item:
                    if key not in samples:
                        if len(names) >= MAX_COLUMNS:
                            raise _ValidationError(f"列数超过上限（{MAX_COLUMNS}）")
                        names.append(str(key))
                        samples[str(key)] = []
                rows += 1
                if rows <= 200:
                    for name in names:
                        value = item.get(name)
                        samples[name].append("" if value is None else str(value))
                if rows >= _ROW_LIMIT:
                    sampled = True
                    break
        except UnicodeDecodeError:
            raise _ValidationError(f"文件不是合法的 {encoding} 文本") from None
    if not names:
        raise _ValidationError("文件里没有任何 JSON 对象")
    return _schema_payload(names, samples, rows, sampled=sampled, fmt_name="jsonl")


def _validate_xlsx(path: Path, options: dict[str, Any]) -> dict[str, Any]:
    import openpyxl

    sheet_index = int(options.get("sheet_index") or 0)
    has_header = bool(options.get("has_header", True))
    workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        sheets = workbook.worksheets
        if not sheets:
            raise _ValidationError("工作簿里没有工作表")
        if sheet_index < 0 or sheet_index >= len(sheets):
            raise _ValidationError("工作表序号超出范围")
        sheet = sheets[sheet_index]
        names: list[str] = []
        samples: dict[str, list[str]] = {}
        rows = 0
        for index, record in enumerate(sheet.iter_rows(values_only=True), start=1):
            values = ["" if item is None else str(item).strip() for item in record]
            if not values or all(not item for item in values):
                continue
            if index == 1 and has_header:
                names = values
                if any(not name for name in names):
                    raise _ValidationError("表头存在空列名")
                if len(names) > MAX_COLUMNS:
                    raise _ValidationError(f"列数超过上限（{MAX_COLUMNS}）")
                samples = {name: [] for name in names}
                continue
            if not names:
                names = [f"col_{position}" for position in range(1, len(values) + 1)]
                samples = {name: [] for name in names}
            rows += 1
            if rows <= 200:
                for position, name in enumerate(names):
                    samples[name].append(values[position] if position < len(values) else "")
            if rows >= _ROW_LIMIT:
                break
    finally:
        workbook.close()
    if not names:
        raise _ValidationError("工作表里没有可用内容")
    return _schema_payload(
        names, samples, rows, sampled=rows >= _ROW_LIMIT, fmt_name="xlsx"
    )


def _validate_parquet(path: Path) -> dict[str, Any]:
    import pyarrow.parquet as pq

    handle = pq.ParquetFile(path)
    try:
        arrow_schema = handle.schema_arrow
        if arrow_schema is None or arrow_schema.names is None or not arrow_schema.names:
            raise _ValidationError("Parquet 文件没有可用列")
        if len(arrow_schema.names) > MAX_COLUMNS:
            raise _ValidationError(f"列数超过上限（{MAX_COLUMNS}）")
        row_count = int(handle.metadata.num_rows)
        columns = [
            {
                "name": str(field.name),
                "type": _arrow_type_name(field.type),
                "nullable": bool(field.nullable),
                "comment": "",
            }
            for field in arrow_schema
        ]
    finally:
        handle.close()
    return {
        "columns": columns,
        "row_count": row_count,
        "sampled": False,
        "format": "parquet",
        "compression": "none",
    }


def _arrow_type_name(arrow_type: Any) -> str:
    text = str(arrow_type)
    aliases = {
        "int64": "bigint",
        "int32": "integer",
        "int16": "smallint",
        "int8": "tinyint",
        "double": "double",
        "float": "real",
        "bool": "boolean",
        "string": "string",
        "large_string": "string",
        "date32[day]": "date",
        "timestamp[us]": "timestamp",
    }
    return aliases.get(text, text)


def _schema_payload(
    names: list[str],
    samples: dict[str, list[str]],
    rows: int,
    *,
    sampled: bool,
    fmt_name: str,
) -> dict[str, Any]:
    return {
        "columns": [
            {
                "name": name,
                "type": _infer_type(samples.get(name, [])),
                "nullable": True,
                "comment": "",
            }
            for name in names
        ],
        "row_count": rows,
        "sampled": sampled,
        "format": fmt_name,
    }