"""独立资源目录 + 人工字典（接口契约 §9.10）。

职责边界
--------
- **本模块不 import tornado**：授权判定沿用 `dfc.services.workspace.scope`（空间成员）
  与 `perm`（动作权限，由处理类的 `required_perms` 声明），HTTP 细节留在
  `dfc/web/handlers/ext/resources.py`。
- **类型/唯一键/分页/导入导出/发布全在这里**：契约 §9.10.1 的 codec 口径（允许的
  八种类型、`default.present` 才补默认值、PATCH 缺字段保持原值、`unique_key` 有序
  且键列禁 NULL）是这一层的唯一实现，处理类只做参数收集。

三条容易踩的硬约定（都有对应注释）
----------------------------------
1. **`TIMESTAMPTZ` 列驱动返回 `datetime`**：任何要进响应体的时间都必须先过
   `timeutil.fmt`，否则 `json.dumps` 抛 `TypeError` → 500（`_ts_text`）。
2. **keyset 分页不是 offset**：游标含 resource/draft_revision/last_row_id，**服务端
   HMAC 签名**；草稿变了旧游标一律 409 `dictionary.snapshot_stale`，绝不跨版本拼接。
3. **`resource_draft_row` 的 `row_id` 是 TEXT 主键**，由服务端生成（`ids.new_id("row")`），
   不是数据库 identity；无唯一键时它只是编辑身份，不冒充业务唯一性。
"""

from __future__ import annotations

import base64
import binascii
import datetime as dt
import decimal
import hashlib
import hmac
import json
import math
import re
from typing import Any, Iterable, Mapping, Sequence

from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import ids, jsonx, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.runtime.resources import codec
from dfc.runtime.resources import store as resource_store
from dfc.services import asset_category
from dfc.services import setting as setting_service
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.resource import receipts as receipts_service
from dfc.services.resource import sources as sources_service
from dfc.services.resource import tabular
from dfc.services.workspace import reference as reference_service
from dfc.services.workspace import scope

# --------------------------------------------------------------------------- #
# 限额与常量
# --------------------------------------------------------------------------- #
#: 资源名/备注长度与 §9.9.2 目录口径保持一致（同一套前端组件）。
MAX_NAME_LENGTH = 128
MAX_REMARK_LENGTH = 500

#: `fields` 数量上限：字典是「人工维护的小表」，不是数据仓库。上限只用于
#: 拦住明显的误用（把整张宽表塞进 schema），不影响正常表。
MAX_FIELDS = 200

#: 文本字段单值上限：jsonb 单值超过这个量级已不适合做人工字典。
MAX_TEXT_LENGTH = 65536

#: 契约 §9.10.1 允许的八种 codec 类型。**禁 pickle / 表达式 / 任意 Python 对象**。
ALLOWED_TYPES = (
    "string",
    "int64",
    "decimal",
    "bool",
    "date",
    "datetime",
    "timestamptz",
    "binary",
)

#: JS 安全整数上界：`int64` 超出它必须用十进制字符串传（契约 §9.10.1）。
JSON_SAFE_INT = 2**53 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

#: 行分页：默认 50、上限 200（契约 §9.10.1「limit 默认 50、夹 200」）。
ROWS_DEFAULT_LIMIT = 50
ROWS_MAX_LIMIT = 200

#: 单批新增行数上限（契约 §9.10.2 POST rows：「1..200 行」）。
ROWS_MAX_BATCH = 200

#: 导入上限：≤10000 行且请求体 ≤8MiB（契约 §9.10.2 import）。
IMPORT_MAX_ROWS = 10000
IMPORT_MAX_BYTES = 8 * 1024 * 1024

#: **文件**导入入口的单文件字节上限（契约 §9.10.2：单个 CSV/XLSX ≤64 MiB = 67108864）。
#:
#: 与 :data:`IMPORT_MAX_BYTES` 分开是因为两者的对象不同：8 MiB 约束的是 JSON 请求体
#: （`rows` 数组），64 MiB 约束的是上传的文件字节。HTTP 层的闸门对应
#: `dfc/web/body_limit.py` 的 `DICTIONARY_MULTIPART_LIMIT`（完整 multipart 72 MiB）。
FILE_IMPORT_MAX_BYTES = 64 * 1024 * 1024

#: 校验报告里错误条数上限（契约 §9.10.2 validate：「错误列表 ≤200，不回显值」）。
MAX_VALIDATION_ERRORS = 200

#: 校验错误 `rule` 的闭集（D-149）。`data.errors` 里只允许这些短码：客户话术留在
#: `code`/`message`，自由文本（字段名、单元格值、异常消息）一律不许漏进结构化载荷。
VALIDATION_RULES: tuple[str, ...] = (
    # 结构级（schema / unique_key）：此时往往还没有合法 field_id
    "schema_missing",
    "schema_invalid",
    "too_many_fields",
    "codec_version_invalid",
    "field_invalid",
    "field_id_invalid",
    "duplicate_field_id",
    "field_name_invalid",
    "field_name_too_long",
    "duplicate_field_name",
    "unknown_type",
    "invalid_nullable",
    "precision_invalid",
    "scale_invalid",
    "precision_out_of_range",
    "scale_out_of_range",
    "desc_invalid",
    "desc_too_long",
    "invalid_default",
    "default_missing_value",
    "unique_key_missing",
    "unique_key_invalid",
    "unique_key_empty",
    "unique_key_unknown_field",
    "unique_key_duplicate_field",
    "unique_key_required",
    # 行 / 单元格级
    "cells_invalid",
    "unknown_field",
    "missing_field",
    "key_null",
    "null_not_allowed",
    "not_finite",
    "type_mismatch",
    "value_too_long",
    "int64_out_of_range",
    "decimal_float",
    "decimal_scale_exceeded",
    "decimal_precision_exceeded",
    "invalid_date",
    "invalid_datetime",
    "invalid_timestamptz",
    "missing_offset",
    "invalid_base64",
    "type_changed",
    "duplicate_key",
    "row_invalid",
    "cell_invalid",
    # 文件导入
    "format_invalid",
    "column_mapping_required",
    # 上传建字典（契约 §9.10.2 上传建字典合同）
    "header_empty",
    "header_duplicate",
    "header_too_long",
    "row_width_mismatch",
    "no_data_rows",
    "no_valid_key",
    "cell_type_unsupported",
    # 兜底（见 `_verr`）
    "invalid",
)

_VALIDATION_RULE_SET = frozenset(VALIDATION_RULES)

#: 未知规则兜底值：宁可丢掉分类细节，也不让调用方随手写的字符串进 `data`。
_UNKNOWN_RULE = "invalid"


def _verr(
    rule: str,
    *,
    row_id: Any = None,
    row_index: Any = None,
    field_id: Any = None,
) -> dict[str, Any]:
    """一条结构化校验错误（D-149）。

    `data.errors` 的白名单只有 `row_id` / `row_index` / `field_id` / `rule`（契约
    §9.10.1 与 §4 错误码白名单）：**拿不到的键直接省略**，不拿 `None` 或空串凑数——
    前端按「有没有这个键」判断能不能高亮单元格（`row_index` + `field_id` 能同时给就
    同时给）。`rule` 只接受 `VALIDATION_RULES` 里的短码，客户可见的句子仍在 `message`。
    """
    item: dict[str, Any] = {}
    if row_id is not None:
        item["row_id"] = str(row_id)
    if row_index is not None:
        item["row_index"] = int(row_index)
    if field_id is not None:
        item["field_id"] = str(field_id)
    item["rule"] = rule if rule in _VALIDATION_RULE_SET else _UNKNOWN_RULE
    return item

#: 游标长度上限：超过就是伪造/串用，直接 `dictionary.cursor_invalid`。
MAX_CURSOR_LENGTH = 1024

#: 未配置 `DFC_SECRET_KEY`（本地测试/首发单机）时游标签名用的固定盐。
#: 取值必须是常量而不是随机——否则同一草稿的两页游标互不认，分页随机 400。
_CURSOR_FALLBACK_KEY_ID = "dfc-cursor-dev"
_CURSOR_FALLBACK_SECRET = hashlib.sha256(b"dfc.dictionary.cursor.v1").digest()

#: 只允许 `manual`（契约 §9.10.2：「下述行编辑路由只接受 `manual`」）。
MANUAL_SOURCE_KIND = "manual"

#: PUT /resources/{rid} 明确不接受的字段（契约 §9.10.2）：一旦出现就 400 `common.bad_param`。
#: `schema`/`unique_key` 不在其中——它们按来源分流：人工字典必须走草稿接口（有草稿
#: revision 的 CAS），文件/查询型按 `source_revision` 递增。`source` 是受控入口，
#: `source_ds_id`/`source_ref`/`source_sql` 这些散列字段永远不接受外部直接写。
FORBIDDEN_UPDATE_KEYS = (
    "payload",
    "columns",
    "current_version_id",
    "workspace_id",
    "source_kind",
    "source_ds_id",
    "source_ref",
    "source_sql",
    "refresh_cron",
    "source_revision",
    "revision",
)

#: 表名（迁移 0021 已建，本模块只读写、不建表）。
TABLE = "dfc_resource"
DRAFT_TABLE = "dfc_resource_draft"
ROW_TABLE = "dfc_resource_draft_row"
VERSION_TABLE = "dfc_resource_version"

#: pin 的机器值 → 客户能读懂的中文（`pin_kind` 是库里的枚举，不往页面上抛）。
PIN_KIND_LABELS = {
    "build": "构建",
    "release": "发布",
    "execution": "执行",
    "backup": "备份",
    "file": "文件",
    "restore": "恢复",
    "draft": "草稿",
}

#: `dfc_resource_version` 的账目字段。0046 起发布时冻结 `unique_key`/`codec_version`/
#: `schema_digest`/`note`；0046 之前写入的旧版本这四列是 NULL，读路径必须显式标注
#: 「未冻结」（`unique_key_source: "legacy"`），绝不能拿当前草稿的值冒充该版本的键。
_VERSION_COLUMNS = (
    "id, resource_id, version_no, sha256, size_bytes, row_count, columns, created_at,"
    " unique_key, codec_version, schema_digest, note"
)

_HEAD_COLUMNS = (
    "id, name, remark, source_kind, source_ds_id, source_ref, source_sql, refresh_cron,"
    " current_version_id, last_checked_at, created_by, created_at, workspace_id,"
    " category_id, revision, source_revision, refresh_schedule"
)

FIELD_ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
INT_TEXT_RE = re.compile(r"^-?\d{1,20}$")
DECIMAL_RE = re.compile(r"^-?\d{1,38}(\.\d{1,18})?$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?$")
TIMESTAMPTZ_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"
)


# --------------------------------------------------------------------------- #
# 通用小工具
# --------------------------------------------------------------------------- #
def _ts_text(value: Any) -> str:
    """`TIMESTAMPTZ`/`TEXT` 时间列 → 响应体里的字符串。

    驱动把 `TIMESTAMPTZ` 读成 `datetime`，直接塞进响应体会让 `json.dumps` 抛
    `TypeError`（`/workspaces` 上已经踩过一次 500）。所以**所有**要出响应体的
    时间列都必须过这里。
    """
    if isinstance(value, dt.datetime):
        return timeutil.fmt(value)
    return str(value or "")


def _parse_expected(body: Mapping[str, Any]) -> int:
    """`expected_draft_revision`（契约 §9.9.1：缺失/非法 400，过期 409）。"""
    raw = (body or {}).get("expected_draft_revision")
    if raw is None:
        raise bad_param(
            "expected_draft_revision",
            "缺少草稿版本号，请填资源详情里当前草稿的版本号（整数）",
        )
    return _positive_int(raw, "expected_draft_revision")


def _positive_int(raw: Any, name: str) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise bad_param(name, "必须是正整数")
    if raw <= 0:
        raise bad_param(name, "必须是正整数")
    return int(raw)


def _limit_arg(raw: Any, *, default: int = ROWS_DEFAULT_LIMIT) -> int:
    """`limit`：缺省 50，非整数 400，超过 200 夹到 200（契约 §9.10.1）。"""
    if raw is None or raw == "":
        return default
    if isinstance(raw, bool):
        raise bad_param("limit", "必须是整数")
    try:
        number = int(raw, 10) if isinstance(raw, str) else int(raw)
    except (TypeError, ValueError):
        raise bad_param("limit", "必须是整数") from None
    if number <= 0:
        raise bad_param("limit", "必须大于 0")
    return min(number, ROWS_MAX_LIMIT)


def _text(value: Any, *, field: str, max_length: int, required: bool = True) -> str:
    """名称/备注口径：去首尾空白后判空与长度（与 §9.9.2 目录一致）。"""
    if value is None:
        if required:
            raise bad_param(field, "不能为空")
        return ""
    if not isinstance(value, str):
        raise bad_param(field, "必须是字符串")
    text = value.strip()
    if required and not text:
        raise bad_param(field, "不能为空")
    if len(text) > max_length:
        raise bad_param(field, f"长度不能超过 {max_length} 个字符")
    return text


# --------------------------------------------------------------------------- #
# 数据库访问（同时支持 `Database` 与事务里的 psycopg conn）
# --------------------------------------------------------------------------- #
async def _db_rows(db: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(db, "fetch_all"):
        return list(await db.fetch_all(sql, params))
    return await _cur_rows(db, sql, params)


async def _db_one(db: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(db, "fetch_one"):
        return await db.fetch_one(sql, params)
    return await _cur_one(db, sql, params)


async def _db_value(db: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    if hasattr(db, "fetch_value"):
        return await db.fetch_value(sql, params)
    return await _cur_value(db, sql, params)


async def _cur_rows(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cursor = await conn.execute(sql, params)
    return list(await cursor.fetchall())


async def _cur_one(conn: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    cursor = await conn.execute(sql, params)
    return await cursor.fetchone()


async def _cur_value(conn: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    found = await _cur_one(conn, sql, params)
    if found is None:
        return None
    return next(iter(found.values()))


async def _cur_executemany(conn: Any, sql: str, seq: Sequence[Sequence[Any]]) -> int:
    cursor = conn.cursor()
    await cursor.executemany(sql, list(seq))
    return int(cursor.rowcount or 0)


# --------------------------------------------------------------------------- #
# codec：值级校验与规范化（契约 §9.10.1）
# --------------------------------------------------------------------------- #
def _type_error(rule: str, field: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    """值级错误条目：只给 `field_id`（D-149 白名单），不再回显字段显示名。

    `row_id`/`row_index` 原样带过去；白名单之外的键一律丢弃，不给上游顺手塞进来的
    东西留通道。
    """
    return _verr(
        rule,
        row_id=extra.get("row_id"),
        row_index=extra.get("row_index"),
        field_id=extra.get("field_id", field.get("field_id")),
    )


def _encode_value(field: Mapping[str, Any], value: Any) -> tuple[bool, Any, str]:
    """按字段类型规范化一个值 → `(ok, canonical, rule)`。

    `canonical` 是落库值：`int64` 超出 JS 安全整数范围时转十进制字符串；
    `decimal` 永远走字符串（**绝不**用 JSON float 近似）；`timestamptz` 归一化到 UTC。
    """
    ftype = str(field.get("type") or "")
    if value is None:
        if field.get("nullable"):
            return True, None, ""
        return False, None, "null_not_allowed"
    if isinstance(value, float) and not math.isfinite(value):
        # NaN / ±Infinity：jsonb 也存不进去，必须在这里挡掉。
        return False, None, "not_finite"
    if isinstance(value, bool):
        if ftype != "bool":
            return False, None, "type_mismatch"
        return True, value, ""
    if ftype == "bool":
        return False, None, "type_mismatch"
    if ftype == "string":
        if not isinstance(value, str):
            return False, None, "type_mismatch"
        if len(value) > MAX_TEXT_LENGTH:
            return False, None, "value_too_long"
        # 不做 trim、不把空串转 NULL（契约：no implicit trim / no empty-string→NULL）。
        return True, value, ""
    if ftype == "int64":
        if isinstance(value, int):
            number = int(value)
        elif isinstance(value, str):
            if not INT_TEXT_RE.match(value):
                return False, None, "type_mismatch"
            number = int(value, 10)
        else:
            return False, None, "type_mismatch"
        if not (INT64_MIN <= number <= INT64_MAX):
            return False, None, "int64_out_of_range"
        return True, (number if abs(number) <= JSON_SAFE_INT else str(number)), ""
    if ftype == "decimal":
        if isinstance(value, bool):
            return False, None, "type_mismatch"
        if isinstance(value, int):
            text = str(value)
        elif isinstance(value, str):
            if not DECIMAL_RE.match(value):
                return False, None, "type_mismatch"
            text = value
        elif isinstance(value, float):
            # 显式拒绝：JSON float 已经被 IEEE754 近似，不能当作 decimal。
            return False, None, "decimal_float"
        else:
            return False, None, "type_mismatch"
        number = decimal.Decimal(text)
        scale = field.get("scale")
        precision = field.get("precision")
        if isinstance(scale, int) and -number.as_tuple().exponent > scale:
            return False, None, "decimal_scale_exceeded"
        if isinstance(precision, int) and len(number.as_tuple().digits) > precision:
            return False, None, "decimal_precision_exceeded"
        # 统一成不带指数的规范文本（Decimal('1E+3') → '1000'）。
        return True, format(number, "f"), ""
    if ftype == "date":
        if not isinstance(value, str) or not DATE_RE.match(value):
            return False, None, "type_mismatch"
        try:
            dt.date.fromisoformat(value)
        except ValueError:
            return False, None, "invalid_date"
        return True, value, ""
    if ftype == "datetime":
        if not isinstance(value, str) or not DATETIME_RE.match(value):
            return False, None, "type_mismatch"
        try:
            dt.datetime.fromisoformat(value)
        except ValueError:
            return False, None, "invalid_datetime"
        return True, value, ""
    if ftype == "timestamptz":
        if not isinstance(value, str) or not TIMESTAMPTZ_RE.match(value):
            return False, None, "type_mismatch"
        try:
            parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return False, None, "invalid_timestamptz"
        if parsed.tzinfo is None:
            # 无偏移就不是 timestamptz：契约要求「显式偏移归一化到 UTC」。
            return False, None, "missing_offset"
        text = parsed.astimezone(dt.timezone.utc).isoformat()
        return True, text.replace("+00:00", "Z"), ""
    if ftype == "binary":
        if not isinstance(value, str):
            return False, None, "type_mismatch"
        try:
            raw = base64.b64decode(value, validate=True)
        except (binascii.Error, ValueError):
            return False, None, "invalid_base64"
        return True, base64.b64encode(raw).decode("ascii"), ""
    return False, None, "unknown_type"


def _canonical_roundtrip(value: Any, canonical: Any) -> bool:
    """落库值是否与提交值完全一致（用于「改类型不得静默转换」）。"""
    return jsonx.canonical_bytes(value) == jsonx.canonical_bytes(canonical)


def _normalize_default(raw: Any, field: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    """`default:{present,value?}` → 规范化后的 default；返回 `(default, rule)`。"""
    if raw is None:
        return {"present": False}, ""
    if not isinstance(raw, dict):
        return {"present": False}, "invalid_default"
    present = raw.get("present", False)
    if not isinstance(present, bool):
        return {"present": False}, "invalid_default"
    if not present:
        return {"present": False}, ""
    if "value" not in raw:
        return {"present": False}, "default_missing_value"
    ok, canonical, rule = _encode_value(field, raw.get("value"))
    if not ok:
        return {"present": False}, rule or "invalid_default"
    return {"present": True, "value": canonical}, ""


def normalize_schema(raw: Any) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """规范化并校验 `schema` → `(schema, errors)`。

    结构级错误还没到行，所以 `row_id`/`row_index` 省略；`field_id` 只在**已经校验出
    一个合法 field_id** 时才给（拿不到就省略，绝不用 `fields[3]` 这类位置串凑数），
    `rule` 是闭集短码——契约要求「不回显客户值」，短码足够定位（D-149）。
    """
    errors: list[dict[str, Any]] = []

    def bad(rule: str, field_id: str | None = None) -> None:
        errors.append(_verr(rule, field_id=field_id))

    if raw is None:
        bad("schema_missing")
        return None, errors
    if not isinstance(raw, dict):
        bad("schema_invalid")
        return None, errors
    fields_raw = raw.get("fields")
    if not isinstance(fields_raw, list):
        bad("schema_missing")
        return None, errors
    if len(fields_raw) > MAX_FIELDS:
        bad("too_many_fields")
        return None, errors

    codec_version = raw.get("codec_version", codec.FORMAT_VERSION)
    if isinstance(codec_version, bool) or not isinstance(codec_version, int):
        bad("codec_version_invalid")
        return None, errors

    fields: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_names: set[str] = set()
    for position, item in enumerate(fields_raw):
        if not isinstance(item, dict):
            bad("field_invalid")
            continue
        field_id = item.get("field_id")
        if not isinstance(field_id, str) or not FIELD_ID_RE.match(field_id):
            bad("field_id_invalid")
            continue
        if field_id in seen_ids:
            bad("duplicate_field_id", field_id)
            continue
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            bad("field_name_invalid", field_id)
            continue
        name = name.strip()
        if len(name) > MAX_NAME_LENGTH:
            bad("field_name_too_long", field_id)
            continue
        if name in seen_names:
            bad("duplicate_field_name", field_id)
            continue
        ftype = item.get("type")
        if ftype not in ALLOWED_TYPES:
            bad("unknown_type", field_id)
            continue
        nullable = item.get("nullable", False)
        if not isinstance(nullable, bool):
            bad("invalid_nullable", field_id)
            continue
        field: dict[str, Any] = {
            "field_id": field_id,
            "name": name,
            "type": ftype,
            "nullable": nullable,
        }
        hint_invalid = False
        for hint in ("precision", "scale"):
            hint_value = item.get(hint)
            if hint_value is not None:
                if isinstance(hint_value, bool) or not isinstance(hint_value, int):
                    bad(f"{hint}_invalid", field_id)
                    hint_invalid = True
                    break
                field[hint] = hint_value
        # 原来靠「上一条错误条目的 field 等于本字段名且 rule 以 _invalid 结尾」判重，
        # 条目改成白名单结构后 field 不再带显示名，改用局部标志（D-149）。
        if hint_invalid:
            continue
        if "precision" in field and not (1 <= field["precision"] <= 38):
            bad("precision_out_of_range", field_id)
            continue
        if "scale" in field and not (0 <= field["scale"] <= 18):
            bad("scale_out_of_range", field_id)
            continue
        default, rule = _normalize_default(item.get("default"), field)
        if rule:
            bad(rule, field_id)
            continue
        field["default"] = default
        desc = item.get("desc")
        if desc is not None:
            if not isinstance(desc, str):
                bad("desc_invalid", field_id)
                continue
            if len(desc) > MAX_REMARK_LENGTH:
                bad("desc_too_long", field_id)
                continue
            field["desc"] = desc
        fields.append(field)
        seen_ids.add(field_id)
        seen_names.add(name)

    if errors:
        return None, errors
    return {"fields": fields, "codec_version": int(codec_version)}, errors


def normalize_unique_key(
    raw: Any,
    schema: Mapping[str, Any] | None,
    *,
    allow_empty: bool = True,
) -> tuple[list[str], list[dict[str, Any]]]:
    """规范化 `unique_key`（有序 `field_id` 数组）→ `(key, errors)`。"""
    errors: list[dict[str, Any]] = []

    def bad(rule: str, field_id: str | None = None) -> None:
        errors.append(_verr(rule, field_id=field_id))

    if raw is None:
        if allow_empty:
            return [], errors
        bad("unique_key_missing")
        return [], errors
    if not isinstance(raw, list):
        bad("unique_key_invalid")
        return [], errors
    if not raw:
        if allow_empty:
            return [], errors
        bad("unique_key_empty")
        return [], errors
    known = {str(item["field_id"]): str(item["name"]) for item in (schema or {}).get("fields", [])}
    key: list[str] = []
    for position, item in enumerate(raw):
        if not isinstance(item, str):
            bad("unique_key_invalid")
            continue
        if item not in known:
            bad("unique_key_unknown_field", item)
            continue
        if item in key:
            bad("unique_key_duplicate_field", item)
            continue
        key.append(item)
    return ([] if errors else key), errors


def validate_cells(
    schema: Mapping[str, Any],
    cells: Any,
    key_ids: Sequence[str],
    *,
    row_id: str | None = None,
    row_index: int | None = None,
    fill_defaults: bool = True,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """校验一行的 `cells`（以 `field_id` 为键）→ `(canonical_cells, errors)`。

    - 缺字段：**只有 `default.present=true` 才补默认值**；否则即使 `nullable=true`
      也报 `missing_field`（契约 §9.10.1）。
    - 显式 `null` 只在 `nullable=true` 时允许，且默认值不覆盖显式 null。
    - `fill_defaults=False` 用于 PATCH：缺字段保持原值（由调用方合并后再校验）。
    """
    errors: list[dict[str, Any]] = []
    if not isinstance(cells, dict):
        return {}, [_verr("cells_invalid", row_id=row_id, row_index=row_index)]
    fields = list(schema.get("fields") or [])
    by_id = {str(item["field_id"]): item for item in fields}
    out: dict[str, Any] = {}

    for provided in cells:
        if not isinstance(provided, str) or provided not in by_id:
            errors.append(
                _verr(
                    "unknown_field",
                    row_id=row_id,
                    row_index=row_index,
                    field_id=provided if isinstance(provided, str) else None,
                )
            )

    for field in fields:
        field_id = str(field["field_id"])
        if field_id in cells:
            ok, canonical, rule = _encode_value(field, cells[field_id])
            if not ok:
                errors.append(_type_error(rule, field, row_id=row_id, row_index=row_index))
                continue
            out[field_id] = canonical
            continue
        if fill_defaults and field.get("default", {}).get("present"):
            out[field_id] = field["default"].get("value")
            continue
        if fill_defaults:
            errors.append(
                _type_error("missing_field", field, row_id=row_id, row_index=row_index)
            )
            continue
        # PATCH：缺字段保持原值，由上层合并；这里不产出也不报错。

    if errors:
        return {}, errors

    for field_id in key_ids:
        field = by_id.get(str(field_id))
        if field is None:
            continue
        if out.get(field_id) is None:
            errors.append(
                _type_error("key_null", field, row_id=row_id, row_index=row_index)
            )
    return ({} if errors else out), errors


def key_hash(
    schema: Mapping[str, Any], key_ids: Sequence[str], cells: Mapping[str, Any]
) -> str | None:
    """唯一键摘要：按列顺序 + 类型 + 值做规范编码后 sha256。

    只存摘要（`unique_key_hash`），表里没有「原始键文本」列，所以哈希碰撞
    没法在库内复核——这一点写在交付报告的字段差异里。
    """
    if not key_ids:
        return None
    by_id = {str(item["field_id"]): item for item in (schema.get("fields") or [])}
    parts: list[str] = []
    for field_id in key_ids:
        field = by_id.get(str(field_id))
        if field is None:
            return None
        value = cells.get(field_id)
        parts.append(
            json.dumps(
                [str(field_id), str(field.get("type")), value],
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
        )
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def schema_digest(schema: Mapping[str, Any] | None, key_ids: Sequence[str]) -> str:
    """schema + unique_key 的规范摘要（用于 `schema_hash` 与内容指纹）。

    公式落在 `dfc.runtime.resources.store.schema_fingerprint`，手工发布与定时刷新共用
    同一份实现（两处各写一份会分叉，分叉后「同内容不产生新版本」的判定就失效了）。
    """
    return resource_store.schema_fingerprint(schema, key_ids)


def content_digest(
    schema: Mapping[str, Any] | None,
    key_ids: Sequence[str],
    rows: Iterable[tuple[str, Mapping[str, Any]]],
) -> str:
    """整表内容指纹（行序按 `row_id` 升序，与 keyset 分页同序）。"""
    payload = {
        "schema": schema or {"fields": [], "codec_version": codec.FORMAT_VERSION},
        "unique_key": list(key_ids),
        "rows": [[row_id, dict(cells)] for row_id, cells in sorted(rows, key=lambda item: item[0])],
    }
    return jsonx.canonical_digest(payload)


# --------------------------------------------------------------------------- #
# 游标签名（服务端签名，客户端不可伪造）
# --------------------------------------------------------------------------- #
def _cursor_secret() -> tuple[str, bytes]:
    keyring = config.load_keyring()
    if keyring is not None:
        return str(keyring.active_id), keyring.active
    return _CURSOR_FALLBACK_KEY_ID, _CURSOR_FALLBACK_SECRET


def _cursor_secrets() -> list[bytes]:
    keyring = config.load_keyring()
    if keyring is None:
        return [_CURSOR_FALLBACK_SECRET]
    secrets = [keyring.active]
    if keyring.old is not None:
        secrets.append(keyring.old)
    return secrets


def _sign(text: str) -> str:
    _, secret = _cursor_secret()
    return base64.urlsafe_b64encode(
        hmac.new(secret, text.encode("ascii"), hashlib.sha256).digest()
    ).decode("ascii").rstrip("=")


def encode_cursor(payload: Mapping[str, Any]) -> str:
    raw = base64.urlsafe_b64encode(jsonx.canonical_bytes(dict(payload))).decode("ascii")
    body = raw.rstrip("=")
    return f"{body}.{_sign(body)}"


def decode_cursor(token: Any) -> dict[str, Any]:
    """校验并解出游标；任何异常都统一 `dictionary.cursor_invalid`。"""
    if not isinstance(token, str) or not token.strip():
        raise ApiError("dictionary.cursor_invalid", "游标不能为空")
    text = token.strip()
    if len(text) > MAX_CURSOR_LENGTH or text.count(".") != 1:
        raise ApiError("dictionary.cursor_invalid", "游标格式不合法")
    body, signature = text.split(".", 1)
    matched = False
    for secret in _cursor_secrets():
        expected = base64.urlsafe_b64encode(
            hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest()
        ).decode("ascii").rstrip("=")
        if hmac.compare_digest(expected, signature):
            matched = True
            break
    if not matched:
        raise ApiError("dictionary.cursor_invalid", "游标签名不合法（可能被改写或来自其他环境）")
    try:
        padding = "=" * (-len(body) % 4)
        decoded = base64.urlsafe_b64decode(body + padding).decode("utf-8")
        payload = jsonx.loads_strict(decoded)
    except Exception:  # noqa: BLE001 - 任何解码失败都是同一类客户端错误
        raise ApiError("dictionary.cursor_invalid", "游标内容不合法") from None
    if not isinstance(payload, dict):
        raise ApiError("dictionary.cursor_invalid", "游标内容不合法")
    return payload


# --------------------------------------------------------------------------- #
# 读取：资源头 / 草稿 / 行
# --------------------------------------------------------------------------- #
async def _resource_row(db: Any, rid: str) -> dict[str, Any] | None:
    return await _db_one(
        db,
        f"SELECT {_HEAD_COLUMNS} FROM {TABLE} WHERE id = %s AND deleted_at IS NULL",
        (str(rid or ""),),
    )


async def _cur_resource_row(conn: Any, rid: str) -> dict[str, Any] | None:
    return await _cur_one(
        conn,
        f"SELECT {_HEAD_COLUMNS} FROM {TABLE} WHERE id = %s AND deleted_at IS NULL",
        (str(rid or ""),),
    )


async def _visible_resource(db: Any, user: Mapping[str, Any] | None, rid: str) -> dict[str, Any]:
    """读路径的资源反查：**不存在与无权都回 404**（不泄露存在性）。

    与 `scope.visible_workspace_row` 同一口径：403 本身就是一条存在性泄露。
    """
    found = await _resource_row(db, rid)
    if found is None:
        raise ApiError("resource.not_found", "资源不存在")
    if not scope.is_global((user or {}).get("role")):
        visible = await scope.member_workspace_ids(db, user)
        if not scope.filter_visible(visible, str(found["workspace_id"])):
            raise ApiError("resource.not_found", "资源不存在")
    return found


async def _writable_resource(
    db: Any, user: Mapping[str, Any] | None, rid: str
) -> dict[str, Any]:
    """写路径：先判存在（`resource.not_found`），再判空间成员 + 归档空间拒写。"""
    found = await _resource_row(db, rid)
    if found is None:
        raise ApiError("resource.not_found", "资源不存在")
    await scope.assert_member_of_asset(db, user, "resource", str(found["id"]), write=True)
    return found


def _ensure_manual(resource: Mapping[str, Any]) -> None:
    if str(resource.get("source_kind") or "") != MANUAL_SOURCE_KIND:
        raise ApiError(
            "resource.not_manual",
            f"该资源是{sources_service.kind_label(str(resource.get('source_kind') or ''))}，"
            "数据由来源刷新产生，不能编辑字典草稿",
        )


async def _draft_row(db: Any, rid: str, *, lock: bool = False) -> dict[str, Any] | None:
    sql = (
        "SELECT resource_id, schema_json, unique_key_json, draft_revision"
        f" FROM {DRAFT_TABLE} WHERE resource_id = %s"
    )
    if lock:
        sql += " FOR UPDATE"
    if lock:
        return await _cur_one(db, sql, (str(rid),))
    return await _db_one(db, sql, (str(rid),))


async def _cur_draft(conn: Any, rid: str, *, lock: bool = False) -> dict[str, Any]:
    """事务内取草稿（默认加行锁）；草稿行缺失视为「刚建未配置」（revision 1）。"""
    found = await _draft_row(conn, rid, lock=lock)
    if found is None:
        return {
            "resource_id": str(rid),
            "schema_json": None,
            "unique_key_json": None,
            "draft_revision": 1,
        }
    return found


async def _draft_state(db: Any, rid: str) -> tuple[dict[str, Any] | None, list[str], int]:
    """`(schema, unique_key, draft_revision)`；schema 为 `None` 表示还没配置。"""
    found = await _draft_row(db, rid)
    if found is None:
        return None, [], 1
    schema = found.get("schema_json")
    key = found.get("unique_key_json") or []
    return (
        schema if isinstance(schema, dict) else None,
        [str(item) for item in key if isinstance(item, str)],
        int(found.get("draft_revision") or 1),
    )


async def _row_count(db: Any, rid: str) -> int:
    return int(await _db_value(db, f"SELECT count(*) FROM {ROW_TABLE} WHERE resource_id = %s", (str(rid),)) or 0)


async def _cur_row_count(conn: Any, rid: str) -> int:
    return int(
        await _cur_value(conn, f"SELECT count(*) FROM {ROW_TABLE} WHERE resource_id = %s", (str(rid),))
        or 0
    )


async def _load_all_rows(conn: Any, rid: str) -> list[dict[str, Any]]:
    return await _cur_rows(
        conn,
        f"SELECT row_id, row_revision, cells_json FROM {ROW_TABLE}"
        " WHERE resource_id = %s ORDER BY row_id ASC",
        (str(rid),),
    )


async def _category_name(db: Any, category_id: Any) -> str:
    """业务分类名；分类已不存在时给空串，不让历史数据打断读路径。"""
    key = str(category_id or "")
    if not key:
        return ""
    return (await asset_category.names_of(db, [key])).get(key, "")


def _head_payload(
    found: Mapping[str, Any],
    *,
    category_name: str = "",
    draft_revision: int | None,
    row_count: int,
    schema: Mapping[str, Any] | None = None,
    unique_key: Sequence[str] = (),
    active_refresh_id: str | None = None,
) -> dict[str, Any]:
    revision = int(found.get("revision") or 1)
    kind = str(found.get("source_kind") or "")
    manual = kind == MANUAL_SOURCE_KIND
    return {
        "id": str(found["id"]),
        "name": str(found.get("name") or ""),
        "remark": str(found.get("remark") or ""),
        "workspace_id": str(found.get("workspace_id") or ""),
        "category_id": found.get("category_id"),
        "category_name": category_name,
        "source_kind": kind,
        "current_version_id": found.get("current_version_id"),
        "revision": revision,
        "etag": scope.etag("resource", revision),
        "created_by": str(found.get("created_by") or ""),
        "created_at": _ts_text(found.get("created_at")),
        "last_checked_at": _ts_text(found.get("last_checked_at")),
        # 契约 §9.10.2：人工字典的修订号就是草稿修订号；文件/查询型没有草稿，
        # 改由 `source_revision` 承担（`draft_revision` 明确返回 null，不假装是 1）。
        "draft_revision": int(draft_revision) if manual and draft_revision is not None else None,
        "row_count": int(row_count),
        "schema": schema,
        "unique_key": list(unique_key),
        "codec_version": (schema or {}).get("codec_version", codec.FORMAT_VERSION),
        # 来源面（人工字典没有来源，三项都为 null，不伪造空对象）。
        "source_revision": None if manual else int(found.get("source_revision") or 1),
        "source": None if manual else sources_service.source_view(found),
        "refresh_schedule": None if manual else sources_service.schedule_view(found),
        "active_refresh_id": active_refresh_id,
    }


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources
# --------------------------------------------------------------------------- #
async def list_resources(
    db: Any,
    user: Mapping[str, Any] | None,
    *,
    workspace_id: Any = None,
    category_id: Any = None,
    source_kind: Any = None,
    q: Any = None,
    sort: Any = None,
    order: Any = None,
    page: Any = None,
    size: Any = None,
) -> dict[str, Any]:
    """资源列表：**先授权再分页/计数**（契约 §9.10.2），响应不含 payload。

    排序只开放两个白名单列（`name` / `created_at`）：别的列不是索引顺序，也可能
    被未来的 schema 改动带走，让客户按它翻页会得到不稳定的结果。`id` 永远作为
    第二排序键，保证同值行跨页不重不漏。
    """
    page_no, page_size = scope.page_args(page, size)
    sort_key = "created_at" if sort in (None, "") else str(sort).strip()
    if sort_key not in ("name", "created_at"):
        raise bad_param("sort", "只支持 name（名称）或 created_at（创建时间）")
    direction = "desc" if order in (None, "") else str(order).strip().lower()
    if direction not in ("asc", "desc"):
        raise bad_param("order", "只支持 asc（升序）或 desc（降序）")
    filters: list[str] = ["r.deleted_at IS NULL"]
    params: list[Any] = []

    if workspace_id:
        target = str(workspace_id)
        await scope.visible_workspace_row(db, user, target)
        filters.append("r.workspace_id = %s")
        params.append(target)
    else:
        visible = await scope.member_workspace_ids(db, user)
        if visible is not None:
            if not visible:
                return {"items": [], "total": 0, "page": page_no, "size": page_size}
            filters.append("r.workspace_id = ANY(%s)")
            params.append(sorted(visible))
    if category_id:
        filters.append("r.category_id = %s")
        params.append(str(category_id))
    if source_kind:
        filters.append("r.source_kind = %s")
        params.append(str(source_kind))
    if q:
        text = str(q).strip()
        # 检索框同时认「名称」与「资源 ID」：
        # - 名称沿用模糊匹配（客户只记得半个名字）；
        # - ID 用**前缀**匹配（资源 ID 形如 `res_xxx`，客户通常从 URL/回执里
        #   复制开头；用 `%...%` 会让每次搜索都全表扫，前缀能走主键索引）。
        # 通配符按字面转义：否则客户搜 `_`/`%` 会命中一切（契约 §9.10.2 要求
        # 「字面子串」而不区分大小写）。
        escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        filters.append(
            "(r.name ILIKE %s ESCAPE '\\' OR r.id ILIKE %s ESCAPE '\\')"
        )
        params.extend((f"%{escaped}%", f"{escaped}%"))

    where = " AND ".join(filters)
    total = int(
        await _db_value(db, f"SELECT count(*) FROM {TABLE} r WHERE {where}", tuple(params)) or 0
    )
    # 排序口径（契约 §9.10.2）：name 固定 UTF-8 字节序（`COLLATE "C"`），空值排末尾；
    # 同值一律补 `id ASC`，保证翻页稳定、不因并列而重复/漏行。
    if sort_key == "name":
        order_sql = f'r.name COLLATE "C" {direction.upper()} NULLS LAST, r.id ASC'
    else:
        order_sql = f"r.created_at {direction.upper()} NULLS LAST, r.id ASC"
    rows = await _db_rows(
        db,
        "SELECT r.id, r.name, r.workspace_id, r.category_id, r.source_kind,"
        " r.current_version_id, r.revision,"
        " CASE WHEN r.source_kind = 'manual' THEN d.draft_revision END AS draft_revision"
        f" FROM {TABLE} r LEFT JOIN {DRAFT_TABLE} d ON d.resource_id = r.id"
        f" WHERE {where} ORDER BY {order_sql}"
        " LIMIT %s OFFSET %s",
        tuple(params) + (page_size, (page_no - 1) * page_size),
    )
    names = await asset_category.names_of(
        db, [str(item["category_id"]) for item in rows if item.get("category_id")]
    )
    items = [
        {
            "id": str(item["id"]),
            "name": str(item.get("name") or ""),
            "workspace_id": str(item.get("workspace_id") or ""),
            "category_id": item.get("category_id"),
            "category_name": names.get(str(item.get("category_id") or ""), ""),
            "source_kind": str(item.get("source_kind") or ""),
            "current_version_id": item.get("current_version_id"),
            # 非 manual 资源的内容版本由来源版本承担，草稿版本号对它们不适用（契约 §9.10.2
            # 要求出 null）；旧实现 COALESCE 成 1，让页面以为有「第 1 版草稿」。
            "draft_revision": (
                int(item["draft_revision"]) if item.get("draft_revision") is not None else None
            ),
            "revision": int(item.get("revision") or 1),
        }
        for item in rows
    ]
    return {"items": items, "total": total, "page": page_no, "size": page_size}


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources
# --------------------------------------------------------------------------- #
async def create_resource(
    conn: Any,
    user: Mapping[str, Any] | None,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """建资源：资源头 + 草稿（schema/unique_key）在同一事务里落地。

    契约 §9.10.2：`source_kind` 支持 manual / upload / query，创建后不可改。
    - manual：人工字典，`source_revision` 为 NULL，内容的版本靠草稿 `draft_revision`；
    - upload / query：来源是 `source`（受控文件输入 / 单条只读 SQL），`source_revision`
      从 1 起算，之后「来源/结构/唯一键/计划」真的变化时由 PUT 递增。

    草稿行三种类型都建：对 manual 它是可编辑的字典草稿；对 upload/query 它只承载
    **声明口径**（schema + 唯一键），供发布/刷新时冻结进版本，不对应可编辑的行集。
    """
    body = body or {}
    workspace_id = str(body.get("workspace_id") or "").strip()
    if not workspace_id:
        raise bad_param("workspace_id", "必须指定业务空间")
    await scope.assert_member(conn, user, workspace_id, write=True)

    source_kind = str(body.get("source_kind") or "").strip()
    if source_kind not in sources_service.SOURCE_KINDS:
        raise bad_param(
            "source_kind", "只支持 manual（人工字典）、upload（受控文件）、query（只读查询）"
        )
    manual = source_kind == MANUAL_SOURCE_KIND
    name = _text(body.get("name"), field="name", max_length=MAX_NAME_LENGTH)
    remark = _text(body.get("remark"), field="remark", max_length=MAX_REMARK_LENGTH, required=False)

    category_id = await asset_category.category_of(
        conn, workspace_id, body.get(asset_category.FIELD), required=True
    )

    if manual:
        if body.get("source") is not None:
            raise bad_param("source", "人工字典没有来源")
        if body.get("refresh_schedule") is not None:
            raise bad_param("refresh_schedule", "人工字典没有刷新计划")
        source = None
        schedule = None
    else:
        source = await sources_service.normalize_source(
            conn, workspace_id, source_kind, body.get("source"), user=user
        )
        schedule = sources_service.normalize_schedule(body.get("refresh_schedule"))

    schema, errors = normalize_schema(body.get("schema"))
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "字典结构校验失败",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )
    key_ids, key_errors = normalize_unique_key(body.get("unique_key"), schema)
    if key_errors:
        raise ApiError(
            "dictionary.validation_failed",
            "唯一键校验失败",
            data={"errors": key_errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(key_errors) > MAX_VALIDATION_ERRORS},
        )

    rid = ids.new_id("res")
    stamp = timeutil.now()
    source_ds_id, source_ref, source_sql = sources_service.source_columns(source)
    # D-215：来源契约整份留痕（`kind` + `datasource_id` + `input_id|sql`），键集沿用
    # `sources_service` 的规范形状，不新增语义、不放连接串与口令。人工字典没有来源
    # ⇒ 空对象（列本身 NOT NULL DEFAULT '{}'）。这是内部事实，任何 DTO 都不加这个键。
    source_config: dict[str, Any] = (
        {} if manual else {"kind": source_kind, **dict(source or {})}
    )
    try:
        await _cur_one(
            conn,
            f"INSERT INTO {TABLE} (id, name, remark, source_kind, source_ds_id, source_ref,"
            " source_sql, refresh_cron, refresh_schedule, source_revision, current_version_id,"
            " last_checked_at, created_by, created_at, workspace_id, category_id, revision,"
            " source_config)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, %s, %s, %s, %s, 1,"
            " %s)"
            " RETURNING revision",
            (
                rid,
                name,
                remark,
                source_kind,
                source_ds_id,
                source_ref,
                source_sql,
                sources_service.schedule_cron(schedule),
                Jsonb(schedule) if schedule is not None else None,
                None if manual else 1,
                str((user or {}).get("id") or ""),
                stamp,  # D-092：created_at 是 TIMESTAMPTZ，直接写瞬时，不要 fmt() 墙钟串
                workspace_id,
                category_id,
                Jsonb(source_config),
            ),
        )
    except pg_errors.UniqueViolation:
        raise ApiError("resource.name_taken", f"同一空间内资源名已存在：{name}") from None
    except pg_errors.CheckViolation:
        # 0046 的 CHECK 兜底：manual ⇔ source_revision IS NULL
        raise bad_param("source_kind", "来源类型与来源字段不匹配") from None

    await conn.execute(
        f"INSERT INTO {DRAFT_TABLE} (resource_id, schema_json, unique_key_json,"
        " draft_revision, updated_by, updated_at) VALUES (%s, %s, %s, 1, %s, %s)",
        (
            rid,
            Jsonb(schema),
            Jsonb(list(key_ids)),
            str((user or {}).get("id") or ""),
            stamp,
        ),
    )
    found = await _cur_resource_row(conn, rid)
    await audit_service.record_for(
        db=None,
        user=user,
        action="创建资源",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    payload = _head_payload(
        found,
        draft_revision=1,
        row_count=0,
        schema=schema,
        unique_key=key_ids,
        category_name=await _category_name(conn, found.get("category_id")),
    )
    return 201, payload


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/from-file（上传 CSV/XLSX 一步建人工字典）
# --------------------------------------------------------------------------- #
#: 上传文件只按扩展名选格式（大小写不敏感）；字节内容仍由受控解析器与安全体检核验。
FILE_UPLOAD_SUFFIXES = (".csv", ".xlsx")

#: 表头最长字符数（契约 §9.10.2 上传建字典合同：非空、唯一、≤128 个字符）。
MAX_HEADER_LENGTH = 128

#: 首版只接受这一种单元格编码（与 draft/import 的 `cell_encoding` 同值）。
FILE_CELL_ENCODING = "dfc-text-v1"

#: 表头在错误定位里的行号（1 基；数据行从 2 起）。
_HEADER_ROW_INDEX = 1

class _CellNotText(Exception):
    """内部信号：该单元格不能按首版文本口径导入（收集后用一次 422 返回）。"""


def _file_suffix(filename: Any) -> str:
    """文件名 → 受支持的后缀（只用来**选格式**，不据此信任内容）。"""
    lowered = str(filename or "").strip().lower()
    for suffix in FILE_UPLOAD_SUFFIXES:
        if lowered.endswith(suffix):
            return suffix
    return ""


def _file_error(message: str, errors: Iterable[dict[str, Any]]) -> ApiError:
    """文件入口的 422 统一信封（与 draft/import 的 `errors` + `truncated` 同形）。"""
    items = list(errors)
    return ApiError(
        "dictionary.validation_failed",
        message,
        data={
            "errors": items[:MAX_VALIDATION_ERRORS],
            "truncated": len(items) > MAX_VALIDATION_ERRORS,
        },
    )


def _header_names(headers: Sequence[Any]) -> list[str]:
    """校验文件首行 → 字段名列表（只 strip，**不改名、不补列、不丢行**）。"""
    names = [str(item if item is not None else "").strip() for item in headers]
    errors: list[dict[str, Any]] = []
    seen: set[str] = set()
    for position, name in enumerate(names, start=1):
        field_id = f"c{position}"
        if not name:
            errors.append(_verr("header_empty", row_index=_HEADER_ROW_INDEX, field_id=field_id))
        elif len(name) > MAX_HEADER_LENGTH:
            errors.append(_verr("header_too_long", row_index=_HEADER_ROW_INDEX, field_id=field_id))
        elif name in seen:
            errors.append(_verr("header_duplicate", row_index=_HEADER_ROW_INDEX, field_id=field_id))
        else:
            seen.add(name)
    if errors:
        raise _file_error(
            "文件首行必须是唯一、非空且不超过 %d 个字符的表头（不自动改名或补列）"
            % MAX_HEADER_LENGTH,
            errors,
        )
    return names


def _schema_for(names: Sequence[str]) -> dict[str, Any]:
    """表头即结构：首版**一律 string**（无显式结构不猜类型，契约 §9.10.2）。"""
    return {
        "fields": [
            {
                "field_id": f"c{position}",
                "name": name,
                "type": "string",
                "nullable": False,
                "default": {"present": False},
            }
            for position, name in enumerate(names, start=1)
        ],
        "codec_version": codec.FORMAT_VERSION,
    }


def _text_cell(raw: Any, *, row_index: int, field_id: str) -> tuple[str, Any]:
    """原始单元格 → `(state, value)`，只按 `dfc-text-v1` 的文本口径解释。

    - 数据单元格必须是**显式文本**（契约 §9.10.2）：只接受 `str`，原生整数、布尔、
      浮点、日期时间等一律拒绝（`_CellNotText`），由调用方转成
      `cell_type_unsupported` 并请客户把该列改成规范文本后重试；不把原生值 `str()`
      成文本，才能保证前导零、超长整数、日期样文本按原文保留，不经浮点或 Excel
      日期序号中转丢精度；
    - `None`（XLSX 空单元格）与 `""` 都是空串，**不隐式转 NULL**；想表达 NULL 写 `~null`；
    - 异常文案只带坐标与类型名，**不回显单元格原值**（可能敏感）。
    """
    if raw is None:
        return "value", ""
    if not isinstance(raw, str):
        raise _CellNotText(
            "第 %d 行 %s 列不是文本单元格：%s" % (row_index, field_id, type(raw).__name__)
        )
    return tabular.decode_cell({"type": "string", "nullable": True}, raw)


def _decode_cells(
    matrix: Sequence[Sequence[Any]], schema: Mapping[str, Any]
) -> tuple[list[dict[str, Any]], dict[str, list[tuple[str, Any]]], list[dict[str, Any]]]:
    """**全量**解码数据区（不抽样）：返回草稿行、每列状态序列与单元格级错误。"""
    fields = list(schema.get("fields") or [])
    width = len(fields)
    mismatched = [
        _verr("row_width_mismatch", row_index=index + 2)
        for index, row in enumerate(matrix)
        if len(row) != width
    ]
    if mismatched:
        raise _file_error("每行的列数必须与表头一致（不自动补列、不丢整行）", mismatched)

    rows: list[dict[str, Any]] = []
    states: dict[str, list[tuple[str, Any]]] = {
        str(field["field_id"]): [] for field in fields
    }
    errors: list[dict[str, Any]] = []
    for index, raw_row in enumerate(matrix):
        row_index = index + 2
        cells: dict[str, Any] = {}
        for position, field in enumerate(fields):
            field_id = str(field["field_id"])
            try:
                state, value = _text_cell(
                    raw_row[position], row_index=row_index, field_id=field_id
                )
            except _CellNotText:
                errors.append(
                    _verr("cell_type_unsupported", row_index=row_index, field_id=field_id)
                )
                continue
            states[field_id].append((state, value))
            if state == "value":
                cells[field_id] = value
            elif state == "null":
                cells[field_id] = None
            # `missing` 不落进任何单元格：default 缺失留给行校验统一报 422。
        rows.append({"cells": cells})
    return rows, states, errors


def _file_unique_key(raw: Any) -> list[str] | None:
    """multipart 的 `unique_key`（JSON field_id 有序数组）→ list 或 None。"""
    if raw is None:
        return None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            raw = json.loads(text)
        except (TypeError, ValueError) as exc:
            raise bad_param(
                "unique_key", '必须是 field_id 的 JSON 数组，例如 ["c1","c2"]'
            ) from exc
    if not isinstance(raw, list) or not raw:
        raise bad_param("unique_key", "必须是非空的 field_id 数组")
    key: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise bad_param("unique_key", "数组元素必须是非空字符串 field_id")
        key.append(item.strip())
    if len(set(key)) != len(key):
        raise bad_param("unique_key", "field_id 不能重复")
    return key


def _auto_unique_key(
    fields: Sequence[Mapping[str, Any]], states: Mapping[str, list[tuple[str, Any]]]
) -> str:
    """自动唯一键：**首个全量非 NULL 且唯一的单列**，按列序。

    契约 §9.10.2：不许退化成「首个非空列」，也不许把首列强设为非空；没有合格单列
    就 422 并提示显式联合键（客户仍可通过 `unique_key` 传联合键）。
    """
    for field in fields:
        field_id = str(field["field_id"])
        values = states.get(field_id) or []
        if not values:
            continue
        if any(state != "value" for state, _ in values):
            continue
        if len({value for _, value in values}) != len(values):
            continue
        return field_id
    raise _file_error(
        "没有可用作唯一键的单列：请用 unique_key 显式指定联合键，或改用人工结构入口",
        [_verr("no_valid_key")],
    )


def _assert_key_unique(
    key_ids: Sequence[str], states: Mapping[str, list[tuple[str, Any]]]
) -> None:
    """显式键的整列复核：全量非 NULL、非 missing、且（联合）值唯一。"""
    for field_id in key_ids:
        values = states.get(field_id) or []
        if not values or any(state != "value" for state, _ in values):
            raise _file_error(
                "唯一键列存在空值或缺失值（键列不允许 NULL，请改用其他列或补全数据）",
                [_verr("key_null", field_id=field_id)],
            )
    width = len(states.get(str(key_ids[0])) or [])
    combos = [
        tuple((states[str(field_id)] or [])[index][1] for field_id in key_ids)
        for index in range(width)
    ]
    if len(set(combos)) != len(combos):
        raise _file_error("唯一键存在重复值（不自动删重或补值）", [_verr("duplicate_key")])


async def create_resource_from_file(
    conn: Any,
    user: Mapping[str, Any] | None,
    body: Mapping[str, Any],
    *,
    file_payload: bytes = b"",
    filename: str = "",
    raw_size: int = 0,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /resources/from-file`：上传 CSV/XLSX 一步建人工字典（契约 §9.10.2）。

    流程：受控解析（XLSX 先过安全体检）→ 表头校验 → **全量**文本解码 → 定结构/唯一键 →
    行校验 → 建资源头 → 落草稿行（复用 `import_draft`），全部在同一事务里；任何一步
    失败都整体回滚，不留空资源。构建与导入都不在此提交。
    """
    body = body or {}
    suffix = _file_suffix(filename)
    if not suffix:
        raise ApiError(
            "dictionary.format_unsupported",
            "只支持 .csv 或 .xlsx 文件",
            data={"supported": list(tabular.SUPPORTED_FORMATS)},
        )
    encoding = str(body.get("cell_encoding") or "").strip() or FILE_CELL_ENCODING
    if encoding != FILE_CELL_ENCODING:
        raise ApiError(
            "dictionary.format_unsupported",
            f"首版只支持单元格编码 {FILE_CELL_ENCODING}",
            data={"cell_encoding": encoding, "supported": [FILE_CELL_ENCODING]},
        )
    payload = file_payload or b""
    size = int(raw_size or len(payload))
    if not payload:
        raise bad_param("file", "上传文件为空")
    if size > FILE_IMPORT_MAX_BYTES:
        raise ApiError(
            "dictionary.import_too_large",
            "文件超过单次导入上限（64MiB）",
            data={"max_bytes": FILE_IMPORT_MAX_BYTES, "limit": "bytes"},
        )

    sheet_name = str(body.get("sheet") or "").strip()
    if sheet_name and suffix != ".xlsx":
        raise bad_param("sheet", "CSV 文件没有工作表，不接受 sheet 参数")
    try:
        plan = tabular.budget()
    except tabular.TabularError as exc:
        raise _tabular_error(exc, importing=True) from exc
    # 业务上限 200 列，解析预算还可能更小：有效上限取两者较小值（契约 §9.10.2）。
    max_columns = min(MAX_FIELDS, int(getattr(plan, "max_columns", MAX_FIELDS) or MAX_FIELDS))

    try:
        if suffix == ".xlsx":
            title = tabular.inspect_xlsx_security(payload, sheet=sheet_name or None)
            headers, matrix = tabular.parse_xlsx(
                payload, limit_bytes=FILE_IMPORT_MAX_BYTES, sheet=title
            )
        else:
            headers, matrix = tabular.parse_csv(payload, limit_bytes=FILE_IMPORT_MAX_BYTES)
    except tabular.TabularError as exc:
        raise _tabular_error(exc, importing=True) from exc

    names = _header_names(list(headers))
    if len(names) > max_columns:
        raise ApiError(
            "dictionary.import_too_large",
            f"列数超过单次导入上限（最多 {max_columns} 列）",
            data={"max_columns": max_columns, "limit": "columns"},
        )
    if not matrix:
        raise _file_error(
            "文件只有表头、没有数据行（至少需要 1 行）", [_verr("no_data_rows")]
        )
    if len(matrix) > IMPORT_MAX_ROWS:
        raise ApiError(
            "dictionary.import_too_large",
            "数据行数超过单次导入上限（最多 10000 行）",
            data={"max_rows": IMPORT_MAX_ROWS, "limit": "rows"},
        )

    schema = _schema_for(names)
    rows, states, cell_errors = _decode_cells(matrix, schema)
    if cell_errors:
        raise _file_error(
            "文件里存在非文本单元格（原生数值、布尔或日期）：请把这些列改成规范文本后重试",
            cell_errors,
        )
    for field in schema["fields"]:
        field_id = str(field["field_id"])
        # nullable 按**完整行集**的显式 NULL 判定（样例抽样不能代表整列）。
        field["nullable"] = any(state == "null" for state, _ in states.get(field_id) or [])

    explicit_key = _file_unique_key(body.get("unique_key"))
    if explicit_key is None:
        key_ids = [_auto_unique_key(schema["fields"], states)]
    else:
        key_ids, key_errors = normalize_unique_key(explicit_key, schema)
        if key_errors:
            raise _file_error("unique_key 必须是本次表头对应的 field_id 有序数组", key_errors)
        _assert_key_unique(key_ids, states)
    key_set = set(key_ids)
    for field in schema["fields"]:
        if str(field["field_id"]) in key_set:
            # 键列通过整列复核后才能固定为非空（契约 §9.10.2）。
            field["nullable"] = False

    # 先整批校验再落库：即使调用方忘了回滚，也不会留下残缺的资源头。
    _prepared, _hashes, errors = _validate_batch(rows, schema, key_ids)
    if errors:
        raise _file_error("文件内容校验失败（整批未写入；不回显值）", errors)

    _create_status, head = await create_resource(
        conn,
        user,
        {
            "workspace_id": body.get("workspace_id"),
            "category_id": body.get(asset_category.FIELD),
            "source_kind": MANUAL_SOURCE_KIND,
            "name": body.get("name"),
            "remark": body.get("remark"),
            "schema": schema,
            "unique_key": key_ids,
        },
        ip=ip,
    )
    rid = str(head["id"])
    # 刚建的草稿是第 1 版；`replace` 只清建资源时写入的空行集（内部已知语义，没有客户
    # 数据可清），导入成功后草稿递增为第 2 版。失败则随事务整体回滚。
    #
    # 不传 `raw_size`：文件字节已在上方按 `FILE_IMPORT_MAX_BYTES`（64 MiB）校验过，
    # 这里再按 `IMPORT_MAX_BYTES`（8 MiB，约束的是 JSON 请求体）判一次会把 8–64 MiB
    # 的合法文件误判 413（契约 §9.10.2 两个上限管的是不同对象）。
    _import_status, imported = await import_draft(
        conn,
        user,
        rid,
        {
            "expected_draft_revision": 1,
            "mode": "replace",
            "confirm_replace": True,
            "rows": rows,
        },
        ip=ip,
    )
    found = await _cur_resource_row(conn, rid)
    payload_out = _head_payload(
        found,
        draft_revision=int(imported.get("draft_revision") or 2),
        row_count=int(imported.get("row_count") or len(rows)),
        schema=schema,
        unique_key=key_ids,
        category_name=await _category_name(conn, found.get("category_id")),
    )
    return 201, payload_out


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}
# --------------------------------------------------------------------------- #
async def _active_refresh_id(db: Any, rid: str) -> str | None:
    found = await receipts_service.active_receipt(db, str(rid))
    return None if found is None else str(found["id"])


async def _head_row_count(db: Any, found: Mapping[str, Any], rid: str) -> int:
    """行数口径：人工字典是草稿行数；文件/查询型是**当前已发布版本**的行数。"""
    if str(found.get("source_kind") or "") == MANUAL_SOURCE_KIND:
        return await _row_count(db, rid)
    version_id = found.get("current_version_id")
    if not version_id:
        return 0
    value = await _db_value(
        db, f"SELECT row_count FROM {VERSION_TABLE} WHERE id = %s", (str(version_id),)
    )
    return int(value or 0)


async def get_resource(
    db: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    *,
    refresh_id: str | None = None,
    view: str | None = None,
    page: int | None = None,
    size: int | None = None,
) -> dict[str, Any]:
    """资源头；`refresh_id` 取单条刷新回执，`view=refreshes` 取回执历史（二者互斥）。"""
    found = await _visible_resource(db, user, rid)
    schema, key_ids, draft_revision = await _draft_state(db, rid)
    if refresh_id is not None and view is not None:
        raise bad_param("refresh_id", "refresh_id 与 view 只能二选一")
    payload = _head_payload(
        found,
        draft_revision=draft_revision,
        row_count=await _head_row_count(db, found, rid),
        category_name=await _category_name(db, found.get("category_id")),
        schema=schema,
        unique_key=key_ids,
        active_refresh_id=await _active_refresh_id(db, rid),
    )
    if refresh_id is not None:
        receipt = await receipts_service.get_receipt(db, str(rid), str(refresh_id))
        if receipt is None:
            raise ApiError("resource.refresh_not_found", "刷新记录不存在")
        payload["refresh"] = receipts_service.receipt_payload(receipt)
        return payload
    if view is not None:
        if str(view) != "refreshes":
            raise bad_param("view", "只支持 refreshes")
        rows, total = await receipts_service.list_receipts(
            db, str(rid), limit=_limit_arg(size), offset=(int(page or 1) - 1) * _limit_arg(size)
        )
        payload["refreshes"] = {
            "items": [receipts_service.receipt_payload(row) for row in rows],
            "total": int(total),
            "page": int(page or 1),
            "size": _limit_arg(size),
        }
    return payload


# --------------------------------------------------------------------------- #
# §9.10.2 PUT /resources/{rid}
# --------------------------------------------------------------------------- #
async def update_resource(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    if_match: str | None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """改元数据；文件/查询型还可以改来源、结构与刷新计划（契约 §9.10.2）。

    - `If-Match` 管资源头的 `revision`（并发改名/改备注）；
    - `expected_source_revision` 管来源面（source/schema/unique_key/refresh_schedule），
      陈旧 → 409 `resource.version_conflict`；有未结束的刷新时改来源面 → 409
      `resource.refresh_conflict`；
    - 只有来源面**真的**变了才 +1，一次 PUT 最多 +1（name/remark 不算）。
    """
    body = body or {}
    found = await _writable_resource(conn, user, rid)
    expected = scope.parse_if_match(if_match, "resource")
    locked = await _cur_one(
        conn,
        f"SELECT revision, source_revision FROM {TABLE}"
        " WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
        (str(rid),),
    )
    if locked is None:
        raise ApiError("resource.not_found", "资源不存在")
    scope.require_revision_match(expected, locked.get("revision"))
    manual = str(found.get("source_kind") or "") == MANUAL_SOURCE_KIND

    for key in FORBIDDEN_UPDATE_KEYS:
        if key in body:
            raise bad_param(
                key,
                "该接口只接受元数据；内容、版本指针与空间迁移请走对应接口（§9.9 / 草稿接口）",
            )
    if manual:
        for key in ("schema", "unique_key"):
            if key in body:
                raise bad_param(
                    key, "人工字典的结构与唯一键请通过草稿接口修改（草稿接口会核对版本号）"
                )
        for key in ("source", "refresh_schedule", "expected_source_revision"):
            if key in body:
                raise bad_param(key, "人工字典没有来源与刷新计划")
        accepted = {"name", "remark", "category_id"}
    else:
        accepted = {
            "name",
            "remark",
            "category_id",
            "source",
            "refresh_schedule",
            "schema",
            "unique_key",
            "expected_source_revision",
        }
    for key in body:
        if key not in accepted:
            raise bad_param(key, "该字段不能在这个接口修改")
    if not body:
        raise bad_param("name", "至少提供一项要修改的字段")

    source_face = [key for key in ("source", "refresh_schedule", "schema", "unique_key") if key in body]
    if source_face and "expected_source_revision" not in body:
        raise bad_param(
            "expected_source_revision",
            "修改来源、结构或刷新计划时必须带上当前的来源版本号（取资源详情里的来源版本号）",
        )
    if source_face:
        active = await receipts_service.active_receipt(conn, str(rid))
        if active is not None:
            raise ApiError(
                "resource.refresh_conflict",
                "该资源还有未结束的刷新，请等它完成后再改来源",
                data={"refresh_id": str(active["id"]), "state": str(active["state"])},
            )

    name = (
        _text(body.get("name"), field="name", max_length=MAX_NAME_LENGTH)
        if "name" in body
        else str(found.get("name") or "")
    )
    remark = (
        _text(body.get("remark"), field="remark", max_length=MAX_REMARK_LENGTH, required=False)
        if "remark" in body
        else str(found.get("remark") or "")
    )

    category_id = str(found.get("category_id") or "")
    if asset_category.FIELD in body:
        category_id = (
            await asset_category.category_of(
                conn,
                str(found.get("workspace_id") or ""),
                body.get(asset_category.FIELD),
                required=False,
            )
            or category_id
        )

    assignments = ["name = %s", "remark = %s", "category_id = %s"]
    params: list[Any] = [name, remark, category_id]
    bump_source = False
    schema = key_ids = None
    if source_face:
        current_source_revision = int(locked.get("source_revision") or 1)
        wanted = body.get("expected_source_revision")
        if not isinstance(wanted, int) or isinstance(wanted, bool) or wanted <= 0:
            raise bad_param("expected_source_revision", "必须是正整数")
        if int(wanted) != current_source_revision:
            raise ApiError(
                "resource.version_conflict",
                "来源已经被改过，请刷新后重试",
                data={"expected": int(wanted), "current": current_source_revision},
            )
        source = None
        schedule = None
        if "source" in body:
            source = await sources_service.normalize_source(
                conn, str(found.get("workspace_id") or ""), str(found.get("source_kind") or ""),
                body.get("source"),
                user=user,
            )
        if "refresh_schedule" in body:
            schedule = sources_service.normalize_schedule(body.get("refresh_schedule"))
        schema_changed = False
        if "schema" in body or "unique_key" in body:
            current_schema, current_keys, _rev = await _draft_state(conn, str(rid))
            raw_schema = body.get("schema", current_schema)
            schema, errors = normalize_schema(raw_schema)
            if errors:
                raise ApiError(
                    "dictionary.validation_failed",
                    "字典结构校验失败",
                    data={"errors": errors[:MAX_VALIDATION_ERRORS],
                          "truncated": len(errors) > MAX_VALIDATION_ERRORS},
                )
            key_ids, key_errors = normalize_unique_key(
                body.get("unique_key", list(current_keys)), schema
            )
            if key_errors:
                raise ApiError(
                    "dictionary.validation_failed",
                    "唯一键校验失败",
                    data={"errors": key_errors[:MAX_VALIDATION_ERRORS],
                          "truncated": len(key_errors) > MAX_VALIDATION_ERRORS},
                )
            schema_changed = schema_digest(schema, key_ids) != schema_digest(
                current_schema, list(current_keys)
            )
        if not sources_service.same_contract(
            str(found.get("source_kind") or ""), found, source, schedule
        ):
            bump_source = True
        if schema_changed:
            bump_source = True
        if source is not None:
            ds_id, ref, sql = sources_service.source_columns(source)
            assignments += ["source_ds_id = %s", "source_ref = %s", "source_sql = %s"]
            # D-215：来源换了就同步刷新 `source_config`（与三列同一条 UPDATE，不会
            # 出现「三列变了、契约留痕没变」的半截状态）。`source is None`（本次没改
            # 来源面）时不动这一列——沿用上一次登记时留下的契约。
            assignments.append("source_config = %s")
            params += [
                ds_id,
                ref,
                sql,
                Jsonb({"kind": str(found.get("source_kind") or ""), **dict(source)}),
            ]
        if "refresh_schedule" in body:
            assignments += ["refresh_schedule = %s", "refresh_cron = %s"]
            params += [
                Jsonb(schedule) if schedule is not None else None,
                sources_service.schedule_cron(schedule),
            ]
        if bump_source:
            assignments.append("source_revision = %s")
            params.append(current_source_revision + 1)

    params.append(str(rid))
    try:
        updated = await _cur_one(
            conn,
            f"UPDATE {TABLE} SET {', '.join(assignments)}, revision = revision + 1"
            " WHERE id = %s AND deleted_at IS NULL RETURNING revision",
            tuple(params),
        )
    except pg_errors.UniqueViolation:
        raise ApiError("resource.name_taken", f"同一空间内资源名已存在：{name}") from None
    if updated is None:
        raise ApiError("resource.not_found", "资源不存在")

    if schema is not None:
        await conn.execute(
            f"UPDATE {DRAFT_TABLE} SET schema_json = %s, unique_key_json = %s,"
            " updated_by = %s, updated_at = %s WHERE resource_id = %s",
            (
                Jsonb(schema),
                Jsonb(list(key_ids)),
                str((user or {}).get("id") or ""),
                timeutil.now(),
                str(rid),
            ),
        )

    await audit_service.record_for(
        db=None,
        user=user,
        action="修改资源",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    fresh = await _cur_resource_row(conn, rid)
    schema_now, key_now, draft_revision = await _draft_state(conn, rid)
    payload = _head_payload(
        fresh,
        draft_revision=draft_revision,
        row_count=await _head_row_count(conn, fresh, rid),
        category_name=await _category_name(conn, fresh.get("category_id")),
        schema=schema_now,
        unique_key=key_now,
        active_refresh_id=await _active_refresh_id(conn, rid),
    )
    return 200, payload


# --------------------------------------------------------------------------- #
# §9.10.2 DELETE /resources/{rid}
# --------------------------------------------------------------------------- #
async def delete_resource(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    *,
    if_match: str | None,
    ip: str | None = None,
) -> tuple[int, None]:
    """软删除（`deleted_at`）：**不级联删版本**。

    契约 §9.10.2：先做行锁，再有未结束的刷新 → 409 `resource.refresh_conflict`；
    任一 pin → 409 `resource.in_use`。计划（cron）随软删除一并失效——刷新轮询只挑
    `deleted_at IS NULL` 的资源，因此不需要额外的「停计划」步骤。
    """
    found = await _writable_resource(conn, user, rid)
    expected = scope.parse_if_match(if_match, "resource")
    scope.require_revision_match(expected, found.get("revision"))
    locked = await _cur_one(
        conn,
        f"SELECT revision, source_kind, refresh_schedule FROM {TABLE}"
        " WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
        (str(rid),),
    )
    if locked is None:
        raise ApiError("resource.not_found", "资源不存在")

    # 计划还在跑就先停计划：否则删除后轮询里那条计划仍然「在跑」，语义上是自相矛盾的。
    schedule = locked.get("refresh_schedule") or {}
    if isinstance(schedule, dict) and schedule.get("enabled"):
        raise ApiError(
            "resource.refresh_conflict",
            "这个资源还有已启用的定时刷新，请先关闭定时刷新再删除",
        )

    active = await receipts_service.active_receipt(conn, str(rid))
    if active is not None:
        raise ApiError(
            "resource.refresh_conflict",
            "该资源还有未结束的刷新，请等它完成后再删除",
            data={"refresh_id": str(active["id"]), "state": str(active["state"])},
        )

    # 引用汇总只有一份实现（`runtime.resources.store.pins_of`）：裁剪守卫、版本详情的
    # `pins_summary` 与这里的删除保护读的是同一张表，各写一份 SQL 迟早对不上。
    # 计数为 0 的类型不必报给客户，只说真正挡着删除的那几种。
    pins = {
        kind: count
        for kind, count in (await resource_store.pins_of(conn, str(rid))).items()
        if count
    }
    if pins:
        raise ApiError(
            "resource.in_use",
            "这个资源还被别的版本引用着，先解除引用再删除："
            + "；".join(
                f"{PIN_KIND_LABELS.get(kind, '其它引用')}×{count}"
                for kind, count in sorted(pins.items())
            ),
            data={"pins": pins},
        )

    # 草稿里还有待发布的数据行时也不让删：契约 §9.10.2 把草稿引用算进删除保护面，
    # 旧实现只查回执和 pin，于是一份手工维护了很久、还没发布的字典能被一次点掉。
    draft_rows = int(
        await _cur_value(
            conn,
            f"SELECT count(*) FROM {ROW_TABLE} WHERE resource_id = %s",
            (str(rid),),
        )
        or 0
    )
    if draft_rows:
        raise ApiError(
            "resource.in_use",
            f"草稿里还有 {draft_rows} 行没有发布，请先发布或清空草稿再删除",
            data={"draft_rows": draft_rows},
        )
    moved = await _cur_one(
        conn,
        f"UPDATE {TABLE} SET deleted_at = %s, revision = revision + 1"
        " WHERE id = %s AND deleted_at IS NULL RETURNING revision",
        (timeutil.now(), str(rid)),
    )
    if moved is None:
        raise ApiError("resource.not_found", "资源不存在")
    # 契约 :1665：删除只写逻辑墓碑，并把**指向该资源**的普通业务引用置 `invalid`；
    # 引用失效与列表里的审计必须是同一条事务、同一条审计记录（`change_summary` 记
    # 失效条数），否则「引用不可解析」和「谁让它失效」会出现可观测的中间态。
    invalidated = await reference_service.invalidate_source_references(
        conn, "resource", str(rid)
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="删除资源",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
        change_summary={"invalidated_references": len(invalidated)},
    )
    return 200, None


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/draft
# --------------------------------------------------------------------------- #
async def get_draft(db: Any, user: Mapping[str, Any] | None, rid: str) -> dict[str, Any]:
    found = await _visible_resource(db, user, rid)
    _ensure_manual(found)
    schema, key_ids, draft_revision = await _draft_state(db, rid)
    return {
        "resource_id": str(rid),
        "schema": schema,
        "unique_key": key_ids,
        "codec_version": (schema or {}).get("codec_version", codec.FORMAT_VERSION),
        "draft_revision": draft_revision,
        "row_count": await _row_count(db, rid),
    }


# --------------------------------------------------------------------------- #
# §9.10.2 PUT /resources/{rid}/draft
# --------------------------------------------------------------------------- #
async def put_draft(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """改 schema / unique_key：整表重校验 + 回填键摘要，与 CAS 同一事务（无半成品）。"""
    body = body or {}
    found = await _writable_resource(conn, user, rid)
    _ensure_manual(found)
    expected = _parse_expected(body)

    draft = await _cur_draft(conn, rid, lock=True)
    current_revision = int(draft.get("draft_revision") or 1)
    if expected != current_revision:
        raise ApiError(
            "dictionary.version_conflict",
            "字典草稿已被别人改过，请刷新后重试",
            data={"expected": expected, "current": current_revision},
        )

    schema, errors = normalize_schema(body.get("schema"))
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "字典结构校验失败",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )
    current_key = [str(item) for item in (draft.get("unique_key_json") or []) if isinstance(item, str)]
    if "unique_key" in body:
        key_ids, key_errors = normalize_unique_key(
            body.get("unique_key"), schema, allow_empty=True
        )
    else:
        # 未传 unique_key 时保持原键：接口语义是「显式覆盖」，不是「隐式清空」。
        key_ids, key_errors = normalize_unique_key(current_key, schema, allow_empty=True)
    if key_errors:
        raise ApiError(
            "dictionary.validation_failed",
            "唯一键校验失败",
            data={"errors": key_errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(key_errors) > MAX_VALIDATION_ERRORS},
        )

    stored = await _load_all_rows(conn, rid)
    old_types: dict[str, str] = {}
    old_schema = draft.get("schema_json")
    if isinstance(old_schema, dict):
        for item in old_schema.get("fields") or []:
            if isinstance(item, dict) and isinstance(item.get("field_id"), str):
                old_types[str(item["field_id"])] = str(item.get("type") or "")

    errors = []
    updates: list[tuple[Any, Any, str, Any]] = []
    seen_keys: dict[str, str] = {}
    for item in stored:
        row_id = str(item["row_id"])
        cells = item.get("cells_json") or {}
        if not isinstance(cells, dict):
            cells = {}
        # 被删掉的列：显式整表操作允许丢列（不静默转换值）。
        pruned = {k: v for k, v in cells.items() if k in {
            str(field["field_id"]) for field in schema["fields"]
        }}
        canonical, row_errors = validate_cells(
            schema, pruned, key_ids, row_id=row_id, fill_defaults=True
        )
        if row_errors:
            errors.extend(row_errors)
            continue
        for field_id, old_type in old_types.items():
            new_type = next(
                (str(f["type"]) for f in schema["fields"] if str(f["field_id"]) == field_id),
                "",
            )
            if old_type and new_type and old_type != new_type and field_id in canonical:
                if not _canonical_roundtrip(pruned.get(field_id), canonical.get(field_id)):
                    errors.append(_verr("type_changed", row_id=row_id, field_id=field_id))
        digest = key_hash(schema, key_ids, canonical)
        if digest is not None:
            if digest in seen_keys:
                # 重复的是「唯一键组合」而不是某一列：原来把键列显示名拼成
                # "a,b" 塞进 field，超出白名单，改为不给 field_id（D-149）。
                errors.append(_verr("duplicate_key", row_id=row_id))
                continue
            seen_keys[digest] = row_id
        updates.append((Jsonb(canonical), digest, row_id, rid))

    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "按新的字典结构整表校验失败（未提交任何改动）",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )

    await conn.execute(
        f"UPDATE {DRAFT_TABLE} SET schema_json = %s, unique_key_json = %s,"
        " draft_revision = draft_revision + 1, updated_by = %s, updated_at = %s"
        " WHERE resource_id = %s",
        (
            Jsonb(schema),
            Jsonb(list(key_ids)),
            str((user or {}).get("id") or ""),
            timeutil.now(),
            str(rid),
        ),
    )
    # 唯一索引 `uq_dictionary_configured_key`：先清空再回填，避免中间态撞索引。
    await conn.execute(
        f"UPDATE {ROW_TABLE} SET unique_key_hash = NULL WHERE resource_id = %s AND unique_key_hash IS NOT NULL",
        (str(rid),),
    )
    if key_ids and updates:
        await _cur_executemany(
            conn,
            f"UPDATE {ROW_TABLE} SET cells_json = %s, unique_key_hash = %s,"
            " row_revision = row_revision + 1, updated_at = %s"
            " WHERE row_id = %s AND resource_id = %s",
            [
                (cells, digest, timeutil.now(), row_id, rid)
                for cells, digest, row_id, rid in updates
            ],
        )
    elif updates:
        await _cur_executemany(
            conn,
            f"UPDATE {ROW_TABLE} SET cells_json = %s, unique_key_hash = NULL,"
            " row_revision = row_revision + 1, updated_at = %s"
            " WHERE row_id = %s AND resource_id = %s",
            [(cells, timeutil.now(), row_id, rid) for cells, _digest, row_id, rid in updates],
        )

    new_revision = int(
        await _cur_value(
            conn, f"SELECT draft_revision FROM {DRAFT_TABLE} WHERE resource_id = %s", (str(rid),)
        )
        or current_revision + 1
    )
    rows_after = await _load_all_rows(conn, rid)
    row_count = len(rows_after)
    await audit_service.record_for(
        db=None,
        user=user,
        action="修改字典结构",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "resource_id": str(rid),
        "schema": schema,
        "unique_key": key_ids,
        "codec_version": int(schema.get("codec_version") or codec.FORMAT_VERSION),
        "draft_revision": new_revision,
        "row_count": row_count,
        "schema_hash": schema_digest(schema, key_ids),
        "content_hash": content_digest(
            schema, key_ids, [(str(item["row_id"]), item.get("cells_json") or {}) for item in rows_after]
        ),
        "validation_report": {
            "ok": True,
            "row_count": row_count,
            "checks": [
                {"name": "schema", "ok": True},
                {"name": "unique_key", "ok": True},
                {"name": "rows", "ok": True},
            ],
            "errors": [],
            "errors_truncated": False,
        },
    }


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/draft/rows
# --------------------------------------------------------------------------- #
async def list_draft_rows(
    db: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    *,
    cursor: Any = None,
    limit: Any = None,
    draft_revision: Any = None,
) -> dict[str, Any]:
    """keyset 分页：游标含 `draft_revision`，草稿一变旧游标立即 409。"""
    found = await _visible_resource(db, user, rid)
    _ensure_manual(found)
    sources_service.assert_data_access(user)
    schema, key_ids, current_revision = await _draft_state(db, rid)
    take = _limit_arg(limit)

    if draft_revision not in (None, ""):
        requested = _positive_int(
            int(draft_revision) if isinstance(draft_revision, str) and draft_revision.isdigit()
            else draft_revision,
            "draft_revision",
        )
        if requested != current_revision:
            raise ApiError(
                "dictionary.snapshot_stale",
                "字典草稿已变化，请重新取快照",
                data={"current": current_revision},
            )

    after: str | None = None
    if cursor not in (None, ""):
        payload = decode_cursor(cursor)
        if str(payload.get("r") or "") != str(rid):
            raise ApiError("dictionary.cursor_invalid", "游标不属于该资源")
        if int(payload.get("rev") or 0) != current_revision:
            raise ApiError(
                "dictionary.snapshot_stale",
                "字典草稿已变化，请重新取快照",
                data={"current": current_revision},
            )
        after = str(payload.get("a") or "") or None

    sql = (
        f"SELECT row_id, row_revision, cells_json FROM {ROW_TABLE} WHERE resource_id = %s"
    )
    params: list[Any] = [str(rid)]
    if after is not None:
        sql += " AND row_id > %s"
        params.append(after)
    sql += " ORDER BY row_id ASC LIMIT %s"
    params.append(take + 1)
    rows = await _db_rows(db, sql, tuple(params))
    has_more = len(rows) > take
    page = rows[:take]
    next_cursor = None
    if has_more and page:
        next_cursor = encode_cursor(
            {"r": str(rid), "rev": current_revision, "a": str(page[-1]["row_id"])}
        )
    return {
        "items": [
            {
                "row_id": str(item["row_id"]),
                "row_revision": int(item.get("row_revision") or 1),
                "cells": item.get("cells_json") or {},
            }
            for item in page
        ],
        "next_cursor": next_cursor,
        "has_more": has_more,
        "draft_revision": current_revision,
        "row_count": await _row_count(db, rid),
        "_schema": schema,
        "_unique_key": key_ids,
    }


# --------------------------------------------------------------------------- #
# 行的公共写路径
# --------------------------------------------------------------------------- #
async def _lock_writable_draft(
    conn: Any, user: Mapping[str, Any] | None, rid: str, body: Mapping[str, Any]
) -> tuple[int, dict[str, Any], list[str], int]:
    """写行前的公共前置：授权 + manual + 草稿行锁 + CAS。"""
    found = await _writable_resource(conn, user, rid)
    _ensure_manual(found)
    expected = _parse_expected(body)
    draft = await _cur_draft(conn, rid, lock=True)
    current_revision = int(draft.get("draft_revision") or 1)
    if expected != current_revision:
        raise ApiError(
            "dictionary.version_conflict",
            "字典草稿已被别人改过，请刷新后重试",
            data={"expected": expected, "current": current_revision},
        )
    schema = draft.get("schema_json")
    if not isinstance(schema, dict) or not schema.get("fields"):
        raise ApiError(
            "dictionary.validation_failed",
            "字典结构还没配置，请先用 PUT /resources/{rid}/draft 提交 schema",
            data={"errors": [_verr("schema_missing")], "truncated": False},
        )
    key_ids = [str(item) for item in (draft.get("unique_key_json") or []) if isinstance(item, str)]
    return current_revision, schema, key_ids, int(draft.get("draft_revision") or 1)


def _validate_batch(
    rows_raw: Any,
    schema: Mapping[str, Any],
    key_ids: Sequence[str],
    *,
    start_index: int = 0,
) -> tuple[list[dict[str, Any]], list[str | None], list[dict[str, Any]]]:
    """整批校验：任何一行不合格就整批拒绝（契约：「失败不改任何东西」）。"""
    if not isinstance(rows_raw, list):
        raise bad_param("rows", "必须是数组")
    prepared: list[dict[str, Any]] = []
    hashes: list[str | None] = []
    errors: list[dict[str, Any]] = []
    seen: dict[str, int] = {}
    for offset, item in enumerate(rows_raw):
        index = start_index + offset
        if not isinstance(item, dict):
            errors.append(_verr("row_invalid", row_index=index))
            continue
        cells = item.get("cells")
        canonical, row_errors = validate_cells(
            schema, cells, key_ids, row_id=None, row_index=index, fill_defaults=True
        )
        if row_errors:
            errors.extend(row_errors)
            continue
        digest = key_hash(schema, key_ids, canonical)
        if digest is not None:
            if digest in seen:
                # 批内重复：属于「提交内容自身不合格」→ 422（库内已有的冲突走 409）。
                # 定位到「这一行」：重复的是键组合，指不出单一字段；原来的
                # `conflicts_with_row_index` 超出四键白名单，一并去掉（D-149）。
                errors.append(_verr("duplicate_key", row_index=index))
                continue
            seen[digest] = index
        prepared.append(canonical)
        hashes.append(digest)
    return prepared, hashes, errors


async def _insert_rows(
    conn: Any, rid: str, prepared: Sequence[Mapping[str, Any]], hashes: Sequence[str | None]
) -> list[dict[str, Any]]:
    stamp = timeutil.now()
    records: list[tuple[Any, ...]] = []
    items: list[dict[str, Any]] = []
    for cells, digest in zip(prepared, hashes):
        row_id = ids.new_id("row")
        records.append((str(rid), row_id, Jsonb(dict(cells)), digest, stamp, stamp))
        items.append({"row_id": row_id, "row_revision": 1, "cells": dict(cells)})
    if records:
        try:
            await _cur_executemany(
                conn,
                f"INSERT INTO {ROW_TABLE} (resource_id, row_id, cells_json, row_revision,"
                " unique_key_hash, created_at, updated_at)"
                " VALUES (%s, %s, %s, 1, %s, %s, %s)",
                records,
            )
        except pg_errors.UniqueViolation:
            raise ApiError(
                "dictionary.row_conflict",
                "唯一键与草稿里已有行冲突（整批未写入）",
            ) from None
    return items


async def _bump_draft(conn: Any, rid: str, *, user: Mapping[str, Any] | None) -> int:
    """一次成功的 schema/行变更 → `draft_revision` 恰好 +1（契约 §9.10.2 末段）。"""
    value = await _cur_value(
        conn,
        f"UPDATE {DRAFT_TABLE} SET draft_revision = draft_revision + 1, updated_by = %s,"
        " updated_at = %s WHERE resource_id = %s RETURNING draft_revision",
        (str((user or {}).get("id") or ""), timeutil.now(), str(rid)),
    )
    return int(value or 0)


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/{rid}/draft/rows
# --------------------------------------------------------------------------- #
async def add_draft_rows(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    body = body or {}
    _current, schema, key_ids, _rev = await _lock_writable_draft(conn, user, rid, body)
    rows_raw = body.get("rows")
    if not isinstance(rows_raw, list) or not rows_raw:
        raise bad_param("rows", "必须是 1 到 200 行的数组")
    if len(rows_raw) > ROWS_MAX_BATCH:
        raise bad_param("rows", f"单批最多 {ROWS_MAX_BATCH} 行")
    prepared, hashes, errors = _validate_batch(rows_raw, schema, key_ids)
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "字典内容校验失败（整批未写入；错误只给行号/字段/规则，不回显值）",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )
    items = await _insert_rows(conn, rid, prepared, hashes)
    revision = await _bump_draft(conn, rid, user=user)
    await audit_service.record_for(
        db=None,
        user=user,
        action="新增字典行",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    return 201, {
        "items": items,
        "draft_revision": revision,
        "row_count": await _cur_row_count(conn, rid),
    }


# --------------------------------------------------------------------------- #
# §9.10.2 PATCH /resources/{rid}/draft/rows/{row_id}
# --------------------------------------------------------------------------- #
async def patch_draft_row(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    row_id: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """PATCH：未出现的字段保持原值；无隐式 trim / 无空串转 NULL / 无类型猜测。"""
    body = body or {}
    _current, schema, key_ids, _rev = await _lock_writable_draft(conn, user, rid, body)
    expected_row = _positive_int(body.get("expected_row_revision"), "expected_row_revision")
    patch = body.get("cells")
    if not isinstance(patch, dict):
        raise bad_param("cells", "必须是对象（field_id → 值）")

    existing = await _cur_one(
        conn,
        f"SELECT row_id, row_revision, cells_json FROM {ROW_TABLE}"
        " WHERE resource_id = %s AND row_id = %s FOR UPDATE",
        (str(rid), str(row_id)),
    )
    if existing is None:
        raise ApiError("dictionary.row_not_found", "草稿里没有这一行")
    if int(existing.get("row_revision") or 1) != expected_row:
        raise ApiError(
            "dictionary.row_conflict",
            "这一行已被别人改过，请刷新后重试",
            data={"expected_row_revision": expected_row,
                  "current_row_revision": int(existing.get("row_revision") or 1)},
        )

    stored = existing.get("cells_json") or {}
    if not isinstance(stored, dict):
        stored = {}
    merged = dict(stored)
    merged.update(patch)
    canonical, errors = validate_cells(
        schema, merged, key_ids, row_id=str(row_id), fill_defaults=False
    )
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "字典内容校验失败（该行未修改）",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )
    digest = key_hash(schema, key_ids, canonical)
    try:
        updated = await _cur_one(
            conn,
            f"UPDATE {ROW_TABLE} SET cells_json = %s, unique_key_hash = %s,"
            " row_revision = row_revision + 1, updated_at = %s"
            " WHERE resource_id = %s AND row_id = %s RETURNING row_revision",
            (Jsonb(canonical), digest, timeutil.now(), str(rid), str(row_id)),
        )
    except pg_errors.UniqueViolation:
        raise ApiError("dictionary.row_conflict", "唯一键与草稿里其他行冲突") from None
    if updated is None:
        raise ApiError("dictionary.row_not_found", "草稿里没有这一行")

    revision = await _bump_draft(conn, rid, user=user)
    await audit_service.record_for(
        db=None,
        user=user,
        action="修改字典行",
        target=f"resource:{rid}/row:{row_id}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "row_id": str(row_id),
        "row_revision": int(updated.get("row_revision") or 1),
        "cells": canonical,
        "draft_revision": revision,
    }


# --------------------------------------------------------------------------- #
# §9.10.2 DELETE /resources/{rid}/draft/rows/{row_id}
# --------------------------------------------------------------------------- #
async def delete_draft_row(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    row_id: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """删除一行：并发删除**不静默放过**（行不存在 404、版本不符 409）。"""
    body = body or {}
    _current, _schema, _key_ids, _rev = await _lock_writable_draft(conn, user, rid, body)
    expected_row = _positive_int(body.get("expected_row_revision"), "expected_row_revision")
    existing = await _cur_one(
        conn,
        f"SELECT row_revision FROM {ROW_TABLE} WHERE resource_id = %s AND row_id = %s FOR UPDATE",
        (str(rid), str(row_id)),
    )
    if existing is None:
        raise ApiError("dictionary.row_not_found", "草稿里没有这一行")
    if int(existing.get("row_revision") or 1) != expected_row:
        raise ApiError(
            "dictionary.row_conflict",
            "这一行已被别人改过，请刷新后重试",
            data={"expected_row_revision": expected_row,
                  "current_row_revision": int(existing.get("row_revision") or 1)},
        )
    deleted = await _cur_value(
        conn,
        f"DELETE FROM {ROW_TABLE} WHERE resource_id = %s AND row_id = %s RETURNING row_id",
        (str(rid), str(row_id)),
    )
    if not deleted:
        raise ApiError("dictionary.row_not_found", "草稿里没有这一行")
    revision = await _bump_draft(conn, rid, user=user)
    await audit_service.record_for(
        db=None,
        user=user,
        action="删除字典行",
        target=f"resource:{rid}/row:{row_id}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "deleted_row_id": str(row_id),
        "draft_revision": revision,
        "row_count": await _cur_row_count(conn, rid),
    }


# --------------------------------------------------------------------------- #
# 校验（validate / publish / import 共用）
# --------------------------------------------------------------------------- #
def _whole_table_check(
    schema: Mapping[str, Any] | None,
    key_ids: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    *,
    require_key: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """整表校验 → `(errors, report)`；错误里**只有行号/字段/规则，没有值**。"""
    errors: list[dict[str, Any]] = []
    report: dict[str, Any] = {"checks": []}
    if not isinstance(schema, dict) or not schema.get("fields"):
        errors.append(_verr("schema_missing"))
        report["checks"].append({"name": "schema", "ok": False})
        return errors, report
    report["checks"].append({"name": "schema", "ok": True})
    if require_key and not key_ids:
        errors.append(_verr("unique_key_required"))
        report["checks"].append({"name": "unique_key", "ok": False})
    else:
        report["checks"].append({"name": "unique_key", "ok": True})

    seen: dict[str, str] = {}
    row_errors = 0
    for index, item in enumerate(rows):
        row_id = str(item.get("row_id") or "")
        cells = item.get("cells_json") if "cells_json" in item else item.get("cells")
        canonical, item_errors = validate_cells(
            schema, cells, key_ids, row_id=row_id or None, row_index=index, fill_defaults=True
        )
        if item_errors:
            row_errors += len(item_errors)
            errors.extend(item_errors)
            continue
        digest = key_hash(schema, key_ids, canonical)
        if digest is not None:
            if digest in seen:
                row_errors += 1
                errors.append(_verr("duplicate_key", row_id=row_id or None, row_index=index))
                continue
            seen[digest] = row_id
    report["checks"].append({"name": "rows", "ok": row_errors == 0})
    report["checks"].append({"name": "unique_key_values", "ok": row_errors == 0})
    return errors, report


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/{rid}/draft/validate
# --------------------------------------------------------------------------- #
async def validate_draft(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """只出校验报告，**不发布**（契约 §9.10.2 validate）。"""
    body = body or {}
    found = await _writable_resource(conn, user, rid)
    _ensure_manual(found)
    expected = _parse_expected(body)
    draft = await _cur_draft(conn, rid, lock=True)
    current_revision = int(draft.get("draft_revision") or 1)
    if expected != current_revision:
        raise ApiError(
            "dictionary.version_conflict",
            "字典草稿已被别人改过，请刷新后重试",
            data={"expected": expected, "current": current_revision},
        )
    schema = draft.get("schema_json")
    key_ids = [str(item) for item in (draft.get("unique_key_json") or []) if isinstance(item, str)]
    rows = await _load_all_rows(conn, rid)
    errors, report = _whole_table_check(schema, key_ids, rows)
    truncated = len(errors) > MAX_VALIDATION_ERRORS
    await audit_service.record_for(
        db=None,
        user=user,
        action="校验字典草稿",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "ok": not errors,
        "resource_id": str(rid),
        "draft_revision": current_revision,
        "schema_hash": schema_digest(schema, key_ids),
        "content_hash": content_digest(
            schema, key_ids, [(str(item["row_id"]), item.get("cells_json") or {}) for item in rows]
        ),
        "row_count": len(rows),
        "checks": report["checks"],
        "errors": errors[:MAX_VALIDATION_ERRORS],
        "errors_truncated": truncated,
    }


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/{rid}/draft/import
# --------------------------------------------------------------------------- #
async def import_draft(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    raw_size: int = 0,
    ip: str | None = None,
    file_payload: bytes | None = None,
) -> tuple[int, dict[str, Any]]:
    """导入人工表：JSON `rows` 或 CSV/XLSX 文件（契约 §9.10.2）。

    - 两条入口共用「≤10000 行 ✅ / 整批原子写」；字节上限按入口分流：JSON `rows`
      ≤8 MiB（请求体），multipart 文件 ≤64 MiB（契约 §9.10.2）；
    - 文件入口由 handler 把 multipart 的 `file` 字节传进来，`options` 放在 `body`：
      `format` 必填（**不按扩展名猜格式**）、`column_mapping`、`cell_encoding`、`sheet`；
    - 失败整批不写入：解析/映射失败发生在任何 DELETE/INSERT 之前。
    """
    body = body or {}
    from_file = file_payload is not None
    # 字节上限按入口分流（契约 §9.10.2）：文件入口是**文件字节** ≤64 MiB，JSON 入口
    # 仍是请求体 ≤8 MiB。混成一个常量会让 8–64 MiB 的合法 CSV/XLSX 被误判 413。
    size_limit = FILE_IMPORT_MAX_BYTES if from_file else IMPORT_MAX_BYTES
    if raw_size > size_limit:
        raise ApiError(
            "dictionary.import_too_large",
            f"导入请求体超过 {size_limit // (1024 * 1024)}MiB 上限",
            data={"bytes": raw_size, "max_bytes": size_limit},
        )

    file_format: str | None = None
    if from_file:
        file_format = str(body.get("format") or "").strip().lower()
        if file_format not in tabular.SUPPORTED_FORMATS:
            raise ApiError(
                "dictionary.format_unsupported",
                "只支持 CSV 或 XLSX 文件，请在 options.format 里声明格式（不按扩展名猜）",
                data={"supported": list(tabular.SUPPORTED_FORMATS)},
            )
        encoding = str(body.get("cell_encoding") or "dfc-text-v1")
        if encoding != "dfc-text-v1":
            raise ApiError(
                "dictionary.format_unsupported",
                "文件内容编码只支持 dfc-text-v1",
                data={"cell_encoding": encoding},
            )
        if body.get("rows") not in (None, []):
            raise bad_param("rows", "文件导入时不能再带 rows")

    rows_raw = body.get("rows")
    if not from_file:
        if not isinstance(rows_raw, list):
            raise bad_param("rows", "必须是数组")
        if len(rows_raw) > IMPORT_MAX_ROWS:
            raise ApiError(
                "dictionary.import_too_large",
                f"导入行数超过 {IMPORT_MAX_ROWS} 行上限",
                data={"rows": len(rows_raw), "max_rows": IMPORT_MAX_ROWS},
            )

    mode = str(body.get("mode") or "").strip().lower()
    if mode not in ("append", "replace"):
        raise bad_param("mode", "必须是 append 或 replace")
    # 二次确认必须在任何写入之前判：`replace` 会清空现有草稿行。
    if mode == "replace" and body.get("confirm_replace") is not True:
        raise ApiError(
            "dictionary.replace_confirm",
            "整表替换会清空现有草稿行，需要 confirm_replace=true 二次确认",
            data={"current_rows": None},
        )

    _current, schema, key_ids, _rev = await _lock_writable_draft(conn, user, rid, body)

    declared_hash = body.get("schema_hash")
    if declared_hash not in (None, ""):
        if not isinstance(declared_hash, str):
            raise bad_param("schema_hash", "必须是字符串")
        if declared_hash != schema_digest(schema, key_ids):
            raise ApiError(
                "dictionary.version_conflict",
                "导入依据的字典结构与当前草稿不一致，请重新读取草稿后再导入",
                data={"current_schema_hash": schema_digest(schema, key_ids)},
            )

    if from_file:
        rows_raw = _file_rows(body, schema, str(file_format), file_payload or b"")

    prepared, hashes, errors = _validate_batch(rows_raw, schema, key_ids)
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "导入内容校验失败（整批未写入；不回显值）",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )

    if mode == "replace":
        # 批内已确认无重复键；先审清空再插入，仍在同一事务里。
        await conn.execute(f"DELETE FROM {ROW_TABLE} WHERE resource_id = %s", (str(rid),))
    items = await _insert_rows(conn, rid, prepared, hashes)
    revision = await _bump_draft(conn, rid, user=user)
    rows_after = await _load_all_rows(conn, rid)
    await audit_service.record_for(
        db=None,
        user=user,
        action="导入字典草稿",
        target=f"resource:{rid}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "imported_rows": len(items),
        "draft_revision": revision,
        "row_count": len(rows_after),
        "content_hash": content_digest(
            schema, key_ids, [(str(item["row_id"]), item.get("cells_json") or {}) for item in rows_after]
        ),
    }


def _tabular_error(exc: "tabular.TabularError", *, importing: bool) -> ApiError:
    """`TabularError` → 客户可见错误（不带字段名/堆栈，契约 §5 文案口径）。"""
    if exc.kind == "unsupported":
        return ApiError("dictionary.format_unsupported", exc.message)
    if exc.kind == "too_large":
        # D-136：导入预算（解压量/压缩比/列数/单元格/内存/时长/暂存盘/并发）超限一律 413，
        # `exc.message` 已是「为什么 + 怎么办」的客户话术（§5：不带字段名、错误码、裸容量单位）。
        limit = getattr(exc, "limit", "") or ""
        data: dict[str, Any] = {"max_bytes": IMPORT_MAX_BYTES, "max_rows": IMPORT_MAX_ROWS}
        if limit:
            data["limit"] = limit
        return ApiError(
            "dictionary.import_too_large" if importing else "dictionary.export_too_large",
            exc.message,
            data=data,
        )
    if exc.kind == "mapping_required":
        # 契约 :1551 要求显式一一映射；不用 bad_param 是因为它会回显字段名（§5 禁）。
        # D-149：`data` 统一成 `{"errors": [...], "truncated": bool}`，原来的 `reason`
        # 键不在白名单里，改为 `column_mapping_required` 这条 rule。
        return ApiError(
            "dictionary.validation_failed",
            "这份数据还没有配置列对应关系，请先逐列指定",
            data={"errors": [_verr("column_mapping_required")], "truncated": False},
        )
    if exc.kind == "invalid":
        return ApiError(
            "dictionary.validation_failed",
            exc.message,
            data={"errors": [_verr("format_invalid")], "truncated": False},
        )
    return ApiError("dictionary.validation_failed", exc.message)


def _file_rows(
    body: Mapping[str, Any],
    schema: Mapping[str, Any],
    file_format: str,
    payload: bytes,
) -> list[dict[str, Any]]:
    """CSV/XLSX → `[{cells: {field_id: value}}]`，按显式 `column_mapping` 认列。

    契约 :1551：`column_mapping` 是「文件列名 → 稳定 field_id」的一一映射，未映射列
    拒绝；这里不按列名/显示名/顺序推断列，缺映射直接拒（见 `tabular.column_fields`）。
    """
    raw_mapping = body.get("column_mapping")
    if raw_mapping is not None and not isinstance(raw_mapping, Mapping):
        raise bad_param("column_mapping", "必须是对象（文件列名 → 字段标识）")
    sheet = body.get("sheet")
    if sheet is not None and not isinstance(sheet, str):
        raise bad_param("sheet", "必须是字符串")
    try:
        if file_format == "csv":
            headers, matrix = tabular.parse_csv(payload, limit_bytes=FILE_IMPORT_MAX_BYTES)
        else:
            # 审计 Q02：工作簿必须和「上传建字典」走同一个安全体检（公式/错误单元格/
            # 宏/外链/合并单元格），否则草稿导入会成为绕过 `inspect_xlsx_security` 的
            # 后门（`data_only=True` 只会在有缓存值时把公式读成结果）。
            title = tabular.inspect_xlsx_security(payload, sheet=sheet or None)
            headers, matrix = tabular.parse_xlsx(
                payload, limit_bytes=FILE_IMPORT_MAX_BYTES, sheet=title
            )
        columns = tabular.column_fields(headers, schema, raw_mapping)
    except tabular.TabularError as exc:
        raise _tabular_error(exc, importing=True) from None
    if len(matrix) > IMPORT_MAX_ROWS:
        raise ApiError(
            "dictionary.import_too_large",
            f"导入行数超过 {IMPORT_MAX_ROWS} 行上限",
            data={"rows": len(matrix), "max_rows": IMPORT_MAX_ROWS},
        )
    # 审计 Q04：行宽不齐必须整份拒绝——旧实现给短行补 MISSING、静默丢弃长行多出的
    # 单元格，客户会以为整行都进了草稿（契约 :1731「不自动改名、补列或丢行」）。
    width = len(columns)
    mismatched = [
        _verr("row_width_mismatch", row_index=index + 2)
        for index, raw_row in enumerate(matrix)
        if len(raw_row) != width
    ]
    if mismatched:
        raise _file_error("每行的列数必须与表头一致（不自动补列、不丢整行）", mismatched)
    fields = {
        str(item.get("field_id")): item
        for item in (schema.get("fields") or [])
        if isinstance(item, dict)
    }
    rows: list[dict[str, Any]] = []
    for index, raw_row in enumerate(matrix):
        cells: dict[str, Any] = {}
        for position, field_id in enumerate(columns):
            if field_id is None:
                continue
            raw_cell = raw_row[position] if position < len(raw_row) else tabular.MISSING
            try:
                state, value = tabular.decode_cell(fields[field_id], raw_cell)
            except tabular.TabularError as exc:
                raise ApiError(
                    "dictionary.validation_failed",
                    exc.message,
                    data={
                        "errors": [
                            _verr("cell_invalid", row_index=index, field_id=field_id)
                        ],
                        "truncated": False,
                    },
                ) from None
            if state == "missing":
                continue
            cells[field_id] = value
        rows.append({"cells": cells})
    return rows


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/draft/export
# --------------------------------------------------------------------------- #
async def export_draft(
    db: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    *,
    draft_revision: Any = None,
    cursor: Any = None,
    limit: Any = None,
    export_format: Any = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """导出人工表草稿（契约 §9.10.2）：默认 JSON 分页，`format=csv|xlsx` 出整份附件。

    - 两条路径都先钉死 `draft_revision`（陈旧 → 409 `dictionary.snapshot_stale`）；
    - 文件格式**不接受 `cursor`/`limit`**（它们只属于 JSON 分页），
      整份导出 ≤10000 行且 ≤8MiB，超限报错而不截断；
    - 永不返回内部 pickle 或存储路径。
    """
    found = await _visible_resource(db, user, rid)
    _ensure_manual(found)
    sources_service.assert_data_access(user)

    file_format = str(export_format or "").strip().lower() or "json"
    if file_format not in ("json",) + tuple(tabular.SUPPORTED_FORMATS):
        raise ApiError(
            "dictionary.format_unsupported",
            "导出格式只支持 JSON、CSV 或 XLSX",
            data={"format": file_format, "supported": ["json", *tabular.SUPPORTED_FORMATS]},
        )
    if file_format != "json":
        if cursor not in (None, ""):
            raise bad_param("cursor", "文件导出是一次性整份导出，不接受分页游标")
        if limit not in (None, ""):
            raise bad_param("limit", "文件导出是一次性整份导出，不接受分页条数")

    if draft_revision in (None, ""):
        raise bad_param("draft_revision", "必须显式指定要导出的草稿版本（契约要求固定快照）")
    raw_revision = draft_revision
    if isinstance(raw_revision, str):
        if not raw_revision.isdigit():
            raise bad_param("draft_revision", "必须是正整数")
        raw_revision = int(raw_revision)
    requested = _positive_int(raw_revision, "draft_revision")

    schema, key_ids, current_revision = await _draft_state(db, rid)
    if requested != current_revision:
        raise ApiError(
            "dictionary.snapshot_stale",
            "字典草稿已变化，请重新取快照",
            data={"current": current_revision},
        )

    if file_format != "json":
        all_rows = await _db_rows(
            db,
            f"SELECT row_id, cells_json FROM {ROW_TABLE} WHERE resource_id = %s ORDER BY row_id ASC",
            (str(rid),),
        )
        if len(all_rows) > IMPORT_MAX_ROWS:
            raise ApiError(
                "dictionary.export_too_large",
                f"草稿超过 {IMPORT_MAX_ROWS} 行，文件导出只支持整份导出；请改用 JSON 分页导出",
                data={"rows": len(all_rows), "max_rows": IMPORT_MAX_ROWS},
            )
        # 文件导出按 schema 字段名生成表头，行内容走 dfc-text-v1 编码。
        try:
            if file_format == "csv":
                body_bytes = tabular.build_csv(
                    schema, [item.get("cells_json") or {} for item in all_rows]
                )
                content_type = "text/csv; charset=utf-8"
            else:
                body_bytes = tabular.build_xlsx(
                    schema,
                    [item.get("cells_json") or {} for item in all_rows],
                    unique_key=key_ids,
                    resource_name=str(found.get("name") or ""),
                )
                content_type = (
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                )
        except tabular.TabularError as exc:
            raise _tabular_error(exc, importing=False) from None
        if len(body_bytes) > IMPORT_MAX_BYTES:
            raise ApiError(
                "dictionary.export_too_large",
                f"导出的文件超过 {IMPORT_MAX_BYTES // (1024 * 1024)}MiB 上限；请改用 JSON 分页导出",
                data={"bytes": len(body_bytes), "max_bytes": IMPORT_MAX_BYTES},
            )
        # 生成完成后再核一次修订：期间有人改草稿就不能把旧快照当当前发出去。
        _, _, settled_revision = await _draft_state(db, rid)
        if settled_revision != current_revision:
            raise ApiError(
                "dictionary.snapshot_stale",
                "字典草稿已变化，请重新取快照",
                data={"current": settled_revision},
            )
        async with db.transaction() as conn:
            await audit_service.record_for(
                db=None,
                user=user,
                action="导出字典草稿",
                target=f"resource:{rid}",
                ip=ip,
                conn=conn,
            )
        filename = f"{_filename_stem(str(found.get("name") or "resource"))}-r{current_revision}.{file_format}"
        return {
            "attachment": True,
            "body": body_bytes,
            "content_type": content_type,
            "filename": filename,
            "format": file_format,
            "draft_revision": current_revision,
            "row_count": len(all_rows),
        }

    take = _limit_arg(limit)
    after: str | None = None
    if cursor not in (None, ""):
        payload = decode_cursor(cursor)
        if str(payload.get("r") or "") != str(rid):
            raise ApiError("dictionary.cursor_invalid", "游标不属于该资源")
        if int(payload.get("rev") or 0) != current_revision:
            raise ApiError("dictionary.snapshot_stale", "字典草稿已变化，请重新取快照")
        after = str(payload.get("a") or "") or None

    sql = f"SELECT row_id, row_revision, cells_json FROM {ROW_TABLE} WHERE resource_id = %s"
    params: list[Any] = [str(rid)]
    if after is not None:
        sql += " AND row_id > %s"
        params.append(after)
    sql += " ORDER BY row_id ASC LIMIT %s"
    params.append(take + 1)
    rows = await _db_rows(db, sql, tuple(params))
    has_more = len(rows) > take
    page = rows[:take]
    all_rows = await _db_rows(
        db,
        f"SELECT row_id, cells_json FROM {ROW_TABLE} WHERE resource_id = %s ORDER BY row_id ASC",
        (str(rid),),
    )
    next_cursor = None
    if has_more and page:
        next_cursor = encode_cursor(
            {"r": str(rid), "rev": current_revision, "a": str(page[-1]["row_id"])}
        )
    # 导出是有审计义务的读操作（契约 §9.10.2：「限速并审计」）。
    async with db.transaction() as conn:
        await audit_service.record_for(
            db=None,
            user=user,
            action="导出字典草稿",
            target=f"resource:{rid}",
            ip=ip,
            conn=conn,
        )
    return {
        "attachment": False,
        "resource_id": str(rid),
        "schema": schema,
        "unique_key": key_ids,
        "codec_version": (schema or {}).get("codec_version", codec.FORMAT_VERSION),
        "draft_revision": current_revision,
        "items": [
            {
                "row_id": str(item["row_id"]),
                "row_revision": int(item.get("row_revision") or 1),
                "cells": item.get("cells_json") or {},
            }
            for item in page
        ],
        "next_cursor": next_cursor,
        "has_more": has_more,
        "row_count": len(all_rows),
        "content_hash": content_digest(
            schema, key_ids, [(str(item["row_id"]), item.get("cells_json") or {}) for item in all_rows]
        ),
    }


def _filename_stem(name: str) -> str:
    """附件文件名：保留中英文与数字，其余替换为 `-`（避免头注入与非法字符）。"""
    cleaned = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff._-]+", "-", name).strip("-._")
    return cleaned[:60] or "resource"


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/{rid}/publish：来源型（upload/query）= 固定刷新回执
# --------------------------------------------------------------------------- #
def _parse_source_expected(body: Mapping[str, Any]) -> int:
    """来源型发布的 CAS 前置：必须带 `expected_source_revision`（契约 §9.10.2）。"""
    raw = body.get("expected_source_revision")
    if isinstance(raw, bool) or raw is None:
        raise bad_param(
            "expected_source_revision",
            "缺少来源版本号，请填资源详情里当前的来源版本号（整数）",
        )
    if isinstance(raw, str):
        item = raw.strip()
        if not item.isdigit():
            raise bad_param("expected_source_revision", "必须是正整数")
        number = int(item, 10)
    elif isinstance(raw, int):
        number = raw
    else:
        raise bad_param("expected_source_revision", "必须是正整数")
    if number <= 0:
        raise bad_param("expected_source_revision", "必须是正整数")
    return number


async def _min_versions_keep(conn: Any) -> int:
    """保留版本数：`dfc_setting.resource_min_versions`（默认 10，区间 1..10000）。

    配置缺失/读不出来/超出区间时退回代码默认 `resource_store.KEEP_VERSIONS`——
    一条配置坏了不应该让裁剪停摆（版本只增不减）。设置服务 `get_int` 只接受
    `Database`（要 `fetch_one`），这里在事务的 conn 上用游标读同一行。
    """
    try:
        raw = await _cur_value(
            conn, "SELECT value FROM dfc_setting WHERE key = %s", ("resource_min_versions",)
        )
        if raw is None:
            return resource_store.KEEP_VERSIONS
        keep = int(str(raw).strip(), 10)
    except (ApiError, TypeError, ValueError):
        return resource_store.KEEP_VERSIONS
    if keep < 1 or keep > 10000:
        return resource_store.KEEP_VERSIONS
    return keep


async def _publish_refresh(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    found: Mapping[str, Any],
    body: Mapping[str, Any],
    *,
    note: str,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """upload/query 的「发布」= 锁定当前来源修订并开一条固定刷新回执（202）。

    契约 §9.10.2：这里**不读源、不分配版本**，只把来源契约（含 upload 的输入
    文件摘要）冻结进 `source_snapshot`；同一 `source_revision` 重放返回原
    `refresh_id`，已有未结束回执则 409 `resource.refresh_conflict`。真正的读取与
    定版由刷新执行侧完成后写回执终态（`dfc/runtime/resources/refresh.py`）。
    """
    expected = _parse_source_expected(body)
    current = int(found.get("source_revision") or 0)
    if current <= 0:
        raise ApiError("resource.source_invalid", "这个资源还没有来源，不能发起刷新")
    if not str(found.get("source_ds_id") or ""):
        raise ApiError("resource.source_invalid", "资源来源还没配置完，请先设置来源数据源")
    if expected != current:
        raise ApiError(
            "resource.version_conflict",
            "来源已经被改过，请重新读取资源详情后重试",
            data={"expected": expected, "current": current},
        )
    schema, key_ids, _draft_revision = await _draft_state(conn, str(rid))
    frozen: dict[str, Any] = {
        "source_revision": current,
        "source": sources_service.source_view(found),
        "refresh_schedule": sources_service.schedule_view(found),
        "schema_digest": schema_digest(schema, key_ids),
        "note": note,
    }
    # 冻结数据源配置版本（审计 §10 Q06）：`source_revision` 只覆盖源与计划，不覆盖
    # 数据源的连接/凭据。执行侧要能判「回执开出后有人改了连接或口令」，所以这里连
    # `dfc_datasource.revision` 一起冻（每次数据源编辑都会 +1，见
    # `dfc/services/meta/datasource.py` 的 UPDATE … revision = COALESCE(revision,0)+1）。
    ds_line = await _cur_one(
        conn, "SELECT revision FROM dfc_datasource WHERE id = %s", (str(found.get("source_ds_id") or ""),)
    )
    if ds_line is not None:
        frozen["datasource_revision"] = int(ds_line.get("revision") or 0)
    if str(found.get("source_kind") or "") == "upload":
        input_id = str((frozen["source"] or {}).get("input_id") or "")
        if input_id:
            line = await _cur_one(
                conn, "SELECT sha256 FROM dfc_file_input WHERE id = %s", (input_id,)
            )
            if line is not None:
                frozen["input_sha256"] = str(line.get("sha256") or "")
    row, created = await receipts_service.open_receipt(
        conn,
        resource_id=str(rid),
        source_revision=current,
        trigger="manual",
        source_snapshot=frozen,
        request_sha256=jsonx.canonical_digest(frozen),
        refresh_id=ids.new_id("rf"),
        requested_by=str((user or {}).get("id") or ""),
        permission_revision=await perm.current_revision(conn),
    )
    if created:
        await audit_service.record_for(
            db=None,
            user=user,
            action="发起资源刷新",
            target=f"resource:{rid}/refresh:{row['id']}",
            ip=ip,
            conn=conn,
        )
    return 202, receipts_service.receipt_payload(row)


# --------------------------------------------------------------------------- #
# §9.10.2 POST /resources/{rid}/publish
# --------------------------------------------------------------------------- #
async def publish_resource(
    conn: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    body: Mapping[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """发布：manual 把草稿固化成不可变版本（201）；upload/query 建刷新回执（202）。

    manual 分支：锁草稿 → 整表校验 → 规范序列化 → 插版本（冻结唯一键/编解码
    版本/schema 摘要/备注）→ 改 current 指针 → 按 `resource_min_versions`
    裁剪旧版本 → 审计，同一事务。内容与键都相同则复用当前版本（相同键返回
    原 version，不重复分配版本号）。
    """
    body = body or {}
    found = await _writable_resource(conn, user, rid)
    note = _text(body.get("note"), field="note", max_length=MAX_REMARK_LENGTH, required=False)
    if str(found.get("source_kind") or "") != MANUAL_SOURCE_KIND:
        return await _publish_refresh(conn, user, rid, found, body, note=note, ip=ip)

    expected = _parse_expected(body)

    draft = await _cur_draft(conn, rid, lock=True)
    current_revision = int(draft.get("draft_revision") or 1)
    if expected != current_revision:
        raise ApiError(
            "dictionary.version_conflict",
            "字典草稿已被别人改过，请刷新后重试",
            data={"expected": expected, "current": current_revision},
        )
    schema = draft.get("schema_json")
    key_ids = [str(item) for item in (draft.get("unique_key_json") or []) if isinstance(item, str)]
    rows = await _load_all_rows(conn, rid)
    errors, _report = _whole_table_check(schema, key_ids, rows, require_key=True)
    if errors:
        raise ApiError(
            "dictionary.validation_failed",
            "发布前的整表校验失败（未生成版本）",
            data={"errors": errors[:MAX_VALIDATION_ERRORS],
                  "truncated": len(errors) > MAX_VALIDATION_ERRORS},
        )

    # 版本 payload 用**显示名**做键（`dfc_resource_version.columns` 存的就是列名 JSON 数组，
    # 下游 connector/执行侧按列名读），但 `field_id` 仍是草稿侧的唯一身份。
    order = [str(field["field_id"]) for field in schema["fields"]]
    names = [str(field["name"]) for field in schema["fields"]]
    canonical_rows: list[dict[str, Any]] = []
    for item in rows:
        cells = item.get("cells_json") or {}
        canonical, row_errors = validate_cells(
            schema, cells, key_ids, row_id=str(item["row_id"]), fill_defaults=True
        )
        if row_errors:
            raise ApiError(
                "dictionary.validation_failed",
                "发布前的整表校验失败（未生成版本）",
                data={"errors": row_errors[:MAX_VALIDATION_ERRORS], "truncated": False},
            )
        canonical_rows.append({name: canonical.get(field_id) for field_id, name in zip(order, names)})

    snapshot = codec.pack(canonical_rows)
    digest = schema_digest(schema, key_ids)
    codec_version = int((schema or {}).get("codec_version", codec.FORMAT_VERSION))

    # 「相同键返回原 version」：内容哈希 + 唯一键 + schema 摘要相同就复用当前版本。
    # **备注不参与判定**（契约 §9.10.2）：备注只是说明文字，改一句备注就多出一个版本，
    # 会把版本号变成「改了几次说明」的计数器，也污染裁剪窗口。版本上的备注是冻结值，
    # 所以命中复用时回的是那个版本自己的备注，不是本次请求传的。
    current_id = str(found.get("current_version_id") or "")
    if current_id:
        current_row = await _cur_one(
            conn,
            "SELECT id, version_no, sha256, unique_key, codec_version, schema_digest,"
            f" note, created_at FROM {VERSION_TABLE} WHERE id = %s AND resource_id = %s",
            (current_id, str(rid)),
        )
        if current_row is not None:
            same = (
                str(current_row.get("sha256") or "") == snapshot.sha256
                and [str(item) for item in (current_row.get("unique_key") or [])] == key_ids
                and str(current_row.get("schema_digest") or "") == digest
            )
            if same:
                return 201, {
                    "resource_id": str(rid),
                    "resource_version_id": str(current_row["id"]),
                    "version_no": int(current_row.get("version_no") or 0),
                    "columns": names,
                    "unique_key": key_ids,
                    "row_count": int(snapshot.row_count),
                    "size": int(snapshot.size_bytes),
                    "sha256": snapshot.sha256,
                    "codec_version": int(current_row.get("codec_version") or codec_version),
                    "published_at": _ts_text(current_row.get("created_at")),
                    "current_version_id": str(current_row["id"]),
                    "draft_revision": current_revision,
                    "note": str(current_row.get("note") or ""),
                }

    version_no = int(
        await _cur_value(
            conn,
            f"SELECT COALESCE(MAX(version_no), 0) + 1 FROM {VERSION_TABLE} WHERE resource_id = %s",
            (str(rid),),
        )
        or 1
    )
    version_id = ids.new_id("rv")
    # D-092：created_at / last_checked_at 已是 TIMESTAMPTZ，写瞬时；对外仍在响应体里 fmt()。
    published_at = timeutil.utcnow()
    # D-215：版本行同时冻结「列定义契约 + 其摘要」与「来源/内容快照」（架构 :4225）。
    # 形态与定时刷新那条路径（dfc/runtime/resources/store.py 的版本 INSERT）逐字段一致
    # ——两处各写一套口径，同一张表就会出现两种 schema_contract，读侧无从判断谁可信。
    # 只放列名/摘要/行数/字节数，**不放连接串、口令、存储引用**（这列要能被审计带走）。
    schema_contract = {
        "columns": [str(item) for item in snapshot.columns],
        "schema_digest": str(digest or ""),
        "codec_version": int(codec_version),
    }
    source_snapshot = {
        "sha256": str(snapshot.sha256),
        "row_count": int(snapshot.row_count),
        "size_bytes": int(snapshot.size_bytes),
    }
    await conn.execute(
        f"INSERT INTO {VERSION_TABLE} (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_by, created_at, unique_key,"
        " codec_version, schema_digest, note, schema_contract, schema_sha256,"
        " source_snapshot)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            version_id,
            str(rid),
            version_no,
            snapshot.payload,
            snapshot.sha256,
            int(snapshot.size_bytes),
            int(snapshot.row_count),
            json.dumps(names, ensure_ascii=False),
            str((user or {}).get("id") or ""),
            published_at,
            Jsonb(list(key_ids)),
            codec_version,
            digest,
            note,
            Jsonb(schema_contract),
            jsonx.canonical_digest(schema_contract),
            Jsonb(source_snapshot),
        ),
    )
    updated = await _cur_one(
        conn,
        f"UPDATE {TABLE} SET current_version_id = %s, last_checked_at = %s,"
        " revision = revision + 1 WHERE id = %s AND deleted_at IS NULL RETURNING revision",
        (version_id, published_at, str(rid)),
    )
    if updated is None:
        raise ApiError("resource.not_found", "资源不存在")
    # 手工发布与定时刷新共用同一条裁剪路径（D-133）：保留
    # `resource_min_versions` 条，且绝不删刚发布的版本、当前指针与任何被 pin 的版本。
    await resource_store.prune_versions(
        conn, str(rid), keep=await _min_versions_keep(conn), keep_id=version_id
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="发布资源版本",
        target=f"resource:{rid}/version:{version_id}",
        ip=ip,
        conn=conn,
    )
    return 201, {
        "resource_id": str(rid),
        "resource_version_id": version_id,
        "version_no": version_no,
        "columns": names,
        "unique_key": key_ids,
        "row_count": int(snapshot.row_count),
        "size": int(snapshot.size_bytes),
        "sha256": snapshot.sha256,
        "codec_version": codec_version,
        "published_at": timeutil.fmt(published_at),
        "current_version_id": version_id,
        "draft_revision": current_revision,
        "note": note,
    }


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/versions
# --------------------------------------------------------------------------- #
def _columns_list(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    try:
        parsed = json.loads(str(raw or "[]"))
    except (TypeError, ValueError):
        return []
    return [str(item) for item in parsed] if isinstance(parsed, list) else []


async def _version_export_schema(
    db: Any, rid: str, columns: list[str], *, frozen_digest: Any = None
) -> dict[str, Any]:
    """版本行导出用的列定义：按版本的列序，整份决定显示名/类型从哪来。

    版本表只冻结列标识（`columns`）与 `schema_digest`，不冻结整套 schema。审计 Q04：
    旧实现对每个列标识各自去当前草稿找同标识字段，找到用草稿显示名、找不到用标识，
    于是草稿在发布后改名/删字段时，同一份文件里「新名」与「旧标识」混排。

    现行口径：草稿的 `schema_digest` 与版本冻结值一致才整份用草稿的显示名/类型
    （此时两者是同一份 schema 的两个副本，不是「用当前 draft」）；不一致、或版本没有
    冻结摘要（0046 之前的历史版本）时整份退回按标识出列，不改列序也不逐列挑拣。
    """
    schema: dict[str, Any] = {}
    keys: list[str] = []
    try:
        schema, keys, _rev = await _draft_state(db, rid)
    except ApiError:
        schema = {}
    if not str(frozen_digest or "") or schema_digest(schema, keys) != str(frozen_digest):
        schema = {}
    fields = [item for item in ((schema or {}).get("fields") or []) if isinstance(item, dict)]
    by_id = {str(item.get("field_id")): item for item in fields}
    ordered = [
        by_id.get(str(column)) or {"field_id": str(column), "name": str(column), "type": "string"}
        for column in columns
    ]
    return {"fields": ordered}


async def _version_row(db: Any, rid: str, vid: str, *, with_payload: bool = False) -> dict[str, Any]:
    columns = _VERSION_COLUMNS if not with_payload else _VERSION_COLUMNS + ", payload"
    found = await _db_one(
        db,
        f"SELECT {columns} FROM {VERSION_TABLE} WHERE id = %s AND resource_id = %s",
        (str(vid), str(rid)),
    )
    if found is None:
        raise ApiError("resource.version_not_found", "资源版本不存在")
    return found


async def list_versions(
    db: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    *,
    page: Any = None,
    size: Any = None,
) -> dict[str, Any]:
    await _visible_resource(db, user, rid)
    page_no, page_size = scope.page_args(page, size)
    total = int(
        await _db_value(
            db, f"SELECT count(*) FROM {VERSION_TABLE} WHERE resource_id = %s", (str(rid),)
        )
        or 0
    )
    rows = await _db_rows(
        db,
        f"SELECT {_VERSION_COLUMNS} FROM {VERSION_TABLE} WHERE resource_id = %s"
        " ORDER BY version_no DESC LIMIT %s OFFSET %s",
        (str(rid), page_size, (page_no - 1) * page_size),
    )
    items = [
        {
            "resource_version_id": str(item["id"]),
            "version_no": int(item.get("version_no") or 0),
            "sha256": str(item.get("sha256") or ""),
            "row_count": int(item.get("row_count") or 0),
            "size": int(item.get("size_bytes") or 0),
            "published_at": _ts_text(item.get("created_at")),
            # 0046 起版本表冻结发布时的 note；更早的版本没有该值，只能留空串（不伪造）。
            "note": str(item.get("note") or ""),
        }
        for item in rows
    ]
    return {"items": items, "total": total, "page": page_no, "size": page_size}


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/versions/{vid}
# --------------------------------------------------------------------------- #
async def get_version(
    db: Any, user: Mapping[str, Any] | None, rid: str, vid: str
) -> dict[str, Any]:
    await _visible_resource(db, user, rid)
    version = await _version_row(db, rid, vid)
    # 同上：引用汇总只有 `store.pins_of` 一份实现（它对句柄与裸 conn 都可用）。
    summary = await resource_store.pins_of(db, str(rid), version_id=str(vid))
    # 0046 起唯一键/编解码版本/备注在发布时冻结进版本行；更早的版本这些列是 NULL，
    # 只能回「未知」并显式标注来源，绝不拿当前草稿去冒充历史版本的键。
    frozen_keys = version.get("unique_key")
    if frozen_keys is None:
        unique_key: list[str] = []
        unique_key_source = "legacy"
    else:
        unique_key = [str(item) for item in (frozen_keys or []) if isinstance(item, str)]
        unique_key_source = "published"
    frozen_codec = version.get("codec_version")
    return {
        "resource_id": str(rid),
        "resource_version_id": str(version["id"]),
        "version_no": int(version.get("version_no") or 0),
        "columns": _columns_list(version.get("columns")),
        "unique_key": unique_key,
        "unique_key_source": unique_key_source,
        "codec_version": int(frozen_codec) if frozen_codec is not None else codec.FORMAT_VERSION,
        "sha256": str(version.get("sha256") or ""),
        "row_count": int(version.get("row_count") or 0),
        "size": int(version.get("size_bytes") or 0),
        "published_at": _ts_text(version.get("created_at")),
        "note": str(version.get("note") or ""),
        # 只给计数，不泄露模型/空间名称（契约 §9.10.2）。
        "pins_summary": summary,
    }


# --------------------------------------------------------------------------- #
# §9.10.2 GET /resources/{rid}/versions/{vid}/rows
# --------------------------------------------------------------------------- #
async def list_version_rows(
    db: Any,
    user: Mapping[str, Any] | None,
    rid: str,
    vid: str,
    *,
    cursor: Any = None,
    limit: Any = None,
    export_format: Any = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """不可变版本的行：游标绑定 `vid`，越界不截断类型化值。

    `format=csv|xlsx` 时整份导出为附件（契约 :1538/:1555）：拒绝 `cursor`/`limit`，
    行数与体积超限直接 413 而不截断——截断的「整份」会让客户以为数据就这么多。
    """
    found = await _visible_resource(db, user, rid)
    sources_service.assert_data_access(user)
    version = await _version_row(db, rid, vid, with_payload=True)
    file_format = str(export_format or "").strip().lower() or "json"
    if file_format not in ("json",) + tuple(tabular.SUPPORTED_FORMATS):
        raise ApiError(
            "dictionary.format_unsupported",
            "导出格式只支持 JSON、CSV 或 XLSX",
            data={"format": file_format, "supported": ["json", *tabular.SUPPORTED_FORMATS]},
        )
    if file_format != "json":
        if cursor not in (None, ""):
            raise bad_param("cursor", "文件导出是一次性整份导出，不接受分页游标")
        if limit not in (None, ""):
            raise bad_param("limit", "文件导出是一次性整份导出，不接受分页条数")

    take = _limit_arg(limit)
    start = 0
    if cursor not in (None, ""):
        payload = decode_cursor(cursor)
        if str(payload.get("r") or "") != str(rid) or str(payload.get("v") or "") != str(vid):
            raise ApiError("dictionary.cursor_invalid", "游标不属于该资源版本")
        try:
            start = int(payload.get("i") or 0)
        except (TypeError, ValueError):
            raise ApiError("dictionary.cursor_invalid", "游标内容不合法") from None
        if start < 0:
            raise ApiError("dictionary.cursor_invalid", "游标内容不合法")
    try:
        # §293 校验先行：存储里的字节与登记指纹/长度不一致说明被改过，必须硬失败，
        # 不能把它交给解码器撞运气。指纹与字节数属于运维细节，不进客户 message。
        resource_store.verify_payload_bytes(
            version.get("payload"),
            sha256=str(version.get("sha256") or ""),
            size_bytes=int(version.get("size_bytes") or 0),
            version_id=str(vid),
        )
    except resource_store.ResourceError:
        raise ApiError(
            "common.internal_error",
            "资源版本内容校验未通过（请重新发布该字典）",
        ) from None
    try:
        decoded = codec.decode(version.get("payload") or b"")
    except codec.ResourceWorksetError:
        # 能力不足与内容损坏必须分开报（架构 §3.2.3 / 测试与验收 C-RESOURCE-CODEC）：
        # 工作集超限时数据本身是好的，让用户「重新发布」只会白费一次发布。
        raise ApiError(
            "common.internal_error",
            "资源版本只读解析失败：当前解析/外排工作集超过本机实现上限",
        ) from None
    except Exception:  # noqa: BLE001 - 损坏的 payload 只可能是运维事故，回 503 太隐晦
        raise ApiError(
            "common.internal_error",
            "资源版本内容不可解码（请重新发布该字典）",
        ) from None
    columns = _columns_list(version.get("columns"))

    if file_format != "json":
        if len(decoded) > IMPORT_MAX_ROWS:
            raise ApiError(
                "dictionary.export_too_large",
                f"这个版本有 {len(decoded)} 行，文件导出只支持整份导出且不超过"
                f" {IMPORT_MAX_ROWS} 行；请改用 JSON 分页导出",
                data={"rows": len(decoded), "max_rows": IMPORT_MAX_ROWS},
            )
        schema = await _version_export_schema(
            db, rid, columns, frozen_digest=version.get("schema_digest")
        )
        try:
            if file_format == "csv":
                body_bytes = tabular.build_csv(schema, decoded)
                content_type = "text/csv; charset=utf-8"
            else:
                body_bytes = tabular.build_xlsx(
                    schema,
                    decoded,
                    unique_key=[
                        str(item) for item in (version.get("unique_key") or []) if isinstance(item, str)
                    ],
                    resource_name=str(found.get("name") or ""),
                )
                content_type = (
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                )
        except tabular.TabularError as exc:
            raise _tabular_error(exc, importing=False) from None
        if len(body_bytes) > IMPORT_MAX_BYTES:
            raise ApiError(
                "dictionary.export_too_large",
                f"导出的文件超过 {IMPORT_MAX_BYTES // (1024 * 1024)} 兆字节上限；请改用 JSON 分页导出",
                data={"bytes": len(body_bytes), "max_bytes": IMPORT_MAX_BYTES},
            )
        async with db.transaction() as conn:
            await audit_service.record_for(
                db=None,
                user=user,
                action="导出资源版本",
                target=f"resource:{rid}/version:{vid}",
                ip=ip,
                conn=conn,
            )
        return {
            "attachment": True,
            "body": body_bytes,
            "content_type": content_type,
            "filename": (
                f"{_filename_stem(str(found.get('name') or 'resource'))}"
                f"-v{int(version.get('version_no') or 0)}.{file_format}"
            ),
            "format": file_format,
            "resource_version_id": str(vid),
            "row_count": int(version.get("row_count") or len(decoded)),
            "sha256": str(version.get("sha256") or ""),
        }

    page = decoded[start : start + take]
    has_more = len(decoded) > start + take
    next_cursor = None
    if has_more:
        next_cursor = encode_cursor({"r": str(rid), "v": str(vid), "i": start + take})
    return {
        "resource_version_id": str(vid),
        "columns": columns,
        "items": page,
        "next_cursor": next_cursor,
        "has_more": has_more,
        "row_count": int(version.get("row_count") or len(decoded)),
        "sha256": str(version.get("sha256") or ""),
    }