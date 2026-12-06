"""`dfc-msgpack-rows-v1` 行载荷与 `dfc-row-schema-v1` 行 schema 契约（架构 §6.3.3）。

本模块是 §6.3.3「MessagePack 数据载荷冻结」的唯一实现点，供传输封块、摘要、
PREPARE/hash/size/发送/重投共用一份字节。**只有一种格式**：不接受 pickle、不接受
JSON 回落，不做 magic 嗅探，不提供任意对象钩子。合法载荷以外的字节一律按明确错误码
拒绝。

固定信封（数组，长度恒为 3）::

    ["dfc-msgpack-rows-v1", schema_hash(bin, 32 字节), rows(array of row-array)]

- 顶层、行、嵌套 object 一律是有序 **array**；map 一律拒绝（`rowschema.map_forbidden`）。
- 行内单元按冻结列序排列，不重复字段名；行数必须与 schema 列数一致（`rowschema.arity`）。
- `nil` 只表示显式 NULL；**missing** 只由扩展类型 `c7 00 01`（ext8 长度 0、type code 1）
  表示，解码后该键**省略**；其它扩展一律拒绝。
- 整数取最短形式；浮点一律 float64（`cb`），NaN 规范为 `0x7ff8000000000000`；
  字符串严格 UTF-8 且不归一化；decimal/时间先转**唯一规范文本**再编码为 str。
- 长度头一律最短形式；无压缩、无驻留引用、无尾随字节。

schema 摘要 `dfc-row-schema-v1`::

    S = {schema_version: 1, fields: [F...], unique_key: [field_id...],
         row_order: "frozen_ordinal", extra_fields: "reject"}
    schema_hash = SHA-256(JCS(S) 的 UTF-8 字节)     # RFC 8785，复用 dfc.common.jsonx

解码在**分配之前**核验：实际字节数、版本、schema 摘要绑定、长度头、剩余字节、
行列数、业务嵌套深度、累计元素数与解码工作集预算。
"""

from __future__ import annotations

import datetime as dt
import decimal as _decimal
import hashlib
import re
import struct
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

from dfc.common import jsonx

# --------------------------------------------------------------------------- #
# 常量（§6.3.3 唯一取值，不要在别处再写一份）
# --------------------------------------------------------------------------- #
#: 载荷格式版本。封块账里的 `encoding_version` 与信封第一个元素都用它。
ENVELOPE_VERSION = "dfc-msgpack-rows-v1"
#: 行 schema 文档版本（S 的 `schema_version`）。
ROW_SCHEMA_VERSION = 1
#: 行顺序合同：冻结列序（不是按键名排序）。
ROW_ORDER = "frozen_ordinal"
#: 额外字段策略：拒绝。
EXTRA_FIELDS = "reject"
#: decimal 值的文本编码契约。
DECIMAL_CODEC = "dfc-decimal-v1"
#: date/datetime 值的文本编码契约。
TEMPORAL_CODEC = "dfc-temporal-v1"
#: 既有 codec 的二进制规范表示标记（`{"$binary": ..., "bytes": n}`）。
BINARY_TYPE_MARK = "$binary"

#: 单块 payload 上限（**完整 payload 实际字节**，含版本、schema_hash 与数组头）。
MAX_PAYLOAD_BYTES = 8 * 1024 * 1024
#: 单块行数上限。
MAX_CHUNK_ROWS = 100_000
#: 业务嵌套深度上限（标量 0，每进一层 list/object 加 1）。
MAX_BUSINESS_DEPTH = 64
#: 信封包装层数：envelope → rows → 行数组。业务深度在此基础上另算。
WRAPPER_DEPTH = 3
#: 字段数上限（含嵌套 object 的成员），防止 schema 本身成为攻击面。
MAX_FIELD_COUNT = 4096
#: 解码工作集相对 payload 字节的放大倍数上限（嵌套 list/object 会放大）。
WORK_SET_FACTOR = 4

#: missing 的唯一字节表示：ext8、长度 0、type code 1。
MISSING_BYTES = b"\xc7\x00\x01"
#: NaN 的规范 float64 字节。
NAN_BYTES = b"\xcb\x7f\xf8\x00\x00\x00\x00\x00\x00"

_FLOAT64 = struct.Struct(">d")
_NIL = b"\xc0"
_TRUE = b"\xc3"
_FALSE = b"\xc2"


# --------------------------------------------------------------------------- #
# 错误
# --------------------------------------------------------------------------- #
class RowCodecError(ValueError):
    """行载荷/schema 不合约。`code` 是稳定的机器可读错误码。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - 直接透出 message
        return self.message


def _fail(code: str, message: str) -> RowCodecError:
    return RowCodecError(code, message)


# --------------------------------------------------------------------------- #
# 类型：封闭判别联合（每个分支的键精确必填，非本分支键一律拒绝）
# --------------------------------------------------------------------------- #
SCALAR_KINDS = ("int64", "float64", "decimal", "string", "bool", "binary", "date", "datetime")
STRUCT_KINDS = ("list", "object")
TYPE_KINDS = SCALAR_KINDS + STRUCT_KINDS

_TYPE_KEYS: dict[str, tuple[str, ...]] = {
    "int64": ("kind",),
    "float64": ("kind", "allow_nonfinite"),
    "decimal": ("kind", "precision", "scale", "value_codec"),
    "string": ("kind", "max_length"),
    "bool": ("kind",),
    "binary": ("kind",),
    "date": ("kind", "value_codec"),
    "datetime": ("kind", "semantics", "precision", "value_codec"),
    "list": ("kind", "element"),
    "object": ("kind", "fields"),
}

_FIELD_KEYS = ("field_id", "name", "nullable", "missing", "type")
_SCHEMA_KEYS = ("schema_version", "fields", "unique_key", "row_order", "extra_fields")


def _exact_keys(raw: Mapping[str, Any], keys: Sequence[str], what: str) -> None:
    present = set(raw.keys())
    expected = set(keys)
    if present == expected:
        return
    missing = sorted(expected - present)
    extra = sorted(present - expected)
    detail = []
    if missing:
        detail.append("缺少 " + "、".join(missing))
    if extra:
        detail.append("多出 " + "、".join(str(item) for item in extra))
    raise _fail("rowschema.schema_invalid", f"{what} 的键不合约（{'；'.join(detail)}）")


def _safe_int(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _fail("rowschema.schema_invalid", f"{what} 必须是整数")
    if abs(value) > jsonx.MAX_SAFE_INTEGER:
        raise _fail("rowschema.schema_invalid", f"{what} 超出 JCS 可互操作整数范围")
    return int(value)


def _strict_bool(value: Any, what: str) -> bool:
    if value is True or value is False:
        return value
    raise _fail("rowschema.schema_invalid", f"{what} 必须是严格布尔值（不能是 0/1 或字符串）")


def _non_empty_str(value: Any, what: str) -> str:
    if not isinstance(value, str) or not value:
        raise _fail("rowschema.schema_invalid", f"{what} 必须是非空字符串")
    return value


def normalise_type(raw: Any, *, _depth: int = 0) -> dict[str, Any]:
    """校验并规范化一个封闭类型描述；未知分支/多余键/非法参数一律拒绝。"""
    if not isinstance(raw, Mapping):
        raise _fail("rowschema.type_unsupported", "类型描述必须是对象")
    if _depth > MAX_BUSINESS_DEPTH:
        raise _fail("rowschema.depth", f"schema 类型嵌套超过 {MAX_BUSINESS_DEPTH} 层")
    kind = raw.get("kind")
    if not isinstance(kind, str) or kind not in TYPE_KINDS:
        raise _fail("rowschema.type_unsupported", f"未知类型分支 kind={kind!r}（§6.3.3 没有这个分支）")
    _exact_keys(raw, _TYPE_KEYS[kind], f"类型 {kind}")

    if kind in ("int64", "bool", "binary"):
        return {"kind": kind}
    if kind == "float64":
        allow = _strict_bool(raw["allow_nonfinite"], "float64.allow_nonfinite")
        return {"kind": kind, "allow_nonfinite": allow}
    if kind == "decimal":
        precision = _safe_int(raw["precision"], "decimal.precision")
        scale = _safe_int(raw["scale"], "decimal.scale")
        if precision <= 0:
            raise _fail("rowschema.schema_invalid", "decimal.precision 必须是正整数")
        if scale < 0 or scale > precision:
            raise _fail("rowschema.schema_invalid", "decimal.scale 必须在 0..precision 之间")
        if raw["value_codec"] != DECIMAL_CODEC:
            raise _fail("rowschema.schema_invalid", f"decimal.value_codec 必须是 {DECIMAL_CODEC}")
        return {"kind": kind, "precision": precision, "scale": scale, "value_codec": DECIMAL_CODEC}
    if kind == "string":
        limit = raw["max_length"]
        if limit is not None:
            limit = _safe_int(limit, "string.max_length")
            if limit <= 0:
                raise _fail("rowschema.schema_invalid", "string.max_length 必须是正整数或 null")
        return {"kind": kind, "max_length": limit}
    if kind == "date":
        if raw["value_codec"] != TEMPORAL_CODEC:
            raise _fail("rowschema.schema_invalid", f"date.value_codec 必须是 {TEMPORAL_CODEC}")
        return {"kind": kind, "value_codec": TEMPORAL_CODEC}
    if kind == "datetime":
        semantics = raw["semantics"]
        if semantics not in ("wall", "instant"):
            raise _fail("rowschema.schema_invalid", "datetime.semantics 只能是 wall 或 instant")
        precision = _safe_int(raw["precision"], "datetime.precision")
        if precision != 6:
            raise _fail("rowschema.schema_invalid", "datetime.precision 必须是 6（微秒）")
        if raw["value_codec"] != TEMPORAL_CODEC:
            raise _fail("rowschema.schema_invalid", f"datetime.value_codec 必须是 {TEMPORAL_CODEC}")
        return {
            "kind": kind,
            "semantics": semantics,
            "precision": precision,
            "value_codec": TEMPORAL_CODEC,
        }
    if kind == "list":
        element = raw["element"]
        if not isinstance(element, Mapping):
            raise _fail("rowschema.schema_invalid", "list.element 必须是对象")
        _exact_keys(element, ("nullable", "type"), "list.element")
        return {
            "kind": kind,
            "element": {
                "nullable": _strict_bool(element["nullable"], "list.element.nullable"),
                "type": normalise_type(element["type"], _depth=_depth + 1),
            },
        }
    # object
    members = raw["fields"]
    if not isinstance(members, Sequence) or isinstance(members, (str, bytes, bytearray)):
        raise _fail("rowschema.schema_invalid", "object.fields 必须是字段数组")
    return {
        "kind": "object",
        "fields": [normalise_field(item, _depth=_depth + 1) for item in members],
    }


def normalise_field(raw: Any, *, _depth: int = 0) -> dict[str, Any]:
    """校验并规范化一个字段 F（`{field_id,name,nullable,missing,type}` 精确键集）。"""
    if not isinstance(raw, Mapping):
        raise _fail("rowschema.schema_invalid", "字段必须是对象")
    _exact_keys(raw, _FIELD_KEYS, "字段")
    return {
        "field_id": _non_empty_str(raw["field_id"], "字段 field_id"),
        "name": _non_empty_str(raw["name"], "字段 name"),
        "nullable": _strict_bool(raw["nullable"], "字段 nullable"),
        "missing": _strict_bool(raw["missing"], "字段 missing"),
        "type": normalise_type(raw["type"], _depth=_depth),
    }


def _count_fields(fields: Iterable[Mapping[str, Any]]) -> int:
    total = 0
    stack: list[Iterable[Mapping[str, Any]]] = [fields]
    while stack:
        for item in stack.pop():
            total += 1
            if item["type"]["kind"] == "object":
                stack.append(item["type"]["fields"])
            elif item["type"]["kind"] == "list":
                element = item["type"]["element"]["type"]
                if element["kind"] == "object":
                    stack.append(element["fields"])
    return total


def _check_field_uniqueness(fields: Sequence[Mapping[str, Any]]) -> None:
    """唯一性：`field_id` 全局唯一；`name` 在同一个 object 作用域内唯一。

    审计 C01：只在顶层查重时，嵌套 `object` 里两个同名成员会在解码时按 name 建
    dict 互相覆盖（`_decode_value`），行值静默丢列。
    """

    ids: set[str] = set()
    stack: list[Sequence[Mapping[str, Any]]] = [fields]
    while stack:
        scope = stack.pop()
        seen: set[str] = set()
        for item in scope:
            field_id = str(item["field_id"])
            if field_id in ids:
                raise _fail("rowschema.schema_invalid", "字段 field_id 必须唯一")
            ids.add(field_id)
            name = str(item["name"])
            if name in seen:
                raise _fail(
                    "rowschema.schema_invalid", f"同一对象内的字段 name 必须唯一（重复 {name}）"
                )
            seen.add(name)
            kind = item["type"]["kind"]
            if kind == "object":
                stack.append(item["type"]["fields"])
            elif kind == "list":
                element = item["type"]["element"]["type"]
                if element["kind"] == "object":
                    stack.append(element["fields"])


# --------------------------------------------------------------------------- #
# 行 schema：S 的构造 + JCS 摘要
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class RowSchema:
    """冻结的行 schema。`document` 就是 §6.3.3 的 S，`schema_hash` 是 JCS 摘要。"""

    fields: tuple[dict[str, Any], ...]
    unique_key: tuple[str, ...] = ()
    #: 由 `__post_init__` 计算的 S（与 `fields` 同序，不做额外排序）。
    document: dict[str, Any] = field(init=False, repr=False, compare=False)
    #: SHA-256(JCS(S) 的 UTF-8 字节)，小写 hex。
    schema_hash: str = field(init=False, repr=False, compare=False)
    #: 同上摘要的原始 32 字节（信封第二个元素用它）。
    schema_hash_bytes: bytes = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        fields = tuple(normalise_field(item) for item in self.fields)
        if not fields:
            raise _fail("rowschema.schema_invalid", "行 schema 至少要有一个字段")
        if _count_fields(fields) > MAX_FIELD_COUNT:
            raise _fail("rowschema.schema_invalid", f"字段总数超过 {MAX_FIELD_COUNT}")
        _check_field_uniqueness(fields)
        key = tuple(str(item) for item in (self.unique_key or ()))
        if len(set(key)) != len(key):
            raise _fail("rowschema.schema_invalid", "unique_key 不能重复")
        by_id = {item["field_id"]: item for item in fields}
        for field_id in key:
            field = by_id.get(field_id)
            if field is None:
                raise _fail("rowschema.schema_invalid", f"unique_key 引用了不存在的字段 {field_id}")
            if field["nullable"] or field["missing"]:
                raise _fail(
                    "rowschema.schema_invalid",
                    f"unique_key 只能引用非 null 且 missing=false 的字段（{field_id}）",
                )
        document = {
            "schema_version": ROW_SCHEMA_VERSION,
            "fields": [dict(item) for item in fields],
            "unique_key": list(key),
            "row_order": ROW_ORDER,
            "extra_fields": EXTRA_FIELDS,
        }
        # JCS 会拒非有限数/超安全整数/孤立代理项：schema 必须能过这一关，否则摘要无定义。
        canonical = jsonx.canonical_bytes(document)
        digest = hashlib.sha256(canonical).digest()
        object.__setattr__(self, "fields", fields)
        object.__setattr__(self, "unique_key", key)
        object.__setattr__(self, "document", document)
        object.__setattr__(self, "schema_hash", digest.hex())
        object.__setattr__(self, "schema_hash_bytes", digest)

    # -- 构造 ------------------------------------------------------------- #
    @classmethod
    def from_fields(cls, fields: Iterable[Mapping[str, Any]], *, unique_key: Iterable[str] = ()) -> "RowSchema":
        """从 §6.3.3 形状的字段数组建 schema（不做任何类型推断）。"""
        return cls(fields=tuple(fields), unique_key=tuple(unique_key))

    @classmethod
    def from_document(cls, document: Any) -> "RowSchema":
        """从已冻结的 S（`dfc-source-plan.read_spec.row_schema` 等）重建 schema。

        只接受 §6.3.3 规定的精确根键，不补齐、不改写：任何多余/缺失键都拒绝，
        避免「看起来能解」的宽容解析变成隐式回落。
        """
        if not isinstance(document, Mapping):
            raise _fail("rowschema.schema_invalid", "冻结行 schema 必须是 JSON 对象")
        _exact_keys(document, _SCHEMA_KEYS, "冻结行 schema")
        version = _safe_int(document.get("schema_version"), "schema_version")
        if version != ROW_SCHEMA_VERSION:
            raise _fail(
                "rowschema.schema_invalid", f"不支持的 schema_version={version}（只接受 {ROW_SCHEMA_VERSION}）"
            )
        order = document.get("row_order")
        if order != ROW_ORDER:
            raise _fail("rowschema.schema_invalid", f"row_order 必须是 {ROW_ORDER!r}，实际 {order!r}")
        extra = document.get("extra_fields")
        if extra != EXTRA_FIELDS:
            raise _fail("rowschema.schema_invalid", f"extra_fields 必须是 {EXTRA_FIELDS!r}，实际 {extra!r}")
        fields = document.get("fields")
        if not isinstance(fields, (list, tuple)):
            raise _fail("rowschema.schema_invalid", "fields 必须是数组")
        unique_key = document.get("unique_key")
        if not isinstance(unique_key, (list, tuple)):
            raise _fail("rowschema.schema_invalid", "unique_key 必须是数组")
        return cls.from_fields(fields, unique_key=unique_key)

    @classmethod
    def from_platform_schema(
        cls,
        schema: Any,
        *,
        unique_key: Iterable[str] = (),
        datetime_semantics: str = "wall",
    ) -> "RowSchema":
        """把运行期 `dfc.runtime.operators.types.Schema` 的声明映射到封闭类型联合。

        - 平台字段的 `optional=True` → `missing=True`（可缺省），`nullable` 原样透传；
        - `field_id` 取字段声明里的 `source`（稳定身份），没有则取 `name`；
        - 平台的 `datetime` 没有 wall/instant 区分，必须由调用方显式给
          `datetime_semantics`（默认 `wall`：本地墙钟时间），**绝不按数据样本猜**。
        """
        from dfc.common import fieldtype
        from dfc.runtime.operators import types as optypes

        if isinstance(schema, optypes.Schema):
            raw_fields: list[Any] = schema.to_json()
        elif isinstance(schema, Mapping):
            raw_fields = list(schema.get("fields") or [])
        elif isinstance(schema, Sequence) and not isinstance(schema, (str, bytes, bytearray)):
            raw_fields = list(schema)
        else:
            raise _fail("rowschema.schema_invalid", "无法识别的 schema 声明")

        fields: list[dict[str, Any]] = []
        for raw in raw_fields:
            if not isinstance(raw, Mapping):
                raise _fail("rowschema.schema_invalid", "schema 字段声明必须是对象")
            name = _non_empty_str(raw.get("name"), "字段 name")
            desc = fieldtype.parse_type(raw.get("type"), depth=0)
            fields.append(
                {
                    "field_id": str(raw.get("field_id") or raw.get("source") or name),
                    "name": name,
                    "nullable": bool(raw.get("nullable", True)),
                    "missing": bool(raw.get("optional", False)),
                    "type": _union_type(desc, datetime_semantics=datetime_semantics, where=name),
                }
            )
        return cls.from_fields(fields, unique_key=unique_key)

    # -- 只读视图 --------------------------------------------------------- #
    @property
    def names(self) -> tuple[str, ...]:
        return tuple(item["name"] for item in self.fields)

    @property
    def field_ids(self) -> tuple[str, ...]:
        return tuple(item["field_id"] for item in self.fields)

    def field(self, name: str) -> dict[str, Any]:
        for item in self.fields:
            if item["name"] == name:
                return item
        raise KeyError(name)

    @property
    def jcs_bytes(self) -> bytes:
        """S 的 RFC 8785 规范字节（摘要的输入）。"""
        return jsonx.canonical_bytes(self.document)

    # -- 编码 ------------------------------------------------------------- #
    def encode_row(self, row: Mapping[str, Any], *, index: int | None = None) -> bytes:
        """编码单行（行数组）。同一行只编码一次，调用方复用结果。"""
        prefix = "" if index is None else f"第 {index} 行"
        if not isinstance(row, Mapping):
            raise _fail("rowschema.type_mismatch", f"{prefix}行必须是映射（字段名 → 值）")
        unknown = [str(key) for key in row.keys() if str(key) not in self._name_set]
        if unknown:
            raise _fail(
                "rowschema.extra_field",
                (prefix + "行里有 schema 未声明的字段（extra_fields=reject）：")
                + "、".join(sorted(unknown)),
            )
        parts: list[bytes] = []
        for field in self.fields:
            name = field["name"]
            if name in row:
                value = row[name]
                if value is None:
                    if not field["nullable"]:
                        raise _fail(
                            "rowschema.null_forbidden", f"{prefix}字段 {name} 不允许 NULL"
                        )
                    parts.append(_NIL)
                else:
                    parts.append(
                        _encode_value(
                            value,
                            field["type"],
                            depth=0,
                            where=f"{prefix}字段 {name}" if prefix else name,
                        )
                    )
            elif field["missing"]:
                parts.append(MISSING_BYTES)
            else:
                raise _fail(
                    "rowschema.value_missing",
                    f"{prefix}字段 {name} 在行里缺省，但 schema 声明 missing=false",
                )
        return _array_header(len(self.fields)) + b"".join(parts)

    @property
    def _name_set(self) -> frozenset[str]:
        cached = getattr(self, "_cached_names", None)
        if cached is None:
            cached = frozenset(item["name"] for item in self.fields)
            object.__setattr__(self, "_cached_names", cached)
        return cached

    def payload(self, rows: Sequence[Mapping[str, Any]]) -> bytes:
        """完整信封字节（版本 + schema_hash + 行数组）。"""
        return _assemble(
            self, [self.encode_row(row, index=i + 1) for i, row in enumerate(rows)]
        )

    def fit(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        max_rows: int = MAX_CHUNK_ROWS,
        max_bytes: int = MAX_PAYLOAD_BYTES,
    ) -> tuple[list[Mapping[str, Any]], bytes]:
        """按**完整 payload 实际字节**封块：每行只编码一次，返回 (保留行, 最终字节)。"""
        return fit_rows(self, rows, max_rows=max_rows, max_bytes=max_bytes)

    def decode(self, blob: bytes, **kwargs: Any) -> list[dict[str, Any]]:
        return decode_payload(blob, self, **kwargs)

    # -- 摘要 ------------------------------------------------------------- #
    def matches(self, digest: bytes | bytearray | memoryview | None) -> bool:
        """信封里带的摘要是否就是本 schema（固定长比较）。"""
        if digest is None:
            return False
        raw = bytes(digest)
        return len(raw) == 32 and raw == self.schema_hash_bytes


def _union_type(desc: Mapping[str, Any], *, datetime_semantics: str, where: str) -> dict[str, Any]:
    """把 `dfc.common.fieldtype` 的声明描述映射成 §6.3.3 的封闭类型。"""
    base = desc.get("base")
    if base == "int":
        return {"kind": "int64"}
    if base == "float":
        return {"kind": "float64", "allow_nonfinite": False}
    if base == "decimal":
        precision = desc.get("precision")
        scale = desc.get("scale")
        if precision is None or scale is None:
            raise _fail(
                "rowschema.schema_invalid",
                f"字段 {where} 的 decimal 没给 precision/scale；§6.3.3 要求显式声明",
            )
        return {
            "kind": "decimal",
            "precision": int(precision),
            "scale": int(scale),
            "value_codec": DECIMAL_CODEC,
        }
    if base == "string":
        return {"kind": "string", "max_length": desc.get("length")}
    if base == "bool":
        return {"kind": "bool"}
    if base == "date":
        return {"kind": "date", "value_codec": TEMPORAL_CODEC}
    if base == "datetime":
        return {
            "kind": "datetime",
            "semantics": datetime_semantics,
            "precision": 6,
            "value_codec": TEMPORAL_CODEC,
        }
    if base == "list":
        element = desc.get("element") or {}
        return {
            "kind": "list",
            "element": {
                "nullable": True,
                "type": _union_type(element, datetime_semantics=datetime_semantics, where=where),
            },
        }
    if base == "object":
        members = desc.get("members") or {}
        return {
            "kind": "object",
            "fields": [
                {
                    "field_id": str(name),
                    "name": str(name),
                    "nullable": True,
                    "missing": False,
                    "type": _union_type(
                        member, datetime_semantics=datetime_semantics, where=f"{where}.{name}"
                    ),
                }
                for name, member in members.items()
            ],
        }
    raise _fail("rowschema.type_unsupported", f"字段 {where} 的类型 {base!r} 不在封闭联合内")


# --------------------------------------------------------------------------- #
# decimal：精确整数系数 + 唯一固定 scale 文本（拒绝浮点中转与舍入）
# --------------------------------------------------------------------------- #
_DECIMAL_RE = re.compile(r"^(?P<sign>[+-]?)(?P<int>\d+)(?:\.(?P<frac>\d+))?(?:[eE](?P<exp>[+-]?\d+))?$")


def decimal_text(value: Any, *, precision: int | None = None, scale: int | None = None) -> str:
    """`dfc-decimal-v1`：把精确值写成**唯一**的定点文本。

    - 只接受 `int` / `str` / `Decimal`；`float` 一律拒绝（浮点中转会引入舍入）；
    - 系数按十进制精确解析，指数展开后小数位多于 `scale` 就拒绝（绝不静默舍入）；
    - 输出固定补足到 `scale` 位小数；`-0` 归一为 `0`。
    """
    if value is None or isinstance(value, bool):
        raise _fail("rowschema.decimal_invalid", "decimal 值不能是 None 或布尔")
    if isinstance(value, float):
        raise _fail("rowschema.decimal_invalid", "拒绝用浮点中转 decimal（会引入舍入）")
    if isinstance(value, int):
        text = str(value)
    elif isinstance(value, _decimal.Decimal):
        if not value.is_finite():
            raise _fail("rowschema.decimal_invalid", "非有限 Decimal 不是合法 decimal 值")
        text = format(value, "f")
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise _fail("rowschema.decimal_invalid", f"decimal 值类型不受支持：{type(value).__name__}")

    match = _DECIMAL_RE.match(text)
    if match is None:
        raise _fail("rowschema.decimal_invalid", f"不是合法的十进制数字面量：{text!r}")
    sign = match.group("sign")
    int_digits = match.group("int")
    frac_digits = match.group("frac") or ""
    exponent = int(match.group("exp") or 0)

    # 指数展开成纯定点：小数点右移为正。
    digits = int_digits + frac_digits
    point = len(int_digits) + exponent
    if point < 0:
        int_digits = "0"
        frac_digits = "0" * (-point) + digits
    elif point >= len(digits):
        int_digits = digits + "0" * (point - len(digits))
        frac_digits = ""
    else:
        int_digits = digits[:point]
        frac_digits = digits[point:]

    int_digits = int_digits.lstrip("0") or "0"
    frac_digits = frac_digits.rstrip("0") if scale is not None else frac_digits

    if scale is not None:
        if len(frac_digits) > scale:
            raise _fail(
                "rowschema.decimal_scale",
                f"decimal 小数位 {len(frac_digits)} 超过声明的 scale={scale}，拒绝舍入",
            )
        if precision is not None:
            # 显著位数 = 整数部分去掉前导零后的位数 + 声明 scale（SQL decimal(p,s) 语义）。
            significant = len(int_digits.lstrip("0"))
            if significant + scale > precision:
                raise _fail(
                    "rowschema.decimal_precision",
                    f"decimal 显著整数位 {significant}+小数位 {scale} 超过 precision={precision}",
                )
        frac_digits = frac_digits.ljust(scale, "0")
        body = f"{int_digits}.{frac_digits}" if scale else int_digits
    else:
        body = f"{int_digits}.{frac_digits}" if frac_digits else int_digits

    negative = sign == "-" and body.strip("0.") != ""
    return f"-{body}" if negative else body


# --------------------------------------------------------------------------- #
# date / datetime：唯一规范文本（dfc-temporal-v1）
# --------------------------------------------------------------------------- #
#: 口径以契约 `docs/design/接口契约.md:997` 与架构 C.4.3.1（`:5536`）为准：
#: date 是 `YYYY-MM-DD`，datetime 是**固定 6 位微秒**、`T` 分隔；墙时无时区，
#: 瞬时值是 UTC 的 `…ffffffZ`。**写出**只产出这一种形态（`temporal_datetime_text`）。
#:
#: 读入端**同时**接受已经落过库的历史写法：空格分隔、1—6 位小数、`Z` 或 `+HH:MM`
#: 偏移，并原样返回文本（`check_stored_datetime_text`），不批量重写旧材料；收窄成只认
#: `T` 会让「写路径按 C.4.1 校验通过、codec 却拒绝」的同一份文本在回读时炸掉。接受面
#: 放宽、语义不混同：带偏移/`Z` 的仍是瞬时值，墙时值仍不许带时区；宽松读入不等于新
#: 合同合规，新写出仍走规范形态。
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})[T ](?P<time>\d{2}:\d{2}:\d{2})(?:\.(?P<frac>\d{1,6}))?"
    r"(?P<offset>Z|[+-]\d{2}:\d{2})?$"
)


def temporal_date_text(value: Any) -> str:
    if isinstance(value, dt.datetime):
        raise _fail("rowschema.type_mismatch", "datetime 值不能写进 date 字段")
    if isinstance(value, dt.date):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, str):
        if not _DATE_RE.match(value):
            raise _fail("rowschema.temporal_invalid", f"date 文本必须是 YYYY-MM-DD：{value!r}")
        try:
            dt.date.fromisoformat(value)
        except ValueError as exc:
            raise _fail("rowschema.temporal_invalid", f"date 文本不是真实日期：{value!r}") from exc
        return value
    raise _fail("rowschema.type_mismatch", f"date 值类型不受支持：{type(value).__name__}")


def _parse_datetime_text(value: str) -> tuple[dt.datetime, bool]:
    """按读写共用接受面解析文本，返回 (时刻, 是否带偏移)。

    接受面就是 `_DATETIME_RE`：新写形态与旧冻结形态都能过；语义判定交给调用方。
    """
    match = _DATETIME_RE.match(value)
    if match is None:
        raise _fail("rowschema.temporal_invalid", f"datetime 文本不合规范：{value!r}")
    text = value
    if text.endswith("Z"):
        # C.4.3.1 的 UTC 规范写法用 `Z`；交给 `fromisoformat` 前统一成显式偏移。
        text = text[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError as exc:
        raise _fail("rowschema.temporal_invalid", f"datetime 文本不是真实时刻：{value!r}") from exc
    return parsed, match.group("offset") is not None


def temporal_datetime_text(value: Any, *, semantics: str) -> str:
    """`wall`：只接受无时区的墙钟时间；`instant`：只接受带时区的时刻并归一到 UTC。

    写出唯一形态是 C.4.3.1 的 dfc-temporal-v1：`T` 分隔、固定 6 位微秒；墙时不带偏移
    也不换算，瞬时值归一到 UTC 并以 `Z` 结尾。入参是旧写法的文本时先解析再**重写**成
    规范文本——宽松读入只发生在读路径，新写出始终合规。
    """
    if isinstance(value, dt.datetime):
        if semantics == "wall":
            if value.tzinfo is not None:
                raise _fail("rowschema.temporal_invalid", "wall 语义的 datetime 不能带时区偏移")
            return _format_temporal(value)
        if value.tzinfo is None:
            raise _fail("rowschema.temporal_invalid", "instant 语义的 datetime 必须带时区偏移")
        return _format_temporal(value.astimezone(dt.timezone.utc)) + "Z"
    if isinstance(value, str):
        parsed, has_offset = _parse_datetime_text(value)
        if semantics == "wall" and has_offset:
            raise _fail("rowschema.temporal_invalid", "wall 语义的 datetime 不能带时区偏移")
        if semantics == "instant" and not has_offset:
            raise _fail("rowschema.temporal_invalid", "instant 语义的 datetime 必须带时区偏移")
        return temporal_datetime_text(parsed, semantics=semantics)
    raise _fail("rowschema.type_mismatch", f"datetime 值类型不受支持：{type(value).__name__}")


def _format_temporal(value: dt.datetime) -> str:
    """dfc-temporal-v1 的无偏移形态：`YYYY-MM-DDTHH:MM:SS.ffffff`（微秒补满 6 位）。"""
    return value.strftime("%Y-%m-%dT%H:%M:%S") + f".{value.microsecond:06d}"


def check_stored_datetime_text(text: str, *, semantics: str) -> str:
    """读路径的接受面：新规范文本与旧冻结文本都收，但语义不混同。

    宽松读入不等于新合同合规：这里只校验「是不是这个语义下的真实时刻」，不回写、不
    归一化文本，返回值仍是库里的原文（旧材料原样保全，见台账 §3.1 第 11 条）。
    """
    _parsed, has_offset = _parse_datetime_text(text)
    if semantics == "wall" and has_offset:
        raise _fail("rowschema.noncanonical", "wall 语义的 datetime 文本不能带时区偏移")
    if semantics == "instant" and not has_offset:
        raise _fail("rowschema.noncanonical", "instant 语义的 datetime 文本必须带 Z 或偏移")
    return text


# --------------------------------------------------------------------------- #
# 编码基元
# --------------------------------------------------------------------------- #
def _array_header(count: int) -> bytes:
    if count < 0:
        raise ValueError(count)
    if count <= 0x0F:
        return bytes((0x90 | count,))
    if count <= 0xFFFF:
        return b"\xdc" + count.to_bytes(2, "big")
    if count <= 0xFFFFFFFF:
        return b"\xdd" + count.to_bytes(4, "big")
    raise _fail("rowschema.oversize", "数组元素数超出 MessagePack 上限")


def _pack_str(text: str) -> bytes:
    raw = text.encode("utf-8")
    size = len(raw)
    if size <= 0x1F:
        head = bytes((0xA0 | size,))
    elif size <= 0xFF:
        head = b"\xd9" + size.to_bytes(1, "big")
    elif size <= 0xFFFF:
        head = b"\xda" + size.to_bytes(2, "big")
    elif size <= 0xFFFFFFFF:
        head = b"\xdb" + size.to_bytes(4, "big")
    else:
        raise _fail("rowschema.oversize", "字符串长度超出 MessagePack 上限")
    return head + raw


def _pack_bin(raw: bytes) -> bytes:
    size = len(raw)
    if size <= 0xFF:
        head = b"\xc4" + size.to_bytes(1, "big")
    elif size <= 0xFFFF:
        head = b"\xc5" + size.to_bytes(2, "big")
    elif size <= 0xFFFFFFFF:
        head = b"\xc6" + size.to_bytes(4, "big")
    else:
        raise _fail("rowschema.oversize", "二进制长度超出 MessagePack 上限")
    return head + raw


def _pack_int(value: int) -> bytes:
    if 0 <= value <= 0x7F:
        return bytes((value,))
    if -32 <= value < 0:
        return bytes((value & 0xFF,))
    if 0 <= value <= 0xFF:
        return b"\xcc" + value.to_bytes(1, "big")
    if 0 <= value <= 0xFFFF:
        return b"\xcd" + value.to_bytes(2, "big")
    if 0 <= value <= 0xFFFFFFFF:
        return b"\xce" + value.to_bytes(4, "big")
    if 0 <= value <= 0x7FFFFFFFFFFFFFFF:
        return b"\xcf" + value.to_bytes(8, "big")
    if -0x80 <= value < 0:
        return b"\xd0" + value.to_bytes(1, "big", signed=True)
    if -0x8000 <= value < 0:
        return b"\xd1" + value.to_bytes(2, "big", signed=True)
    if -0x80000000 <= value < 0:
        return b"\xd2" + value.to_bytes(4, "big", signed=True)
    if -0x8000000000000000 <= value < 0:
        return b"\xd3" + value.to_bytes(8, "big", signed=True)
    raise _fail("rowschema.value_range", f"整数 {value} 超出 int64 范围")


def _pack_float(value: float) -> bytes:
    if value != value:  # NaN
        return NAN_BYTES
    return b"\xcb" + _FLOAT64.pack(value)


def _encode_value(value: Any, spec: Mapping[str, Any], *, depth: int, where: str) -> bytes:
    if depth > MAX_BUSINESS_DEPTH:
        raise _fail("rowschema.depth", f"字段 {where} 的嵌套深度超过 {MAX_BUSINESS_DEPTH}")
    kind = spec["kind"]

    if kind == "int64":
        if isinstance(value, bool):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 int64，却拿到布尔")
        if not isinstance(value, int):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 int64，却拿到 {type(value).__name__}")
        if not (-0x8000000000000000 <= value <= 0x7FFFFFFFFFFFFFFF):
            raise _fail("rowschema.value_range", f"字段 {where} 的整数超出 int64 范围")
        return _pack_int(value)

    if kind == "float64":
        if isinstance(value, bool) or not isinstance(value, float):
            raise _fail(
                "rowschema.type_mismatch", f"字段 {where} 声明 float64，却拿到 {type(value).__name__}"
            )
        if value != value:
            return NAN_BYTES  # 规范 NaN
        if value in (float("inf"), float("-inf")) and not spec["allow_nonfinite"]:
            raise _fail("rowschema.value_range", f"字段 {where} 不允许非有限浮点")
        return _pack_float(value)

    if kind == "decimal":
        return _pack_str(
            decimal_text(value, precision=spec["precision"], scale=spec["scale"])
        )

    if kind == "string":
        if not isinstance(value, str):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 string，却拿到 {type(value).__name__}")
        if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
            raise _fail("rowschema.utf8", f"字段 {where} 含孤立代理项，无法编码为 UTF-8")
        limit = spec["max_length"]
        if limit is not None and len(value) > limit:
            raise _fail(
                "rowschema.value_range",
                f"字段 {where} 的字符串长度 {len(value)} 超过声明上限 {limit}",
            )
        return _pack_str(value)

    if kind == "bool":
        if not isinstance(value, bool):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 bool，却拿到 {type(value).__name__}")
        return _TRUE if value else _FALSE

    if kind == "binary":
        raw = _as_binary(value, where)
        return _pack_bin(raw)

    if kind == "date":
        return _pack_str(temporal_date_text(value))

    if kind == "datetime":
        return _pack_str(temporal_datetime_text(value, semantics=spec["semantics"]))

    if kind == "list":
        if isinstance(value, (str, bytes, bytearray, memoryview)) or not isinstance(value, Sequence):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 list，却拿到 {type(value).__name__}")
        element = spec["element"]
        parts: list[bytes] = []
        for index, item in enumerate(value):
            if item is None:
                if not element["nullable"]:
                    raise _fail("rowschema.null_forbidden", f"字段 {where}[{index}] 不允许 NULL")
                parts.append(_NIL)
            else:
                parts.append(
                    _encode_value(item, element["type"], depth=depth + 1, where=f"{where}[{index}]")
                )
        return _array_header(len(parts)) + b"".join(parts)

    # object：按声明顺序编成数组（map 一律禁止）
    if not isinstance(value, Mapping):
        raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 object，却拿到 {type(value).__name__}")
    members = spec["fields"]
    declared = {member["name"] for member in members}
    unknown = [str(key) for key in value.keys() if str(key) not in declared]
    if unknown:
        raise _fail(
            "rowschema.extra_field",
            f"字段 {where} 的对象里有未声明成员：" + "、".join(sorted(unknown)),
        )
    parts = []
    for member in members:
        name = member["name"]
        if name in value:
            item = value[name]
            if item is None:
                if not member["nullable"]:
                    raise _fail("rowschema.null_forbidden", f"字段 {where}.{name} 不允许 NULL")
                parts.append(_NIL)
            else:
                parts.append(
                    _encode_value(item, member["type"], depth=depth + 1, where=f"{where}.{name}")
                )
        elif member["missing"]:
            parts.append(MISSING_BYTES)
        else:
            raise _fail(
                "rowschema.value_missing", f"字段 {where}.{name} 缺省，但 schema 声明 missing=false"
            )
    return _array_header(len(members)) + b"".join(parts)


def _as_binary(value: Any, where: str) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    # 既有 codec 的二进制规范表示（`{"$binary": base64, "bytes": n}`）仍可入参，
    # 但**线上**只有 MessagePack bin，落回 dict 不再可能。
    if isinstance(value, Mapping) and set(value.keys()) == {BINARY_TYPE_MARK, "bytes"}:
        import base64

        try:
            raw = base64.b64decode(str(value[BINARY_TYPE_MARK]), validate=True)
        except Exception as exc:  # noqa: BLE001
            raise _fail("rowschema.type_mismatch", f"字段 {where} 的 $binary 不是合法 base64") from exc
        if int(value["bytes"]) != len(raw):
            raise _fail("rowschema.type_mismatch", f"字段 {where} 的 $binary 长度与 bytes 声明不一致")
        return raw
    raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 binary，却拿到 {type(value).__name__}")


def _assemble(schema: RowSchema, row_blobs: Sequence[bytes]) -> bytes:
    """完整信封：`[version, schema_hash, rows]`（一次拼接，不再重编码）。"""
    prefix = (
        _array_header(3)
        + _pack_str(ENVELOPE_VERSION)
        + b"\xc4\x20"
        + schema.schema_hash_bytes
    )
    return prefix + _array_header(len(row_blobs)) + b"".join(row_blobs)


# --------------------------------------------------------------------------- #
# 封块：完整 payload 计 8 MiB，最终字节只生成一次
# --------------------------------------------------------------------------- #
def fit_rows(
    schema: RowSchema,
    rows: Sequence[Mapping[str, Any]],
    *,
    max_rows: int = MAX_CHUNK_ROWS,
    max_bytes: int = MAX_PAYLOAD_BYTES,
) -> tuple[list[Mapping[str, Any]], bytes]:
    """按**完整 payload 实际字节**截块。

    每行只编码一次；行数上限与字节上限一起判：信封头与数组头随行数变化，
    所以不能拿「单行字节之和」当块字节。单行就超限 → `single-record-overflow`。
    """
    if max_rows <= 0 or max_bytes <= 0:
        raise _fail("rowschema.limit", "封块上限必须是正数")
    limit_rows = min(int(max_rows), MAX_CHUNK_ROWS)
    limit_bytes = min(int(max_bytes), MAX_PAYLOAD_BYTES)

    # 版本 + 摘要 + 空行数组头（1 字节）；行数组头本身随行数变，单独加。
    prefix_len = len(_assemble(schema, [])) - 1
    encoded: list[bytes] = []
    prefix_sums: list[int] = [0]
    for row in rows:
        if len(encoded) >= limit_rows:
            break
        blob = schema.encode_row(row, index=len(encoded) + 1)
        encoded.append(blob)
        prefix_sums.append(prefix_sums[-1] + len(blob))
        # 行数组头最长 5 字节，留足余量提前止损（之后还会精确判一次）。
        if prefix_len + 5 + prefix_sums[-1] > limit_bytes:
            break

    count = len(encoded)
    while count > 0 and prefix_len + len(_array_header(count)) + prefix_sums[count] > limit_bytes:
        count -= 1
    if count == 0:
        if encoded:
            raise _fail(
                "rowschema.single_record_overflow",
                f"单行 payload 就超过块字节上限 {limit_bytes}（detail=single-record-overflow）",
            )
        return [], _assemble(schema, [])
    return list(rows[:count]), _assemble(schema, encoded[:count])


# --------------------------------------------------------------------------- #
# 严格解码：分配前核限
# --------------------------------------------------------------------------- #
@dataclass
class DecodeBudget:
    """解码前就能核的硬上限：字节数、行数、累计元素、工作集。"""

    max_bytes: int = MAX_PAYLOAD_BYTES
    max_rows: int = MAX_CHUNK_ROWS
    max_elements: int = 0  # 0 = 按 schema 推导
    max_work_set: int = 0  # 0 = max_bytes * WORK_SET_FACTOR


class _Reader:
    """规范 MessagePack 读取器：所有长度头最短形式、每步核剩余字节与预算。"""

    __slots__ = ("data", "pos", "budget", "elements", "work_set", "depth")

    def __init__(self, data: bytes, budget: DecodeBudget) -> None:
        self.data = data
        self.pos = 0
        self.budget = budget
        self.elements = 0
        self.work_set = 0
        self.depth = 0

    # -- 基础 ------------------------------------------------------------- #
    def remaining(self) -> int:
        return len(self.data) - self.pos

    def need(self, size: int, *, what: str) -> None:
        if size < 0 or self.remaining() < size:
            raise _fail(
                "rowschema.truncated",
                f"载荷在{what}处截断（还需要 {size} 字节，实际只剩 {self.remaining()}）",
            )

    def take(self, size: int, *, what: str) -> bytes:
        self.need(size, what=what)
        start = self.pos
        self.pos += size
        return self.data[start : self.pos]

    def u8(self, *, what: str) -> int:
        return self.take(1, what=what)[0]

    def uint(self, size: int, *, what: str) -> int:
        return int.from_bytes(self.take(size, what=what), "big")

    def charge(self, elements: int = 1, work: int = 0) -> None:
        self.elements += elements
        limit = self.budget.max_elements
        if limit and self.elements > limit:
            raise _fail(
                "rowschema.element_budget",
                f"累计元素数超过解码预算（{self.elements} > {limit}）",
            )
        self.work_set += work
        work_limit = self.budget.max_work_set or (self.budget.max_bytes * WORK_SET_FACTOR)
        if work_limit and self.work_set > work_limit:
            raise _fail(
                "rowschema.work_set",
                f"解码工作集超过预算（{self.work_set} > {work_limit}）",
            )

    # -- 头 --------------------------------------------------------------- #
    def peek(self) -> int:
        self.need(1, what="标记字节")
        return self.data[self.pos]

    def array_header(self, *, what: str) -> int:
        tag = self.peek()
        if 0x90 <= tag <= 0x9F:
            self.pos += 1
            count = tag & 0x0F
        elif tag == 0xDC:
            self.pos += 1
            count = self.uint(2, what=what)
            if count <= 0x0F:
                raise _fail("rowschema.noncanonical", f"{what}的数组长度头不是最短形式")
        elif tag == 0xDD:
            self.pos += 1
            count = self.uint(4, what=what)
            if count <= 0xFFFF:
                raise _fail("rowschema.noncanonical", f"{what}的数组长度头不是最短形式")
        elif 0x80 <= tag <= 0x8F or tag in (0xDE, 0xDF):
            raise _fail("rowschema.map_forbidden", f"{what}是 map；§6.3.3 禁止 map（必须是有序 array）")
        else:
            raise _fail("rowschema.type_mismatch", f"{what}不是 array（标记 0x{tag:02x}）")
        # 分配前核：每个元素至少 1 字节
        if count > self.remaining():
            raise _fail(
                "rowschema.truncated",
                f"{what}声明 {count} 个元素，但只剩 {self.remaining()} 字节（拒绝先分配）",
            )
        limit = self.budget.max_elements
        if limit and self.elements + count > limit:
            raise _fail(
                "rowschema.element_budget",
                f"{what}的 {count} 个元素会超过解码预算（已用 {self.elements}，上限 {limit}）",
            )
        return count

    def string(self, *, what: str) -> str:
        tag = self.peek()
        if 0xA0 <= tag <= 0xBF:
            self.pos += 1
            size = tag & 0x1F
        elif tag == 0xD9:
            self.pos += 1
            size = self.uint(1, what=what)
            if size <= 0x1F:
                raise _fail("rowschema.noncanonical", f"{what}的字符串长度头不是最短形式")
        elif tag == 0xDA:
            self.pos += 1
            size = self.uint(2, what=what)
            if size <= 0xFF:
                raise _fail("rowschema.noncanonical", f"{what}的字符串长度头不是最短形式")
        elif tag == 0xDB:
            self.pos += 1
            size = self.uint(4, what=what)
            if size <= 0xFFFF:
                raise _fail("rowschema.noncanonical", f"{what}的字符串长度头不是最短形式")
        else:
            raise _fail("rowschema.type_mismatch", f"{what}不是 str（标记 0x{tag:02x}）")
        raw = self.take(size, what=what)
        self.charge(work=size)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _fail("rowschema.utf8", f"{what}不是严格 UTF-8") from exc

    def binary(self, *, what: str) -> bytes:
        tag = self.peek()
        if tag == 0xC4:
            self.pos += 1
            size = self.uint(1, what=what)
        elif tag == 0xC5:
            self.pos += 1
            size = self.uint(2, what=what)
            if size <= 0xFF:
                raise _fail("rowschema.noncanonical", f"{what}的 bin 长度头不是最短形式")
        elif tag == 0xC6:
            self.pos += 1
            size = self.uint(4, what=what)
            if size <= 0xFFFF:
                raise _fail("rowschema.noncanonical", f"{what}的 bin 长度头不是最短形式")
        else:
            raise _fail("rowschema.type_mismatch", f"{what}不是 bin（标记 0x{tag:02x}）")
        raw = self.take(size, what=what)
        self.charge(work=size)
        return raw


def _decode_value(reader: _Reader, spec: Mapping[str, Any], *, depth: int, where: str) -> Any:
    if depth > MAX_BUSINESS_DEPTH:
        raise _fail("rowschema.depth", f"字段 {where} 的嵌套深度超过 {MAX_BUSINESS_DEPTH}")
    kind = spec["kind"]
    tag = reader.peek()

    if tag == 0xC0:
        raise _fail("rowschema.null_forbidden", f"字段 {where} 处出现 NULL，由调用方按 nullable 处理")
    if tag == 0xC7:
        # 扩展只有一种合法用途（missing）；其余 type code 一律拒绝，且两者错误码不同
        raw = reader.take(3, what=where)
        if raw == MISSING_BYTES:
            raise _fail("rowschema.missing_forbidden", f"字段 {where} 处出现 missing 扩展，但此处不允许 missing")
        raise _fail(
            "rowschema.extension_forbidden",
            f"字段 {where} 处出现非 missing 的扩展类型（只允许 c7 00 01）",
        )

    if kind == "int64":
        value = _read_int(reader, where=where)
        return value

    if kind == "float64":
        if tag != 0xCB:
            raise _fail(
                "rowschema.type_mismatch",
                f"字段 {where} 声明 float64，线上标记却是 0x{tag:02x}（浮点只允许 float64/cb）",
            )
        reader.pos += 1
        raw = reader.take(8, what=where)
        value = _FLOAT64.unpack(raw)[0]
        if value != value:
            if raw != NAN_BYTES[1:]:
                raise _fail("rowschema.noncanonical", f"字段 {where} 的 NaN 不是规范位形")
            return float("nan")
        if value in (float("inf"), float("-inf")) and not spec["allow_nonfinite"]:
            raise _fail("rowschema.value_range", f"字段 {where} 不接受非有限浮点")
        return value

    if kind == "decimal":
        text = reader.string(what=where)
        expected = decimal_text(text, precision=spec["precision"], scale=spec["scale"])
        if expected != text:
            raise _fail(
                "rowschema.noncanonical",
                f"字段 {where} 的 decimal 文本不是唯一固定 scale 形式（期望 {expected!r}）",
            )
        return text

    if kind == "string":
        text = reader.string(what=where)
        limit = spec["max_length"]
        if limit is not None and len(text) > limit:
            raise _fail("rowschema.value_range", f"字段 {where} 的字符串超过声明上限 {limit}")
        return text

    if kind == "bool":
        if tag == 0xC3:
            reader.pos += 1
            return True
        if tag == 0xC2:
            reader.pos += 1
            return False
        raise _fail("rowschema.type_mismatch", f"字段 {where} 声明 bool，标记却是 0x{tag:02x}")

    if kind == "binary":
        return reader.binary(what=where)

    if kind == "date":
        text = reader.string(what=where)
        if temporal_date_text(text) != text:
            raise _fail("rowschema.noncanonical", f"字段 {where} 的 date 文本不是规范形式")
        return text

    if kind == "datetime":
        text = reader.string(what=where)
        if check_stored_datetime_text(text, semantics=spec["semantics"]) != text:
            raise _fail("rowschema.noncanonical", f"字段 {where} 的 datetime 文本不是规范形式")
        return text

    if kind == "list":
        count = reader.array_header(what=f"字段 {where}")
        reader.charge(count)
        element = spec["element"]
        items: list[Any] = []
        for index in range(count):
            if reader.peek() == 0xC0:
                if not element["nullable"]:
                    raise _fail("rowschema.null_forbidden", f"字段 {where}[{index}] 不允许 NULL")
                reader.pos += 1
                items.append(None)
            else:
                items.append(
                    _decode_value(reader, element["type"], depth=depth + 1, where=f"{where}[{index}]")
                )
        return items

    # object：成员按声明顺序，extra_fields=reject
    members = spec["fields"]
    count = reader.array_header(what=f"字段 {where}")
    if count != len(members):
        raise _fail(
            "rowschema.arity",
            f"字段 {where} 的对象成员数 {count} 与 schema 声明的 {len(members)} 不一致",
        )
    reader.charge(count)
    result: dict[str, Any] = {}
    for member in members:
        name = member["name"]
        if reader.peek() == 0xC0:
            if not member["nullable"]:
                raise _fail("rowschema.null_forbidden", f"字段 {where}.{name} 不允许 NULL")
            reader.pos += 1
            result[name] = None
        elif reader.peek() == 0xC7:
            if not member["missing"]:
                raise _fail(
                    "rowschema.missing_forbidden", f"字段 {where}.{name} 出现 missing，但声明 missing=false"
                )
            _read_missing(reader, where=f"{where}.{name}")
            # missing：解码后省略该键
        else:
            result[name] = _decode_value(
                reader, member["type"], depth=depth + 1, where=f"{where}.{name}"
            )
    return result


def _read_missing(reader: _Reader, *, where: str) -> None:
    """唯一合法的扩展：ext8、长度 0、type code 1。"""
    raw = reader.take(3, what=where)
    if raw != MISSING_BYTES:
        raise _fail(
            "rowschema.extension_forbidden",
            f"字段 {where} 处出现非 missing 的扩展类型（只允许 c7 00 01）",
        )


def _read_int(reader: _Reader, *, where: str) -> int:
    tag = reader.peek()
    if 0x00 <= tag <= 0x7F:
        reader.pos += 1
        return tag
    if 0xE0 <= tag <= 0xFF:
        reader.pos += 1
        return tag - 0x100
    if tag in (0xCC, 0xCD, 0xCE, 0xCF, 0xD0, 0xD1, 0xD2, 0xD3):
        reader.pos += 1
        if tag == 0xCC:
            value = reader.uint(1, what=where)
            if value <= 0x7F:
                raise _fail("rowschema.noncanonical", f"字段 {where} 的整数不是最短形式")
            return value
        if tag == 0xCD:
            value = reader.uint(2, what=where)
            if value <= 0xFF:
                raise _fail("rowschema.noncanonical", f"字段 {where} 的整数不是最短形式")
            return value
        if tag == 0xCE:
            value = reader.uint(4, what=where)
            if value <= 0xFFFF:
                raise _fail("rowschema.noncanonical", f"字段 {where} 的整数不是最短形式")
            return value
        if tag == 0xCF:
            value = reader.uint(8, what=where)
            if value <= 0xFFFFFFFF:
                raise _fail("rowschema.noncanonical", f"字段 {where} 的整数不是最短形式")
            if value > 0x7FFFFFFFFFFFFFFF:
                raise _fail("rowschema.value_range", f"字段 {where} 的整数超出 int64 范围")
            return value
        size = {0xD0: 1, 0xD1: 2, 0xD2: 4, 0xD3: 8}[tag]
        value = int.from_bytes(reader.take(size, what=where), "big", signed=True)
        lower = {0xD0: -0x80, 0xD1: -0x8000, 0xD2: -0x80000000, 0xD3: -0x8000000000000000}[tag]
        upper = {0xD0: -33, 0xD1: -0x81, 0xD2: -0x8001, 0xD3: -0x80000001}[tag]
        if not (lower <= value <= upper):
            raise _fail("rowschema.noncanonical", f"字段 {where} 的整数不是最短形式")
        return value
    if tag in (0xCA,):
        raise _fail("rowschema.noncanonical", f"字段 {where} 用了 float32；浮点只允许 float64")
    if tag == 0xCB:
        raise _fail("rowschema.type_mismatch", f"字段 {where} 声明整数，却是浮点")
    if 0xA0 <= tag <= 0xBF or tag in (0xD9, 0xDA, 0xDB):
        raise _fail("rowschema.type_mismatch", f"字段 {where} 声明整数，却是字符串")
    raise _fail("rowschema.type_mismatch", f"字段 {where} 声明整数，标记却是 0x{tag:02x}")


def decode_payload(
    blob: bytes | bytearray | memoryview,
    schema: RowSchema,
    *,
    budget: DecodeBudget | None = None,
) -> list[dict[str, Any]]:
    """严格解码：先核版本/摘要/长度，再按绑定 schema 有界解析。"""
    if not isinstance(blob, (bytes, bytearray, memoryview)):
        raise _fail("rowschema.type_mismatch", "载荷必须是 bytes")
    if not isinstance(schema, RowSchema):
        raise _fail("rowschema.schema_invalid", "解码必须绑定 RowSchema（§6.3.3 不接受无 schema 的块）")
    data = bytes(blob)
    if not data:
        return []
    limits = budget or DecodeBudget()
    if len(data) > limits.max_bytes:
        raise _fail(
            "rowschema.oversize",
            f"载荷 {len(data)} 字节超过块上限 {limits.max_bytes}（解码前拒绝）",
        )
    max_elements = limits.max_elements or (limits.max_rows * (len(schema.fields) + 1) * WORK_SET_FACTOR)
    reader = _Reader(
        data,
        DecodeBudget(
            max_bytes=limits.max_bytes,
            max_rows=limits.max_rows,
            max_elements=max_elements,
            max_work_set=limits.max_work_set,
        ),
    )
    if reader.array_header(what="信封") != 3:
        raise _fail("rowschema.envelope", "信封必须是三元数组 [version, schema_hash, rows]")
    version = reader.string(what="信封版本")
    if version != ENVELOPE_VERSION:
        raise _fail(
            "rowschema.unsupported_version",
            f"不支持的载荷版本 {version!r}（只接受 {ENVELOPE_VERSION}，且不回落旧格式）",
        )
    digest = reader.binary(what="schema_hash")
    if not schema.matches(digest):
        raise _fail(
            "rowschema.schema_mismatch",
            "载荷绑定的行 schema 与解码侧 schema 不一致（schema_hash 不等于 " + schema.schema_hash + "）",
        )
    row_count = reader.array_header(what="行数组")
    if row_count > limits.max_rows:
        raise _fail(
            "rowschema.oversize", f"行数 {row_count} 超过块上限 {limits.max_rows}（解码前拒绝）"
        )
    reader.charge(row_count)
    rows: list[dict[str, Any]] = []
    for index in range(row_count):
        rows.append(_decode_row(reader, schema, index=index))
    if reader.remaining():
        raise _fail("rowschema.trailing", f"载荷尾部多出 {reader.remaining()} 字节（拒绝忽略）")
    return rows


def _decode_row(reader: _Reader, schema: RowSchema, *, index: int) -> dict[str, Any]:
    count = reader.array_header(what=f"第 {index + 1} 行")
    if count != len(schema.fields):
        raise _fail(
            "rowschema.arity",
            f"第 {index + 1} 行的单元数 {count} 与 schema 列数 {len(schema.fields)} 不一致",
        )
    reader.charge(count)
    row: dict[str, Any] = {}
    for field in schema.fields:
        name = field["name"]
        tag = reader.peek()
        if tag == 0xC0:
            if not field["nullable"]:
                raise _fail("rowschema.null_forbidden", f"第 {index + 1} 行字段 {name} 不允许 NULL")
            reader.pos += 1
            row[name] = None
        elif tag == 0xC7:
            raw = reader.take(3, what=f"第 {index + 1} 行字段 {name}")
            if raw != MISSING_BYTES:
                raise _fail(
                    "rowschema.extension_forbidden",
                    f"第 {index + 1} 行字段 {name} 处出现非 missing 的扩展类型（只允许 c7 00 01）",
                )
            if not field["missing"]:
                raise _fail(
                    "rowschema.missing_forbidden",
                    f"第 {index + 1} 行字段 {name} 出现 missing，但 schema 声明 missing=false",
                )
            # missing：解码后省略该键
        else:
            row[name] = _decode_value(
                reader, field["type"], depth=0, where=f"第 {index + 1} 行字段 {name}"
            )
    return row


# --------------------------------------------------------------------------- #
# 便捷入口（封块侧只需要这几个）
# --------------------------------------------------------------------------- #
def encode_payload(schema: RowSchema, rows: Sequence[Mapping[str, Any]]) -> bytes:
    """完整信封字节；行数超限直接拒绝（不做截块）。"""
    if len(rows) > MAX_CHUNK_ROWS:
        raise _fail("rowschema.oversize", f"行数 {len(rows)} 超过单块上限 {MAX_CHUNK_ROWS}")
    payload = schema.payload(rows)
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise _fail(
            "rowschema.oversize",
            f"完整 payload {len(payload)} 字节超过块上限 {MAX_PAYLOAD_BYTES}",
        )
    return payload


def payload_size(schema: RowSchema, rows: Sequence[Mapping[str, Any]]) -> int:
    """完整 payload 的字节数（与 `encode_payload` 同一份字节）。"""
    return len(encode_payload(schema, rows))
