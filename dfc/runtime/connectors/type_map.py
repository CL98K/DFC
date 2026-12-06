"""连接器侧的类型映射与源值适配（《文档与实现差异》§3.3 第 52 条）。

系统里有三层类型口径，**刻意不合并**成一份宽泛的运行词表：

1. 声明层 ``dfc.common.fieldtype``：7 个标量（int/float/decimal/string/bool/date/datetime）
   加 2 个结构（list/object）。画布字段、算子端口用它，``parse_type`` 是唯一入口，
   闭集外一律 ``TypeSpecError``。
2. 冻结层 ``dfc.common.rowschema``：行 schema S 的 ``kind``
   （int64/float64/decimal/string/bool/binary/date/datetime/list/object），
   给 DCG 端口与块编码用，``_union_type`` 是声明层到它的唯一映射点。
3. 连接器层（本模块）：驱动原生类型与驱动原生值 → 上面两层的**无损**改写。

连接器只做两件事，做不到就失败关闭（``ConnError("encoding", …)``，与块编码一族同 kind）：

- :func:`infer_declaration`：抽样值 → **合法**的声明文本。绝不产出 ``str`` / ``null`` /
  ``object``（裸）/ ``any`` 这类「跑得起来但不属于闭集」的 token ——
  ``fieldtype.parse_type`` 会直接拒绝它们，而接画布时会真的走到那里。
- :func:`adapt_value` / :func:`adapt_rows`：驱动原生值（UUID / ObjectId / Decimal128 /
  memoryview / tz-naive datetime…）→ 冻结 kind 认识的值。方向由 kind 决定：
  **decimal 永不经过 float，float 永不接收 decimal**，int 不改写成 bool，date 不升成 datetime。

本模块不做的事：改十进制精度、把结构体压成文本、给未声明的成员兜底、猜 JSON 的形状。
"""

from __future__ import annotations

import datetime as dt
import decimal
import uuid
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from dfc.common import fieldtype
from dfc.runtime.connectors.base import ConnError

__all__ = [
    "BASE_KINDS",
    "KIND_BASES",
    "adapt_rows",
    "adapt_value",
    "classify_value",
    "declaration_problem",
    "field_kinds",
    "infer_declaration",
    "row_adaptor",
]

#: 冻结 kind → 声明层 base。``binary`` 没有声明层对应（见报告「未覆盖」），故不在此表。
KIND_BASES: dict[str, str] = {
    "int64": "int",
    "float64": "float",
    "decimal": "decimal",
    "string": "string",
    "bool": "bool",
    "date": "date",
    "datetime": "datetime",
    "list": "list",
    "object": "object",
}

#: 声明层 base → 冻结 kind（``rowschema._union_type`` 的逆映射）。
BASE_KINDS: dict[str, str] = {base: kind for kind, base in KIND_BASES.items()}

#: 抽样推断只可能产出这些 base：结构（list/object）必须由人显式声明成员，不猜。
_INFERRABLE = ("bool", "int", "float", "decimal", "string", "date", "datetime")

#: 单类抽样值 → 声明 base。
_CLASS_BASES: dict[str, str] = {
    "bool": "bool",
    "int": "int",
    "float": "float",
    "decimal": "decimal",
    "string": "string",
    "date": "date",
    "datetime": "datetime",
}

#: float64 能精确表示的整数上界（int→float 只在无损时允许）。
_MAX_EXACT_FLOAT_INT = 2**53

#: 声明层 decimal 的精度上限（超过就不猜，交给显式声明）。
_MAX_DECIMAL_PRECISION = 38


def _fail(where: str, kind_label: str, detail: str) -> ConnError:
    prefix = f"字段 {where}" if where else "该列"
    return ConnError("encoding", f"{prefix}按 {kind_label} 取不到无损值：{detail}")


def _frozen_kind(kind: Any) -> str:
    """接受冻结 kind 或声明 base，统一成冻结 kind；认不出就失败关闭。"""
    text = str(kind or "").strip()
    if text in KIND_BASES:
        return text
    if text in BASE_KINDS:
        return BASE_KINDS[text]
    raise ConnError(
        "encoding",
        f"未知的冻结类型 {text!r}：只接受 {sorted(KIND_BASES)} 或声明 base {sorted(BASE_KINDS)}",
    )


# --------------------------------------------------------------------------- #
# 值的类别
# --------------------------------------------------------------------------- #
def classify_value(value: Any) -> str:
    """把一个驱动原生值归类到「源侧类别」。

    返回 ``null`` / ``bool`` / ``int`` / ``float`` / ``decimal`` / ``string`` / ``date`` /
    ``datetime`` / ``binary`` / ``struct`` / ``interval`` / ``opaque``。
    ``interval`` 与 ``opaque`` 没有平台表示（见报告「未覆盖」），只用于给出可读的拒绝理由。
    """
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, decimal.Decimal):
        return "decimal"
    if isinstance(value, dt.datetime):
        return "datetime"
    if isinstance(value, dt.date):
        return "date"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "binary"
    if isinstance(value, uuid.UUID):
        return "string"
    if isinstance(value, dt.timedelta):
        return "interval"
    name = type(value).__name__
    # bson 是可选依赖：用形状判断，避免 import 失败（并容忍其它 BSON 实现的同形对象）。
    if name == "Decimal128" and hasattr(value, "to_decimal"):
        return "decimal"
    if name in ("ObjectId", "BSONObjectId"):
        return "string"
    if isinstance(value, (Mapping, list, tuple, set, frozenset)):
        return "struct"
    return "opaque"


# --------------------------------------------------------------------------- #
# 抽样 → 合法声明
# --------------------------------------------------------------------------- #
def _decimal_span(values: list[decimal.Decimal]) -> tuple[int, int] | None:
    """一组 Decimal 需要的 ``(precision, scale)``；算不出（含非数、超上限）返回 None。"""
    scale = 0
    int_digits = 0
    for value in values:
        if not value.is_finite():
            return None
        sign, digits, exponent = value.as_tuple()
        del sign
        exponent = int(exponent)
        scaled = max(-exponent, 0)
        whole = max(len(digits) + exponent, 0)
        scale = max(scale, scaled)
        int_digits = max(int_digits, whole)
    precision = max(int_digits + scale, scale, 1)
    if precision > _MAX_DECIMAL_PRECISION:
        return None
    return precision, scale


def _scalar_declaration(values: list[Any], where: str) -> str | None:
    """一组标量值 → 闭集内的标量声明；混不出干净结果（或含结构）返回 None。"""
    if not values:
        return None
    classes = {classify_value(value) for value in values}
    if len(classes) == 1:
        base = _CLASS_BASES.get(next(iter(classes)))
        if base is None:
            return None
        if base == "decimal":
            span = _decimal_span([_as_decimal(value, where) for value in values])
            return f"decimal({span[0]},{span[1]})" if span is not None else None
        return base
    if classes <= {"int", "decimal"}:
        span = _decimal_span([_as_decimal(value, where) for value in values])
        return f"decimal({span[0]},{span[1]})" if span is not None else None
    if classes <= {"int", "float"}:
        exact = all(
            not isinstance(value, int) or abs(value) <= _MAX_EXACT_FLOAT_INT for value in values
        )
        return "float" if exact else None
    return None


def _member_name_ok(name: str) -> bool:
    return bool(name) and not any(char in name for char in ",:<>") and not any(
        char.isspace() for char in name
    )


def _struct_declaration(values: list[Any], where: str) -> tuple[str, str | None]:
    """结构值 → ``list<…>`` / ``object<…>``；形状或成员推不出就退到 string 并说明。

    只推一层标量成员：嵌套结构（list<object<…>>）不猜，交给人显式声明。
    """
    label = f"字段 {where}" if where else "该列"
    if all(isinstance(value, Mapping) for value in values):
        keys: list[str] = []
        for value in values:
            for key in value:
                if str(key) not in keys:
                    keys.append(str(key))
        if not keys:
            return "string", f"{label}的抽样里都是空映射，没有可推断的成员"
        if not all(_member_name_ok(key) for key in keys):
            return "string", f"{label}的成员名里含 , : < > 或空白，无法写进 object<…>"
        parts: list[str] = []
        for key in keys:
            members = [value.get(key) for value in values]
            declaration = _scalar_declaration(
                [item for item in members if item is not None], where
            )
            if declaration is None:
                return "string", (
                    f"{label}的成员 {key} 推断不出单一标量类型，需要显式声明 object<…>"
                )
            parts.append(f"{key}:{declaration}")
        return "object<" + ",".join(parts) + ">", None
    if all(isinstance(value, (list, tuple)) for value in values):
        elements = [item for value in values for item in (value or ())]
        # 列表元素可以有 NULL：元素本身的空值不影响元素类型，只影响元素可空性。
        present = [item for item in elements if item is not None]
        if not present:
            return "string", f"{label}的抽样里都是空列表，推不出元素类型"
        declaration = _scalar_declaration(present, where)
        if declaration is None:
            return "string", f"{label}是列表但元素类型不统一，需要显式声明 list<…>"
        return f"list<{declaration}>", None
    return "string", f"{label}的抽样里映射与列表混存，形状不一致，需要显式声明"


def infer_declaration(values: Iterable[Any], *, where: str = "") -> tuple[str, str | None]:
    """抽样值 → ``(声明文本, 说明)``。

    声明文本一定落在 ``fieldtype`` 闭集内（``decimal`` 给 ``decimal(p,s)``，结构给
    ``list<…>``/``object<…>``）；说明是给人看的补充，例如「整列为 NULL」「混合类型按
    string 提，需要显式转换」。
    """
    present = [value for value in values if value is not None]
    label = f"字段 {where}" if where else "该列"
    if not present:
        return "string", f"{label}在抽样里全是 NULL，没有可推断的类型；先声明 string 并补上实际类型"

    classes = {classify_value(value) for value in present}
    if classes == {"struct"}:
        return _struct_declaration(present, where)

    if len(classes) == 1:
        cls = next(iter(classes))
        base = _CLASS_BASES.get(cls)
        if base is not None:
            if base == "decimal":
                span = _decimal_span([_as_decimal(value, where) for value in present])
                if span is not None:
                    return f"decimal({span[0]},{span[1]})", None
                return (
                    "decimal",
                    f"{label}的十进制精度超过 {_MAX_DECIMAL_PRECISION} 位，需要显式声明 decimal(p,s)",
                )
            if base == "string":
                return "string", f"{label}按文本提；写路径要按数据补 string(长度)"
            return base, None
        if cls == "binary":
            return "string", (
                f"{label}是二进制值，平台闭集里没有 binary 声明；"
                "要原样保真得走显式编码（如十六进制文本），不能当 string 直接声明"
            )
        if cls == "interval":
            return "string", f"{label}是区间值（interval），平台没有对应类型；只能显式转成文本"
        return "string", f"{label}的值类型不在平台闭集内（{cls}），只能显式转成文本"

    if classes <= {"int", "decimal"}:
        span = _decimal_span([_as_decimal(value, where) for value in present])
        if span is not None:
            return (
                f"decimal({span[0]},{span[1]})",
                f"{label}混有整数与十进制，按十进制提（整数是精确子集）",
            )
    if classes <= {"int", "float"}:
        big = [
            value
            for value in present
            if isinstance(value, int) and abs(value) > _MAX_EXACT_FLOAT_INT
        ]
        if not big:
            return "float", f"{label}混有整数与浮点，整数在 2^53 内可精确升为浮点"
        return "string", f"{label}的整数超过 2^53，转浮点会丢精度；需要显式声明"

    shown = "、".join(sorted(classes))
    return "string", (
        f"{label}混有多种值类型（{shown}），只能按文本提；"
        "声明 string 后，非文本值需要显式转换才能编码"
    )


def declaration_problem(text: str) -> str | None:
    """校验一段声明文本是否属于闭集：合法返回 None，否则返回原因（测试与报告用）。"""
    try:
        fieldtype.parse_type(text)
    except (fieldtype.TypeSpecError, TypeError, ValueError) as exc:  # noqa: BLE001 - 统一成文本
        return str(exc)
    return None


# --------------------------------------------------------------------------- #
# 源值 → 冻结值
# --------------------------------------------------------------------------- #
def _as_text(value: Any, where: str) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    name = type(value).__name__
    if name == "Decimal128" and hasattr(value, "to_decimal"):
        return format(value.to_decimal(), "f")
    if name in ("ObjectId", "BSONObjectId"):
        return str(value)
    raise _fail(
        where,
        "string",
        f"{name} 不是文本；文本列不接受数值或二进制，需要显式转换或改声明",
    )


def _as_decimal(value: Any, where: str) -> decimal.Decimal:
    if isinstance(value, decimal.Decimal):
        return value
    if isinstance(value, bool):
        raise _fail(where, "decimal", "布尔值不是十进制数")
    if isinstance(value, int):
        return decimal.Decimal(value)
    if isinstance(value, float):
        # 台账明令禁止的隐式浮点化：浮点的二进制尾数会把 0.1 变成 0.1000000000000000055…
        raise _fail(where, "decimal", "拒绝用浮点中转 decimal；十进制列只接受精确值")
    if isinstance(value, str):
        text = value.strip()
        try:
            result = decimal.Decimal(text)
        except decimal.InvalidOperation:
            raise _fail(where, "decimal", f"文本 {value!r} 不是十进制数") from None
        if not result.is_finite():
            raise _fail(where, "decimal", f"文本 {value!r} 不是有限十进制数")
        return result
    name = type(value).__name__
    if name == "Decimal128" and hasattr(value, "to_decimal"):
        return _as_decimal(value.to_decimal(), where)
    raise _fail(where, "decimal", f"{name} 不是十进制数")


def _as_float(value: Any, where: str) -> float:
    if isinstance(value, float):
        return value
    if isinstance(value, bool):
        raise _fail(where, "float", "布尔值不是浮点数")
    if isinstance(value, int):
        if abs(value) <= _MAX_EXACT_FLOAT_INT:
            return float(value)
        raise _fail(where, "float", f"整数 {value} 超过 2^53，转浮点会丢精度")
    if isinstance(value, decimal.Decimal) or type(value).__name__ == "Decimal128":
        raise _fail(where, "float", "拒绝把 decimal 隐式转成浮点；需要显式声明 decimal 或显式转换")
    raise _fail(where, "float", f"{type(value).__name__} 不是浮点数")


def _as_int(value: Any, where: str) -> int:
    if isinstance(value, bool):
        raise _fail(where, "int", "布尔值不是整数")
    if isinstance(value, int):
        return value
    raise _fail(where, "int", f"{type(value).__name__} 不是整数；不自动截断或取整")


def _adapt_binary(value: Any, where: str) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise _fail(where, "binary", f"{type(value).__name__} 不是二进制；文本请用 string 声明")


def _adapt_struct(value: Any, kind: str, where: str) -> Any:
    if kind == "object":
        if isinstance(value, Mapping):
            return dict(value)
        raise _fail(where, "object", f"{type(value).__name__} 不是映射")
    if isinstance(value, (set, frozenset)):
        raise _fail(where, "list", "集合没有确定的顺序，不能当列表")
    if isinstance(value, (str, bytes, bytearray, memoryview)):
        raise _fail(where, "list", f"{type(value).__name__} 是标量，不是序列")
    if isinstance(value, list):
        return list(value)
    if isinstance(value, tuple):
        return list(value)
    raise _fail(where, "list", f"{type(value).__name__} 不是序列")


def adapt_value(
    value: Any,
    kind: Any,
    *,
    where: str = "",
    assume_utc: bool = False,
) -> Any:
    """驱动原生值 → 冻结 kind 认识的值；做不到就 ``ConnError("encoding", …)``。

    ``kind`` 可以是冻结 kind（``int64``/``float64``/…）或声明 base（``int``/``float``/…）。
    ``assume_utc``：源侧没有时区信息但语义上是 UTC 的场合（BSON 的 datetime 就是这种），
    显式打开它才会补 UTC，其它情况一律不猜（``rowschema`` 的 instant 会继续拒绝 naive 值）。
    """
    if value is None:
        return None
    frozen = _frozen_kind(kind)
    if frozen == "string":
        return _as_text(value, where)
    if frozen == "decimal":
        return _as_decimal(value, where)
    if frozen == "float64":
        return _as_float(value, where)
    if frozen == "int64":
        return _as_int(value, where)
    if frozen == "binary":
        return _adapt_binary(value, where)
    if frozen in ("list", "object"):
        return _adapt_struct(value, frozen, where)
    if frozen == "bool":
        if isinstance(value, bool):
            return value
        raise _fail(where, "bool", f"{type(value).__name__} 不是布尔值")
    if frozen == "date":
        if isinstance(value, dt.datetime):
            raise _fail(where, "date", "带时刻的值不能当日期；要日期就显式取 .date()")
        if isinstance(value, (dt.date, str)):
            # 文本形态交给 rowschema.temporal_date_text 校验：解析只在一处，别在这里重复。
            return value
        raise _fail(where, "date", f"{type(value).__name__} 不是日期")
    if frozen == "datetime":
        if isinstance(value, str):
            # 文件/消息源的时间本来就是 ISO 文本；wall/instant 口径同样交给 rowschema 判。
            return value
        if not isinstance(value, dt.datetime):
            raise _fail(where, "datetime", f"{type(value).__name__} 不是时刻")
        if assume_utc:
            # 瞬时语义一律落到 UTC：源侧 naive 视为 UTC，带时区的换成 UTC 再交行编解码。
            if value.tzinfo is None:
                return value.replace(tzinfo=dt.timezone.utc)
            return value.astimezone(dt.timezone.utc)
        return value
    raise ConnError("encoding", f"未知的冻结类型 {frozen!r}")  # pragma: no cover - _frozen_kind 已挡


def field_kinds(schema: Any) -> dict[str, str]:
    """从冻结行 schema 取 ``{字段名: kind}``。"""
    fields = getattr(schema, "fields", None)
    if not fields:
        raise ConnError(
            "encoding",
            "冻结行 schema 缺失或为空，无法按类型适配源值（读路径必须带 row_schema）",
        )
    kinds: dict[str, str] = {}
    for item in fields:
        if not isinstance(item, Mapping):
            raise ConnError("encoding", f"冻结行 schema 的字段项不是映射：{type(item).__name__}")
        name = str(item.get("name") or "")
        typ = item.get("type") or {}
        kind = str(typ.get("kind") or "") if isinstance(typ, Mapping) else ""
        if not name or not kind:
            raise ConnError("encoding", f"冻结行 schema 的字段项缺少 name/type.kind：{item!r}")
        kinds[name] = kind
    return kinds


def row_adaptor(
    schema: Any, *, where: str = "", assume_utc: bool = False
) -> Callable[[Mapping[str, Any]], dict[str, Any]]:
    """按冻结 schema 预制一个「单行适配器」（热路径上避免每行重算字段表）。"""
    kinds = field_kinds(schema)
    prefix = f"{where}." if where else ""

    def adapt(row: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(row, Mapping):
            raise ConnError("encoding", f"源行不是映射（{type(row).__name__}）")
        item: dict[str, Any] = {}
        for name, value in row.items():
            key = str(name)
            kind = kinds.get(key)
            if kind is None:
                item[name] = value
                continue
            item[name] = adapt_value(value, kind, where=f"{prefix}{key}", assume_utc=assume_utc)
        return item

    return adapt


def adapt_rows(
    rows: Iterable[Mapping[str, Any]],
    schema: Any,
    *,
    where: str = "",
    assume_utc: bool = False,
) -> list[dict[str, Any]]:
    """按冻结 schema 逐字段适配一批源行（未声明成员原样保留，由编码层裁定）。"""
    adapt = row_adaptor(schema, where=where, assume_utc=assume_utc)
    return [adapt(row) for row in rows]
