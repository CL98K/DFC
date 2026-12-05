"""平台类型系统（架构设计 附录 C.4）。

为什么要有自己的类型系统而不是直接用 Python 类型：平台只有 7 个类型（C.4），
而 Python 里 `int`/`Decimal`/`str` 的边界完全不同。若算子只做 Python 层面的运算，
`decimal` 会被悄悄转成 float 丢精度、`date` 会被当成字符串比较。

C.4.4 的兼容矩阵是收紧的：只有「表示不变或无损加宽」才允许隐式转换，
其余一律要求显式 `cast` / `to_type`。这条规则的目的是让数据形状在冻结时就可验证，
而不是等运行期某一行才炸。
"""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

#: 平台 7 类型（C.4）。
PLATFORM_TYPES = ("int", "float", "decimal", "string", "bool", "date", "datetime")

#: DCG / 模型里常见的别名 → 平台类型。别名不做任何隐式语义扩展。
ALIASES = {
    "str": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "int64": "int",
    "int32": "int",
    "integer": "int",
    "float64": "float",
    "double": "float",
    "number": "decimal",
    "numeric": "decimal",
    "boolean": "bool",
    "timestamp": "datetime",
}

_TYPE_RE = re.compile(r"^(?P<name>[a-z]+)\s*(?:\(\s*(?P<a>\d+)\s*(?:,\s*(?P<b>\d+)\s*)?\))?$")


class TypeSpecError(ValueError):
    """类型声明本身不合法（不是数据不合法）。

    `kind` 让算子层把同一个异常映射成自己的错误码（reference_error / spec_invalid /
    type_error），调用方因此只需要 catch `OperatorError` 一种类型。
    """

    def __init__(self, message: str, *, kind: str = "type_error") -> None:
        super().__init__(message)
        self.message = message
        self.kind = kind


@dataclass(frozen=True)
class TypeSpec:
    """一个字段的类型声明：`name` + 可选精度 `precision`/`scale` 或长度 `length`。"""

    name: str
    precision: int | None = None
    scale: int | None = None
    length: int | None = None

    def __str__(self) -> str:
        if self.name == "decimal" and self.precision is not None:
            return f"decimal({self.precision},{self.scale or 0})"
        if self.name == "string" and self.length is not None:
            return f"string({self.length})"
        return self.name

    @property
    def is_numeric(self) -> bool:
        return self.name in ("int", "float", "decimal")

    @property
    def aggregatable(self) -> bool:
        """可做 sum/avg/min/max 的类型。

        decimal 被排除（C.2.7）：块内聚合走 float 会丢精度，平台明确的规则是
        「decimal 不能聚合」，宁可报错也不悄悄降级。
        """
        return self.name in ("int", "float")


def parse_type(raw: str | TypeSpec | None, *, field: str = "") -> TypeSpec:
    """解析类型声明。空声明直接拒绝——不允许「类型待定」进入冻结定义（C.2.2）。"""
    if isinstance(raw, TypeSpec):
        return raw
    if raw is None or str(raw).strip() == "":
        raise TypeSpecError(f"字段 {field or '?'} 缺少 type 声明")
    text = str(raw).strip().lower()
    match = _TYPE_RE.match(text)
    if not match:
        raise TypeSpecError(f"无法解析的类型声明：{raw!r}")
    name = ALIASES.get(match.group("name"), match.group("name"))
    if name not in PLATFORM_TYPES:
        raise TypeSpecError(f"不在平台类型集合内：{raw!r}（可用：{', '.join(PLATFORM_TYPES)}）")
    a = match.group("a")
    b = match.group("b")
    if name == "decimal":
        if a is None:
            return TypeSpec("decimal")
        precision = int(a)
        scale = int(b or 0)
        if precision <= 0 or scale < 0 or scale > precision:
            raise TypeSpecError(f"decimal 精度/标度不合法：{raw!r}")
        return TypeSpec("decimal", precision=precision, scale=scale)
    if name == "string":
        if a is None:
            return TypeSpec("string")
        length = int(a)
        if length <= 0:
            raise TypeSpecError(f"string 长度不合法：{raw!r}")
        return TypeSpec("string", length=length)
    if a is not None or b is not None:
        raise TypeSpecError(f"类型 {name} 不接受精度/长度参数：{raw!r}")
    return TypeSpec(name)


#: C.4.4 兼容矩阵：`src` 的值可以直接当 `dst` 用（隐式）。
COMPATIBLE: dict[str, frozenset[str]] = {
    "int": frozenset({"int", "float", "decimal", "string"}),
    "float": frozenset({"float"}),
    "decimal": frozenset({"decimal"}),
    "string": frozenset({"string"}),
    "bool": frozenset({"bool", "string"}),
    "date": frozenset({"date", "datetime", "string"}),
    "datetime": frozenset({"datetime"}),
}


def compatible(src: TypeSpec, dst: TypeSpec) -> bool:
    """`src` 的值能否直接赋给 `dst`（不改变表示）。"""
    if src.name == dst.name:
        return True
    return dst.name in COMPATIBLE.get(src.name, frozenset())


# ---- 运行期值处理 -------------------------------------------------------
def check_value(value: object, spec: TypeSpec, *, field: str) -> object:
    """校验一个值是否符合声明类型；不符合抛 `TypeSpecError`（C.2.2 不做自动转换）。"""
    if value is None:
        return None
    name = spec.name
    if name == "int":
        # bool 是 int 子类，必须显式排除：True 不该被当成 1 存进 int 列。
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeSpecError(f"{field}: 期望 int，得到 {type(value).__name__}")
        return value
    if name == "float":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeSpecError(f"{field}: 期望 float，得到 {type(value).__name__}")
        return float(value)
    if name == "decimal":
        if isinstance(value, Decimal):
            return value
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            raise TypeSpecError(f"{field}: decimal 只接受十进制字符串或整数，得到 {type(value).__name__}")
        try:
            return Decimal(str(value))
        except InvalidOperation as exc:
            raise TypeSpecError(f"{field}: 不是合法十进制数：{value!r}") from exc
    if name == "string":
        if not isinstance(value, str):
            raise TypeSpecError(f"{field}: 期望 string，得到 {type(value).__name__}")
        if spec.length is not None and len(value) > spec.length:
            raise TypeSpecError(f"{field}: 长度 {len(value)} 超过声明 {spec.length}")
        return value
    if name == "bool":
        if not isinstance(value, bool):
            raise TypeSpecError(f"{field}: 期望 bool，得到 {type(value).__name__}")
        return value
    if name == "date":
        if isinstance(value, dt.datetime):
            raise TypeSpecError(f"{field}: 期望 date，得到 datetime")
        if not isinstance(value, dt.date):
            raise TypeSpecError(f"{field}: 期望 date，得到 {type(value).__name__}")
        return value
    if name == "datetime":
        if not isinstance(value, dt.datetime):
            raise TypeSpecError(f"{field}: 期望 datetime，得到 {type(value).__name__}")
        return value
    raise TypeSpecError(f"{field}: 未处理的类型 {name}")


def cast_value(value: object, src: TypeSpec, dst: TypeSpec, *, field: str) -> object:
    """显式转换（`cast` 算子 / `to_type` 清洗动作）。

    允许的路径比兼容矩阵宽（这是「显式要求转换」的意义），但仍是封闭集合：
    任何会产生歧义的转换（string→int 的非数字、float→int 的截断）都报错。
    """
    if value is None:
        return None
    if src.name == dst.name:
        return check_value(value, dst, field=field)
    pair = (src.name, dst.name)
    if pair in (("int", "string"), ("float", "string"), ("decimal", "string"), ("bool", "string")):
        if dst.length is not None and len(str(value)) > dst.length:
            raise TypeSpecError(f"{field}: 转换后长度超过 {dst.length}")
        return str(value)
    if pair == ("string", "int"):
        return check_value(int(_strict_int_text(value, field=field)), dst, field=field)
    if pair == ("string", "float"):
        return check_value(float(_strict_float_text(value, field=field)), dst, field=field)
    if pair == ("string", "decimal"):
        return check_value(Decimal(value), dst, field=field)
    if pair == ("string", "bool"):
        text = value.strip().lower()
        if text in ("true", "1"):
            return True
        if text in ("false", "0"):
            return False
        raise TypeSpecError(f"{field}: 无法把 {value!r} 转成 bool")
    if pair == ("string", "date"):
        return check_value(dt.date.fromisoformat(value.strip()), dst, field=field)
    if pair == ("datetime", "string"):
        return value.isoformat(sep="T")
    if pair == ("date", "datetime"):
        return dt.datetime.combine(value, dt.time.min)
    if pair == ("date", "string"):
        return value.isoformat()
    if pair == ("bool", "int"):
        return int(value)
    raise TypeSpecError(f"{field}: 不允许的显式转换 {src.name} → {dst.name}（C.4.4）")


def _strict_int_text(value: object, *, field: str) -> str:
    if not isinstance(value, str):
        raise TypeSpecError(f"{field}: 期望十进制字符串，得到 {type(value).__name__}")
    text = value.strip()
    if not re.fullmatch(r"[+-]?\d+", text):
        raise TypeSpecError(f"{field}: 不是整数文本：{value!r}")
    return text


def _strict_float_text(value: object, *, field: str) -> str:
    if not isinstance(value, str):
        raise TypeSpecError(f"{field}: 期望数字字符串，得到 {type(value).__name__}")
    text = value.strip()
    if not re.fullmatch(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?", text):
        raise TypeSpecError(f"{field}: 不是数字文本：{value!r}")
    return text


# ---- 规范载荷解码（冻结块 → 算子输入）----------------------------------
# 为什么方向是「还原」而不是「转换」：冻结块里存的是**规范表示**
# （`dfc/common/codec.py::encode_value`：decimal → 十进制字符串、date/datetime →
# ISO 文本，因为 msgpack/JSON 装不下这些类型；int/float/bool 原样保留）。计算侧拿到的
# 就是这种规范值，必须先按**冻结 schema 声明的类型**还原成原生值，否则 `abs("7.25")`
# 这类运算第一行就炸，一条含数值列的模型 100% 跑不通。
# C.2.2 禁止的是「算子内部悄悄转换」，不覆盖「按声明类型解码冻结载荷」——后者是把字符串
# 还原成它本来声明的类型，不改变任何表示，也不做加宽之外的隐式转换。
def decode_value(value: object, spec: TypeSpec, *, field: str = "") -> object:
    """把规范载荷值还原成 `spec` 声明的原生值；已符合类型的值原样返回（幂等）。"""
    if value is None:
        return None
    name = spec.name
    if name in ("date", "datetime"):
        return _decode_temporal(value, spec, field=field)
    if isinstance(value, str):
        if name == "string":
            return check_value(value, spec, field=field)
        if name == "int":
            return check_value(int(_strict_int_text(value, field=field)), spec, field=field)
        if name == "float":
            return check_value(float(_strict_float_text(value, field=field)), spec, field=field)
        if name == "decimal":
            try:
                return check_value(Decimal(value.strip()), spec, field=field)
            except InvalidOperation as exc:
                raise TypeSpecError(f"{field}: 不是合法十进制数：{value!r}") from exc
        if name == "bool":
            text = value.strip().lower()
            if text in ("true", "1"):
                return True
            if text in ("false", "0"):
                return False
            raise TypeSpecError(f"{field}: 无法把 {value!r} 还原成 bool")
    if name == "decimal" and not isinstance(value, bool) and isinstance(value, (int, float)):
        # 规范表示里 decimal 一定是字符串；这里兜的是上游算子已经算出数值的路径。
        try:
            return check_value(Decimal(str(value)), spec, field=field)
        except InvalidOperation as exc:
            raise TypeSpecError(f"{field}: 不是合法十进制数：{value!r}") from exc
    return check_value(value, spec, field=field)


def decode_row(row: object, schema: Schema, *, unknown: str = "keep") -> dict[str, object]:
    """按 schema 解码一行；`unknown` 决定 schema 外字段的去留（keep/error）。"""
    if not isinstance(row, dict):
        raise TypeSpecError(f"行必须是字典，得到 {type(row).__name__}")
    decoded: dict[str, object] = {}
    for key, value in row.items():
        field = schema.get(str(key))
        if field is None:
            if unknown == "error":
                raise TypeSpecError(f"未声明的字段 {key!r}")
            decoded[str(key)] = value
            continue
        decoded[str(key)] = decode_value(value, field.type, field=str(key))
    return decoded


def _decode_temporal(value: object, spec: TypeSpec, *, field: str) -> object:
    if isinstance(value, str):
        text = value.strip()
        try:
            if spec.name == "date":
                return check_value(dt.date.fromisoformat(text), spec, field=field)
            return check_value(dt.datetime.fromisoformat(text.replace("Z", "+00:00")), spec, field=field)
        except ValueError as exc:
            raise TypeSpecError(f"{field}: 不是合法 {spec.name} 文本：{value!r}") from exc
    return check_value(value, spec, field=field)


@dataclass(frozen=True)
class Field:
    """虚拟表里的一个字段。`optional=False` 时取不到值即 `KeyError`（C.2.5）。"""

    name: str
    type: TypeSpec
    nullable: bool = True
    optional: bool = False
    source: str | None = None


class Schema:
    """有序字段表。顺序即输出列顺序（D.3：中间层不得改字段顺序）。"""

    def __init__(self, fields: list[Field] | tuple[Field, ...] = ()) -> None:
        self._fields: dict[str, Field] = {}
        for field in fields:
            if field.name in self._fields:
                raise TypeSpecError(f"字段重复声明：{field.name}", kind="spec_invalid")
            self._fields[field.name] = field

    @property
    def fields(self) -> tuple[Field, ...]:
        return tuple(self._fields.values())

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(self._fields)

    def get(self, name: str) -> Field | None:
        return self._fields.get(name)

    def require(self, name: str, *, why: str = "") -> Field:
        field = self._fields.get(name)
        if field is None:
            raise TypeSpecError(
                f"未声明的字段 {name!r}" + (f"（{why}）" if why else ""), kind="reference_error"
            )
        return field

    def with_field(self, field: Field, *, replace: bool = False) -> "Schema":
        if field.name in self._fields and not replace:
            raise TypeSpecError(f"字段已存在：{field.name}（同一 to 重复映射，C.2.1）", kind="spec_invalid")
        fields = list(self._fields.values())
        if replace and field.name in self._fields:
            fields = [field if f.name == field.name else f for f in fields]
        else:
            fields.append(field)
        return Schema(fields)

    def without(self, *names: str) -> "Schema":
        drop = set(names)
        return Schema([f for f in self._fields.values() if f.name not in drop])

    def select(self, names: list[str] | tuple[str, ...]) -> "Schema":
        return Schema([self.require(n) for n in names])

    def __len__(self) -> int:
        return len(self._fields)

    def __contains__(self, name: object) -> bool:
        return name in self._fields

    def to_json(self) -> list[dict[str, object]]:
        return [
            {
                "name": f.name,
                "type": str(f.type),
                "nullable": f.nullable,
                "optional": f.optional,
                "source": f.source,
            }
            for f in self._fields.values()
        ]

    @classmethod
    def from_json(cls, rows: list[dict[str, object]]) -> "Schema":
        return cls(
            [
                Field(
                    name=str(row["name"]),
                    type=parse_type(row.get("type"), field=str(row["name"])),
                    nullable=bool(row.get("nullable", True)),
                    optional=bool(row.get("optional", False)),
                    source=row.get("source"),  # type: ignore[arg-type]
                )
                for row in rows
            ]
        )