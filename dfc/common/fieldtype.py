"""算子入出参的类型闭集与取值口径（契约 §9.3.1 :995、主架构 C.4）。

为什么单独一个模块：写路径（`dfc/services/operator/operator.py` 的 `_parse_schema`）与
画布保存路径（`dfc/services/model/model.py` 的 `spec.param_values` 校验）必须用**同一份**
类型语法与取值判定；两边各写一份必然会漂移，而 operator 依赖 model、model 只能延迟
import operator（见 model.py 的 `_graph_semantics_problems`），公共口径只能放在 common。

闭集（C.4.1）：

| 类型 | 说明 |
|---|---|
| `int` | 有符号 64 位整数 |
| `float` | 64 位浮点，非有限值拒绝 |
| `decimal(p,s)` | 定精度十进制，按十进制串进出 |
| `string(n)` | 限长文本（n 为正整数；`string` 不限长） |
| `bool` | 布尔 |
| `date` | `YYYY-MM-DD` |
| `datetime` | 规范时间串（`dfc.common.codec` 写出的 `dfc-temporal-v1`：`YYYY-MM-DDTHH:MM:SS.ffffff`，带偏移的归一成 `…Z`；输入接受空格分隔与 1—6 位小数） |
| `list<…>` | 完整声明元素类型 |
| `object<a:int,…>` | 完整声明成员类型 |

裸 `list` / `object`、`any`、`int64` / `float64` / `str` 等资源专用名、任意类名、
函数 / 指针 / pickle / 私有对象一律拒绝——它们是「跑得起来的类型名」，不是平台合同，
放进来就等于把快照字节当成可执行语义（契约 :995 明令不隐式转换）。
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import math
from typing import Any

from dfc.common import codec

#: 标量闭集（画布下拉首版只允许这些类型，见契约 :995）
SCALAR_BASES: tuple[str, ...] = ("int", "float", "decimal", "string", "bool", "date", "datetime")
#: 结构类型（必须完整声明元素 / 成员）
STRUCT_BASES: tuple[str, ...] = ("list", "object")
#: 控件闭集；省略按冻结规范化规则当 `input`
CONTROLS: tuple[str, ...] = ("input", "select", "iselect")

#: 每字段选项上限、单项规范 JSON 上限、标签长度上限（契约 :995）
MAX_OPTIONS = 200
MAX_OPTION_BYTES = 8 * 1024
MAX_OPTION_LABEL = 128
#: 结构类型嵌套深度上限：再深的声明客户自己也读不出来，且没有实际算子会用到
MAX_DEPTH = 4

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

#: 提示里用的类型中文名，避免把库内写法漏给客户（§5 文案口径）
TYPE_HINTS = (
    "整数 int、浮点 float、decimal(p,s)、string(n)、布尔 bool、"
    "日期 date、日期时间 datetime，或完整声明的 list<…> / object<…>"
)
_TYPE_LABELS = {
    "int": "整数",
    "float": "浮点",
    "decimal": "定精度十进制",
    "string": "文本",
    "bool": "布尔",
    "date": "日期",
    "datetime": "日期时间",
    "list": "列表",
    "object": "对象",
}


class TypeSpecError(ValueError):
    """类型文本或取值不符合 C.4 口径；`str(exc)` 是给客户看的中文。"""


def type_label(desc: dict[str, Any]) -> str:
    return _TYPE_LABELS.get(desc.get("base", ""), "未知")


def explicit_size_problem(desc: dict[str, Any]) -> str | None:
    """裸 `decimal`/`string` 的拒绝理由（契约 `docs/design/接口契约.md:997`）。

    `:997` 的 2026-12-03 补充把口径钉死：「新写及新引用版本的 `decimal(p,s)`/`string(n)`
    不接受裸 `decimal`/`string`」。`parse_type` 本身仍按 C.4.1 的「不带括号 = 不限精度/
    不限长度」读文本——**读路径必须原样认得旧声明**（旧行原样保全、不回填猜测的长度/精度，
    见 `tests/unit/test_compiler_operator_ref.py` 对历史 `type:"any"` 行的读容忍），
    严格化只发生在写路径与试算入口，由调用方拿本函数的理由去 400/失败，而不是改读法。
    """
    base = desc.get("base")
    if base == "decimal" and "precision" not in desc:
        return "不接受裸 decimal，必须写成 decimal(精度,小数位)"
    if base == "string" and "length" not in desc:
        return "不接受裸 string，必须写成 string(长度)"
    element = desc.get("element")
    if isinstance(element, dict):
        problem = explicit_size_problem(element)
        if problem is not None:
            return f"元素类型{problem}"
    members = desc.get("members")
    if isinstance(members, dict):
        for name, member in members.items():
            problem = explicit_size_problem(member)
            if problem is not None:
                return f"成员 {name} 的类型{problem}"
    return None


def _split_top(raw: str) -> tuple[str, str | None]:
    """把 `decimal(12,2)` / `list<int>` / `object<a:int>` 拆成 (名字, 尖括号或圆括号体)。"""
    text = raw.strip()
    if not text:
        raise TypeSpecError("类型不能为空")
    # 括号可以嵌套（`list<decimal(18,2)>`、`object<a:list<int>>`），要按栈配对，
    # 否则 `list<string(8)>` 会被误判成「括号没有闭合」。
    stack: list[str] = []
    start = -1
    pairs = {"(": ")", "<": ">"}
    for index, char in enumerate(text):
        if char in pairs:
            if start < 0:
                start = index
            stack.append(pairs[char])
        elif char in (")", ">"):
            if not stack or stack[-1] != char:
                raise TypeSpecError(f"类型「{raw}」的括号没有闭合")
            stack.pop()
    if start == 0:
        raise TypeSpecError(f"类型「{raw}」缺少类型名")
    if start < 0:
        return text.lower(), None
    if stack or not text.endswith((")", ">")):
        raise TypeSpecError(f"类型「{raw}」的括号没有闭合")
    return text[:start].strip().lower(), text[start + 1 : -1].strip()


def _parse_args(body: str) -> list[str]:
    """按顶层逗号切参数；支持 `object<a:list<int>,b:string>` 这种嵌套。"""
    parts: list[str] = []
    depth = 0
    current: list[str] = []
    for char in body:
        if char in "(<":
            depth += 1
        elif char in ")>":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current))
            current = []
            continue
        current.append(char)
    tail = "".join(current)
    if tail.strip() or parts:
        parts.append(tail)
    return [part.strip() for part in parts]


def _positive_int(text: str, raw: str) -> int:
    token = text.strip()
    if not token.isdigit() or int(token) <= 0:
        raise TypeSpecError(f"类型「{raw}」的括号里要写正整数")
    return int(token)


def parse_type(raw: Any, *, depth: int = 0) -> dict[str, Any]:
    """把类型文本解析成结构描述；不在闭集里就抛 `TypeSpecError`。"""
    if not isinstance(raw, str) or not raw.strip():
        raise TypeSpecError("类型不能为空")
    if depth > MAX_DEPTH:
        raise TypeSpecError("类型的嵌套层数过多")
    name, body = _split_top(raw)
    if name in SCALAR_BASES:
        desc: dict[str, Any] = {"base": name}
        if name == "decimal":
            if body is None:
                # `decimal` 不带括号 = 不限精度：与 `string` 不带长度同口径
                return desc
            args = _parse_args(body)
            if len(args) != 2:
                raise TypeSpecError(f"类型「{raw}」要写成 decimal(精度,小数位)")
            precision = _positive_int(args[0], raw)
            scale_token = args[1].strip()
            if not scale_token.isdigit():
                raise TypeSpecError(f"类型「{raw}」的小数位要是非负整数")
            scale = int(scale_token)
            if scale > precision:
                raise TypeSpecError(f"类型「{raw}」的小数位不能大于精度")
            desc["precision"] = precision
            desc["scale"] = scale
            return desc
        if name == "string":
            if body is None:
                return desc
            args = _parse_args(body)
            if len(args) != 1:
                raise TypeSpecError(f"类型「{raw}」要写成 string(长度)")
            desc["length"] = _positive_int(args[0], raw)
            return desc
        if body is not None:
            raise TypeSpecError(f"类型「{raw}」不接受括号参数")
        return desc
    if name == "list":
        if body is None:
            raise TypeSpecError("列表类型要声明元素类型，例如 list<int>")
        args = _parse_args(body)
        if len(args) != 1:
            raise TypeSpecError(f"类型「{raw}」只能声明一个元素类型")
        return {"base": "list", "element": parse_type(args[0], depth=depth + 1)}
    if name == "object":
        if body is None:
            raise TypeSpecError("对象类型要声明成员类型，例如 object<amount:float>")
        members: dict[str, dict[str, Any]] = {}
        for part in _parse_args(body):
            if not part:
                continue
            if ":" not in part:
                raise TypeSpecError(f"类型「{raw}」的成员要写成 名称:类型")
            member_name, member_type = part.split(":", 1)
            member_name = member_name.strip()
            if not member_name:
                raise TypeSpecError(f"类型「{raw}」里有成员没有名字")
            if member_name in members:
                raise TypeSpecError(f"类型「{raw}」里的成员 {member_name} 重复")
            members[member_name] = parse_type(member_type, depth=depth + 1)
        if not members:
            raise TypeSpecError("对象类型至少要声明一个成员")
        return {"base": "object", "members": members}
    raise TypeSpecError(f"类型「{raw}」不在支持范围：{TYPE_HINTS}")


def type_text(desc: dict[str, Any]) -> str:
    """结构描述还原成规范文本（写回版本声明用）。"""
    base = desc["base"]
    if base == "decimal":
        if "precision" in desc:
            return f"decimal({desc['precision']},{desc['scale']})"
        return "decimal"
    if base == "string":
        return f"string({desc['length']})" if "length" in desc else "string"
    if base == "list":
        return f"list<{type_text(desc['element'])}>"
    if base == "object":
        members = ",".join(f"{name}:{type_text(item)}" for name, item in desc["members"].items())
        return f"object<{members}>"
    return base


def is_structural(desc: dict[str, Any]) -> bool:
    return desc["base"] in STRUCT_BASES


def _decimal_value(value: Any, desc: dict[str, Any]) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, str, decimal.Decimal)):
        raise TypeSpecError("要写成十进制数")
    try:
        parsed = decimal.Decimal(str(value)) if not isinstance(value, decimal.Decimal) else value
    except (decimal.InvalidOperation, ValueError):
        raise TypeSpecError("不是合法的十进制数") from None
    if not parsed.is_finite():
        raise TypeSpecError("不能是无限或 NaN")
    text = format(parsed, "f")
    scale = desc.get("scale")
    if scale is not None:
        used = len(text.split(".", 1)[1]) if "." in text else 0
        if used > scale:
            raise TypeSpecError(f"小数位不能超过 {scale} 位")
        # decimal(p,s) 的 p 是「整数位 + 小数位」的总位数，整数部分只能用剩下的 p-s 位
        integer_part = text.split(".", 1)[0].lstrip("-")
        room = desc["precision"] - scale
        if len(integer_part.lstrip("0")) > room:
            raise TypeSpecError(f"整数位不能超过 {room} 位")
        # 补足到声明的小数位：`1.5` 与 `1.50` 在 decimal(18,2) 上是同一个值，
        # 规范文本一致才能按值去重（否则同一选项能出现两次）。
        text = f"{text}.{'0' * scale}" if "." not in text and scale else text + "0" * (scale - used)
    return text


def _datetime_value(value: Any) -> str:
    if not isinstance(value, str):
        raise TypeSpecError("要写成日期时间文本")
    text = value.strip()
    if len(text) < 19 or text[10] not in (" ", "T") or text[13:14] != ":" or text[16:17] != ":":
        raise TypeSpecError("要写成 YYYY-MM-DD HH:MM:SS 形式")
    # 接受面与 `rowschema` 读路径一致（`Z` 与 `+HH:MM` 都是偏移），写出口径只有 codec 一份：
    # 有偏移即瞬时值（归一到 UTC 写 `…Z`），无偏移即墙时（不平移、不带偏移）。
    iso = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = dt.datetime.fromisoformat(iso)
    except ValueError:
        raise TypeSpecError("不是合法的日期时间") from None
    try:
        return codec.encode_value(parsed)
    except codec.CodecError:
        raise TypeSpecError("不是合法的日期时间") from None


def _date_value(value: Any) -> str:
    if not isinstance(value, str):
        raise TypeSpecError("要写成 YYYY-MM-DD 形式的文本")
    text = value.strip()
    try:
        parsed = dt.date.fromisoformat(text)
    except ValueError:
        raise TypeSpecError("不是合法的日期（YYYY-MM-DD）") from None
    if parsed.isoformat() != text:
        raise TypeSpecError("要写成 YYYY-MM-DD（月、日补零）")
    return text


def canonical_value(desc: dict[str, Any], value: Any) -> Any:
    """按类型口径把取值规范成可存 JSON 的表示；不合法抛 `TypeSpecError`。

    NULL 不在这里判：字段是否可空是**字段级**属性，由调用方（`value_problem`）处理。
    """
    base = desc["base"]
    if value is None:
        raise TypeSpecError("不能是空值")
    if base == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeSpecError("要写成整数（不能带引号或小数点）")
        if value < INT64_MIN or value > INT64_MAX:
            raise TypeSpecError("超出 64 位整数范围")
        return value
    if base == "float":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeSpecError("要写成数字")
        if not math.isfinite(float(value)):
            raise TypeSpecError("不能是无限或 NaN")
        return float(value)
    if base == "decimal":
        return _decimal_value(value, desc)
    if base == "string":
        if not isinstance(value, str):
            raise TypeSpecError("要写成文本")
        length = desc.get("length")
        if length is not None and len(value) > length:
            raise TypeSpecError(f"长度不能超过 {length} 个字符")
        return value
    if base == "bool":
        if not isinstance(value, bool):
            raise TypeSpecError("要写成 true 或 false")
        return value
    if base == "date":
        return _date_value(value)
    if base == "datetime":
        return _datetime_value(value)
    if base == "list":
        if not isinstance(value, list):
            raise TypeSpecError("要写成数组")
        return [canonical_value(desc["element"], item) for item in value]
    if base == "object":
        if not isinstance(value, dict):
            raise TypeSpecError("要写成对象")
        members: dict[str, Any] = {}
        for key, item in value.items():
            member = desc["members"].get(key)
            if member is None:
                raise TypeSpecError(f"没有声明成员 {key}")
            members[key] = canonical_value(member, item)
        return members
    raise TypeSpecError(f"类型「{base}」不在支持范围")


def value_problem(desc: dict[str, Any], value: Any, *, nullable: bool) -> str | None:
    """取值的可读问题描述；合法返回 None。NULL 只在 `nullable` 时放行。"""
    if value is None:
        if nullable:
            return None
        return "不能是空值（该字段不允许空）"
    try:
        canonical_value(desc, value)
    except TypeSpecError as exc:
        return str(exc)
    return None


def option_key(desc: dict[str, Any], value: Any) -> str:
    """选项去重键：按字段 codec 的规范值比较（`"1"` 与 `1` 在 int 上是同一个值）。"""
    return json.dumps(canonical_value(desc, value), sort_keys=True, ensure_ascii=False)


def option_size(value: Any) -> int:
    """单项规范 JSON 的字节数（契约 :995 的 8KiB 预算）。"""
    text = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return len(text.encode("utf-8"))
