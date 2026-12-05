"""时间类 2 个 DCG 表达式函数（架构设计 C.1.2 `:4823-4824`）。

逐条照表（引号内是表原文要点）：

- `:4823` `$fromMillis(milliseconds: N, picture: S=U)` → `S` 或 `U`；单值。
  「仅 1—2 参，无时区参数；省略/`None` 格式为 UTC 毫秒 ISO 串；无效日期/格式/
  布尔 → `U`。」
- `:4824` `$toMillis(timestamp: S)` → `I` 或 `U`；单值。
  「仅一参 ISO 8601；无时区按 UTC，秒小数截为毫秒；类型/解析失败 → `U`。」

## 时区口径（表只写「无时区参数」「无时区按 UTC」，其余是本模块的判断）

全程 UTC，没有本地时区分支，所以结果不随机器的 `TZ` 变化：

- `$fromMillis` **不接受**时区入参（表：「无时区参数」），默认输出以 `Z` 结尾；
- `$toMillis` 只在输入自带 `Z` 或 `±HH:MM` / `±HHMM` 偏移时按输入偏移换算，
  不带偏移即当 UTC（表：「无时区按 UTC」）；
- 「秒小数截为毫秒」＝丢多余位数而不是四舍五入：`.123456` → `123`。

## `picture` 的取用范围（表没有定义 picture 的语法）

表只把 `picture` 列为可选参数并规定「无效格式 → U」，没有给出图样语法。本模块
实现 DateTimeFormat 的**十进制整数子集**，其余一律按「无效格式」返回 `U` —— 宁可不
出值，也不编一个与 DCG 不一致的字符串。支持：

- 分量：`Y`（年）`M`（月）`D`（日）`H`（0-23 时）`h`（1-12 时）`m`（分）
  `s`（秒）`f`（毫秒）`Z` / `z`（UTC 偏移，`z` 带 `GMT` 前缀）；
- 图样：`[Y0001]-[M01]-[D01]` 这种「分量 + 数字掩码」，`0`-`9` 都是必填位数
  （不足补零），分隔符只认 `- : . / ,`，同一字符等距出现时按节重复；
- 字面量：方括号外的字符原样输出，`[[` / `]]` 表示字面量方括号；
- `[Z01:01t]` 的尾部 `t`：UTC 偏移为零时输出 `Z`（本模块偏移恒为零，故恒为 `Z`）。

不支持（→ `U`）：月份/星期名（`[MNn]`、`[FNn]`）、罗马/字母/英文单词图
（`A` `a` `I` `i` `w` `W` `Ww`）、宽度修饰（`,2-4`）、周/年积日等分量
（`d` `F` `W` `w` `X` `x`）、`C` / `E`；以及未闭合的 `[`、空分量、无数字位的图样。
"""

from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from typing import Any

from . import FunctionSpec, register, undefined

_UTC = dt.timezone.utc
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=_UTC)

#: 支持的分量。`P`（am/pm）与 `C`/`E` 不在内：表未要求，实现不猜。
_COMPONENTS = frozenset("YMDHhmsfZz")

#: 图样里允许当分隔符的字符（其它字符视为不支持的图样，如字母/罗马数字图）。
_SEP_CHARS = frozenset("-:./,")

#: 分量不带掩码时的补全（与 DCG `_FMS_DEFAULT` 对齐），没有默认值的分量要求显式掩码。
_DEFAULT_PICTURE = {
    "Y": "0001",
    "M": "01",
    "D": "01",
    "d": "01",
    "H": "01",
    "h": "01",
    "m": "01",
    "s": "01",
    "f": "1",
    "Z": "01:01",
    "z": "01:01",
}

#: ISO 8601：日期必选，时间与秒可选，偏移可选（与 DCG `_tms` 的形态一致）。
_ISO_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})"
    r"(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?"
    r"\s*(Z|[+-]\d{2}:?\d{2})?$"
)


def _is_number(value: Any) -> bool:
    """`N`：整数/浮点/Decimal。`bool` 是 `int` 的子类，调用点单独排除。"""
    return type(value) is int or type(value) is float or isinstance(value, Decimal)


def _iso_millis(moment: dt.datetime) -> str:
    """UTC 毫秒 ISO 串。手写补零：`strftime("%Y")` 对 4 位以下的年不补零。"""
    return (
        f"{moment.year:04d}-{moment.month:02d}-{moment.day:02d}"
        f"T{moment.hour:02d}:{moment.minute:02d}:{moment.second:02d}"
        f".{moment.microsecond // 1000:03d}Z"
    )


def _parse_decimal(pattern: str) -> tuple[int, list[tuple[int, str]], int] | None:
    """十进制整数图样 → `(必填位数, [(距右端位置, 分隔符)], 节宽)`；不支持返回 `None`。

    `0`-`9` 都是必填位（与 DCG `_fms_int_fmt` 的十进制分支一致：`[M01]` 两位、
    `[Y0001]` 四位）；`#` 是可选的最高位，只参与位置计数、不参与补零。
    """
    mandatory = 0
    position = 0
    seps: list[tuple[int, str]] = []
    for char in reversed(pattern):
        if "0" <= char <= "9":
            position += 1
            mandatory += 1
        elif char == "#":
            position += 1
        elif char in _SEP_CHARS:
            seps.append((position, char))
        else:
            return None
    if mandatory == 0:
        return None
    regular = 0
    if seps:
        first = seps[0][0]
        even = all(pos == first * (index + 1) for index, (pos, _) in enumerate(seps))
        if even and len({char for _, char in seps}) == 1:
            regular = first
    return mandatory, seps, regular


def _format_int(value: int, mandatory: int, seps: list[tuple[int, str]], regular: int) -> str | None:
    """按图样格式化非负整数；分隔符落在数字之外（如位数不够）返回 `None`。"""
    text = str(value)
    pad = mandatory - len(text)
    if pad > 0:
        text = "0" * pad + text
    if regular:
        count = (len(text) - 1) // regular
        for index in range(count, 0, -1):
            point = len(text) - index * regular
            text = text[:point] + seps[0][1] + text[point:]
        return text
    for position, char in reversed(seps):
        point = len(text) - position
        if point < 0:
            return None
        text = text[:point] + char + text[point:]
    return text


def _parse_marker(text: str) -> dict[str, Any] | None:
    """`[...]` 里的内容 → 分量描述；不支持的形态返回 `None`（按「无效格式 → U」）。"""
    raw = text.replace(" ", "")
    if not raw:
        return None
    component = raw[0]
    if component not in _COMPONENTS:
        return None
    picture = raw[1:]
    suffix = None
    if len(picture) > 1 and picture[-1] in "atco":
        suffix = picture[-1]
        picture = picture[:-1]
    if not picture:
        picture = _DEFAULT_PICTURE[component]
    parsed = _parse_decimal(picture)
    if parsed is None:
        return None
    mandatory, seps, regular = parsed
    if component in ("Z", "z"):
        # 偏移图样只有两种形态有意义：1—2 位（小时）与 3—4 位（时分）；带节时分见 `01:01`。
        if suffix not in (None, "t"):
            return None
        if not regular and mandatory not in (1, 2, 3, 4):
            return None
    elif suffix is not None:
        # 序数 / 名字类后缀（`o`/`a`/`c`/`t`）只对名字图与偏移图有意义，本模块不支持。
        return None
    return {
        "component": component,
        "mandatory": mandatory,
        "seps": seps,
        "regular": regular,
        "suffix": suffix,
    }


def _parse_picture(picture: str) -> list[tuple[str, Any]] | None:
    """图样 → `[("literal", str) | ("marker", dict), ...]`；不合法返回 `None`。"""
    spec: list[tuple[str, Any]] = []
    literal: list[str] = []

    def flush() -> None:
        if literal:
            spec.append(("literal", "".join(literal)))
            del literal[:]

    index = 0
    length = len(picture)
    while index < length:
        char = picture[index]
        if char == "[":
            if index + 1 < length and picture[index + 1] == "[":
                literal.append("[")
                index += 2
                continue
            end = picture.find("]", index + 1)
            if end == -1:
                return None
            marker = _parse_marker(picture[index + 1 : end])
            if marker is None:
                return None
            flush()
            spec.append(("marker", marker))
            index = end + 1
        elif char == "]" and index + 1 < length and picture[index + 1] == "]":
            literal.append("]")
            index += 2
        else:
            literal.append(char)
            index += 1
    flush()
    return spec


def _component(moment: dt.datetime, marker: dict[str, Any]) -> Any:
    """取一个分量的文本；偏移分量单独处理。"""
    component = marker["component"]
    if component in ("Z", "z"):
        # 表 `:4823`「无时区参数」：本模块全程 UTC，偏移恒为零。
        text = _format_int(0, marker["mandatory"], marker["seps"], marker["regular"])
        if text is None:
            return undefined()
        if marker["suffix"] == "t":
            return "Z"
        return ("GMT+" if component == "z" else "+") + text
    if component == "Y":
        value = moment.year
    elif component == "M":
        value = moment.month
    elif component == "D":
        value = moment.day
    elif component == "H":
        value = moment.hour
    elif component == "h":
        value = moment.hour % 12 or 12
    elif component == "m":
        value = moment.minute
    elif component == "s":
        value = moment.second
    else:  # "f"
        value = moment.microsecond // 1000
    if value < 0:
        text = "-" + _format_int(-value, marker["mandatory"], marker["seps"], marker["regular"])
    else:
        text = _format_int(value, marker["mandatory"], marker["seps"], marker["regular"])
    if text is None:
        return undefined()
    return text


def _from_millis(args: list[Any], ctx: Any) -> Any:
    """`$fromMillis`：UTC 毫秒 ISO 串，或按 picture 格式化。"""
    sentinel = undefined()
    milliseconds = args[0]
    if milliseconds is sentinel:
        return sentinel
    picture = args[1] if len(args) > 1 else sentinel
    # 表 `:4823`「无效日期/格式/布尔 → U」：布尔不是 N。
    if type(milliseconds) is bool or not _is_number(milliseconds):
        return sentinel
    try:
        moment = _EPOCH + dt.timedelta(milliseconds=float(milliseconds))
    except (ValueError, OverflowError, TypeError):
        return sentinel
    if picture is sentinel or picture is None:
        return _iso_millis(moment)
    if type(picture) is not str:
        return sentinel
    spec = _parse_picture(picture)
    if spec is None:
        return sentinel
    pieces: list[str] = []
    for kind, payload in spec:
        if kind == "literal":
            pieces.append(payload)
            continue
        piece = _component(moment, payload)
        if piece is sentinel:
            return sentinel
        pieces.append(piece)
    return "".join(pieces)


def _offset(tz: str) -> dt.timedelta:
    """`+05:00` / `-0800` → `timedelta`（表 `:4824` 让输入自带偏移生效）。"""
    body = tz[1:].replace(":", "")
    minutes = int(body[:2]) * 60 + int(body[2:])
    return dt.timedelta(minutes=minutes if tz[0] == "+" else -minutes)


def _to_millis(args: list[Any], ctx: Any) -> Any:
    """`$toMillis`：ISO 8601 → epoch 毫秒。"""
    sentinel = undefined()
    value = args[0]
    if value is sentinel or type(value) is not str:
        return sentinel
    match = _ISO_RE.match(value.strip())
    if match is None:
        return sentinel
    year, month, day, hour, minute, second, fraction, tz = match.groups()
    # 表 `:4824`「秒小数截为毫秒」：丢多余位数，不四舍五入。
    micro = int((fraction or "0")[:3].ljust(3, "0")) * 1000
    try:
        moment = dt.datetime(
            int(year),
            int(month),
            int(day),
            int(hour or 0),
            int(minute or 0),
            int(second or 0),
            micro,
            tzinfo=_UTC,
        )
        if tz is not None and tz != "Z":
            moment -= _offset(tz)
        delta = moment - _EPOCH
    except (ValueError, OverflowError):
        return sentinel
    # 整数运算而不是 `timestamp()` 取整：1970 年前的负毫秒在浮点路径上会朝零截断。
    return delta.days * 86_400_000 + delta.seconds * 1000 + delta.microseconds // 1000


register(
    FunctionSpec(
        "$fromMillis",
        1,
        2,
        _from_millis,
        "receive",
        "$fromMillis(milliseconds: N, picture: S=U)：UTC 毫秒 ISO 串（省略/None 时）"
        "或按 picture 格式化；布尔/非数/溢出/非法图样 → U（:4823）",
    )
)

register(
    FunctionSpec(
        "$toMillis",
        1,
        1,
        _to_millis,
        "propagate",
        "$toMillis(timestamp: S)：ISO 8601 → epoch 毫秒；无偏移按 UTC，"
        "秒小数截为毫秒；类型/解析失败 → U（:4824）",
    )
)
