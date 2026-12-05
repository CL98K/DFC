"""DCG 表达式函数 · 数值类 15 个（架构设计 `docs/design/数织云DFC架构设计.md:4789-4805`）。

口径逐条照表，容易写错的地方先写在前面：

- `U` 不是 `None`（`:4766`）：表里写 U 的一律返回 `UNDEFINED` 哨兵；整个数值段里
  只有 `$min`/`$max` 在「首候选为 `None`」时按表（`:4804`）返回真正的 `None`。
- 布尔的处理**逐函数不同**，不要统一：`$number` 收布尔（`:4795`）、`$sqrt` 拒绝布尔
  （`:4800`）、`$floor`/`$ceil` 把布尔当类型错误（`:4797/4798`）、`$average` 只收
  整数/浮点（`:4803`）、`$min/$max` 跳过布尔（`:4804/4805`）、`$sum` 把布尔当
  不可加元素（`:4802`「不可加元素抛 TypeError」）。
- `$round` 是银行家舍入（`:4799`）；Python 内置 `round` 就是 round-half-to-even，
  负数 half 同样对（`round(-2.5) == -2`），不自己写 `floor(x+0.5)` 那套。
- `$abs`：DFC 已有简化版（`expr.py:327-334`，现注册在 `exprfuncs/legacy.py`），与
  C.1.2 `:4796` 同名不同合同。本模块**不注册** `$abs`、也不实现 DCG 版，避免覆盖
  既有语义（`:4796` 的「不额外拒绝布尔」在简化版里本来就是这个行为）。
- `$formatNumber` / `$formatInteger` / `$parseInteger` 只实现表里声明的格式图子集，
  子集之外一律 U（`:4789/4791/4792`「其余 → U」「不是通用数字解析器」），不自己发明格式。
"""

from __future__ import annotations

import math
import re
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from . import FunctionSpec, error_type, register, undefined

# ---- 公共小工具 ---------------------------------------------------------
_NUMERIC = (int, float, Decimal)
_HEX_DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"


def _is_number(value: Any) -> bool:
    """表里的 N：整数/浮点（`decimal` 列实到的是 `Decimal`，一并放行）；布尔是独立类型 B。"""
    return isinstance(value, _NUMERIC) and not isinstance(value, bool)


def _finite(value: Any) -> bool:
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, Decimal):
        return value.is_finite()
    return True


def _int_of(value: Any) -> int | None:
    """表里「数值截整数」（`:4790/4791`）：向零截断，非数值/非有限 → None（调用方给 U）。"""
    if not _is_number(value) or not _finite(value):
        return None
    return int(value)


def _text_of(value: Any) -> str | None:
    """标量转字符串（`$indexOf` 的子串，`:4793`）；对象/数组不在子集里 → None（给 U）。"""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        if value.is_integer() and abs(value) < 1e16:
            return str(int(value))
        return repr(value)
    if isinstance(value, Decimal):
        return str(value)
    return None


# ---- $number (:4795) ----------------------------------------------------
_INT_PREFIX = {"0x": 16, "0b": 2, "0o": 8}


def _number_from_text(text: str) -> Any:
    body = text.strip()
    sign = 1
    if body[:1] in ("+", "-"):
        sign = -1 if body[0] == "-" else 1
        body = body[1:]
    if not body or "_" in body:
        return undefined()
    lowered = body.lower()
    for prefix, base in _INT_PREFIX.items():
        if lowered.startswith(prefix):
            digits = body[len(prefix) :]
            if not digits:
                return undefined()
            try:
                return sign * int(digits, base)
            except ValueError:
                return undefined()
    try:
        return sign * int(body)
    except ValueError:
        pass
    try:
        value = sign * float(body)
    except (ValueError, OverflowError):
        return undefined()
    return value if math.isfinite(value) else undefined()


def _number(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if value is None or value is undefined():
        return undefined()
    if isinstance(value, bool):
        return 1 if value else 0
    if _is_number(value):
        return value if _finite(value) else undefined()
    if isinstance(value, str):
        return _number_from_text(value)
    return undefined()


# ---- $formatNumber (:4789) ---------------------------------------------
_SEP_KEYS = (
    ("decimal-separator", "decimal"),
    ("grouping-separator", "group"),
    ("percent", "percent"),
    ("minus-sign", "minus"),
)


def _formatNumber(args: list[Any], ctx: Any) -> Any:
    number, picture = args[0], args[1]
    options = args[2] if len(args) > 2 else undefined()
    if not _is_number(number) or not _finite(number):
        return undefined()
    if not isinstance(picture, str) or not picture:
        return undefined()
    separators = {"decimal": ".", "group": ",", "percent": "%", "minus": "-"}
    if options is not undefined() and options is not None:
        if not isinstance(options, dict):
            return undefined()
        for key, slot in _SEP_KEYS:
            option = options.get(key)
            if isinstance(option, str) and option:
                separators[slot] = option
    decimal, group = separators["decimal"], separators["group"]
    percent, minus = separators["percent"], separators["minus"]
    # 多字符分隔符不在实现子集内（表 :4789 只承诺「支持的格式图」）。
    if any(len(part) != 1 for part in (decimal, group, percent, minus)) or decimal == group:
        return undefined()

    # 数字部分 = 数字/'#'/小数点/分组符；两侧是字面前后缀（如 "$"、"%"）。
    allowed = set("0123456789#")
    start, end = 0, len(picture)
    while start < end and picture[start] not in allowed and picture[start] not in (decimal, group):
        start += 1
    while end > start and picture[end - 1] not in allowed and picture[end - 1] not in (decimal, group):
        end -= 1
    prefix, body, suffix = picture[:start], picture[start:end], picture[end:]
    if not any(char in allowed for char in body):
        return undefined()
    if body.count(decimal) > 1:
        return undefined()
    int_mask, _, frac_mask = body.partition(decimal)
    if not int_mask:
        return undefined()  # ".00" 这类无整数位的图不在子集内
    int_digits = int_mask.replace(group, "")
    if not int_digits or any(char not in allowed for char in int_digits):
        return undefined()
    if any(char not in allowed for char in frac_mask):
        return undefined()
    min_int = sum(1 for char in int_digits if char != "#")
    if frac_mask:
        min_frac = sum(1 for char in frac_mask if char != "#")
        max_frac = len(frac_mask)
    else:
        min_frac = max_frac = 0

    scaled = abs(number)
    if percent in prefix or percent in suffix:
        scaled = scaled * 100
    try:
        rendered = f"{scaled:.{max_frac}f}"
    except (ValueError, OverflowError):
        return undefined()
    int_part, _, frac_part = rendered.partition(".")
    while len(frac_part) > min_frac and frac_part.endswith("0"):
        frac_part = frac_part[:-1]
    int_part = int_part.lstrip("0")
    if len(int_part) < min_int:
        int_part = int_part.rjust(min_int, "0")
    if not int_part:
        int_part = "0"
    if group in int_mask and len(int_part) > 3:
        chunks: list[str] = []
        while len(int_part) > 3:
            chunks.insert(0, int_part[-3:])
            int_part = int_part[:-3]
        chunks.insert(0, int_part)
        int_part = group.join(chunks)
    sign = minus if number < 0 else ""
    fraction = f"{decimal}{frac_part}" if frac_part else ""
    return f"{sign}{prefix}{int_part}{fraction}{suffix}"


# ---- $formatBase (:4790) ----------------------------------------------
def _base_text(value: int, base: int) -> str:
    if value == 0:
        return "0"
    out: list[str] = []
    while value:
        value, remainder = divmod(value, base)
        out.append(_HEX_DIGITS[remainder])
    return "".join(reversed(out))


def _formatBase(args: list[Any], ctx: Any) -> Any:
    number = args[0]
    radix = args[1] if len(args) > 1 else 10
    if not _is_number(number) or not _finite(number):
        return undefined()
    if not _is_number(radix):
        return undefined()
    if isinstance(radix, float) and not radix.is_integer():
        return undefined()
    base = int(radix)
    if base < 2 or base > 36:
        return undefined()
    value = int(number)
    return ("-" if value < 0 else "") + _base_text(abs(value), base)


# ---- $formatInteger / $parseInteger (:4791 / :4792) --------------------
_ONES = (
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
)
_TENS = ("", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety")
_SCALES = ((10**9, "billion"), (10**6, "million"), (10**3, "thousand"))
_ROMAN_VALUES = (
    (1000, "M"),
    (900, "CM"),
    (500, "D"),
    (400, "CD"),
    (100, "C"),
    (90, "XC"),
    (50, "L"),
    (40, "XL"),
    (10, "X"),
    (9, "IX"),
    (5, "V"),
    (4, "IV"),
    (1, "I"),
)
_WORD_BUDGET = 10**12
_ROMAN_BUDGET = 3999


def _alpha(value: int) -> str:
    """1 → a，26 → z，27 → aa（XPath 的 A/a 图）。"""
    letters: list[str] = []
    while value > 0:
        value, remainder = divmod(value - 1, 26)
        letters.append(chr(ord("a") + remainder))
    return "".join(reversed(letters))


def _parse_alpha(text: str) -> int | None:
    if not text or any(char not in "abcdefghijklmnopqrstuvwxyz" for char in text.lower()):
        return None
    total = 0
    for char in text.lower():
        total = total * 26 + (ord(char) - ord("a") + 1)
    return total


def _roman(value: int) -> str:
    out: list[str] = []
    for weight, letters in _ROMAN_VALUES:
        while value >= weight:
            out.append(letters)
            value -= weight
    return "".join(out)


def _parse_roman(text: str) -> int | None:
    upper = text.upper()
    if not upper or any(char not in "MDCLXVI" for char in upper):
        return None
    total = 0
    index = 0
    for weight, letters in _ROMAN_VALUES:
        while upper.startswith(letters, index):
            total += weight
            index += len(letters)
    if index != len(upper) or _roman(total) != upper:
        return None
    return total


def _words_under_thousand(value: int) -> str:
    parts: list[str] = []
    if value >= 100:
        parts.append(_ONES[value // 100] + " hundred")
        value %= 100
    if value:
        if value < 20:
            parts.append(_ONES[value])
        else:
            tens, ones = divmod(value, 10)
            word = _TENS[tens]
            if ones:
                word += "-" + _ONES[ones]
            parts.append(word)
    return " ".join(parts)


def _words(value: int) -> str:
    if value == 0:
        return "zero"
    parts: list[str] = []
    for scale, name in _SCALES:
        if value >= scale:
            parts.append(_words_under_thousand(value // scale) + " " + name)
            value %= scale
    if value:
        parts.append(_words_under_thousand(value))
    return " ".join(parts)


def _title_case(text: str) -> str:
    """`Ww` 图：每个词首字母大写、其余小写（连字符分开的也算词，XPath 的 title case）。"""
    return re.sub(r"[A-Za-z]+", lambda match: match.group(0).capitalize(), text)


_ONE_WORDS = {word: index for index, word in enumerate(_ONES)}
_TEN_WORDS = {word: index * 10 for index, word in enumerate(_TENS) if word}
_SCALE_WORDS = {name: scale for scale, name in _SCALES}


def _parse_words(text: str) -> int | None:
    tokens = [token for token in re.split(r"[\s\-]+", text.strip().lower()) if token]
    if not tokens:
        return None
    total = 0
    current = 0
    seen = False
    for token in tokens:
        if token in _ONE_WORDS:
            current += _ONE_WORDS[token]
        elif token in _TEN_WORDS:
            current += _TEN_WORDS[token]
        elif token == "hundred":
            if current == 0:
                return None
            current *= 100
        elif token in _SCALE_WORDS:
            if current == 0:
                return None
            total += current * _SCALE_WORDS[token]
            current = 0
        else:
            return None
        seen = True
    return total + current if seen else None


def _formatInteger(args: list[Any], ctx: Any) -> Any:
    value = _int_of(args[0])
    picture = args[1]
    if value is None or not isinstance(picture, str) or not picture:
        return undefined()
    sign = "-" if value < 0 else ""
    magnitude = abs(value)
    if picture == "A":
        return sign + _alpha(magnitude).upper()
    if picture == "a":
        return sign + _alpha(magnitude)
    if picture in ("I", "i"):
        if magnitude == 0 or magnitude > _ROMAN_BUDGET:
            return undefined()  # 罗马输出超预算 → U（:4791）
        text = _roman(magnitude)
        return sign + (text if picture == "I" else text.lower())
    if picture in ("w", "W", "Ww"):
        if magnitude >= _WORD_BUDGET:
            return undefined()
        text = _words(magnitude)
        if picture == "W":
            return sign + text.upper()
        if picture == "Ww":
            return sign + _title_case(text)
        return sign + text
    # 十进制掩码子集：'0' 必填、'#' 可选，其余字符不在子集内。
    if any(char not in "0#" for char in picture) or "0" not in picture and "#" not in picture:
        return undefined()
    digits = str(magnitude)
    mandatory = picture.count("0")
    if len(digits) < mandatory:
        digits = digits.rjust(mandatory, "0")
    return sign + digits


def _parseInteger(args: list[Any], ctx: Any) -> Any:
    text, picture = args[0], args[1]
    if not isinstance(text, str) or not isinstance(picture, str) or not picture:
        return undefined()
    if picture == "A" or picture == "a":
        value = _parse_alpha(text)
        return undefined() if value is None else value
    if picture in ("I", "i"):
        value = _parse_roman(text)
        return undefined() if value is None else value
    if picture in ("w", "W", "Ww"):
        value = _parse_words(text)
        return undefined() if value is None else value
    if any(char not in "0#" for char in picture):
        return undefined()
    body = text.strip()
    sign = 1
    if body[:1] in ("+", "-"):
        sign = -1 if body[0] == "-" else 1
        body = body[1:]
    if not body.isdigit():
        return undefined()
    mandatory = picture.count("0")
    if len(body) < mandatory or len(body) > len(picture):
        return undefined()  # 宽度与图不符 → U（:4792「格式/解析失败」）
    return sign * int(body)


# ---- $indexOf (:4793) --------------------------------------------------
def _indexOf(args: list[Any], ctx: Any) -> Any:
    text, needle = args[0], args[1]
    if not isinstance(text, str):
        return undefined()  # 输入无查找方法 → U
    if needle is None or needle is undefined():
        return undefined()
    piece = _text_of(needle)
    if piece is None:
        return undefined()
    return text.find(piece)


# ---- 一元数值函数 ------------------------------------------------------
def _floor(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if not _is_number(value):
        return undefined()  # 类型错误 → U；非有限数的异常按表 :4797 可传播
    return math.floor(value)


def _ceil(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if not _is_number(value):
        return undefined()
    return math.ceil(value)


def _round(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    precision = args[1] if len(args) > 1 else 0
    if not _is_number(value) or not _is_number(precision):
        return undefined()
    try:
        digits = int(precision)
    except (TypeError, ValueError, OverflowError):
        return undefined()
    try:
        # 银行家舍入（:4799）：内置 round 即 round-half-to-even。
        return round(value) if digits == 0 else round(value, digits)
    except (TypeError, ValueError, OverflowError):
        return undefined()


def _sqrt(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if not _is_number(value) or isinstance(value, bool):
        return undefined()  # 布尔/无效类型 → U（:4800）
    if not _finite(value):
        return undefined()
    try:
        if value < 0:
            return undefined()  # 负数 → U（:4800）
        return math.sqrt(value)
    except (TypeError, ValueError, OverflowError):
        return undefined()


def _power(args: list[Any], ctx: Any) -> Any:
    base, exponent = args[0], args[1]
    if not _is_number(base) or not _is_number(exponent):
        return undefined()
    try:
        result = base**exponent
    except (TypeError, ValueError, OverflowError, ZeroDivisionError):
        return undefined()  # 类型/溢出/定义域错误 → U（:4801）
    if isinstance(result, complex):
        return undefined()  # 负数开非整数次方在 Python 里得复数，表里是定义域错
    if isinstance(result, float) and not math.isfinite(result):
        return undefined()
    return result


# ---- 聚合函数 -----------------------------------------------------------
def _as_items(value: Any) -> list[Any] | None:
    """标量提升（`:4802/4803/4804/4805` 的 `A<N>/N`）。"""
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]


def _sum(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if value is undefined():
        return undefined()  # 输入 U → U（:4802）
    total: Any = 0
    for item in _as_items(value):
        if item is undefined():
            continue  # 数组内 U 跳过（:4802）
        if not _is_number(item):
            # 对象/NULL/布尔/字符串都不可加：按表 :4802 抛类型错误，
            # 不走 U（U 会被 expr 的 optional/default 静默吞掉）。
            raise error_type()("type_error", f"$sum 的元素不可加：{type(item).__name__}")
        try:
            total = total + item
        except TypeError:
            # 各自是数、彼此不可加（如 Decimal 与 float）同样按类型失败。
            raise error_type()(
                "type_error",
                f"$sum 的元素不可加：{type(total).__name__} 与 {type(item).__name__}",
            ) from None
    return total


def _average(args: list[Any], ctx: Any) -> Any:
    value = args[0]
    if value is undefined():
        return undefined()
    numbers: list[float] = []
    for item in _as_items(value):
        if item is undefined():
            continue
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return undefined()  # 只收整数/浮点，其余（含布尔/None）→ U（:4803）
        numbers.append(item)
    if not numbers:
        return undefined()  # 空集 → U（:4803）
    return sum(numbers) / len(numbers)


def _kind_of(value: Any) -> str | None:
    """可比族；返回 None 表示「不可比较候选」，`$min/$max` 跳过。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, _NUMERIC):
        return "number"
    if isinstance(value, str):
        return "text"
    if isinstance(value, (datetime, date, time)):
        return "time"
    return None


def _pick(args: list[Any], *, want_max: bool) -> Any:
    value = args[0]
    if value is undefined():
        return undefined()
    candidates: list[Any] = []
    for item in _as_items(value):
        if item is undefined() or isinstance(item, bool):
            continue  # 跳过布尔/U（:4804/4805）
        candidates.append(item)
    if not candidates:
        return undefined()  # 无候选 → U
    if candidates[0] is None:
        return None  # 首候选为 None 可返回 None（:4804）
    kind = _kind_of(candidates[0])
    if kind is None:
        return undefined()
    pool = [item for item in candidates if _kind_of(item) == kind and item is not None]
    if not pool:
        return undefined()
    return max(pool) if want_max else min(pool)


def _min(args: list[Any], ctx: Any) -> Any:
    return _pick(args, want_max=False)


def _max(args: list[Any], ctx: Any) -> Any:
    return _pick(args, want_max=True)


# ---- 注册 --------------------------------------------------------------
# 名字与个数逐条对齐 C.1.2 表；`$abs` 故意不在这里（见模块 docstring）。
register(
    FunctionSpec(
        "$formatNumber",
        2,
        3,
        _formatNumber,
        "receive",
        "数字格式化：$formatNumber(number, picture[, options])；只实现数字/#/小数点/分组符/前后缀子集，其余 → U（:4789）。",
    )
)
register(
    FunctionSpec(
        "$formatBase",
        1,
        2,
        _formatBase,
        doc="$formatBase(number[, radix])：截整数转 2..36 进制，非法值 → U（:4790）。",
    )
)
register(
    FunctionSpec(
        "$formatInteger",
        2,
        2,
        _formatInteger,
        doc="$formatInteger(number, picture)：十进制掩码或 A/a/I/i/w/W/Ww，其余 → U（:4791）。",
    )
)
register(
    FunctionSpec(
        "$parseInteger",
        2,
        2,
        _parseInteger,
        doc="$parseInteger(string, picture)：与 $formatInteger 同一格式子集，失败 → U（:4792）。",
    )
)
register(
    FunctionSpec(
        "$indexOf",
        2,
        2,
        _indexOf,
        doc="$indexOf(string, substring)：未找到 -1，子串 None/U 或输入非串 → U（:4793）。",
    )
)
register(
    FunctionSpec(
        "$number",
        1,
        1,
        _number,
        doc="$number(value)：有限数/布尔/可解析数字串（含 0x/0b/0o）→ 数，其余 → U（:4795）。",
    )
)
register(
    FunctionSpec(
        "$floor",
        1,
        1,
        _floor,
        doc="$floor(number)：向下取整，类型错误 → U（:4797）。",
    )
)
register(
    FunctionSpec(
        "$ceil",
        1,
        1,
        _ceil,
        doc="$ceil(number)：向上取整，类型错误 → U（:4798）。",
    )
)
register(
    FunctionSpec(
        "$round",
        1,
        2,
        _round,
        doc="$round(number[, precision])：银行家舍入，转换/算术错误 → U（:4799）。",
    )
)
register(
    FunctionSpec(
        "$sqrt",
        1,
        1,
        _sqrt,
        doc="$sqrt(number)：负数/布尔/无效类型 → U（:4800）。",
    )
)
register(
    FunctionSpec(
        "$power",
        2,
        2,
        _power,
        doc="$power(base, exponent)：类型/溢出/定义域错误 → U（:4801）。",
    )
)
register(
    FunctionSpec(
        "$sum",
        1,
        1,
        _sum,
        doc="$sum(array|number)：空数组 0，数组内 U 跳过，不可加元素 → 类型错误（:4802）。",
    )
)
register(
    FunctionSpec(
        "$average",
        1,
        1,
        _average,
        doc="$average(array|number)：标量提升、跳过 U、只收 int/float，空集 → U（:4803）。",
    )
)
register(
    FunctionSpec(
        "$min",
        1,
        1,
        _min,
        doc="$min(array|value)：跳过布尔/U/不可比候选，无候选 → U，首候选 None → None（:4804）。",
    )
)
register(
    FunctionSpec(
        "$max",
        1,
        1,
        _max,
        doc="$max(array|value)：与 $min 同一候选规则取最大（:4805）。",
    )
)
