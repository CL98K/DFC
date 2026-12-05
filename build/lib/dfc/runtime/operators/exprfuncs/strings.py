"""DCG 表达式函数 · 字符串类 19 个（架构设计 `:4762-4833` 对应行）。

逐条照表实现；表里区分「U」与「None」的地方严格区分：
`$split(s, U)` 按字符拆（U 当空串），`$split(U, sep)` 返回 U。
类型不符一律返回 `UNDEFINED`（`$uppercase`/`$trim` 等「含 U → U」的行由注册表的
`propagate` 策略统一处理，表里「U 当空串 / 当省略」的行用 `receive`）。
"""

from __future__ import annotations

import base64
import json
import math
import re
from decimal import Decimal
from typing import Any
from urllib.parse import quote, unquote

from . import FunctionSpec, register, undefined, error_type  # noqa: F401  error_type 留给分册参照

_WS_RE = re.compile(r"[ \t\n\r]+")
_URL_KEEP = frozenset("-._~/?#&=:@,;$+")
_URI_SAFE = "-._~!$&'()*+,;=:@/?#"
_HEX = frozenset("0123456789abcdefABCDEF")


# ---- 公共小工具 ---------------------------------------------------------
def _num(value: Any) -> bool:
    """数值判定：`bool` 不算数（表里「布尔 → U」的行靠它）。"""
    return type(value) is int or type(value) is float


def _float_text(value: float) -> Any:
    """浮点序列化：非有限数给 U，其余按「整数不带 .0、极值用指数」处理。"""
    if math.isnan(value) or math.isinf(value):
        return undefined()
    magnitude = abs(value)
    if magnitude >= 1e21 or (magnitude != 0.0 and magnitude < 1e-6):
        mantissa, _, exponent = repr(value).partition("e")
        if exponent:
            digits = int(exponent)
            if mantissa.endswith(".0"):
                mantissa = mantissa[:-2]
            sign = "+" if digits > 0 else "-"
            return f"{mantissa}e{sign}{abs(digits)}"
    if value.is_integer():
        return str(int(value))
    text = repr(float(f"{value:.15g}"))
    if "e" in text:
        return format(Decimal(text), "f")
    return text


def to_string(value: Any) -> Any:
    """`$string` 的实现本体，`$pad` / `$join` / `$replace` 复用。"""
    sentinel = undefined()
    if value is sentinel:
        return ""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return _float_text(value)
    if isinstance(value, (list, tuple, dict)):
        try:
            return json.dumps(
                value,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
                default=to_string,
            )
        except (TypeError, ValueError):
            return sentinel
    return str(value)


def _equals(left: Any, right: Any) -> bool:
    """`$contains` 回退用的相等：布尔与数值不同域（与附录 C 的 `=` 一致）。"""
    sentinel = undefined()
    if left is sentinel or right is sentinel:
        return False
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    return left == right


# ---- 19 个函数 ----------------------------------------------------------
def _string(args: list[Any], ctx: Any) -> Any:
    return to_string(args[0])


def _uppercase(args: list[Any], ctx: Any) -> Any:
    try:
        return args[0].upper()
    except AttributeError:
        return undefined()


def _lowercase(args: list[Any], ctx: Any) -> Any:
    try:
        return args[0].lower()
    except AttributeError:
        return undefined()


def _trim(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    try:
        text = _WS_RE.sub(" ", args[0])
    except TypeError:
        return sentinel
    if text.startswith(" "):
        text = text[1:]
    if text.endswith(" "):
        text = text[:-1]
    return text


def _pad(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    value, width = args[0], args[1]
    fill_char = args[2] if len(args) > 2 else " "
    if width is sentinel or not _num(width):
        return sentinel
    text = value if isinstance(value, str) else to_string(value)
    if text is sentinel:
        return sentinel
    fill = fill_char if isinstance(fill_char, str) and fill_char else " "
    size = int(width)
    need = abs(size) - len(text)
    if need <= 0:
        return text
    piece = fill * need if len(fill) == 1 else (fill * need)[:need]
    return text + piece if size > 0 else piece + text


def _contains(args: list[Any], ctx: Any) -> Any:
    container, value = args[0], args[1]
    try:
        return value in container
    except TypeError:
        pass
    if isinstance(container, (list, tuple)):
        return any(_equals(value, item) for item in container)
    return False


def _split(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    text, separator = args[0], args[1]
    limit = args[2] if len(args) > 2 else sentinel
    if text is None or text is sentinel:
        return sentinel
    if separator is None or separator is sentinel:
        separator = ""
    if not isinstance(text, str) or not isinstance(separator, str):
        return sentinel
    if limit is sentinel:
        count = -1
    else:
        if isinstance(limit, bool) or not _num(limit):
            return sentinel
        count = int(limit)
        if count < 0:
            return sentinel
    parts = list(text) if separator == "" else text.split(separator)
    return parts if count < 0 else parts[:count]


def _join(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    items, separator = args[0], args[1]
    if items is None or items is sentinel:
        return sentinel
    if separator is None or separator is sentinel:
        separator = ""
    if not isinstance(separator, str):
        raise TypeError("$join 的分隔符必须是字符串")
    source = items if isinstance(items, (list, tuple)) else [items]
    parts: list[str] = []
    for item in source:
        if item is None or item is sentinel:
            continue
        if isinstance(item, (list, tuple)):
            for inner in item:
                if inner is None or inner is sentinel:
                    continue
                text = to_string(inner)
                parts.append("" if text is sentinel else text)
            continue
        text = to_string(item)
        parts.append("" if text is sentinel else text)
    return separator.join(parts)


def _substring(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    text = args[0]
    if not isinstance(text, str):
        return sentinel
    try:
        start = int(args[1])
    except (TypeError, ValueError, OverflowError):
        return sentinel
    length = args[2] if len(args) > 2 else sentinel
    size = len(text)
    if size + start < 0:
        start = 0
    if length is sentinel or length is None:
        return text[start:] if start >= 0 else text[size + start:]
    try:
        want = int(length)
    except (TypeError, ValueError, OverflowError):
        return sentinel
    if want <= 0:
        return ""
    end = start + want if start >= 0 else size + start + want
    return text[start:end]


def _substring_before(args: list[Any], ctx: Any) -> Any:
    text, search = args[0], args[1]
    try:
        index = text.find(search)
    except (AttributeError, TypeError):
        return undefined()
    return text if index < 0 else text[:index]


def _substring_after(args: list[Any], ctx: Any) -> Any:
    text, search = args[0], args[1]
    try:
        index = text.find(search)
    except (AttributeError, TypeError):
        return undefined()
    return text if index < 0 else text[index + len(search):]


def _replace(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    text, pattern = args[0], args[1]
    replacement = args[2] if len(args) > 2 else sentinel
    limit = args[3] if len(args) > 3 else sentinel
    if not pattern:
        return text
    if isinstance(replacement, str):
        repl = replacement
    elif replacement is None or replacement is sentinel:
        repl = ""
    else:
        repl = to_string(replacement)
        if repl is sentinel:
            return sentinel
    count = int(limit) if _num(limit) else -1
    try:
        return text.replace(pattern, repl, count)
    except (AttributeError, TypeError):
        return sentinel


def _length(args: list[Any], ctx: Any) -> Any:
    try:
        return len(args[0])
    except TypeError:
        return undefined()


def _base64encode(args: list[Any], ctx: Any) -> Any:
    try:
        return base64.b64encode(args[0].encode("utf-8")).decode("ascii")
    except (AttributeError, UnicodeError):
        return undefined()


def _base64decode(args: list[Any], ctx: Any) -> Any:
    try:
        raw = base64.b64decode(args[0].encode("ascii"), validate=False)
        return raw.decode("utf-8", "replace")
    except (AttributeError, ValueError, UnicodeError):
        return undefined()


def _encode_url_component(args: list[Any], ctx: Any) -> Any:
    try:
        return quote(args[0], safe="")
    except (AttributeError, TypeError):
        return undefined()


def _decode_url_component(args: list[Any], ctx: Any) -> Any:
    try:
        return unquote(args[0], errors="strict")
    except (AttributeError, TypeError, UnicodeError):
        return undefined()


def _encode_url(args: list[Any], ctx: Any) -> Any:
    try:
        return quote(args[0], safe=_URI_SAFE)
    except (AttributeError, TypeError):
        return undefined()


def _decode_url(args: list[Any], ctx: Any) -> Any:
    sentinel = undefined()
    text = args[0]
    if not isinstance(text, str):
        return sentinel
    out: list[str] = []
    i = 0
    size = len(text)
    while i < size:
        char = text[i]
        if char != "%":
            out.append(char)
            i += 1
            continue
        if i + 2 >= size or text[i + 1] not in _HEX or text[i + 2] not in _HEX:
            return sentinel
        byte = int(text[i + 1:i + 3], 16)
        if byte < 0x80:
            if chr(byte) in _URL_KEEP:
                out.append(text[i:i + 3])
            else:
                out.append(chr(byte))
            i += 3
            continue
        buf = bytearray([byte])
        j = i + 3
        while j + 2 < size and text[j] == "%":
            if text[j + 1] not in _HEX or text[j + 2] not in _HEX:
                return sentinel
            follow = int(text[j + 1:j + 3], 16)
            if follow < 0x80:
                break
            buf.append(follow)
            j += 3
        try:
            out.append(bytes(buf).decode("utf-8"))
        except UnicodeDecodeError:
            return sentinel
        i = j
    return "".join(out)


register(FunctionSpec("$string", 1, 1, _string, "receive", "任意值转字符串；U → 空串，None → \"null\"。"))
register(FunctionSpec("$uppercase", 1, 1, _uppercase, "propagate", "Unicode 大写；无 upper() → U。"))
register(FunctionSpec("$lowercase", 1, 1, _lowercase, "propagate", "Unicode 小写；无 lower() → U。"))
register(FunctionSpec("$trim", 1, 1, _trim, "propagate", "折叠连续空白为一个空格再去首尾。"))
register(FunctionSpec("$pad", 2, 3, _pad, "receive", "按宽度补位：正数右补、负数左补；宽度非数值 → U。"))
register(FunctionSpec("$contains", 2, 2, _contains, "propagate", "成员判断；数组回退相等比较。"))
register(FunctionSpec("$split", 2, 3, _split, "receive", "按分隔符拆分；分隔符 U/None 按字符拆。"))
register(FunctionSpec("$join", 2, 2, _join, "receive", "拼接数组；标量提升，跳过 U/None。"))
register(FunctionSpec("$substring", 2, 3, _substring, "receive", "子串；负起点从尾部算，长度 ≤0 → 空串。"))
register(FunctionSpec("$substringBefore", 2, 2, _substring_before, "propagate", "首次匹配之前的部分。"))
register(FunctionSpec("$substringAfter", 2, 2, _substring_after, "propagate", "首次匹配之后的部分。"))
register(FunctionSpec("$replace", 2, 4, _replace, "receive", "文本替换；空模式返回原值。"))
register(FunctionSpec("$length", 1, 1, _length, "propagate", "长度；无长度（None/U/数值）→ U。"))
register(FunctionSpec("$base64encode", 1, 1, _base64encode, "propagate", "UTF-8 → Base64。"))
register(FunctionSpec("$base64decode", 1, 1, _base64decode, "propagate", "宽松 Base64 → UTF-8（坏字节替换）。"))
register(FunctionSpec("$encodeUrlComponent", 1, 1, _encode_url_component, "propagate", "URI 组件编码。"))
register(FunctionSpec("$decodeUrlComponent", 1, 1, _decode_url_component, "propagate", "URI 组件解码（严格 UTF-8）。"))
register(FunctionSpec("$encodeUrl", 1, 1, _encode_url, "propagate", "URI 编码，保留保留字符。"))
register(FunctionSpec("$decodeUrl", 1, 1, _decode_url, "propagate", "URI 解码，保留保留字符的转义。"))
