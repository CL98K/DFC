"""严格 JSON：请求体解析与规范化摘要（RFC 8785 / JCS）。

契约依据：

- §7.5 请求体只接受 `application/json` 的**对象**，非法 JSON 必须 400 `common.bad_json`；
- §5.2 `request_hash` 取「规范 JSON」的 SHA-256：递归键排序、拒绝重复键、
  拒绝非有限数，且「缺失」与「显式 null」必须可区分（用哨兵实现，见 `MISSING`）。

**canonical_bytes 是 RFC 8785（JSON Canonicalization Scheme, JCS）实现**，不是
「键排序的紧凑 JSON」。差异（D-05/§6.2 自陈的残余）逐条落在下面这些点上：

1. 对象成员按**键的 UTF-16 code unit** 序排列（不是 Python 的 code point 序：
   U+1F600 与 U+FFFD 的顺序在两种序下相反）；
2. 字符串按 ECMAScript `JSON.stringify` 转义：`"`、`\\` 与 `\\b\\f\\n\\r\\t`，其余
   U+0000–U+001F 用 `\\u00xx`（**小写十六进制**），非 ASCII 字符原样输出 UTF-8；
3. 数字按 ECMAScript `Number::toString` 的最短往返布局：整数不带 `.0`、指数用
   `e+21`/`e-7` 形式、`-0` 归一为 `0`，并**拒绝** NaN/Infinity 与超出
   ±(2^53−1) 的整数（JCS 只对 IEEE-754 双精度可互操作的值有定义）。
4. 对象键必须是字符串（其它类型按 JSON 标量转写后参与排序），孤立代理项（lone
   surrogate）无法编码成 UTF-8，直接拒绝。
"""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any


class JsonBodyError(ValueError):
    """请求体不是合法 JSON（含重复键、非有限数、非 UTF-8）。"""


class _Missing:
    __slots__ = ()

    def __repr__(self) -> str:  # pragma: no cover - 调试用
        return "MISSING"

    def __bool__(self) -> bool:
        return False


#: 「字段缺失」哨兵。`None` 表示显式 null，二者不可混用。
MISSING = _Missing()

#: IEEE-754 双精度能精确表示的最大整数（JCS 的数值可互操作边界）。
MAX_SAFE_INTEGER = 2**53 - 1

_STRING_ESCAPES = {
    '"': '\\"',
    "\\": "\\\\",
    "\b": "\\b",
    "\f": "\\f",
    "\n": "\\n",
    "\r": "\\r",
    "\t": "\\t",
}


def _pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise JsonBodyError(f"JSON 对象出现重复键：{key}")
        obj[key] = value
    return obj


def _reject_constant(name: str) -> Any:
    raise JsonBodyError(f"JSON 不允许的数值字面量：{name}")


def loads_strict(raw: bytes | str) -> Any:
    """解析 JSON；任何不合规都抛 `JsonBodyError`，绝不静默返回空对象。"""
    if isinstance(raw, bytes | bytearray):
        try:
            text = bytes(raw).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise JsonBodyError("请求体不是 UTF-8 编码") from exc
    else:
        text = raw
    try:
        return json.loads(text, object_pairs_hook=_pairs_hook, parse_constant=_reject_constant)
    except json.JSONDecodeError as exc:
        raise JsonBodyError("请求体不是合法 JSON") from exc


# --------------------------------------------------------------------------- #
# RFC 8785 序列化
# --------------------------------------------------------------------------- #


def _escape(text: str) -> str:
    """按 ECMAScript `JSON.stringify` 规则转义一个字符串（含首尾引号）。"""
    out = ['"']
    for char in text:
        escaped = _STRING_ESCAPES.get(char)
        if escaped is not None:
            out.append(escaped)
            continue
        code = ord(char)
        if code < 0x20:
            # ECMAScript 对小写十六进制有硬性要求（RFC 8785 §3.2.2.2）。
            out.append(f"\\u{code:04x}")
        elif 0xD800 <= code <= 0xDFFF:
            # Python 的 str 允许孤立代理项；它们无法编码成 UTF-8，JCS 也不接受。
            raise JsonBodyError("字符串包含无法编码的孤立代理项")
        else:
            out.append(char)
    out.append('"')
    return "".join(out)


def _layout(digits: str, n: int) -> str:
    """把「最短往返数字串 + 小数点位置」排成 ECMAScript Number 的十进制布局。

    `digits` 不含前导零；`n` 满足 `value = 0.<digits> × 10^n`（即小数点落在第 n 位）。
    规则抄 ECMAScript `Number::toString`（10 进制）：k ≤ n ≤ 21 补零；0 < n ≤ 21 插
    小数点；−6 < n ≤ 0 写成 `0.000…`；其余用指数记法。
    """
    k = len(digits)
    if k <= n <= 21:
        return digits + "0" * (n - k)
    if 0 < n <= 21:
        return f"{digits[:n]}.{digits[n:]}"
    if -6 < n <= 0:
        return f"0.{'0' * -n}{digits}"
    exponent = n - 1
    sign = "+" if exponent >= 0 else "-"
    mantissa = digits if k == 1 else f"{digits[0]}.{digits[1:]}"
    return f"{mantissa}e{sign}{abs(exponent)}"


def _format_float(value: float) -> str:
    """把一个有限双精度数排成 JCS 要求的十进制文本。"""
    if not math.isfinite(value):
        raise JsonBodyError("JSON 不允许 NaN/Infinity")
    if value == 0:
        # −0 与 0 在 JSON 里是同一个值：JCS 只允许 "0"。
        return "0"
    sign = "-" if value < 0 else ""
    # Python 的 repr 也给出「最短且能唯一还原」的数字串，与 ES 的 s 一致；
    # 差别只在十进制/指数的切换点，下面交给 _layout 统一排。
    text = repr(abs(value))
    mantissa, _, exponent_text = text.partition("e")
    exponent = int(exponent_text) if exponent_text else 0
    whole, _, fraction = mantissa.partition(".")
    digits = f"{whole}{fraction}"
    n = len(whole) + exponent
    stripped = digits.lstrip("0")
    n -= len(digits) - len(stripped)
    digits = (stripped or "0").rstrip("0") or "0"
    if digits == "0":
        return "0"
    return sign + _layout(digits, n)


def _format_int(value: int) -> str:
    if abs(value) > MAX_SAFE_INTEGER:
        raise JsonBodyError(
            f"整数 {value} 超出 IEEE-754 双精度可精确表示范围（±2^53−1）"
        )
    return str(value)


def _key_text(key: Any) -> str:
    """对象键转文本：JSON 规范里键只能是字符串，其它标量按 JSON 写法转写。"""
    if isinstance(key, str):
        return key
    if key is True:
        return "true"
    if key is False:
        return "false"
    if key is None:
        return "null"
    if isinstance(key, int):
        return _format_int(key)
    if isinstance(key, float):
        return _format_float(key)
    raise JsonBodyError(f"JSON 对象键必须是字符串，实际是 {type(key).__name__}")


def _write(value: Any, out: list[str]) -> None:
    if value is None:
        out.append("null")
        return
    # bool 是 int 的子类：必须在 int 之前判，否则 True 会写成 1。
    if value is True:
        out.append("true")
        return
    if value is False:
        out.append("false")
        return
    if isinstance(value, str):
        out.append(_escape(value))
        return
    if isinstance(value, int):
        out.append(_format_int(value))
        return
    if isinstance(value, float):
        out.append(_format_float(value))
        return
    if isinstance(value, dict):
        pairs = sorted(((_key_text(key), item) for key, item in value.items()), key=lambda p: _utf16_key(p[0]))
        out.append("{")
        for index, (key, item) in enumerate(pairs):
            if index:
                out.append(",")
            out.append(_escape(key))
            out.append(":")
            _write(item, out)
        out.append("}")
        return
    if isinstance(value, (list, tuple)):
        out.append("[")
        for index, item in enumerate(value):
            if index:
                out.append(",")
            _write(item, out)
        out.append("]")
        return
    raise JsonBodyError(f"JSON 无法序列化的类型：{type(value).__name__}")


def _utf16_key(text: str) -> bytes:
    """UTF-16 big-endian 字节序 == UTF-16 code unit 序（JCS 要求的键排序）。"""
    try:
        return text.encode("utf-16-be")
    except UnicodeEncodeError as exc:
        raise JsonBodyError("对象键包含无法编码的孤立代理项") from exc


def canonical_bytes(value: Any) -> bytes:
    """RFC 8785 规范 JSON 字节串（UTF-8）。

    不含 BOM、无多余空白；数值/字符串/键序的排法见模块文档。任何 JCS 无定义的
    输入（NaN、Infinity、超安全整数、孤立代理项、非 JSON 类型）都抛
    `JsonBodyError`（`ValueError` 子类，兼容旧调用方对 `ValueError` 的捕获）。
    """
    out: list[str] = []
    try:
        _write(value, out)
    except RecursionError as exc:  # 循环引用/嵌套过深
        raise JsonBodyError("请求体无法规范化：存在循环引用或嵌套过深") from exc
    try:
        return "".join(out).encode("utf-8")
    except UnicodeEncodeError as exc:  # pragma: no cover - _escape 已拦代理项
        raise JsonBodyError("规范 JSON 无法编码为 UTF-8") from exc


def canonical_digest(value: Any) -> str:
    """规范 JSON（RFC 8785）的 SHA-256（十六进制小写）。"""
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
