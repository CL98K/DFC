"""RFC 8785（JCS）规范化测试（D-160 / D-05）。

`dfc/common/jsonx.py::canonical_bytes` 必须是 RFC 8785 的规范化 JSON，而不是
「键排序 + 紧凑分隔符」的近似实现。这里用 RFC 8785 附录 B 的数字位型向量、
UTF-16 键序向量和 ECMAScript 字符串转义规则逐字节校验；数字向量用 IEEE-754
位型构造，避免十进制字面量本身的精度歧义。
"""

from __future__ import annotations

import hashlib
import struct

import pytest

from dfc.common import jsonx

# RFC 8785 §B：IEEE-754 位型 → 期望的规范文本。
RFC8785_NUMBERS: list[tuple[str, str]] = [
    ("0000000000000000", "0"),
    ("8000000000000000", "0"),  # -0
    ("0000000000000001", "5e-324"),
    ("7fefffffffffffff", "1.7976931348623157e+308"),
    ("4340000000000000", "9007199254740992"),
    ("4430000000000000", "295147905179352830000"),
    ("44b52d02c7e14af5", "9.999999999999997e+22"),
    ("44b52d02c7e14af6", "1e+23"),
    ("44b52d02c7e14af7", "1.0000000000000001e+23"),
    ("444b1ae4d6e2ef4e", "999999999999999700000"),
    ("444b1ae4d6e2ef4f", "999999999999999900000"),
    ("444b1ae4d6e2ef50", "1e+21"),
    ("3eb0c6f7a0b5ed8c", "9.999999999999997e-7"),
    ("3eb0c6f7a0b5ed8d", "0.000001"),
    ("41b3de4355555553", "333333333.3333332"),
    ("41b3de4355555554", "333333333.33333325"),
    ("41b3de4355555555", "333333333.3333333"),
    ("41b3de4355555556", "333333333.3333334"),
    ("41b3de4355555557", "333333333.33333343"),
    ("becbf647612f3696", "-0.0000033333333333333333"),
    ("43143ff3c1cb0959", "1424953923781206.2"),
]


def _double(hex_bits: str) -> float:
    return struct.unpack(">d", bytes.fromhex(hex_bits))[0]


@pytest.mark.parametrize(("hex_bits", "expected"), RFC8785_NUMBERS)
def test_rfc8785_number_vectors(hex_bits: str, expected: str) -> None:
    """§B 的每个位型都必须排成同一个十进制文本（含 -0、次正规数、1e21 边界）。"""
    assert jsonx.canonical_bytes(_double(hex_bits)) == expected.encode("utf-8")


def test_rfc8785_key_sorting_uses_utf16_code_units() -> None:
    """`\\r < 1 < U+0080 < ö < € < 😀 < דּ`。

    该输入在 Python 的 code point 序下 `😀`(U+1F600) 会排到 `דּ`(U+FB33) 后面，
    因此能区分「UTF-16 code unit 排序」与「Unicode 标量排序」两种实现。
    """
    value = {
        "\u20ac": "Euro Sign",
        "\r": "Carriage Return",
        "\ufb33": "Hebrew Letter Dalet With Dagesh",
        "1": "One",
        "\U0001f600": "Emoji: Grinning Face",
        "\u0080": "Control",
        "\u00f6": "Latin Small Letter O With Diaeresis",
    }
    expected = (
        '{"\\r":"Carriage Return","1":"One","\u0080":"Control",'
        '"\u00f6":"Latin Small Letter O With Diaeresis","\u20ac":"Euro Sign",'
        '"\U0001f600":"Emoji: Grinning Face",'
        '"\ufb33":"Hebrew Letter Dalet With Dagesh"}'
    )
    assert jsonx.canonical_bytes(value).decode("utf-8") == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("\u20ac", '"\u20ac"'),
        ("\n", '"\\n"'),
        ("\u0000", '"\\u0000"'),
        ("\u001f", '"\\u001f"'),
        ('"', '"\\""'),
        ("\\", '"\\\\"'),
        ("\b\t\f\r", '"\\b\\t\\f\\r"'),
        ("\U0001f600", '"\U0001f600"'),
    ],
)
def test_rfc8785_string_escapes(value: str, expected: str) -> None:
    """ECMAScript 转义规则：控制字符 `\\u00xx`（小写），非 ASCII 原样 UTF-8。"""
    assert jsonx.canonical_bytes(value) == expected.encode("utf-8")


def test_control_characters_use_lowercase_hex() -> None:
    """RFC 8785 §3.2.2.2 硬性要求小写十六进制；大写 `\\u000A` 不合规。"""
    assert jsonx.canonical_bytes("\u0001\u000e") == b'"\\u0001\\u000e"'


def test_structured_document() -> None:
    """键递归排序、无空白、`true/false/null`、整数不带 `.0`。"""
    value = {
        "numbers": [333333333.33333329, 1e30, 4.5, 2e-3, 1e-27],
        "literals": [None, True, False],
        "nested": {"b": 1, "a": {"d": 2, "c": [3]}},
    }
    expected = (
        '{"literals":[null,true,false],'
        '"nested":{"a":{"c":[3],"d":2},"b":1},'
        '"numbers":[333333333.3333333,1e+30,4.5,0.002,1e-27]}'
    )
    assert jsonx.canonical_bytes(value).decode("utf-8") == expected


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_rejects_non_finite(value: float) -> None:
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.canonical_bytes(value)


@pytest.mark.parametrize("value", [2**53, -(2**53), 2**63, 10**30])
def test_rejects_unsafe_integers(value: int) -> None:
    """JCS 只对 IEEE-754 双精度可精确表示的数有定义，超出必须拒绝而非丢精度。"""
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.canonical_bytes(value)


def test_accepts_safe_integer_boundaries() -> None:
    assert jsonx.canonical_bytes(2**53 - 1) == b"9007199254740991"
    assert jsonx.canonical_bytes(-(2**53 - 1)) == b"-9007199254740991"


def test_negative_zero_and_integral_floats() -> None:
    """`-0.0` → `0`，`4.0` → `4`（ES 不写 `.0`），`1` 与 `1.0` 字节相同。"""
    assert jsonx.canonical_bytes(-0.0) == b"0"
    assert jsonx.canonical_bytes(0.0) == b"0"
    assert jsonx.canonical_bytes(4.0) == b"4"
    assert jsonx.canonical_bytes(1) == jsonx.canonical_bytes(1.0) == b"1"


@pytest.mark.parametrize("value", ["\ud800", "\udc00", {"\ud800": 1}, ["\udfff"]])
def test_rejects_lone_surrogate(value: object) -> None:
    """孤立代理项无法编码为 UTF-8：宁可拒绝，也不输出 WTF-8 之类的非标准字节。"""
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.canonical_bytes(value)


def test_canonical_bytes_is_order_independent() -> None:
    """同一语义的两种键插入顺序必须得到同一字节串（幂等链路的前提）。"""
    left = {"b": 2, "a": 1}
    right = {"a": 1, "b": 2}
    assert jsonx.canonical_bytes(left) == jsonx.canonical_bytes(right)
    assert jsonx.canonical_bytes(left) == jsonx.canonical_bytes(left)


def test_canonical_digest_is_sha256_of_canonical_bytes() -> None:
    value = {"event_id": "evt-1", "workspace_revision": 7, "ok": True}
    raw = jsonx.canonical_bytes(value)
    assert jsonx.canonical_digest(value) == hashlib.sha256(raw).hexdigest()
    assert jsonx.canonical_digest({"a": 1, "b": 2}) == jsonx.canonical_digest({"b": 2, "a": 1})
    assert jsonx.canonical_digest({"a": 1}) != jsonx.canonical_digest({"a": 2})
