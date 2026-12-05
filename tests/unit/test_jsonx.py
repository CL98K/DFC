"""A1：请求体解析必须严格（契约 §7.2 / §10 必修缺陷⑤）。

DEMO 版对非法 JSON 静默返回 `{}`，导致「参数没传」和「传了坏数据」无法区分；
生产版必须显式失败。
"""

from __future__ import annotations

import pytest

from dfc.common import jsonx


def test_valid_object_roundtrip() -> None:
    assert jsonx.loads_strict(b'{"a": 1, "b": [1, 2]}') == {"a": 1, "b": [1, 2]}
    assert jsonx.loads_strict('{"名字": "值"}') == {"名字": "值"}


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"{",
        b'{"a": 1,}',
        b"not json",
        b'{"a": 1} trailing',
    ],
)
def test_invalid_json_is_rejected(raw: bytes) -> None:
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.loads_strict(raw)


def test_duplicate_keys_are_rejected() -> None:
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.loads_strict(b'{"a": 1, "a": 2}')


@pytest.mark.parametrize("raw", [b'{"a": NaN}', b'{"a": Infinity}', b'{"a": -Infinity}'])
def test_non_finite_numbers_are_rejected(raw: bytes) -> None:
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.loads_strict(raw)


def test_invalid_utf8_is_rejected() -> None:
    with pytest.raises(jsonx.JsonBodyError):
        jsonx.loads_strict(b'{"a": "\xff\xfe"}')


def test_canonical_digest_ignores_key_order() -> None:
    assert jsonx.canonical_digest({"b": 1, "a": 2}) == jsonx.canonical_digest({"a": 2, "b": 1})


def test_canonical_digest_detects_value_change() -> None:
    assert jsonx.canonical_digest({"a": 1}) != jsonx.canonical_digest({"a": 2})


def test_canonical_bytes_is_compact_utf8() -> None:
    raw = jsonx.canonical_bytes({"名字": "值", "a": [1, 2]})
    assert raw == '{"a":[1,2],"名字":"值"}'.encode("utf-8")


def test_canonical_bytes_rejects_non_finite() -> None:
    with pytest.raises(ValueError):
        jsonx.canonical_bytes({"a": float("nan")})


def test_sha256_hex_matches_known_vector() -> None:
    assert jsonx.sha256_hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
