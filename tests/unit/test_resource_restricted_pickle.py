"""资源快照受限读取（设计 §9.49「禁止对象执行与通用 pickle.loads 整表恢复」）。"""

from __future__ import annotations

import datetime
import decimal
import pickle
import uuid
from pathlib import Path
from typing import Any

import pytest

from dfc.runtime.resources import codec
from dfc.runtime.resources.restricted import (
    MAX_PAYLOAD_BYTES_ENV,
    RestrictedPickleError,
    UnsupportedScalar,
    loads_row,
    loads_rows,
)


def _rows() -> list[dict[str, Any]]:
    return [
        {"id": "1", "name": "甲", "score": 1.5},
        {"id": "2", "name": None, "score": 0},
    ]


def test_roundtrip_accepts_own_bytes() -> None:
    rows = _rows()
    payload = codec.encode(rows)
    assert codec.decode(payload) == rows
    assert loads_row(pickle.dumps(rows[0], protocol=codec.PICKLE_PROTOCOL)) == rows[0]


@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("1.25"),
        datetime.date(2026, 12, 5),
        datetime.datetime(2026, 12, 5, 8, 30, tzinfo=datetime.timezone.utc),
        datetime.timedelta(seconds=90),
        uuid.UUID("2b1f3f5c-0f6f-4c73-9f2f-6f1c0d9a1b23"),
    ],
)
def test_whitelisted_scalars_pass(value: Any) -> None:
    payload = pickle.dumps([{"v": value}], protocol=codec.PICKLE_PROTOCOL)
    assert codec.decode(payload) == [{"v": value}]


def test_object_construction_payload_is_rejected(tmp_path: Path) -> None:
    """带 `__reduce__` 的字节必须被拒绝，且**没有**任何代码被执行。"""
    marker = tmp_path / "pwned.txt"

    class Evil:
        def __reduce__(self) -> Any:  # noqa: D401 - 构造恶意 payload
            return (open, (str(marker), "w"))

    payload = pickle.dumps([{"v": Evil()}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)
    assert not marker.exists()


def test_unsupported_scalar_names_the_type() -> None:
    payload = pickle.dumps([{"v": {1, 2}}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError) as caught:
        codec.decode(payload)
    assert "set" in str(caught.value)


def test_wrong_shape_rejected() -> None:
    payload = pickle.dumps({"not": "a list"}, protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)
    payload = pickle.dumps(["not-a-dict"], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)


def test_payload_size_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(MAX_PAYLOAD_BYTES_ENV, "16")
    payload = codec.encode(_rows())
    assert len(payload) > 16
    with pytest.raises(RestrictedPickleError):
        loads_rows(payload)


def test_empty_payload_rejected() -> None:
    with pytest.raises(codec.CodecError):
        codec.decode(b"")
    with pytest.raises(RestrictedPickleError):
        loads_row(b"")


class Opaque:
    """模块级类：pickle 无法序列化函数内定义的局部类。"""


def test_unsupported_scalar_type_is_reported() -> None:
    payload = pickle.dumps([{"v": Opaque()}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(UnsupportedScalar) as caught:
        loads_rows(payload)
    assert caught.value.module == __name__
