"""R08 回归：快照写入侧必须把业务值编码成基础值（§3.2）。

审计 R08：`codec.SnapshotBuilder` 只稳定键序（`codec.py:159`），行值原样交给
`pickle`（`:174` / `:193`）。连接器适配后行里是原生 `Decimal`/`date`/`datetime`
（`dfc/runtime/connectors/type_map.py:404` 起），`pickle` 会把它们写成
`GLOBAL`/`REDUCE` 引用；读取侧 `restricted` 是正白名单（拒 `STACK_GLOBAL`），
所以「刷新 → 定版 → 装载」链在真实业务类型上必断。

修复方向只能是写入侧：读取侧的收紧有独立单测锁着
（`tests/unit/test_resource_restricted_pickle.py`），不能为迁就编码器放宽。
"""

from __future__ import annotations

import datetime as dt
import decimal
import uuid

import pytest

from dfc.common import codec as value_codec
from dfc.runtime.resources import codec


def _rows() -> list[dict[str, object]]:
    return [
        {
            "id": 1,
            "amt": decimal.Decimal("1.50"),
            "day": dt.date(2026, 1, 2),
            "at": dt.datetime(2026, 1, 2, 3, 4, 5, 123000),
            "uid": uuid.UUID("01234567-89ab-cdef-0123-456789abcdef"),
            "blob": b"\x00\x01",
            "tags": ["a", decimal.Decimal("2.5")],
        }
    ]


@pytest.mark.parametrize("incremental", [True, False])
def test_snapshot_of_business_values_is_readable(
    incremental: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """两代编码器（逐对象 save / 整表回退）都必须写出基础值。"""
    if not incremental:
        monkeypatch.setattr(codec, "_INCREMENTAL_PICKLER", None)

    payload = codec.encode(_rows())
    decoded = codec.decode(payload)

    row = _rows()[0]
    assert decoded == [
        {
            "id": 1,
            "amt": "1.50",
            "day": "2026-01-02",
            "at": value_codec.encode_value(row["at"]),
            "uid": "01234567-89ab-cdef-0123-456789abcdef",
            "blob": b"\x00\x01",
            "tags": ["a", "2.5"],
        }
    ]


def test_binary_stays_binary() -> None:
    """`bytes` 是读取侧允许的基础值：不要被改写成 `$binary` 包装对象。"""
    assert codec.decode(codec.encode([{"b": b"raw"}])) == [{"b": b"raw"}]


def test_nonfinite_float_is_rejected_at_write() -> None:
    """基础值编码同样拒非有限数，错误类型是快照编解码的 `CodecError`。"""
    with pytest.raises(codec.CodecError):
        codec.encode([{"x": float("nan")}])


def test_columns_keep_source_order_after_encoding() -> None:
    """编码后列序仍按源表头顺序冻结，不因排序键而改列序。"""
    snapshot = codec.pack([{"b": 1, "a": 2}])
    assert snapshot.columns == ("b", "a")
    assert codec.decode(snapshot.payload_bytes()) == [{"a": 2, "b": 1}]
