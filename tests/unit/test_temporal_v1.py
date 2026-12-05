"""`dfc-temporal-v1` 新写合同（架构 C.4.3.1 `docs/design/数织云DFC架构设计.md:5536`；
契约 `docs/design/接口契约.md:997`）。

钉三件事：
① 写出唯一形态：`YYYY-MM-DDTHH:MM:SS.ffffff`，瞬时值 UTC 且以 `Z` 结尾，墙时不带偏移；
② 语义不混同：带偏移的瞬时值按 UTC 归一，墙时值带偏移一律拒绝、无偏移值不换算；
③ 宽松读入只属于读路径：旧冻结编码（空格分隔、变长小数、`+00:00`）仍可读且原样返回，
   但新写出始终是规范形态——宽松读入不等于新合同合规。
"""

from __future__ import annotations

import datetime as dt

import pytest

from dfc.common import rowschema
from dfc.common.rowschema import (
    RowCodecError,
    RowSchema,
    decode_payload,
    encode_payload,
    temporal_date_text,
    temporal_datetime_text,
)

# --------------------------------------------------------------------------- #
# 构造
# --------------------------------------------------------------------------- #
def _schema(semantics: str, field: str = "at") -> RowSchema:
    return RowSchema.from_fields(
        [
            {
                "field_id": field,
                "name": field,
                "nullable": False,
                "missing": False,
                "type": {
                    "kind": "datetime",
                    "precision": 6,
                    "semantics": semantics,
                    "value_codec": "dfc-temporal-v1",
                },
            }
        ]
    )


def _legacy_payload(schema: RowSchema, text: str) -> bytes:
    """按旧写出口径造字节：库里已有的文本原样放进行数组，不经新写函数。"""
    row = rowschema._array_header(1) + rowschema._pack_str(text)
    return rowschema._assemble(schema, [row])


# --------------------------------------------------------------------------- #
# ① 新写形状
# --------------------------------------------------------------------------- #
def test_wall_write_is_t_separated_with_six_microseconds() -> None:
    text = temporal_datetime_text(dt.datetime(2024, 2, 29, 1, 2, 3, 450000), semantics="wall")
    assert text == "2024-02-29T01:02:03.450000"
    assert len(text) == 26 and "T" in text and "+" not in text


def test_wall_write_pads_zero_microseconds_to_six_digits() -> None:
    """固定 6 位微秒：整数秒也要写满 `.000000`，不能省略小数段。"""
    text = temporal_datetime_text(dt.datetime(2024, 2, 29, 1, 2, 3), semantics="wall")
    assert text == "2024-02-29T01:02:03.000000"


def test_instant_write_is_utc_with_z_suffix() -> None:
    aware = dt.datetime(2024, 2, 29, 1, 2, 3, 450000, tzinfo=dt.timezone(dt.timedelta(hours=8)))
    text = temporal_datetime_text(aware, semantics="instant")
    assert text == "2024-02-28T17:02:03.450000Z"
    assert text.endswith("Z") and "+" not in text


def test_write_normalises_string_input_to_canonical_shape() -> None:
    """旧写法作**入参**时先解析再重写：新写出不继承空格分隔与变长小数。"""
    assert temporal_datetime_text("2026-01-02 03:04:05.5", semantics="wall") == (
        "2026-01-02T03:04:05.500000"
    )
    assert temporal_datetime_text("2026-01-02T03:04:05.123456Z", semantics="instant") == (
        "2026-01-02T03:04:05.123456Z"
    )


# --------------------------------------------------------------------------- #
# ② 瞬时跨偏移归一 / 墙时不平移
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        # 东八区 → 前一日 UTC
        (dt.datetime(2024, 3, 1, 7, 30, tzinfo=dt.timezone(dt.timedelta(hours=8))),
         "2024-02-29T23:30:00.000000Z"),
        # 负偏移 → 加回小时数，仍是同一天（C.4.3.1 的 UTC 换日方向）
        (dt.datetime(2024, 2, 29, 20, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5))),
         "2024-03-01T01:00:00.000000Z"),
        # 半小时偏移
        (dt.datetime(2024, 3, 1, 5, 30, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))),
         "2024-03-01T00:00:00.000000Z"),
        # 文本形式同样归一
        ("2024-02-29T20:00:00.000000-05:00", "2024-03-01T01:00:00.000000Z"),
    ],
)
def test_instant_values_normalise_across_offsets(value, expected) -> None:
    assert temporal_datetime_text(value, semantics="instant") == expected


def test_wall_values_are_not_shifted() -> None:
    """墙时是墙钟时间：不换算时区，也不因为来源是 UTC 就改钟点。"""
    naive = dt.datetime(2024, 2, 29, 1, 2, 3, 450000)
    assert temporal_datetime_text(naive, semantics="wall") == "2024-02-29T01:02:03.450000"
    assert temporal_datetime_text("2024-02-29 01:02:03.45", semantics="wall") == (
        "2024-02-29T01:02:03.450000"
    )


@pytest.mark.parametrize(
    "value",
    [
        dt.datetime(2024, 2, 29, 1, 2, 3, tzinfo=dt.timezone.utc),
        dt.datetime(2024, 2, 29, 1, 2, 3, tzinfo=dt.timezone(dt.timedelta(hours=-5))),
        "2024-02-29T01:02:03.000000Z",
        "2024-02-29T01:02:03.000000+08:00",
        "2024-02-29T01:02:03.000000-05:00",
    ],
)
def test_wall_rejects_timezone_values(value) -> None:
    """语义不混同：墙时列不接受 `Z`/任何偏移，拒绝而不是平移。"""
    with pytest.raises(RowCodecError, match="时区"):
        temporal_datetime_text(value, semantics="wall")


def test_instant_rejects_naive_values() -> None:
    with pytest.raises(RowCodecError, match="必须带时区"):
        temporal_datetime_text(dt.datetime(2024, 2, 29), semantics="instant")
    with pytest.raises(RowCodecError, match="必须带时区"):
        temporal_datetime_text("2024-02-29T01:02:03.000000", semantics="instant")


@pytest.mark.parametrize(
    "text",
    [
        "2024-02-29T01:02:03.1234567",  # 7 位微秒：超出固定精度，不截断
        "2024-02-29T01:02",  # 缺秒
        "2024-02-29T01:02:03.123456+0800",  # 偏移缺冒号
        "2024-02-30T01:02:03.123456",  # 不存在的日期
        "2024-02-29 01:02:03.",  # 空小数段
    ],
)
def test_write_rejects_malformed_text(text) -> None:
    with pytest.raises(RowCodecError):
        temporal_datetime_text(text, semantics="wall")


# --------------------------------------------------------------------------- #
# ③ 编码闭环与旧读兼容
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("semantics", ["wall", "instant"])
def test_payload_roundtrip_keeps_canonical_text(semantics) -> None:
    schema = _schema(semantics)
    awared = semantics == "instant"
    row = {
        "at": dt.datetime(
            2024, 2, 29, 1, 2, 3, 450000, tzinfo=dt.timezone(dt.timedelta(hours=8))
        )
        if awared
        else dt.datetime(2024, 2, 29, 1, 2, 3, 450000)
    }
    blob = encode_payload(schema, [row])
    text = decode_payload(blob, schema)[0]["at"]
    assert text == ("2024-02-28T17:02:03.450000Z" if awared else "2024-02-29T01:02:03.450000")
    # 规范文本回写字节稳定（编码器不含隐式再规范化）
    assert encode_payload(schema, decode_payload(blob, schema)) == blob


@pytest.mark.parametrize(
    ("semantics", "legacy"),
    [
        ("wall", "2024-02-29 01:02:03.45"),  # 旧写：空格分隔 + 去尾零
        ("wall", "2024-02-29 01:02:03"),  # 旧写：无小数段
        ("instant", "2024-02-28 17:02:03.45+00:00"),  # 旧写：显式 +00:00
        ("instant", "2024-02-28T17:02:03.450000Z"),  # 新写：T + Z
        ("instant", "2024-03-01T01:02:03.450000+08:00"),  # 旧偏移文本原样可读
    ],
)
def test_legacy_text_is_still_readable_and_returned_verbatim(semantics, legacy) -> None:
    """宽松读入：旧材料原样返回，不在读路径批量重写（台账 §3.1 第 11 条）。"""
    schema = _schema(semantics)
    rows = decode_payload(_legacy_payload(schema, legacy), schema)
    assert rows == [{"at": legacy}]


def test_legacy_payload_is_rewritten_only_when_written_again() -> None:
    """读旧写不炸；但把它当新数据再写出去，落盘就是新合同形态。"""
    schema = _schema("instant")
    legacy = "2024-02-28 17:02:03.45+00:00"
    decoded = decode_payload(_legacy_payload(schema, legacy), schema)
    assert decoded[0]["at"] == legacy
    blob = encode_payload(schema, decoded)
    assert decode_payload(blob, schema)[0]["at"] == "2024-02-28T17:02:03.450000Z"


@pytest.mark.parametrize(
    ("semantics", "stored", "code"),
    [
        ("wall", "2024-02-29 01:02:03.45+00:00", "rowschema.noncanonical"),
        ("wall", "2024-02-29T01:02:03.450000Z", "rowschema.noncanonical"),
        ("instant", "2024-02-29 01:02:03.45", "rowschema.noncanonical"),
        ("wall", "2024-02-30 01:02:03.45", "rowschema.temporal_invalid"),
        ("wall", "2024-02-29", "rowschema.temporal_invalid"),
    ],
)
def test_stored_text_semantics_are_still_enforced(semantics, stored, code) -> None:
    """宽松 != 放任：语义错配与假时刻在读路径同样拒绝。"""
    schema = _schema(semantics)
    with pytest.raises(RowCodecError) as caught:
        decode_payload(_legacy_payload(schema, stored), schema)
    assert caught.value.code == code


def test_date_write_stays_calendar_day() -> None:
    assert temporal_date_text(dt.date(2024, 2, 29)) == "2024-02-29"
    with pytest.raises(RowCodecError):
        temporal_date_text(dt.datetime(2024, 2, 29, 0, 0))
    with pytest.raises(RowCodecError):
        temporal_date_text("2024-2-9")
