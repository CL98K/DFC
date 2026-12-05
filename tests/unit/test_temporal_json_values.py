"""JSON 业务值的时间文本统一到 `dfc-temporal-v1`（台账 §3.1 第 53 条）。

`dfc/common/codec.py::encode_value` 是预览/执行/连接器共用的业务值入口，行值另走
`dfc/common/rowschema.py` 的 `dfc-temporal-v1`。此前两处各写一份格式（codec 是空格
分隔、去尾零、`+00:00`），同一时刻在 JSON 业务值与行值里文本不同。这里钉住统一后的
口径：

① 写出唯一形态：`T` 分隔、固定 6 位微秒；瞬时值归一到 UTC 并以 `Z` 结尾，墙时不带
   偏移也不换算（与 `rowschema.temporal_datetime_text` 逐字一致）；
② 语义只看 `tzinfo`：带偏移即瞬时值，无偏移即墙时，不猜列语义；
③ 嵌套 dict / list 逐项递归，同样落这一种形态；
④ 读路径仍宽松：旧冻结文本（空格分隔、1—6 位小数、`+00:00`）可读且**原样返回**，
   不迁移、不回写——宽松读入不等于新写出合规。
"""

from __future__ import annotations

import datetime as dt
import re

import pytest

from dfc.common import codec, fieldtype
from dfc.common.rowschema import RowCodecError, check_stored_datetime_text, temporal_datetime_text


def _canonical(type_text: str, value):
    return fieldtype.canonical_value(fieldtype.parse_type(type_text), value)


# --------------------------------------------------------------------------- #
# ① 写出唯一形态
# --------------------------------------------------------------------------- #
def test_encode_datetime_uses_t_separator_and_fixed_microseconds():
    assert codec.encode_value(dt.datetime(2024, 2, 29, 1, 2, 3)) == "2024-02-29T01:02:03.000000"
    assert (
        codec.encode_value(dt.datetime(2024, 2, 29, 1, 2, 3, 450000))
        == "2024-02-29T01:02:03.450000"
    )


def test_encode_datetime_pads_microseconds_to_six_digits():
    # 旧口径去尾零（`.5`），新口径固定 6 位：`500000` / `000005` 都要补齐
    assert (
        codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 500000))
        == "2026-12-03T08:00:00.500000"
    )
    assert (
        codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 5))
        == "2026-12-03T08:00:00.000005"
    )


def test_encode_datetime_instant_normalizes_to_utc_z():
    shanghai = dt.timezone(dt.timedelta(hours=8))
    assert (
        codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 500000, tzinfo=shanghai))
        == "2026-12-03T00:00:00.500000Z"
    )
    # 归一可能跨日：UTC 是唯一判据，不是把偏移换成 `Z`
    assert (
        codec.encode_value(dt.datetime(2024, 1, 1, 3, 0, 0, tzinfo=shanghai))
        == "2023-12-31T19:00:00.000000Z"
    )
    assert (
        codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, tzinfo=dt.timezone.utc))
        == "2026-12-03T08:00:00.000000Z"
    )


def test_encode_datetime_wall_does_not_shift():
    # 墙时只保留字面时刻：不平移、不带偏移、不带 `Z`
    assert codec.encode_value(dt.datetime(2026, 1, 1, 0, 0, 0)) == "2026-01-01T00:00:00.000000"
    assert codec.encode_value(dt.datetime(2026, 12, 31, 23, 59, 59, 999999)) == (
        "2026-12-31T23:59:59.999999"
    )


# --------------------------------------------------------------------------- #
# ② 与行值同一口径（不出现第二份格式）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("value", "semantics"),
    [
        (dt.datetime(2026, 12, 3, 8, 0, 0), "wall"),
        (dt.datetime(2026, 12, 3, 8, 0, 0, 5), "wall"),
        (dt.datetime(2026, 12, 3, 8, 0, 0, tzinfo=dt.timezone.utc), "instant"),
        (
            dt.datetime(2026, 12, 3, 8, 0, 0, 500000, tzinfo=dt.timezone(dt.timedelta(hours=8))),
            "instant",
        ),
    ],
)
def test_json_value_text_matches_row_value_text(value, semantics):
    assert codec.encode_value(value) == temporal_datetime_text(value, semantics=semantics)


# --------------------------------------------------------------------------- #
# ③ 嵌套结构逐项递归
# --------------------------------------------------------------------------- #
def test_encode_row_and_nested_values_share_the_same_shape():
    at = dt.datetime(2024, 2, 29, 1, 2, 3, 450000)
    assert codec.encode_row([at, "2024-02-29"]) == ["2024-02-29T01:02:03.450000", "2024-02-29"]
    assert codec.encode_value({"at": at, "list": [at]}) == {
        "at": "2024-02-29T01:02:03.450000",
        "list": ["2024-02-29T01:02:03.450000"],
    }


# --------------------------------------------------------------------------- #
# fieldtype：声明类型的规范值走同一个 codec
# --------------------------------------------------------------------------- #
def test_fieldtype_datetime_value_follows_codec():
    assert _canonical("datetime", "2026-12-03 08:00:00.5") == "2026-12-03T08:00:00.500000"
    assert _canonical("datetime", "2026-12-03T08:00:00Z") == "2026-12-03T08:00:00.000000Z"
    assert (
        _canonical("datetime", "2026-12-03T08:00:00+08:00") == "2026-12-03T00:00:00.000000Z"
    )


def test_fieldtype_datetime_value_is_idempotent_on_canonical_text():
    wall = _canonical("datetime", "2026-12-03 08:00:00")
    instant = _canonical("datetime", "2026-12-03T08:00:00+08:00")
    assert _canonical("datetime", wall) == wall
    assert _canonical("datetime", instant) == instant


# --------------------------------------------------------------------------- #
# ④ 读路径保持宽松、原样返回
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("text", "semantics"),
    [
        ("2024-02-29 01:02:03", "wall"),
        ("2024-02-29 01:02:03.5", "wall"),
        ("2024-02-29T01:02:03.450000Z", "instant"),
        ("2024-02-29 01:02:03.450000+00:00", "instant"),
        ("2024-02-29 09:02:03.450000+08:00", "instant"),
    ],
)
def test_legacy_text_is_still_readable_and_returned_verbatim(text, semantics):
    # 旧冻结文本可读，且**原样返回**：不迁移、不归一、不回写
    assert check_stored_datetime_text(text, semantics=semantics) == text


def test_codec_output_is_valid_stored_text():
    # 新写出的文本必须能过读路径：带 `Z` 的是瞬时值，不带偏移的是墙时
    wall = codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0))
    instant = codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, tzinfo=dt.timezone.utc))
    assert check_stored_datetime_text(wall, semantics="wall") == wall
    assert check_stored_datetime_text(instant, semantics="instant") == instant


def test_read_path_does_not_mix_semantics():
    # 宽松的是「文本形态」，不是「语义」：墙时带偏移 / 瞬时值不带偏移照样拒绝
    with pytest.raises(RowCodecError) as wall_exc:
        check_stored_datetime_text("2024-02-29 01:02:03+00:00", semantics="wall")
    assert wall_exc.value.code == "rowschema.noncanonical"
    with pytest.raises(RowCodecError) as instant_exc:
        check_stored_datetime_text("2024-02-29 01:02:03", semantics="instant")
    assert instant_exc.value.code == "rowschema.noncanonical"


def test_codec_never_writes_the_legacy_shape():
    """回归：不再产出旧冻结形态（空格分隔、变长小数、`+00:00`）。"""
    shanghai = dt.timezone(dt.timedelta(hours=8))
    wall = codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 500000))
    instant = codec.encode_value(dt.datetime(2026, 12, 3, 8, 0, 0, 500000, tzinfo=shanghai))
    shape = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z?")
    for text in (wall, instant):
        assert " " not in text
        assert "+00:00" not in text
        assert shape.fullmatch(text) is not None, text
