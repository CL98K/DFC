"""`dfc-row-schema-v1` / `dfc-msgpack-rows-v1` / `dfc-decimal-v1` 契约测试（架构 §6.3.3）。

这里钉的是**字节级**冻结向量：schema 摘要、完整 payload 十六进制、NULL/missing 语义、
数值与时间边界，以及恶意输入的错误码。任何一条改了，都说明线上载荷格式变了，
必须同时改设计文档，而不是悄悄放宽断言。
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest

from dfc.common import rowschema
from dfc.common.jsonx import canonical_bytes
from dfc.common.rowschema import (
    ENVELOPE_VERSION,
    RowCodecError,
    RowSchema,
    decode_payload,
    decimal_text,
    encode_payload,
    temporal_date_text,
    temporal_datetime_text,
)

# --------------------------------------------------------------------------- #
# 冻结向量（黄金向量，3 组）
# --------------------------------------------------------------------------- #

V1_FIELDS = [
    {"field_id": "id", "name": "id", "nullable": False, "missing": False, "type": {"kind": "int64"}},
    {
        "field_id": "name",
        "name": "name",
        "nullable": True,
        "missing": False,
        "type": {"kind": "string", "max_length": 64},
    },
    {
        "field_id": "amount",
        "name": "amount",
        "nullable": True,
        "missing": True,
        "type": {"kind": "decimal", "precision": 10, "scale": 2, "value_codec": "dfc-decimal-v1"},
    },
    {
        "field_id": "day",
        "name": "day",
        "nullable": True,
        "missing": True,
        "type": {"kind": "date", "value_codec": "dfc-temporal-v1"},
    },
    {
        "field_id": "at",
        "name": "at",
        "nullable": True,
        "missing": True,
        "type": {
            "kind": "datetime",
            "precision": 6,
            "semantics": "wall",
            "value_codec": "dfc-temporal-v1",
        },
    },
]
V1_HASH = "57d33f65036a2da3ece032713be71ca02d633b24ae2a1576e82357d12f151f8b"
V1_ROWS = [
    {
        "id": 1,
        "name": "a",
        "amount": Decimal("12.3"),
        "day": dt.date(2024, 2, 29),
        "at": dt.datetime(2024, 2, 29, 1, 2, 3, 450000),
    },
    # name 声明 nullable=True/missing=False → 必须显式给 None；amount/day/at 可缺省（missing）
    {"id": -2, "name": None},
]
V1_HEX = (
    "93b36466632d6d73677061636b2d726f77732d7631c420"
    + V1_HASH
    + "929501a161a531322e3330aa323032342d30322d3239ba323032342d30322d32395430313a30323a30332e343530303030"
    "95fec0c70001c70001c70001"
)

V2_FIELDS = [
    {"field_id": "id", "name": "id", "nullable": False, "missing": False, "type": {"kind": "int64"}},
    {
        "field_id": "ratio",
        "name": "ratio",
        "nullable": True,
        "missing": False,
        "type": {"kind": "float64", "allow_nonfinite": True},
    },
    {"field_id": "flag", "name": "flag", "nullable": True, "missing": False, "type": {"kind": "bool"}},
    {"field_id": "raw", "name": "raw", "nullable": True, "missing": False, "type": {"kind": "binary"}},
]
V2_HASH = "9ec6167824afce3a3e803344d3e943d85872ee90ad8d4c052d5a3a0e14c3a73f"
V2_ROWS = [
    {"id": -9223372036854775808, "ratio": 0.0, "flag": False, "raw": b""},
    {"id": 9223372036854775807, "ratio": float("inf"), "flag": True, "raw": b"\x00\xff"},
    {"id": -1, "ratio": 1.5, "flag": None, "raw": None},
]
V2_HEX = (
    "93b36466632d6d73677061636b2d726f77732d7631c420"
    + V2_HASH
    + "9394d38000000000000000cb0000000000000000c2c400"
    "94cf7fffffffffffffffcb7ff0000000000000c3c40200ff"
    "94ffcb3ff8000000000000c0c0"
)

V3_FIELDS = [
    {
        "field_id": "k",
        "name": "k",
        "nullable": False,
        "missing": False,
        "type": {"kind": "string", "max_length": 8},
    },
    {
        "field_id": "tags",
        "name": "tags",
        "nullable": True,
        "missing": True,
        "type": {
            "kind": "list",
            "element": {"nullable": False, "type": {"kind": "string", "max_length": 8}},
        },
    },
    {
        "field_id": "meta",
        "name": "meta",
        "nullable": True,
        "missing": True,
        "type": {
            "kind": "object",
            "fields": [
                {
                    "field_id": "at",
                    "name": "at",
                    "nullable": True,
                    "missing": True,
                    "type": {
                        "kind": "datetime",
                        "precision": 6,
                        "semantics": "instant",
                        "value_codec": "dfc-temporal-v1",
                    },
                },
                {
                    "field_id": "n",
                    "name": "n",
                    "nullable": True,
                    "missing": False,
                    "type": {"kind": "int64"},
                },
            ],
        },
    },
]
V3_HASH = "23363a05e976a88849d3c3f47fd4385c1c630bb65dd4eeb04e266a233f5a9bd2"
V3_ROWS = [
    {
        "k": "a",
        "tags": ["x", "y"],
        # +08:00 的 aware 时间 → instant 语义归一到 UTC 文本
        "meta": {
            "at": dt.datetime(
                2024, 2, 29, 1, 2, 3, 450000, tzinfo=dt.timezone(dt.timedelta(hours=8))
            ),
            "n": 7,
        },
    },
    {"k": "b"},
]
V3_HEX = (
    "93b36466632d6d73677061636b2d726f77732d7631c420"
    + V3_HASH
    + "9293a16192a178a179"
    "92bb323032342d30322d32385431373a30323a30332e3435303030305a07"
    "93a162c70001c70001"
)


def _schema(fields, key=()):
    return RowSchema.from_fields(fields, unique_key=key)


@pytest.mark.parametrize(
    "name, fields, key, rows, digest, expected_hex",
    [
        ("mixed", V1_FIELDS, ("id",), V1_ROWS, V1_HASH, V1_HEX),
        ("numeric", V2_FIELDS, ("id",), V2_ROWS, V2_HASH, V2_HEX),
        ("struct", V3_FIELDS, ("k",), V3_ROWS, V3_HASH, V3_HEX),
    ],
)
def test_golden_vectors_are_frozen(name, fields, key, rows, digest, expected_hex) -> None:
    """三组冻结向量：摘要 + 完整 payload 十六进制都必须逐字节稳定。"""
    schema = _schema(fields, key)
    assert schema.schema_hash == digest, f"{name}: schema 摘要漂移"
    blob = encode_payload(schema, rows)
    assert blob.hex() == expected_hex, f"{name}: payload 字节漂移"
    # 反向：同一份字节必须解回同一份行（幂等，不含隐式规范化）
    assert encode_payload(schema, decode_payload(blob, schema)) == blob


def test_schema_document_is_jcs_and_carries_contract_keys() -> None:
    """S 的键集与 JCS 序是契约的一部分：多一个键、换一个序都算改协议。"""
    schema = _schema(V1_FIELDS, ("id",))
    document = schema.document
    assert set(document) == {
        "schema_version",
        "fields",
        "unique_key",
        "row_order",
        "extra_fields",
    }
    assert document["schema_version"] == 1
    assert document["row_order"] == "frozen_ordinal"
    assert document["extra_fields"] == "reject"
    assert document["unique_key"] == ["id"]
    assert canonical_bytes(document) == schema.jcs_bytes
    # JCS：键按 UTF-16 code unit 升序
    assert schema.jcs_bytes.startswith(b'{"extra_fields":"reject","fields":[')


def test_schema_document_roundtrips_through_from_document() -> None:
    """冻结在计划里的 S 必须能原样重建出同一个摘要（解码侧的唯一入口）。"""
    schema = _schema(V3_FIELDS, ("k",))
    assert RowSchema.from_document(schema.document).schema_hash == schema.schema_hash
    for broken in (
        dict(schema.document, extra="x"),
        {k: v for k, v in schema.document.items() if k != "row_order"},
        dict(schema.document, schema_version=2),
        dict(schema.document, row_order="by_name"),
    ):
        with pytest.raises(RowCodecError):
            RowSchema.from_document(broken)


def test_unique_key_must_reference_a_non_null_field() -> None:
    """唯一键只能引用非 null 且 missing=false 的根字段（§6.3.3）。"""
    nullable = [
        {"field_id": "id", "name": "id", "nullable": True, "missing": False, "type": {"kind": "int64"}},
    ]
    with pytest.raises(RowCodecError, match="unique_key"):
        RowSchema.from_fields(nullable, unique_key=("id",))
    missing_ok = [
        {"field_id": "id", "name": "id", "nullable": False, "missing": True, "type": {"kind": "int64"}},
    ]
    with pytest.raises(RowCodecError, match="unique_key"):
        RowSchema.from_fields(missing_ok, unique_key=("id",))
    with pytest.raises(RowCodecError, match="不存在"):
        RowSchema.from_fields(V2_FIELDS[:1], unique_key=("nope",))


# --------------------------------------------------------------------------- #
# NULL / missing 语义
# --------------------------------------------------------------------------- #


def test_missing_is_encoded_nil_free_and_roundtrips_as_absent_key() -> None:
    """missing 唯一表示 `c7 00 01`（ext8 长度 0、type code 1），解码后**省略该键**。"""
    schema = _schema(V1_FIELDS, ("id",))
    row = {"id": 3, "name": "c"}  # amount/day/at 三个 missing=true 字段全部缺省
    blob = encode_payload(schema, [row])
    assert rowschema.MISSING_BYTES in blob
    assert blob.count(rowschema.MISSING_BYTES) == 3
    assert decode_payload(blob, schema) == [{"id": 3, "name": "c"}]


def test_explicit_null_uses_nil_not_missing() -> None:
    schema = _schema(V2_FIELDS, ("id",))
    blob = encode_payload(schema, [{"id": 1, "ratio": None, "flag": None, "raw": None}])
    assert rowschema.MISSING_BYTES not in blob
    assert blob.endswith(b"\xc0\xc0\xc0")
    assert decode_payload(blob, schema) == [{"id": 1, "ratio": None, "flag": None, "raw": None}]


def test_omitting_a_missing_false_field_is_rejected() -> None:
    """缺省非 missing 字段是数据错误，不是「当成 NULL」——否则 NULL/missing 就混了。"""
    schema = _schema(V2_FIELDS, ("id",))
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": 1}])
    assert caught.value.code == "rowschema.value_missing"
    assert "第 1 行" in caught.value.message and "ratio" in caught.value.message


def test_null_in_a_not_nullable_field_is_rejected() -> None:
    schema = _schema(V2_FIELDS, ("id",))
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": None, "ratio": 1.0, "flag": None, "raw": None}])
    assert caught.value.code == "rowschema.null_forbidden"
    assert "id" in caught.value.message


def test_missing_marker_in_a_missing_false_field_is_rejected() -> None:
    """`c7 00 01` 出现在不允许 missing 的列上必须拒绝（missing 越权）。"""
    schema = _schema(V2_FIELDS, ("id",))
    good = encode_payload(_schema(V2_FIELDS[:1], ()), [{"id": 1}])
    forged = good[:-1] + rowschema.MISSING_BYTES  # 把 id 的 0x01 换成 missing 标记
    with pytest.raises(RowCodecError) as caught:
        decode_payload(forged, _schema(V2_FIELDS[:1], ()))
    assert caught.value.code == "rowschema.missing_forbidden"


# --------------------------------------------------------------------------- #
# dfc-decimal-v1：精确系数、唯一固定 scale、拒绝浮点中转/舍入
# --------------------------------------------------------------------------- #


def test_decimal_text_is_exact_and_fixed_scale() -> None:
    assert decimal_text(Decimal("12.3"), precision=10, scale=2) == "12.30"
    assert decimal_text("12.30", precision=10, scale=2) == "12.30"
    assert decimal_text(7, precision=3, scale=0) == "7"
    assert decimal_text(Decimal("-0.00"), precision=10, scale=2) == "0.00"
    assert decimal_text(Decimal("1.005"), precision=10, scale=3) == "1.005"
    assert decimal_text(Decimal("1E+2"), precision=6, scale=1) == "100.0"


@pytest.mark.parametrize(
    "value, code",
    [
        (12.3, "rowschema.decimal_invalid"),  # 浮点中转一律拒绝
        (Decimal("1.234"), "rowschema.decimal_scale"),  # 超 scale 不得舍入
        (Decimal("123456789.00"), "rowschema.decimal_precision"),  # 9+2 位 > precision=10
        (True, "rowschema.decimal_invalid"),
        (None, "rowschema.decimal_invalid"),
    ],
)
def test_decimal_rejects_lossy_inputs(value, code) -> None:
    with pytest.raises(RowCodecError) as caught:
        decimal_text(value, precision=10, scale=2)
    assert caught.value.code == code


def test_decimal_in_payload_is_a_string_and_refuses_float_rows() -> None:
    schema = _schema(V1_FIELDS, ("id",))
    blob = encode_payload(schema, [{"id": 1, "name": "a", "amount": Decimal("0.05")}])
    assert b"\xa40.05" in blob  # 唯一固定 scale 文本，不是 msgpack 数字
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": 1, "name": "a", "amount": 0.05}])
    assert caught.value.code == "rowschema.decimal_invalid"


# --------------------------------------------------------------------------- #
# 时间语义
# --------------------------------------------------------------------------- #


def test_temporal_texts_are_unique_per_value() -> None:
    assert temporal_date_text(dt.date(2024, 2, 29)) == "2024-02-29"
    assert temporal_datetime_text(dt.datetime(2024, 2, 29, 1, 2, 3), semantics="wall") == (
        "2024-02-29T01:02:03.000000"
    )
    assert temporal_datetime_text(
        dt.datetime(2024, 2, 29, 1, 2, 3, 450000), semantics="wall"
    ) == "2024-02-29T01:02:03.450000"
    aware = dt.datetime(2024, 2, 29, 1, 2, 3, tzinfo=dt.timezone(dt.timedelta(hours=8)))
    assert temporal_datetime_text(aware, semantics="instant") == "2024-02-28T17:02:03.000000Z"


def test_temporal_semantics_are_enforced() -> None:
    aware = dt.datetime(2024, 2, 29, 1, 2, 3, tzinfo=dt.timezone.utc)
    with pytest.raises(RowCodecError, match="时区"):
        temporal_datetime_text(aware, semantics="wall")
    with pytest.raises(RowCodecError, match="时区"):
        temporal_datetime_text(dt.datetime(2024, 2, 29), semantics="instant")
    with pytest.raises(RowCodecError, match="date 文本"):
        temporal_date_text("2024-2-9")
    with pytest.raises(RowCodecError):
        temporal_date_text(dt.datetime(2024, 2, 29))  # datetime 不许写进 date 列


# --------------------------------------------------------------------------- #
# 恶意输入：先核长度/深度/元素/工作集，再分配；类型不符直接拒
# --------------------------------------------------------------------------- #


def _schema_two_strings():
    return RowSchema.from_fields(
        [
            {
                "field_id": "a",
                "name": "a",
                "nullable": True,
                "missing": False,
                "type": {"kind": "string", "max_length": 1024},
            },
            {
                "field_id": "b",
                "name": "b",
                "nullable": True,
                "missing": False,
                "type": {"kind": "string", "max_length": 1024},
            },
        ]
    )


def test_truncated_string_header_is_rejected_before_allocation() -> None:
    """str32 声称 4 GiB：不得先分配再发现不够，必须当场报截断。"""
    schema = _schema_two_strings()
    prefix = (b"\x93" + rowschema._pack_str(ENVELOPE_VERSION) + b"\xc4\x20" + schema.schema_hash_bytes)
    blob = prefix + b"\x91\x92" + b"\xdb\xff\xff\xff\xff" + b"x"
    with pytest.raises(RowCodecError) as caught:
        decode_payload(blob, schema)
    assert caught.value.code == "rowschema.truncated"


def test_oversize_payload_is_rejected_before_parsing() -> None:
    schema = _schema_two_strings()
    blob = encode_payload(schema, [{"a": "x", "b": "y"}])
    with pytest.raises(RowCodecError) as caught:
        decode_payload(blob, schema, budget=rowschema.DecodeBudget(max_bytes=8))
    assert caught.value.code == "rowschema.oversize"


def test_huge_element_count_is_rejected() -> None:
    """行数声称 100 万但字节不够：先按元素预算拒，不进循环。"""
    schema = _schema_two_strings()
    prefix = (b"\x93" + rowschema._pack_str(ENVELOPE_VERSION) + b"\xc4\x20" + schema.schema_hash_bytes)
    blob = prefix + b"\xdd\x00\x0f\x42\x40"
    with pytest.raises(RowCodecError) as caught:
        decode_payload(blob, schema)
    assert caught.value.code in {"rowschema.oversize", "rowschema.truncated", "rowschema.element_budget"}


def test_deeply_nested_value_is_rejected_by_depth() -> None:
    """嵌套超过 64 层必须拒（不得先递归构造对象）。"""
    deep = {"kind": "list", "element": {"nullable": False, "type": {"kind": "int64"}}}
    for _ in range(rowschema.MAX_BUSINESS_DEPTH + 4):
        deep = {"kind": "list", "element": {"nullable": False, "type": deep}}
    with pytest.raises(RowCodecError) as caught:
        RowSchema.from_fields(
            [{"field_id": "a", "name": "a", "nullable": True, "missing": False, "type": deep}]
        )
    assert caught.value.code == "rowschema.depth"


def test_type_mismatch_is_rejected() -> None:
    schema = _schema(V2_FIELDS, ("id",))
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": "1", "ratio": 1.0, "flag": None, "raw": None}])
    assert caught.value.code == "rowschema.type_mismatch"
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": True, "ratio": 1.0, "flag": None, "raw": None}])
    assert caught.value.code == "rowschema.type_mismatch"
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"id": 2**63, "ratio": 1.0, "flag": None, "raw": None}])
    assert caught.value.code == "rowschema.value_range"


def test_map_and_unknown_extension_are_forbidden() -> None:
    schema = _schema_two_strings()
    prefix = (b"\x93" + rowschema._pack_str(ENVELOPE_VERSION) + b"\xc4\x20" + schema.schema_hash_bytes)
    with pytest.raises(RowCodecError) as caught:
        decode_payload(prefix + b"\x91\x81", schema)  # 行是 map
    assert caught.value.code == "rowschema.map_forbidden"
    with pytest.raises(RowCodecError) as caught:
        decode_payload(prefix + b"\x91\x92\xc7\x02\x02xx", schema)  # ext type 2
    assert caught.value.code == "rowschema.extension_forbidden"


def test_noncanonical_length_header_and_trailing_bytes_are_rejected() -> None:
    schema = _schema_two_strings()
    prefix = (b"\x93" + rowschema._pack_str(ENVELOPE_VERSION) + b"\xc4\x20" + schema.schema_hash_bytes)
    blob = prefix + b"\x91\x92\xd9\x01a\xd9\x01b"  # str8 长度 1：非最短形式
    with pytest.raises(RowCodecError) as caught:
        decode_payload(blob, schema)
    assert caught.value.code == "rowschema.noncanonical"
    good = encode_payload(schema, [{"a": "x", "b": "y"}])
    with pytest.raises(RowCodecError) as caught:
        decode_payload(good + b"\x00", schema)
    assert caught.value.code == "rowschema.trailing"


def test_schema_hash_mismatch_and_unknown_version_are_rejected() -> None:
    # 列序/类型完全一样，但上限不同 → 摘要必须不同，载荷不得冒充
    other = RowSchema.from_fields(
        [
            {
                "field_id": "a",
                "name": "a",
                "nullable": True,
                "missing": False,
                "type": {"kind": "string", "max_length": 512},
            },
            {
                "field_id": "b",
                "name": "b",
                "nullable": True,
                "missing": False,
                "type": {"kind": "string", "max_length": 1024},
            },
        ]
    )
    assert other.schema_hash != _schema_two_strings().schema_hash
    blob = encode_payload(_schema_two_strings(), [{"a": "x", "b": "y"}])
    with pytest.raises(RowCodecError) as caught:
        decode_payload(blob, other)
    assert caught.value.code == "rowschema.schema_mismatch"
    forged = b"\x93" + rowschema._pack_str("dfc-msgpack-rows-v2") + b"\xc4\x20" + other.schema_hash_bytes
    with pytest.raises(RowCodecError) as caught:
        decode_payload(forged + b"\x90", other)
    assert caught.value.code == "rowschema.unsupported_version"


def test_extra_field_is_rejected() -> None:
    schema = _schema_two_strings()
    with pytest.raises(RowCodecError) as caught:
        encode_payload(schema, [{"a": "x", "b": "y", "c": "z"}])
    assert caught.value.code == "rowschema.extra_field"


def test_arity_mismatch_is_rejected_on_decode() -> None:
    schema = _schema_two_strings()
    prefix = (b"\x93" + rowschema._pack_str(ENVELOPE_VERSION) + b"\xc4\x20" + schema.schema_hash_bytes)
    with pytest.raises(RowCodecError) as caught:
        decode_payload(prefix + b"\x91\x91\xa1x", schema)
    assert caught.value.code == "rowschema.arity"


def test_empty_payload_decodes_to_no_rows() -> None:
    assert decode_payload(b"", _schema_two_strings()) == []
