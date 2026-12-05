"""块编码单元测试：`dfc/runtime/connectors/base.py` 的 codec 合同（架构 §6.3.3）。

当前合同是 **MessagePack-only + 绑定行 schema**：`payload_blob` 只产出
``["dfc-msgpack-rows-v1", schema_hash, [[...按冻结列序的单元]...]]``，`decode_payload`
必须拿到同一份 `RowSchema` 才解；pickle 反序列化、JSON 回落、首字节嗅探、无 schema
的「按样本猜列序」都已删除。覆盖：

① 信封是三元数组、行是**数组**（不是 map），摘要与 schema 逐字节一致；
② `None` / NaN / bytes / decimal / date / datetime 按类型声明还原（不静默改写）；
③ `fit_block` 按**实际序列化字节**判上限：尾部回退不丢行、单行超限立即失败；
④ pickle / JSON 旧载荷、缺版本与未知版本一律拒绝（安全拒绝，无兼容分支）；
⑤ 结构严格：裸行数组、错版本、行是 map、单元数不符、ext、非规范长度头、尾随字节；
⑥ 编码侧超范围值报定位错误；⑦ `seal` 复用同一份最终字节，不二次序列化。

这些是纯函数级测试，不连数据库、不起子进程。
"""

from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import math
import pickle

import msgpack
import pytest

from dfc.common.rowschema import ENVELOPE_VERSION, RowSchema
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    ENCODING_VERSION,
    LEGACY_ENCODING_VERSION,
    LEGACY_PICKLE_ENCODING_VERSION,
    MAX_CHUNK_BYTES,
    Chunk,
    ConnError,
    canonical_row,
    decode_payload,
    fit_block,
    payload_blob,
    payload_bytes,
    payload_digest,
    payload_sha256,
)

SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "id",
            "name": "id",
            "nullable": False,
            "missing": False,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "name",
            "name": "name",
            "nullable": True,
            "missing": False,
            "type": {"kind": "string", "max_length": 64},
        },
    ],
    unique_key=("id",),
)

#: 覆盖每一种标量 + missing 语义的宽表
WIDE = RowSchema.from_fields(
    [
        {
            "field_id": "id",
            "name": "id",
            "nullable": False,
            "missing": False,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "name",
            "name": "name",
            "nullable": True,
            "missing": False,
            "type": {"kind": "string", "max_length": 64},
        },
        {
            "field_id": "ratio",
            "name": "ratio",
            "nullable": True,
            "missing": False,
            "type": {"kind": "float64", "allow_nonfinite": True},
        },
        {
            "field_id": "raw",
            "name": "raw",
            "nullable": True,
            "missing": False,
            "type": {"kind": "binary"},
        },
        {
            "field_id": "amount",
            "name": "amount",
            "nullable": True,
            "missing": True,
            "type": {
                "kind": "decimal",
                "precision": 10,
                "scale": 2,
                "value_codec": "dfc-decimal-v1",
            },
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
    ],
    unique_key=("id",),
)


def _envelope(rows: object, schema: RowSchema = SCHEMA, version: object = ENVELOPE_VERSION) -> bytes:
    """按合同拼一份信封（等价于编码器输出，用于手工构造坏载荷）。"""
    return msgpack.packb([version, schema.schema_hash_bytes, rows], use_bin_type=True)


# ----------------------------------------------------------------------
# ① 信封与行数组：不是 pickle、不是 map
# ----------------------------------------------------------------------
def test_payload_is_a_messagepack_envelope_not_pickle() -> None:
    """字节必须是 MessagePack 三元数组信封，绝不是 pickle（首字节 0x80）。"""
    blob = payload_blob([{"id": 1, "name": "a"}], SCHEMA)
    assert blob[:1] != b"\x80", "pickle protocol 标记 0x80 不得再出现"
    assert blob[:2] == b"\x93\xb3", "信封应是 fixarray(3) + fixstr(19) 的 dfc-msgpack-rows-v1"
    envelope = msgpack.unpackb(blob, raw=False)
    assert isinstance(envelope, list) and len(envelope) == 3
    assert envelope[0] == ENCODING_VERSION
    assert envelope[1] == SCHEMA.schema_hash_bytes, "第二格必须是 32 字节原始摘要"
    assert envelope[2] == [[1, "a"]], "行必须按冻结列序编成数组，不是 map"


def test_rows_are_arrays_in_schema_order_not_maps() -> None:
    """输入 dict 的键序无关紧要：线上按 schema 列序，解码还原成同一列序的 dict。"""
    blob = payload_blob([{"name": "a", "id": 7}], SCHEMA)
    raw = msgpack.unpackb(blob, raw=False)
    assert raw[2] == [[7, "a"]]
    decoded = decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert decoded == [{"id": 7, "name": "a"}]
    assert list(decoded[0]) == ["id", "name"], "解码后字段顺序必须是 schema 顺序"


def test_envelope_carries_the_schema_digest_of_jcs_document() -> None:
    """摘要就是 S 的 JCS 摘要：改动 schema 必然改摘要，载荷无法冒充。"""
    assert SCHEMA.schema_hash == hashlib.sha256(SCHEMA.jcs_bytes).hexdigest()
    blob = payload_blob([{"id": 1, "name": None}], SCHEMA)
    assert SCHEMA.schema_hash_bytes in blob


def test_canonical_row_keeps_declared_field_order() -> None:
    """`canonical_row` 只做键字符串化（线上格式改由 schema 决定，见模块 docstring）。"""
    row = canonical_row({"c": 3, "a": 1, "b": 2})
    assert list(row) == ["c", "a", "b"]
    assert canonical_row({1: "x"}) == {"1": "x"}


# ----------------------------------------------------------------------
# ② 值语义：NULL / NaN / bytes / 时间 / decimal
# ----------------------------------------------------------------------
def test_roundtrip_keeps_none_and_nan() -> None:
    rows = [{"id": 1, "name": None, "ratio": float("nan"), "raw": None}]
    decoded = decode_payload(payload_blob(rows, WIDE), ENCODING_VERSION, WIDE)
    row = decoded[0]
    assert row["name"] is None, 'None 必须还是 None，不能变成 "" 或 "None"'
    assert math.isnan(row["ratio"]), "NaN 必须原样保留（不静默 str() 或 0）"
    # amount/day/at 声明 missing=true → 缺省即省略键
    assert set(row) == {"id", "name", "ratio", "raw"}


def test_infinity_roundtrip_when_declared() -> None:
    decoded = decode_payload(
        payload_blob([{"id": 1, "name": "a", "ratio": float("inf"), "raw": b""}], WIDE),
        ENCODING_VERSION,
        WIDE,
    )
    assert decoded[0]["ratio"] == float("inf")


def test_bytes_roundtrip_as_binary_not_json_shape() -> None:
    """binary 列在线上就是 MessagePack bin（不是 §C.4 的 `$binary` JSON 形状）。"""
    blob = payload_blob([{"id": 1, "name": "a", "ratio": None, "raw": b"\x00\x01"}], WIDE)
    assert b"\xc4\x02\x00\x01" in blob
    decoded = decode_payload(blob, ENCODING_VERSION, WIDE)
    assert decoded[0]["raw"] == b"\x00\x01"


def test_legacy_binary_json_shape_is_still_accepted_on_encode() -> None:
    """上游若已按 §C.4 编成 `{"$binary":..}`，编码器认它，线上仍落成 bin。"""
    blob = payload_blob(
        [{"id": 1, "name": "a", "ratio": None, "raw": {"$binary": "AAE=", "bytes": 2}}], WIDE
    )
    assert b"\xc4\x02\x00\x01" in blob
    assert decode_payload(blob, ENCODING_VERSION, WIDE)[0]["raw"] == b"\x00\x01"


def test_decimal_and_temporal_values_follow_their_codecs() -> None:
    """decimal 是唯一固定 scale 文本；时间按声明语义归类，不静默 str()。"""
    rows = [
        {
            "id": 1,
            "name": "a",
            "ratio": None,
            "raw": None,
            "amount": decimal.Decimal("12.3400"),
            "day": dt.date(2024, 2, 29),
            "at": dt.datetime(2024, 2, 29, 1, 2, 3, 450000),
        }
    ]
    decoded = decode_payload(payload_blob(rows, WIDE), ENCODING_VERSION, WIDE)[0]
    assert decoded["amount"] == "12.34", "按 scale=2 补足/去掉多余零，仍是精确十进制文本"
    assert decoded["day"] == "2024-02-29"
    assert decoded["at"] == "2024-02-29T01:02:03.450000", "T 分隔 + 固定 6 位微秒"
    assert all(isinstance(decoded[key], str) for key in ("amount", "day", "at"))


# ----------------------------------------------------------------------
# ③ fit_block：按真实字节判上限
# ----------------------------------------------------------------------
def _rows(count: int, size: int = 200) -> list[dict[str, object]]:
    return [{"v": "x" * size, "i": index} for index in range(count)]


FIT_SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "v",
            "name": "v",
            "nullable": True,
            "missing": False,
            "type": {"kind": "string", "max_length": 4096},
        },
        {
            "field_id": "i",
            "name": "i",
            "nullable": False,
            "missing": False,
            "type": {"kind": "int64"},
        },
    ],
    unique_key=("i",),
)


def test_fit_block_trims_by_row_limit() -> None:
    kept, blob, spilled = fit_block(_rows(10), FIT_SCHEMA, max_rows=4)
    assert len(kept) == 4 and len(spilled) == 6
    assert blob == payload_blob(kept, FIT_SCHEMA)
    assert [row["i"] for row in kept + spilled] == list(range(10)), "行不得丢、不得重排"


def test_fit_block_rolls_back_tail_on_byte_limit() -> None:
    rows = _rows(20)
    full = len(payload_blob(rows, FIT_SCHEMA))
    budget = full // 2
    kept, blob, spilled = fit_block(rows, FIT_SCHEMA, max_rows=1000, max_bytes=budget)
    assert spilled, "超过字节上限必须退回尾部行，而不是照发整块"
    assert 0 < len(kept) < len(rows)
    assert len(blob) == len(payload_blob(kept, FIT_SCHEMA)) <= budget, "本块真实字节必须在上限内"
    assert (len(kept), len(spilled)) == (len(kept), len(rows) - len(kept))
    assert [row["i"] for row in kept + spilled] == list(range(20)), "退回的尾部行不得丢、不得重排"


def test_fit_block_within_limits_keeps_everything() -> None:
    rows = _rows(5)
    kept, blob, spilled = fit_block(rows, FIT_SCHEMA, max_rows=1000, max_bytes=MAX_CHUNK_BYTES)
    assert kept == rows and spilled == [] and blob == payload_blob(rows, FIT_SCHEMA)


def test_fit_block_single_row_over_limit_raises() -> None:
    with pytest.raises(ConnError) as info:
        fit_block([{"v": "x" * 500, "i": 1}], FIT_SCHEMA, max_bytes=32)
    assert info.value.kind == "too_large"
    assert info.value.detail == "single-record-overflow"


def test_fit_block_encodes_each_row_once() -> None:
    """封块不能「估一次 + 再编一次」：最终字节只由这一份行编码拼出来。"""
    rows = _rows(6)
    kept, blob, _ = fit_block(rows, FIT_SCHEMA, max_rows=3)
    assert blob == payload_blob(kept, FIT_SCHEMA), "同一批行的字节必须可复现"


# ----------------------------------------------------------------------
# ④ 旧载荷与缺版本：一律拒绝，没有兼容分支
# ----------------------------------------------------------------------
def test_pickle_payload_is_rejected_under_current_version() -> None:
    """当前版本 + pickle 字节 = 内容损坏，绝不再 `pickle.loads`。"""
    legacy_pickle = pickle.dumps([{"id": 1}], protocol=5)
    with pytest.raises(ConnError) as info:
        decode_payload(legacy_pickle, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"
    assert "合约" in str(info.value)


def test_pickle_version_is_retired() -> None:
    """账本记着 pickle5-v1：按版本明确拒绝（409 路径），不按字节试解。"""
    legacy_pickle = pickle.dumps([{"id": 1}], protocol=5)
    with pytest.raises(ConnError) as info:
        decode_payload(legacy_pickle, LEGACY_PICKLE_ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "encoding"
    assert "退役" in str(info.value) and "拒绝" in str(info.value)


def test_json_payload_is_rejected_under_current_version() -> None:
    legacy_json = json.dumps([{"id": 1, "name": "甲"}], ensure_ascii=False).encode("utf-8")
    with pytest.raises(ConnError) as info:
        decode_payload(legacy_json, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"


def test_legacy_json_version_is_retired() -> None:
    legacy_json = json.dumps([{"id": 1}]).encode("utf-8")
    with pytest.raises(ConnError) as info:
        decode_payload(legacy_json, LEGACY_ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "encoding"
    assert "退役" in str(info.value)


def test_missing_version_is_rejected_not_sniffed() -> None:
    """缺版本不按首字节嗅探（老账本/坏账本按隔离处理）。"""
    blob = payload_blob([{"id": 1, "name": "a"}], SCHEMA)
    for version in ("", "   "):
        with pytest.raises(ConnError) as info:
            decode_payload(blob, version, SCHEMA)
        assert info.value.kind == "encoding"
        assert "缺少编码版本" in str(info.value)


def test_decode_requires_explicit_version_and_schema() -> None:
    """版本与 schema 都是必填契约，不再有「不给就猜」的默认值。"""
    blob = payload_blob([{"id": 1, "name": "a"}], SCHEMA)
    with pytest.raises(TypeError):
        decode_payload(blob, ENCODING_VERSION)  # type: ignore[call-arg]
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, None)
    assert info.value.kind == "encoding"
    assert "缺少冻结行 schema" in str(info.value)


def test_empty_payload_decodes_to_empty_rows() -> None:
    assert decode_payload(b"", ENCODING_VERSION, SCHEMA) == []
    assert decode_payload(None, ENCODING_VERSION, SCHEMA) == []


@pytest.mark.parametrize(
    "version",
    ["pickle6-v1", "utf8-json-v2", "msgpack-v1", "PICKLE5-V1", "dfc-msgpack-rows-v2"],
)
def test_unknown_encoding_version_is_rejected(version: str) -> None:
    blob = payload_blob([{"id": 1, "name": "a"}], SCHEMA)
    with pytest.raises(ConnError) as info:
        decode_payload(blob, version, SCHEMA)
    assert info.value.kind == "encoding", "未知版本必须按编码错误报出来，不能静默解成别的"
    assert "拒绝" in str(info.value)


def test_unknown_version_does_not_fall_back_to_pickle_or_json() -> None:
    """即使字节看起来像合法 pickle / JSON / MessagePack，未知版本也不许解。"""
    legacy_json = json.dumps([{"id": 1}]).encode("utf-8")
    for blob in (
        payload_blob([{"id": 1, "name": "a"}], SCHEMA),
        legacy_json,
        pickle.dumps([{"id": 1}], protocol=5),
    ):
        with pytest.raises(ConnError) as info:
            decode_payload(blob, "pickle5-v0", SCHEMA)
        assert info.value.kind == "encoding"


def test_envelope_version_mismatch_is_an_encoding_error_not_corruption() -> None:
    """账本说 v1、载荷里写 v2：这是编码契约不符（409），不是字节损坏。"""
    blob = _envelope([[1, "a"]], version="dfc-msgpack-rows-v2")
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "encoding"
    assert "不支持的载荷版本" in str(info.value)


# ----------------------------------------------------------------------
# ⑤ 信封与行结构严格校验（手工构造的坏载荷也要挡住）
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    ("blob", "expect"),
    [
        pytest.param(msgpack.packb([{"id": 1}], use_bin_type=True), "三元数组", id="裸行数组"),
        pytest.param(
            msgpack.packb([ENVELOPE_VERSION, SCHEMA.schema_hash_bytes, [[1, "a"]], 1]),
            "三元数组",
            id="四元信封",
        ),
        pytest.param(_envelope({"id": 1}), "行数组", id="rows-不是数组"),
        pytest.param(_envelope([{"id": 1, "name": "a"}]), "禁止 map", id="行是-map"),
        pytest.param(_envelope([[1]]), "单元数", id="单元数不符"),
        pytest.param(_envelope([[1, "a", 2]]), "单元数", id="单元数过多"),
    ],
)
def test_malformed_payload_is_rejected(blob: bytes, expect: str) -> None:
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt", "坏字节应按损坏处理，不能误报成版本不支持"
    assert expect in str(info.value)


def test_well_formed_handcrafted_payload_is_accepted() -> None:
    """对照：同一形状的合法载荷能解，证明上面的拒绝不是因为测试写错。"""
    assert decode_payload(_envelope([[1, "a"]]), ENCODING_VERSION, SCHEMA) == [{"id": 1, "name": "a"}]


def test_extension_other_than_missing_is_rejected() -> None:
    """除了 `c7 00 01`（missing），任何扩展类型都不许出现在载荷里。"""
    prefix = (
        b"\x93"
        + rowschema_str(ENVELOPE_VERSION)
        + b"\xc4\x20"
        + SCHEMA.schema_hash_bytes
    )
    blob = prefix + b"\x91\x92\x01" + b"\xc7\x05\x02abcde"  # name 位置上是 ext(5)
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"
    assert "扩展类型" in str(info.value)


def test_missing_marker_in_a_missing_false_field_is_rejected() -> None:
    """`c7 00 01` 出现在 missing=false 的列上必须拒绝，不能当成 NULL。"""
    prefix = (
        b"\x93"
        + rowschema_str(ENVELOPE_VERSION)
        + b"\xc4\x20"
        + SCHEMA.schema_hash_bytes
    )
    blob = prefix + b"\x91\x92\x01" + b"\xc7\x00\x01"
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"
    assert "missing" in str(info.value)


def test_noncanonical_length_header_is_rejected() -> None:
    """str8 的最短长度是 32：用 str8 写长度 1 的短串不是规范字节。"""
    prefix = (
        b"\x93"
        + rowschema_str(ENVELOPE_VERSION)
        + b"\xc4\x20"
        + SCHEMA.schema_hash_bytes
    )
    blob = prefix + b"\x91\x92\x01\xd9\x01a"
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"
    assert "最短形式" in str(info.value)


def test_trailing_bytes_are_rejected() -> None:
    blob = payload_blob([{"id": 1, "name": "a"}], SCHEMA) + b"\x00"
    with pytest.raises(ConnError) as info:
        decode_payload(blob, ENCODING_VERSION, SCHEMA)
    assert info.value.kind == "corrupt"
    assert "尾部" in str(info.value)


def rowschema_str(text: str) -> bytes:
    """固定短串编码（只用于手工构造测试字节）。"""
    raw = text.encode("utf-8")
    assert len(raw) <= 31
    return bytes((0xA0 | len(raw),)) + raw


# ----------------------------------------------------------------------
# ⑥ 编码侧：超范围值报定位错误，不静默改写
# ----------------------------------------------------------------------
def test_unencodable_integer_is_reported_with_position() -> None:
    """超过 int64 的整数装不进载荷：立即失败并指到行号/字段。"""
    with pytest.raises(ConnError) as info:
        payload_blob([{"v": "x", "i": 1}, {"v": "y", "i": 2**70}], FIT_SCHEMA)
    assert info.value.kind == "encoding"
    assert "第 2 行" in str(info.value) and "i" in str(info.value)


def test_extra_field_is_reported_as_encoding_error() -> None:
    with pytest.raises(ConnError) as info:
        payload_blob([{"id": 1, "name": "a", "nope": 1}], SCHEMA)
    assert info.value.kind == "encoding"
    assert "未声明" in str(info.value) or "多余" in str(info.value)


# ----------------------------------------------------------------------
# ⑦ Chunk.seal：摘要/字节数与**真正发送的字节**一致，且不二次序列化
# ----------------------------------------------------------------------
def test_seal_uses_passed_blob_as_the_sent_bytes() -> None:
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
    blob = payload_blob(rows, SCHEMA)
    chunk = Chunk(kind=CHUNK_KIND_DATA, chunk_id="p-000000", ordinal=0, rows=rows, schema=SCHEMA)
    chunk.seal(blob)
    assert chunk.encoding_version == ENCODING_VERSION
    assert chunk.payload == blob, "封口必须保留那一份字节，供暂存/发送/恢复共用"
    assert chunk.bytes == len(blob) == payload_bytes(rows, SCHEMA)
    assert chunk.payload_sha256 == payload_sha256(rows, SCHEMA) == hashlib.sha256(blob).hexdigest()
    assert chunk.payload_sha256 == payload_digest(blob)
    assert chunk.row_count == 2
    assert decode_payload(chunk.payload, chunk.encoding_version, SCHEMA) == rows


def test_seal_without_blob_encodes_once_and_reuses_it() -> None:
    """没传字节时由 `seal()` 编一次；之后任何重投都复用这份 payload，不再编码。"""
    rows = [{"id": 1, "name": "a"}]
    chunk = Chunk(kind=CHUNK_KIND_DATA, chunk_id="p-000000", ordinal=0, rows=rows, schema=SCHEMA)
    chunk.seal()
    first = chunk.payload
    assert first is not None
    assert chunk.bytes == len(first) == payload_bytes(rows, SCHEMA)
    assert chunk.payload_sha256 == payload_sha256(rows, SCHEMA)
    # 再次封口（重投/重放）不得改字节、不得重新序列化
    chunk.seal()
    assert chunk.payload == first
    assert chunk.bytes == len(first)
    assert chunk.payload_sha256 == hashlib.sha256(first).hexdigest()


def test_seal_refuses_to_guess_without_schema() -> None:
    """没有冻结 schema 就不封块：宁可明确报错，也不按插入序编一份对不上摘要的载荷。"""
    chunk = Chunk(kind=CHUNK_KIND_DATA, chunk_id="p-000000", ordinal=0, rows=[{"id": 1}])
    with pytest.raises(ConnError) as info:
        chunk.seal()
    assert info.value.kind == "encoding"
    assert "缺少冻结行 schema" in str(info.value)


def test_eof_chunk_has_no_payload_and_no_digest() -> None:
    chunk = Chunk(kind="eof", chunk_id="p-000001", ordinal=1, rows=[])
    chunk.seal()
    assert chunk.bytes == 0 and chunk.row_count == 0
    assert chunk.payload is None and chunk.payload_sha256 == ""
