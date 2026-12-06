"""连接器类型矩阵：闭集声明 × 6 个 Connector（台账 §3.3 第 52 条）。

分层口径（三层，不许合并）：

1. **声明层** `dfc.common.fieldtype`：7 个标量 + `list`/`object` 两个结构，没有 `json`、
   没有 `any`、也没有 `binary`；
2. **冻结层** `dfc.common.rowschema`：`int64/float64/decimal/string/bool/binary/date/
   datetime/list/object` 的封闭类型联合，`_union_type` 是声明→冻结的唯一映射点；
3. **适配层** `dfc.runtime.connectors.type_map`：驱动原生值 → 冻结值，做不到就失败关闭。

本文件按三层核对：矩阵的每一格都走 `adapt_value` → `rowschema` 编码 → 解码回读，
断言语义不丢（decimal 精确串、datetime 瞬时归 UTC、NULL 保留），拒绝项断言**失败
关闭**（`ConnError.kind == "encoding"`，不静默转成别的类型），推断项断言产出的声明
一定落在闭集内（旧实现的 `str` / `null` / 裸 `object` 会让画布 `parse_type` 直接报错）。

真实链路覆盖：`FileConnector`（临时 JSONL）、`MongoConnector`（替身集合，含 BSON
`ObjectId`/`Decimal128`/naive datetime 与游标原始 `_id`）、`KafkaConnector._column_of`
（全部抽样值推断）、psycopg2/pymysql 的典型值形态（`sql.py` 的接线点是
`sql.py:388`/`sql.py:475` 的 `fit_block`，本文件只验证适配层已就绪）。
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import uuid
from typing import Any

import pytest

from dfc.common import fieldtype, rowschema
from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors import type_map
from dfc.runtime.connectors.base import ConnError, ReadSpec, decode_payload, payload_blob
from dfc.runtime.connectors.file import FileConnector
from dfc.runtime.connectors.kafka import _column_of
from dfc.runtime.connectors.mongodb import MongoConnector
from dfc.runtime.connectors.redis import RedisConnector

UTC = dt.timezone.utc
CST = dt.timezone(dt.timedelta(hours=8))


# --------------------------------------------------------------------------- #
# 驱动原生值的替身（不引入 bson / pymongo / psycopg2 依赖）
# --------------------------------------------------------------------------- #
class ObjectId:
    """替身：`bson.ObjectId`（`type(v).__name__ == "ObjectId"`，可比较、可 str）。"""

    def __init__(self, text: str) -> None:
        self.text = text

    def __str__(self) -> str:
        return self.text

    def __repr__(self) -> str:  # pragma: no cover - 调试用
        return f"ObjectId({self.text!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ObjectId) and other.text == self.text

    def __hash__(self) -> int:
        return hash(self.text)

    def __lt__(self, other: "ObjectId") -> bool:
        return self.text < other.text

    def __gt__(self, other: "ObjectId") -> bool:
        return self.text > other.text


class Decimal128:
    """替身：`bson.Decimal128`（只有 `to_decimal()`，没有 `__float__`）。"""

    def __init__(self, text: str) -> None:
        self._value = decimal.Decimal(text)

    def to_decimal(self) -> decimal.Decimal:
        return self._value

    def __str__(self) -> str:  # pragma: no cover - 调试用
        return str(self._value)


def schema_of(columns: list[tuple[str, str]], *, semantics: str = "wall") -> RowSchema:
    """按声明文本建冻结 schema（走 `from_platform_schema`，与运行期同一条映射）。"""
    return RowSchema.from_platform_schema(
        {
            "fields": [
                {"name": name, "type": text, "nullable": True} for name, text in columns
            ]
        },
        datetime_semantics=semantics,
    )


# --------------------------------------------------------------------------- #
# 矩阵 A：声明 × 源值 → 冻结值 → 解码回读（语义不丢）
# --------------------------------------------------------------------------- #
#: (声明, datetime 口径, 驱动原生值, 解码后期望, 是否按 UTC 补齐 naive 时刻)
TYPE_CASES: list[tuple[str, str, Any, Any, bool]] = [
    ("int", "wall", 42, 42, False),
    ("float", "wall", 2.5, 2.5, False),
    # 2^53 以内的整数升浮点不丢精度（超过就必须声明 decimal/string，见拒绝项）
    ("float", "wall", 7, 7.0, False),
    # decimal：psycopg2 的 numeric → Decimal；字符串进、精确串出，一位都不许少
    ("decimal(18,2)", "wall", decimal.Decimal("12.30"), "12.30", False),
    ("decimal(18,2)", "wall", decimal.Decimal("0.05"), "0.05", False),
    ("decimal(18,2)", "wall", "1234.5", "1234.50", False),
    ("decimal(18,2)", "wall", 7, "7.00", False),
    # bson.Decimal128：只能走 to_decimal()，不能过 float
    ("decimal(18,2)", "wall", Decimal128("1234.5"), "1234.50", False),
    ("string(64)", "wall", "文本", "文本", False),
    ("string(64)", "wall", uuid.UUID("507f1f77-bcf8-6cd7-9943-901100000001"),
     "507f1f77-bcf8-6cd7-9943-901100000001", False),
    ("string(64)", "wall", ObjectId("507f1f77bcf86cd799439011"),
     "507f1f77bcf86cd799439011", False),
    ("string(64)", "wall", decimal.Decimal("1.50"), "1.50", False),
    ("bool", "wall", True, True, False),
    ("bool", "wall", False, False, False),
    ("date", "wall", dt.date(2026, 1, 2), "2026-01-02", False),
    # datetime：带时区的时刻一律归一到 UTC 的 Z 形态（dfc-temporal-v1，固定 6 位微秒）
    ("datetime", "instant", dt.datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
     "2026-01-02T03:04:05.123456Z", False),
    ("datetime", "instant", dt.datetime(2026, 1, 2, 11, 4, 5, 123456, tzinfo=CST),
     "2026-01-02T03:04:05.123456Z", False),
    # BSON 规定 naive datetime 就是 UTC：只有显式 assume_utc 才补，不默认猜
    ("datetime", "instant", dt.datetime(2026, 1, 2, 3, 4, 5, 123456),
     "2026-01-02T03:04:05.123456Z", True),
    # 墙钟时间：不换算、不带偏移
    ("datetime", "wall", dt.datetime(2026, 1, 2, 3, 4, 5, 123456),
     "2026-01-02T03:04:05.123456", False),
    # 文件/消息源的时间本来就是 ISO 文本，交给 rowschema 解析并归一
    ("datetime", "instant", "2026-01-02T11:04:05.123456+08:00",
     "2026-01-02T03:04:05.123456Z", False),
    ("list<string>", "wall", ["a", None, "c"], ["a", None, "c"], False),
    ("object<a:int,b:string>", "wall", {"a": 1, "b": "x"}, {"a": 1, "b": "x"}, False),
]


@pytest.mark.parametrize("declaration,semantics,value,expected,assume_utc", TYPE_CASES)
def test_matrix_roundtrip(
    declaration: str, semantics: str, value: Any, expected: Any, assume_utc: bool
) -> None:
    """每一格：适配 → 编码 → 解码，值必须原义回来（不是「看起来像」）。"""
    schema = schema_of([("v", declaration)], semantics=semantics)
    kind = schema.field("v")["type"]["kind"]

    adapted = type_map.adapt_value(value, kind, where="v", assume_utc=assume_utc)
    rows = schema.decode(schema.payload([{"v": adapted}]))

    assert rows == [{"v": expected}]
    if isinstance(expected, float) and not isinstance(expected, bool):
        assert isinstance(rows[0]["v"], float)
    if isinstance(expected, int) and not isinstance(expected, bool):
        assert isinstance(rows[0]["v"], int)


#: 平台闭集 9 个业务分支 + 冻结层独有的 binary（声明层没有 binary，这里直接给 kind）
ALL_KINDS = [
    ("int", "int64"),
    ("float", "float64"),
    ("decimal(18,2)", "decimal"),
    ("string(8)", "string"),
    ("bool", "bool"),
    ("date", "date"),
    ("datetime", "datetime"),
    ("list<int>", "list"),
    ("object<a:int>", "object"),
]


@pytest.mark.parametrize("declaration,kind", ALL_KINDS)
def test_null_is_preserved(declaration: str, kind: str) -> None:
    """NULL 就是 NULL：不许被适配成 0/""/默认时刻，也不许被丢掉。"""
    semantics = "instant" if kind == "datetime" else "wall"
    schema = schema_of([("v", declaration)], semantics=semantics)
    assert schema.field("v")["type"]["kind"] == kind
    assert type_map.adapt_value(None, kind, where="v") is None
    assert schema.decode(schema.payload([{"v": None}])) == [{"v": None}]


# --------------------------------------------------------------------------- #
# 矩阵 B：失败关闭（不隐式转换、不静默降级）
# --------------------------------------------------------------------------- #
#: (声明, datetime 口径, 坏值, 期望错误片段, 按 UTC 补齐)
REJECT_CASES: list[tuple[str, str, Any, str, bool]] = [
    # 台账点名的两条：decimal 不许隐式变 float，float 也不许当中转站
    ("float", "wall", decimal.Decimal("1.5"), "拒绝把 decimal 隐式转成浮点", False),
    ("float", "wall", Decimal128("1.5"), "拒绝把 decimal 隐式转成浮点", False),
    ("decimal(18,2)", "wall", 1.5, "拒绝用浮点中转 decimal", False),
    ("decimal(18,2)", "wall", decimal.Decimal("1.005"), "rowschema.decimal_scale", False),
    ("decimal(4,2)", "wall", decimal.Decimal("12345"), "rowschema.decimal_precision", False),
    # 整数列不截断、不取整；布尔不是整数
    ("int", "wall", "42", "不是整数", False),
    ("int", "wall", 1.5, "不是整数", False),
    ("int", "wall", True, "布尔值不是整数", False),
    # 文本列不偷偷把数值/二进制转成串
    ("string(8)", "wall", b"xx", "不是文本", False),
    ("string(8)", "wall", 5, "不是文本", False),
    ("string(2)", "wall", "abc", "rowschema.value_range", False),
    ("bool", "wall", 1, "不是布尔值", False),
    # 时刻不能当日期；日期文本交给 rowschema 校验
    ("date", "wall", dt.datetime(2026, 1, 2, 3, 4, 5), "带时刻的值不能当日期", False),
    ("date", "wall", "2026/01/02", "rowschema.temporal_invalid", False),
    # instant 必须有偏移；wall 不许带偏移（口径不混同）
    ("datetime", "instant", dt.datetime(2026, 1, 2, 3, 4, 5), "rowschema.temporal_invalid", False),
    ("datetime", "wall", dt.datetime(2026, 1, 2, tzinfo=UTC), "rowschema.temporal_invalid", False),
    # 集合无序，不能当列表；标量不能顶替结构
    ("list<int>", "wall", {1, 2}, "没有确定的顺序", False),
    ("list<int>", "wall", "abc", "不是序列", False),
    ("list<int>", "wall", {"a": 1}, "不是序列", False),
    ("object<a:int>", "wall", [1], "不是映射", False),
    # 未声明的成员不许混进来（裸 json 的对应面）
    ("object<a:int>", "wall", {"a": 1, "c": 2}, "rowschema.extra_field", False),
]


@pytest.mark.parametrize("declaration,semantics,value,fragment,assume_utc", REJECT_CASES)
def test_fail_closed(
    declaration: str, semantics: str, value: Any, fragment: str, assume_utc: bool
) -> None:
    """做不到无损就报 `ConnError(kind="encoding")`：既不转换，也不落库。"""
    schema = schema_of([("v", declaration)], semantics=semantics)
    kind = schema.field("v")["type"]["kind"]

    with pytest.raises(ConnError) as info:
        adapted = type_map.adapt_value(value, kind, where="v", assume_utc=assume_utc)
        payload_blob([{"v": adapted}], schema)

    assert info.value.kind == "encoding"
    assert fragment in info.value.message


# --------------------------------------------------------------------------- #
# 矩阵 C：抽样推断的声明必须落在闭集内（不能是 str/null/裸 object）
# --------------------------------------------------------------------------- #
#: (标签, 抽样值, 期望声明, 说明片段)
INFERENCE_CASES: list[tuple[str, list[Any], str, str | None]] = [
    ("FILE 整数列", [1, 2, None], "int", None),
    ("FILE 浮点列", [1.5, 2.5], "float", None),
    ("FILE 文本列", ["a", "b"], "string", "补 string(长度)"),
    ("FILE 全 NULL 列", [None, None], "string", "全是 NULL"),
    ("FILE 数字与文本混存", [1, "a"], "string", "混有多种值类型"),
    ("KAFKA 只有后面的行有值", [None, 5, 6], "int", None),
    ("KAFKA 整数与浮点", [1, 2.5], "float", "2^53"),
    ("KAFKA 整数超过 2^53", [2**60, 1.5], "string", "2^53"),
    ("KAFKA 结构值", [{"a": 1}, {"a": 2}], "object<a:int>", None),
    ("KAFKA 结构成员混合", [{"a": 1, "b": "x"}, {"a": 2, "b": None}], "object<a:int,b:string>", None),
    ("KAFKA 列表值", [[1, 2], [3]], "list<int>", None),
    ("KAFKA 空列表", [[], []], "string", "空列表"),
    ("MONGO Decimal128 与整数", [decimal.Decimal("1.25"), 2], "decimal(3,2)", None),
    ("MONGO ObjectId", [ObjectId("507f1f77bcf86cd799439011")], "string", None),
    ("MONGO 二进制值", [b"\x00\x01"], "string", "没有 binary"),
    ("MONGO 嵌套结构只推一层", [{"a": [1]}, {"a": [2]}], "string", "成员 a"),
    ("REDIS 哈希字段", ["x", "y"], "string", None),
    ("REDIS 列表值", [["a", None]], "list<string>", None),
    ("SQL 全 NULL 列", [None], "string", "全是 NULL"),
]


@pytest.mark.parametrize("label,values,expected,note_fragment", INFERENCE_CASES)
def test_inference_declaration_is_closed(
    label: str, values: list[Any], expected: str, note_fragment: str | None
) -> None:
    text, note = type_map.infer_declaration(values, where="col")

    assert text == expected, label
    assert type_map.declaration_problem(text) is None, label
    fieldtype.parse_type(text)  # 画布/模型层直接吃这段文本，必须不抛
    if note_fragment is not None:
        assert note and note_fragment in note, label


def test_inference_never_emits_legacy_tokens() -> None:
    """旧实现产出的 `str` / `null` / 裸 `object` 全都不在闭集里，画布会直接报错。"""
    legacy = {"str", "string  ", "null", "object", "list", "any", "json", ""}
    for label, values, _expected, _note in INFERENCE_CASES:
        text, _ = type_map.infer_declaration(values, where="col")
        assert text not in legacy, f"{label} 推断出闭集外 token {text!r}"


# --------------------------------------------------------------------------- #
# 矩阵 D：真实链路（替身驱动，不连真库）
# --------------------------------------------------------------------------- #
def _write_jsonl(tmp_path: Any, rows: list[dict[str, Any]]) -> str:
    path = tmp_path / "input.jsonl"
    path.write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n", encoding="utf-8"
    )
    return str(path)


def test_file_connector_infers_and_reads_decimal_exactly(tmp_path: Any) -> None:
    """FILE：元数据推断落在闭集内，读路径把文本 decimal 精确串送进块。"""
    path = _write_jsonl(
        tmp_path,
        [
            {"id": 1, "amount": "12.30", "ts": "2026-01-02T03:04:05.123456+08:00", "note": None},
            {"id": 2, "amount": "0.05", "ts": "2026-01-02T03:04:06.000001+08:00", "note": "x"},
        ],
    )
    connector = FileConnector()
    connector.connect({"storage_ref": path}, "")

    meta = connector.describe_table("", "")
    types = {column.name: column.type for column in meta.columns}
    assert types == {"id": "int", "amount": "string", "ts": "string", "note": "string"}
    for text in types.values():
        assert type_map.declaration_problem(text) is None

    schema = schema_of(
        [
            ("id", "int"),
            ("amount", "decimal(18,2)"),
            ("ts", "datetime"),
            ("note", "string(8)"),
        ],
        semantics="instant",
    )
    chunks = [
        chunk
        for chunk in connector.read_chunks(ReadSpec(partition_id="p", row_schema=schema))
        if not chunk.is_eof
    ]
    assert len(chunks) == 1
    rows = decode_payload(chunks[0].payload, chunks[0].encoding_version, schema)
    assert rows == [
        {
            "id": 1,
            "amount": "12.30",
            "ts": "2026-01-01T19:04:05.123456Z",
            "note": None,
        },
        {
            "id": 2,
            "amount": "0.05",
            "ts": "2026-01-01T19:04:06.000001Z",
            "note": "x",
        },
    ]


class _FakeCursor:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self._documents = list(documents)
        self._limit: int | None = None

    def sort(self, *args: Any, **kwargs: Any) -> "_FakeCursor":
        return self

    def limit(self, count: int) -> "_FakeCursor":
        self._limit = int(count)
        return self

    def __iter__(self) -> Any:
        docs = self._documents
        return iter(docs[: self._limit] if self._limit else docs)


class _FakeCollection:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self.documents = list(documents)
        self.queries: list[dict[str, Any]] = []

    def find(self, query: dict[str, Any]) -> _FakeCursor:
        self.queries.append(dict(query))
        docs = self.documents
        if "_id" in query:
            bound = query["_id"]["$gt"]
            docs = [doc for doc in docs if doc["_id"] > bound]
        return _FakeCursor(docs)


class _FakeDatabase:
    def __init__(self, collections: dict[str, _FakeCollection]) -> None:
        self.collections = collections

    def __getitem__(self, name: str) -> _FakeCollection:
        return self.collections[name]


class _FakeClient:
    def __init__(self, databases: dict[str, _FakeDatabase]) -> None:
        self.databases = databases

    def __getitem__(self, name: str) -> _FakeDatabase:
        return self.databases[name]


def _mongo_documents() -> list[dict[str, Any]]:
    return [
        {
            "_id": ObjectId("507f1f77bcf86cd799439011"),
            "amount": Decimal128("12.30"),
            "ts": dt.datetime(2026, 1, 2, 3, 4, 5, 123456),  # BSON 里 naive 就是 UTC
            "name": "a",
        },
        {
            "_id": ObjectId("507f1f77bcf86cd799439012"),
            "amount": Decimal128("0.05"),
            "ts": dt.datetime(2026, 1, 2, 3, 4, 6, 1),
            "name": "b",
        },
    ]


def test_mongo_read_adapts_bson_values_and_keeps_raw_cursor() -> None:
    """MONGO：ObjectId/Decimal128/naive 时刻按冻结类型适配，游标仍用原始 `_id`。"""
    collection = _FakeCollection(_mongo_documents())
    connector = MongoConnector()
    connector._client = _FakeClient({"db": _FakeDatabase({"events": collection})})
    connector.database = "db"

    schema = schema_of(
        [
            ("_id", "string(32)"),
            ("amount", "decimal(18,2)"),
            ("ts", "datetime"),
            ("name", "string(8)"),
        ],
        semantics="instant",
    )
    chunks = [
        chunk
        for chunk in connector.read_chunks(
            ReadSpec(table="events", partition_id="p", row_schema=schema, block_rows=1)
        )
        if not chunk.is_eof
    ]
    assert len(chunks) == 2

    first = decode_payload(chunks[0].payload, chunks[0].encoding_version, schema)
    assert first == [
        {
            "_id": "507f1f77bcf86cd799439011",
            "amount": "12.30",
            "ts": "2026-01-02T03:04:05.123456Z",
            "name": "a",
        }
    ]
    # 关键：续读条件必须是**原始** ObjectId；换成 str 会因 BSON 类型序 string < ObjectId
    # 而把整个集合再读一遍（分页重复）。
    assert isinstance(collection.queries[-1]["_id"]["$gt"], ObjectId)


def test_kafka_column_inference_uses_all_samples() -> None:
    """KAFKA：推断看全部抽样值（旧实现只看首个非空值，会把混合列判成 int）。"""
    records = [
        {"id": None, "amount": decimal.Decimal("1.5"), "tags": ["a"]},
        {"id": 7, "amount": 2, "tags": []},
    ]
    columns = {
        column.name: column
        for column in (
            _column_of(name, records, index)
            for index, name in enumerate(["id", "amount", "tags"])
        )
    }

    assert columns["id"].type == "int"
    assert columns["id"].nullable is True
    assert columns["amount"].type == "decimal(2,1)"
    assert columns["tags"].type == "list<string>"
    for column in columns.values():
        assert type_map.declaration_problem(column.type) is None


class _FakeRedis:
    """替身：只实现 `read_chunks` 用到的 `scan`/`get`（值为原始 bytes）。"""

    def __init__(self, values: dict[str, bytes]) -> None:
        self.values = values
        self._scanned = False

    def scan(self, cursor: int = 0, match: str | None = None, count: int | None = None) -> Any:
        if not self._scanned:
            self._scanned = True
            return 0, [key.encode("utf-8") for key in self.values]
        return 0, []

    def get(self, key: str) -> bytes:
        return self.values[key]


def test_redis_read_keeps_declared_text_kinds() -> None:
    """REDIS：按冻结类型解值——`SET k 12.30` 不许被 JSON 解析成 float 再被拒。"""
    connector = RedisConnector()
    connector._client = _FakeRedis({"k1": b"12.30", "k2": b"0.05"})
    schema = schema_of([("_key", "string(8)"), ("value", "decimal(18,2)")])

    chunks = [
        chunk
        for chunk in connector.read_chunks(ReadSpec(partition_id="p", row_schema=schema))
        if not chunk.is_eof
    ]
    assert len(chunks) == 1
    assert decode_payload(chunks[0].payload, chunks[0].encoding_version, schema) == [
        {"_key": "k1", "value": "12.30"},
        {"_key": "k2", "value": "0.05"},
    ]


def test_sql_shaped_values_adapt_without_implicit_float() -> None:
    """SQL：psycopg2/pymysql 的典型形态（Decimal/UUID/aware datetime）适配层就绪。

    接线点是 `dfc/runtime/connectors/sql.py:388`、`dfc/runtime/connectors/sql.py:475`
    的 `fit_block`（本任务不改 sql.py，只证明适配层已能接住这些值）。
    """
    schema = schema_of(
        [("amount", "decimal(18,2)"), ("uid", "string(36)"), ("ts", "datetime")],
        semantics="instant",
    )
    row = {
        "amount": decimal.Decimal("12.30"),
        "uid": uuid.UUID("507f1f77-bcf8-6cd7-9943-901100000001"),
        "ts": dt.datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
    }
    adapted = type_map.row_adaptor(schema)(row)
    assert schema.decode(schema.payload([adapted])) == [
        {
            "amount": "12.30",
            "uid": "507f1f77-bcf8-6cd7-9943-901100000001",
            "ts": "2026-01-02T03:04:05.123456Z",
        }
    ]

    # PG 的 interval 没有平台类型：必须失败关闭，不能猜成数值或文本
    with pytest.raises(ConnError) as info:
        type_map.row_adaptor(schema)(
            {"amount": decimal.Decimal("1"), "uid": "x", "ts": dt.timedelta(days=1)}
        )
    assert info.value.kind == "encoding"
    assert "不是时刻" in info.value.message


def test_row_adaptor_requires_frozen_schema() -> None:
    """没有冻结 schema 就没法按类型适配：明确报错，不按猜测走。"""
    with pytest.raises(ConnError) as info:
        type_map.row_adaptor(None)
    assert info.value.kind == "encoding"
    assert "row_schema" in info.value.message


def test_binary_kind_has_no_declaration() -> None:
    """binary 在冻结层存在、声明层不存在：说明「源库有二进制列」必须显式处理。

    连接器拿不到 `binary` 这个 kind（它只能从已声明的字段拿到 kind，而声明层没有
    binary），所以适配层不为它开一条 `_frozen_kind` 通路，而是让 `_union_type` 之外
    的路径直接失败关闭。
    """
    assert "binary" in rowschema.TYPE_KINDS
    assert "binary" not in fieldtype.SCALAR_BASES
    with pytest.raises(fieldtype.TypeSpecError):
        fieldtype.parse_type("binary")
    with pytest.raises(ConnError) as info:
        type_map.adapt_value(memoryview(b"ab"), "binary", where="v")
    assert info.value.kind == "encoding"
    assert "未知的冻结类型" in info.value.message


# --------------------------------------------------------------------------- #
# SQL 读路径：`_sql_adaptor` 的合同边界（C-CONNECTOR-TYPE-BOUNDARY）
# --------------------------------------------------------------------------- #
def _sql_schema(**types):
    from dfc.common.rowschema import RowSchema

    fields = [{"name": name, "type": kind} for name, kind in types.items()]
    return RowSchema.from_platform_schema({"fields": fields})


def test_sql_adaptor_rejects_pg_json_as_dict_with_text_hint():
    from dfc.runtime.connectors.sql import _sql_adaptor

    adapt = _sql_adaptor(_sql_schema(payload="string"), ())
    with pytest.raises(ConnError) as caught:
        adapt({"payload": {"a": 1}})
    assert caught.value.kind == "encoding"
    assert "::text" in str(caught.value)


def test_sql_adaptor_rejects_uuid_and_interval_values():
    import datetime as dt
    import uuid

    from dfc.runtime.connectors.sql import _sql_adaptor

    adapt = _sql_adaptor(_sql_schema(id="string", wait="string"), ())
    with pytest.raises(ConnError) as caught:
        adapt({"id": uuid.uuid4(), "wait": ""})
    assert caught.value.kind == "encoding"
    assert "uuid" in str(caught.value)
    with pytest.raises(ConnError) as caught:
        adapt({"id": "", "wait": dt.timedelta(seconds=5)})
    assert caught.value.kind == "encoding"


def test_sql_adaptor_assume_utc_only_for_timestamp_columns():
    import datetime as dt

    from dfc.runtime.connectors.sql import MySQLConnector, _sql_adaptor

    adapt = _sql_adaptor(_sql_schema(ts="datetime", wall="datetime"), ("ts",))
    wall = dt.datetime(2026, 1, 2, 3, 4, 5, 123456)
    row = adapt({"ts": wall, "wall": wall})
    assert row["ts"].utcoffset() == dt.timedelta(0)
    assert row["wall"].utcoffset() is None

    conn = MySQLConnector.__new__(MySQLConnector)
    description = [
        ("id", 3, None, None, None, None, None),
        ("ts", 7, None, None, None, None, None),
    ]
    assert conn._instant_fields(description) == frozenset({"ts"})
