"""XLSX 首版文本单元格口径单测（契约 §9.10.2，task-142）。

契约要求：文件没有可信目标 schema 时，`POST /resources/from-file` 只按原始文本保留，
且**首版 XLSX 数据单元格必须是显式文本**；原生数值/日期等让客户转成规范文本后重试，
不能猜已经丢掉的精度。这里把 `dictionary._text_cell` 的口径钉住：

- `str` 原样保留（前导零、大整数、布尔样文本、公式样文本、空白）；
- 原生 `int` / `float` / `bool` / `datetime` / `date` / `time` / `timedelta` 一律
  `cell_type_unsupported`，不做 `str()` 兜底；
- `None`（XLSX 空单元格）仍是空串，不隐式转 NULL；`~null` / `~missing` 语义不变；
- 单元格错误只带坐标与类型名，**不回显原值**（客户数据可能敏感）；
- 有显式 schema 的 draft/import 路径不受影响。

跑法：`python -m pytest tests/unit/test_dictionary_text_cells.py -q`
"""

from __future__ import annotations

import datetime as dt

import pytest

from dfc.services.resource import dictionary, tabular


def _schema(*names: str) -> dict:
    return dictionary._schema_for(list(names))


# --------------------------------------------------------------------------- #
# 文本单元格：原样保留
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "text",
    [
        "00123",  # 前导零
        "9007199254740993",  # 超出 JSON 安全整数
        "3.14159265358979323846",  # 比 float 更长的小数文本
        "true",  # 布尔样文本仍是文本（不是布尔）
        "2024-01-31",  # 日期样文本
        "=SUM(A1:A2)",  # 公式样文本
        "  空白两侧保留  ",
        "中文",
    ],
)
def test_text_cell_keeps_text_verbatim(text: str) -> None:
    assert dictionary._text_cell(text, row_index=2, field_id="c1") == ("value", text)


def test_text_cell_empty_cell_is_empty_string_not_null() -> None:
    # XLSX 空单元格 = None：契约要求「空单元格 = 空串」，不隐式转 NULL。
    assert dictionary._text_cell(None, row_index=2, field_id="c1") == ("value", "")
    assert dictionary._text_cell("", row_index=2, field_id="c1") == ("value", "")


def test_text_cell_keeps_null_and_missing_markers() -> None:
    assert dictionary._text_cell("~null", row_index=2, field_id="c1") == ("null", None)
    assert dictionary._text_cell("~missing", row_index=2, field_id="c1") == ("missing", None)
    # `~text:` 前缀剥一次，其余保留原样（客户真想存 `~null` 时用）。
    assert dictionary._text_cell("~text:~null", row_index=2, field_id="c1") == ("value", "~null")


# --------------------------------------------------------------------------- #
# 原生值：一律拒绝（不 str() 兜底）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "raw",
    [
        0,
        42,
        -7,
        2**63 - 1,
        9007199254740993,  # > 2**53
        1.5,
        0.0,
        True,
        False,
        dt.datetime(2024, 1, 31, 12, 0, 0),
        dt.date(2024, 1, 31),
        dt.time(12, 30),
        dt.timedelta(days=1),
    ],
)
def test_text_cell_rejects_native_values(raw: object) -> None:
    with pytest.raises(dictionary._CellNotText):
        dictionary._text_cell(raw, row_index=3, field_id="c2")


def test_rejection_message_has_location_and_type_but_no_value() -> None:
    secret = 1145141919810
    with pytest.raises(dictionary._CellNotText) as excinfo:
        dictionary._text_cell(secret, row_index=7, field_id="c3")
    message = str(excinfo.value)
    assert "7" in message and "c3" in message  # 坐标
    assert "int" in message  # 只给类型名
    assert "1145141919810" not in message  # 不回显原值
    assert "repr(" not in message and "<" not in message


def test_bool_is_not_accepted_as_text() -> None:
    # 布尔不再被当成 "true"/"false" 文本（首版只认显式文本）。
    with pytest.raises(dictionary._CellNotText):
        dictionary._text_cell(True, row_index=2, field_id="c1")


# --------------------------------------------------------------------------- #
# from-file 装配：schema 全文本 + 单元格错误聚合
# --------------------------------------------------------------------------- #
def test_schema_for_is_text_only() -> None:
    # 表头去空白在 `_header_names` 里做（`parse_xlsx` 返回的已经是 strip 后的表头），
    # `_schema_for` 只负责按表头原样生成 field_id。
    schema = _schema("编号", "数量")
    fields = schema["fields"]
    assert [item["field_id"] for item in fields] == ["c1", "c2"]
    assert [item["name"] for item in fields] == ["编号", "数量"]
    assert {item["type"] for item in fields} == {"string"}
    assert {item["nullable"] for item in fields} == {False}
    assert {item["default"]["present"] for item in fields} == {False}


def test_decode_cells_collects_type_errors_with_coordinates() -> None:
    schema = _schema("编号", "数量")
    matrix = [
        ["A001", "123"],  # 全文本：通过
        ["A002", 456],  # 原生整数：拒绝（旧行为会转成 "456"）
        ["A003", "789"],
    ]
    rows, states, errors = dictionary._decode_cells(matrix, schema)
    assert errors == [
        {"rule": "cell_type_unsupported", "row_index": 3, "field_id": "c2"}
    ]
    # 失败单元格不落 cells，但该行其余文本单元格保留；行数不缺（缺值由行校验报）。
    assert rows[0]["cells"] == {"c1": "A001", "c2": "123"}
    assert rows[1]["cells"] == {"c1": "A002"}
    assert rows[2]["cells"] == {"c1": "A003", "c2": "789"}
    assert states["c1"] == [("value", "A001"), ("value", "A002"), ("value", "A003")]
    assert states["c2"] == [("value", "123"), ("value", "789")]


def test_decode_cells_error_carries_no_cell_value() -> None:
    schema = _schema("金额")
    _, _, errors = dictionary._decode_cells([[3.25]], schema)
    assert errors == [{"rule": "cell_type_unsupported", "row_index": 2, "field_id": "c1"}]
    assert "3.25" not in repr(errors)


def test_decode_cells_keeps_empty_cell_as_empty_string() -> None:
    schema = _schema("备注")
    rows, states, errors = dictionary._decode_cells([[None]], schema)
    assert errors == []
    assert rows == [{"cells": {"c1": ""}}]
    assert states["c1"] == [("value", "")]


# --------------------------------------------------------------------------- #
# 显式 schema 路径不受影响（draft/import 按目标类型接收无损原生值）
# --------------------------------------------------------------------------- #
def test_explicit_schema_still_accepts_lossless_native_values() -> None:
    assert tabular.decode_cell({"type": "int64", "nullable": False}, 42) == ("value", "42")
    assert tabular.decode_cell({"type": "bool", "nullable": False}, True) == ("value", True)
    # 小数仍拒绝（精度不可无损），与首版口径一致。
    with pytest.raises(tabular.TabularError):
        tabular.decode_cell({"type": "int64", "nullable": False}, 1.5)


# --------------------------------------------------------------------------- #
# 真 XLSX 往返：openpyxl 的原生数值单元格同样被拒
# --------------------------------------------------------------------------- #
def _xlsx(payload_rows: list[list[object]]) -> bytes:
    openpyxl = pytest.importorskip("openpyxl")
    import io

    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "data"
    sheet.append(["编号", "数量"])
    for row in payload_rows:
        sheet.append(row)
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


def test_xlsx_native_number_cell_is_rejected() -> None:
    headers, matrix = tabular.parse_xlsx(_xlsx([["A001", 42]]), limit_bytes=10 * 1024 * 1024)
    assert headers == ["编号", "数量"]
    rows, _, errors = dictionary._decode_cells(matrix, dictionary._schema_for(headers))
    assert errors == [{"rule": "cell_type_unsupported", "row_index": 2, "field_id": "c2"}]
    assert rows[0]["cells"] == {"c1": "A001"}


def test_xlsx_text_cells_roundtrip_verbatim() -> None:
    headers, matrix = tabular.parse_xlsx(
        _xlsx([["00123", "9007199254740993"], ["2024-01-31", "3.50"]]),
        limit_bytes=10 * 1024 * 1024,
    )
    rows, _, errors = dictionary._decode_cells(matrix, dictionary._schema_for(headers))
    assert errors == []
    assert rows[0]["cells"] == {"c1": "00123", "c2": "9007199254740993"}
    assert rows[1]["cells"] == {"c1": "2024-01-31", "c2": "3.50"}


def test_xlsx_formula_cell_is_not_text() -> None:
    """现状记录：Excel 里的真公式单元格不是文本。

    `parse_xlsx` 用 `data_only=True` 读缓存值；没有缓存值时是 `None`（= 空单元格），
    有缓存值时是原生数值/布尔（= 被 `_text_cell` 拒绝）。契约要求「字面公式样文本」
    按文本保留，那需要客户在 Excel 里以文本录入（前置单引号），不是本层猜测语义。
    这里只钉住「公式单元格不会悄悄变成文本」这一点。
    """
    headers, matrix = tabular.parse_xlsx(
        _xlsx([["A001", "=1+1"]]), limit_bytes=10 * 1024 * 1024
    )
    assert matrix[0][1] is None  # 无缓存值 → 空单元格
    rows, _, errors = dictionary._decode_cells(matrix, dictionary._schema_for(headers))
    assert errors == []
    assert rows[0]["cells"] == {"c1": "A001", "c2": ""}
