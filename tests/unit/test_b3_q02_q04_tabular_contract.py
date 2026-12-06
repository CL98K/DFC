"""Q02/Q03/Q04 回归：导入导出合同（契约 `docs/design/接口契约.md:1723`、`:1725`、`:1731`）。

- Q02：草稿导入的 XLSX 未过 `inspect_xlsx_security`（公式/错误值/宏/外链全被放过）。
- Q03：`build_xlsx` 没把单元格写成显式文本，字段名 `=1+1` 变公式、`#N/A` 变错误值；
  `schema` 页第一条说明硬编码写到第 3 行，两个字段起覆盖第二个字段名。
- Q04：`decode_cell(None)` 把空单元格读成 NULL（契约：空单元格 = 空串）；
  空表头被静默忽略；行宽不齐时短行补 MISSING、长行丢多余单元格。
"""

from __future__ import annotations

import io

import pytest

from dfc.common.errors import ApiError
from dfc.services.resource import dictionary, tabular


@pytest.fixture()
def scratch(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    """文件解析预算需要可写暂存目录（`DFC_RESOURCE_IMPORT_SCRATCH_DIR`）。"""
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(tmp_path))
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)


STRING = "string"
INT = "int64"


def _field(field_id: str, name: str, *, type_: str | None = None) -> dict:
    return {
        "field_id": field_id,
        "name": name,
        "nullable": True,
        "missing": True,
        "type": type_ or STRING,
    }


def _schema(*fields: dict) -> dict:
    return {"fields": list(fields)}


def _xlsx() -> tuple[object, object]:
    from openpyxl import Workbook, load_workbook

    return Workbook, load_workbook


# ---- Q03：导出必须是显式文本，schema 页说明不能覆盖字段行 ------------------- #
def test_build_xlsx_writes_explicit_text_cells() -> None:
    Workbook, load_workbook = _xlsx()
    payload = tabular.build_xlsx(
        _schema(_field("c1", "=1+1"), _field("c2", "n2")),
        [{"c1": "#N/A", "c2": "=SUM(A1)"}],
        unique_key=("c1",),
        resource_name="r",
    )
    book = load_workbook(io.BytesIO(payload))
    data = book["data"]
    assert data["A1"].data_type == "s", "字段名不能因为以 = 开头被写成公式"
    assert data["A1"].value == "=1+1"
    assert data["A2"].data_type == "s", "合法字符串 #N/A 不能变成错误单元格"
    assert data["A2"].value == "#N/A"
    assert data["B2"].data_type == "s"
    assert data["B2"].value == "~text:=SUM(A1)"  # 契约 :1725 的文本前缀照旧


def test_schema_sheet_notes_do_not_overwrite_field_rows() -> None:
    _, load_workbook = _xlsx()
    fields = [_field("c1", "a"), _field("c2", "b"), _field("c3", "c")]
    payload = tabular.build_xlsx(_schema(*fields), [], unique_key=("c1",))
    book = load_workbook(io.BytesIO(payload))
    sheet = book["schema"]
    assert [sheet.cell(row=index, column=1).value for index in (2, 3, 4)] == ["a", "b", "c"]
    notes = [sheet.cell(row=row, column=1).value for row in range(5, sheet.max_row + 1)]
    notes = [str(item) for item in notes if item]
    assert any(item.startswith("1)") for item in notes), "说明必须从字段行之后开始"
    assert not any(
        str(sheet.cell(row=row, column=1).value or "") in ("a", "b", "c") for row in range(5, 6)
    )
    assert all(sheet.cell(row=row, column=1).data_type == "s" for row in range(1, sheet.max_row + 1))


# ---- Q04：单元格/表头/行宽口径 ---------------------------------------------- #
def test_empty_xlsx_cell_is_empty_string_for_text_column() -> None:
    assert tabular.decode_cell(_field("c1", "a"), None) == ("value", "")


def test_empty_xlsx_cell_is_rejected_for_non_text_column() -> None:
    with pytest.raises(tabular.TabularError) as caught:
        tabular.decode_cell(_field("c1", "a", type_=INT), None)
    assert "空单元格只能用于文本列" in caught.value.message


def test_blank_header_is_rejected() -> None:
    schema = _schema(_field("c1", "a"), _field("c2", "b"))
    with pytest.raises(tabular.TabularError) as caught:
        tabular.column_fields(["a", ""], schema, {"a": "c1", "b": "c2"})
    assert caught.value.kind == "invalid"
    assert "空列名" in caught.value.message
    with pytest.raises(tabular.TabularError):
        tabular.column_fields(["a", "  "], schema, {"a": "c1", "b": "c2"})


@pytest.mark.parametrize("row", ["x,y,z", "x"])
def test_file_rows_rejects_ragged_rows(scratch: None, row: str) -> None:
    schema = _schema(_field("c1", "a"), _field("c2", "b"))
    payload = ("a,b\r\n" + row + "\r\n").encode("utf-8")
    with pytest.raises(ApiError) as caught:
        dictionary._file_rows(
            {"format": "csv", "column_mapping": {"a": "c1", "b": "c2"}},
            schema,
            "csv",
            payload,
        )
    error = caught.value
    assert error.err == "dictionary.validation_failed"
    assert error.data["errors"][0]["rule"] == "row_width_mismatch"


def test_file_rows_keeps_full_width_rows(scratch: None) -> None:
    schema = _schema(_field("c1", "a"), _field("c2", "b"))
    payload = "a,b\r\nx,y\r\n".encode("utf-8")
    rows = dictionary._file_rows(
        {"format": "csv", "column_mapping": {"a": "c1", "b": "c2"}},
        schema,
        "csv",
        payload,
    )
    assert rows == [{"cells": {"c1": "x", "c2": "y"}}]


# ---- Q02：草稿导入的 XLSX 必须过安全体检 ------------------------------------ #
def _formula_xlsx() -> bytes:
    Workbook, _ = _xlsx()
    book = Workbook()
    sheet = book.active
    sheet.title = "data"
    sheet.append(["a", "b"])
    sheet["A2"] = "=1+1"
    sheet["B2"] = "v"
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


def test_file_rows_rejects_formula_xlsx(scratch: None) -> None:
    schema = _schema(_field("c1", "a"), _field("c2", "b"))
    with pytest.raises(ApiError) as caught:
        dictionary._file_rows(
            {"format": "xlsx", "column_mapping": {"a": "c1", "b": "c2"}},
            schema,
            "xlsx",
            _formula_xlsx(),
        )
    error = caught.value
    assert error.err == "dictionary.validation_failed"
    assert "公式" in error.message


def test_inspect_xlsx_security_is_the_same_gate(scratch: None) -> None:
    """同一份字节：from-file 入口已拒（校验基准），草稿入口必须一致。"""
    with pytest.raises(tabular.TabularError) as caught:
        tabular.inspect_xlsx_security(_formula_xlsx())
    assert "公式" in caught.value.message
