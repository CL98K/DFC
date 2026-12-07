"""结构树节点属性「字段样例」（`spec.fields[].sample`）的校验收敛。

字段样例是纯说明属性：`io_tree`（输入/输出结构）与 `_field_decls_problems`
（`input.fields` / `output.fields` / `vtable.columns`）都只接受文本并限长，
空串等同「没写」，且不得进入共享投影（`public_structure`）。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services.model import io_tree
from dfc.services.model.model import _field_decls_problems

VERSION = io_tree.IO_TREE_VERSION


def _table(fields: list[dict]) -> dict:
    return {"version": VERSION, "kind": "table", "fields": fields}


def test_sample_is_kept_and_trimmed():
    checked = io_tree.check_structure(_table([{"name": "id", "type": "int", "sample": "  1001  "}]))
    assert checked["fields"][0]["sample"] == "1001"


def test_blank_sample_is_omitted():
    checked = io_tree.check_structure(_table([{"name": "id", "type": "int", "sample": "   "}]))
    assert "sample" not in checked["fields"][0]


def test_non_text_sample_is_rejected():
    with pytest.raises(ApiError) as caught:
        io_tree.check_structure(_table([{"name": "id", "type": "int", "sample": 1001}]))
    assert caught.value.err == "common.bad_param"


def test_overlong_sample_is_rejected():
    with pytest.raises(ApiError) as caught:
        io_tree.check_structure(_table([{"name": "id", "type": "string", "sample": "x" * 201}]))
    assert caught.value.err == "common.bad_param"


def test_public_structure_never_exposes_sample():
    public = io_tree.public_structure(_table([{"name": "id", "type": "int", "sample": "1001"}]))
    assert public == {"version": VERSION, "kind": "table", "fields": [{"name": "id", "type": "int"}]}


def test_field_decls_accept_text_sample():
    problems = _field_decls_problems(
        "虚拟表",
        [{"name": "id", "business_name": "主键", "type": "int", "sample": "1001"}],
    )
    assert problems == []


def test_field_decls_reject_non_text_sample():
    problems = _field_decls_problems(
        "虚拟表",
        [{"name": "id", "business_name": "主键", "type": "int", "sample": 1001}],
    )
    assert any("字段样例必须是文本" in item for item in problems)
