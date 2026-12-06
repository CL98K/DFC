"""O04 回归：Router 的 `map` 覆盖值必须符合目标列声明类型（C.2.2 不做隐式转换）。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O04）：`router` 分支的
`map` 表达式求值结果直接写进新行（`dfc/runtime/operators/builtin.py:672-673`），既不校验
声明类型也不校验非空约束；把字符串写进 `decimal(12,2)` 列会一路带到下游 sink 才炸，
或者被写库驱动悄悄转换。同文件其它算子（如 `aggregate`，`builtin.py:401-405`）在写入
计算值前都会 `check_value` 并抛 `OperatorError("type_error")`，router 应保持一致。

本文件覆盖两半：
1. 错类型（`check_value`）；
2. `nullable=False` 的列被覆盖成 null，以及覆盖表达式取到 UNDEFINED（引用了块内缺失字段）。
   依据设计 `数织云DFC架构设计.md:5485`（「nullable 也须显式赋 null」，即非 nullable 列
   不能赋 null）与 `:5401`（「缺列仍为结构错误或 KeyError，不伪装 null」）：UNDEFINED
   写进行里会让下游按「缺列」处理，等于把结构错误伪装成 null，必须当场拒绝。

`decode_row(unknown="keep")` 是否应改成拒绝未知字段涉及平台契约（元数据列
`_key`/`_partition`/`_offset` 依赖 keep），留作设计裁决，不在本用例断言。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators import OperatorError, build_operator
from dfc.runtime.operators.types import Field, Schema, parse_type

INPUT = Schema(
    [
        Field("id", parse_type("int")),
        Field("name", parse_type("string")),
        Field("amount", parse_type("decimal(12,2)")),
        Field("tags", parse_type("string"), nullable=True),
    ]
)


def _router(branches: list[dict]) -> tuple:
    op = build_operator({"op": "router", "field": "id", "branches": branches})
    return op, op.compile(INPUT)


def test_router_rejects_override_with_wrong_type() -> None:
    """`map` 往 decimal 列写字符串必须当场报 type_error，而不是漏到 sink。"""
    op, _ = _router([{"else": True, "label": "all", "map": {"amount": "'not-a-number'"}}])

    with pytest.raises(OperatorError) as excinfo:
        op.run([{"id": 1, "name": "n", "amount": "1.00", "tags": None}], INPUT)

    assert excinfo.value.kind == "type_error", excinfo.value.kind
    assert "amount" in str(excinfo.value), str(excinfo.value)


def test_router_rejects_int_column_written_with_text() -> None:
    """往 int 列写文本同样拒绝（bool/int 也不许混用，与 check_value 同口径）。"""
    op, _ = _router([{"else": True, "label": "all", "map": {"id": "'x'"}}])

    with pytest.raises(OperatorError) as excinfo:
        op.run([{"id": 1, "name": "n", "amount": "1.00", "tags": None}], INPUT)

    assert excinfo.value.kind == "type_error", excinfo.value.kind


def test_router_rejects_null_into_not_null_column() -> None:
    """`nullable=False` 的列被覆盖成 null：当场拒绝，不让 None 流进 NOT NULL 列。"""
    not_null = Schema(
        [
            Field("id", parse_type("int")),
            Field("name", parse_type("string"), nullable=False),
        ]
    )
    op = build_operator({"op": "router", "field": "id", "branches": [
        {"else": True, "label": "all", "map": {"name": "null"}}
    ]})
    op.compile(not_null)

    with pytest.raises(OperatorError) as excinfo:
        op.run([{"id": 1, "name": "n"}], not_null)

    assert excinfo.value.kind == "type_error", excinfo.value.kind
    assert "name" in str(excinfo.value) and "nullable" in str(excinfo.value), str(excinfo.value)


def test_router_accepts_null_into_nullable_column() -> None:
    """显式声明 nullable 的列显式赋 null 合法（不能把上一条的校验做成「一律禁 null」）。"""
    op, _ = _router([{"else": True, "label": "all", "map": {"tags": "null"}}])

    rows = op.run([{"id": 1, "name": "n", "amount": "1.00", "tags": "x"}], INPUT)

    assert rows[0]["tags"] is None


def test_router_rejects_undefined_override_value() -> None:
    """覆盖表达式取到 UNDEFINED（已声明列在本块行里缺列）：不许把哨兵写进行里伪装成缺列。"""
    op, _ = _router([{"else": True, "label": "all", "map": {"tags": "$.tags"}}])

    with pytest.raises(OperatorError) as excinfo:
        op.run([{"id": 1, "name": "n", "amount": "1.00"}], INPUT)

    assert excinfo.value.kind == "reference_error", excinfo.value.kind
    assert "tags" in str(excinfo.value), str(excinfo.value)


def test_router_accepts_override_with_matching_type() -> None:
    """类型对得上时照常覆盖（不许因为新增校验把正常分支打死）。"""
    op, _ = _router([{"else": True, "label": "all", "map": {"name": "'renamed'"}}])

    rows = op.run([{"id": 1, "name": "n", "amount": "1.00", "tags": None}], INPUT)

    assert rows[0]["name"] == "renamed"
    assert op.branch_hits == {"all": 1}
