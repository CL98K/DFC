"""块内算子单测（附录 C）。每个算子至少两例：正常路径 + 拒绝/边界。

这些用例刻意覆盖**拒绝路径**：C.5 拒绝清单里的写法如果不报错，运行期就会把
「跨块语义」悄悄降级成「块内语义」，比直接失败更难发现。
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from dfc.runtime.operators import (
    FROZEN_FORMAT,
    KNOWN_OPS,
    Field,
    FrozenError,
    OperatorError,
    Schema,
    build_chain,
    build_operator,
    compile_chain,
    load_package,
    package_from_json,
    parse_type,
)
from dfc.runtime.operators.expr import ExprError, Expression
from dfc.runtime.operators.types import TypeSpecError, cast_value, compatible

INPUT = Schema(
    [
        Field("id", parse_type("int")),
        Field("name", parse_type("string")),
        Field("amount", parse_type("decimal(12,2)")),
        Field("tags", parse_type("string"), nullable=True),
    ]
)


def compile_one(spec, schema=INPUT):
    op = build_operator(spec)
    out = op.compile(schema)
    return op, out


# ---- 类型系统（C.4） ----------------------------------------------------
def test_platform_type_parsing_and_alias():
    assert str(parse_type("decimal(12,2)")) == "decimal(12,2)"
    assert str(parse_type("string(10)")) == "string(10)"
    # 别名归一：DCG 里写 varchar 也要落到平台 7 类型
    assert parse_type("varchar").name == "string"
    assert parse_type("numeric").name == "decimal"
    with pytest.raises(TypeSpecError):
        parse_type("blob")
    with pytest.raises(TypeSpecError):
        parse_type("decimal(2,5)")  # scale > precision


def test_compatibility_matrix_is_closed():
    assert compatible(parse_type("int"), parse_type("decimal"))
    assert not compatible(parse_type("decimal"), parse_type("int"))
    assert not compatible(parse_type("float"), parse_type("decimal"))
    assert not compatible(parse_type("datetime"), parse_type("string"))
    with pytest.raises(TypeSpecError):
        cast_value("abc", parse_type("string"), parse_type("int"), field="n")
    # decimal 聚合被 C.2.7 排除
    assert not parse_type("decimal").aggregatable
    assert parse_type("int").aggregatable


# ---- direct（C.2.1） ----------------------------------------------------
def test_direct_renames_and_keeps_type():
    op, out = compile_one({"op": "direct", "from": "id", "to": "uid"})
    assert "uid" in out and out.get("uid").type.name == "int"
    assert op.run([{"id": 7}], INPUT) == [{"id": 7, "uid": 7}]


def test_direct_rejects_unknown_source_and_duplicate_target():
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "direct", "from": "nope", "to": "uid"})
    assert exc.value.kind == "reference_error"
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "direct", "from": "id", "to": "name"})  # to 与已有字段重名
    assert exc.value.kind == "spec_invalid"
    with pytest.raises(OperatorError):
        compile_one({"op": "direct", "from": "id"})  # 缺 to


# ---- const（C.2.2） -----------------------------------------------------
def test_const_requires_explicit_value_and_type_match():
    op, out = compile_one({"op": "const", "to": "src", "value": "x", "type": "string"})
    assert op.run([{"id": 1}], INPUT) == [{"id": 1, "src": "x"}]
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "const", "to": "src", "value": 1, "type": "string"})
    assert exc.value.kind == "type_error"
    with pytest.raises(OperatorError):
        compile_one({"op": "const", "to": "src", "type": "string"})  # 没有 value 键


def test_const_null_marks_nullable():
    _, out = compile_one({"op": "const", "to": "src", "value": None, "type": "string"})
    assert out.get("src").nullable is True


# ---- expr（C.2.3） ------------------------------------------------------
def test_expr_arithmetic_and_reference_error():
    op, _ = compile_one({"op": "expr", "to": "double_id", "expr": "$.id * 2", "type": "int"})
    assert op.run([{"id": 3}], INPUT) == [{"id": 3, "double_id": 6}]
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "expr", "to": "x", "expr": "$.nope + 1", "type": "int"})
    assert exc.value.kind == "reference_error"


def test_expr_rejects_regex_loops_and_bare_field():
    with pytest.raises(ExprError):
        Expression("$.id =~ 'a'")  # 不存在运算符
    with pytest.raises(ExprError) as exc:
        Expression("r'^ab'")  # 正则字面量（C.5）
    assert exc.value.kind in ("rejected", "bad_expr")
    with pytest.raises(ExprError):
        Expression("for x in $.tags")  # 循环（C.5）
    with pytest.raises(ExprError):
        Expression("id + 1")  # 裸字段名必须写 $.id


def test_expr_optional_default_applies():
    # C.2.3 的 optional 是「字段声明了但本行没有值」，不是「允许引用不存在的列」；
    # 引用未声明列必须 KeyError 让 step 失败（C.2.5）。
    op, _ = compile_one({"op": "expr", "to": "x", "expr": "$.tags", "type": "string", "optional": True, "default": "dflt"})
    assert op.run([{"id": 1}], INPUT)[0]["x"] == "dflt"  # 行内缺键 → 落 default
    assert op.run([{"id": 1, "tags": None}], INPUT)[0]["x"] == "dflt"  # 显式 null 同样落 default
    assert op.run([{"id": 1, "tags": "v"}], INPUT)[0]["x"] == "v"
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "expr", "to": "y", "expr": "$.missing_ok", "type": "string", "optional": True})
    assert exc.value.kind == "reference_error"
    op2, _ = compile_one({"op": "expr", "to": "z", "expr": "$.tags", "type": "string"})
    with pytest.raises(OperatorError):
        op2.run([{"id": 1}], INPUT)  # 未声明 optional 又缺值 → 运行期失败，不静默填 None


# ---- filter（C.2.5） ----------------------------------------------------
def test_filter_drops_false_and_keeps_true():
    op, out = compile_one({"op": "filter", "expr": "$.id > 1"})
    assert out.names == INPUT.names  # filter 不改结构
    kept = op.run([{"id": 1}, {"id": 2}, {"id": 3}], INPUT)
    assert [row["id"] for row in kept] == [2, 3]


def test_filter_zero_rows_is_not_error_and_undefined_is_false():
    op, _ = compile_one({"op": "filter", "expr": "$.tags == 'x'"})
    assert op.run([{"id": 1, "tags": None}], INPUT) == []  # undefined/None 视为假
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "filter", "expr": "$.unknown > 1"})
    assert exc.value.kind == "reference_error"


# ---- select / rename / cast ---------------------------------------------
def test_select_projects_in_order():
    op, out = compile_one({"op": "select", "fields": ["name", "id"]})
    assert out.names == ("name", "id")
    assert op.run([{"id": 1, "name": "a", "amount": Decimal("1.00"), "tags": None}], INPUT) == [{"name": "a", "id": 1}]


def test_rename_and_duplicate_target_rejected():
    op, out = compile_one({"op": "rename", "map": {"id": "uid"}})
    assert out.names == ("uid", "name", "amount", "tags")
    assert op.run([{"id": 2, "name": "a"}], INPUT)[0]["uid"] == 2
    with pytest.raises(OperatorError):
        compile_one({"op": "rename", "map": {"id": "name"}})  # 撞已有字段


def test_cast_type_change_and_incompatible_rejected():
    op, out = compile_one({"op": "cast", "field": "id", "type": "string"})
    assert out.get("id").type.name == "string"
    assert op.run([{"id": 5}], INPUT)[0]["id"] == "5"
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "cast", "field": "amount", "type": "int"})  # decimal→int 不在矩阵内
    assert exc.value.kind == "type_error"
    op2, _ = compile_one({"op": "cast", "field": "id", "type": "float"})
    with pytest.raises(OperatorError):
        op2.run([{"id": "not-a-number"}], INPUT)


# ---- expand（C.2.6） ----------------------------------------------------
def test_expand_one_to_many_and_empty_array_drops_row():
    schema = Schema([Field("id", parse_type("int")), Field("tags", parse_type("string"), nullable=True)])
    op, _ = compile_one({"op": "expand", "field": "tags", "element_type": "string"}, schema)
    rows = op.run([{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": []}], schema)
    assert [(row["id"], row["tags"]) for row in rows] == [(1, "a"), (1, "b")]
    with pytest.raises(OperatorError) as exc:
        op.run([{"id": 3, "tags": "not-list"}], schema)
    assert exc.value.kind == "type_error"


def test_expand_rejects_unknown_field():
    with pytest.raises(OperatorError):
        compile_one({"op": "expand", "field": "nope"})


# ---- aggregate（C.2.7） -------------------------------------------------
def test_aggregate_sum_and_count_over_block():
    op, out = compile_one({"op": "aggregate", "to": "total", "func": "sum", "field": "id", "type": "int"})
    assert out.names == ("total",)  # many_to_one：不许夹带非聚合字段
    assert op.run([{"id": 1}, {"id": 2}, {"id": 3}], INPUT) == [{"total": 6}]
    count_op, _ = compile_one({"op": "aggregate", "to": "n", "func": "count", "type": "int"})
    assert count_op.run([{"id": 1}, {"id": 2}], INPUT) == [{"n": 2}]


def test_aggregate_rejects_decimal_and_unknown_func():
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "aggregate", "to": "t", "func": "sum", "field": "amount", "type": "float"})
    assert exc.value.kind == "type_error"  # C.2.7：decimal 不能聚合
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "aggregate", "to": "t", "func": "median", "field": "id", "type": "int"})
    assert exc.value.kind == "rejected"  # C.5：自定义聚合函数
    # 0 行：count=0，其余 null
    empty, _ = compile_one({"op": "aggregate", "to": "mx", "func": "max", "field": "id", "type": "int"})
    assert empty.run([], INPUT) == [{"mx": None}]


# ---- lookup（C.2.4） ----------------------------------------------------
def test_lookup_hit_miss_and_one_multi_hit():
    op, out = compile_one(
        {"op": "lookup", "to": "cname", "base": "dim", "table": "customer", "key": "id", "column": "name", "type": "string"}
    )
    assert "cname" in out
    table = {1: [{"name": "alice"}], 2: [{"name": "bob"}, {"name": "bobby"}]}
    rows = op.run([{"id": 1}, {"id": 9}], INPUT, lookup=lambda base, tbl, key: table.get(key, []))
    assert rows[0]["cname"] == "alice"
    assert rows[1]["cname"] is None  # 未命中 → None（C.2.4.3）
    with pytest.raises(OperatorError) as exc:
        op.run([{"id": 2}], INPUT, lookup=lambda base, tbl, key: table.get(key, []))
    assert exc.value.kind == "runtime_error"  # one 多命中


def test_lookup_strategy_all_returns_rows_and_rejects_bad_spec():
    op, _ = compile_one({"op": "lookup", "to": "dims", "base": "dim", "table": "customer", "key": "id", "strategy": "all", "type": "list"})
    rows = op.run([{"id": 1}], INPUT, lookup=lambda base, tbl, key: [{"name": "alice"}])
    assert rows[0]["dims"] == [{"name": "alice"}]
    with pytest.raises(OperatorError):
        compile_one({"op": "lookup", "to": "d", "base": "b", "table": "t", "key": "id", "strategy": "all", "column": "name", "type": "list"})
    with pytest.raises(OperatorError):
        compile_one({"op": "lookup", "to": "d", "base": "b", "table": "t", "key": "nope", "column": "name", "type": "string"})


# ---- router（C.3 + 行数契约） -------------------------------------------
def test_router_branch_hits_and_row_contract():
    op, out = compile_one(
        {
            "op": "router",
            "field": "id",
            "branches": [
                {"cond": "$.id > 2", "to": "big", "rows": 1},
                {"else": True, "to": "small"},
            ],
        }
    )
    assert out.names == INPUT.names  # router 不改结构
    rows = op.run([{"id": 1}, {"id": 5}], INPUT)
    assert len(rows) == 2  # router 不丢行
    assert op.branch_hits == {"big": 1, "small": 1}


def test_router_rows_contract_mismatch_is_rejected():
    op, _ = compile_one(
        {
            "op": "router",
            "field": "id",
            "branches": [{"cond": "$.id > 2", "to": "big", "rows": 2}, {"else": True, "to": "small"}],
        }
    )
    with pytest.raises(OperatorError) as exc:
        op.run([{"id": 5}], INPUT)
    assert exc.value.kind == "rows_mismatch"


def test_router_self_checks():
    base = {"op": "router", "field": "id"}
    with pytest.raises(OperatorError):
        compile_one({**base, "branches": [{"cond": "$.id > 1", "to": "a"}]})  # 缺 else
    with pytest.raises(OperatorError):
        compile_one({**base, "branches": [{"else": True, "to": "a"}, {"cond": "$.id > 1", "to": "b"}]})  # else 不在最后
    with pytest.raises(OperatorError):
        compile_one(
            {**base, "branches": [{"cond": "$.id > 1", "to": "a"}, {"cond": "$.id > 1", "to": "b"}, {"else": True, "to": "c"}]}
        )  # when 完全相同
    with pytest.raises(OperatorError):
        compile_one({**base, "branches": [{"cond": "$.id > 1", "map": {"nope": "$.id"}}, {"else": True, "to": "c"}]})
    with pytest.raises(OperatorError):
        compile_one({"op": "router", "field": "nope", "branches": [{"else": True, "to": "c"}]})  # 判据字段未声明


def test_router_documented_when_label_map_shape():
    op, _ = compile_one(
        {
            "op": "router",
            "field": "name",
            "branches": [
                {"when": "$.name == 'vip'", "label": "vip", "map": {"tags": "'GOLD'"}},
                {"else": True, "label": "normal"},
            ],
        }
    )
    rows = op.run([{"id": 1, "name": "vip"}, {"id": 2, "name": "x"}], INPUT)
    assert rows[0]["tags"] == "GOLD"
    # router 不改结构、也不替未命中分支补键（C.3）；未命中行保持原样。
    assert rows[1].get("tags") is None
    assert op.branch_hits == {"vip": 1, "normal": 1}


# ---- union / cleanse ----------------------------------------------------
def test_union_requires_identical_structure():
    op, out = compile_one({"op": "union"})
    assert out.names == INPUT.names
    other = Schema([Field("id", parse_type("string")), Field("name", parse_type("string")), Field("amount", parse_type("decimal(12,2)")), Field("tags", parse_type("string"), nullable=True)])
    with pytest.raises(OperatorError) as exc:
        op.compile(INPUT, branches=[other])
    assert exc.value.kind == "type_error"


def test_clean_trim_enum_range_and_required_fail():
    op, _ = compile_one({"op": "clean", "field": "name", "actions": [{"action": "trim"}, {"action": "required"}]})
    assert op.run([{"id": 1, "name": "  x  "}], INPUT)[0]["name"] == "x"
    with pytest.raises(OperatorError):
        op.run([{"id": 2, "name": "   "}], INPUT)  # required 默认 fail_step
    enum_op, _ = compile_one(
        {"op": "clean", "field": "name", "actions": [{"action": "enum", "values": ["a", "b"], "on_fail": "nullify"}]}
    )
    assert enum_op.run([{"id": 1, "name": "zz"}], INPUT)[0]["name"] is None
    with pytest.raises(OperatorError):
        compile_one({"op": "clean", "field": "name", "actions": [{"action": "regex"}]})  # C.5 不做 regex


def test_legacy_cleanse_spelling_is_rejected():
    """12-04 合同删除兼容别名：`cleanse` 按未知算子拒绝，不再映射到 `clean`。

    服务层与运行期只认规范名 `clean`；旧冻结产物里的 `cleanse` 必须在编译期失败，
    而不是静默当成同一个算子跑。
    """
    spec = {"field": "name", "actions": [{"action": "trim"}, {"action": "required"}]}
    with pytest.raises(OperatorError) as exc:
        compile_one({"op": "cleanse", **spec})
    assert exc.value.kind == "spec_invalid"
    assert "未知算子" in exc.value.message
    assert "clean" in KNOWN_OPS
    assert "cleanse" not in KNOWN_OPS


def test_user_operator_has_explicit_runtime_error_code():
    """u.* 用户算子在运行期没有内联执行路径：要给明确错误码，而不是混成「未知算子」。"""
    with pytest.raises(OperatorError) as exc:
        build_operator({"op": "u.admin.op_map"})
    assert exc.value.kind == "unsupported_op"
    assert "u.admin.op_map" in exc.value.message


# ---- C.5 拒绝清单 -------------------------------------------------------
@pytest.mark.parametrize(
    "spec",
    [
        {"op": "sort", "field": "id"},  # 全局排序
        {"op": "distinct", "fields": ["id"]},  # 跨块去重
        {"op": "join", "right": "x"},  # 两条 stream 按块 join
        {"op": "filter", "expr": "$.id > 1", "retry": 3},  # 算子级重试
        {"op": "filter", "expr": "$.id > 1", "group_by": "$.name"},  # 跨块聚合
    ],
)
def test_c5_rejection_list_raises(spec):
    with pytest.raises(OperatorError) as exc:
        build_operator(spec)
    assert exc.value.kind in ("rejected", "spec_invalid")


# ---- 链级组合规则（C.1.1） ----------------------------------------------
def test_chain_composition_rules():
    chain = compile_chain(
        [
            {"op": "direct", "from": "id", "to": "uid"},
            {"op": "filter", "expr": "$.uid > 0"},
        ],
        INPUT,
    )
    assert chain.shape == "filter"
    assert chain.run([{"id": 0}, {"id": 2}], schema=INPUT) == [{"id": 2, "uid": 2}]

    with pytest.raises(OperatorError):
        compile_chain(
            [{"op": "filter", "expr": "$.id > 0"}, {"op": "filter", "expr": "$.id < 9"}], INPUT
        )
    with pytest.raises(OperatorError):
        compile_chain(
            [{"op": "filter", "expr": "$.id > 0"}, {"op": "aggregate", "to": "n", "func": "count", "type": "int"}], INPUT
        )


def test_chain_run_before_compile_fails():
    from dfc.runtime.operators.chain import OperatorChain

    chain = OperatorChain(operators=[], input_schema=INPUT)
    with pytest.raises(OperatorError):
        chain.run([], schema=INPUT)


# ---- 冻结产物桥接 -------------------------------------------------------
def _package_json() -> dict:
    return {
        "format": FROZEN_FORMAT,
        "model_id": "mdl_1",
        "target_version": "v3",
        "fingerprints": {"fp_source": "a" * 64, "fp_package": "b" * 64, "fp_env": "c" * 64},
        "steps": {
            "step.load": {
                "node_id": "node.load",
                "node_type": "source",
                "operators": [{"op": "direct", "from": "id", "to": "uid"}],
                "input_schema": INPUT.to_json(),
                "output_schema": Schema([*INPUT.fields, Field("uid", parse_type("int"), source="id")]).to_json(),
            }
        },
    }


def test_bridge_builds_chain_from_frozen_package():
    package = load_package(json.dumps(_package_json()))
    chain = build_chain(package, "step.load")
    assert chain.output_schema.names == ("id", "name", "amount", "tags", "uid")


def test_bridge_rejects_missing_fingerprint_and_broken_format():
    data = _package_json()
    data["fingerprints"].pop("fp_env")
    with pytest.raises(FrozenError) as exc:
        package_from_json(data)
    assert exc.value.kind == "artifact_broken"

    data2 = _package_json()
    data2["format"] = "dfc.dcg.frozen.v0"
    with pytest.raises(FrozenError):
        package_from_json(data2)

    with pytest.raises(FrozenError) as exc:
        load_package("no_such_file.json")
    assert exc.value.kind == "artifact_missing"


def test_bridge_detects_schema_drift():
    data = _package_json()
    # 故意把冻结输出说成 string，模拟「平台升级了类型语义」
    data["steps"]["step.load"]["output_schema"][-1]["type"] = "string"
    package = package_from_json(data)
    with pytest.raises(FrozenError) as exc:
        build_chain(package, "step.load")
    assert exc.value.kind == "artifact_mismatch"
    with pytest.raises(FrozenError):
        package.step("step.nope")