"""虚拟表主键/索引新 wire → dcg 2.5.0 ``Table`` 索引的单元测试。

覆盖 ``dfc-vtable-index-v1`` 的关键语义：

* 单列/复合键、主键隐含 hash/strict/one、声明字段投影；
* hash 严格/宽松、NULL 跳过、``one`` 重复失败、``first`` 的 order_by 约束、
  ``all`` 一键多行；
* range 半开区间、hi=NULL 无上界、``one`` 全域不重叠、``all`` 允许重叠；
* 二维结果 → ``dcg.Table``、全模型全局槽位与 ``dcg.prepare`` 装配；
* 旧 ``columns/type/column`` 形状被明确拒绝。
"""

from __future__ import annotations

import math

import dcg
import pytest

from dfc.build import vtable_index

SCHEMA = vtable_index.SCHEMA_VERSION


def wire(primary, indexes=()):
    return {
        "pk_index": {
            "schema_version": SCHEMA,
            "primary_key": primary,
            "indexes": list(indexes),
        }
    }


def index_decl(ident, columns, *, kind="hash", mode="strict", strategy="all", **extra):
    item = {
        "id": ident,
        "kind": kind,
        "columns": list(columns),
        "mode": mode,
        "strategy": strategy,
    }
    item.update(extra)
    return item


def base_fields():
    return [
        {"name": "order_id", "type": "string", "nullable": False},
        {"name": "shop_id", "type": "int", "nullable": False},
        {"name": "sku", "type": "string", "nullable": True},
        {"name": "seq", "type": "int", "nullable": False},
        {"name": "amount", "type": "float", "nullable": False},
        {"name": "amount_hi", "type": "float", "nullable": True},
    ]


# ---------------------------------------------------------------------------
# wire 解析
# ---------------------------------------------------------------------------


def test_primary_key_single_column():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    assert len(specs) == 1
    assert specs[0]["id"] == "$primary"
    assert specs[0]["role"] == "primary"
    assert specs[0]["kind"] == "hash"
    assert specs[0]["key"] == "order_id"
    assert specs[0]["mode"] == "strict"
    assert specs[0]["strategy"] == "one"
    assert specs[0]["columns"] == ["order_id"]


def test_indexes_keep_declaration_order_and_composite_keys():
    spec = wire(
        {"columns": ["shop_id", "seq"]},
        [
            index_decl("by_order", ["order_id"], mode="strict", strategy="one"),
            index_decl("by_sku", ["sku"], mode="loose", strategy="all"),
            index_decl(
                "by_amount",
                ["amount"],
                kind="range",
                mode="strict",
                strategy="all",
                hi="amount_hi",
            ),
        ],
    )
    specs = vtable_index.index_specs(spec, base_fields())
    assert [item["id"] for item in specs] == [
        "$primary",
        "by_order",
        "by_sku",
        "by_amount",
    ]
    assert specs[0]["key"] == ("shop_id", "seq")
    assert specs[1]["key"] == "order_id"
    assert specs[2]["mode"] == "loose"
    assert specs[3]["kind"] == "range"
    assert specs[3]["hi"] == "amount_hi"


def test_legacy_column_shape_is_rejected():
    problems = vtable_index.index_problems(
        {"pk_index": {"column": "sku"}}, base_fields()
    )
    assert problems and "旧版主键形状" in problems[0]
    with pytest.raises(vtable_index.VTableIndexError):
        vtable_index.index_specs({"pk_index": {"column": "sku"}}, base_fields())


@pytest.mark.parametrize(
    "spec, word",
    [
        (
            {
                "pk_index": {
                    "primary_key": {"columns": ["order_id"]},
                    "indexes": [],
                }
            },
            "缺少 schema_version",
        ),
        (
            wire({"columns": ["nope"]}),
            "不在虚拟表字段里",
        ),
        (
            wire({"columns": []}),
            "至少要有一个列",
        ),
        (
            wire({"columns": ["sku", "sku"]}),
            "重复",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "1bad", ["shop_id"], mode="strict", strategy="all"
                    )
                ],
            ),
            "必须以字母开头",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "bad_hi",
                        ["shop_id"],
                        mode="strict",
                        strategy="all",
                        hi="amount_hi",
                    )
                ],
            ),
            "不允许 hi",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "bad_range",
                        ["amount"],
                        kind="range",
                        mode="strict",
                        strategy="first",
                        hi="amount_hi",
                    )
                ],
            ),
            "只能是 one 或 all",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "by_first",
                        ["shop_id"],
                        mode="strict",
                        strategy="first",
                    )
                ],
            ),
            "必须提供 order_by",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "bad_extra", ["shop_id"], mode="strict", strategy="all",
                        surprise=1,
                    )
                ],
            ),
            "未知配置项",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "same_hi",
                        ["amount"],
                        kind="range",
                        mode="strict",
                        strategy="all",
                        hi="amount",
                    )
                ],
            ),
            "不能与下界列相同",
        ),
        (
            wire({"columns": ["order_id"], "mode": "loose"}, []),
            "未知配置项",
        ),
        (
            wire(
                {"columns": ["order_id"]},
                [
                    index_decl(
                        "bad_mode",
                        ["amount"],
                        kind="range",
                        mode="loose",
                        strategy="all",
                        hi="amount_hi",
                    )
                ],
            ),
            "mode 固定为 strict",
        ),
    ],
)
def test_invalid_declarations_report(spec, word):
    problems = vtable_index.index_problems(spec, base_fields())
    assert problems and any(word in item for item in problems)


def test_index_problems_collects_multiple_issues():
    spec = wire(
        {"columns": ["nope"]},
        [index_decl("1bad", ["shop_id"], mode="strict", strategy="all")],
    )
    problems = vtable_index.index_problems(spec, base_fields())
    assert len(problems) >= 2
    assert any("不在虚拟表字段里" in item for item in problems)
    assert any("必须以字母开头" in item for item in problems)


def test_no_pk_index_is_empty():
    assert vtable_index.index_specs({}, base_fields()) == []
    assert vtable_index.index_problems({}, base_fields()) == []


def test_projection_flags_must_match_declarations():
    fields = [
        {"name": "order_id", "type": "string", "nullable": False, "key": True},
        {"name": "shop_id", "type": "int", "nullable": False, "index": True},
        {"name": "sku", "type": "string", "nullable": True, "index": False},
    ]
    spec = wire(
        {"columns": ["order_id"]},
        [index_decl("by_shop", ["shop_id"], mode="strict", strategy="all")],
    )
    assert vtable_index.index_problems(spec, fields) == []

    fields[2]["index"] = True
    problems = vtable_index.index_problems(spec, fields)
    assert any("关联索引标记应为 false" in item for item in problems)


def test_projection_rejects_key_flag_without_pk_index():
    fields = [
        {"name": "order_id", "type": "string", "nullable": False, "key": True},
    ]
    problems = vtable_index.index_problems({}, fields)
    assert any("业务主键标记应为 false" in item for item in problems)


def test_duplicate_equivalent_index_specs_rejected():
    spec = wire(
        {"columns": ["order_id"]},
        [
            index_decl("first_one", ["shop_id"], mode="strict", strategy="one"),
            index_decl("second_one", ["shop_id"], mode="strict", strategy="one"),
        ],
    )
    problems = vtable_index.index_problems(spec, base_fields())
    assert any("规格完全等价" in item for item in problems)

    # 同样列、不同 mode/strategy 是不同索引，允许共存。
    spec_ok = wire(
        {"columns": ["order_id"]},
        [
            index_decl("strict_all", ["shop_id"], mode="strict", strategy="all"),
            index_decl("loose_all", ["shop_id"], mode="loose", strategy="all"),
        ],
    )
    assert len(vtable_index.index_specs(spec_ok, base_fields())) == 3


# ---------------------------------------------------------------------------
# hash 装配
# ---------------------------------------------------------------------------


def test_build_table_indexes_are_findable():
    specs = vtable_index.index_specs(
        wire(
            {"columns": ["order_id"]},
            [
                index_decl(
                    "by_shop_sku", ["shop_id", "sku"], mode="strict", strategy="all"
                )
            ],
        ),
        base_fields(),
    )
    rows = [
        {"order_id": "a1", "shop_id": 1, "sku": "s1"},
        {"order_id": "a2", "shop_id": 1, "sku": "s2"},
    ]
    table, prepared = vtable_index.build_table(None, rows, specs, table="orders")
    assert [item["slot"] for item in prepared] == ["s0", "s1"]
    assert prepared[1]["table"] == "orders"
    assert prepared[1]["id"] == "by_shop_sku"

    primary = table.find("hash", "order_id", "strict", "one", None)
    composite = table.find("hash", ("shop_id", "sku"), "strict", "all", None)
    assert primary is not None and composite is not None
    assert primary.g("a1") == rows[0]
    assert composite.a((1, "s2")) == [rows[1]]


def test_build_table_rejects_duplicate_primary_key():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(
            None,
            [{"order_id": "x"}, {"order_id": "x"}],
            specs,
        )
    message = str(excinfo.value)
    assert "$primary" in message and "重复" in message


def test_build_table_rejects_null_primary_key():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(None, [{"order_id": None}], specs)
    assert "主键不允许 NULL" in str(excinfo.value)


def test_build_table_rejects_missing_required_column():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(None, [{"shop_id": 1}], specs)
    assert "缺少索引必需列" in str(excinfo.value)


def test_build_table_skips_null_secondary_keys():
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_shop_sku", ["shop_id", "sku"], mode="strict", strategy="all"
                )
            ],
        ),
        base_fields(),
    )
    rows = [
        {"shop_id": 1, "sku": None},
        {"shop_id": 1, "sku": "s1"},
    ]
    table, _ = vtable_index.build_table(None, rows, specs)
    index = table.find("hash", ("shop_id", "sku"), "strict", "all", None)
    assert index is not None
    assert index.a((1, "s1")) == [rows[1]]
    assert index.a((1, None)) == ()


def test_secondary_one_rejects_duplicate_with_index_id():
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_shop", ["shop_id"], mode="strict", strategy="one"
                )
            ],
        ),
        base_fields(),
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(
            None, [{"shop_id": 1}, {"shop_id": 1}], specs
        )
    message = str(excinfo.value)
    assert "by_shop" in message and "重复" in message


def test_strict_composite_validates_component_types():
    fields = [
        {"name": "a", "type": "int", "nullable": False},
        {"name": "b", "type": "int", "nullable": False},
    ]
    specs = vtable_index.index_specs(
        wire(
            None,
            [index_decl("by_ab", ["a", "b"], mode="strict", strategy="one")],
        ),
        fields,
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(None, [{"a": 1, "b": 2.0}], specs)
    message = str(excinfo.value)
    assert "by_ab" in message and "int" in message

    table, _ = vtable_index.build_table(None, [{"a": 1, "b": 2}], specs)
    index = table.find("hash", ("a", "b"), "strict", "one", None)
    assert index is not None and index.g((1, 2)) == {"a": 1, "b": 2}


# ---------------------------------------------------------------------------
# range
# ---------------------------------------------------------------------------


def range_fields():
    return [
        {"name": "lo", "type": "int", "nullable": False},
        {"name": "hi", "type": "int", "nullable": True},
        {"name": "order_id", "type": "string", "nullable": False},
    ]


def test_range_one_adjacent_and_unbounded():
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_lo", ["lo"], kind="range", mode="strict", strategy="one",
                    hi="hi",
                )
            ],
        ),
        range_fields(),
    )
    rows = [
        {"order_id": "a", "lo": 1, "hi": 5},
        {"order_id": "b", "lo": 5, "hi": None},
    ]
    table, prepared = vtable_index.build_table(None, rows, specs)
    assert prepared[0]["kind"] == "range" and prepared[0]["hi"] == "hi"
    index = table.find("range", "lo", "strict", "one", "hi")
    assert index is not None
    assert index.pick(1) == rows[0]
    assert index.pick(5) == rows[1]
    assert index.pick(100) == rows[1]
    assert index.pick(0) is None


def test_range_one_rejects_overlap():
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_lo", ["lo"], kind="range", mode="strict", strategy="one",
                    hi="hi",
                )
            ],
        ),
        range_fields(),
    )
    rows = [
        {"order_id": "a", "lo": 1, "hi": 5},
        {"order_id": "b", "lo": 4, "hi": 9},
    ]
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(None, rows, specs)
    assert "区间重叠" in str(excinfo.value)


def test_range_all_allows_overlap_and_orders_by_lo():
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_lo", ["lo"], kind="range", mode="strict", strategy="all",
                    hi="hi",
                )
            ],
        ),
        range_fields(),
    )
    rows = [
        {"order_id": "a", "lo": 1, "hi": 10},
        {"order_id": "b", "lo": 2, "hi": 5},
    ]
    table, _ = vtable_index.build_table(None, rows, specs)
    index = table.find("range", "lo", "strict", "all", "hi")
    assert index is not None
    assert index.pick_all(3) == [rows[0], rows[1]]


@pytest.mark.parametrize(
    "rows, word",
    [
        ([{"lo": None, "hi": 5}], "下界列「lo」为 NULL"),
        ([{"lo": 5, "hi": 5}], "下界必须小于上界"),
        ([{"lo": 5, "hi": 4}], "下界必须小于上界"),
    ],
)
def test_range_rejects_invalid_intervals(rows, word):
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_lo", ["lo"], kind="range", mode="strict", strategy="all",
                    hi="hi",
                )
            ],
        ),
        range_fields(),
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(None, rows, specs)
    assert word in str(excinfo.value)


def test_range_rejects_non_finite_hi():
    fields = [
        {"name": "lo", "type": "float", "nullable": False},
        {"name": "hi", "type": "float", "nullable": True},
    ]
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl(
                    "by_lo", ["lo"], kind="range", mode="strict", strategy="all",
                    hi="hi",
                )
            ],
        ),
        fields,
    )
    with pytest.raises(vtable_index.VTableIndexError) as excinfo:
        vtable_index.build_table(
            None, [{"lo": 1.0, "hi": math.nan}], specs
        )
    assert "不是有限值" in str(excinfo.value)


# ---------------------------------------------------------------------------
# first
# ---------------------------------------------------------------------------


def first_fields():
    return [
        {"name": "order_id", "type": "string", "nullable": False},
        {"name": "shop_id", "type": "int", "nullable": False},
        {"name": "seq", "type": "int", "nullable": False},
        {"name": "amount", "type": "float", "nullable": False},
    ]


def test_first_requires_unique_tail_group():
    spec = wire(
        None,
        [
            index_decl(
                "by_first",
                ["shop_id"],
                mode="strict",
                strategy="first",
                order_by=[{"column": "seq", "direction": "desc"}],
            )
        ],
    )
    problems = vtable_index.index_problems(spec, first_fields())
    assert any("唯一键组" in item for item in problems)


def test_first_tail_must_end_with_same_order_unique_group():
    spec = wire(
        {"columns": ["order_id"]},
        [
            index_decl(
                "by_first",
                ["shop_id"],
                mode="strict",
                strategy="first",
                order_by=[{"column": "seq", "direction": "desc"}],
            )
        ],
    )
    problems = vtable_index.index_problems(spec, first_fields())
    assert any("末尾必须按同序完整包含" in item for item in problems)


def test_multiple_first_indexes_need_identical_order_by():
    spec = wire(
        {"columns": ["order_id"]},
        [
            index_decl(
                "first_a",
                ["shop_id"],
                mode="strict",
                strategy="first",
                order_by=[
                    {"column": "seq", "direction": "desc"},
                    {"column": "order_id", "direction": "asc"},
                ],
            ),
            index_decl(
                "first_b",
                ["shop_id"],
                mode="strict",
                strategy="first",
                order_by=[
                    {"column": "amount", "direction": "asc"},
                    {"column": "order_id", "direction": "asc"},
                ],
            ),
        ],
    )
    problems = vtable_index.index_problems(spec, first_fields())
    assert any("完全相同的 order_by" in item for item in problems)


def test_build_table_first_sorts_rows_and_keeps_all_rows():
    specs = vtable_index.index_specs(
        wire(
            {"columns": ["order_id"]},
            [
                index_decl(
                    "by_shop_first",
                    ["shop_id"],
                    mode="strict",
                    strategy="first",
                    order_by=[
                        {"column": "seq", "direction": "desc"},
                        {"column": "order_id", "direction": "asc"},
                    ],
                )
            ],
        ),
        first_fields(),
    )
    rows = [
        {"order_id": "o1", "shop_id": 7, "seq": 1, "amount": 10.0},
        {"order_id": "o2", "shop_id": 7, "seq": 3, "amount": 20.0},
        {"order_id": "o3", "shop_id": 8, "seq": 2, "amount": 30.0},
    ]
    table, _ = vtable_index.build_table(None, rows, specs)
    assert [row["order_id"] for row in table.rows] == ["o2", "o3", "o1"]
    index = table.find("hash", "shop_id", "strict", "first", None)
    assert index is not None
    assert index.g(7) == rows[1]


# ---------------------------------------------------------------------------
# 综合：无主键 + hash loose all + range + first
# ---------------------------------------------------------------------------


def test_no_primary_loose_all_range_and_first_together():
    fields = [
        {"name": "order_id", "type": "string", "nullable": False},
        {"name": "shop_id", "type": "int", "nullable": False},
        {"name": "seq", "type": "int", "nullable": False},
        {"name": "amount", "type": "float", "nullable": False},
        {"name": "amount_hi", "type": "float", "nullable": True},
    ]
    specs = vtable_index.index_specs(
        wire(
            None,
            [
                index_decl("by_shop", ["shop_id"], mode="loose", strategy="all"),
                index_decl(
                    "by_order_unique", ["order_id"], mode="strict", strategy="one"
                ),
                index_decl(
                    "by_amount",
                    ["amount"],
                    kind="range",
                    mode="strict",
                    strategy="all",
                    hi="amount_hi",
                ),
                index_decl(
                    "by_shop_first",
                    ["shop_id"],
                    mode="strict",
                    strategy="first",
                    order_by=[
                        {"column": "seq", "direction": "desc"},
                        {"column": "order_id", "direction": "asc"},
                    ],
                ),
            ],
        ),
        fields,
    )
    rows = [
        {"order_id": "o1", "shop_id": 7, "seq": 1, "amount": 10.0, "amount_hi": 15.0},
        {"order_id": "o2", "shop_id": 7, "seq": 3, "amount": 20.0, "amount_hi": 25.0},
        {"order_id": "o3", "shop_id": 8, "seq": 2, "amount": 30.0, "amount_hi": None},
    ]
    table, prepared = vtable_index.build_table(None, rows, specs, table="orders")
    assert [item["slot"] for item in prepared] == ["s0", "s1", "s2", "s3"]
    assert [row["order_id"] for row in table.rows] == ["o2", "o3", "o1"]

    shop_all = table.find("hash", "shop_id", "loose", "all", None)
    assert shop_all is not None
    assert shop_all.a(7) == [rows[1], rows[0]]

    first = table.find("hash", "shop_id", "strict", "first", None)
    assert first is not None
    assert first.g(7)["order_id"] == "o2"

    by_range = table.find("range", "amount", "strict", "all", "amount_hi")
    assert by_range is not None
    assert by_range.pick(22.0) == rows[1]
    assert by_range.pick(35.0) == rows[2]
    assert by_range.pick(15.0) is None


# ---------------------------------------------------------------------------
# 二维结果、槽位与 dcg.prepare
# ---------------------------------------------------------------------------


def test_build_table_accepts_two_dimensional_result():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    columns = ["order_id", "shop_id"]
    rows = [["a1", 1], ["a2", 2]]
    table, prepared = vtable_index.build_result_table((columns, rows), specs)
    assert table.columns == tuple(columns)
    assert prepared[0]["key"] == "order_id"
    index = table.find("hash", "order_id", "strict", "one", None)
    assert index is not None and index.g("a2") == ["a2", 2]


def test_build_result_table_rejects_non_pair_result():
    with pytest.raises(vtable_index.VTableIndexError):
        vtable_index.build_result_table([{"order_id": "a1"}], [])


def test_model_specs_assigns_global_slots_and_prepare_works():
    orders_fields = [
        {"name": "order_id", "type": "string", "nullable": False},
        {"name": "shop_id", "type": "int", "nullable": False},
    ]
    items_fields = [
        {"name": "item_id", "type": "string", "nullable": False},
        {"name": "order_id", "type": "string", "nullable": False},
    ]
    nodes = [
        {
            "name": "orders",
            "fields": orders_fields,
            "spec": wire({"columns": ["order_id"]}),
        },
        {
            "name": "items",
            "fields": items_fields,
            "spec": wire(
                {"columns": ["item_id"]},
                [
                    index_decl(
                        "by_order", ["order_id"], mode="strict", strategy="all"
                    )
                ],
            ),
        },
    ]
    model = vtable_index.model_specs(nodes)
    assert list(model["tables"]) == ["orders", "items"]
    assert [item["slot"] for item in model["specs"]] == ["s0", "s1", "s2"]
    assert [item["table"] for item in model["specs"]] == [
        "orders",
        "items",
        "items",
    ]
    assert model["tables"]["items"]["key_specs"]["by_order"]["key"] == "order_id"
    assert vtable_index.prepare_specs(nodes) == model["specs"]

    orders_specs = vtable_index.index_specs(nodes[0]["spec"], orders_fields)
    orders, _ = vtable_index.build_table(
        None,
        [
            {"order_id": "o1", "shop_id": 1},
            {"order_id": "o2", "shop_id": 2},
        ],
        orders_specs,
        table="orders",
    )
    items_specs = vtable_index.index_specs(nodes[1]["spec"], items_fields)
    items, _ = vtable_index.build_table(
        None,
        [
            {"item_id": "i1", "order_id": "o1"},
            {"item_id": "i2", "order_id": "o1"},
        ],
        items_specs,
        table="items",
    )
    bound = dcg.prepare(model["specs"], {"orders": orders, "items": items})
    assert bound["orders"].s0.g("o1") == {"order_id": "o1", "shop_id": 1}
    assert bound["items"].s1.g("i2") == {"item_id": "i2", "order_id": "o1"}
    assert bound["items"].s2 is not None


def test_table_index_keys_describes_slots():
    specs = vtable_index.index_specs(
        wire({"columns": ["order_id"]}), base_fields()
    )
    assert vtable_index.table_index_keys(specs) == {
        "$primary": {
            "kind": "hash",
            "key": "order_id",
            "mode": "strict",
            "strategy": "one",
            "hi": None,
        }
    }
