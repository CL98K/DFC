"""虚拟表主键与索引配置（dfc-vtable-index-v1，接口契约 :1007-:1050）的保存期用例。

不连库、不起服务：只覆盖 `dfc/services/model/model.py` 的字段/主键/索引校验入口
（`_node_field_problems` / `_check_node_field_decls` / `_raise_graph_semantics`）、
合并整图语义（`_graph_semantics_problems`）与单节点试算（`preview`，假库）。
端到端 HTTP 路径在 tests/integration 下另测。

合同落点（`docs/design/接口契约.md`）：
- :1007 唯一形状 / 三键必填 / 旧形状不迁移不双读 / 无 pk_index 等价无主键无索引
- :1011 primary_key（0..1 组、非空有序无重复、可索引标量、nullable=false、`$primary`）
- :1012 indexes（0..32、id 正则与唯一、不可 `$primary`、不按位置赋角色）
- :1013 hash（mode/strategy 矩阵、禁 hi、first 才可 order_by）
- :1014 range（恰一下界列、hi 异列、strict、one/all、禁 order_by、可空性与同类型）
- :1015 order_by（asc/desc、列存在不重复、末尾唯一键组、多 first 同序）
- :1016 key/index 投影（含并集、等价规格重复拒绝、`$primary` 保留）
"""

import asyncio
import json

import pytest

from dfc.common.errors import ApiError
from dfc.services.model import model as m

V1 = "dfc-vtable-index-v1"
_ID = "v1"
_TITLE = "虚拟表"


# --------------------------------------------------------------------------- #
# 构造器
# --------------------------------------------------------------------------- #
def _field(name, kind="string", *, nullable=False, key=None, index=None, **extra):
    decl = {"name": name, "business_name": name, "type": kind, "nullable": nullable}
    if key is not None:
        decl["key"] = key
    if index is not None:
        decl["index"] = index
    decl.update(extra)
    return decl


def _index(index_id, *, kind="hash", columns=("a",), mode="strict", strategy="all", **extra):
    decl = {
        "id": index_id,
        "kind": kind,
        "columns": list(columns),
        "mode": mode,
        "strategy": strategy,
    }
    decl.update(extra)
    return decl


def _pk(primary=None, indexes=(), version=V1):
    return {"schema_version": version, "primary_key": primary, "indexes": list(indexes)}


_ABSENT = object()


def _vtable(fields, pk_index=_ABSENT, **extra):
    spec = {"fields": fields}
    if pk_index is not _ABSENT:
        spec["pk_index"] = pk_index
    spec.update(extra)
    return spec


def _problems(spec, title=_TITLE):
    return m._node_field_problems(_ID, title, "vtable", spec)


def _joined(problems):
    return " | ".join(problems)


def _rejects(spec, needle):
    problems = _problems(spec)
    assert problems, "预期主键/索引被拒绝，实际通过"
    assert any(needle in item for item in problems), _joined(problems)
    return problems


def _accepts(spec):
    problems = _problems(spec)
    assert problems == [], _joined(problems)


# --------------------------------------------------------------------------- #
# 1. 形状与缺省：:1007
# --------------------------------------------------------------------------- #
def test_absent_pk_index_means_no_primary_and_no_indexes():
    _accepts(_vtable([_field("id"), _field("a")]))


def test_absent_pk_index_rejects_key_flag():
    _rejects(
        _vtable([_field("id", key=True)]),
        "业务主键标记应为 false",
    )


def test_absent_pk_index_rejects_index_flag():
    _rejects(
        _vtable([_field("a", index=True)]),
        "关联索引标记应为 false",
    )


@pytest.mark.parametrize(
    ("pk_index", "needle"),
    [
        ([], "pk_index 必须是对象"),
        ({"primary_key": None, "indexes": []}, "缺少 schema_version"),
        ({"schema_version": V1, "indexes": []}, "缺少 primary_key"),
        ({"schema_version": V1, "primary_key": None}, "缺少 indexes"),
        (_pk(None, (), version="v0"), "dfc-vtable-index-v1"),
        ({**_pk(None), "foo": 1}, "未知配置项「foo」"),
    ],
)
def test_pk_index_shape_rejections(pk_index, needle):
    _rejects(_vtable([_field("id")], pk_index), needle)


@pytest.mark.parametrize(
    "legacy",
    [
        {"columns": ["id"]},
        {"column": "id"},
        {"type": "lookup"},
        {"columns": ["id"], "type": "lookup"},
    ],
)
def test_legacy_pk_index_shape_is_rejected_without_migration(legacy):
    _rejects(
        _vtable([_field("id", key=True)], legacy),
        "不再接受旧版主键形状",
    )


def test_legacy_keys_mixed_with_v1_shape_are_rejected():
    mixed = {"schema_version": V1, "primary_key": None, "indexes": [], "columns": ["id"]}
    _rejects(_vtable([_field("id", key=True)], mixed), "未知配置项「columns」")


# --------------------------------------------------------------------------- #
# 2. primary_key：:1011
# --------------------------------------------------------------------------- #
def test_primary_key_ok_with_flag_projection():
    _accepts(_vtable([_field("id", key=True)], _pk({"columns": ["id"]})))


def test_primary_key_null_is_explicit_no_primary():
    _accepts(_vtable([_field("a")], _pk(None)))


@pytest.mark.parametrize(
    ("primary", "needle"),
    [
        ({"columns": []}, "至少要有一个列"),
        ("id", "必须是对象或 null"),
        ({"columns": ["id"], "mode": "hash"}, "未知配置项「mode」"),
        ({"columns": ["id", "id"]}, "重复"),
        ({"columns": ["nope"]}, "不在虚拟表字段里"),
        ({"columns": ["obj"]}, "不能作为索引键"),
    ],
)
def test_primary_key_rejections(primary, needle):
    _rejects(_vtable([_field("id", key=True), _field("obj", kind="object")], _pk(primary)), needle)


def test_primary_key_columns_must_be_not_nullable():
    _rejects(
        _vtable([_field("id", nullable=True, key=True)], _pk({"columns": ["id"]})),
        "nullable=false",
    )


def test_primary_key_requires_projected_key_flag():
    _rejects(_vtable([_field("id")], _pk({"columns": ["id"]})), "业务主键标记应为 true")


def test_primary_key_columns_must_be_scalar():
    _rejects(
        _vtable([_field("id", kind="list", key=True)], _pk({"columns": ["id"]})),
        "不能作为索引键",
    )


# --------------------------------------------------------------------------- #
# 3. indexes 身份与数量：:1012
# --------------------------------------------------------------------------- #
def test_index_count_32_is_allowed():
    fields = [_field(f"c{i}", index=True) for i in range(32)]
    indexes = [_index(f"i{i}", columns=(f"c{i}",)) for i in range(32)]
    _accepts(_vtable(fields, _pk(None, indexes)))


def test_index_count_33_is_rejected():
    fields = [_field(f"c{i}", index=True) for i in range(33)]
    indexes = [_index(f"i{i}", columns=(f"c{i}",)) for i in range(33)]
    _rejects(_vtable(fields, _pk(None, indexes)), "超过上限 32")


@pytest.mark.parametrize(
    ("index", "needle"),
    [
        ("x", "必须是对象"),
        ({"kind": "hash", "columns": ["a"], "mode": "strict", "strategy": "all"}, "缺少合法 id"),
        (_index("1abc"), "必须以字母开头"),
        (_index("a" * 65), "必须以字母开头"),
        (_index("$primary"), "保留值 $primary"),
        (_index("x", foo=1), "未知配置项「foo」"),
        (_index("x", kind="tree"), "kind 必须是 hash 或 range"),
        ({"id": "x", "kind": "hash", "mode": "strict", "strategy": "all"}, "缺少 columns"),
    ],
)
def test_index_identity_rejections(index, needle):
    _rejects(_vtable([_field("a", index=True)], _pk(None, [index])), needle)


def test_duplicate_index_id_is_rejected():
    _rejects(
        _vtable(
            [_field("a", index=True)],
            _pk(None, [_index("x"), _index("x", mode="loose")]),
        ),
        "重复声明",
    )


# --------------------------------------------------------------------------- #
# 4. hash 参数矩阵：:1013
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("mode", "strategy"),
    [
        ("strict", "one"),
        ("strict", "all"),
        ("loose", "one"),
        ("loose", "all"),
    ],
)
def test_hash_mode_strategy_matrix_accepts(mode, strategy):
    _accepts(
        _vtable(
            [_field("a", index=True)],
            _pk(None, [_index("x", mode=mode, strategy=strategy)]),
        )
    )


def test_hash_first_with_order_by_tail_group_accepts():
    _accepts(
        _vtable(
            [_field("id", key=True), _field("a", index=True)],
            _pk(
                {"columns": ["id"]},
                [
                    _index(
                        "x",
                        strategy="first",
                        order_by=[
                            {"column": "a", "direction": "asc"},
                            {"column": "id", "direction": "desc"},
                        ],
                    )
                ],
            ),
        )
    )


def test_hash_rejects_hi():
    _rejects(
        _vtable(
            [_field("lo", index=True), _field("hi")],
            _pk(None, [_index("x", columns=("lo",), hi="hi")]),
        ),
        "不允许 hi",
    )


def test_hash_first_requires_order_by():
    _rejects(
        _vtable([_field("a", index=True)], _pk(None, [_index("x", strategy="first")])),
        "必须提供 order_by",
    )


def test_hash_non_first_rejects_order_by():
    _rejects(
        _vtable(
            [_field("a", index=True)],
            _pk(
                None,
                [
                    _index(
                        "x",
                        strategy="all",
                        order_by=[{"column": "a", "direction": "asc"}],
                    )
                ],
            ),
        ),
        "只有 strategy=first 才允许 order_by",
    )


@pytest.mark.parametrize("mode", ["range", "hash2", ""])
def test_hash_rejects_unknown_mode(mode):
    _rejects(
        _vtable([_field("a", index=True)], _pk(None, [_index("x", mode=mode)])),
        "mode 必须是 strict 或 loose",
    )


@pytest.mark.parametrize("strategy", ["each", "one2", ""])
def test_hash_rejects_unknown_strategy(strategy):
    _rejects(
        _vtable([_field("a", index=True)], _pk(None, [_index("x", strategy=strategy)])),
        "strategy 必须是 one、first 或 all",
    )


# --------------------------------------------------------------------------- #
# 5. range 参数矩阵：:1014
# --------------------------------------------------------------------------- #
def _range_fields(**overrides):
    lo_kwargs = {"kind": "int", "index": True}
    lo_kwargs.update(overrides.get("lo", {}))
    hi_kwargs = {"kind": "int", "nullable": True, "index": True}
    hi_kwargs.update(overrides.get("hi", {}))
    return [_field("lo", **lo_kwargs), _field("hi", **hi_kwargs)]


def test_range_ok_with_hi_and_projection():
    _accepts(
        _vtable(
            _range_fields(),
            _pk(None, [_index("r", kind="range", columns=("lo",), strategy="one", hi="hi")]),
        )
    )


@pytest.mark.parametrize(
    ("index", "needle"),
    [
        (_index("r", kind="range", columns=("lo", "hi"), strategy="one", hi="hi"), "恰好一个下界列"),
        (_index("r", kind="range", columns=("lo",), strategy="one"), "必须提供 hi"),
        (_index("r", kind="range", columns=("lo",), strategy="one", hi="lo"), "不能与下界列相同"),
        (_index("r", kind="range", columns=("lo",), mode="loose", strategy="one", hi="hi"), "mode 固定为 strict"),
        (_index("r", kind="range", columns=("lo",), strategy="first", hi="hi"), "strategy 只能是 one 或 all"),
        (
            _index(
                "r",
                kind="range",
                columns=("lo",),
                strategy="one",
                hi="hi",
                order_by=[{"column": "lo", "direction": "asc"}],
            ),
            "不允许 order_by",
        ),
        (_index("r", kind="range", columns=("lo",), strategy="all", hi="hi"), None),
    ],
)
def test_range_rejections(index, needle):
    spec = _vtable(_range_fields(), _pk(None, [index]))
    if needle is None:
        _accepts(spec)
    else:
        _rejects(spec, needle)


def test_range_lower_bound_must_be_not_nullable():
    _rejects(
        _vtable(
            _range_fields(lo={"nullable": True}),
            _pk(None, [_index("r", kind="range", columns=("lo",), strategy="one", hi="hi")]),
        ),
        "不允许 NULL 下界",
    )


def test_range_upper_bound_must_allow_null():
    _rejects(
        _vtable(
            _range_fields(hi={"nullable": False}),
            _pk(None, [_index("r", kind="range", columns=("lo",), strategy="one", hi="hi")]),
        ),
        "必须允许 NULL",
    )


def test_range_bounds_must_share_comparable_type():
    _rejects(
        _vtable(
            [
                _field("lo", kind="int", index=True),
                _field("hi", kind="string", nullable=True, index=True),
            ],
            _pk(None, [_index("r", kind="range", columns=("lo",), strategy="one", hi="hi")]),
        ),
        "声明类型必须相同",
    )


def test_range_hi_must_be_projected_as_index():
    _rejects(
        _vtable(
            [
                _field("lo", kind="int", index=True),
                _field("hi", kind="int", nullable=True),
            ],
            _pk(None, [_index("r", kind="range", columns=("lo",), strategy="one", hi="hi")]),
        ),
        "关联索引标记应为 true",
    )


# --------------------------------------------------------------------------- #
# 6. order_by 与唯一键尾组：:1015
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("order_by", "needle"),
    [
        ("id", "必须是非空数组"),
        ([], "必须是非空数组"),
        ([{"column": "a", "direction": "up"}], "direction 必须是 asc 或 desc"),
        ([{"column": "nope", "direction": "asc"}], "不在虚拟表字段里"),
        (
            [
                {"column": "a", "direction": "asc"},
                {"column": "a", "direction": "desc"},
            ],
            "重复",
        ),
    ],
)
def test_order_by_shape_rejections(order_by, needle):
    _rejects(
        _vtable(
            [_field("a", index=True)],
            _pk(None, [_index("x", strategy="first", order_by=order_by)]),
        ),
        needle,
    )


def test_first_without_unique_group_is_rejected():
    _rejects(
        _vtable(
            [_field("a", index=True)],
            _pk(
                None,
                [
                    _index(
                        "x",
                        strategy="first",
                        order_by=[{"column": "a", "direction": "asc"}],
                    )
                ],
            ),
        ),
        "唯一键组",
    )


def test_first_order_by_tail_must_match_unique_group_order():
    _rejects(
        _vtable(
            [_field("id", key=True), _field("a", index=True)],
            _pk(
                {"columns": ["id"]},
                [
                    _index(
                        "x",
                        strategy="first",
                        order_by=[
                            {"column": "id", "direction": "asc"},
                            {"column": "a", "direction": "asc"},
                        ],
                    )
                ],
            ),
        ),
        "末尾必须按同序完整包含",
    )


def test_first_order_by_tail_can_use_strict_one_secondary():
    _accepts(
        _vtable(
            [_field("code", index=True), _field("a", index=True)],
            _pk(
                None,
                [
                    _index("u", columns=("code",), mode="strict", strategy="one"),
                    _index(
                        "x",
                        strategy="first",
                        order_by=[
                            {"column": "a", "direction": "asc"},
                            {"column": "code", "direction": "asc"},
                        ],
                    ),
                ],
            ),
        )
    )


def test_multiple_first_indexes_must_share_order_by():
    fields = [_field("code", index=True), _field("a", index=True), _field("b", index=True)]
    indexes = [
        _index("u", columns=("code",), mode="strict", strategy="one"),
        _index(
            "f1",
            strategy="first",
            columns=("a",),
            order_by=[
                {"column": "a", "direction": "asc"},
                {"column": "code", "direction": "asc"},
            ],
        ),
        _index(
            "f2",
            strategy="first",
            columns=("b",),
            order_by=[
                {"column": "b", "direction": "asc"},
                {"column": "code", "direction": "asc"},
            ],
        ),
    ]
    _rejects(_vtable(fields, _pk(None, indexes)), "完全相同的 order_by")


def test_multiple_first_indexes_with_same_order_by_accept():
    fields = [_field("code", index=True), _field("a", index=True), _field("b", index=True)]
    order_by = [
        {"column": "a", "direction": "asc"},
        {"column": "code", "direction": "asc"},
    ]
    indexes = [
        _index("u", columns=("code",), mode="strict", strategy="one"),
        _index("f1", strategy="first", columns=("a",), order_by=order_by),
        _index("f2", strategy="first", columns=("b",), order_by=order_by),
    ]
    _accepts(_vtable(fields, _pk(None, indexes)))


# --------------------------------------------------------------------------- #
# 7. 等价规格与投影：:1016
# --------------------------------------------------------------------------- #
def test_equivalent_secondary_indexes_are_rejected():
    _rejects(
        _vtable([_field("a", index=True)], _pk(None, [_index("x"), _index("y")])),
        "规格完全等价",
    )


def test_secondary_index_equivalent_to_primary_is_rejected():
    _rejects(
        _vtable(
            [_field("id", key=True, index=True)],
            _pk({"columns": ["id"]}, [_index("x", columns=("id",), strategy="one")]),
        ),
        "规格完全等价",
    )


def test_same_column_with_different_mode_strategy_is_allowed():
    _accepts(
        _vtable(
            [_field("id", key=True, index=True)],
            _pk(
                {"columns": ["id"]},
                [_index("x", columns=("id",), mode="loose", strategy="all")],
            ),
        )
    )


def test_projection_conflict_on_extra_column_is_rejected():
    _rejects(_vtable([_field("a", index=True)], _pk(None)), "关联索引标记应为 false")


def test_projection_accepts_column_both_key_and_index():
    _accepts(
        _vtable(
            [_field("id", key=True, index=True)],
            _pk(
                {"columns": ["id"]},
                [_index("x", columns=("id",), mode="loose", strategy="all")],
            ),
        )
    )


def test_projection_checks_union_of_fields_and_columns_declarations():
    """两个历史声明键并存时，只写在 `columns` 的列也不能逃过投影校验。"""
    spec = {
        "fields": [_field("id", key=True)],
        "columns": [_field("id", key=True), _field("k1", index=True)],
        "pk_index": _pk({"columns": ["id"]}),
    }
    _rejects(spec, "关联索引标记应为 false")


def test_projection_union_accepts_when_both_declarations_agree():
    spec = {
        "fields": [_field("id", key=True), _field("k1", index=True)],
        "columns": [_field("id", key=True), _field("k1", index=True)],
        "pk_index": _pk({"columns": ["id"]}, [_index("i", columns=("k1",))]),
    }
    _accepts(spec)


def test_key_index_flags_must_be_boolean():
    spec = _vtable([_field("a", index="yes")], _pk(None))
    _rejects(spec, "必须是 true 或 false")


# --------------------------------------------------------------------------- #
# 8. 400 定位与保存/试算路径
# --------------------------------------------------------------------------- #
def _legacy_spec():
    return _vtable(
        [_field("id", key=True)],
        {"columns": ["id"], "type": "lookup"},
    )


def test_check_node_field_decls_returns_400_with_node_and_field():
    with pytest.raises(ApiError) as raised:
        m._check_node_field_decls(_ID, _TITLE, "vtable", _legacy_spec())
    error = raised.value
    assert error.err == "common.bad_param"
    assert error.http_status == 400
    text = str(error)
    assert "节点「虚拟表」" in text
    assert "主键/索引" in text
    assert "旧版主键形状" in text


class _NoRowsDb:
    """没有算子/资源版本行的假库：语义校验只走结构分支。"""

    async def fetch_one(self, sql, params=()):
        return None

    async def fetch_all(self, sql, params=()):
        return []


def _save_graph(vtable_spec):
    """满足结构不变量与必需节点的最小图（`_raise_graph_semantics` 的输入）。"""
    return [
        {"id": "v1", "type": "vtable", "title": _TITLE, "spec": vtable_spec},
        {"id": "s1", "type": "start", "title": "s1", "spec": {"fields": []}},
        {"id": "i1", "type": "input", "title": "i1", "spec": {}},
        {"id": "o1", "type": "output", "title": "o1", "spec": {}},
        {"id": "e1", "type": "end", "title": "e1", "spec": {}},
    ]


_SAVE_EDGES = [
    {"from": "s1", "to": "i1"},
    {"from": "i1", "to": "v1"},
    {"from": "v1", "to": "o1"},
    {"from": "o1", "to": "e1"},
]


def test_save_gate_rejects_legacy_pk_index_in_merged_graph():
    """PUT 保存/restore 复用 `_raise_graph_semantics`：旧形状整图重验 400。"""
    with pytest.raises(ApiError) as raised:
        asyncio.run(
            m._raise_graph_semantics(_NoRowsDb(), _save_graph(_legacy_spec()), _SAVE_EDGES)
        )
    error = raised.value
    assert error.err == "common.bad_param"
    text = str(error)
    assert "节点「虚拟表」" in text
    assert "旧版主键形状" in text


def test_publish_precheck_rejects_legacy_pk_index_in_merged_graph():
    """发布预检与 publish 受理同样走 `graph_semantics_problem`。"""
    problem = asyncio.run(
        m.graph_semantics_problem(_NoRowsDb(), _save_graph(_legacy_spec()), _SAVE_EDGES)
    )
    assert problem is not None
    assert "旧版主键形状" in problem
    assert "节点「虚拟表」" in problem


def _preview_db(monkeypatch, spec):
    row = {
        "node_id": "v1",
        "node_type": "vtable",
        "title": _TITLE,
        "sub": None,
        "x": 0,
        "y": 0,
        "w": 0,
        "h": 0,
        "spec_json": json.dumps(spec, ensure_ascii=False),
    }

    async def fetch_one(sql, params=()):
        if "dfc_model_node" in sql:
            return row
        return {"model_id": "m1", "workspace_id": "w1"}

    async def fetch_all(sql, params=()):
        return []

    async def visible_workspace_ids(db, user):
        return []

    monkeypatch.setattr(m, "_reader", lambda db: (fetch_one, fetch_all))
    monkeypatch.setattr(m, "can_see", lambda user, head, workspaces: True)
    monkeypatch.setattr(m, "visible_workspace_ids", visible_workspace_ids)


def test_preview_rejects_legacy_pk_index(monkeypatch):
    """试算与保存同合同：旧形状直接 400，不拿样例行冒充结果。"""
    _preview_db(monkeypatch, _legacy_spec())
    with pytest.raises(ApiError) as raised:
        asyncio.run(
            m.preview(object(), {"user_id": "u1"}, "m1", {"node_id": "v1", "rows": [{"id": 1}]})
        )
    error = raised.value
    assert error.err == "common.bad_param"
    assert "节点「虚拟表」" in str(error)
    assert "旧版主键形状" in str(error)


def test_preview_runs_with_valid_pk_index(monkeypatch):
    spec = _vtable(
        [_field("id", key=True)],
        _pk({"columns": ["id"]}),
    )
    _preview_db(monkeypatch, spec)
    result = asyncio.run(
        m.preview(object(), {"user_id": "u1"}, "m1", {"node_id": "v1", "rows": [{"id": 1}]})
    )
    assert result["node_id"] == "v1"
    assert result["rows"] == [[1]]
    assert result["total"] == 1


# --------------------------------------------------------------------------- #
# 9. 契约 :1018-:1034 的完整示例
# --------------------------------------------------------------------------- #
def test_contract_example_is_accepted():
    fields = [
        _field("id", key=True),
        _field("customer_id", index=True),
        _field("shop_id", index=True),
        _field("sku", index=True),
        _field("external_code", index=True),
        _field("category", index=True),
        _field("amount_lo", kind="decimal", index=True),
        _field("amount_hi", kind="decimal", nullable=True, index=True),
    ]
    pk_index = _pk(
        {"columns": ["id"]},
        [
            _index("by_customer", columns=("customer_id",), mode="strict", strategy="all"),
            _index("by_shop_sku", columns=("shop_id", "sku"), mode="strict", strategy="one"),
            _index("by_external_code", columns=("external_code",), mode="loose", strategy="all"),
            _index(
                "first_by_category",
                columns=("category",),
                strategy="first",
                order_by=[{"column": "id", "direction": "asc"}],
            ),
            _index(
                "by_amount_band",
                kind="range",
                columns=("amount_lo",),
                strategy="one",
                hi="amount_hi",
            ),
        ],
    )
    _accepts(_vtable(fields, pk_index))
