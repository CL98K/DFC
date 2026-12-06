"""画布字段声明与资源/算子引用的保存完整性（契约 :915、:921，2026-12-03 裁决）。

- `name/business_name/type` 三项必填；旧前端只写名字的数组不再接受；`business_name`
  不能拿物理名称回填。`nullable/key/index` 必须真布尔，`"false"` 不是假值。
- `default` 只有三态：省略 / `{present:false}` / `{present:true,value:…}`；
  `value:null` 只有 `nullable:true` 合法；整数/布尔不收带引号的文本。
- 保存路径（POST 完整图、PUT 合并后整图）都校验；**只改名字的 PUT 也要按合并后
  现有图校验**，不能绕过库里已有的坏图。
- 资源节点 `spec` 为空、算子节点没有 `operator_ref` 绑定，都不能作为服务端草稿保存。
  这些是 400 `common.bad_param`。
- 旧 flat `op`/`op_version`（单独出现或与 `operator_ref` 并存）一律 400 定位拒绝，
  不提升、不双读、不静默忽略（接口契约 :915，2026-12-04 裁决）。
"""

from __future__ import annotations

import json
from typing import Any

import support

from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers

DOMAIN_ROUTES = list(model_handlers.ROUTES)

FIELDS = [
    {"name": "order_id", "business_name": "订单号", "type": "string"},
    {"name": "amount", "business_name": "金额", "type": "float"},
    {"name": "qty", "business_name": "数量", "type": "int"},
]

BANNED_IN_HINT = ("nodes", "edges", "param_bindings", "400", "common.", "Traceback")


# --------------------------------------------------------------------------- #
# 脚手架
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch: Any) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-field-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-field-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _revision(dsn: str, model_id: str) -> int:
    rows = await _fetch_all(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    return int(rows[0]["draft_revision"])


def _node(nodes: list[dict[str, Any]], node_id: str) -> dict[str, Any]:
    for node in nodes:
        if node["id"] == node_id:
            return node
    raise AssertionError(f"测试自带节点里没有 {node_id}")


def _node_ok(node_id: str, node_type: str, title: str, spec: dict[str, Any], x: float) -> dict:
    return {
        "id": node_id,
        "type": node_type,
        "title": title,
        "sub": "",
        "x": x,
        "y": 80,
        "w": 120,
        "h": 60,
        "spec": spec,
    }


def _fields() -> list[dict[str, Any]]:
    return [dict(item) for item in FIELDS]


def _spec(fields: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """`start`/`input`/`output` 的 `spec`：新 I/O 合同 `{structure, mapping}`。"""
    declared = list(FIELDS if fields is None else fields)
    return {"structure": support.io_structure(declared), "mapping": support.io_mapping(declared)}


def _nodes_ok() -> list[dict[str, Any]]:
    """完整主干：start → input → operator → output → end（保存门禁要求各一 start/input/end）。"""
    return [
        _node_ok("n_start", "start", "输入订单", {"fields": _fields()}, 40),
        _node_ok("n_in", "input", "接入订单", _spec(), 160),
        _node_ok(
            "n_mid",
            "operator",
            "金额换算",
            {"operator_ref": {"op": "clean", "version": 1}},
            240,
        ),
        _node_ok("n_sink", "output", "写出", _spec(), 440),
        _node_ok("n_end", "end", "结束", {}, 620),
    ]


def _edges_ok() -> list[dict[str, Any]]:
    return [
        {"id": "n_e1", "from": "n_start", "to": "n_in"},
        {"id": "n_e2", "from": "n_in", "to": "n_mid"},
        {"id": "n_e3", "from": "n_mid", "to": "n_sink"},
        {"id": "n_e4", "from": "n_sink", "to": "n_end"},
    ]


def _assert_bad(response: support.Response, *needles: str) -> str:
    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.raw
    message = response.message or ""
    for needle in needles:
        assert needle in message, f"提示里应包含「{needle}」，实际是：{message}"
    for banned in BANNED_IN_HINT:
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"
    return message


async def _create_model(api: support.Api, admin: str, name: str) -> str:
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": name,
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    return created.data["id"]


async def _put_graph(
    api: support.Api, token: str, dsn: str, model_id: str, nodes: Any, edges: Any
) -> support.Response:
    return await api.put(
        f"/models/{model_id}",
        token=token,
        body={
            "expected_draft_revision": await _revision(dsn, model_id),
            "nodes": nodes,
            "edges": edges,
        },
    )


# --------------------------------------------------------------------------- #
# 1. 字段声明：三项必填、布尔是真布尔、default 三态
# --------------------------------------------------------------------------- #
async def _scenario_field_declaration(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    model_id = await _create_model(api, admin, "字段声明必填")

    def graph_with(field: Any) -> tuple[list, list]:
        nodes = _nodes_ok()
        _node(nodes, "n_start")["spec"]["fields"] = [field] if not isinstance(field, list) else field
        return nodes, _edges_ok()

    rejected: list[tuple[Any, str]] = [
        # 缺业务名称 / 旧数组写法 / 空业务名称
        ({"name": "qty", "type": "int"}, "业务名称"),
        (["qty", "amount"], "要写成对象"),
        ({"name": "qty", "business_name": "   ", "type": "int"}, "业务名称"),
        # 布尔属性不能写成文本
        ({"name": "qty", "business_name": "数量", "type": "int", "nullable": "false"}, "可空性"),
        ({"name": "qty", "business_name": "数量", "type": "int", "key": "false"}, "业务主键"),
        ({"name": "qty", "business_name": "数量", "type": "int", "index": "false"}, "关联索引"),
        # default 只能三态
        ({"name": "qty", "business_name": "数量", "type": "int", "default": 3}, "默认值"),
        (
            {"name": "qty", "business_name": "数量", "type": "int", "default": {"present": True}},
            "默认值",
        ),
        (
            {"name": "qty", "business_name": "数量", "type": "int", "default": {"present": "false"}},
            "默认值",
        ),
        (
            {
                "name": "qty",
                "business_name": "数量",
                "type": "int",
                "default": {"present": True, "value": "5"},
            },
            "整数",
        ),
        (
            {
                "name": "qty",
                "business_name": "数量",
                "type": "int",
                "nullable": False,
                "default": {"present": True, "value": None},
            },
            "不可为空",
        ),
    ]
    for field, needle in rejected:
        nodes, edges = graph_with(field)
        response = await _put_graph(api, admin, dsn, model_id, nodes, edges)
        _assert_bad(response, needle)

    # 空 fields 合法（还没挂字段的输入）
    nodes, edges = graph_with([])
    response = await _put_graph(api, admin, dsn, model_id, nodes, edges)
    assert response.status == 200, response.raw
    # 完整合法声明：三项 + 真布尔 + 三态默认值
    nodes, edges = graph_with(
        {
            "name": "ok",
            "business_name": "是否有效",
            "type": "bool",
            "nullable": False,
            "key": True,
            "index": True,
            "default": {"present": True, "value": True},
        }
    )
    response = await _put_graph(api, admin, dsn, model_id, nodes, edges)
    assert response.status == 200, response.raw


def test_canvas_field_declaration_contract(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_field_declaration)


# --------------------------------------------------------------------------- #
# 2. 只改名字的 PUT：仍按合并后的现有图校验，不能绕过坏图
# --------------------------------------------------------------------------- #
async def _scenario_rename_only_merged(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    model_id = await _create_model(api, admin, "只改名也要校验")

    # 直接改库，模拟历史坏图（字段缺业务名称）
    bad_spec = json.dumps(
        {
            "structure": support.io_structure(
                [{"name": "qty", "type": "int", "nullable": "false"}]
            ),
            "mapping": support.io_mapping([{"name": "qty", "type": "int"}]),
        },
        ensure_ascii=False,
    )
    await _execute(
        dsn,
        "UPDATE dfc_model_node SET spec_json = %s WHERE model_id = %s AND node_id = 'n_in'",
        (bad_spec, model_id),
    )
    revision = await _revision(dsn, model_id)

    renamed = await api.put(
        f"/models/{model_id}",
        token=admin,
        body={"name": "只改名字", "expected_draft_revision": revision},
    )
    _assert_bad(renamed, "布尔值")

    # 坏图没被保存：名字没变
    rows = await _fetch_all(dsn, "SELECT name FROM dfc_model WHERE id = %s", (model_id,))
    assert rows[0]["name"] == "只改名也要校验"


def test_canvas_rename_only_still_validates_graph(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_rename_only_merged)


# --------------------------------------------------------------------------- #
# 3. 资源节点空 spec / 算子节点未配置，都不能作为草稿保存
# --------------------------------------------------------------------------- #
async def _scenario_resource_and_operator(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # 资源节点：结构合法（入口出边 = 1 + 资源数，资源只连虚拟表），但 spec 为空
    nodes = [
        _node_ok("r_start", "start", "输入订单", {"fields": []}, 40),
        _node_ok("r_res", "resource", "资源", {}, 240),
        _node_ok("r_vtable", "vtable", "虚拟表", {}, 440),
        _node_ok("r_sink", "output", "写出", _spec(), 640),
        _node_ok("r_in", "input", "接入订单", _spec(), 160),
        _node_ok("r_end", "end", "结束", {}, 820),
    ]
    edges = [
        {"id": "r_e0", "from": "r_start", "to": "r_in"},
        {"id": "r_e1", "from": "r_start", "to": "r_res"},
        {"id": "r_e2", "from": "r_in", "to": "r_vtable"},
        {"id": "r_e3", "from": "r_res", "to": "r_vtable"},
        {"id": "r_e4", "from": "r_vtable", "to": "r_sink"},
        {"id": "r_e5", "from": "r_sink", "to": "r_end"},
    ]
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "空资源引用",
            "nodes": nodes,
            "edges": edges,
        },
    )
    _assert_bad(created, "还没有选择资源")

    # 补上引用四键就合法
    nodes[1]["spec"] = {
        "resource_id": "res_demo",
        "resource_version_id": "resv_demo",
        "sha256": "0" * 64,
        "alias": "r",
    }
    nodes[0]["spec"] = {"fields": [dict(item) for item in FIELDS]}
    nodes[3]["spec"] = _spec()
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "资源引用齐全",
            "nodes": nodes,
            "edges": edges,
        },
    )
    assert created.status == 201, created.raw

    # 算子节点没有绑定：spec 里没有 operator_ref（接口契约 :919）
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"note": "分转元"}
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "未配置算子",
            "nodes": nodes,
            "edges": _edges_ok(),
        },
    )
    _assert_bad(created, "还没有选择算子和版本")


def test_canvas_resource_and_operator_ref_contract(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_resource_and_operator)


# --------------------------------------------------------------------------- #
# 4. 旧 flat op/op_version：一律 400 定位拒绝（接口契约 :915，2026-12-04 裁决）
# --------------------------------------------------------------------------- #
async def _scenario_flat_operator_keys(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    async def _create(name: str, spec: dict[str, Any]) -> Any:
        nodes = _nodes_ok()
        _node(nodes, "n_mid")["spec"] = spec
        return await api.post(
            "/models",
            token=admin,
            body={
                "workspace_id": support.TEST_WORKSPACE_ID,
                "category_id": support.TEST_CATEGORY_ID,
                "name": name,
                "nodes": nodes,
                "edges": _edges_ok(),
            },
        )

    # 只用平铺键：不再被当成「已配置算子」放行，也不提升成 operator_ref
    only_flat = await _create(
        "平铺算子键", {"note": "分转元", "op": "u.admin.op_flat", "op_version": 1}
    )
    _assert_bad(only_flat, "旧键 op")

    # 与 operator_ref 并存也拒绝：不静默只取 operator_ref，否则两份值可能指向不同版本
    coexisting = await _create(
        "平铺键与引用并存",
        {
            "operator_ref": {"op": "u.admin.op_flat", "version": 1},
            "op_version": 1,
        },
    )
    _assert_bad(coexisting, "旧键 op_version")

    # 拒绝之后没有落库：同名模型仍可创建
    created = await _create(
        "平铺算子键",
        {"operator_ref": {"op": "u.admin.op_flat", "version": 1}},
    )
    # 只校验不是 400「旧键」；算子是否存在/发布状态由别的用例覆盖
    assert "旧键" not in created.raw, created.raw


def test_canvas_flat_operator_keys_rejected(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_flat_operator_keys)
