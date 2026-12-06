"""画布 spec 契约收敛（task-34）：字段声明 / resource.spec / operator_ref 的保存校验。

依据 `docs/design/接口契约.md:914`（字段声明）、`:916`（资源引用）、`:918`（算子绑定）：

- 字段声明 `nullable` / `key` / `index` 是布尔，字符串 `"false"` 不得被当成真值；
- `default` 只接受 `{present:false}` 或 `{present:true,value:<符合声明类型的 JSON 值>}`，
  省略等同无默认，不能用裸值/空串冒充；`value:null` 仅在 `nullable=true` 时合法，
  整数/布尔不收字符串，decimal/date/datetime 沿既有类型与 C.4 codec 校验；
- 资源节点只认 `resource_id` / `resource_version_id` / `sha256` / `alias`，
  `datasource_id` / `datasource_table` / 旧键 `resource_version` 一律定位拒绝；
- 算子节点 `operator_ref` 必须同时给算子与已发布版本，
  `param_bindings` 逐项是 `{from_node,output_field}` 且接得上上游。

失败统一 400 `common.bad_param`，文案给客户看，定位到节点与字段。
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


# --------------------------------------------------------------------------- #
# 脚手架（与 test_model_canvas.py 同口径）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch: Any, routes: list[tuple]) -> None:
    import dfc.app as app_module

    merged = list(app_module.ROUTES)
    seen = {route[0] for route in merged}
    for route in routes:
        if route[0] in seen:
            continue
        seen.add(route[0])
        merged.append(route)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: Any, scenario: Any) -> None:
    _mount_routes(monkeypatch, DOMAIN_ROUTES)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-spec-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-spec-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _revision(dsn: str, model_id: str) -> int:
    rows = await _fetch_all(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert rows, f"模型 {model_id} 不存在"
    return int(rows[0]["draft_revision"])


def _node(nodes: list[dict[str, Any]], node_id: str) -> dict[str, Any]:
    for node in nodes:
        if node["id"] == node_id:
            return node
    raise AssertionError(f"测试自带节点里没有 {node_id}")


def _nodes_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """完整主干：start → input → operator → output → end（保存门禁要求各一 start/input/end）。"""
    start, feed, mid, sink, end = (
        f"{prefix}_start",
        f"{prefix}_in",
        f"{prefix}_mid",
        f"{prefix}_sink",
        f"{prefix}_end",
    )
    return [
        {
            "id": start,
            "type": "start",
            "title": "输入订单",
            "sub": "kafka: orders",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [dict(item) for item in FIELDS]},
        },
        {
            "id": feed,
            "type": "input",
            "title": "接入订单",
            "sub": "",
            "x": 160,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FIELDS]), "mapping": support.io_mapping([dict(item) for item in FIELDS])},
        },
        {
            "id": mid,
            "type": "operator",
            "title": "金额换算",
            "sub": "×100",
            "x": 240,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"note": "分转元", "operator_ref": {"op": "clean", "version": 1}},
        },
        {
            "id": sink,
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 440,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FIELDS]), "mapping": support.io_mapping([dict(item) for item in FIELDS])},
        },
        {
            "id": end,
            "type": "end",
            "title": "结束",
            "sub": "",
            "x": 620,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
    ]


def _edges_ok(prefix: str = "n") -> list[dict[str, Any]]:
    return [
        {"id": f"{prefix}_e1", "from": f"{prefix}_start", "to": f"{prefix}_in"},
        {"id": f"{prefix}_e2", "from": f"{prefix}_in", "to": f"{prefix}_mid"},
        {"id": f"{prefix}_e3", "from": f"{prefix}_mid", "to": f"{prefix}_sink"},
        {"id": f"{prefix}_e4", "from": f"{prefix}_sink", "to": f"{prefix}_end"},
    ]


def _resource_graph(prefix: str, resources: list[dict[str, Any]]) -> tuple[list, list]:
    """start → input → 虚拟表 → 输出 → 结束，外加 start → 每个资源 → 虚拟表。

    结构不变量要求「入口出边数 = 1 + 资源数」「资源出边只连虚拟表」「资源入边只来自
    入口」，这样布置才能让用例撞到资源 spec 的语义校验而不是结构错误；保存门禁另要求
    恰一个 input/end，故主干补了 input 与 end。
    """
    nodes: list[dict[str, Any]] = [
        {
            "id": f"{prefix}_start",
            "type": "start",
            "title": "入口",
            "sub": "",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [dict(item) for item in FIELDS]},
        },
        {
            "id": f"{prefix}_in",
            "type": "input",
            "title": "接入",
            "sub": "",
            "x": 160,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FIELDS]), "mapping": support.io_mapping([dict(item) for item in FIELDS])},
        },
    ]
    edges: list[dict[str, Any]] = [
        {"id": f"{prefix}_e0", "from": f"{prefix}_start", "to": f"{prefix}_in"},
        {"id": f"{prefix}_ei", "from": f"{prefix}_in", "to": f"{prefix}_vtable"},
    ]
    for index, resource in enumerate(resources, start=1):
        nodes.append(
            {
                "id": f"{prefix}_r{index}",
                "type": "resource",
                "title": f"资源{index}",
                "sub": "",
                "x": 40 + 200 * index,
                "y": 200,
                "w": 120,
                "h": 60,
                "spec": dict(resource),
            }
        )
        edges.append(
            {"id": f"{prefix}_er{index}", "from": f"{prefix}_start", "to": f"{prefix}_r{index}"}
        )
        edges.append(
            {"id": f"{prefix}_ev{index}", "from": f"{prefix}_r{index}", "to": f"{prefix}_vtable"}
        )
    nodes.append(
        {
            "id": f"{prefix}_vtable",
            "type": "vtable",
            "title": "虚拟表",
            "sub": "",
            "x": 40 + 200 * (len(resources) + 1),
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        }
    )
    nodes.append(
        {
            "id": f"{prefix}_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 40 + 200 * (len(resources) + 2),
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FIELDS]), "mapping": support.io_mapping([dict(item) for item in FIELDS])},
        }
    )
    edges.append(
        {"id": f"{prefix}_e2", "from": f"{prefix}_vtable", "to": f"{prefix}_sink"}
    )
    nodes.append(
        {
            "id": f"{prefix}_end",
            "type": "end",
            "title": "结束",
            "sub": "",
            "x": 40 + 200 * (len(resources) + 3),
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        }
    )
    edges.append({"id": f"{prefix}_e3", "from": f"{prefix}_sink", "to": f"{prefix}_end"})
    return nodes, edges


def _put_graph(api: support.Api, token: str, model_id: str, revision: int, nodes, edges):
    return api.put(
        f"/models/{model_id}",
        token=token,
        body={"expected_draft_revision": revision, "nodes": nodes, "edges": edges},
    )


def _assert_bad(response: support.Response, *needles: str) -> None:
    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.raw
    message = response.message or ""
    for needle in needles:
        assert needle in message, f"提示里应包含「{needle}」，实际是：{message}"
    # §5：客户可见文案不出现请求字段名与 HTTP 码
    for banned in ("nodes", "edges", "param_bindings", "400", "common."):
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"


async def _new_operator(dsn: str, op: str, display: str, version: int, params: dict) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at,"
        " workspace_id, category_id) SELECT %s, u.id, %s, %s, now(), 'ws_test', 'cat_test'"
        " FROM dfc_user u WHERE u.account = 'admin'",
        (op, display, version),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json,"
        " doc, code, code_sha256, status, test_report, created_at, output_schema,"
        " input_schema, io_schema_sha256)"
        " VALUES (%s, %s, 'value', 'one_to_one', %s, '', '', '', 'published',"
        " '{\"reports\": {}}'::jsonb, now(), '{\"fields\": []}'::jsonb,"
        " '{\"fields\": []}'::jsonb, NULL)",
        (op, version, json.dumps(params, ensure_ascii=False)),
    )


# --------------------------------------------------------------------------- #
# 1. 字段声明：nullable / key / index 必须是布尔，default 只能是 present/value
# --------------------------------------------------------------------------- #
async def _scenario_field_decl(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "字段声明契约",
            "desc": "字段属性与默认值的保存校验",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]

    def graph_with(field: dict[str, Any]) -> tuple[list, list]:
        nodes = _nodes_ok()
        # 契约 :915 起业务名称必填；这里只补默认值，让每个用例仍然只撞它想验的那一处。
        declaration: dict[str, Any] = {"business_name": "测试字段"}
        declaration.update(field)
        _node(nodes, "n_start")["spec"]["fields"] = [declaration]
        return nodes, _edges_ok()

    rejected = [
        ({"name": "qty", "type": "int", "nullable": "false"}, "可空性"),
        ({"name": "qty", "type": "int", "key": "false"}, "业务主键"),
        ({"name": "qty", "type": "int", "index": "false"}, "关联索引"),
        ({"name": "qty", "type": "int", "default": "1"}, "默认值"),
        ({"name": "qty", "type": "int", "default": {"present": True}}, "默认值"),
        ({"name": "qty", "type": "int", "default": {"present": "false"}}, "默认值"),
        ({"name": "qty", "type": "int", "default": {"present": True, "value": "5"}}, "整数"),
        (
            {"name": "qty", "type": "int", "nullable": False, "default": {"present": True, "value": None}},
            "不可为空",
        ),
        (
            {"name": "price", "type": "decimal", "default": {"present": True, "value": 12.5}},
            "精度",
        ),
        (
            {"name": "day", "type": "date", "default": {"present": True, "value": "2024/01/02"}},
            "日期",
        ),
        ({"name": "qty", "type": "int", "business_name": ""}, "业务名称"),
        ({"name": "qty", "type": "int", "codec": "raw"}, "编码方式"),
        ({"name": "", "type": "int"}, "名称"),
        ({"name": "qty", "type": "money"}, "数据类型"),
        ({"name": "qty", "type": "bool", "default": {"present": True, "value": "true"}}, "默认值"),
    ]
    for field, needle in rejected:
        nodes, edges = graph_with(field)
        response = await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)
        _assert_bad(response, needle)

    # 缺省 / {present:false} / {present:true,value} 三态都能存；null 只有可空字段能取
    accepted = [
        {"name": "qty", "type": "int"},
        {"name": "qty", "type": "int", "default": {"present": False}},
        {"name": "qty", "type": "int", "default": {"present": True, "value": 5}},
        {"name": "qty", "type": "int", "nullable": True, "default": {"present": True, "value": None}},
        {"name": "price", "type": "decimal", "default": {"present": True, "value": "12.50"}},
        {"name": "day", "type": "date", "default": {"present": True, "value": "2024-01-02"}},
        {
            "name": "at",
            "type": "datetime",
            "default": {"present": True, "value": "2024-01-01T00:00:00.000000"},
        },
        {"name": "ok", "type": "bool", "key": True, "index": True, "business_name": "是否有效"},
    ]
    for field in accepted:
        nodes, edges = graph_with(field)
        response = await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)
        assert response.status == 200, (field, response.raw)

    # vtable 的列声明与 input/output 的字段声明同一套校验
    nodes: list[dict[str, Any]] = [
        dict(node) for node in _resource_graph("v", [])[0]
    ]
    _node(nodes, "v_vtable")["spec"] = {"columns": [{"name": "qty", "business_name": "数量", "type": "int", "key": "false"}]}
    response = await _put_graph(
        api, admin, model_id, await _revision(dsn, model_id), nodes, _resource_graph("v", [])[1]
    )
    _assert_bad(response, "业务主键")


# --------------------------------------------------------------------------- #
# 2. 资源节点：只认 resource_id / resource_version_id / sha256 / alias
# --------------------------------------------------------------------------- #
async def _scenario_resource_spec(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "资源引用契约",
            "desc": "资源节点 spec 的保存校验",
            "nodes": _resource_graph("g", [])[0],
            "edges": _resource_graph("g", [])[1],
        },
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]

    async def put(resources: list[dict[str, Any]]):
        nodes, edges = _resource_graph("g", resources)
        return await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)

    # 直接拿数据源表当来源、旧键、缺版本、空别名、类别乱填都被定位拒绝
    cases = [
        ({"resource_id": "res_1", "datasource_id": "ds_1"}, "物化为资源"),
        ({"resource_id": "res_1", "datasource_table": "orders"}, "物化为资源"),
        ({"resource_id": "res_1", "resource_version": "v3"}, "旧键"),
        ({"resource_id": "res_1"}, "资源版本"),
        ({"resource_id": "res_1", "resource_version_id": "rv_1", "alias": ""}, "别名"),
        (
            {"resource_id": "res_1", "resource_version_id": "rv_1", "resource_kind": "table"},
            "旧键",
        ),
    ]
    for resource, needle in cases:
        response = await put([dict(resource)])
        _assert_bad(response, needle)

    # 同层别名不能重名
    response = await put(
        [
            {
                "resource_id": "res_1",
                "resource_version_id": "rv_1",
                "sha256": "9" * 64,
                "alias": "订单",
            },
            {
                "resource_id": "res_2",
                "resource_version_id": "rv_2",
                "sha256": "9" * 64,
                "alias": "订单",
            },
        ]
    )
    _assert_bad(response, "重复")

    # resource_kind 是旧标签：即使值合法、与当前四键并存也拒绝（契约 :913）
    response = await put(
        [
            {
                "resource_id": "res_1",
                "resource_version_id": "rv_1",
                "alias": "订单",
                "resource_kind": "datasource",
            }
        ]
    )
    _assert_bad(response, "旧键 resource_kind")

    # 契约 :919（2026-12-05）：资源四键不可省 sha256，服务端比对后持久化权威值
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by,"
        " created_at, current_version_id, workspace_id, category_id)"
        " SELECT 'res_1', '订单资源', 'upload', 1, u.id, now(), NULL, 'ws_test', 'cat_test'"
        " FROM dfc_user u WHERE u.account = 'admin'",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_at)"
        " VALUES ('rv_9', 'res_1', 1, %s, %s, 3, 2, %s, now())",
        (b"\x00", "9" * 64, json.dumps(["order_id", "amount"])),
    )
    # 少了摘要就没有东西可比对，保存就要拦下
    response = await put(
        [{"resource_id": "res_1", "resource_version_id": "rv_9", "alias": "订单"}]
    )
    _assert_bad(response, "sha256")

    # 摘要和所选版本不一致：说明选版本后资源又变了，不能写进画布
    response = await put(
        [
            {
                "resource_id": "res_1",
                "resource_version_id": "rv_9",
                "sha256": "0" * 64,
                "alias": "订单",
            }
        ]
    )
    _assert_bad(response, "不一致")

    response = await put(
        [
            {
                "resource_id": "res_1",
                "resource_version_id": "rv_9",
                "sha256": "9" * 64,
                "alias": "订单",
            }
        ]
    )
    assert response.status == 200, response.raw
    rows = await _fetch_all(
        dsn,
        "SELECT spec_json FROM dfc_model_node WHERE model_id = %s AND node_id = 'g_r1'",
        (model_id,),
    )
    assert rows, "资源节点应该已经落库"
    stored = json.loads(rows[0]["spec_json"])
    assert stored.get("sha256") == "9" * 64, stored


# --------------------------------------------------------------------------- #
# 3. 算子节点：operator_ref 必须带版本，param_bindings 逐项接得上上游
# --------------------------------------------------------------------------- #
async def _scenario_operator_ref(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _new_operator(
        dsn, "u.admin.op_contract", "契约算子", 1, {"factor": {"type": "int", "required": True}}
    )
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "算子引用契约",
            "desc": "算子引用与参数绑定的保存校验",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]

    def graph_with(spec: dict[str, Any]) -> tuple[list, list]:
        nodes = _nodes_ok()
        _node(nodes, "n_mid")["spec"] = dict(spec)
        return nodes, _edges_ok()

    # 契约形状能存
    nodes, edges = graph_with(
        {
            "operator_ref": {"op": "u.admin.op_contract", "version": 1},
            "param_bindings": {"factor": {"from_node": "n_start", "output_field": "qty"}},
        }
    )
    response = await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)
    assert response.status == 200, response.raw

    # 缺版本、版本不是正整数
    for spec in (
        {"operator_ref": {"op": "u.admin.op_contract"}},
        {"operator_ref": {"op": "u.admin.op_contract", "version": "一"}},
    ):
        nodes, edges = graph_with(spec)
        response = await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)
        _assert_bad(response, "版本")

    # 绑定形状不对 / 来源节点不在画布上 / 字段类型对不上
    bad_bindings = [
        ({"operator_ref": {"op": "u.admin.op_contract", "version": 1}, "param_bindings": ["factor"]}, "格式"),
        (
            {
                "operator_ref": {"op": "u.admin.op_contract", "version": 1},
                "param_bindings": {"factor": {"from_node": "n_nowhere", "output_field": "qty"}},
            },
            "不在画布上",
        ),
        (
            {
                "operator_ref": {"op": "u.admin.op_contract", "version": 1},
                "param_bindings": {"factor": {"from_node": "n_start", "output_field": "order_id"}},
            },
            "类型",
        ),
        (
            {
                "operator_ref": {"op": "u.admin.op_contract", "version": 1},
                "param_bindings": {"nope": {"from_node": "n_start", "output_field": "qty"}},
            },
            "声明",
        ),
    ]
    for spec, needle in bad_bindings:
        nodes, edges = graph_with(spec)
        response = await _put_graph(api, admin, model_id, await _revision(dsn, model_id), nodes, edges)
        _assert_bad(response, needle)


def test_field_declaration_contract_on_save(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_field_decl)


def test_resource_spec_contract_on_save(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_resource_spec)


def test_operator_ref_contract_on_save(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_operator_ref)
