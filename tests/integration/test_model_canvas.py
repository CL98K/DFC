"""画布可编辑（D-126）的接口落点：保存整张图、图语义校验（D-127）、单节点试算（D-128）。

- 保存/新建时即时校验图语义：算子必须存在且用已发布版本、参数绑定要接得上、
  连线端口对得上、不能成环。失败是 400 `common.bad_param`，文案给客户看。
- 发布门禁的「画布结构」检查要把图语义问题并进去，但不新增检查项。
- 单节点试算绑了算子的节点要在隔离沙箱里真执行；环境不具备就 503
  `common.not_ready` 说明原因，不拿样例数据冒充结果。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support
from dfc.common import jsonx, timeutil
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_preview as preview_handlers
from dfc.web.handlers.ext import model_publish as publish_handlers
from dfc.web.handlers.ext import model_versions as versions_handlers
from dfc.web.handlers.ext import publication as publication_handlers


DOMAIN_ROUTES = (
    list(model_handlers.ROUTES)
    + list(publish_handlers.ROUTES)
    + list(versions_handlers.ROUTES)
    + list(preview_handlers.ROUTES)
)
# 只挂 /validate，避免与 publish 路由重复注册
VALIDATE_ROUTES = [route for route in publication_handlers.ROUTES if "/validate" in route[0]]

FIELDS = [
    {"name": "order_id", "business_name": "订单号", "type": "string"},
    {"name": "amount", "business_name": "金额", "type": "float"},
    {"name": "qty", "business_name": "数量", "type": "int"},
]
SAMPLES = [
    {"order_id": "o-1", "amount": 10.5, "qty": 2},
    {"order_id": "o-2", "amount": 20, "qty": 3},
    {"order_id": "o-3", "amount": 5.25, "qty": 5},
]


# --------------------------------------------------------------------------- #
# 脚手架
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


def _run(api_db: str, monkeypatch: Any, scenario: Any, *, extra_routes: list[tuple] = ()) -> None:
    _mount_routes(monkeypatch, list(DOMAIN_ROUTES) + list(extra_routes))

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-canvas-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-canvas-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _revision(dsn: str, model_id: str) -> int:
    rows = await _fetch_all(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert rows, f"模型 {model_id} 不存在"
    return int(rows[0]["draft_revision"])


def _nodes_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """一条能过**保存门禁**的完整主干：start → input → operator → output → end。

    保存（POST/PUT 合并/restore）就要求 start/input/end 各一个、output 至少一个
    （契约 :912），半成品图不再允许落库，所以这里必须是完整主干。
    """
    start, mid, sink = f"{prefix}_start", f"{prefix}_mid", f"{prefix}_sink"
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
            "spec": {
                "fields": [dict(item) for item in FIELDS],
                "samples": [dict(item) for item in SAMPLES],
            },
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
            # 输入节点只声明入口结构与测试样例，不配数据源/表名/SQL（架构 :508）
            "spec": {"structure": support.io_structure([dict(item) for item in FIELDS]), "mapping": support.io_mapping([dict(item) for item in FIELDS]), "samples": [dict(item) for item in SAMPLES]},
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
            "id": f"{prefix}_end",
            "type": "end",
            "title": "终点",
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


def _publish_nodes_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """能过**发布门禁**的完整画布：与保存夹具同形（start → input → operator → output → end）。

    保存与发布现在都要求完整主干（契约 :912；架构 :498-511），发布只需在这张图上再验
    算子已发布、字段/样例已就绪，所以两者可以共用一套夹具。
    """
    return _nodes_ok(prefix)


def _publish_edges_ok(prefix: str = "n") -> list[dict[str, Any]]:
    return _edges_ok(prefix)


def _node(nodes: list[dict[str, Any]], node_id: str) -> dict[str, Any]:
    for node in nodes:
        if node["id"] == node_id:
            return node
    raise AssertionError(f"测试自带节点里没有 {node_id}")


async def _seed(
    dsn: str,
    model_id: str,
    *,
    owner: str = "admin",
    name: str | None = None,
    status: str = "draft",
    draft_revision: int = 1,
    version: str = "v1",
    desc: str = "把订单金额换算成元",
    nodes: list[dict[str, Any]] | None = None,
    edges: list[dict[str, Any]] | None = None,
    workspace_id: str = "ws_test",
) -> None:
    stamp = timeutil.fmt()
    # 同一业务空间里模型名唯一，种子默认名要带上模型编号
    name = name or f"画布模型-{model_id}"
    db = Database(dsn, name="dfc-test-canvas-seed", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner,"
                " descr, created_at, updated_at, workspace_id, category_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'cat_test')",
                (
                    model_id,
                    name,
                    version,
                    draft_revision,
                    status,
                    owner,
                    desc,
                    stamp,
                    stamp,
                    workspace_id,
                ),
            )
            for node in nodes or []:
                await conn.execute(
                    "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub,"
                    " x, y, w, h, spec_json) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        model_id,
                        node["id"],
                        node["type"],
                        node.get("title", ""),
                        node.get("sub", ""),
                        float(node.get("x", 0)),
                        float(node.get("y", 0)),
                        float(node.get("w", 120)),
                        float(node.get("h", 60)),
                        json.dumps(node.get("spec") or {}, ensure_ascii=False),
                    ),
                )
            for edge in edges or []:
                await conn.execute(
                    "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
                    " VALUES (%s, %s, %s, %s, %s)",
                    (model_id, edge["id"], edge["from"], edge["to"], edge.get("label", "")),
                )
    finally:
        await db.close()


async def _new_operator(dsn: str, op: str, display: str, versions: list[dict[str, Any]]) -> None:
    """造一个已发布算子。

    每个版本可以带 `code`（真实可执行、与 `form='value'` 对应的入口函数）与
    `output_schema`：试算要在沙箱里真跑一遍，没有代码的版本必然 fail-closed，
    所以「能跑通」的用例必须在这里把代码写进 `dfc_operator_version.code`。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at, workspace_id,"
        " category_id) SELECT %s, u.id, %s, %s, now(), 'ws_test', 'cat_test'"
        " FROM dfc_user u WHERE u.account = 'admin'",
        (op, display, max(int(item["version"]) for item in versions)),
    )
    for item in versions:
        # 上一次跑留在 DATA_DIR 里的落盘副本会让试算走「文件已存在就不重写」的分支，
        # 盖掉这次写进库里的代码（测试库每例都 TRUNCATE，文件却还在）；先清掉它。
        stale = operator_service.op_dir(op, int(item["version"])) / "operator.py"
        if stale.exists():
            stale.unlink()
        await _execute(
            dsn,
            # 0090 起 input_schema/output_schema 无 DEFAULT，夹具显式给三列；
            # 显式 {"fields": []} 是合法空声明，io_schema_sha256 留 NULL 表示历史摘要未确认。
            "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json,"
            " doc, code, code_sha256, status, test_report, created_at, output_schema,"
            " input_schema, io_schema_sha256)"
            " VALUES (%s, %s, 'value', 'one_to_one', %s, '', %s, '', %s,"
            " '{\"reports\": {}}'::jsonb, now(), %s::jsonb, '{\"fields\": []}'::jsonb, NULL)",
            (
                op,
                int(item["version"]),
                json.dumps(item.get("params") or {}, ensure_ascii=False),
                str(item.get("code") or ""),
                item["status"],
                json.dumps(item.get("output_schema") or {"fields": []}, ensure_ascii=False),
            ),
        )


def _put_graph(api: support.Api, token: str, model_id: str, revision: int, nodes, edges):
    return api.put(
        f"/models/{model_id}",
        token=token,
        body={"expected_draft_revision": revision, "nodes": nodes, "edges": edges},
    )


def _assert_invalid_graph(response: support.Response, *needles: str) -> None:
    """结构形状错（环/重复线等）→ 400 `model.invalid_graph`（契约 :1752）。"""
    assert response.status == 400, response.raw
    assert response.err == "model.invalid_graph", response.raw
    message = response.message or ""
    for needle in needles:
        assert needle in message, f"提示里应包含「{needle}」，实际是：{message}"
    # §5：客户可见文案不出现请求字段名与 HTTP 码
    for banned in ("nodes", "edges", "param_bindings", "400", "common."):
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"


def _assert_bad_graph(response: support.Response, *needles: str) -> None:
    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.raw
    message = response.message or ""
    for needle in needles:
        assert needle in message, f"提示里应包含「{needle}」，实际是：{message}"
    # §5：客户可见文案不出现请求字段名与 HTTP 码
    for banned in ("nodes", "edges", "param_bindings", "400", "common."):
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"


# --------------------------------------------------------------------------- #
# 1. 保存/新建时的图语义校验（D-127）
# --------------------------------------------------------------------------- #
async def _scenario_save_semantics(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "图语义校验",
            "desc": "保存草稿就要拦住不成立的图",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]
    assert created.data["draft_revision"] == 1

    # 成环
    cyclic = [
        {"id": "e1", "from": "n_start", "to": "n_mid"},
        {"id": "e2", "from": "n_mid", "to": "n_start"},
    ]
    bad = await _put_graph(api, admin, model_id, 1, _nodes_ok(), cyclic)
    _assert_bad_graph(bad, "环")

    # 自环
    self_loop = [{"id": "e1", "from": "n_start", "to": "n_start"}]
    bad = await _put_graph(api, admin, model_id, 1, _nodes_ok(), self_loop)
    _assert_bad_graph(bad, "连到了它自己")

    # 重复连线（重复的那两根不放在 start 上：D-180 的「start 出边数 = 1 + 资源数」
    # 会先被结构检查命中，这里要断的是「两根一样的线」）
    doubled = [
        {"id": "e1", "from": "n_start", "to": "n_mid"},
        {"id": "e2", "from": "n_mid", "to": "n_sink"},
        {"id": "e3", "from": "n_mid", "to": "n_sink"},
    ]
    bad = await _put_graph(api, admin, model_id, 1, _nodes_ok(), doubled)
    _assert_bad_graph(bad, "两根一样的线")

    # 算子根本不存在
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"note": "分转元", "operator_ref": {"op": "u.admin.op_missing", "version": 1}}
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "没有第 1 版")

    # 钉了版本但那一版还没发布 / 已发布那一版能用
    await _new_operator(
        dsn,
        "u.admin.op_sem",
        "语义算子",
        [
            {"version": 1, "status": "draft", "params": {"factor": {"type": "int"}}},
            {
                "version": 2,
                "status": "published",
                "params": {
                    "factor": {"type": "int", "required": True},
                    "scale": {"type": "float"},
                },
            },
        ],
    )
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"operator_ref": {"op": "u.admin.op_sem", "version": 1}}
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "第 1 版还没有发布")

    # 参数绑到了下游节点
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {"factor": {"from_node": "n_sink", "output_field": "order_id"}},
    }
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "不在它的上游")

    # 绑定的字段在上游输出里没有
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {"factor": {"from_node": "n_start", "output_field": "no_such"}},
    }
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "输出里不存在")

    # 类型对不上：整数参数接了文本字段
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {"factor": {"from_node": "n_start", "output_field": "order_id"}},
    }
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "整数", "文本")

    # 卡片没声明的参数
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {"risk": {"from_node": "n_start", "output_field": "qty"}},
    }
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "不在算子的参数声明里")

    # 必填参数没绑
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"operator_ref": {"op": "u.admin.op_sem", "version": 2}}
    bad = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    _assert_bad_graph(bad, "必填参数 factor 还没有绑定来源")

    # 连线的端口在算子节点的分支声明里不存在（分支端口由 spec.branches 表达，
    # 不依赖节点类型；D-180 后 router 已并入 operator，见迁移 0069）
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["type"] = "operator"
    _node(nodes, "n_mid")["spec"] = {"branches": [{"to": "big"}]}
    bad_edges = [
        {"id": "e1", "from": "n_start", "to": "n_mid", "label": "big"},
        {"id": "e2", "from": "n_mid", "to": "n_sink", "label": "small"},
    ]
    bad = await _put_graph(api, admin, model_id, 1, nodes, bad_edges)
    _assert_bad_graph(bad, "没有名为「small」的分支")

    # 全部失败都不能改动草稿版本
    assert await _revision(dsn, model_id) == 1, "校验失败不应写库"

    # 合法的图：算子已发布、参数都接得上、类型兼容
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {
            "factor": {"from_node": "n_start", "output_field": "qty"},
            "scale": {"from_node": "n_start", "output_field": "amount"},
        },
    }
    saved = await _put_graph(api, admin, model_id, 1, nodes, _edges_ok())
    assert saved.status == 200, saved.raw
    assert saved.data["draft_revision"] == 2
    assert len(saved.data["nodes"]) == 5 and len(saved.data["edges"]) == 4

    # 契约形状的算子引用（spec.operator_ref）也要能过保存校验：前端按这个形状写
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {
        "operator_ref": {"op": "u.admin.op_sem", "version": 2},
        "param_bindings": {
            "factor": {"from_node": "n_start", "output_field": "qty"},
            "scale": {"from_node": "n_start", "output_field": "amount"},
        },
    }
    pinned_ref = await _put_graph(api, admin, model_id, 2, nodes, _edges_ok())
    assert pinned_ref.status == 200, pinned_ref.raw
    assert pinned_ref.data["draft_revision"] == 3
    assert _node(pinned_ref.data["nodes"], "n_mid")["spec"]["operator_ref"] == {
        "op": "u.admin.op_sem",
        "version": 2,
    }

    # 只改名字的保存不因为图上的历史问题被挡住（D-127 的取舍）
    renamed = await api.put(
        "/models/" + model_id, token=admin, body={"expected_draft_revision": 3, "name": "图语义校验改名"}
    )
    assert renamed.status == 200, renamed.raw
    assert renamed.data["name"] == "图语义校验改名"


def test_model_graph_semantics_on_save(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_save_semantics)


# --------------------------------------------------------------------------- #
# 2. 发布门禁：图语义问题并入既有的「画布结构」检查（D-127）
# --------------------------------------------------------------------------- #
async def _scenario_validate_merges_semantics(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # 画布本身必须先过发布门禁（start/input/end 各一个），否则「画布结构」这一项会先
    # 报「缺 input」，把这里真正要测的图语义问题挤掉。
    nodes = _publish_nodes_ok()
    # 形态合法（一个 start、一个 sink、都有边、无环），但参数绑到了下游
    _node(nodes, "n_mid")["spec"] = {
        "param_bindings": {"factor": {"from_node": "n_sink", "output_field": "order_id"}}
    }
    await _seed(dsn, "mdl_sem", nodes=nodes, edges=_publish_edges_ok())

    result = await api.post(
        "/models/mdl_sem/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1}
    )
    assert result.status == 200, result.raw
    data = result.data
    assert set(data) == {"ok", "revision", "checks", "resource_version_refs"}
    assert data["ok"] is False
    assert data["revision"] == 1
    assert [check["name"] for check in data["checks"]] == ["画布结构", "算子版本", "在途构建"]
    for check in data["checks"]:
        assert set(check) == {"name", "ok", "code", "detail"}
    canvas = data["checks"][0]
    assert canvas["ok"] is False
    assert "不在它的上游" in canvas["detail"], canvas["detail"]

    # 校验本身不写库
    assert await _revision(dsn, "mdl_sem") == 1

    stale = await api.post(
        "/models/mdl_sem/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 99}
    )
    assert stale.status == 409, stale.raw


def test_model_validate_merges_graph_semantics(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_validate_merges_semantics, extra_routes=VALIDATE_ROUTES)


# --------------------------------------------------------------------------- #
# 3. 单节点试算（D-128）：真执行，或 fail-closed
# --------------------------------------------------------------------------- #
# 试算是在隔离沙箱里**真跑**用户代码，所以这里给一份真的能跑的算子代码：
# `form='value'` 对应入口 `def value(row, params)`，按上游样例行里的 amount 换算。
PREVIEW_OPERATOR_CODE = (
    "def value(row, params):\n"
    "    factor = float(params.get('factor') or 100)\n"
    "    return {'amount': float(row['amount']) * factor}\n"
)
PREVIEW_OPERATOR_OUTPUT_SCHEMA = {"fields": [{"name": "amount", "type": "float"}]}


async def _scenario_preview_operator(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # 平台内置算子跑不进隔离沙箱，明确说明不支持，不拿样例顶替
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"operator_ref": {"op": "direct"}, "note": "内置算子"}
    await _seed(dsn, "mdl_prev_builtin", nodes=nodes, edges=_edges_ok())
    builtin = await api.post(
        "/models/mdl_prev_builtin/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid"}
    )
    assert builtin.status == 503, builtin.raw
    assert builtin.err == "common.not_ready"
    assert "内置算子" in (builtin.message or "")

    # 旧 flat `op` 不再被当作算子绑定：试算按 400 定位拒绝，不回显样例冒充执行
    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"op": "direct", "note": "旧平铺键"}
    await _seed(dsn, "mdl_prev_flat", nodes=nodes, edges=_edges_ok())
    flat = await api.post(
        "/models/mdl_prev_flat/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid"}
    )
    assert flat.status == 400, flat.raw
    assert flat.err == "common.bad_param"
    assert "旧键 op" in (flat.message or "")

    # 自己发布的算子：环境允许就在沙箱里真跑，不允许就 fail-closed
    await _new_operator(
        dsn,
        "u.admin.op_prev",
        "试算算子",
        [
            {
                "version": 1,
                "status": "published",
                "params": {},
                "code": PREVIEW_OPERATOR_CODE,
                "output_schema": PREVIEW_OPERATOR_OUTPUT_SCHEMA,
            }
        ],
    )
    nodes = _nodes_ok(prefix="p")
    _node(nodes, "p_mid")["spec"] = {"operator_ref": {"op": "u.admin.op_prev", "version": 1}}
    await _seed(dsn, "mdl_prev_op", nodes=nodes, edges=_edges_ok("p"))

    from dfc.services.operator import sandbox

    preview = await api.post(
        "/models/mdl_prev_op/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "p_mid"}
    )
    if sandbox.sandbox_available():
        assert preview.status == 200, preview.raw
        assert set(preview.data) == {"node_id", "node_title", "columns", "rows", "total", "ms"}
        assert preview.data["node_id"] == "p_mid"
        assert preview.data["node_title"] == "金额换算"
        # 列取算子声明的输出字段，不是样例表的列
        assert [column["name"] for column in preview.data["columns"]] == ["amount"]
        assert preview.data["columns"][0]["type"] == "float"
        # 真跑出来的行：上游三条样例各按算子代码乘 100（`factor` 的默认值）
        assert preview.data["rows"] == [[1050.0], [2000.0], [525.0]]
        assert preview.data["total"] == 3
        assert isinstance(preview.data["ms"], int)
    else:
        assert preview.status == 503, preview.raw
        assert preview.err == "common.not_ready"
        assert preview.message == sandbox.unavailable_detail()

    # 没绑算子的节点仍然回显样例数据（原来那条路不能退化）
    plain = await api.post(
        "/models/mdl_prev_op/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "p_start"}
    )
    assert plain.status == 200, plain.raw
    assert set(plain.data) == {"node_id", "node_title", "columns", "rows", "total", "ms"}
    assert plain.data["total"] == 3
    assert [column["name"] for column in plain.data["columns"]] == ["order_id", "amount", "qty"]

    # 试算纯计算，不改草稿版本
    assert await _revision(dsn, "mdl_prev_op") == 1


def test_model_preview_runs_operator_or_fails_closed(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_preview_operator)


async def _scenario_preview_operator_without_entry(api: support.Api, dsn: str) -> None:
    """算子代码没有入口函数时也必须 fail-closed：503 + 给人看的中文，不拿样例顶替。"""
    admin = await api.ready_token()

    await _new_operator(
        dsn,
        "u.admin.op_noentry",
        "缺入口算子",
        [{"version": 1, "status": "published", "params": {}, "code": "VALUE = 1\n"}],
    )
    nodes = _nodes_ok(prefix="b")
    _node(nodes, "b_mid")["spec"] = {"operator_ref": {"op": "u.admin.op_noentry", "version": 1}}
    await _seed(dsn, "mdl_prev_noentry", nodes=nodes, edges=_edges_ok("b"))

    from dfc.services.operator import sandbox

    response = await api.post(
        "/models/mdl_prev_noentry/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "b_mid"}
    )

    assert response.status == 503, response.raw
    assert response.err == "common.not_ready"
    message = response.message or ""
    if sandbox.sandbox_available():
        # 真跑过一遍才知道缺入口：原因要落到「入口函数」上，而不是笼统的超时/参数错
        assert "试算没有跑通" in message, message
        assert "入口函数" in message, message
    else:
        assert message == sandbox.unavailable_detail()
    # 客户可见文案：中文、可行动，不漏异常类/路径/内部码
    assert any("\u4e00" <= char <= "\u9fff" for char in message), message
    for banned in ("Traceback", "operator.py", "common.not_ready", "ZeroDivisionError"):
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"

    # 试算失败不动草稿版本
    assert await _revision(dsn, "mdl_prev_noentry") == 1


def test_model_preview_fails_closed_without_entry(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_preview_operator_without_entry)


# --------------------------------------------------------------------------- #
# 4. 新建时不合法同样被拦住（创建期也走同一套语义校验）
# --------------------------------------------------------------------------- #
async def _scenario_create_rejects_bad_graph(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    nodes = _nodes_ok()
    _node(nodes, "n_mid")["spec"] = {"op": "u.admin.op_nobody"}
    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "坏图不该建出来", "nodes": nodes, "edges": _edges_ok()},
    )
    _assert_bad_graph(created, "算子")

    # 自环是语义问题（`_graph_semantics_problems` 报「连到了它自己」）→ common.bad_param；
    # 不能把自环挂在算子上：算子「2 条 stream 入边」的结构规则会先命中 model.invalid_graph。
    self_loop = _edges_ok() + [{"id": "n_self", "from": "n_end", "to": "n_end"}]
    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "坏图不该建出来 2", "nodes": _nodes_ok(), "edges": self_loop},
    )
    _assert_bad_graph(created, "环", "连到了它自己")

    # 空图仍然允许（画布刚建出来是空的）
    empty = await api.post(
        "/models", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "空画布模型", "nodes": [], "edges": []}
    )
    assert empty.status == 201, empty.raw
    assert empty.data["nodes"] == [] and empty.data["edges"] == []


def test_model_create_rejects_bad_graph(api_db: str, monkeypatch: Any) -> None:
    _run(api_db, monkeypatch, _scenario_create_rejects_bad_graph)


# --------------------------------------------------------------------------- #
# 5. 必需节点门禁：POST / PUT 合并 / restore 三条保存路径口径一致（契约 :912）
# --------------------------------------------------------------------------- #
def _snapshot_graph(*, with_end: bool = True) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """restore 用的快照图：start → input → output（不挂算子，省掉算子依赖）。

    `with_end=False` 少画终点：restore 就该和 POST/PUT 一样拒绝，而不是把半成品图
    复制成新草稿。
    """
    nodes: list[dict[str, Any]] = [
        {
            "node_id": "r_start",
            "node_type": "start",
            "title": "入口",
            "sub": "",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [dict(item) for item in FIELDS]},
        },
        {
            "node_id": "r_in",
            "node_type": "input",
            "title": "接入",
            "sub": "",
            "x": 160,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {
                "structure": support.io_structure([dict(item) for item in FIELDS]),
                "mapping": support.io_mapping([dict(item) for item in FIELDS]),
            },
        },
        {
            "node_id": "r_sink",
            "node_type": "output",
            "title": "写出",
            "sub": "",
            "x": 440,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {
                "structure": support.io_structure([dict(item) for item in FIELDS]),
                "mapping": support.io_mapping([dict(item) for item in FIELDS]),
            },
        },
    ]
    edges: list[dict[str, Any]] = [
        {"edge_id": "r_e1", "from_node": "r_start", "to_node": "r_in", "label": ""},
        {"edge_id": "r_e2", "from_node": "r_in", "to_node": "r_sink", "label": ""},
    ]
    if with_end:
        nodes.append(
            {
                "node_id": "r_end",
                "node_type": "end",
                "title": "终点",
                "sub": "",
                "x": 620,
                "y": 80,
                "w": 120,
                "h": 60,
                "spec": {},
            }
        )
        edges.append({"edge_id": "r_e3", "from_node": "r_sink", "to_node": "r_end", "label": ""})
    return nodes, edges


def _snapshot_json(model_id: str, nodes, edges, *, name: str, revision: int = 1) -> dict[str, Any]:
    """按 `gate._build_model_snapshot` 的形状手搓快照（schema_version=1）。"""
    return {
        "schema_version": 1,
        "workspace_id": support.TEST_WORKSPACE_ID,
        "asset_kind": "model",
        "asset_id": model_id,
        "version": "v1",
        "source_draft_revision": revision,
        "header": {"name": name, "desc": ""},
        "settings_snapshot": {},
        "layout": {
            "nodes": [
                {
                    "node_id": node["node_id"],
                    "x": node["x"],
                    "y": node["y"],
                    "w": node["w"],
                    "h": node["h"],
                }
                for node in nodes
            ]
        },
        "nodes": [
            {
                "node_id": node["node_id"],
                "node_type": node["node_type"],
                "title": node["title"],
                "sub": node["sub"],
                "spec": node["spec"],
            }
            for node in nodes
        ],
        "edges": [dict(edge) for edge in edges],
        "dependencies": [],
        "fingerprints": {},
    }


async def _insert_snapshot(
    dsn: str, model_id: str, snapshot_id: str, snapshot: dict[str, Any]
) -> None:
    """直接落一行快照：现在的保存门禁不允许造出缺节点的快照，只能从库里伪造。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_snapshot (snapshot_id, workspace_id, asset_kind, asset_id, kind,"
        " source_draft_revision, version, build_id, restored_from, snapshot_json, content_hash,"
        " created_by, created_at)"
        " VALUES (%s, %s, 'model', %s, 'published', %s, %s, NULL, NULL, %s::jsonb, %s,"
        " (SELECT id FROM dfc_user WHERE account = 'admin'), now())",
        (
            snapshot_id,
            support.TEST_WORKSPACE_ID,
            model_id,
            int(snapshot["source_draft_revision"]),
            snapshot["version"],
            json.dumps(snapshot, ensure_ascii=False),
            jsonx.canonical_digest(snapshot),
        ),
    )


def _assert_required_nodes(response: support.Response, *needles: str) -> None:
    """400 common.bad_param，文案说清缺什么，`data` 把违规定位到节点。"""
    _assert_bad_graph(response, *needles)
    assert response.data["param"] == "nodes", response.raw
    assert response.data["edges"] == [], response.raw
    for item in response.data["nodes"]:
        assert set(item) == {"id", "type", "problem"}, response.raw


async def _scenario_required_nodes_on_all_paths(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # --- POST /models：缺终点 / 重复入口都按 common.bad_param 定位拒绝，不落库 ---
    nodes = [node for node in _nodes_ok() if node["type"] != "end"]
    edges = [edge for edge in _edges_ok() if edge["id"] != "n_e4"]
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "缺终点的图",
            "nodes": nodes,
            "edges": edges,
        },
    )
    _assert_required_nodes(created, "缺少结束节点")
    assert created.data["missing"] == ["end"], created.raw
    assert created.data["nodes"] == [{"id": None, "type": "end", "problem": "missing"}]
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_model WHERE name = %s", ("缺终点的图",))
    assert rows == [], "门禁拒绝后不该留下模型行"

    duplicated = _nodes_ok() + [dict(_node(_nodes_ok(), "n_start"), id="n_start2", title="第二个入口")]
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "重复入口的图",
            "nodes": duplicated,
            "edges": _edges_ok(),
        },
    )
    _assert_required_nodes(created, "只允许 1 个")
    assert created.data["duplicate"] == {"start": ["n_start", "n_start2"]}, created.raw

    # --- PUT 合并整图：清空、半成品都要拒，失败不改库也不动 revision ---
    created = await api.post(
        "/models",
        token=admin,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "三路径一致",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    model_id = created.data["id"]

    cleared = await _put_graph(api, admin, model_id, 1, [], [])
    _assert_required_nodes(cleared, "缺少开始节点", "缺少输入节点", "缺少结束节点")
    assert cleared.data["missing"] == ["start", "input", "end", "output"], cleared.raw

    half = await _put_graph(api, admin, model_id, 1, nodes, edges)
    _assert_required_nodes(half, "缺少结束节点")
    assert half.data["missing"] == ["end"], half.raw

    detail = await api.get(f"/models/{model_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert len(detail.data["nodes"]) == 5 and len(detail.data["edges"]) == 4
    assert await _revision(dsn, model_id) == 1, "被拒的保存不该推进 draft_revision"

    # --- restore：库里手工造两张快照，缺终点的那张必须被同一道门禁拦住 ---
    bad_nodes, bad_edges = _snapshot_graph(with_end=False)
    bad_snapshot = _snapshot_json(model_id, bad_nodes, bad_edges, name="缺终点的快照")
    await _insert_snapshot(dsn, model_id, "sms_bad_end", bad_snapshot)
    restored = await api.post(
        f"/models/{model_id}/history/sms_bad_end/restore",
        token=admin,
        body={"expected_draft_revision": 1},
        idempotency_key=str(uuid.uuid4()),
    )
    _assert_required_nodes(restored, "缺少结束节点")
    assert restored.data["missing"] == ["end"], restored.raw
    assert await _revision(dsn, model_id) == 1, "restore 被拒也不该推进 revision"
    detail = await api.get(f"/models/{model_id}", token=admin)
    assert len(detail.data["nodes"]) == 5, "restore 被拒后草稿图不该被改"

    ok_nodes, ok_edges = _snapshot_graph()
    ok_snapshot = _snapshot_json(model_id, ok_nodes, ok_edges, name="完整的快照")
    await _insert_snapshot(dsn, model_id, "sms_ok", ok_snapshot)
    restored = await api.post(
        f"/models/{model_id}/history/sms_ok/restore",
        token=admin,
        body={"expected_draft_revision": 1},
        idempotency_key=str(uuid.uuid4()),
    )
    assert restored.status == 201, restored.raw
    assert restored.data["new_draft_revision"] == 2, restored.raw
    detail = await api.get(f"/models/{model_id}", token=admin)
    assert {node["id"] for node in detail.data["nodes"]} == {
        "r_start",
        "r_in",
        "r_sink",
        "r_end",
    }, detail.raw


def test_required_nodes_gate_on_all_save_paths(api_db: str, monkeypatch: Any) -> None:
    _run(
        api_db,
        monkeypatch,
        _scenario_required_nodes_on_all_paths,
        extra_routes=list(publication_handlers.ROUTES),
    )
