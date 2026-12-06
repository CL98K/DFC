"""A5：融合模型域端到端（真实 PG + 真实 HTTP）。

覆盖契约 §8.3 路由表、§9.3 融合模型逐接口、§6.1 乐观锁、§9.6.5 数据级归属：
列表只 7 键不含画布、详情节点/边形状、保存草稿的 `expected_draft_revision` 语义
（缺失/非正整数 400、旧版本 409、坐标与边校验 400）、保存副作用 status→draft、
发布异步受理（build_intent + building 版本行 + 幂等键 + 画布校验 + 灰度中拒发）、
版本历史轮询、单节点试算（纯计算、limit 夹取、别人模型 404）。

说明：`dfc/web/routes.py` 不在本域写域内，尚未挂载本域路由；这里在测试内把本域
`ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import model_preview as preview_handlers
from dfc.web.handlers.ext import model_publish as publish_handlers
from dfc.web.handlers.ext import model_versions as versions_handlers

# --------------------------------------------------------------------------- #
# 夹具辅助
# --------------------------------------------------------------------------- #
DOMAIN_ROUTES = (
    list(model_handlers.ROUTES)
    + list(publish_handlers.ROUTES)
    + list(versions_handlers.ROUTES)
    + list(preview_handlers.ROUTES)
)

#: `GET /models` 每项字段：契约 §9.3 的模型头 7 键 + 生产指针 3 键 + 目录组织 3 键
#: （不含 nodes/edges）。`revision` 取 `draft_revision`，即 `POST /assets/move` 的
#: `expected_revision`；`promoted_at` 未发布时为 None。
LIST_KEYS = {
    "id",
    "name",
    "version",
    "current_version",
    "promoted_at",
    "publication_operation_id",
    "status",
    "owner",
    "created_at",
    "updated_at",
    "desc",
    "workspace_id",
    "category_id",
    "category_name",
    "revision",
}

#: 画布节点形状（契约 §9.3：类型专属字段统一放 spec）
NODE_KEYS = {"id", "type", "title", "sub", "x", "y", "w", "h", "spec"}

#: 边形状（`kind` = 边类型，库列 `dfc_model_edge.edge_type`，架构 :3205 的闭集）
EDGE_KEYS = {"id", "from", "to", "label", "kind"}

#: 边类型闭集（架构 :3205 `ck_model_edge_type`；D-180 前的旧名
#: source/structure/router/schema/transform/sink 不是兼容输入）
EDGE_TYPES = {"stream", "union", "trigger", "table"}

#: `GET /models/{id}/versions` 每项字段（契约 §9.3 `:857`）
VERSION_KEYS = {
    "version",
    "status",
    "owner",
    "ts",
    "note",
    "fp_source",
    "fp_package",
    "fp_env",
    "snapshot_schema_version",
    "snapshot_id",
    "package_ref",
    "operation_id",
}


def _mount_routes(monkeypatch) -> None:
    """把本域路由插到 `/api/v1/.*` 兜底之前（重复调用幂等）。"""
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据（契约没有「新建模型」接口，种子直接进库）
# --------------------------------------------------------------------------- #
def _nodes_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """一条能过**保存门禁**的完整主干：start → input → operator → output → end。

    保存（POST / PUT 合并 / restore）要求 start/input/end 各一个、output 至少一个
    （契约 :912），半成品图会被 400 拒掉，所以成功保存的用例必须用这张完整图。
    """
    return [
        {
            "id": f"{prefix}_start",
            "type": "start",
            "title": "输入订单",
            "sub": "kafka: orders",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {
                "fields": [{"name": "order_id", "business_name": "订单号", "type": "string"}, {"name": "amount", "business_name": "金额", "type": "float"}],
                "samples": [
                    {"order_id": "o-1", "amount": 10.5},
                    {"order_id": "o-2", "amount": 20},
                    {"order_id": "o-3", "amount": 5.25},
                ],
            },
        },
        {
            "id": f"{prefix}_in",
            "type": "input",
            "title": "接入",
            "sub": "",
            "x": 140,
            "y": 80,
            "w": 120,
            "h": 60,
            # 输入节点只声明入口结构与测试样例，不配数据源/表名/SQL（架构 :508）
            "spec": {"structure": support.io_structure([{"name": "order_id", "business_name": "订单号", "type": "string"}, {"name": "amount", "business_name": "金额", "type": "float"}]), "mapping": support.io_mapping([{"name": "order_id", "business_name": "订单号", "type": "string"}, {"name": "amount", "business_name": "金额", "type": "float"}]), "samples": [{"order_id": "o-1", "amount": 10.5}]},
        },
        {
            "id": f"{prefix}_mid",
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
            "id": f"{prefix}_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 440,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([{"name": "order_id", "business_name": "订单号", "type": "string"}, {"name": "amount", "business_name": "金额", "type": "float"}]), "mapping": support.io_mapping([{"name": "order_id", "business_name": "订单号", "type": "string"}, {"name": "amount", "business_name": "金额", "type": "float"}])},
        },
        {
            "id": f"{prefix}_end",
            "type": "end",
            "title": "终点",
            "sub": "",
            "x": 600,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
    ]


def _legacy_nodes_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """没绑定算子的历史链路：单节点试算（不落库、不校验）沿用这种图。

    保存路径（契约 :921）要求算子节点必须已配置，试算只按上游样例透传，
    所以这里显式去掉 `operator_ref`，别把「保存」的夹具塞给「试算」。
    """
    nodes = _nodes_ok(prefix)
    for node in nodes:
        if node["type"] == "operator":
            node["spec"].pop("operator_ref", None)
    return nodes


def _legacy_edges_ok(prefix: str = "n") -> list[dict[str, Any]]:
    """试算只沿入边回溯 start：历史图里没有 input 这一跳，别把完整图夹具塞给试算。"""
    return [
        {"id": f"{prefix}_e1", "from": f"{prefix}_start", "to": f"{prefix}_mid"},
        {"id": f"{prefix}_e2", "from": f"{prefix}_mid", "to": f"{prefix}_sink"},
    ]


def _edges_ok(prefix: str = "n") -> list[dict[str, Any]]:
    return [
        {"id": f"{prefix}_e1", "from": f"{prefix}_start", "to": f"{prefix}_in"},
        {"id": f"{prefix}_e2", "from": f"{prefix}_in", "to": f"{prefix}_mid"},
        {"id": f"{prefix}_e3", "from": f"{prefix}_mid", "to": f"{prefix}_sink"},
        {"id": f"{prefix}_e4", "from": f"{prefix}_sink", "to": f"{prefix}_end"},
    ]


def _with_op(nodes: list[dict[str, Any]], spec: dict[str, Any]) -> list[dict[str, Any]]:
    """把算子节点的 spec 换掉：按 `type` 定位，别用下标（画布一加节点下标就错位）。"""
    for node in nodes:
        if node["type"] == "operator":
            node["spec"] = spec
    return nodes


def _publish_nodes_ok(prefix: str = "p") -> list[dict[str, Any]]:
    """一张能过**发布门禁**的完整画布：start → input → operator → output → end。

    这张图的算子故意不绑 `operator_ref`：发布场景要先撞「画布结构 / 字段就绪」，
    由用例再按需补算子引用。保存路径的完整图见 `_nodes_ok`（契约 :912 后两者同形）。
    """
    return [
        {
            "id": f"{prefix}_start",
            "type": "start",
            "title": "入口",
            "sub": "",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
        {
            "id": f"{prefix}_in",
            "type": "input",
            "title": "接入",
            "sub": "",
            "x": 180,
            "y": 80,
            "w": 120,
            "h": 60,
            # 输入节点只声明入口结构与测试样例，不配数据源/表名/SQL（架构 :508）
            "spec": {"structure": support.io_structure([
                    {"name": "order_id", "business_name": "订单号", "type": "string(64)"},
                ]), "mapping": support.io_mapping([
                    {"name": "order_id", "business_name": "订单号", "type": "string(64)"},
                ]), "samples": [{"order_id": "o-1"}]},
        },
        {
            "id": f"{prefix}_mid",
            "type": "operator",
            "title": "金额换算",
            "sub": "×100",
            "x": 320,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"note": "分转元"},
        },
        {
            "id": f"{prefix}_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 460,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([{"name": "order_id", "business_name": "订单号", "type": "string(64)"}]), "mapping": support.io_mapping([{"name": "order_id", "business_name": "订单号", "type": "string(64)"}])},
        },
        {
            "id": f"{prefix}_end",
            "type": "end",
            "title": "终点",
            "sub": "",
            "x": 600,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
    ]


def _publish_edges_ok(prefix: str = "p") -> list[dict[str, Any]]:
    return [
        {"id": f"{prefix}_e1", "from": f"{prefix}_start", "to": f"{prefix}_in"},
        {"id": f"{prefix}_e2", "from": f"{prefix}_in", "to": f"{prefix}_mid"},
        {"id": f"{prefix}_e3", "from": f"{prefix}_mid", "to": f"{prefix}_sink"},
        {"id": f"{prefix}_e4", "from": f"{prefix}_sink", "to": f"{prefix}_end"},
    ]


async def _seed(
    dsn: str,
    model_id: str,
    *,
    owner: str,
    name: str = "订单清洗",
    status: str = "draft",
    draft_revision: int = 1,
    version: str = "v1",
    desc: str = "把订单金额换算成元",
    nodes: list[dict[str, Any]] | None = None,
    edges: list[dict[str, Any]] | None = None,
    history: list[tuple[str, str]] | None = None,
    workspace_id: str = "ws_test",
    category_id: str = support.TEST_CATEGORY_ID,
) -> None:
    stamp = timeutil.fmt()
    db = Database(dsn, name="dfc-test-model-seed", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
                " created_at, updated_at, workspace_id, category_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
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
                    category_id,
                ),
            )
            for node in nodes or []:
                await conn.execute(
                    "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h,"
                    " spec_json) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        model_id,
                        node["id"],
                        node["type"],
                        node.get("title", ""),
                        node.get("sub", ""),
                        float(node.get("x", 0)),
                        float(node.get("y", 0)),
                        float(node.get("w", 0)),
                        float(node.get("h", 0)),
                        json.dumps(node.get("spec", {}), ensure_ascii=False),
                    ),
                )
            for edge in edges or []:
                await conn.execute(
                    "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
                    " VALUES (%s, %s, %s, %s, %s)",
                    (model_id, edge["id"], edge["from"], edge["to"], edge.get("label", "")),
                )
            for hist_version, hist_status in history or []:
                await conn.execute(
                    "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at,"
                    " workspace_id) VALUES (%s, %s, %s, %s, %s, %s, 'ws_test')",
                    (model_id, hist_version, hist_status, owner, None, stamp),
                )
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-model-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-model-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _revision(dsn: str, model_id: str) -> int:
    rows = await _fetch_all(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert rows, f"模型 {model_id} 不存在"
    return int(rows[0]["draft_revision"])


def _key() -> str:
    return str(uuid.uuid4())


# 夹具写入的声明都是 {"fields": []}（合法空声明），摘要取服务层同一函数、不手算十六进制串。
# D-263：发布期要求算子 IO 摘要已确认；历史 NULL 的 fail-closed 由
# tests/integration/test_build_operator_io_digest.py 覆盖。
EMPTY_IO_SHA = operator_service._io_schema_hash({"fields": []}, {"fields": []})


# --------------------------------------------------------------------------- #
# 1. 列表 + 数据级归属（§9.6.5：别人的模型一律 404，不给 403）
# --------------------------------------------------------------------------- #
async def _scenario_list_and_ownership(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_lin", owner="m_lin", name="林的可视化模型", nodes=_nodes_ok(), edges=_edges_ok())
    await _seed(dsn, "mdl_wang", owner="m_wang", name="王的模型")
    admin = await api.ready_token()

    anon = await api.get("/models")
    assert anon.status == 401, anon.raw

    listed = await api.get("/models", token=admin)
    assert listed.status == 200, listed.raw
    assert isinstance(listed.data, list)
    ids = {item["id"] for item in listed.data}
    assert {"mdl_lin", "mdl_wang"} <= ids
    for item in listed.data:
        assert set(item) == LIST_KEYS, f"列表项只能是契约 7 键 + 目录 3 键：{sorted(item)}"
        assert "nodes" not in item and "edges" not in item

    await api.create_user(admin, "m_lin", role="normal", password="Lin#2026aa")
    lin = await api.login_token("m_lin", "Lin#2026aa")

    own = await api.get("/models", token=lin)
    assert own.status == 200, own.raw
    assert {item["id"] for item in own.data} == {"mdl_lin"}, "normal 只能看到自己的模型"

    hidden = await api.get("/models/mdl_wang", token=lin)
    assert hidden.status == 404, hidden.raw
    assert hidden.err == "model.not_found"

    denied = await api.put(
        "/models/mdl_wang", token=lin, body={"expected_draft_revision": 1, "name": "越权改名"}
    )
    assert denied.status == 404, "别人的模型 PUT 必须 404（403 会泄露 id 存在）"
    assert denied.err == "model.not_found"

    mine = await api.put(
        "/models/mdl_lin", token=lin, body={"expected_draft_revision": 1, "name": "林改名字"}
    )
    assert mine.status == 200, mine.raw
    assert mine.data["name"] == "林改名字" and mine.data["draft_revision"] == 2

    await api.create_user(admin, "m_auditor", role="auditor", password="Aud#2026aa")
    auditor = await api.login_token("m_auditor", "Aud#2026aa")
    # auditor 出厂只开 audit 模块（架构 §10 角色表：不获得全业务只读），建模模块读写都 403。
    aud_list = await api.get("/models", token=auditor)
    assert aud_list.status == 403, aud_list.raw
    assert aud_list.err == "auth.forbidden"
    assert aud_list.data.get("module_id") == "model" and aud_list.data.get("action") == "read"
    aud_write = await api.put(
        "/models/mdl_lin", token=auditor, body={"expected_draft_revision": 2, "name": "审计改名"}
    )
    assert aud_write.status == 403, aud_write.raw
    assert aud_write.err == "auth.forbidden", "auditor 无建模写权限"


def test_model_list_and_ownership(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_and_ownership)


# --------------------------------------------------------------------------- #
# 1b. 空间 / 目录过滤（GET /models?workspace_id=&category_id=）
# --------------------------------------------------------------------------- #
async def _scenario_list_filters(api: support.Api, dsn: str) -> None:
    """列表项暴露空间与业务分类归属，且两者都可过滤。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " direction, module_type)"
        " VALUES ('ws_model_other', '空间丙', 'active', 1, 'admin', now(), 'model', 'business')",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, revision, created_by, created_at)"
        " VALUES ('cat_model', 'ws_test', '模型分类', 1, 'admin', now())",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, revision, created_by, created_at)"
        " VALUES ('cat_model_other', 'ws_model_other', '空间丙分类', 1, 'admin', now())",
    )
    await _seed(dsn, "mdl_a", owner="admin", draft_revision=4)
    # 0034 起 (workspace_id, name) 在未删除行上唯一，同空间造多个模型必须给不同名字
    await _seed(dsn, "mdl_b", owner="admin", name="收件分类模型", category_id="cat_model")
    await _seed(
        dsn, "mdl_other_ws", owner="admin", workspace_id="ws_model_other",
        category_id="cat_model_other",
    )
    admin = await api.ready_token()

    listed = await api.get("/models", token=admin)
    assert listed.status == 200, listed.raw
    by_id = {item["id"]: item for item in listed.data}
    assert {"mdl_a", "mdl_b", "mdl_other_ws"} <= set(by_id)
    for item in listed.data:
        assert set(item) == LIST_KEYS, sorted(item)
        # 0034：时间列转 timestamptz 后，列表响应仍必须是墙钟串（可被 timeutil.parse 回读）
        assert item["updated_at"] == timeutil.fmt(timeutil.parse(item["updated_at"]))
        # 回归（模型清单「创建时间」列）：成员项必须回传非空创建时间
        assert isinstance(item["created_at"], str) and item["created_at"], item["created_at"]
        assert item["created_at"] == timeutil.fmt(timeutil.parse(item["created_at"]))
    assert by_id["mdl_a"]["workspace_id"] == "ws_test"
    assert by_id["mdl_a"]["category_id"] == "cat_test"
    assert by_id["mdl_a"]["category_name"] == "默认分类"
    assert by_id["mdl_b"]["category_id"] == "cat_model"
    assert by_id["mdl_b"]["category_name"] == "模型分类"
    assert by_id["mdl_other_ws"]["workspace_id"] == "ws_model_other"
    # revision 就是 move 的 expected_revision，取自 draft_revision
    assert by_id["mdl_a"]["revision"] == 4, by_id["mdl_a"]

    by_workspace = await api.get("/models?workspace_id=ws_test", token=admin)
    assert by_workspace.status == 200, by_workspace.raw
    ids = {item["id"] for item in by_workspace.data}
    assert {"mdl_a", "mdl_b"} <= ids
    assert "mdl_other_ws" not in ids

    by_category = await api.get("/models?category_id=cat_model", token=admin)
    assert by_category.status == 200, by_category.raw
    assert [item["id"] for item in by_category.data] == ["mdl_b"]

    combined = await api.get("/models?workspace_id=ws_test&category_id=cat_model", token=admin)
    assert [item["id"] for item in combined.data] == ["mdl_b"]

    cross = await api.get("/models?workspace_id=ws_model_other", token=admin)
    assert [item["id"] for item in cross.data] == ["mdl_other_ws"]
    assert cross.data[0]["category_name"] == "空间丙分类"

    empty_category = await api.get("/models?category_id=", token=admin)
    assert {"mdl_a", "mdl_b", "mdl_other_ws"} <= {
        item["id"] for item in empty_category.data
    }, "空串必须归一成 None（不按业务分类过滤）"


def test_model_list_workspace_category_filters(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_filters)


# --------------------------------------------------------------------------- #
# 2. 详情：头 + nodes + edges 形状、draft_revision 整数
# --------------------------------------------------------------------------- #
async def _scenario_detail(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_detail", owner="admin", nodes=_nodes_ok(), edges=_edges_ok())
    admin = await api.ready_token()

    detail = await api.get("/models/mdl_detail", token=admin)
    assert detail.status == 200, detail.raw
    model = detail.data
    assert model["id"] == "mdl_detail"
    assert isinstance(model["draft_revision"], int) and model["draft_revision"] == 1
    assert model["status"] == "draft"
    assert isinstance(model["nodes"], list) and len(model["nodes"]) == 5
    assert isinstance(model["edges"], list) and len(model["edges"]) == 4

    start = next(node for node in model["nodes"] if node["id"] == "n_start")
    assert set(start) == NODE_KEYS, f"节点只能有这 9 个键：{sorted(start)}"
    assert start["type"] == "start"
    assert isinstance(start["spec"], dict) and start["spec"]["fields"][0]["name"] == "order_id"
    assert isinstance(start["x"], int) and start["x"] == 40, "REAL 列里的整数值要回整数"
    assert "fields" not in start, "类型专属字段不许平铺到节点上"

    edge = model["edges"][0]
    assert set(edge) == EDGE_KEYS, f"边只能是 {sorted(EDGE_KEYS)}"
    assert edge["from"] == "n_start" and edge["to"] == "n_in"
    # 0072：边类型必须回，且取值属于架构 :3205 的闭集
    assert edge["kind"] in EDGE_TYPES, f"边类型必须是闭集：{edge['kind']}"
    # 种子边没写类型，回读必须是库列默认值 stream —— 证明 kind 来自 edge_type，不是前端推断
    assert edge["kind"] == "stream", edge["kind"]
    edge_rows = await _fetch_all(
        dsn,
        "SELECT edge_id, edge_type FROM dfc_model_edge WHERE model_id = %s ORDER BY edge_id",
        ("mdl_detail",),
    )
    assert [row["edge_type"] for row in edge_rows] == ["stream"] * 4, edge_rows
    assert {item["id"]: item["kind"] for item in model["edges"]} == {
        row["edge_id"]: row["edge_type"] for row in edge_rows
    }, "DTO 的 kind 必须逐条等于库里的 edge_type"

    missing = await api.get("/models/mdl_ghost", token=admin)
    assert missing.status == 404 and missing.err == "model.not_found"


def test_model_detail_shape(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_detail)


# --------------------------------------------------------------------------- #
# 3. 保存草稿：乐观锁（§6.1）+ 参数校验 + 副作用 status→draft
# --------------------------------------------------------------------------- #
async def _scenario_save_lock(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_lock", owner="admin", status="published", version="v3", nodes=_nodes_ok(), edges=_edges_ok())
    admin = await api.ready_token()

    missing = await api.put("/models/mdl_lock", token=admin, body={"name": "没有版本号"})
    assert missing.status == 400, missing.raw
    assert missing.err == "common.bad_param"

    for bad in (0, -3, "1", 1.5, True):
        resp = await api.put(
            "/models/mdl_lock", token=admin, body={"expected_draft_revision": bad, "name": "x"}
        )
        assert resp.status == 400, f"expected_draft_revision={bad!r} 必须 400：{resp.raw}"
        assert resp.err == "common.bad_param"

    ok_nodes = _nodes_ok()
    saved = await api.put(
        "/models/mdl_lock",
        token=admin,
        body={
            "expected_draft_revision": 1,
            "name": "订单清洗 v2",
            "desc": "改了画布",
            "nodes": ok_nodes,
            "edges": _edges_ok(),
        },
    )
    assert saved.status == 200, saved.raw
    assert saved.data["draft_revision"] == 2, "保存后 revision 必须 +1"
    assert saved.data["name"] == "订单清洗 v2" and saved.data["desc"] == "改了画布"
    assert saved.data["status"] == "draft", "保存副作用：status→draft（已发布 v3 不受影响）"
    assert len(saved.data["nodes"]) == 5 and len(saved.data["edges"]) == 4

    stale = await api.put(
        "/models/mdl_lock", token=admin, body={"expected_draft_revision": 1, "name": "旧版本覆盖"}
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "model.version_conflict"
    assert "2" in stale.message and "1" in stale.message, f"要提示当前/预期：{stale.message}"
    assert "admin" not in stale.message, "冲突提示不许泄露是谁改的"

    bad_coord = await api.put(
        "/models/mdl_lock",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "nodes": [
                {
                    "id": "n_start",
                    "type": "start",
                    "title": "输入",
                    "sub": "",
                    "x": "左边",
                    "y": 80,
                    "w": 120,
                    "h": 60,
                    "spec": {},
                }
            ],
        },
    )
    assert bad_coord.status == 400, bad_coord.raw
    assert bad_coord.err == "common.bad_param"

    bad_edge = await api.put(
        "/models/mdl_lock",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "nodes": ok_nodes,
            "edges": [{"id": "e1", "from": "n_start", "to": "n_ghost"}],
        },
    )
    assert bad_edge.status == 400, bad_edge.raw
    # §任务 3：图结构非法（边指向不存在的节点）用专用码，不再统一 common.bad_param
    assert bad_edge.err == "model.invalid_graph"

    dup_node = await api.put(
        "/models/mdl_lock",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "nodes": [ok_nodes[0], dict(ok_nodes[0], title="重复的入口")],
            "edges": [],
        },
    )
    assert dup_node.status == 400, dup_node.raw
    assert dup_node.err == "model.invalid_graph", "节点 id 重复属于图结构非法"

    dup_edge = await api.put(
        "/models/mdl_lock",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "nodes": ok_nodes,
            "edges": [
                {"id": "e1", "from": "n_start", "to": "n_sink"},
                {"id": "e1", "from": "n_sink", "to": "n_start"},
            ],
        },
    )
    assert dup_edge.status == 400, dup_edge.raw
    assert dup_edge.err == "model.invalid_graph", "边 id 重复属于图结构非法"
    assert await _revision(dsn, "mdl_lock") == 2, "校验失败不得改 revision"

    # 契约 :912：PUT 合并后必须恰一 start/input/end + 至少一 output，
    # 缺必需节点按 common.bad_param 定位拒绝，**不自动补齐**，也不落库。
    cleared = await api.put(
        "/models/mdl_lock", token=admin, body={"expected_draft_revision": 2, "nodes": [], "edges": []}
    )
    assert cleared.status == 400, cleared.raw
    assert cleared.err == "common.bad_param", cleared.err
    assert set(cleared.data["missing"]) == {"start", "input", "end", "output"}, cleared.data
    assert cleared.data["param"] == "nodes"
    assert await _revision(dsn, "mdl_lock") == 2, "校验失败不得改 revision"
    rows = await _fetch_all(
        dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", ("mdl_lock",)
    )
    assert len(rows) == 5, "拒绝后原有节点必须原样留着"
    names = await _fetch_all(dsn, "SELECT name FROM dfc_model WHERE id = %s", ("mdl_lock",))
    assert names[0]["name"] == "订单清洗 v2", "校验失败不得落名字/说明"

    ghost = await api.put(
        "/models/mdl_ghost", token=admin, body={"expected_draft_revision": 1, "name": "x"}
    )
    assert ghost.status == 404 and ghost.err == "model.not_found"


def test_model_save_optimistic_lock(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_save_lock)


# --------------------------------------------------------------------------- #
# 3b. 视图坐标可选（§9.3）：缺 x/y/w/h 不能 400，补稳定默认值，存与回显一致
# --------------------------------------------------------------------------- #
async def _scenario_view_coords_optional(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_view", owner="admin")
    admin = await api.ready_token()

    # 契约 :912 之后一条能存的链路至少 start→input→operator→output→end：
    # 坐标仍然全部缺省，验的是「缺 x/y/w/h 补稳定默认值」。
    nodes = [
        {"id": "n_start", "type": "start", "title": "输入", "sub": "", "spec": {}},
        {"id": "n_in", "type": "input", "title": "接入", "sub": "", "spec": {}},
        {
            "id": "n_mid",
            "type": "operator",
            "title": "清洗",
            "sub": "",
            "spec": {"operator_ref": {"op": "clean", "version": 1}},
        },
        {"id": "n_sink", "type": "output", "title": "写出", "sub": "", "spec": {}},
        {"id": "n_end", "type": "end", "title": "结束", "sub": "", "spec": {}},
    ]
    edges = [
        {"id": "e1", "from": "n_start", "to": "n_in"},
        {"id": "e2", "from": "n_in", "to": "n_mid"},
        {"id": "e3", "from": "n_mid", "to": "n_sink"},
        {"id": "e4", "from": "n_sink", "to": "n_end"},
    ]

    # 只有 id/type/title/sub/spec：没有坐标也必须能存（坐标不是内容，是视图偏好）
    first = await api.put(
        "/models/mdl_view",
        token=admin,
        body={"expected_draft_revision": 1, "nodes": nodes, "edges": edges},
    )
    assert first.status == 200, first.raw
    by_id = {node["id"]: node for node in first.data["nodes"]}
    assert (by_id["n_start"]["x"], by_id["n_start"]["y"]) == (40.0, 80.0)
    assert (by_id["n_start"]["w"], by_id["n_start"]["h"]) == (190.0, 92.0)
    assert by_id["n_in"]["x"] == 290.0, "第二个节点要排到下一列，不能和第一个叠在一起"
    assert by_id["n_in"]["y"] == 80.0

    # 同一份请求再存一次：默认值必须稳定可复现，不许每次随机跳动
    again = await api.put(
        "/models/mdl_view",
        token=admin,
        body={"expected_draft_revision": 2, "nodes": nodes, "edges": edges},
    )
    assert again.status == 200, again.raw
    assert again.data["nodes"] == first.data["nodes"], "重存同一份内容，坐标不能变"

    # 回显与保存一致（读的是库里的值，不是现算的）
    shown = await api.get("/models/mdl_view", token=admin)
    assert shown.status == 200, shown.raw
    assert shown.data["nodes"] == first.data["nodes"]

    # 显式给坐标仍然优先（默认值不能盖掉客户摆的位置）
    placed = await api.put(
        "/models/mdl_view",
        token=admin,
        body={
            "expected_draft_revision": 3,
            "nodes": [
                dict(nodes[0], x=12, y=34, w=200, h=100),
                *nodes[1:],
            ],
            "edges": edges,
        },
    )
    assert placed.status == 200, placed.raw
    placed_by_id = {node["id"]: node for node in placed.data["nodes"]}
    assert (placed_by_id["n_start"]["x"], placed_by_id["n_start"]["y"]) == (12.0, 34.0)
    assert (placed_by_id["n_start"]["w"], placed_by_id["n_start"]["h"]) == (200.0, 100.0)
    # 没给的那个照旧补默认（按它在列表里的位置）
    assert placed_by_id["n_in"]["x"] == 290.0


def test_model_view_coords_optional(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_view_coords_optional)


# --------------------------------------------------------------------------- #
# 4. 发布受理：幂等键 + build intent + building 版本行 + 灰度中拒发
# --------------------------------------------------------------------------- #
async def _scenario_publish(api: support.Api, dsn: str) -> None:
    # 契约示例口径：模型已在 v3（已发布 v1/v2/v3），再发布应当得到 v4
    await _seed(
        dsn,
        "mdl_pub",
        owner="admin",
        version="v3",
        status="published",
        nodes=_publish_nodes_ok(),
        edges=_publish_edges_ok(),
        history=[("v1", "published"), ("v2", "published"), ("v3", "published")],
    )
    await _seed(
        dsn,
        "mdl_badcanvas",
        owner="admin",
        name="坏画布模型",
        # 只有算子一个节点：发布门禁必须报「画布结构」不齐，而不是放过
        nodes=[next(node for node in _nodes_ok() if node["type"] == "operator")],
        edges=[],
    )
    await _seed(
        dsn,
        "mdl_gray",
        owner="admin",
        name="灰度模型",
        version="v2",
        status="grayscale",
        nodes=_publish_nodes_ok(),
        edges=_publish_edges_ok(),
        history=[("v2", "published"), ("v3", "grayscale")],
    )
    admin = await api.ready_token()
    body = {"expected_draft_revision": 1, "note": "首次发布"}

    no_key = await api.post("/models/mdl_pub/publish", token=admin, body=body)
    assert no_key.status == 400, no_key.raw
    assert no_key.err == "common.bad_param"

    bad_key = await api.post(
        "/models/mdl_pub/publish", token=admin, body=body, headers={"Idempotency-Key": "not-a-uuid"}
    )
    assert bad_key.status == 400, bad_key.raw
    assert bad_key.err == "common.bad_param"

    key = _key()
    no_rev = await api.post(
        "/models/mdl_pub/publish", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "note": "缺版本号"}, headers={"Idempotency-Key": key}
    )
    assert no_rev.status == 400, no_rev.raw
    assert no_rev.err == "common.bad_param"

    key = _key()
    started = await api.post("/models/mdl_pub/publish", token=admin, body=body, headers={"Idempotency-Key": key})
    assert started.status == 200, started.raw
    data = started.data
    # 契约 §9.11 `:1598` 的五键 + §9.3 `:845` 的 message；§9.3 的 status 已统一成 build_status
    assert set(data) == {
        "version",
        "build_status",
        "build_id",
        "operation_id",
        "operation_url",
        "message",
    }, f"发布受理字段：{sorted(data)}"
    assert data["version"] == "v4" and data["build_status"] == "building"
    assert data["message"] == "已受理构建"
    assert data["build_id"], "必须返回 build_id 供轮询"
    assert data["operation_id"].startswith("pub_"), f"operation_id 形状：{data['operation_id']}"
    assert data["operation_url"] == f"/api/v1/publication-operations/{data['operation_id']}"
    operation = await _fetch_one(
        dsn,
        "SELECT phase, version, state_revision FROM dfc_publication_operation WHERE id = %s",
        (data["operation_id"],),
    )
    assert operation is not None, "受理必须落一条 publication operation"
    assert operation["phase"] == "building" and operation["version"] == "v4"

    replay = await api.post("/models/mdl_pub/publish", token=admin, body=body, headers={"Idempotency-Key": key})
    assert replay.status == 200, replay.raw
    assert replay.data == data, "同键重放必须回首次响应"

    intents = await _fetch_all(dsn, "SELECT * FROM dfc_build_intent WHERE model_id = %s", ("mdl_pub",))
    assert len(intents) == 1, "重放不得再写一条构建意图"
    intent = intents[0]
    assert intent["state"] == "pending"
    assert intent["target_version"] == "v4"
    assert int(intent["draft_revision"]) == 1
    assert intent["owner_instance_id"], "必须记录受理实例"
    assert intent["snapshot_json"], "必须冻结快照"
    snapshot = intent["snapshot_json"]
    if isinstance(snapshot, str):
        snapshot = json.loads(snapshot)
    assert snapshot["model"]["id"] == "mdl_pub"
    assert len(snapshot["nodes"]) == 5 and len(snapshot["edges"]) == 4, (
        "冻结快照必须是整张发布画布（start/input/operator/output/end）"
    )

    versions = await api.get("/models/mdl_pub/versions", token=admin)
    assert versions.status == 200, versions.raw
    assert isinstance(versions.data, list) and versions.data
    first = versions.data[0]
    assert set(first) == VERSION_KEYS, f"版本项字段：{sorted(first)}"
    assert first["version"] == "v4" and first["status"] == "building"
    assert first["note"] == "首次发布"

    # 0034：snapshot_schema_version 优先读 dfc_asset_snapshot.schema_version 列（不是代码常量）
    snap = await _fetch_one(
        dsn,
        "SELECT s.snapshot_id, s.schema_version FROM dfc_model_version v"
        "  JOIN dfc_asset_snapshot s ON s.snapshot_id = v.snapshot_id"
        " WHERE v.model_id = %s AND v.version = %s",
        ("mdl_pub", "v4"),
    )
    assert snap is not None and snap["snapshot_id"] == first["snapshot_id"]
    assert first["snapshot_schema_version"] == snap["schema_version"], "必须回数列值"
    # 把列值改成非默认值：读回必须跟着列走，证明不是回退到常量 1
    await _execute(
        dsn,
        "UPDATE dfc_asset_snapshot SET schema_version = 7 WHERE snapshot_id = %s",
        (snap["snapshot_id"],),
    )
    bumped = await api.get("/models/mdl_pub/versions", token=admin)
    assert bumped.status == 200, bumped.raw
    assert bumped.data[0]["snapshot_schema_version"] == 7, bumped.data[0]

    still_building = await api.post(
        "/models/mdl_pub/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert still_building.status == 409, still_building.raw
    assert still_building.err == "model.not_publishable"
    assert "building" in still_building.message, f"要说明当前状态：{still_building.message}"

    # 上一版还在灰度 → 不能发布（409 not_publishable，且说明当前状态）
    gray = await api.post(
        "/models/mdl_gray/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert gray.status == 409, gray.raw
    assert gray.err == "model.not_publishable"
    assert "grayscale" in gray.message, f"要说明卡在灰度：{gray.message}"

    broken = await api.post(
        "/models/mdl_badcanvas/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert broken.status == 409, broken.raw
    assert broken.err == "model.not_publishable"
    assert "画布" in broken.message, f"画布校验不通过要说清楚：{broken.message}"

    assert await _revision(dsn, "mdl_pub") == 1, "发布不 bump 草稿 revision（画布没变）"

    other = await api.post(
        "/models/mdl_ghost/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert other.status == 404 and other.err == "model.not_found"


def test_model_publish(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_publish)


# --------------------------------------------------------------------------- #
# 5. 单节点试算：纯计算、limit 夹取、404 语义
# --------------------------------------------------------------------------- #
async def _scenario_preview(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_prev", owner="admin", nodes=_legacy_nodes_ok(), edges=_legacy_edges_ok())
    await _seed(
        dsn,
        "mdl_other",
        owner="m_other",
        name="他人模型",
        nodes=_legacy_nodes_ok(),
        edges=_legacy_edges_ok(),
    )
    admin = await api.ready_token()

    preview = await api.post("/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid"})
    assert preview.status == 200, preview.raw
    data = preview.data
    assert set(data) == {"node_id", "node_title", "columns", "rows", "total", "ms"}
    assert data["node_id"] == "n_mid" and data["node_title"] == "金额换算"
    assert data["total"] == 3, "沿入边回溯到带样例的 start 节点"
    assert len(data["rows"]) == 3 and len(data["rows"][0]) == 2
    assert data["columns"] == [{"name": "c1", "type": "unknown"}, {"name": "c2", "type": "unknown"}]
    assert isinstance(data["ms"], int)

    limited = await api.post(
        "/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid", "limit": 1}
    )
    assert limited.status == 200, limited.raw
    assert len(limited.data["rows"]) == 1 and limited.data["total"] == 3

    capped = await api.post(
        "/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid", "limit": 5000}
    )
    assert capped.status == 200, capped.raw

    for bad in (0, -1, "8", 1.5):
        resp = await api.post(
            "/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid", "limit": bad}
        )
        assert resp.status == 400, f"limit={bad!r} 必须 400：{resp.raw}"
        assert resp.err == "common.bad_param"

    no_node = await api.post("/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert no_node.status == 400 and no_node.err == "common.bad_param"

    ghost_node = await api.post("/models/mdl_prev/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_ghost"})
    assert ghost_node.status == 404, ghost_node.raw
    assert ghost_node.err == "model.node_not_found"

    ghost_model = await api.post("/models/mdl_ghost/preview", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid"})
    assert ghost_model.status == 404 and ghost_model.err == "model.not_found"

    await api.create_user(admin, "m_prev_normal", role="normal", password="Prev#2026aa")
    normal = await api.login_token("m_prev_normal", "Prev#2026aa")
    hidden = await api.post("/models/mdl_prev/preview", token=normal, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "node_id": "n_mid"})
    assert hidden.status == 404, "别人的模型试算也要 404"
    assert hidden.err == "model.not_found"

    assert await _revision(dsn, "mdl_prev") == 1, "试算纯计算，不改 revision"
    rows = await _fetch_all(dsn, "SELECT count(*) AS n FROM dfc_model_version WHERE model_id = %s", ("mdl_prev",))
    assert int(rows[0]["n"]) == 0, "试算不落库"


def test_model_preview(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_preview)


# --------------------------------------------------------------------------- #
# 7. 空间归属可见性（§9.9：owner 或 active 空间成员；非成员 404 不泄露存在性）
# --------------------------------------------------------------------------- #
async def _scenario_space_visibility(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at, direction, module_type)"
        " VALUES ('ws_model_share', '共享空间', 'active', 1, 'admin', now(), 'model', 'business')",
    )
    # 资产头表的 category_id 是复合外键 (workspace_id, category_id)，分类必须落在自己空间
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, revision, created_by, created_at)"
        " VALUES ('cat_model_share', 'ws_model_share', '共享分类', 1, 'admin', now())",
    )
    await api.create_user(admin, "m_ws_member", role="normal", password="WsMem#2026aa")
    await api.create_user(admin, "m_ws_outsider", role="normal", password="WsOut#2026aa")
    member = await api.login_token("m_ws_member", "WsMem#2026aa")
    outsider = await api.login_token("m_ws_outsider", "WsOut#2026aa")
    # 别人的模型，落在成员所在的业务空间
    await _seed(
        dsn,
        "mdl_shared",
        owner="m_ws_owner",
        workspace_id="ws_model_share",
        category_id="cat_model_share",
        # 契约 :921：只改 name/desc 的 PUT 也按合并后整图校验，种子必须是完整图
        nodes=_nodes_ok(),
        edges=_edges_ok(),
    )
    # 空间成员还要在成员行里配好该方向的模块动作（契约 §9.9.1：动作不隐含）
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " SELECT 'ws_model_share', u.id, 'active', 1, 'admin', now(), %s::jsonb"
        "   FROM dfc_user u WHERE u.account = %s",
        (
            json.dumps({"model": ["read", "create", "update", "delete", "test", "publish"]}),
            "m_ws_member",
        ),
    )

    listed = await api.get("/models", token=member)
    assert listed.status == 200, listed.raw
    by_id = {item["id"]: item for item in listed.data}
    assert "mdl_shared" in by_id, "空间成员必须看得见同空间的模型（即便 owner 是别人）"
    assert by_id["mdl_shared"]["owner"] == "m_ws_owner"
    outsider_list = await api.get("/models", token=outsider)
    assert outsider_list.status == 200, outsider_list.raw
    assert "mdl_shared" not in {item["id"] for item in outsider_list.data}

    seen = await api.get("/models/mdl_shared", token=member)
    assert seen.status == 200, seen.raw
    assert seen.data["workspace_id"] == "ws_model_share"
    saved = await api.put(
        "/models/mdl_shared",
        token=member,
        body={"expected_draft_revision": 1, "desc": "成员改说明"},
    )
    assert saved.status == 200, saved.raw
    assert saved.data["draft_revision"] == 2 and saved.data["desc"] == "成员改说明"
    assert saved.data["workspace_id"] == "ws_model_share", "没显式移动时归属不变"

    hidden = await api.get("/models/mdl_shared", token=outsider)
    assert hidden.status == 404, hidden.raw
    assert hidden.err == "model.not_found", "非成员看不见等于不存在，不给 403"
    hidden_put = await api.put(
        "/models/mdl_shared",
        token=outsider,
        body={"expected_draft_revision": 2, "desc": "越权"},
    )
    assert hidden_put.status == 404 and hidden_put.err == "model.not_found"

    created = await api.post(
        "/models",
        token=member,
        body={
            "workspace_id": "ws_model_share",
            "category_id": "cat_model_share",
            "name": "成员新建",
            "desc": "落进共享空间",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert created.status == 201, created.raw
    assert created.data["workspace_id"] == "ws_model_share", created.data
    assert created.data["category_id"] == "cat_model_share" and created.data["draft_revision"] == 1
    # 0034：created_at/updated_at 落库为 timestamptz，响应仍是契约 §7.3 墙钟串（无 T/Z）
    for _key in ("created_at", "updated_at"):
        _value = created.data[_key]
        assert isinstance(_value, str) and _value == timeutil.fmt(timeutil.parse(_value)), (
            f"{_key} 必须仍是 %Y-%m-%d %H:%M:%S 字符串：{_value!r}"
        )
    dup = await api.post(
        "/models",
        token=member,
        body={
            "workspace_id": "ws_model_share",
            "category_id": "cat_model_share",
            "name": "成员新建",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert dup.status == 409, dup.raw
    assert dup.err == "model.name_taken", "同空间重名必须 409 model.name_taken"
    row = await _fetch_one(
        dsn,
        "SELECT workspace_id, category_id FROM dfc_model WHERE id = %s",
        (created.data["id"],),
    )
    assert row is not None and row["workspace_id"] == "ws_model_share"
    assert row["category_id"] == "cat_model_share"

    denied = await api.post(
        "/models",
        token=outsider,
        body={
            "workspace_id": "ws_model_share",
            "category_id": "cat_model_share",
            "name": "越权新建",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    assert denied.status == 403, denied.raw
    assert denied.err == "auth.forbidden", "非成员不能在别人的空间里建模型"

    ghost_folder = await api.post(
        "/models",
        token=member,
        body={
            "workspace_id": "ws_model_share",
            "category_id": "cat_ghost",
            "name": "坏目录",
            "nodes": _nodes_ok(),
            "edges": _edges_ok(),
        },
    )
    # 契约 §3.2 :152：分类 id 不属于该空间/已删除 → 404 category.not_found
    assert ghost_folder.status == 404, ghost_folder.raw
    assert ghost_folder.err == "category.not_found"


def test_model_space_visibility(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_space_visibility)


# --------------------------------------------------------------------------- #
# 8. 发布闸门：只认 status='published' 的算子版本（§9.11）
# --------------------------------------------------------------------------- #
async def _scenario_publish_operator_status(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at, workspace_id,"
        " category_id) SELECT 'u.admin.op_draft', u.id, '草稿算子', 2, now(), 'ws_test', 'cat_test'"
        "   FROM dfc_user u WHERE u.account = 'admin'",
    )
    for version in (1, 2):
        await _execute(
            dsn,
            "INSERT INTO dfc_operator_version"
            # 0090 起 input_schema/output_schema 无 DEFAULT（设计「新写三列必填，不依赖 DEFAULT」），
            # 夹具必须显式给列；显式 {"fields": []} 是合法空声明，不是「未声明」。
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
            "  test_report, created_at, input_schema, output_schema, io_schema_sha256)"
            " VALUES ('u.admin.op_draft', %s, 'value', 'one_to_one', '{}', '', '', '', %s,"
            "         '{\"reports\": {}}'::jsonb, now(),"
            "         '{\"fields\": []}'::jsonb, '{\"fields\": []}'::jsonb, NULL)",
            (version, "draft" if version == 1 else "offline"),
        )

    auto_nodes = _with_op(
        _publish_nodes_ok(), {"note": "分转元", "operator_ref": {"op": "u.admin.op_draft"}}
    )
    await _seed(
        dsn, "mdl_op_auto", owner="admin", nodes=auto_nodes, edges=_publish_edges_ok()
    )
    pinned_nodes = _with_op(
        _publish_nodes_ok(), {"note": "分转元", "operator_ref": {"op": "u.admin.op_draft", "version": 1}}
    )
    await _seed(
        dsn,
        "mdl_op_pinned",
        owner="admin",
        name="固定算子模型",
        nodes=pinned_nodes,
        edges=_publish_edges_ok(),
    )

    auto = await api.post(
        "/models/mdl_op_auto/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert auto.status == 409, auto.raw
    assert auto.err == "model.not_publishable"
    # 没钉版本的引用不再退化成「取最新已发布」：没有不可变绑定就不许发布（§9.3）
    assert "还没有选定算子版本" in str(auto.message), auto.raw

    pinned = await api.post(
        "/models/mdl_op_pinned/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert pinned.status == 409, pinned.raw
    assert pinned.err == "model.not_publishable"
    assert "只有已发布" in str(pinned.message), "钉了非 published 版本必须拒绝并说明原因"
    assert "draft" in str(pinned.message), pinned.raw

    # 补一个 published 版本后，缺版本的引用仍然被拒：存在可用版本不等于可以替用户选版本
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version"
        # 0090 起两列无 DEFAULT，夹具显式给三列（见同文件上一处注释）。
        " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
        "  test_report, created_at, input_schema, output_schema, io_schema_sha256)"
        " VALUES ('u.admin.op_draft', 3, 'value', 'one_to_one', '{}', '', '', %s, 'published',"
        "         '{\"reports\": {}}'::jsonb, now(),"
        "         '{\"fields\": []}'::jsonb, '{\"fields\": []}'::jsonb, %s)",
        ("c" * 64, EMPTY_IO_SHA),
    )
    still_auto = await api.post(
        "/models/mdl_op_auto/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert still_auto.status == 409, still_auto.raw
    assert still_auto.err == "model.not_publishable"
    assert "还没有选定算子版本" in str(still_auto.message), still_auto.raw

    # 钉到已发布的 v3 才能受理，且冻结的就是 v3 与它的代码指纹
    okay_nodes = _with_op(
        _publish_nodes_ok(), {"note": "分转元", "operator_ref": {"op": "u.admin.op_draft", "version": 3}}
    )
    await _seed(
        dsn,
        "mdl_op_pinned_ok",
        owner="admin",
        name="固定已发布算子",
        nodes=okay_nodes,
        edges=_publish_edges_ok(),
    )
    okay = await api.post(
        "/models/mdl_op_pinned_ok/publish",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert okay.status == 200, okay.raw
    assert okay.data["build_status"] == "building"
    frozen = await _fetch_one(
        dsn,
        "SELECT candidate_nodes_json FROM dfc_publication_operation WHERE id = %s",
        (okay.data["operation_id"],),
    )
    assert frozen is not None, "受理必须落 publication operation"
    stored = frozen["candidate_nodes_json"]
    rows = stored if isinstance(stored, list) else json.loads(stored)
    assert rows[0]["operator"]["version"] == "v3", f"必须冻结画布上钉住的版本：{rows}"
    assert rows[0]["operator"]["sha256"] == "c" * 64, f"必须冻结该版本的代码指纹：{rows}"


def test_model_publish_operator_status(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_publish_operator_status)


# --------------------------------------------------------------------------- #
# 9. D-201：`POST /models` 在同一事务里建模型 + 整张图（不做「先建头、后 PUT 画布」）
# --------------------------------------------------------------------------- #
async def _count(dsn: str, table: str) -> int:
    row = await _fetch_one(dsn, f"SELECT count(*) AS total FROM {table}")
    return int(row["total"]) if row else 0


async def _graph_counts(dsn: str) -> tuple[int, int, int]:
    return (
        await _count(dsn, "dfc_model"),
        await _count(dsn, "dfc_model_node"),
        await _count(dsn, "dfc_model_edge"),
    )


async def _scenario_create_with_graph(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # ① 带整图创建：201，详情里节点/边就是刚提交的那张图，draft_revision=1
    created = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "带图新建",
            "desc": "同一事务建整图",
            "nodes": _nodes_ok("g"),
            "edges": _edges_ok("g"),
        },
    )
    assert created.status == 201, created.raw
    assert created.data["draft_revision"] == 1, created.data
    model_id = created.data["id"]
    detail = await api.get(f"/models/{model_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert {node["id"] for node in detail.data["nodes"]} == {
        "g_start",
        "g_in",
        "g_mid",
        "g_sink",
        "g_end",
    }
    assert {edge["id"] for edge in detail.data["edges"]} == {
        "g_e1",
        "g_e2",
        "g_e3",
        "g_e4",
    }
    start = next(node for node in detail.data["nodes"] if node["id"] == "g_start")
    assert start["type"] == "start" and start["spec"]["samples"], start
    # 审计合并成一条，结构化快照只放「叫什么、画了多大」
    audit = await _fetch_one(
        dsn,
        "SELECT change_summary FROM dfc_audit WHERE target = %s AND action = %s",
        (model_id, "新建模型"),
    )
    assert audit is not None, "新建模型必须落一条审计"
    summary = audit["change_summary"]
    summary = summary if isinstance(summary, dict) else json.loads(summary)
    assert summary == {"name": "带图新建", "node_count": 5, "edge_count": 4}, summary

    # ② 边指向不存在的节点：400，且三张表行数与请求前完全一致（同事务回滚，零残留）
    before = await _graph_counts(dsn)
    bad_edge = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "坏边新建",
            "nodes": _nodes_ok("b"),
            "edges": [{"id": "b_e1", "from": "b_start", "to": "b_ghost"}],
        },
    )
    assert bad_edge.status == 400, bad_edge.raw
    assert bad_edge.err == "model.invalid_graph", bad_edge.err
    after = await _graph_counts(dsn)
    assert after == before, f"回滚后不能有残留：{before} → {after}"

    # ③ 节点类型不在闭集：400，同样零残留
    bad_type_nodes = list(_nodes_ok("t"))
    # 按 type 定位算子节点：画布一加节点，下标就靠不住
    _op_index = next(
        index for index, node in enumerate(bad_type_nodes) if node["type"] == "operator"
    )
    bad_type_nodes[_op_index] = dict(bad_type_nodes[_op_index], type="aggregate")
    bad_type = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "坏类型新建", "nodes": bad_type_nodes, "edges": _edges_ok("t")},
    )
    assert bad_type.status == 400, bad_type.raw
    assert bad_type.err == "model.invalid_graph", bad_type.err
    assert await _graph_counts(dsn) == before, "节点类型不合法同样不能落任何行"

    # ④ 同键同体重放：回执一致、不再建第二个模型；同键异体：409
    key = str(uuid.uuid4())
    body = {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "name": "幂等新建",
        "nodes": _nodes_ok("i"),
        "edges": _edges_ok("i"),
    }
    first = await api.post("/models", token=admin, body=body, headers={"Idempotency-Key": key})
    assert first.status == 201, first.raw
    models_after_first = await _count(dsn, "dfc_model")
    replay = await api.post("/models", token=admin, body=body, headers={"Idempotency-Key": key})
    assert replay.status == 201, replay.raw
    assert replay.data == first.data, "同键同体重放必须返回同一份回执"
    assert await _count(dsn, "dfc_model") == models_after_first, "重放不能再建一个模型"
    conflict = await api.post(
        "/models",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "幂等新建改", "nodes": _nodes_ok("i")},
        headers={"Idempotency-Key": key},
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict", conflict.err


def test_model_create_with_graph(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_create_with_graph)


# --------------------------------------------------------------------------- #
# 9. 节点类型闭集与画布结构不变量（D-180 / 架构 §5.2 :498-506）
# --------------------------------------------------------------------------- #
def _plain_node(node_id: str, node_type: str, **extra: Any) -> dict[str, Any]:
    node = {
        "id": node_id,
        "type": node_type,
        "title": node_id,
        "sub": "",
        "x": 40,
        "y": 80,
        "w": 120,
        "h": 60,
        "spec": {},
    }
    node.update(extra)
    return node


async def _scenario_structure_invariants(api: support.Api, dsn: str) -> None:
    """结构非法（类型/连线）400 `model.invalid_graph`；数量非法（缺/重 start 等）400
    `common.bad_param` 并定位 nodes——契约 :912。"""
    await _seed(dsn, "mdl_struct", owner="admin")
    admin = await api.ready_token()

    async def put(nodes, edges, revision: int = 1):
        return await api.put(
            "/models/mdl_struct",
            token=admin,
            body={"expected_draft_revision": revision, "nodes": nodes, "edges": edges},
        )

    # ① 旧闭集名（D-180 前的 transform/sink/…）已不在闭集内
    legacy = [_plain_node("s1", "start"), _plain_node("m1", "transform")]
    resp = await put(legacy, [])
    assert resp.status == 400, resp.raw
    assert resp.err == "model.invalid_graph", resp.err
    assert "transform" in (resp.message or ""), resp.message

    # ② start / input / end 各至多 1 个：契约 :912 要求按 common.bad_param 定位拒绝
    for kind in ("start", "input", "end"):
        nodes = [_plain_node("s1", kind), _plain_node("s2", kind), _plain_node("o1", "output")]
        resp = await put(nodes, [])
        assert resp.status == 400, f"{kind} 出现两个必须 400：{resp.raw}"
        assert resp.err == "common.bad_param", resp.err
        assert "只允许 1 个" in (resp.message or ""), resp.message
        assert resp.data["param"] == "nodes", resp.data
        assert resp.data["duplicate"][kind] == ["s1", "s2"], resp.data

    # ③ start 出边数必须等于 1 + 资源节点数（这里 1 个资源，start 只有 1 条出边）
    nodes = [
        _plain_node("s1", "start"),
        _plain_node(
            "r1",
            "resource",
            spec={
                "resource_id": "res_struct",
                "resource_version_id": "resv_struct",
                # 契约 :919：四键不可省 sha256（这里要的是「形状合法」，版本行不存在
                # 时服务端不做比对）
                "sha256": "a" * 64,
                "alias": "r1",
            },
        ),
        _plain_node("v1", "vtable"),
        _plain_node("o1", "output"),
    ]
    resp = await put(nodes, [{"id": "e1", "from": "s1", "to": "v1"}, {"id": "e2", "from": "v1", "to": "o1"}])
    assert resp.status == 400, resp.raw
    assert resp.err == "model.invalid_graph", resp.err
    assert "资源节点" in (resp.message or ""), resp.message

    # ④ 资源节点的出边只允许虚拟表或算子（架构 §4.2 :526「出边可连虚拟表或算子链中
    # 的算子」），连输出节点 → 400。旧断言要求连算子也拒绝，但设计自 §4.1 :508 起
    # 明确允许算子，故这里换成设计同样禁止的目标（输出节点）来守同一条不变量。
    edges_bad_target = [
        {"id": "e1", "from": "s1", "to": "v1"},
        {"id": "e2", "from": "s1", "to": "r1"},
        {"id": "e3", "from": "r1", "to": "o1"},
        {"id": "e4", "from": "v1", "to": "o1"},
    ]
    resp = await put(nodes, edges_bad_target)
    assert resp.status == 400, resp.raw
    assert resp.err == "model.invalid_graph", resp.err
    assert "资源节点" in (resp.message or "") and "虚拟表" in (resp.message or ""), resp.message

    # ⑤ 全部失败都不得写库、不得涨版本
    assert await _revision(dsn, "mdl_struct") == 1, "结构非法不得涨 revision"
    assert (
        await _fetch_all(dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", ("mdl_struct",))
        == []
    ), "结构非法不得落节点行"

    # ⑥ 合法形状：start 出边 2 条 = 1 + 1 个资源，资源连到虚拟表；
    # 契约 :912 之后还要凑齐 start/input/end 各一个 + 至少一个 output 才能存
    nodes_ok_struct = nodes + [_plain_node("i1", "input"), _plain_node("e1", "end")]
    edges_ok = [
        {"id": "e1", "from": "s1", "to": "v1"},
        {"id": "e2", "from": "s1", "to": "r1"},
        {"id": "e3", "from": "r1", "to": "v1"},
        {"id": "e4", "from": "v1", "to": "i1"},
        {"id": "e5", "from": "i1", "to": "o1"},
        {"id": "e6", "from": "o1", "to": "e1"},
    ]
    saved = await put(nodes_ok_struct, edges_ok)
    assert saved.status == 200, saved.raw
    assert saved.data["draft_revision"] == 2, saved.raw
    assert {node["type"] for node in saved.data["nodes"]} == {
        "start",
        "resource",
        "vtable",
        "input",
        "output",
        "end",
    }

    # 落库的 node_type 就是新闭集取值（不是旧名）
    rows = await _fetch_all(
        dsn,
        "SELECT node_id, node_type FROM dfc_model_node WHERE model_id = %s ORDER BY node_id",
        ("mdl_struct",),
    )
    assert {row["node_id"]: row["node_type"] for row in rows} == {
        "e1": "end",
        "i1": "input",
        "o1": "output",
        "r1": "resource",
        "s1": "start",
        "v1": "vtable",
    }, rows

    # ⑦ input 是管道入口：spec 里出现数据源/表名/SQL 一律 400（架构 :508、§5.3）
    nodes_input = [
        _plain_node("s1", "start"),
        _plain_node("i2", "input", spec={"table": "ods.orders"}),
        _plain_node("o2", "output"),
        _plain_node("e2", "end"),
    ]
    resp = await put(
        nodes_input,
        [
            {"id": "e1", "from": "s1", "to": "i2"},
            {"id": "e2", "from": "i2", "to": "o2"},
            {"id": "e3", "from": "o2", "to": "e2"},
        ],
        revision=2,
    )
    assert resp.status == 400, resp.raw
    assert resp.err == "model.invalid_graph", resp.err
    assert "输入节点" in (resp.message or ""), resp.message
    assert "数据源" in (resp.message or ""), resp.message

    # ⑧ 资源节点的入边只能来自 start（这里虚拟表又连回资源节点）
    resp = await put(
        nodes,
        [
            {"id": "e1", "from": "s1", "to": "v1"},
            {"id": "e2", "from": "s1", "to": "r1"},
            {"id": "e3", "from": "r1", "to": "v1"},
            {"id": "e4", "from": "v1", "to": "r1"},
            {"id": "e5", "from": "v1", "to": "o1"},
        ],
        revision=2,
    )
    assert resp.status == 400, resp.raw
    assert resp.err == "model.invalid_graph", resp.err
    assert "入边来自" in (resp.message or ""), resp.message

    # ⑨ 边类型闭集（0072）：非法值 400，合法值原样回读并与库列一致
    nodes_kind = [
        _plain_node("s1", "start"),
        _plain_node("i1", "input"),
        _plain_node("o1", "output"),
        _plain_node("e1", "end"),
    ]
    bad_kind = await put(
        nodes_kind, [{"id": "e1", "from": "s1", "to": "i1", "kind": "transform"}], revision=2
    )
    assert bad_kind.status == 400, bad_kind.raw
    assert bad_kind.err == "model.invalid_graph", bad_kind.err
    assert "kind" in (bad_kind.message or ""), bad_kind.message

    saved_kind = await put(
        nodes_kind,
        [
            {"id": "e1", "from": "s1", "to": "i1", "kind": "union"},
            {"id": "e2", "from": "i1", "to": "o1"},
            {"id": "e3", "from": "o1", "to": "e1"},
        ],
        revision=2,
    )
    assert saved_kind.status == 200, saved_kind.raw
    assert saved_kind.data["draft_revision"] == 3, saved_kind.raw
    assert [item["kind"] for item in saved_kind.data["edges"]] == [
        "union",
        "stream",
        "stream",
    ], saved_kind.data
    kind_rows = await _fetch_all(
        dsn,
        "SELECT edge_type FROM dfc_model_edge WHERE model_id = %s ORDER BY edge_id",
        ("mdl_struct",),
    )
    assert [row["edge_type"] for row in kind_rows] == ["union", "stream", "stream"], kind_rows


def test_model_structure_invariants(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_structure_invariants)


# --------------------------------------------------------------------------- #
# 9b. 旧扁平 I/O 声明零兼容（架构 §4.2.1、契约 `接口契约.md` :970/:999）
#
# 裁决：旧 `fields` 及 `fields[].children` 不提升、不双读、不回填。保存草稿收到旧键
# 必须 400 `common.bad_param` 并定位 nodes，失败不得推进 draft_revision、不得落节点行。
# --------------------------------------------------------------------------- #
async def _scenario_legacy_io_spec_rejected(api: support.Api, dsn: str) -> None:
    await _seed(dsn, "mdl_legacy_io", owner="admin", draft_revision=1)
    admin = await api.ready_token()

    fields = [
        {"name": "order_id", "business_name": "订单号", "type": "string"},
        {"name": "amount", "business_name": "金额", "type": "float"},
    ]
    modern_input = support.io_structure(fields)
    modern_mapping = support.io_mapping(fields)

    def replace_spec(node_type: str, spec: dict[str, Any]) -> list[dict[str, Any]]:
        nodes = _nodes_ok()
        hit = [node for node in nodes if node["type"] == node_type]
        assert hit, f"夹具里必须有 {node_type} 节点"
        hit[0]["spec"] = spec
        return nodes

    cases = {
        "输入节点只写旧 fields": (
            "input",
            {"fields": fields, "samples": [{"order_id": "o-1", "amount": 10.5}]},
        ),
        "输入节点旧 fields[].children": (
            "input",
            {"fields": [{**fields[0], "children": [{"name": "x", "type": "int"}]}]},
        ),
        "输入节点新旧并存": (
            "input",
            {**{"structure": modern_input, "mapping": modern_mapping}, "fields": fields},
        ),
        "输出节点只写旧 fields": ("output", {"fields": fields}),
    }
    for label, (node_type, spec) in cases.items():
        resp = await api.put(
            "/models/mdl_legacy_io",
            token=admin,
            body={
                "expected_draft_revision": 1,
                "nodes": replace_spec(node_type, spec),
                "edges": _edges_ok(),
            },
        )
        assert resp.status == 400, f"{label} 必须 400：{resp.raw}"
        assert resp.err == "common.bad_param", (label, resp.err, resp.raw)
        # `data.param` 只在 config.DEBUG 下发（dfc/common/errors.py:437），默认不外露；
        # 契约要求的定位信息落在 message 里（节点名 + 字段名 + 新合同名），这里按 message 断言。
        assert resp.data in (None, {"param": "nodes"}), (label, resp.data)
        assert "structure/mapping" in (resp.message or ""), (label, resp.message)
        assert "fields" in (resp.message or ""), (label, resp.message)

    assert await _revision(dsn, "mdl_legacy_io") == 1, "旧声明被拒不得推进 draft_revision"
    rows = await _fetch_all(
        dsn, "SELECT node_id FROM dfc_model_node WHERE model_id = %s", ("mdl_legacy_io",)
    )
    assert rows == [], f"旧声明被拒不得落节点行：{rows}"

    # 对照组：同一模型换成新合同立刻能存（证明拒绝的是旧键，不是这张图本身）
    saved = await api.put(
        "/models/mdl_legacy_io",
        token=admin,
        body={"expected_draft_revision": 1, "nodes": _nodes_ok(), "edges": _edges_ok()},
    )
    assert saved.status == 200, saved.raw
    assert saved.data["draft_revision"] == 2, saved.data


def test_model_legacy_io_spec_rejected(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_legacy_io_spec_rejected)


# --------------------------------------------------------------------------- #
# 9. 混合列表顺序与分页（契约 `接口契约.md` :897）
#
# 口径：先按可见性过滤并去重，再排序，最后才对同一有序集合分页/计数；
# 成员组在前（模型按 updated_at 倒序、同时间 id 字节序；算子无 updated_at，
# 按 op 字节序），共享组随后（只按 id 字节序）。
# --------------------------------------------------------------------------- #
async def _set_model_updated_at(dsn: str, model_id: str, value: str) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_model SET updated_at = %s::timestamptz WHERE id = %s",
        (value, model_id),
    )


async def _scenario_mixed_list_ordering(api: support.Api, dsn: str) -> None:
    # 复用共享资产测试的播种夹具：空间/分类/共享投影的 SQL 细节只维护一处。
    import test_shared_asset_visibility as shared_vis

    ws_member, cat_member = "ws_t55_member", "cat_t55_member"
    ws_shared, cat_shared = "ws_t55_shared", "cat_t55_shared"
    ws_op_member, cat_op_member = "ws_t55_op_member", "cat_t55_op_member"
    ws_op_shared, cat_op_shared = "ws_t55_op_shared", "cat_t55_op_shared"
    await shared_vis._seed_space(dsn, ws_member, cat_member, direction="model")
    await shared_vis._seed_space(dsn, ws_shared, cat_shared, direction="model", shared=True)
    await shared_vis._seed_space(dsn, ws_op_member, cat_op_member, direction="operator")
    await shared_vis._seed_space(
        dsn, ws_op_shared, cat_op_shared, direction="operator", shared=True
    )

    # 成员模型：updated_at 倒序；同一时间戳按 id 字节序（_tie_a 在 _tie_b 前）。
    for model_id, stamp in (
        ("mdl_t55_late", "2026-12-03 10:00:00+08"),
        ("mdl_t55_tie_b", "2026-12-02 10:00:00+08"),
        ("mdl_t55_tie_a", "2026-12-02 10:00:00+08"),
        ("mdl_t55_early", "2026-12-01 10:00:00+08"),
    ):
        await _seed(
            dsn,
            model_id,
            owner="admin",
            name=f"成员模型 {model_id}",
            status="draft",
            workspace_id=ws_member,
            category_id=cat_member,
        )
        await _set_model_updated_at(dsn, model_id, stamp)
    # 成员分类自己也 shared：这些行仍只以成员 DTO 出现一次，不得再以共享项重复。
    await shared_vis._set_shared(dsn, cat_member, True)

    # 共享模型：时间比所有成员行都新；若按时间混排会排到最前，契约要求整组在后。
    for model_id, stamp in (
        ("mdl_t55_shared_b", "2026-12-09 10:00:00+08"),
        ("mdl_t55_shared_a", "2026-12-08 10:00:00+08"),
    ):
        snap = shared_vis._snapshot(
            model_id,
            "v1",
            name=f"共享模型 {model_id}",
            desc="对外安全契约",
            workspace_id=ws_shared,
            input_fields=[{"name": "order_id", "type": "string"}],
            output_fields=[{"name": "order_id", "type": "string"}],
        )
        await shared_vis._seed_model(
            dsn,
            model_id,
            workspace_id=ws_shared,
            category_id=cat_shared,
            status="published",
            current_version="v1",
            versions=[("v1", "published", True, snap)],
            name=f"共享模型 {model_id}",
            desc="对外安全契约",
            owner="admin",
        )
        await _set_model_updated_at(dsn, model_id, stamp)

    admin = await api.ready_token()
    token = await shared_vis._login_normal(api, admin, "t55_member")
    await shared_vis._join(dsn, "t55_member", ws_member)

    resp = await api.get("/models", token=token)
    assert resp.status == 200, resp.raw
    body = resp.data
    assert isinstance(body, list), "GET /models 仍是裸数组，没有 page/size/total"
    ids = [item["id"] for item in body]
    assert ids == [
        "mdl_t55_late",
        "mdl_t55_tie_a",
        "mdl_t55_tie_b",
        "mdl_t55_early",
        "mdl_t55_shared_a",
        "mdl_t55_shared_b",
    ], ids
    assert len(ids) == len(set(ids)) == 6, "成员分类 shared 后不得重复出现同一资产"

    # 过滤后仍按同一规则排序（过滤不能改变组内顺序，也不能把共享项混进成员组）。
    filtered = await api.get(f"/models?workspace_id={ws_member}", token=token)
    assert filtered.status == 200, filtered.raw
    assert [item["id"] for item in filtered.data] == [
        "mdl_t55_late",
        "mdl_t55_tie_a",
        "mdl_t55_tie_b",
        "mdl_t55_early",
    ]

    # 算子：成员组按 op 字节序、共享组整组在后（共享 op 的字典序更小也不得提前）。
    await shared_vis._join(dsn, "t55_member", ws_op_member)
    for op in ("t55_op_b", "t55_op_a", "t55_op_c"):
        await shared_vis._seed_operator(
            dsn, op, workspace_id=ws_op_member, category_id=cat_op_member
        )
    await shared_vis._seed_operator(
        dsn,
        "t55_op_0_shared",
        workspace_id=ws_op_shared,
        category_id=cat_op_shared,
        input_schema={"fields": [{"name": "in", "type": "string", "nullable": True}]},
        output_schema={"fields": [{"name": "out", "type": "string", "nullable": True}]},
    )

    db = Database(dsn, name="dfc-test-t55-read", min_size=1, max_size=2)
    await db.open()
    try:
        rows = await db.fetch_all(
            "SELECT * FROM dfc_user WHERE account = %s", ("t55_member",)
        )
        assert rows, "成员账号不存在"
        user = rows[0]
        # q 过滤只留本用例播种的 4 个算子（隔离内置算子，顺序断言才是确定的）。
        page1 = await operator_service.list_operators(
            db, user, q="t55_op_", page=1, size=2
        )
        page2 = await operator_service.list_operators(
            db, user, q="t55_op_", page=2, size=2
        )
        total = await operator_service.count_operators(db, user, q="t55_op_")
        beyond = await operator_service.list_operators(
            db, user, q="t55_op_", page=3, size=2
        )
    finally:
        await db.close()

    assert [item["op"] for item in page1] == ["t55_op_a", "t55_op_b"], page1
    assert [item["op"] for item in page2] == ["t55_op_c", "t55_op_0_shared"], page2
    assert total == 4, "total 必须是同一过滤后的有序集合大小，不是全量行数"
    assert beyond == [], "分页越界返回空，而不是回绕"


def test_mixed_list_ordering_and_paging(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_mixed_list_ordering)
