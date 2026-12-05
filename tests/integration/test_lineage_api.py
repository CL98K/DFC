"""血缘接口集成测试：真实 HTTP + 真实 PG（契约 §8.8 / §9.8）。

覆盖：`GET /lineage`、`GET /lineage/impact`、`GET /lineage/models`、
`GET /lineage/tables`、`GET /lineage/export`（CSV）、`POST /lineage/unknown`。

数据全部用 SQL 直接造（`dfc_lineage_field` / `dfc_lineage_unknown` + 冻结的 release
快照），不经过血缘解析器——这份测试验的是「库里有什么，接口就该出什么」，与解析器
写得好不好无关。

**路由桥接**：`dfc/web/routes.py` 目前只挂了 P1 的接口，本模块的 handler 还没被 Lead
合并进去（子代理不得改 routes.py）。所以这里在 import 期把各模块的 `ROUTES` 插到
兜底规则 `ApiNotFoundHandler` **之前**（Tornado 首个匹配胜出），拼装出的 app 就是
合并后的样子。Lead 合并进 routes.py 之后，这段桥接会因为「模式已存在」而自动跳过。
"""

from __future__ import annotations

import psycopg

import dfc.web.routes as web_routes
import support
from dfc.web.handlers import lineage as lineage_handler
from dfc.web.handlers import overview as overview_handler
from dfc.web.handlers.ext import alerts as alerts_handler
from dfc.web.handlers.ext import lineage_ops, schedule_list
from dfc.web.handlers.ext import settings as settings_handler

#: 本子代理负责的全部路由（等 Lead 合并进 dfc/web/routes.py）
NEW_ROUTES = [
    *overview_handler.ROUTES,
    *lineage_handler.ROUTES,
    *settings_handler.ROUTES,
    *alerts_handler.ROUTES,
    *schedule_list.ROUTES,
    *lineage_ops.ROUTES,
]

RELEASE_ID = "flw_daily@v12"


def _install_routes() -> None:
    """把本子代理的 ROUTES 插到兜底规则之前；已存在的模式跳过（幂等）。"""
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(p, h) for p, h in NEW_ROUTES if p not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


# ---------------------------------------------------------------------------
# 造数
# ---------------------------------------------------------------------------
_SEED = [
    # 数据源 + 结构（血缘的源表要能对上 dfc_ds_table，补录时才解析得出 ds_id）
    (
        "INSERT INTO dfc_datasource(id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, workspace_id, category_id)"
        " VALUES ('ds_erp', 'ERP 主库', 'mysql', 'MySQL', '10.0.0.1', 'erp', 'reader',"
        " 'connected', 2, '2026-11-14 09:00:00', '2026-11-14 09:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_ds_table(ds_id, table_name, schema_name, comment, row_est,"
        " primary_key, probed_at) VALUES"
        " ('ds_erp', 'orders', 'erp', '订单主表', 1000, 'order_no', '2026-11-14 09:00:00'),"
        " ('ds_erp', 'payments', 'erp', '支付流水', 600, 'pay_id', '2026-11-14 09:00:00')",
        (),
    ),
    # 模型 + 流程 + 冻结 release 快照
    (
        "INSERT INTO dfc_model(id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES ('mdl_order_wide', '订单宽表融合', 'v3', 1, 'published', 'admin', '订单宽表',"
        " '2026-11-10 09:00:00', '2026-11-15 01:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_flow(id, name, status, release, cron, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES ('flw_daily', '订单宽表日跑', 'published', 'v12', '0 2 * * *', 'admin',"
        " '2026-11-10 09:00:00', '2026-11-15 01:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_flow_step(flow_id, step_id, name, kind, model_ref, x, y, w, h)"
        " VALUES ('flw_daily', 's1', '抽取-订单', 'extract', NULL, 100, 100, 200, 100),"
        " ('flw_daily', 's3', '融合-订单宽表', 'transform', 'mdl_order_wide@v3', 300, 100, 200, 100),"
        " ('flw_daily', 's5', '装载-宽表', 'load', NULL, 500, 100, 200, 100)",
        (),
    ),
    (
        "INSERT INTO dfc_flow_edge(flow_id, edge_id, from_step, to_step, role) VALUES"
        " ('flw_daily', 'e1', 's1', 's3', 'stream'),"
        " ('flw_daily', 'e2', 's3', 's5', 'stream')",
        (),
    ),
    (
        "INSERT INTO dfc_flow_step_input(flow_id, step_id, from_step, role) VALUES"
        " ('flw_daily', 's3', 's1', 'stream')",
        (),
    ),
    (
        "INSERT INTO dfc_flow_release(flow_id, release, status, owner, snapshot_json,"
        " created_at, workspace_id) VALUES ('flw_daily', 'v12', 'published', 'admin', '{}',"
        " '2026-11-15 01:00:00', 'ws_test')",
        (),
    ),
    # 字段级血缘：一条两跳 direct、一条 lookup、一条源头 direct
    (
        "INSERT INTO dfc_lineage_field(release_id, step_id, out_field, source_kind,"
        " source_identity, src_ds_id, src_table, src_field, expr, kind) VALUES"
        " (%s, 's1', 'orders_v.order_no', 'field', 'field:ds_erp:erp.orders:order_no',"
        "  'ds_erp', 'erp.orders', 'order_no', '$.order_no', 'direct'),"
        " (%s, 's3', 'dwd.order_detail.order_no', 'field', 'field:ds_erp:orders_v:order_no',"
        "  'ds_erp', 'orders_v', 'order_no', 'orders.order_no', 'direct'),"
        " (%s, 's3', 'dwd.order_detail.customer_name', 'field',"
        "  'field:ds_erp:erp.customers:name', 'ds_erp', 'erp.customers', 'name',"
        "  '$.customer.name', 'lookup')",
        (RELEASE_ID, RELEASE_ID, RELEASE_ID),
    ),
    # 断点：解析不了的字段（内联 Python）
    (
        "INSERT INTO dfc_lineage_unknown(release_id, step_id, field_name, reason)"
        " VALUES (%s, 's3', 'pay_flag', 'inline_python')",
        (RELEASE_ID,),
    ),
    # 血缘里引用的执行（graph.execution_id 取最近一次）
    (
        "INSERT INTO dfc_execution(id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, flow_owner, workspace_id) VALUES ('exe_20261115_0200',"
        " 'flw_daily', 'v12', 'run_a91f3c', 'running', 'cron', 'trace-1',"
        " '2026-11-15 02:00:03', 'admin', 'ws_test')",
        (),
    ),
]


def _seed(dsn: str) -> None:
    """每个测试前把这份血缘数据造好（conftest 每条测试前 TRUNCATE 过全表）。"""
    with psycopg.connect(dsn) as conn:
        for sql, params in _SEED:
            conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    """写库用：`_fetch` 只适合会出结果的 SELECT。"""
    with psycopg.connect(dsn) as conn:
        conn.execute(sql, params)
        conn.commit()


def _header(response, name: str) -> str:
    for key, value in response.headers.items():
        if key.lower() == name.lower():
            return value
    return ""


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _field(payload: dict, name: str) -> dict:
    for item in payload["fields"]:
        if item["out"] == name:
            return item
    raise AssertionError(f"fields[] 里没有 {name}：{payload['fields']}")


# ---------------------------------------------------------------------------
# GET /lineage
# ---------------------------------------------------------------------------
def test_lineage_graph(api_db: str) -> None:
    """全图：模型/发布/执行/汇总/链路/字段/断点，形状严格按 §9.8。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/lineage", token=token)
        assert resp.status == 200, resp.raw
        assert resp.code == 0
        data = resp.data

        assert set(data) == {
            "model",
            "model_name",
            "release",
            "execution_id",
            "summary",
            "chain",
            "fields",
            "unknown",
        }
        assert data["model"] == "mdl_order_wide"
        assert data["model_name"] == "订单宽表融合"
        assert data["release"] == "v12"
        assert data["execution_id"] == "exe_20261115_0200"

        summary = data["summary"]
        assert summary["fields"] == 3
        assert summary["steps"] == 2  # s1 / s3 两步有血缘行
        assert summary["sources"] == 3  # erp.orders / orders_v / erp.customers
        assert summary["unknown"] == 1

        # fields[]：一条两跳链路、一条 lookup
        two_hop = _field(data, "dwd.order_detail.order_no")
        assert two_hop["src"] == "erp.orders.order_no"
        assert two_hop["steps"] == "s1 → s3"
        assert two_hop["kind"] == "direct"
        lookup = _field(data, "dwd.order_detail.customer_name")
        assert lookup["kind"] == "lookup"
        assert lookup["src"] == "erp.customers.name"

        # chain[]：按步骤分组，每步给出映射
        assert [node["step"] for node in data["chain"]] == ["s1", "s3"]
        assert data["chain"][0]["name"] == "抽取-订单"
        assert data["chain"][0]["kind"] == "extract"
        assert data["chain"][0]["maps"] == [
            {
                "src": "erp.orders.order_no",
                "dst": "orders_v.order_no",
                "expr": "$.order_no",
                "kind": "direct",
            }
        ]

        # unknown[]：机器值 reason 要翻成人话
        assert data["unknown"] == [{"field": "pay_flag", "reason": "内联 Python"}]

        # model 参数能显式指定；不存在的模型 404
        same = await api.get("/lineage?model=mdl_order_wide", token=token)
        assert same.data["model"] == "mdl_order_wide"
        missing = await api.get("/lineage?model=mdl_nope", token=token)
        assert missing.status == 404
        assert missing.err == "model.not_found"

        # 普通用户有「血缘/查看与导出」权限，但不是这个业务空间的成员：
        # 按契约「不可见 = 不存在」，读不到任何血缘（404，而不是空图）。
        await api.create_user(token, "bob", role="normal", password="DfcBob#2026")
        bob = await api.login_token("bob", password="DfcBob#2026")
        hidden = await api.get("/lineage?model=mdl_order_wide", token=bob)
        assert hidden.status == 404, hidden.raw
        assert hidden.err == "model.not_found"
        # 不带 model 也挑不到不可见的模型：退化成空图，不能漏出别人的模型
        blank = await api.get("/lineage", token=bob)
        assert blank.status == 200, blank.raw
        assert blank.data["model"] == ""
        assert blank.data["fields"] == []
        assert (await api.get("/lineage/models", token=bob)).data == []
        # 影响面同样按可见性过滤
        hidden_impact = await api.get("/lineage/impact?field=dwd.order_detail.order_no", token=bob)
        assert hidden_impact.data["upstream"] == []
        assert hidden_impact.data["models"] == []

        # 加进这个业务空间后就能看了
        with psycopg.connect(api_db) as conn:
            conn.execute(
                "INSERT INTO dfc_workspace_member"
                " (workspace_id, user_id, status, added_by, added_at)"
                " SELECT %s, id, 'active', %s, NOW() FROM dfc_user WHERE account = %s"
                " ON CONFLICT (workspace_id, user_id)"
                " DO UPDATE SET status = 'active', removed_at = NULL",
                ("ws_test", "pytest", "bob"),
            )
            conn.commit()
        ok = await api.get("/lineage?model=mdl_order_wide", token=bob)
        assert ok.status == 200, ok.raw
        assert ok.data["model"] == "mdl_order_wide"
        assert (await api.get("/lineage/models", token=bob)).data == [
            {"id": "mdl_order_wide", "name": "订单宽表融合", "version": "v3"}
        ]

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET /lineage/impact
# ---------------------------------------------------------------------------
def test_lineage_impact(api_db: str) -> None:
    """影响面：向上追到源表字段、带上涉及模型与执行；缺 field 400。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/lineage/impact?field=dwd.order_detail.order_no", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["field"] == "dwd.order_detail.order_no"
        assert "erp.orders.order_no" in data["upstream"]
        assert data["downstream"] == []
        assert data["models"] == [
            {"id": "mdl_order_wide", "name": "订单宽表融合", "version": "v3"}
        ]
        assert [e["id"] for e in data["executions"]] == ["exe_20261115_0200"]
        # 短链一眼看到底：不能标截断，否则提示会变成噪音
        assert data["truncated"] is False
        assert data["stopped_reason"] is None
        assert data["max_hops"] == 32

        bad = await api.get("/lineage/impact", token=token)
        assert bad.status == 400
        assert bad.err == "lineage.field_required"

    _seed(api_db)
    _run(api_db, _scenario)


def test_lineage_impact_truncated(api_db: str) -> None:
    """超过 32 跳的链：结果要如实标「没展开完」，别把截断装成「影响面就这么大」。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        # 造一条 40 跳的直链：chain.f40 ← chain.f39 ← … ← chain.f00（同一 release 内）。
        # 32 跳上限落在 chain.f08 那一跳，chain.f07 及其上游必须「没返回但被告知」。
        with psycopg.connect(api_db) as conn:
            for i in range(1, 41):
                conn.execute(
                    "INSERT INTO dfc_lineage_field(release_id, step_id, out_field, source_kind,"
                    " source_identity, src_ds_id, src_table, src_field, expr, kind)"
                    " VALUES (%s, 's3', %s, 'field', %s, 'ds_erp', 'chain', %s, '', 'direct')",
                    (
                        RELEASE_ID,
                        f"chain.f{i:02d}",
                        f"field:chain:f{i:02d}",
                        f"f{i - 1:02d}",
                    ),
                )
            conn.commit()

        deep = await api.get("/lineage/impact?field=chain.f40&size=50", token=token)
        assert deep.status == 200, deep.raw
        data = deep.data
        assert data["truncated"] is True, "撞上跳数上限必须标 truncated"
        assert data["stopped_reason"] == "hops_limit", data["stopped_reason"]
        assert data["max_hops"] == 32
        # 原有节点照旧返回：32 跳以内的上游都在，截断不是「干脆不给」
        assert data["total"] == 32, data["total"]
        assert "chain.f39" in data["upstream"], data["upstream"][:3]
        assert "chain.f08" in data["upstream"], "到上限那一层的结果不能丢"

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET /lineage/impact-report（架构设计「变更影响报告」）
# ---------------------------------------------------------------------------
def test_lineage_impact_report(api_db: str) -> None:
    """变更影响报告：两个 release 的血缘 diff + 被删/被改字段的下游影响面。

    基线（只有一版）时整份血缘都算新增，`baseline=True`；补一版 v13 后按
    `(step_id, out_field)` 分出新增 / 删除 / 来源变更，并对旧字段名追下游。
    """
    v13 = "flw_daily@v13"

    async def _scenario(api) -> None:
        token = await api.ready_token()

        # 1) 只有 v12 一版：基线为空，整份血缘都是「新增」，没有下游可追
        base = await api.get("/lineage/impact-report?model=mdl_order_wide", token=token)
        assert base.status == 200, base.raw
        data = base.data
        assert set(data) == {
            "model",
            "model_name",
            "flow",
            "flow_name",
            "from_release",
            "to_release",
            "baseline",
            "summary",
            "changes",
            "downstream",
            "releases",
        }
        assert data["model"] == "mdl_order_wide"
        assert data["flow"] == "flw_daily"
        assert data["flow_name"] == "订单宽表日跑"
        assert data["baseline"] is True
        assert (data["from_release"], data["to_release"]) == ("", "v12")
        assert data["summary"]["added"] == 3
        assert data["summary"]["removed"] == 0
        assert data["summary"]["changed"] == 0
        assert data["summary"]["downstream"] == 0
        assert [r["release"] for r in data["releases"]] == ["v12"]

        # 2) 造 v13：改一条来源、删一条、加一条，另加一条两版都有的下游消费
        with psycopg.connect(api_db) as conn:
            conn.execute(
                "INSERT INTO dfc_flow_release(flow_id, release, status, owner,"
                " snapshot_json, created_at, workspace_id) VALUES ('flw_daily', 'v13',"
                " 'published', 'admin', '{}', '2026-11-20 01:00:00', 'ws_test')"
            )
            conn.execute(
                "INSERT INTO dfc_lineage_field(release_id, step_id, out_field,"
                " source_kind, source_identity, src_ds_id, src_table, src_field, expr, kind)"
                " VALUES (%s, 's1', 'orders_v.order_no', 'field',"
                " 'field:ds_erp:erp.orders:order_no', 'ds_erp', 'erp.orders', 'order_no',"
                " '$.order_no', 'direct')",
                (v13,),
            )
            # 来源变了：orders_v.order_no → erp.orders.order_key（字段名没变）
            conn.execute(
                "INSERT INTO dfc_lineage_field(release_id, step_id, out_field,"
                " source_kind, source_identity, src_ds_id, src_table, src_field, expr, kind)"
                " VALUES (%s, 's3', 'dwd.order_detail.order_no', 'field',"
                " 'field:ds_erp:erp.orders:order_key', 'ds_erp', 'erp.orders', 'order_key',"
                " 'orders.order_key', 'direct')",
                (v13,),
            )
            # 新增一个结果字段
            conn.execute(
                "INSERT INTO dfc_lineage_field(release_id, step_id, out_field,"
                " source_kind, source_identity, src_ds_id, src_table, src_field, expr, kind)"
                " VALUES (%s, 's3', 'dwd.order_detail.pay_amount', 'field',"
                " 'field:ds_erp:erp.payments:amount', 'ds_erp', 'erp.payments', 'amount',"
                " 'payments.amount', 'lookup')",
                (v13,),
            )
            # 两版都有的下游消费：报表明细读 dwd.order_detail 的两个字段
            for release in ("v12", "v13"):
                conn.execute(
                    "INSERT INTO dfc_lineage_field(release_id, step_id, out_field,"
                    " source_kind, source_identity, src_ds_id, src_table, src_field, expr, kind)"
                    " VALUES (%s, 's5', 'rpt.order_daily.order_no', 'field',"
                    " 'field:ds_erp:dwd.order_detail:order_no', 'ds_erp',"
                    " 'dwd.order_detail', 'order_no', 'order_detail.order_no', 'direct')",
                    (release,),
                )
                conn.execute(
                    "INSERT INTO dfc_lineage_field(release_id, step_id, out_field,"
                    " source_kind, source_identity, src_ds_id, src_table, src_field, expr, kind)"
                    " VALUES (%s, 's5', 'rpt.order_daily.customer_name', 'field',"
                    " 'field:ds_erp:dwd.order_detail:customer_name', 'ds_erp',"
                    " 'dwd.order_detail', 'customer_name', 'order_detail.customer_name',"
                    " 'direct')",
                    (release,),
                )
            conn.commit()

        resp = await api.get("/lineage/impact-report?model=mdl_order_wide", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["baseline"] is False
        assert (data["from_release"], data["to_release"]) == ("v12", "v13")
        assert [r["release"] for r in data["releases"]] == ["v12", "v13"]
        assert data["to_release"] == "v13"

        added = data["changes"]["added"]
        removed = data["changes"]["removed"]
        changed = data["changes"]["changed"]
        assert [(c["step"], c["field"]) for c in added] == [
            ("s3", "dwd.order_detail.pay_amount")
        ]
        assert added[0]["to_src"] == "erp.payments.amount"
        assert added[0]["kind"] == "lookup"
        assert added[0]["step_name"] == "融合-订单宽表"
        assert [c["field"] for c in removed] == ["dwd.order_detail.customer_name"]
        assert removed[0]["from_src"] == "erp.customers.name"
        assert removed[0]["to_src"] == ""
        assert [c["field"] for c in changed] == ["dwd.order_detail.order_no"]
        assert changed[0]["from_src"] == "orders_v.order_no"
        assert changed[0]["to_src"] == "erp.orders.order_key"

        # 下游：被删/被改的旧字段名各追一次（删的在前面），每个下游字段只出现一次
        assert data["downstream"] == [
            {"field": "rpt.order_daily.customer_name", "via": "dwd.order_detail.customer_name"},
            {"field": "rpt.order_daily.order_no", "via": "dwd.order_detail.order_no"},
        ], data["downstream"]
        assert data["summary"] == {
            "added": 1,
            "removed": 1,
            "changed": 1,
            "downstream": 2,
            "probed": 2,
            "truncated": False,
        }

        # 3) 显式指定两端：同版比同版没有改动
        same = await api.get(
            "/lineage/impact-report?model=mdl_order_wide&from_release=v12"
            "&to_release=v12",
            token=token,
        )
        assert same.status == 200, same.raw
        assert same.data["summary"] == {
            "added": 0,
            "removed": 0,
            "changed": 0,
            "downstream": 0,
            "probed": 0,
            "truncated": False,
        }

        # 只给起点：自动比到最新一版
        forward = await api.get(
            "/lineage/impact-report?model=mdl_order_wide&from_release=v12", token=token
        )
        assert (forward.data["from_release"], forward.data["to_release"]) == ("v12", "v13")

        # 不存在的 release 404（不静默回退，否则报告会假装比过某一版）
        miss = await api.get(
            "/lineage/impact-report?model=mdl_order_wide&to_release=v99", token=token
        )
        assert miss.status == 404, miss.raw
        assert miss.err == "flow.release_not_found"
        assert "v99" in miss.message

        # 不可见的模型按「不存在」处理（与其它血缘读入口同一套空间纪律）
        await api.create_user(token, "bob", role="normal", password="DfcBob#2026")
        bob = await api.login_token("bob", password="DfcBob#2026")
        hidden = await api.get("/lineage/impact-report?model=mdl_order_wide", token=bob)
        assert hidden.status == 404, hidden.raw
        assert hidden.err == "model.not_found"
        # 不传 model 也挑不到别人的模型：形状完整的空报告
        blank = await api.get("/lineage/impact-report", token=bob)
        assert blank.status == 200, blank.raw
        assert blank.data["model"] == ""
        assert blank.data["summary"]["added"] == 0
        assert blank.data["changes"] == {"added": [], "removed": [], "changed": []}

    _seed(api_db)
    try:
        _run(api_db, _scenario)
    finally:
        with psycopg.connect(api_db) as conn:
            conn.execute("DELETE FROM dfc_lineage_field WHERE release_id = %s", (v13,))
            # 报表那两行两版都插了，v13 的整段删除只带走一半，这里按字段名补干净
            conn.execute(
                "DELETE FROM dfc_lineage_field WHERE out_field IN"
                " ('rpt.order_daily.order_no', 'rpt.order_daily.customer_name')"
            )
            conn.execute(
                "DELETE FROM dfc_flow_release WHERE flow_id = 'flw_daily' AND release = 'v13'"
            )
            conn.commit()


# ---------------------------------------------------------------------------
# 下拉与 CSV
# ---------------------------------------------------------------------------
def test_lineage_models_and_tables(api_db: str) -> None:
    """下拉只列可见业务空间：别的空间的库表不能出现在 `/lineage/tables` 里。

    `dfc_ds_table` 没有 workspace 列，可见性只能从它所属的 `dfc_datasource` 上取——
    这正是曾经漏掉过滤、把全部空间的 `库.表` 发给任意登录账号的地方。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()
        models = await api.get("/lineage/models", token=token)
        assert models.status == 200, models.raw
        assert models.data == [
            {"id": "mdl_order_wide", "name": "订单宽表融合", "version": "v3"}
        ]

        tables = await api.get("/lineage/tables", token=token)
        assert tables.status == 200, tables.raw
        assert tables.data == ["erp.orders", "erp.payments"]

        # 造另一个业务空间：数据源与表都落在 ws_other。
        _execute(
            api_db,
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at, direction, module_type)"
            " VALUES ('ws_other', '另一个业务空间', 'active', 1, 'pytest', NOW(), 'lineage', 'business')",
        )
        _execute(
            api_db,
            "INSERT INTO dfc_asset_classification"
            " (id, workspace_id, name, shared, revision, created_by, created_at)"
            " VALUES ('cat_other', 'ws_other', '别处分类', false, 1, 'pytest', NOW())",
        )
        _execute(
            api_db,
            "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_user,"
            " created_at, updated_at, workspace_id, category_id) VALUES ('ds_other', '别处数据源',"
            " 'mysql', 'MySQL', '10.0.0.2', 'reader', NOW(), NOW(), 'ws_other', 'cat_other')",
        )
        _execute(
            api_db,
            "INSERT INTO dfc_ds_table (ds_id, table_name, schema_name, probed_at)"
            " VALUES ('ds_other', 'secret_table', 'other', NOW())",
        )

        # 普通账号只属于 ws_test（引导时建立的成员关系不覆盖后建的账号）。
        created = await api.create_user(
            token, "tables_bob", role="normal", password="Tables#2026aa"
        )
        assert created.status == 201, created.raw
        _execute(
            api_db,
            "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
            " added_at) SELECT 'ws_test', id, 'active', 'pytest', NOW()"
            " FROM dfc_user WHERE account = 'tables_bob'"
            " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active',"
            " removed_at = NULL",
        )
        bob = await api.login_token("tables_bob", "Tables#2026aa")
        seen = await api.get("/lineage/tables", token=bob)
        assert seen.status == 200, seen.raw
        assert seen.data == ["erp.orders", "erp.payments"], seen.data
        assert "other.secret_table" not in seen.data

    _seed(api_db)
    _run(api_db, _scenario)


def test_lineage_kind_unknown_kept(api_db: str) -> None:
    """闭集（`direct` / `lookup`）之外的解析方式进 `unknown` 清单，不被静默改写。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        _execute(
            api_db,
            "INSERT INTO dfc_lineage_field (release_id, step_id, out_field, source_kind,"
            " source_identity, src_ds_id, src_table, src_field, expr, kind) VALUES"
            " (%s, 's3', 'dwd.order_detail.legacy_flag', 'field',"
            "  'field:ds_erp:erp.orders:flag', 'ds_erp', 'erp.orders', 'flag',"
            "  '$.flag', 'derived')",
            (RELEASE_ID,),
        )
        try:
            graph = await api.get("/lineage?model=mdl_order_wide", token=token)
            assert graph.status == 200, graph.raw
            field = _field(graph.data, "dwd.order_detail.legacy_flag")
            assert field["kind"] == "unknown", field
            reasons = {item["field"]: item["reason"] for item in graph.data["unknown"]}
            assert reasons["dwd.order_detail.legacy_flag"] == "无法识别的解析方式：derived", reasons
        finally:
            _execute(
                api_db,
                "DELETE FROM dfc_lineage_field WHERE release_id = %s"
                " AND out_field = 'dwd.order_detail.legacy_flag'",
                (RELEASE_ID,),
            )
        # 删掉那条认不出来的关系后，断点清单回到最初的一条。
        after = await api.get("/lineage?model=mdl_order_wide", token=token)
        assert after.status == 200, after.raw
        assert after.data["unknown"] == [{"field": "pay_flag", "reason": "内联 Python"}], (
            after.data["unknown"]
        )

    _seed(api_db)
    _run(api_db, _scenario)


def test_lineage_export_csv(api_db: str) -> None:
    """导出是 CSV 纯文本，不是 JSON 信封（§3.1 的明确例外）。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/lineage/export?model=mdl_order_wide", token=token)
        assert resp.status == 200, resp.raw
        assert _header(resp, "Content-Type") == "text/csv; charset=utf-8"
        assert "attachment" in _header(resp, "Content-Disposition")

        # support.Response.raw 已经是 str（已按响应头解码），直接 lstrip BOM
        text = resp.raw.lstrip("\ufeff")
        lines = [line for line in text.splitlines() if line.strip()]
        assert lines[0] == "结果字段,源表.字段,经过 step,解析方式"
        assert len(lines) == 4  # 表头 + 3 个字段
        assert any(
            line.startswith("dwd.order_detail.order_no,erp.orders.order_no,s1 → s3,direct")
            for line in lines[1:]
        )

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# POST /lineage/unknown
# ---------------------------------------------------------------------------
def test_lineage_fill_unknown(api_db: str) -> None:
    """人工补录：落库 + 审计留痕 + 断点消失；缺字段 400、目标不存在 404。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.post(
            "/lineage/unknown",
            token=token,
            body={
                "field": "pay_flag",
                "src": "erp.payments.pay_flag",
                "steps": "s3",
                "kind": "lookup",
                "note": "页面确认：支付标记来自支付流水",
            },
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        # 返回的是补录后的血缘全图，且这个断点已经消失
        assert set(data) >= {"model", "summary", "chain", "fields", "unknown"}
        assert data["unknown"] == []
        filled = _field(data, "pay_flag")
        assert filled["src"] == "erp.payments.pay_flag"
        assert filled["kind"] == "lookup"
        assert filled["steps"] == "s3"

        # 落库：source_kind 变成 field，note 固定带「人工补录：」前缀
        rows = _fetch(
            api_db,
            "SELECT source_kind, src_table, src_field, expr FROM dfc_lineage_field"
            " WHERE out_field = %s",
            ("pay_flag",),
        )
        assert len(rows) == 1
        source_kind, src_table, src_field, expr = rows[0]
        assert source_kind == "field"
        assert (src_table, src_field) == ("erp.payments", "pay_flag")
        assert expr.startswith("人工补录：")

        # 审计留痕
        audits = _fetch(
            api_db,
            "SELECT action, target FROM dfc_audit WHERE action = %s",
            ("人工补录血缘",),
        )
        assert len(audits) == 1
        assert "pay_flag" in audits[0][1]

        # 字段/来源缺一不可
        bad = await api.post("/lineage/unknown", token=token, body={"field": "pay_flag"})
        assert bad.status == 400
        assert bad.err == "lineage.fields_required"

        # 不在断点清单里的字段不许凭空编血缘
        miss = await api.post(
            "/lineage/unknown",
            token=token,
            body={"field": "not_a_break", "src": "erp.orders.not_a_break"},
        )
        assert miss.status == 404
        assert miss.err == "lineage.unknown_not_found"

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 报告级 truncated 必须汇总字段级截断（契约 §9.8 / 接口契约.md:1490）
# ---------------------------------------------------------------------------
#: 契约 §9.8（`接口契约.md:1490`）：报告最多为 20 个不同字段追下游。
MAX_REPORT_PROBES = 20
#: `impact()` 的跳数上限（`dfc/services/lineage/lineage.py` 的 `MAX_HOPS`）。
MAX_HOPS = 32
#: 长链长度：必须超过跳数上限，字段级才会 truncated=hops_limit。
CHAIN_LEN = MAX_HOPS + 8
#: 长链字段名前缀，清理时按它删。
CHAIN_PREFIX = "trunc"
V13 = "flw_daily@v13"


def _lineage_row(
    conn,
    release: str,
    step: str,
    out_field: str,
    table: str,
    field: str,
    *,
    kind: str = "direct",
) -> None:
    conn.execute(
        "INSERT INTO dfc_lineage_field(release_id, step_id, out_field, source_kind,"
        " source_identity, src_ds_id, src_table, src_field, expr, kind)"
        " VALUES (%s, %s, %s, 'field', %s, 'ds_erp', %s, %s, '', %s)",
        (release, step, out_field, f"field:ds_erp:{table}:{field}", table, field, kind),
    )


def _seed_v13(dsn: str, *, customer_name: bool = True) -> None:
    """造 v13：v12 的镜像，只改 `dwd.order_detail.order_no` 的来源，按需删 `customer_name`。

    镜像意味着除这两处外与 v12 完全一致，`impact-report` 的 diff 才只剩要验的那几条。
    """
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_flow_release(flow_id, release, status, owner,"
            " snapshot_json, created_at, workspace_id) VALUES ('flw_daily', 'v13',"
            " 'published', 'admin', '{}', '2026-11-20 01:00:00', 'ws_test')"
        )
        _lineage_row(conn, V13, "s1", "orders_v.order_no", "erp.orders", "order_no")
        _lineage_row(conn, V13, "s3", "dwd.order_detail.order_no", "erp.orders", "order_key")
        if customer_name:
            _lineage_row(
                conn,
                V13,
                "s3",
                "dwd.order_detail.customer_name",
                "erp.customers",
                "name",
                kind="lookup",
            )
        conn.commit()


def _seed_chain(
    dsn: str,
    length: int = CHAIN_LEN,
    start: tuple[str, str] = ("dwd.order_detail", "order_no"),
) -> None:
    """从 `start` 字段往下接 `length` 跳下游链；两版都插，避免自己造出 diff。"""
    with psycopg.connect(dsn) as conn:
        for release in (RELEASE_ID, V13):
            table, field = start
            for i in range(1, length + 1):
                _lineage_row(conn, release, "s5", f"{CHAIN_PREFIX}.d{i:02d}", table, field)
                table, field = CHAIN_PREFIX, f"d{i:02d}"
        conn.commit()


def _drop_report_fixture(dsn: str) -> None:
    """撤掉上述造数（conftest 每条测试前会 TRUNCATE，这里是双保险）。"""
    with psycopg.connect(dsn) as conn:
        conn.execute("DELETE FROM dfc_lineage_field WHERE release_id = %s", (V13,))
        conn.execute(
            "DELETE FROM dfc_lineage_field WHERE out_field LIKE %s",
            (f"{CHAIN_PREFIX}.%",),
        )
        conn.execute(
            "DELETE FROM dfc_flow_release WHERE flow_id = 'flw_daily' AND release = 'v13'"
        )
        conn.commit()


async def _report(api, token: str) -> dict:
    resp = await api.get("/lineage/impact-report?model=mdl_order_wide", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


async def _impact(api, token: str, field: str) -> dict:
    resp = await api.get(f"/lineage/impact?field={field}&size=200", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


def test_lineage_impact_report_aggregates_field_truncation(api_db: str) -> None:
    """任一字段级 `impact()` 被跳数上限截断 → 报告的总 `truncated` 必须为 true。

    契约 §9.8（`接口契约.md:1490`）：总 `truncated=true` 表示报告级 20 字段预算耗尽，**或**
    任一字段级 `impact()` 因分页、探针预算、跳数上限截断。这里让报告只探查 1 个字段
    （远未触及 20 字段预算），而该字段的下游链长于跳数上限：此时报告若仍标
    `truncated=false`，等于把「没查全」说成「影响面就这么大」。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()
        _seed_v13(api_db)
        # 只有来源变更一个字段（added/removed 为空），再给它接一条超过跳数上限的下游链
        _seed_chain(api_db)

        data = await _report(api, token)
        summary = data["summary"]
        assert [c["field"] for c in data["changes"]["changed"]] == [
            "dwd.order_detail.order_no"
        ]
        assert data["changes"]["added"] == []
        assert data["changes"]["removed"] == []
        # 报告级 20 字段预算远未耗尽 → 此时的截断只可能来自字段级（原因可辨）
        assert summary["probed"] == 1
        assert summary["probed"] < MAX_REPORT_PROBES

        field = await _impact(api, token, "dwd.order_detail.order_no")
        assert field["truncated"] is True, "下游链 40 跳，字段级必须自己说没展开完"
        assert field["stopped_reason"] == "hops_limit"
        assert field["max_hops"] == MAX_HOPS
        assert len(field["downstream"]) == MAX_HOPS, field["downstream"][-3:]
        # 截断不是「干脆不给」：到上限那一层仍返回，更深的节点才没有
        assert f"{CHAIN_PREFIX}.d{MAX_HOPS:02d}" in field["downstream"]
        assert f"{CHAIN_PREFIX}.d{MAX_HOPS + 1:02d}" not in field["downstream"]

        assert summary["truncated"] is True, (
            "字段级 impact() 已因跳数上限截断，报告不能标成完整"
            "（契约 接口契约.md:1490）"
        )
        assert summary["downstream"] == len(data["downstream"]) == MAX_HOPS

    _seed(api_db)
    try:
        _run(api_db, _scenario)
    finally:
        _drop_report_fixture(api_db)


def test_lineage_impact_report_not_truncated_when_fields_complete(api_db: str) -> None:
    """两层都没截断时报告才是完整的：字段级未截断 → 总 `truncated=false`。

    与上一个用例只差下游链长短，用来证明总标志不是「恒 true」（契约 `接口契约.md:1490`）。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()
        _seed_v13(api_db)
        short = MAX_HOPS // 8  # 4 跳，远未到上限
        _seed_chain(api_db, length=short)

        data = await _report(api, token)
        summary = data["summary"]
        assert summary["probed"] == 1

        field = await _impact(api, token, "dwd.order_detail.order_no")
        assert len(field["downstream"]) == short
        assert field["truncated"] is False, field["stopped_reason"]
        assert field["stopped_reason"] is None

        assert summary["downstream"] == short
        assert summary["truncated"] is False, (
            "报告级预算没耗尽、字段级也没截断，总标志只能是 false"
            "（契约 接口契约.md:1490）"
        )

    _seed(api_db)
    try:
        _run(api_db, _scenario)
    finally:
        _drop_report_fixture(api_db)


def test_lineage_impact_report_aggregates_partial_field_truncation(api_db: str) -> None:
    """多个被删/被改字段里只有一个截断，总标志也要为 true，且原因可定位到具体字段。

    契约 §9.8（`接口契约.md:1490`）是「任一」字段级截断即汇总。这里探查 2 个字段：
    `customer_name`（被删、无下游，未截断）与 `order_no`（来源变更、40 跳，撞上限）。
    断言总标志 true 的同时逐一核对字段级 `truncated`，证明不是「有探查就当截断」。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()
        _seed_v13(api_db, customer_name=False)
        _seed_chain(api_db)

        data = await _report(api, token)
        summary = data["summary"]
        assert [c["field"] for c in data["changes"]["removed"]] == [
            "dwd.order_detail.customer_name"
        ]
        assert [c["field"] for c in data["changes"]["changed"]] == [
            "dwd.order_detail.order_no"
        ]
        assert summary["probed"] == 2
        assert summary["probed"] < MAX_REPORT_PROBES

        clean = await _impact(api, token, "dwd.order_detail.customer_name")
        assert clean["truncated"] is False, clean["stopped_reason"]
        deep = await _impact(api, token, "dwd.order_detail.order_no")
        assert deep["truncated"] is True
        assert deep["stopped_reason"] == "hops_limit"
        assert len(deep["downstream"]) == MAX_HOPS

        # 只有一个字段没查全，但报告必须如实标不完整；截断那条仍在 downstream 里出现
        assert summary["truncated"] is True, (
            "2 个探查字段里有 1 个没查全，总标志就必须为 true"
            "（契约 接口契约.md:1490）"
        )
        assert [d["via"] for d in data["downstream"]] == [
            "dwd.order_detail.order_no"
        ] * MAX_HOPS

    _seed(api_db)
    try:
        _run(api_db, _scenario)
    finally:
        _drop_report_fixture(api_db)
