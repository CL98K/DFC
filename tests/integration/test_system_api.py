"""系统类接口集成测试：真实 HTTP + 真实 PG（契约 §8.1 / §8.8 / §9.1 / §9.8）。

覆盖：`GET /overview`、`GET|PUT /settings`、`GET /alerts`、`POST /alerts/{id}/ack`、
`GET /schedule`。

「全局搜索」按用户要求（2026-11-23）整体移除：`GET /api/v1/search` 的前后端实现与
本节用例已删除，与契约 §8.8 / §9.8 的 `GET /search` 条目形成已知偏差（见验收报告）。

数据全部用 SQL 直造，验的是「库里有什么，接口就该出什么」：

- 概览的 `models` / `flows` **必须是真实计数**（DEMO 里写死的 3 / 2 是 §10 缺陷清单
  第 8 条），所以这里造 2 个模型、2 条流程，断言拿到 2 / 2；
- `datasources_error` 用 `status <> 'connected'` 算（NULL 也算异常）；
- 告警的 `level` / `status` 在库里是机器值（`critical|warning|info`、
  `open|acked`），接口必须翻成中文（`严重|警告|提示`、`待确认|已确认`；语义是「确认」
  不是「解决」，旧文案 `未处理|已处理` 只作为查询别名保留）；

**路由桥接**：`dfc/web/routes.py` 目前只挂了 P1 的接口，本子代理的 handler 还没被
Lead 合并进去（子代理不得改 routes.py）。这里在 import 期把各模块的 `ROUTES` 插到
兜底规则 `ApiNotFoundHandler` **之前**（Tornado 首个匹配胜出），拼出来的 app 就是合并
后的样子；Lead 合并之后这段桥接会因为「模式已存在」自动跳过。
"""

from __future__ import annotations

import uuid

import psycopg

import dfc.web.routes as web_routes
import support
from dfc.common import timeutil
from dfc.services.setting import BUSINESS_KEYS, CONCURRENCY_KEYS, META_KEYS, RETENTION_KEYS
from dfc.web.handlers import lineage as lineage_handler
from dfc.web.handlers import overview as overview_handler
from dfc.web.handlers.ext import alerts as alerts_handler
from dfc.web.handlers.ext import lineage_ops, schedule_list
from dfc.web.handlers.ext import ops as ops_handler
from dfc.web.handlers.ext import settings as settings_handler

#: 本子代理负责的全部路由（等 Lead 合并进 dfc/web/routes.py）
NEW_ROUTES = [
    *overview_handler.ROUTES,
    *lineage_handler.ROUTES,
    *settings_handler.ROUTES,
    *alerts_handler.ROUTES,
    # `/ops/alerts` 与 `/alerts` 共用同一份等级映射，回归要跑同一条历史中文等级数据
    *ops_handler.ROUTES,
    *schedule_list.ROUTES,
    *lineage_ops.ROUTES,
]

def _today() -> str:
    """当天口径必须在使用时取，不能在 import 时冻结（跨零点会与接口默认日期错开）。"""
    return timeutil.now().strftime("%Y-%m-%d")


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
    # 数据源：1 个正常、1 个异常 → datasources=2 / datasources_error=1
    (
        "INSERT INTO dfc_datasource(id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, workspace_id, category_id) VALUES"
        " ('ds_erp', 'ERP 主库', 'mysql', 'MySQL', '10.0.0.1', 'erp', 'reader',"
        "  'connected', 1, '2026-11-14 09:00:00', '2026-11-14 09:00:00', 'ws_test', 'cat_test'),"
        " ('ds_crm', 'CRM 库', 'mysql', 'MySQL', '10.0.0.2', 'crm', 'reader',"
        "  'error', 0, '2026-11-14 09:00:00', '2026-11-14 09:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_ds_table(ds_id, table_name, schema_name, comment, row_est,"
        " primary_key, probed_at) VALUES"
        " ('ds_erp', 'orders', 'erp', '订单主表', 1000, 'order_no', '2026-11-14 09:00:00')",
        (),
    ),
    # 模型 2 个、流程 2 条 → 概览必须数出 2 / 2（不是 DEMO 的 3 / 2）
    # `mdl_order_wide` 带 `current_version`：概览的「已发布」按线上指针计（契约 §8.3 `:847`），
    # 只有 status='published' 而没有指针的行不算在线
    (
        "INSERT INTO dfc_model(id, name, version, draft_revision, status, owner, descr,"
        " current_version, created_at, updated_at, workspace_id, category_id) VALUES"
        " ('mdl_order_wide', '订单宽表融合', 'v3', 1, 'published', 'admin', '订单宽表',"
        "  'v3', '2026-11-10 09:00:00', '2026-11-15 01:00:00', 'ws_test', 'cat_test'),"
        " ('mdl_refund', '退款明细融合', 'v1', 1, 'draft', 'admin', '退款明细',"
        "  NULL, '2026-11-10 09:00:00', '2026-11-13 01:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_flow(id, name, status, release, cron, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES ('flw_daily', '订单宽表日跑', 'published', 'v12', '0 2 * * *', 'admin',"
        " '2026-11-10 09:00:00', '2026-11-15 01:00:00', 'ws_test', 'cat_test'),"
        " ('flw_refund', '退款日跑', 'draft', NULL, NULL, 'admin',"
        " '2026-11-10 09:00:00', '2026-11-12 01:00:00', 'ws_test', 'cat_test')",
        (),
    ),
    (
        "INSERT INTO dfc_flow_step(flow_id, step_id, name, kind, model_ref, topic_out,"
        " read_json, write_json, descr, x, y, w, h) VALUES"
        " ('flw_daily', 's1', '抽取-订单', 'extract', NULL, NULL,"
        "  '{\"ds_id\":\"ds_erp\",\"table\":\"orders\"}', NULL, '抽订单', 100, 100, 200, 100),"
        " ('flw_daily', 's3', '融合-订单宽表', 'transform', 'mdl_order_wide@v3', NULL,"
        "  NULL, NULL, '融合', 300, 100, 200, 100),"
        " ('flw_daily', 's5', '装载-宽表', 'load', NULL, NULL, NULL,"
        "  '{\"ds_id\":\"ds_erp\",\"table\":\"dwd_order_detail\",\"mode\":\"upsert\"}',"
        "  '装载', 500, 100, 200, 100)",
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
    # 节点：2 在线 + 1 掉线 → nodes_online=2 / nodes_total=3
    (
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
        " os_username_cipher, os_password_cipher) VALUES"
        " ('nd_1', 'node-1', '10.0.1.1', 'online', '2026-11-10 09:00:00', '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD'),"
        " ('nd_2', 'node-2', '10.0.1.2', 'online', '2026-11-10 09:00:00', '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD'),"
        " ('nd_3', 'node-3', '10.0.1.3', 'lost', '2026-11-10 09:00:00', '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (),
    ),
    # 执行：今天 1 条在跑（today_rows=1000）、另有 4 条历史
    (
        "INSERT INTO dfc_execution(id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, elapsed_ms, blocks_done, blocks_total, rows_total,"
        " steps_done, steps_total, flow_owner, workspace_id) VALUES"
        " ('exe_today', 'flw_daily', 'v12', 'run_alpha', 'running', 'cron', 'trace-t',"
        "  %s, 60000, 1, 3, 1000, 1, 3, 'admin', 'ws_test'),"
        " ('exe_h1', 'flw_daily', 'v12', 'run_alpha', 'success', 'cron', 'trace-1',"
        "  '2026-01-05 02:00:03', 120000, 3, 3, 2000, 3, 3, 'admin', 'ws_test'),"
        " ('exe_h2', 'flw_daily', 'v12', 'run_beta', 'success', 'manual', 'trace-2',"
        "  '2026-01-04 02:00:03', 90000, 3, 3, 1500, 3, 3, 'bob', 'ws_test'),"
        " ('exe_h3', 'flw_daily', 'v12', 'run_gamma', 'failed', 'cron', 'trace-3',"
        "  '2026-01-03 02:00:03', 30000, 1, 3, 100, 1, 3, 'bob', 'ws_test'),"
        " ('exe_h4', 'flw_daily', 'v12', 'run_delta', 'success', 'cron', 'trace-4',"
        "  '2026-01-02 02:00:03', 80000, 3, 3, 800, 3, 3, 'admin', 'ws_test')",
        (f"{_today()} 09:30:00",),
    ),
    # 告警：库里是机器值，接口要翻成中文
    (
        # scope 是迁移 0020 的必填列。这三条是历史告警，没有可信归属信息，
        # 所以 scope='platform'（与迁移 0020 回填 `UPDATE ... WHERE scope IS NULL`
        # 的口径一致：不猜空间，归到平台可见面）。
        "INSERT INTO dfc_alert(id, level, type, title, target, ts, status, scope) VALUES"
        " ('al_1', 'critical', 'exec_failed', '执行失败：订单宽表日跑', 'exe_h3',"
        "  '2026-11-15 02:10:00', 'open', 'platform'),"
        " ('al_2', 'warning', 'lag', '块延迟超过 60s', 'flw_daily',"
        "  '2026-11-15 02:05:00', 'acked', 'platform'),"
        " ('al_3', 'info', 'node_lost', '节点失联：node-3', 'nd_3',"
        "  '2026-11-15 01:30:00', 'open', 'platform')",
        (),
    ),
    # 调度：flw_daily 有调度行，flw_refund 没有（LEFT JOIN 也要列出来）
    (
        "INSERT INTO dfc_schedule(flow_id, enabled, cron, timezone, timezone_version,"
        " misfire_policy, overlap_policy, revision, effective_at, next_run, last_run,"
        " paused_reason) VALUES ('flw_daily', 1, '0 2 * * *', 'Asia/Shanghai', '2026a',"
        " 'coalesce_latest', 'skip', 3, '2026-11-14 10:00:00', '2026-11-16 02:00:00',"
        " '2026-11-15 02:00:00', NULL)",
        (),
    ),
    # 搜索用的字段级血缘
    (
        "INSERT INTO dfc_lineage_field(release_id, step_id, out_field, source_kind,"
        " source_identity, src_ds_id, src_table, src_field, expr, kind) VALUES"
        " ('flw_daily@v12', 's3', 'dwd.order_detail.order_no', 'field',"
        "  'field:ds_erp:erp.orders:order_no', 'ds_erp', 'erp.orders', 'order_no',"
        "  '$.order_no', 'direct')",
        (),
    ),
]


def _seed(dsn: str) -> None:
    """每个测试前把这份数据造好（conftest 每条测试前 TRUNCATE 过全表）。"""
    with psycopg.connect(dsn) as conn:
        for sql, params in _SEED:
            conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


# ---------------------------------------------------------------------------
# GET /overview
# ---------------------------------------------------------------------------
def test_overview_real_counts(api_db: str) -> None:
    """概览的每个数字都来自真实查询（契约 §9.1）。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/overview", token=token)
        assert resp.status == 200, resp.raw
        assert resp.code == 0
        data = resp.data
        assert set(data) == {
            "datasources",
            "datasources_error",
            "models",
            "flows",
            "nodes_online",
            "nodes_total",
            "running_executions",
            "today_rows",
            "recent",
            "flow",
            # 首页信息量增量键（契约 §9.1 最小集合之外的新增，向后兼容）
            "alerts",
            "executions_today",
            "nodes",
            "published",
            "schedule_next",
            "rows_hourly",
        }
        # 真实计数：2 个数据源（1 个异常）、2 个模型、2 条流程
        assert data["datasources"] == 2
        assert data["datasources_error"] == 1
        assert data["models"] == 2
        assert data["flows"] == 2
        assert data["nodes_online"] == 2
        assert data["nodes_total"] == 3
        assert data["running_executions"] == 1
        # today_rows 必须是整数（不是 null、不是字符串）
        assert data["today_rows"] == 1000
        assert isinstance(data["today_rows"], int)

        # recent：固定最近 4 条，按 started_at 倒序
        recent = data["recent"]
        assert [item["id"] for item in recent] == [
            "exe_today",
            "exe_h1",
            "exe_h2",
            "exe_h3",
        ]
        first = recent[0]
        assert set(first) == {
            "id",
            "flow",
            "release",
            "run_id",
            "status",
            "trigger",
            "started_at",
            "elapsed_ms",
            "blocks_done",
            "blocks_total",
            "rows_total",
            "steps_done",
            "steps_total",
        }
        assert first["flow"] == "订单宽表日跑"
        assert first["release"] == "v12"
        assert first["run_id"] == "run_alpha"
        assert first["status"] == "running"
        # 定时触发要带时刻（契约示例：定时触发 02:00）
        assert first["trigger"] == "定时触发 02:00"
        assert recent[2]["trigger"] == "手动触发"

        # flow 是主流程的完整对象：含 steps[] 与 edges[]
        flow = data["flow"]
        assert flow["id"] == "flw_daily"
        assert flow["name"] == "订单宽表日跑"
        assert [step["id"] for step in flow["steps"]] == ["s1", "s3", "s5"]
        kinds = {step["id"]: step["kind"] for step in flow["steps"]}
        assert kinds == {"s1": "extract", "s3": "transform", "s5": "load"}
        by_id = {step["id"]: step for step in flow["steps"]}
        # extract 带 read、load 带 write、transform 两样都没有
        assert by_id["s1"]["read"]["table"] == "orders"
        assert by_id["s1"]["write"] is None
        assert by_id["s3"]["read"] is None and by_id["s3"]["write"] is None
        assert by_id["s5"]["write"]["mode"] == "upsert"
        assert len(flow["edges"]) == 2
        assert flow["edges"][0]["from"] == "s1"

        # ---- 首页信息量增量键（契约 §9.1 最小集合之外，向后兼容的新增） ----
        # 告警：库里 3 条（al_1 严重/待确认、al_2 警告/已确认、al_3 提示/待确认）
        alerts = data["alerts"]
        assert set(alerts) == {"open", "acked", "critical", "warning", "info", "items"}
        assert alerts["open"] == 2          # al_1 + al_3
        assert alerts["acked"] == 1         # al_2
        assert alerts["critical"] == 1      # al_1
        assert alerts["warning"] == 0       # al_2 已确认，不算待确认警告
        assert alerts["info"] == 1          # al_3
        # items 只列待确认，按 ts 倒序；元素形状与 GET /alerts 完全一致（中文值）
        assert [item["id"] for item in alerts["items"]] == ["al_1", "al_3"]
        assert set(alerts["items"][0]) == {
            "id",
            "level",
            "type",
            "title",
            "target",
            "ts",
            "status",
        }
        assert alerts["items"][0]["level"] == "严重"
        assert alerts["items"][0]["status"] == "待确认"

        # 今日执行按终态分档：今天只有 exe_today（running）
        today_execs = data["executions_today"]
        assert set(today_execs) == {"total", "succeeded", "failed", "running", "stopped"}
        assert today_execs["total"] == 1
        assert today_execs["running"] == 1
        assert today_execs["succeeded"] == 0
        assert today_execs["failed"] == 0
        assert today_execs["stopped"] == 0

        # 节点分档：2 在线 + 1 失联
        nodes = data["nodes"]
        assert set(nodes) == {"online", "lost", "draining", "total"}
        assert nodes["online"] == 2
        assert nodes["lost"] == 1
        assert nodes["draining"] == 0
        assert nodes["total"] == 3
        # 与既有键同口径（别出现两套数字）
        assert nodes["online"] == data["nodes_online"]
        assert nodes["total"] == data["nodes_total"]

        # 已发布资产：模型 2 条里 1 条 published，流程 2 条里 1 条 published
        published = data["published"]
        assert set(published) == {"models", "flows"}
        assert published["models"] == 1
        assert published["flows"] == 1

        # 最近一个启用调度
        schedule_next = data["schedule_next"]
        assert set(schedule_next) == {"flow_id", "flow", "cron", "next_run"}
        assert schedule_next["flow_id"] == "flw_daily"
        assert schedule_next["flow"] == "订单宽表日跑"
        assert schedule_next["cron"] == "0 2 * * *"
        assert schedule_next["next_run"] == "2026-11-16 02:00:00"

        # 今日按小时行数：恒 24 桶、全 int；口径与 today_rows 同源（总量必然相等）
        rows_hourly = data["rows_hourly"]
        assert set(rows_hourly) == {"date", "granularity", "buckets", "total"}
        assert rows_hourly["date"] == _today()
        assert rows_hourly["granularity"] == "hour"
        buckets = rows_hourly["buckets"]
        assert len(buckets) == 24
        assert [bucket["hour"] for bucket in buckets] == list(range(24))
        for bucket in buckets:
            assert set(bucket) == {"hour", "rows", "executions"}
            assert isinstance(bucket["hour"], int)
            assert isinstance(bucket["rows"], int)
            assert isinstance(bucket["executions"], int)
        assert rows_hourly["total"] == 1000
        assert isinstance(rows_hourly["total"], int)
        assert sum(bucket["rows"] for bucket in buckets) == 1000
        # 与既有键同口径（别出现两套数字）
        assert rows_hourly["total"] == data["today_rows"]
        # seed 里今天只有 exe_today：started_at = f"{_today()} 09:30:00"、rows_total=1000
        assert buckets[9]["rows"] == 1000
        assert buckets[9]["executions"] == 1
        # 除 9 点外全为 0（历史执行是 1 月，不落进今天）
        assert [bucket["rows"] for bucket in buckets if bucket["hour"] != 9] == [0] * 23

    _seed(api_db)
    _run(api_db, _scenario)


def test_overview_node_counts_skip_tombstoned(api_db: str) -> None:
    """首页节点分档与 `GET /nodes` 同口径：逻辑删除/逻辑退役的节点不算 `total`/`lost`。

    回归的是「节点页删干净了、首页却显示在线 1/4 失联 3」：节点列表带
    `deleted_at IS NULL AND legacy_retired_at IS NULL`（`services/node/node.py`），
    而概览的三条节点计数原先直接 `count(*) FROM dfc_node`，墓碑行一直冒充 `lost`。
    """

    _seed(api_db)  # 2 在线 + 1 掉线的基础节点由 _SEED 造，本用例只追加两条墓碑行。
    with psycopg.connect(api_db) as conn:
        conn.execute(
            "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher, scheduling_disabled,"
            " deleted_at, deleted_by, delete_operation_id) VALUES"
            " ('nd_tomb', 'node-tomb', '10.0.1.8', 'lost', '2026-11-10 09:00:00',"
            "  '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            "  'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD', true,"
            "  NULL, NULL, NULL)"
        )
        # 墓碑引用的删除操作必须先存在：fk_node_delete_operation 不允许悬空操作号。
        conn.execute(
            "INSERT INTO dfc_node_operation(id, node_id, kind, state, created_by,"
            " revision, created_at, finished_at, expected_control_revision)"
            " SELECT 'op_test_delete', 'nd_tomb', 'drain', 'succeeded',"
            " u.id, 1, '2026-11-20 00:00:00+08', '2026-11-20 00:01:00+08', 1"
            " FROM dfc_user u WHERE u.account = 'admin'"
        )
        conn.execute(
            "UPDATE dfc_node SET deleted_at = '2026-11-20 00:00:00+08',"
            " deleted_by = 'admin', delete_operation_id = 'op_test_delete'"
            " WHERE id = 'nd_tomb'"
        )
        conn.execute(
            "INSERT INTO dfc_node(id, name, ip, status, registered_at,"
            " scheduling_disabled, legacy_retired_at, legacy_retired_by,"
            " legacy_retirement_reason)"
            " SELECT 'nd_retired', 'node-retired', '10.0.1.9', 'lost', '2026-11-10 09:00:00',"
            " true, '2026-11-21 00:00:00+08', u.id, 'upgraded'"
            " FROM dfc_user u WHERE u.account = 'admin'"
        )
        conn.commit()

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/overview", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        # seed：2 在线 + 1 掉线；两条墓碑行都不该被数进去
        assert data["nodes_online"] == 2
        assert data["nodes_total"] == 3
        assert data["nodes"] == {"online": 2, "lost": 1, "draining": 0, "total": 3}

    _run(api_db, _scenario)


def test_overview_history_date(api_db: str) -> None:
    """`?date=` 选历史日期：`rows_hourly` / `today_rows` 按该日聚合，其余键仍是今天口径。

    接口增量（契约 §9.1 表尚未记载该 query 参数）：缺省=今天，非法格式 → 400 `common.bad_param`。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()

        # 1) 缺省与「显式传今天」必须完全等价（向后兼容：老客户端不带 date 行为不变）
        base = await api.get("/overview", token=token)
        assert base.status == 200, base.raw
        explicit_today = await api.get(f"/overview?date={_today()}", token=token)
        assert explicit_today.status == 200, explicit_today.raw
        assert explicit_today.data == base.data

        # 2) 历史日期 2026-01-05：seed 里 exe_h1 = '2026-01-05 02:00:03'、rows_total=2000
        resp = await api.get("/overview?date=2026-01-05", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data

        # 键集合不因日期参数变化（不新增/不丢键，实时推送白名单照旧）
        assert set(data) == set(base.data)

        rows_hourly = data["rows_hourly"]
        assert set(rows_hourly) == {"date", "granularity", "buckets", "total"}
        assert rows_hourly["date"] == "2026-01-05"
        assert rows_hourly["granularity"] == "hour"
        assert rows_hourly["total"] == 2000
        assert isinstance(rows_hourly["total"], int)
        buckets = rows_hourly["buckets"]
        assert len(buckets) == 24
        assert [bucket["hour"] for bucket in buckets] == list(range(24))
        for bucket in buckets:
            assert set(bucket) == {"hour", "rows", "executions"}
            assert isinstance(bucket["hour"], int)
            assert isinstance(bucket["rows"], int)
            assert isinstance(bucket["executions"], int)
        assert buckets[2]["rows"] == 2000
        assert buckets[2]["executions"] == 1
        assert [bucket["rows"] for bucket in buckets if bucket["hour"] != 2] == [0] * 23
        assert sum(bucket["rows"] for bucket in buckets) == 2000

        # `today_rows` 键名不变，但语义是「所选日期的合计」，与 rows_hourly.total 同口径
        assert data["today_rows"] == 2000
        assert data["today_rows"] == rows_hourly["total"]

        # 其余键仍是「今天」口径：不因翻历史日期而被改写
        assert data["executions_today"] == base.data["executions_today"]
        assert data["recent"] == base.data["recent"]
        assert data["alerts"] == base.data["alerts"]
        assert data["nodes"] == base.data["nodes"]

        # 3) 无数据的历史日期：24 桶全 0、total 与 today_rows 均为 0（不是 null、不是缺失）
        empty = await api.get("/overview?date=2026-01-09", token=token)
        assert empty.status == 200, empty.raw
        assert empty.data["rows_hourly"]["date"] == "2026-01-09"
        assert empty.data["rows_hourly"]["total"] == 0
        assert empty.data["today_rows"] == 0
        assert [b["rows"] for b in empty.data["rows_hourly"]["buckets"]] == [0] * 24

        # 4) 非法日期格式 → 400 `common.bad_param`（沿用契约既有错误码风格）
        for bad in ("2026-1-5", "abc", "2026-13-01", "20260105", "%2026-01-05"):
            bad_resp = await api.get(f"/overview?date={bad}", token=token)
            assert bad_resp.status == 400, f"{bad}: {bad_resp.status} {bad_resp.raw}"
            assert bad_resp.err == "common.bad_param", f"{bad}: {bad_resp.raw}"

        # 5) 空串 date 视同未传（等价今天）
        blank = await api.get("/overview?date=", token=token)
        assert blank.status == 200, blank.raw
        assert blank.data["rows_hourly"]["date"] == _today()

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET / PUT /settings
# ---------------------------------------------------------------------------
def test_settings_get_and_put(api_db: str) -> None:
    """30 键扁平读出（25 业务键 + 2 元数据 + revision/etag/effective_at）。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()

        resp = await api.get("/settings", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == set(BUSINESS_KEYS) | set(META_KEYS) | set(CONCURRENCY_KEYS)
        # 25 业务键 + 2 元数据 + 3 并发控制键 = 30（契约 §9.16 :1639）
        assert len(data) == 30
        # 并发控制键的形状：revision 是整数、etag 与它同源、effective_at 可取空
        assert isinstance(data["revision"], int) and data["revision"] >= 0
        assert data["etag"] == f'"setting-{data["revision"]}"'
        assert "effective_at" in data
        # 设计 §10.6.2 的 7 项里有 6 个落库键（第 7 项是备份保留策略，不入 dfc_setting），
        # 必须在这 19 键里；键名是契约，不是实现细节（默认值与下限另有 test_retention 覆盖）
        assert set(RETENTION_KEYS) == {
            "retention_exec_chunk_days",
            "retention_exec_log_days",
            "retention_execution_days",
            "retention_alert_days",
            "retention_audit_days",
            "retention_login_attempt_days",
        }
        assert set(RETENTION_KEYS) <= set(data)
        assert data["block_rows"] == 100000
        assert data["require_manual_confirm"] is True
        assert isinstance(data["require_manual_confirm"], bool)
        for key in BUSINESS_KEYS:
            if key in ("require_manual_confirm", "log_level"):
                continue
            assert isinstance(data[key], int), f"{key} 应该是整数：{data[key]!r}"
        assert isinstance(data["log_level"], str), data["log_level"]

        # 只提交子集 → 200 + 返回全量
        put = await api.put(
            "/settings",
            token=token,
            body={"block_rows": 50000, "require_manual_confirm": False},
            headers={"If-Match": data["etag"]},
        )
        assert put.status == 200, put.raw
        assert put.data["block_rows"] == 50000
        assert put.data["require_manual_confirm"] is False
        assert put.data["updated_by"]  # 服务端填的
        assert set(put.data) == set(BUSINESS_KEYS) | set(META_KEYS) | set(CONCURRENCY_KEYS)
        assert int(put.data["revision"]) == int(data["revision"]) + 1
        assert put.data["etag"] == f'"setting-{put.data["revision"]}"'

        # 再读一遍确认落库了
        again = await api.get("/settings", token=token)
        assert again.data["block_rows"] == 50000
        assert again.data["require_manual_confirm"] is False

        # 写审计（动作 = 修改设置）
        audit = _fetch(
            api_db,
            "SELECT action, target, result FROM dfc_audit WHERE action = '修改设置'",
        )
        assert audit, "修改设置必须留审计"

        # 非法值 → 400 common.bad_param（校验在 setting 服务里，不在 handler 里）
        bad = await api.put(
            "/settings",
            token=token,
            body={"block_rows": -1},
            headers={"If-Match": put.data["etag"]},
        )
        assert bad.status == 400, bad.raw
        assert bad.err == "common.bad_param"

        # 只读元数据不可写（含并发控制键：回传整份 GET 结果必须被拒）
        meta = await api.put(
            "/settings",
            token=token,
            body={"updated_by": "黑客"},
            headers={"If-Match": put.data["etag"]},
        )
        assert meta.status == 400
        assert meta.err == "common.bad_param"

        # 交叉校验：heartbeat_task 不能大于等于 heartbeat_node
        cross = await api.put(
            "/settings",
            token=token,
            body={"heartbeat_node": 10, "heartbeat_task": 30},
            headers={"If-Match": put.data["etag"]},
        )
        assert cross.status == 400
        assert cross.err == "common.bad_param"

        # 契约 §9.9.1：`settings` 是平台 read 模块，普通角色（normal 除 identity 外全开）
        # 默认可读安全摘要；契约 §8.8 明确 PUT /settings 只有超管能改，写是服务端锁定的
        # `settings.write` 动作。这里用「合法值 + 合法 If-Match」只考授权，不掺参数校验。
        await api.create_user(token, "bob", role="normal", password="DfcBob#2026")
        bob = await api.login_token("bob", password="DfcBob#2026")
        read_ok = await api.get("/settings", token=bob)
        assert read_ok.status == 200, read_ok.raw
        denied = await api.put(
            "/settings",
            token=bob,
            body={"retention_alert_days": read_ok.data["retention_alert_days"]},
            headers={"If-Match": read_ok.data["etag"]},
        )
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET /alerts + POST /alerts/{id}/ack
# ---------------------------------------------------------------------------
def test_alerts_list_and_ack(api_db: str) -> None:
    """§9.15：恒为分页对象且 counts 只统计可见集合；ack 走 CAS + 幂等键。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()

        resp = await api.get("/alerts", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        # 恒为分页对象：不再有「不带参数就返回无范围裸数组」的分支
        assert set(data) == {"items", "total", "page", "size", "counts", "scope_revision"}
        assert data["total"] == 3 and data["page"] == 1 and data["size"] == 20
        # counts 只在授权集合内计算（§9.15）
        # condition_state 与 status 正交（契约 §9.15）：既有告警默认 active
        assert data["counts"] == {
            "open": 2,
            "acknowledged": 1,
            "active": 3,
            "resolved": 0,
            "critical": 1,
            "warning": 1,
            "info": 1,
        }
        by_id = {item["id"]: item for item in data["items"]}
        assert set(by_id) == {"al_1", "al_2", "al_3"}

        first = by_id["al_1"]
        # 机器枚举（§9.15 闭集）+ 中文兼容字段（§9.8 历史形状）
        assert first["severity"] == "critical"
        assert first["status"] == "open"
        assert first["level"] == "严重"
        assert first["status_label"] == "待确认"
        assert first["state_domain"] == "execution"
        assert first["execution_id"] == "exe_h3"
        assert first["occurred_at"] == "2026-11-15 02:10:00"
        assert first["ack"] == {"by": None, "at": None}
        assert by_id["al_2"]["status"] == "acknowledged"
        assert by_id["al_2"]["status_label"] == "已确认"
        assert by_id["al_3"]["severity"] == "info"

        # 缺 expected_revision → 400（§9.15 请求体必带，无专用码按参数错误）
        no_rev = await api.post(
            "/alerts/al_1/ack",
            token=token,
            body={},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert no_rev.status == 400, no_rev.raw
        assert no_rev.err == "common.bad_param"

        # 缺 Idempotency-Key → 400（§5.3）
        no_key = await api.post(
            "/alerts/al_1/ack",
            token=token,
            body={"expected_revision": first["revision"]},
        )
        assert no_key.status == 400, no_key.raw
        assert no_key.err == "common.bad_param"

        # 陈旧 revision → 409 alert.version_conflict，data 带 expected/current
        stale = await api.post(
            "/alerts/al_1/ack",
            token=token,
            body={"expected_revision": first["revision"] - 1},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "alert.version_conflict"
        assert stale.data["current"] == first["revision"]

        # 正常确认：200 {alert,acknowledged_by,acknowledged_at,revision}
        ack = await api.post(
            "/alerts/al_1/ack",
            token=token,
            body={"expected_revision": first["revision"], "note": "已排查"},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert ack.status == 200, ack.raw
        assert set(ack.data) == {"alert", "acknowledged_by", "acknowledged_at", "revision"}
        assert ack.data["alert"]["id"] == "al_1"
        assert ack.data["alert"]["status"] == "acknowledged"
        assert ack.data["alert"]["status_label"] == "已确认"
        assert ack.data["alert"]["occurred_at"] == first["occurred_at"]
        assert ack.data["acknowledged_by"]
        assert ack.data["revision"] == first["revision"] + 1
        acknowledged_at = ack.data["acknowledged_at"]

        # 重复确认：200，不改第一次的 ack 时间、不再推进 revision
        again = await api.post(
            "/alerts/al_1/ack",
            token=token,
            body={"expected_revision": ack.data["revision"]},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert again.status == 200, again.raw
        assert again.data["acknowledged_at"] == acknowledged_at
        assert again.data["revision"] == ack.data["revision"]
        assert again.data["alert"]["occurred_at"] == first["occurred_at"]
        rows = _fetch(api_db, "SELECT acked_at, acked_by FROM dfc_alert WHERE id = 'al_1'")
        assert rows[0][1]  # acked_by 有值

        # 过滤：?status=open 只剩 al_3，counts 仍按过滤后的可见集合算
        pending = await api.get("/alerts?status=open", token=token)
        assert pending.status == 200, pending.raw
        assert {i["id"] for i in pending.data["items"]} == {"al_3"}
        assert pending.data["total"] == 1
        # 中文别名仍可用（§9.15 兼容层）
        alias = await api.get("/alerts?status=未处理", token=token)
        assert {i["id"] for i in alias.data["items"]} == {"al_3"}
        critical = await api.get("/alerts?severity=critical", token=token)
        assert {i["id"] for i in critical.data["items"]} == {"al_1"}

        # 不存在 → 404 alert.not_found
        missing = await api.post(
            "/alerts/al_nope/ack",
            token=token,
            body={"expected_revision": 0},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert missing.status == 404, missing.raw
        assert missing.err == "alert.not_found"

    _seed(api_db)
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET /ops/alerts：历史中文等级归入机器枚举的 counts
# ---------------------------------------------------------------------------
def test_ops_alerts_counts_merge_legacy_chinese_levels(api_db: str) -> None:
    """`ck_alert_level_code` 放行非 ASCII 的旧等级，库里因此同时有中文与英文码。

    `/ops/alerts` 的 counts 与 `/alerts` 同为七键（§9.15 + D-111 裁决），其中
    `critical|warning|info` 是等级桶；若只累加英文码，中文行会既不在 items 的
    `severity` 之外、又不在 counts 里，平白少算。
    这里直接造「严重 / 警告 / critical / 中等（无法识别）」四行，验归并与兜底。
    """
    with psycopg.connect(api_db) as conn:
        conn.execute(
            "INSERT INTO dfc_alert(id, level, type, title, target, ts, status, scope) VALUES"
            " ('op_zh_critical', '严重', 'exec_failed', '历史中文等级：严重', 'exe_zh',"
            "  '2026-11-16 03:00:00', 'open', 'platform'),"
            " ('op_en_critical', 'critical', 'node_lost', '机器枚举：critical', 'nd_zh',"
            "  '2026-11-16 02:00:00', 'open', 'platform'),"
            " ('op_zh_warning', '警告', 'lag', '历史中文等级：警告', 'flw_zh',"
            "  '2026-11-16 01:00:00', 'open', 'platform'),"
            " ('op_zh_other', '中等', 'lag', '历史未知等级：中等', 'flw_zh',"
            "  '2026-11-16 00:00:00', 'open', 'platform')"
        )
        conn.commit()

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/ops/alerts", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["scope"] == "platform"
        assert data["total"] == 4
        counts = data["counts"]
        # 中文 严重 + 英文 critical 同桶；警告 + 无法识别的「中等」同桶（兜底 warning）
        assert counts == {
            "open": 4,
            "acknowledged": 0,
            # 契约 §9.15（D-111 裁决）：处理态与条件态正交，七键齐全
            "active": 4,
            "resolved": 0,
            "critical": 2,
            "warning": 2,
            "info": 0,
        }
        assert sum(counts[key] for key in ("critical", "warning", "info")) == data["total"]

        severity_by_id = {item["id"]: item["severity"] for item in data["items"]}
        assert severity_by_id == {
            "op_zh_critical": "critical",
            "op_en_critical": "critical",
            "op_zh_warning": "warning",
            "op_zh_other": "warning",
        }

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# GET /schedule
# ---------------------------------------------------------------------------
def test_schedule_list(api_db: str) -> None:
    """调度列表：flow 联合 dfc_schedule，没有调度行的流程也要列出来。"""

    async def _scenario(api) -> None:
        token = await api.ready_token()

        resp = await api.get("/schedule", token=token)
        assert resp.status == 200, resp.raw
        items = resp.data
        assert isinstance(items, list)
        by_flow = {item["flow_id"]: item for item in items}
        assert set(by_flow) == {"flw_daily", "flw_refund"}

        row = by_flow["flw_daily"]
        for key in (
            "flow",
            "flow_id",
            "enabled",
            "cron",
            "next_run",
            "last_run",
            "paused_reason",
        ):
            assert key in row, f"调度列表缺 {key}"
        assert row["flow"] == "订单宽表日跑"
        assert row["enabled"] is True
        assert isinstance(row["enabled"], bool)
        assert row["cron"] == "0 2 * * *"
        assert row["next_run"] == "2026-11-16 02:00:00"
        assert row["last_run"] == "2026-11-15 02:00:00"
        assert row["paused_reason"] in (None, "")
        assert row["revision"] == 3

        # 没有调度行的流程：enabled=False、cron 为空，但仍然出现
        idle = by_flow["flw_refund"]
        assert idle["enabled"] is False
        assert idle["cron"] in (None, "")

        # ?flow= 只回一条
        one = await api.get("/schedule?flow=flw_daily", token=token)
        assert one.status == 200, one.raw
        assert [item["flow_id"] for item in one.data] == ["flw_daily"]

    _seed(api_db)
    _run(api_db, _scenario)
