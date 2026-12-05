"""契约 §9.15「告警」列表与统一 DTO 的集成测试（真实 HTTP + 真实 PG）。

`test_ops_api.py` 覆盖的是详情、运维日志与设置；这里补的是**列表**这一侧的契约：

1. `GET /alerts` 恒为 `{items,total,page,size,counts,scope_revision}`，`total`/`counts`
   只在调用者可见集合内计算（不可见的那部分既不出现在 `items`，也不能被 `counts`
   或 `total` 透露）。
2. 统一 DTO 的 §9.15 必需字段齐备；`severity`/`status` 是英文闭集，中文只出现在
   `level`/`status_label` 兼容字段里。
3. `state_domain` 四值映射：execution 域必含 `execution_id`，metrics 域必含受授权
   过滤的 `series_identity` 且缺证据时 `quality` 显式为 `unknown`，node_operation 域
   必含 `node_id` 与 `operation_id`；每条都带整数 `evidence_revision`。
4. 普通角色不能靠 `?scope=platform` 提权；审计员可读不可确认（403）。
"""

from __future__ import annotations

import json

import psycopg
from psycopg.types.json import Jsonb

import dfc.web.routes as web_routes
import support
from dfc.common.errors import ApiError
from dfc.services.auth import session as sessions
from dfc.services.exec import no_data as no_data_service
from dfc.services.exec import source_alerts as source_alerts_service
from dfc.services.flow import nodata as nodata_service
from dfc.services.system import alerts as alerts_service
from dfc.store.pg import Database
from dfc.web.handlers.ext import alerts as alerts_handler

NEW_ROUTES = list(alerts_handler.ROUTES)


def _install_routes() -> None:
    """把告警路由桥接到 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(pattern, handler) for pattern, handler in NEW_ROUTES if pattern not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()

#: 契约 §9.15 告警 DTO 的必需字段（与 `dfc/services/system/alerts.py::shape_detail` 对齐）
DTO_KEYS = {
    "id",
    "revision",
    "scope",
    "workspace_id",
    "step_id",
    "node_id",
    "resource_kind",
    "resource_id",
    "component",
    "role",
    "epoch",
    "type",
    "severity",
    "status",
    "condition_state",
    "resolved_at",
    "resolution_reason",
    "state_domain",
    "execution_id",
    "operation_id",
    "execution",
    "publication",
    "node_operation",
    "series_identity",
    "quality",
    "quality_reason",
    "evidence_revision",
    "title",
    "occurred_at",
    "last_seen_at",
    "ack",
    "trace_id",
    "safe_message",
}


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _create_user(api: support.Api, admin: str, account: str, *, role: str = "normal"):
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


def _add_member(dsn: str, user_id: str, workspace_id: str = "ws_test") -> None:
    _seed(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at) VALUES (%s, %s, 'active', 'admin', now())"
                " ON CONFLICT DO NOTHING",
                (workspace_id, user_id),
            )
        ],
    )


def _base_seed() -> list[tuple[str, tuple]]:
    """两个空间 + 一条执行 + 一个节点 + 四条告警（四类域各一条）。"""
    return [
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_test", "默认空间"),
        ),
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_other", "另一个空间"),
        ),
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_test') ON CONFLICT (id) DO NOTHING",
            ("flw_al", "告警流程", "ws_test"),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, recovery_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'blocked_unknown')"
            " ON CONFLICT (id) DO NOTHING",
            (
                "exe_al",
                "flw_al",
                "v1",
                "run_al",
                "running",
                "trace-al",
                "2026-11-20 10:00:00",
                "admin",
                "ws_test",
            ),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            ("nd_al", "worker-al", "10.0.0.31"),
        ),
        # 1. 平台告警（execution 域，只有 super/auditor 可见）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " execution_id, flow_id, node_id, resource_kind, resource_id, component, role,"
            " epoch, safe_message, trace_id, revision, evidence_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'open', 'platform', %s, %s, %s, %s, %s, %s,"
            " %s, %s, %s, %s, %s, %s::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_plat",
                "critical",
                "exec_failed",
                "执行失败",
                "exe_al",
                "2026-11-20 10:10:00+08",
                "exe_al",
                "flw_al",
                "nd_al",
                "execution",
                "exe_al",
                "scheduler",
                "worker",
                1,
                "执行 exe_al 恢复状态未知，请对账",
                "trace-al",
                3,
                '{"refs": ["exe_al"], "evidence_revision": 7}',
            ),
        ),
        # 2. 空间告警（execution 域，本空间成员可见，已确认）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, execution_id, flow_id, resource_kind, resource_id, component, role,"
            " epoch, safe_message, trace_id, revision, acked_at, acked_by, evidence_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'acked', 'workspace', %s, %s, %s, %s, %s, %s,"
            " %s, %s, %s, %s, %s, %s, %s, '{}'::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_exec",
                "warning",
                "lag_high",
                "队列积压",
                "exe_al",
                "2026-11-20 10:12:00+08",
                "ws_test",
                "exe_al",
                "flw_al",
                "execution",
                "exe_al",
                "broker",
                "worker",
                1,
                "消费积压超过阈值",
                "trace-al",
                1,
                "2026-11-20 10:30:00+08",
                "admin",
            ),
        ),
        # 3. 指标域告警（没有 evidence_json → quality 必须显式 unknown）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, resource_kind, resource_id, component, role, revision)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'open', 'workspace', %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (id) DO NOTHING",
            (
                "al_metric",
                "info",
                "bus_lag_high",
                "总线延迟",
                "flw_al",
                "2026-11-20 10:13:00+08",
                "ws_test",
                "metric_series",
                "ser_al",
                "broker",
                "consumer",
                2,
            ),
        ),
        # 4. 节点维护域告警（必含 node_id + operation_id）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, node_id, resource_kind, resource_id, component, role, revision,"
            " evidence_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'open', 'workspace', %s, %s, %s, %s, %s, %s,"
            " %s, %s::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_nodeop",
                "critical",
                "node_op_unknown",
                "节点维护结果未知",
                "nd_al",
                "2026-11-20 10:14:00+08",
                "ws_test",
                "nd_al",
                "node_operation",
                "op_al",
                "node",
                "coordinator",
                1,
                '{"operation_id": "op_al", "state": "unknown", "node_id": "nd_al"}',
            ),
        ),
    ]


def test_alert_list_dto_and_visibility(api_db: str) -> None:
    """列表形状 + DTO 闭集 + 四域映射 + counts 只在可见集合内统计。"""

    async def _scenario(api) -> None:
        admin = await api.ready_token()

        # --- super 视角：四条全可见（含平台告警） ---
        resp = await api.get("/alerts", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == {"items", "total", "page", "size", "counts", "scope_revision"}
        assert data["total"] == 4, data
        by_id = {item["id"]: item for item in data["items"]}
        assert set(by_id) == {"al_plat", "al_exec", "al_metric", "al_nodeop"}
        # 排序：occurred_at 倒序（§9.15 稳定排序）
        assert [item["id"] for item in data["items"]] == [
            "al_nodeop",
            "al_metric",
            "al_exec",
            "al_plat",
        ]
        assert data["counts"] == {
            "open": 3,
            "acknowledged": 1,
            "active": 4,
            "resolved": 0,
            "critical": 2,
            "warning": 1,
            "info": 1,
        }

        for item in data["items"]:
            assert DTO_KEYS <= set(item), f"{item['id']} 缺字段：{sorted(DTO_KEYS - set(item))}"
            assert item["severity"] in ("critical", "warning", "info")
            assert item["status"] in ("open", "acknowledged")
            assert item["state_domain"] in (
                "execution",
                "publication",
                "metrics",
                "node_operation",
            )
            assert isinstance(item["evidence_revision"], int)
            assert set(item["ack"]) == {"by", "at"}

        # execution 域：必含 execution_id，并带 recovery_state
        plat = by_id["al_plat"]
        assert plat["state_domain"] == "execution"
        assert plat["execution_id"] == "exe_al"
        assert plat["execution"] == {"recovery_state": "blocked_unknown"}
        assert plat["severity"] == "critical" and plat["level"] == "严重"
        assert plat["status"] == "open" and plat["status_label"] == "待确认"
        assert plat["evidence_revision"] == 7  # 证据里的值优先

        # metrics 域：没有证据 → quality 显式 unknown（不能默认「好」）
        metric = by_id["al_metric"]
        assert metric["state_domain"] == "metrics"
        assert metric["quality"] == "unknown"
        assert metric["execution_id"] is None

        # node_operation 域：node_id 与 operation_id 都必含
        nodeop = by_id["al_nodeop"]
        assert nodeop["state_domain"] == "node_operation"
        assert nodeop["node_id"] == "nd_al"
        assert nodeop["operation_id"] == "op_al"
        assert nodeop["node_operation"] == {"state": "unknown"}

        # --- 普通成员：持 alert 模块 → 平台摘要 + 本空间业务行全可见 ---
        user_id, bob = await _create_user(api, admin, "bob")
        _add_member(api_db, user_id)
        member = await api.get("/alerts", token=bob)
        assert member.status == 200, member.raw
        assert {i["id"] for i in member.data["items"]} == {
            "al_plat",
            "al_exec",
            "al_metric",
            "al_nodeop",
        }
        assert member.data["total"] == 4
        # counts 统计整个可见集合：平台那条 critical 也算进来
        assert member.data["counts"] == {
            "open": 3,
            "acknowledged": 1,
            "active": 4,
            "resolved": 0,
            "critical": 2,
            "warning": 1,
            "info": 1,
        }, member.data
        # scope 过滤是「缩小可见集合」，不是提权：两半各自成立
        platform_only = await api.get("/alerts?scope=platform", token=bob)
        assert platform_only.status == 200, platform_only.raw
        assert {i["id"] for i in platform_only.data["items"]} == {"al_plat"}
        workspace_only = await api.get("/alerts?scope=workspace", token=bob)
        assert workspace_only.status == 200, workspace_only.raw
        assert {i["id"] for i in workspace_only.data["items"]} == {
            "al_exec",
            "al_metric",
            "al_nodeop",
        }
        # 平台告警的详情：持 alert 模块即可读（只读摘要）
        platform_detail = await api.get("/alerts/al_plat", token=bob)
        assert platform_detail.status == 200, platform_detail.raw
        assert platform_detail.data["id"] == "al_plat"
        # 本空间的详情可见
        visible = await api.get("/alerts/al_nodeop", token=bob)
        assert visible.status == 200, visible.raw
        assert visible.data["id"] == "al_nodeop"

        # --- auditor：只有 audit 模块 → 告警端点一律 403 ---
        _, audit = await _create_user(api, admin, "auditor1", role="auditor")
        read = await api.get("/alerts", token=audit)
        assert read.status == 403, read.raw
        assert read.err == "auth.forbidden"
        ack = await api.post(
            "/alerts/al_plat/ack",
            token=audit,
            body={"expected_revision": 3},
            headers={"Idempotency-Key": "8a1f6a3e-6b0c-4a39-9d3e-0c5b6a9d1e11"},
        )
        assert ack.status == 403, ack.raw
        assert ack.err == "auth.forbidden"
        # 平台告警可读但只 super 可确认：普通成员 ack 必须 403
        denied = await api.post(
            "/alerts/al_plat/ack",
            token=bob,
            body={"expected_revision": 3},
            headers={"Idempotency-Key": "1b6c2d3e-4f50-4a61-8b72-9c8d0e1f2a33"},
        )
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"

    _seed(api_db, _base_seed())
    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 历史中文等级：counts 与 items[].severity 走同一映射（D-068）
# ---------------------------------------------------------------------------
def test_alert_counts_merge_legacy_chinese_levels(api_db: str) -> None:
    """`level` 里的历史中文等级必须计进机器枚举的桶，且与 items 的 severity 一致。

    `ck_alert_level_code` 只拦拼错的英文码、放行非 ASCII 旧值，所以同一张表里会
    同时出现 `严重/警告/提示` 与 `critical/warning/info`。counts 只累加英文码的话，
    中文行在 items 里显示成 `critical`、却不进任何桶——`total` 与三个等级桶对不上，
    运维看到的风险面偏小。
    """

    async def _scenario(api) -> None:
        token = await api.ready_token()
        resp = await api.get("/alerts", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        # 契约六键一个不少
        assert set(data) == {"items", "total", "page", "size", "counts", "scope_revision"}
        assert data["total"] == 4
        counts = data["counts"]
        # 严重 + critical 同桶；警告 + 无法识别的「中等」同桶（兜底 warning）
        assert counts == {
            "open": 4,
            "acknowledged": 0,
            "active": 4,
            "resolved": 0,
            "critical": 2,
            "warning": 2,
            "info": 0,
        }
        # 三个等级桶必须覆盖 total：不能有告警被漏计（这正是 D-068 的缺陷形态）
        assert sum(counts[key] for key in ("critical", "warning", "info")) == data["total"]

        # 过滤与计数必须同口径：中文存量行也要被 ?severity= 筛出来，
        # 否则运维会看到「counts 说 critical=2，过滤只回 1 条」
        for bucket, expected in (
            ("critical", {"al_zh_critical", "al_en_critical"}),
            ("warning", {"al_zh_warning", "al_zh_other"}),
            ("info", set()),
        ):
            filtered = await api.get(f"/alerts?severity={bucket}", token=token)
            assert filtered.status == 200, filtered.raw
            ids = {item["id"] for item in filtered.data["items"]}
            assert ids == expected, (bucket, ids)
            assert filtered.data["total"] == counts[bucket], (bucket, filtered.data)

        by_id = {item["id"]: item for item in data["items"]}
        assert {key: item["severity"] for key, item in by_id.items()} == {
            "al_zh_critical": "critical",
            "al_en_critical": "critical",
            "al_zh_warning": "warning",
            "al_zh_other": "warning",
        }
        # 中文只留在兼容展示字段里，不回写到 severity
        assert by_id["al_zh_critical"]["level"] == "严重"
        assert by_id["al_zh_warning"]["level"] == "警告"
        assert by_id["al_zh_other"]["level"] == "中等"
        # 同一行的 severity 与它所在的 counts 桶一致
        for item in data["items"]:
            assert counts[item["severity"]] >= 1

    _seed(
        api_db,
        [
            (
                "INSERT INTO dfc_alert(id, level, type, title, target, ts, status, scope)"
                " VALUES"
                " ('al_zh_critical', '严重', 'exec_failed', '历史中文等级：严重', 'exe_zh',"
                "  '2026-11-16 03:00:00', 'open', 'platform'),"
                " ('al_en_critical', 'critical', 'node_lost', '机器枚举：critical', 'nd_zh',"
                "  '2026-11-16 02:00:00', 'open', 'platform'),"
                " ('al_zh_warning', '警告', 'lag', '历史中文等级：警告', 'flw_zh',"
                "  '2026-11-16 01:00:00', 'open', 'platform'),"
                " ('al_zh_other', '中等', 'lag', '历史未知等级：中等', 'flw_zh',"
                "  '2026-11-16 00:00:00', 'open', 'platform')",
                (),
            )
        ],
    )
    _run(api_db, _scenario)


def _run_with_db(api_db: str, scenario) -> None:
    """同一个事件循环里同时开真实 HTTP 与数据库，供「服务层原语 + 接口出口」联测。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api, Database(api_db) as db:
            await scenario(api, db)

    support.run(_main)


def test_source_alert_single_active_and_resolution(api_db: str) -> None:
    """`source.no_data`（契约 §9.15 / §9.15.1）：同目标至多一条 active，收口写回原因。

    覆盖 D-094 的实现事实：`condition_state` 与 `status` 正交（收口不动 ACK 状态），
    `resolved_at` / `resolution_reason` 落库且可读，重复上报不覆盖首次收口时刻，
    `resolved` 之后再次越阈值**新建**一条而不是把旧行翻回 `active`。
    """
    _seed(api_db, _base_seed())

    async def _scenario(api, db) -> None:
        admin = await api.ready_token()

        first = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            title="数据源无数据",
            target="exe_al/src_a",
            workspace_id="ws_test",
            flow_id="flw_al",
            safe_message="60 秒内没有新记录",
            evidence={"resource_type": "flow_source", "state": "no_data"},
        )
        again = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            title="数据源仍无数据",
            target="exe_al/src_a",
            workspace_id="ws_test",
            flow_id="flw_al",
            safe_message="120 秒内没有新记录",
            evidence={"resource_type": "flow_source", "state": "no_data"},
        )
        # 控制端复用同一条 active 行：id 不变、revision 递增、库里只有一条 active
        assert again["id"] == first["id"], again
        assert again["revision"] == first["revision"] + 1, again
        assert again["condition_state"] == "active"
        active_rows = await db.fetch_value(
            "SELECT count(*) FROM dfc_alert"
            " WHERE type = 'source.no_data' AND condition_state = 'active'"
        )
        assert active_rows == 1, active_rows

        # 另一个逻辑 source 是另一条告警（唯一性按 execution + resource + type）
        other = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_b",
            title="另一个数据源无数据",
            target="exe_al/src_b",
            workspace_id="ws_test",
            flow_id="flw_al",
        )
        assert other["id"] != first["id"]

        # D-099：`resource_kind`（库内机器值）与 `resource_type`（旧映射）并存
        detail = await api.get(f"/alerts/{first['id']}", token=admin)
        assert detail.status == 200, detail.raw
        item = detail.data
        assert item["resource_kind"] == "flow_source", item
        assert item["resource_type"] == "execution", item
        assert item["state_domain"] == "execution", item
        assert item["execution_id"] == "exe_al"
        assert item["condition_state"] == "active"
        assert item["resolved_at"] is None
        assert item["resolution_reason"] is None
        assert item["status"] == "open" and item["status_label"] == "待确认"

        # 数据恢复：写 `resolved_at` + `resolution_reason`，但不改 ACK 状态
        resolved = await alerts_service.resolve_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            resolution_reason=alerts_service.RESOLUTION_DATA_RESUMED,
        )
        assert resolved is not None
        assert resolved["condition_state"] == "resolved"
        assert resolved["resolved_at"] is not None
        assert resolved["resolution_reason"] == "data_resumed"
        assert resolved["status"] == "open", "收口不能把 ACK 状态顺手改掉"

        # 重复上报（哪怕换了原因）不覆盖首次收口
        duplicate = await alerts_service.resolve_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            resolution_reason=alerts_service.RESOLUTION_MONITORING_ENDED,
        )
        assert duplicate is None
        kept = await db.fetch_one(
            "SELECT resolution_reason FROM dfc_alert WHERE id = %s", (first["id"],)
        )
        assert kept["resolution_reason"] == "data_resumed"

        # resolved 之后再次越阈值：新建，不复活旧行
        renewed = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            title="数据源再次无数据",
            target="exe_al/src_a",
            workspace_id="ws_test",
            flow_id="flw_al",
        )
        assert renewed["id"] != first["id"]
        assert renewed["condition_state"] == "active"

        # 执行正常终止：该执行下所有 active 的 source.no_data 一起收口
        ended = await alerts_service.resolve_execution_sources(
            db, execution_id="exe_al"
        )
        assert [row["resolution_reason"] for row in ended] == ["monitoring_ended"] * 2
        assert all(row["condition_state"] == "resolved" for row in ended)
        assert all(row["resolved_at"] is not None for row in ended)

        rows = await db.fetch_all(
            "SELECT condition_state, resolution_reason FROM dfc_alert"
            " WHERE type = 'source.no_data' ORDER BY resource_id, ts, id"
        )
        assert [row["condition_state"] for row in rows] == ["resolved"] * 3
        assert [row["resolution_reason"] for row in rows].count("data_resumed") == 1

        # 白名单外的原因、不存在的告警都要显式报错
        for call, expected_code in (
            (
                lambda: alerts_service.resolve_source_alert(
                    db,
                    execution_id="exe_al",
                    resource_id="src_a",
                    resolution_reason="whatever",
                ),
                "common.bad_param",
            ),
            (
                lambda: alerts_service.resolve_alert(
                    db, alert_id="alert_missing", resolution_reason="data_resumed"
                ),
                "alert.not_found",
            ),
        ):
            try:
                await call()
            except ApiError as error:
                assert error.err == expected_code, error
            else:  # pragma: no cover - 防御
                raise AssertionError(f"应报 {expected_code}")

    _run_with_db(api_db, _scenario)


def test_alert_counts_contain_condition_states(api_db: str) -> None:
    """`counts` 七个键（open/acknowledged/active/resolved/severity 三档）与 `?condition_state` 过滤。"""
    _seed(api_db, _base_seed())

    async def _scenario(api, db) -> None:
        admin = await api.ready_token()

        unresolved = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            title="数据源无数据",
            target="exe_al/src_a",
            workspace_id="ws_test",
            flow_id="flw_al",
        )
        await alerts_service.resolve_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_a",
            resolution_reason=alerts_service.RESOLUTION_DATA_RESUMED,
        )
        await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_b",
            title="另一个数据源无数据",
            target="exe_al/src_b",
            workspace_id="ws_test",
            flow_id="flw_al",
        )

        listing = await api.get("/alerts", token=admin)
        assert listing.status == 200, listing.raw
        counts = listing.data["counts"]
        assert set(counts) == {
            "open",
            "acknowledged",
            "active",
            "resolved",
            "critical",
            "warning",
            "info",
        }, counts
        # 4 条历史（3 open / 1 acked）+ src_a（已收口）+ src_b（active）
        assert counts["open"] == 5, counts
        assert counts["acknowledged"] == 1, counts
        assert counts["active"] == 5, counts
        assert counts["resolved"] == 1, counts
        assert counts["critical"] == 2, counts
        assert counts["warning"] == 3, counts  # 历史 1 条 + 两条 source.no_data（默认 warning）
        assert counts["info"] == 1, counts
        assert listing.data["total"] == 6
        assert counts["open"] + counts["acknowledged"] == listing.data["total"]

        user = await sessions.resolve(db, admin)
        assert user is not None

        only_resolved = await alerts_service.list_page(
            db, user=user, condition_state="resolved"
        )
        assert only_resolved["total"] == 1
        assert [item["id"] for item in only_resolved["items"]] == [unresolved["id"]]
        assert only_resolved["items"][0]["resolution_reason"] == "data_resumed"
        assert only_resolved["items"][0]["resolved_at"] is not None
        # counts 只在授权集合内统计，不随筛选收窄（契约 §9.15）
        assert only_resolved["counts"]["resolved"] == 1
        assert only_resolved["counts"]["open"] == 5

        only_active = await alerts_service.list_page(
            db, user=user, condition_state="active"
        )
        assert only_active["total"] == 5
        assert all(item["condition_state"] == "active" for item in only_active["items"])
        assert all(item["resolved_at"] is None for item in only_active["items"])

        # 非机器值当没传，保持既有全条件状态结果
        ignored = await alerts_service.list_page(
            db, user=user, condition_state="bogus"
        )
        assert ignored["total"] == 6

    _run_with_db(api_db, _scenario)


# --- D-100 第二阶段：判定事实 → `source.no_data` 生命周期 -------------------


NODATA_KEY = nodata_service.NO_DATA_KEY


def _nodata_snapshot(
    *,
    timeout_sec: int = 60,
    grace_sec: int = 5,
    severity: str = "critical",
    resource_id: str = "src_nod",
) -> str:
    """发布冻结快照：一个 extract 节点，`read.no_data_alert` 四键齐全。"""
    return json.dumps(
        {
            "nodes": [
                {
                    "step_id": "s1",
                    "role": "extract",
                    "resource_id": resource_id,
                    "step_ids": ["s1", "s1b"],
                    "datasource_type": "kafka",
                    "read": {
                        "ds_id": "ds_nod",
                        "table": "orders",
                        NODATA_KEY: {
                            "enabled": True,
                            "timeout_sec": timeout_sec,
                            "startup_grace_sec": grace_sec,
                            "severity": severity,
                        },
                    },
                }
            ]
        },
        ensure_ascii=False,
    )


def _nodata_binding_seed(
    *,
    flow_id: str = "flw_nod",
    execution_id: str = "exe_nod",
    snapshot: str | None = None,
    draft_read: dict | None = None,
    step_rows: int = 0,
) -> list[tuple[str, tuple]]:
    """已发布流程 + 冻结快照 + running 执行 + 两个 running 的 extract 步骤。

    `draft_read` 非空时同时插一条 `dfc_flow_step`（草稿配置），用来证明运行期
    只认冻结快照。
    """
    statements: list[tuple[str, tuple]] = [
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at,"
            " workspace_id, category_id) VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_test') ON CONFLICT (id) DO NOTHING",
            (flow_id, "无数据流程", "ws_test"),
        ),
        (
            "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
            " created_at, workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s,"
            " '2026-11-20 10:00:00', 'ws_test')"
            " ON CONFLICT (flow_id, release) DO NOTHING",
            (flow_id, snapshot or _nodata_snapshot()),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id)"
            " VALUES (%s, %s, 'v1', %s, 'running', 'cron', %s, '2026-11-20 10:00:00',"
            " 'admin', %s) ON CONFLICT (id) DO NOTHING",
            (
                execution_id,
                flow_id,
                f"run_{execution_id}",
                f"trace-{execution_id}",
                "ws_test",
            ),
        ),
    ]
    for step_id, name in (("s1", "抽取 A"), ("s1b", "抽取 B")):
        statements.append(
            (
                "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, rows)"
                " VALUES (%s, %s, %s, 'running', %s) ON CONFLICT DO NOTHING",
                (execution_id, step_id, name, step_rows),
            )
        )
    if draft_read is not None:
        statements.append(
            (
                "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, read_json, x, y, w, h)"
                " VALUES (%s, 's1', '抽取 A', 'extract', %s, 0, 0, 120, 60)"
                " ON CONFLICT (flow_id, step_id) DO UPDATE SET read_json = EXCLUDED.read_json",
                (flow_id, json.dumps(draft_read, ensure_ascii=False)),
            )
        )
    return statements


def _evidence(row: dict) -> dict:
    raw = row.get("evidence_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    if isinstance(raw, str) and raw.strip():
        return json.loads(raw)
    return {}


def _read_fact(
    partition: str = "0",
    *,
    records: int | None = 0,
    poll_ok: bool = True,
    assigned: bool = True,
    paused: bool = False,
    backpressure: bool = False,
    observed_at: float | None = None,
) -> dict:
    """一条逐分区可信读取事实（字段名与 step 上报的 `read_facts` 一致）。"""
    fact: dict = {
        "partition": partition,
        "assigned": assigned,
        "poll_ok": poll_ok,
        "records": records,
        "paused": paused,
        "backpressure": backpressure,
    }
    if observed_at is not None:
        fact["observed_at"] = observed_at
    return fact


def _receipt_seed(
    *,
    execution_id: str = "exe_nod",
    step_ids: tuple[str, ...] = ("s1", "s1b"),
    read_facts: list[dict] | None = None,
    observed_at: float | None = None,
) -> list[tuple[str, tuple]]:
    """给每个 step 写一条可信 IPC 收据（`result_json` 里带 `read_facts`）。

    `observed_at` 与调用方的假时钟同域，供 `observe_steps` 判新鲜度。
    """
    facts = read_facts
    if facts is None:
        facts = [_read_fact(observed_at=observed_at)]
    payload = {
        "type": "counter",
        "epoch": 0,
        "blocks_in": 0,
        "blocks_out": 0,
        "rows": 0,
        "read_facts": facts,
    }
    digest = "0" * 64
    return [
        (
            "INSERT INTO dfc_ipc_receipt (execution_id, step_id, epoch, event_seq,"
            " payload_hash, result_json) VALUES (%s, %s, 0, 1, %s, %s)",
            (execution_id, step_id, digest, Jsonb(payload)),
        )
        for step_id in step_ids
    ]


def _empty_obs(*, records: int = 0, observed_at: float, poll_ok: bool = True) -> dict:
    """一个逻辑 source 的分片观测：单个分区、成功空读（或来数）。键取资源 id。"""
    shard = nodata_service.ShardObservation(
        partition_id="0", records=records, poll_healthy=poll_ok
    )
    return {
        "src_nod": nodata_service.SourceObservation(
            shards=(shard,), observed_at=observed_at
        )
    }


def test_source_no_data_alert_lifecycle(api_db: str) -> None:
    """D-100 第二阶段：宽限期内不建 → 超时建且只 1 条 → 来数 resolve → 再次越阈值新建。

    判定是纯函数（第一阶段），这里验证**落库生命周期**：只用
    `ensure_source_alert` / `resolve_source_alert` 的 upsert 语义，同一执行 + 同一
    逻辑 source 至多一条 active（`uq_alert_source_active`）。
    """
    _seed(api_db, _base_seed() + _nodata_binding_seed())

    async def _scenario(api, db) -> None:
        monitor = await source_alerts_service.SourceNoDataMonitor.load(
            db, "exe_nod", workspace_id="ws_test", flow_id="flw_nod"
        )
        assert monitor.enabled is True
        assert [plan.resource_id for plan in monitor.plans] == ["src_nod"]
        # 运行期读的是冻结快照（四键齐全、severity=critical）
        assert monitor.plans[0].alert == {
            "enabled": True,
            "timeout_sec": 60,
            "startup_grace_sec": 5,
            "severity": "critical",
        }

        async def _rows() -> list[dict]:
            return await db.fetch_all(
                "SELECT id, level, type, title, scope, workspace_id, flow_id, execution_id,"
                " step_id, resource_kind, resource_id, component, role, safe_message,"
                " condition_state, revision, resolved_at, resolution_reason, evidence_json"
                " FROM dfc_alert WHERE type = 'source.no_data' AND execution_id = 'exe_nod'"
                " ORDER BY ts"
            )

        t0 = 1_000_000.0
        # D-115：判定只认可信读取事实，这里直接注入「全部分区成功空读」的观测
        empty = _empty_obs(records=0, observed_at=t0)
        resumed_obs = _empty_obs(records=1, observed_at=t0)
        # a) 宽限期（grace=5s）+ 超时（60s）内：判定为 grace / still_idle，不建
        assert await monitor.tick(db, observations=empty, now=t0) == []
        assert await monitor.tick(db, observations=empty, now=t0 + 60) == []
        assert await _rows() == []

        # b) 越阈值（grace+timeout=65s）：建一条 active，级别取冻结的 severity
        opened = await monitor.tick(db, observations=empty, now=t0 + 66)
        assert len(opened) == 1
        alert = opened[0]
        assert alert["condition_state"] == "active"
        assert alert["level"] == "critical"
        assert alert["type"] == "source.no_data"
        assert alert["scope"] == "workspace"
        assert alert["workspace_id"] == "ws_test"
        assert alert["flow_id"] == "flw_nod"
        assert alert["step_id"] == "s1"
        assert alert["resource_kind"] == "flow_source"
        assert alert["resource_id"] == "src_nod"
        assert alert["component"] == "dfc-worker"
        assert alert["role"] == "worker"
        assert alert["resolved_at"] is None
        assert alert["resolution_reason"] is None
        assert "66" in alert["safe_message"] and "65" in alert["safe_message"]
        evidence = _evidence(alert)
        assert evidence["code"] == "no_data_timeout"
        assert evidence["state"] == "no_data"
        assert evidence["resource_id"] == "src_nod"
        assert evidence["resource_type"] == "flow_source"
        assert evidence["execution_id"] == "exe_nod"
        assert evidence["flow_id"] == "flw_nod"
        assert evidence["step_id"] == "s1"

        # 仍空：同一 active 告警不重复产生事件，仍只有 1 条、revision 不动
        assert await monitor.tick(db, observations=empty, now=t0 + 70) == []
        rows = await _rows()
        assert [row["id"] for row in rows] == [alert["id"]]
        assert rows[0]["revision"] == alert["revision"]

        # c) 来数：某个分区读到记录（records>0）→ 整体 source 恢复 → resolve 同一行
        resumed = await monitor.tick(db, observations=resumed_obs, now=t0 + 80)
        assert len(resumed) == 1
        assert resumed[0]["id"] == alert["id"]
        assert resumed[0]["condition_state"] == "resolved"
        assert resumed[0]["resolution_reason"] == "data_resumed"
        assert resumed[0]["resolved_at"] is not None

        # 再次全空：重新走宽限期，之后**新建**一条（不把旧行翻回 active）
        assert await monitor.tick(db, observations=empty, now=t0 + 90) == []
        again = await monitor.tick(db, observations=empty, now=t0 + 160)
        assert len(again) == 1
        assert again[0]["id"] != alert["id"]
        assert again[0]["condition_state"] == "active"
        rows = await _rows()
        assert len(rows) == 2
        assert {row["condition_state"] for row in rows} == {"active", "resolved"}

        # d) 结束监测：显式收口，重复收口幂等
        closed = await monitor.close(db)
        assert len(closed) == 1
        assert closed[0]["condition_state"] == "resolved"
        assert closed[0]["resolution_reason"] == "monitoring_ended"
        assert await monitor.close(db) == []
        rows = await _rows()
        assert all(row["condition_state"] == "resolved" for row in rows)

    _run_with_db(api_db, _scenario)


def test_source_no_data_alert_uses_frozen_params(api_db: str) -> None:
    """发布后改源不改行为：阈值/级别只认冻结快照，草稿 `read_json` 只是参考。"""
    draft = {
        "ds_id": "ds_nod",
        "table": "orders",
        NODATA_KEY: {
            "enabled": True,
            "timeout_sec": 600,
            "startup_grace_sec": 0,
            "severity": "info",
        },
    }
    _seed(api_db, _base_seed() + _nodata_binding_seed(draft_read=draft))

    async def _scenario(api, db) -> None:
        plans = await no_data_service.load_plans(db, "exe_nod")
        assert len(plans) == 1
        assert plans[0].alert["timeout_sec"] == 60
        assert plans[0].alert["startup_grace_sec"] == 5
        assert plans[0].alert["severity"] == "critical"

        # 草稿再改一次（发布后改源）：运行期判定仍按冻结值
        _seed(
            api_db,
            [
                (
                    "UPDATE dfc_flow_step SET read_json = %s WHERE flow_id = 'flw_nod'"
                    " AND step_id = 's1'",
                    (
                        json.dumps(
                            {
                                "ds_id": "ds_nod",
                                "table": "orders",
                                NODATA_KEY: {
                                    "enabled": True,
                                    "timeout_sec": 100_000,
                                    "startup_grace_sec": 0,
                                    "severity": "info",
                                },
                            },
                            ensure_ascii=False,
                        ),
                    ),
                )
            ],
        )
        reloaded = await no_data_service.load_plans(db, "exe_nod")
        assert reloaded[0].alert["timeout_sec"] == 60
        assert reloaded[0].alert["severity"] == "critical"

        monitor = await source_alerts_service.SourceNoDataMonitor.load(
            db, "exe_nod", workspace_id="ws_test", flow_id="flw_nod"
        )
        t0 = 2_000_000.0
        empty = _empty_obs(records=0, observed_at=t0)
        assert await monitor.tick(db, observations=empty, now=t0) == []
        # 草稿写 100000s，冻结写 65s：64 秒仍不告警
        assert await monitor.tick(db, observations=empty, now=t0 + 64) == []
        opened = await monitor.tick(db, observations=empty, now=t0 + 66)
        assert len(opened) == 1
        assert opened[0]["level"] == "critical"
        assert opened[0]["condition_state"] == "active"

    _run_with_db(api_db, _scenario)


def test_stop_execution_resolves_source_no_data_alert(api_db: str) -> None:
    """停止执行 = 不再有新数据：`monitoring_ended` 收口已开的告警（真实 HTTP 出口）。"""
    _seed(api_db, _base_seed())

    async def _scenario(api, db) -> None:
        admin = await api.ready_token()
        created = await alerts_service.ensure_source_alert(
            db,
            execution_id="exe_al",
            resource_id="src_al",
            title="数据源长时间没有新数据",
            level="warning",
            target="exe_al/src_al",
            workspace_id="ws_test",
            flow_id="flw_al",
            step_id="s1",
            component="dfc-worker",
            role="worker",
            safe_message="已连续 400 秒没有新数据（阈值 300 秒）",
        )
        assert created["condition_state"] == "active"

        stopped = await api.post("/executions/exe_al/stop", token=admin)
        assert stopped.status == 200, stopped.raw

        row = await db.fetch_one(
            "SELECT condition_state, resolved_at, resolution_reason FROM dfc_alert"
            " WHERE id = %s",
            (created["id"],),
        )
        assert row["condition_state"] == "resolved"
        assert row["resolution_reason"] == "monitoring_ended"
        assert row["resolved_at"] is not None

        # 重复停止：幂等，不改写首次收口时刻
        again = await api.post("/executions/exe_al/stop", token=admin)
        assert again.status == 200, again.raw
        after = await db.fetch_one(
            "SELECT condition_state, resolved_at, resolution_reason FROM dfc_alert"
            " WHERE id = %s",
            (created["id"],),
        )
        assert after["resolved_at"] == row["resolved_at"]
        assert after["resolution_reason"] == row["resolution_reason"]

    _run_with_db(api_db, _scenario)


def test_tick_execution_monitors_drives_alert_and_closes_on_end(api_db):
    """运行期入口：调度每拍调一次 `tick_execution_monitors` 就能建告警 / 收口。

    覆盖生产调用路径（不是直接驱动 monitor）：在跑的执行被自动纳入监测，
    执行结束后下一拍按 `monitoring_ended` 收口并移出登记表。
    """

    async def _scenario(api, db):
        source_alerts_service.reset_monitors()
        try:
            t0 = 2_000_000.0
            # D-115：这条入口走 `tick_execution_monitors`（不能注入观测），因此先写
            # 可信 IPC 收据，`observed_at` 与假时钟同域，供 `observe_steps` 判新鲜度。
            _seed(
                api_db,
                _base_seed()
                + _nodata_binding_seed()
                + _receipt_seed(observed_at=t0),
            )

            async def _active() -> list[dict]:
                return await db.fetch_all(
                    "SELECT id, condition_state, level, resolution_reason FROM dfc_alert"
                    " WHERE type = 'source.no_data'"
                    " ORDER BY ts"
                )

            # 第一拍：执行在跑但还在宽限期+超时之内，不建
            assert await source_alerts_service.tick_execution_monitors(db, now=t0) == []
            assert await _active() == []

            # 第二拍：越阈值 → 建一条
            opened = await source_alerts_service.tick_execution_monitors(db, now=t0 + 66)
            assert [row["condition_state"] for row in opened] == ["active"]
            rows = await _active()
            assert len(rows) == 1 and rows[0]["condition_state"] == "active"
            assert rows[0]["level"] == "critical"

            # 执行结束（终态）：下一拍收口并移出登记表
            await db.execute(
                "UPDATE dfc_execution SET status = 'succeeded' WHERE id = 'exe_nod'"
            )
            closed = await source_alerts_service.tick_execution_monitors(db, now=t0 + 80)
            assert [row["condition_state"] for row in closed] == ["resolved"]
            rows = await _active()
            assert rows[0]["condition_state"] == "resolved"
            assert rows[0]["resolution_reason"] == "monitoring_ended"

            # 再一拍：登记表已空，什么都不做
            assert await source_alerts_service.tick_execution_monitors(db, now=t0 + 90) == []
        finally:
            source_alerts_service.reset_monitors()

    _run_with_db(api_db, _scenario)
