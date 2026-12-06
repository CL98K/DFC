"""SYS12 —— `GET /overview` 的聚合必须先按可见空间过滤（真实 HTTP + 真实 PG）。

审查条目（`docs/impl/full-repository-audit-2026-12-06.md` 行 377）：

- SYS12 `dfc/services/system/overview.py:433-518`：全局视图**不按用户生成**——
  `payload(db, user)` 拿到 `user` 却完全没用，`_counters`/`_recent`/`_main_flow_id`/
  `flow_object`/`_alerts`/`published`/`schedule_next` 全是全平台口径。任何拿到
  `runtime_monitor.read` 的普通账号（三种内置角色都有）都能在首页读到**别的空间**
  的流程/执行/数据源/告警计数，`flow_object` 还会把别人空间的流程连 `steps[]`
  一起画出来。

契约依据：

- §9.1（`docs/design/接口契约.md:757`）：「`models` / `flows` 必须为**授权范围内**的
  真实计数」；告警摘要「仅在具备对应告警授权时返回；**未授权不返回全平台计数**，
  业务项另核 `runtime_monitor.read`、冻结空间 active membership」。
- §7（`:337`）：「列表、总数、搜索、聚合与 WS 均先过滤授权集合再计算，不查询或
  泄露不可见空间」。

用例覆盖：一个只属于 A 空间的普通账号，首页看到的 `flows`/`datasources`/`today_rows`/
`recent`/`flow.steps`/`published`/`schedule_next`/`alerts` 都只能是 A 空间的；
SUPER（全局身份）仍然看到全部。修复前这组断言全红。
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import psycopg
import support

from dfc.common import timeutil
from dfc.web.handlers import overview as overview_handler

WS_VISIBLE = support.TEST_WORKSPACE_ID  # 用例前置已播种（含默认分类 cat_ws_test）
WS_HIDDEN = "ws_b2b_ov_hidden"
FLOW_VISIBLE = "flw_b2b_ov_visible"
FLOW_HIDDEN = "flw_b2b_ov_hidden"
DS_VISIBLE = "ds_b2b_ov_visible"
DS_HIDDEN = "ds_b2b_ov_hidden"
EXE_VISIBLE = "exe_b2b_ov_visible"
EXE_HIDDEN = "exe_b2b_ov_hidden"
ALERT_PLATFORM = "alt_b2b_ov_platform"
ALERT_VISIBLE = "alt_b2b_ov_visible"
ALERT_HIDDEN = "alt_b2b_ov_hidden"
PASSWORD = "Passw0rd#2026"
ACCOUNT = "b2b_ov_viewer"

ROUTES = list(overview_handler.ROUTES)


# --------------------------------------------------------------------------- #
# 运行器 / 路由
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _exec(dsn: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


# --------------------------------------------------------------------------- #
# 造数：两个空间各一套资产/执行/告警，隐藏空间的那套更「新」更「大」
# --------------------------------------------------------------------------- #
def _workspace_sql(workspace_id: str, name: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " updated_at, member_revision, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'admin', now(), now(), 1, 'flow', 'business')",
        (workspace_id, name),
    )


def _classification_sql(workspace_id: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
        " created_by, created_at) VALUES (%s, %s, %s, false, 1, 'admin', now())",
        (f"cat_{workspace_id}", workspace_id, f"{workspace_id} 默认分类"),
    )


def _flow_sql(
    flow_id: str, name: str, workspace_id: str, *, category_id: str, status: str = "draft"
) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_flow (id, name, status, release, cron, owner, created_at,"
        " updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, 'v1', '0 2 * * *', 'admin', now(), now(), %s, %s)",
        (flow_id, name, status, workspace_id, category_id),
    )


def _step_sql(flow_id: str, name: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, x, y, w, h)"
        " VALUES (%s, %s, %s, 'extract', 10, 10, 100, 60)",
        (flow_id, f"stp_{flow_id}", name),
    )


def _datasource_sql(
    ds_id: str, workspace_id: str, category_id: str
) -> tuple[str, tuple[Any, ...]]:
    stamp = timeutil.utcnow()
    return (
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader',"
        " 'connected', 1, %s, %s, 'sql', '{}'::jsonb, 'admin', %s, 1, %s)",
        (ds_id, f"概览-{ds_id}", stamp, stamp, workspace_id, category_id),
    )


def _execution_sql(
    execution_id: str, flow_id: str, workspace_id: str, rows: int, *, minutes_ago: int = 0
) -> tuple[str, tuple[Any, ...]]:
    started = timeutil.utcnow() - timedelta(minutes=minutes_ago)
    return (
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, created_by, flow_owner, workspace_id, rows_total)"
        " VALUES (%s, %s, 'v1', %s, 'succeeded', 'manual', %s, %s, 'admin', 'admin',"
        " %s, %s)",
        (
            execution_id,
            flow_id,
            f"run_{execution_id}",
            "t" * 32,
            started,
            workspace_id,
            rows,
        ),
    )


def _schedule_sql(flow_id: str, next_run_sql: str) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_schedule (flow_id, enabled, cron, timezone, timezone_version,"
        " misfire_policy, overlap_policy, revision, effective_at, next_run)"
        f" VALUES (%s, 1, '0 2 * * *', 'Asia/Shanghai', '2026a', 'coalesce_latest',"
        f" 'skip', 1, now(), {next_run_sql})",
        (flow_id,),
    )


def _alert_sql(
    alert_id: str, title: str, *, scope: str, workspace_id: str | None
) -> tuple[str, tuple[Any, ...]]:
    return (
        "INSERT INTO dfc_alert (id, level, type, title, ts, scope, workspace_id,"
        " resource_kind, resource_id, component, role, revision)"
        " VALUES (%s, 'warning', 'exec_failed', %s, now(), %s, %s, 'execution',"
        " 'exe_b2b', 'scheduler', 'worker', 1)",
        (alert_id, title, scope, workspace_id),
    )


def _seed(dsn: str, user_id: str) -> None:
    _exec(
        dsn,
        [
            _workspace_sql(WS_HIDDEN, "B2b 概览隐藏空间"),
            _classification_sql(WS_HIDDEN),
            # 可见空间：1 流程 / 1 数据源 / 1 执行(10 行) / 1 告警，且没有调度
            _flow_sql(FLOW_VISIBLE, "可见流程", WS_VISIBLE, category_id=support.TEST_CATEGORY_ID),
            _step_sql(FLOW_VISIBLE, "可见步骤"),
            _datasource_sql(DS_VISIBLE, WS_VISIBLE, support.TEST_CATEGORY_ID),
            _execution_sql(EXE_VISIBLE, FLOW_VISIBLE, WS_VISIBLE, 10),
            _alert_sql(ALERT_VISIBLE, "可见空间告警", scope="workspace", workspace_id=WS_VISIBLE),
            # 隐藏空间：1 流程 / 1 数据源 / 1 执行(90 行) / 1 告警 / 最近一次调度
            _flow_sql(FLOW_HIDDEN, "隐藏流程", WS_HIDDEN, category_id=f"cat_{WS_HIDDEN}"),
            _step_sql(FLOW_HIDDEN, "隐藏步骤"),
            _datasource_sql(DS_HIDDEN, WS_HIDDEN, f"cat_{WS_HIDDEN}"),
            _execution_sql(EXE_HIDDEN, FLOW_HIDDEN, WS_HIDDEN, 90),
            _alert_sql(ALERT_HIDDEN, "隐藏空间告警", scope="workspace", workspace_id=WS_HIDDEN),
            _alert_sql(ALERT_PLATFORM, "平台告警", scope="platform", workspace_id=None),
            _schedule_sql(FLOW_HIDDEN, "now() + interval '1 hour'"),
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at, module_actions) VALUES (%s, %s, 'active', 'admin', now(),"
                " '{}'::jsonb) ON CONFLICT DO NOTHING",
                (WS_VISIBLE, user_id),
            ),
        ],
    )


# --------------------------------------------------------------------------- #
# 账号
# --------------------------------------------------------------------------- #
async def _viewer_token(api: support.Api, admin: str, dsn: str) -> str:
    """建一个只属于 A 空间的普通账号（normal 出厂就带 `runtime_monitor.read`）。"""
    created = await api.create_user(admin, ACCOUNT, role="normal", password=PASSWORD)
    assert created.status == 201, created.raw
    _seed(dsn, str(created.data["id"]))
    return await api.login_token(ACCOUNT, PASSWORD)


async def _overview(api: support.Api, token: str) -> dict[str, Any]:
    resp = await api.get("/overview", token=token)
    assert resp.status == 200, resp.raw
    return dict(resp.data)


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_overview_is_scoped_to_visible_workspaces(api_db: str, monkeypatch) -> None:
    """非全局账号的首页只能看到自己空间的那一套（SYS12）。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        viewer = await _viewer_token(api, admin, dsn)
        data = await _overview(api, viewer)

        # 计数只算可见空间：各 1，而不是全平台各 2
        assert data["flows"] == 1, data
        assert data["datasources"] == 1, data
        assert data["datasources_error"] == 0, data

        # 今天搬的行数只算可见空间的执行（10，而不是 100）
        assert data["today_rows"] == 10, data
        assert data["executions_today"]["total"] == 1, data["executions_today"]
        assert data["executions_today"]["succeeded"] == 1, data["executions_today"]

        # 最近执行里不能出现别人空间的执行
        assert [item["id"] for item in data["recent"]] == [EXE_VISIBLE], data["recent"]

        # 主流程卡片必须是可见流程，连 steps 一起
        assert data["flow"]["id"] == FLOW_VISIBLE, data["flow"]
        assert [step["name"] for step in data["flow"]["steps"]] == ["可见步骤"], data["flow"]

        # 最近调度在隐藏空间上，非成员看不到
        assert data["schedule_next"] == {}, data["schedule_next"]
        assert data["published"] == {"models": 0, "flows": 0}, data["published"]

        # 告警：平台告警（`alert` 模块）＋ 可见空间的业务告警，隐藏空间的那条不算
        # （口径与 `alerts._visible_where`、`GET /alerts` 完全一致，契约 §9.15）。
        assert "alerts" in data, data
        assert data["alerts"]["open"] == 2, data["alerts"]
        assert {item["id"] for item in data["alerts"]["items"]} == {
            ALERT_PLATFORM,
            ALERT_VISIBLE,
        }, data["alerts"]

    _run(api_db, monkeypatch, _scenario)


def test_overview_super_still_sees_everything(api_db: str, monkeypatch) -> None:
    """全局身份不受空间过滤（修复不能把 SUPER 也一起收窄）。"""

    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        viewer = await _viewer_token(api, admin, dsn)
        assert viewer  # 只是为了让两个空间/两套数据都造出来
        data = await _overview(api, admin)

        assert data["flows"] == 2, data
        assert data["datasources"] == 2, data
        assert data["today_rows"] == 100, data
        assert {item["id"] for item in data["recent"]} == {EXE_VISIBLE, EXE_HIDDEN}
        assert data["flow"]["id"] == FLOW_HIDDEN, data["flow"]  # 隐藏空间的执行更新
        assert data["schedule_next"]["flow_id"] == FLOW_HIDDEN, data["schedule_next"]
        assert data["alerts"]["open"] == 3, data["alerts"]

    _run(api_db, monkeypatch, _scenario)
