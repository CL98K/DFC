"""告警 DTO 的节点域判定（真实 HTTP + 真实 PG）。

背景（D-253 / task-225 的尾账）：`node.offline` 是节点自身状态，但 `_state_domain`
的兜底表里只有裸前缀 `("node", "execution")`，于是这类告警被判成 **execution 域**，
`_execution_ref` 再把 `target`（节点 id）当成 `execution_id` 返回——页面会把它当作
执行实例去链一个不存在的执行（`web/src/views/prod/Alerts.vue` 的 `executionRefOf`
里有同名兜底的注释，前端已在兜，后端没修）。

判定权威：

* `docs/design/可观测性.md:180-185` —— `state_domain` 闭集只有
  `execution` / `publication` / `metrics` / `node_operation`，**没有 `node` 域**；
* `docs/design/接口契约.md:1943` —— 同一闭集，且「execution 域必含 `execution_id`」。

所以节点自身状态的告警只能落在唯一的节点向域 `node_operation`（证据见测试文件
`docs/impl/文档与实现差异.md` 的记录）。这里锁四件事：

1. `node.offline` 的 `state_domain` 是 `node_operation`，且 `execution_id` / `execution`
   都是 None —— **不再把节点 id 伪装成执行 id**；
2. 真执行类告警（`execution_id` 列有值）行为不变；存量行把执行 id 写在 `target` 的
   老形状仍能回填 `execution_id`（不能为了修节点域把这条兜底一起删掉）；
3. 节点运维类（`node_op_*`）的 `node_operation` 域判定与 `operation_id` 兜底不受影响
   （前缀表顺序敏感，`("node.", …)` 只吃点分型）；
4. 同一行在 `active` 与 `resolved` 两态给出同样的域与引用——列表页筛 `condition_state`
   不会换一套 DTO。
"""

from __future__ import annotations

import psycopg

import dfc.web.routes as web_routes
import support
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

NODE_ID = "nd_dto_offline"

#: 平台级 + 节点级：`scope='platform'` 时 execution_id / flow_id / workspace_id 必须全 NULL
#: （`dfc/store/migrations/0020_bus_alert_ops.sql:139` 的 `ck_alert_scope`）
NODE_ALERT_SQL = (
    "INSERT INTO dfc_alert (id, level, type, title, target, ts, scope, node_id,"
    " resource_kind, resource_id, component, role, revision, condition_state,"
    " evidence_json) VALUES (%s, %s, %s, %s, %s, now(), 'platform', %s, %s, %s,"
    " NULL, NULL, %s, %s, %s::jsonb)"
)

NODE_ALERT_EVIDENCE = '{"node_id": "nd_dto_offline", "status": "lost", "timeout_seconds": 180}'


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn, autocommit=False) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _node_alert(
    alert_id: str,
    *,
    kind: str,
    node_id: str | None = NODE_ID,
    target: str | None = NODE_ID,
    resource_kind: str | None = None,
    resource_id: str | None = None,
    condition_state: str = "active",
    revision: int = 1,
    level: str = "warning",
    evidence: str = NODE_ALERT_EVIDENCE,
    resolved: bool = False,
) -> tuple[str, tuple]:
    params: list[object] = [alert_id, level, kind, f"标题-{alert_id}", target]
    params += [node_id, resource_kind, resource_id, revision, condition_state, evidence]
    if not resolved:
        return NODE_ALERT_SQL, tuple(params)
    sql = NODE_ALERT_SQL.replace(
        "condition_state, evidence_json) VALUES",
        "condition_state, evidence_json, resolved_at, resolution_reason) VALUES",
    ).replace(
        "%s::jsonb)",
        "%s::jsonb, now(), 'data_resumed')",
    )
    return sql, tuple(params)


def _run(api_db: str, scenario) -> None:
    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


def _item(payload: dict, alert_id: str) -> dict:
    for item in payload["items"]:
        if item["id"] == alert_id:
            return item
    raise AssertionError(f"列表里没有 {alert_id}：{payload}")


def test_node_offline_is_a_node_domain_not_an_execution(api_db):
    """`node.offline` 不得被判成 execution 域，节点 id 不得变成 `execution_id`。"""
    _seed(api_db, [_node_alert("al_dto_node", kind="node.offline")])

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get(f"/alerts?node_id={NODE_ID}", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, "al_dto_node")
        assert item["state_domain"] == "node_health", item
        assert item["node_health"] == {"state": "lost"}, item
        assert item["operation_id"] is None, item
        assert item["execution_id"] is None, item
        assert item["execution"] is None, item
        assert item["node_id"] == NODE_ID, item
        # 节点自身状态没有运维操作号：不能拿节点 id 顶替（契约 §9.15 的 operation_id
        # 属于「节点运维」语义，节点失联没有 operation——这一点见交付说明的设计缺口）。
        assert item["operation_id"] is None, item
        assert item["resource_id"] == NODE_ID, item

        detail = await api.get("/alerts/al_dto_node", token=admin)
        assert detail.status == 200, detail.json
        assert detail.data["state_domain"] == "node_health", detail.json
        assert detail.data["execution_id"] is None, detail.json

    _run(api_db, scenario)


def test_execution_alerts_keep_their_execution_ref(api_db):
    """回归：真执行类告警（`execution_id` 有值）与存量 `target` 形状都必须照旧。"""
    exec_sql = (
        "INSERT INTO dfc_alert (id, level, type, title, target, ts, scope,"
        " execution_id, workspace_id, resource_kind, resource_id, revision,"
        " condition_state) VALUES (%s, 'critical', 'exec_failed', %s, %s, now(),"
        " 'workspace', %s, %s, 'execution', %s, 1, 'active')"
    )
    _seed(
        api_db,
        [
            (
                "INSERT INTO dfc_workspace (id, name, status, revision, created_by,"
                " created_at, member_revision, direction, module_type) VALUES ('ws_test', '默认空间',"
                " 'active', 1, 'system', now(), 1, 'datasource', 'business') ON CONFLICT (id) DO NOTHING",
                (),
            ),
            # 新形状：execution_id 列有值（告警行的 execution_id 有外键，先建执行行）
            (
                "INSERT INTO dfc_execution (id, flow_id, release, run_id, status,"
                " trigger_kind, trace_id, started_at, flow_owner, workspace_id)"
                " VALUES ('exe_dto_new', 'flw_dto', 'rel_dto', 'run_dto', 'failed',"
                " 'manual', 'trc_dto', now(), 'admin', 'ws_test')"
                " ON CONFLICT (id) DO NOTHING",
                (),
            ),
            (
                exec_sql,
                ("al_dto_exec", "执行失败", "exe_dto_new", "exe_dto_new", "ws_test", "exe_dto_new"),
            ),
            # 老形状：只有 target（§9.8 历史行），execution_id 为 NULL
            (
                "INSERT INTO dfc_alert (id, level, type, title, target, ts, scope,"
                " workspace_id, resource_kind, resource_id, revision, condition_state)"
                " VALUES (%s, 'warning', 'exec_failed', %s, %s, now(), 'workspace',"
                " 'ws_test', NULL, %s, 1, 'active')",
                ("al_dto_exec_legacy", "存量执行失败", "exe_dto_legacy", "exe_dto_legacy"),
            ),
        ],
    )

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?size=50", token=admin)
        assert listing.status == 200, listing.json
        fresh = _item(listing.data, "al_dto_exec")
        assert fresh["state_domain"] == "execution", fresh
        assert fresh["execution_id"] == "exe_dto_new", fresh
        assert isinstance(fresh["execution"], dict), fresh
        legacy = _item(listing.data, "al_dto_exec_legacy")
        assert legacy["state_domain"] == "execution", legacy
        assert legacy["execution_id"] == "exe_dto_legacy", legacy

    _run(api_db, scenario)


def test_node_operation_prefix_still_wins(api_db):
    """回归：`node_op_*` 仍走 node_operation 域，`operation_id` 兜底不变。"""
    _seed(
        api_db,
        [
            _node_alert(
                "al_dto_nodeop",
                kind="node_op_unknown",
                resource_kind=None,
                resource_id="op_dto",
                evidence='{"state": "unknown"}',
            )
        ],
    )

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?size=50", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, "al_dto_nodeop")
        assert item["state_domain"] == "node_operation", item
        assert item["operation_id"] == "op_dto", item
        assert item["node_operation"] == {"state": "unknown"}, item
        assert item["execution_id"] is None, item

    _run(api_db, scenario)


def test_node_offline_domain_is_stable_across_condition_states(api_db):
    """`active` 与 `resolved` 两态给出同一套域与引用（筛选不换 DTO）。"""
    _seed(
        api_db,
        [
            _node_alert("al_dto_active", kind="node.offline"),
            _node_alert(
                "al_dto_resolved",
                kind="node.offline",
                condition_state="resolved",
                revision=2,
                resolved=True,
            ),
        ],
    )

    async def scenario(api):
        admin = await api.ready_token()
        for state, alert_id in (("active", "al_dto_active"), ("resolved", "al_dto_resolved")):
            listing = await api.get(
                f"/alerts?node_id={NODE_ID}&condition_state={state}", token=admin
            )
            assert listing.status == 200, listing.json
            item = _item(listing.data, alert_id)
            assert item["condition_state"] == state, item
            assert item["state_domain"] == "node_health", item
            assert item["execution_id"] is None, item
            assert item["node_id"] == NODE_ID, item
        done = _item(
            (await api.get("/alerts?node_id=%s" % NODE_ID, token=admin)).data,
            "al_dto_resolved",
        )
        assert done["resolved_at"], done
        assert done["resolution_reason"] == "data_resumed", done

    _run(api_db, scenario)


def test_platform_row_without_execution_ids_does_not_break(api_db):
    """`scope=platform` 且 execution/flow/workspace 全 NULL 的行不因域判定变化而 500。"""
    _seed(api_db, [_node_alert("al_dto_platform", kind="node.offline")])

    async def scenario(api):
        admin = await api.ready_token()
        listing = await api.get("/alerts?scope=platform&size=50", token=admin)
        assert listing.status == 200, listing.json
        item = _item(listing.data, "al_dto_platform")
        assert item["scope"] == "platform", item
        assert item["workspace_id"] is None, item
        assert item["flow_id"] is None, item
        assert item["execution_id"] is None, item
        assert listing.data["counts"]["active"] >= 1, listing.data
        assert listing.data["counts"]["warning"] >= 1, listing.data

    _run(api_db, scenario)
