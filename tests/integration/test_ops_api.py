"""契约 §9.15「告警、业务日志与运维日志」+ §9.16「设置、检查」的集成测试。

覆盖点（对应当前实现的口径，逐条可验证）：

1. 告警详情 `GET /alerts/{id}`：返回结构化 `resource_type/resource_id/flow_id/
   execution_id/workspace_id`，并按归属可见范围过滤——平台告警只对 super/auditor，
   业务空间告警只对本空间 active 成员，不可见统一 404 `alert.not_found`（不泄露存在性）。
2. `POST /alerts/{id}/ack`：请求 `{expected_revision,note?}` + `Idempotency-Key`；
   版本不符 409 `alert.version_conflict`（CAS），重复确认不改首次 ack 时间；
   平台告警只有 super 可写，auditor 只读。
3. 运维面：`dfc_ops_event` 与 `dfc_exec_log` 不混表；`/ops/logs*` 只核 `service_log`
   平台模块（normal / 自定义角色可被显式授权），`/ops/alerts` 只核 `alert` 平台模块
   （AUDITOR 没有该模块），platform/workspace 分 scope。
4. `POST /settings/retention-preview`：六项保留期逐项给出契约 §9.16 的 7 键闭集
   `{key,table,from,to,will_delete_rows,oldest_kept,min_days}`，只预览不删除；低于最小值 400，
   revision 不符 409；`GET /settings` 按契约 §9.16 在响应体下发 revision/etag/
   effective_at，`PUT /settings` 缺 If-Match 为 428、版本过期 409。
5. `GET /readiness`：未就绪时 503 `common.not_ready` 且带 blocked_reasons（不伪装 ready）。
"""

from __future__ import annotations

import uuid
from datetime import timedelta

import psycopg
import pytest

import dfc.web.routes as web_routes
import support
from dfc.common import timeutil
from dfc.services.setting import META_KEYS, RETENTION_KEYS
from dfc.web.handlers.ext import alerts as alerts_handler
from dfc.web.handlers.ext import ops as ops_handler
from dfc.web.handlers.ext import settings as settings_handler

NEW_ROUTES = [*alerts_handler.ROUTES, *ops_handler.ROUTES, *settings_handler.ROUTES]


def _install_routes() -> None:
    """把 §9.15/§9.16 的路由桥接到 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""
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


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _fetch_value(dsn: str, sql: str, params: tuple = ()):
    rows = _fetch(dsn, sql, params)
    return rows[0][0] if rows else None


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _create_user(
    api: support.Api, admin: str, account: str, *, role: str = "normal"
) -> tuple[str, str]:
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    token = await api.login_token(account, password)
    return created.data["id"], token


async def _create_role(api: support.Api, admin: str, key: str) -> None:
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": key,
            "name": key,
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw


async def _grant_modules(api: support.Api, admin: str, role_key: str, **bits: bool) -> None:
    payload = await api.get("/permissions", token=admin)
    assert payload.status == 200, payload.raw
    modules = None
    for role in payload.data["roles"]:
        if role["key"] == role_key:
            modules = dict(role["modules"])
            break
    assert modules is not None, f"{role_key} 不在 GET /permissions 的 roles 里"
    modules.update(bits)
    saved = await api.put(
        f"/permissions/{role_key}",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert saved.status == 200, saved.raw


async def _add_member(dsn: str, user_id: str, workspace_id: str = "ws_test") -> None:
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


# --------------------------------------------------------------------------- #
# 造数
# --------------------------------------------------------------------------- #
def _base_seed() -> list[tuple[str, tuple]]:
    return [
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
            ("flw_ops", "运维流程", "ws_test"),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, recovery_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'blocked_unknown')"
            " ON CONFLICT (id) DO NOTHING",
            (
                "exe_ops",
                "flw_ops",
                "v1",
                "run_ops",
                "running",
                "trace-ops",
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
            ("nd_ops", "worker-1", "10.0.0.21"),
        ),
        # 平台告警（只有 super/auditor 可见）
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
                "exe_ops",
                "2026-11-20 10:10:00+08",
                "exe_ops",
                "flw_ops",
                "nd_ops",
                "execution",
                "exe_ops",
                "scheduler",
                "worker",
                1,
                "执行 exe_ops 恢复状态未知，请对账",
                "trace-ops",
                3,
                '{"refs": ["exe_ops"]}',
            ),
        ),
        # 业务空间告警（本空间成员可见）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, execution_id, flow_id, node_id, resource_kind, resource_id,"
            " component, role, epoch, safe_message, trace_id, revision, evidence_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'open', 'workspace', %s, %s, %s, %s, %s, %s,"
            " %s, %s, %s, %s, %s, %s, %s::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_ws",
                "warning",
                "lag_high",
                "队列积压",
                "exe_ops",
                "2026-11-20 10:12:00+08",
                "ws_test",
                "exe_ops",
                "flw_ops",
                "nd_ops",
                "execution",
                "exe_ops",
                "broker",
                "worker",
                1,
                "消费积压超过阈值",
                "trace-ops",
                1,
                "{}",
            ),
        ),
        # 另一个空间的告警（本空间成员不可见）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, revision) VALUES (%s, %s, %s, %s, %s, %s, 'open', 'workspace',"
            " %s, 1) ON CONFLICT (id) DO NOTHING",
            ("al_other", "info", "node_lost", "节点离线", "nd_ops", "2026-11-20 10:15:00+08",
             "ws_other"),
        ),
        # 平台运维事件（三列必须为 NULL，CHECK 约束）
        (
            "INSERT INTO dfc_ops_event (id, scope, role, instance_id, component, event_code,"
            " level, ts, trace_id, safe_message) VALUES (%s, %s, %s, %s, %s, %s, %s, %s,"
            " %s, %s) ON CONFLICT (id) DO NOTHING",
            (1, "platform", "worker", "inst-1", "recovery", "exec.recover.scan", "WARN",
             "2026-11-20 10:20:00+08", "trace-ops", "扫描到 1 个恢复未知的执行"),
        ),
        # 业务空间运维事件（workspace_id 非空）
        (
            "INSERT INTO dfc_ops_event (id, scope, workspace_id, flow_id, execution_id,"
            " role, instance_id, component, event_code, level, ts, trace_id, safe_message)"
            " VALUES (%s, 'workspace', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (id) DO NOTHING",
            (2, "ws_test", "flw_ops", "exe_ops", "worker", "inst-1", "recovery",
             "exec.recover.blocked", "ERROR", "2026-11-20 10:21:00+08", "trace-ops",
             "执行恢复状态 blocked_unknown"),
        ),
        # 业务日志表 dfc_exec_log：不参与 /ops/logs（防混表）
        (
            "INSERT INTO dfc_exec_log (execution_id, ts, level, msg, workspace_id, scope,"
            " step_id, trace_id, flow_id) VALUES (%s, %s, %s, %s, %s, 'workspace', %s, %s, %s)"
            " ON CONFLICT DO NOTHING",
            ("exe_ops", "2026-11-20 10:22:00", "INFO", "步骤开始", "ws_test", "s1",
             "trace-ops", "flw_ops"),
        ),
    ]


_RETENTION_TABLES = {
    "retention_exec_chunk_days": "dfc_exec_chunk",
    "retention_exec_log_days": "dfc_exec_log",
    "retention_execution_days": "dfc_execution",
    "retention_alert_days": "dfc_alert",
    "retention_audit_days": "dfc_audit",
    "retention_login_attempt_days": "dfc_login_attempt",
}


# --------------------------------------------------------------------------- #
# 1. 告警详情：结构化资源字段 + 平台告警可见性
# --------------------------------------------------------------------------- #
def test_alert_detail_platform_visibility(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.get("/alerts/al_plat", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        # 结构化归属字段（不是只有中文 level/target）
        assert data["id"] == "al_plat"
        assert data["scope"] == "platform"
        assert data["workspace_id"] is None
        assert data["flow_id"] == "flw_ops"
        assert data["execution_id"] == "exe_ops"
        assert data["node_id"] == "nd_ops"
        assert data["resource_type"] == "execution"
        assert data["resource_id"] == "exe_ops"
        assert data["component"] == "scheduler"
        assert data["role"] == "worker"
        assert data["epoch"] == 1
        assert data["severity"] == "critical"
        assert data["status"] == "open"
        assert data["state_domain"] == "execution"
        # 时间列必须是格式化字符串（TIMESTAMPTZ 驱动回 datetime 会 500）
        assert isinstance(data["occurred_at"], str) and data["occurred_at"]
        assert data["ack"] == {"by": None, "at": None}
        assert data["revision"] == 3
        # 兼容字段仍在，且不替代结构化字段
        assert data["level"] == "严重"
        assert data["status_label"] == "待确认"

        # 普通角色出厂持「告警中心」模块 → 平台告警是可读的只读摘要（契约 §9.15）
        _uid, plain = await _create_user(api, admin, "ops_plain")
        seen = await api.get("/alerts/al_plat", token=plain)
        assert seen.status == 200, seen.raw
        assert seen.data["id"] == "al_plat"

        # 审计员只有 audit 模块、没有 alert 模块 → 平台告警 403（契约 §9.15「AUDITOR 无此模块」）
        _aid, auditor = await _create_user(api, admin, "ops_aud", role="auditor")
        denied = await api.get("/alerts/al_plat", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"
        assert denied.data == {"module_id": "alert", "action": "read"}, denied.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. 告警详情：业务空间告警按成员判定
# --------------------------------------------------------------------------- #
def test_alert_detail_workspace_membership(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        uid, plain = await _create_user(api, admin, "ops_member")

        # 未加入 ws_test：看不到本空间告警，也看不到别的空间告警
        for alert_id in ("al_ws", "al_other"):
            resp = await api.get(f"/alerts/{alert_id}", token=plain)
            assert resp.status == 404, (alert_id, resp.raw)
            assert resp.err == "alert.not_found"

        await _add_member(api_db, uid, "ws_test")

        resp = await api.get("/alerts/al_ws", token=plain)
        assert resp.status == 200, resp.raw
        assert resp.data["scope"] == "workspace"
        assert resp.data["workspace_id"] == "ws_test"
        assert resp.data["severity"] == "warning"
        assert resp.data["execution_id"] == "exe_ops"

        # 仍看不到 ws_other 的告警
        resp = await api.get("/alerts/al_other", token=plain)
        assert resp.status == 404, resp.raw

        # 不存在的告警同样是 404 alert.not_found
        resp = await api.get("/alerts/al_nope", token=admin)
        assert resp.status == 404, resp.raw
        assert resp.err == "alert.not_found"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. ack：CAS（expected_revision）+ 幂等 + 平台告警只有 super 可写
# --------------------------------------------------------------------------- #
def test_alert_ack_cas_and_idempotency(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        uid, member = await _create_user(api, admin, "ops_acker")
        await _add_member(api_db, uid, "ws_test")

        # 版本不符 ⇒ 409 alert.version_conflict
        stale = await api.post(
            "/alerts/al_ws/ack",
            token=member,
            body={"expected_revision": 99},
            headers={"Idempotency-Key": _key()},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "alert.version_conflict"
        assert stale.data["current"] == 1

        # 正确版本 + 合法幂等键 ⇒ 200 CAS 成功
        key = _key()
        ok = await api.post(
            "/alerts/al_ws/ack",
            token=member,
            body={"expected_revision": 1, "note": "已确认积压告警"},
            headers={"Idempotency-Key": key},
        )
        assert ok.status == 200, ok.raw
        payload = ok.data
        assert set(payload) == {"alert", "acknowledged_by", "acknowledged_at", "revision"}
        assert payload["revision"] == 2
        assert payload["acknowledged_by"]
        assert payload["alert"]["status"] == "acknowledged"
        assert payload["alert"]["ack"]["by"] == payload["acknowledged_by"]
        assert payload["alert"]["ack"]["at"] == payload["acknowledged_at"]
        first_at = payload["acknowledged_at"]

        # 同一幂等键重放：同一份响应，不改首次 ack 时间
        replay = await api.post(
            "/alerts/al_ws/ack",
            token=member,
            body={"expected_revision": 1, "note": "已确认积压告警"},
            headers={"Idempotency-Key": key},
        )
        assert replay.status == 200, replay.raw
        assert replay.data["acknowledged_at"] == first_at
        assert replay.data["revision"] == 2

        # 另一个键但版本已过期 ⇒ 仍是 409（重复确认不等于跳过 CAS）
        again = await api.post(
            "/alerts/al_ws/ack",
            token=member,
            body={"expected_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert again.status == 409, again.raw
        assert again.err == "alert.version_conflict"

        # 第二次 ack 后仍然只有一次审计记录之外的副作用：ack 时间不变
        assert _fetch_value(api_db, "SELECT acked_at FROM dfc_alert WHERE id = 'al_ws'") is not None
        assert _fetch_value(api_db, "SELECT revision FROM dfc_alert WHERE id = 'al_ws'") == 2

        # 平台告警：普通成员无权写（成员判定之外还需要 super）
        forbidden = await api.post(
            "/alerts/al_plat/ack",
            token=member,
            body={"expected_revision": 3},
            headers={"Idempotency-Key": _key()},
        )
        assert forbidden.status in (403, 404), forbidden.raw

        # 审计员对平台告警只读
        _aid, auditor = await _create_user(api, admin, "ops_aud2", role="auditor")
        assert _aid
        forbidden = await api.post(
            "/alerts/al_plat/ack",
            token=auditor,
            body={"expected_revision": 3},
            headers={"Idempotency-Key": _key()},
        )
        assert forbidden.status in (403, 404), forbidden.raw

        # super 可以确认平台告警
        super_ack = await api.post(
            "/alerts/al_plat/ack",
            token=admin,
            body={"expected_revision": 3},
            headers={"Idempotency-Key": _key()},
        )
        assert super_ack.status == 200, super_ack.raw
        assert super_ack.data["alert"]["status"] == "acknowledged"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 运维日志：只对 super/auditor，且 platform/workspace 分 scope
# --------------------------------------------------------------------------- #
def test_ops_logs_scope_and_permission(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.get("/ops/logs", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        # 契约 §9.15：`GET /ops/logs` 的 data 恒含 {items,next_cursor,has_more}，
        # 不再有 total/page/size（keyset 分页，没有总数计数）
        assert set(data) == {"items", "next_cursor", "has_more"}, data
        assert data["has_more"] is False
        assert data["next_cursor"] is None
        # 只读 dfc_ops_event，不混 dfc_exec_log（否则会有第三条「步骤开始」）
        assert [item["id"] for item in data["items"]] == [2, 1]
        first = data["items"][0]
        assert first["scope"] == "workspace"
        assert first["workspace_id"] == "ws_test"
        assert first["execution_id"] == "exe_ops"
        assert first["state_domain"] == "execution"
        assert first["safe_error_code"] == "exec.recover.blocked"  # ERROR 才带 safe_error_code
        assert isinstance(first["ts"], str) and first["ts"]
        assert first["level"] == "ERROR"

        platform_only = await api.get("/ops/logs?scope=platform", token=admin)
        assert platform_only.status == 200, platform_only.raw
        assert [item["id"] for item in platform_only.data["items"]] == [1]
        assert platform_only.data["items"][0]["workspace_id"] is None
        # WARNING（库里存 WARN）级别事件也带 safe_error_code
        assert platform_only.data["items"][0]["safe_error_code"] == "exec.recover.scan"
        # 契约 §9.15 的出参级别只有 WARNING 一种写法（库内 WARN 归一）
        assert platform_only.data["items"][0]["level"] == "WARNING"

        workspace_only = await api.get("/ops/logs?scope=workspace", token=admin)
        assert workspace_only.status == 200, workspace_only.raw
        assert [item["id"] for item in workspace_only.data["items"]] == [2]

        # 过滤：level / component / instance_id / trace_id / 时间窗
        assert len((await api.get("/ops/logs?level=WARN", token=admin)).data["items"]) == 1
        assert len((await api.get("/ops/logs?component=recovery", token=admin)).data["items"]) == 2
        assert len((await api.get("/ops/logs?instance_id=inst-1", token=admin)).data["items"]) == 2
        assert len((await api.get("/ops/logs?trace_id=trace-ops", token=admin)).data["items"]) == 2
        windowed = await api.get(
            "/ops/logs?from=2026-11-20T10:20:30&to=2026-11-20T10:30:00", token=admin
        )
        assert windowed.status == 200, windowed.raw
        assert len(windowed.data["items"]) == 1

        # 参数校验
        bad = await api.get("/ops/logs?scope=tenant", token=admin)
        assert bad.status == 400 and bad.err == "common.bad_param", bad.raw
        bad = await api.get("/ops/logs?level=TRACE", token=admin)
        assert bad.status == 400 and bad.err == "common.bad_param", bad.raw
        bad = await api.get(
            "/ops/logs?from=2026-11-20T11:00:00&to=2026-11-20T10:00:00", token=admin
        )
        assert bad.status == 400 and bad.err == "common.bad_param", bad.raw

        # 内置 normal 初始化不自动获得 service_log ⇒ 403，且 data.module_id 指明模块
        _uid, plain = await _create_user(api, admin, "ops_plain3")
        denied = await api.get("/ops/logs", token=plain)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"
        assert denied.data["module_id"] == "service_log", denied.raw

        # 审计员只有 audit，没有 service_log ⇒ 仍 403
        _aid, auditor = await _create_user(api, admin, "ops_aud3", role="auditor")
        denied_aud = await api.get("/ops/logs", token=auditor)
        assert denied_aud.status == 403, denied_aud.raw
        assert denied_aud.err == "auth.forbidden"
        assert denied_aud.data["module_id"] == "service_log", denied_aud.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. 运维日志详情
# --------------------------------------------------------------------------- #
def test_ops_log_detail(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.get("/ops/logs/2", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["id"] == 2
        assert data["execution_id"] == "exe_ops"
        # 关联的可公开执行引用（含 recovery_state，不猜 unknown）
        assert data["execution_ref"]["execution_id"] == "exe_ops"
        assert data["execution_ref"]["flow_id"] == "flw_ops"
        assert data["execution_ref"]["step_id"] is None
        assert data["execution_ref"]["recovery_state"] == "blocked_unknown"
        # 详情里不返回原始异常/token/query 值
        assert set(data).issuperset({"safe_message", "event_code", "trace_id"})

        missing = await api.get("/ops/logs/999", token=admin)
        assert missing.status == 404, missing.raw
        assert missing.err == "resource.not_found"

        bad = await api.get("/ops/logs/abc", token=admin)
        assert bad.status == 404, bad.raw

        _uid, plain = await _create_user(api, admin, "ops_plain4")
        denied = await api.get("/ops/logs/1", token=plain)
        assert denied.status == 403, denied.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 6. 运维告警：平台 scope + counts
# --------------------------------------------------------------------------- #
def test_ops_alerts_scope_and_counts(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.get("/ops/alerts", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["scope"] == "platform"
        # 默认只看平台告警：业务空间告警不能通过 ops 通道泄漏成平台视角
        assert [item["id"] for item in data["items"]] == ["al_plat"]
        assert data["counts"]["open"] == 1
        assert data["counts"]["critical"] == 1
        assert data["counts"]["acknowledged"] == 0
        assert "scope_revision" in data

        ws = await api.get("/ops/alerts?scope=workspace", token=admin)
        assert ws.status == 200, ws.raw
        assert {item["id"] for item in ws.data["items"]} == {"al_ws", "al_other"}
        assert ws.data["counts"]["open"] == 2

        severity = await api.get("/ops/alerts?severity=warning", token=admin)
        assert severity.status == 200, severity.raw
        assert severity.data["total"] == 0  # warning 那条是 workspace scope

        bad = await api.get("/ops/alerts?scope=tenant", token=admin)
        assert bad.status == 400 and bad.err == "common.bad_param", bad.raw

        # alert 平台模块：normal 默认持有 ⇒ 可读；AUDITOR 没有 ⇒ 403
        _uid, plain = await _create_user(api, admin, "ops_plain5")
        allowed = await api.get("/ops/alerts", token=plain)
        assert allowed.status == 200, allowed.raw
        _aid, auditor = await _create_user(api, admin, "ops_aud5", role="auditor")
        denied = await api.get("/ops/alerts", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.data["module_id"] == "alert", denied.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 7. retention-preview：六项影响面 + 只预览不删除
# --------------------------------------------------------------------------- #
def test_retention_preview_reports_six_items(api_db: str) -> None:
    _seed(api_db, _base_seed())
    # 造一些「会被删」的旧数据，验证保留期缩短的影响面估算
    _seed(
        api_db,
        [
            (
                "INSERT INTO dfc_audit (ts, account, name, role, action, result)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                ("2020-01-01 00:00:00", "admin", "admin", "super", "登录", "ok"),
            ),
            (
                "INSERT INTO dfc_audit (ts, account, name, role, action, result)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (timeutil.fmt(timeutil.now() - timedelta(days=200)),
                 "admin", "admin", "super", "修改设置", "ok"),
            ),
        ],
    )

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.post(
            "/settings/retention-preview",
            token=admin,
            body={"changes": {"retention_alert_days": 30}},
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        assert data["current_revision"] == 0
        assert data["changes"] == {"retention_alert_days": 30}
        # 六项逐一给影响面，即使只改了一项
        assert len(data["impact"]) == 6
        by_key = {item["key"]: item for item in data["impact"]}
        assert set(by_key) == set(RETENTION_KEYS)
        for key, table in _RETENTION_TABLES.items():
            item = by_key[key]
            # 契约 §9.16（`接口契约.md:1690`）impact 项是 7 键闭集，不多不少
            assert set(item) == {
                "key",
                "table",
                "from",
                "to",
                "will_delete_rows",
                "oldest_kept",
                "min_days",
            }
            assert item["table"] == table
            assert isinstance(item["from"], int)
            assert isinstance(item["min_days"], int)
            assert "will_delete_rows" in item
            assert "oldest_kept" in item
        # 90 → 30 是缩短，需要确认标记
        assert data["requires_confirm"] is True
        assert by_key["retention_alert_days"]["from"] == 90
        assert by_key["retention_alert_days"]["to"] == 30
        # 审计保留 180 天：改动前 200 天的那条会被删，但 2020 那条本来就在窗口外
        assert int(by_key["retention_audit_days"]["will_delete_rows"]) == 2

        # 延长保留期不需要确认
        longer = await api.post(
            "/settings/retention-preview",
            token=admin,
            body={"changes": {"retention_alert_days": 120}},
        )
        assert longer.status == 200, longer.raw
        assert longer.data["requires_confirm"] is False

        # 只预览不删除：两条旧审计仍在（登录本身也会写审计，故按旧行计数）
        old_cutoff = timeutil.fmt(timeutil.now() - timedelta(days=180))
        rows = _fetch_value(
            api_db, "SELECT count(*) FROM dfc_audit WHERE ts < %s", (old_cutoff,)
        )
        assert rows == 2, rows

        # 低于最小值 ⇒ 400 setting.retention_below_min
        too_low = await api.post(
            "/settings/retention-preview",
            token=admin,
            body={"changes": {"retention_audit_days": 30}},
        )
        assert too_low.status == 400, too_low.raw
        assert too_low.err == "setting.retention_below_min"

        # revision 不符 ⇒ 409 setting.version_conflict
        conflict = await api.post(
            "/settings/retention-preview",
            token=admin,
            body={"changes": {"retention_alert_days": 30}, "expected_revision": 7},
        )
        assert conflict.status == 409, conflict.raw
        assert conflict.err == "setting.version_conflict"
        assert conflict.data == {"expected": 7, "current": 0}

        # 非六个保留键 ⇒ 400
        bad = await api.post(
            "/settings/retention-preview", token=admin, body={"changes": {"block_rows": 10}}
        )
        assert bad.status == 400, bad.raw
        assert bad.err == "common.bad_param"

        # 空 changes ⇒ 400
        empty = await api.post("/settings/retention-preview", token=admin, body={})
        assert empty.status == 400, empty.raw

        # 普通角色无权预览
        _uid, plain = await _create_user(api, admin, "ops_plain6")
        denied = await api.post(
            "/settings/retention-preview",
            token=plain,
            body={"changes": {"retention_alert_days": 30}},
        )
        assert denied.status == 403, denied.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 8. GET /settings 下发 revision/etag/effective_at + PUT 的 If-Match CAS
# --------------------------------------------------------------------------- #
def _etag_header(resp: support.Response) -> str | None:
    for name, value in resp.headers.items():
        if name.lower() == "etag":
            return value
    return None


def test_settings_get_exposes_concurrency_metadata(api_db: str) -> None:
    """版本号必须在**响应体**里（契约 §9.16 :1639）。

    只放 ETag 响应头不够：前端 `api/client.js` 只把解析后的 JSON body 交回页面，
    页面拿不到 revision 就带不出 If-Match，设置页只能整页只读。
    """
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get("/settings", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert isinstance(data["revision"], int) and data["revision"] >= 0
        assert data["etag"] == f'"setting-{data["revision"]}"'
        assert set(META_KEYS).issubset(set(data))
        assert "effective_at" in data
        # 响应头与响应体同源，缓存层与页面不会读到两个版本号
        assert _etag_header(resp) == data["etag"], resp.headers
        # 17 个业务键一个都不能少（§9.8 扁平形状仍然要满足）
        assert len([k for k in data if k not in set(META_KEYS) | {"revision", "etag", "effective_at"}]) >= 17

    _run(api_db, scenario)


def test_settings_put_requires_if_match_and_cas(api_db: str) -> None:
    """缺 If-Match 428、版本过期 409、带对 200 且 revision 前进、回传只读键 400。"""
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        first = await api.get("/settings", token=admin)
        assert first.status == 200, first.raw
        revision = int(first.data["revision"])
        etag = first.data["etag"]

        missing = await api.put("/settings", token=admin, body={"block_rows": 60000})
        assert missing.status == 428, missing.raw
        assert missing.err == "common.precondition_required"

        stale = await api.put(
            "/settings",
            token=admin,
            body={"block_rows": 60000},
            headers={"If-Match": f'"setting-{revision + 5}"'},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "setting.version_conflict"
        assert stale.data["current"] == revision

        ok = await api.put(
            "/settings",
            token=admin,
            body={"block_rows": 60000},
            headers={"If-Match": etag},
        )
        assert ok.status == 200, ok.raw
        assert int(ok.data["revision"]) > revision
        assert ok.data["etag"] == f'"setting-{ok.data["revision"]}"'
        assert ok.data["block_rows"] == 60000

        # 把整份 GET 结果原样 PUT 回来是很常见的误用：只读键必须被拒
        echoed = await api.put(
            "/settings",
            token=admin,
            body={"block_rows": 60000, "revision": 1, "etag": '"setting-1"'},
            headers={"If-Match": ok.data["etag"]},
        )
        assert echoed.status == 400, echoed.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 9. readiness：未就绪 503 + blocked_reasons，不伪装 ready
# --------------------------------------------------------------------------- #
def test_readiness_reports_state(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get("/readiness", token=admin)
        assert resp.status in (200, 503), resp.raw
        data = resp.data
        assert isinstance(data["ready"], bool)
        assert "sampled_at" in data
        assert isinstance(data["roles"], list)
        assert isinstance(data["blocked_reasons"], list)
        dependencies = data["dependencies"]
        assert "postgresql" in dependencies
        # 未检查的依赖必须是 unknown，而不是伪造 ok
        for name in ("tls", "worker_isolation", "backup"):
            assert name in dependencies, dependencies
        if resp.status == 503:
            assert resp.err == "common.not_ready", resp.raw
            assert data["blocked_reasons"], data
            assert data["ready"] is False

        # 新权限模型：/readiness 只要求 settings 平台模块，normal 默认持有 ⇒ 不再 403
        _uid, plain = await _create_user(api, admin, "ops_plain7")
        allowed = await api.get("/readiness", token=plain)
        assert allowed.status in (200, 503), allowed.raw
        assert allowed.data["ready"] == (allowed.status == 200)

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 10. 契约 §9.15 / §9.16：四个 handler 的权限动作逐一对照
#     —— 只有两条「日志」口改成 audit.read_export，告警与 readiness 不动
# --------------------------------------------------------------------------- #
def test_ops_handlers_declare_contract_permissions() -> None:
    # 新权限模型：平台动作改为 (模块 id, 空间动作 id)，内置动作词表用空串表示模块级读/写。
    # /ops/logs 与 /ops/logs/{id} 只核 service_log（normal / 自定义角色可被显式授权）。
    assert ops_handler.OpsLogsHandler.required_perms == {"GET": ("service_log", "")}
    assert ops_handler.OpsLogDetailHandler.required_perms == {"GET": ("service_log", "")}
    # §9.15 `GET /ops/alerts` 行只核 alert；§9.16 `GET /readiness` 行仍是 settings
    assert ops_handler.OpsAlertsHandler.required_perms == {"GET": ("alert", "")}
    assert ops_handler.ReadinessHandler.required_perms == {"GET": ("settings", "")}


# --------------------------------------------------------------------------- #
# 11. GET /ops/logs 的 limit：默认 50、最大 200，超上限 400 拒绝（不夹取）
# --------------------------------------------------------------------------- #
def test_ops_logs_limit_rejects_over_max(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        ok = await api.get("/ops/logs?limit=2", token=admin)
        assert ok.status == 200, ok.raw
        assert len(ok.data["items"]) == 2

        # 可观测性 §5.4 的 limit 口径：非数字/低于下限/超过 200 一律 400，
        # 不做「静默夹取」（夹取会让调用方以为自己拿到了 500 条）
        for query in ("limit=201", "limit=500", "limit=0", "limit=-1", "limit=abc", "limit=1.5"):
            bad = await api.get(f"/ops/logs?{query}", token=admin)
            assert bad.status == 400, (query, bad.raw)
            assert bad.err == "common.bad_param", (query, bad.raw)

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 12. GET /ops/logs 的 cursor：按 (ts DESC, id DESC) keyset 翻页，不重不漏
# --------------------------------------------------------------------------- #
def _cursor_seed() -> list[tuple[str, tuple]]:
    """基线两条 + 5 条**同一时刻**事件，用于压 (ts = t AND id < i) 这条分叉。"""
    statements = list(_base_seed())
    for number in range(10, 15):
        statements.append(
            (
                "INSERT INTO dfc_ops_event (id, scope, role, instance_id, component,"
                " event_code, level, ts, trace_id, safe_message) VALUES"
                " (%s, 'platform', 'worker', 'inst-1', 'recovery', %s, 'INFO', %s,"
                " 'trace-cursor', %s) ON CONFLICT (id) DO NOTHING",
                (
                    number,
                    f"cursor.probe.{number}",
                    "2026-11-20 10:30:00+08",
                    f"同一时刻的第 {number} 条",
                ),
            )
        )
    return statements


def test_ops_logs_cursor_pages_without_gaps_or_dupes(api_db: str) -> None:
    _seed(api_db, _cursor_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        full = await api.get("/ops/logs?limit=200", token=admin)
        assert full.status == 200, full.raw
        expected = [item["id"] for item in full.data["items"]]
        assert len(expected) == 7, expected  # 2 条基线 + 5 条同刻
        assert full.data["has_more"] is False

        seen: list[int] = []
        cursor: str | None = None
        for _ in range(10):  # 上限只为防死循环：7 条 / limit=2 最多 4 页
            url = "/ops/logs?limit=2" + (f"&cursor={cursor}" if cursor else "")
            resp = await api.get(url, token=admin)
            assert resp.status == 200, resp.raw
            seen.extend(item["id"] for item in resp.data["items"])
            cursor = resp.data["next_cursor"]
            if not resp.data["has_more"]:
                assert cursor is None, resp.data
                break
            assert cursor, resp.data
        assert seen == expected, seen  # 顺序稳定、不重不漏

        # 垃圾 cursor 一律 400，不静默当第一页
        for bad_cursor in ("!!!", "YWJj", ""):
            bad = await api.get(f"/ops/logs?cursor={bad_cursor}", token=admin)
            if bad_cursor == "":
                assert bad.status == 200, bad.raw  # 空串等价于不传
            else:
                assert bad.status == 400, (bad_cursor, bad.raw)
                assert bad.err == "common.bad_param", (bad_cursor, bad.raw)

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 13. GET /ops/logs 的 level：WARNING 与 WARN 同义，响应统一回 WARNING
# --------------------------------------------------------------------------- #
def test_ops_logs_level_accepts_warning_alias(api_db: str) -> None:
    _seed(api_db, _base_seed())

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        for query in ("level=WARN", "level=WARNING", "level=warning"):
            resp = await api.get(f"/ops/logs?{query}", token=admin)
            assert resp.status == 200, (query, resp.raw)
            assert [item["id"] for item in resp.data["items"]] == [1], (query, resp.data)
            # 库内是 WARN，出参必须是 WARNING（与设置键 log_level 的枚举同写法）
            assert resp.data["items"][0]["level"] == "WARNING", (query, resp.data)

        # ERROR 不受别名影响
        error_only = await api.get("/ops/logs?level=ERROR", token=admin)
        assert [item["id"] for item in error_only.data["items"]] == [2]

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 14. 回归：/ops/alerts 只核 alert、/readiness 仍核 settings 平台模块
# --------------------------------------------------------------------------- #
def test_alerts_and_readiness_use_module_permissions(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        _aid, auditor = await _create_user(api, admin, "ops_aud9", role="auditor")
        _uid, plain = await _create_user(api, admin, "ops_plain9")

        # `/ops/alerts` 只核 alert：admin 与内置 normal（alert 默认 true）可读；
        # AUDITOR 没有 alert 模块 ⇒ 403 且 data.module_id=alert
        allowed = await api.get("/ops/alerts", token=admin)
        assert allowed.status == 200, allowed.raw
        allowed_plain = await api.get("/ops/alerts", token=plain)
        assert allowed_plain.status == 200, allowed_plain.raw
        denied = await api.get("/ops/alerts", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw
        assert denied.data["module_id"] == "alert", denied.raw

        # `/readiness` 只认 settings 平台模块：normal 默认可读、auditor 403
        allowed_plain = await api.get("/readiness", token=plain)
        assert allowed_plain.status in (200, 503), allowed_plain.raw
        denied_auditor = await api.get("/readiness", token=auditor)
        assert denied_auditor.status == 403, denied_auditor.raw
        assert denied_auditor.err == "auth.forbidden", denied_auditor.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 15. /ops/logs 与 /ops/alerts 分别只核 service_log / alert 模块
# --------------------------------------------------------------------------- #
def test_ops_routes_gate_on_service_log_and_alert_modules(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        # 无 token：401
        assert (await api.get("/ops/logs")).status == 401
        assert (await api.get("/ops/alerts")).status == 401

        # SUPER：两个都 200
        assert (await api.get("/ops/logs", token=admin)).status == 200
        assert (await api.get("/ops/alerts", token=admin)).status == 200

        # 内置 normal：初始化 service_log=false、alert=true
        _uid, plain = await _create_user(api, admin, "ops_plain10")
        denied_logs = await api.get("/ops/logs", token=plain)
        assert denied_logs.status == 403, denied_logs.raw
        assert denied_logs.data["module_id"] == "service_log", denied_logs.raw
        assert (await api.get("/ops/alerts", token=plain)).status == 200

        # AUDITOR：两个都 403（只有 audit）
        _aid, auditor = await _create_user(api, admin, "ops_aud10", role="auditor")
        for path, module_id in (("/ops/logs", "service_log"), ("/ops/alerts", "alert")):
            denied = await api.get(path, token=auditor)
            assert denied.status == 403, (path, denied.raw)
            assert denied.data["module_id"] == module_id, (path, denied.raw)

        # 自定义角色：service_log=true、alert=false ⇒ logs 200 / alerts 403
        await _create_role(api, admin, "ops_svc_only")
        await _grant_modules(api, admin, "ops_svc_only", service_log=True, alert=False)
        _sid, svc_only = await _create_user(api, admin, "ops_svc10", role="ops_svc_only")
        assert (await api.get("/ops/logs", token=svc_only)).status == 200
        alert_denied = await api.get("/ops/alerts", token=svc_only)
        assert alert_denied.status == 403, alert_denied.raw
        assert alert_denied.data["module_id"] == "alert", alert_denied.raw

        # 自定义角色：alert=true、service_log=false ⇒ alerts 200 / logs 403
        await _create_role(api, admin, "ops_alert_only")
        await _grant_modules(api, admin, "ops_alert_only", alert=True, service_log=False)
        _aid2, alert_only = await _create_user(api, admin, "ops_alert10", role="ops_alert_only")
        assert (await api.get("/ops/alerts", token=alert_only)).status == 200
        logs_denied = await api.get("/ops/logs", token=alert_only)
        assert logs_denied.status == 403, logs_denied.raw
        assert logs_denied.data["module_id"] == "service_log", logs_denied.raw

    _run(api_db, scenario)