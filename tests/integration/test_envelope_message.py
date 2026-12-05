"""契约 §2.1 / 不变量 I-1：成功信封的 `message` 恒为字面量 `"ok"`。

设计原文（`docs/design/接口契约.md`）：

- `:17`（I-1）「业务 JSON 统一 `code/message/data` 信封；成功 `message` 固定为 `ok`，
  失败消息使用安全可变文本；运维例外见 §7.4」。
- `:32`（§2.1）「`message` 恒为字面量 `"ok"`；提示放 data 业务字段，例如
  `{"execution": …, "message": "停止请求已受理，等待有界排空"}`，受理不代表完成或丢弃
  未知结果」。

历史实现里 exec / flow_offline / node_command / node_terminal 这 4 个处理器把业务提示
提升到了信封 `message`（幂等重放还会因为「首次响应的 message 不入库」而与首次不一致）。
本文件逐个回放这些路径，锁住「信封恒 ok + 提示在 data 的业务字段」，并用一条失败路径
反证规则没做过头：失败体的 `message` 仍是安全可变文案，不参与这条不变量。

受控命令端点 `/api/v1/nodes/{id}/commands` 已按 D-251 下线（契约 2016 行版全文零命中），
`node_command` 那条回放用例随之删除，改为在 `tests/integration/test_route_catalog.py`
断言这两个路径不再匹配路由。其余 4 个处理器的回放保持不变。

说明：`dfc/web/routes.py` 不在本域写域内，尚未挂载本域路由；这里在测试内把本域
`ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import uuid
import zlib

import support

from dfc.common import timeutil
from dfc.services.exec import execution as execution_service
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import flow_offline as flow_offline_handlers
from dfc.web.handlers.ext import node_terminal as node_terminal_handlers

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(flow_offline_handlers.ROUTES)
    + list(node_terminal_handlers.ROUTES)
)

#: 成功信封唯一合法值（契约 §2.1）
OK_MESSAGE = "ok"

#: 终端会话创建时 handler 放在 data 业务字段里的提示（`node_terminal.py`）
TERMINAL_SESSION_MESSAGE = "终端会话已创建，请用返回的地址建立连接"

#: 交互终端的 6 个预算键（`dfc/services/node/terminal.py` 的 `_BUDGET_SPEC`）：部署期必须
#: 逐项显式配置，缺任一项按 fail-closed 回 503 `common.not_ready`，不回退无界默认。
TERMINAL_BUDGET_ENV = {
    "DFC_NODE_TERMINAL_SESSION_SECONDS": "300",
    "DFC_NODE_TERMINAL_MAX_FRAMES": "1000",
    "DFC_NODE_TERMINAL_MAX_FRAME_BYTES": "4096",
    "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES": "4",
    "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES": "1024",
    "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE": "4",
}


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据（执行/流程/节点都没有「创建」HTTP 接口可复用的最小路径，直接进库）
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-envelope-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _seed_execution(
    dsn: str,
    execution_id: str,
    *,
    owner: str = support.ADMIN_ACCOUNT,
    status: str = "running",
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total, created_by,"
        " flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test')",
        (
            execution_id,
            "flow_envelope",
            "r1",
            f"run_{execution_id}",
            status,
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            20,
            10,
            100,
            1,
            2,
            owner,
            owner,
            "ready",
        ),
    )
    return execution_id


def _seeded_ip(node_id: str) -> str:
    """按 id 派生稳定 IP —— 内置 `hash()` 带进程盐，会撞 `uq_node_ip`。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.9.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(dsn: str, node_id: str, *, status: str = "online") -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version, heartbeat_at,"
        " sampled_at, registered_at, os, arch, install_dir, os_username_cipher,"
        " os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats', %s, %s)",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            status,
            "1.0.0",
            timeutil.now(),
            timeutil.now(),
            timeutil.now(),
            "linux",
            "amd64",
            "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
            "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
        ),
    )
    return node_id


async def _seed_flow(dsn: str, flow_id: str, *, release: str = "v1") -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
        " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
        " workspace_id, category_id)"
        " VALUES (%s, %s, 'published', %s, 1, NULL, 30, 30, 5, %s, %s, %s, 'ws_test', 'cat_test')",
        (
            flow_id,
            f"流程 {flow_id}",
            release,
            support.ADMIN_ACCOUNT,
            timeutil.now(),
            timeutil.now(),
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, created_at,"
        " workspace_id)"
        " VALUES (%s, %s, 'running', %s, '{}', %s, 'ws_test')",
        (flow_id, release, support.ADMIN_ACCOUNT, timeutil.now()),
    )
    return flow_id


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #
async def _scenario_stop(api, dsn: str) -> None:
    """① 停止执行：信封 ok，提示在 data.message（服务层原文）。"""
    token = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe-envelope-stop")

    resp = await api.post(f"/executions/{execution_id}/stop", token=token)

    assert resp.status == 200, resp.raw
    assert resp.code == 0, resp.raw
    assert resp.message == OK_MESSAGE, resp.raw
    assert resp.data["message"] == execution_service.STOP_ACCEPTED_MESSAGE, resp.raw
    assert resp.data["execution"]["status"] == "running", resp.raw


async def _scenario_flow_offline(api, dsn: str) -> None:
    """② 流下线：信封 ok，「release v1 已下线」在 data.message。"""
    token = await api.ready_token()
    flow_id = await _seed_flow(dsn, "flow-envelope-offline", release="v1")

    resp = await api.post(f"/flows/{flow_id}/offline", token=token, body={})

    assert resp.status == 200, resp.raw
    assert resp.code == 0, resp.raw
    assert resp.message == OK_MESSAGE, resp.raw
    assert resp.data["release"] == "v1", resp.raw
    assert resp.data["status"] == "offline", resp.raw
    assert resp.data["message"] == "release v1 已下线", resp.raw


async def _scenario_terminal_session(api, dsn: str) -> None:
    """④ 交互终端会话创建（201）：信封 ok，提示在 data.message。"""
    token = await api.ready_token()
    node_id = await _seed_node(dsn, "node-envelope-term")

    resp = await api.post(f"/nodes/{node_id}/terminal-sessions", token=token, body={})

    assert resp.status == 201, resp.raw
    assert resp.code == 0, resp.raw
    assert resp.message == OK_MESSAGE, resp.raw
    assert resp.data["message"] == TERMINAL_SESSION_MESSAGE, resp.raw
    assert resp.data["node_id"] == node_id, resp.raw
    assert resp.data["ws_path"] == f"/api/v1/node-terminal/{resp.data['session_id']}", resp.raw


async def _scenario_failure_message(api, dsn: str) -> None:
    """⑤ 反证：失败体不受这条不变量约束，`message` 仍是安全可变文案。"""
    token = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe-envelope-done", status="succeeded")

    stopped = await api.post(f"/executions/{execution_id}/stop", token=token)

    assert stopped.status == 409, stopped.raw
    assert stopped.code == 409, stopped.raw
    assert stopped.err == "execution.not_stoppable", stopped.raw
    assert stopped.message != OK_MESSAGE, stopped.raw
    assert "当前" in stopped.message, stopped.raw
    assert stopped.data is None, stopped.raw

    missing = await api.get("/no-such-endpoint", token=token)

    assert missing.status == 404, missing.raw
    assert missing.code == 404, missing.raw
    assert missing.err == "common.route_not_found", missing.raw
    assert missing.message != OK_MESSAGE, missing.raw
    assert missing.data is None, missing.raw


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_stop_accept_envelope_message_is_ok(api_db: str, monkeypatch) -> None:
    """停止受理：信封 `message == "ok"`，提示在 `data["message"]`。"""
    _run(api_db, monkeypatch, _scenario_stop)


def test_flow_offline_envelope_message_is_ok(api_db: str, monkeypatch) -> None:
    """流下线：信封 `message == "ok"`，提示在 `data["message"]`。"""
    _run(api_db, monkeypatch, _scenario_flow_offline)


def test_terminal_session_envelope_message_is_ok(api_db: str, monkeypatch) -> None:
    """终端会话创建 201：信封 `message == "ok"`，提示在 `data["message"]`。"""
    for name, value in TERMINAL_BUDGET_ENV.items():
        monkeypatch.setenv(name, value)
    _run(api_db, monkeypatch, _scenario_terminal_session)


def test_failure_envelope_message_stays_business_text(api_db: str, monkeypatch) -> None:
    """失败体（409/404）：`message` 仍是安全可变文案，不适用「恒 ok」。"""
    _run(api_db, monkeypatch, _scenario_failure_message)
