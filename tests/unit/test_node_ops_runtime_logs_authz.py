"""`runtime-logs` 的授权/分源拒绝与节点运维越权（差异台账 §3.7 第 39 条 (b)）。

只读真实路由表 + 真实 `ApiHandler.prepare()` 授权链，不连 PG：DB 交互全部替换成
替身（`sessions.resolve` 返回用户字典、`perm.gate()` 返回固定模块集合的假闸门、
`service_log.read_page` / `node.list_processes` / `node.set_quota` 返回常量）。
服务起在 127.0.0.1 的随机端口上，用裸 `asyncio.open_connection` 发请求——这样断言的是
HTTP 状态码与错误信封，而不是「函数被调用过」这种内部约定。

覆盖的拒绝维度（每条都断言**读服务没有被调用**，避免「先查后判」的越权）：

* 无 `Authorization` → 401 `auth.required`（`base.py:179-180`）；
* 有会话但角色没有 `service_log` 模块 → 403 `auth.forbidden`，
  `data.module_id == "service_log"`（`ext/service_log.py` 的 `_require_service_log_read`）；
* `component` 缺失 / 不在 `("dfc-worker","dfc-report")` 闭集 → 400 `common.bad_param`
  （契约 :2037 分源必需）；
* `node_id` 不合法 → 400；
* 节点进程清单缺 `node` 模块 → 403，`data.module_id == "node"`（`ext/node_ops.py:45-57`）；
* 配额调整即使持有 `node` 模块，非 SUPER 仍 403（`node.operate` 是锁定动作，
  `perm.assert_can(..., "maintenance")`，`ext/node_ops.py:88`）。

分源正例同时钉住 `node_source_id` 的拼法：`node:<id>:<component>`。
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest
from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets
from tornado.web import Application

from dfc.services.auth import audit, perm, session as sessions
from dfc.services.node import node
from dfc.services.system import service_log
from dfc.web.handlers.base import ApiNotFoundHandler
from dfc.web.handlers.ext import node_ops, service_log as service_log_api

#: 角色 → 模块布尔。`super` 不看这张表（`perm.can_platform` 先短路返回 True）。
ROLE_MODULES: dict[str, frozenset[str]] = {
    "admin": frozenset({"service_log", "node"}),
    "viewer": frozenset(),
}

ADMIN = {"id": "u-admin", "account": "admin", "role": "admin"}
VIEWER = {"id": "u-viewer", "account": "viewer", "role": "viewer"}
SUPER = {"id": "u-super", "account": "root", "role": "super"}
TOKENS = {"admin-token": ADMIN, "viewer-token": VIEWER, "super-token": SUPER}


class _FakeGate:
    """`perm.gate()` 的替身：只回答权限版本与角色模块集合，永不碰数据库。"""

    revision = 7

    async def ensure_fresh(self, db: Any) -> bool:
        return False

    def modules_of(self, role_key: str) -> frozenset[str]:
        return ROLE_MODULES.get(role_key, frozenset())


def _page(source_id: str) -> dict[str, Any]:
    return {
        "source": {"id": source_id, "node_id": "node-1", "component": "dfc-worker"},
        "items": [],
        "has_more": False,
        "partial": False,
        "gaps": [],
        "collection_state": "ok",
        "last_received_at": None,
        "position": None,
        "generation": 1,
    }


class _Calls:
    """记录替身被调用的参数，用来断言「拒绝发生在读服务之前」。"""

    def __init__(self) -> None:
        self.read_page: list[tuple[str, dict[str, Any]]] = []
        self.list_processes: list[str] = []
        self.set_quota: list[tuple[str, Any, Any]] = []


@pytest.fixture()
def calls(monkeypatch: pytest.MonkeyPatch) -> _Calls:
    recorder = _Calls()

    async def fake_resolve(db: Any, token: Any) -> dict[str, Any] | None:
        return TOKENS.get(token)

    def fake_read_page(source_id: str, **kwargs: Any) -> dict[str, Any]:
        recorder.read_page.append((source_id, kwargs))
        return _page(source_id)

    async def fake_list_processes(db: Any, node_id: str) -> dict[str, Any]:
        recorder.list_processes.append(node_id)
        return {"sampled_at": None, "quality": "ok", "quality_reason": None, "processes": []}

    async def fake_set_quota(db: Any, node_id: str, quota: Any, expected_revision: Any) -> dict[str, Any]:
        recorder.set_quota.append((node_id, quota, expected_revision))
        return {"node_id": node_id, "quota": quota, "quota_revision": 2}

    async def fake_audit(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(sessions, "resolve", fake_resolve)
    monkeypatch.setattr(perm, "gate", lambda: _FakeGate())
    monkeypatch.setattr(service_log, "read_page", fake_read_page)
    monkeypatch.setattr(node, "list_processes", fake_list_processes)
    monkeypatch.setattr(node, "set_quota", fake_set_quota)
    monkeypatch.setattr(audit, "record_for", fake_audit)
    return recorder


def _make_app() -> Application:
    routes = list(service_log_api.ROUTES) + list(node_ops.ROUTES) + [(r"/api/v1/.*", ApiNotFoundHandler)]
    ctx = SimpleNamespace(db=None, client_ip=lambda handler: "127.0.0.1")
    return Application(routes, dfc=ctx, compress_response=False)


async def _request(
    port: int,
    method: str,
    path: str,
    *,
    token: str | None = None,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    lines = [f"{method} {path} HTTP/1.1", "Host: 127.0.0.1", "Connection: close"]
    if token:
        lines.append(f"Authorization: Bearer {token}")
    payload = b""
    if body is not None:
        payload = json.dumps(body).encode("utf-8")
        lines.append("Content-Type: application/json")
        lines.append(f"Content-Length: {len(payload)}")
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("ascii") + payload)
    await writer.drain()
    raw = await reader.read()
    writer.close()
    head, _, rest = raw.partition(b"\r\n\r\n")
    status = int(head.split(b"\r\n")[0].split()[1])
    return status, (json.loads(rest.decode("utf-8")) if rest else {})


def _call(method: str, path: str, *, token: str | None = None, body: dict[str, Any] | None = None):
    """起一个只服务一次请求的本地服务，返回 (status, 信封)。"""

    async def scenario() -> tuple[int, dict[str, Any]]:
        sockets = bind_sockets(0, address="127.0.0.1")
        server = HTTPServer(_make_app())
        server.add_sockets(sockets)
        port = sockets[0].getsockname()[1]
        try:
            return await _request(port, method, path, token=token, body=body)
        finally:
            server.stop()
            for sock in sockets:
                sock.close()

    return asyncio.run(scenario())


LOGS_PATH = "/api/v1/nodes/node-1/runtime-logs"


# ----------------------------------------------------------------------
# runtime-logs：会话 / 模块 / 分源
# ----------------------------------------------------------------------
def test_runtime_logs_requires_session(calls: _Calls) -> None:
    status, envelope = _call("GET", f"{LOGS_PATH}?component=dfc-worker")

    assert status == 401
    assert envelope["err"] == "auth.required"
    assert calls.read_page == []


def test_runtime_logs_forbidden_without_service_log_module(calls: _Calls) -> None:
    status, envelope = _call("GET", f"{LOGS_PATH}?component=dfc-worker", token="viewer-token")

    assert status == 403
    assert envelope["err"] == "auth.forbidden"
    assert envelope["data"]["module_id"] == "service_log"
    assert calls.read_page == []


def test_runtime_logs_reads_requested_component(calls: _Calls) -> None:
    status, envelope = _call("GET", f"{LOGS_PATH}?component=dfc-worker", token="admin-token")

    assert status == 200
    assert envelope["code"] == 0
    assert envelope["data"]["source"]["id"] == "node:node-1:dfc-worker"
    assert [source for source, _ in calls.read_page] == ["node:node-1:dfc-worker"]


def test_runtime_logs_second_component_is_a_separate_source(calls: _Calls) -> None:
    status, _envelope = _call("GET", f"{LOGS_PATH}?component=dfc-report", token="admin-token")

    assert status == 200
    assert [source for source, _ in calls.read_page] == ["node:node-1:dfc-report"]


def test_runtime_logs_rejects_missing_component(calls: _Calls) -> None:
    status, envelope = _call("GET", LOGS_PATH, token="admin-token")

    assert status == 400
    assert envelope["err"] == "common.bad_param"
    assert calls.read_page == []


def test_runtime_logs_rejects_component_outside_closed_set(calls: _Calls) -> None:
    status, envelope = _call("GET", f"{LOGS_PATH}?component=dfc-monitor", token="admin-token")

    assert status == 400
    assert envelope["err"] == "common.bad_param"
    assert calls.read_page == []


def test_runtime_logs_rejects_invalid_node_id(calls: _Calls) -> None:
    status, envelope = _call("GET", "/api/v1/nodes/-bad/runtime-logs?component=dfc-worker", token="admin-token")

    assert status == 400
    assert envelope["err"] == "common.bad_param"
    assert calls.read_page == []


# ----------------------------------------------------------------------
# 节点运维：进程清单 / 配额（旧 /nodes/{id}/logs 之外的两条 W1 端点）
# ----------------------------------------------------------------------
def test_processes_requires_session(calls: _Calls) -> None:
    status, envelope = _call("GET", "/api/v1/nodes/node-1/processes")

    assert status == 401
    assert envelope["err"] == "auth.required"
    assert calls.list_processes == []


def test_processes_forbidden_without_node_module(calls: _Calls) -> None:
    status, envelope = _call("GET", "/api/v1/nodes/node-1/processes", token="viewer-token")

    assert status == 403
    assert envelope["err"] == "auth.forbidden"
    assert envelope["data"]["module_id"] == "node"
    assert calls.list_processes == []


def test_processes_allowed_with_node_module(calls: _Calls) -> None:
    status, envelope = _call("GET", "/api/v1/nodes/node-1/processes", token="admin-token")

    assert status == 200
    assert envelope["code"] == 0
    assert calls.list_processes == ["node-1"]


def test_quota_put_is_super_locked_even_with_node_module(calls: _Calls) -> None:
    """`node.operate` 走 `assert_can(..., "maintenance")`：非 SUPER 一定被服务层拒。"""

    status, envelope = _call(
        "PUT",
        "/api/v1/nodes/node-1/quota",
        token="admin-token",
        body={"quota": 4, "expected_revision": 1},
    )

    assert status == 403
    assert envelope["err"] == "auth.forbidden"
    assert envelope["data"]["module_id"] == "node"
    assert calls.set_quota == []


def test_quota_put_allowed_for_super(calls: _Calls) -> None:
    status, envelope = _call(
        "PUT",
        "/api/v1/nodes/node-1/quota",
        token="super-token",
        body={"quota": 4, "expected_revision": 1},
    )

    assert status == 200
    assert envelope["code"] == 0
    assert calls.set_quota == [("node-1", 4, 1)]


def test_removed_nodes_logs_address_is_route_not_found(calls: _Calls) -> None:
    """旧 `/nodes/{id}/logs` 在真实 HTTP 层落到兜底处理器：404，不是「换个读法」。"""

    status, envelope = _call("GET", "/api/v1/nodes/node-1/logs", token="super-token")

    assert status == 404
    assert envelope["err"] == "common.route_not_found"
    assert calls.read_page == []
