"""报告入口必须经过协调器：恢复心跳要顺手收口失联告警。

现场教训（alert87b50a24687f）：`InternalNodeReportHandler` 曾直接调
`identity_service.record_report`，绕过了同一事务里的 `coordinator.accept_report`，
结果节点恢复后 `node.offline` 告警一直 active、last_seen 停在失联期。

这里用替身直接跑 handler.post，断言：
1. 走的是协调器（而不是裸的 record_report）；
2. 协调器拿到的是同一个连接/身份/请求体；
3. handler 把协调器返回的 status/payload 原样写给客户端。
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from dfc.web.handlers.ext import node_identity as handler_module


class _Db:
    def __init__(self) -> None:
        self.conn = object()

    @asynccontextmanager
    async def transaction(self):
        yield self.conn


class _Handler:
    def __init__(self) -> None:
        self.db = _Db()
        self.client_ip = "127.0.0.1"
        self.written: list[tuple[object, int]] = []

    async def node_identity(self, node_id: str):
        return {"id": node_id}

    def body_json(self):
        return {"report_seq": 3}

    def write_json(self, payload, status: int = 200) -> None:
        self.written.append((payload, status))


def test_internal_report_goes_through_coordinator(monkeypatch) -> None:
    calls: list[dict] = []

    async def fake_accept(conn, node_id, identity, body, *, ip=None):
        calls.append({"conn": conn, "node_id": node_id, "identity": identity, "body": body, "ip": ip})
        return 200, {"accepted": True}

    async def forbidden_record(*args, **kwargs):
        raise AssertionError("报告入口不得绕过 coordinator.accept_report")

    monkeypatch.setattr(handler_module.coordinator_service, "accept_report", fake_accept)
    monkeypatch.setattr(handler_module.identity_service, "record_report", forbidden_record)

    h = _Handler()
    asyncio.run(handler_module.InternalNodeReportHandler.post(h, "node-x"))

    assert len(calls) == 1
    assert calls[0]["conn"] is h.db.conn
    assert calls[0]["node_id"] == "node-x"
    assert calls[0]["body"] == {"report_seq": 3}
    assert calls[0]["ip"] == "127.0.0.1"
    assert h.written == [({"accepted": True}, 200)]
