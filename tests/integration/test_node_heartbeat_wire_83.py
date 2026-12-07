"""差异文档第 83 条（接口 §9.13.0 独立节点心跳 wire）：心跳独立 wire **不推进**
`/reports` 游标，`/reports` 也**不推进**心跳游标——两条通道各自独立持久。

为什么要新增这个文件（既有 `tests/integration/test_node_heartbeat_wire.py` 已覆盖
「reports 不动 heartbeat_at」）：条目 83 的可复核判据是**双向**的：

1. 只发心跳、从不发报告时，心跳游标 `dfc_node_heartbeat_cursor` 必须推进，
   而报告游标 `dfc_node_report_cursor` 必须**一行都没有**；
2. 两条通道交替推进时，各自的 `last_*_seq` 只跟自己那一路的序号走，
   互不污染（心跳 seq=1..3 与报告 seq=1..2 交错，两个游标各自独立）。

本文件跑真实 PostgreSQL + 真实 HTTP（`support.running_api`），不 mock 任何一层。
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg
import pytest

import support

from dfc.cli import reporter
from dfc.services.node import heartbeat_wire
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers

DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_identity_handlers.ROUTES)

REGISTER_USER = "ops-heartbeat83"
REGISTER_PASSWORD = "Heartbeat83-Passw0rd!2026"
INSTALL_DIR = "/opt/dfc/heartbeat83"
LINUX_ROOT = "/opt/dfc"


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    import base64

    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps([LINUX_ROOT]))
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", raising=False)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _register(api: Any, admin: str, name: str) -> str:
    created = await api.post(
        "/nodes",
        token=admin,
        body={
            "name": name,
            "install_dir": INSTALL_DIR,
            "username": REGISTER_USER,
            "password": REGISTER_PASSWORD,
            "os": "linux",
            "arch": "amd64",
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert created.status == 201, created.raw
    return str(created.data["id"])


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler", "report"],
            "expected_identity_set_revision": listed.data["identity_set_revision"],
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert created.status == 201, created.raw
    return str(created.data["token_once"])


def _hb_rows(dsn: str, node_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=psycopg.rows.dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT boot_id, last_heartbeat_seq, last_received_at"
                " FROM dfc_node_heartbeat_cursor WHERE node_id = %s ORDER BY boot_id",
                (node_id,),
            )
            return list(cur.fetchall())


def _report_rows(dsn: str, node_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=psycopg.rows.dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT boot_id, last_report_seq, last_received_at"
                " FROM dfc_node_report_cursor WHERE node_id = %s ORDER BY boot_id",
                (node_id,),
            )
            return list(cur.fetchall())


async def _hb(api: Any, node_id: str, token: str, boot: str, seq: int):
    body = heartbeat_wire.build_body(
        boot_id=boot, seq=seq, sent_at=datetime.now(timezone.utc)
    )
    return await api.post(f"/internal/nodes/{node_id}/heartbeat", token=token, body=body)


async def _report(api: Any, node_id: str, token: str, boot: str, seq: int) -> int:
    payload = reporter.build_report(
        boot_id=boot, report_seq=seq, monotonic_elapsed_ms=1000 * seq
    )
    url = reporter.reports_url(api.base_url, node_id)
    code, _ = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
    return int(code)


# --------------------------------------------------------------------------- #
# 1. 只有心跳：心跳游标推进，报告游标**一行都没有**
# --------------------------------------------------------------------------- #
def test_heartbeat_alone_never_creates_report_cursor(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-83-hb-only")
        token = await _issue_token(api, admin, node_id)
        boot = str(uuid.uuid4())

        # 没有报告，报告游标起点必须是空
        assert _report_rows(api_db, node_id) == [], "新建节点不应已有报告游标"

        for seq in range(1, 4):
            accepted = await _hb(api, node_id, token, boot, seq)
            assert accepted.status == 202, (accepted.status, accepted.raw)
            assert accepted.data["heartbeat_seq"] == seq

        hb = _hb_rows(api_db, node_id)
        assert len(hb) == 1, f"心跳应只有一条游标：{hb}"
        assert hb[0]["last_heartbeat_seq"] == 3
        # 核心断言：独立心跳不推进 /reports 游标
        rr = _report_rows(api_db, node_id)
        assert rr == [], f"只发心跳不得创建报告游标，实际={rr}"

        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert node["heartbeat_at"] is not None, "心跳应推进 heartbeat_at"
        assert node["sampled_at"] is None, "从未报告，采样时间必须仍为空"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 两条通道交错：序号各走各的游标，互不污染
# --------------------------------------------------------------------------- #
def test_heartbeat_and_report_cursors_are_independent(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-83-mixed")
        token = await _issue_token(api, admin, node_id)
        boot = str(uuid.uuid4())

        # 心跳 seq=1..3；中间夹报告 seq=1..2
        assert (await _hb(api, node_id, token, boot, 1)).status == 202
        assert await _report(api, node_id, token, boot, 1) == 202
        assert (await _hb(api, node_id, token, boot, 2)).status == 202
        assert await _report(api, node_id, token, boot, 2) == 202
        assert (await _hb(api, node_id, token, boot, 3)).status == 202

        hb = _hb_rows(api_db, node_id)
        rr = _report_rows(api_db, node_id)
        assert len(hb) == 1 and len(rr) == 1, (hb, rr)
        assert hb[0]["last_heartbeat_seq"] == 3, f"心跳游标应停在 3：{hb}"
        assert rr[0]["last_report_seq"] == 2, f"报告游标应停在 2：{rr}"

        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert node["heartbeat_at"] is not None
        assert node["sampled_at"] is not None

    _run(api_db, monkeypatch, scenario)
