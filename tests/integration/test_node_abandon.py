"""未安装节点的删除出口（task-78）：DELETE 自动分流，调用方不再选择处理方式。

产品裁决（2026-12-03，契约 :995）：`DELETE /api/v1/nodes/{id}` 的请求体只剩
`expected_control_revision`；服务端按节点事实决定：

1. 从未安装成功（没有 `last_received_at`、没有 `heartbeat_at`），也没有进行中的
   维护操作 → 直接清理：写墓碑（`deleted_at`/`status='lost'`/`scheduling_disabled`）、
   `last_error` 写明「已自动清理（从未安装成功、从未上报）」、审计「自动清理未安装节点」、
   列表默认隐藏，回 200 `state="deleted"`；
2. 已上报或已安装成功 → 登记一条 `kind='uninstall'` 的卸载意图，回 202（与上线节点
   完全一致）；是否真的卸载由执行器上报决定，本接口不连目标机；
3. 已有一条未结的下线意图 → 409 `node.operation_conflict`，什么都不动。

守卫 / 错误：
- 请求体仍带 `service_action`（旧调用方）→ 400 `common.bad_param`，明确告诉调用方
  接口已经不需要这个选择；
- 控制版本号缺失/非整数 → 400 `common.bad_param`；与控制面不一致 → 409
  `node.control_conflict`；
- 清理不伪造执行器事件、不删任何历史行。
"""

from __future__ import annotations

import base64
import json
import uuid
import zlib
from typing import Any

import psycopg
import pytest

import support

from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
    + list(node_identity_handlers.ROUTES)
)

ROOTS_LINUX = ["/opt/dfc", "/srv/dfc"]
REGISTERED_DIR = "/opt/dfc/never-installed"


# --------------------------------------------------------------------------- #
# 夹具 / 运行器
# --------------------------------------------------------------------------- #
@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """装上平台密钥环与允许根：删除路径不要求明文，但节点行要满足 0060 约束 B。"""
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", "{}")
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{}")


def _mount_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: pytest.MonkeyPatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据 / 直读库
# --------------------------------------------------------------------------- #
def _seeded_ip(node_id: str) -> str:
    n = zlib.crc32(node_id.encode("utf-8")) % 250 + 2
    return f"10.67.{(zlib.crc32(node_id.encode('utf-8')) // 250) % 250}.{n}"


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            columns = [d.name for d in cur.description or ()]
            row = await cur.fetchone()
            return dict(zip(columns, row)) if row is not None else None


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            columns = [d.name for d in cur.description or ()]
            return [dict(zip(columns, row)) for row in await cur.fetchall()]


async def _seed_node(
    dsn: str,
    node_id: str,
    *,
    status: str = "pending",
    heartbeat: bool = False,
    os_name: str | None = None,
    arch: str | None = None,
    control_revision: int = 2,
) -> None:
    """直插「已登记、从未安装」的节点行（复刻生产里 node_d431864a7ff6 的形态）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " registered_at, heartbeat_at, os, arch, quota_source, quota_revision,"
        " control_revision, install_dir, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, '2.0.0', now(),"
        " CASE WHEN %s THEN now() ELSE NULL END, %s, %s, 'cpu_default', 0,"
        " %s, %s, 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点-{node_id}",
            _seeded_ip(node_id),
            status,
            heartbeat,
            os_name,
            arch,
            control_revision,
            REGISTERED_DIR,
        ),
    )


async def _seed_stuck_uninstall(dsn: str, node_id: str, operation_id: str) -> None:
    """复刻生产里那条永远等不到上报的 uninstall 意图（`awaiting_report`）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
        " created_at, expected_control_revision, components, host_identity, service_action,"
        " install_dir)"
        " VALUES (%s, %s, 'uninstall', 'awaiting_report',"
        " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), 1, now(), 2, %s, %s, 'uninstall', %s)",
        (
            operation_id,
            node_id,
            json.dumps(["worker"]),
            json.dumps({"os": "linux", "arch": "amd64"}),
            REGISTERED_DIR,
        ),
    )
    await _execute(
        dsn, "UPDATE dfc_node SET delete_operation_id = %s WHERE id = %s", (operation_id, node_id)
    )


async def _seed_succeeded_install(dsn: str, node_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
        " created_at, started_at, finished_at, expected_control_revision, components,"
        " host_identity, install_dir, artifact_version, artifact_sha256, install_policy_sha256)"
        " VALUES (%s, %s, 'install', 'succeeded',"
        " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), 1, now(), now(), now(), 1, %s, %s, %s,"
        " '2.0.0', %s, %s)",
        (
            str(uuid.uuid4()),
            node_id,
            json.dumps(["worker"]),
            json.dumps({"os": "linux", "arch": "amd64"}),
            REGISTERED_DIR,
            "a" * 64,
            "b" * 64,
        ),
    )


async def _delete(
    api: Any, token: str, dsn: str, node_id: str, *, body: dict | None = None
) -> Any:
    revision = (
        await _fetch_one(dsn, "SELECT control_revision FROM dfc_node WHERE id = %s", (node_id,))
    )["control_revision"]
    payload = {"expected_control_revision": revision} if body is None else body
    return await api.delete(
        f"/nodes/{node_id}",
        token=token,
        body=payload,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )


# --------------------------------------------------------------------------- #
# ① 从未安装、没有进行中操作：直接清理（200）
# --------------------------------------------------------------------------- #
def test_delete_cleans_never_installed_node(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "cleanup-ok"
        await _seed_node(dsn, node_id)

        resp = await _delete(api, token, dsn, node_id)
        assert resp.status == 200, resp.raw
        assert resp.data["state"] == "deleted", resp.raw
        assert resp.data["cancelled_operations"] == [], resp.raw
        assert resp.data["deleted_at"], resp.raw
        assert "operation_id" not in resp.data, "清理不是卸载，回执里不该有维护操作"

        node = await _fetch_one(
            dsn,
            "SELECT status, deleted_at, deleted_by, last_error, scheduling_disabled"
            " FROM dfc_node WHERE id = %s",
            (node_id,),
        )
        assert node is not None
        assert node["status"] == "lost"
        assert node["deleted_at"] is not None
        assert node["deleted_by"] is not None
        assert node["scheduling_disabled"] is True
        assert "已自动清理（从未安装成功、从未上报）" in (node["last_error"] or "")

        # 墓碑必须挂一条删除意图（DDL 约束），但它只能是终态 failed、零事件：
        # 从未派发到目标机，不代表远端卸载过任何东西。
        ops = await _fetch_all(
            dsn,
            "SELECT id, kind, state, safe_error_code, last_received_at"
            " FROM dfc_node_operation WHERE node_id = %s",
            (node_id,),
        )
        assert len(ops) == 1, ops
        assert ops[0]["kind"] == "uninstall" and ops[0]["state"] == "failed", ops
        assert ops[0]["safe_error_code"] == "node.abandoned", ops
        assert ops[0]["last_received_at"] is None, ops
        link = await _fetch_one(
            dsn, "SELECT delete_operation_id FROM dfc_node WHERE id = %s", (node_id,)
        )
        assert link["delete_operation_id"] == ops[0]["id"], link
        events = await _fetch_one(
            dsn,
            "SELECT count(*) AS n FROM dfc_node_operation_event WHERE operation_id = %s",
            (ops[0]["id"],),
        )
        assert events["n"] == 0, "清理不得伪造执行器事件"

        audit = await _fetch_one(
            dsn,
            "SELECT action, result, target_kind FROM dfc_audit"
            " WHERE target_id = %s AND action = '自动清理未安装节点'",
            (node_id,),
        )
        assert audit is not None, "自动清理必须留审计"
        assert audit["target_kind"] == "node"
        assert audit["result"] == "ok"

        listed = await api.get("/nodes", token=token)
        assert listed.status == 200, listed.raw
        assert node_id not in [row["id"] for row in listed.data["items"]]
        tomb = await api.get(f"/nodes/{node_id}?include_deleted=true", token=token)
        assert tomb.status == 200 and tomb.data["id"] == node_id, tomb.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# ② 已上报 / 已安装成功：登记卸载意图（202），不是「放弃」
# --------------------------------------------------------------------------- #
def test_delete_reported_node_registers_uninstall(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "del-reported"
        await _seed_node(dsn, node_id, heartbeat=True, os_name="linux", arch="amd64")

        resp = await _delete(api, token, dsn, node_id)
        assert resp.status == 202, resp.raw
        assert resp.data["state"] in ("awaiting_report", "running", "unknown"), resp.raw
        assert "service_action" not in resp.data, resp.raw
        op = await _fetch_one(
            dsn, "SELECT kind, state FROM dfc_node_operation WHERE id = %s", (resp.data["operation_id"],)
        )
        assert op is not None and op["kind"] == "uninstall" and op["state"] == "awaiting_report"

        node = await _fetch_one(
            dsn, "SELECT deleted_at, last_error FROM dfc_node WHERE id = %s", (node_id,)
        )
        assert node["deleted_at"] is None, "上报过的节点只能走卸载，不能直接清理"

    _run(api_db, monkeypatch, scenario)


def test_delete_after_successful_install_registers_uninstall(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "del-installed"
        await _seed_node(dsn, node_id)
        await _seed_succeeded_install(dsn, node_id)

        resp = await _delete(api, token, dsn, node_id)
        assert resp.status == 202, resp.raw
        node = await _fetch_one(dsn, "SELECT deleted_at FROM dfc_node WHERE id = %s", (node_id,))
        assert node["deleted_at"] is None, "已安装成功的节点只能走卸载，不能被清理"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# ③ 已有未结下线意图：409，什么都不动
# --------------------------------------------------------------------------- #
def test_delete_blocked_by_pending_intent(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "del-pending"
        op_id = str(uuid.uuid4())
        await _seed_node(dsn, node_id)
        await _seed_stuck_uninstall(dsn, node_id, op_id)

        resp = await _delete(api, token, dsn, node_id)
        assert resp.status == 409, resp.raw
        assert resp.err == "node.operation_conflict", resp.raw

        node = await _fetch_one(
            dsn, "SELECT deleted_at, last_error FROM dfc_node WHERE id = %s", (node_id,)
        )
        assert node["deleted_at"] is None
        assert node["last_error"] is None
        op = await _fetch_one(dsn, "SELECT state FROM dfc_node_operation WHERE id = %s", (op_id,))
        assert op["state"] == "awaiting_report", "被挡住时不得改动未结意图"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# ④ 旧调用方仍带 service_action：参数错误，明确让调用方去掉
# --------------------------------------------------------------------------- #
def test_delete_rejects_service_action_field(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "del-legacy"
        await _seed_node(dsn, node_id)
        revision = (
            await _fetch_one(dsn, "SELECT control_revision FROM dfc_node WHERE id = %s", (node_id,))
        )["control_revision"]

        resp = await _delete(
            api,
            token,
            dsn,
            node_id,
            body={"expected_control_revision": revision, "service_action": "abandon"},
        )
        assert resp.status == 400 and resp.err == "common.bad_param", resp.raw
        assert "处理方式" in (resp.message or ""), resp.message
        node = await _fetch_one(
            dsn, "SELECT deleted_at, control_revision FROM dfc_node WHERE id = %s", (node_id,)
        )
        assert node["deleted_at"] is None and node["control_revision"] == revision

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# ⑤ 控制版本号陈旧：409，什么都不动
# --------------------------------------------------------------------------- #
def test_delete_stale_control_revision(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "del-stale"
        await _seed_node(dsn, node_id)
        revision = (
            await _fetch_one(dsn, "SELECT control_revision FROM dfc_node WHERE id = %s", (node_id,))
        )["control_revision"]

        resp = await _delete(
            api, token, dsn, node_id, body={"expected_control_revision": revision + 5}
        )
        assert resp.status == 409 and resp.err == "node.control_conflict", resp.raw
        node = await _fetch_one(dsn, "SELECT deleted_at FROM dfc_node WHERE id = %s", (node_id,))
        assert node["deleted_at"] is None

    _run(api_db, monkeypatch, scenario)
