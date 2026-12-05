"""固定组件拉起（`recover`）的受理语义（契约 §9.13.1 / §9.13.2，真实 PG + 真实 HTTP）。

覆盖本轮服务端**受理**边界（执行器与 servicectl 的固定入口不在这里）：

1. 受理：202、只登记不派发、`state=awaiting_report`、components 落库、审计；
2. `components` 闭集：只允许 report/worker/nats —— 别名（`dfc_report`/`dfc_worker`）、
   空集、未知组件都是 400 `common.bad_param`；
3. 无安装：节点没有**安装登记行**时 409 `node.control_conflict`（不能用 recover 代替
   install）；
4. 互斥：同节点已有未结操作时 409 `node.operation_conflict`；
5. 事件链：report/worker/nats 三个固定步骤的进度事件能推进步骤与整体状态；
6. 控制状态不动：`scheduling_disabled` / `active_drain_operation_id` / 控制修订在
   recover 受理后原地不动（不清 drain、不启用调度）；
7. `upgrade` 仍是未知 kind → 400（迁移 0054 的闭集未回退）。
"""

from __future__ import annotations

import json
import os
import uuid
import zlib
from typing import Any

import pytest
import support

from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
)

ROOTS_LINUX = ["/opt/dfc", "/srv/dfc", "/usr/local/dfc", "/data/dfc"]
ROOTS_WINDOWS = ["C:\\DFC", "C:\\Program Files\\DFC"]
REGISTERED_DIR = "/opt/dfc/nats"
PROTECTED_PATHS = ["/var/lib/dfc", "/var/backups/dfc", "/etc/dfc"]

SUMMARY_KEYS = {
    "operation_id",
    "node_id",
    "kind",
    "state",
    "revision",
    "created_at",
    "events_url",
}

#: 三个固定组件（契约 §9.13.2：recover 的 components 只能是这三个）
NODE_COMPONENTS = ("report", "worker", "nats")


# --------------------------------------------------------------------------- #
# 部署键 / 路由 / 运行器
# --------------------------------------------------------------------------- #
def _install_policy(monkeypatch) -> None:
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(ROOTS_WINDOWS))
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{}")


def _bind_policy(node_id: str) -> None:
    raw = os.environ.get("DFC_NODE_PROTECTED_PATHS") or "{}"
    data = json.loads(raw)
    data[node_id] = list(PROTECTED_PATHS)
    os.environ["DFC_NODE_PROTECTED_PATHS"] = json.dumps(data)


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _install_policy(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据 / 读回
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-recover-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-recover-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-recover-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.19.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(dsn: str, node_id: str, *, status: str = "online") -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, %s, NULL, NULL, %s, 'linux', 'amd64', %s,"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点 {node_id}", _seeded_ip(node_id), status, "1.0.0", timeutil.now(), REGISTERED_DIR),
    )
    _bind_policy(node_id)


async def _seed_installation(dsn: str, node_id: str, *, install_dir: str = REGISTERED_DIR) -> None:
    """写一条**安装登记行**：recover 的可核实归属（`record_installation` 的落盘形态）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node_installation"
        " (node_id, install_dir, instance_id, artifact_version, protected_paths,"
        " created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, '[]'::jsonb, now(), now())",
        (node_id, install_dir, str(uuid.uuid4()), "2.12.14"),
    )


async def _super_user_id(dsn: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1")
    assert row is not None, "引导超管未创建"
    return str(row["id"])


async def _seed_open_operation(dsn: str, node_id: str, *, kind: str = "install") -> str:
    """直插一条**未结**安装/卸载操作，制造单节点互斥（API 只允许一条未结）。"""
    operation_id = str(uuid.uuid4())
    is_install = kind == "install"
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation"
        " (id, node_id, kind, state, created_by, revision, created_at,"
        " expected_control_revision, host_identity,"
        " install_dir, artifact_version, artifact_sha256, install_policy_sha256)"
        " VALUES (%s, %s, %s, 'awaiting_report', %s, 1, now(), 1, '{}'::jsonb,"
        " %s, %s, %s, %s)",
        (
            operation_id,
            node_id,
            kind,
            await _super_user_id(dsn),
            REGISTERED_DIR if is_install else None,
            "2.12.14" if is_install else None,
            "a" * 64 if is_install else None,
            "b" * 64 if is_install else None,
        ),
    )
    return operation_id


def _key() -> str:
    return str(uuid.uuid4())


def _op_id() -> str:
    return str(uuid.uuid4())


async def _register(
    api,
    token: str,
    node_id: str,
    *,
    operation_id: str | None = None,
    kind: str = "recover",
    components: Any = None,
    expected_control_revision: Any = 1,
    key: str | None = None,
) -> Any:
    body: dict[str, Any] = {
        "operation_id": operation_id or _op_id(),
        "kind": kind,
        "components": list(NODE_COMPONENTS) if components is None else components,
        "expected_control_revision": expected_control_revision,
    }
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


async def _post_event(api, token: str, node_id: str, operation_id: str, body: dict[str, Any]) -> Any:
    return await api.post(
        f"/nodes/{node_id}/operations/{operation_id}/events",
        token=token,
        body=body,
        headers={"Idempotency-Key": _key()},
    )


def _event_body(
    *, status: str, step_id: str | None = None, component: str | None = None,
    action: str | None = None, **extra: Any
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "status": status,
        "occurred_at": timeutil.fmt(timeutil.utcnow()),
    }
    if step_id is not None:
        body["step_id"] = step_id
    if component is not None:
        body["component"] = component
    if action is not None:
        body["action"] = action
    body.update(extra)
    return body


async def _node_row(dsn: str, node_id: str) -> dict[str, Any]:
    row = await _fetch_one(dsn, "SELECT * FROM dfc_node WHERE id = %s", (node_id,))
    assert row is not None, f"节点 {node_id} 不存在"
    return row


# --------------------------------------------------------------------------- #
# 1. 受理
# --------------------------------------------------------------------------- #
def test_recover_accepted_202_records_only(api_db, monkeypatch):
    """202 只登记：不派发、不动节点心跳/调度状态、写审计。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-1")
        await _seed_installation(dsn, "node-rec-1")
        before = await _node_row(dsn, "node-rec-1")

        resp = await _register(api, token, "node-rec-1")
        assert resp.status == 202, resp.raw
        data = resp.data
        assert set(data) == SUMMARY_KEYS, data
        assert data["node_id"] == "node-rec-1"
        assert data["kind"] == "recover"
        # 契约 §9.13.2：受理只表示「已持久受理」，「不表示组件就绪」
        assert data["state"] == "awaiting_report"
        assert data["revision"] == 1
        assert data["events_url"] == (
            f"/api/v1/nodes/node-rec-1/operations/{data['operation_id']}/events"
        )

        rows = await _fetch_all(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (data["operation_id"],)
        )
        assert len(rows) == 1
        row = rows[0]
        assert row["kind"] == "recover"
        assert row["state"] == "awaiting_report"
        # components 落库为规范化后的固定三元组（去重 + 排序）
        assert list(row["components"]) == sorted(NODE_COMPONENTS), row["components"]
        # 非 install 的 kind 不带安装目录/制品摘要（CHECK 要求留空）
        assert row["install_dir"] is None
        assert row["artifact_sha256"] is None
        assert row["finished_at"] is None

        events = await _fetch_all(
            dsn,
            "SELECT * FROM dfc_node_operation_event WHERE operation_id = %s",
            (data["operation_id"],),
        )
        assert events == [], "受理不产生进度事件"

        after = await _node_row(dsn, "node-rec-1")
        # 不清 drain、不启用调度、不动控制修订、不推进心跳
        assert after["scheduling_disabled"] == before["scheduling_disabled"] is False
        assert after["active_drain_operation_id"] == before["active_drain_operation_id"] is None
        assert int(after["control_revision"]) == int(before["control_revision"])
        assert after["heartbeat_at"] == before["heartbeat_at"] is None

        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("登记节点维护操作",)
        )
        assert len(audits) == 1, audits

    _run(api_db, monkeypatch, scenario)


def test_recover_keeps_existing_drain_state(api_db, monkeypatch):
    """已处于 drain 的节点：recover 受理后 drain 引用与调度禁用原样保留。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-drain")
        await _seed_installation(dsn, "node-rec-drain")
        drain_id = await _seed_open_operation(dsn, "node-rec-drain", kind="install")
        await _execute(
            dsn,
            "UPDATE dfc_node SET scheduling_disabled = true, active_drain_operation_id = %s"
            " WHERE id = %s",
            (drain_id, "node-rec-drain"),
        )
        # 先结清那条 install 意图，避免与 recover 撞单节点互斥
        await _execute(
            dsn,
            "UPDATE dfc_node_operation SET state = 'failed', finished_at = now() WHERE id = %s",
            (drain_id,),
        )

        resp = await _register(api, token, "node-rec-drain")
        assert resp.status == 202, resp.raw

        row = await _node_row(dsn, "node-rec-drain")
        assert row["scheduling_disabled"] is True
        assert row["active_drain_operation_id"] == drain_id

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. components 闭集
# --------------------------------------------------------------------------- #
def test_recover_rejects_component_alias(api_db, monkeypatch):
    """`dfc_report`/`dfc_worker` 是源名不是组件名：400，不落到 recover。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-alias")
        await _seed_installation(dsn, "node-rec-alias")

        for bad in (["dfc_report"], ["dfc_worker"], ["dfc-report"]):
            resp = await _register(api, token, "node-rec-alias", components=bad)
            assert resp.status == 400, resp.raw
            assert resp.err == "node.operation_invalid", resp.raw

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", ("node-rec-alias",)
        )
        assert rows == [], "被拒的请求不能留下操作行"

    _run(api_db, monkeypatch, scenario)


def test_recover_rejects_empty_or_unknown_components(api_db, monkeypatch):
    """空集 / 未知组件：400（recover 必须指明要拉起的组件）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-empty")
        await _seed_installation(dsn, "node-rec-empty")

        for bad in ([], ["scheduler"], ["report", "report", "dfc_report"]):
            resp = await _register(api, token, "node-rec-empty", components=bad)
            assert resp.status == 400, resp.raw
            assert resp.err == "node.operation_invalid", resp.raw

        # 缺 components 字段同样 400
        resp = await api.post(
            "/nodes/node-rec-empty/operations",
            token=token,
            body={
                "operation_id": _op_id(),
                "kind": "recover",
                "expected_control_revision": 1,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert resp.status == 400, resp.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 无安装 / 4. 互斥
# --------------------------------------------------------------------------- #
def test_recover_refuses_without_installation(api_db, monkeypatch):
    """没有安装登记行 → 409 `node.control_conflict`：recover 不代替 install。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-noinstall")

        resp = await _register(api, token, "node-rec-noinstall")
        assert resp.status == 409, resp.raw
        assert resp.err == "node.control_conflict", resp.raw

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", ("node-rec-noinstall",)
        )
        assert rows == []

    _run(api_db, monkeypatch, scenario)


def test_recover_conflicts_with_open_operation(api_db, monkeypatch):
    """同节点已有未结操作 → 409 `node.operation_conflict`（单节点互斥）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-busy")
        await _seed_installation(dsn, "node-rec-busy")
        open_id = await _seed_open_operation(dsn, "node-rec-busy", kind="uninstall")

        resp = await _register(api, token, "node-rec-busy")
        assert resp.status == 409, resp.raw
        assert resp.err == "node.operation_conflict", resp.raw
        assert open_id in resp.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 事件链
# --------------------------------------------------------------------------- #
def test_recover_events_advance_steps(api_db, monkeypatch):
    """report/worker/nats 的固定步骤事件能推进步骤与整体状态（离线可补报）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-events")
        await _seed_installation(dsn, "node-rec-events")
        created = await _register(api, token, "node-rec-events")
        assert created.status == 202, created.raw
        operation_id = created.data["operation_id"]

        for component in NODE_COMPONENTS:
            running = await _post_event(
                api, token, "node-rec-events", operation_id,
                _event_body(status="running", step_id=component, component=component, action="start"),
            )
            assert running.status == 202, running.raw
            done = await _post_event(
                api, token, "node-rec-events", operation_id,
                _event_body(status="succeeded", step_id=component, component=component, action="start"),
            )
            assert done.status == 202, done.raw

        final = await _post_event(
            api, token, "node-rec-events", operation_id, _event_body(status="succeeded")
        )
        assert final.status == 202, final.raw

        detail = await api.get(f"/nodes/node-rec-events/operations/{operation_id}", token=token)
        assert detail.status == 200, detail.raw
        assert detail.data["state"] == "succeeded", detail.data
        steps = {step["component"]: step for step in detail.data["steps"]}
        assert set(steps) == set(NODE_COMPONENTS), detail.data
        for component in NODE_COMPONENTS:
            assert steps[component]["status"] == "succeeded", steps[component]

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 闭集未回退
# --------------------------------------------------------------------------- #
def test_upgrade_is_still_unknown_kind(api_db, monkeypatch):
    """`upgrade` 不是 kind（迁移 0054 已取消）→ 400，不因 recover 扩容被放进来。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-rec-upgrade")
        await _seed_installation(dsn, "node-rec-upgrade")

        resp = await _register(api, token, "node-rec-upgrade", kind="upgrade")
        assert resp.status == 400, resp.raw
        assert resp.err == "node.operation_invalid", resp.raw

    _run(api_db, monkeypatch, scenario)
