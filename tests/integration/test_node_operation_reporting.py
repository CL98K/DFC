"""节点身份上报维护进度（契约 §9.13.1）的端到端用例。

为什么要这个文件：维护进度有**两条记账通道**，此前只有 super 人工补录那一条有用例
（`test_node_operations_api.py::test_record_event_and_idempotency`）。节点本机上报这条
（`dfc/web/handlers/ext/node_operations.py:122 NodeOperationEventsHandler` +
`dfc/services/node/executor.py:2478 record_local_event`）零行为用例，于是「谁记的账」这个
最要紧的不变量（`dfc_node_operation_event` 的
`CHECK ((reported_by IS NOT NULL) <> (recorded_by IS NOT NULL))`）没有任何测试守着：

- 节点 Bearer 上报 → `reported_by` = 节点身份的 principal、`recorded_by` 恒 NULL；
- super 人工补录 → 反过来，`recorded_by` = 用户 id、`reported_by` NULL。

两条通道共用同一个 handler 与同一张表，只有 `prepare()` 里「有没有用户会话」这一处分岔
（`node_operations.py:144`：先 `sessions.resolve`，没有用户会话且方法不是 POST 才 401）。
本文件把这个分岔、以及节点通道专属的拒绝面（角色门、OS kind 门、安装归属门、
`instance_id`/`boot_id` 必填、16 KiB 上限）逐条钉住。

边界说明（不夸大覆盖）：本文件是**服务端通道**的行为断言，不涉及「真机把事件发出来」——
发送端在 `dfc/cli/reporter.py`，不在本文件范围内。
"""

from __future__ import annotations

import json
import secrets
import uuid
from typing import Any

import pytest

import support

from dfc.common import jsonx, timeutil
from dfc.services.node import identity as identity_service
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

# 复用 operations 用例已有的种子/查询 helper（跨文件 import 有先例：
# `test_resource_update_tick_e2e.py:22 import test_l4_prepared_pipeline as l4`）。
# 只取纯 helper，不取它的 DOMAIN_ROUTES：本文件还要挂身份签发的路由。
import test_node_operations_api as base

#: 本文件需要的路由：节点 + 维护操作 + 身份签发（节点 Bearer 靠 `POST /nodes/{id}/identities`
#: 一次性签发）。新 pattern 在前、幂等合并，理由同 `base`：并行开发期间
#: `dfc/web/routes.py` 可能还没有这些 pattern。
DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
    + list(node_identity_handlers.ROUTES)
)

#: 节点通道的合法进度事件：install 的固定步骤 `install_components`，组件 `worker`，
#: 动作 `install`（`dfc/services/node/executor.py:119 STEP_COMPONENTS` / `STEP_ACTIONS`）。
VALID_STEP = {"step_id": "install_components", "component": "worker", "action": "install"}

#: 事件回执的键集（`record_local_event` 只回这 6 个，不夹带内部列）。
RECEIPT_KEYS = {"operation_id", "event_id", "event_seq", "received_at", "state", "revision"}


def _mount_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged += list(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: pytest.MonkeyPatch, scenario: Any) -> None:
    _mount_routes(monkeypatch)
    base._install_policy(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _boot_id() -> str:
    """一次启动的标识：节点通道必填，格式不限（≤64 字符）。"""
    return str(uuid.uuid4())


async def _issue_token(api: Any, admin: str, node_id: str) -> tuple[str, str]:
    """签发节点身份，返回 `(token_once, principal)`。

    复用 `test_node_reporter_api.py:105 _issue_token` 的调用顺序（GET 读 CAS 基线 →
    POST 签发 201 → `token_once`），额外回查 principal，供「谁记的账」断言使用。
    """
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    revision = listed.data["identity_set_revision"]
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler"],
            "expected_identity_set_revision": revision,
        },
        headers={"Idempotency-Key": base._key()},
    )
    assert created.status == 201, created.raw
    token = created.data["token_once"]
    assert isinstance(token, str) and token
    principal = created.data["principal_id"]
    assert isinstance(principal, str) and principal
    return token, principal


async def _node_event_body(*, instance_id: str, boot_id: str | None = None, **extra: Any) -> dict:
    """节点通道的事件体：`event_id`/`status`/`occurred_at` + 合法步骤 + 安装实例/启动标识。"""
    body: dict[str, Any] = {
        "event_id": base._event_id(),
        "status": "running",
        "occurred_at": timeutil.fmt(timeutil.utcnow()),
        "instance_id": instance_id,
        "boot_id": boot_id or _boot_id(),
    }
    body.update(VALID_STEP)
    body.update(extra)
    return body


async def _post_as_node(api: Any, token: str, node_id: str, operation_id: str, body: Any) -> Any:
    """节点 Bearer 上报。注意 `token=None`：`support.Api.request` 只在 `token` 非空时写
    `Authorization`，节点令牌必须自己塞进 headers，否则会被用户会话分支吸走。"""
    return await api.post(
        f"/nodes/{node_id}/operations/{operation_id}/events",
        headers={"Authorization": f"Bearer {token}"},
        body=body,
    )


def test_node_bearer_reports_own_operation_and_marks_reported_by(api_db, monkeypatch):
    """节点 Bearer 上报自己节点的未结 install → 202，`reported_by` 是它的 principal。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-1"
        await base._seed_node(dsn, node_id)
        await base._seed_installation(dsn, node_id)
        token, principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]
        assert registered.data["state"] == "awaiting_report", registered.data
        assert int(registered.data["revision"]) == 1, registered.data

        installation = await base._fetch_one(
            dsn, "SELECT instance_id FROM dfc_node_installation WHERE node_id = %s", (node_id,)
        )
        assert installation is not None, "种子安装行没写成"
        instance_id = installation["instance_id"]

        body = await _node_event_body(instance_id=instance_id)
        resp = await _post_as_node(api, token, node_id, operation_id, body)
        assert resp.status == 202, resp.raw
        assert set(resp.data) == RECEIPT_KEYS, resp.data
        assert resp.data["operation_id"] == operation_id
        assert resp.data["event_id"] == body["event_id"]
        # 首个事件：seq 从 1 起，操作从 awaiting_report 推进到 running
        assert resp.data["event_seq"] == 1, resp.data
        assert resp.data["state"] == "running", resp.data
        assert int(resp.data["revision"]) == 2, resp.data

        event = await base._fetch_one(
            dsn,
            "SELECT reported_by, recorded_by, step_name, result, event_seq"
            " FROM dfc_node_operation_event WHERE operation_id = %s AND id = %s",
            (operation_id, body["event_id"]),
        )
        assert event is not None, "事件行没落库"
        # 核心不变量：节点上报的账记在 reported_by（节点主体），人工补录列必须为空
        assert event["reported_by"] == principal, event
        assert event["recorded_by"] is None, event
        assert event["step_name"] == "install_components", event
        assert event["result"] == "running", event
        assert int(event["event_seq"]) == 1, event

        op = await base._fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (operation_id,)
        )
        assert op["state"] == "running", op
        assert op["last_received_at"] is not None, op

    _run(api_db, monkeypatch, scenario)


def test_node_bearer_replays_same_event_without_second_row(api_db, monkeypatch):
    """同 event_id 同内容重放 → 202 且回原 `event_seq`，事件行仍只有一条。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-replay"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        installation = await base._fetch_one(
            dsn, "SELECT instance_id FROM dfc_node_installation WHERE node_id = %s", (node_id,)
        )
        assert installation is not None, "种子安装行没写成"
        body = await _node_event_body(instance_id=installation["instance_id"])
        first = await _post_as_node(api, token, node_id, operation_id, body)
        assert first.status == 202, first.raw
        again = await _post_as_node(api, token, node_id, operation_id, body)
        assert again.status == 202, again.raw
        assert again.data["event_seq"] == first.data["event_seq"], again.data
        assert again.data["received_at"] == first.data["received_at"], again.data

        rows = await base._fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s",
            (operation_id,),
        )
        assert len(rows) == 1, rows

    _run(api_db, monkeypatch, scenario)


def test_node_bearer_cannot_report_another_nodes_operation(api_db, monkeypatch):
    """用 A 节点的令牌上报 B 节点的操作 → 401（防枚举：所有身份失败同码同文案）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        await base._seed_node(dsn, "node-report-a")
        await base._seed_node(dsn, "node-report-b")
        token, _principal = await _issue_token(api, admin, "node-report-a")

        registered = await base._register(api, admin, "node-report-b", kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        resp = await _post_as_node(
            api, token, "node-report-b", operation_id,
            await _node_event_body(instance_id=str(uuid.uuid4())),
        )
        assert resp.status == 401, resp.raw
        assert resp.err == "auth.required", resp.err
        # 令牌确实有效，只是不属于这个节点：报错文案不能泄露「这个操作存在」
        assert "节点身份不属于节点 node-report-b" in resp.message, resp.message

        rows = await base._fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s",
            (operation_id,),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


def test_node_bearer_cannot_report_closed_operation(api_db, monkeypatch):
    """已结操作（succeeded）不再接受新的进度事件 → 409 `node.operation_conflict`。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-closed"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)
        operation_id = base._op_id()
        await base._seed_operation(dsn, node_id, operation_id, kind="install", state="succeeded")

        resp = await _post_as_node(
            api, token, node_id, operation_id,
            await _node_event_body(instance_id=str(uuid.uuid4())),
        )
        assert resp.status == 409, resp.raw
        assert resp.err == "node.operation_conflict", resp.err
        assert "已结为 succeeded" in resp.message, resp.message

    _run(api_db, monkeypatch, scenario)


def test_super_channel_still_records_recorded_by(api_db, monkeypatch):
    """super 人工补录仍可用，且记的是 `recorded_by`（用户），`reported_by` 为空。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-super"
        await base._seed_node(dsn, node_id)
        await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        # 用户会话走的是 `operation_service.record_event`（super 补录口径）：不校验固定
        # 步骤表，因此这里可以用一个非固定步骤名——正是这条通道与节点通道的区别所在。
        body = base._event_body(step_id="worker-install", status="running")
        resp = await api.post(
            f"/nodes/{node_id}/operations/{operation_id}/events",
            token=admin,
            body=body,
            headers={"Idempotency-Key": base._key()},
        )
        assert resp.status == 202, resp.raw

        event = await base._fetch_one(
            dsn,
            "SELECT reported_by, recorded_by FROM dfc_node_operation_event"
            " WHERE operation_id = %s AND id = %s",
            (operation_id, body["event_id"]),
        )
        assert event is not None, "事件行没落库"
        assert event["reported_by"] is None, event
        assert event["recorded_by"] is not None, event
        super_id = await base._super_user_id(dsn)
        assert event["recorded_by"] == super_id, event

    _run(api_db, monkeypatch, scenario)


def test_identity_without_worker_or_sampler_role_is_forbidden(api_db, monkeypatch):
    """身份存在但角色交集为空 → 403 `auth.forbidden`（身份有效 ≠ 有权上报进度）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-norole"
        await base._seed_node(dsn, node_id)

        # 直接种一条「只有 node 角色」的身份：签发接口的 allowlist 造不出这种身份，
        # 而历史/协调器通道留下的身份就可能长这样，角色门必须在 handler 侧兜住。
        token = secrets.token_urlsafe(32)
        await base._execute(
            dsn,
            "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
            " state, created_by, created_at, issuance_method, issuance_path,"
            " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
            " VALUES (%s, %s, %s, %s::jsonb, 'active', %s, now(), 'POST', %s, %s, %s, %s::jsonb)",
            (
                "idn_norole_" + uuid.uuid4().hex,
                node_id,
                jsonx.sha256_hex(token),
                json.dumps(["node"]),
                await base._super_user_id(dsn),
                f"/nodes/{node_id}/identities",
                str(uuid.uuid4()),
                uuid.uuid4().hex + uuid.uuid4().hex,
                json.dumps({"node_id": node_id}),
            ),
        )

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        resp = await _post_as_node(
            api, token, node_id, operation_id,
            await _node_event_body(instance_id=str(uuid.uuid4())),
        )
        assert resp.status == 403, resp.raw
        assert resp.err == "auth.forbidden", resp.err
        assert "不含 worker / sampler 角色" in resp.message, resp.message

    _run(api_db, monkeypatch, scenario)


def test_node_bearer_cannot_report_control_operation(api_db, monkeypatch):
    """drain 是控制意图（不是 OS 维护动作）→ 节点上报 409，且不写事件。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-drain"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        drained = await base._drain(api, admin, node_id, expected=1)
        assert drained.status == 202, drained.raw
        operation_id = drained.data["operation_id"]
        assert drained.data["kind"] == "drain", drained.data

        resp = await _post_as_node(
            api, token, node_id, operation_id,
            await _node_event_body(instance_id=str(uuid.uuid4())),
        )
        assert resp.status == 409, resp.raw
        assert resp.err == "node.operation_conflict", resp.err
        assert "不是 OS 维护动作" in resp.message, resp.message

        rows = await base._fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s",
            (operation_id,),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


def test_instance_mismatch_is_rejected(api_db, monkeypatch):
    """上报的安装实例与登记归属不一致 → 409（绝不接受换个实例接着报）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-instance"
        await base._seed_node(dsn, node_id)
        await base._seed_installation(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        resp = await _post_as_node(
            api, token, node_id, operation_id,
            await _node_event_body(instance_id=str(uuid.uuid4())),
        )
        assert resp.status == 409, resp.raw
        assert resp.err == "node.operation_conflict", resp.err
        assert "安装归属与本次上报的安装实例不一致" in resp.message, resp.message

    _run(api_db, monkeypatch, scenario)


@pytest.mark.parametrize("missing", ["instance_id", "boot_id"])
def test_missing_instance_or_boot_id_is_rejected(api_db, monkeypatch, missing):
    """缺安装实例或启动标识 → 400（无法证明「这条进度来自那次安装、那次启动」）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = f"node-report-missing-{missing}"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        body = await _node_event_body(instance_id=str(uuid.uuid4()))
        body.pop(missing)
        resp = await _post_as_node(api, token, node_id, operation_id, body)
        assert resp.status == 400, resp.raw
        assert resp.err == "node.operation_invalid", resp.err
        assert "必须带上安装实例与本次启动标识" in resp.message, resp.message

        rows = await base._fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s",
            (operation_id,),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


def test_node_bearer_cannot_read_events(api_db, monkeypatch):
    """节点身份只能上报（POST）；GET 事件列表属于用户会话 → 401（不建只读节点通道）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-get"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        resp = await api.get(
            f"/nodes/{node_id}/operations/{operation_id}/events",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status == 401, resp.raw
        assert resp.err == "auth.required", resp.err
        assert "未登录或会话已过期" in resp.message, resp.message

    _run(api_db, monkeypatch, scenario)


def test_oversized_event_body_is_rejected(api_db, monkeypatch):
    """事件单请求超过 16 KiB → 400（只收状态与脱敏原因，不收命令输出）。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        node_id = "node-report-big"
        await base._seed_node(dsn, node_id)
        token, _principal = await _issue_token(api, admin, node_id)

        registered = await base._register(api, admin, node_id, kind="install")
        assert registered.status == 201, registered.raw
        operation_id = registered.data["operation_id"]

        # 16 KiB 上限按**原始字节**判，所以超过它的未见字段也拦得住（不会先被字段白名单放过去）
        body: dict[str, Any] = {
            "event_id": base._event_id(),
            "status": "running",
            "occurred_at": timeutil.fmt(timeutil.utcnow()),
            "instance_id": str(uuid.uuid4()),
            "boot_id": _boot_id(),
            "blob": "x" * (16 * 1024 + 64),
        }
        resp = await _post_as_node(api, token, node_id, operation_id, body)
        assert resp.status == 400, resp.raw
        assert resp.err == "node.operation_invalid", resp.err
        assert "进度事件单请求不能超过 16384 字节" in resp.message, resp.message

    _run(api_db, monkeypatch, scenario)