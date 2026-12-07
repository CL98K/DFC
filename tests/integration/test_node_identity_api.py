"""节点身份（Bearer token）集成测试：签发 / 重放 / 撤销 / 上报 / 心跳 / readiness。

契约 `docs/design/接口契约.md:1615` 的形态：super 直接签发，**无 enrollment、exchange、
CSR、证链上传、rotate 或 pending activate 流程**（D-036/D-037 已删除那套流程）。

- `POST /api/v1/nodes/{id}/identities` 签发独立 Bearer token（CAS：
  `expected_identity_set_revision` 必填），秘密只在首次 201 出现
- `GET  /api/v1/nodes/{id}/identities` 身份清单 / 按 `idempotency_key` 回查原签发（不含秘密）
- `POST /api/v1/nodes/{id}/identities/{principal}/revoke` 撤销后立刻 401
- `POST /api/v1/nodes/{id}/identities/{principal}/isolation-confirm`（D-110）登记隔离确认：
  首次把 `evidence`/`confirmed_at` 原子固化为回执，重放逐字段回那份固化的（`replayed:true`）
- `POST /api/v1/internal/nodes/{id}/reports|tasks/{t}/heartbeat|tasks/{t}/events`
- `GET  /api/v1/readiness` 就绪视图（backup 读真实台账）
- 已删除（必须 404）：`/nodes/{id}/enrollments`、`/nodes/{id}/identity-rotations`、
  `/nodes/{id}/identity-rotations/{rid}/activate`

未验证项（详见交付报告）：撤销后的 WS 关闭与 NATS 独立主体凭据/ACL 撤销尚未实现，
本文件不覆盖；`/internal/**` 走普通 HTTP + `Authorization: Bearer`，不覆盖 TLS 通道本身。
"""

from __future__ import annotations

from rt_ports import PORTS

import hashlib
import re
import uuid
import zlib
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from psycopg.types.json import Jsonb

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime.worker import dispatch, reservation
from dfc.services.node import identity as identity_service
from dfc.store.pg import Database
from dfc.web.handlers.ext import node_identity as node_identity_handlers

#: 只挂本文件需要的路由（`test_node_api.py` 同款做法：新 pattern 在前，幂等合并）。
DOMAIN_ROUTES = list(node_identity_handlers.ROUTES)

IDENTITY_ITEM_KEYS = {
    "principal_id",
    "key_id",
    "node_id",
    "allowed_roles",
    "state",
    "revision",
    "created_at",
    "revoked_at",
    "replaced_by",
    "isolation_state",
    "bindings",
}

IDENTITY_RECEIPT_KEYS = {
    "principal_id",
    "key_id",
    "node_id",
    "allowed_roles",
    "state",
    "revision",
    "identity_set_revision",
    "receipt",
    "token_once",
}

IDENTITY_RECEIPT_BODY_KEYS = {
    "receipt_id",
    "issuance_method",
    "issuance_path",
    "issuance_idempotency_key",
    "issued_at",
    "replaced_principal_id",
}

READINESS_TOP_KEYS = {"sampled_at", "roles", "checks", "dependencies", "ready", "blocked_reasons"}
READINESS_CHECK_NAMES = ["postgresql", "schema", "bus_backend", "keyring"]


# --------------------------------------------------------------------------- #
# harness
# --------------------------------------------------------------------------- #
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
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _execute(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-identity-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn, sql, params=()) -> list[dict]:
    db = Database(dsn, name="dfc-test-identity-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_value(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-identity-value", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_value(sql, params)
    finally:
        await db.close()


#: 本进程已分配过的测试地址桶（1..250），避免不同 node_id 撞进同一个 `uq_node_ip`。
_USED_IP_BUCKETS: set[int] = set()


def _seeded_ip(node_id: str) -> str:
    """按 node_id 稳定派生一个本进程内不重复的测试地址。

    `dfc_node.ip` 上有唯一约束 `uq_node_ip`；内置 `hash()` 带进程级随机盐，
    不同 id 可能落进同一桶（曾导致 `duplicate key value violates unique
    constraint "uq_node_ip"`）。这里用 `zlib.crc32` 取稳定起点，再线性探测
    避开本进程已用过的桶。
    """
    start = zlib.crc32(node_id.encode("utf-8")) % 250
    for offset in range(250):
        bucket = (start + offset) % 250 + 1
        if bucket not in _USED_IP_BUCKETS:
            _USED_IP_BUCKETS.add(bucket)
            return f"10.11.12.{bucket}"
    raise RuntimeError("测试用节点地址池（10.11.12.1-250）已用尽")


async def _seed_node(dsn, node_id, *, status="pending", name=None, ip=None) -> None:
    # `dfc_node.ip` 上有唯一约束 `uq_node_ip`：默认按 node_id 派生一个稳定且互不冲突的地址。
    address = ip or _seeded_ip(node_id)
    await _execute(
        dsn,
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version, registered_at, "
        "install_dir, os_username_cipher, os_password_cipher) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, name or f"节点 {node_id}", address, status, 1, 0, "1.0.0", timeutil.now()),
    )


async def _seed_execution(dsn, execution_id, *, owner="admin") -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id, "
        "started_at, created_by, flow_owner, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_a",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            owner,
            owner,
            support.TEST_WORKSPACE_ID,
        ),
    )


async def _seed_step(dsn, execution_id, step_id, *, status="running", epoch=0, rev=0) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, worker, epoch, rev) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (execution_id, step_id, f"步骤 {step_id}", status, "node-01", epoch, rev),
    )


async def _issue_identity(
    api,
    admin_token: str,
    node_id: str,
    *,
    roles: tuple[str, ...] = ("worker",),
    expected_set_revision: int = 1,
) -> dict:
    """签发该节点的独立 Bearer token（`POST /nodes/{id}/identities`，CAS 必带 revision）。"""
    key = _key()
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin_token,
        body={
            "allowed_roles": list(roles),
            "expected_identity_set_revision": expected_set_revision,
        },
        headers={"Idempotency-Key": key},
    )
    assert created.status == 201, created.json
    token_once = created.data["token_once"]
    assert isinstance(token_once, str) and token_once
    return {
        "token": token_once,
        "key_id": created.data["key_id"],
        "principal_id": created.data["principal_id"],
        "receipt": created.data,
        # 回执（`GET ?idempotency_key=`）按签发人收敛，测试需要这个原键值。
        "idempotency_key": key,
    }


def _node_headers(credentials: dict) -> dict:
    """机器端点凭据：契约要求的 `Authorization: Bearer <token>`。

    `X-Node-Key-Id` 只是排障用的可选断言（填了就必须等于该身份的当前代次）。
    """
    return {
        "Authorization": f"Bearer {credentials['token']}",
        "X-Node-Key-Id": credentials["key_id"],
    }


def _report_body(boot_id="boot-1", seq=1, *, key_id="", nonce="n-1", collected_at=None, **extra) -> dict:
    body = {
        "report_schema_version": 1,
        "boot_id": boot_id,
        "report_seq": seq,
        "key_id": key_id,
        "nonce": nonce,
        "collected_at": collected_at or timeutil.fmt(),
        "monotonic_elapsed_ms": 1234,
        "components": {"worker_version": "2.0.0"},
        "capacity": {"cpu_cores": 8, "mem_total_mb": 16384},
    }
    body.update(extra)
    return body


# --------------------------------------------------------------------------- #
# 身份列举 / 撤销
# --------------------------------------------------------------------------- #
def test_identity_list_shape_and_super_only(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")

        listed = await api.get("/nodes/n1/identities", token=admin)
        assert listed.status == 200, listed.json
        assert listed.data["total"] == 1
        assert listed.data["page"] == 1
        item = listed.data["items"][0]
        assert set(item) == IDENTITY_ITEM_KEYS
        assert item["principal_id"] == credentials["principal_id"]
        assert item["key_id"] == credentials["key_id"]
        assert item["state"] == "active"
        assert item["revoked_at"] is None
        assert item["replaced_by"] is None
        assert item["allowed_roles"] == ["worker"]
        # 不返回任何凭据材料。
        assert "private_key" not in listed.json["data"] and "token_once" not in str(listed.json.get("data"))

        await api.create_user(admin, "node_norm", role="normal", password="Normal#2026aa")
        normal = await api.login_token("node_norm", "Normal#2026aa")
        denied = await api.get("/nodes/n1/identities", token=normal)
        assert denied.status == 403 and denied.err == "auth.forbidden"

        # 新权限模型：`identity` 是 super-only 模块（架构 :2569 auditor 仅审计模块；
        # :4708 账户/角色/授权写入是平台固定 SUPER-only；`perm.set_role_permissions`
        # 对任何非 super 角色强制 identity=false），所以 auditor 与 normal 一样在模块门 403，
        # 不再是旧契约 `:1764` 的「identity.read 出厂含 auditor」。
        await api.create_user(admin, "node_aud", role="auditor", password="Audit#2026aa")
        auditor = await api.login_token("node_aud", "Audit#2026aa")
        aud_listed = await api.get("/nodes/n1/identities", token=auditor)
        assert aud_listed.status == 403 and aud_listed.err == "auth.forbidden", (
            aud_listed.json
        )
        assert aud_listed.data["module_id"] == "identity", aud_listed.data
        aud_paged = await api.get("/nodes/n1/identities?page=2&size=1", token=auditor)
        assert aud_paged.status == 403 and aud_paged.err == "auth.forbidden"
        # 回执查询（按 `created_by` 收敛）同样只在 super 手里可读；非 super 一律模块门 403，
        # super 查自己的键是 200。
        own_receipt = await api.get(
            f"/nodes/n1/identities?idempotency_key={credentials['idempotency_key']}",
            token=admin,
        )
        assert own_receipt.status == 200, own_receipt.json
        aud_receipt = await api.get(
            f"/nodes/n1/identities?idempotency_key={credentials['idempotency_key']}",
            token=auditor,
        )
        assert aud_receipt.status == 403 and aud_receipt.err == "auth.forbidden"

        missing = await api.get("/nodes/nope/identities", token=admin)
        assert missing.status == 404 and missing.err == "node.not_found"

        paged = await api.get("/nodes/n1/identities?page=2&size=1", token=admin)
        assert paged.status == 200 and paged.data["items"] == []

    _run(api_db, monkeypatch, scenario)


def test_identity_revoke_is_idempotent_and_closes_cursor(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")
        principal = credentials["principal_id"]

        # 先产生一个打开的报告游标，撤销时要一并封闭。
        report = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(key_id=credentials["key_id"]),
            headers=_node_headers(credentials),
        )
        assert report.status == 202, report.json

        missing_reason = await api.post(
            f"/nodes/n1/identities/{principal}/revoke",
            token=admin,
            body={"expected_identity_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert missing_reason.status == 400 and missing_reason.err == "common.bad_param"

        revoked = await api.post(
            f"/nodes/n1/identities/{principal}/revoke",
            token=admin,
            body={"expected_identity_revision": 1, "reason": "节点下线回收"},
            headers={"Idempotency-Key": _key()},
        )
        assert revoked.status == 200, revoked.json
        assert revoked.data["state"] == "revoked"
        assert revoked.data["revision"] == 2
        assert revoked.data["revoked_at"]
        assert revoked.data["reason"] == "节点下线回收"

        cursors = await _fetch_all(
            dsn,
            "SELECT boot_id, closed_at FROM dfc_node_report_cursor WHERE node_id = %s AND principal = %s",
            ("n1", principal),
        )
        assert len(cursors) == 1
        assert cursors[0]["closed_at"] is not None

        # 重复撤销幂等：200，revision 不再涨。
        again = await api.post(
            f"/nodes/n1/identities/{principal}/revoke",
            token=admin,
            body={"expected_identity_revision": 2, "reason": "重复调用"},
            headers={"Idempotency-Key": _key()},
        )
        assert again.status == 200, again.json
        assert again.data["state"] == "revoked"
        assert again.data["revision"] == 2

        # 撤销后机器凭据立即失效。
        denied = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(seq=2, key_id=credentials["key_id"]),
            headers=_node_headers(credentials),
        )
        assert denied.status == 401 and denied.err == "auth.required"
        assert "撤销" in denied.message

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 内部上报
# --------------------------------------------------------------------------- #
def test_report_is_idempotent_and_detects_conflict(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1", status="pending")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")
        headers = _node_headers(credentials)
        body = _report_body(key_id=credentials["key_id"])

        first = await api.post("/internal/nodes/n1/reports", body=body, headers=headers)
        assert first.status == 202, first.json
        assert first.data["node_id"] == "n1"
        assert first.data["principal_id"] == credentials["principal_id"]
        assert first.data["boot_id"] == "boot-1"
        assert first.data["report_seq"] == 1
        assert first.data["accepted"] is True
        assert first.data["metric_quality"] == "good"
        assert first.data["quality_reason"] is None
        assert first.data["received_at"]

        node = await _fetch_all(dsn, "SELECT status, sampled_at, heartbeat_at FROM dfc_node WHERE id = %s", ("n1",))
        assert node[0]["status"] == "online"  # pending → online
        assert node[0]["sampled_at"] is not None

        cursor = await _fetch_all(
            dsn,
            "SELECT boot_id, last_report_seq, last_received_at, payload_sha256, closed_at "
            "FROM dfc_node_report_cursor WHERE node_id = %s",
            ("n1",),
        )
        assert len(cursor) == 1
        assert cursor[0]["last_report_seq"] == 1
        assert cursor[0]["closed_at"] is None
        assert len(cursor[0]["payload_sha256"]) == 64
        first_received_at = cursor[0]["last_received_at"]

        # 同 seq 同内容重放 → 200 原 receipt，且不推进 last_received_at / sampled_at。
        replay = await api.post("/internal/nodes/n1/reports", body=body, headers=headers)
        assert replay.status == 200, replay.json
        assert replay.data["received_at"] == first.data["received_at"]
        assert replay.data["report_seq"] == 1
        later = await _fetch_all(
            dsn, "SELECT last_received_at, last_report_seq FROM dfc_node_report_cursor WHERE node_id = %s", ("n1",)
        )
        assert later[0]["last_received_at"] == first_received_at
        assert later[0]["last_report_seq"] == 1

        # 同 seq 不同内容 → 409 node.report_conflict。
        conflict = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(seq=1, key_id=credentials["key_id"], nonce="n-999"),
            headers=headers,
        )
        assert conflict.status == 409 and conflict.err == "node.report_conflict"

        # 非法字段（命令/路径/凭据）一律 400，报告通道不能当命令通道用。
        for forbidden in ("command", "shell", "sql", "private_key"):
            rejected = await api.post(
                "/internal/nodes/n1/reports",
                body=_report_body(seq=9, key_id=credentials["key_id"], **{forbidden: "boom"}),
                headers=headers,
            )
            assert rejected.status == 400 and rejected.err == "common.bad_param", forbidden

        bad_schema = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(seq=9, key_id=credentials["key_id"], report_schema_version=2),
            headers=headers,
        )
        assert bad_schema.status == 400 and bad_schema.err == "common.bad_param"

        bad_seq = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(seq=0, key_id=credentials["key_id"]),
            headers=headers,
        )
        assert bad_seq.status == 400 and bad_seq.err == "common.bad_param"

        # 非法 CPU 类型/范围一律 400（契约 §12）：bool、小数、字符串、0、负数都不能被
        # int() 悄悄截断/转换成一个看似合法的核数，也不能落 0 触发 ck_node_cpu_logical_cores 变 500。
        for bad_cores in (0, -1, 3.5, 8.0, "8", True, [8]):
            bad_cpu = await api.post(
                "/internal/nodes/n1/reports",
                body=_report_body(seq=9, key_id=credentials["key_id"], capacity={"cpu_cores": bad_cores}),
                headers=headers,
            )
            assert bad_cpu.status == 400 and bad_cpu.err == "common.bad_param", bad_cores

    _run(api_db, monkeypatch, scenario)


def test_report_out_of_order_and_boot_rollover(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")
        headers = _node_headers(credentials)

        for seq in (1, 3):
            sent = await api.post(
                "/internal/nodes/n1/reports",
                body=_report_body(seq=seq, key_id=credentials["key_id"], nonce=f"n-{seq}"),
                headers=headers,
            )
            assert sent.status == 202, sent.json

        late = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(seq=2, key_id=credentials["key_id"], nonce="n-2"),
            headers=headers,
        )
        assert late.status == 409 and late.err == "node.report_out_of_order"
        assert "不递增" in late.message

        # 新 boot 收编：旧的 open boot 被封闭（唯一索引 uq_node_current_boot）。
        rolled = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(boot_id="boot-2", seq=1, key_id=credentials["key_id"]),
            headers=headers,
        )
        assert rolled.status == 202, rolled.json

        cursors = await _fetch_all(
            dsn,
            "SELECT boot_id, closed_at FROM dfc_node_report_cursor WHERE node_id = %s ORDER BY boot_id",
            ("n1",),
        )
        assert [row["boot_id"] for row in cursors] == ["boot-1", "boot-2"]
        assert cursors[0]["closed_at"] is not None
        assert cursors[1]["closed_at"] is None

        revived = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(boot_id="boot-1", seq=4, key_id=credentials["key_id"], nonce="n-4"),
            headers=headers,
        )
        assert revived.status == 409 and revived.err == "node.report_out_of_order"
        assert "封闭" in revived.message

    _run(api_db, monkeypatch, scenario)


def test_report_clock_skew_does_not_advance_samples(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")
        headers = _node_headers(credentials)

        from datetime import timedelta

        skewed_at = timeutil.fmt(timeutil.utcnow() - timedelta(minutes=10))
        skipped = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(key_id=credentials["key_id"], collected_at=skewed_at),
            headers=headers,
        )
        assert skipped.status == 202, skipped.json
        assert skipped.data["metric_quality"] == "unknown"
        assert skipped.data["quality_reason"] == "clock_skew"

        node = await _fetch_all(
            dsn, "SELECT status, sampled_at, heartbeat_at FROM dfc_node WHERE id = %s", ("n1",)
        )
        assert node[0]["status"] == "pending"  # 没被推进到 online
        assert node[0]["sampled_at"] is None
        assert node[0]["heartbeat_at"] is None

        # 游标仍然按 seq 推进防重放（只拒绝信任客户端时间，不拒绝上报本身）。
        cursor = await _fetch_all(
            dsn, "SELECT last_report_seq FROM dfc_node_report_cursor WHERE node_id = %s", ("n1",)
        )
        assert cursor[0]["last_report_seq"] == 1

    _run(api_db, monkeypatch, scenario)


def test_report_requires_valid_node_identity(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")


        # 1) 没有凭据 → 401（不是 403：identity.invalid 的 403 语义已废弃）。
        anonymous = await api.post("/internal/nodes/n1/reports", body=_report_body())
        assert anonymous.status == 401, anonymous.json
        assert anonymous.err == "auth.required"
        assert "Authorization" in anonymous.message

        # 2) 令牌不存在。
        wrong_token = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(),
            headers={
                "Authorization": "Bearer not-the-token",
                "X-Node-Key-Id": credentials["key_id"],
            },
        )
        assert wrong_token.status == 401, wrong_token.json
        assert wrong_token.err == "auth.required"

        # 3) 可选断言 key_id 与身份当前代次不符。
        wrong_key = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(key_id=credentials["key_id"]),
            headers={
                "Authorization": f"Bearer {credentials['token']}",
                "X-Node-Key-Id": "key_othergeneration",
            },
        )
        assert wrong_key.status == 401, wrong_key.json
        assert wrong_key.err == "auth.required"
        assert "key_id" in wrong_key.message

        # 4) 请求体里自报的 key_id 与身份不符。
        body_key = await api.post(
            "/internal/nodes/n1/reports",
            body=_report_body(key_id="key_stale"),
            headers=_node_headers(credentials),
        )
        assert body_key.status == 401, body_key.json
        assert body_key.err == "auth.required"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 任务心跳 / 事件（epoch fencing）
# --------------------------------------------------------------------------- #
def test_task_heartbeat_and_events_epoch_fencing(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n1")
        await _seed_execution(dsn, "exec_1")
        await _seed_step(dsn, "exec_1", "st_1", epoch=3, rev=5)
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n1")
        headers = _node_headers(credentials)

        base = {
            "task_id": "task_1",
            "execution_id": "exec_1",
            "step_id": "st_1",
            "boot_id": "boot-1",
            "epoch": 3,
        }
        heartbeat = await api.post("/internal/nodes/n1/tasks/task_1/heartbeat", body=base, headers=headers)
        assert heartbeat.status == 202, heartbeat.json
        assert heartbeat.data["accepted"] is True
        assert heartbeat.data["task_revision"] == 5
        assert heartbeat.data["execution_id"] == "exec_1"
        assert heartbeat.data["node_id"] == "n1"

        fenced = await api.post(
            "/internal/nodes/n1/tasks/task_1/heartbeat",
            body={**base, "epoch": 2},
            headers=headers,
        )
        assert fenced.status == 409 and fenced.err == "lease.fenced"
        assert "fencing" in fenced.message

        missing_task = await api.post(
            "/internal/nodes/n1/tasks/task_1/heartbeat",
            body={**base, "execution_id": "exec_nope"},
            headers=headers,
        )
        assert missing_task.status == 404 and missing_task.err == "execution.step_not_found"

        path_mismatch = await api.post(
            "/internal/nodes/n1/tasks/task_1/heartbeat",
            body={**base, "task_id": "task_2"},
            headers=headers,
        )
        assert path_mismatch.status == 400 and path_mismatch.err == "common.bad_param"

        event = await api.post(
            "/internal/nodes/n1/tasks/task_1/events",
            body={**base, "event_id": "evt_1", "type": "progress"},
            headers=headers,
        )
        assert event.status == 202, event.json
        assert event.data["accepted"] is True
        assert event.data["event_revision"] == 6
        assert event.data["event_type"] == "progress"
        assert event.data["event_id"] == "evt_1"

        bad_event = await api.post(
            "/internal/nodes/n1/tasks/task_1/events",
            body={**base, "event_id": "evt_2", "type": "delete_everything"},
            headers=headers,
        )
        assert bad_event.status == 400 and bad_event.err == "common.bad_param"

        no_identity = await api.post(
            "/internal/nodes/n1/tasks/task_1/events",
            body={**base, "event_id": "evt_3", "type": "started"},
        )
        assert no_identity.status == 401 and no_identity.err == "auth.required"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# readiness
# --------------------------------------------------------------------------- #
def test_readiness_reports_checks_and_never_claims_ha(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        # 台账清空 → backup 必须如实 unknown。
        await _execute(dsn, "DELETE FROM dfc_backup_run")

        not_ready = await api.get("/readiness", token=admin)
        # 测试库未配 DFC_SECRET_KEY → 未就绪 503；worker 不是服务主机就绪门
        # （NODE 侧组件由节点 OS/servicectl 监管），不参与 blocked_reasons。
        assert not_ready.status in (200, 503)
        payload = not_ready.data
        assert payload is not None
        assert READINESS_TOP_KEYS <= set(payload)
        assert payload["sampled_at"]
        assert [check["name"] for check in payload["checks"]] == READINESS_CHECK_NAMES
        for check in payload["checks"]:
            assert {"name", "ok", "state", "detail"} <= set(check)
        assert payload["blocked_reasons"] == [check["name"] for check in payload["checks"] if not check["ok"]]
        assert payload["ready"] is (not payload["blocked_reasons"])

        # 迁移版本检查必须真的通过（DB 已迁到最新）。
        # schema 检查改为比对单条 manifest（`dfc_schema_version`），不再是迁移行数
        schema_check = next(check for check in payload["checks"] if check["name"] == "schema")
        assert schema_check["ok"] is True and schema_check["state"] == "ok"
        assert "manifest" in schema_check["detail"]

        # 依赖视图：未检查的依赖如实 unknown，且绝不宣称单 PG HA。
        dependencies = payload["dependencies"]
        assert {"postgresql", "tls", "worker_isolation", "backup", "high_availability"} <= set(dependencies)
        assert dependencies["postgresql"]["state"] in ("ok", "error")
        assert dependencies["tls"]["state"] == "unknown"
        assert dependencies["high_availability"]["state"] == "not_provided"
        assert "HA" in dependencies["high_availability"]["detail"]
        assert dependencies["backup"]["rpo_target_seconds"] == 900
        assert dependencies["backup"]["retention_days"] == 30
        backup = dependencies["backup"]
        assert {
            "state",
            "last_success_at",
            "age_seconds",
            "rpo_target_seconds",
            "rto_target_seconds",
            "retention_days",
            "drill_at",
            "detail",
        } <= set(backup)
        # 台账被清空 → 如实 unknown，绝不声称已达成 RPO/RTO。
        assert backup["state"] == "unknown"
        assert backup["last_success_at"] is None
        assert "不声称" in backup["detail"] or "尚未达成" in backup["detail"]

        # roles 恒为契约四项：api 由本次响应的 api 进程自报（它从不抢租约），
        # sched/resource/node 仍按租约判定；worker 是 NODE 侧组件，其租约不得混入。
        # 租约表里调度器的事实角色名是 `scheduler`，readiness 按契约归一为 `sched`。
        moment = timeutil.utcnow()
        for role, instance_id, epoch in (
            ("worker", "inst-w", 7),
            ("node", "inst-n", 4),
            ("resource", "inst-r", 3),
            ("scheduler", "inst-s", 2),
        ):
            await _execute(
                dsn,
                "INSERT INTO dfc_role_lease (role, scope, owner_instance_id, epoch, lease_until) "
                "VALUES (%s, %s, %s, %s, %s)",
                (role, "platform", instance_id, epoch, moment + timedelta(minutes=5)),
            )
        with_lease = await api.get("/readiness", token=admin)
        assert with_lease.status in (200, 503)
        roles = with_lease.data["roles"]
        # 四项齐全，且按契约列举顺序（api→sched→resource→node，不是字母序）；
        # 插入顺序刻意打乱，worker 租约即使活跃也不得混入。
        assert [item["role"] for item in roles] == ["api", "sched", "resource", "node"]
        for item in roles:
            assert set(item) == {"role", "instance_id", "state", "last_heartbeat_at"}
            assert item["last_heartbeat_at"] is None
        by_role = {item["role"]: item for item in roles}
        # api 是本次响应进程自身，instance_id 与 self_status 同口径：`api@主机:pid`。
        assert by_role["api"]["state"] == "active"
        assert re.fullmatch(r"api@.+:\d+", by_role["api"]["instance_id"]), by_role["api"]
        for role, instance_id in (
            ("sched", "inst-s"),
            ("resource", "inst-r"),
            ("node", "inst-n"),
        ):
            assert by_role[role]["state"] == "active"
            assert by_role[role]["instance_id"] == instance_id
        # worker 不当就绪门：checks 里没有 worker_pool，blocked_reasons 也不含它；
        # worker_isolation 是观测项且不冒充隔离结论。
        check_names = [check["name"] for check in with_lease.data["checks"]]
        assert check_names == READINESS_CHECK_NAMES
        assert "worker_pool" not in check_names
        assert "worker_pool" not in with_lease.data["blocked_reasons"]
        assert with_lease.data["dependencies"]["worker_isolation"]["state"] == "unknown"

        # 无租约时不静默省略：sched/resource/node 以 unknown 占位，api 仍自报 active，
        # 让调用方能区分「没在跑」与「没上报」。
        await _execute(dsn, "DELETE FROM dfc_role_lease")
        no_lease = await api.get("/readiness", token=admin)
        assert no_lease.status in (200, 503)
        placeholder = {item["role"]: item for item in no_lease.data["roles"]}
        assert list(placeholder) == ["api", "sched", "resource", "node"]
        assert placeholder["api"]["state"] == "active"
        for role in ("sched", "resource", "node"):
            assert placeholder[role]["state"] == "unknown"
            assert placeholder[role]["instance_id"] is None
            assert placeholder[role]["last_heartbeat_at"] is None

        # O 权限：普通用户读不到运维就绪视图。
        await api.create_user(admin, "ready_norm", role="normal", password="Normal#2026aa")
        normal = await api.login_token("ready_norm", "Normal#2026aa")
        # 新权限模型：`/readiness` 声明 `(&quot;settings&quot;, &quot;&quot;)`，而 settings 是 normal
        # 默认可读的平台模块 ⇒ 普通账号可读就绪视图（200/503），不再是 403。
        allowed = await api.get("/readiness", token=normal)
        assert allowed.status in (200, 503), allowed.raw
        assert allowed.data["ready"] == (allowed.status == 200), allowed.data

        anonymous = await api.get("/readiness")
        assert anonymous.status == 401 and anonymous.err == "auth.required"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 路由/契约一致性守卫
# --------------------------------------------------------------------------- #
def test_contract_routes_are_registered() -> None:
    import re

    from tornado.routing import PathMatches

    from dfc.web import routes as routes_module

    cases = [
        ("GET", r"/api/v1/nodes/([^/]+)/identities"),
        ("POST", r"/api/v1/nodes/([^/]+)/identities"),
        ("POST", r"/api/v1/nodes/([^/]+)/identities/([^/]+)/revoke"),
        ("POST", r"/api/v1/internal/nodes/([^/]+)/reports"),
        ("POST", r"/api/v1/internal/nodes/([^/]+)/tasks/([^/]+)/heartbeat"),
        ("POST", r"/api/v1/internal/nodes/([^/]+)/tasks/([^/]+)/events"),
        ("GET", r"/api/v1/readiness"),
    ]
    registered = list(routes_module.ROUTES)
    for method, pattern in cases:
        concrete = re.sub(r"\(\[\^/\]\+\)", "X", pattern)
        found = None
        for route_pattern, handler in registered:
            if not isinstance(route_pattern, str):
                continue
            if PathMatches(route_pattern).regex.fullmatch(concrete):
                found = handler
                break
        assert found is not None, pattern
        assert method.lower() in {"get", "post", "put", "delete"} and callable(
            getattr(found, method.lower(), None)
        ), (pattern, method)

    # 契约 :1615 无 enrollment / rotate / pending activate：这些路径不得再注册。
    for pattern, _handler in registered:
        if not isinstance(pattern, str):
            continue
        assert "enrollment" not in pattern, pattern
        assert "identity-rotation" not in pattern, pattern

# --------------------------------------------------------------------------- #
# 迁移 0028：Bearer token 签发 / 重放 / 撤销 / 版本
# --------------------------------------------------------------------------- #
def test_identity_issue_delivers_token_once_and_stores_only_hash(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_issue")
        admin = await api.ready_token()

        created = await api.post(
            "/nodes/n_issue/identities",
            token=admin,
            body={
                "allowed_roles": ["worker", "sampler"],
                "expected_identity_set_revision": 1,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.json

        receipt = created.data
        assert IDENTITY_RECEIPT_KEYS <= set(receipt)
        assert IDENTITY_RECEIPT_BODY_KEYS <= set(receipt["receipt"])
        token_once = receipt["token_once"]
        # 48 bytes 的 token_urlsafe → 至少 256 bit 熵。
        assert isinstance(token_once, str) and len(token_once) >= 43
        assert receipt["state"] == "active"
        assert receipt["revision"] == 1
        assert receipt["identity_set_revision"] == 2
        assert receipt["allowed_roles"] == ["worker", "sampler"]
        assert receipt["principal_id"].startswith("idn_")
        assert receipt["key_id"].startswith("key_")
        assert receipt["receipt"]["issuance_method"] == "POST"
        assert receipt["receipt"]["issuance_path"] == "/nodes/n_issue/identities"
        assert any(
            name.lower() == "cache-control" and "no-store" in value.lower()
            for name, value in created.headers.items()
        ), created.headers

        stored = await _fetch_all(
            dsn,
            "SELECT principal, token_hash, allowed_roles_json, state, "
            "issuance_method, issuance_path, issuance_idempotency_key, "
            "issuance_request_sha256, revision, revoked_at "
            "FROM dfc_node_identity WHERE node_id = %s",
            ("n_issue",),
        )
        assert len(stored) == 1
        row = stored[0]
        assert row["principal"] == receipt["principal_id"]
        # 库里只有 sha256，且明文不可能作为 hash 命中。
        assert row["token_hash"] == hashlib.sha256(token_once.encode("utf-8")).hexdigest()
        assert row["token_hash"] != token_once
        assert row["allowed_roles_json"] == ["worker", "sampler"]
        assert row["state"] == "active"
        assert row["issuance_method"] == "POST"
        assert row["issuance_path"] == "/nodes/n_issue/identities"
        assert row["issuance_idempotency_key"] is not None
        assert row["issuance_request_sha256"]
        assert row["revision"] == 1
        assert row["revoked_at"] is None
        assert (
            await _fetch_value(
                dsn,
                "SELECT count(*) FROM dfc_node_identity WHERE token_hash = %s",
                (token_once,),
            )
            == 0
        )

        bindings = await _fetch_all(
            dsn,
            "SELECT role, principal, revision FROM dfc_node_identity_binding "
            "WHERE node_id = %s ORDER BY role",
            ("n_issue",),
        )
        assert [(item["role"], item["principal"]) for item in bindings] == [
            ("sampler", receipt["principal_id"]),
            ("worker", receipt["principal_id"]),
        ]

        audits = await _fetch_all(
            dsn, "SELECT target FROM dfc_audit WHERE action = %s", ("签发节点身份",)
        )
        assert audits
        assert all(token_once not in (item["target"] or "") for item in audits)

    _run(api_db, monkeypatch, scenario)


def test_identity_issue_same_key_replays_without_secret(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_replay")
        admin = await api.ready_token()
        key = _key()
        body = {"allowed_roles": ["worker"], "expected_identity_set_revision": 1}

        first = await api.post(
            "/nodes/n_replay/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert first.status == 201, first.json
        assert first.data["token_once"]

        replay = await api.post(
            "/nodes/n_replay/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        # 幂等层重放或服务层 ON CONFLICT 分支：同 I 重试仍是 201，同一主体、不再给令牌。
        assert replay.status == 201, replay.json
        assert "token_once" not in replay.data
        assert replay.data["secret_available"] is False
        assert replay.data["principal_id"] == first.data["principal_id"]
        assert replay.data["key_id"] == first.data["key_id"]

        count = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_node_identity WHERE node_id = %s",
            ("n_replay",),
        )
        assert count == 1
        set_revision = await _fetch_value(
            dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_replay",)
        )
        assert set_revision == 2

        fetched = await api.get(
            f"/nodes/n_replay/identities?idempotency_key={key}", token=admin
        )
        assert fetched.status == 200, fetched.json
        assert "token_once" not in fetched.data
        # 回查与原 201 同一形状（扁平）+ `secret_available: false`，无 `token_once`。
        assert IDENTITY_RECEIPT_KEYS - {"token_once"} <= set(fetched.data)
        assert fetched.data["secret_available"] is False
        assert fetched.data["principal_id"] == first.data["principal_id"]
        assert fetched.data["key_id"] == first.data["key_id"]
        assert fetched.data["identity_set_revision"] == 2
        assert fetched.data["receipt"]["issuance_idempotency_key"] == key

        conflict = await api.post(
            "/nodes/n_replay/identities",
            token=admin,
            body={"allowed_roles": ["sampler"]},
            headers={"Idempotency-Key": key},
        )
        assert conflict.status == 409, conflict.json
        assert conflict.err == "idempotency.conflict"

    _run(api_db, monkeypatch, scenario)


def test_identity_revoke_immediately_rejects_token(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_revoke")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n_revoke")
        headers = _node_headers(credentials)

        warm = await api.post(
            "/internal/nodes/n_revoke/reports",
            body=_report_body(key_id=credentials["key_id"]),
            headers=headers,
        )
        assert warm.status == 202, warm.json

        revoked = await api.post(
            f"/nodes/n_revoke/identities/{credentials['principal_id']}/revoke",
            token=admin,
            body={"expected_identity_revision": 1, "reason": "轮换回收"},
            headers={"Idempotency-Key": _key()},
        )
        assert revoked.status == 200, revoked.json
        assert revoked.data["state"] == "revoked"
        assert revoked.data["replayed"] is False
        assert revoked.data["revoked_at"]
        # 1（初始）→ 2（签发）→ 3（撤销）
        assert revoked.data["identity_set_revision"] == 3

        after = await api.post(
            "/internal/nodes/n_revoke/reports",
            body=_report_body(seq=2, key_id=credentials["key_id"]),
            headers=headers,
        )
        assert after.status == 401, after.json
        assert after.err == "auth.required"
        assert "撤销" in after.message

        heartbeat = await api.post(
            "/internal/nodes/n_revoke/tasks/task_1/heartbeat",
            body={"task_id": "task_1", "execution_id": "exec_1", "epoch": 1},
            headers=headers,
        )
        assert heartbeat.status == 401, heartbeat.json
        assert heartbeat.err == "auth.required"

        listed = await api.get("/nodes/n_revoke/identities", token=admin)
        assert listed.status == 200, listed.json
        assert listed.data["identity_set_revision"] == 3
        item = listed.data["items"][0]
        assert item["state"] == "revoked"
        assert item["revoked_at"] is not None

    _run(api_db, monkeypatch, scenario)


def test_identity_set_revision_increments_on_issue_and_revoke(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_rev")
        admin = await api.ready_token()
        initial = await _fetch_value(
            dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_rev",)
        )
        assert initial == 1

        issued = await api.post(
            "/nodes/n_rev/identities",
            token=admin,
            body={"allowed_roles": ["worker"], "expected_identity_set_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert issued.status == 201, issued.json
        assert issued.data["identity_set_revision"] == 2
        assert (
            await _fetch_value(
                dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_rev",)
            )
            == 2
        )

        stale = await api.post(
            "/nodes/n_rev/identities",
            token=admin,
            body={"allowed_roles": ["sampler"], "expected_identity_set_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert stale.status == 409, stale.json
        assert stale.err == "identity.version_conflict"

        revoked = await api.post(
            f"/nodes/n_rev/identities/{issued.data['principal_id']}/revoke",
            token=admin,
            body={"expected_identity_revision": 1, "reason": "清理"},
            headers={"Idempotency-Key": _key()},
        )
        assert revoked.status == 200, revoked.json
        assert revoked.data["identity_set_revision"] == 3
        assert (
            await _fetch_value(
                dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_rev",)
            )
            == 3
        )

        again = await api.post(
            f"/nodes/n_rev/identities/{issued.data['principal_id']}/revoke",
            token=admin,
            body={"expected_identity_revision": 1, "reason": "清理"},
            headers={"Idempotency-Key": _key()},
        )
        assert again.status == 200, again.json
        assert again.data["replayed"] is True
        # 重复撤销不重复递增版本。
        assert again.data["identity_set_revision"] == 3

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# D-036 / D-037：enrollment / identity-rotations / activate 已从契约删除
# --------------------------------------------------------------------------- #
def test_removed_enrollment_and_rotation_routes_are_404(api_db, monkeypatch) -> None:
    """契约 :1615：无 enrollment、exchange、CSR、证链上传、rotate 或 pending activate。"""

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_gone")
        admin = await api.ready_token()
        removed = [
            ("post", "/nodes/n_gone/enrollments"),
            ("get", "/nodes/n_gone/enrollments"),
            ("get", "/nodes/n_gone/identity-rotations"),
            ("post", "/nodes/n_gone/identity-rotations"),
            ("post", "/nodes/n_gone/identity-rotations/rot_1/activate"),
            ("get", "/nodes/n_gone/identity-rotations/rot_1/activate"),
        ]
        for method, path in removed:
            kwargs = {"token": admin}
            if method == "post":
                kwargs["body"] = {"expected_public_key_sha256": "a" * 64}
            response = await getattr(api, method)(path, **kwargs)
            assert response.status == 404, (method, path, response.status, response.json)

    _run(api_db, monkeypatch, scenario)


def test_identity_issue_is_cas_on_identity_set_revision(api_db, monkeypatch) -> None:
    """签发是 CAS：缺失/非法 → 400，陈旧 → 409，成功则 `identity_set_revision` 前进。"""

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_cas")
        admin = await api.ready_token()

        missing = await api.post(
            "/nodes/n_cas/identities",
            token=admin,
            body={"allowed_roles": ["worker"]},
            headers={"Idempotency-Key": _key()},
        )
        assert missing.status == 400, missing.json
        assert missing.err == "common.bad_param"
        # 节点域的拒绝文本目前仍点名这一项（差异文档 §2 节点暂缓注记已登记），
        # 这里只锁「给了可操作的客户提示」，不锁机器字段名。
        assert "请按提示填写" in missing.message

        illegal = await api.post(
            "/nodes/n_cas/identities",
            token=admin,
            body={
                "allowed_roles": ["worker"],
                "expected_identity_set_revision": "不是数字",
            },
            headers={"Idempotency-Key": _key()},
        )
        assert illegal.status == 400, illegal.json
        assert illegal.err == "common.bad_param"

        # 两次 400 都不动台账。
        assert (
            await _fetch_value(
                dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_cas",)
            )
        ) == 1
        assert (
            await _fetch_value(
                dsn,
                "SELECT count(*) FROM dfc_node_identity WHERE node_id = %s",
                ("n_cas",),
            )
        ) == 0

        issued = await api.post(
            "/nodes/n_cas/identities",
            token=admin,
            body={"allowed_roles": ["worker"], "expected_identity_set_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert issued.status == 201, issued.json
        assert issued.data["revision"] == 1
        assert issued.data["identity_set_revision"] == 2
        assert (
            await _fetch_value(
                dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_cas",)
            )
        ) == 2

        stale = await api.post(
            "/nodes/n_cas/identities",
            token=admin,
            body={"allowed_roles": ["sampler"], "expected_identity_set_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert stale.status == 409, stale.json
        assert stale.err == "identity.version_conflict"
        assert (
            await _fetch_value(
                dsn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", ("n_cas",)
            )
        ) == 2

        second = await api.post(
            "/nodes/n_cas/identities",
            token=admin,
            body={"allowed_roles": ["sampler"], "expected_identity_set_revision": 2},
            headers={"Idempotency-Key": _key()},
        )
        assert second.status == 201, second.json
        assert second.data["identity_set_revision"] == 3
        assert second.data["principal_id"] != issued.data["principal_id"]

    _run(api_db, monkeypatch, scenario)


def test_readiness_backup_reflects_real_ledger(api_db, monkeypatch) -> None:
    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        await _execute(dsn, "DELETE FROM dfc_backup_run")
        await _execute(dsn, "DELETE FROM dfc_backup_drill")

        empty = await api.get("/readiness", token=admin)
        assert empty.status in (200, 503), empty.json
        backup = empty.data["dependencies"]["backup"]
        assert {
            "state",
            "last_success_at",
            "age_seconds",
            "rpo_target_seconds",
            "rto_target_seconds",
            "retention_days",
            "drill_at",
            "detail",
        } <= set(backup)
        assert backup["state"] == "unknown"
        assert backup["last_success_at"] is None
        assert backup["age_seconds"] is None
        assert backup["rpo_target_seconds"] == 900

        now = timeutil.utcnow()
        await _execute(
            dsn,
            "INSERT INTO dfc_backup_run (id, run_key, kind, state, started_at, "
            "finished_at, size_bytes, checksum_sha256, artifact_ref, triggered_by, "
            "created_at, rpo_target_seconds) "
            "VALUES (%s, %s, 'full', 'succeeded', %s, %s, %s, %s, %s, %s, %s, 900)",
            (
                "bk_ok",
                "run-ok",
                now - timedelta(seconds=30),
                now,
                1024,
                "a" * 64,
                "s3://backup/ok.dump",
                "test",
                now,
            ),
        )
        ok = await api.get("/readiness", token=admin)
        backup = ok.data["dependencies"]["backup"]
        assert backup["state"] == "ok"
        assert backup["last_success_at"] is not None
        assert backup["age_seconds"] is not None and backup["age_seconds"] < 900
        # 如实：单库备份不等于达成 RPO/RTO。
        assert "尚未达成" in backup["detail"]

        # 超过 RPO 窗口 → stale，但仍不声称达成目标。
        await _execute(
            dsn,
            "UPDATE dfc_backup_run SET finished_at = %s WHERE id = %s",
            (now - timedelta(seconds=2000), "bk_ok"),
        )
        stale = await api.get("/readiness", token=admin)
        backup = stale.data["dependencies"]["backup"]
        assert backup["state"] == "stale"
        assert backup["age_seconds"] > 900

        # 最近一次执行失败 → failed 优先于旧恢复点。
        await _execute(
            dsn,
            "INSERT INTO dfc_backup_run (id, run_key, kind, state, started_at, "
            "finished_at, error_code, triggered_by, created_at) "
            "VALUES (%s, %s, 'incremental', 'failed', %s, %s, %s, %s, %s)",
            (
                "bk_failed",
                "run-failed",
                now,
                now,
                "backup.dump_failed",
                "test",
                now,
            ),
        )
        failed = await api.get("/readiness", token=admin)
        assert failed.data["dependencies"]["backup"]["state"] == "failed"

        await _execute(dsn, "DELETE FROM dfc_backup_run")
        cleared = await api.get("/readiness", token=admin)
        assert cleared.data["dependencies"]["backup"]["state"] == "unknown"

    _run(api_db, monkeypatch, scenario)

# --------------------------------------------------------------------------- #
# 撤销后的隔离确认与派工门禁（D-035）
# --------------------------------------------------------------------------- #
#: 在线周期六键快照（架构 `:3696`）：`lease_pending_steps` 要求节点已有快照，
#: 否则「无快照不可调度」会先一步拒租，测不到隔离门禁。
_ISOLATION_POLICY = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

#: 服务层登记确认时的内置 super：`scope.assert_super` 只看 `role`；故意不带 `id`，
#: 避免往 `dfc_audit.user_id` 写一个不存在的账号（否则外键会炸）。
_SUPER_USER = {"role": "super", "account": "admin", "name": "管理员"}


def _db_scenario(api_db, body):
    """在独立连接池上跑派工/预留门禁断言（HTTP 场景只负责签发与撤销身份）。"""

    async def wrapper():
        db = Database(api_db, name="dfc-test-isolation-gate", min_size=1, max_size=4)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


async def _online_node(dsn, node_id, *, quota=2) -> None:
    """把节点置为真正可接活：online + 配额已初始化 + 有在线周期快照。

    `_seed_node` 只给 `pending/quota_revision=0/无快照`，三个条件都会独立拒派工，
    必须先把它们排除掉，测试里的变量才只剩「隔离未确认」。
    """
    await _execute(
        dsn,
        "UPDATE dfc_node SET status = 'online', quota = %s, quota_revision = 1,"
        " heartbeat_policy = %s WHERE id = %s",
        (quota, Jsonb(_ISOLATION_POLICY), node_id),
    )


async def _revoke_identity(api, admin_token, node_id, principal_id, *, revision=1, reason="主机失窃，撤销独立凭据"):
    revoked = await api.post(
        f"/nodes/{node_id}/identities/{principal_id}/revoke",
        token=admin_token,
        body={"expected_identity_revision": revision, "reason": reason},
        headers={"Idempotency-Key": _key()},
    )
    assert revoked.status == 200, revoked.json
    return revoked


async def _identity_rows(db, node_id):
    return await db.fetch_all(
        "SELECT principal, state, revision, isolation_state FROM dfc_node_identity"
        " WHERE node_id = %s ORDER BY state, principal",
        (node_id,),
    )


def test_isolation_pending_blocks_dispatch_until_confirmed(api_db, monkeypatch) -> None:
    """撤销后（`pending`）四条派工/授租路径全拒；登记确认后全部恢复。

    覆盖契约 `:1637`「pending/unknown 均禁止相关新任务，PG revoked 不等于数据面隔离」：
    撤销只保证 HTTP 401，NATS 独立主体凭据/ACL 是否真的撤销是外部事实。
    """

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n-iso")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n-iso")
        revoked = await _revoke_identity(api, admin, "n-iso", credentials["principal_id"])
        assert revoked.data["state"] == "revoked"
        assert revoked.data["isolation_state"] == "pending", (
            "本仓库没有 NATS 账户/ACL 管理面，撤销后只能如实回 pending"
        )
        await _online_node(dsn, "n-iso")
        await _seed_execution(dsn, "exec-iso")
        await _seed_step(dsn, "exec-iso", "step-iso", status="pending")

    _run(api_db, monkeypatch, scenario)

    async def body(db):
        rows = await _identity_rows(db, "n-iso")
        assert len(rows) == 1
        principal = rows[0]["principal"]
        assert rows[0]["state"] == "revoked" and rows[0]["isolation_state"] == "pending"

        # 1) 确认之前：四条路径全部拒绝（同一份谓词，不允许某条路径漏掉）。
        #    与生产同写法（`dfc/cli/scheduler.py::_tick` :258-259）：`pick_node` /
        #    `pick_node_for_stage` 收的是 psycopg 连接，不是 `Database`。
        async with db.transaction() as conn:
            assert await dispatch.pick_node(db, conn, ports=PORTS) is None, "回退派工路径必须先过隔离门禁"
        async with db.transaction() as conn:
            assert await reservation.pick_node_for_stage(db, conn, slots=1, ports=PORTS) is None
        refused = await reservation.reserve_stage(
            db, execution_id="exec-iso", node_ids=["n-iso"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert not refused.ok
        assert refused.reason == "node-isolation-unconfirmed:n-iso"
        assert await dispatch.lease_pending_steps(db, node_id="n-iso", execution_id="exec-iso", ports=PORTS) == []
        # 拒因带「谁、卡在哪个状态」，运维据此登记确认后重试。
        assert await identity_service.isolation_block_reason(db, "n-iso") == (
            f"isolation-unconfirmed:{principal}:pending"
        )

        # 2) 登记外部确认（服务层入口；HTTP 侧见 D-110 的 isolation-confirm 端点）。
        async with db.transaction() as conn:
            status, receipt = await identity_service.confirm_isolation(
                conn,
                _SUPER_USER,
                "n-iso",
                principal,
                {
                    "expected_identity_revision": 2,
                    "evidence": "NATS 应用账户已停用，凭据撤销回执 CR-ISO-001",
                },
                ip="10.11.12.9",
            )
        assert status == 200
        assert receipt["state"] == "revoked" and receipt["isolation_state"] == "confirmed"
        # 确认把回执固化进三列并递增行版本（2→3）；`identity_set_revision` 不动（集合没变）。
        assert receipt["replayed"] is False and receipt["revision"] == 3
        assert receipt["evidence"].startswith("NATS 应用账户已停用")
        first_confirmed_at = receipt["confirmed_at"]
        assert first_confirmed_at

        # 3) 确认之后：四条路径恢复。
        async with db.transaction() as conn:
            picked = await dispatch.pick_node(db, conn, ports=PORTS)
        assert picked is not None and picked["id"] == "n-iso"
        async with db.transaction() as conn:
            staged = await reservation.pick_node_for_stage(db, conn, slots=1, ports=PORTS)
        assert staged is not None and staged["id"] == "n-iso"
        reserved = await reservation.reserve_stage(
            db, execution_id="exec-iso", node_ids=["n-iso"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert reserved.ok, reserved.reason
        leased = await dispatch.lease_pending_steps(
            db,
            node_id="n-iso",
            execution_id="exec-iso",
            reservation_id=reserved.reservations[0].id, ports=PORTS,
        )
        assert [pointer.step_id for pointer in leased] == ["step-iso"]

        # 4) 重放确认：回的是**首次固化的回执**（换了证据也不改写），不重复改状态。
        async with db.transaction() as conn:
            replay_status, replay = await identity_service.confirm_isolation(
                conn, _SUPER_USER, "n-iso", principal, {"evidence": "重复登记"}
            )
        assert replay_status == 200 and replay["replayed"] is True
        assert replay["isolation_state"] == "confirmed"
        assert replay["evidence"].startswith("NATS 应用账户已停用"), (
            "重放必须逐字段回首次固化的证据，不能拿本次入参顶替"
        )
        assert replay["confirmed_at"] == first_confirmed_at
        assert replay["revision"] == 3, "重放不改任何列，行版本保持首次确认后的值"

    _db_scenario(api_db, body)


def test_isolation_unknown_state_also_blocks_dispatch(api_db, monkeypatch) -> None:
    """撤销结论不明（`isolation_state='unknown'`）与 `pending` 同等阻断。

    设计《部署与运维》§1.1：「未知主体隔离且不得接新任务」——未知不等于安全，
    必须由人取得确认后显式登记，代码不放行。
    """

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n-unknown")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n-unknown")
        await _revoke_identity(api, admin, "n-unknown", credentials["principal_id"])
        # 外部确认失败/拿不到回执 → 结论未知。
        await _execute(
            dsn,
            "UPDATE dfc_node_identity SET isolation_state = 'unknown' WHERE node_id = %s",
            ("n-unknown",),
        )
        await _online_node(dsn, "n-unknown")
        await _seed_execution(dsn, "exec-unknown")
        await _seed_step(dsn, "exec-unknown", "step-unknown", status="pending")

    _run(api_db, monkeypatch, scenario)

    async def body(db):
        rows = await _identity_rows(db, "n-unknown")
        principal = rows[0]["principal"]
        assert rows[0]["isolation_state"] == "unknown"

        async with db.transaction() as conn:
            assert await dispatch.pick_node(db, conn, ports=PORTS) is None
        async with db.transaction() as conn:
            assert await reservation.pick_node_for_stage(db, conn, slots=1, ports=PORTS) is None
        refused = await reservation.reserve_stage(
            db, execution_id="exec-unknown", node_ids=["n-unknown"], stage_id="stage-1", slots=1, ports=PORTS
        )
        assert not refused.ok and refused.reason == "node-isolation-unconfirmed:n-unknown"
        assert await dispatch.lease_pending_steps(db, node_id="n-unknown", execution_id="exec-unknown", ports=PORTS) == []
        assert await identity_service.isolation_block_reason(db, "n-unknown") == (
            f"isolation-unconfirmed:{principal}:unknown"
        )

        # 只认「登记了确认」，不认「等一会儿」，也不认 `unknown` 蒙过：登记后才放行。
        async with db.transaction() as conn:
            status, receipt = await identity_service.confirm_isolation(
                conn, _SUPER_USER, "n-unknown", principal, {"evidence": "运维手工核验：账户已删除"}
            )
        assert status == 200 and receipt["isolation_state"] == "confirmed"
        async with db.transaction() as conn:
            assert await dispatch.pick_node(db, conn, ports=PORTS) is not None

    _db_scenario(api_db, body)


def test_confirm_isolation_rejects_bad_input(api_db, monkeypatch) -> None:
    """登记确认的失败面：证据必填、只能确认已撤销身份、CAS 与权限口径。"""

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n-bad")
        await _seed_node(dsn, "n-active")
        admin = await api.ready_token()
        first = await _issue_identity(api, admin, "n-bad")
        await _revoke_identity(api, admin, "n-bad", first["principal_id"])
        # 另一台节点上有一把**仍活跃**的身份：用来证明「不能预先确认隔离」。
        # （同一节点上再签 worker 会撞「角色已绑定」，与本次要测的点无关。）
        active = await _issue_identity(api, admin, "n-active")
        assert active["principal_id"]

    _run(api_db, monkeypatch, scenario)

    async def body(db):
        rows = await _identity_rows(db, "n-bad")
        revoked = next(row["principal"] for row in rows if row["state"] == "revoked")
        active_rows = await _identity_rows(db, "n-active")
        active = next(row["principal"] for row in active_rows if row["state"] == "active")

        cases = [
            # (payload, 期望 err)
            ({}, "common.bad_param"),  # evidence 缺失
            ({"evidence": "   "}, "common.bad_param"),  # 空白不算证据
            ({"evidence": "x", "expected_identity_revision": 1}, "identity.version_conflict"),
            ({"evidence": "x", "expected_identity_revision": "abc"}, "common.bad_param"),
        ]
        for payload, expected in cases:
            with pytest.raises(ApiError) as caught:
                async with db.transaction() as conn:
                    await identity_service.confirm_isolation(conn, _SUPER_USER, "n-bad", revoked, payload)
            assert caught.value.err == expected, (payload, caught.value.err)

        # 活跃身份不能预先确认（撤销都还没发生，谈不上「已隔离」）。
        with pytest.raises(ApiError) as caught:
            async with db.transaction() as conn:
                await identity_service.confirm_isolation(
                    conn, _SUPER_USER, "n-active", active, {"evidence": "提前确认"}
                )
        assert caught.value.err == "common.bad_param"
        assert "尚未撤销" in caught.value.message

        # 不存在的身份 → 404 node.not_found（与列举/撤销同一口径）。
        with pytest.raises(ApiError) as caught:
            async with db.transaction() as conn:
                await identity_service.confirm_isolation(
                    conn, _SUPER_USER, "n-bad", "p-not-exist", {"evidence": "x"}
                )
        assert caught.value.err == "node.not_found"

        # 非 super 一律 403（`S` 的联合断言由服务层补）。
        with pytest.raises(ApiError) as caught:
            async with db.transaction() as conn:
                await identity_service.confirm_isolation(
                    conn, {"role": "auditor"}, "n-bad", revoked, {"evidence": "x"}
                )
        assert caught.value.err == "auth.forbidden"

        # 上面全部失败都不得留下确认痕迹（事务回滚 + 校验先于写库）。
        rows = await _identity_rows(db, "n-bad")
        assert all(row["isolation_state"] == "pending" for row in rows)

    _db_scenario(api_db, body)


def test_isolation_confirm_leaves_two_audit_trails(api_db, monkeypatch) -> None:
    """撤销与确认各留一条审计；重放不重复留痕（D-035「两条操作都有审计」）。"""

    principal_holder: dict[str, str] = {}

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n-audit")
        admin = await api.ready_token()
        credentials = await _issue_identity(api, admin, "n-audit")
        principal = credentials["principal_id"]
        principal_holder["principal"] = principal
        await _revoke_identity(api, admin, "n-audit", principal)
        # 重放撤销：回同事实，不得再写一条审计。
        replay = await api.post(
            f"/nodes/n-audit/identities/{principal}/revoke",
            token=admin,
            body={"expected_identity_revision": 2, "reason": "重放撤销"},
            headers={"Idempotency-Key": _key()},
        )
        assert replay.status == 200, replay.json

    _run(api_db, monkeypatch, scenario)

    async def body(db):
        principal = principal_holder["principal"]
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", ("撤销节点身份",)
            )
        ) == 1
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", ("确认节点身份隔离",)
            )
        ) == 0, "撤销本身不是隔离确认"

        async with db.transaction() as conn:
            await identity_service.confirm_isolation(
                conn,
                _SUPER_USER,
                "n-audit",
                principal,
                {"evidence": "NATS 账户已删除，回执 CR-AUDIT-9"},
                ip="10.11.12.10",
            )
        rows = await db.fetch_all(
            "SELECT account, role, action, target, result, ip FROM dfc_audit"
            " WHERE action = %s ORDER BY ts",
            ("确认节点身份隔离",),
        )
        assert len(rows) == 1
        audit = rows[0]
        assert audit["target"] == f"n-audit（{principal}）：NATS 账户已删除，回执 CR-AUDIT-9"
        assert audit["result"] == "ok" and audit["role"] == "super"
        assert audit["account"] == "admin" and audit["ip"] == "10.11.12.10"

        # 重放确认：不新增审计（幂等只在真改了状态时留痕）。
        async with db.transaction() as conn:
            await identity_service.confirm_isolation(
                conn, _SUPER_USER, "n-audit", principal, {"evidence": "重复登记"}
            )
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", ("确认节点身份隔离",)
            )
        ) == 1
        # 两条操作各自留痕，且撤销那条仍在。
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = ANY(%s)",
                (["撤销节点身份", "确认节点身份隔离"],),
            )
        ) == 2

    _db_scenario(api_db, body)


def test_isolation_confirm_endpoint_freezes_receipt_and_replays(api_db, monkeypatch) -> None:
    """D-110：首次确认把 evidence/confirmed_at 原子固化为回执；重放逐字段回那份固化的。

    核心不变量（裁决点名）：重放**不得**用本次请求的 `evidence`，也**不得**拿撤销时刻
    `revoked_at` 冒充 `confirmed_at`；重放不写审计、不改任何列、置 `replayed: true`。
    """

    def scenario_factory(holder: dict[str, Any]):
        async def scenario(api, dsn) -> None:
            await _seed_node(dsn, "n-confirm")
            admin = await api.ready_token()
            credentials = await _issue_identity(api, admin, "n-confirm")
            principal = credentials["principal_id"]
            holder["principal"] = principal
            revoked = await _revoke_identity(api, admin, "n-confirm", principal)
            holder["revoked_at"] = revoked.data["revoked_at"]

            path = f"/nodes/n-confirm/identities/{principal}/isolation-confirm"

            # 1) 首次确认：200，回执里的证据就是本次提交的（规范化后的）证据。
            first = await api.post(
                path,
                token=admin,
                body={
                    "expected_identity_revision": 2,
                    "evidence": {"source": "NATS 账户删除回执", "ticket": "CR-110-1"},
                },
                headers={"Idempotency-Key": _key()},
            )
            assert first.status == 200, first.json
            receipt = first.data
            assert receipt["state"] == "revoked"
            assert receipt["isolation_state"] == "confirmed"
            assert receipt["replayed"] is False
            assert receipt["revision"] == 3, "确认写回执时递增行版本（2→3）"
            assert receipt["confirmed_by"] == "admin"
            assert receipt["identity_set_revision"] == revoked.data["identity_set_revision"], (
                "身份**集合**没变，确认不得动 identity_set_revision"
            )
            assert "CR-110-1" in receipt["evidence"] and "NATS 账户删除回执" in receipt["evidence"]
            holder["evidence"] = receipt["evidence"]
            holder["confirmed_at"] = receipt["confirmed_at"]
            assert holder["confirmed_at"]

            # 2) 落库：三列与 CHECK 一致（`confirmed ⟺ confirmed_at IS NOT NULL`）。
            stored = await _fetch_all(
                dsn,
                "SELECT isolation_state, isolation_evidence, isolation_confirmed_at,"
                " isolation_confirmed_by, revision, revoked_at"
                " FROM dfc_node_identity WHERE node_id = %s AND principal = %s",
                ("n-confirm", principal),
            )
            assert len(stored) == 1
            row = stored[0]
            assert row["isolation_state"] == "confirmed"
            assert row["isolation_confirmed_by"] == "admin"
            assert row["revision"] == 3
            assert "CR-110-1" in str(row["isolation_evidence"])
            assert row["isolation_confirmed_at"] is not None
            holder["db_confirmed_at"] = row["isolation_confirmed_at"]
            holder["db_revoked_at"] = row["revoked_at"]
            assert row["isolation_confirmed_at"] >= row["revoked_at"], (
                "确认发生在撤销之后；两者是两个不同的外部事实"
            )

            # 3) 把 `revoked_at` 挪到 2020：若重放仍回 2020，就说明它拿撤销时刻冒充了
            #    确认时刻（这条断言不依赖「撤销与确认恰好跨秒」的运气）。
            await _execute(
                dsn,
                "UPDATE dfc_node_identity SET revoked_at = %s WHERE node_id = %s AND principal = %s",
                (datetime(2020, 1, 1, tzinfo=timezone.utc), "n-confirm", principal),
            )

            # 4) 重放：换一把 Idempotency-Key（否则在幂等层就被短路）+ **换一份证据**，
            #    服务层必须仍逐字段回首次固化的回执。
            replay = await api.post(
                path,
                token=admin,
                body={"evidence": "本次请求换了证据，不得改写历史回执"},
                headers={"Idempotency-Key": _key()},
            )
            assert replay.status == 200, replay.json
            assert replay.data["replayed"] is True
            assert replay.data["isolation_state"] == "confirmed"
            assert replay.data["evidence"] == holder["evidence"], (
                "重放必须回首次固化的证据，不能拿本次入参顶替"
            )
            assert replay.data["confirmed_at"] == holder["confirmed_at"]
            assert "2020" not in str(replay.data["confirmed_at"]), (
                "confirmed_at 不得取撤销时刻 revoked_at"
            )
            assert replay.data["revision"] == 3, "重放不改任何列"

            # 5) 再重放一次（原始证据 + 新的幂等键）：CAS 用**首次确认后**的行版本 3，
            #    回执仍是同一份固化事实（重放不推进版本，所以再来一次也还是 3）。
            again = await api.post(
                path,
                token=admin,
                body={"expected_identity_revision": 3, "evidence": holder["evidence"]},
                headers={"Idempotency-Key": _key()},
            )
            assert again.status == 200, again.json
            assert again.data["replayed"] is True
            assert again.data["confirmed_at"] == holder["confirmed_at"]

        return scenario

    holder: dict[str, Any] = {}
    _run(api_db, monkeypatch, scenario_factory(holder))

    async def body(db):
        principal = holder["principal"]
        # 审计只有首次确认那一条：重放不重复留痕。
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", ("确认节点身份隔离",)
            )
        ) == 1
        # 列没被重放改动（除测试自己把 revoked_at 挪到 2020 外）。
        rows = await db.fetch_all(
            "SELECT isolation_state, isolation_evidence, isolation_confirmed_at,"
            " isolation_confirmed_by, revision FROM dfc_node_identity"
            " WHERE node_id = %s AND principal = %s",
            ("n-confirm", principal),
        )
        assert len(rows) == 1
        assert rows[0]["isolation_state"] == "confirmed"
        assert rows[0]["isolation_confirmed_at"] == holder["db_confirmed_at"]
        assert rows[0]["isolation_confirmed_by"] == "admin"
        assert rows[0]["revision"] == 3
        assert "CR-110-1" in str(rows[0]["isolation_evidence"])

    _db_scenario(api_db, body)


def test_isolation_confirm_endpoint_rejects_unrevoked_and_cas_conflict(
    api_db, monkeypatch
) -> None:
    """D-110 失败面：未撤销 400、CAS 冲突 409、身份不存在 404、缺幂等键 400。"""

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n-live")
        await _seed_node(dsn, "n-gone")
        admin = await api.ready_token()
        live = await _issue_identity(api, admin, "n-live")
        gone = await _issue_identity(api, admin, "n-gone")
        await _revoke_identity(api, admin, "n-gone", gone["principal_id"])

        # 1) 仍活跃的身份不能预先「确认隔离」：撤销都还没发生，谈不上数据面已隔离。
        unrevoked = await api.post(
            f"/nodes/n-live/identities/{live['principal_id']}/isolation-confirm",
            token=admin,
            body={"evidence": "提前确认"},
            headers={"Idempotency-Key": _key()},
        )
        assert unrevoked.status == 400, unrevoked.json
        assert unrevoked.err == "common.bad_param"
        assert "尚未撤销" in unrevoked.json.get("message", "")

        # 2) 缺证据 → 400。
        no_evidence = await api.post(
            f"/nodes/n-gone/identities/{gone['principal_id']}/isolation-confirm",
            token=admin,
            body={"expected_identity_revision": 2},
            headers={"Idempotency-Key": _key()},
        )
        assert no_evidence.status == 400, no_evidence.json
        assert no_evidence.err == "common.bad_param"

        # 3) CAS：撤销后 revision 已是 2，传 1 → 409（不是静默覆盖）。
        stale = await api.post(
            f"/nodes/n-gone/identities/{gone['principal_id']}/isolation-confirm",
            token=admin,
            body={"expected_identity_revision": 1, "evidence": "CAS 落后"},
            headers={"Idempotency-Key": _key()},
        )
        assert stale.status == 409, stale.json
        assert stale.err == "identity.version_conflict"

        # 4) 身份不存在 → 404（与列举/撤销同一口径）。
        missing = await api.post(
            "/nodes/n-gone/identities/p-not-exist/isolation-confirm",
            token=admin,
            body={"evidence": "x"},
            headers={"Idempotency-Key": _key()},
        )
        assert missing.status == 404, missing.json
        assert missing.err == "node.not_found"

        # 5) 缺 Idempotency-Key → 400（I 类端点的强制口径，与 issue/revoke 一致）。
        no_key = await api.post(
            f"/nodes/n-gone/identities/{gone['principal_id']}/isolation-confirm",
            token=admin,
            body={"evidence": "无幂等键"},
        )
        assert no_key.status == 400, no_key.json

        # 6) 除节点自身状态外什么都没变：两条身份都还在 pending，没有任何确认痕迹。
        rows = await _fetch_all(
            dsn,
            "SELECT node_id, state, isolation_state, isolation_confirmed_at, revision"
            " FROM dfc_node_identity ORDER BY node_id",
            (),
        )
        assert [
            (row["node_id"], row["state"], row["isolation_state"], row["revision"])
            for row in rows
        ] == [
            ("n-gone", "revoked", "pending", 2),
            ("n-live", "active", "pending", 1),
        ]
        assert all(row["isolation_confirmed_at"] is None for row in rows)

    _run(api_db, monkeypatch, scenario)

    async def body(db):
        assert int(
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", ("确认节点身份隔离",)
            )
        ) == 0

    _db_scenario(api_db, body)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__]))


def test_identity_issue_accepts_report_role_for_runtime_logs(api_db, monkeypatch) -> None:
    """`report` 必须在角色允许集内：运行日志上送要求 `allowed_roles=report`。

    契约 `docs/design/接口契约.md:2004`：`POST /nodes/{id}/runtime-log-batches`
    仅接受 `allowed_roles=report` 的节点身份。旧 allowlist 只有 worker/sampler，
    导致 report 组件永远 403「该节点凭据没有运行日志上报角色」，节点详情
    「运行日志」页签无真实日志（docs/impl/文档与实现差异.md 缺口 C）。
    """

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_report_role")
        admin = await api.ready_token()

        created = await api.post(
            "/nodes/n_report_role/identities",
            token=admin,
            body={
                "allowed_roles": ["worker", "sampler", "report"],
                "expected_identity_set_revision": 1,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.json
        receipt = created.data
        assert receipt["allowed_roles"] == ["worker", "sampler", "report"]
        bindings = await _fetch_all(
            dsn,
            "SELECT role FROM dfc_node_identity_binding WHERE node_id = %s ORDER BY role",
            ("n_report_role",),
        )
        assert [item["role"] for item in bindings] == ["report", "sampler", "worker"]

        # 反向：白名单外角色仍必须 400，不能借新角色扩权。
        rejected = await api.post(
            "/nodes/n_report_role/identities",
            token=admin,
            body={
                "allowed_roles": ["installer"],
                "expected_identity_set_revision": receipt["identity_set_revision"],
            },
            headers={"Idempotency-Key": _key()},
        )
        assert rejected.status == 400, rejected.raw
        assert rejected.err == "common.bad_param", rejected.raw
        assert "角色 installer 不在服务端允许集内" in rejected.raw, rejected.raw

        # report-only 身份（另一节点，避免与已有绑定的替换语义纠缠）：
        # 可以上报运行日志，但不能冒充维护进度上报者（node_operations 只认 worker/sampler）。
        await _seed_node(dsn, "n_report_only")
        report_only = await api.post(
            "/nodes/n_report_only/identities",
            token=admin,
            body={"allowed_roles": ["report"], "expected_identity_set_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert report_only.status == 201, report_only.json
        assert report_only.data["allowed_roles"] == ["report"]

    _run(api_db, monkeypatch, scenario)
