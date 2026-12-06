"""独立节点心跳（定稿 83 / 接口契约 §9.13.0）的 HTTP 层集成测试。

为什么要这个文件：`reports` 与「节点还活着」被定稿拆成两条通道——报告链停摆（指标采集卡住、
驱动查询挂住）时心跳仍要推进，且

1. **普通 reports 永不推进 `heartbeat_at`**（`identity._advance_node_sample` 已删该列写入）；
2. 心跳有独立于 `report_seq` 的防重放游标：同序号同内容重放回 200 原回执且**不**刷新任何时间，
   同序号异体 409 `node.report_conflict`，序号回退/boot 已封闭 409 `node.report_out_of_order`；
3. 发送时间与服务器相差 > 60s → 400 `common.bad_param` 且 `data.reason == "clock_skew"`，
   不写游标、不推进心跳；4. 并发同序号只能提交一次（锁序 node → 游标）。

本文件只跑真实 PostgreSQL + 真实 HTTP 服务（`support.running_api`），不 mock 任何一层，
所以上面每条都是端到端事实而不是单元推演。
"""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

import support

from dfc.cli import reporter
from dfc.services.node import heartbeat_wire
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers

#: 只挂本文件需要的路由（与 `test_node_reporter_api.py` 同款：新 pattern 在前，幂等合并）。
DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_identity_handlers.ROUTES)

REGISTER_USER = "ops-heartbeat"
REGISTER_PASSWORD = "Heartbeat-Passw0rd!2026"
INSTALL_DIR = "/opt/dfc/heartbeat"
LINUX_ROOT = "/opt/dfc"

#: 心跳体里出现过的全部字段；回执必须**精确**是这几个业务字段（定稿 83 的闭集）。
RECEIPT_KEYS = {
    "node_id",
    "principal_id",
    "boot_id",
    "heartbeat_seq",
    "received_at",
    "accepted",
}


def _register_body(name: str, ip: str | None = None, **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": name,
        "install_dir": INSTALL_DIR,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    if ip is not None:
        body["ip"] = ip
    body.update(extra)
    return body


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """装上密钥环与允许根（登记因此走真实的加密与路径校验路径，不 mock 它们）。"""
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps([LINUX_ROOT]))
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", raising=False)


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
            await scenario(api)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _register(api: Any, admin: str, name: str, *, ip: str | None = None) -> str:
    created = await api.post(
        "/nodes",
        token=admin,
        body=_register_body(name, ip=ip, os="linux", arch="amd64"),
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    assert created.data["status"] == "pending"
    assert created.data["heartbeat_at"] is None
    return str(created.data["id"])


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    revision = listed.data["identity_set_revision"]
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler", "report"],
            "expected_identity_set_revision": revision,
        },
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    token = created.data["token_once"]
    assert isinstance(token, str) and token
    return token


def _body(boot_id: str, seq: int, *, sent_at: datetime | None = None, **over: Any) -> dict[str, Any]:
    """按闭集构造心跳体；`over` 用于故意造出非法/异常内容。"""
    payload = heartbeat_wire.build_body(
        boot_id=boot_id,
        seq=seq,
        sent_at=sent_at or datetime.now(timezone.utc),
    )
    payload.update(over)
    return payload


async def _post_heartbeat(api: Any, node_id: str, token: str, body: dict[str, Any], **kw: Any):
    return await api.post(
        f"/internal/nodes/{node_id}/heartbeat", token=token, body=body, **kw
    )


def _cursor_rows(dsn: str, node_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=psycopg.rows.dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT last_heartbeat_seq, last_nonce, last_received_at, closed_at"
                " FROM dfc_node_heartbeat_cursor WHERE node_id = %s ORDER BY boot_id",
                (node_id,),
            )
            return list(cur.fetchall())


def _set_status(dsn: str, node_id: str, *, status: str, policy: dict[str, Any] | None) -> None:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE dfc_node SET status = %s, heartbeat_policy = %s, heartbeat_at = NULL"
                " WHERE id = %s",
                (status, json.dumps(policy) if policy is not None else None, node_id),
            )


# --------------------------------------------------------------------------- #
# 1. 首次心跳：202 + 精确回执 + 推进 heartbeat_at
# --------------------------------------------------------------------------- #
def test_heartbeat_accepted_advances_heartbeat_at(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb")
        token = await _issue_token(api, admin, node_id)

        boot = str(uuid.uuid4())
        body = _body(boot, 1)
        accepted = await _post_heartbeat(api, node_id, token, body)
        assert accepted.status == 202, accepted.raw
        receipt = accepted.data
        assert set(receipt) == RECEIPT_KEYS
        assert receipt["node_id"] == node_id
        assert receipt["boot_id"] == boot
        assert receipt["heartbeat_seq"] == 1
        assert receipt["accepted"] is True
        assert isinstance(receipt["principal_id"], str) and receipt["principal_id"]
        # 回执时间用控制面口径（timeutil.fmt），不是 RFC3339
        assert receipt["received_at"].count(":") == 2 and not receipt["received_at"].endswith("Z")

        after = await api.get(f"/nodes/{node_id}", token=admin)
        assert after.status == 200, after.raw
        assert after.data["heartbeat_at"] == receipt["received_at"]
        # 从未建立在线周期（没有 heartbeat_policy 快照）：心跳不得伪造 online
        assert after.data["status"] == "pending"

        rows = _cursor_rows(api_db, node_id)
        assert [r["last_heartbeat_seq"] for r in rows] == [1]
        assert rows[0]["closed_at"] is None

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 重放：200 原回执，且不推进任何时间
# --------------------------------------------------------------------------- #
def test_replay_returns_original_receipt_without_refreshing(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-replay")
        token = await _issue_token(api, admin, node_id)

        body = _body(str(uuid.uuid4()), 1)
        first = await _post_heartbeat(api, node_id, token, body)
        assert first.status == 202, first.raw
        stamped = (await api.get(f"/nodes/{node_id}", token=admin)).data["heartbeat_at"]
        assert stamped is not None

        await asyncio.sleep(1.1)
        second = await _post_heartbeat(api, node_id, token, body)
        assert second.status == 200, second.raw
        assert second.data == first.data  # 逐字回原回执，不另造一份

        again = (await api.get(f"/nodes/{node_id}", token=admin)).data["heartbeat_at"]
        assert again == stamped, "重放不得推进 heartbeat_at（重放延命是定稿要堵的口子）"
        rows = _cursor_rows(api_db, node_id)
        assert len(rows) == 1 and rows[0]["last_heartbeat_seq"] == 1
    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 同序号异体：409 node.report_conflict
# --------------------------------------------------------------------------- #
def test_same_seq_different_body_conflicts(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-conflict")
        token = await _issue_token(api, admin, node_id)

        boot = str(uuid.uuid4())
        first = await _post_heartbeat(api, node_id, token, _body(boot, 1))
        assert first.status == 202, first.raw

        # 同序号、换 nonce（即"同序号不同内容"）
        second = await _post_heartbeat(
            api, node_id, token, _body(boot, 1, nonce=str(uuid.uuid4()))
        )
        assert second.status == 409, second.raw
        assert second.err == "node.report_conflict"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4. 序号回退 / 旧 boot：409 node.report_out_of_order
# --------------------------------------------------------------------------- #
def test_backwards_seq_and_closed_boot_are_out_of_order(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-order")
        token = await _issue_token(api, admin, node_id)

        boot_a = str(uuid.uuid4())
        assert (await _post_heartbeat(api, node_id, token, _body(boot_a, 2))).status == 202

        back = await _post_heartbeat(api, node_id, token, _body(boot_a, 1))
        assert back.status == 409, back.raw
        assert back.err == "node.report_out_of_order"

        # 新 boot 从 1 开始是合法的，并且会封闭旧 boot（tombstone）
        boot_b = str(uuid.uuid4())
        assert (await _post_heartbeat(api, node_id, token, _body(boot_b, 1))).status == 202
        closed = {r["closed_at"] for r in _cursor_rows(api_db, node_id)}
        assert None in closed and len(closed) == 2

        # 旧 boot 不允许复活
        revive = await _post_heartbeat(api, node_id, token, _body(boot_a, 3))
        assert revive.status == 409, revive.raw
        assert revive.err == "node.report_out_of_order"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 时钟偏差：400 common.bad_param + data.reason=clock_skew，不写游标
# --------------------------------------------------------------------------- #
def test_clock_skew_rejected_without_writing_cursor(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-skew")
        token = await _issue_token(api, admin, node_id)

        future = datetime.now(timezone.utc) + timedelta(minutes=5)
        skewed = await _post_heartbeat(
            api, node_id, token, _body(str(uuid.uuid4()), 1, sent_at=future)
        )
        assert skewed.status == 400, skewed.raw
        assert skewed.err == "common.bad_param"
        assert skewed.json["data"] == {"reason": "clock_skew"}

        assert _cursor_rows(api_db, node_id) == []
        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert node["heartbeat_at"] is None

        # 校准后同序号重发是合法的（被拒的请求没有占用序号）
        fixed = await _post_heartbeat(api, node_id, token, _body(str(uuid.uuid4()), 1))
        assert fixed.status == 202, fixed.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. 结构错误 / 身份错误
# --------------------------------------------------------------------------- #
def test_malformed_body_and_identity_failures(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-bad")
        token = await _issue_token(api, admin, node_id)
        boot = str(uuid.uuid4())

        unknown = await _post_heartbeat(api, node_id, token, _body(boot, 1, extra_field=1))
        assert unknown.status == 400, unknown.raw
        assert unknown.err == "common.bad_param"

        bad_version = await _post_heartbeat(
            api, node_id, token, _body(boot, 1, heartbeat_schema_version=2)
        )
        assert bad_version.status == 400, bad_version.raw

        # 非法 nonce：32 位 hex（旧 reporter 的口径）不是 UUIDv4
        legacy_nonce = await _post_heartbeat(
            api, node_id, token, _body(boot, 1, nonce="0" * 32)
        )
        assert legacy_nonce.status == 400, legacy_nonce.raw
        # 结构错误不得带 clock_skew 语义（否则客户端会误以为要改时钟）
        assert legacy_nonce.json["data"] != {"reason": "clock_skew"}

        # key_id 不是该身份的当前代次 → 403 identity.invalid
        wrong_key = await _post_heartbeat(
            api, node_id, token, _body(boot, 1, key_id="not-the-current-key")
        )
        assert wrong_key.status == 403, wrong_key.raw
        assert wrong_key.err == "identity.invalid"

        # 令牌不对 → 401（撤销/无效一律立即拒绝，且绝不入账）
        bad_token = await _post_heartbeat(api, node_id, "not-a-token", _body(boot, 1))
        assert bad_token.status == 401, bad_token.raw
        assert _cursor_rows(api_db, node_id) == []

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 心跳把 lost 拉回 online（有在线周期快照时）
# --------------------------------------------------------------------------- #
def test_heartbeat_restores_lost_node_online(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-revive")
        token = await _issue_token(api, admin, node_id)
        policy = {
            "node_timeout_seconds": 180,
            "heartbeat_interval_seconds": 60,
            "missing_times": 3,
        }
        _set_status(api_db, node_id, status="lost", policy=policy)

        accepted = await _post_heartbeat(api, node_id, token, _body(str(uuid.uuid4()), 1))
        assert accepted.status == 202, accepted.raw

        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert node["status"] == "online"
        assert node["heartbeat_at"] == accepted.data["received_at"]

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 8. 并发同序号：只提交一次
# --------------------------------------------------------------------------- #
def test_concurrent_same_seq_commits_once(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-race")
        token = await _issue_token(api, admin, node_id)

        body = _body(str(uuid.uuid4()), 1)
        first, second = await asyncio.gather(
            _post_heartbeat(api, node_id, token, body),
            _post_heartbeat(api, node_id, token, body),
        )
        assert sorted([first.status, second.status]) == [200, 202], (
            first.status,
            first.raw,
            second.status,
            second.raw,
        )
        rows = _cursor_rows(api_db, node_id)
        assert len(rows) == 1
        assert rows[0]["last_heartbeat_seq"] == 1

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 9. 回归红线：**只用报告**不得推进 heartbeat_at
# --------------------------------------------------------------------------- #
def test_report_alone_does_not_advance_heartbeat_at(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-report-only")
        token = await _issue_token(api, admin, node_id)

        payload = reporter.build_report(
            boot_id=str(uuid.uuid4()), report_seq=1, monotonic_elapsed_ms=1234
        )
        url = reporter.reports_url(api.base_url, node_id)
        code, _receipt = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
        assert code == 202, code

        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        # 采样链照常推进…
        assert node["sampled_at"] is not None
        # …但心跳列一个字节都不许动（§9.13.0「普通 reports 永不推进 heartbeat_at 或续租」）
        assert node["heartbeat_at"] is None

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 10. 报告链断掉时心跳仍要推进（两条通道互不代替）
# --------------------------------------------------------------------------- #
def test_heartbeat_advances_without_any_report(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-hb-only")
        token = await _issue_token(api, admin, node_id)
        boot = str(uuid.uuid4())

        for seq in range(1, 4):
            accepted = await _post_heartbeat(api, node_id, token, _body(boot, seq))
            assert accepted.status == 202, accepted.raw

        node = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert node["heartbeat_at"] is not None
        # 从没有任何报告：采样与容量保持空，心跳不冒充采样
        assert node["sampled_at"] is None
        rows = _cursor_rows(api_db, node_id)
        assert [r["last_heartbeat_seq"] for r in rows] == [3]

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 11. 组件状态 DTO 回报「这一行实际按多少秒判陈旧」
# --------------------------------------------------------------------------- #
_POLICY_90 = {
    "revision": 7,
    "node_period_seconds": 45,
    "task_period_seconds": 30,
    "missing_times": 2,
    "node_timeout_seconds": 90,
    "task_timeout_seconds": 60,
}


def test_components_status_reports_the_frozen_threshold(api_db, monkeypatch) -> None:
    """失联阈值每节点冻结，读侧必须按它判断并在每一项里如实回报，而不是写死 180。"""

    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        narrowed = await _register(api, admin, "node-hb-threshold", ip="10.9.1.11")
        _set_status(api_db, narrowed, status="online", policy=_POLICY_90)

        response = await api.get(f"/nodes/{narrowed}/components/status", token=admin)
        assert response.status == 200, response.raw
        items = response.data["items"]
        assert items, "固定三组件即使没有证据也要占位返回"
        assert {item["stale_threshold_s"] for item in items} == {90}, (
            "冻结快照 node_timeout_seconds=90 必须成为本节点的陈旧阈值"
        )

        # 没有冻结快照的节点（从未上线）按 MAX_AGE_SECONDS 兜底，并与实际判断一致。
        fresh = await _register(api, admin, "node-hb-threshold-default", ip="10.9.1.12")
        defaulted = await api.get(f"/nodes/{fresh}/components/status", token=admin)
        assert defaulted.status == 200, defaulted.raw
        assert {item["stale_threshold_s"] for item in defaulted.data["items"]} == {180}

    _run(api_db, monkeypatch, scenario)
