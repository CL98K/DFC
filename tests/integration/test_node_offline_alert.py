"""节点失联必须落进告警中心，并在恢复后收口（真实 PostgreSQL）。

用户口径（2026-11-29）：「节点管理的 wsl-ubuntu2004 都失联一天了，你就报警一次？？？」

改动前的行为是：`sweep` 只 `UPDATE dfc_node SET status='lost', last_error=…` 再
`log.warning`，全仓对 `dfc_alert` 零写入；恢复也只有 `lost→online`，没有任何行被收口。
结果是「失联」只能靠运维翻日志，告警中心里永远看不到。

设计依据：`docs/design/数织云DFC架构设计.md:1487-1494` 把 `online→lost` 与
`lost→online` 两条转换都归协调器（`dfc/services/node/coordinator.py`），一致性要求
「同一次故障在告警中心只应有一条未恢复记录，恢复后必须收口」；`dfc_alert` 的
`scope='platform'` 由 `ck_alert_scope`（`dfc/store/migrations/0020_bus_alert_ops.sql:139`）
限定，节点属于平台而非业务空间，因此不带 `workspace_id`。

本文件只测协调器对告警的写/收口，不重复测 `identity.record_report` 的校验（见
`tests/integration/test_node_agent_coordinator.py`）。
"""

from __future__ import annotations

import itertools
import uuid
from datetime import timedelta
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.node import coordinator, heartbeat_ingest, heartbeat_wire
from dfc.store.pg import Database

import support

_IP_SEQ = itertools.count(1)

_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}


# --------------------------------------------------------------------------- #
# 造数与读取
# --------------------------------------------------------------------------- #
def _parse_interval(text: str) -> timedelta:
    value, unit = text.split()
    return timedelta(**{f"{unit}": float(value)})


def _seed_node(dsn: str, node_id: str, *, status: str = "online", heartbeat_at: Any = "181 seconds") -> None:
    heartbeat = (
        timeutil.utcnow() - _parse_interval(heartbeat_at)
        if isinstance(heartbeat_at, str)
        else heartbeat_at
    )
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, heartbeat_at, quota_source, quota_revision,"
            " heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, %s, 1, 0, '2.0.0', %s, %s, 'cpu_default', 0, %s,"
            " '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (
                node_id,
                f"节点-{node_id}",
                f"10.88.{next(_IP_SEQ) // 250}.{next(_IP_SEQ) % 250}",
                status,
                heartbeat,
                heartbeat,
                Jsonb(_POLICY),
            ),
        )


def _seed_identity(dsn: str, node_id: str, principal: str) -> dict[str, Any]:
    """登记节点身份（Bearer 化之后只存 hash）；`record_report` 的游标要挂在它上面。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        created_by = conn.execute("SELECT id FROM dfc_user ORDER BY id LIMIT 1").fetchone()
        assert created_by is not None, "bootstrap 未创建任何用户，api_db 夹具异常"
        conn.execute(
            "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
            " state, created_by, created_at, issuance_method, issuance_path,"
            " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
            " VALUES (%s, %s, %s, %s, 'active', %s, now(), 'POST', %s, %s, %s, %s)",
            (
                principal,
                node_id,
                f"sha256:{uuid.uuid4().hex}{uuid.uuid4().hex}",
                Jsonb(["node"]),
                created_by[0],
                f"/nodes/{node_id}/identities",
                str(uuid.uuid4()),
                uuid.uuid4().hex + uuid.uuid4().hex,
                Jsonb({"node_id": node_id, "principal_id": principal}),
            ),
        )
    return {"principal": principal, "certificate_serial": f"serial-{uuid.uuid4().hex}"}


def _report(*, seq: int = 1, nonce: str = "n-1") -> dict[str, Any]:
    """契约 §9.13 的节点上报体；`collected_at` 取服务器当前时刻，保证 metric_quality=good。"""
    return {
        "report_schema_version": 1,
        "boot_id": "boot-a",
        "report_seq": seq,
        "key_id": "",
        "nonce": nonce,
        "collected_at": timeutil.fmt(timeutil.utcnow()),
        "monotonic_elapsed_ms": 1234,
        "components": {"worker_version": "2.0.0"},
        "capacity": {"cpu_cores": 8, "mem_total_mb": 16384},
    }


async def _sweep(dsn: str) -> coordinator.SweepResult:
    db = Database(dsn, name="node-alert-test", min_size=1, max_size=1)
    await db.open()
    try:
        return await coordinator.sweep(db)
    finally:
        await db.close()


async def _accept(dsn: str, node_id: str, identity: dict[str, Any], payload: dict[str, Any]):
    db = Database(dsn, name="node-alert-test", min_size=1, max_size=1)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await coordinator.accept_report(conn, node_id, identity, payload)
    finally:
        await db.close()


async def _heartbeat(
    dsn: str,
    node_id: str,
    identity: dict[str, Any],
    *,
    seq: int = 1,
    nonce: str = "hb-1",
    boot_id: str = "boot-a",
):
    """独立心跳通道（§9.13.0）：恢复只认它，不认 `reports`。"""
    db = Database(dsn, name="node-alert-test", min_size=1, max_size=1)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await heartbeat_ingest.accept_heartbeat(
                conn,
                node_id,
                identity,
                heartbeat_wire.build_body(boot_id=boot_id, seq=seq, nonce=nonce),
            )
    finally:
        await db.close()


def _alerts(dsn: str, node_id: str) -> list[dict[str, Any]]:
    """该节点全部失联告警行（按 `ts` 升序），同时给出 condition_state 与 resolved 细节。"""
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT id, level, type, title, target, node_id, scope, condition_state,"
            " revision, resolution_reason, resolved_at, last_seen_at, safe_message,"
            " evidence_json, status"
            "  FROM dfc_alert WHERE type = %s AND target = %s ORDER BY ts, id",
            (coordinator.ALERT_TYPE, node_id),
        ).fetchall()
    keys = (
        "id",
        "level",
        "type",
        "title",
        "target",
        "node_id",
        "scope",
        "condition_state",
        "revision",
        "resolution_reason",
        "resolved_at",
        "last_seen_at",
        "safe_message",
        "evidence_json",
        "status",
    )
    return [dict(zip(keys, row)) for row in rows]


def _active(dsn: str, node_id: str) -> list[dict[str, Any]]:
    return [row for row in _alerts(dsn, node_id) if row["condition_state"] == "active"]


def _node_status(dsn: str, node_id: str) -> str:
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT status FROM dfc_node WHERE id = %s", (node_id,)).fetchone()
    assert row is not None
    return str(row[0])


def _age_heartbeat(dsn: str, node_id: str, seconds: int = 181) -> None:
    """把节点心跳直接拨老（模拟「这一轮又没上报」）；绕过 API 是为了只动时间不改状态。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            "UPDATE dfc_node SET heartbeat_at = now() - make_interval(secs => %s) WHERE id = %s",
            (seconds, node_id),
        )


# --------------------------------------------------------------------------- #
# ① 一次失联只落一条 active 告警
# --------------------------------------------------------------------------- #
def test_sweep_raises_a_single_active_alert(api_db: str) -> None:
    """`online` 节点跨过阈值被判失联时，告警中心必须出现**一条**可查的未恢复告警。"""
    node_id = "alert-lost"
    _seed_node(api_db, node_id)

    result = support.run(lambda: _sweep(api_db))

    assert node_id in result.marked_lost
    assert node_id in result.alerted
    assert result.as_event()["alerted"] == [node_id]
    assert _node_status(api_db, node_id) == "lost"

    active = _active(api_db, node_id)
    assert len(active) == 1, f"一次失联应当恰好一条未恢复告警，实际 {len(active)} 条"
    alert = active[0]
    assert alert["type"] == "node.offline"
    assert alert["level"] == "warning"
    assert alert["scope"] == "platform", "节点属于平台，告警不能落成业务空间级"
    assert alert["target"] == node_id
    assert alert["node_id"] == node_id
    assert alert["condition_state"] == "active"
    assert alert["resolution_reason"] is None
    assert alert["resolved_at"] is None
    assert alert["last_seen_at"] is not None
    assert alert["title"] == "节点失联：节点-alert-lost"
    assert alert["safe_message"] == coordinator.LOST_REASON
    assert alert["evidence_json"]["timeout_seconds"] == 180
    assert alert["evidence_json"]["node_id"] == node_id
    # 告警正文只放脱敏事实：不出现 SQL、堆栈与凭据字样。
    assert "dfc_node" not in alert["safe_message"]
    assert "select" not in alert["safe_message"].lower()


# --------------------------------------------------------------------------- #
# ② 已有 active 行时再来一次跃迁 → 续写同一行，不新增
# --------------------------------------------------------------------------- #
def test_second_transition_reuses_the_active_alert(api_db: str) -> None:
    """一次故障一条告警。

    这里造的是**现场真实存在过的脏状态**：节点已被判失联并落了告警，随后有人直接把
    节点改回 `online`（例如受控重新建立在线周期、或历史遗留行），却没有走合格报告，
    于是告警仍是 `active`。此时再次越阈值必须续写那一行（`revision` 前进），而不是
    在旁边再插一条——否则告警中心会被同一台机器的同一次故障刷成多行。
    """
    node_id = "alert-reuse"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    first = _active(api_db, node_id)
    assert len(first) == 1
    first_id = first[0]["id"]
    first_revision = int(first[0]["revision"])

    # 无人走报告路径：直接把节点掰回 online（告警保持 active），再拨老心跳。
    with psycopg.connect(api_db, autocommit=True) as conn:
        conn.execute("UPDATE dfc_node SET status = 'online' WHERE id = %s", (node_id,))
    _age_heartbeat(api_db, node_id)

    result = support.run(lambda: _sweep(api_db))

    assert node_id in result.marked_lost
    active = _active(api_db, node_id)
    assert len(active) == 1, f"同一次故障不得产生第二条未恢复告警，实际 {len(active)} 条"
    assert active[0]["id"] == first_id, "续写应当落在原来那条告警上"
    assert int(active[0]["revision"]) > first_revision, "续写必须推进 revision，便于审计看到重复判定"
    assert len(_alerts(api_db, node_id)) == 1, "不应出现第二条历史行"


# --------------------------------------------------------------------------- #
# ③ 独立心跳恢复 → 告警被收口（只补报告不算恢复，§9.13.0）
# --------------------------------------------------------------------------- #
def test_heartbeat_resolves_the_alert_but_a_report_alone_does_not(api_db: str) -> None:
    node_id = "alert-recover"
    principal = "node-alert-recover"
    _seed_node(api_db, node_id)
    identity = _seed_identity(api_db, node_id, principal)
    support.run(lambda: _sweep(api_db))
    assert len(_active(api_db, node_id)) == 1

    # 定稿 83 的正题：报告不再续租，只补一条合格报告不能把告警收口。
    status, receipt = support.run(
        lambda: _accept(api_db, node_id, identity, _report(seq=1, nonce="recover-1"))
    )
    assert status == 202
    assert receipt["accepted"] is True
    assert len(_active(api_db, node_id)) == 1, "只上报报告不得收口失联告警（§9.13.0）"

    status, receipt = support.run(
        lambda: _heartbeat(api_db, node_id, identity, seq=1, nonce="8f14e45f-ceea-4a1b-9f5c-0d1a2b3c4d5e")
    )

    assert status == 202
    assert receipt["accepted"] is True
    assert _node_status(api_db, node_id) == "online"
    assert _active(api_db, node_id) == [], "恢复后不得留下未恢复告警"
    resolved = _alerts(api_db, node_id)
    assert len(resolved) == 1, "收口是改状态，不是删行或再插一条"
    assert resolved[0]["condition_state"] == "resolved"
    assert resolved[0]["resolution_reason"] == "heartbeat_recovered"
    assert resolved[0]["resolved_at"] is not None
    assert resolved[0]["revision"] >= 1


# --------------------------------------------------------------------------- #
# ④ 再次失联 → 新开一条 active（历史行保持 resolved）
# --------------------------------------------------------------------------- #
def test_second_outage_opens_a_new_alert(api_db: str) -> None:
    node_id = "alert-again"
    principal = "node-alert-again"
    _seed_node(api_db, node_id)
    identity = _seed_identity(api_db, node_id, principal)
    support.run(lambda: _sweep(api_db))
    support.run(lambda: _heartbeat(api_db, node_id, identity, seq=1, nonce="7c9e6679-7425-40de-944b-e07fc1f90ae7"))
    first = _alerts(api_db, node_id)
    assert len(first) == 1 and first[0]["condition_state"] == "resolved"
    first_id = first[0]["id"]

    _age_heartbeat(api_db, node_id)
    result = support.run(lambda: _sweep(api_db))

    assert node_id in result.marked_lost
    rows = _alerts(api_db, node_id)
    assert len(rows) == 2, f"第二次失联应当新开一条告警，实际共 {len(rows)} 条"
    active = _active(api_db, node_id)
    assert len(active) == 1
    assert active[0]["id"] != first_id
    assert {row["condition_state"] for row in rows} == {"resolved", "active"}

# --------------------------------------------------------------------------- #
# ⑤ 告警中心（`GET /api/v1/alerts`）能看到，并在恢复后看到收口
# --------------------------------------------------------------------------- #
def test_alert_center_lists_and_resolves_the_alert(api_db: str) -> None:
    """交付口径的最后一环：不经 psql，用真实 HTTP 从告警中心读。

    直接查表只能证明写进了库；用户看到的是告警中心那一页，所以必须证明
    `GET /api/v1/alerts?node_id=…` 能列出这条 `node.offline`（平台级、warning、
    active），且合格报告恢复之后同一端点读到的是 `resolved`、
    `?condition_state=active` 不再有它——这正是「失联一整天只报一次」的反面：
    一条持续的故障在页面上一行常驻，恢复后自动收口。
    """
    node_id = "alert-center"
    principal = "node-alert-center"
    _seed_node(api_db, node_id)
    identity = _seed_identity(api_db, node_id, principal)
    support.run(lambda: _sweep(api_db))

    async def _scenario() -> None:
        async with support.running_api(api_db) as api:
            admin = await api.ready_token()

            listed = await api.get(f"/alerts?node_id={node_id}", token=admin)
            assert listed.status == 200, listed.raw
            body = listed.data
            assert body["total"] == 1, body
            item = body["items"][0]
            assert item["type"] == "node.offline"
            assert item["condition_state"] == "active"
            assert item["severity"] == "warning", item
            assert item["scope"] == "platform", item
            assert item["node_id"] == node_id, item
            assert item["target"] == node_id, item
            assert item["resolution_reason"] is None, item

            status, receipt = await _heartbeat(
                api_db, node_id, identity, seq=1, nonce="16fd2706-8baf-433b-82eb-8c7fada847da"
            )
            assert status == 202
            assert receipt["accepted"] is True

            active_only = await api.get(
                f"/alerts?node_id={node_id}&condition_state=active", token=admin
            )
            assert active_only.status == 200, active_only.raw
            assert active_only.data["total"] == 0, active_only.data

            after = await api.get(f"/alerts?node_id={node_id}", token=admin)
            assert after.status == 200, after.raw
            assert after.data["total"] == 1, after.data
            closed = after.data["items"][0]
            assert closed["id"] == item["id"], "收口是同一行改状态，不是删了再插"
            assert closed["condition_state"] == "resolved", closed
            assert closed["resolution_reason"] == "heartbeat_recovered", closed
            assert closed["resolved_at"], closed

    support.run(_scenario)
