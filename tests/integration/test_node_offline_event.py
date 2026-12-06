"""自然节点失联的 `node.offline` 条件事件口径（真实 PostgreSQL）。

设计依据（三处一致，任何一处改口径都要同步这里）：

* `docs/design/接口契约.md:1900` —— `type=node.offline` 属 platform/`node_health`，
  `operation_id=null`，`node_health.state=lost|online`，同 `(node_id,type)` 至多一条
  active；**ACK 仅知悉**，只有「当前有效身份的新鲜可信心跳」才 resolve，
  `resolution_reason=heartbeat_recovered`；逻辑删除以 `monitoring_ended` 结束监测，
  不冒称恢复、不清执行保护。
* `docs/design/可观测性.md:178` —— 同一持续段复用 incident，不逐轮创建；维护成功、
  旧身份/boot/seq、迟到旧心跳均不恢复；关闭持续段时保留最后健康事实 `lost`。
* `docs/design/数织云DFC架构设计.md:4312-4329` —— 表约束 `resolution_reason IN
  ('data_resumed','heartbeat_recovered','monitoring_ended')`，且 `node.offline` 只允许
  `heartbeat_recovered`/`monitoring_ended`（`data_resumed` 是旧口径，见差异文档 D-253）。

与 `tests/integration/test_node_offline_alert.py` 的分工：那边测「协调器把失联写进告警
中心并收口」的链路；本文件测 `dfc/services/node/offline.py` 这个事件模块自己的
**状态机边界**（event DTO、持续段去重、ACK/维护/迟到心跳都不恢复、删除终止监测）。
"""

from __future__ import annotations

import itertools
import uuid
from datetime import timedelta
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.node import coordinator, heartbeat_ingest, heartbeat_wire, offline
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
# 造数与读取（与 test_node_offline_alert.py 同款，避免两套夹具漂移）
# --------------------------------------------------------------------------- #
def _seed_node(
    dsn: str,
    node_id: str,
    *,
    status: str = "online",
    heartbeat_seconds_ago: int = 181,
) -> None:
    heartbeat = timeutil.utcnow() - timedelta(seconds=heartbeat_seconds_ago)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, heartbeat_at, quota_source, quota_revision,"
            " heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, %s, 1, 0, '2.0.0', %s, %s, 'cpu_default', 0, %s,"
            " '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (
                node_id,
                f"节点-{node_id}",
                f"10.89.{next(_IP_SEQ) // 250}.{next(_IP_SEQ) % 250}",
                status,
                heartbeat,
                heartbeat,
                Jsonb(_POLICY),
            ),
        )


def _seed_identity(dsn: str, node_id: str, principal: str) -> dict[str, Any]:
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
    db = Database(dsn, name="node-offline-event", min_size=1, max_size=1)
    await db.open()
    try:
        return await coordinator.sweep(db)
    finally:
        await db.close()


async def _resolve(dsn: str, node_id: str) -> tuple[str, ...]:
    db = Database(dsn, name="node-offline-event", min_size=1, max_size=1)
    await db.open()
    try:
        return await offline.resolve(db, node_id, now=timeutil.utcnow())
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
    """独立心跳通道（§9.13.0）；恢复与 `heartbeat_recovered` 证据只由它产生。"""
    db = Database(dsn, name="node-offline-test", min_size=1, max_size=1)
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


async def _accept(dsn: str, node_id: str, identity: dict[str, Any], payload: dict[str, Any]):
    db = Database(dsn, name="node-offline-event", min_size=1, max_size=1)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await coordinator.accept_report(conn, node_id, identity, payload)
    finally:
        await db.close()


_FIELDS = (
    "id",
    "level",
    "type",
    "title",
    "target",
    "node_id",
    "scope",
    "condition_state",
    "status",
    "revision",
    "resolution_reason",
    "resolved_at",
    "last_seen_at",
    "safe_message",
    "evidence_json",
)


def _alerts(dsn: str, node_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT " + ", ".join(_FIELDS) + " FROM dfc_alert"
            " WHERE type = %s AND target = %s ORDER BY ts, id",
            (coordinator.ALERT_TYPE, node_id),
        ).fetchall()
    return [dict(zip(_FIELDS, row)) for row in rows]


def _active(dsn: str, node_id: str) -> list[dict[str, Any]]:
    return [row for row in _alerts(dsn, node_id) if row["condition_state"] == "active"]


def _sql(dsn: str) -> None:  # pragma: no cover - 占位说明，避免误以为是漏实现
    raise AssertionError("本文件不直接改库，除下面显式声明的辅助函数")


def _age_heartbeat(dsn: str, node_id: str, seconds: int) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            "UPDATE dfc_node SET heartbeat_at = now() - make_interval(secs => %s) WHERE id = %s",
            (seconds, node_id),
        )


def _set_node_status(dsn: str, node_id: str, status: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("UPDATE dfc_node SET status = %s WHERE id = %s", (status, node_id))


def _ack_alert(dsn: str, alert_id: str) -> None:
    """ACK 只动 `status`（open→acknowledged），这是「仅知悉」的落地形态。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("UPDATE dfc_alert SET status = 'acknowledged' WHERE id = %s", (alert_id,))


def _soft_delete_node(dsn: str, node_id: str) -> None:
    """按真实删除路径落墓碑（`node.py:1367-1379`）。

    `ck_node_tombstone_not_schedulable` 要求 `deleted_at` 非空时同时
    `scheduling_disabled` 且 `delete_operation_id` 非空、`status<>'online'`；
    `ck_node_tombstone_actor` 要求 `deleted_at`/`deleted_by` 成对；
    `fk_node_delete_operation` 要求该操作属于本节点。所以必须先造一条
    `kind='uninstall'` 的维护操作再落墓碑——这也是生产代码的顺序。
    """
    op_id = f"op-del-{node_id}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        created_by = conn.execute("SELECT id FROM dfc_user ORDER BY id LIMIT 1").fetchone()[0]
        conn.execute(
            "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
            " created_at, expected_control_revision, finished_at, host_identity)"
            " VALUES (%s, %s, 'uninstall', 'succeeded', %s, 1, now(), 1, now(), %s::jsonb)",
            (op_id, node_id, created_by, '{"node_id": "%s"}' % node_id),
        )
        conn.execute(
            "UPDATE dfc_node SET deleted_at = now(), deleted_by = %s,"
            " delete_operation_id = %s, status = 'lost', scheduling_disabled = TRUE"
            " WHERE id = %s",
            (created_by, op_id, node_id),
        )


# --------------------------------------------------------------------------- #
# ① event DTO：platform / node_health / operation_id=null / state=lost
# --------------------------------------------------------------------------- #
def test_node_offline_event_dto(api_db: str) -> None:
    node_id = "off-dto"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))

    rows = _alerts(api_db, node_id)
    assert len(rows) == 1, f"一次失联只应有一条告警，实际 {len(rows)} 条"
    row = rows[0]
    assert row["type"] == "node.offline", row
    assert row["scope"] == "platform", "节点属平台，不得落 workspace 维度"
    assert row["node_id"] == node_id, row
    assert row["condition_state"] == "active", row
    assert row["status"] == "open", "新建告警是 open，ACK 后才 acknowledged"
    assert row["level"] == "warning", row
    evidence = row["evidence_json"]
    if isinstance(evidence, str):
        import json as _json

        evidence = _json.loads(evidence)
    assert evidence["node_id"] == node_id, evidence
    assert evidence["state"] == "lost", f"data.state 必须是 lost，实际 {evidence.get('state')!r}"


# --------------------------------------------------------------------------- #
# ② 同一持续段只一条 active，重复扫描只续 last_seen_at/revision
# --------------------------------------------------------------------------- #
def test_same_outage_segment_reuses_one_incident(api_db: str) -> None:
    node_id = "off-segment"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    first = _active(api_db, node_id)
    assert len(first) == 1
    first_id, first_revision = first[0]["id"], int(first[0]["revision"])

    # 第二轮：心跳仍然过期（节点仍是 lost），协调器不应再判跃迁，但即使续写也必须同行。
    support.run(lambda: _sweep(api_db))
    second = _active(api_db, node_id)
    assert len(second) == 1, f"同一持续段不得新开告警，实际 {len(second)} 条"
    assert second[0]["id"] == first_id, "续写必须落在原来那条告警上"
    assert int(second[0]["revision"]) >= first_revision, "续写只能推进 revision"
    assert len(_alerts(api_db, node_id)) == 1, "不应出现第二条历史行"


# --------------------------------------------------------------------------- #
# ③ ACK 仅知悉，不恢复条件
# --------------------------------------------------------------------------- #
def test_ack_does_not_resolve_condition(api_db: str) -> None:
    node_id = "off-ack"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    active = _active(api_db, node_id)
    assert len(active) == 1
    _ack_alert(api_db, active[0]["id"])

    resolved = support.run(lambda: _resolve(api_db, node_id))
    assert resolved == (), f"ACK 不得收口任何告警，实际收口了 {resolved}"
    row = _alerts(api_db, node_id)[0]
    assert row["condition_state"] == "active", "ACK 后条件仍是 active"
    assert row["status"] == "acknowledged", "status 只表示知悉状态"
    assert row["resolution_reason"] is None, row


# --------------------------------------------------------------------------- #
# ④ 维护/授权下线（draining）不算恢复
# --------------------------------------------------------------------------- #
def test_draining_status_does_not_resolve(api_db: str) -> None:
    node_id = "off-draining"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    assert len(_active(api_db, node_id)) == 1

    _set_node_status(api_db, node_id, "draining")
    resolved = support.run(lambda: _resolve(api_db, node_id))
    assert resolved == (), "draining 是授权下线，不是心跳恢复，不得收口告警"
    assert _alerts(api_db, node_id)[0]["condition_state"] == "active"


# --------------------------------------------------------------------------- #
# ⑤ 迟到旧心跳不恢复（比失联判定还旧）
# --------------------------------------------------------------------------- #
def test_stale_heartbeat_does_not_resolve(api_db: str) -> None:
    node_id = "off-stale"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    assert len(_active(api_db, node_id)) == 1

    # 节点被拉回 online，但心跳时间比告警的 last_seen_at 还早 → 迟到补报，不得恢复。
    _set_node_status(api_db, node_id, "online")
    _age_heartbeat(api_db, node_id, 3600)
    resolved = support.run(lambda: _resolve(api_db, node_id))
    assert resolved == (), "迟到旧心跳不得收口告警"
    assert _alerts(api_db, node_id)[0]["condition_state"] == "active"


# --------------------------------------------------------------------------- #
# ⑥ 新鲜可信心跳恢复 → heartbeat_recovered + data.state=online
# --------------------------------------------------------------------------- #
def test_fresh_heartbeat_resolves_with_heartbeat_recovered(api_db: str) -> None:
    node_id = "off-recover"
    principal = "node-off-recover"
    _seed_node(api_db, node_id)
    identity = _seed_identity(api_db, node_id, principal)
    support.run(lambda: _sweep(api_db))
    assert len(_active(api_db, node_id)) == 1

    # 只补一条合格报告不算恢复：§9.13.0 规定 reports 永不续租。
    status, receipt = support.run(
        lambda: _accept(api_db, node_id, identity, _report(seq=1, nonce="recover-1"))
    )
    assert status == 202, receipt
    assert receipt["accepted"] is True
    assert len(_active(api_db, node_id)) == 1, "只上报报告不得收口失联告警（§9.13.0）"

    status, receipt = support.run(
        lambda: _heartbeat(api_db, node_id, identity, seq=1, nonce="a3f1c2d4-1111-4c2b-9a77-2b8f5c6d7e8f")
    )
    assert status == 202, receipt
    assert receipt["accepted"] is True

    rows = _alerts(api_db, node_id)
    assert len(rows) == 1, "收口是同行改状态，不是删行或再插一条"
    assert rows[0]["condition_state"] == "resolved", rows[0]
    assert rows[0]["resolution_reason"] == "heartbeat_recovered", rows[0]
    assert rows[0]["resolved_at"] is not None
    evidence = rows[0]["evidence_json"]
    if isinstance(evidence, str):
        import json as _json

        evidence = _json.loads(evidence)
    assert evidence.get("state") == "online", (
        "恢复时 data.state 应写成 online（node_health.state=online），"
        f"实际 {evidence.get('state')!r}"
    )


# --------------------------------------------------------------------------- #
# ⑦ 逻辑删除 → monitoring_ended，证据保持 lost，不冒充在线
# --------------------------------------------------------------------------- #
def test_logical_delete_ends_monitoring_and_keeps_lost(api_db: str) -> None:
    node_id = "off-deleted"
    _seed_node(api_db, node_id)
    support.run(lambda: _sweep(api_db))
    assert len(_active(api_db, node_id)) == 1

    _soft_delete_node(api_db, node_id)
    resolved = support.run(lambda: _resolve(api_db, node_id))
    assert len(resolved) == 1, f"删除应终止监测并收口，实际 {resolved}"

    row = _alerts(api_db, node_id)[0]
    assert row["condition_state"] == "resolved", row
    assert row["resolution_reason"] == "monitoring_ended", row
    assert row["resolved_at"] is not None
    evidence = row["evidence_json"]
    if isinstance(evidence, str):
        import json as _json

        evidence = _json.loads(evidence)
    assert evidence.get("state") == "lost", (
        "终止监测保留最后健康事实 lost，不得写 online 或显示为恢复，"
        f"实际 {evidence.get('state')!r}"
    )
