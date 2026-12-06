"""`dfc-node` 报告接收与状态协调的集成用例（真实 PostgreSQL）。

设计口径（`docs/design/数织云DFC架构设计.md`）：

- `:1415`：`dfc-node` 是控制面单实例「报告接收与状态协调服务，**不是节点守护进程**」，
  不探测端口、不扫描主机、不采集本机进程；
- `:1424-1428` 与 `接口契约 §9.13.0`（定稿 83）：报告推进采样时间与状态，**但
  `heartbeat_at` 只由独立心跳通道推进**——「普通 reports 永不推进 `heartbeat_at` 或
  续租」；时钟偏差 >60 s 的报告只确认防重放游标，绝不续活；页面/WS/总线采样/扫描
  都不续活；
- `:1487-1494`：状态转换 `pending→online`（首次合格报告）、`online→lost`（距最后有效
  心跳满 180 秒）、`lost→online`（独立有效心跳恢复）；
- `:1054-1063`（心跳与失联）：心跳周期 60 s、失联阈值 180 s；判据是「PG 中最后有效心跳
  至今年龄 ≥ 180 s」，**不是**扫描缺失次数，另计 0—10 s 扫描延迟；
- `:1430`：进程列表只在首次注册、排空或授权诊断时按需报告。

本文件只测协调器（`dfc/services/node/coordinator.py`）与它复用的上报接收
（`dfc/services/node/identity.py:record_report`）的合成行为；CLI 侧见
`tests/integration/test_runtime_cli.py`。
"""

from __future__ import annotations

import itertools
import uuid
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.node import coordinator
from dfc.store.pg import Database

import support

_IP_SEQ = itertools.count(1)

#: 节点心跳策略快照（架构 `:3696` 的六键闭合结构；60 s × 缺 3 次 = 180 s）。
#: 迁移 0030 之后每个上线的节点都必须带它，否则协调器既不能判活也不能判死。
_POLICY: dict[str, int] = {
    "revision": 1,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}



# --------------------------------------------------------------------------- #
# 夹具与造数
# --------------------------------------------------------------------------- #
def _seed_node(
    dsn: str,
    node_id: str,
    *,
    status: str = "pending",
    heartbeat_at: Any = None,
    registered_at: Any = None,
    quota: int = 1,
    quota_source: str = "cpu_default",
    quota_revision: int = 0,
    last_error: str | None = None,
    heartbeat_policy: Any = _POLICY,
) -> None:
    """登记一个节点行；`heartbeat_at` 传 `datetime` 或 `"180 seconds"` 形式的相对量。

    只写 `_advance_node_sample` 与 `sweep` 会读写的列，其余走表默认值——
    默认值里 `quota=1 / quota_source='cpu_default' / quota_revision=0` 正是
    「配额还没被首个合格报告初始化」的初始态。

    `heartbeat_policy` 默认写设计默认快照；传 `None` 可造「无快照」的故障态，
    用于验证协调器对无快照节点既不判活也不判死（架构 `:3696`）。
    """
    if isinstance(heartbeat_at, str):
        heartbeat = timeutil.utcnow() - _parse_interval(heartbeat_at)
    else:
        heartbeat = heartbeat_at
    if isinstance(registered_at, str):
        registered = timeutil.utcnow() - _parse_interval(registered_at)
    else:
        registered = registered_at or heartbeat or timeutil.utcnow()
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, heartbeat_at, quota_source, quota_revision, last_error,"
            " heartbeat_policy, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, %s, %s, 0, '2.0.0', %s, %s, %s, %s, %s, %s, '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (
                node_id,
                node_id,
                f"10.77.{next(_IP_SEQ) // 250}.{next(_IP_SEQ) % 250}",
                status,
                quota,
                registered,
                heartbeat,
                quota_source,
                quota_revision,
                last_error,
                Jsonb(heartbeat_policy) if heartbeat_policy is not None else None,
            ),
        )


def _parse_interval(text: str) -> timedelta:
    value, unit = text.split()
    return timedelta(**{f"{unit}": float(value)})


def _seed_identity(dsn: str, node_id: str, principal: str) -> dict[str, Any]:
    """登记节点身份（迁移 0028 的 Bearer 结构：只存 hash，不存可恢复令牌）。

    `dfc_node_report_cursor.principal` 有指向本表的外键，`record_report` 的防重放游标
    必须挂在一条真实身份上，所以每条用例都先造身份再上报。
    """
    secret_serial = f"serial-{uuid.uuid4().hex}"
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
    # `record_report` 用 `certificate_serial` 校验上报里的 `key_id` 代次；Bearer 化之后
    # 该键的语义是「身份当前代次」，这里用一条不出现于上报的占位值（上报 key_id 置空即可）。
    return {"principal": principal, "certificate_serial": secret_serial}


def _report(
    *,
    boot_id: str = "boot-a",
    seq: int = 1,
    collected_at: str | None = None,
    nonce: str = "n-1",
    key_id: str = "",
    capacity: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    """契约 §9.13 的节点上报体（不含任何被禁止的字段名）。"""
    body: dict[str, Any] = {
        "report_schema_version": 1,
        "boot_id": boot_id,
        "report_seq": seq,
        "key_id": key_id,
        "nonce": nonce,
        "collected_at": collected_at or timeutil.fmt(timeutil.utcnow()),
        "monotonic_elapsed_ms": 1234,
        "components": {"worker_version": "2.0.0"},
        "capacity": capacity if capacity is not None else {"cpu_cores": 8, "mem_total_mb": 16384},
    }
    body.update(extra)
    return body


async def _accept(
    dsn: str,
    node_id: str,
    identity: dict[str, Any],
    payload: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    db = Database(dsn, name="node-coordinator-test", min_size=1, max_size=1)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await coordinator.accept_report(conn, node_id, identity, payload)
    finally:
        await db.close()


async def _sweep(dsn: str, **kwargs: Any) -> coordinator.SweepResult:
    db = Database(dsn, name="node-coordinator-test", min_size=1, max_size=1)
    await db.open()
    try:
        return await coordinator.sweep(db, **kwargs)
    finally:
        await db.close()


def _node(dsn: str, node_id: str) -> dict[str, Any]:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT id, status, heartbeat_at, quota, quota_source, quota_revision,"
            " last_error, cpu_logical_cores, sampled_at FROM dfc_node WHERE id = %s",
            (node_id,),
        ).fetchone()
    assert row is not None, f"节点 {node_id} 不存在"
    keys = (
        "id",
        "status",
        "heartbeat_at",
        "quota",
        "quota_source",
        "quota_revision",
        "last_error",
        "cpu_logical_cores",
        "sampled_at",
    )
    return dict(zip(keys, row))


def _age(dsn: str, node_id: str) -> float:
    """`heartbeat_at` 至今的秒数（用服务端 now()，避免本机与 PG 时钟差）。"""
    with psycopg.connect(dsn) as conn:
        return float(
            conn.execute(
                "SELECT EXTRACT(EPOCH FROM (now() - heartbeat_at)) FROM dfc_node WHERE id = %s",
                (node_id,),
            ).fetchone()[0]
        )


# --------------------------------------------------------------------------- #
# ① 合格报告：pending → online；heartbeat_at 不推进（§9.13.0）
# --------------------------------------------------------------------------- #
def test_good_report_promotes_pending_without_advancing_heartbeat(api_db: str) -> None:
    """合格报告把 `pending` 拉成 `online` 并写采样；心跳列留给独立心跳通道（§9.13.0）。"""
    _seed_node(api_db, "coord-pending")
    identity = _seed_identity(api_db, "coord-pending", "node-coord-pending")
    before = _node(api_db, "coord-pending")
    assert before["status"] == "pending"
    assert before["heartbeat_at"] is None

    status, receipt = support.run(lambda: _accept(api_db, "coord-pending", identity, _report(seq=1)))

    assert status == 202
    assert receipt["accepted"] is True
    assert receipt["metric_quality"] == "good"
    assert receipt["quality_reason"] is None
    after = _node(api_db, "coord-pending")
    assert after["status"] == "online", "首个合格报告必须把 pending 节点拉成 online（:1487-1494）"
    assert after["heartbeat_at"] is None, (
        "报告不得推进 heartbeat_at（接口契约 §9.13.0「普通 reports 永不推进 heartbeat_at 或续租」）"
    )
    assert after["sampled_at"] is not None
    assert after["cpu_logical_cores"] == 8
    # 首个合格报告按 cpu_cores 初始化配额一次（quota_source=cpu_default、revision=0 → 写入）
    assert after["quota"] == 8
    assert after["quota_revision"] == 1


# --------------------------------------------------------------------------- #
# ② 非 good 的报告：不推进 heartbeat_at，也不初始化配额
# --------------------------------------------------------------------------- #
def test_clock_skewed_report_does_not_advance_heartbeat_or_quota(api_db: str) -> None:
    """客户端时间与服务器差 300 s（>60 s）→ `metric_quality=unknown/clock_skew`。

    报告本身合法（验收 + 推进防重放游标），但绝不能用自报时间续活（:1426、:1428），
    也不能顺手把配额初始化掉——否则「时钟坏掉的节点」会获得调度容量。
    """
    _seed_node(api_db, "coord-skew")
    identity = _seed_identity(api_db, "coord-skew", "node-coord-skew")
    skewed = timeutil.fmt(timeutil.utcnow() - timedelta(seconds=300))

    status, receipt = support.run(
        lambda: _accept(api_db, "coord-skew", identity, _report(seq=1, collected_at=skewed))
    )

    assert status == 202
    assert receipt["accepted"] is True
    assert receipt["metric_quality"] == "unknown"
    assert receipt["quality_reason"] == "clock_skew"
    node = _node(api_db, "coord-skew")
    assert node["heartbeat_at"] is None, "时钟偏差报告不得推进 heartbeat_at"
    assert node["sampled_at"] is None
    assert node["status"] == "pending", "时钟偏差报告不得把节点拉成 online"
    assert node["quota"] == 1, "时钟偏差报告不得初始化配额"
    assert node["quota_revision"] == 0
    assert node["cpu_logical_cores"] is None


# --------------------------------------------------------------------------- #
# ③ online 节点心跳年龄超 180 s → sweep 置 lost
# --------------------------------------------------------------------------- #
def test_sweep_marks_online_node_lost_past_threshold(api_db: str) -> None:
    _seed_node(api_db, "coord-stale", status="online", heartbeat_at="181 seconds")

    result = support.run(lambda: _sweep(api_db))

    assert "coord-stale" in result.marked_lost
    assert result.stale == 1
    node = _node(api_db, "coord-stale")
    assert node["status"] == "lost"
    assert node["last_error"] == coordinator.LOST_REASON
    assert _age(api_db, "coord-stale") >= coordinator.NODE_HEARTBEAT_TIMEOUT_SECONDS


def test_sweep_marks_node_lost_exactly_at_threshold(api_db: str) -> None:
    """「满 180 秒」= `>=`：恰好 180 s 就判失联，不多等一轮扫描。"""
    _seed_node(api_db, "coord-exactly", status="online", heartbeat_at=timeutil.utcnow() - timedelta(seconds=180))
    result = support.run(lambda: _sweep(api_db))
    assert "coord-exactly" in result.marked_lost
    assert _node(api_db, "coord-exactly")["status"] == "lost"


# --------------------------------------------------------------------------- #
# ④ 未超阈值的节点不被 sweep（也不碰 pending / draining / lost）
# --------------------------------------------------------------------------- #
def test_sweep_keeps_nodes_under_threshold(api_db: str) -> None:
    _seed_node(api_db, "coord-fresh", status="online", heartbeat_at="60 seconds")
    _seed_node(api_db, "coord-near", status="online", heartbeat_at="179 seconds")
    _seed_node(api_db, "coord-pending-old", status="pending", registered_at="3600 seconds")
    _seed_node(api_db, "coord-draining-old", status="draining", heartbeat_at="3600 seconds")
    _seed_node(api_db, "coord-already-lost", status="lost", heartbeat_at="3600 seconds")

    result = support.run(lambda: _sweep(api_db))

    assert result.marked_lost == (), "未超阈值 / 非 online 的节点都不得被判失联"
    assert result.stale == 0
    assert _node(api_db, "coord-fresh")["status"] == "online"
    assert _node(api_db, "coord-near")["status"] == "online"
    # pending 从未接入、draining 是授权下线：合并进 lost 就分不清「从未接入」和「失联」（:1432）
    assert _node(api_db, "coord-pending-old")["status"] == "pending"
    assert _node(api_db, "coord-draining-old")["status"] == "draining"
    assert _node(api_db, "coord-already-lost")["status"] == "lost"
    assert result.online == 2


# --------------------------------------------------------------------------- #
# ⑤ lost 节点收到合格报告 → 恢复 online
# --------------------------------------------------------------------------- #
def test_good_report_restores_lost_node_online(api_db: str) -> None:
    _seed_node(
        api_db,
        "coord-revive",
        status="lost",
        heartbeat_at="300 seconds",
        last_error=coordinator.LOST_REASON,
        quota=4,
        quota_revision=1,
    )
    identity = _seed_identity(api_db, "coord-revive", "node-coord-revive")

    status, receipt = support.run(lambda: _accept(api_db, "coord-revive", identity, _report(seq=1)))

    assert status == 202
    assert receipt["metric_quality"] == "good"
    node = _node(api_db, "coord-revive")
    assert node["status"] == "online", "合格报告必须把失联节点拉回 online（:1494）"
    assert node["last_error"] is None
    assert _age(api_db, "coord-revive") >= 300, (
        "报告不得续活心跳：独立心跳断掉后该节点必须仍在 300 s 年龄上（§9.13.0）"
    )


def test_clock_skewed_report_does_not_restore_lost_node(api_db: str) -> None:
    _seed_node(api_db, "coord-lost-skew", status="lost", heartbeat_at="300 seconds", last_error="旧原因")
    identity = _seed_identity(api_db, "coord-lost-skew", "node-coord-lost-skew")
    skewed = timeutil.fmt(timeutil.utcnow() - timedelta(seconds=600))

    status, receipt = support.run(
        lambda: _accept(api_db, "coord-lost-skew", identity, _report(seq=1, collected_at=skewed))
    )

    assert status == 202
    assert receipt["metric_quality"] == "unknown"
    node = _node(api_db, "coord-lost-skew")
    assert node["status"] == "lost", "时间不可信的报告不得续活失联节点"
    assert node["last_error"] == "旧原因", "未恢复的节点保留原 last_error"


# --------------------------------------------------------------------------- #
# ⑥ report_seq：幂等重放 200、内容冲突 409、序号回退 409、旧 boot 不可复活
# --------------------------------------------------------------------------- #
def test_duplicate_report_sequence_is_idempotent_without_advancing_heartbeat(api_db: str) -> None:
    _seed_node(api_db, "coord-dup", status="online", heartbeat_at="120 seconds", quota=8, quota_revision=1)
    identity = _seed_identity(api_db, "coord-dup", "node-coord-dup")
    payload = _report(seq=5)

    first_status, first_receipt = support.run(lambda: _accept(api_db, "coord-dup", identity, payload))
    assert first_status == 202
    heartbeat_after_first = _node(api_db, "coord-dup")["heartbeat_at"]
    assert heartbeat_after_first is not None

    # 同 seq 同内容 → 200 幂等重放，原 receipt 原样返回，且**不推进** heartbeat_at（:1428）
    replay_status, replay_receipt = support.run(lambda: _accept(api_db, "coord-dup", identity, payload))
    assert replay_status == 200
    assert replay_receipt == first_receipt
    assert _node(api_db, "coord-dup")["heartbeat_at"] == heartbeat_after_first


def test_report_sequence_conflict_and_out_of_order_are_rejected(api_db: str) -> None:
    _seed_node(api_db, "coord-seq", status="online", heartbeat_at="30 seconds", quota=8, quota_revision=1)
    identity = _seed_identity(api_db, "coord-seq", "node-coord-seq")
    support.run(lambda: _accept(api_db, "coord-seq", identity, _report(seq=10)))
    heartbeat = _node(api_db, "coord-seq")["heartbeat_at"]

    # 同 seq 不同内容 → 409 node.report_conflict
    with pytest.raises(ApiError) as conflict:
        support.run(lambda: _accept(api_db, "coord-seq", identity, _report(seq=10, nonce="n-other")))
    assert conflict.value.err == "node.report_conflict"
    assert conflict.value.http_status == 409

    # 序号回退 → 409 node.report_out_of_order
    with pytest.raises(ApiError) as out_of_order:
        support.run(lambda: _accept(api_db, "coord-seq", identity, _report(seq=9, nonce="n-9")))
    assert out_of_order.value.err == "node.report_out_of_order"
    assert out_of_order.value.http_status == 409

    assert _node(api_db, "coord-seq")["heartbeat_at"] == heartbeat, "被拒的报告不得改动任何存活证据"


def test_reports_from_a_closed_boot_are_rejected(api_db: str) -> None:
    """新 boot 上报会封闭旧 boot 的游标；旧 boot 再上报必须 409，不能复活旧进程。"""
    _seed_node(api_db, "coord-boot", status="online", heartbeat_at="30 seconds", quota=8, quota_revision=1)
    identity = _seed_identity(api_db, "coord-boot", "node-coord-boot")

    assert support.run(
        lambda: _accept(api_db, "coord-boot", identity, _report(boot_id="boot-old", seq=1))
    )[0] == 202
    assert support.run(
        lambda: _accept(api_db, "coord-boot", identity, _report(boot_id="boot-new", seq=1))
    )[0] == 202

    with pytest.raises(ApiError) as rejected:
        support.run(lambda: _accept(api_db, "coord-boot", identity, _report(boot_id="boot-old", seq=2)))
    assert rejected.value.err == "node.report_out_of_order"
    with psycopg.connect(api_db) as conn:
        closed = conn.execute(
            "SELECT count(*) FROM dfc_node_report_cursor WHERE node_id = %s AND closed_at IS NOT NULL",
            ("coord-boot",),
        ).fetchone()[0]
    assert closed == 1, "同一 (node, principal) 只允许一个打开的游标"


# --------------------------------------------------------------------------- #
# ⑦ sweep 的 updated / skipped 计数
# --------------------------------------------------------------------------- #
def test_sweep_reports_updated_and_skipped_counts(api_db: str) -> None:
    """`updated` = 本轮真的被判失联的行数，`skipped` = 纳入统计但未转换的行数。"""
    _seed_node(api_db, "coord-cnt-lost-a", status="online", heartbeat_at="600 seconds")
    _seed_node(api_db, "coord-cnt-lost-b", status="online", heartbeat_at="200 seconds")
    _seed_node(api_db, "coord-cnt-alive", status="online", heartbeat_at="5 seconds")
    _seed_node(api_db, "coord-cnt-pending", status="pending", registered_at="5 seconds")
    _seed_node(api_db, "coord-cnt-draining", status="draining", heartbeat_at="5 seconds")

    result = support.run(lambda: _sweep(api_db))
    event = result.as_event()

    assert result.updated == 2
    assert result.skipped == 3
    assert event["updated"] == 2
    assert event["skipped"] == 3
    assert event["nodes"] == 5
    assert event["stale"] == 2
    assert event["online"] == 1
    assert event["by_status"] == {"lost": 2, "online": 1, "pending": 1, "draining": 1}

    # 第二轮：没有新的超时节点 → updated=0、skipped 全部
    again = support.run(lambda: _sweep(api_db)).as_event()
    assert again["updated"] == 0
    assert again["skipped"] == 5


def test_scan_interval_validator_caps_sweep_period() -> None:
    """扫描周期必须在 (0, 10] 秒内，否则兑现不了「满 180 s 后 0—10 s 内发现」（:1054-1063）。"""
    assert coordinator.validate_scan_interval(10) == 10.0
    assert coordinator.validate_scan_interval(0.5) == 0.5
    for bad in (0, -1, 10.5, 60):
        with pytest.raises(ValueError):
            coordinator.validate_scan_interval(bad)
