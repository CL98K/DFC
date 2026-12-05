"""task-182：`GET /executions/{id}/bus` 只以实时快照为数据源的 DTO 回归。

四条断言（对应验收）：
1. 键集 == 契约：§9.5 :1244-1252 的 15 键 ∪ §9.14 :1879 的 7 键 ∪ `last_good`；
   两腿 DTO == §9.14 :1880-1881 的 30 键（**无样本也不许删键**）。
2. 无样本 → `quality=unknown` / `quality_reason=no_samples`，数值一律 `null`（不是 0）。
3. 越界 `series_limit` → 400 `bus.invalid_limit`；历史区间参数 → 400 `common.bad_param`。
4. `broker_observation` 由内存快照 + PG `bus_state` 派生，不再是硬编码 `unavailable`；
   consumer 的积压三项不拿冻结 manifest 冒充观测。

反证（交付报告里有红点记录）：把 `get_bus` 的 `broker_observation` 改回字面量
`"unavailable"`、或让 `_empty_leg` 用 0 起底、或让 consumer 回读 manifest 的
`num_pending`，断言 1/2/4 立刻红。
"""

from __future__ import annotations

from datetime import timedelta

import json
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.system import bus_snapshot
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import exec_ops as exec_ops_handlers
from dfc.web.handlers.ext import exec_view as exec_view_handlers

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(exec_ops_handlers.ROUTES)
    + list(exec_view_handlers.ROUTES)
)

#: 契约 §9.5 :1244-1252 的成功对象键（15 键）
BUS_KEYS = {
    "execution_id",
    "bus_placement",
    "bus_state",
    "bus_manifest",
    "stream",
    "broker_observation",
    "first_seq",
    "last_seq",
    "messages",
    "bytes",
    "max_bytes",
    "water_pct",
    "sampled_at",
    "last_error",
    "consumers",
}

#: 契约 §9.14 :1879 追加的实时快照键（7 键）+ 陈旧时另列的 last_good
SNAPSHOT_KEYS = {
    "snapshot_id",
    "measurement_window",
    "quality",
    "quality_reason",
    "coverage",
    "producer_broker",
    "broker_consumer",
    "last_good",
}

#: 契约 §9.14 :1880-1881 的两腿 DTO 键（30 键）
LEG_KEYS = {
    "leg",
    "placement_revision",
    "counter_epoch",
    "report_seq",
    "sample_time",
    "observed_at",
    "window_start",
    "window_end",
    "payload_bytes_total",
    "rows_total",
    "chunks_total",
    "payload_bytes_per_sec",
    "wire_bytes_total",
    "num_pending",
    "num_ack_pending",
    "oldest_unacked_age_s",
    "quality",
    "quality_reason",
    "pending_messages",
    "lag",
    "window_payload_bytes",
    "window_rows",
    "window_chunks",
    "window_messages",
    "messages_per_sec",
    "covered_seconds",
    "sample_count",
    "expected_samples",
    "missing_samples",
    "bytes_per_sec",
}

#: 契约 §9.5 :1250 consumers 每项键（9 键）
CONSUMER_KEYS = {
    "execution_id",
    "upstream_step_id",
    "downstream_step_id",
    "durable",
    "filter_subject",
    "num_pending",
    "num_ack_pending",
    "lag",
    "last_active",
}

#: 契约 §9.5 :1250 的 broker_observation 四态闭集
OBSERVATIONS = {"present", "missing", "unavailable", "not_queried"}

#: 种子里冻结进 `bus_manifest` 的 consumer：故意带上「积压数字」看服务端会不会照抄
FROZEN_CONSUMER = {
    "upstream_step_id": "st_src",
    "downstream_step_id": "st_sink",
    "durable": "dfc_exec_exe_bus_st_src_st_sink",
    "filter_subject": "dfc.exec.exe_bus.st_src.st_sink",
    "num_pending": 7,
    "num_ack_pending": 3,
    "lag": 10,
    "last_active": "2026-01-01T00:00:00Z",
}

BUS_MANIFEST = {
    "stream": "dfc_stream_bus_dto",
    "max_bytes": 1048576,
    "max_age_s": 1800,
    "consumers": [FROZEN_CONSUMER],
}

BUS_PLACEMENT = {
    "node": "node-01",
    "nats_url": "nats://127.0.0.1:4222",
    "stream": "dfc_stream_bus_dto",
}


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器（与 test_exec_api 同口径：本域 routes 尚未并入 routes.py）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据（执行面没有「创建执行」HTTP 接口，种子直接进库）
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-bus-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _seed_execution(
    dsn: str,
    execution_id: str,
    *,
    owner: str = "admin",
    bus_state: str = "ready",
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total, created_by,"
        " flow_owner, recovery_state, workspace_id, bus_state, bus_manifest, bus_placement,"
        " bus_placement_revision)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_bus",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            20,
            10,
            100,
            1,
            2,
            owner,
            owner,
            "ready",
            support.TEST_WORKSPACE_ID,
            bus_state,
            json.dumps(BUS_MANIFEST),
            json.dumps(BUS_PLACEMENT),
            3,
        ),
    )
    return execution_id


def _sample(execution_id: str, leg: str, *, at, payload_bytes: int, rows: int, chunks: int) -> dict[str, Any]:
    """一条后台采样样本（`bus_snapshot.remember` 的入参形状）。"""
    return {
        "execution_id": execution_id,
        "leg": leg,
        "sample_time": at,
        "observed_at": at,
        "quality": "fresh",
        "counter_epoch": 1,
        "placement_revision": 3,
        "report_seq": 42,
        "payload_bytes_total": payload_bytes,
        "rows_total": rows,
        "chunks_total": chunks,
        "num_pending": 0,
        "num_ack_pending": 0,
    }


# --------------------------------------------------------------------------- #
# 1. 无样本：键集齐全 + 质量 unknown + 数值 null（不是 0）
# --------------------------------------------------------------------------- #
async def _scenario_no_samples(api: support.Api, dsn: str) -> None:
    bus_snapshot.reset()
    execution_id = await _seed_execution(dsn, "exe_bus_none", bus_state="ready")
    admin = await api.ready_token()

    bus = await api.get(f"/executions/{execution_id}/bus", token=admin)
    assert bus.status == 200, bus.raw
    data = bus.data

    # ① 键集 == 契约逐键（15 + 7 + last_good = 23）
    assert set(data) == BUS_KEYS | SNAPSHOT_KEYS, sorted(set(data) ^ (BUS_KEYS | SNAPSHOT_KEYS))
    assert len(data) == 23, sorted(data)

    # ④ 观测态由快照派生：进程内一次都没采过样 → not_queried，不是硬编码 unavailable
    assert data["broker_observation"] in OBSERVATIONS
    assert data["broker_observation"] == "not_queried", data["broker_observation"]
    assert data["last_error"]

    # ② 无样本：质量 unknown，数值一律 null
    assert data["quality"] == "unknown"
    assert data["quality_reason"] == "no_samples"
    assert data["sampled_at"] is None
    assert data["last_good"] is None
    for key in ("first_seq", "last_seq", "messages", "bytes", "water_pct"):
        assert data[key] is None, key
    assert data["max_bytes"] == 1048576  # 冻结拓扑里的已知上限照给

    # 两腿缺样本 → 30 键 null 骨架（键集恒定，未知 ≠ 0）
    for leg_name in (bus_snapshot.PRODUCER_LEG, bus_snapshot.CONSUMER_LEG):
        leg = data["producer_broker" if leg_name == bus_snapshot.PRODUCER_LEG else "broker_consumer"]
        assert set(leg) == LEG_KEYS, sorted(set(leg) ^ LEG_KEYS)
        assert len(leg) == 30
        assert leg["leg"] == leg_name
        assert leg["quality"] == "unknown"
        for key in ("payload_bytes_total", "rows_total", "chunks_total", "num_pending", "num_ack_pending", "lag"):
            assert leg[key] is None, (leg_name, key)
    assert data["coverage"] == {"expected_legs": 2, "observed_legs": 0, "stale_legs": 0}
    assert set(data["measurement_window"]) == {
        "window_start",
        "window_end",
        "covered_seconds",
        "sample_count",
        "expected_samples",
        "missing_samples",
    }
    assert all(value is None for value in data["measurement_window"].values())

    # consumer 身份来自冻结 manifest，但积压三项不许照抄冻结值
    assert len(data["consumers"]) == 1
    consumer = data["consumers"][0]
    assert set(consumer) == CONSUMER_KEYS, sorted(set(consumer) ^ CONSUMER_KEYS)
    assert consumer["durable"] == FROZEN_CONSUMER["durable"]
    assert consumer["filter_subject"] == FROZEN_CONSUMER["filter_subject"]
    assert consumer["num_pending"] is None
    assert consumer["num_ack_pending"] is None
    assert consumer["lag"] is None


# --------------------------------------------------------------------------- #
# 2. 有新鲜样本：观测态 present + 值真的来自快照
# --------------------------------------------------------------------------- #
async def _scenario_with_sample(api: support.Api, dsn: str) -> None:
    bus_snapshot.reset()
    execution_id = await _seed_execution(dsn, "exe_bus_fresh", bus_state="ready")
    now = timeutil.utcnow()
    try:
        accepted = bus_snapshot.remember(
            [
                _sample(execution_id, bus_snapshot.PRODUCER_LEG, at=now - timedelta(seconds=10),
                        payload_bytes=4096, rows=100, chunks=4),
                _sample(execution_id, bus_snapshot.PRODUCER_LEG, at=now,
                        payload_bytes=8192, rows=200, chunks=8),
            ]
        )
        assert accepted == 2

        admin = await api.ready_token()
        bus = await api.get(f"/executions/{execution_id}/bus", token=admin)
        assert bus.status == 200, bus.raw
        data = bus.data

        assert set(data) == BUS_KEYS | SNAPSHOT_KEYS, sorted(set(data) ^ (BUS_KEYS | SNAPSHOT_KEYS))
        assert data["broker_observation"] == "present", data["broker_observation"]
        assert data["last_error"] is None
        assert data["quality"] == "fresh"
        assert data["snapshot_id"]
        assert data["sampled_at"] is not None
        assert data["coverage"] == {"expected_legs": 2, "observed_legs": 1, "stale_legs": 0}
        assert data["last_good"]["sampled_at"] is not None
        assert data["last_good"]["age_seconds"] >= 0

        producer = data["producer_broker"]
        assert set(producer) == LEG_KEYS
        assert producer["payload_bytes_total"] == 8192
        assert producer["rows_total"] == 200
        assert producer["chunks_total"] == 8
        # 窗口值只用同 epoch 首末差，不拿累计冒充窗口
        assert producer["window_payload_bytes"] == 4096
        assert producer["window_rows"] == 100
        # 另一条腿没有样本：null 骨架，不跟着「有样本」变成 0
        assert data["broker_consumer"]["quality"] == "unknown"
        assert data["broker_consumer"]["payload_bytes_total"] is None
    finally:
        bus_snapshot.reset()


# --------------------------------------------------------------------------- #
# 3. query 参数：越界 400 bus.invalid_limit / 历史参数 400 common.bad_param
# --------------------------------------------------------------------------- #
async def _scenario_query_errors(api: support.Api, dsn: str) -> None:
    bus_snapshot.reset()
    execution_id = await _seed_execution(dsn, "exe_bus_params", bus_state="ready")
    admin = await api.ready_token()

    for value in ("0", "201", "-1", "abc"):
        resp = await api.get(f"/executions/{execution_id}/bus?series_limit={value}", token=admin)
        assert resp.status == 400, (value, resp.raw)
        assert resp.err == "bus.invalid_limit", (value, resp.err)
        assert resp.data == {"param": "series_limit", "min": 1, "max": 200}, resp.data

    ok = await api.get(f"/executions/{execution_id}/bus?series_limit=200&page=1&size=50", token=admin)
    assert ok.status == 200, ok.raw

    for name in ("from", "to", "resolution", "window_s", "points_limit"):
        resp = await api.get(f"/executions/{execution_id}/bus?{name}=1", token=admin)
        assert resp.status == 400, (name, resp.raw)
        assert resp.err == "common.bad_param", (name, resp.err)

    bad_page = await api.get(f"/executions/{execution_id}/bus?page=0", token=admin)
    assert bad_page.status == 400, bad_page.raw
    assert bad_page.err == "common.bad_param"


# --------------------------------------------------------------------------- #
# 4. 观测态跟随 PG bus_state（资源已删 → missing），与样本无关
# --------------------------------------------------------------------------- #
async def _scenario_observation_follows_state(api: support.Api, dsn: str) -> None:
    bus_snapshot.reset()
    admin = await api.ready_token()
    for state, expected in (("deleted", "missing"), ("planned", "missing"), ("provisioning", "not_queried")):
        execution_id = await _seed_execution(dsn, f"exe_bus_{state}", bus_state=state)
        bus = await api.get(f"/executions/{execution_id}/bus", token=admin)
        assert bus.status == 200, bus.raw
        assert bus.data["broker_observation"] == expected, (state, bus.data["broker_observation"])
        assert bus.data["broker_observation"] != "unavailable" or expected == "unavailable"


# --------------------------------------------------------------------------- #
def test_bus_dto_without_samples(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_no_samples)


def test_bus_dto_with_fresh_sample(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_with_sample)


def test_bus_dto_query_errors(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_query_errors)


def test_bus_dto_observation_follows_bus_state(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_observation_follows_state)
