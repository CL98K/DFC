"""契约 §9.14 总线收样侧的集成测试（真实 PostgreSQL + 进程内实时样本仓）。

这条链路的当前口径（docs/design/接口契约.md §9.14 / §4.1）：

1. **不存历史**：`dfc_bus_metric_sample` 已被迁移 0028 DROP。`ingest_broker_observations`
   只做「校验 → 用 `dfc_execution` 权威纠正 workspace → `bus_snapshot.remember(rows)`」，
   `conn` 仅用于只读校验，不 begin / 不 commit / 不 rollback；
2. **`sample_time` 只用服务器收到时间**：`received_at` 按收样节拍（固定 10 秒）向下取整，
   上报的 `resolution` 只作标签保留。若按 60s/1h 取整，样本一进来就已超过 30 秒的 stale
   阈值，「30 秒无新样本才 stale」的口径就不成立；
3. **未知 ≠ 0**：缺 `payload_bytes_total` 时质量降为 `unknown`、原因为
   `payload_bytes_total_missing`，绝不用 0 冒充「零流量」；
4. **归属不信任上报**：`workspace_id` 一律以 `dfc_execution.workspace_id` 为准；
   执行不存在 → `BusIngestRejected`（调用方只记 warning，不影响 202）；
5. 单次上报超过 200 条按 200 截断（记 warning，不整份拒绝）。

样本不再落库，所以断言对象是 `bus_snapshot.remember()` 的返回值、`bus_snapshot.samples()`
与 `bus_snapshot.leg_keys()` 的内容，以及「库里确实没有任何样本行」。
"""

from __future__ import annotations

import inspect
from datetime import datetime, timedelta

import psycopg
import pytest

import dfc.web.routes as web_routes
import support
from dfc.common import timeutil
from dfc.services.system import bus_ingest, bus_snapshot
from dfc.web.handlers.ext import bus as bus_handler

#: 单次上报的样本上限（与 bus_ingest.MAX_REPORT_SAMPLES 对齐，测试里显式断言）
MAX_REPORT_SAMPLES = 200

#: 收样节拍：sample_time 以此取整
SAMPLE_INTERVAL_SECONDS = 10

NODE_ID = "nd_broker"
EXECUTION_ID = "exe_bus"
RESOLUTION = "60s"
LEG_PRODUCER = "producer_broker"
LEG_CONSUMER = "broker_consumer"

IDENTITY = {"principal": "node:nd_broker", "node_id": NODE_ID}


# --------------------------------------------------------------------------- #
# 路由桥接（与 test_bus_api.py 同一手法：Lead 合并后自动跳过）
# --------------------------------------------------------------------------- #
def _install_routes() -> None:
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [
        (pattern, handler)
        for pattern, handler in bus_handler.ROUTES
        if pattern not in existing
    ]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


# --------------------------------------------------------------------------- #
# 基础设施
# --------------------------------------------------------------------------- #
def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _base_seed() -> list[tuple[str, tuple]]:
    """一个执行（exe_bus，属于 ws_test）+ 一台 broker + 一个活动预留。

    `ws_other` 也建出来：上报里故意塞 `workspace_id=ws_other`，用来证明存进去的
    归属是执行行的 `ws_test`，而不是客户端自称的那个空间。
    """
    now = timeutil.utcnow()
    return [
        (
            "INSERT INTO dfc_workspace(id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_other", "另一个空间"),
        ),
        (
            "INSERT INTO dfc_flow(id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_test') ON CONFLICT (id) DO NOTHING",
            ("flw_bus", "总线流程", "ws_test"),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            (NODE_ID, "broker-1", "10.0.0.11"),
        ),
        (
            "INSERT INTO dfc_execution(id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, bus_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'ready')"
            " ON CONFLICT (id) DO NOTHING",
            (
                EXECUTION_ID,
                "flw_bus",
                "v1",
                "run_bus",
                "running",
                "trace-bus",
                "2026-11-20 10:00:00",
                "admin",
                "ws_test",
            ),
        ),
        (
            "INSERT INTO dfc_stage_node_reservation(id, execution_id, stage_id, node_id,"
            " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'active')"
            " ON CONFLICT (id) DO NOTHING",
            ("res_1", EXECUTION_ID, "stg_1", NODE_ID, 1, 1, 1, 1, 268435456),
        ),
        (
            "INSERT INTO dfc_exec_step(execution_id, step_id, name, status, epoch, attempt,"
            " reservation_id, lease_expire) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT DO NOTHING",
            (EXECUTION_ID, "s1", "提取", "running", 1, 0, "res_1", now),
        ),
        (
            "INSERT INTO dfc_exec_chunk(execution_id, step_id, chunk_id, payload_sha256,"
            " trace_id, kind, attempt, epoch, rows, bytes, status, close_reason, created_at)"
            " VALUES (%s, %s, %s, %s, %s, 'DATA', 0, 1, %s, %s, 'committed', 'eof', %s)"
            " ON CONFLICT DO NOTHING",
            (
                EXECUTION_ID,
                "s1",
                "ck_1",
                "a" * 64,
                "trace-bus",
                100,
                4096,
                "2026-11-20 10:01:00",
            ),
        ),
    ]


# --------------------------------------------------------------------------- #
# 上报体（节点侧 wire 形态）
# --------------------------------------------------------------------------- #
def _observation(
    *,
    leg: str,
    window_start: datetime,
    window_end: datetime,
    payload_total: int | None = None,
    resolution: str = RESOLUTION,
    quality: str = "fresh",
    **extra,
) -> dict:
    observation = {
        "resolution": resolution,
        "leg": leg,
        "execution_id": EXECUTION_ID,
        "step_id": "s1",
        "attempt": 0,
        "epoch": 1,
        "edge_id": "e1",
        "partition_id": "__single__",
        "placement_revision": 0,
        "counter_epoch": "1",
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "observed_at": window_end.isoformat(),
        "quality": quality,
    }
    if payload_total is not None:
        observation["payload_bytes_total"] = payload_total
    observation.update(extra)
    return observation


def _report(base: datetime, *, seq: int) -> list[dict]:
    """一次两腿上报：seq=1 是较早窗口，seq=2 是较晚窗口。

    producer 0 → 60000、consumer 0 → 12000，两段各 60 秒 ⇒ 500 / 100 B/s，
    合起来 covered=120 秒（跨两条样本，用来验证速率来自首末差而不是上报值）。
    """
    if seq == 1:
        start, end = base - timedelta(seconds=120), base - timedelta(seconds=60)
    else:
        start, end = base - timedelta(seconds=60), base
    producer_total = 0 if seq == 1 else 60000
    consumer_total = 0 if seq == 1 else 12000
    return [
        _observation(
            leg=LEG_PRODUCER,
            window_start=start,
            window_end=end,
            payload_total=producer_total,
            # 客户端自报的速率/网线流量只是透传，不参与聚合（诱饵值）
            payload_bytes_per_sec=1.0,
            wire_bytes_total=999999,
            rows_total=0 if seq == 1 else 300,
            chunks_total=0 if seq == 1 else 6,
        ),
        _observation(
            leg=LEG_CONSUMER,
            window_start=start,
            window_end=end,
            payload_total=consumer_total,
            wire_bytes_total=999999,
            rows_total=0 if seq == 1 else 120,
            chunks_total=0 if seq == 1 else 3,
            num_pending=5,
            num_ack_pending=2,
            oldest_unacked_age_s=12.5,
        ),
    ]


def _ingest(
    dsn: str,
    *,
    observations,
    received_at: datetime,
    report_seq: int = 1,
    node_id: str = NODE_ID,
) -> int:
    """在调用方事务里跑同步入口（`identity.py` 就是这么用的）。"""
    with psycopg.connect(dsn) as conn:
        written = bus_ingest.ingest_broker_observations(
            conn,
            node_id=node_id,
            identity=IDENTITY,
            report_seq=report_seq,
            payload=observations,
            received_at=received_at,
        )
        conn.commit()
    return written


def _leg_samples(leg: str) -> list[dict]:
    return bus_snapshot.samples(EXECUTION_ID, leg)


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_ingest_writes_into_memory_window_only(api_db):
    """两腿两批 → 4 条进入 ring；库里不留任何样本行（表已被迁移 DROP）。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    # 两次上报必须落在不同的 10 秒桶里，否则同 key 同 sample_time 会被就地替换
    first_at = received_at - timedelta(seconds=60)

    first = _ingest(api_db, observations=_report(received_at, seq=1), received_at=first_at)
    second = _ingest(
        api_db,
        observations=_report(received_at, seq=2),
        received_at=received_at,
        report_seq=2,
    )

    assert (first, second) == (2, 2)
    assert set(bus_snapshot.leg_keys()) == {
        (EXECUTION_ID, LEG_PRODUCER),
        (EXECUTION_ID, LEG_CONSUMER),
    }
    assert len(_leg_samples(LEG_PRODUCER)) == 2
    assert len(_leg_samples(LEG_CONSUMER)) == 2

    # 落库这一点必须彻底断掉：表不存在，且执行/块的既有数据未被写入
    assert _fetch(api_db, "SELECT to_regclass('dfc_bus_metric_sample') AS reg") == [(None,)]
    assert _fetch(api_db, "SELECT count(*) FROM dfc_exec_chunk") == [(1,)]

    # report_seq 用服务端确认过的那一份，不采信 payload 里的自填值
    assert {row["report_seq"] for row in _leg_samples(LEG_PRODUCER)} == {1, 2}
    assert all(row["leg"] == LEG_PRODUCER for row in _leg_samples(LEG_PRODUCER))
    assert all(row["resolution"] == RESOLUTION for row in _leg_samples(LEG_PRODUCER))


def test_ingest_sample_time_is_bucketed_to_ten_seconds(api_db):
    """`sample_time` 按 10 秒节拍取整（不按上报的 60s 取整，否则一进来就 stale）。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()

    _ingest(api_db, observations=_report(received_at, seq=1), received_at=received_at)

    expected = received_at.replace(microsecond=0) - timedelta(
        seconds=received_at.second % SAMPLE_INTERVAL_SECONDS
    )
    for leg in (LEG_PRODUCER, LEG_CONSUMER):
        for row in _leg_samples(leg):
            assert row["sample_time"].tzinfo is not None
            assert row["sample_time"] == expected
            assert row["sample_time"].timestamp() % SAMPLE_INTERVAL_SECONDS == 0
        # 样本一进来就是新鲜的：年龄只有取整损失的那几秒
        assert (received_at - _leg_samples(leg)[-1]["sample_time"]).total_seconds() < 30


def test_ingest_corrects_workspace_from_execution(api_db):
    """上报自称 ws_other，存下来的必须是执行行的 ws_test。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    observations = [
        _observation(
            leg=LEG_PRODUCER,
            window_start=received_at - timedelta(seconds=60),
            window_end=received_at,
            payload_total=100,
            workspace_id="ws_other",
        )
    ]

    written = _ingest(api_db, observations=observations, received_at=received_at)

    assert written == 1
    assert [row["workspace_id"] for row in _leg_samples(LEG_PRODUCER)] == ["ws_test"]


def test_ingest_missing_payload_total_is_unknown_not_zero(api_db):
    """缺累计载荷 → 质量 unknown / 原因 payload_bytes_total_missing，值保持 null。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    observations = [
        _observation(
            leg=LEG_PRODUCER,
            window_start=received_at - timedelta(seconds=60),
            window_end=received_at,
            # 不传 payload_bytes_total，且不让客户端把 quality 说成 fresh
            quality="fresh",
        )
    ]

    written = _ingest(api_db, observations=observations, received_at=received_at)

    assert written == 1
    row = _leg_samples(LEG_PRODUCER)[-1]
    assert row["payload_bytes_total"] is None
    assert row["quality"] == "unknown"
    assert row["quality_reason"] == "payload_bytes_total_missing"
    # 未知不能变成 0：API 侧同样只给 null
    dto = bus_snapshot.leg_dto(LEG_PRODUCER, _leg_samples(LEG_PRODUCER), at=received_at)
    assert dto["quality"] == "unknown"
    assert dto["payload_bytes_total"] is None
    assert dto["bytes_per_sec"] is None


def test_ingest_rejects_unknown_execution(api_db):
    """执行不存在 → BusIngestRejected（调用方只 warning），且一条都不进 ring。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    observations = [
        _observation(
            leg=LEG_PRODUCER,
            window_start=received_at - timedelta(seconds=60),
            window_end=received_at,
            payload_total=1,
            execution_id="exe_nope",
        )
    ]

    with pytest.raises(bus_ingest.BusIngestRejected) as excinfo:
        _ingest(api_db, observations=observations, received_at=received_at)

    assert excinfo.value.field == "execution_id"
    assert "exe_nope" in str(excinfo.value)
    assert bus_snapshot.leg_keys() == []
    assert _fetch(api_db, "SELECT count(*) FROM dfc_exec_chunk") == [(1,)]


def test_ingest_truncates_oversized_report(api_db):
    """单次上报超过上限按 200 条截断（不整份拒绝），ring 仍是每腿一条。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    window_start, window_end = received_at - timedelta(seconds=60), received_at
    oversized = [
        _observation(
            leg=LEG_PRODUCER if index % 2 == 0 else LEG_CONSUMER,
            window_start=window_start,
            window_end=window_end,
            payload_total=index,
        )
        for index in range(250)
    ]

    written = _ingest(api_db, observations=oversized, received_at=received_at)

    assert written == MAX_REPORT_SAMPLES
    # 同一 (execution, leg) 且同一 sample_time → ring 里每腿只留最新一条
    assert len(_leg_samples(LEG_PRODUCER)) == 1
    assert len(_leg_samples(LEG_CONSUMER)) == 1


def test_ingest_rejects_invalid_observation(api_db):
    """非法上报整体拒绝（先全量校验），不静默丢条目。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()
    start = received_at - timedelta(seconds=60)

    with pytest.raises(bus_ingest.BusIngestRejected):
        _ingest(
            api_db,
            observations=[
                _observation(leg="not_a_leg", window_start=start, window_end=received_at,
                             payload_total=1)
            ],
            received_at=received_at,
        )

    with pytest.raises(bus_ingest.BusIngestRejected):
        _ingest(
            api_db,
            observations=[
                _observation(leg=LEG_PRODUCER, window_start=received_at, window_end=start,
                             payload_total=1)
            ],
            received_at=received_at,
        )

    # received_at 必须是带时区的服务器时间（naive 时间会污染样本年龄判定）
    with pytest.raises(ValueError):
        bus_ingest.normalize_broker_observations(
            node_id=NODE_ID,
            identity=IDENTITY,
            report_seq=1,
            payload=[
                _observation(leg=LEG_PRODUCER, window_start=start, window_end=received_at,
                             payload_total=1)
            ],
            received_at=datetime(2026, 11, 20, 10, 0, 0),
        )

    assert bus_snapshot.leg_keys() == []


def test_ingest_signature_keeps_conn(api_db):
    """签名固定：conn 是位置参数，其余五个是 kw-only（identity.py 同事务调用）。"""
    signature = inspect.signature(bus_ingest.ingest_broker_observations)
    parameters = list(signature.parameters.values())

    assert [parameter.name for parameter in parameters] == [
        "conn",
        "node_id",
        "identity",
        "report_seq",
        "payload",
        "received_at",
    ]
    assert parameters[0].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    for parameter in parameters[1:]:
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters[1].default is inspect.Parameter.empty
    assert parameters[2].default is inspect.Parameter.empty  # 必填，None 是显式传值

    # async 入口的存在与签名是 identity.py 依赖的另一半
    async_signature = inspect.signature(bus_ingest.ingest_broker_observations_async)
    assert [parameter.name for parameter in async_signature.parameters.values()] == [
        "conn",
        "node_id",
        "identity",
        "report_seq",
        "payload",
        "received_at",
    ]


def test_ingest_feeds_overview_and_node_drilldown(api_db):
    """收样侧的样本要能原样出现在 §9.14 的两个读接口上（速率来自首末差）。"""
    _seed(api_db, _base_seed())
    bus_snapshot.reset()
    received_at = timeutil.utcnow()

    # 两次上报必须落在不同的 10 秒桶里，否则同 key 同 sample_time 会被就地替换
    first_at = received_at - timedelta(seconds=60)
    _ingest(api_db, observations=_report(received_at, seq=1), received_at=first_at)
    _ingest(
        api_db,
        observations=_report(received_at, seq=2),
        received_at=received_at,
        report_seq=2,
    )

    async def scenario(api):
        token = await api.ready_token()

        overview = await api.get("/bus/overview", token=token)
        assert overview.status == 200, overview.json
        data = overview.data
        assert data["quality"] == "fresh"
        assert data["total"] == 1
        assert data["coverage"] == {"expected_legs": 2, "observed_legs": 2, "stale_legs": 0}

        item = data["items"][0]
        assert item["execution_id"] == EXECUTION_ID
        producer = item["producer_broker"]
        consumer = item["broker_consumer"]
        assert producer["bytes_per_sec"] == 500.0
        assert producer["window_payload_bytes"] == 60000
        assert producer["covered_seconds"] == 120.0
        assert consumer["bytes_per_sec"] == 100.0
        assert consumer["window_payload_bytes"] == 12000
        assert consumer["num_pending"] == 5
        assert consumer["num_ack_pending"] == 2
        assert consumer["oldest_unacked_age_s"] == 12.5
        assert consumer["lag"] == 7

        totals = data["totals"]
        assert totals["produce_bytes_per_s"] == 500.0
        assert totals["consume_bytes_per_s"] == 100.0
        assert totals["num_pending"] == 5
        assert totals["num_ack_pending"] == 2
        assert totals["oldest_unacked_age_s"] == 12.5
        assert totals["blocked_edges"] == 0
        assert totals["logical_blocks"] == 1
        assert totals["logical_bytes"] == 4096

        node = await api.get(f"/nodes/{NODE_ID}/bus", token=token)
        assert node.status == 200, node.json
        node_item = node.data["items"][0]
        # 两腿都是从本节点上报的：逻辑生产端与消费端都在本机，中介方未声明
        assert node_item["roles"] == ["compute_producer", "consumer"]
        assert node_item["producer_broker"]["bytes_per_sec"] == 500.0
        assert node_item["broker_consumer"]["bytes_per_sec"] == 100.0
        assert len(node.data["running_tasks"]) == 1
        assert node.data["running_tasks"][0]["task_id"] == "res_1"

    _run(api_db, scenario)
