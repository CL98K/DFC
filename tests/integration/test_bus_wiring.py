"""D1 定向用例：生产执行面接数据总线（`docs/impl/文档与实现差异.md` §9.42 / §9.44 第 1 条）。

覆盖四件事，每件都对应任务的一项验收：

1. `DFC_BUS=local` 时 `build_bus()` 拿到真 `LocalBus`，发布/消费之后 reporter 侧
   `dfc.cli.bus_samples.collect()` 采到**发布腿 + 消费腿**真实样本（条数/字节/行数来自
   盘上日志头，不是补 0）；
2. 这两条样本经服务端 `bus_ingest` 进快照后，`GET /bus/overview` 的
   `coverage.observed_legs > 0`（`dfc/services/system/bus.py:463/495`）；
3. 生产角色拿不到总线时 fail-closed：未显式设置 `DFC_BUS` → `bus_kind(require=True)`
   抛 `bus_not_configured`，`StepRunner(require_bus=True, bus=None)` 记
   `fail_kind="bus_not_configured"`，**不退回**「落库即已发布」；
4. 发送链顺序与崩溃恢复点（`dfc/runtime/step/runner.py:860-884`）：
   PREPARED → 实际 PubAck → PG 确认 → checkpoint；PG 确认失败抛 `bus_gap` 且不推进
   checkpoint；PubAck 丢失（`detail["outcome"] == "unknown"`）只发一次、不重放；
5. 真 broker（`DFC_NATS_URL` 可达才跑）：同一 payload 同一 headers 重投拿到**同一条**
   消息（`Nats-Msg-Id` 去重合并），即「重投用同 msg_id」。

约定：本文件不假设 `DFC_BUS` 已被外部设置，需要总线的用例自己 `monkeypatch.setenv`。
"""

from __future__ import annotations

import os
import socket
from urllib.parse import urlsplit

import psycopg
import pytest

from dfc.cli import bus_samples
from dfc.common import timeutil
from dfc.runtime.connectors.base import Chunk
from dfc.runtime.step import runner as runner_mod
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan
from dfc.runtime.step.runner import STEP_FAILED, StepRunner
from dfc.runtime.transport import factory as bus_factory
from dfc.runtime.transport.factory import bus_configured, build_bus, bus_kind
from dfc.runtime.transport.protocol import (
    TransportError,
    stream_name,
    subject_for,
)
from dfc.services.system import bus_ingest

import support
import test_bus_ingest as bus_ingest_tests

EXECUTION_ID = "exe_wire"
STEP_ID = "s1"
EDGE_ID = "out"
NODE_ID = "nd_wire"
GROUP = "dfc_s1_out"
RESOLUTION = "10s"


# --------------------------------------------------------------------------- #
# 填充物
# --------------------------------------------------------------------------- #
class _StubDb:
    """只验证「链序」的用例里，`StepRunner` 的 db 只要不为 None。

    `confirm_source_chunk` 返回 False 时 runner 会再查一次账本状态（R13：区分「已经确认过」
    与「根本没 prepare 过」），所以这里要给一个「账本里没有这一行」的答复——这正是
    `test_pg_confirm_failure_is_bus_gap_and_no_checkpoint` 要模拟的场景。
    """

    async def fetch_value(self, sql, params=()):
        return None


class _FakeBus:
    """记录发布调用；`fail` 给定则第一次发布就抛，用来模拟 PubAck 丢失。"""

    def __init__(self, *, fail: Exception | None = None) -> None:
        self.fail = fail
        self.publishes: list[tuple[str, int, dict]] = []

    async def publish(self, subject, payload: bytes, *, headers=None) -> int:
        self.publishes.append((subject, len(payload), dict(headers or {})))
        if self.fail is not None:
            raise self.fail
        return len(self.publishes)

    async def close(self) -> None:
        return None


def _source_plan() -> SourcePlan:
    return SourcePlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        plan_id="pln_wire",
        source_identity={"type": "mysql", "name": "src"},
        read_spec={"table": "t"},
    )


def _chunk(rows: int = 100, size: int = 4096) -> Chunk:
    return Chunk(
        kind="DATA",
        chunk_id="ck_1",
        ordinal=0,
        rows=[{"i": index} for index in range(rows)],
        row_count=rows,
        bytes=size,
        partition_id="__single__",
        payload=b"x" * size,
    )


def _headers(rows: int, size: int) -> dict[str, str]:
    return {
        "chunk_kind": "DATA",
        "row_count": str(rows),
        "payload_bytes": str(size),
    }


def _publish_samples(tmp_path, monkeypatch) -> list[dict]:
    """起一条真 `LocalBus`，发两块、消费到底、再多发一块（留 1 条 pending）。"""
    monkeypatch.setenv("DFC_BUS", "local")
    monkeypatch.setenv("DFC_BUS_DIR", str(tmp_path / "bus"))
    monkeypatch.delenv("DFC_NATS_URL", raising=False)

    subject = subject_for(EXECUTION_ID, STEP_ID, EDGE_ID)

    async def _scenario() -> None:
        bus = build_bus()
        try:
            await bus.provision(EXECUTION_ID, [subject])
            await bus.publish(subject, b"x" * 4096, headers=_headers(100, 4096))
            await bus.publish(subject, b"y" * 2048, headers=_headers(50, 2048))
            consumed = []
            async for seq, _payload, _headers_out in bus.consume(subject, GROUP):
                consumed.append(seq)
            assert consumed == [1, 2]
            # 消费之后再发一块：消费腿应如实报 1 条未确认，而不是 0。
            await bus.publish(subject, b"z" * 1024, headers=_headers(10, 1024))
        finally:
            await bus.close()

    support.run(_scenario)
    samples = bus_samples.collect(interval=10.0)
    assert samples is not None, "显式设了 DFC_BUS=local，采集不该返回 None"
    return samples


# --------------------------------------------------------------------------- #
# 1) local 两腿真实样本
# --------------------------------------------------------------------------- #
def test_local_bus_reporter_collects_two_legs(tmp_path, monkeypatch) -> None:
    samples = _publish_samples(tmp_path, monkeypatch)
    legs = {(item["execution_id"], item["leg"]): item for item in samples}

    producer = legs[(EXECUTION_ID, bus_samples.LEG_PRODUCER)]
    consumer = legs[(EXECUTION_ID, bus_samples.LEG_CONSUMER)]

    # 发布腿：三块都发出去了，字节/行数从日志头数出来。
    assert producer["chunks_total"] == 3
    assert producer["payload_bytes_total"] == 4096 + 2048 + 1024
    assert producer["rows_total"] == 100 + 50 + 10
    assert producer["quality"] == "fresh"
    assert producer["resolution"] == RESOLUTION
    assert producer["window_end"] > producer["window_start"]

    # 消费腿：只确认了前两块，第三块如实记 pending。
    assert consumer["chunks_total"] == 2
    assert consumer["payload_bytes_total"] == 4096 + 2048
    assert consumer["rows_total"] == 150
    assert consumer["num_pending"] == 1
    assert consumer["num_ack_pending"] == 1
    assert consumer["quality"] == "fresh"
    assert consumer["aggregation_json"]["group"] == GROUP


def test_bus_samples_absent_without_dfc_bus(monkeypatch) -> None:
    """dev/test 未显式接总线：不写 `broker_observations` 键，服务端不会凭空造样本。"""
    monkeypatch.delenv("DFC_BUS", raising=False)
    assert bus_configured() is False
    assert bus_samples.collect(interval=10.0) is None


# --------------------------------------------------------------------------- #
# 2) 两腿样本 → /bus/overview observed_legs > 0
# --------------------------------------------------------------------------- #
def test_two_legs_feed_overview(api_db, tmp_path, monkeypatch) -> None:
    samples = _publish_samples(tmp_path, monkeypatch)

    statements = [
        (
            "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            (NODE_ID, "wire-1", "10.0.0.21"),
        ),
        (
            "INSERT INTO dfc_flow(id, name, status, owner, created_at, updated_at,"
            " workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_test') ON CONFLICT (id) DO NOTHING",
            ("flw_wire", "总线流程", "ws_test"),
        ),
        (
            "INSERT INTO dfc_execution(id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, bus_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'ready')"
            " ON CONFLICT (id) DO NOTHING",
            (
                EXECUTION_ID,
                "flw_wire",
                "v1",
                "run_wire",
                "running",
                "trace-wire",
                "2026-11-20 10:00:00",
                "admin",
                "ws_test",
            ),
        ),
    ]
    with psycopg.connect(api_db) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()

    identity = {"principal": f"node:{NODE_ID}", "node_id": NODE_ID}
    with psycopg.connect(api_db) as conn:
        recorded = bus_ingest.ingest_broker_observations(
            conn,
            node_id=NODE_ID,
            identity=identity,
            report_seq=1,
            payload=samples,
            received_at=timeutil.utcnow(),
        )
        conn.commit()
    assert recorded == 2, f"两条腿样本都该入快照，实际 {recorded}"

    async def _check(api) -> None:
        token = await api.ready_token()
        overview = await api.get("/bus/overview", token=token)
        assert overview.status == 200, overview.json
        data = overview.data
        coverage = data["coverage"]
        assert coverage["observed_legs"] > 0, coverage
        assert coverage["observed_legs"] == 2, coverage
        assert coverage["expected_legs"] == 2, coverage
        item = next(row for row in data["items"] if row["execution_id"] == EXECUTION_ID)
        assert item["producer_broker"]["chunks_total"] == 3
        assert item["broker_consumer"]["num_pending"] == 1

    bus_ingest_tests._run(api_db, _check)


# --------------------------------------------------------------------------- #
# 3) 生产 fail-closed
# --------------------------------------------------------------------------- #
def test_bus_kind_requires_explicit_env(monkeypatch) -> None:
    monkeypatch.delenv("DFC_BUS", raising=False)
    # dev/test 的宽松默认不变：不显式设置时仍是 local（既有测试依赖这一条）。
    assert bus_kind() == "local"

    with pytest.raises(TransportError) as required:
        bus_kind(require=True)
    assert required.value.kind == "bus_not_configured"
    with pytest.raises(TransportError):
        build_bus(require=True)


def test_step_runner_refuses_local_ledger_in_production(monkeypatch) -> None:
    """生产角色（require_bus）拿不到总线：失败，不写 PUBLISHED。"""
    monkeypatch.delenv("DFC_BUS", raising=False)
    writes: list[str] = []

    async def _record(db, **kwargs):
        writes.append(kwargs.get("state", ""))

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(runner_mod.store, "record_source_chunk", _record)
    monkeypatch.setattr(runner_mod.store, "record_log", _noop)
    monkeypatch.setattr(runner_mod.store, "record_source_plan", _noop)

    plan = StepPlan(
        execution_id=EXECUTION_ID,
        step_id=STEP_ID,
        require_bus=True,
        source=_source_plan(),
    )
    runner = StepRunner(_StubDb(), plan, limits=ChunkLimits())
    result = support.run(runner.run)

    assert result.status == STEP_FAILED
    assert result.fail_kind == "bus_not_configured"
    assert writes == [], "拿不到总线时不得写任何源块行（更不能写 PUBLISHED）"


def test_local_ledger_path_kept_when_bus_not_configured(monkeypatch) -> None:
    """`DFC_BUS` 未设置：保持 D1 之前的直连账本语义（dev/test 不回归）。"""
    monkeypatch.delenv("DFC_BUS", raising=False)
    writes: list[str] = []

    async def _record(db, **kwargs):
        writes.append(kwargs.get("state", ""))

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(runner_mod.store, "record_source_chunk", _record)
    monkeypatch.setattr(runner_mod.store, "record_source_plan", _noop)

    plan = StepPlan(execution_id=EXECUTION_ID, step_id=STEP_ID, source=_source_plan())
    runner = StepRunner(_StubDb(), plan, limits=ChunkLimits())
    support.run(lambda: runner._record_source_block(_chunk()))

    assert writes == ["PUBLISHED"]


# --------------------------------------------------------------------------- #
# 4) 发送链顺序 / 失败语义
# --------------------------------------------------------------------------- #
def _chain_runner(monkeypatch, *, bus, confirm: bool = True, events: list):
    """装好记录型 store 假函数，返回只看链序的 runner。"""

    async def _plan(*args, **kwargs):
        events.append(("source_plan",))

    async def _record(db, *, state, **kwargs):
        events.append(("record", state, kwargs.get("chunk_id")))

    async def _confirm(db, *, plan_id, partition_id, chunk_id, broker_sequence):
        events.append(("confirm", broker_sequence))
        return confirm

    async def _checkpoint(db, *, plan_id):
        events.append(("checkpoint", plan_id))

    monkeypatch.setattr(runner_mod.store, "record_source_plan", _plan)
    monkeypatch.setattr(runner_mod.store, "record_source_chunk", _record)
    monkeypatch.setattr(runner_mod.store, "confirm_source_chunk", _confirm)
    monkeypatch.setattr(runner_mod.store, "source_publish_checkpoint", _checkpoint)

    plan = StepPlan(
        execution_id=EXECUTION_ID, step_id=STEP_ID, epoch=1, source=_source_plan()
    )
    runner = StepRunner(_StubDb(), plan, limits=ChunkLimits(), bus=bus)
    runner._source_ledger_ready = True
    return runner


def test_publish_chain_order(monkeypatch) -> None:
    events: list = []

    class _OrderedBus(_FakeBus):
        async def publish(self, subject, payload, *, headers=None) -> int:
            events.append(("publish", subject))
            return await super().publish(subject, payload, headers=headers)

    bus = _OrderedBus()
    runner = _chain_runner(monkeypatch, bus=bus, events=events)

    support.run(lambda: runner._record_source_block(_chunk()))

    assert [item[0] for item in events] == [
        "record",
        "publish",
        "confirm",
        "checkpoint",
    ], events
    assert events[0][1] == "PREPARED"
    assert events[1][1] == subject_for(EXECUTION_ID, STEP_ID, EDGE_ID)
    assert events[2][1] == 1, "PG 确认记的是实际 PubAck 序号"
    assert events[3][1] == "pln_wire"
    assert len(bus.publishes) == 1
    assert runner.published_seq == 1


def test_pg_confirm_failure_is_bus_gap_and_no_checkpoint(monkeypatch) -> None:
    events: list = []
    bus = _FakeBus()
    runner = _chain_runner(monkeypatch, bus=bus, confirm=False, events=events)

    with pytest.raises(TransportError) as caught:
        support.run(lambda: runner._record_source_block(_chunk()))

    assert caught.value.kind == "bus_gap"
    assert [item[0] for item in events] == ["record", "confirm"], events
    assert len(bus.publishes) == 1, "总线已确认但账本没翻过来，不得重发"
    assert runner.published_seq == 0


def test_lost_puback_is_unknown_and_not_replayed(monkeypatch) -> None:
    """PubAck 丢失 = 结果未知：只发一次、不重放，PG 确认与 checkpoint 都不发生。"""
    events: list = []
    bus = _FakeBus(
        fail=TransportError(
            "nats_publish_failed",
            "发布未确认：等待 PubAck 超时",
            detail={"msg_id": "m-1", "attempts": 1, "outcome": "unknown"},
        )
    )
    runner = _chain_runner(monkeypatch, bus=bus, events=events)

    with pytest.raises(TransportError) as caught:
        support.run(lambda: runner._record_source_block(_chunk()))

    assert caught.value.kind == "nats_publish_failed"
    assert len(bus.publishes) == 1, "结果未知不得重放（重放会写第二条消息）"
    assert [item[0] for item in events] == ["record"], events
    assert runner.published_seq == 0


# --------------------------------------------------------------------------- #
# 5) 真 broker：重投同 msg_id 被 JetStream 去重合并
# --------------------------------------------------------------------------- #
def _nats_url_setting() -> str | None:
    """只读配置，不做任何网络 I/O —— collection 阶段的 skipif 只能用它。

    早前 ``@pytest.mark.skipif(_nats_url() is None, ...)`` 直接在装饰器里建 TCP
    连接：pytest 收集这个文件时就会去拨真实 NATS（没配也拨 127.0.0.1:4222），
    既污染收集阶段，又把「端口上碰巧有别的东西」当成 broker 可用。
    """
    url = os.environ.get("DFC_NATS_URL")
    return url or None


def _nats_url() -> str | None:
    """真连一次确认可达；不可达返回 None。只在用例体内调用（不做收集期 I/O）。"""
    url = _nats_url_setting()
    if not url:
        return None
    parts = urlsplit(url.split(",")[0])
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 4222
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return url
    except OSError:
        return None


@pytest.mark.skipif(
    _nats_url_setting() is None,
    reason="未设置 DFC_NATS_URL（真 NATS/JetStream 端到端只在配置了 broker 的机器上跑）",
)
def test_nats_redelivery_same_msg_id_is_deduplicated(monkeypatch) -> None:
    from dfc.runtime.transport.nats_backend import NatsBus

    # 配了却连不上 = 环境配置错了，不能静默 skip：直接失败，让错误暴露出来
    # （审计口径：「配置错误亦可能 skip」是不可接受的假绿）。
    if _nats_url() is None:
        pytest.fail(
            f"DFC_NATS_URL={_nats_url_setting()!r} 已配置但 broker 不可达："
            "真 broker 用例不能当跳过处理"
        )

    execution_id = "exe_wire_nats"
    subject = subject_for(execution_id, STEP_ID, EDGE_ID)
    payload = b"dedup-" + b"q" * 64
    headers = _headers(3, len(payload))

    async def _scenario() -> tuple[int, int, int]:
        bus = NatsBus()
        try:
            await bus.provision(execution_id, [subject])
            first = await bus.publish(subject, payload, headers=headers)
            second = await bus.publish(subject, payload, headers=headers)
            infos = await bus._js.streams_info()
            state = next(
                item.state for item in infos if item.config.name == stream_name(execution_id)
            )
            return first, second, int(state.messages)
        finally:
            # 删流：否则同名流累积，撞 JetStream 存储预留（err_code=10047）。
            try:
                await bus.cleanup(execution_id)
            finally:
                await bus.close()

    first, second, messages = support.run(_scenario)
    assert first >= 1
    assert second == first, "同一 msg_id 重投必须被去重合并成同一条消息"
    assert messages == 1, f"JetStream 里应只有 1 条消息，实际 {messages}"


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
