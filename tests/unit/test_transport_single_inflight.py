"""单块在途 + consumer 投递语义 + stream 字节上限（task-177）。

设计依据（`docs/design/数织云DFC架构设计.md`）：

- `:1705`「拉取式：worker 主动 fetch……单块在途：一个 worker 同一时刻只持有一块，
  `fetch(batch=1)`」；`:1837`「每 worker 单块在途」。⇒ 每轮 `fetch` 条数恒为 1，
  不管调用方传多大的 `batch`（传大只是「连续取多轮」，不能一次把多块抓在手里）。
- `:1836`「显式确认；示例等待 300 秒，必须大于单块最坏处理时间」；`:1839`「示例最多投递 5 次、
  每 worker 单块在途」。⇒ durable consumer 建成时带 `ack_wait=300`、`max_deliver=5`
  （两者是设计**示例值**，不是压测结果）。
- `:1826-1831`「流存储与保留：文件存储，按上限保留；示例字节上限 30 GiB」。⇒ stream 建时
  显式 `max_bytes=30 GiB`，让「按上限保留」可核验。

本文件不连真 broker（本机无常驻 nats-server），用假 JetStream/订阅替换网络部分，只验
「本仓库发给 broker 的配置与每轮取件条数」。真机行为见
`tests/integration/test_jetstream_ack_loss.py`（`DFC_NATS_DRILL=1` 守卫）。
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from dfc.runtime.transport import nats_backend
from dfc.runtime.transport.protocol import (
    MAX_WIRE_MESSAGE_BYTES,
    durable_name,
    stream_name,
    subject_for,
)

EXEC = "exe_test_inflight_01"
STEP = "step_load"
EDGE = "edge_main"
SUBJECT = subject_for(EXEC, STEP, EDGE)
GIB = 1024**3


def run(coro_factory):
    """与其它 unit 测试相同的 Windows 事件循环处理。"""
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro_factory())


class _Conn:
    """nats-py 连接的最小替身：`_connect` 只读 `is_closed`/`max_payload`。"""

    is_closed = False
    max_payload = 16 * 1024 * 1024


class _Message:
    def __init__(self, seq: int, payload: bytes = b"{}") -> None:
        self.data = payload
        self.headers = {"kind": "CHUNK", "chunk_id": f"chk_{seq}"}
        self.metadata = SimpleNamespace(sequence=SimpleNamespace(stream=seq))
        self.acks = 0

    async def ack(self) -> None:
        self.acks += 1


class _RecordingSub:
    """记录每次 `fetch(n)` 的 n；按 `plan` 依次返回消息列表。"""

    def __init__(self, plan=None) -> None:
        self.fetches: list[int] = []
        self.plan = list(plan or [])

    async def fetch(self, batch, timeout=None):
        self.fetches.append(int(batch))
        if self.plan:
            item = self.plan.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return []


class _RecordingJetStream:
    """假 JetStream：建流/建 consumer 的参数都记下来供断言。"""

    def __init__(self, *, existing=None, accept_config: bool = True, sub=None) -> None:
        self.existing = existing
        self.accept_config = accept_config
        self.added = []
        self.consumers = []
        self._sub = sub if sub is not None else _RecordingSub()

    async def stream_info(self, name):
        if self.existing is None:
            from nats.js.errors import NotFoundError

            raise NotFoundError
        return self.existing

    async def add_stream(self, config):
        self.added.append(config)
        return SimpleNamespace(config=config)

    async def pull_subscribe(self, subject, durable=None, stream=None, config=None):  # noqa: ANN001
        if config is not None and not self.accept_config:
            # 老/简化桩的签名没有 config：与真实 TypeError 同形
            raise TypeError("pull_subscribe() got an unexpected keyword argument 'config'")
        self.consumers.append(
            {
                "subject": subject,
                "durable": durable,
                "stream": stream,
                "config": config,
            }
        )
        return self._sub


def _bus(*, js=None, stream_max=MAX_WIRE_MESSAGE_BYTES):
    bus = nats_backend.NatsBus("nats://stub:4222")
    bus._nc = _Conn()
    bus._broker_max_payload = _Conn.max_payload
    bus._js = js if js is not None else _RecordingJetStream()
    bus._stream_max_msg_size = stream_max
    return bus


# ---- 常量：设计值来源可核对 ------------------------------------------------
def test_constants_follow_design_example_values():
    """`fetch(batch=1)`、ack 等待 300 秒、最多 5 次、stream 30 GiB。"""
    assert nats_backend.FETCH_BATCH == 1
    assert nats_backend.ACK_WAIT_SECONDS == 300
    assert nats_backend.MAX_DELIVER == 5
    assert nats_backend.MAX_STREAM_BYTES == 30 * GIB


# ---- 1. 单块在途：每轮 fetch 条数恒为 1 -----------------------------------
def test_each_fetch_takes_exactly_one_message():
    """`batch=4` 也不是一次取 4 条：只取 1 条、处理完再取（单块在途）。"""
    messages = [_Message(seq) for seq in range(1, 5)]
    sub = _RecordingSub(plan=[[messages[0]], [messages[1]], [messages[2]], [messages[3]]])
    js = _RecordingJetStream(sub=sub, existing=SimpleNamespace(config=SimpleNamespace(subjects=[f"dfc.exec.{EXEC}.>"], max_msg_size=MAX_WIRE_MESSAGE_BYTES)))
    bus = _bus(js=js)

    async def scenario():
        collected = []
        async for seq, payload, headers in bus.consume(SUBJECT, durable_name(STEP, EDGE), batch=4):
            collected.append(seq)
        return collected

    collected = run(scenario)
    assert collected == [1, 2, 3, 4]
    assert sub.fetches == [1, 1, 1, 1], f"每轮必须只取 1 条，实际 {sub.fetches}"
    assert all(message.acks == 1 for message in messages)


def test_default_batch_is_one_message():
    """不传 `batch` 时默认也只取 1 条。"""
    sub = _RecordingSub(plan=[[_Message(7)]])
    js = _RecordingJetStream(sub=sub, existing=SimpleNamespace(config=SimpleNamespace(subjects=[f"dfc.exec.{EXEC}.>"], max_msg_size=MAX_WIRE_MESSAGE_BYTES)))
    bus = _bus(js=js)

    async def scenario():
        return [seq async for seq, _, _ in bus.consume(SUBJECT, durable_name(STEP, EDGE))]

    assert run(scenario) == [7]
    assert sub.fetches == [1]


def test_follow_mode_also_fetches_one_per_round():
    """`follow=True` 的长驻路径同样每轮只取 1 条（否则持续持有整批）。"""
    import nats.errors

    sub = _RecordingSub(plan=[[_Message(11)], nats.errors.TimeoutError()])
    js = _RecordingJetStream(sub=sub, existing=SimpleNamespace(config=SimpleNamespace(subjects=[f"dfc.exec.{EXEC}.>"], max_msg_size=MAX_WIRE_MESSAGE_BYTES)))
    bus = _bus(js=js)

    async def fake_eof(subject, group):  # 第二轮超时后判定 EOF 退出
        return True

    bus.eof = fake_eof  # type: ignore[assignment]

    async def scenario():
        return [seq async for seq, _, _ in bus.consume(SUBJECT, durable_name(STEP, EDGE), follow=True, batch=8)]

    assert run(scenario) == [11]
    assert sub.fetches == [1, 1], f"follow 每轮只取 1 条，实际 {sub.fetches}"


# ---- 2. consumer 配置：ack_wait / max_deliver ------------------------------
def test_consumer_config_carries_ack_wait_and_max_deliver():
    config = nats_backend.NatsBus._consumer_config()
    assert config.ack_policy == "explicit"
    assert config.ack_wait == 300
    assert config.max_deliver == 5


def test_provision_passes_consumer_config_to_broker():
    """建 durable 时必须把 ack_wait/max_deliver 带上（否则 broker 用默认 30s/无限次）。"""
    js = _RecordingJetStream()
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    manifest = run(scenario)
    assert len(js.consumers) == 1
    entry = js.consumers[0]
    assert entry["subject"] == SUBJECT
    assert entry["durable"] == durable_name(STEP, EDGE)
    assert entry["config"] is not None, "consumer 配置没有传给 broker"
    assert entry["config"].ack_wait == 300
    assert entry["config"].max_deliver == 5
    assert entry["config"].ack_policy == "explicit"
    # manifest 记录本次执行的消费/保留策略，作为可观测证据
    assert manifest.config["ack_wait_seconds"] == 300
    assert manifest.config["max_deliver"] == 5
    assert manifest.config["stream_max_bytes"] == 30 * GIB


def test_subscribe_path_also_passes_consumer_config():
    """`consume` 走 `_subscription` 建 consumer 时同样是带配置的。"""
    js = _RecordingJetStream()
    bus = _bus(js=js)

    async def scenario():
        await bus._subscription(SUBJECT, durable_name(STEP, EDGE), stream_name(EXEC), replay_from=None)

    run(scenario)
    assert js.consumers[0]["config"].ack_wait == 300
    assert js.consumers[0]["config"].max_deliver == 5


def test_stub_without_config_kwarg_degrades_loudly(caplog):
    """假 JetStream 不接受 `config=` 时退化为不传，但必须留告警（不能静默）。"""
    js = _RecordingJetStream(accept_config=False)
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    with caplog.at_level("WARNING", logger="dfc.runtime.transport.nats_backend"):
        manifest = run(scenario)
    assert js.consumers[0]["config"] is None
    assert any("退化为 broker 默认" in record.message for record in caplog.records)
    # 即使 broker 侧退化，manifest 仍记录设计值，不掩盖配置意图
    assert manifest.config["ack_wait_seconds"] == 300


# ---- 3. stream 字节上限 ----------------------------------------------------
def test_new_stream_sets_max_bytes():
    js = _RecordingJetStream()
    bus = _bus(js=js)

    async def scenario():
        return await bus._ensure_stream(EXEC)

    name = run(scenario)
    assert name == stream_name(EXEC)
    config = js.added[0]
    assert config.max_bytes == 30 * GIB
    # 既有约束不回归：整条 wire 预算仍作为 max_msg_size，保留期仍是 1 小时
    assert config.max_msg_size == MAX_WIRE_MESSAGE_BYTES
    assert config.max_age == nats_backend.MAX_AGE_HOURS * 3600


def test_existing_stream_is_not_reconfigured():
    """已存在的 stream 只校验不改配置（改配置会重建并丢待消费块）。"""
    existing = SimpleNamespace(
        config=SimpleNamespace(
            subjects=[f"dfc.exec.{EXEC}.>"],
            max_msg_size=MAX_WIRE_MESSAGE_BYTES,
        )
    )
    js = _RecordingJetStream(existing=existing)
    bus = _bus(js=js)

    async def scenario():
        return await bus._ensure_stream(EXEC)

    assert run(scenario) == stream_name(EXEC)
    assert js.added == []


def test_consume_rejects_when_stream_conflict(monkeypatch):
    """stream 覆盖不到本次执行 subject 时仍要 fail-closed（保留既有语义）。"""
    existing = SimpleNamespace(
        config=SimpleNamespace(subjects=["dfc.exec.other.>"], max_msg_size=MAX_WIRE_MESSAGE_BYTES)
    )
    js = _RecordingJetStream(existing=existing)
    bus = _bus(js=js)

    async def scenario():
        with pytest.raises(nats_backend.TransportError) as excinfo:
            await bus._ensure_stream(EXEC)
        return excinfo.value

    error = run(scenario)
    assert error.kind == "stream_conflict"

# ---- 4. durable 已存在时的配置自愈（task-228）------------------------------
class _HealingJetStream(_RecordingJetStream):
    """假 JetStream：consumer 已有旧配置，`add_consumer` 能把配置改过来。

    对应真机事实（task-212）：`pull_subscribe(config=…)` 对已存在的 durable 走
    `should_create=False`，传进去的配置被静默忽略；只有 `add_consumer`（upsert）能改。
    """

    def __init__(self, *, ack_wait: float = 30.0, max_deliver: int = 1, fail: bool = False) -> None:
        super().__init__()
        self.ack_wait = ack_wait
        self.max_deliver = max_deliver
        self.fail = fail
        self.aligned: list[dict] = []
        self.consumer_infos = 0

    async def consumer_info(self, stream, durable):  # noqa: ANN001
        self.consumer_infos += 1
        return SimpleNamespace(
            config=SimpleNamespace(ack_wait=self.ack_wait, max_deliver=self.max_deliver)
        )

    async def add_consumer(self, stream, config=None, **kwargs):  # noqa: ANN001
        self.aligned.append({"stream": stream, "config": config})
        if self.fail:
            raise RuntimeError("broker 拒绝了 consumer 更新")
        self.ack_wait = float(config.ack_wait)
        self.max_deliver = int(config.max_deliver)
        return SimpleNamespace(config=config)


class _NoAddConsumerJetStream(_RecordingJetStream):
    """只有 `consumer_info`、没有 `add_consumer` 的桩（受限客户端/老替身）。"""

    async def consumer_info(self, stream, durable):  # noqa: ANN001
        return SimpleNamespace(config=SimpleNamespace(ack_wait=30.0, max_deliver=1))


def test_existing_durable_is_aligned_to_design_config(caplog):
    """旧 consumer（30s/1）拿到订阅后被对齐成 300s/5。"""
    js = _HealingJetStream()
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    with caplog.at_level("INFO", logger="dfc.runtime.transport.nats_backend"):
        manifest = run(scenario)

    durable = durable_name(STEP, EDGE)
    assert len(js.aligned) == 1, "已存在的 durable 必须被对齐一次"
    entry = js.aligned[0]
    assert entry["stream"] == stream_name(EXEC)
    config = entry["config"]
    assert config.durable_name == durable
    assert config.name == durable
    assert config.ack_policy == "explicit"
    assert config.ack_wait == 300
    assert config.max_deliver == 5
    assert config.filter_subject == SUBJECT, "对齐必须带 filter_subject，否则收整条 stream"
    # 对齐真的生效：broker 侧读回变成设计值
    assert (js.ack_wait, js.max_deliver) == (300.0, 5)
    assert any("配置已对齐" in record.message for record in caplog.records)
    assert manifest.config["ack_wait_seconds"] == 300


def test_fresh_durable_does_not_get_rebuilt(caplog):
    """新 consumer 已是 300s/5 时不重复对齐：只建一次、不乱改。"""
    js = _HealingJetStream(ack_wait=300.0, max_deliver=5)
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    with caplog.at_level("DEBUG", logger="dfc.runtime.transport.nats_backend"):
        run(scenario)

    assert len(js.consumers) == 1, "只建一次 consumer"
    assert js.aligned == [], "配置已正确时不该再调 add_consumer"


def test_stub_without_add_consumer_degrades_loudly(caplog):
    """桩没有 `add_consumer` 时只告警，不影响建连（也不改测试桩）。"""
    js = _NoAddConsumerJetStream()
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    with caplog.at_level("WARNING", logger="dfc.runtime.transport.nats_backend"):
        manifest = run(scenario)

    assert any("跳过 durable 配置对齐" in record.message for record in caplog.records)
    assert manifest.config["ack_wait_seconds"] == 300


def test_alignment_failure_does_not_break_provision(caplog):
    """对齐被 broker 拒绝时只留 warning：订阅仍可用、manifest 照常返回。"""
    js = _HealingJetStream(fail=True)
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    with caplog.at_level("WARNING", logger="dfc.runtime.transport.nats_backend"):
        manifest = run(scenario)

    assert any("配置对齐失败" in record.message for record in caplog.records)
    assert manifest.stream == stream_name(EXEC)
    assert manifest.config["max_deliver"] == 5

def test_alignment_keeps_subject_filter():
    """对齐必须带 `filter_subject`，否则这个 durable 会收整条 stream 的所有 subject。

    真机踩过（task-228 复验）：对齐用的 `add_consumer(config=…)` 是我们自己拼的配置，
    漏掉 `filter_subject` 后读回变成 `null`，等于每条边的 durable 都能抢别的边的块。
    """
    js = _HealingJetStream()
    bus = _bus(js=js)

    async def scenario():
        return await bus.provision(EXEC, [SUBJECT])

    run(scenario)
    create_config = js.consumers[0]["config"]
    align_config = js.aligned[0]["config"]
    assert create_config.filter_subject == SUBJECT
    assert align_config.filter_subject == SUBJECT, "对齐后的 consumer 会退化成收全部 subject"
    assert align_config.durable_name == durable_name(STEP, EDGE)

