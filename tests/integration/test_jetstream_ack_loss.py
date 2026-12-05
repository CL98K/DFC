"""JetStream「发布后 PubAck 丢了」的边界（D-229 最后一类）。

判据来自设计 `docs/design/数据源块切分设计.md:44`：

    PubAck 后、checkpoint 前崩溃或 **PubAck 丢响应，按原身份及 PREPARED payload 重投**，
    或凭可验证 broker 记录补账；**不得换序号或载荷**。NATS 去重窗口有限，不提供任意时长
    exactly-once。

两个方向都要钉住：

1. **能收敛**：消息其实已落盘、只是 ack 丢了 —— 同一 `Nats-Msg-Id` 重投会被 broker 去重窗口
   吸收，流里仍然只有一条（`test_ack_timeout_retries_once_with_same_message_id`、
   `test_redelivery_is_absorbed_by_dedup_window`）。
2. **不假装成功**：两次都拿不到 ack 时不能当「肯定没发出去」，也不能无限重试 —— 抛
   `TransportError("nats_publish_failed")` 且 `detail.outcome == "unknown"`，由调用方按合同补账
   （`test_ack_timeout_twice_reports_unknown_and_stops`）。

本机没有常驻 nats-server，所以默认用假 JetStream（按 broker 去重窗口语义回 ack）跑；真机用例
由 `DFC_NATS_DRILL=1` 守卫，未设则 skip 并注明（见文件末尾）。
"""

from __future__ import annotations

import asyncio
import hashlib
import os
from types import SimpleNamespace

import pytest

from dfc.common import jsonx
from dfc.runtime.transport import nats_backend
from dfc.runtime.transport.nats_backend import (
    MSG_ID_HEADER,
    PUBLISH_ATTEMPTS,
    NatsBus,
    message_id,
)
from dfc.runtime.transport.protocol import (
    MAX_WIRE_MESSAGE_BYTES,
    TransportError,
    encode_headers,
    header_block_bytes,
    subject_for,
    wire_bytes,
)

EXEC = "exe_ack_loss_01"
STEP = "step_load"
EDGE = "edge_main"


def run(coro_factory):
    """与 tests/unit/test_runtime_transport.py 同样的 Windows 事件循环处理。"""
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro_factory())


def env_headers(**extra) -> dict:
    """一条真实块的规范 envelope（未编码；`publish` 会自己 `encode_headers`）。"""
    base = {
        "execution_id": EXEC,
        "step_id": STEP,
        "edge_id": EDGE,
        "chunk_id": "chunk_0001",
        "kind": "CHUNK",
        "payload_sha256": "a" * 64,
        "rows": 1000,
    }
    base.update(extra)
    return base


class FakeJetStream:
    """假 JetStream：记录每次 publish，并按 broker 去重窗口语义回 ack。

    `failures` 表示前几次请求「消息已落盘但 ack 丢响应」：抛 `TimeoutError`，同时**照样把消息
    存进 stream**（这才是 PubAck 丢失的定义 —— 存储成功、确认丢了）。
    """

    def __init__(self, failures: int = 0) -> None:
        self.failures = int(failures)
        self.calls: list[dict] = []
        self.stored: dict[str, int] = {}
        self.seq = 0

    async def publish(self, subject: str, payload: bytes = b"", **kwargs):
        headers = dict(kwargs.get("headers") or {})
        self.calls.append({"subject": subject, "payload": bytes(payload), "headers": headers})
        msg_id = headers.get(MSG_ID_HEADER)
        stored_now = False
        if msg_id not in self.stored:
            self.seq += 1
            self.stored[str(msg_id)] = self.seq
            stored_now = True
        if len(self.calls) <= self.failures:
            # 已落盘（`stored_now` 为真时就是本条），但 ack 丢响应。
            raise TimeoutError("PubAck 超时（消息可能已落盘）")
        return SimpleNamespace(seq=self.stored[str(msg_id)], duplicate=not stored_now)


def make_bus(js, *, budget: int = MAX_WIRE_MESSAGE_BYTES) -> NatsBus:
    """绕过真连接：只保留 `publish` 需要的字段与方法。"""

    async def _noop(*_args, **_kwargs) -> None:
        return None

    bus = NatsBus("nats://127.0.0.1:4222")
    bus._nc = SimpleNamespace(is_closed=False)
    bus._js = js
    bus._connect = _noop  # type: ignore[method-assign]
    bus._refresh_limits = _noop  # type: ignore[method-assign]
    bus._broker_max_payload = int(budget)
    bus._stream_max_msg_size = int(budget)
    return bus


# ---- 1. ack 丢响应：同 id 重投一次，被去重窗口吸收 --------------------------
def test_ack_timeout_retries_once_with_same_message_id():
    js = FakeJetStream(failures=1)
    bus = make_bus(js)
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        seq = await bus.publish(subject, b"payload-1", headers=env_headers())
        return seq

    seq = run(scenario)
    assert seq == 1
    assert len(js.calls) == 2, "首次失败后必须重试一次"
    first, second = js.calls
    assert first["headers"][MSG_ID_HEADER] == second["headers"][MSG_ID_HEADER], "重投必须同 msg_id"
    assert first["payload"] == second["payload"] == b"payload-1", "重投不得换载荷"
    assert first["subject"] == second["subject"] == subject
    # 去重窗口：同 id 只存一条（重试没有变成两条消息）。
    assert len(js.stored) == 1


def test_redelivery_is_absorbed_by_dedup_window():
    """调用方整段重投（拿不到 ack → 再发一次）也不该在流里多出一条。"""
    js = FakeJetStream(failures=0)
    bus = make_bus(js)
    subject = subject_for(EXEC, STEP, EDGE)
    headers = env_headers()

    async def scenario():
        first = await bus.publish(subject, b"payload-1", headers=headers)
        again = await bus.publish(subject, b"payload-1", headers=headers)
        return first, again

    first, again = run(scenario)
    assert first == again == 1, "同一条消息重投必须拿到同一个 stream 序号"
    assert len(js.stored) == 1, "去重窗口内同 id 只存一条"


# ---- 2. 两次都拿不到 ack：结果未知，停手并上抛 -----------------------------
def test_ack_timeout_twice_reports_unknown_and_stops():
    js = FakeJetStream(failures=5)
    bus = make_bus(js)
    subject = subject_for(EXEC, STEP, EDGE)
    headers = env_headers()

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"payload-1", headers=headers)
        return excinfo.value

    err = run(scenario)
    assert err.kind == "nats_publish_failed"
    assert "结果未知" in err.message
    assert err.detail["outcome"] == "unknown"
    assert err.detail["attempts"] == PUBLISH_ATTEMPTS == 2
    assert err.detail["msg_id"] == message_id(subject, b"payload-1", headers)
    assert "PubAck" in err.detail["cause"]
    assert len(js.calls) == PUBLISH_ATTEMPTS, "不许无限重试"
    # 消息其实已经落盘（两次都存了同一条）—— 这正是「不能当没发出去」的原因。
    assert len(js.stored) == 1


# ---- 3. 去重 id 的派生规则 -------------------------------------------------
def test_message_id_is_deterministic_and_business_keyed():
    subject = subject_for(EXEC, STEP, EDGE)
    payload = b"payload-1"
    base = env_headers()

    first = message_id(subject, payload, base)
    assert first == message_id(subject, payload, dict(base)), "同输入必须同 id"
    # id 只由 subject（已含 execution_id）+ 信封业务标识 + payload 摘要决定，无时间无随机数。
    assert first == jsonx.canonical_digest(
        {
            "subject": subject,
            "kind": "CHUNK",
            "chunk_id": "chunk_0001",
            "step_id": STEP,
            "edge_id": EDGE,
            "payload_sha256": hashlib.sha256(payload).hexdigest(),
        }
    )
    assert len(first) == 64 and all(c in "0123456789abcdef" for c in first)

    assert message_id(subject, payload, env_headers(chunk_id="chunk_0002")) != first, "换块必须换 id"
    assert message_id(subject, b"payload-2", base) != first, "换载荷必须换 id"
    assert message_id(subject_for(EXEC, STEP, "edge_other"), payload, base) != first


def test_publish_does_not_leak_msg_id_into_caller_headers():
    """去重 header 只加在发出去的那份拷贝上，不改调用方传进来的 dict。"""
    js = FakeJetStream()
    bus = make_bus(js)
    headers = env_headers()

    async def scenario():
        await bus.publish(subject_for(EXEC, STEP, EDGE), b"payload-1", headers=headers)

    run(scenario)
    assert MSG_ID_HEADER not in headers
    assert MSG_ID_HEADER in js.calls[0]["headers"]


# ---- 4. 去重 header 必须计入 wire 预算 -------------------------------------
def test_wire_budget_counts_the_msg_id_header():
    """去重 header 真的会占字节：预算刚好卡在原 headers 上时必须失败，不是放过去。"""
    subject = subject_for(EXEC, STEP, EDGE)
    payload = b"payload-1"
    headers = env_headers()

    def header_bytes_of_sent_message() -> int:
        js = FakeJetStream()
        bus = make_bus(js)
        run(lambda: bus.publish(subject, payload, headers=headers))
        return header_block_bytes(js.calls[0]["headers"])

    sent = header_bytes_of_sent_message()
    assert sent > header_block_bytes(encode_headers(headers)), "发出去的那份多了去重 header"

    exact = wire_bytes(subject, payload, encode_headers(headers))
    js = FakeJetStream()
    bus = make_bus(js, budget=exact)  # 只够装业务 headers
    msg_id = message_id(subject, payload, headers)
    with_msg_id = {**encode_headers(headers), MSG_ID_HEADER: msg_id}
    assert wire_bytes(subject, payload, with_msg_id) > exact

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, payload, headers=headers)
        return excinfo.value

    err = run(scenario)
    assert err.kind == "wire_too_large"
    assert js.calls == [], "超预算必须在发出去之前拦住"


# ---- 5. 真 broker（需 DFC_NATS_DRILL=1，否则 skip） ------------------------
@pytest.mark.skipif(
    not os.environ.get("DFC_NATS_DRILL"),
    reason="需要真实 broker；设 DFC_NATS_DRILL=1 才跑（本机无常驻 nats-server）",
)
def test_real_broker_redelivery_is_deduplicated():
    """真 broker 上同一条消息发两次，stream 里只应有一条（去重窗口语义）。"""

    async def scenario():
        import nats

        url = os.environ.get("DFC_NATS_URL") or "nats://127.0.0.1:4222"
        nc = await nats.connect(servers=[url], connect_timeout=5.0)
        js = nc.jetstream()
        subject = subject_for(EXEC, "step_ack", "edge_ack")
        stream = nats_backend.stream_name(EXEC)
        try:
            try:
                await js.delete_stream(stream)
            except Exception:
                pass
            await js.add_stream(name=stream, subjects=[f"dfc.exec.{EXEC}.>"])
            headers = encode_headers(env_headers(chunk_id="chunk_ack_1"))
            headers[MSG_ID_HEADER] = message_id(subject, b"payload-1", env_headers(chunk_id="chunk_ack_1"))
            first = await js.publish(subject, b"payload-1", headers=headers)
            second = await js.publish(subject, b"payload-1", headers=headers)
            info = await js.stream_info(stream)
            return first.seq, second.seq, info.state.messages
        finally:
            try:
                await js.delete_stream(stream)
            except Exception:
                pass
            await nc.close()

    first_seq, second_seq, stored = run(scenario)
    assert first_seq == second_seq
    assert stored == 1
