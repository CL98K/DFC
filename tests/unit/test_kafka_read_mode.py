"""Kafka 持续订阅 / 有界截止读取模式（设计审计 A03）的单元测试。

对应 `docs/impl/design-sync-20261205.md` A03 与
`docs/design/数据源块切分设计.md` §5「MQ 数据源」：

- 持续订阅（长任务）：`consumer_timeout_ms` 空闲超时只表示**本轮轮询结束**，
  必须继续拉取，不得发送 EOF、不得关闭消费者；已缓冲的非空块按时间封口。
- 有界截止（资源刷新/快照）：到达截止点后封口并发 EOF，读取结束。
- 显式停止 `request_stop()`：当前边界确认后补 EOF 受控结束；`close()` 仍是强制
  取消，不承诺 EOF。

全部使用隔离假驱动：不 import kafka-python、不连真实 broker、不读凭据。
真实 Kafka broker 验证标记为 UNRUN。
"""

from __future__ import annotations

import sys
import threading
import time
import types
from typing import Any, Iterator

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    ConnError,
    ReadSpec,
)
from dfc.runtime.connectors.kafka import KafkaConnector
from dfc.runtime.resources.refresh import build_spec as build_refresh_spec
from dfc.runtime.step.plan import ChunkLimits


# ----------------------------------------------------------------------
# 隔离假驱动：只提供 read_chunks 真正调用的方法
# ----------------------------------------------------------------------
class FakeConsumer:
    """假 KafkaConsumer：队列空时睡一会儿再抛 StopIteration，模拟空闲超时。"""

    queue: list[Any] = []
    idle_sleep = 0.003
    instances: list["FakeConsumer"] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.closed = False
        self.idle_rounds = 0
        self.partitions = [types.SimpleNamespace(partition=0)]
        self.seeked_to: list[Any] = []
        FakeConsumer.instances.append(self)

    def subscribe(self, topics: list[str]) -> None:
        self.topics = list(topics)

    def assignment(self) -> list[Any]:
        return list(self.partitions)

    def poll(self, timeout_ms: int = 0, max_records: int = 1) -> dict[Any, Any]:
        return {}

    def seek_to_beginning(self, *parts: Any) -> None:
        self.seeked_to = list(parts)

    def close(self) -> None:
        self.closed = True

    def __iter__(self) -> "FakeConsumer":
        return self

    def __next__(self) -> Any:
        if FakeConsumer.queue:
            return FakeConsumer.queue.pop(0)
        self.idle_rounds += 1
        time.sleep(self.idle_sleep)
        raise StopIteration


def _message(offset: int = 0, value: dict[str, Any] | None = None) -> Any:
    return types.SimpleNamespace(
        key="k",
        value=value if value is not None else {"n": offset},
        partition=0,
        offset=offset,
        timestamp=1_700_000_000_000,
    )


def _connector(monkeypatch: pytest.MonkeyPatch) -> KafkaConnector:
    FakeConsumer.queue = []
    FakeConsumer.instances = []
    module = types.ModuleType("kafka")
    module.KafkaConsumer = FakeConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kafka", module)
    connector = KafkaConnector()
    connector.connect(
        {
            "config": {
                "bootstrap_servers": ["127.0.0.1:9092"],
                "group_id": "dfc-test",
            }
        },
        "",
    )
    return connector


# §6.3.3：载荷必须绑定冻结行 schema，缺了就 fail-closed，不会按样本猜。
SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "n",
            "name": "n",
            "nullable": True,
            "missing": True,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "_key",
            "name": "_key",
            "nullable": True,
            "missing": True,
            "type": {"kind": "string", "max_length": None},
        },
        {
            "field_id": "_partition",
            "name": "_partition",
            "nullable": True,
            "missing": True,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "_offset",
            "name": "_offset",
            "nullable": True,
            "missing": True,
            "type": {"kind": "int64"},
        },
        {
            "field_id": "_ts",
            "name": "_ts",
            "nullable": True,
            "missing": True,
            "type": {"kind": "int64"},
        }
    ]
)


def _spec(mode: str, *, block_rows: int = 100, latency_ms: int = 5) -> ReadSpec:
    return ReadSpec(
        table="events",
        partition_id="p0",
        block_rows=block_rows,
        block_bytes=8 * 1024 * 1024,
        block_latency_ms=latency_ms,
        params={"read_mode": mode},
        row_schema=SCHEMA,
    )


def _collect_in_thread(gen: Iterator[Any]) -> tuple[threading.Thread, list[Any], list[BaseException]]:
    chunks: list[Any] = []
    errors: list[BaseException] = []

    def run() -> None:
        try:
            for chunk in gen:
                chunks.append(chunk)
        except BaseException as exc:  # noqa: BLE001 - 测试需要把线程内异常带回断言
            errors.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, chunks, errors


def _wait_for(predicate: Any, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError("等待条件超时")


# ----------------------------------------------------------------------
# A03：持续模式空闲不结束
# ----------------------------------------------------------------------
def test_continuous_idle_timeout_does_not_emit_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = _connector(monkeypatch)
    FakeConsumer.queue = [_message(offset=0)]
    gen = connector.read_chunks(_spec("continuous", block_rows=100, latency_ms=5))
    thread, chunks, errors = _collect_in_thread(gen)

    # 一条消息进入缓冲；空闲超时后只按时间封口，不应出现 EOF，也不应退出。
    _wait_for(
        lambda: any(c.kind == CHUNK_KIND_DATA for c in chunks)
        and bool(connector.read_facts)
        and all(f["records"] == 0 for f in connector.read_facts or []),
        timeout=2.0,
    )
    snapshot = list(chunks)
    assert [c.close_reason for c in snapshot] == ["time"]
    assert all(c.kind != CHUNK_KIND_EOF for c in snapshot)
    assert thread.is_alive(), "持续模式把空闲超时当成了流结束"

    connector.request_stop()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert errors == []
    assert chunks[-1].kind == CHUNK_KIND_EOF
    assert FakeConsumer.instances[0].closed
    assert connector._consumer is None


# ----------------------------------------------------------------------
# A03：有界模式到截止点结束
# ----------------------------------------------------------------------
def test_bounded_deadline_flushes_and_ends_with_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = _connector(monkeypatch)
    FakeConsumer.queue = [_message(offset=0)]
    gen = connector.read_chunks(_spec("bounded", block_rows=100, latency_ms=5))

    chunks = list(gen)

    assert [c.kind for c in chunks] == [CHUNK_KIND_DATA, CHUNK_KIND_EOF]
    assert chunks[0].close_reason == "eof"
    assert list(gen) == []
    fake = FakeConsumer.instances[0]
    assert fake.idle_rounds == 1, "有界模式不应在截止后继续轮询"
    assert fake.closed
    assert connector._consumer is None


# ----------------------------------------------------------------------
# 显式 stop 路径（不是 close 强制取消）
# ----------------------------------------------------------------------
def test_explicit_stop_ends_continuous_read_with_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = _connector(monkeypatch)
    gen = connector.read_chunks(_spec("continuous", latency_ms=5))
    thread, chunks, errors = _collect_in_thread(gen)

    _wait_for(
        lambda: bool(connector.read_facts)
        and all(f["records"] == 0 for f in connector.read_facts or []),
        timeout=2.0,
    )
    assert thread.is_alive()
    connector.request_stop()
    thread.join(timeout=2.0)

    assert not thread.is_alive()
    assert errors == []
    assert [c.kind for c in chunks] == [CHUNK_KIND_EOF]
    assert FakeConsumer.instances[0].closed
    assert connector._consumer is None


def test_unknown_read_mode_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = _connector(monkeypatch)
    with pytest.raises(ConnError) as caught:
        list(connector.read_chunks(_spec("batch")))
    assert caught.value.kind == "bad_request"


# ----------------------------------------------------------------------
# 调用方接线：资源刷新必须有界
# ----------------------------------------------------------------------
def test_resource_refresh_spec_is_bounded() -> None:
    spec = build_refresh_spec({"source_ref": "events"}, ChunkLimits())
    assert spec.params == {"read_mode": "bounded"}
