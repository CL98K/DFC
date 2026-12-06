"""O02/O03 回归：Kafka 分区分派与写回确认（隔离假驱动，不连 broker）。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O02/O03）：

- O02 `dfc/runtime/connectors/kafka.py:271-273`：探针逐个分区 `assign([tp])`，每次调用都
  **覆盖**上一次的分派，最后只剩一个分区被分派，随后 `seek_to_beginning(*全部分区)` 对
  未分派的分区失败（kafka-python 抛 `IllegalStateError`），探针整体不可用。
- O03 `dfc/runtime/connectors/kafka.py:563-567`：`producer.send()` 返回的 Future 被丢弃，
  失败只记在 Future 里，`flush()` 不会抛；于是发送失败仍被记成 `rows_written=1`。

替身只实现被调用的接口（`partitions_for_topic` / `assign` / `seek_to_beginning` / 迭代 /
`send` / `flush` / `close`），并在 `assign` 处模拟 kafka-python 的「覆盖语义」。
"""

from __future__ import annotations

import sys
import types
from typing import Any

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import ConnError, WriteSpec
from dfc.runtime.connectors.kafka import KafkaConnector


class TopicPartition:
    """替身：`kafka.TopicPartition`（只按 topic/partition 比较）。"""

    def __init__(self, topic: str, partition: int) -> None:
        self.topic = topic
        self.partition = partition

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, TopicPartition)
            and (self.topic, self.partition) == (other.topic, other.partition)
        )

    def __hash__(self) -> int:
        return hash((self.topic, self.partition))

    def __repr__(self) -> str:  # pragma: no cover - 断言失败时用
        return f"TopicPartition({self.topic!r}, {self.partition})"


class _Message:
    def __init__(self, partition: int, offset: int, key: str, value: Any) -> None:
        self.partition = partition
        self.offset = offset
        self.key = key
        self.value = value


class _ProbeConsumer:
    """替身：`assign` 覆盖式分派（与 kafka-python 一致），未分派分区不许 seek。"""

    instances: list["_ProbeConsumer"] = []

    def __init__(self, **kwargs: Any) -> None:
        self.assigned: list[TopicPartition] = []
        self.assign_calls: list[list[TopicPartition]] = []
        self._messages: list[_Message] = []
        self.closed = False
        _ProbeConsumer.instances.append(self)

    def partitions_for_topic(self, topic: str) -> set[int]:
        return {0, 1}

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assign_calls.append(list(partitions))
        self.assigned = list(partitions)

    def seek_to_beginning(self, *partitions: TopicPartition) -> None:
        for part in partitions:
            if part not in self.assigned:
                raise RuntimeError(f"partition {part.partition} 未分派就 seek（IllegalState）")

    def __iter__(self):
        return iter(self._messages)

    def close(self) -> None:
        self.closed = True


class _FailingFuture:
    """替身：发送后 broker 拒绝（错误只在 Future 上，`flush()` 不抛）。"""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def get(self, timeout: float | None = None) -> Any:
        raise self.error


class _OkFuture:
    def get(self, timeout: float | None = None) -> Any:
        return None


class _Producer:
    instances: list["_Producer"] = []
    #: 让本进程内所有生产者的发送都在 Future 上失败（O03 用例用）。
    fail_all = False

    def __init__(self, *, failing: bool = False, **kwargs: Any) -> None:
        self.failing = failing or _Producer.fail_all
        self.sent: list[tuple[str, Any]] = []
        self.flushed = 0
        self.closed = False
        _Producer.instances.append(self)

    def send(self, topic: str, key: str | None = None, value: Any = None) -> Any:
        self.sent.append((topic, value))
        if self.failing:
            return _FailingFuture(RuntimeError("TopicAuthorizationFailedError: 主题无写权限"))
        return _OkFuture()

    def flush(self) -> None:
        self.flushed += 1

    def close(self) -> None:
        self.closed = True


@pytest.fixture()
def fake_kafka(monkeypatch: pytest.MonkeyPatch):
    module = types.ModuleType("kafka")
    module.TopicPartition = TopicPartition  # type: ignore[attr-defined]
    module.KafkaConsumer = _ProbeConsumer  # type: ignore[attr-defined]
    module.KafkaProducer = _Producer  # type: ignore[attr-defined]
    module.KafkaAdminClient = object  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kafka", module)
    _ProbeConsumer.instances.clear()
    _Producer.instances.clear()
    return module


def _connector() -> KafkaConnector:
    connector = KafkaConnector()
    connector.connect({"type": "kafka", "config": {"bootstrap_servers": ["127.0.0.1:9092"]}}, "")
    return connector


def _write_spec(**overrides: Any) -> WriteSpec:
    params: dict[str, Any] = {
        "table": "dfc_out",
        "match_keys": ["_key"],
        "batch_rows": 10,
    }
    params.update(overrides)
    return WriteSpec(**params)


def test_probe_assigns_all_partitions_at_once(fake_kafka: types.ModuleType) -> None:
    """O02：一次 `assign` 覆盖全部分区，不许逐个 assign 互相覆盖。"""
    connector = _connector()
    records = connector._peek("dfc_in", limit=1, timeout_ms=50)

    consumer = _ProbeConsumer.instances[-1]
    assert consumer.assign_calls == [[TopicPartition("dfc_in", 0), TopicPartition("dfc_in", 1)]], (
        f"分区分派被覆盖，实际 assign 调用 {consumer.assign_calls}"
    )
    assert records == [], "空主题的探针应返回空列表，而不是在 seek 处抛错"


def test_probe_returns_records_when_partitions_are_assigned(fake_kafka: types.ModuleType) -> None:
    """有消息时探针能读到（顺序按分区/位点由 broker 决定，这里只验证不丢）。"""
    connector = _connector()
    original = _ProbeConsumer.__init__

    def _init(self: _ProbeConsumer, **kwargs: Any) -> None:
        original(self, **kwargs)
        self._messages = [_Message(0, 0, "k0", {"v": 0}), _Message(1, 0, "k1", {"v": 1})]

    _ProbeConsumer.__init__ = _init  # type: ignore[method-assign]
    try:
        records = connector._peek("dfc_in", limit=2, timeout_ms=50)
    finally:
        _ProbeConsumer.__init__ = original  # type: ignore[method-assign]

    assert [record["_key"] for record in records] == ["k0", "k1"]


def test_write_reports_failure_instead_of_counting_rows(fake_kafka: types.ModuleType) -> None:
    """O03：Future 上的发送失败必须冒成 ConnError，不能记成写入成功。"""
    connector = _connector()
    _Producer.fail_all = True
    try:
        with pytest.raises(ConnError) as excinfo:
            connector.write_chunks(_write_spec(), [_chunk()])
    finally:
        _Producer.fail_all = False

    assert excinfo.value.kind == "unknown", excinfo.value.kind
    assert "写入失败" in str(excinfo.value), str(excinfo.value)


def test_write_counts_rows_only_after_ack(fake_kafka: types.ModuleType) -> None:
    """正常路径：全部 Future 成功后才计 1 行。"""
    connector = _connector()
    stats = connector.write_chunks(_write_spec(), [_chunk()])
    assert stats.rows_written == 1


def _schema() -> RowSchema:
    return RowSchema.from_platform_schema(
        {"fields": [{"name": "_key", "type": "string(8)", "nullable": True},
                    {"name": "value", "type": "int", "nullable": True}]}
    )


def _chunk():
    from dfc.runtime.connectors.base import CHUNK_KIND_DATA, Chunk

    return Chunk(
        kind=CHUNK_KIND_DATA,
        chunk_id="p-000000",
        ordinal=0,
        rows=[{"_key": "k1", "value": 1}],
        partition_id="p",
        schema=_schema(),
    ).seal()
