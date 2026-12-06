"""MQ 类 Connector：Kafka（架构 §3.3「一类一模块」，附录 D.1 八方法）。

设计要点：
- Kafka 是**持续源**：`read_chunks` 按 `block_max_latency_ms` 做时间封口（首条记录进入
  非空块起按单调时钟计时），空闲不发空块；批式源的时间封口由 `ReadSpec.block_latency_ms`
  控制，`time_seal=True` 由本类声明。
- 游标是分区 offset（`checkpoint_kind="offset"`），不是行的全序，因此 `stable_order=False`。
- 写回是按分区 key produce（§3.7：MQ 无幂等键，消费端去重）。
- 驱动 `kafka-python` 未安装时报 `ConnError("driver_missing")`，**不在 import 期崩溃**。
"""

from __future__ import annotations

import json
import time
from typing import Any, Iterable, Iterator

from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    DEFAULT_BLOCK_LATENCY_MS,
    MAX_SAMPLE_ROWS,
    BaseConnector,
    Chunk,
    ColumnMeta,
    ConnError,
    ProbeResult,
    ReadSpec,
    SampleResult,
    TableMeta,
    WriteSpec,
    WriteStats,
    eof_chunk,
    payload_bytes,
    payload_sha256,
)
from dfc.runtime.connectors.type_map import infer_declaration, row_adaptor


def _kafka_module() -> Any:
    try:
        import kafka  # type: ignore

        return kafka
    except Exception as exc:  # noqa: BLE001
        raise ConnError(
            "driver_missing",
            "服务端未安装 Kafka 驱动（kafka-python），该数据源只能保存、不能探测或读写",
            detail=str(exc)[:200],
        ) from exc


def _column_of(name: str, records: list[dict[str, Any]], index: int) -> ColumnMeta:
    """抽样一列的声明文本：MQ 没有表结构，只能按**全部**抽样值推断（不是只看首个非空值）。

    推断结果一定落在 `dfc.common.fieldtype` 的闭集内；说明（混合类型/全 NULL/结构值）
    放进 `comment`，不编造 `str`/`null`/`object` 这类闭集外 token。
    """
    values = [record.get(name) for record in records]
    kind, note = infer_declaration(values, where=name)
    return ColumnMeta(
        name=name,
        type=kind,
        nullable=any(value is None for value in values),
        ordinal=index + 1,
        comment=note or "",
    )


#: 消费组首次 join + 分区分配的等待上限（毫秒）。实测首次 join 要 2 s 以上，
#: 这段开销与「块内没有新数据就封口」的 `block_latency_ms` 是两件事，必须分开算：
#: 拿后者当前者会让首轮读直接返回空块（静默丢数据）。
JOIN_TIMEOUT_MS = 15000


def _bootstrap(endpoints: list[str]) -> str:
    values = [str(item).strip() for item in endpoints if str(item).strip()]
    if not values:
        raise ConnError("bad_request", "bootstrap_servers 不能为空")
    return ",".join(values)


def _decode(value: bytes | None) -> Any:
    if value is None:
        return None
    try:
        return json.loads(value.decode("utf-8"))
    except Exception:  # noqa: BLE001
        return value.decode("utf-8", "replace")


class KafkaConnector(BaseConnector):
    db_type = "kafka"
    can_write = True
    time_seal = True

    def __init__(self) -> None:
        super().__init__()
        self.config: dict[str, Any] = {}
        self.secret: str | None = None
        self.bootstrap = ""
        self._consumer: Any = None
        self._producer: Any = None
        #: 协作式停止：显式停止是有界收口（确认当前边界后补 EOF）；`close()` 是强制
        #: 取消，不承诺 EOF（见数据源块切分设计 §5 / A03）。
        self._stop_requested = False

    def request_stop(self) -> None:
        """请求当前持续读取在下一轮轮询边界受控结束。

        与 `close()` 的区别：`request_stop()` 让 `read_chunks` 把已缓冲的非空块封口、
        发布一轮完整读取事实并补一个 EOF 后自行退出；空闲超时本身绝不触发 EOF。
        """
        self._stop_requested = True

    # -- 连接 --------------------------------------------------------------- #
    def connect(self, ds: dict[str, Any], secret: str) -> None:
        self.doc(ds)
        _kafka_module()
        config = dict(ds.get("config") or {})
        endpoints = config.get("bootstrap_servers") or []
        self.bootstrap = _bootstrap(endpoints if isinstance(endpoints, list) else [endpoints])
        self.config = config
        self.secret = secret or None

    def _common_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "bootstrap_servers": self.bootstrap,
            "request_timeout_ms": max(self.connect_timeout, 5) * 1000,
            "api_version_auto_timeout_ms": max(self.connect_timeout, 5) * 1000,
        }
        protocol = str(self.config.get("security_protocol") or "PLAINTEXT").upper()
        kwargs["security_protocol"] = protocol
        if protocol.startswith("SASL"):
            kwargs["sasl_mechanism"] = self.config.get("sasl_mechanism") or "PLAIN"
            kwargs["sasl_plain_username"] = self.config.get("sasl_username")
            kwargs["sasl_plain_password"] = self.secret
        if protocol.endswith("SSL"):
            if self.config.get("ssl_ca"):
                kwargs["ssl_cafile"] = self.config["ssl_ca"]
        return kwargs

    def close(self) -> None:
        for holder in ("_consumer", "_producer"):
            client = getattr(self, holder, None)
            if client is not None:
                try:
                    client.close()
                except Exception:  # noqa: BLE001
                    pass
                setattr(self, holder, None)
        self._closed = True

    # -- 元数据 ------------------------------------------------------------- #
    def probe(self) -> ProbeResult:
        started = time.monotonic()
        _kafka_module()
        try:
            from kafka import KafkaAdminClient  # type: ignore

            admin = KafkaAdminClient(**self._common_kwargs())
            try:
                topics = admin.list_topics()
            finally:
                admin.close()
        except ConnError:
            raise
        except Exception as exc:  # noqa: BLE001
            # 这里只给底层原因，不自带「连接失败：」前缀：`meta/probe.py:167` 会把本 message
            # 包成 `ConnError("upstream", ...)` 后再统一加一次前缀，自带就会出现
            # 「连接失败：连接失败：…」的重复文案。
            return ProbeResult(ok=False, message=self.desensitize(str(exc))[:160])
        latency = int((time.monotonic() - started) * 1000)
        return ProbeResult(
            ok=True,
            latency_ms=latency,
            server_version="Kafka",
            message=f"连接成功（{latency} ms），可读取 {len(topics)} 个主题",
            can_metadata=True,
        )

    def list_tables(self) -> list[TableMeta]:
        _kafka_module()
        from kafka import KafkaAdminClient  # type: ignore

        admin = KafkaAdminClient(**self._common_kwargs())
        try:
            topics = sorted(admin.list_topics())
        finally:
            admin.close()
        return [TableMeta(schema="", name=topic) for topic in topics]

    def describe_table(self, schema: str, table: str) -> TableMeta:
        if not table:
            raise ConnError("bad_request", "主题名不能为空")
        sample = self._peek(table, limit=20, timeout_ms=self.query_timeout * 1000)
        names: list[str] = []
        for record in sample:
            for key in record:
                if key not in names:
                    names.append(key)
        if not names:
            # 主题存在但当前没有可读消息：只给列占位，不编造结构
            return TableMeta(schema="", name=table, comment="主题为空或无可读消息")
        columns = [_column_of(name, sample, index) for index, name in enumerate(names)]
        return TableMeta(schema="", name=table, columns=columns)

    def sample(
        self,
        schema: str,
        table: str,
        limit: int,
        order_by: list[str] | None = None,
    ) -> SampleResult:
        if not table:
            raise ConnError("bad_request", "主题名不能为空")
        size = max(1, min(int(limit or 0) or 50, MAX_SAMPLE_ROWS))
        started = time.monotonic()
        records = self._peek(table, limit=size + 1, timeout_ms=self.query_timeout * 1000)
        truncated = len(records) > size
        records = records[:size]
        names: list[str] = []
        for record in records:
            for key in record:
                if key not in names:
                    names.append(key)
        from dfc.common.codec import encode_value

        columns = [
            {
                "name": meta.name,
                "type": meta.type,
                "nullable": meta.nullable,
            }
            for meta in (_column_of(name, records, index) for index, name in enumerate(names))
        ]
        return SampleResult(
            columns=columns,
            rows=[[encode_value(record.get(name)) for name in names] for record in records],
            row_count=len(records),
            truncated=truncated,
            order_by=[],
            stable_order=False,
            ms=int((time.monotonic() - started) * 1000),
            chunk_hint="",
        )

    def _peek(self, topic: str, *, limit: int, timeout_ms: int) -> list[dict[str, Any]]:
        """从最早位点只读地读一小批消息（不改动消费组的 committed offset）。"""
        _kafka_module()
        from kafka import KafkaConsumer, TopicPartition  # type: ignore

        group = f"dfc-probe-{int(time.time() * 1000)}"
        consumer = KafkaConsumer(
            bootstrap_servers=self.bootstrap,
            group_id=group,
            enable_auto_commit=False,
            consumer_timeout_ms=timeout_ms,
            auto_offset_reset="earliest",
            value_deserializer=_decode,
            key_deserializer=lambda raw: raw.decode("utf-8", "replace") if raw else None,
            **{
                k: v
                for k, v in self._common_kwargs().items()
                if k not in ("request_timeout_ms", "bootstrap_servers")
            },
        )
        try:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                raise ConnError("not_found", f"主题 {topic} 不存在")
            # O02：`assign` 是**覆盖**语义，逐个分区调用只会留下最后一个分区，随后对
            # 未分派的分区 `seek_to_beginning` 会抛 IllegalStateError。一次分派全部分区。
            ordered = [TopicPartition(topic, p) for p in sorted(partitions)]
            consumer.assign(ordered)
            consumer.seek_to_beginning(*ordered)
            records: list[dict[str, Any]] = []
            for message in consumer:
                value = message.value
                if not isinstance(value, dict):
                    value = {"value": value}
                merged = {"_key": message.key, "_partition": message.partition, "_offset": message.offset}
                merged.update(value)
                records.append(merged)
                if len(records) >= limit:
                    break
            return records
        finally:
            consumer.close()

    # -- 读（执行面） ------------------------------------------------------- #
    def _await_assignment(self, consumer: Any, topic: str, group: str) -> list[Any]:
        """等消费组完成分区分配，返回已分配的分区（按分区号升序）。

        `consumer_timeout_ms` 只该管「块内暂无新记录」，不能顺带管首次 join；否则
        小 latency 下第一轮 `for message in consumer` 直接空转结束（静默 0 行）。
        """
        deadline = time.monotonic() + JOIN_TIMEOUT_MS / 1000.0
        while True:
            parts = sorted(consumer.assignment(), key=lambda item: item.partition)
            if parts:
                return parts
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                raise ConnError(
                    "upstream",
                    f"Kafka 消费组 {group} 在 {JOIN_TIMEOUT_MS} ms 内没有拿到分区分配",
                    detail=f"topic={topic} broker={self.bootstrap}",
                )
            consumer.poll(timeout_ms=min(200, remaining_ms))

    def _seek_from(self, consumer: Any, parts: list[Any], start_after: list[Any], topic: str) -> None:
        """按 `start_after = [partition, next_offset]` 复位位点；缺失的分区从最早开始。

        位点取 `record_range["offsets"]` 里记的「下一条待读 offset」（写入时是
        `message.offset + 1`），所以直接 `seek` 到该值即可，语义与块边界一致。
        """
        from kafka import TopicPartition  # type: ignore

        try:
            partition = int(start_after[0])
            offset = int(start_after[1])
        except (IndexError, TypeError, ValueError) as exc:
            raise ConnError(
                "bad_request",
                "Kafka 的 start_after 必须是 [partition, next_offset]",
                detail=str(exc)[:200],
            ) from exc
        matched = False
        for part in parts:
            if part.partition == partition:
                consumer.seek(TopicPartition(topic, partition), max(0, offset))
                matched = True
            else:
                consumer.seek_to_beginning(part)
        if not matched:
            # 该分区已不在分配里（缩容/重平衡）：整组复位到最早，保证不漏读
            consumer.seek_to_beginning(*parts)

    def read_chunks(self, spec: ReadSpec) -> Iterator[Chunk]:
        _kafka_module()
        from kafka import KafkaConsumer  # type: ignore

        topic = spec.table
        if not topic:
            raise ConnError("bad_request", "Kafka 读取必须指定主题（table）")
        block_rows, block_bytes = spec.limits()
        latency_ms = spec.block_latency_ms or DEFAULT_BLOCK_LATENCY_MS
        group = self.config.get("group_id") or f"dfc-{spec.partition_id}"
        params = spec.params if isinstance(spec.params, dict) else {}
        read_mode = str(params.get("read_mode") or "continuous").strip().lower()
        if read_mode not in ("continuous", "bounded"):
            raise ConnError(
                "bad_request",
                f"未知 Kafka 读取模式：{read_mode!r}（只支持 continuous / bounded）",
            )
        # A03：持续订阅（长任务）与有界截止（资源刷新/快照）必须分开。持续模式把
        # `consumer_timeout_ms` 空闲超时当作「本轮轮询结束」而不是数据结束。
        bounded = read_mode == "bounded"
        self._stop_requested = False

        consumer = KafkaConsumer(
            bootstrap_servers=self.bootstrap,
            group_id=group,
            enable_auto_commit=False,
            consumer_timeout_ms=latency_ms,
            auto_offset_reset="earliest",
            value_deserializer=_decode,
            key_deserializer=lambda raw: raw.decode("utf-8", "replace") if raw else None,
            **{
                k: v
                for k, v in self._common_kwargs().items()
                if k not in ("request_timeout_ms", "bootstrap_servers")
            },
        )
        self._consumer = consumer
        # 没有订阅就没有 assignment：`for message in consumer` 只会空转到超时（静默 0 行）。
        consumer.subscribe([topic])
        parts = self._await_assignment(consumer, topic, group)
        if spec.start_after:
            self._seek_from(consumer, parts, list(spec.start_after), topic)
        else:
            consumer.seek_to_beginning(*parts)
        ordinal = 0
        started = time.monotonic()
        pending: list[dict[str, Any]] = []
        pending_bytes = 0
        # 源值（JSON 里的整数/结构体/时间文本）先按冻结 kind 适配，做不到就失败关闭。
        adapt_row = row_adaptor(spec.row_schema) if spec.row_schema is not None else None
        block_started: float | None = None
        reason = "rows"
        offsets: dict[str, int] = {}
        assigned_partitions = [part.partition for part in parts]

        def publish_facts(
            *, healthy: bool, complete_cycle: bool, seen: set[int]
        ) -> None:
            """刷新逐分区读取事实（D-115），供 runner 随进度上报、下游聚合判空读。

            - `healthy=False`：本轮读取失败，事实一律不可信（`poll_ok=False` ⇒ 未知）；
            - `complete_cycle=True`：一轮轮询已正常收口（到达 `consumer_timeout_ms` 空闲
              超时），未出现在 `seen` 里的已分配分区就是「成功空读」（`records=0`）；
            - 轮询进行中：已见到的分区 `records=1`（有来数），其余暂记 `None`（未知）。
            """
            facts: list[dict[str, Any]] = []
            for partition in assigned_partitions:
                if not healthy:
                    records: int | None = None
                elif complete_cycle:
                    records = 1 if partition in seen else 0
                else:
                    records = 1 if partition in seen else None
                facts.append(
                    {
                        "partition": str(partition),
                        "assigned": True,
                        "poll_ok": healthy,
                        "records": records,
                        "paused": False,
                        "backpressure": False,
                    }
                )
            self.read_facts = facts
            self.read_facts_at = time.time()

        # 分配完成：先发布「已稳定分配、尚未完成一轮健康轮询」的事实
        # （`records=None` ⇒ 下游判未知，既不误报也不误解除）。
        publish_facts(healthy=True, complete_cycle=False, seen=set())

        def flush() -> Chunk:
            nonlocal ordinal, pending, pending_bytes, block_started, reason
            chunk = Chunk(
                kind=CHUNK_KIND_DATA,
                chunk_id=f"{spec.partition_id}-{ordinal:06d}",
                ordinal=ordinal,
                rows=pending,
                partition_id=spec.partition_id,
                record_range={
                    "offsets": dict(offsets),
                    "order_by": ["_partition", "_offset"],
                    "rows": len(pending),
                },
                close_reason=reason,
                source_version={"topic": topic, "group_id": group},
                schema=spec.row_schema,
            ).seal()
            ordinal += 1
            pending, pending_bytes, block_started, reason = [], 0, None, "rows"
            return chunk

        def make_eof() -> Chunk:
            return eof_chunk(
                chunk_id=f"{spec.partition_id}-eof",
                partition_id=spec.partition_id,
                rebuild_spec={
                    "topic": topic,
                    "group_id": group,
                    "offsets": dict(offsets),
                    "rows": ordinal,
                    "elapsed_ms": int((time.monotonic() - started) * 1000),
                },
            )

        try:
            while True:
                # 一轮 = 一次 `consumer_timeout_ms` 为界的轮询；持续模式下每轮收口后
                # 继续下一轮，只有有界截止或显式停止才结束流。
                round_seen: set[int] = set()
                for message in consumer:
                    if self._stop_requested:
                        # 冻结在当前边界：这条已拉出的消息不并入本块，offsets 也未推进。
                        break
                    value = message.value
                    if not isinstance(value, dict):
                        value = {"value": value}
                    merged = {
                        "_key": message.key,
                        "_partition": message.partition,
                        "_offset": message.offset,
                        "_ts": message.timestamp,
                    }
                    merged.update(value)
                    if adapt_row is not None:
                        merged = adapt_row(merged)
                    size = payload_bytes([merged], spec.row_schema)
                    if pending and pending_bytes + size > block_bytes:
                        reason = "bytes"
                        yield flush()
                    pending.append(merged)
                    pending_bytes += size
                    offsets[str(message.partition)] = message.offset + 1
                    round_seen.add(message.partition)
                    publish_facts(healthy=True, complete_cycle=False, seen=round_seen)
                    if block_started is None:
                        block_started = time.monotonic()
                    if len(pending) >= block_rows:
                        reason = "rows"
                        yield flush()
                        continue
                    if pending_bytes >= block_bytes:
                        reason = "bytes"
                        yield flush()
                        continue
                    if block_started is not None and (time.monotonic() - block_started) * 1000 >= latency_ms:
                        reason = "time"
                        yield flush()
                # 一轮轮询正常收口（到达 consumer_timeout_ms 的空闲超时）：本轮没见到
                # 任何消息的已分配分区就是「成功空读」（records=0），这是无数据判定
                # 需要的可信事实；本轮流过消息的分区仍记 records=1（有来数）。
                if pending:
                    # A03：持续模式空闲只把当前非空块按时间封口，绝不发 EOF；有界模式
                    # 到截止点，或显式停止已冻结边界，才允许结束本轮读取。
                    reason = "eof" if bounded or self._stop_requested else "time"
                    yield flush()
                publish_facts(healthy=True, complete_cycle=True, seen=round_seen)
                if bounded or self._stop_requested:
                    yield make_eof()
                    return
        except Exception:
            # 读取/轮询失败：本轮事实不可信（poll_ok=False ⇒ 下游判未知，既不按空读
            # 触发告警，也不按空读解除已有告警）。
            publish_facts(healthy=False, complete_cycle=False, seen=round_seen)
            raise
        finally:
            consumer.close()
            self._consumer = None

    # -- 写（执行面） ------------------------------------------------------- #
    def write_chunks(self, spec: WriteSpec, chunks: Iterable[Chunk]) -> WriteStats:
        _kafka_module()
        from kafka import KafkaProducer  # type: ignore

        topic = spec.table
        if not topic:
            raise ConnError("bad_request", "Kafka 写回必须指定主题（table）")
        match_keys = list(spec.match_keys) or []
        if not match_keys:
            raise ConnError("bad_request", "MQ 写回必须指定分区 key（match_keys），否则消费端无法去重")
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            acks="all",
            retries=3,
            linger_ms=5,
            request_timeout_ms=max(self.query_timeout, 30) * 1000,
            key_serializer=lambda text: str(text).encode("utf-8"),
            value_serializer=lambda payload: json.dumps(
                payload, ensure_ascii=False, default=str
            ).encode("utf-8"),
            **{
                k: v
                for k, v in self._common_kwargs().items()
                if k not in ("request_timeout_ms", "bootstrap_servers")
            },
        )
        self._producer = producer
        started = time.monotonic()
        written = 0
        batches = 0
        try:
            batch: list[dict[str, Any]] = []

            futures: list[Any] = []

            def send() -> int:
                nonlocal batches, written
                for record in batch:
                    key = "|".join(str(record.get(field)) for field in match_keys)
                    futures.append(producer.send(topic, key=key, value=record))
                producer.flush()
                # O03：`flush()` 只保证「已交给 broker 的都回来了」，单条失败记在
                # `send()` 返回的 Future 上。不逐个取结果就会把失败条数算成写入成功。
                for future in futures:
                    if future is not None:
                        future.get(timeout=max(self.query_timeout, 30))
                futures.clear()
                count = len(batch)
                written += count
                batches += 1
                batch.clear()
                return count

            for chunk in chunks:
                if chunk.is_eof:
                    continue
                for record in chunk.rows:
                    batch.append(record)
                    if len(batch) >= spec.batch_rows:
                        send()
            if batch:
                send()
        except Exception as exc:  # noqa: BLE001
            raise ConnError("unknown", f"MessageProducer 写入失败：{self.desensitize(str(exc))[:160]}") from exc
        finally:
            try:
                producer.close()
            finally:
                self._producer = None
        return WriteStats(rows_written=written, batches=batches, ms=int((time.monotonic() - started) * 1000))


__all__ = ["KafkaConnector"]