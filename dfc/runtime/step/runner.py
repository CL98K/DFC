"""step 子进程的块循环：source → transform → sink（§2.5、§3.6–3.8）。

三条硬规则，代码里逐条看得见：

1. **执行面与配置面永不共用连接池**（§3.8 硬规则一、附录 D.2）：每次 `run()` 都
   `build(ds_type)` 造新 connector、`connect()`、结束时 `close()`，不复用任何池。
2. **块上限从 `dfc_setting` 读**（`plan.load_limits`），模型只能把块调小、不能调大。
3. **每块必须 `seal()` 并算 `payload_sha256`，`dfc_exec_chunk` 只落摘要**（§10 第一条）。

一处「为什么这么绕」的说明：connector 是同步的（八方法签名固定，附录 D.1），而
DB 写入是异步的。这里给每个 connector 配一个**单线程**执行器：连接对象不是任意
线程安全的，但同一连接的所有调用必须落在同一线程；source 和 sink 各用一个线程，
这样 source 阻塞在「等下一块」时 sink 仍能写（否则长事务式串行会拖垮吞吐）。
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Sequence

from dfc.common import rowschema
from dfc.common.ids import new_trace_id
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    ENCODING_VERSION,
    RETRY_BACKOFF_SECONDS,
    Chunk,
    ConnError,
    WriteStats,
    decode_payload,
    payload_blob,
    payload_bytes,
    payload_digest,
    payload_sha256,
)
from dfc.runtime.operators import OperatorChain, compile_chain
from dfc.runtime.operators.expr import EvalExecution
from dfc.runtime.operators.builtin import OperatorError
from dfc.runtime.step import store
from dfc.runtime.step.connectors import build_connector
from dfc.runtime.step.resource_input import StepInputs, open_step_inputs
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan, load_limits
from dfc.runtime.transport.protocol import (
    OUTPUT_EDGE,
    Bus,
    TransportError,
    decode_headers,
    durable_name,
    subject_for,
)

log = logging.getLogger("dfc.runtime.step")

#: step 终态（§6.2 状态机）；`rejected`/`lost` 由父进程判定，子进程只报前三个
STEP_SUCCEEDED = "succeeded"
STEP_FAILED = "failed"
STEP_CANCELLED = "cancelled"

#: 重试次数上限（`RETRY_BACKOFF_SECONDS` 长度即重试次数，§3.9）
MAX_RETRIES = len(RETRY_BACKOFF_SECONDS)


#: 写目标（sink）单次写入的超时（秒）。connector 的同步写没有自带超时，目标端挂住
#: 时整步会一直卡着不报错；超过这个时间判本步失败，让失败可见、槽位能归还
#: （D-229 sink 超时，task-143）。60 秒远大于正常单批写入，又远小于失联判定量级。
SINK_WRITE_TIMEOUT_SECONDS = 60.0

#: R18：目标标识里绝不能出现的键（凭据只走 `SinkPlan.secret`，不进收据/幂等键）。
_SECRET_KEYS = frozenset({"secret", "password", "passwd", "token", "access_key"})

#: 步骤输出边的名字：定义在 `dfc/runtime/transport/protocol.py`（放置期与运行期必须
#: 拼出同一个名字，见该处注释）。这里保留同名模块属性，`runner.OUTPUT_EDGE` 照旧可用。

#: 块消息头（值由 `transport.encode_headers` 做 JSON 编码）。消费侧只信这些头：
#: 载荷可以重解码，业务键（执行/步/分区/块号）解错就是另一条边了。
HDR_KIND = "chunk_kind"
HDR_CHUNK_ID = "chunk_id"
HDR_PARTITION = "partition_id"
HDR_ORDINAL = "ordinal"
HDR_ENCODING = "encoding_version"
HDR_SHA256 = "payload_sha256"
HDR_BYTES = "payload_bytes"
HDR_ROWS = "row_count"
HDR_STEP_ID = "step_id"

#: 消费端单次等消息的上限（秒）。超时只代表「这一会儿没消息」，消费循环接着判 EOF。
BUS_IDLE_TIMEOUT_SECONDS = 0.5
#: 收到 EOF 之后等位点落定的上限（秒）。落不下来就是消费腿没确认：宁可报错，也不假装完成。
BUS_EOF_ACK_TIMEOUT_SECONDS = 30.0

#: 生产入口（`worker/child.py`）用的开关：为真时**必须**有总线，否则直接失败。
#: 直连账本（落库即 `PUBLISHED`）只允许在 dev/test 里由调用方显式选择。
REQUIRE_BUS_ERROR = (
    "生产执行面必须经数据总线：本次 step 没有拿到 Bus（`build_bus` 未配置），"
    "拒绝以「落库即已发布」的方式直连账本（`接口契约.md:1279`）"
)


@dataclass
class StepRunResult:
    """一次 step 运行的结果。父进程靠它推进 `dfc_exec_step` 与执行汇总。"""

    status: str
    blocks_in: int = 0
    blocks_out: int = 0
    rows: int = 0
    bytes_out: int = 0
    elapsed_ms: int = 0
    fail_kind: str | None = None
    fail_reason: str | None = None
    alert_id: str | None = None
    chunks: list[dict[str, Any]] = field(default_factory=list)
    last_offset: dict[str, Any] | None = None

    @property
    def ok(self) -> bool:
        return self.status == STEP_SUCCEEDED

    def to_json(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "blocks_in": self.blocks_in,
            "blocks_out": self.blocks_out,
            "rows": self.rows,
            "bytes_out": self.bytes_out,
            "elapsed_ms": self.elapsed_ms,
            "fail_kind": self.fail_kind,
            "fail_reason": self.fail_reason,
            "alert_id": self.alert_id,
            "chunks": list(self.chunks),
            "last_offset": self.last_offset,
        }


class _SyncWorker:
    """把一个同步 connector 固定在自己的单线程上调用（连接不跨线程）。"""

    def __init__(self, name: str) -> None:
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix=name)

    async def call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, functools.partial(fn, *args, **kwargs))

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


async def call_with_retry(
    worker: _SyncWorker,
    fn: Callable[..., Any],
    *args: Any,
    action: str,
    backoff: Sequence[float] = RETRY_BACKOFF_SECONDS,
    sleep: Callable[[float], Any] = asyncio.sleep,
    on_retry: Callable[[int, ConnError], None] | None = None,
    **kwargs: Any,
) -> Any:
    """按 §3.9 分类重试：只有 `network`/`overload` 重试，其余立即失败。

    `RETRY_BACKOFF_SECONDS=(1,4,16)` 就是「重试 3 次」的退避表；`backoff`/`sleep`
    可注入是为了让测试不真的睡 21 秒，生产路径用的是默认值。
    """
    attempt = 0
    while True:
        try:
            return await worker.call(fn, *args, **kwargs)
        except ConnError as exc:
            if not exc.retryable or attempt >= len(backoff):
                raise
            if on_retry is not None:
                on_retry(attempt + 1, exc)
            await sleep(float(backoff[attempt]))
            attempt += 1


def _plan_row_schema(plan_step: Any) -> Any:
    """本步骤**入边块**的行 schema（§6.3.3）。

    先取变换链的输入声明（上游块的列序/类型就是它），没有才退到源计划冻结的
    `read_spec.row_schema`。两者都没有就返回 `None`，由 `decode_payload` 明确报错
    —— 不按样本、不按列名猜。
    """
    transform = getattr(plan_step, "transform", None)
    if transform is not None:
        fields = transform.schema_fields()
        if fields:
            try:
                return rowschema.RowSchema.from_platform_schema(fields)
            except rowschema.RowCodecError:
                return None
    source = getattr(plan_step, "source", None)
    if source is not None:
        from dfc.runtime.step.plan import _row_schema_of

        return _row_schema_of((getattr(source, "read_spec", None) or {}).get("row_schema"))
    return None


def resplit(
    rows: list[dict[str, Any]], limits: ChunkLimits, schema: Any
) -> list[list[dict[str, Any]]]:
    """把变换后的行按块上限重新切块（§3.6：DATA 输出 0..N 重切）。

    filter 可能让一块变成 0 行（此时返回空列表，**不是错误**，§C.2.5），aggregate
    可能让一块变成 1 行；所以这里必须能返回 [], [rows], [a,b] 三种情况。
    """
    if not rows:
        return []
    if schema is None:
        raise ConnError(
            "encoding",
            "重切块缺少冻结行 schema（§6.3.3 要求 payload 绑定 dfc-row-schema-v1 摘要），"
            "拒绝按猜测的列序/类型编码",
        )
    #: envelope 固定开销（版本串 + schema 摘要 + 行数组头）；行数组头按 5 字节保守取。
    envelope = len(rowschema.encode_payload(schema, [])) - 1 + 5
    batches: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_bytes = 0
    for row in rows:
        size = len(schema.encode_row(row))
        if current and (len(current) >= limits.block_rows or envelope + current_bytes + size > limits.block_bytes):
            batches.append(current)
            current, current_bytes = [], 0
        current.append(row)
        current_bytes += size
    if current:
        batches.append(current)
    return batches


def ledger_chunk_id(plan_id: str, chunk_id: str) -> str:
    """`dfc_source_chunk.chunk_id` 用的稳定块号：计划身份 + 源侧逻辑块号。

    `数据源块切分设计.md:21` 规定源 DATA 稳定 ID 由「冻结执行/step/计划 + partition +
    分区内连续序号」构成，`base.sql:4953` 也把 `chunk_id` 建成**全局唯一**
    （`dfc_source_chunk_chunk_id_key`）。但 SQL connector 产出的只是
    `__single__-000000` / `__single__-eof`（`connectors/sql.py:488`、`:504`）——同一条流程
    的每次执行都是这串，于是第二次执行起整行 `ON CONFLICT DO NOTHING` 被静默吞掉，
    下游 `read_frozen_inputs` 只看到一个空计划 → A05「上游还没有冻结块」。

    这里把计划身份并进块号：同一计划重放恒得同一 ID（幂等），不同计划互不相撞。
    """
    return f"{plan_id}.{chunk_id}"


def _decode_frozen_chunk(entry: dict[str, Any], schema: Any) -> Chunk:
    """把一条 `dfc_source_chunk` 记录解成入边块（A05）。

    字节可能在 `payload`（父进程直读），也可能只有 `payload_ref`
    （IPC 回传，`read_spooled_payload` 会校验路径规范 + 长度 + 摘要，不符即 `StoreCallError`）。
    """
    blob = entry.get("payload")
    if blob is None:
        ref = entry.get("payload_ref")
        if not ref:
            raise ValueError(f"冻结块 {entry.get('chunk_id')} 既没有载荷也没有 spool 描述")
        from dfc.runtime.step import remote_store

        blob = remote_store.read_spooled_payload(dict(ref))
    rows = decode_payload(bytes(blob), str(entry.get("encoding_version") or ""), schema)
    return Chunk(
        kind=CHUNK_KIND_DATA,
        chunk_id=str(entry["chunk_id"]),
        ordinal=int(entry["ordinal"]),
        rows=rows,
        partition_id=str(entry.get("partition_id") or "__single__"),
        record_range=dict(entry.get("record_range") or {}),
        source_version=dict(entry.get("source_version") or {}),
        encoding_version=str(entry.get("encoding_version") or ""),
        payload_sha256=str(entry.get("payload_sha256") or ""),
        payload=bytes(blob),
    )


class _FrozenInputs:
    """按 `(partition_id, ordinal)` 顺序分页读上游冻结块的游标（A05）。

    只认同一 `dfc_source_plan` 写定的块：本执行没有上游源计划（纯 sink）时立刻结束；
    有上游源计划但还没有冻结块 / 块没封口时，`store.read_frozen_inputs` 已经抛错——
    这里绝不回退去重新读源，那正是 A05 要消灭的「源变了重跑就不是同一批」的路径。
    """

    #: 每页块数；帧里走 spool 描述，不塞字节
    PAGE = 32

    def __init__(self, db: Any, plan: StepPlan, *, spool: bool = False) -> None:
        self.db = db
        self.plan = plan
        self.spool = spool
        self.upstream_step_id: str | None = None
        self._buffer: list[Chunk] = []
        self._after_partition = ""
        self._after_ordinal = -1
        self._final = False
        self._sealed = False
        #: 入边块的行 schema：解上游载荷时绑定（缺失则解码明确报错，不猜）。
        self.row_schema: Any = _plan_row_schema(plan)

    async def _fill(self) -> None:
        page = await store.read_frozen_inputs(
            self.db,
            execution_id=self.plan.execution_id,
            step_id=self.plan.step_id,
            after_partition=self._after_partition,
            after_ordinal=self._after_ordinal,
            limit=self.PAGE,
            spool=self.spool,
        )
        self.upstream_step_id = page.get("upstream_step_id")
        if self.upstream_step_id is None:
            # 纯 sink step：本执行没有任何上游源计划，入边为空。
            self._final = True
            return
        chunks = list(page.get("chunks") or [])
        for entry in chunks:
            self._buffer.append(_decode_frozen_chunk(entry, self.row_schema))
        if chunks:
            last = chunks[-1]
            self._after_partition = str(last["partition_id"])
            self._after_ordinal = int(last["ordinal"])
        self._sealed = bool(page.get("sealed"))
        if page.get("final"):
            self._final = True

    async def next_chunk(self) -> Chunk | None:
        """下一块；读尽返回 None（调用方据此发 EOF）。"""
        while not self._buffer:
            if self._final:
                if self.upstream_step_id is not None and not self._sealed:
                    # 上游还没封口：说明本次执行的提取阶段没跑完。此时收尾会写出少一截的批次，
                    # 宁可这一步失败，也不把「半批数据」当成整批（A05）。
                    raise ValueError(
                        "上游冻结块还没有封口（缺少 kind='EOF' 的结束标记），"
                        f"step {self.plan.step_id} 不能就此收尾（A05）"
                    )
                return None
            await self._fill()
            if self._final and not self._buffer:
                continue
        return self._buffer.pop(0)


class _BusInputs:
    """经数据总线读上游块的游标（D1：执行面必须经总线，`接口契约.md:1279`）。

    与 `_FrozenInputs` 的差别只有一处，但它就是 D1 的关键：**确认点在哪一秒**。

    `_FrozenInputs` 的分页游标由调用方的位置决定，读到即算读到；总线上的块则是
    at-least-once：`LocalBus.consume` 与 `NatsBus.consume` 都是「把消息 yield 给调用方，
    生成器恢复执行时才 ack/写位点」（`local_backend.py:6`、`nats_backend.py:8`）。
    所以这里让「块循环取走这一块」成为确认时机：下一次 `next_chunk()` 恢复生成器，
    上一块的位点才落定——崩溃在这之间会让 broker 重投同一块（同 `chunk_id`，ledger 侧
    `ON CONFLICT DO NOTHING` + 同 `msg_id` 去重），不会把半批数据当整批。

    另外 EOF 是独立控制消息（§8.2.4）。块循环收到 EOF 就直接 break，没人再恢复生成器，
    于是 EOF 自己的位点永远落不下、`bus.eof()` 永远为假。这里收到 EOF 后主动再推一次
    生成器（有上限，不许无限等），把 EOF 的 ACK 落定再返回，让「封口」这件事在消费腿
    也留下确认。
    """

    def __init__(
        self,
        bus: Bus,
        *,
        execution_id: str,
        upstream_step_id: str,
        step_id: str,
        row_schema: Any = None,
    ) -> None:
        self.bus = bus
        self.execution_id = execution_id
        self.upstream_step_id = upstream_step_id
        self.step_id = step_id
        # 载荷解码必须用**冻结**的行 schema（§6.3.3）：总线只送字节，列序/类型全在
        # 计划里冻结。缺了它 `_decode` 会在 `decode_payload` 前就 AttributeError，
        # 或者退化成按样本猜列（附录 D.3 明令禁止）。
        self.row_schema = row_schema
        # 没有上游入边时不拼 subject：`subject_for` 会拒绝空段，而纯 sink step 本来就
        # 没有可消费的边（`empty()` 立刻 EOF），不该为了拼个名字先抛 bad_subject。
        self.subject = (
            subject_for(execution_id, upstream_step_id, OUTPUT_EDGE) if upstream_step_id else ""
        )
        self.group = durable_name(step_id, OUTPUT_EDGE)
        self.consumed = 0
        self.last_seq = 0
        self._gen: Any = None
        self._done = False

    @classmethod
    def empty(cls, bus: Bus, *, execution_id: str, step_id: str) -> "_BusInputs":
        """没有上游入边（纯 sink step）：立刻没有块可读，由块循环自己造 EOF。"""
        item = cls(bus, execution_id=execution_id, upstream_step_id="", step_id=step_id)
        item._done = True
        return item

    async def _iterator(self) -> AsyncIterator[tuple[int, Chunk]]:
        async for seq, payload, headers in self.bus.consume(
            self.subject,
            self.group,
            follow=True,
            idle_timeout=BUS_IDLE_TIMEOUT_SECONDS,
            batch=1,
        ):
            yield int(seq), self._decode(int(seq), payload, headers)

    def _decode(self, seq: int, payload: bytes, headers: dict[str, Any]) -> Chunk:
        blob = bytes(payload)
        chunk_id = str(headers.get(HDR_CHUNK_ID) or f"{self.upstream_step_id}.{seq}")
        kind = str(headers.get(HDR_KIND) or CHUNK_KIND_DATA)
        if kind == CHUNK_KIND_EOF:
            return Chunk(
                kind=CHUNK_KIND_EOF,
                chunk_id=chunk_id,
                ordinal=None,
                partition_id=str(headers.get(HDR_PARTITION) or "__single__"),
                close_reason="eof",
            )
        digest = str(headers.get(HDR_SHA256) or "")
        if digest and payload_digest(blob) != digest:
            # 摘要不符就是坏块：换一份字节重算摘要会把它洗成「好块」。
            raise ValueError(
                f"总线块 {chunk_id} 载荷摘要不符：头里是 {digest}，实到 {payload_digest(blob)}"
            )
        encoding = str(headers.get(HDR_ENCODING) or "")
        return Chunk(
            kind=kind,
            chunk_id=chunk_id,
            ordinal=int(headers.get(HDR_ORDINAL) or 0),
            rows=decode_payload(blob, encoding, self.row_schema),
            partition_id=str(headers.get(HDR_PARTITION) or "__single__"),
            close_reason="rows",
            encoding_version=encoding or ENCODING_VERSION,
            payload_sha256=digest,
            payload=blob,
        )

    async def next_chunk(self) -> Chunk | None:
        if self._done:
            return None
        if self._gen is None:
            self._gen = self._iterator()
        try:
            seq, chunk = await self._gen.__anext__()
        except StopAsyncIteration:
            self._done = True
            return None
        self.last_seq = max(self.last_seq, seq)
        self.consumed += 1
        if chunk.is_eof:
            await self._ack_last()
        return chunk

    async def _ack_last(self) -> None:
        """恢复一次生成器，让上一条（EOF）消息落位点 = 消费腿的最终 ACK。"""
        if self._gen is None:
            return
        try:
            await asyncio.wait_for(self._gen.__anext__(), timeout=BUS_EOF_ACK_TIMEOUT_SECONDS)
        except StopAsyncIteration:
            self._done = True
        except asyncio.TimeoutError:
            # 位点没落定就说完成，等于把「没确认」写成「已确认」。
            raise ValueError(
                f"消费 {self.subject} 的 EOF 后 {BUS_EOF_ACK_TIMEOUT_SECONDS:.0f}s 内没有拿到确认"
                "（消费腿位点未推进），不能当作已消费完成"
            ) from None
        else:  # pragma: no cover - EOF 之后还来数据块说明上游封口后又发布，属异常
            raise ValueError(f"消费 {self.subject} 在 EOF 之后仍收到数据块")
        finally:
            await self.close()

    async def close(self) -> None:
        if self._gen is not None:
            gen, self._gen = self._gen, None
            try:
                await gen.aclose()
            except Exception:  # pragma: no cover - 关流失败不该盖住业务结论
                log.warning("关闭总线消费流失败：%s", self.subject, exc_info=True)


class StepRunner:
    """一个 step 的子进程执行体。`run()` 返回即代表 sink 已提交（final flush 成功）。"""

    def __init__(
        self,
        db: Any,
        plan: StepPlan,
        *,
        worker: str = "",
        limits: ChunkLimits | None = None,
        retry_backoff: Sequence[float] = RETRY_BACKOFF_SECONDS,
        sleep: Callable[[float], Any] = asyncio.sleep,
        stage_payload: bool = False,
        should_stop: Callable[[], bool] | None = None,
        on_progress: Callable[[dict[str, Any]], None] | None = None,
        bus: Bus | None = None,
        require_bus: bool = False,
        lookup_resolver: Callable[..., Any] | None = None,
    ) -> None:
        self.db = db
        self.plan = plan
        self.worker = worker or plan.worker
        self.trace_id = plan.trace_id or new_trace_id()
        #: 执行面数据总线（D1）。有它就不再把源块直连落成 PUBLISHED，而是走
        #: `PREPARED → 实际 PubAck → PG 确认 → checkpoint`；`require_bus` 是生产入口
        #: 的 fail-closed 开关：没拿到总线时拒绝以「落库即已发布」的方式跑下去。
        self.bus = bus
        self.require_bus = bool(require_bus)
        #: R19：注入给 `lookup` 算子的维表解析器（`(base, table, key) -> [row]`）。
        #: 算子不做 IO（C.2.4.3），所以解析器只能由上层给；没给而 step 里又有 lookup
        #: 时，`_compile_chain` 开跑前就明确失败——不能把「没解析器」当「维表为空」。
        self.lookup_resolver = lookup_resolver
        #: 本 step 输出边的总线序号（发布腿 checkpoint），供收尾日志/诊断使用。
        self.published_seq: int = 0
        #: 最近一次源侧「连续确认前缀」（`store.source_publish_checkpoint` 的返回值）。
        #: 只有前缀连续才算进度，所以它不能由 `published_seq` 推出来（R13）。
        self.publish_checkpoint: dict[str, Any] = {}
        self._limits = limits
        self.retry_backoff = tuple(retry_backoff)
        self._sleep = sleep
        #: 是否把载荷暂存进 `dfc_transform_chunk`（总线 prepare 半步才需要）
        self.stage_payload = stage_payload
        self.should_stop = should_stop
        #: 每提交一个块回调一次，父进程据此推 `dfc_exec_step` 计数与 IPC 收据（§6.2.3）
        self.on_progress = on_progress
        self.chain: OperatorChain | None = None
        self._chunks: list[dict[str, Any]] = []
        self._alerted = False
        #: 每输出分区的下一个 `output_index`（§A.1.5.2「output_index 在 step 输出分区内连续」）。
        #: 不能用「块内序号」：`dfc_transform_chunk` 主键含 output_index，块内从 0 重来会让
        #: 第二个输入块的产出撞上主键、被 `ON CONFLICT DO NOTHING` 静默丢弃（实跑只暂存了首块）。
        self._output_index: dict[str, int] = {}
        #: 源 connector 实例，用于读取它维护的逐分区读取事实（D-115）；批式源或
        #: 未打开源时为 None。
        self._source_connector: Any = None
        #: 本步骤的冻结资源输入（父进程物化的只读 mmap，D-160）。清单不存在时是空集合
        #: （该步骤没有冻结资源输入）；清单是毒清单或产物摘要不符则 `open_step_inputs` 抛。
        self.inputs: StepInputs | None = None
        #: 写 sink 超时后就放弃这个 sink 线程：它可能还卡在写里，close 会跟着挂住。
        self._sink_abandoned = False
        #: R18：已判「提交结果未知」的块（`partition_id`, `chunk_id`）。写目标超时后目标端可能
        #: 已经提交了这批行，账本只能显式停在 BLOCKED_UNKNOWN（设计 A.1.5.4 / §6.3.5）；
        #: 此后的同一块**不得**再提交、也**不得**记 SUCCEEDED——换 key 重写等于把一次副作用
        #: 做成两次（审计 R18：`runner.py:1045-1085` 超时弃线程但线程仍可能完成）。
        self._unknown_effects: set[tuple[str, str]] = set()
        #: A05：transform/load 的输入是本次执行的**上游冻结块**（`数据源块切分设计.md:19`），
        #: 由 `_open_frozen_inputs` 打开；提取阶段（有 `plan.source`）为 None。
        self._frozen: _FrozenInputs | _BusInputs | None = None
        self._source_ledger_ready = False

    # -- 生命周期 ------------------------------------------------------------ #
    async def run(self) -> StepRunResult:
        """跑完一个 step；任何异常都折成 `StepRunResult`，不把 traceback 抛给父进程。"""
        started = time.monotonic()
        limits = self._limits or await load_limits(self.db)
        self._limits = limits
        source_worker: _SyncWorker | None = None
        source: Any = None
        sink_worker: _SyncWorker | None = None
        sink: Any = None
        cursor: Any = None
        blocks_in = 0
        blocks_out = 0
        rows_total = 0
        bytes_out = 0
        last_offset: dict[str, Any] | None = None
        try:
            if self.plan.require_bus and self.bus is None:
                # 生产角色：拿不到 Bus 就必须失败，绝不退回「落库即已发布」。
                raise TransportError("bus_not_configured", REQUIRE_BUS_ERROR)
            # 开工先落一条结构化日志（契约 §9.5 的 logs 面）：块级成功路径本来不产生
            # 任何日志，若不在这里留痕，「这个 step 到底跑没跑、跑了多久」在库里查不到。
            await store.record_log(
                self.db,
                execution_id=self.plan.execution_id,
                step_id=self.plan.step_id,
                level="info",
                msg=(
                    f"step {self.plan.step_id} 开始：stage={self.plan.stage} "
                    f"epoch={self.plan.epoch} attempt={self.plan.attempt} worker={self.worker or '-'}"
                ),
                trace_id=self.trace_id,
            )

            # D-160：只读映射父进程物化的资源输入（`mmap.ACCESS_READ` + 索引/行区摘要
            # 校验 + 清单声明复核）。清单是毒清单或者产物被人改过都会在这里抛，由下面的
            # `except Exception` 折成 STEP_FAILED("internal")——宁可这一步失败，也不带着
            # 来路不明的数据继续算。
            self.inputs = open_step_inputs(self.plan)

            if self.plan.transform is not None:
                self.chain = self._compile_chain()

            if self.plan.source is not None:
                source_worker, source, cursor = await self._open_source(limits)
            else:
                # A05：变换/汇不重建上游 SourcePlan、不重新读源；只消费当前执行已确认的冻结块。
                self._frozen = await self._open_frozen_inputs()

            if self.plan.sink is not None:
                sink_worker, sink = await self._open_sink(limits)

            while True:
                if self.should_stop is not None and self.should_stop():
                    return self._result(
                        STEP_CANCELLED,
                        started,
                        blocks_in,
                        blocks_out,
                        rows_total,
                        bytes_out,
                        last_offset,
                        fail_kind="cancelled",
                        fail_reason="收到停止意图，已停止取块（已提交的块不回滚）",
                    )
                chunk = await self._next_chunk(source_worker, cursor, limits)
                if self.plan.source is not None:
                    # 提取阶段边读边冻结：下游只认这些已写定的块（含 EOF 结束标记）。
                    await self._record_source_block(chunk)
                if chunk.is_eof:
                    await self._record_digest(chunk, limits, rows=0, bytes_=0, cost_ms=0)
                    break
                blocks_in += 1
                outputs = await self._transform(source_worker, chunk)
                if not outputs:
                    # 0 行不是错误；但要留痕，否则「为什么这块没写出东西」无从排查
                    await store.record_log(
                        self.db,
                        execution_id=self.plan.execution_id,
                        step_id=self.plan.step_id,
                        level="info",
                        msg=f"块 {chunk.chunk_id} 变换后 0 行（filter/aggregate 的正常结果）",
                        trace_id=self.trace_id,
                    )
                    if self.plan.transform is not None:
                        # D-245（`数据源块切分设计.md:52`）：零产出是**控制面完成事实**，
                        # 不是第三种块。冻结空输出清单（`output_manifest=[]`、
                        # `output_count=0`、空清单规范摘要）并把这条输入置 COMPLETE；
                        # 不插 ZERO 行、不调用 publish、不占 `output_index`、不预留输出预算。
                        await store.record_transform_completion(
                            self.db,
                            execution_id=self.plan.execution_id,
                            step_id=self.plan.step_id,
                            partition_id=chunk.partition_id,
                            parent_chunk_ids=[chunk.chunk_id],
                            attempt=self.plan.attempt,
                            epoch=self.plan.epoch,
                            trace_id=self.trace_id,
                        )
                for index, out in enumerate(outputs):
                    cost = await self._write_sink(sink_worker, sink, out, limits)
                    blocks_out += 1
                    rows_total += out.row_count
                    bytes_out += out.bytes
                    await self._record_digest(out, limits, rows=out.row_count, bytes_=out.bytes, cost_ms=cost)
                    await store.record_sink_effect(
                        self.db,
                        execution_id=self.plan.execution_id,
                        step_id=self.plan.step_id,
                        partition_id=out.partition_id,
                        chunk_id=out.chunk_id,
                        payload_sha256=out.payload_sha256,
                        idempotency_key=self._effect_key(out),
                        attempt=self.plan.attempt,
                        epoch=self.plan.epoch,
                        # R18：收据必须指认「写到哪个目标」，否则事后无法证明这行效果发往
                        # 何处、也无法按目标对账（审计 `runner.py:651-663`）。
                        target_receipt=self._sink_effect_receipt(out, cost),
                    )
                # R11：sink 落定之后才发布——总线上的块必须先在账本里有效果收据。
                if outputs and self.plan.transform is not None:
                    await self._publish_output_blocks(outputs)
                last_offset = dict(chunk.record_range or {})
                # 进度以「已消费的输入块」为粒度上报：0 输出块（变换后 0 行）也必须报一次，
                # 所以这里只能用输入块 id，不能用循环变量 out（输出为空时 out 未绑定，
                # 实测会抛 UnboundLocalError 把 k2/t1 判成 failed）。
                self._progress(
                    chunk_id=chunk.chunk_id,
                    blocks_in=blocks_in,
                    blocks_out=blocks_out,
                    rows=rows_total,
                    bytes_out=bytes_out,
                    read_facts=self._current_read_facts(),
                )
            # R11：输入全部消费完，先在本步已声明输出边上收官（EOF），再记「取块结束」。
            # 少这一条下游永远等不到边界；顺序也不能反——日志说结束之前，边必须是完整的。
            if self.plan.transform is not None:
                await self._publish_output_eof()
            await store.record_log(
                self.db,
                execution_id=self.plan.execution_id,
                step_id=self.plan.step_id,
                level="info",
                msg=(
                    f"step {self.plan.step_id} 取块结束：blocks_in={blocks_in} "
                    f"blocks_out={blocks_out} rows={rows_total} bytes={bytes_out}"
                ),
                trace_id=self.trace_id,
            )
            return self._result(
                STEP_SUCCEEDED, started, blocks_in, blocks_out, rows_total, bytes_out, last_offset
            )
        except ConnError as exc:
            await self._alert_if_needed(exc)
            await self._log_failure(exc.kind, exc.message)
            return self._result(
                STEP_FAILED,
                started,
                blocks_in,
                blocks_out,
                rows_total,
                bytes_out,
                last_offset,
                fail_kind=exc.kind,
                fail_reason=exc.message,
            )
        except OperatorError as exc:
            await self._log_failure(exc.kind, exc.message)
            return self._result(
                STEP_FAILED,
                started,
                blocks_in,
                blocks_out,
                rows_total,
                bytes_out,
                last_offset,
                fail_kind=exc.kind,
                fail_reason=exc.message,
            )
        except TransportError as exc:
            # 总线侧的失败不是 connector 故障：按它自己的 kind 记账，结果未知就报 unknown
            # （`接口契约.md:1279`：拿不到实际 PubAck 不得推进发布账）。
            kind: str = exc.kind
            if isinstance(exc.detail, dict) and exc.detail.get("outcome") == "unknown":
                kind = "unknown"
            await self._log_failure(kind, exc.message)
            return self._result(
                STEP_FAILED,
                started,
                blocks_in,
                blocks_out,
                rows_total,
                bytes_out,
                last_offset,
                fail_kind=kind,
                fail_reason=exc.message,
            )

        except Exception as exc:  # noqa: BLE001 - 子进程不能把 traceback 当控制流
            reason = f"{type(exc).__name__}: {exc}"
            await self._log_failure("internal", reason)
            return self._result(
                STEP_FAILED,
                started,
                blocks_in,
                blocks_out,
                rows_total,
                bytes_out,
                last_offset,
                fail_kind="internal",
                fail_reason=reason,
            )
        finally:
            # 两个 connector 都必须关掉：执行面不许留连接（§3.8 硬规则一）
            if source is not None:
                await self._close_quietly(source_worker, source, "source")
            if cursor is not None:
                await self._close_quietly(source_worker, cursor, "source-cursor")
            if sink is not None and not self._sink_abandoned:
                await self._close_quietly(sink_worker, sink, "sink")
            for worker in (source_worker, sink_worker):
                if worker is not None:
                    worker.close()
            if self.inputs is not None:
                self.inputs.close()
                self.inputs = None
            if self._frozen is not None:
                closer = getattr(self._frozen, "close", None)
                if closer is not None:
                    await closer()

    # -- 打开连接 ------------------------------------------------------------ #
    async def _open_source(self, limits: ChunkLimits) -> tuple[_SyncWorker, Any, Any]:
        plan: SourcePlan = self.plan.source  # type: ignore[assignment]
        spec = plan.build_read_spec(limits)
        if getattr(spec, "row_schema", None) is None:
            # R09：源块的行 schema 只能来自发布快照冻结的 `read_spec.row_schema`
            # （§6.3.3；`dfc/services/exec/chunks.py` 的 `_source_row_schema` 把它当唯一
            # 权威）。放置期不按样本推断，运行期也不拿下游变换的入边声明顶替——那样读
            # 出来的块在账本里没有 schema，下游/恢复读回时只能被当成「缺 schema 隔离」。
            # 所以缺就明确失败，要求先冻结（不从样本自动 extract，也不补空）。
            raise ConnError(
                "encoding",
                f"源计划 {plan.plan_id} 缺少冻结行 schema（read_spec.row_schema）："
                "§6.3.3 要求源块的行 schema 随计划冻结，运行期不按样本或下游声明推断",
            )
        connector = build_connector(plan.ds_type)
        worker = _SyncWorker("dfc-step-source")
        await call_with_retry(
            worker,
            connector.connect,
            plan.ds,
            plan.secret,
            action="连接源库",
            backoff=self.retry_backoff,
            sleep=self._sleep,
            on_retry=self._on_retry("连接源库"),
        )
        # 生成器在连接所在线程里创建并只在同一线程推进（`_next_chunk` 保证）
        cursor = await worker.call(connector.read_chunks, spec)
        # 供 `_current_read_facts` 读取该 connector 维护的逐分区读取事实（D-115）
        self._source_connector = connector
        return worker, connector, cursor

    async def _open_frozen_inputs(self) -> "_FrozenInputs | _BusInputs":
        """打开本次执行的上游冻结块（A05）。

        子进程没有 PG 连接：`store.read_frozen_inputs` 会经 IPC 请父进程读 `dfc_source_chunk`，
        块字节落 spool 文件后只把「路径 + 摘要 + 长度」传回，这里解码时再校验摘要
        （`数织云DFC架构设计.md:1795`「逐边数据块收据及连续确认前缀是恢复依据」）。
        """
        if self.bus is not None:
            # D1（`文档与实现差异.md:2102`）：生产执行面的块传输只有数据总线一条路。
            # 账本里仍然留着 `state=prepared/published` 的发布事实，但它不再是块本身。
            return await self._open_bus_inputs()
        spool = bool(getattr(self.db, "is_remote_store", False))
        return _FrozenInputs(self.db, self.plan, spool=spool)

    async def _open_bus_inputs(self) -> "_BusInputs":
        """从上游 step 的数据边消费（JetStream durable / LocalBus 同协议）。"""
        bus = self.bus
        assert bus is not None
        execution_id = self.plan.execution_id
        upstream = str((self.plan.upstream or {}).get("step_id") or "")
        if not upstream:
            # 纯 sink step（没有上游数据边）：读取器立刻 EOF，与 `_FrozenInputs` 同语义。
            return _BusInputs.empty(bus, execution_id=execution_id, step_id=self.plan.step_id)
        return _BusInputs(
            bus,
            execution_id=execution_id,
            upstream_step_id=upstream,
            step_id=self.plan.step_id,
            # 入边 schema 就是本步冻结的输入声明（= 上游出边声明），与发布侧
            # `_record_source_block` 用的是同一份归一化结果，摘要才对得上（R01）。
            row_schema=_plan_row_schema(self.plan),
        )

    async def _record_source_block(self, chunk: Chunk) -> None:
        """把提取阶段读到的块写进源块账本，同时把它真正发到数据总线（D1）。

        `数据源块切分设计.md:23` 要求「plan 先写定；每次动态封块再写定准确 range、
        固定 ordinal、载荷摘要，之后才能首次发布」。接入总线后这条链是：

        ① 块以 `PREPARED` 持久落库——崩在这里是「已准备、未确认发布」，可安全重发；
        ② `publish` 拿到**实际 PubAck** 序号——崩在 ①② 之间会重投**同一 msg_id**
           （`message_id` 由业务键派生，不是 uuid4），由 JetStream 去重合并；
        ③ PG 发布确认（`PREPARED → PUBLISHED` 并记下 `broker_sequence`）——崩在 ②③
           之间时从「已确认前缀」之后继续，不会把已发布块再发一遍；
        ④ 连续 checkpoint——只有前缀连续才推进，乱序确认不算进度。

        `DFC_BUS` 未显式设置的单机开发/测试没有总线（`self.bus is None`），保持 D1 之前的
        直连账本语义：落库即视为已发布（`state=PUBLISHED`）。生产角色由 `require_bus`
        兜住，拿不到总线就失败，绝不走这条捷径。
        """
        source: SourcePlan | None = self.plan.source
        if source is None:  # pragma: no cover - 调用点已经判过
            return
        if not self._source_ledger_ready:
            # 计划必须先于块写定（`数据源块切分设计.md:19/23`）：派工阶段已经登记过，
            # 这里再幂等写一遍，保证任何直接跑到 StepRunner 的提取步骤（恢复、夹具造计划）
            # 也不会把块写成孤行：`dfc_source_chunk`/`dfc_source_partition` 都靠
            # `dfc_source_plan.plan_id` 的外键才能落库。
            await store.record_source_plan(
                self.db,
                dict(source.to_row()),
                worker=self.plan.worker or "",
                epoch=int(self.plan.epoch or 0),
            )
            self._source_ledger_ready = True
        payload = (
            None if chunk.is_eof else (chunk.payload or payload_blob(chunk.rows, chunk.schema))
        )
        prepared: dict[str, Any] = dict(
            plan_id=source.plan_id,
            partition_id=chunk.partition_id,
            kind=chunk.kind,
            seq_id=int(chunk.ordinal or 0),
            # 库里的块号必须跨计划唯一（见 `ledger_chunk_id` 的说明）；逻辑块号仍留在
            # `dfc_exec_chunk`/载荷的 `record_range.parent` 里，两处对得上。
            chunk_id=ledger_chunk_id(source.plan_id, chunk.chunk_id),
            record_range=dict(chunk.record_range or {}),
            source_version=dict(chunk.source_version or {}) or dict(source.source_version),
            encoding_version=chunk.encoding_version,
            payload_sha256=chunk.payload_sha256,
            payload_bytes=chunk.bytes,
            row_count=chunk.row_count,
            prepared_epoch=int(self.plan.epoch or 0),
            ordinal=None if chunk.is_eof else int(chunk.ordinal or 0),
            eof_sequence=0 if chunk.is_eof else None,
            payload=payload,
        )
        if self.bus is None:
            # 单机开发/测试（`DFC_BUS` 未显式设置）：保持 D1 之前的直连账本语义。
            await store.record_source_chunk(
                self.db, state=store.STAGE_PUBLISHED, **prepared
            )
            return
        # 生产/显式接总线的链路，顺序与崩溃恢复点：
        # ① PREPARED 先持久落库 —— 崩在这之后是「已准备、未确认发布」，可安全重发；
        # ② 真正 publish 并拿到实际 PubAck 序号 —— 崩在 ①③ 之间会重投**同一 msg_id**
        #    （`message_id` 由业务键派生），JetStream 去重幂等；
        # ③ PG 发布确认（PREPARED→PUBLISHED + broker_sequence）—— 崩在这与 ④ 之间时，
        #    重试从「已确认前缀」之后继续，不会把已发布块当未发布再发一遍；
        # ④ 连续 checkpoint —— 只有前缀连续才推进，乱序确认不算进度。
        await store.record_source_chunk(self.db, state=store.STAGE_PREPARED, **prepared)
        seq = await self._publish_source_block(chunk, str(prepared["chunk_id"]), payload)
        confirmed = await store.confirm_source_chunk(
            self.db,
            plan_id=source.plan_id,
            partition_id=chunk.partition_id,
            chunk_id=str(prepared["chunk_id"]),
            broker_sequence=seq,
        )
        if not confirmed:
            # False 有两种含义（见 `store.confirm_source_chunk`）：已经确认过，或根本没
            # prepare 过。重试路径上前一次尝试可能已经把这一行翻成 PUBLISHED（本次重投
            # 的是同一个 msg_id，被 broker 去重），这时发布事实是一致的，不能报 bus_gap
            # ——那会把一次正常的恢复重试变成硬失败（R13）。
            state = await store.source_chunk_state(
                self.db,
                plan_id=source.plan_id,
                partition_id=chunk.partition_id,
                chunk_id=str(prepared["chunk_id"]),
            )
            if state != store.STAGE_PUBLISHED:
                raise TransportError(
                    "bus_gap",
                    f"总线已确认块 {prepared['chunk_id']}（seq={seq}），但账本里没有对应的 "
                    f"PREPARED 行可翻成 PUBLISHED；发布事实与账本不一致，不能当作已发布",
                    detail={
                        "chunk_id": prepared["chunk_id"],
                        "broker_sequence": seq,
                        "ledger_state": state,
                    },
                )
            log.info(
                "源块 %s 在账本里已是 PUBLISHED（state=%s），本次重投 seq=%s 视为恢复重试",
                prepared["chunk_id"],
                state,
                seq,
            )
        self.published_seq = max(self.published_seq, int(seq))
        checkpoint = await store.source_publish_checkpoint(
            self.db, plan_id=source.plan_id
        )
        self.publish_checkpoint = dict(checkpoint or {})
        pending = list(self.publish_checkpoint.get("pending") or ())
        if pending:
            # 前缀不推进不是错误（重放会自愈：同一 msg_id 由 broker 去重，重发会把更早的
            # 空洞补上），但恢复点会停在前缀之后，必须留下痕迹（R13）。
            log.warning(
                "源计划 %s 的发布 checkpoint 未推进：块 %s 仍未确认发布，连续前缀停在 %s",
                source.plan_id,
                pending,
                self.publish_checkpoint.get("confirmed_prefix"),
            )

    async def _publish_source_block(
        self, chunk: Chunk, chunk_id: str, payload: bytes | None
    ) -> int:
        """把块发到本次 step 的输出边，返回**实际 PubAck** 序号。

        PubAck 丢失（`nats_publish_failed`，`detail["outcome"]=="unknown"`）时**不在这里
        重放**：消息可能已经进了 stream，再发一次就是对同一块的二义性写。这里原样上抛，
        由 `run()` 把结果记成 `unknown`（`failure_boundary` 既有语义：结果未知就报未知），
        重试从「已确认前缀」之后继续，用同一 msg_id 幂等去重。
        """
        bus = self.bus
        assert bus is not None
        blob = payload if payload is not None else b""
        headers = self._publish_headers(chunk, chunk_id, blob)
        subject = subject_for(self.plan.execution_id, self.plan.step_id, OUTPUT_EDGE)
        return int(await bus.publish(subject, blob, headers=headers))

    def _publish_headers(self, chunk: Chunk, chunk_id: str, blob: bytes) -> dict[str, Any]:
        """边上的消息头。数据块与 EOF 共用一套字段：下游 `_BusInputs` 只信这些。

        抽出来是因为 R11 之后有两条发布腿（提取阶段的 `_publish_source_block`、
        变换/汇阶段的 `_publish_output_blocks`/_publish_output_eof`）拼同一个头；
        各写一份迟早把摘要或分区拼错，而下游会把它当成另一条边。
        """
        headers: dict[str, Any] = {
            HDR_KIND: chunk.kind,
            HDR_CHUNK_ID: chunk_id,
            HDR_STEP_ID: self.plan.step_id,
            HDR_PARTITION: chunk.partition_id,
            HDR_ENCODING: chunk.encoding_version,
            HDR_SHA256: chunk.payload_sha256 or payload_digest(blob),
            HDR_BYTES: int(chunk.bytes),
            HDR_ROWS: int(chunk.row_count),
        }
        if chunk.ordinal is not None:
            headers[HDR_ORDINAL] = int(chunk.ordinal)
        return headers

    async def _publish_output_blocks(self, outputs: Sequence[Chunk]) -> None:
        """R11：把变换/汇的产物发到**计划里已声明**的输出边。

        以前这条路根本不存在：产物只 `_write_sink` + 记效果账（审计 R11），下游于是
        只能回退成 PG 直读账本，总线上没有 transform→transform 的数据边。现在只发
        `plan.output_edges` 里那几条，**不按下游需要推断补边**（lead m01365）：
        `output_edges` 为空（旧计划、装载步骤、无下游订阅）就一条都不发。

        发布排在 sink 写成功之后：总线上的块必须先在账本里有对应的效果收据，否则
        下游拿到的是「账本上没有」的块，恢复时对不上号。
        """
        if not self.plan.output_edges:
            return
        bus = self.bus
        if bus is None:
            # 纯本地执行（`DFC_BUS` 未开）或多进程里总线未准备：保持「落库即已发布」。
            return
        for out in outputs:
            blob = (
                b""
                if out.is_eof
                else (out.payload or payload_blob(out.rows, out.schema))
            )
            headers = self._publish_headers(out, out.chunk_id, blob)
            for subject in self.plan.output_edges:
                await bus.publish(subject, blob, headers=dict(headers))

    async def _publish_output_eof(self) -> None:
        """R11：输入全部消费完之后，在每条已声明输出边上发一个 EOF。

        下游的消费腿靠 EOF 收尾（`HDR_KIND == EOF`）；不发，下游只能等 idle 超时去猜
        边界，`_consume` 也就永远走不到「入边已结束」。`chunk_id` 用
        `<partition>-eof`，与 `_next_chunk` 里入边 EOF 的命名规则一致。
        """
        if not self.plan.output_edges:
            return
        bus = self.bus
        if bus is None:
            return
        eof = Chunk(
            kind=CHUNK_KIND_EOF,
            chunk_id=f"{self.plan.partition_id}-eof",
            ordinal=None,
        ).seal()
        headers = self._publish_headers(eof, eof.chunk_id, b"")
        for subject in self.plan.output_edges:
            await bus.publish(subject, b"", headers=dict(headers))

    async def _open_sink(self, limits: ChunkLimits) -> tuple[_SyncWorker, Any]:
        plan = self.plan.sink  # type: ignore[assignment]
        connector = build_connector(plan.ds_type)
        worker = _SyncWorker("dfc-step-sink")
        await call_with_retry(
            worker,
            connector.connect,
            plan.ds,
            plan.secret,
            action="连接目标库",
            backoff=self.retry_backoff,
            sleep=self._sleep,
            on_retry=self._on_retry("连接目标库"),
        )
        return worker, connector

    async def _close_quietly(self, worker: _SyncWorker | None, obj: Any, label: str) -> None:
        if worker is None:
            return
        try:
            await worker.call(obj.close)
        except Exception as exc:  # noqa: BLE001 - 关闭失败不改写业务结论
            log.warning("关闭 %s 失败：%s", label, exc)

    # -- 取块 / 变换 / 写回 -------------------------------------------------- #
    async def _next_chunk(self, worker: _SyncWorker | None, cursor: Any, limits: ChunkLimits) -> Chunk:
        if self._frozen is not None:
            # A05：变换/汇的块来自上游冻结块，不再问源 connector 要。
            frozen = await self._frozen.next_chunk()
            if frozen is not None:
                return frozen
            return Chunk(
                kind=CHUNK_KIND_EOF,
                chunk_id=f"{self.plan.partition_id}-eof",
                ordinal=None,
            ).seal()
        if worker is None or cursor is None:
            # 没有源（纯 sink step）时立刻发一个 EOF，语义等价于「入边已结束」
            return Chunk(kind="EOF", chunk_id=f"{self.plan.partition_id}-eof", ordinal=None).seal()

        def advance() -> Chunk:
            return next(cursor)

        try:
            return await call_with_retry(
                worker,
                advance,
                action="读取源块",
                backoff=self.retry_backoff,
                sleep=self._sleep,
                on_retry=self._on_retry("读取源块"),
            )
        except StopIteration as exc:  # 生成器已经自然结束（没有 EOF 块）
            raise ConnError("bad_response", "源 connector 没有产出 EOF 块就结束了") from exc

    async def _transform(self, worker: _SyncWorker | None, chunk: Chunk) -> list[Chunk]:
        """块内求值 + 重切；输出块的摘要与父块 id 都补齐。"""
        assert self._limits is not None
        limits = self._limits
        rows_in = list(chunk.rows or [])
        chain = self.chain

        # O09：非确定算子的求值上下文只从冻结计划取（设计 `:712`）：seed/clock 由受理侧
        # 原子持久化，重启/接管/重试都复现同一序列；计划里没有就如实降级为不可重放，
        # 绝不按墙钟或行内容现造一个（那样两次执行会得到不同结果，且无法复现）。
        evaltx = self._eval_execution(chunk.chunk_id)
        await self._note_eval_fallback(evaltx)

        def evaluate() -> list[dict[str, Any]]:
            if chain is None:
                return rows_in
            return chain.run(rows_in, evaltx=evaltx)

        # 纯块内计算，放哪个线程都行；跟 source 同线程以复用同一批数据拷贝
        transformed = await (worker.call(evaluate) if worker is not None else asyncio.sleep(0, evaluate()))
        schema = self._output_row_schema(chunk)
        batches = resplit(transformed, limits, schema)
        outputs: list[Chunk] = []
        #: 分区内连续的输出序号（跨输入块累积）；`index` 只用于拼 chunk_id 的块内后缀
        base_index = self._output_index.get(chunk.partition_id, 0)
        for index, batch in enumerate(batches):
            output_index = base_index + index
            out = Chunk(
                kind=CHUNK_KIND_DATA,
                chunk_id=f"{chunk.chunk_id}-o{index:03d}",
                ordinal=output_index,
                rows=batch,
                partition_id=chunk.partition_id,
                record_range={
                    "parent": chunk.chunk_id,
                    "parent_first": (chunk.record_range or {}).get("first"),
                    "parent_last": (chunk.record_range or {}).get("last"),
                    "output_index": output_index,
                },
                close_reason=chunk.close_reason,
                source_version=dict(chunk.source_version or {}),
                schema=schema,
            ).seal()
            outputs.append(out)
            if self.stage_payload:
                await store.record_transform_chunk(
                    self.db,
                    execution_id=self.plan.execution_id,
                    step_id=self.plan.step_id,
                    partition_id=out.partition_id,
                    output_index=output_index,
                    attempt=self.plan.attempt,
                    epoch=self.plan.epoch,
                    parent_chunk_ids=[chunk.chunk_id],
                    output_kind=out.kind,
                    output_chunk_id=out.chunk_id,
                    payload_sha256=out.payload_sha256,
                    payload_bytes=out.bytes,
                    row_count=out.row_count,
                    # prepare 半步先把 payload 暂存进 dfc_transform_chunk，publish 成功后再清
                    # （§8.2 两步发布：先是本地 prepare、再是总线 publish），因此这里必须给真字节
                    payload=out.payload if out.payload is not None else payload_blob(out.rows, schema),
                    # 封块用的冻结行 schema（§6.3.3 的 S）与字节一起落库：读侧
                    # `dfc/services/exec/chunks.py` 靠它校验列序/类型，没有就只按隔离处理
                    row_schema=out.schema.document if out.schema is not None else None,
                )
        self._output_index[chunk.partition_id] = base_index + len(batches)
        return outputs

    async def _write_sink(
        self, worker: _SyncWorker | None, sink: Any, chunk: Chunk, limits: ChunkLimits
    ) -> int:
        """写一块到目标库；返回本块耗时。写成功才返回（失败直接抛，不谎报成功）。"""
        if sink is None or self.plan.sink is None:
            return 0
        pending = self._effect_identity(chunk)
        if pending in self._unknown_effects:
            # R18：上一拍写这块时目标端没有回执（超时/断连），它可能已经提交。此刻再提交
            # 一次就是把一次副作用做成两次；必须先按幂等键对账（§6.3.5 禁止盲重放）。
            raise ConnError(
                "unknown",
                f"块 {chunk.chunk_id} 的写目标结果未知（BLOCKED_UNKNOWN），不得重复提交",
            )
        spec = self.plan.sink.build_write_spec(limits)
        started = time.monotonic()

        def write() -> WriteStats:
            return sink.write_chunks(spec, [chunk])

        try:
            stats: WriteStats = await asyncio.wait_for(
                call_with_retry(
                    worker,
                    write,
                    action="写目标",
                    backoff=self.retry_backoff,
                    sleep=self._sleep,
                    on_retry=self._on_retry("写目标"),
                ),
                timeout=SINK_WRITE_TIMEOUT_SECONDS,
            )
        except (asyncio.TimeoutError, TimeoutError) as exc:
            # 目标端挂住时同步写不会自己超时，整步会一直卡着不报错；这里判本步失败
            # （`network` 是既有 kind，不再重试——已经等到超时了），并放弃 sink 线程：
            # 它可能还卡在写里，close 会跟着一起挂（D-229 sink 超时，task-143）。
            self._sink_abandoned = True
            # R18：超时**不等于**失败——线程可能已经在目标端提交了这批行。账本显式停在
            # BLOCKED_UNKNOWN（不自动重放），错误类型也从 `network`（可重试）改成
            # `unknown`（不可重试），否则外层重试会把「可能已写」再写一遍。
            await self._mark_effect_unknown(chunk, phase="write_timeout")
            raise ConnError(
                "unknown",
                f"写目标超时（{SINK_WRITE_TIMEOUT_SECONDS:g} 秒），提交结果未知，"
                "本步判失败且不得重放（BLOCKED_UNKNOWN，待按幂等键对账）",
            ) from exc
        if stats.rows_written < chunk.row_count:
            # UPSERT 的 rowcount 可能小于行数（冲突行也算写过），但不能为 0 而声称写过
            if stats.rows_written == 0 and chunk.row_count > 0:
                raise ConnError(
                    "unknown",
                    f"写回声明 0 行，但块 {chunk.chunk_id} 有 {chunk.row_count} 行",
                )
        return max(0, int((time.monotonic() - started) * 1000))

    # -- 摘要与收据 ---------------------------------------------------------- #
    async def _record_digest(
        self, chunk: Chunk, limits: ChunkLimits, *, rows: int, bytes_: int, cost_ms: int | None
    ) -> None:
        """落一条块摘要（`dfc_exec_chunk` 没有 payload 列，§10 第一条）。"""
        digest = {
            "chunk_id": chunk.chunk_id,
            "kind": chunk.kind,
            "rows": int(rows),
            "bytes": int(bytes_),
            "payload_sha256": chunk.payload_sha256 if chunk.kind == CHUNK_KIND_DATA else "",
            "close_reason": chunk.close_reason,
            "ordinal": chunk.ordinal,
        }
        await store.record_chunk(
            self.db,
            execution_id=self.plan.execution_id,
            step_id=self.plan.step_id,
            chunk_id=chunk.chunk_id,
            kind=chunk.kind,
            payload_sha256=digest["payload_sha256"],
            rows=digest["rows"],
            bytes_=digest["bytes"],
            attempt=self.plan.attempt,
            epoch=self.plan.epoch,
            trace_id=self.trace_id,
            partition_id=chunk.partition_id,
            chunk_no=chunk.ordinal,
            output_index=chunk.ordinal,
            parent_chunk_ids=[(chunk.record_range or {}).get("parent")] if chunk.record_range and chunk.record_range.get("parent") else [],
            close_reason=chunk.close_reason,
            cost_ms=cost_ms,
            worker=self.worker,
            encoding_version=chunk.encoding_version,
        )
        self._chunks.append(digest)

    def _effect_identity(self, chunk: Chunk) -> tuple[str, str]:
        """块效果的账本身份（`dfc_sink_effect` 的主键前两段之外的块坐标）。"""
        partition_id = str(getattr(chunk, "partition_id", "") or self.plan.partition_id)
        return partition_id, str(chunk.chunk_id)

    def _effect_target(self) -> dict[str, Any]:
        """本次副作用的目标标识（R18）：指认「写到哪个目标」，且不含任何凭据。

        只取不随重试变化的身份：`ds_type` + `ds`（口令在 `SinkPlan.secret` 里，这里按
        `_SECRET_KEYS` 再兜一层）+ 写规格里的 `table`/`mode`/`match_keys`。
        """
        sink = self.plan.sink
        if sink is None:
            return {}
        spec = sink.build_write_spec(self._limits or ChunkLimits())
        ds = {
            str(key): value
            for key, value in dict(sink.ds or {}).items()
            if str(key).lower() not in _SECRET_KEYS
        }
        return {
            "ds_type": sink.ds_type,
            "ds": ds,
            "table": str(spec.table),
            "mode": str(spec.mode),
            "match_keys": list(spec.match_keys),
        }

    def _sink_effect_receipt(self, chunk: Chunk, cost_ms: int | None) -> dict[str, Any]:
        """写成功后的收据：目标标识 + 行数/字节/耗时（R18）。"""
        return {
            "target": self._effect_target(),
            "rows": chunk.row_count,
            "bytes": getattr(chunk, "bytes", None),
            "cost_ms": cost_ms,
        }

    async def _mark_effect_unknown(self, chunk: Chunk, *, phase: str) -> None:
        """把块效果显式停在 BLOCKED_UNKNOWN（R18）：目标端可能已提交，账本不许声称成功。

        落账失败只记日志：它不能盖住「写目标超时」这个已经确定的事实（本步仍判失败），
        但也绝不能因此把状态改回成功。
        """
        partition_id, chunk_id = self._effect_identity(chunk)
        self._unknown_effects.add((partition_id, chunk_id))
        receipt = {
            "target": self._effect_target(),
            "phase": phase,
            "timeout_s": SINK_WRITE_TIMEOUT_SECONDS,
        }
        try:
            await store.record_sink_effect(
                self.db,
                execution_id=self.plan.execution_id,
                step_id=self.plan.step_id,
                partition_id=partition_id,
                chunk_id=chunk_id,
                payload_sha256=str(getattr(chunk, "payload_sha256", "") or ""),
                idempotency_key=self._effect_key(chunk),
                state=store.EFFECT_BLOCKED_UNKNOWN,
                attempt=self.plan.attempt,
                epoch=self.plan.epoch,
                target_receipt=receipt,
            )
        except Exception:  # pragma: no cover - 落账失败不该盖住超时结论
            log.warning(
                "记 BLOCKED_UNKNOWN 失败（%s/%s）：仍然判本步失败，不要重放",
                self.plan.step_id,
                chunk_id,
                exc_info=True,
            )

    def _effect_key(self, chunk: Chunk) -> str:
        """块级幂等键：内容寻址 + 目标标识，重放同一块同一目标得到同一个键（§5、R18）。"""
        from dfc.common.jsonx import canonical_digest

        partition_id, chunk_id = self._effect_identity(chunk)
        return canonical_digest(
            {
                "execution_id": self.plan.execution_id,
                "step_id": self.plan.step_id,
                "partition_id": partition_id,
                "chunk_id": chunk_id,
                "payload_sha256": str(getattr(chunk, "payload_sha256", "") or ""),
                "idempotency": dict((self.plan.sink.idempotency if self.plan.sink else {}) or {}),
                # R18：目标身份原来是**只经** `idempotency` 间接参与，写回侧换个目标表而
                # idempotency 没带上表名时，两次不同的副作用会得到同一个键。目标标识进摘要。
                "target": self._effect_target(),
            }
        )

    # -- 失败处理 ------------------------------------------------------------ #
    def _on_retry(self, action: str) -> Callable[[int, ConnError], None]:
        def report(attempt: int, exc: ConnError) -> None:
            log.warning("%s 第 %d 次可重试失败（%s）：%s", action, attempt, exc.kind, exc.message)

        return report

    async def _alert_if_needed(self, exc: ConnError) -> None:
        """`not_found` 类失败要留一条告警（§3.9：源表不存在/无权限要让运营看见）。"""
        if not exc.needs_alert or self._alerted:
            return
        self._alerted = True
        target = self.plan.source.plan_id if self.plan.source else self.plan.execution_id
        # 级别必须是机器码 `warning`（迁移 0020 的 ck_alert_level_code 只认
        # critical|warning|info 与旧中文展示值，`warn` 会被直接拒）；
        # 结构化列同样按 §A.1.9 补全：父进程按 execution 反查 workspace 决定 scope。
        alert_id = await store.raise_alert(
            self.db,
            level=store.ALERT_WARNING,
            type_="source_not_found",
            title=f"step {self.plan.step_id} 读不到源：{exc.message}",
            target=target,
            execution_id=self.plan.execution_id,
            step_id=self.plan.step_id,
            epoch=self.plan.epoch,
            trace_id=self.plan.trace_id,
            component="dfc-worker/step-runner",
            role="worker",
            safe_message=f"step 读不到源（{exc.kind}），已按失败分类转人工核对",
        )
        self._last_alert_id = alert_id

    def _progress(
        self,
        *,
        chunk_id: str,
        blocks_in: int,
        blocks_out: int,
        rows: int,
        bytes_out: int,
        read_facts: list[dict[str, Any]] | None = None,
    ) -> None:
        """每提交一个块向父进程报一次进度（§6.2.3：父进程持有租约与元数据权威）。

        回调异常必须吞掉：进度上报不该把已经提交到目标的块变成失败。

        `read_facts` 是源 connector 最近一轮的逐分区读取事实（D-115）；它为 `None`
        时下游按「未知」处理，绝不据此判空读。
        """
        if self.on_progress is None:
            return
        try:
            self.on_progress(
                {
                    "chunk_id": chunk_id,
                    "blocks_in": blocks_in,
                    "blocks_out": blocks_out,
                    "rows": rows,
                    "bytes_out": bytes_out,
                    "read_facts": read_facts,
                }
            )
        except Exception as exc:  # noqa: BLE001 - 上报失败不影响块已提交的事实
            log.warning("进度上报失败（块 %s）：%s", chunk_id, exc)

    def _current_read_facts(self) -> list[dict[str, Any]] | None:
        """取源 connector 维护的逐分区读取事实并附上观测时刻（D-115）。

        无源、批式源或尚未产生可信事实时返回 `None`（下游据此判未知）。
        """
        connector = self._source_connector
        facts = getattr(connector, "read_facts", None)
        if not facts:
            return None
        at = getattr(connector, "read_facts_at", None)
        stamped: list[dict[str, Any]] = []
        for fact in facts:
            item = dict(fact)
            if at is not None:
                item["observed_at"] = at
            stamped.append(item)
        return stamped

    async def _note_eval_fallback(self, evaltx: EvalExecution) -> None:
        """上下文缺失/不可解析时，在执行日志里如实标记「不可重放」（O09）。

        设计 `:712` 要求受理侧原子冻结并持久化；走到这里说明计划里没有可用上下文
        （历史执行被运维显式放行，或计划文件被改过）。此时仍按非重放默认跑，但必须
        在执行详情可见——不能让人以为这次结果能逐位复现。
        """
        if evaltx.replayable or getattr(self, "_eval_fallback_logged", False):
            return
        self._eval_fallback_logged = True
        try:
            await store.record_log(
                self.db,
                execution_id=self.plan.execution_id,
                step_id=self.plan.step_id,
                level="warning",
                msg=(
                    "step 未拿到冻结求值上下文（eval_context / dfc-eval-context-v1）："
                    "本步 $random/$shuffle/$now 不可重放"
                ),
                trace_id=self.trace_id,
            )
        except Exception as exc:  # noqa: BLE001 - 日志写不进去不能掩盖主流程
            log.warning("写求值上下文降级日志失败：%s", exc)

    async def _log_failure(self, kind: str, reason: str) -> None:
        try:
            await store.record_log(
                self.db,
                execution_id=self.plan.execution_id,
                step_id=self.plan.step_id,
                level="error",
                msg=f"step 失败（{kind}）：{reason}",
                trace_id=self.trace_id,
            )
        except Exception as exc:  # noqa: BLE001 - DB 挂了也不能掩盖原始失败原因
            log.warning("写失败日志失败：%s", exc)

    def _output_row_schema(self, chunk: Chunk) -> Any:
        """输出行 schema：变换后按链的输出声明，直通时沿用入边块 schema。

        缓存一次：同一层的输出声明在一步内不会变，重复构造只会反复算 JCS 摘要。
        """
        cached = getattr(self, "_out_schema_cache", None)
        if cached is not None:
            return cached
        chain = self.chain
        if chain is None or getattr(chain, "output_schema", None) is None:
            return chunk.schema
        fields = chain.output_schema.to_json()
        schema = rowschema.RowSchema.from_platform_schema(fields)
        self._out_schema_cache = schema
        return schema

    def _eval_execution(self, chunk_id: str) -> EvalExecution:
        """本步骤的冻结求值上下文（O09 / `dfc-eval-context-v1`）。

        step 级只知道 `step_id` 与 `chunk_id`；算子实例与入边标识由
        `OperatorChain.run` 逐算子用 `with_operator` 补齐（设计 `:714` 的求值身份）。
        计划里没有可复现上下文时返回 `source="fallback"`，调用方不得当它可重放。
        """
        try:
            return EvalExecution.from_frozen(
                getattr(self.plan, "eval_context", None),
                step_id=str(self.plan.step_id or ""),
                chunk_id=str(chunk_id or ""),
            )
        except Exception:  # pragma: no cover - 解析失败一律降级为不可重放
            logger.warning(
                "求值上下文无法解析，退化为不可重放：execution=%s step=%s",
                self.plan.execution_id,
                self.plan.step_id,
                exc_info=True,
            )
            return EvalExecution(step_id=str(self.plan.step_id or ""), chunk_id=str(chunk_id or ""))

    def _compile_chain(self) -> OperatorChain:
        plan = self.plan.transform
        assert plan is not None
        # R19：解析器必须从 `StepRunner` 传到链上。原来的调用只有两个位置参数，
        # `LookupOp.run` 拿到的 `lookup` 永远是 None → 带 lookup 的 step 必然失败。
        chain = compile_chain(
            plan.operators, plan.build_schema(), lookup=self.lookup_resolver
        )
        if chain.requires_lookup and self.lookup_resolver is None:
            # 合同（lead m01365）：只在「准备完成且解析器存在」时执行；缺失必须明确
            # 失败，且不能和「解析器给了、只是命中 0 行」混为一谈。
            raise OperatorError(
                "rejected",
                f"step {self.plan.step_id} 声明了 lookup 算子，但执行器没有注入维表解析器"
                "（lookup_resolver）：拒绝以空维表继续（C.2.4.3 / R19）",
            )
        return chain

    def _result(
        self,
        status: str,
        started: float,
        blocks_in: int,
        blocks_out: int,
        rows: int,
        bytes_out: int,
        last_offset: dict[str, Any] | None,
        *,
        fail_kind: str | None = None,
        fail_reason: str | None = None,
    ) -> StepRunResult:
        return StepRunResult(
            status=status,
            blocks_in=blocks_in,
            blocks_out=blocks_out,
            rows=rows,
            bytes_out=bytes_out,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            fail_kind=fail_kind,
            fail_reason=fail_reason,
            alert_id=getattr(self, "_last_alert_id", None),
            chunks=list(self._chunks),
            last_offset=last_offset,
        )
