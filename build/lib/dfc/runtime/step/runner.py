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
from typing import Any, Callable, Sequence

from dfc.common.ids import new_trace_id
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    RETRY_BACKOFF_SECONDS,
    Chunk,
    ConnError,
    WriteStats,
    payload_blob,
    payload_bytes,
    payload_sha256,
)
from dfc.runtime.operators import OperatorChain, compile_chain
from dfc.runtime.operators.builtin import OperatorError
from dfc.runtime.step import store
from dfc.runtime.step.connectors import build_connector
from dfc.runtime.step.resource_input import StepInputs, open_step_inputs
from dfc.runtime.step.plan import ChunkLimits, SourcePlan, StepPlan, load_limits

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


def resplit(rows: list[dict[str, Any]], limits: ChunkLimits) -> list[list[dict[str, Any]]]:
    """把变换后的行按块上限重新切块（§3.6：DATA 输出 0..N 重切）。

    filter 可能让一块变成 0 行（此时返回空列表，**不是错误**，§C.2.5），aggregate
    可能让一块变成 1 行；所以这里必须能返回 [], [rows], [a,b] 三种情况。
    """
    if not rows:
        return []
    batches: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_bytes = 0
    for row in rows:
        size = payload_bytes([row])
        if current and (len(current) >= limits.block_rows or current_bytes + size > limits.block_bytes):
            batches.append(current)
            current, current_bytes = [], 0
        current.append(row)
        current_bytes += size
    if current:
        batches.append(current)
    return batches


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
    ) -> None:
        self.db = db
        self.plan = plan
        self.worker = worker or plan.worker
        self.trace_id = plan.trace_id or new_trace_id()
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
                        target_receipt={"rows": out.row_count, "bytes": out.bytes, "cost_ms": cost},
                    )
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

    # -- 打开连接 ------------------------------------------------------------ #
    async def _open_source(self, limits: ChunkLimits) -> tuple[_SyncWorker, Any, Any]:
        plan: SourcePlan = self.plan.source  # type: ignore[assignment]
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
        spec = plan.build_read_spec(limits)
        # 生成器在连接所在线程里创建并只在同一线程推进（`_next_chunk` 保证）
        cursor = await worker.call(connector.read_chunks, spec)
        # 供 `_current_read_facts` 读取该 connector 维护的逐分区读取事实（D-115）
        self._source_connector = connector
        return worker, connector, cursor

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

        def evaluate() -> list[dict[str, Any]]:
            if chain is None:
                return rows_in
            return chain.run(rows_in)

        # 纯块内计算，放哪个线程都行；跟 source 同线程以复用同一批数据拷贝
        transformed = await (worker.call(evaluate) if worker is not None else asyncio.sleep(0, evaluate()))
        batches = resplit(transformed, limits)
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
                    payload=payload_blob(out.rows),
                )
        self._output_index[chunk.partition_id] = base_index + len(batches)
        return outputs

    async def _write_sink(
        self, worker: _SyncWorker | None, sink: Any, chunk: Chunk, limits: ChunkLimits
    ) -> int:
        """写一块到目标库；返回本块耗时。写成功才返回（失败直接抛，不谎报成功）。"""
        if sink is None or self.plan.sink is None:
            return 0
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
            raise ConnError(
                "network",
                f"写目标超时（{SINK_WRITE_TIMEOUT_SECONDS:g} 秒），本步判失败",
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

    def _effect_key(self, chunk: Chunk) -> str:
        """块级幂等键：内容寻址，重放同一块得到同一个键（§5）。"""
        from dfc.common.jsonx import canonical_digest

        return canonical_digest(
            {
                "execution_id": self.plan.execution_id,
                "step_id": self.plan.step_id,
                "partition_id": chunk.partition_id,
                "chunk_id": chunk.chunk_id,
                "payload_sha256": chunk.payload_sha256,
                "idempotency": dict((self.plan.sink.idempotency if self.plan.sink else {}) or {}),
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

    def _compile_chain(self) -> OperatorChain:
        plan = self.plan.transform
        assert plan is not None
        chain = compile_chain(plan.operators, plan.build_schema())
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
