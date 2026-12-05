"""控制面 logger → 服务日志 spool 的接入层（契约 §9.17 的 console 来源）。

为什么需要它：`/api/v1/service-logs/sources` 只认识**已经落过盘**的来源，控制服务
自己的 logger 一直只写 stderr 与 ``logs/<service>.log``，所以页面上点开组件看不到
任何行。这里把根 logger 上的 INFO 及以上记录接到 `service_log.append_control_batch`，
写入与节点运行日志完全相同的 spool（``control:<component>:<instance_id>``）。

三条硬约束（任务与契约共同要求）：

* **绝不阻塞业务线程**：`emit()` 只做格式化 + 入有界队列；真正的落盘由一条守护
  线程里的 asyncio 循环完成。队列满时丢弃并记 ``capacity`` 缺口（有界内存）。
* **不伪造行**：只转发真实 ``logging`` 记录，时间取记录发生时刻（UTC），
  ``trace_id`` 可空，级别映射 DEBUG/INFO/WARNING/ERROR。
* **不落秘密**：消息、logger、trace_id 全部过 `dfc.common.logging.redact()`，
  并按 UTF-8 边界截断，避免把口令/连接串写进可被查看的日志。

安装/卸载由调用方成对完成：``start_control_log_sink(...)`` 返回对象，进程退出
（或 ``--once`` 自检收尾）时调用 ``.stop()``；``stop()`` 会做一次最终 flush。
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import deque
from typing import Any, Iterable

from dfc.common import logging as logconf
from dfc.common import timeutil
from dfc.services.system import service_log

log = logging.getLogger(__name__)

#: 本模块自己的日志不再回灌，避免上报失败时形成自激循环。
_INTERNAL_PREFIX = __name__

#: 队列容量（条目数）。单条上限约 6KiB，满队列最坏约 12MiB。
DEFAULT_CAPACITY = 2048
#: 每次提交的最大条目数（契约单批上限 200，留出 gap 的位置）。
DEFAULT_BATCH_ITEMS = 100
#: 单条消息字符/字节上限（远小于 spool 的 8KiB，防止异常文本撑爆分段）。
MAX_MSG_CHARS = 2000
MAX_MSG_BYTES = 6 * 1024
#: logger 名与 trace_id 上限。
MAX_NAME_CHARS = 128
#: 落盘线程的刷新间隔（秒）：页面 5s 轮询，0.5s 足够新鲜。
FLUSH_INTERVAL_SECONDS = 0.5
#: 空闲采集的存活心跳（秒）：远小于 180s 陈旧界限，又不会为每轮空转写盘。
#: 只刷新来源的 last_received_at，不产生日志条目。
HEARTBEAT_INTERVAL_SECONDS = 60.0
#: stop() 等待落盘线程的上限（秒）：超时就放弃，绝不卡住进程退出。
STOP_TIMEOUT_SECONDS = 5.0
#: 一次 flush 里最多携带的 gap 区间数。
MAX_BATCH_GAPS = 40

_LEVEL_NAMES = {
    logging.DEBUG: "DEBUG",
    logging.INFO: "INFO",
    logging.WARNING: "WARNING",
    logging.ERROR: "ERROR",
    logging.CRITICAL: "ERROR",
}


def _clip(text: str, *, max_chars: int, max_bytes: int) -> tuple[str, bool]:
    """按字符数与 UTF-8 字节数双重截断，返回（文本, 是否截断）。"""
    removed = "\x00"
    if removed in text:
        text = text.replace(removed, "")
    truncated = False
    if len(text) > max_chars:
        text = text[:max_chars]
        truncated = True
    encoded = text.encode("utf-8", "replace")
    if len(encoded) > max_bytes:
        text = encoded[:max_bytes].decode("utf-8", "ignore")
        truncated = True
    return text, truncated


class ControlLogHandler(logging.Handler):
    """把记录放进有界内存队列；emit() 只做内存操作，失败一律吞掉。"""

    #: `logconf.configure()` 重建控制台/文件 handler 时不要摘掉采集 handler，
    #: 否则运行中调整日志级别会让 console 来源静默断流。
    preserve_on_reconfigure = True

    def __init__(
        self,
        *,
        source_id: str,
        capacity: int = DEFAULT_CAPACITY,
        level: int = logging.INFO,
        secrets: Iterable[str] = (),
    ) -> None:
        super().__init__(level=level)
        self.source_id = source_id
        self._capacity = max(1, int(capacity))
        self._queue: deque[dict[str, Any]] = deque()
        self._gaps: list[list[int]] = []
        self._lock = threading.Lock()
        self._sequence = 0
        self._attempted = 0
        self._accepted = 0
        self._dropped = 0
        # 只替换足够长的已知秘密，避免把 "a" 这种片段误伤成 ***。
        self._secrets = tuple(
            sorted((item for item in secrets if isinstance(item, str) and len(item) >= 4),
                   key=len, reverse=True)
        )

    # -- logging.Handler ---------------------------------------------------
    def emit(self, record: logging.LogRecord) -> None:
        try:
            if record.levelno < logging.INFO:
                return
            if record.name.startswith(_INTERNAL_PREFIX):
                return
            item = self._build(record)
        except Exception:  # noqa: BLE001 - 日志链路的异常绝不能被业务线程看到
            return
        with self._lock:
            self._sequence += 1
            self._attempted += 1
            if len(self._queue) >= self._capacity:
                self._dropped += 1
                self._note_gap(self._sequence)
                return
            item["sequence"] = self._sequence
            self._queue.append(item)
            self._accepted += 1

    def _build(self, record: logging.LogRecord) -> dict[str, Any]:
        message = logconf.redact(record.getMessage())
        for secret in self._secrets:
            message = message.replace(secret, logconf.REDACTED)
        message, truncated = _clip(message, max_chars=MAX_MSG_CHARS, max_bytes=MAX_MSG_BYTES)
        logger_name, _ = _clip(
            logconf.redact(record.name), max_chars=MAX_NAME_CHARS, max_bytes=MAX_NAME_CHARS
        )
        trace_raw = getattr(record, "trace_id", None)
        trace_id: str | None = None
        if trace_raw is not None:
            trace_id, _ = _clip(
                logconf.redact(str(trace_raw)),
                max_chars=MAX_NAME_CHARS,
                max_bytes=MAX_NAME_CHARS,
            )
            trace_id = trace_id or None
        item: dict[str, Any] = {
            "ts": service_log.fmt_rfc3339(timeutil.utcnow()),
            "level": _LEVEL_NAMES.get(record.levelno, "INFO"),
            "logger": logger_name or record.name[:MAX_NAME_CHARS],
            "msg": message,
            "truncated": truncated,
        }
        if trace_id is not None:
            item["trace_id"] = trace_id
        return item

    # -- 队列操作（线程安全） ----------------------------------------------
    def _note_gap(self, sequence: int) -> None:
        if self._gaps and self._gaps[-1][1] + 1 == sequence:
            self._gaps[-1][1] = sequence
        else:
            self._gaps.append([sequence, sequence])

    @staticmethod
    def _merge_gaps(gaps: Iterable[Iterable[int]]) -> list[list[int]]:
        ordered = sorted([int(a), int(b)] for a, b in gaps)
        merged: list[list[int]] = []
        for start, end in ordered:
            if merged and start <= merged[-1][1] + 1:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([start, end])
        return merged

    def drain(
        self, *, max_entries: int = DEFAULT_BATCH_ITEMS, max_gaps: int = MAX_BATCH_GAPS
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """取出一批条目和能覆盖其序列的缺口；未覆盖的缺口留到下一批。"""
        with self._lock:
            entries: list[dict[str, Any]] = []
            while self._queue and len(entries) < max_entries:
                entries.append(self._queue.popleft())
            last_sequence = entries[-1]["sequence"] if entries else 0
            merged = self._merge_gaps(self._gaps)
            gaps: list[dict[str, Any]] = []
            keep: list[list[int]] = []
            for start, end in merged:
                if (not entries or start <= last_sequence) and len(gaps) < max_gaps:
                    gaps.append(
                        {"from_sequence": start, "to_sequence": end, "reason": "capacity"}
                    )
                else:
                    keep.append([start, end])
            self._gaps = keep
            return entries, gaps

    def requeue(
        self,
        entries: Iterable[dict[str, Any]],
        gaps: Iterable[dict[str, Any]],
    ) -> None:
        """提交失败时把条目放回队首（顺序不变），超出容量则丢弃最新并记缺口。"""
        with self._lock:
            for item in reversed(list(entries)):
                self._queue.appendleft(item)
            for gap in gaps:
                self._gaps.append([int(gap["from_sequence"]), int(gap["to_sequence"])])
            self._gaps = self._merge_gaps(self._gaps)
            while len(self._queue) > self._capacity:
                self._dropped += 1
                self._note_gap(self._queue.pop()["sequence"])

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "attempted": self._attempted,
                "accepted": self._accepted,
                "dropped": self._dropped,
                "queued": len(self._queue),
                "gaps": len(self._gaps),
            }


class ControlLogSink:
    """一个控制服务实例的日志接入点：安装 handler + 守护线程落盘。"""

    def __init__(
        self,
        *,
        component: str,
        instance_id: str,
        capacity: int = DEFAULT_CAPACITY,
        batch_items: int = DEFAULT_BATCH_ITEMS,
        secrets: Iterable[str] = (),
        flush_interval: float = FLUSH_INTERVAL_SECONDS,
    ) -> None:
        self.component = component
        self.instance_id = instance_id
        self.source_id = service_log.control_source_id(component, instance_id)
        self._batch_items = max(1, min(int(batch_items), service_log.MAX_BATCH_ITEMS - MAX_BATCH_GAPS))
        self._flush_interval = max(0.05, float(flush_interval))
        self._handler = ControlLogHandler(
            source_id=self.source_id, capacity=capacity, secrets=secrets
        )
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._guard = threading.Lock()
        self._generation = 0
        self._installed = False
        self._started = False
        self._errors = 0
        self._flushed = 0
        self._last_heartbeat = 0.0

    # -- 属性 --------------------------------------------------------------
    @property
    def handler(self) -> ControlLogHandler:
        return self._handler

    @property
    def stats(self) -> dict[str, int]:
        data = self._handler.stats()
        data["flushed"] = self._flushed
        data["errors"] = self._errors
        return data

    def install(self) -> bool:
        """把 handler 挂到根 logger；同一 source_id 只挂一次。"""
        root = logging.getLogger()
        for handler in root.handlers:
            if isinstance(handler, ControlLogHandler) and handler.source_id == self.source_id:
                return False
        root.addHandler(self._handler)
        self._installed = True
        return True

    def detach(self) -> None:
        if not self._installed:
            return
        logging.getLogger().removeHandler(self._handler)
        self._installed = False

    # -- 生命周期 ----------------------------------------------------------
    def start(self) -> "ControlLogSink":
        with self._guard:
            if self._started:
                return self
            self.install()
            self._generation = self._next_generation()
            self._started = True
            self._thread = threading.Thread(
                target=self._thread_main,
                name=f"dfc-log-sink-{self.component}",
                daemon=True,
            )
            self._thread.start()
        return self

    def stop(self) -> None:
        with self._guard:
            thread = self._thread
            self._thread = None
            was_started = self._started
            self._started = False
        self._stop.set()
        if thread is not None and thread.is_alive():
            thread.join(STOP_TIMEOUT_SECONDS)
        self.detach()
        if not was_started:
            return

    # -- 内部 --------------------------------------------------------------
    def _next_generation(self) -> int:
        """续接同实例已有来源的代际：重启后从 1 重新计数，旧段被新代际覆盖。"""
        try:
            meta = service_log.load_source(self.source_id)
        except Exception:  # noqa: BLE001 - 读不到就按新来源处理，不挡启动
            meta = None
        if meta:
            try:
                return int(meta.get("generation") or 0) + 1
            except (TypeError, ValueError):
                pass
        return int(time.time() * 1000)

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(self._run_loop())
        except Exception:  # noqa: BLE001 - 守护线程不能把进程带崩
            log.warning("%s 日志落盘线程异常退出", self.component, exc_info=True)
        finally:
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            finally:
                loop.close()
                asyncio.set_event_loop(None)

    async def _run_loop(self) -> None:
        # 先 flush 一次：即使启动后还没有任何日志，也立刻登记/刷新来源。
        while not self._stop.is_set():
            await self._flush()
            await asyncio.sleep(self._flush_interval)
        await self._flush()

    async def _heartbeat_if_due(self) -> None:
        """空闲轮的心跳：刷新来源 last_received_at，避免 180s 后误判 stale。"""
        now = time.monotonic()
        if now - self._last_heartbeat < HEARTBEAT_INTERVAL_SECONDS:
            return
        # 先记时再尝试：失败也按同一节奏重试，避免每 0.5s 刷一条告警。
        self._last_heartbeat = now
        try:
            await service_log.heartbeat_control_source(
                source_id=self.source_id,
                component=self.component,
                instance_id=self.instance_id,
                generation=self._generation,
            )
        except Exception as exc:  # noqa: BLE001 - 心跳失败不能拖垮采集线程
            self._errors += 1
            log.warning(
                "%s 控制面日志心跳失败（%.0fs 后重试）：%s: %s",
                self.component,
                HEARTBEAT_INTERVAL_SECONDS,
                type(exc).__name__,
                logconf.redact(str(exc)),
            )

    async def _flush(self) -> None:
        while True:
            entries, gaps = self._handler.drain(max_entries=self._batch_items)
            if not entries and not gaps:
                await self._heartbeat_if_due()
                return
            try:
                await service_log.append_control_batch(
                    source_id=self.source_id,
                    component=self.component,
                    instance_id=self.instance_id,
                    generation=self._generation,
                    entries=entries,
                    gaps=gaps,
                )
            except Exception as exc:  # noqa: BLE001 - 失败留在队列，下一轮重试
                self._errors += 1
                self._handler.requeue(entries, gaps)
                log.warning(
                    "%s 控制面日志上报失败（下一轮重试）：%s: %s",
                    self.component,
                    type(exc).__name__,
                    logconf.redact(str(exc)),
                )
                return
            self._flushed += len(entries)
            # 真实批次已经刷新过 last_received_at，心跳从这一刻重新计时。
            self._last_heartbeat = time.monotonic()
            if len(entries) < self._batch_items:
                return


def start_control_log_sink(
    *,
    component: str,
    instance_id: str,
    capacity: int = DEFAULT_CAPACITY,
    secrets: Iterable[str] = (),
) -> ControlLogSink:
    """安装并启动一个控制面日志接入点，返回可 `stop()` 的句柄。"""
    sink = ControlLogSink(
        component=component,
        instance_id=instance_id,
        capacity=capacity,
        secrets=secrets,
    )
    sink.start()
    # 真实生命周期事件，不是伪造行：让来源在启动后立即有据可查。
    logging.getLogger(component).info(
        "控制面日志采集已接入：instance=%s component=%s", instance_id, component
    )
    return sink
