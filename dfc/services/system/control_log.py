"""控制面 logger → 服务日志 spool 的接入层（契约 §9.17 的 console 来源）。

为什么需要它：`/api/v1/servicesystem/service-logs` 只认识**已经落过盘**的来源，控制服务
自己的 logger 一直只写 stderr 与 ``logs/<service>.log``，所以页面上点开组件看不到
任何行。这里把根 logger 上的 INFO 及以上记录接到 `service_log.append_control_batch`，
写入与节点运行日志完全相同的 spool（``control:<component>:<instance_id>``，其中
`instance_id` 的尾部 pid 在登记身份里被去掉，见 `service_log.control_source_id`）。

三条硬约束（任务与契约共同要求）：

* **绝不阻塞业务线程**：`emit()` 只做格式化 + 入有界队列；真正的落盘由一条守护
  线程里的 asyncio 循环完成。队列满时丢弃并记 ``capacity`` 缺口（有界内存）。
* **不伪造行**：只转发真实 ``logging`` 记录，时间取记录发生时刻（UTC），
  ``trace_id`` 可空，级别映射 DEBUG/INFO/WARNING/ERROR。
* **不落秘密**：消息、logger、trace_id 全部过 `dfc.common.logging.redact()`，
  并按 UTF-8 边界截断，避免把口令/连接串写进可被查看的日志。

写者身份（差异文档 §9.30.1 / §9.30.2 的裁决）——这是本模块最重要的不变量：

1. **代际由服务端求解，写者绝不凭空 ``generation + 1``。** 服务端只接受
   ``accepted_through + 1`` 起的连续序列；写者一旦自行加代，服务端会原子关闭
   旧代际并把 ``accepted_through`` 归零，于是队首永远越界，形成线上
   ``common.bad_param 序列不连续`` 死循环。唯一例外是 §9.30.3 的**冲突换代**：
   服务端已经用 ``log.sequence_conflict`` 判定当前代际内的序列内容不可调和
   （同序异内容，典型是两个写者短暂并写同一槽位）时，写者请求 ``generation + 1``
   让服务端**原子关闭旧代际**，再把未发送条目从序列 1 重排继续——旧代际的序号
   在新代际里没有身份，原样重投只会 409 到进程退出。换代有次数与间隔上限，
   且每次都记 ERROR 留证据，绝不静默修补。
2. **每批先持久不可变待确认批，再由 200 的连续水位提交游标。** ``state.json``
   里同时保存已确认游标（generation / accepted_through / 文件游标）与在途的
   ``pending`` 批（generation / sequence / 内容摘要 / 文件游标）。发送前落盘，
   收到 200 且水位覆盖该批后才原子替换成新游标并删除 pending。
3. **超时/重启按原身份重投。** 不清 spool、不重编号、不重置游标、不自动修补；
   ``pending`` 原样重发（同 generation、同 sequence、同内容），服务端按
   「同序同内容幂等 200 / 同序异内容 409」判定。缺口只能由写者用显式 ``gaps``
   声明（队列满时 ``capacity``），写者不会为对上游标而平移序列。
4. **退避统一 1/2/4/8/16/30s 有界**，发送失败与来源登记/心跳失败共用同一条
   序列，成功后复位。

安装/卸载由调用方成对完成：``start_control_log_sink(...)`` 返回对象，进程退出
（或 ``--once`` 自检收尾）时调用 ``.stop()``；``stop()`` 会做一次最终 flush。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Iterable

from dfc import config
from dfc.common import logging as logconf
from dfc.common import timeutil
from dfc.common.errors import ApiError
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
#: 上报失败后的统一退避序列（秒，取满后停在上限）。
#: 契约 §9.17.3：发送失败与来源登记失败共用「1/2/4/8/16/30s，上限 30s」。
BACKOFF_SCHEDULE_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 16.0, 30.0)
BACKOFF_BASE_SECONDS = BACKOFF_SCHEDULE_SECONDS[0]
BACKOFF_MAX_SECONDS = BACKOFF_SCHEDULE_SECONDS[-1]
#: stop() 等待落盘线程的上限（秒）：超时就放弃，绝不卡住进程退出。
STOP_TIMEOUT_SECONDS = 5.0
#: 一次 flush 里最多携带的 gap 区间数。
MAX_BATCH_GAPS = 40
#: 一轮 flush 内最多连续发送的批数（积压时尽快追平，但保持单轮有界）。
MAX_BATCHES_PER_FLUSH = 16

#: ``log.sequence_conflict`` 换代的次数上限与最小间隔：每次换代都会关闭对端代际，
#: 无上限的重试风暴会把服务端的分段反复搬进 ``retired/``（双写者互踢）。
MAX_REBASES = 3
REBASE_MIN_INTERVAL_SECONDS = 60.0
#: 落盘线程意外退出后的重启间隔（秒，逐次翻倍到上限；SYS05：线程顶层的意外
#: 异常只让本轮采集歇一下，不把采集活性永久带走）。
THREAD_RESTART_MIN_SECONDS = 5.0
THREAD_RESTART_MAX_SECONDS = 60.0

#: 待确认批的持久化目录（相对 ``config.LOG_DIR``）。写者重启后据此按
#: **原 generation/sequence/内容**重投，绝不重编号、不重置游标。
STATE_DIR_NAME = "control-log-state"
#: 仅供测试覆盖状态目录；生产路径只来自 ``config.LOG_DIR``，不新增生产 env 键。
STATE_DIR_ENV = "DFC_SERVICE_LOG_STATE_DIR"
#: 写者状态文件名与结构版本。
STATE_FILE_NAME = "state.json"
STATE_VERSION = 1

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


def _digest_payload(payload: Any) -> str:
    """不可变批的内容摘要：用于重启后核对「同序同内容」。"""
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def state_dir_for(source_id: str) -> Path:
    """写者侧的持久状态目录：``<LOG_DIR>/control-log-state/<digest>/``。

    生产路径只来自 ``config.LOG_DIR``（设计明令无 DFC_LOG_DIR env）；``STATE_DIR_ENV``
    仅供测试隔离，不参与生产配置。
    """
    root = os.environ.get(STATE_DIR_ENV)
    base = Path(root) if root else Path(logconf.log_directory(config.LOG_DIR)) / STATE_DIR_NAME
    digest = hashlib.sha256(source_id.encode("utf-8", "replace")).hexdigest()[:24]
    return base / digest


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    """原子替换 state.json：同目录临时文件 + fsync + os.replace。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    with open(tmp, "wb") as handle:
        handle.write(body)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        with open(path, "rb") as handle:
            data = json.loads(handle.read().decode("utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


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
                self._note_gap_locked(self._sequence)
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
    def _note_gap_locked(self, sequence: int) -> None:
        """合并相邻的丢弃区间；调用方必须已持有 ``self._lock``。"""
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

    def set_origin(self, accepted: int) -> bool:
        """把「下一条要编号的序列」接到服务端水位之后（只在队列为空时）。

        这是**起点设定**，不是重编号：写者启动时队列必然是空的，序号尚未分配给
        任何条目；一旦有未确认条目在队列/``pending`` 里，序列就是不可变的身份，
        这里拒绝改写并返回 ``False``（由调用方记告警，绝不静默平移）。
        """
        accepted = max(0, int(accepted))
        with self._lock:
            if self._queue or self._gaps:
                return False
            self._sequence = accepted
            return True

    def adopt_sequence(self, start_sequence: int) -> int:
        """换新代际后重排尚未发送的条目，返回最后分配的序号。

        与 :meth:`set_origin` 的分工：那个只设起点、拒绝重编号（同一代际内序号是
        不可变身份）；这里**重编号已分配序号**，只允许 `ControlLogSink` 在服务端
        用 ``log.sequence_conflict`` 判死当前代际、即将请求新代际时调用。旧代际的
        缺口区间（绝对序号）同样失效，一并清空——丢弃事实由写者记 ERROR 留痕。
        """
        start = max(1, int(start_sequence))
        with self._lock:
            sequence = start
            for item in self._queue:
                item["sequence"] = sequence
                sequence += 1
            self._gaps = []
            self._sequence = sequence - 1
            return self._sequence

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
        #: 写者身份：generation 只从服务端求解/沿用，绝不 +1（差异文档 §9.30.1）。
        self._generation = 0
        #: 服务端已确认的连续水位（来自 200 响应，绝不由本地序号推测）。
        self._accepted = 0
        #: 已确认批对应的文件游标（spool 字节锚点），随游标一起原子落盘。
        self._log_cursor: dict[str, Any] = {}
        #: 在途的不可变待确认批；存在即代表「已发送但未确认」，重启后原样重投。
        self._pending: dict[str, Any] | None = None
        #: 已退役（服务端关闭该代际）的旧批：不重投、不重编号，只保留证据。
        self._retired: dict[str, Any] | None = None
        self._state_path = state_dir_for(self.source_id) / STATE_FILE_NAME
        self._state_loaded = False
        self._installed = False
        self._started = False
        self._errors = 0
        self._flushed = 0
        #: 冲突换代次数与上次换代的时刻（限流 + 可观测，见 ``MAX_REBASES``）。
        self._rebases = 0
        self._rebase_at = 0.0
        self._last_heartbeat = 0.0
        #: 连续失败次数与下一次允许上报的时刻（time.monotonic）。
        #: 失败按统一序列 1/2/4/8/16/30s 退避，成功（实批或心跳）后复位。
        self._failures = 0
        self._retry_at = 0.0
        #: 内存进度已推进、但状态还没写下去（提交后写盘失败）：下一轮补写（SYS05）。
        self._state_dirty = False

    # -- 属性 --------------------------------------------------------------
    @property
    def handler(self) -> ControlLogHandler:
        return self._handler

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def pending(self) -> dict[str, Any] | None:
        """当前在途的不可变批（测试与运维核对用，只读拷贝）。"""
        return dict(self._pending) if self._pending else None

    @property
    def stats(self) -> dict[str, int]:
        data = self._handler.stats()
        data["flushed"] = self._flushed
        data["errors"] = self._errors
        data["pending"] = 1 if self._pending else 0
        data["rebases"] = self._rebases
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
            # 顺序很关键：先读持久状态、再求解服务端身份、最后才 install()。
            # 这样任何被采集到的记录都从「服务端水位 + 1」开始编号，既不会在
            # install 与设起点之间漏号，也不需要事后重编号。
            self._load_state()
            # 每次都求解一次服务端身份：本地游标可能落后于服务端水位（上次
            # 200 后进程在提交前消失），此时直接采用服务端水位，绝不平移序号。
            self._resolve_identity()
            self._set_handler_origin()
            self.install()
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

    # -- 持久状态 ----------------------------------------------------------
    def _load_state(self) -> None:
        """读回已确认游标与在途批；坏文件按「无状态」处理，绝不猜测。"""
        if self._state_loaded:
            return
        self._state_loaded = True
        data = _read_json(self._state_path)
        if not data:
            return
        if str(data.get("source_id") or "") != self.source_id:
            log.warning(
                "%s 日志状态文件来源不匹配（%s），忽略: %s",
                self.component,
                data.get("source_id"),
                self._state_path,
            )
            return
        try:
            generation = int(data.get("generation") or 0)
            accepted = max(0, int(data.get("accepted_through") or 0))
        except (TypeError, ValueError):
            return
        self._generation = generation
        self._accepted = accepted
        self._log_cursor = dict(data.get("log_cursor") or {})
        pending = data.get("pending")
        if isinstance(pending, dict) and isinstance(pending.get("entries"), list):
            pending_generation = int(pending.get("generation") or generation or 0)
            if generation and pending_generation and pending_generation != generation:
                # 旧代际的待确认批：身份已由服务端关闭，重投只会 cursor_expired。
                # 按设计不修补、不重编号，保留为 retired 证据后改用服务端代际。
                self._retired = pending
                log.error(
                    "%s 本地待确认批代际 %s 与已确认代际 %s 不一致，旧批退役保留证据",
                    self.component,
                    pending_generation,
                    generation,
                )
            else:
                self._pending = pending
                self._generation = self._generation or pending_generation
                digest = pending.get("digest")
                if digest and digest != self._pending_digest(pending):
                    log.warning("%s 待确认批内容摘要与状态文件不符，按文件内容原样重投", self.component)
        retired = data.get("retired_pending")
        if isinstance(retired, dict) and self._retired is None:
            self._retired = retired

    def _state_payload(self) -> dict[str, Any]:
        return {
            "version": STATE_VERSION,
            "source_id": self.source_id,
            "component": self.component,
            "instance_id": self.instance_id,
            "generation": int(self._generation),
            "accepted_through": int(self._accepted),
            "log_cursor": dict(self._log_cursor),
            "pending": self._pending,
            "retired_pending": self._retired,
            "updated_at": service_log.fmt_rfc3339(timeutil.utcnow()),
        }

    def _save(self) -> None:
        """原子落盘；失败向上抛，由调用方决定是否退避（不发送未持久化的批）。"""
        _atomic_write_json(self._state_path, self._state_payload())

    def _persist(self, *, reason: str) -> bool:
        """把写者状态落盘；失败只记失败与退避，绝不把落盘线程带崩（SYS05）。

        已确认批的进度只存在内存里，进程内不丢；磁盘落后时由 ``_state_dirty``
        在下一轮补写。因此写盘失败不能上抛成线程终止。
        """
        try:
            self._save()
        except OSError as exc:
            self._errors += 1
            self._state_dirty = True
            delay = self._note_failure()
            log.error(
                "%s 日志写者状态无法持久化（%s，%.0fs 后重试；"
                "内存进度保留，已确认批不重投）：%s",
                self.component,
                reason,
                delay,
                exc,
            )
            return False
        self._state_dirty = False
        return True

    @staticmethod
    def _pending_digest(pending: dict[str, Any]) -> str:
        return _digest_payload(
            {
                "generation": pending.get("generation"),
                "entries": pending.get("entries"),
                "gaps": pending.get("gaps"),
            }
        )

    def _resolve_identity(self) -> bool:
        """向服务端求解当前 generation 与连续水位；失败返回 False（由调用方退避）。"""
        try:
            meta = service_log.load_source(self.source_id)
        except Exception as exc:  # noqa: BLE001 - 控制面不可达不是写者的错
            log.warning(
                "%s 日志来源身份求解失败：%s: %s",
                self.component,
                type(exc).__name__,
                logconf.redact(str(exc)),
            )
            return False
        if not isinstance(meta, dict):
            # 服务端还没登记过该来源：从 1 起编号；代际等首批到达后由服务端落定。
            if self._generation <= 0:
                self._generation = 1
                self._save_quietly()
            return True
        try:
            generation = max(1, int(meta.get("generation") or 1))
            accepted = max(0, int(meta.get("accepted_through") or 0))
        except (TypeError, ValueError):
            return False
        if self._generation and generation != self._generation:
            if self._pending:
                self._retired = self._pending
                self._pending = None
                log.error(
                    "%s 服务端代际 %s 与本地待确认批代际 %s 不一致："
                    "旧批退役保留证据（不重编号、不自动修补），改用服务端当前代际",
                    self.component,
                    generation,
                    self._generation,
                )
            self._generation = generation
            self._accepted = accepted
            self._save_quietly()
            self._set_handler_origin()
            return True
        self._generation = generation
        if accepted > self._accepted:
            # 服务端水位领先本地游标（上次 200 后进程没来得及提交游标）：
            # 直接采用服务端水位，绝不把本地序号平移过去。
            self._accepted = accepted
            self._save_quietly()
            self._set_handler_origin()
        return True

    def _save_quietly(self) -> None:
        try:
            self._save()
        except OSError:
            log.warning("%s 日志写者状态保存失败: %s", self.component, self._state_path)

    def _set_handler_origin(self) -> None:
        """把 handler 的起点设到「已确认水位 / 在途批末端」之后。"""
        origin = max(
            int(self._accepted),
            int((self._pending or {}).get("last_sequence") or 0),
        )
        if not self._handler.set_origin(origin):
            # 队列已有条目说明序号已经分配：此时改写就是重编号，禁止。
            log.warning(
                "%s 日志队列已有未确认条目，拒绝重置序号起点（origin=%s）",
                self.component,
                origin,
            )

    def _rebase_generation(self, *, reason: str) -> bool:
        """换新代际并从序列 1 重排未发送条目（只在服务端判死当前代际时调用）。

        为什么不能就地平移序号：同一代际内的序号是**不可变身份**，服务端按
        「同序同内容幂等 200 / 同序异内容 409」判定，把队首平移到
        ``accepted_through + 1`` 会让同一个序号先后指向不同内容，仍然 409。换代是
        唯一合法续写：请求 ``generation + 1`` 后服务端 ``_close_generation`` 会原子
        关闭旧代次、把旧分段搬进 ``retired/``，并把 ``accepted_through``/``gaps``/
        ``latest_sequence`` 归零，新代际因此可以从 1 重新编号。

        旧代际里已声明过的缺口区间在新代际没有对应序号，一并放弃并在 ERROR 里
        写明丢弃条数（丢弃事实不靠服务端缺口表达，但绝不静默）。
        """
        now = time.monotonic()
        if self._rebases >= MAX_REBASES:
            log.error(
                "%s 控制面日志换代已达上限 %s 次，停止自动修复（在途批原样保留，"
                "需人工核对服务端来源状态）：%s",
                self.component,
                MAX_REBASES,
                logconf.redact(reason),
            )
            return False
        if self._rebase_at and now - self._rebase_at < REBASE_MIN_INTERVAL_SECONDS:
            log.error(
                "%s 控制面日志换代被限流（距上次 %.0fs < %.0fs）：%s",
                self.component,
                now - self._rebase_at,
                REBASE_MIN_INTERVAL_SECONDS,
                logconf.redact(reason),
            )
            return False
        pending = self._pending
        entries = [dict(item) for item in (pending or {}).get("entries") or []]
        gaps = list((pending or {}).get("gaps") or [])
        dropped = sum(
            int(gap["to_sequence"]) - int(gap["from_sequence"]) + 1 for gap in gaps
        )
        generation = int(self._generation) + 1
        for index, item in enumerate(entries, start=1):
            item["sequence"] = index
        # 队列里更新的条目接在在途批之后，保持「旧内容先、新内容后」。
        handler_last = self._handler.adopt_sequence(len(entries) + 1)
        self._generation = generation
        self._accepted = 0
        if self._retired is None and pending is not None:
            self._retired = pending
        if entries or handler_last > len(entries):
            last_sequence = max(len(entries), handler_last)
            rebuilt: dict[str, Any] = {
                "generation": generation,
                "first_sequence": 1,
                "last_sequence": last_sequence,
                "entries": entries,
                "gaps": [],
                "log_cursor": dict((pending or {}).get("log_cursor") or {}),
                "created_at": (pending or {}).get("created_at")
                or service_log.fmt_rfc3339(timeutil.utcnow()),
            }
            rebuilt["digest"] = self._pending_digest(rebuilt)
            self._pending = rebuilt
        else:
            # 只有缺口、没有条目的批：新代际不需要它，丢弃并留痕。
            self._pending = None
        self._rebases += 1
        self._rebase_at = now
        log.error(
            "%s 控制面日志换新代际：generation %s → %s，未发送条目重排为序列 1..%s，"
            "旧代际缺口声明一并放弃（丢弃 %s 个序列），原因：%s",
            self.component,
            generation - 1,
            generation,
            max(len(entries), handler_last),
            dropped,
            logconf.redact(reason),
        )
        if not self._persist(reason="换代重编号"):
            return False
        self._note_success()
        return True

    def _snapshot_log_cursor(self) -> dict[str, Any]:
        """当前 spool 的文件游标（字节锚点），与批一起落盘用于对账。

        只读取服务端 meta，纯观测：游标由 200 水位提交，绝不据此回退/重编号。
        """
        try:
            meta = service_log.load_source(self.source_id)
        except Exception:  # noqa: BLE001
            return {}
        if not isinstance(meta, dict):
            return {}
        return {
            "spool_generation": int(meta.get("generation") or 0),
            "spool_bytes": int(meta.get("bytes") or 0),
        }

    # -- 发送 --------------------------------------------------------------
    def _thread_main(self) -> None:
        """落盘线程主循环：顶层意外异常只重启本轮，不终止采集活性（SYS05）。

        内存里的已确认水位与在途批在重启后原样接着用（``_pending``/``_accepted``
        是实例状态，不随 event loop 一起丢），因此重启不会重投已确认的批。
        """
        attempt = 0
        while True:
            if self._stop.is_set():
                return
            loop = asyncio.new_event_loop()
            crashed = False
            delay = 0.0
            try:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(self._run_loop())
            except Exception:  # noqa: BLE001 - 守护线程不能把进程带崩
                crashed = True
                attempt += 1
                delay = min(
                    THREAD_RESTART_MIN_SECONDS * (2 ** (attempt - 1)),
                    THREAD_RESTART_MAX_SECONDS,
                )
                log.warning(
                    "%s 日志落盘线程异常退出（第 %s 次），%.1fs 后重启"
                    "（内存进度保留，已确认批不重投；SYS05）",
                    self.component,
                    attempt,
                    delay,
                    exc_info=True,
                )
            finally:
                try:
                    loop.run_until_complete(loop.shutdown_asyncgens())
                except Exception:  # noqa: BLE001 - 关闭阶段不再上抛
                    pass
                finally:
                    loop.close()
                    asyncio.set_event_loop(None)
            if not crashed:
                return
            if self._stop.wait(delay):
                return

    async def _run_loop(self) -> None:
        # 先 flush 一次：即使启动后还没有任何日志，也立刻登记/刷新来源。
        while not self._stop.is_set():
            await self._flush()
            # 用 Event.wait 代替 sleep：stop() 能立刻唤醒线程，不必等满一个
            # 轮询间隔（否则 join 超时后线程会带着旧状态继续跑）。
            if self._stop.wait(self._flush_interval):
                break
        await self._flush()

    def _note_failure(self) -> float:
        """记一次失败并推进退避；返回下一次允许上报的间隔（秒）。"""
        index = min(self._failures, len(BACKOFF_SCHEDULE_SECONDS) - 1)
        delay = BACKOFF_SCHEDULE_SECONDS[index]
        self._failures += 1
        self._retry_at = time.monotonic() + delay
        return delay

    def _note_success(self) -> None:
        """一次成功上报（实批或心跳）后复位退避。"""
        self._failures = 0
        self._retry_at = 0.0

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
            delay = self._note_failure()
            log.warning(
                "%s 控制面日志心跳失败（%.0fs 后重试）：%s: %s",
                self.component,
                delay,
                type(exc).__name__,
                logconf.redact(str(exc)),
            )
            return
        self._note_success()

    def _cut_batch(self) -> dict[str, Any] | None:
        """从队列切出一批，构造不可变待确认批（含 generation/sequence/内容/游标）。"""
        entries, gaps = self._handler.drain(max_entries=self._batch_items)
        if not entries and not gaps:
            return None
        sequences = [int(item["sequence"]) for item in entries]
        sequences += [int(gap["from_sequence"]) for gap in gaps]
        tails = [int(gap["to_sequence"]) for gap in gaps]
        pending: dict[str, Any] = {
            "generation": int(self._generation),
            "first_sequence": min(sequences),
            "last_sequence": max(sequences + tails),
            "entries": entries,
            "gaps": gaps,
            "log_cursor": self._snapshot_log_cursor(),
            "created_at": service_log.fmt_rfc3339(timeutil.utcnow()),
        }
        pending["digest"] = self._pending_digest(pending)
        return pending

    def _commit(self, watermark: int) -> bool:
        """按 200 的连续水位提交游标；水位只前进、不倒退、不猜测。"""
        pending = self._pending
        if pending is None:
            return True
        first = int(pending["first_sequence"])
        last = int(pending["last_sequence"])
        entries = list(pending.get("entries") or [])
        gaps = list(pending.get("gaps") or [])
        if watermark >= last:
            committed = len(entries)
            self._accepted = max(self._accepted, watermark)
            self._log_cursor = dict(pending.get("log_cursor") or {})
            self._pending = None
            self._persist(reason="提交游标")
            self._note_success()
            self._flushed += committed
            # 真实批次已经刷新过 last_received_at，心跳从这一刻重新计时。
            self._last_heartbeat = time.monotonic()
            return True
        if watermark >= first - 1:
            # 服务端只接受了批的一部分（理论上整批原子，这里仍按水位保守处理）：
            # 后缀保持原 sequence/内容成为新的在途批，前缀计入已确认。
            kept_entries = [item for item in entries if int(item["sequence"]) > watermark]
            kept_gaps = [gap for gap in gaps if int(gap["to_sequence"]) > watermark]
            committed = len(entries) - len(kept_entries)
            self._accepted = max(self._accepted, watermark)
            if kept_entries or kept_gaps:
                sequences = [int(item["sequence"]) for item in kept_entries]
                sequences += [int(gap["from_sequence"]) for gap in kept_gaps]
                tails = [int(gap["to_sequence"]) for gap in kept_gaps]
                suffix = {
                    "generation": int(pending["generation"]),
                    "first_sequence": min(sequences),
                    "last_sequence": max(sequences + tails),
                    "entries": kept_entries,
                    "gaps": kept_gaps,
                    "log_cursor": dict(pending.get("log_cursor") or {}),
                    "created_at": pending.get("created_at"),
                }
                suffix["digest"] = self._pending_digest(suffix)
                self._pending = suffix
            else:
                self._pending = None
                self._log_cursor = dict(pending.get("log_cursor") or {})
            self._persist(reason="提交游标")
            self._note_success()
            self._flushed += committed
            self._last_heartbeat = time.monotonic()
            return True
        log.error(
            "%s 服务端确认水位 %s 落后于在途批起点 %s：不重编号、不重置，"
            "保留原批退避重投（需人工核对 spool 与状态文件）",
            self.component,
            watermark,
            first,
        )
        return False

    async def _flush(self) -> None:
        # 退避窗口内不请求：失败后的下一轮可能还在退避期，紧转会刷告警。
        if time.monotonic() < self._retry_at:
            return
        # 上一次提交已把内存进度推进、状态却没写下去：这一轮先补写成功再继续，
        # 否则重启后会拿旧状态重投已经确认过的批（SYS05）。
        if self._state_dirty and not self._persist(reason="补写状态"):
            return
        if self._generation <= 0 and not self._resolve_identity():
            self._note_failure()
            return
        for _ in range(MAX_BATCHES_PER_FLUSH):
            if self._pending is None:
                batch = self._cut_batch()
                if batch is None:
                    await self._heartbeat_if_due()
                    return
                self._pending = batch
            # 每批先持久不可变待确认批（generation/sequence/内容 + 文件游标），
            # 再发 HTTP：进程在发送中途消失时，重启能按原身份重投。
            if not self._persist(reason="待确认批"):
                return
            pending = self._pending
            try:
                result = await service_log.append_control_batch(
                    source_id=self.source_id,
                    component=self.component,
                    instance_id=self.instance_id,
                    generation=int(pending["generation"]),
                    entries=list(pending.get("entries") or []),
                    gaps=list(pending.get("gaps") or []),
                )
            except ApiError as exc:
                if str(getattr(exc, "err", "")) == "log.sequence_conflict":
                    log.error(
                        "%s 控制面日志序列冲突（generation=%s，序列 %s-%s）：%s；"
                        "换新代际并从序列 1 续写",
                        self.component,
                        pending["generation"],
                        pending.get("first_sequence"),
                        pending.get("last_sequence"),
                        logconf.redact(str(exc)),
                    )
                    if self._rebase_generation(reason=f"{exc.err}: {exc.message}"):
                        # 换代已落盘：立刻用新代际重投，不再按原身份等 30s 退避。
                        continue
                self._errors += 1
                delay = self._note_failure()
                log.warning(
                    "%s 控制面日志上报失败（%.0fs 后按原 generation/sequence 重投）："
                    "%s: %s",
                    self.component,
                    delay,
                    type(exc).__name__,
                    logconf.redact(str(exc)),
                )
                return
            except Exception as exc:  # noqa: BLE001 - 失败保留原批，退避后原身份重投
                self._errors += 1
                delay = self._note_failure()
                log.warning(
                    "%s 控制面日志上报失败（%.0fs 后按原 generation/sequence 重投）："
                    "%s: %s",
                    self.component,
                    delay,
                    type(exc).__name__,
                    logconf.redact(str(exc)),
                )
                return
            watermark = 0
            if isinstance(result, dict):
                try:
                    watermark = int(result.get("accepted_through") or 0)
                except (TypeError, ValueError):
                    watermark = 0
            if not self._commit(watermark):
                self._errors += 1
                self._note_failure()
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
