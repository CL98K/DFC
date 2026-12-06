"""远端 store 门面：子进程把持久化交给父进程代执行（§2.2 / 附录 D.1 / §3.6.3）。

三条硬约束（对应设计文档）：

1. **子进程不连 PG**。子进程没有连接池，所有 `store.*`（块摘要、执行日志、告警、
   transform 暂存、副作用收据）与 `load_limits` 都经 IPC 请父进程用它的 `Database`
   代执行；元数据权威只留在父进程（§2.2 / 附录 D.1）。
2. **一问一答即 PREPARE → PREPARED_ACK**（§3.6.3）。子进程封块后发
   `FRAME_STORE_CALL`，然后**阻塞等待** `FRAME_STORE_RESULT`；父进程事务落库成功才
   回 `ok: true`。父进程失败、拒绝或链路断开一律抛 `StoreCallError`，子进程据此失败
   （`StepRunner` 的 `except Exception` → step failed），**绝不乐观继续**。
3. **单帧 ≤ 64KB**（`ipc.MAX_FRAME_BYTES`）。块 payload 这类大对象不进帧：子进程先写
   spool 文件（`config.DATA_DIR / "spool" / <execution_id> / <step_id> / <chunk_id>.bin`），
   帧里只放路径 + sha256 + 字节数；父进程落库前校验路径规范、长度与摘要三者一致，
   成功后才删文件。同 id 不同摘要立即拒绝。

模块只依赖 `ipc`（帧编解码）与 `config`（spool 根），不含任何数据库依赖——这是
「子进程不连 PG」的静态保证之一。
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import logging
from pathlib import Path
from typing import Any

from dfc import config
from dfc.runtime.worker import ipc

log = logging.getLogger("dfc.runtime.step.remote_store")

#: 父进程把结果放在结果帧 `data` 的这个键下（`{"ok": true, "result": ...}`）
RESULT_KEY = "result"


class StoreCallError(RuntimeError):
    """一次远端持久化未获父进程确认（拒绝、失败或链路断开）。

    §3.6.3 不允许跳过：调用方必须让本次 step 失败，而不是带着未确认的块继续跑。
    """


# ---------------------------------------------------------------------------
# spool：大 payload 只走文件，帧里只留路径 + 摘要 + 长度
# ---------------------------------------------------------------------------
def spool_root() -> Path:
    """spool 根目录（`data/spool`）。"""
    return Path(config.DATA_DIR) / "spool"


def _safe(part: str) -> str:
    """把 id 变成可安全落盘的目录/文件名段（禁分隔符与 `..`）。"""
    text = str(part or "").strip()
    if not text:
        return "_"
    cleaned = "".join(ch if (ch.isalnum() or ch in "-_.") else "_" for ch in text)
    if cleaned in {"", ".", ".."}:
        return "_"
    return cleaned[:120]


def spool_path(execution_id: str, step_id: str, chunk_id: str) -> Path:
    """规范 spool 路径：`<DATA_DIR>/spool/<execution_id>/<step_id>/<chunk_id>.bin`。"""
    return spool_root() / _safe(execution_id) / _safe(step_id) / f"{_safe(chunk_id)}.bin"


def write_spooled_payload(ref: dict[str, Any], payload: bytes) -> dict[str, Any]:
    """写 spool 文件并补全 `ref` 的 `sha256` / `bytes`，返回可进帧的描述。"""
    path = Path(str(ref["path"]))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    ref = dict(ref)
    ref["sha256"] = hashlib.sha256(payload).hexdigest()
    ref["bytes"] = len(payload)
    return ref


def read_spooled_payload(ref: dict[str, Any]) -> bytes:
    """读回 spool payload，并校验「路径规范 + 长度 + 摘要」三者一致。

    任何不一致都视为分叉（§3.6.3「同 ID 不同摘要立即拒绝」），直接抛
    `StoreCallError`，由父进程回 `ok: false` 让子进程失败。
    """
    execution_id = str(ref.get("execution_id") or "")
    step_id = str(ref.get("step_id") or "")
    chunk_id = str(ref.get("chunk_id") or "")
    expected = spool_path(execution_id, step_id, chunk_id)
    path = Path(str(ref.get("path") or ""))
    if path != expected:
        raise StoreCallError(f"spool 路径不规范（chunk={chunk_id}）：{path} != {expected}")
    try:
        blob = path.read_bytes()
    except OSError as exc:
        raise StoreCallError(f"读不到 spool payload（chunk={chunk_id}）：{exc}") from exc
    expect_bytes = int(ref.get("bytes") or -1)
    if len(blob) != expect_bytes:
        raise StoreCallError(f"spool 长度不符（chunk={chunk_id}）：{len(blob)} != {expect_bytes}")
    digest = hashlib.sha256(blob).hexdigest()
    expect_sha = str(ref.get("sha256") or "")
    if digest != expect_sha:
        raise StoreCallError(f"spool 摘要不符（chunk={chunk_id}）：{digest} != {expect_sha}")
    return blob


def cleanup_spool_file(path: str | Path) -> None:
    """落库成功后清理 spool 文件与其空目录（清理失败只告警，不影响已提交的事实）。"""
    target = Path(path)
    try:
        target.unlink(missing_ok=True)
    except OSError as exc:
        log.warning("清理 spool 文件失败（%s）：%s", target, exc)
        return
    root = spool_root()
    for parent in (target.parent, target.parent.parent):
        if parent == root or root not in parent.parents:
            break
        try:
            parent.rmdir()
        except OSError:
            break


# ---------------------------------------------------------------------------
# 子进程侧客户端
# ---------------------------------------------------------------------------
class RemoteStore:
    """子进程侧的持久化客户端：把 `store.*` 变成「请父进程代执行」的同步往返。

    一个实例只有一个读者：`poll_stop()`（`StepRunner.should_stop` 用）与
    `store_call()` 共用同一条管道，谁先读到帧谁分派——`store_result` 一定会被缓存到
    `_results`，绝不会被当成无关帧丢掉。
    """

    #: `store.py` / `plan.load_limits` 用这个标记判断「首参是远端门面」还是本地 `Database`
    is_remote_store = True

    def __init__(self, conn: Any, *, step_id: str = "", execution_id: str = "", poll_timeout: float = 0.05) -> None:
        self._conn = conn
        self._step_id = str(step_id or "")
        self._execution_id = str(execution_id or "")
        self._poll_timeout = max(0.0, float(poll_timeout))
        self._seq = itertools.count(1)
        self._results: dict[str, dict[str, Any]] = {}
        self._stopped = False
        self._broken = False
        self._limits: dict[str, Any] | None = None

    # ---- 链路状态 -------------------------------------------------------
    @property
    def broken(self) -> bool:
        """父进程侧管道是否已断（断开后任何持久化都无法确认）。"""
        return self._broken

    def poll_stop(self) -> bool:
        """非阻塞读一帧：置停止标志；`store_result` 缓存待取，不当噪音丢弃。"""
        if self._stopped:
            return True
        if self._broken:
            self._stopped = True
            return True
        try:
            while self._conn.poll(0):
                frame = ipc.recv_frame(self._conn)
                if frame is None:
                    self._broken = True
                    self._stopped = True
                    break
                self._dispatch(frame)
        except (EOFError, OSError):
            self._broken = True
            self._stopped = True
        return self._stopped

    def _dispatch(self, frame: dict[str, Any]) -> None:
        kind = frame.get("type")
        data = frame.get("data") or {}
        if kind == ipc.FRAME_STOP:
            self._stopped = True
            log.debug("子进程收到停止帧：%s", data.get("reason"))
        elif kind == ipc.FRAME_STORE_RESULT:
            call_id = str(data.get("call_id") or "")
            self._results[call_id] = dict(data)
        else:
            log.debug("子进程忽略帧：%s", kind)

    # ---- 请求-应答 ------------------------------------------------------
    async def store_call(self, op: str, args: dict[str, Any] | None = None) -> Any:
        """发一次 `store_call` 并阻塞到父进程应答；失败一律抛 `StoreCallError`。"""
        if self._broken:
            raise StoreCallError(f"父进程链路已断开，{op} 无法确认（§3.6.3 不得跳过）")
        if op == "load_limits" and self._limits is not None:
            return dict(self._limits)
        payload = self._spool_payload(op, dict(args or {}))
        call_id = f"{self._step_id or 'step'}-{next(self._seq)}"
        frame = ipc.make_frame(
            ipc.FRAME_STORE_CALL,
            {"call_id": call_id, "op": op, "args": payload},
            id_=self._step_id,
        )
        try:
            ipc.send_frame(self._conn, frame)
        except (OSError, ValueError) as exc:  # FrameError 是 ValueError 的子类
            self._broken = True
            raise StoreCallError(f"向父进程发送 {op} 请求失败：{type(exc).__name__}: {exc}") from exc
        data = await self._wait_result(call_id, op)
        if not data.get("ok"):
            raise StoreCallError(f"父进程拒绝 {op}：{data.get('error') or '未知错误'}")
        result = data.get(RESULT_KEY)
        if op == "load_limits":
            self._limits = dict(result or {})
            return dict(self._limits)
        return result

    async def _wait_result(self, call_id: str, op: str) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        while True:
            cached = self._results.pop(call_id, None)
            if cached is not None:
                return cached
            if self._broken:
                raise StoreCallError(f"父进程链路已断开，{op} 未确认（§3.6.3 不得跳过）")
            frame = await loop.run_in_executor(None, ipc.recv_frame, self._conn)
            if frame is None:
                self._broken = True
                raise StoreCallError(f"父进程提前关闭管道，{op} 未确认（§3.6.3 不得跳过）")
            self._dispatch(frame)

    def _spool_payload(self, op: str, args: dict[str, Any]) -> dict[str, Any]:
        """把 `bytes` payload 换成 spool 描述（帧里只留路径 + 摘要 + 长度）。"""
        payload = args.get("payload")
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            return args
        blob = bytes(payload)
        execution_id = str(args.get("execution_id") or args.get("plan_id") or self._execution_id or "")
        step_id = str(args.get("step_id") or self._step_id or "")
        chunk_id = str(args.get("output_chunk_id") or args.get("chunk_id") or f"{op}-{next(self._seq)}")
        path = spool_path(execution_id, step_id, chunk_id)
        ref = write_spooled_payload(
            {
                "path": str(path),
                "execution_id": execution_id,
                "step_id": step_id,
                "chunk_id": chunk_id,
            },
            blob,
        )
        args.pop("payload", None)
        args["payload_ref"] = ref
        log.debug("payload 已落 spool：%s（%s 字节，op=%s）", path, ref["bytes"], op)
        return args


# ---------------------------------------------------------------------------
# 与 `store.*` 同名同参的门面（首参换成远端客户端）
# ---------------------------------------------------------------------------
#: 这几个 op 名与 `dfc.runtime.step.store` 的函数名一一对应，父进程按名字分派。
async def record_chunk(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str,
    chunk_id: str,
    kind: str,
    payload_sha256: str,
    rows: int,
    bytes_: int,
    attempt: int,
    epoch: int,
    trace_id: str,
    edge_id: str = "__source__",
    partition_id: str = "__single__",
    output_index: int | None = None,
    chunk_no: int | None = None,
    parent_chunk_ids: Any = (),
    close_reason: str = "rows",
    status: str = "committed",
    cost_ms: int | None = None,
    worker: str | None = None,
    encoding_version: str | None = None,
) -> None:
    """远端版 `store.record_chunk`（块摘要落库由父进程代执行）。

    形参必须与 `dfc.runtime.step.store.record_chunk` 一一对应：`store.record_chunk`
    用 `_rpc_args(locals())` 把实参原样透传过来，少一个就 TypeError。
    """
    await store.store_call(
        "record_chunk",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "chunk_id": chunk_id,
            "kind": kind,
            "payload_sha256": payload_sha256,
            "rows": rows,
            "bytes_": bytes_,
            "attempt": attempt,
            "epoch": epoch,
            "trace_id": trace_id,
            "edge_id": edge_id,
            "partition_id": partition_id,
            "output_index": output_index,
            "chunk_no": chunk_no,
            "parent_chunk_ids": list(parent_chunk_ids or ()),
            "close_reason": close_reason,
            "status": status,
            "cost_ms": cost_ms,
            "worker": worker,
            "encoding_version": encoding_version,
        },
    )


async def record_log(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str | None,
    level: str,
    msg: str,
    trace_id: str = "",
) -> None:
    """远端版 `store.record_log`。"""
    await store.store_call(
        "record_log",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "level": level,
            "msg": msg,
            "trace_id": trace_id,
        },
    )


async def raise_alert(
    store: RemoteStore,
    *,
    level: str,
    type_: str,
    title: str,
    target: str | None = None,
    execution_id: str = "",
    step_id: str = "",
    epoch: int | None = None,
    trace_id: str = "",
    component: str = "dfc-worker",
    role: str = "worker",
    safe_message: str = "",
) -> str:
    """远端版 `store.raise_alert`，返回父进程生成的 alert id。

    参数与 `store.raise_alert` **逐项一致**：父进程按同名关键字执行，
    少传一个就写出「不知道谁发的、谁也看不见」的告警（`scope`/`trace_id` 必填语义）。
    """
    result = await store.store_call(
        "raise_alert",
        {
            "level": level,
            "type_": type_,
            "title": title,
            "target": target,
            "execution_id": execution_id,
            "step_id": step_id,
            "epoch": epoch,
            "trace_id": trace_id,
            "component": component,
            "role": role,
            "safe_message": safe_message,
        },
    )
    return str(result or "")


async def record_source_chunk(
    store: RemoteStore,
    *,
    plan_id: str,
    partition_id: str,
    kind: str,
    seq_id: Any,
    chunk_id: str,
    record_range: Any,
    source_version: Any,
    encoding_version: Any,
    payload_sha256: str,
    payload_bytes: int,
    row_count: int,
    prepared_epoch: int,
    ordinal: int | None = None,
    eof_sequence: Any = None,
    payload: bytes | None = None,
    rebuild_spec: Any = None,
    state: str = "PREPARED",
    broker_sequence: Any = None,
) -> None:
    """远端版 `store.record_source_chunk`（`payload` 字节走 spool）。"""
    await store.store_call(
        "record_source_chunk",
        {
            "plan_id": plan_id,
            "partition_id": partition_id,
            "kind": kind,
            "seq_id": seq_id,
            "chunk_id": chunk_id,
            "record_range": record_range,
            "source_version": source_version,
            "encoding_version": encoding_version,
            "payload_sha256": payload_sha256,
            "payload_bytes": payload_bytes,
            "row_count": row_count,
            "prepared_epoch": prepared_epoch,
            "ordinal": ordinal,
            "eof_sequence": eof_sequence,
            "payload": payload,
            "rebuild_spec": rebuild_spec,
            "state": state,
            "broker_sequence": broker_sequence,
        },
    )


async def record_transform_chunk(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    output_index: int,
    attempt: int,
    epoch: int,
    parent_chunk_ids: Any,
    output_kind: str,
    output_chunk_id: str,
    payload_sha256: str,
    payload_bytes: int,
    row_count: int,
    payload: bytes | None = None,
    state: str = "PREPARED",
    encoding_version: str | None = None,
    row_schema: Any = None,
) -> None:
    """远端版 `store.record_transform_chunk`（`payload` 字节走 spool）。"""
    await store.store_call(
        "record_transform_chunk",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "partition_id": partition_id,
            "output_index": output_index,
            "attempt": attempt,
            "epoch": epoch,
            "parent_chunk_ids": list(parent_chunk_ids or ()),
            "output_kind": output_kind,
            "output_chunk_id": output_chunk_id,
            "payload_sha256": payload_sha256,
            "payload_bytes": payload_bytes,
            "row_count": row_count,
            "payload": payload,
            "state": state,
            "encoding_version": encoding_version,
            # 冻结行 schema 文档（§6.3.3 的 S）：JSON 帧里只能传纯 JSON 文档，不接受对象
            "row_schema": None if row_schema is None else dict(row_schema),
        },
    )


async def record_transform_completion(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    parent_chunk_ids: Any,
    attempt: int,
    epoch: int,
    trace_id: str = "",
) -> str:
    """远端版 `store.record_transform_completion`（D-245 零产出 COMPLETE 事实）。"""
    result = await store.store_call(
        "record_transform_completion",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "partition_id": partition_id,
            "parent_chunk_ids": list(parent_chunk_ids or ()),
            "attempt": attempt,
            "epoch": epoch,
            "trace_id": trace_id,
        },
    )
    return str(result or "")


async def record_sink_effect(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    chunk_id: str,
    payload_sha256: str,
    idempotency_key: str,
    state: str = "SUCCEEDED",
    target_receipt: dict[str, Any] | None = None,
    attempt: int = 1,
    epoch: int = 0,
) -> None:
    """远端版 `store.record_sink_effect`。"""
    await store.store_call(
        "record_sink_effect",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "partition_id": partition_id,
            "chunk_id": chunk_id,
            "payload_sha256": payload_sha256,
            "idempotency_key": idempotency_key,
            "state": state,
            "target_receipt": target_receipt,
            "attempt": attempt,
            "epoch": epoch,
        },
    )


async def load_limits(store: RemoteStore) -> Any:
    """远端版 `plan.load_limits`：父进程下发一次，之后由客户端缓存（每 step 一次往返）。"""
    data = await store.store_call("load_limits", {})
    from dfc.runtime.step.plan import ChunkLimits

    return ChunkLimits(
        block_rows=int(data["block_rows"]),
        block_bytes=int(data["block_bytes"]),
        block_latency_ms=int(data["block_latency_ms"]),
    )


async def read_frozen_inputs(
    store: RemoteStore,
    *,
    execution_id: str,
    step_id: str,
    after_partition: str = "",
    after_ordinal: int = -1,
    limit: int = 32,
    spool: bool = False,
) -> Any:
    """远端版 `store.read_frozen_inputs`：只读，块字节由父进程 spool 成 ref 回传（A05）。

    只读 op 不带 `payload`（写方向才需要 spool 描述）；返回的每个块要么带 `payload` 字节，
    要么带 `payload_ref`（路径 + 摘要 + 长度），由 `read_spooled_payload` 校验后读回。
    """
    return await store.store_call(
        "read_frozen_inputs",
        {
            "execution_id": execution_id,
            "step_id": step_id,
            "after_partition": after_partition,
            "after_ordinal": after_ordinal,
            "limit": limit,
            "spool": spool,
        },
    )

async def confirm_source_chunk(
    store: RemoteStore,
    *,
    plan_id: str,
    partition_id: str,
    chunk_id: str,
    broker_sequence: int,
) -> bool:
    """远端版 `store.confirm_source_chunk`：拿到实际 PubAck 之后把「已发布」写回 PG。

    子进程没有 PG 连接，确认必须由父进程落库（父进程也正因为这一行才知道块真的进了
    broker，而不是「落库即视为已发布」）。
    """
    result = await store.store_call(
        "confirm_source_chunk",
        {
            "plan_id": plan_id,
            "partition_id": partition_id,
            "chunk_id": chunk_id,
            "broker_sequence": int(broker_sequence),
        },
    )
    return bool(result)


async def source_chunk_state(
    store: RemoteStore, *, plan_id: str, partition_id: str, chunk_id: str
) -> Any:
    """远端版 `store.source_chunk_state`：某块的账本状态（R13）。"""
    result = await store.store_call(
        "source_chunk_state",
        {"plan_id": plan_id, "partition_id": partition_id, "chunk_id": chunk_id},
    )
    return None if result is None else str(result)


async def source_publish_checkpoint(store: RemoteStore, *, plan_id: str) -> Any:
    """远端版 `store.source_publish_checkpoint`：连续确认前缀（checkpoint）。"""
    return await store.store_call(
        "source_publish_checkpoint", {"plan_id": plan_id}
    )


async def record_source_plan(store: RemoteStore, *, row: dict, worker: str = "", epoch: int = 0) -> Any:
    """远端版 `store.record_source_plan`：把源计划本体与分区行交给父进程写（A05）。

    子进程没有 PG 连接，但计划文件里就有 `SourcePlan`（`row` = `to_row()` 形状，凭据已剥），
    所以提取步骤可以在写第一个块之前自己把「计划先写定」这条不变量落实，不依赖派工阶段
    是否已经登记过（幂等 upsert + `ON CONFLICT DO NOTHING`）。
    """
    return await store.store_call(
        "record_source_plan", {"row": dict(row), "worker": worker, "epoch": int(epoch)}
    )
