"""单机本地总线：落盘消息日志 + 每消费组独立位点（架构设计 §8.3 的等价物）。

为什么需要它：设计把块流交给 NATS JetStream，但开发/测试机没有 nats-server 二进制，
也不能联网安装（PyPI 不可达）。于是这里实现一个**语义等价**的后端，让执行面
（step → worker → 账本）能真跑、能被测试；生产部署必须切回 NATS，见 `factory.py`。

与 JetStream 对齐的语义（缺一条都会让本地通过的代码在生产出错）：

1. **持久**：payload 与 headers 都落盘，进程重启后仍在（对应 stream 的持久化）；
2. **每边独立消费组**：一个 (subject, group) 一份位点，互不推进对方（durable consumer）；
3. **重放**：显式 `from_seq` 从该序号重读且**不改**该组持久位点（§8.16 序号补偿）；
4. **at-least-once**：位点在「取到下一块」时才提交，处理中途崩溃会重投（§6.4 不承诺
   阻止已发出的外部副作用）；
5. **EOF 是独立控制消息**：由 kinds=EOF 的记录表达，`eof()` 同时要求「EOF 已发布」和
   「该组已消费到 EOF」，短暂读不到消息不算 EOF（§8.2.4）；
6. **缺口显式失败**：序号断档抛 `bus_gap`，不静默跳过（契约 §9.5）；
7. **cleanup 后不可再消费**：写 `deleted.json` 墓碑，之后读该执行一律 `bus_cleaned`，
   否则「读不到」会被误当成「这一步没产出」。

布局（一个执行一个目录，便于整执行删除）：

```
<root>/<execution_id>/manifest.json
<root>/<execution_id>/deleted.json                       # cleanup 墓碑
<root>/<execution_id>/subjects/dfc/exec/<eid>/<step>/<edge>/0000000001.bin
                                                          .0000000001.hdr.json
<root>/<execution_id>/groups/<group>/dfc/exec/<eid>/<step>/<edge>/offset.json
```

`.bin` 先写、`.hdr.json` 后写，后者是**提交标记**：没有 hdr 的 bin 视为写了一半的
垃圾，消费时跳过（等价于 JetStream 只暴露已提交的消息）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import threading
from pathlib import Path
from typing import Any, AsyncIterator, Sequence

from dfc import config
from dfc.common import timeutil
from dfc.runtime.transport.protocol import (
    MAX_PAYLOAD_BYTES,
    MAX_WIRE_MESSAGE_BYTES,
    BusManifest,
    TransportError,
    check_wire_budget,
    decode_headers,
    durable_name,
    encode_headers,
    stream_name,
    subject_for,  # noqa: F401  （对外复用，避免调用方自己拼 subject）
)

log = logging.getLogger(__name__)

_SAFE_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_SEQ_WIDTH = 10

#: 启动时必须出现的告警文案：不允许有人把本地后端当成生产能力（诚实性要求）。
DEV_ONLY_WARNING = (
    "本地总线（LocalBus）仅供单机开发与测试：位点与消息都在本机文件系统上，"
    "没有副本、没有 broker 保留期，生产必须使用 NATS JetStream（DFC_BUS=nats）。"
)


def _now_text() -> str:
    return timeutil.fmt()


class LocalBus:
    """落盘消息日志。方法都是协程，但内部是文件 IO（单机开发后端，不做线程池包装）。

    **为什么没有 broker/stream 上限核验**：NATS 后端必须在启动时核验 broker `max_payload`
    与 stream `max_msg_size` 不小于冻结 wire 预算（`接口契约.md:1369`），因为没有那一步，
    含信封的合法消息会被服务端/stream 静默拒收。本地后端没有 broker，也没有 stream 配置：
    容量只受文件系统剩余空间约束（`publish` 直接写文件，写不下就是 `OSError`），所以不存在
    「部署配置小于 wire 预算」这种失败模式，也就没有可核验的对象。消息大小本身**仍然**走
    同一道冻结 wire 预算（见 `publish` 里的 `check_wire_budget`），这一点不豁免。
    """

    backend = "local"

    def __init__(self, root: str | os.PathLike[str] | None = None, *, warn: bool = True) -> None:
        if root is None:
            root = os.environ.get("DFC_BUS_DIR") or (Path(config.DATA_DIR) / "bus")
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._last_seq: dict[tuple[str, str], int] = {}
        #: EOF 序号缓存：`kind=EOF` 的消息发布后不再变化，反复扫描目录纯属浪费。
        self._eof_cache: dict[tuple[str, str], int] = {}
        if warn:
            log.warning(DEV_ONLY_WARNING)

    # ---- 路径 -----------------------------------------------------------
    def _exec_dir(self, execution_id: str) -> Path:
        if not _SAFE_RE.match(execution_id or ""):
            raise TransportError("bad_subject", "execution_id 含非法字符", detail=execution_id)
        return self.root / execution_id

    def _subject_dir(self, execution_id: str, subject: str) -> Path:
        """subject 的 `.` 直接映射成目录层级：天然可读，也不会让两个 subject 撞名。"""
        parts = subject.split(".")
        for part in parts:
            if not _SAFE_RE.match(part):
                raise TransportError("bad_subject", "subject 段含非法字符", detail=subject)
        return self._exec_dir(execution_id).joinpath(*parts)

    def _group_dir(self, execution_id: str, group: str, subject: str) -> Path:
        """消费组位点目录：`groups/<group>/<subject 路径>`，与消息目录同构但物理隔离。"""
        if not _SAFE_RE.match(group or ""):
            raise TransportError("bad_group", "消费组名含非法字符", detail=group)
        base = self._exec_dir(execution_id) / "groups" / group / "subjects"
        return base.joinpath(*subject.split("."))

    def _manifest_path(self, execution_id: str) -> Path:
        return self._exec_dir(execution_id) / "manifest.json"

    def _tombstone_path(self, execution_id: str) -> Path:
        return self._exec_dir(execution_id) / "deleted.json"

    def _record_paths(self, execution_id: str, subject: str, seq: int) -> tuple[Path, Path]:
        base = self._subject_dir(execution_id, subject)
        return base / f"{seq:0{_SEQ_WIDTH}d}.bin", base / f"{seq:0{_SEQ_WIDTH}d}.hdr.json"

    # ---- 生命周期 -------------------------------------------------------
    async def provision(self, execution_id: str, subjects: Sequence[str]) -> BusManifest:
        """建目录 + 冻结 manifest；重复调用幂等，新增 subject 时 generation+1。"""
        if self._tombstone_path(execution_id).exists():
            raise TransportError("bus_cleaned", "该执行的数据总线已清理，不能重新建立", detail=execution_id)
        wanted = [str(s) for s in subjects]
        for subject in wanted:
            parsed_exec, _, _ = self._split(subject)
            if parsed_exec != execution_id:
                raise TransportError("bad_subject", "subject 与 execution 不匹配", detail=subject)
        self._exec_dir(execution_id).mkdir(parents=True, exist_ok=True)
        existing = self._read_manifest(execution_id)
        if existing is None:
            manifest = BusManifest(
                execution_id=execution_id,
                stream=stream_name(execution_id),
                subjects=tuple(dict.fromkeys(wanted)),
                backend=self.backend,
                config={
                    "root": str(self.root),
                    "kind": "local-filesystem",
                    # 预算照样进 manifest：本地与 NATS 走同一冻结值，便于比对。
                    "max_payload_bytes": MAX_PAYLOAD_BYTES,
                    "max_wire_message_bytes": MAX_WIRE_MESSAGE_BYTES,
                },
                generation=1,
                created_at=_now_text(),
            )
        else:
            merged = tuple(dict.fromkeys((*existing.subjects, *wanted)))
            generation = existing.generation if merged == existing.subjects else existing.generation + 1
            manifest = BusManifest(
                execution_id=execution_id,
                stream=existing.stream,
                subjects=merged,
                backend=self.backend,
                config=existing.config,
                generation=generation,
                created_at=existing.created_at,
            )
        self._write_manifest(manifest)
        for subject in manifest.subjects:
            self._subject_dir(execution_id, subject).mkdir(parents=True, exist_ok=True)
        return manifest

    async def publish(self, subject: str, payload: bytes, *, headers: dict[str, Any] | None = None) -> int:
        """追加一条消息，返回序号。未声明的 subject 一律拒绝（拓扑在 provision 冻结）。"""
        execution_id, _, _ = self._split(subject)
        self._require_ready(execution_id, subject)
        if not isinstance(payload, bytes | bytearray):
            raise TransportError("bad_payload", "payload 必须是 bytes", detail=type(payload).__name__)
        data = bytes(payload)
        encoded = encode_headers(headers)
        # 与 NATS 后端同一判据（冻结 wire 预算）：payload 单品超限 → payload_too_large；
        # payload + 信封 + headers 整条超限 → wire_too_large。本地后端没有 broker 放宽的必要，
        # 也必须不放宽，否则「本地能过、生产发不出」的块会被开发期一路掩盖到上线。
        check_wire_budget(subject, data, encoded)
        with self._lock:
            seq = self._next_seq(execution_id, subject)
            bin_path, hdr_path = self._record_paths(execution_id, subject, seq)
            bin_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_bin = bin_path.with_suffix(".bin.tmp")
            tmp_bin.write_bytes(data)
            os.replace(tmp_bin, bin_path)
            record = {
                "seq": seq,
                "subject": subject,
                "headers": encoded,
                "bytes": len(data),
                "created_at": _now_text(),
            }
            tmp_hdr = hdr_path.with_suffix(".json.tmp")
            tmp_hdr.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp_hdr, hdr_path)  # 提交标记：hdr 出现才算这条消息存在
            self._last_seq[(execution_id, subject)] = seq
        return seq

    async def consume(
        self,
        subject: str,
        group: str,
        from_seq: int | None = None,
        *,
        follow: bool = False,
        idle_timeout: float = 1.0,
        batch: int = 64,
    ) -> AsyncIterator[tuple[int, bytes, dict[str, Any]]]:
        """逐条消费（异步生成器）。

        位点提交时机 = 「取到下一条」：处理中途崩溃会重投，语义是 at-least-once。
        显式 `from_seq` 是重放，不推进该组位点。
        """
        execution_id, _, _ = self._split(subject)
        self._require_ready(execution_id, subject)
        replay = from_seq is not None
        cursor = int(from_seq) if replay else self._read_offset(execution_id, group, subject) + 1
        emitted = 0
        while True:
            record = self._read_record(execution_id, subject, cursor)
            if record is None:
                if self._gap_exists(execution_id, subject, cursor):
                    raise TransportError(
                        "bus_gap", "消息序号出现缺口，必须显式失败而不是跳过", detail=f"{subject} 缺 seq={cursor}"
                    )
                if not follow:
                    return
                if self._eof_reached(execution_id, subject, group):
                    return
                await asyncio.sleep(min(idle_timeout, 0.2))
                continue
            seq, payload, headers = record
            yield seq, payload, headers
            # 生成器被恢复执行 = 消费方已经处理完上一条
            if not replay:
                self._write_offset(execution_id, group, subject, seq)
            cursor = seq + 1
            emitted += 1
            if emitted >= batch and not follow:
                return

    async def eof(self, subject: str, group: str) -> bool:
        """EOF 已发布且该组消费到 EOF；两者缺一都为 False（§8.2.4）。"""
        execution_id, _, _ = self._split(subject)
        self._require_ready(execution_id, subject)
        return self._eof_reached(execution_id, subject, group)

    async def last_seq(self, subject: str) -> int:
        """该边当前最大序号（0 = 还没有消息）。诊断/测试用。"""
        execution_id, _, _ = self._split(subject)
        self._require_ready(execution_id, subject)
        return self._next_seq(execution_id, subject) - 1

    async def group_offset(self, subject: str, group: str) -> int:
        """该消费组已提交位点（0 = 尚未消费）。诊断/测试用。"""
        execution_id, _, _ = self._split(subject)
        return self._read_offset(execution_id, group, subject)

    async def cleanup(self, execution_id: str) -> None:
        """整执行删除；写墓碑保证「清理后不可再消费」跨进程也成立。"""
        exec_dir = self._exec_dir(execution_id)
        if not exec_dir.exists():
            # 仍写墓碑：将来若有人拿同一 execution 重新 provision，必须失败而不是「复活」。
            exec_dir.mkdir(parents=True, exist_ok=True)
        tombstone = self._tombstone_path(execution_id)
        tombstone.write_text(
            json.dumps({"execution_id": execution_id, "deleted_at": _now_text(), "backend": self.backend}, ensure_ascii=False),
            encoding="utf-8",
        )
        for entry in list(exec_dir.iterdir()):
            if entry == tombstone:
                continue
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                try:
                    entry.unlink()
                except OSError:  # pragma: no cover - 只影响清理彻底性
                    log.warning("清理 %s 时删不掉 %s", execution_id, entry)
        for key in [k for k in self._last_seq if k[0] == execution_id]:
            self._last_seq.pop(key, None)
        for key in [k for k in self._eof_cache if k[0] == execution_id]:
            self._eof_cache.pop(key, None)

    async def close(self) -> None:
        """本地后端没有连接需要释放；保留方法以对齐 Bus 契约。"""
        return None

    # ---- 内部实现 -------------------------------------------------------
    def _split(self, subject: str) -> tuple[str, str, str]:
        parts = str(subject).split(".")
        if len(parts) != 5 or parts[0] != "dfc" or parts[1] != "exec":
            raise TransportError("bad_subject", "subject 必须形如 dfc.exec.<execution>.<step>.<edge>", detail=subject)
        return parts[2], parts[3], parts[4]

    def _read_manifest(self, execution_id: str) -> BusManifest | None:
        path = self._manifest_path(execution_id)
        if not path.exists():
            return None
        try:
            return BusManifest.from_json(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError) as exc:
            raise TransportError("manifest_broken", "manifest 无法解析", detail=str(exc)) from exc

    def _write_manifest(self, manifest: BusManifest) -> None:
        path = self._manifest_path(manifest.execution_id)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(manifest.to_json(), ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, path)

    def _require_ready(self, execution_id: str, subject: str) -> None:
        """执行没 provision、或被 cleanup 都不允许读写——避免读到「空」当成没数据。"""
        if self._tombstone_path(execution_id).exists():
            raise TransportError("bus_cleaned", "该执行的数据总线已清理，不能再消费", detail=execution_id)
        manifest = self._read_manifest(execution_id)
        if manifest is None:
            raise TransportError("bus_missing", "该执行尚未 provision 数据总线", detail=execution_id)
        if subject not in manifest.subjects:
            raise TransportError("unknown_subject", "subject 不在本次执行冻结的拓扑里", detail=subject)

    def _next_seq(self, execution_id: str, subject: str) -> int:
        """下一条消息的序号。

        内存缓存只是加速，不是权威：进程重启后必须从磁盘重算，否则序号会回退、
        覆盖已有消息（本地后端没有 broker 帮忙分配序号）。
        """
        key = (execution_id, subject)
        cached = self._last_seq.get(key)
        if cached is not None:
            return cached + 1
        self._last_seq[key] = self._max_seq_on_disk(execution_id, subject)
        return self._last_seq[key] + 1

    def _max_seq_on_disk(self, execution_id: str, subject: str) -> int:
        directory = self._subject_dir(execution_id, subject)
        last = 0
        if directory.exists():
            for entry in directory.iterdir():
                seq = self._seq_of(entry.name)
                if seq is not None:
                    last = max(last, seq)
        return last

    @staticmethod
    def _seq_of(name: str) -> int | None:
        """从 `0000000007.bin` / `0000000007.hdr.json` 取序号；别的文件返回 None。"""
        if not (name.endswith(".bin") or name.endswith(".hdr.json")):
            return None
        stem = name.split(".", 1)[0]
        if len(stem) != _SEQ_WIDTH or not stem.isdigit():
            return None
        return int(stem)

    def _read_record(self, execution_id: str, subject: str, seq: int) -> tuple[int, bytes, dict[str, Any]] | None:
        bin_path, hdr_path = self._record_paths(execution_id, subject, seq)
        if not hdr_path.exists() or not bin_path.exists():
            return None
        try:
            record = json.loads(hdr_path.read_text(encoding="utf-8"))
            payload = bin_path.read_bytes()
        except (OSError, ValueError) as exc:
            raise TransportError("bus_broken", "消息文件无法读取", detail=str(exc)) from exc
        headers = decode_headers(record.get("headers") or {})
        return int(record.get("seq", seq)), payload, headers

    def _gap_exists(self, execution_id: str, subject: str, cursor: int) -> bool:
        """`cursor` 这条缺失、但后面还有别的记录 → 序号缺口。

        本地后端不做保留期裁剪，所以出现缺口只能是文件被误删或损坏；按 §8.2.4
        必须显式失败，绝不能当成 EOF 静默跳过。
        """
        directory = self._subject_dir(execution_id, subject)
        if not directory.exists():
            return False
        for entry in directory.iterdir():
            seq = self._seq_of(entry.name)
            if seq is not None and seq > cursor:
                return True
        return False

    def _eof_seq(self, execution_id: str, subject: str) -> int | None:
        """该边 EOF 消息的序号（没有返回 None）。

        `follow=True` 的消费循环会反复问「到 EOF 了吗」，所以命中后缓存；EOF 一旦
        发布就不再变化（一条边只有一个结束点，§8.2.4）。
        """
        key = (execution_id, subject)
        cached = self._eof_cache.get(key)
        if cached is not None:
            return cached
        directory = self._subject_dir(execution_id, subject)
        if directory.exists():
            for entry in sorted(directory.glob("*.hdr.json")):
                try:
                    record = json.loads(entry.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                headers = decode_headers(record.get("headers") or {})
                if str(headers.get("kind", "")).upper() == "EOF":
                    self._eof_cache[key] = int(record.get("seq", 0) or 0)
                    break
        return self._eof_cache.get(key)

    def _eof_reached(self, execution_id: str, subject: str, group: str) -> bool:
        """EOF 已发布 **且** 该组位点已越过它。只满足前者是「上游结束了但本组没读完」。"""
        eof_seq = self._eof_seq(execution_id, subject)
        if eof_seq is None:
            return False
        return self._read_offset(execution_id, group, subject) >= eof_seq

    def _offset_path(self, execution_id: str, group: str, subject: str) -> Path:
        return self._group_dir(execution_id, group, subject) / "offset.json"

    def _read_offset(self, execution_id: str, group: str, subject: str) -> int:
        path = self._offset_path(execution_id, group, subject)
        if not path.exists():
            return 0
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return 0
        try:
            return int(data.get("offset", 0))
        except (TypeError, ValueError):
            return 0

    def _write_offset(self, execution_id: str, group: str, subject: str, seq: int) -> None:
        path = self._offset_path(execution_id, group, subject)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        payload = {"group": group, "subject": subject, "offset": int(seq), "updated_at": _now_text()}
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)