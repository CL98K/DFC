"""业务空间永久删除的独立恢复日志（部署与运维 §6.2 / D-05 上半）。

设计判据（`docs/design/部署与运维.md:394-402`）：

- 独立追加服务必须在**独立故障域**：不是业务 PG 的 outbox，也不是备份台账；
- 记录字段固定：`schema_version`、`event_type`、`event_id`、`workspace_id`、
  `operation_id`、`workspace_revision`、`requested_at`、`requested_by`、
  `request_hash`、`audit_snapshot`、`previous_record_hash`、`record_hash`、
  `key_version`、`signature`；
- 规范字节是 **RFC 8785 JCS 的 UTF-8**：
  `record_hash = SHA-256(JCS(record 去 record_hash、signature))`；
  Ed25519 detached 签名覆盖 `JCS(record 去 signature)`（即含 record_hash 与
  key_version）；
- 全局串行 append + hash chain：追加前读 head，以 expected
  `previous_record_hash`/`sequence` 做 CAS；并发前序冲突重读 head、按同一冻结
  事件重建 chain envelope，**不覆盖旧记录**；
- `event_id` 唯一：同 id 同冻结内容返回原记录/收据而不重复 append，异内容为
  conflict；`head` 已推进也不改写原链；
- 持久后返回单调递增 `sequence`/游标、`record_hash` 与签名收据；
- 断链、签名错误、游标回退 → quarantine，禁止清理/重投掩盖。

本模块只做「独立追加 + 回读」，不做 PG 确认；PG 侧的 CAS 与状态机在
`deletion_outbox`。两者都完成，DELETE 才能返回 202。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import os
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from dfc import config
from dfc.common import jsonx
from dfc.services.security import credential_files

#: 记录格式版本。字段语义变化时递增，历史记录保持可读。
SCHEMA_VERSION = 1

#: 记录文件与 head 元数据文件名。
LOG_NAME = "records.log"
HEAD_NAME = "head.json"
KEYS_DIR = "keys"
QUARANTINE_DIR = "quarantine"
LOCK_NAME = ".append.lock"

#: 参与「同 id 同冻结内容」比对的字段。`sequence`/`previous_record_hash` 属于
#: chain envelope（head 推进后重建），不算冻结内容；签名与 hash 是派生值。
FROZEN_FIELDS = (
    "schema_version",
    "event_type",
    "event_id",
    "workspace_id",
    "operation_id",
    "workspace_revision",
    "requested_at",
    "requested_by",
    "request_hash",
    "audit_snapshot",
    "key_version",
)


class JournalUnavailable(RuntimeError):
    """日志未配置或不可写：调用方必须以 503 `common.not_ready` 收尾。"""


class JournalIntegrityError(RuntimeError):
    """断链 / 签名错误 / 游标回退：该记录必须进 quarantine，不得清理或重投。"""


class JournalConflict(RuntimeError):
    """同 event_id 出现不同冻结内容：拒绝 append，交人工隔离。"""


class _Head:
    __slots__ = ("sequence", "record_hash")

    def __init__(self, sequence: int, record_hash: str | None) -> None:
        self.sequence = sequence
        self.record_hash = record_hash


def _decode_key(raw: str) -> Ed25519PrivateKey:
    """接受 base64 或十六进制编码的 32 字节种子。

    密钥文本的来源由 `credential_files.journal_key_source()` 决定：优先 §6.2「独立凭据」
    口径的凭据文件（`DFC_JOURNAL_KEY_FILE`），内联 `DFC_JOURNAL_KEY` 只作旧部署降级。
    本函数只管**解码**，不判断来源合法性——文件权限、符号链接、大小那些拒收在
    `dfc/services/security/credential_files.py` 里做，避免同一份判断两处实现。
    """
    text = (raw or "").strip()
    if not text:
        raise JournalUnavailable(
            "未配置 DFC_JOURNAL_KEY_FILE / DFC_JOURNAL_KEY，无法为删除记录签名"
        )
    seed: bytes | None = None
    try:
        candidate = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        candidate = b""
    if len(candidate) == 32:
        seed = candidate
    else:
        try:
            candidate = bytes.fromhex(text)
        except ValueError:
            candidate = b""
        if len(candidate) == 32:
            seed = candidate
    if seed is None:
        raise JournalUnavailable(
            "journal 私钥必须是 32 字节的 base64 或十六进制 Ed25519 种子"
            "（DFC_JOURNAL_KEY_FILE 的文件内容，或 DFC_JOURNAL_KEY 的值）"
        )
    return Ed25519PrivateKey.from_private_bytes(seed)


class JournalService:
    """一个日志目录对应的追加服务。构造无 IO，首次使用才落盘。

    `key_source` 只是**来源旁证**（`"file"` / `"inline"` / `"explicit"`），用于日志与运维
    核对签名私钥走的是哪条载体；它不改变记录格式，也不写进签名覆盖的字节。
    """

    def __init__(
        self,
        root: Path,
        private_key: Ed25519PrivateKey,
        key_version: str,
        key_source: str = "inline",
    ) -> None:
        self.root = root
        self._private = private_key
        self.key_version = key_version
        self.key_source = key_source
        self._lock = asyncio.Lock()
        self._index: dict[str, dict[str, Any]] | None = None

    # -- 路径 --------------------------------------------------------------- #

    @property
    def log_path(self) -> Path:
        return self.root / LOG_NAME

    @property
    def head_path(self) -> Path:
        return self.root / HEAD_NAME

    def public_key(self) -> Ed25519PublicKey:
        return self._private.public_key()

    # -- 对外 API ----------------------------------------------------------- #

    async def append(self, record: dict[str, Any]) -> dict[str, Any]:
        """追加一条记录并返回收据；同 id 同内容幂等，异内容 conflict。

        持久化边界：只有 `records.log` 已 fsync，且用独立读句柄逐字节回读、
        重验记录签名并重验整条链（以及 head 已指向该记录）之后，才返回收据。
        `_index` 只是回读通过后的加速缓存，不参与“是否持久化”的判定。
        """
        event_id = str(record.get("event_id") or "")
        if not event_id:
            raise JournalConflict("记录缺少 event_id")
        async with self._lock:
            existing = await asyncio.to_thread(self._readback, event_id)
            if existing is not None:
                self._assert_same_frozen(existing, record)
                return self._receipt(existing)
            await asyncio.to_thread(self._prepare_dirs)
            head = await asyncio.to_thread(self._reliable_head)
            body = self._build_body(record, head)
            signed = await asyncio.to_thread(self._sign_body, body)
            offset, length = await asyncio.to_thread(self._append_line, signed)
            await asyncio.to_thread(self._write_head, signed)
            persisted = await asyncio.to_thread(
                self._confirm_appended, signed, offset, length
            )
            return self._receipt(persisted)

    async def fetch(self, event_id: str) -> dict[str, Any] | None:
        """按 event_id 回读权威记录；不存在返回 None，损坏抛 IntegrityError。

        每次都从 `records.log` 重新读并校验完整链；内存索引只缓存已由磁盘
        回读确认过的记录，不能把「刚 append、尚未确认」的对象冒充权威介质。
        与 append 共用同一把锁，避免读到正在追加中的半行。
        """
        async with self._lock:
            return await asyncio.to_thread(self._readback, event_id)

    async def head(self) -> dict[str, Any]:
        head = await asyncio.to_thread(self._reliable_head)
        return {"sequence": head.sequence, "record_hash": head.record_hash}

    async def verify_chain(self) -> int:
        """全量校验链；返回记录条数。断链/签名错/游标回退抛 IntegrityError。"""
        records = await asyncio.to_thread(self._read_all)
        await asyncio.to_thread(self._verify_records, records)
        return len(records)

    async def records(self) -> list[dict[str, Any]]:
        """全量回读已确认记录（只读，不 append）。

        给独立故障域的取证副本用：导出必须按磁盘顺序拿到整条链，才能让副本
        在没有本机、没有业务库时也能重算出同一个链头。
        """
        async with self._lock:
            items = await asyncio.to_thread(self._read_all)
            await asyncio.to_thread(self._verify_records, items)
            return items

    async def recorded_head(self) -> dict[str, Any]:
        """只读 `head.json`（**不回写、不自愈**）：取证校验不能改证据介质。

        正常 append 路径上的 `_reliable_head()` 会用日志尾自愈并覆盖 head.json；
        只读校验故意不走它，head 落后只作为 warning 报告。
        """
        head = await asyncio.to_thread(self._read_head)
        return {"sequence": head.sequence, "record_hash": head.record_hash}

    def _verify_records(self, records: list[dict[str, Any]]) -> None:
        """按磁盘顺序校验 sequence 连续与前序 hash；调用方负责逐条验签。"""
        previous: str | None = None
        expected = 1
        for item in records:
            self._verify_record(item)
            if item.get("sequence") != expected:
                raise JournalIntegrityError(
                    f"游标回退：期望 sequence={expected}，实际 {item.get('sequence')}"
                )
            if (item.get("previous_record_hash") or None) != previous:
                raise JournalIntegrityError(
                    f"断链：{item.get('event_id')} 的前序 hash 与上一条不一致"
                )
            previous = item.get("record_hash")
            expected += 1

    # -- 构造与校验 --------------------------------------------------------- #

    def _build_body(self, record: dict[str, Any], head: _Head) -> dict[str, Any]:
        body = {
            "schema_version": SCHEMA_VERSION,
            "event_type": str(record["event_type"]),
            "event_id": str(record["event_id"]),
            "workspace_id": str(record["workspace_id"]),
            "operation_id": str(record["operation_id"]),
            "workspace_revision": int(record["workspace_revision"]),
            "requested_at": str(record["requested_at"]),
            "requested_by": str(record["requested_by"]),
            "request_hash": str(record["request_hash"]),
            "audit_snapshot": record.get("audit_snapshot") or {},
            "previous_record_hash": head.record_hash,
            "key_version": self.key_version,
            "sequence": head.sequence + 1,
        }
        return body

    def _sign_body(self, body: dict[str, Any]) -> dict[str, Any]:
        digest = jsonx.canonical_digest(body)
        record = dict(body)
        record["record_hash"] = digest
        signature = self._private.sign(jsonx.canonical_bytes(record))
        record["signature"] = base64.b64encode(signature).decode("ascii")
        return record

    def _verified_key(self, version: str) -> Ed25519PublicKey:
        """按记录自带的 key_version 取验签公钥。

        运维 `:398` 要求「验证公钥按受控 key_version 解析，保留历史信任版本及轮换
        证据」：当前版本用内存里的公钥，历史版本从 `keys/<version>.pub` 读取轮换时
        留档的公钥。读不到就拒绝——按当前公钥去验历史签名会给出错误的可信判断。
        """
        if version == self.key_version:
            return self.public_key()
        target = self.root / KEYS_DIR / f"{version}.pub"
        try:
            raw = base64.b64decode(target.read_bytes(), validate=True)
        except (OSError, binascii.Error, ValueError) as exc:
            raise JournalIntegrityError(
                f"key_version={version} 没有可用的留档公钥：{exc}"
            ) from exc
        if len(raw) != 32:
            raise JournalIntegrityError(
                f"key_version={version} 的留档公钥长度不是 32 字节"
            )
        return Ed25519PublicKey.from_public_bytes(raw)

    def _verify_record(self, record: dict[str, Any]) -> None:
        version = str(record.get("key_version") or "")
        if not version:
            raise JournalIntegrityError(f"记录 {record.get('event_id')} 缺少 key_version")
        stripped = {k: v for k, v in record.items() if k not in ("record_hash", "signature")}
        expected = jsonx.canonical_digest(stripped)
        if expected != record.get("record_hash"):
            raise JournalIntegrityError(
                f"记录 {record.get('event_id')} 的 record_hash 与内容不符"
            )
        payload = {k: v for k, v in record.items() if k != "signature"}
        try:
            raw = base64.b64decode(str(record.get("signature") or ""), validate=True)
        except (binascii.Error, ValueError) as exc:
            raise JournalIntegrityError(
                f"记录 {record.get('event_id')} 的签名不是合法 base64"
            ) from exc
        try:
            self._verified_key(version).verify(raw, jsonx.canonical_bytes(payload))
        except InvalidSignature as exc:
            raise JournalIntegrityError(
                f"记录 {record.get('event_id')} 的 Ed25519 签名校验失败"
            ) from exc

    def _assert_same_frozen(self, existing: dict[str, Any], record: dict[str, Any]) -> None:
        for field in FROZEN_FIELDS:
            left = existing.get(field)
            right = record.get(field)
            if field == "schema_version":
                right = SCHEMA_VERSION
            if field == "key_version":
                right = self.key_version
            if left != right:
                raise JournalConflict(
                    f"event_id={record.get('event_id')} 已存在不同内容（字段 {field}）"
                )

    def _receipt(self, record: dict[str, Any]) -> dict[str, Any]:
        return {
            "event_id": record["event_id"],
            "sequence": int(record["sequence"]),
            "record_hash": record["record_hash"],
            "signature": record["signature"],
            "key_version": record["key_version"],
            "journal_ref": self.ref_of(record["event_id"]),
            "record": record,
        }

    def ref_of(self, event_id: str) -> str:
        return f"{self.root.name}/{LOG_NAME}#{event_id}"

    # -- 落盘 --------------------------------------------------------------- #

    def _prepare_dirs(self) -> None:
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            (self.root / KEYS_DIR).mkdir(parents=True, exist_ok=True)
            self._write_public_key()
            # 触发一次真实写权限检查：只读目录必须在这里就失败，而不是写了一半。
            probe = self.root / ".write-probe"
            with open(probe, "ab") as handle:
                handle.flush()
                os.fsync(handle.fileno())
            probe.unlink(missing_ok=True)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志目录不可用：{exc}") from exc

    def _write_public_key(self) -> None:
        target = self.root / KEYS_DIR / f"{self.key_version}.pub"
        if target.exists():
            return
        raw = self.public_key().public_bytes_raw()
        tmp = target.with_suffix(".tmp")
        with open(tmp, "wb") as handle:
            handle.write(base64.b64encode(raw))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)

    def _append_line(self, record: dict[str, Any]) -> tuple[int, int]:
        """追加一行并 fsync，返回 (写入起点偏移, 字节数) 供独立回读定位。"""
        line = jsonx.canonical_bytes(record) + b"\n"
        try:
            # Windows 的 CRT 默认文本模式会把 "\n" 写成 "\r\n"，这里要逐字节
            # 回读比对，必须显式二进制打开（POSIX 上 O_BINARY 不存在，取 0）。
            flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_BINARY", 0)
            fd = os.open(self.log_path, flags, 0o600)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志不可写：{exc}") from exc
        try:
            offset = os.lseek(fd, 0, os.SEEK_END)
            written = os.write(fd, line)
            if written != len(line):
                raise OSError(f"短写：期望 {len(line)} 字节，实际 {written} 字节")
            os.fsync(fd)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志写入失败：{exc}") from exc
        finally:
            os.close(fd)
        return offset, len(line)

    def _write_head(self, record: dict[str, Any]) -> None:
        payload = {
            "sequence": int(record["sequence"]),
            "record_hash": record["record_hash"],
            "updated_at": record.get("requested_at"),
        }
        tmp = self.head_path.with_suffix(".tmp")
        try:
            with open(tmp, "wb") as handle:
                handle.write(jsonx.canonical_bytes(payload))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.head_path)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志 head 写入失败：{exc}") from exc

    def _read_head(self) -> _Head:
        if not self.head_path.exists():
            return _Head(0, None)
        try:
            raw = self.head_path.read_bytes()
        except OSError as exc:
            raise JournalIntegrityError(f"head 不可读：{exc}") from exc
        try:
            data = json.loads(raw)
        except ValueError as exc:
            raise JournalIntegrityError("head 不是合法 JSON") from exc
        return _Head(int(data.get("sequence") or 0), data.get("record_hash"))

    def _reliable_head(self) -> _Head:
        """head 落后于日志尾部时以日志为准自愈，避免重建链时复用过时前序。"""
        head = self._read_head()
        tail = self._tail()
        if tail is None:
            return _Head(0, None)
        tail_sequence = int(tail.get("sequence") or 0)
        if tail_sequence < head.sequence:
            raise JournalIntegrityError(
                f"游标回退：日志尾 {tail_sequence} 小于 head {head.sequence}"
            )
        if tail_sequence > head.sequence:
            self._write_head(tail)
            return _Head(tail_sequence, tail.get("record_hash"))
        return head

    def _tail(self) -> dict[str, Any] | None:
        if not self.log_path.exists():
            return None
        try:
            with open(self.log_path, "rb") as handle:
                handle.seek(0, os.SEEK_END)
                size = handle.tell()
                if size == 0:
                    return None
                chunk = b""
                offset = size
                while offset > 0:
                    step = min(65536, offset)
                    offset -= step
                    handle.seek(offset)
                    chunk = handle.read(step) + chunk
                    stripped = chunk.rstrip(b"\n")
                    if b"\n" in stripped:
                        break
        except OSError as exc:
            raise JournalIntegrityError(f"日志不可读：{exc}") from exc
        last = chunk.rstrip(b"\n").split(b"\n")[-1]
        if not last:
            return None
        try:
            return json.loads(last)
        except ValueError as exc:
            raise JournalIntegrityError("日志尾部不是合法 JSON") from exc

    def _read_all(self) -> list[dict[str, Any]]:
        if not self.log_path.exists():
            return []
        out: list[dict[str, Any]] = []
        try:
            with open(self.log_path, "rb") as handle:
                for number, line in enumerate(handle, start=1):
                    text = line.strip()
                    if not text:
                        continue
                    try:
                        out.append(json.loads(text))
                    except ValueError as exc:
                        raise JournalIntegrityError(
                            f"日志第 {number} 行不是合法 JSON"
                        ) from exc
        except OSError as exc:
            raise JournalIntegrityError(f"日志不可读：{exc}") from exc
        return out

    def _readback(self, event_id: str) -> dict[str, Any] | None:
        """从权威日志回读并校验整条链；缓存只在确认后更新，从不作为数据来源。"""
        records = self._read_all()
        self._verify_records(records)
        matches = [item for item in records if str(item.get("event_id")) == event_id]
        if not matches:
            return None
        if len(matches) > 1:
            raise JournalIntegrityError(
                f"event_id={event_id} 在日志中出现 {len(matches)} 次"
            )
        found = matches[0]
        self._remember(found)
        return found

    def _confirm_appended(
        self, record: dict[str, Any], offset: int, length: int
    ) -> dict[str, Any]:
        """fsync 后用独立读句柄回读刚写入的字节段，并重验记录、整条链与 head。

        任何一步不成立都不得返回成功：短读/head 落后属“未确认持久化”
        （JournalUnavailable，调用方 503 可重试）；字节不符/断链/游标异常
        属完整性失败（JournalIntegrityError，调用方隔离）。
        """
        expected = jsonx.canonical_bytes(record) + b"\n"
        try:
            with open(self.log_path, "rb") as handle:
                handle.seek(offset)
                raw = handle.read(length)
        except OSError as exc:
            raise JournalUnavailable(f"追加后回读独立恢复日志失败：{exc}") from exc
        if len(raw) != length:
            raise JournalUnavailable(
                f"追加后回读独立恢复日志不完整：期望 {length} 字节，实际 {len(raw)} 字节"
            )
        if raw != expected:
            raise JournalIntegrityError(
                f"追加后回读 event_id={record.get('event_id')} 的字节与写入内容不一致"
            )
        try:
            parsed = json.loads(raw)
        except ValueError as exc:
            raise JournalIntegrityError("追加后回读的记录不是合法 JSON") from exc
        sequence = int(parsed.get("sequence") or 0)
        records = self._read_all()
        self._verify_records(records)
        if len(records) < sequence:
            raise JournalIntegrityError(
                f"追加后回读缺少 sequence={sequence}（日志只有 {len(records)} 条）"
            )
        if records[sequence - 1].get("record_hash") != parsed.get("record_hash"):
            raise JournalIntegrityError(
                f"追加后回读 sequence={sequence} 的记录不是刚写入的记录"
            )
        head = self._read_head()
        if head.sequence > len(records):
            raise JournalIntegrityError(
                f"追加后 head 超前日志：head sequence={head.sequence}，日志 {len(records)} 条"
            )
        if head.sequence < sequence:
            raise JournalUnavailable(
                f"追加后 head 尚未持久：head sequence={head.sequence} 落后于记录 {sequence}"
            )
        if head.sequence == sequence and head.record_hash != parsed.get("record_hash"):
            raise JournalIntegrityError("追加后 head 的 record_hash 与回读记录不一致")
        if head.sequence == len(records) and head.record_hash != records[-1].get(
            "record_hash"
        ):
            raise JournalIntegrityError("追加后 head 的 record_hash 与日志尾不一致")
        self._remember(parsed)
        return parsed

    def _remember(self, record: dict[str, Any]) -> None:
        """只缓存已经通过磁盘回读与链校验的记录（加速用，不参与权威判定）。"""
        if self._index is None:
            self._index = {}
        self._index[str(record["event_id"])] = record


_service: JournalService | None = None
_service_signature: tuple[str, str, str, str] | None = None


def configured() -> bool:
    return bool((config.JOURNAL_DIR or "").strip())


def service() -> JournalService:
    """按当前配置取（或重建）单例。配置未变时复用，便于测试内切换目录。

    私钥来源解析见 `credential_files.journal_key_source()`：凭据文件优先，其次内联环境变量。
    载体不可用（缺失、宽权限、符号链接、指错文件）在启动期由
    `config.validate_journal_key_file()` 拒启（`common.bad_config`）；这里是运行期的第二道，
    统一转成 `JournalUnavailable`（503 `common.not_ready`，fail closed，不降级成不签名）。
    """
    global _service, _service_signature
    root = (config.JOURNAL_DIR or "").strip()
    if not root:
        raise JournalUnavailable("未配置 DFC_JOURNAL_DIR，独立恢复日志不可用")
    try:
        # 用 `config` 的取值（import 期快照）而不是直接读 `os.environ`：配置层是唯一真相，
        # 否则运维改 `DFC_JOURNAL_KEY_FILE` 与进程环境脱节时会出现两套密钥口径。
        key_source = credential_files.journal_key_source(
            {
                credential_files.KEY_FILE_ENV: config.JOURNAL_KEY_FILE or "",
                credential_files.INLINE_KEY_ENV: config.JOURNAL_KEY or "",
            }
        )
    except credential_files.CredentialFileError as exc:
        # 消息只含路径与原因；密钥内容不在这里出现。
        raise JournalUnavailable(f"独立恢复日志私钥不可用：{exc}") from exc
    if key_source is None:
        raise JournalUnavailable(
            "未配置 DFC_JOURNAL_KEY_FILE（推荐：独立凭据文件）或 DFC_JOURNAL_KEY，"
            "无法为删除记录签名"
        )
    version = (config.JOURNAL_KEY_VERSION or "k1").strip() or "k1"
    signature = (root, key_source.source, key_source.key_text, version)
    if _service is not None and _service_signature == signature:
        return _service
    _service = JournalService(
        Path(root),
        _decode_key(key_source.key_text),
        version,
        key_source=key_source.source,
    )
    _service_signature = signature
    return _service


def service_at(root: str | Path, key_text: str, key_version: str) -> JournalService:
    """按**显式**目录与密钥构造实例（离线取证/导出用，不读当前进程配置）。

    导出与 `verify --journal-dir` 必须能对着「另一份拷贝 + 运维手里的密钥」跑，
    所以不能走 `service()` 的进程单例：那份配置指向的是本机在跑的那个目录。
    显式传入的密钥来源标为 `"explicit"`——它不经过 `DFC_JOURNAL_KEY_FILE` 的权限校验，
    因为离线取证时密钥常常来自粘贴/临时环境，而不是本机凭据文件。
    """
    text = str(root or "").strip()
    if not text:
        raise JournalUnavailable("未指定独立恢复日志目录")
    return JournalService(
        Path(text),
        _decode_key(key_text),
        (key_version or "k1").strip() or "k1",
        key_source="explicit",
    )


def reset() -> None:
    """丢弃缓存实例（测试切换 DFC_JOURNAL_DIR 后调用）。"""
    global _service, _service_signature
    _service = None
    _service_signature = None


async def append(record: dict[str, Any]) -> dict[str, Any]:
    return await service().append(record)


async def fetch(event_id: str) -> dict[str, Any] | None:
    return await service().fetch(event_id)


async def head() -> dict[str, Any]:
    return await service().head()