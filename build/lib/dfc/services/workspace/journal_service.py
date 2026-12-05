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
    """接受 base64 或十六进制编码的 32 字节种子。"""
    text = (raw or "").strip()
    if not text:
        raise JournalUnavailable("未配置 DFC_JOURNAL_KEY，无法为删除记录签名")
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
            "DFC_JOURNAL_KEY 必须是 32 字节的 base64 或十六进制 Ed25519 种子"
        )
    return Ed25519PrivateKey.from_private_bytes(seed)


class JournalService:
    """一个日志目录对应的追加服务。构造无 IO，首次使用才落盘。"""

    def __init__(self, root: Path, private_key: Ed25519PrivateKey, key_version: str) -> None:
        self.root = root
        self._private = private_key
        self.key_version = key_version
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
        """追加一条记录并返回收据；同 id 同内容幂等，异内容 conflict。"""
        event_id = str(record.get("event_id") or "")
        if not event_id:
            raise JournalConflict("记录缺少 event_id")
        async with self._lock:
            existing = await asyncio.to_thread(self._lookup, event_id)
            if existing is not None:
                self._assert_same_frozen(existing, record)
                return self._receipt(existing)
            await asyncio.to_thread(self._prepare_dirs)
            head = await asyncio.to_thread(self._reliable_head)
            body = self._build_body(record, head)
            signed = await asyncio.to_thread(self._sign_body, body)
            await asyncio.to_thread(self._append_line, signed)
            await asyncio.to_thread(self._write_head, signed)
            self._remember(signed)
            return self._receipt(signed)

    async def fetch(self, event_id: str) -> dict[str, Any] | None:
        """按 event_id 回读权威记录；不存在返回 None，损坏抛 IntegrityError。"""
        found = await asyncio.to_thread(self._lookup, event_id)
        if found is None:
            return None
        await asyncio.to_thread(self._verify_record, found)
        return found

    async def head(self) -> dict[str, Any]:
        head = await asyncio.to_thread(self._reliable_head)
        return {"sequence": head.sequence, "record_hash": head.record_hash}

    async def verify_chain(self) -> int:
        """全量校验链；返回记录条数。断链/签名错/游标回退抛 IntegrityError。"""
        records = await asyncio.to_thread(self._read_all)
        previous: str | None = None
        expected = 1
        for item in records:
            await asyncio.to_thread(self._verify_record, item)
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
        return len(records)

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

    def _append_line(self, record: dict[str, Any]) -> None:
        line = jsonx.canonical_bytes(record) + b"\n"
        try:
            fd = os.open(self.log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志不可写：{exc}") from exc
        try:
            os.write(fd, line)
            os.fsync(fd)
        except OSError as exc:
            raise JournalUnavailable(f"独立恢复日志写入失败：{exc}") from exc
        finally:
            os.close(fd)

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

    def _lookup(self, event_id: str) -> dict[str, Any] | None:
        if self._index is None:
            self._index = {}
            for item in self._read_all():
                self._index[str(item.get("event_id"))] = item
        return self._index.get(event_id)

    def _remember(self, record: dict[str, Any]) -> None:
        if self._index is None:
            self._index = {}
        self._index[str(record["event_id"])] = record


_service: JournalService | None = None
_service_signature: tuple[str, str, str] | None = None


def configured() -> bool:
    return bool((config.JOURNAL_DIR or "").strip())


def service() -> JournalService:
    """按当前配置取（或重建）单例。配置未变时复用，便于测试内切换目录。"""
    global _service, _service_signature
    root = (config.JOURNAL_DIR or "").strip()
    if not root:
        raise JournalUnavailable("未配置 DFC_JOURNAL_DIR，独立恢复日志不可用")
    signature = (root, config.JOURNAL_KEY or "", config.JOURNAL_KEY_VERSION or "k1")
    if _service is not None and _service_signature == signature:
        return _service
    _service = JournalService(
        Path(root),
        _decode_key(config.JOURNAL_KEY),
        (config.JOURNAL_KEY_VERSION or "k1").strip() or "k1",
    )
    _service_signature = signature
    return _service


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