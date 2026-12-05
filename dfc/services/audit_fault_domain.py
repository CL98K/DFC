"""审计/删除日志的独立故障域取证副本与只读校验（部署与运维 §6.2、D-05、D-228）。

**先读这段，别把本模块当成设计里的「独立追加服务」。**

`docs/design/部署与运维.md:394-402` 要求的是一个**独立故障域**的受控 append-only
journal 服务：独立主机、独立凭据、独立信任配置，dispatcher 用短租约把 outbox
提交过去。`docs/impl/文档与实现差异.md:47/:102` 明确还欠这一步。本模块只做两件
能在这台机器上真正做起来、并且**不会把缺口说成已闭合**的事：

1. **WORM 风格取证副本**（`:export`）：把已确认的链记录与**链头**追加写到一个
   *独立目录*——只用 `O_APPEND`（记录）与「只创建不覆盖」（`source.json`、
   `keys/<版本>.pub`）；`heads.log` 每次导出只追加一行，绝不 `os.replace` 覆盖。
   主库或日志目录不可用时，运维只凭这个目录就能判断链是否完好、链头停在哪。
   它仍然**不是**独立故障域（同机同盘、无独立凭据、无双写守卫），设计缺口见
   `docs/impl/subagents/audit-worm.md`。

2. **只读校验**（`:verify`）：从磁盘重算整条 hash 链（逐条 `record_hash` 重算 +
   Ed25519 验签 + 前序 hash/游标连续性），再把链头与 PG 的 CAS 行
   （`dfc_workspace_deletion_outbox.journal_sequence/journal_hash/journal_ref`、
   墓碑的 `recovery_journal_*`）比对。**只读**：不 append、不自愈 `head.json`、
   不写 quarantine。

分工边界（很重要，避免两套真相）：

- 追加/隔离的判定在 `dfc/services/workspace/journal_service.py`；
- PG 侧的 CAS 与状态机在 `dfc/services/workspace/deletion_outbox.py`；
- 本模块只「读 + 校验 + 往独立目录追加副本」，从不修改上面两者写下的权威介质。
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from dfc.common import jsonx, timeutil

#: 导出副本自身的格式版本（与日志记录的 `schema_version` 独立演进）。
SCHEMA_VERSION = 1

#: 导出目录布局：记录与链头都是只追加文件；`source.json`/`keys/*.pub` 只创建一次。
RECORDS_NAME = "records.log"
HEADS_NAME = "heads.log"
KEYS_DIR = "keys"
SOURCE_NAME = "source.json"
LOCK_NAME = ".export.lock"

#: 导出进程锁的过期时间：超过它就是上一次导出被中断留下的锁，可按陈旧锁处理。
LOCK_STALE_SECONDS = 900.0

#: PG 侧参与比对的列（与 `deletion_outbox._confirmed_readback` 核的是同一组）。
OUTBOX_CAS_SQL = (
    "SELECT event_id, journal_ref, journal_hash, journal_sequence"
    " FROM dfc_workspace_deletion_outbox"
    " WHERE journal_ref IS NOT NULL OR journal_hash IS NOT NULL"
    "   OR journal_sequence IS NOT NULL"
    " ORDER BY journal_sequence NULLS LAST, event_id"
)
TOMBSTONE_CAS_SQL = (
    "SELECT workspace_id, recovery_journal_ref, recovery_journal_hash"
    " FROM dfc_workspace_tombstone"
    " WHERE recovery_journal_ref IS NOT NULL OR recovery_journal_hash IS NOT NULL"
    " ORDER BY workspace_id"
)


class EvidenceError(RuntimeError):
    """取证副本/校验的基类错误。"""


class EvidenceMissing(EvidenceError):
    """缺文件：证据不完整，不能给「链完好」的结论。"""


class EvidenceIntegrityError(EvidenceError):
    """断链/验签失败/被篡改/与 PG 不一致/试图覆盖 WORM 文件。"""


class ExportUnavailable(EvidenceError):
    """导出目录不可用、被占用，或缺少必要的配置。"""


# --------------------------------------------------------------------------- #
# 结论对象
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class ChainEvidence:
    """一次链校验的结论；`problems` 非空即不能作为审计依据。"""

    root: str
    source: str
    record_count: int
    head_sequence: int
    head_record_hash: str | None
    head_entries: int
    last_exported_at: str | None = None
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    records_data: tuple[dict[str, Any], ...] = ()

    @property
    def ok(self) -> bool:
        return not self.problems

    def as_dict(self) -> dict[str, Any]:
        """不含 `records_data`：结构化成 stdout 事件时只放结论与证据定位。"""
        return {
            "root": self.root,
            "source": self.source,
            "record_count": self.record_count,
            "head_sequence": self.head_sequence,
            "head_record_hash": self.head_record_hash,
            "head_entries": self.head_entries,
            "last_exported_at": self.last_exported_at,
            "problems": list(self.problems),
            "warnings": list(self.warnings),
            "ok": self.ok,
        }


# --------------------------------------------------------------------------- #
# 读文件（缺文件必须显式报错，不能静默当成空链）
# --------------------------------------------------------------------------- #
def _read_lines(path: Path, what: str) -> tuple[list[dict[str, Any]], list[str]]:
    """读一个 JSONL 文件；返回 (记录, 解析问题)。

    文件不存在 → `EvidenceMissing`：空链与「文件没了」必须区分，否则删掉整个
    证据目录会被读成「链上 0 条，一切正常」。
    """
    if not path.exists():
        raise EvidenceMissing(f"{what}缺失：{path}")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise EvidenceMissing(f"{what}不可读：{path}（{exc}）") from exc
    records: list[dict[str, Any]] = []
    problems: list[str] = []
    for number, line in enumerate(raw.split(b"\n"), start=1):
        text = line.strip()
        if not text:
            continue
        try:
            value = json.loads(text)
        except ValueError as exc:
            problems.append(f"{what}第 {number} 行不是合法 JSON：{exc}")
            continue
        if not isinstance(value, dict):
            problems.append(f"{what}第 {number} 行不是 JSON 对象")
            continue
        records.append(value)
    return records, problems


# --------------------------------------------------------------------------- #
# 验签：按记录自带的 key_version 解析受控公钥（历史的也要能验）
# --------------------------------------------------------------------------- #
class _KeyResolver:
    """先看进程内公钥（当前版本），再退回目录里留档的 `keys/<版本>.pub`。"""

    def __init__(
        self,
        keys_dir: Path,
        current_version: str | None,
        current_public: bytes | None,
    ) -> None:
        self._dir = keys_dir
        self._version = current_version
        self._current: Ed25519PublicKey | None = None
        if current_public:
            self._current = Ed25519PublicKey.from_public_bytes(current_public)

    def key(self, version: str) -> Ed25519PublicKey:
        if version == self._version and self._current is not None:
            return self._current
        target = self._dir / f"{version}.pub"
        try:
            raw = base64.b64decode(target.read_bytes(), validate=True)
        except (OSError, binascii.Error, ValueError) as exc:
            raise EvidenceIntegrityError(
                f"key_version={version} 没有可用的留档公钥（{target}）：{exc}"
            ) from exc
        if len(raw) != 32:
            raise EvidenceIntegrityError(
                f"key_version={version} 的留档公钥长度不是 32 字节：{target}"
            )
        return Ed25519PublicKey.from_public_bytes(raw)


def _verify_one(
    record: Mapping[str, Any], resolver: _KeyResolver, problems: list[str]
) -> None:
    """重算一条记录的 record_hash 并验签；失败只记问题，继续看后面的记录。"""
    event_id = str(record.get("event_id") or "?")
    version = str(record.get("key_version") or "")
    if not version:
        problems.append(f"记录 {event_id} 缺少 key_version")
        return
    stripped = {k: v for k, v in record.items() if k not in ("record_hash", "signature")}
    try:
        digest = jsonx.canonical_digest(stripped)
    except Exception as exc:  # noqa: BLE001 - JCS 失败就是「这条不可信」，不是崩溃
        problems.append(f"记录 {event_id} 无法做 JCS 规范化：{exc}")
        return
    if digest != record.get("record_hash"):
        problems.append(
            f"记录 {event_id} 的 record_hash 与内容不符（被篡改或落盘损坏）"
        )
        return
    try:
        key = resolver.key(version)
    except EvidenceError as exc:
        problems.append(str(exc))
        return
    try:
        signature = base64.b64decode(str(record.get("signature") or ""), validate=True)
    except (binascii.Error, ValueError):
        problems.append(f"记录 {event_id} 的签名不是合法 base64")
        return
    payload = {k: v for k, v in record.items() if k != "signature"}
    try:
        key.verify(signature, jsonx.canonical_bytes(payload))
    except InvalidSignature:
        problems.append(f"记录 {event_id} 的 Ed25519 签名校验失败")


def _verify_chain(
    records: Sequence[Mapping[str, Any]], resolver: _KeyResolver, problems: list[str]
) -> None:
    """按磁盘顺序重算整条链：逐条验签 + 游标连续 + 前序 hash 相连。"""
    previous: str | None = None
    expected = 1
    for record in records:
        event_id = str(record.get("event_id") or "?")
        _verify_one(record, resolver, problems)
        if record.get("sequence") != expected:
            problems.append(
                f"游标不连续：第 {expected} 条记录的 sequence={record.get('sequence')!r}"
            )
        if (record.get("previous_record_hash") or None) != previous:
            problems.append(f"断链：{event_id}（sequence={record.get('sequence')}）的前序 hash 与上一条不一致")
        previous = record.get("record_hash")  # type: ignore[assignment]
        expected += 1


def _check_heads(
    heads: Sequence[Mapping[str, Any]], records: Sequence[Mapping[str, Any]], problems: list[str]
) -> None:
    """校验只追加的链头账：单调不减、能逐项归因到记录、末行就是当前链尾。"""
    previous_sequence = -1
    for number, entry in enumerate(heads, start=1):
        sequence = entry.get("sequence")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 0:
            problems.append(f"链头账第 {number} 行的 sequence 不是非负整数：{sequence!r}")
            continue
        if sequence < previous_sequence:
            problems.append(
                f"链头回退：链头账第 {number} 行 sequence={sequence} 小于上一行 {previous_sequence}"
            )
        previous_sequence = max(previous_sequence, sequence)
        if sequence == 0:
            if entry.get("record_hash") not in (None, ""):
                problems.append("链头账第 {0} 行 sequence=0 却带着 record_hash".format(number))
            continue
        if sequence > len(records):
            problems.append(
                f"链头超前记录：第 {number} 行 sequence={sequence}，但导出只有 {len(records)} 条记录"
            )
            continue
        expected_hash = records[sequence - 1].get("record_hash")
        if str(entry.get("record_hash") or "") != str(expected_hash or ""):
            problems.append(
                f"链头不一致：第 {number} 行 sequence={sequence} 的 record_hash 与记录不符"
            )
    last = heads[-1]
    if records:
        tail = records[-1]
        if int(last.get("sequence") or 0) != len(records) or str(
            last.get("record_hash") or ""
        ) != str(tail.get("record_hash") or ""):
            problems.append(
                "链头账末行不是当前链尾：导出链头停在 sequence="
                f"{last.get('sequence')}，记录尾是 {len(records)}"
            )


# --------------------------------------------------------------------------- #
# 只读校验：导出副本 / 日志目录
# --------------------------------------------------------------------------- #
def verify_export(
    root: Path,
    *,
    current_key_version: str | None = None,
    current_public_key: bytes | None = None,
) -> ChainEvidence:
    """只凭导出目录给结论：重算链 + 校验只追加的链头账。

    不写任何文件（不 append、不改 head、不进 quarantine），所以它可以在
    主库与日志目录都不可用时对着一份拷贝跑。
    """
    root = Path(root)
    records, problems = _read_lines(root / RECORDS_NAME, "导出记录文件 records.log")
    heads, head_problems = _read_lines(root / HEADS_NAME, "导出链头文件 heads.log")
    problems.extend(head_problems)
    resolver = _KeyResolver(root / KEYS_DIR, current_key_version, current_public_key)
    _verify_chain(records, resolver, problems)
    if not heads:
        problems.append("导出链头文件 heads.log 为空：无法确认链头没有被回退或覆盖")
    else:
        _check_heads(heads, records, problems)
    tail = records[-1] if records else None
    return ChainEvidence(
        root=str(root),
        source="export",
        record_count=len(records),
        head_sequence=int(tail.get("sequence") or 0) if tail else 0,
        head_record_hash=str(tail.get("record_hash")) if tail else None,
        head_entries=len(heads),
        last_exported_at=None if not heads else str(heads[-1].get("exported_at") or "") or None,
        problems=tuple(problems),
        records_data=tuple(dict(item) for item in records),
    )


async def verify_journal(root: Path, key_text: str, key_version: str) -> ChainEvidence:
    """只读校验日志目录（与 `verify_export` 同样口径）。

    `head.json` 会被正常追加流程 `os.replace` 覆盖，因此它**不算**独立链头证据：
    这里只读它、不回写自愈，落后时给 warning，不作为「链完好」的判据。
    """
    from dfc.services.workspace import journal_service

    root = Path(root)
    service = journal_service.service_at(root, key_text, key_version)
    records = await service.records()
    problems: list[str] = []
    warnings: list[str] = []
    resolver = _KeyResolver(
        root / journal_service.KEYS_DIR,
        service.key_version,
        service.public_key().public_bytes_raw(),
    )
    _verify_chain(records, resolver, problems)
    recorded = await service.recorded_head()
    tail_sequence = int(records[-1].get("sequence") or 0) if records else 0
    tail_hash = str(records[-1].get("record_hash")) if records else None
    if recorded["sequence"] != tail_sequence:
        warnings.append(
            "head.json 与记录尾不一致（可被覆盖的非独立链头，仅元数据）："
            f"head={recorded['sequence']}，记录尾={tail_sequence}"
        )
    return ChainEvidence(
        root=str(root),
        source="journal",
        record_count=len(records),
        head_sequence=tail_sequence,
        head_record_hash=tail_hash,
        head_entries=1,
        last_exported_at=None,
        problems=tuple(problems),
        warnings=tuple(warnings),
        records_data=tuple(dict(item) for item in records),
    )


# --------------------------------------------------------------------------- #
# WORM 追加：只创建不覆盖 / 只 append
# --------------------------------------------------------------------------- #
def _write_once(path: Path, payload: bytes, *, what: str) -> str:
    """只创建不覆盖；已存在且字节相同算幂等，不同就拒绝（WORM 目录）。"""
    try:
        fd = os.open(
            path,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0),
            0o600,
        )
    except FileExistsError:
        try:
            existing = path.read_bytes()
        except OSError as exc:
            raise ExportUnavailable(f"{what}已存在但不可读：{path}（{exc}）") from exc
        if existing != payload:
            raise EvidenceIntegrityError(
                f"{what}已存在且内容不同：WORM 目录不允许覆盖 {path}"
            )
        return "kept"
    except OSError as exc:
        raise ExportUnavailable(f"{what}无法创建：{path}（{exc}）") from exc
    try:
        written = os.write(fd, payload)
        if written != len(payload):
            raise OSError(f"短写：期望 {len(payload)} 字节，实际 {written} 字节")
        os.fsync(fd)
    except OSError as exc:
        raise ExportUnavailable(f"{what}写入失败：{path}（{exc}）") from exc
    finally:
        os.close(fd)
    return "created"


def _append_line(root: Path, name: str, record: Mapping[str, Any]) -> tuple[int, int]:
    """单行 `O_APPEND` + fsync + 逐字节回读，返回 (起点偏移, 字节数)。"""
    target = root / name
    line = jsonx.canonical_bytes(record) + b"\n"
    try:
        fd = os.open(
            target,
            os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_BINARY", 0),
            0o600,
        )
    except OSError as exc:
        raise ExportUnavailable(f"{name} 不可写：{target}（{exc}）") from exc
    try:
        offset = os.lseek(fd, 0, os.SEEK_END)
        written = os.write(fd, line)
        if written != len(line):
            raise OSError(f"短写：期望 {len(line)} 字节，实际 {written} 字节")
        os.fsync(fd)
    except OSError as exc:
        raise ExportUnavailable(f"{name} 写入失败：{target}（{exc}）") from exc
    finally:
        os.close(fd)
    try:
        with open(target, "rb") as handle:
            handle.seek(offset)
            raw = handle.read(len(line))
    except OSError as exc:
        raise ExportUnavailable(f"{name} 追加后回读失败：{target}（{exc}）") from exc
    if raw != line:
        raise EvidenceIntegrityError(f"{name} 追加后回读与写入内容不一致：{target}")
    return offset, len(line)


@contextlib.contextmanager
def _export_lock(root: Path) -> Iterator[None]:
    """导出目录的单写者锁（`O_EXCL` 创建、陈旧 900s 视为中断遗留）。"""
    path = root / LOCK_NAME
    fd: int | None = None
    for _ in range(2):
        try:
            fd = os.open(
                path,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0),
                0o600,
            )
            break
        except FileExistsError:
            try:
                age = time.time() - path.stat().st_mtime
            except OSError:
                age = 0.0
            if age < LOCK_STALE_SECONDS:
                raise ExportUnavailable(
                    f"导出目录被另一个进程占用：{path}（{age:.0f}s，"
                    f"超过 {LOCK_STALE_SECONDS:.0f}s 视为陈旧锁）"
                ) from None
            path.unlink(missing_ok=True)
        except OSError as exc:
            raise ExportUnavailable(f"导出目录不可用：{root}（{exc}）") from exc
    if fd is None:
        raise ExportUnavailable(f"导出目录不可用（加锁失败）：{path}")
    try:
        os.write(fd, f"pid={os.getpid()}\n".encode("ascii"))
        os.fsync(fd)
        os.close(fd)
        fd = None
        yield
    finally:
        if fd is not None:
            os.close(fd)
        path.unlink(missing_ok=True)


def _same_dir(left: Path, right: Path) -> bool:
    try:
        return left.resolve() == right.resolve()
    except OSError:  # pragma: no cover - 路径异常时按字符串比较兜底
        return str(left) == str(right)


def mirror(
    root: Path,
    records: Sequence[Mapping[str, Any]],
    *,
    source_root: Path,
    current_key_version: str,
    current_public_key: bytes,
    journal_keys_dir: Path | None = None,
) -> dict[str, Any]:
    """把日志源里**尚未导出**的记录与当前链头追加到独立目录（WORM 风格）。

    绝不覆盖既有字节：记录只 `O_APPEND`，`source.json`/`keys/*.pub` 只创建一次，
    `heads.log` 每次导出只追加一行。任何不一致（源回退、历史链被重写、导出损坏）
    都拒绝继续写——取证副本一旦能被「修好」，它就不再是证据。
    """
    root = Path(root)
    source_root = Path(source_root)
    if _same_dir(root, source_root):
        raise ExportUnavailable(f"导出目录不能与日志目录相同：{root}")

    source_label = str(source_root)
    try:
        root.mkdir(parents=True, exist_ok=True)
        (root / KEYS_DIR).mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise ExportUnavailable(f"导出目录不可用：{root}（{exc}）") from exc

    with _export_lock(root):
        _bind_source(root, source_label, current_key_version)
        _copy_keys(
            root / KEYS_DIR,
            records,
            current_key_version=current_key_version,
            current_public_key=current_public_key,
            journal_keys_dir=journal_keys_dir,
        )

        existing_path = root / RECORDS_NAME
        existing: list[dict[str, Any]] = []
        if existing_path.exists():
            existing, problems = _read_lines(existing_path, "导出记录文件 records.log")
            if problems:
                raise EvidenceIntegrityError(
                    "导出记录已损坏，拒绝在其后追加：" + "；".join(problems[:3])
                )
            resolver = _KeyResolver(
                root / KEYS_DIR, current_key_version, current_public_key
            )
            chain_problems: list[str] = []
            _verify_chain(existing, resolver, chain_problems)
            if chain_problems:
                raise EvidenceIntegrityError(
                    "导出记录链已损坏，拒绝在其后追加：" + "；".join(chain_problems[:3])
                )
        if len(existing) > len(records):
            raise EvidenceIntegrityError(
                f"日志源回退：导出已有 {len(existing)} 条记录，源只有 {len(records)} 条"
            )
        for index, (old, new) in enumerate(zip(existing, records), start=1):
            if str(old.get("record_hash") or "") != str(new.get("record_hash") or ""):
                raise EvidenceIntegrityError(
                    f"导出第 {index} 条与日志源不一致（历史链被重写或换链）"
                )

        appended = 0
        for record in records[len(existing) :]:
            _append_line(root, RECORDS_NAME, record)
            appended += 1
        total = len(records)
        tail = records[-1] if records else None
        head_entry = {
            "sequence": int(tail.get("sequence") or 0) if tail else 0,
            "record_hash": str(tail.get("record_hash")) if tail else None,
            "records": total,
            "exported_at": timeutil.fmt(),
            "source_dir": source_label,
        }
        _append_line(root, HEADS_NAME, head_entry)
        return {
            "export_dir": str(root),
            "appended": appended,
            "records": total,
            "head_sequence": head_entry["sequence"],
            "head_record_hash": head_entry["record_hash"],
            "exported_at": head_entry["exported_at"],
        }


def _bind_source(root: Path, source_label: str, key_version: str) -> None:
    """`source.json` 只创建一次：一个导出目录只绑定一个日志源，防止混链。"""
    target = root / SOURCE_NAME
    payload = jsonx.canonical_bytes(
        {
            "schema_version": SCHEMA_VERSION,
            "source_dir": source_label,
            "key_version": key_version,
            "created_at": timeutil.fmt(),
        }
    ) + b"\n"
    if target.exists():
        try:
            data = json.loads(target.read_bytes())
        except (OSError, ValueError) as exc:
            raise EvidenceIntegrityError(f"导出目录的 source.json 不可读：{target}（{exc}）") from exc
        if not isinstance(data, dict) or str(data.get("source_dir") or "") != source_label:
            raise ExportUnavailable(
                "导出目录已绑定另一个日志源："
                f"source.json={data.get('source_dir') if isinstance(data, dict) else data!r}，"
                f"本次={source_label}"
            )
        if int(data.get("schema_version") or 0) != SCHEMA_VERSION:
            raise EvidenceIntegrityError(
                f"导出目录的 source.json 版本不受支持：{data.get('schema_version')!r}"
            )
        return
    _write_once(target, payload, what="导出目录的 source.json")


def _copy_keys(
    keys_dir: Path,
    records: Sequence[Mapping[str, Any]],
    *,
    current_key_version: str,
    current_public_key: bytes,
    journal_keys_dir: Path | None,
) -> None:
    """把每条记录用到的公钥留档到导出目录（只创建，不覆盖）。

    取证时日志源可能整台机器都没了：导出目录必须自带历史信任版本，否则
    `key_version` 解析不到就只能给「无法验签」，算不上证据。
    """
    for record in records:
        version = str(record.get("key_version") or "")
        if not version:
            raise EvidenceIntegrityError(
                f"记录 {record.get('event_id')} 缺少 key_version，无法留档验签公钥"
            )
        target = keys_dir / f"{version}.pub"
        if version == current_key_version:
            raw = current_public_key
        else:
            source = (journal_keys_dir or Path()) / f"{version}.pub"
            try:
                raw = base64.b64decode(source.read_bytes(), validate=True)
            except (OSError, binascii.Error, ValueError) as exc:
                raise EvidenceIntegrityError(
                    f"历史 key_version={version} 的留档公钥缺失：{source}（{exc}）"
                ) from exc
        if len(raw) != 32:
            raise EvidenceIntegrityError(
                f"key_version={version} 的公钥长度不是 32 字节"
            )
        _write_once(
            target,
            base64.b64encode(raw),
            what=f"key_version={version} 的留档公钥",
        )


# --------------------------------------------------------------------------- #
# 与 PG CAS 行比对
# --------------------------------------------------------------------------- #
def _event_id_of_ref(ref: str) -> str:
    """`<dir>/records.log#<event_id>` → `<event_id>`（墓碑只存 ref，不存 event_id）。"""
    text = str(ref or "")
    return text.rsplit("#", 1)[-1] if "#" in text else text


async def fetch_cas_rows(db: Any) -> list[dict[str, Any]]:
    """读 PG 侧「已写过的 journal 凭据」：outbox 的 journal_* 三列 + 墓碑的回填列。"""
    rows = await db.fetch_all(OUTBOX_CAS_SQL)
    tombstones = await db.fetch_all(TOMBSTONE_CAS_SQL)
    out: list[dict[str, Any]] = []
    for row in rows or []:
        out.append(
            {
                "event_id": str(row.get("event_id") or ""),
                "journal_ref": row.get("journal_ref"),
                "journal_hash": row.get("journal_hash"),
                "journal_sequence": row.get("journal_sequence"),
                "source": "outbox",
            }
        )
    for row in tombstones or []:
        ref = row.get("recovery_journal_ref")
        out.append(
            {
                "event_id": _event_id_of_ref(str(ref or "")),
                "journal_ref": ref,
                "journal_hash": row.get("recovery_journal_hash"),
                "journal_sequence": None,
                "source": f"tombstone:{row.get('workspace_id')}",
            }
        )
    return out


def compare_cas(
    evidence: ChainEvidence,
    rows: Sequence[Mapping[str, Any]],
    *,
    deep: bool = False,
) -> list[str]:
    """把链结论与 PG CAS 行比出问题清单；空清单 = 无矛盾（不代表「已确认」更多）。

    `deep=False`（`verify --head`）：只核「PG 已确认到的最大游标是否被导出覆盖」
    与链头 hash；`deep=True`（`verify --records`）：逐事件核 ref/hash/sequence。
    """
    problems: list[str] = []
    sequenced = [dict(row) for row in rows if row.get("journal_sequence") is not None]
    head_sequence = evidence.head_sequence

    if sequenced:
        max_sequence = max(int(row["journal_sequence"]) for row in sequenced)
        if max_sequence > head_sequence:
            problems.append(
                f"覆盖缺口：PG 已确认到 journal_sequence={max_sequence}，"
                f"证据链头只有 {head_sequence}（导出副本落后或被截断）"
            )
        else:
            boundary = [row for row in sequenced if int(row["journal_sequence"]) == head_sequence]
            for row in boundary:
                if not row.get("journal_hash"):
                    continue
                if str(row["journal_hash"]) != str(evidence.head_record_hash or ""):
                    problems.append(
                        f"链头不一致：PG 行 event_id={row.get('event_id')}（sequence={head_sequence}）"
                        f" 的 journal_hash 与链头 record_hash 不符"
                    )

    if not deep:
        return problems

    records = {str(item.get("event_id") or ""): item for item in evidence.records_data}
    seq_index = {
        int(item.get("sequence") or 0): item for item in evidence.records_data
    }
    for row in rows:
        event_id = str(row.get("event_id") or "")
        ref = str(row.get("journal_ref") or "")
        if ref and event_id and not ref.endswith("#" + event_id):
            problems.append(
                f"PG 行 {row.get('source')} 的 journal_ref={ref} 与 event_id={event_id} 不匹配"
            )
        if not event_id:
            continue
        record = records.get(event_id)
        if record is None:
            problems.append(
                f"PG 已记录 {row.get('source')} event_id={event_id} 的日志凭据，证据链里没有该记录"
            )
            continue
        expected_hash = row.get("journal_hash")
        if expected_hash and str(expected_hash) != str(record.get("record_hash") or ""):
            problems.append(
                f"事件 {event_id} 的 journal_hash 与证据链记录不符（PG={expected_hash}）"
            )
        sequence = row.get("journal_sequence")
        if sequence is not None:
            if int(sequence) != int(record.get("sequence") or 0):
                problems.append(
                    f"事件 {event_id} 的 journal_sequence={sequence} 与证据链 "
                    f"sequence={record.get('sequence')} 不符"
                )
            elif seq_index.get(int(sequence), {}).get("event_id") != event_id:
                problems.append(
                    f"事件 {event_id} 在证据链 sequence={sequence} 的位置上是另一个事件"
                )
    return problems


__all__ = [
    "ChainEvidence",
    "EvidenceError",
    "EvidenceIntegrityError",
    "EvidenceMissing",
    "ExportUnavailable",
    "HEADS_NAME",
    "KEYS_DIR",
    "RECORDS_NAME",
    "SCHEMA_VERSION",
    "SOURCE_NAME",
    "compare_cas",
    "fetch_cas_rows",
    "mirror",
    "verify_export",
    "verify_journal",
]
