"""独立于生产 PG 的备份 catalog（`docs/design/部署与运维.md` §6.1）。

**它是什么。** 设计把「完整备份」定义成一条不可拆分的 immutable chain：
PG base + 连续 WAL + manifest + 对象/payload/包/资源/配置 + 独立密钥版本。
本模块只负责 §6.1 里可落地的那一段——**在文件系统上**建立这条链的代
（generation）、写下不可变 manifest、从声明副本逐项回读校验，只有全部通过才允许
把 HEAD（最近可用恢复点）推进到该代。

**为什么真值在文件里。** 设计原文：「catalog 及其信任/密钥独立于生产 PG，不能由
PG 丢失一并消失」。所以 manifest、HEAD、每代校验状态、引用计数、签名公钥全部落在
`catalog root` 下；PG 里的 `dfc_backup_catalog_generation` 只是**镜像台账**，用于
查询与审计，删掉它不影响 catalog 能否恢复。

目录布局（root 由 `DFC_BACKUP_CATALOG_DIR` 或 `--catalog-dir` 指定）::

    <root>/catalog-format.json          格式版本（只写一次）
    <root>/HEAD                         当前可用恢复点指针（原子替换）
    <root>/generations/<bkg_...>.json    不可变 manifest（0444，写一次即拒重写）
    <root>/states/<bkg_...>.json         该代的校验/发布状态（可更新）
    <root>/refs/<bkg_...>/<kind>__<id>.json  谁还引用着这一代
    <root>/keys/<key_version>.key        Ed25519 私钥（0600，绝不进 PG 备份）
    <root>/keys/<key_version>.pub        Ed25519 公钥（0444，验签用）

**规范字节。** `manifest_hash = SHA-256(canonical_bytes(manifest 去掉 manifest_hash
与 signature))`，签名覆盖 `canonical_bytes(manifest 去掉 signature)`（含
manifest_hash 与 key_version）。canonical_bytes 来自 `dfc.common.jsonx`，是 **RFC 8785（JCS）实现**：
对象键按 UTF-16 code unit 序、数字按 ECMAScript 最短往返格式（含 −0 归一、
±(2^53−1) 边界拒绝）、字符串按 `JSON.stringify` 转义，非有限数与孤立代理项直接
拒绝（见 `dfc/common/jsonx.py` 模块文档与 `tests/unit/test_jsonx_jcs.py` 的
RFC 附录测试向量）。`manifest_hash` 与签名因此可跨实现复算。

**三条不许含糊的规矩。**
1. 任一条目缺失、大小或 sha256 不符、密钥解不开 ⇒ `usable=False` 且**不推进 HEAD**；
   错误只进状态文件与返回值，**不静默修 manifest、不删坏料**。
2. manifest 或签名被改 ⇒ 该代转 `quarantined` 并保留证据（原文：异内容/签名错/断链
   一律 quarantine，不静默修）。校验过程绝不重写 manifest 字节。
3. 还有 drill/tombstone/audit 引用着的代不允许 `release`，且失败信息要列出持有者。
"""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from dfc.common import ids, jsonx, timeutil
from dfc.common.errors import ApiError
from dfc.services import crypto

log = logging.getLogger(__name__)

#: 指定 catalog root 的环境变量（与 `--catalog-dir` 同义；命令行优先）
CATALOG_DIR_ENV = "DFC_BACKUP_CATALOG_DIR"

#: 一个 chain generation 里允许声明的条目类型（§6.1 的「base/WAL/object/key/...」）
ENTRY_KINDS = (
    "pg_dump",
    "wal",
    "object",
    "package",
    "resource",
    "config",
    "secret",
)

#: generation 状态闭集（与 0094 的 CHECK 一致）
STATES = ("verified", "quarantined", "released")

#: 会「按住」某一代、阻止它被释放的引用类型（§6.3 的 pin/tombstone/audit/演练）
HOLDER_KINDS = ("drill", "tombstone", "audit", "manual")

#: 当前 manifest 格式版本
FORMAT_VERSION = 1

#: 默认签名密钥版本（公钥要长期保留；轮换时新增版本而不是覆盖旧的）
DEFAULT_KEY_VERSION = "catalog-1"

#: manifest 只读权限；私钥 0600；状态与 HEAD 0644
MANIFEST_MODE = 0o444
PRIVATE_MODE = 0o600
PUBLIC_MODE = 0o444
MUTABLE_MODE = 0o644

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class CatalogError(RuntimeError):
    """catalog 层的基础异常（本地 IO、格式、缺件）。"""


class CatalogManifestError(CatalogError):
    """manifest 本身不成立：字段缺失、hash 与内容不符、验签失败。"""


class CatalogConflict(CatalogError):
    """HEAD 或引用状态与调用方看到的不一致（需要重新读取）。"""


# --------------------------------------------------------------------------- #
# 原子落盘助手
# --------------------------------------------------------------------------- #
def _fsync_dir(path: Path) -> None:
    """尽量 fsync 目录，让 rename 本身也落盘。不支持的平台静默跳过。"""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:  # pragma: no cover - Windows 上目录不能 open
        return
    try:
        os.fsync(fd)
    except OSError:  # pragma: no cover
        pass
    finally:
        os.close(fd)


def _atomic_write(path: Path, data: bytes, *, mode: int) -> None:
    """同目录临时文件 + fsync + replace：半写文件永不成为结果。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp{os.getpid()}")
    try:
        with open(tmp, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                os.chmod(tmp, MUTABLE_MODE)
                tmp.unlink()
            except OSError:  # pragma: no cover
                pass
    _fsync_dir(path.parent)


def _write_once(path: Path, data: bytes, *, mode: int) -> None:
    """写一次即只读：O_EXCL 建文件、fsync、再 chmod。

    已存在就直接失败（不覆盖）。这是 manifest「不可变」的机械保证，
    不是靠调用方自觉。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags, MUTABLE_MODE)
    except FileExistsError:
        raise CatalogManifestError(f"manifest 已存在，拒绝重写：{path}") from None
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        try:
            path.unlink()
        except OSError:  # pragma: no cover
            pass
        raise
    os.chmod(path, mode)
    _fsync_dir(path.parent)


def _read_json(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        raise CatalogManifestError(f"catalog 文件不存在：{path}") from None
    try:
        value = jsonx.loads_strict(raw)
    except jsonx.JsonBodyError as exc:
        raise CatalogManifestError(f"catalog 文件不是合法 JSON（{path}）：{exc}") from None
    if not isinstance(value, dict):
        raise CatalogManifestError(f"catalog 文件必须是 JSON 对象：{path}")
    return value


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


# --------------------------------------------------------------------------- #
# manifest 规范化
# --------------------------------------------------------------------------- #
def _manifest_body(manifest: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in manifest.items() if k not in ("manifest_hash", "signature")}


def _signing_payload(manifest: Mapping[str, Any]) -> bytes:
    return jsonx.canonical_bytes({k: v for k, v in manifest.items() if k != "signature"})


def _normalize_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    kind = str(entry.get("kind") or "")
    if kind not in ENTRY_KINDS:
        raise CatalogError(f"未知的 catalog 条目类型 {kind!r}（期望 {ENTRY_KINDS}）")
    ref = str(entry.get("ref") or "")
    if not ref:
        raise CatalogError(f"catalog 条目 {kind} 缺 ref")
    checksum = str(entry.get("sha256") or "").strip().lower()
    if not _SHA256_RE.match(checksum):
        raise CatalogError(f"catalog 条目 {ref} 的 sha256 不是 64 位小写十六进制")
    size = entry.get("size_bytes")
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        raise CatalogError(f"catalog 条目 {ref} 的 size_bytes 必须是非负整数")
    out: dict[str, Any] = {
        "kind": kind,
        "ref": ref,
        "sha256": checksum,
        "size_bytes": int(size),
    }
    if kind == "secret":
        out["datasource_id"] = str(entry.get("datasource_id") or "")
        out["key_version"] = str(entry.get("key_version") or "")
        if not out["datasource_id"] or not out["key_version"]:
            raise CatalogError(
                f"secret 条目 {ref} 必须同时给出 datasource_id 与 key_version"
                "（校验时要按版本解密，不能只看文件在不在）"
            )
    return out


# --------------------------------------------------------------------------- #
# Catalog
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Catalog:
    """一个 catalog root 的句柄。所有操作都是本地文件 IO，不连 PG。"""

    root: Path

    # -- 路径 ------------------------------------------------------------- #
    @property
    def generations_dir(self) -> Path:
        return self.root / "generations"

    @property
    def states_dir(self) -> Path:
        return self.root / "states"

    @property
    def refs_dir(self) -> Path:
        return self.root / "refs"

    @property
    def keys_dir(self) -> Path:
        return self.root / "keys"

    @property
    def head_path(self) -> Path:
        return self.root / "HEAD"

    def manifest_path(self, generation_id: str) -> Path:
        return self.generations_dir / f"{generation_id}.json"

    def state_path(self, generation_id: str) -> Path:
        return self.states_dir / f"{generation_id}.json"

    def ref_path(self, generation_id: str, holder_kind: str, holder_id: str) -> Path:
        return self.refs_dir / generation_id / f"{holder_kind}__{holder_id}.json"

    def key_paths(self, key_version: str = DEFAULT_KEY_VERSION) -> tuple[Path, Path]:
        """返回 `(私钥路径, 公钥路径)`。"""
        return self.keys_dir / f"{key_version}.key", self.keys_dir / f"{key_version}.pub"

    # -- 布局 ------------------------------------------------------------- #
    def _ensure_layout(self) -> None:
        for directory in (self.root, self.generations_dir, self.states_dir, self.refs_dir, self.keys_dir):
            directory.mkdir(parents=True, exist_ok=True)
        marker = self.root / "catalog-format.json"
        if not marker.exists():
            _atomic_write(
                marker,
                jsonx.canonical_bytes({"format_version": FORMAT_VERSION}) + b"\n",
                mode=MUTABLE_MODE,
            )

    # -- 密钥 ------------------------------------------------------------- #
    def _load_or_create_signer(self, key_version: str) -> Ed25519PrivateKey:
        private_path, public_path = self.key_paths(key_version)
        if private_path.is_file():
            key = serialization.load_pem_private_key(private_path.read_bytes(), password=None)
            if not isinstance(key, Ed25519PrivateKey):
                raise CatalogError(f"{private_path} 不是 Ed25519 私钥")
        else:
            key = Ed25519PrivateKey.generate()
            pem = key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
            _atomic_write(private_path, pem, mode=PRIVATE_MODE)
        if not public_path.is_file():
            public = key.public_key().public_bytes(
                serialization.Encoding.PEM,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            _atomic_write(public_path, public, mode=PUBLIC_MODE)
        return key

    def _load_public_key(self, key_version: str) -> Ed25519PublicKey:
        _, public_path = self.key_paths(key_version)
        if not public_path.is_file():
            raise CatalogManifestError(
                f"验签公钥缺失：{public_path}（key_version={key_version} 的信任版本未保留）"
            )
        key = serialization.load_pem_public_key(public_path.read_bytes())
        if not isinstance(key, Ed25519PublicKey):
            raise CatalogManifestError(f"{public_path} 不是 Ed25519 公钥")
        return key

    # -- 状态 ------------------------------------------------------------- #
    def _write_state(self, generation_id: str, state: Mapping[str, Any]) -> dict[str, Any]:
        payload = dict(state)
        payload["generation_id"] = generation_id
        payload.setdefault("updated_at", timeutil.fmt())
        _atomic_write(
            self.state_path(generation_id),
            jsonx.canonical_bytes(payload) + b"\n",
            mode=MUTABLE_MODE,
        )
        return payload

    def state(self, generation_id: str) -> dict[str, Any]:
        """读该代的校验/发布状态；没有状态文件时**不猜**，直接报缺。"""
        return _read_json(self.state_path(generation_id))

    # -- 建立一代 --------------------------------------------------------- #
    def create_generation(
        self,
        entries: Sequence[Mapping[str, Any]],
        *,
        key_version: str = DEFAULT_KEY_VERSION,
        extra: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """固定一条 chain 的 manifest 并落成只读文件；此时**还不是可用恢复点**。"""
        self._ensure_layout()
        moment = now or timeutil.utcnow()
        normalized = [_normalize_entry(entry) for entry in entries]
        if not normalized:
            raise CatalogError("chain generation 至少要声明一个条目，空链不能登记")
        generation_id = ids.new_id("bkg_")
        manifest: dict[str, Any] = {
            "format_version": FORMAT_VERSION,
            "generation_id": generation_id,
            "created_at": timeutil.fmt(moment),
            "key_version": key_version,
            "entries": normalized,
        }
        if extra:
            manifest["extra"] = {str(k): v for k, v in extra.items()}
        manifest["manifest_hash"] = jsonx.canonical_digest(_manifest_body(manifest))
        signer = self._load_or_create_signer(key_version)
        manifest["signature"] = base64.b64encode(
            signer.sign(_signing_payload(manifest))
        ).decode("ascii")

        path = self.manifest_path(generation_id)
        _write_once(path, jsonx.canonical_bytes(manifest) + b"\n", mode=MANIFEST_MODE)
        self._write_state(
            generation_id,
            {
                "state": "quarantined",
                "usable": False,
                "reason": "尚未回读校验（未推进 HEAD）",
                "checked_at": timeutil.fmt(moment),
            },
        )
        return {
            "generation_id": generation_id,
            "manifest_hash": manifest["manifest_hash"],
            "manifest_path": str(path),
            "created_at": manifest["created_at"],
            "entries_total": len(normalized),
            "state": "quarantined",
            "usable": False,
        }

    # -- 回读校验 --------------------------------------------------------- #
    def verify_generation(
        self,
        generation_id: str,
        *,
        keyring: Any = None,
        root: Path | str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """从声明副本逐项回读，写状态并返回证据；**不改 manifest 字节**。

        `root` 是相对 `ref` 的解析基准（通常是 staging 目录）。`keyring` 只用于
        `secret` 条目解密——它必须**由调用方注入**，本模块不读 PG、不读环境。
        """
        moment = now or timeutil.utcnow()
        manifest_path = self.manifest_path(generation_id)
        problems: list[str] = []
        manifest_hash = ""

        try:
            manifest = _read_json(manifest_path)
            if manifest.get("generation_id") != generation_id:
                problems.append(
                    f"manifest 的 generation_id={manifest.get('generation_id')!r} 与文件名不一致"
                )
            body = _manifest_body(manifest)
            manifest_hash = jsonx.canonical_digest(body)
            recorded = manifest.get("manifest_hash")
            if recorded != manifest_hash:
                problems.append(
                    f"manifest_hash 与内容不符（记录 {recorded!r}，实算 {manifest_hash}）"
                )
            signature = manifest.get("signature")
            if not isinstance(signature, str) or not signature:
                problems.append("manifest 缺 signature")
            else:
                key_version = str(manifest.get("key_version") or "")
                try:
                    public_key = self._load_public_key(key_version)
                    public_key.verify(
                        base64.b64decode(signature, validate=True),
                        _signing_payload(manifest),
                    )
                except CatalogManifestError as exc:
                    problems.append(str(exc))
                except Exception as exc:  # noqa: BLE001 - 验签失败一律 quarantine
                    problems.append(f"签名校验失败（key_version={key_version}）：{type(exc).__name__}")
        except CatalogManifestError as exc:
            problems.append(str(exc))
            manifest = {}

        entries = manifest.get("entries") or []
        entries_ok = 0
        if not isinstance(entries, list):
            problems.append("manifest.entries 不是数组")
            entries = []
        base = Path(root) if root is not None else self.root
        for entry in entries:
            if not isinstance(entry, Mapping):
                problems.append("manifest.entries 里出现非对象元素")
                continue
            kind = str(entry.get("kind") or "")
            ref = str(entry.get("ref") or "")
            target = Path(ref)
            if not target.is_absolute():
                target = base / ref
            try:
                if not target.is_file():
                    problems.append(f"{kind}:{ref} 缺失（回读到 {target}）")
                    continue
                actual_size = target.stat().st_size
                if actual_size != entry.get("size_bytes"):
                    problems.append(
                        f"{kind}:{ref} 大小不符（声明 {entry.get('size_bytes')}，实际 {actual_size}）"
                    )
                    continue
                actual_sha = _sha256_file(target)
                if actual_sha != entry.get("sha256"):
                    problems.append(f"{kind}:{ref} sha256 不符（声明 {entry.get('sha256')}）")
                    continue
                if kind == "secret":
                    try:
                        blob = target.read_text(encoding="utf-8").strip()
                        plaintext = crypto.decrypt(keyring, str(entry.get("datasource_id") or ""), blob)
                    except Exception as exc:  # noqa: BLE001
                        problems.append(
                            f"secret:{ref} 无法按 key_version={entry.get('key_version')} 解密：{exc}"
                        )
                        continue
                    if not plaintext:
                        problems.append(f"secret:{ref} 解出空明文")
                        continue
                entries_ok += 1
            except OSError as exc:  # pragma: no cover - 权限/IO 故障
                problems.append(f"{kind}:{ref} 回读失败：{type(exc).__name__}")

        usable = not problems
        state = "verified" if usable else "quarantined"
        reason = "" if usable else "；".join(problems[:6])
        evidence = {
            "generation_id": generation_id,
            "manifest_hash": manifest_hash,
            "state": state,
            "usable": usable,
            "reason": reason,
            "checked_at": timeutil.fmt(moment),
            "entries_total": len(entries),
            "entries_ok": entries_ok,
            "problems": problems,
        }
        current = None
        try:
            current = self.state(generation_id)
        except CatalogManifestError:
            current = None
        if current and current.get("state") == "released":
            # 已释放的代不许被「重新验成可用」，否则等于绕过 §6.3 的释放审批。
            evidence["state"] = "released"
            evidence["usable"] = False
            evidence["reason"] = "该代已 released，校验结果不改变其可用性"
            return evidence
        self._write_state(
            generation_id,
            {
                "state": state,
                "usable": usable,
                "reason": reason,
                "checked_at": evidence["checked_at"],
                "entries_total": evidence["entries_total"],
                "entries_ok": entries_ok,
                "problems": problems,
                "manifest_hash": manifest_hash,
            },
        )
        if not usable:
            log.warning("备份 catalog 代 %s 不可用：%s", generation_id, reason)
        return evidence

    # -- HEAD ------------------------------------------------------------- #
    def head(self) -> dict[str, Any] | None:
        """读 HEAD；没有则返回 None（**不**用「最近一代」猜）。"""
        if not self.head_path.is_file():
            return None
        return _read_json(self.head_path)

    def promote(
        self,
        generation_id: str,
        *,
        expected_head: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """把 HEAD 推到该代。只有 `usable=True` 的代允许被推进。"""
        moment = now or timeutil.utcnow()
        state = self.state(generation_id)
        if not state.get("usable") or state.get("state") != "verified":
            raise ApiError(
                "common.not_ready",
                f"备份链 {generation_id} 未通过回读校验，不能推进可用恢复点",
                data={"generation_id": generation_id, "state": state.get("state")},
            )
        current = self.head()
        current_id = None if current is None else str(current.get("generation_id") or "")
        if current_id == generation_id:
            return dict(current or {})
        if expected_head is not None and expected_head != current_id:
            raise ApiError(
                "common.version_conflict",
                f"备份 catalog 的 HEAD 已变为 {current_id or '（空）'}，请重新读取后再推进",
                data={"expected_head": expected_head, "current_head": current_id},
            )
        sequence = int((current or {}).get("sequence") or 0) + 1
        head = {
            "generation_id": generation_id,
            "sequence": sequence,
            "promoted_at": timeutil.fmt(moment),
            "manifest_hash": state.get("manifest_hash") or "",
        }
        _atomic_write(self.head_path, jsonx.canonical_bytes(head) + b"\n", mode=MUTABLE_MODE)
        state["promoted_at"] = head["promoted_at"]
        state["head_sequence"] = sequence
        self._write_state(generation_id, state)
        return head

    def reopen_head(
        self,
        generation_id: str,
        *,
        keyring: Any = None,
        root: Path | str | None = None,
    ) -> dict[str, Any]:
        """重新打开一个已 released 的恢复点（§6.4：必须重新通过回读校验才能再开放）。

        审计 SYS09：旧实现只断言有 ``manifest_hash``，就把状态改回
        ``verified/usable=True`` 并推进 HEAD，一次回读都不做。released 之后对象
        可能已被保留期清理删掉、被就地改坏或密钥已轮换——用这样的代开放恢复点
        等于谎报「可恢复」，所以这里先落不可用，再交给 ``verify_generation``
        重新回读，校验通过才允许 ``promote``。
        """
        state = self.state(generation_id)
        if state.get("state") != "released":
            raise ApiError("common.not_ready", f"备份链 {generation_id} 不是 released 状态，无需重开")
        if not state.get("manifest_hash"):
            raise ApiError("common.not_ready", f"备份链 {generation_id} 缺 manifest_hash，不能重开")
        # 先把这一代降成 quarantined：`verify_generation` 对 released 代只回填证据、
        # 不改可用性（它拒绝为已释放的代背书），不先降级就无法重新校验。
        state["state"] = "quarantined"
        state["usable"] = False
        state["reason"] = "重开前待回读校验（未推进 HEAD）"
        state.pop("released_at", None)
        self._write_state(generation_id, state)
        evidence = self.verify_generation(generation_id, keyring=keyring, root=root)
        if not evidence.get("usable"):
            raise ApiError(
                "common.not_ready",
                f"备份链 {generation_id} 重开后回读校验不通过，不能恢复为可用：{evidence.get('problems')}",
                data={"generation_id": generation_id, "state": evidence.get("state")},
            )
        return self.promote(generation_id)

    # -- 引用 ------------------------------------------------------------- #
    def add_ref(
        self,
        generation_id: str,
        holder_kind: str,
        holder_id: str,
        *,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """登记一个「按住该代」的持有者（演练、tombstone、审计、人工）。"""
        if holder_kind not in HOLDER_KINDS:
            raise CatalogError(f"未知的持有者类型 {holder_kind!r}（期望 {HOLDER_KINDS}）")
        if not holder_id:
            raise CatalogError("holder_id 不能为空")
        record = {
            "generation_id": generation_id,
            "holder_kind": holder_kind,
            "holder_id": holder_id,
            "created_at": timeutil.fmt(now or timeutil.utcnow()),
        }
        path = self.ref_path(generation_id, holder_kind, holder_id)
        _atomic_write(path, jsonx.canonical_bytes(record) + b"\n", mode=MUTABLE_MODE)
        return record

    def holders(self, generation_id: str) -> list[dict[str, Any]]:
        directory = self.refs_dir / generation_id
        if not directory.is_dir():
            return []
        found: list[dict[str, Any]] = []
        for path in sorted(directory.glob("*.json")):
            try:
                found.append(_read_json(path))
            except CatalogManifestError as exc:  # pragma: no cover - 坏引用文件按持有处理
                log.warning("坏引用文件 %s：%s", path, exc)
                found.append({"generation_id": generation_id, "holder_kind": "manual", "holder_id": path.stem})
        return found

    def drop_ref(self, generation_id: str, holder_kind: str, holder_id: str) -> None:
        path = self.ref_path(generation_id, holder_kind, holder_id)
        if path.exists():
            os.chmod(path, MUTABLE_MODE)
            path.unlink()

    def release(
        self,
        generation_id: str,
        *,
        reason: str,
        released_by: str = "operator",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """释放一代（不再作为备份引用）。被引用或是当前 HEAD 时一律拒绝。"""
        moment = now or timeutil.utcnow()
        if not reason:
            raise CatalogError("释放必须给出 reason（§6.3 要求可审计）")
        if not self.manifest_path(generation_id).is_file():
            raise CatalogManifestError(f"代不存在：{generation_id}")
        held = self.holders(generation_id)
        if held:
            names = "、".join(f"{item.get('holder_kind')}:{item.get('holder_id')}" for item in held)
            raise ApiError(
                "common.version_conflict",
                f"备份链 {generation_id} 仍被 {len(held)} 个引用持有（{names}），不能释放",
                data={"holders": held},
            )
        head = self.head()
        if head is not None and head.get("generation_id") == generation_id:
            raise ApiError(
                "common.version_conflict",
                f"备份链 {generation_id} 是当前可用恢复点，先推进 HEAD 再释放",
                data={"head": head},
            )
        state = self.state(generation_id)
        if state.get("state") == "released":
            return state
        state.update(
            {
                "state": "released",
                "usable": False,
                "reason": reason,
                "released_at": timeutil.fmt(moment),
                "released_by": released_by,
                "release_reason": reason,
            }
        )
        self._write_state(generation_id, state)
        return state

    # -- 列目录 ----------------------------------------------------------- #
    def list_generations(self) -> list[dict[str, Any]]:
        if not self.generations_dir.is_dir():
            return []
        head = self.head() or {}
        head_id = str(head.get("generation_id") or "")
        items: list[dict[str, Any]] = []
        for path in sorted(self.generations_dir.glob("*.json")):
            generation_id = path.stem
            item: dict[str, Any] = {"generation_id": generation_id, "is_head": generation_id == head_id}
            try:
                manifest = _read_json(path)
                item["created_at"] = manifest.get("created_at")
                item["manifest_hash"] = manifest.get("manifest_hash")
                item["key_version"] = manifest.get("key_version")
                entries = manifest.get("entries")
                item["entries_total"] = len(entries) if isinstance(entries, list) else 0
            except CatalogManifestError as exc:
                item["created_at"] = None
                item["error"] = str(exc)
            try:
                state = self.state(generation_id)
                item["state"] = state.get("state")
                item["usable"] = bool(state.get("usable"))
                item["checked_at"] = state.get("checked_at")
            except CatalogManifestError:
                item["state"] = "quarantined"
                item["usable"] = False
                item["checked_at"] = None
            items.append(item)
        return items

    def describe(self) -> dict[str, Any]:
        head = self.head()
        return {
            "root": str(self.root),
            "format_version": FORMAT_VERSION,
            "head": head,
            "generations": len(self.list_generations()),
        }


def open_catalog(root: Path | str | None) -> Catalog | None:
    """按路径打开 catalog；None / 空串表示「未配置」（沿用旧行为，不报错）。"""
    if root is None:
        return None
    text = str(root).strip()
    if not text:
        return None
    return Catalog(Path(text))


def configured_dir() -> Path | None:
    """从环境变量取 catalog root（命令行参数优先于它）。"""
    raw = os.environ.get(CATALOG_DIR_ENV) or ""
    raw = raw.strip()
    return Path(raw) if raw else None