"""对象级保留删除与恢复门禁（`docs/design/部署与运维.md` §6.3、§6.4）。

差异文档 D-05/§6.3、§6.4 的现状是「未实现」：CLI 的 ``--retention-days`` 只删
台账行，恢复前没有 fence 旧 writer，重开也没有可信 head 校验。本模块补上
§6.3 的四眼流程与 §6.4 的最小 fence/reopen：

* **dry-run（plan）**：只读地列出可删的 chain generation、会被共享引用的对象、
  窗口影响与阻断原因；不删除任何东西，写 ``retention/plans/<plan_id>.json``。
* **SUPER 签发（approve）**：审批绑定计划 hash 与 catalog 指纹，并带 Ed25519
  签名与签发人公钥指纹 ``signer_fingerprint``；调用方必须先证明当前 DB 用户是
  SUPERUSER（本模块只接受校验结论，不自己连 PG）。给了 ``dsn`` 时同时把审批
  登记到 ``public.dfc_backup_retention_approval`` 台账（审批文件仍是权威）。
* **双人签名（可选开关）**：设计 §6.3 只要求「SUPER 签发 + 独立执行 + 另一
  独立人复核」三方职责可追溯，并未要求双人签名或两把私钥；因此这里的双人
  签名是**可选加固**，由环境变量 ``DFC_RETENTION_DUAL_SIGNATURE=1`` 打开
  （默认关闭；关闭时单签名路径与既有行为完全一致，既有审批文件也不受影响）。
  开启后审批必须再带第二把公钥（``keys/<cosigner_key_version>.pub``）的独立
  Ed25519 签名，且两把公钥的指纹必须不同；缺第二签名、同一把公钥签两次、
  任一签名验不过，签发与执行前复核都会拒绝。第二签名只接受外部签名——
  工具不会替「第二个人」生成签名，否则双人签名就退化成同一操作者签两次。
* **独立执行/复核（execute）**：执行者与复核者必须与签发者互不相同；执行前先
  复核审批签名与指纹（缺签名/验签失败一律拒绝），再用 catalog 指纹做 CAS
  （HEAD/各代 state 变化即批准失效），拿到**跨机独占**的 catalog 清理锁
  （PG advisory lock，``pg_try_advisory_lock``；没有 ``dsn`` 时退回本地
  ``O_EXCL`` 文件锁，仅对同一台主机有效）后重核 released、holders、窗口与共享
  引用，按 manifest 逐项删除并回读确认不存在；任一项失败该代标
  ``retention_unknown`` 且保留未证实的 manifest。
* **锁的作用域**：advisory lock 随 PostgreSQL 会话持有，跨进程、跨主机都只有
  一个清理批次能进入删除段；会话断开由 PG 自动释放，不会留下幽灵锁。
* **fence/reopen（§6.4）**：fence 要求旧 writer pid 全部死亡、宿主隔离、凭据
  撤销、broker/sink 写能力核验为真，并记录独立 journal head 的 seq+hash；
  reopen 要求 journal head 未变才允许 ``catalog.reopen_head``（旧备份不得复活
  已删空间，PG 里的 tombstone 因此始终以独立 journal 为准）。

审计链：``retention/audit.log`` 每行一条 canonical JSON，``prev`` 指向上一条的
``hash``，可与 catalog 文件一起异地保存。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from dfc.common import ids, timeutil
from dfc.common.errors import ApiError
from dfc.common.jsonx import canonical_bytes, canonical_digest
from dfc.services.system.backup_catalog import (
    Catalog,
    CatalogError,
    CatalogManifestError,
    _read_json,
    open_catalog,
)

#: §6.3 的滚动窗口（天）；任何删除都必须保住这个窗口内的恢复点
WINDOW_DAYS = 30

PLAN_PREFIX = "rtp_"
APPROVAL_PREFIX = "rta_"
EXECUTION_PREFIX = "rtx_"
FENCE_PREFIX = "rtf_"

#: 审批签名用的 catalog 密钥版本（独立于 manifest 签名的 ``catalog-1``，
#: 避免轮换 manifest 密钥时让历史审批一起失效）
APPROVAL_KEY_VERSION = "approval-1"

#: 审批签名算法（只支持 Ed25519：与 catalog manifest 签名同一套能力）
SIGNATURE_ALGORITHM = "ed25519"

#: 双人签名开关（可选，默认关闭）。设计 §6.3 只要求「SUPER 签发 + 独立执行 +
#: 另一独立人复核」三方职责可追溯，没有要求双人签名或两套私钥，所以这里做成
#: 可选加固：取值为 "1"/"true"/"yes"/"on" 时开启，其余一律视为关闭。关闭时
#: 审批文件的字段集、签名字节、执行路径与单签名实现完全一致。
DUAL_SIGNATURE_ENV = "DFC_RETENTION_DUAL_SIGNATURE"

#: 第二签发人（会签人）的默认密钥版本。**必须**与签发人版本不同，否则两把
#: 公钥相同、指纹相同，双人签名会退化成同一个人签两次（verify 会拒绝）。
COSIGNER_KEY_VERSION = "approval-2"

#: catalog 清理锁的 advisory lock key（单 int8：ASCII "DFC_RTN1"）。
#: 跨机唯一：所有集群内进程用同一个 key 抢锁，抢不到就拒绝进入删除段。
ADVISORY_LOCK_KEY = 0x4446435F52544E31

_FINGERPRINT_RE = re.compile(r"^[0-9a-f]{64}$")


class RetentionError(RuntimeError):
    """fail closed：参数/证据不足时拒绝执行，不降级为「警告后继续」。"""


# --------------------------------------------------------------------------- #
# 通用
# --------------------------------------------------------------------------- #
def _now(now: datetime | None) -> datetime:
    return now or timeutil.utcnow()


def _fmt(moment: datetime) -> str:
    return timeutil.fmt(moment)


def _parse(value: Any) -> datetime:
    text = str(value or "")
    if not text:
        raise RetentionError("时间字段为空，无法判断窗口")
    try:
        return timeutil.parse(text)
    except ValueError:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _atomic_write(path: Path, data: bytes, *, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}")
    with open(tmp, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def _root(catalog: Catalog) -> Path:
    return Path(catalog.root)


def _manifest(catalog: Catalog, generation_id: str) -> dict[str, Any]:
    return _read_json(catalog.manifest_path(generation_id))


def _entries(catalog: Catalog, generation_id: str) -> list[dict[str, Any]]:
    manifest = _manifest(catalog, generation_id)
    entries = manifest.get("entries")
    if not isinstance(entries, list):
        raise RetentionError(f"manifest {generation_id} 缺 entries 数组")
    return [dict(item) for item in entries if isinstance(item, Mapping)]


def _entry_key(entry: Mapping[str, Any]) -> str:
    return f"{entry.get('kind')}:{entry.get('ref')}"


def _object_key(
    entry: Mapping[str, Any], *, object_root: Path | None, catalog_root: Path
) -> str:
    """对象身份按**解析后**的真实路径算（审计 SYS10）。

    manifest 里的 ``ref`` 是写死的字符串：``objects/a.bin`` 与
    ``objects/sub/../a.bin``（或大小写不同的同一文件）指向同一份字节。删除侧
    按 ``_resolve_path`` 解析后落刀，而「可删/共享」判定若按原始字符串做键，
    两条写法不一致时保留代仍在引用的对象会被物理删除（真实丢备份）。
    ``normcase`` 让 Windows 的大小写不敏感与分隔符差异也归一到同一个键。
    """
    kind = str(entry.get("kind") or "")
    ref = str(entry.get("ref") or "")
    base = Path(object_root) if object_root else Path(catalog_root)
    raw = Path(ref)
    target = raw if raw.is_absolute() else base / raw
    try:
        resolved = target.resolve(strict=False)
    except OSError:  # pragma: no cover - 解析失败时退回未解析路径
        resolved = target
    return f"{kind}:{os.path.normcase(str(resolved))}"


def fingerprint(catalog: Catalog) -> dict[str, Any]:
    """catalog 当前状态的 CAS 指纹：HEAD + 每代 state/usable 的 canonical hash。"""
    head = catalog.head() or {}
    rows: list[dict[str, Any]] = []
    for item in catalog.list_generations():
        generation_id = str(item.get("generation_id") or "")
        try:
            state = catalog.state(generation_id)
            state_value = str(state.get("state") or "")
            usable = bool(state.get("usable"))
        except Exception:  # noqa: BLE001 - 坏状态按「不可信」计入指纹
            state_value, usable = "unreadable", False
        rows.append(
            {
                "generation_id": generation_id,
                "manifest_hash": item.get("manifest_hash"),
                "state": state_value,
                "usable": usable,
            }
        )
    rows.sort(key=lambda row: row["generation_id"])
    body = {"head": head, "generations": rows}
    return {"hash": canonical_digest(body), "head": head, "generations": rows}


def _audit(catalog: Catalog, record: Mapping[str, Any], *, now: datetime | None = None) -> dict[str, Any]:
    path = _root(catalog) / "retention" / "audit.log"
    previous = ""
    sequence = 0
    if path.is_file():
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if lines:
            try:
                last = json.loads(lines[-1])
                previous = str(last.get("hash") or "")
                sequence = int(last.get("seq") or 0)
            except (ValueError, TypeError):
                raise RetentionError("retention/audit.log 尾部损坏，拒绝继续追加")
    body = {"seq": sequence + 1, "at": _fmt(_now(now)), "prev": previous, "record": dict(record)}
    body["hash"] = canonical_digest(body)
    line = canonical_bytes(body).decode("utf-8") + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8", newline="\n") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())
    return body


# --------------------------------------------------------------------------- #
# §6.3 dry-run
# --------------------------------------------------------------------------- #
def _window_blocker(created_at: Any, *, now: datetime, window_days: int) -> str:
    try:
        age_days = (now - _parse(created_at)).total_seconds() / 86400.0
    except RetentionError:
        return "created_at 不可解析，无法证明在窗口外"
    if age_days < window_days:
        return f"仍在 {window_days} 天窗口内（age={age_days:.2f}d）"
    return ""


def plan(
    catalog: Catalog,
    *,
    now: datetime | None = None,
    window_days: int = WINDOW_DAYS,
    object_root: Path | None = None,
) -> dict[str, Any]:
    """只读 dry-run：返回计划并落盘；**不做任何删除**。"""
    if window_days < WINDOW_DAYS:
        raise RetentionError(f"窗口不得小于设计下限 {WINDOW_DAYS} 天（收到 {window_days}）")
    moment = _now(now)
    head = catalog.head() or {}
    head_id = str(head.get("generation_id") or "")
    items = catalog.list_generations()
    candidates: list[dict[str, Any]] = []
    blockers: list[dict[str, Any]] = []
    for item in items:
        generation_id = str(item.get("generation_id") or "")
        if not generation_id:
            continue
        if generation_id == head_id or item.get("is_head"):
            blockers.append({"generation_id": generation_id, "reason": "是当前 HEAD（最新可用恢复点）"})
            continue
        held = catalog.holders(generation_id)
        if held:
            names = "、".join(f"{row.get('holder_kind')}:{row.get('holder_id')}" for row in held)
            blockers.append(
                {
                    "generation_id": generation_id,
                    "reason": f"仍被 {len(held)} 个引用持有（{names}）",
                    "holders": held,
                }
            )
            continue
        try:
            state = catalog.state(generation_id)
        except Exception:  # noqa: BLE001 - 读不到状态时不能当 released
            blockers.append({"generation_id": generation_id, "reason": "state 缺失/不可读"})
            continue
        state_value = str(state.get("state") or "")
        if state_value != "released":
            blockers.append(
                {"generation_id": generation_id, "reason": f"state={state_value or '缺失'}（只有 released 可删）"}
            )
            continue
        window_reason = _window_blocker(item.get("created_at"), now=moment, window_days=window_days)
        if window_reason:
            blockers.append({"generation_id": generation_id, "reason": window_reason})
            continue
        candidates.append(
            {
                "generation_id": generation_id,
                "manifest_hash": item.get("manifest_hash"),
                "created_at": item.get("created_at"),
                "entries_total": item.get("entries_total"),
            }
        )

    # 共享引用：任何保留下来的代仍在引用的对象，不得随候选代删除。
    # 键按解析后的真实路径算（审计 SYS10）：同一文件的不同写法必须归一到同一条目。
    catalog_root = _root(catalog)
    keep: dict[str, int] = {}
    for item in items:
        generation_id = str(item.get("generation_id") or "")
        if generation_id in {row["generation_id"] for row in candidates}:
            continue
        try:
            for entry in _entries(catalog, generation_id):
                shared_key = _object_key(entry, object_root=object_root, catalog_root=catalog_root)
                keep[shared_key] = keep.get(shared_key, 0) + 1
        except Exception as exc:  # noqa: BLE001 - 读不到 manifest 时保守地不认定可删
            raise RetentionError(
                f"保留代 {generation_id} 的 manifest 不可读，无法证明共享引用；拒绝出计划"
            )

    objects: list[dict[str, Any]] = []
    for row in candidates:
        try:
            entries = _entries(catalog, row["generation_id"])
        except Exception as exc:  # noqa: BLE001
            raise RetentionError(f"候选代 {row['generation_id']} 的 manifest 不可读：{exc}") from exc
        for entry in entries:
            key = _object_key(entry, object_root=object_root, catalog_root=catalog_root)
            objects.append(
                {
                    "generation_id": row["generation_id"],
                    "kind": entry.get("kind"),
                    "ref": entry.get("ref"),
                    "sha256": entry.get("sha256"),
                    "size_bytes": entry.get("size_bytes"),
                    "shared_by": keep.get(key, 0),
                    "deletable": keep.get(key, 0) == 0,
                }
            )

    plan_id = PLAN_PREFIX + canonical_digest(
        {"fingerprint": fingerprint(catalog)["hash"], "candidates": [row["generation_id"] for row in candidates]}
    )[:12]
    body: dict[str, Any] = {
        "plan_id": plan_id,
        "created_at": _fmt(moment),
        "window_days": window_days,
        "object_root": str(object_root) if object_root else "",
        "fingerprint": fingerprint(catalog)["hash"],
        "head": head,
        "candidates": candidates,
        "blockers": blockers,
        "objects": objects,
        "summary": {
            "candidates": len(candidates),
            "blockers": len(blockers),
            "objects": len(objects),
            "deletable_objects": sum(1 for item in objects if item["deletable"]),
            "shared_objects": sum(1 for item in objects if not item["deletable"]),
        },
    }
    body["plan_hash"] = canonical_digest(body)
    path = _root(catalog) / "retention" / "plans" / f"{plan_id}.json"
    _atomic_write(path, canonical_bytes(body) + b"\n")
    _audit(catalog, {"action": "retention.plan", "plan_id": plan_id, "plan_hash": body["plan_hash"], "dry_run": True})
    body["plan_path"] = str(path)
    return body


def load_plan(catalog: Catalog, plan_id: str) -> dict[str, Any]:
    if not plan_id.startswith(PLAN_PREFIX) or "/" in plan_id or "\\" in plan_id:
        raise RetentionError(f"非法 plan_id：{plan_id!r}")
    path = _root(catalog) / "retention" / "plans" / f"{plan_id}.json"
    if not path.is_file():
        raise RetentionError(f"计划不存在：{plan_id}")
    data = _read_json(path)
    if data.get("plan_hash") != canonical_digest({k: v for k, v in data.items() if k != "plan_hash"}):
        raise RetentionError(f"计划 {plan_id} 的 hash 不匹配（文件被改）")
    return data


# --------------------------------------------------------------------------- #
# §6.3 SUPER 签发
# --------------------------------------------------------------------------- #
def _public_fingerprint(public_key: Any) -> str:
    """签发人公钥指纹：Ed25519 原始 32 字节的 sha256（小写 hex）。

    不用 PEM 文本做指纹：PEM 的换行/行宽差异会改变字节，原始公钥才是身份。
    """
    raw = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    return hashlib.sha256(raw).hexdigest()


def _dual_signature_enabled(explicit: bool | None = None) -> bool:
    """双人签名开关是否开启（显式参数优先，其次环境变量，默认关闭）。"""
    if explicit is not None:
        return bool(explicit)
    raw = str(os.environ.get(DUAL_SIGNATURE_ENV, "")).strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _approval_signing_payload(body: Mapping[str, Any]) -> bytes:
    """签名覆盖的字节：除两把签名、``approval_hash`` 与落地路径外的全部字段。

    双人签名开启时 ``cosigner_fingerprint``/``cosigner_key_version`` 也在字节里，
    所以第二签名覆盖的是「同一份审批内容」——两把签名互相绑定，任一方改字段
    都会让两把签名一起失效。单签名审批没有这两个键，字节与旧实现逐字节一致。
    """
    return canonical_bytes(
        {
            key: value
            for key, value in body.items()
            if key
            not in ("signature", "cosigner_signature", "approval_hash", "approval_path")
        }
    )


def _decode_signature(signature: Any, *, who: str, reason: str) -> bytes:
    """解 base64 签名；不是合法 base64 时按 ``reason`` 拒绝。"""
    try:
        return base64.b64decode(str(signature), validate=True)
    except Exception as exc:  # noqa: BLE001 - 任何解码错误都是同一类拒绝
        raise ApiError(
            "auth.forbidden", f"{who}签名不是合法 base64，{reason}：{exc}"
        ) from exc


def _record_approval_pg(dsn: str, body: Mapping[str, Any], *, approved_at: datetime) -> None:
    """把审批登记进 PG 台账 ``public.dfc_backup_retention_approval``（文件仍是权威）。"""
    import psycopg

    try:
        with psycopg.connect(dsn, connect_timeout=5, autocommit=True) as conn:
            conn.execute(
                """
                INSERT INTO public.dfc_backup_retention_approval (
                    approval_id, plan_id, plan_hash, catalog_fingerprint, approver,
                    superuser, note, approved_at, signer_algorithm, signer_key_version,
                    signer_fingerprint, signature,
                    cosigner_fingerprint, cosigner_signature, cosigner_key_version
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (approval_id) DO UPDATE SET
                    plan_id = EXCLUDED.plan_id,
                    plan_hash = EXCLUDED.plan_hash,
                    catalog_fingerprint = EXCLUDED.catalog_fingerprint,
                    approver = EXCLUDED.approver,
                    superuser = EXCLUDED.superuser,
                    note = EXCLUDED.note,
                    approved_at = EXCLUDED.approved_at,
                    signer_algorithm = EXCLUDED.signer_algorithm,
                    signer_key_version = EXCLUDED.signer_key_version,
                    signer_fingerprint = EXCLUDED.signer_fingerprint,
                    signature = EXCLUDED.signature,
                    cosigner_fingerprint = EXCLUDED.cosigner_fingerprint,
                    cosigner_signature = EXCLUDED.cosigner_signature,
                    cosigner_key_version = EXCLUDED.cosigner_key_version,
                    recorded_at = now()
                """,
                (
                    body["approval_id"],
                    body["plan_id"],
                    body["plan_hash"],
                    body["fingerprint"],
                    body["approver"],
                    True,
                    body["note"],
                    approved_at,
                    body["signer_algorithm"],
                    body["signer_key_version"],
                    body["signer_fingerprint"],
                    body["signature"],
                    # 单签名审批这三项为 None；列可空，台账不强制双人。
                    body.get("cosigner_fingerprint"),
                    body.get("cosigner_signature"),
                    body.get("cosigner_key_version"),
                ),
            )
    except psycopg.Error as exc:
        raise ApiError(
            "common.unavailable",
            f"审批台账写入失败（审批文件已落盘，执行前仍会复核签名）：{exc}",
        ) from exc


def approve(
    catalog: Catalog,
    plan_id: str,
    *,
    approver: str,
    superuser: bool,
    note: str = "",
    signature: str | None = None,
    key_version: str = APPROVAL_KEY_VERSION,
    cosigner_signature: str | None = None,
    cosigner_key_version: str = COSIGNER_KEY_VERSION,
    require_dual_signature: bool | None = None,
    dsn: str | None = None,
    approved_at: datetime | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """SUPER 签发：审批绑定计划 hash、带 Ed25519 签名与签发人指纹。

    签名口径（复用 catalog 已有的 Ed25519 能力，不引入 PKI）：
    - ``signature`` 为空：用 catalog 本地签发密钥 ``keys/<key_version>.key`` 自签；
    - 给了 ``signature``：按 catalog 保留的公钥 ``keys/<key_version>.pub`` 验签
      后才落盘，因此私钥可以离线保管、catalog 只留公钥；离线签发方用
      ``approved_at`` 固定审批时间，使签名载荷可复现；
    - 两条路径都记录 ``signer_fingerprint``（公钥原始 32 字节的 sha256），
      ``execute`` 前由 :func:`verify_approval` 复核指纹与签名。

    双人签名（可选，默认关闭；依据见模块 docstring 与设计 §6.3）：
    - ``require_dual_signature`` 为 None 时看环境变量 ``DFC_RETENTION_DUAL_SIGNATURE``；
    - 开启后必须给 ``cosigner_signature``（第二把公钥 ``keys/<cosigner_key_version>.pub``
      对同一份审批内容的签名），且两把公钥指纹必须不同；缺第二签名或同钥双签
      一律拒绝登记，台账与文件都不会写入；
    - 第二签名只接受**外部**签名：本函数不会替第二签发人签名（否则等于同一操作
      者签两次，双人签名名存实亡）。会签方需要覆盖的字段见
      :func:`_approval_signing_payload`，可用 ``dfc-backup retention approve`` 落盘
      后 ``approval_hash`` 之外的全部内容复现；
    - 关闭时行为与单签名实现一致：``cosigner_*`` 字段不出现，签名字节不变。
    """
    if not approver:
        raise RetentionError("签发人不能为空（§6.3 要求可追溯）")
    if superuser is not True:
        raise ApiError("auth.forbidden", "retention 删除必须由 SUPERUSER 签发（当前不是 SUPER）")
    dual = _dual_signature_enabled(require_dual_signature)
    if not dual and (cosigner_signature or cosigner_key_version != COSIGNER_KEY_VERSION):
        raise RetentionError(
            "双人签名开关未开启（环境变量 "
            f"{DUAL_SIGNATURE_ENV}=1 或 require_dual_signature=True 才开启），"
            "却给了第二签发人参数；请打开开关，或去掉 cosigner_* 参数走单签名"
        )
    if dual and not str(cosigner_signature or "").strip():
        # 先拒后算：开关打开时第二签名必须是外部给的，本工具不代签，也不先建密钥
        raise ApiError(
            "auth.forbidden",
            f"双人签名已开启（{DUAL_SIGNATURE_ENV}），但审批缺少第二签名 "
            "cosigner_signature：第二签发人必须在自己的环境里对审批内容签名，"
            "本工具不会代签，拒绝登记",
        )
    if dual and not str(cosigner_key_version or "").strip():
        raise RetentionError("双人签名要求给出第二签发人密钥版本 cosigner_key_version")
    doc = load_plan(catalog, plan_id)
    current = fingerprint(catalog)
    if current["hash"] != doc.get("fingerprint"):
        raise ApiError(
            "common.version_conflict",
            "catalog 在 dry-run 之后已变化，批准失效：请重新 dry-run",
            data={"expected": doc.get("fingerprint"), "current": current["hash"]},
        )
    moment = _now(approved_at if approved_at is not None else now)
    approval_id = APPROVAL_PREFIX + canonical_digest(
        {"plan_hash": doc["plan_hash"], "approver": approver}
    )[:12]
    body: dict[str, Any] = {
        "approval_id": approval_id,
        "plan_id": plan_id,
        "plan_hash": doc["plan_hash"],
        "fingerprint": current["hash"],
        "approver": approver,
        "superuser": True,
        "note": note,
        "approved_at": _fmt(moment),
        "signer_algorithm": SIGNATURE_ALGORITHM,
        "signer_key_version": key_version,
    }
    # 先解析签发人公钥（外部签名走已保留的公钥，自签走本地密钥），再解析会签
    # 公钥：两把公钥的指纹都要进签名载荷，所以必须在签名之前定下来。
    signer_key: Ed25519PrivateKey | None = None
    if signature:
        signer_public = catalog._load_public_key(key_version)
    else:
        signer_key = catalog._load_or_create_signer(key_version)
        signer_public = signer_key.public_key()
    signer_fingerprint = _public_fingerprint(signer_public)
    body["signer_fingerprint"] = signer_fingerprint

    cosigner_public = None
    if dual:
        try:
            cosigner_public = catalog._load_public_key(cosigner_key_version)
        except CatalogManifestError as exc:
            raise ApiError(
                "auth.forbidden",
                f"第二签发公钥 keys/{cosigner_key_version}.pub 不可用：{exc}，"
                "双人签名要求会签方公钥已在 catalog 中，拒绝登记",
            ) from exc
        cosigner_fingerprint = _public_fingerprint(cosigner_public)
        if cosigner_fingerprint == signer_fingerprint:
            raise ApiError(
                "auth.forbidden",
                "双人签名要求两把不同公钥，但签发人与会签人指纹相同"
                f"（{cosigner_fingerprint}；cosigner_key_version={cosigner_key_version}"
                f" / signer_key_version={key_version} 是否指向同一个密钥？），拒绝登记",
            )
        body["cosigner_key_version"] = cosigner_key_version
        body["cosigner_fingerprint"] = cosigner_fingerprint

    # 两把签名覆盖同一份 payload（此时 cosigner_* 已定型、签名尚未写入）。
    payload = _approval_signing_payload(body)
    if signature:
        raw = _decode_signature(str(signature), who="审批", reason="拒绝登记")
        try:
            signer_public.verify(raw, payload)
        except InvalidSignature as exc:
            raise ApiError(
                "auth.forbidden",
                "审批签名校验失败（私钥与 catalog 公钥不匹配或内容已被改动），拒绝登记",
            ) from exc
        body["signature"] = str(signature)
    else:
        assert signer_key is not None  # 上面的分支已保证
        body["signature"] = base64.b64encode(signer_key.sign(payload)).decode("ascii")
    if dual:
        assert cosigner_public is not None
        raw_cosign = _decode_signature(
            str(cosigner_signature), who="第二签发人（会签）", reason="拒绝登记"
        )
        try:
            cosigner_public.verify(raw_cosign, payload)
        except InvalidSignature as exc:
            raise ApiError(
                "auth.forbidden",
                "第二签名校验失败（会签私钥与会签公钥不匹配、内容已被改动，"
                "或会签方覆盖的审批内容与本审批不一致），拒绝登记",
            ) from exc
        body["cosigner_signature"] = str(cosigner_signature)
    body["approval_hash"] = canonical_digest(body)
    path = _root(catalog) / "retention" / "approvals" / f"{approval_id}.json"
    _atomic_write(path, canonical_bytes(body) + b"\n")
    if dsn:
        _record_approval_pg(dsn, body, approved_at=moment)
    event: dict[str, Any] = {
        "action": "retention.approve",
        "plan_id": plan_id,
        "plan_hash": doc["plan_hash"],
        "approval_id": approval_id,
        "approver": approver,
        "signer_fingerprint": body["signer_fingerprint"],
        "signer_key_version": key_version,
    }
    if dual:
        event["cosigner_fingerprint"] = body["cosigner_fingerprint"]
        event["cosigner_key_version"] = cosigner_key_version
    _audit(catalog, event)
    body["approval_path"] = str(path)
    return body


def verify_approval(catalog: Catalog, approval: Mapping[str, Any]) -> None:
    """复核审批的 Ed25519 签名与签发人指纹；任何缺失/不符都直接拒绝执行。

    双人签名（可选）：审批文件里只要有第二签发人证据（``cosigner_*`` 任一字段），
    就必须整套自洽——两把公钥指纹不同、两把签名都验得过；开关当前开启
    （``DFC_RETENTION_DUAL_SIGNATURE=1``）而审批没有第二签名时也拒绝执行。
    **已记录的双人证据不受开关状态影响**：关掉开关不会让历史双人审批变成单签
    可执行，否则加一次签名、执行前关开关就成了绕过手段。
    """
    approval_id = str(approval.get("approval_id") or "?")
    algorithm = str(approval.get("signer_algorithm") or "")
    if algorithm != SIGNATURE_ALGORITHM:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的签名算法不受支持：{algorithm!r}（只接受 {SIGNATURE_ALGORITHM}）",
        )
    recorded = str(approval.get("signer_fingerprint") or "")
    if not _FINGERPRINT_RE.match(recorded):
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 缺少合法的签发人指纹 signer_fingerprint={recorded!r}，拒绝执行",
        )
    signature = str(approval.get("signature") or "")
    if not signature:
        raise ApiError("auth.forbidden", f"审批 {approval_id} 缺少 Ed25519 签名，拒绝执行")
    key_version = str(approval.get("signer_key_version") or APPROVAL_KEY_VERSION)
    try:
        public_key = catalog._load_public_key(key_version)
    except CatalogManifestError as exc:
        raise ApiError(
            "auth.forbidden", f"审批 {approval_id} 的签发公钥不可用：{exc}，拒绝执行"
        ) from exc
    actual = _public_fingerprint(public_key)
    if actual != recorded:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的签发人指纹与 catalog 公钥不符"
            f"（记录 {recorded} / 实际 {actual}），拒绝执行",
        )
    payload = _approval_signing_payload(approval)
    raw = _decode_signature(signature, who=f"审批 {approval_id} 的", reason="拒绝执行")
    try:
        public_key.verify(raw, payload)
    except InvalidSignature as exc:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的签名校验失败（内容被改或私钥不匹配），拒绝执行",
        ) from exc

    # ---- 双人签名 -------------------------------------------------------- #
    recorded_cosigner = str(approval.get("cosigner_fingerprint") or "")
    cosignature = str(approval.get("cosigner_signature") or "")
    if not recorded_cosigner and not cosignature:
        if _dual_signature_enabled():
            raise ApiError(
                "auth.forbidden",
                f"审批 {approval_id} 只有单人签名，但双人签名开关已开启"
                f"（{DUAL_SIGNATURE_ENV}）：重新签发并补第二签名后才可执行，拒绝执行",
            )
        return
    if not _FINGERPRINT_RE.match(recorded_cosigner):
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 带了第二签名但缺少合法的会签人指纹"
            f" cosigner_fingerprint={recorded_cosigner!r}，拒绝执行",
        )
    if not cosignature:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 有会签人指纹 cosigner_fingerprint 但缺少第二签名，拒绝执行",
        )
    if recorded_cosigner == recorded:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的两把公钥指纹相同（{recorded}），"
            "不是双人签名（同一把公钥签两次），拒绝执行",
        )
    cosigner_key_version = str(
        approval.get("cosigner_key_version") or COSIGNER_KEY_VERSION
    )
    try:
        cosigner_public = catalog._load_public_key(cosigner_key_version)
    except CatalogManifestError as exc:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的会签公钥 keys/{cosigner_key_version}.pub 不可用："
            f"{exc}，拒绝执行",
        ) from exc
    actual_cosigner = _public_fingerprint(cosigner_public)
    if actual_cosigner != recorded_cosigner:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的会签人指纹与 catalog 公钥不符"
            f"（记录 {recorded_cosigner} / 实际 {actual_cosigner}），拒绝执行",
        )
    raw_cosign = _decode_signature(
        cosignature, who=f"审批 {approval_id} 的第二签名", reason="拒绝执行"
    )
    try:
        cosigner_public.verify(raw_cosign, payload)
    except InvalidSignature as exc:
        raise ApiError(
            "auth.forbidden",
            f"审批 {approval_id} 的第二签名校验失败（内容被改或会签私钥不匹配），拒绝执行",
        ) from exc


def load_approval(catalog: Catalog, approval_id: str) -> dict[str, Any]:
    if not approval_id.startswith(APPROVAL_PREFIX) or "/" in approval_id or "\\" in approval_id:
        raise RetentionError(f"非法 approval_id：{approval_id!r}")
    path = _root(catalog) / "retention" / "approvals" / f"{approval_id}.json"
    if not path.is_file():
        raise RetentionError(f"审批不存在：{approval_id}")
    data = _read_json(path)
    if data.get("approval_hash") != canonical_digest(
        {k: v for k, v in data.items() if k != "approval_hash"}
    ):
        raise RetentionError(f"审批 {approval_id} 的 hash 不匹配（文件被改）")
    return data


# --------------------------------------------------------------------------- #
# §6.3 执行/复核
# --------------------------------------------------------------------------- #
@dataclass
class CatalogLock:
    """catalog 清理锁句柄。

    ``kind="pg_advisory"`` 覆盖整个 PostgreSQL 集群（跨进程、跨主机）；
    ``kind="local_file"`` 是未提供 ``dsn`` 时的单机兜底（只对同一台主机有效）。
    """

    kind: str
    scope: str
    key: str | None = None
    path: Path | None = None
    connection: Any = None
    backend_pid: int | None = None

    def describe(self) -> dict[str, Any]:
        """写进执行记录的锁证据（不含连接对象，可直接 canonical 序列化）。"""
        return {
            "kind": self.kind,
            "scope": self.scope,
            "key": self.key,
            "backend_pid": self.backend_pid,
        }


def _advisory_lock_parts(key: int) -> tuple[int, int]:
    """单个 int8 advisory key 在 ``pg_locks`` 里的 (classid, objid) 拆分。"""
    return (key >> 32) & 0xFFFFFFFF, key & 0xFFFFFFFF


def _pg_lock_holders(conn: Any, key: int) -> list[dict[str, Any]]:
    """列出当前持有该 advisory lock 的会话（只用于错误证据，取不到就返回空）。"""
    classid, objid = _advisory_lock_parts(key)
    try:
        rows = conn.execute(
            "SELECT l.pid, a.application_name, a.state, a.query_start"
            " FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid"
            " WHERE l.locktype = 'advisory' AND l.granted"
            " AND l.classid = %s AND l.objid = %s AND l.objsubid = 1",
            (classid, objid),
        ).fetchall()
    except Exception:  # noqa: BLE001 - 证据采集失败不影响拒绝语义
        return []
    return [
        {
            "pid": row[0],
            "application_name": row[1],
            "state": row[2],
            "query_start": _fmt(row[3]) if row[3] is not None else None,
        }
        for row in rows
    ]


def _acquire_pg_advisory_lock(dsn: str, *, actor: str) -> CatalogLock:
    """跨机独占：``pg_try_advisory_lock``（会话级，不阻塞、抢不到即拒绝）。"""
    import psycopg

    try:
        conn = psycopg.connect(dsn, connect_timeout=5)
    except Exception as exc:  # noqa: BLE001 - 连不上就 fail closed，不退回本地锁
        raise ApiError(
            "common.unavailable",
            f"无法连接 PostgreSQL 申请 catalog 清理锁，拒绝执行：{exc}",
        ) from exc
    backend_pid: int | None = None
    try:
        conn.autocommit = True
        granted = conn.execute(
            "SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)
        ).fetchone()
        if not granted or granted[0] is not True:
            holders = _pg_lock_holders(conn, ADVISORY_LOCK_KEY)
            raise ApiError(
                "common.version_conflict",
                "catalog 正被其它进程/主机使用（PG advisory lock 已被占用），拒绝并发删除",
                data={
                    "lock": {
                        "kind": "pg_advisory",
                        "scope": "cluster",
                        "key": str(ADVISORY_LOCK_KEY),
                        "actor": actor,
                        "holders": holders,
                    }
                },
            )
        backend_pid = int(conn.execute("SELECT pg_backend_pid()").fetchone()[0])
    except BaseException:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        raise
    return CatalogLock(
        kind="pg_advisory",
        scope="cluster",
        key=str(ADVISORY_LOCK_KEY),
        connection=conn,
        backend_pid=backend_pid,
    )


def _acquire_lock(
    catalog: Catalog, *, actor: str, dsn: str | None = None
) -> CatalogLock | Path:
    """拿 catalog 清理锁：给了 ``dsn`` 用 PG advisory lock，否则退回本地 ``O_EXCL``。"""
    if dsn:
        return _acquire_pg_advisory_lock(dsn, actor=actor)
    lock = _root(catalog) / "retention" / "lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    try:
        handle = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        try:
            info = _read_json(lock)
        except Exception:  # noqa: BLE001
            info = {}
        raise ApiError(
            "common.version_conflict",
            "catalog 正被备份/演练/restore/retention 使用（锁存在），拒绝并发删除",
            data={"lock": info},
        )
    with os.fdopen(handle, "w", encoding="utf-8") as stream:
        stream.write(json.dumps({"actor": actor, "pid": os.getpid(), "at": _fmt(timeutil.utcnow())}))
        stream.flush()
        os.fsync(stream.fileno())
    return lock


def _release_lock(lock: CatalogLock | Path) -> None:
    if isinstance(lock, CatalogLock):
        if lock.kind == "pg_advisory":
            conn = lock.connection
            if conn is not None:
                try:
                    conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
                except Exception:  # noqa: BLE001 - 连接已断时 PG 随会话结束释放锁
                    pass
                finally:
                    try:
                        conn.close()
                    except Exception:  # noqa: BLE001
                        pass
            return
        if lock.path is not None:
            try:
                lock.path.unlink()
            except FileNotFoundError:
                pass
        return
    try:
        lock.unlink()
    except FileNotFoundError:
        pass


def _resolve_path(ref: str, object_root: Path, catalog_root: Path) -> Path:
    raw = Path(ref)
    base = object_root if object_root else catalog_root
    target = raw if raw.is_absolute() else base / raw
    resolved = target.resolve()
    allowed = [catalog_root.resolve()]
    if object_root:
        allowed.append(object_root.resolve())
    if not any(resolved == root or root in resolved.parents for root in allowed):
        raise RetentionError(f"拒绝删除 catalog/object_root 之外的路径：{resolved}")
    return resolved


def execute(
    catalog: Catalog,
    plan_id: str,
    *,
    approval_id: str,
    executor: str,
    reviewer: str,
    object_root: Path | None = None,
    dsn: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """按批准的计划做对象级物理删除；失败即 unknown，不静默修 catalog。

    ``dsn`` 决定 catalog 清理锁的作用域：给了 DSN 走 PG advisory lock（跨机
    唯一）；不给则退回本地 ``O_EXCL`` 文件锁（只在同一台主机内互斥），执行记录
    里的 ``lock.scope`` 会如实标成 ``host``。
    """
    if not executor or not reviewer:
        raise RetentionError("执行者与复核者都必须署名（两者都不能为空）")
    if len({executor, reviewer}) < 2:
        raise RetentionError("执行者与复核者必须是不同的人（§6.3 四眼原则）")
    doc = load_plan(catalog, plan_id)
    approval = load_approval(catalog, approval_id)
    if approval.get("plan_hash") != doc.get("plan_hash"):
        raise ApiError("common.version_conflict", "审批与计划 hash 不一致，拒绝执行")
    if approval.get("superuser") is not True:
        raise ApiError("auth.forbidden", "审批没有 SUPER 签发证据，拒绝执行")
    verify_approval(catalog, approval)
    approver = str(approval.get("approver") or "")
    if approver in (executor, reviewer):
        raise RetentionError("签发者不得兼任执行者或复核者（§6.3 职责分离）")
    current = fingerprint(catalog)
    if current["hash"] != doc.get("fingerprint"):
        raise ApiError(
            "common.version_conflict",
            "catalog 在执行前已变化（CAS 失败）：批准失效，请重新 dry-run 并签发",
            data={"expected": doc.get("fingerprint"), "current": current["hash"]},
        )

    moment = _now(now)
    catalog_root = _root(catalog)
    root_arg = object_root
    if not root_arg and doc.get("object_root"):
        root_arg = Path(str(doc["object_root"]))
    plan_objects = [item for item in doc.get("objects") or [] if isinstance(item, Mapping)]
    # 「保留下来的代」的共享引用在**取锁并复核之后**才算（审计 SYS10）：
    # 账本可能在取锁前被其它进程改成「已有代引用该对象」，锁外算出的结论会过期。
    candidate_ids = {row["generation_id"] for row in doc.get("candidates") or []}

    lock = _acquire_lock(catalog, actor=executor, dsn=dsn)
    lock_info = lock.describe() if isinstance(lock, CatalogLock) else {
        "kind": "local_file",
        "scope": "host",
        "key": None,
        "backend_pid": None,
    }
    execution_id = EXECUTION_PREFIX + canonical_digest(
        {"plan": plan_id, "at": _fmt(moment), "executor": executor}
    )[:12]
    results: list[dict[str, Any]] = []
    try:
        # 锁内复核（§6.3 :509「执行前取得…锁，重新核 generation/manifest/hash」）：
        # 跨机时两个批次可能都通过了取锁前的 CAS（一方在另一方删除前读到旧指纹），
        # 拿到锁后再比一次，晚到的那批直接作废，不会二次删同一个 generations。
        locked = fingerprint(catalog)
        if locked["hash"] != doc.get("fingerprint"):
            raise ApiError(
                "common.version_conflict",
                "catalog 在等待清理锁期间已变化（锁内复核失败）：本批次作废，请重新 dry-run 并签发",
                data={"expected": doc.get("fingerprint"), "current": locked["hash"]},
            )
        # 锁内重算共享引用（不信任计划里的旧结论），键按解析后的真实路径（审计 SYS10）
        keep: dict[str, int] = {}
        for item in catalog.list_generations():
            other_id = str(item.get("generation_id") or "")
            if other_id in candidate_ids:
                continue
            for kept_entry in _entries(catalog, other_id):
                shared_key = _object_key(kept_entry, object_root=root_arg, catalog_root=catalog_root)
                keep[shared_key] = keep.get(shared_key, 0) + 1
        for row in doc.get("candidates") or []:
            generation_id = str(row.get("generation_id") or "")
            entry_result: dict[str, Any] = {"generation_id": generation_id, "objects": [], "state": "pending"}
            try:
                if generation_id == str((catalog.head() or {}).get("generation_id") or ""):
                    raise RetentionError("执行时该代已成为 HEAD，拒绝删除")
                held = catalog.holders(generation_id)
                if held:
                    raise RetentionError(f"执行时仍有引用持有（{len(held)} 个），拒绝删除")
                state = catalog.state(generation_id)
                if state.get("state") != "released":
                    raise RetentionError(f"执行时 state={state.get('state')}，已不是 released")
                entries = _entries(catalog, generation_id)
                failed = False
                for entry in entries:
                    key = _object_key(entry, object_root=root_arg, catalog_root=catalog_root)
                    if keep.get(key, 0) > 0:
                        entry_result["objects"].append({"key": key, "action": "kept_shared"})
                        continue
                    target = _resolve_path(str(entry.get("ref") or ""), root_arg or catalog_root, catalog_root)
                    if target.is_dir():
                        raise RetentionError(f"对象路径是目录，拒绝删除：{target}")
                    if target.exists():
                        expected_sha = str(entry.get("sha256") or "")
                        actual = hashlib.sha256(target.read_bytes()).hexdigest()
                        if expected_sha and actual != expected_sha:
                            raise RetentionError(f"对象字节与 manifest 不符，拒绝删除：{key}")
                        os.chmod(target, 0o644)
                        target.unlink()
                    if target.exists():
                        raise RetentionError(f"删除后仍可回读：{target}")
                    entry_result["objects"].append({"key": key, "action": "deleted", "path": str(target)})
            except Exception as exc:  # noqa: BLE001 - 单项失败不静默通过
                entry_result["state"] = "retention_unknown"
                entry_result["error"] = f"{type(exc).__name__}: {exc}"
                failed = True
                # 保留 manifest，写回 unknown 标记，绝不推进 usable/HEAD
                try:
                    current_state = catalog.state(generation_id)
                    current_state.update(
                        {
                            "state": "retention_unknown",
                            "usable": False,
                            "retention_unknown_at": _fmt(moment),
                            "retention_error": entry_result["error"],
                            "retention_execution_id": execution_id,
                        }
                    )
                    catalog._write_state(generation_id, current_state)
                except Exception:  # noqa: BLE001 - 状态也写不进时仍继续记录
                    pass
                results.append(entry_result)
                continue
            if failed:
                results.append(entry_result)
                continue
            # 全部对象已删除且回读确认：移除 manifest/state/refs
            for path in (
                catalog.manifest_path(generation_id),
                catalog.state_path(generation_id),
            ):
                if path.exists():
                    os.chmod(path, 0o644)
                    path.unlink()
            refs_dir = catalog.refs_dir / generation_id
            if refs_dir.is_dir():
                for child in refs_dir.iterdir():
                    child.unlink()
                refs_dir.rmdir()
            entry_result["state"] = "deleted"
            results.append(entry_result)
        body: dict[str, Any] = {
            "execution_id": execution_id,
            "plan_id": plan_id,
            "plan_hash": doc.get("plan_hash"),
            "approval_id": approval_id,
            "approver": approver,
            "executor": executor,
            "reviewer": reviewer,
            "executed_at": _fmt(moment),
            "dry_run": False,
            "lock": lock_info,
            "results": results,
            "summary": {
                "deleted": sum(1 for item in results if item.get("state") == "deleted"),
                "unknown": sum(1 for item in results if item.get("state") == "retention_unknown"),
            },
        }
        body["execution_hash"] = canonical_digest(body)
        path = catalog_root / "retention" / "executions" / f"{execution_id}.json"
        _atomic_write(path, canonical_bytes(body) + b"\n")
        _audit(
            catalog,
            {
                "action": "retention.execute",
                "plan_id": plan_id,
                "execution_id": execution_id,
                "executor": executor,
                "reviewer": reviewer,
                "summary": body["summary"],
            },
        )
        _audit(
            catalog,
            {
                "action": "retention.review",
                "plan_id": plan_id,
                "execution_id": execution_id,
                "reviewer": reviewer,
                "summary": body["summary"],
            },
        )
    finally:
        _release_lock(lock)

    body["execution_path"] = str(path)
    return body


# --------------------------------------------------------------------------- #
# §6.4 fence / reopen
# --------------------------------------------------------------------------- #
def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":  # Windows：OpenProcess + GetExitCodeProcess
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return True  # 拿不到退出码时保守地当活着
            return code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _journal_head(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise RetentionError(f"独立 journal head 不存在：{path}（没有可信 head 不得 fence/reopen）")
    data = _read_json(path)
    if not isinstance(data, Mapping):
        raise RetentionError("journal head 不是对象")
    record_hash = str(data.get("record_hash") or "")
    sequence = data.get("sequence")
    if not record_hash or not isinstance(sequence, int):
        raise RetentionError("journal head 缺 record_hash/sequence，不能作为可信 head")
    return {"path": str(path), "sequence": sequence, "record_hash": record_hash}


def fence(
    catalog: Catalog,
    *,
    journal_head_path: Path,
    old_pids: Sequence[int],
    host_isolated: bool,
    credentials_revoked: bool,
    broker_writes_blocked: bool,
    authorized_by: str,
    note: str = "",
    now: datetime | None = None,
) -> dict[str, Any]:
    """新版 §6.4 门禁：旧 writer 未证死、宿主未隔离等任何一项为假都拒绝。"""
    if not authorized_by:
        raise RetentionError("fence 必须署名授权者")
    for name, value in (
        ("host_isolated", host_isolated),
        ("credentials_revoked", credentials_revoked),
        ("broker_writes_blocked", broker_writes_blocked),
    ):
        if value is not True:
            raise RetentionError(f"fence 证据不足：{name} 必须为真（不接受仅 PG 不可达）")
    if not old_pids:
        raise RetentionError("fence 至少要给出一个旧 writer pid（并用进程退出证据证明）")
    alive = [pid for pid in old_pids if _pid_alive(int(pid))]
    if alive:
        raise RetentionError(f"旧 writer 仍存活：{alive}，先退出再 fence")
    head = _journal_head(journal_head_path)
    catalog_head = catalog.head() or {}
    moment = _now(now)
    fence_id = FENCE_PREFIX + canonical_digest({"head": head, "at": _fmt(moment)})[:12]
    body: dict[str, Any] = {
        "fence_id": fence_id,
        "fenced_at": _fmt(moment),
        "journal_head": head,
        "catalog_head": catalog_head,
        "old_pids": [int(pid) for pid in old_pids],
        "host_isolated": True,
        "credentials_revoked": True,
        "broker_writes_blocked": True,
        "authorized_by": authorized_by,
        "note": note,
        "reopened_at": "",
    }
    body["fence_hash"] = canonical_digest(body)
    path = _root(catalog) / "fence" / f"{fence_id}.json"
    _atomic_write(path, canonical_bytes(body) + b"\n")
    _audit(catalog, {"action": "backup.fence", "fence_id": fence_id, "journal_head": head, "authorized_by": authorized_by})
    body["fence_path"] = str(path)
    return body


def reopen(
    catalog: Catalog,
    fence_id: str,
    *,
    journal_head_path: Path,
    authorized_by: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """恢复后重开：journal head 未变化才允许把 released HEAD 重新打开。"""
    if not authorized_by:
        raise RetentionError("重开必须署名授权者")
    if not fence_id.startswith(FENCE_PREFIX) or "/" in fence_id or "\\" in fence_id:
        raise RetentionError(f"非法 fence_id：{fence_id!r}")
    path = _root(catalog) / "fence" / f"{fence_id}.json"
    if not path.is_file():
        raise RetentionError(f"没有 fence 记录，拒绝重开：{fence_id}")
    record = _read_json(path)
    if record.get("reopened_at"):
        raise RetentionError(f"该 fence 已重开过（{record.get('reopened_by')} @ {record.get('reopened_at')}），拒绝二次重开")
    current = _journal_head(journal_head_path)
    expected = record.get("journal_head") or {}
    if current["record_hash"] != expected.get("record_hash") or current["sequence"] != expected.get("sequence"):
        raise ApiError(
            "common.version_conflict",
            "journal head 在 fence 之后变化（可能旧 writer 又写了），拒绝重开；请重新 fence",
            data={"expected": expected, "current": current},
        )
    head = catalog.head() or {}
    generation_id = str(head.get("generation_id") or "")
    if not generation_id:
        raise RetentionError("catalog 没有 HEAD，无法重开")
    if catalog.state(generation_id).get("state") == "released":
        promoted = catalog.reopen_head(generation_id)
    else:
        # 恢复后必须重新证明 HEAD 的每个副本仍可回读，再原子推进（幂等）。
        verdict = catalog.verify_generation(generation_id)
        if not verdict.get("usable"):
            raise ApiError(
                "common.version_conflict",
                f"HEAD {generation_id} 回读校验不通过，不能开放：{verdict.get('problems')}",
            )
        promoted = catalog.promote(generation_id)
    record.update({"reopened_at": _fmt(_now(now)), "reopened_by": authorized_by, "reopen_head": promoted})
    record["fence_hash"] = canonical_digest({k: v for k, v in record.items() if k != "fence_hash"})
    _atomic_write(path, canonical_bytes(record) + b"\n")
    _audit(catalog, {"action": "backup.reopen", "fence_id": fence_id, "generation_id": generation_id, "authorized_by": authorized_by})
    return record


# --------------------------------------------------------------------------- #
# CLI 辅助
# --------------------------------------------------------------------------- #
def open_or_raise(root: Path | str | None) -> Catalog:
    catalog = open_catalog(root)
    if catalog is None:
        raise RetentionError("未配置备份 catalog：请给 --catalog-dir 或设置 DFC_BACKUP_CATALOG_DIR")
    return catalog


def superuser_check(dsn: str) -> bool:
    """用独立的 PG 连接判断当前用户是否 SUPERUSER（CLI 用；不连就不签发）。"""
    import psycopg

    with psycopg.connect(dsn, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
            row = cur.fetchone()
    return bool(row and row[0])


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)
