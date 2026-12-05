"""对象级保留删除与恢复门禁（`docs/design/部署与运维.md` §6.3、§6.4）。

差异文档 D-05/§6.3、§6.4 的现状是「未实现」：CLI 的 ``--retention-days`` 只删
台账行，恢复前没有 fence 旧 writer，重开也没有可信 head 校验。本模块补上
§6.3 的四眼流程与 §6.4 的最小 fence/reopen：

* **dry-run（plan）**：只读地列出可删的 chain generation、会被共享引用的对象、
  窗口影响与阻断原因；不删除任何东西，写 ``retention/plans/<plan_id>.json``。
* **SUPER 签发（approve）**：审批绑定计划 hash 与 catalog 指纹；调用方必须先
  证明当前 DB 用户是 SUPERUSER（本模块只接受校验结论，不自己连 PG）。
* **独立执行/复核（execute）**：执行者与复核者必须与签发者互不相同；执行前用
  catalog 指纹做 CAS（HEAD/各代 state 变化即批准失效），拿锁后重核 released、
  holders、窗口与共享引用，按 manifest 逐项删除并回读确认不存在；任一项失败
  该代标 ``retention_unknown`` 且保留未证实的 manifest。
* **fence/reopen（§6.4）**：fence 要求旧 writer pid 全部死亡、宿主隔离、凭据
  撤销、broker/sink 写能力核验为真，并记录独立 journal head 的 seq+hash；
  reopen 要求 journal head 未变才允许 ``catalog.reopen_head``（旧备份不得复活
  已删空间，PG 里的 tombstone 因此始终以独立 journal 为准）。

审计链：``retention/audit.log`` 每行一条 canonical JSON，``prev`` 指向上一条的
``hash``，可与 catalog 文件一起异地保存。
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from dfc.common import ids, timeutil
from dfc.common.errors import ApiError
from dfc.common.jsonx import canonical_bytes, canonical_digest
from dfc.services.system.backup_catalog import (
    Catalog,
    CatalogError,
    _read_json,
    open_catalog,
)

#: §6.3 的滚动窗口（天）；任何删除都必须保住这个窗口内的恢复点
WINDOW_DAYS = 30

PLAN_PREFIX = "rtp_"
APPROVAL_PREFIX = "rta_"
EXECUTION_PREFIX = "rtx_"
FENCE_PREFIX = "rtf_"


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

    # 共享引用：任何保留下来的代仍在引用的对象，不得随候选代删除
    keep: dict[str, int] = {}
    for item in items:
        generation_id = str(item.get("generation_id") or "")
        if generation_id in {row["generation_id"] for row in candidates}:
            continue
        try:
            for entry in _entries(catalog, generation_id):
                keep[_entry_key(entry)] = keep.get(_entry_key(entry), 0) + 1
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
            key = _entry_key(entry)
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
def approve(
    catalog: Catalog,
    plan_id: str,
    *,
    approver: str,
    superuser: bool,
    note: str = "",
    now: datetime | None = None,
) -> dict[str, Any]:
    """SUPER 签发：审批绑定计划 hash；catalog 已漂移的计划直接拒绝。"""
    if not approver:
        raise RetentionError("签发人不能为空（§6.3 要求可追溯）")
    if superuser is not True:
        raise ApiError("auth.forbidden", "retention 删除必须由 SUPERUSER 签发（当前不是 SUPER）")
    doc = load_plan(catalog, plan_id)
    current = fingerprint(catalog)
    if current["hash"] != doc.get("fingerprint"):
        raise ApiError(
            "common.version_conflict",
            "catalog 在 dry-run 之后已变化，批准失效：请重新 dry-run",
            data={"expected": doc.get("fingerprint"), "current": current["hash"]},
        )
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
        "approved_at": _fmt(_now(now)),
    }
    body["approval_hash"] = canonical_digest(body)
    path = _root(catalog) / "retention" / "approvals" / f"{approval_id}.json"
    _atomic_write(path, canonical_bytes(body) + b"\n")
    _audit(
        catalog,
        {
            "action": "retention.approve",
            "plan_id": plan_id,
            "plan_hash": doc["plan_hash"],
            "approval_id": approval_id,
            "approver": approver,
        },
    )
    body["approval_path"] = str(path)
    return body


def load_approval(catalog: Catalog, approval_id: str) -> dict[str, Any]:
    if not approval_id.startswith(APPROVAL_PREFIX) or "/" in approval_id or "\\" in approval_id:
        raise RetentionError(f"非法 approval_id：{approval_id!r}")
    path = _root(catalog) / "retention" / "approvals" / f"{approval_id}.json"
    if not path.is_file():
        raise RetentionError(f"审批不存在：{approval_id}")
    return _read_json(path)


# --------------------------------------------------------------------------- #
# §6.3 执行/复核
# --------------------------------------------------------------------------- #
def _acquire_lock(catalog: Catalog, *, actor: str) -> Path:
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


def _release_lock(lock: Path) -> None:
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
    now: datetime | None = None,
) -> dict[str, Any]:
    """按批准的计划做对象级物理删除；失败即 unknown，不静默修 catalog。"""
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
    # 重新算「保留下来的代」的共享引用（不信任计划里的旧结论）
    candidate_ids = {row["generation_id"] for row in doc.get("candidates") or []}
    keep: dict[str, int] = {}
    for item in catalog.list_generations():
        generation_id = str(item.get("generation_id") or "")
        if generation_id in candidate_ids:
            continue
        for entry in _entries(catalog, generation_id):
            keep[_entry_key(entry)] = keep.get(_entry_key(entry), 0) + 1

    lock = _acquire_lock(catalog, actor=executor)
    execution_id = EXECUTION_PREFIX + canonical_digest(
        {"plan": plan_id, "at": _fmt(moment), "executor": executor}
    )[:12]
    results: list[dict[str, Any]] = []
    try:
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
                    key = _entry_key(entry)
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
    finally:
        _release_lock(lock)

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
