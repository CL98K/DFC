"""墓碑清理前的「备份链是否仍可恢复」证据判定（D-228 / D-05 §6.2、部署与运维 §6.3）。

**它补的是哪一段。** `dfc/services/workspace/purge.py` 原先只按
`retention_audit_days` + `recovery_journaled_at IS NOT NULL` 判断墓碑能不能删；
表注释与验收项 W-SPACE-PURGE-RETENTION 要求的是「**不早于所有可恢复备份链到期**
且恢复保护核验完成」。恢复保护那半段由独立追加日志的对账证明（见 `purge.py` 的
`_reconcile`）；本模块只回答另一半：**现在还有没有可恢复的备份链可能装着这次删除
之前的数据。**

**真值与镜像。** 备份 catalog 的真值是文件系统上的 catalog root（manifest/HEAD/
每代状态/引用/公钥，见 `backup_catalog.py`），`dfc_backup_catalog_generation` /
`dfc_backup_catalog_ref` 只是 PG 镜像（表注释原文）。清理是批量后台任务，逐代读文件
catalog 会把「目录不可挂载」变成每小时一次的阻塞；因此这里以镜像台账为证据来源，
镜像缺失/不可读时一律拒绝删除（fail closed）。镜像滞后会让清理**更晚**发生而不是
更早：`released` 状态需要显式登记，登记不进去就仍然算不可恢复链。

**判定规则（保守、可解释）。**

1. 墓碑自身被显式引用（`holder_kind in ('tombstone','audit')` 且
   `holder_id = workspace_id`）→ 该代未 `released` 就拒绝。引用是「这条墓碑还要
   留给这一代」的明示，清理不能替持有者解除。
2. `created_at <= completed_at` 的代仍不是 `released` → 拒绝。`completed_at` 之后
   创建的备份不可能含删除前的空间数据（删除已提交，后续 snapshot 只有墓碑/审计），
   把它们也算进来会让清理永远等不到 HEAD 轮换；这是本模块唯一的时间推断，已写进
   返回值与测试。
3. `state='quarantined'` 的代**不可恢复但也不可信**：只要它可能早于删除，就按阻塞
   处理（保守）。`usable` 为真的代同样阻塞，不因 `state` 看起来正常而放行。
4. 引用指向的镜像代不存在 → 无法判断，拒绝。
5. 一张代都没有 → 该部署没有可恢复备份链，条件空真；**允许**清理（测试库与未启用
   备份的部署走这条）。这不是 fail-open：没有任何链就没有「链到期」问题，PG 仍要
   先过独立日志对账。

本模块**不删除、不改写**任何 catalog 行；只读。任何数据库/类型错误向上抛，由清理
路径整轮拒绝（不删行、不冻结），因为读不到证据不等于证据为假。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Sequence

from dfc.common import timeutil

#: 显式按住墓碑的持有者类型。drill/manual 与墓碑保留无关，不参与判定。
TOMBSTONE_HOLDER_KINDS = ("tombstone", "audit")

#: 返回值里的拒绝原因码（稳定字符串，便于测试与运维检索）。
REASON_COMPLETED_AT_MISSING = "completed_at_missing"
REASON_HOLDER_ACTIVE = "backup_holder_active"
REASON_HOLDER_UNKNOWN = "backup_holder_unknown"
REASON_CHAIN_ACTIVE = "backup_chain_active"

_GENERATION = "dfc_backup_catalog_generation"
_REF = "dfc_backup_catalog_ref"


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    """与备份台账同形的连接适配：`Database` 有 fetch_all 快捷方法，事务连接只有游标。"""
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


def _block(code: str, *, generation_id: str | None = None, state: str | None = None,
           created_at: Any = None, detail: str = "") -> dict[str, Any]:
    return {
        "code": code,
        "generation_id": generation_id,
        "state": state,
        "created_at": _iso(created_at),
        "detail": detail,
    }


async def protection_evidence(
    handle: Any, *, workspace_id: str, completed_at: datetime | None
) -> dict[str, Any]:
    """返回 `{ok, reason, blocking, holders, generations_checked, checked_at, ...}`。

    `ok=False` 表示「现在不能删」；`blocking` 里的每一项都能落到具体代/原因，便于
    运维先处理引用或等链释放。调用方对 `ok=False` 必须**保留墓碑**，不得改状态。
    """
    workspace = str(workspace_id or "")
    checked_at = timeutil.now()
    base = {
        "workspace_id": workspace,
        "completed_at": _iso(completed_at),
        "checked_at": _iso(checked_at),
        "generations_checked": 0,
        "holders": [],
        "blocking": [],
        "ok": False,
        "reason": "",
    }
    if completed_at is None:
        base["reason"] = REASON_COMPLETED_AT_MISSING
        base["blocking"].append(
            _block(REASON_COMPLETED_AT_MISSING, detail="墓碑没有 completed_at，无法判断保留期起点")
        )
        return base

    holders = await _fetch_all(
        handle,
        f"SELECT generation_id, holder_kind, holder_id FROM {_REF}"
        " WHERE holder_id = %s AND holder_kind = ANY(%s)"
        " ORDER BY generation_id, holder_kind",
        (workspace, list(TOMBSTONE_HOLDER_KINDS)),
    )
    base["holders"] = [
        {
            "generation_id": item.get("generation_id"),
            "holder_kind": item.get("holder_kind"),
            "holder_id": item.get("holder_id"),
        }
        for item in holders
    ]

    generations: dict[str, dict[str, Any]] = {}
    ids = sorted({str(item.get("generation_id") or "") for item in holders} - {""})
    if ids:
        rows = await _fetch_all(
            handle,
            f"SELECT generation_id, state, usable, created_at, released_at FROM {_GENERATION}"
            " WHERE generation_id = ANY(%s)",
            (ids,),
        )
        generations = {str(row.get("generation_id")): row for row in rows}

    blocking: list[dict[str, Any]] = []
    for item in holders:
        generation_id = str(item.get("generation_id") or "")
        found = generations.get(generation_id)
        if found is None:
            blocking.append(
                _block(
                    REASON_HOLDER_UNKNOWN,
                    generation_id=generation_id,
                    detail=f"{item.get('holder_kind')} 引用指向的代在镜像台账里不存在",
                )
            )
            continue
        if str(found.get("state") or "") != "released":
            blocking.append(
                _block(
                    REASON_HOLDER_ACTIVE,
                    generation_id=generation_id,
                    state=str(found.get("state") or ""),
                    created_at=found.get("created_at"),
                    detail=f"{item.get('holder_kind')} 仍持有这条墓碑",
                )
            )

    chains = await _fetch_all(
        handle,
        f"SELECT generation_id, state, usable, created_at FROM {_GENERATION}"
        " WHERE created_at <= %s AND (state <> 'released' OR usable)"
        " ORDER BY created_at, generation_id",
        (completed_at,),
    )
    base["generations_checked"] = len(chains)
    known = {str(item.get("generation_id")) for item in blocking}
    for row in chains:
        generation_id = str(row.get("generation_id") or "")
        if generation_id in known:
            continue
        known.add(generation_id)
        blocking.append(
            _block(
                REASON_CHAIN_ACTIVE,
                generation_id=generation_id,
                state=str(row.get("state") or ""),
                created_at=row.get("created_at"),
                detail="该代创建于删除完成之前且尚未 released，可能仍装着删除前的空间数据",
            )
        )

    base["blocking"] = blocking
    base["ok"] = not blocking
    base["reason"] = "" if base["ok"] else str(blocking[0]["code"])
    return base
