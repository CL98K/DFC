"""UNRUN R2（台账 §4.2「purge 不早于备份链到期」）——补测：**时间推断的两个方向**。

`dfc/services/workspace/purge.py` 把「墓碑不得早于所有可恢复备份链到期」落成
`backup_protection.protection_evidence` 的三条规则（模块 docstring 的 1/2/3）：

1. 墓碑被显式引用（`holder_kind in ('tombstone','audit')` 且未 released）→ 阻塞；
2. `created_at <= completed_at` 且未 released 的代 → 阻塞；**反过来**，删除完成之后
   才创建的备份不可能装着删除前的数据，不该阻塞（否则清理要等 HEAD 轮换，永远删不掉）；
3. `quarantined`（不可恢复但也不可信）且可能早于删除的代 → 仍按阻塞处理。

既有用例只钉了「未释放的旧链阻塞 / released 后放行」（`test_workspace_purge_chain.py`
的 `_scenario_backup_chain_not_released`，代创建于 `completed_at - 1 天`）。规则 2 的
**反向**、规则 1、规则 3 都没有用例覆盖，而它们决定了清理会不会「永远等不到」或
「提前删」。本文件逐条补上，镜像模式（未配 `DFC_BACKUP_CATALOG_DIR`），证据用真实的
独立日志 `journal_service.append` + confirmed outbox 行造出来（与
`space.finalize_deletion` 的写入顺序一致）。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `migrated_dsn` 整文件跳过。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.workspace import deletion_outbox, journal_service
from dfc.services.workspace import purge as purge_service
from dfc.store.pg import Database

_POOL_NAME = "dfc-test-unrun-purge-window"


# -- 脚手架 ---------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name=f"{_POOL_NAME}-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name=f"{_POOL_NAME}-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _run_purge(dsn: str, *, now: datetime | None = None) -> dict[str, Any]:
    db = Database(dsn, name=_POOL_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        return await purge_service.purge_completed_tombstones(db, now=now)
    finally:
        await db.close()


async def _seed_completed_with_evidence(
    dsn: str,
    *,
    tag: str,
    now: datetime,
    journal: Any,
    completed_days_ago: float,
) -> tuple[str, datetime]:
    """造一条证据齐全的过期完成态墓碑（独立日志 + confirmed outbox + 墓碑三处对齐）。"""
    workspace_id = f"ws-{tag}-{uuid.uuid4().hex[:8]}"
    operation_id = f"op-{workspace_id}"
    request_hash = "0" * 64
    requested_at = now - timedelta(days=500)
    completed_at = now - timedelta(days=completed_days_ago)
    revision = 3
    receipt = await journal.append(
        {
            "event_type": deletion_outbox.EVENT_COMPLETED,
            "event_id": operation_id + ":completed",
            "workspace_id": workspace_id,
            "operation_id": operation_id,
            "workspace_revision": revision,
            "requested_at": timeutil.fmt(requested_at),
            "requested_by": "admin",
            "request_hash": request_hash,
            "audit_snapshot": {"deleted_at": timeutil.fmt(completed_at)},
        }
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_deletion_outbox ("
        " event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        " event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
        " journaled_at, last_error, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, NULL, %s, %s)",
        (
            operation_id + ":completed",
            operation_id,
            workspace_id,
            revision,
            request_hash,
            deletion_outbox.EVENT_COMPLETED,
            "{}",
            "confirmed",
            receipt["journal_ref"],
            receipt["record_hash"],
            receipt["sequence"],
            completed_at,
            completed_at,
            now,
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_tombstone ("
        " workspace_id, workspace_name, deletion_operation_id, idempotency_key,"
        " request_hash, requested_by, requested_at, workspace_revision, completed_at,"
        " audit_event_id, audit_snapshot, recovery_journal_ref, recovery_journal_hash,"
        " recovery_journaled_at, state, phase, blocked_reasons, revision, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s,"
        " %s, %s, %s::jsonb, %s, %s)",
        (
            workspace_id,
            f"空间-{tag}",
            operation_id,
            str(uuid.uuid4()),
            request_hash,
            "admin",
            requested_at,
            revision + 1,
            completed_at,
            str(uuid.uuid4()),
            "{}",
            receipt["journal_ref"],
            receipt["record_hash"],
            completed_at,
            "completed",
            "completed",
            "[]",
            3,
            now,
        ),
    )
    return workspace_id, completed_at


async def _insert_generation(
    dsn: str, *, created_at: datetime, state: str = "quarantined", usable: bool = False
) -> str:
    """往镜像台账插一张代（`state` 只允许 verified/quarantined/released，见 CHECK 约束）。"""
    generation_id = f"gen-{uuid.uuid4().hex[:12]}"
    await _execute(
        dsn,
        "INSERT INTO dfc_backup_catalog_generation ("
        " generation_id, manifest_hash, head_sequence, usable, state, created_at,"
        " recorded_by, checked_at, check_reason)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (generation_id, "0" * 64, 1, usable, state, created_at, "test", created_at, ""),
    )
    return generation_id


async def _hold(dsn: str, generation_id: str, *, workspace_id: str, kind: str = "tombstone") -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_backup_catalog_ref (generation_id, holder_kind, holder_id, created_at)"
        " VALUES (%s, %s, %s, %s)",
        (generation_id, kind, workspace_id, timeutil.now()),
    )


async def _release(dsn: str, generation_id: str, *, now: datetime) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_backup_catalog_generation"
        " SET state = 'released', usable = false, released_at = %s, released_by = %s,"
        " release_reason = %s WHERE generation_id = %s",
        (now, "test", "保留期核验完成", generation_id),
    )


async def _tombstone_gone(dsn: str, workspace_id: str) -> bool:
    rows = await _fetch_all(
        dsn, "SELECT 1 AS hit FROM dfc_workspace_tombstone WHERE workspace_id = %s", (workspace_id,)
    )
    return not rows


async def _purge_audits(dsn: str) -> int:
    rows = await _fetch_all(
        dsn, "SELECT count(*) AS total FROM dfc_audit WHERE action = %s", (purge_service.PURGE_ACTION,)
    )
    return int(rows[0]["total"]) if rows else 0


def _codes(result: dict[str, Any]) -> set[str]:
    return {str(item.get("reason") or "") for item in result.get("blocked_reasons") or []}


# --------------------------------------------------------------------------- #
# A. 删除之后才创建的代不阻塞（规则 2 的反向）：清理不会「永远等 HEAD 轮换」
# --------------------------------------------------------------------------- #
async def _scenario_chain_created_after_deletion(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id, completed_at = await _seed_completed_with_evidence(
        api_db, tag="新链", now=now, journal=journal, completed_days_ago=400.0
    )
    await _insert_generation(
        api_db, created_at=completed_at + timedelta(hours=1), state="verified", usable=True
    )

    result = await _run_purge(api_db, now=now)
    assert result["backup_gate_mode"] == "mirror", result
    assert result["deleted"] == 1, result
    assert result["blocked"] == 0 and result["frozen"] == 0, result
    assert result["round_refused"] is None, result
    assert await _tombstone_gone(api_db, workspace_id), "新链误挡：清理结果只留了墓碑"
    assert await _purge_audits(api_db) == 1


# --------------------------------------------------------------------------- #
# B. 显式持有者（规则 1）优先于时间推断；释放后才放行
# --------------------------------------------------------------------------- #
async def _scenario_holder_beats_time_inference(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id, completed_at = await _seed_completed_with_evidence(
        api_db, tag="持有者", now=now, journal=journal, completed_days_ago=400.0
    )
    newer = await _insert_generation(
        api_db, created_at=completed_at + timedelta(hours=1), state="verified", usable=True
    )
    await _hold(api_db, newer, workspace_id=workspace_id, kind="tombstone")

    blocked = await _run_purge(api_db, now=now)
    assert blocked["deleted"] == 0, blocked
    assert blocked["blocked"] == 1 and blocked["frozen"] == 0, blocked
    assert "backup_holder_active" in _codes(blocked), blocked["blocked_reasons"]
    assert not await _tombstone_gone(api_db, workspace_id), "显式持有者没挡住删除"
    assert await _purge_audits(api_db) == 0

    await _release(api_db, newer, now=now)
    released = await _run_purge(api_db, now=now)
    assert released["deleted"] == 1, released
    assert released["blocked"] == 0, released
    assert await _tombstone_gone(api_db, workspace_id)
    assert await _purge_audits(api_db) == 1


# --------------------------------------------------------------------------- #
# C. quarantined 代早于删除（规则 3）：不可恢复但不可信 → 仍阻塞
# --------------------------------------------------------------------------- #
async def _scenario_quarantined_chain_blocks(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id, completed_at = await _seed_completed_with_evidence(
        api_db, tag="隔离代", now=now, journal=journal, completed_days_ago=400.0
    )
    await _insert_generation(
        api_db, created_at=completed_at - timedelta(days=1), state="quarantined", usable=False
    )

    result = await _run_purge(api_db, now=now)
    assert result["deleted"] == 0, result
    assert result["blocked"] == 1 and result["frozen"] == 0, result
    assert "backup_chain_active" in _codes(result), result["blocked_reasons"]
    assert not await _tombstone_gone(api_db, workspace_id), "隔离代没挡住删除"
    assert await _purge_audits(api_db) == 0


# --------------------------------------------------------------------------- #
# 入口（镜像模式：显式清掉 catalog 目录，走 PG 镜像证据）
# --------------------------------------------------------------------------- #
def test_purge_allows_chain_created_after_deletion(tmp_path, monkeypatch, api_db: str) -> None:
    monkeypatch.delenv(purge_service.CATALOG_ENV, raising=False)
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        support.run(lambda: _scenario_chain_created_after_deletion(api_db))


def test_purge_holder_blocks_even_for_newer_generation(tmp_path, monkeypatch, api_db: str) -> None:
    monkeypatch.delenv(purge_service.CATALOG_ENV, raising=False)
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        support.run(lambda: _scenario_holder_beats_time_inference(api_db))


def test_purge_blocks_on_quarantined_chain_older_than_deletion(tmp_path, monkeypatch, api_db: str) -> None:
    monkeypatch.delenv(purge_service.CATALOG_ENV, raising=False)
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        support.run(lambda: _scenario_quarantined_chain_blocks(api_db))
