"""墓碑清理的 operation_id 对账与 fail-closed 证据闸（D-228 第 6 条 / D-05 §6.2）。

**验的是什么。** 保留期到期只是必要条件，不是充分条件。清理路径必须：

  1. 按 `deletion_operation_id` 回读独立恢复日志（Ed25519 签名 JSONL）里的
     `<operation_id>:completed` 记录，并与墓碑、outbox 的 `confirmed` 行逐字段、
     逐摘要对上；日志无记录 / 摘要不一致 / operation_id 对不上 → 冻结为 `unknown`，
     行保留，不删、不写审计。
  2. `unknown` 态一律不进候选，哪怕 `completed_at` 与 `recovery_journaled_at` 都齐备。
  3. 独立日志本轮不可用（未配置 / 读不了）或链校验失败 → **整轮拒绝**，一行不改；
     临时故障不能把行误冻成 `unknown`。
  4. 备份链证据：删除前创建的备份代只要还有未 `released` 的，或墓碑/审计还挂着指向
     未知代的引用，就不得清理（`blocked`，行保留但不冻结——代以后会被释放）。
     全部 `released`（或根本没有删除前的代）才放行。

正例把上面四道闸全部走通：真实 journal 记录 + 真实 confirmed outbox + 已释放备份代
→ 墓碑物理删除且审计恰好一条。命令模板见任务说明；每次跑换 `DFC_TEST_DB` 后缀。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import support

from dfc import config
from dfc.common import timeutil
from dfc.services.workspace import deletion_outbox, journal_service
from dfc.services.workspace import purge as purge_service
from dfc.store.pg import Database

_POOL_NAME = "dfc-test-purge-reconcile"


# -- 最小脚手架 ------------------------------------------------------------ #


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


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _run_purge(dsn: str, *, now: datetime | None = None):
    db = Database(dsn, name=_POOL_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        return await purge_service.purge_completed_tombstones(db, now=now)
    finally:
        await db.close()


def _suffix(tag: str) -> str:
    return f"{tag}-{uuid.uuid4().hex[:8]}"


async def _seed_evidence(
    dsn: str,
    *,
    tag: str,
    now: datetime,
    completed_days_ago: float = 200.0,
    journal: Any | None = None,
    state: str = "completed",
    phase: str = "completed",
) -> str:
    """种一条「墓碑 + outbox」两处对齐的完成态行。

    `journal` 非空时追加真实日志记录（三处对齐）；为空时只写墓碑与 outbox 的假摘要，
    用于构造「日志里根本没有这条 operation_id」的负例。日志记录的版本是删除前 3，
    墓碑是收尾后的 4，与 `space.finalize_deletion` 的写入顺序一致。
    """
    workspace_id = f"ws-{_suffix(tag)}"
    operation_id = f"op-{workspace_id}"
    event_id = operation_id + ":completed"
    requested_at = now - timedelta(days=500)
    completed_at = now - timedelta(days=completed_days_ago)
    revision = 3
    if journal is not None:
        receipt = await journal.append(
            {
                "event_type": deletion_outbox.EVENT_COMPLETED,
                "event_id": event_id,
                "workspace_id": workspace_id,
                "operation_id": operation_id,
                "workspace_revision": revision,
                "requested_at": timeutil.fmt(requested_at),
                "requested_by": "admin",
                "request_hash": "0" * 64,
                "audit_snapshot": {"deleted_at": timeutil.fmt(completed_at)},
            }
        )
        journal_ref = receipt["journal_ref"]
        journal_hash = receipt["record_hash"]
        journal_sequence = receipt["sequence"]
    else:
        journal_ref = f"reconcile/records.log#{event_id}"
        journal_hash = uuid.uuid4().hex * 2
        journal_sequence = 1
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_deletion_outbox ("
        " event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        " event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
        " journaled_at, last_error, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, NULL, %s, %s)",
        (
            event_id,
            operation_id,
            workspace_id,
            revision,
            "0" * 64,
            deletion_outbox.EVENT_COMPLETED,
            "{}",
            "confirmed",
            journal_ref,
            journal_hash,
            journal_sequence,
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
            "0" * 64,
            "admin",
            requested_at,
            revision + 1,
            completed_at,
            str(uuid.uuid4()),
            "{}",
            journal_ref,
            journal_hash,
            completed_at,
            state,
            phase,
            "[]",
            3,
            now,
        ),
    )
    return workspace_id


async def _seed_generation(
    dsn: str,
    *,
    tag: str,
    created_at: datetime,
    state: str = "verified",
    usable: bool = False,
) -> str:
    """种一条镜像目录代（`dfc_backup_catalog_generation`）。"""
    generation_id = f"gen-{_suffix(tag)}"
    released = state == "released"
    await _execute(
        dsn,
        "INSERT INTO dfc_backup_catalog_generation ("
        " generation_id, manifest_hash, head_sequence, usable, state, created_at,"
        " released_at, released_by, release_reason, recorded_by, checked_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            generation_id,
            uuid.uuid4().hex * 2,
            1,
            usable,
            state,
            created_at,
            created_at if released else None,
            "ops" if released else None,
            "released after drill" if released else None,
            "test",
            created_at,
        ),
    )
    return generation_id


async def _tombstone(dsn: str, workspace_id: str) -> dict[str, Any] | None:
    return await _fetch_one(
        dsn,
        "SELECT state, phase, blocked_reasons, revision, recovery_journal_hash"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )


async def _tombstone_ids(dsn: str) -> list[str]:
    rows = await _fetch_all(
        dsn, "SELECT workspace_id FROM dfc_workspace_tombstone ORDER BY workspace_id"
    )
    return [str(row["workspace_id"]) for row in rows]


async def _purge_audits(dsn: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT account, action, target, result, change_summary"
        " FROM dfc_audit WHERE action = %s ORDER BY id",
        (purge_service.PURGE_ACTION,),
    )


def _codes(row: dict[str, Any]) -> list[str]:
    reasons = row.get("blocked_reasons") or []
    if not isinstance(reasons, list):
        return []
    return [str(item.get("code")) for item in reasons if isinstance(item, dict)]


def _assert_frozen(row: dict[str, Any] | None, code: str) -> None:
    assert row is not None
    assert row["state"] == "unknown", row
    assert row["phase"] == "frozen", row
    assert code in _codes(row), (code, row)


def _journal_root() -> Path:
    return Path(config.JOURNAL_DIR)


# --------------------------------------------------------------------------- #
# 负例一：outbox 已确认，但独立日志里没有该 operation_id 的记录
# --------------------------------------------------------------------------- #
async def _scenario_missing_journal_record(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(dsn, tag="no-journal", now=now, journal=None)

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["frozen"] == 1, result
    assert result["round_refused"] is None, result
    assert await _tombstone_ids(dsn) == [workspace_id]
    _assert_frozen(await _tombstone(dsn, workspace_id), "journal_record_missing")
    assert await _purge_audits(dsn) == []


def test_missing_journal_record_is_frozen(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_missing_journal_record(api_db))


# --------------------------------------------------------------------------- #
# 负例二：墓碑与 outbox 的摘要被改成同一个假值，与日志记录不一致
# --------------------------------------------------------------------------- #
async def _scenario_digest_mismatch(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="digest", now=now, journal=journal_service.service()
    )
    bogus = uuid.uuid4().hex * 2
    await _execute(
        dsn,
        "UPDATE dfc_workspace_tombstone SET recovery_journal_hash = %s WHERE workspace_id = %s",
        (bogus, workspace_id),
    )
    await _execute(
        dsn,
        "UPDATE dfc_workspace_deletion_outbox SET journal_hash = %s WHERE workspace_id = %s",
        (bogus, workspace_id),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["frozen"] == 1, result
    _assert_frozen(await _tombstone(dsn, workspace_id), "journal_digest_mismatch")
    assert await _tombstone_ids(dsn) == [workspace_id]
    assert await _purge_audits(dsn) == []


def test_digest_mismatch_is_frozen(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_digest_mismatch(api_db))


# --------------------------------------------------------------------------- #
# 负例三：unknown 态即便证据齐全也不能进清理
# --------------------------------------------------------------------------- #
async def _scenario_unknown_state_kept(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="unknown", now=now, journal=journal_service.service()
    )
    await _execute(
        dsn,
        "UPDATE dfc_workspace_tombstone SET state = 'unknown', phase = 'unknown'"
        " WHERE workspace_id = %s",
        (workspace_id,),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["scanned"] == 0, result
    assert result["frozen"] == 0, result
    row = await _tombstone(dsn, workspace_id)
    assert row is not None and row["state"] == "unknown", row
    assert await _tombstone_ids(dsn) == [workspace_id]
    assert await _purge_audits(dsn) == []


def test_unknown_state_is_never_purged(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_unknown_state_kept(api_db))


# --------------------------------------------------------------------------- #
# 负例四：独立日志本轮不可用（未配置）→ 整轮拒绝、一行不改、不冻结
# --------------------------------------------------------------------------- #
def test_unavailable_journal_refuses_round(api_db: str, tmp_path) -> None:
    now = timeutil.now()
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        workspace_id = support.run(
            lambda: _seed_evidence(
                api_db, tag="unavailable", now=now, journal=journal_service.service()
            )
        )
    journal_service.reset()

    result = support.run(lambda: _run_purge(api_db, now=now))

    assert result["deleted"] == 0, result
    assert result["round_refused"] == "journal_unavailable", result
    row = support.run(lambda: _tombstone(api_db, workspace_id))
    assert row is not None and row["state"] == "completed", row
    assert support.run(lambda: _tombstone_ids(api_db)) == [workspace_id]


# --------------------------------------------------------------------------- #
# 负例五：日志链损坏 → 整轮拒绝，不删不冻
# --------------------------------------------------------------------------- #
async def _scenario_broken_chain(dsn: str, journal_root: Path, now: datetime) -> None:
    workspace_id = await _seed_evidence(
        dsn, tag="broken", now=now, journal=journal_service.service()
    )
    with (journal_root / "records.log").open("a", encoding="utf-8") as handle:
        handle.write("{not-a-json-line\n")

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["round_refused"] == "journal_integrity", result
    row = await _tombstone(dsn, workspace_id)
    assert row is not None and row["state"] == "completed", row
    assert await _tombstone_ids(dsn) == [workspace_id]
    assert await _purge_audits(dsn) == []


def test_broken_journal_chain_refuses_round(api_db: str, tmp_path) -> None:
    now = timeutil.now()
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_broken_chain(api_db, _journal_root(), now))


# --------------------------------------------------------------------------- #
# 负例六：删除前创建、尚未释放的备份代 → 行保留（blocked，不冻结）
# --------------------------------------------------------------------------- #
async def _scenario_active_backup_chain(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="active-backup", now=now, journal=journal_service.service()
    )
    await _seed_generation(
        dsn, tag="active", created_at=now - timedelta(days=300), state="verified"
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["blocked"] == 1, result
    assert result["frozen"] == 0, result
    row = await _tombstone(dsn, workspace_id)
    assert row is not None and row["state"] == "completed", row
    assert await _tombstone_ids(dsn) == [workspace_id]
    assert await _purge_audits(dsn) == []


def test_active_backup_chain_blocks_purge(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_active_backup_chain(api_db))


# --------------------------------------------------------------------------- #
# 负例七：墓碑还挂着指向未知备份代（镜像里查不到）的引用 → 行保留
# --------------------------------------------------------------------------- #
async def _scenario_unknown_backup_holder(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="unknown-holder", now=now, journal=journal_service.service()
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_backup_catalog_ref (generation_id, holder_kind, holder_id, created_at)"
        " VALUES (%s, 'tombstone', %s, %s)",
        (f"gen-{uuid.uuid4().hex}", workspace_id, now),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["blocked"] == 1, result
    assert result["frozen"] == 0, result
    row = await _tombstone(dsn, workspace_id)
    assert row is not None and row["state"] == "completed", row
    assert await _tombstone_ids(dsn) == [workspace_id]


def test_unknown_backup_holder_blocks_purge(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_unknown_backup_holder(api_db))


# --------------------------------------------------------------------------- #
# 负例八：墓碑 journal_ref 指向别的 operation_id → 冻结
# --------------------------------------------------------------------------- #
async def _scenario_operation_mismatch(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="op-mismatch", now=now, journal=journal_service.service()
    )
    await _execute(
        dsn,
        "UPDATE dfc_workspace_tombstone SET recovery_journal_ref = %s WHERE workspace_id = %s",
        ("reconcile/records.log#op-other:completed", workspace_id),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["frozen"] == 1, result
    _assert_frozen(await _tombstone(dsn, workspace_id), "journal_ref_mismatch")
    assert await _tombstone_ids(dsn) == [workspace_id]


def test_operation_id_mismatch_is_frozen(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_operation_mismatch(api_db))


# --------------------------------------------------------------------------- #
# 正例：三处对账通过 + 删除前的备份代已全部释放 → 物理删除并审计一条
# --------------------------------------------------------------------------- #
async def _scenario_full_evidence_purges(dsn: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_evidence(
        dsn, tag="ok", now=now, journal=journal_service.service(), completed_days_ago=181
    )
    # 删除前创建、后来被释放（usable=False）的代不再提供可恢复链。
    released = await _seed_generation(
        dsn,
        tag="released",
        created_at=now - timedelta(days=300),
        state="released",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_backup_catalog_ref (generation_id, holder_kind, holder_id, created_at)"
        " VALUES (%s, 'tombstone', %s, %s)",
        (released, workspace_id, now),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 1, result
    assert result["frozen"] == 0, result
    assert result["blocked"] == 0, result
    assert result["round_refused"] is None, result
    assert await _tombstone_ids(dsn) == []

    audits = await _purge_audits(dsn)
    assert len(audits) == 1, audits
    assert audits[0]["account"] == purge_service.PURGE_ACCOUNT, audits[0]
    assert audits[0]["result"] == "ok", audits[0]
    summary = audits[0]["change_summary"] or {}
    assert summary.get("deleted") == 1, summary
    assert summary.get("workspace_ids") == [workspace_id], summary


def test_full_evidence_allows_purge(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_full_evidence_purges(api_db))
