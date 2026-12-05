"""业务空间墓碑保留期清理（D-228 第 6 条 / `dfc/services/workspace/purge.py`）。

**验的是什么。** 永久删除完成后的墓碑（`dfc_workspace_tombstone`）只在保留期内留着：
过了 `retention_audit_days`（下限 90 天、默认 180 天）就该被清掉，且清理要落审计。
没完成的墓碑（`pending`/`blocked`/`unknown`）和没有 `completed_at` 的行一律不动——
它们要么还有待办的清理动作，要么是给对账用的。

**为什么不走 HTTP。** 这一轮清理是进程内的周期任务（`dfc/app.py::_tombstone_purge_loop`），
没有对外端点；直接调服务函数才是验它本身。`api_db` fixture 每用例清库并重新引导，
所以 `dfc_setting.retention_audit_days` 是引导期种入的 `"180"`。

边界都按「分界时刻」钉：`completed_at < cutoff` 才算过期，正好等于分界时刻的行保留。

**证据不再是伪造的。** 清理路径会按 `deletion_operation_id` 回读独立恢复日志并与
outbox 的 `confirmed` 行对账；本文件里所有会进入候选的完成态墓碑都用真实
`journal_service.append` + 真实 outbox 行造证据（`_seed_completed_with_evidence`）。
场景七补负例：日志缺记录/摘要不一致时同一路径必须冻结为 `unknown`、不得删除。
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

_POOL_NAME = "dfc-test-tombstone-purge"
_SETTING_KEY = "retention_audit_days"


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


async def _run_purge(dsn: str, *, now: datetime | None = None, limit: int | None = None):
    db = Database(dsn, name=_POOL_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        if limit is None:
            return await purge_service.purge_completed_tombstones(db, now=now)
        return await purge_service.purge_completed_tombstones(db, now=now, limit=limit)
    finally:
        await db.close()


def _suffix(tag: str) -> str:
    return f"{tag}-{uuid.uuid4().hex[:8]}"


async def _seed_tombstone(
    dsn: str,
    *,
    tag: str,
    now: datetime,
    state: str = "completed",
    completed_days_ago: float | None = 200.0,
    phase: str = "completed",
    recovery_journaled: bool = True,
) -> str:
    """种一条墓碑。

    `completed_days_ago=None` 表示 `completed_at IS NULL`（例如还在清理中的行）。
    `requested_at` 固定取很久以前，避免和保留期判定混在一起——保留期只认
    `completed_at`。

    `recovery_journaled`：正常删除路径下，完成态墓碑的 `recovery_journal_ref/hash/
    journaled_at` 三列来自已确认的 outbox 行，必然非空；清理另有「恢复保护已核验
    （`recovery_journaled_at IS NOT NULL`）」这道闸。这里默认按真实路径写非空，
    `False` 时模拟「日志确认没落地」的旧数据。
    """
    workspace_id = f"ws-{_suffix(tag)}"
    completed_at = (
        None if completed_days_ago is None else now - timedelta(days=completed_days_ago)
    )
    journaled_at = completed_at if (recovery_journaled and completed_at is not None) else None
    journal_ref = (
        f"tombstone-purge-test/records.log#{workspace_id}" if journaled_at is not None else None
    )
    journal_hash = (
        uuid.uuid4().hex * 2 if journaled_at is not None else None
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
            f"op-{workspace_id}",
            str(uuid.uuid4()),
            "0" * 64,
            "admin",
            now - timedelta(days=500),
            3,
            completed_at,
            str(uuid.uuid4()),
            "{}",
            journal_ref,
            journal_hash,
            journaled_at,
            state,
            phase,
            "[]",
            3,
            now,
        ),
    )
    return workspace_id


async def _seed_completed_with_evidence(
    dsn: str,
    *,
    tag: str,
    now: datetime,
    journal: Any,
    completed_days_ago: float = 200.0,
    request_hash: str = "0" * 64,
) -> str:
    """造一条证据齐全的完成态墓碑：独立日志记录 + `confirmed` outbox + 墓碑三处对齐。

    日志里的 `workspace_revision` 是删除前版本（3），墓碑是收尾后的下一版（4），与
    `space.finalize_deletion` 的真实写入顺序一致；清理路径会核这个差一关系。
    """
    workspace_id = f"ws-{_suffix(tag)}"
    operation_id = f"op-{workspace_id}"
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
    return workspace_id


async def _tombstone_row(dsn: str, workspace_id: str) -> dict[str, Any]:
    db = Database(dsn, name=f"{_POOL_NAME}-row", min_size=1, max_size=2)
    await db.open()
    try:
        row = await db.fetch_one(
            "SELECT state, phase, blocked_reasons, revision, recovery_journal_hash"
            " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
            (workspace_id,),
        )
        assert row is not None, workspace_id
        return dict(row)
    finally:
        await db.close()


async def _tombstone_ids(dsn: str) -> list[str]:
    rows = await _fetch_all(
        dsn, "SELECT workspace_id FROM dfc_workspace_tombstone ORDER BY workspace_id"
    )
    return [str(row["workspace_id"]) for row in rows]


async def _purge_audits(dsn: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT account, role, action, target, result, target_kind, change_summary"
        " FROM dfc_audit WHERE action = %s ORDER BY id",
        (purge_service.PURGE_ACTION,),
    )


async def _set_retention(dsn: str, value: str | None) -> None:
    """改保留期设置；`None` 表示把这一行删掉（模拟「控制面没配」）。"""
    if value is None:
        await _execute(dsn, "DELETE FROM dfc_setting WHERE key = %s", (_SETTING_KEY,))
        return
    await _execute(
        dsn, "UPDATE dfc_setting SET value = %s WHERE key = %s", (value, _SETTING_KEY)
    )


# --------------------------------------------------------------------------- #
# 场景一：过期的完成态墓碑被删，审计记一条
# --------------------------------------------------------------------------- #
async def _scenario_expired_completed_purged(dsn: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    expired = await _seed_completed_with_evidence(
        dsn, tag="expired", now=now, journal=journal, completed_days_ago=181
    )
    edge = await _seed_completed_with_evidence(
        dsn, tag="edge", now=now, journal=journal, completed_days_ago=180
    )
    fresh = await _seed_completed_with_evidence(
        dsn, tag="fresh", now=now, journal=journal, completed_days_ago=179
    )

    result = await _run_purge(dsn, now=now)

    assert result["retention_days"] == purge_service.DEFAULT_RETENTION_DAYS, result
    assert result["scanned"] == 1, result
    assert result["deleted"] == 1, result
    cutoff = datetime.fromisoformat(result["cutoff"])
    assert cutoff == now - timedelta(days=purge_service.DEFAULT_RETENTION_DAYS), result

    # 正好落在分界时刻的行保留（`completed_at < cutoff` 才算过期）。
    assert await _tombstone_ids(dsn) == sorted([edge, fresh]), await _tombstone_ids(dsn)

    audits = await _purge_audits(dsn)
    assert len(audits) == 1, audits
    row = audits[0]
    assert row["account"] == purge_service.PURGE_ACCOUNT, row
    assert row["role"] == "system", row
    assert row["result"] == "ok", row
    assert row["target_kind"] == "workspace", row
    assert expired in str(row["target"]), row
    summary = row["change_summary"] or {}
    assert summary.get("deleted") == 1, summary
    assert summary.get("retention_days") == purge_service.DEFAULT_RETENTION_DAYS, summary
    assert summary.get("workspace_ids") == [expired], summary


def test_completed_expired_is_purged_with_audit(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        assert journal_service.configured()
        support.run(lambda: _scenario_expired_completed_purged(api_db))


# --------------------------------------------------------------------------- #
# 场景二：未完成的墓碑与没有完成时刻的行一律保留（哪怕很久以前就登记了）
# --------------------------------------------------------------------------- #
async def _scenario_unfinished_rows_kept(dsn: str) -> None:
    now = timeutil.now()
    pending = await _seed_tombstone(
        dsn, tag="pending", now=now, state="pending", completed_days_ago=None, phase="reserved"
    )
    blocked = await _seed_tombstone(
        dsn, tag="blocked", now=now, state="blocked", completed_days_ago=400, phase="blocked"
    )
    unknown = await _seed_tombstone(
        dsn, tag="unknown", now=now, state="unknown", completed_days_ago=400, phase="unknown"
    )
    # 状态已是 completed 但没有完成时刻：保留期没有计时起点，宁可不删。
    no_stamp = await _seed_tombstone(
        dsn, tag="nostamp", now=now, state="completed", completed_days_ago=None
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["scanned"] == 0, result
    assert await _tombstone_ids(dsn) == sorted([pending, blocked, unknown, no_stamp])
    # 删 0 行不落审计：这条清理每小时跑一轮，无事发生也写一行会把审计表灌满。
    assert await _purge_audits(dsn) == []


def test_unfinished_tombstones_are_kept(api_db: str) -> None:
    support.run(lambda: _scenario_unfinished_rows_kept(api_db))


# --------------------------------------------------------------------------- #
# 场景三：保留期低于 90 天时按 90 天执行（合规下限）
# --------------------------------------------------------------------------- #
async def _scenario_retention_floor(dsn: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    await _set_retention(dsn, "30")
    inside = await _seed_completed_with_evidence(
        dsn, tag="d89", now=now, journal=journal, completed_days_ago=89
    )
    outside = await _seed_completed_with_evidence(
        dsn, tag="d91", now=now, journal=journal, completed_days_ago=91
    )

    result = await _run_purge(dsn, now=now)

    assert result["retention_days"] == purge_service.RETENTION_FLOOR_DAYS, result
    assert result["scanned"] == 1, result
    assert result["deleted"] == 1, result
    assert await _tombstone_ids(dsn) == [inside], (await _tombstone_ids(dsn), outside)
    audit = (await _purge_audits(dsn))[0]
    assert (audit["change_summary"] or {}).get("retention_days") == 90, audit


def test_retention_floor_is_ninety_days(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_retention_floor(api_db))


# --------------------------------------------------------------------------- #
# 场景四：单轮只删一批，`scanned` 反映「够条件删」的总数
# --------------------------------------------------------------------------- #
async def _scenario_batched(dsn: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    seeded = [
        await _seed_completed_with_evidence(
            dsn, tag=f"b{index}", now=now, journal=journal, completed_days_ago=200 + index
        )
        for index in range(3)
    ]

    first = await _run_purge(dsn, now=now, limit=2)
    assert first["scanned"] == 3, first
    assert first["deleted"] == 2, first
    assert len(await _tombstone_ids(dsn)) == 1

    second = await _run_purge(dsn, now=now, limit=2)
    assert second["scanned"] == 1, second
    assert second["deleted"] == 1, second
    assert await _tombstone_ids(dsn) == []

    third = await _run_purge(dsn, now=now, limit=2)
    assert third["scanned"] == 0, third
    assert third["deleted"] == 0, third

    audits = await _purge_audits(dsn)
    assert len(audits) == 2, audits
    assert sum(int((row["change_summary"] or {}).get("deleted") or 0) for row in audits) == 3
    assert set(seeded).isdisjoint(await _tombstone_ids(dsn))


def test_purge_is_batched(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_batched(api_db))


# --------------------------------------------------------------------------- #
# 场景五：设置缺失或不可解析时降到 180 天，且不因配置问题整轮失败
# --------------------------------------------------------------------------- #
async def _scenario_retention_fallback(dsn: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    await _set_retention(dsn, None)
    expired = await _seed_completed_with_evidence(
        dsn, tag="missing", now=now, journal=journal, completed_days_ago=181
    )
    kept = await _seed_tombstone(dsn, tag="missing-kept", now=now, completed_days_ago=179)

    result = await _run_purge(dsn, now=now)

    assert result["retention_days"] == purge_service.DEFAULT_RETENTION_DAYS, result
    assert result["deleted"] == 1, result
    assert await _tombstone_ids(dsn) == [kept], (expired, await _tombstone_ids(dsn))

    # 坏值同样降级，且不能让清理抛异常（否则一轮清理就此中断）。
    await _set_retention(dsn, "not-a-number")
    broken = await _seed_completed_with_evidence(
        dsn, tag="broken", now=now, journal=journal, completed_days_ago=181
    )
    second = await _run_purge(dsn, now=now)
    assert second["retention_days"] == purge_service.DEFAULT_RETENTION_DAYS, second
    assert second["deleted"] == 1, second
    assert broken not in await _tombstone_ids(dsn)


def test_retention_setting_falls_back_to_default(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_retention_fallback(api_db))


# --------------------------------------------------------------------------- #
# 场景六：一轮什么都没删（无过期行）时不写审计
# 清理每小时跑一轮，「无事发生」也落一行会把审计表按 24 行/天涨起来；
# 这条单独钉住，别只靠场景一里「只删了 1 条」间接证明。
# --------------------------------------------------------------------------- #
async def _scenario_no_delete_no_audit(dsn: str) -> None:
    now = timeutil.now()
    kept = await _seed_tombstone(dsn, tag="nodup", now=now, completed_days_ago=179)
    audit_before = await _purge_audits(dsn)

    result = await _run_purge(dsn, now=now)

    assert result["scanned"] == 0, result
    assert result["deleted"] == 0, result
    # 行还在，审计一条没多。
    assert await _tombstone_ids(dsn) == [kept], await _tombstone_ids(dsn)
    assert await _purge_audits(dsn) == audit_before, await _purge_audits(dsn)

    # 再跑一轮（模拟第二个小时的周期任务）同样不留痕：周期任务的空转必须是静默的。
    second = await _run_purge(dsn, now=now)
    assert second["deleted"] == 0, second
    assert await _purge_audits(dsn) == audit_before, await _purge_audits(dsn)


def test_zero_deletes_write_no_audit(api_db: str) -> None:
    support.run(lambda: _scenario_no_delete_no_audit(api_db))


# --------------------------------------------------------------------------- #
# 场景七：证据缺失 / 摘要不一致时冻结不删（fail closed）
# --------------------------------------------------------------------------- #
async def _scenario_evidence_gaps_freeze(dsn: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()

    # 墓碑自称已恢复入账，但根本没有 outbox 行、没有日志记录。
    missing = await _seed_tombstone(dsn, tag="no-outbox", now=now, completed_days_ago=200)
    await _execute(
        dsn,
        "UPDATE dfc_workspace_tombstone SET recovery_journal_ref = %s WHERE workspace_id = %s",
        (f"tombstone-purge-test/records.log#op-{missing}:completed", missing),
    )

    # 证据齐全后把墓碑侧摘要改掉：日志与 outbox 都无法与之对上。
    tampered = await _seed_completed_with_evidence(
        dsn, tag="tampered", now=now, journal=journal, completed_days_ago=200
    )
    await _execute(
        dsn,
        "UPDATE dfc_workspace_tombstone SET recovery_journal_hash = %s WHERE workspace_id = %s",
        (uuid.uuid4().hex * 2, tampered),
    )

    result = await _run_purge(dsn, now=now)

    assert result["deleted"] == 0, result
    assert result["scanned"] == 2, result
    assert result["frozen"] == 2, result
    assert result["round_refused"] is None, result
    assert await _tombstone_ids(dsn) == sorted([missing, tampered])
    for workspace_id, code in (
        (missing, "outbox_missing"),
        (tampered, "outbox_mismatch"),
    ):
        row = await _tombstone_row(dsn, workspace_id)
        assert row["state"] == "unknown", row
        assert row["phase"] == "frozen", row
        reasons = row["blocked_reasons"] or []
        codes = [item.get("code") for item in reasons] if isinstance(reasons, list) else []
        assert code in codes, (workspace_id, code, reasons)
    assert await _purge_audits(dsn) == []


def test_evidence_gaps_freeze_instead_of_purge(api_db: str, tmp_path) -> None:
    with support.journal_settings(str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        support.run(lambda: _scenario_evidence_gaps_freeze(api_db))
