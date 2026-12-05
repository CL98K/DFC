"""业务空间删除链：恢复保护 / 冻结与保留期 / outbox 重试幂等 / 账实对账（D-228、D-05）。

验四件事，每一件都必须能被断言钉死，不靠「应该不会」：

  A **保留期到点前不可物理删。** 墓碑按 `completed_at < cutoff` 判定过期，分界时刻
    （正好等于 cutoff）与分界之内（未到期）的行必须留着；只有确实过期的行才删。
  B **未完成态与恢复保护闸冻结。** `pending`/`blocked`/`unknown` 的墓碑一律不动，
    即便 `completed_at` 与 `recovery_journaled_at` 都齐备（它们要么还有待办动作，
    要么是待对账的冻结记录）；`completed` 但恢复保护从未核验（`recovery_journaled_at`
    为 NULL）也不删。同一次清理里放一条真正过期的对照行，证明清理确实跑了。
  C **outbox 重试幂等。** 删除意图在独立日志不可用时保留 `pending`（响应 503），
    后台 `dispatch_once` 能按原 `event_id` 重新领取、确认、收尾；重复派发与重复
    收尾都是幂等——不新增日志游标、不重复审计、墓碑版本不动。
  D **账实不符不得清理。** 清理前按 `operation_id` 回读独立日志：摘要不一致、日志
    缺记录都冻结为 `unknown` 并保留；备份代尚未释放证明「不早于备份链到期」时不删，
    释放后才放行；已是 `unknown` 的行不进入候选，且能通过 `get_deletion` 查到原因。

A/B/D 的对照行不再直接写假 `journal_ref`/`hash`：清理路径现在会按 `operation_id`
回读独立日志并与 outbox 的 `confirmed` 行对账，因此本文件用**真实**的
`journal_service.append` + 真实 outbox 行造证据；其余证据缺失的负例在
`test_purge_operation_reconcile.py`。

为什么不完全走 HTTP：A/B 的判定落在保留期清理函数（`purge_completed_tombstones`，
进程内周期任务、无端点），直接调服务函数才验得到它本身；C 走真实 HTTP 起删除 → 503，
再在进程内驱动 dispatcher，正是生产里「HTTP 失败、后台补」的真实分工。
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.workspace import deletion_outbox, journal_service, space
from dfc.services.workspace import purge as purge_service
from dfc.store.pg import Database

_POOL_NAME = "dfc-test-purge-chain"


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
    """种一条**非候选/无证据**墓碑；`completed_days_ago=None` 表示 `completed_at IS NULL`。

    `recovery_journaled=False` 模拟「日志确认没落地」：`recovery_journaled_at` 为 NULL。
    `requested_at` 固定很久以前，确保保留期只认 `completed_at`。这里写下的
    `journal_ref`/`journal_hash` 是假值，仅用于 pending/blocked/unknown 这类**不会进入
    清理候选**的行；完成态对照行必须用 `_seed_completed_with_evidence` 造真证据。
    """
    workspace_id = f"ws-{_suffix(tag)}"
    completed_at = (
        None if completed_days_ago is None else now - timedelta(days=completed_days_ago)
    )
    journaled_at = completed_at if (recovery_journaled and completed_at is not None) else None
    journal_ref = f"purge-chain/{workspace_id}" if journaled_at is not None else None
    journal_hash = uuid.uuid4().hex * 2 if journaled_at is not None else None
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
    """造一条**证据齐全**的过期完成态墓碑：独立日志 + confirmed outbox + 墓碑三处对齐。

    日志记录的 `workspace_revision` 是删除前版本（3），墓碑是收尾后版本（4），与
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


async def _tombstone_ids(dsn: str) -> list[str]:
    rows = await _fetch_all(
        dsn, "SELECT workspace_id FROM dfc_workspace_tombstone ORDER BY workspace_id"
    )
    return [str(row["workspace_id"]) for row in rows]


# -- A：保留期到点前不得物理删 --------------------------------------------- #


async def _scenario_retention_window(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    # 引导期种入 retention_audit_days="180"，故 cutoff = now - 180 天。
    boundary = await _seed_completed_with_evidence(
        api_db, tag="边界", now=now, journal=journal, completed_days_ago=180.0
    )  # completed_at == cutoff，按 < 判定「未过期」
    inside = await _seed_completed_with_evidence(
        api_db, tag="未到期", now=now, journal=journal, completed_days_ago=179.5
    )
    expired = await _seed_completed_with_evidence(
        api_db, tag="已过期", now=now, journal=journal, completed_days_ago=180.5
    )

    result = await _run_purge(api_db, now=now)
    assert result["retention_days"] == 180
    assert result["deleted"] == 1, result
    assert result["frozen"] == 0 and result["blocked"] == 0, result
    assert result["round_refused"] is None, result

    remaining = set(await _tombstone_ids(api_db))
    assert boundary in remaining, "分界时刻（正好 180 天）被误删，边界必须是 <"
    assert inside in remaining, "未到期墓碑被物理删除"
    assert expired not in remaining, "已过期墓碑没被清掉"


def test_purge_retention_window(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_retention_window(api_db))


# -- B：未完成态与恢复保护闸冻结 ------------------------------------------- #


async def _scenario_frozen_states(api_db: str, tmp_path) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    pending = await _seed_tombstone(
        api_db, tag="pending", now=now, state="pending", phase="cleaning",
        completed_days_ago=400.0,
    )
    blocked = await _seed_tombstone(
        api_db, tag="blocked", now=now, state="blocked", phase="blocked",
        completed_days_ago=400.0,
    )
    unknown = await _seed_tombstone(
        api_db, tag="unknown", now=now, state="unknown", phase="cleanup",
        completed_days_ago=400.0,
    )
    # completed 但恢复保护从未核验：recovery_journaled_at 为 NULL，也不得删。
    unjournaled = await _seed_tombstone(
        api_db, tag="未对账", now=now, state="completed", phase="completed",
        completed_days_ago=400.0, recovery_journaled=False,
    )
    # 对照：真正可删的过期完成态墓碑，证明这一轮清理确实跑过。
    control = await _seed_completed_with_evidence(
        api_db, tag="对照", now=now, journal=journal, completed_days_ago=400.0
    )

    result = await _run_purge(api_db, now=now)
    assert result["deleted"] == 1, result
    assert result["frozen"] == 0, result
    assert result["blocked"] == 0, result
    assert result["round_refused"] is None, result

    remaining = set(await _tombstone_ids(api_db))
    for wid, label in (
        (pending, "pending"),
        (blocked, "blocked"),
        (unknown, "unknown"),
        (unjournaled, "completed 但恢复日志未核验"),
    ):
        assert wid in remaining, f"{label} 墓碑被物理删除了（应冻结）"
    assert control not in remaining, "可删的对照行没被清掉，清理没跑起來"
    # unknown 是冻结态，不能被清理路径顺手改回 completed。
    state = await _fetch_one(
        api_db,
        "SELECT state FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (unknown,),
    )
    assert state is not None and state["state"] == "unknown"


def test_purge_frozen_states(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_frozen_states(api_db, tmp_path))


# -- D：task-40 账实对账 / 备份链 / unknown 可查 ----------------------------- #


async def _seed_fake_completed(
    dsn: str, *, tag: str, now: datetime, completed_days_ago: float = 200.0
) -> str:
    """造「outbox 已确认、独立日志没有对应记录」的完成态墓碑（只用于负例）。"""
    workspace_id = f"ws-{_suffix(tag)}"
    operation_id = f"op-{workspace_id}"
    event_id = operation_id + ":completed"
    request_hash = "0" * 64
    completed_at = now - timedelta(days=completed_days_ago)
    journal_ref = f"missing-log/records.log#{event_id}"
    journal_hash = uuid.uuid4().hex * 2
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
            3,
            request_hash,
            deletion_outbox.EVENT_COMPLETED,
            "{}",
            "confirmed",
            journal_ref,
            journal_hash,
            1,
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
            now - timedelta(days=500),
            4,
            completed_at,
            str(uuid.uuid4()),
            "{}",
            journal_ref,
            journal_hash,
            completed_at,
            "completed",
            "completed",
            "[]",
            3,
            now,
        ),
    )
    return workspace_id


async def _deletion_view(dsn: str, workspace_id: str) -> dict[str, Any]:
    db = Database(dsn, name=f"{_POOL_NAME}-deletion", min_size=1, max_size=2)
    await db.open()
    try:
        return await space.get_deletion(db, {"role": "super"}, workspace_id)
    finally:
        await db.close()


async def _purge_audit_count(dsn: str) -> int:
    row = await _fetch_one(
        dsn,
        "SELECT count(*) AS n FROM dfc_audit WHERE action = %s",
        (purge_service.PURGE_ACTION,),
    )
    return int(row["n"]) if row else 0


async def _scenario_digest_mismatch(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="摘要不一致", now=now, journal=journal, completed_days_ago=400.0
    )
    bogus = uuid.uuid4().hex * 2
    await _execute(
        api_db,
        "UPDATE dfc_workspace_tombstone SET recovery_journal_hash = %s WHERE workspace_id = %s",
        (bogus, workspace_id),
    )
    await _execute(
        api_db,
        "UPDATE dfc_workspace_deletion_outbox SET journal_hash = %s WHERE workspace_id = %s",
        (bogus, workspace_id),
    )

    result = await _run_purge(api_db, now=now)
    assert result["deleted"] == 0, result
    assert result["frozen"] == 1, result
    assert result["blocked"] == 0, result
    assert result["round_refused"] is None, result

    row = await _tombstone_row(api_db, workspace_id)
    assert row is not None
    assert row["state"] == "unknown" and row["phase"] == "frozen", row
    codes = {str(reason.get("code")) for reason in (row["blocked_reasons"] or [])}
    assert "journal_digest_mismatch" in codes, codes
    assert await _purge_audit_count(api_db) == 0

    # 冻结后必须可人工复核：GET 删除进度能读到 unknown 与安全原因。
    view = await _deletion_view(api_db, workspace_id)
    assert view["state"] == "unknown", view
    assert any(
        str(reason.get("code")) == "journal_digest_mismatch"
        for reason in view["blocked_reasons"]
    ), view["blocked_reasons"]

    again = await _run_purge(api_db, now=now)
    assert again["deleted"] == 0, again
    assert workspace_id in await _tombstone_ids(api_db)


async def _scenario_journal_missing(api_db: str) -> None:
    now = timeutil.now()
    workspace_id = await _seed_fake_completed(api_db, tag="日志缺记录", now=now)

    result = await _run_purge(api_db, now=now)
    assert result["deleted"] == 0, result
    assert result["frozen"] == 1, result
    assert result["round_refused"] is None, result

    row = await _tombstone_row(api_db, workspace_id)
    assert row is not None and row["state"] == "unknown", row
    codes = {str(reason.get("code")) for reason in (row["blocked_reasons"] or [])}
    assert "journal_record_missing" in codes, codes
    assert workspace_id in await _tombstone_ids(api_db)
    assert await _purge_audit_count(api_db) == 0


async def _scenario_backup_chain_not_released(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="备份未释放", now=now, journal=journal, completed_days_ago=400.0
    )
    row = await _tombstone_row(api_db, workspace_id)
    assert row is not None
    generation_id = f"gen-{uuid.uuid4().hex[:12]}"
    created_at = row["completed_at"] - timedelta(days=1)
    await _execute(
        api_db,
        "INSERT INTO dfc_backup_catalog_generation ("
        " generation_id, manifest_hash, head_sequence, usable, state, created_at,"
        " recorded_by, checked_at, check_reason)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            generation_id,
            "0" * 64,
            1,
            True,
            "verified",
            created_at,
            "test",
            created_at,
            "",
        ),
    )

    result = await _run_purge(api_db, now=now)
    assert result["deleted"] == 0, result
    assert result["frozen"] == 0, result
    assert result["blocked"] == 1, result
    assert result["round_refused"] is None, result
    assert workspace_id in await _tombstone_ids(api_db)

    # 备份链释放（不再可恢复删除前数据）后，同一行才允许清理。
    await _execute(
        api_db,
        "UPDATE dfc_backup_catalog_generation"
        " SET state = %s, usable = false, released_at = %s, released_by = %s,"
        " release_reason = %s WHERE generation_id = %s",
        ("released", now, "test", "保留期核验完成", generation_id),
    )
    released = await _run_purge(api_db, now=now)
    assert released["deleted"] == 1, released
    assert released["blocked"] == 0, released
    assert workspace_id not in await _tombstone_ids(api_db)
    assert await _purge_audit_count(api_db) == 1


async def _scenario_unknown_queryable(api_db: str) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="unknown可查", now=now, journal=journal, completed_days_ago=400.0
    )
    reason = {"code": "manual_review", "message": "等待人工复核", "at": timeutil.fmt(now)}
    await _execute(
        api_db,
        "UPDATE dfc_workspace_tombstone"
        " SET state = %s, phase = %s, blocked_reasons = %s::jsonb"
        " WHERE workspace_id = %s",
        ("unknown", "frozen", f"[{json.dumps(reason, ensure_ascii=False)}]", workspace_id),
    )

    result = await _run_purge(api_db, now=now)
    assert result["scanned"] == 0, result
    assert result["deleted"] == 0, result
    assert workspace_id in await _tombstone_ids(api_db)

    view = await _deletion_view(api_db, workspace_id)
    assert view["state"] == "unknown", view
    codes = {str(item.get("code")) for item in view["blocked_reasons"]}
    assert "manual_review" in codes, codes


def test_reconcile_digest_mismatch_freezes(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_digest_mismatch(api_db))


def test_journal_record_missing_keeps_tombstone(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_journal_missing(api_db))


def test_backup_chain_not_released_blocks(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_backup_chain_not_released(api_db))


def test_unknown_state_queryable_and_kept(api_db: str, tmp_path) -> None:
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_unknown_queryable(api_db))


# -- C：outbox 重试幂等 ----------------------------------------------------- #


def _key() -> str:
    return str(uuid.uuid4())


def _headers(if_match: str) -> dict[str, str]:
    return {"Idempotency-Key": _key(), "If-Match": if_match}


async def _remove_creator(api: support.Api, token: str, workspace_id: str) -> None:
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    removed = await api.put(
        f"/workspaces/{workspace_id}/members/{detail.data['created_by']}",
        token=token,
        headers=_headers(detail.data["member_etag"]),
        body={
            "status": "removed",
            "module_actions": {},
            "expected_permission_revision": int(detail.data["permission_revision"]),
        },
    )
    assert removed.status == 200, removed.raw


async def _create_workspace(
    api: support.Api, token: str, name: str
) -> dict[str, Any]:
    created = await api.post(
        "/workspaces",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "remark": "", "direction": "datasource"},
    )
    assert created.status == 201, created.raw
    await _remove_creator(api, token, created.data["id"])
    return created.data


async def _outbox_rows(dsn: str, workspace_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT event_id, operation_id, workspace_id, workspace_revision, event_type,"
        " state, attempts, journal_sequence, journal_hash, last_error"
        " FROM dfc_workspace_deletion_outbox WHERE workspace_id = %s ORDER BY created_at",
        (workspace_id,),
    )


async def _tombstone_row(dsn: str, workspace_id: str) -> dict[str, Any] | None:
    return await _fetch_one(
        dsn,
        "SELECT state, phase, revision, workspace_revision, deletion_operation_id,"
        " completed_at, blocked_reasons, recovery_journal_ref, recovery_journal_hash,"
        " recovery_journaled_at"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )


async def _deleted_at(dsn: str, workspace_id: str) -> Any:
    row = await _fetch_one(
        dsn, "SELECT deleted_at FROM dfc_workspace WHERE id = %s", (workspace_id,)
    )
    return None if row is None else row["deleted_at"]


async def _dispatch(dsn: str) -> dict[str, int]:
    db = Database(dsn, name=f"{_POOL_NAME}-dispatch", min_size=1, max_size=2)
    await db.open()
    try:
        return await deletion_outbox.dispatch_once(db, owner="test-dispatcher")
    finally:
        await db.close()


async def _pending_count(dsn: str) -> int:
    db = Database(dsn, name=f"{_POOL_NAME}-count", min_size=1, max_size=2)
    await db.open()
    try:
        return await deletion_outbox.pending_count(db)
    finally:
        await db.close()


async def _scenario_outbox_retry_idempotent(api_db: str, blocked, journal_dir: str) -> None:
    # 第一步：日志目录不可写 → DELETE 503，冻结意图保留为 pending。
    async with support.running_api(api_db, journal_dir=str(blocked)) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间重试幂等")
        attempt = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert attempt.status == 503, attempt.raw
        assert attempt.err == "common.not_ready"

        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1
        assert rows[0]["state"] == "pending"
        assert int(rows[0]["attempts"]) == 1, "JournalUnavailable 后应记一次重试"
        assert rows[0]["last_error"], "失败原因没记进 outbox"
        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "pending"
        assert tomb["recovery_journaled_at"] is None
        assert await _deleted_at(api_db, live["id"]) is None, "冻结未收尾时空间不应被删除"
        pre_audits = await _fetch_all(
            api_db,
            "SELECT id FROM dfc_audit WHERE target_kind = 'workspace'"
            " AND target_id = %s AND action = %s",
            (live["id"], "永久删除业务空间"),
        )
        assert pre_audits == [], "独立日志确认前不得写删除审计"
        op_id = rows[0]["operation_id"]

    # 第二步：把日志换成可用目录，后台 dispatcher 按原 event_id 重试并收尾。
    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        assert journal_service.configured()

        first = await _dispatch(api_db)
        assert first["claimed"] == 1, first
        assert first["confirmed"] == 1, first
        assert first["completed"] == 1, first

        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1, "重试不能新开一条 outbox 行"
        assert rows[0]["state"] == "confirmed"
        assert rows[0]["event_id"].endswith(":completed")
        assert rows[0]["event_id"].split(":")[0] == op_id, "重试必须沿用原 operation_id"
        assert int(rows[0]["journal_sequence"]) == 1

        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "completed"
        assert tomb["recovery_journaled_at"] is not None
        assert tomb["recovery_journal_hash"] == rows[0]["journal_hash"]
        assert await _deleted_at(api_db, live["id"]) is not None, "重试收尾后空间应已删除"

        service = journal_service.service()
        assert await service.verify_chain() == 1, "只该追加一条恢复日志"
        assert (await service.head())["sequence"] == 1

        assert await _pending_count(api_db) == 0

        # 第三次：再次派发必须什么都不做（没有可领取的开放行）。
        again = await _dispatch(api_db)
        assert again == {
            "claimed": 0,
            "confirmed": 0,
            "completed": 0,
            "quarantine": 0,
            "retry": 0,
        }, again
        # 重复收尾也不能再追加日志、不能再改墓碑版本。
        row_snapshot = await _tombstone_row(api_db, live["id"])
        assert row_snapshot["revision"] == tomb["revision"]
        assert (await service.head())["sequence"] == 1
        assert await service.verify_chain() == 1

        # 成功收尾应当落一条「永久删除业务空间」审计，且只一条（不因重试重复）。
        audits = await _fetch_all(
            api_db,
            "SELECT action FROM dfc_audit WHERE target_kind = 'workspace'"
            " AND target_id = %s AND action = %s",
            (live["id"], "永久删除业务空间"),
        )
        assert len(audits) == 1, f"删除审计条数应为 1，实得 {len(audits)}"


def test_outbox_retry_idempotent(api_db: str, tmp_path) -> None:
    blocked = tmp_path / "journal-not-a-dir"
    blocked.write_bytes(b"")
    journal_dir = tmp_path / "journal-ok"
    support.run(
        lambda: _scenario_outbox_retry_idempotent(api_db, blocked, str(journal_dir))
    )
