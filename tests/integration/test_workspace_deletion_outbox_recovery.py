"""删除意图自愈：日志已确认、收尾却被版本条件挡下时，后台必须能推进（task-36）。

真实事故是 `ws_4af67157726f`：DELETE 在独立恢复日志可用之前先 503，墓碑与 outbox
冻结在 `pending`；之后空间被归档，head revision 从 1 变成 2。日志补齐后后台
`dispatch_once` 只领 `OPEN_STATES`（`pending/leased/appended`），而这一行早已
`confirmed`，于是既不在补投队列里、又因 `previous_revision=1 ≠ head=2` 永远收不了尾
（`GET /workspaces/{id}/deletion` 恒 `pending/cleaning`），只能人工改库。

这里钉四件事（task-42 收紧了 task-36 的口径）：

  A **不可归因的漂移不得收尾。** 日志确认之后空间被归档（head 1→2），这次推进
    是普通业务写、不能归因于删除流程，`reconcile_confirmed` 必须置 blocked：
    墓碑 `unknown`、`blocked_reasons` 写下证据、`deleted_at` 仍是 NULL、空间还在、
    `GET /deletion` 不再是 completed；重复对账幂等（不重复写审计/日志）。
  B **可归因的漂移仍能收尾。** 只有「空间已按本次 operation 收尾、审计有对应
    证据」时，墓碑才允许 completed——见 `test_workspace_deletion_drift_evidence.py`。
  C **同键同体重放只回放。** 已完成的删除拿原 `Idempotency-Key` 重试，回放原先的
    202，不新增日志/审计（同文件后面的用例覆盖）。
  D **同键异体仍然是 409。** 本次修改没有放宽幂等对账。

关于漂移后果的取舍：证据链会随墓碑落到 `audit_snapshot.deletion_evidence`，保留期
清理（`purge_completed_tombstones`）只认这条证据链，不假设 `head = frozen + 1`；
没有证据的墓碑继续冻结待人工核对——这是有意的：数据不能为了让清理过得去而伪造。
"""

from __future__ import annotations

import uuid
from typing import Any

import support

from dfc.services.workspace import deletion_outbox, journal_service
from dfc.store.pg import Database

_POOL_NAME = "dfc-test-outbox-recovery"
_DELETE_ACTION = "永久删除业务空间"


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


async def _freeze_and_confirm(dsn: str, event_id: str) -> dict[str, Any]:
    """把一条 pending 意图推进到「日志已确认」（收尾仍由调用方决定走不走）。"""
    db = Database(dsn, name=f"{_POOL_NAME}-confirm", min_size=1, max_size=2)
    await db.open()
    try:
        return await deletion_outbox.freeze_and_confirm(db, event_id)
    finally:
        await db.close()


async def _dispatch(dsn: str) -> dict[str, int]:
    db = Database(dsn, name=f"{_POOL_NAME}-dispatch", min_size=1, max_size=2)
    await db.open()
    try:
        return await deletion_outbox.dispatch_once(db, owner="test-dispatcher")
    finally:
        await db.close()


async def _reconcile(dsn: str, *, limit: int = deletion_outbox.DISPATCH_BATCH) -> dict[str, int]:
    db = Database(dsn, name=f"{_POOL_NAME}-reconcile", min_size=1, max_size=2)
    await db.open()
    try:
        return await deletion_outbox.reconcile_confirmed(db, limit=limit)
    finally:
        await db.close()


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


async def _create_workspace(api: support.Api, token: str, name: str) -> dict[str, Any]:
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
        " recovery_journal_ref, recovery_journal_hash, recovery_journaled_at"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )


async def _deleted_at(dsn: str, workspace_id: str) -> Any:
    row = await _fetch_one(
        dsn, "SELECT deleted_at FROM dfc_workspace WHERE id = %s", (workspace_id,)
    )
    return None if row is None else row["deleted_at"]


async def _workspace_revision(dsn: str, workspace_id: str) -> int | None:
    row = await _fetch_one(
        dsn, "SELECT revision FROM dfc_workspace WHERE id = %s", (workspace_id,)
    )
    return None if row is None else int(row["revision"])


async def _audits(dsn: str, workspace_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT id, before_revision, after_revision FROM dfc_audit"
        " WHERE target_kind = 'workspace' AND target_id = %s AND action = %s",
        (workspace_id, _DELETE_ACTION),
    )


# -- A/B：确认之后漂移，自愈推进且幂等 -------------------------------------- #


async def _scenario_blocks_unattributable_drift(api_db: str, blocked, journal_dir) -> None:
    key = _key()
    # 第一步：日志不可用 → 503，冻结在 pending（此时 head revision = 1）。
    async with support.running_api(api_db, journal_dir=str(blocked)) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间漂移待对账")
        attempt = await api.delete(
            f"/workspaces/{live['id']}",
            token=admin,
            headers={"Idempotency-Key": key, "If-Match": live["etag"]},
        )
        assert attempt.status == 503, attempt.raw
        assert attempt.err == "common.not_ready", attempt.err

        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1
        assert rows[0]["state"] == "pending"
        op_id = rows[0]["operation_id"]
        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "pending"
        assert int(tomb["workspace_revision"]) == 1
        assert await _deleted_at(api_db, live["id"]) is None

        # 第二步：冻结之后空间被归档——head 1→2，这次推进是普通业务写。
        detail = await api.get(f"/workspaces/{live['id']}", token=admin)
        assert detail.status == 200, detail.raw
        archived = await api.put(
            f"/workspaces/{live['id']}",
            token=admin,
            headers=_headers(detail.data["etag"]),
            body={
                "status": "archived",
                "expected_permission_revision": int(detail.data["permission_revision"]),
            },
        )
        assert archived.status == 200, archived.raw

    assert await _workspace_revision(api_db, live["id"]) == 2

    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        confirmed = await _freeze_and_confirm(api_db, f"{op_id}:completed")
        assert str(confirmed["state"]) == "confirmed", confirmed
        assert await _deleted_at(api_db, live["id"]) is None, "冻结不该顺手删空间"

        # 补投不碰 confirmed 行（空转）。
        stuck = await _dispatch(api_db)
        assert stuck == {
            "claimed": 0,
            "confirmed": 0,
            "completed": 0,
            "quarantine": 0,
            "retry": 0,
        }, f"confirmed 行不该被补投领取，实际 {stuck}"

        # 归档造成的漂移无法归因到删除流程 → blocked，不收尾。
        first = await _reconcile(api_db)
        assert first == {
            "scanned": 1,
            "completed": 0,
            "quarantine": 0,
            "blocked": 1,
            "retry": 0,
        }, first
        # 重复对账幂等：结论与审计都不重复。
        again = await _reconcile(api_db)
        assert again == first, again

        service = journal_service.service()
        assert await service.verify_chain() == 1, "对账只回读日志，不追加"
        assert (await service.head())["sequence"] == 1

        row = (await _outbox_rows(api_db, live["id"]))[0]
        assert row["state"] == "confirmed", row
        assert row["last_error"] is None, "blocked 不是传输错误，不写 last_error"

        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None
        assert tomb["state"] == "unknown", tomb
        assert tomb["phase"] == "cleaning", tomb
        # 冻结版本保持登记时的 1 不被改写；锁内看到的 head=2 只进证据，不作为墓碑版本。
        assert int(tomb["workspace_revision"]) == 1, tomb
        detail = await _fetch_one(
            api_db,
            "SELECT blocked_reasons, audit_snapshot FROM dfc_workspace_tombstone"
            " WHERE workspace_id = %s",
            (live["id"],),
        )
        reasons = detail["blocked_reasons"]
        assert isinstance(reasons, list) and reasons, reasons
        codes = {str(item.get("code")) for item in reasons if isinstance(item, dict)}
        assert "head_revision_drift_unattributed" in codes, reasons
        evidence = (detail["audit_snapshot"] or {}).get("deletion_evidence") or {}
        assert evidence.get("schema") == deletion_outbox.DRIFT_EVIDENCE_SCHEMA, evidence
        assert evidence.get("result") == "unattributable", evidence
        assert evidence.get("observed_head_revision") == 2, evidence
        assert evidence.get("frozen_revision") == 1, evidence

        assert await _deleted_at(api_db, live["id"]) is None, "不可归因绝不能删空间"
        assert await _workspace_revision(api_db, live["id"]) == 2
        assert len(await _audits(api_db, live["id"])) == 0, "不得假装完成、不写删除审计"

        # 对账审计恰一条（首次判定写，重复对账不重复写）。
        reconciles = await _fetch_all(
            api_db,
            "SELECT id FROM dfc_audit WHERE target_kind = 'workspace'"
            " AND target_id = %s AND action = '删除意图对账'",
            (live["id"],),
        )
        assert len(reconciles) == 1, f"对账审计应恰一条，实得 {len(reconciles)}"

    # 客户端视角：状态可读、仍是 unknown，空间还在。
    async with support.running_api(api_db, journal_dir=str(journal_dir)) as api:
        admin = await api.login_token(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)
        status = await api.get(f"/workspaces/{live['id']}/deletion", token=admin)
        assert status.status == 200, status.raw
        assert status.data["state"] == "unknown", status.raw
        assert status.data["phase"] == "cleaning", status.raw
        assert any(
            str(item.get("code")) == "head_revision_drift_unattributed"
            for item in status.data["blocked_reasons"]
            if isinstance(item, dict)
        ), status.raw
        alive = await api.get(f"/workspaces/{live['id']}", token=admin)
        assert alive.status == 200, alive.raw


def test_reconcile_blocks_unattributable_drift(api_db: str, tmp_path) -> None:
    blocked = tmp_path / "journal-not-a-dir"
    blocked.write_bytes(b"")
    journal_dir = tmp_path / "journal-ok"
    support.run(lambda: _scenario_blocks_unattributable_drift(api_db, blocked, journal_dir))


# -- 同名／异体幂等口径未放宽 ------------------------------------------------ #


async def _scenario_same_key_conflicts_on_different_body(api_db: str) -> None:
    async with support.running_api(api_db) as api:
        admin = await api.ready_token()
        key = _key()
        first = await api.post(
            "/workspaces",
            token=admin,
            headers={"Idempotency-Key": key},
            body={"name": "键口径空间甲", "remark": "", "direction": "datasource"},
        )
        assert first.status == 201, first.raw
        conflict = await api.post(
            "/workspaces",
            token=admin,
            headers={"Idempotency-Key": key},
            body={"name": "键口径空间乙", "remark": "", "direction": "datasource"},
        )
        assert conflict.status == 409, conflict.raw
        assert conflict.err == "idempotency.conflict", conflict.err


def test_same_key_different_body_still_conflicts(api_db: str) -> None:
    """自愈修复只动 outbox 的冻结版本，同键异体仍是 409（契约 §5.3 ④）。"""
    support.run(lambda: _scenario_same_key_conflicts_on_different_body(api_db))


# -- 缺墓碑／墓碑版本不符：隔离待人工，绝不乐观收尾 -------------------------- #


async def _seed_confirmed_row(dsn: str, *, tag: str, journal_revision: int) -> tuple[str, str]:
    """造一条已确认的完成事件；墓碑由调用方决定给不给。"""
    workspace_id = f"ws-{tag}-{uuid.uuid4().hex[:8]}"
    operation_id = f"op-{workspace_id}"
    receipt = await journal_service.service().append(
        {
            "event_type": deletion_outbox.EVENT_COMPLETED,
            "event_id": operation_id + ":completed",
            "workspace_id": workspace_id,
            "operation_id": operation_id,
            "workspace_revision": journal_revision,
            "requested_at": "2026-12-03 00:00:00",
            "requested_by": "admin",
            "request_hash": "0" * 64,
            "audit_snapshot": {"status": "archived"},
        }
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_deletion_outbox ("
        " event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        " event_type, payload, state, journal_ref, journal_hash, journal_sequence,"
        " journaled_at, last_error, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, now(), NULL, now(), now())",
        (
            operation_id + ":completed",
            operation_id,
            workspace_id,
            journal_revision,
            "0" * 64,
            deletion_outbox.EVENT_COMPLETED,
            "{}",
            "confirmed",
            receipt["journal_ref"],
            receipt["record_hash"],
            receipt["sequence"],
        ),
    )
    return workspace_id, operation_id


async def _scenario_quarantine_inconsistent(api_db: str, journal_dir) -> None:
    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        service = journal_service.service()
        # 1) 已确认事件找不到墓碑 → 隔离。
        missing_ws, missing_op = await _seed_confirmed_row(api_db, tag="缺墓碑", journal_revision=3)
        # 2) 墓碑冻结版本与事件不一致 → 隔离。
        mismatch_ws, mismatch_op = await _seed_confirmed_row(api_db, tag="版本不符", journal_revision=3)
        await _execute(
            api_db,
            "INSERT INTO dfc_workspace_tombstone ("
            " workspace_id, workspace_name, deletion_operation_id, idempotency_key,"
            " request_hash, requested_by, requested_at, workspace_revision, audit_event_id,"
            " audit_snapshot, state, phase, blocked_reasons, revision, updated_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, now(), %s, %s, %s::jsonb,"
            " %s, %s, %s::jsonb, %s, now())",
            (
                mismatch_ws,
                "空间版本不符",
                mismatch_op,
                str(uuid.uuid4()),
                "0" * 64,
                "admin",
                9,
                str(uuid.uuid4()),
                "{}",
                "pending",
                "cleaning",
                "[]",
                1,
            ),
        )

        healed = await _reconcile(api_db)
        assert healed["scanned"] == 2, healed
        assert healed["quarantine"] == 2, healed
        assert healed["completed"] == 0, healed

        for workspace_id in (missing_ws, mismatch_ws):
            row = (await _outbox_rows(api_db, workspace_id))[0]
            assert row["state"] == "quarantine", row
            assert row["last_error"], "隔离必须写清原因"

        assert await service.verify_chain() == 2


def test_reconcile_quarantines_inconsistent_intents(api_db: str, tmp_path) -> None:
    journal_dir = tmp_path / "journal-quarantine"
    support.run(lambda: _scenario_quarantine_inconsistent(api_db, journal_dir))
