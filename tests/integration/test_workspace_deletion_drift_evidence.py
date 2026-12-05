# -*- coding: utf-8 -*-
"""task-42：confirmed 收尾的「漂移可归因证据链」回归（部署与运维 §6.2 裁决）。

与 `test_workspace_deletion_outbox_recovery.py` 互补：那边钉「不可归因 → blocked」，
这里钉「证据完整 → 可以收尾」，以及「证据缺失（空间行没了、又没有本次删除的收尾
审计）→ 绝不 completed」。

覆盖：

  B **可归因的收尾**：冻结后空间已按本次 `operation_id` 落下 `deleted_at`（模拟
    收尾进行到一半崩溃），审计里也有对应的 `永久删除业务空间`（after_revision 正是
    当前 head、change_summary 带 operation_id）→ 对账只补记墓碑，不再 bump 版本、
    不再写第二条审计；`audit_snapshot.deletion_evidence` 留下完整证据链供 purge 使用。
  C **证据缺失**：空间行已不存在、审计里也没有本次删除的收尾证据 → blocked，
    墓碑 unknown，不写 completed。
  D **幂等**：重跑对账 scanned=0，不追加恢复日志、不重复审计。
"""
from __future__ import annotations

import json
import uuid

import support

from dfc.services.workspace import deletion_outbox, journal_service

from test_workspace_deletion_outbox_recovery import (
    _audits,
    _create_workspace,
    _deleted_at,
    _execute,
    _fetch_one,
    _freeze_and_confirm,
    _key,
    _outbox_rows,
    _reconcile,
    _seed_confirmed_row,
    _tombstone_row,
)

_TABLE_SPACE = "dfc_workspace"


async def _pending_intent(api_db: str, blocked, name: str):
    """日志不可用时发起删除：拿到 pending 墓碑 + pending outbox（冻结 revision=1）。"""
    async with support.running_api(api_db, journal_dir=str(blocked)) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, name)
        attempt = await api.delete(
            f"/workspaces/{live['id']}",
            token=admin,
            headers={"Idempotency-Key": _key(), "If-Match": live["etag"]},
        )
        assert attempt.status == 503, attempt.raw
        assert attempt.err == "common.not_ready", attempt.err
    rows = await _outbox_rows(api_db, live["id"])
    assert len(rows) == 1 and rows[0]["state"] == "pending", rows
    tomb = await _tombstone_row(api_db, live["id"])
    assert tomb is not None and int(tomb["workspace_revision"]) == 1, tomb
    return live["id"], rows[0]["operation_id"], live


async def _write_finalize_audit(api_db: str, workspace_id: str, operation_id: str, head: int) -> None:
    """模拟 finalize_deletion 已写下的那条审计（收尾证据本体）。"""
    await _execute(
        api_db,
        "INSERT INTO dfc_audit (ts, account, name, role, action, target, result, ip,"
        " target_kind, target_id, workspace_id, before_revision, after_revision,"
        " change_summary) VALUES (now(), 'admin', 'admin', 'super', '永久删除业务空间',"
        " %s, 'ok', '127.0.0.1', 'workspace', %s, %s, %s, %s, %s::jsonb)",
        (
            f"空间可归因（{workspace_id}）",
            workspace_id,
            workspace_id,
            head - 1,
            head,
            json.dumps({"deletion_operation_id": operation_id}),
        ),
    )


async def _scenario_attributable_completes(api_db: str, blocked, journal_dir) -> None:
    workspace_id, operation_id, _live = await _pending_intent(api_db, blocked, "空间可归因收尾")

    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        confirmed = await _freeze_and_confirm(api_db, f"{operation_id}:completed")
        assert str(confirmed["state"]) == "confirmed", confirmed

        # 模拟「finalize_deletion 已把空间收尾，但墓碑还没来得及 completed」的崩溃现场。
        await _execute(
            api_db,
            "UPDATE dfc_workspace SET revision = 2, deleted_at = now(),"
            " deletion_operation_id = %s, deletion_phase = 'completed',"
            " deletion_requested_by = 'admin', deletion_revision = 1 WHERE id = %s",
            (operation_id, workspace_id),
        )
        await _write_finalize_audit(api_db, workspace_id, operation_id, head=2)

        outcome = await _reconcile(api_db)
        assert outcome == {
            "scanned": 1,
            "completed": 1,
            "quarantine": 0,
            "blocked": 0,
            "retry": 0,
        }, (outcome, await _fetch_one(
            api_db,
            "SELECT blocked_reasons, audit_snapshot FROM dfc_workspace_tombstone"
            " WHERE workspace_id = %s",
            (workspace_id,),
        ))

        service = journal_service.service()
        assert await service.verify_chain() == 1, "补记墓碑不追加日志"
        assert (await service.head())["sequence"] == 1

        tomb = await _tombstone_row(api_db, workspace_id)
        assert tomb is not None
        assert tomb["state"] == "completed", tomb
        assert tomb["phase"] == "completed", tomb
        assert int(tomb["workspace_revision"]) == 2, "补记不改收尾当时的版本"
        assert str(tomb["deletion_operation_id"]) == operation_id
        assert tomb["recovery_journal_hash"], tomb

        detail = await _fetch_one(
            api_db,
            "SELECT audit_snapshot FROM dfc_workspace_tombstone WHERE workspace_id = %s",
            (workspace_id,),
        )
        evidence = (detail["audit_snapshot"] or {}).get("deletion_evidence") or {}
        assert evidence.get("schema") == deletion_outbox.DRIFT_EVIDENCE_SCHEMA, evidence
        assert evidence.get("result") == "attributable", evidence
        assert evidence.get("attribution", {}).get("kind") == "own_finalize_bump", evidence
        assert evidence.get("frozen_revision") == 1, evidence
        assert evidence.get("observed_head_revision") == 2, evidence
        assert evidence.get("journal", {}).get("record_hash"), evidence

        # 只补记，不重复 bump、不重复审计。
        audits = await _audits(api_db, workspace_id)
        assert len(audits) == 1, f"收尾审计不应重复，实得 {len(audits)}"
        assert await _deleted_at(api_db, workspace_id) is not None

        # 重复对账：没有可做的行，也不写任何东西。
        again = await _reconcile(api_db)
        assert again == {
            "scanned": 0,
            "completed": 0,
            "quarantine": 0,
            "blocked": 0,
            "retry": 0,
        }, again
        assert len(await _audits(api_db, workspace_id)) == 1

    async with support.running_api(api_db, journal_dir=str(journal_dir)) as api:
        admin = await api.login_token(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)
        status = await api.get(f"/workspaces/{workspace_id}/deletion", token=admin)
        assert status.status == 200, status.raw
        assert status.data["state"] == "completed", status.raw
        assert status.data["phase"] == "completed", status.raw
        assert status.data["blocked_reasons"] == [], status.raw
        gone = await api.get(f"/workspaces/{workspace_id}", token=admin)
        assert gone.status == 404, gone.raw
        assert gone.err == "workspace.not_found", gone.err


async def _scenario_missing_row_without_chain_blocks(api_db: str, journal_dir) -> None:
    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        journal_service.reset()
        # 已确认事件 + 墓碑都在，但空间行从来不存在，审计里也没有本次删除的收尾证据。
        workspace_id, operation_id = await _seed_confirmed_row(
            api_db, tag="行缺失无证据", journal_revision=3
        )
        await _execute(
            api_db,
            "INSERT INTO dfc_workspace_tombstone ("
            " workspace_id, workspace_name, deletion_operation_id, idempotency_key,"
            " request_hash, requested_by, requested_at, workspace_revision, audit_event_id,"
            " audit_snapshot, state, phase, blocked_reasons, revision, updated_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, now(), %s, %s, %s::jsonb,"
            " %s, %s, %s::jsonb, %s, now())",
            (
                workspace_id,
                "空间行缺失无证据",
                operation_id,
                str(uuid.uuid4()),
                "0" * 64,
                "admin",
                3,
                str(uuid.uuid4()),
                "{}",
                "pending",
                "cleaning",
                "[]",
                1,
            ),
        )

        outcome = await _reconcile(api_db)
        assert outcome["scanned"] == 1, outcome
        assert outcome["blocked"] == 1, outcome
        assert outcome["completed"] == 0, outcome
        assert outcome["quarantine"] == 0, outcome

        tomb = await _tombstone_row(api_db, workspace_id)
        assert tomb is not None, "墓碑必须还在（意图不能被抹掉）"
        assert tomb["state"] == "unknown", tomb
        assert tomb["state"] != "completed"
        detail = await _fetch_one(
            api_db,
            "SELECT blocked_reasons, audit_snapshot FROM dfc_workspace_tombstone"
            " WHERE workspace_id = %s",
            (workspace_id,),
        )
        codes = {
            str(item.get("code"))
            for item in (detail["blocked_reasons"] or [])
            if isinstance(item, dict)
        }
        assert "head_revision_drift_unattributed" in codes, detail["blocked_reasons"]
        evidence = (detail["audit_snapshot"] or {}).get("deletion_evidence") or {}
        assert evidence.get("result") == "unattributable", evidence
        assert evidence.get("attribution", {}).get("kind") == "row_missing_without_evidence", evidence

        row = (await _outbox_rows(api_db, workspace_id))[0]
        assert row["state"] == "confirmed", row
        assert row["last_error"] is None
        assert len(await _audits(api_db, workspace_id)) == 0, "不得假装完成"


def test_reconcile_completes_with_attributable_evidence(api_db: str, tmp_path) -> None:
    blocked = tmp_path / "journal-not-a-dir"
    blocked.write_bytes(b"")
    journal_dir = tmp_path / "journal-ok"
    support.run(lambda: _scenario_attributable_completes(api_db, blocked, journal_dir))


def test_reconcile_refuses_completion_without_evidence_chain(api_db: str, tmp_path) -> None:
    journal_dir = tmp_path / "journal-ok"
    support.run(lambda: _scenario_missing_row_without_chain_blocks(api_db, journal_dir))
