"""墓碑清理的**部署级备份代次闸门**（设计 部署与运维 §6.1/§6.4、契约「空间删除终态」）。

**验的是什么。** `backup_protection` 只看 PG 镜像里「这一代是否还引用该空间」；它把
「一张代都没有」当空真。可是设计写的是「删除不得早于所有可恢复备份链到期」——部署里
到底有没有在保留期内的恢复点，只能问文件 backup catalog 的 HEAD。本文件钉住这条
部署级闸门（`dfc/services/workspace/purge.py::catalog_gate`）：

  A **有在保留期内的最新代 → 放行。** catalog 配好、HEAD 指向 verified+usable 且
    `created_at` 晚于保留期分界，过期墓碑被物理删除，`blocked == 0`。
  B **一张代都没有 → 拒绝。** catalog 目录存在但没有 HEAD，墓碑保留，
    `blocked == 1`，`blocked_reasons[0].code == "workspace.purge_backup_generation_missing"`，
    且不写审计。
  C **最新代早于保留期分界 → 拒绝。** 代次创建于 200 天前、保留期 180 天，链已到期，
    墓碑保留，`code == "workspace.purge_backup_generation_expired"`。

闸门只在 `DFC_BACKUP_CATALOG_DIR` 已配置时生效；未配置的部署沿用镜像判定，那部分由
`test_workspace_purge_chain.py` 覆盖（它的完成态场景不种任何代，必须继续放行）。

**真实往返**：备份代由 `backup_catalog` 真实 `create_generation` → `verify_generation`
（回读文件比 sha256）→ `promote` 造出来，不是手写 JSON；墓碑证据用真实
`journal_service.append` + 真实 confirmed outbox 行（与 `space.finalize_deletion` 的
写入顺序一致）。
"""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.system import backup_catalog
from dfc.services.workspace import deletion_outbox, journal_service
from dfc.services.workspace import purge as purge_service
from dfc.store.pg import Database

_POOL_NAME = "dfc-test-purge-backup-gate"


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


async def _run_purge(dsn: str, *, now: datetime | None = None) -> dict[str, Any]:
    db = Database(dsn, name=_POOL_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        return await purge_service.purge_completed_tombstones(db, now=now)
    finally:
        await db.close()


async def _seed_completed_with_evidence(
    dsn: str, *, tag: str, now: datetime, journal: Any, completed_days_ago: float = 200.0
) -> str:
    """造一条证据齐全的过期完成态墓碑：独立日志 + confirmed outbox + 墓碑三处对齐。"""
    workspace_id = f"ws-{tag}-{uuid.uuid4().hex[:8]}"
    operation_id = f"op-{workspace_id}"
    requested_at = now - timedelta(days=500)
    completed_at = now - timedelta(days=completed_days_ago)
    revision = 3
    request_hash = "0" * 64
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


async def _purge_audit_count(dsn: str) -> int:
    rows = await _fetch_all(
        dsn,
        "SELECT count(*) AS n FROM dfc_audit WHERE action = %s",
        (purge_service.PURGE_ACTION,),
    )
    return int(rows[0]["n"]) if rows else 0


def _make_generation(root: Path, *, created_at: datetime) -> str:
    """真造一代：落文件 → 回读比 sha256 → 推进 HEAD。返回 generation_id。"""
    catalog = backup_catalog.open_catalog(root)
    assert catalog is not None
    staging = root / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    payload = b"purge-gate-fixture-dump"
    (staging / "base.dump").write_bytes(payload)
    generation = catalog.create_generation(
        [
            {
                "kind": "pg_dump",
                "ref": "base.dump",
                "sha256": hashlib.sha256(payload).hexdigest(),
                "size_bytes": len(payload),
            }
        ],
        now=created_at,
    )
    verified = catalog.verify_generation(generation["generation_id"], root=staging, now=created_at)
    assert verified["usable"], verified
    catalog.promote(generation["generation_id"], now=created_at)
    return str(generation["generation_id"])


# -- A：最新代在保留期内 → 放行 -------------------------------------------- #


async def _scenario_generation_fresh(api_db: str, catalog_dir: Path) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    generation_id = _make_generation(catalog_dir, created_at=now - timedelta(days=1))
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="代次新鲜", now=now, journal=journal
    )

    result = await _run_purge(api_db, now=now)
    assert result["backup_gate_mode"] == "catalog", result
    assert result["round_refused"] is None, result
    assert result["blocked"] == 0, result
    assert result["blocked_reasons"] == [], result
    assert result["deleted"] == 1, result
    assert workspace_id not in await _tombstone_ids(api_db)
    assert await _purge_audit_count(api_db) == 1
    assert generation_id  # 只为说明用的是真实 HEAD，不是常量


# -- B：一张代都没有 → 拒绝 ------------------------------------------------ #


async def _scenario_no_generation(api_db: str, catalog_dir: Path) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    catalog_dir.mkdir(parents=True, exist_ok=True)  # 目录在，但 HEAD 空
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="无代次", now=now, journal=journal
    )

    result = await _run_purge(api_db, now=now)
    assert result["backup_gate_mode"] == "catalog", result
    assert result["round_refused"] is None, result
    assert result["deleted"] == 0, result
    assert result["blocked"] == 1, result
    assert [item["code"] for item in result["blocked_reasons"]] == [
        "workspace.purge_backup_generation_missing"
    ], result
    assert result["blocked_reasons"][0]["reason"] == purge_service.REASON_GENERATION_MISSING
    assert workspace_id in await _tombstone_ids(api_db), "无可用备份代时不得清理墓碑"
    assert await _purge_audit_count(api_db) == 0


# -- C：最新代早于保留期分界 → 拒绝 ---------------------------------------- #


async def _scenario_generation_expired(api_db: str, catalog_dir: Path) -> None:
    now = timeutil.now()
    journal = journal_service.service()
    # 引导期种入 retention_audit_days="180"，200 天前的代已在保留期外。
    _make_generation(catalog_dir, created_at=now - timedelta(days=200))
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="代次过期", now=now, journal=journal
    )

    result = await _run_purge(api_db, now=now)
    assert result["backup_gate_mode"] == "catalog", result
    assert result["retention_days"] == 180, result
    assert result["round_refused"] is None, result
    assert result["deleted"] == 0, result
    assert result["blocked"] == 1, result
    assert [item["code"] for item in result["blocked_reasons"]] == [
        "workspace.purge_backup_generation_expired"
    ], result
    assert result["blocked_reasons"][0]["reason"] == purge_service.REASON_GENERATION_EXPIRED
    assert workspace_id in await _tombstone_ids(api_db), "备份链已到期不得等于可以清理"
    assert await _purge_audit_count(api_db) == 0


# -- D：没配 catalog 的部署走镜像判定（作用域声明） ------------------------ #


async def _scenario_mirror_mode(api_db: str) -> None:
    """没有 `DFC_BACKUP_CATALOG_DIR` 时，闸门不生效——**这条要显式钉住**。

    现状是设计允许的口径（`backup_protection` 模块注释第 5 条：没有任何一代 =
    该部署没有可恢复备份链，条件空真），PG 镜像里若有未释放的引用仍会拦住。钉住它是
    为了让「以后要不要改成无 catalog 一律拒绝」变成一次有意识的决定，而不是被悄悄
    放宽或悄悄收紧。
    """
    now = timeutil.now()
    journal = journal_service.service()
    workspace_id = await _seed_completed_with_evidence(
        api_db, tag="镜像判定", now=now, journal=journal
    )

    result = await _run_purge(api_db, now=now)
    assert result["backup_gate_mode"] == "mirror", result
    assert result["deleted"] == 1, result
    assert result["blocked"] == 0, result
    assert workspace_id not in await _tombstone_ids(api_db)


# -- 用例入口 -------------------------------------------------------------- #


def test_purge_gate_allows_when_generation_is_fresh(
    api_db: str, tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("DFC_BACKUP_CATALOG_DIR", str(tmp_path / "catalog"))
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_generation_fresh(api_db, tmp_path / "catalog"))


def test_purge_gate_refuses_without_generation(api_db: str, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("DFC_BACKUP_CATALOG_DIR", str(tmp_path / "catalog"))
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_no_generation(api_db, tmp_path / "catalog"))


def test_purge_gate_refuses_expired_generation(api_db: str, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("DFC_BACKUP_CATALOG_DIR", str(tmp_path / "catalog"))
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_generation_expired(api_db, tmp_path / "catalog"))


def test_purge_without_catalog_uses_mirror_evidence(api_db: str, tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("DFC_BACKUP_CATALOG_DIR", raising=False)
    with support.journal_settings(
        str(tmp_path / "journal"), key=support.JOURNAL_TEST_KEY
    ):
        journal_service.reset()
        support.run(lambda: _scenario_mirror_mode(api_db))
