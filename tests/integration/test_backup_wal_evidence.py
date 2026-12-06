"""备份 WAL/LSN 证据的集成测试（task-137）：真库采集 → 落 catalog → 恢复前校验。

覆盖：
1. `run_backup` 对真库采集 WAL 证据：`row["wal"]` 带合法 LSN / timeline，且**同一份
   证据**进了 catalog manifest 的 `extra.wal`（`verify_interval` 能通过）；
2. 证据被篡改成「checkpoint 晚于 start」⇒ `run_drill` 在**建隔离库之前**就拒绝，
   返回 `wal_discontinuous`，且没有留下隔离库（证明恢复被拦住而不是先灌库再发现）；
3. 证据自洽时 `run_drill` 照常恢复成功，detail 里写明 WAL 是否被校验过。

边界：本文件**不**验证真 WAL 归档/跨机回读/PITR —— 那三件事本仓库未实现（见
`dfc/services/system/wal_continuity.py` 模块说明与 `docs/impl/subagents/wal-lsn.md`）。
`pg_control_checkpoint()` 需要足够权限，取不到时证据只带 start_lsn + error，属于
「跳过校验」而非失败：用例按采集结果分支断言，不假设一定拿到 checkpoint。
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Awaitable, Callable

import pytest

import support
from dfc.cli import backup as cli
from dfc.services.system import backup_catalog, wal_continuity
from dfc.store.pg import Database

Scenario = Callable[[Database], Awaitable[None]]

LSN_RE = re.compile(r"^[0-9A-F]+/[0-9A-F]+$")


def _run(api_db: str, scenario: Scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="test-backup-wal", min_size=1, max_size=3)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


def _require_tools() -> Path:
    try:
        return cli.resolve_pq_bin(None)
    except cli.BackupToolMissing as exc:  # pragma: no cover - 依赖本机工具链
        pytest.skip(f"本机没有 pg_dump/pg_restore，跳过真实工具链验证：{exc}")


def _catalog(tmp_path: Path) -> backup_catalog.Catalog:
    catalog = backup_catalog.open_catalog(tmp_path / "catalog")
    assert catalog is not None
    return catalog


async def _backup(
    db: Database, api_db: str, staging: Path, catalog: backup_catalog.Catalog
) -> dict[str, Any]:
    return await cli.run_backup(
        db,
        kind="full",
        staging=staging,
        pq_bin=_require_tools(),
        dsn=api_db,
        owner="test-wal",
        retention_days=30,
        catalog=catalog,
    )


# ---------------------------------------------------------------------------
# 1) 采集并登记
# ---------------------------------------------------------------------------
def test_run_backup_records_wal_evidence_in_catalog(api_db: str, tmp_path: Path) -> None:
    _require_tools()
    staging = tmp_path / "staging"
    catalog = _catalog(tmp_path)
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        rows["row"] = await _backup(db, api_db, staging, catalog)

    _run(api_db, _scenario)
    row = rows["row"]
    assert row["state"] == "succeeded"

    wal = row["wal"]
    assert set(wal) == {
        "start_lsn",
        "checkpoint_lsn",
        "timeline",
        "in_recovery",
        "collected_at",
        "error",
    }
    # 真库：start_lsn 一定采得到（SELECT pg_current_wal_lsn() 普通连接即可）
    assert isinstance(wal["start_lsn"], str) and LSN_RE.match(wal["start_lsn"]), wal
    assert isinstance(wal["collected_at"], str) and wal["collected_at"]
    if wal["checkpoint_lsn"] is not None:
        assert LSN_RE.match(wal["checkpoint_lsn"]), wal
        assert isinstance(wal["timeline"], int)
    else:  # pragma: no cover - 只有权限不足的账号才走这里
        assert wal["error"] and "pg_control_checkpoint" in wal["error"]

    # 同一份证据进了签名 manifest：读文件，不读内存
    manifest_path = catalog.manifest_path(str(row["catalog"]["generation_id"]))
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["extra"]["wal"] == wal

    verdict = wal_continuity.verify_interval(wal_continuity.evidence_from_manifest(manifest))
    assert verdict["ok"] is True
    assert verdict["skipped"] is (wal["checkpoint_lsn"] is None)
    if not verdict["skipped"]:
        assert verdict["start_lsn"] == wal["start_lsn"]
        assert verdict["wal_bytes"] >= 0


def test_run_backup_without_catalog_still_returns_wal(api_db: str, tmp_path: Path) -> None:
    """没配 catalog 时证据仍在返回值里（只是不持久化），且不影响旧行为。"""
    _require_tools()
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        rows["row"] = await cli.run_backup(
            db,
            kind="full",
            staging=tmp_path / "staging",
            pq_bin=_require_tools(),
            dsn=api_db,
            owner="test-wal",
            retention_days=30,
        )

    _run(api_db, _scenario)
    row = rows["row"]
    assert row["state"] == "succeeded"
    assert row["catalog"] is None
    assert LSN_RE.match(row["wal"]["start_lsn"])


# ---------------------------------------------------------------------------
# 2) 恢复闸门：不连续 ⇒ 建库前拒绝
# ---------------------------------------------------------------------------
def test_run_drill_rejects_discontinuous_wal(api_db: str, tmp_path: Path) -> None:
    _require_tools()
    staging = tmp_path / "staging"
    catalog = _catalog(tmp_path)
    dbname = cli.dsn_fields(api_db)["dbname"]
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        row = await _backup(db, api_db, staging, catalog)
        tampered = dict(row)
        tampered["wal"] = dict(row["wal"], start_lsn="0/1", checkpoint_lsn="0/9")
        rows["drill"] = await cli.run_drill(
            db,
            run=tampered,
            staging=staging,
            pq_bin=_require_tools(),
            dsn=api_db,
            owner="test-wal",
            approved_by="tester",
            write_evidence=False,  # 集成不把 drill-*.json 写进仓库证据目录
        )
        rows["drills"] = await db.fetch_value(
            "SELECT count(*) FROM pg_database WHERE datname LIKE %s",
            (dbname + "_drill_%",),
        )

    _run(api_db, _scenario)
    drill = rows["drill"]
    assert drill["verified_ok"] is False
    assert drill["verification_detail"].startswith("wal_discontinuous: ")
    assert "reversed_interval" in drill["verification_detail"]
    assert drill["restored_tables"] is None
    # 未建隔离库 ⇒ 一次 dump 都没解包
    assert int(rows["drills"] or 0) == 0


# ---------------------------------------------------------------------------
# 3) 证据自洽 ⇒ 恢复照常，并把「校验过/没校验」写进 detail
# ---------------------------------------------------------------------------
def test_run_drill_with_sound_wal_passes_gate(api_db: str, tmp_path: Path) -> None:
    _require_tools()
    staging = tmp_path / "staging"
    catalog = _catalog(tmp_path)
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        row = await _backup(db, api_db, staging, catalog)
        rows["row"] = row
        rows["drill"] = await cli.run_drill(
            db,
            run=row,
            staging=staging,
            pq_bin=_require_tools(),
            dsn=api_db,
            owner="test-wal",
            approved_by="tester",
            write_evidence=False,  # 集成不把 drill-*.json 写进仓库证据目录
        )

    _run(api_db, _scenario)
    row, drill = rows["row"], rows["drill"]
    assert drill["verified_ok"] is True, drill["verification_detail"]
    assert drill["restored_tables"] and drill["restored_tables"] > 0
    assert "WAL 证据" in drill["verification_detail"]
    if row["wal"]["checkpoint_lsn"] is not None:
        assert "WAL 证据已校验" in drill["verification_detail"]
        assert row["wal"]["start_lsn"] in drill["verification_detail"]
    else:  # pragma: no cover - 权限不足时只能是「未校验」
        assert "WAL 证据未校验" in drill["verification_detail"]
