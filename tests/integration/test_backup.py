"""备份台账与 `dfc-backup` 执行链的集成测试（设计 §6 备份/恢复、契约 §9.13 `backup` 块）。

覆盖：
1. 状态机：`running → succeeded` / `running → failed`；终态不可改写；同产物重放幂等；
   「成功必须有产物」由库内 CHECK 兜底（绕过服务层直接 INSERT 也挡得住）；
2. `run_key` 幂等：同 key 重放返回同一行；两个并发 run 只落一行（不双写）；
3. `readiness` 六种输入：空台账 / 新成功 / 过旧 / 最近失败 / 只跑过没成功 / 演练影响；
   字段名与契约 :1567 逐字一致，数字照实不补 0；
4. `prune_runs` 只删过期终态行，保留最近成功行与被演练引用的行；
5. `record_drill` 的诚实约束：通过必须给 `restored_tables` + `rto_seconds`，失败必须写清断点；
6. **真实工具链**：`pg_dump -Fc` 打真产物 → `pg_restore --list` 数表 → 建隔离库
   `pg_restore -d` 真恢复 → 比对 `dfc_schema_version` 与核心表行数 → DROP 隔离库。
   缺 `pg_dump`/`pg_restore` 时该用例 skip（不假装跑过）。

夹具 `api_db` 每例 TRUNCATE 全部业务表（含两张台账表），所以每个用例自己造数据，
不依赖跨用例残留。
"""

from __future__ import annotations

import shutil
from datetime import timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable

import psycopg
import pytest

import support
from dfc.cli import backup as cli
from dfc.common import timeutil
from dfc.services.system import backup as ledger
from dfc.store import schema as db_schema
from dfc.store.pg import Database

Scenario = Callable[[Database], Awaitable[None]]
ROOT = Path(__file__).resolve().parents[2]
#: 真实备份脚本写的 schema_version 必须等于代码侧目标 manifest 版本
LATEST_SCHEMA_VERSION = db_schema.MANIFEST_VERSION

#: 契约 :1567 `dependencies.backup` 的字段名（少一个多一个都算违约）
CONTRACT_KEYS = {
    "last_success_at",
    "age_seconds",
    "rpo_target_seconds",
    "rto_target_seconds",
    "retention_days",
    "drill_at",
}


def _run(api_db: str, scenario: Scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="test-backup", min_size=1, max_size=3)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


async def _finish_ok(db: Database, run: dict[str, Any], *, digest: str = "a" * 64) -> dict[str, Any]:
    return await ledger.finish_run(
        db,
        str(run["id"]),
        size_bytes=1024,
        checksum_sha256=digest,
        artifact_ref="dfc_test-full-x.dump",
        completed_tables=79,
        schema_version=27,
        duration_ms=1500,
    )


async def _success_at(db: Database, moment: Any, *, digest: str = "a" * 64) -> dict[str, Any]:
    """在指定时刻造一条成功备份记录。"""
    run = await ledger.record_run(
        db, kind="full", triggered_by="test", started_at=moment, schema_version=27
    )
    return await ledger.finish_run(
        db,
        str(run["id"]),
        size_bytes=2048,
        checksum_sha256=digest,
        artifact_ref=f"artifact-{run['id']}.dump",
        completed_tables=79,
        schema_version=27,
        finished_at=moment,
    )


# ---------------------------------------------------------------------------
# 1) 状态机与库内 CHECK
# ---------------------------------------------------------------------------
def test_record_run_starts_running(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await ledger.record_run(db, kind="full", triggered_by="cli:test")
        assert run["state"] == "running"
        assert run["started_at"] is not None
        assert run["finished_at"] is None
        assert run["rpo_seconds"] is None  # 第一个恢复点没有前值 → None，不填 0
        assert run["rpo_target_seconds"] == 900
        assert run["triggered_by"] == "cli:test"
        assert run["id"].startswith("bkp_")

    _run(api_db, _scenario)


def test_state_machine_success_then_terminal_is_frozen(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await ledger.record_run(db, kind="full", triggered_by="test")
        done = await _finish_ok(db, run)
        assert done["state"] == "succeeded"
        assert done["size_bytes"] == 1024
        assert done["checksum_sha256"] == "a" * 64
        assert done["artifact_ref"] == "dfc_test-full-x.dump"
        assert done["completed_tables"] == 79
        assert done["duration_ms"] == 1500

        # 同产物重放：幂等返回原行，不报错
        again = await _finish_ok(db, run)
        assert again["id"] == done["id"]
        assert again["checksum_sha256"] == "a" * 64

        # 换了产物就是改写历史 → 拒绝
        with pytest.raises(ledger.BackupStateError):
            await _finish_ok(db, run, digest="b" * 64)
        # 已成功不能改写成失败
        with pytest.raises(ledger.BackupStateError):
            await ledger.fail_run(db, str(run["id"]), error_code="later_tears")
        # 台账里仍是那一行 succeeded
        assert (await ledger.latest_success(db))["id"] == done["id"]

    _run(api_db, _scenario)


def test_state_machine_failure_then_terminal_is_frozen(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await ledger.record_run(db, kind="full", triggered_by="test")
        failed = await ledger.fail_run(
            db, str(run["id"]), error_code="pg_dump_failed", error_detail="rc=1 boom"
        )
        assert failed["state"] == "failed"
        assert failed["error_code"] == "pg_dump_failed"
        assert failed["finished_at"] is not None
        assert failed["checksum_sha256"] is None

        # 同 error_code 重放幂等
        again = await ledger.fail_run(db, str(run["id"]), error_code="pg_dump_failed")
        assert again["id"] == failed["id"]
        # 换原因或改写成成功都拒绝
        with pytest.raises(ledger.BackupStateError):
            await ledger.fail_run(db, str(run["id"]), error_code="other")
        with pytest.raises(ledger.BackupStateError):
            await _finish_ok(db, run)
        assert await ledger.latest_success(db) is None

    _run(api_db, _scenario)


def test_missing_run_raises_not_found(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        with pytest.raises(ledger.BackupRunNotFound) as info:
            await ledger.finish_run(
                db,
                "bkp_missing",
                size_bytes=1,
                checksum_sha256="a" * 64,
                artifact_ref="x.dump",
            )
        assert info.value.run_id == "bkp_missing"

    _run(api_db, _scenario)


def test_db_check_rejects_succeeded_without_artifact(api_db: str) -> None:
    """服务层之外的写法也要被库挡住：`succeeded` 不能没有产物事实。"""

    async def _scenario(db: Database) -> None:
        with pytest.raises(psycopg.errors.CheckViolation):
            await db.execute(
                "INSERT INTO dfc_backup_run"
                " (id, kind, state, started_at, finished_at, size_bytes, triggered_by, created_at)"
                " VALUES ('bkp_bad','full','succeeded',now(),now(),10,'test',now())"
            )
        # 反向也要挡：「failed」必须有 error_code，「running」不能有 finished_at
        with pytest.raises(psycopg.errors.CheckViolation):
            await db.execute(
                "INSERT INTO dfc_backup_run"
                " (id, kind, state, started_at, finished_at, triggered_by, created_at)"
                " VALUES ('bkp_bad2','full','failed',now(),now(),'test',now())"
            )
        with pytest.raises(psycopg.errors.CheckViolation):
            await db.execute(
                "INSERT INTO dfc_backup_run"
                " (id, kind, state, started_at, finished_at, triggered_by, created_at)"
                " VALUES ('bkp_bad3','full','running',now(),now(),'test',now())"
            )
        assert await db.fetch_value("SELECT count(*) FROM dfc_backup_run") == 0

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 2) run_key 幂等 / 并发不双写
# ---------------------------------------------------------------------------
def test_run_key_replay_returns_same_row(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        first = await ledger.record_run(db, kind="full", triggered_by="t", run_key="tick-001")
        second = await ledger.record_run(db, kind="full", triggered_by="t", run_key="tick-001")
        assert first["id"] == second["id"]
        assert await db.fetch_value("SELECT count(*) FROM dfc_backup_run") == 1

    _run(api_db, _scenario)


def test_two_concurrent_runs_with_same_key_do_not_double_write(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        import asyncio

        results = await asyncio.gather(
            ledger.record_run(db, kind="full", triggered_by="a", run_key="same-key"),
            ledger.record_run(db, kind="full", triggered_by="b", run_key="same-key"),
        )
        assert results[0]["id"] == results[1]["id"]
        rows = await db.fetch_all("SELECT id FROM dfc_backup_run WHERE run_key = 'same-key'")
        assert len(rows) == 1

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 3) readiness 六种输入
# ---------------------------------------------------------------------------
def test_readiness_contract_fields_on_empty_ledger(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        payload = await ledger.readiness(db)
        assert set(payload) == CONTRACT_KEYS | {"state", "detail"}
        assert payload["state"] == "unknown"
        assert payload["last_success_at"] is None
        assert payload["age_seconds"] is None  # 不补 0：0 秒会被读成「刚刚备份过」
        assert payload["rpo_target_seconds"] == 900
        assert payload["rto_target_seconds"] == 3600
        assert payload["retention_days"] == 30
        assert payload["drill_at"] is None
        assert "没有任何成功备份记录" in payload["detail"]

    _run(api_db, _scenario)


def test_readiness_ok_when_success_is_fresh(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        moment = timeutil.utcnow() - timedelta(minutes=5)
        await _success_at(db, moment)
        payload = await ledger.readiness(db)
        assert payload["state"] == "ok"
        assert payload["last_success_at"] == timeutil.fmt(moment)
        assert 295 <= payload["age_seconds"] <= 305
        assert "本实现仅保护 PostgreSQL" in payload["detail"]
        assert "从未执行过隔离恢复演练" in payload["detail"]

    _run(api_db, _scenario)


def test_readiness_stale_when_success_is_old(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        moment = timeutil.utcnow() - timedelta(minutes=45)  # 超过 900 秒
        await _success_at(db, moment)
        payload = await ledger.readiness(db)
        assert payload["state"] == "stale"
        assert payload["age_seconds"] > 900
        assert "已超过 RPO 目标" in payload["detail"]

    _run(api_db, _scenario)


def test_readiness_failed_when_last_run_failed_even_if_success_is_fresh(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        await _success_at(db, timeutil.utcnow() - timedelta(minutes=2))
        run = await ledger.record_run(db, kind="full", triggered_by="test")
        await ledger.fail_run(db, str(run["id"]), error_code="pg_dump_failed")
        payload = await ledger.readiness(db)
        # 「以为有备份」比「没有备份」更危险：失败优先于「上次成功还很新」
        assert payload["state"] == "failed"
        assert payload["last_success_at"] is not None
        assert "pg_dump_failed" in payload["detail"]

    _run(api_db, _scenario)


def test_readiness_unknown_when_runs_never_succeeded(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        await ledger.record_run(db, kind="full", triggered_by="test")  # 一直 running
        payload = await ledger.readiness(db)
        assert payload["state"] == "unknown"
        assert payload["last_success_at"] is None
        assert "从未成功" in payload["detail"]

    _run(api_db, _scenario)


def test_readiness_reports_drill_state(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await _success_at(db, timeutil.utcnow() - timedelta(minutes=1))
        finished = timeutil.utcnow()
        await ledger.record_drill(
            db,
            run_id=str(run["id"]),
            planned_at=finished - timedelta(minutes=1),
            started_at=finished - timedelta(seconds=40),
            finished_at=finished,
            verified_ok=False,
            verification_detail="drill_restore_failed: rc=1 pg_restore: error: boom",
        )
        payload = await ledger.readiness(db)
        assert payload["drill_at"] == timeutil.fmt(finished)
        assert "未通过" in payload["detail"]

        # 再来一次通过的演练：drill_at 取最近一次，违反通过的结论
        later = finished + timedelta(minutes=10)
        await ledger.record_drill(
            db,
            run_id=str(run["id"]),
            planned_at=later,
            started_at=later,
            finished_at=later,
            verified_ok=True,
            verification_detail="隔离库恢复成功：9 张核心表行数一致",
            restored_tables=9,
            rto_seconds=7,
        )
        payload = await ledger.readiness(db)
        assert payload["drill_at"] == timeutil.fmt(later)
        assert "验证通过" in payload["detail"]

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 4) prune 只删过期
# ---------------------------------------------------------------------------
def test_prune_deletes_only_expired_terminal_rows(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        old = timeutil.utcnow() - timedelta(days=40)
        older = old - timedelta(days=10)
        fresh = timeutil.utcnow() - timedelta(minutes=1)
        keep_latest = await _success_at(db, fresh)              # 最近成功 → 永久保留
        expired_ok = await _success_at(db, older)                # 过期成功 → 可删
        expired_fail_run = await ledger.record_run(
            db, kind="full", triggered_by="t", started_at=older
        )
        expired_fail = await ledger.fail_run(
            db, str(expired_fail_run["id"]), error_code="pg_dump_failed", finished_at=old
        )
        running_run = await ledger.record_run(db, kind="full", triggered_by="t", started_at=older)
        drilled_run = await _success_at(db, older - timedelta(days=1))
        await ledger.record_drill(
            db,
            run_id=str(drilled_run["id"]),
            planned_at=old,
            started_at=old,
            finished_at=old,
            verified_ok=True,
            verification_detail="隔离库恢复成功",
            restored_tables=9,
            rto_seconds=3,
        )

        removed = await ledger.prune_runs(db, retention_days=30)
        # 删掉的是 expired_ok + expired_fail 两行
        assert removed == 2
        remaining = {
            row["id"] for row in await db.fetch_all("SELECT id FROM dfc_backup_run")
        }
        assert remaining == {
            keep_latest["id"],
            running_run["id"],
            drilled_run["id"],
        }
        assert await db.fetch_value("SELECT count(*) FROM dfc_backup_drill") == 1
        # 只删台账行，不碰文件：产物引用还在的函数语义由 service 层保证（无文件系统调用）
        assert expired_fail["id"] not in remaining

    _run(api_db, _scenario)


def test_prune_negative_retention_rejected(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        with pytest.raises(ledger.BackupError):
            await ledger.prune_runs(db, retention_days=-1)

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 5) record_drill 的诚实约束
# ---------------------------------------------------------------------------
def test_record_drill_requires_evidence_when_verified(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await _success_at(db, timeutil.utcnow())
        moment = timeutil.utcnow()
        with pytest.raises(ledger.BackupError):
            await ledger.record_drill(
                db,
                run_id=str(run["id"]),
                planned_at=moment,
                started_at=moment,
                finished_at=moment,
                verified_ok=True,
                verification_detail="据说通过了",
            )
        with pytest.raises(ledger.BackupError):
            await ledger.record_drill(
                db,
                run_id=str(run["id"]),
                planned_at=moment,
                started_at=moment,
                finished_at=moment,
                verified_ok=False,
                verification_detail="   ",
            )
        with pytest.raises(ledger.BackupError):
            await ledger.record_drill(
                db,
                run_id=str(run["id"]),
                planned_at=moment,
                started_at=moment,
                finished_at=moment - timedelta(seconds=1),
                verified_ok=False,
                verification_detail="finished_at 早于 started_at",
            )
        assert await db.fetch_value("SELECT count(*) FROM dfc_backup_drill") == 0

    _run(api_db, _scenario)


def test_record_drill_failure_is_recorded_as_failure(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        run = await _success_at(db, timeutil.utcnow() - timedelta(minutes=1))
        moment = timeutil.utcnow()
        row = await ledger.record_drill(
            db,
            run_id=str(run["id"]),
            planned_at=moment,
            started_at=moment,
            finished_at=moment,
            verified_ok=False,
            verification_detail="drill_verify_failed: dfc_alert 恢复 0 / 源 3",
        )
        assert row["verified_ok"] is False
        assert row["restored_tables"] is None
        assert row["rto_seconds"] is not None  # 失败也记实际耗时
        assert row["approved_by"] is None
        latest = await ledger.latest_drill(db)
        assert latest["id"] == row["id"]
        assert "drill_verify_failed" in latest["verification_detail"]

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 6) list_runs 分页与过滤
# ---------------------------------------------------------------------------
def test_list_runs_paginates_and_filters(api_db: str) -> None:
    async def _scenario(db: Database) -> None:
        base = timeutil.utcnow() - timedelta(hours=5)
        for index in range(5):
            run = await ledger.record_run(
                db, kind="full", triggered_by="t", started_at=base + timedelta(minutes=index)
            )
            if index % 2 == 0:
                await _finish_ok(db, run)
            else:
                await ledger.fail_run(db, str(run["id"]), error_code="pg_dump_failed")

        page = await ledger.list_runs(db, limit=2)
        assert page["total"] == 5
        assert len(page["items"]) == 2
        assert page["limit"] == 2 and page["offset"] == 0

        second = await ledger.list_runs(db, limit=2, offset=2)
        assert {row["id"] for row in second["items"]}.isdisjoint({row["id"] for row in page["items"]})

        ok_only = await ledger.list_runs(db, state="succeeded")
        assert ok_only["total"] == 3
        assert all(row["state"] == "succeeded" for row in ok_only["items"])

        assert (await ledger.list_runs(db, limit=10_000))["limit"] == ledger.MAX_LIST_SIZE
        with pytest.raises(ledger.BackupError):
            await ledger.list_runs(db, state="exploded")

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 7) 真实工具链：pg_dump → pg_restore --list → 隔离库真恢复
# ---------------------------------------------------------------------------
def _require_tools() -> Path:
    try:
        return cli.resolve_pq_bin(None)
    except cli.BackupToolMissing as exc:
        pytest.skip(f"本机没有 pg_dump/pg_restore，跳过真实工具链验证：{exc}")


def test_real_pg_dump_and_restore_drill(api_db: str, tmp_path: Path) -> None:
    """跑真命令：真产物、真 checksum、真隔离库恢复、真 DROP。

    断言的是「产物可被 pg_restore 真恢复且版本/行数一致」，而不是「--list 里有多少表」。
    """
    pq_bin = _require_tools()
    staging = tmp_path / "staging"

    started = timeutil.utcnow()
    drill_row: dict[str, Any] = {}
    backup_row: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        nonlocal backup_row, drill_row
        backup_row = await cli.run_backup(
            db,
            kind="full",
            staging=staging,
            pq_bin=pq_bin,
            dsn=api_db,
            owner="test-backup",
            retention_days=30,
            run_key="e2e-001",
        )
        assert backup_row["state"] == "succeeded", backup_row.get("error_detail")
        drill_row = await cli.run_drill(
            db,
            run=backup_row,
            staging=staging,
            pq_bin=pq_bin,
            dsn=api_db,
            owner="test-backup",
            approved_by="tester",
            write_evidence=False,  # 集成不把 drill-*.json 写进仓库证据目录
        )

    _run(api_db, _scenario)

    # 产物：文件存在、大小与台账一致、checksum 与台账一致
    artifact = staging / str(backup_row["artifact_ref"])
    assert artifact.is_file()
    assert artifact.stat().st_size == backup_row["size_bytes"]
    assert cli.sha256_file(artifact) == backup_row["checksum_sha256"]
    assert backup_row["completed_tables"] and backup_row["completed_tables"] > 0
    assert backup_row["schema_version"] == LATEST_SCHEMA_VERSION

    # 演练：真恢复通过，且记录了实测 RTO
    assert drill_row["verified_ok"] is True, drill_row["verification_detail"]
    assert drill_row["restored_tables"] == len(cli.CORE_TABLES)
    assert drill_row["rto_seconds"] is not None
    assert drill_row["approved_by"] == "tester"
    assert "恢复成功" in drill_row["verification_detail"]

    # 隔离库必须已经被清掉，不留垃圾库
    drill_prefix = f"{cli.dsn_fields(api_db)['dbname']}_drill_"
    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        leftovers = conn.execute(
            "SELECT datname FROM pg_database WHERE datname LIKE %s", (drill_prefix + "%",)
        ).fetchall()
    assert leftovers == []


def test_real_backup_records_failure_when_dump_target_unwritable(api_db: str, tmp_path: Path) -> None:
    """`pg_dump` 失败必须如实落 `failed`，不能悬在 `running` 或谎报成功。"""
    pq_bin = _require_tools()
    # 用一个已存在的**文件**当 staging 目录：mkdir 会失败，属于执行期故障
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x", encoding="utf-8")

    async def _scenario(db: Database) -> None:
        row = await cli.run_backup(
            db,
            kind="full",
            staging=blocker / "staging",
            pq_bin=pq_bin,
            dsn=api_db,
            owner="test-backup",
            retention_days=30,
        )
        assert row["state"] == "failed"
        assert row["error_code"]
        assert row["finished_at"] is not None
        assert row["checksum_sha256"] is None
        assert await ledger.latest_success(db) is None

    _run(api_db, _scenario)
    shutil.rmtree(tmp_path, ignore_errors=True)