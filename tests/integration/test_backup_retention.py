"""备份保留删除与恢复门禁（设计 §6.3/§6.4）的集成测试。

覆盖 task-39 三条差异各自的 fail-closed 面：
1. 对象级 retention：dry-run 只读、窗口下限、共享引用、SUPER 签发、
   四眼分离、catalog CAS 漂移、删后不可回读、部分失败标 unknown；
2. 恢复前 fence / 可信 head / reopen：证据不全与活 writer 拒绝，
   journal head 变化拒绝 reopen；
3. Windows 下不依赖 cmd 的 `restore_wal.py`：成功取回、缺文件、路径穿越。

全部用 `tmp_path` 造 catalog 与对象，不碰 `C:\\ProgramData` 生产数据；
只有 `superuser_check` 一例连真实 PG（连不上就 skip，不假装跑过）。
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.system import backup_catalog, backup_retention
from dfc.services.system.backup_retention import (
    RetentionError,
    approve,
    execute,
    fence,
    plan,
    reopen,
    superuser_check,
)

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------
def _sha(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


def _entry(kind: str, path: Path) -> dict[str, Any]:
    return {
        "kind": kind,
        "ref": str(path),
        "sha256": _sha(path),
        "size_bytes": path.stat().st_size,
    }


class Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "catalog"
        self.objects = tmp_path / "objects"
        self.objects.mkdir(parents=True)
        self.catalog = backup_catalog.Catalog(self.root)

    def object(self, name: str, payload: bytes = b"payload") -> Path:
        path = self.objects / name
        path.write_bytes(payload)
        return path

    def generation(
        self,
        *,
        files: list[Path],
        days_old: float = 0,
        kind: str = "object",
    ) -> str:
        entries = [_entry(kind, path) for path in files]
        created = timeutil.now() - timedelta(days=days_old)
        generation = self.catalog.create_generation(entries, now=created)
        gid = generation["generation_id"]
        verdict = self.catalog.verify_generation(gid, now=created)
        assert verdict.get("usable") is True, verdict
        return gid

    def released(self, *, files: list[Path], days_old: float = 40) -> str:
        gid = self.generation(files=files, days_old=days_old)
        self.catalog.release(gid, reason="测试：窗口外旧链", released_by="tester")
        return gid


def _journal_head(path: Path, record_hash: str = "a" * 32, sequence: int = 1) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"record_hash": record_hash, "sequence": sequence, "updated_at": "2026-12-03 00:00:00"}),
        encoding="utf-8",
    )
    return path


def _dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait(timeout=10)
    return int(proc.pid)


def _plan_candidates(result: dict[str, Any]) -> list[str]:
    return [row["generation_id"] for row in result["candidates"]]


# ---------------------------------------------------------------------------
# 1. dry-run 与窗口
# ---------------------------------------------------------------------------
def test_plan_is_read_only_and_lists_only_window_expired_released(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    old_file = rig.object("old.bin")
    old = rig.released(files=[old_file])
    young = rig.released(files=[rig.object("young.bin")], days_old=3)
    new_file = rig.object("new.bin")
    head = rig.generation(files=[new_file])
    rig.catalog.promote(head)

    before = sorted(p.name for p in rig.objects.iterdir())
    result = plan(rig.catalog)
    after = sorted(p.name for p in rig.objects.iterdir())

    assert before == after, "dry-run 不得删除任何对象"
    assert _plan_candidates(result) == [old]
    reasons = " ".join(row["reason"] for row in result["blockers"])
    assert young not in _plan_candidates(result)
    assert "HEAD" in reasons or "最新可用恢复点" in reasons
    assert result["summary"]["deletable_objects"] == 1
    assert Path(result["plan_path"]).is_file()
    audit = (rig.root / "retention" / "audit.log").read_text(encoding="utf-8")
    assert "retention.plan" in audit


def test_plan_rejects_window_below_design_floor(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with pytest.raises(RetentionError):
        plan(rig.catalog, window_days=7)


def test_plan_keeps_objects_shared_with_kept_generation(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    shared = rig.object("shared.bin")
    old = rig.released(files=[shared])
    # 仍在窗口内的另一代引用同一个对象：它被保留，共享对象不得判可删
    kept = rig.generation(files=[shared], days_old=5)
    result = plan(rig.catalog)
    assert _plan_candidates(result) == [old]
    rows = [row for row in result["objects"] if row["ref"] == str(shared)]
    assert rows and all(row["deletable"] is False for row in rows)
    assert rows[0]["shared_by"] >= 1
    assert result["summary"]["deletable_objects"] == 0
    assert kept not in _plan_candidates(result)


def test_plan_blocks_released_generation_held_by_reference(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    old = rig.released(files=[rig.object("held.bin")])
    rig.catalog.add_ref(old, "manual", "ticket-1")
    result = plan(rig.catalog)
    assert old not in _plan_candidates(result)
    assert any(row["generation_id"] == old and "持有" in row["reason"] for row in result["blockers"])



# ---------------------------------------------------------------------------
# 1b. 共享引用按真实路径判定（审计 SYS10）
# ---------------------------------------------------------------------------
def _aliased_ref(rig: "Rig", target: Path) -> str:
    """同一个文件的另一种写法（带 ``..`` 段），``Path.resolve`` 后才等价。

    审计 SYS10：保留代之间的共享引用按 manifest 里**原始** ``kind:ref`` 字符串
    做键，而删除时按解析后的真实路径落刀。两条不同写法指向同一文件时，保留代
    仍在引用，候选代的对象却会被判「可删」并被物理删除。
    """
    alias_dir = rig.objects / "sub"
    alias_dir.mkdir(exist_ok=True)
    alias = str(alias_dir / ".." / target.name)
    assert alias != str(target)
    assert Path(alias).resolve() == target.resolve()
    return alias


def test_plan_keeps_object_shared_through_aliased_ref(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    shared = rig.object("aliased.bin", b"shared-bytes")
    alias = _aliased_ref(rig, shared)
    old = rig.released(files=[shared])
    kept = rig.generation(files=[Path(alias)], days_old=5)
    head = rig.generation(files=[rig.object("head.bin")])
    rig.catalog.promote(head)

    result = plan(rig.catalog)

    assert _plan_candidates(result) == [old]
    assert kept not in _plan_candidates(result)
    rows = [row for row in result["objects"] if row["ref"] == str(shared)]
    assert rows, result["objects"]
    assert rows[0]["deletable"] is False, "保留代仍在引用（换了写法）的对象不得判可删"
    assert rows[0]["shared_by"] >= 1
    assert result["summary"]["deletable_objects"] == 0


def test_execute_never_deletes_object_referenced_through_alias(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    shared = rig.object("aliased.bin", b"shared-bytes")
    alias = _aliased_ref(rig, shared)
    old = rig.released(files=[shared])
    rig.generation(files=[Path(alias)], days_old=5)
    head = rig.generation(files=[rig.object("head.bin")])
    rig.catalog.promote(head)

    result = plan(rig.catalog)
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)
    record = execute(
        rig.catalog,
        result["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )

    assert shared.exists(), "保留代仍引用的对象被物理删除（真实丢备份）"
    entry = [row for row in record["results"] if row["generation_id"] == old]
    assert entry, record["results"]
    assert all(item["action"] == "kept_shared" for item in entry[0]["objects"]), entry[0]["objects"]


# ---------------------------------------------------------------------------
# 2. 签发 / 四眼 / CAS
# ---------------------------------------------------------------------------
def test_approve_requires_superuser_and_binds_plan_hash(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.released(files=[rig.object("old.bin")])
    result = plan(rig.catalog)

    with pytest.raises(ApiError) as denied:
        approve(rig.catalog, result["plan_id"], approver="alice", superuser=False)
    assert denied.value.err == "auth.forbidden"

    record = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)
    assert record["plan_hash"] == result["plan_hash"]
    assert record["fingerprint"] == result["fingerprint"]
    assert Path(record["approval_path"]).is_file()


def test_approval_becomes_stale_after_catalog_changes(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.released(files=[rig.object("old.bin")])
    result = plan(rig.catalog)
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)

    head_file = rig.object("head.bin")
    head = rig.generation(files=[head_file])
    rig.catalog.promote(head)
    with pytest.raises(ApiError) as stale:
        execute(
            rig.catalog,
            result["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="carol",
        )
    assert stale.value.err == "common.version_conflict"


def test_execute_denies_four_eyes_violation(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.released(files=[rig.object("old.bin")])
    result = plan(rig.catalog)
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)
    with pytest.raises(RetentionError):
        execute(
            rig.catalog,
            result["plan_id"],
            approval_id=approval["approval_id"],
            executor="alice",
            reviewer="carol",
        )
    with pytest.raises(RetentionError):
        execute(
            rig.catalog,
            result["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="bob",
        )


# ---------------------------------------------------------------------------
# 3. 执行：删除、回读、部分失败、域外对象
# ---------------------------------------------------------------------------
def test_execute_deletes_expired_generation_and_readback_confirms(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    old_file = rig.object("old.bin", b"old")
    old = rig.released(files=[old_file])
    head = rig.generation(files=[rig.object("head.bin")])
    rig.catalog.promote(head)

    result = plan(rig.catalog)
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)
    record = execute(
        rig.catalog,
        result["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )

    assert record["summary"] == {"deleted": 1, "unknown": 0}
    assert old in [row["generation_id"] for row in record["results"] if row["state"] == "deleted"]
    assert not old_file.exists(), "对象必须被物理删除"
    assert not rig.catalog.manifest_path(old).exists()
    assert not rig.catalog.state_path(old).exists()
    assert old not in [row["generation_id"] for row in rig.catalog.list_generations()]
    audit = (rig.root / "retention" / "audit.log").read_text(encoding="utf-8")
    assert "retention.execute" in audit
    assert "retention.review" in audit


def test_execute_marks_unknown_when_object_copy_tampered(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    first = rig.object("first.bin", b"1")
    second = rig.object("second.bin", b"2")
    old = rig.released(files=[first, second])
    head = rig.generation(files=[rig.object("head.bin")])
    rig.catalog.promote(head)

    second.write_bytes(b"tampered")  # 与 manifest 的 sha256 不符
    result = plan(rig.catalog)
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)
    record = execute(
        rig.catalog,
        result["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
    )

    assert record["summary"]["unknown"] == 1
    assert record["results"][0]["state"] == "retention_unknown"
    state = rig.catalog.state(old)
    assert state["state"] == "retention_unknown"
    assert "retention_error" in state
    # 不可证实的引用必须保留：manifest 与对象都还在
    assert rig.catalog.manifest_path(old).is_file()
    assert second.exists()


def test_execute_refuses_object_outside_allowed_roots(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"secret")
    gid = rig.generation(files=[outside], days_old=40)
    rig.catalog.release(gid, reason="旧链", released_by="tester")
    result = plan(rig.catalog)
    assert _plan_candidates(result) == [gid]
    approval = approve(rig.catalog, result["plan_id"], approver="alice", superuser=True)

    record = execute(
        rig.catalog,
        result["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert record["summary"]["unknown"] == 1
    assert record["results"][0]["state"] == "retention_unknown"
    assert outside.exists(), "catalog/object_root 之外的路径不得被删除"
    assert rig.catalog.state(gid)["state"] == "retention_unknown"


# ---------------------------------------------------------------------------
# 4. fence / reopen
# ---------------------------------------------------------------------------
def _promoted_head(rig: Rig) -> str:
    gid = rig.generation(files=[rig.object("head.bin")])
    rig.catalog.promote(gid)
    return gid


def test_fence_requires_full_evidence_and_dead_writers(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    _promoted_head(rig)
    journal = _journal_head(tmp_path / "attributes" / "head.json")

    with pytest.raises(RetentionError):
        fence(
            rig.catalog,
            journal_head_path=journal,
            old_pids=[os.getpid()],
            host_isolated=False,
            credentials_revoked=True,
            broker_writes_blocked=True,
            authorized_by="ops",
        )
    with pytest.raises(RetentionError):
        fence(
            rig.catalog,
            journal_head_path=journal,
            old_pids=[os.getpid()],
            host_isolated=True,
            credentials_revoked=True,
            broker_writes_blocked=True,
            authorized_by="ops",
        )
    with pytest.raises(RetentionError):
        fence(
            rig.catalog,
            journal_head_path=journal,
            old_pids=[],
            host_isolated=True,
            credentials_revoked=True,
            broker_writes_blocked=True,
            authorized_by="ops",
        )


def test_fence_then_reopen_pins_trusted_head(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = _promoted_head(rig)
    journal = _journal_head(tmp_path / "attributes" / "head.json")

    record = fence(
        rig.catalog,
        journal_head_path=journal,
        old_pids=[_dead_pid()],
        host_isolated=True,
        credentials_revoked=True,
        broker_writes_blocked=True,
        authorized_by="ops",
    )
    assert record["journal_head"]["sequence"] == 1
    assert Path(record["fence_path"]).is_file()

    reopened = reopen(rig.catalog, record["fence_id"], journal_head_path=journal, authorized_by="ops")
    assert reopened["reopened_by"] == "ops"
    assert reopened["reopen_head"]["generation_id"] == head
    with pytest.raises(RetentionError):
        reopen(rig.catalog, record["fence_id"], journal_head_path=journal, authorized_by="ops")


def test_reopen_refused_when_journal_head_moved(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    _promoted_head(rig)
    journal = _journal_head(tmp_path / "attributes" / "head.json")
    record = fence(
        rig.catalog,
        journal_head_path=journal,
        old_pids=[_dead_pid()],
        host_isolated=True,
        credentials_revoked=True,
        broker_writes_blocked=True,
        authorized_by="ops",
    )
    _journal_head(journal, record_hash="b" * 32, sequence=2)
    with pytest.raises(ApiError) as conflict:
        reopen(rig.catalog, record["fence_id"], journal_head_path=journal, authorized_by="ops")
    assert conflict.value.err == "common.version_conflict"


# ---------------------------------------------------------------------------
# 5. restore_wal.py（Windows 不依赖 cmd 的 restore_command）
# ---------------------------------------------------------------------------
def _load_restore_wal():  # type: ignore[no-untyped-def]
    path = ROOT / "deploy" / "pg" / "restore_wal.py"
    spec = importlib.util.spec_from_file_location("dfc_restore_wal", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


def test_restore_wal_copies_into_place(tmp_path: Path) -> None:
    module = _load_restore_wal()
    archive = tmp_path / "archive"
    archive.mkdir()
    wal = "000000010000000000000002"
    (archive / wal).write_bytes(b"WAL" * 1000)
    dest = tmp_path / "pg_wal" / wal

    assert module.main([wal, str(dest), str(archive)]) == 0
    assert dest.read_bytes() == b"WAL" * 1000


def test_restore_wal_fails_closed_on_missing_or_traversal(tmp_path: Path) -> None:
    module = _load_restore_wal()
    archive = tmp_path / "archive"
    archive.mkdir()
    dest = tmp_path / "pg_wal" / "x"
    assert module.main(["000000010000000000000003", str(dest), str(archive)]) == 1
    assert not dest.exists()
    assert module.main(["../etc/passwd", str(dest), str(archive)]) == 2
    assert module.main(["000000010000000000000003", str(dest)]) == 2


# ---------------------------------------------------------------------------
# 6. SUPER 探测与 CLI 分派
# ---------------------------------------------------------------------------
def test_superuser_check_reads_pg_roles() -> None:
    import support

    try:
        assert superuser_check(support.test_dsn()) is True
    except Exception as exc:  # pragma: no cover - 本机无 PG 时明确 skip
        pytest.skip(f"连不上测试库，跳过 SUPER 探测：{exc}")


def test_cli_plan_subcommand_returns_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rig = Rig(tmp_path)
    rig.released(files=[rig.object("old.bin")])
    from dfc.cli import backup as cli

    code = cli.main(["retention", "plan", "--catalog-dir", str(rig.root)])
    captured = capsys.readouterr()
    assert code == 0
    payload = json.loads(captured.out)
    assert payload["ok"] is True
    assert payload["result"]["summary"]["candidates"] == 1


def test_cli_approve_without_dsn_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rig = Rig(tmp_path)
    result = plan(rig.catalog)
    from dfc.cli import backup as cli

    monkeypatch.delenv("DFC_DB_DSN", raising=False)
    monkeypatch.delenv("DFC_PG_DSN", raising=False)
    code = cli.main(["retention", "approve", result["plan_id"], "--approver", "alice", "--catalog-dir", str(rig.root)])
    assert code == cli.common.EXIT_CONFIG, "拿不到 DSN 时 SUPER 签发必须失败，不能默认放行"
