"""catalog 清理锁从「本机 O_EXCL」升级为「PG advisory lock」的并发测试。

覆盖 task-115 的第二件事：跨机（跨连接）同时只允许一个清理批次进入删除段。

- `_acquire_pg_advisory_lock` 用 `pg_try_advisory_lock(bigint)`，抢不到立刻失败
  并报 `common.version_conflict`（不阻塞、不排队），释放走 `pg_advisory_unlock`；
- `execute(..., dsn=...)` 先复核签名再 CAS，然后拿跨机锁；拿不到就一个对象都不删；
- 没有 DSN 时退回本机 O_EXCL 文件锁，执行记录里 `lock.scope == "host"`，
  只有本机互斥（跨机互斥必须给 DSN，这是残余风险，测试里显式固定住）。
"""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.system import backup_catalog
from dfc.services.system.backup_retention import (
    ADVISORY_LOCK_KEY,
    _acquire_pg_advisory_lock,
    _release_lock,
    approve,
    execute,
    plan,
)


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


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

    def generation(self, *, files: list[Path], days_old: float = 0) -> str:
        created = timeutil.now() - timedelta(days=days_old)
        generation = self.catalog.create_generation(
            [
                {
                    "kind": "object",
                    "ref": str(path),
                    "sha256": _sha(path),
                    "size_bytes": path.stat().st_size,
                }
                for path in files
            ],
            now=created,
        )
        gid = generation["generation_id"]
        assert self.catalog.verify_generation(gid, now=created).get("usable") is True
        return gid

    def released(self, *, files: list[Path], days_old: float = 40) -> str:
        gid = self.generation(files=files, days_old=days_old)
        self.catalog.release(gid, reason="测试：窗口外旧链", released_by="tester")
        return gid

    def approved(self, *, approver: str = "alice", dsn: str | None = None) -> dict[str, Any]:
        """造一代窗口外 released + 一个 HEAD，返回 (计划, 审批)；待删对象是 old.bin。"""
        self.old = self.object("old.bin", b"old-payload")
        self.released(files=[self.old])
        head = self.generation(files=[self.object("head.bin", b"head-payload")])
        self.catalog.promote(head)
        doc = plan(self.catalog)
        assert doc["summary"]["deletable_objects"] == 1, doc["summary"]
        approval = approve(self.catalog, doc["plan_id"], approver=approver, superuser=True, dsn=dsn)
        return doc, approval


# ---------------------------------------------------------------------------
# 1. advisory lock 本身：跨连接唯一
# ---------------------------------------------------------------------------
def test_advisory_lock_is_exclusive_across_connections(migrated_dsn: str) -> None:
    first = _acquire_pg_advisory_lock(migrated_dsn, actor="executor-a")
    try:
        info = first.describe()
        assert info["kind"] == "pg_advisory"
        assert info["scope"] == "cluster"
        assert info["key"] == str(ADVISORY_LOCK_KEY)
        assert isinstance(info["backend_pid"], int)

        # 第二个连接（不同会话）抢同一把锁：立刻失败，报 version_conflict
        with pytest.raises(ApiError) as denied:
            _acquire_pg_advisory_lock(migrated_dsn, actor="executor-b")
        assert denied.value.err == "common.version_conflict"
        assert "advisory lock" in denied.value.message
    finally:
        _release_lock(first)

    # 释放后同一把锁可以再拿，且拿到的是新的后端会话
    again = _acquire_pg_advisory_lock(migrated_dsn, actor="executor-b")
    try:
        assert again.describe()["backend_pid"] != info["backend_pid"]
    finally:
        _release_lock(again)


def test_release_frees_key_for_next_batch(migrated_dsn: str) -> None:
    for round_no in range(3):
        lock = _acquire_pg_advisory_lock(migrated_dsn, actor=f"executor-{round_no}")
        _release_lock(lock)
    # 三轮都没卡住说明 unlock 真正生效（不是靠连接断开被动释放）
    assert True


# ---------------------------------------------------------------------------
# 2. 别的会话持锁时 execute 拒绝，且一个对象都不删
# ---------------------------------------------------------------------------
def test_execute_refuses_while_another_session_holds_the_lock(
    tmp_path: Path, migrated_dsn: str
) -> None:
    import psycopg

    rig = Rig(tmp_path)
    doc, approval = rig.approved()

    holder = psycopg.connect(migrated_dsn, autocommit=True)
    try:
        got = holder.execute(
            "SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)
        ).fetchone()
        assert got == (True,)

        with pytest.raises(ApiError) as denied:
            execute(
                rig.catalog,
                doc["plan_id"],
                approval_id=approval["approval_id"],
                executor="bob",
                reviewer="carol",
                dsn=migrated_dsn,
                object_root=rig.objects,
            )
        assert denied.value.err == "common.version_conflict"
        assert (rig.objects / "old.bin").exists(), "没拿到锁时不得删除任何对象"
        # 失败不留残留锁文件（本机锁只在无 DSN 时启用）
        assert not (rig.root / "retention" / "lock").exists()
    finally:
        holder.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
        holder.close()

    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        dsn=migrated_dsn,
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1, result
    assert result["lock"]["scope"] == "cluster", result["lock"]
    assert result["lock"]["kind"] == "pg_advisory"
    assert not (rig.objects / "old.bin").exists()


# ---------------------------------------------------------------------------
# 3. 两个线程同时对同一计划执行：只有一个批次进删除段
# ---------------------------------------------------------------------------
def test_two_concurrent_batches_only_one_wins(tmp_path: Path, migrated_dsn: str) -> None:
    rig = Rig(tmp_path)
    doc, approval = rig.approved()
    barrier = threading.Barrier(2)
    results: list[dict[str, Any]] = []
    failures: list[BaseException] = []

    def run(executor: str, reviewer: str) -> None:
        try:
            barrier.wait(timeout=10)
            results.append(
                execute(
                    rig.catalog,
                    doc["plan_id"],
                    approval_id=approval["approval_id"],
                    executor=executor,
                    reviewer=reviewer,
                    dsn=migrated_dsn,
                    object_root=rig.objects,
                )
            )
        except BaseException as exc:  # noqa: BLE001 - 线程里要收集失败类型
            failures.append(exc)

    threads = [
        threading.Thread(target=run, args=("bob", "carol")),
        threading.Thread(target=run, args=("dave", "erin")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not any(thread.is_alive() for thread in threads), "execute 卡住：锁不是 try 语义"

    assert len(results) == 1, f"只能有一个清理批次成功，实际 {len(results)}"
    assert len(failures) == 1, f"另一批次必须被拒绝，实际失败 {failures!r}"
    assert isinstance(failures[0], ApiError)
    assert failures[0].err == "common.version_conflict"
    assert results[0]["summary"]["deleted"] == 1
    assert not (rig.objects / "old.bin").exists()

    # 执行记录里锁信息也在（审计能看出跨机互斥生效）
    execution = json.loads(Path(results[0]["execution_path"]).read_text(encoding="utf-8"))
    assert execution["lock"]["scope"] == "cluster"


# ---------------------------------------------------------------------------
# 4. 没有 DSN：退回本机 O_EXCL，作用域显式标成 host
# ---------------------------------------------------------------------------
def test_local_fallback_lock_is_scoped_to_host(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc, approval = rig.approved()

    lock_path = rig.root / "retention" / "lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.write_text(json.dumps({"actor": "other-tool", "pid": 1}), encoding="utf-8")
    try:
        with pytest.raises(ApiError) as denied:
            execute(
                rig.catalog,
                doc["plan_id"],
                approval_id=approval["approval_id"],
                executor="bob",
                reviewer="carol",
                object_root=rig.objects,
            )
        assert denied.value.err == "common.version_conflict"
        assert (rig.objects / "old.bin").exists()
    finally:
        lock_path.unlink()

    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1
    assert result["lock"]["scope"] == "host", result["lock"]
    assert result["lock"]["kind"] == "local_file"
    assert not lock_path.exists(), "成功路径也要释放本机锁"
