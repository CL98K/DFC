"""retention 双进程互斥与「持锁进程断链」隔离（真连 PG，不 mock advisory lock）。

覆盖 task-129 要求的两条证据：

1. **双进程并发 execute**：两个独立 python 进程（各自一条 PG 连接）同时处理同一
   个已批准 plan。``pg_try_advisory_lock(ADVISORY_LOCK_KEY)`` 是会话级排它锁，因此
   恰有一个进程进入删除段；另一个在取锁前 CAS、取锁、锁内复核任一处失败，报
   ``common.version_conflict``，一个对象都不删。事后：对象只删一次、执行记录恰一份、
   ``retention.execute``/``retention.review`` 审计各一条、PG 台账
   ``public.dfc_backup_retention_approval`` 按 plan_id 恰一行。
2. **断链隔离**：进程 A 拿到锁后 ``terminate()``（模拟进程/连接异常消失）。
   PostgreSQL 会随会话断开释放 advisory lock，进程 B 必须在有界时间内拿到锁并完成
   执行，不能永久卡死。

子进程通过临时 runner 脚本调用服务函数，不走 CLI：CLI 的 ``ApiError`` 处理分支引用
了不存在的 ``exc.code``（见 docs/impl/subagents/retention-two-process.md），会把锁冲突
变成 AttributeError，掩盖本用例要验证的错误码。每个 ``communicate`` 都有硬超时。
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.system import backup_catalog
from dfc.services.system.backup_retention import (
    ADVISORY_LOCK_KEY,
    _acquire_pg_advisory_lock,
    _release_lock,
    approve,
    plan,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
OBJECT_COUNT = 40  # 单代多对象：把删除段拉长，让「撞锁」成为常态而不是偶然
CHILD_TIMEOUT_S = 60.0
LOCK_WAIT_S = 30.0


# ---------------------------------------------------------------------------
# 子进程 runner：只调用服务函数，stdout 单行 JSON 回报
# ---------------------------------------------------------------------------
CHILD_SOURCE = r'''"""retention 双进程测试的临时子进程 runner（由父测试生成，勿提交）。"""
from __future__ import annotations

import json
import os
import sys
import time
import traceback
from pathlib import Path

from dfc.services.system import backup_catalog
from dfc.services.system.backup_retention import (
    ApiError,
    _acquire_pg_advisory_lock,
    _release_lock,
    execute,
)


def emit(payload):
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()


def run_execute(catalog, job):
    body = execute(
        catalog,
        job["plan_id"],
        approval_id=job["approval_id"],
        executor=job["executor"],
        reviewer=job["reviewer"],
        object_root=Path(job["object_root"]) if job.get("object_root") else None,
        dsn=job["dsn"],
    )
    return {
        "ok": True,
        "execution_id": body["execution_id"],
        "plan_id": body["plan_id"],
        "lock": body["lock"],
        "summary": body["summary"],
    }


def main() -> int:
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    catalog = backup_catalog.Catalog(Path(job["catalog_root"]))
    dsn = job["dsn"]
    mode = job["mode"]
    if job.get("ready_file"):
        Path(job["ready_file"]).write_text(str(os.getpid()), encoding="utf-8")
    try:
        if mode == "execute":
            barrier = job.get("barrier_file")
            if barrier:
                deadline = time.time() + 20.0
                while not Path(barrier).exists():
                    if time.time() > deadline:
                        emit({"ok": False, "kind": "BarrierTimeout", "pid": os.getpid()})
                        return 5
                    time.sleep(0.01)
            emit(run_execute(catalog, job))
            return 0

        if mode == "hold":
            lock = None
            attempts = 0
            deadline = time.time() + float(job.get("wait_seconds", 20.0))
            while lock is None:
                attempts += 1
                try:
                    lock = _acquire_pg_advisory_lock(dsn, actor=job["executor"])
                except ApiError as exc:
                    if exc.err != "common.version_conflict" or time.time() > deadline:
                        raise
                    time.sleep(0.05)
            info = lock.describe()
            Path(job["marker_file"]).write_text(
                json.dumps(
                    {"backend_pid": info["backend_pid"], "attempts": attempts, "key": info["key"]}
                ),
                encoding="utf-8",
            )
            emit({"ok": True, "event": "locked", "backend_pid": info["backend_pid"], "attempts": attempts})
            time.sleep(float(job["hold_seconds"]))  # 故意持锁；父进程会 terminate 掉本进程
            _release_lock(lock)
            emit({"ok": True, "event": "released"})
            return 0

        if mode == "wait_and_execute":
            started = time.time()
            deadline = started + float(job["wait_seconds"])
            attempts = 0
            while True:
                attempts += 1
                try:
                    lock = _acquire_pg_advisory_lock(dsn, actor=job["executor"])
                except ApiError as exc:
                    if exc.err != "common.version_conflict":
                        raise
                    if time.time() > deadline:
                        emit({"ok": False, "kind": "LockTimeout", "attempts": attempts})
                        return 6
                    time.sleep(0.05)
                    continue
                waited_ms = int((time.time() - started) * 1000)
                _release_lock(lock)  # 探针锁立刻还给 execute 自己取
                break
            report = run_execute(catalog, job)
            report["attempts"] = attempts
            report["waited_ms"] = waited_ms
            emit(report)
            return 0

        emit({"ok": False, "kind": "UnknownMode", "mode": mode})
        return 7
    except ApiError as exc:
        emit(
            {
                "ok": False,
                "kind": "ApiError",
                "err": exc.err,
                "message": exc.message,
                "data": exc.data,
            }
        )
        return 3
    except Exception as exc:  # noqa: BLE001 - 子进程必须把异常变成可断言的回报
        traceback.print_exc()
        emit({"ok": False, "kind": type(exc).__name__, "message": str(exc)})
        return 4


if __name__ == "__main__":
    sys.exit(main())
'''


# ---------------------------------------------------------------------------
# 夹具：catalog + 一代多对象 released + HEAD（与既有 retention 测试同构）
# ---------------------------------------------------------------------------
def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _entry(path: Path) -> dict[str, Any]:
    return {
        "kind": "object",
        "ref": str(path),
        "sha256": _sha(path),
        "size_bytes": path.stat().st_size,
    }


class _Rig:
    """复用 test_retention_concurrency.Rig 的造数方式，只把单对象换成 N 个对象。"""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "catalog"
        self.objects = tmp_path / "objects"
        self.objects.mkdir(parents=True)
        self.catalog = backup_catalog.Catalog(self.root)

    def generation(self, *, files: list[Path], days_old: float = 0.0) -> str:
        created = timeutil.now() - timedelta(days=days_old)
        generation = self.catalog.create_generation([_entry(path) for path in files], now=created)
        gid = generation["generation_id"]
        assert self.catalog.verify_generation(gid, now=created).get("usable") is True
        return gid

    def approved_many(self, *, dsn: str, count: int = OBJECT_COUNT) -> tuple[dict[str, Any], dict[str, Any]]:
        """一代窗口外 released（N 个对象）+ 一个 HEAD，签发审批并登记 PG 台账。"""
        self.old_files = []
        for index in range(count):
            path = self.objects / f"old-{index:03d}.bin"
            path.write_bytes(f"old-payload-{index}".encode() * 32)
            self.old_files.append(path)
        released = self.generation(files=self.old_files, days_old=40)
        self.catalog.release(released, reason="测试：窗口外旧链", released_by="tester")
        head_file = self.objects / "head.bin"
        head_file.write_bytes(b"head-payload")
        self.head_file = head_file
        head = self.generation(files=[head_file])
        self.catalog.promote(head)
        doc = plan(self.catalog)
        assert doc["summary"]["deletable_objects"] == count, doc["summary"]
        approval = approve(self.catalog, doc["plan_id"], approver="alice", superuser=True, dsn=dsn)
        return doc, approval


# ---------------------------------------------------------------------------
# 子进程编排
# ---------------------------------------------------------------------------
def _runner_script(tmp_path: Path) -> Path:
    script = tmp_path / "retention_two_process_runner.py"
    script.write_text(CHILD_SOURCE, encoding="utf-8")
    return script


def _spawn(tmp_path: Path, script: Path, job: dict[str, Any]) -> subprocess.Popen[str]:
    job_path = tmp_path / f"job-{job['name']}.json"
    job_path.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(REPO_ROOT) + (os.pathsep + existing if existing else "")
    env["PYTHONIOENCODING"] = "utf-8"
    return subprocess.Popen(
        [sys.executable, str(script), str(job_path)],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def _kill(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is None:
        proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover - 进程树卡死时的最后兜底
            pass


def _wait_file(
    path: Path, proc: subprocess.Popen[str], timeout: float, *, label: str
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise AssertionError(
                f"{label} 在 {path.name} 出现前退出（rc={proc.returncode}）："
                f"stderr={proc.stderr.read()!r}"
            )
        time.sleep(0.02)
    _kill(proc)
    raise AssertionError(f"{label} 超过 {timeout}s 仍未写出 {path.name}（疑似卡在锁上）")


def _messages(text: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            found.append(payload)
    return found


def _finish(
    proc: subprocess.Popen[str], timeout: float, *, label: str
) -> tuple[int, list[dict[str, Any]], str]:
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill(proc)
        raise AssertionError(f"{label} 超过 {timeout}s 未退出（子进程没有硬超时保护）")
    assert proc.returncode is not None
    return proc.returncode, _messages(out), err


def _result(messages: list[dict[str, Any]], *, label: str) -> dict[str, Any]:
    for message in reversed(messages):
        if "ok" in message:
            return message
    raise AssertionError(f"{label} 没有输出结果 JSON：{messages!r}")


def _trace(message: str) -> None:
    """设 DFC_RETENTION_TRACE=1 时把子进程证据打到 stdout（pytest -s 可见）。

    默认安静；排查「谁赢、谁被拒、等了多久」时用它取证，不改变任何断言。
    """
    if os.environ.get("DFC_RETENTION_TRACE"):
        print(f"[retention-two-process] {message}", flush=True)


# ---------------------------------------------------------------------------
# 共享断言：恰好一次删除 + 台账/审计/锁都干净
# ---------------------------------------------------------------------------
def _read_audit(rig: _Rig) -> list[dict[str, Any]]:
    path = rig.root / "retention" / "audit.log"
    assert path.is_file(), f"审计文件不存在：{path}"
    items = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    # audit.log 是带哈希链的封套：{seq, at, prev, hash, record:{action,...}}
    return [item.get("record", item) for item in items]


def _assert_single_execution(
    rig: _Rig, doc: dict[str, Any], approval: dict[str, Any], dsn: str
) -> dict[str, Any]:
    executions = sorted((rig.root / "retention" / "executions").glob("rtx_*.json"))
    assert len(executions) == 1, f"执行记录应恰一份，实际 {[p.name for p in executions]}"
    body = json.loads(executions[0].read_text(encoding="utf-8"))
    assert body["plan_id"] == doc["plan_id"]
    assert body["approval_id"] == approval["approval_id"]
    # 执行记录自证：走的是 PG advisory lock（跨进程/跨机），不是本机 O_EXCL
    assert body["lock"]["kind"] == "pg_advisory", body["lock"]
    assert body["lock"]["scope"] == "cluster", body["lock"]
    assert body["lock"]["key"] == str(ADVISORY_LOCK_KEY), body["lock"]
    assert isinstance(body["lock"]["backend_pid"], int), body["lock"]
    assert body["summary"] == {"deleted": 1, "unknown": 0}, body["summary"]
    deleted = [entry for entry in body["results"][0]["objects"] if entry["action"] == "deleted"]
    assert len(deleted) == OBJECT_COUNT, f"应删 {OBJECT_COUNT} 个对象，实际 {len(deleted)}"
    assert not any(path.exists() for path in rig.old_files), "仍有旧代对象残留"
    assert rig.head_file.is_file(), "HEAD 对象被误删"

    actions = [record["action"] for record in _read_audit(rig)]
    assert actions.count("retention.execute") == 1, actions
    assert actions.count("retention.review") == 1, actions

    with psycopg.connect(dsn, connect_timeout=5) as conn:
        by_plan = conn.execute(
            "SELECT count(*) FROM public.dfc_backup_retention_approval WHERE plan_id = %s",
            (doc["plan_id"],),
        ).fetchone()[0]
        by_approval = conn.execute(
            "SELECT count(*) FROM public.dfc_backup_retention_approval WHERE approval_id = %s",
            (approval["approval_id"],),
        ).fetchone()[0]
    assert by_plan == 1, f"台账按 plan_id 应恰一行，实际 {by_plan}"
    assert by_approval == 1, f"台账按 approval_id 应恰一行，实际 {by_approval}"
    return body


def _assert_lock_free(dsn: str) -> None:
    lock = _acquire_pg_advisory_lock(dsn, actor="post-check")
    try:
        assert lock.describe()["kind"] == "pg_advisory"
    finally:
        _release_lock(lock)


# ---------------------------------------------------------------------------
# 用例 1：双进程并发 execute，恰一个成功
# ---------------------------------------------------------------------------
def test_two_process_execute_has_single_winner(tmp_path: Path, migrated_dsn: str) -> None:
    rig = _Rig(tmp_path)
    doc, approval = rig.approved_many(dsn=migrated_dsn)
    script = _runner_script(tmp_path)
    barrier = tmp_path / "barrier"

    def job(name: str, executor: str, reviewer: str) -> dict[str, Any]:
        return {
            "name": name,
            "mode": "execute",
            "catalog_root": str(rig.root),
            "plan_id": doc["plan_id"],
            "approval_id": approval["approval_id"],
            "executor": executor,
            "reviewer": reviewer,
            "object_root": str(rig.objects),
            "dsn": migrated_dsn,
            "ready_file": str(tmp_path / f"{name}-ready"),
            "barrier_file": str(barrier),
        }

    first = _spawn(tmp_path, script, job("proc-a", "proc-a-exec", "proc-a-rev"))
    second = _spawn(tmp_path, script, job("proc-b", "proc-b-exec", "proc-b-rev"))
    try:
        _wait_file(tmp_path / "proc-a-ready", first, 20, label="进程 A")
        _wait_file(tmp_path / "proc-b-ready", second, 20, label="进程 B")
        barrier.write_text("go", encoding="utf-8")
        rc_a, msg_a, err_a = _finish(first, CHILD_TIMEOUT_S, label="进程 A")
        rc_b, msg_b, err_b = _finish(second, CHILD_TIMEOUT_S, label="进程 B")
    finally:
        _kill(first)
        _kill(second)

    reports = {
        "proc-a": _result(msg_a, label="进程 A"),
        "proc-b": _result(msg_b, label="进程 B"),
    }
    _trace(
        f"用例1 rc: proc-a={rc_a} proc-b={rc_b}；"
        f"proc-a={reports['proc-a']!r} stderr={err_a!r}；"
        f"proc-b={reports['proc-b']!r} stderr={err_b!r}"
    )
    winners = [name for name, report in reports.items() if report.get("ok") is True]
    losers = [name for name, report in reports.items() if report.get("ok") is False]
    assert len(winners) == 1, f"应恰一个进程成功，实际 winners={winners} reports={reports}"
    assert len(losers) == 1, f"应恰一个进程因锁失败，实际 losers={losers} reports={reports}"

    assert sorted([rc_a, rc_b]) == [0, 3], (
        f"成功进程应 exit 0、锁冲突进程应 exit 3；实际 A={rc_a} B={rc_b}；"
        f"stderr A={err_a!r} B={err_b!r}"
    )
    loser = reports[losers[0]]
    assert loser["kind"] == "ApiError", loser
    assert loser["err"] == "common.version_conflict", loser
    assert loser["message"], loser

    winner = reports[winners[0]]
    body = _assert_single_execution(rig, doc, approval, migrated_dsn)
    assert winner["execution_id"] == body["execution_id"], (winner, body["execution_id"])
    _assert_lock_free(migrated_dsn)


# ---------------------------------------------------------------------------
# 用例 2：持锁进程 terminate 后，另一个进程必须有界等待并完成
# ---------------------------------------------------------------------------
def test_holder_death_releases_lock_for_next_process(
    tmp_path: Path, migrated_dsn: str
) -> None:
    rig = _Rig(tmp_path)
    doc, approval = rig.approved_many(dsn=migrated_dsn)
    script = _runner_script(tmp_path)
    marker = tmp_path / "holder-locked.json"

    holder = _spawn(
        tmp_path,
        script,
        {
            "name": "holder",
            "mode": "hold",
            "catalog_root": str(rig.root),
            "dsn": migrated_dsn,
            "executor": "proc-a-holder",
            "ready_file": str(tmp_path / "holder-ready"),
            "marker_file": str(marker),
            "wait_seconds": 20.0,
            "hold_seconds": 60.0,
        },
    )
    try:
        _wait_file(marker, holder, 20, label="持锁进程 A")
        info = json.loads(marker.read_text(encoding="utf-8"))
        assert isinstance(info["backend_pid"], int), info
        # A 真的持有跨进程锁：本进程新开连接抢锁必须立刻被拒
        with pytest.raises(ApiError) as denied:
            _acquire_pg_advisory_lock(migrated_dsn, actor="parent-probe")
        assert denied.value.err == "common.version_conflict"
        # A 只持锁、没进删除段
        assert all(path.exists() for path in rig.old_files)
        assert rig.head_file.is_file()

        holder.terminate()
        try:
            holder.wait(timeout=10)
        except subprocess.TimeoutExpired:
            raise AssertionError("terminate() 后 10s 内进程 A 仍未退出")
        err_holder = ""
        try:
            _, err_holder = holder.communicate(timeout=5)  # 排干管道，避免 ResourceWarning
        except subprocess.TimeoutExpired:  # pragma: no cover - 僵尸进程兜底
            _kill(holder)
    finally:
        _kill(holder)

    assert holder.returncode is not None
    _trace(f"用例2 持锁进程 A terminate 后 rc={holder.returncode}；stderr={err_holder!r}")

    waiter = _spawn(
        tmp_path,
        script,
        {
            "name": "waiter",
            "mode": "wait_and_execute",
            "catalog_root": str(rig.root),
            "plan_id": doc["plan_id"],
            "approval_id": approval["approval_id"],
            "executor": "proc-b-exec",
            "reviewer": "proc-b-rev",
            "object_root": str(rig.objects),
            "dsn": migrated_dsn,
            "ready_file": str(tmp_path / "waiter-ready"),
            "wait_seconds": LOCK_WAIT_S,
        },
    )
    try:
        _wait_file(tmp_path / "waiter-ready", waiter, 20, label="进程 B")
        rc_b, msg_b, err_b = _finish(waiter, CHILD_TIMEOUT_S, label="进程 B")
    finally:
        _kill(waiter)

    report = _result(msg_b, label="进程 B")
    _trace(f"用例2 进程 B rc={rc_b} attempts={report['attempts']} waited_ms={report['waited_ms']} stderr={err_b!r}")
    assert rc_b == 0, f"进程 B 应完成执行（rc=0），实际 rc={rc_b}：{report!r} stderr={err_b!r}"
    assert report["ok"] is True, report
    assert report["attempts"] >= 1, report
    assert report["waited_ms"] < int(LOCK_WAIT_S * 1000), (
        f"进程 B 等锁 {report['waited_ms']}ms，超过 {LOCK_WAIT_S}s 上限（锁没有随断链释放）"
    )
    body = _assert_single_execution(rig, doc, approval, migrated_dsn)
    assert report["execution_id"] == body["execution_id"], (report, body["execution_id"])
    _assert_lock_free(migrated_dsn)
