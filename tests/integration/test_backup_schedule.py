"""备份/保留的**定时调度**（差异文档 §9.43、D-05 §6.1/§6.3/§6.4）的集成测试。

覆盖三条「定时」残余各自的 fail-closed 面：

1. 计划定义生成：固定解释器、受限身份、受保护 env、正确工作目录/回执目录，
   且定义里**没有** schtasks、没有 `--drill`、没有秘密；
2. 守护幂等：同一 due 点只执行一次（回执 O_EXCL + 台账 run_key 双闸），
   迟到记 missed 不补跑，running 但 pid 已死记 unknown 不重放；
3. retention 定时 dry-run：窗口内/被引用/HEAD 阻断、共享引用不删、
   只写提醒不执行删除（仍要 SUPER 签发 + 人工 approve + 四眼执行）；
4. 月度演练只出清单：取回产物 / 人工决策 / 业务切换三段齐全，`executed=False`。

全部用 `tmp_path` 造 catalog 与对象，**不触真备份、不注册计划任务、不删任何生产对象**。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET

import pytest

from dfc.cli import backup as backup_cli
from dfc.services.system import backup_catalog, backup_retention, backup_schedule
from dfc.services.system.backup_schedule import (
    EXIT_BUSY,
    EXIT_CONFIG,
    EXIT_FAILED,
    EXIT_MISSED,
    EXIT_OK,
    EXIT_UNKNOWN,
    GuardianError,
    ScheduleError,
    build_schedules,
    build_spec,
    claim,
    drill_plan,
    due_point,
    finish,
    read_receipt,
    receipt_path,
    render_drill_plan,
    run_backup_guardian,
    run_retention_guardian,
    write_drill_plan,
    write_task_files,
)

NS = {"t": backup_schedule.SCHEDULE_NS}
ROOT = Path(__file__).resolve().parents[2]
# 备份到点 02:00Z、保留核验到点 04:00Z：各取「刚过点的 30 秒」，late≈0.5 分钟 → decision=due
MOMENT = datetime(2026, 12, 5, 2, 0, 30, tzinfo=timezone.utc)
RET_MOMENT = datetime(2026, 12, 5, 4, 0, 30, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# 夹具：一个「像样」的冻结发行包（只造结构，不执行任何东西）
# ---------------------------------------------------------------------------
class FakeRepo:
    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "dist"
        (self.root / "dfc" / "cli").mkdir(parents=True)
        (self.root / "dfc" / "cli" / "backup.py").write_text("# frozen\n", encoding="utf-8")
        self.launcher = self.root / "deploy" / "servicectl" / "windows" / "run_with_env.py"
        self.launcher.parent.mkdir(parents=True)
        self.launcher.write_text("# launcher\n", encoding="utf-8")
        self.env_file = tmp_path / "etc" / "dfc-backup.env"
        self.env_file.parent.mkdir(parents=True)
        self.env_file.write_text("DFC_DB_DSN=postgresql://x\n", encoding="utf-8")
        self.receipts = self.root / "data" / "backup" / "receipts"


def _specs(repo: FakeRepo, **over: Any) -> list[backup_schedule.ScheduleSpec]:
    kwargs: dict[str, Any] = {
        "tasks": list(backup_schedule.TASKS),
        "python": Path(sys.executable),
        "env_file": repo.env_file,
        "repo": repo.root,
        "launcher": repo.launcher,
        "user": r"DFC\dfc-backup",
        "receipt_dir": repo.receipts,
    }
    kwargs.update(over)
    return build_schedules(**kwargs)


# ---------------------------------------------------------------------------
# 1. 计划定义：固定解释器 / 受限身份 / 路径
# ---------------------------------------------------------------------------
def test_schedule_xml_pins_interpreter_and_restricted_identity(tmp_path: Path) -> None:
    repo = FakeRepo(tmp_path)
    backup_spec, retention_spec = _specs(repo)

    xml = backup_spec.xml(now=MOMENT)
    # 只产出定义：绝不在这里调 schtasks，也不执行任何东西
    assert "schtasks" not in xml.lower()

    root = ET.fromstring(xml)
    assert root.tag.endswith("Task")
    assert root.get("version") == "1.4"

    exec_node = root.find("t:Actions/t:Exec", NS)
    assert exec_node is not None
    assert Path(exec_node.findtext("t:Command", namespaces=NS)) == Path(sys.executable)
    assert Path(exec_node.findtext("t:Command", namespaces=NS)).is_absolute()
    assert exec_node.findtext("t:WorkingDirectory", namespaces=NS) == str(repo.root)

    arguments = exec_node.findtext("t:Arguments", namespaces=NS) or ""
    assert str(repo.launcher) in arguments
    assert str(repo.env_file) in arguments
    assert "--module dfc.cli.backup" in arguments
    assert "-- guardian --task backup" in arguments
    assert f"--receipt-dir {repo.receipts}" in arguments
    assert "--drill" not in arguments

    principal = root.find("t:Principals/t:Principal", NS)
    assert principal is not None
    assert principal.findtext("t:UserId", namespaces=NS) == r"DFC\dfc-backup"
    assert principal.findtext("t:LogonType", namespaces=NS) == "Password"
    assert principal.findtext("t:RunLevel", namespaces=NS) == "LeastPrivilege"
    # 口令绝不进 XML
    assert principal.find("t:Password", NS) is None

    trigger = root.find("t:Triggers/t:TimeTrigger", NS)
    assert trigger is not None
    assert trigger.findtext("t:StartBoundary", namespaces=NS) == "2026-12-05T02:00:00Z"
    repetition = trigger.find("t:Repetition", NS)
    assert repetition is not None
    assert repetition.findtext("t:Interval", namespaces=NS) == "PT1M"

    settings = root.find("t:Settings", NS)
    assert settings is not None
    assert settings.findtext("t:MultipleInstancesPolicy", namespaces=NS) == "IgnoreNew"

    # 保留核验是另一个任务，到点时刻不同，同样不含 drill
    retention_xml = retention_spec.xml(now=MOMENT)
    retention_root = ET.fromstring(retention_xml)
    boundary = retention_root.findtext("t:Triggers/t:TimeTrigger/t:StartBoundary", namespaces=NS)
    assert boundary is not None and boundary.endswith("T04:00:00Z")
    # 边界留在「今天或更早」：分钟重复要从触发时刻立刻生效，不能等下一个 04:00
    assert datetime.strptime(boundary, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) <= MOMENT
    assert "-- guardian --task retention" in (
        retention_root.findtext("t:Actions/t:Exec/t:Arguments", namespaces=NS) or ""
    )
    assert "--drill" not in retention_xml


def test_schedule_definition_refuses_drill_secrets_and_unsafe_paths(tmp_path: Path) -> None:
    repo = FakeRepo(tmp_path)
    common = {
        "python": Path(sys.executable),
        "env_file": repo.env_file,
        "repo": repo.root,
        "launcher": repo.launcher,
        "user": r"DFC\dfc-backup",
        "receipt_dir": repo.receipts,
    }

    # 月度演练必须逐次授权：计划定义不接受 --drill
    with pytest.raises(ScheduleError, match="drill"):
        build_spec(**common, extra_args=("--drill",))

    # 绝不用 PATH 解析的 python
    with pytest.raises(ScheduleError):
        build_spec(**{**common, "python": Path("python")})

    # 不得复用 monitor/api 的全量业务环境
    monitor_env = tmp_path / "dfc-monitor.env"
    monitor_env.write_text("DFC_DB_DSN=postgresql://x\n", encoding="utf-8")
    with pytest.raises(ScheduleError, match="独立"):
        build_spec(**{**common, "env_file": monitor_env})

    # 不得用 SYSTEM / 本地别名
    with pytest.raises(ScheduleError):
        build_spec(**{**common, "user": "SYSTEM"})

    # 秘密不得进 argv
    with pytest.raises(ScheduleError):
        build_spec(**common, extra_args=("--dsn", "postgresql://u:PGPASSWORD@h/db"))

    # 发行包根目录要能验
    with pytest.raises(ScheduleError):
        build_spec(**{**common, "repo": tmp_path / "not-a-dist"})


def test_schedule_cli_print_and_out_without_registering(tmp_path: Path, capsys) -> None:
    repo = FakeRepo(tmp_path)
    argv = [
        "schedule",
        "--print",
        "--repo", str(repo.root),
        "--python", sys.executable,
        "--env-file", str(repo.env_file),
        "--receipt-dir", str(repo.receipts),
    ]
    assert backup_cli.main(argv) == EXIT_OK
    printed = capsys.readouterr().out
    assert "dfc-backup-backup" in printed and "dfc-backup-retention" in printed
    assert "schtasks" not in printed.lower()
    assert printed.count("<?xml") == 2

    out_dir = tmp_path / "tasks"
    to_out = [a for a in argv if a != "--print"] + ["--out", str(out_dir)]
    assert backup_cli.main(to_out) == EXIT_OK
    written = sorted(path.name for path in out_dir.glob("*.xml"))
    assert written == ["dfc-backup-backup.xml", "dfc-backup-retention.xml"]
    assert "PT1M" in (out_dir / "dfc-backup-backup.xml").read_text(encoding="utf-8")

    # 既不给 --print 也不给 --out：拒绝，因为没有别的事可做
    assert backup_cli.main([a for a in argv if a != "--print"]) == EXIT_CONFIG


def test_write_task_files_single_xml_target(tmp_path: Path) -> None:
    repo = FakeRepo(tmp_path)
    only_backup = _specs(repo, tasks=["backup"])
    target = tmp_path / "one.xml"
    assert write_task_files(only_backup, target) == [target]
    assert target.is_file()
    with pytest.raises(ScheduleError):
        write_task_files(_specs(repo), target)


# ---------------------------------------------------------------------------
# 2. 守护幂等：同一 due 点只跑一次
# ---------------------------------------------------------------------------
def test_due_point_is_stable_and_slot_keyed() -> None:
    morning = due_point(now=MOMENT, task="backup")
    again = due_point(now=MOMENT + timedelta(minutes=17), task="backup")
    assert morning.key == again.key == "backup:daily:2026-12-05T02:00Z"
    # late 以「最近一个到期点」为基准：MOMENT 刚过点 30 秒 → 0.5 分钟；03:00 时 → 60 分钟
    assert morning.late_minutes(MOMENT) == pytest.approx(0.5)
    assert morning.late_minutes(datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc)) == pytest.approx(60.0)
    assert morning.as_dict()["at"] == "2026-12-05T02:00:00Z"

    first = due_point(now=MOMENT, task="backup", policy="interval", interval_minutes=15)
    second = due_point(now=MOMENT + timedelta(minutes=5), task="backup", policy="interval", interval_minutes=15)
    third = due_point(now=MOMENT + timedelta(minutes=20), task="backup", policy="interval", interval_minutes=15)
    assert first.key == second.key != third.key


def test_receipt_claim_is_exclusive(tmp_path: Path) -> None:
    key = "backup:daily:2026-12-05T02:00Z"
    claimed, receipt = claim(tmp_path, key, task="backup", now=MOMENT)
    assert claimed is True and receipt["state"] == backup_schedule.RECEIPT_RUNNING
    assert receipt_path(tmp_path, key).is_file()
    again, existing = claim(tmp_path, key, task="backup", now=MOMENT)
    assert again is False and existing["state"] == backup_schedule.RECEIPT_RUNNING
    finish(tmp_path, key, state=backup_schedule.RECEIPT_SUCCEEDED, now=MOMENT, extra={"run_id": "r1"})
    assert read_receipt(tmp_path, key)["state"] == backup_schedule.RECEIPT_SUCCEEDED


@pytest.mark.asyncio
async def test_backup_guardian_runs_once_per_due(tmp_path: Path) -> None:
    calls: list[str] = []

    async def runner(due: backup_schedule.DuePoint) -> dict[str, Any]:
        calls.append(due.key)
        return {"state": "succeeded", "id": "run-1"}

    first = await run_backup_guardian(receipt_dir=tmp_path, runner=runner, now=MOMENT)
    assert first.exit_code == EXIT_OK and first.decision == "due"
    assert first.receipt is not None and first.receipt["state"] == "succeeded"

    # 同一 due 点再触发一次（模拟计划任务每分钟调起）：幂等跳过，不再执行
    second = await run_backup_guardian(
        receipt_dir=tmp_path, runner=runner, now=MOMENT + timedelta(minutes=1)
    )
    assert second.exit_code == EXIT_OK and second.decision == "duplicate_done"
    assert calls == ["backup:daily:2026-12-05T02:00Z"]

    # 新的一天就是新 due 点，可以再跑
    tomorrow = MOMENT + timedelta(days=1)
    third = await run_backup_guardian(receipt_dir=tmp_path, runner=runner, now=tomorrow)
    assert third.exit_code == EXIT_OK and third.due.key.endswith("2026-12-06T02:00Z")
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_backup_guardian_missed_is_recorded_not_replayed(tmp_path: Path) -> None:
    calls: list[str] = []

    async def runner(due: backup_schedule.DuePoint) -> dict[str, Any]:  # pragma: no cover
        calls.append(due.key)
        return {"state": "succeeded"}

    late = MOMENT + timedelta(minutes=600)
    missed = await run_backup_guardian(
        receipt_dir=tmp_path, runner=runner, now=late, max_lateness_minutes=180
    )
    assert missed.exit_code == EXIT_MISSED and missed.decision == "missed"
    assert missed.receipt is not None and missed.receipt["state"] == "missed"
    assert calls == []  # 只对账，不堆积补跑

    again = await run_backup_guardian(
        receipt_dir=tmp_path, runner=runner, now=late + timedelta(minutes=1)
    )
    assert again.exit_code == EXIT_MISSED and again.decision == "duplicate_missed"
    assert calls == []


@pytest.mark.asyncio
async def test_backup_guardian_failure_marks_receipt_and_returns_code(tmp_path: Path) -> None:
    async def boom(due: backup_schedule.DuePoint) -> dict[str, Any]:
        raise RuntimeError("pg_dump 挂了")

    failed = await run_backup_guardian(receipt_dir=tmp_path, runner=boom, now=MOMENT)
    assert failed.exit_code == EXIT_FAILED and failed.decision == "failed"
    receipt = read_receipt(tmp_path, failed.due.key)
    assert receipt is not None
    assert receipt["state"] == "failed"
    assert receipt["error_type"] == "RuntimeError"
    assert "pg_dump 挂了" in receipt["error"]

    async def not_succeeded(due: backup_schedule.DuePoint) -> dict[str, Any]:
        return {"state": "failed", "error_code": "artifact_empty"}

    other_dir = tmp_path / "second"
    second = await run_backup_guardian(receipt_dir=other_dir, runner=not_succeeded, now=MOMENT)
    assert second.exit_code == EXIT_FAILED
    assert read_receipt(other_dir, second.due.key)["state"] == "failed"


@pytest.mark.asyncio
async def test_backup_guardian_busy_and_abandoned_are_not_replayed(tmp_path: Path) -> None:
    busy = await run_backup_guardian(
        receipt_dir=tmp_path,
        runner=None,
        now=MOMENT,
        dry_run=True,
    )
    assert busy.exit_code == EXIT_OK and busy.detail["dry_run"] is True
    # dry-run 不写回执
    assert read_receipt(tmp_path, busy.due.key) is None

    key = "backup:daily:2026-12-05T02:00Z"
    claim(tmp_path, key, task="backup", now=MOMENT)
    # 回执里 pid 就是本进程：上一轮还在跑 → busy，不并发重入
    running = await run_backup_guardian(receipt_dir=tmp_path, runner=None, now=MOMENT)
    assert running.exit_code == EXIT_BUSY and running.decision == "busy"

    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait(timeout=30)
    abandoned = tmp_path / "abandoned"
    abandoned.mkdir()
    claim(abandoned, key, task="backup", now=MOMENT)
    path = receipt_path(abandoned, key)
    body = json.loads(path.read_text(encoding="utf-8"))
    body["pid"] = int(proc.pid)
    path.write_text(json.dumps(body), encoding="utf-8")
    dead = await run_backup_guardian(receipt_dir=abandoned, runner=None, now=MOMENT)
    # 效果未知：不盲重放
    assert dead.exit_code == EXIT_UNKNOWN and dead.decision == "abandoned_unknown"


@pytest.mark.asyncio
async def test_backup_guardian_without_runner_is_config_error(tmp_path: Path) -> None:
    with pytest.raises(GuardianError):
        await run_backup_guardian(receipt_dir=tmp_path, runner=None, now=MOMENT)


def test_guardian_cli_exit_codes(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("DFC_DB_DSN", raising=False)
    # 用 interval 策略：真实时钟下的当前桶必然「刚到点」，daily 会因迟到而记 missed
    common = [
        "guardian", "--task", "backup", "--receipt-dir", str(tmp_path),
        "--policy", "interval", "--interval-minutes", "15",
    ]
    # dry-run 只判定：0
    assert backup_cli.main(common + ["--dry-run"]) == EXIT_OK
    # 真要执行却没有 DSN：配置错 2，不假装跑过
    assert backup_cli.main(common) == EXIT_CONFIG


# ---------------------------------------------------------------------------
# 3. retention 定时 dry-run：窗口 / 共享引用阻断，只提醒不删
# ---------------------------------------------------------------------------
def _sha(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


def _entry(kind: str, path: Path) -> dict[str, Any]:
    return {"kind": kind, "ref": str(path), "sha256": _sha(path), "size_bytes": path.stat().st_size}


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

    def generation(self, *, files: list[Path], days_old: float = 0, kind: str = "pg_dump") -> str:
        entries = [_entry(kind, path) for path in files]
        created = datetime.now(timezone.utc) - timedelta(days=days_old)
        generation = self.catalog.create_generation(entries, now=created)
        gid = generation["generation_id"]
        assert self.catalog.verify_generation(gid, now=created).get("usable") is True
        return gid

    def released(self, *, files: list[Path], days_old: float = 40) -> str:
        gid = self.generation(files=files, days_old=days_old)
        self.catalog.release(gid, reason="测试：窗口外旧链", released_by="tester")
        return gid


@pytest.mark.asyncio
async def test_retention_guardian_blocks_window_and_shared_references(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    shared = rig.object("shared.dump")
    old = rig.released(files=[rig.object("old.dump"), shared])   # 窗口外 + 共享引用
    young = rig.released(files=[shared], days_old=3)             # 窗口内，且共享同一对象
    head = rig.generation(files=[rig.object("head.dump")], days_old=0)

    result = await run_retention_guardian(
        receipt_dir=tmp_path / "receipts", catalog=rig.catalog, now=RET_MOMENT
    )
    assert result.exit_code == EXIT_OK
    assert result.decision in {"approval_required", "no_candidates"}
    body = json.loads(Path(result.detail["reminder_path"]).read_text(encoding="utf-8"))

    # 只算不删
    assert body["executed"] is False and body["deletes"] == 0
    assert body["approvals"] == []
    assert body["next_steps"] and len(body["next_steps"]) == 4
    assert "SUPER" in " ".join(body["next_steps"])
    # 窗口内与共享引用都要出现阻断/共享证据
    assert body["window_days"] == 30
    assert body["summary"]["blockers"] >= 1
    assert body["summary"]["shared_objects"] >= 1
    reasons = " ".join(str(item.get("reason", "")) for item in body["blockers"])
    assert "窗口" in reasons or "引用" in reasons
    shared_refs = {item["ref"] for item in body["shared_objects"]}
    assert str(shared) in shared_refs
    assert {row["generation_id"] for row in body["candidates"]} <= {old, young, head} - {head}

    # 同 due 点第二次：幂等，不再产生第二份提醒
    again = await run_retention_guardian(
        receipt_dir=tmp_path / "receipts", catalog=rig.catalog, now=RET_MOMENT + timedelta(minutes=2)
    )
    assert again.decision == "duplicate_done"
    reminders = list((tmp_path / "receipts" / "retention").glob("*.json"))
    assert len(reminders) == 1


@pytest.mark.asyncio
async def test_retention_guardian_reports_approval_pending_manual_execute(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    target = rig.object("old.dump")
    rig.released(files=[target], days_old=45)

    planned = backup_retention.plan(rig.catalog)
    assert planned["candidates"], planned
    approval = backup_retention.approve(
        rig.catalog, planned["plan_id"], approver="super-user", superuser=True, note="测试签发"
    )
    assert approval["approval_id"].startswith("rta_")

    result = await run_retention_guardian(
        receipt_dir=tmp_path / "receipts", catalog=rig.catalog, now=RET_MOMENT
    )
    assert result.exit_code == EXIT_OK
    body = json.loads(Path(result.detail["reminder_path"]).read_text(encoding="utf-8"))
    assert body["decision"] == "approved_pending_manual_execute"
    assert body["approvals"][0]["approver"] == "super-user"
    # 已签发也绝不自动删：对象还在，提醒里写明要人工四眼执行
    assert target.is_file()
    assert body["executed"] is False and body["deletes"] == 0


@pytest.mark.asyncio
async def test_retention_guardian_without_catalog_fails_loudly(tmp_path: Path) -> None:
    result = await run_retention_guardian(
        receipt_dir=tmp_path / "receipts", catalog_dir=None, now=RET_MOMENT
    )
    assert result.exit_code == EXIT_FAILED
    receipt = read_receipt(tmp_path / "receipts", result.due.key)
    assert receipt is not None and receipt["state"] == "failed"


def test_retention_reminder_lines_are_readable(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.released(files=[rig.object("old.dump")], days_old=45)
    lines = backup_schedule.reminder_lines(backup_retention.plan(rig.catalog))
    assert any("plan_id=" in line for line in lines)
    assert any("窗口" in line or "候选" in line for line in lines)


# ---------------------------------------------------------------------------
# 4. 月度演练清单
# ---------------------------------------------------------------------------
def test_drill_plan_lists_retrieval_decisions_and_cutover(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    dump = rig.object("dfc-20261205.dump", b"PGDMP-fake")
    rig.catalog.promote(rig.generation(files=[dump]))

    plan = drill_plan(
        catalog=rig.catalog,
        now=MOMENT,
        target_db="dfc_drill_202612",
        operator="ops-a",
        restore_root=str(tmp_path / "restore"),
        source_db="dfc",
    )
    assert plan["executed"] is False and plan["requires_authorization"] is True
    assert plan["kind"] == "dfc.backup.drill-plan"
    assert plan["checklist_complete"] is True
    assert plan["meta"]["target_db"] == "dfc_drill_202612"
    assert plan["meta"]["drill_max_age_days"] == 31

    assert [row["ref"] for row in plan["retrieval"]["artifacts"]] == [str(dump)]
    steps = plan["retrieval"]["steps"]
    assert [step["id"] for step in steps] == [f"R{index}" for index in range(1, 9)]
    assert all(step["command"] and step["evidence"] for step in steps)
    assert str(dump) in " ".join(step["command"] for step in steps)

    decisions = plan["decisions"]
    assert len(decisions) == 10
    assert [row["id"] for row in decisions] == [f"D{index}" for index in range(1, 11)]
    assert all(row["question"] and row["evidence"] for row in decisions)

    cutover = plan["cutover"]
    assert [row["id"] for row in cutover["before"]] == [f"B{index}" for index in range(1, 6)]
    assert len(cutover["during"]) == 6 and len(cutover["after"]) == 6
    assert plan["blockers"] and plan["next_actions"]

    markdown = render_drill_plan(plan)
    assert "## 1. 取回产物" in markdown
    assert "## 2. 人工决策" in markdown
    assert "- [ ] **R1**" in markdown
    assert "checklist_complete=True" in markdown


def test_drill_plan_without_restore_point_is_incomplete(tmp_path: Path) -> None:
    rig = Rig(tmp_path)  # 空 catalog：没有 HEAD，也就没有可取回的产物

    plan = drill_plan(catalog=rig.catalog, now=MOMENT, target_db="dfc_drill_empty")
    assert plan["retrieval"]["artifacts"] == []
    assert plan["checklist_complete"] is False
    assert any("没有可取回产物" in line for line in plan["blockers"])
    assert "（HEAD 无可取回产物）" in render_drill_plan(plan)


def test_drill_plan_writes_both_files(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.generation(files=[rig.object("dfc-20261205.dump")])
    plan = drill_plan(catalog=rig.catalog, now=MOMENT, target_db="dfc_drill_x")
    out = tmp_path / "drill"
    written = write_drill_plan(plan, out)
    assert sorted(path.name for path in written) == ["drill-plan.json", "drill-plan.md"]
    assert json.loads((out / "drill-plan.json").read_text(encoding="utf-8"))["executed"] is False

    named = write_drill_plan(plan, tmp_path / "202612.md")
    assert sorted(path.name for path in named) == ["202612.json", "202612.md"]


def test_drill_cli_plan_outputs_markdown_and_files(tmp_path: Path, capsys) -> None:
    rig = Rig(tmp_path)
    rig.generation(files=[rig.object("dfc-20261205.dump")])
    base = ["drill", "--catalog-dir", str(rig.root), "--target-db", "dfc_drill_cli"]

    assert backup_cli.main(base + ["--plan"]) == EXIT_OK
    printed = capsys.readouterr().out
    assert "# " in printed and "## 3." in printed

    out = tmp_path / "plan.md"
    assert backup_cli.main(base + ["--plan", "--out", str(out)]) == EXIT_OK
    assert out.is_file() and (tmp_path / "plan.json").is_file()

    # 没有 --plan 就什么都不做（演练执行需逐次授权）
    assert backup_cli.main(base) == EXIT_CONFIG
