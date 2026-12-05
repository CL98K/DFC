"""备份/保留**定时调度**的纯单测（差异文档 §9.43、D-05 §6.1/§6.3/§6.4）。

与 `tests/integration/test_backup_schedule.py` 的分工：这里不连数据库、不跑 CLI 子进程、
只碰 `tmp_path`，验证四件事的**规则本身**：

1. 计划定义：XML 字段齐全（固定解释器 / 受限身份 / 受保护 env / 无口令 / 无 schtasks / 无 drill），
   且时区口径是「UTC 存储、本地触发」；
2. 幂等：同一个 due key 的回执只能被抢占一次，重复触发不再执行也不覆盖已成事实；
3. 到期筛选：迟到超窗记 `missed` 不补跑；窗口内/窗口外的候选按 ≥30d 边界算；
4. 门禁与清单：retention 非 SUPER 签发被拒、有签发也只提醒不删；`drill --plan` 三段清单齐全。
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import backup_catalog, backup_retention, backup_schedule
from dfc.services.system.backup_schedule import (
    EXIT_MISSED,
    EXIT_OK,
    GuardianError,
    ScheduleError,
    build_schedules,
    build_spec,
    claim,
    due_point,
    finish,
    read_receipt,
    run_backup_guardian,
    run_retention_guardian,
    write_task_files,
)

NS = {"t": backup_schedule.SCHEDULE_NS}
MOMENT = datetime(2026, 12, 5, 2, 0, 30, tzinfo=timezone.utc)
RET_MOMENT = datetime(2026, 12, 5, 4, 0, 30, tzinfo=timezone.utc)


# --------------------------------------------------------------------------- #
# 夹具：一个假的「发行包目录」（不装任何东西，只造出被校验的路径）
# --------------------------------------------------------------------------- #
@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "dist"
    (root / "dfc" / "cli").mkdir(parents=True)
    (root / "dfc" / "cli" / "backup.py").write_text("# stub\n", encoding="utf-8")
    launcher = root / "deploy" / "servicectl" / "windows" / "run_with_env.py"
    launcher.parent.mkdir(parents=True)
    launcher.write_text("# stub\n", encoding="utf-8")
    etc = tmp_path / "etc"
    etc.mkdir()
    (etc / "dfc-backup.env").write_text("DFC_DB_DSN=postgresql://x@h/db\n", encoding="utf-8")
    return root


@pytest.fixture()
def env_file(repo: Path) -> Path:
    return repo.parent / "etc" / "dfc-backup.env"


def _spec(repo: Path, tmp_path: Path, **over: Any):
    kwargs: dict[str, Any] = {
        "task": "backup",
        "python": Path(__import__("sys").executable),
        "env_file": repo.parent / "etc" / "dfc-backup.env",
        "repo": repo,
        "receipt_dir": tmp_path / "receipts",
    }
    kwargs.update(over)
    return build_spec(**kwargs)


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _entry(kind: str, path: Path) -> dict[str, Any]:
    return {"kind": kind, "ref": str(path), "sha256": _sha(path), "size_bytes": path.stat().st_size}


class Rig:
    """tmp_path 里的最小 catalog：造代、验证、发布旧链。"""

    def __init__(self, tmp_path: Path) -> None:
        self.objects = tmp_path / "objects"
        self.objects.mkdir(parents=True, exist_ok=True)
        self.catalog = backup_catalog.Catalog(tmp_path / "catalog")

    def object(self, name: str, payload: bytes = b"payload") -> Path:
        path = self.objects / name
        path.write_bytes(payload)
        return path

    def generation(self, *, files: list[Path], days_old: float = 0) -> str:
        entries = [_entry("pg_dump", path) for path in files]
        created = datetime.now(timezone.utc) - timedelta(days=days_old)
        generation = self.catalog.create_generation(entries, now=created)
        gid = generation["generation_id"]
        assert self.catalog.verify_generation(gid, now=created).get("usable") is True
        return gid

    def released(self, *, files: list[Path], days_old: float = 40) -> str:
        gid = self.generation(files=files, days_old=days_old)
        self.catalog.release(gid, reason="单测：窗口外旧链", released_by="tester")
        return gid


@pytest.fixture()
def rig(tmp_path: Path) -> Rig:
    return Rig(tmp_path)


# --------------------------------------------------------------------------- #
# 一、计划定义（XML 字段齐全 + 时区口径）
# --------------------------------------------------------------------------- #
def test_task_xml_carries_every_required_field(repo: Path, env_file: Path, tmp_path: Path) -> None:
    spec = _spec(repo, tmp_path)
    root = ET.fromstring(spec.xml(now=MOMENT))

    assert root.tag == f"{{{backup_schedule.SCHEDULE_NS}}}Task"
    assert root.get("version") == "1.4"

    # 注册信息
    assert root.findtext("t:RegistrationInfo/t:URI", namespaces=NS) == "\\DFC\\dfc-backup-backup"
    assert root.findtext("t:RegistrationInfo/t:Author", namespaces=NS) == spec.author
    assert root.findtext("t:RegistrationInfo/t:Description", namespaces=NS)

    # 触发器：UTC 边界 + 每分钟无限重复
    trigger = root.find("t:Triggers/t:TimeTrigger", NS)
    assert trigger is not None
    boundary = trigger.findtext("t:StartBoundary", namespaces=NS)
    assert boundary.endswith("Z") and boundary.startswith("2026-12-")
    assert trigger.findtext("t:Enabled", namespaces=NS) == "true"
    assert trigger.findtext("t:Repetition/t:Interval", namespaces=NS) == "PT1M"
    assert trigger.findtext("t:Repetition/t:StopAtDurationEnd", namespaces=NS) == "false"
    assert trigger.find("t:Repetition/t:Duration", NS) is None  # 无限重复

    # 受限身份：没有 <Password>，不是 SYSTEM，LeastPrivilege
    principal = root.find("t:Principals/t:Principal", NS)
    assert principal is not None
    assert principal.findtext("t:UserId", namespaces=NS) == r"DFC\dfc-backup"
    assert principal.findtext("t:LogonType", namespaces=NS) == "Password"
    assert principal.findtext("t:RunLevel", namespaces=NS) == "LeastPrivilege"
    assert principal.find("t:Password", NS) is None

    # 设置：禁并行重入、不无限补跑、有超时
    settings = root.find("t:Settings", NS)
    assert settings is not None
    assert settings.findtext("t:MultipleInstancesPolicy", namespaces=NS) == "IgnoreNew"
    assert settings.findtext("t:StartWhenAvailable", namespaces=NS) == "false"
    assert settings.findtext("t:ExecutionTimeLimit", namespaces=NS) == "PT30M"
    for key in (
        "DisallowStartIfOnBatteries",
        "StopIfGoingOnBatteries",
        "AllowHardTerminate",
        "RunOnlyIfNetworkAvailable",
        "AllowStartOnDemand",
        "Enabled",
        "Hidden",
        "RunOnlyIfIdle",
        "WakeToRun",
        "Priority",
    ):
        assert settings.find(f"t:{key}", NS) is not None, key
    assert settings.findtext("t:IdleSettings/t:StopOnIdleEnd", namespaces=NS) == "false"

    # 动作：固定解释器、受保护 env 启动器、发行包根做工作目录
    exec_node = root.find("t:Actions/t:Exec", NS)
    assert exec_node is not None
    assert exec_node.findtext("t:Command", namespaces=NS) == str(Path(__import__("sys").executable))
    assert Path(exec_node.findtext("t:Command", namespaces=NS)).is_absolute()
    assert exec_node.findtext("t:WorkingDirectory", namespaces=NS) == str(repo)
    arguments = exec_node.findtext("t:Arguments", namespaces=NS) or ""
    assert str(env_file) in arguments
    assert "--module dfc.cli.backup" in arguments
    assert f"--task backup" in arguments
    assert str(tmp_path / "receipts") in arguments

    # 定义里不允许出现的东西
    blob = spec.xml(now=MOMENT)
    assert "schtasks" not in blob.lower()
    assert "--drill" not in blob
    assert "PGPASSWORD" not in blob and "DFC_DB_DSN=" not in blob


def test_timezone_is_stored_utc_and_triggered_locally(repo: Path, env_file: Path, tmp_path: Path) -> None:
    spec = _spec(repo, tmp_path)
    stored = spec.start_boundary(now=MOMENT)
    assert stored.endswith("Z")  # 定义里永远存 UTC

    # 本地写法 = 同一个 UTC 时刻按本机时区渲染（供部署方核对换算）
    local = datetime.fromisoformat(spec.start_boundary_local(now=MOMENT))
    assert local.utcoffset() is not None
    assert local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") == stored

    # due key 只看 UTC 时刻：本地 aware 输入与 UTC 输入落到同一个点
    local_now = MOMENT.astimezone()
    assert due_point(now=local_now, at="02:00").key == due_point(now=MOMENT, at="02:00").key
    # naive 输入按 UTC 解释（不随主机时区漂移）
    naive = MOMENT.replace(tzinfo=None)
    assert due_point(now=naive, at="02:00").key == due_point(now=MOMENT, at="02:00").key
    assert spec.summary()["timezone_policy"].startswith("UTC 存储、本地触发")


@pytest.mark.parametrize(
    ("over", "message"),
    [
        ({"extra_args": ("--drill",)}, "逐次授权"),
        ({"extra_args": ("--dsn", "postgresql://u:PGPASSWORD@h/db")}, "秘密"),
        ({"user": "SYSTEM"}, "不得用本地别名或 SYSTEM 跑备份"),
        ({"python": Path("python")}, "PATH 解析的 python"),
        ({"env_file": Path(r"C:\ProgramData\dfc\etc\dfc-monitor.env")}, "受限备份环境"),
    ],
)
def test_spec_rejects_unsafe_definitions(
    repo: Path, tmp_path: Path, over: dict[str, Any], message: str
) -> None:
    with pytest.raises(ScheduleError) as caught:
        _spec(repo, tmp_path, **over)
    assert message in str(caught.value)


def test_write_task_files_one_or_many(repo: Path, env_file: Path, tmp_path: Path) -> None:
    specs = build_schedules(
        ["backup", "retention"],
        python=Path(__import__("sys").executable),
        env_file=env_file,
        repo=repo,
        launcher=repo / "deploy" / "servicectl" / "windows" / "run_with_env.py",
        user=r"DFC\dfc-backup",
        receipt_dir=tmp_path / "receipts",
    )
    out_dir = tmp_path / "tasks"
    written = write_task_files(specs, out_dir)
    assert sorted(path.name for path in written) == [
        "dfc-backup-backup.xml",
        "dfc-backup-retention.xml",
    ]
    single = write_task_files(specs[:1], tmp_path / "one.xml")
    assert single == [tmp_path / "one.xml"]
    with pytest.raises(ScheduleError):
        write_task_files(specs, tmp_path / "collide.xml")


# --------------------------------------------------------------------------- #
# 二、幂等：同一个 due 只跑一次
# --------------------------------------------------------------------------- #
def test_claim_only_once_per_due_key(tmp_path: Path) -> None:
    directory = tmp_path / "receipts"
    due = due_point(now=MOMENT, at="02:00")

    claimed, first = claim(directory, due.key, task="backup", now=MOMENT)
    assert claimed is True
    assert first["state"] == "running" and first["due_key"] == due.key

    claimed_again, second = claim(directory, due.key, task="backup", now=MOMENT)
    assert claimed_again is False
    assert second["state"] == "running"  # 不覆盖在跑的

    finish(directory, due.key, state="succeeded", now=MOMENT, extra={"run_id": "bkp_1"})
    claimed_third, third = claim(directory, due.key, task="backup", now=MOMENT)
    assert claimed_third is False
    assert third["state"] == "succeeded" and third["run_id"] == "bkp_1"

    # 第二天是新的 due key，可以再跑
    tomorrow = due_point(now=MOMENT + timedelta(days=1), at="02:00")
    assert tomorrow.key != due.key
    assert claim(directory, tomorrow.key, task="backup", now=tomorrow.at)[0] is True


@pytest.mark.asyncio
async def test_guardian_runs_once_then_reports_duplicate(tmp_path: Path) -> None:
    calls: list[str] = []

    async def runner(due: Any) -> dict[str, Any]:
        calls.append(due.key)
        return {"state": "succeeded", "run_id": "bkp_test"}

    first = await run_backup_guardian(receipt_dir=tmp_path / "r", runner=runner, now=MOMENT)
    assert first.exit_code == EXIT_OK and first.decision == "due"
    assert calls == [first.due.key]

    second = await run_backup_guardian(receipt_dir=tmp_path / "r", runner=runner, now=MOMENT)
    assert second.decision == "duplicate_done" and second.exit_code == EXIT_OK
    assert calls == [first.due.key]  # 没有第二次执行

    receipt = read_receipt(tmp_path / "r", first.due.key)
    assert receipt is not None and receipt["state"] == "succeeded"


@pytest.mark.asyncio
async def test_guardian_rejects_failed_runner_result(tmp_path: Path) -> None:
    async def runner(due: Any) -> dict[str, Any]:
        return {"state": "failed", "error": "pg_dump_failed"}

    result = await run_backup_guardian(receipt_dir=tmp_path / "r", runner=runner, now=MOMENT)
    assert result.exit_code == backup_schedule.EXIT_FAILED
    receipt = read_receipt(tmp_path / "r", result.due.key)
    assert receipt is not None and receipt["state"] == "failed"
    assert receipt["state"] == "failed"
    assert receipt["error"] == "pg_dump_failed"


# --------------------------------------------------------------------------- #
# 三、到期筛选：迟到不补跑；窗口按 ≥30d 算
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_late_due_point_is_recorded_missed_not_replayed(tmp_path: Path) -> None:
    calls: list[str] = []

    async def runner(due: Any) -> dict[str, Any]:  # pragma: no cover - 不该被调用
        calls.append(due.key)
        return {"state": "succeeded"}

    late = MOMENT + timedelta(minutes=61)  # 相对 02:00 已迟到 60 分钟
    result = await run_backup_guardian(
        receipt_dir=tmp_path / "r", runner=runner, now=late, max_lateness_minutes=30
    )
    assert result.exit_code == EXIT_MISSED and result.decision == "missed"
    assert calls == []
    receipt = read_receipt(tmp_path / "r", result.due.key)
    assert receipt is not None and receipt["state"] == "missed"


@pytest.mark.asyncio
async def test_guardian_without_runner_refuses_to_pretend(tmp_path: Path) -> None:
    with pytest.raises(GuardianError) as caught:
        await run_backup_guardian(receipt_dir=tmp_path / "r", runner=None, now=MOMENT)
    assert "执行器" in str(caught.value)


def test_retention_window_splits_candidates_from_blockers(rig: Rig) -> None:
    shared = rig.object("shared.dump")
    old = rig.released(files=[rig.object("old.dump"), shared], days_old=40)
    young = rig.released(files=[shared], days_old=10)
    head = rig.generation(files=[rig.object("head.dump")])

    plan = backup_retention.plan(rig.catalog, now=MOMENT, window_days=30)
    candidate_ids = [item["generation_id"] for item in plan["candidates"]]
    assert old in candidate_ids
    assert young not in candidate_ids and head not in candidate_ids
    assert plan["summary"]["candidates"] == len(candidate_ids)

    reasons = " ".join(item["reason"] for item in plan["blockers"])
    assert "30 天窗口" in reasons or "窗口" in reasons

    # 共享引用不被算成可删对象
    shared_entries = [item for item in plan["objects"] if item["ref"] == str(shared)]
    assert shared_entries and all(item["deletable"] is False for item in shared_entries)


# --------------------------------------------------------------------------- #
# 四、门禁：非 SUPER 不能签发；有签发也只提醒
# --------------------------------------------------------------------------- #
def test_retention_approve_requires_superuser(rig: Rig) -> None:
    rig.released(files=[rig.object("old.dump")], days_old=40)
    rig.generation(files=[rig.object("head.dump")])
    plan = backup_retention.plan(rig.catalog, now=RET_MOMENT, window_days=30)
    assert plan["candidates"]

    with pytest.raises(ApiError) as caught:
        backup_retention.approve(
            rig.catalog, plan["plan_id"], approver="ops-a", superuser=False
        )
    assert caught.value.err == "auth.forbidden"
    assert not list((rig.catalog.root / "retention" / "approvals").glob("*.json"))

    approval = backup_retention.approve(
        rig.catalog, plan["plan_id"], approver="ops-a", superuser=True, note="单测签发"
    )
    assert approval["approval_id"].startswith("rta_")
    assert approval["superuser"] is True


@pytest.mark.asyncio
async def test_retention_guardian_only_reminds_never_deletes(rig: Rig, tmp_path: Path) -> None:
    old_file = rig.object("old.dump", b"old-payload")
    rig.released(files=[old_file], days_old=40)
    rig.generation(files=[rig.object("head.dump")])

    first = await run_retention_guardian(
        receipt_dir=tmp_path / "r", catalog=rig.catalog, now=RET_MOMENT
    )
    assert first.exit_code == EXIT_OK and first.decision == "approval_required"
    body = json.loads(Path(first.detail["reminder_path"]).read_text(encoding="utf-8"))
    assert body["executed"] is False and body["deletes"] == 0
    assert body["approvals"] == []
    assert old_file.exists()  # 没有任何删除

    # SUPER 签发之后：仍然只提醒「待人工执行」，不自动删
    plan_id = body["plan_id"]
    backup_retention.approve(rig.catalog, plan_id, approver="ops-a", superuser=True)
    second = await run_retention_guardian(
        receipt_dir=tmp_path / "r",
        catalog=rig.catalog,
        now=RET_MOMENT + timedelta(days=1),
    )
    assert second.decision in {"approved_pending_manual_execute", "approval_required"}
    latest = json.loads(Path(second.detail["reminder_path"]).read_text(encoding="utf-8"))
    assert latest["executed"] is False and latest["deletes"] == 0
    assert old_file.exists()
    if second.decision == "approved_pending_manual_execute":
        assert latest["approvals"]


# --------------------------------------------------------------------------- #
# 五、月度演练清单
# --------------------------------------------------------------------------- #
def test_drill_plan_lists_retrieval_decisions_and_cutover(rig: Rig) -> None:
    dump = rig.object("dfc.dump", b"dump-bytes")
    gid = rig.generation(files=[dump])
    rig.catalog.promote(gid)

    plan = backup_schedule.drill_plan(catalog=rig.catalog, now=RET_MOMENT, target_db="dfc_drill_x")
    steps = plan["retrieval"]["steps"]
    assert [item["id"] for item in steps] == [f"R{i}" for i in range(1, 9)]
    artifacts = plan["retrieval"]["artifacts"]
    assert artifacts and artifacts[0]["ref"].endswith("dfc.dump")

    assert [item["id"] for item in plan["decisions"]] == [f"D{i}" for i in range(1, 11)]
    assert [item["id"] for item in plan["cutover"]["before"]] == [f"B{i}" for i in range(1, 6)]
    assert [item["id"] for item in plan["cutover"]["during"]] == [f"M{i}" for i in range(1, 7)]
    assert [item["id"] for item in plan["cutover"]["after"]] == [f"A{i}" for i in range(1, 7)]

    assert plan["executed"] is False
    assert plan["requires_authorization"] is True
    assert plan["blockers"] and plan["next_actions"]
    assert plan["checklist_complete"] is True

    markdown = backup_schedule.render_drill_plan(plan)
    for heading in ("## 1. 取回产物", "## 2. 人工决策", "### 3.1", "## 4. 阻断条件"):
        assert heading in markdown
    assert "- [ ] **R1**" in markdown
    assert "checklist_complete=True" in markdown


def test_drill_plan_without_head_is_incomplete(rig: Rig) -> None:
    plan = backup_schedule.drill_plan(catalog=rig.catalog, now=RET_MOMENT)
    assert plan["retrieval"]["artifacts"] == []
    assert plan["checklist_complete"] is False
    assert any("可取回产物" in item for item in plan["blockers"])
