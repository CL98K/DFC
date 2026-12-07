"""月度演练脚本（`dfc.services.system.drill`）与 `dfc-backup drill` 的参数门单测。

这些用例**不碰数据库**：演练编排层用 `FunctionRunner` 注入假步骤，CLI 只走
`--dry-run` / 未授权两条不连库的路径。真库上的六步恢复（建库→还原→迁移→冒烟→
埋点→清理）在 `tests/integration/test_backup.py::test_real_pg_dump_and_restore_drill`。

覆盖：
1. `build_plan`：默认六步、隔离库名带时间戳、缺 `cleanup` 拒绝；
2. `authorized_from_env`：只有 `1/true/yes/on` 算授权，其余一律不算；
3. `execute` 未授权：一步都不跑、不建库、**不写证据文件**；
4. `execute` 已授权：全部通过时 `ok=True` 并落证据 JSON（文件里自带 `evidence_path`）；
5. 失败即中止：失败步骤之后的步骤不再执行，但 `cleanup` 仍要跑（不能留残留库）；
6. `describe_failure` / `render_report_markdown`：失败原因取第一个失败步骤，不编造；
7. CLI：`--dry-run` 只打印计划（不连库、退出码 0），不加 `--authorized` 一律退出码 2。
"""

from __future__ import annotations

from rt_ports import PORTS

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dfc.cli import backup as cli
from dfc.cli import common
from dfc.services.system import drill as drill_service


def _plan(**kwargs):
    base = {
        "source_db": "dfc",
        "artifact": "/tmp/dfc.dump",
        "drill_db": "dfc_drill_20260101000000",
        "staging": "/tmp/staging",
        "operator": "tester",
        "endpoint": "127.0.0.1:5432",
    }
    base.update(kwargs)
    return drill_service.build_plan(**base)


def _ok_handlers(calls: list[str] | None = None):
    def make(name: str):
        def handler(step, plan):  # noqa: ANN001 - 假步骤
            if calls is not None:
                calls.append(name)
            return {"step": name}

        return handler

    return {name: make(name) for name in drill_service.STEP_ORDER}


# --------------------------------------------------------------------------- #
# 计划本身
# --------------------------------------------------------------------------- #


def test_build_plan_has_six_ordered_steps() -> None:
    plan = _plan()
    assert [item.name for item in plan.steps] == list(drill_service.STEP_ORDER)
    assert plan.drill_db == "dfc_drill_20260101000000"
    assert plan.to_dict()["protects"].startswith("postgresql-only")


def test_default_drill_db_carries_utc_timestamp() -> None:
    name = drill_service.default_drill_db(
        "dfc", now=datetime(2026, 3, 4, 5, 6, 7, tzinfo=timezone.utc)
    )
    assert name.startswith("dfc_drill_")
    assert len(name.split("_drill_")[1]) == 14
    assert name.split("_drill_")[1].isdigit()


def test_build_plan_rejects_missing_cleanup() -> None:
    steps = [name for name in drill_service.STEP_ORDER if name != "cleanup"]
    with pytest.raises(ValueError, match="cleanup"):
        drill_service.build_plan(source_db="dfc", steps=steps)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("1", True), ("true", True), ("YES", True), (" on ", True), ("0", False), ("", False), ("no", False)],
)
def test_authorized_from_env(raw: str, expected: bool) -> None:
    assert drill_service.authorized_from_env({drill_service.AUTHORIZED_ENV: raw}) is expected


def test_authorized_from_env_absent_is_false() -> None:
    assert drill_service.authorized_from_env({}) is False


# --------------------------------------------------------------------------- #
# 未授权 / 已授权
# --------------------------------------------------------------------------- #


def test_execute_without_authorization_runs_nothing(tmp_path: Path) -> None:
    calls: list[str] = []
    report = asyncio.run(
        drill_service.execute(
            _plan(),
            drill_service.FunctionRunner(_ok_handlers(calls)),
            authorized=False,
            evidence_dir=tmp_path,
        )
    )
    assert report["ok"] is None
    assert report["executed"] is False
    assert report["dry_run"] is True
    assert calls == []
    assert [row["status"] for row in report["steps"]] == ["planned"] * 6
    assert not list(tmp_path.glob("drill-*.json")), "未授权不该写证据"


def test_execute_authorized_happy_path_writes_evidence(tmp_path: Path) -> None:
    calls: list[str] = []
    report = asyncio.run(
        drill_service.execute(
            _plan(),
            drill_service.FunctionRunner(_ok_handlers(calls)),
            authorized=True,
            evidence_dir=tmp_path,
        )
    )
    assert report["ok"] is True
    assert report["executed"] is True
    assert calls == list(drill_service.STEP_ORDER)
    assert [row["status"] for row in report["steps"]] == ["ok"] * 6

    files = list(tmp_path.glob("drill-*.json"))
    assert len(files) == 1
    written = json.loads(files[0].read_text(encoding="utf-8"))
    assert written["ok"] is True
    assert written["evidence_path"] == str(files[0])
    assert written["protects"].startswith("postgresql-only")


def test_failed_step_stops_following_steps_but_still_cleans_up(tmp_path: Path) -> None:
    calls: list[str] = []

    def boom(step, plan):  # noqa: ANN001 - 假步骤
        calls.append(step.name)
        raise RuntimeError("pg_restore 挂了")

    handlers = _ok_handlers(calls)
    handlers["restore"] = boom
    report = asyncio.run(
        drill_service.execute(
            _plan(),
            drill_service.FunctionRunner(handlers),
            authorized=True,
            evidence_dir=tmp_path,
        )
    )
    assert report["ok"] is False
    assert report["aborted_at"] == "restore"
    # 冒烟/埋点在失败步骤之后，不再执行；cleanup 必须执行
    assert calls == ["create_db", "restore", "cleanup"]
    status = {row["step"]: row["status"] for row in report["steps"]}
    assert status["restore"] == "failed"
    assert status["smoke"] == "skipped" or status["smoke"] == "planned"
    assert status["cleanup"] == "ok"
    assert "pg_restore 挂了" in report["conclusion"]

    # 失败步骤的证据里必须带上错误原文，被跳过的步骤写明在哪儿中止
    rows = {row["step"]: row for row in report["steps"]}
    assert rows["restore"]["error"] == "RuntimeError: pg_restore 挂了"
    assert rows["smoke"]["error"] == "已在 restore 中止"
    written = json.loads(next(tmp_path.glob("drill-*.json")).read_text(encoding="utf-8"))
    assert written["ok"] is False
    assert {row["step"]: row["error"] for row in written["steps"]}["restore"] == (
        "RuntimeError: pg_restore 挂了"
    )


def test_execute_without_write_evidence_leaves_no_file(tmp_path: Path) -> None:
    report = asyncio.run(
        drill_service.execute(
            _plan(),
            drill_service.FunctionRunner(_ok_handlers()),
            authorized=True,
            evidence_dir=tmp_path,
            write_evidence=False,
        )
    )
    assert report["ok"] is True
    assert report["evidence_path"] is None
    assert not list(tmp_path.glob("drill-*.json"))


# --------------------------------------------------------------------------- #
# 报告渲染
# --------------------------------------------------------------------------- #


def test_describe_failure_prefers_first_failed_step() -> None:
    report = {
        "steps": [
            {"step": "create_db", "status": "ok", "error": None},
            {"step": "restore", "status": "failed", "error": "drill_restore_failed: rc=1"},
        ],
        "aborted_at": "restore",
    }
    assert drill_service.describe_failure(report) == "drill_restore_failed: rc=1"
    assert drill_service.describe_failure({"steps": [], "aborted_at": "restore"}).startswith("演练在 restore")
    assert drill_service.describe_failure({"steps": []}) == ""


def test_render_report_markdown_lists_every_step() -> None:
    report = asyncio.run(
        drill_service.execute(
            _plan(),
            drill_service.FunctionRunner({}),
            authorized=False,
        )
    )
    text = drill_service.render_report_markdown(report)
    assert "dry-run" in text
    for name in drill_service.STEP_ORDER:
        assert name in text
    assert "postgresql-only" in text


# --------------------------------------------------------------------------- #
# CLI 门：不连库的两条路径
# --------------------------------------------------------------------------- #


def test_drill_parser_accepts_gated_flags() -> None:
    ns = cli._drill_parser().parse_args(["--dry-run", "--source-db", "dfc", "--json"])
    assert ns.dry_run is True
    assert ns.authorized is False
    ns2 = cli._drill_parser().parse_args(["--authorized", "--staging-dir", "data/backup"])
    assert ns2.authorized is True
    assert ns2.dry_run is False


def test_drill_main_refuses_without_authorization(capsys: pytest.CaptureFixture[str]) -> None:
    code = cli.drill_main([])
    captured = capsys.readouterr()
    assert code == common.EXIT_CONFIG
    payload = json.loads(captured.err.strip().splitlines()[-1])
    assert payload["ok"] is False
    assert "--authorized" in payload["error"]


def test_drill_main_dry_run_prints_plan_without_db(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def _no_db(*args, **kwargs):  # noqa: ANN002, ANN003 - 任何连接尝试都算失败
        raise AssertionError("--dry-run 不该连库")

    monkeypatch.setattr(common, "open_database", _no_db)
    code = cli.drill_main(["--dry-run", "--source-db", "dfc_demo", "--json"])
    captured = capsys.readouterr()
    assert code == common.EXIT_OK
    report = json.loads(captured.out)
    assert report["dry_run"] is True
    assert report["source_db"] == "dfc_demo"
    assert len(report["steps"]) == 6


def test_drill_main_dry_run_needs_source_db(capsys: pytest.CaptureFixture[str]) -> None:
    code = cli.drill_main(["--dry-run"])
    captured = capsys.readouterr()
    assert code == common.EXIT_CONFIG
    assert "source-db" in captured.err
