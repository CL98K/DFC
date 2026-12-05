"""计划文件权限检查：判据是**文件系统能力**，不是进程平台（L4 E2E 阻断缺陷回归）。

现场：Windows 侧 `dfc-sched` 把 step 计划写到 `C:\\...\\DFC\\data\\plans\\<node>`，WSL 侧
执行机通过 `/mnt/c`（drvfs）读同一份文件。drvfs 恒报 `0o777` 且 `chmod` 无效，旧实现只判
`os.name == "posix"` 就把每个计划判成 `insecure` 并归档，step 永不 ack，执行在心跳超时后
收尾成 `lost`（本仓库 `tmp-e2e/l4-evidence.jsonl` 与 worker 日志里有完整证据）。

修法：宽权限分支先用同目录探针确认「这个文件系统认不认 POSIX 权限位」——
认，就保持 fail-closed 抛 `insecure`；不认（drvfs/CIFS/vboxsf），记一条 info 后继续读。
"""

from __future__ import annotations

import os
import stat
from types import SimpleNamespace

import pytest

from dfc.runtime.step.plan import StepPlan, TransformPlan
from dfc.runtime.worker import dispatch


def _plan() -> StepPlan:
    return StepPlan(
        execution_id="exec-mode",
        step_id="step-mode",
        attempt=1,
        epoch=1,
        transform=TransformPlan(
            execution_id="exec-mode", step_id="step-mode", attempt=1, epoch=1
        ),
    )


def _force_posix(monkeypatch) -> None:
    """在非 POSIX 机器（本仓库的 CI 就是 Windows）上也能走权限分支。"""
    monkeypatch.setattr(dispatch, "_plan_mode_check_applies", lambda: True)


def _report_mode(monkeypatch, mode: int) -> None:
    """把计划文件的 stat 结果钉成指定 mode（只影响 `st_mode & 0o777`，仍是普通文件）。"""
    original = type(dispatch.Path(".")).stat
    reported = stat.S_IFREG | mode

    def fake_stat(self, *args, **kwargs):
        if str(self).endswith(".json"):
            return SimpleNamespace(st_mode=reported)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(type(dispatch.Path(".")), "stat", fake_stat)


def test_mode_check_skipped_when_filesystem_ignores_chmod(tmp_path, monkeypatch):
    """drvfs 这类文件系统：宽权限文件仍然能读（否则跨系统部署整体不可用）。"""
    path = tmp_path / "plan.json"
    dispatch.write_plan(path, _plan())
    _force_posix(monkeypatch)
    _report_mode(monkeypatch, 0o777)
    monkeypatch.setattr(dispatch, "_posix_mode_bits_enforced", lambda _dir: False)

    loaded = dispatch.load_plan(path)

    assert loaded.execution_id == "exec-mode"
    assert loaded.step_id == "step-mode"


def test_mode_check_rejects_wide_file_on_real_posix(tmp_path, monkeypatch):
    """真 POSIX 文件系统上，宽权限计划依旧 fail-closed（不放宽安全判据）。"""
    path = tmp_path / "plan.json"
    dispatch.write_plan(path, _plan())
    _force_posix(monkeypatch)
    _report_mode(monkeypatch, 0o644)
    monkeypatch.setattr(dispatch, "_posix_mode_bits_enforced", lambda _dir: True)

    with pytest.raises(dispatch.PlanError) as excinfo:
        dispatch.load_plan(path)
    assert excinfo.value.kind == "insecure"
    assert "0600" in str(excinfo.value)


def test_owner_only_mode_loads_without_touching_probe(tmp_path, monkeypatch):
    """0600 文件不进宽权限分支，探针都不该被调用。"""
    path = tmp_path / "plan.json"
    dispatch.write_plan(path, _plan())
    _force_posix(monkeypatch)
    _report_mode(monkeypatch, 0o600)
    monkeypatch.setattr(
        dispatch,
        "_posix_mode_bits_enforced",
        lambda _dir: pytest.fail("0600 文件不应触发文件系统探针"),
    )

    assert dispatch.load_plan(path).execution_id == "exec-mode"


def test_probe_reports_false_when_chmod_is_noop(tmp_path, monkeypatch):
    """chmod 不生效的挂载（drvfs）：探针必须报 False。"""
    monkeypatch.setattr(os, "chmod", lambda *_a, **_k: None)

    assert dispatch._posix_mode_bits_enforced(tmp_path) is False


def test_probe_reports_true_on_real_posix(tmp_path):
    """真 POSIX 目录上探针必须报 True。"""
    if os.name != "posix":
        pytest.skip("仅 POSIX 上验证探针语义")

    assert dispatch._posix_mode_bits_enforced(tmp_path) is True
