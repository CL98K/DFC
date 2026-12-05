"""跨主机清单目录：计划携带父进程目录 + 子进程路径映射（L4 2026-12-05）。

背景：清单由父进程（Windows 调度器）写、子进程（WSL 执行机）读；两侧默认目录各是各的
temp（`docs/design/部署与运维.md:231` 约定默认系统 temp），于是「计划盖章 expect_inputs
为真、子进程却找不到清单」→ fail-closed。修法：父进程把实际用过的目录写进计划，子进程
优先用它，并把 Windows 盘符路径映射成 WSL `/mnt/<drv>`（仅当映射后确实存在才采用）。
"""

from __future__ import annotations

import pytest

from dfc.runtime.resources import execution_inputs
from dfc.runtime.step import plan as plan_mod
from dfc.runtime.step import resource_input
from dfc.runtime.worker import dispatch


def _transform_plan(**extra):
    return plan_mod.StepPlan(
        execution_id="exe_1",
        step_id="s_mdl",
        transform=plan_mod.TransformPlan(
            execution_id="exe_1", step_id="s_mdl",
            operators=[{"op": "select", "fields": ["id"]}],
        ),
        **extra,
    )


def test_plan_carries_input_manifest_dir_field():
    assert plan_mod.StepPlan(execution_id="exe_1", step_id="s_mdl").input_manifest_dir == ""


def test_roundtrip_keeps_input_manifest_dir():
    """父进程写进计划的清单目录要能被子进程读回来（跨主机部署的唯一定位线索）。"""
    raw = r"C:\Users\x\AppData\Local\Temp\dfc-resource-mmap"
    plan = _transform_plan(input_manifest_dir=raw)
    data = dispatch.plan_to_json(plan)
    assert data["input_manifest_dir"] == raw
    assert dispatch.plan_from_dict(data).input_manifest_dir == raw


def test_roundtrip_default_empty_is_backward_compatible():
    data = dispatch.plan_to_json(_transform_plan())
    assert data["input_manifest_dir"] == ""
    assert dispatch.plan_from_dict(data).input_manifest_dir == ""


@pytest.mark.parametrize(
    "source,expected",
    [
        (r"C:\Users\x\Temp\a.json", "/mnt/c/Users/x/Temp/a.json"),
        ("C:/Users/x/Temp/a.json", "/mnt/c/Users/x/Temp/a.json"),
        ("/var/tmp/a.json", "/var/tmp/a.json"),
        ("", ""),
        (None, ""),
    ],
)
def test_drive_to_wsl_mapping(source, expected):
    assert resource_input._drive_to_wsl(source) == expected


def test_host_path_keeps_drive_path_off_posix(monkeypatch):
    monkeypatch.setattr(resource_input.os, "name", "nt")
    raw = r"C:\Users\x\Temp\a.json"
    assert resource_input._host_path(raw) == raw


def test_host_path_maps_when_wsl_target_exists(monkeypatch):
    monkeypatch.setattr(resource_input.os, "name", "posix")
    seen = {}

    def fake_exists(path):
        seen["path"] = path
        return True

    monkeypatch.setattr(resource_input.os.path, "exists", fake_exists)
    raw = r"C:\Users\x\Temp\dfc-resource-mmap\m.json"
    assert resource_input._host_path(raw) == "/mnt/c/Users/x/Temp/dfc-resource-mmap/m.json"
    assert seen["path"] == "/mnt/c/Users/x/Temp/dfc-resource-mmap/m.json"


def test_host_path_keeps_original_when_wsl_target_missing(monkeypatch):
    monkeypatch.setattr(resource_input.os, "name", "posix")
    monkeypatch.setattr(resource_input.os.path, "exists", lambda path: False)
    raw = r"C:\Users\x\Temp\a.json"
    assert resource_input._host_path(raw) == raw


def test_open_step_inputs_finds_manifest_in_plan_directory(tmp_path, monkeypatch):
    """expect_inputs=True 时清单必须能从「计划里的目录」找到（找不到就 fail-closed）。"""
    plan = _transform_plan(attempt=1, epoch=1, expect_inputs=True,
                           input_manifest_dir=str(tmp_path))
    # 本机默认目录指向一个空目录：若实现没读计划里的目录，这里就会报「清单缺失」。
    monkeypatch.setattr(
        execution_inputs, "manifest_directory", lambda directory=None: str(tmp_path / "empty")
    )
    manifest = execution_inputs.StepInputManifest(
        execution_id="exe_1", step_id="s_mdl", attempt=1, epoch=1,
        resource_set_id="", manifest_sha256="", entries=(), ok=True, reason="",
    )
    path = execution_inputs.manifest_path(
        execution_id="exe_1", step_id="s_mdl", attempt=1, epoch=1, directory=str(tmp_path)
    )
    manifest.write(path, overwrite=True)
    opened = resource_input.open_step_inputs(plan, directory=None, keep=False)
    assert opened.found is True
    assert opened.entries == ()


def test_open_step_inputs_fails_closed_without_any_manifest(tmp_path):
    plan = _transform_plan(attempt=1, epoch=1, expect_inputs=True,
                           input_manifest_dir=str(tmp_path))
    with pytest.raises(Exception):
        resource_input.open_step_inputs(plan, directory=None, keep=False)
