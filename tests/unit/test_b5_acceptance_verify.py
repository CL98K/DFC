"""§5.3-12「装好」判定的可执行核对（`deploy/scripts/verify_install_acceptance.py`）。

判据来自交接表原文：注册、启用、真实进程身份、preflight、首次被接收的报告/心跳及 ready
缺一不可，``program_present`` 不足。这里的断言只关心「能不能把 partial 与 complete 分开」，
以及「unknown 不会被当 PASS」——所以每条的否定面都必须能红。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "deploy" / "scripts" / "verify_install_acceptance.py"

import importlib.util  # noqa: E402 - 按路径加载 deploy 脚本（不在包内）

_spec = importlib.util.spec_from_file_location("b5_verify_install_acceptance", SCRIPT)
assert _spec is not None and _spec.loader is not None
verify = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(verify)


POSIX_ROOT = "/opt/dfc"
WINDOWS_ROOT = "C:\\Program Files\\DFC"


def _status(root: str, *, installed: bool = True, program: bool = True,
            lock: bool = False, pid: int | None = None,
            registered: bool = True, enabled: bool = True, intent_state: str = "enabled") -> dict:
    return {
        "tool": "dfc-servicectl",
        "version": "1.0.0",
        "os": "linux" if root.startswith("/") else "windows",
        "root": root,
        "installed": installed,
        "instance_id": "0123456789abcdef0123456789abcdef",
        "deployment": "amd64",
        "components": {
            name: {"program_present": program, "lock_held": lock, "pid": pid}
            for name in verify.COMPONENTS
        },
        "supervisor": {"held": lock, "lock": f"{root}/run/node.lock", "pid": pid},
        "data_preserved": True,
        "intents": {
            name: {
                "installed": True,
                "registered": registered,
                "enabled": enabled,
                "intent_revision": "rev/1",
                "state": intent_state,
            }
            for name in verify.COMPONENTS
        },
    }


def _control(*, preflight: bool = True, heartbeat: bool = True, ready: bool = True) -> dict:
    return {
        "node": {"preflight_ok": preflight, "heartbeat_received": heartbeat,
                 "report_received": heartbeat},
        "components": {name: {"ready": ready} for name in verify.COMPONENTS},
    }


def _run(tmp_path, status: dict, control: dict | None = None) -> tuple[int, str]:
    status_file = tmp_path / "status.json"
    status_file.write_text(json.dumps(status, ensure_ascii=False), encoding="utf-8")
    argv = ["--status", str(status_file)]
    if control is not None:
        control_file = tmp_path / "control.json"
        control_file.write_text(json.dumps(control, ensure_ascii=False), encoding="utf-8")
        argv += ["--control-plane", str(control_file)]
    import contextlib
    import io

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = verify.main(argv)
    return code, out.getvalue()


def test_all_six_facts_true_is_the_only_complete_verdict(tmp_path):
    code, out = _run(tmp_path, _status(POSIX_ROOT, lock=True, pid=4242), _control())
    assert code == 0, out
    assert out.startswith("装好判定：complete missing=- unknown=-")


def test_program_present_alone_is_not_installed_enough(tmp_path):
    """只有程序在位（注册/启用/运行/首报/ready 都缺）必须判 partial，且退出码非 0。"""
    code, out = _run(tmp_path, _status(POSIX_ROOT, registered=False, enabled=False, intent_state="unregistered"))
    assert code == 2, out
    assert "装好判定：partial" in out
    assert "missing=enabled,first_report,preflight,ready,registered,running" in out


def test_unknown_control_plane_facts_never_pass(tmp_path):
    """没有控制面证据时 preflight/首报/ready 是 unknown：不得当 True，也不得退出 0。"""
    code, out = _run(tmp_path, _status(POSIX_ROOT, lock=True, pid=4242))
    assert code == 2, out
    assert "unknown=first_report,preflight,ready" in out
    assert "ready=unknown" in out


def test_missing_ready_on_one_component_breaks_the_whole_verdict(tmp_path):
    """逐组件判定：只要有一个组件的 ready 不是真，整体就不能判装好。"""
    control = _control()
    control["components"]["report"]["ready"] = False
    code, out = _run(tmp_path, _status(POSIX_ROOT, lock=True, pid=4242), control)
    assert code == 2, out
    assert "missing=ready" in out


def test_self_reported_string_is_not_evidence(tmp_path):
    """"true" 这类自报字符串是 unknown，不是证据。"""
    status = _status(POSIX_ROOT, lock=True, pid=4242)
    status["components"]["worker"]["program_present"] = "true"
    code, out = _run(tmp_path, status, _control())
    assert code == 2, out
    assert "worker：缺 installed" in out


def test_windows_payload_is_judged_the_same_way(tmp_path):
    """Windows 的 status（盘符根、可执行名不同）走同一套判据，不因平台分叉。"""
    code, out = _run(tmp_path, _status(WINDOWS_ROOT, lock=True, pid=31337), _control())
    assert code == 0, out

    code, out = _run(tmp_path, _status(WINDOWS_ROOT), _control())
    assert code == 2
    assert "running=unknown" not in out  # running 是已知的 false，不是 unknown
    assert "missing=running" in out


def test_uninstalled_target_is_reported_separately(tmp_path):
    """未安装时不是 partial 而是「无从核」，退出码 3，避免把未装当部分成功。"""
    code, out = _run(tmp_path, _status(POSIX_ROOT, installed=False))
    assert code == 3, out


def test_broken_status_evidence_is_not_a_verdict(tmp_path):
    bad = tmp_path / "status.json"
    bad.write_text("{ not json", encoding="utf-8")
    assert verify.main(["--status", str(bad)]) == 2


def test_intent_unknown_blocks_registered_and_enabled(tmp_path):
    """意图视图 unmanaged（旧包没有 py/dfc_budget.py）时注册/启用只能说 unknown。"""
    status = _status(POSIX_ROOT, lock=True, pid=4242, intent_state="unmanaged")
    status["intents"] = {name: {"installed": None, "registered": None, "enabled": None,
                                "intent_revision": None, "state": "unmanaged"}
                         for name in verify.COMPONENTS}
    code, out = _run(tmp_path, status, _control())
    assert code == 2, out
    assert "unknown=enabled,registered" in out


@pytest.mark.parametrize("step", verify.STEPS)
def test_every_step_can_fail_the_verdict(tmp_path, step):
    """七项判据逐项做否定探针：任何一项为假都必须离开 complete。"""
    status = _status(POSIX_ROOT, lock=True, pid=4242)
    control = _control()
    if step == "installed":
        status["installed"] = False
    elif step == "registered":
        status["intents"]["nats"]["registered"] = False
    elif step == "enabled":
        status["intents"]["worker"]["enabled"] = False
    elif step == "running":
        status["components"]["report"]["lock_held"] = False
        status["components"]["report"]["pid"] = None
    elif step == "preflight":
        control["node"]["preflight_ok"] = False
    elif step == "first_report":
        control["node"]["heartbeat_received"] = False
        control["node"]["report_received"] = False
    else:
        control["components"]["nats"]["ready"] = False

    code, out = _run(tmp_path, status, control)
    if step == "installed":
        assert code == 3, out
        return
    assert code == 2, out
    assert f"missing={step}" in out or step in out.split("missing=")[1].split(" ")[0].split(",")
