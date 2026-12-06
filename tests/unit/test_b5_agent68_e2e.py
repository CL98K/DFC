"""B5 审计 D11：`deploy/scripts/agent68-enospc-e2e.py` 跑完就返回 0，summary 没有判据。

审计原文（§15 D11）：`:70-105,193-198` fake ACK 已明示，但 summary return0 无判据；
该脚本存在不等同当前 ENOSPC 实机修复验证。

修好后：每个 phase 有一组可判定判据，逐条打印 `[CRITERION] PASS/FAIL` 并写进 JSON，
任一不过 => 退出码 1（未知 phase 仍 2）；fake ACK 也不再把空批次 ack 成 0（单调、自洽）。
"""

from __future__ import annotations

import base64
import importlib.util
import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "scripts" / "agent68-enospc-e2e.py"

os.environ.setdefault("DFC_ENV", "test")
os.environ.setdefault("DFC_SECRET_KEY", base64.b64encode(secrets.token_bytes(32)).decode())


def _load_module():
    name = "dfc_b5_agent68_enospc_e2e"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


module = None


def _module():
    global module
    if module is None:
        module = _load_module()
    return module


def _run(tmp_path: Path, phase: str, *, seed_logs: bool):
    state = tmp_path / "state"
    logs = tmp_path / "logs"
    state.mkdir()
    logs.mkdir()
    if seed_logs:
        for source in _module().LOG_SOURCES:
            (logs / f"{source}.log").write_bytes(b"")
    out = tmp_path / "out"
    out.mkdir()
    env = dict(os.environ)
    env.update(
        {
            "A68_PHASE": phase,
            "A68_STATE": state.as_posix(),
            "A68_LOGS": logs.as_posix(),
            "A68_OUT": out.as_posix(),
            "DFC_ENV": "test",
            "DFC_SECRET_KEY": os.environ["DFC_SECRET_KEY"],
            "PYTHONIOENCODING": "utf-8",
        }
    )
    proc = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
    )
    return proc, out, state


def test_phase_without_evidence_cannot_return_zero(tmp_path):
    """RED 点：没有发出任何批次、没有状态推进，summary 仍 return 0。"""
    proc, out, _state = _run(tmp_path, "recover", seed_logs=True)
    combined = proc.stdout + proc.stderr

    assert "[CRITERION]" in combined, combined[-2000:]
    assert proc.returncode != 0, f"没有证据仍然返回 0：{combined[-2000:]}"
    assert "[CRITERION] FAIL" in combined
    assert "Traceback" not in combined, combined[-2000:]
    dumped = json.loads((out / "a68-recover.json").read_text(encoding="utf-8"))
    assert dumped["result"] == "FAIL"
    assert dumped["criteria"], "判据没有落到证据文件里"


def test_baseline_real_round_passes_all_criteria(tmp_path):
    """判据不是「永远失败」：真实 baseline 轮次（真上传器 + 桩传输）应全 PASS 且退出 0。"""
    proc, out, _state = _run(tmp_path, "baseline", seed_logs=True)
    combined = proc.stdout + proc.stderr

    assert proc.returncode == 0, combined[-2000:]
    assert "Traceback" not in combined, combined[-2000:]
    assert "[CRITERION] FAIL" not in combined, combined[-2000:]
    dumped = json.loads((out / "a68-baseline.json").read_text(encoding="utf-8"))
    assert dumped["result"] == "PASS"
    assert dumped["criteria"] and all(item["ok"] for item in dumped["criteria"])
    assert dumped["sends"], "baseline 应该有真实发出的批次"


def test_unknown_phase_still_returns_two(tmp_path):
    proc, _out, _state = _run(tmp_path, "no-such-phase", seed_logs=True)
    assert proc.returncode == 2
    assert "unknown phase" in (proc.stdout + proc.stderr)


def test_criteria_helpers_flag_empty_recover_round():
    verdicts = _module().phase_criteria("recover", [{"tag": "R5", "exit": 0, "before": {}, "after": {}}], [])
    by_name = {verdict["name"]: verdict for verdict in verdicts}
    assert by_name["recover-r5-sent"]["ok"] is False
    assert by_name["recover-progress-resumed"]["ok"] is False
    assert by_name["recover-r5-exit-0"]["ok"] is True
    assert all(set(verdict) == {"name", "ok", "detail"} for verdict in verdicts)


def test_criteria_helpers_pass_when_state_advanced():
    snapshot_before = {"dfc-worker": {"state_missing": True}, "dfc-report": {"state_missing": True}}
    snapshot_after = {"dfc-worker": {"acked_offset": 7}, "dfc-report": {"acked_offset": 3}}
    rounds = [{"tag": "R5", "exit": 0, "before": snapshot_before, "after": snapshot_after}]
    sends = [{"round": "R5-after-space-freed"}]

    verdicts = _module().phase_criteria("recover", rounds, sends)

    assert [verdict["ok"] for verdict in verdicts] == [True, True, True], verdicts


def test_fake_ack_does_not_rewind_on_empty_batch():
    mod = _module()
    mod.SENDS.clear()
    mod.LAST_ACK.clear()
    transport = mod.make_transport("R-test")
    body = json.dumps(
        {"source_id": "dfc-worker", "source_generation": "g1",
         "entries": [{"sequence": 5, "payload": "x"}], "gaps": []}
    ).encode("utf-8")
    first = transport("https://example.invalid", "t", body, 1.0)
    empty = json.dumps({"source_id": "dfc-worker", "source_generation": "g1", "entries": [], "gaps": []}).encode("utf-8")
    second = transport("https://example.invalid", "t", empty, 1.0)

    assert first[1]["data"]["accepted_through"] == 5
    assert second[1]["data"]["accepted_through"] == 5, "空批次把 accepted_through 倒退成 0"
    assert [item["acked_through"] for item in mod.SENDS] == [5, 5]
