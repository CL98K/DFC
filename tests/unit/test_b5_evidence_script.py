"""B5 审计 D06：`collect-restart-evidence.ps1` 自称只读、FAIL 仍 exit 0。

审计原文（§15 D06）：`deploy/servicectl/windows/collect-restart-evidence.ps1:2,76-94,114,143,162,171,212-213`
称只读但有杀进程、写盘、删除；FAIL 默认不返回非零。

验收口径：
- 头部合同如实声明副作用（杀 api 子进程 / 建删临时 workspace / 写 evidence 文件）与退出码；
- 判定表落账，末尾 `RESULT` + 有 FAIL 时 `exit 1`（调用方能够感知失败）；
- 不再有只写文本不参与判定的 `ASSERT ...` 行。

不实跑整支脚本（会停服务、删数据）；执行判定函数本身与静态合同检查。
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.name != "nt", reason="PowerShell 脚本只在 Windows 上可解析/可执行")

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "deploy" / "servicectl" / "windows" / "collect-restart-evidence.ps1"
OPEN = "# >>> b5-d06-verdict"
CLOSE = "# <<< b5-d06-verdict"
POWERSHELL = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"

PROBE_HEAD = 'function W([string]$s) { Write-Output $s }\n'


def _text() -> str:
    return SCRIPT.read_text(encoding="utf-8-sig")


def _verdict_region() -> str:
    text = _text()
    start = text.index(OPEN)
    end = text.index(CLOSE, start) + len(CLOSE)
    return text[start:end]


def _probe(tmp_path: Path, tail: str) -> subprocess.CompletedProcess:
    probe = tmp_path / "probe.ps1"
    probe.write_text(PROBE_HEAD + _verdict_region() + "\n" + tail, encoding="utf-8-sig")
    return subprocess.run(
        [str(POWERSHELL), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(probe)],
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_header_states_real_side_effects_and_exit_codes():
    head = "\n".join(_text().splitlines()[:14])

    assert "# Read-only" not in head, "头部仍用旧的「# Read-only」自称"
    for line in head.splitlines():
        if "只读" in line:
            assert "非只读" in line or "旧版" in line, f"头部仍自称只读：{line.strip()}"
    assert "-NoKill" in head, "头部的杀进程副作用必须给出 -NoKill 逃生口"
    assert "Stop-Process" in head and "删除" in head and "OutDir" in head, "三处非只读动作没写进合同"
    assert "退出码" in head and "1 =" in head, "头部要写明退出码含义"


def test_checks_are_accounted_not_free_text():
    text = _text()

    assert "ASSERT monitor-is-parent-of-4-controls" not in text, "仍在只写文本、不参与退出码的 ASSERT"
    assert "ASSERT no-worker-report-processes" not in text
    assert text.count('Check "') >= 6, "判定项没有落进判定表"


def test_failure_yields_nonzero_exit(tmp_path):
    done = _probe(
        tmp_path,
        'Check "a-ok" "PASS" "x"\n'
        'Check "b-bad" "FAIL" "boom"\n'
        'Check "c-skip" "SKIP" "n/a"\n'
        "Write-Summary\n"
        "if (-not (Test-AllChecksPass)) { exit 1 }\n"
        'Write-Output "RESULT: PASS"\n',
    )

    out = done.stdout + done.stderr
    assert "SUMMARY checks=3 pass=1 fail=1 skip=1" in out, out
    assert "RESULT: FAIL" in out
    assert "fail: b-bad (boom)" in out
    assert done.returncode == 1, f"有 FAIL 却返回 {done.returncode}"


def test_all_pass_yields_zero_exit(tmp_path):
    done = _probe(
        tmp_path,
        'Check "a-ok" "PASS" "x"\n'
        'Check "c-skip" "SKIP" "n/a"\n'
        'Check "w-warn" "WARN" "soft"\n'
        "Write-Summary\n"
        "if (-not (Test-AllChecksPass)) { exit 1 }\n"
        'Write-Output "RESULT: PASS"\n',
    )

    out = done.stdout + done.stderr
    assert "RESULT: PASS" in out, out
    assert "fail=0 skip=1 warn=1" in out
    assert done.returncode == 0


def test_script_exits_nonzero_on_failed_check():
    text = _text()

    assert "Write-Summary" in text
    tail = text[text.index("Write-Output \"WROTE $out\"") :]
    assert "exit 1" in tail, "evidence 写完后必须按 FAIL 返回非零"
    assert "Test-AllChecksPass" in tail
