r"""B5 审计 D05：`stop-stack.ps1` / `restart-stack.ps1` 曾按进程名全局匹配杀进程。

审计原文（docs/impl/full-repository-audit-2026-12-06.md §15 D05）：
`deploy/servicectl/windows/stop-stack.ps1:19-21`、`restart-stack.ps1:84-90` 用
`CommandLine -match "run_with_env\.py"` / `-match "-m dfc\.(app|cli\.)"` 直接
`Stop-Process -Force`，同机另一个 checkout、另一份安装或人工启动的 dfc 进程会被一起杀掉。

这里不执行真正的杀进程：从两个脚本里**提取同一份**作用域函数（`# >>> b5-d05-scope-helpers`
到 `# <<< b5-d05-scope-helpers` 之间的文本），用假的进程表验证「只认本安装标记 + 其子进程树」，
以及「先杀启动器」的次序。需要 Windows PowerShell；在其它平台跳过。
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.name != "nt", reason="PowerShell 脚本只在 Windows 上可解析/可执行")

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = [
    REPO_ROOT / "deploy" / "servicectl" / "windows" / "stop-stack.ps1",
    REPO_ROOT / "deploy" / "servicectl" / "windows" / "restart-stack.ps1",
]
OPEN = "# >>> b5-d05-scope-helpers"
CLOSE = "# <<< b5-d05-scope-helpers"
POWERSHELL = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"

FAKE_TABLE = r"""
$table = @(
    # 另一个 checkout 的整栈：命令行带 run_with_env.py，但不是我们的安装
    [pscustomobject]@{ ProcessId = 100; ParentProcessId = 1; CommandLine = 'C:\Program Files\Python\python.exe C:\other\deploy\servicectl\windows\run_with_env.py C:\other\etc\dfc-monitor.env --module dfc.cli.monitor' },
    [pscustomobject]@{ ProcessId = 101; ParentProcessId = 100; CommandLine = 'C:\Program Files\Python\python.exe -m dfc.cli.api' },
    # 我们的栈：启动器 + 两级子进程
    [pscustomobject]@{ ProcessId = 200; ParentProcessId = 0; CommandLine = 'C:\Program Files\Python\python.exe C:\repo\deploy\servicectl\windows\run_with_env.py C:\ProgramData\dfc\etc\dfc-monitor.env --module dfc.cli.monitor' },
    [pscustomobject]@{ ProcessId = 201; ParentProcessId = 200; CommandLine = 'C:\Program Files\Python\python.exe -m dfc.cli.resource --interval 60' },
    [pscustomobject]@{ ProcessId = 202; ParentProcessId = 201; CommandLine = 'C:\Program Files\Python\python.exe -m dfc.cli.api' },
    # 无法归因的孤儿（父进程已不在）：不杀，只报告
    [pscustomobject]@{ ProcessId = 300; ParentProcessId = 1; CommandLine = 'C:\Program Files\Python\python.exe -m dfc.cli.scheduler' },
    # 完全无关的进程
    [pscustomobject]@{ ProcessId = 400; ParentProcessId = 0; CommandLine = 'C:\Windows\System32\notepad.exe' }
)
$marker = 'C:\repo\deploy\servicectl\windows\run_with_env.py'
$owned = @(Get-ScopedStackPids -Marker $marker -Table $table)
$foreign = @(Get-ForeignStackPids -Table $table -Owned $owned)
$order = @(Get-KillOrder -Table $table -Pids $owned)
[pscustomobject]@{
    owned = @($owned | Sort-Object)
    foreign = @($foreign | ForEach-Object { [int]$_.ProcessId } | Sort-Object)
    order = @($order)
} | ConvertTo-Json -Compress -Depth 4 | Write-Output
"""


def _helpers(script: Path) -> str:
    text = script.read_text(encoding="utf-8-sig")
    start = text.index(OPEN)
    end = text.index(CLOSE, start) + len(CLOSE)
    return text[start:end]


def _run(script: Path, tmp_path: Path) -> dict:
    body = _helpers(script) + "\n" + FAKE_TABLE
    probe = tmp_path / "probe.ps1"
    probe.write_text(body, encoding="utf-8-sig")
    done = subprocess.run(
        [str(POWERSHELL), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(probe)],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda p: p.name)
def test_only_this_installs_process_tree_is_killed(script, tmp_path):
    result = _run(script, tmp_path)

    assert result["owned"] == [200, 201, 202], "作用域外的进程被当成自己的（D05 回归）"
    assert result["foreign"] == [100, 101, 300], "无法归因的 dfc 进程没有被报告出来"
    assert result["order"][0] == 200, "先杀启动器/monitor：否则子进程会被它下一轮重新拉起"
    assert sorted(result["order"]) == [200, 201, 202]


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda p: p.name)
def test_no_unscoped_name_based_kill_remains(script):
    text = script.read_text(encoding="utf-8-sig").replace("\r\n", "\n")

    assert "Get-ScopedStackPids" in text and "Get-KillOrder" in text
    # 每一处 Stop-Process 都必须由 Get-KillOrder 的作用域结果驱动，不能是「按名字匹配就杀」
    assert text.count("Stop-Process") == 1, "Stop-Process 出现多次：逐处确认是否带作用域"
    stop_at = text.index("Stop-Process")
    assert "Get-KillOrder" in text[stop_at - 400 : stop_at], (
        "Stop-Process 不在 Get-KillOrder 的作用域循环里（D05 回归）"
    )
