"""Windows 节点固定入口 `dfc_node.ps1` 的行为回归（B5 / 审计 D01、D02）。

判据来自仓库自己的合同（`deploy/node-source/windows-amd64/dfc_node.ps1` 头部与
`docs/design/部署与运维.md`）：

* D01：停机的每一步都要「确认退出（pid + 进程启动时刻）」；残留清单里只有 pid 时，
  一旦 pid 被别的进程复用，`stop.cmd` 会把无关进程当成节点残留杀掉。
* D02：卸载只删首次安装登记过的项，`..` 与根路径必须在删除之前拒绝；把路径里的
  单反斜线当成双反斜线来替换，`..\\..\\Windows` 这类登记项就会穿出安装目录。

这两个用例不读文本、改断言，而是把脚本里的函数真的装进一个 `powershell -NoProfile`
进程里执行：造一个「pid 被复用」「记录里带单反斜线 .. 」的真实现场，看脚本的实际
行为（是否杀掉了无关进程、是否删了安装目录外的文件、退出码是多少）。
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path("deploy/node-source/windows-amd64/dfc_node.ps1")
POWERSHELL = shutil.which("powershell") or shutil.which("pwsh")

pytestmark = pytest.mark.skipif(
    POWERSHELL is None, reason="本机没有 powershell/pwsh，无法执行节点脚本的行为用例"
)


def _trimmed_script(tmp_path: Path) -> Path:
    """去掉文件末尾的 `switch ($Action)` 分发，只保留函数与脚本级变量。"""
    text = SCRIPT.read_text(encoding="utf-8-sig")
    head, sep, _tail = re.split(r"(\r?\nswitch \(\$Action\) \{\r?\n)", text, maxsplit=1)
    assert sep, "找不到 dispatch，脚本形态变了"
    head = head.replace(
        "$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path",
        f"$ScriptDir = '{SCRIPT.resolve().parent}'",
    )
    out = tmp_path / "dfc_node_trimmed.ps1"
    # Windows PowerShell 5.1 在无 BOM 时按 ANSI 码页解码脚本，中文字面量会被打碎，
    # 连带把引号吞掉（ParserError）；源文件本身就是 BOM+UTF-8，这里保持一致。
    out.write_text(head, encoding="utf-8-sig")
    return out


def _run_ps(harness: Path, *, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - 固定参数，只跑本地脚本
        [str(POWERSHELL), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(harness)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
    )


def _output(completed: subprocess.CompletedProcess[str]) -> str:
    """脚本的日志一半走 stdout、一半走 stderr（Stop-Fail 用 Console::Error），合并看。"""
    return (completed.stdout or "") + (completed.stderr or "")


def _write_harness(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "harness.ps1"
    path.write_text("$ErrorActionPreference = 'Stop'\r\n" + body, encoding="utf-8-sig")
    return path


def test_stop_refuses_to_kill_a_reused_pid(tmp_path: Path) -> None:
    """残留记录里的 pid 现在属于别的进程时，stop 必须拒绝终止并报未完成。"""
    trimmed = _trimmed_script(tmp_path)
    root = tmp_path / "node"
    (root / "run").mkdir(parents=True)

    # 一个真实的、与本节点无关的长寿进程：它的 pid 会被写进残留清单。
    victim = subprocess.Popen(  # noqa: S603 - 起一个本地 python 空转进程
        [sys.executable, "-c", "import time; time.sleep(60)"],
    )
    try:
        record = {
            "worker_pid": victim.pid,
            # 故意写一个不可能匹配的启动时刻：模拟「pid 已被复用」。
            "worker_start": "2000-01-01T00:00:00.0000000Z",
        }
        (root / "run" / "components.json").write_text(json.dumps(record), encoding="utf-8")

        harness = _write_harness(
            tmp_path,
            f". '{trimmed}' -Action stop -InstallDir '{root}' -TimeoutSec 3\r\nStop-Node\r\n",
        )
        completed = _run_ps(harness)

        assert victim.poll() is None, (
            "stop 杀掉了 pid 已被复用的无关进程（D01）："
            + _output(completed)[-800:]
        )
        assert completed.returncode != 0, (
            "stop 没确认原进程就已退出，却给了成功退出码："
            + _output(completed)[-800:]
        )
        assert "启动时刻" in _output(completed), _output(completed)[-800:]
    finally:
        victim.kill()
        victim.wait(timeout=10)


def test_uninstall_refuses_a_single_backslash_dotdot_entry(tmp_path: Path) -> None:
    """登记项写成 `..\\outside.txt`（单反斜线）时，必须拒绝，且安装目录外的文件不能被删。"""
    trimmed = _trimmed_script(tmp_path)
    root = tmp_path / "node"
    root.mkdir(parents=True)
    outside = tmp_path / "outside.txt"
    outside.write_text("do-not-delete", encoding="utf-8")

    record = {
        "tool": "dfc-node-source",
        "record_format": 1,
        "install_dir": str(root),
        "instance_id": "b5-instance",
        "service_definitions": [],
        "removable_programs": ["..\\outside.txt"],
        "protected_contents": ["conf", "data"],
    }
    (root / "ownership.json").write_text(json.dumps(record), encoding="utf-8")

    harness = _write_harness(
        tmp_path,
        f". '{trimmed}' -Action uninstall -InstallDir '{root}'\r\nUninstall-Node\r\n",
    )
    completed = _run_ps(harness)

    assert outside.is_file(), (
        "卸载把安装目录之外的文件删了（D02）：" + _output(completed)[-800:]
    )
    assert completed.returncode != 0, (
        "带 `..` 的登记项没有让卸载失败：" + _output(completed)[-800:]
    )
    assert "不在安装目录内" in _output(completed), _output(completed)[-800:]
