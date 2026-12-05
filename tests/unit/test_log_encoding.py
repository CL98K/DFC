"""日志 UTF-8 口径（P-02 回归）：旧编码检疫 + Windows 启动器强制 UTF-8 标准流。

为什么需要这两条证据：Windows 上被服务/`cmd /c ... >> log` 捕获的 python 进程，默认按
控制台代码页（中文系统 cp936）编码 stdout，于是同一份 `.log` 里既有文件 handler 写的
UTF-8 JSON，又混着 GBK 的捕获行；采集侧按 UTF-8 读就是乱码。修复分两层——
`dfc/common/logging.py` 打开文件前把非 UTF-8 的旧文件改名留档（不再续写混合编码），
`deploy/servicectl/windows/run_with_env.py` 在运行目标模块前把标准流改成 UTF-8 并导出
`PYTHONIOENCODING`（服务定义的 `<env>`/cmd 的 chcp 是同一口径的另外两个入口）。
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from dfc.common import logging as logconf

REPO_ROOT = Path(__file__).resolve().parents[2]
LAUNCHER = REPO_ROOT / "deploy" / "servicectl" / "windows" / "run_with_env.py"

#: 真实线上 GBK 字节的样本（`resource.log` 里 `logger: "dfc-resource"` 的中文消息）
GBK_LINE = ('{"ts": "2026-12-03T11:12:40.312+08:00", "message": "控制面日志采集已接入"}\n')


def _record(message: str = "中文日志", level: int = logging.INFO) -> logging.LogRecord:
    return logging.LogRecord("dfc-test", level, __file__, 1, message, (), None)


def test_non_utf8_log_is_archived_before_append(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """GBK 旧文件必须先改名留档，新写入的 JSON 行严格 UTF-8 可读。"""
    path = tmp_path / "dfc-resource.log"
    path.write_bytes(GBK_LINE.encode("gbk"))
    with pytest.raises(UnicodeDecodeError):  # 前提：样本确实是旧编码
        path.read_bytes().decode("utf-8")

    caplog.set_level(logging.WARNING, logger="dfc.common.logging")
    handler = logconf.make_file_handler(path, {"role": "resource"})
    try:
        handler.emit(_record())
    finally:
        handler.close()

    backups = list(tmp_path.glob("dfc-resource.log.legacy-gbk-*"))
    assert len(backups) == 1, [p.name for p in tmp_path.iterdir()]
    assert backups[0].read_bytes() == GBK_LINE.encode("gbk")  # 留档内容原样保留
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["message"] == "中文日志"
    assert any("旧日志不是 UTF-8" in r.getMessage() for r in caplog.records)


def test_utf8_log_keeps_appending_without_archive(tmp_path: Path) -> None:
    """本来就是 UTF-8 的日志不做检疫，旧行与新行都还在同一个文件里。"""
    path = tmp_path / "dfc-api.log"
    path.write_text('{"message": "旧行"}\n', encoding="utf-8")

    handler = logconf.make_file_handler(path)
    try:
        handler.emit(_record("新行"))
    finally:
        handler.close()

    assert list(tmp_path.glob("*.legacy-gbk-*")) == []
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert [line["message"] for line in lines] == ["旧行", "新行"]


def test_launcher_forces_utf8_stdio_for_module(tmp_path: Path) -> None:
    """经 run_with_env.py 启动的模块：stdout/stderr 是 UTF-8 字节，且子进程拿到 PYTHONIOENCODING。"""
    assert LAUNCHER.is_file(), LAUNCHER
    probe = tmp_path / "probe_utf8_stdio.py"
    probe.write_text(
        "import os, sys\n"
        "sys.stdout.write('stdout 中文输出 PYTHONIOENCODING=' + os.environ.get('PYTHONIOENCODING', '<unset>') + '\\n')\n"
        "sys.stderr.write('stderr 中文错误\\n')\n",
        encoding="utf-8",
    )
    env_file = tmp_path / "dfc-probe.env"
    env_file.write_text("DFC_ENV=production\n", encoding="utf-8")

    env: dict[str, str] = {
        key: value for key, value in os.environ.items() if key != "PYTHONIOENCODING"
    }
    env["PYTHONPATH"] = str(tmp_path)
    proc = subprocess.run(
        [sys.executable, str(LAUNCHER), str(env_file), "--module", "probe_utf8_stdio"],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        timeout=60,
    )

    assert proc.returncode == 0, proc.stderr
    stdout = proc.stdout.decode("utf-8")  # 严格解码：混进 GBK 字节会在这里失败
    stderr = proc.stderr.decode("utf-8")
    assert "stdout 中文输出" in stdout
    assert "PYTHONIOENCODING=utf-8" in stdout
    assert "stderr 中文错误" in stderr
    # 字节层再确认：写盘的是 UTF-8 序列，而不是同义的 GBK 序列
    assert "中文输出".encode("utf-8") in proc.stdout
    assert "中文输出".encode("gbk") not in proc.stdout


def test_launcher_keeps_explicit_encoding_from_env_file(tmp_path: Path) -> None:
    """env 文件显式指定 PYTHONIOENCODING 时以文件为准（setdefault 语义）。"""
    probe = tmp_path / "probe_explicit_encoding.py"
    probe.write_text(
        "import os, sys\n"
        "sys.stdout.write('env=' + os.environ.get('PYTHONIOENCODING', '<unset>') + '\\n')\n",
        encoding="utf-8",
    )
    env_file = tmp_path / "dfc-probe.env"
    env_file.write_text("DFC_ENV=production\nPYTHONIOENCODING=gbk\n", encoding="utf-8")

    env: dict[str, str] = {
        key: value for key, value in os.environ.items() if key != "PYTHONIOENCODING"
    }
    env["PYTHONPATH"] = str(tmp_path)
    proc = subprocess.run(
        [sys.executable, str(LAUNCHER), str(env_file), "--module", "probe_explicit_encoding"],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        timeout=60,
    )

    assert proc.returncode == 0, proc.stderr
    # 显式 gbk 也被 launcher 当作子进程环境导出，但本进程标准流恒 UTF-8，
    # 因此这一行仍是 UTF-8 可读（ASCII-only 输出，两种编码一致）。
    assert b"env=gbk" in proc.stdout
