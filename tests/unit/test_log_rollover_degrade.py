"""日志滚动在 Windows 上的失败降级（P-01 回归：WinError 32 刷屏）。

线上 `monitor.log` 反复出现 `PermissionError: [WinError 32] ... dfc-monitor.log ->
dfc-monitor.log.2026-12-04`：滚动改名时还有别的句柄（同进程第二份 handler、采集器
或编辑器）开着同一个文件。旧实现把异常交给 logging 的默认错误处理，于是每条日志
都多打一次 `--- Logging error ---`。修复口径：延迟打开、改名失败降级为继续写原
文件、60s 内不再重试，绝不抛进日志链路。
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import pytest

from dfc.common import logging as logconf


def _record(message: str = "x" * 40) -> logging.LogRecord:
    return logging.LogRecord("dfc-test", logging.INFO, __file__, 1, message, (), None)


def test_file_handler_opens_lazily(tmp_path: Path) -> None:
    """构造 handler 时不占句柄（减少与运维/第二份 handler 抢同一个文件）。"""
    handler = logconf.make_file_handler(tmp_path / "dfc-api.log")
    try:
        assert handler.stream is None
        handler.emit(_record())
        assert handler.stream is not None
    finally:
        handler.close()


def test_rollover_failure_degrades_and_keeps_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """改名被占用时：不抛错、日志继续落原文件、退避窗口内不再撞锁。"""
    path = tmp_path / "dfc-monitor.log"
    handler = logconf.make_file_handler(path, limit_bytes=64)
    handler.backupCount = 1
    real_rename = os.rename
    attempts: list[tuple[str, str]] = []
    locked = {"on": True}

    def fake_rename(src: str, dst: str) -> None:
        attempts.append((src, dst))
        if locked["on"]:
            raise PermissionError(32, "另一个程序正在使用此文件，进程无法访问。", src)
        real_rename(src, dst)

    monkeypatch.setattr(os, "rename", fake_rename)
    caplog.set_level(logging.WARNING, logger="dfc.common.logging")
    try:
        for _ in range(4):
            handler.emit(_record())
        assert len(attempts) == 1, "失败后进入退避窗口，不能每条日志都撞一次锁"
        assert path.stat().st_size > 0, "滚动失败也必须继续写原文件"
        assert any("日志滚动失败" in record.getMessage() for record in caplog.records)
        assert handler._rollover_blocked_until > 0

        # 锁释放、退避窗口过去：下一次超限要能正常滚动，而不是永久停在原文件。
        locked["on"] = False
        handler._rollover_blocked_until = 0.0
        handler.emit(_record())
    finally:
        handler.close()

    rotated = list(tmp_path.glob("dfc-monitor.log.*"))
    assert rotated, "锁释放后应恢复滚动"
    assert any(json.loads(line)["message"].startswith("x") for line in rotated[0].read_text(encoding="utf-8").splitlines())


def test_log_directory_ignores_env_and_uses_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """目录只取代码根常量（`config.LOG_DIR`）：设计明文无 `DFC_LOG_DIR` env。

    依据：`docs/design/部署与运维.md:219` 与差异文档 §9.30.2 要求删除该 env 入口，
    避免文件日志与 spool 状态落在不同根下。旧断言（env 优先）随契约删除。
    """
    monkeypatch.delenv("DFC_LOG_DIR", raising=False)
    assert logconf.log_directory(tmp_path) == tmp_path
    monkeypatch.setenv("DFC_LOG_DIR", str(tmp_path / "mounted"))
    assert logconf.log_directory(tmp_path) == tmp_path, "DFC_LOG_DIR 已被删除，不得再生效"
