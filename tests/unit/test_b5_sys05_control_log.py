"""SYS05：控制面日志写者的本地进度与采集活性（审计 SYS05）。

审计原文（docs/impl/full-repository-audit-2026-12-06.md:370）：
``dfc/services/system/control_log.py:786,684-685,592-599`` 提交过程清 pending 后
持久化抛 OSError，后台线程顶层退出且无自动重启。仅指本地进度/采集活性风险，
不称服务端已 ACK 日志必丢。

本文件钉住两件事：

1. 落盘失败只是「本轮失败」：已确认批的内存进度保留（不倒退、不重投已确认的
   批），异常不冒泡，下一轮把状态补写下去；
2. 落盘线程顶层异常不再让采集永久停止，而是保留进度重启。

同时保留「未持久化的批绝不发送」这条既有顺序约束。
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import threading
import time

import pytest

control_log = importlib.import_module("dfc.services.system.control_log")

GAUGE = "SYS05"


def _record(msg: str = "hello", *, name: str = "dfc.api", level: int = logging.INFO):
    return logging.LogRecord(
        name=name,
        level=level,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=(),
        exc_info=None,
    )


def _pending(*, generation: int = 1, first: int = 11, last: int = 12) -> dict:
    entries = [
        {"sequence": sequence, "level": "info", "message": f"m{sequence}"}
        for sequence in range(first, (first + last - first + 1))
    ]
    pending = {
        "generation": generation,
        "first_sequence": first,
        "last_sequence": last,
        "entries": entries,
        "gaps": [],
        "log_cursor": {"spool_bytes": 0, "inode": 1, "offset": 0},
        "created_at": "2026-12-06T00:00:00Z",
    }
    pending["digest"] = control_log.ControlLogSink._pending_digest(pending)
    return pending


def _sink(tmp_path, monkeypatch):
    """隔离状态目录的写者（不联网、不装 handler）。"""
    monkeypatch.setattr(control_log, "state_dir_for", lambda source_id: tmp_path)
    sink = control_log.ControlLogSink(component="dfc-api", instance_id="inst-1")
    # 身份已求解，_flush 不必再走网络。
    sink._generation = 1
    return sink


def _boom(*_args, **_kwargs):
    raise OSError(28, "No space left on device")


def _no_heartbeat(monkeypatch):
    async def _heartbeat(**_kwargs):
        return None

    monkeypatch.setattr(control_log.service_log, "heartbeat_control_source", _heartbeat)


# -- 1. 提交后落盘失败：进度不丢、异常不冒泡 ---------------------------------


def test_commit_save_failure_keeps_progress_and_does_not_raise(tmp_path, monkeypatch):
    sink = _sink(tmp_path, monkeypatch)
    sink._pending = _pending()
    monkeypatch.setattr(sink, "_save", _boom)

    # 服务端已经确认到 12：内存游标必须前进，且不能把 OSError 抛给调用方。
    assert sink._commit(12) is True
    assert sink._pending is None, "已确认的在途批必须清掉，否则会重复重投"
    assert sink._accepted == 12, "已确认水位必须保留在内存里"
    assert sink._flushed == 2
    assert sink._state_dirty is True, "落盘失败必须留下补写标记"
    assert sink._errors == 1


def test_dirty_state_is_rewritten_on_next_flush(tmp_path, monkeypatch):
    sink = _sink(tmp_path, monkeypatch)
    _no_heartbeat(monkeypatch)
    sink._pending = _pending()
    monkeypatch.setattr(sink, "_save", _boom)
    assert sink._commit(12) is True
    assert not (tmp_path / control_log.STATE_FILE_NAME).exists()

    # 磁盘恢复：下一轮 _flush 必须先把落下的状态补写下去。
    monkeypatch.setattr(sink, "_save", lambda: control_log.ControlLogSink._save(sink))
    sink._retry_at = 0.0  # 退避窗口在测试里直接清零
    asyncio.run(sink._flush())

    assert sink._state_dirty is False
    payload = json.loads((tmp_path / control_log.STATE_FILE_NAME).read_text("utf-8"))
    assert payload["accepted_through"] == 12
    assert payload["pending"] is None


def test_unpersisted_batch_is_still_never_sent(tmp_path, monkeypatch):
    """顺序约束不变：状态没落盘的批不允许发出去。"""
    sink = _sink(tmp_path, monkeypatch)
    sink.handler.emit(_record("hello"))
    sent = []

    async def _append(**kwargs):
        sent.append(kwargs)
        return {"accepted_through": int(kwargs["entries"][-1]["sequence"])}

    monkeypatch.setattr(control_log.service_log, "append_control_batch", _append)
    monkeypatch.setattr(sink, "_save", _boom)
    asyncio.run(sink._flush())

    assert sent == [], "落盘失败的批不能发送"
    assert sink._pending is not None, "未发送的批必须留在内存里等下一轮"
    assert sink._state_dirty is True


# -- 2. 落盘线程异常退出后自动重启 -----------------------------------------


def test_thread_restarts_after_unexpected_crash(tmp_path, monkeypatch):
    sink = _sink(tmp_path, monkeypatch)
    monkeypatch.setattr(control_log, "THREAD_RESTART_MIN_SECONDS", 0.02)
    monkeypatch.setattr(control_log, "THREAD_RESTART_MAX_SECONDS", 0.05)
    calls: list[int] = []
    crash = {"once": True}

    async def _flush():
        calls.append(1)
        if crash["once"]:
            crash["once"] = False
            raise RuntimeError("flush 顶层意外异常")

    monkeypatch.setattr(sink, "_flush", _flush)
    sink._thread = threading.Thread(
        target=sink._thread_main, name="dfc-log-sink-test", daemon=True
    )
    sink._thread.start()

    deadline = time.monotonic() + 5.0
    while len(calls) < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    stopped = sink._stop.is_set()
    sink._stop.set()
    sink._thread.join(5.0)

    assert not stopped
    assert len(calls) >= 3, (
        f"落盘线程崩溃后没有重启，采集会永久停止（flush 只被调用 {len(calls)} 次；审计 SYS05）"
    )
    assert not sink._thread.is_alive()


def test_thread_stops_on_request_without_restarting(tmp_path, monkeypatch):
    sink = _sink(tmp_path, monkeypatch)
    calls: list[int] = []

    async def _flush():
        calls.append(1)

    monkeypatch.setattr(sink, "_flush", _flush)
    sink._thread = threading.Thread(
        target=sink._thread_main, name="dfc-log-sink-test", daemon=True
    )
    sink._thread.start()
    deadline = time.monotonic() + 5.0
    while not calls and time.monotonic() < deadline:
        time.sleep(0.01)
    sink._stop.set()
    sink._thread.join(5.0)
    assert not sink._thread.is_alive()
