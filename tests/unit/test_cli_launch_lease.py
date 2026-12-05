"""`dfc.cli.common.launch()` 的退出归因：待命不是异常（巡检 P-04）。

背景：租约被其它存活实例持有（`LeaseHeldError`，退出码 4）是**正常待命**语义，
但历史实现里它落进 `launch()` 的通用异常分支：
- scheduler/worker 的 `extra_handlers` 只登记了 supervisor 的 `LeaseHeld`，
  所以 `LeaseHeldError` 走到 `log.exception` → ERROR + 完整 Traceback；
- resource/node/backup 虽登记了 `LeaseHeldError`，也仍记 `service_error` ERROR。

本文件锁三件事：

1. 待命 → INFO 单行、无堆栈、无 ERROR（不论是否登记在 `extra_handlers`）；
2. 未登记的真异常 → 仍 ERROR + 完整堆栈（静音了才叫回归）；
3. 登记过的其它异常 → 沿用原有 `service_error` ERROR 单行、退出码不变，
   证明新分支没有抢走 `extra_handlers` 的语义。

全部用桩替换日志初始化、事件循环、信号与控制面 sink，不起真进程、不连库。
"""

from __future__ import annotations

import argparse
import logging

import pytest

from dfc.cli import common


class _Sink:
    """控制面日志接入桩：只记 `stop()` 是否在 `finally` 里被调用。"""

    def __init__(self) -> None:
        self.stopped = 0

    def stop(self) -> None:
        self.stopped += 1


class _OtherLease(RuntimeError):
    """已登记在 `extra_handlers`、但不是待命语义的异常。"""


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    return parser


def _run(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    exc: BaseException,
    *,
    extra_handlers: tuple[tuple[type[BaseException], int], ...] = (),
    service: str = "dfc-scheduler",
    sink_factory=None,
) -> tuple[int, _Sink]:
    sink = _Sink()
    monkeypatch.setattr(common, "setup_logging", lambda *a, **k: None)
    monkeypatch.setattr(common, "configure_event_loop", lambda: None)
    monkeypatch.setattr(common, "install_signal_handlers", lambda shutdown: None)
    monkeypatch.setattr(common, "resolve_dsn", lambda args: "postgresql://test/dfc_test")
    monkeypatch.setattr(
        common.control_log,
        "start_control_log_sink",
        sink_factory if sink_factory is not None else (lambda **kw: sink),
    )

    async def _boom(args: argparse.Namespace, dsn: str, shutdown: object) -> None:
        raise exc

    caplog.set_level(logging.DEBUG)
    rc = common.launch(
        service=service,
        build_parser=_parser,
        service_main=_boom,
        argv=["--once"],
        extra_handlers=extra_handlers,
    )
    return rc, sink


def _records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == "dfc.cli"]


@pytest.mark.parametrize(
    "extra_handlers",
    [
        (),
        ((common.LeaseHeldError, common.EXIT_LEASE),),
    ],
    ids=["unregistered", "registered"],
)
def test_lease_held_is_standby_info_without_traceback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    extra_handlers: tuple[tuple[type[BaseException], int], ...],
) -> None:
    """`LeaseHeldError`（退出码 4）只留一行 INFO：待命不是故障。"""
    rc, sink = _run(
        monkeypatch,
        caplog,
        common.LeaseHeldError("scheduler", "main"),
        extra_handlers=extra_handlers,
    )

    assert rc == common.EXIT_LEASE
    assert sink.stopped == 1, "控制面 sink 必须在 finally 里收尾"

    standby = [r for r in _records(caplog) if getattr(r, "event", None) == "lease_held"]
    assert len(standby) == 1, [(r.levelname, r.getMessage()) for r in caplog.records]
    record = standby[0]
    assert record.levelno == logging.INFO, record.levelname
    assert record.exc_info is None, "待命单行日志不得携带堆栈"
    text = record.getMessage()
    assert "待命" in text, text
    assert "租约 scheduler/main 被其它实例持有" in text, text
    assert "Traceback" not in text, text

    noisy = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert not noisy, [(r.name, r.getMessage()) for r in noisy]


def test_unregistered_exception_keeps_error_with_traceback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """未登记的真异常必须仍 ERROR + 完整堆栈，退出码 1。"""
    rc, sink = _run(
        monkeypatch,
        caplog,
        RuntimeError("boom"),
        extra_handlers=((common.LeaseHeldError, common.EXIT_LEASE),),
    )

    assert rc == common.EXIT_FAILURE
    assert sink.stopped == 1, "控制面 sink 必须在 finally 里收尾"

    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert errors, [(r.name, r.getMessage()) for r in caplog.records]
    record = [r for r in errors if r.exc_info is not None][-1]
    assert "异常退出" in record.getMessage(), record.getMessage()
    formatted = logging.Formatter().formatException(record.exc_info)
    assert "RuntimeError: boom" in formatted, formatted
    assert "Traceback (most recent call last)" in formatted, formatted


def test_registered_other_exception_keeps_service_error_single_line(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """已登记的其它异常：`service_error` ERROR 单行、退出码照旧（不抢 extra_handlers 语义）。"""
    rc, sink = _run(
        monkeypatch,
        caplog,
        _OtherLease("其它已登记异常"),
        extra_handlers=((_OtherLease, common.EXIT_DB),),
    )

    assert rc == common.EXIT_DB
    assert sink.stopped == 1

    matched = [r for r in _records(caplog) if getattr(r, "event", None) == "service_error"]
    assert len(matched) == 1, [(r.name, r.getMessage()) for r in caplog.records]
    record = matched[0]
    assert record.levelno == logging.ERROR
    assert record.exc_info is None, "extra_handlers 分支保持既有单行口径"
    assert "失败" in record.getMessage()
    assert "代" in record.getMessage() or "其它已登记异常" in record.getMessage()


def test_node_component_does_not_install_control_sink(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """worker/report 走同一 `launch()`，但不是控制面托管组件：不得建控制面日志 sink。

    旧实现无条件建 sink，节点组件每 0.5s 收到 400 `bad_param name='component'`
    并无限重试（docs/impl/文档与实现差异.md 缺口 D）。
    """
    created: list[dict[str, object]] = []

    def _record(**kwargs: object) -> _Sink:
        created.append(dict(kwargs))
        return _Sink()

    rc, sink = _run(
        monkeypatch,
        caplog,
        common.LeaseHeldError("worker", "main"),
        service="dfc-worker",
        sink_factory=_record,
    )

    assert rc == common.EXIT_LEASE
    assert created == [], "非控制面组件不得初始化 control_log sink"
    assert sink.stopped == 0, "没有 sink 时 finally 不能调用 stop()"
