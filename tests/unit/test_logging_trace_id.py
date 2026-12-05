"""trace_id 注入（可观测性 §3）：上下文绑定 → 日志记录 → 采集 handler。

为什么单列一份：`dfc/services/system/control_log.py:220` 采集日志时读
`getattr(record, "trace_id", None)`，而此前 `dfc/common/logging.py` 没有任何注入点，
「系统状态 › 运行日志」的 trace_id 列于是恒为空。修法只能落在日志唯一出口这一处。

本文件锁住四件事：
1. `bind_trace` / `set_trace_id` / `reset_trace_id` 的绑定、嵌套与恢复；
2. LogRecord 工厂让**采集 handler 直接看到** `record.trace_id`（不经 formatter 也成立）；
3. 上下文隔离：线程、asyncio 任务各写各的；显式 `extra={"trace_id": ...}` 优先；
4. 注入不顺手改日志格式：JSON / 文本的既有字段集不变。
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading

from dfc.common import logging as logconf


class _CaptureHandler(logging.Handler):
    """把记录对象收进列表——模拟 `control_log` 采集 handler 的读法。"""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:  # noqa: D102 - 测试用
        self.records.append(record)


def _capture(logger_name: str) -> tuple[logging.Logger, _CaptureHandler]:
    """挂在独立 logger 上（`propagate = False`），不碰 root 上的其它 handler。"""
    logger = logging.getLogger(logger_name)
    logger.handlers = []
    logger.propagate = False
    logger.setLevel(logging.DEBUG)
    handler = _CaptureHandler()
    logger.addHandler(handler)
    return logger, handler


# --- 三件套 ------------------------------------------------------------------


def test_bind_trace_sets_and_restores() -> None:
    """块内可见，出块恢复成进块前的空值。"""
    assert logconf.current_trace_id.get() == ""
    with logconf.bind_trace("trace-abc") as bound:
        assert bound == "trace-abc"
        assert logconf.current_trace_id.get() == "trace-abc"
    assert logconf.current_trace_id.get() == ""


def test_bind_trace_nesting_restores_outer_value() -> None:
    """嵌套绑定：内层退出回外层，外层退出回空，而不是一刀切成空串。"""
    with logconf.bind_trace("outer"):
        with logconf.bind_trace("inner"):
            assert logconf.current_trace_id.get() == "inner"
        assert logconf.current_trace_id.get() == "outer"
    assert logconf.current_trace_id.get() == ""


def test_set_and_reset_trace_id_three_piece() -> None:
    """`set_trace_id` 返回的 token 交给 `reset_trace_id` 即可撤销。"""
    token = logconf.set_trace_id("manual-1")
    try:
        assert logconf.current_trace_id.get() == "manual-1"
    finally:
        logconf.reset_trace_id(token)
    assert logconf.current_trace_id.get() == ""


def test_blank_and_none_bind_empty_string() -> None:
    """`None` / `""` 都绑成空串（调用方常从请求头取值，可能是 None）。"""
    for value in (None, "", "   "):
        with logconf.bind_trace(value):
            assert logconf.current_trace_id.get() == ""


# --- 记录对象与采集 handler --------------------------------------------------


def test_record_carries_trace_id_from_context() -> None:
    """`control_log` 读的是 `record.trace_id`：工厂在创建时就写好。"""
    logger, handler = _capture("dfc.test.trace.factory")
    with logconf.bind_trace("ctx-42"):
        logger.info("带上下文")
    logger.info("不带上下文")

    assert handler.records[0].trace_id == "ctx-42"
    assert handler.records[1].trace_id == ""


def test_explicit_extra_wins_over_context() -> None:
    """显式 `extra` 优先：调用方最清楚这条日志属于哪次请求。"""
    logger, handler = _capture("dfc.test.trace.extra")
    with logconf.bind_trace("ctx"):
        logger.info("显式", extra={"trace_id": "explicit-9"})
    assert handler.records[0].trace_id == "explicit-9"


def test_factory_installation_is_idempotent() -> None:
    """重复装配不叠加包装（`configure()` 与导入都会走到）。"""
    logconf.install_trace_factory()
    maker = logging.Logger.makeRecord
    logconf.install_trace_factory()
    assert logging.Logger.makeRecord is maker
    assert getattr(maker, "_dfc_trace_factory", False) is True
    with logconf.bind_trace("still-works"):
        logger, handler = _capture("dfc.test.trace.idempotent")
        logger.info("x")
    assert handler.records[0].trace_id == "still-works"


def test_formatter_stamps_record_without_changing_fields() -> None:
    """formatter 也补一次（记录可能早于装配创建），但 JSON 字段集不变。"""
    record = logging.LogRecord("dfc.test.trace.fmt", logging.INFO, __file__, 1, "hi", None, None)
    assert not hasattr(record, "trace_id")
    with logconf.bind_trace("fmt-7"):
        payload = json.loads(logconf.JsonLogFormatter({"pid": 1234, "role": "api"}).format(record))

    assert record.trace_id == "fmt-7"
    assert payload["message"] == "hi"
    assert set(payload) == {"ts", "level", "logger", "message", "msg", "pid", "role"}
    assert "fmt-7" not in json.dumps(payload, ensure_ascii=False)


def test_text_formatter_line_unchanged() -> None:
    """人类可读行保持原样式（trace_id 只进记录对象，不硬塞进控制台文本）。"""
    record = logging.LogRecord("dfc.test.trace.text", logging.INFO, __file__, 1, "hello", None, None)
    with logconf.bind_trace("text-1"):
        line = logconf.TextLogFormatter({"pid": 7}).format(record)
    assert line.endswith("dfc.test.trace.text pid=7 hello")
    assert "text-1" not in line
    assert record.trace_id == "text-1"


# --- 隔离 --------------------------------------------------------------------


def test_threads_do_not_leak_trace_id() -> None:
    """线程隔离：新线程不继承主线程的绑定，各自绑定互不覆盖。"""
    seen: dict[str, str] = {}
    token = logconf.set_trace_id("main-1")
    try:

        def worker(name: str, trace: str) -> None:
            seen[name + "-before"] = logconf.current_trace_id.get()
            with logconf.bind_trace(trace):
                seen[name] = logconf.current_trace_id.get()

        threads = [
            threading.Thread(target=worker, args=("a", "thread-a")),
            threading.Thread(target=worker, args=("b", "thread-b")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert logconf.current_trace_id.get() == "main-1"
    finally:
        logconf.reset_trace_id(token)

    assert seen["a-before"] == "" and seen["b-before"] == ""
    assert seen["a"] == "thread-a" and seen["b"] == "thread-b"


def test_asyncio_tasks_are_isolated() -> None:
    """异步隔离：并发任务的绑定互不干扰，父上下文不受影响。"""

    async def worker(trace: str, delay: float) -> tuple[str, str]:
        with logconf.bind_trace(trace):
            await asyncio.sleep(delay)
            return trace, logconf.current_trace_id.get()

    async def scenario() -> list[tuple[str, str]]:
        return list(await asyncio.gather(worker("task-1", 0.02), worker("task-2", 0.0)))

    results = asyncio.run(scenario())
    assert results == [("task-1", "task-1"), ("task-2", "task-2")]
    assert logconf.current_trace_id.get() == ""


def test_child_task_inherits_snapshot_but_cannot_write_back() -> None:
    """子任务创建时拿到父上下文的快照；子任务内部改绑不影响父任务。"""

    async def scenario() -> tuple[str, str]:
        with logconf.bind_trace("parent-1"):

            async def child() -> str:
                inside = logconf.current_trace_id.get()
                with logconf.bind_trace("child-override"):
                    pass
                return inside

            inherited = await asyncio.create_task(child())
            return inherited, logconf.current_trace_id.get()

    inherited, parent = asyncio.run(scenario())
    assert inherited == "parent-1"
    assert parent == "parent-1"
    assert logconf.current_trace_id.get() == ""
