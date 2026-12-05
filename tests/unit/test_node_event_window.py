"""`dfc.services.node.executor` 里「事件时间窗口」的离线单测（npm-2 回归锁）。

判据：数据库约束 `ck_node_operation_event_window`
（`dfc/store/migrations/0026_node_operation_payload.sql`）
`CHECK (started_at IS NULL OR finished_at IS NULL OR finished_at >= started_at)`。

真机联调时踩到的形状：`_fail_event` 在进入 `_append_event` **之前**取好 `finished_at`，
而 `_append_event` 内部又取一次 `now` 当 `started_at`，两个时钟相差几微秒且顺序写反 →
事件插入撞约束、`psycopg.errors.CheckViolation` 盖掉真正的业务错误码
（`os.credential_revision_changed`），外层只看到 `{"executed": false, "error": "CheckViolation"}`。

这里**不连数据库、不连 ssh / WinRM**：`_append_event` / `_fail_event` 收到的连接是手写的假
handle（只有 `execute` + `rowcount`，所以走 `_exec` 的 `execute` 分支），断言的是写进
`dfc_node_operation_event` 的参数本身。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.services.node import executor

OP: dict[str, Any] = {
    "id": "op-window",
    "node_id": "node-1",
    "kind": "install",
    "created_by": "admin",
}
CONFIG = executor.ExecutorConfig()


class _Recorder:
    """假连接：捕获 `_exec` 发出的 SQL 与参数，不做任何 I/O。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, params: Any = ()) -> "_Recorder":
        self.calls.append((" ".join(sql.split()), tuple(params)))
        return self

    @property
    def rowcount(self) -> int:
        return 1


def _event_params(recorder: _Recorder) -> tuple[Any, ...]:
    for sql, params in recorder.calls:
        if sql.startswith("INSERT INTO dfc_node_operation_event"):
            return params
    raise AssertionError("没有捕获到事件插入语句")


def _slots(params: tuple[Any, ...]) -> dict[str, Any]:
    """按 `EVENT_INSERT_SQL` 的占位符顺序取名，避免用魔数下标读断言。"""
    return {
        "occurred_at": params[4],
        "received_at": params[5],
        "code": params[8],
        "error": params[9],
        "started_at": params[12],
        "finished_at": params[13],
        "summary": params[14],
    }


def _running(recorder: _Recorder) -> None:
    asyncio.run(
        executor._append_event(
            recorder,
            OP,
            step_id="connect_verify",
            component="worker",
            action="verify",
            status="running",
            config=CONFIG,
        )
    )


def _failed(recorder: _Recorder, *, started_at: Any, finished_at: Any) -> None:
    asyncio.run(
        executor._append_event(
            recorder,
            OP,
            step_id="connect_verify",
            component="worker",
            action="verify",
            status="failed",
            started_at=started_at,
            finished_at=finished_at,
            code="os.credential_revision_changed",
            summary="凭据修订在受理后发生变化（冻结 0，当前 1）；不连接目标，请重新受理",
            config=CONFIG,
        )
    )


def test_running_event_has_no_finished_at() -> None:
    """进行中的事件只写 `started_at`，`finished_at` 必须是 NULL（否则窗口无法表达「还没结束」）。"""
    recorder = _Recorder()
    _running(recorder)
    slots = _slots(_event_params(recorder))
    assert slots["finished_at"] is None
    assert slots["started_at"] == slots["occurred_at"]


def test_inverted_finished_at_is_clamped_to_started_at() -> None:
    """回归锁：`finished_at` 早于 `started_at` 时必须夹到 `started_at`，否则撞约束。"""
    from datetime import datetime, timedelta, timezone

    base = datetime(2026, 11, 27, 18, 53, 17, 383702, tzinfo=timezone.utc)
    recorder = _Recorder()
    # 真机形状：调用方的 finished 比函数内取的 started 早 18 微秒
    _failed(recorder, started_at=base + timedelta(microseconds=18), finished_at=base)
    slots = _slots(_event_params(recorder))
    assert slots["finished_at"] >= slots["started_at"]
    assert slots["finished_at"] == slots["started_at"]


def test_finished_at_after_started_at_is_kept() -> None:
    """正常的「结束晚于开始」不得被改写（夹平只兜倒序，不篡改真实时序）。"""
    from datetime import datetime, timedelta, timezone

    base = datetime(2026, 11, 27, 18, 53, 17, 383702, tzinfo=timezone.utc)
    later = base + timedelta(seconds=5)
    recorder = _Recorder()
    _failed(recorder, started_at=base, finished_at=later)
    slots = _slots(_event_params(recorder))
    assert slots["started_at"] == base
    assert slots["finished_at"] == later


def test_fail_event_keeps_business_code_visible() -> None:
    """失败事件必须把真错误码写进事件行（不能只剩 CheckViolation 这类库错误）。"""
    recorder = _Recorder()
    exc = executor.ExecutorError(
        "os.credential_revision_changed",
        "凭据修订在受理后发生变化（冻结 0，当前 1）；不连接目标，请重新受理",
        state="failed",
    )
    asyncio.run(
        executor._fail_event(
            recorder,
            OP,
            step_id="connect_verify",
            component="worker",
            action="verify",
            exc=exc,
            config=CONFIG,
        )
    )
    slots = _slots(_event_params(recorder))
    assert slots["finished_at"] >= slots["started_at"]
    assert slots["code"] == "os.credential_revision_changed"
    assert "冻结 0，当前 1" in slots["summary"]


def test_unknown_state_has_no_finished_at() -> None:
    """`unknown`（结果不明）不带 `finished_at`：没拿到可靠结果就不能宣称结束。"""
    recorder = _Recorder()
    exc = executor.ExecutorError(
        "os.transport_failed", "SSH 传输失败（超时）；这条操作没有可靠结果", state="unknown"
    )
    asyncio.run(
        executor._fail_event(
            recorder,
            OP,
            step_id="connect_verify",
            component="worker",
            action="verify",
            exc=exc,
            config=CONFIG,
        )
    )
    slots = _slots(_event_params(recorder))
    assert slots["finished_at"] is None
    assert slots["started_at"] == slots["occurred_at"]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
