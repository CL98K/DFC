"""B4 第二批 · R15：IPC 监管循环必须每帧服务心跳/控制，且 DONE 帧要核子进程退出码。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:264`）：

> `supervisor.py:992` 每个 IPC frame 后 `continue`，heartbeat/control 到空 poll 的
> `:1024` 才执行；`:1063` DONE 忽略非零 `child_exitcode`。

两条断言：

1. 子进程连续出帧时，父进程每一帧之后都要走一次「续租 + 读控制意图 + 观察排空」。
   原来只在管道读空那一拍做，出帧密集的 step 会把续租拖过租约过期，随后被
   `reclaim_expired_steps` 判 lost（一次正常执行被自己的管道节奏搞成事故）。
2. 终帧 `done` 说 succeeded、子进程却非零退出时不得报成功：§6.2.1 要求「父进程
   final flush 且子进程退出后才允许提交成功终态」，退出码非零说明终帧不可信。

这两个断言都不需要真库：`_supervise` 的库写入点（`_persist_event` / `_commit_terminal`
/ `_mark_lost_safe`）在各用例里被替身接住，断言只落在「循环有没有服务心跳」与
「提交了什么终态」上。
"""

from __future__ import annotations

import support

from dfc.runtime.step.plan import StepPlan
from rt_ports import PORTS
from dfc.runtime.worker import supervisor
from dfc.runtime.worker.ipc import FRAME_DONE, FRAME_PROGRESS


class _Frames:
    """假的管道：`poll()` 有帧就 True；`ipc.recv_frame` 由用例替换成弹栈。"""

    def __init__(self, frames: list[dict]) -> None:
        self.frames = list(frames)

    def poll(self, timeout: float) -> bool:  # noqa: ARG002 - 接口占位
        return bool(self.frames)


class _Proc:
    """假子进程：管道里还有帧可读时算活着（读空即视为已退出）。"""

    pid = 4242

    def __init__(self, pipe: _Frames, *, alive_calls: int, exitcode: int = 0) -> None:
        self._pipe = pipe
        self._alive_calls = alive_calls
        self._calls = 0
        self.exitcode = exitcode
        self.terminated = False

    def is_alive(self) -> bool:
        # 前 alive_calls 次被问「还活着吗」都答活着，之后答死掉：模拟「帧发完才退出」
        self._calls += 1
        return self._calls <= self._alive_calls

    def terminate(self) -> None:
        self.terminated = True

    def kill(self) -> None:
        self.terminated = True

    def join(self, timeout: float = 0) -> None:  # noqa: ARG002
        return None


def _plan() -> StepPlan:
    return StepPlan(execution_id="exec-b4b-ipc", step_id="s1", epoch=1, attempt=1)


def _outcome() -> supervisor.StepOutcome:
    return supervisor.StepOutcome(
        execution_id="exec-b4b-ipc", step_id="s1", epoch=1, status=supervisor.STEP_LEASED
    )


def _patch_loop(monkeypatch, *, ticks: dict[str, int], terminal: list[dict], exitcode: int) -> None:
    """把循环里的库写入点与心跳本身接成计数器，只留「循环节奏」被测。"""

    async def _heartbeat(self, plan) -> None:  # noqa: ANN001, ARG002
        ticks["heartbeat"] += 1

    async def _control(self, plan) -> None:  # noqa: ANN001, ARG002
        ticks["control"] += 1

    async def _drain(self, plan, proc, outcome) -> None:  # noqa: ANN001, ARG002
        ticks["drain"] += 1

    async def _progress(self, plan, outcome, data) -> None:  # noqa: ANN001, ARG002
        ticks["progress"] += 1

    async def _persist(self, plan, data, *, counters=None) -> None:  # noqa: ANN001, ARG001, ARG002
        return None

    async def _wait_child(self, proc, timeout: float = 10.0) -> int:  # noqa: ARG001, ARG002
        return exitcode

    async def _commit(self, plan, outcome, status, *, fail_kind=None, fail_reason=None) -> None:  # noqa: ANN001, ARG002
        outcome.status = status
        outcome.fail_kind = fail_kind
        outcome.fail_reason = fail_reason
        terminal.append({"status": status, "fail_kind": fail_kind, "fail_reason": fail_reason})

    async def _lost(self, plan, reason, outcome) -> None:  # noqa: ANN001, ARG002
        outcome.status = supervisor.STEP_LOST
        outcome.fail_reason = reason
        terminal.append({"status": supervisor.STEP_LOST, "fail_kind": "lost", "fail_reason": reason})

    monkeypatch.setattr(supervisor.WorkerSupervisor, "_heartbeat", _heartbeat)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_consume_control_intent", _control)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_observe_drain", _drain)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_on_progress", _progress)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_persist_event", _persist)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_wait_child", _wait_child)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_commit_terminal", _commit)
    monkeypatch.setattr(supervisor.WorkerSupervisor, "_mark_lost_safe", _lost)


def _supervisor() -> supervisor.WorkerSupervisor:
    # heartbeat_seconds=0 ⇒ 每一拍都到点，用来观察「哪些迭代点会做心跳」
    return supervisor.WorkerSupervisor(None, "dbname=unused", node_id="n1", heartbeat_seconds=0.0, ports=PORTS)


def test_every_ipc_frame_services_heartbeat_and_control(monkeypatch) -> None:
    frames = [
        {"type": FRAME_PROGRESS, "data": {"event_seq": index + 1, "blocks_in": index + 1}}
        for index in range(5)
    ]
    ticks = {"heartbeat": 0, "control": 0, "drain": 0, "progress": 0}
    terminal: list[dict] = []
    _patch_loop(monkeypatch, ticks=ticks, terminal=terminal, exitcode=0)
    pipe = _Frames(frames)
    monkeypatch.setattr(supervisor.ipc, "recv_frame", lambda conn: pipe.frames.pop(0))
    proc = _Proc(pipe, alive_calls=len(frames) + 1)

    async def body():
        await _supervisor()._supervise(proc, pipe, _plan(), _outcome())

    support.run(lambda: body())

    assert ticks["progress"] == 5, "5 帧 progress 都要被处理（否则下面的计数没有意义）"
    assert ticks["heartbeat"] >= 5, (
        f"每一帧之后都要续租一次（5 帧至少 5 拍），实际只做了 {ticks['heartbeat']} 次："
        "出帧密集时续租被推后，正常执行会被自己的管道节奏拖过租约过期（R15）"
    )
    assert ticks["control"] >= 5, "每一帧之后都要读一次控制意图（停止要求随心跳同频生效）"
    assert ticks["drain"] >= 5, "排空观察与心跳同频，不能等到管道读空才做"


def test_done_frame_with_nonzero_child_exit_is_not_reported_succeeded(monkeypatch) -> None:
    frames = [
        {
            "type": FRAME_DONE,
            "data": {"event_seq": 1, "status": supervisor.STEP_SUCCEEDED, "blocks_in": 1, "rows": 10},
        }
    ]
    ticks = {"heartbeat": 0, "control": 0, "drain": 0, "progress": 0}
    terminal: list[dict] = []
    _patch_loop(monkeypatch, ticks=ticks, terminal=terminal, exitcode=3)
    pipe = _Frames(frames)
    monkeypatch.setattr(supervisor.ipc, "recv_frame", lambda conn: pipe.frames.pop(0))
    proc = _Proc(pipe, alive_calls=2, exitcode=3)

    async def body():
        await _supervisor()._supervise(proc, pipe, _plan(), _outcome())

    support.run(lambda: body())

    assert len(terminal) == 1, terminal
    assert terminal[0]["status"] == supervisor.STEP_FAILED, (
        f"终帧说 succeeded 但子进程 exitcode=3，不能报成功（§6.2.1），实际 {terminal[0]}"
    )
    assert terminal[0]["fail_kind"] == "child_exit", terminal[0]
    assert "3" in str(terminal[0]["fail_reason"]), terminal[0]


def test_done_frame_with_zero_child_exit_still_succeeds(monkeypatch) -> None:
    """反向支路：退出码 0 时终帧照常生效，证明上面不是「永远判失败」的恒真断言。"""
    frames = [
        {
            "type": FRAME_DONE,
            "data": {"event_seq": 1, "status": supervisor.STEP_SUCCEEDED, "blocks_in": 1, "rows": 10},
        }
    ]
    ticks = {"heartbeat": 0, "control": 0, "drain": 0, "progress": 0}
    terminal: list[dict] = []
    _patch_loop(monkeypatch, ticks=ticks, terminal=terminal, exitcode=0)
    pipe = _Frames(frames)
    monkeypatch.setattr(supervisor.ipc, "recv_frame", lambda conn: pipe.frames.pop(0))
    proc = _Proc(pipe, alive_calls=2, exitcode=0)

    async def body():
        await _supervisor()._supervise(proc, pipe, _plan(), _outcome())

    support.run(lambda: body())

    assert len(terminal) == 1, terminal
    assert terminal[0]["status"] == supervisor.STEP_SUCCEEDED, terminal[0]
