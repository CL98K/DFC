"""准备收据上报必须卸载出事件循环（契约 `接口契约.md:1723`）。

D-080 的 L4 闭环里，worker 领到租约后要把「本步骤目标集已准备好」上报控制面；
上报本体是 `dfc/cli/reporter.py` 的 `_post`，内部走 `urllib.request.urlopen` **同步阻塞**，
超时上限 `PREPARED_TIMEOUT_SECONDS = 5.0`。若在 `Supervisor._stage_target_resources`
里直接同步调用，最坏一次上报就把整个 worker 进程的事件循环冻住 5 秒——这段时间里
派工、心跳、租约续期全部停摆，控制面会先把节点判成 lost。

这里锁死三件事：

1. `report_prepared_async` 真的把阻塞放到执行器线程里：await 期间 50ms ticker 照常跑；
2. **生产调用点**（`Supervisor._stage_target_resources`）走的是异步外壳——把它改回
   同步直调，本文件的第二个用例立刻变红（这是本卡的反证点）；
3. 卸载不改变上报语义：异常仍然只 log + 返回 False、同一代次仍然只试一次。
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Any

import pytest

from dfc.runtime.resources import execution_inputs as input_module
from dfc.runtime.resources.execution_inputs import StagedTarget
from dfc.runtime.worker import prepared_report
from dfc.runtime.worker.supervisor import WorkerSupervisor

#: 假 `_post` 的阻塞时长：远大于 ticker 周期，也远小于 `PREPARED_TIMEOUT_SECONDS`。
BLOCK_SECONDS = 1.5

#: ticker 周期（秒）。
TICK_SECONDS = 0.05


def _staged(directory: str) -> StagedTarget:
    """一份最小可上报的 staging 证据（directory 必须真实存在，否则上报直接短路）。"""
    return StagedTarget(
        execution_id="exec-offload",
        step_id="s1",
        update_id="upd-offload",
        resource_set_id="set-offload",
        manifest_sha256="a" * 64,
        attempt=1,
        epoch=1,
        size_bytes=128,
        row_count=2,
        material_sha256="b" * 64,
        order_sha256="c" * 64,
        codec_version=1,
        indexes=(),
        directory=directory,
    )


def _production_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(prepared_report.ENV_API_URL, "http://127.0.0.1:1")
    monkeypatch.setenv(prepared_report.ENV_NODE_TOKEN, "token-not-used")
    monkeypatch.setenv(prepared_report.ENV_NODE_ID, "node-offload")


class _Ticker:
    """后台 ticker：每 `TICK_SECONDS` 记一次，用来测量「await 期间事件循环有没有被冻住」。"""

    def __init__(self) -> None:
        self.count = 0
        self._stopped = False
        self._task: asyncio.Task[None] | None = None

    async def _run(self) -> None:
        while not self._stopped:
            await asyncio.sleep(TICK_SECONDS)
            self.count += 1

    def start(self) -> None:
        self._task = asyncio.ensure_future(self._run())

    async def stop(self) -> None:
        self._stopped = True
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)


async def _run_with_ticker(work: Any) -> tuple[Any, int]:
    """跑一段协程并统计这段时间里 ticker 推进了多少次。"""
    ticker = _Ticker()
    ticker.start()
    try:
        result = await work
    finally:
        await ticker.stop()
    return result, ticker.count


def test_report_prepared_async_does_not_block_the_loop(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """a) 上报阻塞 1.5 秒时，事件循环仍每 50ms 推进一次（≥10 次）。"""
    prepared_report.reset_attempted()
    _production_env(monkeypatch)
    staged = _staged(str(tmp_path))
    calls: list[str] = []

    def _slow_post(url: str, token: str, body: dict[str, Any], timeout: float) -> tuple[int, dict[str, Any]]:
        calls.append(url)
        time.sleep(BLOCK_SECONDS)
        return 202, {}

    monkeypatch.setattr(prepared_report.reporter, "_post", _slow_post)

    async def _main() -> None:
        ok, ticks = await _run_with_ticker(
            prepared_report.report_prepared_async(staged, node_id="node-offload")
        )
        assert ok is True
        # 1.5 秒 ÷ 50ms = 30 个Tick；留足余量，低于 10 说明循环被冻住了。
        assert ticks >= 10, f"上报期间事件循环只推进了 {ticks} 次，说明阻塞没有被卸载出去"
        assert len(calls) == 1

    asyncio.run(_main())


def test_supervisor_stage_path_offloads_report(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """b) 生产调用点：`_stage_target_resources` 必须 await 异步外壳（改回同步直调即变红）。"""
    prepared_report.reset_attempted()
    _production_env(monkeypatch)
    staged = _staged(str(tmp_path))

    async def _fake_stage(*args: Any, **kwargs: Any) -> StagedTarget:
        return staged

    monkeypatch.setattr(input_module, "stage_target_set", _fake_stage)
    monkeypatch.setattr(
        prepared_report.reporter,
        "_post",
        lambda url, token, body, timeout: (time.sleep(BLOCK_SECONDS), 202, {})[1:],
    )

    supervisor = WorkerSupervisor.__new__(WorkerSupervisor)
    supervisor.db = object()
    supervisor.node_id = "node-offload"
    plan = SimpleNamespace(
        execution_id="exec-offload",
        step_id="s1",
        attempt=1,
        worker="node-offload",
    )

    async def _main() -> None:
        _, ticks = await _run_with_ticker(
            supervisor._stage_target_resources(plan, epoch=1)
        )
        assert ticks >= 10, (
            f"`_stage_target_resources` 期间事件循环只推进了 {ticks} 次："
            "上报仍是同步直调，阻塞滞留在事件循环里"
        )

    asyncio.run(_main())


def test_report_prepared_async_failure_returns_false_and_keeps_loop_alive(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """c) 上报异常仍然只返回 False（fail-open on step），且循环照常推进。"""
    prepared_report.reset_attempted()
    _production_env(monkeypatch)
    staged = _staged(str(tmp_path))

    def _boom(url: str, token: str, body: dict[str, Any], timeout: float) -> Any:
        time.sleep(BLOCK_SECONDS)
        raise OSError("控制面不可达")

    monkeypatch.setattr(prepared_report.reporter, "_post", _boom)

    async def _main() -> None:
        ok, ticks = await _run_with_ticker(
            prepared_report.report_prepared_async(staged, node_id="node-offload")
        )
        assert ok is False
        assert ticks >= 10
        # 失败也要记住代次，避免每一步都白等一个超时。
        assert prepared_report.already_attempted(staged) is True

    asyncio.run(_main())


def test_report_prepared_async_same_generation_only_once(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """d) 同一代次第二次上报仍返回 False，且不再打控制面。"""
    prepared_report.reset_attempted()
    _production_env(monkeypatch)
    staged = _staged(str(tmp_path))
    calls: list[str] = []

    def _post(url: str, token: str, body: dict[str, Any], timeout: float) -> tuple[int, dict[str, Any]]:
        calls.append(url)
        return 202, {}

    monkeypatch.setattr(prepared_report.reporter, "_post", _post)

    async def _main() -> None:
        first = await prepared_report.report_prepared_async(staged, node_id="node-offload")
        second = await prepared_report.report_prepared_async(staged, node_id="node-offload")
        assert first is True
        assert second is False
        assert len(calls) == 1

    asyncio.run(_main())