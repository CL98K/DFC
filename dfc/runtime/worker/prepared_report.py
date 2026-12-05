"""把「本步骤的目标集已准备好」上报控制面（契约 §9.10.3，D-080 的 L4 闭环）。

为什么走 HTTP 事件、而不是在 worker 里直调 `resource_update.record_prepared_receipt`：
直调会摘掉节点身份链（D-234 的教训）。事件通道
`POST /api/v1/internal/nodes/{id}/tasks/{task}/events` 已经带 Bearer 节点令牌、
`dfc_task_event` 幂等台账（同一个 `event_id` 同载荷只受理一次）以及
`attempt`/`epoch` 的租约代次校验，服务端收到后自己会折叠成准备收据。

三条硬规矩：

1. **fail-open on step, fail-closed on receipt**：上报失败只 `log.warning`，步骤照旧按旧集跑；
   但绝不伪造收据——没核对的材料一律不上报。
2. **同一代次只试一次**：`(update_id, step_id, attempt, epoch)` 在进程内只尝试一次并记住结果。
   否则控制面连不上时，每一步都要白等一个超时。
3. **先做最便宜判断**：本地 staging 目录都不存在就直接返回，连 HTTP 都不发。

本模块不新增 HTTP 客户端，直接复用 `dfc/cli/reporter.py` 的 `_post` 与 URL 拼法
（`--basetemp` 之类测试注入走 `api_url`/`node_token` 参数，环境变量是生产口径）。

**上报必须卸载出事件循环**（契约 `接口契约.md:1723`：「同步 urllib 拉取及本地校验/
索引安装不得阻塞异步任务事件循环，须卸载到受控线程/执行器」）。`reporter._post` 是
`urllib.request.urlopen` 同步阻塞，最坏一个 `PREPARED_TIMEOUT_SECONDS` 就把调用它的
worker 进程里所有步骤的 dispatch、心跳、租约续期全部冻住。因此异步调用方一律走
:func:`report_prepared_async`：模块级单例 :data:`_EXECUTOR`（`max_workers=1`，顺序执行，
既不无界扩线程，也不会并发打控制面）；同步本体 :func:`report_prepared` 保持原样，
供既有同步调用方与既有测试使用。
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from dfc.cli import reporter
from dfc.runtime.resources.execution_inputs import PREPARED_EVENT_TYPE, StagedTarget

log = logging.getLogger("dfc.runtime.worker")

#: 上报超时（秒）。控制面连不上时最坏代价就是这一个值 × 代次数。
PREPARED_TIMEOUT_SECONDS = 5.0

#: 服务端 `identity.PREPARED_RECEIPT_MAX_BYTES` 同口径：收据超过 16 KiB 直接拒收。
PREPARED_RECEIPT_MAX_BYTES = 16 * 1024

#: 生产口径的三个环境键（`dfc/cli/servicectl.py` 生成 unit 时用的就是前两个）。
ENV_API_URL = "DFC_REPORT_API_URL"
ENV_NODE_ID = "DFC_REPORT_NODE_ID"
ENV_NODE_TOKEN = "DFC_NODE_TOKEN"

#: 事件 id 的固定命名空间（换命名空间等于换一套幂等身份，不要动）。
_EVENT_NAMESPACE = uuid.UUID("9f2d1c60-6a8f-5c31-9d0e-2b7a4f1c8e55")

#: 进程内「试过的代次」：键是 `(update_id, step_id, attempt, epoch, preparation_id, generation)`。
_ATTEMPTED: set[tuple[str, str, int, int, str, int]] = set()

#: 上报专用线程池：**模块级单例**，`max_workers=1`。
#: - 不是每步新建：池的生命周期等于进程，避免反复创建/销毁线程；
#: - 也不走 `asyncio.to_thread` 的默认执行器：那个池的大小由 Python 自行决定且被全进程
#:   共享，一次慢上报会把别的 `to_thread` 调用一起排在后面；
#: - `max_workers=1` 是刻意的：同一 worker 的上报本来就该按代次顺序发往控制面，
#:   并发打同一个控制面既没有收益，也难排查。
_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dfc-prepared")


def prepared_event_id(
    *,
    update_id: str,
    step_id: str,
    attempt: int,
    epoch: int,
    preparation_id: str = "",
    generation: int = 0,
) -> str:
    """由代次确定性派生事件 id（**不能用 `uuid4`**：重试必须落回同一行幂等台账）。

    准备授权域（契约 §9.10.3 :1725）下事件身份还要带上 `preparation_id/generation`：
    同一执行里可能有两个不同候选各自准备同一目标集，只按 attempt/epoch 派生会让两份
    异载荷撞同一个 `(node_id, event_id)` 台账（409 task.event_conflict）。没有授权时
    （存量请求）派生口径与原来逐位相同。
    """
    name = f"{update_id}|{step_id}|{int(attempt)}|{int(epoch)}"
    if preparation_id:
        name = f"{name}|{preparation_id}|{int(generation)}"
    return str(uuid.uuid5(_EVENT_NAMESPACE, name))


def events_url(api_url: str, node_id: str, task_id: str) -> str:
    """`…/internal/nodes/{node}/tasks/{task}/events`（`task_id` 就是 step id）。"""
    return f"{api_url.rstrip('/')}/api/v1/internal/nodes/{node_id}/tasks/{task_id}/events"


def reset_attempted() -> None:
    """清空「试过的代次」（测试用；生产上每个进程只跑一次执行，不需要清）。"""
    _ATTEMPTED.clear()


def _staged_key(staged: StagedTarget) -> tuple[str, str, int, int, str, int]:
    """进程内「试过的代次」键：授权域下同一 attempt/epoch 也可能有多个候选在准备。"""
    return (
        staged.update_id,
        staged.step_id,
        staged.attempt,
        staged.epoch,
        getattr(staged, "preparation_id", "") or "",
        int(getattr(staged, "generation", 0) or 0),
    )


def already_attempted(staged: StagedTarget) -> bool:
    return _staged_key(staged) in _ATTEMPTED


def _mark_attempted(staged: StagedTarget) -> None:
    _ATTEMPTED.add(_staged_key(staged))


def _short(message: Any, limit: int = 200) -> str:
    text = str(message or "").strip()
    return text[:limit]


def report_prepared(
    staged: StagedTarget,
    *,
    node_id: str | None = None,
    api_url: str | None = None,
    node_token: str | None = None,
    timeout: float = PREPARED_TIMEOUT_SECONDS,
) -> bool:
    """上报一条 `resource_update.prepared`；成功返回 True，任何失败都返回 False（只记日志）。"""
    # ① 最便宜判断：staging 目录不存在就没什么可上报的，连 HTTP 都不发。
    if not staged.directory or not os.path.isdir(staged.directory):
        log.warning(
            "目标集 staging 目录缺失，跳过上报：execution=%s step=%s update=%s",
            staged.execution_id,
            staged.step_id,
            staged.update_id,
        )
        return False
    # ② 同一代次只试一次（失败也记住，别让每一步都白等超时）。
    if already_attempted(staged):
        log.debug(
            "同一代次已尝试过上报，跳过：execution=%s step=%s update=%s attempt=%s epoch=%s",
            staged.execution_id,
            staged.step_id,
            staged.update_id,
            staged.attempt,
            staged.epoch,
        )
        return False

    api = (api_url or os.environ.get(ENV_API_URL) or "").strip()
    token = (node_token or os.environ.get(ENV_NODE_TOKEN) or "").strip()
    node = (node_id or os.environ.get(ENV_NODE_ID) or "").strip()
    if not (api and token and node):
        _mark_attempted(staged)
        log.warning(
            "缺少上报配置，目标集准备结果不广播：execution=%s step=%s 缺=%s",
            staged.execution_id,
            staged.step_id,
            ",".join(
                name
                for name, value in ((ENV_API_URL, api), (ENV_NODE_TOKEN, token), (ENV_NODE_ID, node))
                if not value
            ),
        )
        return False

    event_id = prepared_event_id(
        update_id=staged.update_id,
        step_id=staged.step_id,
        attempt=staged.attempt,
        epoch=staged.epoch,
        preparation_id=getattr(staged, "preparation_id", "") or "",
        generation=int(getattr(staged, "generation", 0) or 0),
    )
    body = staged.payload(event_id=event_id, owner=node)
    encoded = len(json.dumps(body, ensure_ascii=False).encode("utf-8"))
    if encoded > PREPARED_RECEIPT_MAX_BYTES:
        _mark_attempted(staged)
        log.warning(
            "准备收据超过上限，不上报：execution=%s step=%s bytes=%s",
            staged.execution_id,
            staged.step_id,
            encoded,
        )
        return False

    url = events_url(api, node, staged.step_id)
    started = time.monotonic()
    status = 0
    receipt: Any = None
    try:
        status, receipt = reporter._post(url, token, body, timeout)
    except Exception as exc:  # noqa: BLE001 - 上报失败不许影响步骤
        elapsed_ms = int((time.monotonic() - started) * 1000)
        _mark_attempted(staged)
        log.warning(
            "准备收据上报异常：execution=%s step=%s update=%s event=%s 耗时=%sms 原因=%s",
            staged.execution_id,
            staged.step_id,
            staged.update_id,
            event_id,
            elapsed_ms,
            _short(exc),
        )
        return False
    elapsed_ms = int((time.monotonic() - started) * 1000)
    _mark_attempted(staged)

    if status in (200, 202):
        log.info(
            "准备收据已上报：execution=%s step=%s update=%s event=%s status=%s 耗时=%sms",
            staged.execution_id,
            staged.step_id,
            staged.update_id,
            event_id,
            status,
            elapsed_ms,
        )
        return True
    log.warning(
        "准备收据被拒：execution=%s step=%s update=%s event=%s status=%s 耗时=%sms 原因=%s",
        staged.execution_id,
        staged.step_id,
        staged.update_id,
        event_id,
        status,
        elapsed_ms,
        _short(reporter._message(receipt)),
    )
    return False


async def report_prepared_async(
    staged: StagedTarget,
    *,
    node_id: str | None = None,
    api_url: str | None = None,
    node_token: str | None = None,
    timeout: float = PREPARED_TIMEOUT_SECONDS,
) -> bool:
    """`report_prepared` 的异步外壳：把同步 urllib 上报卸载到 :data:`_EXECUTOR`。

    语义与同步本体逐位相同（成功 True、任何失败 False、只记日志、同代次只试一次），
    唯一区别是**不占用事件循环**：`run_in_executor` 让阻塞落在 `dfc-prepared` 单线程里，
    await 期间心跳/派工/租约续期照常推进（契约 `接口契约.md:1723`）。

    用 `functools.partial` 而不是 lambda/闭包：参数在提交前就固定下来，执行器线程里
    不会再去碰调用方的可变状态。
    """
    loop = asyncio.get_running_loop()
    call = functools.partial(
        report_prepared,
        staged,
        node_id=node_id,
        api_url=api_url,
        node_token=node_token,
        timeout=timeout,
    )
    return await loop.run_in_executor(_EXECUTOR, call)


__all__ = [
    "PREPARED_EVENT_TYPE",
    "PREPARED_RECEIPT_MAX_BYTES",
    "PREPARED_TIMEOUT_SECONDS",
    "already_attempted",
    "events_url",
    "prepared_event_id",
    "report_prepared",
    "report_prepared_async",
    "reset_attempted",
]
