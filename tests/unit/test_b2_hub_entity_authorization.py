"""审计 R02 —— 实时 hub 的 execution topic 必须做实体级授权（纯单测，不连库）。

背景：`subscribe()` 对 execution topic 只调 `authorizer(user, ref)`（复用 HTTP 权限
矩阵，只回答「这个模块能不能进」）。带 `since_seq` 且环形缓冲能拼出增量时，代码直接
下发 delta 并 `_attach`，**跳过**了全量快照路径里由 `snapshot_provider` 完成的实体级
校验（`execution_service.get_execution` 的 404）。于是「知道自己不该看这个执行」的账号
只要带上 `since_seq` 就能继续收别人执行的事件；周期复核 `revalidate()` 同样只查矩阵，
撤权后这类订阅也不会被摘掉。

用例覆盖：
1. 增量（delta）重放路径必须走实体授权，被拒时整条订阅失败（`ws.forbidden`）且不挂上 topic；
2. `revalidate()` 在实体授权失效时摘掉 execution topic 并标记必须断开；
3. 实体钩子缺省时 execution topic 一律拒绝（契约 §496 fail-closed），且只对
   execution topic 生效。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.services.realtime import hub as hub_module
from dfc.services.realtime import protocol as ws

USER = {"id": "u_b2_realtime", "account": "b2_realtime", "role": "normal"}
EXEC_TOPIC = "execution:exec_b2_ring"
AGGREGATE_TOPIC = ws.TOPIC_EXECUTIONS


async def _snapshot(user: dict, ref: ws.TopicRef) -> dict:
    return {"topic": ref.name}


class _EntityGate:
    """可控的实体级授权谓词，并记录被问到过哪些 topic。"""

    def __init__(self, allow: bool = True) -> None:
        self.allow = allow
        self.seen: list[str] = []

    async def __call__(self, user: dict, ref: ws.TopicRef) -> bool:
        self.seen.append(ref.name)
        return self.allow


def _hub(gate: Any = None) -> hub_module.Hub:
    kwargs: dict[str, Any] = {
        "snapshot_provider": _snapshot,
        "authorizer": lambda user, ref: True,
    }
    if gate is not None:
        kwargs["entity_authorizer"] = gate
    return hub_module.Hub(**kwargs)


def _ring_with_two_events(hub: hub_module.Hub) -> int:
    """发布两条事件，返回可用的 `since_seq`（环里有更新的条目，走 delta 路径）。"""
    assert hub.publish(EXEC_TOPIC, "execution.started", {"step": 1}) == 1
    assert hub.publish(EXEC_TOPIC, "execution.updated", {"step": 2}) == 2
    return 1


def test_delta_replay_requires_entity_permission() -> None:
    async def _main() -> None:
        gate = _EntityGate(allow=False)
        hub = _hub(gate)
        sub = hub.register("c1", USER)
        since_seq = _ring_with_two_events(hub)

        with pytest.raises(hub_module.HubError) as caught:
            await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC, since_seq=since_seq)])

        assert caught.value.code == ws.ERR_FORBIDDEN
        assert EXEC_TOPIC not in sub.topics, "无权订阅时不得挂上 topic"
        assert EXEC_TOPIC in gate.seen, "delta 路径必须问过实体授权"

    asyncio.run(_main())


def test_revalidate_detaches_execution_topic_after_entity_access_lost() -> None:
    async def _main() -> None:
        gate = _EntityGate(allow=True)
        hub = _hub(gate)
        sub = hub.register("c1", USER)

        await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert EXEC_TOPIC in sub.topics

        gate.allow = False
        revoked, must_close = await hub.revalidate("c1")

        assert revoked == [EXEC_TOPIC]
        assert must_close is True
        assert EXEC_TOPIC not in sub.topics

    asyncio.run(_main())


def test_entity_hook_is_mandatory_for_execution_and_execution_only() -> None:
    async def _main() -> None:
        # 未注入实体钩子：execution topic 一律拒绝（契约 §496 不得默认放行）。
        plain = _hub()
        plain.register("c1", USER)
        since_seq = _ring_with_two_events(plain)
        with pytest.raises(hub_module.HubError) as caught:
            await plain.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC, since_seq=since_seq)])
        assert caught.value.code == ws.ERR_FORBIDDEN

        # 注入实体钩子：聚合 topic 不受影响，也不会去问实体授权。
        gate = _EntityGate(allow=False)
        hub = _hub(gate)
        hub.register("c2", USER)
        aggregate = await hub.subscribe("c2", [ws.TopicSpec(topic=AGGREGATE_TOPIC)])
        assert aggregate[AGGREGATE_TOPIC]["replay"] == "snapshot"
        assert gate.seen == []

    asyncio.run(_main())
