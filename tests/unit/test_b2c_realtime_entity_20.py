"""§5.3 #20 —— 实时实体授权必须 fail-closed、严格布尔、覆盖 delta 与撤权复查。

契约 `docs/design/接口契约.md:496-498`：
* 生产路径缺回调、缺实体冻结归属、查询失败或**非布尔**结果均拒绝，不得把可选测试
  构造参数当作默认放行政策；
* 首次订阅、取得新 snapshot、**在线 delta/广播**、撤权复查执行同一谓词；
* AUDITOR 仅 audit，不得因 `is_global` 类合并判断取得业务空间/告警/运行数据。

纯单测：不连库，`snapshot_provider` / 实体谓词都是本地桩。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.services.realtime import hub as hub_module
from dfc.services.realtime import protocol as ws
from dfc.services.realtime import snapshot as snapshot_module

USER = {"id": "u_b2c_realtime", "account": "b2c_realtime", "role": "normal"}
AUDITOR = {"id": "u_b2c_auditor", "account": "b2c_auditor", "role": "auditor"}
SUPER = {"id": "u_b2c_super", "account": "b2c_super", "role": "super"}
EXEC_TOPIC = "execution:exec_b2c_ring"
AGGREGATE_TOPIC = ws.TOPIC_EXECUTIONS


async def _snapshot(user: dict, ref: ws.TopicRef) -> dict:
    return {"topic": ref.name}


class _Gate:
    """可控实体谓词：返回值可以是布尔，也可以是任意值（模拟契约禁止的脏返回）。"""

    def __init__(self, value: Any = True) -> None:
        self.value = value
        self.seen: list[str] = []

    async def __call__(self, user: dict, ref: ws.TopicRef) -> Any:
        self.seen.append(ref.name)
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def _hub(gate: Any = None) -> hub_module.Hub:
    kwargs: dict[str, Any] = {"snapshot_provider": _snapshot, "authorizer": lambda u, r: True}
    if gate is not None:
        kwargs["entity_authorizer"] = gate
    return hub_module.Hub(**kwargs)


def _ring(hub: hub_module.Hub, count: int = 2) -> int:
    for index in range(1, count + 1):
        assert hub.publish(EXEC_TOPIC, "execution.updated", {"step": index}) == index
    return 1


# ---- ① 缺回调：生产路径 fail-closed ------------------------------------------- #


def test_missing_entity_hook_denies_execution_topic() -> None:
    async def _main() -> None:
        hub = _hub()
        sub = hub.register("c1", USER)
        with pytest.raises(hub_module.HubError) as caught:
            await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert caught.value.code == ws.ERR_FORBIDDEN
        assert EXEC_TOPIC not in sub.topics

        # 非执行 topic 不受实体门禁影响（各自的可见范围在 payload/谓词里）
        answer = await hub.subscribe("c1", [ws.TopicSpec(topic=AGGREGATE_TOPIC)])
        assert answer[AGGREGATE_TOPIC]["replay"] == "snapshot"

    asyncio.run(_main())


# ---- ② 非布尔返回：拒绝 ------------------------------------------------------- #


@pytest.mark.parametrize("value", ["yes", 1, {"ok": True}, None])
def test_non_bool_entity_decision_is_denied(value: Any) -> None:
    async def _main() -> None:
        hub = _hub(_Gate(value))
        hub.register("c1", USER)
        with pytest.raises(hub_module.HubError) as caught:
            await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert caught.value.code == ws.ERR_FORBIDDEN

    asyncio.run(_main())


# ---- ③ 查询失败：拒绝且不向上抛 ------------------------------------------------ #


def test_entity_hook_failure_is_denied_without_leaking() -> None:
    async def _main() -> None:
        hub = _hub(_Gate(RuntimeError("db down")))
        hub.register("c1", USER)
        with pytest.raises(hub_module.HubError) as caught:
            await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert caught.value.code == ws.ERR_FORBIDDEN

    asyncio.run(_main())


# ---- ④ 在线 delta/广播：出队前逐帧复核 ---------------------------------------- #


def test_delta_frames_are_rechecked_before_delivery() -> None:
    async def _main() -> None:
        gate = _Gate(True)
        hub = _hub(gate)
        sub = hub.register("c1", USER)
        await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])

        assert hub.publish(EXEC_TOPIC, "execution.updated", {"step": 1}) == 1
        delivered = await hub.take_frames("c1")
        assert len(delivered) == 1, "有权限时 delta 正常下发"

        gate.value = False  # 撤权（不发新订阅请求）
        assert hub.publish(EXEC_TOPIC, "execution.updated", {"step": 2}) == 2
        assert await hub.take_frames("c1") == [], "撤权后排队中的 delta 必须被丢弃"
        assert "execution:exec_b2c_ring" in sub.topics  # 摘除由 revalidate 负责

    asyncio.run(_main())


def test_delta_frames_are_dropped_when_decision_is_not_bool() -> None:
    async def _main() -> None:
        gate = _Gate(True)
        hub = _hub(gate)
        hub.register("c1", USER)
        await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert hub.publish(EXEC_TOPIC, "execution.updated", {"step": 1}) == 1

        gate.value = "yes"
        assert await hub.take_frames("c1") == [], "非布尔结果不得放行"

    asyncio.run(_main())


# ---- ⑤ 撤权复查：非布尔结果也算撤权 ------------------------------------------- #


def test_revalidate_revokes_on_non_bool_decision() -> None:
    async def _main() -> None:
        gate = _Gate(True)
        hub = _hub(gate)
        sub = hub.register("c1", USER)
        await hub.subscribe("c1", [ws.TopicSpec(topic=EXEC_TOPIC)])
        assert EXEC_TOPIC in sub.topics

        gate.value = 1
        revoked, must_close = await hub.revalidate("c1")
        assert revoked == [EXEC_TOPIC]
        assert must_close is True
        assert EXEC_TOPIC not in sub.topics

    asyncio.run(_main())


# ---- ⑥ AUDITOR 仅 audit：告警范围与执行实体都不放行 --------------------------- #


def test_alert_visibility_does_not_treat_auditor_as_global() -> None:
    async def _main() -> None:
        assert await snapshot_module.alert_visibility(None, SUPER) is None
        assert await snapshot_module.alert_visibility(None, AUDITOR) == frozenset()

    asyncio.run(_main())


def test_auditor_cannot_view_execution_entity() -> None:
    async def _main() -> None:
        class _NoDb:
            async def fetch_one(self, *args: Any, **kwargs: Any) -> Any:
                raise AssertionError("AUDITOR 不得进入业务实体查询")

        ref = ws.parse_topic(EXEC_TOPIC)
        assert await snapshot_module.can_view_entity(_NoDb(), AUDITOR, ref) is False

    asyncio.run(_main())
