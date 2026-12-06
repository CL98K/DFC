"""独立心跳（定稿 83）配套：组件状态 DTO 必须带出「实际使用的陈旧阈值」。

口径（`docs/design/接口契约.md` §9.13.0、`docs/design/数织云DFC架构设计.md:1054-1063`）：

1. 失联阈值是**每节点冻结**的 `heartbeat_policy.node_timeout_seconds`（默认 60 s × 3），
   不是读侧今天写死的常量；因此 DTO 必须回报「这一行是按多少秒判陈旧的」，
   前端和运维才能解释「为什么它已经是 unknown」。
2. 没有冻结快照的节点（还没上过线、或配置不可用）仍按 `MAX_AGE_SECONDS` 兜底，
   返回值必须与**真正用于判断**的值一致，不能写一个、用一个。
3. 阈值只影响读侧降级判定，绝不改写 `last_seen_at`（§9.17.4：读侧不回填事实）。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dfc.services.system import components as comp

NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)


def _row(age_seconds: float) -> dict[str, Any]:
    observed = NOW - timedelta(seconds=age_seconds)
    return {
        "component": "worker",
        "node_id": "node-dto",
        "instance_id": "inst-1",
        "liveness": "alive",
        "readiness": "ready",
        "observed_at": observed,
        "received_at": observed,
        "last_seen_at": observed,
        "evidence_source": "self_report",
        "quality": "valid",
        "quality_reason": None,
        "reason_code": None,
        "evidence_revision": 3,
    }


def test_default_threshold_is_reported_and_applied() -> None:
    fresh = comp.evaluate_row(_row(10), NOW)
    assert fresh["stale_threshold_s"] == comp.MAX_AGE_SECONDS == 180
    assert fresh["stale"] is False
    assert fresh["liveness"] == "alive"

    old = comp.evaluate_row(_row(181), NOW)
    assert old["stale_threshold_s"] == 180
    assert old["stale"] is True
    assert old["liveness"] == "unknown"


def test_node_threshold_follows_the_frozen_policy() -> None:
    """冻结 90 s 的节点：100 s 前的证据必须按 90 s 判陈旧（而不是 180 s）。"""

    item = comp.evaluate_row(_row(100), NOW, stale_threshold_s=90)
    assert item["stale_threshold_s"] == 90
    assert item["stale"] is True, "按本节点冻结阈值 90 s，100 s 前的证据已经陈旧"
    assert item["liveness"] == "unknown"
    assert item["quality"] == "unknown"
    assert item["quality_reason"] is not None and "90" in item["quality_reason"]
    assert item["last_seen_at"] is not None, "降级不得回填或清掉事实时间"

    # 阈值收紧后，原本够新的证据也会被降级：证明用的是传入值而不是常量。
    still_fresh = comp.evaluate_row(_row(100), NOW)
    assert still_fresh["stale"] is False


class _FakeDb:
    """只认 `node_items` 用到的两条查询：组件事实与本节点冻结快照。"""

    def __init__(self, *, policy: dict[str, Any] | None, age_seconds: float) -> None:
        self.policy = policy
        self.age = age_seconds
        self.queries: list[str] = []

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        self.queries.append(sql)
        if "dfc_node" in sql:
            return [] if self.policy is None else [{"heartbeat_policy": self.policy}]
        return [_row(self.age)]


@pytest.mark.asyncio
async def test_node_items_uses_the_policy_of_that_node() -> None:
    narrow = _FakeDb(policy={"node_timeout_seconds": 90}, age_seconds=100)
    payload = await comp.node_items(narrow, "node-dto", now=NOW)
    worker = next(item for item in payload["items"] if item["component"] == "worker")
    assert worker["stale_threshold_s"] == 90
    assert worker["stale"] is True

    default = _FakeDb(policy=None, age_seconds=100)
    payload = await comp.node_items(default, "node-dto", now=NOW)
    worker = next(item for item in payload["items"] if item["component"] == "worker")
    assert worker["stale_threshold_s"] == 180
    assert worker["stale"] is False, "没有冻结快照时仍按 180 s 兜底，100 s 前是新鲜的"


@pytest.mark.asyncio
async def test_placeholder_rows_also_carry_the_threshold() -> None:
    empty = _FakeDb(policy={"node_timeout_seconds": 90}, age_seconds=0)
    empty.age = 0
    payload = await comp.node_items(empty, "node-dto", now=NOW)

    class _NoRows(_FakeDb):
        async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
            self.queries.append(sql)
            if "dfc_node" in sql:
                return [] if self.policy is None else [{"heartbeat_policy": self.policy}]
            return []

    payload = await comp.node_items(_NoRows(policy=None, age_seconds=0), "node-dto", now=NOW)
    assert {item["stale_threshold_s"] for item in payload["items"]} == {180}
    assert {item["liveness"] for item in payload["items"]} == {"unknown"}
