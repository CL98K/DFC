"""task-188：`last_error` 里的「后台采样超过 N 秒未更新」必须取**当前生效**阈值。

设计口径：采样节拍与 stale 阈值是「默认值」而不是写死的常量，`stale = 3 × interval`
（`docs/design/可观测性.md` §4.1 / `docs/design/部署与运维.md` §3.2，由
`dfc/services/system/bus_snapshot.py::stale_seconds()` 持有唯一一份）。
`dfc/services/exec/execution.py` 顶层的 `BUS_STALE_SECONDS` 只是 import 时求值的
默认参考值；用它拼用户可见文案，就会在 `bus_sample_interval_sec=5`（stale=15）
时仍然印 30，等于对运维说了假数字。

三条断言：
1. 节拍改成 5 秒（stale=15）后，观测不可用分支的文案含 15、不含 30；
2. 恢复默认（10 秒 / stale=30）后文案回到 30；
3. 端到端（`GET /executions/{id}/bus`）同样跟随设置，而不是只在单函数里对。

反证（交付报告里有红点记录）：把 `_observation_error` 里的
`bus_snapshot.stale_seconds()` 换回模块级 `BUS_STALE_SECONDS`，断言 1/3 立刻红。
"""

from __future__ import annotations

from datetime import timedelta

import pytest
import support

from dfc.common import timeutil
from dfc.services.exec import execution as execution_service
from dfc.services.system import bus_snapshot

import test_exec_bus_dto as bus


@pytest.fixture(autouse=True)
def _settings_reset():
    """每个用例前后都把进程内节拍复位成契约默认，避免污染其它用例。"""
    bus_snapshot.configure(interval_seconds=None)
    bus_snapshot.reset()
    try:
        yield
    finally:
        bus_snapshot.configure(interval_seconds=None)
        bus_snapshot.reset()


def _unavailable_sample(execution_id: str, *, at) -> dict:
    """一条**新鲜但在度量上未知**的样本：quality=unknown 且没有 quality_reason。

    这是唯一能走到「观测不可用 + 无具体原因」的形态：
    - 无样本 → `broker_observation=not_queried`，走不到该分支；
    - 样本过期 → `leg_dto` 会把 quality 改成 stale 并附 `sample_not_updated`，
      文案就成了原因本身，秒数不出现。
    """
    return {
        "execution_id": execution_id,
        "leg": bus_snapshot.PRODUCER_LEG,
        "sample_time": at,
        "observed_at": at,
        "quality": "unknown",
        "quality_reason": None,
        "counter_epoch": 1,
        "placement_revision": 3,
        "report_seq": 41,
        "payload_bytes_total": 1024,
        "rows_total": 10,
        "chunks_total": 1,
        "num_pending": None,
        "num_ack_pending": None,
    }


def _assert_mentions_seconds(message: str, seconds: int, other: int) -> None:
    assert message, "观测不可用时必须给出解释，不许留空"
    assert f"{seconds} 秒" in message, message
    assert f"超过 {seconds} 秒未更新" in message, message
    assert f"{other} 秒" not in message, message


# --------------------------------------------------------------------------- #
# 1. 单函数层：阈值取调用时值
# --------------------------------------------------------------------------- #
def test_observation_error_follows_runtime_stale_threshold() -> None:
    applied = bus_snapshot.configure(interval_seconds=5)
    assert applied["applied"] == 5, applied
    assert bus_snapshot.stale_seconds() == 15, bus_snapshot.stale_seconds()

    message = execution_service._observation_error("unavailable", None)
    assert message is not None
    _assert_mentions_seconds(message, 15, 30)

    # 原因给了就照原因说，不杜撰秒数（口径不变）
    assert execution_service._observation_error("unavailable", "broker 不可达") == "broker 不可达"
    assert execution_service._observation_error("present", None) is None


def test_observation_error_falls_back_to_default_threshold() -> None:
    applied = bus_snapshot.configure(interval_seconds=None)
    assert applied["applied"] == bus_snapshot.SAMPLE_INTERVAL_SECONDS, applied
    assert bus_snapshot.stale_seconds() == 30, bus_snapshot.stale_seconds()

    message = execution_service._observation_error("unavailable", None)
    assert message is not None
    _assert_mentions_seconds(message, 30, 15)


def test_observation_error_tracks_each_configure_call() -> None:
    """同一进程里连续改节拍，文案必须跟着变（证明不是一次性缓存）。"""
    bus_snapshot.configure(interval_seconds=1)
    assert bus_snapshot.stale_seconds() == 3
    first = execution_service._observation_error("unavailable", None)
    assert first is not None and "3 秒" in first, first

    bus_snapshot.configure(interval_seconds=20)
    assert bus_snapshot.stale_seconds() == 60
    second = execution_service._observation_error("unavailable", None)
    assert second is not None and "60 秒" in second, second
    assert first != second


# --------------------------------------------------------------------------- #
# 2. 端到端：DTO 的 last_error 跟随同一阈值
# --------------------------------------------------------------------------- #
async def _scenario_bus_dto_last_error(api: support.Api, dsn: str, *, seconds: int, other: int) -> None:
    execution_id = await bus._seed_execution(dsn, f"exe_bus_stale_{seconds}", bus_state="ready")
    accepted = bus_snapshot.remember([_unavailable_sample(execution_id, at=timeutil.utcnow())])
    assert accepted == 1, accepted

    admin = await api.ready_token()
    response = await api.get(f"/executions/{execution_id}/bus", token=admin)
    assert response.status == 200, response.raw
    data = response.data

    assert data["quality"] == "unknown", data["quality"]
    assert data["quality_reason"] is None, data["quality_reason"]
    assert data["broker_observation"] == "unavailable", data["broker_observation"]
    _assert_mentions_seconds(data["last_error"], seconds, other)


def test_bus_dto_last_error_uses_configured_threshold(api_db, monkeypatch) -> None:
    bus_snapshot.configure(interval_seconds=5)

    async def scenario(api: support.Api, dsn: str) -> None:
        await _scenario_bus_dto_last_error(api, dsn, seconds=15, other=30)

    bus._run(api_db, monkeypatch, scenario)


def test_bus_dto_last_error_uses_default_threshold(api_db, monkeypatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        await _scenario_bus_dto_last_error(api, dsn, seconds=30, other=15)

    bus._run(api_db, monkeypatch, scenario)


def test_bus_dto_stale_sample_still_reports_reason_not_seconds(api_db, monkeypatch) -> None:
    """反向支路：样本过期时 `last_error` 给的是原因，不许改成印秒数。"""
    bus_snapshot.configure(interval_seconds=5)

    async def scenario(api: support.Api, dsn: str) -> None:
        execution_id = await bus._seed_execution(dsn, "exe_bus_stale_reason", bus_state="ready")
        old = timeutil.utcnow() - timedelta(seconds=600)
        accepted = bus_snapshot.remember([_unavailable_sample(execution_id, at=old)])
        assert accepted == 1, accepted

        admin = await api.ready_token()
        response = await api.get(f"/executions/{execution_id}/bus", token=admin)
        assert response.status == 200, response.raw
        data = response.data
        assert data["quality"] == "stale", data["quality"]
        assert data["quality_reason"] == "sample_not_updated", data["quality_reason"]
        assert data["last_error"] == "sample_not_updated", data["last_error"]

    bus._run(api_db, monkeypatch, scenario)