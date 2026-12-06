"""B2 第二批：服务日志 spool 的代际心跳与全局预算增长路径（纯 tmp_path，不连库）。

对应静态审查 SYS07 / SYS08：

* SYS07 旧代际心跳仍刷新 ``last_received_at``，让已关闭代际的来源在页面上
  一直"活着"；批次路径（``append_control_batch``/``ingest_node_batch``）对
  ``generation < current`` 一律 ``log.cursor_expired``，心跳必须同口径。
* SYS08 全局预算（``GLOBAL_QUOTA_BYTES``）只在**新来源登记**时校验；既有
  来源持续增长可以无限累计超过总额（单源配额 × 槽位数 ≫ 全局预算）。
  增长路径必须按全局预算裁剪或拒写，任何时刻全局占用都不得越线。
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import service_log as sl

CTRL = "control:dfc-api:slot-a"
CTRL2 = "control:dfc-api:slot-b"
INSTANCE = "dfc-api@host:43210"


@pytest.fixture(autouse=True)
def _fresh_spool(tmp_path, monkeypatch):
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    monkeypatch.delenv("DFC_SERVICE_LOG_CURSOR_KEY", raising=False)
    sl.reset_cursor_key()
    yield


def entry(seq: int, *, msg: str = "hello") -> dict:
    return {
        "sequence": seq,
        "ts": "2026-01-01T00:00:00Z",
        "level": "INFO",
        "logger": "api",
        "msg": msg,
    }


def heartbeat(source_id: str, generation: int, *, instance: str = INSTANCE):
    return sl.heartbeat_control_source(
        source_id=source_id,
        component="dfc-api",
        instance_id=instance,
        generation=generation,
    )


def append(source_id: str, generation: int, entries: list[dict], *,
           instance: str = INSTANCE):
    return sl.append_control_batch(
        source_id=source_id,
        component="dfc-api",
        instance_id=instance,
        generation=generation,
        entries=entries,
    )


def global_usage() -> int:
    """spool 全局占用（含退役字节），与登记闸门口径一致。"""
    return sum(
        int(meta.get("bytes") or 0) + int(meta.get("retired_bytes") or 0)
        for meta in sl._all_metas()
    )


def test_stale_generation_heartbeat_does_not_refresh(monkeypatch):
    """SYS07：旧代际心跳必须被拒，且不得刷新 ``last_received_at``。"""
    clock = [datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)]
    monkeypatch.setattr(sl, "_now", lambda: clock[0])

    async def scenario():
        await heartbeat(CTRL, 2)
        before = sl.load_source(CTRL)["last_received_at"]
        clock[0] += timedelta(seconds=30)
        with pytest.raises(ApiError) as excinfo:
            await heartbeat(CTRL, 1)
        after = sl.load_source(CTRL)["last_received_at"]
        return excinfo.value, before, after

    error, before, after = asyncio.run(scenario())
    assert error.err == "log.cursor_expired"
    assert before is not None
    assert after == before, "旧代际心跳不得刷新 last_received_at"


def test_growth_path_respects_global_budget(monkeypatch):
    """SYS08：既有来源持续增长也不得让全局占用超过预算。"""
    budget = 20_000
    monkeypatch.setattr(sl, "GLOBAL_QUOTA_BYTES", budget)
    # 单源配额放到很大，避免「单源裁剪」顺带掩盖全局预算缺口。
    monkeypatch.setattr(sl, "SOURCE_QUOTA_BYTES", 10 ** 9)

    payload = "x" * 200

    async def scenario():
        for source_id in (CTRL, CTRL2):
            for round_index in range(4):
                batch = [
                    entry(round_index * 25 + index + 1, msg=payload)
                    for index in range(25)
                ]
                try:
                    await append(source_id, 1, batch)
                except ApiError:
                    # 拒写是允许的出口之一（另一出口是自己裁剪后继续写）；
                    # 但拒写之后该来源不得再收这批之后的序列。
                    break
                assert global_usage() <= budget, (
                    f"{source_id} 第 {round_index} 批后全局占用 "
                    f"{global_usage()} 超过预算 {budget}"
                )

    asyncio.run(scenario())
    assert sl._all_metas(), "至少要有来源落盘，避免用例空转"
