"""设置驱动的采样节拍：`bus_sample_interval_sec` 只写不读 → 写读闭环（task-181）。

设计依据（两条都要成立，缺一条就是"死键"）：

1. 《可观测性》§4.1 与《部署与运维》§3.2：采样间隔、失联阈值是**默认值而不是写死的
   常量**，每轮读取一次冻结的设置修订后生效（`docs/design/可观测性.md:67-73`、
   `docs/design/部署与运维.md:82-90`）；
2. `stale` 恒等于 `3 × interval`（契约 §9.14 /《可观测性》§5.3）：`10s` 采样对应
   `30s` 陈旧，`5s` 采样就必须是 `15s`，不能两处各自写死。

本文件锁三件事：

- 生效：`configure(interval_seconds=5)` 之后 `sample_interval_seconds()==5`、
  `stale_seconds()==15`（**反证点**：把访问器改回 `return SAMPLE_INTERVAL_SECONDS`
  这一条立刻红）；
- 越界如实夹取：`9999` 夹到上限 60 并给出 `clamped=True` 与非空 `reason`，
  不静默吞掉；
- 缺设置不崩：设置行缺失时 `refresh(db)` 回落默认 10 秒并如实标 `source="fallback"`
  或 `"setting"`（绝不能因为读不到设置就不出数）。

另外两条用真实库验证"写进去就能读到"：`PUT /settings` 改成 5 之后，同一进程的
`refresh(db)` 与收样桶 `bus_ingest.bucket_floor()` 都必须跟着变成 5 秒对齐。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

import support
from dfc.services import setting
from dfc.services.system import bus_ingest, bus_snapshot
from dfc.store.pg import Database

KEY = "bus_sample_interval_sec"


@pytest.fixture(autouse=True)
def _reset_interval() -> None:
    """每个用例从契约默认值起跑，避免用例之间通过模块级状态互相污染。"""
    bus_snapshot.configure(interval_seconds=None)
    yield
    bus_snapshot.configure(interval_seconds=None)


def _db(dsn: str) -> Database:
    return Database(dsn, name="dfc-test-bus-interval", min_size=1, max_size=2)


# --------------------------------------------------------------------------- #
# 1. 生效：间隔 5 → stale 15（stale 恒为 3 倍，不是另一个写死常量）
# --------------------------------------------------------------------------- #
def test_interval_drives_stale_threshold() -> None:
    result = bus_snapshot.configure(interval_seconds=5)

    assert result["requested"] == 5
    assert result["applied"] == 5
    assert result["clamped"] is False
    assert result["reason"] == ""
    assert result["source"] == "setting"

    # 反证点：这两条断言就是"三键是死键"的回归网。硬编码回 10/30 必红。
    assert bus_snapshot.sample_interval_seconds() == 5
    assert bus_snapshot.stale_seconds() == 15

    # 契约默认值常量本身不动（`bus.py:45`/`execution.py:64` 在 import 时求值成别名）
    assert bus_snapshot.SAMPLE_INTERVAL_SECONDS == 10
    assert bus_snapshot.STALE_SECONDS == 30


# --------------------------------------------------------------------------- #
# 2. 越界如实夹取：9999 → 60，且能说出为什么（不静默）
# --------------------------------------------------------------------------- #
def test_out_of_range_interval_is_clamped_with_reason() -> None:
    result = bus_snapshot.configure(interval_seconds=9999)

    assert result["requested"] == 9999
    assert result["applied"] == bus_snapshot.INTERVAL_MAX_SECONDS == 60
    assert result["clamped"] is True
    assert result["reason"], "越界必须给出可读原因，不能静默改小"
    assert "60" in result["reason"]
    assert bus_snapshot.sample_interval_seconds() == 60
    assert bus_snapshot.stale_seconds() == 180

    # 下限同理（`INT_RANGES[bus_sample_interval_sec] == (1, 60)`）
    low = bus_snapshot.configure(interval_seconds=0)
    assert low["applied"] == 1
    assert low["clamped"] is True
    assert bus_snapshot.stale_seconds() == 3


# --------------------------------------------------------------------------- #
# 3. 缺设置不崩：行被删掉时 refresh(db) 回落默认 10 秒且如实说明来源
# --------------------------------------------------------------------------- #
def test_refresh_falls_back_to_default_when_setting_missing(api_db: str) -> None:
    with psycopg.connect(api_db) as conn:
        conn.execute("DELETE FROM dfc_setting WHERE key = %s", (KEY,))
        conn.commit()

    async def scenario() -> None:
        db = _db(api_db)
        await db.open()
        try:
            # 库内确实没有这一行
            row = await db.fetch_one("SELECT value FROM dfc_setting WHERE key = %s", (KEY,))
            assert row is None

            result = await bus_snapshot.refresh(db)
        finally:
            await db.close()

        assert result["applied"] == bus_snapshot.SAMPLE_INTERVAL_SECONDS == 10
        assert result["clamped"] is False
        # `get_int` 缺行回落 `FULL_DEFAULTS`，不是异常路径
        assert bus_snapshot.sample_interval_seconds() == 10
        assert bus_snapshot.stale_seconds() == 30

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 4. 真库写入闭环：PUT /settings 改成 5 → refresh 读到 5，收样桶按 5 秒对齐
# --------------------------------------------------------------------------- #
def test_put_settings_drives_refresh_and_ingest_bucket(api_db: str) -> None:
    async def scenario() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()

            current = await api.get("/settings", token=token)
            assert current.status == 200, current.raw
            put = await api.put(
                "/settings",
                token=token,
                body={KEY: 5},
                headers={"If-Match": current.data["etag"]},
            )
            assert put.status == 200, put.raw
            assert put.data[KEY] == 5

            db = _db(api_db)
            await db.open()
            try:
                result = await bus_snapshot.refresh(db)
                assert result["applied"] == 5
                assert bus_snapshot.sample_interval_seconds() == 5
                assert bus_snapshot.stale_seconds() == 15
            finally:
                await db.close()

            # 收样桶跟着生效：10:00:07 在 5 秒节拍里落在 10:00:05
            moment = datetime(2026, 11, 20, 10, 0, 7, tzinfo=timezone.utc)
            floored = bus_ingest.bucket_floor(
                moment, bus_ingest.SAMPLE_BUCKET_RESOLUTION,
                seconds=bus_snapshot.sample_interval_seconds(),
            )
            assert floored == datetime(2026, 11, 20, 10, 0, 5, tzinfo=timezone.utc)
            assert (moment - floored) < timedelta(seconds=5)

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 5. 设置范围与实现范围同源（防止两边各写一份数字后漂移）
# --------------------------------------------------------------------------- #
def test_setting_range_matches_snapshot_bounds() -> None:
    low, high = setting.INT_RANGES[KEY]
    assert (low, high) == (bus_snapshot.INTERVAL_MIN_SECONDS, bus_snapshot.INTERVAL_MAX_SECONDS)
    assert setting.FULL_DEFAULTS[KEY] == str(bus_snapshot.SAMPLE_INTERVAL_SECONDS)
