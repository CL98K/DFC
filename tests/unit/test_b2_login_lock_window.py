"""B2 / S02：登录失败限速的「5 分钟连击 → 锁定 15 分钟」窗口语义（纯单测）。

审计 S02（`docs/impl/full-repository-audit-2026-12-06.md` §8 :182）指出
`dfc/services/auth/session.py:358-368` 只统计近 `LOGIN_WINDOW`（5 分钟）的失败，
一旦那批失败滑出 5 分钟窗口就再数不满阈值，锁定随之提前解除——契约
（`docs/design/接口契约.md:1401`）要求的是「同账号 5 分钟连续 5 次失败 → 锁定 15 分钟」，
15 分钟内都该被拦。

这里用假连接直接验 `check_rate_limit` 的时间判定，不需要真库：库内 SQL 只负责
取「该维度最近一次成功之后的失败记录」，窗口/锁定语义全在 Python 侧。
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timedelta

import pytest

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import session as sessions

ACCOUNT = "b2_lock_acct"
IP = "10.9.9.9"


def _ago(minutes: float) -> datetime:
    return timeutil.utcnow() - timedelta(minutes=minutes)


class _Cursor:
    def __init__(self, rows: list[dict[str, datetime]]) -> None:
        self._rows = rows

    async def fetchall(self) -> list[dict[str, datetime]]:
        return list(self._rows)


class _Conn:
    def __init__(self, rows: list[dict[str, datetime]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str, tuple]] = []

    async def execute(self, sql: str, params: tuple = ()) -> _Cursor:
        self.calls.append((sql, params))
        # 忠实复现库内 SQL 的 `ts >= since` 过滤（params = value, since, value, limit），
        # 否则「窗口外的旧失败」在假库里也会被当成命中，测不出真正的窗口语义。
        since = params[1]
        return _Cursor([row for row in self._rows if row["ts"] >= since])


class _FakeDb:
    """只实现 `check_rate_limit` 用到的 `connection()` + `execute()`。"""

    def __init__(self, rows: list[dict[str, datetime]]) -> None:
        self.conn = _Conn(rows)

    def connection(self):
        @contextlib.asynccontextmanager
        async def _cm():
            yield self.conn

        return _cm()


def _failures(*stamps: datetime) -> _FakeDb:
    # 库内是 `ORDER BY id DESC`：新的在前，与生产返回顺序一致
    return _FakeDb([{"ts": stamp} for stamp in stamps])


def _assert_limited(db: _FakeDb) -> None:
    with pytest.raises(ApiError) as caught:
        asyncio.run(sessions.check_rate_limit(db, ACCOUNT, None))
    assert caught.value.err == "auth.rate_limited"


def _assert_open(db: _FakeDb) -> None:
    asyncio.run(sessions.check_rate_limit(db, ACCOUNT, None))


def test_burst_six_minutes_ago_still_locked() -> None:
    """6 分钟前的 5 次连击仍在 15 分钟锁定期内（审计 S02 的核心反例）。"""
    db = _failures(*[_ago(6) for _ in range(5)])
    _assert_limited(db)
    # 计数窗口必须覆盖到 15 分钟前，否则这 5 条根本不会被取到
    sql, params = db.conn.calls[0]
    assert "ts >=" in sql
    assert params[1] <= _ago(15)


def test_burst_ten_minutes_ago_still_locked() -> None:
    """锁定期从触发阈值的那次失败起算 15 分钟：10 分钟前连击仍在锁内。"""
    _assert_limited(_failures(*[_ago(10) for _ in range(5)]))


def test_burst_sixteen_minutes_ago_is_open() -> None:
    """超过 15 分钟的连击不再锁定（锁定有终点，不能永久累积）。"""
    _assert_open(_failures(*[_ago(16) for _ in range(5)]))


def test_failures_spread_over_fifteen_minutes_are_not_a_burst() -> None:
    """契约说的是「5 分钟内连续 5 次」：分散在 15 分钟里的 5 次失败不算连击。"""
    _assert_open(_failures(_ago(1), _ago(5), _ago(9), _ago(13), _ago(14.5)))


def test_burst_within_window_still_locked() -> None:
    """基线：刚刚发生的 5 次连击照旧锁定（防止修复把正常拦截也关掉）。"""
    _assert_limited(_failures(*[_ago(1) for _ in range(5)]))


def test_under_threshold_is_open() -> None:
    """未达阈值一律放行。"""
    _assert_open(_failures(*[_ago(1) for _ in range(4)]))
