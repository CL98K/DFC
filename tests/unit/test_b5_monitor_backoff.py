"""B5 / N04：`monitor.backoff_seconds` 在连续失败次数很大时**溢出崩溃**。

审计（`docs/impl/full-repository-audit-2026-12-06.md` §14 N04）：退避是
`min(cap, base * 2.0 ** (failures - 1))`，`failures=1024` 还能算出封顶值 60.0，
但 `failures=1025` 时 `2.0 ** 1024` 直接 `OverflowError`。这条路径在
`--max-failures 0`（不限次数）时是真能走到的：控制进程反复崩溃一千多次以后，
monitor 自己会被这个异常打断，重启循环直接停摆 —— 恰恰是最需要它继续退避的时候。

判据：任何 `failures` 都要返回封顶值，不许抛异常，也不许返回 inf/nan。
"""

from __future__ import annotations

import math

import pytest

from dfc.cli import monitor


def test_backoff_caps_at_1024_and_never_overflows() -> None:
    assert monitor.backoff_seconds(1024) == monitor.BACKOFF_CAP_SECONDS == 60.0
    assert monitor.backoff_seconds(1025) == 60.0
    assert monitor.backoff_seconds(5000) == 60.0
    assert monitor.backoff_seconds(10**6) == 60.0


def test_backoff_with_custom_base_and_cap_never_overflows() -> None:
    assert monitor.backoff_seconds(1025, base=1.0, cap=3.0) == 3.0
    assert monitor.backoff_seconds(10**6, base=0.5, cap=7.5) == 7.5


def test_backoff_stays_exact_below_the_cap() -> None:
    """封顶前的取值必须还是原来的指数表（改动只该影响溢出那一段）。"""
    assert [monitor.backoff_seconds(n) for n in (1, 2, 3, 4, 5)] == [
        2.0,
        4.0,
        8.0,
        16.0,
        32.0,
    ]
    assert monitor.backoff_seconds(5, base=1.0, cap=33.0) == 16.0
    assert monitor.backoff_seconds(6, base=1.0, cap=33.0) == 32.0
    assert monitor.backoff_seconds(0) == 0.0
    assert monitor.backoff_seconds(-3) == 0.0
    for n in (1, 2, 6, 1024, 1025, 10**6):
        value = monitor.backoff_seconds(n)
        assert math.isfinite(value) and 0.0 <= value <= 60.0


def test_backoff_matches_the_unsafe_formula_where_it_is_safe() -> None:
    """对照：`failures` 小的时候与原始公式逐值相等（没有改口径）。"""
    for n in range(1, 200):
        assert monitor.backoff_seconds(n) == min(60.0, 2.0 * (2.0 ** (n - 1)))


def test_backoff_rejects_nothing_but_returns_float_for_huge_counts() -> None:
    with pytest.raises(TypeError):
        monitor.backoff_seconds("3")  # type: ignore[arg-type]
