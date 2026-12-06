"""O09 回归：函数字面量的子作用域必须继承注入的 clock/rng。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O09）：
`dfc/runtime/operators/expr.py:459-465` 构造子 `EvalContext` 时只搬 row/schema/lenient/
lookup/scope；`dfc/runtime/operators/exprfuncs/nondeterministic.py:145-161` 的 `_snapshot`
虽然支持从 ctx 上取 `clock`/`rng`，但 `EvalContext` 本身没有这两个字段、
`Expression.eval` 也没有入口传进来，于是 `$now()`/`$millis()`/`$random()`/`$shuffle()`
永远走真实时钟与 os 熵——同一次执行重放不可复现，闭包里更是连「想注入都注入不进去」。

本用例只钉住「注入能进得去、闭包能继承」这一半（可复现性契约本身怎么落到
worker/step 上由设计裁决，见交付说明）。
"""

from __future__ import annotations

import random

from dfc.runtime.operators.expr import Expression
from dfc.runtime.operators.types import Field, Schema, parse_type

SCHEMA = Schema([Field("csv", parse_type("string"))])
ROW = {"csv": "a,b"}


class _FixedClock:
    """与 `_DefaultClock` 同形：`now_ms()` 返回固定 epoch 毫秒。"""

    def __init__(self, value: int) -> None:
        self.value = value

    def now_ms(self) -> int:
        return self.value


def test_top_level_millis_uses_injected_clock() -> None:
    """`$millis()` 必须能用注入的时钟求值（否则重放不可复现）。"""
    expr = Expression("$millis()")

    assert expr.eval(ROW, SCHEMA, clock=_FixedClock(1_700_000_000_123)) == 1_700_000_000_123


def test_closure_inherits_injected_clock() -> None:
    """函数字面量的子作用域必须继承 clock（审计点名的 `:459-465`）。"""
    expr = Expression('$map($split($.csv, ","), function($v) { $millis() })')

    values = expr.eval(ROW, SCHEMA, clock=_FixedClock(1_700_000_000_456))

    assert values == [1_700_000_000_456, 1_700_000_000_456]


def test_closure_inherits_injected_rng() -> None:
    """`$random()` 在闭包里必须抽注入的随机源（同 seed 可复现）。"""
    expr = Expression('$map($split($.csv, ","), function($v) { $random() })')
    source = random.Random(7)
    expected = [source.random(), source.random()]

    values = expr.eval(ROW, SCHEMA, rng=random.Random(7))

    assert values == expected


def test_default_clock_and_rng_still_work() -> None:
    """不注入时行为不变：`$millis()` 是当前时间附近的整数。"""
    value = Expression("$millis()").eval(ROW, SCHEMA)

    assert isinstance(value, int) and value > 1_600_000_000_000
