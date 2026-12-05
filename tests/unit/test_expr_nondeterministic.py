"""`$now` / `$millis` / `$random` / `$shuffle` 的测试（C.1.2 `:4830-4833`）。

表只说这四个「不可复现」，本模块在表之外加了一层约束：**一次求值内共享一份快照**，
并且默认随机种子由行内容派生，所以「同一行、同一表达式、跑两遍」结果一致。这里既
验证表的口径（类型、`[0,1)`、复制后重排、不可迭代 → `U`），也验证这层可重放约束。
"""

from __future__ import annotations

import random
import re
import time

import pytest

from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.exprfuncs import (
    allowed_funcs,
    call_function,
    function_of,
    is_deterministic,
)

FIELDS = ("arr", "obj", "s", "n", "u", "flag")

#: 表 `:4830`「UTC ISO 8601 毫秒时间串」。
ISO_MILLIS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


class _Field:
    optional = True


class _Schema:
    def get(self, name):
        return _Field() if name in FIELDS else None


SCHEMA = _Schema()


def evaluate(text: str, row: dict | None = None, **kwargs):
    kwargs.setdefault("lenient", False)
    return Expression(text).eval(dict(row or {}), SCHEMA, **kwargs)


class _StubContext:
    """鸭子类型的求值上下文：只有 `_snapshot` 会 `getattr` 的几个属性。"""

    def __init__(self, row=None, clock=None, rng=None):
        self.row = {} if row is None else row
        if clock is not None:
            self.clock = clock
        if rng is not None:
            self.rng = rng


class _Clock:
    def __init__(self, milliseconds):
        self.milliseconds = milliseconds
        self.calls = 0

    def now_ms(self):
        self.calls += 1
        return self.milliseconds


# --- 表口径 ---------------------------------------------------------------


def test_now_is_utc_iso_millis():
    value = evaluate("$now()")
    assert isinstance(value, str)
    assert ISO_MILLIS_RE.match(value), value
    assert value.endswith("Z")


def test_millis_is_current_epoch_millis():
    before = int(time.time() * 1000)
    value = evaluate("$millis()")
    after = int(time.time() * 1000)
    assert type(value) is int
    assert before <= value <= after


def test_random_is_between_zero_and_one():
    value = evaluate("$random()")
    assert type(value) is float
    assert 0.0 <= value < 1.0


@pytest.mark.parametrize(
    "case_id,text,row",
    [
        ("shuffle-list", "$shuffle($.arr)", {"arr": [1, 2, 3, 4, 5]}),
        ("shuffle-single", "$shuffle($.arr)", {"arr": [7]}),
        ("shuffle-empty", "$shuffle($.arr)", {"arr": []}),
        ("shuffle-string", "$shuffle($.s)", {"s": "abc"}),
        ("shuffle-dict", "$shuffle($.obj)", {"obj": {"a": 1, "b": 2, "c": 3}}),
    ],
)
def test_shuffle_keeps_length_and_members(case_id, text, row):
    value = evaluate(text, row)
    source = list(row[next(iter(row))])
    assert isinstance(value, list)
    assert len(value) == len(source)
    assert sorted(map(str, value)) == sorted(map(str, source))


def test_shuffle_does_not_touch_the_input_array():
    source = [1, 2, 3, 4, 5]
    row = {"arr": source}
    value = evaluate("$shuffle($.arr)", row)
    assert source == [1, 2, 3, 4, 5]
    assert value is not source


@pytest.mark.parametrize(
    "text,row",
    [
        ("$shuffle($.u)", {}),
        ("$shuffle(null)", {}),
        ("$shuffle($.n)", {"n": 7}),
        ("$shuffle($.flag)", {"flag": True}),
    ],
)
def test_shuffle_rejects_non_iterable(text, row):
    assert evaluate(text, row) is UNDEFINED


# --- 一次求值内一致（本模块在表之外的口径）--------------------------------


def test_now_and_millis_agree_within_one_eval():
    assert evaluate("$now() == $fromMillis($millis())") is True
    assert evaluate("$millis() - $toMillis($now())") == 0


def test_random_is_sampled_once_per_eval():
    assert evaluate("$random() == $random()") is True
    assert evaluate("$millis() == $millis()") is True


def test_shuffle_is_stable_within_one_eval():
    row = {"arr": [1, 2, 3, 4, 5]}
    assert evaluate("$shuffle($.arr) == $shuffle($.arr)", row) is True


def test_same_row_replays_the_same_random_stream():
    row = {"arr": [1, 2, 3, 4, 5]}
    first = evaluate("$random()", row)
    second = evaluate("$random()", row)
    assert first == second  # 种子由行内容派生，同一行重跑同结果
    assert evaluate("$shuffle($.arr)", row) == evaluate("$shuffle($.arr)", row)


def test_different_rows_get_different_random_values():
    assert evaluate("$random()", {"n": 1}) != evaluate("$random()", {"n": 2})


# --- 注入时钟 / 随机源 ---------------------------------------------------


def test_injected_clock_fixes_now_and_millis():
    context = _StubContext(row={"a": 1}, clock=1_700_000_000_123)
    assert call_function("$millis", [], context) == 1_700_000_000_123
    assert call_function("$now", [], context) == "2023-11-14T22:13:20.123Z"
    assert call_function("$now", [], context) == "2023-11-14T22:13:20.123Z"


def test_clock_is_read_once_per_eval():
    clock = _Clock(1_000)
    context = _StubContext(clock=clock)
    assert call_function("$millis", [], context) == 1_000
    clock.milliseconds = 9_999
    assert call_function("$millis", [], context) == 1_000
    assert clock.calls == 1


def test_injected_random_source_is_used():
    seed = 11
    context = _StubContext(rng=random.Random(seed))
    assert call_function("$random", [], context) == random.Random(seed).random()


def test_injected_random_source_shuffles():
    seed = 7
    expected = [1, 2, 3, 4, 5]
    random.Random(seed).shuffle(expected)
    context = _StubContext(rng=random.Random(seed))
    assert call_function("$shuffle", [[1, 2, 3, 4, 5]], context) == expected
    assert call_function("$shuffle", [[1, 2, 3, 4, 5]], context) == expected  # 同快照幂等


def test_missing_clock_and_rng_fall_back_to_real_sources():
    context = _StubContext()
    assert call_function("$millis", [], context) > 0
    assert 0.0 <= call_function("$random", [], context) < 1.0
    assert sorted(call_function("$shuffle", [[1, 2, 3]], context)) == [1, 2, 3]


def test_without_context_each_call_is_fresh():
    first = call_function("$shuffle", [[1, 2, 3, 4, 5, 6, 7, 8]], None)
    assert sorted(first) == [1, 2, 3, 4, 5, 6, 7, 8]
    assert call_function("$millis", [], None) > 0


# --- 注册表 / 元数据 -----------------------------------------------------


def test_four_functions_are_registered_as_nondeterministic():
    for name in ("$now", "$millis", "$random", "$shuffle"):
        assert name in allowed_funcs()
        assert is_deterministic(name) is False
        assert function_of(name).deterministic is False


def test_other_functions_stay_deterministic_by_default():
    # `deterministic` 的默认值是 True，旧分册不受影响。
    for name in ("$uppercase", "$length", "$fromMillis", "$toMillis", "$distinct", "$floor"):
        assert is_deterministic(name) is True
    assert is_deterministic("$nope") is False  # 未注册无法确认，按不可确定处理


@pytest.mark.parametrize(
    "text",
    ["$now(1)", "$millis(1)", "$random(1)", "$shuffle()", "$shuffle([], [])"],
)
def test_nondeterministic_arity_errors_are_bad_expr(text):
    with pytest.raises(ExprError) as caught:
        evaluate(text)
    assert caught.value.kind == "bad_expr"


def test_shuffle_undefined_input_propagates_directly():
    assert call_function("$shuffle", [UNDEFINED], None) is UNDEFINED
    assert call_function("$shuffle", [None], None) is UNDEFINED
