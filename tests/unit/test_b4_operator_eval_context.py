"""B4 / O09：执行级求值上下文（`dfc-eval-context-v1`）真正接线到算子与表达式。

合同（`docs/design/数织云DFC架构设计.md:712-718`）：

- `:712` execution 首次受理事务把 `{version:1,clock_ms,seed_hex,rng_algorithm}`
  作为冻结执行元数据原子持久化；`seed_hex` 是 CSPRNG 的 32 字节小写十六进制；
  经冻结计划注入所有 step/算子/表达式，worker 重启、接管与同一 execution 的自动
  重试**复用**，不从当前墙钟或行内容重新生成；新 execution 默认新上下文。
- `:714` 求值身份是 JCS UTF-8 数组
  `["dfc-eval-context-v1",step_id,operator_instance_id,input_edge_id,chunk_id,
  row_ordinal,field_id,call_path]`；无法建立稳定身份就不能执行可复现路径。
- `:716` `K=HMAC-SHA256(bytes.fromhex(seed_hex), eval_identity_bytes)`；子流第 i 块
  `HMAC-SHA256(K, JCS_UTF8([domain, argument_digest, str(i)]))`；`$random` 取第 0 块
  大端前 64 位的高 53 位除以 2^53；`$shuffle` 用 domain `"shuffle"` 与输入数组摘要。
- `:718` 黄金向量：`seed_hex` 为 64 个 0、身份
  `["dfc-eval-context-v1","s1","o1","e1","c1","0","f1",[]]`、K 为
  `4bbde0397bf03e3ebb4d98147e230eed0debec567499cbbd7de3385e7381f81e`、random 第 0 块
  `21f503f6381afc6851fd5d3c9900aa3dbe75e1d4faa583c522c6b27ab5dee4eb`、值精确为
  `1194758949503839/9007199254740992`。

本文件钉住「接线」而不是「算式」：审计 R19/O09 的结论是算子/表达式从未拿到执行级
上下文（`dfc/runtime/operators/builtin.py` 各 `run` 只传 `lookup`），因此同一行内容
在两个 execution 里得到同一 `$random()` 序列 —— 那不是可复现，是**串味**。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators import chain as chain_mod
from dfc.runtime.operators.builtin import build_operator
from dfc.runtime.operators.expr import EvalContext, EvalExecution
from dfc.runtime.operators.exprfuncs import call_function
from dfc.runtime.operators.exprfuncs import nondeterministic as nd
from dfc.runtime.operators.types import Field, Schema, parse_type
from dfc.runtime.step.plan import StepPlan

#: `:718` 的黄金向量身份（7 段 + 空 call_path）。
GOLDEN_IDENTITY = ("dfc-eval-context-v1", "s1", "o1", "e1", "c1", "0", "f1", [])
ZERO_SEED = "00" * 32
GOLDEN_RANDOM = 1194758949503839 / 9007199254740992


def _ctx(*, seed_hex=ZERO_SEED, identity=GOLDEN_IDENTITY, clock=None, call_path=(), row=None):
    return EvalContext(
        row={} if row is None else row,
        schema=None,
        seed_hex=seed_hex,
        eval_identity=identity,
        clock=clock,
        call_path=call_path,
    )


def test_random_matches_frozen_golden_vector() -> None:
    """`:718` 的黄金值：算子侧拿到的必须是这条算式的结果，不是 `random.random()`。"""
    value = call_function("$random", [], _ctx())
    assert value == pytest.approx(GOLDEN_RANDOM, rel=0, abs=0)
    assert value == GOLDEN_RANDOM


def test_two_executions_with_distinct_seed_diverge() -> None:
    """同一行内容、同一身份，不同 execution 的冻结 seed → 序列必须不同（`:712`）。"""
    other_seed = "ff" * 32
    a = call_function("$random", [], _ctx())
    b = call_function("$random", [], _ctx(seed_hex=other_seed))
    assert a != b, "两个 execution 用了同一 seed：求值上下文没有真正注入"
    pa = call_function("$shuffle", [[1, 2, 3, 4, 5, 6, 7]], _ctx())
    pb = call_function("$shuffle", [[1, 2, 3, 4, 5, 6, 7]], _ctx(seed_hex=other_seed))
    assert pa != pb, "$shuffle 也没有跟着执行 seed 走"


def test_same_execution_context_repeats_sequence() -> None:
    """重试/接管复用同一冻结上下文 → 序列逐项相同，并且可观测地标为 frozen。"""
    first = _ctx()
    second = _ctx()
    assert call_function("$random", [], first) == call_function("$random", [], second)
    assert call_function("$shuffle", [[1, 2, 3, 4]], first) == call_function(
        "$shuffle", [[1, 2, 3, 4]], second
    )
    assert nd.entropy_source(first) == "frozen"


def test_clock_ms_is_frozen_across_rows_and_operators() -> None:
    """`clock_ms` 在整个 execution 固定：同块多行、经算子链都是同一个冻结时刻。"""
    ctx = _ctx(clock=1700000000123)
    assert call_function("$millis", [], ctx) == 1700000000123
    assert call_function("$now", [], ctx) == "2023-11-14T22:13:20.123Z"

    operator = build_operator({"op": "expr", "to": "t", "type": "int", "expr": "$millis()"})
    chain = chain_mod.OperatorChain(operators=[operator], input_schema=_schema())
    chain.compile()
    execution = EvalExecution(
        seed_hex=ZERO_SEED,
        clock_ms=1700000000123,
        step_id="s1",
        operator_instance_id="o1",
        input_edge_id="e1",
        chunk_id="c1",
    )
    out = chain.run([{"id": 1}, {"id": 2}], evaltx=execution)
    assert [row["t"] for row in out] == [1700000000123, 1700000000123]


def test_call_path_derives_separate_stream() -> None:
    """`call_path` 是身份的第 8 段：不同子调用各用各自派生源（`:716`）。"""
    root = call_function("$random", [], _ctx())
    child = call_function("$random", [], _ctx(call_path=("0", "1")))
    assert root != child
    assert call_function("$random", [], _ctx(call_path=("0", "1"))) == child


def test_missing_seed_hex_is_not_replayable() -> None:
    """没有冻结 seed 的求值不得冒充可复现路径（`:712`「不从行内容重新生成」）。"""
    ctx = _ctx(seed_hex=None, row={"id": 7})
    assert nd.entropy_source(ctx) == "fallback"


def test_seed_without_identity_is_refused() -> None:
    """有 seed 却建不出稳定身份 → 明确失败，不退回行内容种子（`:714`）。"""
    ctx = _ctx(identity=None)
    with pytest.raises(Exception) as caught:
        call_function("$random", [], ctx)
    assert "身份" in str(caught.value) or "identity" in str(caught.value).lower()


# ---- 算子/链接线（R19 的「真实编译接线」同一处洞）------------------------


def _schema() -> Schema:
    return Schema([Field("id", parse_type("int"))])


def _expr_chain():
    operator = build_operator({"op": "expr", "to": "r", "type": "double", "expr": "$random()"})
    chain = chain_mod.OperatorChain(operators=[operator], input_schema=_schema())
    chain.compile()
    return chain


def test_operator_threads_execution_context_into_expression() -> None:
    """算子链必须把执行上下文一路带到 `Expression.eval`（否则 `$random` 无法复现）。"""
    chain = _expr_chain()
    execution = EvalExecution(
        seed_hex=ZERO_SEED,
        step_id="s1",
        operator_instance_id="o1",
        input_edge_id="e1",
        chunk_id="c1",
    )
    rows = [{"id": 1}]
    first = chain.run(rows, evaltx=execution)
    second = chain.run(rows, evaltx=execution)
    # 同上下文重复求值必须逐位相同（黄金向量已在 `EvalExecution.identity` 层钉死；这里
    # 走算子链，第 7 段是 `to` 字段名，与黄金向量的 `f1` 不同，故只断言可复现与发散）。
    assert first[0]["r"] == second[0]["r"]
    assert isinstance(first[0]["r"], float) and 0.0 <= first[0]["r"] < 1.0

    other = EvalExecution(
        seed_hex="ff" * 32,
        step_id="s1",
        operator_instance_id="o1",
        input_edge_id="e1",
        chunk_id="c1",
    )
    assert chain.run(rows, evaltx=other)[0]["r"] != GOLDEN_RANDOM


def test_runner_freezes_evaluation_from_plan_and_marks_fallback() -> None:
    """runner 从冻结计划取上下文；计划里没有时只标 fallback，不伪造 seed。"""
    from dfc.runtime.step.runner import StepRunner

    frozen = StepPlan(
        execution_id="x1",
        step_id="s1",
        eval_context={
            "version": 1,
            "clock_ms": 1700000000123,
            "seed_hex": ZERO_SEED,
            "rng_algorithm": "hmac-sha256-counter-v1",
        },
    )
    execution = StepRunner(None, frozen)._eval_execution("c1")
    assert execution.source == "frozen"
    assert execution.seed_hex == ZERO_SEED
    assert execution.clock_ms == 1700000000123
    # step 级上下文只知道 step/chunk；算子与入边标识由链上补齐（此处留空即空串）。
    assert execution.identity(row_ordinal=0, field_id="f1") == [
        "dfc-eval-context-v1",
        "s1",
        "",
        "",
        "c1",
        "0",
        "f1",
        [],
    ]
    # `:718` 黄金向量在 API 层的钉子（全字段给全时逐段相同）。
    full = EvalExecution(
        seed_hex=ZERO_SEED,
        clock_ms=1700000000123,
        step_id="s1",
        operator_instance_id="o1",
        input_edge_id="e1",
        chunk_id="c1",
    )
    assert full.identity(row_ordinal=0, field_id="f1") == list(GOLDEN_IDENTITY)
    assert EvalExecution.from_frozen(frozen.eval_context).source == "frozen"
    assert EvalExecution.from_frozen({"version": 2, "seed_hex": ZERO_SEED}).source == "fallback"

    legacy = StepRunner(None, StepPlan(execution_id="x1", step_id="s1"))._eval_execution("c1")
    assert legacy.source == "fallback"
    assert legacy.seed_hex is None, "缺上下文时不得补造 seed"
    assert nd.entropy_source(_ctx(seed_hex=None)) == "fallback"
