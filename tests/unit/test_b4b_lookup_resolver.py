"""B4：lookup 算子的维表解析器接线（R19）。

审查发现（`docs/impl/full-repository-audit-2026-12-06.md` §2 R19）：`runner.py:1251`
调 `compile_chain(plan.operators, plan.build_schema())` 只传两个位置参数，
`chain.py:106 compile_chain` 与 `OperatorChain` 都不接受解析器；而
`builtin.py:535 LookupOp.run` 在 `lookup is None` 时直接
`OperatorError("rejected", "lookup 需要注入维表解析器…")`。结果是：只要 step 里有
lookup 算子，运行期**必然**失败，无论上层有没有可用解析器——能力存在但没有接线。

合同（lead m01365）：lookup 只在「准备完成且解析器存在」时执行；解析器缺失时**明确
失败**（不得静默当空结果），且必须与「命中 0 行」区分开。三个用例分别覆盖：
1. `compile_chain(..., lookup=resolver)` 把解析器带进链（当前 TypeError）；
2. `OperatorChain(..., lookup=resolver)` 自己持有解析器，`run` 无需再传；
3. `StepRunner` 把 `lookup_resolver` 接到算子链上；没有解析器时在开跑前给出
   指向「未注入解析器」的明确错误（而不是跑一半按空维表补 NULL）。
"""

from __future__ import annotations

from typing import Any

import pytest

from dfc.common import rowschema
from dfc.runtime.operators.builtin import OperatorError
from dfc.runtime.operators.chain import OperatorChain, compile_chain
from dfc.runtime.operators.types import Schema
from dfc.runtime.step.plan import ChunkLimits, StepPlan, TransformPlan
from dfc.runtime.step.runner import StepRunner

_LOOKUP_SPEC: dict[str, Any] = {
    "op": "lookup",
    "base": "dim_customer",
    "table": "customer",
    "key": "customer_id",
    "column": "region",
    "to": "region",
    "type": "string",
}

_FIELDS = [
    {"name": "customer_id", "type": "int"},
    {"name": "amount", "type": "int"},
]


def _schema() -> Schema:
    return Schema.from_json([dict(item) for item in _FIELDS])


def _rows() -> list[dict[str, Any]]:
    return [
        {"customer_id": 1, "amount": 10},
        {"customer_id": 2, "amount": 20},
    ]


def _resolver(*, empty: bool = False) -> Any:
    """内存维表解析器：`(base, table, key) -> [row]`，与 `LookupOp.run` 的调用约定一致。"""
    table = {} if empty else {1: {"region": "east"}, 2: {"region": "west"}}

    def lookup(base: str, name: str, key: Any) -> list[dict[str, Any]]:
        assert (base, name) == ("dim_customer", "customer")
        hit = table.get(key)
        return [hit] if hit else []

    return lookup


# ---- 1. compile_chain 接解析器 ----------------------------------------- #
def test_compile_chain_accepts_lookup_resolver() -> None:
    """`compile_chain` 必须能把解析器带进链，否则 lookup step 永远跑不起来（R19）。"""
    chain = compile_chain([_LOOKUP_SPEC], _schema(), lookup=_resolver())
    assert chain.lookup is not None, "compile_chain 丢弃了 lookup 解析器（R19）"
    out = chain.run(_rows())
    assert [row["region"] for row in out] == ["east", "west"]


def test_compile_chain_without_resolver_is_explicit_failure() -> None:
    """没有解析器时必须明确拒绝，且错误文本指向「未注入解析器」（不是空结果）。"""
    chain = compile_chain([_LOOKUP_SPEC], _schema())
    assert chain.requires_lookup is True
    with pytest.raises(OperatorError) as caught:
        chain.run(_rows())
    assert caught.value.kind == "rejected"
    assert "解析器" in str(caught.value)


# ---- 2. OperatorChain 自带解析器 --------------------------------------- #
def test_operator_chain_holds_resolver_for_run() -> None:
    """链自己持有解析器时，`run` 不必每次传（StepRunner 就是这种用法）。"""
    chain = compile_chain([_LOOKUP_SPEC], _schema(), lookup=_resolver())
    built = OperatorChain(
        operators=list(chain.operators), input_schema=_schema(), lookup=_resolver()
    )
    built.compile()
    out = built.run(_rows())
    assert [row["region"] for row in out] == ["east", "west"]
    # 命中 0 行是合法结果（补 NULL），不能被当成「解析器缺失」
    empty = OperatorChain(
        operators=list(compile_chain([_LOOKUP_SPEC], _schema()).operators),
        input_schema=_schema(),
        lookup=_resolver(empty=True),
    )
    empty.compile()
    assert [row["region"] for row in empty.run(_rows())] == [None, None]


# ---- 3. StepRunner 接线 ------------------------------------------------ #
class _StubDb:
    """`StepRunner` 构造与链编译不碰库。"""


def _plan(operators: list[dict[str, Any]] | None = None) -> StepPlan:
    return StepPlan(
        execution_id="exec-b4-r19",
        step_id="step-lookup",
        transform=TransformPlan(
            execution_id="exec-b4-r19",
            step_id="step-lookup",
            operators=list(operators if operators is not None else [_LOOKUP_SPEC]),
            input_schema={"fields": [dict(item) for item in _FIELDS]},
        ),
        use_bus=False,
    )


def test_step_runner_wires_lookup_resolver_into_chain() -> None:
    """`StepRunner.lookup_resolver` 必须落到算子链上（R19 的调用链接线）。"""
    resolver = _resolver()
    runner = StepRunner(
        _StubDb(), _plan(), limits=ChunkLimits(), lookup_resolver=resolver
    )
    chain = runner._compile_chain()
    assert chain.lookup is resolver
    out = chain.run(_rows())
    assert [row["region"] for row in out] == ["east", "west"]


def test_step_runner_without_resolver_fails_before_running() -> None:
    """声明了 lookup 却没给解析器：开跑前就明确失败（不得按空维表静默补 NULL）。"""
    runner = StepRunner(_StubDb(), _plan(), limits=ChunkLimits())
    with pytest.raises(OperatorError) as caught:
        runner._compile_chain()
    assert caught.value.kind == "rejected"
    assert "lookup" in str(caught.value)
    assert "解析器" in str(caught.value)


def test_step_runner_compiles_chain_without_lookup_operator() -> None:
    """没有 lookup 算子的 step 不受影响（不能因为多了个必填参数就拒跑）。"""
    runner = StepRunner(
        _StubDb(),
        _plan([{"op": "filter", "expr": "$.amount > 10"}]),
        limits=ChunkLimits(),
    )
    chain = runner._compile_chain()
    assert chain.requires_lookup is False
    out = chain.run(_rows())
    assert out == [{"customer_id": 2, "amount": 20}]
