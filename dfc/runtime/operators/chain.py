"""算子链：把一串算子定义编译成「一块进、一块出」的求值链。

为什么单独一层：单个算子只关心自己那一步，而 C.1.1 的组合规则是**链级别**的
（`filter`/`expand` 各最多 1 个、`aggregate` 不能与它们同 step）。把这些规则放在
链上，编译期一次性拒掉，运行期就只剩机械求值。
"""

from __future__ import annotations

from dataclasses import dataclass, field as dc_field
from typing import Any, Callable, Iterable, Sequence

from dfc.runtime.operators.builtin import (
    SHAPE_FILTER,
    SHAPE_MANY_TO_ONE,
    SHAPE_ONE_TO_MANY,
    Operator,
    OperatorError,
    build_operator,
    merge_batches,
)
from dfc.runtime.operators.types import Field, Schema, TypeSpecError, decode_row, parse_type


@dataclass
class OperatorChain:
    """一条链 = 输入虚拟表 + N 个算子。`compile()` 幂等。"""

    operators: list[Operator]
    input_schema: Schema
    output_schema: Schema | None = None
    branch_schemas: dict[str, Schema] = dc_field(default_factory=dict)
    #: 维表解析器（`lookup` 算子用，签名 `(base, table, key) -> [row]`）。算子本身
    #: 不做 IO（C.2.4.3：块内算子必须纯函数），所以解析器由调用方注入；链持有它只是
    #: 为了「一次注入、整链复用」——否则 `StepRunner` 得逐个算子传，而 `run` 只认一个。
    lookup: Callable[..., Any] | None = None

    # ---- 编译 -------------------------------------------------------
    def compile(self) -> Schema:
        schema = self.input_schema
        filters = 0
        expands = 0
        aggregates = 0
        for operator in self.operators:
            if operator.op == "filter":
                filters += 1
            elif operator.op == "expand":
                expands += 1
            elif operator.op == "aggregate":
                aggregates += 1
            schema = operator.compile(schema)
        # C.1.1 组合规则：filter/expand 各最多 1 个；aggregate 必须独占（要 shape=dict）。
        if filters > 1:
            raise OperatorError("spec_invalid", f"同一 step 最多 1 个 filter，实际 {filters} 个（C.1.1）")
        if expands > 1:
            raise OperatorError("spec_invalid", f"同一 step 最多 1 个 expand，实际 {expands} 个（C.1.1）")
        if aggregates and (filters or expands):
            raise OperatorError(
                "rejected", "aggregate 不能与 filter/expand 同 step（C.1.1：聚合 step 要求 shape=dict）"
            )
        self.output_schema = schema
        return schema

    @property
    def requires_lookup(self) -> bool:
        """链里是否有 `lookup` 算子（决定「必须注入解析器」的失败提前到编译期）。"""
        return any(operator.op == "lookup" for operator in self.operators)

    # ---- 运行 -------------------------------------------------------
    def run(
        self,
        rows: list[dict[str, Any]],
        *,
        lookup: Callable[..., Any] | None = None,
        schema: Schema | None = None,
        evaltx: Any = None,
    ) -> list[dict[str, Any]]:
        if self.output_schema is None:
            raise OperatorError("spec_invalid", "算子链还没 compile，不能 run")
        # 冻结块里是规范表示（decimal/date 记成字符串）：算子看到的值必须是声明类型。
        # 只做「还原」，不做 C.4.4 的隐式加宽（见 `types.decode_value`）。
        # 调用方显式传的优先；否则用链自己持有的解析器（`compile_chain(lookup=…)`
        # 注入这一处，`StepRunner` 才不用每个块都传）。两者都没有时，`LookupOp.run`
        # 会以 `rejected` 明确失败——不能把「没有解析器」当成「维表为空」。
        resolver = lookup if lookup is not None else self.lookup
        current_schema = schema or self.input_schema
        current = [decode_row(row, current_schema) for row in rows] if rows else rows
        for position, operator in enumerate(self.operators):
            # O09: 执行上下文逐算子补实例标识；没有时传 None。
            operator_evaltx = (
                evaltx.with_operator(str(getattr(operator, "instance_id", "") or position))
                if evaltx is not None
                else None
            )
            current = operator.run(
                current, current_schema, lookup=resolver, evaltx=operator_evaltx
            )
            current_schema = operator.output_schema or current_schema
        return current

    # ---- 观察 -------------------------------------------------------
    @property
    def shape(self) -> str:
        """链的行数效果：以最「放大/收缩」的那个算子为准（用于上下游对账）。"""
        order = {"many_to_one": 3, "one_to_many": 2, "filter": 1, "one_to_one": 0}
        shape = "one_to_one"
        for operator in self.operators:
            if order.get(operator.shape, 0) > order.get(shape, 0):
                shape = operator.shape
        return shape

    def branch_hits(self) -> dict[str, int]:
        """router 的分支命中统计（灰度按 label 对账，见 C.3）。"""
        hits: dict[str, int] = {}
        for operator in self.operators:
            hits.update(getattr(operator, "branch_hits", {}) or {})
        return hits

    def describe(self) -> dict[str, Any]:
        return {
            "input_schema": self.input_schema.to_json(),
            "output_schema": self.output_schema.to_json() if self.output_schema else None,
            "shape": self.shape,
            "operators": [operator.describe() for operator in self.operators],
        }


def compile_chain(
    specs: Sequence[dict[str, Any]],
    input_schema: Schema,
    *,
    lookup: Callable[..., Any] | None = None,
) -> OperatorChain:
    """按定义顺序造算子并编译；任何一个定义非法都在这里失败。

    `lookup` 是注入给 `lookup` 算子的维表解析器（R19：调用链原来只传两个位置参数，
    解析器根本没有入口，导致带 lookup 的 step 必然 `rejected`）。
    """
    operators = [build_operator(spec) for spec in specs]
    chain = OperatorChain(operators=list(operators), input_schema=input_schema, lookup=lookup)
    chain.compile()
    return chain


def run_chain_batches(
    chain: OperatorChain,
    batches: Iterable[list[dict[str, Any]]],
    *,
    lookup: Callable[..., Any] | None = None,
) -> list[dict[str, Any]]:
    """union 用：把多个入边块合并后再走链尾。

    这里**只做块内合并**，不做跨块聚合——跨块语义属于 sink/资源层，C.5 禁止算子做。
    """
    combined = merge_batches(batches, chain.input_schema)
    return chain.run(combined, lookup=lookup if lookup is not None else chain.lookup)


__all__ = [
    "OperatorChain",
    "compile_chain",
    "run_chain_batches",
    "Field",
    "Schema",
    "parse_type",
    "TypeSpecError",
    "OperatorError",
    "SHAPE_FILTER",
    "SHAPE_ONE_TO_MANY",
    "SHAPE_MANY_TO_ONE",
]