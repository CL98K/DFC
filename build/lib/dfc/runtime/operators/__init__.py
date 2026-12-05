"""块内算子（架构设计 附录 C）与 DCG 冻结产物桥接。

对外只用两处入口：
- 单算子的编译/求值：`build_operator` / `Operator`；
- 按冻结产物执行一条 step：`dfc.runtime.operators.bridge.build_chain`。
"""

from __future__ import annotations

from dfc.runtime.operators.bridge import (
    FROZEN_FORMAT,
    REQUIRED_FINGERPRINTS,
    FrozenError,
    FrozenPackage,
    FrozenStep,
    build_chain,
    load_package,
    package_from_json,
)
from dfc.runtime.operators.builtin import (
    AGG_FUNCS,
    FORBIDDEN_KEYS,
    FORBIDDEN_OPS,
    KNOWN_OPS,
    OP_ALIASES,
    SHAPE_FILTER,
    SHAPE_MANY_TO_ONE,
    SHAPE_ONE_TO_MANY,
    SHAPE_ONE_TO_ONE,
    SHAPES,
    AggregateOp,
    CastOp,
    CleanseOp,
    ConstOp,
    DirectOp,
    ExpandOp,
    ExprOp,
    FilterOp,
    LookupOp,
    Operator,
    OperatorError,
    RenameOp,
    RouterOp,
    SelectOp,
    UnionOp,
    build_operator,
    merge_batches,
)
from dfc.runtime.operators.chain import OperatorChain, compile_chain
from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.types import (
    COMPATIBLE,
    PLATFORM_TYPES,
    Field,
    Schema,
    TypeSpec,
    TypeSpecError,
    cast_value,
    check_value,
    compatible,
    parse_type,
)

__all__ = [
    # 类型系统（C.4）
    "PLATFORM_TYPES",
    "COMPATIBLE",
    "TypeSpec",
    "TypeSpecError",
    "Field",
    "Schema",
    "parse_type",
    "compatible",
    "check_value",
    "cast_value",
    # 表达式（C.2.3）
    "Expression",
    "ExprError",
    "UNDEFINED",
    # 算子（C.2 / C.3）
    "Operator",
    "OperatorError",
    "AggregateOp",
    "CastOp",
    "CleanseOp",
    "ConstOp",
    "DirectOp",
    "ExpandOp",
    "ExprOp",
    "FilterOp",
    "LookupOp",
    "RenameOp",
    "RouterOp",
    "SelectOp",
    "UnionOp",
    "build_operator",
    "merge_batches",
    "KNOWN_OPS",
    "OP_ALIASES",
    "FORBIDDEN_OPS",
    "FORBIDDEN_KEYS",
    "AGG_FUNCS",
    "SHAPES",
    "SHAPE_ONE_TO_ONE",
    "SHAPE_FILTER",
    "SHAPE_ONE_TO_MANY",
    "SHAPE_MANY_TO_ONE",
    # 链
    "OperatorChain",
    "compile_chain",
    # 冻结产物桥接
    "FROZEN_FORMAT",
    "REQUIRED_FINGERPRINTS",
    "FrozenError",
    "FrozenPackage",
    "FrozenStep",
    "build_chain",
    "load_package",
    "package_from_json",
]