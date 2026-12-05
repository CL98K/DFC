"""DCG 表达式函数注册表（架构设计 附录 C：64 个表达式函数）。

为什么要有这一层：`:4839` 说明当前执行器只接了 13 个算子 + 6 个简化函数，
`:4762-4833` 的 64 行函数表没有落地。表里的函数名自带 `$` 前缀（`$split`、
`$uppercase`…），与早期的简化函数（`len`、`upper`…）是两个不同的名字空间，
必须能同时在白名单里存在，所以注册表的键就是表里的原始名字。

依赖方向：本包**不** import `dfc.runtime.operators.expr`，否则 expr → exprfuncs →
expr 成环。`UNDEFINED` / `ExprError` 由 `expr.py` 在模块末尾调用 `bind_runtime()`
注入；独立使用本包（不经过 expr.py）时由 `undefined()` / `error_type()` 延迟导入
回落，两者拿到的是同一个哨兵实例（测试会 `is` 断言）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

__all__ = [
    "FunctionSpec",
    "FUNCTIONS",
    "register",
    "function_of",
    "allowed_funcs",
    "is_deterministic",
    "call_function",
    "bind_runtime",
    "undefined",
    "error_type",
    "LOOKUP_ARITY",
    "LOOKUP_ARITY_MESSAGE",
    "check_lookup_arity",
]


@dataclass(frozen=True)
class FunctionSpec:
    """一个表达式函数的合同。

    - `min_args`/`max_args`：实参个数区间，`max_args=None` 表示不限；
    - `call(args, ctx)`：`args` 是已求值的实参列表（`undefined_policy="receive"`
      时可能含 `UNDEFINED`），`ctx` 是 `EvalContext`（可为 `None`）；
    - `undefined_policy`：`"propagate"` 表示任一实参是 `UNDEFINED` 就整体返回
      `UNDEFINED`（表里「含 U → U」的行）；`"receive"` 表示把 `UNDEFINED` 原样
      交给实现（表里「U 当空串 / 当省略」的行）；
    - `deterministic`：同样入参是否恒得同样结果。表 `:4830-4833` 的 4 个 C 类
      函数（`$now`/`$millis`/`$random`/`$shuffle`）为 `False`，其余一律 `True`
      （含全部旧函数，默认值即旧行为）。这是给「编译期常量折叠 / 公共子表达式
      消除」用的判据：`False` 的函数**不得**在编译期求值、不得被共享。
    """

    name: str
    min_args: int
    max_args: int | None
    call: Callable[[list[Any], Any], Any]
    undefined_policy: str = "propagate"  # "propagate" | "receive"
    doc: str = ""
    deterministic: bool = True


FUNCTIONS: dict[str, FunctionSpec] = {}
#: 大小写不敏感索引：表里写 `$encodeUrlComponent`，表达式里大小写与否都该认。
_INDEX: dict[str, FunctionSpec] = {}

#: `expr.py` 注入的运行时对象（哨兵 + 错误类），保证全链同一个 `UNDEFINED`。
_RUNTIME: dict[str, Any] = {"undefined": None, "error": None}


def bind_runtime(undefined: Any, error: type[Exception]) -> None:
    """由 `dfc.runtime.operators.expr` 在模块末尾调用（见该文件末尾）。"""
    _RUNTIME["undefined"] = undefined
    _RUNTIME["error"] = error


def _load_runtime() -> None:
    # 延迟导入：本包被单独 import（不经 expr.py）时回落到同一份定义。
    from dfc.runtime.operators.expr import UNDEFINED, ExprError

    bind_runtime(UNDEFINED, ExprError)


def undefined() -> Any:
    """返回全链唯一的 `UNDEFINED` 哨兵。"""
    if _RUNTIME["undefined"] is None:
        _load_runtime()
    return _RUNTIME["undefined"]


def error_type() -> type[Exception]:
    """返回 `ExprError` 类（延迟导入，避免循环）。"""
    if _RUNTIME["error"] is None:
        _load_runtime()
    return _RUNTIME["error"]


def register(spec: FunctionSpec) -> None:
    """注册一个函数。重名直接报错：静默覆盖会让两个成员的实现互相顶掉。"""
    if spec.undefined_policy not in ("propagate", "receive"):
        raise ValueError(f"{spec.name}: undefined_policy 只能是 propagate/receive")
    if spec.name in FUNCTIONS:
        raise ValueError(f"{spec.name}: 重复注册")
    FUNCTIONS[spec.name] = spec
    _INDEX[spec.name.lower()] = spec


def function_of(name: str) -> FunctionSpec | None:
    """按名字（大小写不敏感）取合同；未注册返回 `None`。"""
    if not isinstance(name, str):
        return None
    spec = FUNCTIONS.get(name)
    if spec is not None:
        return spec
    return _INDEX.get(name.lower())


def allowed_funcs() -> tuple[str, ...]:
    """白名单（注册顺序）。`expr.py` 的 `ALLOWED_FUNCS` 由此派生。"""
    return tuple(FUNCTIONS)


def is_deterministic(name: str) -> bool:
    """该函数是否「同样入参恒得同样结果」。

    未注册的名字返回 `False`：调用方（常量折叠、公共子表达式消除、证据摘要）
    不能确认它的确定性，按「不可确定」处理是安全方向。表 `:4830-4833` 的 4 个
    C 类函数返回 `False`，其余（含全部旧函数）返回 `True`。
    """
    spec = function_of(name)
    return spec is not None and spec.deterministic


def _arity_message(name: str, spec: FunctionSpec) -> str:
    if spec.max_args is None:
        return f"{name}() 至少需要 {spec.min_args} 个参数"
    if spec.min_args == spec.max_args:
        return f"{name}() 需要 {spec.min_args} 个参数"
    return f"{name}() 需要 {spec.min_args}-{spec.max_args} 个参数"


def call_function(name: str, args: list[Any], ctx: Any = None) -> Any:
    """按注册表调用函数。

    顺序是「未注册 → rejected」「实参含 U 且 propagate → U」「个数 → bad_expr」
    「交给实现」。U 检查排在个数检查之前，是为了让 `len($.missing, 1)` 这类
    历史写法与接入前一样返回 `UNDEFINED` 而不是 `bad_expr`（旧实现的顺序）。
    """
    spec = function_of(name)
    if spec is None:
        raise error_type()("rejected", f"表达式里禁止调用 {name}（C.5：自定义函数）")
    values = list(args)
    if spec.undefined_policy == "propagate":
        sentinel = undefined()
        for value in values:
            if value is sentinel:
                return sentinel
    count = len(values)
    if count < spec.min_args or (spec.max_args is not None and count > spec.max_args):
        raise error_type()("bad_expr", _arity_message(name, spec))
    return spec.call(values, ctx)


# 内建实现随包导入，导入即注册（顺序即 allowed_funcs() 的顺序）。
from . import legacy as _legacy  # noqa: E402,F401  isort:skip
from . import strings as _strings  # noqa: E402,F401  isort:skip

# `$lookup` 的固定三参合同要能被解析期引用（expr.py 编译期自检），所以显式再导出：
# 报告链路的 `noqa` 只为让导入顺序保持「注册表 → 分册」，不是漏用。
from .legacy import LOOKUP_ARITY, LOOKUP_ARITY_MESSAGE, check_lookup_arity  # noqa: E402,F401

# 其它成员的分册（numbers / collections / temporal / nondeterministic）就位即自动注册，
# 这样各人只写自己的文件，不需要并发改本文件的 import 列表。
import importlib as _importlib  # noqa: E402

for _module in ("numbers", "collections", "temporal", "nondeterministic"):
    try:
        _importlib.import_module(f"{__name__}.{_module}")
    except ModuleNotFoundError as _exc:  # pragma: no cover - 分册尚未落地时
        if _exc.name != f"{__name__}.{_module}":
            raise
