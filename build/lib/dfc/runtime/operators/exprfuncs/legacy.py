"""接入前的 6 个简化函数（`:4839` / `:4859-4868`）。

它们的行为、错误 `kind` 与文案必须与接入前**逐字节一致**，所以：
参数个数与类型校验留在实现内部（而不是靠 `min_args`/`max_args`），
这样 `len(1, 2)` 仍然报 `len() 只接受一个参数`；
`UNDEFINED` 传播交给注册表的 `propagate` 策略，与旧实现「先算实参、有 U 就返回 U、
再校验个数」的顺序一致。
"""

from __future__ import annotations

from typing import Any

from . import FunctionSpec, error_type, register


def _legacy_len(args: list[Any], ctx: Any) -> Any:
    if len(args) != 1:
        raise error_type()("bad_expr", "len() 只接受一个参数")
    return len(args[0])


def _legacy_abs(args: list[Any], ctx: Any) -> Any:
    if len(args) != 1:
        raise error_type()("bad_expr", "abs() 只接受一个参数")
    return abs(args[0])


def _legacy_string(name: str, transform: Any) -> Any:
    def call(args: list[Any], ctx: Any) -> Any:
        if len(args) != 1:
            raise error_type()("bad_expr", f"{name}() 只接受一个参数")
        value = args[0]
        if value is None:
            return None
        if not isinstance(value, str):
            raise error_type()("bad_expr", f"{name}() 只接受字符串")
        return transform(value)

    return call


def _legacy_lookup(args: list[Any], ctx: Any) -> Any:
    error = error_type()
    if ctx is None or getattr(ctx, "lookup", None) is None:
        raise error("rejected", "$lookup 需要 lookup 解析器，本链未提供")
    if len(args) != 3:
        raise error("bad_expr", "$lookup(base, table, key) 需要三个参数")
    return ctx.lookup(args[0], args[1], args[2])


# max_args=None：个数校验在实现里，文案才能与接入前一致（见模块 docstring）。
register(
    FunctionSpec(
        name="len",
        min_args=0,
        max_args=None,
        call=_legacy_len,
        doc="简化版长度：len(x)；类型错误照旧抛 TypeError（C.2.3 未规范化）。",
    )
)
register(
    FunctionSpec(
        name="abs",
        min_args=0,
        max_args=None,
        call=_legacy_abs,
        doc="简化版绝对值：abs(x)；类型错误照旧抛 TypeError。",
    )
)
register(
    FunctionSpec(
        name="upper",
        min_args=0,
        max_args=None,
        call=_legacy_string("upper", str.upper),
        doc="简化版大写：None → None，非 str → bad_expr。",
    )
)
register(
    FunctionSpec(
        name="lower",
        min_args=0,
        max_args=None,
        call=_legacy_string("lower", str.lower),
        doc="简化版小写：None → None，非 str → bad_expr。",
    )
)
register(
    FunctionSpec(
        name="trim",
        min_args=0,
        max_args=None,
        call=_legacy_string("trim", str.strip),
        doc="简化版去首尾空白（不折叠连续空白）；None → None，非 str → bad_expr。",
    )
)
register(
    FunctionSpec(
        name="$lookup",
        # 个数校验留在实现里：旧文案是 `$lookup(base, table, key) 需要三个参数`，
        # 走注册表区间校验会变成 `$lookup() 需要 3 个参数`。
        min_args=0,
        max_args=None,
        call=_legacy_lookup,
        undefined_policy="receive",
        doc="维表取值：$lookup(base, table, key)，由调用方注入 lookup 回调。",
    )
)
