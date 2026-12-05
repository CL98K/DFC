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


#: `$lookup` 的冻结参数个数（接口契约 `:999`、附录 C `:5338`）。
LOOKUP_ARITY = 3
LOOKUP_ARITY_MESSAGE = (
    "$lookup 固定三个参数（left_key, right_table, right_key），"
    "不接受第 4—6 参整行扩展（C.2.4.3）；整行/策略是画布 lookup 的独立配置"
)


def check_lookup_arity(count: int) -> None:
    """`$lookup` 必须恰为 3 参；多一个少一个都是 `bad_expr`。

    解析期（`expr.parse_call_args`）与求值期共用这一处判定，避免两条路径各自
    维护文案与边界：表达式层不接受 `column/mode/strategy/predicate` 这类
    「第 4—6 参」扩展，画布的 one/first/all、整行与命中标志另按
    `builtin.LOOKUP_CAPABILITIES` 门禁（设计 `:999`、`:5338`）。
    """
    if count != LOOKUP_ARITY:
        raise error_type()("bad_expr", LOOKUP_ARITY_MESSAGE)


def _legacy_lookup(args: list[Any], ctx: Any) -> Any:
    error = error_type()
    if ctx is None or getattr(ctx, "lookup", None) is None:
        raise error("rejected", "$lookup 需要 lookup 解析器，本链未提供")
    check_lookup_arity(len(args))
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
        # 个数校验留在实现里（`check_lookup_arity`）：走注册表区间校验会变成
        # `$lookup() 需要 3 个参数`，丢掉了「不接受第 4—6 参整行扩展」的说明。
        min_args=0,
        max_args=None,
        call=_legacy_lookup,
        undefined_policy="receive",
        doc="维表取值：$lookup(base, table, key)，由调用方注入 lookup 回调。",
    )
)
