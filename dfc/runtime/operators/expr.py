"""块内表达式求值（架构设计 附录 C.2.3 / C.3）。

不用 `eval`，理由写在这里以免以后有人「优化」掉：

1. C.5 拒绝清单要求「正则字面量 / 算子内循环 / 递归 / 全局排序」在**冻结期**就报错，
   `eval` 做不到静态拒绝；
2. 表达式会被存进 `dfc_model_node.spec_json` 并跨进程执行，`eval` 等于把模型草稿
   当成任意代码执行；
3. 平台只需要「取字段 / 比较 / 布尔 / 四则 / in / is null」这些语义（C.2.3），
   写一个受限文法的递归下降解析器足够，且错误信息可以指到具体 token。

路径写 `$.field`（C.2.3 明确 `$field` 是错的），支持 `$.a.b` 与 `$.list[0]`。
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable

#: 取不到值但**不该让 step 失败**的语义（C.2.5：undefined 视为假）。
class _Undefined:
    __slots__ = ()

    def __repr__(self) -> str:  # pragma: no cover - 仅调试
        return "UNDEFINED"

    def __bool__(self) -> bool:
        return False


UNDEFINED = _Undefined()

#: C.5 拒绝清单里和表达式相关的关键字。命中即「写法被禁止」，不是语法错。
REJECTED_KEYWORDS = frozenset(
    {"for", "while", "lambda", "def", "class", "import", "yield", "await", "async", "global", "eval", "exec"}
)
#: 全局/跨块语义的关键字：块内算子无法保证语义，必须拒（C.5）。
REJECTED_PHRASES = ("order by", "group by", "distinct", "sorted", "sort(")
#: C.5 禁写词按 **token 词边界** 匹配，不做整串子串扫描：`$distinct` 是 C.1.2 表里的函数、
#: `$.sorted_at` 是普通字段名、`'sorted by me'` 是字符串值，都不是 SQL 的 `distinct`/`order by`。
_REJECT_WORDS = {"distinct": "distinct", "sorted": "sorted", "sort": "sort("}
_REJECT_PAIRS = {("order", "by"): "order by", ("group", "by"): "group by"}
class ExprError(ValueError):
    """表达式错误。`kind` 区分「写法被禁」与「引用错」与「语法错」。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"[{kind}] {message}")
        self.kind = kind
        self.message = message


#: 注册表放在 `UNDEFINED` / `ExprError` 之后导入：`exprfuncs` 的分册（numbers /
#: collections / temporal）可能在导入期反向 `from ..expr import UNDEFINED`，
#: 这时本模块已具备这两个名字，成环也不会失败。
from dfc.runtime.operators.exprfuncs import (  # noqa: E402
    allowed_funcs,
    bind_runtime as _bind_exprfuncs,
    call_function,
    check_lookup_arity,
    function_of,
)

#: 内建函数白名单之外的调用一律拒绝（自定义函数 ≡ 自定义算子，C.5）。
#: 白名单由 `exprfuncs` 注册表派生（DCG 64 函数按分册注册，见附录 C `:4762-4833`）。
ALLOWED_FUNCS = allowed_funcs()


# ---- 词法 ---------------------------------------------------------------
@dataclass(frozen=True)
class Token:
    kind: str  # path / number / string / name / op / punct
    text: str
    pos: int


_PUNCT = {
    "(": "(",
    ")": ")",
    "[": "[",
    "]": "]",
    "{": "{",
    "}": "}",
    ",": ",",
    ".": ".",
}
_TWO_CHAR_OPS = ("==", "!=", "<=", ">=")
_ONE_CHAR_OPS = ("<", ">", "+", "-", "*", "/", "%")

#: 函数字面量允许声明的参数名（`function($v) { ... }`；B6 语法只认这四个）。
FUNC_PARAMS = ("v", "i", "a", "b")
#: 函数字面量嵌套深度上限；超过即 `bad_expr`，避免递归求值把栈打穿。
MAX_FUNC_DEPTH = 8

#: 高阶函数要求「函数字面量」的实参位置（0 基）。表 :4854 规定 B 类回调必须写字面量，
#: 否则编译拒绝，所以这里在解析期就查，不留给求值期。`$reduce` 的第 3 参是初值，
#: `$sort`/`$single` 的回调可省略（省略时位置不存在，自然跳过）。
CALLBACK_ARGS: dict[str, tuple[int, ...]] = {
    "$map": (1,),
    "$filter": (1,),
    "$reduce": (1,),
    "$each": (1,),
    "$sift": (1,),
    "$sort": (1,),
    "$single": (1,),
}


#: 只接受编译期字面量的实参位置（0 基下标）。`$match` 的模式必须落到这里：
#: 平台合同「不接受运行期字符串构造正则」（架构设计 §C.1.2 :5279/:5587），而文法本身
#: 又拒绝 `r"..."` 正则字面量（`_reject_scan`），所以模式只能写成字符串字面量；字段
#: 引用、字符串拼接、函数结果都在冻结期报错，绝不留到运行期 `re.compile` 才发现。
LITERAL_ARGS: dict[str, tuple[int, ...]] = {
    "$match": (1,),
}


def _reject_scan(tokens: list[Token]) -> list[Token]:
    """词法之后再扫 C.5 禁写词：只认裸标识符，`$fn(...)` 与字符串字面量不参与。"""
    previous: str | None = None
    for token in tokens:
        if token.kind != "name":
            previous = None
            continue
        low = token.text.lower()
        if low in _REJECT_WORDS:
            raise ExprError("rejected", f"块内算子不支持 {_REJECT_WORDS[low]!r}（C.5 拒绝清单）")
        if previous is not None:
            phrase = _REJECT_PAIRS.get((previous, low))
            if phrase is not None:
                raise ExprError("rejected", f"块内算子不支持 {phrase!r}（C.5 拒绝清单）")
        previous = low
    return tokens


def _in_function_params(text: str, index: int) -> bool:
    """`index` 处的 `$name` 是否落在 `function(` 的形参列表里。

    `tokenize` 是无状态的顺序扫描，认不出「形参」这种上下文，只能回扫：从当前位置
    往左找到最近的未配对 `(`，再看它前面是不是 `function`。这样 `function($z)` 能交给
    解析器报「形参名非法」，而 `len($s)` 这类错写法仍按 C.2.3 在词法层就拒。
    """
    depth = 0
    position = index - 1
    while position >= 0:
        char = text[position]
        if char == ")":
            depth += 1
        elif char == "{" and depth == 0:
            # 已越过字面量的 body 边界：body 里的 `$name` 不是形参。
            return False
        elif char == "(":
            if depth == 0:
                head = text[:position].rstrip()
                if not head.endswith("function"):
                    return False
                # `myfunction(` 不算：`function` 前面不能再接标识符字符。
                before = head[-9] if len(head) > 8 else ""
                return not (before.isalnum() or before in "_$")
            depth -= 1
        position -= 1
    return False


def tokenize(text: str) -> list[Token]:
    """把表达式切成 token。遇到 C.5 禁写的记号**立刻**报 `rejected`。"""
    tokens: list[Token] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "$":
            j = i + 1
            # 文档要求字段引用写 `$.field`，`$field` 是错误写法（C.2.3）；
            # 唯一的例外是函数调用 `$lookup(`，它没有点号。
            dotted = j < n and text[j] == "."
            if dotted:
                j += 1
            k = j
            while k < n and (text[k].isalnum() or text[k] == "_"):
                k += 1
            name = text[j:k]
            if not name:
                raise ExprError("bad_expr", f"位置 {i}：`$` 后面必须跟字段名（应为 $.field）")
            if not dotted and text[k:k + 1] != "(":
                # 唯一例外：函数字面量的形参（`function($v, $i)`）。这里只放行「看起来像
                # 形参列表」的位置，名字是否合法留给解析器报更准确的错。
                boundary = text[k:k + 1]
                param_like = (
                    boundary in ("", ",", ")", "}", "{", ".") or boundary.isspace()
                ) and (name in FUNC_PARAMS or _in_function_params(text, i))
                if not param_like:
                    raise ExprError("bad_expr", f"位置 {i}：字段引用要写 $.{name}，不是 ${name}（C.2.3）")
            follower = text[k:k + 1]
            if follower not in ("", ".", "[", "]", "(", ",", ")", "}", "{") and not follower.isspace():
                raise ExprError("bad_expr", f"位置 {i}：路径写法不合法 ${name!r}")
            tokens.append(Token("dollar", "$" + name, i))
            i = k
            continue
        if ch == "'" or ch == '"':
            j = i + 1
            buf = []
            while j < n:
                if text[j] == "\\" and j + 1 < n:
                    buf.append(text[j + 1])
                    j += 2
                    continue
                if text[j] == ch:
                    break
                buf.append(text[j])
                j += 1
            if j >= n:
                raise ExprError("bad_expr", f"位置 {i}：字符串没有闭合")
            tokens.append(Token("string", "".join(buf), i))
            i = j + 1
            continue
        if ch.isdigit():
            j = i
            while j < n and (text[j].isdigit() or text[j] == "."):
                j += 1
            tokens.append(Token("number", text[i:j], i))
            i = j
            continue
        if ch.isalpha() or ch == "_":
            j = i
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            word = text[i:j]
            low = word.lower()
            if low in REJECTED_KEYWORDS:
                raise ExprError("rejected", f"表达式里禁止 {word!r}（C.5 拒绝清单）")
            # r"..." / r'...' 是正则字面量写法之一，必须拒（C.5）。
            if low == "r" and j < n and text[j] in "'\"":
                raise ExprError("rejected", "表达式里禁止正则字面量（C.5 拒绝清单）")
            tokens.append(Token("name", word, i))
            i = j
            continue
        pair = text[i:i + 2]
        if pair in _TWO_CHAR_OPS:
            tokens.append(Token("op", pair, i))
            i += 2
            continue
        if ch in _ONE_CHAR_OPS:
            tokens.append(Token("op", ch, i))
            i += 1
            continue
        if ch in _PUNCT:
            tokens.append(Token("punct", ch, i))
            i += 1
            continue
        if ch == "=":
            raise ExprError("bad_expr", f"位置 {i}：比较要写 ==，不是 =")
        raise ExprError("bad_expr", f"位置 {i}：无法识别的字符 {ch!r}")
    return _reject_scan(tokens)


# ---- 语法树 -------------------------------------------------------------
class Node:
    """表达式节点基类。`eval(ctx)` 返回值或 `UNDEFINED`。"""

    def eval(self, ctx: "EvalContext") -> Any:  # pragma: no cover - 抽象
        raise NotImplementedError

    def fields(self) -> list[str]:
        """本表达式引用的字段名（编译期用来做「判据字段已声明」自检，C.3）。"""
        return []


@dataclass(frozen=True)
class Literal(Node):
    value: Any

    def eval(self, ctx: "EvalContext") -> Any:
        return self.value


@dataclass(frozen=True)
class Path(Node):
    parts: tuple[str, ...]
    #: 源码里是否写成 `$.name`（带点）。函数字面量的形参写成 `$v`，同名字段写成 `$.v`：
    #: 只有不带点的形式才会去查闭包作用域，否则形参会静默遮住同名字段（C.2.3.1）。
    dotted: bool = False

    def fields(self) -> list[str]:
        return [self.parts[0]]

    def eval(self, ctx: "EvalContext") -> Any:
        row = ctx.row
        name = self.parts[0]
        scope = getattr(ctx, "scope", None)
        if not self.dotted and scope is not None and name in scope:
            # 函数字面量的形参优先于同名字段：作用域只由闭包注入，从不写回 row。
            value: Any = scope[name]
        else:
            spec = ctx.schema.get(name)
            if spec is None:
                # 引用不存在的列 → KeyError 使 step 失败（C.2.5），不能当成 undefined。
                raise ExprError("reference_error", f"表达式引用了未声明的字段 {name!r}")
            if name not in row:
                if spec.optional or ctx.lenient:
                    return UNDEFINED
                raise ExprError("reference_error", f"块内缺少字段 {name!r}（声明为必填）")
            value = row[name]
        for part in self.parts[1:]:
            if value is None or value is UNDEFINED:
                return UNDEFINED if ctx.lenient else None
            if isinstance(value, dict):
                if part not in value:
                    return UNDEFINED if ctx.lenient else None
                value = value[part]
                continue
            if part.isdigit() and isinstance(value, (list, tuple)):
                index = int(part)
                if index >= len(value):
                    return UNDEFINED if ctx.lenient else None
                value = value[index]
                continue
            raise ExprError("reference_error", f"字段 {name!r} 不是结构体，无法取 .{part}")
        return value


@dataclass(frozen=True)
class Unary(Node):
    op: str
    operand: Node

    def fields(self) -> list[str]:
        return self.operand.fields()

    def eval(self, ctx: "EvalContext") -> Any:
        value = self.operand.eval(ctx)
        if self.op == "not":
            if value is UNDEFINED:
                return UNDEFINED
            return not value
        if self.op == "-":
            if value is UNDEFINED or value is None:
                return UNDEFINED if value is UNDEFINED else None
            if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
                raise ExprError("bad_expr", "一元负号只能用于数值")
            return -value
        raise ExprError("bad_expr", f"未知一元运算符 {self.op}")


@dataclass(frozen=True)
class Binary(Node):
    op: str
    left: Node
    right: Node

    def fields(self) -> list[str]:
        return self.left.fields() + self.right.fields()

    def eval(self, ctx: "EvalContext") -> Any:
        if self.op in ("and", "or"):
            left = self.left.eval(ctx)
            # 短路：`a and b` 在 a 为假时不再求 b，这样 `$.x != null and $.x > 1` 才安全。
            if self.op == "and":
                if left is UNDEFINED or not left:
                    return False if left is UNDEFINED else left
                return bool(self.right.eval(ctx))
            if left is UNDEFINED:
                return self.right.eval(ctx)
            if left:
                return left
            return self.right.eval(ctx)
        left = self.left.eval(ctx)
        right = self.right.eval(ctx)
        if self.op in ("==", "!="):
            eq = _equal(left, right)
            return eq if self.op == "==" else (not eq)
        if left is UNDEFINED or right is UNDEFINED or left is None or right is None:
            # 与 undefined/null 做大小比较没有意义：交给上层按「假」处理（C.2.5）。
            return UNDEFINED
        if self.op == "in":
            if not isinstance(right, (list, tuple, set, str, dict)):
                raise ExprError("bad_expr", "in 的右侧必须是集合/字符串")
            return left in right
        if self.op in ("+", "-", "*", "/", "%"):
            return _arithmetic(self.op, left, right)
        if self.op in ("<", "<=", ">", ">="):
            return _compare(self.op, left, right)
        raise ExprError("bad_expr", f"未知二元运算符 {self.op}")


@dataclass(frozen=True)
class IsNull(Node):
    operand: Node
    negate: bool

    def fields(self) -> list[str]:
        return self.operand.fields()

    def eval(self, ctx: "EvalContext") -> Any:
        value = self.operand.eval(ctx)
        missing = value is None or value is UNDEFINED
        return (not missing) if self.negate else missing


@dataclass(frozen=True)
class Call(Node):
    name: str
    args: tuple[Node, ...]

    def fields(self) -> list[str]:
        out: list[str] = []
        for arg in self.args:
            out.extend(arg.fields())
        return out

    def eval(self, ctx: "EvalContext") -> Any:
        name = self.name.lower()
        if function_of(name) is None:
            raise ExprError("rejected", f"表达式里禁止调用 {self.name}（C.5：自定义函数）")
        if name == "$lookup" and ctx.lookup is None:
            raise ExprError("rejected", "$lookup 需要 lookup 解析器，本链未提供")
        values = [arg.eval(ctx) for arg in self.args]
        # 表驱动：U 传播、参数个数与函数语义都由注册表的分册实现（旧 6 个行为不变）。
        return call_function(name, values, ctx)


@dataclass(frozen=True)
class FuncLit(Node):
    """函数字面量 `function($v) { ... }` / `function($a, $b) { ... }`（B6 高阶函数用）。

    求值结果不是数据，而是 `_Closure`：高阶函数（`$map`/`$sort`…）拿它当回调调用。
    形参名只进闭包作用域，不污染外层 `row`；`fields()` 也不把它们算成字段引用。
    """

    params: tuple[str, ...]
    body: Node
    pos: int = 0

    def fields(self) -> list[str]:
        bound = set(self.params)
        return [name for name in self.body.fields() if name not in bound]

    def eval(self, ctx: "EvalContext") -> Any:
        return _Closure(self.params, self.body, ctx)


class _Closure:
    """函数字面量的运行期形态：持有定义时的上下文，调用时新建子作用域。

    只暴露 `invoke(args)`，不实现 `Node.eval` —— 它是一等值，不是表达式节点。注册表
    分册用鸭子类型 `getattr(value, "invoke", None)` 判定回调，避免反向依赖本模块。
    """

    __slots__ = ("params", "body", "ctx")

    def __init__(self, params: tuple[str, ...], body: Node, ctx: "EvalContext") -> None:
        self.params = params
        self.body = body
        self.ctx = ctx

    def invoke(self, args: list[Any], *, call_path: tuple[str, ...] | None = None) -> Any:
        """按位置绑定实参（少给的形参绑 `UNDEFINED`），在子作用域里求 body。"""
        values: dict[str, Any] = {}
        for index, name in enumerate(self.params):
            values[name] = args[index] if index < len(args) else UNDEFINED
        parent = self.ctx
        scope = dict(parent.scope or {})
        scope.update(values)
        if call_path is None:
            # 缺省按调用顺序编号：同一行内的第 k 次回调得有各自的身份，否则嵌套里的
            # `$random` 会共用同一条子流（`:714` 的 call_path 就是为此存在）。
            if parent.call_seq is None:
                parent.call_seq = [0]
            parent.call_seq[0] += 1
            call_path = tuple(parent.call_path) + (str(parent.call_seq[0] - 1),)
        child = EvalContext(
            row=parent.row,
            schema=parent.schema,
            lenient=parent.lenient,
            lookup=parent.lookup,
            scope=scope,
            # O09：clock/rng 是执行级注入，闭包必须继承；否则 `$now`/`$random`
            # 在回调里悄悄退回真实时钟与 os 熵，同一行重放就不再同结果。
            clock=parent.clock,
            rng=parent.rng,
            seed_hex=parent.seed_hex,
            eval_identity=parent.eval_identity,
            call_path=call_path,
        )
        return self.body.eval(child)

    def __repr__(self) -> str:  # pragma: no cover - 便于调试
        return "<function(%s)>" % ", ".join("$" + name for name in self.params)


def _equal(left: Any, right: Any) -> bool:
    if left is UNDEFINED or right is UNDEFINED:
        return left is right
    if isinstance(left, bool) != isinstance(right, bool):
        # True == 1 在 Python 里成立，在平台语义里不成立：类型不同就不相等。
        return False
    return left == right


def _arithmetic(op: str, left: Any, right: Any) -> Any:
    for side in (left, right):
        if isinstance(side, bool) or not isinstance(side, (int, float, Decimal)):
            raise ExprError("bad_expr", f"算术运算 {op} 只接受数值，得到 {type(side).__name__}")
    if op == "+":
        return left + right
    if op == "-":
        return left - right
    if op == "*":
        return left * right
    if right == 0:
        raise ExprError("bad_expr", "除数为 0")
    if op == "/":
        if isinstance(left, int) and isinstance(right, int):
            # 整数相除保留整数语义，避免一行 1/2 变成 0.5 又要按 float 存。
            return left // right
        return left / right
    return left % right


def _compare(op: str, left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        raise ExprError("bad_expr", "bool 不能做大小比较")
    numeric = (int, float, Decimal)
    if isinstance(left, numeric) and isinstance(right, numeric):
        pass
    elif isinstance(left, str) and isinstance(right, str):
        pass
    elif isinstance(left, (dt.date, dt.datetime)) and isinstance(right, (dt.date, dt.datetime)):
        pass
    else:
        raise ExprError(
            "bad_expr", f"不能比较 {type(left).__name__} 与 {type(right).__name__}（C.4.4）"
        )
    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    if op == ">":
        return left > right
    return left >= right


# ---- 解析器 -------------------------------------------------------------
class _Parser:
    def __init__(self, tokens: list[Token], text: str) -> None:
        self.tokens = tokens
        self.text = text
        self.pos = 0
        #: 正在解析某个调用的实参列表 → 允许出现函数字面量（`function(...){...}`）。
        self.allow_func = 0
        #: 当前函数字面量的嵌套层数（上限 `MAX_FUNC_DEPTH`）。
        self.func_depth = 0

    def peek(self) -> Token | None:
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def next(self) -> Token:
        token = self.peek()
        if token is None:
            raise ExprError("bad_expr", "表达式意外结束")
        self.pos += 1
        return token

    def accept(self, kind: str, text: str | None = None) -> Token | None:
        token = self.peek()
        if token is None:
            return None
        if token.kind == kind and (text is None or token.text.lower() == text.lower()):
            self.pos += 1
            return token
        return None

    def expect(self, kind: str, text: str | None = None) -> Token:
        token = self.accept(kind, text)
        if token is None:
            found = self.peek()
            where = f"位置 {found.pos}：{found.text!r}" if found else "表达式末尾"
            raise ExprError("bad_expr", f"期望 {text or kind}，在 {where} 处不匹配")
        return token

    # or := and ('or' and)*
    def parse_or(self) -> Node:
        node = self.parse_and()
        while True:
            token = self.accept("name", "or")
            if token is None:
                return node
            node = Binary("or", node, self.parse_and())

    # and := not ('and' not)*
    def parse_and(self) -> Node:
        node = self.parse_not()
        while True:
            token = self.accept("name", "and")
            if token is None:
                return node
            node = Binary("and", node, self.parse_not())

    def parse_not(self) -> Node:
        token = self.accept("name", "not")
        if token is not None:
            return Unary("not", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self) -> Node:
        node = self.parse_additive()
        token = self.peek()
        if token is None:
            return node
        if token.kind == "op" and token.text in ("==", "!=", "<", "<=", ">", ">="):
            self.next()
            return Binary(token.text, node, self.parse_additive())
        if token.kind == "name" and token.text.lower() == "in":
            self.next()
            return Binary("in", node, self.parse_additive())
        if token.kind == "name" and token.text.lower() == "is":
            self.next()
            negate = self.accept("name", "not") is not None
            self.expect("name", "null")
            return IsNull(node, negate)
        return node

    def parse_additive(self) -> Node:
        node = self.parse_term()
        while True:
            token = self.peek()
            if token is None or token.kind != "op" or token.text not in ("+", "-"):
                return node
            self.next()
            node = Binary(token.text, node, self.parse_term())

    def parse_term(self) -> Node:
        node = self.parse_unary()
        while True:
            token = self.peek()
            if token is None or token.kind != "op" or token.text not in ("*", "/", "%"):
                return node
            self.next()
            node = Binary(token.text, node, self.parse_unary())

    def parse_unary(self) -> Node:
        token = self.peek()
        if token is not None and token.kind == "op" and token.text == "-":
            self.next()
            return Unary("-", self.parse_unary())
        return self.parse_primary()

    def parse_primary(self) -> Node:
        token = self.next()
        if token.kind == "number":
            return Literal(_number(token.text))
        if token.kind == "string":
            return Literal(token.text)
        if token.kind == "punct" and token.text == "(":
            node = self.parse_or()
            self.expect("punct", ")")
            return node
        if token.kind == "dollar":
            name = token.text[1:]
            if self.peek() is not None and self.peek().kind == "punct" and self.peek().text == "(":
                # `$name(...)`：`$` 是函数名的一部分（注册表里自带），不能在这里吞掉。
                return self.parse_call_args("$" + name)
            parts = [name]
            while True:
                punct = self.peek()
                if punct is None or punct.kind != "punct":
                    break
                if punct.text == ".":
                    self.next()
                    ident = self.expect("name")
                    parts.append(ident.text)
                    continue
                if punct.text == "[":
                    self.next()
                    index = self.expect("number")
                    self.expect("punct", "]")
                    parts.append(index.text)
                    continue
                break
            return Path(tuple(parts), self.text[token.pos:token.pos + 2] == "$.")
        if token.kind == "name":
            low = token.text.lower()
            if low == "true":
                return Literal(True)
            if low == "false":
                return Literal(False)
            if low == "null":
                return Literal(None)
            if low == "function" and self.peek() is not None and self.peek().kind == "punct" and self.peek().text == "(":
                if self.allow_func <= 0:
                    raise ExprError(
                        "bad_expr",
                        f"位置 {token.pos}：函数字面量只能作为高阶函数的实参（function($v) {{ ... }}）",
                    )
                return self.parse_function_literal(token.pos)
            if self.peek() is not None and self.peek().kind == "punct" and self.peek().text == "(":
                return self.parse_call_args(token.text)
            raise ExprError("bad_expr", f"字段引用要写 $.{token.text}，不是裸名字（C.2.3）")
        raise ExprError("bad_expr", f"无法解析的位置 {token.pos}：{token.text!r}")

    def parse_call_args(self, name: str) -> Node:
        if function_of(name) is None:
            raise ExprError("rejected", f"表达式里禁止调用 {name}（C.5：自定义函数）")
        self.expect("punct", "(")
        args: list[Node] = []
        # 只有实参位置才允许函数字面量：`$map($.xs, function($v) { $v })`。
        self.allow_func += 1
        try:
            if self.accept("punct", ")") is None:
                while True:
                    args.append(self.parse_or())
                    if self.accept("punct", ",") is not None:
                        continue
                    self.expect("punct", ")")
                    break
        finally:
            self.allow_func -= 1
        for index in CALLBACK_ARGS.get(name, ()):
            if index < len(args) and not isinstance(args[index], FuncLit):
                raise ExprError(
                    "bad_expr",
                    f"{name}() 的第 {index + 1} 个实参必须是函数字面量 "
                    "function(...) { ... }（C.1.2 :4854）",
                )
        # `$lookup` 固定三参（接口契约 :999）：第 4—6 参整行扩展一律在编译期拒绝，
        # 不等到求值期才发现，也不让它以「多出来的实参被忽略」的形式静默通过。
        if name.lower() == "$lookup":
            check_lookup_arity(len(args))
        for index in LITERAL_ARGS.get(name.lower(), ()):
            if index >= len(args):
                continue
            arg = args[index]
            if not isinstance(arg, Literal) or type(arg.value) is not str:
                raise ExprError(
                    "rejected",
                    f"{name}() 的第 {index + 1} 个实参必须是字符串字面量："
                    "不接受运行期构造正则（§C.1.2 :5279/:5587）",
                )
        return Call(name, tuple(args))

    def parse_function_literal(self, pos: int) -> Node:
        """`function($v) { body }` / `function($a, $b) { body }`，形参名只认 `FUNC_PARAMS`。"""
        self.expect("punct", "(")
        params: list[str] = []
        if self.accept("punct", ")") is None:
            while True:
                token = self.expect("dollar")
                name = token.text[1:]
                if name not in FUNC_PARAMS:
                    raise ExprError(
                        "bad_expr",
                        "函数字面量的形参只能是 $v/$i/$a/$b，"
                        f"得到 {token.text}（位置 {token.pos}）",
                    )
                if name in params:
                    raise ExprError(
                        "bad_expr", f"函数字面量的形参重复：{token.text}（位置 {token.pos}）"
                    )
                params.append(name)
                if len(params) > 2:
                    raise ExprError(
                        "bad_expr",
                        f"函数字面量最多两个形参（F(value, index)），位置 {token.pos}",
                    )
                if self.accept("punct", ",") is not None:
                    continue
                self.expect("punct", ")")
                break
        if not params:
            raise ExprError("bad_expr", f"位置 {pos}：函数字面量至少要声明一个形参")
        self.expect("punct", "{")
        if self.peek() is not None and self.peek().kind == "punct" and self.peek().text == "}":
            raise ExprError("bad_expr", f"位置 {pos}：函数字面量的 body 不能为空")
        self.func_depth += 1
        outer_allow = self.allow_func
        # body 内部不是「实参位置」：再加一层字面量必须重新经由某个调用的实参进入。
        self.allow_func = 0
        try:
            if self.func_depth > MAX_FUNC_DEPTH:
                raise ExprError(
                    "bad_expr",
                    f"位置 {pos}：函数字面量嵌套超过 {MAX_FUNC_DEPTH} 层",
                )
            body = self.parse_or()
        finally:
            self.allow_func = outer_allow
            self.func_depth -= 1
        self.expect("punct", "}")
        return FuncLit(tuple(params), body, pos)


def _number(text: str) -> Any:
    if text.count(".") > 1:
        raise ExprError("bad_expr", f"数字写法不合法：{text!r}")
    if "." in text:
        return float(text)
    return int(text)


# ---- 对外接口 -----------------------------------------------------------
#: 冻结执行上下文版本（设计 `:712`）。计划的 `eval_context.version` 必须等于它。
EVAL_CONTEXT_VERSION = "dfc-eval-context-v1"
#: 派生算法（`:716`）。换算法等于换合同，所以比对字符串而不是「有 seed 就行」。
RNG_ALGORITHM = "hmac-sha256-counter-v1"


def _is_seed_hex(value: Any) -> bool:
    """`seed_hex` 必须是 64 位小写十六进制（32 字节，`:712`）。"""
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


@dataclass(frozen=True)
class EvalExecution:
    """一次 execution 的冻结求值上下文（`dfc-eval-context-v1`，设计 `:712`/`:714`）。

    只承载「跨调用不变」的部分：seed、冻结时钟、step/chunk 与算子/入边标识。逐行变化的
    `row_ordinal`/`field_id` 与逐调用变化的 `call_path` 由调用点补齐 —— 它们不能塞进
    执行级对象，否则同一 execution 的所有行会共用一条随机子流。
    """

    seed_hex: str | None = None
    clock_ms: int | None = None
    step_id: str = ""
    operator_instance_id: str = ""
    input_edge_id: str = ""
    chunk_id: str = ""
    #: `"frozen"` 表示来自冻结执行元数据；`"fallback"` 表示没有可复现上下文。
    source: str = "frozen"

    @property
    def replayable(self) -> bool:
        return self.source == "frozen" and self.seed_hex is not None and self.clock_ms is not None

    @classmethod
    def from_frozen(cls, payload: Any, **identity: str) -> "EvalExecution":
        """从冻结执行元数据造上下文；不合法就退回 `fallback`，**绝不补造 seed**（`:712`）。"""
        if not isinstance(payload, dict):
            return cls(source="fallback", **identity)
        clock_ms = payload.get("clock_ms")
        if (
            payload.get("version") != 1
            or payload.get("rng_algorithm") != RNG_ALGORITHM
            or not _is_seed_hex(payload.get("seed_hex"))
            or isinstance(clock_ms, bool)
            or not isinstance(clock_ms, int)
        ):
            return cls(source="fallback", **identity)
        return cls(seed_hex=str(payload["seed_hex"]), clock_ms=int(clock_ms), source="frozen", **identity)

    def with_operator(self, operator_instance_id: str, input_edge_id: str = "") -> "EvalExecution":
        """补算子/入边标识（链上每个算子是不同实例）；已有值不覆盖。"""
        return EvalExecution(
            seed_hex=self.seed_hex,
            clock_ms=self.clock_ms,
            step_id=self.step_id,
            operator_instance_id=self.operator_instance_id or str(operator_instance_id),
            input_edge_id=self.input_edge_id or str(input_edge_id),
            chunk_id=self.chunk_id,
            source=self.source,
        )

    def identity(
        self,
        *,
        row_ordinal: int | str,
        field_id: str,
        call_path: tuple[str, ...] = (),
    ) -> list[Any]:
        """`:714` 的 8 段身份数组（JCS 数组的第 4~8 段由调用点给）。"""
        return [
            EVAL_CONTEXT_VERSION,
            str(self.step_id),
            str(self.operator_instance_id),
            str(self.input_edge_id),
            str(self.chunk_id),
            str(row_ordinal),
            str(field_id),
            [str(part) for part in call_path],
        ]

    def context_kwargs(
        self,
        *,
        row_ordinal: int | str,
        field_id: str,
        call_path: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        """展开成 `Expression.eval` 的注入参数；`fallback` 时什么都不注入。"""
        if not self.replayable:
            return {}
        return {
            "seed_hex": self.seed_hex,
            "clock": self.clock_ms,
            "eval_identity": self.identity(row_ordinal=row_ordinal, field_id=field_id)[:7],
            "call_path": tuple(call_path),
        }


@dataclass
class EvalContext:
    """一次求值的上下文。`schema` 是编译期冻结的虚拟表，运行期只读。"""

    row: dict[str, Any]
    schema: Any
    lenient: bool = True
    lookup: Callable[[Any, Any, Any], Any] | None = None
    #: 函数字面量的形参绑定（`{$v: ...}`）；只有闭包会填，顶层求值恒为 `None`。
    scope: dict[str, Any] | None = None
    #: 注入时钟（`now_ms()` 或 epoch 毫秒）；`None` 时 `$now`/`$millis` 走真实时间。
    #: O09：非确定函数要能按执行上下文复现，注入点必须从顶层一路传到闭包子作用域。
    clock: Any = None
    #: 注入随机源（`random()`/`shuffle()` 协议）；`None` 时按行内容派生种子。
    rng: Any = None
    #: 冻结执行上下文的 CSPRNG 种子（设计 `:712`，64 位小写十六进制）。有它才走
    #: `hmac-sha256-counter-v1` 派生；`None` 表示没有可复现上下文（非重放默认）。
    seed_hex: str | None = None
    #: 求值身份的前 7 段（`EvalExecution.identity`），`call_path` 由嵌套层追加。
    eval_identity: list[Any] | None = None
    #: 本次调用的 `call_path` 段（`:714` 第 8 段）。
    call_path: tuple[str, ...] = ()
    #: 闭包调用序号（`call_path` 的缺省来源）：同一行内按调用顺序递增，重放同序。
    call_seq: list[int] | None = None


class Expression:
    """编译后的表达式。构造即校验，运行期只 eval。"""

    def __init__(self, text: str) -> None:
        if not isinstance(text, str) or not text.strip():
            raise ExprError("bad_expr", "表达式不能为空")
        self.text = text
        tokens = tokenize(text)
        if not tokens:
            raise ExprError("bad_expr", "表达式不能为空")
        parser = _Parser(tokens, text)
        self.root = parser.parse_or()
        if parser.peek() is not None:
            extra = parser.peek()
            raise ExprError("bad_expr", f"位置 {extra.pos} 之后有多余内容 {extra.text!r}")

    @property
    def fields(self) -> list[str]:
        return self.root.fields()

    def eval(
        self,
        row: dict[str, Any],
        schema: Any,
        *,
        lenient: bool = True,
        lookup: Any = None,
        clock: Any = None,
        rng: Any = None,
        seed_hex: str | None = None,
        eval_identity: list[Any] | None = None,
        call_path: tuple[str, ...] = (),
    ) -> Any:
        """求值。`clock`/`rng`/`seed_hex` 是执行级注入（O09），会一路传到函数字面量的子作用域。"""
        return self.root.eval(
            EvalContext(
                row=row,
                schema=schema,
                lenient=lenient,
                lookup=lookup,
                clock=clock,
                rng=rng,
                seed_hex=seed_hex,
                eval_identity=eval_identity,
                call_path=call_path,
            )
        )

    def __repr__(self) -> str:  # pragma: no cover
        return f"Expression({self.text!r})"


#: 把本模块的哨兵与异常类型注入注册表，保证 `exprfuncs` 用的是同一个 `UNDEFINED` 对象
#: （`exprfuncs` 不在导入期反向依赖本模块，避免循环导入）。
_bind_exprfuncs(UNDEFINED, ExprError)