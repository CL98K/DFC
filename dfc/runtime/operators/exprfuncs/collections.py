"""DCG 表达式函数 · 数组 / 对象 / 类型类 16 个（架构设计 附录 C.1.2，:4794-4822）
外加 6 个 B 类高阶函数 `$map`/`$filter`/`$reduce`/`$each`/`$sift`/`$sort`（:4833、:4844-4848）。

逐条照表实现，语义不自行发明。对照的参考实现是相邻工作树 `dcg/runtime.py` 的
`_mt`/`_B`/`_nt`/`_ex`/`_ty`/`_ct`/`_ap`/`_ds`/`_rv`/`_mg`/`_ky`/`_vl`/`_sr`/`_sg`/`_zp`/`_cl`；
两者冲突时以设计表为准，表未写死的实现细节在各函数 docstring 里注明。

通用约定
--------
* **未定义统一返回同一个 `UNDEFINED` 哨兵**（经 `undefined()` 取，全链唯一），不用
  `None`。表里写「可为 `None`」的结果（`$reverse` 包装的标量、`$values` 的元素、
  `$single(None)`）按 `None` 原样返回。
* 表里声明的「`TypeError`/`ValueError` → `U`」在本模块内部捕获；表里没声明的异常不吞。
* 数组型形参的「标量提升」统一走 `_as_list`：`U` → `[]`，`list` 原样，其他可迭代值
  （字符串、对象、元组…）按其迭代项展开，不可迭代 → 单元素数组。与 DCG `_as_list`
  逐行一致，也是表 :4811「字符串/对象等可迭代值按其迭代项提升」的落地。
* 「含 U → U」的行交给注册表的 `propagate` 策略；「U 当空序列 / U 当省略」的行用
  `receive` 自己处理。

高阶函数（B6）
-------------
`$map`/`$filter`/`$reduce`/`$each`/`$sift`/`$sort` 的第二参（`$reduce` 是第二、三参）是
**函数字面量** `function($v) { ... }` / `function($a, $b) { ... }`，求值时得到闭包，本模块
用鸭子类型 `getattr(callback, "invoke", None)` 调用它（不反向 import `expr.py`）。

表 :4844-4848 给了 helper 与内联两条路径且明确「两路径不承诺等价」，DFC 一律走 helper
路径：输入 `U` → `U`、跳过回调返回的 `U`（`$filter` 按真值、`$sift` 保留真值键）、
`TypeError` → `U`（`$sort`/`$filter`），其余回调异常照表传播。回调位置不是函数字面量时
（表 :4854「B 类回调必须写函数字面量，否则编译拒绝」）抛 `ExprError("bad_expr", ...)`。
"""

from __future__ import annotations

import re
from functools import cmp_to_key
from typing import Any

from . import FunctionSpec, error_type, register, undefined

# ---------------------------------------------------------------- 公共判定


def _truthy(value: Any) -> bool:
    """DCG 真值（表 :4806；§C.2.5「undefined 视为假」的同一口径）。

    `U`/`None`/`False`/`0`/`""`/空容器为假；其余为真。容器按长度判，长度不可取
    （标量、自定对象）按真处理。
    """
    if value is undefined() or value is None or value is False:
        return False
    if value is True:
        return True
    kind = type(value)
    if kind is int or kind is float:
        return value != 0
    if kind is str:
        return value != ""
    try:
        return len(value) > 0
    except TypeError:
        return True


def _is_number(value: Any) -> bool:
    """数值谓词：**布尔不是数值**（表 :4794「限制…布尔 → U」）。"""
    kind = type(value)
    return kind is int or kind is float


def _trunc_int(value: Any) -> int | None:
    """按表「截整数」：数值截断取整；布尔/非数 → `None`（调用方转 `U`）。"""
    if not _is_number(value):
        return None
    return int(value)


def _as_list(value: Any) -> list[Any]:
    """数组型形参的序列提升（DCG `_as_list`）：`U` → 空，`list` 原样，其余尽力迭代。"""
    if value is undefined():
        return []
    if type(value) is list:
        return value
    try:
        return list(value)
    except TypeError:
        return [value]


def _eq(left: Any, right: Any) -> bool:
    """DCG 相等规则：任一侧 `U` 为假；**布尔与非布尔永不相等**（`True != 1`）。"""
    if left is undefined() or right is undefined():
        return False
    if (type(left) is bool) != (type(right) is bool):
        return False
    try:
        return bool(left == right)
    except Exception:  # pragma: no cover - 自定对象比较炸掉时按不等处理
        return False


def _fingerprint(value: Any) -> tuple[Any, ...]:
    """`$distinct` 的分桶键：相等 ⇒ 同键（反向不要求）。"""
    kind = type(value)
    if kind is bool:
        return ("bool", value)
    if kind is str:
        return ("string", value)
    if kind is int or kind is float:
        return ("number", value)
    if value is None:
        return ("null",)
    if kind is list:
        return ("list",)
    if kind is tuple:
        return ("tuple",)
    if kind is dict:
        return ("object",)
    if kind is set or kind is frozenset:
        return ("set",)
    return ("other", kind)


# ---------------------------------------------------------------- 16 个函数


def _match(args: list[Any], ctx: Any) -> Any:
    """`$match(string: S, pattern: regex-literal, limit: N=U)` → `A<O>`；无匹配 `U`。

    结果每项是对象，键为：

    * `match`：整段匹配文本（`m.group(0)`）；
    * `start`：匹配起点下标（0 基，按字符计）；
    * `groups`：捕获组列表，未参与匹配的组为 `None`（`list(m.groups())`）。

    **注意**：DCG 参考实现把起点叫 `index`；本模块按任务卡改用 `start`，前端对齐时
    以这里为准（差异已登记 D-224）。

    **正则字面量限制由编译期保证**：表达式文法拒绝 `r"..."` 正则字面量，编译期
    `LITERAL_ARGS`（`expr.py`）又要求本函数第 2 个实参是字符串字面量，所以走到这里的
    `str` 一定是编译期常量，不是运行期拼出来的（架构设计 §C.1.2 :5279/:5587）。
    本函数接受两种形态——`str`（视为无标志的字面量，内部 `re.compile`）与已编译的
    `re.Pattern`（前端把 `/re/i` 字面量编译后传进来的形态，模式本身即字面量）。
    其他类型 → `U`。

    与 DCG / JS 正则语义的差异（Python `re`）：

    * 标志位：DCG 的 `/re/i` 字面量标志语法 DFC 表达式文法尚未支持，但等价的内联
      写法 `(?i)`/`(?m)`/`(?s)`/`(?x)`（须在模式最前面）可用。
    * 全局匹配：等价 DCG 的默认全局匹配（`finditer`），`limit` 取前 N 项。
    * `\\d`/`\\w`/`\\s`：Python 默认 Unicode 语义，DCG（JS）默认 ASCII，需 ASCII 写
      `(?a)`；命名组 Python 是 `(?P<x>…)`，JS 是 `(?<x>…)`。
    * `limit`：必须是数值且 > 0（布尔算非数）；截断后 `<= 0` → `U`。
    """
    string, pattern = args[0], args[1]
    if type(string) is not str:
        return undefined()
    cap = -1
    if len(args) == 3:
        limit = args[2]
        if limit is not undefined():
            cap = _trunc_int(limit)
            if cap is None or cap <= 0:
                return undefined()
    if isinstance(pattern, re.Pattern):
        compiled = pattern
    elif type(pattern) is str:
        try:
            compiled = re.compile(pattern)
        except (re.error, TypeError, ValueError):
            return undefined()
    else:
        return undefined()
    out: list[dict[str, Any]] = []
    try:
        for found in compiled.finditer(string):
            out.append(
                {
                    "match": found.group(0),
                    "start": found.start(),
                    "groups": list(found.groups()),
                }
            )
            if cap > 0 and len(out) >= cap:
                break
    except (TypeError, ValueError, re.error):
        return undefined()
    return out or undefined()


def _boolean(args: list[Any], ctx: Any) -> Any:
    """`$boolean(value: V)` → `B` 或 `U`：DCG 真值；`U` → `U`，`None` 为假。"""
    value = args[0]
    if value is undefined():
        return undefined()
    return _truthy(value)


def _not(args: list[Any], ctx: Any) -> Any:
    """`$not(value: V)` → `B` 或 `U`：对 DCG 真值取反；`U` → `U`，`None` 得真。"""
    value = args[0]
    if value is undefined():
        return undefined()
    return not _truthy(value)


def _exists(args: list[Any], ctx: Any) -> bool:
    """`$exists(value: V)` → `B`，**永不返回 `U`/`None`**：仅 `U` 为假。

    `None`、空数组、`0`、`""` 都是「存在」，返回 `True`。
    """
    return args[0] is not undefined()


def _type(args: list[Any], ctx: Any) -> Any:
    """`$type(value: V)` → `S` 或 `U`：`string/number/boolean/null/array/object`。

    `U` → `U`；元组按 `array`；布尔先于数值判定（`bool` 是 `int` 子类）；自定对象按
    `object`（与 DCG `_ty` 的兜底一致）。
    """
    value = args[0]
    if value is undefined():
        return undefined()
    kind = type(value)
    if kind is bool:
        return "boolean"
    if kind is int or kind is float:
        return "number"
    if kind is str:
        return "string"
    if value is None:
        return "null"
    if kind is list or kind is tuple:
        return "array"
    if kind is dict:
        return "object"
    return "object"


def _count(args: list[Any], ctx: Any) -> Any:
    """`$count(value: A/V)` → `I` 或 `U`：数组计长度，其他已定义值（含 `None`）计 1。"""
    value = args[0]
    if value is undefined():
        return undefined()
    if type(value) is list or type(value) is tuple:
        return len(value)
    return 1


def _append(args: list[Any], ctx: Any) -> list[Any]:
    """`$append(left: A/V, right: A/V)` → `A<V>`：两侧序列提升后拼接，`U` 当空序列。

    字符串按字符、对象按键提升（见 `_as_list`）。空 + 空 → `[]`（表写 0..N 项）。
    """
    return _as_list(args[0]) + _as_list(args[1])


def _distinct(args: list[Any], ctx: Any) -> Any:
    """`$distinct(value: A/V)` → `A<V>`，非数组原样返回（含 `None`）。

    数组按 DCG 相等规则保序去重：**布尔与数值区分**（`True != 1`），数值之间 `1 == 1.0`
    视为相等（DCG `_eq` 用 Python `==`）。`U` 与任何值（含另一个 `U`）都不相等，所以
    数组里的多个 `U` 元素会**各自保留**（与 DCG `_ds` 实际行为一致）。实现是
    「类型指纹分桶 + 桶内 `_eq` 复核」：
    相等必同桶（见 `_fingerprint`），容器项同类桶内线性复核，标量项 O(1)。DCG 用递归
    签名分桶，属性能细节，语义相同。
    """
    value = args[0]
    kind = type(value)
    if kind is not list and kind is not tuple:
        return value
    out: list[Any] = []
    buckets: dict[tuple[Any, ...], list[Any]] = {}
    for item in value:
        key = _fingerprint(item)
        bucket = buckets.get(key)
        if bucket is None:
            buckets[key] = [item]
            out.append(item)
            continue
        if any(_eq(item, seen) for seen in bucket):
            continue
        bucket.append(item)
        out.append(item)
    return out


def _reverse(args: list[Any], ctx: Any) -> Any:
    """`$reverse(value: A/V)` → `A<V>` 或 `U`：数组逆序；已定义标量包成单元素数组。

    字符串是**单元素**序列（`$reverse("ab")` → `["ab"]`），不逐字符反转；`None` 得
    `[None]`。`U` → `U`。
    """
    value = args[0]
    if value is undefined():
        return undefined()
    kind = type(value)
    if kind is list or kind is tuple:
        return list(reversed(value))
    return [value]


def _merge(args: list[Any], ctx: Any) -> Any:
    """`$merge(value: A<O>/O)` → `O`（可空）或 `U`：标量提升，跳过 `U`，后键覆盖前键。

    单对象输入返回其浅拷贝（DCG 同）；空数组 → `{}`；任一非对象元素（含 `None`、
    字符串、数字）→ `U`。`dict.update` 抛 `TypeError`/`ValueError` 也转 `U`。
    """
    value = args[0]
    items = value if type(value) is list or type(value) is tuple else (value,)
    out: dict[str, Any] = {}
    for item in items:
        if item is undefined():
            continue
        try:
            out.update(item)
        except (TypeError, ValueError):
            return undefined()
    return out


def _keys(args: list[Any], ctx: Any) -> Any:
    """`$keys(value: O/A)` → `A<S>`（1..N 项）或 `U`。

    对象取键；数组**递归**收集元素键并保序去重（DCG 1.8 语义，只递归数组、不递归
    对象的值）。空结果（空对象、空数组、无键可收）与其他输入 → `U`。
    """
    value = args[0]
    if value is undefined():
        return undefined()
    kind = type(value)
    if kind is dict:
        return list(value.keys()) or undefined()
    if kind is not list and kind is not tuple:
        return undefined()
    out: list[str] = []
    seen: set[str] = set()
    for item in value:
        found = _keys([item], None)
        if found is undefined():
            continue
        for name in found:
            if name in seen:
                continue
            seen.add(name)
            out.append(name)
    return out or undefined()


def _values(args: list[Any], ctx: Any) -> Any:
    """`$values(object: O)` → `A<V>`（0..N 项，可含 `None`）或 `U`。

    无对象取值方法（列表、字符串、`None`、`U`）→ `U`；空对象 → `[]`（表写 0..N 项）。
    """
    try:
        return list(args[0].values())
    except AttributeError:
        return undefined()


def _spread(args: list[Any], ctx: Any) -> Any:
    """`$spread(value: O/A/V)`：对象拆单键对象，数组递归展开，标量原样。

    细则（表 :4819）：单项可折叠（`{"a":1,"b":2}` → 两个单键对象；只有一个键时返回
    该单键对象本身而非数组）；数组递归展开并跳过 `U`；空结果（空对象/空数组）→ `U`；
    非容器（含 `None`）原样返回。`U` 由 `propagate` 策略短路。
    """
    value = args[0]
    kind = type(value)
    if kind is list or kind is tuple:
        out: list[Any] = []
        for item in value:
            spread_item = _spread([item], None)
            if spread_item is undefined():
                continue
            if type(spread_item) is list:
                out.extend(spread_item)
            else:
                out.append(spread_item)
        return out if out else undefined()
    if kind is dict:
        if not value:
            return undefined()
        pairs = [{k: v} for k, v in value.items()]
        return pairs[0] if len(pairs) == 1 else pairs
    if value is undefined():
        return undefined()
    return value


def _single(args: list[Any], ctx: Any) -> Any:
    """`$single(value: A/V, predicate: F(value,index)=U)`：唯一项或 `U`。

    表 :4839：标量提升成单元素数组、删除 `U` 元素；给了谓词就按 DCG 真值筛选（下标是
    筛选前的序列下标）；零项/多项 → `U`；唯一项原样返回（可为 `None`）。
    """
    value = args[0]
    predicate = args[1] if len(args) > 1 else undefined()
    items = value if type(value) is list or type(value) is tuple else (value,)
    kept = [(index, item) for index, item in enumerate(items) if item is not undefined()]
    if predicate is not undefined():
        invoke = _callback(predicate, "$single", "第二参")
        kept = [(index, item) for index, item in kept if _truthy(invoke([item, index]))]
    return kept[0][1] if len(kept) == 1 else undefined()


def _zip(args: list[Any], ctx: Any) -> Any:
    """`$zip(arrays: A...)` → `A<A<V>>`（0..最短长度项）或 `U`。

    表 :4821 明确「无参或任一非数组 → `U`」，所以注册的 `min_args` 是 **0**：若写成
    1，注册表会先抛 `bad_expr`，表里那一行就永远走不到。空数组参与合法（结果 `[]`），
    长度取最短，逐列打包成内层数组；不要求至少两个数组。
    """
    if not args:
        return undefined()
    columns: list[Any] = []
    for array in args:
        if type(array) is list or type(array) is tuple:
            columns.append(array)
        else:
            return undefined()
    shortest = min(len(column) for column in columns)
    return [[column[index] for column in columns] for index in range(shortest)]


def _deep(value: Any) -> Any:
    """`$clone` 的递归体：容器重建，标量原样（不复制自定对象）。"""
    kind = type(value)
    if kind is dict:
        return {key: _deep(item) for key, item in value.items()}
    if kind is list or kind is tuple:
        return [_deep(item) for item in value]
    return value


def _clone(args: list[Any], ctx: Any) -> Any:
    """`$clone(value: O/A)` → `O/A` 或 `U`：深拷贝，元组转列表。

    顶层标量（含 `None`/`U`）→ `U`；对象/数组（含元组）递归拷贝，元组在每一层都变成
    列表。空容器合法（返回新的空容器）。
    """
    value = args[0]
    if type(value) is dict or type(value) is list or type(value) is tuple:
        return _deep(value)
    return undefined()


# ---------------------------------------------------------------- 高阶函数（B6）


def _callback(value: Any, name: str, position: str) -> Any:
    """取出函数字面量的 `invoke` 方法。

    表 :4854 要求 B 类回调必须写函数字面量（否则编译拒绝），所以这里不是函数字面量
    时按 `bad_expr` 报错，而不是静默当成「没有回调」。回调值来自 `expr.py` 的 `_Closure`，
    只用鸭子类型判定，避免注册表反向依赖表达式模块。
    """
    invoke = getattr(value, "invoke", None)
    if invoke is None:
        raise error_type()(
            "bad_expr",
            f"{name}() 的{position}必须是函数字面量 function(...) {{ ... }}（C.1.2 :4854）",
        )
    return invoke


def _map(args: list[Any], ctx: Any) -> Any:
    """`$map(value: A/V, function: F(value,index))` → `A<V>`（跳过回调 `U`）或 `U`。

    表 :4844 helper 路径：输入 `U` → `U`；回调返回 `U` 的项被跳过，其余按顺序收集；
    回调自身的异常照表传播。标量按单元素序列提升。
    """
    value, callback = args
    if value is undefined():
        return undefined()
    invoke = _callback(callback, "$map", "第二参")
    out: list[Any] = []
    for index, item in enumerate(_as_list(value)):
        result = invoke([item, index])
        if result is not undefined():
            out.append(result)
    return out


def _filter(args: list[Any], ctx: Any) -> Any:
    """`$filter(value: A/V, function: F(value,index))` → 保留真值项的新数组或 `U`。

    表 :4845 helper 路径：输入 `U` → `U`；谓词结果按 DCG 真值判定；`TypeError` → `U`，
    其他回调异常传播。空结果返回空数组（表写的是 0..N 项）。
    """
    value, callback = args
    if value is undefined():
        return undefined()
    invoke = _callback(callback, "$filter", "第二参")
    out: list[Any] = []
    for index, item in enumerate(_as_list(value)):
        try:
            keep = _truthy(invoke([item, index]))
        except TypeError:
            return undefined()
        if keep:
            out.append(item)
    return out


def _reduce(args: list[Any], ctx: Any) -> Any:
    """`$reduce(array: A, function: F(acc,value), initial: V=U)` → 聚合值（可为 `None`）或 `U`。

    表 :4846：无初值取首项；空数组返回初值或 `U`；**非数组 → `U`**（这一行与其他高阶
    函数的「标量提升」不同，照表不提升）；回调错误传播。
    """
    array = args[0]
    callback = args[1]
    initial = args[2] if len(args) > 2 else undefined()
    if array is undefined():
        return undefined()
    invoke = _callback(callback, "$reduce", "第二参")
    if type(array) is not list and type(array) is not tuple:
        return undefined()
    items = list(array)
    if initial is undefined():
        if not items:
            return undefined()
        accumulator = items[0]
        rest = items[1:]
    else:
        accumulator = initial
        rest = items
    for item in rest:
        accumulator = invoke([accumulator, item])
    return accumulator


def _each(args: list[Any], ctx: Any) -> Any:
    """`$each(value: O/A, function: F(value,key))` → `A<V>`（跳过回调 `U`）或 `U`。

    表 :4847：对象按键值对、数组按「元素, 下标」调用；非对象/数组 → `U`。
    """
    value, callback = args
    if value is undefined():
        return undefined()
    invoke = _callback(callback, "$each", "第二参")
    if type(value) is dict:
        pairs: list[tuple[Any, Any]] = list(value.items())
    elif type(value) is list or type(value) is tuple:
        pairs = list(enumerate(value))
    else:
        return undefined()
    out: list[Any] = []
    for key, item in pairs:
        result = invoke([item, key])
        if result is not undefined():
            out.append(result)
    return out


def _sift(args: list[Any], ctx: Any) -> Any:
    """`$sift(object: O, function: F(value,key))` → 保序筛选后的对象（可空）或 `U`。

    表 :4848：只接受对象，非对象 → `U`；谓词按 DCG 真值决定保留。
    """
    value, callback = args
    if value is undefined():
        return undefined()
    invoke = _callback(callback, "$sift", "第二参")
    if type(value) is not dict:
        return undefined()
    out: dict[Any, Any] = {}
    for key, item in value.items():
        if _truthy(invoke([item, key])):
            out[key] = item
    return out


def _sort(args: list[Any], ctx: Any) -> Any:
    """`$sort(value: A/V, comparator: F(left,right)=U)` → 新数组或 `U`。

    表 :4833：无比较器用默认排序；比较器真值表示**右项应排在前**（`f(a,b)` 为真即 `b`
    在 `a` 之前），并非数值比较器合同；`TypeError` → `U`，其他回调异常传播。
    """
    value = args[0]
    comparator = args[1] if len(args) > 1 else undefined()
    if value is undefined():
        return undefined()
    items = list(_as_list(value))
    if comparator is undefined():
        try:
            return sorted(items)
        except TypeError:
            return undefined()
    invoke = _callback(comparator, "$sort", "第二参")

    def _compare(left: Any, right: Any) -> int:
        # C.2.3.1（:4992）：比较器真值表示**右项在前**。`f(left,right)` 为真即 `right`
        # 排在 `left` 之前，所以这里返回 1；`f(right,left)` 为真才返回 -1。
        if _truthy(invoke([left, right])):
            return 1
        if _truthy(invoke([right, left])):
            return -1
        return 0

    try:
        return sorted(items, key=cmp_to_key(_compare))
    except TypeError:
        return undefined()


# ---------------------------------------------------------------- 注册

#: 本模块实现并注册的 16 个函数名（顺序与设计表一致，便于自检比对）。
FUNCTION_NAMES: tuple[str, ...] = (
    "$match",
    "$boolean",
    "$not",
    "$exists",
    "$type",
    "$count",
    "$append",
    "$distinct",
    "$reverse",
    "$merge",
    "$keys",
    "$values",
    "$spread",
    "$single",
    "$zip",
    "$clone",
    # 6 个 B 类高阶函数（表 :4833、:4844-4848），语义见本模块「高阶函数」一节。
    "$map",
    "$filter",
    "$reduce",
    "$each",
    "$sift",
    "$sort",
)

# `$match`：上限参数可选（2—3 参）。
register(FunctionSpec("$match", 2, 3, _match, "receive",
                      "正则匹配；仅字面量；每项含 match/start/groups。"))
# `$append` 把 `U` 当空序列，必须自己收未定义值。
register(FunctionSpec("$append", 2, 2, _append, "receive",
                      "序列提升后拼接；U 当空序列。"))
# `$exists` 永不返回 `U`：`U` 是它的合法输入。
register(FunctionSpec("$exists", 1, 1, _exists, "receive",
                      "仅 U 为假；永不返回 U/None。"))
# `$single` 的第二参是谓词（B6 函数字面量）；值本身为 U 时按表得 U。
register(FunctionSpec("$single", 1, 2, _single, "receive",
                      "唯一项或 U；可按谓词筛选。"))
register(FunctionSpec("$boolean", 1, 1, _boolean, "propagate",
                      "DCG 真值；None 为假。"))
register(FunctionSpec("$not", 1, 1, _not, "propagate",
                      "DCG 真值取反；None 得真。"))
register(FunctionSpec("$type", 1, 1, _type, "propagate",
                      "string/number/boolean/null/array/object。"))
register(FunctionSpec("$count", 1, 1, _count, "propagate",
                      "数组计长度，其他已定义值计 1。"))
register(FunctionSpec("$distinct", 1, 1, _distinct, "propagate",
                      "保序去重；布尔与数值区分；非数组原样。"))
register(FunctionSpec("$reverse", 1, 1, _reverse, "propagate",
                      "数组逆序；标量包成单元素数组。"))
register(FunctionSpec("$merge", 1, 1, _merge, "propagate",
                      "标量提升、跳过 U、后键覆盖前键。"))
register(FunctionSpec("$keys", 1, 1, _keys, "propagate",
                      "对象键；数组递归收集保序去重。"))
register(FunctionSpec("$values", 1, 1, _values, "propagate",
                      "对象取值；无取值方法 → U。"))
register(FunctionSpec("$spread", 1, 1, _spread, "propagate",
                      "对象拆单键对象；数组递归展开。"))
# `$zip` 变参：表 :4821 要求无参可达（→ U），故下限为 0、上限不限。
register(FunctionSpec("$zip", 0, None, _zip, "propagate",
                      "按最短序列打包；无参 → U。"))
register(FunctionSpec("$clone", 1, 1, _clone, "propagate",
                      "深拷贝；元组转列表；顶层标量 → U。"))
# 6 个 B 类高阶函数：回调不是数据，只有「值」这一项走 U 传播。
register(FunctionSpec("$map", 2, 2, _map, "propagate",
                      "逐个映射；跳过回调 U；输入 U → U。"))
register(FunctionSpec("$filter", 2, 2, _filter, "propagate",
                      "按真值筛选；TypeError → U；输入 U → U。"))
# `$reduce` 的第三参是初值，`U` 表示「省略」→ receive。
register(FunctionSpec("$reduce", 2, 3, _reduce, "receive",
                      "聚合；无初值取首项；非数组 → U。"))
register(FunctionSpec("$each", 2, 2, _each, "propagate",
                      "对象/数组逐项映射；跳过回调 U；非对象/数组 → U。"))
register(FunctionSpec("$sift", 2, 2, _sift, "propagate",
                      "按谓词保留对象键值；非对象 → U。"))
# `$sort` 的比较器缺省即 `U`，故 receive 自己判省略。
register(FunctionSpec("$sort", 1, 2, _sort, "receive",
                      "默认排序或比较器排序；不可比较 → U。"))