"""内置算子（架构设计 附录 C.1 / C.2 / C.3），纯函数、块内求值。

三条设计取舍，先写清楚：

1. **算子只处理「一块」**。凡是需要跨块语义的写法（全局排序、跨块去重、跨块聚合、
   两条流按块 join）在 `compile` 阶段就拒（C.5），而不是运行期出错——因为运行期
   发现时块已经写出去了，回滚不了。
2. **compile 与 run 是两个阶段**。`compile` 拿输入虚拟表算出输出虚拟表，任何
   「字段没声明 / 类型不兼容 / 同一 to 重复」都在这里炸；`run` 只做机械求值。
   冻结定义（`dfc_*_release`）里存的就是 compile 的产物，所以编译期必须完备。
3. **不许悄悄改行数语义**。每个算子声明自己的 `shape`（one_to_one / filter /
   one_to_many / many_to_one），router 额外校验 `spec.branches[].rows` 行数契约。
"""

from __future__ import annotations

from dataclasses import dataclass, field as dc_field
from decimal import Decimal
from typing import Any, Callable, Iterable, Sequence

from dfc.runtime.operators.expr import UNDEFINED, ExprError, Expression
from dfc.runtime.operators.types import (
    Field,
    Schema,
    TypeSpec,
    TypeSpecError,
    cast_value,
    check_value,
    compatible,
    parse_type,
)

# O09: ææ§è¡æ§ä¸ä¸æå±å¼æ `Expression.eval` çæ³¨å¥åæ°ã
# æ¯è¡ç row_ordinal ä¸ field_id å¿é¡»éè¡ç»ï¼åä¸ execution çææè¡å±ç¨ä¸æ¡å­æµå°±ä¸æ¯å¯å¤ç°äºã
def _eval_kwargs(evaltx, *, row_ordinal, field_id):
    if evaltx is None:
        return {}
    return evaltx.context_kwargs(row_ordinal=row_ordinal, field_id=field_id)


#: 行数效果（C.1）。冻结进定义，用来做上下游行数对账。
SHAPE_ONE_TO_ONE = "one_to_one"
SHAPE_FILTER = "filter"
SHAPE_ONE_TO_MANY = "one_to_many"
SHAPE_MANY_TO_ONE = "many_to_one"
SHAPES = (SHAPE_ONE_TO_ONE, SHAPE_FILTER, SHAPE_ONE_TO_MANY, SHAPE_MANY_TO_ONE)

#: C.2.7 聚合函数封闭集合。加新函数要走设计变更，不能在算子里扩展（C.5）。
AGG_FUNCS = ("count", "sum", "min", "max", "avg")

#: 一个算子被禁止出现的键：它们对应的都是 C.5 拒绝清单里的语义。
FORBIDDEN_KEYS = {
    "retry": "算子级重试（C.5）",
    "retries": "算子级重试（C.5）",
    "on_retry": "算子级重试（C.5）",
    "backoff": "算子级重试（C.5）",
    "sort": "全局排序 / 跨块排序（C.5）",
    "order_by": "全局排序 / 跨块排序（C.5）",
    "distinct": "跨块去重（C.5）",
    "dedupe": "跨块去重（C.5）",
    "group_by": "跨块聚合（C.5）",
    "window": "跨块聚合（C.5）",
    "join_stream": "两条 stream 按块 join（C.5）；只能 lookup",
    "dynamic_shape": "运行期按参数切换输出形状（C.5）",
    "shape_from_param": "运行期按参数切换输出形状（C.5）",
    "regex": "正则（C.5）；清洗链不做 regex 动作",
    "pattern": "正则（C.5）；清洗链不做 regex 动作",
}

#: 未实现的算子名 → 直接报错，不要静默当直通。
KNOWN_OPS = (
    "direct",
    "const",
    "expr",
    "lookup",
    "filter",
    "expand",
    "aggregate",
    "router",
    "select",
    "rename",
    "cast",
    "union",
    "clean",
)
FORBIDDEN_OPS = ("sort", "dedupe", "distinct", "join", "window", "group", "pivot", "regex")


class OperatorError(ValueError):
    """算子错误。`kind` 用来让父进程区分「定义错」与「数据错」。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"[{kind}] {message}")
        self.kind = kind
        self.message = message


@dataclass
class Operator:
    """算子基类。`spec` 保留原始定义，供冻结/回放比对。"""

    spec: dict[str, Any]
    op: str = ""
    shape: str = SHAPE_ONE_TO_ONE
    output_schema: Schema | None = None

    # ---- 编译期 -----------------------------------------------------
    def compile(self, schema: Schema, *args: Any, **kwargs: Any) -> Schema:
        """统一把 `TypeSpecError` 折成 `OperatorError` 再抛。

        为什么折：编译期校验一半落在类型系统（types.py），一半落在算子实现里。
        调用方（step runner、冻结桥接、算子链）只应处理一种错误类型，否则漏
        catch 一个就把「配置写错」升级成子进程崩溃。
        """
        try:
            return self._compile(schema, *args, **kwargs)
        except TypeSpecError as exc:
            raise OperatorError(exc.kind, str(exc)) from exc

    def _compile(self, schema: Schema) -> Schema:  # pragma: no cover - 子类实现
        raise NotImplementedError

    def _finish(self, schema: Schema) -> Schema:
        self.output_schema = schema
        return schema

    # ---- 运行期 -----------------------------------------------------
    def run(self, rows: list[dict[str, Any]], schema: Schema, *, lookup: Callable[..., Any] | None = None) -> list[dict[str, Any]]:  # pragma: no cover
        raise NotImplementedError

    def describe(self) -> dict[str, Any]:
        return {
            "op": self.op,
            "shape": self.shape,
            "spec": dict(self.spec),
            "output_schema": self.output_schema.to_json() if self.output_schema else None,
        }


def _require(spec: dict[str, Any], key: str, *, op: str) -> Any:
    if key not in spec or spec[key] in (None, ""):
        raise OperatorError("spec_invalid", f"{op} 缺少必填键 {key}")
    return spec[key]


def _check_forbidden(spec: dict[str, Any], *, op: str) -> None:
    for key in spec:
        if key in FORBIDDEN_KEYS:
            raise OperatorError("rejected", f"{op} 出现禁止的键 {key}：{FORBIDDEN_KEYS[key]}")


def _check_on_fail(spec: dict[str, Any], *, op: str, allowed: Sequence[str] = ("fail_step",)) -> str:
    value = spec.get("on_fail", "fail_step")
    if value not in allowed:
        raise OperatorError("spec_invalid", f"{op}.on_fail 只接受 {list(allowed)}，得到 {value!r}")
    return str(value)


# ---- C.2.1 direct -------------------------------------------------------
@dataclass
class DirectOp(Operator):
    def __post_init__(self) -> None:
        self.op = "direct"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="direct")
        source = str(_require(self.spec, "from", op="direct"))
        target = str(_require(self.spec, "to", op="direct"))
        src = schema.require(source, why="direct.from 必须来自已声明字段")
        if target in schema:
            raise OperatorError("spec_invalid", f"direct.to={target!r} 与已有字段重名（同一 to 重复映射）")
        return self._finish(schema.with_field(Field(target, src.type, src.nullable, source=source)))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        source = str(self.spec["from"])
        target = str(self.spec["to"])
        out = []
        for row in rows:
            if source not in row:
                raise OperatorError("reference_error", f"块内行缺少 direct.from 字段 {source!r}")
            new_row = dict(row)
            new_row[target] = row[source]
            out.append(new_row)
        return out


# ---- C.2.2 const --------------------------------------------------------
@dataclass
class ConstOp(Operator):
    def __post_init__(self) -> None:
        self.op = "const"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="const")
        target = str(_require(self.spec, "to", op="const"))
        spec_type = parse_type(self.spec.get("type"), field=target)
        if "value" not in self.spec:
            raise OperatorError("spec_invalid", "const 缺少必填键 value（允许 null，但必须显式写）")
        value = self.spec["value"]
        if target in schema:
            raise OperatorError("spec_invalid", f"const.to={target!r} 与已有字段重名")
        try:
            check_value(value, spec_type, field=target)
        except TypeSpecError as exc:
            raise OperatorError("type_error", f"const.value 与 type={spec_type} 不一致：{exc}") from exc
        return self._finish(
            schema.with_field(Field(target, spec_type, nullable=value is None, source="const"))
        )

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        target = str(self.spec["to"])
        value = self.spec["value"]
        out = []
        for row in rows:
            new_row = dict(row)
            new_row[target] = value
            out.append(new_row)
        return out


# ---- C.2.3 expr ---------------------------------------------------------
@dataclass
class ExprOp(Operator):
    expr: Expression | None = None

    def __post_init__(self) -> None:
        self.op = "expr"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="expr")
        target = str(_require(self.spec, "to", op="expr"))
        spec_type = parse_type(self.spec.get("type"), field=target)
        try:
            expression = Expression(str(_require(self.spec, "expr", op="expr")))
        except ExprError as exc:
            raise OperatorError(exc.kind, f"expr 语法错误：{exc.message}") from exc
        for name in expression.fields:
            if name not in schema:
                raise OperatorError("reference_error", f"expr 引用了未声明字段 {name!r}（C.2.5）")
        if target in schema:
            raise OperatorError("spec_invalid", f"expr.to={target!r} 与已有字段重名")
        if "default" in self.spec and self.spec["default"] is not None:
            try:
                check_value(self.spec["default"], spec_type, field=target)
            except TypeSpecError as exc:
                raise OperatorError("type_error", f"expr.default 与 type 不一致：{exc}") from exc
        self.expr = expression
        self._target = target
        self._type = spec_type
        return self._finish(
            schema.with_field(
                Field(target, spec_type, nullable=bool(self.spec.get("optional", False)) or self.spec.get("default") is None, source="expr")
            )
        )

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        target = self._target
        optional = bool(self.spec.get("optional", False))
        default = self.spec.get("default")
        out = []
        for index, row in enumerate(rows):
            try:
                value = (
                    self.expr.eval(row, schema, lenient=True, lookup=lookup, **_eval_kwargs(evaltx, row_ordinal=index, field_id=target))
                    if self.expr
                    else UNDEFINED
                )
            except ExprError as exc:
                raise OperatorError(exc.kind, str(exc.message)) from exc
            if value is UNDEFINED or value is None:
                # C.2.3：optional 时落 default（可能为 null），非 optional 视为失败。
                if optional or default is not None:
                    value = default
                else:
                    raise OperatorError(
                        "runtime_error", f"expr {self.spec.get('expr')!r} 求值为 undefined 且未声明 optional"
                    )
            try:
                value = check_value(value, self._type, field=target)
            except TypeSpecError as exc:
                raise OperatorError("type_error", str(exc)) from exc
            new_row = dict(row)
            new_row[target] = value
            out.append(new_row)
        return out


# ---- C.2.5 filter -------------------------------------------------------
@dataclass
class FilterOp(Operator):
    expr: Expression | None = None

    def __post_init__(self) -> None:
        self.op = "filter"
        self.shape = SHAPE_FILTER

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="filter")
        try:
            expression = Expression(str(_require(self.spec, "expr", op="filter")))
        except ExprError as exc:
            raise OperatorError(exc.kind, f"filter 表达式错误：{exc.message}") from exc
        for name in expression.fields:
            if name not in schema:
                raise OperatorError("reference_error", f"filter 引用了未声明字段 {name!r}")
        self.expr = expression
        return self._finish(schema)

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        out = []
        for index, row in enumerate(rows):
            try:
                verdict = (
                    self.expr.eval(row, schema, lenient=True, lookup=lookup, **_eval_kwargs(evaltx, row_ordinal=index, field_id=""))
                    if self.expr
                    else UNDEFINED
                )
            except ExprError as exc:
                raise OperatorError(exc.kind, exc.message) from exc
            # C.2.5：undefined 视为假（丢行），不是错误。
            if verdict is UNDEFINED or verdict is None or verdict is False:
                continue
            out.append(row)
        return out


# ---- C.2.6 expand -------------------------------------------------------
@dataclass
class ExpandOp(Operator):
    def __post_init__(self) -> None:
        self.op = "expand"
        self.shape = SHAPE_ONE_TO_MANY

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="expand")
        name = str(_require(self.spec, "field", op="expand"))
        schema.require(name, why="expand.field 必须已声明")
        element_type = parse_type(self.spec.get("element_type") or self.spec.get("type"), field=name)
        return self._finish(schema.with_field(Field(name, element_type, True), replace=True))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        name = str(self.spec["field"])
        out = []
        for row in rows:
            value = row.get(name)
            if not isinstance(value, (list, tuple)):
                raise OperatorError("type_error", f"expand.field={name!r} 不是数组（C.2.6）")
            for item in value:  # 空数组 → 该行不产出（C.2.6）
                new_row = dict(row)
                new_row[name] = item
                out.append(new_row)
        return out


# ---- C.2.7 aggregate ----------------------------------------------------
@dataclass
class AggregateOp(Operator):
    def __post_init__(self) -> None:
        self.op = "aggregate"
        self.shape = SHAPE_MANY_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="aggregate")
        target = str(_require(self.spec, "to", op="aggregate"))
        func = str(_require(self.spec, "func", op="aggregate")).lower()
        if func not in AGG_FUNCS:
            raise OperatorError("rejected", f"aggregate.func={func!r} 不在封闭集合 {AGG_FUNCS}（C.5 自定义聚合）")
        spec_type = parse_type(self.spec.get("type"), field=target)
        name = self.spec.get("field")
        if func != "count":
            if not name:
                raise OperatorError("spec_invalid", f"aggregate.func={func} 必须指定 field")
            src = schema.require(str(name), why="aggregate.field 必须已声明")
            if func in ("sum", "avg") and not src.type.aggregatable:
                raise OperatorError(
                    "type_error",
                    f"aggregate.{func} 不支持 {src.type.name}（C.2.7：decimal 不能聚合）",
                )
            if func in ("sum", "avg") and not spec_type.is_numeric:
                raise OperatorError("type_error", f"aggregate.{func} 的 type 必须是数值类型")
        elif name and str(name) not in schema:
            raise OperatorError("reference_error", f"aggregate.field={name!r} 未声明")
        if target in schema:
            raise OperatorError("spec_invalid", f"aggregate.to={target!r} 与已有字段重名")
        self._target = target
        self._func = func
        self._type = spec_type
        self._field = str(name) if name else None
        # many_to_one 的输出就是聚合结果本身：不许夹带非聚合字段（C.2.7）。
        return self._finish(Schema([Field(target, spec_type, True, source="aggregate")]))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        func, name, target = self._func, self._field, self._target
        if func == "count":
            if name is None:
                value: Any = len(rows)
            else:
                value = sum(1 for row in rows if row.get(name) is not None)
        else:
            values = [row.get(name) for row in rows if row.get(name) is not None]
            for item in values:
                if isinstance(item, bool) or not isinstance(item, (int, float, Decimal)):
                    raise OperatorError("type_error", f"aggregate.{func} 遇到非数值 {type(item).__name__}")
            if not values:
                value = 0 if func == "count" else None
            elif func == "sum":
                value = sum(values)
            elif func == "min":
                value = min(values)
            elif func == "max":
                value = max(values)
            else:
                value = sum(values) / len(values)
        if value is not None:
            try:
                value = check_value(value, self._type, field=target)
            except TypeSpecError as exc:
                raise OperatorError("type_error", str(exc)) from exc
        return [{target: value}]


# ---- C.2.4 lookup -------------------------------------------------------
#: 冻结执行器能力矩阵（附录 C `:5337-5338`）：每个策略实际支持哪些形态。
#: 缺一项就拒绝编译，绝不退化成「可空列 != null」或 `exists(all)` 近似命中判定。
#: 整行 one/first（上游扩展形态）本执行器没有实现，所以矩阵里没有 "row"——
#: 这正是「缺能力明确拒绝 build」要挡的形态；all 本来就是整行，只支持 "row"。
LOOKUP_CAPABILITIES: dict[str, frozenset[str]] = {
    "one": frozenset({"column", "hit"}),
    "first": frozenset({"column", "hit"}),
    "all": frozenset({"row", "hit"}),
}

#: 画布 lookup 的规范键闭集：第 4—6 参（predicate/row/...）不是本执行器能力。
LOOKUP_SPEC_KEYS = frozenset(
    {"base", "table", "key", "to", "mode", "strategy", "column", "type", "optional",
     "default", "on_fail", "hit"}
)


def require_lookup_capability(strategy: str, capability: str) -> None:
    """策略 → 能力的门禁；缺能力抛 `unsupported_capability`（拒绝 build）。"""
    supported = LOOKUP_CAPABILITIES.get(strategy, frozenset())
    if capability not in supported:
        raise OperatorError(
            "unsupported_capability",
            f"当前执行器不支持 lookup.strategy={strategy} 的 {capability} 能力"
            "（C.2.4.3：缺能力拒绝 build，不以可空列近似命中）",
        )


@dataclass
class LookupOp(Operator):
    """维表补列。`strategy` 决定多命中/未命中的语义（C.2.4.3）。

    解析器由调用方注入（`lookup=` 回调）：算子本身不做 IO，因为块内算子必须纯函数，
    IO 归属 connector/资源层。这样单测可以注入内存维表，生产注入资源快照查询。

    `hit`（可选）声明命中标志列：取值为布尔，表示「本次关联是否命中至少一行」。
    命中行但业务列是 NULL 时取值为 None、标志仍为 True —— 存在性判断不能拿
    nullable 列非空来近似（C.2.4.3 `:5336`）。
    """

    def __post_init__(self) -> None:
        self.op = "lookup"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="lookup")
        _check_forbidden(self.spec, op="lookup")
        # `op` 由冻结 spec 自带（build_operator 不会剥掉），不算参数。
        unknown = sorted(set(self.spec) - LOOKUP_SPEC_KEYS - {"op"})
        if unknown:
            raise OperatorError(
                "spec_invalid",
                f"lookup 不接受参数 {unknown}：画布 lookup 只有 "
                "base/table/key/to/mode/strategy/column/type/optional/on_fail/hit，"
                "第 4—6 参整行扩展不是本执行器能力（C.2.4.3）",
            )
        target = str(_require(self.spec, "to", op="lookup"))
        strategy = str(self.spec.get("strategy", "one")).lower()
        if strategy not in ("one", "first", "all"):
            raise OperatorError("spec_invalid", f"lookup.strategy 只能是 one/first/all，得到 {strategy!r}")
        mode = str(self.spec.get("mode", "strict")).lower()
        if mode not in ("strict", "loose"):
            raise OperatorError("spec_invalid", f"lookup.mode 只能是 strict/loose，得到 {mode!r}")
        column = self.spec.get("column")
        if strategy == "all":
            require_lookup_capability(strategy, "row")
            if column:
                raise OperatorError("spec_invalid", "lookup.strategy=all 必须取整行，不能指定 column")
            declared = self.spec.get("type")
            if declared not in (None, "", "list"):
                raise OperatorError("spec_invalid", "lookup.strategy=all 的输出是行集，type 只能写 list")
            # 为什么用 string 占位：平台类型系统（C.4）只有 7 个标量类型，没有容器类型。
            # strategy=all 的语义是「一组右表行」，不在标量类型体系里；这里用 source
            # 标记容器语义，值校验交给注入的解析器（C.2.4.3：all 未命中返回 []）。
            spec_type = TypeSpec("string")
        else:
            require_lookup_capability(strategy, "column")
            if not column:
                raise OperatorError("spec_invalid", f"lookup.strategy={strategy} 必须指定 column")
            spec_type = parse_type(self.spec.get("type"), field=target)
        hit_name = self.spec.get("hit")
        if hit_name is not None:
            require_lookup_capability(strategy, "hit")
            hit_name = str(hit_name)
            if not hit_name:
                raise OperatorError("spec_invalid", "lookup.hit 必须是非空字段名")
            if hit_name == target:
                raise OperatorError("spec_invalid", f"lookup.hit={hit_name!r} 不能与 lookup.to 相同")
            if hit_name in schema:
                raise OperatorError("spec_invalid", f"lookup.hit={hit_name!r} 与已有字段重名")
        for key in ("base", "table", "key"):
            _require(self.spec, key, op="lookup")
        if target in schema:
            raise OperatorError("spec_invalid", f"lookup.to={target!r} 与已有字段重名")
        self._target = target
        self._strategy = strategy
        self._mode = mode
        self._column = str(column) if column else None
        self._type = spec_type
        self._hit = hit_name
        self._key_names = [str(k) for k in _as_list(self.spec["key"])]
        for key_name in self._key_names:
            schema.require(key_name, why="lookup.key 必须已声明")
        out = schema.with_field(
            Field(
                target,
                spec_type,
                nullable=True,
                optional=bool(self.spec.get("optional", False)),
                source="lookup:all" if strategy == "all" else "lookup",
            )
        )
        if self._hit:
            out = out.with_field(
                Field(
                    self._hit,
                    TypeSpec("bool"),
                    nullable=False,
                    optional=False,
                    source="lookup:hit",
                )
            )
        return self._finish(out)

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        if lookup is None:
            raise OperatorError("rejected", "lookup 需要注入维表解析器（算子本身不做 IO）")
        base = str(self.spec["base"])
        table = str(self.spec["table"])
        out = []
        for row in rows:
            if len(self._key_names) == 1:
                key: Any = row.get(self._key_names[0])
            else:
                key = tuple(row.get(name) for name in self._key_names)
            hits = lookup(base, table, key) or []
            if isinstance(hits, dict):
                hits = [hits]
            hits = list(hits)
            if self._strategy == "one" and len(hits) > 1:
                raise OperatorError("runtime_error", f"lookup {table}.{key!r} 命中 {len(hits)} 行，strategy=one（C.2.4）")
            if self._strategy == "all":
                # C.2.4.3：all 保持解析器给出的稳定顺序；未命中是 []，不是 None。
                value: Any = [dict(hit) if isinstance(hit, dict) else hit for hit in hits]
            elif not hits:
                value = None  # C.2.4.3：未命中的单列取值 → None
            else:
                # first 取冻结稳定全序的首行（顺序由解析器保证，资源层按 ordinal 返回）。
                hit = hits[0]
                value = hit.get(self._column) if isinstance(hit, dict) else hit
            new_row = dict(row)
            new_row[self._target] = value
            if self._hit:
                # 命中标志取自 hits 本身，不看 value 是否为 None：命中行但该列为
                # NULL 时标志仍是 True（`:5336`）。
                new_row[self._hit] = bool(hits)
            out.append(new_row)
        return out


# ---- C.3 router ---------------------------------------------------------
@dataclass
class RouterOp(Operator):
    """按声明序首命中分流，不丢行、不改结构（C.3）。

    除文档的 `when|else + label + map` 形状外，还接受平台调用方常用的
    `cond + to + rows` 形状：`rows` 是**行数契约**，本块实际命中数与声明不符即拒绝。
    为什么要有行数契约：router 是唯一可能把行悄悄送错边界的算子，灰度发布时要靠
    `branch_hits` 对账；声明了就必须严格相等，否则等于给「静默丢行」开后门。
    """

    def __post_init__(self) -> None:
        self.op = "router"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        _check_on_fail(self.spec, op="router")
        judge = str(_require(self.spec, "field", op="router"))
        schema.require(judge, why="router.field 必须已声明（C.3 自检一）")
        branches = self.spec.get("branches")
        if not isinstance(branches, list) or not branches:
            raise OperatorError("spec_invalid", "router.branches 不能为空")
        compiled: list[dict[str, Any]] = []
        seen_conditions: list[str] = []
        for index, branch in enumerate(branches):
            if not isinstance(branch, dict):
                raise OperatorError("spec_invalid", f"router.branches[{index}] 必须是对象")
            is_else = bool(branch.get("else")) or str(branch.get("when", "")).lower() == "else"
            cond_text = branch.get("when", branch.get("cond"))
            label = branch.get("label", branch.get("to"))
            if is_else:
                if index != len(branches) - 1:
                    raise OperatorError("spec_invalid", "router 的 else 分支必须最后一条（C.3 自检三）")
                expression = None
            else:
                if not cond_text:
                    raise OperatorError("spec_invalid", f"router.branches[{index}] 缺少 when/cond")
                if not label:
                    raise OperatorError("spec_invalid", f"router.branches[{index}] 缺少 label/to 分支名")
                try:
                    expression = Expression(str(cond_text))
                except ExprError as exc:
                    raise OperatorError(exc.kind, f"router 条件错误：{exc.message}") from exc
                for name in expression.fields:
                    if name not in schema:
                        raise OperatorError("reference_error", f"router 条件引用了未声明字段 {name!r}")
                if str(cond_text) in seen_conditions:
                    raise OperatorError(
                        "spec_invalid", f"router 有两个分支的 when 完全相同：{cond_text!r}（C.3 自检四）"
                    )
                seen_conditions.append(str(cond_text))
            if is_else and not label:
                label = "else"
            mapping = branch.get("map") or branch.get("set") or {}
            if not isinstance(mapping, dict):
                raise OperatorError("spec_invalid", f"router.branches[{index}].map 必须是对象")
            overrides: dict[str, Expression] = {}
            for target_name, expr_text in mapping.items():
                if str(target_name) not in schema:
                    raise OperatorError(
                        "reference_error", f"router.map 的键 {target_name!r} 不在虚拟表内（C.3 自检二）"
                    )
                try:
                    overrides[str(target_name)] = Expression(str(expr_text))
                except ExprError as exc:
                    raise OperatorError(exc.kind, f"router.map 表达式错误：{exc.message}") from exc
            expected_rows = branch.get("rows")
            if expected_rows is not None and (not isinstance(expected_rows, int) or expected_rows < 0):
                raise OperatorError("spec_invalid", f"router.branches[{index}].rows 必须是非负整数")
            compiled.append(
                {
                    "label": str(label),
                    "expression": expression,
                    "overrides": overrides,
                    "rows": expected_rows,
                    "is_else": is_else,
                }
            )
        if not any(branch["is_else"] for branch in compiled):
            raise OperatorError("spec_invalid", "router 必须有 else 分支并放在最后（C.3 自检三）")
        self._judge = judge
        self._branches = compiled
        self.branch_hits: dict[str, int] = {}
        return self._finish(schema)

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        out = []
        hits: dict[str, int] = {branch["label"]: 0 for branch in self._branches}
        for index, row in enumerate(rows):
            chosen = None
            for branch in self._branches:
                if branch["is_else"]:
                    chosen = branch
                    break
                verdict = branch["expression"].eval(
                    row, schema, lenient=True, lookup=lookup, **_eval_kwargs(evaltx, row_ordinal=index, field_id="")
                )
                if verdict is UNDEFINED or verdict is None or verdict is False:
                    continue
                chosen = branch
                break
            if chosen is None:  # 编译期保证有 else，走到这里说明定义被改过
                raise OperatorError("runtime_error", "router 没有命中任何分支，且找不到 else")
            new_row = dict(row)
            for name, expression in chosen["overrides"].items():
                value = expression.eval(
                    row, schema, lenient=True, lookup=lookup, **_eval_kwargs(evaltx, row_ordinal=index, field_id=name)
                )
                # O04：覆盖值必须符合目标列声明类型与空值声明。不校验的话，字符串会一路
                # 写进 decimal/int 列，直到 sink 才炸（或被驱动悄悄转换），错误现场离这里很远。
                # 与 aggregate（`:401-405`）同口径：只认声明类型，不做隐式转换。
                if value is UNDEFINED:
                    # 已声明列在本块行里缺列时表达式求值为 UNDEFINED。把它写进行里等于把
                    # 「缺列」伪装成 null（`数织云DFC架构设计.md:5401`：缺列仍是结构错误）。
                    raise OperatorError(
                        "reference_error",
                        f"router.map 的 {name!r} 覆盖表达式在本块行内取不到值（UNDEFINED）："
                        f"缺列不是 null，不能写进行里",
                    )
                if value is None:
                    # `:5485`「nullable 也须显式赋 null」的另一面：非 nullable 列不能赋 null。
                    if not schema.get(name).nullable:
                        raise OperatorError(
                            "type_error",
                            f"{name}: 列声明 nullable=False，不接受 null（只有 nullable 列可显式赋 null）",
                        )
                else:
                    try:
                        value = check_value(value, schema.get(name).type, field=name)
                    except TypeSpecError as exc:
                        raise OperatorError("type_error", str(exc)) from exc
                new_row[name] = value
            hits[chosen["label"]] += 1
            out.append(new_row)
        for branch in self._branches:
            expected = branch["rows"]
            if expected is not None and hits[branch["label"]] != expected:
                raise OperatorError(
                    "rows_mismatch",
                    f"router 分支 {branch['label']!r} 声明 rows={expected}，实际命中 {hits[branch['label']]}（行数契约）",
                )
        self.branch_hits = hits
        return out


# ---- select / rename / cast / union / cleanse ---------------------------
@dataclass
class SelectOp(Operator):
    def __post_init__(self) -> None:
        self.op = "select"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        names = [str(n) for n in _as_list(_require(self.spec, "fields", op="select"))]
        if not names:
            raise OperatorError("spec_invalid", "select.fields 不能为空")
        for name in names:
            schema.require(name, why="select.fields 必须已声明")
        self._names = names
        return self._finish(schema.select(names))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        return [{name: row.get(name) for name in self._names} for row in rows]


@dataclass
class RenameOp(Operator):
    def __post_init__(self) -> None:
        self.op = "rename"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        if "map" in self.spec:
            mapping = self.spec["map"]
            if not isinstance(mapping, dict) or not mapping:
                raise OperatorError("spec_invalid", "rename.map 必须是非空对象")
        else:
            mapping = {str(_require(self.spec, "from", op="rename")): str(_require(self.spec, "to", op="rename"))}
        resolved: dict[str, str] = {}
        for old, new in mapping.items():
            schema.require(str(old), why="rename 源字段必须已声明")
            if str(new) in schema and str(new) != str(old):
                raise OperatorError("spec_invalid", f"rename 目标 {new!r} 与已有字段重名")
            resolved[str(old)] = str(new)
        if len(set(resolved.values())) != len(resolved):
            raise OperatorError("spec_invalid", "rename 有多个源映射到同一目标字段")
        self._map = resolved
        fields = []
        for item in schema.fields:
            new_name = resolved.get(item.name, item.name)
            fields.append(Field(new_name, item.type, item.nullable, item.optional, item.source))
        return self._finish(Schema(fields))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        out = []
        for row in rows:
            new_row: dict[str, Any] = {}
            for key, value in row.items():
                new_row[self._map.get(key, key)] = value
            out.append(new_row)
        return out


@dataclass
class CastOp(Operator):
    def __post_init__(self) -> None:
        self.op = "cast"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        if "fields" in self.spec:
            mapping = self.spec["fields"]
            if not isinstance(mapping, dict):
                raise OperatorError("spec_invalid", "cast.fields 必须是 {字段: 类型} 对象")
        else:
            mapping = {str(_require(self.spec, "field", op="cast")): _require(self.spec, "type", op="cast")}
        plan: dict[str, tuple[TypeSpec, TypeSpec]] = {}
        for name, raw_type in mapping.items():
            src = schema.require(str(name), why="cast 源字段必须已声明")
            dst = parse_type(raw_type, field=str(name))
            # C.4.4 兼容矩阵决定「哪些隐式转换能做」。矩阵外的组合（如 decimal→int）
            # 必须在编译期就拒：运行期才报会让块已经读过一遍源库，白跑一次副作用。
            if not compatible(src.type, dst):
                raise OperatorError("type_error", f"cast 不允许 {src.type} → {dst}（C.4.4 兼容矩阵）")
            plan[str(name)] = (src.type, dst)
        self._plan = plan
        fields = [Field(f.name, plan[f.name][1] if f.name in plan else f.type, f.nullable, f.optional, f.source) for f in schema.fields]
        return self._finish(Schema(fields))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        out = []
        for row in rows:
            new_row = dict(row)
            for name, (src, dst) in self._plan.items():
                try:
                    new_row[name] = cast_value(row.get(name), src, dst, field=name)
                except TypeSpecError as exc:
                    raise OperatorError("type_error", str(exc)) from exc
            out.append(new_row)
        return out


@dataclass
class UnionOp(Operator):
    """并集：只合并**结构相同**的入边（同名同序同类型）。

    为什么不做字段对齐：静默补齐/重排会让下游看到「有时是 5 列有时是 7 列」的块，
    类型校验和行数对账全部失效。要不同结构就先各自 select/rename 再 union。
    """

    def __post_init__(self) -> None:
        self.op = "union"
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema, *, branches: Sequence[Schema] = ()) -> Schema:
        self._branches = list(branches)
        for index, other in enumerate(self._branches):
            if other.names != schema.names:
                raise OperatorError(
                    "type_error", f"union 分支 {index} 字段名/顺序不同：{other.names} != {schema.names}"
                )
            for mine, theirs in zip(schema.fields, other.fields):
                if not compatible(theirs.type, mine.type):
                    raise OperatorError(
                        "type_error", f"union 分支 {index} 字段 {mine.name} 类型不兼容：{theirs.type} vs {mine.type}"
                    )
        return self._finish(schema)

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        return rows


def merge_batches(batches: Iterable[list[dict[str, Any]]], schema: Schema) -> list[dict[str, Any]]:
    """把同一 union 的多个入边块合并。调用方保证各块 schema 相同（compile 已校验）。"""
    out: list[dict[str, Any]] = []
    for batch in batches:
        for row in batch:
            out.append({name: row.get(name) for name in schema.names})
    return out


# ---- C.2.8 清洗链（不是算子，但同样在块内） ----------------------------
CLEANSE_ACTIONS = ("trim", "to_type", "required", "enum", "range")


@dataclass
class CleanseOp(Operator):
    """字段级清洗：按声明顺序执行，动作封闭（C.2.8）。

    `required` 默认 `fail_step`（抛错），其余默认 `nullify`——把非法值置空比整步失败
    更符合清洗的用途，但 `required` 例外：声明了必填还缺，就是数据源出问题。
    """

    def __post_init__(self) -> None:
        # 只认规范名 `clean`（C.1 业务形态）；旧拼写 `cleanse` 已按 12-04 合同删除兼容，
        # 产物里的写法。这里保留 spec 里的原拼写，两种都认，语义完全一致。
        self.op = str(self.spec.get("op") or self.spec.get("type") or "clean").lower()
        self.shape = SHAPE_ONE_TO_ONE

    def _compile(self, schema: Schema) -> Schema:
        name = str(_require(self.spec, "field", op="cleanse"))
        field = schema.require(name, why="cleanse.field 必须已声明")
        actions = self.spec.get("actions")
        if not isinstance(actions, list) or not actions:
            raise OperatorError("spec_invalid", "cleanse.actions 必须是非空数组")
        plan: list[tuple[str, dict[str, Any]]] = []
        for index, action in enumerate(actions):
            if not isinstance(action, dict):
                raise OperatorError("spec_invalid", f"cleanse.actions[{index}] 必须是对象")
            kind = str(action.get("action", action.get("do", ""))).lower()
            if kind not in CLEANSE_ACTIONS:
                raise OperatorError("spec_invalid", f"cleanse 动作 {kind!r} 不在 {CLEANSE_ACTIONS}（C.5 不做 regex）")
            on_fail = str(action.get("on_fail", "fail_step" if kind == "required" else "nullify"))
            if on_fail not in ("fail_step", "nullify", "drop_row"):
                raise OperatorError("spec_invalid", f"cleanse.on_fail 只接受 fail_step/nullify/drop_row")
            plan.append((kind, {**action, "on_fail": on_fail}))
        self._name = name
        self._plan = plan
        target_type = field.type
        for kind, action in plan:
            if kind == "to_type":
                target_type = parse_type(action.get("type"), field=name)
        return self._finish(schema.with_field(Field(name, target_type, field.nullable, field.optional, field.source), replace=True))

    def run(self, rows, schema, *, lookup=None, evaltx=None):
        out = []
        for row in rows:
            value = row.get(self._name)
            drop = False
            for kind, action in self._plan:
                try:
                    value = _cleanse_one(kind, action, value, schema, self._name)
                except OperatorError as exc:
                    if action["on_fail"] == "fail_step":
                        raise
                    if action["on_fail"] == "drop_row":
                        drop = True
                        break
                    value = None
            if drop:
                continue
            new_row = dict(row)
            new_row[self._name] = value
            out.append(new_row)
        return out


def _cleanse_one(kind: str, action: dict[str, Any], value: Any, schema: Schema, name: str) -> Any:
    if kind == "trim":
        if value is None:
            return None
        if not isinstance(value, str):
            raise OperatorError("type_error", f"trim 只能用于字符串（{name}）")
        return value.strip()
    if kind == "to_type":
        dst = parse_type(action.get("type"), field=name)
        src = schema.require(name).type
        try:
            return cast_value(value, src, dst, field=name)
        except TypeSpecError as exc:
            raise OperatorError("type_error", str(exc)) from exc
    if kind == "required":
        if value is None or (isinstance(value, str) and value == ""):
            raise OperatorError("runtime_error", f"required 字段 {name} 为空（C.2.8）")
        return value
    if kind == "enum":
        allowed = action.get("values") or action.get("enum") or []
        if value is None:
            return None
        if value not in allowed:
            raise OperatorError("runtime_error", f"字段 {name} 的值 {value!r} 不在枚举 {allowed}")
        return value
    low = action.get("min")
    high = action.get("max")
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise OperatorError("type_error", f"range 只能用于数值（{name}）")
    if low is not None and value < low:
        raise OperatorError("runtime_error", f"字段 {name} 的值 {value} 小于 {low}")
    if high is not None and value > high:
        raise OperatorError("runtime_error", f"字段 {name} 的值 {value} 大于 {high}")
    return value


def _as_list(value: Any) -> list[Any]:
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]


_OP_CLASSES: dict[str, type[Operator]] = {
    "direct": DirectOp,
    "const": ConstOp,
    "expr": ExprOp,
    "lookup": LookupOp,
    "filter": FilterOp,
    "expand": ExpandOp,
    "aggregate": AggregateOp,
    "router": RouterOp,
    "select": SelectOp,
    "rename": RenameOp,
    "cast": CastOp,
    "union": UnionOp,
    "clean": CleanseOp,
}


def build_operator(spec: dict[str, Any]) -> Operator:
    """按 spec 造算子（此时还不校验字段，校验在 `compile`）。"""
    if not isinstance(spec, dict):
        raise OperatorError("spec_invalid", f"算子定义必须是对象，得到 {type(spec).__name__}")
    op = str(spec.get("op") or spec.get("type") or "").lower()
    if not op:
        raise OperatorError("spec_invalid", f"算子缺少 op：{spec!r}")
    if op in FORBIDDEN_OPS:
        raise OperatorError("rejected", f"算子 {op!r} 属于 C.5 拒绝清单（跨块/两条流 join）")
    canonical = op
    if canonical not in _OP_CLASSES:
        if op.startswith("u."):
            # 用户算子（u.<owner>.<op_name>）的代码在 data/operators 下，由 sandbox 子进程试算，
            # 运行期没有内联执行路径。冻结产物里出现它要给运维一个能查的失败码，而不是含混的
            # 「未知算子」——后者会被当成 spec 写错，排查方向完全错。
            raise OperatorError(
                "unsupported_op",
                f"用户算子 {op!r} 暂无可内联的执行路径（运行期只编译内置算子）",
            )
        raise OperatorError("spec_invalid", f"未知算子 {op!r}（可用：{', '.join(KNOWN_OPS)}）")
    _check_forbidden(spec, op=op)
    return _OP_CLASSES[canonical](spec=dict(spec))