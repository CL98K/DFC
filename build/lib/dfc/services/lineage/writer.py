"""字段级血缘回填：静态解析 + 落库（架构设计 §6.3.7「字段级血缘怎么产出」）。

**为什么是静态解析**：`schema_sha1` 只回答「这块是哪个版本模型算的」，回答不了
「`customer_name` 来自哪张源表哪个字段」。后者靠把模型包里的算子链（`io_contract`
+ 每 step 的 schema / operator spec）和 release 冻结快照里的 `read` / `write`
对起来，沿着 DAG 拓扑序把结果字段一路追回源表列。运行期不采集字段映射。

**数据来源**（全部只读现有表，不加迁移）：

- `dfc_flow_release.snapshot_json`：冻结快照，每个 node 有 `kind`
  (`extract|transform|load`)、`model_ref` (`model_id@version`)、`inputs`、
  `read{ds_id,table,sql}` / `write{ds_id,table,mapping}`。
- `dfc_package.manifest_json`：模型包，`steps` 是 `{step_id: {operators, input_schema,
  output_schema}}`（插入序即编译期拓扑序），另有 `io_contract{entry,exit}`。
- `dfc_ds_column`：源表列（`read.table` 对应的真实列）。
- `dfc_datasource` / `dfc_ds_table`：解析 `lookup` 的 `base` 与目标表标签。

**产出**：

- `dfc_lineage_field(release_id, step_id, out_field, source_kind, source_identity,
  src_ds_id, src_table, src_field, expr, kind)`。
- 解析不出的一律进 `dfc_lineage_unknown(release_id, step_id, field_name, reason)`。

**字段标识口径**（决定 `GET /lineage` 能不能把链串起来）：每一步的输出字段记作
`<step_id>.<字段名>`（本模块以 step 作「逻辑表标签」，保证同一 release 内唯一，
不会串错行），`load` step 的输出字段记作 `<目标表>.<目标列>` —— 这才是用户看的
「结果字段」。因此每一行的 `src_table` / `src_field` 指回**上一个 step 的输出
字段**，最后一个 `extract` 行指回物理源表的 `schema.table` / 列。展示层
（`lineage.py::_walk`）正是靠 `src_table.src_field` 逐跳回溯的。

**纪律：宁可少一条线，不能多一条错线。** 任何不确定的情形（`expand` 1:N、
`aggregate` 多对一、`lookup` 取整行、表达式里带 `$lookup`、`read.sql` 投影解析
不出、缺 `dfc_ds_column` / 缺包 `manifest`、算子不认识）都只写 unknown，不猜。
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field as dc_field
from typing import Any

from dfc.runtime.operators.expr import ExprError, Expression

from dfc.services.lineage.lineage import MANUAL_PREFIX, release_id_of

log = logging.getLogger(__name__)

# ---- unknown 原因 -------------------------------------------------------
# 能被 `lineage.reason_label` 翻译成中文的用机器词，其余直接写中文说明。
REASON_INLINE_PYTHON = "inline_python"  # → 内联 Python
REASON_EXPAND = "expand"  # → expand 展开
REASON_DYNAMIC = "dynamic_path"  # → 动态路径
REASON_AGGREGATE = "aggregate 聚合（多对一），静态无法追溯到具体源行"
REASON_LOOKUP_ALL = "lookup 取整行（strategy=all），静态无法判定目标列"
REASON_LOOKUP_NO_COLUMN = "lookup 缺 column，静态无法判定目标列"
REASON_SQL = "read.sql 投影静态解析不出列映射"
REASON_NO_COLUMNS = "数据源未登记该表列（dfc_ds_column），静态无法解析"
REASON_NO_MANIFEST = "缺模型包 manifest，静态无法解析算子链"
REASON_NO_INPUT = "上游字段静态无法解析，原因未知"
REASON_BAD_EXPR = "表达式静态解析失败"
REASON_LOOKUP_CALL = "$lookup 维表参数非常量，静态无法解析"
REASON_BAD_SPEC = "算子参数不完整，静态无法解析"

KIND_DIRECT = "direct"
KIND_LOOKUP = "lookup"

#: `dfc_lineage_field.source_kind` 词表（DDL CHECK）。
SOURCE_FIELD = "field"
SOURCE_CONSTANT = "constant"


# ---- 静态来源记录 ------------------------------------------------------
@dataclass(frozen=True)
class _Prov:
    """一个字段的一处来源。

    `source_kind='field'` 时：`src_table` / `src_field` 是**上一个 step 的输出字段**
    （最后一段是物理源表的 `schema.table` / 列）；`source_kind='constant'` 时只有
    `expr`（常量展示值）。
    """

    src_table: str = ""
    src_field: str = ""
    ds_id: str = ""
    kind: str = KIND_DIRECT
    expr: str = ""
    source_kind: str = SOURCE_FIELD


@dataclass
class _Field:
    """一步里某个输出字段的解析结果：有 `origins` 即可落血缘，否则只有 `reason`。"""

    origins: list[_Prov] = dc_field(default_factory=list)
    reason: str = ""

    @property
    def known(self) -> bool:
        return bool(self.origins) and not self.reason


# ---- 名称工具 ----------------------------------------------------------
def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _json_obj(raw: Any, *, what: str) -> dict[str, Any]:
    """`snapshot_json` / `manifest_json` 在库里是 TEXT，兼容已解析成 dict 的情况。"""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    if not isinstance(raw, str) or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError) as exc:
        log.warning("%s 不是合法 JSON，血缘回填跳过该份数据：%s", what, exc)
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _table_label(schema_name: str, table_name: str) -> str:
    return f"{schema_name}.{table_name}" if schema_name else table_name


# ---- 数据源列 ----------------------------------------------------------
def _table_columns(
    columns: list[dict[str, Any]], ds_id: str, table: str
) -> tuple[str, list[str]] | None:
    """按 `read.table` 找源表：返回 (含 schema 的表标签, 列名列表) 或 None。

    `read.table` 既可以写 `schema.table`，也可以只写表名；两者都认，优先精确匹配。
    """
    table = _text(table)
    ds_id = _text(ds_id)
    if not ds_id or not table:
        return None
    exact: dict[str, list[tuple[int, str]]] = {}
    loose: dict[str, list[tuple[int, str]]] = {}
    for row in columns:
        if _text(row.get("ds_id")) != ds_id:
            continue
        name = _text(row.get("table_name"))
        if not name:
            continue
        label = _table_label(_text(row.get("schema_name")), name)
        bucket = exact if table == label else (loose if table == name else None)
        if bucket is None:
            continue
        col = _text(row.get("col_name"))
        if not col:
            continue
        bucket.setdefault(label, []).append((int(row.get("ordinal") or 0), col))
    chosen = exact or loose
    if not chosen:
        return None
    label = sorted(chosen)[0]
    return label, [col for _, col in sorted(chosen[label])]


def _split_projection(body: str) -> list[str]:
    """按顶层逗号切投影项（括号内的逗号不切）。"""
    items: list[str] = []
    depth = 0
    buf: list[str] = []
    for ch in body:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        if ch == "," and depth == 0:
            items.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    if buf:
        items.append("".join(buf))
    return [item.strip() for item in items if item.strip()]


_COLUMN_RE = re.compile(
    r"^([A-Za-z_][\w\.]*)(?:\s+as\s+([A-Za-z_]\w*)|\s+([A-Za-z_]\w*))?$", re.IGNORECASE
)


def _projection(sql: str, table_columns: list[str]) -> list[tuple[str, str]] | None:
    """把 `read.sql` 的 SELECT 投影解析成 `[(输出字段名, 源列名)]`；解析不出返回 None。"""
    text = _text(sql)
    if not text:
        return [(col, col) for col in table_columns]
    match = re.search(r"\bselect\b(.*?)\bfrom\b", text, re.IGNORECASE | re.DOTALL)
    if not match:
        return None
    body = match.group(1).strip()
    if body[:8].lower() == "distinct":
        body = body[8:].strip()
    if not body:
        return None
    pairs: list[tuple[str, str]] = []
    for item in _split_projection(body):
        # 函数调用 / 星号 / 复杂子表达式：不猜。
        if "(" in item or "*" in item:
            return None
        m = _COLUMN_RE.match(item)
        if not m:
            return None
        src = m.group(1).split(".")[-1]
        pairs.append((m.group(2) or m.group(3) or src, src))
    return pairs or None


# ---- 表达式 ------------------------------------------------------------
def _expr_fields(text: str) -> list[str] | None:
    """表达式引用的字段名；解析失败返回 None（调用方记 unknown）。"""
    source = _text(text)
    if not source:
        return None
    try:
        expr = Expression(source)
    except ExprError:
        return None
    if "$lookup" in source.lower():
        return None  # 维表参数无法静态解析
    out: list[str] = []
    for name in expr.fields:
        if name and name not in out:
            out.append(name)
    return out or None


def _map_join(fields: list[str]) -> str:
    return " + ".join(f"$.{name}" for name in fields)


# ---- 行 / 环境 ---------------------------------------------------------
def _row(step_id: str, out_field: str, prov: _Prov) -> dict[str, Any]:
    if prov.source_kind == SOURCE_CONSTANT:
        return {
            "step_id": step_id,
            "out_field": out_field,
            "source_kind": SOURCE_CONSTANT,
            "source_identity": "constant",
            "src_ds_id": None,
            "src_table": None,
            "src_field": None,
            "expr": prov.expr or "常量",
            "kind": KIND_DIRECT,
        }
    return {
        "step_id": step_id,
        "out_field": out_field,
        "source_kind": SOURCE_FIELD,
        "source_identity": f"field:{prov.ds_id}:{prov.src_table}:{prov.src_field}",
        "src_ds_id": prov.ds_id or "",
        "src_table": prov.src_table,
        "src_field": prov.src_field,
        "expr": prov.expr or "",
        "kind": prov.kind,
    }


def _emit(
    step_id: str,
    tag: str,
    env: dict[str, _Field],
    rows: list[dict[str, Any]],
    unknown: list[dict[str, Any]],
) -> None:
    """把一步的最终字段集合落成血缘行 / unknown 行。"""
    for name in sorted(env):
        item = env[name]
        if not item.known:
            unknown.append(
                {
                    "step_id": step_id,
                    "field_name": name,
                    "reason": item.reason or REASON_DYNAMIC,
                }
            )
            continue
        for prov in item.origins:
            rows.append(_row(step_id, f"{tag}.{name}", prov))


def _relabel(env: dict[str, _Field], parent: str) -> dict[str, _Field]:
    """把上游 env 改写成「本步的输入字段」：`src_table` 指回**上游 step 的标签**。

    `lineage.py::_walk` 靠 `src_table.src_field` 字面等于上游某条血缘行的 `out_field`
    来串链，所以这里必须写上游 step 的标签（`s1` → `s1.order_no`），不能写本步。
    """
    out: dict[str, _Field] = {}
    for name, item in env.items():
        if not item.known:
            out[name] = _Field(reason=item.reason or REASON_DYNAMIC)
            continue
        out[name] = _Field(
            origins=[
                _Prov(
                    src_table=parent,
                    src_field=name,
                    ds_id=prov.ds_id,
                    kind=prov.kind,
                    expr=f"$.{name}",
                )
                for prov in item.origins
            ]
        )
    return out


def _merge_env(envs: list[dict[str, _Field]]) -> dict[str, _Field]:
    """扇入合并：同名字段来自多个上游 → 多条来源（各自带上游标签）。"""
    merged: dict[str, _Field] = {}
    for env in envs:
        for name, item in env.items():
            target = merged.setdefault(name, _Field())
            if item.reason:
                target.reason = item.reason
            target.origins.extend(item.origins)
    return merged


# ---- 各 step 的静态解析 ------------------------------------------------
def _plan_extract(
    step_id: str,
    node: dict[str, Any],
    columns: list[dict[str, Any]],
) -> dict[str, _Field]:
    read = node.get("read")
    read = read if isinstance(read, dict) else {}
    ds_id = _text(read.get("ds_id"))
    table = _text(read.get("table"))
    found = _table_columns(columns, ds_id, table)
    if found is None:
        log.info("血缘：源表 %s/%s 没有 dfc_ds_column 记录，跳过该 step", ds_id, table)
        return {}
    label, cols = found
    pairs = _projection(read.get("sql"), cols)
    if pairs is None:
        return {col: _Field(reason=REASON_SQL) for col in cols}
    return {
        out_name: _Field(
            origins=[
                _Prov(
                    src_table=label,
                    src_field=src_col,
                    ds_id=ds_id,
                    kind=KIND_DIRECT,
                    expr=f"$.{src_col}",
                )
            ]
        )
        for out_name, src_col in pairs
    }


def _manifest_steps(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    steps = manifest.get("steps")
    if isinstance(steps, dict):
        out: list[dict[str, Any]] = []
        for key, value in steps.items():  # dict 插入序 = 编译期拓扑序
            if isinstance(value, dict):
                item = dict(value)
                item.setdefault("step_id", key)
                out.append(item)
        return out
    if isinstance(steps, list):
        return [item for item in steps if isinstance(item, dict)]
    return []


def _lookup_specs(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for step in _manifest_steps(manifest):
        ops = step.get("operators")
        if not isinstance(ops, list):
            continue
        for spec in ops:
            if isinstance(spec, dict) and _text(spec.get("op")).lower() == "lookup":
                out.append(spec)
    return out


def _apply_operator(
    spec: Any,
    env: dict[str, _Field],
    *,
    base_ds: dict[str, str],
) -> dict[str, _Field]:
    """按算子语义改写字段来源；不确定就整片记 unknown（宁可少一条线）。"""
    if not isinstance(spec, dict):
        return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
    op = _text(spec.get("op")).lower()
    out = dict(env)

    if op in ("filter", "cast", "cleanse", "union"):
        return out

    if op == "direct":
        src = _text(spec.get("from"))
        dst = _text(spec.get("to"))
        if not src or not dst:
            return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
        item = env.get(src)
        out.pop(src, None)
        out[dst] = item if item is not None else _Field(reason=REASON_NO_INPUT)
        return out

    if op == "const":
        dst = _text(spec.get("to"))
        if not dst:
            return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
        value = spec.get("value")
        out[dst] = _Field(
            origins=[
                _Prov(
                    source_kind=SOURCE_CONSTANT,
                    expr=str(value) if value is not None else "常量",
                )
            ]
        )
        return out

    if op == "expr":
        dst = _text(spec.get("to"))
        refs = _expr_fields(_text(spec.get("expr")))
        if not dst or refs is None:
            if dst:
                out[dst] = _Field(reason=REASON_BAD_EXPR)
                return out
            return {name: _Field(reason=REASON_BAD_EXPR) for name in env}
        origins: list[_Prov] = []
        reason = ""
        for ref in refs:
            item = env.get(ref)
            if item is None or not item.known:
                reason = (item.reason if item is not None and item.reason else REASON_NO_INPUT)
                break
            origins.extend(item.origins)
        if reason:
            out[dst] = _Field(reason=reason)
            return out
        out[dst] = _Field(
            origins=[
                _Prov(
                    src_table=prov.src_table,
                    src_field=prov.src_field,
                    ds_id=prov.ds_id,
                    kind=prov.kind,
                    expr=_text(spec.get("expr")),
                )
                for prov in origins
            ]
        )
        return out

    if op == "lookup":
        dst = _text(spec.get("to"))
        base = _text(spec.get("base"))
        table = _text(spec.get("table"))
        column = _text(spec.get("column"))
        strategy = _text(spec.get("strategy")).lower() or "one"
        keys = spec.get("key")
        key = keys[0] if isinstance(keys, list) and keys else _text(keys)
        if not dst:
            return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
        if strategy == "all":
            out[dst] = _Field(reason=REASON_LOOKUP_ALL)
            return out
        if not base or not table or not column:
            out[dst] = _Field(reason=REASON_LOOKUP_NO_COLUMN if base and table else REASON_BAD_SPEC)
            return out
        ds_id = base_ds.get(base) or base
        out[dst] = _Field(
            origins=[
                _Prov(
                    src_table=f"{base}.{table}",
                    src_field=column,
                    ds_id=ds_id,
                    kind=KIND_LOOKUP,
                    expr=f"$lookup({base}.{table}[{key}]).{column}" if key else f"$lookup({base}.{table}).{column}",
                )
            ]
        )
        return out

    if op == "expand":
        name = _text(spec.get("field"))
        if name:
            out[name] = _Field(reason=REASON_EXPAND)
            return out
        return {field: _Field(reason=REASON_EXPAND) for field in env}

    if op == "aggregate":
        target = _text(spec.get("to"))
        if not target:
            return {}
        # many_to_one：输出只剩 target，其它字段一并消失；target 本身也追不到具体源行。
        return {target: _Field(reason=REASON_AGGREGATE)}

    if op == "select":
        names = spec.get("fields")
        if not isinstance(names, list) or not names:
            return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
        out = {}
        for raw in names:
            name = _text(raw)
            if not name:
                continue
            item = env.get(name)
            out[name] = item if item is not None else _Field(reason=REASON_NO_INPUT)
        return out

    if op == "rename":
        mapping = spec.get("map")
        pairs: list[tuple[str, str]] = []
        if isinstance(mapping, dict) and mapping:
            pairs = [(_text(old), _text(new)) for old, new in mapping.items()]
        elif _text(spec.get("from")) and _text(spec.get("to")):
            pairs = [(_text(spec.get("from")), _text(spec.get("to")))]
        if not pairs:
            return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
        out = dict(env)
        for old, new in pairs:
            if not old or not new:
                return {name: _Field(reason=REASON_BAD_SPEC) for name in env}
            item = out.pop(old, None)
            out[new] = item if item is not None else _Field(reason=REASON_NO_INPUT)
        return out

    if op == "router":
        for branch in spec.get("branches") or []:
            if not isinstance(branch, dict):
                continue
            overrides = branch.get("map") if isinstance(branch.get("map"), dict) else branch.get("set")
            if not isinstance(overrides, dict):
                continue
            for name, raw in overrides.items():
                target = _text(name)
                if not target:
                    continue
                refs = _expr_fields(_text(raw))
                if refs is None:
                    out[target] = _Field(reason=REASON_BAD_EXPR)
                    continue
                origins: list[_Prov] = []
                reason = ""
                for ref in refs:
                    item = out.get(ref)
                    if item is None or not item.known:
                        reason = item.reason if item is not None and item.reason else REASON_NO_INPUT
                        break
                    origins.extend(item.origins)
                if reason:
                    out[target] = _Field(reason=reason)
                else:
                    out[target] = _Field(
                        origins=[
                            _Prov(
                                src_table=prov.src_table,
                                src_field=prov.src_field,
                                ds_id=prov.ds_id,
                                kind=prov.kind,
                                expr=_text(raw),
                            )
                            for prov in origins
                        ]
                    )
        return out

    # 不认识的算子 → 当前所有字段一律断链，不外推。
    return {name: _Field(reason=f"算子 {op or '未知'} 静态无法解析") for name in env}


def _plan_transform(
    step_id: str,
    node: dict[str, Any],
    input_env: dict[str, _Field],
    manifests: dict[str, dict[str, Any]],
    base_ds: dict[str, str],
) -> dict[str, _Field]:
    model_ref = _text(node.get("model_ref"))
    manifest = manifests.get(model_ref) or {}
    steps = _manifest_steps(manifest)
    if not steps:
        log.info("血缘：模型包 %s 缺 manifest，transform step %s 无法解析", model_ref, step_id)
        return {name: _Field(reason=REASON_NO_MANIFEST) for name in input_env}
    env = dict(input_env)
    for step in steps:
        ops = step.get("operators")
        if not isinstance(ops, list):
            continue
        for spec in ops:
            env = _apply_operator(spec, env, base_ds=base_ds)
    return env


def _plan_load(
    step_id: str,
    node: dict[str, Any],
    input_env: dict[str, _Field],
    columns: list[dict[str, Any]],
) -> tuple[dict[str, _Field], str]:
    write = node.get("write")
    write = write if isinstance(write, dict) else {}
    ds_id = _text(write.get("ds_id"))
    table = _text(write.get("table"))
    mapping = write.get("mapping")
    found = _table_columns(columns, ds_id, table)
    tag = found[0] if found else table
    if not isinstance(mapping, dict) or not mapping:
        return {}, tag
    env: dict[str, _Field] = {}
    for raw_src, raw_dst in sorted(mapping.items()):
        src = _text(raw_src)
        dst = _text(raw_dst) or src
        item = input_env.get(src)
        if item is not None and item.known:
            env[dst] = _Field(origins=list(item.origins))
            continue
        refs = _expr_fields(src)
        if refs:
            # mapping 的值理论上应是模型输出字段名；带表达式时按依赖静态追。
            origins: list[_Prov] = []
            reason = ""
            for ref in refs:
                dep = input_env.get(ref)
                if dep is None or not dep.known:
                    reason = dep.reason if dep is not None and dep.reason else REASON_NO_INPUT
                    break
                origins.extend(dep.origins)
            if not reason:
                env[dst] = _Field(
                    origins=[
                        _Prov(
                            src_table=prov.src_table,
                            src_field=prov.src_field,
                            ds_id=prov.ds_id,
                            kind=prov.kind,
                            expr=src,
                        )
                        for prov in origins
                    ]
                )
                continue
            env[dst] = _Field(reason=reason)
            continue
        env[dst] = _Field(reason=item.reason if item is not None and item.reason else REASON_NO_INPUT)
    return env, tag


# ---- 拓扑序 ------------------------------------------------------------
def _node_id(node: dict[str, Any]) -> str:
    return _text(node.get("step_id"))


def _node_parents(node: dict[str, Any], edges: list[Any], known: set[str]) -> list[str]:
    out: list[str] = []
    for ref in node.get("inputs") or []:
        parent = _text(ref.get("from")) if isinstance(ref, dict) else _text(ref)
        if parent and parent in known and parent not in out:
            out.append(parent)
    if out or not edges:
        return out
    step_id = _node_id(node)
    for edge in edges:
        if not isinstance(edge, dict):
            continue
        parent = _text(edge.get("from"))
        if _text(edge.get("to")) == step_id and parent in known and parent not in out:
            out.append(parent)
    return out


def _topo_order(nodes: list[dict[str, Any]], edges: list[Any]) -> list[dict[str, Any]]:
    """按 `inputs` / `edges` 求拓扑序（父先子后）；环或悬空边退化为快照顺序。"""
    order_ids = [_node_id(node) for node in nodes]
    known = {sid for sid in order_ids if sid}
    by_id = {_node_id(node): node for node in nodes if _node_id(node)}
    state: dict[str, int] = {}
    ordered: list[dict[str, Any]] = []

    def visit(step_id: str) -> None:
        if state.get(step_id) == 2 or state.get(step_id) == 1:
            return
        state[step_id] = 1
        for parent in _node_parents(by_id[step_id], edges, known):
            visit(parent)
        state[step_id] = 2
        ordered.append(by_id[step_id])

    for step_id in order_ids:
        if step_id:
            visit(step_id)
    return ordered


# ---- 计划 --------------------------------------------------------------
def plan_release(
    *,
    snapshot: dict[str, Any],
    manifests: dict[str, dict[str, Any]],
    columns: list[dict[str, Any]],
    base_ds: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """纯函数：把冻结快照 + 包 manifest + 数据源列算成 (血缘行, unknown 行)。"""
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        return [], []
    edges = snapshot.get("edges") if isinstance(snapshot.get("edges"), list) else []
    base_ds = base_ds or {}
    pure = [node for node in nodes if isinstance(node, dict) and _node_id(node)]
    known_ids = {_node_id(node) for node in pure}
    rows: list[dict[str, Any]] = []
    unknown: list[dict[str, Any]] = []
    env_out: dict[str, dict[str, _Field]] = {}
    label_out: dict[str, str] = {}

    for node in _topo_order(pure, edges):
        step_id = _node_id(node)
        kind = _text(node.get("kind")).lower()
        parents = _node_parents(node, edges, known_ids)
        input_env = _merge_env(
            [_relabel(env_out[parent], label_out.get(parent) or parent) for parent in parents if parent in env_out]
        )

        if kind == "extract":
            env = _plan_extract(step_id, node, columns)
            label = step_id
        elif kind == "transform":
            env = _plan_transform(step_id, node, input_env, manifests, base_ds)
            label = step_id
        elif kind == "load":
            env, label = _plan_load(step_id, node, input_env, columns)
            label = label or step_id
        else:
            log.info("血缘：step %s 的 kind=%r 不认识，跳过", step_id, kind)
            env = {}
            label = step_id

        _emit(step_id, label, env, rows, unknown)
        env_out[step_id] = env
        label_out[step_id] = label

    return rows, unknown


# ---- 读库 --------------------------------------------------------------
async def _load_snapshot(db: Any, flow_id: str, release: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    if row is None:
        return {}
    return _json_obj(row.get("snapshot_json"), what=f"release {flow_id}@{release} 的快照")


async def _load_manifests(db: Any, refs: list[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for ref in refs:
        model_id, _, version = ref.rpartition("@")
        if not model_id or not version:
            continue
        row = await db.fetch_one(
            "SELECT manifest_json FROM dfc_package WHERE model_id = %s AND version = %s",
            (model_id, version),
        )
        if row is None:
            log.info("血缘：模型包 %s 不存在（dfc_package），其 transform step 无法解析", ref)
            continue
        out[ref] = _json_obj(row.get("manifest_json"), what=f"模型包 {ref} 的 manifest")
    return out


async def _load_columns(db: Any, ds_ids: list[str]) -> list[dict[str, Any]]:
    if not ds_ids:
        return []
    marks = ", ".join(["%s"] * len(ds_ids))
    sql = (
        "SELECT ds_id, schema_name, table_name, col_name, ordinal FROM dfc_ds_column "
        f"WHERE ds_id IN ({marks}) ORDER BY ds_id ASC, schema_name ASC, table_name ASC, ordinal ASC"
    )
    return list(await db.fetch_all(sql, tuple(ds_ids)) or [])


async def _load_base_ds(db: Any) -> dict[str, str]:
    """lookup 的 `base` → ds_id：id / name / db_name 都能对上。"""
    rows = await db.fetch_all("SELECT id, name, db_name FROM dfc_datasource ORDER BY id ASC")
    out: dict[str, str] = {}
    for row in rows or []:
        ds_id = _text(row.get("id"))
        if not ds_id:
            continue
        out.setdefault(ds_id, ds_id)
        for alias in (_text(row.get("name")), _text(row.get("db_name"))):
            if alias:
                out.setdefault(alias, ds_id)
    return out


def _collect_ds_ids(nodes: list[dict[str, Any]], manifests: dict[str, dict[str, Any]]) -> list[str]:
    ids: set[str] = set()
    for node in nodes:
        if not isinstance(node, dict):
            continue
        for key in ("read", "write"):
            spec = node.get(key)
            if isinstance(spec, dict):
                ds_id = _text(spec.get("ds_id"))
                if ds_id:
                    ids.add(ds_id)
    for manifest in manifests.values():
        for spec in _lookup_specs(manifest):
            base = _text(spec.get("base"))
            if base:
                ids.add(base)
    return sorted(ids)


# ---- 落库 --------------------------------------------------------------
async def backfill_release(db: Any, *, flow_id: str, release: str) -> dict[str, Any]:
    """静态解析某个 release 的字段级血缘并落库（幂等）；返回写入统计。

    只做「本 release + 本 release 里出现的 step」范围：先删掉这些 step 的自动行再插，
    人工补录行（`expr` / `reason` 以 `人工补录：` 开头）一律保留，重跑不会冲掉。
    """
    release_id = release_id_of(flow_id, release)
    stats: dict[str, Any] = {
        "release_id": release_id,
        "steps": 0,
        "fields": 0,
        "unknown": 0,
    }
    if not release_id:
        return stats
    snapshot = await _load_snapshot(db, flow_id, release)
    nodes = [n for n in (snapshot.get("nodes") or []) if isinstance(n, dict)]
    if not nodes:
        log.info("血缘回填：release %s 没有冻结快照节点，跳过", release_id)
        return stats

    refs = sorted({_text(node.get("model_ref")) for node in nodes if _text(node.get("model_ref"))})
    manifests = await _load_manifests(db, refs)
    base_ds = await _load_base_ds(db)
    ds_ids = _collect_ds_ids(nodes, manifests)
    columns = await _load_columns(db, ds_ids)

    rows, unknown = plan_release(
        snapshot=snapshot, manifests=manifests, columns=columns, base_ds=base_ds
    )

    step_ids = sorted({_node_id(node) for node in nodes if _node_id(node)})
    rows = sorted(rows, key=lambda row: (row["step_id"], row["out_field"], row["source_identity"]))
    unknown = sorted(unknown, key=lambda row: (row["step_id"], row["field_name"]))

    guard = f"{MANUAL_PREFIX}%"
    async with db.transaction() as conn:
        for step_id in step_ids:
            await conn.execute(
                "DELETE FROM dfc_lineage_field WHERE release_id = %s AND step_id = %s "
                "AND (expr IS NULL OR expr NOT LIKE %s)",
                (release_id, step_id, guard),
            )
            await conn.execute(
                "DELETE FROM dfc_lineage_unknown WHERE release_id = %s AND step_id = %s "
                "AND reason NOT LIKE %s",
                (release_id, step_id, guard),
            )
        for row in rows:
            await conn.execute(
                "INSERT INTO dfc_lineage_field (release_id, step_id, out_field, source_kind, "
                "source_identity, src_ds_id, src_table, src_field, expr, kind) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (release_id, step_id, out_field, source_identity) DO NOTHING",
                (
                    release_id,
                    row["step_id"],
                    row["out_field"],
                    row["source_kind"],
                    row["source_identity"],
                    row["src_ds_id"],
                    row["src_table"],
                    row["src_field"],
                    row["expr"],
                    row["kind"],
                ),
            )
        for item in unknown:
            await conn.execute(
                "INSERT INTO dfc_lineage_unknown (release_id, step_id, field_name, reason) "
                "VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (release_id, step_id, field_name) DO NOTHING",
                (release_id, item["step_id"], item["field_name"], item["reason"]),
            )

    stats["steps"] = len(step_ids)
    stats["fields"] = len(rows)
    stats["unknown"] = len(unknown)
    log.info(
        "血缘回填：release=%s steps=%s fields=%s unknown=%s",
        release_id,
        stats["steps"],
        stats["fields"],
        stats["unknown"],
    )
    return stats


async def backfill_for_execution(db: Any, execution_id: str) -> dict[str, Any]:
    """按执行回填：从 `dfc_execution` 取 flow/release，再走 `backfill_release`。"""
    row = await db.fetch_one(
        "SELECT flow_id, release FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    if row is None:
        log.warning("血缘回填：执行 %s 不存在，跳过", execution_id)
        return {"release_id": "", "steps": 0, "fields": 0, "unknown": 0}
    return await backfill_release(
        db, flow_id=_text(row.get("flow_id")), release=_text(row.get("release"))
    )


__all__ = [
    "REASON_AGGREGATE",
    "REASON_DYNAMIC",
    "REASON_EXPAND",
    "REASON_INLINE_PYTHON",
    "REASON_LOOKUP_ALL",
    "REASON_NO_COLUMNS",
    "REASON_NO_MANIFEST",
    "REASON_SQL",
    "backfill_for_execution",
    "backfill_release",
    "plan_release",
]