"""DCG 编译：模型草稿 → 冻结包 + 三个指纹（架构设计 §4.13、§4.14）。

为什么编译与执行必须分开：

- 能在冻结期拒的错一定要在冻结期拒（附录 C.5）。运行期才发现「算子引用了不存在的列」
  意味着块已经从源库读出来了、可能已经往 target 写过一遍，副作用没法撤。
- step 子进程只认冻结产物（`dfc/runtime/operators/bridge.py`），不读草稿、不连元库
  （§2.4 依赖方向：`runtime → operators`，草稿在服务层）。

编译单元的切法（§4.2 不变量 2/3）：**一层 = 一张虚拟表 = 一个 step**。同一层里可以有
多个算子节点，它们是接力关系（§4.8.2「算子只往本层已声明的字段里填值」），按拓扑序
拼成一条链；跨层才换 step。结构（字段表）只有一份定义——在虚拟表节点上。

输入草稿的形状（`dfc_model_node.spec_json` 是自由 dict，这里约定必须读得懂的那几个键）：

节点类型闭集见 `NODE_TYPES`（架构 `:498-506` 的七类 `start|input|resource|vtable|operator|output|end`；
旧名 `source/structure/router/schema/transform/sink` 已由迁移 `0069_model_node_type_closed_set.sql`
按 `source→input`、`structure→vtable`、`router→operator`、`schema→vtable`、`transform→operator`、
`sink→output` 改名，本模块不再接受旧名）。

- `vtable`（虚拟表）：`spec.fields` = `[{name, type, nullable?, optional?, default?}]`
  或 `{name: type}`。类型走附录 C.4 的七类型（`decimal(12,2)`/`string(32)` 这类带参写法）。
- `operator`（算子节点）：`spec.ops`/`spec.operators` 是算子列表；或写单个算子
  `{"op": "...", ...参数}`；或 `{"op": "...", "params": {...}}`。
- 路由分支不是节点类型（架构 `:512`）：`operator` 节点写 `spec.field` + `spec.branches`
  （附录 C.3 形态）即编译成 `{"op": "router", ...}`。
- `output`（输出节点）：`spec.fields` = **实际连接**的虚拟表（或该表上游算子链）的字段子集
  （只能是子集，不能新增，§4.5/§4.10）。出口合同按 output 的入边定位，不按拓扑序猜最后一张表。
- `start`/`input`/`output`/`end`：只参与 DAG 拓扑与 I/O 对账，不进算子链。

三个指纹（§4.13）本模块的口径：

- `fp_source`：语义模型 JSON（剔除画布坐标/标题/副标题这些显示布局）＋ 所有虚拟表 schema
  的 canonical JSON 的摘要。用户改了模型 → 变。
- `fp_package`：包内可执行语义文件按相对路径排序后逐行 `路径:内容摘要` 拼接再取摘要；
  路径统一 `/`、分隔符用 `\\n`（空串有 `["ab","c"]` vs `["a","bc"]` 的碰撞构造）。
- `fp_env`：冻结环境清单（OS/架构、Python 完整版本、算子链实现版本、驱动与加速后端选择）
  的摘要。环境变了，上次灰度结论作废，所以要能单独进 `WHERE`。

本机没有 DCG 2.3.0 制品（PyPI 不可达、也没有它的二进制），所以这里的「编译」是平台自带
纯 Python 算子链（`dfc/runtime/operators/`）的编译，`GENERATOR_VERSION` 如实写这一点，
不冒充 DCG 的 `2.3.0.g1`。
"""

from __future__ import annotations

import json
import os
import platform
import sys
from collections import defaultdict
from dataclasses import dataclass, field as dc_field
from pathlib import Path
from typing import Any, Iterable, Sequence

from dfc.build.lookup_bindings import binding_problem as _binding_problem
from dfc.common import jsonx
from dfc.runtime.connectors.base import MAX_CHUNK_BYTES, MAX_CHUNK_ROWS
from dfc.runtime.io_adapter import (
    PUBLIC_BAD_PARAM,
    PUBLIC_BUDGET,
    PUBLIC_UNSUPPORTED,
    PUBLIC_VALUE_INVALID,
    IoAdapterError,
    io_wiring,
)
from dfc.runtime.operators.bridge import FROZEN_FORMAT, FrozenPackage, FrozenStep
from dfc.runtime.operators.chain import compile_chain
from dfc.runtime.operators.types import Field, Schema, TypeSpecError, parse_type

#: 输入草稿快照格式版本（`dfc_model_node` + `dfc_model_edge` 的语义投影）。
SNAPSHOT_FORMAT = "dfc.dcg.snapshot.v1"

#: 算子链实现的版本。改名/改语义必须换它，否则老包的指纹含义就变了。
GENERATOR_VERSION = "dfc.compiler.python-1"

#: 与 `dfc_model_node.node_type` 的 CHECK（迁移 0069 的 `ck_model_node_type`）一致。
NODE_TYPES = ("start", "input", "resource", "vtable", "operator", "output", "end")

#: 定义字段表（结构）的节点；层边界就是它。
VTABLE_NODE = "vtable"

#: 会产出算子的节点（一层内可接力多个）。路由分支也是它的 spec，不是节点类型。
OPERATOR_NODES = ("operator",)

#: 出口节点：标「取实际相连虚拟表/算子输出合同的哪些字段」。
OUTPUT_NODE = "output"

#: 只参与拓扑与 I/O 对账的节点。
#: 注：`resource`（资源节点）是否计入待设计/Lead 确认——它同样不进算子链，但当前清单按
#: 裁决取四项（见 task-48 回报），`_entry_schema` 的入口判定据此只看这四类上游。
IO_NODES = ("start", "input", "output", "end")

#: 块契约（§4.13 的 `chunk_contract`）：执行层据此校验，不进算子。
CHUNK_CONTRACT = {
    "data_limit_rows": MAX_CHUNK_ROWS,
    "data_limit_bytes": MAX_CHUNK_BYTES,
    "outputs_per_input": "0..N",
    "empty_data_forbidden": True,
    "eof_independent_per_edge": True,
}

#: `spec` 里属于「前端展示/旧前端兼容」的键，编译时不当作算子参数。
_DISPLAY_KEYS = ("note", "samples", "steps")

#: I/O 声明的对外码 → 构建期 `CompileError.kind`（§4.2.1 矩阵）。
#: 形状/映射是「改模型就能好」的 400（`bad_io_mapping`）；能力缺失 422 与预算 413
#: 单列，便于前端区分「补能力」和「改小」两种处置，而不是一律当建模错。
_COMPILE_IO_KIND = {
    PUBLIC_BAD_PARAM: "bad_io_mapping",
    PUBLIC_UNSUPPORTED: "io_unsupported",
    PUBLIC_VALUE_INVALID: "io_value_invalid",
    PUBLIC_BUDGET: "io_budget_exceeded",
}


class CompileError(ValueError):
    """编译期错误。`kind` 便于上层分类（建模错 vs 快照坏 vs 算子非法）。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"[{kind}] {message}")
        self.kind = kind
        self.message = message


def _safe_rel_path(rel_path: str) -> None:
    """冻结包内文件相对路径的 containment（B15，审计 §13 B15）。

    `Compiled.write` 用 `root / rel_path` 落盘，而 `rel_path` 来自
    `schema/{step_id}.json` 这类拼装；节点 id 只要带路径分隔符（或本身是 `..`）
    就能把文件写到产物根目录之外。这里不信任任何上游校验，逐条拒绝：空路径、
    绝对路径、Windows 盘符 / UNC、含 `..` 片段。编译期与落盘期共用同一份判定，
    所以「模型能编译但写出去」这条路不会出现。
    """
    candidate = rel_path.strip()
    if not candidate:
        raise CompileError("bad_path", "冻结包里的文件路径不能为空")
    if candidate.startswith(("/", "\\")) or (len(candidate) > 1 and candidate[1] == ":"):
        raise CompileError(
            "bad_path", f"冻结包文件路径 {rel_path!r} 是绝对路径，会写出产物根目录"
        )
    parts = candidate.replace("\\", "/").split("/")
    if any(part in ("", "..") for part in parts):
        raise CompileError(
            "bad_path", f"冻结包文件路径 {rel_path!r} 含越界片段 `..`，会写出产物根目录"
        )


# ----------------------------------------------------------------------
# 草稿快照
# ----------------------------------------------------------------------
@dataclass
class DraftNode:
    """画布节点。坐标/标题只在显示上成立，不参与 `fp_source`（§4.13 表 6 行）。"""

    node_id: str
    node_type: str
    spec: dict[str, Any] = dc_field(default_factory=dict)
    title: str = ""
    sub: str = ""

    def semantic(self) -> dict[str, Any]:
        return {"node_id": self.node_id, "node_type": self.node_type, "spec": self.spec}


@dataclass
class DraftEdge:
    """一条画布边。`kind` 是边语义闭集（架构 :484 / :3205：stream/union/trigger/table），
    进 `Snapshot.semantic()` 与 `model/model.json`，是包指纹的一部分；历史快照没有该键
    时回落 `"stream"`，与迁移 0072 给历史行回填的一致。"""

    edge_id: str
    from_node: str
    to_node: str
    label: str = ""
    kind: str = "stream"


@dataclass
class Snapshot:
    """一份草稿快照：节点 + 边。`model_id` 只做人读标识，不进 `package_id` 以外的语义。"""

    model_id: str
    nodes: dict[str, DraftNode] = dc_field(default_factory=dict)
    edges: list[DraftEdge] = dc_field(default_factory=list)
    version: str | None = None

    # ---- 查询 -------------------------------------------------------
    def of_type(self, *types: str) -> list[DraftNode]:
        wanted = set(types)
        return [node for node in self.nodes.values() if node.node_type in wanted]

    def out_edges(self) -> dict[str, list[DraftEdge]]:
        index: dict[str, list[DraftEdge]] = defaultdict(list)
        for edge in self.edges:
            index[edge.from_node].append(edge)
        return index

    def in_edges(self) -> dict[str, list[DraftEdge]]:
        index: dict[str, list[DraftEdge]] = defaultdict(list)
        for edge in self.edges:
            index[edge.to_node].append(edge)
        return index

    def semantic(self) -> dict[str, Any]:
        """剔掉坐标/标题的语义模型 JSON；节点与边按 id 排序，不依赖 dict/数组顺序。"""
        return {
            "format": SNAPSHOT_FORMAT,
            "nodes": [self.nodes[key].semantic() for key in sorted(self.nodes)],
            "edges": [
                {
                    "edge_id": edge.edge_id,
                    "from": edge.from_node,
                    "to": edge.to_node,
                    "label": edge.label,
                    "kind": edge.kind,
                }
                for edge in sorted(self.edges, key=lambda e: e.edge_id)
            ],
        }


def _node_from_dict(raw: Any, *, index: int) -> DraftNode:
    if not isinstance(raw, dict):
        raise CompileError("bad_draft", f"第 {index} 个节点必须是对象")
    node_id = raw.get("node_id") or raw.get("id")
    if not isinstance(node_id, str) or not node_id.strip():
        raise CompileError("bad_draft", f"第 {index} 个节点缺少 node_id/id")
    node_type = raw.get("node_type") or raw.get("type")
    if node_type not in NODE_TYPES:
        raise CompileError("bad_draft", f"节点 {node_id} 的 type 不合法：{node_type!r}")
    spec = raw.get("spec")
    if spec is None and raw.get("spec_json") is not None:
        spec = _load_spec_json(raw.get("spec_json"), node_id=node_id)
    if spec is None:
        spec = {}
    if not isinstance(spec, dict):
        raise CompileError("bad_draft", f"节点 {node_id} 的 spec 必须是对象")
    return DraftNode(
        node_id=node_id.strip(),
        node_type=str(node_type),
        spec=dict(spec),
        title=str(raw.get("title") or ""),
        sub=str(raw.get("sub") or ""),
    )


def _load_spec_json(raw: Any, *, node_id: str) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        raise CompileError("bad_draft", f"节点 {node_id} 的 spec_json 类型不对：{type(raw).__name__}")
    try:
        parsed = json.loads(raw or "{}")
    except json.JSONDecodeError as exc:
        raise CompileError("bad_draft", f"节点 {node_id} 的 spec_json 不是合法 JSON：{exc}") from exc
    if not isinstance(parsed, dict):
        raise CompileError("bad_draft", f"节点 {node_id} 的 spec_json 必须是对象")
    return parsed


def parse_snapshot(raw: dict[str, Any], *, model_id: str | None = None) -> Snapshot:
    """从 `{model_id, version?, nodes: [...], edges: [...]}` 解析快照。"""
    if not isinstance(raw, dict):
        raise CompileError("bad_draft", "草稿快照根节点必须是对象")
    raw_nodes = raw.get("nodes")
    if not isinstance(raw_nodes, list) or not raw_nodes:
        raise CompileError("draft_empty", "画布为空，没有可编译的节点")
    snapshot = Snapshot(model_id=str(raw.get("model_id") or model_id or ""), version=raw.get("version"))
    for index, item in enumerate(raw_nodes):
        node = _node_from_dict(item, index=index)
        if node.node_id in snapshot.nodes:
            raise CompileError("bad_draft", f"节点 id 重复：{node.node_id}")
        snapshot.nodes[node.node_id] = node
    raw_edges = raw.get("edges") or []
    if not isinstance(raw_edges, list):
        raise CompileError("bad_draft", "edges 必须是数组")
    seen: set[str] = set()
    for index, item in enumerate(raw_edges):
        if not isinstance(item, dict):
            raise CompileError("bad_draft", f"第 {index} 条边必须是对象")
        edge_id = str(item.get("edge_id") or item.get("id") or f"e{index}")
        if edge_id in seen:
            raise CompileError("bad_draft", f"边 id 重复：{edge_id}")
        seen.add(edge_id)
        source = item.get("from_node") or item.get("from")
        target = item.get("to_node") or item.get("to")
        for value, label in ((source, "起点"), (target, "终点")):
            if not isinstance(value, str) or not value.strip():
                raise CompileError("bad_edge", f"边 {edge_id} 的{label}必须是节点 id")
            if value.strip() not in snapshot.nodes:
                raise CompileError("bad_edge", f"边 {edge_id} 指向不存在的节点 {value.strip()}")
        # 边语义：新快照写 `kind`，历史快照可能只有 `edge_type` 或都没有（按 stream）
        edge_kind = item.get("kind")
        if edge_kind is None:
            edge_kind = item.get("edge_type")
        snapshot.edges.append(
            DraftEdge(
                edge_id=edge_id,
                from_node=str(source).strip(),
                to_node=str(target).strip(),
                label=str(item.get("label") or ""),
                kind=str(edge_kind or "stream"),
            )
        )
    return snapshot


async def load_snapshot(db: Any, model_id: str, *, version: str | None = None) -> Snapshot:
    """从元库读草稿（只读；编译在服务端进程做，不在 step 子进程做，§2.4）。"""
    nodes = await db.fetch_all(
        "SELECT node_id, node_type, title, sub, spec_json FROM dfc_model_node WHERE model_id = %s ORDER BY node_id",
        (model_id,),
    )
    edges = await db.fetch_all(
        "SELECT edge_id, from_node, to_node, label, edge_type"
        "  FROM dfc_model_edge WHERE model_id = %s ORDER BY edge_id",
        (model_id,),
    )
    if not nodes:
        raise CompileError("draft_empty", f"模型 {model_id} 没有任何节点")
    snapshot = Snapshot(model_id=model_id, version=version)
    for row in nodes:
        node = _node_from_dict(dict(row), index=len(snapshot.nodes))
        snapshot.nodes[node.node_id] = node
    for row in edges:
        item = dict(row)
        snapshot.edges.append(
            DraftEdge(
                edge_id=str(item["edge_id"]),
                from_node=str(item["from_node"]),
                to_node=str(item["to_node"]),
                label=str(item.get("label") or ""),
                kind=str(item.get("edge_type") or "stream"),
            )
        )
    return snapshot


# ----------------------------------------------------------------------
# 虚拟表（结构）
# ----------------------------------------------------------------------
def vtable_schema(node: DraftNode) -> Schema:
    """把虚拟表节点的字段声明解析成有序 Schema（顺序即出口列顺序，D.3）。

    画布保存的虚拟表用 `spec.columns`（`dfc.services.model.model` 允许 columns 与 fields
    两种键），契约 §4.2 的文字写 fields；两者是同一份结构声明，编译侧必须都认，否则画布
    存得下、构建却报「没有 fields」。
    """
    raw = node.spec.get("fields")
    if raw is None:
        raw = node.spec.get("columns")
    if raw is None:
        raise CompileError(
            "bad_spec", f"虚拟表 {node.node_id} 没有 fields/columns（结构只能由虚拟表定义，§4.2）"
        )
    if isinstance(raw, dict):
        items: list[dict[str, Any]] = [
            {"name": str(name), "type": str(kind)} for name, kind in raw.items()
        ]
    elif isinstance(raw, (list, tuple)):
        items = []
        for index, item in enumerate(raw):
            if isinstance(item, str):
                items.append({"name": item, "type": None})
                continue
            if not isinstance(item, dict):
                raise CompileError("bad_spec", f"虚拟表 {node.node_id} 的 fields[{index}] 必须是对象")
            items.append(dict(item))
    else:
        raise CompileError("bad_spec", f"虚拟表 {node.node_id} 的 fields 必须是数组或对象")
    if not items:
        raise CompileError("bad_spec", f"虚拟表 {node.node_id} 的 fields 为空")
    fields: list[Field] = []
    for item in items:
        name = str(item.get("name") or "").strip()
        if not name:
            raise CompileError("bad_spec", f"虚拟表 {node.node_id} 有字段缺 name")
        try:
            spec = parse_type(item.get("type"), field=name)
        except TypeSpecError as exc:
            raise CompileError("bad_spec", f"虚拟表 {node.node_id} 字段 {name}：{exc}") from exc
        fields.append(
            Field(
                name=name,
                type=spec,
                nullable=bool(item.get("nullable", True)),
                optional=bool(item.get("optional", False)),
                source=item.get("source"),
            )
        )
    try:
        return Schema(fields)
    except TypeSpecError as exc:
        raise CompileError("bad_spec", f"虚拟表 {node.node_id}：{exc}") from exc


# ----------------------------------------------------------------------
# 算子节点 → 算子 spec 列表
# ----------------------------------------------------------------------
def _node_operators(node: DraftNode) -> list[dict[str, Any]]:
    spec = node.spec
    listed = spec.get("ops") if spec.get("ops") is not None else spec.get("operators")
    if listed is not None:
        if not isinstance(listed, list) or not listed:
            raise CompileError("bad_spec", f"算子节点 {node.node_id} 的 ops 必须是非空数组")
        specs = []
        for index, item in enumerate(listed):
            if not isinstance(item, dict):
                raise CompileError("bad_spec", f"算子节点 {node.node_id} 的 ops[{index}] 必须是对象")
            specs.append(dict(item))
        return specs
    # 路由分支不是节点类型（架构 :512）：`operator` 节点带 `spec.branches` 就是路由算子（C.3）
    if node.node_type == "operator" and "branches" in spec:
        chosen = {"op": "router"}
        for key in ("field", "branches", "rows", "map"):
            if key in spec:
                chosen[key] = spec[key]
        if "field" not in chosen or "branches" not in chosen:
            raise CompileError("bad_spec", f"分支算子节点 {node.node_id} 必须给 field 与 branches（C.3）")
        return [chosen]
    # 契约 :919 的规范形状：`operator_ref={op,version}` + 参数取值（`param_values`）。
    # 保存/试算/发布冻结都只认这个形状（`model.operator_pin`），构建侧过去只认平铺 `op`，
    # 于是画布上任何带 operator_ref 的算子节点都编不出 step。这里把它翻成运行时算子 spec：
    # 算子名 + 参数项原样内联（与冻结包里 `{"op":"filter","expr":...}` 同一形状），
    # 展示用键（operator_ref/param_bindings/version/note）不进行内联参数。
    ref = spec.get("operator_ref")
    if isinstance(ref, dict) and isinstance(ref.get("op"), str) and ref["op"].strip():
        chosen: dict[str, Any] = {"op": ref["op"].strip()}
        for source in ("param_values", "params"):
            values = spec.get(source)
            if isinstance(values, dict):
                for key, value in values.items():
                    if str(key) not in chosen:
                        chosen[str(key)] = value
        for key in ("on_fail", "optional", "default"):
            if key in spec and key not in chosen:
                chosen[key] = spec[key]
        return [chosen]
    if not spec.get("op"):
        raise CompileError(
            "bad_spec",
            f"算子节点 {node.node_id} 没有 op/ops 定义（算子只往本层虚拟表填值，§4.8.2）",
        )
    params = spec.get("params")
    if isinstance(params, dict):
        chosen = {"op": str(spec["op"]), **params}
        for key in ("on_fail", "optional", "default"):
            if key in spec and key not in chosen:
                chosen[key] = spec[key]
        return [chosen]
    # 单算子写法：spec 本身就是算子定义，去掉只在编辑器里展示的键（§4.13 布局不入指纹）
    return [{key: value for key, value in spec.items() if key not in _DISPLAY_KEYS}]


# ----------------------------------------------------------------------
# 分层：虚拟表 → step
# ----------------------------------------------------------------------
@dataclass
class StepDraft:
    """一个 step 草稿：一条链 + 入/出结构（结构由虚拟表定，见 §4.8.2）。"""

    step_id: str
    node_id: str
    node_type: str
    operators: list[dict[str, Any]]
    input_schema: Schema
    output_schema: Schema
    output_node: str

    def to_json(self) -> dict[str, Any]:
        return {
            "step_id": self.step_id,
            "node_id": self.node_id,
            "node_type": self.node_type,
            "operators": [dict(spec) for spec in self.operators],
            "input_schema": self.input_schema.to_json(),
            "output_schema": self.output_schema.to_json(),
        }


@dataclass
class OutputDraft:
    """一个出口的已确认合同：output 实际连到的目标 + 投影后的字段表（§4.5/§4.13）。"""

    node_id: str
    target_id: str
    schema: Schema

    def contract_json(self) -> dict[str, Any]:
        return {"node_id": self.node_id, "fields": self.schema.to_json()}


def _topological_order(snapshot: Snapshot) -> list[str]:
    """DAG 拓扑序（Kahn）。有环直接拒：画布有环时任何「按顺序加工」都是假的。"""
    incoming: dict[str, int] = {node_id: 0 for node_id in snapshot.nodes}
    for edge in snapshot.edges:
        incoming[edge.to_node] += 1
    ready = sorted(node_id for node_id, count in incoming.items() if count == 0)
    out_index = snapshot.out_edges()
    order: list[str] = []
    while ready:
        current = ready.pop(0)
        order.append(current)
        for edge in sorted(out_index.get(current, []), key=lambda e: e.edge_id):
            incoming[edge.to_node] -= 1
            if incoming[edge.to_node] == 0:
                ready.append(edge.to_node)
        ready.sort()
    if len(order) != len(snapshot.nodes):
        raise CompileError("cycle", "画布里有环（§4.2：融合模型是有向无环图）")
    return order


def _chain_into_vtable(
    snapshot: Snapshot, vtable_id: str, in_index: dict[str, list[DraftEdge]]
) -> tuple[list[dict[str, Any]], str, str] | None:
    """从虚拟表 `vtable_id` 往前回溯出「一层算子链」。

    返回 `(算子 spec 列表, 首个算子节点 id, 首个算子节点的 node_type)`；入边不是算子节点
    时返回 None（说明这张虚拟表是入口层，没有加工）。

    只看 stream 链：`kind == "table"` 的边是资源节点的只读整表依赖（契约 :912），
    不占 DATA 块号、不算第二条流，也不参与「一层算子链」的回溯——否则
    resource→operator 的 table 边会被当成上游算子或多流合并。
    """
    op_sources = [
        edge.from_node
        for edge in in_index.get(vtable_id, [])
        if edge.kind != "table"
        and snapshot.nodes[edge.from_node].node_type in OPERATOR_NODES
    ]
    if not op_sources:
        return None
    if len(op_sources) > 1:
        raise CompileError(
            "multi_chain",
            f"虚拟表 {vtable_id} 有多条算子入边 {sorted(op_sources)}；"
            "同一 step 内不做两条流的 join（§4.12 / 附录 C.5），请拆成多张虚拟表",
        )
    chain: list[str] = []
    current = op_sources[0]
    while True:
        node = snapshot.nodes[current]
        if node.node_type not in OPERATOR_NODES:
            raise CompileError("bad_edge", f"链路里出现了非算子节点 {current}")
        chain.append(current)
        upstream = [
            edge.from_node
            for edge in in_index.get(current, [])
            if edge.kind != "table"
            and snapshot.nodes[edge.from_node].node_type in OPERATOR_NODES
        ]
        if len(upstream) > 1:
            raise CompileError("multi_chain", f"算子节点 {current} 有多条上游算子边（同 step 内不做多流合并）")
        if not upstream:
            break
        current = upstream[0]
    chain.reverse()
    operators: list[dict[str, Any]] = []
    for node_id in chain:
        operators.extend(_node_operators(snapshot.nodes[node_id]))
    return operators, chain[0], snapshot.nodes[chain[0]].node_type


def _compile_chain_schema(label: str, operators: list[dict[str, Any]], input_schema: Schema):
    """编译一条算子链；错误统一折成 `CompileError`（与 compile_snapshot 的口径一致）。"""
    try:
        return compile_chain(operators, input_schema)
    except TypeSpecError as exc:
        raise CompileError("bad_spec", f"{label}：{exc}") from exc
    except Exception as exc:  # OperatorError 是 ValueError 子类，这里统一折成编译错误
        kind = getattr(exc, "kind", "operator_error")
        raise CompileError(str(kind), f"{label}：{exc}") from exc


def _operator_output_schema(
    snapshot: Snapshot,
    operator_id: str,
    in_index: dict[str, list[DraftEdge]],
    schemas: dict[str, Schema],
    *,
    output_id: str,
) -> Schema:
    """出口直连算子时，按这条算子链自己的输出合同取字段（§4.5/§4.8.2）。

    只沿**stream** 算子入边回溯，到最上游算子后要求恰好一张虚拟表作为输入；不沿出边走到
    下游虚拟表，因为下游表可能在这条链之后又补了字段，不能代表出口实际拿到的结构。
    `kind == "table"` 的边是资源节点的只读整表依赖（契约 :912），既不是上游算子，
    也不是这条链的虚拟表输入，回溯时必须排除。
    """
    chain: list[str] = []
    current = operator_id
    while True:
        node = snapshot.nodes[current]
        if node.node_type not in OPERATOR_NODES:
            raise CompileError("bad_edge", f"出口节点 {output_id} 的上游算子链走到了非算子节点 {current}")
        chain.append(current)
        upstream_operators = [
            edge.from_node
            for edge in in_index.get(current, [])
            if edge.kind != "table"
            and snapshot.nodes[edge.from_node].node_type in OPERATOR_NODES
        ]
        if len(upstream_operators) > 1:
            raise CompileError(
                "multi_chain",
                f"出口节点 {output_id} 的上游算子 {current} 有多条算子入边 {sorted(upstream_operators)}；"
                "同一 step 内不做两条流的 join（§4.12 / 附录 C.5）",
            )
        if not upstream_operators:
            break
        current = upstream_operators[0]
    chain.reverse()
    upstream_vtables = [
        edge.from_node
        for edge in in_index.get(chain[0], [])
        if edge.kind != "table"
        and snapshot.nodes[edge.from_node].node_type == VTABLE_NODE
    ]
    if len(upstream_vtables) != 1:
        raise CompileError(
            "dangling_operator",
            f"出口节点 {output_id} 的上游算子 {chain[0]} 的虚拟表输入应恰好一个，"
            f"实际 {sorted(upstream_vtables)}；算子只往本层已声明的虚拟表字段里填值（§4.8.2）",
        )
    operators: list[dict[str, Any]] = []
    for node_id in chain:
        operators.extend(_node_operators(snapshot.nodes[node_id]))
    compiled = _compile_chain_schema(f"出口节点 {output_id} 的上游算子链", operators, schemas[upstream_vtables[0]])
    return compiled.output_schema or schemas[upstream_vtables[0]]


def _output_declarations(node: DraftNode) -> list[tuple[str, dict[str, Any] | None]]:
    """读 `output.spec.fields`：名称 + 可选的类型/可空性声明（§4.5 的两种出口来源）。"""
    raw = node.spec.get("fields")
    if raw is None:
        return []
    if isinstance(raw, dict):
        items: list[Any] = []
        for name, value in raw.items():
            if isinstance(value, dict):
                decl = dict(value)
                decl["name"] = str(name)
            elif isinstance(value, str) or value is None:
                decl = {"name": str(name)}
                if value is not None:
                    decl["type"] = value
            else:
                raise CompileError(
                    "bad_spec", f"出口节点 {node.node_id} 的字段 {name!r} 声明无法识别"
                )
            items.append(decl)
    elif isinstance(raw, (list, tuple)):
        items = list(raw)
    else:
        raise CompileError("bad_spec", f"出口节点 {node.node_id} 的 fields 必须是数组或对象")

    declarations: list[tuple[str, dict[str, Any] | None]] = []
    for index, item in enumerate(items, 1):
        if isinstance(item, str):
            name = item.strip()
            decl: dict[str, Any] | None = None
        elif isinstance(item, dict):
            raw_name = item.get("name")
            name = raw_name.strip() if isinstance(raw_name, str) else ""
            decl = item
        else:
            raise CompileError(
                "bad_spec",
                f"出口节点 {node.node_id} 的第 {index} 个字段要写成名称或字段声明对象",
            )
        if not name:
            raise CompileError(
                "bad_spec", f"出口节点 {node.node_id} 的第 {index} 个字段没有物理名称"
            )
        declarations.append((name, decl))
    return declarations


def _output_schema(node: DraftNode, parent: Schema) -> tuple[Schema, bool]:
    """按 output 自己声明的字段，从实际目标结构投影出出口合同。

    返回 `(合同, 是否需要额外的 select step)`。字段只取目标结构里**已确认**的
    `Field`（类型/可空性以虚拟表或算子输出为准）；output 若另写了类型/可空性，
    必须与目标一致，不一致按 §4.5 拒绝，不做隐式转换。
    """
    declarations = _output_declarations(node)
    if not declarations:
        # 未声明字段时沿用目标结构的完整字段表；目标来自 output 的实际入边，不是最后一张表。
        return parent, False
    names = [name for name, _ in declarations]
    if len(set(names)) != len(names):
        raise CompileError("bad_spec", f"出口节点 {node.node_id} 的字段重复声明：{names}")
    for name, decl in declarations:
        field = parent.get(name)
        if field is None:
            raise CompileError(
                "unknown_field",
                f"出口节点 {node.node_id} 取了未声明字段 {name!r}（§4.10：出口只能是子集、不能新增）",
            )
        if decl is None:
            continue
        raw_type = decl.get("type")
        if raw_type is not None:
            try:
                declared_type = parse_type(raw_type, field=name)
            except TypeSpecError as exc:
                raise CompileError(
                    "bad_spec", f"出口节点 {node.node_id} 的字段 {name} 类型无法识别：{exc}"
                ) from exc
            if str(declared_type) != str(field.type):
                raise CompileError(
                    "type_mismatch",
                    f"出口节点 {node.node_id} 的字段 {name} 声明为 {declared_type}，"
                    f"实际目标结构是 {field.type}（§4.5 不做隐式转换）",
                )
        if "nullable" in decl:
            nullable = decl["nullable"]
            if not isinstance(nullable, bool):
                raise CompileError(
                    "bad_spec",
                    f"出口节点 {node.node_id} 的字段 {name} 可空性必须是 true 或 false",
                )
            if nullable != field.nullable:
                raise CompileError(
                    "type_mismatch",
                    f"出口节点 {node.node_id} 的字段 {name} 声明可空性 {nullable}，"
                    f"实际目标结构是 {field.nullable}（§4.5 要求可空性一致）",
                )
    if names == list(parent.names):
        return parent, False
    try:
        selected = parent.select(names)
    except TypeSpecError as exc:
        raise CompileError("bad_spec", f"出口节点 {node.node_id}：{exc}") from exc
    return selected, True


def _output_parent(
    snapshot: Snapshot,
    node: DraftNode,
    in_index: dict[str, list[DraftEdge]],
    schemas: dict[str, Schema],
) -> tuple[Schema, str]:
    """沿 output 的入边定位实际目标：直连虚拟表，或该算子的输出合同。

    只认 stream 边；`kind == "table"` 的资源依赖不是出口的数据来源（契约 :912）。
    """
    sources = [
        edge.from_node
        for edge in in_index.get(node.node_id, [])
        if edge.kind != "table"
    ]
    if len(sources) != 1:
        raise CompileError(
            "bad_edge",
            f"出口节点 {node.node_id} 必须恰好接一个上游节点（虚拟表或算子），实际 {sorted(sources)}",
        )
    source = sources[0]
    source_node = snapshot.nodes[source]
    if source_node.node_type == VTABLE_NODE:
        return schemas[source], source
    if source_node.node_type in OPERATOR_NODES:
        return (
            _operator_output_schema(snapshot, source, in_index, schemas, output_id=node.node_id),
            source,
        )
    raise CompileError(
        "bad_edge",
        f"出口节点 {node.node_id} 只能接虚拟表或算子，实际接到 {source_node.node_type} 节点 {source}",
    )


def _step_drafts(
    snapshot: Snapshot, schemas: dict[str, Schema]
) -> tuple[list[StepDraft], list[OutputDraft]]:
    """按虚拟表层切 step，并按 output 的实际入边生成出口合同（§4.5/§4.13）。"""
    order = _topological_order(snapshot)
    in_index = snapshot.in_edges()
    steps: list[StepDraft] = []
    for node_id in order:
        node = snapshot.nodes[node_id]
        if node.node_type != VTABLE_NODE:
            continue
        incoming = in_index.get(node_id, [])
        if not incoming:
            raise CompileError("bad_edge", f"虚拟表 {node_id} 没有入边（§4.2：除 start 外都要有入边）")
        # `kind == "table"` 的边是资源节点的只读整表依赖（契约 :912）：它不参与
        # 「虚拟表接算子链还是直连」的判定，只有 stream 入边才算结构来源。
        foreign = [
            edge.from_node
            for edge in incoming
            if edge.kind != "table"
            and snapshot.nodes[edge.from_node].node_type not in OPERATOR_NODES
        ]
        chained = _chain_into_vtable(snapshot, node_id, in_index)
        if foreign and chained is not None:
            raise CompileError(
                "bad_edge",
                f"虚拟表 {node_id} 同时接了算子入边与直连入边 {sorted(foreign)}；"
                "结构只有一份定义，不能两条路同时往同一层写（§4.2 不变量 2）",
            )
        if chained is None:
            continue  # 入口层：它是某个 step 的输入结构，不是一个 step 的产物
        operators, first_node, first_type = chained
        # 上游结构：这条链的最上游算子节点之前的虚拟表（table 依赖不是结构来源）
        upstream_vtables = [
            edge.from_node
            for edge in in_index.get(first_node, [])
            if edge.kind != "table"
            and snapshot.nodes[edge.from_node].node_type == VTABLE_NODE
        ]
        if len(upstream_vtables) != 1:
            raise CompileError(
                "dangling_operator",
                f"算子节点 {first_node} 的上游虚拟表应恰好一个，实际 {sorted(upstream_vtables)}；"
                "算子只往本层已声明的虚拟表字段里填值（§4.8.2）",
            )
        steps.append(
            StepDraft(
                step_id=first_node,
                node_id=first_node,
                node_type=first_type,
                operators=operators,
                input_schema=vtable_schema(snapshot.nodes[upstream_vtables[0]]),
                output_schema=vtable_schema(node),
                output_node=node_id,
            )
        )

    # 出口合同：逐个 output 沿入边定位目标。排序保证多 output/多分支与节点/边在
    # JSON 里的出现顺序无关（A14：不能再用拓扑序最后一张虚拟表代替实际连接）。
    outputs = sorted(snapshot.of_type(OUTPUT_NODE), key=lambda item: item.node_id)
    drafts: list[OutputDraft] = []
    for node in outputs:
        parent, target_id = _output_parent(snapshot, node, in_index, schemas)
        output_schema, needs_step = _output_schema(node, parent)
        if needs_step:
            steps.append(
                StepDraft(
                    step_id=node.node_id,
                    node_id=node.node_id,
                    node_type=node.node_type,
                    operators=[{"op": "select", "fields": list(output_schema.names)}],
                    input_schema=parent,
                    output_schema=output_schema,
                    output_node=target_id,
                )
            )
        drafts.append(OutputDraft(node_id=node.node_id, target_id=target_id, schema=output_schema))
    return steps, drafts


def _exit_contract(drafts: list[OutputDraft]) -> tuple[Schema | None, list[dict[str, Any]]]:
    """出口合同：`exit` 保持旧消费方可读的扁平字段表，`exits` 保留逐 output 身份。

    `exit` 是多出口的兼容并集；同名字段只有在类型/可空性/可选性一致时才能合并，
    否则扁平表无法表达两个出口的不同合同，必须拒绝而不是静默取第一个。
    """
    fields: list[Field] = []
    by_name: dict[str, Field] = {}
    for draft in drafts:
        for field in draft.schema.fields:
            previous = by_name.get(field.name)
            if previous is not None:
                if (previous.type, previous.nullable, previous.optional) != (
                    field.type,
                    field.nullable,
                    field.optional,
                ):
                    raise CompileError(
                        "type_mismatch",
                        f"多个出口对字段 {field.name} 的合同不一致："
                        f"{previous.type}/nullable={previous.nullable} 与 "
                        f"{field.type}/nullable={field.nullable}；"
                        "扁平 exit 无法表达，请按 io_contract.exits 逐出口消费",
                    )
                continue
            by_name[field.name] = field
            fields.append(field)
    union = Schema(fields) if fields else None
    return union, [draft.contract_json() for draft in drafts]


def _reconcile(step: StepDraft, chain_output: Schema) -> None:
    """双向比对：算子输出字段集合 vs 虚拟表字段表（§4.8.2，缺的/多的都必须报）。"""
    declared = {f.name: f for f in step.output_schema.fields}
    produced = {f.name: f for f in chain_output.fields}
    unknown = sorted(set(produced) - set(declared))
    if unknown:
        raise CompileError(
            "unknown_field",
            f"step {step.step_id}：算子写入了虚拟表 {step.output_node} 未声明的字段 {unknown}（§4.8.2）",
        )
    missing = []
    for name, field in declared.items():
        if name in produced:
            continue
        # nullable/optional/default 的字段允许留给后续步骤或空着；其余必须被填
        if field.nullable or field.optional:
            continue
        missing.append(name)
    if missing:
        raise CompileError(
            "field_unassigned",
            f"step {step.step_id}：虚拟表 {step.output_node} 的必填字段 {sorted(missing)} 没有被算子填值（§4.8.2）",
        )
    for name, field in declared.items():
        mine = produced.get(name)
        if mine is not None and str(mine.type) != str(field.type):
            raise CompileError(
                "type_mismatch",
                f"step {step.step_id}：字段 {name} 被算子算成 {mine.type}，虚拟表声明的是 {field.type}（§4.8.4 不做隐式转换）",
            )


# ----------------------------------------------------------------------
# 指纹
# ----------------------------------------------------------------------
def _sha256_text(text: str) -> str:
    return jsonx.sha256_hex(text)


def fingerprint_package(files: dict[str, bytes]) -> str:
    """`fp_package`：按相对路径排序后 `路径:内容摘要` 逐行拼接再摘要（§4.13）。"""
    if not files:
        raise CompileError("bad_package", "包内没有任何可执行语义文件")
    lines = []
    for path in sorted(files):
        # 路径统一 `/`：Windows 上 str(Path) 会给反斜杠，换机器就换指纹。
        normalized = path.replace("\\", "/")
        lines.append(f"{normalized}:{_sha256_text(bytes(files[path]).decode('utf-8'))}")
    return _sha256_text("\n".join(lines))


def fingerprint_source(snapshot: Snapshot, schemas: dict[str, Schema]) -> str:
    """`fp_source`：语义模型（无坐标）＋所有虚拟表 schema 的摘要（§4.13）。"""
    payload = {
        "format": SNAPSHOT_FORMAT,
        "model": snapshot.semantic(),
        "schemas": {node_id: schema.to_json() for node_id, schema in sorted(schemas.items())},
    }
    return jsonx.canonical_digest(payload)


def _module_version(name: str) -> str | None:
    try:
        from importlib.metadata import version

        return version(name)
    except Exception:  # 缺包/无元数据都按「未知」记，不中断编译
        return None


def default_env() -> dict[str, Any]:
    """冻结环境清单（§4.13 的 `fp_env` 输入）。每次编译现取，不缓存，免得被中途升级骗。"""
    return {
        "platform": {
            "os": os.name,
            "sys": sys.platform,
            "machine": platform.machine(),
            "python_implementation": platform.python_implementation(),
            "python_full": platform.python_version(),
        },
        "compiler": {"generator_version": GENERATOR_VERSION, "format": FROZEN_FORMAT},
        "accel_backend": "python",  # 本机没有 DCG 加速二进制，纯 Python 算子链
        "drivers": {
            "psycopg": _module_version("psycopg"),
            "psycopg_pool": _module_version("psycopg_pool"),
            "pymysql": _module_version("PyMySQL"),
            "openpyxl": _module_version("openpyxl"),
            "pyarrow": _module_version("pyarrow"),
        },
        "runtime_dependencies": {"numpy": _module_version("numpy"), "tornado": _module_version("tornado")},
    }


def fingerprint_env(extra: dict[str, Any] | None = None) -> str:
    """`fp_env`：环境清单的摘要。`extra` 用于把资源版本、驱动 native 库等一并冻进来。"""
    env = default_env()
    if extra:
        env = {**env, "extra": extra}
    return jsonx.canonical_digest(env)


def package_id(
    *,
    model_id: str,
    version: str,
    steps: Sequence[StepDraft],
    fingerprints: dict[str, str],
    io_contract: dict[str, Any],
    chunk_contract: dict[str, Any],
    lookup_bindings: Sequence[dict[str, str]] | None = None,
) -> str:
    """`package_id`：内容标识。**不含 `fp_env`、不含时间戳/坐标**（§4.13 三条决定）。"""
    payload = {
        "model_id": model_id,
        "version": version,
        "artifacts": [
            {"name": f"schema/{step.step_id}.json", "schema_sha1": jsonx.canonical_digest(step.to_json())}
            for step in steps
        ],
        "generator_version": GENERATOR_VERSION,
        "model_semantics": jsonx.canonical_digest([step.to_json() for step in steps]),
        "io_contract": io_contract,
        "chunk_contract": chunk_contract,
        # D2：lookup 绑定是包内容的一部分，换绑必须换 package_id（否则血缘与回滚会错）。
        "lookup_bindings": [dict(binding) for binding in (lookup_bindings or ())],
        "fp_source": fingerprints["fp_source"],
        "fp_package": fingerprints["fp_package"],
    }
    return "pkg_" + jsonx.canonical_digest(payload)


# ----------------------------------------------------------------------
# 编译入口
# ----------------------------------------------------------------------
@dataclass
class Compiled:
    """一次编译的产物：冻结包 + 三个指纹 + 包内文件（落盘/摘要都用同一份）。"""

    model_id: str
    target_version: str
    package: FrozenPackage
    files: dict[str, bytes]
    fingerprints: dict[str, str]
    io_contract: dict[str, Any]
    chunk_contract: dict[str, Any]
    package_id: str
    steps: list[StepDraft] = dc_field(default_factory=list)

    def to_json(self) -> dict[str, Any]:
        data = self.package.to_json()
        data["package_id"] = self.package_id
        data["io_contract"] = self.io_contract
        data["chunk_contract"] = self.chunk_contract
        return data

    def chain(self, step_id: str):
        """用冻结产物重建可执行链（与运行期同一路径，走 bridge 的对账）。"""
        return self.package.chain(step_id)

    def write(self, root: str | Path) -> list[Path]:
        """落盘：`manifest.json` + 包里每个可执行语义文件（§4.14 第 ④ 步）。"""
        target = Path(root)
        target.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []
        manifest = self.to_json()
        manifest_path = target / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8"
        )
        written.append(manifest_path)
        resolved_root = target.resolve()
        for rel_path, payload in sorted(self.files.items()):
            _safe_rel_path(rel_path)
            path = (target / rel_path).resolve()
            if not path.is_relative_to(resolved_root):
                raise CompileError(
                    "bad_path",
                    f"冻结包文件路径 {rel_path!r} 解析后落在产物根目录之外：{path}",
                )
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
            written.append(path)
        return written

    def package_bytes(self) -> bytes:
        """冻结产物本身的字节（写进 `dfc_package.package_ref` 指向的文件时用它）。"""
        return json.dumps(self.package.to_json(), ensure_ascii=False, sort_keys=True).encode("utf-8")


def compile_snapshot(
    snapshot: Snapshot,
    *,
    target_version: str | None = None,
    env_extra: dict[str, Any] | None = None,
    compiled_at: str | None = None,
    lookup_bindings: Sequence[dict[str, str]] | None = None,
) -> Compiled:
    """把快照编译成冻结包。任何建模/算子错误都在这里抛 `CompileError`。"""
    _topological_order(snapshot)  # 先查环，环下后面所有推断都没意义
    # D2：lookup 八键绑定随包冻结。这里再校验一遍形状/唯一性——发布受理与运行时都要靠它，
    # 编译期不拦的话坏绑定会随包流到子进程。按 (node_id, table) 排序保证 package_id 稳定。
    bindings: list[dict[str, str]] = []
    if lookup_bindings:
        try:
            bindings = sorted(
                (dict(item) for item in lookup_bindings),
                key=lambda item: (str(item.get("node_id") or ""), str(item.get("table") or "")),
            )
        except (TypeError, ValueError):
            raise CompileError("bad_lookup_binding", "lookup 绑定的每一项都必须是对象") from None
        problem = _binding_problem(bindings)
        if problem is not None:
            raise CompileError("bad_lookup_binding", f"lookup 绑定不合（D2）：{problem}")
    vtables = snapshot.of_type(VTABLE_NODE)
    if not vtables:
        raise CompileError("no_structure", "模型里没有虚拟表节点；结构只能由虚拟表定义（§4.2）")
    schemas = {node.node_id: vtable_schema(node) for node in vtables}
    steps, output_drafts = _step_drafts(snapshot, schemas)
    if not steps:
        raise CompileError(
            "no_steps",
            "编译出 0 个 step：没有任何算子节点把数据从一张虚拟表搬到下一张（附录 C.1 链不能为空）",
        )
    if not output_drafts:
        raise CompileError(
            "missing_output",
            "模型没有 output 节点；出口合同必须由实际输出节点定义（§4.13、§4.5）",
        )
    frozen_steps: dict[str, FrozenStep] = {}
    for step in steps:
        chain = _compile_chain_schema(f"step {step.step_id}", step.operators, step.input_schema)
        _reconcile(step, chain.output_schema or step.input_schema)
        frozen_steps[step.step_id] = FrozenStep(
            step_id=step.step_id,
            node_id=step.node_id,
            node_type=step.node_type,
            operators=[dict(spec) for spec in step.operators],
            input_schema=step.input_schema,
            output_schema=step.output_schema,
            shape=chain.shape,
        )

    version = target_version or snapshot.version or "v1"
    entry = _entry_schema(snapshot, schemas)
    exit_schema, exits = _exit_contract(output_drafts)
    # §4.2.1：I/O 声明（structure/mapping）随包冻结，运行期只认冻结副本。
    # 声明本身不合法就在这里拒：块已经从源库读出来了才发现映射坏了，副作用撤不回。
    try:
        wiring = io_wiring([snapshot.nodes[key].semantic() for key in sorted(snapshot.nodes)])
    except IoAdapterError as exc:
        # 构建期沿用 §4.2.1 的对外码矩阵：形状/映射是「不可发布」（bad_io_mapping），
        # 能力缺失与预算超限各自单列，便于前端把它当 422 / 413 呈现而不是笼统的 400。
        raise CompileError(
            _COMPILE_IO_KIND.get(exc.public_code, "bad_io_mapping"),
            f"I/O 声明不合（§4.2.1）：{exc.message}",
        ) from None
    io_contract = {
        "entry": entry.to_json() if entry else [],
        "exit": exit_schema.to_json() if exit_schema else [],
        "exits": exits,
        "io_wiring": wiring,
    }
    files: dict[str, bytes] = {
        "model/model.json": jsonx.canonical_bytes(snapshot.semantic()),
        "model/io_contract.json": jsonx.canonical_bytes(io_contract),
        "model/chunk_contract.json": jsonx.canonical_bytes(CHUNK_CONTRACT),
    }
    for step_id, frozen in frozen_steps.items():
        rel_path = f"schema/{step_id}.json"
        # B15：step_id 直接进产物文件名，编译期就要拒绝越界，别等到写盘才发现。
        try:
            _safe_rel_path(rel_path)
        except CompileError as exc:
            raise CompileError(
                "bad_path",
                f"step {step_id!r} 的 id 拼出的产物文件名 {rel_path!r} 会写出产物根目录；"
                "节点 id 不能含路径分隔符，也不能是 `.` 或 `..`",
            ) from exc
        files[rel_path] = jsonx.canonical_bytes(frozen.to_json())
    fingerprints = {
        "fp_source": fingerprint_source(snapshot, schemas),
        "fp_package": fingerprint_package(files),
        "fp_env": fingerprint_env(env_extra),
    }
    package = FrozenPackage(
        model_id=snapshot.model_id,
        target_version=version,
        fingerprints=dict(fingerprints),
        steps=frozen_steps,
        edges=[
            {"edge_id": edge.edge_id, "from": edge.from_node, "to": edge.to_node, "label": edge.label}
            for edge in sorted(snapshot.edges, key=lambda e: e.edge_id)
        ],
        env=default_env(),
        compiled_at=compiled_at,
        lookup_bindings=bindings,
    )
    built = Compiled(
        model_id=snapshot.model_id,
        target_version=version,
        package=package,
        files=files,
        fingerprints=fingerprints,
        io_contract=io_contract,
        chunk_contract=dict(CHUNK_CONTRACT),
        package_id=package_id(
            model_id=snapshot.model_id,
            version=version,
            steps=steps,
            fingerprints=fingerprints,
            io_contract=io_contract,
            chunk_contract=dict(CHUNK_CONTRACT),
            lookup_bindings=bindings,
        ),
        steps=steps,
    )
    return built


def _entry_schema(snapshot: Snapshot, schemas: dict[str, Schema]) -> Schema | None:
    """入口结构 = 第一张虚拟表（§4.13 的 `io_contract.entry`）。"""
    in_index = snapshot.in_edges()
    for node_id in _topological_order(snapshot):
        if node_id not in schemas:
            continue
        sources = [
            snapshot.nodes[edge.from_node].node_type for edge in in_index.get(node_id, [])
        ]
        if sources and all(kind in IO_NODES for kind in sources):
            return schemas[node_id]
    return next(iter(schemas.values()), None)


def _frozen_operator_entries(frozen_candidates: Any) -> list[dict[str, Any]]:
    """把 `frozen_candidates` 归一成算子条目列表。

    发布期写入的是 list（`[{"op","version","code_sha256","io_schema_sha256"}]`，
    `dfc/services/model/publish.py::_frozen_candidates`）；历史意图里也出现过
    `{"operators": [...]}` 这种 dict 包裹形状。这两种都认，其余形状一律 fail closed：
    宁可拒绝构建，也不要把真实条目静默丢掉。
    """
    if frozen_candidates is None or frozen_candidates == "":
        return []
    if isinstance(frozen_candidates, list):
        return [item for item in frozen_candidates if isinstance(item, dict)]
    if isinstance(frozen_candidates, dict):
        extra = set(frozen_candidates) - {"operators"}
        if extra:
            raise CompileError(
                "bad_spec",
                "构建意图里的算子冻结信息含无法识别的键（%s），请重新发布模型"
                % ",".join(sorted(str(key) for key in extra)),
            )
        inner = frozen_candidates.get("operators")
        if inner is None:
            return []
        if isinstance(inner, list):
            return [item for item in inner if isinstance(item, dict)]
        raise CompileError("bad_spec", "构建意图里的算子冻结信息格式无法识别，请重新发布模型")
    raise CompileError("bad_spec", "构建意图里的算子冻结信息格式无法识别，请重新发布模型")


def _frozen_version_number(raw: Any) -> int:
    text = str(raw or "").strip()
    if text[:1] in ("v", "V"):
        text = text[1:]
    try:
        return int(text)
    except ValueError:
        raise CompileError("bad_spec", f"算子版本号 {raw!r} 无法识别，请重新发布模型")


async def _assert_operator_io_digest(db: Any, frozen_candidates: Any) -> None:
    """构建前核对冻结算子版本的 IO 声明摘要（差异 D-263、架构设计 `:4318`）。

    发布时把每个用户算子版本的 `io_schema_sha256` 冻进 `frozen_candidates`；建包之前必须核
    「冻结值 == 版本行现值 == 由行内 input/output 声明复算出的值」三者一致，任一项对不上都
    fail closed。为什么不能只拿行内声明现算再和同一行的摘要比：那样若有人把声明和摘要一起
    改掉就检不出来，等于构建自证；只有发布期冻结的那份不可变记录能揭穿改动。

    收的是 `frozen_candidates`（发布期冻结的 list），不是 `Snapshot`：快照里的节点以
    `node_id` 为键，而算子 pin 从 `id` 读，形状对不上。这里**只读算子版本表**、不读草稿，
    因此不违反「构建只认冻结快照」（契约 §6.1）。内置算子发布期就不冻结，这里跳过。
    """
    # 延迟 import：算子服务反向依赖模型模块，顶层 import 会成环
    from dfc.services.operator import operator as operator_service

    for item in _frozen_operator_entries(frozen_candidates):
        op = str(item.get("op") or "")
        if not op:
            continue
        label_version = str(item.get("version") or "")
        if op in operator_service.BUILTIN_BY_OP:
            continue
        # DCG 函数（`$` 前缀）同样是平台内置资产：`_engine_of` 以 `$` 前缀判定 DCG 引擎，
        # 它们没有「用户算子」的可变声明，内联进冻结包的是函数名 + 参数。若把它们当用户
        # 算子校验，会把 `any` 这类平台声明的历史版本行判死（`_schema_of` 写路径硬校验），
        # 整条构建失败——构建是读路径，平台内置不做摘要复算。
        if op.startswith("$") or str(item.get("engine") or "") == "dcg":
            continue
        if "io_schema_sha256" not in item:
            raise CompileError(
                "bad_spec",
                f"算子 {op}@{label_version} 的 IO 声明摘要未冻结：构建意图发布于本检查之前，"
                "请重新发布模型后再构建",
            )
        frozen_digest = str(item.get("io_schema_sha256") or "").strip()
        if not frozen_digest:
            raise CompileError(
                "bad_spec",
                f"算子 {op}@{label_version} 的 IO 声明摘要未冻结：构建意图发布于本检查之前，"
                "请重新发布模型后再构建",
            )
        row = await db.fetch_one(
            "SELECT input_schema, output_schema, io_schema_sha256"
            "  FROM dfc_operator_version WHERE op = %s AND version = %s",
            (op, _frozen_version_number(item.get("version"))),
        )
        if row is None:
            raise CompileError("bad_spec", f"算子 {op}@{label_version} 已不存在，无法构建")
        # 契约 :997 / §3.3 第 51 条：裸 `string`/`decimal` 的旧声明原样保全可读，但不
        # 获准用于**构建**。摘要三层一致只证明「声明没被改」，不证明「声明本身合规」：
        # 严格化写入之前的版本行摘要一算就对，包却带着缺长度精度的流字段跑起来。所以
        # 在拿到行声明之后再判一次，缺适配就整包 fail closed，要求重新发布模型。
        legacy_declaration = operator_service.version_declaration_problem(
            row.get("input_schema"), row.get("output_schema"), purpose="构建"
        )
        if legacy_declaration:
            raise CompileError("bad_spec", legacy_declaration)
        row_digest = str(row.get("io_schema_sha256") or "").strip()
        if row_digest != frozen_digest:
            raise CompileError(
                "bad_spec",
                f"算子 {op}@{label_version} 的 IO 声明摘要在发布后被改动，请重新发布模型后再构建",
            )
        recomputed = operator_service._io_schema_hash(
            operator_service._schema_of(row.get("input_schema")),
            operator_service._schema_of(row.get("output_schema")),
        )
        if not recomputed or recomputed != row_digest:
            raise CompileError(
                "bad_spec",
                f"算子 {op}@{label_version} 的 IO 声明与登记摘要不一致（版本行可能被改过），"
                "请重新发布模型后再构建",
            )


async def compile_model(
    db: Any,
    model_id: str,
    *,
    target_version: str | None = None,
    env_extra: dict[str, Any] | None = None,
) -> Compiled:
    """读元库草稿并编译（服务端构建进程用；不在请求事务里跑，见 §4.14）。"""
    snapshot = await load_snapshot(db, model_id)
    return compile_snapshot(snapshot, target_version=target_version, env_extra=env_extra)


__all__ = [
    "CHUNK_CONTRACT",
    "CompileError",
    "Compiled",
    "DraftEdge",
    "DraftNode",
    "GENERATOR_VERSION",
    "NODE_TYPES",
    "SNAPSHOT_FORMAT",
    "Snapshot",
    "StepDraft",
    "_assert_operator_io_digest",
    "compile_model",
    "compile_snapshot",
    "default_env",
    "fingerprint_env",
    "fingerprint_package",
    "fingerprint_source",
    "load_snapshot",
    "package_id",
    "parse_snapshot",
    "vtable_schema",
]
