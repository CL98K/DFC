"""整图校验摘要（restore 前后重算比对，台账 §3.1 第 6 条）。

**为什么不是 `content_hash`**
`dfc_asset_snapshot.content_hash`（`gate._insert_snapshot`）是**整条快照**的 JCS 摘要，
它只证明「落库的字节没被改过」。它回答不了本任务要问的问题：恢复出来的**图**是否还是
冻结时那张图？快照 JSON 里还有 layout（画布坐标）、header（名称/说明）、settings、
package 等非图内容，而恢复真正的落点是 `_model_payload_from_snapshot` →
`model_service._save_draft_tx` 的图语义重建；这中间任何一个环节让图偏离，字节摘要都
依然「对得上」。所以需要一份**只看图语义**的摘要。

**摘要口径（本模块定义的规范形式）**
- 覆盖：节点 `{node_id, node_type, title, sub, spec}` 与边
  `{edge_id, from_node, to_node, label}`。
  `spec` 是节点语义的完整载体：算子声明（`operator_ref` 的 op + 钉住版本）、输入输出
  绑定（`fields` / `out`）、参数（`params`）、资源与文件输入钉住（`resources` /
  `file_inputs`）。发布快照里的 `operator` / `params` / `input_schema` /
  `output_schema` / `resources` / `file_inputs` 都是从 `spec` 派生的（见
  `gate._model_node_entry`），重复纳入只会让摘要随派生逻辑变化漂移。
- 不覆盖：`layout`（画布坐标，属呈现）、`header`（名称/说明，是可编辑的描述）、
  `settings_snapshot` / `package`（由 `fingerprints.environment/package` 单独摘要）、
  `dependencies` / `fingerprints`（由 `_assert_model_dependencies` 与指纹合同负责）、
  以及 `asset_kind` / `asset_id` / `workspace_id` / `schema_version` / `version`
  （资产身份，由 `_verify_snapshot` 校验，且同一张图可以出现在不同版本快照里）。
- 顺序无关：节点按 `node_id`、边按 `(from_node, to_node, label, edge_id)` 排序后再
  序列化，因此「集合相同的等价图」无论插入顺序、遍历顺序、字段书写顺序如何，摘要一致。
- 算法：`sha256(JCS(规范图))` 的 64 位小写十六进制，复用 `dfc.common.jsonx`
  （RFC 8785：UTF-16 键序、最短数字、严格转义），与库内其它摘要同构。

**已知边界**（报告 `docs/impl/subagents/restore-digest.md` 有完整说明）
- 边语义闭集 `dfc_model_edge.edge_type`（stream/batch）没有进发布快照，因此本摘要
  覆盖不到它；这是快照结构的既有缺口，不在本任务改。
"""

from __future__ import annotations

from typing import Any, Iterable

from dfc.common import jsonx

#: 快照里保存整图摘要的键名（`gate._build_model_snapshot` 落，restore 三处比对）
GRAPH_DIGEST_KEY = "graph_digest"

#: 摘要口径版本：以后若要改覆盖字段，必须换版本号，否则旧快照会被判成「被篡改」
GRAPH_DIGEST_VERSION = 1

class GraphDigestError(ValueError):
    """整图结构不足以计算摘要（缺 id、重复 id、spec 无法解析）。"""


def _text(value: Any, default: str = "") -> str:
    if value is None:
        return default
    return value if isinstance(value, str) else str(value)


def _spec_of(item: dict[str, Any]) -> dict[str, Any]:
    """取节点语义：快照 entry 用 `spec`，库行用 `spec_json`（可能是 str/jsonb）。"""
    spec = item.get("spec")
    if isinstance(spec, dict):
        return spec
    if spec is not None:
        raise GraphDigestError("节点 spec 必须是对象")
    raw = item.get("spec_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            parsed = jsonx.loads_strict(text)
        except Exception as exc:  # noqa: BLE001 - 库里的坏 JSON 也要说清是哪一种
            raise GraphDigestError(f"节点 spec 无法解析：{exc}") from exc
        if not isinstance(parsed, dict):
            raise GraphDigestError("节点 spec 必须是对象")
        return parsed
    if raw is None:
        return {}
    raise GraphDigestError("节点 spec 必须是对象")


def node_record(item: dict[str, Any]) -> dict[str, Any]:
    """一个节点的规范记录；只保留图语义字段。"""
    if not isinstance(item, dict):
        raise GraphDigestError("节点必须是对象")
    node_id = _text(item.get("node_id") or item.get("id"))
    if not node_id:
        raise GraphDigestError("节点缺少 node_id，无法计算整图摘要")
    return {
        "node_id": node_id,
        "node_type": _text(item.get("node_type") or item.get("type")),
        "title": _text(item.get("title")),
        "sub": _text(item.get("sub")),
        "spec": _spec_of(item),
    }


def edge_record(item: dict[str, Any]) -> dict[str, Any]:
    """一条边的规范记录；只保留图语义字段（坐标/样式不算）。"""
    if not isinstance(item, dict):
        raise GraphDigestError("边必须是对象")
    edge_id = _text(item.get("edge_id") or item.get("id"))
    from_node = _text(item.get("from_node") or item.get("from"))
    to_node = _text(item.get("to_node") or item.get("to"))
    if not edge_id or not from_node or not to_node:
        raise GraphDigestError("边缺少 edge_id/from_node/to_node，无法计算整图摘要")
    return {
        "edge_id": edge_id,
        "from_node": from_node,
        "to_node": to_node,
        "label": _text(item.get("label")),
    }


def normalized_graph(nodes: Iterable[dict[str, Any]], edges: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """把整图折成**顺序无关**的规范形式（摘要的输入）。"""
    node_records: list[dict[str, Any]] = []
    seen_nodes: set[str] = set()
    for item in nodes or ():
        record = node_record(item)
        if record["node_id"] in seen_nodes:
            raise GraphDigestError(f"节点 {record['node_id']} 重复，整图不合法")
        seen_nodes.add(record["node_id"])
        node_records.append(record)
    node_records.sort(key=lambda record: record["node_id"])

    edge_records: list[dict[str, Any]] = []
    for item in edges or ():
        edge_records.append(edge_record(item))
    edge_records.sort(
        key=lambda record: (record["from_node"], record["to_node"], record["label"], record["edge_id"])
    )
    return {"graph_digest_version": GRAPH_DIGEST_VERSION, "nodes": node_records, "edges": edge_records}


def graph_digest_from(nodes: Iterable[dict[str, Any]], edges: Iterable[dict[str, Any]]) -> str:
    """由节点/边集合直接算整图摘要。"""
    return jsonx.canonical_digest(normalized_graph(nodes, edges))


def graph_digest(snapshot: dict[str, Any]) -> str:
    """由快照（`gate._build_model_snapshot` 的形状）算整图摘要。"""
    if not isinstance(snapshot, dict):
        raise GraphDigestError("快照必须是对象")
    return graph_digest_from(snapshot.get("nodes") or (), snapshot.get("edges") or ())


def frozen_digest(snapshot: dict[str, Any]) -> str | None:
    """快照里冻结的整图摘要；老快照/手搓快照没有这个键时返回 None。"""
    if not isinstance(snapshot, dict):
        return None
    value = snapshot.get(GRAPH_DIGEST_KEY)
    return value if isinstance(value, str) and value else None


def detail_of(snapshot: dict[str, Any]) -> dict[str, Any]:
    """落到日志/审计里的摘要细节（不含整图，避免日志爆炸）。"""
    graph = normalized_graph(snapshot.get("nodes") or (), snapshot.get("edges") or ())
    return {
        "graph_digest_version": graph["graph_digest_version"],
        "node_count": len(graph["nodes"]),
        "edge_count": len(graph["edges"]),
    }
