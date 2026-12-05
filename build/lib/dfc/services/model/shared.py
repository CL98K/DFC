"""published 模型的对外安全契约投影（契约 §9.3 `docs/design/接口契约.md:896`、`:900`、`:930`）。

非成员（有 `model` 模块访问权但**不是**模型所属空间成员）只看「共享分类当前
`shared=true` + 版本已发布且当前允许新引用」的模型，而且拿到的必须是本节定义的
**恰好 10 键**白名单：

    {id, name, desc, workspace_id, category_id, version, status,
     input_spec, output_spec, contract_hash}

投影只从**不可变发布快照**（`dfc_asset_snapshot.snapshot_json`）里取输入/输出声明，
绝不读当前草稿，所以发布后改画布不会改变共享视图；`status` 恒为 `"published"`，
`version` 是确切已发布版本。

`contract_hash` 是 `{schema_version:1, asset_id, version, input_spec, output_spec}` 的
RFC 8785 JCS 规范化 UTF-8 字节的 SHA-256（小写 hex）。**设计缺口**：`dfc_model_version`
没有 `contract_hash` 列，且本任务不允许改 schema（`dfc/store/schema/` 是别的并行任务
的写范围），因此这里用不可变版本行（`version` + 发布快照里的 input/output 声明）
确定性重算：同一版本任意时刻、任意进程得到同一值，效果上随版本冻结，但它**不是**
发布时持久化的列值——将来加列时应改为发布时写入、读时直取。
"""

from __future__ import annotations

import json
from typing import Any

from dfc.common import jsonx

#: 共享非成员 DTO 的**精确**键集合（契约 §9.3 `:896`）。多一个键都是泄露：owner、
#: 草稿/最近构建、图、节点 spec、内部依赖、源码、样本、快照、包引用、构建指纹、
#: 发布 operation、revision 一律不出现。
SHARED_MODEL_KEYS = (
    "id",
    "name",
    "desc",
    "workspace_id",
    "category_id",
    "version",
    "status",
    "input_spec",
    "output_spec",
    "contract_hash",
)

#: 对外字段声明只保留「字段名 + 类型 + 是否可为空」：`samples` / 数据默认值 /
#: 数据源键都属于内部实现，不能出现在共享契约里（契约 §9.3 `:896`）。
PUBLIC_FIELD_KEYS = ("name", "type", "nullable")

_SNAPSHOT_IO_SQL = (
    "SELECT v.model_id, v.version, v.promoted_at, s.snapshot_json"
    "  FROM dfc_model_version v"
    "  JOIN dfc_asset_snapshot s ON s.snapshot_id = v.snapshot_id"
    " WHERE v.model_id = ANY(%s)"
    "   AND v.status = 'published'"
    # `published` 但没有 `promoted_at` 的历史行是构建成功（读侧归一化成 built），
    # 与 `publish._version_status` 同一口径：不是「当前允许新引用」的已发布版本。
    "   AND v.promoted_at IS NOT NULL"
    " ORDER BY v.model_id,"
    "          NULLIF(regexp_replace(v.version, '\\D', '', 'g'), '')::int DESC,"
    "          v.version DESC"
)


def _object(raw: Any) -> dict[str, Any]:
    """jsonb 列可能是 dict（驱动已解码）或 str（导出/历史行），统一成 dict。"""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}
    return {}


def public_fields(spec: Any) -> list[dict[str, Any]]:
    """把节点/算子声明的字段列表收成对外安全的 `[{name,type,nullable}]`。

    只认 `fields`（当前形状）与历史快照的 `out`；不认识的键（样本、数据源、
    默认值……）直接丢掉，避免「先取全量再前端隐藏」。
    """
    if not isinstance(spec, dict):
        return []
    fields = spec.get("fields")
    if not isinstance(fields, list):
        fields = spec.get("out")
    if not isinstance(fields, list):
        return []
    out: list[dict[str, Any]] = []
    for item in fields:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            continue
        field: dict[str, Any] = {"name": item["name"]}
        if isinstance(item.get("type"), str):
            field["type"] = item["type"]
        if isinstance(item.get("nullable"), bool):
            field["nullable"] = item["nullable"]
        out.append(field)
    return out


def public_contract_hash(
    asset_id: str,
    version: str,
    input_spec: dict[str, Any],
    output_spec: dict[str, Any],
) -> str:
    """共享契约哈希：JCS 规范化后的 SHA-256（小写 hex，契约 §9.3 `:896`）。

    `version` 取 DTO 里给客户看的字符串形态（模型 `"v3"`、算子 `"2"`），保证哈希
    和响应里的 `version` 一一对应；`asset_id` 就是 `id`。
    """
    return jsonx.canonical_digest(
        {
            "schema_version": 1,
            "asset_id": str(asset_id),
            "version": str(version),
            "input_spec": input_spec,
            "output_spec": output_spec,
        }
    )


async def shared_categories(db: Any) -> set[tuple[str, str]]:
    """当前 `shared=true` 的分类，返回 `{(workspace_id, category_id)}`。

    方向约束（shared 只对 model/operator 开放）由分类写路径保证，这里只信列值。
    """
    rows = await db.fetch_all(
        "SELECT workspace_id, id FROM dfc_asset_classification WHERE shared = TRUE"
    )
    return {(str(row["workspace_id"]), str(row["id"])) for row in rows}


def _pair(row: dict[str, Any]) -> tuple[str, str]:
    return (str(row.get("workspace_id") or ""), str(row.get("category_id") or ""))


def _io_specs(snapshot: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """从发布快照取**输入声明**与**输出声明**（只留对外字段）。

    快照节点条目的 `spec` 是发布瞬间冻结的节点 spec：`input` 节点声明
    `{fields, samples}`，`output` 节点声明 `{fields}`（历史快照可能是 `out`）。
    只取 `fields`，`samples` 永远不进共享契约。
    """
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list):
        return {"fields": []}, {"fields": []}

    def one_of(node_type: str, saved_key: str) -> dict[str, Any]:
        for node in nodes:
            if not isinstance(node, dict) or node.get("node_type") != node_type:
                continue
            spec = node.get("spec")
            if isinstance(spec, dict):
                fields = public_fields(spec)
                if fields:
                    return {"fields": fields}
            saved = node.get(saved_key)
            if isinstance(saved, dict):
                fields = public_fields(saved)
                if fields:
                    return {"fields": fields}
            # 找到节点就算数：显式空声明也是合法声明
            return {"fields": []}
        return {"fields": []}

    return one_of("input", "input_schema"), one_of("output", "output_schema")


def _payload(head: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    """单个已发布版本的共享 DTO（列表 / 详情 / 版本历史共用这一个函数）。"""
    snapshot = _object(row.get("snapshot_json"))
    input_spec, output_spec = _io_specs(snapshot)
    version = str(row["version"])
    header = snapshot.get("header")
    header = header if isinstance(header, dict) else {}
    name = header.get("name")
    desc = header.get("desc")
    asset_id = str(head["id"])
    return {
        "id": asset_id,
        "name": name if isinstance(name, str) else str(head.get("name") or ""),
        "desc": desc if isinstance(desc, str) else head.get("descr"),
        "workspace_id": head.get("workspace_id"),
        "category_id": head.get("category_id"),
        "version": version,
        "status": "published",
        "input_spec": input_spec,
        "output_spec": output_spec,
        "contract_hash": public_contract_hash(asset_id, version, input_spec, output_spec),
    }


async def _published_rows(db: Any, model_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    if not model_ids:
        return grouped
    rows = await db.fetch_all(_SNAPSHOT_IO_SQL, (model_ids,))
    for row in rows:
        grouped.setdefault(str(row["model_id"]), []).append(row)
    return grouped


def _pick(head: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    """优先线上指针 `current_version`，否则版本号最大的已发布版本。"""
    current = head.get("current_version")
    for row in rows:
        if current is not None and str(row["version"]) == str(current):
            return row
    return rows[0]


async def shared_model_payloads(
    db: Any,
    heads: list[dict[str, Any]],
    pairs: set[tuple[str, str]] | None = None,
) -> dict[str, dict[str, Any]]:
    """给定模型头，返回「可被非成员共享读」的 `{model_id: 10 键 DTO}`。

    同时成立才出现：分类当前 `shared=true`、存在 `status='published'` 且带
    `promoted_at` 的版本、该版本有发布快照。任一不成立就当作不存在（调用方据此
    404 / 列表不出现），不泄露存在性。
    """
    if pairs is None:
        pairs = await shared_categories(db)
    candidates = [head for head in heads if _pair(head) in pairs]
    if not candidates:
        return {}
    grouped = await _published_rows(db, sorted({str(head["id"]) for head in candidates}))
    out: dict[str, dict[str, Any]] = {}
    for head in candidates:
        rows = grouped.get(str(head["id"]))
        if not rows:
            continue
        out[str(head["id"])] = _payload(head, _pick(head, rows))
    return out


async def shared_model_versions(db: Any, head: dict[str, Any]) -> list[dict[str, Any]]:
    """非成员可看的版本历史：只列当前允许新引用的已发布版本，逐项同一 10 键投影。"""
    pairs = await shared_categories(db)
    if _pair(head) not in pairs:
        return []
    rows = (await _published_rows(db, [str(head["id"])])).get(str(head["id"]), [])
    return [_payload(head, row) for row in rows]
