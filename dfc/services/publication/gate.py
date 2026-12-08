"""发布门禁、资产快照与版本恢复（契约 §9.11 / 架构附录 A.1.12）。

口径（与设计文档逐条对应）：

* 快照是版本详情/画布/对比/恢复的**权威完整快照**，`schema_version=1`，
  严格按 A.1.12 的 model / flow 判别联合结构构造，写入 `dfc_asset_snapshot`
  后不可修改；`content_hash` 为规范 JSON 的 SHA-256。
* `kind=build_snapshot|published` 是唯一的两种历史项；普通草稿保存不产生
  历史项（草稿由 `draft_revision` 表达）。失败 / unknown 构建只留 operation
  诊断，不伪造可恢复的成功历史。
* 发布进度只在 `dfc_publication_operation.phase` 表达：
  `building → awaiting_grayscale → grayscale → awaiting_confirmation → ready
  → completed`，任一非终态可 `failed` / `unknown`，`unknown` 只能由有证据的
  reconcile 结算。每步都用 `WHERE id + state_revision + phase` CAS 并递增
  `state_revision`；非法转移一律 409 `publication.gate_not_ready`。
* 人工确认（approval）绑定**具体的 state_revision** 与当时的证据 hash
  （快照 / 候选集 / 设置 / 灰度测试），`UNIQUE(operation_id,
  reviewed_state_revision)` 之外的任何变化都会让旧批准失效。
* **只有 promote 会动线上指针**：model 侧是 `dfc_model.version`，flow 侧是
  `dfc_flow.release`，两者与 operation 的 CAS 在同一事务里完成，并置
  `phase=completed`。构建成功只更新 `dfc_model_version.status`。
* rollback 只把目标版本复制成**新草稿**并写一条新 operation，不覆盖历史、
  不直接挪线上指针。
"""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable, Sequence

from dfc.build.lookup_bindings import resource_problem
from dfc.common import ids, jsonx, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.runtime.transport.protocol import (
    MAX_WIRE_MESSAGE_BYTES,
    TransportError,
    check_wire_budget,
    wire_bytes,
)
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.flow import flow as flow_service
from dfc.services.flow import nodata as nodata_service
from dfc.services.model import model as model_service
from dfc.services.model import publish as publish_service
from dfc.services.model import shared as shared_contract
from dfc.services.model.graph_digest import (
    GRAPH_DIGEST_KEY,
    frozen_digest,
    graph_digest,
    graph_digest_from,
)
from dfc.services.workspace import scope

log = logging.getLogger(__name__)

# --- 状态机 ---------------------------------------------------------------

PHASES = (
    "building",
    "awaiting_grayscale",
    "grayscale",
    "awaiting_confirmation",
    "ready",
    "completed",
    "failed",
    "unknown",
)

_UNKNOWN_RECOVERY = ("building", "awaiting_grayscale", "grayscale", "awaiting_confirmation", "ready", "failed")

TRANSITIONS: dict[str, tuple[str, ...]] = {
    "building": ("awaiting_grayscale", "failed", "unknown"),
    "awaiting_grayscale": ("grayscale", "failed", "unknown"),
    "grayscale": ("awaiting_confirmation", "ready", "failed", "unknown"),
    "awaiting_confirmation": ("ready", "failed", "unknown"),
    "ready": ("completed", "failed", "unknown"),
    # 拒绝确认留 failed 且不能 promote；failed 只能靠有证据的对账重新结算。
    "failed": ("unknown",),
    # unknown 只有 reconcile 能把它送回原安全阶段。
    "unknown": _UNKNOWN_RECOVERY,
    "completed": (),
}

SNAPSHOT_KINDS = ("build_snapshot", "published")
SNAPSHOT_SCHEMA_VERSION = 1
ASSET_KINDS = ("model", "flow")

SAFE_ERROR_APPROVAL_REJECTED = "approval_rejected"

STATE_DOMAIN = "publication"

# --- 权限声明 -------------------------------------------------------------

MODEL_READ = ("model", "model.read", "read")
MODEL_WRITE = ("model", "model.draft.write", "maintenance")
MODEL_PUBLISH = ("model", "model.publish", "maintenance")
MODEL_PUBLISH_READ = ("model", "model.publish", "read")
FLOW_READ = ("flow", "flow.read", "read")
FLOW_WRITE = ("flow", "flow.draft.write", "maintenance")
FLOW_PUBLISH = ("flow", "flow.publish", "maintenance")
FLOW_PUBLISH_READ = ("flow", "flow.publish", "read")

_PUBLISH_PERMS = {
    "model": {"read": MODEL_PUBLISH_READ, "maintenance": MODEL_PUBLISH},
    "flow": {"read": FLOW_PUBLISH_READ, "maintenance": FLOW_PUBLISH},
}
_WRITE_PERMS = {"model": MODEL_WRITE, "flow": FLOW_WRITE}

# --- 设置默认值 -----------------------------------------------------------

SETTING_PREFIX = "publication."
DEFAULT_SETTINGS = {
    "require_grayscale": True,
    "require_manual_confirm": True,
    "grayscale_blocks": 1,
}

_MAX_NOTE = 500
_MAX_VALUE_CHARS = 200
_MAX_CHANGES = 2000
_UNSET = object()


def assert_intent(user: dict, spec: Sequence[str]) -> None:
    """多维授权判定（服务层用，配合 handler 的 auth_only_methods）。"""
    perm.assert_can(user, spec[0], spec[1], spec[2])


def assert_publish_intent(user: dict, asset_kind: str, intent: str = "maintenance") -> None:
    assert_intent(user, _PUBLISH_PERMS[asset_kind][intent])


# --- 基础读写 -------------------------------------------------------------


def _json_load(raw: Any) -> Any:
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return {}
    return raw


def _object(raw: Any) -> dict:
    value = _json_load(raw)
    return value if isinstance(value, dict) else {}


def _json_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _dt_text(value: Any) -> Any:
    """TIMESTAMPTZ 列读出是 datetime，必须格式化成文本才能进响应体。"""
    if isinstance(value, str) or value is None:
        return value
    return timeutil.fmt(value)


async def _one(source: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    return await scope.row(source, sql, params)


async def _all(source: Any, sql: str, params: Sequence[Any] = ()) -> list:
    return await scope.rows(source, sql, params)


async def _value(source: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    return await scope.value(source, sql, params)


_SNAPSHOT_COLS = (
    "snapshot_id, workspace_id, asset_kind, asset_id, kind, source_draft_revision, "
    "version, build_id, restored_from, content_hash, created_by, created_at"
)

_OPERATION_COLS = (
    "id, workspace_id, asset_kind, asset_id, version, build_id, requested_by, "
    "frozen_draft_revision, snapshot_id, content_hash, settings_snapshot_json, "
    "candidate_nodes_json, phase, state_revision, test_execution_id, approval_id, "
    "safe_error_code, created_at, updated_at"
)


# --- 参数解析 -------------------------------------------------------------


def parse_note(body: dict, field: str = "note") -> str | None:
    raw = body.get(field)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise bad_param(field, "必须是字符串")
    text = raw.strip()
    if not text:
        return None
    if len(text) > _MAX_NOTE:
        raise bad_param(field, f"不能超过 {_MAX_NOTE} 个字符")
    return text


def parse_expected_state_revision(body: dict, if_match: str | None) -> int:
    """operation 的 CAS：优先 If-Match: "publication-<state_revision>"，其次 body。"""
    if if_match:
        return scope.parse_if_match(if_match, "publication")
    raw = body.get("expected_state_revision")
    if raw is None:
        raise ApiError(
            "common.precondition_required",
            "这次操作用到的版本号没带上：请先刷新页面读到最新版本，再重新提交",
        )
    return _positive_int(raw, "expected_state_revision")


def parse_optional_int(body: dict, field: str) -> int | None:
    raw = body.get(field)
    if raw is None:
        return None
    return _positive_int(raw, field)


def _positive_int(raw: Any, field: str) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        if isinstance(raw, str) and raw.strip().isdigit():
            raw = int(raw.strip())
        else:
            raise bad_param(field, "必须是正整数")
    if int(raw) < 1:
        raise bad_param(field, "必须是正整数")
    return int(raw)


def assert_transition(current: str, target: str) -> None:
    if target not in TRANSITIONS.get(current, ()):
        raise ApiError(
            "publication.gate_not_ready",
            f"发布操作当前阶段为 {current}，不能直接进入 {target}",
        )


def _require_state_revision(row: dict, expected: int) -> int:
    current = int(row["state_revision"])
    if current != expected:
        raise ApiError(
            "common.version_conflict",
            f"发布操作状态已变化（当前 {current}，你基于 {expected}），请刷新后重试",
        )
    return current


# --- 设置与指纹 -----------------------------------------------------------


def _coerce_setting(raw: Any) -> Any:
    if not isinstance(raw, str):
        return raw
    text = raw.strip()
    if text.lower() in ("true", "false"):
        return text.lower() == "true"
    try:
        return json.loads(text)
    except ValueError:
        return text


async def load_settings(source: Any) -> dict:
    rows = await _all(source, "SELECT key, value FROM dfc_setting WHERE key LIKE %s", (SETTING_PREFIX + "%",))
    settings = dict(DEFAULT_SETTINGS)
    for row in rows:
        settings[str(row["key"])[len(SETTING_PREFIX) :]] = _coerce_setting(row["value"])
    blocks = settings.get("grayscale_blocks")
    try:
        settings["grayscale_blocks"] = max(1, int(blocks or 1))
    except (TypeError, ValueError):
        settings["grayscale_blocks"] = 1
    settings["require_grayscale"] = bool(settings.get("require_grayscale", True))
    settings["require_manual_confirm"] = bool(settings.get("require_manual_confirm", True))
    return settings


def _pin_list(raw: Any) -> list[dict]:
    items = raw if isinstance(raw, list) else []
    out = []
    for item in items:
        if not isinstance(item, dict):
            continue
        ident = item.get("id") or item.get("resource_id") or item.get("file_input_id")
        if not isinstance(ident, str) or not ident:
            continue
        version = item.get("version") or item.get("version_id") or ""
        digest = item.get("sha256") or jsonx.canonical_digest(item)
        out.append({"id": ident, "version": str(version), "sha256": str(digest)})
    return out


def _fingerprints(entries: Iterable[dict], dependencies: list[dict], settings: dict, package: dict) -> dict:
    groups: dict[str, list] = {"operator": [], "resource": [], "file_input": []}
    for dep in dependencies:
        bucket = groups.get(dep["kind"])
        if bucket is not None:
            bucket.append([dep["id"], dep["version"], dep["sha256"]])
    for bucket in groups.values():
        bucket.sort()
    return {
        "operator": jsonx.canonical_digest(groups["operator"]),
        "resource": jsonx.canonical_digest(groups["resource"]),
        "file_input": jsonx.canonical_digest(groups["file_input"]),
        "package": jsonx.canonical_digest(package or {}),
        "environment": jsonx.canonical_digest(settings or {}),
    }


def _dependencies(entries: Iterable[dict]) -> list[dict]:
    seen: dict[tuple, dict] = {}
    for entry in entries:
        operator = entry.get("operator")
        if isinstance(operator, dict):
            seen[("operator", operator["id"], operator["version"])] = {
                "kind": "operator",
                "id": operator["id"],
                "version": operator["version"],
                "sha256": operator["sha256"],
            }
        for kind, field in (("resource", "resources"), ("file_input", "file_inputs")):
            for pin in entry.get(field) or []:
                seen[(kind, pin["id"], pin["version"])] = {
                    "kind": kind,
                    "id": pin["id"],
                    "version": pin["version"],
                    "sha256": pin["sha256"],
                }
    return [seen[key] for key in sorted(seen)]


# --- model 快照 -----------------------------------------------------------


async def _operator_pins(
    source: Any, pins: set[tuple[str, int]]
) -> dict[tuple[str, int], dict]:
    """冻结/校验算子指纹，按节点**钉住**的 `(op, version)` 取，而不是取最新。

    只认 `status = 'published'` 的算子版本（契约 §9.11）：发布候选快照不许把还在
    `draft`/`offline`/`grayscale` 的版本钉进依赖，否则「已发布」的模型包会依赖一个
    从没上线过的算子版本。取最新已发布会让快照里的算子版本与画布上看到的不是同一份，
    所以查询后还要按请求的版本号过滤，缺的留空（由上层报不可发布）。
    """
    if not pins:
        return {}
    names = sorted({op for op, _ in pins})
    rows = await _all(
        source,
        "SELECT op, version, code_sha256, input_schema, output_schema"
        "  FROM dfc_operator_version"
        "  WHERE op = ANY(%s) AND status = 'published' ORDER BY version DESC",
        (names,),
    )
    available: dict[tuple[str, int], dict] = {}
    for row in rows:
        key = (str(row["op"]), int(row["version"]))
        available.setdefault(key, row)
    # 延迟 import：算子服务依赖模型/空间模块，顶层 import 会与模型服务成环（同
    # `dfc/build/compiler.py::_assert_operator_io_digest` 的处理）。
    from dfc.services.operator import operator as operator_service

    chosen: dict[tuple[str, int], dict] = {}
    for key in pins:
        row = available.get(key)
        if row is None:
            continue
        # 契约 :997 / §3.3 第 51 条：版本行上的裸 `string`/`decimal` 原样保全可读，但
        # 不获准被新的发布候选钉进依赖（「新引用这个版本」）。拦在冻结之前，让请求人
        # 先换合规版本，而不是等切面发出去、构建时才整包失败。
        problem = operator_service.version_declaration_problem(
            row.get("input_schema"), row.get("output_schema"), purpose="发布"
        )
        if problem:
            raise ApiError("operator.not_publishable", problem)
        chosen[key] = {
            "id": key[0],
            "version": f"v{key[1]}",
            "sha256": str(row["code_sha256"] or ""),
        }
    return chosen


def _model_node_entry(row: dict, operators: dict[tuple[str, int], dict]) -> dict:
    spec = _object(row.get("spec_json"))
    operator = None
    pin = model_service.operator_pin(spec)
    if pin is not None and pin[1] is not None:
        operator = operators.get((pin[0], pin[1]))
    fields = spec.get("fields")
    out_fields = spec.get("out")
    return {
        "node_id": str(row["node_id"]),
        "node_type": str(row["node_type"] or ""),
        "title": str(row["title"] or ""),
        "sub": row["sub"],
        "operator": operator,
        "spec": spec,
        "params": spec.get("params") if isinstance(spec.get("params"), dict) else {},
        "input_schema": {"fields": fields} if isinstance(fields, list) else {},
        "output_schema": {"fields": out_fields} if isinstance(out_fields, list) else {},
        "resources": _pin_list(spec.get("resources")),
        "file_inputs": _pin_list(spec.get("file_inputs")),
    }


async def _model_graph(source: Any, model_id: str) -> tuple[list[dict], list[dict]]:
    node_rows = await _all(source, publish_service._NODE_SQL, (model_id,))
    edge_rows = await _all(source, publish_service._EDGE_SQL, (model_id,))
    return node_rows, edge_rows


async def _build_model_snapshot(
    source: Any,
    head: dict,
    *,
    workspace_id: str,
    version: str,
    source_draft_revision: int,
    settings: dict,
    package: dict | None = None,
) -> tuple[dict, list[dict]]:
    node_rows, edge_rows = await _model_graph(source, str(head["id"]))
    pins: set[tuple[str, int]] = set()
    for row in node_rows:
        pin = model_service.operator_pin(_object(row.get("spec_json")))
        if pin is not None and pin[1] is not None:
            pins.add((pin[0], pin[1]))
    operators = await _operator_pins(source, pins)
    entries = [_model_node_entry(row, operators) for row in node_rows]
    dependencies = _dependencies(entries)
    frozen_package = package if isinstance(package, dict) else {
        "package_id": f"{head['id']}@{version}",
        "ref": "",
        "manifest_sha256": "",
        "content_sha256": "",
    }
    snapshot = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "workspace_id": workspace_id,
        "asset_kind": "model",
        "asset_id": str(head["id"]),
        "version": version,
        "source_draft_revision": int(source_draft_revision),
        "header": {"name": str(head["name"] or ""), "desc": str(head["descr"] or "")},
        "settings_snapshot": dict(settings),
        "layout": {
            "nodes": [
                {
                    "node_id": str(row["node_id"]),
                    "x": float(row["x"] or 0),
                    "y": float(row["y"] or 0),
                    "w": float(row["w"] or 0),
                    "h": float(row["h"] or 0),
                }
                for row in node_rows
            ]
        },
        "nodes": entries,
        "edges": [
            {
                "edge_id": str(row["edge_id"]),
                "from_node": str(row["from_node"]),
                "to_node": str(row["to_node"]),
                "label": row["label"],
            }
            for row in edge_rows
        ],
        "dependencies": dependencies,
        "fingerprints": _fingerprints(entries, dependencies, settings, frozen_package),
        "package": frozen_package,
    }
    # 整图摘要与快照一起冻结（台账 §3.1 第 6 条）：restore 前核对冻结值、写入后回读重算，
    # 任何一处不符都拒绝恢复，见 `_restore_model_snapshot_atomic`。
    snapshot[GRAPH_DIGEST_KEY] = graph_digest(snapshot)
    candidates = [
        {"node_id": entry["node_id"], "operator": entry["operator"]}
        for entry in entries
        if isinstance(entry.get("operator"), dict)
    ]
    return snapshot, candidates


def _model_canvas_problem(nodes: list[dict], edges: list[dict]) -> str | None:
    """复用 §9.3 的画布门禁（快照中层以 A.1.12 结构表达）。"""
    api_nodes = [
        {
            "id": node["node_id"],
            "type": node["node_type"],
            "title": node["title"],
            "sub": node["sub"],
            "x": 0,
            "y": 0,
            "w": 0,
            "h": 0,
            "spec": node["spec"],
        }
        for node in nodes
    ]
    api_edges = [
        {"id": edge["edge_id"], "from": edge["from_node"], "to": edge["to_node"], "label": edge["label"]}
        for edge in edges
    ]
    return publish_service._canvas_problem(api_nodes, api_edges)


# --- flow 快照 ------------------------------------------------------------


async def _datasource_revisions(source: Any, ds_ids: set[str]) -> dict[str, int]:
    if not ds_ids:
        return {}
    rows = await _all(
        source,
        "SELECT id, revision FROM dfc_datasource WHERE id = ANY(%s)",
        (sorted(ds_ids),),
    )
    out = {}
    for row in rows:
        try:
            out[str(row["id"])] = int(row["revision"] or 0)
        except (TypeError, ValueError):
            out[str(row["id"])] = 0
    return out


def _flow_input_datasource(step_id: str, read: dict, revision: int) -> dict:
    schema = {"table": read.get("table") or ""}
    return {
        "input_id": f"{step_id}:src",
        "kind": "datasource",
        "datasource_id": str(read.get("ds_id") or ""),
        "datasource_revision": int(revision),
        "credential_ref": str(read.get("credential_ref") or ""),
        "credential_version": str(read.get("credential_version") or ""),
        "source_version": {},
        "read_json": dict(read),
        "schema": schema,
        "schema_sha256": jsonx.canonical_digest(schema),
    }


def _flow_sink(write: dict, revision: int) -> dict:
    mapping = write.get("mapping") if isinstance(write.get("mapping"), dict) else {}
    return {
        "datasource_id": str(write.get("ds_id") or ""),
        "datasource_revision": int(revision),
        "credential_ref": str(write.get("credential_ref") or ""),
        "credential_version": str(write.get("credential_version") or ""),
        "write_json": dict(write),
        "write_policy": str(write.get("mode") or "upsert"),
        "mapping": dict(mapping),
        "target": {"table": str(write.get("table") or "")},
        "partition_capability": {},
        "key_range_capability": {},
        "object_version_capability": {},
    }


def _flow_model_dependency(model_ref: str | None, packages: dict[str, dict]) -> dict | None:
    if not model_ref:
        return None
    model_id, _, version = str(model_ref).partition("@")
    info = packages.get(str(model_ref), {})
    return {
        "id": model_id,
        "version": version,
        "snapshot_id": info.get("snapshot_id"),
        "content_hash": info.get("content_hash") or "",
        "package_id": info.get("package_ref") or f"{model_id}@{version}",
        "package_ref": info.get("package_ref") or "",
        "manifest_sha256": info.get("manifest_sha256") or "",
    }


async def _model_packages(source: Any, refs: set[str]) -> dict[str, dict]:
    """按 `model_id@version` 取版本行与 package 行（只取引用，不读客户值）。"""
    if not refs:
        return {}
    pairs = []
    for ref in sorted(refs):
        model_id, _, version = str(ref).partition("@")
        pairs.append((model_id, version))
    pairs.sort()
    out: dict[str, dict] = {}
    for model_id, version in pairs:
        row = await _one(
            source,
            "SELECT v.snapshot_id, v.package_ref, s.content_hash FROM dfc_model_version v "
            "LEFT JOIN dfc_asset_snapshot s ON s.snapshot_id = v.snapshot_id "
            "WHERE v.model_id = %s AND v.version = %s",
            (model_id, version),
        )
        manifest = await _one(
            source,
            "SELECT manifest_json FROM dfc_package WHERE model_id = %s AND version = %s",
            (model_id, version),
        )
        out[f"{model_id}@{version}"] = {
            "snapshot_id": row["snapshot_id"] if row else None,
            "content_hash": row["content_hash"] if row else "",
            "package_ref": (row["package_ref"] if row else None) or "",
            "manifest_sha256": jsonx.canonical_digest(_object(manifest["manifest_json"])) if manifest else "",
        }
    return out


async def _build_flow_snapshot(
    source: Any,
    head: dict,
    *,
    workspace_id: str,
    version: str,
    source_draft_revision: int,
    settings: dict,
) -> tuple[dict, list[dict]]:
    draft = await flow_service.load_draft(source, head["id"])
    steps = draft.get("steps") or []
    ds_ids = set()
    for step in steps:
        for side in ("read", "write"):
            spec = step.get(side)
            if isinstance(spec, dict) and spec.get("ds_id"):
                ds_ids.add(str(spec["ds_id"]))
    revisions = await _datasource_revisions(source, ds_ids)
    refs = {str(step["model_ref"]) for step in steps if step.get("model_ref")}
    packages = await _model_packages(source, refs)
    nodes = []
    layout = []
    for step in steps:
        step_id = str(step["id"])
        kind = str(step.get("kind") or "")
        inputs: list[dict] = []
        if kind == "extract":
            read = step.get("read") if isinstance(step.get("read"), dict) else None
            if read is None:
                raise ApiError("flow.restore_unavailable", f"步骤 {step_id} 缺少外部源定义，不能冻结快照")
            inputs.append(_flow_input_datasource(step_id, read, revisions.get(str(read.get("ds_id")), 0)))
        else:
            for item in step.get("inputs") or []:
                schema = {}
                inputs.append(
                    {
                        "input_id": f"{step_id}:{item['from']}:{item.get('role') or 'stream'}",
                        "kind": "step",
                        "from_step": str(item["from"]),
                        "role": str(item.get("role") or "stream"),
                        "schema": schema,
                        "schema_sha256": jsonx.canonical_digest(schema),
                    }
                )
        sink = None
        if kind == "load":
            write = step.get("write") if isinstance(step.get("write"), dict) else None
            if write is None:
                raise ApiError("flow.restore_unavailable", f"步骤 {step_id} 缺少目标定义，不能冻结快照")
            sink = _flow_sink(write, revisions.get(str(write.get("ds_id")), 0))
        nodes.append(
            {
                "step_id": step_id,
                "name": str(step.get("name") or step_id),
                "kind": kind,
                "model": _flow_model_dependency(step.get("model_ref"), packages),
                "inputs": inputs,
                "sink": sink,
            }
        )
        layout.append(
            {
                "step_id": step_id,
                "x": float(step.get("x") or 0),
                "y": float(step.get("y") or 0),
                "w": float(step.get("w") or 0),
                "h": float(step.get("h") or 0),
            }
        )
    edges = [
        {
            "edge_id": f"e{index}",
            "from_step": str(edge.get("from") or ""),
            "to_step": str(edge.get("to") or ""),
            "role": str(edge.get("role") or "stream"),
        }
        for index, edge in enumerate(draft.get("edges") or [], 1)
    ]
    dependencies = []
    seen: dict[tuple, dict] = {}
    for node in nodes:
        model = node.get("model")
        if isinstance(model, dict):
            seen[("package", model["id"], model["version"])] = {
                "kind": "package",
                "id": model["id"],
                "version": model["version"],
                "sha256": model["content_hash"],
            }
        for item in node.get("inputs") or []:
            if item["kind"] == "datasource":
                seen[("datasource", item["datasource_id"], str(item.get("credential_version") or ""))] = {
                    "kind": "datasource",
                    "id": item["datasource_id"],
                    "version": str(item.get("credential_version") or ""),
                    "sha256": jsonx.canonical_digest(item.get("read_json") or {}),
                }
            elif item["kind"] == "resource":
                seen[("resource", item["resource_id"], str(item.get("resource_version_id") or ""))] = {
                    "kind": "resource",
                    "id": item["resource_id"],
                    "version": str(item.get("resource_version_id") or ""),
                    "sha256": str(item.get("sha256") or ""),
                }
    dependencies = [seen[key] for key in sorted(seen)]
    snapshot = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "workspace_id": workspace_id,
        "asset_kind": "flow",
        "asset_id": str(head["id"]),
        "version": version,
        "source_draft_revision": int(source_draft_revision),
        "header": {"name": str(head["name"] or ""), "desc": str(head.get("descr") or "")},
        "settings_snapshot": dict(settings),
        "layout": {"steps": layout},
        "nodes": nodes,
        "edges": edges,
        "dependencies": dependencies,
        "fingerprints": _fingerprints(_flow_fp_entries(nodes), dependencies, settings, {}),
    }
    candidates = [
        {"step_id": node["step_id"], "model": node["model"]} for node in nodes if isinstance(node.get("model"), dict)
    ]
    return snapshot, candidates


def _flow_fp_entries(nodes: Iterable[dict]) -> list[dict]:
    entries = []
    for node in nodes:
        resources = []
        for item in node.get("inputs") or []:
            if item.get("kind") == "resource":
                resources.append(
                    {
                        "id": str(item["resource_id"]),
                        "version": str(item.get("resource_version_id") or ""),
                        "sha256": str(item.get("sha256") or ""),
                    }
                )
        model = node.get("model")
        operator = None
        if isinstance(model, dict):
            operator = {"id": model["id"], "version": model["version"], "sha256": model.get("content_hash") or ""}
        entries.append({"operator": operator, "resources": resources, "file_inputs": []})
    return entries


def _flow_snapshot_from_release(head: dict, frozen: dict, *, workspace_id: str, version: str, settings: dict) -> tuple[dict, list[dict]]:
    """把 §9.4 冻结的 release snapshot 投影成 A.1.12 flow 快照（不改写冻结内容）。"""
    nodes = []
    layout = []
    for node in frozen.get("nodes") or []:
        step_id = str(node.get("step_id") or "")
        kind = str(node.get("kind") or "")
        model = None
        model_ref = node.get("model_ref")
        if model_ref:
            model_id, _, model_version = str(model_ref).partition("@")
            model = {
                "id": model_id,
                "version": model_version,
                "snapshot_id": node.get("snapshot_id"),
                "content_hash": "",
                "package_id": str(node.get("package_id") or ""),
                "package_ref": str(node.get("package_ref") or ""),
                "manifest_sha256": "",
            }
        inputs = []
        if kind == "extract" and isinstance(node.get("read"), dict):
            read = node["read"]
            inputs.append(
                {
                    "input_id": f"{step_id}:src",
                    "kind": "datasource",
                    "datasource_id": str(read.get("ds_id") or ""),
                    "datasource_revision": 0,
                    "credential_ref": str(read.get("credential_ref") or ""),
                    "credential_version": str(read.get("credential_version") or ""),
                    "source_version": {},
                    "read_json": dict(read),
                    "schema": {"table": read.get("table") or ""},
                    "schema_sha256": jsonx.canonical_digest({"table": read.get("table") or ""}),
                }
            )
        else:
            for item in node.get("inputs") or []:
                inputs.append(
                    {
                        "input_id": f"{step_id}:{item.get('from')}:{item.get('role') or 'stream'}",
                        "kind": "step",
                        "from_step": str(item.get("from") or ""),
                        "role": str(item.get("role") or "stream"),
                        "schema": {},
                        "schema_sha256": jsonx.canonical_digest({}),
                    }
                )
        sink = None
        if kind == "load" and isinstance(node.get("write"), dict):
            write = node["write"]
            sink = {
                "datasource_id": str(write.get("ds_id") or ""),
                "datasource_revision": 0,
                "credential_ref": str(write.get("credential_ref") or ""),
                "credential_version": str(write.get("credential_version") or ""),
                "write_json": dict(write),
                "write_policy": str(write.get("mode") or "upsert"),
                "mapping": dict(write.get("mapping") or {}),
                "target": {"table": str(write.get("table") or "")},
                "partition_capability": {},
                "key_range_capability": {},
                "object_version_capability": {},
            }
        nodes.append(
            {
                "step_id": step_id,
                "name": str(node.get("name") or step_id),
                "kind": kind,
                "model": model,
                "inputs": inputs,
                "sink": sink,
            }
        )
        layout.append(
            {
                "step_id": step_id,
                "x": float(node.get("x") or 0),
                "y": float(node.get("y") or 0),
                "w": float(node.get("w") or 0),
                "h": float(node.get("h") or 0),
            }
        )
    edges = [
        {
            "edge_id": f"e{index}",
            "from_step": str(edge.get("from") or ""),
            "to_step": str(edge.get("to") or ""),
            "role": str(edge.get("role") or "stream"),
        }
        for index, edge in enumerate(frozen.get("edges") or [], 1)
    ]
    dependencies: dict[tuple, dict] = {}
    for node in nodes:
        model = node.get("model")
        if isinstance(model, dict):
            dependencies[("package", model["id"], model["version"])] = {
                "kind": "package",
                "id": model["id"],
                "version": model["version"],
                "sha256": model.get("content_hash") or "",
            }
        for item in node.get("inputs") or []:
            if item["kind"] == "datasource":
                dependencies[("datasource", item["datasource_id"], str(item.get("credential_version") or ""))] = {
                    "kind": "datasource",
                    "id": item["datasource_id"],
                    "version": str(item.get("credential_version") or ""),
                    "sha256": jsonx.canonical_digest(item.get("read_json") or {}),
                }
    # D2 §5.7.1：flow 根 resources 是九键（step_id + 八键）冻结账，只从 release 快照投影，
    # 不允许发布期回查资源 current。缺项/重复/歧义在这里拒绝，不能静默丢给运行期。
    resources = _snapshot_resources(frozen)
    snapshot = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "workspace_id": workspace_id,
        "asset_kind": "flow",
        "asset_id": str(head["id"]),
        "version": version,
        "source_draft_revision": int(head.get("draft_revision") or 0),
        "header": {"name": str(head.get("name") or ""), "desc": str(head.get("descr") or "")},
        "settings_snapshot": dict(settings),
        "layout": {"steps": layout},
        "nodes": nodes,
        "edges": edges,
        "dependencies": [dependencies[key] for key in sorted(dependencies)],
        "resources": resources,
        "fingerprints": _fingerprints(_flow_fp_entries(nodes), [dependencies[key] for key in sorted(dependencies)], settings, {}),
    }
    candidates = [
        {"step_id": node["step_id"], "model": node["model"]} for node in nodes if isinstance(node.get("model"), dict)
    ]
    return snapshot, candidates


_RESOURCE_SNAPSHOT_KEYS = (
    "step_id",
    "node_id",
    "base",
    "table",
    "resource_id",
    "resource_version_id",
    "sha256",
    "schema_sha256",
    "index_spec_sha256",
)


def _snapshot_resources(frozen: dict[str, Any]) -> list[dict[str, str]]:
    """把 release 快照的 `resources` 收敛成九键投影（顺序/唯一性由 D2 校验器判定）。"""
    raw = frozen.get("resources") or []
    if not isinstance(raw, list):
        raise ApiError("flow.restore_unavailable", "发布快照的 resources 必须是数组")
    resources: list[dict[str, str]] = []
    for item in raw:
        if not isinstance(item, dict):
            raise ApiError("flow.restore_unavailable", "发布快照的 resources 项必须是对象")
        resources.append({key: str(item.get(key) or "") for key in _RESOURCE_SNAPSHOT_KEYS})
    if resources:
        problem = resource_problem(resources)
        if problem is not None:
            raise ApiError("flow.restore_unavailable", f"发布快照的 resources 不合法：{problem}")
    return resources


# --- 冻结 wire 静态预算（D-071） ------------------------------------------
#
# 发布侧只做**静态**核验：拿冻结快照的规范化字节 + 执行期同款信封，按
# `protocol.MAX_WIRE_MESSAGE_BYTES` 算「这条消息能不能整条上 wire」。
# `check_wire_budget` 是纯计算（不建连接、不碰 nats-py），所以发布入口不需要 bus
# 实例也能在事务里先挡住超限快照，失败即整笔事务回滚。


def _snapshot_wire_subject(snapshot: dict) -> str:
    """快照消息的代表性 subject（与执行期 `dfc.exec.<id>.<step>.<edge>` 同形同量级）。"""
    return "dfc.exec.{}.{}.{}".format(
        snapshot.get("asset_kind") or "asset",
        snapshot.get("asset_id") or "asset",
        snapshot.get("version") or "-",
    )


def _snapshot_wire_headers(snapshot: dict) -> dict[str, str]:
    """冻结快照在 wire 上的信封 headers（与执行期 `protocol.encode_headers` 同一套编码）。"""
    return {
        "dfc-asset-kind": str(snapshot.get("asset_kind") or ""),
        "dfc-asset-id": str(snapshot.get("asset_id") or ""),
        "dfc-version": str(snapshot.get("version") or ""),
        "dfc-workspace": str(snapshot.get("workspace_id") or ""),
        "dfc-schema": str(snapshot.get("schema_version") or ""),
        "dfc-digest": jsonx.canonical_digest(snapshot),
    }


def assert_frozen_wire_budget(snapshot: dict, *, where: str = "发布") -> int:
    """冻结/上线前核验：这条快照作为单条 wire 消息放得下冻结预算，返回整条字节数。

    超限抛已登记的 400 码 `setting.block_too_large`（不新造错误码），文案里带整条体积、
    上限与各段字节，便于直接定位是 payload 还是信封顶爆的。
    """
    payload = jsonx.canonical_bytes(snapshot)
    headers = _snapshot_wire_headers(snapshot)
    subject = _snapshot_wire_subject(snapshot)
    try:
        return check_wire_budget(subject, payload, headers)
    except TransportError as exc:
        total = wire_bytes(subject, payload, headers)
        raise ApiError(
            "setting.block_too_large",
            f"{where}被拒：冻结快照整条 wire 消息 {total}B 超过有效上限 "
            f"{MAX_WIRE_MESSAGE_BYTES}B（payload {len(payload)}B，含 headers/subject；"
            f"{exc.detail or exc.message}）",
        ) from exc


# --- 快照落库与读取 -------------------------------------------------------


async def _insert_snapshot(
    source: Any,
    user: dict,
    *,
    workspace_id: str,
    asset_kind: str,
    asset_id: str,
    kind: str,
    source_draft_revision: int,
    version: str | None,
    snapshot: dict,
    build_id: str | None = None,
    restored_from: str | None = None,
) -> tuple[str, str]:
    if kind not in SNAPSHOT_KINDS:
        raise ValueError(f"非法快照类型：{kind}")
    snapshot_id = ids.new_id("snap_")
    digest = jsonx.canonical_digest(snapshot)
    # D-071：冻结即做静态 wire 预算核验（纯计算，不建任何 NATS 连接）。所有冻结路径
    # （model 发布、flow release 冻结、快照恢复）都经过这里，因此超限快照不会落库。
    assert_frozen_wire_budget(
        snapshot, where=f"发布冻结快照（{asset_kind} {asset_id} {version or '-'}）"
    )
    await _value(
        source,
        "INSERT INTO dfc_asset_snapshot (snapshot_id, workspace_id, asset_kind, asset_id, kind, "
        "source_draft_revision, version, build_id, restored_from, snapshot_json, content_hash, created_by, created_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s) RETURNING snapshot_id",
        (
            snapshot_id,
            workspace_id,
            asset_kind,
            asset_id,
            kind,
            int(source_draft_revision),
            version,
            build_id,
            restored_from,
            _json_dump(snapshot),
            digest,
            user["id"],
            timeutil.utcnow(),
        ),
    )
    return snapshot_id, digest


async def _snapshot_row(source: Any, workspace_id: str, asset_kind: str, asset_id: str, snapshot_id: str) -> dict:
    row = await _one(
        source,
        "SELECT " + _SNAPSHOT_COLS + ", snapshot_json FROM dfc_asset_snapshot "
        "WHERE snapshot_id = %s AND workspace_id = %s AND asset_kind = %s AND asset_id = %s",
        (snapshot_id, workspace_id, asset_kind, asset_id),
    )
    if row is None:
        # 复用已登记的 404 码，不新造错误码：快照不可见/不存在按资产类型返回对应 404。
        err = "model.version_not_found" if asset_kind == "model" else "flow.release_not_found"
        raise ApiError(err, "快照不存在或不属于当前资产")
    return row


def _verify_snapshot(row: dict, snapshot: dict, asset_kind: str, asset_id: str, workspace_id: str) -> None:
    """读取/恢复前重算规范摘要并核对身份（A.1.12）。"""
    err = "model.version_conflict" if asset_kind == "model" else "flow.version_conflict"
    if not isinstance(snapshot, dict):
        raise ApiError(err, "快照内容无法解析")
    if int(snapshot.get("schema_version") or 0) != SNAPSHOT_SCHEMA_VERSION:
        raise ApiError(err, f"不支持的快照 schema 版本：{snapshot.get('schema_version')}")
    if (
        str(snapshot.get("asset_kind")) != asset_kind
        or str(snapshot.get("asset_id")) != asset_id
        or str(snapshot.get("workspace_id")) != workspace_id
    ):
        raise ApiError(err, "快照身份与当前资产不一致")
    if jsonx.canonical_digest(snapshot) != str(row["content_hash"]):
        raise ApiError(err, "快照内容摘要与持久化摘要不一致，已拒绝使用")


def _snapshot_actor(row: dict) -> str:
    return str(row.get("actor") or "")


# --- 历史索引 / 详情 / 比较 ----------------------------------------------


async def _asset_workspace(db: Any, user: dict, asset_kind: str, asset_id: str, *, write: bool = False) -> str:
    return await scope.assert_member_of_asset(db, user, asset_kind, asset_id, write=write)


async def list_history(db: Any, user: dict, asset_kind: str, asset_id: str, *, page: Any = None, size: Any = None) -> dict:
    workspace_id = await _asset_workspace(db, user, asset_kind, asset_id)
    page_no, page_size = scope.page_args(page, size)
    total = await _value(
        db,
        "SELECT count(*) FROM dfc_asset_snapshot WHERE workspace_id = %s AND asset_kind = %s AND asset_id = %s",
        (workspace_id, asset_kind, asset_id),
    )
    rows = await _all(
        db,
        "SELECT s.snapshot_id, s.kind, s.source_draft_revision, s.version, s.content_hash, s.created_at, "
        "u.account AS actor FROM dfc_asset_snapshot s LEFT JOIN dfc_user u ON u.id = s.created_by "
        "WHERE s.workspace_id = %s AND s.asset_kind = %s AND s.asset_id = %s "
        "ORDER BY s.created_at DESC, s.snapshot_id DESC LIMIT %s OFFSET %s",
        (workspace_id, asset_kind, asset_id, page_size, (page_no - 1) * page_size),
    )
    items = [
        {
            "snapshot_id": str(row["snapshot_id"]),
            "kind": str(row["kind"]),
            "revision": int(row["source_draft_revision"] or 0),
            "version": row["version"],
            "sha256": str(row["content_hash"]),
            "actor": _snapshot_actor(row),
            "created_at": _dt_text(row["created_at"]),
            "note": None,
        }
        for row in rows
    ]
    return {"items": items, "total": int(total or 0), "page": page_no, "size": page_size}


async def get_history_detail(db: Any, user: dict, asset_kind: str, asset_id: str, snapshot_id: str) -> dict:
    workspace_id = await _asset_workspace(db, user, asset_kind, asset_id)
    row = await _one(
        db,
        "SELECT s.*, u.account AS actor FROM dfc_asset_snapshot s LEFT JOIN dfc_user u ON u.id = s.created_by "
        "WHERE s.snapshot_id = %s AND s.workspace_id = %s AND s.asset_kind = %s AND s.asset_id = %s",
        (snapshot_id, workspace_id, asset_kind, asset_id),
    )
    if row is None:
        # 复用已登记的按资产类型 404 码，不新造错误码。
        err = "model.version_not_found" if asset_kind == "model" else "flow.release_not_found"
        raise ApiError(err, "快照不存在或不属于当前资产")
    snapshot = _object(row["snapshot_json"])
    _verify_snapshot(row, snapshot, asset_kind, asset_id, workspace_id)
    return {
        "snapshot_id": str(row["snapshot_id"]),
        "parent_snapshot_id": row["restored_from"],
        "kind": str(row["kind"]),
        "revision": int(row["source_draft_revision"] or 0),
        "content_hash": str(row["content_hash"]),
        "created_at": _dt_text(row["created_at"]),
        "actor": _snapshot_actor(row),
        "note": None,
        "snapshot": snapshot,
    }


_IDENTITY_KEYS = ("node_id", "edge_id", "step_id", "input_id", "id")


def _identity(item: Any) -> str | None:
    if not isinstance(item, dict):
        return None
    for key in _IDENTITY_KEYS:
        value = item.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _flatten(value: Any) -> dict[str, Any]:
    """把快照摊平成 `path -> 标量`，节点/边以自身 ID 作路径段。"""
    out: dict[str, Any] = {}
    stack: list[tuple[str, Any]] = [("", value)]
    while stack:
        prefix, current = stack.pop()
        if isinstance(current, dict):
            for key in sorted(current, key=str):
                child = f"{prefix}.{key}" if prefix else str(key)
                stack.append((child, current[key]))
        elif isinstance(current, list):
            named = all(_identity(item) for item in current) and current
            for index, item in enumerate(current):
                segment = _identity(item) if named else str(index)
                if segment is None:
                    segment = str(index)
                child = f"{prefix}[{segment}]" if prefix else f"[{segment}]"
                stack.append((child, item))
        else:
            out[prefix] = current
    return out


def _bounded(value: Any) -> Any:
    if isinstance(value, str) and len(value) > _MAX_VALUE_CHARS:
        return "redacted"
    if isinstance(value, bytes):
        return "redacted"
    return value


def diff_snapshots(before: dict, after: dict) -> list[dict]:
    left = _flatten(before)
    right = _flatten(after)
    changes: list[dict] = []
    for path in sorted(set(left) | set(right)):
        if path not in left:
            changes.append({"path": path, "change": "added", "before": None, "after": _bounded(right[path])})
        elif path not in right:
            changes.append({"path": path, "change": "removed", "before": _bounded(left[path]), "after": None})
        elif left[path] != right[path]:
            changes.append(
                {
                    "path": path,
                    "change": "changed",
                    "before": _bounded(left[path]),
                    "after": _bounded(right[path]),
                }
            )
        if len(changes) >= _MAX_CHANGES:
            break
    return changes


async def diff_history(
    db: Any,
    user: dict,
    asset_kind: str,
    asset_id: str,
    from_id: str,
    to_id: str,
    *,
    cursor: Any = None,
    limit: Any = None,
) -> dict:
    workspace_id = await _asset_workspace(db, user, asset_kind, asset_id)
    left_row = await _snapshot_row(db, workspace_id, asset_kind, asset_id, from_id)
    right_row = await _snapshot_row(db, workspace_id, asset_kind, asset_id, to_id)
    left = _object(left_row["snapshot_json"])
    right = _object(right_row["snapshot_json"])
    _verify_snapshot(left_row, left, asset_kind, asset_id, workspace_id)
    _verify_snapshot(right_row, right, asset_kind, asset_id, workspace_id)
    offset = 0
    if cursor not in (None, ""):
        try:
            offset = int(str(cursor))
        except ValueError:
            raise bad_param("cursor", "必须是非负整数")
        if offset < 0:
            raise bad_param("cursor", "必须是非负整数")
    page_size = 100
    if limit not in (None, ""):
        try:
            page_size = int(str(limit))
        except ValueError:
            raise bad_param("limit", "必须是 1..200 的整数")
        if page_size < 1 or page_size > 200:
            raise bad_param("limit", "必须是 1..200 的整数")
    changes = diff_snapshots(left, right)
    window = changes[offset : offset + page_size]
    has_more = len(changes) > offset + page_size
    return {
        "from": from_id,
        "to": to_id,
        "changes": window,
        "truncated": has_more,
        "has_more": has_more,
    }


# --- model 快照恢复（成新草稿）-------------------------------------------


async def _model_head(source: Any, user: dict, model_id: str, *, for_update: bool = False) -> dict:
    sql = model_service._HEAD_SQL + (" FOR UPDATE" if for_update else "")
    head = await _one(source, sql, (model_id,))
    if head is None or not model_service.can_see(
        user, head, await model_service.visible_workspace_ids(source, user)
    ):
        raise ApiError("model.not_found")
    return head


async def _assert_model_dependencies(source: Any, snapshot: dict) -> None:
    for dep in snapshot.get("dependencies") or []:
        kind = dep.get("kind")
        if kind == "operator":
            row = await _one(
                source,
                "SELECT status FROM dfc_operator_version WHERE op = %s AND version = %s",
                (dep.get("id"), _operator_version_number(dep.get("version"))),
            )
            if row is None:
                raise ApiError("model.restore_unavailable", f"快照引用的算子 {dep.get('id')} 已不可用")
        elif kind == "file_input":
            row = await _one(source, "SELECT 1 AS ok FROM dfc_file_input WHERE id = %s", (dep.get("id"),))
            if row is None:
                raise ApiError("model.restore_unavailable", f"快照引用的文件输入 {dep.get('id')} 已不可用")


def _operator_version_number(text: Any) -> int:
    digits = "".join(ch for ch in str(text or "") if ch.isdigit())
    return int(digits) if digits else 0


def _model_payload_from_snapshot(snapshot: dict, expected: int) -> dict:
    layout = {item.get("node_id"): item for item in (snapshot.get("layout") or {}).get("nodes") or []}
    nodes = []
    for node in snapshot.get("nodes") or []:
        frame = layout.get(node.get("node_id")) or {}
        nodes.append(
            {
                "node_id": node["node_id"],
                "node_type": node.get("node_type") or "",
                "title": node.get("title") or "",
                "sub": node.get("sub"),
                "x": frame.get("x") or 0,
                "y": frame.get("y") or 0,
                "w": frame.get("w") or 0,
                "h": frame.get("h") or 0,
                "spec_json": _json_dump(node.get("spec") or {}),
            }
        )
    edges = [
        {
            "id": edge["edge_id"],
            "from": edge["from_node"],
            "to": edge["to_node"],
            "label": edge.get("label") or "",
        }
        for edge in snapshot.get("edges") or []
    ]
    header = snapshot.get("header") or {}
    return {
        "expected": expected,
        "nodes": nodes,
        "edges_raw": edges,
        "name": header.get("name") or None,
        "desc": (header.get("desc") or None),
    }


async def _restore_model_snapshot_tx(
    conn: Any,
    user: dict,
    model_id: str,
    snapshot: dict,
    *,
    expected: int,
    ip: str | None,
) -> int:
    payload = _model_payload_from_snapshot(snapshot, expected)
    detail = await model_service._save_draft_tx(conn, user, model_id, payload, ip=ip)
    return int(detail["draft_revision"])


def _snapshot_graph_digest(snapshot: dict) -> str:
    """快照侧的整图摘要核对，返回本次恢复的期望摘要。

    有冻结值（`GRAPH_DIGEST_KEY`）就必须与现算值相等：不等说明快照里的图被改过，
    `content_hash` 那份字节摘要也可能同时被改（既有篡改用例就是这么绕过去的），
    因此这里单独判图语义，回 409 `model.restore_unavailable`。
    老快照/手搓快照没有这个键（本字段之前不存在，见台账 §3.1 第 6 条的「未实现」），
    此时只按内容重算，不做回读比对，保留旧行为的兼容性。
    """
    frozen = frozen_digest(snapshot)
    try:
        actual = graph_digest(snapshot)
    except ValueError as exc:
        raise ApiError(
            "model.restore_unavailable",
            f"快照里的整图无法计算摘要：{exc}",
            data={"reason": "graph_digest_failed"},
        ) from exc
    if frozen is not None and frozen != actual:
        raise ApiError(
            "model.restore_unavailable",
            "快照的整图摘要与冻结摘要不一致，已拒绝恢复",
            data={"reason": "graph_digest_mismatch", "expected": frozen, "actual": actual},
        )
    if frozen is None:
        log.warning(
            "模型快照缺少整图摘要（旧快照），只按内容重算：asset_id=%s snapshot=%s",
            snapshot.get("asset_id"),
            snapshot.get("version"),
        )
    return actual


async def _assert_model_graph_digest(conn: Any, model_id: str, expected: str) -> None:
    """写入后回读整图重算：任何不符都抛 409，由外层事务整笔回滚。

    这一层挡的是「快照没被改、但恢复出来的图不是那张图」——比如重建时丢了节点属性、
    边被改名或字段绑定漂移。外层是 `idempotency._perform` 的 `db.transaction()`
    （`dfc/store/pg.py` 显式事务），异常即回滚，所以不会留下半恢复状态。
    """
    node_rows, edge_rows = await _model_graph(conn, model_id)
    actual = graph_digest_from(node_rows, edge_rows)
    if actual != expected:
        raise ApiError(
            "model.restore_unavailable",
            "恢复后的整图与快照不一致，已回滚",
            data={"reason": "graph_digest_readback_mismatch", "expected": expected, "actual": actual},
        )


async def _restore_model_snapshot_atomic(
    conn: Any,
    user: dict,
    model_id: str,
    snapshot: dict,
    *,
    expected: int,
    ip: str | None,
) -> int:
    """把快照恢复成草稿，并在同一个事务里保证图与冻结摘要一致。

    三个恢复入口（快照/版本/回滚）都走这里：先核对快照侧摘要（改过的图直接 409，
    一条图都不写），再重建草稿，最后回读整图重算摘要；回读不符就抛错触发整笔回滚。
    """
    digest = _snapshot_graph_digest(snapshot)
    revision = await _restore_model_snapshot_tx(conn, user, model_id, snapshot, expected=expected, ip=ip)
    if frozen_digest(snapshot) is not None:
        await _assert_model_graph_digest(conn, model_id, digest)
    return revision


async def restore_model_snapshot(
    conn: Any,
    user: dict,
    model_id: str,
    snapshot_id: str,
    body: dict,
    *,
    ip: str | None = None,
) -> dict:
    expected = publish_service._parse_expected(body)
    note = parse_note(body)
    workspace_id = await _asset_workspace(conn, user, "model", model_id, write=True)
    row = await _snapshot_row(conn, workspace_id, "model", model_id, snapshot_id)
    snapshot = _object(row["snapshot_json"])
    _verify_snapshot(row, snapshot, "model", model_id, workspace_id)
    await _assert_model_dependencies(conn, snapshot)
    head = await _model_head(conn, user, model_id, for_update=True)
    if int(head["draft_revision"]) != expected:
        raise ApiError(
            "model.version_conflict",
            f"模型已被另一个会话修改（当前 {int(head['draft_revision'])}，你基于 {expected}），请刷新后重试",
        )
    revision = await _restore_model_snapshot_atomic(conn, user, model_id, snapshot, expected=expected, ip=ip)
    await audit_service.record_for(
        db=None,
        user=user,
        action="恢复模型历史快照",
        target=f"{model_id}←{snapshot_id}" + (f"（{note}）" if note else ""),
        ip=ip,
        conn=conn,
    )
    return {
        "new_draft_revision": revision,
        "restored_from_snapshot_id": snapshot_id,
        "revision": revision,
        "etag": scope.etag("model", revision),
    }


# --- 版本行 / 版本详情 ----------------------------------------------------


async def _model_version_row(source: Any, model_id: str, version: str) -> dict:
    row = await _one(
        source,
        "SELECT model_id, version, status, owner, note, package_ref, created_at, fp_source, fp_package, "
        "fp_env, build_id, fail_reason, snapshot_id, workspace_id FROM dfc_model_version "
        "WHERE model_id = %s AND version = %s",
        (model_id, version),
    )
    if row is None:
        raise ApiError("model.version_not_found")
    return row


async def get_model_version(db: Any, user: dict, model_id: str, version: str) -> dict:
    try:
        workspace_id = await _asset_workspace(db, user, "model", model_id)
    except ApiError as exc:
        # 非成员（有 model 模块访问权但不是空间成员）：与非成员列表/详情走**同一份**
        # 共享投影（契约 §9.3 `:930`「版本详情/快照读取同样受该投影约束，未公开版本
        # 不可凭猜测版本号访问」）。不可共享就与不存在的模型同为 404，不泄露存在性；
        # 原先这里抛 `auth.forbidden`（403），等于告诉非成员「这个 id 存在」。
        if exc.err != "auth.forbidden":
            raise
        head = await _one(
            db,
            "SELECT id, name, descr, workspace_id, category_id FROM dfc_model"
            " WHERE id = %s AND deleted_at IS NULL",
            (model_id,),
        )
        payload = None
        if head is not None:
            payload = await shared_contract.shared_model_version(db, head, version, user=user)
        if payload is None:
            raise ApiError("model.not_found") from None
        return payload
    row = await _model_version_row(db, model_id, version)
    snapshot = None
    if row["snapshot_id"]:
        snapshot_row = await _one(
            db,
            "SELECT " + _SNAPSHOT_COLS + ", snapshot_json FROM dfc_asset_snapshot WHERE snapshot_id = %s",
            (row["snapshot_id"],),
        )
        if snapshot_row is not None:
            snapshot = _object(snapshot_row["snapshot_json"])
            if snapshot:
                _verify_snapshot(snapshot_row, snapshot, "model", model_id, str(snapshot_row["workspace_id"]))
    operation = await _one(
        db,
        "SELECT id, phase, state_revision FROM dfc_publication_operation WHERE asset_kind = 'model' "
        "AND asset_id = %s AND version = %s ORDER BY created_at DESC LIMIT 1",
        (model_id, version),
    )
    refs = []
    checks = []
    if operation is not None:
        checks.append(
            {
                "name": "发布操作",
                "ok": str(operation["phase"]) == "completed",
                "code": None,
                "detail": str(operation["phase"]),
            }
        )
    checks.append(
        {
            "name": "构建状态",
            "ok": str(row["status"]) in ("built", "grayscale", "published", "offline"),
            "code": None,
            "detail": str(row["status"]),
        }
    )
    checks.append(
        {
            "name": "快照",
            "ok": snapshot is not None,
            "code": None,
            "detail": row["snapshot_id"] or "该版本没有绑定快照（历史存量版本）",
        }
    )
    if snapshot:
        for dep in snapshot.get("dependencies") or []:
            refs.append({"kind": dep.get("kind"), "id": dep.get("id"), "version": dep.get("version")})
    return {
        "version": str(row["version"]),
        "status": str(row["status"]),
        "owner": str(row["owner"]),
        "note": row["note"],
        "created_at": _dt_text(row["created_at"]),
        "snapshot_schema_version": SNAPSHOT_SCHEMA_VERSION if snapshot else None,
        "snapshot_id": row["snapshot_id"],
        "package_ref": row["package_ref"],
        "resource_version_refs": refs,
        "checks": checks,
        "fp_source": row["fp_source"],
        "fp_package": row["fp_package"],
        "fp_env": row["fp_env"],
        "build_id": row["build_id"],
        "operation_id": operation["id"] if operation is not None else None,
        "snapshot": snapshot,
    }


async def restore_model_version(
    conn: Any,
    user: dict,
    model_id: str,
    version: str,
    body: dict,
    *,
    ip: str | None = None,
) -> dict:
    expected = publish_service._parse_expected(body)
    note = parse_note(body)
    workspace_id = await _asset_workspace(conn, user, "model", model_id, write=True)
    row = await _model_version_row(conn, model_id, version)
    if not row["snapshot_id"]:
        raise ApiError("model.restore_unavailable", "该版本没有不可变快照，无法恢复")
    snapshot_row = await _snapshot_row(conn, workspace_id, "model", model_id, str(row["snapshot_id"]))
    snapshot = _object(snapshot_row["snapshot_json"])
    _verify_snapshot(snapshot_row, snapshot, "model", model_id, workspace_id)
    await _assert_model_dependencies(conn, snapshot)
    head = await _model_head(conn, user, model_id, for_update=True)
    if int(head["draft_revision"]) != expected:
        raise ApiError(
            "model.version_conflict",
            f"模型已被另一个会话修改（当前 {int(head['draft_revision'])}，你基于 {expected}），请刷新后重试",
        )
    revision = await _restore_model_snapshot_atomic(conn, user, model_id, snapshot, expected=expected, ip=ip)
    await audit_service.record_for(
        db=None,
        user=user,
        action="恢复模型历史版本",
        target=f"{model_id}@{version}" + (f"（{note}）" if note else ""),
        ip=ip,
        conn=conn,
    )
    return {
        "new_draft_revision": revision,
        "restored_from_version": version,
        "revision": revision,
        "etag": scope.etag("model", revision),
    }


# --- 草稿校验 -------------------------------------------------------------


async def validate_model(db: Any, user: dict, model_id: str, body: dict) -> dict:
    expected = publish_service._parse_expected(body)
    await _asset_workspace(db, user, "model", model_id, write=True)
    head = await _model_head(db, user, model_id)
    current = int(head["draft_revision"])
    scope.require_revision_match(expected, current, "model.version_conflict")
    node_rows, edge_rows = await _model_graph(db, model_id)
    nodes = [
        {
            "id": str(row["node_id"]),
            "type": str(row["node_type"] or ""),
            "title": str(row["title"] or ""),
            "sub": row["sub"],
            "x": float(row["x"] or 0),
            "y": float(row["y"] or 0),
            "w": float(row["w"] or 0),
            "h": float(row["h"] or 0),
            "spec": _object(row["spec_json"]),
        }
        for row in node_rows
    ]
    edges = [
        {
            "id": str(row["edge_id"]),
            "from": str(row["from_node"]),
            "to": str(row["to_node"]),
            "label": row["label"] or "",
        }
        for row in edge_rows
    ]
    checks = []
    problem = publish_service._canvas_problem(nodes, edges)
    if problem is None:
        # 形状过关后再查图语义（算子版本可用、参数绑定、端口与类型连通），
        # 两类问题合并进同一项检查，检查项数量与顺序保持不变（D-127）。
        problem = await model_service.graph_semantics_problem(db, nodes, edges)
    # lookup 能力门禁（架构 :318）：维表解析器/真实索引尚未接线时，发布预检就要看得见，
    # 不能等发布物跑到运行期才以 `rejected` 暴露。并进同一项检查，检查项数量不变。
    lookup_problem = model_service.lookup_gate_problem(nodes)
    if lookup_problem is not None:
        problem = f"{problem}；{lookup_problem}" if problem else lookup_problem
    checks.append(
        {
            "name": "画布结构",
            "ok": problem is None,
            "code": "model.not_publishable" if problem else None,
            "detail": problem or "节点与连边满足发布门禁",
        }
    )
    op_problem = None

    async def query_one(sql: str, params: Sequence[Any] = ()) -> Any:
        # `_frozen_candidates` 收的是查询可调用（发布路径传 `_reader(conn)` 的 `one`），
        # 这里在同一连接上包一层，保证校验与发布看到同一枚算子版本行。
        return await _one(db, sql, params)

    try:
        await publish_service._frozen_candidates(query_one, nodes)
    except ApiError as exc:
        op_problem = exc.message
    checks.append(
        {
            "name": "算子版本",
            "ok": op_problem is None,
            "code": "model.not_publishable" if op_problem else None,
            "detail": op_problem or "引用的算子都有可用版本",
        }
    )
    blocking = await _all(
        db,
        "SELECT version, status FROM dfc_model_version WHERE model_id = %s AND status = ANY(%s)",
        (model_id, list(publish_service._BLOCKING_VERSION_STATES)),
    )
    checks.append(
        {
            "name": "在途构建",
            "ok": not blocking,
            "code": "model.not_publishable" if blocking else None,
            "detail": (
                "；".join(f"{row['version']}（{row['status']}）" for row in blocking)
                if blocking
                else "没有未落地的构建"
            ),
        }
    )
    refs = []
    seen_refs: set[tuple[str, str, str | None]] = set()
    for node in nodes:
        pin = model_service.operator_pin(node["spec"])
        if pin is None:
            continue
        op, pinned = pin
        key = ("operator", op, f"v{pinned}" if pinned is not None else None)
        if key in seen_refs:
            continue
        seen_refs.add(key)
        refs.append({"kind": "operator", "id": op, "version": key[2]})
    for node in nodes:
        for pin in _pin_list(node["spec"].get("resources")):
            refs.append({"kind": "resource", "id": pin["id"], "version": pin["version"]})
        for pin in _pin_list(node["spec"].get("file_inputs")):
            refs.append({"kind": "file_input", "id": pin["id"], "version": pin["version"]})
    return {
        "ok": all(check["ok"] for check in checks),
        "revision": current,
        "checks": checks,
        "resource_version_refs": refs,
    }


# --- 发布受理（model 门禁 + flow 惰性 operation）-------------------------


async def _insert_operation(
    conn: Any,
    *,
    workspace_id: str,
    asset_kind: str,
    asset_id: str,
    version: str,
    build_id: str | None,
    user_id: str,
    frozen_draft_revision: int,
    snapshot_id: str,
    content_hash: str,
    settings: dict,
    candidates: list[dict],
    phase: str = "building",
) -> str:
    operation_id = ids.new_id("pub_")
    now = timeutil.utcnow()
    await _value(
        conn,
        "INSERT INTO dfc_publication_operation (id, workspace_id, asset_kind, asset_id, version, build_id, "
        "requested_by, frozen_draft_revision, snapshot_id, content_hash, settings_snapshot_json, "
        "candidate_nodes_json, phase, state_revision, created_at, updated_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, 1, %s, %s) RETURNING id",
        (
            operation_id,
            workspace_id,
            asset_kind,
            asset_id,
            version,
            build_id,
            user_id,
            int(frozen_draft_revision),
            snapshot_id,
            content_hash,
            _json_dump(settings),
            _json_dump(candidates),
            phase,
            now,
            now,
        ),
    )
    return operation_id


async def request_model_publication(
    conn: Any,
    user: dict,
    model_id: str,
    body: dict,
    *,
    ip: str | None = None,
) -> tuple[int, dict]:
    """模型发布受理：冻结快照 + 写 publication operation，返回 §9.11 的受理响应。

    响应 = `{version, build_status:"building", build_id, operation_id, operation_url,
    message}`：契约 §9.11 `:1598` 的五键 + §9.3 `:845` 的 `message`。旧实现用 `status`
    表达构建状态且丢弃了 operation 身份；`status` 与 `build_status` 同值重复，故统一成
    `build_status`——`model_version.status`（`building|built|grayscale|published|offline`）
    才是版本状态，`build_status` 只描述构建（§9.3 `:857`）。

    冻结快照通过 `snapshot_hook` 传进 `publish_service.request_publish`：快照先落库，
    版本行一出现就带着 `snapshot_id`，不再事后 `UPDATE` 补写。
    """
    frozen: dict[str, Any] = {}

    async def _freeze(*, head: dict, version: str, draft_revision: int, build_id: str) -> str:
        """在受理事务里冻结快照（`kind=published`），返回 `snapshot_id`。"""
        workspace_id = str(head.get("workspace_id") or "")
        settings = await load_settings(conn)
        snapshot, candidates = await _build_model_snapshot(
            conn,
            head,
            workspace_id=workspace_id,
            version=version,
            source_draft_revision=int(draft_revision),
            settings=settings,
        )
        snapshot_id, digest = await _insert_snapshot(
            conn,
            user,
            workspace_id=workspace_id,
            asset_kind="model",
            asset_id=model_id,
            kind="published",
            source_draft_revision=int(draft_revision),
            version=version,
            snapshot=snapshot,
            build_id=build_id,
        )
        frozen.update(
            workspace_id=workspace_id,
            settings=settings,
            candidates=candidates,
            snapshot_id=snapshot_id,
            content_hash=digest,
        )
        return snapshot_id

    status, data = await publish_service.request_publish(
        conn, user, model_id, body, ip=ip, snapshot_hook=_freeze
    )
    assert_publish_intent(user, "model")
    head = await _model_head(conn, user, model_id, for_update=True)
    version = str(data["version"])
    build_id = str(data["build_id"])
    operation_id = await _insert_operation(
        conn,
        workspace_id=str(frozen["workspace_id"]),
        asset_kind="model",
        asset_id=model_id,
        version=version,
        build_id=build_id,
        user_id=str(user["id"]),
        frozen_draft_revision=int(head["draft_revision"]),
        snapshot_id=str(frozen["snapshot_id"]),
        content_hash=str(frozen["content_hash"]),
        settings=frozen["settings"],
        candidates=frozen["candidates"],
    )
    #: 契约 §9.11 `:1598`：受理即给出 operation 身份与入口，客户端不必再猜
    data["operation_id"] = operation_id
    data["operation_url"] = f"/api/v1/publication-operations/{operation_id}"
    return status, data


async def _check_frozen_no_data_alert(conn: Any, frozen: dict[str, Any]) -> None:
    """D-100：发布期复核冻结快照里的 `read.no_data_alert`（形状 + 源类型）。

    保存期已在 `flow._ensure_datasets` 校验过一次；这里保证「历史脏数据 / 绕过保存
    直接冻结」也不会把不可支持的配置发布出去。只读，不写任何行；失败沿用既有
    `400 flow.invalid_inputs`（契约 §9.4 要求发布同样拒绝，不得静默忽略）。
    """
    try:
        plans = nodata_service.plans_from_snapshot(frozen, strict=True)
    except nodata_service.NoDataAlertError as exc:
        raise ApiError("flow.invalid_inputs", f"流程输入不合法：{exc}") from exc
    for plan in plans:
        ds_type = plan.datasource_type
        if not ds_type and plan.ds_id:
            row = await _one(
                conn, "SELECT type FROM dfc_datasource WHERE id = %s", (plan.ds_id,)
            )
            value = (row or {}).get("type")
            ds_type = str(value) if value else None
        try:
            nodata_service.assert_source_supported(
                plan.resource_id, plan.alert, datasource_type=ds_type
            )
        except nodata_service.NoDataAlertError as exc:
            raise ApiError("flow.invalid_inputs", f"流程输入不合法：{exc}") from exc


async def ensure_flow_operation(
    conn: Any,
    user: dict,
    flow_id: str,
    release: str,
    *,
    write: bool = False,
) -> dict:
    """取（必要时惰性创建）flow release 对应的 publication operation。

    调用方负责事务：`conn` 应是 `db.transaction()` 给出的连接，惰性创建与调用方的
    状态变更（approve/promote/rollback）落在同一个事务里。
    """
    existing = await _one(
        conn,
        "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE asset_kind = 'flow' "
        "AND asset_id = %s AND version = %s ORDER BY created_at DESC LIMIT 1",
        (flow_id, release),
    )
    if existing is not None or not write:
        if existing is None:
            raise ApiError("publication.not_found", "该 release 还没有发布操作")
        return existing
    workspace_id = await _asset_workspace(conn, user, "flow", flow_id, write=True)
    release_row = await _one(
        conn,
        "SELECT flow_id, release, status, owner, snapshot_json, created_at FROM dfc_flow_release "
        "WHERE flow_id = %s AND release = %s FOR UPDATE",
        (flow_id, release),
    )
    if release_row is None:
        raise ApiError("publication.not_found", f"流程 {flow_id} 不存在 release {release}")
    head = await flow_service.fetch_head(conn, flow_id)
    settings = await load_settings(conn)
    frozen = _object(release_row["snapshot_json"])
    await _check_frozen_no_data_alert(conn, frozen)
    snapshot, candidates = _flow_snapshot_from_release(
        head, frozen, workspace_id=workspace_id, version=release, settings=settings
    )
    snapshot_id, digest = await _insert_snapshot(
        conn,
        user,
        workspace_id=workspace_id,
        asset_kind="flow",
        asset_id=flow_id,
        kind="published",
        source_draft_revision=int(head["draft_revision"]),
        version=release,
        snapshot=snapshot,
    )
    await _value(
        conn,
        "UPDATE dfc_flow_release SET snapshot_id = %s WHERE flow_id = %s AND release = %s RETURNING release",
        (snapshot_id, flow_id, release),
    )
    operation_id = await _insert_operation(
        conn,
        workspace_id=workspace_id,
        asset_kind="flow",
        asset_id=flow_id,
        version=release,
        build_id=None,
        user_id=str(user["id"]),
        frozen_draft_revision=int(head["draft_revision"]),
        snapshot_id=snapshot_id,
        content_hash=digest,
        settings=settings,
        candidates=candidates,
    )
    return await _one(
        conn,
        "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE id = %s",
        (operation_id,),
    )


# --- operation 查询 -------------------------------------------------------


def _operation_checks(row: dict) -> list[dict]:
    phase = str(row["phase"])
    approval_id = row["approval_id"]
    return [
        {
            "name": "快照",
            "ok": bool(row["snapshot_id"]),
            "code": None,
            "detail": row["snapshot_id"] or "未冻结快照",
        },
        {
            "name": "灰度",
            "ok": phase in ("grayscale", "awaiting_confirmation", "ready", "completed"),
            "code": None,
            "detail": phase,
        },
        {
            "name": "人工确认",
            "ok": bool(approval_id),
            "code": None,
            "detail": approval_id or "尚未审批",
        },
        {
            "name": "生产指针",
            "ok": phase == "completed",
            "code": None,
            "detail": "completed" if phase == "completed" else "尚未 promote",
        },
    ]


def operation_payload(row: dict) -> dict:
    revision = int(row["state_revision"])
    return {
        "id": str(row["id"]),
        "operation_id": str(row["id"]),
        "asset_kind": str(row["asset_kind"]),
        "asset_id": str(row["asset_id"]),
        "version": row["version"],
        "build_id": row["build_id"],
        "workspace_id": str(row["workspace_id"]),
        "frozen_draft_revision": int(row["frozen_draft_revision"] or 0),
        "snapshot_id": row["snapshot_id"],
        "snapshot_schema_version": SNAPSHOT_SCHEMA_VERSION if row["snapshot_id"] else None,
        "content_hash": str(row["content_hash"]),
        "phase": str(row["phase"]),
        "state_domain": STATE_DOMAIN,
        "state_revision": revision,
        "evidence_revision": revision,
        "checks": _operation_checks(row),
        "test_execution_id": row["test_execution_id"],
        "approval_id": row["approval_id"],
        "created_at": _dt_text(row["created_at"]),
        "updated_at": _dt_text(row["updated_at"]),
        "safe_error_code": row["safe_error_code"],
    }


async def get_operation(db: Any, user: dict, operation_id: str) -> dict:
    row = await _one(db, "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE id = %s", (operation_id,))
    if row is None:
        raise ApiError("publication.not_found")
    await scope.assert_member(db, user, str(row["workspace_id"]))
    assert_publish_intent(user, str(row["asset_kind"]), "read")
    return operation_payload(row)


async def _lock_operation(conn: Any, operation_id: str, *, asset_kind: str, asset_id: str, version: str | None) -> dict:
    row = await _one(
        conn,
        "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE id = %s FOR UPDATE",
        (operation_id,),
    )
    if row is None:
        raise ApiError("publication.not_found")
    if str(row["asset_kind"]) != asset_kind or str(row["asset_id"]) != asset_id:
        raise ApiError("publication.not_found", "发布操作不属于该资产")
    if version is not None and str(row["version"]) != str(version):
        raise ApiError("publication.not_found", "发布操作不属于该版本")
    return row


def _evidence_hash(row: dict) -> str:
    return jsonx.canonical_digest(
        {
            "operation_id": str(row["id"]),
            "asset_kind": str(row["asset_kind"]),
            "asset_id": str(row["asset_id"]),
            "version": row["version"],
            "snapshot_id": row["snapshot_id"],
            "content_hash": str(row["content_hash"]),
            "settings_sha256": jsonx.canonical_digest(_object(row["settings_snapshot_json"])),
            "candidates_sha256": jsonx.canonical_digest(_object_list(row["candidate_nodes_json"])),
            "test_execution_id": row["test_execution_id"],
            "state_revision": int(row["state_revision"]),
        }
    )


def _object_list(raw: Any) -> list:
    value = _json_load(raw)
    return value if isinstance(value, list) else []


def _parse_operation_id(body: dict, field: str = "operation_id") -> str:
    raw = body.get(field)
    if not isinstance(raw, str) or not raw.strip():
        raise bad_param(field, "必须是非空的发布操作 ID")
    return raw.strip()


async def _refresh_operation(conn: Any, operation_id: str) -> dict:
    row = await _one(
        conn,
        "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE id = %s",
        (operation_id,),
    )
    if row is None:
        raise ApiError("publication.not_found")
    return row


async def _commit_phase(
    conn: Any,
    row: dict,
    target: str,
    *,
    approval_id: Any = _UNSET,
    test_execution_id: Any = _UNSET,
    safe_error_code: Any = _UNSET,
    extra_sql: str = "",
    extra_params: Sequence[Any] = (),
) -> int:
    assert_transition(str(row["phase"]), target)
    sets = ["phase = %s", "state_revision = state_revision + 1", "updated_at = %s"]
    params: list[Any] = [target, timeutil.utcnow()]
    for column, value in (
        ("approval_id", approval_id),
        ("test_execution_id", test_execution_id),
        ("safe_error_code", safe_error_code),
    ):
        if value is not _UNSET:
            sets.append(f"{column} = %s")
            params.append(value)
    if extra_sql:
        sets.append(extra_sql)
        params.extend(extra_params)
    params.extend([row["id"], int(row["state_revision"]), str(row["phase"])])
    updated = await _value(
        conn,
        "UPDATE dfc_publication_operation SET "
        + ", ".join(sets)
        + " WHERE id = %s AND state_revision = %s AND phase = %s RETURNING state_revision",
        tuple(params),
    )
    if updated is None:
        fresh = await _refresh_operation(conn, str(row["id"]))
        _require_state_revision(fresh, int(row["state_revision"]))
        raise ApiError(
            "publication.gate_not_ready",
            f"发布操作当前阶段为 {fresh['phase']}，不能直接进入 {target}",
        )
    return int(updated)


# --- approve / grayscale / promote ---------------------------------------


async def approve(
    conn: Any,
    user: dict,
    *,
    asset_kind: str,
    asset_id: str,
    version: str,
    body: dict,
    expected_state_revision: int | None = None,
    ip: str | None = None,
) -> dict:
    assert_publish_intent(user, asset_kind)
    operation_id = _parse_operation_id(body)
    row = await _lock_operation(conn, operation_id, asset_kind=asset_kind, asset_id=asset_id, version=version)
    expected = expected_state_revision if expected_state_revision is not None else int(row["state_revision"])
    _require_state_revision(row, expected)
    decision = body.get("decision")
    if decision not in ("approve", "reject"):
        raise bad_param("decision", "必须是 approve 或 reject")
    note = parse_note(body)
    if str(row["requested_by"]) == str(user["id"]):
        raise ApiError("publication.gate_not_ready", "申请发布的账号不能自己确认发布（申请人 ≠ 确认人）")
    phase = str(row["phase"])
    if phase not in ("grayscale", "awaiting_confirmation"):
        raise ApiError("publication.gate_not_ready", f"发布操作当前阶段为 {phase}，还不能人工确认")
    approval_id = ids.new_id("apr_")
    target = "ready" if decision == "approve" else "failed"
    # 先推进阶段再落审批：每次阶段转移都会 state_revision+1，而 promote 拿
    # 「ready 状态的当前 revision」与审批比对，所以审批必须绑定推进**之后**的
    # revision；绑推进前的值会让审批永久失效（revision 永远对不上）。
    if phase == "grayscale":
        # 灰度已受理（结论为人工判断），推进到待确认再落审批结果。
        await _commit_phase(conn, row, "awaiting_confirmation")
        row = await _refresh_operation(conn, operation_id)
    state_revision = await _commit_phase(
        conn,
        row,
        target,
        safe_error_code=SAFE_ERROR_APPROVAL_REJECTED if decision == "reject" else None,
    )
    row = await _refresh_operation(conn, operation_id)
    evidence = _evidence_hash(row)
    try:
        await _value(
            conn,
            "INSERT INTO dfc_publication_approval (id, operation_id, decision, reviewed_by, evidence_hash, "
            "note, reviewed_state_revision, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
            (
                approval_id,
                operation_id,
                decision,
                user["id"],
                evidence,
                note,
                int(row["state_revision"]),
                timeutil.utcnow(),
            ),
        )
    except Exception as exc:  # noqa: BLE001 - 唯一约束冲突即「同一 revision 已审过」
        if "uq_publication_approval_revision" in str(exc):
            raise ApiError("publication.gate_not_ready", "该状态版本已经审批过，请刷新后再确认")
        raise
    await _value(
        conn,
        "UPDATE dfc_publication_operation SET approval_id = %s WHERE id = %s RETURNING id",
        (approval_id, operation_id),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="确认模型发布" if asset_kind == "model" else "确认流程发布",
        target=f"{asset_id}@{version}（{decision}）" + (f"（{note}）" if note else ""),
        ip=ip,
        conn=conn,
    )
    return {
        "operation_id": operation_id,
        "approval_id": approval_id,
        "decision": decision,
        "phase": target,
        "state_revision": state_revision,
    }


async def grayscale(
    conn: Any,
    user: dict,
    *,
    asset_kind: str,
    asset_id: str,
    version: str,
    body: dict,
    expected_state_revision: int | None = None,
    ip: str | None = None,
) -> tuple[int, dict]:
    assert_publish_intent(user, asset_kind)
    operation_id = _parse_operation_id(body)
    row = await _lock_operation(conn, operation_id, asset_kind=asset_kind, asset_id=asset_id, version=version)
    expected = expected_state_revision if expected_state_revision is not None else int(row["state_revision"])
    _require_state_revision(row, expected)
    settings = _object(row["settings_snapshot_json"]) or dict(DEFAULT_SETTINGS)
    blocks = settings.get("grayscale_blocks")
    try:
        blocks = max(1, int(blocks or 1))
    except (TypeError, ValueError):
        blocks = 1
    block_limit = body.get("block_limit")
    if block_limit is None:
        raise bad_param("block_limit", "缺少灰度区块上限")
    try:
        block_limit = int(block_limit)
    except (TypeError, ValueError):
        raise bad_param("block_limit", "必须是整数")
    if block_limit < 1 or block_limit > blocks:
        raise bad_param("block_limit", f"必须在 1..{blocks}（冻结的 grayscale_blocks）之间")
    cohort = body.get("cohort")
    if cohort is not None and not isinstance(cohort, (list, str)):
        raise bad_param("cohort", "必须是数组或字符串")
    sample_input_id = body.get("sample_input_id")
    if sample_input_id is not None and not isinstance(sample_input_id, str):
        raise bad_param("sample_input_id", "必须是字符串")
    phase = str(row["phase"])
    if phase == "building":
        await _commit_phase(conn, row, "awaiting_grayscale")
        row = await _refresh_operation(conn, operation_id)
        phase = str(row["phase"])
    if phase != "awaiting_grayscale":
        raise ApiError("publication.gate_not_ready", f"发布操作当前阶段为 {phase}，还不能进入灰度")
    # 灰度执行器未实现（设计文档标明未实现），这里只做冻结候选准备与阶段推进。
    await _commit_phase(conn, row, "grayscale")
    row = await _refresh_operation(conn, operation_id)
    target = "awaiting_confirmation" if settings.get("require_manual_confirm", True) else "ready"
    state_revision = await _commit_phase(conn, row, target)
    await audit_service.record_for(
        db=None,
        user=user,
        action="受理灰度发布" if asset_kind == "model" else "受理流程灰度发布",
        target=f"{asset_id}@{version}（block_limit={block_limit}）",
        ip=ip,
        conn=conn,
    )
    return 202, {
        "operation_id": operation_id,
        "phase": "grayscale",
        "test_execution_id": row["test_execution_id"],
        "state_revision": state_revision,
        "cohort": cohort,
        "block_limit": block_limit,
    }


#: 血缘回填的**持久意图**与完成标记（审查 B22）。`dfc_ops_event` 是追加型运维
#: 事件流，本身没有 jsonb 列，所以载荷用固定格式的 `safe_message` 承载
#: （`_LINEAGE_INTENT_MESSAGE`），写读两侧共用同一个格式串，不靠猜测解析。
LINEAGE_PENDING_EVENT = "lineage.backfill_pending"
LINEAGE_DONE_EVENT = "lineage.backfill_done"
_LINEAGE_INTENT_MESSAGE = "lineage_backfill release=%s"


def _lineage_intent_message(release: str) -> str:
    return _LINEAGE_INTENT_MESSAGE % (release or "")


def _lineage_intent_release(message: str | None) -> str:
    """从意图行的 `safe_message` 里取回 release；格式不合返回空串（跳过该行）。"""
    text = str(message or "")
    marker = "release="
    at = text.find(marker)
    if at < 0:
        return ""
    return text[at + len(marker) :].strip()


async def _record_lineage_intent(
    db: Any,
    *,
    flow_id: str,
    release: str,
    event_code: str,
    level: str,
    message: str,
) -> bool:
    """把一个血缘回填意图/结果写进 `dfc_ops_event`（可观察、可重放）。

    写不进去（表结构变更、流程没有归属空间）不能让发布失败：返回 False 并留日志，
    调用方已有 `log` 兜底。`scope='workspace'` 是表级约束要求的组合
    （`ck_ops_event_scope_consistency`：平台作用域不允许带 `flow_id`）。
    """
    try:
        row = await db.fetch_one(
            "SELECT workspace_id FROM dfc_flow WHERE id = %s", (flow_id,)
        )
        workspace_id = str((row or {}).get("workspace_id") or "")
        if not workspace_id:
            log.warning("血缘回填意图无法落库（流程没有归属空间）：%s", flow_id)
            return False
        await db.execute(
            "INSERT INTO dfc_ops_event (scope, workspace_id, flow_id, role, instance_id,"
            " component, event_code, level, ts, trace_id, safe_message)"
            " VALUES ('workspace', %s, %s, 'worker', 'publication', 'publication',"
            " %s, %s, %s, %s, %s)",
            (
                workspace_id,
                flow_id,
                event_code,
                level,
                timeutil.utcnow(),
                ids.new_trace_id(),
                message,
            ),
        )
        return True
    except Exception as exc:  # noqa: BLE001 —— 意图落库失败也不能拖垮发布
        log.warning("血缘回填意图落库失败（%s）：%s: %s", event_code, flow_id, exc)
        return False


async def pending_lineage_backfills(db: Any, *, limit: int = 50) -> list[dict[str, str]]:
    """仍然待回填的 `(flow_id, release)`：有 pending 意图、还没有 done 标记的行。

    同一 `(flow_id, release)` 只取一行（`backfill_release` 本身按 release 幂等，
    重复重放不会写出重复血缘行），按最早失败时间先来先重试。
    """
    rows = await db.fetch_all(
        "SELECT e.flow_id AS flow_id, min(e.safe_message) AS message"
        " FROM dfc_ops_event e"
        " WHERE e.event_code = %s"
        "   AND NOT EXISTS ("
        "     SELECT 1 FROM dfc_ops_event d"
        "     WHERE d.event_code = %s AND d.flow_id = e.flow_id"
        "       AND d.safe_message = e.safe_message)"
        " GROUP BY e.flow_id, e.safe_message"
        " ORDER BY min(e.ts) ASC LIMIT %s",
        (LINEAGE_PENDING_EVENT, LINEAGE_DONE_EVENT, max(1, min(int(limit), 500))),
    )
    pending: list[dict[str, str]] = []
    for row in rows:
        release = _lineage_intent_release(row.get("message"))
        if not release:
            continue
        pending.append({"flow_id": str(row.get("flow_id") or ""), "release": release})
    return pending


async def retry_pending_lineage_backfills(db: Any, *, limit: int = 50) -> dict[str, int]:
    """重试待办的血缘回填（发布链路的补偿入口）。

    每次运行最多处理 `limit` 条；成功才写 `done` 标记，失败保留原 pending 意图
    （不重复插入，避免事件流无界增长），下次还会被捞出来——所以「回填失败」
    是可观察、可补偿的，而不是只留一行日志。
    """
    from dfc.services.lineage import writer as lineage_writer

    pending = await pending_lineage_backfills(db, limit=limit)
    succeeded = 0
    failed = 0
    for item in pending:
        try:
            await lineage_writer.backfill_release(
                db, flow_id=item["flow_id"], release=item["release"]
            )
        except Exception as exc:  # noqa: BLE001 —— 单条失败不阻断其它待办
            failed += 1
            log.warning(
                "血缘回填重试仍失败（保留待办）：%s@%s: %s",
                item["flow_id"],
                item["release"],
                exc,
            )
            continue
        succeeded += 1
        await _record_lineage_intent(
            db,
            flow_id=item["flow_id"],
            release=item["release"],
            event_code=LINEAGE_DONE_EVENT,
            level="INFO",
            message=_lineage_intent_message(item["release"]),
        )
    return {"pending": len(pending), "succeeded": succeeded, "failed": failed}


async def backfill_flow_lineage(db: Any, *, flow_id: str, release: str) -> dict | None:
    """发布成功后回填这一版的血缘（`dfc_lineage_field` / `dfc_lineage_unknown`）。

    血缘是发布的**副产品**，不是发布的前置条件：套件里没有冻结快照、解析器崩了，
    都不该把已经成功的发布打成失败。所以整段包在 try 里。

    失败时**不能只记一行日志**（审查 B22）：这里顺手把「这版血缘待回填」写成一条
    持久意图（`LINEAGE_PENDING_EVENT`），由 `retry_pending_lineage_backfills`
    重放（`writer.backfill_release` 按 release 幂等，重试不会写出重复行）。
    意图落库本身失败时仍有 `log.error`，不静默吞掉。
    """
    try:
        from dfc.services.lineage import writer as lineage_writer

        return await lineage_writer.backfill_release(
            db, flow_id=flow_id, release=release
        )
    except Exception as exc:  # noqa: BLE001 —— 血缘不允许拖垮发布
        log.error(
            "发布后血缘回填失败（已记待办，不影响发布）：%s@%s: %s", flow_id, release, exc
        )
        await _record_lineage_intent(
            db,
            flow_id=flow_id,
            release=release,
            event_code=LINEAGE_PENDING_EVENT,
            level="WARN",
            message=_lineage_intent_message(release),
        )
        return None


async def promote(
    conn: Any,
    user: dict,
    *,
    asset_kind: str,
    asset_id: str,
    version: str,
    body: dict,
    expected_state_revision: int | None = None,
    ip: str | None = None,
) -> dict:
    assert_publish_intent(user, asset_kind)
    operation_id = _parse_operation_id(body)
    row = await _lock_operation(conn, operation_id, asset_kind=asset_kind, asset_id=asset_id, version=version)
    expected = expected_state_revision if expected_state_revision is not None else int(row["state_revision"])
    _require_state_revision(row, expected)
    if str(row["phase"]) != "ready":
        raise ApiError("publication.gate_not_ready", f"发布操作当前阶段为 {row['phase']}，还不能 promote")
    approval = await _one(
        conn,
        "SELECT id, decision, evidence_hash, reviewed_state_revision FROM dfc_publication_approval "
        "WHERE operation_id = %s AND decision = 'approve' ORDER BY created_at DESC LIMIT 1",
        (operation_id,),
    )
    if approval is None:
        raise ApiError("publication.gate_not_ready", "缺少人工确认结论，不能 promote")
    if int(approval["reviewed_state_revision"]) != int(row["state_revision"]):
        raise ApiError("publication.gate_not_ready", "人工确认针对的是旧状态版本，已失效")
    if str(approval["evidence_hash"]) != _evidence_hash(row):
        raise ApiError("publication.gate_not_ready", "审批所依据的快照/候选/设置证据已变化，需要重新确认")
    workspace_id = str(row["workspace_id"])
    snapshot_row = await _snapshot_row(conn, workspace_id, asset_kind, asset_id, str(row["snapshot_id"]))
    snapshot = _object(snapshot_row["snapshot_json"])
    _verify_snapshot(snapshot_row, snapshot, asset_kind, asset_id, workspace_id)
    if str(snapshot.get("version") or "") != str(version):
        raise ApiError("publication.gate_not_ready", "快照版本与待发布版本不一致")
    if jsonx.canonical_digest(snapshot) != str(row["content_hash"]):
        raise ApiError("publication.gate_not_ready", "发布操作冻结的内容摘要与快照不一致")
    # D-071：上线前对「即将成为线上指针」的持久化快照再核一次静态 wire 预算。
    # 冻结入口已拦过一次，这里覆盖「绕过发布入口直接写入的快照」与旧数据；失败发生在
    # `_commit_phase` 之前，phase 保持 ready、指针不切，可修复后重试。
    assert_frozen_wire_budget(snapshot, where=f"上线（{asset_kind} {asset_id} {version}）")
    now = timeutil.utcnow()
    state_revision = await _commit_phase(conn, row, "completed")
    promoted_at = _dt_text(now)
    if asset_kind == "model":
        # 架构 A.1.2 / :4769：promote 在同一 PG 事务里切唯一线上指针并写绑定证据。
        # `version` 只是「最后一次成功 build」，不能当线上指针用；`current_version`
        # 才是路由依据，且必须与 promoted_at / operation 一起原子落盘，
        # 否则事后无法证明「这个版本是经哪次 completed 的发布操作上线的」。
        # 只动线上指针：`version`（最后成功 build）保持不动，构建新版本不会移动线上指针，
        # 反过来 promote 旧版本也不应该把 `version` 改成它。
        await _value(
            conn,
            "UPDATE dfc_model SET current_version = %s, promoted_at = %s, "
            "publication_operation_id = %s, status = 'published', updated_at = %s "
            "WHERE id = %s RETURNING current_version",
            (version, now, operation_id, timeutil.fmt(now), asset_id),
        )
        await _value(
            conn,
            "UPDATE dfc_model_version SET status = 'published', promoted_at = %s, "
            "publication_operation_id = %s WHERE model_id = %s AND version = %s RETURNING version",
            (now, operation_id, asset_id, version),
        )
        payload = {
            "version": version,
            "status": "published",
            "current_version": version,
            "promoted_at": promoted_at,
            "publication_operation_id": operation_id,
            "state_revision": state_revision,
        }
        action = "发布模型版本"
    else:
        # 与 model 分支同口径：`dfc_flow.release` 是唯一线上指针，promoted_at / operation
        # 必须与它一起原子落盘，事后才能证明「这个 release 是经哪次 completed 操作上线的」。
        await _value(
            conn,
            "UPDATE dfc_flow SET release = %s, promoted_at = %s, publication_operation_id = %s, "
            "status = 'published', updated_at = %s WHERE id = %s RETURNING release",
            (version, now, operation_id, timeutil.fmt(now), asset_id),
        )
        await _value(
            conn,
            "UPDATE dfc_flow_release SET status = 'running', promoted_at = %s, publication_operation_id = %s "
            "WHERE flow_id = %s AND release = %s RETURNING release",
            (now, operation_id, asset_id, version),
        )
        payload = {
            "release": version,
            "status": "running",
            "promoted_at": promoted_at,
            "publication_operation_id": operation_id,
            "state_revision": state_revision,
        }
        action = "发布流程 release"
    await audit_service.record_for(
        db=None,
        user=user,
        action=action,
        target=f"{asset_id}@{version}",
        ip=ip,
        conn=conn,
    )
    return payload


# --- rollback -------------------------------------------------------------


async def rollback_model(
    conn: Any,
    user: dict,
    model_id: str,
    body: dict,
    *,
    operation_id: str | None = None,
    ip: str | None = None,
) -> dict:
    """把指定已验证版本复制成新草稿，并写一条新 operation（不覆盖历史、不动线上指针）。"""
    assert_publish_intent(user, "model")
    assert_intent(user, MODEL_WRITE)
    expected_draft = publish_service._parse_expected(body)
    target_version = body.get("target_version")
    if not isinstance(target_version, str) or not target_version.strip():
        raise bad_param("target_version", "缺少目标版本号")
    target_version = target_version.strip()
    reason = parse_note(body, "reason")
    operation_id = operation_id or _parse_operation_id(body)
    row = await _lock_operation(conn, operation_id, asset_kind="model", asset_id=model_id, version=None)
    if str(row["phase"]) == "unknown":
        raise ApiError("publication.not_reconcilable", "原发布操作结果未知，请先对账再回滚")
    workspace_id = str(row["workspace_id"])
    version_row = await _model_version_row(conn, model_id, target_version)
    if not version_row["snapshot_id"]:
        raise ApiError("model.restore_unavailable", "目标版本没有不可变快照，无法回滚成草稿")
    snapshot_row = await _snapshot_row(conn, workspace_id, "model", model_id, str(version_row["snapshot_id"]))
    snapshot = _object(snapshot_row["snapshot_json"])
    _verify_snapshot(snapshot_row, snapshot, "model", model_id, workspace_id)
    await _assert_model_dependencies(conn, snapshot)
    head = await _model_head(conn, user, model_id, for_update=True)
    if int(head["draft_revision"]) != expected_draft:
        raise ApiError(
            "model.version_conflict",
            f"模型已被另一个会话修改（当前 {int(head['draft_revision'])}，你基于 {expected_draft}），请刷新后重试",
        )
    revision = await _restore_model_snapshot_atomic(conn, user, model_id, snapshot, expected=expected_draft, ip=ip)
    settings = _object(row["settings_snapshot_json"]) or dict(DEFAULT_SETTINGS)
    new_operation_id = await _insert_operation(
        conn,
        workspace_id=workspace_id,
        asset_kind="model",
        asset_id=model_id,
        version=target_version,
        build_id=version_row["build_id"],
        user_id=str(user["id"]),
        frozen_draft_revision=revision,
        snapshot_id=str(version_row["snapshot_id"]),
        content_hash=str(snapshot_row["content_hash"]),
        settings=settings,
        candidates=_object_list(row["candidate_nodes_json"]),
        phase="ready",
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="回滚模型版本为新草稿",
        target=f"{model_id}→{target_version}" + (f"（{reason}）" if reason else ""),
        ip=ip,
        conn=conn,
    )
    return {
        "new_draft_revision": revision,
        "restored_from_version": target_version,
        "operation_id": new_operation_id,
    }


async def rollback_flow(
    conn: Any,
    user: dict,
    flow_id: str,
    release: str,
    body: dict,
    *,
    operation_id: str | None = None,
    ip: str | None = None,
) -> dict:
    assert_publish_intent(user, "flow")
    assert_intent(user, FLOW_WRITE)
    expected_draft = flow_service._require_revision(body.get("expected_draft_revision"))
    target_release = body.get("target_release") or release
    if not isinstance(target_release, str) or not target_release.strip():
        raise bad_param("target_release", "缺少目标 release")
    target_release = target_release.strip()
    reason = parse_note(body, "reason")
    operation_id = operation_id or _parse_operation_id(body)
    row = await _lock_operation(conn, operation_id, asset_kind="flow", asset_id=flow_id, version=None)
    if str(row["phase"]) == "unknown":
        raise ApiError("publication.not_reconcilable", "原发布操作结果未知，请先对账再回滚")
    workspace_id = str(row["workspace_id"])
    release_row = await _one(
        conn,
        "SELECT flow_id, release, snapshot_json, snapshot_id FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (flow_id, target_release),
    )
    if release_row is None:
        raise ApiError("flow.restore_unavailable", f"流程 {flow_id} 不存在 release {target_release}")
    revision = await _restore_flow_snapshot_tx(
        conn, user, flow_id, str(release_row["snapshot_id"]) if release_row["snapshot_id"] else None,
        _object(release_row["snapshot_json"]), expected=expected_draft, ip=ip, workspace_id=workspace_id,
    )
    settings = _object(row["settings_snapshot_json"]) or dict(DEFAULT_SETTINGS)
    new_operation_id = await _insert_operation(
        conn,
        workspace_id=workspace_id,
        asset_kind="flow",
        asset_id=flow_id,
        version=target_release,
        build_id=None,
        user_id=str(user["id"]),
        frozen_draft_revision=revision,
        snapshot_id=release_row["snapshot_id"],
        content_hash=str(row["content_hash"]),
        settings=settings,
        candidates=_object_list(row["candidate_nodes_json"]),
        phase="ready",
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="回滚流程 release 为新草稿",
        target=f"{flow_id}/{target_release}" + (f"（{reason}）" if reason else ""),
        ip=ip,
        conn=conn,
    )
    return {
        "new_draft_revision": revision,
        "restored_from_release": target_release,
        "operation_id": new_operation_id,
    }


# --- reconcile ------------------------------------------------------------


async def reconcile(
    conn: Any,
    user: dict,
    operation_id: str,
    body: dict,
    *,
    expected_state_revision: int | None = None,
    ip: str | None = None,
) -> tuple[int, dict]:
    row = await _one(
        conn,
        "SELECT " + _OPERATION_COLS + " FROM dfc_publication_operation WHERE id = %s FOR UPDATE",
        (operation_id,),
    )
    if row is None:
        raise ApiError("publication.not_found")
    asset_kind = str(row["asset_kind"])
    assert_publish_intent(user, asset_kind)
    expected = expected_state_revision if expected_state_revision is not None else int(row["state_revision"])
    _require_state_revision(row, expected)
    phase = str(row["phase"])
    if phase != "unknown":
        raise ApiError("publication.not_reconcilable", f"只有 phase=unknown 的发布操作需要（且允许）对账，当前为 {phase}")
    refs = body.get("evidence_refs")
    if not isinstance(refs, list) or not refs:
        raise bad_param("evidence_refs", "必须是非空的已登记构建/回执 ID 数组")
    if len(refs) > 50:
        raise bad_param("evidence_refs", "一次最多 50 条")
    note = parse_note(body)
    states: list[str] = []
    verified: list[str] = []
    for raw in refs:
        if not isinstance(raw, str) or not raw.strip():
            raise bad_param("evidence_refs", "每一项都必须是非空字符串 ID")
        ref = raw.strip()
        intent = await _one(
            conn,
            "SELECT id, state FROM dfc_build_intent WHERE id = %s AND model_id = %s",
            (ref, str(row["asset_id"])),
        )
        if intent is not None:
            states.append(str(intent["state"]))
            verified.append(ref)
            continue
        receipt = await _one(
            conn,
            "SELECT build_id FROM dfc_build_node_receipt WHERE build_id = %s LIMIT 1",
            (ref,),
        )
        if receipt is not None:
            states.append("running")
            verified.append(ref)
            continue
        raise bad_param("evidence_refs", f"证据 {ref} 不是已登记的构建意图或节点回执 ID")
    settled = "awaiting_grayscale" if all(state == "succeeded" for state in states) else "failed"
    reconciliation_id = ids.new_id("rec_")
    record = {
        "id": reconciliation_id,
        "evidence_refs": verified,
        "note": note,
        "settled_phase": settled,
        "at": timeutil.fmt(),
        "by": str(user["id"]),
    }
    history = _object(row["settings_snapshot_json"])
    reconciliations = history.get("reconciliations") if isinstance(history.get("reconciliations"), list) else []
    reconciliations = reconciliations + [record]
    state_revision = await _commit_phase(
        conn,
        row,
        settled,
        safe_error_code=None,
        extra_sql="settings_snapshot_json = %s::jsonb",
        extra_params=(_json_dump({**history, "reconciliations": reconciliations}),),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="对账发布操作",
        target=f"{operation_id}（{settled}）",
        ip=ip,
        conn=conn,
    )
    return 202, {
        "operation_id": operation_id,
        "reconciliation_id": reconciliation_id,
        "state_domain": STATE_DOMAIN,
        "phase": settled,
        "state_revision": state_revision,
        "evidence_refs": verified,
    }


# --- flow 快照恢复 --------------------------------------------------------


def _restore_missing(step_id: str, what: str) -> ApiError:
    """快照缺料按「恢复不可用」拒绝（409 `flow.restore_unavailable`），

    而不是把半截草稿交给 `_prepare_body` 变成 400 `flow.invalid`：后者在客户看来
    是「你的请求不合法」，与事实（快照本身不完整）不符，也没告诉调用方该重发
    新快照还是联系谁。
    """
    return ApiError("flow.restore_unavailable", f"快照中步骤 {step_id} 的{what}缺失，不能恢复")


def _flow_steps_from_snapshot(snapshot: dict) -> tuple[list[dict], list[dict]]:
    layout = {item.get("step_id"): item for item in (snapshot.get("layout") or {}).get("steps") or []}
    steps = []
    for node in snapshot.get("nodes") or []:
        step_id = str(node.get("step_id") or "")
        kind = str(node.get("kind") or "")
        frame = layout.get(step_id) or {}
        read = None
        write = None
        if kind == "extract":
            source_input = next((item for item in node.get("inputs") or [] if item.get("kind") == "datasource"), None)
            if source_input is not None:
                read = dict(source_input.get("read_json") or {})
                read.setdefault("ds_id", source_input.get("datasource_id"))
            elif isinstance(node.get("read"), dict):
                # 兼容 §9.4 冻结 release 快照的原始形态：read/write 直接挂在节点上，
                # 没有 A.1.12 的 inputs/sink 包装（src §9.4 与 §9.4 快照共用同一份冻结数据）。
                read = dict(node["read"])
        if kind == "load":
            sink = node.get("sink")
            if isinstance(sink, dict):
                write = dict(sink.get("write_json") or {})
                write.setdefault("ds_id", sink.get("datasource_id"))
                # B4/#6：不给缺料补空值。`write.mapping` 在草稿合同里必须非空
                # （`flow_service._normalize_write:419-421`），补一个 `{}` 只会把
                # 「快照缺证明」推迟成 400 invalid；这里只回落到快照 sink 上真实
                # 存在的映射，缺了就由下面的检查按 409 拒绝。
                sink_mapping = sink.get("mapping")
                if "mapping" not in write and isinstance(sink_mapping, dict) and sink_mapping:
                    write["mapping"] = dict(sink_mapping)
                write_policy = sink.get("write_policy")
                if "mode" not in write and isinstance(write_policy, str) and write_policy:
                    write["mode"] = write_policy
            elif isinstance(node.get("write"), dict):
                write = dict(node["write"])
        if kind == "extract":
            if read is None:
                raise ApiError("flow.restore_unavailable", f"快照中步骤 {step_id} 缺少外部源定义，不能恢复")
            if not str(read.get("ds_id") or "").strip():
                raise _restore_missing(step_id, "外部源 ds_id")
        if kind == "load":
            if write is None:
                raise ApiError("flow.restore_unavailable", f"快照中步骤 {step_id} 缺少目标定义，不能恢复")
            if not str(write.get("ds_id") or "").strip():
                raise _restore_missing(step_id, "目标 ds_id")
            if not str(write.get("table") or "").strip():
                raise _restore_missing(step_id, "目标 table")
            mapping = write.get("mapping")
            if not isinstance(mapping, dict) or not mapping:
                raise _restore_missing(step_id, "写入映射（write.mapping）")
        model = node.get("model")
        model_ref = f"{model['id']}@{model['version']}" if isinstance(model, dict) else (node.get("model_ref") or None)
        step: dict[str, Any] = {
            "id": step_id,
            "name": str(node.get("name") or step_id),
            "kind": kind,
            "model_ref": model_ref,
            "read": read,
            "write": write,
            "x": frame.get("x") or 0,
            "y": frame.get("y") or 0,
            "w": frame.get("w") or 0,
            "h": frame.get("h") or 0,
        }
        # B17：快照节点把 parallelism / shards 放在**顶层**（`flow_service.step_payload`
        # `:220-244` 把它们从 read_json / write_json 里摘出来放回顶层，所以 read / write
        # 里没有这两个键）。恢复时必须原样带回，否则 `_prepare_body` 收到 None，草稿的
        # 抽取并发与写入分片声明会被静默降成 1——草稿看着没变，发布出去的行为却变了。
        # `topic_out` 相反：它是某一次 run 的冻结模板（dfc.<run_id>.{execution_id}.<step>），
        # 搬进草稿会把一次执行的 run_id 焊死，故故意不恢复（草稿保持「没有覆盖」）。
        # 草稿只在 >1 时才把这两个端口落库（`flow_service.step_payload:237-242`），
        # 所以 0/负数/布尔一律不还原：塞进去会被 `_port()` 判非法，把快照缺料
        # 变成一条看不懂的 400。
        parallelism = node.get("parallelism")
        if isinstance(parallelism, int) and not isinstance(parallelism, bool) and parallelism >= 2:
            step["parallelism"] = parallelism
        shards = node.get("shards")
        if isinstance(shards, int) and not isinstance(shards, bool) and shards >= 2:
            step["shards"] = shards
        steps.append(step)
    edges = [
        {
            # §9.4 冻结 release 快照用 from/to；A.1.12 flow 快照用 from_step/to_step。
            "from": str(edge.get("from_step") or edge.get("from") or ""),
            "to": str(edge.get("to_step") or edge.get("to") or ""),
            "role": str(edge.get("role") or "stream"),
        }
        for edge in snapshot.get("edges") or []
    ]
    return steps, edges


async def _assert_flow_dependencies(conn: Any, snapshot: dict) -> None:
    for dep in snapshot.get("dependencies") or []:
        kind = dep.get("kind")
        if kind == "datasource":
            row = await _one(conn, "SELECT 1 AS ok FROM dfc_datasource WHERE id = %s", (dep.get("id"),))
            if row is None:
                raise ApiError("flow.restore_unavailable", f"快照引用的数据源 {dep.get('id')} 已不存在")
        elif kind == "package":
            row = await _one(
                conn,
                "SELECT 1 AS ok FROM dfc_model_version WHERE model_id = %s AND version = %s",
                (dep.get("id"), dep.get("version")),
            )
            if row is None:
                raise ApiError("flow.restore_unavailable", f"快照引用的模型版本 {dep.get('id')}@{dep.get('version')} 已不存在")
        elif kind == "resource":
            row = await _one(conn, "SELECT 1 AS ok FROM dfc_resource WHERE id = %s", (dep.get("id"),))
            if row is None:
                raise ApiError("flow.restore_unavailable", f"快照引用的资源 {dep.get('id')} 已不存在")


async def _restore_flow_snapshot_tx(
    conn: Any,
    user: dict,
    flow_id: str,
    snapshot_id: str | None,
    snapshot: dict,
    *,
    expected: int,
    ip: str | None,
    workspace_id: str,
) -> int:
    steps, edges = _flow_steps_from_snapshot(snapshot)
    prepared = await flow_service._prepare_body({"steps": steps, "edges": edges})
    await _assert_flow_dependencies(conn, snapshot)
    header = snapshot.get("header") or {}
    # A.1.12 快照用 header.name；§9.4 冻结 release 快照用 flow_name。
    name = header.get("name") or snapshot.get("flow_name") or None
    revision = await _value(
        conn,
        "UPDATE dfc_flow SET name = COALESCE(%s, name), status = 'draft', draft_revision = draft_revision + 1, "
        "updated_at = %s WHERE id = %s AND draft_revision = %s RETURNING draft_revision",
        (name, timeutil.now(), flow_id, expected),
    )
    if revision is None:
        head = await flow_service.fetch_head(conn, flow_id)
        if head is None:
            raise ApiError("flow.not_found", "流程不存在")
        raise ApiError(
            "flow.version_conflict",
            f"流程已被修改（当前 {int(head['draft_revision'])}，你基于 {expected}）",
        )
    await flow_service._insert_children(conn, flow_id, prepared["steps"], prepared["edges"], prepared["derived"])
    await audit_service.record_for(
        db=None,
        user=user,
        action="恢复流程历史快照",
        target=f"{flow_id}←{snapshot_id or 'release'}",
        ip=ip,
        conn=conn,
    )
    return int(revision)


async def restore_flow_snapshot(
    conn: Any,
    user: dict,
    flow_id: str,
    snapshot_id: str,
    body: dict,
    *,
    ip: str | None = None,
) -> dict:
    expected = flow_service._require_revision(body.get("expected_draft_revision"))
    note = parse_note(body)
    workspace_id = await _asset_workspace(conn, user, "flow", flow_id, write=True)
    row = await _snapshot_row(conn, workspace_id, "flow", flow_id, snapshot_id)
    snapshot = _object(row["snapshot_json"])
    _verify_snapshot(row, snapshot, "flow", flow_id, workspace_id)
    revision = await _restore_flow_snapshot_tx(
        conn,
        user,
        flow_id,
        snapshot_id,
        snapshot,
        expected=expected,
        ip=ip,
        workspace_id=workspace_id,
    )
    if note:
        await audit_service.record_for(
            db=None,
            user=user,
            action="恢复流程历史快照备注",
            target=f"{flow_id}（{note}）",
            ip=ip,
            conn=conn,
        )
    return {
        "new_draft_revision": revision,
        "restored_from_snapshot_id": snapshot_id,
        "revision": revision,
        "etag": scope.etag("flow", revision),
    }