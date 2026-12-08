"""D2（`接口契约.md:1266`）：模型包 ``lookup_bindings`` 的唯一推导、校验点。

设计口径（`数织云DFC架构设计.md:1108`）：

* 来源只认**模型包**：模型资源节点 + 全部静态 lookup 需求（含嵌套表达式）；flow 不新增
  资源节点，运行期不解析 UI 别名。
* 每项精确为八键 ``{node_id,resource_id,resource_version_id,base,table,sha256,
  schema_sha256,index_spec_sha256}``，全部必填非空；``base`` 等于模型资源节点稳定 id，
  ``table`` 是该包内唯一逻辑表符号（这里取节点 ``spec.alias``，它同时是 lookup 的
  ``base`` 引用名）。
* 三个摘要按**各自完整冻结材料**计算，直接复用只读物化产物里的权威值：
  ``sha256`` = 资源版本登记摘要；``schema_sha256`` = 产物 manifest 的行 schema 摘要；
  ``index_spec_sha256`` = 该版本全部冻结索引合同的集合摘要（格式
  ``dfc-lookup-index-specs-v1``，见 ``INDEX_SPECS_FORMAT``）。
* 缺项、重复、别名歧义、摘要不符、索引未物化一律拒绝（发布期 409
  ``model.not_publishable``），不猜补、不回落 current/latest、不兼容旧结构。

``index_spec_sha256`` 的集合摘要口径（设计只要求“按完整冻结材料计算”，未钉前像）：

* 集合 = 该资源版本物化产物 ``manifest.indexes`` 的全部合同，按 ``binding_id`` 的 UTF-8
  字节序排序；每项取 ``{binding_id, index_spec_sha256}``（后者是合同自身的 JCS 摘要，
  由 ``materialize`` 产出，不在本模块重算）。
* 摘要 = RFC 8785 canonical JSON 的 SHA-256：
  ``{"format":"dfc-lookup-index-specs-v1","indexes":[...]}``。

同一版本的多个 base（多个资源节点指向同一版本）**不合并**：每个 ``base`` 各自一条绑定，
但共享该版本的物化产物与索引集合摘要。
"""

from __future__ import annotations

import re
from typing import Any, Mapping, Sequence

from dfc.common import jsonx
from dfc.common.errors import ApiError

#: 模型包清单里的八键（顺序即文档顺序，便于日志与序列化稳定）。
BINDING_KEYS: tuple[str, ...] = (
    "node_id",
    "resource_id",
    "resource_version_id",
    "base",
    "table",
    "sha256",
    "schema_sha256",
    "index_spec_sha256",
)

#: flow 快照根 ``resources`` 的九键 = 八键 + 逻辑 ``step_id``（排序键 `(step_id,base,table)`）。
RESOURCE_KEYS: tuple[str, ...] = ("step_id",) + BINDING_KEYS

#: 索引集合摘要的格式标识（见模块 docstring；改口径必须同时改这里和文档）。
INDEX_SPECS_FORMAT = "dfc-lookup-index-specs-v1"

_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_NOT_PUBLISHABLE = "model.not_publishable"


def _is_digest(value: Any) -> bool:
    return isinstance(value, str) and bool(_DIGEST.match(value))


def _fail(message: str) -> None:
    raise ApiError(_NOT_PUBLISHABLE, f"lookup 绑定不合法：{message}")


def binding_problem(bindings: Any) -> str | None:
    """严格校验一份八键绑定清单；不合规返回一句可定位的中文原因，合规返回 ``None``。

    只校验**形状与自洽**（键闭集、非空、摘要格式、base==node_id、同一 base 只有一个
    table、身份不重复）；与真实材料/索引的对账在 :func:`collect` 里做。
    """
    if not isinstance(bindings, list):
        return "lookup_bindings 必须是数组（无需求写 []）"
    seen: dict[tuple[str, str], int] = {}
    base_tables: dict[str, str] = {}
    for index, item in enumerate(bindings):
        if not isinstance(item, Mapping):
            return f"lookup_bindings[{index}] 必须是对象"
        extra = set(item) - set(BINDING_KEYS)
        missing = [key for key in BINDING_KEYS if not str(item.get(key) or "").strip()]
        if extra:
            return f"lookup_bindings[{index}] 有未知键 {sorted(extra)}"
        if missing:
            return f"lookup_bindings[{index}] 缺必填键 {missing}"
        if str(item["base"]) != str(item["node_id"]):
            return f"lookup_bindings[{index}] 的 base 必须等于 node_id"
        for key in ("sha256", "schema_sha256", "index_spec_sha256"):
            if not _is_digest(item[key]):
                return f"lookup_bindings[{index}].{key} 必须是小写 64 位十六进制摘要"
        identity = (str(item["node_id"]), str(item["table"]))
        if identity in seen:
            return f"lookup_bindings[{index}] 与第 {seen[identity]} 项重复（node_id+table）"
        seen[identity] = index
        base = str(item["node_id"])
        table = str(item["table"])
        previous = base_tables.setdefault(base, table)
        if previous != table:
            return f"base {base} 绑定了两个 table（{previous} / {table}）"
    return None


def resource_problem(resources: Any) -> str | None:
    """严格校验 flow 快照根 ``resources``（九键）；不合规返回原因，合规返回 ``None``。"""
    if not isinstance(resources, list):
        return "resources 必须是数组（无需求写 []）"
    seen: dict[tuple[str, str, str], int] = {}
    for index, item in enumerate(resources):
        if not isinstance(item, Mapping):
            return f"resources[{index}] 必须是对象"
        extra = set(item) - set(RESOURCE_KEYS)
        missing = [key for key in RESOURCE_KEYS if not str(item.get(key) or "").strip()]
        if extra:
            return f"resources[{index}] 有未知键 {sorted(extra)}"
        if missing:
            return f"resources[{index}] 缺必填键 {missing}"
        identity = (str(item["step_id"]), str(item["base"]), str(item["table"]))
        if identity in seen:
            return f"resources[{index}] 与第 {seen[identity]} 项重复（step_id+base+table）"
        seen[identity] = index
    ordered = sorted(
        resources, key=lambda item: (str(item["step_id"]), str(item["base"]), str(item["table"]))
    )
    if [id(item) for item in ordered] != [id(item) for item in resources]:
        return "resources 必须按 (step_id,base,table) 的 UTF-8 字节序排序"
    return None


def _node_spec(node: Mapping[str, Any]) -> Mapping[str, Any]:
    spec = node.get("spec_json") or node.get("spec") or {}
    return spec if isinstance(spec, Mapping) else {}


def _node_kind(node: Mapping[str, Any]) -> str:
    # 三种携带形态都要认：设计/接口里的 `node_type`、运行期快照里的 `kind`、
    # 发布画布 `dfc/services/model/model.py:558-575 _node_out` 产出的 `type`。
    # 少认一种，发布期一条资源节点都识别不到，快照 `resources` 就会静默为空。
    return str(
        node.get("node_type") or node.get("kind") or node.get("type") or ""
    ).strip()


def _resource_nodes(nodes: Sequence[Mapping[str, Any]]) -> list[dict[str, str]]:
    """画布上的资源节点：稳定 id、别名、精确版本与摘要。别名缺失/重复别名直接拒绝。"""
    found: list[dict[str, str]] = []
    aliases: dict[str, str] = {}
    for node in nodes:
        if _node_kind(node) != "resource":
            continue
        spec = _node_spec(node)
        node_id = str(node.get("id") or node.get("node_id") or "").strip()
        resource_id = str(spec.get("resource_id") or "").strip()
        version_id = str(spec.get("resource_version_id") or "").strip()
        alias = str(spec.get("alias") or "").strip()
        if not (node_id and resource_id and version_id):
            continue
        if not alias:
            _fail(f"资源节点 {node_id} 缺少逻辑表符号（spec.alias）")
        holder = aliases.setdefault(alias, node_id)
        if holder != node_id:
            _fail(f"别名 {alias!r} 同时属于资源节点 {holder} 与 {node_id}，无法确定 base")
        found.append(
            {
                "node_id": node_id,
                "resource_id": resource_id,
                "resource_version_id": version_id,
                "alias": alias,
                "sha256": str(spec.get("sha256") or "").strip(),
            }
        )
    return found


def index_specs_digest(contracts: Sequence[Any]) -> str:
    """该资源版本全部冻结索引合同的集合摘要（格式见模块 docstring）。"""
    entries = [
        {
            "binding_id": str(contract.binding_id),
            "index_spec_sha256": str(contract.spec_sha256),
        }
        for contract in contracts
    ]
    entries.sort(key=lambda entry: str(entry["binding_id"]).encode("utf-8"))
    return jsonx.canonical_digest({"format": INDEX_SPECS_FORMAT, "indexes": entries})


async def collect(conn: Any, nodes: Sequence[Mapping[str, Any]]) -> list[dict[str, str]]:
    """从已冻结的模型节点推导八键绑定，并顺带物化 lookup 所需的唯一索引。

    发布期唯一入口：调用方拿到返回值后必须原样写进快照 ``lookup_bindings``（并进入
    manifest/package_id），运行期不再重新推导。没有 lookup 需求时返回 ``[]``。
    """
    from dfc.runtime.resources import store as resource_store
    from dfc.services.resource.lookup import lookup_index_demands

    demands = lookup_index_demands(nodes)
    resources = _resource_nodes(nodes)
    by_name: dict[str, dict[str, str]] = {}
    for item in resources:
        by_name[item["node_id"]] = item
        by_name.setdefault(item["alias"], item)

    # 需求 → 每 (版本, binding_id) 的索引规格；同时按 (node_id, table) 收集待核绑定。
    # 设计 D2：base 是资源节点稳定身份 node_id；table 是 lookup 参数里的逻辑表符号，
    # 不是资源节点的显示别名（别名只用来解析 base）。
    specs_by_version: dict[tuple[str, str], list[dict[str, Any]]] = {}
    pending: dict[tuple[str, str], dict[str, Any]] = {}
    for demand in demands:
        resource_id = str(demand["resource_id"])
        version_id = str(demand["resource_version_id"])
        binding_id = str(demand["binding_id"])
        node_id = str(demand["node_id"])
        table = str(demand["table"])
        specs_by_version.setdefault((resource_id, version_id), []).append(
            {
                "binding_id": binding_id,
                "columns": [str(name) for name in demand["columns"]],
                "unique": True,
            }
        )
        candidate = by_name.get(node_id)
        if candidate is None:
            _fail(f"lookup 需求的资源节点 {node_id} 在画布上没有冻结资源节点")
        if (
            candidate["resource_id"] != resource_id
            or candidate["resource_version_id"] != version_id
        ):
            _fail(
                f"资源节点 {node_id} 的冻结版本与 lookup 需求不一致："
                f"{candidate['resource_id']}@{candidate['resource_version_id']} "
                f"≠ {resource_id}@{version_id}"
            )
        identity = (node_id, table)
        pending.setdefault(
            identity,
            {
                "node_id": node_id,
                "resource_id": resource_id,
                "resource_version_id": version_id,
                "base": node_id,
                "table": table,
                "sha256": candidate["sha256"],
            },
        )

    if not pending:
        return []

    # 每版本一次物化（保留产物），拿到权威 schema 摘要与索引合同；逐节点核摘要。
    frozen: dict[tuple[str, str], Any] = {}
    for (resource_id, version_id), specs in sorted(specs_by_version.items()):
        try:
            version = await resource_store.materialize_version(
                conn,
                resource_id,
                version_id=version_id,
                keep=True,
                index_specs=specs,
            )
        except ApiError as exc:
            raise ApiError(
                _NOT_PUBLISHABLE,
                f"资源 {resource_id}@{version_id} 的冻结材料/索引准备失败：{exc.message}",
            ) from exc
        frozen[(resource_id, version_id)] = version

    bindings: list[dict[str, str]] = []
    for identity in sorted(pending):
        entry = pending[identity]
        node_id = entry["node_id"]
        where = f"{node_id}/{entry['table']}"
        version = frozen[(entry["resource_id"], entry["resource_version_id"])]
        digest = str(version.digest)
        if entry["sha256"] and entry["sha256"] != digest:
            _fail(f"资源节点 {where} 的摘要 {entry['sha256']} 与冻结版本 {digest} 不符")
        contracts = tuple(version.index_contracts)
        if not contracts:
            _fail(f"资源节点 {where} 的冻结版本没有物化任何 lookup 索引")
        by_id = {contract.binding_id: contract for contract in contracts}
        for spec in specs_by_version[(
            entry["resource_id"],
            entry["resource_version_id"],
        )]:
            contract = by_id.get(spec["binding_id"])
            if contract is None or list(contract.columns) != spec["columns"]:
                _fail(
                    f"资源节点 {where} 的索引 {spec['binding_id']} 未按 {spec['columns']} 冻结"
                )
        bindings.append(
            {
                "node_id": node_id,
                "resource_id": entry["resource_id"],
                "resource_version_id": entry["resource_version_id"],
                "base": node_id,
                "table": entry["table"],
                "sha256": digest,
                "schema_sha256": str(version.schema_digest),
                "index_spec_sha256": index_specs_digest(contracts),
            }
        )
    problem = binding_problem(bindings)
    if problem is not None:
        _fail(problem)
    return bindings


def resources_for_step(
    resources: Any, step_id: str
) -> dict[str, dict[str, str]]:
    """把快照根 ``resources`` 投影成某逻辑 step 的 ``StepPlan.lookup_pins``。

    只做冻结结果到四键的**原样映射**：不重解析 current/latest、不跨 step 串绑、不按
    ``resource_version_id`` 去重（同版本多 base 各自保留）。缺绑定直接拒绝——调用方
    不应在“要 lookup 却没有钉”时继续执行。
    """
    problem = resource_problem(resources)
    if problem is not None:
        _fail(problem)
    pins: dict[str, dict[str, str]] = {}
    for item in resources:
        if str(item["step_id"]) != str(step_id):
            continue
        base = str(item["base"])
        if base in pins:
            _fail(f"step {step_id} 的 base {base} 重复绑定")
        pins[base] = {
            "version_id": str(item["resource_version_id"]),
            "resource_id": str(item["resource_id"]),
            "base": base,
            "table": str(item["table"]),
        }
    return pins
