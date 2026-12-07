"""模型开放输入输出树（`structure`）与显式树表映射（`mapping`）的严格校验。

合同来源：
- `docs/design/数织云DFC架构设计.md` §4.2.1（:557-575）：structure 的 table/json 两分支、
  节点 N 的 `type/nullable/children/mode/element`、typed segment 路径、mapping 的
  `cardinality/record_path/bindings`、能力门禁与预算。
- `docs/design/接口契约.md`（:955-995，模型开放输入输出合同）：input.spec 闭集
  `{structure,mapping,samples}`、output.spec 闭集 `{structure,mapping}`，共享投影只出
  对外 `structure`，旧 `fields` 一律拒绝且不提升。

本模块只做**声明形状**的校验与规范化：
- 不读业务行、不读数据源、不外连探测、不写库；
- 失败统一 `400 common.bad_param`（契约 :992「非法请求按 `common.bad_param` 定位
  node/field/path」），`data` 带 `node`/`field`/`path` 供页面定位到具体段；
- 不把外部值「猜」成结构：空对象/空 tuple/空 sequence/空串/NULL 是不同的事实，
  形状不合就拒绝，不补默认值、不自动展开。

与 `dfc-row-schema-v1` 的关系：IO 树是**另一份**独立合同（架构 :571「`dfc-io-tree-v1`
独立于 `dfc-row-schema-v1`」），本模块既不读也不改行 schema；`structure` 只描述外部值
形状，落库行 schema 仍由资源/虚拟表现有的字段声明决定。
"""

from __future__ import annotations

import json
from typing import Any, Iterable, Mapping, Sequence

from dfc.common.errors import ApiError

#: 结构版本标识（架构 §4.2.1）。结构里必须写这一个版本，不接受缺省或其它版本。
IO_TREE_VERSION = "dfc-io-tree-v1"

#: 类型节点数上限（架构 §4.2.2）：根与每个递归类型节点各计 1，table 的字段类型也计。
MAX_TYPE_NODES = 16384

#: 业务容器深度上限（契约 :570、C.4 `MAX_BUSINESS_DEPTH`）：根业务容器是第 1 层。
MAX_TREE_DEPTH = 64

#: 单个容器的成员数上限（§4.2.2 的「成员/tuple 槽 1024」）。
MAX_MEMBERS = 1024

#: 一条 mapping 里 bindings 的条数上限。
MAX_BINDINGS = 1024

#: 字段名与 JSON key 的长度上限（与画布标题同量级，只为挡住异常输入）。
MAX_NAME_LENGTH = 200

CARDINALITIES = ("one", "many")

LIST_MODES = ("tuple", "sequence")

_STRUCTURE_KEYS = ("version", "kind", "fields", "root")

_TABLE_KEYS = ("version", "kind", "fields")

_JSON_KEYS = ("version", "kind", "root")

_NODE_KEYS = ("type", "nullable", "children", "mode", "element")

_FIELD_KEYS = (
    "name",
    "business_name",
    "type",
    "nullable",
    "key",
    "index",
    "default",
    "sample",
)

_MAPPING_KEYS = ("cardinality", "record_path", "bindings")

_BINDING_KEYS = ("column", "path")

_SEGMENT_KEYS = ("key", "index")

#: table 分支的列只允许标量（理由：一行内部表的一列就是一个标量值；结构化值要么在
#: json 分支声明，要么以完整子树整体传递，而后者需要列上已有相容的完整 schema/codec，
#: 本轮不引入）。需要放开时必须先补「列类型 + 子树一致性」的合同条款。
TABLE_SCALAR_KINDS = ("string", "int", "float", "decimal", "bool", "date", "datetime")

_SCALAR_KINDS = TABLE_SCALAR_KINDS + ("list", "object")


class _Rejected(Exception):
    """内部失败：一条可直接展示的问题 + 定位信息 + 分层错误码。

    `code` 按裁决第 88 条第 4 项分层：形状/映射错 400 `common.bad_param`（默认），
    预算超限 413 `model.io_budget_exceeded`，值与声明不符 422 `model.io_value_invalid`。
    """

    def __init__(
        self,
        detail: str,
        *,
        field: str,
        path: Sequence[Mapping[str, Any]],
        code: str = "common.bad_param",
    ) -> None:
        super().__init__(detail)
        self.detail = detail
        self.field = field
        self.path = list(path)
        self.code = code


def path_text(path: Sequence[Mapping[str, Any]]) -> str:
    """路径的**展示文本**（`$.name.0`）。

    这只是给人看的示意；权威形状是 typed segment 数组（契约 :984「`$.name.0` 只是可读
    示意，不靠 `split('.')`、1 基下标或临时转义猜解」）。所以本函数只用于 message/data，
    反向解析一律不提供。
    """
    text = "$"
    for segment in path:
        if "key" in segment:
            text += f".{segment['key']}"
        else:
            text += f".{segment['index']}"
    return text


def _reject(
    detail: str,
    *,
    field: str,
    path: Sequence[Mapping[str, Any]] = (),
    code: str = "common.bad_param",
) -> None:
    raise _Rejected(detail, field=field, path=path, code=code)


def _as_api_error(node: str, rejected: _Rejected) -> ApiError:
    """把内部失败翻成带定位的分层错误（`data` 恒为 `{node,field,path}`，不含业务值）。"""
    where = path_text(rejected.path)
    message = f"「{node}」的{rejected.field}不合约：{rejected.detail}（位置 {where}），请按提示填写"
    return ApiError(
        rejected.code,
        message,
        data={"node": node, "field": rejected.field, "path": where},
    )


# --------------------------------------------------------------------------- #
# 类型
# --------------------------------------------------------------------------- #
def _field_type_of(value: Any) -> str | None:
    """声明里的类型写法 → 九种基础类型之一；认不出返回 None。

    复用 `dfc/services/model/model.py` 的同义写法表（`text`/`varchar`/`bigint`…），
    保证画布字段与 IO 树对「类型」的理解是同一份口径。惰性导入避免与 `model` 循环。
    """
    if isinstance(value, Mapping):
        return _kind_of_declaration(value)
    from dfc.services.model import model as model_service

    return model_service._field_type_of(value)  # noqa: SLF001 - 同包口径复用


def _kind_of_declaration(raw: Mapping[str, Any]) -> str | None:
    """C.4 类型声明（`{"kind": "..."}`）→ 九种基础类型之一。

    架构 :560「标量使用 C.4 的完整类型声明」，因此 `{"kind": "int64"}` 这类写法也要认。
    """
    kind = raw.get("kind")
    if not isinstance(kind, str):
        return None
    mapping = {
        "int64": "int",
        "float64": "float",
        "decimal": "decimal",
        "string": "string",
        "bool": "bool",
        "date": "date",
        "datetime": "datetime",
        "list": "list",
        "object": "object",
    }
    return mapping.get(kind)


def _check_exact_keys(
    raw: Mapping[str, Any], allowed: Iterable[str], *, field: str, path: Sequence[Mapping[str, Any]]
) -> None:
    allowed_set = set(allowed)
    extra = sorted(str(key) for key in raw if key not in allowed_set)
    if extra:
        _reject(
            f"多出不认识的属性 {'、'.join(extra)}（只允许 {'、'.join(sorted(allowed_set))}）",
            field=field,
            path=path,
        )


def _check_nullable(raw: Mapping[str, Any], *, field: str, path: Sequence[Mapping[str, Any]]) -> bool:
    """`nullable` 严格布尔、缺省 true（契约 :559）。字符串 `"false"` 不算假值。"""
    if "nullable" not in raw:
        return True
    value = raw["nullable"]
    if value is True or value is False:
        return bool(value)
    _reject("nullable 必须是布尔值（不能是字符串或 0/1）", field=field, path=path)
    return True  # 不可达，留着让类型检查器安静


class _Budget:
    """类型节点数预算（架构 §4.2.2）。"""

    def __init__(self, limit: int = MAX_TYPE_NODES) -> None:
        self.limit = limit
        self.count = 0

    def spend(self, *, field: str, path: Sequence[Mapping[str, Any]]) -> None:
        self.count += 1
        if self.count > self.limit:
            _reject(
                f"声明的类型节点数超过预算（最多 {self.limit} 个节点）",
                field=field,
                path=path,
                code="model.io_budget_exceeded",
            )


# --------------------------------------------------------------------------- #
# structure
# --------------------------------------------------------------------------- #
def check_structure(raw: Any, *, node: str = "输入结构") -> dict[str, Any]:
    """校验并返回规范化后的 structure；不合约立刻抛 `common.bad_param`。"""
    try:
        return _structure(raw, node=node)
    except _Rejected as rejected:
        raise _as_api_error(node, rejected) from None


def structure_problems(raw: Any, *, node: str = "输入结构") -> list[str]:
    """图级诊断用：返回问题文本，不抛异常。"""
    try:
        _structure(raw, node=node)
    except _Rejected as rejected:
        return [
            f"「{node}」的{rejected.field}不合约：{rejected.detail}"
            f"（位置 {path_text(rejected.path)}）"
        ]
    return []


def _structure(raw: Any, *, node: str) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        _reject("structure 必须是对象", field="structure")
    version = raw.get("version")
    if version != IO_TREE_VERSION:
        _reject(
            f"version 必须是 {IO_TREE_VERSION!r}（收到 {version!r}）",
            field="structure.version",
        )
    kind = raw.get("kind")
    if kind == "table":
        _check_exact_keys(raw, _TABLE_KEYS, field="structure", path=())
        fields = _table_fields(raw.get("fields"), node=node, budget=_Budget())
        return {"version": IO_TREE_VERSION, "kind": "table", "fields": fields}
    if kind == "json":
        _check_exact_keys(raw, _JSON_KEYS, field="structure", path=())
        if "root" not in raw:
            _reject("json 分支缺少 root 节点", field="structure.root")
        budget = _Budget()
        # 深度口径（裁决第 88 条第 3 项）：根业务容器是第 1 层。
        root = _node(raw["root"], field="structure.root", path=(), depth=1, budget=budget)
        return {"version": IO_TREE_VERSION, "kind": "json", "root": root}
    _reject(f"kind 只能是 table 或 json（收到 {kind!r}）", field="structure.kind")
    raise AssertionError("unreachable")  # pragma: no cover


def _table_fields(raw: Any, *, node: str, budget: _Budget) -> list[dict[str, Any]]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes, bytearray)):
        _reject("table 分支的 fields 必须是字段数组", field="structure.fields")
    if len(raw) > MAX_MEMBERS:
        _reject(
            f"字段数不能超过 {MAX_MEMBERS}",
            field="structure.fields",
            code="model.io_budget_exceeded",
        )
    budget.spend(field="structure.fields", path=())
    seen: set[str] = set()
    fields: list[dict[str, Any]] = []
    for index, item in enumerate(raw):
        path = [{"index": index}]
        if not isinstance(item, Mapping):
            _reject("每个字段必须是对象", field="structure.fields", path=path)
        _check_exact_keys(item, _FIELD_KEYS, field="字段", path=path)
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            _reject("字段必须有非空的 name", field="字段 name", path=path)
        name = name.strip()
        if len(name) > MAX_NAME_LENGTH:
            _reject(f"字段名不能超过 {MAX_NAME_LENGTH} 个字符", field="字段 name", path=path)
        if name in seen:
            _reject(f"字段名重复：{name}", field="字段 name", path=path)
        seen.add(name)
        kind = _field_type_of(item.get("type"))
        if kind is None:
            _reject(
                "type 认不出（画布九种类型：文本、整数、浮点、定精度十进制、布尔、日期、"
                "日期时间、列表、对象）",
                field="字段 type",
                path=path,
            )
        if kind not in TABLE_SCALAR_KINDS:
            _reject(
                f"table 分支的列只支持标量类型（{kind} 请改用 json 分支声明外部结构）",
                field="字段 type",
                path=path,
            )
        budget.spend(field="字段 type", path=path)
        entry: dict[str, Any] = {"name": name, "type": kind}
        entry["nullable"] = _check_nullable(item, field="字段 nullable", path=path)
        business = item.get("business_name")
        if business is not None:
            if not isinstance(business, str):
                _reject("business_name 必须是字符串", field="字段 business_name", path=path)
            entry["business_name"] = business
        for flag in ("key", "index"):
            if flag in item:
                value = item[flag]
                if value is not True and value is not False:
                    _reject(
                        f"{flag} 必须是布尔值（字符串 \"false\" 不算假值）",
                        field=f"字段 {flag}",
                        path=path,
                    )
                entry[flag] = value
        if "default" in item:
            entry["default"] = _default(item["default"], field="字段 default", path=path)
        if "sample" in item:
            sample = item["sample"]
            if not isinstance(sample, str):
                _reject("sample 必须是字符串（字段样例只用于说明，不参与校验）", field="字段 sample", path=path)
            sample = sample.strip()
            if len(sample) > MAX_NAME_LENGTH:
                _reject(f"字段样例不能超过 {MAX_NAME_LENGTH} 个字符", field="字段 sample", path=path)
            # 空串表示「没写样例」：省略键，不用空串占位
            if sample:
                entry["sample"] = sample
        fields.append(entry)
    return fields


def _default(raw: Any, *, field: str, path: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """`default` 的保留声明：`{present:false}` 或 `{present:true,value:...}`（契约 :994）。"""
    if not isinstance(raw, Mapping):
        _reject("default 必须是对象", field=field, path=path)
    _check_exact_keys(raw, ("present", "value"), field=field, path=path)
    present = raw.get("present")
    if present is True or present is False:
        if present is False:
            if "value" in raw:
                _reject("present 为 false 时不能带 value", field=field, path=path)
            return {"present": False}
        if "value" not in raw:
            _reject("present 为 true 时必须带 value", field=field, path=path)
        return {"present": True, "value": raw["value"]}
    _reject("default.present 必须是布尔值", field=field, path=path)
    raise AssertionError("unreachable")  # pragma: no cover


def _node(
    raw: Any,
    *,
    field: str,
    path: Sequence[Mapping[str, Any]],
    depth: int,
    budget: _Budget,
) -> dict[str, Any]:
    """校验 JSON 分支的节点 N（`type/nullable/children/mode/element`）。"""
    if depth > MAX_TREE_DEPTH:
        _reject(
            f"结构嵌套超过 {MAX_TREE_DEPTH} 层",
            field=field,
            path=path,
            code="model.io_budget_exceeded",
        )
    budget.spend(field=field, path=path)
    if not isinstance(raw, Mapping):
        _reject("节点必须是对象", field=field, path=path)
    _check_exact_keys(raw, _NODE_KEYS, field=field, path=path)
    kind = _field_type_of(raw.get("type"))
    if kind is None:
        _reject("type 认不出（只接受九种基础类型的声明）", field=f"{field}.type", path=path)
    node: dict[str, Any] = {"type": kind}
    node["nullable"] = _check_nullable(raw, field=f"{field}.nullable", path=path)
    if kind == "object":
        for key in ("mode", "element"):
            if key in raw:
                _reject(f"object 节点不接受 {key}", field=f"{field}.{key}", path=path)
        if "children" not in raw:
            _reject("object 节点必须有 children（空对象也要显式写空数组）", field=f"{field}.children", path=path)
        children = raw["children"]
        if not isinstance(children, Sequence) or isinstance(children, (str, bytes, bytearray)):
            _reject("children 必须是数组", field=f"{field}.children", path=path)
        if len(children) > MAX_MEMBERS:
            _reject(
                f"children 不能超过 {MAX_MEMBERS} 项",
                field=f"{field}.children",
                path=path,
                code="model.io_budget_exceeded",
            )
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        for index, item in enumerate(children):
            child_path = [*path, {"index": index}]
            if not isinstance(item, Mapping):
                _reject("children 的每一项必须是 {key,node}", field=f"{field}.children", path=child_path)
            _check_exact_keys(item, ("key", "node"), field=f"{field}.children", path=child_path)
            key = item.get("key")
            if not isinstance(key, str):
                _reject("key 必须是字符串（原样 JSON 串，允许空串）", field=f"{field}.children", path=child_path)
            if len(key) > MAX_NAME_LENGTH:
                _reject(f"key 不能超过 {MAX_NAME_LENGTH} 个字符", field=f"{field}.children", path=child_path)
            if key in seen:
                _reject(f"同一对象里 key 重复：{key!r}", field=f"{field}.children", path=child_path)
            seen.add(key)
            if "node" not in item:
                _reject("缺少 node", field=f"{field}.children", path=child_path)
            out.append(
                {
                    "key": key,
                    "node": _node(
                        item["node"],
                        field=f"{field}.children[{key}]",
                        path=child_path,
                        depth=depth + 1,
                        budget=budget,
                    ),
                }
            )
        node["children"] = out
        return node
    if kind == "list":
        mode = raw.get("mode")
        if mode not in LIST_MODES:
            _reject(
                "list 节点必须用 mode 指定 tuple（按位）或 sequence（逐元素），不接受自由 any 列表",
                field=f"{field}.mode",
                path=path,
            )
        if mode == "tuple":
            if "element" in raw:
                _reject("tuple 不接受 element（按位结构用 children）", field=f"{field}.element", path=path)
            children = raw.get("children")
            if not isinstance(children, Sequence) or isinstance(children, (str, bytes, bytearray)):
                _reject("tuple 必须有 children 数组（空 tuple 也要显式写空数组）", field=f"{field}.children", path=path)
            if len(children) > MAX_MEMBERS:
                _reject(
                    f"children 不能超过 {MAX_MEMBERS} 项",
                    field=f"{field}.children",
                    path=path,
                    code="model.io_budget_exceeded",
                )
            node["mode"] = "tuple"
            node["children"] = [
                _node(
                    item,
                    field=f"{field}.children[{index}]",
                    path=[*path, {"index": index}],
                    depth=depth + 1,
                    budget=budget,
                )
                for index, item in enumerate(children)
            ]
            return node
        if "children" in raw:
            _reject("sequence 不接受 children（用 element）", field=f"{field}.children", path=path)
        if "element" not in raw:
            _reject("sequence 必须有 element 节点", field=f"{field}.element", path=path)
        node["mode"] = "sequence"
        node["element"] = _node(
            raw["element"], field=f"{field}.element", path=path, depth=depth + 1, budget=budget
        )
        return node
    for key in ("children", "mode", "element"):
        if key in raw:
            _reject(f"标量节点不接受 {key}", field=f"{field}.{key}", path=path)
    return node


def public_structure(structure: Any) -> Any:
    """共享投影：只留对外形状（契约 :957「只投影 statement 里的 structure」）。

    递归剔除 business_name/key/index/default/samples 等内部属性；table 列只留
    `name/type/nullable`。历史快照没有 structure 时返回 None（不回填、不猜）。
    """
    if not isinstance(structure, Mapping):
        return None
    kind = structure.get("kind")
    if kind == "table":
        fields = structure.get("fields")
        if not isinstance(fields, list):
            return {"version": IO_TREE_VERSION, "kind": "table", "fields": []}
        public: list[dict[str, Any]] = []
        for item in fields:
            if not isinstance(item, Mapping):
                continue
            column: dict[str, Any] = {"name": item.get("name"), "type": item.get("type")}
            # `nullable` 缺省 true，只有声明成 false 才是「必要约束」，才进共享投影
            if item.get("nullable") is False:
                column["nullable"] = False
            public.append(column)
        return {"version": IO_TREE_VERSION, "kind": "table", "fields": public}
    if kind == "json":
        return {
            "version": IO_TREE_VERSION,
            "kind": "json",
            "root": _public_node(structure.get("root")),
        }
    return None


def _public_node(raw: Any) -> Any:
    if not isinstance(raw, Mapping):
        return None
    node: dict[str, Any] = {"type": raw.get("type")}
    if raw.get("nullable") is False:
        node["nullable"] = False
    if raw.get("type") == "object":
        node["children"] = [
            {"key": item.get("key"), "node": _public_node(item.get("node"))}
            for item in raw.get("children") or []
            if isinstance(item, Mapping)
        ]
    elif raw.get("type") == "list":
        node["mode"] = raw.get("mode")
        if raw.get("mode") == "tuple":
            node["children"] = [_public_node(item) for item in raw.get("children") or []]
        else:
            node["element"] = _public_node(raw.get("element"))
    return node


# --------------------------------------------------------------------------- #
# mapping
# --------------------------------------------------------------------------- #
def check_mapping(
    structure: Any,
    raw: Any,
    *,
    node: str = "输入映射",
    node_label: str | None = None,
) -> list[dict[str, Any]]:
    """校验 mapping 与 structure 的一致性，返回规范化后的 bindings。

    `node` 是提示里的对象名（「输入」「输出」）；`node_label` 覆盖到 data.node。
    """
    label = node_label or node
    try:
        return _mapping(structure, raw, node=label)
    except _Rejected as rejected:
        raise _as_api_error(label, rejected) from None


def mapping_problems(structure: Any, raw: Any, *, node: str = "输入映射") -> list[str]:
    try:
        _mapping(structure, raw, node=node)
    except _Rejected as rejected:
        return [
            f"「{node}」的{rejected.field}不合约：{rejected.detail}"
            f"（位置 {path_text(rejected.path)}）"
        ]
    return []


def _mapping(structure: Any, raw: Any, *, node: str) -> list[dict[str, Any]]:
    if not isinstance(raw, Mapping):
        _reject("mapping 必须是对象", field="mapping")
    _check_exact_keys(raw, _MAPPING_KEYS, field="mapping", path=())
    cardinality = raw.get("cardinality")
    if cardinality not in CARDINALITIES:
        _reject("cardinality 只能是 one 或 many", field="mapping.cardinality")
    if not isinstance(structure, Mapping):
        _reject("缺少 structure，无法校验 mapping", field="mapping")
    kind = structure.get("kind")
    record_path = _path(raw.get("record_path"), field="mapping.record_path")
    if kind == "table":
        if cardinality != "many":
            _reject("table 分支的 mapping 固定 cardinality=many（一行记录一列）", field="mapping.cardinality")
        if record_path:
            _reject(
                "table 分支的 record_path 必须是根（行内列由 bindings 的 index 路径定位）",
                field="mapping.record_path",
            )
    elif cardinality == "one":
        if record_path:
            _reject("cardinality=one 时 record_path 必须是根", field="mapping.record_path")
    else:
        target = _resolve(structure, record_path, field="mapping.record_path")
        if target is None:
            _reject("record_path 指向不存在的节点", field="mapping.record_path", path=record_path)
        if target.get("type") != "list" or target.get("mode") != "sequence":
            _reject(
                "cardinality=many 时 record_path 必须指向 sequence（逐元素成行）",
                field="mapping.record_path",
                path=record_path,
            )

    bindings_raw = raw.get("bindings")
    if not isinstance(bindings_raw, Sequence) or isinstance(bindings_raw, (str, bytes, bytearray)):
        _reject("bindings 必须是数组", field="mapping.bindings")
    if len(bindings_raw) > MAX_BINDINGS:
        _reject(f"bindings 不能超过 {MAX_BINDINGS} 条", field="mapping.bindings")
    if not bindings_raw:
        _reject("bindings 不能为空：每个目标列都要有明确来源", field="mapping.bindings")

    columns: set[str] = set()
    paths: list[list[dict[str, Any]]] = []
    bindings: list[dict[str, Any]] = []
    for index, item in enumerate(bindings_raw):
        path_here = [{"index": index}]
        if not isinstance(item, Mapping):
            _reject("每条 binding 必须是 {column,path}", field="mapping.bindings", path=path_here)
        _check_exact_keys(item, _BINDING_KEYS, field="mapping.bindings", path=path_here)
        column = item.get("column")
        if not isinstance(column, str) or not column.strip():
            _reject("column 必须是非空的内部表列名", field="mapping.bindings.column", path=path_here)
        column = column.strip()
        if len(column) > MAX_NAME_LENGTH:
            _reject(f"column 不能超过 {MAX_NAME_LENGTH} 个字符", field="mapping.bindings.column", path=path_here)
        if column in columns:
            _reject(f"列 {column!r} 有两条来源（每个目标只允许一个来源）", field="mapping.bindings.column", path=path_here)
        columns.add(column)
        binding_path = _path(item.get("path"), field="mapping.bindings.path", extra=path_here)
        if kind == "table":
            if len(binding_path) != 1 or "index" not in binding_path[0]:
                _reject(
                    "table 分支的 binding 路径必须是行内零基 index（如 [{index:0}]）",
                    field="mapping.bindings.path",
                    path=path_here,
                )
            if binding_path[0]["index"] >= len(structure.get("fields") or []):
                _reject(
                    "binding 路径越界：table 里没有这个列位置",
                    field="mapping.bindings.path",
                    path=binding_path,
                )
        target = _resolve(structure, binding_path, field="mapping.bindings.path", from_record=record_path)
        if target is None:
            _reject(
                "binding 路径指向不存在的节点",
                field="mapping.bindings.path",
                path=binding_path,
            )
        for other in paths:
            if _is_prefix(other, binding_path) or _is_prefix(binding_path, other):
                _reject(
                    "两条 binding 的路径重叠（同一终端值或子树只能有一个来源）",
                    field="mapping.bindings.path",
                    path=binding_path,
                )
        paths.append(binding_path)
        bindings.append({"column": column, "path": binding_path})
    if kind == "table":
        declared = len(structure.get("fields") or [])
        covered = {binding["path"][0]["index"] for binding in bindings}
        missing = [index for index in range(declared) if index not in covered]
        if missing:
            _reject(
                f"有列没有来源（缺 index {missing}），入表每列都要恰有一个来源",
                field="mapping.bindings",
            )
    return bindings


def _path(raw: Any, *, field: str, extra: Sequence[Mapping[str, Any]] = ()) -> list[dict[str, Any]]:
    """校验 typed segment 路径：每段恰有 `key`(字符串) 或 `index`(非负安全整数) 之一。"""
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes, bytearray)):
        _reject("路径必须是 typed segment 数组（如 [{key:\"a\"},{index:0}]）", field=field, path=extra)
    out: list[dict[str, Any]] = []
    for index, segment in enumerate(raw):
        here = [*extra, {"index": index}]
        if not isinstance(segment, Mapping):
            _reject("路径的每一段必须是 {key} 或 {index}", field=field, path=here)
        keys = set(segment.keys())
        if keys == {"key"}:
            key = segment["key"]
            if not isinstance(key, str):
                _reject("key 段必须是字符串（字典按原样 key）", field=field, path=here)
            out.append({"key": key})
        elif keys == {"index"}:
            value = segment["index"]
            if isinstance(value, bool) or not isinstance(value, int):
                _reject("index 段必须是非负整数（列表下标从 0 起）", field=field, path=here)
            if value < 0:
                _reject("index 段不能为负（列表下标从 0 起，UI 第 1 列 = index 0）", field=field, path=here)
            out.append({"index": int(value)})
        else:
            _reject(
                "每段必须恰有 key 或 index 之一（数字 key 与 index 不能混淆）",
                field=field,
                path=here,
            )
    return out


def _is_prefix(prefix: Sequence[Mapping[str, Any]], path: Sequence[Mapping[str, Any]]) -> bool:
    if len(prefix) > len(path):
        return False
    return list(prefix) == list(path[: len(prefix)])


def _resolve(
    structure: Mapping[str, Any],
    path: Sequence[Mapping[str, Any]],
    *,
    field: str,
    from_record: Sequence[Mapping[str, Any]] = (),
) -> Mapping[str, Any] | None:
    """沿 typed segment 解析到节点；解析不到返回 None。

    `from_record` 是 relative 起点（many 的 record_path 已指向 sequence，binding 的路径
    是「相对单条外部记录」的路径）。
    """
    if structure.get("kind") == "table":
        fields = structure.get("fields") or []
        if not path:
            return None
        first = path[0]
        if "index" not in first or first["index"] >= len(fields):
            return None
        return fields[first["index"]]
    root = structure.get("root")
    if not isinstance(root, Mapping):
        return None
    start: Mapping[str, Any] | None = root
    for segment in from_record:
        start = _step(start, segment)
        if start is None:
            return None
    if from_record:
        if start is not None and start.get("type") == "list" and start.get("mode") == "sequence":
            start = start.get("element")
    node = start
    for segment in path:
        if node is None:
            return None
        node = _step(node, segment)
    return node


def _step(node: Mapping[str, Any] | None, segment: Mapping[str, Any]) -> Mapping[str, Any] | None:
    if not isinstance(node, Mapping):
        return None
    if "key" in segment:
        if node.get("type") != "object":
            return None
        for child in node.get("children") or []:
            if isinstance(child, Mapping) and child.get("key") == segment["key"]:
                return child.get("node")
        return None
    if node.get("type") != "list":
        return None
    if node.get("mode") == "tuple":
        children = node.get("children") or []
        index = segment["index"]
        if index >= len(children):
            return None
        return children[index]
    return node.get("element")


# --------------------------------------------------------------------------- #
# spec 级入口
# --------------------------------------------------------------------------- #
INPUT_SPEC_KEYS = ("structure", "mapping", "samples")

OUTPUT_SPEC_KEYS = ("structure", "mapping")


def check_input_spec(
    spec: Mapping[str, Any],
    *,
    node_id: str,
    title: str | None = None,
    require_declaration: bool = True,
) -> None:
    """校验 input 节点的 spec（闭集键由调用方查，这里只查 structure/mapping/samples）。

    `require_declaration=False` 是**草稿保存**口径：画布刚加进来的节点还没有任何声明，
    这种「未声明」状态必须能存（契约 :912 保存门禁只管形状与语义），一份声明都没写时
    直接放过；`structure`/`mapping` 只要出现其一，就按完整合同校验。发布受理（
    `dfc/services/publication/gate.py`）走默认 True，缺声明按 `common.bad_param` 拒绝。
    """
    label = _label(node_id, title, "输入")
    spec = spec or {}
    if not require_declaration and "structure" not in spec and "mapping" not in spec:
        return
    if "structure" not in spec:
        raise _as_api_error(
            label,
            _Rejected("缺少 structure（模型 I/O 必填 structure+mapping）", field="输入结构", path=[]),
        )
    structure = check_structure(spec["structure"], node=label)
    if "mapping" not in spec:
        raise _as_api_error(
            label,
            _Rejected("缺少 mapping（模型 I/O 必填 structure+mapping）", field="输入映射", path=[]),
        )
    check_mapping(structure, spec["mapping"], node=label, node_label=label)
    if "samples" in spec:
        samples = spec["samples"]
        if not isinstance(samples, Sequence) or isinstance(samples, (str, bytes, bytearray)):
            # 请求形状错（samples 不是数组）仍是 400；数组里的值对不上声明才是 422。
            raise ApiError(
                "common.bad_param",
                "samples 必须是数组，请按提示填写",
                data={"node": label, "field": "样例", "path": "$"},
            )
        for problem in sample_problems(structure, samples, node=label):
            raise ApiError(
                "model.io_value_invalid",
                problem,
                data={"node": label, "field": "样例", "path": "$"},
            )


def check_output_spec(
    spec: Mapping[str, Any],
    *,
    node_id: str,
    title: str | None = None,
    require_declaration: bool = True,
) -> None:
    """同 `check_input_spec`；`require_declaration=False` 是草稿保存口径。"""
    label = _label(node_id, title, "输出")
    spec = spec or {}
    if not require_declaration and "structure" not in spec and "mapping" not in spec:
        return
    if "structure" not in spec:
        raise _as_api_error(
            label,
            _Rejected("缺少 structure（模型 I/O 必填 structure+mapping）", field="输出结构", path=[]),
        )
    structure = check_structure(spec["structure"], node=label)
    if "mapping" not in spec:
        raise _as_api_error(
            label,
            _Rejected("缺少 mapping（模型 I/O 必填 structure+mapping）", field="输出映射", path=[]),
        )
    check_mapping(structure, spec["mapping"], node=label, node_label=label)


def input_spec_problems(
    spec: Mapping[str, Any],
    *,
    node_id: str,
    title: str | None = None,
    require_declaration: bool = True,
) -> list[str]:
    try:
        check_input_spec(
            spec, node_id=node_id, title=title, require_declaration=require_declaration
        )
    except ApiError as exc:
        return [exc.message]
    return []


def output_spec_problems(
    spec: Mapping[str, Any],
    *,
    node_id: str,
    title: str | None = None,
    require_declaration: bool = True,
) -> list[str]:
    try:
        check_output_spec(
            spec, node_id=node_id, title=title, require_declaration=require_declaration
        )
    except ApiError as exc:
        return [exc.message]
    return []


def _label(node_id: str, title: str | None, default: str) -> str:
    for value in (title, node_id):
        if isinstance(value, str) and value.strip():
            return value.strip()
    return default


# --------------------------------------------------------------------------- #
# 样例与列对账
# --------------------------------------------------------------------------- #
def sample_problems(
    structure: Mapping[str, Any], samples: Any, *, node: str = "输入"
) -> list[str]:
    """校验 samples：每一项都必须是完整外部值（对象/数组/合法标量都行）。

    契约 :966「一个 sample 是完整外部值，允许对象、数组和合法标量，不限定顶层字典」，
    所以这里**不再**要求 dict；但形状必须与 structure 兼容——table 分支只校验顶层键
    是否都在声明里（不猜值、不推断结构）。
    """
    if not isinstance(samples, Sequence) or isinstance(samples, (str, bytes, bytearray)):
        return [f"「{node}」的 samples 必须是数组"]
    problems: list[str] = []
    for index, sample in enumerate(samples):
        try:
            json.dumps(sample, ensure_ascii=False)
        except (TypeError, ValueError):
            problems.append(f"「{node}」的第 {index + 1} 个样例不是合法 JSON 值")
            continue
        if structure.get("kind") != "table":
            continue
        if isinstance(sample, Mapping):
            declared = {item.get("name") for item in structure.get("fields") or []}
            unknown = sorted(str(key) for key in sample if key not in declared)
            if unknown:
                problems.append(
                    f"「{node}」的第 {index + 1} 个样例有未声明的字段：{'、'.join(unknown)}"
                )
        elif sample is not None and not isinstance(sample, (list, str, int, float, bool)):
            problems.append(f"「{node}」的第 {index + 1} 个样例不是合法外部值")
    return problems


def column_problems(
    structure: Mapping[str, Any],
    bindings: Sequence[Mapping[str, Any]],
    columns: Sequence[str],
    *,
    node: str = "输入",
) -> list[str]:
    """与相连内部表的列集对账（契约 :989「与实际相连内部表的 schema 对账」）。

    `columns` 是目标表的运行列名；未知列与未覆盖的列都要报。
    """
    problems: list[str] = []
    known = list(columns)
    known_set = set(known)
    seen: set[str] = set()
    for binding in bindings:
        column = str(binding.get("column") or "")
        seen.add(column)
        if column not in known_set:
            problems.append(f"「{node}」的映射引用了目标表里没有的列：{column}")
    if structure.get("kind") == "table":
        missing = [name for name in known if name not in seen]
        if missing:
            problems.append(f"「{node}」的映射没有给这些列提供来源：{'、'.join(missing)}")
    return problems


def mapping_columns(spec: Any) -> list[str]:
    """spec（或 mapping 本身）里的来源列名，按声明顺序去重。

    只服务两件事：节点列展示（试算/预览）和「上游有没有这一列」的对账。覆盖、
    类型与路径的正确性由 `check_mapping` / `column_problems` 负责，这里不重复校验、
    也不抛异常——旧 `fields` 形态的 spec 返回空列表，让调用方走自己的回落。
    """
    raw = spec.get("mapping") if isinstance(spec, Mapping) and "mapping" in spec else spec
    if not isinstance(raw, Mapping):
        return []
    bindings = raw.get("bindings")
    if not isinstance(bindings, list):
        return []
    names: list[str] = []
    for binding in bindings:
        column = binding.get("column") if isinstance(binding, Mapping) else None
        if isinstance(column, str) and column and column not in names:
            names.append(column)
    return names
