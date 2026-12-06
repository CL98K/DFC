"""§4.2.1「开放输入输出树与内部二维表」的运行期双向适配。

本模块只做**执行**：把外部值按冻结的 `spec.structure`/`spec.mapping` 落成内部二维行
（列名 → 单元值），以及把内部行按同一份冻结映射组装回外部值。声明本身的合法性
（版本、分支互斥、typed 路径、映射重叠/漏绑、能力门禁）由模型侧校验统一负责，这里
不重复实现；本模块只按树校验**实际值**是否符合冻结声明（缺成员、多成员、tuple 长度、
类型、nullable），并拒绝任何需要猜测的输入。

约定（逐条对应设计条款）：

* 内部运输格式不变：仍是 §6.3.3 的有序 schema + 二维行；本模块产出的「行」是
  `{列名: 单元值}` 的适配视图，不引入第二种运输格式（`:5472`）。
* `$` 只是虚拟定位根，不出现在 typed 路径里；路径 `()` 表示根。
* typed segment 每段恰有 `key`（原样字符串）或 `index`（非负整数）之一，规整成
  `("k", key)` / `("i", index)` 后可比较；数字 key 与列表下标可区分，不做 `split('.')`。
* table 分支固定 `many` + `record_path: []` + 行内零基 `index` 绑定，按位置对应有序
  字段，不按名称猜列序。
* `one` 的 `record_path` 必须是根，整个外部值与一行对应；`many` 的 `record_path` 必须
  指向 sequence，逐元素成行并保序。
* 出表时只构造 `record_path` 必需的容器（当前实现为对象成员链），外层兄弟业务值没有
  来源时不编造，容器形式不支持（如 record_path 里出现 `index`）明确拒绝。
"""

from __future__ import annotations

import datetime as _dt
import decimal as _decimal
from typing import Any, Mapping, Sequence

from dfc.common import jsonx

#: 外部树声明版本（与内部 `dfc-row-schema-v1` 相互独立，不混用）。
STRUCTURE_VERSION = "dfc-io-tree-v1"
KIND_TABLE = "table"
KIND_JSON = "json"
CARDINALITY_ONE = "one"
CARDINALITY_MANY = "many"

SCALAR_TYPES = frozenset(
    {"int64", "float64", "decimal", "string", "bool", "binary", "date", "datetime"}
)
STRUCT_TYPES = frozenset({"list", "object"})
#: 建模侧外部声明（`dfc/services/model/io_tree.py`）用 ``int``/``float`` 短名，
#: 运行侧合同用 ``int64``/``float64``。两种声明都可能是冻结进 ``io_contract`` 的
#: 来源，这里统一成运行侧 token，避免「保存校验通过、运行期 422 不认识类型」。
TYPE_ALIASES: dict[str, str] = {"int": "int64", "float": "float64"}

#: 预算（§4.2.2 固定值）。全部在**分配之前**受控计数，不靠事后 RSS / MemoryError。
MAX_MEMBERS = 1024  #: 单个 object 成员数 / tuple 槽位数
MAX_TYPE_NODES = 16384  #: 单份结构声明的类型节点数
MAX_KEY_BYTES = 1048576  #: 单个 key 或字符串值的 UTF-8 字节数
MAX_DOCUMENT_BYTES = 8388608  #: 完整外部文档字节数
MAX_WORKING_SET_BYTES = 67108864  #: 解析/校验/适配同时存活的工作集
#: 业务容器深度上限（沿 §6.3.3 既有 64 层，根计 1）。
MAX_DEPTH = 64

#: 对外错误码矩阵（§4.2.1）：形状/映射 → 400；能力缺失 → 422；值不符 → 422；预算 → 413。
PUBLIC_BAD_PARAM = "common.bad_param"
PUBLIC_UNSUPPORTED = "model.io_unsupported"
PUBLIC_VALUE_INVALID = "model.io_value_invalid"
PUBLIC_BUDGET = "model.io_budget_exceeded"

PUBLIC_CODE: dict[str, str] = {
    "io.structure_invalid": PUBLIC_BAD_PARAM,
    "io.mapping_invalid": PUBLIC_BAD_PARAM,
    "io.unsupported": PUBLIC_UNSUPPORTED,
    "io.value_mismatch": PUBLIC_VALUE_INVALID,
    "io.path_missing": PUBLIC_VALUE_INVALID,
    "io.cardinality": PUBLIC_VALUE_INVALID,
    "io.budget_exceeded": PUBLIC_BUDGET,
}

#: 规整后的路径：`(("k", key) | ("i", index), ...)`。
Path = tuple[tuple[str, Any], ...]


class IoAdapterError(Exception):
    """适配失败。`code` 是内部细码，`public_code` 是 §4.2.1 的对外码。

    `data` 只带定位 `{node_id, field, path}`，**不带业务值**（外部文档可能含敏感内容）。
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        node_id: str | None = None,
        field: str | None = None,
        path: str | None = None,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.node_id = node_id
        self.field = field
        self.path = path

    @property
    def public_code(self) -> str:
        return PUBLIC_CODE.get(self.code, PUBLIC_BAD_PARAM)

    @property
    def http_status(self) -> int:
        return {
            PUBLIC_BAD_PARAM: 400,
            PUBLIC_UNSUPPORTED: 422,
            PUBLIC_VALUE_INVALID: 422,
            PUBLIC_BUDGET: 413,
        }[self.public_code]

    @property
    def data(self) -> dict[str, Any]:
        return {"node_id": self.node_id, "field": self.field, "path": self.path}


def _fail(
    code: str,
    message: str,
    *,
    node_id: str | None = None,
    field: str | None = None,
    path: str | None = None,
) -> IoAdapterError:
    return IoAdapterError(code, message, node_id=node_id, field=field, path=path)


def _path_text(path: Path) -> str:
    if not path:
        return "$"
    parts: list[str] = []
    for kind, item in path:
        if kind == "k":
            parts.append(f".{item}")
        else:
            parts.append(f"[{item}]")
    return "$" + "".join(parts)


def _segment(value: Any, where: str) -> tuple[str, Any]:
    """校验单个 typed segment，返回 `("k", key)` 或 `("i", index)`。"""
    if not isinstance(value, Mapping):
        raise _fail("io.mapping_invalid", f"{where}的路径段必须是对象，实际 {type(value).__name__}")
    keys = set(value.keys())
    if keys == {"key"}:
        key = value["key"]
        if not isinstance(key, str):
            raise _fail("io.mapping_invalid", f"{where}的 key 段必须是字符串，实际 {type(key).__name__}")
        return "k", key
    if keys == {"index"}:
        index = value["index"]
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise _fail("io.mapping_invalid", f"{where}的 index 段必须是非负整数，实际 {index!r}")
        return "i", index
    raise _fail(
        "io.mapping_invalid",
        f"{where}的路径段必须恰有 key 或 index 之一，实际 {sorted(keys)}",
    )


def typed_path(path: Any, where: str = "映射") -> Path:
    """把 `[{key:..}|{index:..}, ...]` 规整成可比较的段元组。"""
    if not isinstance(path, Sequence) or isinstance(path, (str, bytes)):
        raise _fail("io.mapping_invalid", f"{where}的路径必须是数组，实际 {type(path).__name__}")
    return tuple(_segment(segment, where) for segment in path)


def _structure_kind(structure: Any) -> str:
    if not isinstance(structure, Mapping):
        raise _fail("io.structure_invalid", f"结构声明必须是对象，实际 {type(structure).__name__}")
    if structure.get("version") != STRUCTURE_VERSION:
        raise _fail(
            "io.structure_invalid",
            f"结构声明版本必须是 {STRUCTURE_VERSION}，实际 {structure.get('version')!r}",
        )
    kind = structure.get("kind")
    if kind not in (KIND_TABLE, KIND_JSON):
        raise _fail("io.structure_invalid", f"结构声明 kind 只能是 table/json，实际 {kind!r}")
    return str(kind)


def _node_type(node: Any, where: str) -> str:
    if not isinstance(node, Mapping):
        raise _fail("io.structure_invalid", f"{where}的节点声明必须是对象")
    raw = node.get("type")
    node_type = TYPE_ALIASES.get(raw, raw) if isinstance(raw, str) else raw
    if node_type not in SCALAR_TYPES and node_type not in STRUCT_TYPES:
        raise _fail("io.structure_invalid", f"{where}的类型声明不认识：{raw!r}")
    return str(node_type)


def _as_node(node: Any, where: str) -> Mapping[str, Any]:
    _node_type(node, where)
    return node  # type: ignore[return-value]


def _nullable(node: Mapping[str, Any]) -> bool:
    value = node.get("nullable", True)
    if not isinstance(value, bool):
        raise _fail("io.structure_invalid", "nullable 必须严格是布尔值")
    return value


def _check_scalar(value: Any, node_type: str, where: str) -> None:
    def bad() -> IoAdapterError:
        return _fail(
            "io.value_mismatch",
            f"{where}声明 {node_type}，实际是 {type(value).__name__}（{value!r}）",
        )

    if node_type == "string":
        if not isinstance(value, str):
            raise bad()
    elif node_type == "int64":
        if isinstance(value, bool) or not isinstance(value, int):
            raise bad()
    elif node_type == "float64":
        if isinstance(value, bool) or not isinstance(value, float):
            raise bad()
    elif node_type == "bool":
        if not isinstance(value, bool):
            raise bad()
    elif node_type == "decimal":
        if isinstance(value, bool) or not isinstance(value, (str, int, _decimal.Decimal)):
            raise bad()
    elif node_type == "binary":
        if not isinstance(value, (bytes, bytearray)):
            raise bad()
    elif node_type == "date":
        if not isinstance(value, _dt.date) or isinstance(value, _dt.datetime):
            raise bad()
    elif node_type == "datetime":
        if not isinstance(value, _dt.datetime):
            raise bad()
    else:  # pragma: no cover - `_node_type` 已收口
        raise bad()


def _utf8_len(text: str) -> int:
    return len(text.encode("utf-8", "surrogatepass"))


def _check_key_size(key: Any, where: str) -> None:
    if not isinstance(key, str):
        raise _fail("io.structure_invalid", f"{where} 的成员 key 必须是字符串")
    size = _utf8_len(key)
    if size > MAX_KEY_BYTES:
        raise _fail(
            "io.budget_exceeded",
            f"{where} 的成员 key 有 {size} 字节，超过单 key 上限 {MAX_KEY_BYTES}（§4.2.2）",
            field=str(key)[:64],
            path=where,
        )


def value_bytes(value: Any, path: Path = (), *, depth: int = 0) -> int:
    """外部值的保守字节数（key + 字符串 UTF-8 + 标量定宽）；用于文档/工作集预算。

    边算边比对阈值 —— 超限立刻抛错，不等整棵树算完、也不事后量 RSS。
    """
    if depth + 1 > MAX_DEPTH:
        raise _fail(
            "io.budget_exceeded",
            f"{_path_text(path)} 超过业务容器深度上限 {MAX_DEPTH}（根计 1，§4.2.2）",
            path=_path_text(path),
        )
    if value is None or isinstance(value, bool):
        return 1
    if isinstance(value, str):
        size = _utf8_len(value)
        if size > MAX_KEY_BYTES:
            raise _fail(
                "io.budget_exceeded",
                f"{_path_text(path)} 的字符串有 {size} 字节，超过单值上限 {MAX_KEY_BYTES}（§4.2.2）",
                path=_path_text(path),
            )
        return size
    if isinstance(value, (bytes, bytearray)):
        size = len(value)
        if size > MAX_KEY_BYTES:
            raise _fail(
                "io.budget_exceeded",
                f"{_path_text(path)} 的二进制有 {size} 字节，超过单值上限 {MAX_KEY_BYTES}（§4.2.2）",
                path=_path_text(path),
            )
        return size
    if isinstance(value, (int, float)):
        return 8
    if isinstance(value, Mapping):
        if len(value) > MAX_MEMBERS:
            raise _fail(
                "io.budget_exceeded",
                f"{_path_text(path)} 有 {len(value)} 个成员，超过单个对象上限 {MAX_MEMBERS}（§4.2.2）",
                path=_path_text(path),
            )
        total = 0
        for key, item in value.items():
            _check_key_size(key, _path_text(path))
            total += _utf8_len(key) + value_bytes(item, (*path, ("k", key)), depth=depth + 1)
            if total > MAX_DOCUMENT_BYTES:
                return total
        return total
    if isinstance(value, (list, tuple)):
        if len(value) > MAX_MEMBERS:
            raise _fail(
                "io.budget_exceeded",
                f"{_path_text(path)} 有 {len(value)} 个元素，超过单个数组上限 {MAX_MEMBERS}（§4.2.2）",
                path=_path_text(path),
            )
        total = 0
        for index, item in enumerate(value):
            total += value_bytes(item, (*path, ("i", index)), depth=depth + 1)
            if total > MAX_DOCUMENT_BYTES:
                return total
        return total
    raise _fail(
        "io.value_mismatch",
        f"{_path_text(path)} 是 {type(value).__name__}，不是可编码的 JSON 值",
        path=_path_text(path),
    )


def check_document_budget(value: Any) -> int:
    """整份外部文档字节数 ≤ 8MiB；超限 413，不进入适配。"""
    size = value_bytes(value)
    if size > MAX_DOCUMENT_BYTES:
        raise _fail(
            "io.budget_exceeded",
            f"外部文档有 {size} 字节，超过上限 {MAX_DOCUMENT_BYTES}（§4.2.2）",
        )
    return size


def check_structure_budget(structure: Mapping[str, Any]) -> int:
    """结构声明的预算：类型节点 ≤16384、成员/槽位 ≤1024、深度 ≤64（根计 1）。

    构建期调用（`io_wiring`）：声明超限必须在发布前拒绝，运行期不再为它花时间。
    """
    root = structure.get("root") if _structure_kind(structure) == KIND_JSON else None
    nodes = [root] if root is not None else list(structure.get("fields") or [])
    seen = 0
    stack: list[tuple[Any, int]] = [(node, 1) for node in nodes]
    while stack:
        node, depth = stack.pop()
        if node is None:
            continue
        seen += 1
        if seen > MAX_TYPE_NODES:
            raise _fail(
                "io.budget_exceeded",
                f"结构声明的类型节点超过 {MAX_TYPE_NODES} 个（§4.2.2）",
            )
        if depth > MAX_DEPTH:
            raise _fail(
                "io.budget_exceeded",
                f"结构声明的业务容器深度超过 {MAX_DEPTH}（根计 1，§4.2.2）",
            )
        if not isinstance(node, Mapping):
            raise _fail("io.structure_invalid", f"结构节点必须是对象，实际 {type(node).__name__}")
        node_type = node.get("type")
        if node_type == "object":
            children = node.get("children")
            if not isinstance(children, Sequence) or isinstance(children, (str, bytes)):
                raise _fail("io.structure_invalid", "object 缺少 children 数组")
            if len(children) > MAX_MEMBERS:
                raise _fail(
                    "io.budget_exceeded",
                    f"object 有 {len(children)} 个成员，超过上限 {MAX_MEMBERS}（§4.2.2）",
                )
            for child in children:
                if not isinstance(child, Mapping):
                    raise _fail("io.structure_invalid", "object 的 children 元素必须是对象")
                _check_key_size(child.get("key"), "object 的 children")
                stack.append((child.get("node"), depth + 1))
        elif node_type == "list":
            mode = node.get("mode")
            if mode == "tuple":
                children = node.get("children")
                if not isinstance(children, Sequence) or isinstance(children, (str, bytes)):
                    raise _fail("io.structure_invalid", "tuple 缺少 children 数组")
                if len(children) > MAX_MEMBERS:
                    raise _fail(
                        "io.budget_exceeded",
                        f"tuple 有 {len(children)} 个槽位，超过上限 {MAX_MEMBERS}（§4.2.2）",
                    )
                stack.extend((child, depth + 1) for child in children)
            elif mode == "sequence":
                stack.append((node.get("element"), depth + 1))
            else:
                raise _fail("io.structure_invalid", "list 必须声明 mode=tuple|sequence")
    return seen


def missing_required_bindings(
    structure: Mapping[str, Any], mapping: Mapping[str, Any]
) -> list[str]:
    """table 结构里 `nullable=false` 的字段是否都被映射（汇端必填列核对用）。

    只用于 table（行 schema）形态；json 形态的必填性由树校验负责。
    """
    if _structure_kind(structure) != KIND_TABLE:
        return []
    fields = structure.get("fields")
    if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
        raise _fail("io.structure_invalid", "table 结构缺少 fields 数组")
    required: set[str] = set()
    for index, field in enumerate(fields):
        node = _as_node(field, f"字段 {index}")
        if _nullable(node) is False:
            name = node.get("name")
            if isinstance(name, str) and name:
                required.add(name)
    bound = {column for column, _path in _bindings(mapping, "映射")}
    return sorted(required - bound)


def check_value(value: Any, node: Mapping[str, Any], path: Path = (), *, depth: int = 0) -> None:
    """按冻结树校验一个外部值：缺成员、多成员、tuple 长度、类型、nullable 一律拒绝。

    `depth` 从 0 起算，业务深度 = depth + 1（根计 1，§4.2.2 上限 64）。
    """
    if depth + 1 > MAX_DEPTH:
        # 深度是预算而不是值错误：超限 413 `model.io_budget_exceeded`（§4.2.2）。
        raise _fail(
            "io.budget_exceeded",
            f"{_path_text(path)} 超过业务容器深度上限 {MAX_DEPTH}（根计 1）",
            path=_path_text(path),
        )
    where = _path_text(path)
    if value is None:
        if not _nullable(node):
            raise _fail("io.value_mismatch", f"{where} 声明 nullable=false，实际是 NULL")
        return
    node_type = _node_type(node, where)
    if node_type in SCALAR_TYPES:
        _check_scalar(value, node_type, where)
        return
    if node_type == "object":
        if not isinstance(value, Mapping):
            raise _fail("io.value_mismatch", f"{where} 声明 object，实际是 {type(value).__name__}")
        children = node.get("children")
        if not isinstance(children, Sequence) or isinstance(children, (str, bytes)):
            raise _fail("io.structure_invalid", f"{where} 的 object 缺少 children 数组")
        if len(children) > MAX_MEMBERS:
            raise _fail(
                "io.budget_exceeded",
                f"{where} 声明了 {len(children)} 个成员，超过单个对象上限 {MAX_MEMBERS}（§4.2.2）",
                path=where,
            )
        declared = [child.get("key") for child in children]
        missing = [key for key in declared if key not in value]
        if missing:
            raise _fail("io.value_mismatch", f"{where} 缺少成员 {missing}")
        extra = [key for key in value.keys() if key not in declared]
        if extra:
            raise _fail("io.value_mismatch", f"{where} 出现未声明成员 {extra}")
        for child in children:
            key = child.get("key")
            check_value(value[key], child.get("node"), (*path, ("k", key)), depth=depth + 1)
        return
    # list
    mode = node.get("mode")
    if not isinstance(value, (list, tuple)):
        raise _fail("io.value_mismatch", f"{where} 声明 list，实际是 {type(value).__name__}")
    if mode == "tuple":
        children = node.get("children")
        if not isinstance(children, Sequence) or isinstance(children, (str, bytes)):
            raise _fail("io.structure_invalid", f"{where} 的 tuple 缺少 children 数组")
        if len(children) > MAX_MEMBERS:
            raise _fail(
                "io.budget_exceeded",
                f"{where} 声明了 {len(children)} 个槽位，超过单个 tuple 上限 {MAX_MEMBERS}（§4.2.2）",
                path=where,
            )
        if len(value) != len(children):
            raise _fail(
                "io.value_mismatch",
                f"{where} 声明 tuple 长度 {len(children)}，实际 {len(value)}",
            )
        for index, (item, child) in enumerate(zip(value, children)):
            check_value(item, child, (*path, ("i", index)), depth=depth + 1)
        return
    if mode == "sequence":
        if len(value) > MAX_MEMBERS:
            raise _fail(
                "io.budget_exceeded",
                f"{where} 有 {len(value)} 个元素，超过单个数组上限 {MAX_MEMBERS}（§4.2.2）",
                path=where,
            )
        for index, item in enumerate(value):
            check_value(item, node.get("element"), (*path, ("i", index)), depth=depth + 1)
        return
    raise _fail("io.structure_invalid", f"{where} 的 list 必须声明 mode=tuple|sequence")


def _get(value: Any, path: Path, where: str) -> Any:
    """按 typed 路径取值；缺失即拒绝，不做默认值兜底。"""
    current = value
    walked: Path = ()
    for kind, item in path:
        walked = (*walked, (kind, item))
        if kind == "k":
            if not isinstance(current, Mapping):
                raise _fail(
                    "io.path_missing",
                    f"{where}的路径 {_path_text(path)} 在 {_path_text(walked[:-1])} 处不是对象",
                )
            if item not in current:
                raise _fail("io.path_missing", f"{where}的路径 {_path_text(path)} 不存在成员 {item!r}")
            current = current[item]
        else:
            if not isinstance(current, (list, tuple)):
                raise _fail(
                    "io.path_missing",
                    f"{where}的路径 {_path_text(path)} 在 {_path_text(walked[:-1])} 处不是数组",
                )
            if item >= len(current):
                raise _fail(
                    "io.path_missing",
                    f"{where}的路径 {_path_text(path)} 越界：长度 {len(current)}，下标 {item}",
                )
            current = current[item]
    return current


def _bindings(mapping: Mapping[str, Any], where: str) -> list[tuple[str, Path]]:
    raw = mapping.get("bindings")
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)) or not raw:
        raise _fail("io.mapping_invalid", f"{where}的 bindings 必须是非空数组")
    result: list[tuple[str, Path]] = []
    seen: set[str] = set()
    for binding in raw:
        if not isinstance(binding, Mapping):
            raise _fail("io.mapping_invalid", f"{where}的 bindings 元素必须是对象")
        column = binding.get("column")
        if not isinstance(column, str) or not column:
            raise _fail("io.mapping_invalid", f"{where}的 bindings 缺少 column")
        if column in seen:
            raise _fail("io.mapping_invalid", f"{where}的列 {column!r} 有多个来源（入表每列恰一个来源）")
        seen.add(column)
        result.append((column, typed_path(binding.get("path"), f"{where}列 {column!r} 的")))
    keys = [path for _column, path in result]
    if len(set(keys)) != len(keys):
        raise _fail("io.mapping_invalid", f"{where}的多个列绑到同一路径（重叠目标）")
    return result


def _mapping_parts(mapping: Any) -> tuple[str, Path]:
    if not isinstance(mapping, Mapping):
        raise _fail("io.mapping_invalid", f"映射声明必须是对象，实际 {type(mapping).__name__}")
    cardinality = mapping.get("cardinality")
    if cardinality not in (CARDINALITY_ONE, CARDINALITY_MANY):
        raise _fail("io.mapping_invalid", f"映射 cardinality 只能是 one/many，实际 {cardinality!r}")
    record_path = typed_path(mapping.get("record_path"), "映射的")
    if cardinality == CARDINALITY_ONE and record_path:
        raise _fail("io.mapping_invalid", "cardinality=one 的 record_path 必须是根 $（整个外部值与一行对应）")
    return str(cardinality), record_path


def _record_node(root: Mapping[str, Any], record_path: Path) -> Mapping[str, Any]:
    """沿 record_path 找到对外一条记录生效的节点声明（`one` 为根）。"""
    node: Mapping[str, Any] = root
    walked: Path = ()
    for kind, item in record_path:
        walked = (*walked, (kind, item))
        where = _path_text(walked)
        if kind == "k":
            children = node.get("children")
            match = None
            if isinstance(children, Sequence):
                for child in children:
                    if isinstance(child, Mapping) and child.get("key") == item:
                        match = child
                        break
            if match is None:
                raise _fail("io.mapping_invalid", f"record_path {where} 在结构声明里不存在")
            node = _as_node(match.get("node"), where)
        else:
            mode = node.get("mode")
            if node.get("type") != "list" or mode not in ("tuple", "sequence"):
                raise _fail("io.mapping_invalid", f"record_path {where} 指向的不是数组节点")
            if mode == "tuple":
                children = node.get("children") or []
                if item >= len(children):
                    raise _fail("io.mapping_invalid", f"record_path {where} 越界")
                node = _as_node(children[item], where)
            else:
                node = _as_node(node.get("element"), where)
    return node


def adapt_input(structure: Mapping[str, Any], mapping: Mapping[str, Any], value: Any) -> list[dict[str, Any]]:
    """外部值 → 内部二维行（每行 `{列名: 单元值}`，保持顺序）。"""
    kind = _structure_kind(structure)
    cardinality, record_path = _mapping_parts(mapping)
    bindings = _bindings(mapping, "映射")
    # §4.2.2：文档与工作集预算在**分配之前**算，超限直接 413，不进建行循环。
    working = check_document_budget(value)

    if kind == KIND_TABLE:
        if cardinality != CARDINALITY_MANY or record_path:
            raise _fail("io.mapping_invalid", "table 结构固定 cardinality=many 且 record_path=根 $")
        fields = structure.get("fields")
        if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
            raise _fail("io.structure_invalid", "table 结构缺少 fields 数组")
        width = len(fields)
        if not isinstance(value, (list, tuple)):
            raise _fail("io.value_mismatch", f"table 结构的外部值必须是行数组，实际 {type(value).__name__}")
        rows: list[dict[str, Any]] = []
        for position, raw_row in enumerate(value):
            if not isinstance(raw_row, (list, tuple)):
                raise _fail("io.value_mismatch", f"第 {position} 行必须是数组，实际 {type(raw_row).__name__}")
            if len(raw_row) != width:
                raise _fail(
                    "io.value_mismatch",
                    f"第 {position} 行宽度 {len(raw_row)} 与冻结字段数 {width} 不一致",
                )
            row: dict[str, Any] = {}
            for column, path in bindings:
                if len(path) != 1 or path[0][0] != "i":
                    raise _fail("io.mapping_invalid", f"table 映射的列 {column!r} 必须用行内零基 index 路径")
                index = path[0][1]
                if index >= width:
                    raise _fail("io.mapping_invalid", f"列 {column!r} 的 index {index} 超出字段数 {width}")
                check_value(raw_row[index], _as_node(fields[index], f"字段 {index}"), (("i", index),))
                row[column] = raw_row[index]
            working += sum(value_bytes(item) for item in row.values())
            if working > MAX_WORKING_SET_BYTES:
                raise _fail(
                    "io.budget_exceeded",
                    f"适配工作集超过 {MAX_WORKING_SET_BYTES} 字节（§4.2.2）",
                )
            rows.append(row)
        return rows

    root = _as_node(structure.get("root"), "json 结构的")
    check_value(value, root, ())
    if cardinality == CARDINALITY_ONE:
        return [{column: _get(value, path, f"列 {column!r}") for column, path in bindings}]

    record_node = _record_node(root, record_path)
    record_value = _get(value, record_path, "record_path ")
    if not isinstance(record_value, (list, tuple)):
        raise _fail(
            "io.value_mismatch",
            f"record_path {_path_text(record_path)} 必须指向数组（many 逐元素成行），实际 {type(record_value).__name__}",
        )
    element_node = record_node.get("element") if record_node.get("mode") == "sequence" else None
    if element_node is None:
        raise _fail("io.mapping_invalid", f"record_path {_path_text(record_path)} 必须指向 sequence 节点")
    rows = []
    for record in record_value:
        check_value(record, element_node, record_path)
        row = {column: _get(record, path, f"列 {column!r}") for column, path in bindings}
        working += sum(value_bytes(item) for item in row.values())
        if working > MAX_WORKING_SET_BYTES:
            raise _fail(
                "io.budget_exceeded",
                f"适配工作集超过 {MAX_WORKING_SET_BYTES} 字节（§4.2.2）",
            )
        rows.append(row)
    return rows


def _assemble(
    node: Mapping[str, Any],
    path: Path,
    row: Mapping[str, Any],
    bound: Mapping[Path, str],
) -> Any:
    """按冻结树把一行组装成一条外部记录；缺来源即拒绝，不补 NULL/空串。"""
    column = bound.get(path)
    if column is not None:
        if column not in row:
            raise _fail("io.mapping_invalid", f"行里没有列 {column!r}（{_path_text(path)}）")
        value = row[column]
        check_value(value, node, path)
        return value
    node_type = _node_type(node, _path_text(path))
    if node_type == "object":
        children = node.get("children")
        if not isinstance(children, Sequence):
            raise _fail("io.structure_invalid", f"{_path_text(path)} 的 object 缺少 children 数组")
        result: dict[str, Any] = {}
        for child in children:
            key = child.get("key")
            result[key] = _assemble(child.get("node"), (*path, ("k", key)), row, bound)
        return result
    if node_type == "list":
        mode = node.get("mode")
        if mode == "tuple":
            children = node.get("children") or []
            return [
                _assemble(child, (*path, ("i", index)), row, bound)
                for index, child in enumerate(children)
            ]
        if mode == "sequence":
            items: list[Any] = []
            index = 0
            while (*path, ("i", index)) in bound:
                items.append(_assemble(node.get("element"), (*path, ("i", index)), row, bound))
                index += 1
            if index == 0:
                raise _fail(
                    "io.mapping_invalid",
                    f"{_path_text(path)} 的 sequence 没有逐 index 来源，也没有整棵子树来源（拒绝自动展开/聚合）",
                )
            return items
        raise _fail("io.structure_invalid", "list 节点必须声明 mode=tuple|sequence")
    raise _fail(
        "io.mapping_invalid",
        f"{_path_text(path)} 是终端值但没有来源（未绑定必需值，拒绝补 NULL/空串）",
    )


def io_wiring(nodes: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """把节点上的 I/O 声明收敛成「随包冻结」的接线表（§4.2.1）。

    构建期调用：声明不合法就抛 `IoAdapterError`，由编译入口翻成 `CompileError`；
    合法就给出一份可直接塞进 `io_contract` 的声明副本与摘要（运行期据此适配，
    不必再回读模型行）。**只做执行所需的结构性校验**，字段级声明校验归
    `dfc/services/model/io_tree.py`（b3），两边不重复实现。
    """
    result: list[dict[str, Any]] = []
    for node in nodes:
        if not isinstance(node, Mapping):
            continue
        spec = node.get("spec")
        if not isinstance(spec, Mapping):
            continue
        structure = spec.get("structure")
        mapping = spec.get("mapping")
        if structure is None and mapping is None:
            continue
        node_id = str(node.get("node_id") or "")
        where = f"节点 {node_id} 的"
        if structure is None or mapping is None:
            missing = "structure" if structure is None else "mapping"
            raise _fail(
                "io.structure_invalid",
                f"{where} I/O 声明缺少 {missing}：structure 与 mapping 必须同时给出"
                "（不自动补树、不按首样猜映射）",
            )
        try:
            kind = _structure_kind(structure)
            cardinality, record_path = _mapping_parts(mapping)
            bindings = _bindings(mapping, where)
            # §4.2.2：声明的类型节点数/成员数/深度也有预算，超限在构建期就拒，
            # 不把一份超预算的声明冻结进包、让运行期每次都撞它。
            check_structure_budget(structure)
        except IoAdapterError as exc:
            raise IoAdapterError(
                exc.code,
                f"{where} {exc.message}",
                node_id=node_id,
                field=exc.field,
                path=exc.path,
            ) from None
        if kind == KIND_TABLE:
            if cardinality != CARDINALITY_MANY or record_path:
                raise _fail(
                    "io.mapping_invalid",
                    f"{where} table 结构固定 cardinality=many 且 record_path 为根 $"
                    f"（实际 {cardinality} / {_path_text(record_path)}）",
                    node_id=node_id,
                )
            # §4.2.2 汇端口径：目标表的必填列必须全部有映射来源，缺即拒绝发布/受理，
            # 不得用默认值、NULL 或库默认补（那样等于运行期悄悄改业务语义）。
            unmapped = missing_required_bindings(structure, mapping)
            if unmapped:
                raise _fail(
                    "io.mapping_invalid",
                    f"{where} 目标表的必填列 {unmapped} 没有映射来源：必填列必须全部映射"
                    "（不补默认值、不补 NULL、不用库默认值）",
                    node_id=node_id,
                    field=unmapped[0],
                )
        result.append(
            {
                "node_id": node_id,
                "node_type": str(node.get("node_type") or ""),
                "kind": kind,
                "cardinality": cardinality,
                "record_path": list(mapping.get("record_path") or []),
                "columns": [column for column, _path in bindings],
                "structure": structure,
                "mapping": mapping,
                "digest": io_contract_digest(structure, mapping),
            }
        )
    return result


def _check_outer_siblings(root: Mapping[str, Any], record_path: Path, bound: Mapping[Path, str]) -> None:
    """出表只构造 `record_path` 必需的容器；外层兄弟业务值没有来源时明确拒绝。"""
    if not record_path:
        return
    first_kind, first_item = record_path[0]
    if first_kind != "k" or root.get("type") != "object":
        return
    children = root.get("children")
    if not isinstance(children, Sequence) or isinstance(children, (str, bytes)):
        return
    for child in children:
        key = child.get("key")
        if key == first_item:
            continue
        if any(path and path[0] == ("k", key) for path in bound):
            continue
        raise _fail(
            "io.unsupported",
            f"外层成员 {key!r} 没有绑定来源：出口只构造 record_path 必需的容器，"
            "不编造兄弟业务值（§4.2.1）",
        )


def adapt_output(structure: Mapping[str, Any], mapping: Mapping[str, Any], rows: Sequence[Mapping[str, Any]]) -> Any:
    """内部二维行 → 外部值（table 为行数组，json 为对象/树，many 为保序数组）。"""
    kind = _structure_kind(structure)
    cardinality, record_path = _mapping_parts(mapping)
    bindings = _bindings(mapping, "映射")

    if kind == KIND_TABLE:
        if cardinality != CARDINALITY_MANY or record_path:
            raise _fail("io.mapping_invalid", "table 结构固定 cardinality=many 且 record_path=根 $")
        fields = structure.get("fields")
        if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
            raise _fail("io.structure_invalid", "table 结构缺少 fields 数组")
        width = len(fields)
        output: list[list[Any]] = []
        for row in rows:
            cells: list[Any] = [None] * width
            for column, path in bindings:
                if len(path) != 1 or path[0][0] != "i":
                    raise _fail("io.mapping_invalid", f"table 映射的列 {column!r} 必须用行内零基 index 路径")
                index = path[0][1]
                if index >= width:
                    raise _fail("io.mapping_invalid", f"列 {column!r} 的 index {index} 超出字段数 {width}")
                if column not in row:
                    raise _fail("io.mapping_invalid", f"行里没有列 {column!r}")
                cell = row[column]
                check_value(cell, _as_node(fields[index], f"字段 {index}"), (("i", index),))
                cells[index] = cell
            output.append(cells)
        return output

    root = _as_node(structure.get("root"), "json 结构的")
    bound = {path: column for column, path in bindings}
    if cardinality == CARDINALITY_ONE:
        if len(rows) != 1:
            raise _fail(
                "io.cardinality",
                f"cardinality=one 的出口只接受恰好一行，实际 {len(rows)} 行",
            )
        value = _assemble(root, (), rows[0], bound)
        check_value(value, root, ())
        return value

    record_node = _record_node(root, record_path)
    element_node = record_node.get("element") if record_node.get("mode") == "sequence" else None
    if element_node is None:
        raise _fail("io.mapping_invalid", f"record_path {_path_text(record_path)} 必须指向 sequence 节点")
    _check_outer_siblings(root, record_path, bound)
    records = [_assemble(element_node, (), row, bound) for row in rows]
    value: Any = records
    for segment_kind, item in reversed(record_path):
        if segment_kind != "k":
            raise _fail(
                "io.unsupported",
                f"record_path {_path_text(record_path)} 含数组下标：外层只构造对象成员链，不编造数组容器",
            )
        value = {item: value}
    check_value(value, root, ())
    return value


def io_contract_digest(structure: Mapping[str, Any], mapping: Mapping[str, Any]) -> str:
    """输入输出合同摘要（结构 + 映射），供模型/包摘要与执行指纹冻结。

    只覆盖 `structure`/`mapping` 两个声明：画布布局、宽高不在其中，所以纯布局变化不会
    影响它；映射改动一定会影响它。
    """
    return jsonx.canonical_digest({"structure": structure, "mapping": mapping})
