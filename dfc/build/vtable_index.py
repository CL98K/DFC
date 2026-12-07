"""DFC 虚拟表主键与索引装配（dcg 2.5.0）。

契约来源：

* ``docs/design/接口契约.md``「虚拟表主键与索引配置」
* ``docs/design/数织云DFC架构设计.md`` §4.3.2（DCG 二维行适配、全模型 specs/prepare）

本模块只消费 ``pk_index`` 的 ``dfc-vtable-index-v1`` 新 wire：

.. code-block:: python

    {"schema_version": "dfc-vtable-index-v1",
     "primary_key": {"columns": ["order_id"]} | None,
     "indexes": [{"id": "by_shop", "kind": "hash",
                  "columns": ["shop_id"], "mode": "loose",
                  "strategy": "all"}, ...]}

输出三类东西：

1. :func:`index_specs`：校验并规范化索引声明，供 :func:`build_table` 使用；
2. :func:`build_table`：把 ``(columns, rows)`` 二维结果装成 ``dcg.Table``，
   按声明顺序建索引，并返回全模型可用的 ``sN`` 槽位描述；
3. :func:`model_specs` / :func:`prepare_specs`：为后续 runner 汇总
   ``dcg.prepare`` 可直接消费的平铺 specs（全局槽位顺序稳定）。

dcg 2.5.0 的能力边界：

* ``Table.index(key, mode, strategy)`` 只有 hash 索引；
* ``Table.range(key, hi_column, mode, strategy)`` 原生支持 range 半开区间，
  且**行内 hi 为 NULL 时自动视为 +inf**，因此无需在 DFC 侧另建区间过滤；
* dcg 的 RangeIndex 不检查区间重叠，``strategy=one`` 的全域不重叠由本模块校验；
* dcg 的复合键不校验 Python 逐分量类型（int/float 可能按 tuple 相等碰撞），
  严格复合键的类型校验同样由本模块在装配前完成。
"""

from __future__ import annotations

import datetime
import math
import re
from collections.abc import Mapping, Sequence
from decimal import Decimal

import dcg

__all__ = [
    "SCHEMA_VERSION",
    "PRIMARY_INDEX_ID",
    "MAX_SECONDARY_INDEXES",
    "VTableIndexError",
    "index_specs",
    "index_problems",
    "table_index_keys",
    "build_table",
    "build_result_table",
    "model_specs",
    "prepare_specs",
]

SCHEMA_VERSION = "dfc-vtable-index-v1"
PRIMARY_INDEX_ID = "$primary"
MAX_SECONDARY_INDEXES = 32

_ID_RE = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}\Z")
_PK_KEYS = frozenset({"schema_version", "primary_key", "indexes"})
_LEGACY_KEYS = frozenset({"columns", "column", "type", "lookup"})
_INDEX_KINDS = frozenset({"hash", "range"})
_HASH_MODES = frozenset({"strict", "loose"})
_HASH_STRATEGIES = frozenset({"one", "first", "all"})
_RANGE_STRATEGIES = frozenset({"one", "all"})
_DIRECTIONS = frozenset({"asc", "desc"})
_NON_SCALAR_TYPES = frozenset({"list", "object"})

_TYPE_ALIASES = {
    "string": "string",
    "str": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "int": "int",
    "integer": "int",
    "bigint": "int",
    "smallint": "int",
    "long": "int",
    "float": "float",
    "double": "float",
    "number": "float",
    "real": "float",
    "decimal": "decimal",
    "numeric": "decimal",
    "bool": "bool",
    "boolean": "bool",
    "date": "date",
    "datetime": "datetime",
    "timestamp": "datetime",
    "time": "datetime",
    "list": "list",
    "array": "list",
    "object": "object",
    "json": "object",
    "map": "object",
    "dict": "object",
}


class VTableIndexError(ValueError):
    """主键/索引声明或装配不合法。

    ``index_id`` 在错误能定位到某一个二级索引时给出，便于调用方在报错里
    带上索引 id；主键错误固定使用 ``$primary``。
    """

    def __init__(self, message: str, *, index_id: str | None = None) -> None:
        super().__init__(message)
        self.index_id = index_id


# ---------------------------------------------------------------------------
# 字段与类型
# ---------------------------------------------------------------------------


def _canonical_type(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    return _TYPE_ALIASES.get(value.strip().lower())


def _field_map(fields):
    """把字段声明整理成 ``{name: {"type", "nullable", "raw"}}``。

    返回 ``(map, declared)``；``declared=False`` 表示调用方没有提供字段
    声明，此时只做结构校验，不做列/类型/可空性校验。
    """
    if fields is None:
        return {}, False
    result: dict[str, dict] = {}
    if isinstance(fields, Mapping):
        items: list[Mapping] = []
        for name, declaration in fields.items():
            if isinstance(declaration, Mapping):
                info = dict(declaration)
                info.setdefault("name", name)
            else:
                info = {"name": name, "type": declaration}
            items.append(info)
    elif isinstance(fields, Sequence) and not isinstance(fields, (str, bytes)):
        items = list(fields)
    else:
        raise VTableIndexError("字段声明必须是数组或对象")
    for position, item in enumerate(items, 1):
        if not isinstance(item, Mapping):
            raise VTableIndexError(f"第 {position} 个字段声明必须是对象")
        name = item.get("name")
        if not isinstance(name, str) or not name:
            raise VTableIndexError(f"第 {position} 个字段缺少合法 name")
        if name in result:
            raise VTableIndexError(f"字段「{name}」重复声明")
        result[name] = {
            "name": name,
            "type": item.get("type"),
            "nullable": item.get("nullable", True),
            "raw": item,
        }
    return result, True


def _check_columns(
    columns: Sequence[str],
    where: str,
    fields: dict[str, dict],
    declared: bool,
    problems: list[str],
    *,
    scalar: bool = True,
) -> None:
    if not declared:
        return
    for column in columns:
        info = fields.get(column)
        if info is None:
            problems.append(f"{where}的列「{column}」不在虚拟表字段里")
            continue
        raw_type = info["type"]
        if raw_type is None:
            problems.append(f"{where}的列「{column}」缺少数据类型声明")
            continue
        canonical = _canonical_type(raw_type)
        if canonical is None:
            problems.append(f"{where}的列「{column}」类型「{raw_type}」不在支持范围")
            continue
        if scalar and canonical in _NON_SCALAR_TYPES:
            problems.append(
                f"{where}的列「{column}」是 {canonical} 类型，不能作为索引键"
            )


def _types_map(
    columns: Sequence[str], extra: Sequence[str], fields: dict[str, dict]
) -> dict[str, str | None]:
    result: dict[str, str | None] = {}
    for column in list(columns) + list(extra):
        info = fields.get(column)
        result[column] = _canonical_type(info["type"]) if info else None
    return result


# ---------------------------------------------------------------------------
# wire 解析
# ---------------------------------------------------------------------------


def _parse_columns(value: object, where: str, problems: list[str]) -> list[str]:
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        problems.append(f"{where}必须是字段数组")
        return []
    columns: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item.strip():
            problems.append(f"{where}只能是列名文本，不能为空")
            continue
        name = item.strip()
        if name in seen:
            problems.append(f"{where}的字段「{name}」重复")
            continue
        seen.add(name)
        columns.append(name)
    if not columns:
        problems.append(f"{where}为空，至少要有一个列")
    return columns


def _parse_order_by(
    value: object,
    label: str,
    fields: dict[str, dict],
    declared: bool,
    problems: list[str],
):
    if not isinstance(value, (list, tuple)) or not value:
        problems.append(f"{label}的 order_by 必须是非空数组")
        return None
    before = len(problems)
    result: list[dict[str, str]] = []
    seen: set[str] = set()
    for position, item in enumerate(value, 1):
        where = f"{label}.order_by 第 {position} 项"
        if not isinstance(item, Mapping):
            problems.append(f"{where}必须是对象")
            continue
        for key in item:
            if key not in ("column", "direction"):
                problems.append(f"{where}含未知配置项「{key}」")
        column = item.get("column")
        if not isinstance(column, str) or not column.strip():
            problems.append(f"{where}缺少合法 column")
            continue
        column = column.strip()
        if column in seen:
            problems.append(f"{where}的列「{column}」重复")
            continue
        seen.add(column)
        direction = item.get("direction")
        if direction not in _DIRECTIONS:
            problems.append(f"{where}的 direction 必须是 asc 或 desc")
            continue
        result.append({"column": column, "direction": direction})
    _check_columns(
        [entry["column"] for entry in result],
        f"{label}.order_by",
        fields,
        declared,
        problems,
    )
    if len(problems) != before:
        return None
    return result


def _parse_primary(
    value: object, fields: dict[str, dict], declared: bool, problems: list[str]
):
    if value is None:
        return None
    if not isinstance(value, Mapping):
        problems.append("primary_key 必须是对象或 null")
        return None
    for key in value:
        if key != "columns":
            problems.append(f"primary_key 含未知配置项「{key}」")
    if "columns" not in value:
        problems.append("primary_key 缺少 columns")
        return None
    columns = _parse_columns(value["columns"], "primary_key.columns", problems)
    if not columns:
        return None
    _check_columns(columns, "primary_key", fields, declared, problems)
    if declared:
        for column in columns:
            info = fields.get(column)
            if info is not None and info["nullable"] is not False:
                problems.append(
                    f"primary_key 的列「{column}」必须声明为非空（nullable=false），"
                    "主键不允许 NULL"
                )
    if len(problems):
        # 仍返回 spec 让调用方看到全部问题；index_specs 会因 problems 抛错。
        pass
    return {
        "id": PRIMARY_INDEX_ID,
        "role": "primary",
        "kind": "hash",
        "columns": columns,
        "key": columns[0] if len(columns) == 1 else tuple(columns),
        "hi": None,
        "mode": "strict",
        "strategy": "one",
        "order_by": [],
        "types": _types_map(columns, (), fields),
    }


def _parse_index(
    item: object,
    position: int,
    fields: dict[str, dict],
    declared: bool,
    problems: list[str],
):
    where = f"indexes 第 {position} 项"
    if not isinstance(item, Mapping):
        problems.append(f"{where}必须是对象")
        return None

    ident = item.get("id")
    if not isinstance(ident, str) or not ident:
        problems.append(f"{where}缺少合法 id")
        return None
    label = f"索引「{ident}」"
    if ident == PRIMARY_INDEX_ID:
        problems.append(f"{label}的 id 是保留值 {PRIMARY_INDEX_ID}")
        return None
    if not _ID_RE.fullmatch(ident):
        problems.append(
            f"{label}的 id 必须以字母开头，只含字母/数字/下划线/短横线，"
            "长度 1..64"
        )
        return None

    for key in item:
        if key not in ("id", "kind", "columns", "mode", "strategy", "hi", "order_by"):
            problems.append(f"{label}含未知配置项「{key}」")

    kind = item.get("kind")
    if kind not in _INDEX_KINDS:
        problems.append(f"{label}的 kind 必须是 hash 或 range")
        return None
    if "columns" not in item:
        problems.append(f"{label}缺少 columns")
        return None
    columns = _parse_columns(item["columns"], f"{label}.columns", problems)
    if not columns:
        return None
    _check_columns(columns, label, fields, declared, problems)

    mode = item.get("mode")
    strategy = item.get("strategy")
    if kind == "hash":
        if mode not in _HASH_MODES:
            problems.append(f"{label}的 mode 必须是 strict 或 loose")
        if strategy not in _HASH_STRATEGIES:
            problems.append(f"{label}的 strategy 必须是 one、first 或 all")
    else:
        if mode != "strict":
            problems.append(f"{label}是 range 索引，mode 固定为 strict")
        if strategy not in _RANGE_STRATEGIES:
            problems.append(f"{label}是 range 索引，strategy 只能是 one 或 all")

    hi = None
    order_by = None

    if kind == "hash":
        if "hi" in item:
            problems.append(f"{label}是 hash 索引，不允许 hi")
        if strategy == "first":
            if "order_by" not in item:
                problems.append(f"{label}的 strategy=first 必须提供 order_by")
            else:
                order_by = _parse_order_by(
                    item["order_by"], label, fields, declared, problems
                )
        elif "order_by" in item:
            problems.append(f"{label}只有 strategy=first 才允许 order_by")
    else:
        if "order_by" in item:
            problems.append(f"{label}是 range 索引，不允许 order_by")
        if len(columns) != 1:
            problems.append(f"{label}是 range 索引，必须恰好一个下界列")
        if "hi" not in item:
            problems.append(f"{label}是 range 索引，必须提供 hi 上界列")
        else:
            hi_value = item["hi"]
            if not isinstance(hi_value, str) or not hi_value.strip():
                problems.append(f"{label}的 hi 必须是列名文本")
            else:
                hi = hi_value.strip()
                if hi == columns[0]:
                    problems.append(f"{label}的 hi 不能与下界列相同")
                    hi = None
                else:
                    _check_columns([hi], f"{label}.hi", fields, declared, problems)
        if declared and len(columns) == 1 and hi is not None:
            lo_info = fields.get(columns[0])
            hi_info = fields.get(hi)
            if lo_info is not None:
                if lo_info["nullable"] is not False:
                    problems.append(
                        f"{label}的下界列「{columns[0]}」必须声明为非空"
                        "（nullable=false），range 不允许 NULL 下界"
                    )
                lo_type = _canonical_type(lo_info["type"])
                if hi_info is not None:
                    hi_type = _canonical_type(hi_info["type"])
                    if lo_type is not None and hi_type is not None and lo_type != hi_type:
                        problems.append(
                            f"{label}的下界列与上界列声明类型必须相同"
                            f"（{lo_type} != {hi_type}）"
                        )
            if hi_info is not None and hi_info["nullable"] is False:
                problems.append(
                    f"{label}的上界列「{hi}」必须允许 NULL（NULL 表示无上界）"
                )

    if len(problems):
        # 结构上仍可构造时返回 spec，便于一次报告全部问题；否则返回 None。
        pass
    return {
        "id": ident,
        "role": "index",
        "kind": kind,
        "columns": columns,
        "key": columns[0] if len(columns) == 1 else tuple(columns),
        "hi": hi,
        "mode": mode,
        "strategy": strategy,
        "order_by": order_by or [],
        "types": _types_map(columns, (hi,) if hi else (), fields),
    }


def _duplicate_and_first_problems(
    specs: list[dict], fields: dict[str, dict], declared: bool
) -> list[str]:
    problems: list[str] = []

    seen_ids: dict[str, int] = {}
    for spec in specs:
        if spec["id"] in seen_ids:
            problems.append(f"索引 id「{spec['id']}」重复声明")
        seen_ids[spec["id"]] = 1

    signatures: dict[tuple, str] = {}
    for spec in specs:
        signature = (
            spec["kind"],
            tuple(spec["columns"]),
            spec["mode"],
            spec["strategy"],
            spec["hi"],
            tuple((entry["column"], entry["direction"]) for entry in spec["order_by"]),
        )
        previous = signatures.get(signature)
        if previous is not None:
            problems.append(
                f"索引「{spec['id']}」与「{previous}」的规格完全等价，拒绝重复声明"
            )
        else:
            signatures[signature] = spec["id"]

    firsts = [spec for spec in specs if spec["kind"] == "hash" and spec["strategy"] == "first"]
    if not firsts:
        return problems

    order_signatures = {
        tuple((entry["column"], entry["direction"]) for entry in spec["order_by"])
        for spec in firsts
    }
    if len(order_signatures) > 1:
        problems.append(
            "同一 Table 上的多个 first 索引必须使用完全相同的 order_by（涉及："
            + "、".join(spec["id"] for spec in firsts)
            + "）"
        )

    groups: list[tuple[str, ...]] = []
    primary = next((spec for spec in specs if spec["role"] == "primary"), None)
    if primary is not None:
        groups.append(tuple(primary["columns"]))
    if declared:
        for spec in specs:
            if (
                spec["role"] == "index"
                and spec["kind"] == "hash"
                and spec["strategy"] == "one"
                and all(
                    fields.get(column) is not None
                    and fields[column]["nullable"] is False
                    for column in spec["columns"]
                )
            ):
                groups.append(tuple(spec["columns"]))

    for spec in firsts:
        columns = [entry["column"] for entry in spec["order_by"]]
        if not groups:
            problems.append(
                f"索引「{spec['id']}」的 order_by 缺少可依赖的唯一键组："
                "需要主键或 strict/one 二级索引作为同序尾组"
            )
            continue
        if not any(
            len(group) <= len(columns) and tuple(columns[-len(group):]) == group
            for group in groups
        ):
            problems.append(
                f"索引「{spec['id']}」的 order_by 末尾必须按同序完整包含"
                "主键或 strict/one 二级索引的列组"
            )
    return problems


def _normalise(spec, fields=None):
    """返回 ``(normalised_specs, problems)``；不抛声明错误。"""
    if not isinstance(spec, Mapping):
        raise VTableIndexError("虚拟表规格必须是对象")
    if fields is None:
        fields = spec.get("fields")
        if fields is None:
            fields = spec.get("columns")
    fields_map, declared = _field_map(fields)
    problems: list[str] = []

    if "pk_index" not in spec or spec.get("pk_index") is None:
        return [], []

    raw = spec["pk_index"]
    if not isinstance(raw, Mapping):
        return [], ["pk_index 必须是对象"]
    if not (set(raw) & _PK_KEYS) and (set(raw) & _LEGACY_KEYS):
        return [], [
            "pk_index 不再接受旧版主键形状（columns/type/column），"
            "请改用 dfc-vtable-index-v1 的 primary_key/indexes"
        ]

    for key in raw:
        if key not in _PK_KEYS:
            problems.append(f"pk_index 含未知配置项「{key}」")

    if raw.get("schema_version") != SCHEMA_VERSION:
        if "schema_version" not in raw:
            problems.append(f"pk_index 缺少 schema_version（应为 {SCHEMA_VERSION}）")
        else:
            problems.append(
                f"pk_index.schema_version 应为 {SCHEMA_VERSION}，"
                f"实际为 {raw.get('schema_version')!r}"
            )
    for required in ("primary_key", "indexes"):
        if required not in raw:
            problems.append(f"pk_index 缺少 {required} 字段")
    if problems:
        return [], problems

    primary = _parse_primary(raw["primary_key"], fields_map, declared, problems)

    indexes_value = raw["indexes"]
    if not isinstance(indexes_value, (list, tuple)):
        problems.append("pk_index.indexes 必须是数组")
        indexes_value = []
    elif len(indexes_value) > MAX_SECONDARY_INDEXES:
        problems.append(
            f"pk_index.indexes 超过上限 {MAX_SECONDARY_INDEXES}（实际 {len(indexes_value)}）"
        )
    secondary = []
    for position, item in enumerate(indexes_value, 1):
        parsed = _parse_index(item, position, fields_map, declared, problems)
        if parsed is not None:
            secondary.append(parsed)

    specs = ([primary] if primary is not None else []) + secondary
    problems.extend(_duplicate_and_first_problems(specs, fields_map, declared))
    return specs, problems


def index_specs(spec, fields=None) -> list[dict]:
    """校验 ``spec.pk_index`` 并返回规范化索引规格（主键在前，声明顺序保留）。"""
    specs, problems = _normalise(spec, fields)
    if problems:
        raise VTableIndexError("；".join(problems))
    return specs


def _projection_problems(spec, fields, specs: list[dict]) -> list[str]:
    if fields is None:
        return []
    fields_map, declared = _field_map(fields)
    if not declared:
        return []
    raw_pk = spec.get("pk_index") if isinstance(spec, Mapping) else None
    expected_key: set[str] = set()
    expected_index: set[str] = set()
    if raw_pk is not None and specs:
        primary = next((item for item in specs if item["role"] == "primary"), None)
        if primary is not None:
            expected_key.update(primary["columns"])
        for item in specs:
            if item["role"] != "index":
                continue
            expected_index.update(item["columns"])
            if item["kind"] == "range" and item["hi"]:
                expected_index.add(item["hi"])
    problems: list[str] = []
    for name, info in fields_map.items():
        raw = info["raw"]
        for flag, expected, word in (
            ("key", expected_key, "业务主键"),
            ("index", expected_index, "关联索引"),
        ):
            if flag in raw and not isinstance(raw[flag], bool):
                problems.append(f"字段「{name}」的{word}标记必须是 true 或 false")
                continue
            actual = raw.get(flag, False) is True
            want = name in expected
            if actual != want:
                problems.append(
                    f"字段「{name}」的{word}标记应为 {str(want).lower()}，"
                    f"实际为 {str(actual).lower()}"
                )
    return problems


def index_problems(spec, fields=None) -> list[str]:
    """``index_specs`` 的只收集错误版本，并额外校验 key/index 投影标记。

    返回值是可直接拼进模型问题的短句；空列表表示通过。字段声明本身不合法时
    也转成问题文本，不向调用方抛异常。
    """
    try:
        specs, problems = _normalise(spec, fields)
        if problems:
            return problems
        return _projection_problems(spec, fields, specs)
    except VTableIndexError as exc:
        return [str(exc)]


def table_index_keys(specs: Sequence[Mapping]) -> dict[str, dict]:
    """返回 ``id -> {kind, key, mode, strategy, hi}``，供诊断/装配时查槽位。"""
    result: dict[str, dict] = {}
    for spec in specs:
        result[spec["id"]] = {
            "kind": spec["kind"],
            "key": spec["key"],
            "mode": spec["mode"],
            "strategy": spec["strategy"],
            "hi": spec.get("hi"),
        }
    return result


# ---------------------------------------------------------------------------
# 装配 dcg.Table
# ---------------------------------------------------------------------------


def _as_data(columns, rows, required=()):
    """规整行为 ``(columns|None, data)``，并保留列顺序与 NULL。"""
    if isinstance(rows, Mapping) or isinstance(rows, (str, bytes)):
        raise VTableIndexError("rows 必须是行数组，不能是单个对象或文本")
    try:
        row_list = list(rows)
    except TypeError as exc:
        raise VTableIndexError("rows 必须是可迭代的行数组") from exc

    if columns is None:
        data = []
        for position, row in enumerate(row_list, 1):
            if not isinstance(row, Mapping):
                raise VTableIndexError(
                    f"第 {position} 行不是对象；dict 行或同时提供 columns"
                )
            data.append(dict(row))
        return None, data

    if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence):
        raise VTableIndexError("columns 必须是字段名数组")
    names: list[str] = []
    for column in columns:
        if not isinstance(column, str) or not column:
            raise VTableIndexError("columns 只能是列名文本")
        if column in names:
            raise VTableIndexError(f"columns 的列「{column}」重复")
        names.append(column)

    data = []
    for position, row in enumerate(row_list, 1):
        if isinstance(row, Mapping):
            for column in required:
                if column not in row:
                    raise VTableIndexError(
                        f"第 {position} 行缺少索引必需列「{column}」；"
                        "缺失不能当作 NULL"
                    )
            data.append([row.get(column) for column in names])
        elif isinstance(row, (list, tuple)):
            if len(row) != len(names):
                raise VTableIndexError(
                    f"第 {position} 行有 {len(row)} 列，与 columns 的 "
                    f"{len(names)} 列不一致"
                )
            data.append(list(row))
        else:
            raise VTableIndexError(f"第 {position} 行既不是数组也不是对象")
    return names, data


def _required_columns(specs: Sequence[Mapping]) -> list[str]:
    required: list[str] = []
    for spec in specs:
        for column in spec["columns"]:
            if column not in required:
                required.append(column)
        if spec.get("hi") and spec["hi"] not in required:
            required.append(spec["hi"])
        for entry in spec.get("order_by") or ():
            if entry["column"] not in required:
                required.append(entry["column"])
    return required


def _normalise_build_spec(spec, position: int) -> dict:
    if not isinstance(spec, Mapping):
        raise VTableIndexError(f"第 {position} 个索引规格必须是对象")
    required = ("id", "role", "kind", "columns", "key", "mode", "strategy")
    for key in required:
        if key not in spec:
            raise VTableIndexError(f"第 {position} 个索引规格缺少 {key}")
    role = spec["role"]
    if role not in ("primary", "index"):
        raise VTableIndexError(f"索引「{spec['id']}」的 role 必须是 primary 或 index")
    kind = spec["kind"]
    if kind not in _INDEX_KINDS:
        raise VTableIndexError(f"索引「{spec['id']}」的 kind 必须是 hash 或 range")
    columns = list(spec["columns"])
    if not columns:
        raise VTableIndexError(f"索引「{spec['id']}」的 columns 不能为空")
    if role == "primary":
        if spec["id"] != PRIMARY_INDEX_ID:
            raise VTableIndexError("主键规格的 id 必须是 $primary")
        if kind != "hash" or spec["mode"] != "strict" or spec["strategy"] != "one":
            raise VTableIndexError("主键规格固定为 hash/strict/one")
    elif spec["id"] == PRIMARY_INDEX_ID:
        raise VTableIndexError("二级索引不能使用保留 id $primary")
    if kind == "range" and not isinstance(spec.get("hi"), str):
        raise VTableIndexError(f"range 索引「{spec['id']}」缺少 hi 列名")
    order_by = []
    for entry in spec.get("order_by") or ():
        if not isinstance(entry, Mapping) or "column" not in entry:
            raise VTableIndexError(f"索引「{spec['id']}」的 order_by 项不合法")
        direction = entry.get("direction")
        if direction not in _DIRECTIONS:
            raise VTableIndexError(
                f"索引「{spec['id']}」的 order_by 方向必须是 asc 或 desc"
            )
        order_by.append({"column": entry["column"], "direction": direction})
    return {
        "id": spec["id"],
        "role": role,
        "kind": kind,
        "columns": columns,
        "key": spec["key"],
        "hi": spec.get("hi"),
        "mode": spec["mode"],
        "strategy": spec["strategy"],
        "order_by": order_by,
        "types": dict(spec.get("types") or {}),
    }


class _Descending:
    """order_by 降序包装：只反转比较，不改变相等语义。"""

    __slots__ = ("value",)

    def __init__(self, value: object) -> None:
        self.value = value

    def __lt__(self, other: "_Descending") -> bool:
        return other.value < self.value

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Descending) and self.value == other.value


def _sort_atom(value: object, direction: str):
    if value is None:
        return (0, 0, 0)
    if isinstance(value, bool):
        atom = (1, 0, int(value))
    elif isinstance(value, int):
        atom = (1, 1, value)
    elif isinstance(value, float):
        atom = (1, 1, math.inf if math.isnan(value) else value)
    elif isinstance(value, Decimal):
        atom = (1, 1, float(value))
    elif isinstance(value, str):
        atom = (1, 2, value)
    elif isinstance(value, datetime.datetime):
        atom = (1, 3, value)
    elif isinstance(value, datetime.date):
        atom = (1, 3, value)
    else:
        raise VTableIndexError(f"order_by 遇到无法排序的键值类型 {type(value).__name__}")
    if direction == "desc":
        return (atom[0], atom[1], _Descending(atom[2]))
    return atom


def _sort_rows_for_first(data: list, get, first: Mapping) -> None:
    order_by = first["order_by"]

    def sort_key(row):
        return tuple(
            _sort_atom(get(row, entry["column"]), entry["direction"])
            for entry in order_by
        )

    try:
        data.sort(key=sort_key)
    except VTableIndexError as exc:
        raise VTableIndexError(
            f"first 索引「{first['id']}」排序失败：{exc}", index_id=first["id"]
        ) from exc
    except TypeError as exc:
        raise VTableIndexError(
            f"first 索引「{first['id']}」的 order_by 无法比较：{exc}",
            index_id=first["id"],
        ) from exc


def _type_failure(value: object, canonical: str | None) -> bool:
    if canonical is None:
        return False
    if canonical == "string":
        return not isinstance(value, str)
    if canonical == "int":
        return not isinstance(value, int) or isinstance(value, bool)
    if canonical == "float":
        return not isinstance(value, float)
    if canonical == "decimal":
        return not isinstance(value, Decimal)
    if canonical == "bool":
        return not isinstance(value, bool)
    if canonical == "date":
        return not isinstance(value, datetime.date) or isinstance(value, datetime.datetime)
    if canonical == "datetime":
        return not isinstance(value, datetime.datetime)
    return False


def _check_component(
    value: object,
    spec: Mapping,
    row_number: int,
    column: str,
    *,
    role_word: str = "索引",
) -> None:
    canonical = (spec.get("types") or {}).get(column)
    if _type_failure(value, canonical):
        raise VTableIndexError(
            f"{role_word}「{spec['id']}」第 {row_number} 行的列「{column}」"
            f"值不是声明的 {canonical} 类型",
            index_id=spec["id"],
        )


def _key_signature(values: Sequence[object]):
    if len(values) == 1:
        value = values[0]
        return (type(value), value)
    return tuple(values)


def _require_hashable(value: object, spec: Mapping, row_number: int) -> None:
    try:
        hash(value)
    except TypeError as exc:
        raise VTableIndexError(
            f"索引「{spec['id']}」第 {row_number} 行的键不可哈希，"
            "不能静默丢弃该行",
            index_id=spec["id"],
        ) from exc


def _validate_primary(spec: Mapping, data: Sequence, get) -> None:
    columns = spec["columns"]
    seen: dict[object, int] = {}
    for row_number, row in enumerate(data, 1):
        values = []
        for column in columns:
            value = get(row, column)
            if value is None:
                raise VTableIndexError(
                    f"主键「{PRIMARY_INDEX_ID}」第 {row_number} 行的列"
                    f"「{column}」为 NULL，主键不允许 NULL",
                    index_id=PRIMARY_INDEX_ID,
                )
            _check_component(value, spec, row_number, column, role_word="主键")
            values.append(value)
        signature = _key_signature(values)
        _require_hashable(signature, spec, row_number)
        previous = seen.get(signature)
        if previous is not None:
            raise VTableIndexError(
                f"主键「{PRIMARY_INDEX_ID}」键值重复（第 {previous} 行与第 "
                f"{row_number} 行），主键必须唯一",
                index_id=PRIMARY_INDEX_ID,
            )
        seen[signature] = row_number


def _validate_hash(spec: Mapping, data: Sequence, get) -> None:
    columns = spec["columns"]
    loose = spec["mode"] == "loose"
    strategy = spec["strategy"]
    seen: dict[object, int] = {}
    for row_number, row in enumerate(data, 1):
        values = [get(row, column) for column in columns]
        if any(value is None for value in values):
            # hash 二级索引：任一列 NULL 的行不进入索引，也不会被查询命中。
            continue
        if not loose:
            for column, value in zip(columns, values):
                _check_component(value, spec, row_number, column)
        if len(values) == 1:
            value = values[0]
            if loose:
                signature: object = str(value)
            else:
                signature = _key_signature(values)
                _require_hashable(signature, spec, row_number)
        else:
            if loose:
                signature = str(tuple(values))
            else:
                signature = tuple(values)
                _require_hashable(signature, spec, row_number)
        if strategy != "one":
            continue
        previous = seen.get(signature)
        if previous is not None:
            raise VTableIndexError(
                f"索引「{spec['id']}」键值重复（第 {previous} 行与第 "
                f"{row_number} 行），strategy=one 要求键唯一",
                index_id=spec["id"],
            )
        seen[signature] = row_number


def _require_finite(value: object, spec: Mapping, row_number: int, column: str) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise VTableIndexError(
            f"索引「{spec['id']}」第 {row_number} 行的 range 列「{column}」"
            "不是有限值",
            index_id=spec["id"],
        )
    if isinstance(value, Decimal) and not value.is_finite():
        raise VTableIndexError(
            f"索引「{spec['id']}」第 {row_number} 行的 range 列「{column}」"
            "不是有限值",
            index_id=spec["id"],
        )


def _validate_range(spec: Mapping, data: Sequence, get) -> None:
    lo_column = spec["columns"][0]
    hi_column = spec["hi"]
    intervals: list[tuple[object, object, int]] = []
    for row_number, row in enumerate(data, 1):
        lo = get(row, lo_column)
        hi = get(row, hi_column)
        if lo is None:
            raise VTableIndexError(
                f"索引「{spec['id']}」第 {row_number} 行的下界列"
                f"「{lo_column}」为 NULL，range 下界不允许 NULL",
                index_id=spec["id"],
            )
        _check_component(lo, spec, row_number, lo_column)
        _require_finite(lo, spec, row_number, lo_column)
        if hi is not None:
            _check_component(hi, spec, row_number, hi_column)
            _require_finite(hi, spec, row_number, hi_column)
            try:
                ordered = lo < hi
            except TypeError as exc:
                raise VTableIndexError(
                    f"索引「{spec['id']}」第 {row_number} 行的 range 上下界"
                    "无法比较",
                    index_id=spec["id"],
                ) from exc
            if not ordered:
                raise VTableIndexError(
                    f"索引「{spec['id']}」第 {row_number} 行的 range 下界"
                    "必须小于上界（半开区间不能为空）",
                    index_id=spec["id"],
                )
        intervals.append((lo, hi, row_number))

    if spec["strategy"] != "one":
        return
    try:
        intervals.sort(key=lambda item: item[0])
    except TypeError as exc:
        raise VTableIndexError(
            f"索引「{spec['id']}」的 range 下界无法排序", index_id=spec["id"]
        ) from exc
    previous: tuple[object, object, int] | None = None
    for lo, hi, row_number in intervals:
        if previous is not None:
            _, previous_hi, previous_row = previous
            if previous_hi is None or previous_hi > lo:
                raise VTableIndexError(
                    f"索引「{spec['id']}」的 range 区间重叠：第 {previous_row} 行"
                    f"与第 {row_number} 行（strategy=one 要求全域不重叠）",
                    index_id=spec["id"],
                )
        previous = (lo, hi, row_number)


def _build_error(spec: Mapping, exc: Exception) -> VTableIndexError:
    return VTableIndexError(
        f"索引「{spec['id']}」建索引失败：{exc}", index_id=spec["id"]
    )


def build_table(
    columns,
    rows,
    specs,
    *,
    keep_rows: bool = True,
    table: str | None = None,
    slot_offset: int = 0,
):
    """把二维结果 ``(columns, rows)`` 装成 ``dcg.Table`` 并按声明建索引。

    ``columns`` 为 ``None`` 时接受 dict 行；否则接受等宽数组行。返回
    ``(dcg.Table, prepared)``，``prepared`` 里每一项形如::

        {"slot": "s0", "table": "orders", "id": "by_shop", "role": "index",
         "kind": "hash", "key": "shop_id", "mode": "loose",
         "strategy": "all", "hi": None, "order_by": []}

    该 dict 可直接放进 :func:`dcg.prepare` 的 specs（多余键被 dcg 忽略）。
    存在索引时必须 ``keep_rows=True``：dcg 2.5.0 的索引查询依赖
    ``Table.rows`` 定位行。
    """
    specs_input = list(specs or [])
    normalised = [
        _normalise_build_spec(spec, position)
        for position, spec in enumerate(specs_input, 1)
    ]
    if normalised and not keep_rows:
        raise VTableIndexError(
            "存在索引时必须保留行（keep_rows=True），dcg 2.5.0 索引查询依赖行数据"
        )

    required = _required_columns(normalised)
    names, data = _as_data(columns, rows, required)
    if names is None:
        for row_number, row in enumerate(data, 1):
            for column in required:
                if column not in row:
                    raise VTableIndexError(
                        f"第 {row_number} 行缺少索引必需列「{column}」；"
                        "缺失不能当作 NULL"
                    )
        get = lambda row, column: row.get(column)  # noqa: E731
    else:
        missing = [column for column in required if column not in names]
        if missing:
            raise VTableIndexError("columns 缺少索引必需列：" + "、".join(missing))
        positions = {column: index for index, column in enumerate(names)}
        get = lambda row, column: row[positions[column]]  # noqa: E731

    firsts = [
        spec
        for spec in normalised
        if spec["kind"] == "hash" and spec["strategy"] == "first"
    ]
    if firsts:
        base = [(entry["column"], entry["direction"]) for entry in firsts[0]["order_by"]]
        for other in firsts[1:]:
            current = [
                (entry["column"], entry["direction"]) for entry in other["order_by"]
            ]
            if current != base:
                raise VTableIndexError(
                    "同一 Table 上的多个 first 索引必须使用完全相同的 order_by"
                )
        _sort_rows_for_first(data, get, firsts[0])

    table_object = (
        dcg.Table(data, keep_rows=keep_rows)
        if names is None
        else dcg.Table([names, data], keep_rows=keep_rows)
    )

    prepared: list[dict] = []
    for offset, spec in enumerate(normalised):
        if spec["role"] == "primary":
            _validate_primary(spec, data, get)
            try:
                index = table_object.index(spec["key"], "strict", "one")
            except (TypeError, ValueError) as exc:
                raise _build_error(spec, exc) from exc
        elif spec["kind"] == "hash":
            _validate_hash(spec, data, get)
            try:
                index = table_object.index(
                    spec["key"], spec["mode"], spec["strategy"]
                )
            except (TypeError, ValueError) as exc:
                raise _build_error(spec, exc) from exc
        else:
            _validate_range(spec, data, get)
            try:
                index = table_object.range(
                    spec["key"], spec["hi"], spec["mode"], spec["strategy"]
                )
            except (TypeError, ValueError) as exc:
                raise _build_error(spec, exc) from exc

        item = {
            "slot": f"s{slot_offset + offset}",
            "id": spec["id"],
            "role": spec["role"],
            "kind": spec["kind"],
            "key": spec["key"],
            "mode": spec["mode"],
            "strategy": spec["strategy"],
            "hi": spec["hi"],
            "order_by": [dict(entry) for entry in spec["order_by"]],
        }
        if table is not None:
            item["table"] = table
        prepared.append(item)
    return table_object, prepared


def build_result_table(result, specs, **kwargs):
    """从 DFC 二维结果 ``(columns, rows)`` 构造 Table。"""
    if not isinstance(result, (tuple, list)) or len(result) != 2:
        raise VTableIndexError(
            "二维结果必须是 (columns, rows)；JSON 根节点不能直接是行数组"
        )
    columns, rows = result
    return build_table(columns, rows, specs, **kwargs)


# ---------------------------------------------------------------------------
# 全模型 specs / 槽位
# ---------------------------------------------------------------------------


def model_specs(nodes) -> dict:
    """汇总全模型各 vtable 节点的索引声明与全局槽位。

    ``nodes`` 支持每个节点形如 ``{"name": ..., "fields": [...],
    "spec": {...}}``，也接受直接把 vtable 规格放在节点上（``{name,
    fields, pk_index}``）。返回::

        {"tables": {name: {"name", "key_specs", "specs"}},
         "specs": [平铺 specs，按模型顺序分配 s0/s1/...]}

    ``specs`` 可直接交给 :func:`dcg.prepare`；每个元素带 ``table`` 名。
    槽位按模型声明顺序全局递增，子表不能重置。
    """
    if isinstance(nodes, Mapping):
        nodes = nodes.get("vtables") or nodes.get("nodes") or []
    if isinstance(nodes, (str, bytes)) or not isinstance(nodes, Sequence):
        raise VTableIndexError("模型 vtable 节点必须是数组")
    tables: dict[str, dict] = {}
    flat: list[dict] = []
    slot = 0
    for position, node in enumerate(nodes, 1):
        if not isinstance(node, Mapping):
            raise VTableIndexError(f"第 {position} 个 vtable 节点必须是对象")
        name = node.get("name") or node.get("table") or node.get("id")
        if not isinstance(name, str) or not name:
            raise VTableIndexError(f"第 {position} 个 vtable 节点缺少 name")
        if name in tables:
            raise VTableIndexError(f"vtable 节点「{name}」重复")
        spec_source = node.get("spec")
        if not isinstance(spec_source, Mapping):
            spec_source = node
        fields = node.get("fields")
        if fields is None:
            fields = spec_source.get("fields")
        if fields is None:
            fields = spec_source.get("columns")

        local: list[dict] = []
        for spec in index_specs(spec_source, fields):
            item = {key: value for key, value in spec.items() if key != "types"}
            item["table"] = name
            item["slot"] = f"s{slot}"
            slot += 1
            local.append(item)
            flat.append(item)
        key_specs = {
            item["id"]: {
                key: value for key, value in item.items() if key not in ("table", "slot")
            }
            for item in local
        }
        tables[name] = {"name": name, "key_specs": key_specs, "specs": local}
    return {"tables": tables, "specs": flat}


def prepare_specs(nodes) -> list[dict]:
    """只取 :func:`model_specs` 的平铺 specs，交给 ``dcg.prepare``。"""
    return model_specs(nodes)["specs"]
