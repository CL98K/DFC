"""Frozen call-argument controls for the DCG 2.5.0 engine.

Domains below are DCG expression-value domains, never platform field types.
Editors submit source to the expression compiler: a function or regex literal
is not a string value. Options contain typed literal values, not quoted source.
This module has no dependency on the adjacent DCG checkout or any database.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from .dcg_catalog import CATALOG_BY_OP, REGISTRY_VERSION, RUNTIME_SHA256

__all__ = ["call_spec"]

_UNSET = object()
_CODEGEN_SHA256 = "49a95f2d372e90f2fabbedbc06fa95b6f261688aca68f9658b7259db0e4b7e5f"


def _parameter(
    name: str,
    domain: str,
    *,
    required: bool = True,
    default: Any = _UNSET,
    default_kind: str | None = None,
    variadic: bool = False,
    source_kind: str = "expression",
    choices: tuple[tuple[str, Any], ...] | None = None,
    closed: bool = False,
    **details: Any,
) -> dict[str, Any]:
    parameter = {
        "name": name,
        "domain": domain,
        "required": required,
        "variadic": variadic,
        "control": "select" if closed else "iselect" if choices else "input",
        "source_kind": source_kind,
    }
    if default is not _UNSET:
        parameter["default"] = default
    if default_kind is not None:
        parameter["default_kind"] = default_kind
    if choices is not None:
        parameter["options"] = [{"label": label, "value": value} for label, value in choices]
    parameter.update(details)
    return parameter


def _undefined(name: str, domain: str, **details: Any) -> dict[str, Any]:
    return _parameter(name, domain, required=False, default_kind="undefined", **details)


def _function(name: str = "function", *, optional: bool = False, arguments: tuple[str, str]) -> dict[str, Any]:
    return _parameter(
        name,
        "F",
        required=not optional,
        default_kind="undefined" if optional else None,
        source_kind="function_literal",
        callback_arguments=list(arguments),
    )


_SEPARATORS = (("Comma", ","), ("Semicolon", ";"), ("Pipe", "|"), ("Space", " "),
               ("Tab", "\t"), ("Newline", "\n"), ("Empty", ""))
_INTEGER_PICTURES = tuple((value, value) for value in ("0", "0000", "#,##0", "A", "a", "I", "i", "w", "W", "Ww"))
_NUMBER_PICTURES = tuple((value, value) for value in ("0", "0.00", "#,##0", "#,##0.00", "0%", "0.00%"))
_DATE_PICTURES = tuple((value, value) for value in (
    "[Y0001]-[M01]-[D01]", "[H01]:[m01]:[s01]", "[Y0001]-[M01]-[D01]T[H01]:[m01]:[s01]",
))

# Ordered public parameters, transcribed from dcg.runtime helpers rather than
# DFC exprfuncs replacements. V permits expression values, not an "any" slot.
_PARAMETERS: dict[str, list[dict[str, Any]]] = {
    "$abs": [_parameter("number", "N")],
    "$append": [_parameter("left", "A|V"), _parameter("right", "A|V")],
    "$average": [_parameter("array", "A<N>|N")],
    "$base64decode": [_parameter("string", "S")],
    "$base64encode": [_parameter("string", "S")],
    "$boolean": [_parameter("value", "V")],
    "$ceil": [_parameter("number", "N")],
    "$clone": [_parameter("value", "O|A")],
    "$contains": [_parameter("container", "S|A|O"), _parameter("value", "V")],
    "$count": [_parameter("value", "A|V")],
    "$decodeUrl": [_parameter("string", "S")],
    "$decodeUrlComponent": [_parameter("string", "S")],
    "$distinct": [_parameter("value", "A|V")],
    "$each": [_parameter("value", "O|A"), _function(arguments=("value", "key"))],
    "$encodeUrl": [_parameter("string", "S")],
    "$encodeUrlComponent": [_parameter("string", "S")],
    "$exists": [_parameter("value", "V")],
    "$filter": [_parameter("value", "A|V"), _function(arguments=("value", "index"))],
    "$floor": [_parameter("number", "N")],
    "$formatBase": [
        _parameter("number", "N"),
        _parameter("radix", "N", required=False, default=10,
                   choices=tuple((str(value), value) for value in (2, 8, 10, 16, 36)),
                   constraints="int(radix) must be between 2 and 36; fractional numbers are truncated"),
    ],
    "$formatInteger": [_parameter("number", "N"), _parameter("picture", "S", choices=_INTEGER_PICTURES)],
    "$formatNumber": [
        _parameter("number", "N"), _parameter("picture", "S", choices=_NUMBER_PICTURES),
        _undefined("options", "O", properties={
            key: {"domain": "S", "constraints": "nonempty string"} for key in (
                "decimal-separator", "grouping-separator", "exponent-separator", "infinity",
                "minus-sign", "NaN", "percent", "per-mille", "zero-digit", "digit", "pattern-separator",
            )
        }),
    ],
    "$fromMillis": [_parameter("milliseconds", "N"), _undefined("picture", "S|null", choices=_DATE_PICTURES)],
    # 2.5.0 新增：`dcg/runtime.py` 的 `_gb`（`dcg/codegen.py` 映射 `"$groupby": ("_gb", 2)`）。
    "$groupby": [_parameter("array", "A|V"), _function(arguments=("value", "index"))],
    "$indexOf": [_parameter("string", "S"), _parameter("substring", "V")],
    "$join": [_parameter("array", "A|V"), _parameter("separator", "S|null", choices=_SEPARATORS)],
    "$keys": [_parameter("value", "O|A")],
    "$length": [_parameter("value", "S|A|O")],
    # lookup is compiler-special: runtime._lk is NOT the public callable.
    # 恰为 3 参（接口契约 :999）：column/mode/strategy/predicate 不再作为第 4—6 参
    # 暴露；它们属于画布 lookup 的 configuration_spec，按冻结执行器能力矩阵校验。
    "$lookup": [
        _parameter("left_key", "V"),
        _parameter("right_table", "S", source_kind="string_literal"),
        _parameter("right_key", "S|A<S>|null", source_kind="literal",
                   constraints="string literal, nonempty array of string literals, or null"),
    ],
    "$lowercase": [_parameter("string", "S")],
    "$map": [_parameter("value", "A|V"), _function(arguments=("value", "index"))],
    "$match": [
        _parameter("string", "S"),
        _parameter("pattern", "regex", source_kind="regex_literal", flags=["i", "m", "s", "x"]),
        _undefined("limit", "N", constraints="int(limit) must be positive; booleans are rejected"),
    ],
    "$max": [_parameter("array", "A|V")],
    "$merge": [_parameter("value", "A<O>|O")],
    "$millis": [],
    "$min": [_parameter("array", "A|V")],
    "$not": [_parameter("value", "V")],
    "$now": [],
    "$number": [_parameter("value", "V")],
    "$pad": [
        _parameter("value", "V"), _parameter("width", "N", constraints="int(width); negative widths pad on the left"),
        _parameter("char", "S", required=False, default=" ",
                   choices=(("Space", " "), ("Zero", "0"), ("Underscore", "_"), ("Hyphen", "-"))),
    ],
    "$parseInteger": [_parameter("string", "S"), _parameter("picture", "S", choices=_INTEGER_PICTURES)],
    "$power": [_parameter("base", "N"), _parameter("exponent", "N")],
    "$random": [],
    "$reduce": [
        _parameter("array", "A"), _function(arguments=("accumulator", "value")), _undefined("initial", "V"),
    ],
    "$replace": [
        _parameter("string", "S"), _parameter("pattern", "S"), _parameter("replacement", "V"),
        _undefined("limit", "N", constraints="numeric limits are truncated; omitted limit replaces all occurrences"),
    ],
    "$reverse": [_parameter("value", "A|V")],
    "$round": [
        _parameter("number", "N"),
        _parameter("precision", "N", required=False, default=0,
                   choices=tuple((str(value), value) for value in (-2, -1, 0, 1, 2, 3, 4, 6)),
                   constraints="int(precision); fractional precision is truncated"),
    ],
    "$shuffle": [_parameter("value", "A|iterable")],
    "$sift": [_parameter("object", "O"), _function(arguments=("value", "key"))],
    "$single": [_parameter("value", "A|V"), _function("predicate", optional=True, arguments=("value", "index"))],
    "$sort": [
        _parameter("value", "A|V"),
        _function("comparator", optional=True, arguments=("left", "right")),
    ],
    "$split": [
        _parameter("string", "S"), _parameter("separator", "S|null", choices=_SEPARATORS),
        _undefined("limit", "N", constraints="int(limit) must be nonnegative; booleans are rejected"),
    ],
    "$spread": [_parameter("value", "O|A|V")],
    "$sqrt": [_parameter("number", "N")],
    "$string": [_parameter("value", "V")],
    "$substring": [
        _parameter("string", "S"), _parameter("start", "N", constraints="int(start)"),
        _undefined("length", "N", constraints="int(length)"),
    ],
    "$substringAfter": [_parameter("string", "S"), _parameter("search", "S")],
    "$substringBefore": [_parameter("string", "S"), _parameter("search", "S")],
    "$sum": [_parameter("array", "A<N>|N")],
    "$toMillis": [_parameter("timestamp", "S")],
    "$trim": [_parameter("string", "S")],
    "$type": [_parameter("value", "V")],
    "$uppercase": [_parameter("string", "S")],
    "$values": [_parameter("object", "O")],
    "$zip": [_parameter("arrays", "A", required=False, variadic=True)],
}


def call_spec(op: str) -> dict[str, Any]:
    """Return an independently mutable call spec for a canonical frozen op.

    Unknown names (including bare aliases) raise KeyError. UNDEF/omission is
    represented by default_kind rather than a fabricated JSON null default.
    """
    parameters = _PARAMETERS[op]
    function = CATALOG_BY_OP[op]
    source = {
        "registry_version": REGISTRY_VERSION,
        "runtime_sha256": RUNTIME_SHA256,
        "implementation": function.implementation_qualname,
        "implementation_sha256": function.implementation_sha256,
        "path": "DCG/dcg/runtime.py",
    }
    if op == "$lookup":
        source.update({
            "implementation": "dcg.codegen._Gen.lookup_plan",
            "implementation_sha256": "9ea5539d4f30cc6b11b565d46c855b21f7b9f1ead1cc899c31a236adf2a09190",
            "implementation_hash_kind": "sha256(inspect.getsource().encode('utf-8'))",
            "compiler_sha256": _CODEGEN_SHA256,
            "path": "DCG/dcg/codegen.py",
            "source_path": "DCG/dcg/codegen.py",
            "lines": [2245, 2341],
        })
    return deepcopy({
        "callable": op,
        "effective_engine": "dcg",
        "source": source,
        "min_args": sum(parameter["required"] for parameter in parameters),
        "max_args": None if any(parameter["variadic"] for parameter in parameters) else len(parameters),
        "parameters": parameters,
    })
