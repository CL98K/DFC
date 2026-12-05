"""Canvas-node configuration controls, distinct from DCG function arguments."""

from __future__ import annotations

from copy import deepcopy
from typing import Any


def _input(name: str, domain: str, *, required: bool = True, **extra: Any) -> dict[str, Any]:
    return {"name": name, "domain": domain, "required": required,
            "source_kind": "canvas_configuration", "control": "input", **extra}


def _select(name: str, values: tuple[Any, ...], *, required: bool = True,
            **extra: Any) -> dict[str, Any]:
    return {**_input(name, "enum", required=required), "control": "select",
            "options": [{"label": str(value).lower() if isinstance(value, bool) else str(value),
                         "value": value} for value in values], **extra}


def _type(name: str = "type", **extra: Any) -> dict[str, Any]:
    suggestions = ("int", "float", "decimal(18,2)", "string(256)", "bool", "date", "datetime")
    return {**_input(name, "platform_type", **extra), "control": "iselect",
            "options": [{"label": value, "value": value} for value in suggestions]}

_TO = _input("to", "new_field_name")
_FAIL = _select("on_fail", ("fail_step",), required=False, default="fail_step")
_BOOL = (False, True)

_PARAMETERS = {
    "direct": [_input("from", "field_name"), _TO, _FAIL],
    "const": [_TO, _type(), _input("value", "declared_type_value", allows_null=True), _FAIL],
    "expr": [_TO, _type(), _input("expr", "expression"),
             _select("optional", _BOOL, required=False, default=False),
             _input("default", "declared_type_value", required=False, default=None,
                    allows_null=True), _FAIL],
    "lookup": [_input("base", "frozen_resource_binding"), _input("table", "resource_table"),
               _input("key", "field_name_or_field_name_array"), _TO,
               _select("mode", ("strict", "loose"), required=False, default="strict"),
               _select("strategy", ("one", "first", "all"), required=False, default="one"),
               _input("column", "resource_column", required=False,
                      required_when={"strategy": ["one", "first"]},
                      forbidden_when={"strategy": ["all"]}),
               _type(required=False, required_when={"strategy": ["one", "first"]},
                     forbidden_when={"strategy": ["all"]}),
               _select("optional", _BOOL, required=False, default=False), _FAIL],
    "filter": [_input("expr", "expression"), _FAIL],
    "expand": [_input("field", "field_name"), _type("element_type"), _FAIL],
    "aggregate": [_select("func", ("count", "sum", "min", "max", "avg")), _TO, _type(),
                  _input("field", "field_name", required=False,
                         required_when={"func": ["sum", "min", "max", "avg"]}), _FAIL],
    "router": [_input("field", "field_name"), _input("branches", "nonempty_branch_array"),
               _input("branches[].when", "expression_or_else"),
               _input("branches[].label", "branch_label", required=False,
                      required_unless={"branches[].when": "else"},
                      default_when={"branches[].when": {"else": "else"}}),
               _input("branches[].map", "field_expression_object", required=False, default={}),
               _input("branches[].rows", "nonnegative_integer", required=False), _FAIL],
    "clean": [_input("field", "field_name"), _input("actions", "nonempty_action_array"),
              _select("actions[].action", ("trim", "to_type", "required", "enum", "range")),
              _select("actions[].on_fail", ("fail_step", "nullify", "drop_row"), required=False,
                      default_by={"actions[].action": {"required": "fail_step", "otherwise": "nullify"}}),
              _type("actions[].type", required=False,
                    required_when={"actions[].action": ["to_type"]}),
              _input("actions[].values", "declared_type_value_array", required=False,
                     required_when={"actions[].action": ["enum"]}),
              _input("actions[].min", "number", required=False),
              _input("actions[].max", "number", required=False)],
}


def configuration_spec(op: str) -> dict[str, Any]:
    """Return fresh metadata for one canonical node; aliases are not accepted.

    ``domain`` describes configuration semantics, not a platform field type.
    Conditional requirements do not replace the node compiler's validation.
    """
    if op not in _PARAMETERS:
        raise ValueError(f"unknown canonical canvas node: {op!r}")
    return {"scope": "canvas", "callable": False, "op": op,
            "parameters": deepcopy(_PARAMETERS[op])}
