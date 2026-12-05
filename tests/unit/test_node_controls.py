"""Pure metadata checks; no database or operator seeding."""
from __future__ import annotations

import pytest

from dfc.services.operator.node_controls import configuration_spec
from dfc.runtime.operators.builtin import AGG_FUNCS, CLEANSE_ACTIONS
from dfc.runtime.operators.types import parse_type

OPS = ("direct", "const", "expr", "lookup", "filter", "expand", "aggregate", "router", "clean")


def parameter(op, name):
    return next(item for item in configuration_spec(op)["parameters"] if item["name"] == name)


def values(op, name):
    return [item["value"] for item in parameter(op, name)["options"]]


@pytest.mark.parametrize("op", OPS)
def test_real_configuration_is_separate_from_function_calls(op):
    spec = configuration_spec(op)
    assert spec["scope"] == "canvas" and spec["callable"] is False
    assert spec["op"] == op and spec["parameters"]
    names = [item["name"] for item in spec["parameters"]]
    assert len(names) == len(set(names))
    for item in spec["parameters"]:
        assert item["source_kind"] == "canvas_configuration"
        assert item["control"] in {"input", "select", "iselect"}
        if item["control"] != "input":
            assert item["options"]
            assert all(set(option) == {"label", "value"} for option in item["options"])
        if item["domain"] == "platform_type":
            assert item["control"] == "iselect"
            for option in item["options"]:
                parse_type(option["value"])


def test_closed_sets_match_runtime():
    assert values("aggregate", "func") == list(AGG_FUNCS)
    assert values("clean", "actions[].action") == list(CLEANSE_ACTIONS)
    assert values("clean", "actions[].on_fail") == ["fail_step", "nullify", "drop_row"]
    assert values("lookup", "mode") == ["strict", "loose"]
    assert values("lookup", "strategy") == ["one", "first", "all"]
    assert values("expr", "optional") == [False, True]
    assert all(type(value) is bool for value in values("expr", "optional"))


def test_defaults_are_real_and_never_inferred_from_first_option():
    assert parameter("lookup", "mode")["default"] == "strict"
    assert parameter("lookup", "strategy")["default"] == "one"
    assert "default" not in parameter("aggregate", "func")
    assert parameter("const", "value")["required"] is True
    assert "default" not in parameter("const", "value")
    assert parameter("clean", "actions[].on_fail")["default_by"] == {
        "actions[].action": {"required": "fail_step", "otherwise": "nullify"}}


def test_conditional_arguments_and_deep_copy():
    assert parameter("lookup", "column")["forbidden_when"] == {"strategy": ["all"]}
    assert parameter("lookup", "type")["forbidden_when"] == {"strategy": ["all"]}
    label = parameter("router", "branches[].label")
    assert label["required"] is False
    assert label["required_unless"] == {"branches[].when": "else"}
    assert label["default_when"] == {"branches[].when": {"else": "else"}}
    original = configuration_spec("clean")
    original["parameters"][2]["options"].clear()
    assert values("clean", "actions[].action") == list(CLEANSE_ACTIONS)


@pytest.mark.parametrize("name", ["cleanse", "$lookup", "unknown", "Direct"])
def test_only_canonical_node_names(name):
    with pytest.raises(ValueError):
        configuration_spec(name)
