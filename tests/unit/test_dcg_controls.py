"""Pure, independent contracts for all 65 DCG call controls; no DB fixtures."""

from __future__ import annotations

import json

import pytest

from dfc.services.operator.dcg_catalog import CATALOG_BY_OP, IDENTITIES, REGISTRY_VERSION
from dfc.services.operator.dcg_controls import call_spec

# Independent expected ordered argument names/domains: do not derive these
# from catalog signatures or from the implementation's parameter table.
_EXPECTED = {
    "$abs": "number:N",
    "$append": "left:A|V right:A|V",
    "$average": "array:A<N>|N",
    "$base64decode": "string:S",
    "$base64encode": "string:S",
    "$boolean": "value:V",
    "$ceil": "number:N",
    "$clone": "value:O|A",
    "$contains": "container:S|A|O value:V",
    "$count": "value:A|V",
    "$decodeUrl": "string:S",
    "$decodeUrlComponent": "string:S",
    "$distinct": "value:A|V",
    "$each": "value:O|A function:F",
    "$encodeUrl": "string:S",
    "$encodeUrlComponent": "string:S",
    "$exists": "value:V",
    "$filter": "value:A|V function:F",
    "$floor": "number:N",
    "$formatBase": "number:N radix:N",
    "$formatInteger": "number:N picture:S",
    "$formatNumber": "number:N picture:S options:O",
    "$fromMillis": "milliseconds:N picture:S|null",
    # 2.5.0 新增高阶算子：`dcg/runtime.py:1977 _gb`，`dcg/codegen.py:88` 映射 2 参。
    "$groupby": "array:A|V function:F",
    "$indexOf": "string:S substring:V",
    "$join": "array:A|V separator:S|null",
    "$keys": "value:O|A",
    "$length": "value:S|A|O",
    # 上游 DCG 注册表是 `$lookup(left_key, right_table, right_key, column, mode, strategy, predicate)`
    # 3..7 参；DFC 合同按接口契约 `:999` 与 C.2.4.3 收紧为**恰 3 参**，第 4—6 参在编译期拒绝。
    "$lookup": "left_key:V right_table:S right_key:S|A<S>|null",
    "$lowercase": "string:S",
    "$map": "value:A|V function:F",
    "$match": "string:S pattern:regex limit:N",
    "$max": "array:A|V",
    "$merge": "value:A<O>|O",
    "$millis": "",
    "$min": "array:A|V",
    "$not": "value:V",
    "$now": "",
    "$number": "value:V",
    "$pad": "value:V width:N char:S",
    "$parseInteger": "string:S picture:S",
    "$power": "base:N exponent:N",
    "$random": "",
    "$reduce": "array:A function:F initial:V",
    "$replace": "string:S pattern:S replacement:V limit:N",
    "$reverse": "value:A|V",
    "$round": "number:N precision:N",
    "$shuffle": "value:A|iterable",
    "$sift": "object:O function:F",
    "$single": "value:A|V predicate:F",
    "$sort": "value:A|V comparator:F",
    "$split": "string:S separator:S|null limit:N",
    "$spread": "value:O|A|V",
    "$sqrt": "number:N",
    "$string": "value:V",
    "$substring": "string:S start:N length:N",
    "$substringAfter": "string:S search:S",
    "$substringBefore": "string:S search:S",
    "$sum": "array:A<N>|N",
    "$toMillis": "timestamp:S",
    "$trim": "string:S",
    "$type": "value:V",
    "$uppercase": "string:S",
    "$values": "object:O",
    "$zip": "arrays:A",
}
_DEFAULTS = {
    ("$formatBase", "radix"): 10,
    ("$pad", "char"): " ",
    ("$round", "precision"): 0,
}
_UNDEFINED = {
    ("$formatNumber", "options"), ("$fromMillis", "picture"), ("$match", "limit"),
    ("$reduce", "initial"), ("$replace", "limit"), ("$single", "predicate"),
    ("$sort", "comparator"), ("$split", "limit"), ("$substring", "length"),
}
_OPTION_VALUES = {
    ("$formatBase", "radix"): [2, 8, 10, 16, 36],
    ("$formatInteger", "picture"): ["0", "0000", "#,##0", "A", "a", "I", "i", "w", "W", "Ww"],
    ("$parseInteger", "picture"): ["0", "0000", "#,##0", "A", "a", "I", "i", "w", "W", "Ww"],
    ("$formatNumber", "picture"): ["0", "0.00", "#,##0", "#,##0.00", "0%", "0.00%"],
    ("$fromMillis", "picture"): ["[Y0001]-[M01]-[D01]", "[H01]:[m01]:[s01]", "[Y0001]-[M01]-[D01]T[H01]:[m01]:[s01]"],
    ("$join", "separator"): [",", ";", "|", " ", "\t", "\n", ""],
    ("$split", "separator"): [",", ";", "|", " ", "\t", "\n", ""],
    ("$pad", "char"): [" ", "0", "_", "-"],
    ("$round", "precision"): [-2, -1, 0, 1, 2, 3, 4, 6],
}
# `$lookup` 的 mode/strategy 已移出 DCG 函数合同（画布 lookup 的 configuration_spec 表达）。
_CLOSED: set[tuple[str, str]] = set()
_CALLBACKS = {
    "$each": ["value", "key"], "$filter": ["value", "index"], "$groupby": ["value", "index"],
    "$map": ["value", "index"],
    "$reduce": ["accumulator", "value"], "$sift": ["value", "key"],
    "$single": ["value", "index"], "$sort": ["left", "right"],
}


def test_exact_frozen_65_identities_and_registration_order():
    assert len(_EXPECTED) == len(IDENTITIES) == 65
    assert tuple(_EXPECTED) == IDENTITIES
    assert set(CATALOG_BY_OP) == set(_EXPECTED)


@pytest.mark.parametrize("op,expected", _EXPECTED.items())
def test_every_ordered_parameter_domain_default_arity_and_source(op, expected):
    spec = call_spec(op)
    parameters = spec["parameters"]
    assert [(p["name"], p["domain"]) for p in parameters] == [tuple(pair.split(":")) for pair in expected.split()]
    assert spec["callable"] == op
    assert spec["effective_engine"] == "dcg"
    required_count = 0
    for parameter in parameters:
        key = (op, parameter["name"])
        is_variadic = key == ("$zip", "arrays")
        required = key not in _DEFAULTS and key not in _UNDEFINED and not is_variadic
        assert parameter["required"] is required
        assert parameter["variadic"] is is_variadic
        required_count += required
        if key in _DEFAULTS:
            assert parameter["default"] == _DEFAULTS[key]
            assert type(parameter["default"]) is type(_DEFAULTS[key])
            assert "default_kind" not in parameter
        else:
            assert "default" not in parameter
            if key in _UNDEFINED:
                assert parameter["default_kind"] == "undefined"
            else:
                assert "default_kind" not in parameter
        assert "fieldtype" not in parameter
        assert parameter["domain"] != "any"
    assert spec["min_args"] == required_count
    assert spec["max_args"] == (None if op == "$zip" else len(parameters))
    source = spec["source"]
    assert source["registry_version"] == REGISTRY_VERSION
    assert source["runtime_sha256"] == "da6dc72099793e54f85394fdaf5eb7681ec8820a506cf58a8bc09c6bac706e23"
    assert len(source["implementation_sha256"]) == 64
    if op != "$lookup":
        assert source["implementation"] == CATALOG_BY_OP[op].implementation_qualname
        assert source["implementation_sha256"] == CATALOG_BY_OP[op].implementation_sha256
        assert source["path"] == "DCG/dcg/runtime.py"
    json.dumps(spec, allow_nan=False)


@pytest.mark.parametrize("op", _EXPECTED)
def test_all_controls_options_are_complete_typed_or_open_without_input_options(op):
    for parameter in call_spec(op)["parameters"]:
        key = (op, parameter["name"])
        if key not in _OPTION_VALUES:
            assert parameter["control"] == "input"
            assert "options" not in parameter
            continue
        assert parameter["control"] == ("select" if key in _CLOSED else "iselect")
        options = parameter["options"]
        assert [option["value"] for option in options] == _OPTION_VALUES[key]
        assert [type(option["value"]) for option in options] == [type(value) for value in _OPTION_VALUES[key]]
        assert len({(type(option["value"]), option["value"]) for option in options}) == len(options)
        for option in options:
            assert set(option) == {"label", "value"}
            assert type(option["label"]) is str and option["label"]
            assert type(option["value"]) in (str, int, float, bool, type(None))


@pytest.mark.parametrize("op", _EXPECTED)
def test_source_kinds_preserve_functions_regex_and_compiler_literals(op):
    for parameter in call_spec(op)["parameters"]:
        if parameter["domain"] == "F":
            assert parameter["source_kind"] == "function_literal"
            assert parameter["callback_arguments"] == _CALLBACKS[op]
        elif op == "$match" and parameter["name"] == "pattern":
            assert parameter["source_kind"] == "regex_literal"
            assert parameter["flags"] == ["i", "m", "s", "x"]
        elif op == "$lookup" and parameter["name"] != "left_key":
            expected = {
                "right_table": "string_literal", "right_key": "literal", "column": "literal",
                "mode": "string_literal", "strategy": "string_literal", "predicate": "expression_string_literal",
            }
            assert parameter["source_kind"] == expected[parameter["name"]]
        else:
            assert parameter["source_kind"] == "expression"


def test_lookup_public_compiler_source_not_obsolete_object_lookup_helper():
    spec = call_spec("$lookup")
    assert (spec["min_args"], spec["max_args"]) == (3, 3)
    assert spec["source"]["implementation"] == "dcg.codegen._Gen.lookup_plan"
    assert spec["source"]["implementation_sha256"] == "9ea5539d4f30cc6b11b565d46c855b21f7b9f1ead1cc899c31a236adf2a09190"
    assert spec["source"]["compiler_sha256"] == "49a95f2d372e90f2fabbedbc06fa95b6f261688aca68f9658b7259db0e4b7e5f"
    assert spec["source"]["source_path"] == "DCG/dcg/codegen.py"
    assert spec["source"]["lines"] == [2245, 2341]
    assert "inspect.getsource" in spec["source"]["implementation_hash_kind"]


def test_runtime_specific_contracts_not_dfc_exprfuncs_replacements():
    assert (call_spec("$replace")["min_args"], call_spec("$replace")["max_args"]) == (3, 4)
    assert call_spec("$join")["min_args"] == 2
    assert call_spec("$toMillis")["max_args"] == 1
    assert call_spec("$zip")["min_args"] == 0
    radix = call_spec("$formatBase")["parameters"][1]
    assert radix["control"] == "iselect" and radix["domain"] == "N"
    assert "truncated" in radix["constraints"]
    properties = call_spec("$formatNumber")["parameters"][2]["properties"]
    assert set(properties) == {
        "decimal-separator", "grouping-separator", "exponent-separator", "infinity", "minus-sign", "NaN",
        "percent", "per-mille", "zero-digit", "digit", "pattern-separator",
    }
    assert all(prop["domain"] == "S" for prop in properties.values())
    assert "options" not in call_spec("$type")["parameters"][0]
    for op, index in (("$join", 1), ("$split", 1)):
        options = call_spec(op)["parameters"][index]["options"]
        assert options[4]["label"] == "Tab"
        assert options[5]["label"] == "Newline"
        assert options[4]["value"] == chr(9)
        assert options[5]["value"] == chr(10)
        assert len(options[4]["value"]) == len(options[5]["value"]) == 1


@pytest.mark.parametrize("op", _EXPECTED)
def test_returned_specs_are_independent_deep_copies(op):
    original = call_spec(op)
    changed = call_spec(op)
    assert changed == original and changed is not original
    assert changed["source"] is not original["source"]
    assert changed["parameters"] is not original["parameters"]
    changed["source"]["runtime_sha256"] = "changed"
    for index, parameter in enumerate(changed["parameters"]):
        assert parameter is not original["parameters"][index]
        if "options" in parameter:
            parameter["options"][0]["label"] = "changed"
            parameter["options"].append({"label": "Added", "value": "added"})
        if "callback_arguments" in parameter:
            parameter["callback_arguments"].append("changed")
        if "properties" in parameter:
            parameter["properties"]["decimal-separator"]["domain"] = "changed"
        if "flags" in parameter:
            parameter["flags"].append("g")
        parameter["name"] = "changed"
    changed["parameters"].append({"name": "added"})
    assert call_spec(op) == original


@pytest.mark.parametrize("op", ["abs", "lookup", "$unknown", "", "map", "$position"])
def test_only_canonical_frozen_names_are_supported(op):
    with pytest.raises(KeyError):
        call_spec(op)
