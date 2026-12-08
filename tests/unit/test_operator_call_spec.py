"""Pure frozen operator metadata tests. Never connect to a database."""
from __future__ import annotations

from contextlib import asynccontextmanager
from copy import deepcopy
import json

import pytest

from dfc.services.operator import dcg_catalog, dcg_controls
from dfc.services.operator import operator as svc


class FakeConnection:
    def __init__(self):
        self.statements = []
        self.retired = []
        self.versions = {}
        self.dcg_versions = {}

    async def fetch_all(self, sql, args=()):
        raise AssertionError("unexpected list query")

    async def fetch_one(self, sql, args=()):
        if "FROM dfc_dcg_function_version" in sql:
            return deepcopy(self.dcg_versions.get(args[0]))
        if "FROM dfc_operator_version" in sql:
            return deepcopy(self.versions.get(args[0]))
        raise AssertionError(sql)

    async def execute(self, sql, args=()):
        self.statements.append((sql, args))
        if sql.startswith("UPDATE dfc_operator SET deleted_at = now()"):
            # 旧库播种过的 9 个引擎原语只软删、不物理删：命中范围必须恰好是那 9 个
            # op，且限定在内置空间与「尚未软删」的行上。
            assert args[0] == svc.BUILTIN_WORKSPACE_ID, args
            assert set(args[1]) == {row[0] for row in svc.BUILTIN_OPERATORS}, args
            assert "AND deleted_at IS NULL" in sql
            self.retired.append((sql, args))
            return
        assert sql.startswith("INSERT INTO "), sql
        assert "ON CONFLICT DO NOTHING" in sql
        if sql.startswith("INSERT INTO dfc_operator_version"):
            keys = ("op", "form", "rows_effect", "params_json", "doc", "code",
                    "code_sha256", "input_schema", "output_schema", "io_schema_sha256")
            row = dict(zip(keys, args, strict=True))
            for key in ("params_json", "input_schema", "output_schema"):
                row[key] = json.loads(row[key])
            self.versions.setdefault(row["op"], row)
        elif sql.startswith("INSERT INTO dfc_dcg_function_version"):
            keys = ("op", "callable_name", "registry_version", "registry_sha256",
                    "implementation_qualname", "implementation_sha256", "signature_spec",
                    "semantic_spec", "environment_sha256")
            row = dict(zip(keys, args, strict=True))
            for key in ("signature_spec", "semantic_spec"):
                row[key] = json.loads(row[key])
            self.dcg_versions.setdefault(row["op"], row)

    @asynccontextmanager
    async def transaction(self):
        before = deepcopy((self.versions, self.dcg_versions))
        try:
            yield self
        except Exception:
            self.versions, self.dcg_versions = before
            raise


def frozen_row(op):
    code = svc._dcg_code(dcg_catalog.by_op(op))
    return {"code": code, "code_sha256": svc.sha256_hex(code)}


@pytest.mark.parametrize("entry", dcg_catalog.CATALOG, ids=lambda entry: entry.op)
def test_all_call_specs_are_frozen_in_code_params_and_signature(entry):
    expected = dcg_controls.call_spec(entry.op)
    assert json.loads(svc._dcg_code(entry))["call_spec"] == expected
    assert svc._dcg_params(entry)["call_spec"] == expected
    assert json.loads(svc._dcg_signature_spec(entry))["call_spec"] == expected
    assert expected["effective_engine"] == "dcg"
    assert (expected["min_args"], expected["max_args"]) == (entry.min_args, entry.max_args)
    assert expected["source"]["implementation"] == entry.implementation_qualname
    assert expected["source"]["implementation_sha256"] == entry.implementation_sha256
    assert svc._dcg_schemas() == ({"fields": []}, {"fields": []})
    assert svc._frozen_controls(entry.op, frozen_row(entry.op))["call_spec"] == expected


@pytest.mark.parametrize("row", svc.BUILTIN_OPERATORS, ids=lambda row: row[0])
def test_primitives_have_canvas_configuration_not_function_or_generic_fields(row):
    spec = svc._primitive_spec(row)
    assert spec["call_spec"] is None
    assert spec["configuration_spec"]["scope"] == "canvas"
    assert spec["configuration_spec"]["callable"] is False
    assert spec["configuration_spec"]["parameters"]
    assert spec["input_spec"] == spec["output_spec"] == {"fields": []}
    assert svc._builtin_schema(row[0], "input") == {"fields": []}
    code = json.dumps(spec)
    assert svc._frozen_controls(row[0], {"code": code, "code_sha256": svc.sha256_hex(code)}) == {
        "call_spec": None, "configuration_spec": spec["configuration_spec"],
    }


def test_engine_specific_arity_and_lookup_source():
    lookup = dcg_catalog.by_op("$lookup")
    assert (lookup.min_args, lookup.max_args) == (3, 3)  # 接口契约 `:999`：恰 3 参
    assert lookup.implementation_qualname == "dcg.codegen._Gen.lookup_plan"
    assert dcg_catalog.by_op("$replace").min_args == 3
    assert [p["name"] for p in dcg_controls.call_spec("$lookup")["parameters"]] == [
        "left_key",
        "right_table",
        "right_key",
    ]  # column/mode/strategy/predicate 不再出现在 DFC 的 `$lookup` 合同里


@pytest.mark.asyncio
async def test_seed_writes_new_source_only_and_is_idempotent(monkeypatch):
    conn = FakeConnection()

    async def count(*args):
        return len(conn.versions)

    monkeypatch.setattr(svc.workspace_scope, "value", count)
    assert await svc.ensure_builtin_operators(conn) == 65
    assert len(conn.dcg_versions) == 65
    assert set(conn.versions) == set(dcg_catalog.CATALOG_BY_OP), "只登记 65 个函数资产"
    assert conn.retired, "9 个旧原语行走软删语句，不物理删、不重建"
    inserts = [args[0] for sql, args in conn.statements
               if sql.startswith("INSERT INTO dfc_operator_version")]
    assert len(inserts) == 65 and set(inserts) == set(dcg_catalog.CATALOG_BY_OP)
    before = deepcopy((conn.versions, conn.dcg_versions))
    assert await svc.ensure_builtin_operators(conn) == 65
    assert (conn.versions, conn.dcg_versions) == before
    for op, row in conn.versions.items():
        spec = json.loads(row["code"])
        assert row["input_schema"] == row["output_schema"] == {"fields": []}
        assert row["params_json"]["call_spec"] == spec["call_spec"]
        assert row["code_sha256"] == svc.sha256_hex(row["code"])
        assert op.startswith("$"), op
        assert conn.dcg_versions[op]["signature_spec"]["call_spec"] == spec["call_spec"]


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["code", "params_json", "input_schema", "implementation_sha256"])
async def test_seed_drift_fails_closed_without_rewriting_history(target):
    conn = FakeConnection()
    await svc._seed_dcg_operators(conn)
    table = conn.dcg_versions if target == "implementation_sha256" else conn.versions
    table["$abs"][target] = "legacy source" if target != "input_schema" else {
        "fields": [{"name": "value", "type": "any"}],
    }
    before = deepcopy((conn.versions, conn.dcg_versions))
    with pytest.raises(svc.ApiError) as error:
        await svc._seed_dcg_operators(conn)
    assert error.value.err == "common.not_ready"
    assert (conn.versions, conn.dcg_versions) == before


def test_frozen_history_is_not_rebuilt_from_current_module(monkeypatch):
    row = frozen_row("$abs")
    expected = json.loads(row["code"])["call_spec"]
    expected["source"]["registry_version"] = "previous-frozen-release"
    spec = json.loads(row["code"])
    spec["call_spec"] = expected
    row["code"] = json.dumps(spec)
    row["code_sha256"] = svc.sha256_hex(row["code"])

    def forbid(*args):
        raise AssertionError("historical reads must not consult current call_spec")

    monkeypatch.setattr(dcg_controls, "call_spec", forbid)
    assert svc._frozen_controls("$abs", row)["call_spec"] == expected


@pytest.mark.parametrize("defect", ["missing_call", "digest", "engine", "source", "control"])
def test_bad_frozen_metadata_is_not_synthesized(defect):
    row = frozen_row("$abs")
    spec = json.loads(row["code"])
    if defect == "missing_call":
        del spec["call_spec"]
    elif defect == "engine":
        spec["call_spec"]["effective_engine"] = "dfc"
    elif defect == "source":
        del spec["call_spec"]["source"]
    elif defect == "control":
        spec["call_spec"]["parameters"][0]["control"] = "generic"
    row["code"] = json.dumps(spec)
    row["code_sha256"] = "wrong" if defect == "digest" else svc.sha256_hex(row["code"])
    with pytest.raises(svc.ApiError) as error:
        svc._frozen_controls("$abs", row)
    assert error.value.err == "common.not_ready"


@pytest.mark.asyncio
async def test_detail_uses_chosen_frozen_version(monkeypatch):
    op = "$abs"
    old = frozen_row(op)
    spec = json.loads(old["code"])
    spec["call_spec"]["source"]["registry_version"] = "frozen-v1"
    old.update(code=json.dumps(spec), version=1, status="published", form="value",
               rows_effect="one_to_one", doc="old", params_json={"call_spec": spec["call_spec"]},
               input_schema={"fields": []}, output_schema={"fields": []}, created_at=None)
    old["code_sha256"] = svc.sha256_hex(old["code"])
    latest = dict(old, version=2)
    head = {"op": op, "owner": None, "display_name": "Abs", "latest_version": 2,
            "deleted_at": None, "created_at": None, "workspace_id": svc.BUILTIN_WORKSPACE_ID,
            "category_id": "cls_dcg_numeric", "revision": 1}

    class DetailDB:
        async def fetch_one(self, sql, args=()):
            return head if "FROM dfc_operator WHERE" in sql else None

        async def fetch_all(self, sql, args=()):
            raise AssertionError(sql)

    async def visible(*args):
        return True

    async def versions(*args):
        return [latest, old]

    async def names(*args):
        return {}

    monkeypatch.setattr(svc, "_workspace_visible", visible)
    monkeypatch.setattr(svc, "_load_versions", versions)
    monkeypatch.setattr(svc.asset_category, "names_of", names)
    monkeypatch.setattr(dcg_controls, "call_spec", lambda *args: pytest.fail("current metadata read"))
    result = await svc.get_operator(DetailDB(), {"role": "super"}, op, version="v1")
    assert result["version"] == "v1"
    assert result["call_spec"] == spec["call_spec"]
    assert result["input_spec"] == result["output_spec"] == {"fields": []}
    assert "code" not in result


@pytest.mark.parametrize("base", ["input", "output", "expected_scalar"])
def test_only_canonical_request_keys_are_accepted(base):
    value = {"fields": []}
    assert svc._spec_payload({f"{base}_spec": value}, base) == (True, value)
    for body in ({f"{base}_schema": value}, {f"{base}_schema": value, f"{base}_spec": value}):
        with pytest.raises(svc.ApiError):
            svc._spec_payload(body, base)


@pytest.mark.parametrize("raw", [None, "{}", [], {}, {"fields": [{"name": "value", "type": "any"}]}])
def test_invalid_historical_schema_is_not_silently_empty(raw):
    with pytest.raises(svc.ApiError) as error:
        svc._schema_of(raw)
    assert error.value.err == "common.not_ready"


def test_only_canonical_jsonb_params_and_primitive_identity_are_accepted():
    assert svc._params_of({}) == {}
    for raw in (None, "{}", []):
        with pytest.raises(svc.ApiError):
            svc._params_of(raw)
    with pytest.raises(ValueError):
        svc._builtin_schema("cleanse", "input")


def assert_frozen_rejected(op, spec, reason):
    code = json.dumps(spec)
    with pytest.raises(svc.ApiError) as error:
        svc._frozen_controls(op, {"code": code, "code_sha256": svc.sha256_hex(code)})
    assert error.value.err == "common.not_ready"
    assert isinstance(error.value.__cause__, ValueError)
    assert str(error.value.__cause__) == reason


@pytest.mark.parametrize("flag", ["required", "variadic"])
@pytest.mark.parametrize("value", [None, 0, 1, "false", [], {}])
def test_frozen_parameter_flags_require_actual_booleans(flag, value):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0][flag] = value
    assert_frozen_rejected("$abs", spec, f"invalid {flag} flag")


@pytest.mark.parametrize("key", ["name", "domain", "source_kind"])
@pytest.mark.parametrize("value", [None, "", "   ", 7])
def test_frozen_parameters_require_nonempty_identity(key, value):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0][key] = value
    assert_frozen_rejected("$abs", spec, "missing parameter identity")


@pytest.mark.parametrize("canvas", [False, True])
def test_frozen_parameters_reject_duplicate_names(canvas):
    if canvas:
        op = "direct"
        spec = svc._primitive_spec(svc.BUILTIN_OPERATORS[0])
        parameters = spec["configuration_spec"]["parameters"]
    else:
        op = "$lookup"
        spec = json.loads(frozen_row(op)["code"])
        parameters = spec["call_spec"]["parameters"]
    parameters[1]["name"] = parameters[0]["name"]
    assert_frozen_rejected(op, spec, "duplicate parameter")


@pytest.mark.parametrize(("key", "value", "reason"), [
    ("min_args", True, "invalid minimum arity"),
    ("min_args", -1, "invalid minimum arity"),
    ("min_args", 1.0, "invalid minimum arity"),
    ("min_args", 0, "inconsistent minimum arity"),
    ("max_args", True, "invalid maximum arity"),
    ("max_args", 0, "invalid maximum arity"),
    ("max_args", 1.0, "invalid maximum arity"),
    ("max_args", 2, "inconsistent maximum arity"),
    ("max_args", None, "inconsistent maximum arity"),
])
def test_frozen_arity_is_strict_and_matches_parameters(key, value, reason):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"][key] = value
    assert_frozen_rejected("$abs", spec, reason)


@pytest.mark.parametrize("key", ["min_args", "max_args"])
def test_frozen_arity_requires_both_bounds(key):
    spec = json.loads(frozen_row("$abs")["code"])
    del spec["call_spec"][key]
    assert_frozen_rejected("$abs", spec, "invalid minimum arity")


@pytest.mark.parametrize("positions", [(0,), (0, 2)])
def test_frozen_variadic_must_be_unique_and_last(positions):
    spec = json.loads(frozen_row("$lookup")["code"])
    call = spec["call_spec"]
    call["max_args"] = None
    for index in positions:
        call["parameters"][index]["variadic"] = True
    assert_frozen_rejected("$lookup", spec, "invalid variadic position")


def test_frozen_variadic_rejects_finite_maximum():
    spec = json.loads(frozen_row("$zip")["code"])
    spec["call_spec"]["max_args"] = 1
    assert_frozen_rejected("$zip", spec, "inconsistent maximum arity")


@pytest.mark.parametrize("key", ["runtime_sha256", "implementation_sha256"])
@pytest.mark.parametrize("value", ["0" * 63, "0" * 65, "g" * 64, "A" * 64, " " * 64])
def test_frozen_source_digests_require_lowercase_sha256(key, value):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["source"][key] = value
    assert_frozen_rejected("$abs", spec, "invalid source digest")


def test_frozen_historical_source_digests_need_not_equal_current_catalog():
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["source"].update(runtime_sha256="a" * 64, implementation_sha256="b" * 64)
    code = json.dumps(spec)
    result = svc._frozen_controls("$abs", {"code": code, "code_sha256": svc.sha256_hex(code)})
    assert result["call_spec"]["source"] == spec["call_spec"]["source"]


@pytest.mark.parametrize(("key", "value", "reason"), [
    ("op", "const", "invalid canvas configuration"),
    ("scope", "function", "invalid canvas configuration"),
    ("callable", 0, "invalid canvas configuration"),
    ("parameters", [], "invalid parameters"),
])
def test_frozen_canvas_configuration_must_identify_its_own_node(key, value, reason):
    spec = svc._primitive_spec(svc.BUILTIN_OPERATORS[0])
    spec["configuration_spec"][key] = value
    assert_frozen_rejected("direct", spec, reason)


@pytest.mark.parametrize(("key", "value", "reason"), [
    ("source_kind", "expression", "invalid canvas source"),
    ("required", 1, "invalid required flag"),
])
def test_frozen_canvas_parameters_validate_source_and_strict_flags(key, value, reason):
    spec = svc._primitive_spec(svc.BUILTIN_OPERATORS[0])
    spec["configuration_spec"]["parameters"][0][key] = value
    assert_frozen_rejected("direct", spec, reason)


@pytest.mark.parametrize("control", ["select", "iselect"])
@pytest.mark.parametrize(("options", "reason"), [
    (None, "invalid options"),
    ({"label": "One", "value": 1}, "invalid options"),
    ([], "invalid options"),
    ([{"label": "One", "value": 1}] * 201, "invalid options"),
    ([1], "invalid option"),
    ([{"label": "One"}], "invalid option"),
    ([{"value": 1}], "invalid option"),
    ([{"label": "One", "value": 1, "extra": True}], "invalid option"),
    ([{"label": " ", "value": 1}], "invalid option label"),
    ([{"label": 1, "value": 1}], "invalid option label"),
    ([{"label": "x" * 129, "value": 1}], "invalid option label"),
    ([{"label": "Object", "value": {}}], "invalid option value"),
    ([{"label": "Array", "value": []}], "invalid option value"),
    ([{"label": "NaN", "value": float("nan")}], "non-finite option value"),
    ([{"label": "Infinity", "value": float("inf")}], "non-finite option value"),
    ([{"label": "Negative infinity", "value": float("-inf")}], "non-finite option value"),
])
def test_frozen_options_reject_noncanonical_shapes_and_nonfinite_numbers(control, options, reason):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0].update(control=control, options=options)
    assert_frozen_rejected("$abs", spec, reason)


@pytest.mark.parametrize("control", ["select", "iselect"])
def test_frozen_choice_controls_require_explicit_options(control):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0]["control"] = control
    assert_frozen_rejected("$abs", spec, "invalid options")


def test_frozen_input_control_cannot_have_options():
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0]["options"] = []
    assert_frozen_rejected("$abs", spec, "input cannot have options")


@pytest.mark.parametrize("default_kind", [None, "", " ", 1])
def test_frozen_default_kind_requires_nonempty_string(default_kind):
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0]["default_kind"] = default_kind
    assert_frozen_rejected("$abs", spec, "invalid default kind")


def test_frozen_default_and_default_kind_are_mutually_exclusive():
    spec = json.loads(frozen_row("$abs")["code"])
    spec["call_spec"]["parameters"][0].update(default=None, default_kind="undefined")
    assert_frozen_rejected("$abs", spec, "invalid default kind")
