"""D2（`接口契约.md:1266` / `数织云DFC架构设计.md:1108`）lookup 冻结绑定的回归测试。

覆盖顺序：八键/九键形状 → 资源节点识别（三种 `kind` 携带形态）→ 发布期 `collect`
（真实摘要对账、别名歧义、索引未物化）→ 包清单 round-trip 与 `package_id` 换绑 →
release 快照 `resources` 派生 → gate 快照校验 → `lookup_pins` 四键投影。
"""

from __future__ import annotations

import json
import types

import pytest

from dfc.build import compiler, lookup_bindings as lb
from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.runtime.operators.bridge import (
    FROZEN_FORMAT,
    FrozenError,
    FrozenPackage,
    package_from_json,
)
from dfc.runtime.operators.types import Field, Schema, parse_type

D1 = "1" * 64
D2 = "2" * 64
D3 = "3" * 64


# ---- 夹具 -----------------------------------------------------------------


def _binding(**over) -> dict[str, str]:
    item = {
        "node_id": "res_user",
        "resource_id": "res_1",
        "resource_version_id": "rv_1",
        "base": "res_user",
        "table": "dim_user",
        "sha256": D1,
        "schema_sha256": D2,
        "index_spec_sha256": D3,
    }
    item.update(over)
    return item


def _resource_item(**over) -> dict[str, str]:
    item = {"step_id": "step.t1", **_binding()}
    item.update(over)
    return item


def _schema(fields: list[Field]) -> dict:
    return Schema(fields).to_json()


def _frozen_package_json(**over) -> dict:
    data = {
        "format": FROZEN_FORMAT,
        "model_id": "mdl_1",
        "target_version": "v3",
        "fingerprints": {
            "fp_source": "a" * 64,
            "fp_package": "b" * 64,
            "fp_env": "c" * 64,
        },
        "steps": {
            "step.load": {
                "node_id": "node.load",
                "node_type": "source",
                "operators": [{"op": "direct", "from": "id", "to": "uid"}],
                "input_schema": _schema([Field("id", parse_type("int"))]),
                "output_schema": _schema([Field("uid", parse_type("int"))]),
            }
        },
    }
    data.update(over)
    return data


class _Contract:
    def __init__(self, binding_id: str, columns: list[str]) -> None:
        self.binding_id = binding_id
        self.columns = columns
        self.spec_sha256 = jsonx.canonical_digest(
            {"binding_id": binding_id, "columns": columns, "unique": True}
        )


class _Version:
    def __init__(self, *, digest: str, schema_digest: str, contracts: list[_Contract]) -> None:
        self.digest = digest
        self.schema_digest = schema_digest
        self.index_contracts = tuple(contracts)


def _lookup_node() -> dict:
    return {
        "id": "step.t1",
        "type": "transform",
        "spec": {
            "operator_ref": {"op": "lookup"},
            "param_values": {"base": "res_user", "table": "dim_user", "key": "id"},
        },
    }


def _resource_node(**over) -> dict:
    spec = {
        "resource_id": "res_1",
        "resource_version_id": "rv_1",
        "alias": "dim_user",
        "sha256": D1,
    }
    spec.update(over.pop("spec", {}))
    node = {"id": "res_user", "type": "resource", "spec": spec}
    node.update(over)
    return node


# ---- 八键/九键形状 ---------------------------------------------------------


def test_binding_problem_accepts_canonical() -> None:
    assert lb.binding_problem([_binding()]) is None
    assert lb.binding_problem([]) is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda item: item.update(bogus="x"),
        lambda item: item.pop("sha256"),
        lambda item: item.update(base="other"),
        lambda item: item.update(sha256="p"),
        lambda item: item.update(table=""),
    ],
)
def test_binding_problem_rejects_bad_shapes(mutate) -> None:
    item = _binding()
    mutate(item)
    assert lb.binding_problem([item]) is not None


def test_binding_problem_rejects_duplicate_identity() -> None:
    assert "重复" in (lb.binding_problem([_binding(), _binding()]) or "")


def test_resource_problem_requires_order_and_keys() -> None:
    ok = [_resource_item()]
    assert lb.resource_problem(ok) is None
    assert "排序" in (lb.resource_problem([_resource_item(), _resource_item(step_id="step.b")]) or "")
    assert "未知键" in (lb.resource_problem([{**_resource_item(), "x": "1"}]) or "")
    assert "重复" in (lb.resource_problem([_resource_item(), _resource_item()]) or "")


# ---- 资源节点识别 ---------------------------------------------------------


def test_node_kind_accepts_publish_canvas_type() -> None:
    nodes = [_resource_node(), _lookup_node()]
    found = lb._resource_nodes(nodes)
    assert [item["node_id"] for item in found] == ["res_user"]
    assert found[0]["alias"] == "dim_user"


def test_alias_missing_or_duplicated_is_rejected() -> None:
    with pytest.raises(ApiError) as missing:
        lb._resource_nodes([_resource_node(spec={"alias": ""})])
    assert "alias" in missing.value.message

    with pytest.raises(ApiError) as dup:
        lb._resource_nodes(
            [
                _resource_node(),
                _resource_node(id="res_user2", spec={"alias": "dim_user"}),
            ]
        )
    assert "别名" in dup.value.message


# ---- 发布期 collect --------------------------------------------------------


def _demand(**over) -> dict:
    item = {
        "resource_id": "res_1",
        "resource_version_id": "rv_1",
        "node_id": "res_user",
        "table": "dim_user",
        "binding_id": "res_user.dim_user.id",
        "columns": ["id"],
    }
    item.update(over)
    return item


def test_collect_builds_eight_key_binding(monkeypatch) -> None:
    contract = _Contract("res_user.dim_user.id", ["id"])
    version = _Version(digest=D1, schema_digest=D2, contracts=[contract])

    async def fake_materialize(conn, resource_id, *, version_id, keep, index_specs):
        assert (resource_id, version_id) == ("res_1", "rv_1")
        assert keep is True
        assert index_specs == [
            {"binding_id": "res_user.dim_user.id", "columns": ["id"], "unique": True}
        ]
        return version

    monkeypatch.setattr(
        "dfc.runtime.resources.store.materialize_version", fake_materialize
    )
    monkeypatch.setattr(
        "dfc.services.resource.lookup.lookup_index_demands", lambda nodes: [_demand()]
    )

    bindings = __import__("asyncio").run(lb.collect(object(), [_resource_node(), _lookup_node()]))

    assert bindings == [
        {
            "node_id": "res_user",
            "resource_id": "res_1",
            "resource_version_id": "rv_1",
            "base": "res_user",
            "table": "dim_user",
            "sha256": D1,
            "schema_sha256": D2,
            "index_spec_sha256": lb.index_specs_digest([contract]),
        }
    ]
    assert lb.binding_problem(bindings) is None


def test_collect_rejects_summary_mismatch(monkeypatch) -> None:
    contract = _Contract("res_user.dim_user.id", ["id"])
    version = _Version(digest="f" * 64, schema_digest=D2, contracts=[contract])

    async def fake_materialize(conn, resource_id, *, version_id, keep, index_specs):
        return version

    monkeypatch.setattr("dfc.runtime.resources.store.materialize_version", fake_materialize)
    monkeypatch.setattr(
        "dfc.services.resource.lookup.lookup_index_demands", lambda nodes: [_demand()]
    )

    with pytest.raises(ApiError) as excinfo:
        __import__("asyncio").run(lb.collect(object(), [_resource_node(), _lookup_node()]))
    assert "摘要" in excinfo.value.message


def test_collect_rejects_missing_index(monkeypatch) -> None:
    version = _Version(digest=D1, schema_digest=D2, contracts=[])

    async def fake_materialize(conn, resource_id, *, version_id, keep, index_specs):
        return version

    monkeypatch.setattr("dfc.runtime.resources.store.materialize_version", fake_materialize)
    monkeypatch.setattr(
        "dfc.services.resource.lookup.lookup_index_demands", lambda nodes: [_demand()]
    )

    with pytest.raises(ApiError) as excinfo:
        __import__("asyncio").run(lb.collect(object(), [_resource_node(), _lookup_node()]))
    assert "索引" in excinfo.value.message


# ---- 包清单 round-trip 与 package_id --------------------------------------


def test_frozen_package_roundtrip_keeps_bindings() -> None:
    package = package_from_json(_frozen_package_json(lookup_bindings=[_binding()]))
    assert package.lookup_bindings == [_binding()]

    again = package_from_json(json.loads(json.dumps(package.to_json())))
    assert again.lookup_bindings == [_binding()]


def test_frozen_package_rejects_bad_bindings() -> None:
    with pytest.raises(FrozenError) as excinfo:
        package_from_json(_frozen_package_json(lookup_bindings=[_binding(base="other")]))
    assert excinfo.value.kind == "artifact_broken"
    assert "lookup_bindings" in str(excinfo.value)

    package = package_from_json(_frozen_package_json())
    assert package.lookup_bindings == []


def test_package_id_changes_when_binding_changes() -> None:
    step = types.SimpleNamespace(step_id="step.load", to_json=lambda: {"step_id": "step.load"})
    common = dict(
        model_id="mdl_1",
        version="v3",
        steps=[step],
        fingerprints={"fp_source": "a" * 64, "fp_package": "b" * 64, "fp_env": "c" * 64},
        io_contract={},
        chunk_contract={},
    )
    bare = compiler.package_id(**common)
    bound = compiler.package_id(**common, lookup_bindings=[_binding()])
    rebound = compiler.package_id(**common, lookup_bindings=[_binding(sha256="e" * 64)])

    assert bare != bound != rebound != bare


def test_frozen_package_to_json_always_has_bindings_key() -> None:
    package = FrozenPackage(
        model_id="mdl_1",
        target_version="v1",
        fingerprints={"fp_source": "a" * 64, "fp_package": "b" * 64, "fp_env": "c" * 64},
        steps={},
    )
    assert package.to_json()["lookup_bindings"] == []


# ---- release / gate / plan 投影 -------------------------------------------


def test_release_lookup_resources_adds_step_id() -> None:
    from dfc.services.release.release import _lookup_resources

    package = {"manifest_json": json.dumps({"lookup_bindings": [_binding()]})}
    items = _lookup_resources("step.t1", package)
    assert items == [{"step_id": "step.t1", **_binding()}]
    assert lb.resource_problem(items) is None

    assert _lookup_resources("step.t1", {"manifest_json": None}) == []
    assert _lookup_resources("step.t1", {"manifest_json": "{}"}) == []

    for broken in ('{"lookup_bindings": "x"}', '{"lookup_bindings": [1]}', "{"):
        with pytest.raises(ApiError) as excinfo:
            _lookup_resources("step.t1", {"manifest_json": broken})
        assert excinfo.value.err == "flow.invalid_release"


def test_gate_snapshot_resources_validates() -> None:
    from dfc.services.publication.gate import _snapshot_resources

    assert _snapshot_resources({"resources": []}) == []
    assert _snapshot_resources({"resources": [_resource_item()]}) == [_resource_item()]
    assert _snapshot_resources({}) == []

    with pytest.raises(ApiError) as excinfo:
        _snapshot_resources({"resources": [_resource_item(), _resource_item(step_id="step.b")]})
    assert excinfo.value.err == "flow.restore_unavailable"
    assert "resources" in excinfo.value.message


def test_resources_for_step_projects_four_keys() -> None:
    others = _resource_item(step_id="step.t2", node_id="res_other", base="res_other", table="dim_other")
    pins = lb.resources_for_step([_resource_item(), others], "step.t1")

    assert pins == {
        "res_user": {
            "version_id": "rv_1",
            "resource_id": "res_1",
            "base": "res_user",
            "table": "dim_user",
        }
    }
    assert lb.resources_for_step([_resource_item(), others], "step.empty") == {}

    with pytest.raises(ApiError):
        lb.resources_for_step([_resource_item(), _resource_item()], "step.t1")
