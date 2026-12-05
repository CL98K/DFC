# -*- coding: utf-8 -*-
"""`dfc.build` 单测（§4.13 三指纹算法 / §4.14 构建五步）。

纯函数，不连库：编译与指纹必须在「不碰任何外部系统」的前提下可判定，
否则发布接口就会把数据库抖动翻译成「模型有问题」。
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from dfc.build import intent as I
from dfc.build.compiler import (
    CompileError,
    compile_snapshot,
    fingerprint_package,
    parse_snapshot,
)
from dfc.runtime.operators.bridge import build_chain, load_package

# 一层虚拟表的标准字段集：int / decimal / string 三种类型覆盖兼容矩阵的常见路径。
FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
    {"name": "name", "type": "string(32)"},
]
FILTER = {"op": "filter", "expr": "$.amount > 10"}


def _node(node_id: str, node_type: str, spec: dict | None = None, **extra) -> dict:
    node = {"node_id": node_id, "node_type": node_type, "spec": spec or {}}
    node.update(extra)
    return node


def _model(
    *,
    fields: list[dict] | None = None,
    op: dict | None = None,
    out_fields: tuple[str, ...] = ("id", "amount"),
    v2_fields: list[dict] | None = None,
    reverse: bool = False,
    prefix: int = 0,
) -> dict:
    """造一张最小画布：start → v1 →(算子)→ v2 →(output 出口) 。

    `prefix` 只用来打乱一下同类节点的构造顺序，验证指纹与「谁先写进 JSON」无关。
    """
    fields = FIELDS if fields is None else fields
    nodes = [
        _node(f"n_start{prefix}", "start"),
        _node(f"v1{prefix}", "vtable", {"fields": fields}),
        _node(f"n_op{prefix}", "operator", op or FILTER),
        _node(f"v2{prefix}", "vtable", {"fields": v2_fields if v2_fields is not None else fields}),
        _node(f"n_out{prefix}", "output", {"fields": list(out_fields)}),
    ]
    n = prefix
    edges = [
        {"edge_id": f"e1{n}", "from_node": f"n_start{n}", "to_node": f"v1{n}"},
        {"edge_id": f"e2{n}", "from_node": f"v1{n}", "to_node": f"n_op{n}"},
        {"edge_id": f"e3{n}", "from_node": f"n_op{n}", "to_node": f"v2{n}"},
        {"edge_id": f"e4{n}", "from_node": f"v2{n}", "to_node": f"n_out{n}"},
    ]
    if reverse:
        nodes = nodes[::-1]
        edges = edges[::-1]
    return {"model_id": "m1", "nodes": nodes, "edges": edges}


def _compile(model: dict, **kwargs):
    snapshot = parse_snapshot(model, model_id=model.get("model_id", "m1"))
    return compile_snapshot(snapshot, target_version=kwargs.pop("target_version", "v1"), **kwargs)


# ---- 编译产物形状 -------------------------------------------------------
def test_compile_yields_three_fingerprints_and_steps():
    compiled = _compile(_model())
    fp = compiled.fingerprints
    assert set(fp) == {"fp_source", "fp_package", "fp_env"}
    for name, value in fp.items():
        assert isinstance(value, str) and len(value) == 64, name
    assert compiled.package_id.startswith("pkg_")
    # step 身份沿用节点 id，执行侧 dfc_exec_step.step_id 直接用这个值
    assert [step.step_id for step in compiled.steps] == ["n_op0", "n_out0"]
    assert [spec["op"] for spec in compiled.package.steps["n_op0"].operators] == ["filter"]
    # schema 出口节点单独成一个 step：它的入边是 v2，产物是裁剪后的出口结构
    assert [spec["op"] for spec in compiled.package.steps["n_out0"].operators] == ["select"]
    assert compiled.chunk_contract["eof_independent_per_edge"] is True


def test_compile_embeds_frozen_package_readable_by_bridge():
    compiled = _compile(_model())
    package = load_package(compiled.to_json())
    filter_chain = build_chain(package, "n_op0")
    # 源端 decimal 列经 psycopg 出来是 Decimal，这里照实模拟，避免拿 str 当数值用
    rows = [
        {"id": 1, "amount": Decimal("5.00"), "name": "a"},
        {"id": 2, "amount": Decimal("50.00"), "name": "b"},
    ]
    filtered = filter_chain.run([dict(row) for row in rows])
    assert [row["id"] for row in filtered] == [2]
    tail_chain = build_chain(package, "n_out0")
    out = tail_chain.run(filtered)
    assert set(out[0]) == {"id", "amount"}, "链尾 select 应按出口节点字段裁剪"


def test_write_creates_manifest_and_schema_files(tmp_path):
    compiled = _compile(_model())
    written = compiled.write(tmp_path)
    assert written, "write() 应返回落盘文件清单"
    for path in written:
        assert Path(path).is_file(), path
    # manifest 落在根上，schema 子目录放各 step 的虚拟表定义
    manifest = json.loads((tmp_path / "manifest.json").read_text("utf-8"))
    assert manifest["fingerprints"]["fp_package"] == compiled.fingerprints["fp_package"]
    assert manifest["package_id"] == compiled.package_id
    assert any(p.name.endswith(".json") for p in (tmp_path / "schema").iterdir())


# ---- 指纹稳定性（§4.13） -----------------------------------------------
def test_fingerprints_stable_when_node_and_field_order_change():
    base = _compile(_model())
    shuffled = _compile(_model(reverse=True))
    assert shuffled.fingerprints == base.fingerprints
    assert shuffled.package_id == base.package_id

    reordered_fields = [FIELDS[2], FIELDS[0], FIELDS[1]]
    other = _compile(_model(fields=reordered_fields))
    # 字段顺序改变的是「语义」而不是「布局」：schema 参与 fp_source，所以必须变
    assert other.fingerprints["fp_source"] != base.fingerprints["fp_source"]


def test_display_attributes_do_not_move_fingerprints():
    plain = _compile(_model())
    noisy = _model()
    for node in noisy["nodes"]:
        node.update({"title": "标题", "sub": "备注", "x": 12.5, "y": 33.0, "note": "说明"})
    decorated = _compile(noisy)
    assert decorated.fingerprints == plain.fingerprints
    assert decorated.package_id == plain.package_id


def test_operator_change_moves_package_fingerprint():
    base = _compile(_model())
    changed = _compile(_model(op={"op": "filter", "expr": "$.amount > 1000"}))
    assert changed.fingerprints["fp_source"] != base.fingerprints["fp_source"]
    assert changed.fingerprints["fp_package"] != base.fingerprints["fp_package"]
    assert changed.fingerprints["fp_env"] == base.fingerprints["fp_env"]


def test_env_change_moves_only_env_fingerprint():
    base = _compile(_model())
    other = _compile(_model(), env_extra={"pg_version": "17"})
    assert other.fingerprints["fp_env"] != base.fingerprints["fp_env"]
    assert other.fingerprints["fp_source"] == base.fingerprints["fp_source"]
    # package_id 不含 fp_env：换 Python/依赖版本不该让同一个包换名（否则血缘断）
    assert other.package_id == base.package_id


def test_package_fingerprint_has_no_path_content_separator_collision():
    one = fingerprint_package({"a": b"bc"})
    two = fingerprint_package({"ab": b"c"})
    assert one != two
    assert fingerprint_package({"b": b"2", "a": b"1"}) == fingerprint_package({"a": b"1", "b": b"2"})


# ---- 编译期拒绝（§4.8.2 双向比对 / §4.11 画布规则） ---------------------
def test_rejects_cycle():
    model = _model()
    model["edges"].append({"edge_id": "e9", "from_node": "v20", "to_node": "n_op0"})
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "cycle"


def test_rejects_unknown_output_field():
    with pytest.raises(CompileError) as exc:
        _compile(_model(op={"op": "expr", "to": "extra", "expr": "$.amount", "type": "decimal(12,2)"}))
    assert exc.value.kind == "unknown_field"
    assert "extra" in exc.value.message


def test_rejects_unassigned_required_field():
    declared = FIELDS + [{"name": "must", "type": "int", "nullable": False}]
    with pytest.raises(CompileError) as exc:
        _compile(_model(v2_fields=declared))
    assert exc.value.kind == "field_unassigned"
    assert "must" in exc.value.message


def test_rejects_type_drift():
    drifted = [FIELDS[0], {"name": "amount", "type": "string(32)"}, FIELDS[2]]
    with pytest.raises(CompileError) as exc:
        _compile(_model(v2_fields=drifted))
    assert exc.value.kind == "type_mismatch"


def test_rejects_output_node_field_not_declared():
    with pytest.raises(CompileError) as exc:
        _compile(_model(out_fields=("id", "nope")))
    assert exc.value.kind == "unknown_field"
    assert "nope" in exc.value.message


def test_rejects_two_chains_into_one_vtable():
    model = _model()
    model["nodes"].append(_node("n_op_b", "operator", {"op": "filter", "expr": "$.id > 1"}))
    model["edges"].append({"edge_id": "e5", "from_node": "v10", "to_node": "n_op_b"})
    model["edges"].append({"edge_id": "e6", "from_node": "n_op_b", "to_node": "v20"})
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "multi_chain"


def test_rejects_operator_without_upstream_vtable():
    model = {
        "model_id": "m1",
        "nodes": [
            _node("n_start", "start"),
            _node("v1", "vtable", {"fields": FIELDS}),
            _node("n_op", "operator", FILTER),
        ],
        "edges": [
            {"edge_id": "e1", "from_node": "n_start", "to_node": "v1"},
            {"edge_id": "e2", "from_node": "n_op", "to_node": "v1"},
        ],
    }
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind in {"dangling_operator", "bad_edge"}


def test_rejects_empty_canvas_and_missing_steps():
    with pytest.raises(CompileError) as exc:
        _compile({"model_id": "m1", "nodes": [], "edges": []})
    assert exc.value.kind == "draft_empty"

    lonely = {
        "model_id": "m1",
        "nodes": [_node("n_start", "start"), _node("v1", "vtable", {"fields": FIELDS})],
        "edges": [{"edge_id": "e1", "from_node": "n_start", "to_node": "v1"}],
    }
    with pytest.raises(CompileError) as exc:
        _compile(lonely)
    assert exc.value.kind == "no_steps"


def test_rejects_edge_to_unknown_node_and_bad_spec():
    dangling = _model()
    dangling["edges"].append({"edge_id": "e9", "from_node": "v10", "to_node": "nobody"})
    with pytest.raises(CompileError) as exc:
        _compile(dangling)
    assert exc.value.kind == "bad_edge"

    with pytest.raises(CompileError) as exc:
        _compile(_model(v2_fields=[{"name": "id", "type": "nope"}]))
    assert exc.value.kind == "bad_spec"


def test_spec_json_string_is_parsed():
    model = _model()
    for node in model["nodes"]:
        if node["node_id"] == "v10":
            node["spec_json"] = json.dumps({"fields": FIELDS}, ensure_ascii=False)
            node.pop("spec")
    compiled = _compile(model)
    assert compiled.io_contract["entry"][0]["name"] == "id"


# ---- durable build intent（§4.14 唯一权 / 幂等） ------------------------
def test_intent_id_is_deterministic():
    first = I.intent_id("m1", "v1")
    assert first == I.intent_id("m1", "v1")
    assert first != I.intent_id("m1", "v2")
    assert first.startswith("bi_")
    assert len(first) == len("bi_") + 64


def test_intent_state_helpers():
    intent = I.BuildIntent(
        id=I.intent_id("m1", "v1"),
        model_id="m1",
        draft_revision=3,
        target_version="v1",
        owner_instance_id="node-1",
        frozen_candidates=[],
        snapshot_json={},
        state=I.STATE_RUNNING,
        attempt=1,
    )
    assert not intent.is_terminal
    intent.state = I.STATE_SUCCEEDED
    assert intent.is_terminal and intent.succeeded
    payload = intent.to_json()
    assert payload["model_id"] == "m1" and payload["state"] == "succeeded"
    assert I.STATES == ("pending", "running", "succeeded", "failed")


def test_intent_result_payload_keeps_only_bookkeeping():
    compiled = _compile(_model())
    payload = I._result_payload(
        {
            "package_id": compiled.package_id,
            "target_version": compiled.target_version,
            "fingerprints": compiled.fingerprints,
            "steps": compiled.steps,
            "package": {"steps": {"x": {"operators": [{"op": "filter"}]}}},
        }
    )
    assert payload["package_id"] == compiled.package_id
    assert set(payload["fingerprints"]) == {"fp_source", "fp_package", "fp_env"}
    # 整包不进 result_json：那会把 dfc_build_intent 撑成产物仓库（§4.14 第 4 步产物落盘）
    assert "package" not in payload


# ---- A14：出口沿 output 入边定位实际目标（§4.2 / §4.5 / §4.13） -----------
def _nodes_by_id(model: dict) -> dict[str, dict]:
    return {node["node_id"]: node for node in model["nodes"]}


def test_exit_uses_output_connected_vtable_not_last_topological_vtable():
    # 拓扑最后一张是 v2（只有 id），但出口接的是 v1（含 name）。
    # 旧实现取最后拓扑虚拟表，会把 exit 误算成 v2 并拒绝 name。
    model = _model(
        op={"op": "select", "fields": ["id"]},
        v2_fields=[{"name": "id", "type": "int", "nullable": False}],
    )
    for node in model["nodes"]:
        if node["node_id"] == "v20":
            node["node_id"] = "v2_tail"
    for edge in model["edges"]:
        if edge["to_node"] == "v20":
            edge["to_node"] = "v2_tail"
    model["edges"].append({"edge_id": "e5", "from_node": "v10", "to_node": "n_out0"})
    model["edges"] = [edge for edge in model["edges"] if edge["edge_id"] != "e40"]

    compiled = _compile(model)
    assert [field["name"] for field in compiled.io_contract["exit"]] == ["id", "amount"]
    assert compiled.io_contract["exits"] == [
        {
            "node_id": "n_out0",
            "fields": compiled.io_contract["exit"],
        }
    ]
    out_step = compiled.package.steps["n_out0"]
    assert out_step.input_schema.names == ("id", "amount", "name")
    assert out_step.output_schema.names == ("id", "amount")


def test_exit_can_come_from_operator_between_vtables():
    # output 接在算子输出上（算子扇出到 v2 与出口），没有直连虚拟表。
    model = _model()
    model["edges"].append({"edge_id": "e5", "from_node": "n_op0", "to_node": "n_out0"})
    model["edges"] = [edge for edge in model["edges"] if edge["edge_id"] != "e40"]

    compiled = _compile(model)
    assert [field["name"] for field in compiled.io_contract["exit"]] == ["id", "amount"]
    assert compiled.io_contract["exits"][0]["node_id"] == "n_out0"
    out_step = compiled.package.steps["n_out0"]
    assert out_step.input_schema.names == ("id", "amount", "name")
    assert [spec["op"] for spec in out_step.operators] == ["select"]


def test_multiple_outputs_are_deterministic_and_keep_per_output_identity():
    def build(reverse: bool) -> dict:
        model = _model()
        model["nodes"] = [node for node in model["nodes"] if node["node_id"] != "n_out0"]
        model["nodes"].extend(
            [
                _node("n_out_b", "output", {"fields": ["id", "amount"]}),
                _node("n_out_a", "output", {"fields": ["amount"]}),
            ]
        )
        model["edges"] = [edge for edge in model["edges"] if edge["edge_id"] != "e40"]
        model["edges"].append({"edge_id": "e5", "from_node": "v20", "to_node": "n_out_a"})
        model["edges"].append({"edge_id": "e6", "from_node": "v20", "to_node": "n_out_b"})
        if reverse:
            model["nodes"] = model["nodes"][::-1]
            model["edges"] = model["edges"][::-1]
        return model

    first = _compile(build(False))
    second = _compile(build(True))
    assert first.package_id == second.package_id
    assert first.io_contract == second.io_contract
    assert [entry["node_id"] for entry in first.io_contract["exits"]] == ["n_out_a", "n_out_b"]
    # 兼容投影：按 output 节点 id 排序后字段首次出现顺序
    assert [field["name"] for field in first.io_contract["exit"]] == ["amount", "id"]


def test_rejects_missing_output_when_model_has_steps():
    model = _model()
    model["nodes"] = [node for node in model["nodes"] if node["node_type"] != "output"]
    model["edges"] = [edge for edge in model["edges"] if edge["edge_id"] != "e40"]
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "missing_output"


def test_conflicting_same_name_exits_are_rejected():
    # 两个出口各自合法，但同名 id 的类型不同；扁平 exit 无法同时表达，必须拒绝。
    model = _model()
    model["nodes"] = [node for node in model["nodes"] if node["node_id"] != "n_out0"]
    model["nodes"].extend(
        [
            _node("v_other", "vtable", {"fields": [{"name": "id", "type": "string(16)"}]}),
            _node("n_out_a", "output", {"fields": ["id"]}),
            _node("n_out_b", "output", {"fields": ["id"]}),
        ]
    )
    model["edges"] = [edge for edge in model["edges"] if edge["edge_id"] != "e40"]
    model["edges"].extend(
        [
            {"edge_id": "e5", "from_node": "n_start0", "to_node": "v_other"},
            {"edge_id": "e6", "from_node": "v10", "to_node": "n_out_a"},
            {"edge_id": "e7", "from_node": "v_other", "to_node": "n_out_b"},
        ]
    )
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "type_mismatch"
    assert "io_contract.exits" in str(exc.value)


def test_output_declaration_must_match_connected_field_type_and_nullability():
    model = _model()
    _nodes_by_id(model)["n_out0"]["spec"]["fields"] = [
        {"name": "id", "type": "string(16)"}
    ]
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "type_mismatch"

    model = _model()
    _nodes_by_id(model)["n_out0"]["spec"]["fields"] = [
        {"name": "id", "nullable": True}
    ]
    with pytest.raises(CompileError) as exc:
        _compile(model)
    assert exc.value.kind == "type_mismatch"
