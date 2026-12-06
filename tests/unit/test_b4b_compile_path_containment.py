# -*- coding: utf-8 -*-
"""B15：节点 id / 冻结包文件路径的 containment（审计 §13 B15）。

`dfc/services/model/model.py:600` 原先只要求节点 id 「非空」，`dfc/build/compiler.py`
把 `first_node` 直接拼成 `schema/{step_id}.json` 并让 `Compiled.write` 直接
`root / rel_path` 写盘——带路径分隔符的 id 能写到产物根目录之外。

合同（本用例锁定）：
1. 建模入口拒绝含路径分隔符的节点 id（`model.invalid_graph`，400）；
2. 编译入口拒绝会产生越界文件名的 step（`CompileError(kind="bad_path")`）；
3. 落盘入口自身也必须做最终 containment：即使 `files` 被人塞进越界相对路径，
   也必须拒绝且真的不产生根目录之外的文件（纵深防御，不依赖上游）。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dfc.build.compiler import CompileError, compile_snapshot, parse_snapshot
from dfc.common.errors import ApiError
from dfc.services.model import model as model_service

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
]
FILTER = {"op": "filter", "expr": "$.amount > 10"}


def _node(node_id: str, node_type: str, spec: dict | None = None) -> dict:
    return {"node_id": node_id, "node_type": node_type, "spec": spec or {}}


def _edge(edge_id: str, from_node: str, to_node: str, kind: str = "stream") -> dict:
    return {"edge_id": edge_id, "from_node": from_node, "to_node": to_node, "kind": kind}


def _model(*, operator_id: str = "n_op") -> dict:
    nodes = [
        _node("n_start", "start"),
        _node("v1", "vtable", {"fields": FIELDS}),
        _node(operator_id, "operator", FILTER),
        _node("v2", "vtable", {"fields": FIELDS}),
        _node("n_out", "output", {"fields": ["id", "amount"]}),
    ]
    edges = [
        _edge("e1", "n_start", "v1"),
        _edge("e2", "v1", operator_id),
        _edge("e3", operator_id, "v2"),
        _edge("e4", "v2", "n_out"),
    ]
    return {"model_id": "m1", "nodes": nodes, "edges": edges}


def _compile(model: dict):
    return compile_snapshot(parse_snapshot(model, model_id="m1"), target_version="v1")


def test_model_node_id_with_path_separator_is_rejected():
    """建模入口：节点 id 含路径分隔符 → `model.invalid_graph`（400），不是静默存下。"""
    with pytest.raises(ApiError) as excinfo:
        model_service._parse_node(0, {"id": "../../evil", "type": "start"})
    assert excinfo.value.err == "model.invalid_graph"
    assert "路径" in excinfo.value.message or "分隔符" in excinfo.value.message


def test_model_node_id_dot_dot_is_rejected():
    """`..` 本身也是越界片段，不只是「含分隔符」。"""
    with pytest.raises(ApiError) as excinfo:
        model_service._parse_node(0, {"id": "..", "type": "start"})
    assert excinfo.value.err == "model.invalid_graph"


def test_compile_rejects_step_id_that_escapes_package_root():
    """编译入口：step_id 会拼成 `schema/{step_id}.json`，越界必须在这里就拒绝。"""
    with pytest.raises(CompileError) as excinfo:
        _compile(_model(operator_id="../../evil"))
    assert excinfo.value.kind == "bad_path"


def test_compiled_write_refuses_file_outside_root(tmp_path: Path):
    """落盘入口纵深防御：即使 `files` 里有越界相对路径，也拒绝且不写出去。"""
    compiled = _compile(_model())
    compiled.files["schema/../../evil.json"] = b"escaped"
    root = tmp_path / "pkg"
    with pytest.raises(CompileError) as excinfo:
        compiled.write(root)
    assert excinfo.value.kind == "bad_path"
    assert not (tmp_path / "evil.json").exists()
    assert not (tmp_path.parent / "evil.json").exists()


def test_compiled_write_keeps_every_file_inside_root(tmp_path: Path):
    """正向对照：正常包的文件全部落在产物根内。"""
    compiled = _compile(_model())
    root = tmp_path / "pkg"
    written = compiled.write(root)
    resolved_root = root.resolve()
    assert written
    for path in written:
        assert path.resolve().is_relative_to(resolved_root)
    assert (root / "manifest.json").is_file()
    assert (root / "schema" / "n_op.json").is_file()
