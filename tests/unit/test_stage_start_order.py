"""取件顺序：串行 worker 必须按拓扑序拉起 step（架构 §6.2「逐个启动」）。

缺陷背景：文件名是 `<execution>__<step>__<attempt>.json`，只按文件名排序等于按 step id
字典序取件，`s_mdl` 排在 `s_read` 前面 → transform 先起、源后起 → 下游在
`read_frozen_inputs` 撞「上游还没有冻结块（A05）」而失败，一条本该流水的链必死。
"""

from __future__ import annotations

import json
from pathlib import Path

from dfc.runtime.worker import dispatch


def _write(directory: Path, execution_id: str, step_id: str, upstream: str = "", attempt: int = 1) -> Path:
    payload = {"format": "dfc.step_plan.v1", "execution_id": execution_id, "step_id": step_id}
    if upstream:
        payload["upstream"] = {"step_id": upstream, "plan_id": "sp_demo"}
    path = directory / f"{execution_id}__{step_id}__{attempt}.json"
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return path


def _names(paths: list[Path]) -> list[str]:
    return [path.name.split("__")[1] for path in paths]


def test_source_step_is_discovered_before_downstream(tmp_path: Path) -> None:
    """s_mdl/s_write 都依赖 s_read：字典序会先给 s_mdl，拓扑序必须先给 s_read。"""
    _write(tmp_path, "exe_1", "s_write", upstream="s_mdl")
    _write(tmp_path, "exe_1", "s_mdl", upstream="s_read")
    _write(tmp_path, "exe_1", "s_read")

    assert _names(dispatch.discover_plans(tmp_path)) == ["s_read", "s_mdl", "s_write"]


def test_chain_is_ordered_transitively(tmp_path: Path) -> None:
    """A→B→C→D：每一级都等上一级，顺序必须逐级成立而不是只看直接上游。"""
    _write(tmp_path, "exe_2", "s_d", upstream="s_c")
    _write(tmp_path, "exe_2", "s_c", upstream="s_b")
    _write(tmp_path, "exe_2", "s_b", upstream="s_a")
    _write(tmp_path, "exe_2", "s_a")

    assert _names(dispatch.discover_plans(tmp_path)) == ["s_a", "s_b", "s_c", "s_d"]


def test_independent_steps_keep_original_order(tmp_path: Path) -> None:
    """不相干的两步互不影响：保持文件名序，不因为排序就把调入顺序打乱。"""
    _write(tmp_path, "exe_3", "s_x")
    _write(tmp_path, "exe_3", "s_y")

    assert _names(dispatch.discover_plans(tmp_path)) == ["s_x", "s_y"]


def test_upstream_done_is_no_longer_blocking(tmp_path: Path) -> None:
    """上游计划已经挪进 done/（不在本批）时只剩下游，顺序按原样给。"""
    _write(tmp_path, "exe_4", "s_write", upstream="s_read")

    assert _names(dispatch.discover_plans(tmp_path)) == ["s_write"]


def test_broken_plan_file_keeps_original_position(tmp_path: Path) -> None:
    """头部读不出来的计划不参与排序（顺序提示失败不影响取件），随后由 load_plan 判 rejected。"""
    good = _write(tmp_path, "exe_5", "s_read")
    broken = tmp_path / "exe_5__s_mdl__1.json"
    broken.write_text("{ not json", encoding="utf-8")

    found = dispatch.discover_plans(tmp_path)

    assert good in found and broken in found
    assert _names(found) == ["s_mdl", "s_read"]


def test_limit_applies_after_ordering(tmp_path: Path) -> None:
    """先排序再截断：窗口里绝不会出现「只有下游、没有上游」的组合。"""
    _write(tmp_path, "exe_6", "s_write", upstream="s_mdl")
    _write(tmp_path, "exe_6", "s_mdl", upstream="s_read")
    _write(tmp_path, "exe_6", "s_read")

    assert _names(dispatch.discover_plans(tmp_path, limit=2)) == ["s_read", "s_mdl"]


def test_cycle_does_not_hang(tmp_path: Path) -> None:
    """环形依赖（只可能来自坏计划）不能把取件卡死：退回原顺序交给 load_plan。"""
    _write(tmp_path, "exe_7", "s_a", upstream="s_b")
    _write(tmp_path, "exe_7", "s_b", upstream="s_a")

    assert sorted(_names(dispatch.discover_plans(tmp_path))) == ["s_a", "s_b"]


def test_phase_tiers_order_source_transform_sink_without_explicit_edges(tmp_path: Path) -> None:
    """真实计划头里 `upstream` 是 null（编排侧从未填）：靠 source/transform/sink 阶段定序。"""
    (tmp_path / "exe_8__s_write__1.json").write_text(
        json.dumps({"execution_id": "exe_8", "step_id": "s_write", "transform": {}, "sink": {}}), encoding="utf-8"
    )
    (tmp_path / "exe_8__s_mdl__1.json").write_text(
        json.dumps({"execution_id": "exe_8", "step_id": "s_mdl", "transform": {}}), encoding="utf-8"
    )
    (tmp_path / "exe_8__s_read__1.json").write_text(
        json.dumps({"execution_id": "exe_8", "step_id": "s_read", "source": {}}), encoding="utf-8"
    )

    assert _names(dispatch.discover_plans(tmp_path)) == ["s_read", "s_mdl", "s_write"]
