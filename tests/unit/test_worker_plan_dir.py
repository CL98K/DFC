"""worker 默认节点 id（``<host>:<pid>``）作目录名时必须先做文件系统安全化。"""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from dfc.runtime.worker import placement

NODE_ID = "host:81204"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (NODE_ID, "host_81204"),
        ("node01", "node01"),
        ("机器:42", "机器_42"),
        ("a/b\\c", "a_b_c"),
        ("a?b*c", "a_b_c"),
        ("  node01  ", "node01"),
        ("node01.", "node01"),
        ("", "worker"),
        ("CON", "_CON"),
        ("con.log", "_con.log"),
    ],
)
def test_safe_node_dirname_matrix(raw: str, expected: str) -> None:
    assert placement.safe_node_dirname(raw) == expected


def test_node_plan_dir_uses_safe_component() -> None:
    root = Path(tempfile.mkdtemp())
    path = placement.node_plan_dir(root, node_id=NODE_ID)
    assert path.parent == root
    assert path.name == "host_81204"
    # 组件就是单级目录名，可以真的建出来（Windows 上冒号会失败）。
    path.mkdir()
    assert path.is_dir()


def test_default_plan_dir_matches_placement(monkeypatch: pytest.MonkeyPatch) -> None:
    from dfc.cli import worker

    data = Path(tempfile.mkdtemp())
    monkeypatch.setattr(worker.config, "DATA_DIR", data)
    monkeypatch.setattr(placement.config, "DATA_DIR", data)
    assert worker.default_plan_dir(NODE_ID) == placement.node_plan_dir(None, node_id=NODE_ID)
