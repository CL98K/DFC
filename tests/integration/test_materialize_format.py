# -*- coding: utf-8 -*-
"""历史 `DFCMATL1` 产物的两半闭环（§8.2.3，真脚本 + 真文件）：

1. 运行期：`open_artifact()` 对旧魔数明确拒绝（`resource.materialize_corrupt`，
   文案含「历史格式留待 consolidate 清单认领」），字节原样保留；
2. 离线：`deploy/scripts/dfc_artifact_consolidate.py` 在真实目录上真的扫到已知 fixture，
   给出 path/size/mtime/resource_id，dry-run 前后文件字节与 mtime 一字不变。

fixture 全部造在 `tmp_path`（系统临时目录下的临时目录），用例结束由 pytest 清理。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import materialize

LEGACY_MAGIC = b"DFCMATL1"
LEGACY_HINT = "历史格式留待 consolidate 清单认领"
_SCRIPT = os.path.join("deploy", "scripts", "dfc_artifact_consolidate.py")


def _repo_root() -> str:
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.dirname(os.path.dirname(here))


def _legacy(path: str, *, size: int = 620, marker: bytes = b"\x00") -> str:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    body = LEGACY_MAGIC + marker * max(0, size - len(LEGACY_MAGIC))
    with open(path, "wb") as handle:
        handle.write(body)
    return path


def _snapshot(root: str) -> dict[str, tuple[int, int]]:
    """路径 → (size, mtime_ns)：用来证明脚本没碰过任何文件。"""
    state: dict[str, tuple[int, int]] = {}
    for directory, _dirs, names in os.walk(root):
        for name in names:
            path = os.path.join(directory, name)
            stat = os.stat(path)
            state[path] = (stat.st_size, stat.st_mtime_ns)
    return state


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, os.path.join(_repo_root(), _SCRIPT), *args],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=_repo_root(),
    )


# ----------------------------------------------------------------------
# 1. 运行期拒绝
# ----------------------------------------------------------------------


def test_runtime_rejects_known_legacy_fixture(tmp_path) -> None:
    fixture = _legacy(os.path.join(str(tmp_path), "res-know--v1--0123456789abcdef.mmap"))
    with pytest.raises(ApiError) as caught:
        materialize.open_artifact(fixture)
    assert caught.value.err == "resource.materialize_corrupt"
    assert LEGACY_HINT in caught.value.message
    assert os.path.getsize(fixture) == 620


# ----------------------------------------------------------------------
# 2. 清单真的扫到 fixture
# ----------------------------------------------------------------------


def test_consolidate_manifest_finds_legacy_fixture(tmp_path) -> None:
    root = os.path.join(str(tmp_path), "artifacts")
    legacy = _legacy(os.path.join(root, "res-know--v1--0123456789abcdef.mmap"), size=620)
    # 新格式目录（含 rows.bin/offsets.bin）：不该被当成历史文件
    new_dir = os.path.join(root, "res-new--v2--fedcba9876543210.mmap")
    os.makedirs(new_dir)
    open(os.path.join(new_dir, materialize.ROWS_FILE), "wb").write(b"\x90")
    open(os.path.join(new_dir, materialize.OFFSETS_FILE), "wb").write(b"\x00" * 16)
    # 名字像旧产物但魔数不对：不在清单里
    impostor = os.path.join(root, "res-fake--v3--aaaabbbbccccdddd.mmap")
    open(impostor, "wb").write(b"notAMAG1" + b"\x00" * 32)
    # staging 目录里的历史文件（`.dfc-mat-*` 是 _install_artifact 的 staging 形态）
    staged = _legacy(os.path.join(root, ".dfc-mat-stale", "res-staged--v9--9999888877776666.mmap"), size=64)

    before = _snapshot(root)
    done = _run("--artifacts-dir", root)
    assert done.returncode == 1, done.stderr
    manifest = json.loads(done.stdout)

    assert manifest["format"] == "dfc-artifact-consolidate-v1"
    assert manifest["dry_run"] is True
    assert manifest["errors"] == []
    paths = [item["path"] for item in manifest["files"]]
    assert paths == sorted([os.path.abspath(legacy), os.path.abspath(staged)])
    assert manifest["count"] == 2

    found = {item["path"]: item for item in manifest["files"]}
    line = found[os.path.abspath(legacy)]
    assert line["size"] == 620
    assert line["resource_id"] == "res-know"
    assert line["version_id"] == "v1"
    assert line["sha_prefix"] == "0123456789abcdef"
    assert line["job_id"] is None
    assert line["mtime"].endswith("Z") and len(line["mtime"]) == 20
    assert impostor not in paths and new_dir not in paths

    # dry-run：一个字节、一个 mtime 都不许动
    assert _snapshot(root) == before


def test_consolidate_out_file_and_empty_root(tmp_path) -> None:
    root = os.path.join(str(tmp_path), "empty")
    os.makedirs(root)
    out = os.path.join(str(tmp_path), "manifest.json")
    done = _run("--artifacts-dir", root, "--out", out)
    assert done.returncode == 0, done.stderr
    with open(out, encoding="utf-8") as handle:
        manifest = json.load(handle)
    assert manifest["count"] == 0 and manifest["files"] == [] and manifest["errors"] == []


def test_consolidate_reports_unreadable_root(tmp_path) -> None:
    """根不存在 → 清单照出，但判「扫描不完整」（2），不把跳过当零命中。"""
    done = _run("--artifacts-dir", os.path.join(str(tmp_path), "missing-root"))
    assert done.returncode == 2
    manifest = json.loads(done.stdout)
    assert manifest["count"] == 0
    assert manifest["errors"] and manifest["errors"][0]["root"].endswith("missing-root")


def test_consolidate_stage_root_covers_separate_disk(tmp_path) -> None:
    """跨卷部署：staging 在另一个根上时，`--stage` 也要扫到。"""
    artifacts = os.path.join(str(tmp_path), "art")
    stage = os.path.join(str(tmp_path), "stage")
    _legacy(os.path.join(artifacts, "res-a--v1--1111222233334444.mmap"), size=32)
    staged = _legacy(os.path.join(stage, ".dfc-mat-x", "res-b--v2--5555666677778888.mmap"), size=48)
    done = _run("--artifacts-dir", artifacts, "--stage", stage)
    assert done.returncode == 1, done.stderr
    manifest = json.loads(done.stdout)
    assert [item["path"] for item in manifest["files"]] == [
        os.path.abspath(os.path.join(artifacts, "res-a--v1--1111222233334444.mmap")),
        os.path.abspath(staged),
    ]
