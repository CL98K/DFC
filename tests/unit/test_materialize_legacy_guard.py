# -*- coding: utf-8 -*-
"""B3 §8.2.3：历史 `DFCMATL1` 单文件产物在运行期被**明确拒绝**——不解析、不迁移。

必红依据（先写用例、后改实现）：修复前

* `materialize.is_legacy_artifact()` 不存在（`AttributeError`）；
* `open_artifact()` 对历史单文件只按「不是目录就报 `_ARTIFACT_BAD`
  （`common.internal_error`）」处理，拒绝理由里没有「历史格式留待 consolidate 清单认领」，
  运维拿不到收敛线索；
* `materialize()` 的同名路径复用分支 `except ApiError: existing = None` 之后会继续
  `_install_artifact(target)`，而它会把同名**文件**先 `_unlink_quiet` 掉——即把旧产物
  静默改写成新格式目录。用例 5 钉住这个洞：历史文件必须原字节保留并失败。

口径：只认魔数 `DFCMATL1`（前 8 字节），不读魔数之后的任何字节，不按后缀猜、不解析。
"""

from __future__ import annotations

import hashlib
import os

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import materialize

LEGACY_MAGIC = b"DFCMATL1"

#: 运维关键词：历史格式要由 consolidate 清单认领，运行期只负责拒绝
LEGACY_HINT = "历史格式留待 consolidate 清单认领"


def _legacy(path: str, *, tail: bytes = b"\x00" * 64) -> str:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(LEGACY_MAGIC + tail)
    return path


def _bytes_of(path: str) -> bytes:
    with open(path, "rb") as handle:
        return handle.read()


# ----------------------------------------------------------------------
# 1. 判定口径：只认魔数
# ----------------------------------------------------------------------


def test_is_legacy_artifact_detects_magic_not_suffix(tmp_path) -> None:
    mp = os.path.join(str(tmp_path), "res-1--v1--0123456789abcdef.mmap")
    _legacy(mp)
    assert materialize.is_legacy_artifact(mp) is True
    # 后缀不是 .mmap 也照判：名字是线索，魔数才是判据
    odd = os.path.join(str(tmp_path), "renamed-by-hand.bin")
    _legacy(odd)
    assert materialize.is_legacy_artifact(odd) is True


def test_is_legacy_artifact_ignores_other_shapes(tmp_path) -> None:
    # 新格式是目录：目录里有 rows.bin/offsets.bin，不该被判成历史单文件
    new_dir = os.path.join(str(tmp_path), "res-2--v2--fedcba9876543210.mmap")
    os.makedirs(new_dir)
    with open(os.path.join(new_dir, materialize.ROWS_FILE), "wb") as handle:
        handle.write(b"\x90")
    assert materialize.is_legacy_artifact(new_dir) is False
    # 魔数打头的目录名不算
    assert materialize.is_legacy_artifact(os.path.join(str(tmp_path), "nope.mmap")) is False
    # 前 8 字节不是魔数的普通文件也不是
    plain = os.path.join(str(tmp_path), "plain.bin")
    with open(plain, "wb") as handle:
        handle.write(b"notAMAG1" + b"\x00" * 8)
    assert materialize.is_legacy_artifact(plain) is False


# ----------------------------------------------------------------------
# 2. 运行期拒绝：`open_artifact`（load 路径）
# ----------------------------------------------------------------------


def test_open_artifact_rejects_legacy_magic(tmp_path) -> None:
    path = _legacy(os.path.join(str(tmp_path), "res-9--v9--aaaabbbbccccdddd.mmap"))
    before = _bytes_of(path)
    with pytest.raises(ApiError) as caught:
        materialize.open_artifact(path)
    exc = caught.value
    assert exc.err == "resource.materialize_corrupt"
    assert LEGACY_HINT in exc.message
    assert "DFCMATL1" in exc.message
    # 拒绝不是删除：字节与大小原样保留，交给 consolidate 清单认领
    assert os.path.exists(path)
    assert _bytes_of(path) == before


def test_open_artifact_does_not_parse_legacy_header(tmp_path) -> None:
    """只有魔数、魔数之后是垃圾/空——都不能进入解析（解析会抛别的错）。"""
    truncated = _legacy(os.path.join(str(tmp_path), "a.mmap"), tail=b"")
    for path in (truncated, _legacy(os.path.join(str(tmp_path), "b.mmap"), tail=b"PK\x03\x04garbage")):
        with pytest.raises(ApiError) as caught:
            materialize.open_artifact(path)
        assert caught.value.err == "resource.materialize_corrupt"
        assert LEGACY_HINT in caught.value.message


def test_missing_path_still_reports_missing(tmp_path) -> None:
    """守卫不能把「不存在」也说成历史格式：两条处置路径必须可分辨。"""
    with pytest.raises(ApiError) as caught:
        materialize.open_artifact(os.path.join(str(tmp_path), "never-created.mmap"))
    assert caught.value.err == "common.internal_error"
    assert caught.value.message == materialize._ARTIFACT_MISSING
    assert LEGACY_HINT not in caught.value.message


# ----------------------------------------------------------------------
# 3. 运行期拒绝：`materialize`（同名路径复用分支）
# ----------------------------------------------------------------------


def test_materialize_refuses_to_overwrite_legacy_artifact(tmp_path) -> None:
    payload = b"payload-not-even-json"
    digest = hashlib.sha256(payload).hexdigest()
    target = materialize.artifact_path(
        resource_id="res-legacy",
        version_id="v1",
        sha256=digest,
        directory=str(tmp_path),
    )
    _legacy(target)
    before = _bytes_of(target)

    with pytest.raises(ApiError) as caught:
        materialize.materialize(
            payload,
            resource_id="res-legacy",
            version_id="v1",
            sha256=digest,
            directory=str(tmp_path),
        )
    assert caught.value.err == "resource.materialize_corrupt"
    assert LEGACY_HINT in caught.value.message
    # 不能「顺手」把它改写成新格式目录：仍是那个文件、仍是那些字节
    assert os.path.isfile(target)
    assert _bytes_of(target) == before


# --------------------------------------------------------------------------- #
# 离线清单脚本：并发回收是常态，读不了才算缺口
# --------------------------------------------------------------------------- #


def _consolidate_module():
    """按路径载入运维脚本（`deploy/scripts` 不是包），避免为它造 `__init__`。"""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "deploy" / "scripts" / "dfc_artifact_consolidate.py"
    spec = importlib.util.spec_from_file_location("dfc_artifact_consolidate", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_scan_tolerates_directory_reclaimed_mid_walk(tmp_path, monkeypatch):
    """`d210-art-*` / `.dfc-mat-*` 就在产物根下，扫描期间被清理不能废掉整个根。"""
    module = _consolidate_module()
    root = str(tmp_path / "artifacts")
    keeper = _legacy(os.path.join(root, "res-1--ver-1--0123456789abcdef.mmap"))
    doomed = os.path.join(root, "d210-art-cleanup")
    _legacy(os.path.join(doomed, "res-2--ver-2--fedcba9876543210.mmap"))

    real = module.os.scandir

    def _scandir(path="."):
        if os.fspath(path) == doomed:
            raise FileNotFoundError(os.fspath(path))  # 目录刚被运维/测试回收
        return real(path)

    monkeypatch.setattr(module.os, "scandir", _scandir)
    report = module.scan([root])

    assert report["errors"] == []                      # 竞态不是审计缺口
    assert [item["path"] for item in report["files"]] == [os.path.abspath(keeper)]


def test_scan_reports_unreadable_directory(tmp_path, monkeypatch):
    """真正读不了（权限/IO）才算清单不完整，且不吞掉已扫到的条目。"""
    module = _consolidate_module()
    root = str(tmp_path / "artifacts")
    keeper = _legacy(os.path.join(root, "res-1--ver-1--aaaaaaaaaaaaaaaa.mmap"))
    locked = os.path.join(root, "locked")
    _legacy(os.path.join(locked, "res-3--ver-3--bbbbbbbbbbbbbbbb.mmap"))

    real = module.os.scandir

    def _scandir(path="."):
        if os.fspath(path) == locked:
            raise PermissionError(13, "拒绝访问", os.fspath(path))
        return real(path)

    monkeypatch.setattr(module.os, "scandir", _scandir)
    report = module.scan([root])

    assert [item["path"] for item in report["files"]] == [os.path.abspath(keeper)]
    assert [item["error"] for item in report["errors"]] == ["PermissionError"]
