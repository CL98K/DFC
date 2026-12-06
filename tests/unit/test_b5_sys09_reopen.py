"""SYS09：重开已 released 的恢复点必须先回读校验（审计 backup_retention.py:1238）。

released 之后对象可能已被保留期清理删掉、被就地改坏或丢失密钥。旧实现
``Catalog.reopen_head`` 直接把状态改回 ``verified/usable=True`` 并推进 HEAD，
一次回读都不做——即「用已不存在的备份开放恢复点」。正确语义与同一文件的恢复
门禁（§6.4）一致：校验通过才可用，否则 fail-closed 并保持不可用。
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import backup_catalog


class Rig:
    """最小 catalog + 对象目录夹具（纯文件系统，不连库）。"""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "catalog"
        self.objects = tmp_path / "objects"
        self.objects.mkdir(parents=True)
        self.catalog = backup_catalog.Catalog(self.root)

    def object(self, name: str, payload: bytes = b"payload") -> Path:
        path = self.objects / name
        path.write_bytes(payload)
        return path

    def released(self, *, files: list[Path], reason: str = "测试：窗口外旧链") -> str:
        entries: list[dict[str, Any]] = [
            {
                "kind": "object",
                "ref": str(path),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "size_bytes": path.stat().st_size,
            }
            for path in files
        ]
        generation = self.catalog.create_generation(entries)
        gid = generation["generation_id"]
        verdict = self.catalog.verify_generation(gid)
        assert verdict.get("usable") is True, verdict
        self.catalog.release(gid, reason=reason, released_by="tester")
        return gid


def test_reopen_refuses_when_the_backup_objects_are_gone(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    obj = rig.object("gone.bin")
    gid = rig.released(files=[obj])
    head_before = rig.catalog.head()

    obj.unlink()

    with pytest.raises(ApiError) as caught:
        rig.catalog.reopen_head(gid)

    assert caught.value.err == "common.not_ready"
    assert "回读校验" in caught.value.message
    state = rig.catalog.state(gid)
    assert state.get("usable") is False, "对象已丢失却把恢复点标成可用"
    assert state.get("state") == "quarantined", state.get("state")
    assert rig.catalog.head() == head_before, "回读校验不通过时不得推进 HEAD"


def test_reopen_refuses_when_the_object_bytes_were_corrupted(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    obj = rig.object("tampered.bin")
    gid = rig.released(files=[obj])
    obj.write_bytes(b"tampered-bytes")

    with pytest.raises(ApiError) as caught:
        rig.catalog.reopen_head(gid)

    assert caught.value.err == "common.not_ready"
    state = rig.catalog.state(gid)
    assert state.get("usable") is False
    assert state.get("state") == "quarantined"


def test_reopen_promotes_only_after_the_readback_passes(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    gid = rig.released(files=[rig.object("intact.bin")])

    head = rig.catalog.reopen_head(gid)

    assert head.get("generation_id") == gid
    state = rig.catalog.state(gid)
    assert state.get("usable") is True
    assert state.get("state") == "verified"
    assert rig.catalog.head().get("generation_id") == gid


def test_reopen_still_refuses_a_generation_that_was_never_released(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    obj = rig.object("live.bin")
    entries: list[dict[str, Any]] = [
        {
            "kind": "object",
            "ref": str(obj),
            "sha256": hashlib.sha256(obj.read_bytes()).hexdigest(),
            "size_bytes": obj.stat().st_size,
        }
    ]
    gid = rig.catalog.create_generation(entries)["generation_id"]

    with pytest.raises(ApiError) as caught:
        rig.catalog.reopen_head(gid)

    assert caught.value.err == "common.not_ready"
    assert "不是 released" in caught.value.message
