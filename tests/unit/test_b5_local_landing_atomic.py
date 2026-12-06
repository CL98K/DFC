"""本机落位的末级兜底必须原子落位，不能在正式名字下留半文件（B5 / 审计 N12）。

审计结论：``dfc/services/node/local_landing.py:71-86`` 的 `_publish_exclusive` 在「硬链接
完全不可用」的末级兜底里用 `O_EXCL` 直接建**正式名字**再复制。进程被强杀或机器掉电时，
复制中断不会走任何 `except`，正式名字下就留下一个截断的半文件——读者看到的是「已落位」，
内容却是不完整的。

契约（本模块头注释、`upload.py` 约束 4）：目标已存在时原文件一个字节都不动；任何失败
只清理自己产出的临时文件/未完成的落点，**不留半成品**。
"""

from __future__ import annotations

import errno
import os
import shutil
from pathlib import Path
from typing import Any

import pytest

from dfc.services.node import local_landing


class _NoHardlinkOS:
    """把 `os.link` 换成「跨卷/不支持硬链接」，其余属性原样转发（逼出末级兜底）。"""

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)

    @staticmethod
    def link(*args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EXDEV, "跨卷，硬链接不可用")


def _stage(tmp_path: Path) -> tuple[Path, Path]:
    staged = tmp_path / "staging" / "payload.bin"
    staged.parent.mkdir()
    staged.write_bytes(b"dfc-node-payload" * 4096)
    target = tmp_path / "uploads" / "incoming" / "final.bin"
    target.parent.mkdir(parents=True)
    return staged, target


def test_last_resort_never_writes_bytes_into_the_final_name(
    tmp_path: Path, monkeypatch
) -> None:
    """复制进行中，正式名字必须**还不存在**：否则强杀就留下半文件。"""
    staged, target = _stage(tmp_path)
    monkeypatch.setattr(local_landing, "os", _NoHardlinkOS())

    seen: list[tuple[bool, int]] = []
    real_copy = shutil.copyfileobj

    def spy(src: Any, dst: Any, length: int = 0) -> None:
        exists = os.path.lexists(target)
        seen.append((exists, target.stat().st_size if exists else 0))
        real_copy(src, dst, length)

    monkeypatch.setattr(local_landing.shutil, "copyfileobj", spy)

    method = local_landing.place_local_file(staged, target)

    assert method == "copy"
    assert [size for exists, size in seen if exists] == [], (
        "正式名字在字节写完之前就被创建了：强杀/掉电会留下截断的半文件"
    )
    assert seen, "没有观察到任何复制调用，用例本身失效"
    assert target.read_bytes() == staged.read_bytes()
    assert sorted(p.name for p in target.parent.iterdir()) == [target.name]


def test_last_resort_cleans_up_when_the_copy_is_interrupted(
    tmp_path: Path, monkeypatch
) -> None:
    """复制中断（异常）时，正式名字与临时文件都不许留下。"""
    staged, target = _stage(tmp_path)
    monkeypatch.setattr(local_landing, "os", _NoHardlinkOS())

    def explode(src: Any, dst: Any, length: int = 0) -> None:
        dst.write(b"partial")
        raise KeyboardInterrupt("模拟落位中途被打断")

    monkeypatch.setattr(local_landing.shutil, "copyfileobj", explode)

    with pytest.raises(KeyboardInterrupt):
        local_landing.place_local_file(staged, target)

    assert os.path.lexists(target) is False
    assert list(target.parent.iterdir()) == []


def test_last_resort_keeps_an_existing_target_untouched(tmp_path: Path, monkeypatch) -> None:
    """目标已存在时仍要 409 语义：既有文件一个字节都不动。"""
    staged, target = _stage(tmp_path)
    target.write_bytes(b"existing-content")
    monkeypatch.setattr(local_landing, "os", _NoHardlinkOS())

    with pytest.raises(FileExistsError):
        local_landing.place_local_file(staged, target)

    assert target.read_bytes() == b"existing-content"
    assert sorted(p.name for p in target.parent.iterdir()) == [target.name]
