"""D-234 落盘通道的集成级验证（task-107）：真实文件系统 + 真实传输实现。

不连数据库、不连网络、不起服务：数据库相关入口（`_load_row` / `_finish` /
`load_credentials`）用替身，文件系统、`local_landing`、`SftpUploadTransport`、
`_assert_contained` 全部走真代码。

对齐的设计条款：

- `docs/design/接口契约.md` §9.13.3「提交原子性」：目标端能力/同文件系统事实
  不能证明则**不提交**，不得退化成可覆盖 rename 或复制；
- `docs/design/部署与运维.md:170`：一次上传从准入到 commit 共用同一墙钟截止。
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dfc.common import errors
from dfc.services.node import local_landing, upload


# --------------------------------------------------------------------------- #
# 真实文件系统的 SFTP 替身（只有「连出去」这一步是假的）
# --------------------------------------------------------------------------- #
class _RemoteFile:
    def __init__(self, path: str) -> None:
        self._handle = open(path, "wb")

    async def write(self, data: bytes) -> None:
        self._handle.write(data)

    async def __aenter__(self) -> "_RemoteFile":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        self._handle.close()


class _LocalRootsSftp:
    """把「目标机」当成一个本地临时目录，其余语义与真 SFTP 一致。"""

    def __init__(self) -> None:
        self.written: list[str] = []
        self.removed: list[str] = []

    async def realpath(self, path: str) -> str:
        return os.path.realpath(path)

    async def makedirs(self, path: str, exist_ok: bool = True) -> None:
        os.makedirs(path, exist_ok=exist_ok)

    def open(self, target: str, mode: str = "wb") -> _RemoteFile:
        self.written.append(target)
        return _RemoteFile(target)

    async def remove(self, path: str) -> None:
        self.removed.append(path)
        if os.path.exists(path):
            os.unlink(path)


class _FakeConnection:
    def __init__(self, *, exit_status: int, stderr: str = "") -> None:
        self.exit_status = exit_status
        self.stderr = stderr
        self.commands: list[str] = []

    async def run(self, command: str, check: bool = False) -> SimpleNamespace:  # noqa: ARG002
        self.commands.append(command)
        return SimpleNamespace(exit_status=self.exit_status, stderr=self.stderr, stdout="")

    def close(self) -> None:
        pass


def _staged(tmp_path: Path, name: str = "staged.bin", payload: bytes = b"dfc-upload-bytes") -> Path:
    path = tmp_path / name
    path.write_bytes(payload)
    return path


def _require_second_volume(tmp_path: Path) -> Path:
    """找一个与 `tmp_path` 不同设备的目录；没有就 skip（同 `test_windows_hardlink_upload.py`）。"""
    current = os.stat(tmp_path).st_dev
    candidates = [Path(tempfile.gettempdir())]
    if os.name == "nt":
        candidates.extend(Path(f"{letter}:\\") for letter in "DEFGHIJKLMNOPQRSTUVWXYZ")
    else:
        candidates.extend([Path("/dev/shm"), Path("/run"), Path("/var/tmp")])
    for candidate in candidates:
        try:
            if candidate.is_dir() and os.stat(candidate).st_dev != current:
                return candidate
        except OSError:
            continue
    pytest.skip("本机没有第二卷，跨卷分支无法在真机上验证")


# --------------------------------------------------------------------------- #
# 1) 同卷硬链接（零拷贝，真实 inode）
# --------------------------------------------------------------------------- #
def test_same_volume_landing_is_a_real_hardlink(tmp_path: Path) -> None:
    root = tmp_path / "uploads"
    root.mkdir()
    staged = _staged(tmp_path)
    target = root / "a.txt"

    assert local_landing.place_local_file(staged, target) == "hardlink"
    assert os.stat(target).st_ino == os.stat(staged).st_ino
    assert os.stat(target).st_nlink == 2
    staged.unlink()
    # 暂存名删掉后目标仍然完整：提交结果不依赖暂存文件活着
    assert target.read_bytes() == b"dfc-upload-bytes"
    assert os.stat(target).st_nlink == 1


def test_same_volume_landing_never_overwrites_an_existing_target(tmp_path: Path) -> None:
    root = tmp_path / "uploads"
    root.mkdir()
    target = root / "a.txt"
    target.write_bytes(b"original")
    staged = _staged(tmp_path)

    with pytest.raises(FileExistsError):
        local_landing.place_local_file(staged, target)
    assert target.read_bytes() == b"original"
    assert staged.exists()


# --------------------------------------------------------------------------- #
# 2) 跨卷：设计允许的通道是「复制到同目录临时名 + 硬链接发布」，不是覆盖
# --------------------------------------------------------------------------- #
def test_cross_volume_falls_back_to_copy_not_overwrite(tmp_path: Path) -> None:
    other = _require_second_volume(tmp_path)
    target_dir = Path(tempfile.mkdtemp(dir=other))
    try:
        staged = _staged(tmp_path)
        target = target_dir / "a.txt"

        assert local_landing.place_local_file(staged, target) == "copy"
        assert target.read_bytes() == staged.read_bytes()
        assert os.stat(target).st_ino != os.stat(staged).st_ino
        # 复制通道也不许留下自己的临时名
        assert [p.name for p in target_dir.iterdir()] == ["a.txt"]
    finally:
        for child in target_dir.iterdir():
            child.unlink()
        target_dir.rmdir()


def test_cross_volume_keeps_an_existing_target_untouched(tmp_path: Path) -> None:
    other = _require_second_volume(tmp_path)
    target_dir = Path(tempfile.mkdtemp(dir=other))
    try:
        staged = _staged(tmp_path)
        target = target_dir / "a.txt"
        target.write_bytes(b"original")

        with pytest.raises(FileExistsError):
            local_landing.place_local_file(staged, target)
        assert target.read_bytes() == b"original"
        assert [p.name for p in target_dir.iterdir()] == ["a.txt"]
    finally:
        for child in target_dir.iterdir():
            child.unlink()
        target_dir.rmdir()


# --------------------------------------------------------------------------- #
# 3) SFTP 通道不可用：拒绝，不回退任何其它通道
# --------------------------------------------------------------------------- #
def test_sftp_transport_refuses_without_a_host_key_file() -> None:
    with pytest.raises(errors.ApiError) as excinfo:
        asyncio.run(
            upload.open_sftp_transport(
                {"address": "10.0.0.9", "port": 22}, username="u", password="p", known_hosts=None
            )
        )
    assert excinfo.value.err == "common.not_ready"
    assert "host key" in str(excinfo.value)


def test_sftp_transport_refuses_without_the_library(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "asyncssh", None)
    with pytest.raises(errors.ApiError) as excinfo:
        asyncio.run(
            upload.open_sftp_transport(
                {"address": "10.0.0.9", "port": 22},
                username="u",
                password="p",
                known_hosts=str(Path(tempfile.gettempdir()) / "known_hosts"),
            )
        )
    assert excinfo.value.err == "common.not_ready"
    assert "SFTP" in str(excinfo.value)


# --------------------------------------------------------------------------- #
# 4) 全链路：SFTP 传完但目标端拒绝硬链接 ⇒ failed，普通复制/覆盖一条都不许试
# --------------------------------------------------------------------------- #
def test_deliver_refuses_when_the_target_cannot_hardlink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "uploads"
    root.mkdir()
    sftp = _LocalRootsSftp()
    connection = _FakeConnection(
        exit_status=1,
        stderr="ln: failed to create hard link: Invalid cross-device link",
    )
    transport = upload.SftpUploadTransport(connection, sftp, windows=False)
    staged = _staged(tmp_path)
    finished: list[dict[str, Any]] = []

    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {"id": upload_id, "node_id": node_id, "state": upload.STATE_READY, "relative_path": "sub/a.txt"}

    async def _find_intent(db: Any, upload_id: str) -> dict[str, Any]:
        return {"upload_id": upload_id}

    async def _load_alive_node(db: Any, node_id: str) -> dict[str, Any]:
        return {"id": node_id, "os": "linux", "ip": "10.0.0.9", "ssh_port": 22}

    async def _load_credentials(db: Any, node_id: str, *, keyring: Any = None) -> tuple[str, str]:
        return ("u", "p")

    async def _finish(db: Any, user: Any, **kwargs: Any) -> dict[str, Any]:
        finished.append(kwargs)
        return {"upload_id": kwargs["identifier"], "state": kwargs["state"], "result_code": kwargs["result_code"]}

    async def _factory(target: Any, **kwargs: Any) -> upload.UploadTransport:  # noqa: ARG001
        return transport

    monkeypatch.setattr(upload, "_load_row", _load_row)
    monkeypatch.setattr(upload, "_find_intent", _find_intent)
    monkeypatch.setattr(upload.node_service, "load_alive_node", _load_alive_node)
    monkeypatch.setattr(upload.node_service, "load_credentials", _load_credentials)
    monkeypatch.setattr(upload, "_finish", _finish)
    monkeypatch.setattr(upload, "staging_path", lambda upload_id: staged)
    monkeypatch.setattr(upload, "upload_roots", lambda row: [str(root)])
    monkeypatch.setattr(
        upload,
        "upload_budget",
        lambda: upload.UploadBudget(
            max_bytes=1024 * 1024,
            max_concurrent=2,
            timeout_seconds=30.0,
            max_staging_bytes=4 * 1024 * 1024,
        ),
    )
    monkeypatch.setattr(upload, "_is_local_node", lambda row: False)

    result = asyncio.run(
        upload.deliver_upload(
            None,
            "n1",
            "u1",
            transport_factory=_factory,
            known_hosts=str(tmp_path / "known_hosts"),
        )
    )

    assert result["state"] == upload.STATE_FAILED
    assert result["result_code"] == "common.not_ready"
    # 目标文件没有被创建：既不覆盖式 rename，也没有偷偷复制过去
    assert not (root / "sub" / "a.txt").exists()
    # 只有一条落位命令，且是硬链接（不是 mv/cp）
    assert len(connection.commands) == 1
    assert connection.commands[0].startswith("ln -T -- ")
    # 失败后只清自己的临时名（模块约束 7「只清自己的临时残留」），目录里不留残骸
    assert len(sftp.removed) == 1
    assert Path(sftp.removed[0]).name.startswith(upload._TEMP_PREFIX)
    assert list((root / "sub").iterdir()) == []
    assert finished[0]["state"] == upload.STATE_FAILED
