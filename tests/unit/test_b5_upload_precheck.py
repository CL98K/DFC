"""B5 / §5.3-17（dfc/services/node/upload.py）：任何 mkdir / ensure_dir 之前先做
目标 OS 的 canonical / realpath / 保护根检查，且逐级 nofollow。

两条必须成立的合同：

1. 「先复核、再创建」的顺序不可颠倒。`mkdir -p` / `makedirs` 会顺着**已存在**的
   符号链接、junction、reparse point 把后面几层建到上传根之外；等到创建之后再
   `realpath` 判越界，目标机上已经多了一串目录（写盘已经发生，拒绝来得太晚）。
2. 逐级判定要能定位到具体哪一层：第 2 层是链接、指到根外，就应在第 2 层拦下，
   而不是只给一句「解析后不在根内」。

本文件前半是本机（`_deliver_local`）的真实文件系统用例，后半是目标机
（`_deliver_upload` 的 SFTP 通道）用替身记录调用顺序的用例。
"""

import asyncio
import os
from pathlib import Path
from typing import Any

import pytest

from dfc.services.node import upload


# --------------------------------------------------------------------------- #
# 本机：真实符号链接
# --------------------------------------------------------------------------- #
def _local_env(monkeypatch: pytest.MonkeyPatch, root: Path, staged: Path) -> list[dict[str, Any]]:
    """把 `deliver_upload` 的依赖换成本机落位通道，返回 `_finish` 的调用记录。"""
    finished: list[dict[str, Any]] = []

    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {
            "id": upload_id,
            "node_id": node_id,
            "state": upload.STATE_READY,
            "relative_path": "sub/a.bin",
        }

    async def _find_intent(db: Any, upload_id: str) -> dict[str, Any]:
        return {"upload_id": upload_id}

    async def _load_alive_node(db: Any, node_id: str) -> dict[str, Any]:
        os_name = "windows" if os.name == "nt" else "linux"
        return {"id": node_id, "os": os_name, "ip": "127.0.0.1", "ssh_port": 22}

    async def _finish(db: Any, user: Any, **kwargs: Any) -> dict[str, Any]:
        finished.append(kwargs)
        return {
            "upload_id": kwargs["identifier"],
            "state": kwargs["state"],
            "result_code": kwargs["result_code"],
        }

    monkeypatch.setattr(upload, "_load_row", _load_row)
    monkeypatch.setattr(upload, "_find_intent", _find_intent)
    monkeypatch.setattr(upload.node_service, "load_alive_node", _load_alive_node)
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
    monkeypatch.setattr(upload, "_is_local_node", lambda row: True)
    return finished


def _relative(monkeypatch: pytest.MonkeyPatch, relative: str) -> None:
    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {"id": upload_id, "node_id": node_id, "state": upload.STATE_READY, "relative_path": relative}

    monkeypatch.setattr(upload, "_load_row", _load_row)


def _try_symlink(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:  # pragma: no cover - 平台能力问题
        pytest.skip(f"本机无法创建目录符号链接（{type(exc).__name__}: {exc}）")


def test_local_landing_refuses_through_a_linked_level_before_creating_anything(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """链接层指向根外时，根外一个目录都不许被建出来（顺序：先逐级复核、再 mkdir）。"""
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _try_symlink(root / "link", outside)
    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"payload")

    _local_env(monkeypatch, root, staged)
    _relative(monkeypatch, "link/deep/a.bin")

    result = asyncio.run(upload.deliver_upload(None, "n1", "u1"))

    assert result["state"] == upload.STATE_FAILED
    assert result["result_code"] == "common.bad_param"
    # 关键断言：根外没有被创建出 link 之后的层级
    assert not (outside / "deep").exists()
    # 根内也没有留下垃圾
    assert not (root / "link" / "deep").exists()


def test_local_landing_still_lands_a_normal_relative_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """正向基线：不带链接的普通相对路径照常落位（复核不改变成功路径）。"""
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"payload")

    finished = _local_env(monkeypatch, root, staged)

    result = asyncio.run(upload.deliver_upload(None, "n1", "u1"))

    assert result["state"] == upload.STATE_COMMITTED
    assert (root / "sub" / "a.bin").read_bytes() == b"payload"
    assert finished[0]["keep_staging"] is False


# --------------------------------------------------------------------------- #
# 目标机（SFTP）：调用顺序
# --------------------------------------------------------------------------- #
class _RecordingTransport:
    """记录调用顺序；`lstat`/`realpath` 把 `link` 层解析到根外。"""

    def __init__(self) -> None:
        self.ops: list[tuple[str, str]] = []
        self.removed: list[str] = []
        self.closed = False

    async def lstat(self, path: str) -> dict[str, Any] | None:
        self.ops.append(("lstat", path))
        if path.rstrip("/").endswith("/nonexistent"):
            return None
        return {"is_link": path.replace("\\", "/").rstrip("/").endswith("/link")}

    async def realpath(self, path: str) -> str:
        self.ops.append(("realpath", path))
        normalised = path.replace("\\", "/").rstrip("/")
        if normalised.endswith("/link"):
            return "/etc"
        return path

    async def ensure_dir(self, path: str) -> None:
        self.ops.append(("ensure_dir", path))

    async def put_file(self, remote: str, local: Path) -> None:
        self.ops.append(("put_file", remote))

    async def commit_no_replace(self, temp: str, final: str) -> None:
        self.ops.append(("commit", final))

    async def remove(self, path: str) -> None:
        self.removed.append(path)

    async def close(self) -> None:
        self.closed = True


def _remote_env(
    monkeypatch: pytest.MonkeyPatch,
    transport: _RecordingTransport,
    staged: Path,
    *,
    root: str,
    relative: str = "link/deep/a.txt",
) -> list[dict[str, Any]]:
    finished: list[dict[str, Any]] = []

    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {"id": upload_id, "node_id": node_id, "state": upload.STATE_READY, "relative_path": relative}

    async def _find_intent(db: Any, upload_id: str) -> dict[str, Any]:
        return {"upload_id": upload_id}

    async def _load_alive_node(db: Any, node_id: str) -> dict[str, Any]:
        return {"id": node_id, "os": "linux", "ip": "10.0.0.9", "ssh_port": 22}

    async def _load_credentials(db: Any, node_id: str, *, keyring: Any = None) -> tuple[str, str]:
        return ("u", "p")

    async def _finish(db: Any, user: Any, **kwargs: Any) -> dict[str, Any]:
        finished.append(kwargs)
        return {
            "upload_id": kwargs["identifier"],
            "state": kwargs["state"],
            "result_code": kwargs["result_code"],
        }

    async def _factory(target: Any, **kwargs: Any) -> Any:  # noqa: ARG001
        return transport

    monkeypatch.setattr(upload, "_load_row", _load_row)
    monkeypatch.setattr(upload, "_find_intent", _find_intent)
    monkeypatch.setattr(upload.node_service, "load_alive_node", _load_alive_node)
    monkeypatch.setattr(upload.node_service, "load_credentials", _load_credentials)
    monkeypatch.setattr(upload, "_finish", _finish)
    monkeypatch.setattr(upload, "staging_path", lambda upload_id: staged)
    monkeypatch.setattr(upload, "upload_roots", lambda row: [root])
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
    monkeypatch.setattr(upload, "_known_hosts", lambda: "/etc/dfc/known_hosts")
    monkeypatch.setattr(upload, "open_sftp_transport", _factory)
    return finished


def test_sftp_checks_each_level_before_creating_the_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`ensure_dir` 之前必须先逐级 `lstat`/`realpath`；越界时目录一秒都不许建。"""
    root = "/srv/dfc/uploads"
    transport = _RecordingTransport()
    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"payload")

    _remote_env(monkeypatch, transport, staged, root=root)

    result = asyncio.run(asyncio.wait_for(upload.deliver_upload(None, "n1", "u1"), timeout=10.0))

    kinds = [kind for kind, _ in transport.ops]
    assert "ensure_dir" not in kinds, transport.ops
    assert "put_file" not in kinds
    # 逐级判定：根、link 层都被看过，且判定发生在创建之前
    assert ("lstat", root) in transport.ops
    assert ("lstat", f"{root}/link") in transport.ops
    assert result["state"] == upload.STATE_FAILED
    assert result["result_code"] == "common.bad_param"


def test_a_missing_level_stops_the_walk_without_deciding_from_a_guess(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """中间层级不存在时，逐级复核停在那一层（不解析、也不当作越界），随后正常创建。"""
    root = "/srv/dfc/uploads"
    transport = _RecordingTransport()
    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"payload")

    _remote_env(monkeypatch, transport, staged, root=root, relative="nonexistent/sub/a.txt")

    result = asyncio.run(asyncio.wait_for(upload.deliver_upload(None, "n1", "u1"), timeout=10.0))

    kinds = [kind for kind, path in transport.ops]
    assert "ensure_dir" in kinds, transport.ops
    # 建目录之前已经有 lstat/realpath（顺序断言）
    ensure_index = kinds.index("ensure_dir")
    assert "realpath" in kinds[:ensure_index]
    assert result["state"] == upload.STATE_COMMITTED


# --------------------------------------------------------------------------- #
# 纯函数：逐级前缀与 ancestor 判定
# --------------------------------------------------------------------------- #
def test_ancestor_levels_is_literal_and_platform_aware() -> None:
    assert upload._ancestor_levels("/srv/up", "/srv/up/a/b") == ["/srv/up", "/srv/up/a", "/srv/up/a/b"]
    assert upload._ancestor_levels("C:/up", "C:/up/a/b", windows=True) == ["C:/up", "C:/up/a", "C:/up/a/b"]
    # 不在根下 ⇒ 空（交给 `_assert_contained` 的报错口径）
    assert upload._ancestor_levels("/srv/up", "/etc/passwd") == []


def test_level_check_stops_at_the_escaping_level(tmp_path: Path) -> None:
    """`_assert_levels_contained` 直接判：链接层越界即拒，且不触达更深的层级。"""
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _try_symlink(root / "link", outside)

    resolution = {str(root / "link"): str(outside)}
    touched: list[str] = []

    def _is_link(path: str) -> bool:
        touched.append(path)
        return Path(path).is_symlink()

    with pytest.raises(Exception) as caught:
        upload._assert_levels_contained(
            str(root),
            str(root / "link" / "deep" / "a.bin"),
            exists=os.path.lexists,
            is_link=_is_link,
            resolve=lambda path: resolution.get(path, os.path.realpath(path)),
        )
    assert "common.bad_param" in str(getattr(caught.value, "err", caught.value))
    # 越界后不再往下看
    assert str(root / "link" / "deep") not in touched


def test_level_check_requires_the_root_to_exist(tmp_path: Path) -> None:
    missing_root = tmp_path / "not-there"
    with pytest.raises(Exception) as caught:
        upload._assert_local_levels_contained(str(missing_root), str(missing_root / "a"))
    assert "common.bad_param" in str(getattr(caught.value, "err", caught.value))
