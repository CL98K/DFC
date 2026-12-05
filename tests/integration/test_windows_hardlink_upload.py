"""C2 / task-16：本机 Windows 上传落位——NTFS 硬链接零拷贝 + 跨卷回退复制 + 失败清理。

设计依据（逐条对应）：

- `dfc/services/node/upload.py` 约束 4：禁覆盖，先写同目录临时文件再用原子 no-replace
  落位；已存在抛 `UploadExistsError` → 409，原文件一个字节都不动。
- `dfc/services/node/local_landing.py::place_local_file`：同卷 `os.link` 零拷贝；
  跨卷（EXDEV）/ 文件系统不支持硬链接（ENOTSUP…）回退为复制；任何失败只清理自己产出的
  临时文件，不留半成品、不覆盖既有文件。
- `dfc/services/node/upload.py::_deliver_local`：目标节点就是**控制面本机**（同地址 +
  同平台）时走 `place_local_file`，不建 SFTP 连接。

验证边界（如实标注，不掩盖）：

- 跨卷用例需要第二块可写卷。本机有 `D:`，用例真跑（真实 `errno.EXDEV`）；在只有单卷的
  机器上该用例会以「环境受限：无第二可写卷」的明确理由 skip，而不是伪造 errno 冒充通过。
- 另有「注入 EXDEV」的用例，用注入模拟硬链接不可用来覆盖回退复制与最末兜底分支，与
  真实跨卷用例互相独立。
- 真 SFTP 远端投送不在本文件覆盖（见 `tests/integration/test_node_upload_api.py`，本机无
  asyncssh）；本文件只覆盖**本机落位**路径。
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import pytest

import support
from dfc.services.node import credentials as credential_service
from dfc.services.node import local_landing, upload as upload_service
from dfc.store.pg import Database

API_PREFIX = "/api/v1"
NODE_USERNAME = "root"
NODE_PASSWORD = "S3cret#NodePw"

_WINDOWS = os.name == "nt"


# --------------------------------------------------------------------------- 造数帮手


async def _db(dsn: str) -> Database:
    database = Database(dsn, name="dfc-test-windows-hardlink", min_size=1, max_size=2)
    await database.open()
    return database


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    database = await _db(dsn)
    try:
        await database.execute(sql, params)
    finally:
        await database.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> Any:
    database = await _db(dsn)
    try:
        return await database.fetch_one(sql, params)
    finally:
        await database.close()


def _key() -> str:
    return str(uuid.uuid4())


async def _seed_node(dsn: str, node_id: str, ip: str, *, os_name: str, arch: str) -> str:
    username_cipher, password_cipher = credential_service.encrypt_pair(
        node_id=node_id,
        username=NODE_USERNAME,
        password=NODE_PASSWORD,
        keyring=support.KEYRING,
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, os, arch, install_dir, "
        "os_username_cipher, os_password_cipher) "
        "VALUES (%s, %s, %s, 'online', now(), %s, %s, '/opt/dfc/nats', %s, %s)",
        (node_id, node_id, ip, os_name, arch, username_cipher, password_cipher),
    )
    return node_id


def _configure(
    monkeypatch: pytest.MonkeyPatch,
    node_id: str,
    staging: Path,
    root: Path,
    *,
    max_bytes: int = 4096,
    # 部署合同给的是闭区间（《部署与运维》§3.1）：暂存额度下界 1 MiB，越界即 503
    # common.not_ready。这里取区间下界，既满足 ≥max_bytes 的交叉校验，也不放大用例开销。
    max_staging: int = 1024 * 1024,
    max_concurrent: int = 2,
) -> None:
    staging.mkdir(parents=True, exist_ok=True)
    root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv(
        upload_service.UPLOAD_ROOTS_ENV, json.dumps({node_id: [str(root)]}, ensure_ascii=False)
    )
    monkeypatch.setenv(upload_service.UPLOAD_MAX_BYTES_ENV, str(max_bytes))
    monkeypatch.setenv(upload_service.UPLOAD_MAX_CONCURRENT_ENV, str(max_concurrent))
    monkeypatch.setenv(upload_service.UPLOAD_TIMEOUT_ENV, "30")
    monkeypatch.setenv(upload_service.UPLOAD_MAX_STAGING_BYTES_ENV, str(max_staging))
    monkeypatch.setenv(upload_service.UPLOAD_STAGING_ENV, str(staging))


async def _create(
    api: support.Api, token: str, node_id: str, *, path: str, payload: bytes
) -> support.Response:
    body = {
        "path": path,
        "size_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }
    return await api.post(
        f"/nodes/{node_id}/uploads", token=token, body=body, idempotency_key=_key()
    )


async def _put_content(
    api: support.Api, token: str, node_id: str, upload_id: str, payload: bytes
) -> int:
    response = await api._client.fetch(  # noqa: SLF001 - 只为发 octet-stream
        api.base_url + API_PREFIX + f"/nodes/{node_id}/uploads/{upload_id}/content",
        method="PUT",
        body=payload,
        headers={
            "Content-Type": "application/octet-stream",
            "Authorization": f"Bearer {token}",
        },
        raise_error=False,
    )
    return response.code


async def _complete(
    api: support.Api, token: str, node_id: str, upload_id: str
) -> support.Response:
    return await api.post(
        f"/nodes/{node_id}/uploads/{upload_id}/complete",
        token=token,
        body={},
        idempotency_key=_key(),
    )


async def _row(dsn: str, upload_id: str) -> Any:
    return await _fetch_one(
        dsn,
        "SELECT id, node_id, relative_path, size_bytes, sha256, state, completed_at, "
        "result_code FROM dfc_node_upload WHERE id = %s",
        (upload_id,),
    )


def _staged(staging: Path, upload_id: str) -> Path:
    return staging / f"{upload_service._TEMP_PREFIX}{upload_id}{upload_service._TEMP_SUFFIX}"


def _run(scenario: Any, *args: Any) -> None:
    support.run(lambda: scenario(*args))


def _no_sftp(*_a: Any, **_k: Any) -> Any:
    raise AssertionError("本机落位不得打开 SFTP 传输")


def _second_volume_root(primary: Path) -> Path | None:
    """找一块与 `primary` 不同盘符的可写卷，返回其上新建的临时目录；找不到返回 None。"""
    if not _WINDOWS:
        return None
    primary_drive = os.path.splitdrive(str(primary))[0].rstrip(":\\/").upper()
    for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ":
        drive = f"{letter}:\\"
        if not primary_drive or letter.upper() == primary_drive:
            continue
        if not os.path.isdir(drive):
            continue
        candidate = Path(drive) / f"dfc-hardlink-crossvol-{uuid.uuid4().hex}"
        try:
            candidate.mkdir(parents=True, exist_ok=False)
        except OSError:
            continue
        return candidate
    return None


def _part_files(directory: Path) -> list[str]:
    return [
        name
        for name in os.listdir(directory)
        if name.startswith(local_landing._TEMP_PREFIX) or name.endswith(local_landing._TEMP_SUFFIX)
    ]


# --------------------------------------------------------------------------- place_local_file 单测


def test_hardlink_same_volume_is_zero_copy(tmp_path: Path) -> None:
    """同卷：返回 hardlink、共享 inode、nlink==2，字节一致（零拷贝）。"""
    staged = tmp_path / "staged.bin"
    payload = b"zero-copy-payload" * 64
    staged.write_bytes(payload)
    directory = tmp_path / "uploads"
    directory.mkdir()
    target = directory / "app.bin"

    method = local_landing.place_local_file(staged, target)

    assert method == "hardlink"
    assert target.read_bytes() == payload
    assert staged.stat().st_ino == target.stat().st_ino
    assert staged.stat().st_nlink == 2
    assert staged.stat().st_size == len(payload)
    assert _part_files(directory) == []


def test_existing_target_is_not_overwritten(tmp_path: Path) -> None:
    """目标已存在：抛 FileExistsError，原文件一个字节都不动，不留临时残留。"""
    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"new-bytes")
    directory = tmp_path / "uploads"
    directory.mkdir()
    target = directory / "app.bin"
    original = b"original-bytes-must-survive"
    target.write_bytes(original)

    with pytest.raises(FileExistsError):
        local_landing.place_local_file(staged, target)

    assert target.read_bytes() == original
    assert _part_files(directory) == []
    assert staged.read_bytes() == b"new-bytes"


def test_cross_volume_falls_back_to_copy(tmp_path: Path) -> None:
    """跨卷（真实 EXDEV）：回退复制，返回 copy、inode 不同、字节一致、无临时残留。"""
    other = _second_volume_root(tmp_path)
    if other is None:
        pytest.skip("环境受限：本机没有第二块可写卷，无法构造真实跨卷（EXDEV）用例")
    try:
        staged = tmp_path / "staged.bin"
        payload = b"cross-volume-bytes" * 128
        staged.write_bytes(payload)
        target = other / "app.bin"

        method = local_landing.place_local_file(staged, target)

        assert method == "copy"
        assert target.read_bytes() == payload
        # 复制是独立 inode，不共享暂存文件；暂存原样保留（由调用方按上传语义处置）。
        assert staged.stat().st_ino != target.stat().st_ino
        assert staged.read_bytes() == payload
        assert _part_files(other) == []
    finally:
        shutil.rmtree(other, ignore_errors=True)


def test_link_unavailable_falls_back_to_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """硬链接不可用（注入 EXDEV，覆盖不支持硬链接/跨卷机器）：回退复制且字节正确。"""
    def _raise_exdev(src: Any, dst: Any, *args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EXDEV, "模拟跨卷：不支持硬链接")

    monkeypatch.setattr(os, "link", _raise_exdev)

    staged = tmp_path / "staged.bin"
    payload = b"fallback-copy-bytes" * 32
    staged.write_bytes(payload)
    directory = tmp_path / "uploads"
    directory.mkdir()
    target = directory / "app.bin"

    method = local_landing.place_local_file(staged, target)

    assert method == "copy"
    assert target.read_bytes() == payload
    assert _part_files(directory) == []


def test_copy_failure_leaves_no_partial_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """复制中途失败：抛错、目标不存在、无临时残留、暂存原样保留（不留半成品）。"""
    def _raise_exdev(src: Any, dst: Any, *args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EXDEV, "模拟跨卷：不支持硬链接")

    def _boom(source: Path, destination: Path) -> None:
        # 先写一部分再失败，模拟磁盘写满/中断
        with open(destination, "wb") as out:
            out.write(b"half-written-garbage")
        raise OSError(errno.ENOSPC, "模拟磁盘写满")

    monkeypatch.setattr(os, "link", _raise_exdev)
    monkeypatch.setattr(local_landing, "_copy_stream", _boom)

    staged = tmp_path / "staged.bin"
    payload = b"never-fully-landed" * 16
    staged.write_bytes(payload)
    directory = tmp_path / "uploads"
    directory.mkdir()
    target = directory / "app.bin"

    with pytest.raises(OSError):
        local_landing.place_local_file(staged, target)

    assert not target.exists(), "失败落位不得留下目标文件（半成品）"
    assert _part_files(directory) == [], "失败落位不得留下临时文件"
    assert staged.read_bytes() == payload, "暂存文件不得被失败落位破坏"


def test_existing_target_in_copy_path_is_not_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """回退复制路径上目标已存在：同样抛 FileExistsError，原文件不动、无残留。"""
    def _raise_exdev(src: Any, dst: Any, *args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EXDEV, "模拟跨卷：不支持硬链接")

    monkeypatch.setattr(os, "link", _raise_exdev)

    staged = tmp_path / "staged.bin"
    staged.write_bytes(b"new-bytes")
    directory = tmp_path / "uploads"
    directory.mkdir()
    target = directory / "app.bin"
    original = b"original-in-copy-path"
    target.write_bytes(original)

    with pytest.raises(FileExistsError):
        local_landing.place_local_file(staged, target)

    assert target.read_bytes() == original
    assert _part_files(directory) == []


# --------------------------------------------------------------------------- 端到端（真 HTTP API + 真 PG）


async def _case_local_hardlink(
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    staging: Path,
    root: Path,
) -> None:
    """本机 windows 节点：走 place_local_file 硬链接零拷贝，不开 SFTP。"""
    node_id = "node-local-hardlink"
    # 本机地址（回环）+ 与本机相同的 windows/amd64 → 判定为本机节点
    await _seed_node(dsn, node_id, "127.0.0.1", os_name="windows", arch="amd64")
    _configure(monkeypatch, node_id, staging, root)
    # 若误走远端路径，open_sftp_transport 会立即失败
    monkeypatch.setattr(upload_service, "open_sftp_transport", _no_sftp)

    methods: list[str] = []
    inode_same: list[bool] = []
    real_place = local_landing.place_local_file

    def _recording_place(staged: Path, target: Path) -> str:
        staged_ino = os.stat(staged).st_ino
        method = real_place(staged, target)
        inode_same.append(os.stat(target).st_ino == staged_ino)
        methods.append(method)
        return method

    monkeypatch.setattr(local_landing, "place_local_file", _recording_place)

    payload = b"local-hardlink-payload" * 32
    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="bundle/app.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        assert await _put_content(api, token, node_id, upload_id, payload) == 202
        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw
        await upload_service.wait_pending_deliveries(timeout=30)

        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_COMMITTED, row
        assert row["result_code"] is None, row

    target = root / "bundle" / "app.bin"
    assert target.read_bytes() == payload
    # 真实证明：用的是硬链接，且落位瞬间与暂存共享同一 inode（零拷贝）
    assert methods == ["hardlink"], methods
    assert inode_same == [True], inode_same
    # 提交后暂存被清理，目标成为唯一链接
    assert target.stat().st_nlink == 1
    assert not _staged(staging, upload_id).exists()
    assert _part_files(root / "bundle") == []


def test_api_local_node_lands_via_hardlink(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(
        _case_local_hardlink,
        api_db,
        monkeypatch,
        tmp_path / "staging",
        tmp_path / "uploads",
    )


async def _case_local_cross_volume(
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    staging: Path,
    root: Path,
) -> None:
    """本机 windows 节点 + 上传根在第二块卷：落位回退为复制，仍 committed。"""
    node_id = "node-local-crossvol"
    await _seed_node(dsn, node_id, "127.0.0.1", os_name="windows", arch="amd64")
    _configure(monkeypatch, node_id, staging, root)
    monkeypatch.setattr(upload_service, "open_sftp_transport", _no_sftp)

    methods: list[str] = []
    inode_same: list[bool] = []
    real_place = local_landing.place_local_file

    def _recording_place(staged: Path, target: Path) -> str:
        staged_ino = os.stat(staged).st_ino
        method = real_place(staged, target)
        inode_same.append(os.stat(target).st_ino == staged_ino)
        methods.append(method)
        return method

    monkeypatch.setattr(local_landing, "place_local_file", _recording_place)

    payload = b"local-crossvol-payload" * 32
    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="app.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        assert await _put_content(api, token, node_id, upload_id, payload) == 202
        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw
        await upload_service.wait_pending_deliveries(timeout=30)

        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_COMMITTED, row
        assert row["result_code"] is None, row

    target = root / "app.bin"
    assert target.read_bytes() == payload
    assert methods == ["copy"], methods
    assert inode_same == [False], inode_same
    assert _part_files(root) == []


def test_api_local_node_cross_volume_copies(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    other = _second_volume_root(tmp_path)
    if other is None:
        pytest.skip("环境受限：本机没有第二块可写卷，无法构造真实跨卷（EXDEV）端到端用例")
    try:
        _run(
            _case_local_cross_volume,
            api_db,
            monkeypatch,
            tmp_path / "staging",
            other / "uploads",
        )
    finally:
        shutil.rmtree(other, ignore_errors=True)


async def _case_local_existing_target(
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    staging: Path,
    root: Path,
) -> None:
    """本机落位遇目标已存在：failed + node.upload_exists，原文件不动，暂存清理。"""
    node_id = "node-local-exists"
    await _seed_node(dsn, node_id, "127.0.0.1", os_name="windows", arch="amd64")
    _configure(monkeypatch, node_id, staging, root)
    monkeypatch.setattr(upload_service, "open_sftp_transport", _no_sftp)

    original = b"pre-existing-target-bytes"
    target = root / "bundle" / "app.bin"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(original)

    payload = b"upload-that-must-not-overwrite" * 8
    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="bundle/app.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        assert await _put_content(api, token, node_id, upload_id, payload) == 202
        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw
        await upload_service.wait_pending_deliveries(timeout=30)

        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_FAILED, row
        assert row["result_code"] == upload_service.EXISTS_ERROR, row

    assert target.read_bytes() == original, "已存在目标不得被覆盖"
    assert not _staged(staging, upload_id).exists()
    assert _part_files(target.parent) == []


def test_api_local_node_existing_target_not_overwritten(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(
        _case_local_existing_target,
        api_db,
        monkeypatch,
        tmp_path / "staging",
        tmp_path / "uploads",
    )
