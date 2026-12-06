"""`dfc-resource-mmap-v1` 派生产物的合同回归（架构 `:248` / §3.2.1、§3.2.4）。

审计与设计侧结论：派生产物必须是「`rows.bin`（规范 MessagePack 行数组字节）+
`offsets.bin`（N+1 小端 uint64 行偏移）+ JCS `manifest.json`」的版本目录，旧 `DFCMATL1`
单文件不再是并列可选合同。这里把合同的每条可观察性质写成断言：

1. 目录布局与只读权限；
2. manifest 是 JCS 字节、键集合精确、计数/大小是无前导零十进制字符串、files 按名字
   UTF-8 字节序排序且不含 manifest 自己、indexes 为显式空数组；
3. offsets 语义：N+1 个小端 uint64、首 0、末等于 `rows.bin` 长度、其余严格递增；
   `rows.bin` 的每段能被 MessagePack 解成「按冻结列序的数组」；
4. 空资源只有偏移 0；
5. 旧 `DFCMATL1` 单文件产物失败关闭，且材料（文件字节）原样保留、不被迁移或删除；
6. offsets/rows 被改一个字节，打开即失败。
"""

from __future__ import annotations

import os
import stat
import struct

import msgpack
import pytest

from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, materialize as mat

ROWS = [
    {"city": "北京", "n": 1, "ok": True},
    {"city": "上海", "n": 2, "ok": None},
]
_OFFSET = struct.Struct("<Q")


def _materialize(directory, *, rows=None, keep=True):
    snap = codec.pack(ROWS if rows is None else rows)
    handle = mat.materialize(
        snap.payload,
        resource_id="res-contract",
        version_id="ver-contract",
        sha256=snap.sha256,
        size_bytes=snap.size_bytes,
        columns=snap.columns,
        directory=str(directory),
        keep=keep,
    )
    return handle, snap


def _manifest(path):
    with open(os.path.join(path, mat.MANIFEST_FILE), "rb") as handle:
        raw = handle.read()
    return raw, jsonx.loads_strict(raw)


def test_layout_is_version_directory_with_readonly_files(tmp_path):
    handle, _ = _materialize(tmp_path)
    path = handle.mmap_path
    try:
        assert os.path.isdir(path), "产物必须是版本目录，而不是单文件"
        assert sorted(os.listdir(path)) == sorted(
            [mat.ROWS_FILE, mat.OFFSETS_FILE, mat.META_FILE, mat.MANIFEST_FILE]
        )
        for name in os.listdir(path):
            mode = stat.S_IMODE(os.stat(os.path.join(path, name)).st_mode)
            assert mode & 0o222 == 0, f"{name} 必须只读，实际 {oct(mode)}"
        directory_mode = stat.S_IMODE(os.stat(path).st_mode)
        assert directory_mode & 0o222 == 0
    finally:
        handle.close()


def test_manifest_is_jcs_with_exact_keys_and_decimal_strings(tmp_path):
    handle, snap = _materialize(tmp_path)
    path = handle.mmap_path
    try:
        raw, manifest = _manifest(path)
        # JCS：用同一实现重新序列化必须逐字节相同
        assert jsonx.canonical_bytes(manifest) == raw
        assert set(manifest) == {
            "format",
            "codec_version",
            "schema_sha256",
            "payload_sha256",
            "payload_size",
            "row_count",
            "files",
            "indexes",
        }
        assert manifest["format"] == "dfc-resource-mmap-v1"
        assert manifest["codec_version"] == "dfc-resource-pickle5-v1"
        assert manifest["payload_sha256"] == snap.sha256
        assert manifest["indexes"] == []
        assert manifest["payload_size"] == str(snap.size_bytes)
        assert manifest["row_count"] == str(len(ROWS))
        for entry in manifest["files"]:
            size = entry["size"]
            assert isinstance(size, str) and size.isdigit() and not (
                len(size) > 1 and size.startswith("0")
            ), f"文件大小必须是无前导零十进制字符串，实际 {size!r}"
            assert len(entry["sha256"]) == 64
        names = [entry["name"] for entry in manifest["files"]]
        assert names == sorted(names, key=lambda value: value.encode("utf-8"))
        assert set(names) == {mat.ROWS_FILE, mat.OFFSETS_FILE, mat.META_FILE}
        assert mat.MANIFEST_FILE not in names, "manifest 自身不列入 files"
    finally:
        handle.close()


def test_offsets_are_n_plus_one_little_endian_and_rows_are_arrays(tmp_path):
    handle, _ = _materialize(tmp_path)
    path = handle.mmap_path
    try:
        _, manifest = _manifest(path)
        rows_blob = open(os.path.join(path, mat.ROWS_FILE), "rb").read()
        offsets_blob = open(os.path.join(path, mat.OFFSETS_FILE), "rb").read()
        assert len(offsets_blob) == (len(ROWS) + 1) * _OFFSET.size
        values = [_OFFSET.unpack(offsets_blob[i * 8:(i + 1) * 8])[0] for i in range(len(ROWS) + 1)]
        assert values[0] == 0
        assert values[-1] == len(rows_blob)
        assert all(values[i] < values[i + 1] for i in range(len(ROWS)))
        sizes = {entry["name"]: entry["size"] for entry in manifest["files"]}
        assert sizes[mat.ROWS_FILE] == str(len(rows_blob))
        assert sizes[mat.OFFSETS_FILE] == str(len(offsets_blob))
        columns = handle.columns
        for index, row in enumerate(ROWS):
            blob = rows_blob[values[index]:values[index + 1]]
            decoded = msgpack.unpackb(blob, raw=False)
            assert isinstance(decoded, list), "每行必须是规范的 MessagePack 行数组"
            assert [row[name] for name in columns] == decoded
    finally:
        handle.close()


def test_empty_resource_has_single_zero_offset(tmp_path):
    handle, _ = _materialize(tmp_path, rows=[])
    path = handle.mmap_path
    try:
        assert handle.row_count == 0
        rows_blob = open(os.path.join(path, mat.ROWS_FILE), "rb").read()
        offsets_blob = open(os.path.join(path, mat.OFFSETS_FILE), "rb").read()
        assert rows_blob == b""
        assert offsets_blob == _OFFSET.pack(0)
        assert list(handle.iter_rows()) == []
    finally:
        handle.close()


def test_legacy_dfcmtl1_artifact_fails_closed_and_keeps_bytes(tmp_path):
    legacy = os.path.join(str(tmp_path), "legacy.mmap")
    blob = b"DFCMATL1" + struct.pack("<IIQQ", 2, 1, 0, 0)
    with open(legacy, "wb") as writer:
        writer.write(blob)
    with pytest.raises(ApiError) as excinfo:
        mat.open_artifact(legacy)
    # §8.2.3：历史格式单列为 `resource.materialize_corrupt`，文案指向离线 consolidate 清单
    assert excinfo.value.err == "resource.materialize_corrupt"
    assert mat.LEGACY_HINT in excinfo.value.message
    # 失败关闭：不迁移、不删除、不改写历史材料
    assert open(legacy, "rb").read() == blob


@pytest.mark.parametrize("target", [mat.OFFSETS_FILE, mat.ROWS_FILE])
def test_tampered_derived_file_is_rejected(tmp_path, target):
    handle, _ = _materialize(tmp_path)
    path = handle.mmap_path
    handle.close()
    victim = os.path.join(path, target)
    try:
        os.chmod(victim, 0o644)
        with open(victim, "r+b") as handle_file:
            handle_file.seek(-1, os.SEEK_END)
            last = handle_file.read(1)
            handle_file.seek(-1, os.SEEK_END)
            handle_file.write(bytes([last[0] ^ 0xFF]))
        with pytest.raises(ApiError):
            mat.open_artifact(path)
    finally:
        mat._unlink_quiet(path)
