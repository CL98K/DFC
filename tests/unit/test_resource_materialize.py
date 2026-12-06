"""`dfc.runtime.resources.materialize` 的单测（D-160 / §3.2.1、§3.2.4）。

只读物化是执行面读资源数据的唯一路径，所以这里把「设计承诺的每条性质」逐条按成断
言，而不是只测 happy path：

1. 往返：落盘产物能读回全部行，`row_count` / `columns` / `digest` 与源快照一致；
2. 随机访问与全量扫描一致（`read_row(i)` 与 `iter_rows()` 走同一批字节）；
3. 摘要同字节同值、改一字节就变值；登记指纹不符时**落盘前**就停（失败即无产物）；
4. 产物只读：文件模式 0o444，追加/读写打开均被拒，只读映射自身不可写（§3.2.1）；
5. 目录里不残留临时文件，产物只在完整时出现（原子就绪，§3.2.4）；
6. 同一版本重复准备复用同一份产物、不重写，旧句柄继续可读（§3.2.5「保持旧句柄可用」）；
7. 坏产物（改一字节 / 截断）打开时被发现，不静默读脏数据；
8. 默认目录不在仓库里，且 `DFC_RESOURCE_MMAP_DIR` 优先；
9. 登记列之外出现新列 → 失败（§3.2.5 步骤 3 严格核对字段身份）；
10. 越界 `IndexError`、关闭后读 `ValueError`；`close()` 幂等；
11. payload 也可以给「已落盘的文件路径」；空 payload 直接失败；
12. 生命周期：未 retain 的产物 close 即删、`cleanup_unpinned` 跳过 retain 与仍打开的；
13. 失败文案脱敏：不含路径、不含异常类名（`dfc/common/errors.py` §3.3）。
"""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
from pathlib import Path

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, materialize as mat

ROWS = [
    {"city": "北京", "n": 1, "ok": True},
    {"city": "上海", "n": 2, "ok": False},
    {"city": "广州", "n": 3, "ok": None},
    {"city": "深圳", "n": 4, "ok": True},
]


def _snapshot(rows=None):
    return codec.pack(ROWS if rows is None else rows)


def _files(directory):
    """目录里除 conftest 的 `import-scratch` 之外的条目（那个目录不是本模块写的）。"""
    return sorted(
        path.name for path in Path(directory).iterdir() if path.name != "import-scratch"
    )


def _materialize(directory, *, rows=None, keep=False, resource_id="r1", version_id="rv1", **kwargs):
    snap = _snapshot(rows)
    return mat.materialize(
        snap.payload,
        resource_id=resource_id,
        version_id=version_id,
        sha256=kwargs.pop("sha256", snap.sha256),
        size_bytes=kwargs.pop("size_bytes", snap.size_bytes),
        columns=kwargs.pop("columns", snap.columns),
        directory=str(directory),
        keep=keep,
        **kwargs,
    ), snap


# 1 ------------------------------------------------------------------ 往返
def test_roundtrip_matches_snapshot(tmp_path):
    handle, snap = _materialize(tmp_path)
    try:
        assert handle.row_count == len(ROWS)
        assert handle.columns == ("city", "n", "ok")
        assert handle.digest == snap.sha256
        assert handle.size_bytes == snap.size_bytes
        assert list(handle.iter_rows()) == ROWS
        assert handle.column_types["n"] == ["int"]
        assert handle.column_types["ok"] == ["bool", "null"]
        assert os.path.exists(handle.mmap_path)
    finally:
        handle.close()


# 2 ------------------------------------------------------- 随机访问 vs 全扫
def test_random_access_matches_full_scan(tmp_path):
    handle, _ = _materialize(tmp_path)
    try:
        scanned = list(handle.iter_rows())
        for index, expected in enumerate(scanned):
            assert handle.read_row(index) == expected
        # 负数索引与正向一致
        assert handle.read_row(-1) == scanned[-1]
        assert handle.read_row(-len(scanned)) == scanned[0]
    finally:
        handle.close()


# 3 ------------------------------------------------------------ 摘要与指纹
def test_digest_same_bytes_same_value_and_one_byte_changes_it(tmp_path):
    handle_a, snap = _materialize(tmp_path)
    handle_b, _ = _materialize(tmp_path, resource_id="r2", version_id="rv2")
    try:
        assert handle_a.digest == handle_b.digest == snap.sha256
        assert handle_a.index_digest == handle_b.index_digest
        assert handle_a.rows_digest == handle_b.rows_digest
    finally:
        handle_a.close()
        handle_b.close()

    tampered = bytearray(snap.payload)
    tampered[-1] ^= 0xFF
    assert codec.digest(bytes(tampered)) != snap.sha256


def test_registered_fingerprint_mismatch_stops_before_writing(tmp_path):
    snap = _snapshot()
    with pytest.raises(ApiError) as excinfo:
        mat.materialize(
            snap.payload,
            resource_id="r1",
            version_id="rv1",
            sha256="0" * 64,
            size_bytes=snap.size_bytes,
            columns=snap.columns,
            directory=str(tmp_path),
        )
    assert excinfo.value.err == "common.internal_error"
    assert "校验未通过" in (excinfo.value.message or "")
    # 校验失败不该在磁盘上留下任何产物（哪怕是临时文件）
    assert _files(tmp_path) == []

    with pytest.raises(ApiError) as size_error:
        mat.materialize(
            snap.payload,
            resource_id="r1",
            version_id="rv1",
            sha256=snap.sha256,
            size_bytes=snap.size_bytes + 1,
            columns=snap.columns,
            directory=str(tmp_path),
        )
    assert size_error.value.err == "common.internal_error"


# 4 ---------------------------------------------------------------- 只读
def test_artifact_is_read_only(tmp_path):
    handle, _ = _materialize(tmp_path, keep=True)
    try:
        mode = stat.S_IMODE(os.stat(handle.mmap_path).st_mode)
        assert mode & 0o222 == 0, f"产物必须是只读的，实际 {oct(mode)}"
        with pytest.raises(OSError):
            open(handle.mmap_path, "ab").close()
        with pytest.raises(OSError):
            open(handle.mmap_path, "r+b").close()
        # 只读映射自身不可写（Python 层面也拒绝）
        with pytest.raises((TypeError, ValueError)):
            handle._mm[0:1] = b"X"
    finally:
        handle.close()


# 5 ---------------------------------------------------------- 无临时残留
def test_no_temp_leftovers(tmp_path):
    handle, _ = _materialize(tmp_path)
    handle.close()
    files = _files(tmp_path)
    assert files == [], f"close 后不该留下任何文件，实际 {files}"

    kept, _ = _materialize(tmp_path, keep=True, version_id="rv-keep", resource_id="r-keep")
    try:
        names = _files(tmp_path)
        assert names == [os.path.basename(kept.mmap_path)]
        assert not [name for name in names if name.startswith(".dfc-mat-")]
    finally:
        kept.close()


# 6 -------------------------------------------------------- 同版本复用
def test_same_version_reuses_artifact_and_keeps_old_handle(tmp_path):
    first, _ = _materialize(tmp_path)
    path = first.mmap_path
    before = os.stat(path)
    second, _ = _materialize(tmp_path)
    try:
        assert second.mmap_path == path
        after = os.stat(path)
        assert (after.st_mtime_ns, after.st_ino) == (before.st_mtime_ns, before.st_ino)
        # 旧句柄仍可读（§3.2.5「保持旧句柄可用」）
        assert list(first.iter_rows()) == ROWS
        assert list(second.iter_rows()) == ROWS
    finally:
        first.close()
        second.close()


def test_new_version_does_not_replace_previous_artifact(tmp_path):
    old, snap = _materialize(tmp_path, version_id="rv-old")
    old_path = old.mmap_path
    new_rows = ROWS + [{"city": "杭州", "n": 5, "ok": True}]
    new, _ = _materialize(tmp_path, rows=new_rows, version_id="rv-new")
    try:
        assert new.mmap_path != old_path
        assert os.path.exists(old_path)
        assert list(old.iter_rows()) == ROWS
        assert list(new.iter_rows()) == new_rows
    finally:
        old.close()
        new.close()
    assert not os.path.exists(old_path)


# 7 -------------------------------------------------------------- 坏产物
def _release_tree(path: str) -> None:
    """把版本目录（0o555/0o444）放开权限后删掉，供坏产物用例收尾。"""
    for name in os.listdir(path):
        os.chmod(os.path.join(path, name), 0o644)
    os.chmod(path, 0o755)
    shutil.rmtree(path, ignore_errors=True)


def test_broken_artifact_is_detected(tmp_path):
    handle, _ = _materialize(tmp_path, keep=True)
    path = handle.mmap_path
    rows = os.path.join(path, mat.ROWS_FILE)
    handle.close()
    try:
        # 行区被改一个字节：manifest 的 rows.bin 摘要对不上
        os.chmod(rows, 0o644)
        with open(rows, "rb") as reader:
            blob = reader.read()
        mutated = bytearray(blob)
        mutated[len(blob) - 1] ^= 0xFF
        with open(rows, "wb") as writer:
            writer.write(bytes(mutated))
        with pytest.raises(ApiError) as excinfo:
            mat.open_artifact(path)
        assert excinfo.value.err == "common.internal_error"
        assert "校验未通过" in (excinfo.value.message or "")

        # 行区被截断：即使跳过摘要复核（verify=False），文件大小与 manifest 不符也要拒
        truncated = path + "-short"
        shutil.copytree(path, truncated)
        short_rows = os.path.join(truncated, mat.ROWS_FILE)
        os.chmod(short_rows, 0o644)
        with open(short_rows, "wb") as writer:
            writer.write(blob[: len(blob) // 2])
        try:
            with pytest.raises(ApiError):
                mat.open_artifact(truncated, verify=False)
        finally:
            _release_tree(truncated)
    finally:
        _release_tree(path)


def test_missing_artifact_reports_desensitised_error(tmp_path):
    with pytest.raises(ApiError) as excinfo:
        mat.open_artifact(str(tmp_path / "nope.mmap"))
    assert excinfo.value.err == "common.internal_error"
    message = excinfo.value.message or ""
    assert str(tmp_path) not in message
    assert "FileNotFoundError" not in message


# 8 ----------------------------------------------------------- 目录与命名
def test_default_directory_honours_env_and_stays_out_of_repo(monkeypatch, tmp_path):
    monkeypatch.delenv(mat.ENV_DIR, raising=False)
    default = mat.default_directory()
    assert default == os.path.join(tempfile.gettempdir(), "dfc-resource-mmap")
    # 产物目录绝不在包目录里（§3.2.1「不得修改源文件」，也不往工作副本里写临时文件）
    package_dir = Path(mat.__file__).resolve().parent
    assert package_dir not in Path(default).resolve().parents

    monkeypatch.setenv(mat.ENV_DIR, str(tmp_path))
    assert mat.default_directory() == str(tmp_path)

    path = mat.artifact_path(resource_id="r/1", version_id="rv 1", sha256="a" * 64)
    assert path.startswith(str(tmp_path))
    name = os.path.basename(path)
    assert "/" not in name and " " not in name and name.endswith(".mmap")
    assert "a" * 16 in name and "rv_1" in name


# 9 ------------------------------------------------------------ 字段身份
def test_unregistered_new_column_fails(tmp_path):
    snap = _snapshot()
    with pytest.raises(ApiError) as excinfo:
        mat.materialize(
            snap.payload,
            resource_id="r1",
            version_id="rv1",
            sha256=snap.sha256,
            size_bytes=snap.size_bytes,
            columns=("city", "n"),
            directory=str(tmp_path),
        )
    assert excinfo.value.err == "common.internal_error"
    assert "字段" in (excinfo.value.message or "")
    assert _files(tmp_path) == []


def test_undecodable_payload_fails(tmp_path):
    with pytest.raises(ApiError) as excinfo:
        mat.materialize(
            b"not-a-pickle",
            resource_id="r1",
            version_id="rv1",
            directory=str(tmp_path),
        )
    assert excinfo.value.err == "common.internal_error"
    assert "不可解码" in (excinfo.value.message or "")


# 10 -------------------------------------------------------- 越界与生命周期
def test_out_of_range_and_closed_handle(tmp_path):
    handle, _ = _materialize(tmp_path)
    with pytest.raises(IndexError):
        handle.read_row(handle.row_count)
    with pytest.raises(IndexError):
        handle.read_row(-(handle.row_count + 1))
    handle.close()
    handle.close()  # 幂等
    assert handle.closed
    with pytest.raises(ValueError):
        handle.read_row(0)
    with pytest.raises(ValueError):
        list(handle.iter_rows())


# 11 ------------------------------------------------------------- 入参形态
def test_payload_can_be_a_file_path(tmp_path):
    snap = _snapshot()
    source = tmp_path / "payload.bin"
    source.write_bytes(snap.payload)
    handle = mat.materialize(
        str(source),
        resource_id="r1",
        version_id="rv1",
        sha256=snap.sha256,
        size_bytes=snap.size_bytes,
        columns=snap.columns,
        directory=str(tmp_path / "out"),
    )
    try:
        assert list(handle.iter_rows()) == ROWS
    finally:
        handle.close()


def test_empty_payload_fails(tmp_path):
    with pytest.raises(ApiError) as excinfo:
        mat.materialize(b"", resource_id="r1", version_id="rv1", directory=str(tmp_path))
    assert excinfo.value.err == "common.internal_error"
    assert "缺失" in (excinfo.value.message or "")


# 12 ------------------------------------------------------------- 清理语义
def test_cleanup_skips_retained_and_open_artifacts(tmp_path):
    unretained, _ = _materialize(tmp_path, version_id="rv-a")
    unretained_path = unretained.mmap_path
    unretained.close()  # 未 retain → 立刻删
    assert not os.path.exists(unretained_path)

    retained, _ = _materialize(tmp_path, version_id="rv-b", keep=True)
    opened, _ = _materialize(tmp_path, version_id="rv-c")
    try:
        mat.cleanup_unpinned()
        assert os.path.exists(retained.mmap_path), "retain 的产物不该被清理"
        assert os.path.exists(opened.mmap_path), "仍有句柄的产物不该被清理"
        mat.release_artifact(retained.mmap_path)
        retained.close()
        assert not os.path.exists(retained.mmap_path)
    finally:
        opened.close()


def test_open_artifact_from_another_handle_path(tmp_path):
    """子进程视角：拿到路径就能打开同一份产物，读到同样行数（§3.2.4）。"""
    producer, _ = _materialize(tmp_path, keep=True)
    try:
        consumer = mat.open_artifact(producer.mmap_path)
        try:
            assert consumer.row_count == producer.row_count
            assert list(consumer.iter_rows()) == list(producer.iter_rows())
            assert consumer.digest == producer.digest
        finally:
            consumer.close()
        assert os.path.exists(producer.mmap_path)
    finally:
        producer.close()


# 13 -------------------------------------------------------------- 脱敏文案
def test_error_messages_do_not_leak_paths_or_exception_names(tmp_path):
    snap = _snapshot()
    cases = [
        dict(payload=b"", kwargs={}),
        dict(payload=b"not-a-pickle", kwargs={}),
        dict(payload=snap.payload, kwargs={"sha256": "f" * 64}),
        dict(payload=snap.payload, kwargs={"columns": ("city",)}),
    ]
    for case in cases:
        with pytest.raises(ApiError) as excinfo:
            mat.materialize(
                case["payload"],
                resource_id="r1",
                version_id="rv1",
                directory=str(tmp_path),
                **case["kwargs"],
            )
        message = excinfo.value.message or ""
        assert excinfo.value.err == "common.internal_error"
        assert str(tmp_path) not in message
        for leaked in ("Error", "Traceback", "pickle", "UnpicklingError", "File \""):
            assert leaked not in message, f"文案泄露了 {leaked}：{message}"
