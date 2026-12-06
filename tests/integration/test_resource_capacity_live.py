"""台账 53 条剩余证据：>512 MiB 单版本实测 + 磁盘/映射故障注入（§3.2.1、§3.2.3）。

两类证据分开写明，避免把注入当实测：

1. **真盘实测**（`test_live_over_512mib_payload_streams_and_reopens`，`DFC_CAPACITY_SLOW=1`
   才跑）：在工作区 `TEMP/` 下真造 >512 MiB 的 pickle 快照，真物化、真打开校验，记录耗时
   与 `tracemalloc` 峰值。本机 D: 盘剩余 143.7 GiB，但沙箱只允许写会话工作区（实测
   `open('D:/dfc-write-probe.txt','wb')` → `PermissionError`），所以用例落在 C: 工作区
   （剩余 17.7 GiB）。它是普通文件，不是 sparse、不是限额目录——这一点写进证据文件。
2. **故障注入**（随时可跑，全部标注为注入）：本机没有可达的磁盘配额/只读挂载
   （`shutil.disk_usage` 只是只读查询，不构成配额），所以注入点选在分类代码真正经过的位置
   ——`os.fsync`（外排落盘）、`_copy_into`（产物拼装）、`mmap.mmap`（打开期映射）、
   映射切片（读取期映射失效）。每条都断言：错误码仍是 `common.internal_error`、文案是
   容量/读取故障口径、**不含**「不可解码」「重新发布」、失败后既不留产物也不留
   `.dfc-mat-*` 外排临时文件、已有产物不被破坏。

证据出口：`deploy/evidence/task53-capacity-mmap.txt`（本文件按行追加，前缀区分
`[live]` 与 `[inject]`）。
"""

from __future__ import annotations

import errno
import hashlib
import os
import shutil
import time
import tracemalloc
from pathlib import Path
from typing import Any, Iterator

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, materialize as mat

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "deploy" / "evidence" / "task53-capacity-mmap.txt"
MIB = 1024 * 1024
#: 单版本容量边界：>512 MiB（设计 `:232` 明确「不以资源大小作门禁」，这里只是实测边界）
CAPACITY_BYTES = 512 * MIB

ROWS = [
    {"id": 1, "name": "北京", "score": 0.5},
    {"id": 2, "name": "上海", "score": 0.25},
    {"id": 3, "name": "广州", "score": 1.0},
]


def _scratch(prefix: str) -> Path:
    """工作区 `TEMP/` 下的新目录（不用 `tempfile.mkdtemp`：本机产出目录不可写）。"""
    for attempt in range(64):
        candidate = ROOT / "TEMP" / f"{prefix}{os.getpid()}-{attempt}"
        try:
            candidate.mkdir(parents=True)
        except FileExistsError:
            continue
        return candidate
    raise RuntimeError("无法创建测试临时目录")


def _evidence(line: str) -> None:
    """按行追加证据（父目录不存在就建）。

    默认**不落盘**：这个文件是交付用证据，正文由人工整理一次；反复跑集成不应把
    仓库里的证据文件越写越长、把工作树弄脏。需要补证据时显式 `DFC_EVIDENCE_APPEND=1`。
    """
    if os.environ.get("DFC_EVIDENCE_APPEND") != "1":
        return
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    with EVIDENCE.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(line.rstrip() + "\n")


def _leftovers(directory: Path) -> list[str]:
    """目录里残留的产物与 `.dfc-mat-*` 临时文件（`import-scratch` 不是本模块写的）。"""
    return sorted(
        path.name
        for path in directory.iterdir()
        if path.name != "import-scratch" and (path.suffix == ".mmap" or path.name.startswith(".dfc-mat-"))
    )


def _make_writable(path: Path) -> None:
    """产物的文件是 0444、目录是 0555：篡改或删除前先放开写位（Windows 下必须）。"""
    if path.is_dir():
        for entry in path.iterdir():
            _make_writable(entry)
        os.chmod(path, 0o777)
        return
    os.chmod(path, 0o666)


def _snapshot(rows: list[dict[str, Any]] | None = None) -> codec.Snapshot:
    return codec.pack(ROWS if rows is None else rows)


def _materialize(directory: Path, snapshot: codec.Snapshot, *, keep: bool = False) -> mat.MaterializedVersion:
    return mat.materialize(
        snapshot.payload,
        resource_id="cap-r1",
        version_id="cap-v1",
        sha256=snapshot.sha256,
        size_bytes=snapshot.size_bytes,
        columns=snapshot.columns,
        directory=str(directory),
        keep=keep,
    )


# --------------------------------------------------------------------------- #
# 重型实测：>512 MiB 单版本
# --------------------------------------------------------------------------- #
def _wide_name(index: int, *, width: int = 4000) -> str:
    """第 `index` 行的定宽内容（互不相同，避免 pickle memo 把同批重复串折成 BINGET）。"""
    prefix = f"{index}-"
    return prefix + "x" * max(width - len(prefix), 1)


def _wide_rows(count: int, *, width: int = 4000) -> Iterator[dict[str, Any]]:
    """定宽宽行：每行 ~4 KB，把 512 MiB 摊到 ~13 万行，避免百万级行的 Python 开销。

    每行 `name` 必须**互不相同**：pickle 的 memo 会把同批内重复的 4 KB 字符串折成
    BINGET 引用（实测 2000 行只落 55,788 字节，即 28 字节/行），那样 payload 永远
    到不了 512 MiB。
    """
    for index in range(count):
        yield {"id": index, "name": _wide_name(index, width=width), "score": float(index % 7)}


def _payload_file(directory: Path, rows: Iterator[dict[str, Any]], *, batch_rows: int = 2000) -> tuple[Path, str, int]:
    """把行流写成落盘快照文件（`codec.SnapshotBuilder` 外排，进程里不留整表）。"""
    builder = codec.SnapshotBuilder()
    snapshot = None
    try:
        buffer: list[dict[str, Any]] = []
        for row in rows:
            buffer.append(row)
            if len(buffer) >= batch_rows:
                builder.add(buffer)
                buffer = []
        if buffer:
            builder.add(buffer)
        snapshot = builder.finish()
        target = directory / "payload.bin"
        shutil.copyfile(snapshot.payload_path, target)
        return target, snapshot.sha256, snapshot.size_bytes
    finally:
        if snapshot is not None:
            snapshot.cleanup()
        else:
            builder.abort()


@pytest.mark.skipif(
    os.environ.get("DFC_CAPACITY_SLOW") != "1",
    reason="重型实测（真写 >512 MiB 快照与产物）需 DFC_CAPACITY_SLOW=1",
)
def test_live_over_512mib_payload_streams_and_reopens() -> None:
    payload_dir = _scratch("cap-payload-")
    artifact_dir = _scratch("cap-live-")
    rows = 145_000
    started = time.perf_counter()
    payload, sha, size = _payload_file(payload_dir, _wide_rows(rows))
    build_s = time.perf_counter() - started
    assert size > CAPACITY_BYTES, f"实测载荷只有 {size} 字节，未越过 512 MiB 边界"

    tracemalloc.start()
    try:
        began = time.perf_counter()
        handle = mat.materialize(
            payload,
            resource_id="cap-live",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=("id", "name", "score"),
            directory=str(artifact_dir),
        )
        materialize_s = time.perf_counter() - began
        _, peak_materialize = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    try:
        assert handle.row_count == rows
        assert handle.size_bytes == size
        assert handle.artifact_bytes > size
        assert handle.digest == sha
        for index in (0, rows // 2, rows - 1):
            row = handle.read_row(index)
            assert row["id"] == index
            assert row["name"] == _wide_name(index)
            assert row["score"] == float(index % 7)
        path = handle.mmap_path

        # 打开期复核（verify=True）同样只能分块：峰值不得随 payload 增长
        tracemalloc.start()
        try:
            began = time.perf_counter()
            reopened = mat.open_artifact(path, verify=True)
            verify_s = time.perf_counter() - began
            _, peak_verify = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        try:
            assert reopened.rows_digest == handle.rows_digest
            assert reopened.read_row(rows - 1)["name"] == _wide_name(rows - 1)
        finally:
            reopened.close()

        artifact_bytes = handle.artifact_bytes
        index_bytes = int(handle.row_count) * 16
    finally:
        handle.close()
        shutil.rmtree(payload_dir, ignore_errors=True)

    peak_materialize_mib = peak_materialize / MIB
    peak_verify_mib = peak_verify / MIB
    # 512 MiB 以上 payload、常数级峰值：整份读入会立刻 >512 MiB
    assert peak_materialize < 128 * MIB, f"物化峰值 {peak_materialize_mib:.2f} MiB 超过 128 MiB"
    assert peak_verify < 64 * MIB, f"打开期校验峰值 {peak_verify_mib:.2f} MiB 超过 64 MiB"
    assert peak_materialize < size // 8, "峰值必须远小于 payload（不得整份读入）"

    _evidence(
        "[live] payload={:.1f} MiB bytes={} rows={} build_s={:.1f} materialize_s={:.1f} "
        "artifact={:.1f} MiB index_bytes={} peak_materialize={:.2f} MiB peak_verify={:.2f} MiB "
        "verify_s={:.1f} free_C={:.1f} GiB method=real-file-on-workspace-disk".format(
            size / MIB,
            size,
            rows,
            build_s,
            materialize_s,
            artifact_bytes / MIB,
            index_bytes,
            peak_materialize_mib,
            peak_verify_mib,
            verify_s,
            shutil.disk_usage(str(ROOT)).free / 2**30,
        )
    )


# --------------------------------------------------------------------------- #
# 故障注入（全部是注入，不是真盘故障）
# --------------------------------------------------------------------------- #
def _assert_capacity_failure(caught: pytest.ExceptionInfo[ApiError], *, expect: str) -> str:
    message = caught.value.message
    assert caught.value.err == "common.internal_error"
    assert expect in message, message
    assert "不可解码" not in message, message
    assert "重新发布" not in message, message
    return message


def test_disk_full_while_assembling_artifact_is_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    directory = _scratch("cap-enospc-copy-")
    snapshot = _snapshot()

    def full(path: str, blob: bytes) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    # 注入点：安装阶段写 meta/manifest 的真实接缝（行区/偏移已是磁盘外排文件，只做同卷 rename）
    monkeypatch.setattr(mat, "_write_file", full)
    with pytest.raises(ApiError) as caught:
        _materialize(directory, snapshot)
    message = _assert_capacity_failure(caught, expect="磁盘空间不足")
    assert "只读物化失败" in message
    assert _leftovers(directory) == []
    _evidence(f"[inject] assemble ENOSPC err=common.internal_error message={message} leftovers=0")


def test_disk_full_on_fsync_is_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    directory = _scratch("cap-enospc-fsync-")
    snapshot = _snapshot()

    def full(fd: int) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(mat.os, "fsync", full)
    with pytest.raises(ApiError) as caught:
        _materialize(directory, snapshot)
    message = _assert_capacity_failure(caught, expect="磁盘空间不足")
    assert _leftovers(directory) == []
    _evidence(f"[inject] fsync ENOSPC err=common.internal_error message={message} leftovers=0")


def test_eio_while_assembling_artifact_is_write_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    directory = _scratch("cap-eio-")
    snapshot = _snapshot()

    def broken(path: str, blob: bytes) -> None:
        raise OSError(errno.EIO, "I/O error")

    monkeypatch.setattr(mat, "_write_file", broken)
    with pytest.raises(ApiError) as caught:
        _materialize(directory, snapshot)
    message = caught.value.message
    assert caught.value.err == "common.internal_error"
    assert "只读物化失败" in message
    assert "不可解码" not in message and "重新发布" not in message
    assert _leftovers(directory) == []
    _evidence(f"[inject] assemble EIO err=common.internal_error message={message} leftovers=0")


def test_mmap_failure_is_capacity_and_keeps_existing_artifact() -> None:
    """打开期映射失败：容量口径失败，且已有产物一个字节都不动。"""
    directory = _scratch("cap-mmap-")
    snapshot = _snapshot()
    handle = _materialize(directory, snapshot, keep=True)
    path = handle.mmap_path
    before = {
        name: hashlib.sha256(Path(os.path.join(path, name)).read_bytes()).hexdigest()
        for name in (mat.ROWS_FILE, mat.OFFSETS_FILE)
    }

    with pytest.MonkeyPatch.context() as patched:

        def broken_map(fileno: int, length: int, **kwargs: Any) -> Any:
            raise OSError(errno.ENOMEM, "cannot allocate memory for map")

        patched.setattr(mat.mmap, "mmap", broken_map)
        with pytest.raises(ApiError) as caught:
            mat.open_artifact(path, verify=True)
    message = _assert_capacity_failure(caught, expect="映射只读物化文件失败")
    assert "只读物化失败" in message
    after = {
        name: hashlib.sha256(Path(os.path.join(path, name)).read_bytes()).hexdigest()
        for name in (mat.ROWS_FILE, mat.OFFSETS_FILE)
    }
    assert after == before, "已有产物被破坏"

    reopened = mat.open_artifact(path, verify=True)
    try:
        assert reopened.read_row(1) == ROWS[1]
    finally:
        reopened.close()
    handle.close()
    mat.release_artifact(path)
    _evidence(f"[inject] mmap ENOMEM err=common.internal_error message={message} existing_artifact_intact=1")


def test_mapping_read_fault_is_diagnosable(monkeypatch: pytest.MonkeyPatch) -> None:
    """映射中途失效：可诊断、报读取故障、不报内容损坏，恢复后仍可读。

    注入点在 `MaterializedVersion._read_region`——真实的读映射接缝；另外用真实的
    `mm.close()` 覆盖「映射被释放」这一非注入路径。
    """
    directory = _scratch("cap-mapread-")
    snapshot = _snapshot()
    handle = _materialize(directory, snapshot)
    assert handle.read_row(0) == ROWS[0]

    def broken(version: Any, offset: int, length: int) -> bytes:
        raise OSError(errno.EIO, "I/O error while reading mapped region")

    monkeypatch.setattr(mat.MaterializedVersion, "_read_region", broken)
    with pytest.raises(ApiError) as caught:
        handle.read_row(0)
    monkeypatch.undo()
    message = caught.value.message
    assert caught.value.err == "common.internal_error"
    assert "只读物化读取失败" in message, message
    assert "设备读取出错" in message, message
    assert "不可解码" not in message and "重新发布" not in message
    assert handle.read_row(0) == ROWS[0], "映射恢复后必须仍可读"

    # 真实路径：映射被释放（基础文件截断/卸载同属此类），ValueError 也要分类到「已失效」
    handle._mm.close()
    with pytest.raises(ApiError) as released:
        handle.read_row(0)
    message = released.value.message
    assert released.value.err == "common.internal_error"
    assert "映射已失效" in message, message
    assert "不可解码" not in message and "重新发布" not in message
    _evidence(
        f"[inject] mapped-slice EIO err=common.internal_error message={message} "
        "released_mapping_classified=1 recoverable=1"
    )
    handle.close()


def test_truncated_artifact_is_artifact_bad_not_undecodable() -> None:
    """产物被截断：打开期就发现（区域边界/摘要），不折成「内容不可解码」。"""
    directory = _scratch("cap-truncated-")
    snapshot = _snapshot()
    handle = _materialize(directory, snapshot, keep=True)
    path = handle.mmap_path
    handle.close()
    rows_path = os.path.join(path, mat.ROWS_FILE)
    size = os.path.getsize(rows_path)
    os.chmod(rows_path, 0o666)
    with open(rows_path, "r+b") as stream:
        stream.truncate(size // 2)
    with pytest.raises(ApiError) as caught:
        mat.open_artifact(path, verify=True)
    message = caught.value.message
    assert caught.value.err == "common.internal_error"
    assert "不可解码" not in message, message
    assert "不可解码" not in message and "内容不可解码" not in message
    mat.release_artifact(path)
    _evidence(f"[inject] truncated-artifact err=common.internal_error message={message}")
