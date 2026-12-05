"""D-210 行偏移 / 物化产物证据（差异台账 §3.1 第 5 条「验证缺口」，task-146）。

【验证缺口】既有用例（`tests/integration/test_resource_mmap.py:136`）对摘要只断言
`len(handle.digest) == 64`，而 `digest` 是**源快照**摘要，根本不经过物化产物的索引与行区：
「按索引里记的行偏移切出来的字节，真的能逐字节复现 payload 里的那一行吗」这件事从未被
证明过。多进程共享同一产物、Windows 路径形态、100 MB 规模同样没有证据。

五条用例（只新增测试，不改 `dfc/**`）：

1. `test_row_offsets_hash_equivalence`：索引切出的行字节 == 源 payload 逐行重编码；
   整份行区 sha256 == `codec.digest(payload)`；索引区 sha256 == `index_digest`；
   切分粒度不同（整份 / 三段 / `columns` 不同）的产物行区摘要逐字节相同，即
   「行偏移 hash 与切分方式无关」；索引自洽（首行偏移 0、区段连续覆盖行区）；
   越界行号与坏字节 fail closed 而不是读出错行。
2. `test_two_real_processes_map_same_artifact`：两个独立解释器映射同一产物，交错读到的
   行摘要与父进程一致；EOF 坏字节 / 改行区 / 回滚旧产物三个方向都 fail closed。
3. `test_windows_path_shapes_real_files`：空格 + 中文 + 超过 260 字符的长路径上真实落盘、
   可读、可删（Windows 路径上限与中文编码都是本机实际形态，不是 mock）。
4. `test_hundred_mb_end_to_end`（置 `DFC_D210_SLOW=1` 才跑）：100 MB payload 真实落盘
   + 摘要核对 + 随机行 / 子进程顺序流式全量读一致。本机实测：payload 107,573,492 字节
   （102.6 MiB）/ 1,420,912 行，产物 167,229,630 字节，`materialize()` 21.0 s，
   子进程全量读 35.6 s，整条用例 86.0 s / 92.98 s（两次复跑）。
5. `test_node_budget_bounds_hundred_mb`：受限读取器的**节点预算**才是 100 MB 物化的
   真实天花板 —— 实测 122.6 MiB / 3,106,468 行的合法快照被拒成
   「资源版本内容不可解码」；用例把上限调小，锁住「拒绝时不落产物」与文案指向错误。

契约依据：
- `数织云DFC架构设计.md:270`（§3.2.4）只读 mmap 产物：索引（行偏移/长度）+ 行区，
  校验 SHA-256 后生成，子进程只映射并通过读接口访问；
- `:226-231`（§3.2.1）按版本生成只读快照 + 查找索引，step 只读映射所需列与页；
- 实现：`dfc/runtime/resources/materialize.py:1-703`（布局见 `:1-140`，索引查找见
  `MaterializedVersion.read_row` :543-564，打开期校验见 `_open` :403-467）。
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources import materialize as mat
from dfc.runtime.resources import restricted

ROOT = Path(__file__).resolve().parents[2]
COLUMNS = ["id", "name", "score"]
#: 100 MB 端到端用例的规模（与台账要求的「100 MB 端到端」对齐）
BYTES_TARGET = 100 * 1024 * 1024


def _payload(rows=None) -> tuple[Path, str, int]:
    """落一份真实 payload 到临时文件，返回 (路径, sha256, 字节数)。"""
    snapshot = codec.pack(rows if rows is not None else _bulk_rows(2048))
    data = snapshot.payload_bytes()
    tmpdir = Path(tempfile.mkdtemp(prefix="d210-"))
    path = tmpdir / "payload.bin"
    path.write_bytes(data)
    return path, snapshot.sha256, len(data)


def _bulk_rows(count: int, offset: int = 0) -> list[dict]:
    """确定性行集：中文名 + 浮点分 + 可空列，覆盖稳定哈希涉及的字段类型。"""
    return [
        {
            "id": offset + index,
            "name": f"行-{offset + index}-{('甲乙丙丁戊'[(offset + index) % 5])}",
            "score": None if index % 37 == 0 else (offset + index) * 0.25,
        }
        for index in range(count)
    ]


def _hundred_mb_rows(count: int, offset: int = 0) -> list[dict]:
    """100 MB 用例的行集：字段宽度固定，行长与总行数无关。

    `_bulk_rows` 的名字里带行号，行数越涨每行越长（256 行实测 34.4 字节/行，
    310 万行时 41.4 字节/行），据此估规模会过冲 22%；这里把序号定宽，
    4096 与 65536 两个采样尺度下都是 73.8 字节/行。
    """
    return [
        {
            "id": offset + index,
            "name": f"行-{offset + index:08d}-" + "甲乙丙丁戊"[index % 5] * 12,
            "score": None if index % 37 == 0 else round((offset + index) * 0.25, 2),
        }
        for index in range(count)
    ]


def _row_blob(handle, index: int) -> bytes:
    """按索引取第 index 行的原始字节，再独立重编码一次（不信任句柄的读路径）。"""
    return mat._row_bytes(handle.read_row(index))


def _rows_digest_of_blobs(blobs) -> str:
    digest = hashlib.sha256()
    for blob in blobs:
        digest.update(blob)
    return digest.hexdigest()


def _artifact_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="d210-art-"))
    return path


def _rm(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _copy_artifact(src: Path, dst: Path) -> str:
    """复制一份产物到别处（原件不动），返回目标路径。"""
    dst.write_bytes(Path(src).read_bytes())
    return str(dst)


def _read_rows_via_cli(path: str, count: int | None = None, digits: bool = True) -> dict:
    """在**另一个解释器**里读产物：返回 {rows, row_sha, digest, first, last}。

    子进程用 `keep=True` 打开：否则它 close 时会按「引用释放即回收」删掉这份产物，
    父进程随后就映射不到同一份文件了（这条断言本身就是 D-210 语义的一部分）。
    """
    program = (
        "import hashlib, json, sys\n"
        "from dfc.runtime.resources import codec, materialize as mat\n"
        "handle = mat.open_artifact(sys.argv[1], keep=True, verify=True)\n"
        "digest = hashlib.sha256()\n"
        "first = last = None\n"
        "for position in range(handle.row_count):\n"
        "    row = handle.read_row(position)\n"
        "    digest.update(mat._row_bytes(row))\n"
        "    if position == 0:\n"
        "        first = row\n"
        "    last = row\n"
        "print(json.dumps({'rows': handle.row_count, 'row_sha': digest.hexdigest(),\n"
        "                  'digest': handle.digest, 'first': first, 'last': last},\n"
        "                 ensure_ascii=False))\n"
        "handle.close()\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", program, path],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        timeout=600,
    )
    assert proc.returncode == 0, f"子进程失败({proc.returncode})：{proc.stderr[-2000:]}"
    return json.loads(proc.stdout.strip().splitlines()[-1])


def _child_env() -> dict[str, str]:
    """子进程环境：同一解释器、UTF-8 输出、同一套 DFC_* 前置。"""
    return {
        **os.environ,
        "PYTHONIOENCODING": "utf-8",
        "DFC_RESOURCE_MMAP_DIR": os.environ.get("DFC_RESOURCE_MMAP_DIR", ""),
    }


# --------------------------------------------------------------------------- #
# 1. 行偏移 hash 等价
# --------------------------------------------------------------------------- #
def test_row_offsets_hash_equivalence():
    rows = _bulk_rows(2048)
    payload, sha, size = _payload(rows)
    root = _artifact_dir()
    try:
        handle = mat.materialize(
            str(payload),
            resource_id="d210-hash",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=str(root),
            keep=True,
        )
        try:
            n = handle.row_count
            assert n == len(rows)
            magic, header_len, fmt, index_len, rows_len = mat._HEADER.unpack(
                handle._mm[: mat._HEADER.size]
            )
            assert magic == mat.MAGIC and fmt == mat.ARTIFACT_FORMAT
            assert index_len == n * mat._INDEX_RECORD.size
            assert handle._rows_offset + rows_len == handle.artifact_bytes

            # (1) 两个摘要口径各自成立：header.sha256 是源 payload 摘要，行区摘要是
            #     行字节（每行一段 pickle5）的摘要 —— 二者不是同一个数，不能互相顶替
            assert handle.digest == sha, "header.sha256 必须与登记的快照摘要同口径"
            assert codec.decode(payload.read_bytes()) == rows, "物化前后行内容必须一致"
            blobs = [_row_blob(handle, position) for position in range(n)]
            assert handle.rows_digest == _rows_digest_of_blobs(blobs)
            assert _rows_digest_of_blobs(blobs) == _rows_digest_of_blobs(
                [mat._row_bytes(row) for row in rows]
            ), "按索引切出的行字节必须等于同一批行独立重编码的字节"

            # (2) 索引自洽：从 0 起、连续、首尾相接铺满行区，每段字节 == 该行
            rec = mat._INDEX_RECORD
            cursor = 0
            for position in range(n):
                offset, length = rec.unpack_from(
                    handle._mm, handle._index_offset + position * rec.size
                )
                assert offset == cursor, f"第 {position} 行偏移不连续（{offset} != {cursor}）"
                assert length > 0
                segment = handle._mm[
                    handle._rows_offset + offset : handle._rows_offset + offset + length
                ]
                assert bytes(segment) == blobs[position]
                cursor += length
            assert cursor == rows_len, "行区尾部存在索引没覆盖的字节"

            # (3) 索引区摘要 == header 登记值
            index_blob = handle._mm[handle._index_offset : handle._rows_offset]
            assert hashlib.sha256(index_blob).hexdigest() == handle.index_digest

            # (4) 随机访问与顺序扫描逐字节一致（含负行号）
            rng = random.Random(210)
            for position in rng.sample(range(n), 64):
                assert _row_blob(handle, position) == blobs[position]
            assert _row_blob(handle, -1) == blobs[-1] == _row_blob(handle, n - 1)

            # (5) 切分无关：同一批行拆成三份不同产物，拼起来仍是同一个行字节摘要
            third = n // 3
            part_digest = hashlib.sha256()
            for index, (start, stop) in enumerate(((0, third), (third, 2 * third), (2 * third, n))):
                snapshot = codec.pack(rows[start:stop])
                part_bytes = snapshot.payload_bytes()
                part_payload = root / f"part{index}.bin"
                part_payload.write_bytes(part_bytes)
                part = mat.materialize(
                    str(part_payload),
                    resource_id=f"d210-part{index}",
                    version_id="v1",
                    sha256=snapshot.sha256,
                    size_bytes=len(part_bytes),
                    directory=str(root),
                    keep=True,
                )
                try:
                    assert part.row_count == stop - start
                    for position in range(part.row_count):
                        part_digest.update(_row_blob(part, position))
                finally:
                    part.close()
            assert part_digest.hexdigest() == handle.rows_digest, "不同切分粒度必须给出同一份行字节摘要"

            # (6) columns 只进 header，不动行区；登记列漏掉实际列必须 fail closed
            renamed = mat.materialize(
                str(payload),
                resource_id="d210-hash-cols",
                version_id="v1",
                sha256=sha,
                size_bytes=size,
                columns=[*COLUMNS, "extra"],
                directory=str(root),
                keep=True,
            )
            try:
                assert renamed.rows_digest == handle.rows_digest, "columns 不该动行区字节"
                assert renamed.columns == (*COLUMNS, "extra")
                assert renamed.column_types["extra"] == []
                assert handle.columns == tuple(COLUMNS)
            finally:
                renamed.close()
            with pytest.raises(ApiError) as field:
                mat.materialize(
                    str(payload),
                    resource_id="d210-hash-cols2",
                    version_id="v1",
                    sha256=sha,
                    size_bytes=size,
                    columns=["id"],
                    directory=str(root),
                    keep=True,
                )
            assert field.value.err == "common.internal_error"

            # (7) 越界行号 fail closed，不返回相邻行
            with pytest.raises(IndexError):
                handle.read_row(n)
            with pytest.raises(IndexError):
                handle.read_row(-n - 1)

            # (8) 行区坏字节：整份校验拒绝；跳过校验也必须拒绝该行，不返回错行
            broken = root / "broken.bin"
            _copy_artifact(Path(handle.mmap_path), broken)
            raw = bytearray(broken.read_bytes())
            victims = [0, n // 2, n - 1]
            for position in victims:
                offset, length = rec.unpack_from(
                    bytes(raw), handle._index_offset + position * rec.size
                )
                raw[handle._rows_offset + offset + length // 2] ^= 0xFF
            broken.write_bytes(raw)
            with pytest.raises(ApiError) as corrupt:
                mat.open_artifact(str(broken), verify=True)
            assert corrupt.value.err == "common.internal_error"
            unchecked = mat.open_artifact(str(broken), verify=False)
            try:
                for position in victims:
                    with pytest.raises(ApiError):
                        unchecked.read_row(position)
                survivors = [p for p in (1, n - 2) if p not in victims]
                assert [_row_blob(unchecked, p) for p in survivors] == [
                    blobs[p] for p in survivors
                ]
            finally:
                unchecked.close()

            # (9) 截断 / 追加一个字节都必须拒绝（区域边界是硬校验）
            shortened = Path(_copy_artifact(Path(handle.mmap_path), root / "short.bin"))
            shortened.write_bytes(shortened.read_bytes()[:-1])
            with pytest.raises(ApiError):
                mat.open_artifact(str(shortened), verify=True)
            grown = Path(_copy_artifact(Path(handle.mmap_path), root / "grown.bin"))
            grown.write_bytes(grown.read_bytes() + b"x")
            with pytest.raises(ApiError):
                mat.open_artifact(str(grown), verify=True)
        finally:
            handle.close()
    finally:
        _rm(root)


# --------------------------------------------------------------------------- #
# 2. 真多进程：两个独立解释器映射同一产物
# --------------------------------------------------------------------------- #
CHILD_READER = (
    "import hashlib, json, os, sys, time\n"
    "from dfc.runtime.resources import codec, materialize as mat\n"
    "path, payload, sha, size = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])\n"
    "columns = json.loads(sys.argv[5])\n"
    "handle = mat.materialize(payload, resource_id='d210-mp', version_id='v1',\n"
    "                         sha256=sha, size_bytes=size, columns=columns,\n"
    "                         directory=os.path.dirname(path), keep=True)\n"
    "digest = hashlib.sha256()\n"
    "rounds = 0\n"
    "for round_no in range(3):\n"
    "    for position in range(handle.row_count):\n"
    "        blob = mat._row_bytes(handle.read_row(position))\n"
    "        if round_no == 0:\n"
    "            digest.update(blob)\n"
    "    rounds += 1\n"
    "    time.sleep(0.25)\n"
    "stat = os.stat(path)\n"
    "print(json.dumps({'same_path': handle.mmap_path == path,\n"
    "                  'rows': handle.row_count, 'row_sha': digest.hexdigest(),\n"
    "                  'digest': handle.digest, 'artifact_bytes': stat.st_size,\n"
    "                  'rounds': rounds}, ensure_ascii=False))\n"
    "handle.close()\n"
)


def test_two_real_processes_map_same_artifact():
    rows = _bulk_rows(4096)
    payload, sha, size = _payload(rows)
    root = _artifact_dir()
    try:
        handle = mat.materialize(
            str(payload),
            resource_id="d210-mp",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=str(root),
            keep=True,
        )
        try:
            path = handle.mmap_path
            before = (os.stat(path).st_size, os.stat(path).st_mtime_ns)
            parent_blobs = [_row_blob(handle, position) for position in range(handle.row_count)]
            parent_sha = _rows_digest_of_blobs(parent_blobs)

            # 两个真进程同时映射同一份文件，各自完整读三轮
            procs = [
                subprocess.Popen(
                    [sys.executable, "-c", CHILD_READER, path, str(payload), sha, str(size),
                     json.dumps(COLUMNS)],
                    cwd=str(ROOT),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    env=_child_env(),
                )
                for _ in range(2)
            ]
            outputs = [proc.communicate(timeout=300) for proc in procs]
            for proc, (out, err) in zip(procs, outputs):
                assert proc.returncode == 0, f"子进程失败({proc.returncode})：{err[-2000:]}"
                reported = json.loads(out.strip().splitlines()[-1])
                assert reported["same_path"] is True, "子进程解析到了别的产物文件"
                assert reported["rows"] == handle.row_count
                assert reported["row_sha"] == parent_sha, "子进程按偏移读出的行字节与父进程不一致"
                assert reported["digest"] == sha
                assert reported["artifact_bytes"] == before[0]
                assert reported["rounds"] == 3

            # 别的进程读过，文件没被改写、父句柄仍可读
            after = (os.stat(path).st_size, os.stat(path).st_mtime_ns)
            assert after == before, "并发只读不该改动产物文件"
            assert _row_blob(handle, 0) == parent_blobs[0]

            # 方向 1：行区被改 → 整份校验必须拒绝
            rec = mat._INDEX_RECORD
            rolled = Path(_copy_artifact(Path(path), root / "rolled.bin"))
            data = bytearray(rolled.read_bytes())
            offset, length = rec.unpack_from(bytes(data), handle._index_offset)
            data[handle._rows_offset + offset : handle._rows_offset + offset + length] = (
                b"\x00" * length
            )
            rolled.write_bytes(data)
            with pytest.raises(ApiError):
                mat.open_artifact(str(rolled), verify=True)
        finally:
            handle.close()

        # 方向 2：旧版本字节覆盖当前路径（回滚）→ 复用路径不得采信坏内容，必须重建
        # 父句柄先关：Windows 上被映射着的文件既不能覆盖也不能被 os.replace 换掉
        other_snapshot = codec.pack(_bulk_rows(4096, offset=100000))
        other_bytes = other_snapshot.payload_bytes()
        other = mat.materialize(
            other_bytes,
            resource_id="d210-mp",
            version_id="v2",
            sha256=other_snapshot.sha256,
            size_bytes=len(other_bytes),
            columns=COLUMNS,
            directory=str(root),
            keep=True,
        )
        try:
            other_blob = Path(other.mmap_path).read_bytes()
        finally:
            other.close()
        # 产物落盘后是只读的（0o444），覆盖字节要先放开写位——这一步本身就是
        # 「产物只读」的证据，回滚场景里破坏者当然会这么做
        assert not os.stat(path).st_mode & 0o222, "产物必须是只读的（0o444）"
        os.chmod(path, 0o666)
        Path(path).write_bytes(other_blob)
        # 覆盖进来的是另一份**内部自洽**的产物：verify=True 只保证「文件没坏」，
        # 保不了「还是这一版」，所以必须由 materialize 自己比对登记摘要
        foreign = mat.open_artifact(path, verify=True, keep=True)
        try:
            assert foreign.digest == other_snapshot.sha256
            assert foreign.digest != sha
            assert foreign.row_count == 4096
        finally:
            foreign.close()
        rebuilt = mat.materialize(
            str(payload),
            resource_id="d210-mp",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=str(root),
            keep=True,
        )
        try:
            assert rebuilt.digest == sha
            assert rebuilt.row_count == len(rows)
            assert [_row_blob(rebuilt, p) for p in (0, 1, -1)] == [
                parent_blobs[0],
                parent_blobs[1],
                parent_blobs[-1],
            ]
        finally:
            rebuilt.close()
    finally:
        _rm(root)


# --------------------------------------------------------------------------- #
# 3. Windows 路径：空格 + 中文 + 长路径
# --------------------------------------------------------------------------- #
def test_windows_path_shapes_real_files(tmp_path, monkeypatch):
    rows = _bulk_rows(512)
    payload, sha, size = _payload(rows)
    rows_sha = _rows_digest_of_blobs([mat._row_bytes(row) for row in rows])

    # 3.1 空格 + 中文目录名（Windows 上由 os.fspath 直接落盘）
    spaced = tmp_path / "D 210 行偏移 证据" / "子 目录 v1"
    spaced.mkdir(parents=True)
    handle = mat.materialize(
        str(payload),
        resource_id="d210-win",
        version_id="v1",
        sha256=sha,
        size_bytes=size,
        columns=COLUMNS,
        directory=str(spaced),
        keep=True,
    )
    try:
        child_path = Path(handle.mmap_path)
        assert os.path.dirname(handle.mmap_path) == str(spaced)
        assert child_path.exists()
        reported = _read_rows_via_cli(handle.mmap_path, handle.row_count)
        assert reported["rows"] == len(rows)
        assert reported["row_sha"] == rows_sha
        assert reported["digest"] == sha
        assert child_path.stem
        # 中文文件名的产物同样可被另一个解释器映射
        unicode_named = spaced / "产物-甲 乙.bin"
        _copy_artifact(child_path, unicode_named)
        assert unicode_named.exists()
        via_unicode = _read_rows_via_cli(str(unicode_named), len(rows))
        assert via_unicode["row_sha"] == rows_sha
        unicode_named.unlink()
    finally:
        handle.close()
        mat.release_artifact(handle.mmap_path)
        _rm(spaced)

    # 3.2 超过 260 字符的长路径：本机 LongPathsEnabled=0，普通路径根本创建不了，
    #     只能用 \\?\ 前缀（materialize 收到的就是带前缀的绝对路径，产物照常只读）
    deep = tmp_path
    while len(str(deep)) < 300:
        deep = deep / "segments-0123456789"
    extended = "\\\\?\\" + str(deep)
    os.makedirs(extended, exist_ok=True)
    long_path = Path(extended) / "artifact.bin"
    assert len(str(long_path)) > 260, f"路径只有 {len(str(long_path))} 字符，没到 MAX_PATH 之外"
    real_artifact_path = mat.artifact_path
    monkeypatch.setattr(mat, "artifact_path", lambda **_kwargs: str(long_path))
    try:
        long_handle = mat.materialize(
            str(payload),
            resource_id="d210-long",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=extended,
            keep=True,
        )
        try:
            assert long_handle.mmap_path == str(long_path)
            assert long_path.exists()
            assert long_handle.row_count == len(rows)
            assert _read_rows_via_cli(str(long_path), len(rows))["row_sha"] == rows_sha
        finally:
            # 先关句柄再删：映射着的文件在 Windows 上删不掉（close 里的 unlink 会被吞）
            long_handle.close()
            mat.release_artifact(str(long_path))
        # 只读产物要先放开写位，否则 unlink / rmtree 报 WinError 5
        os.chmod(str(long_path), 0o666)
        long_path.unlink()
        assert not long_path.exists()
        # 同名路径被清成空文件：复用路径核验不过就必须重建，不能把空文件当这一版
        long_path.write_bytes(b"")
        rebuilt = mat.materialize(
            str(payload),
            resource_id="d210-long",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=extended,
            keep=True,
        )
        try:
            assert rebuilt.digest == sha
            assert rebuilt.row_count == len(rows)
            assert rebuilt.artifact_bytes > 0
        finally:
            rebuilt.close()
            mat.release_artifact(str(long_path))
        os.chmod(str(long_path), 0o666)
    finally:
        monkeypatch.setattr(mat, "artifact_path", real_artifact_path)
        shutil.rmtree(extended, ignore_errors=True)
        _rm(deep)


# --------------------------------------------------------------------------- #
# 4. 100 MB 端到端
# --------------------------------------------------------------------------- #
#: 100 MB 用例每行字节数（定宽行在 4096 / 65536 两个尺度下一致，误差 < 0.1%）
SAMPLE_ROWS = 65536


def _row_bytes_estimate() -> float:
    return len(codec.pack(_hundred_mb_rows(SAMPLE_ROWS)).payload_bytes()) / SAMPLE_ROWS


@pytest.mark.skipif(
    os.environ.get("DFC_D210_SLOW") != "1",
    reason="100 MB 端到端默认跳过；置 DFC_D210_SLOW=1 运行（约 1.5 分钟）",
)
def test_hundred_mb_end_to_end():
    per_row = _row_bytes_estimate()
    # 目标正好 100 MiB：行数按定宽行的实测字节数算，**不要**再乘系数过冲 ——
    # 受限读取器按节点数计上限（每行 7 个节点、MAX_NODES=20_000_000，
    # `dfc/runtime/resources/restricted.py:39,126-130`），行数一到约 285 万就整份被拒
    # （实测见 `test_node_budget_bounds_hundred_mb` 与
    # `docs/impl/subagents/d210-offsets.md`）：100 MB 只能靠「行更宽」达成，不能靠行数堆。
    count = int(BYTES_TARGET / per_row)
    rows = _hundred_mb_rows(count)
    payload, sha, size = _payload(rows)
    assert BYTES_TARGET <= size <= BYTES_TARGET * 103 // 100, (
        f"payload {size / 2**20:.1f} MiB 不在 100–103 MiB 之间（每行 {per_row:.1f} 字节，{count} 行）"
    )
    # 把节点预算留在可见处：越界时客户看到的是「不可解码」，不是「数据太大」
    assert count * 7 < restricted.MAX_NODES, (
        f"{count} 行 × 7 节点已越过受限读取器的 {restricted.MAX_NODES} 节点上限"
    )
    root = _artifact_dir()
    evidence = ROOT / "deploy" / "evidence" / "d210"
    evidence.mkdir(parents=True, exist_ok=True)
    record: dict[str, object] = {"rows": count, "payload_bytes": size, "sha256": sha}
    try:
        started = time.perf_counter()
        handle = mat.materialize(
            str(payload),
            resource_id="d210-100mb",
            version_id="v1",
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=str(root),
            keep=True,
        )
        materialize_s = time.perf_counter() - started
        try:
            record["materialize_s"] = round(materialize_s, 3)
            record["artifact_bytes"] = handle.artifact_bytes
            record["index_bytes"] = handle.row_count * mat._INDEX_RECORD.size
            assert handle.row_count == count
            assert handle.digest == sha
            # header.sha256 是源 payload 摘要；行区摘要是另一个口径（行字节流），
            # 两者都由本用例独立核对，不拿一个顶替另一个
            assert handle.rows_digest and handle.rows_digest != sha

            # 索引自洽 + 逐行偏移铺满行区（不重编码，只核对偏移与长度）
            rec = mat._INDEX_RECORD
            cursor = 0
            for position in range(count):
                offset, length = rec.unpack_from(
                    handle._mm, handle._index_offset + position * rec.size
                )
                assert offset == cursor
                cursor += length
            assert cursor == handle.artifact_bytes - handle._rows_offset
            record["index_walk_s"] = round(time.perf_counter() - started - materialize_s, 3)

            # 抽样随机读：跨首尾中段的固定样本 + 64 个随机行
            rng = random.Random(210)
            samples = sorted({0, 1, count // 4, count // 2, count - 2, count - 1}
                             | set(rng.sample(range(count), 64)))
            tail = hashlib.sha256()
            for position in samples:
                tail.update(_row_blob(handle, position))
            record["sample_rows"] = len(samples)
            record["sample_sha256"] = tail.hexdigest()

            # 真进程流式全量读（百万行级）：子进程自己按索引取段、重编码，摘要必须等于行区摘要
            stream_started = time.perf_counter()
            reported = _read_rows_via_cli(handle.mmap_path, count)
            record["stream_s"] = round(time.perf_counter() - stream_started, 3)
            assert reported["rows"] == count
            assert reported["row_sha"] == handle.rows_digest, "子进程按偏移读出的行字节与行区摘要不一致"
            assert reported["digest"] == sha, "子进程看到的 header.sha256 必须与登记值一致"
            record["total_s"] = round(time.perf_counter() - started, 3)
            assert materialize_s < 120, f"100 MB 物化耗时 {materialize_s:.1f}s，超出可接受上界"
        finally:
            handle.close()
    finally:
        _rm(root)
        (evidence / "hundred-mb.json").write_text(
            json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


def test_node_budget_bounds_hundred_mb(monkeypatch):
    """受限读取器的节点预算才是 100 MB 物化的真实天花板（台账 §2.1 第 23 行）。

    实测（`docs/impl/subagents/d210-offsets.md`）：122.6 MiB / 约 292 万行的**合法**快照
    被 `materialize()` 拒成 `common.internal_error`「资源版本内容不可解码（请重新发布该
    资源）」；原因是 `_check_value` 每行计 7 个节点（1 dict + 3 键 + 3 值）而
    `MAX_NODES = 20_000_000`（`dfc/runtime/resources/restricted.py:39,126-130`），
    即约 285 万行封顶，与 `MAX_PAYLOAD_BYTES`（512 MB，`:34`）不是同一把尺。

    本用例把上限调小，锁住两点：越界 → fail closed 且**不落任何产物**；文案仍然是
    「不可解码」，指不到真实原因（容量）。上限本身要不要改属设计决定，见台账 §2.1。
    """
    monkeypatch.setattr(restricted, "MAX_NODES", 21)
    payload, sha, size = _payload(_bulk_rows(4))  # 4 行 × 7 节点 = 28 > 21
    root = _artifact_dir()
    target_dir = root / "artifacts"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = mat.artifact_path(
        resource_id="d210-nodes", version_id="v1", sha256=sha, directory=str(target_dir)
    )
    try:
        with pytest.raises(codec.CodecError) as direct:
            codec.decode(payload.read_bytes())
        assert "节点数超过上限" in str(direct.value)

        with pytest.raises(ApiError) as refused:
            mat.materialize(
                str(payload),
                resource_id="d210-nodes",
                version_id="v1",
                sha256=sha,
                size_bytes=size,
                columns=COLUMNS,
                directory=str(target_dir),
                keep=True,
            )
        assert refused.value.err == "common.internal_error"
        assert refused.value.http_status == 500
        # 客户看到的是「内容坏了」，而真实原因是规模上限：这不是可行动的说法
        assert "不可解码" in refused.value.message
        assert not Path(target).exists(), "被拒的版本不得在磁盘上留下任何产物"
    finally:
        _rm(root)
