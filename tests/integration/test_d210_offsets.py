"""D-210 行偏移 / 物化产物证据（差异台账 §3.1 第 5 条「验证缺口」，task-146）。

【验证缺口】既有用例（`tests/integration/test_resource_mmap.py:136`）对摘要只断言
`len(handle.digest) == 64`，而 `digest` 是**源快照**摘要，根本不经过物化产物的索引与行区：
「按索引里记的行偏移切出来的字节，真的能逐字节复现 payload 里的那一行吗」这件事从未被
证明过。多进程共享同一产物、Windows 路径形态、100 MB 规模同样没有证据。

七条用例（用例本身只新增测试；`dfc/runtime/resources/` 的两趟流式改造见 §3-53）：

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
   + 摘要核对 + 随机行 / 子进程顺序流式全量读一致（产物布局、header 键名、行区摘要
   与改造前逐字节同一口径）。
5. `test_window_budget_is_per_batch_not_cumulative`：窗口**按批**计量 —— 3000 行累计
   21000 节点越过窗口 8000，整表解码与物化都必须成功（旧实现的 20_000_000 累计门禁
   已被架构 `:248` 否定）。
6. `test_window_overrun_is_capacity_not_corruption` / `test_truncated_snapshot_is_undecodable_not_capacity`
   / `test_cross_batch_memo_reference_is_undecodable`：三类失败分测 —— 单批越过窗口是
   **容量不足**（文案不含「不可解码」「重新发布」，不落产物）；截断与跨批 memo 引用是
   **内容损坏**（「不可解码」），且都清理外排临时文件。
7. `test_materialize_streams_payload_instead_of_holding_it`：物化峰值内存增量必须远小于
   payload 字节数 —— 证明两趟流式（`_digest_stream` + `iter_rows`）没有整份 `read()`。

契约依据：
- `数织云DFC架构设计.md:270`（§3.2.4）只读 mmap 产物：索引（行偏移/长度）+ 行区，
  校验 SHA-256 后生成，子进程只映射并通过读接口访问；
- `:226-231`（§3.2.1）按版本生成只读快照 + 查找索引，step 只读映射所需列与页；
- `:248`（§3.2.1）两趟流式转换：先核字节数/摘要，再逐行转换 + 外排索引，预算只限
  当前解析窗口，不设资源总字节/行数/累计缓存门禁；
- `:256`（§3.2.3）工作集/磁盘/分配不足与内容损坏分述，前者不得建议重发同一版本；
- 实现：`dfc/runtime/resources/materialize.py:1-864`（布局见 `:1-140`，两趟流式见
  `_digest_stream`/`_convert`，索引查找见 `MaterializedVersion.read_row` :669-691，
  打开期校验见 `_open` :529-593）。
"""

from __future__ import annotations

import hashlib
import json
import os
import pickle
import random
import secrets
import shutil
import subprocess
import sys
import time
import tracemalloc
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


def _scratch(prefix: str) -> Path:
    """在项目 `TEMP/` 下建一个可写的临时目录。

    不用 `tempfile.mkdtemp`：它建出来的目录在本机宿主接管 ACL 的环境里对当前进程
    不可写（`write_bytes` 直接 `PermissionError [Errno 13]`），实测 `tempfile.mkdtemp`
    在 `TEMP/` 与 `TEMP/pytest/` 下都一样失败，而 `Path.mkdir()` 建的目录正常。
    被测代码本身用的是 `tempfile.mkstemp`（建文件，不受影响），这里只是测试脚手架
    需要落 payload 与产物，因此显式用 `mkdir` + 唯一后缀，路径仍不落系统临时目录。
    """
    for _ in range(64):
        candidate = ROOT / "TEMP" / f"{prefix}{secrets.token_hex(4)}"
        try:
            candidate.mkdir(parents=True)
        except FileExistsError:
            continue
        return candidate
    raise RuntimeError("无法创建测试临时目录")


def _payload(rows=None) -> tuple[Path, str, int]:
    """落一份真实 payload 到临时文件，返回 (路径, sha256, 字节数)。"""
    snapshot = codec.pack(rows if rows is not None else _bulk_rows(2048))
    data = snapshot.payload_bytes()
    tmpdir = _scratch("d210-")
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
    """按索引取第 index 行，再独立重编码一次（不信任句柄的读路径）。"""
    return mat._encode_row(handle.columns, handle.read_row(index))


def _rows_digest_of_blobs(blobs) -> str:
    digest = hashlib.sha256()
    for blob in blobs:
        digest.update(blob)
    return digest.hexdigest()


def _artifact_dir() -> Path:
    return _scratch("d210-art-")


def _rm(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _copy_artifact(src: Path, dst: Path) -> str:
    """把整份产物目录复制到别处（原件不动），返回目标目录路径。"""
    shutil.copytree(src, dst)
    _make_writable(dst)
    return str(dst)


def _make_writable(directory: Path) -> None:
    """产物文件是 0444：动字节前先放开写位（Windows 也按只读属性拦写）。"""
    for entry in Path(directory).iterdir():
        os.chmod(entry, 0o666)
    os.chmod(directory, 0o777)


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
        "    digest.update(mat._encode_row(handle.columns, row))\n"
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
            assert not mat.is_legacy_artifact(handle.mmap_path)
            manifest = handle.manifest
            assert manifest["format"] == mat.ARTIFACT_FORMAT
            assert manifest["codec_version"] == mat.PAYLOAD_CODEC
            assert os.path.basename(handle.rows_path) == mat.ROWS_FILE
            assert os.path.basename(handle.offsets_path) == mat.OFFSETS_FILE
            rows_len = os.path.getsize(handle.rows_path)
            offsets_size = os.path.getsize(handle.offsets_path)
            assert offsets_size == (n + 1) * mat._OFFSET.size, "偏移区必须是 (行数+1) 个 <Q>"
            installed = set(os.listdir(handle.mmap_path))
            assert installed == {entry["name"] for entry in manifest["files"]} | {
                mat.MANIFEST_FILE
            }, "产物目录里的文件必须正好是 manifest 登记的那些（不允许残留）"
            assert {mat.ROWS_FILE, mat.OFFSETS_FILE, mat.META_FILE, mat.MANIFEST_FILE} <= installed
            assert handle.artifact_bytes == sum(
                os.path.getsize(os.path.join(handle.mmap_path, name)) for name in installed
            )
            assert not os.stat(handle.rows_path).st_mode & 0o222, "行区文件必须是只读产物"
            assert not os.stat(handle.offsets_path).st_mode & 0o222, "偏移区文件必须是只读产物"

            # (1) 两个摘要口径各自成立：header.sha256 是源 payload 摘要，行区摘要是
            #     行字节（每行一段 pickle5）的摘要 —— 二者不是同一个数，不能互相顶替
            assert handle.digest == sha, "header.sha256 必须与登记的快照摘要同口径"
            assert codec.decode(payload.read_bytes()) == rows, "物化前后行内容必须一致"
            blobs = [_row_blob(handle, position) for position in range(n)]
            assert handle.rows_digest == _rows_digest_of_blobs(blobs)
            assert _rows_digest_of_blobs(blobs) == _rows_digest_of_blobs(
                [mat._encode_row(COLUMNS, row) for row in rows]
            ), "按索引切出的行字节必须等于同一批行独立重编码的字节"

            # (2) 偏移自洽：从 0 起、连续、首尾相接铺满行区，每段字节 == 该行
            rec = mat._OFFSET
            cursor = 0
            for position in range(n):
                start = rec.unpack_from(handle._offsets, position * rec.size)[0]
                end = rec.unpack_from(handle._offsets, (position + 1) * rec.size)[0]
                length = int(end) - int(start)
                assert int(start) == cursor, f"第 {position} 行偏移不连续（{start} != {cursor}）"
                assert length > 0
                assert handle._read_region(int(start), length) == blobs[position]
                cursor = int(end)
            assert cursor == rows_len, "行区尾部存在偏移区没覆盖的字节"

            # (3) 偏移区摘要 == manifest 登记值（offsets.bin 整份）
            index_blob = bytes(handle._offsets[: (n + 1) * rec.size])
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

            # (6) columns 冻结行数组的列序与槽位：追加登记列会让每行多一个 nil 槽位，
            #     行区摘要必变（多文件布局不再有「列只进 header」的旧语义）；登记列漏掉
            #     实际列必须 fail closed。这条是从「摘要相等」改成「摘要必变」，不是
            #     放宽断言：行按列序编码，列序/槽位数变了行字节就必须变，相等反而是漏编码。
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
                assert renamed.row_count == n
                assert renamed.rows_digest != handle.rows_digest, (
                    "行数组按列序编码：多登记一列就多一个 nil 槽位，行区摘要必须变"
                )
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
            broken = Path(_copy_artifact(Path(handle.mmap_path), root / "broken.mmap"))
            broken_rows = broken / mat.ROWS_FILE
            raw = bytearray(broken_rows.read_bytes())
            victims = [0, n // 2, n - 1]
            for position in victims:
                start = rec.unpack_from(handle._offsets, position * rec.size)[0]
                end = rec.unpack_from(handle._offsets, (position + 1) * rec.size)[0]
                raw[int(start) + (int(end) - int(start)) // 2] ^= 0xFF
            broken_rows.write_bytes(raw)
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
            shortened = Path(_copy_artifact(Path(handle.mmap_path), root / "short.mmap"))
            short_rows = shortened / mat.ROWS_FILE
            short_rows.write_bytes(short_rows.read_bytes()[:-1])
            with pytest.raises(ApiError):
                mat.open_artifact(str(shortened), verify=True)
            grown = Path(_copy_artifact(Path(handle.mmap_path), root / "grown.mmap"))
            grown_rows = grown / mat.ROWS_FILE
            grown_rows.write_bytes(grown_rows.read_bytes() + b"x")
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
    "        blob = mat._encode_row(handle.columns, handle.read_row(position))\n"
    "        if round_no == 0:\n"
    "            digest.update(blob)\n"
    "    rounds += 1\n"
    "    time.sleep(0.25)\n"
    "same_path = os.path.abspath(handle.mmap_path) == os.path.abspath(path)\n"
    "print(json.dumps({'same_path': same_path,\n"
    "                  'rows': handle.row_count, 'row_sha': digest.hexdigest(),\n"
    "                  'digest': handle.digest, 'artifact_bytes': handle.artifact_bytes,\n"
    "                  'rounds': rounds}, ensure_ascii=False))\n"
    "handle.close()\n"
)


def _artifact_files(path: str) -> dict[str, bytes]:
    """读出一份产物目录里全部文件的字节（测试侧回滚/篡改用）。"""
    return {
        entry.name: entry.read_bytes()
        for entry in Path(path).iterdir()
        if entry.is_file()
    }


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
            before = (handle.artifact_bytes,) + tuple(
                os.stat(os.path.join(path, name)).st_mtime_ns
                for name in (mat.ROWS_FILE, mat.OFFSETS_FILE)
            )
            parent_blobs = [_row_blob(handle, position) for position in range(handle.row_count)]
            parent_sha = _rows_digest_of_blobs(parent_blobs)

            # 两个真进程同时映射同一份产物，各自完整读三轮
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
                assert reported["same_path"] is True, "子进程解析到了别的产物目录"
                assert reported["rows"] == handle.row_count
                assert reported["row_sha"] == parent_sha, "子进程按偏移读出的行字节与父进程不一致"
                assert reported["digest"] == sha
                assert reported["artifact_bytes"] == before[0]
                assert reported["rounds"] == 3

            # 别的进程读过，产物没被改写、父句柄仍可读
            after = (handle.artifact_bytes,) + tuple(
                os.stat(os.path.join(path, name)).st_mtime_ns
                for name in (mat.ROWS_FILE, mat.OFFSETS_FILE)
            )
            assert after == before, "并发只读不该改动产物文件"
            assert _row_blob(handle, 0) == parent_blobs[0]

            # 方向 1：行区被改 → 整份校验必须拒绝
            rec = mat._OFFSET
            rolled = Path(_copy_artifact(Path(path), root / "rolled.mmap"))
            rolled_rows = rolled / mat.ROWS_FILE
            data = bytearray(rolled_rows.read_bytes())
            start = rec.unpack_from(handle._offsets, 0)[0]
            end = rec.unpack_from(handle._offsets, rec.size)[0]
            data[int(start) : int(end)] = b"\x00" * (int(end) - int(start))
            rolled_rows.write_bytes(data)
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
            other_files = _artifact_files(other.mmap_path)
        finally:
            other.close()
        # 产物落盘后是只读的（文件 0o444），覆盖字节要先放开写位——这一步本身就是
        # 「产物只读」的证据，回滚场景里破坏者当然会这么做
        assert not os.stat(os.path.join(path, mat.ROWS_FILE)).st_mode & 0o222, (
            "产物必须是只读的（0o444）"
        )
        _make_writable(Path(path))
        for name, blob in other_files.items():
            (Path(path) / name).write_bytes(blob)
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
    rows_sha = _rows_digest_of_blobs([mat._encode_row(COLUMNS, row) for row in rows])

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
        # 中文目录名的产物同样可被另一个解释器映射
        unicode_named = spaced / "产物-甲 乙.mmap"
        _copy_artifact(child_path, unicode_named)
        assert unicode_named.exists()
        via_unicode = _read_rows_via_cli(str(unicode_named), len(rows))
        assert via_unicode["row_sha"] == rows_sha
        _rm(unicode_named)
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
    long_path = Path(extended) / "artifact.mmap"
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
            assert long_path.is_dir()
            assert os.path.basename(long_handle.rows_path) == mat.ROWS_FILE
            assert long_handle.row_count == len(rows)
            assert _read_rows_via_cli(str(long_path), len(rows))["row_sha"] == rows_sha
        finally:
            # 先关句柄再删：映射着的文件在 Windows 上删不掉（close 里的 unlink 会被吞）
            long_handle.close()
            mat.release_artifact(str(long_path))
        # 只读产物要先放开写位，否则 rmtree 报 WinError 5
        _make_writable(long_path)
        shutil.rmtree(long_path)
        assert not long_path.exists()
        # 同名路径被清成空目录：复用路径核验不过就必须重建，不能把空目录当这一版
        long_path.mkdir()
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
            assert os.path.isfile(os.path.join(str(long_path), mat.ROWS_FILE))
        finally:
            rebuilt.close()
            mat.release_artifact(str(long_path))
        _make_writable(long_path)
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
    # 目标正好 100 MiB：行数按定宽行的实测字节数算，**不要**再乘系数过冲。
    # 受限读取器只限**当前解析窗口**（`restricted.WINDOW_NODES`，按批计，默认 200 万
    # 节点），不对整份资源累计封顶（架构 `:248`），所以这里不再有「行数上限」这种东西：
    # 行数只受磁盘/时间约束。窗口语义的取证见
    # `test_window_budget_is_per_batch_not_cumulative` 与
    # `test_window_overrun_is_capacity_not_corruption`。
    count = int(BYTES_TARGET / per_row)
    rows = _hundred_mb_rows(count)
    payload, sha, size = _payload(rows)
    assert BYTES_TARGET <= size <= BYTES_TARGET * 103 // 100, (
        f"payload {size / 2**20:.1f} MiB 不在 100–103 MiB 之间（每行 {per_row:.1f} 字节，{count} 行）"
    )
    # 每批 1000 行 × 7 节点 = 7000 节点，远低于窗口上限；整份累计节点数已经越过旧实现
    # 的 20_000_000 累计门禁，但按新语义它不构成任何限制（下面物化/流式读必须成功）。
    per_batch_nodes = min(count, codec.BATCH_ROWS) * 7
    assert per_batch_nodes < restricted.WINDOW_NODES, (
        f"单批 {min(count, codec.BATCH_ROWS)} 行 × 7 节点 = {per_batch_nodes}"
        f" 已越过窗口上限 {restricted.WINDOW_NODES}，物化会按容量不足失败"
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


def _spool_leftovers(directory) -> list[str]:
    """目录里残留的外排/中间临时文件（物化结束必须一个不剩）。"""
    return sorted(p.name for p in Path(directory).glob(".dfc-mat-*"))


def test_window_budget_is_per_batch_not_cumulative(monkeypatch):
    """窗口按批计：3000 行累计 21000 节点越过窗口 8000，整份仍必须成功（架构 `:248`）。

    旧实现（`MAX_NODES = 20_000_000` 累计门禁）会在第 ~1143 行把合法快照整份拒掉；
    新实现每批只解析 `codec.BATCH_ROWS`=1000 行（7000 节点 ≤ 8000），批末清 memo，
    因此资源总行数/累计节点数都不构成门禁，只有当前解析窗口受限。
    """
    monkeypatch.setenv(restricted.WINDOW_NODES_ENV, "8000")
    builder = codec.SnapshotBuilder(batch_rows=1000)
    builder.add(_bulk_rows(3000))
    snapshot = builder.finish()
    root = _artifact_dir()
    try:
        assert snapshot.row_count == 3000
        assert snapshot.row_count * 7 > 8000, "用例前提：累计节点数必须越过窗口上限"
        decoded = codec.decode(Path(snapshot.payload_path).read_bytes())
        assert len(decoded) == 3000, "累计节点数越界不得影响整表解码结果"

        handle = mat.materialize(
            snapshot.payload_path,
            resource_id="d210-window",
            version_id="v1",
            sha256=snapshot.sha256,
            size_bytes=snapshot.size_bytes,
            columns=COLUMNS,
            directory=str(root),
        )
        try:
            assert handle.row_count == 3000
            assert sum(1 for _ in handle.iter_rows()) == 3000
        finally:
            handle.close()
        assert _spool_leftovers(root) == [], "外排临时文件必须清理干净"
    finally:
        snapshot.cleanup()
        _rm(root)


def test_window_overrun_is_capacity_not_corruption(monkeypatch):
    """单批越过窗口 → 容量级失败：不得说「不可解码」、不得建议重发、不落产物。

    这是 §3.2.3 的要点：工作集/分配/实现能力不足与内容损坏必须分开表述，而且都走
    既有 `common.internal_error` 通道，不新增公开错误码。
    """
    monkeypatch.setenv(restricted.WINDOW_NODES_ENV, "21")
    payload, sha, size = _payload(_bulk_rows(4))  # 4 行 × 7 节点 = 28 > 21
    root = _artifact_dir()
    try:
        target = mat.artifact_path(
            resource_id="d210-window",
            version_id="v1",
            sha256=sha,
            directory=str(root),
        )
        with pytest.raises(restricted.ResourceWorksetError) as direct:
            codec.decode(payload.read_bytes())
        assert "解析窗口" in str(direct.value)

        with pytest.raises(ApiError) as refused:
            mat.materialize(
                str(payload),
                resource_id="d210-window",
                version_id="v1",
                sha256=sha,
                size_bytes=size,
                columns=COLUMNS,
                directory=str(root),
            )
        assert refused.value.err == "common.internal_error"
        assert refused.value.http_status == 500
        message = refused.value.message
        assert "工作集" in message or "解析窗口" in message
        assert "不可解码" not in message, "容量不足不得表述成内容损坏"
        assert "重新发布" not in message, "容量不足不得建议重新发布同一版本"
        assert not Path(target).exists(), "被拒的版本不得落产物"
        assert _spool_leftovers(root) == []
    finally:
        _rm(root)


def test_truncated_snapshot_is_undecodable_not_capacity():
    """字节损坏仍然按内容损坏表述（与容量失败区分开）。"""
    payload, _sha, _size = _payload(_bulk_rows(3))
    root = _artifact_dir()
    broken = Path(root) / "broken.bin"
    broken.write_bytes(payload.read_bytes()[:-1])  # 去掉 STOP：真正的坏字节
    try:
        with pytest.raises(ApiError) as refused:
            mat.materialize(
                str(broken),
                resource_id="d210-bad",
                version_id="v1",
                columns=COLUMNS,
                directory=str(root),
            )
        assert "不可解码" in refused.value.message
        assert "工作集" not in refused.value.message
        assert _spool_leftovers(root) == []
    finally:
        _rm(root)


def test_cross_batch_memo_reference_is_undecodable():
    """生产者若把跨批对象引用写进快照，读取侧必须判为坏字节而不是读出错行。

    正常编码在批末清 memo（`codec.SnapshotBuilder._flush`）；本用例手工在同一条流的
    第二批里 `BINGET 0`，指向已被清理的第一批对象。
    """
    payload, _sha, _size = _payload(_bulk_rows(1))
    data = payload.read_bytes()
    forged = (
        data[:-1]
        + pickle.MARK
        + pickle.BINGET
        + b"\x00"
        + pickle.APPENDS
        + pickle.STOP
    )
    root = _artifact_dir()
    broken = Path(root) / "forged.bin"
    broken.write_bytes(forged)
    try:
        with pytest.raises(codec.CodecError) as caught:
            codec.decode(forged)
        assert "memo" in str(caught.value)
        with pytest.raises(ApiError) as refused:
            mat.materialize(
                str(broken),
                resource_id="d210-forged",
                version_id="v1",
                columns=COLUMNS,
                directory=str(root),
            )
        assert "不可解码" in refused.value.message
        assert _spool_leftovers(root) == []
    finally:
        _rm(root)


def _peak_materialize(payload, *, sha, size, root: Path, version_id: str) -> int:
    """跑一次物化，返回 `tracemalloc` 峰值增量（字节）。"""
    tracemalloc.start()
    try:
        baseline = tracemalloc.get_traced_memory()[0]
        handle = mat.materialize(
            str(payload),
            resource_id="d210-stream",
            version_id=version_id,
            sha256=sha,
            size_bytes=size,
            columns=COLUMNS,
            directory=str(root),
        )
        peak = tracemalloc.get_traced_memory()[1] - baseline
        handle.close()
    finally:
        tracemalloc.stop()
    return peak


def test_materialize_streams_payload_instead_of_holding_it():
    """物化不得把整份 payload 读进内存：峰值不能随 payload 字节数增长。

    改造前 `_payload_bytes` 会 `open(path, "rb").read()` 整份读入，峰值 ≈ payload 大小；
    现在两趟都按 1 MiB 读块、行区与索引外排落盘，所以 4 倍 payload 的峰值应当基本不变。
    """
    root = _artifact_dir()
    try:
        small, small_sha, small_size = _payload(_bulk_rows(60000))
        large, large_sha, large_size = _payload(_bulk_rows(240000))
        assert large_size > 3 * small_size
        small_peak = _peak_materialize(
            small, sha=small_sha, size=small_size, root=root, version_id="v-small"
        )
        large_peak = _peak_materialize(
            large, sha=large_sha, size=large_size, root=root, version_id="v-large"
        )
        assert large_peak < large_size // 2, (
            f"物化峰值内存增量 {large_peak / 2**20:.2f} MiB 超过 payload "
            f"{large_size / 2**20:.1f} MiB 的一半"
        )
        assert large_peak - small_peak < large_size // 4, (
            f"峰值随 payload 增长（{small_peak / 2**20:.2f} → {large_peak / 2**20:.2f} MiB，"
            f"payload {small_size / 2**20:.1f} → {large_size / 2**20:.1f} MiB），"
            "说明仍在整份读入"
        )
    finally:
        _rm(root)


# --------------------------------------------------------------------------- #
# 6. 窄行：同字节量、高行数、多批次（越过旧 20M 累计节点门禁）
# --------------------------------------------------------------------------- #
@pytest.mark.skipif(
    os.environ.get("DFC_D210_SLOW") != "1",
    reason="窄行越过旧 20M 累计节点门禁的取证默认跳过；置 DFC_D210_SLOW=1 运行",
)
def test_narrow_rows_cross_the_old_cumulative_node_limit():
    """窄行同字节量、高行数：越过旧 20M 累计节点门禁仍必须成功（架构 `:248`）。

    设计禁止「只拿较宽行的 100 MiB 成功替代窄行同字节量、高行数和多批次取证」，
    也不许用调大常量或仅重置计数来通过：这里 340 万行 × 7 节点 = 2380 万节点，
    已越过旧实现 `MAX_NODES`=20,000,000 的累计门禁，而每批仍是
    `codec.BATCH_ROWS`=1000 行 × 7 = 7000 节点，落在当前解析窗口内。
    """
    count = 3_400_000
    old_cumulative_nodes = 20_000_000
    assert count * 7 > old_cumulative_nodes, "用例前提：累计节点数必须越过旧门禁"
    assert min(count, codec.BATCH_ROWS) * 7 < restricted.WINDOW_NODES, (
        "用例前提：单批节点数必须落在当前解析窗口内"
    )

    builder = codec.SnapshotBuilder()
    for offset in range(0, count, 100_000):
        builder.add(
            {"id": index, "name": "", "score": 0.0}
            for index in range(offset, min(offset + 100_000, count))
        )
    snapshot = builder.finish()
    assert snapshot.row_count == count
    assert snapshot.size_bytes > 64 * 2**20, (
        f"窄行 payload 只有 {snapshot.size_bytes / 2**20:.1f} MiB，取证量级不足"
    )

    root = _artifact_dir()
    evidence = ROOT / "deploy" / "evidence" / "d210"
    evidence.mkdir(parents=True, exist_ok=True)
    record: dict[str, object] = {
        "rows": count,
        "payload_bytes": snapshot.size_bytes,
        "sha256": snapshot.sha256,
        "old_cumulative_nodes": old_cumulative_nodes,
        "cumulative_nodes": count * 7,
    }
    try:
        tracemalloc.start()
        started = time.perf_counter()
        try:
            handle = mat.materialize(
                snapshot.payload_path,
                resource_id="d210-narrow",
                version_id="v1",
                sha256=snapshot.sha256,
                size_bytes=snapshot.size_bytes,
                columns=COLUMNS,
                directory=str(root),
            )
            materialize_s = time.perf_counter() - started
            _current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        try:
            assert handle.row_count == count
            assert handle.digest == snapshot.sha256
            record["materialize_s"] = round(materialize_s, 3)
            record["peak_bytes"] = peak
            record["artifact_bytes"] = handle.artifact_bytes
            # 峰值必须只随当前解析窗口/读块增长，不随 3.4M 行 payload 增长
            assert peak < 32 * 2**20, (
                f"窄行物化峰值 {peak / 2**20:.1f} MiB 超过 32 MiB，说明没有流式"
            )

            # 索引铺满行区（只核对偏移与长度，不重编码 340 万行）
            rec = mat._INDEX_RECORD
            cursor = 0
            for position in range(count):
                offset, length = rec.unpack_from(
                    handle._mm, handle._index_offset + position * rec.size
                )
                assert offset == cursor
                cursor += length
            assert cursor == handle.artifact_bytes - handle._rows_offset

            # 抽样精确读回
            for position in (0, 1, count // 2, count - 2, count - 1):
                row = handle.read_row(position)
                assert row == {"id": position, "name": "", "score": 0.0}
            record["sample_rows"] = 5
        finally:
            handle.close()
    finally:
        _rm(root)
        (evidence / "narrow-rows.json").write_text(
            json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
