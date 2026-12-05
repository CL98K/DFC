#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PostgreSQL WAL 归档程序（archive_command 目标）。

设计依据：``docs/design/部署与运维.md`` §3.1.1「归档程序成功语义」：
  * 仅当目标 WAL 已**持久化且可回读取证**时才返回 0；
  * PG 会重试，同名同内容已持久存在可**幂等成功**；
  * **同名异内容必须失败并报警**，禁止覆盖或吞错；
  * 不得用「总返回成功的空命令」清积压。

调用约定（由 archive_command 传入，两个位置参数）：

    dfc_archive_wal.py <源 WAL 绝对路径> <WAL 文件名> [目标目录]

目标目录优先级：第三个参数 > 环境变量 ``DFC_PG_ARCHIVE_DIR``。

退出码：0 = 已持久化并回读校验通过（含幂等命中）；1 = 任何失败（PG 会重试并计入
``pg_stat_archiver.failed_count``）；2 = 用法错误。

安全语义：先写同目录临时文件并 fsync，再以「不覆盖」方式原子发布（Windows 用
``os.link``，POSIX 用 ``os.link``/``O_EXCL`` 兜底），最后**从目标文件重新读回**校验
sha256 与长度。任何一步不符即失败，绝不覆盖既有文件。
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sys
import time
from datetime import datetime, timezone

CHUNK = 1024 * 1024
INDEX_NAME = "archive_index.log"


def _sha256(path: str) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            block = fh.read(CHUNK)
            if not block:
                break
            h.update(block)
            size += len(block)
    return h.hexdigest(), size


def _log(target_dir: str, message: str) -> None:
    """尽力写一行诊断日志；日志失败不影响归档判定。"""
    try:
        line = "%s %s\n" % (datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), message)
        with open(os.path.join(target_dir, INDEX_NAME), "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
    except OSError:
        pass


def _publish_no_overwrite(tmp_path: str, dst_path: str) -> None:
    """把临时文件以「目标已存在即失败」的方式发布。

    Windows/POSIX 都支持 ``os.link``：目标存在时抛 ``FileExistsError``，天然不覆盖。
    文件系统不支持硬链接时退回 ``O_EXCL`` 复制（同样不覆盖）。
    """
    try:
        os.link(tmp_path, dst_path)
        os.unlink(tmp_path)
        return
    except FileExistsError:
        raise
    except OSError:
        pass
    fd = os.open(dst_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
    try:
        with os.fdopen(fd, "wb") as out, open(tmp_path, "rb") as src:
            shutil.copyfileobj(src, out, CHUNK)
            out.flush()
            os.fsync(out.fileno())
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def archive(src: str, name: str, target_dir: str) -> int:
    if not os.path.isfile(src):
        _log(target_dir, "FAIL missing-source %s" % src)
        return 1
    src_sha, src_size = _sha256(src)
    dst = os.path.join(target_dir, name)

    if os.path.exists(dst):
        dst_sha, dst_size = _sha256(dst)
        if dst_sha == src_sha and dst_size == src_size:
            # 幂等：既有副本内容一致，直接成功（PG 重试路径）。
            _log(target_dir, "OK   idempotent %s %d %s" % (name, dst_size, dst_sha))
            return 0
        _log(
            target_dir,
            "FAIL collision %s src=%d/%s dst=%d/%s（同名异内容，禁止覆盖）"
            % (name, src_size, src_sha, dst_size, dst_sha),
        )
        return 1

    tmp = "%s.tmp-%d" % (dst, os.getpid())
    try:
        with open(src, "rb") as fsrc, open(tmp, "wb") as fdst:
            shutil.copyfileobj(fsrc, fdst, CHUNK)
            fdst.flush()
            os.fsync(fdst.fileno())
        tmp_sha, tmp_size = _sha256(tmp)
        if tmp_sha != src_sha or tmp_size != src_size:
            _log(target_dir, "FAIL staged-mismatch %s %d/%s" % (name, tmp_size, tmp_sha))
            return 1
        _publish_no_overwrite(tmp, dst)
    except FileExistsError:
        # 并发/重试期间别人先发布了同名文件：按幂等规则复核。
        dst_sha, dst_size = _sha256(dst)
        if dst_sha == src_sha and dst_size == src_size:
            _log(target_dir, "OK   idempotent-race %s %d %s" % (name, dst_size, dst_sha))
            return 0
        _log(target_dir, "FAIL collision-race %s" % name)
        return 1
    except OSError as exc:
        _log(target_dir, "FAIL io %s %s" % (name, exc))
        return 1
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass

    # 回读取证：从落盘的目标文件重新算摘要。
    dst_sha, dst_size = _sha256(dst)
    if dst_sha != src_sha or dst_size != src_size:
        _log(target_dir, "FAIL readback %s %d/%s" % (name, dst_size, dst_sha))
        return 1
    _log(target_dir, "OK   archived %s %d %s" % (name, dst_size, dst_sha))
    return 0


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        sys.stderr.write("用法：dfc_archive_wal.py <源 WAL> <WAL 文件名> [目标目录]\n")
        return 2
    src, name = argv[1], argv[2]
    target_dir = argv[3] if len(argv) > 3 else os.environ.get("DFC_PG_ARCHIVE_DIR", "")
    if not target_dir:
        sys.stderr.write("缺少目标目录：传第三个参数或设置 DFC_PG_ARCHIVE_DIR\n")
        return 2
    try:
        os.makedirs(target_dir, exist_ok=True)
    except OSError as exc:
        sys.stderr.write("目标目录不可用：%s\n" % exc)
        return 1
    started = time.time()
    code = archive(src, name, target_dir)
    if code == 0:
        _log(target_dir, "     took %.3fs" % (time.time() - started))
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv))
