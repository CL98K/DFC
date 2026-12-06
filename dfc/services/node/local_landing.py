"""本机落位原语：同卷硬链接零拷贝，跨卷回退复制，失败不留半成品。

为什么单独一个模块：

- `upload.py` 的投送层描述的是「控制面暂存 → 目标机上传根」两段。当目标机就是本机
  （`executor.is_local_target` 且 `executor.same_platform`）时，字节已经落在同一台机器
  的 `DFC_NODE_UPLOAD_STAGING_DIR` 里，再走 SFTP 是绕远路且不必要；直接落位即可。
- NTFS 同一卷内 `os.link` 建硬链接是**零拷贝**，且 EEXIST 天然提供原子 no-replace
  语义（与 `ln -T` / `mklink /H` 一致，见 `upload.py` 约束 4）：目标已存在时原文件
  一个字节都不动。
- 跨卷（`EXDEV`，如 C: 暂存 → D: 上传根）、文件系统不支持硬链接（`ENOTSUP`，如
  FAT/exFAT/部分网络盘）、或链路数上限/权限不足（`EMLINK`/`EACCES`/`EPERM`）时，
  回退为「目标同目录临时文件 + fsync + 原子 no-replace 落位」的复制路径，并保证
  任何失败都只清理自己产出的临时文件，不留下半成品、不覆盖既有文件。

本模块是纯文件系统原语，不依赖 `upload.py`（避免循环导入）；「目标已存在」以原生
`FileExistsError` 表达，由调用方翻译成上传域的错误码。
"""

from __future__ import annotations

import contextlib
import errno
import os
import shutil
import uuid
from pathlib import Path

#: 与 `upload.py` 的临时前缀/后缀保持一致，便于运维按同一规则识别与清理残留。
_TEMP_PREFIX = ".dfc-upload-"
_TEMP_SUFFIX = ".part"

#: 复制分块大小（与 SFTP 投送一致）。
_CHUNK_BYTES = 1024 * 1024


def _fallback_errnos() -> frozenset[int]:
    """硬链接不可用、应回退为复制的错误号集合（按平台可用性取）。"""
    names = ("EXDEV", "ENOTSUP", "EOPNOTSUPP", "EMLINK", "EACCES", "EPERM", "ENOSYS")
    values = set()
    for name in names:
        value = getattr(errno, name, None)
        if isinstance(value, int):
            values.add(value)
    return frozenset(values)


_FALLBACK_ERRNOS = _fallback_errnos()


def _errno_of(exc: OSError) -> int | None:
    return exc.errno if exc.errno is not None else None


def _should_fallback(exc: OSError) -> bool:
    return _errno_of(exc) in _FALLBACK_ERRNOS


def _copy_stream(source: Path, destination: Path) -> None:
    """把 `source` 的字节写入一个已打开可写的 `destination`。

    单独抽出来是为了让「复制中途失败」可以被测试注入（monkeypatch 本函数），
    从而验证失败路径确实不留半成品。
    """
    with open(source, "rb") as src, open(destination, "wb") as out:
        shutil.copyfileobj(src, out, _CHUNK_BYTES)
        out.flush()
        os.fsync(out.fileno())


def _publish_exclusive(source: Path, target: Path) -> None:
    """目标文件系统连 `os.link` 都不支持时的最后兜底：**原子改名**落位（审计 N12）。

    `source` 是同目录临时文件，内容已复制、fsync 并校验过大小，这里只负责「给它正式名字」。

    旧实现在 O_EXCL 目标上**直接复制**：异常能被 `except` 清掉，但进程被强杀、机器掉电时
    不跑任何 `except`，正式名字下就留下截断的半文件。改名是原子的——正式名字要么不存在，
    要么是完整文件。

    不覆盖既有文件：`os.rename` 在 Windows 上本身 no-replace（目标存在即
    `FileExistsError`）；POSIX 的 `rename(2)` 会覆盖，所以先按存在性判冲突再改名。正常路径
    的排他性由 `os.link` 的 EEXIST 保证，仅「硬链接完全不可用」的末级兜底退化为
    「检查—改名」，该窗口已列进审计报告的设计裁决项。
    """
    if os.path.lexists(target):
        raise FileExistsError(errno.EEXIST, "目标已存在，拒绝覆盖", str(target))
    os.rename(source, target)


def place_local_file(staged: Path, target: Path) -> str:
    """把 `staged` 落到本机 `target`，返回实际使用的方法（`"hardlink"` / `"copy"`）。

    约定：

    - 目标已存在 → 抛 `FileExistsError`（调用方翻译成上传域 409），原文件不动；
    - 同卷可硬链接 → 零拷贝建链，`staged` 与 `target` 共享同一 inode；
    - 跨卷 / 不支持硬链接 → 复制到目标同目录的临时文件（fsync 后）再原子落位；
    - 任何失败 → 只清理自己产出的临时文件/未完成的落点，`staged` 原样保留。
    """
    staged = Path(staged)
    target = Path(target)
    if not staged.is_file():
        raise FileNotFoundError(f"暂存文件不存在，无法落位：{staged}")

    try:
        os.link(staged, target)
    except FileExistsError:
        raise
    except OSError as exc:
        if not _should_fallback(exc):
            raise
        _place_by_copy(staged, target)
        return "copy"
    return "hardlink"


def _place_by_copy(staged: Path, target: Path) -> None:
    """复制回退：目标同目录临时文件 → fsync → 原子 no-replace 落位，失败全清。"""
    directory = target.parent
    temp = directory / f"{_TEMP_PREFIX}{uuid.uuid4().hex}{_TEMP_SUFFIX}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    descriptor = os.open(temp, flags, 0o600)
    os.close(descriptor)
    try:
        _copy_stream(staged, temp)
        if temp.stat().st_size != staged.stat().st_size:
            raise OSError(errno.EIO, "复制后大小与暂存文件不一致，放弃落位")
        try:
            # 同目录 → 同卷，硬链接给出 EEXIST 语义的原子落位
            os.link(temp, target)
        except FileExistsError:
            raise
        except OSError as exc:
            if not _should_fallback(exc):
                raise
            _publish_exclusive(temp, target)
    finally:
        with contextlib.suppress(OSError):
            temp.unlink()
