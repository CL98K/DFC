#!/usr/bin/env python
"""`restore_command` 的 Python 入口（Windows/PG19 不依赖 cmd 内建语法）。

设计 §6.3 要求连续 WAL 可自动取回，而 Windows 上 `cmd.exe` 不支持
`copy /y ... && ...` 这种 restore_command 常见写法（D-257 三条写法全被拒）。
这里用 Python 脚本承担同样职责：

    restore_command = '"C:\\Program Files\\Python313\\python.exe" "C:\\ProgramData\\dfc\\pg\\restore_wal.py" %f %p'

参数来自 PG：`%f` = WAL 文件名，`%p` = 目标路径（通常在 pg_wal/ 下）。
归档目录取第三参数或环境变量 `DFC_PG_ARCHIVE_DIR`。

退出码（PG 的约定）：0 取回成功；1 归档里没有该 WAL（PG 会继续等/重试）；
2 配置错误（缺归档目录、WAL 名非法）；3 拷贝/落盘失败。任何非 0 都不会
假装成功，也不会留下半截目标文件。
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path

EXIT_MISSING = 1
EXIT_CONFIG = 2
EXIT_IO = 3


def _fail(code: int, message: str) -> int:
    # PG 会忽略 stdout，但保留 stderr 便于 postgresql.log 里排查
    print(f"restore_wal: {message}", file=sys.stderr)
    return code


def _safe_name(name: str) -> bool:
    return bool(name) and "/" not in name and "\\" not in name and name not in {".", ".."} and not name.startswith("~")


def restore(wal_name: str, dest: Path, archive_dir: Path) -> int:
    if not _safe_name(wal_name):
        return _fail(EXIT_CONFIG, f"非法 WAL 文件名：{wal_name!r}")
    if not archive_dir.is_dir():
        return _fail(EXIT_CONFIG, f"归档目录不存在：{archive_dir}")
    source = archive_dir / wal_name
    if not source.is_file():
        return _fail(EXIT_MISSING, f"归档中没有 {wal_name}（{source}）")
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".restore_wal-", dir=str(dest.parent))
        os.close(fd)
        tmp = Path(tmp_name)
        try:
            with open(source, "rb") as src, open(tmp, "wb") as out:
                shutil.copyfileobj(src, out, length=1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if tmp.stat().st_size != source.stat().st_size:
                raise OSError("拷贝后大小与源文件不一致")
            os.replace(tmp, dest)
            return 0
        finally:
            if tmp.exists():
                tmp.unlink()
    except OSError as exc:
        return _fail(EXIT_IO, f"取回 {wal_name} 到 {dest} 失败：{exc}")


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) < 2:
        return _fail(EXIT_CONFIG, "用法：restore_wal.py WAL_FILE DEST [ARCHIVE_DIR]")
    wal_name, dest_text = args[0], args[1]
    archive_text = args[2] if len(args) >= 3 else os.environ.get("DFC_PG_ARCHIVE_DIR", "")
    if not archive_text:
        return _fail(EXIT_CONFIG, "没有归档目录：给第 3 个参数或设置 DFC_PG_ARCHIVE_DIR")
    return restore(wal_name, Path(dest_text), Path(archive_text))


if __name__ == "__main__":
    raise SystemExit(main())
