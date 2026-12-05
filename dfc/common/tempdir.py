"""临时目录口径：进程内所有临时文件默认落**项目** `TEMP/`，不落系统临时目录。

为什么需要这一层：`tempfile.gettempdir()` 在 Windows 上解析到
`C:\\Users\\<user>\\AppData\\Local\\Temp`，在 Linux 上解析到 `/tmp`。两者都在工程
目录之外——出事时没人会去那儿找残留，清理脚本也不会覆盖它，RDP/容器里还会因为
`%TEMP%` 的 ACL 与磁盘配额产生与业务无关的失败（本项目实测过 `mkstemp` 在宿主
接管 ACL 的目录里挂死，见 `dfc/services/resource/tabular.py` 的注释）。

因此统一约定：**临时文件属于项目产物**，与 `logs/`、`data/` 同级放在 `TEMP/` 下，
按需建子目录（`TEMP/pytest/`、`TEMP/<prefix>*/`）。`TEMP/` 已在 `.gitignore` 里。

用法（三选一，优先级从高到低）：

1. 显式调用 :func:`temp_dir` / :func:`temp_file` 拿路径——新代码优先用这个；
2. 进程启动时调 :func:`configure`（`dfc.app.main`、`dfc.cli.common.launch`、
   `tests/conftest.py` 已接），此后**所有**未显式传 `dir=` 的
   `tempfile.mkstemp/NamedTemporaryFile/TemporaryDirectory/gettempdir` 都跟着走；
3. 环境变量 `DFC_TEMP_DIR` 直接指定根目录（运维/CI 想放到别的盘时用）。

`configure` 同时写 `TMP`/`TEMP`/`TMPDIR` 三个环境变量：Windows 只认前两个、
POSIX 只认 `TMPDIR`，而子进程（`dfc/services/operator` 起的命令、node 执行器）
往往自己读环境变量而不读本模块的 `tempfile.tempdir`。
"""

from __future__ import annotations

import os
import tempfile
import time
from pathlib import Path

#: 覆盖根目录的环境变量（留空则用 `<项目根>/TEMP`）
ENV_TEMP_DIR = "DFC_TEMP_DIR"

#: 默认目录名，与 `logs/`、`data/` 同级
DIR_NAME = "TEMP"

#: 本进程已生效的根目录；`None` 表示还没 configure 过
_configured: Path | None = None


def project_root() -> Path:
    """项目根（`dfc/common/tempdir.py` 往上三级）。

    不从 `dfc.config.BASE_DIR` 取，是为了让本模块在 `dfc.config` 之前可用
    （`dfc.config` 自己也可能在导入期写临时文件），避免循环导入。
    """
    return Path(__file__).resolve().parents[2]


def temp_root() -> Path:
    """临时文件根目录；`DFC_TEMP_DIR` 优先，其次 `<项目根>/TEMP`。不存在则创建。"""
    raw = os.environ.get(ENV_TEMP_DIR, "").strip()
    root = Path(raw).expanduser() if raw else project_root() / DIR_NAME
    root.mkdir(parents=True, exist_ok=True)
    return root


def subdir(name: str) -> Path:
    """`TEMP/<name>`（例如 `pytest`）；不存在则创建。"""
    if not name or "/" in name or "\\" in name:
        raise ValueError(f"临时子目录名不合法：{name!r}")
    path = temp_root() / name
    path.mkdir(parents=True, exist_ok=True)
    return path


def configure(*, child: str | None = None, force: bool = False) -> Path:
    """把本进程的临时目录口径切到项目 `TEMP/`（或 `TEMP/<child>`）。

    幂等：重复调用只返回已生效的目录，除非 `force=True`（测试里切换目录用）。
    返回生效的目录。
    """
    global _configured
    if _configured is not None and not force:
        return _configured
    root = subdir(child) if child else temp_root()
    text = str(root)
    for name in ("TMP", "TEMP", "TMPDIR"):
        os.environ[name] = text
    # `tempfile` 在首次使用时缓存 `gettempdir()`；直接赋值绕开缓存。
    tempfile.tempdir = text
    _configured = root
    return root


def configured() -> Path | None:
    """本进程当前生效的临时目录（未 configure 时为 `None`，便于测试断言）。"""
    return _configured


def temp_dir(prefix: str = "dfc-") -> Path:
    """在项目 `TEMP/` 下新建一个临时目录并返回路径（调用方负责清理）。

    不用 `tempfile.mkdtemp()`：它按 0700 建目录，在这台机器上（宿主接管 ACL 的
    Windows）建出来的目录连本进程都删不掉——实测 `shutil.rmtree` 报
    `PermissionError: [WinError 5]`。同样的坑 `dfc/services/resource/tabular.py`
    已经踩过（见该文件 D-211 注释）。这里用默认权限的 `mkdir` + 进程号+单调时间
    拼名，撞名概率足够低，且目录用完能删。
    """
    base = temp_root()
    for attempt in range(100):
        path = base / f"{prefix}{os.getpid()}-{time.time_ns()}-{attempt}"
        try:
            path.mkdir()
        except FileExistsError:  # pragma: no cover - 撞名几乎不可能
            continue
        return path
    raise RuntimeError(f"在 {base} 下连续 100 次都没抢到临时目录名（prefix={prefix}）")  # pragma: no cover


def temp_file(prefix: str = "dfc-", suffix: str = "") -> Path:
    """在项目 `TEMP/` 下预留一个临时文件路径并立即关闭句柄（调用方负责写/清理）。"""
    handle, name = tempfile.mkstemp(prefix=prefix, suffix=suffix, dir=str(temp_root()))
    os.close(handle)
    return Path(name)
