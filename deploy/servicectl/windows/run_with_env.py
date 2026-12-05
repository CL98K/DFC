#!/usr/bin/env python
"""Run a DFC module with an environment loaded from a role env file.

Why: service wrappers must not put `DFC_DB_DSN` / `DFC_SECRET_KEY` on the command
line (Windows `wmic process get commandline` and Linux `/proc/<pid>/cmdline` are
world-readable). This launcher keeps argv clean: only the env-file path and the
module name appear, secrets are read from a 0640 file and injected into the child
process environment.

Usage:
    python run_with_env.py C:\\ProgramData\\dfc\\etc\\dfc-node.env \\
        --module dfc.cli.worker -- --node-id NODE-1

The file uses `KEY=VALUE` lines (`#` comments and blank lines ignored, optional
surrounding quotes stripped), the same shape as `deploy/etc/dfc/*.env.example`.
Values already present in the launcher environment are kept unless the file sets
them (file wins), so `DFC_MONITOR_ENV_DIR` etc. can be overridden by the caller.

Under a service or `cmd /c ... >> log 2>&1` redirect, CPython encodes stdout/stderr
with `locale.getpreferredencoding()` (cp936 on a Chinese Windows host), so Chinese
log lines land on disk as GBK bytes while the collector reads UTF-8: mojibake, and
`UnicodeEncodeError` for characters GBK cannot represent. This launcher therefore
forces UTF-8 stdio before importing the target module and exports
`PYTHONIOENCODING=utf-8` so the monitor's child controls (spawned with inherited
environment) use UTF-8 too.
"""

from __future__ import annotations

import argparse
import os
import runpy
import sys
from pathlib import Path


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key:
            values[key] = value
    return values


def _force_utf8_stdio() -> None:
    """stdout/stderr 恒按 UTF-8，不跟随控制台/重定向的本地代码页。

    与 `dfc/cli/servicectl.py::_force_utf8_streams` 同一口径：Windows 上被重定向的
    标准流默认按 ANSI 代码页（中文系统为 cp936）编码，中文日志因此变成 GBK 字节，
    采集侧按 UTF-8 读就是乱码；GBK 表示不了的字符还会抛 `UnicodeEncodeError`。
    日志与结构化事件都要求 UTF-8，所以先改标准流，再运行目标模块。
    """
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:  # 被替换成无 reconfigure 的流时保持原样
            continue
        try:
            reconfigure(encoding="utf-8", errors="backslashreplace")
        except (OSError, ValueError):  # 流已关闭等：宁可不改，也不挡启动
            pass


def _repo_root() -> Path | None:
    """Walk up from this launcher to the checkout root (the dir holding dfc/__init__.py)."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "dfc" / "__init__.py").is_file():
            return parent
    return None


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    # Split on the first standalone `--`: everything after it belongs to the module,
    # so module flags (`--node-id`, `--once`, ...) never confuse this parser.
    if "--" in raw:
        split = raw.index("--")
        own, rest = raw[:split], raw[split + 1 :]
    else:
        own, rest = raw, []
    parser = argparse.ArgumentParser(prog="dfc-run-with-env")
    parser.add_argument("env_file", metavar="ENV_FILE")
    parser.add_argument("--module", required=True, metavar="MODULE")
    args = parser.parse_args(own)

    path = Path(args.env_file)
    if not path.is_file():
        print(f"env file not found: {path}", file=sys.stderr)
        return 2
    env = load_env_file(path)
    if not env:
        print(f"env file has no KEY=VALUE lines: {path}", file=sys.stderr)
        return 2
    os.environ.update(env)
    # 监控拉起的控制子进程继承本进程环境：给它们也钉住 UTF-8，否则每个新解释器
    # 又会回到控制台代码页；env 文件里显式设置的值优先。
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    _force_utf8_stdio()
    root = _repo_root()
    if root is not None and str(root) not in sys.path:
        sys.path.insert(0, str(root))

    rest = list(rest)
    sys.argv = [args.module, *rest]
    runpy.run_module(args.module, run_name="__main__", alter_sys=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
