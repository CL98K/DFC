"""临时：在 WSL(Ubuntu-20.04) 里执行命令并回显（xcl + 可选 sudo）。

用法：python tmp-e2e/wslrun.py "ps -eo pid,cmd | grep dfc" [--sudo] [--timeout 60]

说明：python subprocess 起 wsl.exe 会 E_ACCESSDENIED（差异文档 9.18.6），故统一走
WSL 内 sshd（127.0.0.1:22），复用 asyncssh + sudo。
"""
from __future__ import annotations

import asyncio
import shlex
import sys

import asyncssh

USER = "xcl"
PASSWORD = "DfcWsl#2026node"


async def main() -> int:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    sudo = "--sudo" in sys.argv
    timeout = 60
    for i, a in enumerate(sys.argv):
        if a == "--timeout" and i + 1 < len(sys.argv):
            timeout = int(sys.argv[i + 1])
    command = args[0]
    async with asyncssh.connect(
        "127.0.0.1", port=22, username=USER, password=PASSWORD, known_hosts=None
    ) as conn:
        full = command if not sudo else f"sudo -S -p '' bash -lc {shlex.quote(command)}"
        res = await conn.run(full, input=(PASSWORD + "\n") if sudo else None, check=False, timeout=timeout)
        sys.stdout.write(res.stdout or "")
        sys.stderr.write(res.stderr or "")
        print(f"[rc={res.exit_status}]")
        return 0 if res.exit_status == 0 else 1


sys.exit(asyncio.run(main()))
