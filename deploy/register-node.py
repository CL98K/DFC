#!/usr/bin/env python
"""登记本机为 DFC 节点（生产口径）。

契约 §9.6：节点远程维护的 OS 凭据（username/password）必须成对、AES-GCM 入库、
响应/日志不回显。因此本脚本**只从环境变量读取**：

    DFC_NODE_OS_USERNAME / DFC_NODE_OS_PASSWORD

缺任一变量时明确打印「未提供 OS 维护凭据，跳过登记」并以 0 退出（不伪造成功）。
其余配置从 ``--env-file``（默认 C:\\ProgramData\\dfc\\etc\\dfc-node.env）读取：
DFC_DB_DSN、DFC_SECRET_KEY、DFC_NODE_ID（用作 name 默认值）。

用法（管理员/运维在节点主机执行）：
    set DFC_NODE_OS_USERNAME=administrator
    set DFC_NODE_OS_PASSWORD=********
    python deploy/register-node.py --ip 192.168.1.20 --install-dir C:\\ProgramData\\dfc\\node

成功后节点 status=pending、quota=1；需等合格报告才进入可调度。
退出码：0=已登记或按约定跳过；2=配置缺失；3=登记失败（如已存在）。
"""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import socket
import sys
from pathlib import Path


def load_env_file(path: Path) -> None:
    for line in path.read_text(encoding="utf-8").splitlines():
        t = line.strip()
        if not t or t.startswith("#") or "=" not in t:
            continue
        k, v = t.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="登记本机为 DFC 节点（凭据只走环境变量）")
    p.add_argument("--env-file", default=r"C:\ProgramData\dfc\etc\dfc-node.env")
    # name/ip 的默认值不能在这里求：env file 还没加载（审计 D12）。留 None，由 resolve_identity 补。
    p.add_argument("--name", default=None, help="节点名；缺省用 DFC_NODE_ID，再缺省用主机名（均可由 --env-file 提供）")
    p.add_argument("--ip", default=None, help="节点 IP；缺省用 DFC_NODE_IP（可由 --env-file 提供）")
    p.add_argument("--os", default=platform.system() or None)
    p.add_argument("--arch", default=platform.machine() or None)
    p.add_argument("--install-dir", default=r"C:\ProgramData\dfc\node")
    p.add_argument("--ssh-port", type=int, default=22)
    return p.parse_args(argv)


def resolve_identity(args: argparse.Namespace) -> None:
    """env file 已进 os.environ 之后再定 name/ip：CLI > 进程环境 > env file > 兜底（审计 D12）。"""
    args.name = args.name or os.environ.get("DFC_NODE_ID") or socket.gethostname()
    args.ip = args.ip or os.environ.get("DFC_NODE_IP", "")


async def run(args: argparse.Namespace) -> int:
    import dfc.config as config
    from dfc.services.node.node import ApiError, create_node
    from dfc.store.pg import Database

    if not args.ip:
        print("ERROR: missing node IP (use --ip or DFC_NODE_IP; hostname is not accepted)")
        return 2
    keyring = config.load_keyring()
    if keyring is None:
        print("ERROR: DFC_SECRET_KEY missing; cannot encrypt OS credentials (refusing plaintext)")
        return 2

    db = Database(config.require_dsn(), name="dfc-register-node", min_size=1, max_size=1)
    await db.open()
    try:
        node = await create_node(
            db,
            name=args.name,
            ip=args.ip,
            os=args.os,
            arch=args.arch,
            install_dir=args.install_dir,
            ssh_port=args.ssh_port,
            username=os.environ.get("DFC_NODE_OS_USERNAME"),
            password=os.environ.get("DFC_NODE_OS_PASSWORD"),
            keyring=keyring,
        )
    except ApiError as exc:
        if exc.code == "node.exists":
            print(f"SKIP: node already exists ({args.name} / {args.ip}), not re-registered.")
            return 0
        print(f"ERROR: registration failed: {exc.code} {exc}")
        return 3
    finally:
        await db.close()
    print(
        "OK: node registered "
        f"id={node['id']} name={node['name']} ip={node['ip']} "
        f"status={node['status']} quota={node['quota']} "
        " (OS credentials stored with AES-GCM, never echoed)"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    env_file = Path(args.env_file)
    if env_file.exists():
        load_env_file(env_file)
    else:
        print(f"ERROR: env file not found: {env_file}")
        return 2
    # env file 进 os.environ 之后才解析 name/ip 默认值（审计 D12）
    resolve_identity(args)
    if not os.environ.get("DFC_NODE_OS_USERNAME") or not os.environ.get("DFC_NODE_OS_PASSWORD"):
        print(
            "SKIP: no OS maintenance credentials (DFC_NODE_OS_USERNAME / DFC_NODE_OS_PASSWORD); registration skipped.\n"
            "      This is the documented behaviour, not a success; ask operations to set both variables and rerun."
        )
        return 0
    if sys.platform == "win32":
        # psycopg 3 异步在 Windows 需要 SelectorEventLoop（Proactor 不支持 socket 等待）
        return asyncio.run(run(args), loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
