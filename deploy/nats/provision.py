#!/usr/bin/env python3
"""渲染 DFC NATS 生产配置（TLS + 账号认证 + ACL），并把 NATS 五键写进角色 env。

为什么必须用脚本：口令不能进仓库，也不能出现在命令行/终端回显里。脚本第一次
运行随机生成每角色口令，写到 ``C:\\ProgramData\\dfc\\nats\\accounts.json``（0600），
之后幂等复用；``--rotate`` 才重置单个账号。

渲染产物：
  C:\\ProgramData\\dfc\\nats\\nats.conf     服务端配置（含明文口令，靠 ACL/0600 保护）
  C:\\ProgramData\\dfc\\nats\\accounts.json 账号口令台账（0600，供轮换/运维）
  C:\\ProgramData\\dfc\\etc\\dfc-*.env     追加 DFC_NATS_USER/PASSWORD/TLS_CA/TLS_VERIFY，
                                         删除 DFC_ALLOW_LOOPBACK_TARGETS（单机例外退场），
                                         node 的 staging 目录改到 ProgramData。

本脚本只打印路径与账号名，不打印口令。
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

DEFAULT_ROOT = Path(r"C:\ProgramData\dfc")
ROLE_USERS = {
    "api": "dfc-api",
    "sched": "dfc-sched",
    "resource": "dfc-resource",
    "node": "dfc-node",
}
TLS_FILES = ("ca.crt", "nats-server.crt", "nats-server.key")
MARKER = "# @@AUTHORIZATION@@"

ACL_BLOCK = """authorization {{
  timeout: 5

  users: [
{users}
  ]
}}"""

USER_BLOCK = """    {{
      user: "{user}"
      password: "{password}"
      permissions: {{
        publish: {{ allow: ["dfc.exec.>", "$JS.API.>", "$KV.>"] }}
        subscribe: {{ allow: ["dfc.exec.>", "$JS.API.>", "$JS.ACK.>", "$KV.>", "_INBOX.>"] }}
      }}
    }}"""


def die(msg: str) -> None:
    print(f"ERROR: {msg}", file=sys.stderr)
    raise SystemExit(2)


def load_accounts(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text("utf-8"))
    except (OSError, ValueError) as exc:
        die(f"账号台账损坏，拒绝继续（避免换掉现有口令）：{path}: {exc}")
    users = raw.get("users")
    if not isinstance(users, dict):
        die(f"账号台账缺 users 对象：{path}")
    return {str(k): str(v) for k, v in users.items()}


def save_accounts(path: Path, users: dict[str, str]) -> None:
    payload = {
        "generated_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "note": "DFC NATS 账号口令；0600；轮换用 provision.py --rotate <user>",
        "users": dict(sorted(users.items())),
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", "utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(path)


def render(conf: Path, template: Path, users: dict[str, str]) -> str:
    """只替换**独占一行**的占位符；模板说明文字里出现的同名字样保持原样。"""
    blocks = "\n".join(
        USER_BLOCK.format(user=user, password=users[user]) for user in users
    )
    acl = ACL_BLOCK.format(users=blocks)
    out: list[str] = []
    replaced = False
    for line in template.read_text("utf-8").splitlines():
        if line.strip() == MARKER:
            out.append(acl)
            replaced = True
        else:
            out.append(line)
    if not replaced:
        die(f"模板缺独占一行的授权块占位 {MARKER!r}：{template}")
    return "\n".join(out) + "\n"


def patch_env(
    path: Path,
    updates: dict[str, str],
    removals: set[str],
) -> list[str]:
    """原地更新 KEY=VALUE 文件，保留注释与顺序；返回变更摘要（不含口令）。"""
    if not path.exists():
        die(f"角色环境文件不存在：{path}")
    lines = path.read_text("utf-8").splitlines()
    seen: set[str] = set()
    out: list[str] = []
    for line in lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.split("=", 1)[0].strip()
            if key in removals:
                continue
            if key in updates:
                out.append(f"{key}={updates[key]}")
                seen.add(key)
                continue
            seen.add(key)
        out.append(line)
    for key, value in updates.items():
        if key not in seen:
            out.append(f"{key}={value}")
    path.write_text("\n".join(out).rstrip("\n") + "\n", "utf-8")
    changed = sorted(set(updates) - seen) + sorted(k for k in updates if k in seen)
    return changed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=str(DEFAULT_ROOT), help="ProgramData 根目录")
    parser.add_argument("--template", default="", help="NATS 配置模板（默认仓库内 secure 模板）")
    parser.add_argument("--env-dir", default="", help="角色 env 目录（默认 <root>/etc）")
    parser.add_argument("--rotate", action="append", default=[], metavar="USER",
                        help="重置指定账号口令（可多次；默认复用已生成口令）")
    parser.add_argument("--no-env", action="store_true", help="只渲染 NATS 配置，不碰角色 env")
    parser.add_argument("--dry-run", action="store_true", help="只打印计划，不写文件")
    parser.add_argument("--verify", action="store_true", help="写完后跑 nats-server -t 语法自检")
    args = parser.parse_args()

    root = Path(args.root)
    nats_dir = root / "nats"
    env_dir = Path(args.env_dir) if args.env_dir else root / "etc"
    template = Path(args.template) if args.template else Path(__file__).with_name("conf") / "nats-windows.secure.conf"
    conf_path = nats_dir / "nats.conf"
    accounts_path = nats_dir / "accounts.json"
    tls_dir = root / "tls"

    if not template.exists():
        die(f"模板不存在：{template}")
    missing_tls = [name for name in TLS_FILES if not (tls_dir / name).exists()]
    if missing_tls:
        die(f"TLS 材料缺失：{', '.join(str(tls_dir / n) for n in missing_tls)}")

    accounts = load_accounts(accounts_path)
    for role, user in ROLE_USERS.items():
        if user not in accounts or user in args.rotate:
            accounts[user] = secrets.token_urlsafe(24)
            print(f"账号 {user}（{role}）：{'轮换' if user in args.rotate else '新建'}口令")

    conf_text = render(conf_path, template, accounts)
    plan = [
        f"配置 → {conf_path}",
        f"台账 → {accounts_path}（{len(accounts)} 个账号，0600）",
    ]
    if not args.no_env:
        for role in ROLE_USERS:
            plan.append(f"env  → {env_dir / f'dfc-{role}.env'}（NATS 五键 + 去 loopback）")
    print("\n".join(plan))

    if args.dry_run:
        print("dry-run：未写入任何文件")
        return 0

    nats_dir.mkdir(parents=True, exist_ok=True)
    if conf_path.exists():
        backup = conf_path.with_name(
            f"nats.conf.bak-{dt.datetime.now():%Y%m%dT%H%M%S}"
        )
        shutil.copy2(conf_path, backup)
        print(f"旧配置备份 → {backup}")
    with conf_path.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(conf_text)
    os.chmod(conf_path, 0o600)
    save_accounts(accounts_path, accounts)

    if not args.no_env:
        node_staging = root / "data" / "node-upload"
        node_staging.mkdir(parents=True, exist_ok=True)
        for role, user in ROLE_USERS.items():
            updates = {
                "DFC_NATS_USER": user,
                "DFC_NATS_PASSWORD": accounts[user],
                "DFC_NATS_TLS_CA": str(tls_dir / "ca.crt"),
                "DFC_NATS_TLS_VERIFY": "1",
            }
            if role == "node":
                updates["DFC_NODE_UPLOAD_STAGING_DIR"] = str(node_staging)
            changed = patch_env(
                env_dir / f"dfc-{role}.env",
                updates,
                removals={"DFC_ALLOW_LOOPBACK_TARGETS"},
            )
            print(f"env {role}: 写入/更新 {len(changed)} 键，删除 DFC_ALLOW_LOOPBACK_TARGETS")

    if args.verify:
        exe = nats_dir / "nats-server.exe"
        if not exe.exists():
            die(f"nats-server.exe 不存在，无法自检：{exe}")
        proc = subprocess.run([str(exe), "-t", "-c", str(conf_path)],
                              capture_output=True, text=True)
        print("nats-server -t 输出：", (proc.stdout + proc.stderr).strip())
        if proc.returncode != 0:
            die("NATS 配置语法自检失败")
        print("NATS 配置语法自检：通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
