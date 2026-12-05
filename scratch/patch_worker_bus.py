# -*- coding: utf-8 -*-
"""worker 入口：D1 fail-closed 门禁 + require_bus + 关闭总线。"""
from __future__ import annotations

import pathlib
import sys

ROOT = pathlib.Path(r"C:\Users\black\Desktop\WorkerSpace\DFC")
REL = "dfc/cli/worker.py"


def read() -> list[str]:
    raw = (ROOT / REL).read_bytes()
    sep = "\r\n" if b"\r\n" in raw else "\n"
    return raw.decode("utf-8").split(sep)


def write(lines: list[str]) -> None:
    raw = (ROOT / REL).read_bytes()
    sep = "\r\n" if b"\r\n" in raw else "\n"
    with open(ROOT / REL, "wb") as fh:
        fh.write(sep.join(lines).encode("utf-8"))


def find(lines: list[str], needle: str) -> int:
    hits = [i for i in range(len(lines)) if lines[i] == needle]
    if len(hits) != 1:
        sys.exit(f"anchor not unique: {needle!r} -> {hits}")
    return hits[0]


def find_seq(lines: list[str], block: list[str]) -> int:
    hits = [
        i
        for i in range(len(lines) - len(block) + 1)
        if lines[i:i + len(block)] == block
    ]
    if len(hits) != 1:
        sys.exit(f"sequence not unique: {block[0]!r} -> {hits}")
    return hits[0]


lines = read()

if "from dfc.runtime.transport import factory as bus_factory" not in "\n".join(lines):
    at = find(lines, "from dfc.runtime.worker.supervisor import LeaseHeld, WorkerSupervisor")
    lines[at + 1:at + 1] = [
        "from dfc.runtime.transport import factory as bus_factory",
        "from dfc.runtime.transport.protocol import TransportError",
    ]
    write(lines)
    print("worker: imports added")
else:
    print("worker: imports present")

lines = read()

if 'common.emit("bus_not_configured"' not in "\n".join(lines):
    at = find(lines, '    node_id = args.node_id or common.instance_id("worker")')
    gate = [
        "",
        "    # D1：生产执行面必须经数据总线。`DFC_BUS` 没被显式配置就拒绝启动——生产角色不许",
        "    # 静默退化成 LocalBus，也不许回到「落库即已发布」（`docs/design/可观测性.md:162`、",
        "    # `docs/design/接口契约.md:1279`）。走 EXIT_CONFIG(2)，与其它配置错误一致。",
        "    try:",
        "        bus_factory.bus_kind(require=True)",
        "    except TransportError as exc:",
        "        common.emit(",
        '            "bus_not_configured",',
        "            node_id=node_id,",
        "            kind=exc.kind,",
        "            detail=exc.message,",
        "        )",
        "        raise config.ConfigError(exc.message) from exc",
    ]
    lines[at + 1:at + 1] = gate
    write(lines)
    print("worker: fail-closed gate added")
else:
    print("worker: gate present")

lines = read()

if "require_bus=True" not in "\n".join(lines):
    at = find(lines, "    supervisor = WorkerSupervisor(db, dsn, node_id=node_id)")
    lines[at] = "    supervisor = WorkerSupervisor(db, dsn, node_id=node_id, require_bus=True)"
    write(lines)
    print("worker: require_bus wired")
else:
    print("worker: require_bus present")

lines = read()

tail = [
    "    finally:",
    "        await supervisor.release_lease()",
    "        await db.close()",
]
if "        await supervisor.close_bus()" not in "\n".join(lines):
    at = find_seq(lines, tail)
    lines[at + 1:at + 1] = ["        await supervisor.close_bus()"]
    write(lines)
    print("worker: close_bus added")
else:
    print("worker: close_bus present")
