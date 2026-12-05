# -*- coding: utf-8 -*-
"""修 child.py 上一次补丁的错位，并补完 TransportError 回帧 / close_bus / runner 关键字。"""
from __future__ import annotations

import pathlib
import sys

ROOT = pathlib.Path(r"C:\Users\black\Desktop\WorkerSpace\DFC")
REL = "dfc/runtime/worker/child.py"


def read() -> list[str]:
    return (ROOT / REL).read_bytes().decode("utf-8").split("\n")


def write(lines: list[str]) -> None:
    with open(ROOT / REL, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines))


def find_seq(lines: list[str], block: list[str], *, start: int = 0) -> int:
    hits = [
        i
        for i in range(start, len(lines) - len(block) + 1)
        if lines[i:i + len(block)] == block
    ]
    if len(hits) != 1:
        sys.exit(f"sequence not unique: {block[0]!r} -> {hits}")
    return hits[0]


def find(lines: list[str], needle: str) -> int:
    hits = [i for i in range(len(lines)) if lines[i] == needle]
    if len(hits) != 1:
        sys.exit(f"anchor not unique: {needle!r} -> {hits}")
    return hits[0]


lines = read()

# ---- 1. 修错位：`    try:` 重复 + on_progress 定义被误删 ----------------
broken = [
    "    try:",
    "    try:",
    '            data = dict(info)',
    '            data["event_seq"] = next(seq)',
    '            send(ipc.FRAME_PROGRESS, data)',
    "",
    "        runner = StepRunner(",
]
fixed = [
    "    try:",
    "        def on_progress(info: dict[str, Any]) -> None:",
    '            data = dict(info)',
    '            data["event_seq"] = next(seq)',
    '            send(ipc.FRAME_PROGRESS, data)',
    "",
    "        if plan.use_bus:",
    "            # 生产角色（`require_bus`）拿不到 Bus 就直接失败，不回退到「落库即已发布」。",
    "            bus = bus_factory.build_bus(require=plan.require_bus)",
    "",
    "        runner = StepRunner(",
]
if "        if plan.use_bus:" not in "\n".join(lines):
    at = find_seq(lines, broken)
    lines[at:at + len(broken)] = fixed
    write(lines)
    print("child: repaired broken region")
else:
    print("child: region already fine")

lines = read()

# ---- 2. runner 关键字 ----------------------------------------------------
if "            bus=bus," not in "\n".join(lines):
    at = find(lines, "            on_progress=on_progress,")
    lines[at + 1:at + 1] = ["            bus=bus,", "            require_bus=plan.require_bus,"]
    write(lines)
    print("child: runner bus kwarg added")
else:
    print("child: runner bus kwarg present")

lines = read()

# ---- 3. TransportError 回帧 ---------------------------------------------
if "    except TransportError as exc:" not in "\n".join(lines):
    hits = [i for i, line in enumerate(lines) if line.startswith("    except BaseException as exc:")]
    if len(hits) != 1:
        sys.exit(f"BaseException anchor -> {hits}")
    at = hits[0]
    block = [
        "    except TransportError as exc:",
        "        # 总线错误原样回帧：父进程按 `exc.kind` 落 step 失败原因（`nats_unreachable` /\n"
        "        # `bus_not_configured` 等），不吞成 internal；PubAck 丢失时 `detail.outcome=\"unknown\"`。",
        "        try:",
        '            send(ipc.FRAME_ERROR, {"kind": exc.kind, "message": exc.message})',
        "        except Exception:  # noqa: BLE001 - 管道对端已断，回帧失败不影响退出",
        "            pass",
    ]
    lines[at:at] = block
    write(lines)
    print("child: TransportError frame added")
else:
    print("child: TransportError frame present")

lines = read()

# ---- 4. finally 关总线 ---------------------------------------------------
if "                await bus.close()" not in "\n".join(lines):
    at = find(lines, "    finally:")
    if lines[at + 1] != "        conn.close()":
        sys.exit(f"finally body unexpected: {lines[at + 1]!r}")
    lines[at + 1:at + 1] = [
        "        if bus is not None:",
        "            try:",
        "                await bus.close()",
        "            except Exception:  # noqa: BLE001 - 关闭失败不影响结果已回帧",
        '                log.warning("关闭数据总线失败", exc_info=True)',
    ]
    write(lines)
    print("child: close_bus added")
else:
    print("child: close_bus present")
