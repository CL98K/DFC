# -*- coding: utf-8 -*-
"""D1 接线第二批：factory.bus_configured / supervisor 早退与派发标志 / child 建总线。

一次性补丁脚本（跑完可删）。所有锚点用 ASCII 行定位，不重打 CJK 注释。
"""
from __future__ import annotations

import io
import pathlib
import sys

ROOT = pathlib.Path(r"C:\Users\black\Desktop\WorkerSpace\DFC")


def read(rel: str) -> list[str]:
    data = (ROOT / rel).read_bytes().decode("utf-8")
    return data.split("\n")


def write(rel: str, lines: list[str]) -> None:
    text = "\n".join(lines)
    with open(ROOT / rel, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)


def find(lines: list[str], needle: str, *, start: int = 0) -> int:
    hits = [i for i in range(start, len(lines)) if lines[i] == needle]
    if len(hits) != 1:
        sys.exit(f"anchor not unique: {needle!r} -> {hits}")
    return hits[0]


def find_seq(lines: list[str], block: list[str], *, start: int = 0) -> int:
    hits = [
        i
        for i in range(start, len(lines) - len(block) + 1)
        if lines[i:i + len(block)] == block
    ]
    if len(hits) != 1:
        sys.exit(f"sequence not unique: {block[0]!r} -> {hits}")
    return hits[0]


# ---- 1. factory：bus_configured -------------------------------------------
rel = "dfc/runtime/transport/factory.py"
lines = read(rel)
if not any("def bus_configured(" in line for line in lines):
    at = find(lines, "def bus_kind(kind: str | None = None, *, require: bool = False) -> str:")
    block = [
        "def bus_configured() -> bool:",
        '    """`DFC_BUS` 是否被显式写过（写空值也算没写）。"""',
        "",
        f'    return bool((os.environ.get(BUS_ENV) or "").strip())',
        "",
        "",
    ]
    lines[at:at] = block
    write(rel, lines)
    print("factory: bus_configured added")
else:
    print("factory: bus_configured present")

# ---- 2. supervisor：早退 + 派发标志 ---------------------------------------
rel = "dfc/runtime/worker/supervisor.py"
lines = read(rel)
anchor = [
    "        if self._bus is None:",
    "            self._bus = bus_factory.build_bus(require=self.require_bus)",
    "        bus = self._bus",
]
if "        if not (self.require_bus or bus_factory.bus_configured()):" not in "\n".join(lines):
    at = find_seq(lines, anchor)
    gate = [
        "        if not (self.require_bus or bus_factory.bus_configured()):",
        "            # `DFC_BUS` 没被显式写过时这里不做任何接线：dev/test 仍是直连账本的老路径，",
        "            # 生产角色走 `require_bus=True`，永远不会落到这个早退分支。",
        "            return",
    ]
    lines[at:at] = gate
    write(rel, lines)
    print("supervisor: early return added")
else:
    print("supervisor: early return present")

lines = read(rel)
if "        plan.use_bus = True" not in "\n".join(lines):
    provision = find(lines, "            manifest = await bus.provision(plan.execution_id, subjects)")
    at = find(lines, "        await self.db.execute(", start=provision)
    block = [
        "        # 总线已就绪 ⇒ 子进程必须经总线收发（publish/consume），不许退回直连账本；",
        "        # 生产角色连「拿不到 Bus 就退回直连」也不允许。",
        "        plan.use_bus = True",
        "        plan.require_bus = self.require_bus",
    ]
    lines[at:at] = block
    write(rel, lines)
    print("supervisor: dispatch flags added")
else:
    print("supervisor: dispatch flags present")

# ---- 3. child：build_bus / 回帧 / 关闭 ------------------------------------
rel = "dfc/runtime/worker/child.py"
lines = read(rel)
text = "\n".join(lines)
if "bus_factory.build_bus(require=plan.require_bus)" not in text:
    at = find(lines, "from dfc.runtime.worker import ipc")
    lines[at + 1:at + 1] = [
        "from dfc.runtime.transport import factory as bus_factory",
        "from dfc.runtime.transport.protocol import TransportError",
    ]
    write(rel, lines)
    print("child: imports added")
else:
    print("child: imports present")

lines = read(rel)
if "bus: Any = None" not in "\n".join(lines):
    at = find(lines, "    store = RemoteStore(conn, step_id=plan.step_id, execution_id=plan.execution_id)")
    assert lines[at + 1] == "    try:", lines[at + 1]
    lines[at + 1:at + 1] = [
        "",
        "    # D1：块传输经总线。子进程自己 `build_bus()`（`Bus` 不可 spawn 传递），环境变量随 spawn 继承。",
        "    bus: Any = None",
        "    try:",
    ]
    # 原来那行 `    try:` 现在重复了 —— 去掉旧的（新的在插入块末尾）
    del lines[at + 6]
    write(rel, lines)
    print("child: bus slot added")
else:
    print("child: bus slot present")

lines = read(rel)
if "        if plan.use_bus:" not in "\n".join(lines):
    at = find(lines, "    try:", start=0)
    # 找 `try:` 之后第一行有效语句：`        def on_progress(...)` 之前插入
    at = find(lines, "        def on_progress(info: dict[str, Any]) -> None:")
    block = [
        "        if plan.use_bus:",
        "            # 生产角色（`require_bus`）拿不到 Bus 就直接失败，不回退到「落库即已发布」。",
        "            bus = bus_factory.build_bus(require=plan.require_bus)",
        "",
    ]
    lines[at:at] = block
    write(rel, lines)
    print("child: build_bus added")
else:
    print("child: build_bus present")

lines = read(rel)
if "            bus=bus," not in "\n".join(lines):
    at = find(lines, "            on_progress=on_progress,")
    lines[at + 1:at + 1] = [
        "            bus=bus,",
        "            require_bus=plan.require_bus,",
    ]
    write(rel, lines)
    print("child: runner bus kwarg added")
else:
    print("child: runner bus kwarg present")

lines = read(rel)
if "    except TransportError as exc:" not in "\n".join(lines):
    at = find(lines, "    except BaseException as exc:  # noqa: BLE001 - \u5b50\u8fdb\u7a0b\u4fdd\u5e95\uff1a\u4efb\u4f55\u5f02\u5e38\u90fd\u4ea4\u56de\u7236\u8fdb\u7a0b")
    block = [
        "    except TransportError as exc:",
        "        # 总线错误原样回帧：父进程按 `exc.kind` 落 step 失败原因（`nats_unreachable` 等），",
        "        # 不吞成 internal，也不重放（PubAck 丢失时 `detail.outcome=\"unknown\"`）。",
        "        try:",
        "            send(ipc.FRAME_ERROR, {\"kind\": exc.kind, \"message\": exc.message})",
        "        except Exception:  # noqa: BLE001 - \u7ba1\u9053\u5bf9\u7aef\u5df2\u65ad\uff0c\u56de\u5e27\u5931\u8d25\u4e0d\u5f71\u54cd\u9000\u51fa",
        "            pass",
    ]
    lines[at:at] = block
    write(rel, lines)
    print("child: TransportError frame added")
else:
    print("child: TransportError frame present")

lines = read(rel)
if "                await bus.close()" not in "\n".join(lines):
    at = find(lines, "    finally:")
    # 原 finally 只有一行 `        conn.close()`
    assert lines[at + 1] == "        conn.close()", lines[at + 1]
    lines[at + 1:at + 1] = [
        "        if bus is not None:",
        "            try:",
        "                await bus.close()",
        "            except Exception:  # noqa: BLE001 - \u5173\u95ed\u5931\u8d25\u4e0d\u5f71\u54cd\u7ed3\u679c\u5df2\u7ecf\u56de\u5e27",
        "                log.warning(\"\u5173\u95ed\u6570\u636e\u603b\u7ebf\u5931\u8d25\", exc_info=True)",
    ]
    write(rel, lines)
    print("child: close_bus added")
else:
    print("child: close_bus present")
