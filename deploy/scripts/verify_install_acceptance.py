#!/usr/bin/env python3
"""§5.3-12「装好判定」核对器：把六项判据逐组件摊开，只在**全部**为真时才判装好。

判据（交接表 §5.3-12 原文）：注册、启用、真实进程身份、preflight、首次被接收的报告/心跳
及 ready 缺一不可；``program_present`` 不足。

输入是两份**已存在的证据**，本脚本自己不去探测、不去猜：

1. ``--status <file>``：``dfc-servicectl status --json`` 的输出（本机事实：程序在不在、
   运行锁/进程号、意图视图）；
2. ``--control-plane <file>``：控制面事实，形如::

       {"node": {"preflight_ok": true, "heartbeat_received": true,
                 "report_received": true},
        "components": {"nats": {"ready": true}, "worker": {"ready": true},
                       "report": {"ready": true}}}

   缺这份文件或缺某个键，对应判据就是 ``unknown``——**unknown 不判 PASS**。

退出码：0 = 六项全真；2 = 还有 unknown 或缺项（部分成功）；3 = 目标机未安装（无从核）。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

COMPONENTS = ("nats", "worker", "report")

#: 判据顺序与交接表一致；任何一项不是 True 都不算装好。
STEPS = (
    "installed",
    "registered",
    "enabled",
    "running",
    "preflight",
    "first_report",
    "ready",
)


def _bool(value: Any) -> bool | None:
    """只认真正的布尔；字符串 "true"/占位串一律 unknown（不得拿自报字符串当证据）。"""
    return value if isinstance(value, bool) else None


def component_verdicts(status: dict[str, Any], control: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """逐组件判定：本机事实取 status，控制面事实取 control，缺的一律 unknown。"""
    control = control or {}
    node = control.get("node") if isinstance(control.get("node"), dict) else {}
    control_components = control.get("components") if isinstance(control.get("components"), dict) else {}
    verdicts: dict[str, dict[str, Any]] = {}
    for name in COMPONENTS:
        item = (status.get("components") or {}).get(name) or {}
        intent = (status.get("intents") or {}).get(name) or {}
        known_intent = bool(intent) and intent.get("state") != "unmanaged"
        ready_source = control_components.get(name) if isinstance(control_components.get(name), dict) else {}
        program = _bool(item.get("program_present"))
        beats = [value for value in (
            _bool(node.get("heartbeat_received")), _bool(node.get("report_received"))
        ) if value is not None]
        steps = {
            "installed": (bool(status.get("installed")) and program) if program is not None else None,
            "registered": _bool(intent.get("registered")) if known_intent else None,
            "enabled": _bool(intent.get("enabled")) if known_intent else None,
            "running": item.get("lock_held") is True or isinstance(item.get("pid"), int),
            "preflight": _bool(node.get("preflight_ok")),
            "first_report": any(beats) if beats else None,
            "ready": _bool(ready_source.get("ready")),
        }
        missing = [step for step in STEPS if steps[step] is not True]
        verdicts[name] = {
            "component": name,
            "steps": steps,
            "missing": missing,
            "unknown": [step for step in missing if steps[step] is None],
            "complete": not missing,
        }
    return verdicts


def overall(verdicts: dict[str, dict[str, Any]]) -> dict[str, Any]:
    missing = sorted({step for row in verdicts.values() for step in row["missing"]})
    unknown = sorted({step for row in verdicts.values() for step in row["unknown"]})
    return {
        "verdicts": verdicts,
        "missing": missing,
        "unknown": unknown,
        "complete": all(row["complete"] for row in verdicts.values()),
    }


def render(result: dict[str, Any]) -> list[str]:
    state = "complete" if result["complete"] else "partial"
    lines = [
        f"装好判定：{state} missing={','.join(result['missing']) or '-'} "
        f"unknown={','.join(result['unknown']) or '-'}"
    ]
    for name in COMPONENTS:
        row = result["verdicts"][name]
        detail = "完整" if row["complete"] else "缺 " + (",".join(row["missing"]) or "-")
        lines.append(f"  {name}：{detail}")
        lines.append(
            "    "
            + "  ".join(
                f"{step}={('true' if row['steps'][step] is True else 'false' if row['steps'][step] is False else 'unknown')}"
                for step in STEPS
            )
        )
    if not result["complete"]:
        lines.append("  退出码 0 以外的结果都不算装好；unknown 需要补控制面证据，不得当通过")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="dfc 节点「装好」判定核对（§5.3-12）")
    parser.add_argument("--status", required=True, type=Path, help="dfc-servicectl status --json 的输出文件")
    parser.add_argument("--control-plane", type=Path, default=None, help="控制面事实（preflight/首报/ready）")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出判定")
    args = parser.parse_args(argv)

    try:
        status = json.loads(args.status.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as err:
        sys.stderr.write(f"读不到 status 证据：{err}\n")
        return 2
    if not isinstance(status, dict):
        sys.stderr.write("status 证据必须是 JSON 对象\n")
        return 2
    if not status.get("installed"):
        sys.stderr.write("目标机未安装（status.installed=false），装好判定无从核\n")
        return 3
    control = None
    if args.control_plane is not None:
        try:
            control = json.loads(args.control_plane.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as err:
            sys.stderr.write(f"读不到控制面证据：{err}\n")
            return 2
    result = overall(component_verdicts(status, control))
    if args.json:
        sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    else:
        sys.stdout.write("\n".join(render(result)) + "\n")
    return 0 if result["complete"] else 2


if __name__ == "__main__":  # pragma: no cover - 通过 main() 覆盖
    raise SystemExit(main())
