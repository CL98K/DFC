#!/usr/bin/env python
"""R11 第二道闸门：`acceptance-map` 绑定的 nodeid 必须能被 pytest 真收集（doctor）。

`tests/integration/test_acceptance_map_integrity.py::_binding_errors` 只做**静态**校验
（file 存在 + 文件里能正则找到 `def/class <case>`）。它的 docstring 把「collect-only」
定位为第二道闸门，但仓库里此前没有这个工具：`case` 写错成 helper 内部的嵌套函数名、
或者写成一个已被 `@pytest.mark.skip`/`pytest.importorskip` 挡在收集之外的名字，静态
正则仍然是绿的，而 `pytest <file>::<case>` 实际选不到用例。

本工具补上这一环，规则刻意收窄、不放宽：

1. `case` 以 `test_`/`Test` 开头 → 声明的是「pytest 用例」，必须作为 nodeid
   `<file>::<case>` **真实出现在** `pytest --collect-only` 的输出里；
2. 其他 `case`（`_scenario_*` 这类 helper）→ 只要求静态存在（沿用闸门的 def/class 校验），
   不参与 nodeid 比对，因为 helper 本来就不是可收集节点；
3. `case` 为空（只精确到文件）→ 只要文件存在且 note 非空。

退出码：0 全绿；1 有漂移；2 无法判定（map 缺失 / pytest 收集整批失败）。

用法（在仓库根执行）::

    DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_flow_gates \
      python deploy/scripts/acceptance_map_doctor.py --json deploy/evidence/taskR11-doctor.json
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = ROOT / "docs" / "impl" / "acceptance-map.json"
_NODEID = re.compile(r"^(?P<file>[^\s:]+\.py)::(?P<rest>.+)$")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _test_like(case: str) -> bool:
    """`case` 是否自称「pytest 用例」（而不是 helper）。"""
    return case.startswith("test_") or case.startswith("Test")


def _strip_params(segment: str) -> str:
    """去掉参数化后缀：`test_x[1-a]` → `test_x`。

    `--collect-only -q` 对 `@pytest.mark.parametrize` 列的是带 id 的 nodeid，
    而 map 只登记函数名；不做这层归一化会把「参数化用例」误判成漂移。
    """
    return segment.split("[", 1)[0]


def _collect(files: list[str]) -> tuple[set[str], str]:
    """对给定文件跑一次 `pytest --collect-only -q`，返回 nodeid 集合与原始输出。"""
    env = dict(os.environ)
    env.setdefault("DFC_ENV", "test")
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        *files,
        "--collect-only",
        "-q",
        "-o",
        "addopts=",
        "-p",
        "no:cacheprovider",
        "--continue-on-collection-errors",
    ]
    proc = subprocess.run(
        cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=900
    )
    out = (proc.stdout or "") + (proc.stderr or "")
    nodeids: set[str] = set()
    for line in (proc.stdout or "").splitlines():
        line = line.strip()
        match = _NODEID.match(line)
        if match:
            nodeids.add(f"{match.group('file')}::{match.group('rest')}")
    return nodeids, out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="acceptance-map 绑定 nodeid doctor")
    parser.add_argument("--map", default=str(MAP_PATH), help="acceptance-map.json 路径")
    parser.add_argument("--json", default="", help="把结构化结果写到该文件")
    parser.add_argument("--verbose", action="store_true", help="打印每条绑定的判定")
    args = parser.parse_args(argv)

    map_path = Path(args.map)
    if not map_path.is_file():
        print(f"[doctor] map 不存在：{map_path}", file=sys.stderr)
        return 2
    payload = json.loads(map_path.read_text(encoding="utf-8"))

    bindings: list[dict] = []
    for item in payload["items"]:
        for index, binding in enumerate(item.get("bindings") or []):
            bindings.append(
                {
                    "id": item["id"],
                    "status": item["status"],
                    "index": index,
                    "file": binding.get("file", ""),
                    "case": binding.get("case", ""),
                    "verified": binding.get("verified"),
                    "note": binding.get("note", ""),
                }
            )

    nodeid_cases = [b for b in bindings if b["case"] and _test_like(b["case"])]
    helper_cases = [b for b in bindings if b["case"] and not _test_like(b["case"])]
    file_only = [b for b in bindings if not b["case"]]

    files = sorted({b["file"] for b in nodeid_cases})
    nodeids: set[str] = set()
    collect_output = ""
    collect_rc = 0
    if files:
        nodeids, collect_output = _collect(files)
        if not nodeids:
            print("[doctor] pytest --collect-only 没有产出任何 nodeid", file=sys.stderr)
            print(collect_output[-4000:], file=sys.stderr)
            return 2

    errors: list[str] = []
    checked: list[dict] = []
    for binding in nodeid_cases:
        want = f"{binding['file']}::{binding['case']}"
        exact = want in nodeids
        # 用例在 class 里时 nodeid 形如 file::TestX::test_y，按「文件::…::case」匹配
        # 参数化用例的 nodeid 形如 file::case[参数]，绑定只写函数名，按前缀算命中
        in_class = any(
            (
                nodeid.split("::")[-1] == binding["case"]
                or nodeid.split("::")[-1].startswith(binding["case"] + "[")
            )
            and nodeid.startswith(binding["file"] + "::")
            for nodeid in nodeids
        )
        ok = exact or in_class
        checked.append({**binding, "nodeid": want, "collected": ok})
        if not ok:
            errors.append(f"{binding['id']}.bindings[{binding['index']}]: {want} 未被 pytest 收集")

    for binding in helper_cases:
        path = ROOT / binding["file"]
        text = path.read_text(encoding="utf-8", errors="replace") if path.is_file() else ""
        found = bool(
            re.search(
                r"(?m)^\s*(?:async\s+)?(?:def|class)\s+%s\s*[(:]" % re.escape(binding["case"]),
                text,
            )
        )
        checked.append({**binding, "nodeid": "", "collected": found, "kind": "helper"})
        if not found:
            errors.append(
                f"{binding['id']}.bindings[{binding['index']}]: helper {binding['case']!r}"
                f" 在 {binding['file']} 里找不到 def/class"
            )

    for binding in file_only:
        path = ROOT / binding["file"]
        ok = path.is_file() and bool(str(binding["note"]).strip())
        checked.append({**binding, "nodeid": "", "collected": ok, "kind": "file"})
        if not ok:
            errors.append(
                f"{binding['id']}.bindings[{binding['index']}]: 文件级绑定 {binding['file']!r}"
                " 要么文件不存在，要么缺 note"
            )

    if args.verbose:
        for row in checked:
            print(
                f"{'OK  ' if row['collected'] else 'DRIFT'} {row['id']:<44}"
                f" {row['kind'] if 'kind' in row else 'nodeid':<6} {row['file']}::{row['case']}"
            )

    summary = {
        "map": str(map_path.relative_to(ROOT)) if map_path.is_relative_to(ROOT) else str(map_path),
        "items": len(payload["items"]),
        "bindings": len(bindings),
        "nodeid_bindings": len(nodeid_cases),
        "helper_bindings": len(helper_cases),
        "file_bindings": len(file_only),
        "collected_files": len(files),
        "collected_nodeids": len(nodeids),
        "drift": len(errors),
        "errors": errors,
    }
    print(json.dumps({k: v for k, v in summary.items() if k != "errors"}, ensure_ascii=False))
    if errors:
        print(f"[doctor] 漂移 {len(errors)} 条：")
        for line in errors[:20]:
            print("  - " + line)
    if args.json:
        out = Path(args.json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(
            json.dumps({**summary, "checked": checked}, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(f"[doctor] 明细写入 {out}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
