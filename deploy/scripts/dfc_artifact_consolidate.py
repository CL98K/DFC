# -*- coding: utf-8 -*-
"""历史 `DFCMATL1` 单文件产物收敛：**只读**清单（§8.2.3）。

背景：资源产物合同已切到目录布局 `dfc-resource-mmap-v1`
（`docs/design/数织云DFC架构设计.md:248`），运行期遇到历史单文件产物一律拒绝
（`dfc/runtime/resources/materialize.py` 的 `LEGACY_MAGIC` / `is_legacy_artifact`）。
旧文件的收敛是**离线、人工确认**的动作：本脚本只把「哪些文件还留在盘上」数清楚，
交给运维认领；它不删除、不改写、不移动、不转换，也没有关掉这个约束的开关。

判定口径不另发明：直接 import 生产代码的 `materialize.is_legacy_artifact`
（只认前 8 字节魔数 `DFCMATL1`）。魔数常量只有一处定义，代码一改脚本跟着改，
不会静默扫一套过期规则。

扫描位置（都来自代码/环境，不猜路径）：

* 产物根：`--artifacts-dir`，缺省 `DFC_ARTIFACTS_DIR`，再缺省
  `materialize.default_directory()`（即 `DFC_RESOURCE_MMAP_DIR` 或系统临时目录
  `dfc-resource-mmap/`，见 `dfc/runtime/resources/materialize.py:112`）；
* staging 根：`--stage`，缺省 `DFC_ARTIFACTS_STAGE_DIR`，再缺省产物根本身
  （`_install_artifact` 用 `tempfile.mkdtemp(prefix=".dfc-mat-", dir=parent)` 在产物根下
  开 staging，所以同根即覆盖；跨卷部署时用 `--stage` 显式指过去）。

输出（JSON，默认 stdout；`--out` 落文件；默认 dry-run——脚本不存在写入产物的模式）：

```json
{"format": "dfc-artifact-consolidate-v1", "generated_at": "...Z", "dry_run": true,
 "roots": {"artifacts_dir": "...", "stage_dir": "..."},
 "count": 1, "files": [{"path": "...", "size": 620, "mtime": "...Z",
                        "resource_id": "res-offload-1", "version_id": "ver-offload-1",
                        "sha_prefix": "591658d222a98ca1", "job_id": null}],
 "errors": []}
```

退出码：0 = 零命中且全部目录可扫；1 = 有命中（清单已给出）；2 = 扫描不完整
（有目录读不了——跳过不算零命中，审计 D09 口径，同 `deploy/scripts/legacy_key_scan.py`）。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from typing import Any, Iterator

#: 直接 `python deploy/scripts/dfc_artifact_consolidate.py` 时把仓库根放进 sys.path，
#: 让判定口径 import 仓库里的生产代码，而不是脚本目录。
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from dfc.runtime.resources import materialize  # noqa: E402  （路径就绪后再 import）

MANIFEST_FORMAT = "dfc-artifact-consolidate-v1"

#: 历史产物文件名：`{resource}--{version}--{sha[:16]}.mmap`（`materialize.artifact_filename`）
_LEGACY_NAME = re.compile(r"^(?P<resource>.+?)--(?P<version>.+?)--(?P<sha>[0-9A-Za-z_]+)\.mmap$")

#: 目录里的 job 线索（有就填，没有就 null——不编造 id）
_JOB = re.compile(r"^job[-_](?P<job>[0-9A-Za-z_.-]+)$")


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def _walk(root: str) -> Iterator[tuple[str, os.DirEntry[str]]]:
    """递归产出 `(目录, 条目)`；目录不可读就抛 `OSError`，由调用方记进 `errors`。

    扫描期间目录被回收（`.dfc-mat-*` staging 的清理正是常态）不算「读不了」：
    `FileNotFoundError` 在位即跳过，既不中断整个根，也不把竞态报成审计缺口。
    """
    stack = [root]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                items = list(entries)
        except FileNotFoundError:
            continue
        for entry in items:
            try:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(entry.path)
                    continue
            except FileNotFoundError:
                continue
            except OSError:
                continue
            yield current, entry


def _parse_names(path: str) -> dict[str, Any]:
    """从文件名与目录链里取 `resource_id` / `version_id` / `sha_prefix` / `job_id`。"""
    directory, name = os.path.split(path)
    found: dict[str, Any] = {
        "resource_id": None,
        "version_id": None,
        "sha_prefix": None,
        "job_id": None,
    }
    matched = _LEGACY_NAME.match(name)
    if matched:
        found["resource_id"] = matched.group("resource")
        found["version_id"] = matched.group("version")
        found["sha_prefix"] = matched.group("sha")
    for part in reversed(directory.split(os.sep)):
        job = _JOB.match(part)
        if job:
            found["job_id"] = job.group("job")
            break
    return found


def scan(roots: list[str]) -> dict[str, Any]:
    """只读扫描：返回清单（不写盘、不改文件）。"""
    files: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    paths_seen: set[str] = set()
    for root in roots:
        if not os.path.isdir(root):
            errors.append({"root": root, "error": "目录不存在或不是目录"})
            continue
        try:
            for _directory, entry in _walk(root):
                path = entry.path
                if path in paths_seen:
                    continue
                if not materialize.is_legacy_artifact(path):
                    continue
                paths_seen.add(path)
                try:
                    stat = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    # 竞态：读到魔数后文件被清理——按「已收敛」跳过，不算审计缺口
                    continue
                except OSError:
                    errors.append({"root": root, "error": f"stat 失败：{os.path.relpath(path, root)}"})
                    continue
                line = {"path": os.path.abspath(path), "size": stat.st_size, "mtime": _iso(stat.st_mtime)}
                line.update(_parse_names(path))
                files.append(line)
        except OSError as exc:
            # 半途读不了：已扫到的照报，但整体判「不完整」，退出码 2
            errors.append({"root": root, "error": f"{exc.__class__.__name__}"})
    files.sort(key=lambda item: item["path"])
    return {"files": files, "errors": errors}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="历史 DFCMATL1 单文件产物只读清单（不删除/不改写/不移动）",
    )
    parser.add_argument(
        "--artifacts-dir",
        default=os.environ.get("DFC_ARTIFACTS_DIR", "").strip() or materialize.default_directory(),
        help="产物根（缺省 DFC_ARTIFACTS_DIR，再缺省 materialize.default_directory()）",
    )
    parser.add_argument(
        "--stage",
        default=os.environ.get("DFC_ARTIFACTS_STAGE_DIR", "").strip() or None,
        help="staging 根（缺省产物根本身：.dfc-mat-* 就开在产物根下）",
    )
    parser.add_argument("--out", default="", help="清单输出路径（缺省 stdout）")
    args = parser.parse_args(argv)

    artifacts_dir = os.path.abspath(args.artifacts_dir)
    stage_dir = os.path.abspath(args.stage) if args.stage else artifacts_dir
    roots = [artifacts_dir] if stage_dir == artifacts_dir else [artifacts_dir, stage_dir]

    result = scan(roots)
    manifest = {
        "format": MANIFEST_FORMAT,
        "generated_at": _iso(time.time()),
        "dry_run": True,
        "roots": {"artifacts_dir": artifacts_dir, "stage_dir": stage_dir},
        "count": len(result["files"]),
        "files": result["files"],
        "errors": result["errors"],
    }
    blob = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    if args.out:
        with open(os.path.abspath(args.out), "w", encoding="utf-8") as handle:
            handle.write(blob)
    else:
        sys.stdout.write(blob)

    if result["errors"]:
        sys.stderr.write(f"扫描不完整：{len(result['errors'])} 个根读不了\n")
        return 2
    return 1 if manifest["count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
