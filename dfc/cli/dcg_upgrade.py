# -*- coding: utf-8 -*-
"""`python -m dfc.cli.dcg_upgrade`：显式把内置空间的 DCG 目录推进到新版本。

为什么单独一个命令而不是挂进 `dfc-servicectl`：这是**一次性运维动作**，不是常驻
角色，也不该跟着 `servicectl` 的其他子命令一起被误触发；`dfc/cli/api.py` 已经用
`python -m dfc.cli.<name>` 的形状放过同类小入口，沿用即可。之所以不登记成
`[project.scripts]` 控制台脚本，是因为本轮写域不含 `pyproject.toml`——命令用
`python -m` 调用，不依赖打包元数据。

默认**干跑**：打印将要写入什么、退出码 0；`--apply` 才真的提交。升级是显式动作，
不该因为「跑了一次命令」就改了生产库的 65 个版本指针。

退出码沿用 `dfc/cli/common.py` 的口径：

- `0` 成功（含干跑、含「已经是最新，无需写入」）；
- `2` 拒绝执行（目录摘要不符、库状态自相矛盾、实现漂移）——什么都不写，修好再来；
- `3` 数据库不可达；`1` 其它未预期异常（只在真崩时出现，带栈）。
"""

from __future__ import annotations

import argparse
import logging

from dfc.cli import common
from dfc.services.operator import dcg_upgrade

SERVICE = "dfc-dcg-upgrade"

log = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-dcg-upgrade",
        description=(
            "把内置空间的 65 个 DCG 算子写成新版本行（dfc_dcg_function_version +"
            " dfc_operator_version），并把资产头 latest_version 推进到该版本。"
            "历史版本行一行不动；默认干跑，--apply 才提交。"
        ),
    )
    common.add_dsn_args(parser)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="真的写入并提交；缺省只干跑（走完全相同的校验与写入路径后整体回滚）",
    )
    parser.add_argument(
        "--actor",
        default="dfc-dcg-upgrade",
        help="写进审计 change_summary 的操作者标识（默认 %(default)s）",
    )
    return parser


async def _serve(args: argparse.Namespace, dsn: str, shutdown: common.Shutdown) -> None:
    db = await common.open_database(dsn, role="dcg-upgrade", min_size=1, max_size=1)
    try:
        report = await dcg_upgrade.upgrade_dcg_version(
            db, apply=bool(args.apply), actor=str(args.actor)
        )
    finally:
        await db.close()
    # 三个事件名各自对应一种真实结局，不能混用：`--apply` 而且没有新版本要推时
    # 发 `dry_run` 会让「幂等复跑」在日志里看起来像「没有加 --apply」。
    if not args.apply:
        event = "dcg_upgrade_dry_run"
    elif report["applied"]:
        event = "dcg_upgrade_applied"
    else:
        event = "dcg_upgrade_noop"
    common.emit(event, **report)
    if not args.apply:
        log.info(
            "干跑完成：%s → 目标 v%s，将写入 %s 个算子（%s 个已就绪）。加 --apply 提交。",
            report["registry_version"],
            report["target_version"],
            report["written"],
            report["already_current"],
        )


def main(argv: list[str] | None = None) -> int:
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        # 拒绝执行 = 前置条件不满足，什么都不写；给 2 让运维脚本能和真崩（1）区分开。
        extra_handlers=((dcg_upgrade.DcgUpgradeRefused, common.EXIT_CONFIG),),
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())