#!/usr/bin/env python3
from __future__ import annotations

# DFC 节点源码包固定入口：worker（Linux / Windows 通用）。
#
# 这个文件是源码包里的**薄启动器**，本身不含业务逻辑：它把命令行原样交给
# 本机已安装的 DFC 运行时（`dfc.cli.worker`），因此在包内不需要复制那份模块，
# 也不会因为包与运行时版本不一致而产生两套行为。
#
# 约定（与运行时一致，见 dfc/cli/worker.py）：
#   - stdout 只输出事件（每行一个 JSON），日志一律走 stderr；
#   - 抢不到 `dfc_role_lease(role='worker', scope=<node_id>)` 时以退出码 4 结束，
#     交给固定入口的有界退避重启在稍后重试。
#
# Python 与依赖由用户管理，DFC 不安装、不更新解释器或第三方包。
#
# 用法：
#   ./dfc_worker.py [--node-id ID] [--plan FILE | --plan-dir DIR] [--interval 秒]
#
# 退出码：与 dfc-worker 相同（0 正常；2 参数错误；3 配置错误；4 角色租约被占用）。
import os
import sys


def _fail(message: str, code: int = 3) -> "int":
    print(f"ERROR: {message}", file=sys.stderr)
    return code


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        from dfc.cli.worker import main as worker_main
    except Exception as exc:  # 运行时缺失或损坏：绝不静默降级
        return _fail(
            f"无法导入 DFC 运行时（dfc.cli.worker）：{exc}；"
            "请确认本机已安装 DFC 运行时，且当前解释器能 import dfc"
            "（必要时设置 PYTHONPATH 或使用 DFC_PYTHON 指向正确的解释器）"
        )
    if not os.environ.get("DFC_NODE_ID") and "--node-id" not in args:
        pass  # node-id 缺失由运行时按实例名兜底，这里不覆盖它的语义
    return int(worker_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
