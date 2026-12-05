#!/usr/bin/env python3
from __future__ import annotations

# DFC 节点源码包固定入口：report（Linux / Windows 通用）。
#
# 这个文件是源码包里的**薄启动器**，本身不含业务逻辑：它把命令行原样交给
# 本机已安装的 DFC 运行时（`dfc.cli.reporter.main`），因此在包内不需要复制那份
# 模块，也不会因为包与运行时版本不一致而产生两套上报行为。
#
# 约定（与运行时一致，见 dfc/cli/reporter.py）：
#   - 只把容量与组件状态上报给控制面；不采集命令、路径、口令等字段；
#   - 每次启动随机 boot_id、report_seq 从 1 递增，重试必须原样重发；
#   - **独立运行**：NATS/worker 未就绪或崩溃不影响本进程。
#
# Python 与依赖由用户管理，DFC 不安装、不更新解释器或第三方包。
#
# 用法：
#   ./dfc_report.py --api-url URL --node-id ID [--token-file FILE] [--interval 秒]
#
# 退出码：与 dfc-report 相同（0 正常；2 参数错误；3 配置错误）。
import sys


def _fail(message: str, code: int = 3) -> "int":
    print(f"ERROR: {message}", file=sys.stderr)
    return code


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        from dfc.cli.reporter import main as report_main
    except Exception as exc:  # 运行时缺失或损坏：绝不静默降级
        return _fail(
            f"无法导入 DFC 运行时（dfc.cli.reporter）：{exc}；"
            "请确认本机已安装 DFC 运行时，且当前解释器能 import dfc"
            "（必要时设置 PYTHONPATH 或使用 DFC_PYTHON 指向正确的解释器）"
        )
    return int(report_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
