"""五个常驻进程的入口包（`docs/design/数织云DFC架构设计.md:112-133`）。

三个执行角色（源/变换/汇）**共用同一个 `dfc-worker` 二进制**，靠入口参数区分
（`docs/design/数织云DFC架构设计.md:104`）；本包就是把「哪个进程干什么活」拆成
五个 `python -m dfc.cli.<name>` 入口，参数、日志、退出码统一在 `common` 里。

`common` 是**延迟导入**的：`dfc/cli/common.py` 为了拿 `Database` 连带
`dfc.store.pg` → `psycopg`/`psycopg_pool`，而本包的 `dfc-servicectl`
（`dfc/cli/servicectl.py`）是**节点本机固件**——节点用用户自管的 Python，
不装任何第三方依赖；只为执行一次 `status --json` 就要求装 DB 驱动，等于把这个
工具绑死在 API 侧环境里。所以这里不再 `from dfc.cli import common` 立即导入，
改成 PEP 562 的模块级 `__getattr__`：`import dfc.cli; dfc.cli.common` 照旧可用，
`from dfc.cli import common` 走子模块导入机制，也不受影响；单独导入
`dfc.cli.servicectl` 时不会再碰 `psycopg`。
"""

from importlib import import_module
from typing import Any

__all__ = ["common"]


def __getattr__(name: str) -> Any:
    """让 `dfc.cli.common` 按需导入（导入 `dfc.cli.servicectl` 不牵出 psycopg）。"""
    if name == "common":
        return import_module("dfc.cli.common")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
