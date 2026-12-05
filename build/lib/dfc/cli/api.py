"""`dfc-api` 进程入口（薄封装）。

真正的实现是 `dfc/app.py`（禁改域）：连接池、迁移校验、路由挂载、前端静态回退全在
那里。这里只做两件事：把 argv 原样转过去、把返回码透出去，这样
`[project.scripts]` 与 `deploy/systemd/*.service` 里既能写 `python -m dfc.app`，
也能写 `python -m dfc.cli.api`（§2.2 的进程名统一走 `dfc.cli.*`）。

`dfc-api` 是**无状态可多副本**角色，但迁移只允许它跑（§3368：五角色启动只校验版本与
checksum，`--migrate-only` 属于 api 的职责），所以 `--migrate-only` 照样能用。
"""

from __future__ import annotations

import sys
from typing import Sequence

from dfc.app import main as app_main

SERVICE = "dfc-api"


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:]) if argv is None else list(argv)
    return app_main(args)


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())
