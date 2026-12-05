"""step 子进程启动自检（父进程拉起子进程后的第一道门）。

为什么需要它：父进程 `supervisor` 在给子进程发第一个帧之前，必须先知道「这个
Python 能不能真的干活」。进程能 fork/拉起不代表能跑——解释器版本不对、
site-packages 少了 psycopg、临时目录被只读挂载、connector 模块 import 期就炸，
这些都要在**接活之前**暴露，否则结果是 step 跑到一半失败、被记成业务失败
（§6.2.4 状态机里那属于 `failed` 而不是「环境不满足」）。

输出契约（stdout 一行 JSON，父进程按 §8.12 信封读取）：

    {"type": "selfcheck", "ok": true, "data": {...}}

失败时 `ok=false` 并附 `error`，进程退出码 1——父进程据此把 step 直接判
`rejected`（不是 `failed`：没有业务副作用发生），不重试。
"""

from __future__ import annotations

import json
import os
import platform
import sys
import tempfile
from pathlib import Path
from typing import Any

#: 最低解释器版本。3.11 起 `asyncio.TaskGroup`/`ExceptionGroup` 等已被本仓依赖，
#: 而 psycopg3 也只在 3.8+ 可用；把门槛定在 3.11 是为了一处明确的失败点。
MIN_PYTHON = (3, 11)
#: 本机必须能 import 的模块：没有 psycopg 就跑不了任何 SQL 源/目标
REQUIRED_MODULES = ("psycopg", "psycopg_pool")


def _interpreter() -> dict[str, Any]:
    version = tuple(sys.version_info[:3])
    return {
        "executable": sys.executable,
        "version": ".".join(str(part) for part in version),
        "ok": version >= MIN_PYTHON,
        "required": ".".join(str(part) for part in MIN_PYTHON),
        "platform": platform.platform(),
    }


def _modules(names: tuple[str, ...] = REQUIRED_MODULES) -> dict[str, bool]:
    result: dict[str, bool] = {}
    for name in names:
        try:
            __import__(name)
        except Exception:  # noqa: BLE001 - 缺模块就是要报 false，不是崩
            result[name] = False
        else:
            result[name] = True
    return result


def _connectors() -> dict[str, Any]:
    """connector 注册表必须可加载，且每个已登记类型都能实例化。

    注意这里**不**验证驱动是否可用：缺驱动是本机能力问题，connector 会按
    `ConnError("driver_missing")` 在 connect 时报（见 base.py 的设计），
    自检只保证「模块结构完整、工厂不炸」。
    """
    from dfc.runtime.connectors import registry

    built: dict[str, bool] = {}
    for ds_type in registry.SUPPORTED_TYPES:
        try:
            connector = registry.build(ds_type)
        except Exception:  # noqa: BLE001
            built[ds_type] = False
        else:
            built[ds_type] = True
            close = getattr(connector, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - 未连接的 close 失败无所谓
                    pass
    return {"types": list(registry.SUPPORTED_TYPES), "built": built, "ok": all(built.values())}


def _writable_dir() -> dict[str, Any]:
    """临时目录必须可写：块载荷与本地总线都要在这里落盘（§8.9 保留策略）。"""
    base = os.environ.get("DFC_TMP_DIR") or tempfile.gettempdir()
    path = Path(base)
    probe = None
    try:
        path.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix="dfc-step-", dir=str(path))
        probe = name
        with os.fdopen(fd, "wb") as handle:
            handle.write(b"ok")
        os.unlink(name)
        probe = None
        ok = True
        error = None
    except OSError as exc:
        ok = False
        error = f"{type(exc).__name__}: {exc}"
    finally:
        if probe:
            try:
                os.unlink(probe)
            except OSError:
                pass
    return {"dir": str(path), "ok": ok, "error": error}


def selfcheck(*, write: bool = False) -> dict[str, Any]:
    """跑完四项检查并返回结果字典（不改进程状态、不连库、不连总线）。"""
    interp = _interpreter()
    modules = _modules()
    connectors = _connectors()
    tmp = _writable_dir()
    missing = [name for name, ready in modules.items() if not ready]
    errors: list[str] = []
    if not interp["ok"]:
        errors.append(f"解释器版本 {interp['version']} 低于要求 {interp['required']}")
    if missing:
        errors.append(f"缺少模块：{', '.join(missing)}")
    if not connectors["ok"]:
        errors.append("connector 工厂实例化失败")
    if not tmp["ok"]:
        errors.append(f"临时目录不可写：{tmp['error']}")
    result = {
        "ok": not errors,
        "python": interp,
        "modules": modules,
        "connectors": connectors,
        "tmp": tmp,
        "pid": os.getpid(),
        "error": "; ".join(errors) if errors else None,
    }
    if write:
        envelope = {"type": "selfcheck", "id": "", "ts": "", "data": result}
        sys.stdout.write(json.dumps(envelope, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    return result


def main(argv: list[str] | None = None) -> int:
    """`python -m dfc.runtime.step.selfcheck`：正常 → 0，任一项不满足 → 1。"""
    result = selfcheck(write=True)
    return 0 if result["ok"] else 1


if __name__ == "__main__":  # pragma: no cover - 入口
    raise SystemExit(main())