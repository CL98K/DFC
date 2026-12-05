#!/usr/bin/env python3
"""DFC 节点固定只读预检入口（设计收口表 D-241 / `docs/design/接口契约.md:1852`）。

契约（`:1852`）逐条对应到本文件的实现：

1. **随包交付、由包完整性合同校验**：本文件是 `deploy/node-source/<平台>/` 里的固定文件，
   版本与 SHA-256 由 `deploy/node-source/gen_manifest.py` 现算进同目录 `MANIFEST.json`
   的 `files[]` 与归档 `SHA256SUMS`，与 NATS 制品同一套摘要口径 → 校验失败属
   `hash_mismatch`，由 executor 侧判定（脚本自己看不到"我该是什么摘要"）。
2. **不接收 caller argv**：契约写"固定 OS executor 仅使用登记的解释器运行该固定入口，
   不接收 caller argv、任意解释器/路径或命令"。因此本文件**完全不读 `sys.argv`**：
   检查项与输出不随命令行变化，传参也改不了任何行为。
3. **stdout 只允许一个 JSON 对象 `{status, reason_code}`**：status 闭集
   passed/failed/unknown；reason_code 闭集 ok/python_version/dependency_missing/
   dependency_version/script_missing/hash_mismatch/timeout/invalid_result。
   本脚本自身只能产出 `passed/ok`、`failed/python_version`、`failed/dependency_missing`、
   `failed/dependency_version`；`script_missing`（脚本不在包里）、`hash_mismatch`
   （摘要不符）、`timeout`（超时）、`invalid_result`（输出不是那个合法 JSON）四者**只有
   executor 知道**，不能由脚本冒充 —— 唯一例外见第 5 条。
4. **只读**：不安装依赖、不建/写文件、不改环境变量、不联网、不起常驻进程。检查项只有
   "Python 版本"与"必需依赖的导入/版本"两项（契约原文："只读检查 Python 版本及必需依赖
   的导入/版本，不安装依赖、不修改环境、不新增 daemon"）。
5. **异常路径也不泄密**：stdout 永远只有那两个字段；stderr 只写固定短句，**不打 traceback、
   不回显 argv/环境变量/路径**（契约："不得回报环境变量、argv、traceback 或 secrets"）。
   脚本自身异常说明"这次结果不可信"，故按契约的 unknown 语义报 `unknown/invalid_result`。

退出码（契约未规定；本实现约定，启动器只按 0/1/2 分支，具体原因看 stdout 的 reason_code）：
`0` = passed，`1` = failed，`2` = unknown。

调用方式（由 `start.sh` / `dfc_node.ps1` 用登记的解释器直接执行，不带参数、不依赖 cwd）：

    python3 /opt/dfc/node/py/dfc_preflight.py
"""

import json
import re
import sys

#: 契约 `:1852`（并见 `数织云DFC架构设计.md:2760`）：节点侧解释器最低版本。
PYTHON_MIN = (3, 8, 10)

#: 节点侧的必需依赖与版本下限。依据：
#: - `dfc/store/pg.py` 顶层 `from psycopg.rows import dict_row`、`from psycopg_pool import
#:   AsyncConnectionPool`（worker 一导入 `dfc.runtime.worker.*` 就会走到这里）；
#: - `pyproject.toml` 的 `psycopg[binary]>=3.1`；
#: - `dfc` 本体（`dfc_worker.py` / `dfc_report.py` 都要 `import dfc`）。
#: 第三项是"发行元数据名"的备选：源码树里装不出 dist 元数据，取不到版本时不判版本。
REQUIRED_DEPENDENCIES = (
    ("dfc", None, ()),
    ("psycopg", "psycopg", (3, 1, 0)),
    ("psycopg_pool", "psycopg-pool", ()),
)

_VERSION_RE = re.compile(r"^(\d+)(?:\.(\d+))?(?:\.(\d+))?")


def _emit(status, reason_code):
    """按契约写**唯一**的 stdout 对象；两个字段、顺序固定、一行。"""
    sys.stdout.write(
        json.dumps({"status": status, "reason_code": reason_code}, ensure_ascii=True) + "\n"
    )
    sys.stdout.flush()


def _note(message):
    """stderr 只允许固定短句：调用点全部传字面量，绝不拼异常文本或路径。"""
    sys.stderr.write(message + "\n")
    sys.stderr.flush()


def _parse_version(text):
    """`3.13.3` / `3.3.9 (dt dec pq3 ext lo64)` 之类 → 版本元组；解析不出返回 None。"""
    if not text:
        return None
    match = _VERSION_RE.match(str(text).strip())
    if not match:
        return None
    return tuple(int(part) if part is not None else 0 for part in match.groups())


def _distribution_version(module, distribution):
    """已安装版本：优先发行元数据，退回模块 `__version__`，都没有则 None（不猜）。"""
    if distribution:
        try:
            from importlib.metadata import version as _dist_version

            return _parse_version(_dist_version(distribution))
        except Exception:
            pass
    return _parse_version(getattr(module, "__version__", None))


def _check_dependencies():
    """→ `(missing, too_old)`：不可导入的模块名、版本低于下限的模块名。只看导入，不装。"""
    missing = []
    too_old = []
    for module_name, distribution, floor in REQUIRED_DEPENDENCIES:
        try:
            module = __import__(module_name)
        except Exception:
            missing.append(module_name)
            continue
        if not floor:
            continue
        installed = _distribution_version(module, distribution)
        # 取不到版本（源码树运行）时不判版本：导入成功就是本脚本能给出的最强证据，
        # 不能因为"元数据缺失"把一个能跑的运行时判成 dependency_version。
        if installed is not None and installed < floor:
            too_old.append(module_name)
    return missing, too_old


def main():
    try:
        if tuple(sys.version_info[:3]) < PYTHON_MIN:
            _note("dfc_preflight: 解释器版本低于 3.8.10（Python 与依赖由用户管理）")
            _emit("failed", "python_version")
            return 1

        missing, too_old = _check_dependencies()
        if missing:
            _note("dfc_preflight: 必需依赖无法导入（依赖由用户管理，本脚本不安装）")
            _emit("failed", "dependency_missing")
            return 1
        if too_old:
            _note("dfc_preflight: 必需依赖版本低于下限（依赖由用户管理，本脚本不安装）")
            _emit("failed", "dependency_version")
            return 1

        _emit("passed", "ok")
        return 0
    except BaseException:
        # 连"能给出可信结论"都做不到：按契约的 unknown 语义自报不可信结果，不打栈。
        _note("dfc_preflight: 预检自身异常，结果不可信")
        _emit("unknown", "invalid_result")
        return 2


if __name__ == "__main__":
    sys.exit(main())
