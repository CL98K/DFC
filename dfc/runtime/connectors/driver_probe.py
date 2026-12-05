"""驱动安装态探测：`installed` 按真实安装态判定，不是「登记表里有这一行」。

为什么不在 `dfc/services/meta/drivers.py` 里继续用 `find_spec` 一句话
------------------------------------------------------------------
`find_spec("kafka") is not None` 只回答「这个模块名在 sys.path 上找得到吗」。它把
三种不同的失败混成一件事：模块根本没装、装的是旧到跑不通的版本、以及驱动依赖的
原生/可选扩展缺失。差异台账 §3.1 第 7 条（`docs/impl/文档与实现差异.md:91`）与
架构 §3.3（`docs/design/数织云DFC架构设计.md:4866-4867`：驱动按部署清单锁定并核验
Python/OS/架构兼容性，缺失或不兼容要显示原因、不能把未处理的 `ModuleNotFoundError`
甩给连接测试）要求按真实安装态判定，所以这里把三件事分开探测：

1. **模块可导入性**：`importlib.util.find_spec`（**不 import** 驱动，避免导入期副作用
   与启动成本，沿用 `drivers.py:16` 的约定）；
2. **版本匹配**：已安装发行版版本 ≥ 声明下限（下限取 `pyproject.toml` 的可选依赖组，
   见 `docs/部署与运维.md` §1.2「锁定并核验」）；
3. **扩展存在**：驱动声明必须可用的原生/扩展模块（`native`）是否可找到。

「DSN 可达」是**可选**第 4 条：契约 `:774` 规定「配置保存不安装驱动、不自动访问客户
系统」，所以保存路径绝不发起外部连接；只有调用方显式传入 `reachable=` 判定函数时
（如探测/测试连接入口）才把它并进结论，`reachable is False` 时结论为不可用、原因
`unreachable`。

替身注入点
----------
`_FIND_SPEC` / `_VERSION_OF` 是本模块的两个模块级接缝（默认取 `importlib` 实现），
单测把它们换成假实现即可在任意机器上稳定复现三态，不依赖本机装没装驱动。
"""

from __future__ import annotations

import importlib.metadata
import importlib.util
import re
from dataclasses import dataclass
from typing import Any, Callable

from dfc.common.errors import ApiError

#: 探测结论（闭集，便于日志与测试断言）。
OK = "ok"
NO_DRIVER_REQUIRED = "no_driver_required"
MODULE_MISSING = "module_missing"
VERSION_MISMATCH = "version_mismatch"
NATIVE_MISSING = "native_missing"
UNREACHABLE = "unreachable"

#: 不可用原因 → 给客户的一句话（不点模块名、不点 Python 包、不点异常类名）。
REASON_TEXT = {
    MODULE_MISSING: "未安装",
    VERSION_MISMATCH: "版本不匹配",
    NATIVE_MISSING: "缺少必需的扩展",
    UNREACHABLE: "连接地址不可达",
}


@dataclass(frozen=True)
class DriverRequirement:
    """一个数据源类型的驱动要求。

    `module` 为 None 表示该类型不依赖 Python 驱动（FILE：读取走进程内解析器）。
    `min_version` 为 None 表示当前没有声明的版本下限：只判可导入性，版本仅记录。
    `native` 为 None 表示驱动除自身包外没有"必须存在"的扩展模块。
    """

    module: str | None
    min_version: str | None = None
    native: str | None = None
    #: 发行版名与模块名不同名时才需要（`kafka` 模块来自 `kafka-python` 发行版）。
    distribution: str | None = None


#: 首发白名单（契约 `:787`）的驱动要求。版本下限只在 `pyproject.toml` 的
#: `[project.optional-dependencies]` 里声明过时才填；Kafka / MongoDB / Redis 三组
#: 尚未在 pyproject 声明下限（差异见报告「未覆盖风险」），因此只判可导入性。
REQUIREMENTS: dict[str, DriverRequirement] = {
    "postgresql": DriverRequirement("psycopg", "3.1", distribution="psycopg"),
    "mysql": DriverRequirement("pymysql", "1.1", distribution="PyMySQL"),
    "kafka": DriverRequirement("kafka", distribution="kafka-python"),
    "mongodb": DriverRequirement("pymongo", distribution="pymongo"),
    "redis": DriverRequirement("redis", distribution="redis"),
    "file": DriverRequirement(None),
}

_VERSION_RE = re.compile(r"\d+")


def _distribution_version(name: str) -> str | None:
    """已安装发行版版本；查不到（开发态/未安装/元数据缺失）返回 None。"""
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None


#: 两个模块级接缝：单测换成假实现即可稳定复现「装了/没装/版本不匹配」三态。
_FIND_SPEC: Callable[[str], Any] = importlib.util.find_spec
_VERSION_OF: Callable[[str], str | None] = _distribution_version


def _version_at_least(installed: str | None, minimum: str | None) -> bool:
    """`installed >= minimum`；任一为 None 时不作否决（没有声明下限就没有约束）。"""
    if minimum is None:
        return True
    if installed is None:
        return False
    have = [int(part) for part in _VERSION_RE.findall(installed)]
    want = [int(part) for part in _VERSION_RE.findall(minimum)]
    if not have or not want:
        return False
    width = max(len(have), len(want))
    return have + [0] * (width - len(have)) >= want + [0] * (width - len(want))


@dataclass(frozen=True)
class DriverProbe:
    """一次探测的结论。`detail` 只进运维日志，不进客户 message。"""

    ds_type: str
    installed: bool
    reason: str
    version: str | None = None
    detail: str = ""

    @property
    def message(self) -> str:
        if self.installed:
            return ""
        return REASON_TEXT.get(self.reason, "不可用")


def requirement_for(ds_type: str, module: str | None = None) -> DriverRequirement:
    """取该类型的要求；`module`（登记表的驱动模块名）优先于本表，避免两处漂移。"""
    key = str(ds_type or "").strip().lower()
    declared = REQUIREMENTS.get(key)
    if module is None:
        return declared or DriverRequirement(None)
    if declared is not None and declared.module in (None, module):
        return declared
    return DriverRequirement(module)


def probe(
    ds_type: str,
    *,
    requirement: DriverRequirement | None = None,
    reachable: Callable[[], bool] | None = None,
) -> DriverProbe:
    """按真实安装态判定 `installed`（见模块 docstring 的三条判定）。"""
    key = str(ds_type or "").strip().lower()
    req = requirement if requirement is not None else REQUIREMENTS.get(key, DriverRequirement(None))
    if req.module is None:
        result = DriverProbe(key, True, NO_DRIVER_REQUIRED)
    else:
        try:
            found = _FIND_SPEC(req.module) is not None
        except (ImportError, ValueError):  # 父包不存在时 find_spec 会抛，按未装处理
            found = False
        if not found:
            result = DriverProbe(key, False, MODULE_MISSING, detail=f"module {req.module!r} not found")
        else:
            version = _VERSION_OF(req.distribution or req.module)
            if not _version_at_least(version, req.min_version):
                result = DriverProbe(
                    key,
                    False,
                    VERSION_MISMATCH,
                    version=version,
                    detail=f"need >= {req.min_version}, have {version}",
                )
            elif req.native is not None:
                try:
                    has_native = _FIND_SPEC(req.native) is not None
                except (ImportError, ValueError):
                    has_native = False
                if not has_native:
                    result = DriverProbe(
                        key,
                        False,
                        NATIVE_MISSING,
                        version=version,
                        detail=f"native {req.native!r} not found",
                    )
                else:
                    result = DriverProbe(key, True, OK, version=version)
            else:
                result = DriverProbe(key, True, OK, version=version)
    if result.installed and reachable is not None and not reachable():
        result = DriverProbe(result.ds_type, False, UNREACHABLE, result.version, "address not reachable")
    return result


def installed(ds_type: str, module: str | None = None) -> bool:
    """`installed` 布尔口径（`drivers.capabilities()['driver_installed']` 用）。"""
    return probe(ds_type, requirement=requirement_for(ds_type, module)).installed


def require_installed(
    ds_type: str,
    *,
    label: str = "该类型",
    requirement: DriverRequirement | None = None,
) -> DriverProbe:
    """未安装/版本不匹配时抛 `datasource.driver_missing`（422），不落库、不落半份状态。

    只在**保存/绑定**路径用：契约 `:774` 的「配置保存不自动访问客户系统」意味着这里只做
    本机安装态判定，绝不发起外部连接。
    """
    result = probe(ds_type, requirement=requirement)
    if not result.installed:
        raise ApiError(
            "datasource.driver_missing",
            f"{label}数据源的驱动{result.message}，无法读取该来源；请先安装驱动后重试",
        )
    return result


__all__ = [
    "DriverProbe",
    "DriverRequirement",
    "REQUIREMENTS",
    "REASON_TEXT",
    "installed",
    "probe",
    "requirement_for",
    "require_installed",
]
