"""远程节点安装归属策略：允许根、受保护目录与登记归属（《部署与运维》§3.1、契约 :1681）。

安装归属策略是**部署期受控配置**，不是在线设置项：管理员改部署配置并重启该角色才生效，
所有进程读同一份配置（契约 :1681「安装目录策略使用《部署与运维》§3.1 部署键，不加入在线
EXACT25」）。本模块只做纯计算（经 :mod:`dfc.config` 读部署键 + 路径比较），不依赖数据库、
HTTP 或日志，服务层（受理）与执行器（执行前重核）复用同一口径。

四个部署键（《部署与运维》:102-103）：

- ``DFC_NODE_INSTALL_ROOTS_LINUX`` / ``DFC_NODE_INSTALL_ROOTS_WINDOWS``：JSON 绝对路径
  数组，分别按目标节点的 OS 解释。**默认均为 ``[]``**：没配允许根就不允许 ``install``
  （fail-closed）。这**不影响** ``stop`` / ``uninstall`` —— 它们只沿用首次安装登记的归属
  记录，不看允许根（架构 :1458「stop/uninstall 只使用原记录」）。
- ``DFC_NODE_PROTECTED_PATHS``：JSON 对象，键是已登记的 ``node_id``，值是该节点的绝对
  路径数组（数据目录、NATS store、配置、恢复/备份材料落地目录）。该节点**缺项、清单为空
  或无法解析**一律拒绝安装（《部署与运维》:103「缺节点条目、空清单、不完整或无法确认均
  拒绝安装」）。完整主机路径不进入普通用户可见的响应，只用来做判定。
- **安装归属在节点登记时固定**（契约 :1688「节点登记 / 凭据更新写入安装归属与 OS 凭据」、
  架构 :1459-1463）：受理与执行都**不接受** ``install_dir``，只使用服务端登记的归属。
  落地位置是节点行上的 ``dfc_node.install_dir``（迁移 0056）；已登记过归属的节点
  ``stop`` / ``uninstall`` 同样沿用该记录，不看允许根。

  本模块**自己不查数据库**：调用方从节点行取出归属，经
  :func:`registered_paths_from_node` 归一后按关键字参数 ``registered=`` 传进来。不传
  （或传 ``None``）就等价于「这个节点没有登记归属」——:func:`registered_install_paths`
  返回 ``None``，``install`` 因此 fail-closed（受理拒绝并说明原因），绝不会凭空猜一个
  目录。这条口径只有这一个入口，别处不必改动。

判定口径（《部署与运维》:107）：

- 安装目录必须是已登记的归属，且落在允许根内；
- 与任何受保护目录**相同或互为祖先**都拒绝——安装会往目录里写文件，卸载要整目录删除，
  数据与恢复材料不能被牵连；
- 祖先判断按**路径段**比较（``/opt/dfc`` 不是 ``/opt/dfcx`` 的祖先），不用字符串前缀；
- Windows 按卷与规范化大小写/分隔符比较，Linux 按真实绝对路径逐段比较；
- 解析不了、缺配置、格式不对、风格与目标 OS 不符——一律拒绝（fail-closed），
  绝不「猜一个默认值放行」。

拒绝时抛 :class:`InstallPolicyError`，``str(exc)`` 就是可原样展示给客户的说明
（为什么拒绝 + 该怎么办，handler-conventions §5）。
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from dfc import config

#: 允许根的部署键（按目标节点 OS 分别解释，《部署与运维》:102）
ROOTS_LINUX_ENV = config.NODE_INSTALL_ROOTS_LINUX_ENV
ROOTS_WINDOWS_ENV = config.NODE_INSTALL_ROOTS_WINDOWS_ENV
#: 受保护目录清单的部署键（JSON 对象，键为 node_id，《部署与运维》:103）
PROTECTED_PATHS_ENV = config.NODE_PROTECTED_PATHS_ENV

#: 登记归属的来源标签（只用于拒绝文案，说明「这条登记是从哪来的」）。
#: 归属不再是环境变量，而是节点登记写下的 ``dfc_node.install_dir``（契约 :1688、迁移 0056）。
REGISTERED_DIR_SOURCE = "dfc_node.install_dir"

#: 策略摘要的口径版本：口径一变就要变，避免新旧摘要被当成同一份策略（契约 :1681）。
#: 2 = 登记归属（安装目录）纳入摘要，与首版（不含安装目录）不互认。
POLICY_VERSION = 2

#: Windows 盘符绝对路径（``C:\...`` / ``C:/...``）
_WINDOWS_ABS_RE = re.compile(r"^[A-Za-z]:[\\/]")

#: Windows 目录名里不允许出现的字符（其余控制字符由 ``_reject_bad_text`` 兜住）
_WINDOWS_BAD_CHARS_RE = re.compile(r'[<>"|?*]')


class InstallPolicyError(RuntimeError):
    """策略不满足（缺配置 / 解析不了 / 目录不允许）：调用方应拒绝安装。

    ``str(exc)`` 是可直接展示给客户的说明，不含 HTTP 状态码、错误码、字段名或协议名。
    """


# --------------------------------------------------------------------------- #
# 路径规范化与比较
# --------------------------------------------------------------------------- #
def _key(path: str, *, windows: bool) -> str:
    """路径比较键：统一分隔符、去尾部分隔符；Windows 风格不区分大小写。"""
    key = str(path).strip().replace("\\", "/")
    while len(key) > 1 and key.endswith("/"):
        key = key[:-1]
    return key.lower() if windows else key


def _parts(key: str) -> tuple[str, ...]:
    """比较键切成路径段（``/opt/dfc`` → ``('opt', 'dfc')``）。"""
    return tuple(part for part in key.split("/") if part)


def _is_ancestor_or_same(outer: tuple[str, ...], inner: tuple[str, ...]) -> bool:
    """``outer`` 是否等于 ``inner`` 或是它的祖先（**按路径段**，不是字符串前缀）。"""
    return len(outer) <= len(inner) and inner[: len(outer)] == outer


def _reject_bad_text(raw: str, *, source: str) -> None:
    """策略条目本身的格式底线：不能为空、不能有控制字符（不交给 OS 去猜）。"""
    if not raw.strip():
        raise InstallPolicyError(
            f"安装目录策略配置里有一条空路径（{source}）；无法确认它指向哪里，"
            "为了不误装到危险位置，本次安装被拒绝，请让管理员按《部署与运维》"
            "修正这份部署配置并重启该角色后再试"
        )
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        raise InstallPolicyError(
            f"安装目录策略配置里有控制字符（{source}）；为了不误判路径，本次安装被拒绝，"
            "请让管理员按《部署与运维》修正这份部署配置并重启该角色后再试"
        )


def _require_absolute(raw: str, *, windows: bool, source: str) -> None:
    """策略条目必须是目标 OS 的**绝对**本地路径，不接受 UNC / 设备命名空间 / 穿越。"""
    _reject_bad_text(raw, source=source)
    text = raw.strip()
    if text.startswith("\\\\") or text.startswith("//"):
        raise InstallPolicyError(
            f"安装目录策略配置里有网络共享路径（{source}）；安装与卸载只接受目标机器的本地"
            "绝对路径，无法确认网络共享的归属，因此本次安装被拒绝，请让管理员按"
            "《部署与运维》改成本地绝对路径后再试"
        )
    if windows:
        if not _WINDOWS_ABS_RE.match(text):
            raise InstallPolicyError(
                f"安装目录策略配置里的路径不是 Windows 绝对路径（{source}）；请让管理员按"
                "《部署与运维》改成带盘符的绝对路径（如 C:\\DFC）并重启该角色后再试"
            )
    elif not text.startswith("/"):
        raise InstallPolicyError(
            f"安装目录策略配置里的路径不是 Linux 绝对路径（{source}）；请让管理员按"
            "《部署与运维》改成以 / 开头的绝对路径（如 /opt/dfc）并重启该角色后再试"
        )
    if any(part in (".", "..") for part in text.replace("\\", "/").split("/")):
        raise InstallPolicyError(
            f"安装目录策略配置里的路径含 . 或 .. 段（{source}）；无法确定它的真实归属，"
            "因此本次安装被拒绝，请让管理员按《部署与运维》改成规范化后的绝对路径后再试"
        )


def _looks_windows(path: str) -> bool:
    """这一条路径是不是 Windows 盘符风格（决定大小写与分隔符口径）。"""
    return bool(_WINDOWS_ABS_RE.match(str(path).strip()))


def _path_entries(items: list[Any], *, source: str) -> tuple[str, ...]:
    """一组**允许混写风格**的绝对路径 → 去重后的比较键（逐条各自判定风格）。"""
    keys: list[str] = []
    for item in items:
        if not isinstance(item, str):
            raise InstallPolicyError(
                f"安装目录策略配置里有一条不是路径字符串（{source}）；请让管理员按"
                "《部署与运维》改成本地绝对路径数组后重启该角色"
            )
        windows = _looks_windows(item)
        _require_absolute(item, windows=windows, source=source)
        key = _key(item, windows=windows)
        if key not in keys:
            keys.append(key)
    return tuple(keys)


# --------------------------------------------------------------------------- #
# 部署配置读取
# --------------------------------------------------------------------------- #
def _load_json_env(name: str, raw: str | None) -> Any:
    """解析一个部署键的 JSON 文本；**未设置或空串返回 None**，解析失败抛策略错误。

    环境变量的**读取**统一走 :mod:`dfc.config`（它对同一批键有单一出口，D-194），
    这里只负责解析与报错：文案要面向管理员，并且必须在受理期生效。
    """
    if raw is None or not raw.strip():
        return None
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise InstallPolicyError(
            f"控制面的安装目录策略配置无法解析（{name} 不是合法的 JSON）；没有可信的允许根与"
            "受保护目录清单就无法确认安装位置安全，因此本次安装被拒绝，请让管理员按"
            "《部署与运维》修正这份部署配置并重启该角色后再试"
        ) from exc


def _roots_key(windows: bool) -> str:
    return ROOTS_WINDOWS_ENV if windows else ROOTS_LINUX_ENV


def allowed_roots(windows: bool) -> tuple[str, ...]:
    """管理员允许的安装根（比较键，已规范化）；**默认空元组 = 不允许安装**。

    未配置或配成空数组都返回空元组（《部署与运维》:102「默认均 []」）；配置本身不可解析
    或条目不是该 OS 的绝对路径时抛 :class:`InstallPolicyError`（fail-closed，不忽略坏条目）。
    """
    name = _roots_key(bool(windows))
    data = _load_json_env(name, config.node_install_roots(bool(windows)))
    if data is None:
        return ()
    if not isinstance(data, list):
        raise InstallPolicyError(
            f"控制面的允许根配置格式不对（{name} 必须是绝对路径的 JSON 数组）；无法确认哪些"
            "目录允许安装，因此本次安装被拒绝，请让管理员按《部署与运维》修正后重启该角色"
        )
    roots: list[str] = []
    for item in data:
        if not isinstance(item, str):
            raise InstallPolicyError(
                f"控制面的允许根配置里有一条不是字符串（{name}）；请让管理员按《部署与运维》"
                "改成本地绝对路径数组后重启该角色"
            )
        _require_absolute(item, windows=bool(windows), source=name)
        key = _key(item, windows=bool(windows))
        if key not in roots:
            roots.append(key)
    return tuple(roots)


def registered_paths_from_node(node_row: Any) -> dict[str, Any] | None:
    """从节点行（``dfc_node``）取出该节点登记的安装归属条目（契约 :1688）。

    只认 ``install_dir``（迁移 0056 的列）：列不存在 / 为空 = 这个节点没有登记归属，
    返回 ``None``，于是受理 ``install`` fail-closed。``protected_paths`` 若节点行上也登记了
    额外保留位置（可选），一并带上；节点行没有这一列时自然缺省。
    """
    if not isinstance(node_row, dict):
        return None
    entry: dict[str, Any] = {}
    raw_dir = node_row.get("install_dir")
    if isinstance(raw_dir, str) and raw_dir.strip():
        entry["install_dir"] = raw_dir
    raw_protected = node_row.get("protected_paths")
    if isinstance(raw_protected, (list, tuple)) and raw_protected:
        entry["protected_paths"] = [str(item) for item in raw_protected]
    return entry or None


def registered_install_paths(
    node_id: str, *, registered: dict[str, Any] | None = None
) -> dict[str, Any] | None:
    """该节点登记的安装归属条目；``None`` = 没有登记（受理据此 fail-closed）。

    归属由调用方从节点行取出后传进来（见 :func:`registered_paths_from_node`）：本模块不查
    数据库，也不看任何环境键 —— 提交方无法通过请求体影响这条登记（契约 :1688）。
    """
    return registered


def _registered_dir_value(
    node_id: str, *, registered: dict[str, Any] | None = None
) -> str | None:
    """登记条目里的安装目录原文；未登记返回 ``None``，条目缺这项就按不完整拒绝。"""
    entry = registered_install_paths(node_id, registered=registered)
    if entry is None:
        return None
    raw = entry.get("install_dir")
    if not isinstance(raw, str) or not raw.strip():
        raise InstallPolicyError(
            f"节点 {node_id} 的安装归属登记里没有填安装目录；没有安装目录就无法确定装在哪里，"
            "因此本次安装被拒绝，请让管理员按《部署与运维》补齐该节点的登记后重启该角色"
        )
    return raw


def _registered_protected(
    node_id: str, *, registered: dict[str, Any] | None = None
) -> tuple[str, ...]:
    """登记条目里额外声明的受保护位置（可缺省；配了必须是绝对路径数组）。"""
    entry = registered_install_paths(node_id, registered=registered)
    if entry is None:
        return ()
    raw = entry.get("protected_paths")
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise InstallPolicyError(
            f"节点 {node_id} 的安装归属登记里，额外保留位置不是路径数组；无法确认哪些位置"
            "不能碰，因此本次安装被拒绝，请让管理员按《部署与运维》改成绝对路径数组后重启"
            "该角色"
        )
    if not raw:
        return ()
    return _path_entries(raw, source=f"{REGISTERED_DIR_SOURCE}[{node_id}]")


def _declared_protected(node_id: str) -> tuple[str, ...]:
    """部署配置里该节点的受保护目录；缺项 / 空清单 / 不可解析一律抛错（= 拒绝安装）。"""
    data = _load_json_env(PROTECTED_PATHS_ENV, config.node_protected_paths())
    if data is None:
        raise InstallPolicyError(
            "控制面还没有配置受保护目录清单；没有这份清单就无法确认安装目录不会碰到数据目录、"
            "NATS 数据目录、配置目录或恢复目录，因此本次安装被拒绝，请让管理员按"
            "《部署与运维》补齐受保护目录清单并重启该角色后再试"
        )
    if not isinstance(data, dict):
        raise InstallPolicyError(
            f"控制面的受保护目录清单格式不对（{PROTECTED_PATHS_ENV} 必须是按节点登记的 JSON"
            " 对象）；无法确认该节点哪些目录不能碰，因此本次安装被拒绝，请让管理员按"
            "《部署与运维》修正后重启该角色"
        )
    raw = data.get(str(node_id))
    if raw is None:
        raise InstallPolicyError(
            f"控制面还没有为节点 {node_id} 登记受保护目录清单；没有这份清单就无法确认安装目录"
            "不会碰到该节点的数据目录、NATS 数据目录、配置目录或恢复目录，因此本次安装"
            "被拒绝，请让管理员按《部署与运维》补齐该节点的清单并重启该角色后再试"
        )
    if not isinstance(raw, list) or not raw:
        raise InstallPolicyError(
            f"节点 {node_id} 的受保护目录清单为空；空清单无法证明安装目录安全（数据目录与恢复"
            "目录必须保留），因此本次安装被拒绝，请让管理员按《部署与运维》补齐该节点的"
            "清单后再试"
        )
    return _path_entries(raw, source=f"{PROTECTED_PATHS_ENV}[{node_id}]")


def protected_paths(
    node_id: str, *, registered: dict[str, Any] | None = None
) -> tuple[str, ...]:
    """该节点的受保护目录（比较键）：部署配置的清单 + 登记条目里的额外项。

    部署配置那份缺项 / 空清单 / 不可解析一律抛错（= 拒绝安装）；登记条目里的额外项只是
    补充，配了同样必须是绝对路径。
    """
    merged = list(_declared_protected(node_id))
    for key in _registered_protected(node_id, registered=registered):
        if key not in merged:
            merged.append(key)
    return tuple(merged)


def normalize_install_dir(raw: str, *, windows: bool, source: str) -> str:
    """把一条登记路径规范化成目标 OS 的绝对路径（同时做完整格式校验）。

    返回展示/落库用的形式：Windows ``C:\\DFC\\nats``，Linux ``/opt/dfc/nats``。根目录、
    相对路径、UNC、设备命名空间、穿越、Windows 非法字符与段尾空格/点一律拒绝。
    """
    path = str(raw).strip()
    _require_absolute(path, windows=bool(windows), source=source)
    unified = path.replace("\\", "/")
    parts = [part for part in unified.split("/") if part]
    if not parts or (windows and len(parts) <= 1):
        raise InstallPolicyError(
            "安装目录不能是根目录（例如 / 或整个盘）；安装目录是程序目录本身，"
            "请登记到具体子目录，例如 /opt/dfc/nats 或 C:\\DFC\\nats"
        )
    if not windows:
        return "/" + "/".join(parts)
    drive = parts[0].upper()
    rest = parts[1:]
    for part in rest:
        if _WINDOWS_BAD_CHARS_RE.search(part):
            raise InstallPolicyError(
                f"安装目录 {path} 里有 Windows 不允许的字符（< > \" | ? *）；"
                "请让管理员按《部署与运维》改成合法的目录名后再试"
            )
        if part != part.rstrip(" ."):
            raise InstallPolicyError(
                f"安装目录 {path} 里有一段以空格或点结尾（{part}）；Windows 会悄悄去掉它，"
                "导致登记的目录与实际创建的目录不一致，请让管理员改成不以空格或点结尾的"
                "目录名后再试"
            )
    return drive + "\\" + "\\".join(rest)


def registered_install_dir(
    node_id: str, *, windows: bool, registered: dict[str, Any] | None = None
) -> str | None:
    """该节点登记的安装目录（规范化后的落库形式）；**未登记返回 None（= 拒绝安装）**。"""
    raw = _registered_dir_value(node_id, registered=registered)
    if raw is None:
        return None
    return normalize_install_dir(
        raw, windows=bool(windows), source=f"{REGISTERED_DIR_SOURCE}[{node_id}]"
    )


# --------------------------------------------------------------------------- #
# 摘要（受理时冻结进操作行的非秘密事实，契约 :1681）
# --------------------------------------------------------------------------- #
def policy_digest(
    windows: bool, node_id: str, *, registered: dict[str, Any] | None = None
) -> str:
    """本次安装所用策略的稳定摘要（``sha256``，写进操作行参与「同号同内容」比较）。

    覆盖：口径版本、目标 OS、节点、登记的安装目录（未登记记空串；那种情况下安装本来就会
    被拒绝）、该 OS 的允许根、该节点的受保护目录（含登记里的额外项）。列表排序后摘要，
    所以同一条策略换个书写顺序摘要不变；策略或登记目录一变摘要就变——同 operation_id 的
    重复提交因此不能算同一个请求（契约 :1681「受理冻结 install_policy_sha256」）。

    缺配置 / 不可解析时抛 :class:`InstallPolicyError`：那种情况下本来就不受理安装。
    """
    windows = bool(windows)
    install_dir = registered_install_dir(
        node_id, windows=windows, registered=registered
    ) or ""
    payload = {
        "policy_version": POLICY_VERSION,
        "os": "windows" if windows else "linux",
        "node_id": str(node_id),
        "install_dir": _key(install_dir, windows=windows) if install_dir else "",
        "allowed_roots": sorted(allowed_roots(windows)),
        "protected_paths": sorted(protected_paths(node_id, registered=registered)),
    }
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# 判定
# --------------------------------------------------------------------------- #
def check_install_dir(
    install_dir: str,
    *,
    windows: bool,
    node_id: str,
    registered: dict[str, Any] | None = None,
    require_roots: bool = True,
) -> None:
    """安装目录是否可用于该节点（《部署与运维》:102-107、架构 :1459）。

    顺序：先确认目标节点有受保护目录清单（缺清单直接拒绝）→ 再判安装目录与受保护目录
    相同或互为祖先 → 最后判允许根（空 = 拒绝）。

    受保护目录判定放在允许根之前是有意的：安装目录压住数据/恢复目录时，运维要知道的是
    「会碰到数据」，而不是「不在允许根内」。两者都不满足时返回更贴近后果的那条说明。

    ``require_roots=False`` 是**维护期**口径（契约 :1694 / :1697：「维护操作不带路径，也
    不重新按当前允许根判定」）：允许根只在**登记期**和**执行前重核**判（契约 :1217），
    管理员事后收紧或撤销允许根不该让已登记的节点无法安装/停机/卸载。受保护目录仍然判，
    因为它保护的是数据本身，与「允许装在哪」是两回事（《部署与运维》:103/107）。

    ``registered`` 是调用方从节点行取出的登记归属（见 :func:`registered_paths_from_node`），
    只用来补上该节点的**额外**保留位置；安装目录本身是否等于登记的归属，由受理与执行前
    重核各自比对操作行快照（架构 :1462「stop/uninstall 只使用原记录」）。格式与绝对性在
    这里仍**独立**复核，因为执行器也会在目标机上调用，不能假设调用方一定做过校验。
    """
    if not isinstance(install_dir, str) or not install_dir.strip():
        raise InstallPolicyError(
            "安装目录必填：请给出目标机器上的绝对安装目录，例如 /opt/dfc/nats 或 C:\\DFC\\nats"
        )
    path = install_dir.strip()
    _require_absolute(path, windows=bool(windows), source="安装目录")
    key = _key(path, windows=bool(windows))
    parts = _parts(key)
    if not parts or (windows and len(parts) <= 1):
        raise InstallPolicyError(
            "安装目录不能是根目录（例如 / 或整个盘）；安装目录是要建出来的那层目录本身，"
            "请给到具体子目录，例如 /opt/dfc/nats 或 C:\\DFC\\nats"
        )

    # ① 受保护目录：必须先能证明「碰不到」，否则不能受理（缺清单 = 拒绝）。
    blocked_paths = protected_paths(node_id, registered=registered)
    for blocked in blocked_paths:
        # 再按本次安装目录的风格归一一次：清单若按另一种风格书写，大小写口径也不会错配。
        blocked_parts = _parts(_key(blocked, windows=bool(windows)))
        if _is_ancestor_or_same(blocked_parts, parts) or _is_ancestor_or_same(parts, blocked_parts):
            raise InstallPolicyError(
                f"安装目录 {path} 与该节点的受保护目录相同或互为上级/下级（数据目录、NATS"
                " 数据目录、配置目录、恢复目录都属于必须保留的位置）；安装要往目录里写文件、"
                "卸载要整目录删除，所以这些位置不能动，请换一个只放程序的目录，例如允许根下的"
                " nats 子目录"
            )

    # ② 允许根：默认空即拒绝（《部署与运维》:102）。
    # 维护期（`require_roots=False`）到此为止：允许根只属于登记期与执行前重核（契约 :1217）。
    if not require_roots:
        return
    roots = allowed_roots(bool(windows))
    if not roots:
        raise InstallPolicyError(
            f"当前没有配置管理员允许的根目录，因此不能受理安装（收到 {path}）；请让管理员"
            "按《部署与运维》配置允许的根目录并重启该角色后重试；停机与卸载不需要允许的根目录，"
            "仍可照常受理"
        )
    if any(_is_ancestor_or_same(_parts(root), parts) for root in roots):
        return
    raise InstallPolicyError(
        f"安装目录必须落在管理员允许的根目录内（当前允许：{'、'.join(roots)}），收到 {path}；"
        "请让管理员按《部署与运维》确认允许的根目录后再登记"
    )