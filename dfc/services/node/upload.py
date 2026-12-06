"""节点文件上传（D-234）：控制面有界暂存 + 投送到目标机的独立上传根。

为什么单独一个模块：

- 上传是「控制面收到字节」和「目标机落盘」两段，两段都必须有界、都必须 fail closed。
  塞进 `dfc/services/node/node.py` 会把维护操作的事务边界和文件传输的字节边界搅在一起
  （安装目录的校验另有 `executor.preflight_install_dir` 负责，两者不能混）。
- 传输走 SFTP。本机可以不装 `asyncssh`，所以 `import asyncssh` 放在打开连接的函数内，
  缺库时按 `common.not_ready` 失败关闭；测试注入替身即可覆盖服务侧全部不变量。

九条硬约束与落点（task-146）：

1. 上传根独立预配置：`DFC_NODE_UPLOAD_ROOTS`（JSON 对象，键为 node_id），
   与 `dfc_node.install_dir` 重叠即拒绝（`upload_roots`）——绝不复用安装目录/资源目录；
2. 只接受相对路径：绝对路径、盘符、UNC、设备名（CON/NUL/COM1…）、`..`、`~` 一律拒绝
   （`_safe_relative`）；
3. 目标端 `realpath` 后做 containment，符号链接/挂载把目录指到根外即拒绝（`_assert_contained`）；
4. 禁覆盖：先写同目录临时文件，再用 `ln -T`（Windows 用 `mklink /H`）的 EEXIST 语义
   **原子**落位；已存在抛 `UploadExistsError` → 409，原文件一个字节都不动；
5. 审计只记路径 / 大小 / sha256 / 结果（`_audit`），不记内容、不记凭据；
6. 上传完不执行任何东西：本模块没有任何执行/安装入口；
7. 只清自己的临时残留（`_TEMP_PREFIX`），已提交文件不动；
8. 字节 / 并发 / 时限预算必须显式配置（`upload_budget`），缺失或非法即 fail closed，
   不提供「无上限」默认；
9. 授权在 handler 层（`node.operate` + `scope.assert_super`），本模块只接受已授权的 `user`。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import math
import os
import re
import shlex
import stat
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Protocol, Sequence


from dfc import config
from dfc.common import errors, timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import audit
from dfc.services.node import node as node_service

# --------------------------------------------------------------------------- #
# 部署期配置键（键名只在这里定义一处，取值一律经 `config.deploy_env` 实时读）
# --------------------------------------------------------------------------- #
#: 上传根：JSON 对象，键为已登记的 node_id，值为目标机上的绝对路径数组（部署与运维 §3.1）
UPLOAD_ROOTS_ENV = "DFC_NODE_UPLOAD_ROOTS"
#: 单文件字节上限（必填；缺失即拒绝上传，不给无上限默认）
UPLOAD_MAX_BYTES_ENV = "DFC_NODE_UPLOAD_MAX_BYTES"
#: 全局暂存字节预算（必填）：本地上与目标端 copies 合计，投送期间两份同时计费
UPLOAD_MAX_STAGING_BYTES_ENV = "DFC_NODE_UPLOAD_MAX_STAGING_BYTES"
#: 同一进程内的并发上传数上限（必填）
UPLOAD_MAX_CONCURRENT_ENV = "DFC_NODE_UPLOAD_MAX_CONCURRENT"
#: 单次上传的墙钟上限，秒（必填；连接与传输共用）
UPLOAD_TIMEOUT_ENV = "DFC_NODE_UPLOAD_TIMEOUT"
#: 控制面暂存目录（可选；缺省落在系统临时目录下的 `dfc-upload/`）
UPLOAD_STAGING_ENV = "DFC_NODE_UPLOAD_STAGING_DIR"
#: host key 校验文件的键名。定义在 `dfc/config.py`（节点运维各通道共用一份），
#: 这里只留别名，便于失败文案点名部署期键，不重复拼字符串。
KNOWN_HOSTS_ENV = config.KNOWN_HOSTS_ENV

#: 三个整数预算键的闭区间：《部署与运维》§3.1「上传部署键」表 `:155-157`。
#: 越界一律拒绝（fail closed），不就近夹取——夹取会把「部署写了 16MiB」变成
#: 没人知道实际生效值的静默降级，而这三个值正是准入判定使用的那个数。
UPLOAD_BUDGET_RANGES: dict[str, tuple[int, int]] = {
    UPLOAD_MAX_BYTES_ENV: (1, 8 * 1024 * 1024),
    UPLOAD_MAX_STAGING_BYTES_ENV: (1024 * 1024, 256 * 1024 * 1024),
    UPLOAD_MAX_CONCURRENT_ENV: (1, 16),
}

#: 单次上传墙钟上限的闭区间（同表 `:158`，单位秒；准入/接收/暂存/SFTP/commit 共用）
UPLOAD_TIMEOUT_RANGE: tuple[float, float] = (10.0, 600.0)

#: 「目标机上已有同名文件」的对外错误码（409）。专用码优于借用
#: `common.version_conflict`：后者说「数据已被别人改过」，与「换个文件名重试」不是
#: 同一个动作。登记位置见 `dfc/common/errors.py` 的 `node.upload_exists`。
EXISTS_ERROR = "node.upload_exists"

#: 暂存/目标端临时文件名前后缀：只清带这两个标记的文件（约束 7）
_TEMP_PREFIX = ".dfc-upload-"
_TEMP_SUFFIX = ".part"

MAX_PATH_BYTES = 1024
MAX_SEGMENT_BYTES = 255

#: Windows 上不能做文件名的设备名（带扩展名也算，例如 `CON.txt`）
_RESERVED_DEVICE_NAMES = frozenset(
    {"con", "prn", "aux", "nul"}
    | {f"com{index}" for index in range(1, 10)}
    | {f"lpt{index}" for index in range(1, 10)}
)

#: 任何 OS 上都不该出现在相对路径里的字符：`:` 会拼出盘符/流名，其余是 Windows 保留字符
_FORBIDDEN_PATH_CHARS = frozenset('<>:"|?*\\')

_WINDOWS_ABSOLUTE = re.compile(r"^[A-Za-z]:[\\/]")


class UploadPolicyError(RuntimeError):
    """部署期配置缺失或非法：受理期 fail closed（不降级、不给无上限默认）。"""


class UploadExistsError(RuntimeError):
    """目标机上同名文件已存在：禁止覆盖（约束 4）。"""


# --------------------------------------------------------------------------- #
# 路径校验（纯函数，全部无 I/O）
# --------------------------------------------------------------------------- #
def _safe_relative(path: Any) -> str:
    """把上传目标归一成「只含 `/` 的相对路径」，不合格一律 400。

    拒绝清单（约束 2）：非字符串 / 空 / 控制字符 / 绝对路径 / 盘符或流名 / UNC（反斜杠）
    / `~` 开头 / 空段 / `.` / `..` / 段首尾空白 / 段尾 `.` / Windows 保留字符 /
    设备名（`CON`、`NUL`、`COM1`… 含带扩展名的 `CON.txt`）/ 段或整串超长。
    """
    if not isinstance(path, str):
        raise errors.bad_param("path", "上传目标必须是相对路径字符串")
    text = path.strip()
    if not text:
        raise errors.bad_param("path", "上传目标不能为空")
    if len(text.encode("utf-8")) > MAX_PATH_BYTES:
        raise errors.bad_param("path", f"上传目标过长（上限 {MAX_PATH_BYTES} 字节），请改用更短的目录名")
    for character in text:
        if ord(character) < 0x20 or ord(character) == 0x7F:
            raise errors.bad_param("path", "上传目标里不能有控制字符或换行")
    if text.startswith("/"):
        raise errors.bad_param("path", "上传目标只能是相对路径，不能以 / 开头（服务端按节点预配置的上传根定位）")
    if text.startswith("~"):
        raise errors.bad_param("path", "上传目标不能用 ~ 开头（家目录由服务端决定，不能由上传指定）")
    if "\\" in text:
        raise errors.bad_param("path", "上传目标的路径分隔符必须用 /（反斜杠会被目标机当成另一套分隔符）")
    if ":" in text:
        raise errors.bad_param("path", "上传目标里不能有盘符或流名（:）")

    for segment in text.split("/"):
        if segment in ("", ".", ".."):
            raise errors.bad_param("path", "上传目标里不能有空路径段、. 或 ..")
        if segment != segment.strip():
            raise errors.bad_param("path", "上传目标的每段首尾都不能有空白")
        if segment.endswith("."):
            raise errors.bad_param("path", "上传目标的路径段不能以 . 结尾（目标机会吞掉）")
        forbidden = sorted(set(segment) & _FORBIDDEN_PATH_CHARS)
        if forbidden:
            raise errors.bad_param("path", f"上传目标里不能有 {' '.join(forbidden)} 这些字符")
        if segment.split(".")[0].lower() in _RESERVED_DEVICE_NAMES:
            raise errors.bad_param("path", f"上传目标的路径段 {segment} 是目标机保留的设备名")
        if len(segment.encode("utf-8")) > MAX_SEGMENT_BYTES:
            raise errors.bad_param("path", f"上传目标的单段过长（上限 {MAX_SEGMENT_BYTES} 字节）")
    return "/".join(text.split("/"))


def _path_parts(path: Any, *, windows: bool) -> tuple[str, ...]:
    """路径归一成段元组，用于比较「谁在谁下面」（`/a/b/` 与 `/a//b` 等价）。"""
    text = str(path or "").strip().replace("\\", "/")
    while len(text) > 1 and text.endswith("/"):
        text = text[:-1]
    if windows:
        text = text.lower()
    return tuple(part for part in text.split("/") if part)


def _is_absolute(path: Any, *, windows: bool) -> bool:
    text = str(path or "").strip()
    if not text:
        return False
    if windows:
        return bool(_WINDOWS_ABSOLUTE.match(text))
    return text.startswith("/") and not text.startswith("//")


def _is_same_or_ancestor(outer: str, inner: str, *, windows: bool) -> bool:
    outside = _path_parts(outer, windows=windows)
    inside = _path_parts(inner, windows=windows)
    if not outside or len(outside) > len(inside):
        return False
    return inside[: len(outside)] == outside


def _assert_contained(
    root: str, target: str, *, windows: bool = False, allow_equal: bool = False
) -> str:
    """`target` 必须落在 `root` 之下（约束 3）；默认要求严格更深，`allow_equal=True` 允许相等。

    比较的是**目标机自己解析出来的 realpath**，所以「上传目录里有个符号链接指向 /etc」
    这类逃逸会在这里被拦下：解析后已经不在根内。

    目录本身允许等于根（顶层文件 `path="a.bin"` 的落点目录就是根）；**文件**落点仍严格
    更深，因此 `allow_equal` 只应传给目录检查。
    """
    outer = _path_parts(root, windows=windows)
    inner = _path_parts(target, windows=windows)
    if not outer:
        raise UploadPolicyError("上传根为空，无法确认文件落点，因此不写")
    if inner[: len(outer)] != outer or len(inner) < len(outer) or (
        len(inner) == len(outer) and not allow_equal
    ):
        raise errors.bad_param(
            "path",
            f"目标路径在目标机上解析为 {target}，不在预配置的上传根 {root} 之内"
            "（可能是符号链接或挂载把它指到了别处），因此不写",
        )
    return target


def _ancestor_levels(root: str, target: str, *, windows: bool = False) -> list[str]:
    """`root` → `target` 的逐级**字面**前缀（含根、含目标本身）。

    只按段做字面拼接、不解析任何一层：解析留给 `_assert_levels_contained` 的
    `resolve` / `is_link` 回调逐层单独做，这样「第 2 层是符号链接、指到根外」
    能定位到具体哪一层，而不是只剩一句总判词。
    """
    outer = _path_parts(root, windows=windows)
    inner = _path_parts(target, windows=windows)
    if not outer or len(inner) < len(outer) or inner[: len(outer)] != outer:
        return []
    # 分隔符保持 target 自身风格：远端 Windows 路径常写 `C:/up/a`，本机 os.path 出的是反斜杠。
    separator = "\\" if (windows and "\\" in str(target)) else "/"
    current = str(root).rstrip("\\/") or str(root)
    levels = [str(root)]
    for part in inner[len(outer) :]:
        current = f"{current}{separator}{part}"
        levels.append(current)
    return levels


def _assert_levels_contained(
    root: str,
    target: str,
    *,
    windows: bool = False,
    exists: Callable[[str], bool],
    is_link: Callable[[str], bool],
    resolve: Callable[[str], str],
) -> str:
    """创建任何一层**之前**的逐级 nofollow 复核（§5.3-17），返回最深既有祖先。

    为什么不能只在创建之后 `realpath` 判一次：`mkdir -p` / `makedirs` 会顺着已存在的
    符号链接、reparse point、junction 把后面几层在**根外**建出来；等 `realpath` 判它
    越界时，目标机上已经多了一串目录（写盘已经发生，再拒为时已晚）。所以顺序必须是
    「先逐级看、再创建」：

    1. 根必须存在——不存在就无从确认落点，直接拒；
    2. 从根往下逐级看：不存在的层级就停（后面由创建方补），存在的层级若本身就是链接，
       就地解析一次并要求解析结果仍在根内；
    3. 收口再核「最深既有祖先」的解析结果仍在根内（挡住 reparse / mount 这类
       不是符号链接、但解析后换了地方的情形）。
    """
    levels = _ancestor_levels(root, target, windows=windows)
    if not levels:
        raise errors.bad_param(
            "path",
            f"目标路径 {target} 不在预配置的上传根 {root} 之内，因此不写",
        )
    if not exists(str(root)):
        raise errors.bad_param(
            "path",
            f"上传根 {root} 在目标机上不存在，无法确认落点，因此不写",
        )
    real_root = resolve(str(root))
    deepest = str(root)
    for level in levels[1:]:
        if not exists(level):
            break
        deepest = level
        if is_link(level):
            escaped = resolve(level)
            _assert_contained(real_root, escaped, windows=windows, allow_equal=True)
    _assert_contained(real_root, resolve(deepest), windows=windows, allow_equal=True)
    return deepest


def _assert_local_levels_contained(root: str, target: str, *, windows: bool = False) -> str:
    """本机版本：`os.path.lexists` / `os.path.islink` / `os.path.realpath`。"""
    return _assert_levels_contained(
        root,
        target,
        windows=windows,
        exists=os.path.lexists,
        is_link=os.path.islink,
        resolve=os.path.realpath,
    )


# --------------------------------------------------------------------------- #
# 部署期策略（上传根 / 预算 / 暂存目录）
# --------------------------------------------------------------------------- #
def _load_json_env(name: str) -> Any | None:
    raw = config.deploy_env(name)
    if raw is None or not raw.strip():
        return None
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise UploadPolicyError(f"部署配置 {name} 不是合法 JSON：{exc}") from exc


def upload_roots(node_row: dict[str, Any]) -> tuple[str, ...]:
    """取该节点被允许写入的上传根（绝对路径），并挡住与安装目录重叠的配置。"""
    node_id = str(node_row.get("id") or "")
    windows = str(node_row.get("os") or "").strip().lower() == "windows"
    data = _load_json_env(UPLOAD_ROOTS_ENV)
    if data is None:
        raise UploadPolicyError(
            "控制面还没有配置节点上传根（DFC_NODE_UPLOAD_ROOTS），无法确认文件该落到哪个独立目录，"
            "因此本次上传被拒绝；请让管理员按《部署与运维》补齐该清单并重启该角色后再试"
        )
    if not isinstance(data, dict):
        raise UploadPolicyError(f"部署配置 {UPLOAD_ROOTS_ENV} 必须是 JSON 对象（键为节点 ID，值为绝对路径数组）")
    raw = data.get(node_id)
    if raw is None:
        raise UploadPolicyError(
            f"控制面还没有为节点 {node_id} 预配置上传根（{UPLOAD_ROOTS_ENV}[{node_id}]），因此本次上传被拒绝"
        )
    if not isinstance(raw, list) or not raw:
        raise UploadPolicyError(f"节点 {node_id} 的上传根清单为空或不是数组，因此本次上传被拒绝")

    roots: list[str] = []
    seen: set[tuple[str, ...]] = set()
    install_dir = str(node_row.get("install_dir") or "").strip()
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise UploadPolicyError(f"节点 {node_id} 的上传根清单里有空值或非字符串，因此本次上传被拒绝")
        text = item.strip()
        if not _is_absolute(text, windows=windows):
            raise UploadPolicyError(f"节点 {node_id} 的上传根 {text} 不是目标机上的绝对路径")
        if len(_path_parts(text, windows=windows)) < 2:
            raise UploadPolicyError(f"节点 {node_id} 的上传根 {text} 太靠上（不允许直接挂在根下）")
        if install_dir and (
            _is_same_or_ancestor(text, install_dir, windows=windows)
            or _is_same_or_ancestor(install_dir, text, windows=windows)
        ):
            raise UploadPolicyError(
                f"节点 {node_id} 的上传根 {text} 与安装目录 {install_dir} 重叠；"
                "上传根必须是独立目录（不复用安装目录、资源目录或数据目录）"
            )
        key = _path_parts(text, windows=windows)
        if key in seen:
            continue
        seen.add(key)
        roots.append(text)
    return tuple(roots)


@dataclass(frozen=True)
class UploadBudget:
    """一次上传的硬预算：全部来自部署期配置，没有隐式默认值。"""

    max_bytes: int
    max_concurrent: int
    timeout_seconds: float
    #: 全局暂存字节预算（必填）：本地上与目标端 copies 合计，投送期间两份同时计费
    max_staging_bytes: int


def _budget_int(name: str) -> int:
    """读一个整数预算键，并按 `UPLOAD_BUDGET_RANGES` 的闭区间校验。

    设计给的是双端闭区间（《部署与运维》§3.1 `:155-157`，如 1..8388608），
    所以下界和上界都判；超出任一端即 `UploadPolicyError`，由调用方转成
    `common.not_ready`（503），与「控制面还没配好」同一类失败，不新造错误码。
    """
    low, high = UPLOAD_BUDGET_RANGES[name]
    raw = config.deploy_env(name)
    if raw is None or not raw.strip():
        raise UploadPolicyError(
            f"控制面还没有配置 {name}，上传预算必须有界，因此本次上传被拒绝；"
            "请让管理员按《部署与运维》补齐后重启该角色"
        )
    try:
        value = int(raw.strip())
    except ValueError:
        raise UploadPolicyError(f"部署配置 {name} 必须是整数（收到 {raw!r}）") from None
    if not low <= value <= high:
        raise UploadPolicyError(
            f"部署配置 {name} 必须在 {low}..{high} 之间（收到 {value}）；"
            "越界不接受就近夹取，请按《部署与运维》§3.1 改成该区间内的值后重启该角色"
        )
    return value


def upload_budget() -> UploadBudget:
    """四个上传预算键：逐键闭区间 + `staging ≥ max_bytes` 交叉校验。

    交叉校验来自设计同一张表（`:156`「1048576..268435456 bytes，且 ≥MAX_BYTES」）：
    全局暂存装不下一个满额文件时，正常大小的上传必然永远卡在暂存额度上，
    那是配置错误而不是运行期背压，因此在受理期就拒绝。
    """
    raw_timeout = config.deploy_env(UPLOAD_TIMEOUT_ENV)
    if raw_timeout is None or not raw_timeout.strip():
        raise UploadPolicyError(
            f"控制面还没有配置 {UPLOAD_TIMEOUT_ENV}，上传时限必须有界，因此本次上传被拒绝；"
            "请让管理员按《部署与运维》补齐后重启该角色"
        )
    try:
        timeout = float(raw_timeout.strip())
    except ValueError:
        raise UploadPolicyError(f"部署配置 {UPLOAD_TIMEOUT_ENV} 必须是数字（收到 {raw_timeout!r}）") from None
    low_timeout, high_timeout = UPLOAD_TIMEOUT_RANGE
    if not math.isfinite(timeout) or not low_timeout <= timeout <= high_timeout:
        raise UploadPolicyError(
            f"部署配置 {UPLOAD_TIMEOUT_ENV} 必须在 {low_timeout:g}..{high_timeout:g} 秒之间"
            f"（收到 {raw_timeout!r}）；越界不接受就近夹取，请按《部署与运维》§3.1 改正后重启该角色"
        )
    budget = UploadBudget(
        max_bytes=_budget_int(UPLOAD_MAX_BYTES_ENV),
        max_concurrent=_budget_int(UPLOAD_MAX_CONCURRENT_ENV),
        timeout_seconds=timeout,
        max_staging_bytes=_budget_int(UPLOAD_MAX_STAGING_BYTES_ENV),
    )
    if budget.max_staging_bytes < budget.max_bytes:
        raise UploadPolicyError(
            f"部署配置 {UPLOAD_MAX_STAGING_BYTES_ENV}（{budget.max_staging_bytes}）必须不小于 "
            f"{UPLOAD_MAX_BYTES_ENV}（{budget.max_bytes}）：全局暂存额度装不下一个满额文件，"
            "正常上传会永远卡在暂存预算上；请按《部署与运维》§3.1 调整后重启该角色"
        )
    return budget


def staging_dir() -> Path:
    """控制面暂存目录：必须是部署提供的专用绝对路径，缺失/不存在即拒绝。

    fail closed：不再回落到系统临时目录、也不在启动/上传路径静默 `mkdir`；
    专用目录及其配额由部署与 `dfc-node` 启动门禁（`dfc/cli/preflight.py`）负责。
    """
    raw = (config.deploy_env(UPLOAD_STAGING_ENV) or "").strip()
    if not raw:
        raise UploadPolicyError(
            f"未配置 {UPLOAD_STAGING_ENV}：上传暂存必须是专用目录，拒绝回落到系统临时目录"
        )
    base = Path(raw).expanduser()
    if not base.is_absolute():
        raise UploadPolicyError(f"部署配置 {UPLOAD_STAGING_ENV} 必须是绝对路径（收到 {raw!r}）")
    if not base.is_dir():
        raise UploadPolicyError(f"上传暂存目录不存在或不是目录：{base}（请先由部署创建）")
    return base


_LIMITERS: dict[tuple[int, int], asyncio.Semaphore] = {}


def _limiter(capacity: int) -> asyncio.Semaphore:
    """同一事件循环内共享一个信号量：并发上限是部署期承诺，不是每次请求自算。"""
    key = (id(asyncio.get_running_loop()), capacity)
    limiter = _LIMITERS.get(key)
    if limiter is None:
        limiter = asyncio.Semaphore(capacity)
        _LIMITERS[key] = limiter
    return limiter


# --------------------------------------------------------------------------- #
# 传输层（SFTP）：只有「解析真实路径 / 建目录 / 传临时文件 / 原子落位 / 删除」
# --------------------------------------------------------------------------- #
class UploadTransport(Protocol):
    """上传用的最小传输面；测试注入替身即可覆盖服务侧全部不变量。"""

    @property
    def windows(self) -> bool:  # pragma: no cover - 协议定义
        ...

    async def realpath(self, path: str) -> str:  # pragma: no cover - 协议定义
        ...

    async def ensure_dir(self, path: str) -> None:  # pragma: no cover - 协议定义
        ...

    async def put_file(self, target: str, source: Path) -> None:  # pragma: no cover - 协议定义
        ...

    async def commit_no_replace(self, temp: str, target: str) -> None:  # pragma: no cover - 协议定义
        ...

    async def remove(self, path: str) -> None:  # pragma: no cover - 协议定义
        ...

    async def close(self) -> None:  # pragma: no cover - 协议定义
        ...


_LINK_COMMAND_LINUX = "ln -T -- {temp} {target}"
_LINK_COMMAND_WINDOWS = 'cmd /c mklink /H "{target}" "{temp}"'


def _commit_command(temp: str, target: str, *, windows: bool) -> str:
    if windows:
        return _LINK_COMMAND_WINDOWS.format(temp=temp, target=target)
    return _LINK_COMMAND_LINUX.format(temp=shlex.quote(temp), target=shlex.quote(target))


# --------------------------------------------------------------------------- #
# 落盘通道判定（D-234 / 接口契约 §9.13.3「提交原子性」）
#
# 设计只允许两种原子 no-replace 提交：本机同卷硬链接（`os.link`），或「临时文件 +
# 经验证同文件系统的硬链接」。因此「用哪条通道」必须是可判定、可审计的单一真源，
# 不能由调用点各自猜一个 `windows=` 布尔值——猜错就会给 Windows 目标发 `ln -T`，
# 或者把「能力不可证」当成「可以退化成复制/可覆盖 rename」。
# --------------------------------------------------------------------------- #
#: 目标就是本机：同卷 `os.link` 零拷贝，跨卷由 `local_landing` 回退「同目录 O_EXCL 复制 + 硬链接发布」
CHANNEL_LOCAL_HARDLINK = "local_hardlink"
#: 远端目标：SFTP 传临时文件后 `ln` / `mklink /H` 原子 no-replace 落位
CHANNEL_SFTP_COMMIT = "sftp_commit"

#: 目标端「已存在」的判据（`ln` / `mklink /H` 在 EEXIST 时都报这里面的词）
_COMMIT_EXISTS_TOKENS = ("already exists", "file exists", "exists")
#: 目标端「不支持硬链接」的判据：跨卷 / 非 NTFS / 无权限 / 平台不支持。
#: 命中它只能**拒绝**（`common.not_ready`），不得回退可覆盖 rename 或复制。
_COMMIT_UNSUPPORTED_TOKENS = (
    "cross-device",
    "invalid cross-device link",
    "exdev",
    "not supported",
    "does not support",
    "operation not permitted",
    "permission denied",
    "access is denied",
    "requires",
    "ntfs",
    "不支持",
    "不允许",
    "拒绝访问",
)


def classify_commit_failure(detail: str) -> str:
    """把目标端落位失败分类成 `exists` / `unsupported` / `unknown`。

    `unknown` 只用于「输出里没有可判定线索」（例如 `mklink /H` 的
    `The system cannot find the file specified.`），调用点仍按失败关闭处理。
    """
    text = (detail or "").strip().lower()
    if not text:
        return "unknown"
    if any(token in text for token in _COMMIT_EXISTS_TOKENS):
        return "exists"
    if any(token in text for token in _COMMIT_UNSUPPORTED_TOKENS):
        return "unsupported"
    return "unknown"


@dataclass(frozen=True)
class LandingPlan:
    """落盘通道判定结果：通道 + 该通道上的原子落位命令口径。"""

    channel: str
    windows: bool

    def commit_command(self, temp: str, target: str) -> str:
        """远端落位命令；本机硬链接通道不走 shell（返回空串）。"""
        if self.channel == CHANNEL_LOCAL_HARDLINK:
            return ""
        return _commit_command(temp, target, windows=self.windows)


_SUPPORTED_TARGET_OS = ("linux", "windows")


def plan_landing(node_row: Any) -> LandingPlan:
    """判定节点文件落盘通道；判定不了就拒绝，不选一个「多半对」的通道。

    判定顺序与理由（接口契约 §9.13.3、架构设计 `:1547`「经已验证 SFTP 写入独立预置
    上传根，不覆盖」）：

    1. 目标 OS 不是 linux/windows —— 无法决定发 `ln -T` 还是 `mklink /H`，硬链接
       能力不可证 ⇒ `common.not_ready`，**不提交**（此前默认 `windows=False` 会给
       Windows 目标发 `ln`，那是静默降级）；
    2. 目标就是本机（同平台 + 回环地址） —— 同卷 `os.link` 零拷贝，跨卷由
       `local_landing.place_local_file` 回退「同目录 O_EXCL 复制 + 硬链接发布」，
       目标已存在时抛 `FileExistsError`，不覆盖；
    3. 其余 —— SFTP 通道，落位用硬链接 no-replace，目标端不支持硬链接则拒绝。
    """
    os_name = str(node_row.get("os") or "").strip().lower()
    if os_name not in _SUPPORTED_TARGET_OS:
        raise errors.ApiError(
            "common.not_ready",
            f"节点 {node_row.get('id') or node_row.get('node_id') or '?'} 的目标操作系统"
            f"（{os_name or '未登记'}）不在支持集合内，无法确定原子落位命令（ln / mklink /H），"
            "按设计本次上传不提交；请先在节点登记里补齐 os",
        )
    windows = os_name == "windows"
    if _is_local_node(node_row):
        return LandingPlan(channel=CHANNEL_LOCAL_HARDLINK, windows=windows)
    return LandingPlan(channel=CHANNEL_SFTP_COMMIT, windows=windows)


class SftpUploadTransport:
    """`asyncssh` 上的实现：字节走 SFTP，原子落位走 `ln` / `mklink /H`。

    为什么要多跑一条命令：SFTP v3 的 `rename` 带**覆盖**语义，拿它做不了「不覆盖」。
    硬链接在两端都是原子的 `EEXIST`：目标已存在时 `ln` 直接失败，原文件一个字节不动，
    成功后再删掉临时名（链接数 2 → 1）。
    """

    def __init__(self, connection: Any, sftp: Any, *, windows: bool) -> None:
        self._connection = connection
        self._sftp = sftp
        self._windows = windows

    @property
    def windows(self) -> bool:
        return self._windows

    async def realpath(self, path: str) -> str:
        return str(await self._sftp.realpath(path))

    async def ensure_dir(self, path: str) -> None:
        try:
            await self._sftp.makedirs(path, exist_ok=True)
        except Exception as exc:  # noqa: BLE001 - 传输层异常统一转 503，不泄露内部栈
            raise errors.ApiError(
                "common.not_ready",
                f"目标机上无法创建上传目录（{type(exc).__name__}），本次上传已中止",
            ) from exc

    async def lstat(self, path: str) -> dict[str, Any] | None:
        """逐级 nofollow 复核用：`{"is_link": bool}`；`None` = 目标机上没有该层。

        `realpath` 会把整条路径解析成最终落点，「这一层本身是不是链接」这个事实就丢了，
        而判定必须在 `makedirs` 之前做——`makedirs` 会顺着已存在的链接建出后续层级。
        """
        try:
            info = await self._sftp.lstat(path)
        except AttributeError:
            # 精简替身没有 lstat：链接事实按未知处理，后续 realpath 复核兜底。
            return {"is_link": False}
        except Exception as exc:  # noqa: BLE001
            if type(exc).__name__ in {"SFTPNoSuchFile", "SFTPNoSuchFileError", "FileNotFoundError"}:
                return None
            raise errors.ApiError(
                "common.not_ready",
                f"目标机无法确认路径层级（{path}：{type(exc).__name__}），本次上传已中止",
            ) from exc
        attrs = getattr(info, "attrs", info)
        mode = getattr(attrs, "permissions", 0)
        try:
            mode_value = int(mode)
        except (TypeError, ValueError):
            mode_value = 0
        return {"is_link": stat.S_ISLNK(mode_value)}

    async def put_file(self, target: str, source: Path) -> None:
        try:
            async with self._sftp.open(target, "wb") as remote:
                with source.open("rb") as local:
                    while True:
                        chunk = local.read(1024 * 1024)
                        if not chunk:
                            break
                        await remote.write(chunk)
        except UploadExistsError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise errors.ApiError(
                "common.not_ready",
                f"上传传输中断（{type(exc).__name__}），目标机上只留下临时文件，本次上传未生效",
            ) from exc

    async def commit_no_replace(self, temp: str, target: str) -> None:
        result = await self._connection.run(_commit_command(temp, target, windows=self._windows), check=False)
        if result.exit_status == 0:
            await self.remove(temp)
            return
        detail = (result.stderr or "").strip()
        verdict = classify_commit_failure(detail)
        if verdict == "exists":
            raise UploadExistsError(detail)
        if verdict == "unsupported":
            # 目标端拒绝硬链接 = 同文件系统 / 硬链接能力无法证明：按设计不提交，
            # 也不退化成本地复制或可覆盖 rename（那会破坏「不覆盖」的原子性）。
            raise errors.ApiError(
                "common.not_ready",
                f"目标机拒绝硬链接落位（{detail or result.exit_status}）："
                "无法证明临时文件与目标是同一文件系统，按设计本次上传不提交，"
                "也不退化成可覆盖 rename 或复制",
            )
        raise errors.ApiError(
            "common.not_ready",
            f"目标机上无法原子落位上传文件（{detail or result.exit_status}），本次上传未生效",
        )

    async def remove(self, path: str) -> None:
        try:
            await self._sftp.remove(path)
        except Exception:  # noqa: BLE001 - 清理失败不影响结论，残留由运维按前缀清理
            return

    async def close(self) -> None:
        try:
            self._connection.close()
        except Exception:  # noqa: BLE001
            return


def _known_hosts() -> str | None:
    """当前部署配置的 host key 校验文件；未配置返回 `None`（由传输层 fail closed）。

    键名与取值都在 `dfc/config.py`（D-234），本模块不再自己摸 `os.environ`——否则
    「同一个键在几处各读一遍」迟早出现一处读到、一处读不到。
    """
    return config.known_hosts_path()


async def open_sftp_transport(
    target: dict[str, Any],
    *,
    username: str,
    password: str,
    known_hosts: str | None = None,
    timeout: float = 30.0,
    windows: bool = False,
) -> UploadTransport:
    """打开 SFTP 连接；缺 known_hosts 或缺 asyncssh 都 fail closed（不降级）。"""
    if not known_hosts:
        raise errors.ApiError(
            "common.not_ready",
            f"控制面没有配置 host key 校验文件（部署期键 {KNOWN_HOSTS_ENV} 未设置），"
            "无法校验目标 host key（不接受首次连接自动信任），因此不投送文件",
        )
    try:
        import asyncssh  # 延迟导入：本机可以不装，缺库时上面已经按失败关闭处理
    except ImportError:
        raise errors.ApiError(
            "common.not_ready",
            "控制面没有安装 SFTP 传输库（asyncssh），无法把文件投送到目标机；请联系维护人员",
        ) from None
    connection = await asyncssh.connect(
        str(target.get("address") or ""),
        port=int(target.get("port") or 22),
        username=username,
        password=password,
        known_hosts=known_hosts,
        connect_timeout=timeout,
    )
    sftp = await connection.start_sftp_client()
    return SftpUploadTransport(connection, sftp, windows=windows)


# --------------------------------------------------------------------------- #
# 服务入口
# --------------------------------------------------------------------------- #
def _join(root: str, tail: str, *, windows: bool) -> str:
    separator = "\\" if windows else "/"
    base = root.rstrip("\\/") or root
    suffix = tail.replace("/", separator)
    return f"{base}{separator}{suffix}"


def _remote_dir(root: str, relative: str, *, windows: bool) -> str:
    parents = relative.split("/")[:-1]
    if not parents:
        return root
    return _join(root, "/".join(parents), windows=windows)


async def _precheck_remote_levels(
    transport: Any, root: str, target: str, *, windows: bool = False
) -> str:
    """目标机版本：先逐级 `lstat`（nofollow）+ `realpath`，全部发生在 `ensure_dir` 之前。

    传输层若没有 `lstat`（老替身/精简实现），链接事实退化为「未知」而不再阻断，
    但随后 `ensure_dir` 之后的两次 `realpath` 复核仍然生效——那是最终防线；真实
    `asyncssh.SFTPClient` 有 `lstat`，生产路径走的是完整的逐级 nofollow。
    """
    levels = _ancestor_levels(root, target, windows=windows)
    if not levels:
        raise errors.bad_param(
            "path",
            f"目标路径 {target} 不在预配置的上传根 {root} 之内，因此不写",
        )
    probe = getattr(transport, "lstat", None)
    seen: dict[str, dict[str, Any] | None] = {}
    for level in levels:
        if probe is None:
            try:
                await transport.realpath(level)
            except Exception:  # noqa: BLE001 - 该层尚不存在（realpath 对缺失路径报错）
                seen[level] = None
                break
            seen[level] = {"is_link": False}
            continue
        entry = await probe(level)
        seen[level] = entry
        if entry is None:
            break
    if seen.get(levels[0]) is None:
        raise errors.bad_param(
            "path",
            f"上传根 {root} 在目标机上不存在或不可确认，无法确认落点，因此不写",
        )
    resolved: dict[str, str] = {}
    for level, entry in seen.items():
        if entry is not None:
            resolved[level] = await transport.realpath(level)
    return _assert_levels_contained(
        root,
        target,
        windows=windows,
        exists=lambda path: seen.get(path) is not None,
        is_link=lambda path: bool((seen.get(path) or {}).get("is_link")),
        resolve=lambda path: resolved.get(path, path),
    )




def _stage(payload: bytes) -> tuple[Path, str]:
    """把字节落到控制面暂存目录：文件名随机、权限 0600，返回路径与 sha256。"""
    directory = staging_dir()
    path = directory / f"{_TEMP_PREFIX}{uuid.uuid4().hex}{_TEMP_SUFFIX}"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(payload)
    return path, hashlib.sha256(payload).hexdigest()


def _discard(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        return


def _actor_fields(user: dict[str, Any] | None) -> tuple[str, str, str, str | None]:
    actor = user or {}
    account = str(actor.get("account") or "")
    name = str(actor.get("name") or account)
    role = str(actor.get("role") or "normal")
    user_id = actor.get("id")
    return account, name, role, str(user_id) if user_id else None


async def _audit(
    db: Any,
    user: dict[str, Any] | None,
    *,
    node_id: str,
    relative: str,
    size: int,
    digest: str,
    result: str,
    ip: str | None = None,
    reason: str | None = None,
) -> None:
    """审计一行（约束 5）：只有路径、大小、sha256 与结果，不含内容、不含凭据。"""
    account, name, role, user_id = _actor_fields(user)
    summary = f"path={relative} size={size} sha256={digest}"
    if reason:
        summary = f"{summary} reason={reason}"
    await audit.record(
        db,
        account=account,
        name=name,
        role=role,
        action="上传节点文件",
        target=f"{node_id}:{relative}",
        result=result,
        ip=ip,
        user_id=user_id,
        target_kind="node",
        target_id=node_id,
        masked_summary=summary,
    )


# --------------------------------------------------------------------------- #
# 分阶段上传（契约 §9.13.3；表 `dfc_node_upload` 见迁移 0091）
#
# 为什么分阶段：契约把「收到字节」和「投送到目标机」拆成两段，两段各有自己的失败面。
# 创建/写正文/受理 三个阶段都在 API 进程内完成且有界（元数据落库 + 本地暂存），
# 只有 `deliver_upload` 会碰目标机，且它由 handler 用 `add_callback` 异步触发——
# 受理响应（202）之前绝不建 SFTP 连接。
# --------------------------------------------------------------------------- #
# `DFC_NODE_UPLOAD_MAX_STAGING_BYTES` 与其它部署期键一样只在文件头定义一处。

#: 状态闭集（契约 §9.13.3）：receiving → ready → committed/failed/unknown
STATE_RECEIVING = "receiving"
STATE_READY = "ready"
STATE_COMMITTED = "committed"
STATE_FAILED = "failed"
STATE_UNKNOWN = "unknown"

#: 仍占用暂存/并发额度的状态：未隔离的 unknown 也算（不许自动重发、不许悄悄回收额度）
ACTIVE_STATES = (STATE_RECEIVING, STATE_READY, STATE_UNKNOWN)

#: 同一 upload 已受理过提交（submission intent）时的冲突码：借通用幂等冲突，不新造码
CONFLICT_ERROR = "idempotency.conflict"

#: submission intent 的唯一持久事实：`dfc_audit` 里一条 kind=node_upload_intent 的审计行。
#: 表结构按设计原文建（无 intent 列），审计本身又是「必须先持久确认」的那份证据，
#: 因此用它承载 intent 而不是给设计 DDL 加列。
INTENT_KIND = "node_upload_intent"
UPLOAD_ACTION = "上传节点文件"

_UPLOAD_COLUMNS = (
    "id, node_id, created_by, relative_path, size_bytes, sha256, state, "
    "created_at, updated_at, completed_at, result_code"
)
_UPLOAD_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class UploadNotFound(LookupError):
    """没有这条上传（或不属于该节点/该账号）：一律按统一 404 处理。"""


async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    """`Database` 与事务连接都能用：前者有 `fetch_one`，后者只有 `execute`。"""
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return await handle.fetch_all(sql, params)
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


async def _fetch_value(handle: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    row = await _fetch_one(handle, sql, params)
    if row is None:
        return None
    return next(iter(row.values()))


def _validate_upload_id(upload_id: Any) -> str:
    text = upload_id.strip() if isinstance(upload_id, str) else ""
    if not text or not _UPLOAD_ID_RE.match(text):
        # 形态不对和「查不到」对外表现一致：不给出猜标识的空间
        raise ApiError("node.not_found", "没有这条上传记录，请核对上传标识")
    return text


def staging_path(upload_id: str) -> Path:
    """控制面暂存文件路径：名字由 upload_id 定死，跨请求可定位（不额外加表列）。"""
    text = _validate_upload_id(upload_id)
    return staging_dir() / f"{_TEMP_PREFIX}{text}{_TEMP_SUFFIX}"


def _write_staged(path: Path, payload: bytes) -> str:
    """把字节写进暂存并 fsync（持久确认）；返回 sha256。已存在即冲突，绝不续写。"""
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    digest = hashlib.sha256()
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        digest.update(payload)
    except BaseException:
        _discard(path)
        raise
    return digest.hexdigest()


def _file_digest(path: Path) -> tuple[int, str] | None:
    """流式算暂存文件的 (字节数, sha256)；读不到返回 None（不抛，交给调用方定性）。"""
    digest = hashlib.sha256()
    total = 0
    try:
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                digest.update(chunk)
    except OSError:
        return None
    return total, digest.hexdigest()


def _item(row: dict[str, Any]) -> dict[str, Any]:
    """对外的上传视图：不返回内容、凭据、物理根或临时路径。"""
    completed = row.get("completed_at")
    return {
        "upload_id": str(row.get("id") or ""),
        "node_id": str(row.get("node_id") or ""),
        "path": str(row.get("relative_path") or ""),
        "size_bytes": int(row.get("size_bytes") or 0),
        "sha256": str(row.get("sha256") or ""),
        "state": str(row.get("state") or ""),
        "created_at": timeutil.fmt(row.get("created_at")),
        "completed_at": timeutil.fmt(completed) if completed is not None else None,
        "result_code": row.get("result_code"),
    }


def _require_owner(row: dict[str, Any], user: dict[str, Any] | None) -> None:
    """只有创建者能写正文/提交；别人的上传连「存在」都不该被确认（统一 404）。"""
    actor = user or {}
    owner = str(row.get("created_by") or "")
    if not owner or str(actor.get("id") or "") != owner:
        raise UploadNotFound("not the owner")


async def _load_row(
    handle: Any, node_id: str, upload_id: str, *, for_update: bool = False
) -> dict[str, Any]:
    suffix = " FOR UPDATE" if for_update else ""
    row = await _fetch_one(
        handle,
        f"SELECT {_UPLOAD_COLUMNS} FROM dfc_node_upload WHERE node_id = %s AND id = %s{suffix}",
        (node_id, upload_id),
    )
    if row is None:
        raise UploadNotFound("missing")
    return row


def _not_found() -> ApiError:
    return ApiError("node.not_found", "没有这条上传记录，请核对节点与上传标识")


async def _audit_state(
    db: Any,
    user: dict[str, Any] | None,
    *,
    node_id: str,
    item: dict[str, Any],
    result: str = audit.RESULT_OK,
    reason: str | None = None,
    extra: dict[str, Any] | None = None,
) -> None:
    """上传元数据审计：路径 / 大小 / sha256 / 状态 / 结果，绝不含文件内容。"""
    account, name, role, user_id = _actor_fields(user)
    summary = (
        f"path={item.get('path')} size={item.get('size_bytes')} "
        f"sha256={item.get('sha256')} state={item.get('state')}"
    )
    if reason:
        summary = f"{summary} reason={reason}"
    change: dict[str, Any] = {
        "kind": "node_upload_state",
        "upload_id": str(item.get("upload_id") or ""),
        "state": str(item.get("state") or ""),
    }
    if extra:
        change.update(extra)
    await audit.record(
        db,
        account=account,
        name=name,
        role=role,
        action=UPLOAD_ACTION,
        target=f"{node_id}:{item.get('path')}",
        result=result,
        ip=None,
        user_id=user_id,
        target_kind="node",
        target_id=node_id,
        masked_summary=summary,
        change_summary=change,
    )


async def _find_intent(db: Any, upload_id: str) -> dict[str, Any] | None:
    """查这次上传是否已经受理过提交（唯一 submission intent）。"""
    return await _fetch_one(
        db,
        "SELECT change_summary->>'idempotency_key' AS intent_key, ts "
        "FROM dfc_audit WHERE action = %s AND change_summary->>'kind' = %s "
        "AND change_summary->>'upload_id' = %s ORDER BY ts, id LIMIT 1",
        (UPLOAD_ACTION, INTENT_KIND, upload_id),
    )


# --------------------------------------------------------------------------- #
# 1) 创建：只登记元数据并预留额度，尚无 SFTP
# --------------------------------------------------------------------------- #
async def create_upload(
    db: Any,
    node_id: str,
    *,
    user: dict[str, Any] | None,
    relative_path: Any,
    size_bytes: Any,
    sha256: Any,
    idempotency_key: str,
    ip: str | None = None,
) -> dict[str, Any]:
    """登记一次上传（`state=receiving`），预留单文件/全局暂存/并发额度。

    幂等：同 `(node_id, created_by, idempotency_key)` 且路径/大小/摘要一致 → 原样返回
    已登记的那一行；内容不一致 → 409 `idempotency.conflict`。
    """
    row = await node_service.load_alive_node(db, node_id)
    windows = str(row.get("os") or "").strip().lower() == "windows"
    try:
        roots = upload_roots(row)
        budget = upload_budget()
    except UploadPolicyError as exc:
        raise ApiError("common.not_ready", str(exc)) from exc

    relative = _safe_relative(relative_path)

    if isinstance(size_bytes, bool) or not isinstance(size_bytes, int):
        raise ApiError("common.bad_param", "字段 size_bytes 必须是整数（字节数）")
    if size_bytes < 0:
        raise ApiError("common.bad_param", "字段 size_bytes 不能是负数")
    if size_bytes > budget.max_bytes:
        raise ApiError(
            "common.request_too_large",
            f"单个文件上限 {budget.max_bytes} 字节，本次声明 {size_bytes} 字节，请拆分后再传",
        )
    digest = sha256.strip().lower() if isinstance(sha256, str) else ""
    if not _SHA256_RE.match(digest):
        raise ApiError("common.bad_param", "字段 sha256 必须是 64 位小写十六进制")

    account, name, role, user_id = _actor_fields(user)
    if not user_id:
        raise ApiError("auth.forbidden", "上传必须记在一个真实账号名下，请重新登录后再试")
    key = idempotency_key.strip()
    if not key:
        raise ApiError("common.bad_param", "上传登记必须带 Idempotency-Key")
    created_at = timeutil.utcnow()

    async with db.transaction() as conn:
        used = await _fetch_value(
            conn,
            "SELECT COALESCE(SUM(size_bytes), 0) FROM dfc_node_upload WHERE state = ANY(%s)",
            (list(ACTIVE_STATES),),
        )
        in_flight = await _fetch_value(
            conn,
            "SELECT count(*) FROM dfc_node_upload WHERE state = ANY(%s)",
            (list(ACTIVE_STATES),),
        )
        if int(used or 0) + size_bytes > budget.max_staging_bytes:
            raise ApiError(
                "common.request_too_large",
                f"控制面暂存预算已用 {int(used or 0)} / {budget.max_staging_bytes} 字节，"
                "再收这份文件就会超出上限；请等前面的上传完成或失败后再传",
            )
        if int(in_flight or 0) >= budget.max_concurrent:
            raise ApiError(
                "node.control_conflict",
                f"已有 {int(in_flight or 0)} 个上传在进行中（上限 {budget.max_concurrent}），"
                "请等它们完成后重试",
            )
        upload_id = uuid.uuid4().hex
        # 用 `ON CONFLICT DO NOTHING` 而不是捕获 UniqueViolation：psycopg 里一条语句
        # 报错后整个事务就废了（`InFailedSqlTransaction`），没法再查「原回执」。
        inserted = await _fetch_one(
            conn,
            f"INSERT INTO dfc_node_upload (id, node_id, created_by, relative_path, size_bytes, "
            f"sha256, state, idempotency_key, created_at, updated_at) "
            f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (node_id, created_by, idempotency_key) DO NOTHING "
            f"RETURNING {_UPLOAD_COLUMNS}",
            (
                upload_id,
                node_id,
                user_id,
                relative,
                size_bytes,
                digest,
                STATE_RECEIVING,
                key,
                created_at,
                created_at,
            ),
        )
        if inserted is None:
            existing = await _fetch_one(
                conn,
                f"SELECT {_UPLOAD_COLUMNS} FROM dfc_node_upload "
                "WHERE node_id = %s AND created_by = %s AND idempotency_key = %s",
                (node_id, user_id, key),
            )
            if existing is None:
                raise ApiError(
                    CONFLICT_ERROR,
                    "这条登记刚刚被别的请求消费掉了，请用新的 Idempotency-Key 重提",
                )
            same = (
                str(existing.get("relative_path")) == relative
                and int(existing.get("size_bytes") or 0) == size_bytes
                and str(existing.get("sha256")) == digest
            )
            if not same:
                raise ApiError(
                    CONFLICT_ERROR,
                    "同一个 Idempotency-Key 上次登记的路径/大小/摘要与这次不同，请用新的键重提",
                ) from None
            item = _item(existing)
            replay = True
        else:
            item = _item(inserted or {})
            replay = False

    if not replay:
        await _audit_state(db, user, node_id=node_id, item=item)
    _ = (windows, name, role, account, roots)  # 只用于上面的策略校验，正文阶段会再取
    return item


# --------------------------------------------------------------------------- #
# 2) 写正文：一次把声明的那么多字节写进暂存并持久确认，然后才算 ready
# --------------------------------------------------------------------------- #
async def receive_content(
    db: Any,
    node_id: str,
    upload_id: str,
    *,
    user: dict[str, Any] | None,
    payload: bytes,
    content_length: int | None,
    ip: str | None = None,
) -> dict[str, Any]:
    """接收一次也是唯一一次的正文（`receiving` → `ready`）；不连 SFTP。"""
    identifier = _validate_upload_id(upload_id)
    await node_service.load_alive_node(db, node_id)
    try:
        budget = upload_budget()
    except UploadPolicyError as exc:
        raise ApiError("common.not_ready", str(exc)) from exc

    if not isinstance(payload, bytes):
        raise ApiError("common.bad_param", "上传正文必须是原始字节流")
    if content_length is None:
        raise ApiError("common.bad_param", "上传正文必须带 Content-Length")
    if isinstance(content_length, bool) or not isinstance(content_length, int):
        raise ApiError("common.bad_param", "Content-Length 必须是整数")

    async with db.transaction() as conn:
        row = await _load_row(conn, node_id, identifier, for_update=True)
        try:
            _require_owner(row, user)
        except UploadNotFound:
            raise _not_found() from None
        state = str(row.get("state") or "")
        if state != STATE_RECEIVING:
            raise ApiError(
                CONFLICT_ERROR,
                f"这次上传已经不在接收状态（state={state}），正文只能写一次；请重新创建上传",
            )
        declared = int(row.get("size_bytes") or 0)
        if content_length != declared:
            raise ApiError(
                "common.bad_param",
                f"Content-Length {content_length} 与登记的 size_bytes {declared} 不一致，"
                "本次正文未接收",
            )
        received = len(payload)
        if received > budget.max_bytes:
            raise ApiError("common.request_too_large", f"正文超过单文件上限 {budget.max_bytes} 字节")
        if received != declared:
            raise ApiError(
                "common.bad_param",
                f"正文实际 {received} 字节，与登记的 size_bytes {declared} 不一致，本次正文未接收",
            )
        digest = hashlib.sha256(payload).hexdigest()
        if digest != str(row.get("sha256")):
            raise ApiError("common.bad_param", "正文的 sha256 与登记值不一致，本次正文未接收")

        path = staging_path(identifier)
        _discard(path)  # receiving 状态下不留半份旧字节；已 ready 的另有分支，不会走到这里
        try:
            written = _write_staged(path, payload)
        except FileExistsError:
            raise ApiError(CONFLICT_ERROR, "这次上传的正文已经写过一次，不能重复写") from None
        except OSError as exc:
            raise ApiError(
                "common.not_ready",
                f"控制面暂存目录不可写（{type(exc).__name__}），本次上传未生效",
            ) from exc
        if written != str(row.get("sha256")):  # 双保险：落盘后再核一次摘要
            _discard(path)
            raise ApiError("common.not_ready", "控制面暂存写入后摘要核对失败，本次上传未生效")

        updated = await _fetch_one(
            conn,
            f"UPDATE dfc_node_upload SET state = %s, updated_at = %s "
            f"WHERE node_id = %s AND id = %s AND state = %s RETURNING {_UPLOAD_COLUMNS}",
            (STATE_READY, timeutil.utcnow(), node_id, identifier, STATE_RECEIVING),
        )
        if updated is None:
            _discard(path)
            raise ApiError(CONFLICT_ERROR, "这次上传的状态在写入期间变化了，本次正文未生效")
        item = _item(updated)

    await _audit_state(db, user, node_id=node_id, item=item, extra={"ip": ip} if ip else None)
    # 回执按契约 §9.13.3：`{upload_id, received_bytes, state}`
    return {
        "upload_id": item["upload_id"],
        "received_bytes": received,
        "state": item["state"],
    }


# --------------------------------------------------------------------------- #
# 3) 受理：持久化唯一 submission intent（元数据审计）后才 202，响应前不做 SFTP
# --------------------------------------------------------------------------- #
async def complete_upload(
    db: Any,
    node_id: str,
    upload_id: str,
    *,
    user: dict[str, Any] | None,
    idempotency_key: str,
    ip: str | None = None,
) -> tuple[dict[str, Any], bool]:
    """受理这次上传（只受理，不投送）。同 I 重放原受理回执，异 I 直接 409。

    返回 `(受理回执, 是否本次新建了 intent)`：只有新建时调用方才该排后台投送，
    重放不能再产生第二次副作用。
    """
    identifier = _validate_upload_id(upload_id)
    await node_service.load_alive_node(db, node_id)
    key = idempotency_key.strip()
    if not key:
        raise ApiError("common.bad_param", "提交上传必须带 Idempotency-Key")

    row = await _load_row(db, node_id, identifier)
    try:
        _require_owner(row, user)
    except UploadNotFound:
        raise _not_found() from None
    item = _item(row)

    intent = await _find_intent(db, identifier)
    if intent is not None:
        if str(intent.get("intent_key") or "") != key:
            raise ApiError(
                CONFLICT_ERROR,
                "这次上传已经有一次提交受理（intent 已存在），换一个 Idempotency-Key 不能重来；"
                "请按原回执查看状态",
            )
        # 同 I 重放：固定原受理回执，不产生第二次副作用
        return {"upload_id": identifier, "state": STATE_READY}, False

    if item["state"] != STATE_READY:
        raise ApiError(
            CONFLICT_ERROR,
            f"这次上传还不是可提交状态（state={item['state']}）；请先把正文写完再看进度",
        )
    staged = staging_path(identifier)
    probe = _file_digest(staged)
    if probe is None or probe[0] != item["size_bytes"] or probe[1] != item["sha256"]:
        failed = await _fetch_one(
            db,
            f"UPDATE dfc_node_upload SET state = %s, result_code = %s, completed_at = %s, "
            f"updated_at = %s WHERE node_id = %s AND id = %s AND state = %s "
            f"RETURNING {_UPLOAD_COLUMNS}",
            (
                STATE_FAILED,
                "staging_missing_or_mismatch",
                timeutil.utcnow(),
                timeutil.utcnow(),
                node_id,
                identifier,
                STATE_READY,
            ),
        )
        if failed is not None:
            await _audit_state(
                db,
                user,
                node_id=node_id,
                item=_item(failed),
                result=audit.RESULT_ERROR,
                reason="staging_missing_or_mismatch",
            )
        raise ApiError(
            "node.control_conflict",
            "控制面暂存里的内容与登记值不符（可能已被清理），本次提交未受理；请重新上传",
        )

    account, name, role, user_id = _actor_fields(user)
    await audit.record(
        db,
        account=account,
        name=name,
        role=role,
        action=UPLOAD_ACTION,
        target=f"{node_id}:{item['path']}",
        result=audit.RESULT_OK,
        ip=ip,
        user_id=user_id,
        target_kind="node",
        target_id=node_id,
        masked_summary=(
            f"path={item['path']} size={item['size_bytes']} sha256={item['sha256']} "
            "state=submitted"
        ),
        change_summary={
            "kind": INTENT_KIND,
            "upload_id": identifier,
            "idempotency_key": key,
            "node_id": node_id,
        },
    )
    return {"upload_id": identifier, "state": STATE_READY}, True


# --------------------------------------------------------------------------- #
# 4) 投送：只有这里碰目标机；失败分类严格（已存在→failed，结果不明→unknown）
# --------------------------------------------------------------------------- #
def _is_local_node(node_row: dict[str, Any]) -> bool:
    """目标节点是否就是**控制面本机**（同一台机器、同一平台）。

    只有地址是本机 **且** 节点 os/arch 与控制面一致时才走本机落位：宁可照常登录一次
    SFTP，也不要把本机暂存硬链到一台别的机器去解释的路径上。判据复用执行器的
    `is_local_target` / `same_platform`（单一真源，避免两套「是不是本机」口径）。
    惰性导入：`executor` 在模块层依赖 bootstrap/operations 等，本模块不该为此加环。
    """
    from dfc.services.node import executor as executor_service

    try:
        if not executor_service.is_local_target(str(node_row.get("ip") or "")):
            return False
        return bool(executor_service.same_platform(node_row))
    except Exception:  # 判定不出来就照常走 SFTP：宁可多连一次，也不要错落一台机器
        return False


async def _deliver_local(
    db: Any,
    user: dict[str, Any] | None,
    *,
    node_id: str,
    identifier: str,
    item: dict[str, Any],
    staged: Path,
    windows: bool,
    roots: Sequence[str],
    budget: Any,
    ip: str | None,
) -> dict[str, Any]:
    """本机落位：同卷硬链接零拷贝，跨卷/不支持硬链接回退复制（见 `local_landing`）。

    本机不建 SSH/SFTP 连接、不加载远端凭据：字节已经在控制面暂存目录里，直接落位即可。
    失败分类与远端投送保持同一口径：目标已存在 → failed/`node.upload_exists`；
    其余写盘失败 → failed/`node.local_landing_failed`（确定没有发生不明写入，故不升级
    unknown；`unknown` 只留给「结果不可知」的传输中断）。
    """
    from dfc.services.node import local_landing

    relative = item["path"]
    root = roots[0]
    directory = Path(_remote_dir(root, relative, windows=windows))
    target = directory / relative.rsplit("/", 1)[-1]
    try:
        # 先逐级 nofollow 复核，再建目录：反序会让已存在的链接把后续层级建到根外。
        _assert_local_levels_contained(root, directory, windows=windows)
        directory.mkdir(parents=True, exist_ok=True)
        _assert_contained(
            os.path.realpath(root),
            os.path.realpath(directory),
            windows=windows,
            allow_equal=True,
        )
        _assert_contained(os.path.realpath(root), os.path.realpath(target), windows=windows)
        async with _limiter(budget.max_concurrent):
            # 复制可能很慢：不能阻塞事件循环，放到工作线程里做。
            await asyncio.wait_for(
                asyncio.to_thread(local_landing.place_local_file, staged, target),
                timeout=budget.timeout_seconds,
            )
    except FileExistsError:
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code=EXISTS_ERROR,
            staged=staged,
            keep_staging=False,
            reason=EXISTS_ERROR,
            ip=ip,
        )
    except ApiError as exc:
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code=str(exc.err or "local_landing_failed"),
            staged=staged,
            keep_staging=False,
            reason=str(exc.err or "local_landing_failed"),
            ip=ip,
        )
    except OSError as exc:
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code="node.local_landing_failed",
            staged=staged,
            keep_staging=False,
            reason=f"{type(exc).__name__}:{getattr(exc, 'errno', None)}",
            ip=ip,
        )
    except BaseException as exc:  # 超时/线程异常：无法确知是否已经落位
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_UNKNOWN,
            result_code=f"local_{type(exc).__name__.lower()}",
            staged=staged,
            keep_staging=True,
            reason=type(exc).__name__,
            ip=ip,
        )
    return await _finish(
        db,
        user,
        node_id=node_id,
        identifier=identifier,
        item=item,
        state=STATE_COMMITTED,
        result_code=None,
        staged=staged,
        keep_staging=False,
        reason=None,
        ip=ip,
    )


async def deliver_upload(
    db: Any,
    node_id: str,
    upload_id: str,
    *,
    user: dict[str, Any] | None = None,
    keyring: Any = None,
    transport_factory: Any = None,
    known_hosts: str | None = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """把已受理的上传投送到目标机；由 handler 用 `add_callback` 异步触发。

    unknown 的语义：写入结果不明 ⇒ 保留暂存与证据，**不重发、不 rename、不删除**。
    """
    identifier = _validate_upload_id(upload_id)
    row = await _load_row(db, node_id, identifier)
    item = _item(row)
    if item["state"] != STATE_READY:
        return item
    if await _find_intent(db, identifier) is None:
        return item  # 没受理就不投送（不该发生；宁可不动作）

    staged = staging_path(identifier)
    node_row = await node_service.load_alive_node(db, node_id)
    try:
        plan = plan_landing(node_row)
    except ApiError as exc:
        # 通道判定不了（目标 OS 未登记或不在支持集合）：一次字节都没写 ⇒ failed，
        # 不猜一个通道发出去（猜错就是静默降级）。
        code = str(exc.err or "upload_channel_not_ready")
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code=code,
            staged=staged,
            keep_staging=False,
            reason=code,
            ip=ip,
        )
    windows = plan.windows
    try:
        roots = upload_roots(node_row)
        budget = upload_budget()
    except UploadPolicyError as exc:
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_UNKNOWN,
            result_code="upload_policy_not_ready",
            staged=None,
            keep_staging=True,
            reason=str(exc),
            ip=ip,
        )

    relative = item["path"]
    root = roots[0]
    if plan.channel == CHANNEL_LOCAL_HARDLINK:
        # 目标就是本机：零拷贝硬链接落位（跨卷回退「同目录 O_EXCL 复制 + 硬链接发布」），不走 SFTP。
        return await _deliver_local(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            staged=staged,
            windows=windows,
            roots=roots,
            budget=budget,
            ip=ip,
        )
    directory = _remote_dir(root, relative, windows=windows)
    transport: UploadTransport | None = None
    remote_temp: str | None = None
    committed = False
    unknown = False
    try:
        username, password = await node_service.load_credentials(db, node_id, keyring=keyring)
        factory = transport_factory or open_sftp_transport
        host_key_file = known_hosts if known_hosts is not None else _known_hosts()
        async with _limiter(budget.max_concurrent):
            # 整体时限：`put_file` 自己那条 wait_for 只盖传输，连接/建目录/两次
            # `realpath`/`commit_no_replace`/`close` 任一步挂住都会无限期占着投送槽位，
            # 与约束 8「时限预算必须显式配置」不符。整条链路共用同一个上界，
            # 超时走下面的 BaseException 分支，按「写入结果不明」处理。
            async with asyncio.timeout(budget.timeout_seconds):
                transport = await factory(
                    {
                        "address": str(node_row.get("ip") or ""),
                        "port": int(node_row.get("ssh_port") or 22),
                    },
                    username=username,
                    password=password,
                    known_hosts=host_key_file,
                    timeout=budget.timeout_seconds,
                    windows=windows,
                )
                # 建目录之前先逐级 nofollow 复核（§5.3-17）：反序会顺着链接把层级建到根外。
                await _precheck_remote_levels(transport, root, directory, windows=windows)
                await transport.ensure_dir(directory)
                real_root = await transport.realpath(root)
                real_directory = await transport.realpath(directory)
                _assert_contained(real_root, real_directory, windows=windows, allow_equal=True)
                remote_temp = _join(
                    directory, f"{_TEMP_PREFIX}{uuid.uuid4().hex}{_TEMP_SUFFIX}", windows=windows
                )
                await transport.put_file(remote_temp, staged)
                final_path = _join(directory, relative.rsplit("/", 1)[-1], windows=windows)
                await transport.commit_no_replace(remote_temp, final_path)
                remote_temp = None
                committed = True
    except UploadExistsError:
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code=EXISTS_ERROR,
            staged=staged,
            keep_staging=False,
            reason=EXISTS_ERROR,
            ip=ip,
        )
    except ApiError as exc:
        # 配置/凭据/审计侧确定失败：没有发生不明写入 ⇒ failed
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_FAILED,
            result_code=str(exc.err or "upload_failed"),
            staged=staged,
            keep_staging=False,
            reason=str(exc.err or "upload_failed"),
            ip=ip,
        )
    except BaseException as exc:  # 传输中断/超时/未知异常：写入结果不明
        # 结果不明时不再动目标端（不删自己的临时名也不算「清残留」）：临时名是这次
        # 不明写入的现场，删它等于再写一次目标机，且会让排障丢掉线索。
        unknown = True
        return await _finish(
            db,
            user,
            node_id=node_id,
            identifier=identifier,
            item=item,
            state=STATE_UNKNOWN,
            result_code=f"transport_{type(exc).__name__.lower()}",
            staged=staged,
            keep_staging=True,
            reason=type(exc).__name__,
            ip=ip,
        )
    finally:
        if transport is not None:
            if remote_temp is not None and not committed and not unknown:
                with contextlib.suppress(Exception):
                    await transport.remove(remote_temp)
            with contextlib.suppress(Exception):
                await transport.close()

    return await _finish(
        db,
        user,
        node_id=node_id,
        identifier=identifier,
        item=item,
        state=STATE_COMMITTED,
        result_code=None,
        staged=staged,
        keep_staging=False,
        reason=None,
        ip=ip,
    )


async def _finish(
    db: Any,
    user: dict[str, Any] | None,
    *,
    node_id: str,
    identifier: str,
    item: dict[str, Any],
    state: str,
    result_code: str | None,
    staged: Path | None,
    keep_staging: bool,
    reason: str | None,
    ip: str | None,
) -> dict[str, Any]:
    """写终态：`completed_at` 只在 committed/failed 赋值；unknown 保留全部证据。"""
    now = timeutil.utcnow()
    completed_at = None if state == STATE_UNKNOWN else now
    updated = await _fetch_one(
        db,
        f"UPDATE dfc_node_upload SET state = %s, result_code = %s, completed_at = %s, "
        f"updated_at = %s WHERE node_id = %s AND id = %s RETURNING {_UPLOAD_COLUMNS}",
        (state, result_code, completed_at, now, node_id, identifier),
    )
    final = _item(updated) if updated is not None else {**item, "state": state, "result_code": result_code}
    if staged is not None and not keep_staging:
        _discard(staged)
    await _audit_state(
        db,
        user,
        node_id=node_id,
        item=final,
        result=(audit.RESULT_OK if state == STATE_COMMITTED else audit.RESULT_ERROR),
        reason=reason,
        extra={"ip": ip} if ip else None,
    )
    return final


# --------------------------------------------------------------------------- #
# 5) 只读查询
# --------------------------------------------------------------------------- #
async def get_upload(db: Any, node_id: str, upload_id: str) -> dict[str, Any]:
    """单条上传；不存在/不属于该节点一律统一 404（不泄露别人有没有这条）。"""
    identifier = _validate_upload_id(upload_id)
    try:
        row = await _load_row(db, node_id, identifier)
    except UploadNotFound:
        raise _not_found() from None
    return _item(row)


async def list_uploads(
    db: Any, node_id: str, *, page: int = 1, size: int = 20
) -> dict[str, Any]:
    """按创建时间倒序分页（契约 §4.1 的 `{items,total,page,size}`）。"""
    if isinstance(page, bool) or not isinstance(page, int) or page < 1:
        raise ApiError("common.bad_param", "分页参数 page 必须是不小于 1 的整数")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1 or size > 100:
        raise ApiError("common.bad_param", "分页参数 size 必须是 1..100 的整数")
    total = await _fetch_value(
        db, "SELECT count(*) FROM dfc_node_upload WHERE node_id = %s", (node_id,)
    )
    rows = await _fetch_all(
        db,
        f"SELECT {_UPLOAD_COLUMNS} FROM dfc_node_upload WHERE node_id = %s "
        "ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
        (node_id, size, (page - 1) * size),
    )
    return {
        "items": [_item(row) for row in rows],
        "total": int(total or 0),
        "page": page,
        "size": size,
    }


# --------------------------------------------------------------------------- #
# 后台投送：受理响应之后才跑，且必须可观察（测试与运维都要能等它落地）
# --------------------------------------------------------------------------- #
_PENDING: set[asyncio.Task[Any]] = set()


def schedule_delivery(
    db: Any,
    node_id: str,
    upload_id: str,
    *,
    user: dict[str, Any] | None = None,
    keyring: Any = None,
    transport_factory: Any = None,
    known_hosts: str | None = None,
    ip: str | None = None,
) -> asyncio.Task[Any]:
    """把投送排到当前事件循环上（不阻塞 202 响应），返回任务对象供测试等待。

    投送自身的失败已全部落成 `failed`/`unknown`，这个任务不会抛出来影响请求。
    """
    task = asyncio.ensure_future(
        deliver_upload(
            db,
            node_id,
            upload_id,
            user=user,
            keyring=keyring,
            transport_factory=transport_factory,
            known_hosts=known_hosts,
            ip=ip,
        )
    )
    _PENDING.add(task)
    task.add_done_callback(_PENDING.discard)
    return task


async def wait_pending_deliveries(timeout: float = 60.0) -> None:
    """等所有已排队的投送落地（测试与关闭流程用；超时不静默，异常上抛）。"""
    if not _PENDING:
        return
    pending = list(_PENDING)
    await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=timeout)
