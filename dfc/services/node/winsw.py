"""WinSW 固定生命周期入口：Windows 节点三件套的 install/start/status/stop/uninstall。

为什么需要这一层（`docs/design/部署与运维.md:81`、`docs/design/接口契约.md:1842/1854`）：

`servicectl` 已经会在 install 时把三份 WinSW 定义写到 `<install_dir>\\services\\`
（`dfc/cli/servicectl.py:1574-1657`，`<startmode>Manual</startmode>`，只写文件不注册），
但它自己的 start 明确「Windows 上尚未实现：请用服务管理器（WinSW）启动」
（`dfc/cli/servicectl.py:932`）。于是「包内固定生命周期入口」这一侧是空的：
没有谁规定**哪个可执行文件、哪些动词、什么顺序**可以把这三个服务装起来/停下去。

本模块把那几件事钉成闭集：

- **服务身份**：`dfc-nats` / `dfc-worker` / `dfc-report`（与 servicectl 生成的 `<id>`
  一一对应），生命周期入口是 `<install_dir>\\services\\<id>.exe`——即把 WinSW.exe
  复制成同名 exe 放在定义旁，这是 WinSW 自己的约定，也是 servicectl 注释里写明的形状；
- **动作闭集**：`install` / `start` / `status` / `stop` / `uninstall`，顺序固定
  （装与启按 nats→worker→report，停与卸反着来，因为 worker 停的时候要带走它拉起的
  nats，先停 nats 只会让 worker 重新拉起一个）；
- **定义校验**：注册前逐字段核对 WinSW XML——`<id>` 必须是这三个之一、`<executable>`
  必须落在 `<install_dir>\\bin` 的固定文件名上、工作目录/日志目录不得跑出
  `<install_dir>`、`startmode` 必须是 `Manual`（自启等于绕过 install 的显式核验）、
  `stoptimeout` 与 `<log mode=...>` 必须可解析；
- **模板摘要**：`deploy/winsw/node-service.xml` 是这三份定义的参考形状，摘要登记在
  `deploy/winsw/SHA256SUMS`；摘要对不上就拒绝用来注册服务（否则「校验过」是假的）。

边界：本模块**不执行**任何命令、不写文件、不碰注册表；它只产出 argv 与判定结论，
真正跑命令的是 `dfc.services.node.winrm.run_winsw`（经 WinRM HTTPS）。
"""

from __future__ import annotations

import hashlib
import re
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .winrm import WinRmError

__all__ = [
    "ACTIONS",
    "EXPECTED_EXECUTABLES",
    "ORDERS",
    "REQUIRED_TOKENS",
    "SERVICE_IDS",
    "SUMS_NAME",
    "TEMPLATE_RELATIVE",
    "lifecycle_argv",
    "project_root",
    "read_sums",
    "render",
    "service_exe",
    "sha256_file",
    "template_digest",
    "verify_service_xml",
    "verify_template",
]

#: 组件短名 → WinSW 服务 id（与 `servicectl._windows_service_definitions` 一致）。
SERVICE_IDS: dict[str, str] = {
    "nats": "dfc-nats",
    "worker": "dfc-worker",
    "report": "dfc-report",
}

#: 每个组件被包装的<b>真实</b>程序（相对 `<install_dir>`），注册前必须对得上。
EXPECTED_EXECUTABLES: dict[str, tuple[str, ...]] = {
    "nats": ("bin", "nats-server.exe"),
    "worker": ("bin", "dfc-worker.exe"),
    "report": ("bin", "dfc-report.exe"),
}

#: 固定动词；不在这个集合里的字符串不会被拼进命令行。
ACTIONS: tuple[str, ...] = ("install", "start", "status", "stop", "uninstall")

#: 每个动作的固定顺序：装/查按依赖顺序，停/卸反序（worker 负责带走它拉起的 nats）。
ORDERS: dict[str, tuple[str, ...]] = {
    "install": ("nats", "worker", "report"),
    "start": ("nats", "worker", "report"),
    "status": ("nats", "worker", "report"),
    "stop": ("worker", "report", "nats"),
    "uninstall": ("report", "worker", "nats"),
}

TEMPLATE_RELATIVE: tuple[str, ...] = ("deploy", "winsw", "node-service.xml")
SUMS_NAME = "SHA256SUMS"
TEMPLATE_NAME = "node-service.xml"

#: 模板必须带全的占位符：缺一个就说明模板被改残了，渲染出来会静默丢字段。
REQUIRED_TOKENS: tuple[str, ...] = (
    "@@ID@@",
    "@@NAME@@",
    "@@DESCRIPTION@@",
    "@@EXECUTABLE@@",
    "@@WORKINGDIRECTORY@@",
    "@@LOGPATH@@",
    "@@STOPTIMEOUT@@",
    "@@STARTMODE@@",
)

_LOG_MODES = {"append", "roll", "roll-by-size", "roll-by-time", "rotate"}
_STOPTIMEOUT_RE = re.compile(r"^\d+(sec|min)$")
_FORBIDDEN = set("&|<>^\"'%;\r\n\t`")


def project_root() -> Path:
    """仓库根：`dfc/services/node/winsw.py` → 上溯三层。"""
    return Path(__file__).resolve().parents[3]


def template_path(root: str | Path | None = None) -> Path:
    base = Path(root) if root is not None else project_root()
    return base.joinpath(*TEMPLATE_RELATIVE)


def sums_path(root: str | Path | None = None) -> Path:
    base = Path(root) if root is not None else project_root()
    return base.joinpath("deploy", "winsw", SUMS_NAME)


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def template_digest(path: str | Path) -> str:
    """模板摘要：sha256(UTF-8, 行尾统一成 LF)。

    为什么不是字节摘要：Windows 检出（core.autocrlf）会把 LF 换成 CRLF，字节摘要
    就会因为「换行风格」误判成模板被改。这里钉的是**内容**，换行不算内容。
    """
    text = Path(path).read_text(encoding="utf-8", errors="strict")
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def read_sums(path: str | Path) -> dict[str, str]:
    """读 `sha256sum` 风格清单（`<sha>  <文件名>`，容忍 `*` 前缀与 CRLF）。"""
    table: dict[str, str] = {}
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return table
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2 or len(parts[0]) != 64:
            continue
        table[parts[-1].lstrip("*")] = parts[0].lower()
    return table


def verify_template(root: str | Path | None = None) -> dict[str, Any]:
    """模板摘要必须与登记一致；不一致就拒绝拿它当「校验过的形状」。"""
    path = template_path(root)
    if not path.is_file():
        raise WinRmError(
            "os.target_unverified", f"WinSW 服务定义模板缺失（{path}），无法核对形状"
        )
    expected = read_sums(sums_path(root)).get(TEMPLATE_NAME)
    if not expected:
        raise WinRmError(
            "os.target_unverified",
            f"WinSW 模板没有登记 SHA-256（{sums_path(root)}），拒绝使用未校验的模板",
        )
    actual = template_digest(path)
    if actual != expected:
        raise WinRmError(
            "os.target_unverified",
            f"WinSW 模板摘要不符（期望 {expected[:16]}…，实算 {actual[:16]}…），"
            "说明模板被改过，不能用来注册服务",
        )
    text = path.read_text(encoding="utf-8")
    missing = [token for token in REQUIRED_TOKENS if token not in text]
    if missing:
        raise WinRmError(
            "os.target_unverified",
            f"WinSW 模板缺少占位符 {', '.join(missing)}，渲染会静默丢字段",
        )
    return {"path": str(path), "sha256": actual, "expected": expected, "missing_tokens": []}


# --------------------------------------------------------------------------- #
# 路径（按 Windows 语义比较，POSIX 上也能校验）
# --------------------------------------------------------------------------- #


def _norm_win(path: str) -> str:
    """把 Windows 路径压成可比较形态。

    这里**故意**不用 `pathlib`：单测在 POSIX 上跑，`Path("C:\\\\a\\\\b").resolve()`
    会被当成相对路径，比较结果就假了。Windows 本身就大小写不敏感、接受 `/` 与 `\\\\`。
    """
    text = str(path or "").strip().strip('"')
    if not text:
        return ""
    text = text.replace("/", "\\")
    while "\\\\" in text:
        text = text.replace("\\\\", "\\")
    return text.rstrip("\\").lower()


def _inside(child: str, parent: str) -> bool:
    kid, dad = _norm_win(child), _norm_win(parent)
    if not kid or not dad:
        return False
    if ".." in kid.split("\\"):  # `..` 会绕过前缀比较，直接当违规
        return False
    return kid == dad or kid.startswith(dad + "\\")


def _assert_clean_install_dir(install_dir: str) -> str:
    """install_dir 必须是不带 `..` 的绝对 Windows 路径；否则后面的包含判断回到原点。"""
    root = str(install_dir or "").strip().rstrip("\\/")
    if not root:
        raise WinRmError("os.target_unverified", "install_dir 为空，无法定位生命周期入口")
    if set(root) & _FORBIDDEN:
        raise WinRmError("os.target_unverified", f"install_dir 含非法字符（{install_dir!r}）")
    normalized = _norm_win(root)
    if ".." in normalized.split("\\"):
        raise WinRmError(
            "os.target_unverified", f"install_dir 不能带 `..`（{install_dir!r}）"
        )
    if not re.match(r"^[a-z]:\\", normalized):
        raise WinRmError(
            "os.target_unverified", f"install_dir 必须是带盘符的绝对路径（{install_dir!r}）"
        )
    # 返回反斜杠形状（保留大小写）：argv 里只允许一种写法，正斜杠在这里收敛掉。
    return re.sub(r"[\\/]+", r"\\", root)


def service_exe(component: str, *, install_dir: str) -> str:
    """`<install_dir>\\services\\<id>.exe`：WinSW.exe 复制成同名 exe 的固定位置。"""
    service_id = SERVICE_IDS.get(component)
    if service_id is None:
        raise WinRmError(
            "os.command_rejected",
            f"未知的受管组件 {component!r}（只有 {', '.join(SERVICE_IDS)}）",
        )
    root = _assert_clean_install_dir(install_dir)
    return f"{root}\\services\\{service_id}.exe"


def lifecycle_argv(
    component: str, action: str, *, install_dir: str
) -> list[str]:
    """固定 argv：`[<install_dir>\\services\\<id>.exe, <action>]`。"""
    if action not in ACTIONS:
        raise WinRmError(
            "os.command_rejected",
            f"未知的生命周期动作 {action!r}（只有 {', '.join(ACTIONS)}）",
        )
    return [service_exe(component, install_dir=install_dir), action]


# --------------------------------------------------------------------------- #
# 定义校验
# --------------------------------------------------------------------------- #


def _child_text(root: ET.Element, tag: str) -> str:
    node = root.find(tag)
    if node is None or node.text is None:
        return ""
    return node.text.strip()


def verify_service_xml(
    text: str, *, install_dir: str, component: str
) -> dict[str, Any]:
    """注册前的逐字段核对。任一条不过就抛 `os.target_unverified`。"""
    service_id = SERVICE_IDS.get(component)
    if service_id is None:
        raise WinRmError("os.command_rejected", f"未知的受管组件 {component!r}")
    clean_root = _assert_clean_install_dir(install_dir)
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise WinRmError(
            "os.target_unverified", f"WinSW 定义不是合法 XML（{exc}）"
        ) from exc
    if root.tag != "service":
        raise WinRmError("os.target_unverified", f"WinSW 定义根节点必须 <service>，是 <{root.tag}>")

    found_id = _child_text(root, "id")
    if found_id != service_id:
        raise WinRmError(
            "os.target_unverified",
            f"服务 id 不符：定义里是 {found_id!r}，该组件必须是 {service_id!r}",
        )

    executable = _child_text(root, "executable")
    expected_relative = "\\".join(EXPECTED_EXECUTABLES[component])
    expected_abs = f"{clean_root}\\{expected_relative}"
    if _norm_win(executable) != _norm_win(expected_abs):
        raise WinRmError(
            "os.target_unverified",
            f"<executable> 必须是 {expected_abs}，定义里是 {executable!r}",
        )

    for tag in ("workingdirectory", "logpath"):
        value = _child_text(root, tag)
        if not _inside(value, clean_root):
            raise WinRmError(
                "os.target_unverified",
                f"<{tag}> 必须落在 install_dir 内（{clean_root}），定义里是 {value!r}",
            )

    startmode = _child_text(root, "startmode")
    if startmode != "Manual":
        raise WinRmError(
            "os.target_unverified",
            f"<startmode> 必须是 Manual（自启会绕过 install 的显式核验），定义里是 {startmode!r}",
        )

    stoptimeout = _child_text(root, "stoptimeout")
    if not _STOPTIMEOUT_RE.match(stoptimeout):
        raise WinRmError(
            "os.target_unverified",
            f"<stoptimeout> 必须是 <数字>sec 或 <数字>min，定义里是 {stoptimeout!r}",
        )

    log_node = root.find("log")
    log_mode = "" if log_node is None else (log_node.get("mode") or "").strip()
    if log_mode not in _LOG_MODES:
        raise WinRmError(
            "os.target_unverified",
            f"<log mode=...> 必须是 {', '.join(sorted(_LOG_MODES))} 之一，定义里是 {log_mode!r}",
        )

    facts: dict[str, Any] = {
        "id": found_id,
        "executable": executable,
        "workingdirectory": _child_text(root, "workingdirectory"),
        "logpath": _child_text(root, "logpath"),
        "startmode": startmode,
        "stoptimeout": stoptimeout,
        "log_mode": log_mode,
    }
    return facts


def render(
    template_text: str,
    *,
    service_id: str,
    name: str,
    description: str,
    executable: str,
    working_directory: str,
    log_path: str,
    stop_timeout: str = "60sec",
    start_mode: str = "Manual",
    arguments: str | None = None,
    start_arguments: str | None = None,
    env: Mapping[str, str] | Sequence[tuple[str, str]] = (),
) -> str:
    """按模板占位符渲染一份定义（供证据模板与单测复现同一形状）。

    取值里出现 shell/XML 元字符直接拒绝：拼接处不该有转义问题，也不该有命令注入面。
    """
    values: dict[str, str] = {
        "@@ID@@": service_id,
        "@@NAME@@": name,
        "@@DESCRIPTION@@": description,
        "@@EXECUTABLE@@": executable,
        "@@WORKINGDIRECTORY@@": working_directory,
        "@@LOGPATH@@": log_path,
        "@@STOPTIMEOUT@@": stop_timeout,
        "@@STARTMODE@@": start_mode,
    }
    for token, value in values.items():
        if set(str(value)) & _FORBIDDEN:
            raise WinRmError("os.command_rejected", f"{token} 的取值含非法字符：{value!r}")

    text = template_text
    for token, value in values.items():
        text = text.replace(token, str(value))

    extra: list[str] = []
    pairs: Iterable[tuple[str, str]]
    pairs = env.items() if isinstance(env, Mapping) else env
    for key, value in pairs:
        if set(str(key) + str(value)) & _FORBIDDEN:
            raise WinRmError("os.command_rejected", f"env 含非法字符：{key!r}")
        extra.append(f'  <env name="{key}" value="{value}"/>')
    if arguments is not None:
        if set(arguments) & _FORBIDDEN:
            raise WinRmError("os.command_rejected", f"arguments 含非法字符：{arguments!r}")
        extra.append(f"  <arguments>{arguments}</arguments>")
    if start_arguments is not None:
        if set(start_arguments) & _FORBIDDEN:
            raise WinRmError(
                "os.command_rejected", f"startarguments 含非法字符：{start_arguments!r}"
            )
        extra.append(f"  <startarguments>{start_arguments}</startarguments>")
    if extra:
        text = text.replace("  @@EXTRA@@", "\n".join(extra))
    return text.replace("  @@EXTRA@@\n", "")
