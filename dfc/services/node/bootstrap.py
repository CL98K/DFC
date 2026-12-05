"""节点源码包元数据（契约 §9.6 扩展 :1250-1266）。

为什么需要这一层：节点是**用户自管 Python ≥3.8.10** 的机器，DFC 不编译、不安装、不更新任何
Python 依赖（架构 §7.3.1）。控制面只负责按节点已登记的 `os`/`arch` 告诉运维「该用哪一份源码包、
它的真实摘要与大小是多少」，本体由受控传输通道送到目标机后由包内固定入口自行安装。

口径（契约 :1250-1266，逐条落地）：

- 只返回**源码包与校验元数据**：`artifact`、`contains`、`sha256`、`size_bytes`、`available`；
  绝不返回可执行命令、脚本参数或任意路径——命令/参数由实施方在受控通道侧决定，不在这里生成；
- `sha256` 优先取服务端源码包清单（`SHA256SUMS`），清单没有就按源包**现算**；`size_bytes`
  按文件现取。两者反映本地真实文件，不写死哈希；
- 源包缺失时 `available=false`、`sha256`/`size_bytes` 均为 `null`，可给安全说明但不给命令/路径；
- 节点 `os`/`arch` 为 null → 409（平台未知就不猜，迁移 `0015_node_platform.sql` 同口径）；
- 该平台上游没有源码包（`windows`+`arm64`）→ 400，不静默降级成 amd64；
- 本模块**只读**：不写 `dfc_node`、不下载、不安装、不改节点状态。

源包目录结构（由 `deploy/node-source/gen_manifest.py` 生成，实施方维护）：

    deploy/node-source/<os>-<arch>/MANIFEST.json   服务端清单：artifact/contains/runtime/files[]
    deploy/node-source/<os>-<arch>/SHA256SUMS      可选，包级摘要（<sha>  <文件名>）
    deploy/node-source/<os>-<arch>/<artifact>      归档本体（缺失时 available=false）
"""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any

from dfc import config
from dfc.common.errors import ApiError

log = logging.getLogger(__name__)

#: 官方 NATS 版本基线（《部署与运维》§1.2）。仅为既有 install 冻结口径与其它测试保留的常量，
#: `plan()` 不再返回 NATS 制品信息，源码包内的 NATS 由清单 `nats` 段描述。
NATS_VERSION = "2.12.14"

#: 包级校验清单名（可选）。优先于现场计算摘要。
SHA256SUMS_NAME = "SHA256SUMS"

#: 服务端源码包清单文件名。
MANIFEST_NAME = "MANIFEST.json"

#: 兼容常量：既有 install 冻结/测试仍按平台取 NATS 受保护路径。**`plan()` 不再使用它**，
#: 也不再把它放进 bootstrap 响应（契约 :1250-1266 禁止返回任意路径）。
PLATFORM_ARTIFACTS: dict[tuple[str, str], dict[str, str]] = {
    ("windows", "amd64"): {
        "artifact": f"dist/nats-server-v{NATS_VERSION}-windows-amd64.zip",
        "conf": "conf/nats-windows.conf",
        "store_dir": r"C:\\ProgramData\\dfc\\nats",
        "service_manager": "winsw",
        "installer": "deploy/nats/install.ps1",
    },
    ("linux", "amd64"): {
        "artifact": f"dist/nats-server-v{NATS_VERSION}-linux-amd64.tar.gz",
        "conf": "conf/nats-linux.conf",
        "store_dir": "/var/lib/dfc/nats",
        "service_manager": "systemd",
        "installer": "deploy/nats/install.sh",
    },
    ("linux", "arm64"): {
        "artifact": f"dist/nats-server-v{NATS_VERSION}-linux-arm64.tar.gz",
        "conf": "conf/nats-linux.conf",
        "store_dir": "/var/lib/dfc/nats",
        "service_manager": "systemd",
        "installer": "deploy/nats/install.sh",
    },
}

#: 平台 → 源码包（清单缺失时的回退事实；有 `MANIFEST.json` 时以清单为准）。
PLATFORM_BUNDLES: dict[tuple[str, str], dict[str, Any]] = {
    ("linux", "amd64"): {
        "artifact": "dfc-node-source-linux-amd64.tar.gz",
        "contains": [
            "NATS",
            "dfc_worker.py",
            "dfc_report.py",
            "start.sh",
            "stop.sh",
            "uninstall.sh",
        ],
    },
    ("linux", "arm64"): {
        "artifact": "dfc-node-source-linux-arm64.tar.gz",
        "contains": [
            "NATS",
            "dfc_worker.py",
            "dfc_report.py",
            "start.sh",
            "stop.sh",
            "uninstall.sh",
        ],
    },
    ("windows", "amd64"): {
        "artifact": "dfc-node-source-windows-amd64.tar.gz",
        "contains": [
            "NATS",
            "dfc_worker.py",
            "dfc_report.py",
            "start.cmd",
            "stop.cmd",
            "uninstall.cmd",
            "dfc_node.ps1 (windows-fixed-launcher)",
        ],
    },
}

#: 用户自管运行环境口径（契约 :1256-1260）：DFC 只做只读 preflight，不装依赖。
DEFAULT_RUNTIME: dict[str, str] = {
    "python_min_version": "3.8.10",
    "dependencies": "user_managed",
    "preflight": "read_only",
}

#: 上游明确不发布、也不做兼容降级的平台。
UNSUPPORTED_PLATFORMS = {
    ("windows", "arm64"): "上游没有 Windows arm64 的源码包与 NATS 二进制，不做 amd64 兼容降级",
}

PLATFORM_UNSET_MESSAGE = "这个节点还没有登记操作系统与架构，无法确定该发哪一份源码包"
PLATFORM_UNSUPPORTED_MESSAGE = "这组操作系统与架构没有可用的源码包"
SYSTEM_BUNDLE_MISSING_NOTE = (
    "服务端还缺这份源码包，暂时不能提供下载信息；请让管理员补齐源码包后再试"
)
#: 平台在 `UNCLOSED_PLATFORMS` 里时给出的说明：服务端就算有归档也不提供自举。
UNCLOSED_BUNDLE_MESSAGE = "该平台安装链未闭合（WinRM 未实现），当前不提供自举包"

#: 已登记、但运行前置条件尚未闭合的平台（契约 :1304-1308：`supported=false` 表示登记
#: 平台尚无完整受支持制品或运行前置条件，此时不得受理安装）。Windows 的 WinRM HTTPS
#: 传输与包内 WinSW 生命周期入口完成实现与验收之前，必须保持 `supported=false`。
UNCLOSED_PLATFORMS = {
    ("windows", "amd64"): (
        "Windows 的 WinRM HTTPS 传输与包内生命周期入口（WinSW）还没完成实现与验收，"
        "本平台暂不受理安装"
    ),
}


def deploy_root() -> Path:
    """`deploy/node-source/` 的绝对路径（仓库根目录下）。"""
    return config.BASE_DIR / "deploy" / "node-source"


def _sums(root: Path) -> dict[str, str]:
    """解析包级 `SHA256SUMS`：`<sha>  <文件名>` 每行一条。缺失/坏行静默跳过。"""
    path = root / SHA256SUMS_NAME
    sums: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return sums
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and len(parts[0]) == 64:
            sums[parts[1].lstrip("*")] = parts[0].lower()
    return sums


def _sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _manifest(platform_dir: Path) -> dict[str, Any]:
    """读平台目录的 `MANIFEST.json`；缺失/坏文件返回空 dict（回退到内置事实）。"""
    path = platform_dir / MANIFEST_NAME
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return {}
    try:
        data = json.loads(text)
    except ValueError:
        log.warning("源码包清单不是合法 JSON：%s", path)
        return {}
    return data if isinstance(data, dict) else {}


def _bundle_facts(key: tuple[str, str], platform_dir: Path) -> tuple[str, list[str], dict[str, str]]:
    """源码包名 / 内容清单 / 运行环境口径：清单优先，内置事实兜底。"""
    fallback = PLATFORM_BUNDLES[key]
    manifest = _manifest(platform_dir)
    artifact = str(manifest.get("artifact") or fallback["artifact"])
    contains = [str(item) for item in (manifest.get("contains") or fallback["contains"])]
    runtime = dict(DEFAULT_RUNTIME)
    declared = manifest.get("runtime")
    if isinstance(declared, dict):
        for field in DEFAULT_RUNTIME:
            if declared.get(field):
                runtime[field] = str(declared[field])
    return artifact, contains, runtime


def plan(node: dict[str, Any], *, root: Path | None = None) -> dict[str, Any]:
    """按节点平台给出源码包与校验元数据（纯函数，不写库、不装任何东西）。"""
    platform = {
        "os": (str(node.get("os")) if node.get("os") else None),
        "arch": (str(node.get("arch")) if node.get("arch") else None),
    }
    if not platform["os"] or not platform["arch"]:
        raise ApiError("node.platform_unset", PLATFORM_UNSET_MESSAGE, data={"platform": platform})

    key = (platform["os"], platform["arch"])
    base = root or deploy_root()
    if key not in PLATFORM_BUNDLES:
        reason = UNSUPPORTED_PLATFORMS.get(key, "该平台未列入源码包矩阵")
        raise ApiError(
            "node.platform_unsupported",
            f"{PLATFORM_UNSUPPORTED_MESSAGE}（{platform['os']} / {platform['arch']}）",
            data={"platform": platform, "reason": reason},
        )

    platform_dir = base / f"{platform['os']}-{platform['arch']}"
    artifact_name, contains, runtime = _bundle_facts(key, platform_dir)
    artifact_path = platform_dir / artifact_name
    available = artifact_path.is_file()
    size: int | None = None
    digest: str | None = None
    if available:
        try:
            size = artifact_path.stat().st_size
            digest = _sums(platform_dir).get(artifact_path.name)
            if digest is None:  # 清单缺失：现场算，绝不返回未校验的包
                digest = _sha256_of(artifact_path)
        except OSError as exc:  # noqa: BLE001 - 读不到就退化成「不可用」
            log.warning("读取源码包失败 %s：%s", artifact_path, exc)
            available = False
            size = None
            digest = None

    # 平台在 `UNCLOSED_PLATFORMS` 里时，即使服务端真有归档也不得报「制品可用」：
    # 契约 `:1304-1308` 的 `supported=false` 已经表示不受理安装，再给 `available=true`
    # 就自相矛盾——用户按它去 install 只会在 `connect_verify` 撞 `os.transport_unavailable`。
    # 因此摘要与大小一并置 null（契约 `:1300` 的 nullable 口径），归档与清单本身仍保留。
    unclosed_note = UNCLOSED_PLATFORMS.get(key)
    if unclosed_note is not None:
        available = False
        size = None
        digest = None

    source_bundle: dict[str, Any] = {
        "artifact": artifact_name,
        "contains": contains,
        "sha256": digest,
        "size_bytes": size,
        "available": available,
    }
    if not available:
        source_bundle["message"] = (
            UNCLOSED_BUNDLE_MESSAGE if unclosed_note is not None else SYSTEM_BUNDLE_MISSING_NOTE
        )

    supported = key not in UNCLOSED_PLATFORMS
    reported_platform: dict[str, Any] = {**platform, "supported": supported}
    if not supported:  # 原因必须给出来，前端与运维据此知道为什么装不了
        reported_platform["reason"] = UNCLOSED_PLATFORMS[key]

    return {
        "node": {
            "id": node.get("id"),
            "name": node.get("name"),
            "os": platform["os"],
            "arch": platform["arch"],
        },
        "platform": reported_platform,
        "source_bundle": source_bundle,
        "runtime": runtime,
    }

# --------------------------------------------------------------------------- #
# Windows 安装链的翻转条件（task-148 / 差异台账第 35 条）
# --------------------------------------------------------------------------- #
#
# 本节**不翻**任何状态：`UNCLOSED_PLATFORMS` 仍在，`plan()` 照旧 `supported=false`。
# 它只回答一个运维问题：还差什么才能把 (windows, amd64) 从那张表里拿掉。答案分三块，
# 缺一不可，且顺序就是把它们接上的顺序：
#   1. WinRM 信任锚登记（`DFC_NODE_WINRM_PINNED_SHA256`）——没登记指纹，任何 Windows
#      目标都连不上（`winrm.load_trust` 抛 os.transport_unavailable）；
#   2. 包内 WinSW 入口的形状与摘要（`deploy/winsw/node-service.xml`）——形状被改过就
#      不能注册服务（`winsw.verify_template`）；
#   3. 真机执行记录（`deploy/evidence/task35-winrm-winlock.md`）——没有它，
#      「WinRM HTTPS 与 WinSW 入口通过验收」只是纸面结论。
#
# 为什么写在 bootstrap 而不是另开模块：翻转条件与 `UNCLOSED_PLATFORMS` 是同一件事的
# 两面，分散到两处就没人对得上；`plan()` 不动，新增只读函数不改变既有响应形状。

#: 真机证据文件（相对仓库根）。模板由 task-148 提供，需在真机上填写执行结果。
WINDOWS_EVIDENCE_RELATIVE = ("deploy", "evidence", "task35-winrm-winlock.md")

#: 证据文件出现这一**整行**才算「真机跑过」。用整行比对而不是「包含」，是因为模板
#: 里本来就会写到这句话（作为填写说明），包含判断会把未执行的模板误判成已执行。
EVIDENCE_DONE_MARKER = "真机执行结论: done"


def windows_chain_status(
    *, environ: dict[str, str] | None = None, root: str | Path | None = None
) -> dict[str, Any]:
    """Windows 安装链（WinRM HTTPS + WinSW 入口）的翻转条件自检。**只读**。

    返回 `{"platform", "supported", "ready", "blocked_by", "checks", "flip_condition"}`；
    `supported` 恒为 False——翻转要人工改常量并留下真机证据，不由本函数自动完成。
    """
    # 局部引入：bootstrap 被 API 层高频导入，winrm/winsw 的依赖按需拉起
    from dfc.services.node import winrm, winsw

    base = Path(root) if root is not None else config.BASE_DIR
    checks: dict[str, dict[str, Any]] = {}
    blocked: list[str] = []

    trust = winrm.trust_status(environ)
    checks["winrm_trust"] = trust
    if not trust.get("configured"):
        blocked.append(f"winrm_trust: {trust.get('reason')}")

    try:
        template = winsw.verify_template(base)
        checks["winsw_template"] = {**template, "verified": True}
    except winrm.WinRmError as exc:
        checks["winsw_template"] = {
            "verified": False,
            "code": exc.code,
            "reason": exc.message,
        }
        blocked.append(f"winsw_template: {exc.message}")

    evidence = base.joinpath(*WINDOWS_EVIDENCE_RELATIVE)
    executed = False
    if not evidence.is_file():
        checks["winlock_evidence"] = {"path": str(evidence), "exists": False}
        blocked.append(f"winlock_evidence: 证据文件缺失（{evidence}）")
    else:
        lines = evidence.read_text(encoding="utf-8").splitlines()
        executed = any(line.strip() == EVIDENCE_DONE_MARKER for line in lines)
        checks["winlock_evidence"] = {
            "path": str(evidence),
            "exists": True,
            "executed": executed,
        }
        if not executed:
            blocked.append(
                "winlock_evidence: 还没有真机执行记录（install/stop/uninstall 未跑过）"
            )

    return {
        "platform": "windows/amd64",
        # 不翻转：真机证据没产生之前，任何自动判定都只是纸面结论。
        "supported": False,
        "ready": not blocked,
        "blocked_by": blocked,
        "checks": checks,
        "flip_condition": (
            "把 deploy/evidence/task35-winrm-winlock.md 的 install/status/stop/uninstall"
            f" 在真机跑完并写上一整行 `{EVIDENCE_DONE_MARKER}`，再从 UNCLOSED_PLATFORMS"
            " 移除 (windows, amd64)"
        ),
    }
