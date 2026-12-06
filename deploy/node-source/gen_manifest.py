#!/usr/bin/env python3
"""生成 deploy/node-source/<平台>/ 下的自足源码包归档与 MANIFEST.json。

设计判据：
- docs/design/部署与运维.md §2.2：节点安装包是**未编译源码包**，含 NATS、dfc_worker.py、
  dfc_report.py 与固定生命周期入口；DFC 不编译/构建源码、不装/更新 Python 与依赖。
- docs/design/接口契约.md §9.6 bootstrap：source_bundle 是唯一版本化安装制品，须自足包含
  NATS、dfc_worker.py、dfc_report.py、dfc-servicectl 与固定 OS 生命周期入口，**不依赖控制端
  源码树或源码树 PYTHONPATH**；元数据 {artifact, contains, sha256, size_bytes, available}，
  sha256/size_bytes 反映本地真实文件，**不在代码里写死**。

归档成员（Linux 平台产物 `dfc-node-source-<os>-<arch>.tar.gz`）：

    dfc-servicectl            节点本机固件（deploy/servicectl/dfc-servicectl）
    dfc_worker.py             随包启动器（deploy/node-source/<平台>/）
    dfc_report.py             随包启动器（同上）
    dfc_preflight.py          固定只读预检（同上；设计收口表 D-241 / 契约 `:1852`）
    start.sh/stop.sh/uninstall.sh   固定生命周期入口（同上）
    conf/nats-linux.conf      NATS 配置模板（deploy/nats/conf/）
    SHA256SUMS                NATS 官方校验清单（deploy/nats/）
    dist/<NATS 制品>          官方 NATS 发行包（deploy/nats/dist/）

`dfc/store/migrations/**` 不进包：节点不跑迁移，迁移由控制面 apply。
清单里的 `contains`/`files`/`sha256`/`size_bytes` 全部按归档成员现算；
归档按字节确定性（成员顺序固定、mtime=0、uid/gid=0、gzip mtime=0），因此 `--check` 能在
不写盘的前提下复算出同一份清单。

Windows/amd64 目前**不产归档**：契约 §9.6 要求 WinRM HTTPS 与包内 WinSW 生命周期入口实现并
验收后才可 `supported=true`，在闭合前 bootstrap 给 `supported=false`、`available=false`，
清单仍描述该平台登记的文件（不存在时如实留空）。

用法（仓库根目录）：
    python deploy/node-source/gen_manifest.py            # 写三个平台的归档与 MANIFEST.json
    python deploy/node-source/gen_manifest.py --check    # 只核对，不一致则退出码 1
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import sys
import tarfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOT = Path(__file__).resolve().parent
NATS_ROOT = REPO_ROOT / "deploy" / "nats"
SERVICECTL_ROOT = REPO_ROOT / "deploy" / "servicectl"
NATS_VERSION = "2.12.14"
PYTHON_MIN = "3.8.10"

#: 平台 → 随包下发的本机固件文件名（源在 deploy/servicectl/）。
SERVICECTL_FILES = {
    "linux": "dfc-servicectl",
    "windows": "dfc-servicectl.cmd",
}

#: 平台 → NATS 配置模板文件名（源在 deploy/nats/conf/）。
NATS_CONF_FILES = {
    "linux": "nats-linux.conf",
    "windows": "nats-windows.conf",
}

PLATFORMS = (
    {
        "os": "linux",
        "arch": "amd64",
        "archive": True,
        "entrypoints": {
            "install": "start.sh",
            "start": "start.sh",
            "stop": "stop.sh",
            "uninstall": "uninstall.sh",
        },
        "files": (
            ("start.sh", "0755"),
            ("stop.sh", "0755"),
            ("uninstall.sh", "0755"),
            ("dfc_worker.py", "0644"),
            ("dfc_report.py", "0644"),
            ("dfc_preflight.py", "0644"),
            ("dfc_budget.py", "0644"),
        ),
        "extra_contains": (
            "start.sh",
            "stop.sh",
            "uninstall.sh",
            "dfc_preflight.py",
            "dfc_budget.py",
        ),
        "nats_binary": "nats-server",
    },
    {
        "os": "linux",
        "arch": "arm64",
        "archive": True,
        "entrypoints": {
            "install": "start.sh",
            "start": "start.sh",
            "stop": "stop.sh",
            "uninstall": "uninstall.sh",
        },
        "files": (
            ("start.sh", "0755"),
            ("stop.sh", "0755"),
            ("uninstall.sh", "0755"),
            ("dfc_worker.py", "0644"),
            ("dfc_report.py", "0644"),
            ("dfc_preflight.py", "0644"),
            ("dfc_budget.py", "0644"),
        ),
        "extra_contains": (
            "start.sh",
            "stop.sh",
            "uninstall.sh",
            "dfc_preflight.py",
            "dfc_budget.py",
        ),
        "nats_binary": "nats-server",
    },
    {
        "os": "windows",
        "arch": "amd64",
        # 契约 §9.6：WinRM HTTPS 与包内 WinSW 生命周期入口未闭合前不产可用制品。
        # 归档本体照 linux 同一套确定性规则打包（`deploy/nats/dist/` 里确有 windows-amd64
        # 的 NATS 发行包，摘要与 SHA256SUMS 一致），因此这里如实产出并现算 sha256/size；
        # 平台是否受理由 `dfc/services/node/bootstrap.py` 的 `UNCLOSED_PLATFORMS` 表达
        # （windows/amd64 仍 `supported=false`），不靠缺归档来暗示。
        "archive": True,
        "entrypoints": {
            "install": "start.cmd",
            "start": "start.cmd",
            "stop": "stop.cmd",
            "uninstall": "uninstall.cmd",
        },
        "files": (
            ("start.cmd", "0755"),
            ("stop.cmd", "0755"),
            ("uninstall.cmd", "0755"),
            ("dfc_node.ps1", "0644"),
            ("dfc_worker.py", "0644"),
            ("dfc_report.py", "0644"),
            ("dfc_preflight.py", "0644"),
            ("dfc_budget.py", "0644"),
        ),
        "extra_contains": (
            "dfc_preflight.py",
            "dfc_budget.py",
            "start.cmd",
            "stop.cmd",
            "uninstall.cmd",
            "dfc_node.ps1 (windows-fixed-launcher)",
        ),
        "nats_binary": "nats-server.exe",
    },
)

#: 版本文件的 mtime 一律归零，归档因此与生成时刻无关。
FIXED_MTIME = 0


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def nats_sums() -> dict[str, str]:
    """读 deploy/nats/SHA256SUMS（`<sha>  <文件名>` 两段格式）。"""
    sums: dict[str, str] = {}
    with (NATS_ROOT / "SHA256SUMS").open("r", encoding="utf-8") as handle:
        for line in handle:
            parts = line.split()
            if len(parts) == 2:
                sums[parts[1].lstrip("*")] = parts[0].lower()
    return sums


def nats_asset(os_name: str, arch: str) -> str:
    suffix = "zip" if os_name == "windows" else "tar.gz"
    return f"nats-server-v{NATS_VERSION}-{os_name}-{arch}.{suffix}"


def platform_dir(platform: dict) -> Path:
    return SOURCE_ROOT / f"{platform['os']}-{platform['arch']}"


def bundle_members(platform: dict) -> list[tuple[str, Path, str]]:
    """归档成员：`(归档内路径, 磁盘源文件, 八进制权限)`，顺序固定。

    成员只来自两处固定位置：该平台目录里的源码与生命周期脚本、`deploy/servicectl`、
    `deploy/nats/{conf,SHA256SUMS,dist}`。不接受外部路径，也不含任何仓库内其他文件。
    """
    directory = platform_dir(platform)
    os_name = platform["os"]
    servicectl = SERVICECTL_FILES[os_name]
    conf = NATS_CONF_FILES[os_name]
    asset = nats_asset(os_name, platform["arch"])
    members: list[tuple[str, Path, str]] = [(servicectl, SERVICECTL_ROOT / servicectl, "0755")]
    for name, mode in platform["files"]:
        members.append((name, directory / name, mode))
    members.append((f"conf/{conf}", NATS_ROOT / "conf" / conf, "0644"))
    members.append(("SHA256SUMS", NATS_ROOT / "SHA256SUMS", "0644"))
    members.append((f"dist/{asset}", NATS_ROOT / "dist" / asset, "0644"))
    return members


def bundle_bytes(platform: dict) -> bytes:
    """按确定性规则打 tar.gz（成员顺序固定、mtime=0、uid/gid=0、gzip mtime=0）。"""
    members = bundle_members(platform)
    payloads: list[tuple[str, bytes, str]] = []
    for arcname, source, mode in members:
        if not source.is_file():
            raise SystemExit(f"缺少要打包的文件：{source}（归档成员 {arcname}）")
        payload = source.read_bytes()
        if not payload:
            raise SystemExit(f"{source} 是空文件；不把空文件打进源码包")
        payloads.append((arcname, payload, mode))

    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", compresslevel=9, mtime=0) as gzip_handle:
        with tarfile.open(fileobj=gzip_handle, mode="w", format=tarfile.GNU_FORMAT) as archive:
            for arcname, payload, mode in payloads:
                info = tarfile.TarInfo(arcname)
                info.size = len(payload)
                info.mtime = FIXED_MTIME
                info.mode = int(mode, 8)
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.type = tarfile.REGTYPE
                archive.addfile(info, io.BytesIO(payload))
    return buffer.getvalue()


def _file_entries(entries: list[tuple[str, Path, str]]) -> list[dict]:
    files = []
    for name, path, mode in entries:
        if not path.is_file():
            raise SystemExit(f"缺少文件：{path}")
        files.append(
            {
                "path": name,
                "sha256": sha256_file(path),
                "size_bytes": path.stat().st_size,
                "mode": mode,
            }
        )
    return files


def build(platform: dict) -> tuple[dict, bytes | None]:
    """算出该平台的清单与归档字节（都是现算；归档不存在时第二项为 None）。"""
    directory = platform_dir(platform)
    if not directory.is_dir():
        raise SystemExit(f"缺少目录：{directory}")

    asset = nats_asset(platform["os"], platform["arch"])
    asset_path = NATS_ROOT / "dist" / asset
    sums = nats_sums()
    if asset not in sums:
        raise SystemExit(f"deploy/nats/SHA256SUMS 里没有 {asset}")
    if not asset_path.is_file():
        raise SystemExit(f"缺少 NATS 制品：{asset_path}")
    actual = sha256_file(asset_path)
    if actual != sums[asset]:
        raise SystemExit(f"{asset} 的 sha256 与 SHA256SUMS 不一致：实际 {actual}")

    artifact = f"dfc-node-source-{platform['os']}-{platform['arch']}.tar.gz"
    servicectl = SERVICECTL_FILES[platform["os"]]
    contains = [
        "NATS",
        SERVICECTL_FILES[platform["os"]],
        "dfc_worker.py",
        "dfc_report.py",
        *platform["extra_contains"],
    ]

    payload: bytes | None = None
    if platform["archive"]:
        entries = bundle_members(platform)
        payload = bundle_bytes(platform)
        contains.extend([f"conf/{NATS_CONF_FILES[platform['os']]}", "SHA256SUMS", f"dist/{asset}"])
        files = _file_entries(entries)
        artifact_sha256: str | None = sha256_bytes(payload)
        artifact_size: int | None = len(payload)
    else:
        # 不产归档的平台：清单如实描述登记的源码文件，归档相关字段留 null（不假装有制品）。
        entries = [(servicectl, SERVICECTL_ROOT / servicectl, "0755")]
        entries.extend((name, directory / name, mode) for name, mode in platform["files"])
        files = _file_entries(entries)
        artifact_sha256 = None
        artifact_size = None

    manifest = {
        "format": 1,
        "artifact": artifact,
        "artifact_sha256": artifact_sha256,
        "artifact_size_bytes": artifact_size,
        "platform": {"os": platform["os"], "arch": platform["arch"]},
        "runtime": {
            "python_min_version": PYTHON_MIN,
            "dependencies": "user_managed",
            "preflight": "read_only",
        },
        "nats": {
            "version": NATS_VERSION,
            "asset": asset,
            "source": f"deploy/nats/dist/{asset}",
            "binary": platform["nats_binary"],
            "sha256": sums[asset],
            "size_bytes": asset_path.stat().st_size,
        },
        "entrypoints": platform["entrypoints"],
        "contains": contains,
        "files": files,
    }
    return manifest, payload


def render(manifest: dict) -> str:
    return json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False) + "\n"


def sums_text(manifest: dict) -> str:
    if not manifest["artifact_sha256"]:
        return ""
    return f"{manifest['artifact_sha256']}  {manifest['artifact']}\n"


def main(argv: list[str]) -> int:
    check_only = "--check" in argv
    status = 0
    for platform in PLATFORMS:
        directory = platform_dir(platform)
        manifest, payload = build(platform)
        artifact_path = directory / manifest["artifact"]
        sums_path = directory / "SHA256SUMS"
        manifest_path = directory / "MANIFEST.json"
        expected = {
            manifest_path: render(manifest),
            sums_path: sums_text(manifest),
        }
        if check_only:
            for path, text in expected.items():
                if not text:
                    if path.is_file():
                        print(f"不一致：{path} 存在，但该平台不做归档（请删掉它）")
                        status = 1
                    continue
                current = path.read_text(encoding="utf-8") if path.is_file() else None
                if current != text:
                    print(f"不一致：{path}（请重新运行 gen_manifest.py）")
                    status = 1
                    continue
                print(f"一致：{path}")
            if payload is not None:
                if not artifact_path.is_file():
                    print(f"不一致：{artifact_path} 不存在（请重新运行 gen_manifest.py）")
                    status = 1
                elif sha256_file(artifact_path) != manifest["artifact_sha256"]:
                    print(f"不一致：{artifact_path} 的 sha256 与清单不符（请重新运行 gen_manifest.py）")
                    status = 1
                else:
                    print(f"一致：{artifact_path}")
            elif artifact_path.is_file():
                print(f"不一致：{artifact_path} 存在，但该平台不做归档")
                status = 1
            continue
        for path, text in expected.items():
            if text and (not path.is_file() or path.read_text(encoding="utf-8") != text):
                path.write_text(text, encoding="utf-8")
                print(f"已写入：{path}")
        if payload is not None:
            artifact_path.write_bytes(payload)
            print(f"已写入：{artifact_path}（{len(payload)} 字节）")
    return status


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
