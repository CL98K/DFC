"""`dfc/services/node/bootstrap.py`：按节点平台给出源码包与校验元数据。

口径依据（逐条对应）：

- 契约 `docs/design/接口契约.md:1250-1257`：响应形状
  `{node{id,name,os,arch}, platform{os,arch,supported},
    source_bundle{artifact,contains[],sha256,size_bytes,available[,message]},
    runtime{python_min_version:"3.8.10",dependencies:"user_managed",preflight:"read_only"}}`；
  `contains` 必含 NATS / `dfc_worker.py` / `dfc_report.py` 与固定 OS 生命周期入口；
- 契约 `:1257`：`sha256` 优先服务端清单、否则现算，`size_bytes` 现取，两者都不写死；
- 契约 `:1259`：源包缺失 → `available=false` 且 `sha256`/`size_bytes` 为 `null`，只给安全说明；
- 契约 `:1262-1266`：平台未登记 409 `node.platform_unset`；平台无源码包 400
  `node.platform_unsupported`，不静默降级；
- 契约 `:1260`：不返回安装脚本、命令或任意路径（本模块只给元数据）。

因此本文件不再断言任何 NATS 制品路径/`install.ps1`/`sha256sums` 官方口径——那是旧设计。
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pytest

from dfc.common.errors import ApiError
from dfc.services.node import bootstrap

HEX64 = re.compile(r"^[0-9a-f]{64}$")

#: 契约 `:1257` 的固定运行环境口径，不随平台/清单变化。
EXPECTED_RUNTIME = {
    "python_min_version": "3.8.10",
    "dependencies": "user_managed",
    "preflight": "read_only",
}

#: 契约 `:1256`：源码包必须含 NATS 与两个固定脚本（worker / 上报）。
REQUIRED_CONTAINS = ("NATS", "dfc_worker.py", "dfc_report.py")

#: 契约 `:1256`：固定 OS 生命周期入口（Windows 的 launcher 名由实施方定，见契约同段）。
LIFECYCLE_BY_OS = {
    "linux": ("start.sh", "stop.sh", "uninstall.sh"),
    "windows": ("start.cmd", "stop.cmd", "uninstall.cmd"),
}

#: 契约 `:1259-1260`：source_bundle 只有这些键（不可用时可多一个 message）。
BUNDLE_KEYS = {"artifact", "contains", "sha256", "size_bytes", "available"}


def _node(os: str | None, arch: str | None) -> dict:
    return {"id": "node_x", "name": "worker-1", "os": os, "arch": arch}


def _bundle(
    root: Path,
    os_name: str,
    arch: str,
    *,
    artifact: str | None = None,
    payload: bytes | None = b"fake-source-bundle",
) -> Path:
    """造一份平台目录；`payload=None` 表示归档本体缺失（只有目录与元数据）。"""
    platform_dir = root / f"{os_name}-{arch}"
    platform_dir.mkdir(parents=True, exist_ok=True)
    name = artifact or bootstrap.PLATFORM_BUNDLES[(os_name, arch)]["artifact"]
    if payload is not None:
        (platform_dir / name).write_bytes(payload)
    return platform_dir


def test_plan_windows_amd64_reports_source_bundle(tmp_path: Path):
    """Windows amd64：源码包 + 包内固定 launcher，绝不出现 NATS 官方二进制名。"""
    payload = b"windows-source-bundle"
    _bundle(tmp_path, "windows", "amd64", payload=payload)

    plan = bootstrap.plan(_node("windows", "amd64"), root=tmp_path)

    assert plan["node"] == {
        "id": "node_x",
        "name": "worker-1",
        "os": "windows",
        "arch": "amd64",
    }
    # 契约 `:1304-1308`：Windows 在 WinRM HTTPS 与包内 WinSW 生命周期入口闭合前
    # 必须 `supported=false`（登记了平台，但不受理安装），且要给出可读原因。
    assert plan["platform"] == {
        "os": "windows",
        "arch": "amd64",
        "supported": False,
        "reason": bootstrap.UNCLOSED_PLATFORMS[("windows", "amd64")],
    }
    assert "WinRM" in plan["platform"]["reason"]
    assert plan["runtime"] == EXPECTED_RUNTIME

    bundle = plan["source_bundle"]
    assert set(bundle) == BUNDLE_KEYS | {"message"}
    assert bundle["artifact"] == "dfc-node-source-windows-amd64.tar.gz"
    assert "nats-server" not in bundle["artifact"]
    # 平台未闭合时**不得**报制品可用：有归档也只是「服务端存着」，不受理安装。
    # 否则用户按 `available=true` 去 install，只会在 `connect_verify` 撞
    # `os.transport_unavailable`（WinRM 未实现）。
    assert plan["platform"]["supported"] is False
    assert bundle["available"] is False
    assert bundle["sha256"] is None
    assert bundle["size_bytes"] is None
    assert "安装链未闭合" in bundle["message"]
    assert "WinRM" in bundle["message"]
    for required in REQUIRED_CONTAINS:
        assert required in bundle["contains"]
    for entry in LIFECYCLE_BY_OS["windows"]:
        assert entry in bundle["contains"]
    # 包内固定 launcher（契约 `:1256`：Windows 的 launcher 走包内固定入口）
    assert any("launcher" in item for item in bundle["contains"])


@pytest.mark.parametrize("arch", ["amd64", "arm64"])
def test_plan_linux_platforms_use_arch_source_bundle(tmp_path: Path, arch: str):
    """arm64 必须拿到 arm64 源码包：拿错架构的包在目标机上跑不起来。"""
    payload = f"linux-{arch}-bundle".encode()
    _bundle(tmp_path, "linux", arch, payload=payload)

    plan = bootstrap.plan(_node("linux", arch), root=tmp_path)

    bundle = plan["source_bundle"]
    assert plan["platform"] == {"os": "linux", "arch": arch, "supported": True}
    assert bundle["artifact"] == f"dfc-node-source-linux-{arch}.tar.gz"
    # 对照：Linux 安装链是闭合的，服务端有归档就必须报可用，且摘要是 64 位小写 hex。
    assert plan["platform"]["supported"] is True
    assert bundle["available"] is True
    assert HEX64.match(bundle["sha256"] or "")
    assert bundle["sha256"] == hashlib.sha256(payload).hexdigest()
    assert bundle["size_bytes"] == len(payload)
    for required in REQUIRED_CONTAINS:
        assert required in bundle["contains"]
    for entry in LIFECYCLE_BY_OS["linux"]:
        assert entry in bundle["contains"]


def test_plan_never_returns_commands_scripts_or_paths(tmp_path: Path):
    """契约 `:1260`：只给元数据，不给安装命令/脚本/任意路径。"""
    _bundle(tmp_path, "linux", "amd64")

    plan = bootstrap.plan(_node("linux", "amd64"), root=tmp_path)

    assert set(plan) == {"node", "platform", "source_bundle", "runtime"}
    assert set(plan["source_bundle"]) == BUNDLE_KEYS
    # 不含可执行命令/参数键（旧的 `install_command` 一类）
    for forbidden_key in ("install_command", "command", "commands", "args", "path", "paths"):
        assert forbidden_key not in plan["source_bundle"]
    flat = json.dumps(plan, ensure_ascii=False).lower()
    for forbidden in ("systemd", "winsw", "sudo", " powershell", "cmd.exe"):
        assert forbidden not in flat
    # 任何绝对路径都不该出现在响应里（源码包名与 `contains` 里的相对文件名不算路径）
    assert "/opt/" not in flat and "c:\\" not in flat and "/var/" not in flat


def test_plan_missing_source_bundle_reports_unavailable(tmp_path: Path):
    """源包不在服务端：`available=false` + 说明，摘要与大小一律 null。"""
    (tmp_path / "linux-amd64").mkdir()

    plan = bootstrap.plan(_node("linux", "amd64"), root=tmp_path)

    bundle = plan["source_bundle"]
    assert bundle["available"] is False
    assert bundle["sha256"] is None
    assert bundle["size_bytes"] is None
    assert set(bundle) == BUNDLE_KEYS | {"message"}
    assert isinstance(bundle["message"], str) and bundle["message"].strip()


def test_plan_prefers_manifest_sha256_then_computes(tmp_path: Path):
    """契约 `:1257`：摘要优先取服务端清单；清单缺失才现场算（同一份包结果必须一致）。"""
    payload = b"fake-artifact"
    platform_dir = _bundle(tmp_path, "linux", "amd64", payload=payload)
    name = bootstrap.PLATFORM_BUNDLES[("linux", "amd64")]["artifact"]
    (platform_dir / bootstrap.SHA256SUMS_NAME).write_text(
        f"{'0' * 64}  other-file.tar.gz\n{'0' * 64}  {name}\n",
        encoding="utf-8",
    )

    from_sums = bootstrap.plan(_node("linux", "amd64"), root=tmp_path)["source_bundle"]
    assert from_sums["sha256"] == "0" * 64
    assert from_sums["size_bytes"] == len(payload)

    # 清单删掉 → 现场算，摘要回到真实值（证明不是写死的）
    (platform_dir / bootstrap.SHA256SUMS_NAME).unlink()
    computed = bootstrap.plan(_node("linux", "amd64"), root=tmp_path)["source_bundle"]
    assert computed["sha256"] == hashlib.sha256(payload).hexdigest()


def test_plan_size_bytes_is_measured_not_hardcoded(tmp_path: Path):
    """`size_bytes` 现取：换一份内容不同的包，大小随之变化。"""
    _bundle(tmp_path, "linux", "arm64", payload=b"x" * 17)
    small = bootstrap.plan(_node("linux", "arm64"), root=tmp_path)["source_bundle"]
    assert small["size_bytes"] == 17

    _bundle(tmp_path, "linux", "arm64", payload=b"y" * 4096)
    bigger = bootstrap.plan(_node("linux", "arm64"), root=tmp_path)["source_bundle"]
    assert bigger["size_bytes"] == 4096
    assert HEX64.match(bigger["sha256"] or "")


def test_plan_uses_server_manifest_when_present(tmp_path: Path):
    """服务端清单是该平台的权威事实：包名/内容以清单为准。"""
    platform_dir = tmp_path / "linux-amd64"
    platform_dir.mkdir()
    (platform_dir / bootstrap.MANIFEST_NAME).write_text(
        json.dumps(
            {
                "artifact": "dfc-node-source-linux-amd64-custom.tar.gz",
                "contains": ["NATS", "dfc_worker.py", "dfc_report.py", "start.sh"],
                "runtime": {"python_min_version": "3.9.0"},
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    unavailable = bootstrap.plan(_node("linux", "amd64"), root=tmp_path)["source_bundle"]
    assert unavailable["artifact"] == "dfc-node-source-linux-amd64-custom.tar.gz"
    assert unavailable["contains"] == ["NATS", "dfc_worker.py", "dfc_report.py", "start.sh"]
    # 清单里的包名只是元数据，本体不存在仍然是不可用
    assert unavailable["available"] is False


@pytest.mark.parametrize(("os_name", "arch"), [(None, None), ("linux", None), (None, "amd64")])
def test_plan_platform_unset_is_409(os_name, arch):
    """平台未知就不猜：迁移 `0015` 对存量节点同样留 NULL（契约 `:1262`）。"""
    with pytest.raises(ApiError) as excinfo:
        bootstrap.plan(_node(os_name, arch))

    assert excinfo.value.err == "node.platform_unset"
    assert excinfo.value.http_status == 409


def test_plan_windows_arm64_unsupported():
    """没有 Windows arm64 源码包，不得降级成 amd64（契约 `:1264`）。"""
    with pytest.raises(ApiError) as excinfo:
        bootstrap.plan(_node("windows", "arm64"))

    assert excinfo.value.err == "node.platform_unsupported"
    assert excinfo.value.http_status == 400
    assert excinfo.value.data["platform"] == {"os": "windows", "arch": "arm64"}
    assert excinfo.value.data["reason"]
