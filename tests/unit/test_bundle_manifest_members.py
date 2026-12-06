"""S1 / S5 / S6：仓库内**真实**自举源码包的自洽性（不是造假包）。

`W-NODE-BUNDLE-OFFLINE` 的判据要求「源码包传输、固定入口、包内组件齐全」。在**没有隔离
离线目标机**的前提下，能机器验证的只有「控制面手里的这三个归档本身是否自洽」：

1. 归档本体：`stat().st_size` == `MANIFEST.json` 的 `artifact_size_bytes`，且 sha256 ==
   `artifact_sha256` == 同目录 `SHA256SUMS` 里那一行（契约 §9.6 的单一真相）；
2. 包内组件齐全性：`MANIFEST.json` 的 `files[]` 与归档实际成员**集合完全相等**
   （缺一个、多一个都红），逐成员 size 与 sha256 与包内**实际字节**一致
   （linux 11/11、windows 12/12）；
3. 执行器侧读包函数确实读的是这些字节：`executor._bundle_member_bytes()` 取出的两个
   启动器 == 归档内成员 == 工作目录里同名的源文件；`executor.bundle_members()` 的投送
   清单包含 `node-source/<artifact>` 原包与官方校验和。

本文件**只读** `deploy/node-source/`，不写任何文件、不连数据库、不起 HTTP。

边界（必须如实）：这些断言证明的是「控制面侧的包自洽，执行器不会投送不可信的包」。
它**不能**证明「离线目标机上装得起来」——那需要一台无外网、不挂控制端源码树的机器，
`W-NODE-BUNDLE-OFFLINE` 因此仍保持 unrun（见 `docs/impl/文档与实现差异.md` D-174）。

真 bug（若归档与清单不一致）应 `pytest.fail` 并说清缺哪个成员，**不许 skip**：skip 会让
「包坏了」看起来像「没跑」。
"""

from __future__ import annotations

import hashlib
import json
import re
import tarfile
import zipfile
from pathlib import Path
from typing import Any

import pytest

from dfc import config
from dfc.services.node import bootstrap, executor

#: (os, arch, 成员数)。成员数是判据里的硬数字：linux 11、windows 12。
#: 2026-11-30：task-209 给三平台各加了一个固定 `dfc_preflight.py`（启动前只读预检，
#: 见 `deploy/README.md` 与 `dfc/cli/reporter.py` 的 environment_check），`gen_manifest.py`
#: 已重建 MANIFEST.json/SHA256SUMS，归档成员数因此各 +1（原 9/9/10 已成过时数字）。
#: 2026-12-06：WinSW 三服务支持需要卸载脚本，windows 包新增 `uninstall.cmd`，归档与清单同为 12 项（linux 仍 11 项）。
PLATFORMS = [
    pytest.param("linux", "amd64", 11, id="linux-amd64"),
    pytest.param("linux", "arm64", 11, id="linux-arm64"),
    pytest.param("windows", "amd64", 12, id="windows-amd64"),
]

#: 判据要求包内必须能落位的两个启动器（`executor.BUNDLE_MEMBER_FILES` 的独立复述）。
LAUNCHERS = ("dfc_worker.py", "dfc_report.py")


# --------------------------------------------------------------------------- #
# 读包工具（只做 IO，不复刻 `MANIFEST.json` 的语义）
# --------------------------------------------------------------------------- #
def _platform_dir(os_name: str, arch: str) -> Path:
    return Path(str(bootstrap.deploy_root())) / f"{os_name}-{arch}"


def _manifest(os_name: str, arch: str) -> dict[str, Any]:
    path = _platform_dir(os_name, arch) / bootstrap.MANIFEST_NAME
    assert path.is_file(), f"缺少清单 {path}：源包目录必须是真归档 + 清单 + SHA256SUMS 三件套"
    return json.loads(path.read_text(encoding="utf-8"))


def _sums(os_name: str, arch: str) -> dict[str, str]:
    """解析 `SHA256SUMS`（`<sha256>  <name>` 或 `<sha256> *<name>`，GNU 两种写法都认）。"""
    path = _platform_dir(os_name, arch) / bootstrap.SHA256SUMS_NAME
    assert path.is_file(), f"缺少包级校验清单 {path}"
    result: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        match = re.match(r"^([0-9a-fA-F]{64})\s+\*?(.+)$", line)
        assert match, f"{path} 里有无法解析的行：{line!r}（只认 `<sha256>  <文件名>`）"
        result[match.group(2).strip()] = match.group(1).lower()
    return result


def _archive(os_name: str, arch: str) -> Path:
    """归档本体。缺失时 `pytest.fail` —— 本卡的判据就是「真归档自洽」，没有归档无法替代。"""
    manifest = _manifest(os_name, arch)
    path = _platform_dir(os_name, arch) / str(manifest["artifact"])
    if not path.is_file():
        pytest.fail(
            f"{os_name}/{arch} 的自举源码包归档不存在：{path}。"
            "本用例断言的是仓库内真实归档的自洽性，不接受 skip、也不允许用假包替代；"
            "请先补齐归档（deploy/node-source 下应同时有归档、MANIFEST.json、SHA256SUMS）"
        )
    return path


def _sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _archive_members(path: Path) -> dict[str, tuple[int, str]]:
    """归档内每个**文件**成员 → (size, sha256)。目录成员不计（清单里也没有目录）。"""
    members: dict[str, tuple[int, str]] = {}
    if path.name.lower().endswith(".zip"):
        with zipfile.ZipFile(path) as archive:
            for info in archive.infolist():
                if info.is_dir():
                    continue
                payload = archive.read(info)
                members[info.filename] = (len(payload), hashlib.sha256(payload).hexdigest())
        return members
    with tarfile.open(path, "r:*") as archive:
        for member in archive.getmembers():
            if not member.isfile():
                continue
            stream = archive.extractfile(member)
            assert stream is not None, f"归档成员 {member.name} 读不出内容"
            payload = stream.read()
            members[member.name] = (len(payload), hashlib.sha256(payload).hexdigest())
    return members


def _read_member(path: Path, name: str) -> bytes:
    """读归档内单个文件成员的字节（`tar.gz` 与 `zip` 都认，对齐 `_bundle_member_bytes` 的口径）。"""
    if path.name.lower().endswith(".zip"):
        with zipfile.ZipFile(path) as archive:
            return archive.read(name)
    with tarfile.open(path, "r:*") as archive:
        stream = archive.extractfile(name)
        assert stream is not None, f"归档 {path.name} 里读不出成员 {name}"
        return stream.read()


def _assert_manifest_files_present(manifest: dict[str, Any], where: str) -> None:
    assert isinstance(manifest.get("files"), list) and manifest["files"], (
        f"{where} 的 MANIFEST.json 缺少 files[]：没有逐成员摘要就无法核对包内组件齐全性"
    )
    for entry in manifest["files"]:
        for key in ("path", "size_bytes", "sha256"):
            assert entry.get(key) not in (None, ""), f"{where} 的 files[] 条目缺 {key}：{entry!r}"


# --------------------------------------------------------------------------- #
# 1. 归档本体：大小与摘要三角一致
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_archive_digest_matches_manifest_and_package_sums(os_name, arch, member_count):
    """归档 size/sha == `MANIFEST.json` 声明 == `SHA256SUMS` 那一行（三处同一事实）。"""
    path = _archive(os_name, arch)
    manifest = _manifest(os_name, arch)
    sums = _sums(os_name, arch)

    actual_size = path.stat().st_size
    actual_digest = _sha256_of(path)
    declared_digest = str(manifest["artifact_sha256"]).lower()

    assert manifest["artifact"] == path.name, (
        f"{os_name}/{arch}：清单写的归档名 {manifest['artifact']!r} 与实际文件 {path.name!r} 不一致"
    )
    assert actual_size == int(manifest["artifact_size_bytes"]), (
        f"{os_name}/{arch}：归档实际 {actual_size} 字节，清单声明 {manifest['artifact_size_bytes']} 字节"
    )
    assert len(declared_digest) == 64, f"{os_name}/{arch}：清单里的 artifact_sha256 不是 64 位十六进制"
    assert actual_digest == declared_digest, (
        f"{os_name}/{arch}：归档实际 sha256 {actual_digest} 与清单声明 {declared_digest} 不一致"
    )
    assert sums.get(path.name) == declared_digest, (
        f"{os_name}/{arch}：SHA256SUMS 里 {path.name} 的摘要（{sums.get(path.name)}）"
        f"与清单声明（{declared_digest}）不一致；包级校验清单与清单文件必须同一口径"
    )


# --------------------------------------------------------------------------- #
# 2. 包内组件齐全性：files[] 与归档成员一一对应
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_manifest_files_match_archive_members_exactly(os_name, arch, member_count):
    """成员集合完全相等：缺一个（包不完整）或多一个（未登记，无人校验）都算不一致。"""
    manifest = _manifest(os_name, arch)
    _assert_manifest_files_present(manifest, f"{os_name}/{arch}")
    declared = {str(entry["path"]) for entry in manifest["files"]}
    actual = set(_archive_members(_archive(os_name, arch)))

    missing = sorted(declared - actual)
    extra = sorted(actual - declared)
    assert not missing, f"{os_name}/{arch}：清单声明了但归档里没有的成员：{missing}"
    assert not extra, f"{os_name}/{arch}：归档里有但清单未登记的成员：{extra}"
    assert len(actual) == member_count, (
        f"{os_name}/{arch}：归档实际 {len(actual)} 个文件成员，判据要求 {member_count} 个：{sorted(actual)}"
    )


@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_manifest_member_sizes_and_digests_match_archive_bytes(os_name, arch, member_count):
    """逐成员：清单里的 size_bytes / sha256 与包内**实际字节**一致。"""
    manifest = _manifest(os_name, arch)
    _assert_manifest_files_present(manifest, f"{os_name}/{arch}")
    members = _archive_members(_archive(os_name, arch))

    mismatched: list[str] = []
    for entry in manifest["files"]:
        name = str(entry["path"])
        assert name in members, f"{os_name}/{arch}：归档里没有清单声明的成员 {name}"
        size, digest = members[name]
        expected_size = int(entry["size_bytes"])
        expected_digest = str(entry["sha256"]).lower()
        if size != expected_size:
            mismatched.append(f"{name}: size 期望 {expected_size} 实际 {size}")
        if digest != expected_digest:
            mismatched.append(f"{name}: sha256 期望 {expected_digest} 实际 {digest}")
    assert not mismatched, f"{os_name}/{arch}：成员摘要与包内字节不一致：{mismatched}"


@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_archive_contains_both_launchers_and_official_sums(os_name, arch, member_count):
    """判据里的「包内组件齐全」落到实处：两个启动器 + 包级校验清单 + NATS 制品都在包里。"""
    manifest = _manifest(os_name, arch)
    members = set(_archive_members(_archive(os_name, arch)))
    nats_asset = str(manifest["nats"]["asset"])

    for name in LAUNCHERS:
        assert name in members, f"{os_name}/{arch}：归档缺少启动器 {name}：{sorted(members)}"
    assert bootstrap.SHA256SUMS_NAME in members, f"{os_name}/{arch}：归档里没有包级 SHA256SUMS"
    assert f"dist/{nats_asset}" in members, (
        f"{os_name}/{arch}：归档里没有本次安装要用的 NATS 制品 dist/{nats_asset}"
    )
    # 归档自带的 SHA256SUMS 是 NATS 官方发布清单（全平台一张表），目标机解压前要用它核对
    # 本次安装的制品；它必须覆盖 `dist/` 里那一个，且摘要与清单声明、控制面同角色文件一致。
    inner = _read_member(_archive(os_name, arch), bootstrap.SHA256SUMS_NAME).decode("utf-8")
    inner_digests = {line.split()[-1].lstrip("*"): line.split()[0].lower() for line in inner.splitlines() if line.strip()}
    assert nats_asset in inner_digests, (
        f"{os_name}/{arch}：归档内 SHA256SUMS 没有 {nats_asset}，目标机解压前无法核对制品完整性"
    )
    assert inner_digests[nats_asset] == str(manifest["nats"]["sha256"]).lower(), (
        f"{os_name}/{arch}：归档内 SHA256SUMS 里 {nats_asset} 的摘要与 MANIFEST.nats.sha256 不一致"
    )
    shipped = Path(str(config.BASE_DIR)) / "deploy" / "nats" / "dist" / nats_asset
    if shipped.is_file():
        assert _sha256_of(shipped) == inner_digests[nats_asset], (
            f"{os_name}/{arch}：控制面 deploy/nats/dist/{nats_asset} 与包内官方摘要不一致"
        )


# --------------------------------------------------------------------------- #
# 3. 执行器侧真函数读的确实是这些字节
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_bundle_member_bytes_returns_launcher_bytes_from_the_archive(os_name, arch, member_count):
    """`_bundle_member_bytes()` 取出的启动器 == 归档成员字节 == 工作目录同名源文件。"""
    path = _archive(os_name, arch)
    manifest = _manifest(os_name, arch)
    bundle = executor.SourceBundle(
        artifact=path.name,
        path=path,
        sha256=str(manifest["artifact_sha256"]),
        size_bytes=int(manifest["artifact_size_bytes"]),
        contains=tuple(str(item) for item in manifest.get("contains") or ()),
    )

    payloads = executor._bundle_member_bytes(bundle)

    assert set(payloads) == set(LAUNCHERS), (
        f"{os_name}/{arch}：执行器只摊平 {sorted(payloads)}，应为 {sorted(LAUNCHERS)}"
    )
    members = _archive_members(path)
    for name, payload in payloads.items():
        assert payload, f"{os_name}/{arch}：{name} 取出来是空文件"
        assert hashlib.sha256(payload).hexdigest() == members[name][1], (
            f"{os_name}/{arch}：执行器取出的 {name} 字节与归档成员不一致"
        )
        source = _platform_dir(os_name, arch) / name
        if source.is_file():
            assert payload == source.read_bytes(), (
                f"{os_name}/{arch}：执行器取出的 {name} 与工作目录里的同名源文件不一致"
            )


@pytest.mark.parametrize("os_name,arch,member_count", PLATFORMS)
def test_bundle_members_ships_original_archive_and_official_checksums(os_name, arch, member_count):
    """投送清单：原包 + 官方校验和 + NATS 制品 + 两个启动器，路径都在固定目录下。"""
    path = _archive(os_name, arch)
    manifest = _manifest(os_name, arch)
    bundle = executor.SourceBundle(
        artifact=path.name,
        path=path,
        sha256=str(manifest["artifact_sha256"]),
        size_bytes=int(manifest["artifact_size_bytes"]),
        contains=(),
    )

    members = dict(executor.bundle_members(bundle, os_name=os_name, arch=arch))

    nats_root = Path(str(config.BASE_DIR)) / "deploy" / "nats"
    assert members[bootstrap.SHA256SUMS_NAME] == nats_root / bootstrap.SHA256SUMS_NAME
    asset = Path(str(bootstrap.PLATFORM_ARTIFACTS[(os_name, arch)]["artifact"])).name
    assert members[f"dist/{asset}"] == nats_root / "dist" / asset
    assert members[f"node-source/{path.name}"] == path, (
        "投送清单必须以清单声明的原包为准，而不是「目录里有什么就传什么」"
    )
    for name in LAUNCHERS:
        assert isinstance(members[name], bytes), f"{name} 应直接以字节投送（不落临时文件）"
    assert (nats_root / bootstrap.SHA256SUMS_NAME).is_file(), (
        f"控制面缺少 {nats_root / bootstrap.SHA256SUMS_NAME}，安装受理与投送都无法确定官方摘要"
    )
    assert (nats_root / "dist" / asset).is_file(), f"控制面缺少 NATS 制品 {asset}"


# --------------------------------------------------------------------------- #
# 4. 两个平台的正向 + 未闭合平台的 fail-closed
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("os_name,arch", [("linux", "amd64"), ("linux", "arm64")])
def test_resolve_source_bundle_agrees_with_the_manifest(os_name, arch):
    """`resolve_source_bundle` 的路径与摘要来自 `bootstrap.plan`，与清单逐项相等。"""
    manifest = _manifest(os_name, arch)
    bundle = executor.resolve_source_bundle(None, os_name=os_name, arch=arch)

    assert bundle.artifact == str(manifest["artifact"])
    assert bundle.sha256 == str(manifest["artifact_sha256"]).lower()
    assert bundle.size_bytes == int(manifest["artifact_size_bytes"])
    assert bundle.path == _platform_dir(os_name, arch) / str(manifest["artifact"])
    assert bundle.path.is_file()
    assert set(LAUNCHERS) <= set(bundle.contains), (
        f"{os_name}/{arch}：source_bundle.contains 没有声明启动器：{bundle.contains}"
    )


def test_resolve_source_bundle_refuses_windows_while_platform_is_unclosed():
    """Windows amd64 在 `UNCLOSED_PLATFORMS` 里 ⇒ 即使归档在，也不提供自举（fail closed）。"""
    path = _archive("windows", "amd64")
    assert path.is_file(), "本机 windows-amd64 归档存在，这条断言才有意义"
    assert ("windows", "amd64") in bootstrap.UNCLOSED_PLATFORMS, (
        "Windows amd64 只有在安装链未闭合时才必须 fail closed；"
        "若这里变了，说明设计口径改了，需重新评估本用例"
    )

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.resolve_source_bundle(None, os_name="windows", arch="amd64")

    error = exc_info.value
    assert error.code == "os.transport_unavailable", error
    assert error.state == "failed", error
    assert "available=false" in str(error), error
    assert "不会假装成功" in str(error), error
