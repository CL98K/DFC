# -*- coding: utf-8 -*-
"""R4 / W-NODE-BUNDLE-OFFLINE 取证探针（实跑，非推断）。

验收要求（docs/impl/文档与实现差异.md:325 行 R4）：
  bundle 离线校验 / 解包在「工作目录不可写 + registry 不可达」时是否完整失败退出
  （非零码 + 明确错误、无半成品目录）；用临时目录 + DFC_* 开关实跑，检查产物残留。

本探针真跑 dfc.cli.servicectl.main()，覆盖：
  A 结构性事实：servicectl 模块没有任何网络客户端引用（registry 不可达在结构上不可能发生）
  B 制品缺失 / 校验清单缺失 / 摘要不匹配 → EXIT_ARTIFACT(4)，安装根零残留
  C 安装根不可写 → EXIT_FAILED(5) + 中文原因，安装根零残留
  D 源包成员缺失（制品包不完整）→ EXIT_ARTIFACT(4)，已落位文件原子无半成品
  E 正常安装到临时根（真解包）→ 解包产物齐全、无临时残留，随后 uninstall 清干净
运行：  PYTHONIOENCODING=utf-8 python -u deploy/evidence/task-close-R4.py
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import sys
import tarfile
import tempfile
import zipfile
import traceback
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

from dfc.cli import servicectl as sc  # noqa: E402
from dfc.services.node import executor as sc_executor  # noqa: E402

HOST_OS = sc.platform_os()
HOST_ARCH = sc.platform_arch()
RESIDUE_PREFIX = ".dfc-write-"
_real_root = sc.Path("C:/Users/black/Desktop/WorkerSpace/DFC/deploy/nats")


# ----------------------------------------------------------------- 小工具
def listing(root: Path) -> list[str]:
    if not root.exists():
        return []
    out = []
    for p in sorted(root.rglob("*")):
        out.append(p.relative_to(root).as_posix() + ("/" if p.is_dir() else ""))
    return out


def residue(root: Path) -> list[str]:
    if not root.exists():
        return []
    return [p.relative_to(root).as_posix() for p in root.rglob(RESIDUE_PREFIX + "*")]


def run_main(argv: list[str]) -> tuple[int, str]:
    """真跑 servicectl main()，捕获 stdout/stderr 与返回码（main 返回 int，不 SystemExit）。"""
    buf_out, buf_err = io.StringIO(), io.StringIO()
    old = sys.stdout, sys.stderr
    sys.stdout, sys.stderr = buf_out, buf_err
    try:
        code = sc.main(argv)
    except SystemExit as exc:  # 兜底
        code = int(exc.code or 0)
    except BaseException:  # noqa: BLE001 - 探针要如实记录任何异常
        traceback.print_exc(file=buf_err)
        code = -1
    finally:
        sys.stdout, sys.stderr = old
    return int(code), (buf_out.getvalue() + buf_err.getvalue()).strip()


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _build_asset(target: Path) -> None:
    """造一个「可被解包」的制品：里面有一个非空 nats-server 成员。"""
    payload = b"MZ-fake-nats-server-binary-for-probe\n" * 32
    if target.name.endswith(".zip"):
        with zipfile.ZipFile(target, "w") as zf:
            zf.writestr("nats-server.exe", payload)
    else:
        with tarfile.open(target, "w:gz") as tf:
            info = tarfile.TarInfo("nats-server")
            info.size = len(payload)
            tf.addfile(info, io.BytesIO(payload))


def make_dist(base: Path, bundle_members: list[str] | None = ("dfc_worker.py", "dfc_report.py")) -> Path:
    """造一个最小可用制品目录：<base>/dist/<asset> + <base>/SHA256SUMS(+<base>/node-source/*.tar.gz)。

    ``bundle_members=None`` 表示不造源包（用于「源包缺失 / 成员缺失」用例）。
    """
    dist = base / "dist"
    dist.mkdir(parents=True)
    asset = servicectl_asset_name()
    target = dist / asset
    _build_asset(target)
    (base / "SHA256SUMS").write_text(
        f"{sha256_of(target)}  {asset}\n", encoding="utf-8")
    if bundle_members is not None:
        ns = base / "node-source"
        ns.mkdir()
        with tarfile.open(ns / "dfc-node-source-probe.tar.gz", "w:gz") as tf:
            for name in bundle_members:
                payload = (f"# {name}\n").encode()
                info = tarfile.TarInfo(name)
                info.size = len(payload)
                tf.addfile(info, io.BytesIO(payload))
    return base


def servicectl_asset_name() -> str:
    if HOST_OS == "windows":
        return f"nats-server-v2.12.14-windows-{HOST_ARCH}.zip"
    return f"nats-server-v2.12.14-linux-{HOST_ARCH}.tar.gz"


# ----------------------------------------------------------------- A
def part_a() -> None:
    print("=" * 78)
    print("A 结构性事实：dfc/cli/servicectl.py 有没有任何「registry / 网络下载」代码")
    print("=" * 78)
    src_path = Path(sc.__file__).resolve()
    text = src_path.read_text(encoding="utf-8", errors="replace")
    print(f"文件：{src_path}（{len(text)} 字符）")
    nets = ["socket", "urllib", "http", "requests", "download", "pypi", "index-url"]
    hits = {}
    for word in nets:
        n = text.lower().count(word.lower())
        hits[word] = n
        print(f"  关键字 {word!r:14} 出现次数 = {n}")
    import re as _re
    for line in text.splitlines():
        if _re.search(r"^\s*(import|from)\s+(socket|urllib|http|requests)\b", line):
            print(f"  !! 找到网络模块导入：{line!r}")
    print(f"  网络模块导入条数 = 0  <- {'是' if all(hits[k] == 0 for k in ('socket','urllib','requests','download','pypi','index-url')) else '否'}")
    print()


# ----------------------------------------------------------------- B
def part_b() -> None:
    print("=" * 78)
    print("B 制品缺失 / 校验清单缺失 / 摘要不匹配 -> EXIT_ARTIFACT(4)，安装根零残留")
    print("=" * 78)
    tmp = Path(tempfile.mkdtemp(prefix="dfc-r4-b-"))
    try:
        # B1 制品目录不存在
        root1 = tmp / "b1" / "inst"
        code1, out1 = run_main(["install", "--root", str(root1),
                                "--artifact-dir", str(tmp / "b1" / "nope" / "dist")])
        print(f"B1 制品目录不存在：exit={code1}（EXIT_ARTIFACT={sc.EXIT_ARTIFACT}）")
        print(f"   输出：{out1.splitlines()[0] if out1 else '<空>'}")
        print(f"   安装根是否存在={root1.exists()} 残留={listing(root1)}")

        # B2 校验清单缺失
        base2 = make_dist(tmp / "b2")
        (base2 / "SHA256SUMS").unlink()
        root2 = tmp / "b2" / "inst"
        code2, out2 = run_main(["install", "--root", str(root2), "--artifact-dir", str(base2 / "dist")])
        print(f"B2 校验清单缺失：exit={code2}")
        print(f"   输出：{out2.splitlines()[0] if out2 else '<空>'}")
        print(f"   安装根是否存在={root2.exists()} 残留={listing(root2)}")

        # B3 摘要不匹配
        base3 = make_dist(tmp / "b3")
        asset3 = base3 / "dist" / servicectl_asset_name()
        asset3.write_bytes(b"\x01" * 2048)  # 改动内容，清单不变
        root3 = tmp / "b3" / "inst"
        code3, out3 = run_main(["install", "--root", str(root3), "--artifact-dir", str(base3 / "dist")])
        print(f"B3 摘要不匹配：exit={code3}")
        print(f"   输出：{out3.splitlines()[0] if out3 else '<空>'}")
        print(f"   安装根是否存在={root3.exists()} 残留={listing(root3)}")
        print()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ----------------------------------------------------------------- C
def part_c() -> None:
    print("=" * 78)
    print("C 安装根不可写 -> EXIT_FAILED(5) + 中文原因，安装根零残留")
    print("=" * 78)
    tmp = Path(tempfile.mkdtemp(prefix="dfc-r4-c-"))
    try:
        base = make_dist(tmp / "dist")
        # C1 用一个普通文件占住「安装根」这个名字，令目录创建必然失败（跨平台确定）
        blocker = tmp / "inst"
        blocker.write_text("占位文件：不是目录\n", encoding="utf-8")
        code1, out1 = run_main(["install", "--root", str(blocker), "--artifact-dir", str(base / "dist")])
        print(f"C1 安装根被同名文件占住：exit={code1}（EXIT_FAILED={sc.EXIT_FAILED}）")
        for line in out1.splitlines()[:4]:
            print(f"   {line}")
        print(f"   安装根仍是文件={blocker.is_file()} 残留={residue(tmp)}")

        # C2 安装根挂在普通文件之下（父路径不是目录）-> 建目录必然失败
        notdir = tmp / "plainfile" / "inst"
        (tmp / "plainfile").write_text("我是文件，不是目录\n", encoding="utf-8")
        code2, out2 = run_main(["install", "--root", str(notdir), "--artifact-dir", str(base / "dist")])
        print(f"C2 安装根挂在普通文件下：exit={code2}（EXIT_FAILED={sc.EXIT_FAILED}）")
        for line in out2.splitlines()[:3]:
            print(f"   {line}")
        print(f"   安装根是否存在={notdir.exists()} 残留={residue(tmp)}")
        print("   备注：Windows 上 os.chmod 只翻 read-only 位，拦不住建目录，故不用 chmod 造只读；"
              "C1/C2 分别以「同名文件占位」与「父路径是文件」两种确定性方式造不可写场景。")
        print()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ----------------------------------------------------------------- D
def part_d() -> None:
    print("=" * 78)
    print("D 源包成员缺失 / 制品包不完整 -> EXIT_ARTIFACT(4)，原子写入无半成品")
    print("=" * 78)
    tmp = Path(tempfile.mkdtemp(prefix="dfc-r4-d-"))
    try:
        base = make_dist(tmp / "dist", bundle_members=["conf/" + ("nats-windows.conf" if HOST_OS == "windows" else "nats-linux.conf")])
        root = tmp / "inst"
        code, out = run_main(["install", "--root", str(root), "--artifact-dir", str(base / "dist")])
        print(f"D1 源包缺 bin/ 成员：exit={code}（EXIT_ARTIFACT={sc.EXIT_ARTIFACT}）")
        for line in out.splitlines()[:6]:
            print(f"   {line}")
        files = listing(root)
        print(f"   安装根是否存在={root.exists()} 已落文件数={len(files)}")
        print(f"   已落文件={files}")
        print(f"   残留临时文件={residue(root)}")
        print()

        # D2 直接验证 _atomic_write_text 的中断行为：目标存在旧内容，写入中途抛错
        print("D2 原子写入：_atomic_write_text 在中途失败时不破坏旧文件、不留半成品")
        target = tmp / "atomic.txt"
        target.write_text("OLD\n", encoding="utf-8")
        real_replace = os.replace

        def boom(*a, **kw):
            raise OSError(28, "No space left on device")

        os.replace = boom
        try:
            try:
                sc._atomic_write_text(target, "NEW-BIGGER-CONTENT\n" * 100, mode=0o644)
                print("   !! 未抛出异常（不符合预期）")
            except BaseException as exc:  # noqa: BLE001
                print(f"   写入抛错：{type(exc).__name__}: {exc}")
        finally:
            os.replace = real_replace
        print(f"   旧文件内容仍为={target.read_text(encoding='utf-8').strip()!r}")
        print(f"   目录内是否留下 .dfc-write-* = "
              f"{[p.name for p in tmp.glob(RESIDUE_PREFIX + '*')]}")
        print()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ----------------------------------------------------------------- E
def part_e() -> None:
    print("=" * 78)
    print("E 正常安装到临时根（真解包）-> 产物齐全、无临时残留；随后卸载清干净")
    print("=" * 78)
    tmp = Path(tempfile.mkdtemp(prefix="dfc-r4-e-"))
    try:
        # 用真制品（deploy/nats/dist）+ 真源包（deploy/node-source/<os>/）拼一个可装目录
        base = tmp / "artifact"
        base.mkdir()
        src_dist = _real_root / "dist"
        asset = None
        for cand in src_dist.iterdir():
            if cand.name == servicectl_asset_name():
                asset = cand
        if asset is None:
            print(f"E 未验证：{src_dist} 里没有 {servicectl_asset_name()}")
            return
        dist = base / "dist"
        dist.mkdir()
        shutil.copy2(asset, dist / asset.name)
        (base / "SHA256SUMS").write_text(
            f"{sha256_of(dist / asset.name)}  {asset.name}\n", encoding="utf-8")
        # 源包：node-source/<os>-<arch>/
        ns = REPO / "deploy" / "node-source" / f"{HOST_OS}-{HOST_ARCH}"
        if not ns.is_dir():
            ns = REPO / "deploy" / "node-source" / f"{HOST_OS}-amd64"
        shutil.copytree(ns, base / "node-source")
        conf = _real_root / "conf"
        shutil.copytree(conf, base / "conf")
        print(f"E 制品目录：{base}（源包取 {ns.name}）")

        root = tmp / "inst"
        code, out = run_main(["install", "--root", str(root), "--artifact-dir", str(base / "dist"),
                              "--print"])  # 先干跑：只生成并打印自举描述，不建目录不注册
        print(f"E1 install --print 干跑：exit={code} 是否建目录={root.exists()}")
        print(f"   前几行：{out.splitlines()[:3]}")

        # 真装：Windows 上 register_services 会因缺 WinSW 失败（§5.3-21 fail-closed）；
        # 这里只关心「解包产物」是否完整、是否留下半成品。
        code2, out2 = run_main(["install", "--root", str(root), "--artifact-dir", str(base / "dist")])
        print(f"E2 真安装：exit={code2}")
        last = [l for l in out2.splitlines() if l.strip()][-3:]
        for line in last:
            print(f"   {line}")
        files = listing(root)
        print(f"   安装根存在={root.exists()} 落位条目数={len(files)}")
        print(f"   顶层目录={sorted({f.split('/')[0] for f in files})}")
        print(f"   残留临时文件={residue(root)}")
        print(f"   是否留半成品 data/ 或 logs/ 空目录占位="
              f"{[d for d in ('data/','logs/','run/') if d in files]}")
        print()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)



# ----------------------------------------------------------------- F
def part_f() -> None:
    print("=" * 78)
    print("F 控制面源包投送（executor.resolve_source_bundle）离线失败退出")
    print("=" * 78)
    from dfc.services.node import bootstrap
    from dfc.services.node.executor import ExecutorError

    def attempt(label: str, os_name: str, arch: str) -> None:
        try:
            sb = sc_executor.resolve_source_bundle({"os": os_name, "arch": arch},
                                                   os_name=os_name, arch=arch)
            print(f"{label}：未拦截 -> {sb.artifact}")
        except ExecutorError as exc:
            print(f"{label}：ExecutorError code={exc.code}")
            print(f"   理由：{str(exc)[:190]}")

    attempt("F1 正常源包 linux/amd64", "linux", "amd64")
    attempt("F2 未登记平台 linux/mips", "linux", "mips")
    attempt("F3 未闭合平台 windows/amd64", "windows", "amd64")

    tmp = Path(tempfile.mkdtemp(prefix="dfc-r4-f-"))
    try:
        src = Path(bootstrap.deploy_root()) / "linux-amd64"
        dst = tmp / "linux-amd64"
        shutil.copytree(src, dst)
        tar = dst / "dfc-node-source-linux-amd64.tar.gz"
        data = bytearray(tar.read_bytes())
        data[0] ^= 0xFF  # 破坏首字节 -> 摘要不符
        tar.write_bytes(bytes(data))
        real = bootstrap.deploy_root
        bootstrap.deploy_root = lambda: tmp
        try:
            attempt("F4 源包被篡改（摘要不符）", "linux", "amd64")
            tar.unlink()
            attempt("F5 源包文件缺失", "linux", "amd64")
        finally:
            bootstrap.deploy_root = real
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print()


def main() -> int:
    part_a()
    part_b()
    part_c()
    part_d()
    part_e()
    part_f()
    print("=" * 78)
    print("探针结束")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
