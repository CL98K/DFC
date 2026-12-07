"""条目 76 / 77 证据脚本：安装目录自选（其他盘符/空格/非 ASCII）+ 回环目标受控支持。

运行：
    cd /c/Users/black/Desktop/WorkerSpace/DFC
    DFC_ENV=test PYTHONIOENCODING=utf-8 python deploy/evidence/task-close-76-77.py

本脚本只调用 `dfc.services.node.install_policy` 与 `dfc.config` 的真实判定函数；
真实建目录只发生在系统临时目录下（不改任何部署目录）。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dfc import config  # noqa: E402
from dfc.services.node import install_policy as P  # noqa: E402

NODE = "node_t76"
PROTECTED = {"data": "D:/DFC/data", "nats": "D:/DFC/nats-data"}


def show(title: str) -> None:
    print(f"\n>>> {title}")


def attempt(label: str, fn) -> None:
    try:
        value = fn()
        print(f"    {label:<46} -> 接受 {'' if value is None else repr(value)}")
    except P.InstallPolicyError as exc:
        print(f"    {label:<46} -> 拒绝 InstallPolicyError: {exc}")
    except Exception as exc:  # noqa: BLE001
        print(f"    {label:<46} -> {type(exc).__name__}: {exc}")


def install_dir(label: str, path: str, *, windows: bool, registered=None) -> None:
    attempt(
        label,
        lambda: P.check_install_dir(
            path, windows=windows, node_id=NODE, registered=registered
        ),
    )


def main() -> None:
    os.environ["DFC_NODE_PROTECTED_PATHS"] = json.dumps(
        {NODE: [PROTECTED["data"], PROTECTED["nats"]]}
    )
    registered = {"install_dir": "D:\\Program Files\\DFC 部署\\nats"}

    show("1) 未配置受保护目录清单 -> 一律拒绝（fail-closed）")
    saved = os.environ.pop("DFC_NODE_PROTECTED_PATHS")
    install_dir("缺清单 D:\\DFC\\nats", "D:\\DFC\\nats", windows=True)
    os.environ["DFC_NODE_PROTECTED_PATHS"] = saved

    show("2) 自选目录：其他盘符 / 含空格 / 含非 ASCII / 反斜杠与正斜杠两种写法")
    install_dir("D:\\Program Files\\DFC 部署\\nats", "D:\\Program Files\\DFC 部署\\nats",
                windows=True, registered=registered)
    install_dir("D:/DFC-另一个盘/nats", "D:/DFC-另一个盘/nats", windows=True,
                registered=registered)
    install_dir("/opt/dfc/nats (windows=False)", "/opt/dfc/nats", windows=False)

    show("3) 物理路径保护：受保护目录本身/上级/下级一律拒绝")
    install_dir("D:\\DFC\\data (等于数据目录)", "D:\\DFC\\data", windows=True,
                registered=registered)
    install_dir("D:\\DFC (受保护目录的上级)", "D:\\DFC", windows=True,
                registered=registered)
    install_dir("D:\\DFC\\data\\sub (受保护目录的下级)", "D:\\DFC\\data\\sub",
                windows=True, registered=registered)
    install_dir("d:/dfc/Data (大小写变体)", "d:/dfc/Data", windows=True,
                registered=registered)
    install_dir("登记条目额外保留位置", "D:\\Backup\\DFC",
                windows=True, registered={"install_dir": "D:\\Backup\\DFC",
                                          "protected_paths": ["D:\\Backup"]})

    show("4) 格式：根目录 / 相对路径 / UNC / 设备命名空间 / 保留设备名 一律拒绝")
    for label, path, windows in [
        ("C:\\ (整个盘)", "C:\\", True),
        ("/ (Linux 根)", "/", False),
        ("relative\\nats (相对)", "relative\\nats", True),
        ("\\\\server\\share\\nats (UNC)", "\\\\server\\share\\nats", True),
        ("\\\\?\\D:\\DFC\\nats (设备命名空间)", "\\\\?\\D:\\DFC\\nats", True),
        ("D:\\DFC\\con\\nats (保留设备名)", "D:\\DFC\\con\\nats", True),
        ("D:\\DFC\\aux.txt\\nats (保留名带扩展)", "D:\\DFC\\aux.txt\\nats", True),
    ]:
        install_dir(label, path, windows=windows, registered=registered)

    show("5) normalize_install_dir：段尾空格/点、Windows 非法字符")
    for label, path, windows in [
        ("D:\\DFC\\nats. (段尾点)", "D:\\DFC\\nats.", True),
        ("D:\\DFC\\nats  (段尾空格)", "D:\\DFC\\nats  ", True),
        ("D:\\DFC\\na|ts (非法字符)", "D:\\DFC\\na|ts", True),
        ("D:\\Program Files\\DFC 部署\\nats (合法)", "D:/Program Files/DFC 部署/nats", True),
        ("/opt/dfc/nats (合法)", "/opt/dfc//nats", False),
    ]:
        def run(path=path, windows=windows):
            return P.normalize_install_dir(path, windows=windows, source="证据脚本")

        attempt(f"{label:<34}", run)

    show("6) 真实新建空目录（临时目录下，含空格与非 ASCII）")
    base = Path(tempfile.mkdtemp(prefix="dfc-t76-"))
    target = base / "DFC 部署" / "nats"
    P.check_install_dir(str(target), windows=True, node_id=NODE, registered=registered)
    target.mkdir(parents=True, exist_ok=False)
    print(f"    created={target}")
    print(f"    存在={target.is_dir()} 为空={not any(target.iterdir())}")
    print(f"    Windows 保留名同路径复建：", end="")
    try:
        (base / "con").mkdir()
        print("竟然建成了（意外）")
    except OSError as exc:
        print(f"{type(exc).__name__}: {exc}")

    show("7) 回环目标白名单（item 77）：默认空 = 全部回环目标拒绝")
    os.environ.pop("DFC_ALLOW_LOOPBACK_TARGETS", None)
    os.environ.pop("DFC_LOOPBACK_SOURCE_ALLOWLIST", None)
    print(f"    未设置 -> {config._loopback_allowlist()}")
    os.environ["DFC_ALLOW_LOOPBACK_TARGETS"] = "127.0.0.1,::1,LOCALHOST"
    print(f"    env 直给 '127.0.0.1,::1,LOCALHOST' -> {config._loopback_allowlist()}")
    os.environ["DFC_ALLOW_LOOPBACK_TARGETS"] = "8.8.8.8,0.0.0.0,::"
    print(f"    env 非回环/任意地址 -> {config._loopback_allowlist()}")
    allow_file = base / "allow.txt"
    allow_file.write_text("# 注释行\n127.0.0.1\n\n::1\n", encoding="utf-8")
    os.environ["DFC_ALLOW_LOOPBACK_TARGETS"] = ""
    os.environ["DFC_LOOPBACK_SOURCE_ALLOWLIST"] = str(allow_file)
    print(f"    来源文件（含注释/空行） -> {config._loopback_allowlist()}")
    os.environ["DFC_LOOPBACK_SOURCE_ALLOWLIST"] = str(base / "missing.txt")
    print(f"    来源文件不存在 -> {config._loopback_allowlist()}")


if __name__ == "__main__":
    main()
