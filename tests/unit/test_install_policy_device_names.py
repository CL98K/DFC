"""Windows 保留设备名当安装目录：受理期必须拒绝（task-76 真机证据的回归用例）。

钉住的是《部署与运维》§5.2/:144/:152 与接口契约 :1331/:1336 的「用户自选目录 + 受保护目录
不得重叠」口径在 Windows 上的最后一类边界：安装目录里出现 ``CON``/``NUL``/``COM1`` 这类
保留设备名时，目标机根本建不出这层目录，或者建出来的是设备本身。

真机事实（Windows 11 23H2，证据 ``deploy/evidence/task76-paths.txt``）：
``makedirs(r"D:\\DFC\\CON")`` → ``NotADirectoryError [WinError 267] 目录名称无效``；
``COM1``、``aux.txt`` 同样 267；而 ``makedirs(r"D:\\DFC\\NUL")`` 竟然「成功」并且
``os.path.exists`` 为真——那是 NUL 设备，往里写的文件被静默丢弃。

所以策略在 ``normalize_install_dir``（受理、登记）与 ``check_install_dir``（执行器在目标机
上独立复核）两处都拒绝，且只在 Windows 口径生效（Linux 上 ``/opt/dfc/CON`` 是合法目录名）。

本文件离线、不连库、不起 API；唯一触碰文件系统的是 ``test_real_os_*``，只在 Windows 上跑，
建在自己 ``tmp_path`` 下的临时目录里，不写仓库。
"""

from __future__ import annotations

import json
import sys

import pytest

from dfc.services.node import install_policy
from dfc.services.node.install_policy import InstallPolicyError

NODE_ID = "node-task76"
PROTECTED_WIN = r"D:\DFC\nats-data"


@pytest.fixture()
def declared(monkeypatch: pytest.MonkeyPatch) -> None:
    """控制面为该节点登记受保护目录（布局与部署配置一致：JSON 对象，键=节点）。"""
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps({NODE_ID: [PROTECTED_WIN]}, ensure_ascii=False),
    )


@pytest.mark.parametrize(
    "path",
    [
        r"D:\DFC\CON",
        r"D:\DFC\con",
        r"D:\DFC\NUL",
        r"D:\DFC\PRN",
        r"D:\DFC\AUX",
        r"D:\DFC\COM1",
        r"D:\DFC\LPT9",
        r"D:\DFC\aux.txt",
        r"D:\DFC\nul.data",
        r"D:\DFC\COM1\logs",
        r"d:\dfc\con\nats",
    ],
)
def test_windows_reserved_device_name_is_rejected_by_normalize(path: str) -> None:
    """``NUL``/``aux.txt`` 这类段名：规范化阶段直接拒绝，不留到目标机才炸。"""
    with pytest.raises(InstallPolicyError) as excinfo:
        install_policy.normalize_install_dir(path, windows=True, source="安装目录")
    message = str(excinfo.value)
    assert "保留设备名" in message
    assert "目录名称无效" in message  # 把真机症状写进提示，运维一眼能对上


@pytest.mark.parametrize(
    "path",
    [
        r"D:\DFC\CONSOLE",  # 前缀相同但不是保留名
        r"D:\DFC\console.ini",
        r"D:\DFC\com10",  # Win32 只把 COM1-9 当设备
        r"D:\DFC\lpt10",
        r"D:\DFC\nul2",
        r"D:\DFC\CONSOLE\nats",
    ],
)
def test_names_that_only_look_reserved_are_accepted(path: str) -> None:
    """不误伤：只是前缀/后缀像保留名的普通目录名照常放行。"""
    assert install_policy.normalize_install_dir(path, windows=True, source="安装目录") == path


def test_linux_keeps_con_as_a_normal_directory_name() -> None:
    """Linux 上 ``CON`` 是合法目录名，Windows 口径不能串到别的目标 OS 上。"""
    assert (
        install_policy.normalize_install_dir("/opt/dfc/CON", windows=False, source="安装目录")
        == "/opt/dfc/CON"
    )


def test_check_install_dir_rejects_reserved_name_on_windows(declared: None) -> None:
    """执行器在目标机上的独立复核同样拒绝（不依赖调用方先规范化过）。"""
    with pytest.raises(InstallPolicyError) as excinfo:
        install_policy.check_install_dir(
            r"D:\DFC\CON\nats", windows=True, node_id=NODE_ID
        )
    assert "保留设备名" in str(excinfo.value)


def test_check_install_dir_still_accepts_a_plain_subdir(declared: None) -> None:
    """对照组：紧挨受保护目录、名字也不保留的目录照常受理（证明上一条是设备名引起的）。"""
    install_policy.check_install_dir(r"D:\DFC\CONSOLE\nats", windows=True, node_id=NODE_ID)


def test_policy_digest_unaffected_by_reserved_name_guard(declared: None) -> None:
    """摘要口径不变：合法登记目录算出来的摘要与设备名校验无关（仍是 POLICY_VERSION=3）。"""
    registered = {"install_dir": r"D:\DFC\nats"}
    digest = install_policy.policy_digest(True, NODE_ID, registered=registered)
    assert len(digest) == 64
    assert install_policy.POLICY_VERSION == 3


@pytest.mark.skipif(sys.platform != "win32", reason="只有 Windows 会把这些名字当设备")
def test_real_os_cannot_create_con_directory(tmp_path) -> None:
    """真机对照：OS 对 ``CON`` 报 267，正是策略要提前拦下的那种失败。"""
    target = tmp_path / "CON"
    with pytest.raises(NotADirectoryError) as excinfo:
        target.mkdir()
    assert "267" in str(excinfo.value).replace("[WinError ", "") or excinfo.value.winerror == 267


@pytest.mark.skipif(sys.platform != "win32", reason="只有 Windows 有 NUL 设备")
def test_real_os_nul_is_a_device_not_a_directory(tmp_path, declared: None) -> None:
    """``NUL`` 更隐蔽：建目录「成功」，但写进去的数据直接消失，所以必须拒绝。"""
    target = tmp_path / "NUL"
    try:
        target.mkdir()  # 多数 Windows 上不抛错，落成设备本身
    except OSError:
        pass
    # Windows 把 NUL 当设备：往里写数据要么被静默丢弃、要么直接失败，但都不会成为可用目录
    try:
        (target / "probe.txt").write_text("dfc-task76", encoding="utf-8")
    except OSError:
        pass
    assert not (target / "probe.txt").exists() or not target.is_dir()
    with pytest.raises(InstallPolicyError):
        install_policy.check_install_dir(str(target), windows=True, node_id=NODE_ID)
