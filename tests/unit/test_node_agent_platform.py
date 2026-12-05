"""`dfc.cli.node_agent._local_platform`：采集进程自报本机 os/arch。

存在的理由：`dfc_node.os/arch` 为空时取 NATS 制品直接 409（`node.platform_unset`），
所以采集进程要把本机平台补上；但只补本机，且认不出的平台必须留空——猜错会让节点
装上 `Exec format error` 的二进制。
"""

from __future__ import annotations

import platform
import sys

import pytest

from dfc.cli import node_agent


def _fake_platform(monkeypatch, sys_platform: str, machine: str) -> None:
    monkeypatch.setattr(sys, "platform", sys_platform)
    monkeypatch.setattr(platform, "machine", lambda: machine)


@pytest.mark.parametrize(
    ("sys_platform", "machine", "expected"),
    [
        ("win32", "AMD64", {"os": "windows", "arch": "amd64"}),
        ("linux", "x86_64", {"os": "linux", "arch": "amd64"}),
        ("linux", "aarch64", {"os": "linux", "arch": "arm64"}),
        ("linux", " arm64 ", {"os": "linux", "arch": "arm64"}),
    ],
)
def test_local_platform_maps_to_contract_words(monkeypatch, sys_platform, machine, expected):
    _fake_platform(monkeypatch, sys_platform, machine)

    assert node_agent._local_platform() == expected


def test_local_platform_unknown_machine_keeps_arch_empty(monkeypatch):
    """认不出来的架构留空（NULL），不编一个默认值。"""
    _fake_platform(monkeypatch, "linux", "ppc64le")

    assert node_agent._local_platform() == {"os": "linux", "arch": None}


def test_local_platform_unknown_system_keeps_os_empty(monkeypatch):
    """契约词表只有 windows/linux；darwin 等一律留空。"""
    _fake_platform(monkeypatch, "darwin", "arm64")

    assert node_agent._local_platform() == {"os": None, "arch": "arm64"}
