"""B5 / R04：投送 `dfc-servicectl` 的**写盘之前**必须已经过完门禁。

审计（`docs/impl/full-repository-audit-2026-12-06.md` §2 R04）：`_run_steps` 原来先
`deposit_tool`（往 `<安装目录>/bin` 写二进制），再在 `connect_verify` 成功之后才核
安装目录的真实路径与保护目录集 —— 先写后拒，等于已经改动了目标机上不该动的目录。
同一条问题还有两个口子：

* SSH 投送直接用 `executor_config.known_hosts` 建连，不过 `run_ssh` 的存在性闸；
* 门禁失败时 bin 已经落地，回滚没有任何代码去做。

判据：门禁不通过时**一个字节都不落**（`deposit_tool` 根本没被调用），通过时顺序
必须是「门禁 → 投送」。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.services.node import executor


def _node_row() -> dict[str, Any]:
    return {
        "id": "node-1",
        "node_id": "node-1",
        "os": "linux",
        "arch": "amd64",
        "install_dir": "/opt/dfc/node",
    }


def _install_operation() -> dict[str, Any]:
    return {
        "id": 1,
        "node_id": "node-1",
        "kind": "install",
        "install_dir": "/opt/dfc/node",
        "status": "running",
        "components": ["nats"],
    }


def _ssh_target() -> dict[str, Any]:
    return {
        "local": False,
        "transport": "ssh",
        "os": "linux",
        "address": "10.0.0.9",
        "port": 22,
    }


def _run_install(monkeypatch: pytest.MonkeyPatch) -> None:
    asyncio.run(
        executor._run_steps(
            None,
            _install_operation(),
            target=_ssh_target(),
            username="dfc",
            password="p",
            config=executor.ExecutorConfig(known_hosts="/etc/dfc/known_hosts"),
            node_row=_node_row(),
        )
    )


def test_install_dir_gate_runs_before_deposit_and_blocks_it(monkeypatch) -> None:
    """门禁拒绝 → 投送一次都不许发生（更不许写盘）。"""
    calls: list[str] = []

    async def _deny(*args: Any, **kwargs: Any) -> str:
        calls.append("preflight")
        raise executor.ExecutorError(
            "node.install_dir_invalid", "安装目录落在受保护目录里", state="failed"
        )

    async def _deposit(**kwargs: Any) -> str:  # pragma: no cover - 不该走到
        calls.append("deposit")
        raise AssertionError("门禁没过就不能投送")

    monkeypatch.setattr(executor, "preflight_install_dir", _deny)
    monkeypatch.setattr(executor, "deposit_tool", _deposit)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_install(monkeypatch)

    assert exc_info.value.code == "node.install_dir_invalid"
    assert calls == ["preflight"]


def test_install_dir_gate_passes_before_deposit(monkeypatch) -> None:
    """门禁通过 → 紧接着才投送；顺序不许反过来。"""
    calls: list[str] = []

    async def _allow(*args: Any, **kwargs: Any) -> str:
        calls.append("preflight")
        return "/opt/dfc/node"

    async def _deposit(**kwargs: Any) -> str:
        calls.append("deposit")
        # 投送这一步的失败与顺序无关，用它把循环停在这里即可。
        raise executor.ExecutorError(
            "os.transport_failed", "投送失败（测试桩）", state="unknown"
        )

    monkeypatch.setattr(executor, "preflight_install_dir", _allow)
    monkeypatch.setattr(executor, "deposit_tool", _deposit)

    with pytest.raises(executor.ExecutorError):
        _run_install(monkeypatch)

    assert calls == ["preflight", "deposit"]


def test_deposit_tool_ssh_refuses_without_known_hosts(monkeypatch) -> None:
    """SSH 投送也要过 `run_ssh` 的同一条 known_hosts 闸（未配置）。"""
    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.deposit_tool(
                operation=_install_operation(),
                node_row=_node_row(),
                target=_ssh_target(),
                executor_config=executor.ExecutorConfig(known_hosts=None),
                username="dfc",
                password="p",
            )
        )

    assert exc_info.value.code == "os.known_hosts_missing"


def test_deposit_tool_ssh_refuses_when_known_hosts_file_is_absent(
    tmp_path, monkeypatch
) -> None:
    """配置了路径但文件不在 → 也先拒绝，不把连接尝试算成一次握手。"""

    async def _connect(**kwargs: Any) -> Any:  # pragma: no cover - 不该走到
        raise AssertionError("known_hosts 文件不在就不能建连")

    asyncssh = pytest.importorskip("asyncssh")
    monkeypatch.setattr(asyncssh, "connect", _connect, raising=False)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.deposit_tool(
                operation=_install_operation(),
                node_row=_node_row(),
                target=_ssh_target(),
                executor_config=executor.ExecutorConfig(
                    known_hosts=str(tmp_path / "absent_known_hosts")
                ),
                username="dfc",
                password="p",
            )
        )

    assert exc_info.value.code == "os.known_hosts_missing"
