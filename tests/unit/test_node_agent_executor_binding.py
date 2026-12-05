"""`dfc.cli.node_agent._executor_config`：固定 OS 执行器必须带上本进程的节点身份。

存在的理由：领取 OS 操作是**按节点过滤**的（`executor.claim_next_operation` 的
`AND node_id = %s`）。控制面进程启动时用 `--node-id` 声明自己是谁，心跳上报的也
是它；如果执行器配置不带这个身份，`resolve_node_binding` 就退到环境变量与本机
`ownership.json`。包内 `start.sh` 恰好又把 `DFC_NODE_ID` 转成 `--node-id` 传给
本进程（子进程里环境变量不再保证存在），于是「全新节点」这条链会一条操作都领
不到、`install` 永远不执行。这组用例把这个绑定钉住。
"""

from __future__ import annotations

import argparse

import pytest

from dfc.cli import node_agent
from dfc.services.node import executor


def _args(**overrides) -> argparse.Namespace:
    base = {
        "node_id": None,
        "known_hosts": None,
        "execute_os_operations": True,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


def test_executor_config_carries_declared_node_id(monkeypatch):
    """`--node-id` 是心跳与执行器共用的身份，必须原样进配置。"""
    monkeypatch.delenv(executor.NODE_ID_ENV, raising=False)
    monkeypatch.setattr(executor, "_ownership_node_id", lambda: "")

    config = node_agent._executor_config(_args(node_id="node_a89564a21062"), "node_a89564a21062")

    assert config.node_id == "node_a89564a21062"
    assert config.worker_id == "node_a89564a21062"
    # 领取时的节点过滤就取这个值：不再是「无绑定」。
    assert executor.resolve_node_binding(config) == "node_a89564a21062"


def test_executor_config_without_declaration_falls_back_to_env(monkeypatch):
    """没声明 `--node-id` 时保持 None，交给环境变量兜底（不猜一个假身份）。"""
    monkeypatch.setenv(executor.NODE_ID_ENV, "node_from_env")
    monkeypatch.setattr(executor, "_ownership_node_id", lambda: "")

    config = node_agent._executor_config(_args(), "inst_abc123")

    assert config.node_id is None
    assert executor.resolve_node_binding(config) == "node_from_env"


def test_executor_config_without_any_binding_claims_nothing(monkeypatch):
    """三处都没有身份时解析为空串：执行器一条都不领（宁可停着）。"""
    monkeypatch.delenv(executor.NODE_ID_ENV, raising=False)
    monkeypatch.setattr(executor, "_ownership_node_id", lambda: "")

    config = node_agent._executor_config(_args(node_id="   "), "inst_abc123")

    assert config.node_id is None
    assert executor.resolve_node_binding(config) == ""


@pytest.mark.parametrize("blank", ["", "   ", "\t"])
def test_executor_config_treats_blank_declaration_as_absent(monkeypatch, blank):
    """空白声明不是身份：不写进配置，避免领到一个不存在的节点。"""
    monkeypatch.delenv(executor.NODE_ID_ENV, raising=False)
    monkeypatch.setattr(executor, "_ownership_node_id", lambda: "")

    config = node_agent._executor_config(_args(node_id=blank), "inst_abc123")

    assert config.node_id is None
