"""§5.3-26 保护路径：按目标 OS 规范化 + 路径段祖先检查（离线单测）。

判据（`docs/impl/文档与实现差异.md` §5.3 第 26 条）：

- 受保护列表要按**目标 OS** 规范化（分隔符、尾斜杠、Windows 大小写）；
- 受保护目录自己也要在目标机上解析真实路径（符号链接/卷挂载/reparse 点），否则
  「装到链接目标里」这条逃逸路径只按字面比较是判不出来的；
- 最近既有祖先只当**解析锚**：解析结果落到盘符根或 `/` 时退回字面键，绝不把 `C:/` 或
  `/` 扩大成保护范围；条目本身是根则直接拒绝；
- 比较按**路径段**：`/opt/dfc/data` 不拦 `/opt/dfc/datax`，跨盘符也不互为祖先；
- 创建前门禁：`_run_steps` 先跑 `preflight_install_dir` 再投送（负例见
  `tests/unit/test_b5_executor_gate.py::test_install_dir_gate_runs_before_deposit_and_blocks_it`）。

验证边界：Windows reparse 点（junction/符号链接）与跨卷挂载点没有 Windows 目标机可跑，
这里只用「解析结果」注入的方式断言判定口径；真机上的 `readlink -m` /
`[System.IO.Path]::GetFullPath` 行为未在本批验证（UNRUN）。
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from dfc.services.node import executor, install_policy

INSTALL_DIR = "/opt/dfc/nats"
DATA_DIR = "/opt/dfc/data"
NODE_ID = "node-1"
WINDOWS_INSTALL_DIR = "C:\\DFC\\nats"
WINDOWS_DATA_DIR = "C:\\DFC\\data"
REMOTE = {"address": "10.0.0.5", "os": "linux", "arch": "amd64", "transport": "ssh", "port": 22}


# --------------------------------------------------------------------------- #
# 注入点：目标机路径解析（按路径给结果，默认原样返回）
# --------------------------------------------------------------------------- #
def _pin_map(
    monkeypatch: pytest.MonkeyPatch, mapping: dict[str, str], *, calls: list[str] | None = None
) -> None:
    async def fake(*, target: dict[str, Any], path: str, username: str, password: str, config: Any) -> str:
        if calls is not None:
            calls.append(path)
        return mapping.get(path, path)

    monkeypatch.setattr(executor, "_resolve_target_path", fake)


def _install_operation(**overrides: Any) -> dict[str, Any]:
    operation = {
        "id": "op-1",
        "node_id": NODE_ID,
        "kind": "install",
        "install_dir": INSTALL_DIR,
        "state": "running",
    }
    operation.update(overrides)
    return operation


def _target(os_name: str = "linux", **overrides: Any) -> dict[str, Any]:
    target = dict(REMOTE)
    target["os"] = os_name
    target.update(overrides)
    return target


def _run_preflight(
    operation: dict[str, Any], node_row: dict[str, Any], *, target: dict[str, Any]
) -> None:
    import asyncio

    asyncio.run(
        executor.preflight_install_dir(
            operation,
            node_row,
            target=target,
            username="ops",
            password="pw",
            config=executor.ExecutorConfig(),
        )
    )


def _protected_env(monkeypatch: pytest.MonkeyPatch, paths: list[str], *, node_id: str = NODE_ID) -> None:
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({node_id: paths}))


# --------------------------------------------------------------------------- #
# 一、条目规范化：根、UNC、大小写、分隔符
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("root_entry", ["/", "C:\\", "c:/"])
def test_entries_that_are_a_filesystem_root_are_rejected(root_entry: str) -> None:
    # 把 `/` 或 `C:/` 当受保护目录等于禁掉整台机器上的所有位置（§5.3-26）。
    with pytest.raises(install_policy.InstallPolicyError) as exc_info:
        install_policy._path_entries([root_entry], source="DFC_NODE_PROTECTED_PATHS")

    assert "根" in str(exc_info.value)


@pytest.mark.parametrize("unc_entry", ["\\\\srv\\share\\data", "//srv/share/data"])
def test_network_share_entries_stay_rejected(unc_entry: str) -> None:
    # 已符合：`_require_absolute` 拒绝 UNC/网络共享（install_policy.py:3261 起同口径）。
    with pytest.raises(install_policy.InstallPolicyError) as exc_info:
        install_policy._path_entries([unc_entry], source="DFC_NODE_PROTECTED_PATHS")

    assert "网络共享" in str(exc_info.value)


def test_comparison_keys_are_normalized_for_the_target_os() -> None:
    windows_keys = install_policy.protection_comparison_keys(
        ["C:\\DFC\\Data\\", "c:/dfc/data"], windows=True
    )
    linux_keys = install_policy.protection_comparison_keys(
        ["/opt/dfc/data/", "/opt/DFC/data"], windows=False
    )

    # Windows：折叠大小写 + 统一分隔符 + 去尾斜杠 → 同一条目录只留一个键
    assert windows_keys == ("c:/dfc/data",)
    # Linux：区分大小写，两条不同目录各留一个键
    assert linux_keys == ("/opt/dfc/data", "/opt/DFC/data")


def test_comparison_keys_use_the_resolved_real_path_when_available() -> None:
    # 受保护目录是符号链接：真实位置在别处，比较键要跟着走。
    keys = install_policy.protection_comparison_keys(
        ["/opt/dfc/data"], windows=False, resolved={"/opt/dfc/data": "/mnt/data"}
    )

    assert keys == ("/mnt/data",)


@pytest.mark.parametrize("real", ["/", "//", "C:/", "c:\\"])
def test_resolution_that_lands_on_a_root_falls_back_to_the_literal_key(real: str) -> None:
    # 解析结果落到根 = 这次解析没能给出比根更具体的位置；最近既有祖先只当锚，
    # 不能因此把整个文件系统变成受保护范围。
    keys = install_policy.protection_comparison_keys(
        ["/opt/dfc/data"], windows=False, resolved={"/opt/dfc/data": real}
    )

    assert keys == ("/opt/dfc/data",)


def test_comparison_keys_keep_the_entry_order_and_drop_duplicates() -> None:
    keys = install_policy.protection_comparison_keys(
        ["/opt/dfc/data", "/opt/dfc/conf", "/opt/dfc/data/"], windows=False
    )

    assert keys == ("/opt/dfc/data", "/opt/dfc/conf")


# --------------------------------------------------------------------------- #
# 二、执行前重核：受保护目录也按目标机真实路径比较
# --------------------------------------------------------------------------- #
def test_symlinked_protected_dir_catches_the_install_into_its_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """受保护目录 `/opt/dfc/data` 是指向 `/mnt/data` 的符号链接。

    安装目录登记成 `/mnt/data/nats`：按字面比较它既不是 `/opt/dfc/data` 的上级也不是
    下级，但目标机上的真实位置就落在受保护目录里面 —— 必须拒绝。
    """
    _protected_env(monkeypatch, [DATA_DIR])
    _pin_map(monkeypatch, {DATA_DIR: "/mnt/data"})

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(
            _install_operation(install_dir="/mnt/data/nats"),
            {"install_dir": "/mnt/data/nats"},
            target=_target(),
        )

    assert exc_info.value.code == "node.install_dir_invalid"
    assert exc_info.value.state == "failed"
    assert "受保护目录" in str(exc_info.value)


def test_protected_dir_is_resolved_on_the_target_even_when_the_literal_is_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    _protected_env(monkeypatch, [DATA_DIR])
    _pin_map(monkeypatch, {DATA_DIR: DATA_DIR}, calls=calls)

    _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    # 安装目录一次 + 每条受保护目录各一次（顺序：安装目录先核，再核保护集）
    assert calls == [INSTALL_DIR, DATA_DIR]


def test_a_shared_string_prefix_is_not_a_protected_ancestor(monkeypatch: pytest.MonkeyPatch) -> None:
    _protected_env(monkeypatch, ["/opt/dfc/data"])
    _pin_map(monkeypatch, {})

    _run_preflight(
        _install_operation(install_dir="/opt/dfc/datax/nats"),
        {"install_dir": "/opt/dfc/datax/nats"},
        target=_target(),
    )


def test_another_drive_is_not_a_protected_ancestor(monkeypatch: pytest.MonkeyPatch) -> None:
    _protected_env(monkeypatch, ["D:\\DFC\\data"])
    _pin_map(monkeypatch, {})

    _run_preflight(
        _install_operation(install_dir=WINDOWS_INSTALL_DIR),
        {"install_dir": WINDOWS_INSTALL_DIR},
        target=_target(os_name="windows", address="10.0.0.9", port=5986),
    )


def test_unresolvable_protected_dir_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """保护目录解析不了 = 确认不了碰不到它，必须拒绝安装（不能退回字面比较硬放行）。"""

    async def fake(*, target: dict[str, Any], path: str, username: str, password: str, config: Any) -> str:
        if path == DATA_DIR:
            raise executor.ExecutorError(
                "node.install_dir_invalid", f"目标机无法解析受保护目录 {path}", state="failed"
            )
        return path

    _protected_env(monkeypatch, [DATA_DIR])
    monkeypatch.setattr(executor, "_resolve_target_path", fake)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert exc_info.value.code == "node.install_dir_invalid"
    assert "受保护目录" in str(exc_info.value)
    assert DATA_DIR in str(exc_info.value)


def test_protected_entry_that_is_the_root_is_rejected_before_any_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    _protected_env(monkeypatch, ["/"])
    _pin_map(monkeypatch, {}, calls=calls)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert exc_info.value.code == "node.install_dir_invalid"
    assert "受保护目录" in str(exc_info.value)
    # 清单本身不合法时只问过安装目录那一次，绝不会拿根去目标机上解析（保护集在受理与
    # 重核两侧同一口径：条目先规范化，合法才谈解析）
    assert calls == [INSTALL_DIR]


def test_windows_protected_dir_matches_case_insensitively_through_the_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _protected_env(monkeypatch, ["C:\\DFC\\DATA"])
    _pin_map(monkeypatch, {"C:\\DFC\\DATA": "c:/dfc/data/"})

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(
            _install_operation(install_dir="C:\\DFC\\Data\\nats"),
            {"install_dir": "C:\\DFC\\Data\\nats"},
            target=_target(os_name="windows", address="10.0.0.9", port=5986),
        )

    assert exc_info.value.code == "node.install_dir_invalid"


def test_check_install_dir_rejects_a_root_protected_entry_at_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """受理侧同一口径：根条目在 `check_install_dir` 就拒绝，不会等到执行前才发现。"""
    _protected_env(monkeypatch, ["/"])

    with pytest.raises(install_policy.InstallPolicyError) as exc_info:
        install_policy.check_install_dir(INSTALL_DIR, windows=False, node_id=NODE_ID)

    assert "根" in str(exc_info.value)


def test_windows_data_dir_is_still_protected_after_normalization(monkeypatch: pytest.MonkeyPatch) -> None:
    _protected_env(monkeypatch, [WINDOWS_DATA_DIR])
    _pin_map(monkeypatch, {})

    with pytest.raises(executor.ExecutorError) as exc_info:
        # 装到受保护目录里面（`C:\DFC\data\nats`），大小写与分隔符都和清单不同
        _run_preflight(
            _install_operation(install_dir="c:\\dfc\\DATA\\nats"),
            {"install_dir": "c:\\dfc\\DATA\\nats"},
            target=_target(os_name="windows", address="10.0.0.9", port=5986),
        )

    assert exc_info.value.code == "node.install_dir_invalid"
