"""卸载不得删受保护内容（B5 / 审计 N10）。

审计结论：``dfc/cli/servicectl.py:2989-2996`` 的卸载按 ``ownership.json`` 里的
``removable_programs`` / ``service_definitions`` 逐个 ``unlink``，``_safe_child``
（:2221-2233）只拦越界路径；归属记录被改或损坏时，写一条 ``conf/node.token`` 就能把
节点凭据删掉——而 ``conf`` / ``data`` 是受保护内容（``PROTECTED_CONTENTS`` :171，
install 自己也在 :2400 承诺「install/uninstall 都不会删除 conf 与 data」）。

这里判的是：记录里出现受保护目录下的条目时，卸载**整体拒绝**（退出码 5），一个文件都不删，
凭据还在；而正常的可删条目照旧删掉。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dfc.cli import servicectl


def _root(tmp_path: Path, removable: list[str], *, protected: list[str] | None = None) -> Path:
    root = tmp_path / "node"
    (root / "bin").mkdir(parents=True)
    (root / "conf").mkdir(parents=True)
    for rel in removable:
        path = root.joinpath(*rel.split("/"))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("payload\n", encoding="utf-8")
    record = {
        "tool": servicectl.TOOL_NAME,
        "record_format": 1,
        "install_dir": str(root),
        "instance_id": "0123456789abcdef0123456789abcdef",
        "removable_programs": list(removable),
        "service_definitions": [],
        "protected_contents": list(servicectl.PROTECTED_CONTENTS) if protected is None else protected,
    }
    servicectl.ownership_path(root).write_text(
        json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return root


def _config(root: Path) -> "servicectl.Config":
    return servicectl.Config(root=root, os_name="linux", arch="amd64")


def test_uninstall_refuses_to_delete_the_node_token(tmp_path: Path) -> None:
    root = _root(tmp_path, ["bin/nats-server", "conf/node.token"])

    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(_config(root))

    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "node.token" in str(excinfo.value)
    assert (root / "conf" / "node.token").is_file(), "凭据一旦被删就不可恢复"
    assert (root / "bin" / "nats-server").is_file(), "整体拒绝：一个文件都不该先被删掉"
    assert servicectl.ownership_path(root).is_file()


def test_uninstall_refuses_entries_under_data(tmp_path: Path) -> None:
    root = _root(tmp_path, ["data/jetstream/stream.json"])

    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(_config(root))

    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert (root / "data" / "jetstream" / "stream.json").is_file()


def test_uninstall_refuses_protected_entry_even_when_record_clears_the_list(tmp_path: Path) -> None:
    """记录里的 protected_contents 自己被改空也不能放宽：门槛用常量，不跟着记录走。"""

    root = _root(tmp_path, ["conf/node.token"], protected=[])

    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(_config(root))

    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert (root / "conf" / "node.token").is_file()


def test_uninstall_still_removes_registered_programs(tmp_path: Path, capsys) -> None:
    root = _root(tmp_path, ["bin/nats-server", "services/dfc-nats.service"])

    assert servicectl.cmd_uninstall(_config(root)) == servicectl.EXIT_OK

    assert not (root / "bin" / "nats-server").exists()
    assert not (root / "services" / "dfc-nats.service").exists()
    assert (root / "conf").is_dir()
    assert not servicectl.ownership_path(root).exists()
    assert "已卸载" in capsys.readouterr().out
