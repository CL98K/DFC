"""B5 审计 D12：`deploy/register-node.py` argparse 默认值在 env file 之前求值。

审计原文（§15 D12）：`:42-51,103-104` argparse 默认在 envfile 之前求值，
可忽略 envfile 的 IP/name。未运行注册。

缺陷：`--name default=os.environ.get("DFC_NODE_ID") or hostname`、`--ip default=DFC_NODE_IP`
都在 `load_env_file()` 之前算好，所以 env file 里的 DFC_NODE_ID / DFC_NODE_IP 永远不生效
（`:104` 的 `args.name = args.name or …` 也是死代码）。

修好后：CLI 显式参数 > 进程环境变量 > env file > 兜底（主机名 / 空），且 env file 先加载。
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "register-node.py"


def _load_module():
    name = "dfc_b5_register_node"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


module = _load_module()


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ("DFC_NODE_ID", "DFC_NODE_IP", "DFC_NODE_OS_USERNAME", "DFC_NODE_OS_PASSWORD"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(module.socket, "gethostname", lambda: "WRONG-HOST")


def _env_file(tmp_path: Path, **values: str) -> Path:
    path = tmp_path / "dfc-node.env"
    body = "\n".join(f"{key}={value}" for key, value in values.items())
    path.write_text(body + "\n", encoding="utf-8")
    return path


def test_env_file_identity_survives_argparse(tmp_path):
    """RED 点：env file 里的 DFC_NODE_ID / DFC_NODE_IP 必须生效。"""
    env_file = _env_file(tmp_path, DFC_NODE_ID="node_from_envfile", DFC_NODE_IP="10.1.2.3")

    args = module.parse_args(["--env-file", str(env_file)])
    module.load_env_file(env_file)
    module.resolve_identity(args)

    assert args.name == "node_from_envfile"
    assert args.ip == "10.1.2.3"


def test_explicit_cli_beats_env_file(tmp_path):
    env_file = _env_file(tmp_path, DFC_NODE_ID="node_from_envfile", DFC_NODE_IP="10.1.2.3")

    args = module.parse_args(["--env-file", str(env_file), "--name", "cli-node", "--ip", "192.0.2.9"])
    module.load_env_file(env_file)
    module.resolve_identity(args)

    assert args.name == "cli-node"
    assert args.ip == "192.0.2.9"


def test_process_env_beats_env_file(tmp_path, monkeypatch):
    env_file = _env_file(tmp_path, DFC_NODE_ID="node_from_envfile", DFC_NODE_IP="10.1.2.3")
    monkeypatch.setenv("DFC_NODE_ID", "node_from_process_env")

    args = module.parse_args(["--env-file", str(env_file)])
    module.load_env_file(env_file)
    module.resolve_identity(args)

    assert args.name == "node_from_process_env", "进程环境变量应优先于 env file"
    assert args.ip == "10.1.2.3"


def test_hostname_fallback_only_when_nothing_else(tmp_path):
    env_file = _env_file(tmp_path, DFC_DB_DSN="postgresql://x/y")

    args = module.parse_args(["--env-file", str(env_file)])
    module.load_env_file(env_file)
    module.resolve_identity(args)

    assert args.name == "WRONG-HOST"
    assert args.ip == ""


def test_main_registers_identity_from_env_file(tmp_path, monkeypatch):
    """端到端：main 走 load_env_file -> resolve_identity -> run(args)。"""
    env_file = _env_file(
        tmp_path,
        DFC_NODE_ID="node_from_envfile",
        DFC_NODE_IP="10.1.2.3",
        DFC_NODE_OS_USERNAME="administrator",
        DFC_NODE_OS_PASSWORD="secret",
    )
    seen: list[tuple[str, str]] = []

    async def fake_run(args):
        seen.append((args.name, args.ip))
        return 0

    monkeypatch.setattr(module, "run", fake_run)

    code = module.main(["--env-file", str(env_file)])

    assert code == 0
    assert seen == [("node_from_envfile", "10.1.2.3")]


def test_missing_ip_is_rejected_before_touching_db():
    args = module.parse_args(["--ip", ""])
    args.name = "n"

    assert asyncio.run(module.run(args)) == 2
