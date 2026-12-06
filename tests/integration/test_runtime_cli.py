"""`dfc/cli/` 五个进程入口的集成测试（任务书第 6 步）。

这里用 `subprocess.run` 真跑子进程，断言**真实 returncode**——入口的价值就在
「进程起不起来、退出码对不对」，在进程内调 `main()` 测不出 argparse 的 `SystemExit`、
stderr 的行文，也测不出 `if __name__ == "__main__"` 那两行是否接对。

覆盖两件硬要求：
1. `--help` 必须 exit 0（五个入口都要，`deploy/systemd` 里的运维脚本靠它做自检）；
2. 缺 `DFC_DB_DSN` 必须 exit 2 且 stderr 有人能读懂的一句话，**不能是 traceback**
   （退出码 2 沿用 `dfc/app.py` 的约定：配置错 2、迁移错 1，见 `dfc/cli/common.py`）。

另外补三条「真跑一次就退出」的用例（`--once`）：`dfc-node`/`dfc-sched`/`dfc-worker`
对着真库跑一轮 tick，断言 exit 0 且 stdout 是结构化事件——只测 `--help` 的话，
`_serve()` 里的 SQL 一行都没被执行过。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENTRIES = ("api", "worker", "scheduler", "node_agent", "resource")


def _env(**overrides: str | None) -> dict[str, str]:
    """构造子进程环境：带上 .venv 的 site-packages（psycopg 只在那里）。"""
    env = dict(os.environ)
    parts = [str(ROOT / ".venv" / "Lib" / "site-packages"), str(ROOT / "tests")]
    existing = env.get("PYTHONPATH", "")
    if existing:
        parts.append(existing)
    env["PYTHONPATH"] = ";".join(parts)
    env["PYTHONIOENCODING"] = "utf-8"
    # node 入口的启动门禁要求上传暂存目录是专用目录（禁止落到系统临时目录）：
    # 这里的子进程只跑一轮 tick、不真正接收上传，给一个专门的空目录即可。
    env.setdefault(
        "DFC_NODE_UPLOAD_STAGING_DIR",
        str(Path(tempfile.mkdtemp(prefix="dfc-rt-staging-"))),
    )
    env.setdefault("DFC_NODE_UPLOAD_MAX_STAGING_BYTES", str(64 * 1024 * 1024))
    # 生产执行面必须显式声明走哪条总线（设计 D1：未设 DFC_BUS 时 worker 拒绝启动，
    # 也不退化为 local）。本文件所有子进程都是单机冒烟，故显式给 local；真要验
    # 「缺 DFC_BUS 就拒绝启动」，见 test_worker_refuses_without_bus。
    env.setdefault("DFC_BUS", "local")
    for key, value in overrides.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env


def _run(args: list[str], *, env: dict[str, str], timeout: float = 120.0):
    return subprocess.run(
        [sys.executable, *args],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        # Windows 控制台默认 GBK：子进程输出的是 UTF-8 中文日志，不显式指定编码
        # 会在 reader 线程里抛 UnicodeDecodeError（`--help` 的中文描述必然触发）
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


@pytest.mark.parametrize("name", ENTRIES)
def test_help_exits_zero(name: str) -> None:
    result = _run(["-m", f"dfc.cli.{name}", "--help"], env=_env())
    assert result.returncode == 0, result.stderr
    assert "usage" in result.stdout.lower()
    assert f"dfc-" in result.stdout


@pytest.mark.parametrize("name", ENTRIES)
def test_missing_dsn_is_readable_config_error(name: str) -> None:
    env = _env(DFC_DB_DSN=None)
    result = _run(["-m", f"dfc.cli.{name}"], env=env)
    assert result.returncode == 2, f"stdout={result.stdout}\nstderr={result.stderr}"
    assert "DFC_DB_DSN" in result.stderr
    # 必须是可读的一句话，不是 traceback
    assert "Traceback" not in result.stderr
    assert "File \"" not in result.stderr


def _events(stdout: str) -> list[dict]:
    rows = []
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        rows.append(json.loads(line))
    return rows


def test_node_agent_runs_one_tick(api_db: str) -> None:
    result = _run(
        [
            "-m",
            "dfc.cli.node_agent",
            "--dsn",
            api_db,
            "--once",
            "--node-id",
            "rt-cli-node",
            "--no-processes",
        ],
        env=_env(),
    )
    assert result.returncode == 0, result.stderr
    events = _events(result.stdout)
    kinds = [item["event"] for item in events]
    assert "node_agent_ready" in kinds
    tick = next(item for item in events if item["event"] == "node_tick")
    assert tick["node_id"] == "rt-cli-node"
    assert tick["nodes"] == 0  # 测试库里没有登记任何节点
    assert tick["stale"] == 0


# 已删除（2026-11-25）：`dfc-node` 不再采集本机进程，两条旧用例失去被测对象。
#
# 依据 `docs/design/数织云DFC架构设计.md:1415`：`dfc-node` 是控制面单实例「报告接收与
# 状态协调服务，**不是节点守护进程**」——不探测端口、不扫描主机、不采集本机进程；
# 以及 `:1430`：进程列表只在首次注册、排空或授权诊断时按需报告。
# 因此 `test_node_agent_skips_processes_for_unregistered_node` 与
# `test_node_agent_collects_processes_for_registered_node`（原断言 `node_tick` 事件里的
# `local_registered` / `processes_skipped` / `processes`）整体删除，不改成「弱化版」
# 继续存在。`node_tick` 的键断言、`--help`、缺 DSN 退出码 2、`_local_platform`
# 平台补齐等仍适用的用例全部保留。


def _seed_platform_node(dsn: str, node_id: str, *, os_value: str | None, arch: str | None) -> None:
    """登记一个节点；`os`/`arch` 可为 NULL（迁移 0015 之前的老节点）。"""
    import psycopg

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
            " registered_at, os, arch, install_dir, os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'pending', 1, 0, '1.0.0', now(), %s, %s, '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (node_id, node_id, f"10.9.9.{abs(hash(node_id)) % 200 + 1}", os_value, arch),
        )


def _node_platform(dsn: str, node_id: str) -> tuple[str | None, str | None]:
    import psycopg

    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT os, arch FROM dfc_node WHERE id = %s", (node_id,)).fetchone()
    assert row is not None, f"节点 {node_id} 不存在"
    return row[0], row[1]


def _tick_agent(dsn: str, node_id: str):
    return _run(
        [
            "-m",
            "dfc.cli.node_agent",
            "--dsn",
            dsn,
            "--once",
            "--node-id",
            node_id,
            "--no-processes",
        ],
        env=_env(),
    )


def test_node_agent_reports_local_platform(api_db: str) -> None:
    """采集进程要把本机 os/arch 补进 `dfc_node`——否则取 NATS 制品只能 409。

    只补 NULL：人工登记过的平台必须保留（那是对该机器的事实声明，采集进程无权覆盖）。
    """
    from dfc.cli import node_agent

    local = node_agent._local_platform()
    assert local["os"] in (None, "windows", "linux")

    # ① 平台为 NULL → 本轮补上自报值
    _seed_platform_node(api_db, "rt-platform-fill", os_value=None, arch=None)
    result = _tick_agent(api_db, "rt-platform-fill")
    assert result.returncode == 0, result.stderr
    tick = next(item for item in _events(result.stdout) if item["event"] == "node_tick")
    assert tick["nodes"] == 1
    assert _node_platform(api_db, "rt-platform-fill") == (local["os"], local["arch"])

    # ② 平台已登记（且与自报不同）→ 保持原值，不被覆盖
    manual_os = "linux" if local["os"] == "windows" else "windows"
    manual_arch = "arm64" if local["arch"] != "arm64" else "amd64"
    _seed_platform_node(api_db, "rt-platform-keep", os_value=manual_os, arch=manual_arch)
    kept = _tick_agent(api_db, "rt-platform-keep")
    assert kept.returncode == 0, kept.stderr
    assert _node_platform(api_db, "rt-platform-keep") == (manual_os, manual_arch)


def test_scheduler_runs_one_tick(api_db: str) -> None:
    result = _run(
        ["-m", "dfc.cli.scheduler", "--dsn", api_db, "--once", "--no-build"],
        env=_env(),
    )
    assert result.returncode == 0, result.stderr
    events = _events(result.stdout)
    ready = next(item for item in events if item["event"] == "scheduler_ready")
    assert ready["epoch"] >= 1
    tick = next(item for item in events if item["event"] == "tick")
    for key in ("reclaimed", "leased", "finalized", "built", "due"):
        assert tick[key] == 0


def test_worker_runs_empty_plan_dir(api_db: str, tmp_path: Path) -> None:
    # worker 取租约前要核节点已登记（`WorkerSupervisor.require_node_admission`）。
    _seed_platform_node(api_db, "rt-cli-worker", os_value=None, arch=None)
    plan_dir = tmp_path / "plans"
    plan_dir.mkdir()
    result = _run(
        [
            "-m",
            "dfc.cli.worker",
            "--dsn",
            api_db,
            "--once",
            "--plan-dir",
            str(plan_dir),
            "--node-id",
            "rt-cli-worker",
        ],
        env=_env(),
    )
    assert result.returncode == 0, result.stderr
    events = _events(result.stdout)
    ready = next(item for item in events if item["event"] == "worker_ready")
    assert ready["node_id"] == "rt-cli-worker"
    assert ready["lease_scope"] == "rt-cli-worker"
    assert any(item["event"] == "worker_stopped" for item in events)


def test_worker_refuses_without_bus(api_db: str, tmp_path: Path) -> None:
    """未声明 DFC_BUS 时 worker 必须拒绝启动（D1 fail-closed，不退化 local）。

    这条是「显式声明」的负向对照：`_env()` 默认给 `local`，这里把它抹掉，验证
    进程真的以配置错误退出、且 stderr 说的是人能读懂的一句话而不是 traceback。
    """
    plan_dir = tmp_path / "plans"
    plan_dir.mkdir()
    result = _run(
        [
            "-m",
            "dfc.cli.worker",
            "--dsn",
            api_db,
            "--once",
            "--plan-dir",
            str(plan_dir),
            "--node-id",
            "rt-cli-no-bus",
        ],
        env=_env(DFC_BUS=None),
    )
    assert result.returncode == 2, result.stderr
    assert "DFC_BUS" in result.stderr
    assert "Traceback" not in result.stderr
