"""启动/配置门禁（docs/impl/文档与实现差异.md 第 42-44 行的 9 项）。

全部用例确定性、无需真实 NATS：连接通过构造参数注入 fake；DB 用最小 fake；
只有目录可写/磁盘预算校验触碰本机临时目录。
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from dfc import config
from dfc.cli import preflight as pf
from dfc.store import schema as db_schema


class FakeDB:
    """只实现门禁用到的 ping / fetch_value。"""

    def __init__(self, *, ping=True, server_epoch=None, counts=None):
        self.ping_ok = ping
        self.server_epoch = time.time() if server_epoch is None else server_epoch
        self.counts = counts or {}

    async def ping(self):
        return self.ping_ok

    async def fetch_value(self, sql, params=None):
        if "clock_timestamp" in sql:
            return self.server_epoch
        if "dfc_setting" in sql:
            return self.counts.get("settings", 25)
        if "dfc_role" in sql:
            return self.counts.get("roles", 12)
        if "role = 'super'" in sql:
            return self.counts.get("super", 1)
        if "dfc_workspace" in sql:
            return self.counts.get("workspace", 1)
        raise AssertionError(f"未预期的 SQL: {sql}")


def test_db_clock_gate_passes_when_close():
    db = FakeDB(server_epoch=time.time())
    offset = __import__("asyncio").run(pf.check_db_clock(db, limit_seconds=5))
    assert abs(offset) < 5


def test_db_clock_gate_rejects_skew():
    db = FakeDB(server_epoch=time.time() + 60)
    with pytest.raises(pf.StartupGateError, match="时钟|偏移|skew"):
        __import__("asyncio").run(pf.check_db_clock(db, limit_seconds=5))


def test_db_clock_gate_rejects_unreachable_db():
    db = FakeDB(ping=False)
    with pytest.raises(pf.StartupGateError):
        __import__("asyncio").run(pf.check_db_clock(db, limit_seconds=5))


def test_ordered_startup_stops_on_first_failure():
    seen = []

    async def ok(name):
        seen.append(name)

    async def boom():
        seen.append("schema")
        raise pf.StartupGateError("schema 失败")

    async def never():
        seen.append("keyring")

    with pytest.raises(pf.StartupGateError):
        __import__("asyncio").run(
            pf.run_ordered(
                (("database", lambda: ok("database")), ("schema", boom), ("keyring", never))
            )
        )
    assert seen == ["database", "schema"]


def test_ordered_startup_runs_all_in_declared_order():
    seen = []

    async def step(name):
        seen.append(name)

    order = __import__("asyncio").run(
        pf.run_ordered(
            (
                ("database", lambda: step("database")),
                ("schema", lambda: step("schema")),
                ("keyring", lambda: step("keyring")),
                ("nats", lambda: step("nats")),
            )
        )
    )
    assert order == ("database", "schema", "keyring", "nats")
    assert seen == ["database", "schema", "keyring", "nats"]


def test_manifest_checksum_mismatch_rejected():
    with pytest.raises(db_schema.SchemaError, match="拒绝启动"):
        db_schema.check_manifest("frozen-checksum", expected="code-checksum")


def test_manifest_checksum_match_passes():
    assert db_schema.check_manifest("same", expected="same") == "same"


def test_manifest_missing_rejected_with_migrate_hint():
    with pytest.raises(db_schema.SchemaError, match="--migrate-only"):
        db_schema.check_manifest(None)


def test_schema_deep_verify_passes_on_migrated_db(migrated_dsn):
    """真实迁移库上 checksum + manifest 对象完整性都通过（对照上面的拒绝用例）。"""
    pf.check_schema(migrated_dsn)


def test_keyring_missing_rejected():
    with pytest.raises(pf.StartupGateError, match="密钥"):
        __import__("asyncio").run(pf.check_keyring(FakeDB(), None))


def test_keyring_cipher_count_error_rejected_as_failure_not_zero():
    keyring = config.SecretKeyring("k1", bytes(range(32)))

    async def broken_counter(db):
        raise RuntimeError("cipher probe exploded")

    with pytest.raises(pf.StartupGateError, match="密文计数异常"):
        __import__("asyncio").run(pf.check_keyring(FakeDB(), keyring, counter=broken_counter))


def test_keyring_passes_with_usable_key_and_zero_ciphertext():
    keyring = config.SecretKeyring("k1", bytes(range(32)))

    async def zero(db):
        return 0

    total = __import__("asyncio").run(pf.check_keyring(FakeDB(), keyring, counter=zero))
    assert total == 0


def test_bootstrap_missing_seed_rejected_without_writing():
    db = FakeDB(counts={"settings": 0, "roles": 0, "super": 0, "workspace": 0})
    with pytest.raises(pf.StartupGateError, match="--bootstrap"):
        __import__("asyncio").run(pf.check_bootstrap(db, None, provision=False))


def test_bootstrap_verified_when_seed_present():
    mode = __import__("asyncio").run(pf.check_bootstrap(FakeDB(), None, provision=False))
    assert mode == "verified"


def test_bootstrap_writes_only_when_explicitly_requested():
    calls = []

    async def bootstrapper(db, keyring, logger):
        calls.append((db, keyring))

    mode = __import__("asyncio").run(
        pf.check_bootstrap(FakeDB(), None, provision=True, bootstrapper=bootstrapper)
    )
    assert mode == "seeded"
    assert len(calls) == 1


class FakeNats:
    def __init__(self):
        self.is_closed = False
        self.flushed = False

    async def flush(self):
        self.flushed = True


def test_nats_connect_failure_rejected():
    async def refuse():
        raise ConnectionError("nats down")

    with pytest.raises(pf.StartupGateError, match="NATS"):
        __import__("asyncio").run(pf.check_nats(kind="nats", connect=refuse, production=False))


def test_nats_heartbeat_passes_with_injected_client():
    client = FakeNats()
    closed = []

    async def connect():
        return client

    kind = __import__("asyncio").run(
        pf.check_nats(
            kind="nats",
            connect=connect,
            production=False,
            on_close=lambda c: closed.append(c),
        )
    )
    assert kind == "nats"
    assert client.flushed is True
    assert closed == [client]


def test_nats_local_rejected_in_production():
    with pytest.raises(pf.StartupGateError, match="生产环境必须"):
        __import__("asyncio").run(pf.check_nats(kind="local", production=True))


def test_monitor_settings_read_independent_env():
    settings = pf.load_monitor_settings(
        {
            "DFC_MONITOR_ROLES": "api,node",
            "DFC_MONITOR_INTERVAL": "2.5",
            "DFC_MONITOR_STABLE_SECONDS": "30",
            "DFC_MONITOR_MAX_FAILURES": "3",
            "DFC_MONITOR_NODE_ID": "mon-1",
        }
    )
    assert settings["roles"] == ("api", "node")
    assert settings["interval"] == 2.5
    assert settings["max_failures"] == 3
    assert settings["node_id"] == "mon-1"


def test_monitor_settings_reject_unknown_role():
    with pytest.raises(pf.StartupGateError, match="未知控制"):
        pf.load_monitor_settings({"DFC_MONITOR_ROLES": "api,worker"})


def test_monitor_env_rejects_business_secret():
    with pytest.raises(pf.StartupGateError, match="业务 secret"):
        pf.check_monitor_environment({"DFC_SECRET_KEY": "leaked"})


def test_monitor_env_allows_minimal_dsn_only():
    # 策略变更（task-29）：monitor 的 DSN 允许来自自己的角色 env 文件，
    # 但同一环境里出现业务主密钥仍然拒启。
    pf.check_monitor_environment(
        {"DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc"}
    )
    with pytest.raises(pf.StartupGateError, match="DFC_SECRET_KEY"):
        pf.check_monitor_environment(
            {
                "DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc",
                "DFC_SECRET_KEY": "k",
            }
        )


def test_default_monitor_env_path_follows_role_env_layout(monkeypatch):
    monkeypatch.setattr(pf.os, "name", "nt")
    assert pf.default_monitor_env_path(
        {"ProgramData": r"C:\ProgramData"}
    ) == r"C:\ProgramData\dfc\etc\dfc-monitor.env"
    assert pf.default_monitor_env_path(
        {"DFC_MONITOR_ENV_FILE": "D:/etc/dfc/dfc-monitor.env"}
    ) == "D:/etc/dfc/dfc-monitor.env"
    monkeypatch.setattr(pf.os, "name", "posix")
    assert pf.default_monitor_env_path({}) == "/etc/dfc/dfc-monitor.env"
    assert pf.default_monitor_env_path(
        {"DFC_MONITOR_ENV_FILE": "/srv/dfc/dfc-monitor.env"}
    ) == "/srv/dfc/dfc-monitor.env"


def test_monitor_self_env_reads_role_file(tmp_path):
    role_file = tmp_path / "dfc-monitor.env"
    role_file.write_text(
        "DFC_MONITOR_NODE_ID=from-file\n"
        "DFC_DB_DSN=postgresql://dfc_monitor@127.0.0.1/dfc\n",
        encoding="utf-8",
    )
    merged = pf.monitor_self_env(
        {"DFC_MONITOR_NODE_ID": "from-process", "PATH": "/usr/bin"},
        path=str(role_file),
    )
    # 显式进程环境优先；文件里的 DSN 进入 monitor 自用环境。
    assert merged["DFC_MONITOR_NODE_ID"] == "from-process"
    assert merged["DFC_DB_DSN"] == "postgresql://dfc_monitor@127.0.0.1/dfc"
    assert merged["PATH"] == "/usr/bin"


def test_monitor_self_env_missing_file_is_empty(tmp_path):
    merged = pf.monitor_self_env({"PATH": "/usr/bin"}, path=str(tmp_path / "absent.env"))
    assert merged == {"PATH": "/usr/bin"}


def test_resolve_dependency_dsn_prefers_env_file_and_marks_cli_compat():
    env = {"DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc"}
    assert pf.resolve_dependency_dsn("postgresql://postgres:secret@h/db", env) == (
        "postgresql://dfc_monitor@127.0.0.1/dfc",
        "env_file",
    )
    assert pf.resolve_dependency_dsn("postgresql://postgres:secret@h/db", {}) == (
        "postgresql://postgres:secret@h/db",
        "cli_compat",
    )
    assert pf.resolve_dependency_dsn(None, {}) == (None, "none")


def test_monitor_child_env_strips_business_secret():
    cleaned = pf.monitor_child_environment(
        {
            "PATH": "/usr/bin",
            "DFC_SECRET_KEY": "x",
            "DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc",
            "DFC_MONITOR_NODE_ID": "m",
        }
    )
    # DSN 也不许进四个控制的继承环境：它们各自从 dfc-<role>.env 取。
    assert cleaned == {"PATH": "/usr/bin", "DFC_MONITOR_NODE_ID": "m"}


class NodeArgs:
    def __init__(self, node_id=None, execute=False, known_hosts=None):
        self.node_id = node_id
        self.execute_os_operations = execute
        self.known_hosts = known_hosts


def test_node_without_identity_rejected():
    with pytest.raises(pf.StartupGateError, match="节点身份"):
        pf.require_node_identity(NodeArgs(), env={})


def test_node_with_identity_passes():
    assert pf.require_node_identity(NodeArgs(node_id="n1"), env={}) == "n1"


def test_node_executor_requires_known_hosts():
    with pytest.raises(pf.StartupGateError, match="known_hosts"):
        pf.require_node_identity(NodeArgs(node_id="n1", execute=True), env={})


def test_upload_staging_missing_config_rejected():
    with pytest.raises(pf.StartupGateError, match="DFC_NODE_UPLOAD_STAGING_DIR"):
        pf.check_upload_staging(path="", budget=1)


def test_upload_staging_missing_directory_rejected(tmp_path):
    with pytest.raises(pf.StartupGateError, match="不存在"):
        pf.check_upload_staging(tmp_path / "nope", budget=1)


def test_upload_staging_file_instead_of_dir_rejected(tmp_path):
    target = tmp_path / "file"
    target.write_text("x", encoding="utf-8")
    with pytest.raises(pf.StartupGateError, match="不是目录"):
        pf.check_upload_staging(target, budget=1)


def test_upload_staging_budget_too_large_rejected(tmp_path):
    class Usage:
        free = 0

    # 预算本身合法（1MiB，设计下界），剩下空间不足才由「空间不足」把门。
    with pytest.raises(pf.StartupGateError, match="空间不足"):
        pf.check_upload_staging(tmp_path, budget=1024 * 1024, disk_usage=lambda p: Usage())


def test_upload_staging_ready_passes(tmp_path):
    class Usage:
        free = 10**9

    directory, budget, free = pf.check_upload_staging(
        tmp_path, budget=1024 * 1024, disk_usage=lambda p: Usage()
    )
    assert directory == str(tmp_path)
    assert budget == 1024 * 1024
    assert free == 10**9


@pytest.mark.parametrize("budget", [1024 * 1024 - 1, 256 * 1024 * 1024 + 1])
def test_upload_staging_budget_out_of_range_rejected(tmp_path, budget):
    """闭区间外一律拒启：不做就近夹取，《部署与运维》§3.1 `:156`。"""

    class Usage:
        free = 10**9

    with pytest.raises(pf.StartupGateError, match=r"1048576\.\.268435456"):
        pf.check_upload_staging(tmp_path, budget=budget, disk_usage=lambda p: Usage())


def test_role_secrets_missing_required_in_production_rejected():
    with pytest.raises(pf.StartupGateError, match="缺少必需的 secret"):
        pf.check_role_secrets("api", env={"DFC_DB_DSN": "postgresql://x"}, production=True)


def test_role_secrets_present_passes():
    result = pf.check_role_secrets(
        "worker",
        env={"DFC_DB_DSN": "postgresql://x", "DFC_SECRET_KEY": "k"},
        production=True,
    )
    assert result["missing"] == []


def test_role_secrets_monitor_allows_dsn_but_rejects_master_key():
    # 最小权限 DSN 是 monitor 唯一允许的 secret；业务主密钥仍拒启。
    result = pf.check_role_secrets(
        "monitor",
        env={"DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc"},
        production=True,
    )
    assert result["action"] == "reject_extra"
    with pytest.raises(pf.StartupGateError, match="monitor"):
        pf.check_role_secrets(
            "monitor",
            env={
                "DFC_DB_DSN": "postgresql://dfc_monitor@127.0.0.1/dfc",
                "DFC_SECRET_KEY": "k",
            },
            production=True,
        )
