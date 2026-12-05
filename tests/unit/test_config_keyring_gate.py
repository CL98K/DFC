"""启动期密钥门禁（D-183 / 架构 :2524-2528）的单元测试。

设计口径（`dfc/config.py` 段注释与 `dfc/app.py::_keyring_gate`）：
1. 库里有密文 + 没配密钥 → 拒绝启动（只报行数，不打印密文/密钥）；
2. 密钥非法（非 base64、解码后不是 32 字节）→ 拒绝启动；
3. 有密文 + 有密钥 → 通过，且不为了检查去连库探测；
4. 没有密文 + 没配密钥 → 正常启动（开发态），只留一行告警。

这里全部用假连接，不连真库：门禁的职责是「读到行数就决策」，真库行为由集成测试覆盖。
"""

from __future__ import annotations

import asyncio
import base64
from typing import Any

import pytest

from dfc import config
from dfc.app import _keyring_gate


class _FakeDatabase:
    """按 SQL 形状应答的假库：`to_regclass` / `information_schema.columns` / `count(*)`。"""

    def __init__(
        self,
        counts: dict[str, int] | None = None,
        *,
        tables: set[str] | None = None,
        columns: dict[str, list[str]] | None = None,
    ) -> None:
        self.counts = counts or {}
        self.tables = set(self.counts) if tables is None else tables
        self.columns = columns if columns is not None else {
            table: list(names) for table, names in config.KEYRING_CIPHER_COLUMNS
        }
        self.queries: list[str] = []

    async def fetch_value(self, sql: str, params: Any = ()) -> Any:
        self.queries.append(sql)
        if "to_regclass" in sql:
            return (params or ("",))[0] in self.tables
        if "count(*)" in sql:
            table = str(sql).split("FROM ", 1)[1].split(" ", 1)[0]
            return int(self.counts.get(table, 0))
        raise AssertionError(f"门禁发了未预期的查询：{sql}")

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        self.queries.append(sql)
        if "information_schema.columns" in sql:
            names = self.columns.get(str(params[0]), [])
            return [{"column_name": name} for name in names]
        raise AssertionError(f"门禁发了未预期的查询：{sql}")


class _UntouchableDatabase:
    """有密钥时门禁不该碰库：任何访问都是缺陷。"""

    async def fetch_value(self, sql: str, params: Any = ()) -> Any:  # pragma: no cover - 防御
        raise AssertionError(f"有密钥时不应探测数据库：{sql}")

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:  # pragma: no cover
        raise AssertionError(f"有密钥时不应探测数据库：{sql}")


def _run_gate(db: Any, keyring: Any) -> None:
    asyncio.run(_keyring_gate(db, keyring))


def test_gate_refuses_startup_when_ciphertext_without_key() -> None:
    """有密文、没配密钥 → 拒启；文案只报行数，不带密文/密钥。"""
    db = _FakeDatabase({"dfc_node": 2, "dfc_datasource": 1})
    with pytest.raises(config.ConfigError) as blocked:
        _run_gate(db, None)
    message = str(blocked.value)
    assert "检测到 3 行已加密凭据" in message
    assert config.SECRET_KEY_ENV in message
    # 不能把密文或密钥本身写进异常文案
    assert "v1:" not in message
    assert "os_username_cipher" not in message


def test_gate_counts_node_and_datasource_rows_together() -> None:
    """节点 OS 传输凭据与数据源口令任一有密文都要拦。"""
    node_only = _FakeDatabase({"dfc_node": 1}, tables={"dfc_node"})
    with pytest.raises(config.ConfigError):
        _run_gate(node_only, None)

    source_only = _FakeDatabase({"dfc_datasource": 4}, tables={"dfc_datasource"})
    with pytest.raises(config.ConfigError) as blocked:
        _run_gate(source_only, None)
    assert "4 行" in str(blocked.value)


def test_gate_passes_when_no_ciphertext_and_no_key() -> None:
    """空库 + 没配密钥 → 正常启动（开发态）。"""
    db = _FakeDatabase({}, tables=set())
    _run_gate(db, None)


def test_gate_tolerates_missing_columns() -> None:
    """迁移未跑完（列还没加）也不能挡住启动。"""
    db = _FakeDatabase({"dfc_node": 0}, tables={"dfc_node"}, columns={"dfc_node": []})
    _run_gate(db, None)


def test_gate_probe_failure_does_not_block_startup() -> None:
    """探测本身报错（老库、权限受限）按没有密文处理，不阻塞启动。"""

    class _BrokenDatabase:
        async def fetch_value(self, sql: str, params: Any = ()) -> Any:
            raise RuntimeError("relation does not exist")

        async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
            raise RuntimeError("relation does not exist")

    _run_gate(_BrokenDatabase(), None)


def test_gate_skips_database_when_key_present() -> None:
    """有密钥 → 直接通过，不为探测连库。"""
    _run_gate(_UntouchableDatabase(), config.SecretKeyring("k1", bytes(range(32))))


def test_load_keyring_rejects_malformed_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """密钥不是合法 base64 → ConfigError（拒启）。"""
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)
    monkeypatch.setenv(config.SECRET_KEY_ENV, "not-a-base64-key!!")
    with pytest.raises(config.ConfigError) as blocked:
        config.load_keyring()
    assert "base64" in str(blocked.value)


def test_load_keyring_rejects_wrong_length(monkeypatch: pytest.MonkeyPatch) -> None:
    """密钥解码后不是 32 字节 → ConfigError（拒启）。"""
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)
    monkeypatch.setenv(config.SECRET_KEY_ENV, base64.b64encode(bytes(range(16))).decode("ascii"))
    with pytest.raises(config.ConfigError) as blocked:
        config.load_keyring()
    assert str(config.SECRET_KEY_BYTES) in str(blocked.value)


def test_load_keyring_accepts_32_byte_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """合法密钥 → 正常加载，指纹不是完整密钥。"""
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)
    raw = bytes(range(32))
    monkeypatch.setenv(config.SECRET_KEY_ENV, base64.b64encode(raw).decode("ascii"))
    keyring = config.load_keyring()
    assert keyring is not None
    assert keyring.active == raw
    assert len(keyring.fingerprint()) < 64
