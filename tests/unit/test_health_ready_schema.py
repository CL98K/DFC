"""`/readyz` 的 schema 判据：库内登记的 manifest 摘要必须等于代码侧摘要。

设计（架构 2997）：目标 schema 的版本与摘要在 `dfc_schema_version` 登记，
结构一致才 ready；不一致时不得放行。这里钉住三条语义：

1. ``expected_schema_checksum()`` 取的是代码侧 manifest 摘要，与库内登记同尺子；
2. ``check_schema_checksum()`` 只在**恰好相等**时通过——缺登记、落后、超前都报错；
3. 摘要不匹配时 `/readyz` 必须 503，且 schema 项 ``reason_code == "schema_mismatch"``。
"""

from __future__ import annotations

import asyncio
import types

import pytest

from dfc.store import schema as db_schema
from dfc.web.handlers import health

EXPECTED = "a" * 64


def test_expected_checksum_is_the_code_side_manifest():
    """期望值就是 manifest 摘要：64 个十六进制字符，且稳定可复现。"""
    actual = health.expected_schema_checksum()
    assert actual == db_schema.manifest_checksum()
    assert len(actual) == 64
    assert set(actual) <= set("0123456789abcdef")


def test_expected_checksum_changes_when_schema_files_change(monkeypatch):
    """schema 文件内容变了，摘要必须跟着变（否则探针认不出结构漂移）。"""
    before = health.expected_schema_checksum()
    monkeypatch.setattr(db_schema, "manifest_checksum", lambda: "b" * 64)
    assert health.expected_schema_checksum() == "b" * 64
    assert before != "b" * 64


def test_check_checksum_accepts_equal_value():
    health.check_schema_checksum(EXPECTED, EXPECTED)  # 不抛即通过


def test_check_checksum_rejects_missing_registration():
    """全新库没登记（NULL）就是结构未装好，必须报错。"""
    with pytest.raises(RuntimeError):
        health.check_schema_checksum(None, EXPECTED)


def test_check_checksum_rejects_other_revision():
    """库内登记的是另一版结构：落后与超前同等处理，一律不放行。"""
    with pytest.raises(RuntimeError):
        health.check_schema_checksum("c" * 64, EXPECTED)


def test_check_checksum_is_case_sensitive():
    """摘要按原样比较，不做大小写归一，避免把不同结构当成一致。"""
    with pytest.raises(RuntimeError):
        health.check_schema_checksum(EXPECTED.upper(), EXPECTED)


# --------------------------------------------------------------------------- #
# /readyz 端到端（不连库：假 ctx.db）
# --------------------------------------------------------------------------- #


class _FakeDb:
    def __init__(self, applied: str | None) -> None:
        self.applied = applied

    async def ping(self) -> bool:
        return True

    async def fetch_value(self, _sql: str) -> str | None:
        return self.applied


class _FakeReady:
    """只借用真实 handler 的三个检查与 `get()`，其余用假对象顶替。"""

    get = health.ReadyHandler.get
    _database = health.ReadyHandler._database
    _schema = health.ReadyHandler._schema
    _keyring = health.ReadyHandler._keyring

    def __init__(self, applied: str | None) -> None:
        self.ctx = types.SimpleNamespace(db=_FakeDb(applied), keyring=object())
        self.settings = {"dfc": types.SimpleNamespace(instance_id="api-test")}
        self.status: int | None = None
        self.payload: dict | None = None

    def _instance(self) -> str:
        return "api-test"

    def write_payload(self, status: int, payload: dict) -> None:
        self.status = status
        self.payload = payload


def test_readyz_is_200_when_manifest_matches(monkeypatch):
    monkeypatch.setattr(health, "expected_schema_checksum", lambda: EXPECTED)
    ready = _FakeReady(applied=EXPECTED)
    asyncio.run(ready.get())
    assert ready.status == 200
    assert ready.payload is not None
    assert ready.payload["ok"] is True
    deps = ready.payload["dependencies"]
    # 六项只读门禁（`dfc.cli.startup_gates.GATES`）一项不少、一项不多，键序稳定
    assert list(deps) == ["database", "schema", "keyring", "settings", "lease", "backup"]
    assert {name: (deps[name]["state"], deps[name]["reason_code"]) for name in (
        "database",
        "schema",
        "keyring",
    )} == {
        "database": ("ok", "ok"),
        "schema": ("ok", "ok"),
        "keyring": ("ok", "ok"),
    }


def test_readyz_is_503_when_manifest_differs(monkeypatch):
    monkeypatch.setattr(health, "expected_schema_checksum", lambda: EXPECTED)
    ready = _FakeReady(applied="d" * 64)
    asyncio.run(ready.get())
    assert ready.status == 503
    assert ready.payload is not None
    assert ready.payload["ok"] is False
    item = ready.payload["dependencies"]["schema"]
    assert (item["state"], item["reason_code"]) == ("failed", "schema_mismatch")
