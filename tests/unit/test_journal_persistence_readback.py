"""A11 单测：journal/outbox 的成功返回必须有独立持久化回读证据。

覆盖三点（不依赖 PG / 真实断电）：
1. journal append 在 fsync 后用独立读句柄回读字节段，短读 / head 未持久不得返回成功；
2. fetch 只从权威 ``records.log`` 回读并验链，内存索引不能冒充介质；
3. outbox 的 confirmed 早返回与 CAS 成功返回都要重新读独立日志 + 独立 PG 行。

真实断电、磁盘故障、真实 PG 回读需集成环境，本文件不伪造。
"""

from __future__ import annotations

import json

import pytest

import support

from dfc.services.workspace import deletion_outbox as outbox
from dfc.services.workspace import journal_service as js


_BASE_RECORD = {
    "schema_version": 1,
    "event_type": "workspace.deletion.completed",
    "event_id": "evt-1",
    "workspace_id": "ws-1",
    "operation_id": "op-1",
    "workspace_revision": 3,
    "requested_at": "2026-01-01T00:00:00+08:00",
    "requested_by": "admin",
    "request_hash": "0" * 64,
    "audit_snapshot": {"a": 1, "b": [1, 2, 3]},
}


def _journal(tmp_path) -> js.JournalService:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    private = Ed25519PrivateKey.from_private_bytes(
        bytes.fromhex(support.JOURNAL_TEST_KEY)
    )
    return js.JournalService(tmp_path / "journal", private, "k1")


def _append_one(service: js.JournalService):
    async def body():
        return await service.append(dict(_BASE_RECORD))

    return support.run(body)


# --------------------------------------------------------------------------- #
# journal：写后独立回读
# --------------------------------------------------------------------------- #
def test_append_returns_only_after_disk_readback(tmp_path) -> None:
    service = _journal(tmp_path)
    receipt = _append_one(service)

    raw = service.log_path.read_bytes()
    assert raw.endswith(b"\n")
    on_disk = json.loads(raw.rstrip(b"\n"))
    assert on_disk["event_id"] == "evt-1"
    assert on_disk["record_hash"] == receipt["record_hash"]
    assert service.head_path.exists()

    async def body():
        fetched = await service.fetch("evt-1")
        assert fetched == on_disk
        assert fetched["sequence"] == 1
        assert await service.verify_chain() == 1

    support.run(body)


def test_append_fails_when_readback_is_short(tmp_path, monkeypatch) -> None:
    """模拟写到一半：fsync 后回读字节数不足，不得返回收据、不得写索引。"""
    service = _journal(tmp_path)
    original = service._append_line

    def truncated(record):
        offset, length = original(record)
        with open(service.log_path, "r+b") as handle:
            handle.truncate(offset + length - 1)
        return offset, length

    monkeypatch.setattr(service, "_append_line", truncated)

    async def body():
        with pytest.raises(js.JournalUnavailable):
            await service.append(dict(_BASE_RECORD))

    support.run(body)
    assert "evt-1" not in (service._index or {})


def test_append_fails_when_head_not_persisted(tmp_path, monkeypatch) -> None:
    """日志行 fsync 了但 head 没落盘 → 未确认持久化，不得返回成功。"""
    service = _journal(tmp_path)
    monkeypatch.setattr(service, "_write_head", lambda record: None)

    async def body():
        with pytest.raises(js.JournalUnavailable):
            await service.append(dict(_BASE_RECORD))

    support.run(body)
    assert "evt-1" not in (service._index or {})


def test_index_is_only_written_after_confirmation(tmp_path, monkeypatch) -> None:
    """回读确认发生前，内存索引里不能先出现这条记录。"""
    service = _journal(tmp_path)
    seen: list[dict] = []
    original = service._confirm_appended

    def spy(record, offset, length):
        seen.append(dict(service._index or {}))
        return original(record, offset, length)

    monkeypatch.setattr(service, "_confirm_appended", spy)

    receipt = _append_one(service)
    assert seen and "evt-1" not in seen[0]
    assert (service._index or {})["evt-1"]["record_hash"] == receipt["record_hash"]


def test_fetch_never_trusts_memory_index(tmp_path) -> None:
    """索引被污染/伪造时，fetch 仍以磁盘为准：假的返回 None，改过的被覆盖。"""
    service = _journal(tmp_path)
    receipt = _append_one(service)
    cached = dict(service._index["evt-1"])
    cached["requested_by"] = "cached-attacker"
    service._index = {
        "evt-1": cached,
        "evt-ghost": {"event_id": "evt-ghost", "record_hash": "f" * 64},
    }

    async def body():
        fetched = await service.fetch("evt-1")
        assert fetched["requested_by"] == "admin"
        assert fetched["record_hash"] == receipt["record_hash"]
        assert await service.fetch("evt-ghost") is None

    support.run(body)


def test_fetch_rejects_tampered_disk_even_with_cache(tmp_path) -> None:
    """磁盘被改后，即使索引里是旧的好记录，fetch 也必须报完整性错误。"""
    service = _journal(tmp_path)
    _append_one(service)
    parsed = json.loads(service.log_path.read_bytes().rstrip(b"\n"))
    parsed["requested_by"] = "attacker"
    service.log_path.write_bytes(json.dumps(parsed).encode("utf-8") + b"\n")

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await service.fetch("evt-1")

    support.run(body)


# --------------------------------------------------------------------------- #
# outbox：独立日志 + 独立 PG 回读
# --------------------------------------------------------------------------- #
class _FakeDB:
    """只实现 `_row` 走到的 fetch_one，按 SQL 类型返回预置行。"""

    def __init__(self, loads, cas_result=None):
        self.loads = list(loads)
        self.cas_result = cas_result
        self.kinds: list[str] = []

    async def fetch_one(self, sql, params=()):
        normalized = " ".join(sql.split())
        if normalized.startswith("SELECT"):
            self.kinds.append("select")
            if not self.loads:
                raise AssertionError("unexpected SELECT")
            return self.loads.pop(0)
        if normalized.startswith("UPDATE"):
            self.kinds.append("update")
            return self.cas_result
        raise AssertionError(f"unexpected SQL: {normalized}")


def _payload() -> dict:
    return {
        "requested_at": "2026-01-01T00:00:00+08:00",
        "requested_by": "admin",
        "audit_snapshot": {"a": 1},
    }


def _outbox_row(state: str, **over):
    row = {
        "event_id": "evt-1",
        "operation_id": "op-1",
        "workspace_id": "ws-1",
        "workspace_revision": 7,
        "request_hash": "a" * 64,
        "event_type": "workspace.deletion.completed",
        "payload": _payload(),
        "state": state,
        "attempts": 0,
        "journal_ref": None,
        "journal_hash": None,
        "journal_sequence": None,
        "journaled_at": None,
    }
    row.update(over)
    return row


def _confirmed_row(**over):
    return _outbox_row("confirmed", **{
        "journal_ref": "journal/records.log#evt-1",
        "journal_hash": "f" * 64,
        "journal_sequence": 3,
        "journaled_at": "2026-01-01T00:00:01+08:00",
        **over,
    })


def _journal_record(**over):
    record = {
        "schema_version": 1,
        "event_type": "workspace.deletion.completed",
        "event_id": "evt-1",
        "workspace_id": "ws-1",
        "operation_id": "op-1",
        "workspace_revision": 7,
        "requested_at": "2026-01-01T00:00:00+08:00",
        "requested_by": "admin",
        "request_hash": "a" * 64,
        "audit_snapshot": {"a": 1},
        "record_hash": "f" * 64,
        "sequence": 3,
    }
    record.update(over)
    return record


_UNSET = object()


def _patch_journal(monkeypatch, *, stored=_UNSET, receipt=None):
    calls: list[tuple[str, str]] = []

    async def fake_append(record):
        calls.append(("append", record["event_id"]))
        if isinstance(receipt, Exception):
            raise receipt
        return receipt or {
            "event_id": "evt-1",
            "sequence": 3,
            "record_hash": "f" * 64,
            "journal_ref": "journal/records.log#evt-1",
        }

    async def fake_fetch(event_id):
        calls.append(("fetch", event_id))
        if isinstance(stored, Exception):
            raise stored
        return _journal_record() if stored is _UNSET else stored

    monkeypatch.setattr(outbox.journal_service, "append", fake_append)
    monkeypatch.setattr(outbox.journal_service, "fetch", fake_fetch)
    return calls


def test_outbox_confirmed_early_return_requires_journal_record(monkeypatch) -> None:
    _patch_journal(monkeypatch, stored=None)
    db = _FakeDB([_confirmed_row()])

    async def body():
        with pytest.raises(js.JournalUnavailable):
            await outbox.confirm_inline(db, "evt-1")

    support.run(body)


def test_outbox_confirmed_early_return_rejects_hash_mismatch(monkeypatch) -> None:
    _patch_journal(monkeypatch, stored=_journal_record(record_hash="g" * 64))
    db = _FakeDB([_confirmed_row()])

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await outbox.confirm_inline(db, "evt-1")

    support.run(body)


def test_outbox_confirmed_early_return_rereads_pg(monkeypatch) -> None:
    """早返回也不能用第一次 SELECT 的快照：第二次独立 SELECT 必须仍是 confirmed。"""
    _patch_journal(monkeypatch)
    first = _confirmed_row()
    fresh = _confirmed_row(journaled_at="2026-01-01T00:00:02+08:00")
    db = _FakeDB([first, fresh])

    async def body():
        return await outbox.confirm_inline(db, "evt-1")

    result = support.run(body)
    assert result is fresh
    assert db.kinds == ["select", "select"]


def test_outbox_confirmed_early_return_rejects_stale_pg(monkeypatch) -> None:
    _patch_journal(monkeypatch)
    db = _FakeDB([_confirmed_row(), _outbox_row("appended")])

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await outbox.confirm_inline(db, "evt-1")

    support.run(body)


def test_outbox_cas_success_returns_independent_pg_readback(monkeypatch) -> None:
    """RETURNING 的 6 列不是证据：CAS 后必须重新 SELECT 完整 confirmed 行。"""
    calls = _patch_journal(monkeypatch)
    fresh = _confirmed_row()
    db = _FakeDB([_outbox_row("pending"), fresh], cas_result={
        "event_id": "evt-1",
        "operation_id": "op-1",
        "workspace_id": "ws-1",
        "workspace_revision": 7,
        "state": "confirmed",
    })

    async def body():
        return await outbox.confirm_inline(db, "evt-1")

    result = support.run(body)
    assert result is fresh
    assert result["journal_ref"] == "journal/records.log#evt-1"
    assert result["journaled_at"]
    assert calls == [("append", "evt-1"), ("fetch", "evt-1")]
    assert db.kinds == ["select", "update", "select"]


def test_outbox_cas_success_rejects_bad_pg_readback(monkeypatch) -> None:
    _patch_journal(monkeypatch)
    db = _FakeDB(
        [_outbox_row("pending"), _confirmed_row(journal_hash="g" * 64)],
        cas_result={"event_id": "evt-1", "state": "confirmed"},
    )

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await outbox.confirm_inline(db, "evt-1")

    support.run(body)


def test_outbox_append_not_called_for_quarantine(monkeypatch) -> None:
    calls = _patch_journal(monkeypatch)
    db = _FakeDB([_outbox_row("quarantine")])

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await outbox.confirm_inline(db, "evt-1")

    support.run(body)
    assert calls == []
