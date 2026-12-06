"""审计 B10：固化只读失败不得照样提交 ready + manifest。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:205`）：「chmod OSError 只 warning，
仍可提交 ready+manifest」，证据位置 `dfc/services/meta/file_input.py:780-785,835-843`。
契约要求「先固化副本，再 CAS 提交 ready 清单」，所以固化失败时回执必须是失败：既不能
对外报 ready（文件仍可写），也不能把这一行永远留在 `validating`（用户无法重试）。
"""

from __future__ import annotations

import asyncio
import pathlib

import pytest

from dfc.services.meta import file_input as fi


DATA = b"id,name\n1,a\n"
SHA = "a" * 64


def _row(state: str = fi.STATE_VALIDATING) -> dict:
    return {
        "id": "f1",
        "ds_id": "ds1",
        "filename": "a.csv",
        "format": "csv",
        "compression": "none",
        "parse_options": {},
        "byte_size": len(DATA),
        "sha256": SHA,
        "state": state,
        "rev": 3,
    }


class _Db:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple]] = []

    async def execute(self, sql: str, params: tuple = ()) -> int:
        self.calls.append((" ".join(str(sql).split()), params))
        return 1


@pytest.fixture()
def frozen(monkeypatch, tmp_path):
    content = tmp_path / "content.bin"
    content.write_bytes(DATA)
    monkeypatch.setattr(fi, "content_path", lambda input_id: content)
    monkeypatch.setattr(fi, "_require_input", lambda *a, **k: _async(_row()))
    monkeypatch.setattr(
        fi, "_validate_file", lambda *a, **k: ({"fields": [{"name": "id", "type": "int"}]}, None)
    )
    audits: list[dict] = []

    async def _record(db, user, action, target, **kwargs):
        audits.append({"action": action, "target": target, **kwargs})
        return None

    monkeypatch.setattr(fi.audit_service, "record_for", _record)
    return {"content": content, "audits": audits}


async def _async(value):
    return value


def _phase_calls(db: _Db) -> list[tuple[str, tuple]]:
    return [call for call in db.calls if "dfc_file_input" in call[0]]


async def _validate(monkeypatch, db: _Db) -> None:
    await fi._validate_in_background(db, user=object(), ds_id="ds1", input_id="f1", ip=None)


def test_freeze_failure_never_commits_ready(monkeypatch, frozen):
    def _boom(path):
        raise OSError(30, "Read-only file system")

    monkeypatch.setattr(fi, "_freeze", _boom)
    db = _Db()
    asyncio.run(_validate(monkeypatch, db))

    settled = _phase_calls(db)
    assert settled, "后台校验一个 SQL 都没发"
    for sql, _params in settled:
        assert "state = %s" in sql
        assert "manifest_hash" not in sql, f"固化失败却提交了清单：{sql}"
    assert not any("0o444" in str(p) for _s, p in settled)


def test_freeze_failure_marks_state_retryable(monkeypatch, frozen):
    def _boom(path):
        raise OSError(30, "Read-only file system")

    monkeypatch.setattr(fi, "_freeze", _boom)
    db = _Db()
    asyncio.run(_validate(monkeypatch, db))

    updates = [(sql, params) for sql, params in _phase_calls(db) if sql.startswith("UPDATE")]
    assert updates, "后台校验没有写回状态"
    sql, params = updates[-1]
    assert params[0] == fi.STATE_UPLOADED, (
        "固化失败的输入必须退回可重试的 uploaded，而不是留在 validating 或报 ready"
    )
    assert fi.STATE_VALIDATING in params, "写回时必须 CAS 在 validating 上"
    payload = getattr(params[1], "obj", params[1])
    text = str(payload)
    assert "固化" in text or "只读" in text, f"last_error 没说明失败原因：{params}"


def test_freeze_failure_is_audited_as_error(monkeypatch, frozen):
    def _boom(path):
        raise OSError(30, "Read-only file system")

    monkeypatch.setattr(fi, "_freeze", _boom)
    db = _Db()
    asyncio.run(_validate(monkeypatch, db))

    assert [a for a in frozen["audits"] if a.get("result") == fi.audit_service.RESULT_ERROR], (
        "固化失败要留审计失败记录"
    )


def test_freeze_success_still_commits_ready(monkeypatch, frozen):
    calls: list[pathlib.Path] = []
    monkeypatch.setattr(fi, "_freeze", lambda path: calls.append(path))
    db = _Db()
    asyncio.run(_validate(monkeypatch, db))

    assert calls, "正常路径没有固化内容"
    sqls = [sql for sql, _p in _phase_calls(db)]
    assert any("manifest_hash" in sql and "state = %s" in sql for sql in sqls), sqls
