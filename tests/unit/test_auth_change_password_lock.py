"""A10：改密事务锁内必须复核会话 `revoked_at`（纯单测，隔离 fixture）。

设计依据 `docs/impl/design-sync-20261205.md` 第 3 节 A10：撤销只写
`dfc_session.revoked_at` 并保留行供审计；若 `change_password` 在锁内只判
`expires_at` / `last_seen_at`，已撤销但时间戳仍有效的当前会话会被当成有效，
从而在改密事务里被「复活」。同理，改密撤销其他会话也必须写 `revoked_at`
而不是物理删除，保持与 `session.revoke_others` 的 `revoked_at IS NULL` 口径一致。

这里用内存 fixture 模拟 `dfc_user` / `dfc_session` 的行级状态，覆盖锁内读取、
拒绝路径不落写、成功路径只撤销不删行；真实并发事务本机未跑（UNRUN）。
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from dfc.common.errors import ApiError
from dfc.services.auth import password as passwords
from dfc.services.auth import service as auth_service

import support

ACCOUNT = "alice"
OLD_PASSWORD = "OldPass!23"
NEW_PASSWORD = "NewPass!456"
DB_NOW = "2026-12-05 10:00:00"


class _Cursor:
    """psycopg cursor 的最小替身：只支持本服务用到的 fetchone / rowcount。"""

    def __init__(self, rows=(), rowcount=0):
        self._rows = list(rows)
        self.rowcount = rowcount

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _State:
    def __init__(self, *, session_revoked_at=None, expires_at=None):
        self.db_now = DB_NOW
        self.user = {
            "id": "u_1",
            "account": ACCOUNT,
            "name": "爱丽丝",
            "role": "normal",
            "status": "active",
            "password_hash": passwords.hash_password(OLD_PASSWORD),
        }
        self.must_change_password = 1
        self.sessions = [
            {
                "account": ACCOUNT,
                "token_hash": "tok_current",
                "last_seen_at": "2026-12-05 09:55:00",
                "expires_at": expires_at or "2026-12-06 10:00:00",
                "revoked_at": session_revoked_at,
                "revoke_reason": None,
            },
            {
                "account": ACCOUNT,
                "token_hash": "tok_other_active",
                "last_seen_at": "2026-12-05 09:58:00",
                "expires_at": "2026-12-06 10:00:00",
                "revoked_at": None,
                "revoke_reason": None,
            },
            {
                # 已撤销的保留行：改密不得把它重新置为有效，也不得删掉。
                "account": ACCOUNT,
                "token_hash": "tok_other_revoked",
                "last_seen_at": "2026-12-04 09:00:00",
                "expires_at": "2026-12-05 21:00:00",
                "revoked_at": "2026-12-04 09:30:00",
                "revoke_reason": "logout",
            },
        ]
        self.staged: list[tuple[str, tuple]] = []
        self.committed: list[tuple[str, tuple]] = []
        self.lock_select_sql: list[str] = []


class _Conn:
    def __init__(self, state: _State):
        self.state = state

    async def execute(self, sql, params=()):
        flat = " ".join(sql.split())
        state = self.state
        if flat.startswith("SELECT to_char(now()"):
            return _Cursor([{"ts": state.db_now}])
        if "FROM dfc_user WHERE id = %s FOR UPDATE" in flat:
            return _Cursor([state.user])
        if "FROM dfc_session WHERE token_hash = %s FOR UPDATE" in flat:
            state.lock_select_sql.append(flat)
            token_hash = params[0]
            rows = [s for s in state.sessions if s["token_hash"] == token_hash]
            return _Cursor(rows)
        if flat.startswith("UPDATE dfc_user SET password_hash"):
            new_hash, _stamped, _stamped2, _by, _user_id = params
            state.user["password_hash"] = new_hash
            state.must_change_password = 0
            state.staged.append(("user_password", params))
            return _Cursor(rowcount=1)
        if flat.startswith("UPDATE dfc_session SET revoked_at"):
            stamp, reason, account, keep = params
            revoked = 0
            for row in state.sessions:
                if (
                    row["account"] == account
                    and row["token_hash"] != keep
                    and row["revoked_at"] is None
                ):
                    row["revoked_at"] = stamp
                    row["revoke_reason"] = reason
                    revoked += 1
            state.staged.append(("revoke_others", params))
            return _Cursor(rowcount=revoked)
        if flat.startswith("DELETE FROM dfc_session"):
            state.staged.append(("delete_sessions", params))
            return _Cursor(rowcount=len(state.sessions) - 1)
        if flat.startswith("INSERT INTO dfc_audit"):
            state.staged.append(("audit", params))
            return _Cursor(rowcount=1)
        raise AssertionError(f"未预期的 SQL：{flat}")


class FakeDb:
    """隔离 fixture：事务提交才落状态，回滚即丢弃本事务的写入。"""

    def __init__(self, state: _State):
        self.state = state

    @asynccontextmanager
    async def transaction(self):
        conn = _Conn(self.state)
        try:
            yield conn
        except Exception:
            self.state.staged.clear()
            raise
        self.state.committed.extend(self.state.staged)
        self.state.staged.clear()

    async def execute(self, sql, params=()):
        # 事务外审计（原口令错误路径）走这里；本文件的用例用不到，保留最小实现。
        flat = " ".join(sql.split())
        if flat.startswith("INSERT INTO dfc_audit"):
            self.state.committed.append(("audit_outside_tx", params))
            return _Cursor(rowcount=1)
        raise AssertionError(f"未预期的事务外 SQL：{flat}")


def _user():
    return {"id": "u_1", "token_hash": "tok_current"}


def _change(db):
    return auth_service.change_password(
        db,
        user=_user(),
        old_password=OLD_PASSWORD,
        new_password=NEW_PASSWORD,
        ip="127.0.0.1",
    )


def test_revoked_session_rejected_at_lock_time():
    """锁内读到 revoked_at 非空：401，且不改口令、不写撤销/审计。"""
    state = _State(session_revoked_at="2026-12-05 09:59:00")
    db = FakeDb(state)
    old_hash = state.user["password_hash"]

    with pytest.raises(ApiError) as exc:
        support.run(lambda: _change(db))

    assert exc.value.err == "auth.required"
    assert exc.value.http_status == 401
    # 证明锁内 SELECT 确实带了 revoked_at（而不是只在事务外预检）。
    assert state.lock_select_sql
    assert "revoked_at" in state.lock_select_sql[0]
    assert state.committed == []
    assert state.user["password_hash"] == old_hash


def test_expired_session_rejected_at_lock_time():
    """已过绝对有效期的会话同样拒绝，避免过期会话借改密继续存活。"""
    state = _State(expires_at="2026-12-05 09:59:59")
    db = FakeDb(state)
    old_hash = state.user["password_hash"]

    with pytest.raises(ApiError) as exc:
        support.run(lambda: _change(db))

    assert exc.value.err == "auth.required"
    assert state.committed == []
    assert state.user["password_hash"] == old_hash
    assert state.sessions[0]["revoked_at"] is None


def test_success_revokes_others_without_deleting_rows():
    """有效当前会话：改密成功；其他会话写 revoked_at 保留行，已撤销行不被复活。"""
    state = _State()
    db = FakeDb(state)
    before_revoked = state.sessions[2]["revoked_at"]

    result = support.run(lambda: _change(db))

    assert result == {"must_change_password": False, "other_sessions_revoked": True}
    kinds = [kind for kind, _params in state.committed]
    assert kinds == ["user_password", "revoke_others", "audit"]
    assert "delete_sessions" not in kinds

    by_token = {s["token_hash"]: s for s in state.sessions}
    assert by_token["tok_current"]["revoked_at"] is None
    assert by_token["tok_other_active"]["revoked_at"] is not None
    assert by_token["tok_other_active"]["revoke_reason"] == "password_changed"
    # 改密前已撤销的行保持原撤销时刻，不得被覆盖成「当前仍有效」。
    assert by_token["tok_other_revoked"]["revoked_at"] == before_revoked
    assert by_token["tok_other_revoked"]["revoke_reason"] == "logout"

    ok, _needs = passwords.verify_password(NEW_PASSWORD, state.user["password_hash"])
    assert ok is True
    assert state.must_change_password == 0


def test_session_invalid_treats_revoked_as_invalid():
    """`_session_invalid` 与 session.resolve 同语义：撤销优先于时间戳判定。"""
    valid = {
        "last_seen_at": "2026-12-05 09:59:00",
        "expires_at": "2026-12-06 10:00:00",
        "revoked_at": None,
    }
    assert auth_service._session_invalid(valid, DB_NOW) is False

    revoked = dict(valid, revoked_at="2026-12-05 09:59:30")
    assert auth_service._session_invalid(revoked, DB_NOW) is True

    expired = dict(valid, expires_at=DB_NOW)
    assert auth_service._session_invalid(expired, DB_NOW) is True

    idle = dict(valid, last_seen_at="2026-12-05 09:29:59")
    assert auth_service._session_invalid(idle, DB_NOW) is True
