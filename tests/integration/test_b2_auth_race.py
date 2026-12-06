"""B2 / S01：登录状态与签发会话的竞争（真实 PG + 真实 HTTP）。

审计 S01（`docs/impl/full-repository-audit-2026-12-06.md` §8 :181）指出：

* `dfc/services/auth/service.py:97` 先读 `status` 再签发，`session.issue()`
  完全不复核账号状态——禁用/重置事务若落在这两次读之间，在途登录仍会拿到 token；
* `session.resolve()` 读到了 `u.status` 却不拒绝已禁用账号，只要管理员撤销会话
  与禁用之间还有在途请求，那个 token 就继续可用。

三个用例分别钉住：签发侧拒绝、读侧拒绝、登录整链在竞争下返回
`auth.account_disabled` 且不留下有效会话。
"""

from __future__ import annotations

import uuid

import pytest

import support
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import session as sessions
from dfc.store.pg import Database

PASSWORD = "Gap#2026abc"


def _run_with_db(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api, Database(api_db) as db:
            await scenario(api, db)

    support.run(_main)


async def _new_user(api: support.Api, account: str) -> None:
    admin = await api.ready_token()
    created = await api.create_user(admin, account, password=PASSWORD)
    assert created.status == 201, created.raw


async def _disable(db: Database, account: str) -> None:
    """模拟「管理员禁用账号」已提交：状态与禁用瞬时一起落库。"""
    await db.execute(
        "UPDATE dfc_user SET status = 'disabled', disabled_at = %s WHERE account = %s",
        (timeutil.utcnow(), account),
    )


async def _active_sessions(db: Database, account: str) -> int:
    value = await db.fetch_value(
        "SELECT count(*) FROM dfc_session WHERE account = %s AND revoked_at IS NULL",
        (account,),
    )
    return int(value or 0)


def _account(tag: str) -> str:
    return f"b2_{tag}_{uuid.uuid4().hex[:8]}"


# --------------------------------------------------------------------------- #
# 1. 签发侧：禁用账号不得再拿到会话
# --------------------------------------------------------------------------- #
async def _issue_refuses_disabled(api: support.Api, db: Database) -> None:
    account = _account("issue")
    await _new_user(api, account)
    await _disable(db, account)

    with pytest.raises(ApiError) as caught:
        await sessions.issue(db, account, "10.0.0.1", "pytest-agent")
    assert caught.value.err == "auth.account_disabled"
    assert await _active_sessions(db, account) == 0


def test_issue_refuses_disabled_account(api_db: str) -> None:
    _run_with_db(api_db, _issue_refuses_disabled)


# --------------------------------------------------------------------------- #
# 2. 读侧：已签发会话在账号被禁用后立即失效
# --------------------------------------------------------------------------- #
async def _resolve_rejects_disabled(api: support.Api, db: Database) -> None:
    account = _account("resolve")
    await _new_user(api, account)
    token, _expires = await sessions.issue(db, account, None, None)
    assert await sessions.resolve(db, token) is not None

    await _disable(db, account)
    assert await sessions.resolve(db, token) is None

    reason = await db.fetch_value(
        "SELECT revoke_reason FROM dfc_session WHERE token_hash = %s",
        (sessions.digest_token(token),),
    )
    assert reason == sessions.REVOKE_ACCOUNT_DISABLED, reason


def test_resolve_rejects_session_of_disabled_account(api_db: str) -> None:
    _run_with_db(api_db, _resolve_rejects_disabled)


# --------------------------------------------------------------------------- #
# 3. 整链：状态在「验口令之后、签发之前」翻转 → 401 且不留有效会话
# --------------------------------------------------------------------------- #
def test_login_race_returns_account_disabled(api_db: str, monkeypatch) -> None:
    account = _account("race")

    async def _scenario(api: support.Api, db: Database) -> None:
        await _new_user(api, account)

        original_issue = sessions.issue

        async def racing_issue(db_, account_, ip_, ua_):
            # 竞争者：禁用事务正好落在「状态检查」与「签发会话」之间
            await _disable(db, account_)
            return await original_issue(db_, account_, ip_, ua_)

        monkeypatch.setattr(sessions, "issue", racing_issue)
        try:
            resp = await api.login(account, PASSWORD)
        finally:
            monkeypatch.setattr(sessions, "issue", original_issue)

        assert resp.status == 401, resp.raw
        assert resp.err == "auth.account_disabled", resp.raw
        assert await _active_sessions(db, account) == 0

    _run_with_db(api_db, _scenario)
