"""幂等重放的可见性复核（契约 §5.3 规则 3）。

契约原文：「同键同 hash 且 completed → 重放首次 HTTP 状态（包括 201）与 JSON，不新建；
…**重放前重查认证、模块权限与可见性**」。

认证与模块权限由 `ApiHandler.prepare` 在进入 `idempotency.run` 前重查，但「目标对象现在
还看得见吗」只有处理器自己知道。以前 `completed` 分支直接把存下来的响应回放，于是对象
被删除、或被移出业务空间之后，重放仍然是 200/201 + 旧数据。这里验证新增的
`replay_guard` 回调把这条缺口补上，同时不破坏既有语义：
同键同内容仍重放成功、同键异内容仍 409，且复核失败时幂等行保持 `completed`、
`action` 不会被重跑。
"""

from __future__ import annotations

import uuid

import pytest

from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.store.pg import Database

import support


def _key() -> str:
    return str(uuid.uuid4())


async def _admin(db: Database) -> dict:
    row = await db.fetch_one("SELECT id, account, name, role FROM dfc_user WHERE role = 'super'")
    assert row is not None
    return row


async def _cases(dsn: str) -> None:
    db = Database(dsn, name="test-idempotency-replay", min_size=1, max_size=2)
    await db.open()
    try:
        user = await _admin(db)
        path = "/flows/fl_replay/release"
        body = {"expected_draft_revision": 3}
        key = _key()
        calls: list[str] = []

        async def action(conn):
            calls.append("run")
            return 201, {"version": "v1"}

        def replay(*, request_body=body, guard=None):
            return idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key,
                request_body=request_body, action=action, replay_guard=guard,
            )

        # 首次：真的执行，201
        first = await replay()
        assert first.status == 201 and first.replayed is False
        assert first.data == {"version": "v1"}
        assert calls == ["run"]

        # 1) 不传复核回调：旧行为不变，同键同体照旧重放，不重跑
        legacy = await replay()
        assert legacy.replayed is True and legacy.status == 201
        assert legacy.data == {"version": "v1"}
        assert calls == ["run"], "重放不得再次执行 action"

        # 2) 传了回调且复核通过：仍然重放（回调被调用一次）
        guarded: list[str] = []

        async def still_visible() -> None:
            guarded.append("check")

        ok = await replay(guard=still_visible)
        assert ok.replayed is True and ok.status == 201 and ok.data == {"version": "v1"}
        assert guarded == ["check"]
        assert calls == ["run"]

        # 3) 对象已被删除 / 已移出业务空间：回调抛出当前语义的拒绝 → 不回旧成功体
        async def gone() -> None:
            raise ApiError("flow.not_found", "流程不存在")

        with pytest.raises(ApiError) as excinfo:
            await replay(guard=gone)
        assert excinfo.value.err == "flow.not_found"
        assert excinfo.value.http_status == 404, "重放必须按当前可见性给出拒绝，而不是旧的 201"
        assert calls == ["run"], "复核失败后也不得重跑 action"

        # 幂等行保持 completed：历史结果不被一次不可见改写，对象恢复可见后仍可重放
        assert await db.fetch_value(
            "SELECT state FROM dfc_idempotency WHERE key = %s", (key,)
        ) == "completed"
        again = await replay(guard=still_visible)
        assert again.replayed is True and again.status == 201

        # 4) 同键异内容：先按既有语义 409，复核回调根本不该被咨询
        consulted: list[str] = []

        async def never() -> None:
            consulted.append("check")

        with pytest.raises(ApiError) as conflict:
            await replay(request_body={"expected_draft_revision": 4}, guard=never)
        assert conflict.value.err == "idempotency.conflict"
        assert conflict.value.http_status == 409
        assert consulted == [], "内容不一致时先拒绝，无需复核可见性"
        assert calls == ["run"]
    finally:
        await db.close()


def test_idempotency_replay_rechecks_visibility(api_db: str) -> None:
    support.run(lambda: _cases(api_db))
