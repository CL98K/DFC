"""幂等受理的语义验证（契约 §5.3）。

重点是失败路径：`action` 抛出**已判定**的 `ApiError` 时事务整体回滚、没有任何副作用，
幂等键必须立刻交还，客户端用同一个键重试要重新受理；而「提交结果未知」的异常必须
保留 `in_progress`，不能让调用方误以为没发生。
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
    db = Database(dsn, name="test-idempotency", min_size=1, max_size=2)
    await db.open()
    try:
        user = await _admin(db)
        path = "/flows/fl_test/release"

        # 1) 已判定的业务失败 → 交还幂等键，同键可立即重试成功
        key = _key()
        calls = []

        async def failing(conn):
            calls.append("fail")
            raise ApiError("flow.not_runnable", "流程里没有可运行的发布")

        with pytest.raises(ApiError) as excinfo:
            await idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key,
                request_body={"expected_draft_revision": 1}, action=failing,
            )
        assert excinfo.value.err == "flow.not_runnable"
        assert await db.fetch_value(
            "SELECT count(*) FROM dfc_idempotency WHERE key = %s", (key,)
        ) == 0, "已判定的失败必须交还幂等键，不能留下 in_progress 占位"

        async def succeeding(conn):
            calls.append("ok")
            return 201, {"version": "v1"}

        result = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body={"expected_draft_revision": 1}, action=succeeding,
        )
        assert result.status == 201 and result.data == {"version": "v1"}
        assert calls == ["fail", "ok"]

        # 2) 同键同体已完成 → 重放首次响应，不再执行
        replay = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body={"expected_draft_revision": 1}, action=succeeding,
        )
        assert replay.replayed is True and replay.status == 201
        assert calls == ["fail", "ok"], "重放不得再次执行 action"

        # 3) 同键不同体 → 409 conflict
        with pytest.raises(ApiError) as conflict:
            await idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key,
                request_body={"expected_draft_revision": 2}, action=succeeding,
            )
        assert conflict.value.err == "idempotency.conflict"

        # 4) 提交结果未知的异常 → 保留 in_progress，同键立刻再来是 in_progress
        key2 = _key()

        async def unknown(conn):
            raise RuntimeError("COMMIT 时连接中断")

        with pytest.raises(RuntimeError):
            await idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key2,
                request_body={"x": 1}, action=unknown,
            )
        assert await db.fetch_value(
            "SELECT state FROM dfc_idempotency WHERE key = %s", (key2,)
        ) == "in_progress"
        with pytest.raises(ApiError) as busy:
            await idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key2,
                request_body={"x": 1}, action=succeeding,
            )
        assert busy.value.err == "idempotency.in_progress"
    finally:
        await db.close()


def test_idempotency_semantics(api_db: str) -> None:
    support.run(lambda: _cases(api_db))
