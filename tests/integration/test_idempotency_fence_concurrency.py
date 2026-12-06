"""幂等受理权（fence）在真 PG 上的并发与接管语义。

审计 S03 的口径是「两个并发受理必须只有一个能提交副作用」。这里不再只断言
「没抛异常」，而是把三条可证伪的事实钉在库里的行上：

1. **并发抢权恰一成功**：多个连接同时 `_claim` 同一
   `(user_id, method, canonical_path, key)`，只有一个拿到 `created_at`，表里只有一行，
   且未过期时 `_takeover` 必须返回 `None`（否则受理权没有边界）。
2. **收尾认所有权**：占位被接管后 `created_at` 换新，旧 owner 用**旧 fence**
   `_finish` 必须拿到 0 行；新 owner 用新 fence 才拿到 1 行。行数才是「谁提交了」的证据。
3. **内容变了不能接管**：接管语句的 `request_hash = %s` 同时在 `SET` 与 `WHERE`
   里（`:298`），所以「同 key 换内容」既不会被接管、也不会被换成新 hash，
   而是按 `:212` 的合同抛 `idempotency.conflict`（409）。

被断言的实现（只读，不改产品）：`dfc/services/idempotency.py` 的
`_claim`（:283）、`_takeover`（:298）、`_finish`（:318）、`run`（:507）；阈值取模块常量
`IN_PROGRESS_GRACE`（:65，当前 10 分钟），不硬编码秒数。
"""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from typing import Any, Iterator

import pytest

import support
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.store.pg import Database

METHOD = "POST"


def _scope() -> tuple[str, str]:
    """本次用例独占的幂等键与路径（UUID，避免与真实流量或并行用例撞键）。"""
    token = uuid.uuid4().hex
    return f"itest-s03-{token}", f"/api/itest/s03/{token}"


def _run(dsn: str, body) -> Any:
    """在一条事件循环里开多连接跑一个场景（fence 要用真并发连接才看得出来）。"""
    async def wrapper() -> Any:
        primary = Database(dsn, name="dfc-test-idem-fence", min_size=1, max_size=1)
        others = [
            Database(dsn, name=f"dfc-test-idem-fence-{index}", min_size=1, max_size=1)
            for index in range(3)
        ]
        await primary.open()
        for other in others:
            await other.open()
        try:
            return await body(primary, others)
        finally:
            for other in others:
                await other.close()
            await primary.close()

    return support.run(wrapper)


async def _admin_id(db: Database) -> Any:
    row = await db.fetch_one("SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,))
    assert row is not None, "引导超管必须存在（api_db 已 bootstrap）"
    return row["id"]


async def _cleanup(db: Database, *keys: str) -> None:
    """跑完把本次用例造的行删干净：不留残留占位影响后续用例。"""
    for key in keys:
        await db.execute("DELETE FROM dfc_idempotency WHERE key = %s", (key,))


async def _row(db: Database, params) -> dict[str, Any]:
    row = await db.fetch_one(
        """
        SELECT state, request_hash, response_status, created_at, expires_at
          FROM dfc_idempotency
         WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
        """,
        params,
    )
    assert row is not None, f"占位行应存在：{params}"
    return row


def test_concurrent_claim_has_exactly_one_winner(api_db: str) -> None:
    """并发 `_claim` 同一键：恰一个赢家，库里一行，且未过期时接管必须失败。"""
    async def scenario(db: Database, others: list[Database]) -> None:
        admin = await _admin_id(db)
        key, path = _scope()
        params = (admin, METHOD, path, key)
        digest = idempotency.request_hash({"probe": "concurrent-claim", "key": key})
        dbs = [db, *others]
        try:
            stamps = await asyncio.gather(
                *[idempotency._claim(dbs[index % len(dbs)], params, digest) for index in range(6)]
            )
            winners = [stamp for stamp in stamps if stamp is not None]
            assert len(winners) == 1, f"并发抢权应恰一成功，实际 {len(winners)}：{stamps}"

            row = await _row(db, params)
            assert row["state"] == "in_progress"
            assert row["request_hash"] == digest
            assert row["created_at"] == winners[0], (row["created_at"], winners[0])
            assert await _count(db, params) == 1

            assert await idempotency._takeover(db, params, digest) is None, (
                "占位未过期时接管必须失败，否则并发受理权没有边界"
            )
        finally:
            await _cleanup(db, key)

    _run(api_db, scenario)


async def _count(db: Database, params) -> int:
    value = await db.fetch_value(
        """
        SELECT COUNT(*) AS total FROM dfc_idempotency
         WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
        """,
        params,
    )
    return int(value)


def test_takeover_changes_stamp_and_fences_old_finish(api_db: str) -> None:
    """过期占位可被接管；接管后旧 fence 收尾 0 行、新 fence 收尾 1 行。"""
    async def scenario(db: Database, others: list[Database]) -> None:
        admin = await _admin_id(db)
        key, path = _scope()
        params = (admin, METHOD, path, key)
        digest = idempotency.request_hash({"probe": "takeover", "key": key})
        other_digest = idempotency.request_hash({"probe": "takeover-other", "key": key})
        try:
            old_stamp = await idempotency._claim(db, params, digest)
            assert old_stamp is not None, "首次受理应拿到占位"

            # 未过期：接管必须失败（否则并发受理权就没有边界）。
            assert await idempotency._takeover(db, params, digest) is None

            stale_stamp = idempotency.now() - idempotency.IN_PROGRESS_GRACE - dt.timedelta(seconds=1)
            updated = await db.fetch_one(
                """
                UPDATE dfc_idempotency SET created_at = %s
                 WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
                RETURNING created_at
                """,
                (stale_stamp, *params),
            )
            assert updated is not None and updated["created_at"] == stale_stamp

            # 内容变了不能接管：接管语句要求 request_hash 一致（:298），必须失败。
            assert await idempotency._takeover(db, params, other_digest) is None, (
                "同 key 换内容不许被就地接管"
            )

            new_stamp = await idempotency._takeover(db, params, digest)
            assert new_stamp is not None, "过期占位应可被接管"
            assert new_stamp > stale_stamp, (new_stamp, stale_stamp)

            row = await _row(db, params)
            assert row["created_at"] == new_stamp
            assert row["state"] == "in_progress"
            assert row["request_hash"] == digest

            async with db.transaction() as conn:
                stale_fenced = await idempotency._finish(
                    conn, params, 200, {"ok": "stale"}, False, (digest, old_stamp)
                )
            assert stale_fenced == 0, f"旧 fence 收尾必须落空，实际影响 {stale_fenced} 行"

            row = await _row(db, params)
            assert row["state"] == "in_progress", "旧 fence 收尾落空后占位仍归新 owner"

            async with db.transaction() as conn:
                fresh_fenced = await idempotency._finish(
                    conn, params, 200, {"ok": "fresh"}, False, (digest, new_stamp)
                )
            assert fresh_fenced == 1, f"新 fence 收尾应恰影响 1 行，实际 {fresh_fenced}"

            row = await _row(db, params)
            assert row["state"] == "completed"
            assert row["response_status"] == 200
        finally:
            await _cleanup(db, key)

    _run(api_db, scenario)


def test_distinct_keys_do_not_block_each_other(api_db: str) -> None:
    """不同键的受理权互不影响：两条并发 `_claim` 都成功，各占一行。"""
    async def scenario(db: Database, others: list[Database]) -> None:
        admin = await _admin_id(db)
        key_a, path_a = _scope()
        key_b, path_b = _scope()
        params_a = (admin, METHOD, path_a, key_a)
        params_b = (admin, METHOD, path_b, key_b)
        digest_a = idempotency.request_hash({"probe": "a", "key": key_a})
        digest_b = idempotency.request_hash({"probe": "b", "key": key_b})
        try:
            stamp_a, stamp_b = await asyncio.gather(
                idempotency._claim(db, params_a, digest_a),
                idempotency._claim(others[0], params_b, digest_b),
            )
            assert stamp_a is not None and stamp_b is not None
            assert await _count(db, params_a) == 1
            assert await _count(db, params_b) == 1
            row_a = await _row(db, params_a)
            row_b = await _row(db, params_b)
            assert row_a["request_hash"] == digest_a
            assert row_b["request_hash"] == digest_b
            assert row_a["created_at"] == stamp_a
            assert row_b["created_at"] == stamp_b
        finally:
            await _cleanup(db, key_a, key_b)

    _run(api_db, scenario)


def test_changed_content_on_in_progress_key_conflicts(api_db: str) -> None:
    """同键换内容且占位还在处理中：按合同抛 `idempotency.conflict`（409），不动占位。"""
    async def scenario(db: Database, others: list[Database]) -> None:
        admin = await _admin_id(db)
        user = {"id": admin, "account": support.ADMIN_ACCOUNT}
        key, path = _scope()
        params = (admin, METHOD, path, key)
        first_body = {"probe": "first-content", "key": key}
        digest = idempotency.request_hash(first_body)
        calls: list[int] = []

        async def action(conn) -> tuple[int, dict[str, Any]]:
            calls.append(1)
            return 200, {"ok": True}

        try:
            assert await idempotency._claim(db, params, digest) is not None

            with pytest.raises(ApiError) as caught:
                await idempotency.run(
                    db,
                    user=user,
                    method=METHOD,
                    canonical_path=path,
                    key=key,
                    request_body={"probe": "second-content", "key": key},
                    action=action,
                )
            assert caught.value.err == "idempotency.conflict", caught.value
            assert caught.value.http_status == 409
            assert caught.value.message == idempotency.CONFLICT_MESSAGE
            assert calls == [], "内容冲突时不许执行任何副作用"

            row = await _row(db, params)
            assert row["state"] == "in_progress"
            assert row["request_hash"] == digest, "冲突路径不许把占位换成新 hash"
        finally:
            await _cleanup(db, key)

    _run(api_db, scenario)


def test_stale_same_content_run_takes_over_and_completes_once(api_db: str) -> None:
    """过期占位 + 同内容重提：`run` 接管、动作恰执行一次、回执落库为 completed。"""
    async def scenario(db: Database, others: list[Database]) -> None:
        admin = await _admin_id(db)
        user = {"id": admin, "account": support.ADMIN_ACCOUNT}
        key, path = _scope()
        params = (admin, METHOD, path, key)
        body = {"probe": "resume", "key": key}
        digest = idempotency.request_hash(body)
        calls: list[int] = []

        async def action(conn) -> tuple[int, dict[str, Any]]:
            calls.append(1)
            return 200, {"ok": True}

        try:
            stale_stamp = idempotency.now() - idempotency.IN_PROGRESS_GRACE - dt.timedelta(seconds=1)
            inserted = await db.fetch_one(
                """
                INSERT INTO dfc_idempotency
                    (user_id, method, canonical_path, key, request_hash,
                     state, created_at, expires_at)
                VALUES (%s, %s, %s, %s, %s, 'in_progress', %s, %s)
                RETURNING created_at
                """,
                (*params, digest, stale_stamp, idempotency.now() + idempotency.COMPLETED_TTL),
            )
            assert inserted is not None and inserted["created_at"] == stale_stamp

            result = await idempotency.run(
                db,
                user=user,
                method=METHOD,
                canonical_path=path,
                key=key,
                request_body=body,
                action=action,
            )
            assert result.replayed is False, "残留占位被接管是重新执行，不是重放"
            assert calls == [1], f"动作必须恰执行一次：{calls}"

            row = await _row(db, params)
            assert row["state"] == "completed"
            assert row["response_status"] == 200
            assert row["created_at"] > stale_stamp, "接管必须把 created_at 换成新瞬时"
        finally:
            await _cleanup(db, key)

    _run(api_db, scenario)
