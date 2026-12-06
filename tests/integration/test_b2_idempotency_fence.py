"""B2 / S03：幂等占位必须有 fence（真实 PG，直接调服务层）。

审计 S03（`docs/impl/full-repository-audit-2026-12-06.md` §8 :183）：`_claim` 拿到
占位后，行上只有四键与 `created_at`，没有任何「这次占位归谁」的凭据。于是

* 占位超过 `IN_PROGRESS_GRACE` 被新 owner 接管后，旧 owner 迟到的收尾语句
  （`completed` 更新只有四键 `WHERE`）会把新 owner 的结果改写掉；
* 旧 owner 迟到的失败交还（`DELETE … AND state='in_progress'` 也只有四键）会把
  新 owner 正在跑的占位**整行删掉**，业务副作用已提交却没了受理记录，
  下一次重试就会把同一动作再跑一遍。

`dfc_idempotency` 的 `(request_hash, created_at)` 两列在表上已有（不新增 schema），
用作 fence：接管会把 `created_at` 换成新瞬时，旧 owner 手里的旧瞬时随即失效。
"""

from __future__ import annotations

import uuid

import pytest

import support
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.store.pg import Database

METHOD = "post"
CANONICAL = "/b2-fence/probe"
PARAMS_KEYS = ("user_id", "method", "canonical_path", "key")


def _key() -> str:
    return str(uuid.uuid4())


def _params(owner: dict, key: str) -> tuple:
    return (owner["id"], METHOD.upper(), CANONICAL, key)


async def _owner(db: Database) -> dict:
    row = await db.fetch_one(
        "SELECT id, account, name, role, dept FROM dfc_user"
        " WHERE role = 'super' AND status = 'active' ORDER BY id LIMIT 1"
    )
    assert row is not None, "测试库缺少可用的 super 账号"
    return dict(row)


async def _seed(
    db: Database,
    owner: dict,
    key: str,
    digest: str,
    *,
    age_minutes: float,
    state: str = "in_progress",
):
    """造一条「上一次受理留下的」占位行，`created_at` 回拨 `age_minutes` 分钟。"""
    row = await db.fetch_one(
        """
        INSERT INTO dfc_idempotency
            (user_id, method, canonical_path, key, request_hash, state, created_at, expires_at)
        VALUES (%s, %s, %s, %s, %s, %s,
                now() - (%s * interval '1 minute'), now() + interval '1 hour')
        RETURNING created_at
        """,
        (owner["id"], METHOD.upper(), CANONICAL, key, digest, state, age_minutes),
    )
    return row["created_at"]


async def _load(db: Database, owner: dict, key: str) -> dict | None:
    return await db.fetch_one(
        "SELECT state, response_status, response_json, created_at FROM dfc_idempotency"
        " WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s",
        _params(owner, key),
    )


async def _count(db: Database, owner: dict, key: str) -> int:
    value = await db.fetch_value(
        "SELECT count(*) FROM dfc_idempotency"
        " WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s",
        _params(owner, key),
    )
    return int(value or 0)


# --------------------------------------------------------------------------- #
# 1. 接管之后，旧 owner 的迟到收尾不得改写新 owner 已完成的结果
# --------------------------------------------------------------------------- #
async def _stale_finish(api_db: str) -> None:
    async with Database(api_db) as db:
        owner = await _owner(db)
        key = _key()
        digest = idempotency.request_hash({"v": 1})
        stale_stamp = await _seed(db, owner, key, digest, age_minutes=20)

        calls: list[int] = []

        async def action(conn):
            calls.append(1)
            return idempotency.Result(200, {"v": 2})

        fresh = await idempotency.run(
            db,
            user=owner,
            method=METHOD,
            canonical_path=CANONICAL,
            key=key,
            request_body={"v": 1},
            action=action,
        )
        assert fresh.status == 200, fresh
        assert fresh.data["v"] == 2
        assert len(calls) == 1  # 接管后确实跑了一次新业务

        row = await _load(db, owner, key)
        assert row is not None and row["state"] == "completed"
        assert row["created_at"] != stale_stamp  # 占位已换主

        # 旧 owner 的事务这时才收尾：fence 已失效，一行都不该改到
        async with db.transaction() as conn:
            affected = await idempotency._finish(
                conn, _params(owner, key), 500, {"v": 1}, False, (digest, stale_stamp)
            )
        assert affected == 0

        row = await _load(db, owner, key)
        assert row["response_status"] == 200
        assert row["response_json"]["v"] == 2


def test_stale_owner_cannot_overwrite_new_owner_result(api_db: str) -> None:
    support.run(lambda: _stale_finish(api_db))


# --------------------------------------------------------------------------- #
# 2. 旧 owner 的迟到交还不得删掉新 owner 正在跑的占位
# --------------------------------------------------------------------------- #
async def _stale_release(api_db: str) -> None:
    async with Database(api_db) as db:
        owner = await _owner(db)
        key = _key()
        digest = idempotency.request_hash({"v": 1})
        stale_stamp = await _seed(db, owner, key, digest, age_minutes=20)

        new_stamp = await idempotency._takeover(db, _params(owner, key), digest)
        assert new_stamp is not None
        assert new_stamp != stale_stamp

        # 旧 owner 迟到的失败交还：不能把新 owner 的占位删掉
        await idempotency._release(db, _params(owner, key), (digest, stale_stamp))
        row = await _load(db, owner, key)
        assert row is not None and row["state"] == "in_progress"
        assert row["created_at"] == new_stamp

        # 新 owner 自己交还仍然生效（语义不变）
        await idempotency._release(db, _params(owner, key), (digest, new_stamp))
        assert await _count(db, owner, key) == 0


def test_stale_owner_release_keeps_new_owner_claim(api_db: str) -> None:
    support.run(lambda: _stale_release(api_db))


# --------------------------------------------------------------------------- #
# 3. 被接管的旧 owner 连业务代码都不该跑
# --------------------------------------------------------------------------- #
async def _stale_perform(api_db: str) -> None:
    async with Database(api_db) as db:
        owner = await _owner(db)
        key = _key()
        digest = idempotency.request_hash({"v": 1})
        stale_stamp = await _seed(db, owner, key, digest, age_minutes=20)
        assert await idempotency._takeover(db, _params(owner, key), digest) is not None

        calls: list[int] = []

        async def action(conn):
            calls.append(1)
            return idempotency.Result(200, {"ok": True})

        with pytest.raises(ApiError) as caught:
            await idempotency._perform(
                db,
                _params(owner, key),
                key,
                action,
                CANONICAL,
                owner,
                None,
                None,
                idempotency.DEFAULT_TARGET_FIELD,
                fence=(digest, stale_stamp),
            )
        assert caught.value.err == "idempotency.in_progress"
        assert calls == [], "旧 owner 不应执行任何业务副作用"

        row = await _load(db, owner, key)
        assert row is not None and row["state"] == "in_progress"


def test_taken_over_owner_cannot_run_action(api_db: str) -> None:
    support.run(lambda: _stale_perform(api_db))


# --------------------------------------------------------------------------- #
# 4. 正常路径不回退：取权→执行→重放/冲突，失败时交还自己的占位
# --------------------------------------------------------------------------- #
async def _normal_path(api_db: str) -> None:
    async with Database(api_db) as db:
        owner = await _owner(db)
        key = _key()
        calls: list[int] = []

        async def action(conn):
            calls.append(1)
            return idempotency.Result(201, {"version": "v1"})

        async def replay_guard() -> None:
            return None

        first = await idempotency.run(
            db,
            user=owner,
            method=METHOD,
            canonical_path=CANONICAL,
            key=key,
            request_body={"v": 1},
            action=action,
            replay_guard=replay_guard,
        )
        assert first.status == 201 and first.replayed is False, first

        again = await idempotency.run(
            db,
            user=owner,
            method=METHOD,
            canonical_path=CANONICAL,
            key=key,
            request_body={"v": 1},
            action=action,
            replay_guard=replay_guard,
        )
        assert again.replayed is True, again
        assert again.data == {"version": "v1"}
        assert len(calls) == 1, "重放不得再执行副作用"

        with pytest.raises(ApiError) as conflict:
            await idempotency.run(
                db,
                user=owner,
                method=METHOD,
                canonical_path=CANONICAL,
                key=key,
                request_body={"v": 9},
                action=action,
            )
        assert conflict.value.err == "idempotency.conflict"

        # 业务失败：占位必须交还（交还也走 fence，删的是自己这条）
        failed_key = _key()

        async def failing(conn):
            raise ApiError("workspace.not_found", "不存在")

        with pytest.raises(ApiError):
            await idempotency.run(
                db,
                user=owner,
                method=METHOD,
                canonical_path=CANONICAL,
                key=failed_key,
                request_body={"v": 1},
                action=failing,
            )
        assert await _count(db, owner, failed_key) == 0


def test_normal_claim_replay_and_release(api_db: str) -> None:
    support.run(lambda: _normal_path(api_db))
