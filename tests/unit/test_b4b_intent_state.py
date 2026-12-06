"""B4 第二批 · B16：构建意图的失败重试口径与 finish 终态围栏（§4.14、§5.3、§6.3）。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:211`）：

> `dfc/build/intent.py:175-253` 文档允许 failed+新 draft 重试，`:241` 却直接返回 failed；
> `:315-322` finish 只核 attempt、不限 running，同 attempt 可反复改 succeeded/failed。

四条断言：

1. failed + 草稿变过 → 必须能在同一 `(model_id, target_version)` 上重新抢到
   （`attempt + 1`、`state` 回 running、`reason = revision_changed`）：文档写的就是
   「用新草稿接管」，否则改完草稿的用户永远发不出去；
2. failed + 草稿没变 → 仍然不自动重试（重试策略在调度侧，不在意图里，见
   `test_run_build_failure_writes_failed_state`）；
3. `finish` 必须带 `state = running` 围栏（对照 `heartbeat` 的 state fence）：成功回填之后
   晚到的失败上报不许把 `succeeded` 改写成 `failed`；
4. 反之亦然：失败回填之后晚到的成功上报不许把 `failed` 改写成 `succeeded`。

为什么必须用真库：三条都落在 `UPDATE … WHERE … AND state = %s RETURNING` 的
rowcount/RETURNING 上，假对象测不到「这一行到底有没有被改写」。
"""

from __future__ import annotations

import pytest

import support

from dfc.build import intent as I
from dfc.store.pg import Database

MODEL_ID = "m-b4b-intent-1"
VERSION = "v1"
OWNER_A = "inst-a"
OWNER_B = "inst-b"

_DRAFT: dict[str, int] = {"revision": 1}


def _snapshot(marker: str = "a") -> dict[str, object]:
    """最小的冻结快照：只要草稿内容变一点，canonical_digest 就必须不同。"""
    return {
        "model": {"id": MODEL_ID, "name": "n", "version": VERSION},
        "draft_revision": _DRAFT["revision"],
        "nodes": [{"id": "n1", "marker": marker}],
        "edges": [],
    }


async def _seed_model(db: Database) -> None:
    """`dfc_build_intent.model_id` 有外键指向 `dfc_model`，先落一行模型头。"""
    now = "2026-01-01T00:00:00.000Z"
    await db.execute(
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (MODEL_ID, "B16 意图状态机模型", "v0", 1, "draft", "b4b-test", None, now, now),
    )


def _run(dsn: str, body):
    async def wrapper():
        db = Database(dsn, name="dfc-test-b4b-intent", min_size=1, max_size=2)
        await db.open()
        try:
            await db.execute("DELETE FROM dfc_build_intent WHERE model_id = %s", (MODEL_ID,))
            await _seed_model(db)
            return await body(db)
        finally:
            await db.close()

    return support.run(wrapper)


async def _claim(db: Database, *, owner: str = OWNER_A, snapshot: dict[str, object] | None = None,
                 draft_revision: int = 1):
    return await I.claim(
        db,
        model_id=MODEL_ID,
        target_version=VERSION,
        snapshot=_snapshot() if snapshot is None else snapshot,
        draft_revision=draft_revision,
        owner_instance_id=owner,
    )


async def _row(db: Database):
    return await db.fetch_one(
        "SELECT id, state, attempt, result_json, draft_revision FROM dfc_build_intent"
        " WHERE model_id = %s AND target_version = %s",
        (MODEL_ID, VERSION),
    )


# ----------------------------------------------------------------------
# ①② 失败态的接管口径
# ----------------------------------------------------------------------
def test_failed_intent_retries_when_draft_changed(api_db: str) -> None:
    async def body(db: Database):
        first = await _claim(db)
        assert first.claimed is True, "首次抢占应当是 claimed=True"
        await I.finish(db, first.intent, ok=False, error="编译失败")
        row = await _row(db)
        assert row["state"] == I.STATE_FAILED

        again = await _claim(db, owner=OWNER_B, snapshot=_snapshot("b"), draft_revision=2)
        assert again.claimed is True, "文档承诺 failed + 新草稿可以接管，实际却直接返回 failed"
        assert again.reason == I.REASON_REVISION_CHANGED
        assert again.intent.attempt == 2, "接管必须递增 attempt，否则改完草稿的两代无法区分"
        assert again.intent.state == I.STATE_RUNNING
        assert str(again.intent.owner_instance_id) == OWNER_B
        assert again.intent.draft_revision == 2
        assert again.intent.lease_until is not None, "重新跑起来就必须有租约"

        row = await _row(db)
        assert row["state"] == I.STATE_RUNNING
        assert row["attempt"] == 2

    _run(api_db, body)


def test_failed_intent_with_same_draft_is_not_retried(api_db: str) -> None:
    async def body(db: Database):
        first = await _claim(db)
        await I.finish(db, first.intent, ok=False, error="编译器崩了")

        again = await _claim(db, owner=OWNER_B)
        assert again.claimed is False, "草稿没变就自动重试，会把确定性失败变成无限重试"
        assert again.reason == I.REASON_FAILED_EXISTS
        assert again.intent.attempt == 1, "没接管就不许动 attempt"
        assert again.intent.result_json["ok"] is False

    _run(api_db, body)


# ----------------------------------------------------------------------
# ③④ finish 的终态围栏
# ----------------------------------------------------------------------
def test_finish_cannot_flip_success_into_failure(api_db: str) -> None:
    async def body(db: Database):
        first = await _claim(db)
        done = await I.finish(db, first.intent, ok=True, result={"package_id": "pkg_a"})
        assert done.state == I.STATE_SUCCEEDED

        with pytest.raises(I.IntentError) as excinfo:
            await I.finish(db, first.intent, ok=False, error="迟到的失败上报")
        assert excinfo.value.kind == "intent_lost"

        row = await _row(db)
        assert row["state"] == I.STATE_SUCCEEDED, "终态已回填过，晚到的失败上报不许把它改写成 failed"
        assert row["result_json"]["package_id"] == "pkg_a"

    _run(api_db, body)


def test_finish_cannot_flip_failure_into_success(api_db: str) -> None:
    async def body(db: Database):
        first = await _claim(db)
        await I.finish(db, first.intent, ok=False, error="编译器崩了")

        with pytest.raises(I.IntentError) as excinfo:
            await I.finish(db, first.intent, ok=True, result={"package_id": "pkg_late"})
        assert excinfo.value.kind == "intent_lost"

        row = await _row(db)
        assert row["state"] == I.STATE_FAILED
        assert row["result_json"]["ok"] is False, "失败终态的结果不许被晚到的成功上报覆盖"

    _run(api_db, body)


def test_takeover_still_fences_the_old_attempt(api_db: str) -> None:
    """回归：finish 加 state fence 之后，旧代际的拒收语义（§6.3）必须保持不变。"""

    async def body(db: Database):
        old = await _claim(db)
        await db.execute(
            "UPDATE dfc_build_intent SET lease_until = now() - interval '1 hour' WHERE id = %s",
            (old.intent.id,),
        )
        new = await _claim(db, owner=OWNER_B)
        assert new.claimed is True
        assert new.intent.attempt == 2

        with pytest.raises(I.IntentError) as excinfo:
            await I.finish(db, old.intent, ok=True, result={"package_id": "pkg_old"})
        assert excinfo.value.kind == "intent_lost"

        row = await _row(db)
        assert (row["state"], row["attempt"]) == (I.STATE_RUNNING, 2)
        assert row["result_json"] is None

    _run(api_db, body)
