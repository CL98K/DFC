# -*- coding: utf-8 -*-
"""R16 回归：构建意图的「代际围栏」必须包住写库那一步，不能只写在写库之前。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R16）：
`build_consumer.py:205-208` 先在构建**之后**查一次 `lost`，随后
`publish_package`（`:97,131-174`）在自己的事务里写 `dfc_package` / `dfc_model_version`
/ `dfc_model`，**完全不看 owner/attempt/lease**。围栏是「检查」而不是「写库事务的条件」，
检查与写入之间被接管，旧代际就会覆盖新代际的包与版本状态（§6.3「旧代际上报拒收」）。
`fail_version`（`:342`）同样无围栏：被接管后仍能把版本改成 `failed`。

真库验证（`DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_test9`），因为要证明的正是
「同事务条件更新 + 整笔回滚」，替身证明不了。
"""

from __future__ import annotations

import pytest
from psycopg.types.json import Jsonb

import support
from dfc.build.intent import IntentError
from dfc.common import timeutil
from dfc.runtime.worker import build_consumer
from dfc.store.pg import Database

MODEL_ID = "m_b4_fence"
VERSION = "v1"
INTENT_ID = "bld_b4_fence"


class _Compiled:
    """`publish_package` 只用到这三个成员。"""

    def __init__(self) -> None:
        self.package_id = "pkg_b4_fence_v1"
        self.fingerprints = {
            "fp_source": "a" * 64,
            "fp_package": "b" * 64,
            "fp_env": "c" * 64,
        }

    def to_json(self) -> dict:
        return {"format": "dfc.dcg.frozen.v1", "model_id": MODEL_ID, "target_version": VERSION, "steps": {}}


async def _seed(db: Database, *, attempt: int) -> None:
    now = timeutil.utcnow()
    await db.execute(
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', 1, 'draft', 'b4', NULL, %s, %s, %s, 'cat_test')",
        (MODEL_ID, "围栏测试模型", now, now, support.TEST_WORKSPACE_ID),
    )
    await db.execute(
        "INSERT INTO dfc_model_version (model_id, version, workspace_id, status, owner, note,"
        " build_id, created_at) VALUES (%s, %s, %s, 'building', 'b4', NULL, 'bld_seed', %s)",
        (MODEL_ID, VERSION, support.TEST_WORKSPACE_ID, now),
    )
    # 意图已被**另一个实例**接管：attempt 已经是 attempt+1
    await db.execute(
        "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version,"
        " owner_instance_id, frozen_candidates, snapshot_json, state, attempt, lease_until,"
        " created_at, updated_at)"
        " VALUES (%s, %s, 1, %s, 'other-builder:1', %s, %s, 'running', %s, %s, %s, %s)",
        (
            INTENT_ID,
            MODEL_ID,
            VERSION,
            Jsonb({"operators": []}),
            Jsonb({"model": {"id": MODEL_ID}}),
            attempt,
            now.replace(year=2999),
            now,
            now,
        ),
    )


async def _package_rows(db: Database) -> list[dict]:
    return await db.fetch_all(
        "SELECT package_ref, status FROM dfc_package WHERE model_id = %s AND version = %s",
        (MODEL_ID, VERSION),
    )


async def _version_row(db: Database) -> dict:
    return await db.fetch_one(
        "SELECT status, package_ref, fail_reason FROM dfc_model_version"
        " WHERE model_id = %s AND version = %s",
        (MODEL_ID, VERSION),
    )


def _run(body):
    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-b4-intent-fence", min_size=1, max_size=4)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


def test_publish_is_rejected_when_the_attempt_was_taken_over(api_db: str) -> None:
    """旧代际（attempt=1）在 attempt=2 已接管后写库：必须整笔拒绝，一行都不许落。"""

    async def body(db: Database):
        await _seed(db, attempt=2)
        with pytest.raises(IntentError) as excinfo:
            await build_consumer.publish_package(
                db,
                model_id=MODEL_ID,
                version=VERSION,
                compiled=_Compiled(),
                package_ref=f"{MODEL_ID}/{VERSION}",
                built_by="stale-builder:1",
                intent_id=INTENT_ID,
                attempt=1,
            )
        return excinfo.value, await _package_rows(db), await _version_row(db)

    error, packages, version = _run(body)

    assert error.kind == "intent_lost", f"旧代际写库必须判 intent_lost，实际 {error.kind}"
    assert packages == [], "旧代际仍然写了 dfc_package（新代际的包会被覆盖）"
    assert version["status"] == "building", "旧代际仍然推进了版本状态"
    assert version["package_ref"] is None


def test_publish_proceeds_for_the_current_attempt(api_db: str) -> None:
    """当前代际（attempt=2）写库必须照常成功——围栏不能把正常路径也拦掉。"""

    async def body(db: Database):
        await _seed(db, attempt=2)
        await build_consumer.publish_package(
            db,
            model_id=MODEL_ID,
            version=VERSION,
            compiled=_Compiled(),
            package_ref=f"{MODEL_ID}/{VERSION}",
            built_by="other-builder:1",
            intent_id=INTENT_ID,
            attempt=2,
        )
        return await _package_rows(db), await _version_row(db)

    packages, version = _run(body)

    assert [row["status"] for row in packages] == ["built"]
    assert version["status"] == "built"
    assert version["package_ref"] == f"{MODEL_ID}/{VERSION}"


def test_fail_version_is_skipped_for_a_superseded_attempt(api_db: str) -> None:
    """被接管后不许把版本改成 failed：新代际可能正要把这一版建成。"""

    async def body(db: Database):
        await _seed(db, attempt=2)
        applied = await build_consumer.fail_version(
            db,
            model_id=MODEL_ID,
            version=VERSION,
            reason="stale builder 的编译错误",
            intent_id=INTENT_ID,
            attempt=1,
        )
        return applied, await _version_row(db)

    applied, version = _run(body)

    assert applied is False, "旧代际仍然写了失败态"
    assert version["status"] == "building"
    assert version["fail_reason"] is None


def test_fail_version_applies_to_the_current_attempt(api_db: str) -> None:
    """当前代际的失败必须落库，否则版本会永远卡在 building。"""

    async def body(db: Database):
        await _seed(db, attempt=2)
        applied = await build_consumer.fail_version(
            db,
            model_id=MODEL_ID,
            version=VERSION,
            reason="编译失败：快照缺 source",
            intent_id=INTENT_ID,
            attempt=2,
        )
        return applied, await _version_row(db)

    applied, version = _run(body)

    assert applied is True
    assert version["status"] == "failed"
    assert "快照缺 source" in str(version["fail_reason"])
