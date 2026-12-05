"""资源复制的时间列（D-142 顺带修复，迁移 0049 的写入侧配套）。

0049 把 `dfc_resource.created_at` 等列从墙钟 TEXT 改成 TIMESTAMPTZ，并固定会话时区为
UTC。复制资源时若继续写 `fmt(now)` 的 +08 墙钟串，PostgreSQL 会把它当成 UTC 存，
读回来整体早 8 小时；因此 `transfer._copy_resource` 必须写 aware 瞬时。

本用例直接调私有复制函数（`tests/integration/test_asset_transfer_api.py` 的整链场景
只覆盖 flow，不涉及 resource），断言副本 `created_at` 与操作时刻的偏差在分钟级，
并显式排除 8 小时偏移——这样转换前后两种列语义都能守住。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import support

from dfc.common import timeutil
from dfc.services.workspace import transfer
from dfc.store.pg import Database


def test_copy_resource_created_at_is_instant(api_db) -> None:
    async def _main() -> None:
        db = Database(api_db, name="dfc-test-resource-time", min_size=1, max_size=2)
        await db.open()
        try:
            owner = await db.fetch_one("SELECT id FROM dfc_user WHERE account = 'admin'")
            assert owner is not None, "bootstrap 必须已建 admin"
            owner_id = str(owner["id"])

            resource_id = f"res_time_{uuid.uuid4().hex[:8]}"
            seeded = timeutil.utcnow()
            await db.execute(
                "INSERT INTO dfc_resource"
                " (id, name, remark, source_kind, source_revision, source_ref, created_by, created_at,"
                "  workspace_id, category_id, revision)"
                " VALUES (%s, %s, '复制时间用例', 'upload', 1, 'seed.csv', %s, %s, %s, %s, 1)",
                (
                    resource_id,
                    f"时间资源-{resource_id}",
                    owner_id,
                    seeded,
                    "ws_test",
                    support.TEST_CATEGORY_ID,
                ),
            )

            started = datetime.now(timezone.utc)
            async with db.transaction() as conn:
                copied_id = await transfer._copy_resource(
                    conn,
                    {"id": resource_id},
                    target_workspace_id="ws_test",
                    category_id=support.TEST_CATEGORY_ID,
                    owner_id=owner_id,
                    now=timeutil.utcnow(),
                    id_map={},
                )
            assert copied_id != resource_id

            row = await db.fetch_one(
                "SELECT created_at FROM dfc_resource WHERE id = %s", (copied_id,)
            )
            assert row is not None, "副本必须落库"
            created_at = row["created_at"]
            assert isinstance(created_at, datetime), f"列已是 TIMESTAMPTZ，读回不该是 {type(created_at)}"
            assert created_at.tzinfo is not None, "TIMESTAMPTZ 读回必须带时区"

            drift = abs((created_at - started).total_seconds())
            assert drift < 300, f"副本 created_at 与操作时刻偏差 {drift:.0f}s，超过 5 分钟"
            # 旧写法（+08 墙钟串当 UTC 存）会稳定偏出 8 小时；明确把这种回归挡住。
            assert drift < 8 * 3600 - 600, f"副本 created_at 偏出 {drift:.0f}s，疑似 8 小时时区错位"
        finally:
            await db.close()

    support.run(_main)
