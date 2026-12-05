"""R3 `C-SCHEDULE` 补测：门禁等待后恢复（发布门禁未过 → 过 → 同一点被真正触发）。

设计 `docs/design/测试与验收.md:82`：owner/空间/release 门禁等待时不建 execution、
不伪造回执、不改成人工暂停，恢复后重验当前授权/修订/release 且**只取最近点**；
`docs/design/接口契约.md:1176-1177`：`(flow_id, revision, scheduled_at UTC)` 收据与
next_run 同事务。

既有 `test_schedule_trigger.py` 只证明「门禁未过 → 什么都不写」，没有证明**恢复后**
同一个到期点会被真正建执行。本用例补这一段：先 tick 一次（not_runnable，next_run
不动、无回执、无 execution），再把 flow 真正发布（release + 审批 + promote），
再 tick 一次 → created=1、created 回执、execution running、next_run 前进。
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import support
import test_flow_api as flow_api
import test_schedule_trigger as sched

from dfc.common import timeutil
from dfc.services.schedule import trigger as trigger_mod
from dfc.store.pg import Database

FLOW_GATE_RECOVERY = "flow_sched_gate_recovery"
_DB_NAME = "dfc-test-sched-gate-recovery"


async def _scenario_gate_then_recovery(api: support.Api, api_db: str) -> None:
    token = await flow_api._admin(api)
    await flow_api._seed_base(api_db)
    await flow_api._seed_flow(api_db, FLOW_GATE_RECOVERY, owner="admin")

    now = timeutil.now().replace(second=0, microsecond=0)
    point = now - timedelta(minutes=5)
    await sched._seed_schedule(api_db, FLOW_GATE_RECOVERY, point=point)

    db = Database(api_db, name=_DB_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        # ---- 1. 门禁未过：not_runnable，不建执行、不写回执、next_run 不动 ----
        blocked = await trigger_mod.fire_due(db, now=now)
        assert blocked["due"] == 1 and blocked["not_runnable"] == 1, blocked
        assert blocked["created"] == 0 and blocked["duplicate"] == 0, blocked
        assert blocked["results"][0]["reason"] not in (None, ""), blocked["results"]
        assert (
            await sched._fetch_one(
                api_db,
                "SELECT id FROM dfc_execution WHERE flow_id = %s",
                (FLOW_GATE_RECOVERY,),
            )
            is None
        )
        assert (
            await sched._fetch_one(
                api_db,
                "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
                (f"cron({FLOW_GATE_RECOVERY},%",),
            )
            is None
        )
        row = await sched._fetch_one(
            api_db, "SELECT next_run, last_run FROM dfc_schedule WHERE flow_id = %s", (FLOW_GATE_RECOVERY,)
        )
        assert row is not None, blocked
        assert row["next_run"] == timeutil.fmt(point), row
        assert row["last_run"] is None, row

        # ---- 2. 门禁恢复：真实发布链（release + 审批 + promote） ----
        await sched._publish(api, token, FLOW_GATE_RECOVERY)

        # ---- 3. 再 tick：同一到期点被真正触发，只建一个执行 ----
        recovered = await trigger_mod.fire_due(db, now=now)
        assert recovered["due"] == 1 and recovered["created"] == 1, recovered
        assert recovered["not_runnable"] == 0, recovered
        executions = await sched._fetch_all(
            api_db,
            "SELECT id, trigger_kind, status FROM dfc_execution WHERE flow_id = %s",
            (FLOW_GATE_RECOVERY,),
        )
        assert len(executions) == 1, executions
        execution = executions[0]
        assert execution["trigger_kind"] == "cron" and execution["status"] == "running", execution

        receipt = await sched._fetch_one(
            api_db,
            "SELECT execution_id, state, reason, schedule_revision, scheduled_at"
            " FROM dfc_trigger_receipt WHERE trigger_key = %s",
            (trigger_mod.trigger_key(FLOW_GATE_RECOVERY, 1, point),),
        )
        assert receipt is not None, recovered
        assert receipt["state"] == "created" and receipt["reason"] is None, receipt
        assert receipt["execution_id"] == execution["id"], receipt
        assert receipt["schedule_revision"] == 1, receipt
        assert timeutil.parse(receipt["scheduled_at"]).timestamp() == point.timestamp(), receipt

        after = await sched._fetch_one(
            api_db, "SELECT next_run, last_run FROM dfc_schedule WHERE flow_id = %s", (FLOW_GATE_RECOVERY,)
        )
        assert after is not None
        assert after["last_run"] == timeutil.fmt(point), after
        assert timeutil.parse(after["next_run"]) > now, after

        # ---- 4. 恢复只取最近点：历史更早的点没有单独补跑 ----
        assert (
            await sched._fetch_one(
                api_db,
                "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
                (f"cron({FLOW_GATE_RECOVERY},%",),
            )
            is not None
        )
        assert len(
            await sched._fetch_all(
                api_db,
                "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
                (f"cron({FLOW_GATE_RECOVERY},%",),
            )
        ) == 1
    finally:
        await db.close()


def test_schedule_gate_wait_then_recovery(api_db: str, monkeypatch: Any) -> None:
    flow_api._run(api_db, monkeypatch, _scenario_gate_then_recovery)
