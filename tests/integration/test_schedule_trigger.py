"""定时调度到点自动建执行的集成测试。

对应设计：

- `docs/design/接口契约.md:1176-1177`：timezone 固定 Asia/Shanghai、
  misfire_policy=coalesce_latest、overlap_policy=skip；锁 schedule 校 revision；
  `(flow_id, revision, scheduled_at UTC)` 防重/skip 回执与 next_run 同事务提交，
  外部执行在事务外；同 flow 有未 finalized/未知/活动 execution 时该点记 skipped、
  不无限排队；恢复只保留最近错过计划点；GET 不派活。
- `docs/design/数织云DFC架构设计.md:3663-3672`：`dfc_trigger_receipt` 的
  trigger_key 规范编码 cron(flow_id, schedule_revision, scheduled_at_utc)，
  receipt 与 execution 同事务；COMMIT 未知按 key 查证。

用例覆盖：

1. 到期点触发：1 个 execution + receipt(created) + next_run 前进；
2. 同一时刻再跑：不新增 execution、不新增回执；
3. 同 flow 有未 finalized 的 execution：receipt(skipped/overlap_skip)，不建新执行，
   next_run 仍前进（coalesce_latest 不补跑历史）；
4. 发布门禁未就绪（release 未 promote）：不建执行、不写 created 回执，
   next_run 保持不动（`dfc/cli/scheduler.py` 原有语义）；
5. timezone/naive-aware 安全：Asia/Shanghai 的 next_run 与 naive now 比较不抛错。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import support
import test_flow_api as flow_api

from dfc.common import timeutil
import functools
from rt_ports import PORTS
from dfc.cli import scheduler as _scheduler_mod

_scheduler_tick = functools.partial(_scheduler_mod._tick, ports=PORTS)
from dfc.services.schedule import trigger as trigger_mod
from dfc.store.pg import Database

FLOW_READY = "flow_sched_ready"
FLOW_GATE = "flow_sched_gate"
CRON = "0 2 * * *"

_DB_NAME = "dfc-test-sched-trigger"


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> int:
    db = Database(dsn, name=_DB_NAME, min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(
    dsn: str, sql: str, params: tuple[Any, ...] = ()
) -> list[dict[str, Any]]:
    db = Database(dsn, name=_DB_NAME + "-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(
    dsn: str, sql: str, params: tuple[Any, ...] = ()
) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _seed_schedule(
    dsn: str, flow_id: str, *, point: datetime, cron: str = CRON
) -> None:
    """种一行到期 schedule：next_run 用控制面同款定宽本地时间串。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_schedule (flow_id, enabled, cron, timezone, timezone_version,"
        " misfire_policy, overlap_policy, revision, effective_at, next_run, last_run,"
        " paused_reason) VALUES (%s, 1, %s, 'Asia/Shanghai', '2026a', 'coalesce_latest',"
        " 'skip', 1, %s, %s, NULL, NULL)"
        " ON CONFLICT (flow_id) DO UPDATE SET enabled = 1, cron = EXCLUDED.cron,"
        " next_run = EXCLUDED.next_run, revision = 1",
        (flow_id, cron, timeutil.utcnow(), timeutil.fmt(point)),
    )


async def _publish(api: support.Api, token: str, flow_id: str) -> None:
    """release v1 + 灰度/审批/promote（复用 test_flow_api 的真实发布链）。"""
    released = await api.post(
        f"/flows/{flow_id}/release",
        token=token,
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "expected_draft_revision": 1,
        },
        headers={"Idempotency-Key": flow_api._key()},
    )
    assert released.status == 200, released.body
    reviewer = await flow_api._make_reviewer(
        api,
        token,
        f"rev_{flow_id}",
        "Rev#2026aa",
        role_key=f"sched_{flow_id}",
    )
    await flow_api._promote_flow(api, token, flow_id, "v1", reviewer=reviewer)


async def _scenario_trigger(api: support.Api, api_db: str) -> None:
    token = await flow_api._admin(api)
    await flow_api._seed_base(api_db)
    await flow_api._seed_flow(api_db, FLOW_READY, owner="admin")
    await flow_api._seed_flow(api_db, FLOW_GATE, owner="admin")
    await _publish(api, token, FLOW_READY)

    # 固定“现在”，避免测试与真实时钟竞争；计划点是 5 分钟前的整分。
    now = timeutil.now().replace(second=0, microsecond=0)
    point = now - timedelta(minutes=5)
    await _seed_schedule(api_db, FLOW_READY, point=point)

    db = Database(api_db, name=_DB_NAME + "-fire", min_size=1, max_size=2)
    await db.open()
    try:
        # ---- 1. 到期点触发 → 1 execution + receipt(created) + next_run 前进 ----
        first = await trigger_mod.fire_due(db, now=now)
        assert first["due"] == 1, first
        assert first["created"] == 1 and first["skipped"] == 0, first

        executions = await _fetch_all(
            api_db,
            "SELECT id, trigger_kind, status, finalized_at FROM dfc_execution"
            " WHERE flow_id = %s",
            (FLOW_READY,),
        )
        assert len(executions) == 1, executions
        execution = executions[0]
        assert execution["trigger_kind"] == "cron", execution
        assert execution["status"] == "running", execution
        assert execution["finalized_at"] is None, execution

        receipts = await _fetch_all(
            api_db,
            "SELECT trigger_key, execution_id, trigger_kind, state, reason,"
            " schedule_revision, scheduled_at FROM dfc_trigger_receipt"
            " WHERE trigger_key LIKE %s",
            (f"cron({FLOW_READY}, 1, %",),
        )
        assert len(receipts) == 1, receipts
        receipt = receipts[0]
        assert receipt["state"] == "created", receipt
        assert receipt["execution_id"] == execution["id"], receipt
        assert receipt["trigger_kind"] == "cron", receipt
        assert receipt["schedule_revision"] == 1, receipt
        assert receipt["reason"] is None, receipt
        assert timeutil.parse(receipt["scheduled_at"]).timestamp() == point.timestamp(), receipt
        assert receipt["trigger_key"] == trigger_mod.trigger_key(FLOW_READY, 1, point), receipt

        schedule_row = await _fetch_one(
            api_db,
            "SELECT next_run, last_run, revision FROM dfc_schedule WHERE flow_id = %s",
            (FLOW_READY,),
        )
        assert schedule_row is not None
        assert schedule_row["last_run"] == timeutil.fmt(point), schedule_row
        assert schedule_row["revision"] == 1, schedule_row
        next_run = timeutil.parse(schedule_row["next_run"])
        assert next_run.tzinfo is not None, schedule_row
        assert next_run > now, schedule_row
        # cron 0 2 * * *：next_run 必须是上海时区 02:00 的整分点。
        local = next_run.astimezone(timeutil.TZ)
        assert (local.hour, local.minute, local.second) == (2, 0, 0), local

        # ---- 2. 同一时刻再跑：不新增 execution、不新增回执 ----
        second = await trigger_mod.fire_due(db, now=now)
        assert second["due"] == 0 and second["created"] == 0, second
        executions_after = await _fetch_all(
            api_db, "SELECT id FROM dfc_execution WHERE flow_id = %s", (FLOW_READY,)
        )
        assert len(executions_after) == 1, executions_after
        receipts_after = await _fetch_all(
            api_db, "SELECT trigger_key, state FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
            (f"cron({FLOW_READY}, 1, %",),
        )
        assert len(receipts_after) == 1, receipts_after

        # 直接回拨到已回执的同一计划点（模拟别的实例已提交 receipt）：按 key 查证，
        # 不重复建执行，只把 next_run 再推进。
        await _seed_schedule(api_db, FLOW_READY, point=point)
        replay = await trigger_mod.fire_due(db, now=now)
        assert replay["duplicate"] == 1 and replay["created"] == 0, replay
        assert len(
            await _fetch_all(api_db, "SELECT id FROM dfc_execution WHERE flow_id = %s", (FLOW_READY,))
        ) == 1
        assert len(
            await _fetch_all(
                api_db,
                "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
                (f"cron({FLOW_READY}, 1, %",),
            )
        ) == 1

        # ---- 3. 有活动执行 → skipped，next_run 仍前进 ----
        point2 = now - timedelta(minutes=3)
        await _seed_schedule(api_db, FLOW_READY, point=point2)
        third = await trigger_mod.fire_due(db, now=now)
        assert third["due"] == 1 and third["skipped"] == 1, third
        assert third["created"] == 0, third

        skipped = await _fetch_one(
            api_db,
            "SELECT execution_id, trigger_kind, state, reason FROM dfc_trigger_receipt"
            " WHERE trigger_key = %s",
            (trigger_mod.trigger_key(FLOW_READY, 1, point2),),
        )
        assert skipped is not None, third
        assert skipped["state"] == "skipped", skipped
        assert skipped["reason"] == "overlap_skip", skipped
        assert skipped["execution_id"] is None, skipped
        assert skipped["trigger_kind"] == "cron", skipped
        assert len(
            await _fetch_all(api_db, "SELECT id FROM dfc_execution WHERE flow_id = %s", (FLOW_READY,))
        ) == 1
        advanced = await _fetch_one(
            api_db, "SELECT next_run, last_run FROM dfc_schedule WHERE flow_id = %s", (FLOW_READY,)
        )
        assert advanced is not None
        assert advanced["last_run"] == timeutil.fmt(point2), advanced
        assert timeutil.parse(advanced["next_run"]) > now, advanced

        # ---- 4. 门禁未就绪：不建执行、不写 created 回执、next_run 不动 ----
        gate_point = now - timedelta(minutes=5)
        await _seed_schedule(api_db, FLOW_GATE, point=gate_point)
        gate = await trigger_mod.fire_due(db, now=now)
        assert gate["due"] == 1 and gate["not_runnable"] == 1, gate
        assert gate["created"] == 0, gate
        assert (
            await _fetch_one(
                api_db, "SELECT id FROM dfc_execution WHERE flow_id = %s", (FLOW_GATE,)
            )
            is None
        )
        assert (
            await _fetch_one(
                api_db,
                "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key LIKE %s",
                (f"cron({FLOW_GATE},%",),
            )
            is None
        )
        gate_row = await _fetch_one(
            api_db, "SELECT next_run, last_run FROM dfc_schedule WHERE flow_id = %s", (FLOW_GATE,)
        )
        assert gate_row is not None
        assert gate_row["next_run"] == timeutil.fmt(gate_point), gate_row
        assert gate_row["last_run"] is None, gate_row

        # ---- 5. naive now 也不抛（naive 按本地/上海补齐后比较） ----
        naive = datetime.now()
        result = await trigger_mod.fire_due(db, now=naive)
        assert isinstance(result, dict) and "created" in result, result
    finally:
        await db.close()


async def _scenario_catch_up(api: support.Api, api_db: str) -> None:
    """停机跨过多个计划点：只触发**最近**一个到期点（coalesce_latest）。

    设计 §9.49 点名：10/11/12 点错过、12:30 恢复时选 12:00，而不是最早的点。
    这里用每分钟 cron 模拟：持久 next_run = now-30min，恢复点应为 now 所在整分。
    """
    token = await flow_api._admin(api)
    await flow_api._seed_base(api_db)
    flow_id = "flow_sched_catchup"
    await flow_api._seed_flow(api_db, flow_id, owner="admin")
    await _publish(api, token, flow_id)

    now = timeutil.now().replace(second=0, microsecond=0)
    stored = now - timedelta(minutes=30)
    await _seed_schedule(api_db, flow_id, point=stored, cron="* * * * *")

    db = Database(api_db, name=_DB_NAME + "-catchup", min_size=1, max_size=2)
    await db.open()
    try:
        result = await trigger_mod.fire_due(db, now=now)
    finally:
        await db.close()
    assert result["due"] == 1 and result["created"] == 1, result
    latest = now  # 每分钟计划点在 now 这一整分就是一个到期点
    receipt = await _fetch_one(
        api_db,
        "SELECT trigger_key, scheduled_at, state FROM dfc_trigger_receipt"
        " WHERE trigger_key = %s",
        (trigger_mod.trigger_key(flow_id, 1, latest),),
    )
    assert receipt is not None and receipt["state"] == "created", receipt
    assert timeutil.parse(receipt["scheduled_at"]).timestamp() == latest.timestamp(), receipt
    # 最早的点没有被触发（不补跑历史）。
    assert (
        await _fetch_one(
            api_db,
            "SELECT trigger_key FROM dfc_trigger_receipt WHERE trigger_key = %s",
            (trigger_mod.trigger_key(flow_id, 1, stored),),
        )
        is None
    )
    row = await _fetch_one(
        api_db, "SELECT last_run, next_run FROM dfc_schedule WHERE flow_id = %s", (flow_id,)
    )
    assert row is not None
    assert row["last_run"] == timeutil.fmt(latest), row
    assert timeutil.parse(row["next_run"]) > now, row


def test_schedule_catch_up_uses_latest_due_point(api_db: str, monkeypatch: Any) -> None:
    flow_api._run(api_db, monkeypatch, _scenario_catch_up)


def test_schedule_trigger_creates_execution(api_db: str, monkeypatch: Any) -> None:
    flow_api._run(api_db, monkeypatch, _scenario_trigger)


async def _scenario_scheduler_wiring(api: support.Api, api_db: str) -> None:
    """tick 接线：到期 schedule 在 scheduler 轮询里真正建执行并计数。"""
    from dfc.cli import scheduler as scheduler_mod

    token = await flow_api._admin(api)
    await flow_api._seed_base(api_db)
    await flow_api._seed_flow(api_db, FLOW_READY, owner="admin")
    await _publish(api, token, FLOW_READY)
    point = timeutil.now().replace(second=0, microsecond=0) - timedelta(minutes=2)
    await _seed_schedule(api_db, FLOW_READY, point=point)

    db = Database(api_db, name=_DB_NAME + "-tick", min_size=1, max_size=2)
    await db.open()
    try:
        summary = await _scheduler_tick(
            db,
            owner="test-scheduler",
            batch=10,
            do_build=False,
            seen_due=set(),
            seen_wait={},
            keyring=None,
            do_refresh=False,
        )
    finally:
        await db.close()
    assert summary.get("created") == 1, summary
    assert summary.get("due") == 1, summary
    execution = await _fetch_one(
        api_db,
        "SELECT id, trigger_kind FROM dfc_execution WHERE flow_id = %s",
        (FLOW_READY,),
    )
    assert execution is not None and execution["trigger_kind"] == "cron", execution


def test_scheduler_tick_fires_due_schedule(api_db: str, monkeypatch: Any) -> None:
    flow_api._run(api_db, monkeypatch, _scenario_scheduler_wiring)
