"""D-080 端到端：调度 tick 真的把资源更新从 accepted 推到 preparing、再到 ready。

`dfc/cli/scheduler.py::_tick` 的 `:398` 是本仓唯一在生产路径上调
`resource_update_service.advance_updates` 的地方（`dfc/cli/scheduler.py:394-398`）。
本模块不重造推进逻辑，只把「受理 → tick → 收据 → tick」这条链按真实时序跑一遍，
证明这些原语确实被串起来了，并明确三件 tick **不**负责的事：

1. `ready → applied` 归 worker 侧首采用（`resource_update.adopt_input`），
2. `→ finished` 归执行收尾（`resource_update.finish_open_updates`），
3. 目标集激活（`active_resource_set_id` 切换）只发生在 `promote_ready`，
   而 `promote_ready` 只在收据齐备时被 tick 间接调到。

造数复用 task-153 的 `tests/integration/test_l4_prepared_pipeline.py`（同一套
`dfc_node` / 资源 / 可运行流程 / 执行夹具），避免第二份重复夹具走偏。
"""

from __future__ import annotations

from typing import Any

import support
import test_l4_prepared_pipeline as l4
from dfc.cli import scheduler as scheduler_cli
from rt_ports import PORTS
from dfc.common import jsonx
from dfc.runtime.resources import codec
from dfc.services.exec import resource_update as ru
from dfc.store.pg import Database

RESOURCE_ID = "res_tick"
VERSION_ID = "ver_tick1"
FLOW_ID = "flow_tick_e2e"
ORDER_SHA = "a" * 64


def _tick_args(db: Database) -> dict[str, Any]:
    """一拍 tick 的参数：只跑推进相关的那几段，构建与计划刷新都关掉。

    `do_refresh=False` 是必须的：刷新段要先抢 `role="resource"` 的角色租约，
    在测试里没有那个租约，纯粹是干扰项。
    """

    return {"ports": PORTS, "owner": "tick-e2e", "batch": 10, "do_build": False, "seen_due": set(), "do_refresh": False}


async def _tick(db: Database) -> dict[str, int]:
    return await scheduler_cli._tick(db, **_tick_args(db))


async def _scope(db: Database, execution_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT initial_resource_set_id, active_resource_set_id, revision"
        " FROM dfc_execution_resource_scope WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None, f"step {step_id} 没有 scope 行"
    return dict(row)


async def _update_row(db: Database, execution_id: str, update_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT id, state, revision, ready_at, finished_at, error_code, reason"
        " FROM dfc_resource_update WHERE execution_id = %s AND id = %s",
        (execution_id, update_id),
    )
    assert row is not None, f"请求 {update_id} 不存在"
    return dict(row)


async def _step_rows(db: Database, execution_id: str, update_id: str) -> dict[str, dict]:
    rows = await db.fetch_all(
        "SELECT step_id, state, target_resource_set_id, first_input_identity, first_bound_at"
        " FROM dfc_resource_update_step WHERE execution_id = %s AND update_id = %s",
        (execution_id, update_id),
    )
    return {str(row["step_id"]): dict(row) for row in rows}


async def _receipt_count(db: Database, execution_id: str, update_id: str, step_id: str) -> int:
    value = await db.fetch_one(
        "SELECT jsonb_array_length(preparation_receipts) AS n FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (execution_id, update_id, step_id),
    )
    assert value is not None, f"步骤 {step_id} 没有更新行"
    return int(value["n"] or 0)


async def _target_set(db: Database, execution_id: str, update_id: str, step_id: str) -> dict:
    row = await db.fetch_one(
        "SELECT s.id, s.members, s.manifest_sha256 FROM dfc_resource_update_step u"
        "  JOIN dfc_execution_resource_set s"
        "    ON s.id = u.target_resource_set_id AND s.execution_id = u.execution_id"
        " WHERE u.execution_id = %s AND u.update_id = %s AND u.step_id = %s",
        (execution_id, update_id, step_id),
    )
    assert row is not None, f"step {step_id} 没有目标资源集"
    return dict(row)


async def _prepared_receipt(
    db: Database, execution_id: str, update_id: str, step_id: str
) -> dict[str, Any]:
    """按目标资源集算出一份「真收据」的参数（`record_prepared_receipt` 的关键字）。

    摘要口径与服务端一致：材料摘要 = 按 `binding_id` 排序的
    `[{"binding_id", "payload_sha256"}]` 规范摘要；大小取各绑定版本账目的和；
    索引合同取冻结成员里的 `index_spec_sha256`（没有就用空对象的规范摘要，
    与服务端「空串表示不校验合同值」等价）。行数与列名不填，让服务端从
    `dfc_resource_version` 取期望值自我核对。
    """

    target = await _target_set(db, execution_id, update_id, step_id)
    members = [dict(item) for item in (target["members"] or []) if isinstance(item, dict)]
    assert members, "目标资源集成员为空"
    members.sort(key=lambda item: str(item.get("binding_id") or ""))

    material = jsonx.canonical_digest(
        [
            {
                "binding_id": str(item.get("binding_id") or ""),
                "payload_sha256": str(item.get("payload_sha256") or ""),
            }
            for item in members
        ]
    )
    size_bytes = 0
    indexes: list[dict] = []
    for item in members:
        ledger = await db.fetch_one(
            "SELECT size_bytes FROM dfc_resource_version WHERE id = %s AND resource_id = %s",
            (item.get("version_id"), item.get("resource_id")),
        )
        assert ledger is not None, f"版本账目不存在：{item.get('version_id')}"
        size_bytes += int(ledger["size_bytes"])
        indexes.append(
            {
                "binding_id": str(item.get("binding_id") or ""),
                "index_contract_sha256": str(
                    item.get("index_spec_sha256") or jsonx.canonical_digest({})
                ),
                "verified": True,
            }
        )

    return {
        "worker": l4.NODE_ID,
        "manifest_sha256": str(target["manifest_sha256"]),
        "material_sha256": material,
        "size_bytes": size_bytes,
        "codec": codec.FORMAT_VERSION,
        "order_sha256": ORDER_SHA,
        "indexes": indexes,
        "attempt": 1,
        "epoch": 1,
    }


async def _accept_update(
    api: support.Api, token: str, execution_id: str, step_ids: list[str]
) -> dict:
    """经真实 HTTP 受理请求（服务端在受理时建目标集与冻结候选）。"""

    targets = [
        l4._target("b1", RESOURCE_ID, VERSION_ID, l4.SNAPSHOT_A.sha256),
    ]
    body = l4._body(1, [l4._step_body(step_id, targets) for step_id in step_ids])
    accepted = await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=token,
        body=body,
        headers={"Idempotency-Key": l4._key()},
    )
    assert accepted.status == 202, accepted.raw
    return dict(accepted.data)


async def _prepare(
    api: support.Api, db: Database, *, steps: list[str], flow_id: str = FLOW_ID
) -> tuple[str, str]:
    """种资源 + 可运行流程 + 起执行 + 真受理一次更新；返回 (execution_id, update_id)。"""

    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    assert admin_id is not None
    await l4._seed_resource(
        db, RESOURCE_ID, created_by=str(admin_id), versions=[(VERSION_ID, l4.SNAPSHOT_A)]
    )
    await l4._seed_runnable_flow(db, flow_id, steps=steps)
    execution_id = await l4._start_execution(api, db, token, flow_id=flow_id)
    for step_id in steps:
        if step_id != l4.STEP_ID:
            await l4._mark_step_running(db, execution_id, step_id)
    update = await _accept_update(api, token, execution_id, steps)
    return execution_id, str(update["update_id"])


# --------------------------------------------------------------------------- #
# 1. accepted → preparing：一拍 tick 就够，且此刻绝不激活目标集。
# --------------------------------------------------------------------------- #
async def _scenario_tick_starts_preparation(api: support.Api, db: Database) -> None:
    execution_id, update_id = await _prepare(api, db, steps=[l4.STEP_ID])
    before = await _update_row(db, execution_id, update_id)
    assert before["state"] == "accepted", before
    assert before["revision"] == 1, before
    scope_before = await _scope(db, execution_id, l4.STEP_ID)
    step_before = (await _step_rows(db, execution_id, update_id))[l4.STEP_ID]
    assert step_before["state"] == "accepted", step_before

    summary = await _tick(db)
    assert summary["resource_updates"] >= 1, summary

    after = await _update_row(db, execution_id, update_id)
    assert after["state"] == "preparing", after
    assert after["revision"] == before["revision"] + 1, (before, after)
    assert after["ready_at"] is None, after
    step_after = (await _step_rows(db, execution_id, update_id))[l4.STEP_ID]
    assert step_after["state"] == "preparing", step_after

    scope_after = await _scope(db, execution_id, l4.STEP_ID)
    assert scope_after["active_resource_set_id"] == scope_before["initial_resource_set_id"]
    assert scope_after["active_resource_set_id"] != step_after["target_resource_set_id"]
    assert scope_after["revision"] == scope_before["revision"], (scope_before, scope_after)


# --------------------------------------------------------------------------- #
# 2. preparing 是幂等的：没有收据时反复 tick 不再改账。
# --------------------------------------------------------------------------- #
async def _scenario_tick_waits_without_receipt(api: support.Api, db: Database) -> None:
    execution_id, update_id = await _prepare(api, db, steps=[l4.STEP_ID])
    first = await _tick(db)
    assert first["resource_updates"] >= 1, first
    once = await _update_row(db, execution_id, update_id)
    assert once["state"] == "preparing", once

    second = await _tick(db)
    twice = await _update_row(db, execution_id, update_id)
    assert twice["state"] == "preparing", twice
    assert twice["revision"] == once["revision"], (once, twice)
    assert second["resource_updates"] == 0, second


# --------------------------------------------------------------------------- #
# 3. 两步只到一条收据 → tick 不推进 ready；补齐后下一拍才 ready。
# --------------------------------------------------------------------------- #
async def _scenario_tick_needs_every_receipt(api: support.Api, db: Database) -> None:
    steps = [l4.STEP_ID, "s2"]
    execution_id, update_id = await _prepare(api, db, steps=steps)
    await _tick(db)
    assert (await _update_row(db, execution_id, update_id))["state"] == "preparing"

    await ru.record_prepared_receipt(
        db, execution_id, update_id, l4.STEP_ID, **await _prepared_receipt(db, execution_id, update_id, l4.STEP_ID)
    )
    partial = await _tick(db)
    pending = await _update_row(db, execution_id, update_id)
    assert pending["state"] == "preparing", pending
    assert pending["ready_at"] is None, pending
    assert partial["resource_updates"] == 0, partial
    rows = await _step_rows(db, execution_id, update_id)
    # 收据到位不会让单个步骤先变 ready：`promote_ready` 是全步骤一次性提交。
    assert rows[l4.STEP_ID]["state"] == "preparing", rows
    assert rows["s2"]["state"] == "preparing", rows
    assert await _receipt_count(db, execution_id, update_id, l4.STEP_ID) == 1
    assert await _receipt_count(db, execution_id, update_id, "s2") == 0
    scope_partial = await _scope(db, execution_id, "s2")
    assert scope_partial["active_resource_set_id"] == scope_partial["initial_resource_set_id"]

    await ru.record_prepared_receipt(
        db, execution_id, update_id, "s2", **await _prepared_receipt(db, execution_id, update_id, "s2")
    )
    promoted = await _tick(db)
    ready = await _update_row(db, execution_id, update_id)
    assert ready["state"] == "ready", ready
    assert ready["ready_at"] is not None, ready
    assert promoted["resource_updates"] >= 1, promoted
    rows = await _step_rows(db, execution_id, update_id)
    for step_id in steps:
        scope = await _scope(db, execution_id, step_id)
        assert scope["active_resource_set_id"] == rows[step_id]["target_resource_set_id"], (
            step_id,
            scope,
            rows[step_id],
        )
        assert scope["revision"] > 1, scope
    execution = await db.fetch_one(
        "SELECT status FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    assert execution is not None and execution["status"] not in ("failed", "stopped")


# --------------------------------------------------------------------------- #
# 4. ready 之后 tick 不再动它：applied 只能由首采用推进，finished 只能由收尾推进。
# --------------------------------------------------------------------------- #
async def _scenario_tick_never_applies(api: support.Api, db: Database) -> None:
    steps = [l4.STEP_ID, "s2"]
    execution_id, update_id = await _prepare(api, db, steps=steps)
    await _tick(db)
    for step_id in steps:
        await ru.record_prepared_receipt(
            db,
            execution_id,
            update_id,
            step_id,
            **await _prepared_receipt(db, execution_id, update_id, step_id),
        )
    await _tick(db)
    ready = await _update_row(db, execution_id, update_id)
    assert ready["state"] == "ready", ready
    ready_at = ready["ready_at"]

    # tick 只负责推进到 ready；多次 tick 也不会替 worker 采用、也不会替执行收尾。
    for _ in range(2):
        await _tick(db)
        still = await _update_row(db, execution_id, update_id)
        assert still["state"] == "ready", still
        assert still["ready_at"] == ready_at, still
        assert still["revision"] == ready["revision"], still

    await ru.adopt_input(
        db,
        execution_id,
        l4.STEP_ID,
        input_identity=f"{RESOURCE_ID}/{VERSION_ID}",
        input_sha256=l4.SNAPSHOT_A.sha256,
    )
    adopted = await _update_row(db, execution_id, update_id)
    assert adopted["state"] == "ready", adopted
    rows = await _step_rows(db, execution_id, update_id)
    assert rows[l4.STEP_ID]["state"] == "applied", rows
    assert rows[l4.STEP_ID]["first_input_identity"], rows
    assert rows[l4.STEP_ID]["first_bound_at"] is not None, rows
    assert rows["s2"]["state"] == "ready", rows

    done = await ru.finish_open_updates(db, execution_id, reason="执行收尾")
    assert update_id in done, done
    finished = await _update_row(db, execution_id, update_id)
    assert finished["state"] == "finished", finished
    assert finished["finished_at"] is not None, finished
    rows = await _step_rows(db, execution_id, update_id)
    assert rows[l4.STEP_ID]["state"] == "applied", rows
    assert rows["s2"]["state"] == "not_applied", rows


# --------------------------------------------------------------------------- #
# 5. 没有开口请求时，推进段是空转而不是报错。
# --------------------------------------------------------------------------- #
async def _scenario_tick_idle_without_updates(api: support.Api, db: Database) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    assert admin_id is not None
    await l4._seed_resource(
        db, RESOURCE_ID, created_by=str(admin_id), versions=[(VERSION_ID, l4.SNAPSHOT_A)]
    )
    await l4._seed_runnable_flow(db, FLOW_ID, steps=[l4.STEP_ID])
    await l4._start_execution(api, db, token, flow_id=FLOW_ID)

    summary = await _tick(db)
    assert summary["resource_updates"] == 0, summary
    assert await db.fetch_value(
        "SELECT count(*) FROM dfc_resource_update WHERE state IN ('accepted','preparing','ready')"
    ) == 0


def test_tick_moves_accepted_to_preparing(api_db: str, monkeypatch) -> None:
    l4._run(api_db, monkeypatch, _scenario_tick_starts_preparation)


def test_tick_waiting_on_missing_receipt(api_db: str, monkeypatch) -> None:
    l4._run(api_db, monkeypatch, _scenario_tick_waits_without_receipt)


def test_tick_needs_every_candidate_receipt(api_db: str, monkeypatch) -> None:
    l4._run(api_db, monkeypatch, _scenario_tick_needs_every_receipt)


def test_tick_does_not_apply_ready_update(api_db: str, monkeypatch) -> None:
    l4._run(api_db, monkeypatch, _scenario_tick_never_applies)


def test_tick_is_noop_without_open_updates(api_db: str, monkeypatch) -> None:
    l4._run(api_db, monkeypatch, _scenario_tick_idle_without_updates)
