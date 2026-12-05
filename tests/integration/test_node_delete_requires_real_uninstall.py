"""删除节点的下线意图必须由固定 OS 执行器真跑过，后台收尾不得自己宣布成功。

设计依据（逐条对应本文件断言）：

* `docs/design/数织云DFC架构设计.md:1540` —— 「后台在同节点锁下复核全部服务退出、无新增
  占用及 NATS 独立授权撤销/连接隔离，再原子撤销节点身份、写删除标记和成功结果；
  **处理中或仅进度成功均不等于已删除**」。
* `docs/design/接口契约.md:1292` —— DELETE 只持久禁用调度 + 关联唯一 `kind=uninstall`
  意图 + 返回 202「处理中」；返回 202 不代表已经删除。
* 真机反例（本轮修复的来源）：DELETE 之后 25 秒，`sweep_delete_intents` 把意图直接写成
  `succeeded`（`revision=1`、`steps=[]`、`last_received_at=NULL`、`dfc_node_task_event` 0 行），
  同时写了墓碑；而目标机上的 8 个服务一个都没停。

因此收尾的门槛是「意图由执行器跑成 `succeeded`，且执行器留下过痕迹（`last_received_at`
或 `dfc_node_operation_event` 的行）」，不是「阻塞清单刚好为空」。本文件把这四种情况分开测：

① 意图还在 `awaiting_report` → 不收尾（写 `uninstall_pending`）；
② 执行器报告成功后 → 才收尾（墓碑/身份/`deleted_at` 齐全）；
③ `succeeded` 但没有任何执行痕迹 → 不收尾（`uninstall_unverified`）；
④ `failed` / `unknown` → 不收尾（写明原因），且能从既有
   `POST /nodes/{id}/operations` 入口重新派发、复位后的意图能被执行器领到。
"""

from __future__ import annotations

import uuid

import support

from dfc.common import timeutil
from dfc.services.node import executor as executor_service
from dfc.services.node import node as node_service
from dfc.store.pg import Database
import test_node_delete_intent as base


def _run(api_db, scenario) -> None:
    base._run(api_db, scenario)


async def _mark_intent(
    dsn,
    node_id: str,
    operation_id: str,
    *,
    state: str,
    received: bool = False,
    event: bool = False,
) -> None:
    """把意图摆成「执行器已经跑过」的样子（或者故意只摆一半）。"""
    now = timeutil.now()
    finished = now if state in ("succeeded", "failed") else None
    await base._execute(
        dsn,
        "UPDATE dfc_node_operation SET state = %s, finished_at = %s, last_received_at = %s"
        " WHERE node_id = %s AND id = %s",
        (state, finished, now if received else None, node_id, operation_id),
    )
    if event:
        await base._execute(
            dsn,
            # `dfc_node_operation_event_check`：`reported_by` 与 `recorded_by` 有且只有一个。
            # 节点侧上报填 `reported_by`（principal），后台记录填 `recorded_by`（用户 id）。
            "INSERT INTO dfc_node_operation_event (operation_id, id, step_name, result,"
            " occurred_at, received_at, recorded_by, component, action, event_seq, delayed)"
            " VALUES (%s, %s, NULL, %s, %s, %s,"
            " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), 'report', 'start', 1, FALSE)",
            (operation_id, str(uuid.uuid4()), "succeeded", now, now),
        )


async def _sweep(dsn) -> dict[str, int]:
    db = Database(dsn, name="dfc-test-uninstall-sweep", min_size=1, max_size=2)
    await db.open()
    try:
        return await node_service.sweep_delete_intents(db)
    finally:
        await db.close()


def _codes(operations: list[dict]) -> list[str]:
    assert len(operations) == 1, operations
    reasons = operations[0]["blocked_reasons"] or []
    return [item["code"] for item in reasons]


async def _assert_untouched(dsn, node_id: str, operation_id: str) -> None:
    row = await base._node_row(dsn, node_id)
    assert row["deleted_at"] is None, row
    assert row["deleted_by"] is None, row
    assert row["delete_operation_id"] == operation_id, row
    assert row["status"] == "online", row
    ident = await base._fetch_one(
        dsn, "SELECT state FROM dfc_node_identity WHERE node_id = %s", (node_id,)
    )
    assert ident is not None and ident["state"] == "active", ident


async def _delete_and_hold(api: support.Api, dsn: str, node_id: str) -> tuple[str, str]:
    """种节点 + 发起 DELETE，返回 `(管理员令牌, 意图 operation_id)`。

    令牌一并返回：`ready_token()` 会把引导口令改掉，同一场景里第二次调用会 401。
    """
    admin = await api.ready_token()
    await base._seed_node(dsn, node_id, status="online")
    await base._seed_identity(dsn, node_id, f"prin-{node_id}")
    accepted = await base._delete(api, admin, node_id, base._body())
    assert accepted.status == 202, accepted.raw
    return admin, accepted.data["operation_id"]


async def _scenario_pending_intent_blocks(api: support.Api, dsn: str) -> None:
    _, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-pending")

    done = await _sweep(dsn)
    assert done["finalized"] == 0, done
    assert done["blocked"] >= 1, done

    await _assert_untouched(dsn, "node-uninstall-pending", operation_id)
    operations = await base._operations(dsn, "node-uninstall-pending")
    assert operations[0]["state"] == "awaiting_report", operations
    codes = _codes(operations)
    assert "uninstall_pending" in codes, operations
    # 还在等执行器：既没写墓碑，也没把意图改写成任何终态
    assert operations[0]["finished_at"] is None, operations


async def _scenario_succeeded_with_report_finalizes(api: support.Api, dsn: str) -> None:
    _, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-done")
    await _mark_intent(
        dsn, "node-uninstall-done", operation_id, state="succeeded", received=True
    )

    done = await _sweep(dsn)
    assert done["finalized"] == 1, done
    assert done["blocked"] == 0, done

    final = await base._node_row(dsn, "node-uninstall-done")
    assert final["deleted_at"] is not None, final
    assert final["status"] == "lost", final
    assert final["deleted_by"], final
    assert final["delete_operation_id"] == operation_id, final

    ident = await base._fetch_one(
        dsn,
        "SELECT state, revoked_at FROM dfc_node_identity WHERE node_id = %s",
        ("node-uninstall-done",),
    )
    assert ident["state"] == "revoked", ident
    assert ident["revoked_at"] is not None, ident

    operations = await base._operations(dsn, "node-uninstall-done")
    assert operations[0]["state"] == "succeeded", operations
    assert operations[0]["blocked_reasons"] == [], operations


async def _scenario_succeeded_with_event_only_finalizes(
    api: support.Api, dsn: str
) -> None:
    """执行器只留了事件、没写 `last_received_at` 也算有痕迹（两条取证路径都要通）。"""
    _, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-event")
    await _mark_intent(
        dsn, "node-uninstall-event", operation_id, state="succeeded", event=True
    )

    done = await _sweep(dsn)
    assert done["finalized"] == 1, done
    final = await base._node_row(dsn, "node-uninstall-event")
    assert final["deleted_at"] is not None, final


async def _scenario_succeeded_without_evidence_blocks(
    api: support.Api, dsn: str
) -> None:
    """真机 C1 的形状：状态是 succeeded，但执行器一行痕迹都没有。"""
    _, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-hollow")
    await _mark_intent(dsn, "node-uninstall-hollow", operation_id, state="succeeded")

    done = await _sweep(dsn)
    assert done["finalized"] == 0, done
    assert done["blocked"] >= 1, done

    await _assert_untouched(dsn, "node-uninstall-hollow", operation_id)
    operations = await base._operations(dsn, "node-uninstall-hollow")
    assert operations[0]["state"] == "succeeded", operations
    assert "uninstall_unverified" in _codes(operations), operations


async def _redispatch(api: support.Api, token: str, dsn: str, node_id: str) -> dict:
    """从既有入口（`POST /nodes/{id}/operations`）重新派发下线操作。"""
    row = await base._node_row(dsn, node_id)
    body = {
        "operation_id": str(uuid.uuid4()),
        "kind": "uninstall",
        "components": ["report", "worker", "nats"],
        "note": "重新派发下线操作",
        "expected_control_revision": row["control_revision"],
    }
    response = await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert response.status == 202, response.raw
    return response.data


async def _claim(dsn, node_id: str) -> dict | None:
    db = Database(dsn, name="dfc-test-uninstall-claim", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await executor_service.claim_next_operation(
                conn, kinds=("uninstall",), node_id=node_id
            )
    finally:
        await db.close()


async def _scenario_failed_intent_redispatched(api: support.Api, dsn: str) -> None:
    admin, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-failed")
    await _mark_intent(dsn, "node-uninstall-failed", operation_id, state="failed")

    done = await _sweep(dsn)
    assert done["finalized"] == 0, done
    await _assert_untouched(dsn, "node-uninstall-failed", operation_id)
    operations = await base._operations(dsn, "node-uninstall-failed")
    codes = _codes(operations)
    assert "uninstall_failed" in codes, operations

    # 运维重新派发：复用同一条意图行（`uq_node_active_operation` + 墓碑外键都要求如此）
    data = await _redispatch(api, admin, dsn, "node-uninstall-failed")
    assert data["operation_id"] == operation_id, data
    assert data["state"] == "awaiting_report", data
    assert data["kind"] == "uninstall", data

    operations = await base._operations(dsn, "node-uninstall-failed")
    assert len(operations) == 1, operations
    assert operations[0]["state"] == "awaiting_report", operations
    assert operations[0]["finished_at"] is None, operations
    # `blocked_reasons` 是 NOT NULL，复位值是空数组而不是 NULL
    assert operations[0]["blocked_reasons"] == [], operations

    # 复位后的意图必须真的能被固定执行器领到（否则「重新派发」只是改库）
    claimed = await _claim(dsn, "node-uninstall-failed")
    assert claimed is not None, "复位后的下线意图应当能被执行器领到"
    assert claimed["id"] == operation_id, claimed

    # 领到之后仍然没有墓碑
    await _assert_untouched(dsn, "node-uninstall-failed", operation_id)


async def _scenario_unknown_intent_redispatched(api: support.Api, dsn: str) -> None:
    admin, operation_id = await _delete_and_hold(api, dsn, "node-uninstall-unknown")
    await _mark_intent(dsn, "node-uninstall-unknown", operation_id, state="unknown")

    done = await _sweep(dsn)
    assert done["finalized"] == 0, done
    await _assert_untouched(dsn, "node-uninstall-unknown", operation_id)
    operations = await base._operations(dsn, "node-uninstall-unknown")
    assert "uninstall_unknown" in _codes(operations), operations

    # `unknown` 仍占着单节点互斥槽位，重新派发必须复用同一行而不是新插一条
    data = await _redispatch(api, admin, dsn, "node-uninstall-unknown")
    assert data["operation_id"] == operation_id, data
    operations = await base._operations(dsn, "node-uninstall-unknown")
    assert len(operations) == 1, operations
    assert operations[0]["state"] == "awaiting_report", operations


def test_sweep_waits_while_intent_still_pending(api_db) -> None:
    _run(api_db, _scenario_pending_intent_blocks)


def test_sweep_finalizes_after_executor_reports(api_db) -> None:
    _run(api_db, _scenario_succeeded_with_report_finalizes)


def test_sweep_accepts_event_as_execution_evidence(api_db) -> None:
    _run(api_db, _scenario_succeeded_with_event_only_finalizes)


def test_succeeded_without_evidence_is_not_trusted(api_db) -> None:
    _run(api_db, _scenario_succeeded_without_evidence_blocks)


def test_failed_intent_blocks_and_redispatches(api_db) -> None:
    _run(api_db, _scenario_failed_intent_redispatched)


def test_unknown_intent_blocks_and_redispatches(api_db) -> None:
    _run(api_db, _scenario_unknown_intent_redispatched)
