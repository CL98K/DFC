"""节点删除收尾被「已撤销但未确认隔离」身份挡下的分支（契约 §9.13.1、设计 :1540）。

设计依据（逐条对应本文件断言）：

* `docs/design/接口契约.md:1291` —— 请求阶段（DELETE）只核对控制修订与运行期占用，**身份仍是
  active 不算占用**：撤销身份属于后台收尾的动作，不能在同一请求里既拦又撤。
* `docs/design/数织云DFC架构设计.md:1540` —— 收尾在同节点锁下复核「全部服务退出、无新增占用
  及 NATS 独立授权撤销/连接隔离」，任一不满足就保持意图、不写墓碑。
* `dfc/services/node/identity.py:1017` 的 `ISOLATION_BLOCK_PREDICATE` —— 判据是
  `state = 'revoked' AND isolation_state <> 'confirmed'`。`state = 'revoked'` 这一半不能省：
  `issue_identity` 给每个**活跃**身份写的 `isolation_state` 就是 `pending`，只按后者判会把
  所有持有效 token 的在线节点一起挡死。
* `dfc/services/node/identity.py:1050` 的 `confirm_isolation` —— 隔离确认只能登记「已撤销」身份
  的外部事实（`evidence` 必填），确认后门禁才放行；它不撤销、不验证、不连 NATS。

因此正常流程永远走不到这个分支（要撤的身份在判断时还是 active），必须种一行**历史遗留**的
`state='revoked' AND isolation_state='pending'` 身份才能稳定命中。四条用例：

1. 命中即 blocked：意图行写回 `isolation_unconfirmed`，节点不写墓碑、身份不被撤销、游标不关。
2. 确认隔离后同一节点放行：`isolation-confirm` 服务层登记证据 → sweep 原子收尾写墓碑关游标。
3. 阻塞只作用于该节点：同轮 sweep 里另一节点照常收尾（不是全局阻塞）。
4. 确认端点不接受活跃身份（400 `common.bad_param`），且活跃身份本身从不阻塞删除收尾。
"""

from __future__ import annotations

import uuid
import zlib

import support

from dfc.common import timeutil
from dfc.services.node import identity as identity_service
from dfc.services.node import node as node_service
from dfc.store.pg import Database


def _run(api_db, scenario) -> None:
    async def _main():
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-isoblock-seed", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-isoblock-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-isoblock-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    """由节点 ID 派生稳定 IP：内置 hash() 带进程盐，会撞 `uq_node_ip`。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.62.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(
    dsn, node_id: str, *, status: str = "online", running: int = 0
) -> None:
    # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密，占位形似即可。
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, %s, %s, %s, %s, %s, 'linux', 'amd64', '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            status,
            running,
            "1.0.0",
            timeutil.now(),
            timeutil.now(),
            timeutil.now(),
        ),
    )


async def _seed_identity(
    dsn,
    node_id: str,
    principal: str,
    *,
    state: str = "active",
    isolation_state: str = "pending",
    role: str | None = "worker",
) -> str:
    """种一条节点身份。

    `state='revoked'` 必须同时写 `revoked_at`（0028 的 `CHECK ((state = 'revoked') =
    (revoked_at IS NOT NULL))`）；`isolation_state='confirmed'` 必须同时写
    `isolation_confirmed_at`（0036 的 `ck_identity_isolation_receipt`）——本文件只种 pending
    或经真实端点确认，不手写 confirmed。
    """
    assert state in ("active", "revoked"), state
    assert isolation_state in ("pending", "unknown"), isolation_state
    revoked_at = timeutil.now() if state == "revoked" else None
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
        " state, isolation_state, created_by, created_at, issuance_method, issuance_path,"
        " issuance_idempotency_key, issuance_request_sha256, issuance_receipt, revoked_at)"
        " VALUES (%s, %s, %s, %s::jsonb, %s, %s,"
        " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s::jsonb, %s)",
        (
            principal,
            node_id,
            f"sha256:{principal}-{uuid.uuid4().hex}",
            '["worker"]',
            state,
            isolation_state,
            f"/nodes/{node_id}/identities",
            str(uuid.uuid4()),
            uuid.uuid4().hex + uuid.uuid4().hex,
            '{"seeded": true}',
            revoked_at,
        ),
    )
    if role is not None:
        await _execute(
            dsn,
            "INSERT INTO dfc_node_identity_binding (node_id, role, principal, revision)"
            " VALUES (%s, %s, %s, 1)",
            (node_id, role, principal),
        )
    return principal


async def _seed_cursor(dsn, node_id: str, principal: str, boot_id: str) -> None:
    """种一行未关闭的上报游标：收尾必须把它 `closed_at` 封上（设计 :1540 的收尾动作之一）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node_report_cursor (node_id, principal, boot_id, last_report_seq,"
        " last_received_at, payload_sha256, last_receipt)"
        " VALUES (%s, %s, %s, 1, now(), %s, %s::jsonb)",
        (node_id, principal, boot_id, "0" * 64, '{"seeded": true}'),
    )


def _key() -> str:
    return str(uuid.uuid4())


async def _delete(api, token: str, node_id: str, body: dict, *, key: str | None = None):
    return await api.delete(
        f"/nodes/{node_id}",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


def _body(expected: int = 1) -> dict:
    return {"expected_control_revision": expected}


async def _confirm_isolation(api, token: str, node_id: str, principal: str, evidence: str):
    return await api.post(
        f"/nodes/{node_id}/identities/{principal}/isolation-confirm",
        token=token,
        body={"evidence": evidence},
        headers={"Idempotency-Key": _key()},
    )


async def _node_row(dsn, node_id: str) -> dict:
    row = await _fetch_one(
        dsn,
        "SELECT status, scheduling_disabled, deleted_at, deleted_by, delete_operation_id,"
        " control_revision, identity_set_revision FROM dfc_node WHERE id = %s",
        (node_id,),
    )
    assert row is not None, f"节点 {node_id} 应该还在库里（删除是逻辑删除）"
    return row


async def _operations(dsn, node_id: str) -> list[dict]:
    return await _fetch_all(
        dsn,
        "SELECT id, kind, state, created_by, finished_at, blocked_reasons"
        " FROM dfc_node_operation WHERE node_id = %s ORDER BY created_at, id",
        (node_id,),
    )


async def _identities(dsn, node_id: str) -> list[dict]:
    return await _fetch_all(
        dsn,
        "SELECT principal, state, isolation_state, revoked_at, isolation_confirmed_at"
        " FROM dfc_node_identity WHERE node_id = %s ORDER BY principal",
        (node_id,),
    )


async def _cursors(dsn, node_id: str) -> list[dict]:
    return await _fetch_all(
        dsn,
        "SELECT principal, boot_id, closed_at FROM dfc_node_report_cursor"
        " WHERE node_id = %s ORDER BY principal, boot_id",
        (node_id,),
    )


def _iso_detail() -> str:
    # `dfc/services/node/node.py:929 _delete_blockers` 把 `isolation_block_reason` 的
    # `isolation-unconfirmed:<principal>:<state>` 串折叠成这句固定文案（principal 只进日志）。
    return "仍有已撤销身份未确认连接隔离"


async def _mark_executor_ran(dsn, node_id: str, operation_id: str) -> None:
    """把意图摆成「固定执行器已经跑过并报成功」的样子。

    收尾只认执行痕迹（`last_received_at` 或进度事件），不认「现在没有占用」。这几个场景
    要验证的是隔离门禁，所以先补上执行证据，免得被执行证据闸先挡住。
    """
    now = timeutil.now()
    await _execute(
        dsn,
        "UPDATE dfc_node_operation SET state = 'succeeded', finished_at = %s,"
        " last_received_at = %s WHERE node_id = %s AND id = %s",
        (now, now, node_id, operation_id),
    )

async def _scenario_blocked_by_unconfirmed_isolation(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-iso", status="online")
    active = await _seed_identity(dsn, "node-iso", "prin-node-iso-active")
    inherited = await _seed_identity(
        dsn, "node-iso", "prin-node-iso-old", state="revoked", isolation_state="pending", role=None
    )
    await _seed_cursor(dsn, "node-iso", active, "boot-iso-active")
    await _seed_cursor(dsn, "node-iso", inherited, "boot-iso-old")

    # 请求阶段：身份仍 active 不是占用，照常受理并登记意图（契约 :1291）
    accepted = await _delete(api, admin, "node-iso", _body())
    assert accepted.status == 202, accepted.raw
    data = accepted.data
    assert set(data.keys()) == {
        "node_id",
        "operation_id",
        "state",
        "events_url",
        "blocked_reasons",
        "control_revision",
    }, data
    operation_id = data["operation_id"]

    db = Database(dsn, name="dfc-test-isoblk-a", min_size=1, max_size=2)
    await db.open()
    try:
        # 服务层门禁本身带 principal 与状态（这条串只进日志，不进意图行）
        reason = await identity_service.isolation_block_reason(db, "node-iso")
        assert reason == f"isolation-unconfirmed:{inherited}:pending", reason
        swept = await node_service.sweep_delete_intents(db)
    finally:
        await db.close()
    assert swept == {"scanned": 1, "finalized": 0, "blocked": 1}, swept

    # 被挡：只回写阻塞项，不写墓碑、不撤身份、不关游标、不递增 identity_set_revision
    row = await _node_row(dsn, "node-iso")
    assert row["deleted_at"] is None, row
    assert row["deleted_by"] is None, row
    assert row["status"] == "online", row
    assert row["delete_operation_id"] == operation_id, row
    assert row["scheduling_disabled"] is True, row
    assert row["identity_set_revision"] == 1, row

    operations = await _operations(dsn, "node-iso")
    assert len(operations) == 1, operations
    assert operations[0]["id"] == operation_id, operations
    assert operations[0]["state"] == "awaiting_report", operations
    assert operations[0]["finished_at"] is None, operations
    reasons = operations[0]["blocked_reasons"]
    assert isinstance(reasons, list) and reasons, operations
    # 意图还没被执行器跑过（`awaiting_report`），所以第二条是执行证据缺失；
    # 顺序即 `delete_node` 的拼接顺序：先原有阻塞项，再执行证据闸。
    assert [item["code"] for item in reasons] == [
        "isolation_unconfirmed",
        "uninstall_pending",
    ], reasons
    assert reasons[0]["detail"] == _iso_detail(), reasons

    idents = await _identities(dsn, "node-iso")
    assert [item["principal"] for item in idents] == [active, inherited], idents
    assert idents[0]["state"] == "active", idents
    assert idents[0]["revoked_at"] is None, idents
    assert idents[1]["state"] == "revoked", idents
    assert idents[1]["isolation_state"] == "pending", idents
    assert idents[1]["revoked_at"] is not None, idents
    assert idents[1]["isolation_confirmed_at"] is None, idents

    cursors = await _cursors(dsn, "node-iso")
    assert [item["boot_id"] for item in cursors] == ["boot-iso-active", "boot-iso-old"], cursors
    assert all(item["closed_at"] is None for item in cursors), cursors

    # 处理中不等于已删除：详情仍可见
    detail = await api.get("/nodes/node-iso", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["id"] == "node-iso", detail.data


async def _scenario_confirmed_isolation_unblocks(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-iso2", status="online")
    active = await _seed_identity(dsn, "node-iso2", "prin-node-iso2-active")
    inherited = await _seed_identity(
        dsn, "node-iso2", "prin-node-iso2-old", state="revoked", isolation_state="pending", role=None
    )
    await _seed_cursor(dsn, "node-iso2", active, "boot-iso2-active")
    await _seed_cursor(dsn, "node-iso2", inherited, "boot-iso2-old")

    accepted = await _delete(api, admin, "node-iso2", _body())
    assert accepted.status == 202, accepted.raw
    operation_id = accepted.data["operation_id"]
    await _mark_executor_ran(dsn, "node-iso2", operation_id)

    db = Database(dsn, name="dfc-test-isoblk-b1", min_size=1, max_size=2)
    await db.open()
    try:
        blocked = await node_service.sweep_delete_intents(db)
    finally:
        await db.close()
    assert blocked == {"scanned": 1, "finalized": 0, "blocked": 1}, blocked
    assert (await _node_row(dsn, "node-iso2"))["deleted_at"] is None

    # 运维登记隔离确认：只能对已撤销身份、证据必填（契约 D-110 / 0036 三列 + CHECK）
    evidence = "NATS ACL 已撤销，执行回执 R-20261129-001"
    confirmed = await _confirm_isolation(api, admin, "node-iso2", inherited, evidence)
    assert confirmed.status == 200, confirmed.raw
    payload = confirmed.data
    assert payload["principal_id"] == inherited, payload
    assert payload["node_id"] == "node-iso2", payload
    assert payload["state"] == "revoked", payload
    assert payload["isolation_state"] == "confirmed", payload
    assert payload["replayed"] is False, payload
    assert payload["evidence"] == evidence, payload
    assert payload["confirmed_by"] == support.ADMIN_ACCOUNT, payload
    assert int(payload["revision"]) == 2, payload

    db = Database(dsn, name="dfc-test-isoblk-b2", min_size=1, max_size=2)
    await db.open()
    try:
        assert await identity_service.isolation_block_reason(db, "node-iso2") is None
        done = await node_service.sweep_delete_intents(db)
    finally:
        await db.close()
    assert done == {"scanned": 1, "finalized": 1, "blocked": 0}, done

    final = await _node_row(dsn, "node-iso2")
    assert final["deleted_at"] is not None, final
    assert final["deleted_by"], final
    assert final["status"] == "lost", final
    assert final["scheduling_disabled"] is True, final
    assert final["delete_operation_id"] == operation_id, final
    assert final["identity_set_revision"] == 2, final

    idents = await _identities(dsn, "node-iso2")
    assert [item["principal"] for item in idents] == [active, inherited], idents
    # 收尾把「当时仍 active」的身份撤销（不是请求阶段做的）
    assert idents[0]["state"] == "revoked", idents
    assert idents[0]["revoked_at"] is not None, idents
    assert idents[1]["state"] == "revoked", idents
    assert idents[1]["isolation_state"] == "confirmed", idents
    assert idents[1]["isolation_confirmed_at"] is not None, idents

    cursors = await _cursors(dsn, "node-iso2")
    assert len(cursors) == 2, cursors
    assert all(item["closed_at"] is not None for item in cursors), cursors

    operations = await _operations(dsn, "node-iso2")
    assert len(operations) == 1, operations
    assert operations[0]["state"] == "succeeded", operations
    assert operations[0]["finished_at"] is not None, operations
    assert operations[0]["blocked_reasons"] == [], operations

    detail = await api.get("/nodes/node-iso2", token=admin)
    assert detail.status == 404 and detail.err == "node.not_found", detail.raw
    listing = await api.get("/nodes", token=admin)
    assert "node-iso2" not in {item["id"] for item in listing.data["items"]}, listing.data


async def _scenario_block_is_scoped_to_its_node(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # A：历史遗留未确认隔离身份 → 被挡
    await _seed_node(dsn, "node-iso3a", status="online")
    await _seed_identity(dsn, "node-iso3a", "prin-node-iso3a-active")
    await _seed_identity(
        dsn, "node-iso3a", "prin-node-iso3a-old", state="revoked", isolation_state="unknown", role=None
    )
    await _seed_cursor(dsn, "node-iso3a", "prin-node-iso3a-active", "boot-iso3a")
    # B：只有活跃身份 → 不该被拦，同轮照常收尾
    await _seed_node(dsn, "node-iso3b", status="online")
    await _seed_identity(dsn, "node-iso3b", "prin-node-iso3b-active")
    await _seed_cursor(dsn, "node-iso3b", "prin-node-iso3b-active", "boot-iso3b")

    accepted_a = await _delete(api, admin, "node-iso3a", _body())
    assert accepted_a.status == 202, accepted_a.raw
    accepted_b = await _delete(api, admin, "node-iso3b", _body())
    assert accepted_b.status == 202, accepted_b.raw
    await _mark_executor_ran(dsn, "node-iso3b", accepted_b.data["operation_id"])

    db = Database(dsn, name="dfc-test-isoblk-c", min_size=1, max_size=2)
    await db.open()
    try:
        swept = await node_service.sweep_delete_intents(db)
    finally:
        await db.close()
    assert swept == {"scanned": 2, "finalized": 1, "blocked": 1}, swept

    blocked_row = await _node_row(dsn, "node-iso3a")
    assert blocked_row["deleted_at"] is None, blocked_row
    assert blocked_row["status"] == "online", blocked_row
    blocked_ops = await _operations(dsn, "node-iso3a")
    assert len(blocked_ops) == 1, blocked_ops
    assert blocked_ops[0]["state"] == "awaiting_report", blocked_ops
    assert [item["code"] for item in blocked_ops[0]["blocked_reasons"]] == [
        "isolation_unconfirmed",
        "uninstall_pending",
    ], blocked_ops
    assert (
        await _cursors(dsn, "node-iso3a")
    )[0]["closed_at"] is None
    assert (await api.get("/nodes/node-iso3a", token=admin)).status == 200

    done_row = await _node_row(dsn, "node-iso3b")
    assert done_row["deleted_at"] is not None, done_row
    assert done_row["status"] == "lost", done_row
    done_ops = await _operations(dsn, "node-iso3b")
    assert len(done_ops) == 1, done_ops
    assert done_ops[0]["state"] == "succeeded", done_ops
    assert done_ops[0]["blocked_reasons"] == [], done_ops
    done_idents = await _identities(dsn, "node-iso3b")
    assert done_idents[0]["state"] == "revoked", done_idents
    assert (await _cursors(dsn, "node-iso3b"))[0]["closed_at"] is not None
    assert (await api.get("/nodes/node-iso3b", token=admin)).status == 404


async def _scenario_confirm_rejects_active_identity(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-iso4", status="online")
    active = await _seed_identity(dsn, "node-iso4", "prin-node-iso4-active")

    rejected = await _confirm_isolation(api, admin, "node-iso4", active, "试图给活跃身份登记隔离")
    assert rejected.status == 400, rejected.raw
    assert rejected.err == "common.bad_param", rejected.raw
    assert "身份尚未撤销" in (rejected.message or ""), rejected.raw
    row = await _fetch_one(
        dsn,
        "SELECT isolation_state, isolation_confirmed_at FROM dfc_node_identity"
        " WHERE principal = %s",
        (active,),
    )
    assert row is not None and row["isolation_state"] == "pending", row
    assert row["isolation_confirmed_at"] is None, row

    # 活跃身份从未被当作占用：删除请求照常受理，收尾也照常完成
    accepted = await _delete(api, admin, "node-iso4", _body())
    assert accepted.status == 202, accepted.raw
    await _mark_executor_ran(dsn, "node-iso4", accepted.data["operation_id"])
    db = Database(dsn, name="dfc-test-isoblk-d", min_size=1, max_size=2)
    await db.open()
    try:
        swept = await node_service.sweep_delete_intents(db)
    finally:
        await db.close()
    assert swept == {"scanned": 1, "finalized": 1, "blocked": 0}, swept
    final = await _node_row(dsn, "node-iso4")
    assert final["deleted_at"] is not None, final
    assert final["status"] == "lost", final


def test_sweep_is_blocked_by_unconfirmed_isolation(api_db) -> None:
    _run(api_db, _scenario_blocked_by_unconfirmed_isolation)


def test_confirmed_isolation_unblocks_sweep(api_db) -> None:
    _run(api_db, _scenario_confirmed_isolation_unblocks)


def test_isolation_block_is_scoped_to_its_node(api_db) -> None:
    _run(api_db, _scenario_block_is_scoped_to_its_node)


def test_confirm_isolation_rejects_active_identity(api_db) -> None:
    _run(api_db, _scenario_confirm_rejects_active_identity)