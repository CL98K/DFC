"""节点删除改口径的集成测试：请求只建意图、后台原子收尾（契约 §9.13.1）。

设计依据（逐条对应本文件断言）：

* `docs/design/接口契约.md:1291` —— DELETE 先在同节点行锁内核对控制修订，确认无运行
  STEP / 无活动预留 / 无受保护引用；**任一存在就 409 且不建删除意图、不改既有控制状态**。
* `docs/design/接口契约.md:1292` —— 条件满足后同事务持久禁用新调度、关联唯一
  `kind=uninstall` 删除意图、递增 `control_revision`，返回 202 处理中。
* `docs/design/数织云DFC架构设计.md:1540` —— 「后台在同节点锁下复核全部服务退出、无新增占用
  及 NATS 独立授权撤销/连接隔离，再原子撤销节点身份、写删除标记和成功结果；**处理中或仅
  进度成功均不等于已删除**」。
* `docs/design/部署与运维.md:68`、`docs/design/测试与验收.md:259` —— 忙时 409「不建立删除
  意图、不改变既有控制状态」，满足条件后才同事务持久禁调度。

三件事分开测：①请求只建意图（墓碑为空、详情仍可见）；②忙时 409 且什么都没建；③收尾在同
节点锁下复核，占用没清就保持意图、占用清掉才原子撤销身份并写墓碑。
"""

from __future__ import annotations

import uuid
import zlib

import support

from dfc.common import timeutil
from dfc.services.node import node as node_service
from dfc.store.pg import Database


def _run(api_db, scenario) -> None:
    async def _main():
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-delintent-seed", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-delintent-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-delintent-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    """由节点 ID 派生稳定 IP：内置 hash() 带进程盐，会撞 `uq_node_ip`。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.61.{(digest >> 8) % 20}.{digest % 250 + 1}"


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


async def _seed_identity(dsn, node_id: str, principal: str) -> None:
    """种一条 active 节点身份 + 角色绑定（0028 的 Bearer 结构：只存 hash）。

    删除口径里「身份仍是 active」**不是**阻塞项（设计 :1540 要求后台自己撤销），所以这里
    故意先种身份，用来证明请求阶段照样受理、收尾阶段才把它撤销。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
        " state, created_by, created_at, issuance_method, issuance_path,"
        " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
        " VALUES (%s, %s, %s, %s::jsonb, 'active',"
        " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s::jsonb)",
        (
            principal,
            node_id,
            f"sha256:{principal}-{uuid.uuid4().hex}",
            '["worker"]',
            f"/nodes/{node_id}/identities",
            str(uuid.uuid4()),
            uuid.uuid4().hex + uuid.uuid4().hex,
            '{"seeded": true}',
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity_binding (node_id, role, principal, revision)"
        " VALUES (%s, 'worker', %s, 1)",
        (node_id, principal),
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


async def _scenario_request_only_registers_intent(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-intent", status="online")
    await _seed_identity(dsn, "node-intent", "prin-node-intent")

    accepted = await _delete(api, admin, "node-intent", _body())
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
    assert data["node_id"] == "node-intent", data
    # 契约 :1292 要求「递增 control_revision」，回执带的是递增后的新修订
    assert data["control_revision"] == 2, data
    assert data["state"] in ("awaiting_report", "running", "unknown"), data

    # ① 请求阶段只建意图：节点列被持久禁用并挂上唯一 uninstall，但墓碑为空
    row = await _node_row(dsn, "node-intent")
    assert row["delete_operation_id"] == data["operation_id"], row
    assert row["scheduling_disabled"] is True, row
    assert row["control_revision"] == 2, row
    assert row["deleted_at"] is None, row
    assert row["deleted_by"] is None, row
    assert row["status"] == "online", row
    # 「身份仍是 active」不再是拒绝条件，也**不在请求阶段**撤销
    ident = await _fetch_one(
        dsn,
        "SELECT state FROM dfc_node_identity WHERE node_id = %s",
        ("node-intent",),
    )
    assert ident is not None and ident["state"] == "active", ident

    operations = await _operations(dsn, "node-intent")
    assert len(operations) == 1, operations
    assert operations[0]["id"] == data["operation_id"], operations
    assert operations[0]["kind"] == "uninstall", operations
    assert operations[0]["state"] == "awaiting_report", operations
    assert operations[0]["finished_at"] is None, operations
    assert operations[0]["created_by"], operations

    # ② 处理中不等于已删除：详情 200、清单仍在（设计 :1540 末段）
    detail = await api.get("/nodes/node-intent", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["id"] == "node-intent", detail.data
    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    assert "node-intent" in {item["id"] for item in listing.data["items"]}, listing.data


async def _scenario_busy_request_creates_nothing(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # `running` 是节点行上的在跑采样计数，与 step 表同源取大值（`delete_request_blockers`）
    await _seed_node(dsn, "node-busy", status="online", running=2)

    rejected = await _delete(api, admin, "node-busy", _body())
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "node.busy", rejected.raw
    reasons = rejected.data.get("blocked_reasons")
    assert isinstance(reasons, list) and reasons, rejected.data
    assert reasons[0]["code"] == "unfinished_step", reasons
    assert "2 个 step" in reasons[0]["detail"], reasons

    # 部署与运维 :68：忙时不建删除意图、不改既有控制状态
    row = await _node_row(dsn, "node-busy")
    assert row["delete_operation_id"] is None, row
    assert row["scheduling_disabled"] is False, row
    assert row["control_revision"] == 1, row
    assert row["deleted_at"] is None, row
    assert await _operations(dsn, "node-busy") == []


async def _scenario_sweep_finalizes_after_clear(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-sweep", status="online")
    await _seed_identity(dsn, "node-sweep", "prin-node-sweep")

    accepted = await _delete(api, admin, "node-sweep", _body())
    assert accepted.status == 202, accepted.raw
    operation_id = accepted.data["operation_id"]

    db = Database(dsn, name="dfc-test-node-sweep", min_size=1, max_size=2)
    await db.open()
    try:
        # ① 意图登记之后又起了执行：收尾必须只复核、不写墓碑，把阻塞项写回意图行
        await _execute(dsn, "UPDATE dfc_node SET running = 2 WHERE id = %s", ("node-sweep",))
        blocked = await node_service.sweep_delete_intents(db)
        assert blocked["finalized"] == 0, blocked
        assert blocked["blocked"] >= 1, blocked

        mid = await _node_row(dsn, "node-sweep")
        assert mid["deleted_at"] is None, mid
        assert mid["delete_operation_id"] == operation_id, mid
        operations = await _operations(dsn, "node-sweep")
        assert len(operations) == 1, operations
        assert operations[0]["state"] == "awaiting_report", operations
        codes = [item["code"] for item in operations[0]["blocked_reasons"]]
        assert "unfinished_step" in codes, operations
        # 意图还停在等待执行器：收尾也不许自己宣布成功（执行器没跑过这一步）
        assert "uninstall_pending" in codes, operations
        ident = await _fetch_one(
            dsn, "SELECT state FROM dfc_node_identity WHERE node_id = %s", ("node-sweep",)
        )
        assert ident["state"] == "active", ident
        # 处理中仍然可见
        assert (await api.get("/nodes/node-sweep", token=admin)).status == 200
    finally:
        await db.close()

    # ② 占用清掉之后，同一轮收尾要原子撤销身份并写墓碑
    await _execute(dsn, "UPDATE dfc_node SET running = 0 WHERE id = %s", ("node-sweep",))
    # 收尾门槛是「意图由固定执行器跑成 succeeded 且留下执行痕迹」，不是「阻塞清单为空」。
    # 因此先把意图摆成执行器报告过成功的样子（真机上由 `claim_next_operation` + 进度事件写），
    # 否则这一轮 sweep 只会写 `uninstall_pending` 而不收尾。
    await _execute(
        dsn,
        "UPDATE dfc_node_operation SET state = 'succeeded', finished_at = %s,"
        " last_received_at = %s WHERE node_id = %s AND id = %s",
        (timeutil.now(), timeutil.now(), "node-sweep", operation_id),
    )
    db = Database(dsn, name="dfc-test-node-sweep2", min_size=1, max_size=2)
    await db.open()
    try:
        done = await node_service.sweep_delete_intents(db)
        assert done["finalized"] == 1, done
        assert done["blocked"] == 0, done
    finally:
        await db.close()

    final = await _node_row(dsn, "node-sweep")
    assert final["deleted_at"] is not None, final
    assert final["status"] == "lost", final
    assert final["scheduling_disabled"] is True, final
    # 后台扫描没有登录账号：`deleted_by` 用意图行的 created_by 兜底（`ck_node_tombstone_actor`）
    assert final["deleted_by"], final
    assert final["delete_operation_id"] == operation_id, final
    assert final["identity_set_revision"] == 2, final

    ident = await _fetch_one(
        dsn,
        "SELECT state, revoked_at FROM dfc_node_identity WHERE node_id = %s",
        ("node-sweep",),
    )
    assert ident["state"] == "revoked", ident
    assert ident["revoked_at"] is not None, ident

    operations = await _operations(dsn, "node-sweep")
    assert len(operations) == 1, operations
    assert operations[0]["state"] == "succeeded", operations
    assert operations[0]["finished_at"] is not None, operations
    assert operations[0]["blocked_reasons"] == [], operations

    # 已删除节点不再可见（设计 :1540「写删除标记」之后才收起）
    detail = await api.get("/nodes/node-sweep", token=admin)
    assert detail.status == 404 and detail.err == "node.not_found", detail.raw
    listing = await api.get("/nodes", token=admin)
    assert "node-sweep" not in {item["id"] for item in listing.data["items"]}, listing.data


def test_delete_request_registers_intent_only(api_db) -> None:
    _run(api_db, _scenario_request_only_registers_intent)


def test_delete_request_is_rejected_when_busy(api_db) -> None:
    _run(api_db, _scenario_busy_request_creates_nothing)


def test_sweep_finalizes_only_after_occupancy_clears(api_db) -> None:
    _run(api_db, _scenario_sweep_finalizes_after_clear)
