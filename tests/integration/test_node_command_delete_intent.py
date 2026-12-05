"""节点受控命令与「删除意图（下线）」交界处的服务层测试（契约 §9.13.1 :1291-1292、:193）。

删除流程（`dfc/services/node/node.py:980 delete_node` / `:1119 sweep_delete_intents`）走的是
「只停用调度、不建 drain」的路线（`docs/design/数织云DFC架构设计.md:1540`）：请求阶段把
`scheduling_disabled` 置真、把唯一
`uninstall` 意图挂到 `dfc_node.delete_operation_id`，收尾才写墓碑。于是 `dfc_node` 会处于
「`scheduling_disabled=TRUE` 但查不到 `kind=drain` 操作」的状态，而
`dfc/services/node/command.py:_ensure_drain` 原本只在那种状态下报 409
「已停用调度，但查不到进行中的排空操作」——把用户导向一个不存在的排空操作去核对。

本文件锁定三件事：

1. 有进行中的删除意图（`delete_operation_id` 非空、`deleted_at` 为空）时，影响类受控命令
   必须在**写入任何命令行/排空操作之前**被拒，错误码 409 `node.operation_conflict`，
   文案点名删除意图的操作号与「下线」（契约 :1292「不同键遇已有删除意图返回 409
   node.operation_conflict」）。
2. 「仅 `scheduling_disabled`、无删除意图」这条既有分支**不变**：仍是 409
   `node.control_conflict` 与原文案（回归锁定，防止顺带改掉别人的拒因）。
3. 删除收尾完成（`deleted_at` 非空）之后，同一节点的受控命令按既有「节点已删除」口径
   处理——由 `load_alive_node` 先行拦下，是 404 `node.not_found`，不是新的错误码。

受理端点 `/api/v1/nodes/{id}/commands` 已按设计下线（`docs/design/接口契约.md` 2016 行版
全文零命中，差异见 D-251），但 `dfc_node_command` 台账与 `_ensure_drain` 的排空逻辑都保留
（`docs/design/数织云DFC架构设计.md:3957`），所以本文件改为直调
`command_service.create_command(...)`——**端点没了，这三条拒因约束仍然要守**。
"""

from __future__ import annotations

import json
import uuid
import zlib

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.node import command as command_service
from dfc.services.node import node as node_service
from dfc.store.pg import Database

# `dfc/services/node/command.py:_ensure_drain` 里「仅停用调度、无删除意图」的原文案。
# 本文件把它当作回归锁定项：删除意图的分支必须排在它前面，且不能改掉它的措辞。
MISSING_DRAIN_TEXT = "已停用调度，但查不到进行中的排空操作"


def _run(api_db, scenario) -> None:
    async def _main():
        await scenario(api_db)

    support.run(_main)


async def _fetch_one(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-del-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-del-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-del-seed", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _sweep(dsn) -> dict[str, int]:
    """跑一轮删除意图收尾扫描（与 `dfc/app.py` 的 10s 扫描同一入口）。"""
    db = Database(dsn, name="dfc-test-cmd-del-sweep", min_size=1, max_size=2)
    await db.open()
    try:
        return await node_service.sweep_delete_intents(db)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    """由节点 ID 派生一个稳定 IP：内置 hash() 带进程盐，会撞 `uq_node_ip`。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.72.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(dsn, node_id: str, *, control_revision: int = 1) -> None:
    """种一个干净的在册 Linux 节点（无占用、无排空、无删除意图）。

    0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本文件不触发解密，
    占位形似即可。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " control_revision, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', 1, 0, %s, %s, %s, %s, 'linux', 'amd64',"
        " '/opt/dfc/nats', %s, 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            "1.0.0",
            timeutil.now(),
            timeutil.now(),
            timeutil.now(),
            control_revision,
        ),
    )


async def _seed_delete_intent(dsn, node_id: str, *, state: str = "awaiting_report") -> str:
    """把节点置成「删除意图进行中」：唯一 uninstall 意图 + 停用调度（不写墓碑）。

    这就是 `DELETE /api/v1/nodes/{id}` 请求阶段（`operations._create_delete_intent_in`）
    留下的现场：`scheduling_disabled=TRUE`、`delete_operation_id` 指向同节点唯一的
    `uninstall` 操作（`awaiting_report`，未写 `finished_at`），`deleted_at` 仍为空。
    """
    author = await _fetch_one(dsn, "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1")
    assert author is not None, "删除意图必须记真实操作者：先登录建出管理员账号"
    intent = str(uuid.uuid4())
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
        " created_at, expected_control_revision, host_identity)"
        " VALUES (%s, %s, 'uninstall', %s, %s, 1, now(), 1, %s::jsonb)",
        (
            intent,
            node_id,
            state,
            author["id"],
            json.dumps({"node_id": node_id, "verified": False}),
        ),
    )
    await _execute(
        dsn,
        "UPDATE dfc_node SET scheduling_disabled = TRUE, delete_operation_id = %s WHERE id = %s",
        (intent, node_id),
    )
    return intent


async def _super_user_id(dsn) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1")
    assert row is not None, "引导超管未创建"
    return str(row["id"])


def _super_user(user_id: str) -> dict:
    return {
        "id": user_id,
        "account": support.ADMIN_ACCOUNT,
        "name": "超级管理员",
        "role": "super",
    }


def _key() -> str:
    return str(uuid.uuid4())


def _cid() -> str:
    return str(uuid.uuid4())


def _body(cid: str, command: str, *, impact: str = "read_only", expected: int = 1) -> dict:
    return {
        "command_id": cid,
        "expected_control_revision": expected,
        "command": command,
        "impact": impact,
    }


async def _submit(dsn, user, node_id: str, body: dict):
    """直调受理入口：成功返回 `(status, data)`，失败抛 `ApiError`。"""
    db = Database(dsn, name=f"dfc-test-cmd-del-submit-{uuid.uuid4().hex[:8]}", min_size=1,
                  max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await command_service.create_command(
                conn, user, node_id, body, ip="10.72.9.9", idempotency_key=_key()
            )
    finally:
        await db.close()


def test_command_rejected_with_delete_intent_reason(api_db):
    """有进行中的删除意图 → 409 `node.operation_conflict`，且不落命令行、不建排空。"""

    async def scenario(dsn):
        node_id = "node-cmd-del-1a"
        await _seed_node(dsn, node_id)
        user = _super_user(await _super_user_id(dsn))
        intent = await _seed_delete_intent(dsn, node_id)

        cid = _cid()
        # 影响类命令才会走 `_ensure_drain`（`impact in AFFECTING_IMPACTS`）。
        try:
            await _submit(
                dsn, user, node_id, _body(cid, "pkill -f dfc-worker", impact="may_affect_tasks")
            )
        except ApiError as error:
            rejected = error
        else:  # pragma: no cover - 走不到这里
            raise AssertionError("删除意图进行中不应受理影响类命令")

        assert rejected.err == "node.operation_conflict", rejected.message
        message = rejected.message
        # 文案必须点名「下线」与这次删除意图的操作号，用户才知道去看哪条操作。
        assert "下线" in message, message
        assert intent in message, message
        # 不能被导向一个不存在的排空操作（那是「仅停用调度」分支的旧文案）。
        assert MISSING_DRAIN_TEXT not in message, message
        # 这条拒绝不是「有占用未结清」，所以不带阻塞项清单（那是 `node.busy` 的形状）。
        data = rejected.data or {}
        assert not data.get("blocked_reasons"), rejected.data

        # 拒在写库之前：没有命令行，也没有新的排空操作（节点上只有那条删除意图）。
        commands = await _fetch_all(
            dsn, "SELECT command_id FROM dfc_node_command WHERE node_id = %s", (node_id,)
        )
        assert commands == [], commands
        operations = await _fetch_all(
            dsn,
            "SELECT id, kind, state FROM dfc_node_operation WHERE node_id = %s ORDER BY created_at",
            (node_id,),
        )
        assert [row["kind"] for row in operations] == ["uninstall"], operations
        assert operations[0]["state"] == "awaiting_report", operations

        # 节点的控制状态没被命令受理那条路改过（停用来自删除意图，不是排空）。
        node = await _fetch_one(
            dsn,
            "SELECT scheduling_disabled, active_drain_operation_id, control_revision,"
            " delete_operation_id, deleted_at FROM dfc_node WHERE id = %s",
            (node_id,),
        )
        assert node["scheduling_disabled"] is True
        assert node["active_drain_operation_id"] is None
        assert int(node["control_revision"]) == 1
        assert str(node["delete_operation_id"]) == intent
        assert node["deleted_at"] is None

    _run(api_db, scenario)


def test_command_reports_missing_drain_without_delete_intent(api_db):
    """仅 `scheduling_disabled`、没有删除意图 → 仍是 409 `node.control_conflict` 与旧原文案。"""

    async def scenario(dsn):
        node_id = "node-cmd-del-2b"
        await _seed_node(dsn, node_id)
        user = _super_user(await _super_user_id(dsn))
        # 人为把调度停掉，但**不**挂删除意图：这是「有人手工停用调度」的现场。
        await _execute(dsn, "UPDATE dfc_node SET scheduling_disabled = TRUE WHERE id = %s", (node_id,))

        try:
            await _submit(
                dsn, user, node_id, _body(_cid(), "pkill -f dfc-worker", impact="may_affect_tasks")
            )
        except ApiError as error:
            rejected = error
        else:  # pragma: no cover - 走不到这里
            raise AssertionError("停用调度且无排空时不应受理影响类命令")

        assert rejected.err == "node.control_conflict", rejected.message
        message = rejected.message
        assert MISSING_DRAIN_TEXT in message, message
        # 没有删除意图时不能误报成下线（否则用户会去找一条不存在的删除意图）。
        assert "删除意图" not in message, message

        commands = await _fetch_all(
            dsn, "SELECT command_id FROM dfc_node_command WHERE node_id = %s", (node_id,)
        )
        assert commands == [], commands
        operations = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", (node_id,)
        )
        assert operations == [], operations

    _run(api_db, scenario)


def test_command_after_delete_sweep_is_not_found(api_db):
    """删除收尾写完墓碑后，同一节点上的受控命令按既有「节点已删除」口径 404。"""

    async def scenario(dsn):
        node_id = "node-cmd-del-3c"
        await _seed_node(dsn, node_id)
        user = _super_user(await _super_user_id(dsn))
        intent = await _seed_delete_intent(dsn, node_id)

        # 先确认这个现场仍按上一条用例的口径被拒（意图进行中）。
        try:
            await _submit(
                dsn, user, node_id, _body(_cid(), "pkill -f dfc-worker", impact="may_affect_tasks")
            )
        except ApiError as error:
            during = error
        else:  # pragma: no cover - 走不到这里
            raise AssertionError("删除意图进行中不应受理影响类命令")
        assert during.err == "node.operation_conflict", during.message

        # task-218 起删除收尾要求执行器证据（last_received_at 或事件行）；先补上再扫，
        # 否则 sweep 会如实卡在 blocked_reasons=["uninstall_pending"]。
        await _execute(
            dsn,
            "UPDATE dfc_node_operation SET state = 'succeeded', finished_at = now(),"
            " last_received_at = now(), revision = revision + 1 WHERE id = %s",
            (intent,),
        )

        # 后台收尾：同节点锁下复核无占用 → 撤销身份 + 写墓碑 + 意图置成功。
        swept = await _sweep(dsn)
        assert swept.get("finalized") == 1, swept
        node = await _fetch_one(
            dsn,
            "SELECT deleted_at, deleted_by, status, delete_operation_id, scheduling_disabled"
            " FROM dfc_node WHERE id = %s",
            (node_id,),
        )
        assert node["deleted_at"] is not None, node
        assert node["deleted_by"], node
        assert node["status"] == "lost", node
        assert node["scheduling_disabled"] is True, node
        assert str(node["delete_operation_id"]) == intent, node
        operation = await _fetch_one(
            dsn,
            "SELECT state, finished_at FROM dfc_node_operation WHERE node_id = %s AND id = %s",
            (node_id, intent),
        )
        assert operation["state"] == "succeeded", operation
        assert operation["finished_at"] is not None, operation

        # 收尾之后同一个节点再提交受控命令：`load_alive_node` 先行拦下 → 404 节点不存在。
        try:
            await _submit(
                dsn, user, node_id, _body(_cid(), "pkill -f dfc-worker", impact="may_affect_tasks")
            )
        except ApiError as error:
            gone = error
        else:  # pragma: no cover - 走不到这里
            raise AssertionError("墓碑节点不应受理受控命令")
        assert gone.err == "node.not_found", gone.message

        commands = await _fetch_all(
            dsn, "SELECT command_id FROM dfc_node_command WHERE node_id = %s", (node_id,)
        )
        assert commands == [], commands

    _run(api_db, scenario)
