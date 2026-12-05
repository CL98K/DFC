"""节点受控命令台账的服务层集成测试（HTTP 端点已按设计下线，保留服务层约束断言）。

## 为什么这个文件不再打 HTTP

`/api/v1/nodes/{id}/commands` 与 `/api/v1/nodes/{id}/commands/{command_id}` 两个端点已按
`docs/design/接口契约.md`（2016 行版）下线：全文 `commands` / `command_id` /「节点命令」
零命中，路由总表 `:554-558` / `:682-707` 与 §9.13.1 只剩 operations / terminal-sessions /
uploads / identities / bus / processes / logs / quota / bootstrap / credentials。差异登记
见 `docs/impl/文档与实现差异.md` 的 D-251。

但**表和数据不删**：`dfc_node_command` 是历史 one-shot 命令台账
（`docs/design/数织云DFC架构设计.md:3957`「本设计不删除它」），`dfc/services/node/command.py`
的排空（`_ensure_drain`）与台账机读约束也全部保留。端点没了的只是「怎么触发」，约束本身
仍然要守住，所以本文件改为**直调服务层**：

* 受理：`command_service.create_command(conn, user, node_id, payload, ip=…, idempotency_key=…)`
  的 202 回执形状、幂等重放与异内容冲突、影响类命令先建并关联排空、受理审计同一事务内落下
  完整命令正文（`target_kind=node_command`、`target_id=command_id`）。
* 查询：`list_commands(db, user, node_id, handler)` / `get_command(db, user, node_id, cid)`
  只返回台账字段，**任何查询都不回显命令正文**；查询不触发执行、不重试、不解密。
* 终态：`accepted → running → succeeded|failed|unknown` 的 CAS 单调推进，终态回写与完成
  审计同一事务，完成审计只存退出状态、安全错误码与 ≤4096 字节的脱敏预览。

## 随端点下线一并消失的 HTTP 专属断言（记录在此，不再验证）

1. 缺 `Idempotency-Key` 请求头 → 400 `common.bad_param`（幂等键提取属于 handler 层；
   服务层的等价约束是「`idempotency_key` 为 None 时不做幂等去重」，见
   `test_idempotent_replay_and_same_id_conflict`）。
2. 回执 `data["message"]`（架构 §7.3.1 要求的「命令正文进审计、不脱敏」提示语
   `ACCEPTED_MESSAGE`）随 handler 一起删除；服务层 `_acceptance()` 本来就不带 `message`。
3. 信封 `message == "ok"` / `code == 0`（`docs/design/接口契约.md` §2.1 统一信封，属于
   handler 渲染层，另有 `tests/integration/test_envelope_message.py` 覆盖其它族）。
4. 查询/提交的 HTTP 权限矩阵（普通用户 403 的两条路径、审计员 GET 200 但 POST 403）：
   服务层的等价断言改为直接验 `assert_ops_read` 与 `scope.assert_super` 的拒绝
   （见 `test_query_permissions`）。
5. `raw` 响应文本里不含命令正文：改为断言台账列与 DTO 都不带正文
   （`_COMMAND_COLUMNS` 故意不含 `command_text`，见 `test_accept_read_only_command_is_audited_in_full`）。
"""

from __future__ import annotations

import itertools
import json
import uuid
import zlib
from datetime import timedelta

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.node import command as command_service
from dfc.store.pg import Database

DETAIL_KEYS = {
    "command_id",
    "node_id",
    "state",
    "revision",
    "created_at",
    "updated_at",
    "started_at",
    "finished_at",
    "drain_operation_id",
}
# 服务层回执是闭集：`drain_operation_id` 只有影响类命令才带。
ACCEPTANCE_KEYS = {"command_id", "node_id", "state", "revision", "created_at"}
LIST_ITEM_KEYS = DETAIL_KEYS | {"impact"}

_NAMES = itertools.count()


class _Query:
    """`list_commands` 需要的全部 handler 能力：只读查询参数。"""

    def __init__(self, **values: object) -> None:
        self._values = values

    def get_query_argument(self, name: str, default: object = None) -> object:
        return self._values.get(name, default)

    @classmethod
    def none(cls) -> "_Query":
        return cls()


async def _fetch_one(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn, sql, params=()):
    db = Database(dsn, name="dfc-test-cmd-seed", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _call(dsn, fn):
    """在一个真实事务里跑一次服务层调用（`fn(conn, db)`），返回它的结果。"""
    db = Database(dsn, name=f"dfc-test-cmd-call{next(_NAMES)}", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await fn(conn, db)
    finally:
        await db.close()


async def _reject(dsn, fn) -> ApiError:
    """断言这次服务层调用被业务错误拒掉，并返回那个错误（用于核对 `.err` 与文案）。"""
    db = Database(dsn, name=f"dfc-test-cmd-rej{next(_NAMES)}", min_size=1, max_size=2)
    await db.open()
    try:
        with pytest.raises(ApiError) as info:
            async with db.transaction() as conn:
                await fn(conn, db)
        return info.value
    finally:
        await db.close()


async def _create(dsn, user, node_id, body, *, key=None, ip="10.9.9.9"):
    """直调受理入口，返回 `(status, data)`。"""

    async def call(conn, db):
        return await command_service.create_command(
            conn, user, node_id, body, ip=ip, idempotency_key=key
        )

    return await _call(dsn, call)


async def _reject_create(dsn, user, node_id, body, *, key=None) -> ApiError:
    async def call(conn, db):
        await command_service.create_command(
            conn, user, node_id, body, ip="10.9.9.9", idempotency_key=key
        )

    return await _reject(dsn, call)


async def _list(dsn, user, node_id, query: _Query):
    async def call(conn, db):
        return await command_service.list_commands(db, user, node_id, query)

    return await _call(dsn, call)


async def _reject_list(dsn, user, node_id, query: _Query = None) -> ApiError:
    query = query or _Query.none()

    async def call(conn, db):
        await command_service.list_commands(db, user, node_id, query)

    return await _reject(dsn, call)


async def _detail(dsn, user, node_id, command_id):
    async def call(conn, db):
        return await command_service.get_command(db, user, node_id, command_id)

    return await _call(dsn, call)


async def _reject_detail(dsn, user, node_id, command_id) -> ApiError:
    async def call(conn, db):
        await command_service.get_command(db, user, node_id, command_id)

    return await _reject(dsn, call)


def _seeded_ip(node_id: str) -> str:
    """由节点 ID 派生一个稳定 IP：内置 hash() 带进程盐，会撞 `uq_node_ip`。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.9.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(dsn, node_id: str, *, os_name: str | None = "linux", arch: str = "amd64",
                     status: str = "online", deleted: bool = False) -> None:
    await _execute(
        dsn,
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点 {node_id}", _seeded_ip(node_id), status, "1.0.0",
         timeutil.now(), timeutil.now(), timeutil.now(), os_name, arch),
    )
    if deleted:
        # 0073 的墓碑约束（`docs/design/数织云DFC架构设计.md:3796-3798`、`:3922`）：
        #   ck_node_tombstone_actor  ⇒ `deleted_at` 与 `deleted_by` 必须成对；
        #   ck_node_tombstone_not_schedulable ⇒ 墓碑行必须停调度、不在线，
        #     且 `delete_operation_id` 指向同节点已有的下线（uninstall）操作；
        #   fk_node_delete_operation ⇒ 那个操作行必须真实存在（复合外键到
        #     `dfc_node_operation(node_id, id)`）。
        # `dfc_node_operation_check` 又要求 state 与 finished_at 同进同退，
        # 所以这里插一条已成功的 uninstall 记录。
        author = await _fetch_one(dsn, "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1")
        assert author is not None, "墓碑行必须引用真实的删除意图与操作者：先登录建出管理员账号"
        intent = str(uuid.uuid4())
        await _execute(
            dsn,
            "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
            " created_at, expected_control_revision, finished_at, host_identity)"
            " VALUES (%s, %s, 'uninstall', 'succeeded', %s, 1, now(), 1, now(), %s::jsonb)",
            (intent, node_id, author["id"], json.dumps({"node_id": node_id, "verified": False})),
        )
        await _execute(
            dsn,
            "UPDATE dfc_node SET status = 'lost', scheduling_disabled = TRUE, deleted_at = %s,"
            " deleted_by = %s, delete_operation_id = %s WHERE id = %s",
            (timeutil.now(), author["id"], intent, node_id),
        )


def _key() -> str:
    return str(uuid.uuid4())


def _cid() -> str:
    return str(uuid.uuid4())


def _body(cid: str, command: str, *, impact: str = "read_only", expected: int = 1,
          timeout_ms: int | None = None) -> dict:
    payload = {
        "command_id": cid,
        "expected_control_revision": expected,
        "command": command,
        "impact": impact,
    }
    if timeout_ms is not None:
        payload["timeout_ms"] = timeout_ms
    return payload


async def _super_user_id(dsn) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1")
    assert row is not None, "引导超管未创建"
    return str(row["id"])


def _super_user(user_id: str) -> dict:
    """直调服务层用的操作者（与 HTTP 侧同一个引导超管）。"""
    return {
        "id": user_id,
        "account": support.ADMIN_ACCOUNT,
        "name": "超级管理员",
        "role": "super",
    }


def _auditor_user(user_id: str) -> dict:
    return {"id": user_id, "account": "cmdauditor", "name": "审计员", "role": "auditor"}


def _ordinary_user() -> dict:
    """既不是 super 也不是 auditor：整节点运维读对这类角色关闭（§9.13.1「查询仅 O」）。"""
    return {"id": "usr_ordinary", "account": "cmduser", "name": "普通用户", "role": "user"}


async def _command_row(dsn, cid: str):
    return await _fetch_one(
        dsn,
        "SELECT command_id, node_id, state, revision, impact, command_text,"
        " command_sha256, timeout_ms, drain_operation_id, created_by,"
        " started_at, finished_at, exit_status, safe_error_code,"
        " octet_length(result_preview) AS preview_bytes, result_preview"
        " FROM dfc_node_command WHERE command_id = %s",
        (cid,),
    )


async def _audit_rows(dsn, cid: str):
    return await _fetch_all(
        dsn,
        "SELECT action, target, result, target_kind, target_id,"
        " before_revision, after_revision, masked_summary, change_summary"
        " FROM dfc_audit WHERE target_id = %s ORDER BY id",
        (cid,),
    )


def test_accept_read_only_command_is_audited_in_full(api_db):
    """受理：202 回执闭集、台账落全、受理审计带完整正文、查询不回显正文。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-1a")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        text = "systemctl status dfc-worker --no-pager"

        status, data = await _create(dsn, user, "node-cmd-1a", _body(cid, text))
        assert status == 202, data
        assert set(data) == ACCEPTANCE_KEYS, data
        assert data["command_id"] == cid
        assert data["node_id"] == "node-cmd-1a"
        assert data["state"] == "accepted"
        assert int(data["revision"]) == 1
        assert data["created_at"]

        row = await _command_row(dsn, cid)
        assert row is not None
        assert row["state"] == "accepted"
        assert int(row["revision"]) == 1
        assert row["impact"] == "read_only"
        assert row["command_text"] == text
        assert len(row["command_sha256"]) == 64
        # 只读命令不建排空，也不关联任何排空操作。
        assert row["drain_operation_id"] is None
        assert row["started_at"] is None and row["finished_at"] is None
        assert str(row["created_by"]) == user["id"]

        audits = await _audit_rows(dsn, cid)
        assert len(audits) == 1, audits
        created = audits[0]
        assert created["action"] == "提交节点命令"
        assert created["target_kind"] == "node_command"
        assert str(created["target_id"]) == cid
        # 命令正文进审计、不脱敏（架构 §7.3.1）：审计 target 里就是原文。
        assert created["target"] == text
        assert int(created["after_revision"]) == 1
        # 摘要位只放结论，不复制正文。
        assert text not in (created["masked_summary"] or "")

        # 查询侧：详情是 9 键闭集，列表是分页信封 + impact，两者都不带正文。
        detail = await _detail(dsn, user, "node-cmd-1a", cid)
        assert set(detail) == DETAIL_KEYS, detail
        assert text not in json.dumps(detail, ensure_ascii=False)

        listed = await _list(dsn, user, "node-cmd-1a", _Query.none())
        assert set(listed) == {"items", "total", "page", "size"}, listed
        assert listed["total"] == 1 and len(listed["items"]) == 1
        assert set(listed["items"][0]) == LIST_ITEM_KEYS, listed["items"][0]
        assert text not in json.dumps(listed, ensure_ascii=False)

    support.run(lambda: scenario(api_db))


def test_idempotent_replay_and_same_id_conflict(api_db):
    """同编号同内容回原回执；同编号异内容 409；同键异内容 409（服务层逐条幂等）。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-2a")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        key = _key()
        body = _body(cid, "uptime")

        first_status, first = await _create(dsn, user, "node-cmd-2a", body, key=key)
        assert first_status == 202, first

        # 同一幂等键、同一内容：原样回放，不再写行、不再写审计。
        replay_status, replay = await _create(dsn, user, "node-cmd-2a", body, key=key)
        assert replay_status == 202, replay
        assert replay == first
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1
        assert len(await _audit_rows(dsn, cid)) == 1

        # 换一个幂等键但内容相同：仍按「同编号同内容」回原回执。
        other_key_status, other_key = await _create(dsn, user, "node-cmd-2a", body, key=_key())
        assert other_key_status == 202, other_key
        assert other_key == first
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1

        # 同一编号换正文：不能悄悄改写别人的命令。
        clash = await _reject_create(dsn, user, "node-cmd-2a", _body(cid, "whoami"))
        assert clash.err == "node.command_conflict", clash.message
        assert (await _command_row(dsn, cid))["command_text"] == "uptime"

        # 同一编号换影响声明也算异内容。
        clash_impact = await _reject_create(
            dsn, user, "node-cmd-2a", _body(cid, "uptime", impact="may_affect_tasks")
        )
        assert clash_impact.err == "node.command_conflict", clash_impact.message

        # 同一个幂等键配不同请求体：服务层的幂等去重按摘要比，同样 409，且不落库。
        # （端点存续期间这一步由 handler 的幂等层以 `idempotency.conflict` 拦下。）
        conflict = await _reject_create(dsn, user, "node-cmd-2a", _body(_cid(), "uptime"), key=key)
        assert conflict.err == "node.command_conflict", conflict.message
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1

    support.run(lambda: scenario(api_db))


def test_idempotency_columns_are_recorded_on_the_row(api_db):
    """D-190：幂等键与请求摘要落在命令行，同键异内容在台账层就 409。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-2b")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        key = _key()
        body = _body(cid, "systemctl is-active dfc-worker")

        status, _ = await _create(dsn, user, "node-cmd-2b", body, key=key)
        assert status == 202

        row = await _fetch_one(
            dsn,
            "SELECT idempotency_key, request_sha256, command_sha256 FROM dfc_node_command"
            " WHERE command_id = %s",
            (cid,),
        )
        assert row["idempotency_key"] == key, row
        assert row["request_sha256"] == idempotency.request_hash(body), row
        assert len(row["command_sha256"]) == 64 and row["command_sha256"] != row["request_sha256"]

        created = (await _audit_rows(dsn, cid))[0]
        change = created["change_summary"] or {}
        assert change["kind"] == "node_command"
        assert change["command"] == "systemctl is-active dfc-worker"
        assert change["command_sha256"] == row["command_sha256"]
        assert change["idempotency_key"] == key
        assert change["impact"] == "read_only"
        assert int(change["command_bytes"]) > 0

        # 同键同内容重放不新增行。
        status, _ = await _create(dsn, user, "node-cmd-2b", body, key=key)
        assert status == 202
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1

        # 同键异摘要（同一编号、正文不同）：服务层在写库之前拒掉。
        clash = await _reject_create(
            dsn, user, "node-cmd-2b", _body(cid, "systemctl is-active nats-server"), key=key
        )
        assert clash.err == "node.command_conflict", clash.message
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1

    support.run(lambda: scenario(api_db))


def test_payload_validation(api_db):
    """受理字段的取值集合：正文、影响声明、超时、命令编号、控制版本号。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-3a")
        user = _super_user(await _super_user_id(dsn))

        async def rejected(payload: dict, *, key=None) -> None:
            error = await _reject_create(dsn, user, "node-cmd-3a", payload, key=key)
            assert error.err == "node.command_invalid", (payload, error.err, error.message)

        # 正文：非空、非纯空白、不含 NUL、≤16384 字节。
        await rejected(_body(_cid(), ""))
        await rejected(_body(_cid(), "   \n\t "))
        await rejected(_body(_cid(), "uptime\x00; rm -rf /"))
        await rejected(_body(_cid(), "x" * (command_service.MAX_COMMAND_BYTES + 1)))
        await rejected(
            {"command_id": _cid(), "expected_control_revision": 1, "command": 123,
             "impact": "read_only"}
        )
        # 16384 字节正好是上限，允许。
        boundary_len = "x" * command_service.MAX_COMMAND_BYTES
        status, _ = await _create(dsn, user, "node-cmd-3a", _body(_cid(), boundary_len))
        assert status == 202

        # 影响声明：取值集合固定，缺省和未知值都拒。
        await rejected(_body(_cid(), "uptime", impact="destructive"))
        await rejected(
            {"command_id": _cid(), "expected_control_revision": 1, "command": "uptime"}
        )

        # 超时：默认 60s、上限 60s、下限 1s。
        await rejected(_body(_cid(), "uptime", timeout_ms=0))
        await rejected(_body(_cid(), "uptime", timeout_ms=60001))
        await rejected(_body(_cid(), "uptime", timeout_ms="abc"))
        await rejected(_body(_cid(), "uptime", timeout_ms=True))
        status, _ = await _create(dsn, user, "node-cmd-3a", _body(_cid(), "uptime", timeout_ms=1000))
        assert status == 202
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 2

        # 命令编号必须是 UUID（契约里的 command_id 由调用方给定，取不合法就拒）。
        await rejected(_body("not-a-uuid", "uptime"))

        # 控制版本号必填，且必须是 ≥1 的整数（bool 不算整数）。
        await rejected({"command_id": _cid(), "command": "uptime", "impact": "read_only"})
        await rejected(_body(_cid(), "uptime", expected=0))
        await rejected(_body(_cid(), "uptime", expected=True))

    support.run(lambda: scenario(api_db))


def test_only_registered_linux_nodes(api_db):
    """只有登记过平台的在册 Linux 节点能收命令；墓碑与不存在的节点都是 404。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-4a", os_name="windows")
        await _seed_node(dsn, "node-cmd-4b", os_name=None)
        await _seed_node(dsn, "node-cmd-4c", os_name="linux", arch="arm64")
        await _seed_node(dsn, "node-cmd-4d", deleted=True)
        user = _super_user(await _super_user_id(dsn))

        windows = await _reject_create(dsn, user, "node-cmd-4a", _body(_cid(), "uptime"))
        assert windows.err == "node.command_invalid", windows.message

        unknown_platform = await _reject_create(dsn, user, "node-cmd-4b", _body(_cid(), "uptime"))
        assert unknown_platform.err == "node.command_invalid", unknown_platform.message
        assert "平台" in unknown_platform.message

        # Linux/arm64 与 Linux/amd64 一样放行：平台判断只看 OS。
        status, data = await _create(dsn, user, "node-cmd-4c", _body(_cid(), "uptime"))
        assert status == 202, data

        ghost = await _reject_create(dsn, user, "node-cmd-ghost", _body(_cid(), "uptime"))
        assert ghost.err == "node.not_found", ghost.message

        tombstone = await _reject_create(dsn, user, "node-cmd-4d", _body(_cid(), "uptime"))
        assert tombstone.err == "node.not_found", tombstone.message

        ghost_list = await _reject_list(dsn, user, "node-cmd-ghost")
        assert ghost_list.err == "node.not_found", ghost_list.message

    support.run(lambda: scenario(api_db))


def test_affecting_command_creates_and_reuses_drain(api_db):
    """影响类命令先建排空并关联；同节点再有影响类命令复用同一排空。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-5a")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()

        status, data = await _create(
            dsn, user, "node-cmd-5a", _body(cid, "pkill -f dfc-worker", impact="may_affect_tasks")
        )
        assert status == 202, data
        assert set(data) == ACCEPTANCE_KEYS | {"drain_operation_id"}, data
        drain_id = str(data["drain_operation_id"])

        drain = await _fetch_one(
            dsn,
            "SELECT id, kind, state FROM dfc_node_operation WHERE id = %s",
            (drain_id,),
        )
        assert drain is not None and drain["kind"] == "drain", drain
        assert drain["state"] == "running", drain

        node = await _fetch_one(
            dsn,
            "SELECT scheduling_disabled, active_drain_operation_id, control_revision"
            " FROM dfc_node WHERE id = %s",
            ("node-cmd-5a",),
        )
        assert node["scheduling_disabled"] is True, node
        assert str(node["active_drain_operation_id"]) == drain_id, node
        assert int(node["control_revision"]) == 2, node

        # 控制版本号已被排空推进：拿旧版本号再提交要被挡下。
        stale = await _reject_create(dsn, user, "node-cmd-5a", _body(_cid(), "uptime"))
        assert stale.err == "node.control_conflict", stale.message

        # 同节点第二条影响类命令复用同一排空，不新建第二个 drain。
        second_cid = _cid()
        status, second = await _create(
            dsn, user, "node-cmd-5a",
            _body(second_cid, "systemctl restart dfc-worker", impact="unknown", expected=2),
        )
        assert status == 202, second
        assert str(second["drain_operation_id"]) == drain_id, second
        drains = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s AND kind = 'drain'",
            ("node-cmd-5a",),
        )
        assert len(drains) == 1, drains

        for command_id in (cid, second_cid):
            row = await _command_row(dsn, command_id)
            assert str(row["drain_operation_id"]) == drain_id, row

        # 受理审计提到这次排空，但不复制会改机的命令正文进摘要。
        created = (await _audit_rows(dsn, cid))[0]
        assert "排空" in (created["masked_summary"] or ""), created["masked_summary"]
        assert "pkill" not in (created["masked_summary"] or "")

    support.run(lambda: scenario(api_db))


def test_query_permissions(api_db):
    """整节点运维读只对超级管理员与审计员开放；提交命令只对超级管理员开放（§9.13.1）。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-6a")
        super_user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        status, _ = await _create(dsn, super_user, "node-cmd-6a", _body(cid, "uptime"))
        assert status == 202

        ordinary = _ordinary_user()
        listed = await _reject_list(dsn, ordinary, "node-cmd-6a")
        assert listed.err == "auth.forbidden", listed.message
        detail = await _reject_detail(dsn, ordinary, "node-cmd-6a", cid)
        assert detail.err == "auth.forbidden", detail.message
        submitted = await _reject_create(dsn, ordinary, "node-cmd-6a", _body(_cid(), "uptime"))
        assert submitted.err == "auth.forbidden", submitted.message

        # 审计员能看台账，但不能提交命令。
        auditor = _auditor_user(super_user["id"])
        auditor_list = await _list(dsn, auditor, "node-cmd-6a", _Query.none())
        assert auditor_list["total"] == 1, auditor_list
        auditor_detail = await _detail(dsn, auditor, "node-cmd-6a", cid)
        assert auditor_detail["command_id"] == cid
        auditor_create = await _reject_create(
            dsn, auditor, "node-cmd-6a", _body(_cid(), "uptime")
        )
        assert auditor_create.err == "auth.forbidden", auditor_create.message

    support.run(lambda: scenario(api_db))


def test_terminal_transition_writes_completion_audit(api_db):
    """accepted→running→succeeded：CAS 推进版本号，终态与完成审计同事务。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-7a")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        text = "journalctl -u dfc-worker -n 20 --no-pager"
        status, _ = await _create(dsn, user, "node-cmd-7a", _body(cid, text))
        assert status == 202

        db = Database(dsn, name="dfc-test-cmd-write", min_size=1, max_size=2)
        await db.open()
        try:
            async with db.transaction() as conn:
                running = await command_service.mark_running(conn, cid, expected_revision=1)
            assert running["state"] == "running"
            assert running["revision"] == 2

            # 版本号已经推进，拿旧版本号再推一次要被挡下（CAS）。
            with pytest.raises(ApiError) as stale:
                async with db.transaction() as conn:
                    await command_service.mark_running(conn, cid, expected_revision=1)
            assert stale.value.err == "node.command_conflict", stale.value.message

            async with db.transaction() as conn:
                finished = await command_service.finish_command(
                    conn,
                    cid,
                    expected_revision=2,
                    state="succeeded",
                    exit_status=0,
                    safe_error_code=None,
                    result_preview="password: hunter2\n" + "y" * 9000,
                    user=user,
                    ip="10.9.9.9",
                )
            assert finished["state"] == "succeeded"
            assert finished["revision"] == 3
        finally:
            await db.close()

        detail = await _detail(dsn, user, "node-cmd-7a", cid)
        assert detail["state"] == "succeeded"
        assert detail["revision"] == 3
        assert detail["started_at"] is not None
        assert detail["finished_at"] is not None
        assert text not in json.dumps(detail, ensure_ascii=False)

        row = await _command_row(dsn, cid)
        assert row["finished_at"] is not None
        assert str(row["exit_status"]) == "0"
        # 预览有界且已脱敏：4096 字节是列约束，秘密不能落库。
        assert row["preview_bytes"] is not None and row["preview_bytes"] <= 4096
        assert "hunter2" not in (row["result_preview"] or "")

        audits = await _audit_rows(dsn, cid)
        assert [audit["action"] for audit in audits] == ["提交节点命令", "节点命令完成"], audits
        completion = audits[1]
        assert completion["target_kind"] == "node_command"
        assert str(completion["target_id"]) == cid
        assert int(completion["before_revision"]) == 2
        assert int(completion["after_revision"]) == 3
        assert "输出预览" in completion["target"], completion["target"]
        assert "hunter2" not in completion["target"]
        assert text not in completion["target"]
        # 完成审计不存完整输出。
        assert len(completion["target"].encode("utf-8")) <= command_service.MAX_PREVIEW_BYTES + 512

        # 终态不重复记录：再次推进与再次结清都被挡下，台账保持不变。
        db = Database(dsn, name="dfc-test-cmd-write2", min_size=1, max_size=2)
        await db.open()
        try:
            for call in (
                lambda conn: command_service.mark_running(conn, cid, expected_revision=3),
                lambda conn: command_service.finish_command(
                    conn, cid, expected_revision=3, state="failed", exit_status=1,
                    safe_error_code="node.command_timeout", result_preview=None, user=user,
                ),
            ):
                with pytest.raises(ApiError) as blocked:
                    async with db.transaction() as conn:
                        await call(conn)
                assert blocked.value.err == "node.command_conflict", blocked.value.message
        finally:
            await db.close()
        after = await _command_row(dsn, cid)
        assert after["state"] == "succeeded"
        assert int(after["revision"]) == 3
        assert len(await _audit_rows(dsn, cid)) == 2

    support.run(lambda: scenario(api_db))


def test_unknown_is_pending_verification_not_failure(api_db):
    """执行结果未知记 unknown（效果待核实≠失败），不自动重试，只等对账。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-8a")
        user = _super_user(await _super_user_id(dsn))
        cid = _cid()
        status, _ = await _create(dsn, user, "node-cmd-8a", _body(cid, "dfc-worker --version"))
        assert status == 202

        db = Database(dsn, name="dfc-test-cmd-unknown", min_size=1, max_size=2)
        await db.open()
        try:
            # accepted 不能直接结清：必须先进 running。
            with pytest.raises(ApiError) as early:
                async with db.transaction() as conn:
                    await command_service.finish_command(
                        conn, cid, expected_revision=1, state="succeeded", exit_status=0,
                        safe_error_code=None, result_preview=None, user=user,
                    )
            assert early.value.err == "node.command_conflict", early.value.message

            async with db.transaction() as conn:
                await command_service.mark_running(conn, cid, expected_revision=1)
            async with db.transaction() as conn:
                unknown = await command_service.finish_command(
                    conn, cid, expected_revision=2, state="unknown", exit_status=None,
                    safe_error_code="node.command_timeout", result_preview=None, user=user,
                )
            assert unknown["state"] == "unknown"
            assert unknown["revision"] == 3
        finally:
            await db.close()

        detail = await _detail(dsn, user, "node-cmd-8a", cid)
        assert detail["state"] == "unknown"
        assert detail["finished_at"] is not None

        row = await _command_row(dsn, cid)
        assert row["safe_error_code"] == "node.command_timeout", row
        assert row["result_preview"] is None, row
        assert len(await _fetch_all(dsn, "SELECT command_id FROM dfc_node_command")) == 1
        assert len(await _audit_rows(dsn, cid)) == 2

    support.run(lambda: scenario(api_db))


def test_list_filters_paging_and_detail_isolation(api_db):
    """列表筛选/分页夹取、详情隔离（跨节点同编号互不可见）。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-cmd-9a")
        await _seed_node(dsn, "node-cmd-9b")
        user = _super_user(await _super_user_id(dsn))

        ids = []
        for word in ("uptime", "whoami", "id"):
            cid = _cid()
            ids.append(cid)
            status, _ = await _create(dsn, user, "node-cmd-9a", _body(cid, f"{word}"))
            assert status == 202
        moving = ids[1]

        async def mark_running():
            db = Database(dsn, name="dfc-test-cmd-list-w", min_size=1, max_size=2)
            await db.open()
            try:
                async with db.transaction() as conn:
                    await command_service.mark_running(conn, moving, expected_revision=1)
            finally:
                await db.close()

        await mark_running()

        running = await _list(dsn, user, "node-cmd-9a", _Query(state="running"))
        assert running["total"] == 1, running
        accepted = await _list(dsn, user, "node-cmd-9a", _Query(state="accepted"))
        assert accepted["total"] == 2, accepted

        bad_state = await _reject_list(dsn, user, "node-cmd-9a", _Query(state="done"))
        assert bad_state.err == "common.bad_param", bad_state.message

        # 时间下界取「明天」：三条命令都是刚刚受理的，落在窗口外。
        tomorrow = timeutil.fmt(timeutil.utcnow() + timedelta(days=1))
        future = await _list(dsn, user, "node-cmd-9a", _Query(**{"from": tomorrow}))
        assert future["total"] == 0, future

        first_page = await _list(dsn, user, "node-cmd-9a", _Query(page="1", size="2"))
        assert (first_page["total"], first_page["page"], first_page["size"]) == (3, 1, 2), first_page
        assert len(first_page["items"]) == 2, first_page
        second_page = await _list(dsn, user, "node-cmd-9a", _Query(page="2", size="2"))
        assert len(second_page["items"]) == 1, second_page

        huge = await _list(dsn, user, "node-cmd-9a", _Query(page="1", size="5000"))
        assert huge["size"] == command_service.MAX_LIST_SIZE, huge

        # 详情隔离：不存在的编号、以及同一编号挂在另一个节点上，都按「这个节点没有」处理。
        ghost = await _reject_detail(dsn, user, "node-cmd-9a", _cid())
        assert ghost.err == "node.command_not_found", ghost.message
        crossed = await _reject_detail(dsn, user, "node-cmd-9b", ids[0])
        assert crossed.err == "node.command_not_found", crossed.message

        other = await _list(dsn, user, "node-cmd-9b", _Query.none())
        assert other["total"] == 0, other

    support.run(lambda: scenario(api_db))
