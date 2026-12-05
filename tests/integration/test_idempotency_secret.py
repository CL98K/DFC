"""一次性秘密与幂等重放（契约 §5.3「一次性秘密例外」/ 未决项 D-07）。

契约口径：`initial_password` / `password` / `token_once` 这类一次性秘密**只在首次
响应里交付一次**，不得写进 `dfc_idempotency.response_json`（也就不会被重放、被日志
或备份二次带出）；同一 `Idempotency-Key` 同体重试返回首次成功状态，但响应只剩非秘密
receipt，并显式标 `secret_available: false`。

覆盖：

* 落库前剥离：`response_json` 里没有任何明文秘密（含嵌套字段），剥离标记只记字段路径；
* 首次响应仍原样含秘密（`token_once` 在，且不带 `secret_available`）；
* 同键重放：同 receipt 标识、无 `token_once`、`secret_available: false`、非秘密字段完整、
  `action` 不重跑；
* 无秘密的响应重放保持原样（不额外冒出 `secret_available`，旧行为不变）；
* receipt 过期清理后同键重新受理（语义不变：重新生成秘密，同样只回一次）；
* 真端点 `POST /users`、`POST /users/{id}/reset`：一次性口令 + 固定 receipt + `no-store`；
* 真端点 `POST /nodes/{id}/identities`：首次交付 `token_once`，同键重放只回剥过秘密的
  body + `secret_available: false`，库里只有 sha256 摘要、只有一条身份（没有重复签发）；
* 并发同键：`action` 只执行一次、秘密只生成一次，输家要么拿到 `idempotency.in_progress`、
  要么拿到不含秘密的重放结果；
* 不同键同事实：不是重放（不复用、也不回放旧秘密），失败时同样不落幂等行；
* 已判定失败（404/409）：整体回滚并交还幂等权，修好后同键仍可受理，秘密仍只交付一次。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
import zlib
from datetime import timedelta

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.auth import password as password_mod
from dfc.store.pg import Database

SECRET_VALUES = ("TOKEN-ONCE-PLAINTEXT", "CLIENT-SECRET", "NESTED-PASSWORD", "ITEM-SECRET")


def _key() -> str:
    return str(uuid.uuid4())


def _secret_payload() -> dict:
    """一次「签发一次性凭据」形状的响应体：顶层 + 嵌套 + 数组里都放秘密。"""
    return {
        "enrollment_id": "enr_secret_case",
        "token_once": SECRET_VALUES[0],
        "expires_at": "2026-11-25T12:00:00+00:00",
        "node_id": "n1",
        "expected_public_key_sha256": "a" * 64,
        "allowed_roles": ["worker"],
        "note": "非秘密字段必须逐字段保留",
        "config": {"region": "cn", "client_secret": SECRET_VALUES[1], "password": SECRET_VALUES[2]},
        "items": [{"secret": SECRET_VALUES[3], "keep": 1}],
    }


def _expected_receipt() -> dict:
    """首次响应去掉秘密后的 receipt（重放应当逐字段等于它 + `secret_available: false`）。"""
    return {
        "enrollment_id": "enr_secret_case",
        "expires_at": "2026-11-25T12:00:00+00:00",
        "node_id": "n1",
        "expected_public_key_sha256": "a" * 64,
        "allowed_roles": ["worker"],
        "note": "非秘密字段必须逐字段保留",
        "config": {"region": "cn"},
        "items": [{"keep": 1}],
    }


async def _fetch_all(dsn: str, sql: str, params=()):
    """独立连接读库（断言落库内容用，与被测服务不共享事务）。"""
    db = Database(dsn, name="test-idem-secret-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _admin(db: Database) -> dict:
    row = await db.fetch_one("SELECT id, account, name, role FROM dfc_user WHERE role = 'super'")
    assert row is not None
    return row


async def _stored_response_json(db: Database, key: str):
    return await db.fetch_value(
        "SELECT response_json FROM dfc_idempotency WHERE key = %s", (key,)
    )


async def _redaction_cases(dsn: str) -> None:
    db = Database(dsn, name="test-idem-secret", min_size=1, max_size=2)
    await db.open()
    try:
        user = await _admin(db)
        path = "/nodes/n1/enrollments"
        body = {"expected_public_key_sha256": "a" * 64, "allowed_roles": ["worker"]}

        calls: list[str] = []

        async def issue(conn):
            calls.append("issue")
            return 201, _secret_payload()

        key = _key()
        first = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body=body, action=issue,
        )
        # 1) 首次响应仍是原样的秘密（客户端只在这里拿到一次）
        assert first.replayed is False and first.status == 201
        assert first.data["token_once"] == SECRET_VALUES[0]
        assert first.data["config"]["client_secret"] == SECRET_VALUES[1]
        assert "secret_available" not in first.data

        # 2) 落库的副本里一个字都不许出现这些秘密；标记只记字段路径
        stored = await _stored_response_json(db, key)
        dumped = json.dumps(stored, ensure_ascii=False)
        for secret in SECRET_VALUES:
            assert secret not in dumped, f"一次性秘密不得写进 response_json：{secret}"
        assert stored[idempotency.REDACTION_MARKER] == [
            "config.client_secret",
            "config.password",
            "items.secret",
            "token_once",
        ]
        # 2b) D-215：剥过秘密的那一行必须显式标不可重放（架构 :4045），
        # 不能只靠 response_json 里的隐式标记让读的人自己猜。
        flagged = await db.fetch_one(
            "SELECT secret_not_replayable FROM dfc_idempotency WHERE key = %s", (key,)
        )
        assert flagged["secret_not_replayable"] is True, flagged

        # 2c) 反例：响应里没有一次性秘密时这一列必须是 false，否则告警会变成噪音。
        plain_key = _key()

        async def plain(conn):
            return 200, {"ok": True}

        await idempotency.run(
            db, user=user, method="POST", canonical_path="/nodes/n1/enrollments",
            key=plain_key, request_body={"plain": True}, action=plain,
        )
        unflagged = await db.fetch_one(
            "SELECT secret_not_replayable FROM dfc_idempotency WHERE key = %s", (plain_key,)
        )
        assert unflagged["secret_not_replayable"] is False, unflagged

        # 3) 同键同体重放：同 receipt、无秘密、secret_available=false、action 不重跑
        replay = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body=body, action=issue,
        )
        assert replay.replayed is True and replay.status == 201
        assert calls == ["issue"], "重放不得再次执行 action（也就不该重新生成秘密）"
        assert replay.data == {**_expected_receipt(), "secret_available": False}
        # 逐字段对一遍，失败时能指出是哪个字段被改动
        for name, value in _expected_receipt().items():
            assert replay.data[name] == value, name
        assert "token_once" not in replay.data

        # 4) 不含秘密的响应：重放与原样回吐完全一致（旧行为不变，不冒出 secret_available）
        plain_path = "/flows/fl_plain/release"
        plain_key = _key()
        plain_calls: list[str] = []

        async def release(conn):
            plain_calls.append("release")
            return 200, {"version": "v1"}

        plain_first = await idempotency.run(
            db, user=user, method="POST", canonical_path=plain_path, key=plain_key,
            request_body={"expected_draft_revision": 1}, action=release,
        )
        plain_replay = await idempotency.run(
            db, user=user, method="POST", canonical_path=plain_path, key=plain_key,
            request_body={"expected_draft_revision": 1}, action=release,
        )
        assert plain_first.data == {"version": "v1"}
        assert plain_replay.replayed is True and plain_replay.data == {"version": "v1"}
        assert plain_calls == ["release"]

        # 5) receipt 过期（清理任务删掉 completed 行）后同键重新受理：语义不变，
        #    重新生成秘密、同样只回一次，落库仍是剥离后的副本。
        await db.execute(
            "UPDATE dfc_idempotency SET expires_at = %s WHERE key = %s",
            (timeutil.now() - timedelta(seconds=1), key),
        )
        await idempotency.cleanup_expired(db)
        assert await _stored_response_json(db, key) is None
        again = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body=body, action=issue,
        )
        assert again.replayed is False and calls == ["issue", "issue"]
        assert again.data["token_once"] == SECRET_VALUES[0]
        stored_again = json.dumps(await _stored_response_json(db, key), ensure_ascii=False)
        for secret in SECRET_VALUES:
            assert secret not in stored_again

        again_replay = await idempotency.run(
            db, user=user, method="POST", canonical_path=path, key=key,
            request_body=body, action=issue,
        )
        assert again_replay.replayed is True
        assert "token_once" not in again_replay.data
        assert again_replay.data["secret_available"] is False
    finally:
        await db.close()


def test_idempotency_redacts_one_time_secret(api_db: str) -> None:
    support.run(lambda: _redaction_cases(api_db))


# --------------------------------------------------------------------------- #
# 真端点：POST /users 与 POST /users/{id}/reset —— 一次性口令 + 固定回执
# --------------------------------------------------------------------------- #
def _lower_headers(resp) -> dict:
    return {name.lower(): value for name, value in resp.headers.items()}


def _assert_no_store(resp, what: str) -> None:
    """带一次性秘密的响应必须禁止任何中间缓存（契约 §5.3）。"""
    assert _lower_headers(resp).get("cache-control") == "no-store", (
        f"{what} 的响应必须带 Cache-Control: no-store，实际 {_lower_headers(resp).get('cache-control')!r}"
    )


def _assert_fixed_receipt(
    receipt, operation: str, target_id, secrets=(), *, target_field: str = "user_id"
) -> None:
    """回执字段固定，且绝不含秘密本身或它的哈希（契约 §5.3）。

    键位 = 通用三键（``RECEIPT_KEYS``）+ 资源专属目标键：账号操作是 ``user_id``
    （契约 §9.7 的 reset 示例四键即 operation_id/user_id/committed_at/
    secret_delivered_once），节点操作才是 ``node_id``。
    """
    assert isinstance(receipt, dict), f"receipt 必须是对象：{receipt!r}"
    assert set(receipt) == set(idempotency.receipt_keys(target_field)), (
        f"receipt 字段固定：{sorted(receipt)}"
    )
    assert set(idempotency.RECEIPT_KEYS) <= set(receipt), receipt
    assert receipt["operation_id"] == operation, receipt
    assert receipt[target_field] == target_id, receipt
    assert receipt["secret_delivered_once"] is True, receipt
    assert isinstance(receipt["committed_at"], str) and receipt["committed_at"], receipt
    text = json.dumps(receipt, ensure_ascii=False)
    for secret in secrets:
        assert secret not in text, f"receipt 里不得出现秘密：{secret}"


def test_create_user_secret_once_with_receipt(api_db) -> None:
    """POST /users：首次给初始口令 + 回执 + no-store；同键同体重试只给回执。"""

    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        account = "idem_once_user"
        body = {
            "account": account,
            "name": "一次性口令账号",
            "role": "normal",
            # 契约 §9.9.1：权限变更必须带全局版本；重放要同体，故只取一次
            "expected_permission_revision": await api.permission_revision(admin),
        }
        key = _key()

        first = await api.post("/users", token=admin, body=body, headers={"Idempotency-Key": key})
        assert first.status == 201, first.json
        _assert_no_store(first, "POST /users 首次")

        plain = first.data["initial_password"]
        assert plain and len(plain) >= 8
        user = first.data["user"]
        assert user["account"] == account
        assert user["must_change_password"] is True
        receipt = first.data["receipt"]
        _assert_fixed_receipt(receipt, "create_user", user["id"], secrets=(plain,))

        # 口令只落哈希：库里没有明文，哈希能校验通过
        rows = await _fetch_all(
            dsn, "SELECT password_hash FROM dfc_user WHERE account = %s", (account,)
        )
        assert len(rows) == 1
        stored_hash = rows[0]["password_hash"]
        assert stored_hash != plain and plain not in stored_hash
        assert password_mod.verify_password(plain, stored_hash)[0] is True

        # response_json：秘密不落库，body 里连字段名都不剩，回执单独存顶层
        stored_rows = await _fetch_all(
            dsn,
            "SELECT response_json, response_status FROM dfc_idempotency WHERE key = %s",
            (key,),
        )
        assert len(stored_rows) == 1
        assert stored_rows[0]["response_status"] == 201
        stored = stored_rows[0]["response_json"]
        stored_text = json.dumps(stored, ensure_ascii=False)
        assert plain not in stored_text
        assert stored_hash not in stored_text
        assert "initial_password" not in json.dumps(stored["body"], ensure_ascii=False)
        assert stored["receipt"] == receipt

        # 审计：只记账号与角色，绝不带口令或其哈希
        audits = await _fetch_all(
            dsn, "SELECT action, target FROM dfc_audit WHERE action = %s", ("新建账号",)
        )
        assert audits, "新建账号必须留下审计"
        audit_text = json.dumps(audits, ensure_ascii=False)
        assert plain not in audit_text
        assert stored_hash not in audit_text

        # 同键同体重试：首次状态码 + 只回回执 + secret_available:false
        replay = await api.post("/users", token=admin, body=body, headers={"Idempotency-Key": key})
        assert replay.status == 201, replay.json
        _assert_no_store(replay, "POST /users 重放")
        assert replay.data == {"receipt": receipt, "secret_available": False}
        assert "initial_password" not in replay.data
        assert "user" not in replay.data

        # 重放没有重复建号
        again = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
        assert len(again) == 1

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def test_create_user_with_explicit_password_keeps_receipt(api_db) -> None:
    """显式给口令（响应是账号对象）也带固定回执与 no-store，且不回显口令。"""

    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        account = "idem_explicit_user"
        password = "Explicit#2026aa"

        made = await api.create_user(admin, account, password=password)
        assert made.status == 201, made.json
        _assert_no_store(made, "POST /users（显式口令）")
        # 旧形状保持：显式口令时响应就是账号对象（前端与既有测试都这么取）
        assert made.data["account"] == account
        receipt = made.data["receipt"]
        _assert_fixed_receipt(receipt, "create_user", made.data["id"], secrets=(password,))
        assert "initial_password" not in made.data
        assert password not in json.dumps(made.data, ensure_ascii=False)

        rows = await _fetch_all(
            dsn, "SELECT password_hash FROM dfc_user WHERE account = %s", (account,)
        )
        stored_hash = rows[0]["password_hash"]
        assert password not in stored_hash
        assert password_mod.verify_password(password, stored_hash)[0] is True

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def test_reset_password_secret_once_with_receipt(api_db) -> None:
    """POST /users/{id}/reset：首次给新口令 + 回执 + no-store；重试只给回执。"""

    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        account = "idem_once_reset"
        old_password = "InitPass#2026"
        made = await api.create_user(admin, account, password=old_password)
        assert made.status == 201, made.json
        user_id = made.data["id"]

        key = _key()
        first = await api.post(
            f"/users/{user_id}/reset", token=admin, body={}, headers={"Idempotency-Key": key}
        )
        assert first.status == 200, first.json
        _assert_no_store(first, "POST /users/{id}/reset 首次")

        plain = first.data["password"]
        assert plain and plain != old_password
        assert first.data["account"] == account
        assert first.data["note"]
        receipt = first.data["receipt"]
        _assert_fixed_receipt(receipt, "reset_user_password", user_id, secrets=(plain,))

        # 新口令只落哈希，旧口令彻底失效
        rows = await _fetch_all(dsn, "SELECT password_hash FROM dfc_user WHERE id = %s", (user_id,))
        stored_hash = rows[0]["password_hash"]
        assert stored_hash != plain and plain not in stored_hash
        assert password_mod.verify_password(plain, stored_hash)[0] is True
        assert password_mod.verify_password(old_password, stored_hash)[0] is False

        # response_json：新口令与其哈希都不落库
        stored_rows = await _fetch_all(
            dsn, "SELECT response_json, response_status FROM dfc_idempotency WHERE key = %s", (key,)
        )
        assert len(stored_rows) == 1
        assert stored_rows[0]["response_status"] == 200
        stored = stored_rows[0]["response_json"]
        stored_text = json.dumps(stored, ensure_ascii=False)
        assert plain not in stored_text
        assert stored_hash not in stored_text
        assert "password" not in json.dumps(stored["body"], ensure_ascii=False)
        assert stored["receipt"] == receipt

        # 审计：只记账号，绝不带新口令或其哈希
        audits = await _fetch_all(
            dsn, "SELECT action, target FROM dfc_audit WHERE action = %s", ("重置口令",)
        )
        assert audits, "重置口令必须留下审计"
        audit_text = json.dumps(audits, ensure_ascii=False)
        assert plain not in audit_text
        assert stored_hash not in audit_text

        # 同键同体重试：首次状态码 + 只回回执，不再改一次口令
        replay = await api.post(
            f"/users/{user_id}/reset", token=admin, body={}, headers={"Idempotency-Key": key}
        )
        assert replay.status == 200, replay.json
        _assert_no_store(replay, "POST /users/{id}/reset 重放")
        assert replay.data == {"receipt": receipt, "secret_available": False}
        after = await _fetch_all(dsn, "SELECT password_hash FROM dfc_user WHERE id = %s", (user_id,))
        assert after[0]["password_hash"] == stored_hash

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 真端点：POST /nodes/{id}/identities —— 节点身份的一次性 token
# --------------------------------------------------------------------------- #
#: 首次 201 的形状（`token_once` 只在这一种响应里出现）。
IDENTITY_RECEIPT_KEYS = {
    "principal_id",
    "key_id",
    "node_id",
    "allowed_roles",
    "state",
    "revision",
    "identity_set_revision",
    "receipt",
    "token_once",
}

#: 本进程已分配的测试节点地址桶。`dfc_node.ip` 上有 `uq_node_ip`，本文件用
#: 10.13.14.* 与其它测试文件的 10.11.12.* 隔开，避免跨文件撞地址。
_USED_NODE_IPS: set[int] = set()


def _node_ip(node_id: str) -> str:
    start = zlib.crc32(node_id.encode("utf-8")) % 250
    for offset in range(250):
        bucket = (start + offset) % 250 + 1
        if bucket not in _USED_NODE_IPS:
            _USED_NODE_IPS.add(bucket)
            return f"10.13.14.{bucket}"
    raise RuntimeError("测试用节点地址池（10.13.14.1-250）已用尽")


async def _seed_node(dsn: str, node_id: str) -> None:
    db = Database(dsn, name="test-idem-secret-seed", min_size=1, max_size=1)
    await db.open()
    try:
        await db.execute(
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, quota, running, version, registered_at, "
            "install_dir, os_username_cipher, os_password_cipher) "
            "VALUES (%s, %s, %s, 'pending', 1, 0, '1.0.0', %s, '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (node_id, f"节点 {node_id}", _node_ip(node_id), timeutil.now()),
        )
    finally:
        await db.close()


def _mount_identity_routes(monkeypatch) -> None:
    """把节点身份路由并入路由表（重复 pattern 去重，幂等合并）。"""
    import dfc.app as app_module
    from dfc.web.handlers.ext import node_identity as node_identity_handlers

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in node_identity_handlers.ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _issue_body(revision: int = 1) -> dict:
    return {"allowed_roles": ["worker"], "expected_identity_set_revision": revision}


def test_node_identity_token_once_is_not_stored_nor_replayed(api_db, monkeypatch) -> None:
    """节点身份：首次给 token_once，同键重放不给；库里从第一刻起就没有明文。"""
    _mount_identity_routes(monkeypatch)

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_idem_secret")
        admin = await api.ready_token()
        key = _key()
        body = _issue_body()

        first = await api.post(
            "/nodes/n_idem_secret/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert first.status == 201, first.json
        _assert_no_store(first, "POST /nodes/{id}/identities 首次")
        token_once = first.data["token_once"]
        assert isinstance(token_once, str) and len(token_once) >= 43
        # 首次响应必须真的交付秘密，不能提前标成“不可再得”
        assert "secret_available" not in first.data, first.data
        principal_id = first.data["principal_id"]
        token_hash = hashlib.sha256(token_once.encode("utf-8")).hexdigest()

        # 落库的幂等副本从一开始就没有明文，也没有它的 sha256
        rows = await _fetch_all(
            dsn, "SELECT response_json, response_status FROM dfc_idempotency WHERE key = %s", (key,)
        )
        assert len(rows) == 1
        assert rows[0]["response_status"] == 201
        stored = rows[0]["response_json"]
        stored_text = json.dumps(stored, ensure_ascii=False)
        assert token_once not in stored_text
        assert token_hash not in stored_text
        assert "token_once" not in json.dumps(stored["body"], ensure_ascii=False)
        assert stored[idempotency.REDACTION_MARKER] == ["token_once"]

        # 同键同体重放：同主体、同回执、无秘密、secret_available:false
        replay = await api.post(
            "/nodes/n_idem_secret/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert replay.status == 201, replay.json
        _assert_no_store(replay, "POST /nodes/{id}/identities 重放")
        assert "token_once" not in replay.data
        assert replay.data["secret_available"] is False
        assert set(replay.data) == (IDENTITY_RECEIPT_KEYS - {"token_once"}) | {
            idempotency.SECRET_AVAILABLE_FIELD
        }
        assert replay.data["principal_id"] == principal_id
        assert replay.data["key_id"] == first.data["key_id"]
        assert replay.data["node_id"] == "n_idem_secret"
        assert replay.data["allowed_roles"] == ["worker"]
        # 非秘密字段逐字段保留（回执完全一致）
        assert replay.data["receipt"] == first.data["receipt"]
        assert replay.data["identity_set_revision"] == first.data["identity_set_revision"]
        assert token_once not in json.dumps(replay.data, ensure_ascii=False)

        # 身份表只有一行、只存 sha256；重放没有重复签发
        identities = await _fetch_all(
            dsn, "SELECT principal, token_hash FROM dfc_node_identity WHERE node_id = %s",
            ("n_idem_secret",),
        )
        assert [(item["principal"], item["token_hash"]) for item in identities] == [
            (principal_id, token_hash)
        ]

        # 首响应丢失后的对账入口（GET ?idempotency_key=）同样不含秘密
        fetched = await api.get(
            f"/nodes/n_idem_secret/identities?idempotency_key={key}", token=admin
        )
        assert fetched.status == 200, fetched.json
        assert "token_once" not in fetched.data
        assert fetched.data["secret_available"] is False
        assert fetched.data["principal_id"] == principal_id

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def test_same_key_concurrent_issue_delivers_secret_once(api_db) -> None:
    """并发同键：action 只执行一次（秘密只生成一次），第二个到达者拿不到秘密。"""
    path = "/nodes/n_concurrent/identities"
    body = _issue_body()

    async def scenario(dsn) -> None:
        db = Database(dsn, name="test-idem-concurrent", min_size=1, max_size=4)
        await db.open()
        try:
            user = await _admin(db)
            key = _key()
            secret = f"CONCURRENT-ONCE-{uuid.uuid4().hex}"
            calls: list[str] = []

            async def issue(conn):
                calls.append("issue")
                # 让第二个并发请求一定撞在 in_progress 上
                await asyncio.sleep(0.2)
                return 201, {
                    "principal_id": "idn_concurrent",
                    "key_id": "key_concurrent",
                    "node_id": "n_concurrent",
                    "token_once": secret,
                }

            async def attempt():
                try:
                    return await idempotency.run(
                        db, user=user, method="POST", canonical_path=path, key=key,
                        request_body=body, action=issue,
                    )
                except ApiError as exc:
                    return exc

            outcomes = await asyncio.gather(attempt(), attempt())

            assert calls == ["issue"], "并发同键只能执行一次 action（秘密不得生成两次）"
            winners = [item for item in outcomes if not isinstance(item, ApiError)]
            assert len(winners) == 1, outcomes
            winner = winners[0]
            assert winner.replayed is False
            assert winner.data["token_once"] == secret
            for item in outcomes:
                if isinstance(item, ApiError):
                    # 明确告知“处理中”，不泄漏也不谎称成功
                    assert item.err == "idempotency.in_progress", item.err
                    continue
                if item is winner:
                    continue
                assert item.replayed is True
                assert "token_once" not in item.data
                assert item.data["secret_available"] is False

            # 落库副本从一开始就不含明文
            stored = await _stored_response_json(db, key)
            stored_text = json.dumps(stored, ensure_ascii=False)
            assert secret not in stored_text
            assert "token_once" not in json.dumps(stored["body"], ensure_ascii=False)

            # 事后同键重试：只回剥过秘密的 body + secret_available:false
            after = await idempotency.run(
                db, user=user, method="POST", canonical_path=path, key=key,
                request_body=body, action=issue,
            )
            assert after.replayed is True and calls == ["issue"]
            assert "token_once" not in after.data
            assert after.data["secret_available"] is False
        finally:
            await db.close()

    support.run(lambda: scenario(api_db))


def test_different_key_same_fact_is_not_a_replay(api_db, monkeypatch) -> None:
    """不同 Idempotency-Key 不是重放：不回放旧秘密，失败也不落幂等行。"""
    _mount_identity_routes(monkeypatch)

    async def scenario(api, dsn) -> None:
        await _seed_node(dsn, "n_two_keys")
        admin = await api.ready_token()
        body = _issue_body()
        key_a, key_b = _key(), _key()

        first = await api.post(
            "/nodes/n_two_keys/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key_a},
        )
        assert first.status == 201, first.json
        token_a = first.data["token_once"]

        # 同事实、换一个键：要么是新签发（新主体/新秘密），要么被 CAS 明确拒掉；
        # 无论哪种都绝不能把 key_a 的秘密回放出来，也不能冒充重放。
        second = await api.post(
            "/nodes/n_two_keys/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key_b},
        )
        second_text = json.dumps(second.json, ensure_ascii=False)
        assert token_a not in second_text
        identities = await _fetch_all(
            dsn, "SELECT principal FROM dfc_node_identity WHERE node_id = %s", ("n_two_keys",)
        )
        if second.status == 201:
            assert "secret_available" not in second.data
            assert second.data["principal_id"] != first.data["principal_id"]
            assert second.data["token_once"] != token_a
            assert len(identities) == 2
        else:
            assert second.status == 409, second.json
            assert second.err in {"identity.version_conflict", "idempotency.conflict"}, second.err
            assert "token_once" not in second_text
            assert len(identities) == 1
            # 已判定失败：整体回滚并交还幂等权，不留 in_progress 行
            leaked = await _fetch_all(
                dsn, "SELECT state FROM dfc_idempotency WHERE key = %s", (key_b,)
            )
            assert leaked == [], "失败的同键受理必须交还幂等权（不留行）"

        # key_a 的落库副本没有明文
        rows = await _fetch_all(
            dsn, "SELECT response_json FROM dfc_idempotency WHERE key = %s", (key_a,)
        )
        assert len(rows) == 1
        assert token_a not in json.dumps(rows[0]["response_json"], ensure_ascii=False)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def test_failed_issue_leaves_no_row_and_secret_still_once(api_db, monkeypatch) -> None:
    """签发失败不留幂等行、不吐秘密；同键修好重试仍只交付一次秘密。"""
    _mount_identity_routes(monkeypatch)

    async def scenario(api, dsn) -> None:
        admin = await api.ready_token()
        key = _key()
        body = _issue_body()

        missing = await api.post(
            "/nodes/n_late/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert missing.status == 404, missing.json
        assert "token_once" not in json.dumps(missing.json, ensure_ascii=False)
        rows = await _fetch_all(dsn, "SELECT state FROM dfc_idempotency WHERE key = %s", (key,))
        assert rows == [], "已判定失败（404）必须整体回滚并交还幂等权，不能留下 in_progress 行"

        # 同一个键、同一条规范路径：节点补好之后必须还能被受理
        await _seed_node(dsn, "n_late")
        first = await api.post(
            "/nodes/n_late/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert first.status == 201, first.json
        token_once = first.data["token_once"]
        assert isinstance(token_once, str) and token_once

        replay = await api.post(
            "/nodes/n_late/identities",
            token=admin,
            body=body,
            headers={"Idempotency-Key": key},
        )
        assert replay.status == 201, replay.json
        assert "token_once" not in replay.data
        assert replay.data["secret_available"] is False
        assert replay.data["principal_id"] == first.data["principal_id"]

        # 只有一行幂等记录、只有一条身份，库里只有 sha256
        assert len(
            await _fetch_all(dsn, "SELECT state FROM dfc_idempotency WHERE key = %s", (key,))
        ) == 1
        identities = await _fetch_all(
            dsn, "SELECT token_hash FROM dfc_node_identity WHERE node_id = %s", ("n_late",)
        )
        assert len(identities) == 1
        assert identities[0]["token_hash"] == hashlib.sha256(
            token_once.encode("utf-8")
        ).hexdigest()

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)
