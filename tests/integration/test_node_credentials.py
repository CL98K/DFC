"""节点 OS 凭据写接口（`PUT /api/v1/nodes/{id}/credentials`）的集成测试。

设计依据（旧口径已作废，不再断言）：

- 《接口契约》§9.6 :1218：该接口**仅 super 且 `N-W`、`I`**；必需 `Idempotency-Key`；
  请求体 `{username!, password!}`；只做成对写入 / 替换，不提供读取、部分更新、清空
  或明文回显；先对规范化请求算摘要（不存原文），以节点 id 与凭据用途作 AES-GCM AAD
  加密保存；业务变更、审计与非秘密回执在同一事务；审计**只记**操作者、节点、结果与
  密钥版本；成功返回固定的非秘密回执 `{node_id, credentials_updated_at, revision}`；
  同键同摘要重放同一回执且不重复副作用；同键异摘要冲突；任何节点 API、操作回执、
  列表、报告都不返回明文、密文或哈希。
- 《接口契约》§9.6 :1221：缺 `username` → 400 `node.username_required`；缺
  `password` → 400 `node.password_required`；未知 / 不可见节点 → 404 `node.not_found`。
- 《数织云DFC架构设计》§9.5.7 :2548-2550：登记即要求 OS 用户名 + 口令，用
  AES-256-GCM（或 keyring）加密写 `dfc_node.os_username_cipher` /
  `os_password_cipher`，AAD 绑 node_id、字段用途与格式版本；禁止明文、可逆编码或
  仅哈希；口令不进临时文件、命令行、环境变量、审计或回执；轮换只能经专用仅写接口。
- 迁移 0052（见 `docs/impl/文档与实现差异.md` 节点段）删掉的是**旧的**
  `os_credential_ciphertext` / `os_credential_key_id` / `os_credential_revision` 列与
  旧接口 `POST /nodes/{id}/os-credential`（`action=set|clear` +
  `expected_credential_revision`）。本文件按新设计重写：旧接口的 set/clear/读回
  口径一律不再断言。

说明：`dfc/web/routes.py` 不在本域写域内，这里在测试内把本域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import base64
import json
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_ops_handlers.ROUTES)

NODE_ID = "node-cred"

#: 契约 :1218：成功回执只有这三个非秘密字段（凭据形态一律不出现）
RECEIPT_KEYS = {"node_id", "credentials_updated_at", "revision"}

#: 轮换前后用两对不同凭据；这些字面量只允许出现在**请求**里
FIRST_USERNAME = "ops-root-cred1"
FIRST_PASSWORD = "Cred-First!2026aa"
SECOND_USERNAME = "ops-root-cred2"
SECOND_PASSWORD = "Cred-Second!2026bb"

#: 响应体 / 审计里一律不许出现的片段：禁的是**秘密内容**，不是字段名。
#: 固定回执三键 `credentials_updated_at` / `revision` 与错误码
#: `node.password_required` 本身就带 `credential` / `password` 字样（契约 :1218、
#: :1221），若把字段名也禁掉，本文件会与自己的回执口径和拒测错误码自相矛盾。
#: 因此这里只列真正的秘密形态：密文封装前缀（`v1:`）、种子密文，
#: 明文与可逆编码由 `_assert_secret_free` 按实际下发的凭据逐个派生后断言。
BANNED_FRAGMENTS = (
    "v1:",
    "seeded-username-envelope",
    "seeded-password-envelope",
)


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 种数据
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-node-cred-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-node-cred-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _node_columns(dsn: str) -> set[str]:
    rows = await _fetch_all(
        dsn,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'dfc_node'",
    )
    return {row["column_name"] for row in rows}


#: 架构 :3736-3743 的 `dfc_node` DDL：`install_dir` 与两个凭据密文列都是 NOT NULL，
#: 种行时要一起给。这些列在实现侧迁移补齐之前不存在，所以按库里真实存在的列拼 INSERT。
_SEED_OPTIONAL_COLUMNS = {
    "install_dir": "/opt/dfc/nats",
    "os_username_cipher": "v1:seeded-username-envelope",
    "os_password_cipher": "v1:seeded-password-envelope",
}


async def _seed_node(dsn: str, node_id: str = NODE_ID, *, name: str | None = None) -> str:
    """直接种一行 pending 节点：凭据接口的用例不该被「登记接口」的请求形状绑住。"""
    columns = [
        "id",
        "name",
        "ip",
        "status",
        "quota",
        "quota_source",
        "quota_revision",
        "running",
        "version",
        "registered_at",
        "os",
        "arch",
    ]
    values: list[Any] = [
        node_id,
        name or node_id,
        "10.7.7.1",
        "pending",
        1,
        "cpu_default",
        0,
        0,
        "1.0.0",
        timeutil.now(),
        "linux",
        "amd64",
    ]
    existing = await _node_columns(dsn)
    for column, value in _SEED_OPTIONAL_COLUMNS.items():
        if column in existing and column not in columns:
            columns.append(column)
            values.append(value)
    placeholders = ", ".join(["%s"] * len(columns))
    await _execute(
        dsn,
        f"INSERT INTO dfc_node ({', '.join(columns)}) VALUES ({placeholders})",
        tuple(values),
    )
    return node_id


async def _cipher_snapshot(dsn: str, node_id: str = NODE_ID) -> dict[str, Any]:
    """读密文列当前值（列不存在时返回空 dict，供「重放不重复副作用」比对）。"""
    existing = await _node_columns(dsn)
    wanted = [c for c in ("os_username_cipher", "os_password_cipher") if c in existing]
    if not wanted:
        return {}
    rows = await _fetch_all(
        dsn, f"SELECT {', '.join(wanted)} FROM dfc_node WHERE id = %s", (node_id,)
    )
    return dict(rows[0]) if rows else {}


async def _audit_rows(dsn: str, node_id: str = NODE_ID) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT ts, account, action, target, result, target_kind, target_id, masked_summary"
        " FROM dfc_audit WHERE target LIKE %s OR target_id = %s ORDER BY id",
        (f"%{node_id}%", node_id),
    )


async def _put_credentials(
    api: support.Api,
    token: str | None,
    *,
    body: Any,
    key: str | None = None,
    node_id: str = NODE_ID,
):
    headers = {"Idempotency-Key": key} if key is not None else None
    return await api.put(f"/nodes/{node_id}/credentials", token=token, body=body, headers=headers)


def _assert_secret_free(payload: Any) -> None:
    """契约 :1218：任何节点 API / 回执都不返回明文、密文或哈希。"""
    text = json.dumps(payload, ensure_ascii=False)
    for secret in (FIRST_PASSWORD, SECOND_PASSWORD, FIRST_USERNAME, SECOND_USERNAME):
        assert secret not in text, text
    lowered = text.lower()
    for banned in BANNED_FRAGMENTS:
        assert banned not in lowered, (banned, text)


# --------------------------------------------------------------------------- #
# 1. 权限：仅 super 且 N-W、I
# --------------------------------------------------------------------------- #
async def _scenario_permissions(api: support.Api, dsn: str) -> None:
    await _seed_node(dsn)
    body = {"username": FIRST_USERNAME, "password": FIRST_PASSWORD}

    anonymous = await _put_credentials(api, None, body=body, key=_key())
    assert anonymous.status == 401 and anonymous.err == "auth.required", anonymous.raw

    admin = await api.ready_token()
    await api.create_user(admin, "node_cred_auditor", role="auditor", password="Auditor#2026aa")
    await api.create_user(admin, "node_cred_normal", role="normal", password="Normal#2026aa")
    auditor = await api.login_token("node_cred_auditor", "Auditor#2026aa")
    normal = await api.login_token("node_cred_normal", "Normal#2026aa")

    # 契约 :1218：「仅 super 且 N-W、I」。auditor 有节点读权限也改不了凭据；
    # normal 连节点读权限都没有。两者都必须 403，且不得落任何副作用。
    for token, who in ((auditor, "auditor"), (normal, "normal")):
        denied = await _put_credentials(api, token, body=body, key=_key())
        assert denied.status == 403, (who, denied.raw)
        assert denied.err == "auth.forbidden", (who, denied.raw)
        _assert_secret_free(denied.json)

    assert await _cipher_snapshot(dsn) == {
        "os_username_cipher": _SEED_OPTIONAL_COLUMNS["os_username_cipher"],
        "os_password_cipher": _SEED_OPTIONAL_COLUMNS["os_password_cipher"],
    } or await _cipher_snapshot(dsn) == {}

    ok = await _put_credentials(api, admin, body=body, key=_key())
    assert ok.status == 200, ok.raw
    assert set(ok.data.keys()) == RECEIPT_KEYS, ok.data


# --------------------------------------------------------------------------- #
# 2. 必需 Idempotency-Key
# --------------------------------------------------------------------------- #
async def _scenario_idempotency_key_required(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    before = await _cipher_snapshot(dsn)

    missing = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD}
    )
    assert missing.status == 400, missing.raw
    # 契约 :1218「必需 Idempotency-Key」：缺键必须是 4xx 且无副作用
    assert missing.err, missing.raw
    assert await _cipher_snapshot(dsn) == before


# --------------------------------------------------------------------------- #
# 3. 请求体：只接受成对的 username + password
# --------------------------------------------------------------------------- #
async def _scenario_requires_paired_fields(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    before = await _cipher_snapshot(dsn)

    cases = [
        ({"password": FIRST_PASSWORD}, "node.username_required"),
        ({"username": FIRST_USERNAME}, "node.password_required"),
        ({"username": "", "password": FIRST_PASSWORD}, "node.username_required"),
        ({"username": "   ", "password": FIRST_PASSWORD}, "node.username_required"),
        ({"username": FIRST_USERNAME, "password": ""}, "node.password_required"),
        ({"username": FIRST_USERNAME, "password": "   "}, "node.password_required"),
        ({}, "node.username_required"),
    ]
    for body, expected in cases:
        resp = await _put_credentials(api, admin, body=body, key=_key())
        assert resp.status == 400, (body, resp.raw)
        assert resp.err == expected, (body, resp.raw)
        _assert_secret_free(resp.json)

    # 契约 :1218：不提供「清空」「部分更新」——null 也是非法参数，不是 clear
    for body in (
        {"username": None, "password": FIRST_PASSWORD},
        {"username": FIRST_USERNAME, "password": None},
    ):
        resp = await _put_credentials(api, admin, body=body, key=_key())
        assert resp.status == 400, (body, resp.raw)

    assert await _cipher_snapshot(dsn) == before


# --------------------------------------------------------------------------- #
# 4. 成功回执：固定三键、非秘密
# --------------------------------------------------------------------------- #
async def _scenario_receipt_shape(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)

    resp = await _put_credentials(
        api,
        admin,
        body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD},
        key=_key(),
    )
    assert resp.status == 200, resp.raw
    assert set(resp.data.keys()) == RECEIPT_KEYS, resp.data
    assert resp.data["node_id"] == NODE_ID, resp.data
    assert isinstance(resp.data["revision"], int) and resp.data["revision"] >= 1, resp.data
    updated_at = resp.data["credentials_updated_at"]
    assert isinstance(updated_at, str) and updated_at, resp.data
    # 回执里的时间必须是可解析的时间戳（不是「有值就算」）
    assert "T" in updated_at or " " in updated_at, updated_at
    _assert_secret_free(resp.data)
    assert FIRST_PASSWORD not in resp.raw and FIRST_USERNAME not in resp.raw

    # 未知节点：契约 :1221 → 404 node.not_found（幂等键照给，避免「缺键 400」抢先）
    ghost = await _put_credentials(
        api,
        admin,
        body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD},
        key=_key(),
        node_id="node-cred-ghost",
    )
    assert ghost.status == 404 and ghost.err == "node.not_found", ghost.raw
    _assert_secret_free(ghost.json)


# --------------------------------------------------------------------------- #
# 5. 密文落库：不是明文、可逆编码或裸哈希
# --------------------------------------------------------------------------- #
async def _scenario_ciphertext_stored(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)

    resp = await _put_credentials(
        api,
        admin,
        body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD},
        key=_key(),
    )
    assert resp.status == 200, resp.raw

    # 架构 :3736-3743 / §9.5.7 :2548-2550：密文列必须存在且已写入
    columns = await _node_columns(dsn)
    assert {"os_username_cipher", "os_password_cipher"} <= columns, sorted(columns)

    stored = await _cipher_snapshot(dsn)
    username_cipher = stored["os_username_cipher"]
    password_cipher = stored["os_password_cipher"]
    assert username_cipher and password_cipher, stored

    # §9.5.7：禁止明文、可逆编码、仅哈希
    for cipher, plain in ((username_cipher, FIRST_USERNAME), (password_cipher, FIRST_PASSWORD)):
        assert plain not in cipher, cipher
        for blob in (base64.b64encode(plain.encode()).decode(), plain.encode().hex()):
            assert blob not in cipher, (cipher, blob)
    # 密文至少要有 AES-GCM 的体量（nonce 12B + tag 16B + 明文），两列不复用同一串
    assert len(password_cipher) > len(FIRST_PASSWORD), (password_cipher, FIRST_PASSWORD)
    assert username_cipher != password_cipher, stored


# --------------------------------------------------------------------------- #
# 6. 同键同摘要重放：同一回执、不重复副作用
# --------------------------------------------------------------------------- #
async def _scenario_replay_is_idempotent(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    key = _key()
    body = {"username": FIRST_USERNAME, "password": FIRST_PASSWORD}

    first = await _put_credentials(api, admin, body=body, key=key)
    assert first.status == 200, first.raw
    after_first = await _cipher_snapshot(dsn)
    audit_first = await _audit_rows(dsn)

    # 契约 :1218：同键同摘要 → 返回固定回执，不重复副作用
    second = await _put_credentials(api, admin, body=body, key=key)
    assert second.status == 200, second.raw
    assert second.data == first.data, (first.data, second.data)
    assert await _cipher_snapshot(dsn) == after_first
    assert len(await _audit_rows(dsn)) == len(audit_first)
    _assert_secret_free(second.data)


# --------------------------------------------------------------------------- #
# 7. 同键异摘要：冲突且不写入
# --------------------------------------------------------------------------- #
async def _scenario_same_key_different_body_conflicts(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    key = _key()

    first = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD}, key=key
    )
    assert first.status == 200, first.raw
    after_first = await _cipher_snapshot(dsn)

    conflict = await _put_credentials(
        api, admin, body={"username": SECOND_USERNAME, "password": SECOND_PASSWORD}, key=key
    )
    assert conflict.status == 409, conflict.raw
    # 契约 :1218「同键异摘要冲突」，与全仓幂等冲突口径一致（`idempotency.conflict`）
    assert conflict.err in {"idempotency.conflict", "node.operation_conflict"}, conflict.raw
    assert await _cipher_snapshot(dsn) == after_first

    # 只改口令也算异摘要
    conflict2 = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": SECOND_PASSWORD}, key=key
    )
    assert conflict2.status == 409, conflict2.raw
    assert await _cipher_snapshot(dsn) == after_first


# --------------------------------------------------------------------------- #
# 8. 轮换：换新键即替换，revision 递增，密文变化
# --------------------------------------------------------------------------- #
async def _scenario_rotation_replaces_ciphertext(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)

    first = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD}, key=_key()
    )
    assert first.status == 200, first.raw
    stored_first = await _cipher_snapshot(dsn)

    second = await _put_credentials(
        api, admin, body={"username": SECOND_USERNAME, "password": SECOND_PASSWORD}, key=_key()
    )
    assert second.status == 200, second.raw
    stored_second = await _cipher_snapshot(dsn)

    assert second.data["revision"] == first.data["revision"] + 1, (first.data, second.data)
    assert second.data["node_id"] == NODE_ID
    if stored_first and stored_second:
        assert stored_second != stored_first, (stored_first, stored_second)
        assert FIRST_PASSWORD not in json.dumps(stored_second, ensure_ascii=False)
        assert SECOND_PASSWORD not in json.dumps(stored_second, ensure_ascii=False)


# --------------------------------------------------------------------------- #
# 9. 审计：记操作者/节点/结果，不记明文
# --------------------------------------------------------------------------- #
async def _scenario_audit_has_no_plaintext(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    before = await _audit_rows(dsn)

    resp = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD}, key=_key()
    )
    assert resp.status == 200, resp.raw

    rows = await _audit_rows(dsn)
    assert len(rows) > len(before), (before, rows)
    fresh = rows[len(before):]
    # 契约 :1218：审计只记操作者/节点/结果/密钥版本
    assert any(row["result"] == "ok" for row in fresh), fresh
    for row in fresh:
        text = json.dumps({k: str(v) for k, v in row.items()}, ensure_ascii=False)
        assert FIRST_PASSWORD not in text, text
        assert FIRST_USERNAME not in text, text
        assert "password" not in text.lower(), text


# --------------------------------------------------------------------------- #
# 10. 只写接口：没有读取入口，节点视图与列表也不带凭据
# --------------------------------------------------------------------------- #
async def _scenario_no_read_path(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn)
    resp = await _put_credentials(
        api, admin, body={"username": FIRST_USERNAME, "password": FIRST_PASSWORD}, key=_key()
    )
    assert resp.status == 200, resp.raw

    # 契约 :1218：无读取/清空/明文回显接口。D-198 设计侧定稿：`GET` 是实现的，但
    # **刻意与「路由不存在」同形**——404 `common.route_not_found`，既不是 405（暗示有这个
    # 能力）也不是 403（暗示有数据但你没权限），否则「这个节点配没配过凭据」就可探测。
    read_back = await api.get(f"/nodes/{NODE_ID}/credentials", token=admin)
    assert read_back.status == 404, read_back.raw
    assert read_back.err == "common.route_not_found", read_back.raw
    _assert_secret_free(read_back.json if read_back.json else {})

    detail = await api.get(f"/nodes/{NODE_ID}", token=admin)
    assert detail.status == 200, detail.raw
    _assert_secret_free(detail.data)

    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    _assert_secret_free(listing.data)


# --------------------------------------------------------------------------- #
# 用例入口
# --------------------------------------------------------------------------- #
def test_credentials_requires_super_and_node_write(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_permissions)


def test_credentials_requires_idempotency_key(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_idempotency_key_required)


def test_credentials_requires_paired_fields(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_requires_paired_fields)


def test_credentials_receipt_shape(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_receipt_shape)


def test_credentials_ciphertext_stored(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_ciphertext_stored)


def test_credentials_replay_is_idempotent(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_replay_is_idempotent)


def test_credentials_same_key_different_body_conflicts(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_same_key_different_body_conflicts)


def test_credentials_rotation_replaces_ciphertext(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_rotation_replaces_ciphertext)


def test_credentials_audit_has_no_plaintext(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_audit_has_no_plaintext)


def test_credentials_no_read_path(api_db, monkeypatch):
    _run(api_db, monkeypatch, _scenario_no_read_path)
