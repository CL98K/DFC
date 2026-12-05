"""审计结构化变更摘要 `change_summary`（D-189）的集成测试。

设计依据：

- 《数织云DFC架构设计》`:4094` 的 `dfc_audit` DDL 要求
  `change_summary JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(change_summary) = 'object')`；
  `:3934`、`:4098` 把命令正文与结果预览的唯一落点定在 `dfc_audit`，因此这一列必须是
  **结构化对象**，而 `masked_summary TEXT`（迁移 0033）只能放一行人读摘要。
- 《接口契约》§9.8 `:1415` 已把 `GET /audits` 的 `change_summary` 定义为「仅允许白名单
  字段的脱敏 before/after 摘要」——那是**给人和列表看的文本**。本文件按此口径断言：
  DTO 的 `change_summary` 仍是字符串（既有前端与设置域审计都按文本消费），结构化快照
  另走 `change_detail`（对象，无快照时 `{}`）。
- `docs/impl/文档与实现差异.md` D-189：迁移 0062 加列 + `jsonb_typeof` CHECK；写入路径
  两列同填；**不删** `masked_summary`；读取端补键。
- 写入前的脱敏是**兜底**而不是写入许可：凭据、口令、密文、nonce、key_id、DSN 一律
  不进审计（`dfc/services/auth/audit.py::masked_change_summary`）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import psycopg
import pytest
import support
from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.services.auth import audit
from dfc.store.pg import Database

#: 私密字面量：只允许出现在**请求 / 进程内存**里，任何响应、审计行、结构化摘要都不许有。
SECRET_PASSWORD = "AuditChange!2026aa"
SECRET_USERNAME = "ops-audit-change"
SECRET_CIPHER = "v1:audit-seeded-envelope"

NODE_ID = "node-audit-change"


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="dfc-test-audit-change", min_size=1, max_size=2)
        await db.open()
        try:
            async with support.running_api(api_db) as api:
                await scenario(api, db)
        finally:
            await db.close()

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-audit-change-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-audit-change-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _seed_node(dsn: str, node_id: str = NODE_ID) -> str:
    """种一行活跃节点：只为了有目标可替换凭据，不经过登记接口。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, quota_source, quota_revision,"
        " running, version, registered_at, os, arch, install_dir, ssh_port,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'pending', 1, 'cpu_default', 0, 0, '1.0.0', %s, 'linux',"
        " 'amd64', '/opt/dfc/nats', 22, %s, %s)",
        (node_id, node_id, "10.9.9.1", timeutil.now(), SECRET_CIPHER, SECRET_CIPHER),
    )
    return node_id


def _find(items: list[dict[str, Any]], action: str) -> dict[str, Any]:
    for row in items:
        if row.get("action") == action:
            return row
    raise AssertionError(f"审计里没有「{action}」：{json.dumps(items, ensure_ascii=False)[:800]}")


# --------------------------------------------------------------------------- #
# 1. 脱敏器：敏感键连键带值丢弃、只留一层、规模超限整条丢
# --------------------------------------------------------------------------- #
def test_masked_change_summary_drops_secrets_and_limits_size() -> None:
    """`masked_change_summary` 是写库前的唯一脱敏关口（`record()` 内部同样过一遍）。"""
    clean = audit.masked_change_summary(
        {
            "fields": ["账号", "口令"],
            "revision_before": 1,
            "revision_after": 2,
            "password": SECRET_PASSWORD,
            "username": SECRET_USERNAME,
            "cred_cipher": SECRET_CIPHER,
            "token": "abc",
            "dsn": "postgres://user:pw@host/db",
            "nonce": "n-1",
            "key_id": "k1",
            "note": "长" * 20000,
        }
    )

    assert clean["fields"] == ["账号", "口令"]
    assert clean["revision_before"] == 1 and clean["revision_after"] == 2
    for banned in ("password", "username", "cred_cipher", "token", "dsn", "nonce", "key_id"):
        assert banned not in clean, clean
    # 过长的普通文本按上限截断（上限按命令正文口径），而不是整条丢弃
    assert len(clean["note"]) == audit.CHANGE_SUMMARY_TEXT

    text = json.dumps(clean, ensure_ascii=False)
    assert SECRET_PASSWORD not in text and SECRET_USERNAME not in text and SECRET_CIPHER not in text

    # 形状不对：None / 空 / 非对象 → 空对象（与列默认值一致）
    assert audit.masked_change_summary(None) == {}
    assert audit.masked_change_summary({}) == {}
    assert audit.masked_change_summary([("a", 1)]) == {}

    # 只保留一层嵌套；第二层整段丢弃
    assert audit.masked_change_summary({"outer": {"ok": "v", "deep": {"x": 1}}}) == {
        "outer": {"ok": "v"}
    }

    # 序列化后超过上限（65536 字符）整条丢弃，不写半截 JSON
    oversized = {f"k{index}": ["x" * 200] * 20 for index in range(20)}
    assert len(json.dumps(oversized)) > audit.CHANGE_SUMMARY_MAX
    assert audit.masked_change_summary(oversized) == {}

    # 取值本身含敏感片段：不留原文，但也不静默丢空——留「已按脱敏规定丢弃」的占位
    secret_command = f"mysql -uroot --password={SECRET_PASSWORD} restart"
    redacted = audit.masked_change_summary({"command": secret_command, "bytes": len(secret_command)})
    assert redacted == {
        "command": {
            "redacted": True,
            "reason": "contains_secret",
            "bytes": len(secret_command.encode("utf-8")),
        },
        "bytes": len(secret_command),
    }, redacted
    assert SECRET_PASSWORD not in json.dumps(redacted, ensure_ascii=False)


# --------------------------------------------------------------------------- #
# 2. 写入 + 读取：DTO 同时有文本摘要与新键 change_detail
# --------------------------------------------------------------------------- #
def test_record_persists_change_summary_and_dto_exposes_change_detail(api_db: str) -> None:
    """`record(change_summary=...)` 落 JSONB；`GET /audits` 暴露 `change_detail` 对象。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        await audit.record(
            db,
            account="ops",
            name="运维",
            role="super",
            action="测试结构化摘要",
            target="目标-1",
            target_kind="node",
            target_id=NODE_ID,
            before_revision=3,
            after_revision=4,
            change_summary={
                "fields": ["账号"],
                "revision_before": 3,
                "revision_after": 4,
                "password": SECRET_PASSWORD,
                "username": SECRET_USERNAME,
            },
        )

        logs = await api.get("/audits", token=token)
        assert logs.status == 200, logs.raw
        row = _find(logs.data["items"], "测试结构化摘要")
        assert row["change_detail"] == {
            "fields": ["账号"],
            "revision_before": 3,
            "revision_after": 4,
        }, row
        # 契约 :1415：文本摘要仍是字符串，既有前端不必区分两种类型
        assert isinstance(row["change_summary"], str), row
        text = json.dumps(row, ensure_ascii=False)
        assert SECRET_PASSWORD not in text and SECRET_USERNAME not in text, text

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. 没有结构化快照的历史行：change_detail 是空对象，不是缺键也不是 null
# --------------------------------------------------------------------------- #
def test_change_detail_is_empty_object_without_structured_summary(api_db: str) -> None:
    """只有文本摘要的行：`change_summary` 有值、`change_detail` 是 `{}`（前端据此不渲染）。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        await audit.record(
            db,
            account="ops",
            name="运维",
            role="super",
            action="测试仅文本摘要",
            target="目标-2",
            masked_summary=audit.masked_summary({"status": "enabled"}),
        )

        logs = await api.get("/audits", token=token)
        assert logs.status == 200, logs.raw
        row = _find(logs.data["items"], "测试仅文本摘要")
        assert row["change_summary"], row
        assert row["change_detail"] == {}, row
        assert isinstance(row["change_detail"], dict), row

        stored = await _fetch_all(
            api_db, "SELECT change_summary FROM dfc_audit WHERE action = %s", ("测试仅文本摘要",)
        )
        assert stored and stored[0]["change_summary"] == {}, stored

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 端到端：替换节点凭据那条真实审计带结构化快照，且不含秘密
# --------------------------------------------------------------------------- #
def test_credentials_rotation_audit_carries_structured_summary(api_db: str) -> None:
    """D-189 指定的真实接入点：`replace_credentials` 的审计只记字段类别与版本号。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        await _seed_node(api_db)

        resp = await api.put(
            f"/nodes/{NODE_ID}/credentials",
            token=token,
            body={"username": SECRET_USERNAME, "password": SECRET_PASSWORD},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert resp.status == 200, resp.raw

        rows = await _fetch_all(
            api_db,
            "SELECT action, target, result, masked_summary, change_summary,"
            " before_revision, after_revision FROM dfc_audit WHERE target_id = %s",
            (NODE_ID,),
        )
        assert len(rows) == 1, rows
        row = rows[0]
        assert row["result"] == "ok", row
        assert row["change_summary"] == {
            "fields": ["账号", "口令"],
            "revision_before": 0,
            "revision_after": 1,
        }, row
        assert row["before_revision"] == 0 and row["after_revision"] == 1, row

        # 秘密与密文形态都不许出现在审计行里（任何列、任何文本）
        text = json.dumps({key: str(value) for key, value in row.items()}, ensure_ascii=False)
        for secret in (SECRET_PASSWORD, SECRET_USERNAME, SECRET_CIPHER):
            assert secret not in text, text
        assert "password" not in text.lower(), text

        # 同一事实经接口读取也一致：change_detail 是对象、文本摘要仍为空字符串
        logs = await api.get("/audits", token=token)
        assert logs.status == 200, logs.raw
        listed = _find(logs.data["items"], row["action"])
        assert listed["change_detail"] == row["change_summary"], listed
        assert listed["change_summary"] == "", listed

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. 迁移 0062 的两条硬约束：默认空对象、只收 JSON 对象
# --------------------------------------------------------------------------- #
def test_change_summary_column_defaults_to_object_and_rejects_non_object(api_db: str) -> None:
    """`NOT NULL DEFAULT '{}'` + `jsonb_typeof = 'object'`：数组/标量必须被库拒绝。"""

    async def scenario(_api: support.Api, _db: Database) -> None:
        # 不写该列：拿到默认空对象（存量行由 DEFAULT 补齐，不做 UPDATE 回填）
        await _execute(
            api_db,
            "INSERT INTO dfc_audit (ts, account, name, role, action, result)"
            " VALUES (%s, 'ops', '运维', 'super', '测试默认值', 'ok')",
            (timeutil.now(),),
        )
        rows = await _fetch_all(
            api_db, "SELECT change_summary FROM dfc_audit WHERE action = '测试默认值'"
        )
        assert rows and rows[0]["change_summary"] == {}, rows

        # 非对象一律拒绝
        with pytest.raises(psycopg.errors.CheckViolation):
            await _execute(
                api_db,
                "INSERT INTO dfc_audit (ts, account, name, role, action, result, change_summary)"
                " VALUES (%s, 'ops', '运维', 'super', '测试数组', 'ok', %s)",
                (timeutil.now(), Jsonb(["a", "b"])),
            )

        # 显式对象可写
        await _execute(
            api_db,
            "INSERT INTO dfc_audit (ts, account, name, role, action, result, change_summary)"
            " VALUES (%s, 'ops', '运维', 'super', '测试对象', 'ok', %s)",
            (timeutil.now(), Jsonb({"fields": ["账号"]})),
        )
        rows = await _fetch_all(
            api_db, "SELECT change_summary FROM dfc_audit WHERE action = '测试对象'"
        )
        assert rows and rows[0]["change_summary"] == {"fields": ["账号"]}, rows

    _run(api_db, scenario)
