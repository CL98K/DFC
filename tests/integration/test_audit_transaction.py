"""权限/账号变更的审计与业务写**同一 PG 事务**（契约 §9.9.1 末段）。

契约逐字：「同一 PG 事务锁资产/空间/用户及依赖闭包，重验权限、成员、CAS 与状态，
提交父子记录、pin 增减、权限版本、审计、幂等结果；一致锁序按实体类型+ID。」

改造前 `dfc/web/handlers/ext/admin.py` 的六个权限/账号处理器是在 service 返回之后、
用另一条连接（`self.db.execute` 自带事务）写 `dfc_audit`：业务先提交、审计后写，
审计写失败就留下「权限/账号已改但没有审计」的窗口，正是契约要堵的口子。现在审计在
service 自己的事务里用 `audit_service.record_for(..., conn=conn)` 落库，业务回滚则
审计一并回滚。

覆盖：

* `POST /roles` 成功后审计行存在，且 `account/name/role/user_id/target/result/ip` 与
  操作者、与操作对象一致；
* 陈旧 `expected_permission_revision` 触发 409 时**不留审计行、也不留业务行**
  （「同事务」的关键证据：审计没有先于业务提交）；
* `DELETE /users/{id}` 成功后审计行存在，`target` 即被删账号 id；
* 注入审计写入异常时整笔业务回滚：没有角色行、审计行数不变、连接池未中毒
  （后续请求仍能正常写业务+审计）。
"""

from __future__ import annotations

import json
import re
import uuid

import pytest

import support

from dfc.common import timeutil
from dfc.services.auth import accounts as accounts_service
from dfc.store.pg import Database

#: `dfc_audit.ts` 由 `dfc.common.timeutil.fmt()` 落库，与展示层同一格式。
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

AUDIT_COLUMNS = "id, ts, user_id, account, name, role, action, target, result, ip"


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict]:
    db = Database(dsn, name="test-audit-tx-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _audits(dsn: str, action: str) -> list[dict]:
    return await _fetch_all(
        dsn, f"SELECT {AUDIT_COLUMNS} FROM dfc_audit WHERE action = %s ORDER BY id", (action,)
    )


async def _audit_count(dsn: str) -> int:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_audit")
    return len(rows)


def _role_key(prefix: str) -> str:
    """角色键须匹配 `^[a-z][a-z0-9_]{1,31}$`。"""
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


async def _operator(api: support.Api, token: str) -> dict:
    me = await api.get("/auth/me", token=token)
    assert me.status == 200, me.json
    return me.json["data"]


# --------------------------------------------------------------- 落点①：POST /roles


def test_role_create_audit_in_same_transaction(api_db: str) -> None:
    """`POST /roles` 成功 → 审计行与角色行一起出现，且字段与操作者一致。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            operator = await _operator(api, token)
            key = _role_key("aud_role")
            name = "审计角色"

            created = await api.post(
                "/roles",
                token=token,
                body={
                    "key": key,
                    "name": name,
                    "expected_permission_revision": await api.permission_revision(token),
                },
            )
            assert created.status == 201, created.json
            assert created.json["data"]["key"] == key

            rows = await _audits(api_db, "新建角色")
            assert len(rows) == 1, rows
            row = rows[0]
            # 目标文本与改造前 handler 逐字一致：`{name}（{key}）`
            assert row["target"] == f"{name}（{key}）"
            assert row["result"] == "ok"
            # 操作者四要素来自 `current_user`，不是请求体
            assert row["account"] == operator["account"]
            assert row["name"] == operator["name"]
            assert row["role"] == operator["role"]
            assert row["user_id"] == operator["id"]
            assert row["ip"], "审计要带客户端 IP"
            # 0037（D-112）后 `dfc_audit.ts` 是 TIMESTAMPTZ，直查拿到 datetime；
            # 契约出参仍是 `YYYY-MM-DD HH:MM:SS`，故先按公共入口归一再校形。
            assert TIME_RE.match(timeutil.fmt(row["ts"])), row["ts"]

    support.run(_main)


# ------------------------------------------------- 落点②：CAS 冲突时审计一并回滚


def test_stale_revision_rolls_back_audit(api_db: str) -> None:
    """陈旧 `expected_permission_revision` → 409，且审计行数不变、无残留角色行。

    这是「同一个事务」的证据：改造前审计走另一条连接、在 service 返回之后写，冲突请求
    本就不会写审计；但只要审计**先**落库再被业务回滚，就会看到 409 却多出一行审计。
    这里先做一笔成功写入把权限版本推高，再用旧的基线提交，确保命中真实的陈旧分支。
    """

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            stale = await api.permission_revision(token)

            first = await api.post(
                "/roles",
                token=token,
                body={
                    "key": _role_key("aud_cas_ok"),
                    "name": "先建一个",
                    "expected_permission_revision": stale,
                },
            )
            assert first.status == 201, first.json
            revision_now = await api.permission_revision(token)
            assert revision_now != stale, "写操作必须推高权限版本，否则这个用例不成立"

            before = await _audit_count(api_db)
            conflict_key = _role_key("aud_cas_bad")
            failed = await api.post(
                "/roles",
                token=token,
                body={
                    "key": conflict_key,
                    "name": "陈旧基线",
                    "expected_permission_revision": stale,
                },
            )
            assert failed.status == 409, failed.json
            assert failed.json["err"] == "permission.version_conflict"

            assert await _audit_count(api_db) == before, "冲突请求不得留下审计行"
            assert await _audits(api_db, "新建角色") != [], "前一笔成功写入的审计必须还在"
            leftover = await _fetch_all(
                api_db, "SELECT key FROM dfc_role WHERE key = %s", (conflict_key,)
            )
            assert leftover == [], "冲突请求不得留下角色行"

    support.run(_main)


# -------------------------------------------------------- 落点③：DELETE /users/{id}


def test_delete_user_audit_in_same_transaction(api_db: str) -> None:
    """`DELETE /users/{id}` 成功 → 账号行消失，同时留下一行「删除账号」审计。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            operator = await _operator(api, token)
            account = f"auddel_{uuid.uuid4().hex[:8]}"

            created = await api.create_user(token, account, role="normal")
            assert created.status == 201, created.json
            user_id = created.json["data"]["user"]["id"]

            removed = await api.delete(
                f"/users/{user_id}",
                token=token,
                body={"expected_permission_revision": await api.permission_revision(token)},
            )
            assert removed.status == 200, removed.json

            rows = await _fetch_all(
                api_db,
                f"SELECT {AUDIT_COLUMNS} FROM dfc_audit"
                " WHERE action = %s AND target = %s ORDER BY id",
                ("删除账号", user_id),
            )
            assert len(rows) == 1, rows
            row = rows[0]
            # 改造前 handler 的 target 就是路径参数 user_id
            assert row["target"] == user_id
            assert row["result"] == "ok"
            assert row["account"] == operator["account"]
            assert row["role"] == operator["role"]
            assert row["user_id"] == operator["id"]
            assert row["ip"], "审计要带客户端 IP"

            # 业务确实提交了（同事务的另一半）
            assert await _fetch_all(api_db, "SELECT id FROM dfc_user WHERE id = %s", (user_id,)) == []

    support.run(_main)


# ---------------------------------------- 落点④：审计写失败 → 整笔业务回滚（强证据）


def test_audit_failure_rolls_back_business(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """审计写入抛错时，角色创建必须整体回滚，且不污染连接池。"""

    class _ExplodingAudit:
        """替身：只让 `accounts` 里的审计写入炸掉，其它审计路径不动。"""

        @staticmethod
        async def record_for(*args: object, **kwargs: object) -> None:
            raise RuntimeError("审计写入失败（测试注入）")

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            revision = await api.permission_revision(token)
            before = await _audit_count(api_db)
            role_audits_before = len(await _audits(api_db, "新建角色"))
            broken_key = _role_key("aud_boom")

            monkeypatch.setattr(accounts_service, "audit_service", _ExplodingAudit)
            try:
                failed = await api.post(
                    "/roles",
                    token=token,
                    body={
                        "key": broken_key,
                        "name": "审计炸了",
                        "expected_permission_revision": revision,
                    },
                )
            finally:
                monkeypatch.undo()

            assert failed.status == 500, failed.json
            assert failed.json["err"] == "common.internal_error"
            # 内部异常文本不得外泄（契约 §7 错误体）
            assert "审计写入失败" not in json.dumps(failed.json, ensure_ascii=False)

            # 业务回滚：没有角色行
            assert (
                await _fetch_all(api_db, "SELECT key FROM dfc_role WHERE key = %s", (broken_key,))
                == []
            ), "审计失败必须让同一事务里的角色插入一起回滚"
            # 审计也没留下（它本来就在同一个事务里）
            assert await _audit_count(api_db) == before

            # 连接池未被污染：失败之后同一进程里再写一次仍能业务+审计一起提交
            ok_key = _role_key("aud_after")
            ok = await api.post(
                "/roles",
                token=token,
                body={
                    "key": ok_key,
                    "name": "恢复后",
                    "expected_permission_revision": await api.permission_revision(token),
                },
            )
            assert ok.status == 201, ok.json
            assert len(await _audits(api_db, "新建角色")) == role_audits_before + 1

    support.run(_main)
