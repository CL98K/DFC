"""第 55 条的运行时证据：撤权后立即失效 + 并发追加下四段查询同源。

单测（`tests/unit/test_audit_stats.py`）只钉住 SQL 口径，证明不了两件事：

1. **撤权即时性**：审计统计与列表共用 `AUDIT_READ`（`dfc/web/handlers/auth.py:160` /
   `:184`）。账号被删除后，旧 token 必须立刻 401，不能拿缓存里的权限继续读。
2. **同源快照**：`audit_stats` 在 `db.transaction()` 里 `SET TRANSACTION ISOLATION
   LEVEL REPEATABLE READ, READ ONLY`（`dfc/services/auth/audit.py:876-879`）。这里用
   真实连接 + 「第一次取数后另一条连接提交一行」的替身，验证 summary/buckets/top
   不会漂移——这正是台账里挂着的 UNRUN。
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import timedelta

import psycopg
import psycopg.rows

import support

from dfc.common import timeutil
from dfc.services.auth import audit

PASSWORD = "Passw0rd#2026"
READY_PASSWORD = "Passw0rd#2026x"


def _run(dsn: str, body):
    async def wrapper():
        async with support.running_api(dsn) as api:
            return await body(api)

    return support.run(lambda: wrapper())


def test_revoked_account_loses_audit_read_immediately(api_db: str) -> None:
    """账号被删后，同一 token 的 `/audits/stats` 必须立刻 401（不认旧会话）。

    `auditor` 是内置角色，契约 §9.9 明确不可删、不可改角色（`user.role_locked`），
    所以「运行时撤权」用可删账号来演：先证明它正常可读（200），再删除账号，
    断言旧 token 立刻 401——权限/会话不是缓存在 token 里的快照。
    """

    dsn = api_db

    async def scenario(api: support.Api) -> None:
        # 引导超管首登同样处于强制改密态；`ready_token()` 会改成
        # `ADMIN_READY_PASSWORD` 并返回可直接调业务接口的 token。
        admin = await api.ready_token()
        created = await api.create_user(
            admin, "aud_stats_aud", role="normal", password=PASSWORD
        )
        assert created.status == 201, created.raw
        # 契约 `POST /users` 的 201 体是 `{"id": ...}`（部分历史版本包一层 `user`）。
        node = created.data.get("user") or created.data
        user_id = node["id"]

        # 首登必须改密（`auth.must_change_password`）；服务端拒绝与旧口令相同
        # （`dfc/services/auth/service.py:257-258`），所以换一个口令再重新登录取
        # 新 token——撤权用例要的是「正常可读」基线。
        token = await api.login_token("aud_stats_aud", PASSWORD)
        changed = await api.put(
            "/auth/password",
            token=token,
            body={"old_password": PASSWORD, "new_password": READY_PASSWORD},
        )
        assert changed.status in (200, 204), changed.raw
        token = await api.login_token("aud_stats_aud", READY_PASSWORD)
        first = await api.get("/audits/stats", token=token)
        assert first.status == 200, first.raw

        revision = await api.permission_revision(admin)
        removed = await api.delete(
            f"/users/{user_id}",
            token=admin,
            body={"expected_permission_revision": revision},
        )
        assert removed.status == 200, removed.raw

        again = await api.get("/audits/stats", token=token)
        assert again.status == 401, again.raw

    _run(dsn, scenario)


async def _insert(dsn: str, action: str) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, row_factory=psycopg.rows.dict_row) as conn:
        await conn.execute(
            "INSERT INTO dfc_audit(ts, account, name, role, action, result)"
            " VALUES (now(), 'admin', '管理员', 'super', %s, %s)",
            (action, audit.RESULT_OK),
        )
        await conn.commit()


class _Yielding:
    """游标替身：第一次 `fetchall` 之后，另一条连接提交一行新审计。"""

    def __init__(self, cursor, owner: "_SnapProxy") -> None:
        self._cursor = cursor
        self._owner = owner

    async def execute(self, sql, params=()):
        return await self._cursor.execute(sql, params)

    async def fetchall(self):
        rows = await self._cursor.fetchall()
        await self._owner.interleave()
        return rows

    async def fetchone(self):
        row = await self._cursor.fetchone()
        await self._owner.interleave()
        return row


class _SnapProxy:
    """把一条已开 REPEATABLE READ 只读事务的连接交给 `audit_stats`。"""

    def __init__(self, conn, interleave) -> None:
        self._conn = conn
        self._interleave = interleave
        self._fired = False

    async def interleave(self) -> None:
        if self._fired:
            return
        self._fired = True
        await self._interleave()

    @asynccontextmanager
    async def cursor(self):
        async with self._conn.cursor() as cursor:
            yield _Yielding(cursor, self)


def test_concurrent_append_does_not_drift_between_queries(api_db: str) -> None:
    """读到一半有人追加：四段查询必须仍来自同一快照，且桶数守恒。"""

    dsn = api_db

    async def body() -> None:
        for action in ("登录", "登录", "导出"):
            await _insert(dsn, action)

        async with await psycopg.AsyncConnection.connect(dsn, row_factory=psycopg.rows.dict_row) as conn:
            await conn.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            proxy = _SnapProxy(conn, lambda: _insert(dsn, "并发追加"))
            # 窗口闭区间按秒取整：`fmt()` 截掉微秒，刚写入的行会落在 `date_to` 之后。
            until = timeutil.now() + timedelta(seconds=5)
            result = await audit.audit_stats(
                proxy,
                date_from=timeutil.fmt(until - timedelta(hours=1)),
                date_to=timeutil.fmt(until),
                granularity="hour",
            )
            assert proxy._fired, "替身没有在查询中途追加，用例失去意义"

        buckets = result["buckets"]
        assert sum(int(b["count"]) for b in buckets) == result["summary"]["total"]
        assert result["summary"]["total"] == 3, result
        assert all(a["action"] != "并发追加" for a in result["summary"]["top_actions"])

        async with await psycopg.AsyncConnection.connect(dsn) as check:
            async with check.cursor() as cursor:
                await cursor.execute("SELECT count(*) FROM dfc_audit")
                assert (await cursor.fetchone())[0] == 4

    support.run(lambda: body())
