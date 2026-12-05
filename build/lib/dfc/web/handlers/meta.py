"""数据源 HTTP 接口（接口契约 §8.2 路由表 / §9.2 数据源逐接口）。

权限（§9.6.5 数据级归属 + §9.9.1 统一 404）：
- 读：`datasource.read`（normal 亦可）；
- 写（连接配置变更）：`datasource.connection.manage`（normal 为 `none` → 自然 403）；
- 真实发起连接的探测：`datasource.probe`（full，auditor 恒拒绝）。

两道门都要过：动作权限（本文件的 `required_perms`）+ 空间成员（服务层
`datasource_service.visible_row` / `writable_row`）。**不可见的对象一律 404
`datasource.not_found`**，不报 403——403 本身就是「该 id 存在」的泄露（契约 §9.9.1）。

凭据只进不出：任何响应都不回传 credentials（连「已设置」都不提示），审计 target 不含凭据/DSN。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.meta import datasource as datasource_service
from dfc.services.meta import probe as probe_service
from dfc.web.handlers.base import ApiHandler

#: §9.9.1 稳定动作 ID：读数据源 `datasource.read`、连接配置变更 `datasource.connection.manage`、
#: 真实发起连接的探测 `datasource.probe`（probe 是 full，auditor 恒拒绝）。
PERM_READ = ("datasource", "read")
#: 真的会发起外部连接的入口（`POST /datasources/{id}/test`）用 maintenance 意图（契约 :745）
PERM_PROBE_EXEC = ("datasource", "probe")
PERM_MANAGE = ("datasource", "update")
def _query_text(value: object) -> str | None:
    """查询参数归一：缺失/空白/空串 → None，其余原样（`"root"` 不会被吞）。"""
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


class DatasourceListHandler(ApiHandler):
    """`GET /datasources`（数组，不套分页）/ `POST /datasources`（201）。"""

    required_perms = {"GET": PERM_READ, "POST": PERM_MANAGE}

    async def get(self) -> None:
        # 业务分类过滤（可选）：空串归一成 None。
        items = await datasource_service.list_all(
            self.db,
            user=self.current_user,
            workspace_id=_query_text(self.get_query_argument("workspace_id", None)),
            category_id=_query_text(self.get_query_argument("category_id", None)),
        )
        self.write_json(items)

    async def post(self) -> None:
        # 契约 §8 前言：产生实体的 POST 一律按 §5.3 用 Idempotency-Key 防重。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            # 服务层按 Database 写的：把同一条事务连接包成 Database 形状，
            # 让实体、审计与幂等回执一起提交或一起回滚。
            data = await datasource_service.create(
                idempotency.ConnDatabase(conn),
                keyring=self.ctx.keyring,
                user=self.current_user,
                body=payload,
                ip=self.client_ip,
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/datasources",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class DatasourceHandler(ApiHandler):
    """`GET /datasources/{id}`（含表结构）/ `PUT` / `DELETE`。"""

    required_perms = {"GET": PERM_READ, "PUT": PERM_MANAGE, "DELETE": PERM_MANAGE}

    async def get(self, ds_id: str) -> None:
        payload = await datasource_service.detail(self.db, ds_id, user=self.current_user)
        self.write_json(payload)

    async def put(self, ds_id: str) -> None:
        body = self.body_json()
        payload = await datasource_service.update(
            self.db,
            keyring=self.ctx.keyring,
            user=self.current_user,
            ds_id=ds_id,
            body=body,
            ip=self.client_ip,
        )
        self.write_json(payload)

    async def delete(self, ds_id: str) -> None:
        await datasource_service.delete(
            self.db, user=self.current_user, ds_id=ds_id, ip=self.client_ip
        )
        self.write_json(None)


class DatasourceTestHandler(ApiHandler):
    """`POST /datasources/{id}/test`：探测失败仍是 HTTP 200 + `ok:false`。

    权限（契约 :745）：「POST /datasources/{id}/test，以及确实发起连接/结构发现
    的探测任务」要求 `datasource.probe` 且 **intent=maintenance、level=full**
    （DS-P）。这里必须用 `maintenance` 而不是 `read`：本接口真的会向客户系统发起
    外部连接，auditor 恒拒绝 403 `auth.forbidden`，零外部 I/O、零状态刷新。
    授权判定在 `prepare()` 里、handler 体之前完成，因此被拒时不会打开任何连接。
    """

    required_perms = {"POST": PERM_PROBE_EXEC}

    async def post(self, ds_id: str) -> None:
        payload = await probe_service.test(
            self.db,
            keyring=self.ctx.keyring,
            user=self.current_user,
            ds_id=ds_id,
            ip=self.client_ip,
        )
        self.write_json(payload)


ROUTES = [
    (r"/api/v1/datasources", DatasourceListHandler),
    (r"/api/v1/datasources/([^/]+)", DatasourceHandler),
    (r"/api/v1/datasources/([^/]+)/test", DatasourceTestHandler),
]