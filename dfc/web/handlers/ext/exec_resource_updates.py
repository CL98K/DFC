"""执行级资源更新端点（契约 §8.10 :601-603、§9.10.3）。

* `POST /executions/{id}/resource-updates`：F-W + 每项 DS-R；I（幂等） → **202** + Update DTO
* `GET  /executions/{id}/resource-updates`：E-R + 每项 DS-R → 分页列表
* `GET  /executions/{id}/resource-updates/{update_id}`：E-R + 每项 DS-R → Update DTO

`required_perms` 逐方法声明；缺声明由 `ApiHandler.prepare` 直接拒绝（默认拒绝）。
每项资源的 DS-R 与空间成员判定在服务层完成（多维授权，无法在路由声明里表达）。
"""

from __future__ import annotations

from dfc.common.paging import parse_paging
from dfc.services import idempotency
from dfc.services.exec import resource_update
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

API_PREFIX = r"/api/v1"

#: 写：受理资源更新是执行控制（§9.9.1 `execution.control`）
PERM_GROUP = "runtime"
PERM_ACTION = "execution.control"
#: 读：执行读
READ_GROUP = "runtime"
READ_ACTION = "execution.read"


class ExecutionResourceUpdatesHandler(ApiHandler):
    """受理与列表：同一模式上的 POST / GET。"""

    required_perms = {
        "POST": ("runtime_monitor", "control"),
        "GET": ("execution_log", "read"),
    }

    async def post(self, execution_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn):
            return await resource_update.accept_update(
                self.db,
                self.current_user,
                execution_id,
                request_body,
                request_digest=idempotency.request_hash(body),
                idempotency_key=key,
                trace_id=self.trace_id,
                conn=conn,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/resource-updates",
            key=key,
            request_body=body,
            action=action,
            replay_guard=replay_guards.execution_visible(self.db, self.current_user, execution_id),
        )
        self.write_json(result.data, status=result.status)

    async def get(self, execution_id: str) -> None:
        page, size = parse_paging(self)
        payload = await resource_update.list_updates(
            self.db,
            self.current_user,
            execution_id,
            page=page,
            size=size,
            trace_id=self.trace_id,
        )
        self.write_json(payload)


class ExecutionResourceUpdateHandler(ApiHandler):
    """单条更新请求。"""

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str, update_id: str) -> None:
        payload = await resource_update.get_update(
            self.db,
            self.current_user,
            execution_id,
            update_id,
            trace_id=self.trace_id,
        )
        self.write_json(payload)


ROUTES = [
    (
        API_PREFIX + r"/executions/([^/]+)/resource-updates",
        ExecutionResourceUpdatesHandler,
    ),
    (
        API_PREFIX + r"/executions/([^/]+)/resource-updates/([^/]+)",
        ExecutionResourceUpdateHandler,
    ),
]
