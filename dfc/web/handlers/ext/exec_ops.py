"""执行写操作（契约 §8.5 / §9.5）：重试、补数、单 step 重算。

三者都会创建**新的 execution**（`parent_id` 指回原执行、新 trace），绝不在原地
重新派发，也不推进原执行的 task_state 水位。三者都要求 `Idempotency-Key`。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.auth import audit
from dfc.services.exec import execution
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

PERM_GROUP = "runtime"
PERM_ACTION = "execution.recovery"


class ExecutionRetryHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/retry`：创建重试执行。"""

    required_perms = {"POST": ("runtime_monitor", "recovery")}

    async def post(self, execution_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn):
            payload = await execution.retry_execution(conn, self.current_user, execution_id)
            return 201, payload

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/retry",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.execution_visible(self.db, self.current_user, execution_id),
        )
        await audit.record_for(
            self.db,
            self.current_user,
            "重试执行",
            execution_id,
            ip=self.client_ip,
        )
        self.write_json(result.data, status=result.status)


class ExecutionBackfillHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/backfill`：按时间窗补数（左闭右开 [from, to)）。"""

    required_perms = {"POST": ("runtime_monitor", "recovery")}

    async def post(self, execution_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)
        from_value = request_body.get("from")
        to_value = request_body.get("to")

        async def action(conn):
            payload = await execution.backfill_execution(
                conn,
                self.current_user,
                execution_id,
                from_value=from_value,
                to_value=to_value,
            )
            return 201, payload

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/backfill",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.execution_visible(self.db, self.current_user, execution_id),
        )
        await audit.record_for(
            self.db,
            self.current_user,
            "补数执行",
            execution_id,
            ip=self.client_ip,
        )
        self.write_json(result.data, status=result.status)


class ExecutionRerunHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/steps/{step}/rerun`：冻结 step 及下游闭包后重算。"""

    required_perms = {"POST": ("runtime_monitor", "recovery")}

    async def post(self, execution_id: str, step_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn):
            payload = await execution.rerun_step(conn, self.current_user, execution_id, step_id)
            return 201, payload

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/steps/{step_id}/rerun",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.execution_visible(self.db, self.current_user, execution_id),
        )
        await audit.record_for(
            self.db,
            self.current_user,
            "重算 step",
            f"{execution_id}/{step_id}",
            ip=self.client_ip,
        )
        self.write_json(result.data, status=result.status)


ROUTES = [
    (API_PREFIX + r"/executions/([^/]+)/retry", ExecutionRetryHandler),
    (API_PREFIX + r"/executions/([^/]+)/backfill", ExecutionBackfillHandler),
    (API_PREFIX + r"/executions/([^/]+)/steps/([^/]+)/rerun", ExecutionRerunHandler),
]
