"""`POST /operators/{op}/publish`——tested → published（契约 §8.3.1、§9.3.1）。

报告必须绑定同版本的代码/参数/form/rows_effect 与 schema/sample 摘要，失配一律
`409 operator.test_stale`（拿旧报告发布新代码是最典型的越权尝试）。
仅 super，非 super → `403 operator.forbidden`（权限门只做 read 粗筛，见 operator.py）。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.operator import operator as operator_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "operator"
PERM_EDIT = "operator.code.manage"

__all__ = ["OperatorPublishHandler", "ROUTES"]


class OperatorPublishHandler(ApiHandler):
    """`POST /operators/{op}/publish`。"""

    required_perms = {"POST": ("operator", "update")}

    async def post(self, op: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await operator_service.publish_operator(
                conn, self.current_user, op, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/operators/{op}/publish",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.operator_present(self.db, self.current_user, op),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/operators/([^/]+)/publish", OperatorPublishHandler),
]
