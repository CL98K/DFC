"""`POST /operators/{op}/offline`——published → offline（契约 §8.3.1、§9.3.1）。

已发布的 release 照跑（算子函数体在构建期内联进 model package，运行期不读算子库），
所以下线只是「新建/编辑流程不再可选」。已 offline 幂等 200，不要求 `Idempotency-Key`。
仅 super，非 super → `403 operator.forbidden`。
"""

from __future__ import annotations

from dfc.services.operator import operator as operator_service
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "operator"
PERM_EDIT = "operator.code.manage"

__all__ = ["OperatorOfflineHandler", "ROUTES"]


class OperatorOfflineHandler(ApiHandler):
    """`POST /operators/{op}/offline`。"""

    required_perms = {"POST": ("operator", "update")}

    async def post(self, op: str) -> None:
        body = self.body_json()
        status, payload = await operator_service.offline_operator(
            self.db, self.current_user, op, body, ip=self.client_ip
        )
        self.write_json(payload, status=status, message=payload.get("message", "ok"))


ROUTES = [
    (r"/api/v1/operators/([^/]+)/offline", OperatorOfflineHandler),
]
