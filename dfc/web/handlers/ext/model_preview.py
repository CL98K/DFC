"""`POST /models/{id}/preview`——节点试算预览（契约 §8.3、§9.3）。

纯计算、不落库：拿节点上冻结的样例数据算一遍形状回给画布，`limit` 默认 8、上限 200。
不改 revision、不写审计、不跑用户算子代码。
"""

from __future__ import annotations

from dfc.services.model import model as model_service
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "model"
PERM_WRITE = "model.draft.write"

__all__ = ["ModelPreviewHandler", "ROUTES"]


class ModelPreviewHandler(ApiHandler):
    """`POST /models/{id}/preview`。"""

    required_perms = {"POST": ("model", "update")}

    async def post(self, model_id: str) -> None:
        body = self.body_json()
        payload = await model_service.preview(self.db, self.current_user, model_id, body)
        self.write_json(payload)


ROUTES = [
    (r"/api/v1/models/([^/]+)/preview", ModelPreviewHandler),
]
