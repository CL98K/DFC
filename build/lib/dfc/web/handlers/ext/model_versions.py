"""`GET /models/{id}/versions`——版本历史（契约 §8.3、§9.3）。

数组，每项 7 键：`{version,status,owner,ts,note,fp_source,fp_package,fp_env}`；
`status ∈ building|published|grayscale|offline|failed`。发布是异步的，前端就靠这个接口
轮询 `building → published/grayscale`。
"""

from __future__ import annotations

from dfc.services.model import publish
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "model"
PERM_READ = "model.read"

__all__ = ["ModelVersionsHandler", "ROUTES"]


class ModelVersionsHandler(ApiHandler):
    """`GET /models/{id}/versions`。"""

    required_perms = {"GET": ("model", "read")}

    async def get(self, model_id: str) -> None:
        items = await publish.list_versions(self.db, self.current_user, model_id)
        self.write_json(items)


ROUTES = [
    (r"/api/v1/models/([^/]+)/versions", ModelVersionsHandler),
]
