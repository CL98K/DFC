"""release 历史与发布期落点模拟：`GET /flows/{id}/releases`、
`GET /flows/{id}/releases/{release}/layout`（契约 §8.4、§9.4）。

两个接口都**只读冻结快照**（`dfc_flow_release.snapshot_json`），不读草稿表：release 一旦
生成就不可变，历史页与模拟页看到的必须是当时冻结的那一份拓扑。

layout 是**模拟**：不读源库、不连 broker、不写任何执行记录；节点样本过期或容量不足时
`runnable=false`，页面必须写明「模拟结果与真实落点可能不一致」。
"""

from __future__ import annotations

from dfc.services.release import release as release_service
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "flow"
PERM_READ = "flow.read"

__all__ = ["FlowReleasesHandler", "ReleaseLayoutHandler", "ROUTES"]


class FlowReleasesHandler(ApiHandler):
    """`GET /flows/{id}/releases`——`[{release, status, owner, ts, steps}]`。"""

    required_perms = {"GET": ("flow", "read")}

    async def get(self, flow_id: str) -> None:
        self.write_json(await release_service.list_releases(self.db, flow_id, self.current_user))


class ReleaseLayoutHandler(ApiHandler):
    """`GET /flows/{id}/releases/{release}/layout`——发布期落点模拟。"""

    required_perms = {"GET": ("flow", "read")}

    async def get(self, flow_id: str, release: str) -> None:
        self.write_json(await release_service.release_layout(self.db, flow_id, release, self.current_user))


ROUTES = [
    (r"/api/v1/flows/([^/]+)/releases", FlowReleasesHandler),
    (r"/api/v1/flows/([^/]+)/releases/([^/]+)/layout", ReleaseLayoutHandler),
]