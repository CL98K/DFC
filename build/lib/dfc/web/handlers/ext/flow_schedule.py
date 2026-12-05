"""`PUT|POST /flows/{id}/schedule`——流程定时调度配置（契约 §8.4、§9.4）。

乐观锁口径（§6.1 邻域）：客户端必须把上一次读到的 revision 原样放进 `If-Match`
（强 ETag `"schedule-<revision>"`）。缺失 → 428 `common.precondition_required`；
格式非法或通配符 → 400 `common.bad_param`；与库里 revision 不符 → 409
`schedule.version_conflict`。

时区与策略固定（`Asia/Shanghai` / `coalesce_latest` / `skip`），另传一律 400——这几项
一旦可配，`next_run` 与运行时的 misfire/overlap 行为就会有第三个口径。

`POST` 只是兼容早期前端，`put` 直接 `return self.post(...)`：同一个类、同一个模式。
"""

from __future__ import annotations

from dfc.services.schedule import schedule as schedule_service
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "flow"
PERM_WRITE = "flow.draft.write"

__all__ = ["FlowScheduleHandler", "ROUTES"]


class FlowScheduleHandler(ApiHandler):
    """`PUT|POST /flows/{id}/schedule`。"""

    required_perms = {
        "PUT": ("flow", "update"),
        "POST": ("flow", "update"),
    }

    async def post(self, flow_id: str) -> None:
        body = self.body_json()
        if_match = self.request.headers.get("If-Match")
        status, payload = await schedule_service.put_schedule(
            self.db, flow_id, self.current_user, body, if_match, ip=self.client_ip
        )
        self.set_header("ETag", schedule_service.schedule_etag(payload["revision"]))
        self.write_json(payload, status=status)

    def put(self, flow_id: str):
        return self.post(flow_id)


ROUTES = [
    (r"/api/v1/flows/([^/]+)/schedule", FlowScheduleHandler),
]