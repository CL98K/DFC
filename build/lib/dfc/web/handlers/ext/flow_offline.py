"""`POST /flows/{id}/offline`——流程下线（契约 §8.4、§9.4）。

语义：`published → offline`。同步把**当前 release** 置 `offline` 并记 `offline_at`；
历史 release 不动（已发布 release 不可变）。正在跑的执行不受影响——运行时用的是冻结
快照，本接口不碰任何执行行。

已下线再点一次是状态机冲突：409 `flow.already_offline`（不是幂等 200）。

下线是 intent，按契约 §8 前言 / §5.3 必须带 `Idempotency-Key`：同一个键重试得到的是
**首次受理结果的重放**（不重跑状态机，因此不会变成 409）；换键才会撞上状态机冲突。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.release import release as release_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "flow"
PERM_RELEASE = "flow.publish"

__all__ = ["FlowOfflineHandler", "ROUTES"]


class FlowOfflineHandler(ApiHandler):
    """`POST /flows/{id}/offline`。"""

    required_perms = {"POST": ("flow", "publish")}

    async def post(self, flow_id: str) -> None:
        body = self.body_json()  # 下线不需要额外入参，但仍按 §5.3 取幂等键
        key = idempotency.extract_key(self, body)
        payload_body = idempotency.strip_body_key(body)

        async def action(conn):
            # request_offline 已经是 conn-first：直接在幂等事务里跑状态机。
            status, data = await release_service.request_offline(
                conn, self.current_user, flow_id, ip=self.client_ip
            )
            return status, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/offline",
            key=key,
            request_body=payload_body,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        # 契约 §2.1：成功信封的 `message` 恒为 "ok"；「release vX 已下线」由服务层放在
        # data 里（`dfc/services/release/release.py`），不再提升到信封。
        self.write_json(result.data, status=result.status)


ROUTES = [
    (r"/api/v1/flows/([^/]+)/offline", FlowOfflineHandler),
]