"""`POST /flows/{id}/publish`——旧别名，内部归一到 release（契约 §5.3、§8.4、§9.4）。

契约 §9.4 `:1003`：`/publish` 与 `/release` **完全同义**，回同一个 6 键 DTO
`{release, build_status:"succeeded", promoted_at:null, publication_operation_id,
operation_url, snapshot_schema_version}` + `message`。**这是破坏性形状变更**：旧形状
`{release, status, owner, ts, steps}` 已按契约废弃，已上线页面需读 `release` +
`publication_operation_id`。

- 业务逻辑与 `/release` **完全相同**（同一份 `release.request_release`，同一事务冻结
  候选快照 + 建 §9.11 发布操作，**不切线上指针**）；
- 幂等键的 `canonical_path` 也归一到 `/flows/{id}/release`——否则用户在两个路径上
  用同一个 `Idempotency-Key` 会各冻结一次 release，与 §5.3「旧 publish 别名归一到
  release」的要求相悖。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.release import release as release_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "flow"
PERM_RELEASE = "flow.publish"

__all__ = ["FlowPublishHandler", "ROUTES"]


class FlowPublishHandler(ApiHandler):
    """`POST /flows/{id}/publish`（旧别名）。"""

    required_perms = {"POST": ("flow", "publish")}

    async def post(self, flow_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await release_service.request_publish(
                conn, self.current_user, flow_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/release",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/flows/([^/]+)/publish", FlowPublishHandler),
]