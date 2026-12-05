"""`POST /models/{id}/publish`——发布受理（契约 §8.3、§9.3、§9.11）。

只有**受理**：同一事务里锁住 `expected_draft_revision`，冻结当前画布快照、写一条
`dfc_build_intent`，并登记 `dfc_model_version(status='building')`。真实构建由 P3
运行时按租约领取，接口不等构建完成（结果靠 `GET /models/{id}/versions` 轮询）。

§9.11 起本端点同时走发布门禁：冻结 `published` 快照并写一条 `phase=building` 的
`dfc_publication_operation`，后续 approve/grayscale/promote 都作用在该 operation 上
（`GET /publication-operations/{id}` 取 operation 身份）。**响应体是契约 §9.11 `:1598`
的五键 + §9.3 的 `message`**：`{version, build_status, build_id, operation_id,
operation_url, message}`——`operation_id` / `operation_url` 由
`publication.gate.request_model_publication` 在受理后补齐。（历史上这两个键曾因既有
集成测试做集合相等断言而缺失，§9.11 收口时已补上，测试同步按「包含」断言。）

必须带 `Idempotency-Key`（契约 §5.2）：同一键重放返回首次响应，不会重复建 intent。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.publication import gate
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

PERM_GROUP = "model"
PERM_PUBLISH = "model.publish"

__all__ = ["ModelPublishHandler", "ROUTES"]


class ModelPublishHandler(ApiHandler):
    """`POST /models/{id}/publish`。"""

    required_perms = {"POST": ("model", "publish")}

    async def post(self, model_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await gate.request_model_publication(
                conn, self.current_user, model_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/publish",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_visible(self.db, self.current_user, model_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/models/([^/]+)/publish", ModelPublishHandler),
]
