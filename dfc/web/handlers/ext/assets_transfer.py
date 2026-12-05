"""跨空间转移 / 责任移交 / 离职移交处理器（接口契约 §9.9.3）。

**权限声明为什么全写 `auth_only_methods`。** 契约 §8.10 给这几条路由标的权限是
锁定动作 `workspace.manage` / `identity.manage`（§9.9.1：服务端锁定、仅内置 super）
**且**账号仍是内置 super 的联合断言。
`required_perms` 一条三元组只能表达前半句，写进去等于把「普通角色只要有 full
就能离职移交」变成合法，所以处理器只声明「此处只要求登录」，联合判定落在
`dfc.services.workspace.transfer` 的 `scope.assert_super(user)`（每个入口第一行）。
多维授权（源/目标空间的成员身份、逐资产动作权限）同理必须在服务层判——处理器
看不到 body 里的 `source_workspace_id` / `target_workspace_id`。

**幂等。** 三个 POST 都会产生实体或计划，一律要求 `Idempotency-Key`；
`GET /users/{uid}/offboarding` 无副作用，不走幂等。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.workspace import transfer
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

__all__ = [
    "AssetTransferValidateHandler",
    "AssetTransferHandler",
    "OwnershipTransferHandler",
    "UserOffboardingHandler",
    "ROUTES",
]


class AssetTransferValidateHandler(ApiHandler):
    """`POST /api/v1/asset-transfers/validate`（只预演，不落库，不需要 Idempotency-Key）。"""

    auth_only_methods = frozenset({"POST"})

    async def post(self) -> None:
        payload = idempotency.strip_body_key(self.body_json())
        data = await transfer.validate_transfer(self.db, self.current_user, payload)
        self.write_json(data)


class AssetTransferHandler(ApiHandler):
    """`POST /api/v1/asset-transfers`（落 `planned` 计划并原子复制成新 ID）。"""

    auth_only_methods = frozenset({"POST"})

    async def post(self) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await transfer.apply_transfer(
                conn, self.current_user, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/asset-transfers",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class OwnershipTransferHandler(ApiHandler):
    """`POST /api/v1/workspaces/{wid}/ownership-transfers`（只换责任人）。"""

    auth_only_methods = frozenset({"POST"})

    async def post(self, workspace_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await transfer.transfer_ownership(
                conn, self.current_user, workspace_id, payload, ip=self.client_ip
            )

        # 幂等键的作用域要带上空间：否则同一把 key 在另一个空间会被判成内容冲突。
        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/workspaces/{workspace_id}/ownership-transfers",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class UserOffboardingHandler(ApiHandler):
    """`GET|POST /api/v1/users/{uid}/offboarding`（同一模式的多方法必须同一个类）。"""

    auth_only_methods = frozenset({"GET", "POST"})

    async def get(self, user_id: str) -> None:
        data = await transfer.get_offboarding(self.db, self.current_user, user_id)
        self.write_json(data)

    async def post(self, user_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await transfer.offboard_user(
                conn, self.current_user, user_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/users/{user_id}/offboarding",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.account_present(self.db, user_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/asset-transfers/validate", AssetTransferValidateHandler),
    (r"/api/v1/asset-transfers", AssetTransferHandler),
    (r"/api/v1/workspaces/([^/]+)/ownership-transfers", OwnershipTransferHandler),
    (r"/api/v1/users/([^/]+)/offboarding", UserOffboardingHandler),
]