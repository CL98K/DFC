"""业务空间 / 成员 / 分类 / 只读引用 / 资产移动处理器（接口契约 §9.9.2）。

**权限声明为什么大多写 `auth_only_methods`。** 授权是「平台/业务模块布尔 ∩ active 空间
成员动作」两层，而 `required_perms` 只装得下一条 `(模块, 动作)` 的**模块级**判定。这些
端点的目标空间在路径与 body 里，成员动作还必须按「空间 × 模块」逐个判——那需要
workspace_id，只有服务层有。所以处理器只声明「此处只要求登录」，真正的判定在
`dfc.services.workspace.{space,classification,reference}` 里调 `perm.assert_space`。

少数端点恰好落在模块级：`GET /workspaces` 与 `GET /workspaces/{wid}` 只需要
`workspace` 平台模块的读政策，用 `required_perms` 声明即可。
"""

from __future__ import annotations

from dfc.common.errors import ApiError
from dfc.common.paging import paged
from dfc.services import idempotency
from dfc.services.workspace import classification
from dfc.services.workspace import deletion_outbox
from dfc.services.workspace import journal_service
from dfc.services.workspace import reference
from dfc.services.workspace import space
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

#: `workspace` 是平台模块（§9.9.1），动作位留空串；读政策之外一律由服务层判
#: `assert_super`（建/改/删空间、成员名单与成员写入都是 SUPER 专属）。
PERM_MODULE = "workspace"

__all__ = [
    "WorkspaceListHandler",
    "WorkspaceHandler",
    "WorkspaceDeletionHandler",
    "WorkspaceReferenceListHandler",
    "WorkspaceReferenceHandler",
    "WorkspaceMemberListHandler",
    "WorkspaceMemberHandler",
    "WorkspaceCategoryListHandler",
    "WorkspaceCategoryHandler",
    "AssetsMoveHandler",
    "ROUTES",
]


class WorkspaceListHandler(ApiHandler):
    """`GET|POST /api/v1/workspaces`（同一模式的多方法必须同一个类：Tornado 不按方法回退）。"""

    required_perms = {"GET": (PERM_MODULE, "")}
    #: 建空间是 SUPER 专属（§9.9.2 S），判定在 `space.create_workspace` 里。
    auth_only_methods = frozenset({"POST"})

    async def get(self) -> None:
        payload = await space.list_workspaces(
            self.db,
            self.current_user,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
            q=self.get_query_argument("q", None),
            status=self.get_query_argument("status", None),
            direction=self.get_query_argument("direction", None),
        )
        self.write_json(payload)

    async def post(self) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await space.create_workspace(
                conn, self.current_user, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/workspaces",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceHandler(ApiHandler):
    """`GET|PUT|DELETE /api/v1/workspaces/{wid}`。"""

    required_perms = {"GET": (PERM_MODULE, "")}
    auth_only_methods = frozenset({"PUT", "DELETE"})

    async def get(self, workspace_id: str) -> None:
        payload = await space.get_workspace(self.db, self.current_user, workspace_id)
        self.write_json(payload)

    async def put(self, workspace_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await space.update_workspace(
                conn,
                self.current_user,
                workspace_id,
                payload,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/workspaces/{workspace_id}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, workspace_id: str) -> None:
        """永久删除（§9.9.2）：请求体只用于幂等键，不接受 force/cascade。"""
        key = idempotency.extract_key(self, None)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await space.delete_workspace(
                conn,
                self.current_user,
                workspace_id,
                if_match=if_match,
                ip=self.client_ip,
                idempotency_key=key,
                request_hash=idempotency.request_hash({}),
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/workspaces/{workspace_id}",
            key=key,
            request_body={},
            action=action,
        )
        # §6.2 `:400`：只有「独立持久 + 回读校验 + PG CAS」三者完成，DELETE 才能回
        # 202。业务事务（墓碑 + outbox 冻结）已经由 `idempotency.run` 提交，确认必须
        # 在它之后做——放进 action 里会在失败时把冻结一起回滚掉。
        #
        # 重放路径也要确认，而且不能只靠首次响应「早已确认」这个假设：首次请求若在
        # 下面失败成 503，幂等行此时已随业务事务提交并存下 202 响应体（`_perform`
        # 只回滚 action 内抛出的错误），客户端拿同一个 Idempotency-Key 重试就会直接
        # 回放那条 202。所以首次与重放都调 `settle_inline`，确认没成功就仍然回 503。
        #
        # 唯一的区别是 replayed：重放时只做**只读**判定，已落定的删除（墓碑完成或空间
        # 行已带 deleted_at/本 operation）照常回放原回执；不能因为 purge 之后墓碑/outbox
        # 行消失、或现场已收尾而反过来 503——那会让客户端拿到 503 却删不掉也重试不了。
        event_id = str(getattr(result, "pending_event_id", "") or "")
        if not event_id:
            event_id = str((result.data or {}).get("operation_id") or "")
        if event_id:
            try:
                await deletion_outbox.settle_inline(
                    self.db,
                    workspace_id,
                    event_id,
                    user=self.current_user,
                    ip=self.client_ip,
                    replay=bool(getattr(result, "replayed", False)),
                )
            except journal_service.JournalUnavailable as exc:
                raise ApiError(
                    "common.not_ready",
                    "删除日志尚未确认，请稍后重试；本次删除意图已保留",
                ) from exc
            except journal_service.JournalIntegrityError as exc:
                raise ApiError(
                    "common.not_ready",
                    "删除日志校验未通过，本次删除意图已隔离待人工核对",
                ) from exc
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceDeletionHandler(ApiHandler):
    """`GET /api/v1/workspaces/{wid}/deletion`（S）：只读回报永久删除状态。"""

    auth_only_methods = frozenset({"GET"})

    async def get(self, workspace_id: str) -> None:
        payload = await space.get_deletion(self.db, self.current_user, workspace_id)
        self.write_json(payload)


class WorkspaceReferenceListHandler(ApiHandler):
    """`GET|POST /api/v1/workspaces/{wid}/references`。

    `GET` 判目标资产模块的 `read`，`POST` 判 `target_module` 的 `update`（外加源侧的
    `use` 或分类共享），两处都要 workspace 与资产，声明装不下，一律服务层判。
    """

    auth_only_methods = frozenset({"GET", "POST"})

    async def get(self, workspace_id: str) -> None:
        payload = await reference.list_references(
            self.db,
            self.current_user,
            workspace_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(payload)

    async def post(self, workspace_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await reference.create_reference(
                conn, self.current_user, workspace_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/workspaces/{workspace_id}/references",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceReferenceHandler(ApiHandler):
    """`DELETE /api/v1/workspaces/{wid}/references/{rid}`（If-Match）。"""

    auth_only_methods = frozenset({"DELETE"})

    async def delete(self, workspace_id: str, reference_id: str) -> None:
        key = idempotency.extract_key(self, None)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await reference.revoke_reference(
                conn,
                self.current_user,
                workspace_id,
                reference_id,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/workspaces/{workspace_id}/references/{reference_id}",
            key=key,
            request_body={},
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceMemberListHandler(ApiHandler):
    """`GET /api/v1/workspaces/{wid}/members`（S）。"""

    auth_only_methods = frozenset({"GET"})

    async def get(self, workspace_id: str) -> None:
        payload = await space.list_members(
            self.db,
            self.current_user,
            workspace_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(
            paged(
                payload["items"],
                payload["total"],
                payload["page"],
                payload["size"],
                revision=payload["revision"],
                etag=payload["etag"],
            )
        )


class WorkspaceMemberHandler(ApiHandler):
    """`PUT /api/v1/workspaces/{wid}/members/{uid}`（S + If-Match）。"""

    auth_only_methods = frozenset({"PUT"})

    async def put(self, workspace_id: str, user_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await space.put_member(
                conn,
                self.current_user,
                workspace_id,
                user_id,
                payload,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/workspaces/{workspace_id}/members/{user_id}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceCategoryListHandler(ApiHandler):
    """`GET|POST /api/v1/workspaces/{wid}/categories`。

    `GET` 判该方向模块的 `read`，`POST` 判 `category.manage`；两者都按空间算。
    """

    auth_only_methods = frozenset({"GET", "POST"})

    async def get(self, workspace_id: str) -> None:
        payload = await classification.list_categories(
            self.db,
            self.current_user,
            workspace_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(payload)

    async def post(self, workspace_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await classification.create_category(
                conn, self.current_user, workspace_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/workspaces/{workspace_id}/categories",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class WorkspaceCategoryHandler(ApiHandler):
    """`PUT|DELETE /api/v1/workspaces/{wid}/categories/{cid}`（If-Match）。"""

    auth_only_methods = frozenset({"PUT", "DELETE"})

    async def put(self, workspace_id: str, category_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await classification.update_category(
                conn,
                self.current_user,
                workspace_id,
                category_id,
                payload,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/workspaces/{workspace_id}/categories/{category_id}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.workspace_visible(self.db, self.current_user, workspace_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, workspace_id: str, category_id: str) -> None:
        key = idempotency.extract_key(self, None)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await classification.delete_category(
                conn,
                self.current_user,
                workspace_id,
                category_id,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/workspaces/{workspace_id}/categories/{category_id}",
            key=key,
            request_body={},
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class AssetsMoveHandler(ApiHandler):
    """`POST /api/v1/assets/move`（逐资产 `update`，服务层判）。"""

    auth_only_methods = frozenset({"POST"})

    async def post(self) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await space.move_assets(conn, self.current_user, payload, ip=self.client_ip)

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/assets/move",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/workspaces", WorkspaceListHandler),
    # 更具体的路径放前面：Tornado 按顺序匹配，`([^/]+)` 会把 deletion 当空间 id。
    (r"/api/v1/workspaces/([^/]+)/deletion", WorkspaceDeletionHandler),
    (r"/api/v1/workspaces/([^/]+)/references", WorkspaceReferenceListHandler),
    (r"/api/v1/workspaces/([^/]+)/references/([^/]+)", WorkspaceReferenceHandler),
    (r"/api/v1/workspaces/([^/]+)/members", WorkspaceMemberListHandler),
    (r"/api/v1/workspaces/([^/]+)/members/([^/]+)", WorkspaceMemberHandler),
    (r"/api/v1/workspaces/([^/]+)/categories", WorkspaceCategoryListHandler),
    (r"/api/v1/workspaces/([^/]+)/categories/([^/]+)", WorkspaceCategoryHandler),
    (r"/api/v1/workspaces/([^/]+)", WorkspaceHandler),
    (r"/api/v1/assets/move", AssetsMoveHandler),
]
