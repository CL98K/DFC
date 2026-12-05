"""P1 管理面处理器：角色 / 账号 / 权限矩阵（契约 §8.7）。

P1 只实现鉴权与管理纵切；数据源、模型、流程等资源处理器在 P2/P3 挂回。
"""

from __future__ import annotations

import logging

from dfc.common.errors import bad_param
from dfc.services import idempotency
from dfc.services.auth import accounts, audit
from dfc.web.handlers import replay_guards

from ..auth import RoleListHandler
from ..base import ApiHandler

log = logging.getLogger(__name__)

#: 身份与角色动作（契约 §9.9.1 `identity` 组）：读、写各一条稳定动作 ID；
#: 写动作由服务端锁定为仅 super 可授予，这里只声明「要哪个动作」。
IDENTITY_READ = ("identity", "")
IDENTITY_WRITE = ("identity", "")
class RoleCreateHandler(RoleListHandler):
    """POST /api/v1/roles —— 新建自定义角色（201，含 matrix）。

    同一路径 `/roles` 在契约里由两个类分别承担 GET（`auth.RoleListHandler`）与
    POST（本类）。Tornado 的规则路由是「首个匹配即命中、不按请求方法回退」
    （`tornado.routing.RuleRouter.find_handler` 直接返回第一个匹配的 delegate，
    方法不支持则 405），所以这里用继承合并到一条规则：GET 沿用父类实现，
    POST 由本类实现，`required_perms` 同时声明两种方法。
    """

    required_perms = {
        "GET": IDENTITY_READ,
        "POST": IDENTITY_WRITE,
    }

    async def post(self) -> None:
        # 角色是实体：按契约 §8 前言 / §5.3 必须带 `Idempotency-Key`，同键重试
        # 只重放首次结果（不会撞 `role.exists`，也不会重复写审计）。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            # 审计由 service 在**同一 PG 事务**内写（契约 §9.9.1）：这里不再单独写，
            # 否则业务先提交、审计后写，审计失败就会留下「无审计的角色变更」。
            # 服务层按 Database 写的：把同一条事务连接包成 Database 形状，
            # 让角色行、权限拷贝、审计与幂等回执一起提交或一起回滚。
            data = await accounts.create_role(
                idempotency.ConnDatabase(conn),
                key=payload.get("key"),
                name=payload.get("name"),
                desc=payload.get("desc"),
                remark=payload.get("remark"),
                color=payload.get("color"),
                copy_from=payload.get("copy_from"),
                expected_permission_revision=payload.get("expected_permission_revision"),
                actor=self.current_user,
                ip=self.client_ip,
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/roles",
            key=key,
            request_body=payload,
            action=action,
        )
        # 201 体按契约 :1273 是「角色对象（含 matrix）」，角色字段在顶层。
        self.write_json(result.data, status=result.status, message=result.message)


class RoleSaveHandler(ApiHandler):
    """PUT|DELETE /api/v1/roles/{key}。"""

    required_perms = {
        "PUT": IDENTITY_WRITE,
        "DELETE": IDENTITY_WRITE,
    }

    async def put(self, role_key: str) -> None:
        body = self.body_json()
        payload = await accounts.update_role(
            self.db,
            role_key,
            name=body.get("name"),
            desc=body.get("desc"),
            # 省略=保留原备注；显式 null=清空（accounts.OMIT 区分两者）。
            remark=body["remark"] if "remark" in body else accounts.OMIT,
            color=body.get("color"),
            expected_permission_revision=body.get("expected_permission_revision"),
            # 契约 §9.7：请求体带 `key` 一律 400（标识创建后不可改），
            # 省略与显式 null 都要能区分，所以这里传 OMIT 哨兵而不是 None。
            key=body["key"] if "key" in body else accounts.OMIT,
            actor=self.current_user,
            ip=self.client_ip,
        )
        self.write_json(payload)

    async def delete(self, role_key: str) -> None:
        # 契约 §9.9.1：DELETE /roles/{key} 的请求体必须带 `expected_permission_revision`。
        body = self.body_json()
        await accounts.delete_role(
            self.db,
            role_key,
            expected_permission_revision=body.get("expected_permission_revision"),
            actor=self.current_user,
            ip=self.client_ip,
        )
        self.write_json(None)


class UserSaveHandler(ApiHandler):
    """PUT|DELETE /api/v1/users/{id}。"""

    required_perms = {
        "PUT": IDENTITY_WRITE,
        "DELETE": IDENTITY_WRITE,
    }

    async def put(self, user_id: str) -> None:
        body = self.body_json()
        user = await accounts.update_user(
            self.db,
            user_id,
            name=body.get("name"),
            role=body.get("role"),
            dept=body.get("dept"),
            status=body.get("status"),
            # 资料列：省略=保留、显式 null/空串=清除（契约 §9.7），故用 OMIT 哨兵区分。
            **{
                field: (body[field] if field in body else accounts.OMIT)
                for field in accounts.PROFILE_FIELDS
            },
            expected_permission_revision=body.get("expected_permission_revision"),
            actor=self.current_user,
            ip=self.client_ip,
            trace_id=self.trace_id,
        )
        # 与 create_user 的形状对称：账号对象放在 `user` 下。
        self.write_json({"user": user})

    async def delete(self, user_id: str) -> None:
        # 契约 §9.9.1：DELETE /users/{id} 的请求体必须带 `expected_permission_revision`。
        body = self.body_json()
        await accounts.delete_user(
            self.db,
            user_id,
            self.current_user,
            expected_permission_revision=body.get("expected_permission_revision"),
            ip=self.client_ip,
        )
        self.write_json(None)


class UserResetHandler(ApiHandler):
    """POST /api/v1/users/{id}/reset —— 重置口令，明文只出现一次。"""

    required_perms = {"POST": IDENTITY_WRITE}

    async def post(self, user_id: str) -> None:
        body = self.body_json()
        request_body = idempotency.strip_body_key(body)
        # 幂等键可选：带上则同键同体重试只拿回执，不带保持旧的一次性投递。
        key = idempotency.optional_key(self, body)
        # 首次响应带一次性新口令，任何中间缓存都不许留存（契约 §5.3）。
        self.set_header("Cache-Control", "no-store")

        async def action(conn) -> tuple[int, dict]:
            # 改哈希、吊销会话、审计、回执同一 PG 事务。
            payload = await accounts.reset_password(
                self.db, user_id, conn=conn, actor=self.current_user
            )
            await audit.record_for(
                conn,
                self.current_user,
                "重置口令",
                payload["account"],
                ip=self.client_ip,
                trace_id=self.trace_id,
            )
            return 200, payload

        if key is None:
            result = await idempotency.perform_once(
                self.db, action, operation="reset_user_password", target_id=user_id
            )
        else:
            result = await idempotency.run(
                self.db,
                user=self.current_user,
                method="POST",
                canonical_path=f"/users/{user_id}/reset",
                key=key,
                request_body=request_body,
                action=action,
                operation="reset_user_password",
                target_id=user_id,
                replay_guard=replay_guards.account_present(self.db, user_id),
            )
        self.write_json(result.data, status=result.status, message=result.message)


class PermissionsHandler(ApiHandler):
    """GET /api/v1/permissions —— 角色列表 + 每个角色的 16 个模块布尔（契约 §9.7）。"""

    required_perms = {"GET": IDENTITY_READ}

    async def get(self) -> None:
        self.write_json(await accounts.get_permissions(self.db))


class RolePermHandler(ApiHandler):
    """PUT /api/v1/permissions/{role} —— 整体替换某角色的 17 个模块开关（契约 §9.7）。

    请求体只认 ``{modules, expected_permission_revision}``；旧的 ``entries``、``action``、
    ``level`` 三态矩阵键没有任何兼容回退，传进来就是 400 ``common.bad_param``。
    """

    required_perms = {"PUT": IDENTITY_WRITE}

    async def put(self, role_key: str) -> None:
        body = self.body_json()
        # 旧动作矩阵的三态键（entries/action/level）一律拒绝，不做静默兼容。
        for legacy in ("entries", "action", "level"):
            if legacy in body:
                raise bad_param("modules", f"不再接受旧字段「{legacy}」，请改传整份 modules")
        payload = await accounts.set_role_permissions(
            self.db,
            role_key,
            body.get("modules"),
            expected_permission_revision=body.get("expected_permission_revision"),
            actor=self.current_user,
            ip=self.client_ip,
        )
        self.write_json(payload)


API_PREFIX = r"/api/v1"

#: 契约 §8.7 里**写方法**落在 ext 名下的模式（读方法在 `handlers/auth.py`）。
#: `/roles` 一条规则同时服务 GET（父类）与 POST（本模块），不能拆成两条。
ROUTES = [
    (API_PREFIX + r"/roles", RoleCreateHandler),
    (API_PREFIX + r"/roles/([^/]+)", RoleSaveHandler),
    (API_PREFIX + r"/users/([^/]+)", UserSaveHandler),
    (API_PREFIX + r"/users/([^/]+)/reset", UserResetHandler),
    (API_PREFIX + r"/permissions", PermissionsHandler),
    (API_PREFIX + r"/permissions/([^/]+)", RolePermHandler),
]
