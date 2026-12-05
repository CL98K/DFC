"""登录 / 会话 / 用户列表 / 角色列表 / 审计（契约 §8.7、§9.7）。

约定：本模块只做 HTTP 适配，业务规则全部在 `dfc/services/auth/`。
"""

from __future__ import annotations

import logging

from dfc.common.paging import LOG_PAGE_SIZE, parse_paging
from dfc.services import idempotency
from dfc.services.auth import accounts, audit, service

from .base import ApiHandler

log = logging.getLogger(__name__)

#: 平台模块的访问声明（契约 §9.9.1）：`(模块 ID, 动作)`，平台模块没有空间动作，
#: 动作位留空串，判定完全由该模块的固定政策决定（identity 全读写仅 SUPER）。
IDENTITY_READ = ("identity", "")
IDENTITY_MANAGE = ("identity", "")
AUDIT_READ = ("audit", "")
class LoginHandler(ApiHandler):
    """POST /api/v1/auth/login —— 免鉴权。"""

    anonymous = True

    async def post(self) -> None:
        body = self.body_json()
        result = await service.login(
            self.db,
            account=body.get("account"),
            password=body.get("password"),
            ip=self.client_ip,
            ua=self.request.headers.get("User-Agent"),
        )
        self.write_json(result)


class LogoutHandler(ApiHandler):
    """POST /api/v1/auth/logout —— 任意登录态，幂等。"""

    perm_free = True
    allow_must_change_password = True

    async def post(self) -> None:
        result = await service.logout(self.db, user=self.current_user, ip=self.client_ip)
        self.write_json(result)


class MeHandler(ApiHandler):
    """GET /api/v1/auth/me —— 任意登录态（含强制改密）。"""

    perm_free = True
    allow_must_change_password = True

    async def get(self) -> None:
        # 账号详情与 /users/{id} 同一份口径：角色 16 布尔 + 本人各空间的模块动作，
        # 前端据此渲染导航与按钮，不必再逐接口试错。
        user = self.current_user
        data = service.me(user)
        data["modules"] = accounts.modules_of_role(user["role"])
        data["space_actions"] = await accounts.effective_space_actions(self.db, user)
        self.write_json(data)


class PasswordHandler(ApiHandler):
    """PUT /api/v1/auth/password —— 本人自改口令（含首次 / 重置后）。"""

    perm_free = True
    allow_must_change_password = True

    async def put(self) -> None:
        body = self.body_json()
        result = await service.change_password(
            self.db,
            user=self.current_user,
            old_password=body.get("old_password"),
            new_password=body.get("new_password"),
            ip=self.client_ip,
        )
        self.write_json(result)


class RoleListHandler(ApiHandler):
    """GET /api/v1/roles —— 内置 + 自定义角色（含 user_count）。"""

    required_perms = {"GET": IDENTITY_READ}

    async def get(self) -> None:
        self.write_json(await accounts.list_roles(self.db))


class UserListHandler(ApiHandler):
    """GET /api/v1/users（read）与 POST /api/v1/users（超管）。"""

    required_perms = {"GET": IDENTITY_READ, "POST": IDENTITY_MANAGE}

    async def get(self) -> None:
        self.write_json(await accounts.list_users(self.db))

    async def post(self) -> None:
        body = self.body_json()
        request_body = idempotency.strip_body_key(body)
        # 契约 §9.9.1 / §5.3：POST /users 是产生实体与一次性秘密的安全变更，幂等键**必带**
        # （显式给 password 也不豁免）；缺键或形状非法一律 400 `common.bad_param`。
        key = idempotency.extract_key(self, body)
        # 首次响应带一次性初始口令，任何中间缓存都不许留存（契约 §5.3）。
        self.set_header("Cache-Control", "no-store")

        async def action(conn) -> tuple[int, dict]:
            # 建号、审计、回执同一 PG 事务：审计写不进去就不该留下账号。
            user, initial_password = await accounts.create_user(
                self.db,
                account=body.get("account"),
                name=body.get("name"),
                role=body.get("role"),
                dept=body.get("dept"),
                password=body.get("password"),
                # 可选资料列：创建时省略即留空，显式 null 同义（契约 §9.7 POST /users）。
                **{field: body.get(field) for field in accounts.PROFILE_FIELDS},
                conn=conn,
                expected_permission_revision=body.get("expected_permission_revision"),
                actor=self.current_user,
            )
            await audit.record_for(
                conn,
                self.current_user,
                "新建账号",
                f"{user['account']}（{user['role']}）",
                ip=self.client_ip,
                trace_id=self.trace_id,
            )
            data = {"user": user, "initial_password": initial_password} if initial_password is not None else user
            return 201, data

        def target_of(data: dict) -> str | None:
            # 自动生成口令时是 {user, initial_password}，显式给口令时是裸账号对象。
            if "user" in data:
                return (data.get("user") or {}).get("id")
            return data.get("id")

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/users",
            key=key,
            request_body=request_body,
            action=action,
            operation="create_user",
            target_id=target_of,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class AuditListHandler(ApiHandler):
    """GET /api/v1/audits —— 分页查询审计（日志页默认 20 条）。"""

    required_perms = {"GET": AUDIT_READ}

    async def get(self) -> None:
        page, size = parse_paging(self, default_size=LOG_PAGE_SIZE)
        payload = await audit.list_audits(
            self.db,
            page=page,
            size=size,
            action=self.get_argument("action", "") or None,
            keyword=self.get_argument("keyword", "") or None,
            result=self.get_argument("result", "") or None,
            date_from=self.get_argument("from", "") or None,
            date_to=self.get_argument("to", "") or None,
        )
        self.write_json(payload)


class AuditStatsHandler(ApiHandler):
    """GET /api/v1/audits/stats —— 审计统计聚合（与列表同权限）。

    与列表同源（同一 `audit` 模块、同一 `_where` 口径），故不额外声明权限；
    它只读 `dfc_audit`、不写审计，因此自身不落审计。
    """

    required_perms = {"GET": AUDIT_READ}

    async def get(self) -> None:
        # 聚合端点是「一根柱子一根柱子」的点数，没有分页概念，`parse_paging` 不适用。
        payload = await audit.audit_stats(
            self.db,
            action=self.get_argument("action", "") or None,
            keyword=self.get_argument("keyword", "") or None,
            result=self.get_argument("result", "") or None,
            date_from=self.get_argument("from", "") or None,
            date_to=self.get_argument("to", "") or None,
            granularity=self.get_argument("granularity", "") or None,
        )
        self.write_json(payload)


API_PREFIX = r"/api/v1"

#: 本模块的 §8.7 路由。`/roles`、`/roles/{key}`、`/users/{id}`、`/users/{id}/reset`、
#: `/permissions*` 的写方法在 `handlers/ext/admin.py`，由 `ext` 包统一导出，
#: 故这里只登记本模块真正承担的模式（同一个模式不能在两处重复注册）。
ROUTES = [
    (API_PREFIX + r"/auth/login", LoginHandler),
    (API_PREFIX + r"/auth/logout", LogoutHandler),
    (API_PREFIX + r"/auth/me", MeHandler),
    (API_PREFIX + r"/auth/password", PasswordHandler),
    (API_PREFIX + r"/users", UserListHandler),
    (API_PREFIX + r"/audits/stats", AuditStatsHandler),
    (API_PREFIX + r"/audits", AuditListHandler),
]
