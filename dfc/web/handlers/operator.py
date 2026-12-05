"""算子库接口（契约 §8.3.1 路由表、§9.3.1 逐接口）。

授权口径：**上传/修改/试算/发布/下线/删除仅 super**，其余角色一律
`403 operator.forbidden`（owner 只用于归属审计，不能替代授权；内置算子不可改）。

权限声明按端点意图分开（契约 §8.3.1 `:487`：共享 handler 也要逐方法声明读与维护，
不能因为同类就跳过服务端检查）：读用 `operator.read`，上传/修改/试算/发布/下线/删除用
`operator.code.manage`——它是 §9.9.1 的**锁定动作**，服务端只认内置 super，不能授予
普通或自定义角色。因此非 super 调用维护类接口时，拒绝发生在权限门（`prepare()`），
错误码是 `auth.forbidden`；服务层仍保留自己的 `operator.forbidden` 断言，用于
「super 也不许改内置算子」这类业务规则，两条路径互不替代。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import parse_paging
from dfc.services import idempotency
from dfc.services.operator import operator as operator_service
from dfc.services.workspace import scope as workspace_scope
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

#: §9.9.1 稳定动作 ID：查看算子 `operator.read`；上传/修改/试算/删除属于
#: `operator.code.manage`（锁定动作，只有内置 super 持有，不可授予普通/自定义角色）。
OPERATOR_READ = ("operator", "read")
OPERATOR_CODE = ("operator", "update")
__all__ = [
    "OperatorListHandler",
    "OperatorHandler",
    "OperatorTestHandler",
    "OperatorCategoryHandler",
    "ROUTES",
]


def _text(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


class OperatorListHandler(ApiHandler):
    """`GET /operators`（含内置 9 个）与 `POST /operators`（仅 super）。"""

    required_perms = {"GET": OPERATOR_READ, "POST": OPERATOR_CODE}

    async def get(self) -> None:
        # 契约 §9.3.1 `:973`：列表返回 `{items,total,page,size}`，分页先对同一有序
        # 可见集合计数、再切页（不是分组取页后拼接）。`page`/`size` 走 §4.1 的严格
        # 解析（非法 400 common.bad_param，size 超 200 夹到 200）；缺省 size 取 20。
        page, size = parse_paging(self, default_size=20)
        filters = {
            "kind": _text(self.get_query_argument("kind", None)),
            "status": _text(self.get_query_argument("status", None)),
            "q": _text(self.get_query_argument("q", None)),
            # 业务分类过滤（可选）：`_text` 已把空串归一成 None。
            "workspace_id": _text(self.get_query_argument("workspace_id", None)),
            "category_id": _text(self.get_query_argument("category_id", None)),
        }
        items = await operator_service.list_operators(
            self.db, self.current_user, **filters, page=page, size=size
        )
        total = await operator_service.count_operators(self.db, self.current_user, **filters)
        self.write_json({"items": items, "total": total, "page": page, "size": size})

    async def post(self) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await operator_service.create_operator(
                conn, self.current_user, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/operators",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class OperatorHandler(ApiHandler):
    """`GET|PUT|DELETE /operators/{op}`。"""

    required_perms = {
        "GET": OPERATOR_READ,
        "PUT": OPERATOR_CODE,
        "DELETE": OPERATOR_CODE,
    }

    async def get(self, op: str) -> None:
        payload = await operator_service.get_operator(
            self.db,
            self.current_user,
            op,
            version=_text(self.get_query_argument("version", None)),
        )
        self.write_json(payload)

    async def put(self, op: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await operator_service.update_operator(
                conn, self.current_user, op, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/operators/{op}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.operator_present(self.db, self.current_user, op),
        )
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, op: str) -> None:
        await operator_service.delete_operator(
            self.db,
            self.current_user,
            op,
            version=_text(self.get_query_argument("version", None)),
            ip=self.client_ip,
        )
        self.write_json(None)


class OperatorTestHandler(ApiHandler):
    """`POST /operators/{op}/test`——三关试算（隔离子进程执行，不 import 用户模块）。"""

    required_perms = {"POST": OPERATOR_CODE}

    async def post(self, op: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            result, failure = await operator_service.test_operator(
                self.db, self.current_user, op, payload, ip=self.client_ip
            )
            return (422, failure) if failure is not None else (200, result)

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/operators/{op}/test",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.operator_present(self.db, self.current_user, op),
        )
        if result.status >= 400:
            raise ApiError("operator.test_failed", data=result.data)
        self.write_json(result.data, status=result.status, message=result.message)


class OperatorCategoryHandler(ApiHandler):
    """`PUT /operators/{op}/category`——改业务分类（管理属性，不产生新版本）。

    与 `PUT /operators/{op}` 分开的理由：那条通道每次调用都会追加一个**版本行**，
    而分类只是算子头上的管理属性（契约 §9.3.1「改分类不产生新版本」）。

    并发基线走 `If-Match: "operator-<revision>"`（与 `PUT /workspaces/{wid}` 同一套
    `scope.parse_if_match` 语义），请求体里的 `revision` 作为兜底；两者都没有时由服务层
    前的 `_baseline_revision` 直接 428 `common.precondition_required`——没有基线就不能
    悄悄盖掉别人的修改。
    """

    required_perms = {"PUT": OPERATOR_CODE}

    def _baseline_revision(self, payload: dict[str, Any]) -> int:
        """取改动基线：`If-Match` 优先，其次请求体 `revision`，都没有 → 428。"""
        if_match = self.request.headers.get("If-Match")
        if isinstance(if_match, str) and if_match.strip():
            return workspace_scope.parse_if_match(if_match, "operator")
        raw = payload.get("revision")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            raise ApiError(
                "common.precondition_required",
                "改业务分类要带上当前记录版本：请刷新后重新提交",
            )
        try:
            return int(raw)
        except (TypeError, ValueError):
            raise bad_param("revision", "必须是正整数") from None

    async def put(self, op: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        revision = self._baseline_revision(payload)
        category_id = payload.get("category_id")

        async def action(conn):
            return await operator_service.move_category(
                conn,
                op=op,
                category_id=category_id,
                revision=revision,
                user=self.current_user,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/operators/{op}/category",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.operator_present(self.db, self.current_user, op),
        )
        # 回 `ETag`：客户端可以直接拿它做下一次改分类的 `If-Match`，不必再读一次详情。
        self.set_header(
            "ETag", workspace_scope.etag("operator", (result.data or {}).get("revision", 0))
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/operators", OperatorListHandler),
    (r"/api/v1/operators/([^/]+)", OperatorHandler),
    (r"/api/v1/operators/([^/]+)/test", OperatorTestHandler),
    (r"/api/v1/operators/([^/]+)/category", OperatorCategoryHandler),
]
