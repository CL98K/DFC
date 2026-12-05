"""外部结果交付与 unknown 对账（契约 §8「9.12」行 / §9.12）。

权限口径（§9.9.1 两层授权）：
- 三个读接口用 `required_perms` 的「运行 / 触发 · 停止执行 read」（= E-R），服务层再叠加
  空间成员/可见性；缺任一条件统一 404，不泄露「这条 delivery 存在但你看不到」。
- `reconcile` / `compensate` 是写操作，用「运行 / 重试 · 补数 maintenance」（= ER-W），
  并强制 `Idempotency-Key`（产生实体/控制意图的 POST 必带）。

本模块不缓存、不导出 target 明文：locator 里的地址/账号/桶 key/SQL 参数在
`dfc.services.delivery.delivery` 里统一脱敏，这里只透传。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import bad_param
from dfc.common.paging import LOG_PAGE_SIZE, parse_paging
from dfc.services import idempotency
from dfc.services.delivery import delivery as delivery_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

READ_PERM = ("runtime_monitor", "read")
WRITE_PERM = ("runtime_monitor", "recovery")
def _text_arg(handler: Any, name: str) -> str | None:
    raw = handler.get_query_argument(name, None)
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _int_arg(handler: Any, name: str) -> int | None:
    raw = handler.get_query_argument(name, None)
    if raw is None:
        return None
    value = raw.strip()
    if not value:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        raise bad_param(name, "必须是整数") from None


class ExecutionDeliveryListHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/deliveries`：交付清单（分页 + step/state 过滤）。"""

    required_perms = {"GET": READ_PERM}

    async def get(self, execution_id: str) -> None:
        page, size = parse_paging(self, default_size=LOG_PAGE_SIZE)
        payload = await delivery_service.list_deliveries(
            self.db,
            self.current_user,
            execution_id,
            step_id=_text_arg(self, "step"),
            state=_text_arg(self, "state"),
            page=page,
            size=size,
        )
        self.write_json(payload)


class ExecutionDeliveryHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/deliveries/{delivery_id}`：单条交付详情。

    与清单相比多出「受控证明摘要」、安全错误码、状态 revision；外部 driver 的原始
    错误文本永不返回（只给分类码 + 是否可重试）。
    """

    required_perms = {"GET": READ_PERM}

    async def get(self, execution_id: str, delivery_id: str) -> None:
        payload = await delivery_service.get_delivery(
            self.db, self.current_user, execution_id, delivery_id
        )
        self.write_json(payload)


class ExecutionDeliveryPreviewHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/deliveries/{delivery_id}/preview`：有界预览。

    契约原文：`limit` 默认 50、上限 200，> 200 夹取；只有 sink 明确提供可授权的
    有界读取并保留 preview 资格时才返回样本行，否则只返回安全计数。
    超期/无权限统一 404 `delivery.preview_unavailable`（在服务层抛）。
    """

    required_perms = {"GET": READ_PERM}

    async def get(self, execution_id: str, delivery_id: str) -> None:
        payload = await delivery_service.preview_delivery(
            self.db,
            self.current_user,
            execution_id,
            delivery_id,
            limit=_int_arg(self, "limit"),
        )
        self.write_json(payload)


class ExecutionDeliveryReconcileHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/deliveries/{delivery_id}/reconcile`：unknown 对账。

    202 + `{reconciliation_id,state:"checking"}`。必须给非空理由；凭据/自由 SQL/命令
    字段一律拒收（服务层 `FORBIDDEN_REQUEST_FIELDS`）。本接口**不触发 sink 重放**。
    """

    required_perms = {"POST": WRITE_PERM}

    async def post(self, execution_id: str, delivery_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any):
            return await delivery_service.reconcile_delivery(
                conn,
                self.current_user,
                execution_id,
                delivery_id,
                request_body,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/deliveries/{delivery_id}/reconcile",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.delivery_visible(self.db, self.current_user, execution_id, delivery_id),
        )
        # 审计由服务层在同一个 idempotency 事务里写（`conn=conn`），这里不能再记一遍，
        # 否则一次对账会留两行同名审计。
        self.write_json(result.data, status=result.status, message=result.message)


class ExecutionDeliveryCompensateHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/deliveries/{delivery_id}/compensate`：补偿意图。

    只接受预注册的受控目标补偿能力（`approved_plan_id`），持久化 compensation
    intent 交给受控补偿器执行；未完成对账时 409 `delivery.reconciliation_required`。
    """

    required_perms = {"POST": WRITE_PERM}

    async def post(self, execution_id: str, delivery_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any):
            return await delivery_service.compensate_delivery(
                conn,
                self.current_user,
                execution_id,
                delivery_id,
                request_body,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/deliveries/{delivery_id}/compensate",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.delivery_visible(self.db, self.current_user, execution_id, delivery_id),
        )
        # 审计由服务层在同一个 idempotency 事务里写（`conn=conn`），这里不能再记一遍。
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (
        API_PREFIX + r"/executions/([^/]+)/deliveries/([^/]+)/preview",
        ExecutionDeliveryPreviewHandler,
    ),
    (
        API_PREFIX + r"/executions/([^/]+)/deliveries/([^/]+)/reconcile",
        ExecutionDeliveryReconcileHandler,
    ),
    (
        API_PREFIX + r"/executions/([^/]+)/deliveries/([^/]+)/compensate",
        ExecutionDeliveryCompensateHandler,
    ),
    (API_PREFIX + r"/executions/([^/]+)/deliveries/([^/]+)", ExecutionDeliveryHandler),
    (API_PREFIX + r"/executions/([^/]+)/deliveries", ExecutionDeliveryListHandler),
]