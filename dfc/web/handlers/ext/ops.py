"""运维面：`GET /ops/logs`、`GET /ops/logs/{event_id}`、`GET /ops/alerts`、
`GET /readiness`（契约 §9.13 / §9.15）。

四条硬边界：

1. **权限按平台模块分开声明，不再按角色集合判定。** `GET /ops/logs`、
   `GET /ops/logs/{event_id}` 只核平台模块 `service_log`（展示名「系统状态」，
   管理员可显式授予 normal / 自定义角色，不叠 SUPER / node）；`GET /ops/alerts`
   只核平台模块 `alert`（AUDITOR 没有该模块，见 §9.15 的 `/ops/alerts` 行）；
   `GET /readiness` 仍是设置读 `settings.read`（§9.16）。服务层守卫与 handler
   声明同一口径，handler 只为尽早 403。
2. **`dfc_ops_event` 与 `dfc_exec_log` 不混**。本模块只读 `dfc_ops_event`（运维事件：
   脱敏码 + 安全文案）；执行日志仍走 `GET /executions/{id}/logs`（`ext/exec_view.py`），
   两条路径各自成篇，不拼成一张响应。
3. **不泄露客户数据**。响应只带 `safe_message` / `safe_error_code` / 受控组件与实例名，
   不含原始异常、SQL、token、环境变量、查询参数值。
4. **`GET /readiness` 只读**。复用 `dfc/services/node/identity.py::readiness`，不执行
   备份、不接管租约、不探活外部依赖；未检查的依赖如实回 `unknown`，未就绪回 503。

`/readiness` 的 pattern 必须以 `/api/v1` 开头（`test_api_routes_are_versioned_except_probes`），
所以对外是 `GET /api/v1/readiness`，与未认证探针 `/readyz` 是两回事：后者只给编排
系统看进程是否活着，前者是带 O 权限的运维就绪视图。
"""

from __future__ import annotations

from dfc.common.errors import ApiError
from dfc.services.node import identity as identity_service
from dfc.services.system import ops as ops_service

from ..base import ApiHandler

API_PREFIX = r"/api/v1"

#: 契约 §9.15 / §9.17.1：`/ops/logs`、`/ops/logs/{event_id}` 挂平台模块 `service_log`
#: （展示名「系统状态」，normal / 自定义角色可被显式授权）。空串表示「模块级」声明，
#: 由 `base.ApiHandler` 走 `perm.can_platform()` 判读。
OPS_LOG_PERM = ("service_log", "")
#: 契约 §9.15 的 `/ops/alerts` 行：平台安全告警只认 `alert` 模块（不是 settings）。
OPS_ALERT_PERM = ("alert", "")
#: 契约 §9.16 的 `/readiness` 行：仍是设置读。
OPS_PERM = ("settings", "")


class OpsLogsHandler(ApiHandler):
    """运维事件列表（`dfc_ops_event`）。

    query：`scope?`（`platform|workspace`）、`role?`、`instance_id?`、`component?`、
    `trace_id?`、`level?`（`DEBUG|INFO|WARN|WARNING|ERROR`，两种写法都收）、
    `from?`/`to?`、`cursor?`/`limit?`（`limit` 默认 50、最大 200，超过 200 拒绝）。

    排序按 `(ts DESC, id DESC)` 稳定，cursor 只带这两个键，翻页不会因同秒事件乱序。
    """

    required_perms = {"GET": OPS_LOG_PERM}

    async def get(self) -> None:
        self.write_json(
            await ops_service.list_logs(self.db, user=self.current_user, handler=self)
        )


class OpsLogDetailHandler(ApiHandler):
    """单条运维事件 + 关联的可公开执行引用（`execution_ref`）。"""

    required_perms = {"GET": OPS_LOG_PERM}

    async def get(self, event_id: str) -> None:
        self.write_json(
            await ops_service.log_detail(self.db, user=self.current_user, event_id=event_id)
        )


class OpsAlertsHandler(ApiHandler):
    """运维告警（平台告警 DTO 列表 + 该 scope 内的 counts）。

    query：`scope?`（默认 `platform`）、`role?`、`component?`、`severity?`/`level?`、
    `from?`/`to?`、`page?`/`size?`。

    契约原文「平台告警不能通过 `/alerts` 业务读旁路显示」：`GET /alerts` 对普通角色
    只回其可见工作空间的行，平台级告警只在这里出现。
    """

    required_perms = {"GET": OPS_ALERT_PERM}

    async def get(self) -> None:
        self.write_json(
            await ops_service.list_ops_alerts(self.db, user=self.current_user, handler=self)
        )


class ReadinessHandler(ApiHandler):
    """`GET /readiness`（契约 §9.13 / §9.16，只核设置读 `settings.read`）。

    未就绪时用 503 `common.not_ready` 并把完整就绪视图放进 `data`——这样页面既能
    看到 HTTP 状态，也能拿到 `blocked_reasons` 逐条定位，而不是一句「没好」。
    """

    required_perms = {"GET": OPS_PERM}

    async def get(self) -> None:
        payload = await identity_service.readiness(
            self.db, keyring_present=self.ctx.keyring is not None
        )
        # PostgreSQL WAL 归档是**观测项**，不是就绪判据：放在顶层与 `dependencies`
        # 同级追加（契约 §11 允许追加非敏感字段；`dependencies` 内的键已在 §9.16
        # 逐项列名，不往那里塞新键）。读不到时它是 `quality="unknown"`，既不进
        # `ready`/`blocked_reasons`，也不把响应变成 500。
        payload["pg_archive"] = await ops_service.pg_archive_status(self.db)
        if not payload.get("ready"):
            raise ApiError(
                "common.not_ready",
                "系统依赖尚未全部就绪，请按 blocked_reasons 逐项处理",
                data=payload,
            )
        self.write_json(payload)


#: 路由表（Lead 在 dfc/web/routes.py 里合并；`ext/__init__.py` 自动发现本模块）
ROUTES = [
    (API_PREFIX + r"/ops/logs", OpsLogsHandler),
    (API_PREFIX + r"/ops/logs/([^/]+)", OpsLogDetailHandler),
    (API_PREFIX + r"/ops/alerts", OpsAlertsHandler),
    (API_PREFIX + r"/readiness", ReadinessHandler),
]