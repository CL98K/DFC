"""组件状态的五个只读端点（契约 §9.17.2 / §9.17.4）。

==============================  ===============================================
端点                            权限
==============================  ===============================================
``GET /services/status``        ``overview`` 模块的固定安全只读政策（AUDITOR 不可读）
``GET /nodes/{id}/components/status``  ``node`` 模块的固定安全只读政策
``GET /system-status/services``  只核 ``service_log`` 模块（不叠 SUPER/overview/node）
``GET /system-status/nodes/{id}``  只核 ``service_log`` 模块（不叠 SUPER/node）
``GET /system-status/dependencies``  只核 ``service_log`` 模块（依赖组件存活状态）
==============================  ===============================================

**只读**：五个 GET 都只读库里已有的最新事实，不触发主机扫描、不做同步探测、
不远程回退、不接管进程。``dfc_component_status`` 的写入方是各角色进程自报
（``dfc/services/system/self_status.py``，15s 心跳 + 优雅关闭写 ``exited``；
``dfc/cli/monitor.py`` 另写 monitor 自己那一行），OS 侧取证
（``dfc/services/system/components.py:refresh_services``，systemd/winsw/``/proc``）
需显式或定时触发；陈旧证据在读侧降级为 ``unknown`` 并带 ``quality_reason``，
不会在这里「顺手刷新一下」。
``dfc_dependency_status``（依赖组件存活状态，如 PostgreSQL）由 monitor 每轮巡检
探测后写入；本端点同样是纯读，**不触发探测**，空表返回空 ``items``。

``/system-status/*`` 是 §9.17.2 给「系统状态」页的专属入口：``/services`` 与
``/nodes/{id}`` 的 DTO 与上面两个摘要端点完全相同（复用 ``service_items`` /
``node_items``），但授权只核 ``service_log`` 模块，不因页面同时展示总览/节点摘要
而放宽或叠加其它模块。
"""

from __future__ import annotations

from ..base import ApiHandler

from dfc.services.node.node import load_alive_node
from dfc.services.system import components as component_service

#: 与 `dfc/web/routes.py` 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

#: 契约 §9.17.1：控制端组件状态只需 overview 平台模块的固定安全只读政策。
SERVICE_STATUS_PERM = ("overview", "")
#: 节点端点走 node 模块的只读政策（与 `NodeDetailHandler` 同口径）。
NODE_COMPONENTS_PERM = ("node", "")
#: §9.17.2：系统状态页专属状态端点只核 service_log 模块，不叠 SUPER/overview/node。
SYSTEM_STATUS_PERM = ("service_log", "")


class ServiceStatusHandler(ApiHandler):
    """``GET /services/status``：五种登记控制服务的当前状态（缺失也返回 unknown 项）。"""

    required_perms = {"GET": SERVICE_STATUS_PERM}

    async def get(self) -> None:
        self.write_json(await component_service.service_items(self.db))


class NodeComponentsStatusHandler(ApiHandler):
    """``GET /nodes/{id}/components/status``：固定 worker/report/nats 三项。"""

    required_perms = {"GET": NODE_COMPONENTS_PERM}

    async def get(self, node_id: str) -> None:
        # 与节点详情同口径：不存在/已删/已退役一律 404，不泄露节点是否曾存在。
        # `load_alive_node` 自己抛 `node.not_found`（node.py:426），这里不再包一层。
        await load_alive_node(self.db, node_id)
        self.write_json(await component_service.node_items(self.db, node_id))


class SystemStatusServicesHandler(ApiHandler):
    """``GET /system-status/services``：系统状态页的五控制服务最新事实。

    与 ``GET /services/status`` 返回完全相同的 DTO，但只核 ``service_log`` 模块；
    不叠加 ``SUPER`` / ``overview`` / ``node``（§9.17.2）。纯读，不触发采集。
    """

    required_perms = {"GET": SYSTEM_STATUS_PERM}

    async def get(self) -> None:
        self.write_json(await component_service.service_items(self.db))


class SystemStatusNodeHandler(ApiHandler):
    """``GET /system-status/nodes/{id}``：系统状态页的节点三组件最新事实。

    与 ``GET /nodes/{id}/components/status`` 返回完全相同的 DTO，但只核
    ``service_log`` 模块。节点不存在/已删/已退役仍按 ``load_alive_node`` 回 404。
    """

    required_perms = {"GET": SYSTEM_STATUS_PERM}

    async def get(self, node_id: str) -> None:
        # 与 NodeComponentsStatusHandler 同口径：404 不泄露节点是否曾存在。
        await load_alive_node(self.db, node_id)
        self.write_json(await component_service.node_items(self.db, node_id))


class SystemStatusDependenciesHandler(ApiHandler):
    """``GET /system-status/dependencies``：依赖组件（如 PostgreSQL）存活状态。

    设计缺口补位（待并入契约 §9.17）：目前设计只有五个登记控制服务 +
    ``/readiness`` 的 ``dependencies.postgresql``，没有依赖组件状态的存储与端点。
    本端点返回 ``{items: [{component, liveness, readiness, checked_at, quality,
    quality_reason, evidence_source, evidence_revision}], snapshot_revision}``；
    授权只核 ``service_log`` 模块，与 ``/system-status/services`` 同闸门。
    纯读：不触发探测、不连被监控的依赖；表为空时返回空 ``items``。
    """

    required_perms = {"GET": SYSTEM_STATUS_PERM}

    async def get(self) -> None:
        self.write_json(await component_service.dependencies_items(self.db))


ROUTES = [
    (API_PREFIX + r"/services/status", ServiceStatusHandler),
    (API_PREFIX + r"/nodes/([^/]+)/components/status", NodeComponentsStatusHandler),
    (API_PREFIX + r"/system-status/services", SystemStatusServicesHandler),
    (API_PREFIX + r"/system-status/dependencies", SystemStatusDependenciesHandler),
    (API_PREFIX + r"/system-status/nodes/([^/]+)", SystemStatusNodeHandler),
]
