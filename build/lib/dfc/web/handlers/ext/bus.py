"""全局总线：`GET /bus/overview`、`GET /nodes/{id}/bus`（契约 §9.14）。

四个口径在 `dfc/services/system/bus.py` 里被写死，handler 不做任何二次加工：

1. `producer_broker`（计算→冻结 broker）与 `broker_consumer`（broker→消费端）是
   **两段不同的路径**，不相加；
2. `payload_bytes_total`（累计 payload）与 `wire_bytes_total`（实际网线字节）
   不是同一个东西，缺网络观测时后者是 `null`；
3. 积压（`num_pending` / `num_ack_pending`）≠ 延迟（`oldest_unacked_age_s`）；
4. 未知 ≠ 0：没有样本时 `quality="unknown"`，计数一律 `null`。

权限是**两段、缺一不可**（契约 §9.14 / §9.9.1 :1532）——平台半边 + 业务投影：

1. **平台半边**（模块门）：`GET /bus/overview` 要求 `bus` 模块，`GET /nodes/{id}/bus`
   要求 `node` 模块，由 `bus_service.assert_bus_read(user, platform_module)` 用
   `perm.can_platform` 判定。AUDITOR 只有 `audit` 模块，因此两个端点对它恒 403；
2. **业务投影**（行级）：平台模块只回答「能不能进这个模块」，具体哪些 execution
   可见由 `_visible_executions` 逐行要求该执行所在空间 `runtime_monitor.read`
   ∩ active 成员（契约 §9.9.1 明确禁止以平台模块作业务明细的旁路）。

`required_perms` 一个方法只能挂一个动作，且平台模块门与行级业务投影不能写进同一个
声明，因此这里用 `auth_only_methods={"GET"}`：handler 只声明「这是一次读、必须先登录」，
判权下移到 `bus_service`。handler 不参与判定。
"""

from __future__ import annotations

from dfc.services.system import bus as bus_service

from ..base import ApiHandler

API_PREFIX = r"/api/v1"


class BusOverviewHandler(ApiHandler):
    """全局总线总览。

    query：`workspace_id?`、`limit?`（从 1 开始，默认 50，上限 200，超限拒绝不夹取）、
    `series_limit?`（默认 100，范围 1..200）、`cursor?`（上一页响应的 `next_cursor`）。
    旧客户端的 `page?`/`size?` 仍被接受（`size` 等同 `limit`），但响应只给 `limit`。

    历史监控参数 `from`/`to`/`resolution`/`window_s`/`points_limit` 已被移除，
    提交其中任何一个都返回 400 `common.bad_param`（契约 §9.14）——总线只提供
    有界实时快照，没有历史序列可查。

    错误：参数非法 400 `common.bad_param`、上限越界 400 `bus.invalid_limit`、
    预算超限 422 `bus.query_budget_exceeded`（安全详情只给 `retry_after_s`）、
    分页游标绑定的快照被淘汰或授权范围变化 409 `bus.snapshot_stale`、
    无权空间 404 `workspace.not_found`。
    """

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self) -> None:
        self.write_json(await bus_service.overview(self.db, self.current_user, self))


class NodeBusHandler(ApiHandler):
    """节点钻取：该节点上**已授权**执行的总线视图 + 该节点正在跑的任务。

    节点本身是平台共享资源：看得见节点不代表看得见节点上别人的 execution，
    服务层只把「当前账号可见执行集合 ∩ 该节点关联执行集合」交出来。不可见节点
    404 `node.not_found`；可见节点但当前没有可见执行时返回空 `items`，不是错误。

    在契约的 `{node_id,snapshot_id,quality,quality_reason,items,total,limit,next_cursor,has_more}`
    之外多给 `running_tasks`（契约 §9.14 正文要求，摘要表未列）——每一页最多 200 条，
    **与 `items` 沿同一个 cursor 前进**，只含授权过滤后的执行，不含其它空间的 task。

    query 与总览一致（`limit/series_limit/cursor`，可带 `workspace_id`；`page/size` 兼容），
    历史参数同样 400 `common.bad_param`；cursor 绑定「快照 + 授权 scope + 节点过滤」，
    快照淘汰或授权变化 409 `bus.snapshot_stale`。
    """

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self, node_id: str) -> None:
        self.write_json(
            await bus_service.node_bus(self.db, self.current_user, self, node_id)
        )


#: 路由表（Lead 在 dfc/web/routes.py 里合并；`ext/__init__.py` 自动发现本模块）
ROUTES = [
    (API_PREFIX + r"/bus/overview", BusOverviewHandler),
    (API_PREFIX + r"/nodes/([^/]+)/bus", NodeBusHandler),
]