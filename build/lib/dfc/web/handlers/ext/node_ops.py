"""节点运维（契约 §8.6 / §9.6）：进程清单、节点日志、配额调整。

权限按契约 §8.6（`docs/design/接口契约.md:566-567`、§9.6 `:1302`、`:1312`）与
§9.9.1「平台固定政策」：

- `GET /nodes/{id}/processes` 是**对应模块授权者只读**，即
  `perm.can_platform(user, "node")` —— 有 `node` 模块布尔才放行；没有 `node`
  模块（如出厂只有 `audit` 的 AUDITOR）一律 403。
- `GET /nodes/{id}/logs` 下载的是**本地整节点文件**；契约 §9.17.1（2026-12 设计更新）
  把它的授权收敛为**只核** `service_log`（展示名「系统状态」）模块布尔，不再叠加
  `node`、SUPER 或 audit：管理员可给 normal/自定义角色显式开启。只持 `node`、只持
  `audit` 一律 403，AUDITOR 不得旁路。脱敏也不替代归属检查；其他角色仍可走
  `GET /executions/{id}/logs`（`runtime_monitor.read` ∩ 冻结空间成员）。
- `PUT /nodes/{id}/quota` 是 `node.operate`（§9.9.1 平台安全动作，服务端锁定仅 super），
  **并且**账号仍是内置 super（由服务层复核，同 `dfc/web/handlers/ext/node_identity.py`）。

进程清单的读权限直接就是「node 模块安全只读政策」，与 `base.py` 平台分支的
`perm.can_platform(user, "node")` 完全一致；这里仍覆盖 `required_perms = {}` +
`auth_only_methods = {"GET"}`，由 `_assert_ops_read` / `_assert_logs_read` 显式判定，
是为了让 403 信封的 `data.module_id` 稳定回缺的那个模块（与
`routes_perms_behavior` 的声明式断言同形），而不是依赖平台分支的通用拒绝体。
`PUT` 仍走 `NODE_OPERATE` 与 `perm.assert_can` 双重锁定。

历史偏差（已纠正）：旧实现写成 `NODE_OPS_ROLES = ("super", "auditor")` 的固定角色白名单，
把 auditor 当成 `O`（oversight）读的第二维。契约 §9.9.1 的模型里 AUDITOR 出厂只有
`audit` 模块，节点运维读的唯一依据是 `node` 模块，没有「角色白名单」这一维。
"""

from __future__ import annotations

from dfc.common.errors import ApiError
from dfc.services.auth import audit, perm
from dfc.services.node import node
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

#: §9.9.1：运维读用于日志/进程；配额调整是锁定动作 `node.operate`。
NODE_OPERATE = ("node", "")


def _assert_ops_read(user: dict | None) -> None:
    """`node` 模块安全只读政策：进程清单只对「对应模块授权者」开放。

    契约 :566（进程）/ :1302：整节点进程快照的授权依据是 `node` 模块布尔
    （`perm.can_platform`），不是固定角色集合。没有该模块者 403，
    信封 `data.module_id == "node"`。
    """
    if not perm.can_platform(user, "node"):
        raise ApiError(
            "auth.forbidden",
            "节点进程只对持有节点模块权限的账号开放；其他账号请查看执行日志（/executions/{id}/logs）",
            data={"module_id": "node"},
        )


def _assert_logs_read(user: dict | None) -> None:
    """本地整节点日志：只核 `service_log`（展示名「系统状态」）模块布尔。

    契约 §9.17.1（2026-12 设计更新）：下载整节点日志的授权依据只有 `service_log`，
    不叠加 `node`、SUPER 或 audit；管理员可给 normal/自定义角色显式开启。
    缺该位时 403，信封 `data.module_id == "service_log"`。
    """
    if not perm.can_platform(user, "service_log"):
        raise ApiError(
            "auth.forbidden",
            "下载整节点日志需要「系统状态」模块权限；其他账号请改用执行日志（/executions/{id}/logs）",
            data={"module_id": "service_log"},
        )


class NodeProcessHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}/processes`：节点上运行的进程清单（整节点运维读 `O`）。

    响应是**带质量的快照**（契约 :1219）：`{sampled_at, quality, quality_reason, processes}`。
    `quality == "unknown"` 时 `processes` 为 `null`——旧快照只是上一次成功采样，
    不能当成「现在就是这些进程」返回。
    """

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self, node_id: str) -> None:
        _assert_ops_read(self.current_user)
        self.write_json(await node.list_processes(self.db, node_id))


class NodeLogsHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}/logs`：节点日志文本（只核 `service_log` 模块）。

    日志文件位于 `config.LOG_DIR`。按契约 §7.4 走下载形态
    （`text/plain; charset=UTF-8` + `attachment`），文件不存在时返回 200 + 空正文。
    权限是一条独立于进程清单的闸门：契约 §9.17.1（2026-12 设计更新）只核
    `service_log`（展示名「系统状态」），不要求 `node` 模块，也不要求 SUPER。
    """

    # 读权限下放到 `_assert_logs_read`（只核 service_log，2026-12 设计更新）。
    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self, node_id: str) -> None:
        _assert_logs_read(self.current_user)
        await node.load_node(self.db, node_id)
        text = node.read_log_text(node_id)
        # 契约 §7.4：这是一次**文件下载**，不是业务 JSON 响应。因此即使没有日志文件
        # 也不能回 `[]` 或 `{}` —— 前端靠 Content-Type 区分下载与信封（`web/src/api/
        # client.js`），回 JSON 会让「下载 → 存成 .log」存进一段 JSON 文本。
        # 没有日志就是空文件，200 + 空正文，语义上仍然是「该节点当前没有日志」。
        self.set_header("Content-Type", "text/plain; charset=UTF-8")
        self.set_header(
            "Content-Disposition", f'attachment; filename="{node_id}-worker.log"'
        )
        self.finish(text or "")


class NodeQuotaHandler(ApiHandler):
    """`PUT /api/v1/nodes/{id}/quota`：人工调整配额（契约 §9.6 :1189-1193）。

    请求 `{quota!, expected_revision!}`：`quota` 是 JSON 整数，上限由可信主机逻辑
    核数决定（未知时 8，下限 1）；`expected_revision` 是当前 `quota_revision`。
    `node.operate` + 服务层复核「仍是内置 super」。
    """

    required_perms = {"PUT": NODE_OPERATE}

    async def put(self, node_id: str) -> None:
        # `N-S` 的第二条断言：账号必须仍持有锁定的 `node.operate`（契约 §8.6 :500、§9.6 :1189）
        perm.assert_can(self.current_user, "node", "node.operate", "maintenance")
        body = self.body_json()
        updated = await node.set_quota(
            self.db,
            node_id,
            body.get("quota"),
            body.get("expected_revision"),
        )
        await audit.record_for(
            self.db,
            self.current_user,
            "调整节点配额",
            f"{node_id} → {updated.get('quota')}（版本号 {updated.get('quota_revision')}）",
            ip=self.client_ip,
        )
        self.write_json(updated)


ROUTES = [
    (API_PREFIX + r"/nodes/([^/]+)/processes", NodeProcessHandler),
    (API_PREFIX + r"/nodes/([^/]+)/logs", NodeLogsHandler),
    (API_PREFIX + r"/nodes/([^/]+)/quota", NodeQuotaHandler),
]
