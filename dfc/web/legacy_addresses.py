"""已下线 / 从未注册的旧 API 地址清单（台账 §3.7 第 39 条的离线扫描输入）。

本模块**只有常量**：`tests/unit/test_legacy_api_addresses_404.py` 拿
:data:`LEGACY_ADDRESSES` 逐条比对 `dfc.web.routes.ROUTES`，证明这些旧地址没有被注册
回来（整条 404，或同路径只剩规范方法、旧方法 405）。清单不参与运行时装配。

收录口径：每条都必须能指到仓库里的一行依据（契约行号 / 生产代码注释 / 前端注册表 /
契约路由测试的「用户已删除」集合）。仓库和契约里找不到出处的旧形状（例如任务卡提到的
`/api/node/runtime-logs` 这类 `/api` 无 `v1` 前缀的形状）**不写进本清单**——它们在
`dfc.app:163` 的 `/(.*)` SPA 兜底下会返回 200 text/html，不是「404 的旧 API 地址」，
硬写成 404 断言只会得到假证据。这类形状记在 `docs/impl/subagents/api-scan.md` 的
「未覆盖项」里。

`kind` 字段区分两种下线形态，测试据此选断言：

* :data:`ROUTE_ABSENT`——整条路由不存在，请求落到 `ApiNotFoundHandler`（404 JSON 信封）；
* :data:`METHOD_ABSENT`——规范路径仍在，但**旧 HTTP 方法**没有实现（405），
  不能因为路径命中就以为旧调用还能用；
* :data:`SHADOWED_BY_OPAQUE_ROUTE`——没有专用路由，但被更宽的「不透明 ID 段」路由
  吃掉（例如 `/api/v1/operators/categories` 撞上 `/api/v1/operators/([^/]+)`），
  旧调用拿到的是「算子 categories 不存在」而不是分类列表。这种地址不能按「没有任何
  模式匹配」断言，只能断言**匹配它的模式只有那条不透明 ID 路由**。
"""

from __future__ import annotations

from dataclasses import dataclass

#: 整条路由不存在（404）。
ROUTE_ABSENT = "route_absent"
#: 规范路径存在，但该旧方法未实现（405）。
METHOD_ABSENT = "method_absent"
#: 无专用路由，但被更宽的不透明 ID 段路由吃掉（旧调用拿到别的资源的 404/400）。
SHADOWED_BY_OPAQUE_ROUTE = "shadowed_by_opaque_route"

#: 本模块清单里的地址一律带这个前缀：只有 `/api/v1` 之内的请求才由
#: `ApiNotFoundHandler` 回 404，前缀外的同形路径会掉进前端 SPA 兜底（200 text/html）。
API_PREFIX = "/api/v1"


@dataclass(frozen=True)
class LegacyAddress:
    """一条旧地址：具体示例路径 + 规范化模板 + 判旧依据。"""

    #: 旧调用用的 HTTP 方法（大写）。
    method: str
    #: 具体请求路径（占位符已替换成合法字面量，测试直接拿它匹配路由正则）。
    path: str
    #: 规范化模板（不带 `/api/v1` 前缀的写法也照抄契约原文，用于「模板不得回到路由表」）。
    template: str
    #: 为何判旧：一行依据（契约 :行号 / 代码位置 / 前端注册表）。
    reason: str
    #: :data:`ROUTE_ABSENT` / :data:`METHOD_ABSENT` / :data:`SHADOWED_BY_OPAQUE_ROUTE`。
    kind: str


LEGACY_ADDRESSES: tuple[LegacyAddress, ...] = (
    LegacyAddress(
        method="GET",
        path="/api/v1/nodes/node-1/logs",
        template=r"/api/v1/nodes/([^/]+)/logs",
        reason=(
            "契约 :1342/:2027 整节点文本日志下载已下线、旧 /nodes/{id}/logs 不注册；"
            "节点运行日志只走 /nodes/{id}/runtime-logs（node_ops.py:12-17、"
            "web/src/api/nodes.js:20 同口径）"
        ),
        kind=ROUTE_ABSENT,
    ),
    LegacyAddress(
        method="POST",
        path="/api/v1/flows/flow-1/publish",
        template=r"/api/v1/flows/([^/]+)/publish",
        reason=(
            "契约 :1146/:2087 流程发布只接受 /release；旧 /publish 别名按 :1142 不注册"
            "（dfc/web/routes.py:59 注释同口径）"
        ),
        kind=ROUTE_ABSENT,
    ),
    LegacyAddress(
        method="POST",
        path="/api/v1/flows/flow-1/schedule",
        template=r"/api/v1/flows/([^/]+)/schedule",
        reason="契约 :537 计划更新只接受 PUT；旧 POST 方法不注册、不转发",
        kind=METHOD_ABSENT,
    ),
    LegacyAddress(
        method="GET",
        path="/api/v1/executions/exe-1/chunks/chunk-1",
        template=r"/api/v1/executions/([^/]+)/chunks/([^/]+)",
        reason=(
            "契约 :555 块内容只由带 step 的规范路径按 chunk_id 定位、旧不带 step 路径不注册；"
            "规范形见 :550 /executions/{id}/steps/{step}/chunks/{chunk}"
            "（旧形状按 :555 反推，契约未逐字写出该字符串）"
        ),
        kind=ROUTE_ABSENT,
    ),
    LegacyAddress(
        method="GET",
        path="/api/v1/search",
        template=r"/api/v1/search",
        reason=(
            "2026-11-23 用户要求删除全局搜索，契约 §8 目录已无该行；"
            "tests/unit/test_contract_routes.py 的 USER_REMOVED_ROUTES 记录该删除"
        ),
        kind=ROUTE_ABSENT,
    ),
    LegacyAddress(
        method="GET",
        path="/api/v1/operators/categories",
        template=r"/api/v1/operators/categories",
        reason=(
            "契约 :520 明确不设全局算子分类接口（列表/维护走 /workspaces/{wid}/categories）；"
            "2026-12-01 删除后没有专用路由，该地址只会落进 /operators/([^/]+) 的算子标识位，"
            "被当作算子 categories 查询"
        ),
        kind=SHADOWED_BY_OPAQUE_ROUTE,
    ),
)

__all__ = [
    "API_PREFIX",
    "LEGACY_ADDRESSES",
    "METHOD_ABSENT",
    "ROUTE_ABSENT",
    "SHADOWED_BY_OPAQUE_ROUTE",
    "LegacyAddress",
]
