"""路由注册：REST 按资源分文件，统一挂在 `/api/v1`（契约 §8 路由总表）。

装配规则（两条都是踩过的坑）：
- **顺序即匹配顺序**：Tornado 的 `RuleRouter` 首个匹配即返回，且**不按请求方法
  回退**，所以同一模式的多个方法必须由同一个类实现、只出现一条规则。
- **静态段优先于参数段**：`/roles` 必须先于 `/roles/([^/]+)` 之类，本文件的顺序
  就是契约 §8 表格的顺序（资源顺序），不要随意重排。

静态资源与 SPA 回退由 `dfc.app.make_app` 追加（需要 `config.WEB_DIST`）。
"""

from dfc.web.handlers import (
    auth,
    exec as exec_handlers,
    file_input,
    flow,
    lineage,
    meta,
    model,
    node,
    operator,
    overview,
    ws,
)
from dfc.web.handlers import ext
from dfc.web.handlers.base import ApiNotFoundHandler
from dfc.web.handlers.health import HealthHandler, ReadyHandler

API_PREFIX = r"/api/v1"


def _collect(*modules) -> list:
    """按给定顺序收集各模块的 `ROUTES`，顺带校验契约留给我们的两条硬约束。"""
    merged: list = []
    seen: set[str] = set()
    for module in modules:
        for pattern, handler in module.ROUTES:
            if pattern in seen:
                raise RuntimeError(f"路由模式重复注册：{pattern}")
            seen.add(pattern)
            merged.append((pattern, handler))
    return merged


ROUTES = (
    _collect(
        # §8.7 登录、用户、角色、权限
        auth,
        ext,
        # §8.1 概览
        overview,
        # §8.2 数据源（含首发 FILE 输入与表预览）
        meta,
        file_input,
        # §8.3 融合模型
        model,
        # §8.3.1 算子库
        operator,
        # §8.4 流程（release / 定时调度；旧 /publish 别名按契约 :1142 不注册）
        flow,
        # §8.5 执行
        exec_handlers,
        # §8.6 节点
        node,
        # §8.8 审计 / 系统 / 告警 / 定时 / 搜索 / 血缘
        lineage,
        # §8.11 实时推送（不走 required_perms，认证在首帧）
        ws,
    )
    # edge 的条目是 (pattern, handler[, kwargs])，统一补齐成三元组之前先原样保留
    + [
        # 运维探针（不是业务信封，见契约 §7.4）
        (r"/healthz", HealthHandler),
        (r"/readyz", ReadyHandler),
        # 未注册的 /api/v1/* 一律 404 失败体，不能落到 SPA 回退
        (API_PREFIX + r"/.*", ApiNotFoundHandler),
    ]
)
