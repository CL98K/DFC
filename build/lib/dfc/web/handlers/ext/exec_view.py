"""执行只读视图（契约 §8.5 / §9.5）：块清单、块内容、bus、layout、日志。

全部是纯读接口：不创建/修改任何行，不创建 broker 资源，不推进消费位点。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import LOG_PAGE_SIZE, parse_paging
from dfc.services.exec import chunks, execution, logs
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

PERM_GROUP = "runtime"
PERM_ACTION = "execution.read"

#: 契约 §9.14 :1882：总线只提供有界实时快照，这些历史区间参数提交即 400
HISTORY_PARAMS = ("from", "to", "resolution", "window_s", "points_limit")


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


class StepChunkListHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/steps/{step}/chunks`：块的账本视图（分页）。"""

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str, step_id: str) -> None:
        page, size = parse_paging(self, default_size=LOG_PAGE_SIZE)
        payload = await chunks.list_chunks(
            self.db,
            self.current_user,
            execution_id,
            step_id,
            page=page,
            size=size,
            status=_text_arg(self, "status"),
            partition_id=_text_arg(self, "partition_id"),
            edge_id=_text_arg(self, "edge_id"),
            attempt=_int_arg(self, "attempt"),
            epoch=_int_arg(self, "epoch"),
        )
        self.write_json(payload)


class ChunkDataHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/steps/{step}/chunks/{chunk}`：单块业务内容。

    内容来自库内副本（`dfc_transform_chunk.payload` / `dfc_source_chunk.payload`）；
    取不到时按 `execution.chunk_expired` 报错，不会去 broker 现取。
    """

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str, step_id: str, chunk_id: str) -> None:
        payload = await chunks.chunk_content(
            self.db,
            self.current_user,
            execution_id,
            step_id,
            chunk_id,
            limit=self.get_query_argument("limit", None),
            edge_id=_text_arg(self, "edge_id"),
            partition_id=_text_arg(self, "partition_id"),
            attempt=_int_arg(self, "attempt"),
            epoch=_int_arg(self, "epoch"),
        )
        self.write_json(payload)


class CompatChunkDataHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/chunks/{chunk}`：**已弃用**的兼容入口（§8.5 :488）。

    契约原文：不带 `step` 无法唯一定位块，「按 §11 至少保留一个发布周期且 Deprecation
    窗口不少于 3 个月；**不能唯一定位时拒绝，不猜 step**」。

    所以这里不是「把 step 猜出来再转发给 step 路由」，而是直接把 `step_id=None` 交给
    `chunks.chunk_content`：该函数在无 step 时只在整条执行里找块，命中 0 行报
    `execution.chunk_not_found`（404）、命中多行（多次尝试 / 多分区 / 多 step）报
    `bad_param`（400）并提示用 edge_id / partition_id / attempt / epoch 收窄。拒绝比
    猜一个 step 更诚实——猜错会把别的 step 的块当成这一块，运维据此排障会走偏。

    新客户端应改用 `/executions/{id}/steps/{step}/chunks/{chunk}`；本类只为弃用窗口内
    的旧客户端保留，窗口结束后整类与下面的 ROUTE 一起删除。
    """

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str, chunk_id: str) -> None:
        payload = await chunks.chunk_content(
            self.db,
            self.current_user,
            execution_id,
            None,
            chunk_id,
            limit=self.get_query_argument("limit", None),
            edge_id=_text_arg(self, "edge_id"),
            partition_id=_text_arg(self, "partition_id"),
            attempt=_int_arg(self, "attempt"),
            epoch=_int_arg(self, "epoch"),
        )
        self.write_json(payload)


def _reject_history_params(handler: Any) -> None:
    """历史区间参数一律拒（§9.14 :1882）：GET 只读最新快照，不按请求回算历史。"""
    for name in HISTORY_PARAMS:
        if _text_arg(handler, name) is not None:
            raise bad_param(
                name,
                "总线只提供有界实时快照，不支持按历史区间查询，请去掉这个查询条件后重试",
            )


def _series_limit(handler: Any) -> int:
    """`series_limit` 默认 100、范围 1—200（§9.14 :1883）。

    非整数与越界同码：契约对这一维只给了 `bus.invalid_limit` 一个错误码。
    """
    raw = _text_arg(handler, "series_limit")
    if raw is None:
        return execution.BUS_SERIES_LIMIT_DEFAULT
    valid = raw.lstrip("+-").isdigit()
    limit = int(raw) if valid else 0
    if not valid or limit < 1 or limit > execution.BUS_SERIES_LIMIT_MAX:
        raise ApiError(
            "bus.invalid_limit",
            f"series_limit 必须是 1—{execution.BUS_SERIES_LIMIT_MAX} 之间的整数",
            data={"param": "series_limit", "min": 1, "max": execution.BUS_SERIES_LIMIT_MAX},
        )
    return limit


class ExecutionBusHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/bus`：bus 冻结拓扑 + 最新实时快照（只读）。

    不探测 broker、不建/删流、不推进位点；query 与 §9.14 overview 同参。
    """

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str) -> None:
        _reject_history_params(self)
        page, size = parse_paging(self, default_size=execution.BUS_PAGE_SIZE_DEFAULT)
        self.write_json(
            await execution.get_bus(
                self.db,
                self.current_user,
                execution_id,
                page=page,
                size=size,
                series_limit=_series_limit(self),
            )
        )


class ExecutionLayoutHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/layout`：stage / 节点 / 边 / 表屏障布局（只读）。"""

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str) -> None:
        self.write_json(await execution.get_layout(self.db, self.current_user, execution_id))


class ExecutionLogsHandler(ApiHandler):
    """`GET /api/v1/executions/{id}/logs`：执行日志（默认页大小 20）。"""

    required_perms = {"GET": ("execution_log", "read")}

    async def get(self, execution_id: str) -> None:
        page, size = parse_paging(self, default_size=LOG_PAGE_SIZE)
        payload = await logs.list_logs(
            self.db,
            self.current_user,
            execution_id,
            page=page,
            size=size,
            step=_text_arg(self, "step"),
            level=_text_arg(self, "level"),
        )
        self.write_json(payload)


ROUTES = [
    (API_PREFIX + r"/executions/([^/]+)/steps/([^/]+)/chunks", StepChunkListHandler),
    (API_PREFIX + r"/executions/([^/]+)/steps/([^/]+)/chunks/([^/]+)", ChunkDataHandler),
    # 兼容弃用入口（§8.5 :488）：只保留在 Deprecation 窗口内，窗口结束整行删除。
    (API_PREFIX + r"/executions/([^/]+)/chunks/([^/]+)", CompatChunkDataHandler),
    (API_PREFIX + r"/executions/([^/]+)/bus", ExecutionBusHandler),
    (API_PREFIX + r"/executions/([^/]+)/layout", ExecutionLayoutHandler),
    (API_PREFIX + r"/executions/([^/]+)/logs", ExecutionLogsHandler),
]
