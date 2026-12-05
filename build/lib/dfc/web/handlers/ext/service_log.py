"""服务运行日志与组件状态：日志读取 / 上报接口（契约 §9.17.2）。

本模块只做 HTTP 语义与授权，存储与预算全部在
`dfc.services.system.service_log` 里。四条路由：

* ``GET  /api/v1/service-logs/sources``                    来源目录
* ``GET  /api/v1/service-logs/sources/{source_id}/entries`` 分页日志
* ``GET  /api/v1/nodes/{id}/runtime-logs``                 节点 worker/report 日志
* ``POST /api/v1/nodes/{id}/runtime-log-batches``          report 机器上传（节点凭据）

授权按契约 §9.17.1 更新后的口径：三条读路由**只核**平台模块 ``service_log``
（展示名「系统状态」）——``perm.can_platform(user, "service_log")``，不叠加 SUPER，
也不叠加 node 或 overview；管理员可为 normal/自定义角色显式开启。AUDITOR 仍仅
``audit``。上传不接受用户会话，只认当前有效 report 节点凭据，并强制 ``source_id``
属于路径里的 node。
"""

from __future__ import annotations

import json
from datetime import timedelta

from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import perm
from dfc.services.node import identity as identity_service
from dfc.services.system import service_log
from dfc.web.handlers.base import ApiHandler

API_PREFIX = r"/api/v1"

MODULE_ID = "service_log"
MODULE_LABEL = "系统状态"
MAX_PAGE_LIMIT = 200
DEFAULT_PAGE_LIMIT = 100
MAX_RANGE = timedelta(hours=24)


# ----------------------------------------------------------------------
# 授权
# ----------------------------------------------------------------------
def _forbidden(message: str, module_id: str) -> ApiError:
    return ApiError("auth.forbidden", message, data={"module_id": module_id})


def _require_service_log_read(handler: ApiHandler) -> None:
    """`service_log`（展示名「系统状态」）模块读权限；只核该模块布尔，不叠加 SUPER。"""
    user = handler.current_user
    if user is None:  # pragma: no cover - prepare 已拦截
        raise ApiError("auth.required", "未登录或会话已过期，请重新登录")
    if not perm.can_platform(user, MODULE_ID):
        raise _forbidden(
            f"当前账号没有「{MODULE_LABEL}」的访问权限",
            MODULE_ID,
        )


def _identity_roles(identity: dict) -> list[str]:
    """节点身份行里的 ``allowed_roles_json``（psycopg 可能已解码为 list）。"""
    value = identity.get("allowed_roles_json")
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    if not isinstance(value, list):
        return []
    return [str(item) for item in value if str(item).strip()]


def _permission_revision() -> int:
    try:
        return int(perm.gate().revision or 0)
    except Exception:  # pragma: no cover - 门对象异常时不放开
        return 0


def _user_key(handler: ApiHandler) -> str:
    user = handler.current_user or {}
    return str(user.get("id") or user.get("account") or "")


# ----------------------------------------------------------------------
# 参数解析
# ----------------------------------------------------------------------
def _parse_limit(handler: ApiHandler) -> int:
    raw = handler.get_query_argument("limit", None)
    if raw is None or raw == "":
        return DEFAULT_PAGE_LIMIT
    try:
        value = int(raw, 10)
    except (TypeError, ValueError) as exc:
        raise bad_param("limit", "必须是 1 到 200 之间的整数") from exc
    if value < 1 or value > MAX_PAGE_LIMIT:
        raise bad_param("limit", "必须是 1 到 200 之间的整数")
    return value


def _parse_level(handler: ApiHandler) -> str | None:
    raw = handler.get_query_argument("level", None)
    if raw is None or raw == "":
        return None
    if raw not in service_log.LEVELS:
        raise bad_param("level", "只允许 DEBUG/INFO/WARNING/ERROR")
    return raw


def _parse_trace_id(handler: ApiHandler) -> str | None:
    raw = handler.get_query_argument("trace_id", None)
    if raw is None or raw == "":
        return None
    if len(raw) > 128 or "\x00" in raw:
        raise bad_param("trace_id", "长度不能超过 128")
    return raw


def _parse_time(handler: ApiHandler, name: str):
    raw = handler.get_query_argument(name, None)
    if raw is None or raw == "":
        return None
    try:
        return service_log.parse_rfc3339(raw)
    except (ValueError, TypeError) as exc:
        raise bad_param(name, "必须是带时区的 RFC3339 时间") from exc


def _time_range(handler: ApiHandler):
    start = _parse_time(handler, "from")
    end = _parse_time(handler, "to")
    if start is not None and end is not None:
        if start > end:
            raise bad_param("from", "不能晚于 to")
        if end - start > MAX_RANGE:
            raise bad_param("from", "查询区间不能超过 24 小时")
    return start, end


# ----------------------------------------------------------------------
# 读取：来源目录
# ----------------------------------------------------------------------
class ServiceLogSourcesHandler(ApiHandler):
    """`GET /service-logs/sources`：分页列出可见来源。"""

    # 声明式权限供路由契约测试核对；实际判定在 _check_permission（含 SUPER 收紧）。
    required_perms = {"GET": (MODULE_ID, "")}

    async def _check_permission(self) -> None:
        _require_service_log_read(self)

    async def get(self) -> None:
        limit = _parse_limit(self)
        node_id = self.get_query_argument("node_id", None) or None
        if node_id is not None:
            if not service_log.is_valid_node_id(node_id):
                raise bad_param("node_id", "不是合法的节点标识")
        raw_cursor = self.get_query_argument("cursor", None) or None
        after: str | None = None
        if raw_cursor:
            payload = service_log.read_cursor(raw_cursor)
            if payload.get("k") != "sources" or payload.get("uid") != _user_key(self):
                raise ApiError("log.cursor_expired", "日志游标已过期，请重新从第一页读取")
            if int(payload.get("pr") or 0) != _permission_revision():
                raise ApiError("log.cursor_expired", "授权已变更，请重新从第一页读取")
            if payload.get("node") != node_id:
                raise bad_param("node_id", "筛选条件与游标不一致")
            after = payload.get("after") or None

        page = service_log.list_sources(node_id=node_id, after=after, limit=limit)
        if raw_cursor and page["catalog_revision"] != (payload or {}).get("cat"):
            raise ApiError("log.cursor_expired", "来源目录已变更，请重新从第一页读取")
        next_cursor = None
        if page["has_more"] and page["next_after"]:
            next_cursor = service_log.make_cursor(
                {
                    "k": "sources",
                    "uid": _user_key(self),
                    "pr": _permission_revision(),
                    "cat": page["catalog_revision"],
                    "node": node_id,
                    "after": page["next_after"],
                }
            )
        self.write_json(
            {
                "items": page["items"],
                "next_cursor": next_cursor,
                "has_more": page["has_more"],
            }
        )


# ----------------------------------------------------------------------
# 读取：来源日志分页
# ----------------------------------------------------------------------
def _read_log_page(handler: ApiHandler, source_id: str) -> None:
    """entries 与 runtime-logs 共用的读取与响应组装。"""
    limit = _parse_limit(handler)
    level = _parse_level(handler)
    trace_id = _parse_trace_id(handler)
    start, end = _time_range(handler)
    digest = service_log.filters_digest(
        level=level,
        trace_id=trace_id,
        from_ts=service_log.fmt_rfc3339(start) if start else None,
        to_ts=service_log.fmt_rfc3339(end) if end else None,
    )
    raw_cursor = handler.get_query_argument("cursor", None) or None
    after: int | None = None
    cursor_generation: int | None = None
    if raw_cursor:
        payload = service_log.read_cursor(raw_cursor)
        if payload.get("k") != "entries" or payload.get("uid") != _user_key(handler):
            raise ApiError("log.cursor_expired", "日志游标已过期，请重新从尾部读取")
        if int(payload.get("pr") or 0) != _permission_revision():
            raise ApiError("log.cursor_expired", "授权已变更，请重新从尾部读取")
        if payload.get("src") != source_id:
            raise bad_param("cursor", "游标与来源不匹配")
        if payload.get("f") != digest:
            raise bad_param("cursor", "游标与筛选条件不匹配")
        after = int(payload.get("p") or 0)
        cursor_generation = int(payload.get("gen") or 0)

    try:
        page = service_log.read_page(
            source_id,
            after=after,
            limit=limit,
            level=level,
            trace_id=trace_id,
            from_dt=start,
            to_dt=end,
        )
    except ApiError:
        raise
    if cursor_generation is not None and page["generation"] != cursor_generation:
        raise ApiError("log.cursor_expired", "日志代际已切换，请重新从尾部读取")
    if page["collection_state"] == "unavailable" and not page["items"]:
        raise ApiError(
            "common.not_ready",
            "该来源的日志采集尚未接通，请稍后重试",
        )

    next_cursor = None
    if page["position"]:
        next_cursor = service_log.make_cursor(
            {
                "k": "entries",
                "uid": _user_key(handler),
                "pr": _permission_revision(),
                "src": source_id,
                "gen": page["generation"],
                "f": digest,
                "p": page["position"],
            }
        )
    handler.write_json(
        {
            "source": page["source"],
            "items": page["items"],
            "next_cursor": next_cursor,
            "has_more": page["has_more"],
            "partial": page["partial"],
            "gaps": page["gaps"],
            "collection_state": page["collection_state"],
            "last_received_at": page["last_received_at"],
        }
    )


class ServiceLogEntriesHandler(ApiHandler):
    """`GET /service-logs/sources/{source_id}/entries`。"""

    required_perms = {"GET": (MODULE_ID, "")}

    async def _check_permission(self) -> None:
        _require_service_log_read(self)

    async def get(self, source_id: str) -> None:
        _read_log_page(self, source_id)


class NodeRuntimeLogsHandler(ApiHandler):
    """`GET /nodes/{id}/runtime-logs`：节点 worker/report 日志（只核 `service_log`）。"""

    required_perms = {"GET": (MODULE_ID, "")}

    async def _check_permission(self) -> None:
        _require_service_log_read(self)

    async def get(self, node_id: str) -> None:
        if not service_log.is_valid_node_id(node_id):
            raise bad_param("node_id", "不是合法的节点标识")
        component = self.get_query_argument("component", None)
        if not component:
            raise bad_param("component", "必须指定 dfc-worker 或 dfc-report")
        if component not in service_log.NODE_COMPONENTS:
            raise bad_param("component", "只允许 dfc-worker 或 dfc-report")
        _read_log_page(self, service_log.node_source_id(node_id, component))


# ----------------------------------------------------------------------
# 上传：report 机器端点
# ----------------------------------------------------------------------
class NodeRuntimeLogBatchHandler(ApiHandler):
    """`POST /nodes/{id}/runtime-log-batches`（仅 report 节点凭据）。"""

    perm_free = True

    async def prepare(self) -> None:
        self.current_user = None
        self.token = None
        if self.request.method == "OPTIONS":
            return
        self.set_header("X-Trace-ID", self.trace_id)

    async def post(self, node_id: str) -> None:
        if not service_log.is_valid_node_id(node_id):
            raise bad_param("node_id", "不是合法的节点标识")
        raw = self.request.body or b""
        if len(raw) > service_log.MAX_BATCH_BYTES:
            raise ApiError(
                "common.request_too_large",
                "上传批次超过 256KiB，请拆批后重试",
            )
        identity = await identity_service.authenticate_node(
            self.db,
            node_id,
            token=self.request.headers.get(identity_service.NODE_TOKEN_HEADER),
            key_id=self.request.headers.get(identity_service.NODE_KEY_ID_HEADER),
        )
        if "report" not in _identity_roles(identity):
            raise ApiError("auth.forbidden", "该节点凭据没有运行日志上报角色")
        payload = self.body_json()
        result = await service_log.ingest_node_batch(node_id=node_id, payload=payload)
        self.write_json(result)


ROUTES = [
    (API_PREFIX + r"/service-logs/sources", ServiceLogSourcesHandler),
    (API_PREFIX + r"/service-logs/sources/([^/]+)/entries", ServiceLogEntriesHandler),
    (API_PREFIX + r"/nodes/([^/]+)/runtime-logs", NodeRuntimeLogsHandler),
    (API_PREFIX + r"/nodes/([^/]+)/runtime-log-batches", NodeRuntimeLogBatchHandler),
]
