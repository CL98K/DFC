"""WebSocket 协议常量、topic 解析与帧构造（架构 §8.11–§8.17）。

本模块只做「协议层」的事：不碰数据库、不碰 Tornado。WS handler 与 hub 共用它，
保证帧形状只有一处定义。

设计口径（逐条对应架构章节）：
- §8.12.1 信封：`{"type", "id"?, "ts"?, "data"}`；**不套 HTTP 的 `{code,message,data}`**。
- §8.12.2 单帧 ≤ 64 KB；日志行超 8 KB 截断并带 `truncated: true`。
- §8.11.2 首帧认证，5 秒内未认证即 `close(1008, "auth timeout")`；认证前任何非 auth 帧
  直接 `close(1008, "not authenticated")`，**不回错误帧**（避免暴露协议细节）。
- §8.11.3 会话失效用应用码：4001 session expired / 4002 account disabled。
- §8.11.4 单用户 10 条、全局 500 条；超出 4003 / 1013。
- §8.14.5 单连接最多 50 个 topic。
- §8.18.1 发送队列溢出先丢 `log.appended`，日志丢完仍溢出则 `close(1013, "consumer too slow")`。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from dfc.common import timeutil

# ---- 连接与帧限制（§8.11、§8.12.2、§8.14.5、§8.18.1） --------------------------
WS_PATH = "/api/v1/ws"
AUTH_TIMEOUT_SECONDS = 5.0
MAX_FRAME_BYTES = 64 * 1024
LOG_LINE_MAX_BYTES = 8 * 1024
MAX_TOPICS_PER_CONNECTION = 50
MAX_CONNECTIONS_PER_USER = 10
MAX_CONNECTIONS_GLOBAL = 500
QUEUE_MAX_ITEMS = 500
#: 发送队列的编码字节预算（§8.18.1 :2218 要求「同时限制条数与实际编码字节数」，
#: 但设计未给具体数值；这里取 8 MiB 作为单连接上限，超限走与条数相同的溢出策略）。
QUEUE_MAX_BYTES = 8 * 1024 * 1024
PING_INTERVAL_SECONDS = 20
PING_TIMEOUT_SECONDS = 10
SESSION_RECHECK_SECONDS = 60  # §8.11.3「不超过 60 秒周期复查」
LOG_RATE_PER_SECOND = 50  # §8.18.2

# ---- 关闭码（§8.11.2、§8.11.3、§8.11.4、§8.18.1） ----------------------------
CLOSE_AUTH_TIMEOUT = 1008
CLOSE_POLICY = 1008
CLOSE_FRAME_TOO_BIG = 1009
CLOSE_TOO_MANY_CONNECTIONS = 4003
CLOSE_SESSION_EXPIRED = 4001
CLOSE_ACCOUNT_DISABLED = 4002
CLOSE_SERVER_BUSY = 1013
CLOSE_CONSUMER_TOO_SLOW = 1013

# ---- error 帧的 code（§8.13.3，复用 HTTP 的 err 命名） ------------------------
ERR_BAD_FRAME = "common.bad_frame"
ERR_BAD_PARAM = "common.bad_param"
ERR_AUTH_REQUIRED = "auth.required"
ERR_UNKNOWN_TOPIC = "ws.unknown_topic"
ERR_FORBIDDEN = "ws.forbidden"
ERR_TOO_MANY_TOPICS = "ws.too_many_topics"

# ---- topic 与事件类型（§8.14.1、§8.15） --------------------------------------
TOPIC_EXECUTION_PREFIX = "execution:"
TOPIC_EXECUTIONS = "executions"
TOPIC_OVERVIEW = "overview"
TOPIC_ALERTS = "alerts"
TOPIC_NODES = "nodes"
AGGREGATE_TOPICS = (TOPIC_EXECUTIONS, TOPIC_OVERVIEW, TOPIC_ALERTS, TOPIC_NODES)

# 帧类型（§8.13）
TYPE_AUTH = "auth"
TYPE_SUBSCRIBE = "subscribe"
TYPE_UNSUBSCRIBE = "unsubscribe"
TYPE_PING = "ping"
TYPE_RESYNC = "resync"
TYPE_READY = "ready"
TYPE_SUBSCRIBED = "subscribed"
TYPE_EVENT = "event"
TYPE_PONG = "pong"
TYPE_ERROR = "error"
TYPE_CLOSING = "closing"

CLIENT_TYPES = frozenset({TYPE_AUTH, TYPE_SUBSCRIBE, TYPE_UNSUBSCRIBE, TYPE_PING, TYPE_RESYNC})

# 合并窗口（§8.18.2；毫秒）。合并必须在分配 seq 之前完成。
MERGE_WINDOWS_MS = {
    "summary.updated": 200,
    "counters.updated": 500,
    "node.updated": 1000,
}

# 环形缓冲只装状态事件；日志事件不进缓冲（§8.15.1）。
LOG_EVENT_KIND = "log.appended"
STATE_RING_CAPACITY = 1000

# 终态 topic 保留 5 分钟后自动退订（§8.15.2）。
FINISHED_TOPIC_TTL_SECONDS = 300

# ---- 节点页快照（接口契约 §7.6 :443、§9.6 :1278-1279） ------------------------
# 每个 `nodes` 订阅绑定一页及其过滤集；`snapshot_id` 是服务端不透明冻结页身份，
# 60 秒固定到期（不滑动），每会话最多保留 2 页，第 3 页淘汰最早页。
NODES_PAGE_SIZE_DEFAULT = 10
NODES_PAGE_SIZE_MAX = 200
NODES_PAGE_TTL_SECONDS = 60
MAX_NODES_PAGES_PER_SESSION = 2

#: `dfc_node.status` 闭集（迁移 `0028_node_control_heartbeat_resource.sql:38-40`
#: 的 `ck_node_status_closed`）。WS 订阅的 `status?` 过滤只接受这 4 个值。
NODE_STATUSES = ("pending", "online", "lost", "draining")

#: 节点 topic 的事件 `kind`：整页快照 / 页内增量 / 要求重取快照。
NODE_SNAPSHOT_KIND = "nodes.snapshot"
NODE_UPDATED_KIND = "node.updated"
NODE_RESYNC_KIND = "nodes.resync"

#: 单帧编码上限（§8.14.3 :2113「编码帧不超过 64 KiB」）。超预算的整页快照不分片投递，
#: 改由客户端用同一 `snapshot_id` 走授权 HTTP 快照。
NODES_SNAPSHOT_BUDGET_BYTES = MAX_FRAME_BYTES


class FrameError(ValueError):
    """客户端帧不合法；`code` 是回给前端的 §8.13.3 字符串码。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class TopicSpec:
    """`subscribe` 请求里的一个条目。`since_seq=0` 表示要全量快照。

    `nodes` topic 另带页参数（接口契约 §7.6 :443）：每个订阅绑定一页及其过滤集。
    其它 topic 忽略这些字段，等价于「不分页」。
    """

    topic: str
    since_seq: int = 0
    page: int = 1
    size: int = NODES_PAGE_SIZE_DEFAULT
    status: str | None = None
    include_deleted: bool = False
    snapshot_id: str | None = None

    def page_filter(self) -> dict:
        """规范化后的页过滤集（§9.6 :1278：绑定到 page/size/status/include_deleted）。"""
        return {
            "page": self.page,
            "size": self.size,
            "status": self.status,
            "include_deleted": self.include_deleted,
        }


@dataclass(frozen=True)
class TopicRef:
    """解析后的 topic：`kind` ∈ {"execution", "executions", "overview", "alerts", "nodes"}。"""

    kind: str
    name: str
    execution_id: str = ""

    @property
    def is_execution(self) -> bool:
        return self.kind == "execution"


def parse_topic(name: Any) -> TopicRef:
    """校验并拆分 topic 名。不合法抛 `FrameError(ws.unknown_topic)`。"""
    if not isinstance(name, str) or not name:
        raise FrameError(ERR_UNKNOWN_TOPIC, "topic 必须是非空字符串")
    name = name.strip()
    if name in AGGREGATE_TOPICS:
        return TopicRef(kind=name, name=name)
    if name.startswith(TOPIC_EXECUTION_PREFIX):
        execution_id = name[len(TOPIC_EXECUTION_PREFIX) :].strip()
        if not execution_id or "/" in execution_id or len(execution_id) > 64:
            raise FrameError(ERR_UNKNOWN_TOPIC, f"topic 名不合法：{name}")
        return TopicRef(kind="execution", name=name, execution_id=execution_id)
    raise FrameError(ERR_UNKNOWN_TOPIC, f"topic 名不合法：{name}")


def _encode(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)


def frame(type_: str, data: Any = None, *, reply_id: str | None = None) -> str:
    """服务端 → 客户端帧的**文本**形式（§8.12.1：只用文本帧）。"""
    payload: dict[str, Any] = {"type": type_}
    if reply_id is not None:
        payload["id"] = reply_id
    payload["ts"] = timeutil.fmt()
    payload["data"] = {} if data is None else data
    return _encode(payload)


def ready_frame(*, user: dict, instance_id: str, reply_id: str | None = None) -> str:
    """§8.16.1：`ready` 必须带 `instance_id`，客户端据此识别进程重启。"""
    return frame(
        TYPE_READY,
        {"user": user, "instance_id": instance_id, "protocol": 1},
        reply_id=reply_id,
    )


def event_frame(*, topic: str, seq: int, kind: str, payload: Any) -> str:
    """§8.15 event 帧。`seq` 在同一 topic 内严格递增无空洞。"""
    return frame(
        TYPE_EVENT,
        {"topic": topic, "seq": seq, "kind": kind, "payload": payload},
    )


def node_snapshot_frame(
    *,
    topic: str,
    snapshot_id: str,
    base_seq: int,
    revision: int,
    page: int,
    size: int,
    total: int,
    online_count: int,
    items: Any,
) -> str:
    """§7.6 :443 整页快照：`snapshot_id/base_seq/revision` 建立增量屏障。

    快照是**整页原子替换**——客户端收到后用这一页完整替换本地页与统计，不做增量合并。
    """
    return frame(
        TYPE_EVENT,
        {
            "topic": topic,
            "kind": NODE_SNAPSHOT_KIND,
            "seq": base_seq,
            "snapshot_id": snapshot_id,
            "base_seq": base_seq,
            "revision": revision,
            "page": page,
            "size": size,
            "total": total,
            "online_count": online_count,
            "items": list(items or ()),
        },
    )


def node_delta_frame(
    *,
    topic: str,
    seq: int,
    snapshot_id: str,
    prev_seq: int,
    revision: int,
    payload: Any,
) -> str:
    """§7.6 :443 页内成员未变的指标更新：完整节点 DTO + 所属快照/前驱/当前 revision。

    `payload` 保持裸节点 DTO（与 HTTP `GET /nodes` 的 item 同构），不在这里再包一层。
    """
    return frame(
        TYPE_EVENT,
        {
            "topic": topic,
            "kind": NODE_UPDATED_KIND,
            "seq": seq,
            "snapshot_id": snapshot_id,
            "prev_seq": prev_seq,
            "revision": revision,
            "payload": payload,
        },
    )


def node_resync_frame(*, topic: str, snapshot_id: str = "", reason: str = "") -> str:
    """成员移出/移入页、页身份失效或缺帧：要求客户端按 `snapshot_id` 重取整页快照。"""
    return frame(
        TYPE_RESYNC,
        {"topic": topic, "kind": NODE_RESYNC_KIND, "reason": reason, "snapshot_id": snapshot_id},
    )


def log_event_frame(*, topic: str, kind: str, payload: Any, dropped: int = 0) -> str:
    """日志事件帧：不消耗状态 seq（§8.15.1），可带 `dropped` 计数。"""
    data: dict[str, Any] = {"topic": topic, "kind": kind, "payload": payload}
    if dropped:
        data["dropped"] = dropped
    return frame(TYPE_EVENT, data)


def error_frame(code: str, message: str, *, reply_id: str | None = None) -> str:
    return frame(TYPE_ERROR, {"code": code, "message": message}, reply_id=reply_id)


def pong_frame(reply_id: str | None = None) -> str:
    return frame(TYPE_PONG, {}, reply_id=reply_id)


def resync_frame(topic: str, reason: str = "") -> str:
    return frame(TYPE_RESYNC, {"topic": topic, "reason": reason})


def closing_frame(reason: str, code: int = CLOSE_POLICY) -> str:
    """§8.13.2：先发 `closing`（带原因），300 ms 后 close，让前端能显示提示。"""
    return frame(TYPE_CLOSING, {"reason": reason, "code": code})


def topic_revoked_frame(topic: str) -> str:
    """§8.14.4：角色被改后失去权限的 topic 立即停推并通知前端。"""
    return frame(TYPE_EVENT, {"topic": topic, "kind": "topic.revoked", "payload": {"topic": topic}})


def frame_size(text: str) -> int:
    """帧的编码字节数（用于 64 KB 上限与队列背压预算）。"""
    return len(text.encode("utf-8"))


def truncate_log(text: Any, limit: int = LOG_LINE_MAX_BYTES) -> tuple[str, bool]:
    """§8.12.2：日志行超 8 KB 截断并标记 `truncated`。"""
    if text is None:
        return "", False
    value = text if isinstance(text, str) else str(text)
    raw = value.encode("utf-8")
    if len(raw) <= limit:
        return value, False
    return raw[:limit].decode("utf-8", errors="ignore"), True


# ---- 客户端帧解析 -------------------------------------------------------------


@dataclass
class ClientFrame:
    type: str
    reply_id: str | None = None
    data: dict = field(default_factory=dict)


def parse_client_frame(raw: str | bytes) -> ClientFrame:
    """解析客户端帧。不合法一律 `FrameError(common.bad_frame|common.bad_param)`。"""
    if isinstance(raw, bytes):
        if len(raw) > MAX_FRAME_BYTES:
            raise FrameError(ERR_BAD_FRAME, "帧超过 64 KB")
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise FrameError(ERR_BAD_FRAME, "帧不是合法的 UTF-8") from exc
    if len(raw.encode("utf-8")) > MAX_FRAME_BYTES:
        raise FrameError(ERR_BAD_FRAME, "帧超过 64 KB")
    try:
        body = json.loads(raw)
    except ValueError as exc:
        raise FrameError(ERR_BAD_FRAME, "帧不是合法 JSON") from exc
    if not isinstance(body, dict):
        raise FrameError(ERR_BAD_FRAME, "帧必须是 JSON 对象")
    type_ = body.get("type")
    if not isinstance(type_, str) or not type_:
        raise FrameError(ERR_BAD_FRAME, "帧缺少 type")
    reply_id = body.get("id")
    if reply_id is not None and not isinstance(reply_id, str):
        raise FrameError(ERR_BAD_PARAM, "id 必须是字符串")
    data = body.get("data")
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise FrameError(ERR_BAD_PARAM, "data 必须是对象")
    return ClientFrame(type=type_, reply_id=reply_id, data=data)


def parse_subscribe(frame: ClientFrame) -> list[TopicSpec]:
    """§8.14.2：`topics` 是 `[{topic, since_seq?}]` 数组；空数组合法（无操作）。"""
    raw = frame.data.get("topics")
    if not isinstance(raw, list):
        raise FrameError(ERR_BAD_PARAM, "topics 必须是数组")
    specs: list[TopicSpec] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, dict):
            raise FrameError(ERR_BAD_PARAM, "topics 的每一项必须是对象")
        ref = parse_topic(item.get("topic"))
        since = item.get("since_seq", 0)
        if since is None:
            since = 0
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise FrameError(ERR_BAD_PARAM, "since_seq 必须是非负整数")
        page, size, status, include_deleted, snapshot_id = _node_page_args(item, ref)
        if ref.name in seen:
            continue
        seen.add(ref.name)
        specs.append(
            TopicSpec(
                topic=ref.name,
                since_seq=since,
                page=page,
                size=size,
                status=status,
                include_deleted=include_deleted,
                snapshot_id=snapshot_id,
            )
        )
    return specs


def _node_page_args(item: dict, ref: TopicRef) -> tuple[int, int, str | None, bool, str | None]:
    """解析 `nodes` 订阅的页参数（§7.6 :443，规范化口径同 §9.6 :1278）。

    非 `nodes` topic 一律用默认页（等价「不分页」），避免把节点页参数塞进别的 topic。
    `size` 超上限按 §4.3 夹取到 200（与 HTTP `GET /nodes` 同口径）；其余非法值一律
    `FrameError(common.bad_param)`。
    """
    if ref.kind != TOPIC_NODES:
        return 1, NODES_PAGE_SIZE_DEFAULT, None, False, None
    page = item.get("page", 1)
    if page is None:
        page = 1
    if not isinstance(page, int) or isinstance(page, bool) or page < 1:
        raise FrameError(ERR_BAD_PARAM, "page 必须是从 1 开始的整数")
    size = item.get("size", NODES_PAGE_SIZE_DEFAULT)
    if size is None:
        size = NODES_PAGE_SIZE_DEFAULT
    if not isinstance(size, int) or isinstance(size, bool) or size < 1:
        raise FrameError(ERR_BAD_PARAM, "size 必须是从 1 开始的整数")
    size = min(size, NODES_PAGE_SIZE_MAX)
    status = item.get("status")
    if status is not None:
        if not isinstance(status, str) or status not in NODE_STATUSES:
            raise FrameError(
                ERR_BAD_PARAM,
                "status 必须是 pending/online/lost/draining 之一",
            )
    include_deleted = item.get("include_deleted", False)
    if include_deleted is None:
        include_deleted = False
    if not isinstance(include_deleted, bool):
        raise FrameError(ERR_BAD_PARAM, "include_deleted 必须是布尔值")
    snapshot_id = item.get("snapshot_id")
    if snapshot_id is not None and (not isinstance(snapshot_id, str) or not snapshot_id):
        raise FrameError(ERR_BAD_PARAM, "snapshot_id 必须是非空字符串")
    return page, size, status, include_deleted, snapshot_id


def parse_unsubscribe(frame: ClientFrame) -> list[str]:
    raw = frame.data.get("topics")
    if not isinstance(raw, list):
        raise FrameError(ERR_BAD_PARAM, "topics 必须是数组")
    names: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item:
            raise FrameError(ERR_BAD_PARAM, "退订项必须是 topic 字符串")
        names.append(item)
    return names