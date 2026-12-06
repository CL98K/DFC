"""WS 订阅中心：连接注册、topic 状态机、环形缓冲、合并窗口、重放与背压。

架构口径（逐条对应章节）：
- §8.14.4 每个 topic 用与 HTTP **同一**权限判定与实体过滤函数；订阅绑
  `permission_revision`，角色改动后 `revalidate()` 立即停推失去权限的 topic。
- §8.15.1 状态事件不可丢（进 per-topic 环形缓冲、序号连续）；日志事件不进缓冲、
  不消耗状态 seq，可丢。
- §8.16.1 每 topic 独立计数器从 1 起、进程内单调、**不持久化**；`ready` 带
  `instance_id`，进程重启后客户端要丢全部本地 seq 重订。
- §8.16.2 每 topic 最多 1000 条状态事件；**先入缓冲再广播**。
- §8.16.3 重连三种情况：缓冲内→delta；早于缓冲起点/晚于当前→resync/snapshot。
- §8.18.1 发送队列溢出先丢最旧 `log.appended`，日志丢完仍溢出→`consumer too slow`。
- §8.18.2 合并窗口在**分配 seq 之前**生效；`node.updated` 按 node_id 各留最新。

本模块不 import tornado，也不直接执行 SQL：快照与授权由调用方（lifecycle/handler）
通过构造参数注入，这样 hub 可以被单测完全确定性地驱动。
"""

from __future__ import annotations

import json
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from dfc.services.realtime import protocol as ws

import logging

log = logging.getLogger(__name__)

# 合并窗口 → 毫秒（复用 protocol 的唯一真源）
MERGE_WINDOWS_MS = ws.MERGE_WINDOWS_MS

#: 整页节点快照的单帧字节预算（§8.14.3 :2113「编码帧不超过 64 KiB」、§7.6 :443）。
#: 超预算时不发该帧、也**不**判慢：改发保留同一 `snapshot_id` 的 `nodes.resync`，
#: 由客户端用 `GET /nodes?...&snapshot_id=` 取冻结页；订阅与连接继续存活，
#: 屏障后的增量仍按同一 `snapshot_id` 下发。
NODES_SNAPSHOT_BUDGET_BYTES = ws.NODES_SNAPSHOT_BUDGET_BYTES

SnapshotProvider = Callable[[dict, ws.TopicRef], Awaitable[Any]]
Authorizer = Callable[[dict, ws.TopicRef], bool]
#: `(user, ref) -> 是否有权看这个实体`：execution topic 的实体级复核（审计 R02）。
#: 矩阵判定只回答「模块能不能进」，具体某个执行是否可见必须复用 HTTP 的实体校验。
EntityAuthorizer = Callable[[dict, ws.TopicRef], Awaitable[bool]]
RevisionProvider = Callable[[], Awaitable[int]]
#: 告警事件的可见范围：`None` = 全局可见，`frozenset` = 成员空间集合（§9.15 末段）
AlertVisibility = Callable[[dict], Awaitable[Any]]
#: `(user, spec) -> 页描述 dict`：`nodes` 订阅的冻结页（含 `snapshot_id` 与页内 id 集）。
NodePageProvider = Callable[[dict, ws.TopicSpec], Awaitable[dict]]


class HubError(Exception):
    """订阅/注册类错误：`code` 回给前端的 §8.13.3 字符串码，`close_code` 非空则断开连接。"""

    def __init__(self, code: str, message: str, *, close_code: int | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.close_code = close_code


# ---- 发送队列（§8.18.1） ------------------------------------------------------


class OutQueue:
    """单连接的待发队列。

    溢出策略完全按 §8.18.1（架构 :2218）：**条数与编码字节数同时受限**，先丢最旧的
    日志事件，日志丢完仍溢出才算「消费太慢」。绝不阻塞生产者——`push()` 永远立即返回。
    单帧超过 64 KiB 也不入队（§8.14.3 :2113），直接按「帧过大」标记慢消费者，由
    handler 关连接并要求重取快照。
    """

    __slots__ = ("_items", "_max", "_max_bytes", "_bytes", "_slow", "_slow_reason", "_dropped_logs")

    def __init__(
        self,
        max_items: int = ws.QUEUE_MAX_ITEMS,
        max_bytes: int = ws.QUEUE_MAX_BYTES,
    ) -> None:
        self._items: deque[tuple[str, str, int]] = deque()
        self._max = max(1, int(max_items))
        self._max_bytes = max(1, int(max_bytes))
        self._bytes = 0
        self._slow = False
        self._slow_reason = ""
        self._dropped_logs = 0

    @property
    def slow(self) -> bool:
        return self._slow

    @property
    def slow_reason(self) -> str:
        """溢出原因（给 `closing` 帧用）：空串表示没有溢出。"""
        return self._slow_reason

    @property
    def dropped_logs(self) -> int:
        return self._dropped_logs

    @property
    def bytes(self) -> int:
        return self._bytes

    def __len__(self) -> int:
        return len(self._items)

    def set_max(self, value: int) -> None:
        """测试用：缩小窗口以便确定性地触发溢出。"""
        self._max = max(1, int(value))

    def set_max_bytes(self, value: int) -> None:
        """测试用：缩小字节预算以便确定性地触发溢出。"""
        self._max_bytes = max(1, int(value))

    def push(self, text: str, kind: str, ref: Any | None = None) -> None:
        size = ws.frame_size(text)
        if kind == ws.NODE_SNAPSHOT_KIND and size > NODES_SNAPSHOT_BUDGET_BYTES:
            # §7.6 :443「超过 64KB 时由同一 GET /nodes 携 snapshot_id 获取冻结页」：
            # 整页快照超预算**不算消费太慢**——换成保留页身份的 resync 提示帧，
            # 连接/订阅存活，屏障后的 delta 仍带同一个 snapshot_id。
            text = self._snapshot_too_big(text)
            kind = ws.NODE_RESYNC_KIND
            size = ws.frame_size(text)
        if size > ws.MAX_FRAME_BYTES:
            # §8.14.3 :2113 单帧上限；宁可让客户端重取快照也不发超限帧
            self._mark_slow("frame too big")
            return
        if not self._make_room(size):
            # 没有日志可丢了：标记消费太慢，队列不再增长（后续由 handler 断开）
            self._mark_slow("consumer too slow")
            return
        self._items.append((text, kind, size, ref))
        self._bytes += size

    @staticmethod
    def _snapshot_too_big(text: str) -> str:
        """把超预算的 `nodes.snapshot` 帧降级成保留页身份的 `nodes.resync` 帧。

        契约 §7.6 :443 要求超 64 KiB 的快照由客户端用**同一个** `snapshot_id` 走授权
        HTTP 取冻结页，所以这里必须把原帧的 `snapshot_id` 抄进 resync 帧；抄不到
        （帧不是预期的 JSON 形状）时退化为空身份，让客户端重新取首页而不是永久卡住。
        """
        try:
            data = json.loads(text).get("data") or {}
        except (ValueError, AttributeError):
            data = {}
        snapshot_id = data.get("snapshot_id") if isinstance(data, dict) else None
        topic = data.get("topic") if isinstance(data, dict) else None
        return ws.node_resync_frame(
            topic=str(topic or ws.TOPIC_NODES),
            snapshot_id=str(snapshot_id or ""),
            reason="frame too big",
        )

    def _make_room(self, size: int) -> bool:
        """按条数与字节数两个维度腾位，只允许丢日志事件（§8.18.1）。"""
        if size > self._max_bytes:
            # 空队列也放不下的单帧：腾位没有意义，直接判慢（客户端重取快照）
            return False
        while self._items and (
            len(self._items) >= self._max or self._bytes + size > self._max_bytes
        ):
            if not self._drop_oldest_log():
                return False
        return True

    def _mark_slow(self, reason: str) -> None:
        self._slow = True
        if not self._slow_reason:
            self._slow_reason = reason

    def _drop_oldest_log(self) -> bool:
        for index, (_, kind, size, _ref) in enumerate(self._items):
            if kind == ws.LOG_EVENT_KIND:
                del self._items[index]
                self._bytes -= size
                self._dropped_logs += 1
                return True
        return False

    def drain(self) -> list[str]:
        items = [item[0] for item in self._items]
        self._items.clear()
        self._bytes = 0
        return items

    def drain_items(self) -> list[tuple[str, Any | None]]:
        """出队并带出 topic 引用：execution topic 的帧必须在出队时再复核实体可见性。"""
        items = [(text, ref) for text, _kind, _size, ref in self._items]
        self._items.clear()
        self._bytes = 0
        return items


# ---- topic 状态 ---------------------------------------------------------------


@dataclass
class TopicState:
    """一个 topic 的序号与状态事件缓冲。"""

    name: str
    seq: int = 0
    ring: deque[tuple[int, str, Any]] = field(
        default_factory=lambda: deque(maxlen=ws.STATE_RING_CAPACITY)
    )
    finished_at: float | None = None

    @property
    def oldest_seq(self) -> int:
        """环形缓冲里最旧的、仍可重放的 seq；空缓冲时返回「下一个 seq」。"""
        return self.ring[0][0] if self.ring else self.seq + 1

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def append(self, seq: int, kind: str, payload: Any) -> None:
        self.ring.append((seq, kind, payload))

    def events_after(self, since_seq: int) -> list[tuple[int, str, Any]]:
        return [item for item in self.ring if item[0] > since_seq]


@dataclass
class Subscriber:
    """一条连接。"""

    conn_id: str
    user: dict
    account: str
    queue: OutQueue = field(default_factory=OutQueue)
    topics: set[str] = field(default_factory=set)
    permission_revision: int = 0
    alive: bool = True
    #: 告警可见范围：None=全局、frozenset=成员空间集合；`alerts_known` 为 False 时一律不可见
    alerts_visible: frozenset[str] | None = None
    alerts_known: bool = False
    #: 每个 topic 绑定的冻结页（目前只有 `nodes`）；键为 topic 名，值为页描述 dict。
    #: 无绑定时该 topic 走「共用文本」路径，行为与分页前完全一致。
    pages: dict[str, dict] = field(default_factory=dict)


# ---- 订阅中心 -----------------------------------------------------------------


class Hub:
    """进程内订阅中心。

    `snapshot_provider(user, topic_ref) -> payload` 负责给出与 HTTP 同构的快照；
    `authorizer(user, topic_ref) -> bool` 负责 §8.14.4 的矩阵级判定（复用 HTTP 的
    权限矩阵）；`entity_authorizer(user, topic_ref) -> bool`（可选）负责实体级复核，
    只对 execution topic 生效——delta 重放与周期复核都必须经过它（审计 R02：只判矩阵
    会让「不该看这个执行」的账号带上 `since_seq` 继续收事件）。
    `revision_provider() -> int` 读当前权限版本。
    """

    def __init__(
        self,
        *,
        snapshot_provider: SnapshotProvider,
        authorizer: Authorizer,
        entity_authorizer: EntityAuthorizer | None = None,
        revision_provider: RevisionProvider | None = None,
        alert_visibility: AlertVisibility | None = None,
        node_page_provider: NodePageProvider | None = None,
        instance_id: str | None = None,
    ) -> None:
        self.instance_id = instance_id or f"i-{uuid.uuid4().hex[:12]}"
        self._snapshot = snapshot_provider
        self._authorize = authorizer
        self._entity_authorize = entity_authorizer
        self._revision = revision_provider
        self._alert_visibility = alert_visibility
        self._node_page = node_page_provider
        self._topics: dict[str, TopicState] = {}
        self._subs: dict[str, Subscriber] = {}
        self._by_topic: dict[str, set[str]] = {}
        self._by_user: dict[str, set[str]] = {}
        self._pending: dict[tuple[str, str, str], tuple[float, Any]] = {}
        self._ref_cache: dict[str, ws.TopicRef | None] = {}

    # ---- 连接注册（§8.11.4） -------------------------------------------------

    def register(self, conn_id: str, user: dict, *, permission_revision: int = 0) -> Subscriber:
        account = str(user.get("account") or "")
        if len(self._by_user.get(account, ())) >= ws.MAX_CONNECTIONS_PER_USER:
            raise HubError(
                ws.ERR_BAD_PARAM,
                f"同一账号最多 {ws.MAX_CONNECTIONS_PER_USER} 条实时连接",
                close_code=ws.CLOSE_TOO_MANY_CONNECTIONS,
            )
        if len(self._subs) >= ws.MAX_CONNECTIONS_GLOBAL:
            raise HubError(
                ws.ERR_BAD_PARAM,
                "服务端实时连接数已满，请稍后重试",
                close_code=ws.CLOSE_SERVER_BUSY,
            )
        sub = Subscriber(
            conn_id=conn_id,
            user=user,
            account=account,
            permission_revision=permission_revision,
        )
        self._subs[conn_id] = sub
        self._by_user.setdefault(account, set()).add(conn_id)
        return sub

    def unregister(self, conn_id: str) -> None:
        sub = self._subs.pop(conn_id, None)
        if sub is None:
            return
        sub.alive = False
        for topic in list(sub.topics):
            self._detach(conn_id, topic)
        conns = self._by_user.get(sub.account)
        if conns is not None:
            conns.discard(conn_id)
            if not conns:
                self._by_user.pop(sub.account, None)

    def subscriber(self, conn_id: str) -> Subscriber | None:
        return self._subs.get(conn_id)

    def topic_seq(self, topic: str) -> int:
        """该 topic 当前已分配的最后一个 seq；未建 topic 返回 0。"""
        state = self._topics.get(topic)
        return state.seq if state is not None else 0

    @property
    def connection_count(self) -> int:
        return len(self._subs)

    def connections_of(self, account: str) -> list[Subscriber]:
        return [self._subs[cid] for cid in self._by_user.get(account, ()) if cid in self._subs]

    # ---- 订阅 ---------------------------------------------------------------

    async def _can_entity(self, user: dict, ref: ws.TopicRef) -> bool:
        """execution topic 的实体级复核（审计 R02）。

        只对 execution topic 生效；未注入钩子时保持既有行为（离线驱动/单测）。返回
        False 时调用方一律按 `ws.forbidden` 处理，异常不向上泄漏。
        """
        if not ref.is_execution:
            return True
        if self._entity_authorize is None:
            # 契约 §496：生产路径缺回调即拒绝，「未注入」不得当成默认放行政策。
            return False
        try:
            decision = await self._entity_authorize(user, ref)
        except Exception:  # 查询失败一律拒绝，且不把异常泄漏到 WS 层
            log.warning("实时实体授权查询失败，按无权处理：%s", ref.name, exc_info=True)
            return False
        # 契约 §496：只采信严格布尔，真值/非布尔结果都按无权处理。
        return decision is True

    async def take_frames(self, conn_id: str) -> list[str]:
        """取出该连接可下发的帧：execution topic 的每一帧都重新过实体谓词。

        契约 §496 要求在线 delta/广播与首次订阅执行同一谓词，只看订阅时刻的判定会
        让撤权后的连接继续收排队中的执行事件；这里逐帧复核，任何失败都丢弃该帧
        （fail-closed），连接与其余 topic 不受影响。
        """
        sub = self._subs.get(conn_id)
        if sub is None:
            return []
        frames: list[str] = []
        for text, ref in sub.queue.drain_items():
            if ref is not None:
                if not self._authorize(sub.user, ref):
                    continue
                if not await self._can_entity(sub.user, ref):
                    continue
            frames.append(text)
        return frames

    async def subscribe(self, conn_id: str, specs: list[ws.TopicSpec]) -> dict[str, dict]:
        """按 §8.14.2 处理订阅：**任一 topic 无权限 → 整个请求失败**。

        返回 `subscribed` 帧需要的 `{topic: {seq, replay, payload}}`。

        节点页快照（§7.6 :443）超过单帧预算 `NODES_SNAPSHOT_BUDGET_BYTES`（= 64 KiB）时
        不发整页：该 topic 的应答改为 `replay="resync"` + `payload={snapshot_id, reason}`，
        并发一帧保留**同一个** `snapshot_id` 的 `nodes.resync`，由客户端按 §7.6 用该
        `snapshot_id` 走授权 `GET /nodes` 取冻结页，屏障后的 delta 继续带这个 id。
        连接与订阅都保持存活（超预算不等于消费太慢，不触发 close 1013）。
        """
        sub = self._subs.get(conn_id)
        if sub is None or not sub.alive:
            raise HubError(ws.ERR_AUTH_REQUIRED, "连接未认证", close_code=ws.CLOSE_POLICY)

        refs: list[ws.TopicRef] = []
        for spec in specs:
            ref = ws.parse_topic(spec.topic)
            if not self._authorize(sub.user, ref):
                raise HubError(ws.ERR_FORBIDDEN, f"没有订阅「{ref.name}」的权限")
            # 实体级复核与快照同源：delta 重放不得绕过它（审计 R02）
            if not await self._can_entity(sub.user, ref):
                raise HubError(ws.ERR_FORBIDDEN, f"没有订阅「{ref.name}」的权限")
            refs.append(ref)

        if any(ref.kind == ws.TOPIC_ALERTS for ref in refs):
            await self._ensure_alert_scope(sub)

        new_names = {ref.name for ref in refs if ref.name not in sub.topics}
        if len(sub.topics) + len(new_names) > ws.MAX_TOPICS_PER_CONNECTION:
            raise HubError(
                ws.ERR_TOO_MANY_TOPICS,
                f"单条连接最多订阅 {ws.MAX_TOPICS_PER_CONNECTION} 个 topic",
            )

        answer: dict[str, dict] = {}
        for spec, ref in zip(specs, refs):
            state = self._topics.get(ref.name) or self._ensure_topic(ref.name)
            if ref.kind == ws.TOPIC_NODES and self._node_page is not None:
                payload = await self._node_snapshot(sub, ref, spec, state.seq)
                if self._snapshot_frame_size(ref.name, payload) > NODES_SNAPSHOT_BUDGET_BYTES:
                    # §7.6 :443：整页超 64 KiB 时不发整页，改让客户端用**同一个**
                    # `snapshot_id` 走授权 HTTP 取冻结页；订阅照常建立（`sub.pages`
                    # 已由 `_node_snapshot` 绑定），屏障后的 delta 仍带该 `snapshot_id`。
                    snapshot_id = str(payload.get("snapshot_id") or "")
                    answer[ref.name] = {
                        "seq": state.seq,
                        "replay": "resync",
                        "payload": {"snapshot_id": snapshot_id, "reason": "frame too big"},
                    }
                    self._attach(conn_id, ref.name)
                    sub.queue.push(
                        ws.node_resync_frame(
                            topic=ref.name, snapshot_id=snapshot_id, reason="frame too big"
                        ),
                        ws.NODE_RESYNC_KIND,
                    )
                    continue
                answer[ref.name] = {"seq": state.seq, "replay": "snapshot", "payload": payload}
                self._attach(conn_id, ref.name)
                continue
            if spec.since_seq and spec.since_seq > 0:
                replay, events = self._resume(state, spec.since_seq, sub)
                if replay == "delta":
                    answer[ref.name] = {"seq": state.seq, "replay": "delta", "events": events}
                    self._attach(conn_id, ref.name)
                    continue
                # 缓冲里没有客户端要的那一段：退回全量快照（§8.16.3）
            payload = await self._snapshot(sub.user, ref)
            answer[ref.name] = {"seq": state.seq, "replay": "snapshot", "payload": payload}
            self._attach(conn_id, ref.name)
        if self._revision is not None:
            sub.permission_revision = await self._revision()
        return answer

    def unsubscribe(self, conn_id: str, names: list[str]) -> list[str]:
        sub = self._subs.get(conn_id)
        if sub is None:
            return []
        removed: list[str] = []
        for name in names:
            if name in sub.topics:
                self._detach(conn_id, name)
                removed.append(name)
        return removed

    def _exec_ref(self, topic: str) -> ws.TopicRef | None:
        """topic 名 → 引用；只有 execution topic 需要出队前复核，其它返回 None。"""
        if not topic.startswith(ws.TOPIC_EXECUTION_PREFIX):
            return None
        cached = self._ref_cache.get(topic, False)
        if cached is not False:
            return cached
        try:
            ref: ws.TopicRef | None = ws.parse_topic(topic)
        except Exception:
            ref = None
        if ref is not None and not ref.is_execution:
            ref = None
        self._ref_cache[topic] = ref
        return ref

    def _attach(self, conn_id: str, topic: str) -> None:
        sub = self._subs.get(conn_id)
        if sub is None:
            return
        sub.topics.add(topic)
        self._by_topic.setdefault(topic, set()).add(conn_id)

    def _detach(self, conn_id: str, topic: str) -> None:
        sub = self._subs.get(conn_id)
        if sub is not None:
            sub.topics.discard(topic)
            sub.pages.pop(topic, None)
        conns = self._by_topic.get(topic)
        if conns is not None:
            conns.discard(conn_id)
            if not conns:
                self._by_topic.pop(topic, None)

    async def _node_snapshot(
        self, sub: Subscriber, ref: ws.TopicRef, spec: ws.TopicSpec, base_seq: int
    ) -> dict:
        """取一页冻结节点快照并绑定到该订阅（§7.6 :443、§9.6 :1278-1279）。

        页身份由注入的 `node_page_provider` 给出（会话主体 + 权限版本 + 过滤 + page/size
        全部绑进 `snapshot_id`）；绑定关系存进 `sub.pages`，`_emit` 用它决定这条连接该收
        页内增量还是「重取快照」信号。
        """
        page = await self._node_page(sub.user, spec)
        sub.pages[ref.name] = page
        answer = {
            "snapshot_id": page["snapshot_id"],
            "base_seq": base_seq,
            "revision": page["revision"],
            "page": page["page"],
            "size": page["size"],
            "total": page["total"],
            "online_count": page["online_count"],
            "items": page["items"],
            # 页身份来源（`http` = 复用 4A 的 `snp_*` 冻结页；`local` = 回落自建）
            "source": page.get("source", "http"),
        }
        if page.get("fallback_reason"):
            answer["fallback_reason"] = page["fallback_reason"]
        return answer

    @staticmethod
    def _snapshot_frame_size(topic: str, payload: dict) -> int:
        """按「整页快照帧」实际编码尺寸估算字节数（§8.14.3 :2113 单帧 ≤64 KiB）。

        节点页快照的整页帧由 `protocol.node_snapshot_frame` 生成；这里构造同一形状
        的帧再量 UTF-8 字节，保证「量到的尺寸 = 客户端会收到的尺寸」，不用 payload
        本身体积近似（JSON 封套与键名也有开销）。
        """
        text = ws.node_snapshot_frame(
            topic=topic,
            snapshot_id=str(payload.get("snapshot_id") or ""),
            base_seq=int(payload.get("base_seq") or 0),
            revision=int(payload.get("revision") or 0),
            page=int(payload.get("page") or 1),
            size=int(payload.get("size") or 0),
            total=int(payload.get("total") or 0),
            online_count=int(payload.get("online_count") or 0),
            items=payload.get("items") or (),
        )
        return ws.frame_size(text)

    # ---- 权限撤销（§8.14.4） -------------------------------------------------

    async def revalidate(self, conn_id: str) -> tuple[list[str], bool]:
        """重算一条连接的订阅。

        返回 `(被撤销的 topic 列表, 是否必须断开)`。断开条件：角色被降权后该连接仍在
        订阅别人的执行（§8.14.4 最后一句）。
        """
        sub = self._subs.get(conn_id)
        if sub is None:
            return [], False
        revoked: list[str] = []
        must_close = False
        for name in list(sub.topics):
            ref = ws.parse_topic(name)
            # 矩阵被撤或实体归属已变，都立即停推（审计 R02：周期复核不能只查矩阵）
            if not self._authorize(sub.user, ref) or not await self._can_entity(sub.user, ref):
                self._detach(conn_id, name)
                revoked.append(name)
                # 执行 topic 失去权限且账号角色已变 → 断开（不留在页面上看别人的运行）
                if ref.is_execution:
                    must_close = True
        if ws.TOPIC_ALERTS in sub.topics:
            await self._ensure_alert_scope(sub)
        if self._revision is not None:
            sub.permission_revision = await self._revision()
        return revoked, must_close

    def revoke_account(self, account: str) -> list[Subscriber]:
        """账号被禁用/删除：返回该账号全部连接，由 handler 逐个关闭。"""
        return self.connections_of(account)

    # ---- 发布 ---------------------------------------------------------------

    def publish(self, topic: str, kind: str, payload: Any, *, now: float | None = None) -> int | None:
        """发布一条事件。

        合并类事件（§8.18.2）先入待合并槽并返回 `None`；其余立即分配 seq 并广播，
        返回该 seq。
        """
        window = MERGE_WINDOWS_MS.get(kind)
        if window is not None:
            stamp = time.monotonic() if now is None else now
            key = (topic, kind, self._merge_key(kind, payload))
            previous = self._pending.get(key)
            merged = payload if previous is None else self._merge_payload(kind, previous[1], payload)
            self._pending[key] = (stamp, merged)
            return None
        return self._emit(topic, kind, payload, now=now)

    def flush(self, now: float | None = None) -> list[int]:
        """把到窗口的合并事件落成正式事件（分配 seq 后再广播，§8.18.2）。"""
        stamp = time.monotonic() if now is None else now
        emitted: list[int] = []
        for key, (created, payload) in list(self._pending.items()):
            topic, kind, _ = key
            window = MERGE_WINDOWS_MS.get(kind, 0)
            if stamp - created < window / 1000.0:
                continue
            self._pending.pop(key, None)
            if topic not in self._by_topic:
                continue  # 没人在看，丢掉合并槽（状态可从 HTTP 快照重建）
            seq = self._emit(topic, kind, payload, now=stamp)
            if seq is not None:
                emitted.append(seq)
        return emitted

    def subscribed_topics(self) -> set[str]:
        """当前有人订阅的 topic 集合。

        库扫描 watcher（`dfc/services/realtime/watcher.py`）靠它决定本轮扫什么：
        没人看的 topic 一点都不查，扫描成本才不随页面停留而浪费（§8.19.1）。
        """
        return set(self._by_topic)

    def publish_log(
        self, topic: str, kind: str, payload: Any, *, dropped: int = 0
    ) -> None:
        """发布一条日志事件：**不分配状态 seq、不进环形缓冲**（§8.15.1）。

        日志是唯一允许丢的事件类型：它不参与 `since_seq` 增量重放（状态缓冲里放日志会
        把 1000 条的窗口挤爆），客户端补历史走 HTTP 日志分页。因此这里直接编码成帧塞进
        各连接队列，绕开 `_emit` 的 seq/缓冲逻辑。
        """
        if topic not in self._by_topic:
            return
        text = ws.log_event_frame(topic=topic, kind=kind, payload=payload, dropped=dropped)
        for conn_id in tuple(self._by_topic.get(topic, ())):
            sub = self._subs.get(conn_id)
            if sub is None or not sub.alive:
                continue
            sub.queue.push(text, kind, self._exec_ref(topic))

    def pending_count(self) -> int:
        return len(self._pending)

    @staticmethod
    def _merge_key(kind: str, payload: Any) -> str:
        if kind == "node.updated" and isinstance(payload, dict):
            return str(payload.get("id") or payload.get("node") or "")
        return ""

    @staticmethod
    def _merge_payload(kind: str, previous: Any, current: Any) -> Any:
        """`counters.updated` 只含变化字段，合并即浅合并；其余整条替换。"""
        if kind == "counters.updated" and isinstance(previous, dict) and isinstance(current, dict):
            merged = dict(previous)
            merged.update(current)
            return merged
        return current

    def _emit(self, topic: str, kind: str, payload: Any, *, now: float | None = None) -> int:
        state = self._topics.get(topic) or self._ensure_topic(topic)
        seq = state.next_seq()
        state.append(seq, kind, payload)  # §8.16.2 先入缓冲再广播
        if kind == "execution.finished":
            state.finished_at = time.monotonic() if now is None else now
        text = ws.event_frame(topic=topic, seq=seq, kind=kind, payload=payload)
        for conn_id in tuple(self._by_topic.get(topic, ())):
            sub = self._subs.get(conn_id)
            if sub is None or not sub.alive:
                continue
            if not self._visible_event(sub, topic, kind, payload):
                continue
            frame_text = self._node_text(sub, topic, kind, payload, seq, text)
            if frame_text is None:
                continue
            sub.queue.push(frame_text, kind, self._exec_ref(topic))
        return seq

    def _node_text(
        self,
        sub: Subscriber,
        topic: str,
        kind: str,
        payload: Any,
        seq: int,
        default: str,
    ) -> str | None:
        """节点事件按订阅者的冻结页分片（§7.6 :443）。

        - 节点在页内 → 带该页 `snapshot_id`/前驱/当前 revision 的增量帧；
        - 节点不在页内（成员移出/移入、或订阅时未带页）→ 解绑该页并回一条
          「重取快照」信号，**绝不下发不在本页的节点**（也即越权节点不外泄）；
        - 其它 topic 或该连接没有页绑定 → 沿用共用文本（与分页前行为一致）。
        """
        if topic != ws.TOPIC_NODES:
            return default
        page = sub.pages.get(topic)
        if page is None:
            # 页已作废（见下面的 resync 分支）或从未建立。有页能力时绝不下发：
            # 此时任何节点事件都属于「不在本页」的越权范围，必须丢弃等客户端重取快照。
            # 只有在没有页能力（旧行为/单测直接订阅）时才沿用全量推送。
            return default if self._node_page is None else None
        node_id = ""
        if isinstance(payload, dict):
            node_id = str(payload.get("id") or payload.get("node") or "")
        if node_id and node_id in page.get("ids", ()):
            return ws.node_delta_frame(
                topic=topic,
                seq=seq,
                snapshot_id=page["snapshot_id"],
                prev_seq=max(0, seq - 1),
                revision=page["revision"],
                payload=payload,
            )
        sub.pages.pop(topic, None)
        # 解绑后旧的页身份立刻作废：resync 帧不带旧 `snapshot_id`（空串=「无有效页」），
        # 客户端必须重新订阅取一份**新**页身份（契约 :1279「失效依 §7.6 重新取快照」）。
        return ws.node_resync_frame(
            topic=topic,
            snapshot_id="",
            reason="page membership changed",
        )

    # ---- 缓冲与重放（§8.15.1、§8.16.3） -------------------------------------

    def _ensure_topic(self, name: str) -> TopicState:
        state = self._topics.get(name)
        if state is None:
            state = TopicState(name=name)
            self._topics[name] = state
        return state

    def topic_state(self, name: str) -> TopicState | None:
        return self._topics.get(name)

    async def _ensure_alert_scope(self, sub: Subscriber) -> None:
        """算出该连接对告警事件的可见范围（§9.15：订阅与每次 delta 复用授权谓词）。

        没有注入谓词时按「不可见」处理——保守失败，绝不默认放行。
        """
        if self._alert_visibility is None:
            sub.alerts_visible = frozenset()
            sub.alerts_known = True
            return
        value = await self._alert_visibility(sub.user)
        sub.alerts_visible = None if value is None else frozenset(value)
        sub.alerts_known = True

    def _visible_event(self, sub: Subscriber, topic: str, kind: str, payload: Any) -> bool:
        """按订阅者过滤告警事件；其它 topic 不受影响。"""
        if topic != ws.TOPIC_ALERTS:
            return True
        if not sub.alerts_known or not isinstance(payload, dict):
            return False
        if sub.alerts_visible is None:
            return True
        workspace_id = payload.get("workspace_id")
        if not workspace_id:
            return False
        return str(workspace_id) in sub.alerts_visible

    def _resume(
        self, state: TopicState, since_seq: int, sub: Subscriber | None = None
    ) -> tuple[str, list[tuple[int, str, Any]]]:
        if since_seq > state.seq:
            return "resync", []
        if since_seq < state.oldest_seq - 1:
            return "resync", []
        events = state.events_after(since_seq)
        if sub is not None:
            events = [
                event for event in events if self._visible_event(sub, state.name, event[1], event[2])
            ]
        return "delta", events

    def replay(self, topic: str, since_seq: int) -> tuple[str, list[tuple[int, str, Any]]]:
        """客户端主动 `resync`：返回 `(snapshot|delta|resync, events)`。"""
        state = self._topics.get(topic)
        if state is None:
            return "snapshot", []
        if since_seq <= 0:
            return "snapshot", []
        return self._resume(state, since_seq)

    # ---- 清理（§8.15.2） ----------------------------------------------------

    def sweep(self, now: float | None = None) -> list[str]:
        """终态 topic 保留 5 分钟后自动退订并关缓冲。"""
        stamp = time.monotonic() if now is None else now
        gone: list[str] = []
        for name, state in list(self._topics.items()):
            if state.finished_at is None:
                continue
            if stamp - state.finished_at < ws.FINISHED_TOPIC_TTL_SECONDS:
                continue
            for conn_id in list(self._by_topic.get(name, ())):
                sub = self._subs.get(conn_id)
                if sub is not None:
                    sub.queue.push(ws.resync_frame(name, "执行已结束"), "resync")
                self._detach(conn_id, name)
            self._topics.pop(name, None)
            gone.append(name)
        for key, (created, payload) in list(self._pending.items()):
            if stamp - created >= max(1.0, ws.FINISHED_TOPIC_TTL_SECONDS):
                self._pending.pop(key, None)
        return gone

    def mark_finished(self, topic: str, now: float | None = None) -> None:
        """由 `execution.finished` 之外的路径（例如放行清理）标记终态时刻。"""
        state = self._topics.get(topic)
        if state is not None and state.finished_at is None:
            state.finished_at = time.monotonic()