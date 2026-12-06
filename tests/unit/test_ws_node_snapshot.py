"""节点状态 WS 快照 + 增量（W-NODE-PAGE-SNAPSHOT 4B）单测。

对应设计：
- `docs/design/可观测性.md` §6.2：状态 WS 只推「快照 + 增量」，`snapshot_id`/`base_seq`
  建立屏障，`seq` 仅同实例可比；缺帧、溢出、断线一律取新快照，不回放补偿；
  membership/角色变化即撤订阅并重新鉴权。
- `docs/design/接口契约.md` §7.6 `nodes` 订阅：每个订阅绑一页 + 过滤集，快照含
  `snapshot_id/revision/items/total/page/size/online_count`；成员移出/移入该页即整页重取。
- `docs/design/数织云DFC架构设计.md` §8.18.1：队列同时限条数与编码字节数，帧 ≤64 KiB，
  溢出先丢 `log.appended`，丢完仍溢出 → `close(1013, "consumer too slow")`。

六条用例对应 Lead 裁定的六项必测；两条反证（去掉溢出关闭 / 去掉权限变更撤订阅）
分别打在 `test_slow_consumer_is_closed_with_explicit_reason` 与
`test_revoked_or_offpage_node_is_not_pushed` 上。

本机 `.venv` 没有 pytest-asyncio，统一用 `asyncio.run`。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from dfc.services.realtime import hub as hub_mod
from dfc.services.realtime import protocol as ws
from dfc.services.realtime import snapshot as snap


def _run(factory) -> Any:
    return asyncio.run(factory())


def _page_desc(
    snapshot_id: str = "np-test-1",
    ids: tuple[str, ...] = ("n1", "n2"),
    *,
    revision: int = 7,
    total: int = 5,
    online_count: int = 3,
) -> dict:
    """一页冻结节点的描述（形状同 `snapshot._descriptor`）。"""
    items = [{"id": node_id, "name": node_id, "status": "online"} for node_id in ids]
    return {
        "snapshot_id": snapshot_id,
        "revision": revision,
        "page": 1,
        "size": 10,
        "status": None,
        "include_deleted": False,
        "total": total,
        "online_count": online_count,
        "items": items,
        "ids": frozenset(ids),
    }


class _Providers:
    """不碰库的最小实现：只记录调用并回固定快照。"""

    def __init__(self, page: dict | None = None) -> None:
        self.page = page or _page_desc()
        self.snapshot_calls: list[str] = []
        self.page_calls: list[ws.TopicSpec] = []

    def authorize(self, user: dict, ref: ws.TopicRef) -> bool:
        return (user or {}).get("role") in ("super", "auditor")

    async def snapshot(self, user: dict, ref: ws.TopicRef) -> Any:
        self.snapshot_calls.append(ref.name)
        return {"topic": ref.name, "seq": 0}

    async def revision(self) -> int:
        return 1

    async def node_page(self, user: dict, spec: ws.TopicSpec) -> dict:
        self.page_calls.append(spec)
        return dict(self.page)


def _hub(page: dict | None = None) -> tuple[hub_mod.Hub, _Providers]:
    providers = _Providers(page)
    hub = hub_mod.Hub(
        snapshot_provider=providers.snapshot,
        authorizer=providers.authorize,
        revision_provider=providers.revision,
        node_page_provider=providers.node_page,
        instance_id="i-node-test",
    )
    return hub, providers


def _frames(queue) -> list[dict]:
    return [json.loads(text) for text in queue.drain()]


# ---- ① 首帧快照带 snapshot_id / base_seq / revision ---------------------------


def test_node_snapshot_frame_carries_page_identity() -> None:
    async def scenario() -> None:
        hub, providers = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})

        answer = await hub.subscribe("c1", [ws.TopicSpec("nodes", page=1, size=10)])
        payload = answer["nodes"]["payload"]

        assert answer["nodes"]["replay"] == "snapshot"
        assert payload["snapshot_id"] == "np-test-1"
        assert payload["base_seq"] == 0  # 全新 topic 的基准序号
        assert payload["revision"] == 7
        assert payload["page"] == 1 and payload["size"] == 10
        assert payload["total"] == 5 and payload["online_count"] == 3
        assert [item["id"] for item in payload["items"]] == ["n1", "n2"]
        # 页绑定被记住，_emit 才能按页分片
        assert hub.subscriber("c1").pages["nodes"]["snapshot_id"] == "np-test-1"
        assert providers.page_calls and providers.page_calls[0].page == 1

        # 帧本身也要带三标识（客户端据此建立屏障）
        frame = json.loads(ws.node_snapshot_frame(
            topic="nodes",
            snapshot_id=payload["snapshot_id"],
            base_seq=payload["base_seq"],
            revision=payload["revision"],
            page=payload["page"],
            size=payload["size"],
            total=payload["total"],
            online_count=payload["online_count"],
            items=payload["items"],
        ))
        data = frame["data"]
        assert data["kind"] == ws.NODE_SNAPSHOT_KIND
        for key in ("snapshot_id", "base_seq", "revision"):
            assert key in data

    _run(scenario)


# ---- ② 增量 seq 严格递增、合并窗口内不重放旧值 --------------------------------


def test_node_delta_seq_is_monotonic_and_merged() -> None:
    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        queue = hub.subscriber("c1").queue
        queue.drain()

        # 同一节点在 1s 合并窗口内连发两次 → 只保留最新值，且只占一个 seq
        assert hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 10}, now=100.0) is None
        assert hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 11}, now=100.1) is None
        hub.publish("nodes", "node.updated", {"id": "n2", "cpu": 20}, now=100.2)
        assert hub.flush(now=102.0) == [1, 2]

        frames = _frames(queue)
        assert [frame["data"]["seq"] for frame in frames] == [1, 2]
        assert [frame["data"]["payload"]["cpu"] for frame in frames] == [11, 20]
        # 每帧都绑同一页身份，并带前驱序号
        assert {frame["data"]["snapshot_id"] for frame in frames} == {"np-test-1"}
        assert [frame["data"]["prev_seq"] for frame in frames] == [0, 1]
        # 已消费过的序号不再重放
        assert hub.replay("nodes", 2)[1] == []

    _run(scenario)


# ---- ③ 溢出 → 关闭并给明确原因（反证点：去掉溢出关闭本用例必红）---------------


def test_slow_consumer_is_closed_with_explicit_reason() -> None:
    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        queue = hub.subscriber("c1").queue

        # 字节预算压到 1：任何状态帧都放不下，且没有日志帧可丢 → 必须标慢
        queue.set_max_bytes(1)
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 1}, now=200.0)
        hub.flush(now=205.0)

        assert queue.slow is True
        assert queue.slow_reason == "consumer too slow"
        assert queue.drain() == []  # 溢出的帧不入队（不回放补偿）

        closing = json.loads(ws.closing_frame(queue.slow_reason, ws.CLOSE_CONSUMER_TOO_SLOW))
        assert closing["type"] == ws.TYPE_CLOSING
        assert closing["data"] == {"reason": "consumer too slow", "code": ws.CLOSE_CONSUMER_TOO_SLOW}

        # 条数预算同样生效：先丢最旧的日志帧，丢不动才标慢
        queue2 = hub_mod.OutQueue()
        queue2.set_max(2)
        queue2.push('{"k":"state1"}', "summary.updated")
        queue2.push('{"k":"log1"}', ws.LOG_EVENT_KIND)
        queue2.push('{"k":"state2"}', "summary.updated")
        assert queue2.slow is False and queue2.dropped_logs == 1

    _run(scenario)


# ---- ③b handler 层：慢消费者必须被 1013 关闭（反证点）----------------------


def test_pump_closes_slow_consumer_with_1013() -> None:
    """`WSHandler._pump` 必须按 `slow_reason` 关闭连接（§8.18.1 :2218）。

    反证：删掉 `_pump` 里的 `if sub.queue.slow:` 分支，本用例必红。
    """

    from dfc.web.handlers import ws as ws_handler

    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        queue = hub.subscriber("c1").queue
        queue.set_max_bytes(1)
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 1}, now=600.0)
        hub.flush(now=605.0)
        assert queue.slow is True

        class _FakeHandler:
            conn_id = "c1"
            _closed = False
            _pumping = False

            def __init__(self) -> None:
                self.sent: list[str] = []
                self.closed: tuple[int, str] | None = None

            def _send(self, text: str) -> None:
                self.sent.append(text)

            def close(self, code: int, reason: str | None = None) -> None:
                self.closed = (code, reason)

        previous = ws_handler._RUNTIME.hub
        ws_handler._RUNTIME.hub = hub
        fake = _FakeHandler()
        try:
            await ws_handler.WSHandler._pump(fake)  # type: ignore[arg-type]
        finally:
            ws_handler._RUNTIME.hub = previous

        assert fake.closed == (ws.CLOSE_CONSUMER_TOO_SLOW, "consumer too slow")
        closing = json.loads(fake.sent[0])
        assert closing["type"] == ws.TYPE_CLOSING
        assert closing["data"] == {"reason": "consumer too slow", "code": 1013}

    _run(scenario)


# ---- ④ 撤权 / 成员移出页后不再下发（反证点：去掉撤订阅本用例必红）-------------


def test_revoked_or_offpage_node_is_not_pushed() -> None:
    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        queue = hub.subscriber("c1").queue
        queue.drain()

        # 页外节点：只回「重取快照」，绝不下发该节点的 DTO
        hub.publish("nodes", "node.updated", {"id": "n9", "cpu": 99}, now=300.0)
        hub.flush(now=305.0)
        frames = _frames(queue)
        assert len(frames) == 1
        assert frames[0]["type"] == ws.TYPE_RESYNC
        assert frames[0]["data"]["kind"] == ws.NODE_RESYNC_KIND
        assert "n9" not in json.dumps(frames, ensure_ascii=False)
        assert hub.subscriber("c1").pages == {}  # 页绑定已解，等客户端重取

        # 撤权：revalidate 撤掉 nodes 订阅，之后一帧都不给
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        hub._authorize = lambda user, ref: False
        revoked, must_close = await hub.revalidate("c1")
        assert revoked == ["nodes"]
        assert must_close is False  # 节点主题失权只撤订阅，不断连接

        queue.drain()
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 1}, now=310.0)
        hub.flush(now=320.0)
        assert hub.subscriber("c1").queue.drain() == []
        assert "nodes" not in hub.subscriber("c1").topics

    _run(scenario)


# ---- ④b 成员移出页：resync 作废旧页身份，重取得到新身份（Lead 追加必测）-------


def test_membership_change_resync_voids_old_page_identity() -> None:
    """成员移出该页 → 下一帧是 resync，且不再声称旧 `snapshot_id`（旧页作废）。

    契约 `接口契约.md:443/:1279`：页/过滤变化须重取快照、失效依 §7.6 重新取；
    resync 帧以空 `snapshot_id` 表示「无有效页」，新身份只能由重新订阅产生。
    """

    async def scenario() -> None:
        hub, providers = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        old_id = hub.subscriber("c1").pages["nodes"]["snapshot_id"]
        queue = hub.subscriber("c1").queue
        queue.drain()

        hub.publish("nodes", "node.updated", {"id": "n9", "cpu": 99}, now=500.0)
        hub.flush(now=505.0)
        frames = _frames(queue)
        assert len(frames) == 1
        frame = frames[0]
        assert frame["type"] == ws.TYPE_RESYNC
        assert frame["data"]["kind"] == ws.NODE_RESYNC_KIND
        assert frame["data"]["reason"] == "page membership changed"
        assert frame["data"]["snapshot_id"] == ""
        assert frame["data"]["snapshot_id"] != old_id  # 旧页身份已作废
        assert hub.subscriber("c1").pages == {}

        providers.page["snapshot_id"] = "np-test-2"
        answer = await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        assert answer["nodes"]["payload"]["snapshot_id"] == "np-test-2"
        assert answer["nodes"]["payload"]["snapshot_id"] != old_id
        assert hub.subscriber("c1").pages["nodes"]["snapshot_id"] == "np-test-2"

    _run(scenario)


# ---- ⑤ 序号缺口 / 超前 → 只能重取快照 ----------------------------------------


def test_gap_in_node_sequence_requires_new_snapshot() -> None:
    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 5}, now=400.0)
        assert hub.flush(now=405.0) == [1]

        assert hub.replay("nodes", 1)[0] == "delta"
        assert hub.replay("nodes", 3)[0] == "resync"  # 客户端序号超前 = 漏帧
        assert hub.replay("nodes", 0)[0] == "snapshot"
        # 断线重连也从快照起，不从旧 seq 续
        assert (await hub.subscribe("c1", [ws.TopicSpec("nodes")]))["nodes"]["replay"] == "snapshot"

    _run(scenario)


# ---- ⑥ 单帧 > 64 KiB 不投递，要求重取快照 ------------------------------------


def test_oversized_frame_is_not_queued() -> None:
    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        queue = hub.subscriber("c1").queue

        too_big = "x" * (ws.MAX_FRAME_BYTES + 1)
        queue.push(too_big, "node.updated")
        assert queue.slow is True
        assert queue.slow_reason == "frame too big"
        assert queue.drain() == []
        assert ws.frame_size(too_big) > ws.MAX_FRAME_BYTES

        # 恰好等于上限仍然是合法帧
        queue2 = hub_mod.OutQueue()
        queue2.push("y" * ws.MAX_FRAME_BYTES, "node.updated")
        assert queue2.slow is False

    _run(scenario)


# ---- 页身份：id ASC / 过滤 / 复用 / 60s 到期 / 参数不符 -----------------------


def test_node_page_binds_identity_and_filters() -> None:
    async def scenario() -> None:
        rows = [
            {"id": "n3", "status": "online"},
            {"id": "n1", "status": "online"},
            {"id": "n2", "status": "lost"},
        ]
        original_list = snap.node_service.list_nodes
        original_revision = snap.revision

        async def fake_list_nodes(db, *, include_deleted: bool = False):
            assert include_deleted is False
            return list(rows)

        async def fake_revision(db) -> int:
            return 11

        snap.node_service.list_nodes = fake_list_nodes  # type: ignore[assignment]
        snap.revision = fake_revision  # type: ignore[assignment]
        snap.reset_node_pages()
        try:
            db = object()
            first = await snap.node_page(
                db, {"account": "u1"}, ws.TopicSpec("nodes", page=1, size=2), now=1000.0
            )
            assert [item["id"] for item in first["items"]] == ["n1", "n2"]  # id ASC
            assert first["total"] == 3 and first["page"] == 1 and first["size"] == 2
            assert first["revision"] == 11
            assert first["online_count"] == 2

            # 同主体 + 同权限版本 + 同过滤集 → 复用同一冻结页
            again = await snap.node_page(
                db,
                {"account": "u1"},
                ws.TopicSpec("nodes", page=1, size=2, snapshot_id=first["snapshot_id"]),
                now=1000.5,
            )
            assert again["snapshot_id"] == first["snapshot_id"]
            assert again["items"] == first["items"]

            # 参数不符（换页）→ 拒绝，不偷偷返原页
            for bad_spec in (
                ws.TopicSpec("nodes", page=2, size=2, snapshot_id=first["snapshot_id"]),
                ws.TopicSpec("nodes", page=1, size=5, snapshot_id=first["snapshot_id"]),
            ):
                try:
                    await snap.node_page(db, {"account": "u1"}, bad_spec, now=1001.0)
                except snap.HubError as exc:
                    assert exc.code == ws.ERR_BAD_PARAM
                else:  # pragma: no cover
                    raise AssertionError("参数不符的 snapshot_id 必须拒绝")

            # 别的会话拿同一 ID 也不给
            try:
                await snap.node_page(
                    db,
                    {"account": "u2"},
                    ws.TopicSpec("nodes", page=1, size=2, snapshot_id=first["snapshot_id"]),
                    now=1001.0,
                )
            except snap.HubError as exc:
                assert exc.code == ws.ERR_BAD_PARAM
            else:  # pragma: no cover
                raise AssertionError("跨会话 snapshot_id 必须拒绝")

            # 60 秒固定到期（不滑动）
            try:
                await snap.node_page(
                    db,
                    {"account": "u1"},
                    ws.TopicSpec("nodes", page=1, size=2, snapshot_id=first["snapshot_id"]),
                    now=1061.0,
                )
            except snap.HubError as exc:
                assert exc.code == ws.ERR_BAD_PARAM
            else:  # pragma: no cover
                raise AssertionError("过期 snapshot_id 必须拒绝")

            # status 过滤 + 每会话最多 2 页（第 3 页淘汰最早）
            online = await snap.node_page(
                db, {"account": "u1"}, ws.TopicSpec("nodes", status="online"), now=2000.0
            )
            assert online["total"] == 2 and [i["id"] for i in online["items"]] == ["n1", "n3"]
            third = await snap.node_page(
                db, {"account": "u1"}, ws.TopicSpec("nodes", size=1), now=2001.0
            )
            assert third["snapshot_id"] not in {first["snapshot_id"], online["snapshot_id"]}
            try:
                await snap.node_page(
                    db,
                    {"account": "u1"},
                    ws.TopicSpec("nodes", page=1, size=2, snapshot_id=first["snapshot_id"]),
                    now=2002.0,
                )
            except snap.HubError:
                pass
            else:  # pragma: no cover
                raise AssertionError("第 3 页应淘汰最早的页")
        finally:
            snap.node_service.list_nodes = original_list  # type: ignore[assignment]
            snap.revision = original_revision  # type: ignore[assignment]
            snap.reset_node_pages()

    _run(scenario)


# ---- ⑦ 整页快照超 64 KiB：降级为同 snapshot_id 的 resync（§7.6 :443） ----------


def _big_page(snapshot_id: str = "np-big", count: int = 2000) -> dict:
    """一页足够大的冻结节点（整页帧超过 `NODES_SNAPSHOT_BUDGET_BYTES`）。"""
    ids = tuple(f"n{index:04d}" for index in range(count))
    page = _page_desc(snapshot_id, ids)
    page["size"] = count
    page["total"] = count
    return page


def test_oversized_snapshot_degrades_to_resync_and_keeps_page() -> None:
    """a) 超限整页不发、不判慢：只发带 snapshot_id 的 resync，订阅与页身份存活。"""

    async def scenario() -> None:
        page = _big_page()
        frame_bytes = ws.frame_size(
            ws.node_snapshot_frame(
                topic="nodes",
                snapshot_id=page["snapshot_id"],
                base_seq=0,
                revision=page["revision"],
                page=page["page"],
                size=page["size"],
                total=page["total"],
                online_count=page["online_count"],
                items=page["items"],
            )
        )
        assert frame_bytes > ws.NODES_SNAPSHOT_BUDGET_BYTES  # 场景前提

        hub, providers = _hub(page)
        hub.register("c1", {"account": "u1", "role": "super"})
        answer = await hub.subscribe("c1", [ws.TopicSpec("nodes")])

        assert answer["nodes"]["replay"] == "resync"
        assert answer["nodes"]["payload"] == {
            "snapshot_id": page["snapshot_id"],
            "reason": "frame too big",
        }
        frames = _frames(hub.subscriber("c1").queue)
        assert len(frames) == 1, frames
        assert frames[0]["type"] == ws.TYPE_RESYNC
        assert frames[0]["data"]["kind"] == ws.NODE_RESYNC_KIND
        assert frames[0]["data"]["snapshot_id"] == page["snapshot_id"]
        assert frames[0]["data"]["reason"] == "frame too big"

        sub = hub.subscriber("c1")
        assert sub.queue.slow is False  # 超预算不是「消费太慢」
        assert sub.alive is True
        assert "nodes" in sub.topics
        # 页身份仍绑定：屏障后的 delta 才能带同一个 snapshot_id
        assert sub.pages["nodes"]["snapshot_id"] == page["snapshot_id"]

    _run(scenario)


def test_oversized_snapshot_delta_keeps_same_snapshot_id() -> None:
    """b) 降级后屏障仍成立：随后页内增量带同一个 snapshot_id。"""

    async def scenario() -> None:
        page = _big_page()
        hub, _ = _hub(page)
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        sub = hub.subscriber("c1")
        sub.queue.drain()

        hub.publish("nodes", "node.updated", {"id": "n0001", "cpu": 5}, now=100.0)
        assert hub.flush(now=1100.0) == [1]
        frames = _frames(sub.queue)
        assert len(frames) == 1, frames
        data = frames[0]["data"]
        assert frames[0]["type"] == ws.TYPE_EVENT
        assert data["kind"] == ws.NODE_UPDATED_KIND
        assert data["snapshot_id"] == page["snapshot_id"]
        assert data["payload"] == {"id": "n0001", "cpu": 5}

    _run(scenario)


def test_normal_snapshot_is_unchanged_and_push_backstop() -> None:
    """c) 未超限整页照旧；d-前段) 直推超限 `nodes.snapshot` 帧也降级而非判慢。"""

    async def scenario() -> None:
        hub, _ = _hub()
        hub.register("c1", {"account": "u1", "role": "super"})
        answer = await hub.subscribe("c1", [ws.TopicSpec("nodes")])

        assert answer["nodes"]["replay"] == "snapshot"
        payload = answer["nodes"]["payload"]
        assert payload["snapshot_id"] == "np-test-1"
        assert [item["id"] for item in payload["items"]] == ["n1", "n2"]
        assert _frames(hub.subscriber("c1").queue) == []  # 整页放在应答里，不进队列

        # 兜底：即便有别的调用面把整页帧塞进队列，也降级成 resync 而非判慢
        queue = hub_mod.OutQueue()
        big = ws.node_snapshot_frame(
            topic="nodes",
            snapshot_id="np-big-2",
            base_seq=0,
            revision=1,
            page=1,
            size=2000,
            total=2000,
            online_count=2000,
            items=[{"id": f"n{index:04d}"} for index in range(6000)],
        )
        assert ws.frame_size(big) > ws.NODES_SNAPSHOT_BUDGET_BYTES
        queue.push(big, ws.NODE_SNAPSHOT_KIND)
        assert queue.slow is False
        frames = _frames(queue)
        assert len(frames) == 1
        assert frames[0]["data"]["kind"] == ws.NODE_RESYNC_KIND
        assert frames[0]["data"]["snapshot_id"] == "np-big-2"

    _run(scenario)


def test_other_kinds_still_mark_slow_when_oversized() -> None:
    """d) 非整页快照类帧超 64 KiB 行为不变：判慢（由 handler close 1013）。"""

    async def scenario() -> None:
        queue = hub_mod.OutQueue()
        queue.push("x" * (ws.MAX_FRAME_BYTES + 1), "node.updated")
        assert queue.slow is True
        assert queue.slow_reason == "frame too big"
        assert queue.drain() == []

    _run(scenario)
