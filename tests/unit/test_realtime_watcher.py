"""库扫描 watcher 的确定性单测（不依赖 PostgreSQL）。

用假 db 返回固定行集、真 Hub 收帧，验证 §8.19.2 的四条硬规矩：
- 按 `(entity_type, primary_key) → rev` 差分，同一个 rev 不重复发；
- 轮次之间保留监视集合，终态仍要发 `execution.finished`（只发一次）；
- 主键集差发 `execution.removed`；
- 日志事件走 `publish_log`（不消耗状态 seq）。
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any

from dfc.services.realtime import protocol as ws
from dfc.services.realtime.hub import Hub
from dfc.services.realtime.watcher import Watcher

USER = {"id": "u1", "account": "admin", "name": "管理员", "role": "super", "role_title": "超级用户"}

#: 真实库里 `dfc_execution.started_at` / `stopped_at` 是 TIMESTAMPTZ（迁移 0081，
#: 架构设计 §9.5），驱动交回的是**带时区的 `datetime`**。夹具必须照这个类型造：
#: 用字符串喂 `timeutil.fmt()` 会抛 `AttributeError: 'str' object has no attribute
#: 'astimezone'`，那是夹具失真，不是实现缺陷。取 UTC 06:00/06:05 = 北京时间 14:00/14:05。
_STARTED = datetime(2026, 11, 22, 6, 0, 0, tzinfo=timezone.utc)
_STOPPED = datetime(2026, 11, 22, 6, 5, 0, tzinfo=timezone.utc)


class FakeDb:
    """按 SQL 前缀返回固定行集；每条查询都计数，便于断言「没订阅就不扫」。"""

    def __init__(self, executions: list[dict], steps: list[dict] | None = None,
                 logs: list[dict] | None = None) -> None:
        self.executions = executions
        self.steps = steps or []
        self.logs = logs or []
        self.queries = 0

    async def fetch_all(self, sql: str, params: Any = None) -> list[dict]:
        self.queries += 1
        flat = " ".join(sql.split())
        if flat.startswith("SELECT e.id, e.flow_id"):
            return list(self.executions)
        if flat.startswith("SELECT execution_id, step_id"):
            return list(self.steps)
        if flat.startswith("SELECT id, execution_id"):
            # 日志查询按 `id > cursor` 过滤（与真库语义一致），否则会重复发
            cursor = int(params[1]) if params else 0
            return [row for row in self.logs if int(row["id"]) > cursor]
        return []


def _execution(execution_id: str = "exe_1", *, status: str = "running", rev: int = 1) -> dict:
    return {
        "id": execution_id,
        "flow_id": "fl_1",
        "release": "v1",
        "run_id": "run_1",
        "status": status,
        "trigger_kind": "manual",
        "started_at": _STARTED,
        "stopped_at": _STOPPED if status == "succeeded" else None,
        "elapsed_ms": 5000,
        "blocks_done": 3,
        "blocks_total": 3,
        "rows_total": 7,
        "steps_done": 3,
        "steps_total": 3,
        "rev": rev,
    }


def _hub() -> Hub:
    async def snapshot(user: dict, ref: ws.TopicRef) -> Any:
        return {}

    return Hub(snapshot_provider=snapshot, authorizer=lambda user, ref: True)


def _attach(hub: Hub, *topics: str) -> None:
    hub.register("c1", USER)
    for topic in topics:
        hub._attach("c1", topic)


def _frames(hub: Hub) -> list[dict]:
    sub = hub.subscriber("c1")
    assert sub is not None
    return [json.loads(text) for text in sub.queue.drain()]


def _flush(hub: Hub) -> None:
    """把到窗口的合并事件落成正式事件。

    `Hub.flush(now=...)` 的 `now` 是 `time.monotonic()` 同刻度，传一个未来的时刻
    才能确保所有合并窗口都已到期（传小值会被判成"还没到"而继续留在槽里）。
    """
    hub.flush(now=time.monotonic() + 1.0)


def _events(hub: Hub) -> list[tuple[str, str]]:
    """把队列里的帧收敛成 (topic, kind)，日志帧的 kind 也在 data 里。"""
    out: list[tuple[str, str]] = []
    for frame in _frames(hub):
        data = frame["data"]
        out.append((data["topic"], data.get("kind", "")))
    return out


def test_no_subscriber_means_no_query() -> None:
    """没人订阅时一轮扫描一条 SQL 都不该发（§8.19.1 成本随订阅走）。"""

    async def scenario() -> None:
        db = FakeDb([_execution()])
        hub = _hub()
        watcher = Watcher(db, hub)
        assert await watcher.tick() == {}
        assert db.queries == 0

    asyncio.run(scenario())


def test_rev_change_publishes_summary_and_upsert() -> None:
    async def scenario() -> None:
        db = FakeDb([_execution()])
        hub = _hub()
        _attach(hub, "execution:exe_1", "executions")
        watcher = Watcher(db, hub)

        stats = await watcher.tick()
        assert stats["summary"] == 1 and stats["upserted"] == 1
        # `summary.updated` 是合并类事件：必须等合并窗口到了才落成正式事件，
        # 而 `execution.upserted` 不合并，tick 之后立刻就在队列里。
        early = _events(hub)
        assert ("execution:exe_1", "summary.updated") not in early
        assert ("executions", "execution.upserted") in early
        _flush(hub)
        kinds = _events(hub)
        assert ("execution:exe_1", "summary.updated") in kinds

        # 同一个 rev 再来一轮：一条都不发
        again = await watcher.tick()
        _flush(hub)
        assert again.get("summary", 0) == 0
        assert _events(hub) == []

    asyncio.run(scenario())


def test_finished_is_published_once_then_dropped() -> None:
    """执行离开活跃集合后仍要发终态，且只发一次（§8.19.2 保留上轮监视集合）。"""

    async def scenario() -> None:
        db = FakeDb([_execution(status="running", rev=1)])
        hub = _hub()
        _attach(hub, "execution:exe_1", "executions")
        watcher = Watcher(db, hub)
        await watcher.tick()

        db.executions = [_execution(status="succeeded", rev=2)]
        stats = await watcher.tick()
        assert stats["finished"] == 1
        _flush(hub)
        kinds = [kind for _, kind in _events(hub)]
        assert "execution.finished" in kinds

        # 再一轮：已经发过终态，不能重复发
        again = await watcher.tick()
        _flush(hub)
        assert again.get("finished", 0) == 0
        assert "execution.finished" not in [kind for _, kind in _events(hub)]

    asyncio.run(scenario())


def test_disappeared_execution_is_removed() -> None:
    async def scenario() -> None:
        db = FakeDb([_execution(rev=1)])
        hub = _hub()
        _attach(hub, "executions")
        watcher = Watcher(db, hub)
        await watcher.tick()
        _events(hub)

        db.executions = []
        stats = await watcher.tick()
        assert stats["removed"] == 1
        assert ("executions", "execution.removed") in _events(hub)

    asyncio.run(scenario())


def test_logs_use_dedicated_path_and_advance_cursor() -> None:
    async def scenario() -> None:
        db = FakeDb(
            [_execution()],
            logs=[
                {"id": 11, "execution_id": "exe_1", "step_id": "s1", "ts": "2026-11-22 14:00:01",
                 "level": "INFO", "msg": "开始读取", "trace_id": "t1"},
                {"id": 12, "execution_id": "exe_1", "step_id": "s1", "ts": "2026-11-22 14:00:02",
                 "level": "INFO", "msg": "读取完成", "trace_id": "t1"},
            ],
        )
        hub = _hub()
        _attach(hub, "execution:exe_1")
        watcher = Watcher(db, hub)
        await watcher.tick()
        # 日志事件不进合并窗口、不分配状态 seq：tick 之后立刻就能取到
        frames = _frames(hub)
        kinds = [f["data"].get("kind", "") for f in frames]
        assert kinds.count(ws.LOG_EVENT_KIND) == 2
        assert hub.topic_seq("execution:exe_1") == 0  # 状态序号没被日志消耗
        assert watcher._log_cursor == 12

        # 没有新日志时不再重复发
        again = await watcher.tick()
        assert again.get("log", 0) == 0

    asyncio.run(scenario())


def test_long_log_line_is_truncated() -> None:
    async def scenario() -> None:
        long_text = "x" * (ws.LOG_LINE_MAX_BYTES + 100)
        db = FakeDb(
            [_execution()],
            logs=[{"id": 1, "execution_id": "exe_1", "step_id": "s1", "ts": "...",
                   "level": "INFO", "msg": long_text, "trace_id": "t1"}],
        )
        hub = _hub()
        _attach(hub, "execution:exe_1")
        watcher = Watcher(db, hub)
        await watcher.tick()
        payload = [f["data"]["payload"] for f in _frames(hub) if f["data"].get("kind") == ws.LOG_EVENT_KIND][0]
        assert payload["truncated"] is True
        assert len(payload["text"]) <= ws.LOG_LINE_MAX_BYTES

    asyncio.run(scenario())


def test_step_updated_only_for_subscribed_execution() -> None:
    """没订 `execution:<id>` 就没有 `step.updated` 的去处，不能白扫。"""

    async def scenario() -> None:
        step = {
            "execution_id": "exe_1", "step_id": "s1", "name": "抽取", "status": "running",
            "blocks_in": 0, "blocks_out": 0, "rows": 0, "lag": 0, "worker": "n1",
            "started_at": _STARTED, "finished_at": None, "cost_ms": 0,
            "attempt": 1, "epoch": 0, "fail_reason": None, "rev": 5,
        }
        db = FakeDb([_execution()], steps=[step])
        hub = _hub()
        _attach(hub, "executions")  # 只订列表
        watcher = Watcher(db, hub)
        stats = await watcher.tick()
        assert stats.get("step", 0) == 0

        hub._attach("c1", "execution:exe_1")
        watcher2 = Watcher(db, hub)
        stats2 = await watcher2.tick()
        assert stats2["step"] == 1
        _flush(hub)
        assert ("execution:exe_1", "step.updated") in _events(hub)

    asyncio.run(scenario())
