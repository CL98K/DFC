"""WS 协议层与订阅中心的单元测试（架构 §8.11–§8.18）。

不连数据库、不起服务：`protocol` 只做帧编解码，`hub` 的快照/授权/revision 全部由
构造参数注入（见 `dfc/services/realtime/hub.py` 的模块 docstring），因此这里可以
用假的 provider 做确定性验证。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from dfc.services.realtime import hub as hub_mod
from dfc.services.realtime import protocol as ws


def _run(coro_factory):
    """跑一个协程（与 `tests/support.py::run` 同义，但本文件不依赖 psycopg）。"""
    return asyncio.run(coro_factory())


# ---- topic 解析 ---------------------------------------------------------------


def test_parse_topic_accepts_five_kinds():
    assert ws.parse_topic("overview").kind == "overview"
    assert ws.parse_topic("executions").kind == "executions"
    assert ws.parse_topic("alerts").kind == "alerts"
    assert ws.parse_topic("nodes").kind == "nodes"
    ref = ws.parse_topic("execution:exe_123")
    assert ref.kind == "execution"
    assert ref.execution_id == "exe_123"
    assert ref.is_execution is True


@pytest.mark.parametrize(
    "bad",
    ["", " ", "Execution:1", "execution:", "execution:a/b", "unknown", "execution:" + "x" * 65, None, 1],
)
def test_parse_topic_rejects_unknown(bad):
    with pytest.raises(ws.FrameError) as exc:
        ws.parse_topic(bad)
    assert exc.value.code == ws.ERR_UNKNOWN_TOPIC


# ---- 服务端帧 ----------------------------------------------------------------


def test_frame_has_two_layer_envelope_with_ts():
    body = json.loads(ws.frame(ws.TYPE_PONG, {"a": 1}, reply_id="7"))
    assert set(body) == {"type", "id", "ts", "data"}
    assert body["type"] == "pong"
    assert body["id"] == "7"
    assert body["data"] == {"a": 1}
    # §8.12.1：ts 与 HTTP 同一时间格式（Asia/Shanghai，秒级）
    assert len(body["ts"]) == 19 and body["ts"][4] == "-" and body["ts"][13] == ":"


def test_frame_data_defaults_to_empty_object():
    body = json.loads(ws.frame(ws.TYPE_PONG))
    assert body["data"] == {}
    assert "id" not in body


def test_event_frame_carries_topic_seq_kind():
    body = json.loads(
        ws.event_frame(topic="execution:exe_1", seq=3, kind="summary.updated", payload={"a": 1})
    )
    assert body["type"] == "event"
    assert body["data"]["seq"] == 3
    assert body["data"]["kind"] == "summary.updated"
    assert body["data"]["topic"] == "execution:exe_1"


def test_log_event_frame_omits_zero_dropped():
    assert "dropped" not in json.loads(
        ws.log_event_frame(topic="execution:exe_1", kind="log.appended", payload={})
    )["data"]
    assert json.loads(
        ws.log_event_frame(topic="execution:exe_1", kind="log.appended", payload={}, dropped=4)
    )["data"]["dropped"] == 4


def test_error_closing_revoked_frames():
    err = json.loads(ws.error_frame(ws.ERR_FORBIDDEN, "没有权限", reply_id="9"))
    assert err["type"] == "error" and err["data"]["code"] == "ws.forbidden"

    closing = json.loads(ws.closing_frame("session expired", ws.CLOSE_SESSION_EXPIRED))
    assert closing["type"] == "closing"
    assert closing["data"]["code"] == 4001

    revoked = json.loads(ws.topic_revoked_frame("execution:exe_1"))
    assert revoked["type"] == "event"
    assert revoked["data"]["kind"] == "topic.revoked"


def test_ready_frame_carries_instance_id_and_protocol():
    body = json.loads(ws.ready_frame(user={"account": "admin"}, instance_id="i-abc", reply_id="1"))
    assert body["type"] == "ready"
    assert body["data"]["instance_id"] == "i-abc"
    assert body["data"]["protocol"] == 1


# ---- 客户端帧解析 -------------------------------------------------------------


def test_parse_client_frame_ok():
    frame = ws.parse_client_frame('{"type":"ping","id":"3","data":{}}')
    assert frame.type == "ping"
    assert frame.reply_id == "3"
    assert frame.data == {}


@pytest.mark.parametrize(
    "raw,code",
    [
        (b"\xff\xfe", ws.ERR_BAD_FRAME),  # 非 UTF-8
        ("not json", ws.ERR_BAD_FRAME),
        ("[]", ws.ERR_BAD_FRAME),
        ('{"data":{}}', ws.ERR_BAD_FRAME),  # 缺 type
        ('{"type":"ping","id":1}', ws.ERR_BAD_PARAM),  # id 非字符串
        ('{"type":"ping","data":[]}', ws.ERR_BAD_PARAM),  # data 非对象
    ],
)
def test_parse_client_frame_rejects(raw, code):
    with pytest.raises(ws.FrameError) as exc:
        ws.parse_client_frame(raw)
    assert exc.value.code == code


def test_parse_client_frame_rejects_oversized():
    raw = '{"type":"ping","data":{"x":"' + "a" * (ws.MAX_FRAME_BYTES + 10) + '"}}'
    with pytest.raises(ws.FrameError) as exc:
        ws.parse_client_frame(raw)
    assert exc.value.code == ws.ERR_BAD_FRAME


def test_parse_subscribe_dedupes_and_defaults_since_seq():
    frame = ws.parse_client_frame(
        '{"type":"subscribe","id":"1","data":{"topics":'
        '[{"topic":"overview"},{"topic":"overview","since_seq":5},'
        '{"topic":"execution:exe_1","since_seq":7}]}}'
    )
    specs = ws.parse_subscribe(frame)
    assert [(s.topic, s.since_seq) for s in specs] == [
        ("overview", 0),
        ("execution:exe_1", 7),
    ]


@pytest.mark.parametrize(
    "data",
    [
        {"topics": "overview"},
        {"topics": [1]},
        {"topics": [{"topic": "nope"}]},
        {"topics": [{"topic": "overview", "since_seq": -1}]},
        {"topics": [{"topic": "overview", "since_seq": True}]},
    ],
)
def test_parse_subscribe_rejects(data):
    with pytest.raises(ws.FrameError) as exc:
        ws.parse_subscribe(ws.ClientFrame(type="subscribe", data=data))
    assert exc.value.code in (ws.ERR_BAD_PARAM, ws.ERR_UNKNOWN_TOPIC)


def test_parse_unsubscribe():
    frame = ws.ClientFrame(type="unsubscribe", data={"topics": ["overview", "nodes"]})
    assert ws.parse_unsubscribe(frame) == ["overview", "nodes"]
    with pytest.raises(ws.FrameError):
        ws.parse_unsubscribe(ws.ClientFrame(type="unsubscribe", data={"topics": [1]}))


# ---- 日志截断 ----------------------------------------------------------------


def test_truncate_log_marks_truncated():
    text, cut = ws.truncate_log("short")
    assert (text, cut) == ("short", False)
    big = "行" * (ws.LOG_LINE_MAX_BYTES)  # 每个汉字 3 字节，必然超限
    text, cut = ws.truncate_log(big)
    assert cut is True
    assert len(text.encode("utf-8")) <= ws.LOG_LINE_MAX_BYTES
    assert ws.truncate_log(None) == ("", False)


def test_frame_size_counts_utf8_bytes():
    assert ws.frame_size("中文") == 6


# ---- 订阅中心 -----------------------------------------------------------------


class _Providers:
    """假的快照/授权/revision：`overview` 与 `nodes` 可读，`execution:` 只认 exe_ok。"""

    def __init__(self) -> None:
        self.revision_value = 1
        self.snapshot_calls: list[str] = []

    def authorize(self, user: dict, ref: ws.TopicRef) -> bool:
        if ref.kind in ("overview", "executions", "alerts"):
            return user.get("role") in ("super", "auditor", "normal")
        if ref.kind == "nodes":
            return user.get("role") in ("super", "auditor")
        return ref.execution_id == "exe_ok"

    async def snapshot(self, user: dict, ref: ws.TopicRef) -> Any:
        self.snapshot_calls.append(ref.name)
        return {"topic": ref.name, "seq": 0}

    async def entity_authorize(self, user: dict, ref: ws.TopicRef) -> bool:
        """实体级复核与矩阵判定同源：协议用例只关心帧的组装。"""
        return self.authorize(user, ref)

    async def revision(self) -> int:
        return self.revision_value


def _hub(providers: _Providers) -> hub_mod.Hub:
    return hub_mod.Hub(
        snapshot_provider=providers.snapshot,
        authorizer=providers.authorize,
        entity_authorizer=providers.entity_authorize,
        revision_provider=providers.revision,
        instance_id="i-test",
    )


def test_hub_instance_id_and_registration_limits():
    providers = _Providers()
    hub = _hub(providers)
    assert hub.instance_id == "i-test"
    for i in range(ws.MAX_CONNECTIONS_PER_USER):
        hub.register(f"c{i}", {"account": "u1", "role": "normal"})
    with pytest.raises(hub_mod.HubError) as exc:
        hub.register("c-extra", {"account": "u1", "role": "normal"})
    # §8.11.4：单用户 10 条连接 → close(4003)
    assert exc.value.close_code == ws.CLOSE_TOO_MANY_CONNECTIONS
    assert len(hub.connections_of("u1")) == ws.MAX_CONNECTIONS_PER_USER


def test_hub_subscribe_all_or_nothing_on_permission():
    providers = _Providers()
    hub = _hub(providers)
    hub.register("c1", {"account": "u1", "role": "normal"})

    async def scenario():
        # §8.14.2：任一 topic 无权限 → 整个请求失败，不做部分订阅
        with pytest.raises(hub_mod.HubError) as exc:
            await hub.subscribe(
                "c1", [ws.TopicSpec("overview"), ws.TopicSpec("execution:exe_denied")]
            )
        assert exc.value.code == ws.ERR_FORBIDDEN
        assert "execution:exe_denied" not in hub.subscriber("c1").topics

        answer = await hub.subscribe("c1", [ws.TopicSpec("overview")])
        assert answer["overview"]["replay"] == "snapshot"
        assert answer["overview"]["payload"] == {"topic": "overview", "seq": 0}
        assert "overview" in hub.subscriber("c1").topics

    _run(scenario)


def test_hub_subscribe_enforces_topic_cap():
    providers = _Providers()
    providers.authorize = lambda user, ref: True  # 本用例只测 50 条上限
    hub = _hub(providers)
    hub.register("c1", {"account": "u1", "role": "super"})

    async def scenario():
        specs = [ws.TopicSpec(f"execution:exe_{i}") for i in range(ws.MAX_TOPICS_PER_CONNECTION + 1)]
        with pytest.raises(hub_mod.HubError) as exc:
            await hub.subscribe("c1", specs)
        assert exc.value.code == ws.ERR_TOO_MANY_TOPICS

    _run(scenario)


def test_hub_emits_monotonic_seq_and_replays_delta():
    providers = _Providers()
    hub = _hub(providers)

    async def scenario():
        hub.register("c1", {"account": "u1", "role": "normal"})
        await hub.subscribe("c1", [ws.TopicSpec("overview")])

        # 合并类事件在窗口到期前不分配 seq（§8.18.2「在分配 seq 之前合并」）
        assert hub.publish("overview", "counters.updated", {"a": 1}, now=100.0) is None
        assert hub.flush(now=100.1) == []          # 500ms 窗口未到
        first = hub.flush(now=100.6)               # 到期 → 分配 seq=1
        assert first == [1]
        assert hub.publish("overview", "counters.updated", {"b": 2}, now=101.0) is None
        assert hub.flush(now=104.0) == [2]
        assert hub.topic_seq("overview") == 2
        assert hub.subscriber("c1").queue.drain()  # 有帧可发（两帧）

        # since_seq 命中缓冲 → delta；早于缓冲起点或超前 → resync；0 → 全量快照
        assert hub.replay("overview", 1)[0] == "delta"
        assert [item[0] for item in hub.replay("overview", 1)[1]] == [2]
        assert hub.replay("overview", 99)[0] == "resync"
        assert hub.replay("overview", 0)[0] == "snapshot"

    _run(scenario)


def test_hub_merge_key_keeps_latest_per_node():
    providers = _Providers()
    hub = _hub(providers)
    providers.authorize = lambda user, ref: True
    hub._authorize = providers.authorize

    async def scenario():
        hub.register("c1", {"account": "u1", "role": "super"})
        await hub.subscribe("c1", [ws.TopicSpec("nodes")])
        # `node.updated` 按 node_id 各留最新，不能整 topic 只留最后一台（§8.18.2）
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 10}, now=200.0)
        hub.publish("nodes", "node.updated", {"id": "n2", "cpu": 20}, now=200.0)
        hub.publish("nodes", "node.updated", {"id": "n1", "cpu": 11}, now=200.1)
        assert hub.pending_count() == 2
        emitted = hub.flush(now=202.0)
        assert len(emitted) == 2
        frames = hub.subscriber("c1").queue.drain()
        payloads = [json.loads(frame)["data"]["payload"] for frame in frames]
        assert {"id": "n1", "cpu": 11} in payloads
        assert {"id": "n2", "cpu": 20} in payloads

    _run(scenario)


def test_hub_revalidate_revokes_and_requires_close_for_execution():
    providers = _Providers()
    hub = _hub(providers)

    async def scenario():
        hub.register("c1", {"account": "u1", "role": "normal"})
        await hub.subscribe("c1", [ws.TopicSpec("overview"), ws.TopicSpec("execution:exe_ok")])
        sub = hub.subscriber("c1")
        assert sub.topics == {"overview", "execution:exe_ok"}

        # 角色被改（或执行归属变化）：重算后失权的 topic 立即停推
        sub.user = {"account": "u1", "role": "normal"}
        hub._authorize = lambda user, ref: ref.kind != "execution"
        revoked, must_close = await hub.revalidate("c1")
        assert revoked == ["execution:exe_ok"]
        # §8.14.4：执行 topic 失权（角色被降权后仍在看别人的运行）→ 必须断开
        assert must_close is True
        assert sub.topics == {"overview"}

    _run(scenario)


def test_hub_sweep_drops_finished_topic_after_ttl():
    providers = _Providers()
    hub = _hub(providers)

    async def scenario():
        hub.register("c1", {"account": "u1", "role": "normal"})
        await hub.subscribe("c1", [ws.TopicSpec("execution:exe_ok")])
        hub.subscriber("c1").queue.drain()
        hub.publish("execution:exe_ok", "execution.finished", {"status": "success"}, now=300.0)
        state = hub.topic_state("execution:exe_ok")
        assert state.finished_at is not None

        assert hub.sweep(now=300.0 + ws.FINISHED_TOPIC_TTL_SECONDS - 1) == []   # 未到 5 分钟
        swept = hub.sweep(now=300.0 + ws.FINISHED_TOPIC_TTL_SECONDS + 1)
        assert swept == ["execution:exe_ok"]
        assert hub.subscriber("c1").topics == set()
        # 退订前先给前端一个 resync，让它知道要重新取快照
        frames = [json.loads(f) for f in hub.subscriber("c1").queue.drain()]
        assert frames and frames[-1]["type"] == ws.TYPE_RESYNC

    _run(scenario)


def test_out_queue_drops_oldest_log_first():
    queue = hub_mod.OutQueue()
    queue.set_max(3)
    queue.push('{"k":"state1"}', "summary.updated")
    queue.push('{"k":"log1"}', ws.LOG_EVENT_KIND)
    queue.push('{"k":"state2"}', "summary.updated")
    queue.push('{"k":"state3"}', "summary.updated")  # 溢出 → 丢最旧日志
    drained = queue.drain()
    assert '{"k":"log1"}' not in drained
    assert len(drained) == 3
    assert queue.dropped_logs == 1
    assert queue.slow is False


def test_out_queue_marks_slow_when_nothing_droppable():
    queue = hub_mod.OutQueue()
    queue.set_max(2)
    queue.push('{"k":"s1"}', "summary.updated")
    queue.push('{"k":"s2"}', "step.updated")
    queue.push('{"k":"s3"}', "step.updated")  # 无可丢日志 → 标记 slow、不入队
    assert queue.slow is True
    assert len(queue.drain()) == 2
