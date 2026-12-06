"""控制面日志写者换新代际（P0：重启后 ``log.sequence_conflict`` 每 30s 无限重投）。

现场证据（``TEMP/r9/node-boot.log``）：进程重启后第一轮上报就失败，之后按
1/2/4/8/16/30s 重投，30s 是 ``BACKOFF_SCHEDULE_SECONDS`` 的上限——同一批按原
generation/sequence 无限重投，控制面日志从此永久不上报（状态与心跳正常）。

服务端语义（``dfc/services/system/service_log.py`` ``_close_generation``）：请求里
``generation > current`` 会原子关闭旧代次、把已确认分段搬进 ``retired/``，并把
``accepted_through``/``gaps``/``latest_sequence`` 归零；因此**新代际可以从序列 1
重新编号**，这是唯一不违反「同一代际内序号是不可变身份」的续写方式。

钉住四件事：

1. 冲突后换新代际且从 1 重排未发送条目——内容与顺序不变，旧批留证据；
2. 绝不重投同一 (generation, sequence)，日志恢复上报；
3. 冲突可观测（ERROR 日志 + ``stats()["rebases"]``），不是静默修补；
4. 换代限流：反复冲突不会把写者变成代际刷子（每次换代会关闭对端代际）。
"""

from __future__ import annotations

import asyncio
import importlib
import logging

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import service_log as sl

control_log = importlib.import_module("dfc.services.system.control_log")

INSTANCE = "dfc-api@host:43210"
# 种子与断言必须和被测写者落在同一个 source 槽位：``control_source_id`` 会把
# ``<pid>`` 去掉，重启后槽位不变；自己拼一个 "slot-a" 会写到另一个目录，
# 冲突就变成跨目录假象（本用例第一版就是这么错的）。
CTRL = sl.control_source_id("dfc-api", INSTANCE)
CONFLICT = ApiError("log.sequence_conflict", "同一序列的内容与已持久化内容冲突")


@pytest.fixture(autouse=True)
def _fresh_spool(tmp_path, monkeypatch):
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    monkeypatch.delenv("DFC_SERVICE_LOG_CURSOR_KEY", raising=False)
    sl.reset_cursor_key()
    yield


def entry(seq: int, *, msg: str) -> dict:
    return {
        "sequence": seq,
        "ts": "2026-01-01T00:00:00Z",
        "level": "INFO",
        "logger": "api",
        "msg": msg,
    }


def seed_server(*, generation: int = 1, msgs: tuple[str, ...] = ("old-1", "old-2")):
    """先把服务端的代际 1 写出「其它写者」的内容，制造真实冲突。"""
    return asyncio.run(sl.append_control_batch(
        source_id=CTRL,
        component="dfc-api",
        instance_id=INSTANCE,
        generation=generation,
        entries=[entry(index, msg=msg) for index, msg in enumerate(msgs, start=1)],
    ))


def _pending(*, generation: int = 1, msgs: tuple[str, ...] = ("new-1", "new-2")) -> dict:
    entries = [entry(index, msg=msg) for index, msg in enumerate(msgs, start=1)]
    pending = {
        "generation": generation,
        "first_sequence": 1,
        "last_sequence": len(entries),
        "entries": entries,
        "gaps": [],
        "log_cursor": {},
        "created_at": "2026-12-06T00:00:00Z",
    }
    pending["digest"] = control_log.ControlLogSink._pending_digest(pending)
    return pending


def _sink(tmp_path, monkeypatch, *, generation: int = 1):
    monkeypatch.setattr(control_log, "state_dir_for", lambda source_id: tmp_path)
    sink = control_log.ControlLogSink(component="dfc-api", instance_id=INSTANCE)
    sink._generation = generation
    return sink


def _record(msg: str):
    return logging.LogRecord(
        name="dfc.api",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=(),
        exc_info=None,
    )


def _attempts(monkeypatch, *, fail_times: int = 1):
    """记录每次发送的 (generation, sequences)，前置若干次真实冲突。"""
    real = sl.append_control_batch
    seen: list[tuple[int, list[int]]] = []
    state = {"left": fail_times}

    async def _append(**kwargs):
        seen.append(
            (int(kwargs["generation"]), [int(item["sequence"]) for item in kwargs["entries"]])
        )
        if state["left"] > 0:
            state["left"] -= 1
            raise CONFLICT
        return await real(**kwargs)

    monkeypatch.setattr(control_log.service_log, "append_control_batch", _append)
    return seen


def test_conflict_bumps_generation_and_keeps_content(tmp_path, monkeypatch):
    seed_server()
    sink = _sink(tmp_path, monkeypatch)
    sink._pending = _pending()
    sink.handler.emit(_record("queued-3"))
    _attempts(monkeypatch)

    asyncio.run(sink._flush())

    meta = sl.load_source(CTRL)
    assert meta is not None
    assert sink.generation == 2, "冲突后没有换新代际，写者会一直重投同一批（P0）"
    assert int(meta["generation"]) == 2
    assert int(meta["accepted_through"]) == 3, "换新代际后 3 条未发送日志都必须落地"
    page = sl.read_page(CTRL, limit=10)
    msgs = [item["msg"] for item in page["items"]]
    assert msgs == ["new-1", "new-2", "queued-3"], (
        f"换新代际不许丢日志或打乱顺序，实际 {msgs!r}"
    )


def test_conflict_never_resends_same_generation_sequence(tmp_path, monkeypatch):
    seed_server()
    sink = _sink(tmp_path, monkeypatch)
    sink._pending = _pending()
    seen = _attempts(monkeypatch)

    asyncio.run(sink._flush())
    sink._retry_at = 0.0
    asyncio.run(sink._flush())

    assert seen, "根本没发送，测试前提失效"
    assert seen[0] == (1, [1, 2])
    assert (2, [1, 2]) in seen, f"没有以新代际重投，实际 {seen!r}"
    assert len(seen) == len(set(map(repr, seen))), (
        f"同一 (generation, sequence) 被重投多次：{seen!r}"
    )
    assert sink.pending is None


def test_conflict_is_observable_and_keeps_evidence(tmp_path, monkeypatch, caplog):
    seed_server()
    sink = _sink(tmp_path, monkeypatch)
    conflicting = _pending()
    sink._pending = dict(conflicting)
    _attempts(monkeypatch)

    with caplog.at_level(logging.ERROR):
        asyncio.run(sink._flush())

    assert sink.stats["rebases"] == 1, "换代次数必须可观测"
    assert sink._retired is not None, "旧冲突批必须留证据，不能静默丢弃"
    assert sink._retired["entries"] == conflicting["entries"]
    joined = "\n".join(record.getMessage() for record in caplog.records)
    assert "序列" in joined and "代际" in joined, f"换代没有留 ERROR 痕迹：{joined!r}"


def test_rebase_is_rate_limited(tmp_path, monkeypatch):
    seed_server()
    sink = _sink(tmp_path, monkeypatch)
    sink._pending = _pending()
    _attempts(monkeypatch, fail_times=99)

    for _ in range(3):
        sink._retry_at = 0.0
        asyncio.run(sink._flush())

    assert sink.stats["rebases"] == 1, "反复冲突不许变成代际刷子"
    assert sink.generation == 2
    assert sink.pending is not None, "换代被限流时在途批必须保留，不能丢"
