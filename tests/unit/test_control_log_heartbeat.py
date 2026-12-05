"""控制面日志写者的身份、在途批与退避行为（差异文档 §9.30.1/§9.30.2）。

这些用例锁的是**写端**最容易悄悄做假、也正是线上死循环根因的几条：

- 每批先持久不可变待确认批（generation/sequence/内容 + 文件游标），
  HTTP 200 的连续水位到了才提交游标；
- 超时/重启按**同 generation / 同 sequence / 同内容**重投：不清 spool、
  不重编号、不重置、不自动修补；缺口只能由写端显式 gaps 声明；
- 代际只从服务端求解，绝不自行 +1（服务端已原子关闭旧代际）；
- 退避统一 1/2/4/8/16/30s 有界，成功（实批或心跳）后复位。

端到端用例走真实 spool（tmp_path），绝不碰 ``C:\\ProgramData``；
状态文件用 ``DFC_SERVICE_LOG_STATE_DIR`` 指到 tmp_path。
"""

from __future__ import annotations

import json
import logging
import time
import uuid

import pytest

import support
from dfc.services.system import control_log, service_log

#: 控制面组件（service_log.CONTROL_COMPONENTS 之一）
COMPONENT = "dfc-resource"


def _wait_for(predicate, timeout: float = 5.0) -> bool:
    """等写者线程把状态推到位（线程启动即 flush 一次，避免与手动 flush 竞争）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(0.02)
    return False


def _isolate(tmp_path, monkeypatch):
    spool = tmp_path / "spool"
    state = tmp_path / "state"
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(spool))
    monkeypatch.setenv(control_log.STATE_DIR_ENV, str(state))
    return spool, state


def _sink(instance_id: str, **kwargs) -> control_log.ControlLogSink:
    return control_log.ControlLogSink(
        component=COMPONENT, instance_id=instance_id, **kwargs
    )


def _source(instance_id: str) -> str:
    return service_log.control_source_id(COMPONENT, instance_id)


def _record(msg: str = "hello", level: int = logging.INFO) -> logging.LogRecord:
    # 名字不能落在 control_log._INTERNAL_PREFIX（自身日志不入库），否则被丢弃。
    return logging.LogRecord(
        name="dfc.test.logsync",
        level=level,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=(),
        exc_info=None,
    )


def _emit(sink: control_log.ControlLogSink, count: int, prefix: str = "line") -> None:
    for index in range(count):
        sink.handler.emit(_record(f"{prefix}-{index}"))


def _entry(seq: int, msg: str = "seed") -> dict:
    return {
        "sequence": seq,
        "ts": service_log.fmt_rfc3339(service_log._now()),
        "level": "INFO",
        "logger": "dfc.test",
        "msg": f"{msg}-{seq}",
    }


async def _append(instance_id: str, generation: int, entries, gaps=()):
    return await service_log.append_control_batch(
        source_id=_source(instance_id),
        component=COMPONENT,
        instance_id=instance_id,
        generation=generation,
        entries=list(entries),
        gaps=list(gaps),
    )


def _state_path(instance_id: str):
    return control_log.state_dir_for(_source(instance_id)) / control_log.STATE_FILE_NAME


def _read_state(instance_id: str) -> dict:
    return json.loads(_state_path(instance_id).read_text("utf-8"))


def _resume(sink: control_log.ControlLogSink) -> None:
    """模拟一次重启：读回持久状态、求解服务端身份、设起点（不 install/起线程）。"""
    sink._load_state()  # noqa: SLF001 - 测试直接驱动生命周期
    assert sink._resolve_identity()  # noqa: SLF001
    sink._set_handler_origin()  # noqa: SLF001


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def monotonic(self) -> float:
        return self.now

    def advance(self, delta: float) -> None:
        self.now += float(delta)


# ---------------------------------------------------------------------------
# 注册 / 心跳
# ---------------------------------------------------------------------------
def test_heartbeat_registers_source_and_refreshes_without_entries(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)

    # 1) 安装/摘除：start 挂 handler、stop 摘干净（不在根 logger 上留泄漏）
    threaded = _sink("hb-thread@test", flush_interval=30.0)
    threaded.start()
    try:
        assert any(
            isinstance(handler, control_log.ControlLogHandler)
            for handler in logging.getLogger().handlers
        )
    finally:
        threaded.stop()
    assert not any(
        isinstance(handler, control_log.ControlLogHandler)
        for handler in logging.getLogger().handlers
    )

    # 2) 无条目轮只登记/刷新心跳，不产生日志行（前台 flush，时序确定）
    class Heartbeat(control_log.ControlLogSink):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._last_heartbeat = 0.0

    sink = Heartbeat(component=COMPONENT, instance_id="hb@test", flush_interval=30.0)
    support.run(sink._flush)  # noqa: SLF001 - 无条目轮：只登记/刷新心跳
    meta = service_log.load_source(sink.source_id)
    assert meta is not None
    assert meta["instance_id"] == "hb@test"
    assert meta["accepted_through"] == 0
    first_seen = meta["last_received_at"]
    assert first_seen
    support.run(sink._flush)  # noqa: SLF001 - 心跳间隔内不重复请求
    assert service_log.load_source(sink.source_id)["last_received_at"] == first_seen
    sink._last_heartbeat = 0.0  # noqa: SLF001
    support.run(sink._flush)  # noqa: SLF001
    assert service_log.load_source(sink.source_id)["last_received_at"] >= first_seen


def test_sink_registers_on_start_and_flushes_real_entries(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    sink = _sink("flush@test", flush_interval=30.0)
    sink.start()
    try:
        _emit(sink, 2)
        # 写者线程启动即 flush 一次：等它把两条都提交完（不手动 flush 抢同一把锁）
        assert _wait_for(
            lambda: (service_log.load_source(sink.source_id) or {}).get(
                "accepted_through"
            )
            == 2
        )
        meta = service_log.load_source(sink.source_id)
        assert meta["accepted_through"] == 2
        assert meta["instance_id"] == "flush@test"
        assert sink.pending is None
        state = _read_state("flush@test")
        assert state["accepted_through"] == 2
        assert state["pending"] is None
        assert state["generation"] == 1
    finally:
        sink.stop()


# ---------------------------------------------------------------------------
# 先持久、后发送；200 水位才提交
# ---------------------------------------------------------------------------
def test_pending_batch_is_persisted_before_send_and_committed_after_200(
    tmp_path, monkeypatch
):
    _isolate(tmp_path, monkeypatch)
    seen: dict = {}

    async def fake_append(**kwargs):
        # 发送前必须已经落盘：这份状态是崩溃重启后原身份重投的唯一依据。
        state = _read_state("persist@test")
        seen["during"] = state
        seen["kwargs"] = kwargs
        return {"accepted_through": 2, "source_generation": 1}

    monkeypatch.setattr(control_log.service_log, "append_control_batch", fake_append)
    sink = _sink("persist@test")
    _emit(sink, 2)
    support.run(sink._flush)  # noqa: SLF001

    during = seen["during"]
    assert during["pending"]["generation"] == 1
    assert during["pending"]["first_sequence"] == 1
    assert during["pending"]["last_sequence"] == 2
    assert [item["sequence"] for item in during["pending"]["entries"]] == [1, 2]
    assert during["pending"]["digest"]
    assert during["accepted_through"] == 0  # 200 之前游标不前进
    assert seen["kwargs"]["generation"] == 1

    state = _read_state("persist@test")
    assert state["accepted_through"] == 2
    assert state["pending"] is None
    assert state["log_cursor"] == during["pending"]["log_cursor"]
    assert sink.stats["flushed"] == 2


def test_flush_failure_keeps_identity_and_backs_off_by_schedule(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    clock = FakeClock()
    monkeypatch.setattr(control_log.time, "monotonic", clock.monotonic)
    attempts: list[float] = []

    async def offline(**kwargs):
        attempts.append(clock.now)
        raise TimeoutError("模拟上报超时")

    monkeypatch.setattr(control_log.service_log, "append_control_batch", offline)
    sink = _sink("offline@test")
    _emit(sink, 1)
    support.run(sink._flush)  # noqa: SLF001
    assert len(attempts) == 1
    first = sink.pending
    assert first is not None and first["first_sequence"] == 1
    assert sink.stats["errors"] == 1
    state = _read_state("offline@test")
    assert state["pending"]["entries"][0]["msg"] == "line-0"
    assert state["accepted_through"] == 0

    support.run(sink._flush)  # noqa: SLF001 - 退避窗口内不请求
    assert len(attempts) == 1

    clock.advance(1.0)  # 首轮退避 1s
    support.run(sink._flush)  # noqa: SLF001
    assert len(attempts) == 2
    assert sink.pending["first_sequence"] == 1  # 不重编号
    assert sink.pending["digest"] == first["digest"]  # 内容也不变

    support.run(sink._flush)  # noqa: SLF001
    assert len(attempts) == 2  # 第二轮退避 2s 未到

    clock.advance(2.0)
    support.run(sink._flush)  # noqa: SLF001
    assert len(attempts) == 3
    assert attempts[1] - attempts[0] >= 1.0
    assert attempts[2] - attempts[1] >= 2.0


def test_backoff_schedule_is_bounded_and_resets_on_success(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    sink = _sink("backoff@test")
    delays = [sink._note_failure() for _ in range(10)]  # noqa: SLF001
    assert delays[:6] == [1, 2, 4, 8, 16, 30]
    assert set(delays[5:]) == {30}
    for delay in delays:
        assert delay <= control_log.BACKOFF_MAX_SECONDS

    sink._note_success()  # noqa: SLF001 - 一次成功（实批或心跳）后复位
    assert sink._failures == 0  # noqa: SLF001
    assert sink._note_failure() == 1  # noqa: SLF001


# ---------------------------------------------------------------------------
# 重启 / 丢 ACK：原身份续投
# ---------------------------------------------------------------------------
def test_restart_resumes_same_identity_and_does_not_renumber(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    sink = _sink("restart@test")
    _emit(sink, 2)
    support.run(sink._flush)  # noqa: SLF001
    assert service_log.load_source(sink.source_id)["accepted_through"] == 2

    # 重启：同一来源、同一 spool、同一状态文件。
    resumed = _sink("restart@test")
    _resume(resumed)
    assert resumed.generation == 1  # 绝不 generation+1
    assert resumed.handler._sequence == 2  # noqa: SLF001 - 序号不从 1 重来
    _emit(resumed, 1, prefix="after-restart")
    support.run(resumed._flush)  # noqa: SLF001
    meta = service_log.load_source(resumed.source_id)
    assert meta["accepted_through"] == 3
    assert meta["generation"] == 1
    assert not meta.get("closed_generations")


def test_lost_ack_is_retried_with_the_original_batch(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    real_append = service_log.append_control_batch

    async def ack_lost(**kwargs):
        await real_append(**kwargs)  # 服务端其实已经 200，但响应丢了
        raise TimeoutError("模拟 200 丢失")

    monkeypatch.setattr(control_log.service_log, "append_control_batch", ack_lost)
    sink = _sink("lostack@test")
    _emit(sink, 2)
    support.run(sink._flush)  # noqa: SLF001
    assert sink.stats["errors"] == 1
    pending = sink.pending
    assert pending is not None
    assert [item["sequence"] for item in pending["entries"]] == [1, 2]
    state = _read_state("lostack@test")
    assert state["accepted_through"] == 0  # 没收到 200，就不提交游标
    assert [item["sequence"] for item in state["pending"]["entries"]] == [1, 2]
    assert service_log.load_source(sink.source_id)["accepted_through"] == 2

    # 重启后原样重投：服务端幂等接收同一 sequence/内容，不产生重复行。
    monkeypatch.setattr(control_log.service_log, "append_control_batch", real_append)
    resumed = _sink("lostack@test")
    _resume(resumed)
    assert resumed.generation == 1
    support.run(resumed._flush)  # noqa: SLF001
    assert resumed.stats["errors"] == 0
    assert resumed.pending is None
    assert resumed.stats["flushed"] == 2
    meta = service_log.load_source(resumed.source_id)
    assert meta["accepted_through"] == 2
    assert meta["latest_sequence"] == 2


# ---------------------------------------------------------------------------
# 代际一致性
# ---------------------------------------------------------------------------
def test_new_writer_adopts_server_generation_instead_of_incrementing(
    tmp_path, monkeypatch
):
    _isolate(tmp_path, monkeypatch)
    # 服务端已推进到代际 4（例如上一次切换后旧代际被原子关闭）。
    support.run(lambda: _append("adopt@test", 4, [_entry(1), _entry(2)]))  # noqa: SLF001

    sink = _sink("adopt@test")
    _resume(sink)
    assert sink.generation == 4  # 采用服务端当前代际，绝不 +1
    assert sink.handler._sequence == 2  # noqa: SLF001 - 接着服务端水位编号
    _emit(sink, 1, prefix="post-adopt")
    support.run(sink._flush)  # noqa: SLF001
    meta = service_log.load_source(sink.source_id)
    assert meta["generation"] == 4
    assert meta["accepted_through"] == 3
    assert not meta.get("closed_generations")


def test_closed_generation_is_not_renumbered_or_self_repaired(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    sink = _sink("stale@test")
    _emit(sink, 1)
    support.run(sink._flush)  # noqa: SLF001
    assert service_log.load_source(sink.source_id)["generation"] == 1

    # 外部把来源推进到代际 2：旧代际被服务端原子关闭（accepted 归零）。
    support.run(lambda: _append("stale@test", 2, [_entry(1)]))  # noqa: SLF001
    meta = service_log.load_source(sink.source_id)
    assert meta["generation"] == 2
    assert meta["closed_generations"]

    _emit(sink, 1, prefix="stale")
    support.run(sink._flush)  # noqa: SLF001
    pending = sink.pending
    assert pending is not None
    assert pending["generation"] == 1  # 仍按原代际退避重投，不自行 +1
    assert pending["first_sequence"] == 2  # 也不重编号
    assert sink.stats["errors"] >= 1
    assert sink.generation == 1  # 不自愈、不切换
    digest = pending["digest"]

    sink._retry_at = 0.0  # noqa: SLF001 - 跳过退避，验证重投形状不变
    support.run(sink._flush)  # noqa: SLF001
    assert sink.pending is not None
    assert sink.pending["digest"] == digest
    assert sink.pending["first_sequence"] == 2
    assert sink.generation == 1


def test_stale_local_cursor_adopts_server_watermark_without_duplicates(
    tmp_path, monkeypatch
):
    _isolate(tmp_path, monkeypatch)
    sink = _sink("crash@test")
    _emit(sink, 2)
    support.run(sink._flush)  # noqa: SLF001
    assert service_log.load_source(sink.source_id)["accepted_through"] == 2

    # 模拟「200 之后、提交游标之前」崩溃：状态里的游标停在 0。
    path = _state_path("crash@test")
    state = json.loads(path.read_text("utf-8"))
    state["accepted_through"] = 0
    path.write_text(json.dumps(state), "utf-8")

    resumed = _sink("crash@test")
    _resume(resumed)
    assert resumed.generation == 1
    assert resumed._accepted == 2  # noqa: SLF001 - 采用服务端水位，不平移本地序号
    _emit(resumed, 1, prefix="post-crash")
    support.run(resumed._flush)  # noqa: SLF001
    assert resumed.stats["errors"] == 0
    meta = service_log.load_source(resumed.source_id)
    assert meta["accepted_through"] == 3
    assert meta["latest_sequence"] == 3


# ---------------------------------------------------------------------------
# 缺口只能由写端显式声明
# ---------------------------------------------------------------------------
def test_capacity_gap_is_declared_explicitly_in_the_next_batch(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    calls: list[dict] = []
    real_append = service_log.append_control_batch

    async def spy(**kwargs):
        calls.append(kwargs)
        return await real_append(**kwargs)

    monkeypatch.setattr(control_log.service_log, "append_control_batch", spy)
    sink = _sink("gap@test", capacity=1)

    _emit(sink, 1)
    support.run(sink._flush)  # noqa: SLF001
    assert service_log.load_source(sink.source_id)["accepted_through"] == 1

    _emit(sink, 2)  # 队列满一条：第 3 条被丢弃并记 gap
    support.run(sink._flush)  # noqa: SLF001
    assert sink.stats["dropped"] == 1
    # 缺口必须由写端显式声明（服务端不猜），且不能跳进度：
    # 先提交 entry 2，再用只含 gap 的批次把 3 声明成缺口。
    declared = [call["gaps"] for call in calls if call["gaps"]]
    assert declared == [[{"from_sequence": 3, "to_sequence": 3, "reason": "capacity"}]]
    meta = service_log.load_source(sink.source_id)
    assert meta["accepted_through"] == 3
    assert meta["latest_sequence"] == 3  # gap 推进游标，但不算日志行

    _emit(sink, 1, prefix="tail")  # 序列 4
    support.run(sink._flush)  # noqa: SLF001
    meta = service_log.load_source(sink.source_id)
    assert meta["accepted_through"] == 4
    assert meta["latest_sequence"] == 4
    # 缺口保留为已声明记录（写端显式声明，服务端不回填、不猜测）
    assert [(g["from_sequence"], g["to_sequence"]) for g in meta["gaps"]] == [(3, 3)]
