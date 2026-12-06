"""运行日志采集/上送（契约 §9.17）的单元测试。

全部离线：日志目录与状态目录都在 ``tmp_path``，传输层用注入的 transport 模拟，
不启动 HTTP 服务、不读数据库。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from dfc.cli import reporter

#: 契约 §9.17.3 的条目字段闭集；``generation`` 只在顶层 ``source_generation``
ENTRY_KEYS = {"sequence", "ts", "level", "logger", "msg", "trace_id", "truncated"}
BATCH_KEYS = {"source_id", "source_generation", "entries", "gaps"}


def _line(
    msg: str,
    *,
    ts: str = "2026-12-01T00:00:00+00:00",
    level: str = "INFO",
    logger: str = "dfc.worker",
    **extra: Any,
) -> str:
    item: dict[str, Any] = {"ts": ts, "level": level, "logger": logger, "msg": msg}
    item.update(extra)
    return json.dumps(item, ensure_ascii=False) + "\n"


def _write_log(path: Path, *lines: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(lines), encoding="utf-8")


def _ack(payload: dict[str, Any]) -> tuple[int, dict[str, Any], dict[str, str]]:
    sequences = [int(item["sequence"]) for item in payload["entries"]]
    sequences += [int(item["to_sequence"]) for item in payload["gaps"]]
    accepted = max(sequences) if sequences else 0
    return (
        200,
        {"data": {"accepted_through": accepted, "source_generation": payload["source_generation"]}},
        {},
    )


class Transport:
    """按脚本回放响应，并记录每次请求（含真实 body）。"""

    def __init__(self, script: list[Any] | None = None) -> None:
        self.script = list(script or [])
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, token: str, body: bytes, timeout: float) -> Any:
        payload = json.loads(body)
        self.calls.append(
            {
                "url": url,
                "token": token,
                "payload": payload,
                "body": body,
                "body_size": len(body),
                "timeout": timeout,
            }
        )
        if not self.script:
            raise AssertionError("transport 脚本已用尽")
        step = self.script.pop(0)
        return step(payload) if callable(step) else step


class EchoAck(Transport):
    """每个请求都按服务端语义确认，用于不限批数的场景。"""

    def __call__(self, url: str, token: str, body: bytes, timeout: float) -> Any:
        payload = json.loads(body)
        self.calls.append(
            {
                "url": url,
                "token": token,
                "payload": payload,
                "body": body,
                "body_size": len(body),
                "timeout": timeout,
            }
        )
        return _ack(payload)


def _uploader(
    tmp_path: Path,
    transport: Any,
    *,
    logs: dict[str, str] | None = None,
    sleeps: list[float] | None = None,
    **kwargs: Any,
) -> reporter.LogUploader:
    log_dir = tmp_path / "logs"
    log_dir.mkdir(exist_ok=True)
    for name, text in (logs or {}).items():
        _write_log(log_dir / f"{name}.log", text)
    return reporter.LogUploader(
        api_url="https://dfc.example.test",
        node_id="node-1",
        token="report-token",
        log_dir=log_dir,
        state_dir=tmp_path / "state",
        transport=transport,
        sleep=(sleeps.append if sleeps is not None else (lambda _seconds: None)),
        **kwargs,
    )


def _state(tmp_path: Path, source: str = "dfc-worker") -> dict[str, Any]:
    path = tmp_path / "state" / f"{source}.state.json"
    return json.loads(path.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# 采集、载荷形状、checkpoint
# --------------------------------------------------------------------------- #
def test_spool_collection_emits_strict_batch_and_atomic_checkpoint(tmp_path: Path) -> None:
    transport = Transport([_ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("a") + _line("b", level="WARN")},
    )

    assert uploader.run_once() == 0
    assert len(transport.calls) == 1
    call = transport.calls[0]
    assert call["url"] == "https://dfc.example.test/api/v1/nodes/node-1/runtime-log-batches"
    assert call["token"] == "report-token"
    assert call["timeout"] == reporter.LOG_SEND_TIMEOUT

    payload = call["payload"]
    assert set(payload) == BATCH_KEYS  # 顶层严格四键，多一个都会被服务端整批拒绝
    # 服务端登记身份是 `node:{node_id}:{component}`（见 service_log.parse_node_source_id），
    # 客户端上送的必须是这个不透明身份，而不是本地组件名。
    assert payload["source_id"] == "node:node-1:dfc-worker"
    assert payload["source_generation"] == 1
    assert payload["gaps"] == []
    assert [item["sequence"] for item in payload["entries"]] == [1, 2]
    for entry in payload["entries"]:
        assert set(entry) <= ENTRY_KEYS
        assert "generation" not in entry
        assert entry["truncated"] is False
    assert payload["entries"][1]["level"] == "WARNING"  # WARN 归一化到契约闭集

    state = _state(tmp_path)
    assert state["accepted_through"] == 2
    assert state["generation"] == 1
    assert state["acked_offset"] == (tmp_path / "logs" / "dfc-worker.log").stat().st_size
    # 原子写：不允许留下 .tmp 半成品
    assert not list((tmp_path / "state").glob("*.tmp"))

    # 没有新内容时不重发（checkpoint 生效，同序同内容幂等）
    assert uploader.run_once() == 0
    assert len(transport.calls) == 1


def test_source_generation_rotates_after_truncation_with_gap(tmp_path: Path) -> None:
    log_path = tmp_path / "logs" / "dfc-worker.log"
    transport = Transport([_ack, _ack, _ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("old-1") + _line("old-2")},
    )
    assert uploader.run_once() == 0
    assert _state(tmp_path)["accepted_through"] == 2

    # 原地截断：新文件更短，触发轮转判定而不是「从头再读一遍」
    log_path.write_text(_line("new-1"), encoding="utf-8")
    assert uploader.run_once() == 0

    gap_batch = transport.calls[1]["payload"]
    assert gap_batch["source_generation"] == 1
    assert gap_batch["entries"] == []
    assert gap_batch["gaps"] == [
        {"from_sequence": 3, "to_sequence": 3, "reason": "source_truncated"}
    ]

    new_batch = transport.calls[2]["payload"]
    assert new_batch["source_generation"] == 2
    assert [item["sequence"] for item in new_batch["entries"]] == [1]
    assert new_batch["gaps"] == []

    state = _state(tmp_path)
    assert state["generation"] == 2
    assert state["accepted_through"] == 1
    assert state["pending_close"] is False


def test_entry_over_8k_is_truncated_with_marker(tmp_path: Path) -> None:
    transport = Transport([_ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("汉" * 5000)},
    )
    assert uploader.run_once() == 0
    entry = transport.calls[0]["payload"]["entries"][0]
    assert len(entry["msg"].encode("utf-8")) <= reporter.LOG_ENTRY_MAX_BYTES
    assert entry["truncated"] is True
    assert entry["msg"].endswith(reporter.LOG_TRUNCATION_MARK)


def test_malformed_line_becomes_entry_and_preserves_sequence(tmp_path: Path) -> None:
    transport = Transport([_ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": "not-json\n" + _line("after")},
    )
    assert uploader.run_once() == 0
    entries = transport.calls[0]["payload"]["entries"]
    assert [item["sequence"] for item in entries] == [1, 2]
    assert entries[0]["level"] == "WARNING"
    assert entries[0]["logger"] == "dfc.report"
    assert "无法解析" in entries[0]["msg"]
    assert entries[0]["truncated"] is True
    assert _state(tmp_path)["accepted_through"] == 2


# --------------------------------------------------------------------------- #
# 批次边界
# --------------------------------------------------------------------------- #
def test_batch_units_are_capped_at_200(tmp_path: Path) -> None:
    transport = Transport([_ack, _ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": "".join(_line(f"row-{index}") for index in range(205))},
    )
    assert uploader.run_once() == 0
    assert len(transport.calls) == 2
    assert len(transport.calls[0]["payload"]["entries"]) == 200
    assert len(transport.calls[1]["payload"]["entries"]) == 5
    assert _state(tmp_path)["accepted_through"] == 205


def test_batch_bytes_are_capped_on_real_encoded_size(tmp_path: Path) -> None:
    transport = EchoAck()
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": "".join(_line("x" * 6000) for _ in range(20))},
        batch_bytes=16 * 1024,
    )
    assert uploader.run_once() == 0
    assert len(transport.calls) > 1
    assert all(call["body_size"] <= 16 * 1024 for call in transport.calls)
    assert sum(len(call["payload"]["entries"]) for call in transport.calls) == 20
    assert _state(tmp_path)["accepted_through"] == 20


# --------------------------------------------------------------------------- #
# checkpoint 幂等 / 冲突
# --------------------------------------------------------------------------- #
def test_sequence_conflict_stops_source_without_overwriting(tmp_path: Path) -> None:
    transport = Transport([(409, {"err": "log.sequence_conflict"}, {})])
    uploader = _uploader(tmp_path, transport, logs={"dfc-worker": _line("local")})
    original = (tmp_path / "logs" / "dfc-worker.log").read_bytes()

    assert uploader.run_once() == 0
    state = _state(tmp_path)
    assert state["stopped"]["code"] == "log.sequence_conflict"
    assert state["accepted_through"] == 0
    assert (tmp_path / "logs" / "dfc-worker.log").read_bytes() == original

    # 停止后不再上送，也不改写本地文件
    assert uploader.run_once() == 0
    assert len(transport.calls) == 1
    assert (tmp_path / "logs" / "dfc-worker.log").read_bytes() == original


def test_cursor_expired_stops_source(tmp_path: Path) -> None:
    transport = Transport([(409, {"err": "log.cursor_expired"}, {})])
    uploader = _uploader(tmp_path, transport, logs={"dfc-worker": _line("local")})
    assert uploader.run_once() == 0
    assert _state(tmp_path)["stopped"]["code"] == "log.cursor_expired"


def test_duplicate_ack_is_idempotent_and_never_regresses(tmp_path: Path) -> None:
    transport = Transport([_ack])
    uploader = _uploader(tmp_path, transport, logs={"dfc-worker": _line("one")})
    assert uploader._run_source("dfc-worker") == 0
    state = _state(tmp_path)
    assert state["accepted_through"] == 1
    assert state["acked_offset"] > 0
    # 已确认的内容不再重发
    assert uploader.run_once() == 0
    assert len(transport.calls) == 1


# --------------------------------------------------------------------------- #
# 退避 / 超时
# --------------------------------------------------------------------------- #
def test_429_honours_retry_after_and_replays_same_body(tmp_path: Path) -> None:
    sleeps: list[float] = []
    transport = Transport(
        [(429, {"err": "common.rate_limited"}, {"Retry-After": "7"}), _ack]
    )
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("limited")},
        sleeps=sleeps,
    )
    assert uploader.run_once() == 0
    assert sleeps == [7.0]
    assert len(transport.calls) == 2
    assert transport.calls[0]["body"] == transport.calls[1]["body"]
    assert _state(tmp_path)["accepted_through"] == 1


def test_network_error_backs_off_exponentially_and_keeps_data(tmp_path: Path) -> None:
    sleeps: list[float] = []
    transport = Transport([(500, {"code": "internal"}, {}), (500, {"code": "internal"}, {}), _ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("retry-me")},
        sleeps=sleeps,
        max_attempts=4,
    )
    assert uploader.run_once() == 0
    assert sleeps == [1.0, 2.0]
    assert len({call["body"] for call in transport.calls}) == 1
    assert _state(tmp_path)["accepted_through"] == 1


def test_send_timeout_is_five_seconds(tmp_path: Path) -> None:
    sleeps: list[float] = []
    transport = Transport([(0, {"code": "network"}, {}), _ack])
    uploader = _uploader(
        tmp_path,
        transport,
        logs={"dfc-worker": _line("slow")},
        sleeps=sleeps,
    )
    assert uploader.run_once() == 0
    assert [call["timeout"] for call in transport.calls] == [5.0, 5.0]
    assert sleeps == [1.0]
    assert _state(tmp_path)["accepted_through"] == 1


# --------------------------------------------------------------------------- #
# 安全前置：TLS / CA 缺配置必须失败而不是降级明文
# --------------------------------------------------------------------------- #
def test_non_tls_endpoint_is_refused(tmp_path: Path) -> None:
    uploader = reporter.LogUploader(
        api_url="http://127.0.0.1:1",
        node_id="node-1",
        token="report-token",
        log_dir=tmp_path / "logs",
        state_dir=tmp_path / "state",
        transport=None,
    )
    assert uploader.disabled_reason == "tls_required"
    assert uploader.run_once() == 3


def test_missing_ca_file_is_refused(tmp_path: Path) -> None:
    uploader = reporter.LogUploader(
        api_url="https://dfc.example.test",
        node_id="node-1",
        token="report-token",
        log_dir=tmp_path / "logs",
        state_dir=tmp_path / "state",
        ca_file=str(tmp_path / "missing-ca.pem"),
        transport=None,
    )
    assert uploader.disabled_reason == "tls_ca_unavailable"
    assert uploader.run_once() == 3


def test_default_directories_are_fixed_paths(tmp_path: Path) -> None:
    uploader = reporter.LogUploader(
        api_url="https://dfc.example.test",
        node_id="node-1",
        token="report-token",
        log_dir=tmp_path / "logs",
        state_dir=None,
        transport=lambda *_args: _ack({"entries": [], "gaps": [], "source_generation": 1}),
    )
    assert uploader.state_dir == tmp_path / "logs" / reporter.LOG_STATE_DIR_NAME
    assert uploader._log_path("dfc-worker") == tmp_path / "logs" / "dfc-worker.log"
    assert uploader._state_path("dfc-worker") == (
        tmp_path / "logs" / reporter.LOG_STATE_DIR_NAME / "dfc-worker.state.json"
    )


def test_merge_gap_reason_keeps_most_informative_reason() -> None:
    assert reporter._merge_gap_reason("capacity", "capacity") == "capacity"
    assert reporter._merge_gap_reason("expired", "capacity") == "capacity"
    assert reporter._merge_gap_reason("capacity", "source_truncated") == "source_truncated"
    assert reporter._merge_gap_reason("source_truncated", "expired") == "source_truncated"


def test_malformed_entry_respects_entry_limit() -> None:
    payload = reporter._malformed_entry(
        b"x" * 20000,
        sequence=7,
        fallback_ts="2026-12-01T00:00:00.000Z",
        max_bytes=reporter.LOG_ENTRY_MAX_BYTES,
    )
    assert payload["sequence"] == 7
    assert set(payload) <= ENTRY_KEYS
    assert len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) <= reporter.LOG_ENTRY_MAX_BYTES


def test_report_process_log_is_jsonl(tmp_path: Path, monkeypatch) -> None:
    """report 进程日志必须与 worker 一样是单行 JSON。

    判据（§9.17.3）：采集侧逐行解析，解析不了的行只能整段跳过；report 的进程日志
    恰恰落在它自己采集的目录里，用人类可读文本时会把自己收到的日志全部丢弃
    （现场 report.log 720 行、0 条 JSON，dfc-report 源在运行日志页面 404）。
    """
    import logging

    from dfc import config as dfc_config
    from dfc.common import logging as dfc_logging

    monkeypatch.setattr(dfc_config, "LOG_DIR", tmp_path, raising=False)
    monkeypatch.delenv("DFC_LOG_FORMAT", raising=False)
    monkeypatch.delenv("DFC_ENV", raising=False)
    try:
        reporter._setup_report_logging("INFO")
        logging.getLogger("dfc.unit.reporter").warning("报告器自检：这一行必须是 JSON")
        for handler in logging.getLogger().handlers:
            handler.flush()
        path = tmp_path / "dfc-report.log"
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert lines, "dfc-report.log 没有写出行"
        for line in lines:
            item = json.loads(line)
            assert {"ts", "level", "logger", "message"} <= set(item)
        assert any("报告器自检" in item["message"] for item in map(json.loads, lines))
    finally:
        dfc_logging.configure("INFO")


# --------------------------------------------------------------------------- #
# 水位只在服务端确认后推进（现场 400「序列不连续，且未用 gap 显式声明缺口」）
# --------------------------------------------------------------------------- #
def _retry_429(payload: dict[str, Any]) -> Any:
    return (429, {}, {"retry-after": "0"})


def _seed_state(tmp_path: Path, **fields: Any) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    state = {
        "state_version": reporter.LOG_STATE_VERSION,
        "source_id": "dfc-worker",
        "generation": 1,
        "accepted_through": 0,
        "acked_offset": 0,
        "next_sequence": 1,
        "gaps": [],
        "pending_close": False,
        "stopped": None,
        "file_dev": None,
        "file_ino": None,
        "acked_tail_sha256": None,
        "updated_at": "2026-12-01T00:00:00+00:00",
    }
    state.update(fields)
    (state_dir / "dfc-worker.state.json").write_text(json.dumps(state), encoding="utf-8")


def test_failed_send_never_persists_unconfirmed_next_sequence(tmp_path: Path) -> None:
    """重试耗尽后不能把「读过但没被确认」的序号写进状态文件。"""
    transport = Transport([_retry_429 for _ in range(8)])
    uploader = _uploader(
        tmp_path, transport, logs={"dfc-worker": _line("a") + _line("b")}
    )

    assert uploader.run_once() == 0
    # 首试 + max_attempts(默认 4) 次重试 = 5 次请求，全部 429
    assert len(transport.calls) == 5
    state = _state(tmp_path)
    assert state["accepted_through"] == 0
    assert state["acked_offset"] == 0
    # 老实现这里会留下 3（= 1 + 2 条），下一轮就从 3 开始，服务端只认到 0
    assert state["next_sequence"] == 1

    # 服务端恢复后，同一批行回到 1、2 且内容不变
    transport.script = [_ack]
    assert uploader.run_once() == 0
    payload = transport.calls[-1]["payload"]
    assert [entry["sequence"] for entry in payload["entries"]] == [1, 2]
    assert _state(tmp_path)["next_sequence"] == 3
    assert _state(tmp_path)["accepted_through"] == 2


def test_stale_next_sequence_is_repaired_from_confirmed_watermark(tmp_path: Path) -> None:
    """现场那份状态文件（accepted 609 / next_sequence 739 / gaps []）要能自愈。"""
    _write_log(tmp_path / "logs" / "dfc-worker.log", _line("late-1"))
    _seed_state(tmp_path, accepted_through=609, next_sequence=739)

    transport = Transport([_ack])
    uploader = _uploader(tmp_path, transport)

    assert uploader.run_once() == 0
    payload = transport.calls[0]["payload"]
    assert [entry["sequence"] for entry in payload["entries"]] == [610]
    assert payload["gaps"] == []
    state = _state(tmp_path)
    assert state["accepted_through"] == 610
    assert state["next_sequence"] == 611


def test_restart_after_failed_send_resends_same_sequences_without_fake_gap(
    tmp_path: Path,
) -> None:
    """已发未确认 + 进程重启：从 accepted_through+1 续传，不得编造 gap。"""
    first = _uploader(
        tmp_path,
        Transport([_retry_429 for _ in range(8)]),
        logs={"dfc-worker": _line("a") + _line("b")},
    )
    assert first.run_once() == 0

    # 重启 = 新实例，只共享磁盘上的日志与状态文件
    transport = Transport([_ack])
    restarted = _uploader(tmp_path, transport)
    assert restarted.run_once() == 0
    payload = transport.calls[0]["payload"]
    assert [entry["sequence"] for entry in payload["entries"]] == [1, 2]
    assert payload["gaps"] == []
    assert _state(tmp_path)["accepted_through"] == 2


def test_stopped_source_is_not_resumed_or_rewritten(tmp_path: Path) -> None:
    """_stop_source 之后重试只会空转：不发请求、不改状态水位。"""
    transport = Transport([lambda payload: (400, {"code": "common.bad_param"}, {})])
    uploader = _uploader(
        tmp_path, transport, logs={"dfc-worker": _line("a") + _line("b")}
    )

    assert uploader.run_once() == 0
    stopped = _state(tmp_path)
    assert stopped["stopped"]["code"] == "common.bad_param"
    assert stopped["accepted_through"] == 0
    assert stopped["acked_offset"] == 0
    assert stopped["next_sequence"] == 1

    restarted = _uploader(tmp_path, Transport())
    assert restarted.run_once() == 0
    current = _state(tmp_path)
    assert current["stopped"]["code"] == "common.bad_param"
    assert current["accepted_through"] == 0
    assert current["next_sequence"] == 1
    assert current["acked_offset"] == 0


def test_structured_event_line_becomes_log_entry_not_malformed() -> None:
    """`common.emit()` 的结构化事件行（只有 event，无 msg/message）必须当正经日志。

    生产 WSL 节点的 worker.log 里 worker_ready/worker_idle 全是这种行；旧实现返回
    None 后被 `_malformed_entry` 改写成 dfc.report 的 WARNING，级别与来源都被篡改。
    """
    raw = json.dumps(
        {
            "ts": "2026-12-04T05:42:37.120+00:00",
            "event": "worker_ready",
            "node_id": "node_1ce34517f46f",
            "role": "dfc-worker",
            "pid": 13217,
        }
    ).encode()
    payload = reporter._entry_from_line(
        raw, sequence=4, fallback_ts="2026-12-04T00:00:00Z"
    )
    assert payload is not None
    assert payload["msg"] == "worker_ready"
    assert payload["level"] == "INFO"
    assert payload["logger"] == "dfc-worker"
    assert payload["ts"].startswith("2026-12-04T05:42:37")
    assert set(payload) <= ENTRY_KEYS


def test_large_backlog_is_skipped_by_lines_with_capacity_gap(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """GB 级 backlog 只读尾部窗口：按行数声明 capacity gap，不把整份读进内存。"""
    total = 400
    _write_log(
        tmp_path / "logs" / "dfc-worker.log",
        *[_line(f"bulk-{index}") for index in range(total)],
    )
    monkeypatch.setattr(reporter, "MIN_READ_WINDOW", 512)
    transport = Transport([_ack])
    # 预算很小：窗口取 max(512, 2*256)=512，远小于整个文件
    uploader = _uploader(tmp_path, transport, source_budget=256)

    assert uploader.run_once() == 0
    payload = transport.calls[0]["payload"]
    assert payload["gaps"], "被跳过的前缀必须声明 gap，否则序号会凭空出现"
    assert payload["gaps"][0]["reason"] == "capacity"
    assert payload["gaps"][0]["from_sequence"] == 1
    entries = payload["entries"]
    assert 0 < len(entries) < total
    assert entries[-1]["msg"] == f"bulk-{total - 1}"
    # 跳过的行数 + 发出/再丢弃的行数要覆盖到文件尾
    log_size = (tmp_path / "logs" / "dfc-worker.log").stat().st_size
    assert _state(tmp_path)["acked_offset"] == log_size


def test_retry_and_restart_keep_same_fallback_timestamp(tmp_path: Path) -> None:
    """无 ts 的行：重试、进程重启都必须复用同一个批次回退时间。"""
    _write_log(tmp_path / "logs" / "dfc-worker.log", "plain-a\n", "plain-b\n")
    transport = Transport([_retry_429 for _ in range(8)])
    first = _uploader(tmp_path, transport)

    assert first.run_once() == 0
    first_ts = transport.calls[0]["payload"]["entries"][0]["ts"]
    assert first_ts
    assert _state(tmp_path)["pending_fallback_ts"] == first_ts

    # 重启 = 新实例，只共享磁盘上的日志与状态文件
    transport.script = [_ack]
    restarted = _uploader(tmp_path, transport)
    assert restarted.run_once() == 0
    assert transport.calls[-1]["payload"]["entries"][0]["ts"] == first_ts
    assert _state(tmp_path)["pending_fallback_ts"] is None
