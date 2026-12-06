"""运行日志链路的降级状态机：满盘/状态目录不可用/传输被禁/环境变量别名。

真机证据（``deploy/evidence/task68-reporter-state-enospc.txt``）暴露的全是「静默降级」：
满盘时日志里没有结构化 code、打印的是已推进的内存水位；落盘失败被吞掉还继续发；
探针留下的 ``stopped`` 让运行期永久停采（无自愈路径）。这里逐条钉住修正后的行为。

不伪造真满盘：``_write_state`` 抛 ``OSError(ENOSPC)`` 就是磁盘满的等价触发点
（真机 tmpfs 已实测过同一路径），状态目录不可用则用「父路径是文件」真实触发。
"""

from __future__ import annotations

import errno
import json
import logging

import pytest

from dfc.cli import reporter

SOURCE = "dfc-worker"


@pytest.fixture(autouse=True)
def _reset_throttle(monkeypatch):
    """节流表是模块级全局：不清会让「同一 key 60s 只说一次」吞掉后续用例的日志。"""
    monkeypatch.setattr(reporter, "_LOG_THROTTLE", {})


def _lines(count: int, *, start: int = 0) -> str:
    return "".join(
        json.dumps(
            {
                "ts": "2026-12-06T03:00:00+08:00",
                "level": "INFO",
                "logger": "dfc.worker",
                "msg": f"第 {index} 行",
            },
            ensure_ascii=False,
        )
        + "\n"
        for index in range(start, start + count)
    )


def _append(tmp_path, text: str) -> None:
    path = tmp_path / "logs" / f"{SOURCE}.log"
    with path.open("a", encoding="utf-8") as handle:
        handle.write(text)


def _no_space(target, blob):
    """磁盘满：原子写在 ``os.replace``/``write`` 处拿到 ENOSPC。"""
    raise OSError(errno.ENOSPC, "No space left on device")


class Transport:
    """记录每次请求，并按「本批最大序号」确认（幂等接受整批）。"""

    def __init__(self) -> None:
        self.calls: list[dict] = []

    def __call__(self, url, token, body, timeout):
        payload = json.loads(body.decode("utf-8"))
        self.calls.append(payload)
        seen = [int(gap["to_sequence"]) for gap in payload.get("gaps", [])]
        seen += [int(entry["sequence"]) for entry in payload.get("entries", [])]
        return 200, {
            "data": {
                "accepted_through": max(seen),
                "source_generation": payload["source_generation"],
            }
        }


def _uploader(tmp_path, transport, *, lines: str | None = _lines(2), **kwargs):
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    if lines is not None:
        (log_dir / f"{SOURCE}.log").write_text(lines, encoding="utf-8")
    kwargs.setdefault("state_dir", tmp_path / "state")
    return reporter.LogUploader(
        api_url="https://dfc.example.test",
        node_id="node-1",
        token="t",
        log_dir=log_dir,
        sources=(SOURCE,),
        transport=transport,
        sleep=lambda _seconds: None,
        **kwargs,
    )


def _errors(caplog) -> str:
    return "\n".join(
        record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR
    )


def _all_logs(caplog) -> str:
    return "\n".join(record.getMessage() for record in caplog.records)


def _read_state(uploader) -> dict:
    return json.loads(uploader._state_path(SOURCE).read_text(encoding="utf-8"))


def _write_stopped(uploader, code: str) -> None:
    """按真机 R6 的样子在磁盘上留一个降级标记。"""
    path = uploader._state_path(SOURCE)
    state = json.loads(path.read_text(encoding="utf-8"))
    state["stopped"] = {
        "at": "2026-12-06T03:10:07.794Z",
        "code": code,
        "message": "状态文件所在磁盘已满，本源已停止上送且未推进水位；释放空间后重启采集",
    }
    path.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")


# --------------------------------------------------------------------------- #
# 状态目录：正式环境变量优先，兼容台账里出现过的别名
# --------------------------------------------------------------------------- #
def test_state_dir_accepts_legacy_alias(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("DFC_REPORT_STATE_DIR", raising=False)
    monkeypatch.setenv("DFC_REPORTER_STATE_DIR", str(tmp_path / "alias"))
    uploader = _uploader(tmp_path, Transport(), state_dir=None)
    assert uploader.state_dir == tmp_path / "alias"


def test_state_dir_prefers_official_env_name(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("DFC_REPORT_STATE_DIR", str(tmp_path / "official"))
    monkeypatch.setenv("DFC_REPORTER_STATE_DIR", str(tmp_path / "alias"))
    uploader = _uploader(tmp_path, Transport(), state_dir=None)
    assert uploader.state_dir == tmp_path / "official"


def test_state_dir_falls_back_next_to_logs(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("DFC_REPORT_STATE_DIR", raising=False)
    monkeypatch.delenv("DFC_REPORTER_STATE_DIR", raising=False)
    uploader = _uploader(tmp_path, Transport(), state_dir=None)
    assert uploader.state_dir == tmp_path / "logs" / reporter.LOG_STATE_DIR_NAME


# --------------------------------------------------------------------------- #
# ① 满盘降级：日志带结构化 code，且报的是磁盘上真实水位而不是内存水位
# --------------------------------------------------------------------------- #
def test_disk_full_logs_code_and_true_persisted_offset(monkeypatch, tmp_path, caplog) -> None:
    transport = Transport()
    uploader = _uploader(tmp_path, transport)
    assert uploader.run_once() == 0
    persisted = int(_read_state(uploader)["acked_offset"])
    assert persisted > 0

    # 再写一行：这一行的确认落不了盘，内存水位会超过磁盘上的值
    _append(tmp_path, _lines(1, start=2))
    monkeypatch.setattr(reporter.LogUploader, "_write_state", staticmethod(_no_space))
    caplog.set_level(logging.ERROR, logger="dfc.report")
    assert uploader.run_once() == 0

    errors = _errors(caplog)
    assert f"code={reporter.STATE_DISK_FULL_CODE}" in errors
    assert f"磁盘上已确认水位 {persisted}" in errors
    assert "未落盘" in errors
    # 水位没有被写进状态文件：磁盘上仍是失败前那一次的值
    assert int(_read_state(uploader)["acked_offset"]) == persisted


# --------------------------------------------------------------------------- #
# ② 自愈：空间回来后自动复位 stopped 并续传；仍满则每轮重试、不重发
# --------------------------------------------------------------------------- #
def test_stopped_disk_full_resumes_after_space_returns(tmp_path) -> None:
    transport = Transport()
    uploader = _uploader(tmp_path, transport)
    assert uploader.run_once() == 0
    _write_stopped(uploader, reporter.STATE_DISK_FULL_CODE)
    _append(tmp_path, _lines(1, start=2))

    assert uploader.run_once() == 0
    assert len(transport.calls) == 2, "空间恢复后应自动复位并继续上送"
    state = _read_state(uploader)
    assert state["stopped"] is None
    assert int(state["accepted_through"]) == 3


def test_stopped_disk_full_waits_while_still_full(monkeypatch, tmp_path) -> None:
    transport = Transport()
    uploader = _uploader(tmp_path, transport)
    assert uploader.run_once() == 0
    _write_stopped(uploader, reporter.STATE_DISK_FULL_CODE)
    _append(tmp_path, _lines(1, start=2))
    sent_before = len(transport.calls)

    monkeypatch.setattr(reporter.LogUploader, "_write_state", staticmethod(_no_space))
    assert uploader.run_once() == 0
    assert len(transport.calls) == sent_before, "状态写不进去就不能继续发"
    assert _read_state(uploader)["stopped"]["code"] == reporter.STATE_DISK_FULL_CODE


def test_protocol_stop_is_not_auto_resumed(tmp_path) -> None:
    """协议类停止（序号冲突/游标过期）是终态，仍要人工处理——自愈只限可恢复降级。"""
    transport = Transport()
    uploader = _uploader(tmp_path, transport)
    assert uploader.run_once() == 0
    _write_stopped(uploader, "log.sequence_conflict")
    _append(tmp_path, _lines(1, start=2))
    sent_before = len(transport.calls)

    assert uploader.run_once() == 0
    assert len(transport.calls) == sent_before
    assert _read_state(uploader)["stopped"]["code"] == "log.sequence_conflict"


# --------------------------------------------------------------------------- #
# ③ 确认落不了盘：不再发下一批（吞掉失败会扩大「已确认」与「已落盘」的差）
# --------------------------------------------------------------------------- #
def test_ack_not_persisted_stops_the_round(monkeypatch, tmp_path, caplog) -> None:
    transport = Transport()
    uploader = _uploader(tmp_path, transport, lines=_lines(3), batch_units=1)
    monkeypatch.setattr(reporter.LogUploader, "_write_state", staticmethod(_no_space))
    caplog.set_level(logging.ERROR, logger="dfc.report")

    assert uploader.run_once() == 0
    assert len(transport.calls) == 1, "确认没落盘就不该继续发同一轮的后续批次"
    assert int(transport.calls[0]["entries"][0]["sequence"]) == 1
    assert reporter.STATE_DISK_FULL_CODE in _errors(caplog)


def test_rotation_close_is_not_committed_while_state_is_unwritable(
    monkeypatch, tmp_path
) -> None:
    """代际切换（轮转收尾）也要等落盘成功才算：否则恢复后会带错 generation 重发整份文件。"""
    transport = Transport()
    uploader = _uploader(tmp_path, transport)
    assert uploader.run_once() == 0
    before = _read_state(uploader)
    assert before["generation"] == 1

    # 轮转：新文件换了 inode。满盘时这一轮连 source_truncated gap 都落不了盘。
    log_path = tmp_path / "logs" / f"{SOURCE}.log"
    log_path.replace(tmp_path / "logs" / f"{SOURCE}.log.1")
    log_path.write_text(_lines(1, start=2), encoding="utf-8")

    monkeypatch.setattr(reporter.LogUploader, "_write_state", staticmethod(_no_space))
    assert uploader.run_once() == 0
    after = _read_state(uploader)
    assert after["generation"] == 1, "代际切换没落盘就不能在磁盘上生效"
    assert after["pending_close"] == before["pending_close"] is False
    assert after["acked_offset"] == before["acked_offset"]

    # 空间回来：下一轮把轮转收尾真正落盘，代际 +1
    monkeypatch.undo()
    assert uploader.run_once() == 0
    assert _read_state(uploader)["generation"] == 2


# --------------------------------------------------------------------------- #
# ④ 状态目录不可建：结构化降级，不冒泡成「本地 IO 失败」
# --------------------------------------------------------------------------- #
# ④ 状态目录不可建：结构化降级，不冒泡成「本地 IO 失败」
# --------------------------------------------------------------------------- #
def test_unusable_state_dir_degrades_with_code(tmp_path, caplog) -> None:
    blocker = tmp_path / "blocked"
    blocker.write_text("不是目录", encoding="utf-8")
    transport = Transport()
    uploader = _uploader(tmp_path, transport, state_dir=blocker / "state")
    caplog.set_level(logging.ERROR, logger="dfc.report")

    assert uploader.run_once() == 0  # 不抛 OSError（旧实现会让 mkdir 的异常冒到外层的「本地 IO 失败」）
    # 读日志不依赖状态目录，所以本轮仍会试发一批；确认落不了盘就按 ③ 立即停手，
    # 不会推进「已确认」，也不会在同一轮继续发后续批次。
    assert len(transport.calls) == 1
    assert f"code={reporter.STATE_DIR_UNUSABLE_CODE}" in _errors(caplog)
    assert not (blocker / "state").exists()

    # 下一轮同样只试发一批：状态落不了盘就不存在「多轮累积」的水位
    assert uploader.run_once() == 0
    assert len(transport.calls) == 2


# --------------------------------------------------------------------------- #
# ⑤ http 控制面：链路禁用要显式标出来，且不放宽 TLS
# --------------------------------------------------------------------------- #
def test_non_tls_endpoint_marks_transport_disabled(tmp_path, caplog) -> None:
    uploader = reporter.LogUploader(
        api_url="http://127.0.0.1:1",
        node_id="node-1",
        token="t",
        log_dir=tmp_path / "logs",
        state_dir=tmp_path / "state",
        sources=(SOURCE,),
    )
    status = uploader.status()
    assert status["transport"] == reporter.TRANSPORT_DISABLED == "transport_disabled"
    assert status["transport_reason"] == "tls_required"
    assert status["state_dir"] == str(tmp_path / "state")

    caplog.set_level(logging.ERROR, logger="dfc.report")
    assert uploader.run_once() == 3
    messages = _all_logs(caplog)
    assert "transport_disabled" in messages
    assert "tls_required" in messages


def test_https_uploader_reports_enabled_transport(tmp_path) -> None:
    uploader = _uploader(tmp_path, Transport())
    assert uploader.status()["transport"] == reporter.TRANSPORT_ENABLED
    assert uploader.status()["transport_reason"] is None
