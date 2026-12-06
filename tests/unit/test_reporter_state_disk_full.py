"""采集端状态文件磁盘满的降级（可观测性 §9.17.3「磁盘满」实测项）。

口径：状态文件写不进去时**不推进水位**、不伪造 gap、本源停止上送；磁盘恢复后
从上次成功落盘的位置重读，重投同序同内容由服务端幂等接受。全部离线。
"""

from __future__ import annotations

import errno
import json
from pathlib import Path
from typing import Any

import pytest

from dfc.cli import reporter


def _line(msg: str) -> str:
    return json.dumps({"ts": "2026-12-01T00:00:00+00:00", "level": "INFO",
                       "logger": "dfc.worker", "msg": msg}, ensure_ascii=False) + "\n"


def _ack(payload: dict[str, Any]) -> tuple[int, dict[str, Any], dict[str, str]]:
    sequences = [int(item["sequence"]) for item in payload["entries"]]
    sequences += [int(item["to_sequence"]) for item in payload["gaps"]]
    return 200, {"data": {"accepted_through": max(sequences) if sequences else 0,
                          "source_generation": payload["source_generation"]}}, {}


class EchoAck:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, token: str, body: bytes, timeout: float) -> Any:
        payload = json.loads(body)
        self.calls.append(payload)
        return _ack(payload)


def _uploader(tmp_path: Path, transport: Any) -> reporter.LogUploader:
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "dfc-worker.log").write_text(_line("a") + _line("b"), encoding="utf-8")
    return reporter.LogUploader(
        api_url="https://dfc.example.test",
        node_id="node-1",
        token="report-token",
        log_dir=log_dir,
        state_dir=tmp_path / "state",
        transport=transport,
        sleep=lambda _seconds: None,
    )


def _state() -> dict[str, Any]:
    return {
        "generation": 1,
        "accepted_through": 0,
        "acked_offset": 0,
        "next_sequence": 1,
        "gaps": [],
        "pending_close": False,
        "stopped": None,
    }


def test_state_save_enospc_degrades_to_stopped_without_gap(tmp_path: Path) -> None:
    uploader = _uploader(tmp_path, EchoAck())
    state = _state()

    def _full(_target: Path, _blob: bytes) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    uploader._write_state = _full  # type: ignore[assignment]
    uploader._save_state("dfc-worker", state)

    assert state["stopped"]["code"] == "reporter.state_disk_full"
    assert state["gaps"] == []  # 没有丢数据，就不许伪造 gap
    assert state["acked_offset"] == 0  # 水位不推进
    assert not (tmp_path / "state" / "dfc-worker.state.json").exists()


def test_state_save_other_oserror_still_raises(tmp_path: Path) -> None:
    uploader = _uploader(tmp_path, EchoAck())

    def _denied(_target: Path, _blob: bytes) -> None:
        raise OSError(errno.EACCES, "Permission denied")

    uploader._write_state = _denied  # type: ignore[assignment]
    with pytest.raises(OSError):
        uploader._save_state("dfc-worker", _state())


def test_run_once_keeps_watermark_and_retries_same_sequences(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = EchoAck()
    uploader = _uploader(tmp_path, transport)
    real_write = reporter.LogUploader._write_state

    calls = {"n": 0}

    def _fail_first(target: Path, blob: bytes) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError(errno.ENOSPC, "No space left on device")
        real_write(target, blob)

    monkeypatch.setattr(reporter.LogUploader, "_write_state", staticmethod(_fail_first))

    assert uploader.run_once() == 0
    assert len(transport.calls) == 1
    first = [entry["sequence"] for entry in transport.calls[0]["entries"]]
    assert not (tmp_path / "state" / "dfc-worker.state.json").exists()

    # 第二次状态落盘成功；重投的序列与内容与第一次完全一致（服务端按同序同内容幂等）。
    assert uploader.run_once() == 0
    assert len(transport.calls) == 2
    assert [entry["sequence"] for entry in transport.calls[1]["entries"]] == first
    assert transport.calls[1]["entries"] == transport.calls[0]["entries"]
