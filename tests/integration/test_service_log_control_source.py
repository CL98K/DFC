"""B 项端到端：独立的本地控制进程写入后，来源与条目都读得到。

不起生产 8899，也不碰真实服务的 spool：子进程用临时
``DFC_SERVICE_LOG_DIR`` 启动 ``ControlLogSink``，写一条日志后正常退出；
父进程按 API 同样的读路径（``list_sources`` / ``read_page``）验证。
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import service_log

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_control_process_source_and_entries_are_readable(tmp_path: Path, monkeypatch) -> None:
    spool = tmp_path / "service-logs"
    instance = f"resource@local-test:{uuid.uuid4().hex[:8]}"
    script = tmp_path / "emit_control_log.py"
    script.write_text(
        f"""
import logging
import time

from dfc.services.system import control_log

logging.basicConfig(level=logging.INFO)
sink = control_log.ControlLogSink(
    component="dfc-resource", instance_id={instance!r}, flush_interval=0.05
)
sink.start()
try:
    logging.getLogger("dfc.resource.local").info("本地测试进程日志 %s", {instance!r})
    time.sleep(1.5)
finally:
    sink.stop()
""",
        encoding="utf-8",
    )

    env = dict(os.environ)
    env["DFC_SERVICE_LOG_DIR"] = str(spool)
    env["PYTHONPATH"] = str(REPO_ROOT)
    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr

    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(spool))
    source_id = service_log.control_source_id("dfc-resource", instance)
    meta = service_log.load_source(source_id)
    assert meta is not None, list(spool.rglob("meta.json"))
    assert meta["last_received_at"]
    assert service_log.collection_state(meta) == "available"

    listed = service_log.list_sources()
    assert source_id in [item["source_id"] for item in listed["items"]]
    page = service_log.read_page(source_id)
    assert any("本地测试进程日志" in item["msg"] for item in page["items"]), page


def _entry(sequence: int, msg: str) -> dict:
    return {
        "sequence": sequence,
        "ts": "2026-12-04T10:00:00.000Z",
        "level": "INFO",
        "logger": "dfc.test.takeover",
        "msg": msg,
        "truncated": False,
    }


async def _takeover_scenario(tmp_path: Path) -> dict:
    slot = "control:dfc-api:api@local-test"
    old, new = "api@local-test:999999", "api@local-test:888888"
    first = await service_log.append_control_batch(
        source_id=slot, component="dfc-api", instance_id=old, generation=3,
        entries=[_entry(1, "旧写者一"), _entry(2, "旧写者二")],
    )
    # 重启后的新实例沿用同一代次接管槽位；它的序列取自自己持久化的游标，
    # 接着往后续（3、4），服务端**不重编号也不平移**旧序列（契约 §9.17.3）。
    # 用 1、2 重投会撞上「同序不同内容」——那正是 `log.sequence_conflict` 的合同语义。
    second = await service_log.append_control_batch(
        source_id=slot, component="dfc-api", instance_id=new, generation=3,
        entries=[_entry(3, "重启后一"), _entry(4, "重启后二")],
    )
    meta = service_log.load_source(slot) or {}
    legacy_slot = "control:dfc-api:api@local-test:12345"
    await service_log.append_control_batch(
        source_id=legacy_slot, component="dfc-api", instance_id=old, generation=1,
        entries=[_entry(1, "历史 pid 来源")],
    )
    listed = [item["source_id"] for item in service_log.list_sources()["items"]]
    return {
        "first": first, "second": second, "meta": meta,
        "page": service_log.read_page(slot, after=None, limit=10)["items"],
        "listed": listed, "legacy_slot": legacy_slot, "slot": slot,
    }


def test_restarted_process_takes_over_same_generation(tmp_path: Path, monkeypatch) -> None:
    """重启后同代次接管：换登记身份、历史不断、页面看到当前实例。"""
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path))
    result = asyncio.run(_takeover_scenario(tmp_path))
    assert result["first"]["accepted_through"] == 2
    assert result["second"]["accepted_through"] == 4
    assert result["meta"]["instance_id"] == "api@local-test:888888"
    assert result["meta"]["generation"] == 3
    assert result["meta"]["replaced_instances"] == ["api@local-test:999999"]
    assert result["meta"]["slot"] == result["slot"]
    assert [item["msg"] for item in result["page"]] == [
        "旧写者一", "旧写者二", "重启后一", "重启后二",
    ]
    assert result["slot"] in result["listed"]
    assert result["legacy_slot"] not in result["listed"]


def test_live_instance_still_rejects_another_writer(tmp_path: Path, monkeypatch) -> None:
    """旧实例进程仍活着时不允许接管，避免两个写者并写同一来源。"""
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path))
    slot = "control:dfc-api:api@local-test"
    live = f"api@local-test:{os.getpid()}"

    async def scenario() -> None:
        await service_log.append_control_batch(
            source_id=slot, component="dfc-api", instance_id=live, generation=2,
            entries=[_entry(1, "活实例")],
        )
        with pytest.raises(ApiError) as caught:
            await service_log.append_control_batch(
                source_id=slot, component="dfc-api", instance_id="api@local-test:777777",
                generation=2, entries=[_entry(1, "第二个写者")],
            )
        assert caught.value.err == "log.cursor_expired"

    asyncio.run(scenario())
    assert (service_log.load_source(slot) or {})["instance_id"] == live
