"""服务运行日志 spool 的单元测试（tmp_path，不连 PostgreSQL）。

覆盖契约 §9.17.3 里最容易出错、也最容易被实现悄悄做假的几条：尾页/前向读取语义、
游标过期与完整性、幂等重发 vs 序列冲突、显式 gap 与连续前缀、4MiB/2s/256KiB 预算
截断、以及保留期淘汰必须留 gap。
"""

from __future__ import annotations

import asyncio
import hashlib
import json

from dfc.common import jsonx
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dfc.common.errors import ApiError
from dfc.services.system import service_log as sl

NODE = "nd_svc"
SRC = sl.node_source_id(NODE, "dfc-worker")
CTRL = "control:dfc-api:i1"


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _fresh_spool(tmp_path, monkeypatch):
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    monkeypatch.delenv("DFC_SERVICE_LOG_CURSOR_KEY", raising=False)
    sl.reset_cursor_key()
    yield


def entry(seq: int, *, msg: str = "hello", level: str = "INFO",
          logger: str = "worker", ts: str = "2026-01-01T00:00:00Z",
          trace_id: str | None = None) -> dict:
    body = {"sequence": seq, "ts": ts, "level": level, "logger": logger, "msg": msg}
    if trace_id:
        body["trace_id"] = trace_id
    return body


def batch(entries, *, generation: int = 1, gaps=(), source_id: str = SRC,
          node_id: str = NODE, component: str = "dfc-worker") -> dict:
    payload = {
        "source_id": source_id,
        "source_generation": generation,
        "entries": list(entries),
        "gaps": list(gaps),
    }
    return payload


def ingest(payload, *, node_id: str = NODE):
    return run(sl.ingest_node_batch(node_id=node_id, payload=payload))


def seed_control(entries, *, generation: int = 1, gaps=()):
    return run(
        sl.append_control_batch(
            source_id=CTRL,
            component="dfc-api",
            instance_id="i1",
            generation=generation,
            entries=list(entries),
            gaps=list(gaps),
        )
    )


# ----------------------------------------------------------------------
# 读取语义
# ----------------------------------------------------------------------
def test_tail_page_returns_latest_rows_ascending():
    ingest(batch([entry(seq) for seq in range(1, 6)]))
    page = sl.read_page(SRC, after=None, limit=3)
    assert [item["sequence"] for item in page["items"]] == [3, 4, 5]
    assert all(item["generation"] == 1 for item in page["items"])
    assert page["position"] == 5
    assert page["has_more"] is False
    assert page["collection_state"] == "available"


def test_forward_read_only_returns_new_sequences():
    ingest(batch([entry(seq) for seq in range(1, 4)]))
    first = sl.read_page(SRC, after=0, limit=100)
    assert [item["sequence"] for item in first["items"]] == [1, 2, 3]
    assert first["position"] == 3

    ingest(batch([entry(4), entry(5)]))
    second = sl.read_page(SRC, after=first["position"], limit=100)
    assert [item["sequence"] for item in second["items"]] == [4, 5]
    assert second["position"] == 5


def test_forward_read_after_hole_does_not_skip_later_rows():
    """审查 SYS06：段内显式 gap 让 sequence 不稠密，旧实现按
    `position - first + 1` 算 offsets 下标会越过真实行、把洞后的行整段跳过。
    """
    ingest(batch(
        [entry(1), entry(2), entry(10), entry(11)],
        gaps=[{"from_sequence": 3, "to_sequence": 9, "reason": "capacity"}],
    ))
    meta = sl._read_meta(sl.source_dir(SRC))
    segment = meta["segments"][-1]
    assert segment["first"] == 1 and segment["last"] == 11
    assert segment["count"] == 4  # 稠密度不同：1,2,10,11

    page = sl.read_page(SRC, after=5, limit=100)
    assert [item["sequence"] for item in page["items"]] == [10, 11]
    assert page["position"] == 11


def test_filters_are_applied_and_cursor_position_advances_without_matches():
    ingest(batch([entry(1, level="INFO"), entry(2, level="ERROR"), entry(3)]))
    page = sl.read_page(SRC, after=0, limit=100, level="ERROR")
    # 只有一条匹配，但游标必须走过全部扫描位置 3，否则下一轮会重复扫
    assert [item["sequence"] for item in page["items"]] == [2]
    assert page["position"] == 3
    assert page["has_more"] is False

    trace = sl.read_page(SRC, after=0, limit=100, trace_id="t-1")
    assert trace["items"] == []


def test_missing_source_is_404_not_500():
    with pytest.raises(ApiError) as caught:
        sl.read_page("node:nope:dfc-worker")
    assert caught.value.err == "log.source_not_found"
    assert caught.value.http_status == 404


# ----------------------------------------------------------------------
# 游标
# ----------------------------------------------------------------------
def test_cursor_roundtrip_and_tamper_detection():
    token = sl.make_cursor({"k": "entries", "p": 7})
    assert sl.read_cursor(token)["p"] == 7
    tampered = token[:-2] + ("AA" if not token.endswith("AA") else "BB")
    with pytest.raises(ApiError) as caught:
        sl.read_cursor(tampered)
    assert caught.value.err == "log.cursor_expired"
    with pytest.raises(ApiError) as caught:
        sl.read_cursor("not-a-cursor")
    assert caught.value.err == "log.cursor_expired"


def test_filters_digest_is_stable_and_distinguishes_conditions():
    a = sl.filters_digest(level=None, trace_id=None, from_ts=None, to_ts=None)
    b = sl.filters_digest(level=None, trace_id=None, from_ts=None, to_ts=None)
    c = sl.filters_digest(level="ERROR", trace_id=None, from_ts=None, to_ts=None)
    assert a == b and a != c


# ----------------------------------------------------------------------
# 幂等 / 冲突 / 代际
# ----------------------------------------------------------------------
def test_resend_same_sequence_identical_content_is_idempotent():
    assert ingest(batch([entry(1), entry(2)]))["accepted_through"] == 2
    again = ingest(batch([entry(1), entry(2)]))
    assert again["accepted_through"] == 2
    # 没有多写分段
    meta = sl.load_source(SRC)
    assert len(meta["segments"]) == 1
    page = sl.read_page(SRC, after=0, limit=100)
    assert [item["sequence"] for item in page["items"]] == [1, 2]


def test_same_sequence_different_content_is_sequence_conflict():
    ingest(batch([entry(1)]))
    with pytest.raises(ApiError) as caught:
        ingest(batch([entry(1, msg="changed")]))
    assert caught.value.err == "log.sequence_conflict"
    assert caught.value.http_status == 409


def test_gap_advances_accepted_through_and_is_reported():
    result = ingest(batch([entry(3)], gaps=[{"from_sequence": 1, "to_sequence": 2,
                                            "reason": "capacity"}]))
    assert result["accepted_through"] == 3
    page = sl.read_page(SRC, after=0, limit=100)
    assert page["gaps"] == [
        {"reason": "capacity", "from_sequence": 1, "to_sequence": 2}
    ]
    assert [item["sequence"] for item in page["items"]] == [3]


def test_undeclared_hole_is_rejected_without_partial_write():
    with pytest.raises(ApiError) as caught:
        ingest(batch([entry(5)]))
    assert caught.value.err == "common.bad_param"
    assert sl.load_source(SRC) is None  # 整批拒绝，目录都没建


def test_gap_overlapping_entry_is_rejected():
    with pytest.raises(ApiError) as caught:
        ingest(batch([entry(2)], gaps=[{"from_sequence": 1, "to_sequence": 2,
                                        "reason": "expired"}]))
    assert caught.value.err == "common.bad_param"


def test_generation_switch_closes_old_and_reads_new():
    ingest(batch([entry(1), entry(2), entry(3)]))
    switched = ingest(batch([entry(1, msg="new-gen")], generation=2))
    assert switched["source_generation"] == 2
    assert switched["accepted_through"] == 1
    page = sl.read_page(SRC, after=0, limit=100)
    assert page["generation"] == 2
    assert [item["msg"] for item in page["items"]] == ["new-gen"]
    assert page["source"]["source_generation"] == 2


def test_late_old_generation_is_cursor_expired():
    ingest(batch([entry(1)], generation=2))
    with pytest.raises(ApiError) as caught:
        ingest(batch([entry(2)], generation=1))
    assert caught.value.err == "log.cursor_expired"
    assert caught.value.http_status == 409


# ----------------------------------------------------------------------
# 上传校验（wire 形状 + 8KiB 条目）
# ----------------------------------------------------------------------
def test_unknown_top_level_key_is_rejected():
    payload = batch([entry(1)])
    payload["extra"] = True
    with pytest.raises(ApiError) as caught:
        ingest(payload)
    assert caught.value.err == "common.bad_param"


def test_missing_required_key_is_rejected():
    payload = batch([entry(1)])
    payload.pop("gaps")
    with pytest.raises(ApiError) as caught:
        ingest(payload)
    assert caught.value.err == "common.bad_param"


def test_unknown_entry_key_is_rejected():
    bad = entry(1)
    bad["path"] = "/var/log/secret.log"
    with pytest.raises(ApiError) as caught:
        ingest(batch([bad]))
    assert caught.value.err == "common.bad_param"


def test_bad_level_and_non_positive_sequence_are_rejected():
    with pytest.raises(ApiError):
        ingest(batch([entry(1, level="TRACE")]))
    with pytest.raises(ApiError):
        ingest(batch([entry(0)]))
    with pytest.raises(ApiError):
        ingest(batch([entry(1, ts="2026-01-01 00:00:00")]))  # 缺时区


def test_too_many_items_is_413():
    payload = batch([entry(seq) for seq in range(1, 202)])
    with pytest.raises(ApiError) as caught:
        ingest(payload)
    assert caught.value.err == "common.request_too_large"
    assert caught.value.http_status == 413


def test_oversized_entry_truncates_only_msg_and_marks_truncated():
    huge = "日志" * 8000  # UTF-8 下远超 8KiB
    ingest(batch([entry(1, msg=huge)]))
    page = sl.read_page(SRC, after=0, limit=10)
    item = page["items"][0]
    assert item["truncated"] is True
    assert len(item["msg"].encode("utf-8")) < len(huge.encode("utf-8"))
    stored = {key: value for key, value in item.items() if key != "generation"}
    assert len(jsonx.canonical_bytes(stored)) <= sl.MAX_ENTRY_BYTES


def test_source_belongs_to_another_node_is_forbidden():
    payload = batch([entry(1)], source_id="node:nd_other:dfc-worker")
    with pytest.raises(ApiError) as caught:
        ingest(payload)
    assert caught.value.err == "auth.forbidden"


def test_unknown_component_source_is_bad_param():
    payload = batch([entry(1)], source_id="node:%s:dfc-monitor" % NODE)
    with pytest.raises(ApiError) as caught:
        ingest(payload)
    assert caught.value.err == "common.bad_param"


# ----------------------------------------------------------------------
# 预算：扫描/响应/行数，partial 必须真实
# ----------------------------------------------------------------------
def test_scan_budget_truncates_with_partial_and_cursor(monkeypatch):
    ingest(batch([entry(seq) for seq in range(1, 21)]))
    monkeypatch.setattr(sl, "MAX_SCAN_BYTES", 900)
    page = sl.read_page(SRC, after=0, limit=100)
    assert page["partial"] is True
    assert page["has_more"] is True
    assert 0 < len(page["items"]) < 20
    assert page["position"] < 20

    # 用推进后的位置继续读，最终必须能读到尾部（不丢行）
    seen = [item["sequence"] for item in page["items"]]
    position = page["position"]
    while True:
        nxt = sl.read_page(SRC, after=position, limit=100)
        seen.extend(item["sequence"] for item in nxt["items"])
        position = nxt["position"]
        if not nxt["items"] or not nxt["has_more"] or position >= 20:
            break
    assert seen == list(range(1, 21))


def test_row_limit_is_honoured_and_has_more_set():
    ingest(batch([entry(seq) for seq in range(1, 8)]))
    page = sl.read_page(SRC, after=0, limit=3)
    assert len(page["items"]) == 3
    assert page["has_more"] is True
    assert page["position"] == 3


def test_response_size_budget_trims_items_and_marks_partial(monkeypatch):
    monkeypatch.setattr(sl, "MAX_RESPONSE_BYTES", 1500)
    ingest(batch([entry(seq, msg="x" * 300) for seq in range(1, 11)]))
    page = sl.read_page(SRC, after=0, limit=100)
    assert page["partial"] is True
    assert 0 < len(page["items"]) < 10
    assert page["position"] == page["items"][-1]["sequence"]


# ----------------------------------------------------------------------
# 保留期淘汰：必须留 gap，且清空后不再假装有数据
# ----------------------------------------------------------------------
def test_quota_prune_leaves_explicit_gap(monkeypatch):
    monkeypatch.setattr(sl, "SOURCE_QUOTA_BYTES", 1000)
    ingest(batch([entry(1, msg="a" * 200), entry(2, msg="b" * 200)]))
    ingest(batch([entry(3, msg="c" * 200), entry(4, msg="d" * 200)]))
    meta = sl.load_source(SRC)
    assert meta["gaps"], "容量淘汰必须留下显式 gap"
    assert meta["gaps"] == [
        {"from_sequence": 1, "to_sequence": 2, "reason": "capacity",
         "kind": "retention"}
    ]
    page = sl.read_page(SRC, after=0, limit=100)
    assert page["gaps"] == [
        {"reason": "capacity", "from_sequence": 1, "to_sequence": 2}
    ], "读取页要能看到淘汰造成的缺口"
    assert [item["sequence"] for item in page["items"]] == [3, 4]
    assert page["collection_state"] == "available"


def test_collection_state_unavailable_stale_available():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    meta = {"last_received_at": None}
    assert sl.collection_state(meta, now) == "unavailable"
    fresh = {"last_received_at": sl.fmt_rfc3339(now)}
    assert sl.collection_state(fresh, now) == "available"
    stale = {"last_received_at": sl.fmt_rfc3339(now - timedelta(seconds=600))}
    assert sl.collection_state(stale, now) == "stale"


def test_source_listing_pages_and_reports_catalog_revision():
    seed_control([entry(1)])
    run(sl.append_control_batch(
        source_id="control:dfc-node:i2", component="dfc-node", instance_id="i2",
        generation=1, entries=[entry(1)],
    ))
    first = sl.list_sources(limit=1)
    assert len(first["items"]) == 1 and first["has_more"] is True
    assert first["items"][0]["scope"] == "control"
    assert "node_id" not in first["items"][0]
    second = sl.list_sources(after=first["next_after"], limit=1)
    assert second["items"][0]["source_id"] != first["items"][0]["source_id"]
    assert second["catalog_revision"] == first["catalog_revision"]


def test_ingest_rate_limit_slots(monkeypatch):
    monkeypatch.setattr(sl, "_INGEST_MAX_PER_NODE", 1)
    monkeypatch.setattr(sl, "_INGEST_MAX_TOTAL", 1)

    async def scenario():
        async with sl.ingest_slot(NODE):
            with pytest.raises(ApiError) as caught:
                async with sl.ingest_slot(NODE):
                    pass
            assert caught.value.err == "common.rate_limited"

    run(scenario())


# ----------------------------------------------------------------------
# 来源数量上限：256 固定槽位；满了就 429，不按 LRU/时间猜测删来源（契约 §9.17.3）
# ----------------------------------------------------------------------
def _seed_source(
    source_id: str, *, created_at: str, last_received_at: str | None = None
) -> Path:
    """直接写一份来源 meta（绕过 ingest），用于构造任意年龄的在册来源。"""
    directory = sl.source_dir(source_id)
    directory.mkdir(parents=True, exist_ok=True)
    meta = sl._new_meta(
        source_id,
        scope="node",
        node_id=NODE,
        component="dfc-worker",
        instance_id="i1",
        generation=1,
    )
    meta["created_at"] = created_at
    meta["last_received_at"] = last_received_at
    sl._write_meta(directory, meta)
    return directory


def _fresh_source(source_id: str) -> tuple[Path, dict]:
    directory = sl.source_dir(source_id)
    directory.mkdir(parents=True, exist_ok=True)
    meta = sl._new_meta(
        source_id,
        scope="node",
        node_id=NODE,
        component="dfc-worker",
        instance_id="i1",
        generation=1,
    )
    return directory, meta


def test_full_slots_reject_new_source_and_delete_nothing(tmp_path, monkeypatch):
    """256 是固定登记槽位；满了就 429，绝不为了腾位删掉还可能被重投的来源。"""
    monkeypatch.setattr(sl, "MAX_SOURCES", 3)
    kept = [
        _seed_source(f"node:nd_k{index}:dfc-worker",
                     created_at=f"2026-01-0{index + 1}T00:00:00Z")
        for index in range(3)
    ]

    directory, meta = _fresh_source("node:nd_new:dfc-worker")
    with pytest.raises(ApiError) as caught:
        sl._register_checks(directory, meta)

    assert caught.value.err == "common.rate_limited"
    assert all(path.exists() for path in kept), "保留窗口内的来源不得被删来腾位"


def test_retired_segments_survive_generation_switch(tmp_path):
    """代次关闭只是搬进 retired/，不立刻删：窗口内旧日志仍可核验。"""
    ingest(batch([entry(1, msg="gen1")]))
    ingest(batch([entry(1, msg="gen2")], generation=2))

    directory = sl.source_dir(SRC)
    meta = sl.load_source(SRC)
    marker = meta["closed_generations"][-1]
    assert marker["generation"] == 1 and marker["reason"] == "generation_switch"
    assert marker["replaced_by"] == 2
    assert marker["segments"], "旧代次分段应登记在关闭标记里"
    for item in marker["segments"]:
        assert (directory / "retired" / item["name"]).exists()
    assert meta["retired_bytes"] == marker["retired_bytes"] > 0
    # 当前代次读不到旧内容，旧代次重投也不再接收
    page = sl.read_page(SRC, after=0, limit=100)
    assert [item["msg"] for item in page["items"]] == ["gen2"]
    with pytest.raises(ApiError) as caught:
        ingest(batch([entry(2, msg="late-old")], generation=1))
    assert caught.value.err == "log.cursor_expired"


def test_restart_in_same_slot_takes_over_from_dead_writer():
    """同一槽位换实例：旧写者进程已死时，同代次允许接管且来源数不增长。

    旧规则是"换实例一律 cursor_expired"，结果是每次重启后组件日志来源上的
    instance_id 仍停在上一个进程，前端组件日志页永远显示"进程标识不一致"。
    新规则：旧实例的 pid 已不存在 ⇒ 视为重启接管；旧 pid 仍活着 ⇒ 仍拒绝并发写。
    """
    old_slot, new_slot = "api@node-1:199999", "api@node-1:188888"
    assert sl.control_source_id("dfc-api", old_slot) == sl.control_source_id("dfc-api", new_slot)
    source = sl.control_source_id("dfc-api", old_slot)

    run(sl.append_control_batch(source_id=source, component="dfc-api",
                                instance_id=old_slot, generation=1,
                                entries=[entry(1, msg="before-restart")], gaps=[]))
    before = len(sl._all_metas())

    written = run(sl.append_control_batch(
        source_id=source, component="dfc-api", instance_id=new_slot, generation=1,
        entries=[entry(2, msg="after-restart")], gaps=[],
    ))
    assert written["accepted_through"] == 2
    assert len(sl._all_metas()) == before, "重启不得新增来源登记"

    meta = sl.load_source(source)
    assert meta["instance_id"] == new_slot
    assert meta["replaced_instances"] == [old_slot]
    assert meta["slot"] == source
    assert [item["msg"] for item in sl.read_page(source, after=0, limit=10)["items"]] == [
        "before-restart",
        "after-restart",
    ]

    # 新进程若显式用新代次（旧代码路径），仍按代次切换处理。
    switched = run(sl.append_control_batch(
        source_id=source, component="dfc-api", instance_id=new_slot, generation=2,
        entries=[entry(1, msg="after-generation-switch")], gaps=[],
    ))
    assert switched["source_generation"] == 2
    assert len(sl._all_metas()) == before
    meta = sl.load_source(source)
    assert meta["instance_id"] == new_slot
    assert meta["closed_generations"][-1]["reason"] == "generation_switch"
    assert [item["msg"] for item in sl.read_page(source, after=0, limit=10)["items"]] == [
        "after-generation-switch"
    ]


def test_live_writer_still_fences_a_second_instance():
    """旧实例 pid 还活着：同代次换实例必须拒绝，避免两个写者并写同一来源。"""
    import os

    live_slot = f"api@node-1:{os.getpid()}"
    other_slot = "api@node-1:199997"
    source = sl.control_source_id("dfc-api", live_slot)

    run(sl.append_control_batch(source_id=source, component="dfc-api",
                                instance_id=live_slot, generation=1,
                                entries=[entry(1, msg="live-writer")], gaps=[]))
    with pytest.raises(ApiError) as caught:
        run(sl.append_control_batch(source_id=source, component="dfc-api",
                                    instance_id=other_slot, generation=1,
                                    entries=[entry(2, msg="second-writer")], gaps=[]))
    assert caught.value.err == "log.cursor_expired"
    meta = sl.load_source(source)
    assert meta["instance_id"] == live_slot
    assert [item["msg"] for item in sl.read_page(source, after=0, limit=10)["items"]] == [
        "live-writer"
    ]


def test_closed_generation_markers_are_capped():
    for generation in range(1, 12):
        ingest(batch([entry(1, msg=f"gen{generation}")], generation=generation))
    meta = sl.load_source(SRC)
    assert len(meta["closed_generations"]) == sl.MAX_CLOSED_GENERATIONS
    assert meta["retired_bytes"] == sum(
        item["retired_bytes"] for item in meta["closed_generations"]
    )


def test_gc_removes_only_expired_retired_segments(tmp_path):
    import os

    ingest(batch([entry(1, msg="gen1")]))
    ingest(batch([entry(1, msg="gen2")], generation=2))
    directory = sl.source_dir(SRC)
    meta = sl.load_source(SRC)
    names = [item["name"] for item in meta["closed_generations"][-1]["segments"]]
    assert names

    recent = sl._now()
    sl._gc_retired(directory, meta, recent)
    assert all((directory / "retired" / name).exists() for name in names), "窗口内不清理"

    expired = (recent - timedelta(seconds=sl.RETENTION_SECONDS + 60)).timestamp()
    for name in names:
        os.utime(directory / "retired" / name, (expired, expired))
    sl._gc_retired(directory, meta, recent)

    assert not any((directory / "retired" / name).exists() for name in names)
    assert meta["closed_generations"] == []
    assert "retired_bytes" not in meta


def test_control_source_id_ignores_pid_so_restarts_do_not_grow_sources(monkeypatch):
    """同一组件同一主机重启后必须复用同一个来源登记（pid 不参与登记身份）。

    现象：`<role>@<host>:<pid>` 当登记身份时，每次重启新增一个来源，256 个上限被
    历史 pid 型来源占满，之后新来源一律 429「日志来源登记已达上限」。
    """
    monkeypatch.setattr(sl, "MAX_SOURCES", 2)
    other = _seed_source("node:nd_other:dfc-worker", created_at="2026-01-01T00:00:00Z")
    first = sl.control_source_id("dfc-worker", "worker@node-1:1234")
    second = sl.control_source_id("dfc-worker", "worker@node-1:987654")
    assert first == second, "pid 变了登记身份必须不变"
    assert first.endswith("worker@node-1")
    assert "1234" not in first and "987654" not in first
    directory = None
    for source_id in (first, second):
        directory, meta = _fresh_source(source_id)
        sl._register_checks(directory, meta)  # 重启后再登记不得 rate_limited
    assert other.exists(), "同一控制源重启不应挤掉其他来源"
    assert directory is not None and directory.exists()


def test_generation_switch_persists_closed_cursor_before_rejecting_old_sequences():
    """换代次的「关闭」必须立刻落盘，否则写者读到旧游标、重编号位移为 0。

    线上实况：api 的 sink 换代次后提交 12468.. 被 ``common.bad_param 序列不连续``
    拒绝，而磁盘 meta 仍是旧代次的 ``accepted_through=12467``；写者每轮读到的
    还是旧游标，``resume_after`` 位移为 0、原样重发、再被拒，形成永久失败循环。
    这里锁住两点：拒绝时磁盘已归零到新代次；随后 1-based 重发能立即成功。
    """
    source = sl.control_source_id("dfc-api", "api@gen-close:1")
    run(sl.append_control_batch(
        source_id=source, component="dfc-api", instance_id="api@gen-close:1",
        generation=1, entries=[entry(seq) for seq in range(1, 11)], gaps=[],
    ))

    with pytest.raises(ApiError) as caught:
        run(sl.append_control_batch(
            source_id=source, component="dfc-api", instance_id="api@gen-close:1",
            generation=2, entries=[entry(11)], gaps=[],
        ))
    assert "序列不连续" in str(caught.value)

    meta = sl.load_source(source)
    assert meta["generation"] == 2, "关闭代次本身要生效"
    assert meta["accepted_through"] == 0, "关闭必须落盘，不能只改内存"
    assert meta["closed_generations"][-1]["reason"] == "generation_switch"

    resumed = run(sl.append_control_batch(
        source_id=source, component="dfc-api", instance_id="api@gen-close:1",
        generation=2, entries=[entry(1)], gaps=[],
    ))
    assert resumed["accepted_through"] == 1, "1-based 重发必须被接收"


def test_meta_write_is_atomic_and_keeps_previous_state(monkeypatch):
    """meta.json 必须原子替换：写一半或写失败都不能破坏已确认游标。"""
    seed_control([entry(1)])
    directory = sl.source_dir(CTRL)
    meta_path = directory / "meta.json"
    before = meta_path.read_bytes()
    real = sl._atomic_write

    def broken(path, payload):
        if path.name == "meta.json":
            raise OSError("模拟磁盘写满")
        real(path, payload)

    monkeypatch.setattr(sl, "_atomic_write", broken)
    with pytest.raises(OSError):
        seed_control([entry(2)])

    assert meta_path.read_bytes() == before, "旧 meta 必须原样保留"
    assert not list(directory.glob("*.tmp")), "失败后不得残留临时文件"

    monkeypatch.setattr(sl, "_atomic_write", real)
    result = seed_control([entry(2)])
    assert result["accepted_through"] == 2, "重试要能基于旧 meta 继续提交"
