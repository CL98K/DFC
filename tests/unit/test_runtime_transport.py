"""块传输（transport）单测 —— 只覆盖本机能真正验证的 local 后端。

为什么只测 local：本机没有 nats-server（4222 无监听），nats 路径无法真机验证。
这里用 local 后端把 `Bus` 契约的语义钉死（多消费组独立位点、重放、EOF、cleanup），
nats 后端复用同一份契约，真实 broker 验证留待部署环境（见最终报告「未验证项」）。
"""

from __future__ import annotations

import asyncio
import json

import pytest

from dfc.runtime.transport.factory import build_bus, bus_kind
from dfc.runtime.transport.local_backend import DEV_ONLY_WARNING, LocalBus
from dfc.runtime.transport.protocol import (
    TransportError,
    decode_headers,
    durable_name,
    encode_headers,
    parse_subject,
    subject_for,
)

EXEC = "exe_test_0001"
STEP = "step_load"
EDGE = "edge_main"


def run(coro_factory):
    """与 tests/support.py 同样的 Windows 事件循环处理，避免 psycopg/asyncio 局限。"""
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro_factory())


@pytest.fixture()
def bus(tmp_path):
    return LocalBus(tmp_path / "bus", warn=False)


def collect(gen):
    """把 async 生成器收成 list，避免每个用例重复样板。"""
    out = []

    async def _drain():
        async for item in gen:
            out.append(item)
        return out

    return _drain()


# ---- 命名与编码 ---------------------------------------------------------
def test_subject_naming_roundtrip():
    subject = subject_for(EXEC, STEP, EDGE)
    assert subject == f"dfc.exec.{EXEC}.{STEP}.{EDGE}"
    assert parse_subject(subject) == (EXEC, STEP, EDGE)


@pytest.mark.parametrize("bad", ["dfc.exec.x.y", "dfc.stream.a.b.c", "dfc.exec.a.b.c.d"])
def test_subject_rejects_bad_shape(bad):
    with pytest.raises(TransportError) as excinfo:
        parse_subject(bad)
    assert excinfo.value.kind == "bad_subject"


def test_subject_rejects_dot_injection():
    """含 `.` 的标识会串边（§8.4），必须拒绝而不是悄悄拼进去。"""
    with pytest.raises(TransportError) as excinfo:
        subject_for(EXEC, "step.a", EDGE)
    assert excinfo.value.kind == "bad_subject"


def test_headers_roundtrip():
    encoded = encode_headers({"epoch": 3, "kind": "DATA", "trace_id": "t" * 32})
    assert all(isinstance(k, str) and isinstance(v, str) for k, v in encoded.items())
    assert decode_headers(encoded) == {"epoch": 3, "kind": "DATA", "trace_id": "t" * 32}


def test_durable_name_is_nats_safe():
    name = durable_name("step.load", "edge-1")
    assert name == "dfc_step_load_edge_1"


# ---- 工厂 ---------------------------------------------------------------
def test_factory_defaults_to_local_with_warning(monkeypatch, tmp_path):
    monkeypatch.delenv("DFC_BUS", raising=False)
    monkeypatch.setenv("DFC_BUS_DIR", str(tmp_path / "b"))
    assert bus_kind() == "local"
    assert isinstance(build_bus(), LocalBus)


def test_factory_unknown_kind_rejected(monkeypatch):
    monkeypatch.setenv("DFC_BUS", "kafka")
    with pytest.raises(TransportError) as excinfo:
        build_bus()
    assert excinfo.value.kind == "bad_backend"


def test_local_bus_warns_dev_only(tmp_path, caplog):
    """警告不能只在 factory 里打：直接 new LocalBus 也必须看得见。"""
    import logging

    with caplog.at_level(logging.WARNING):
        LocalBus(tmp_path / "bus", warn=True)
    assert any(DEV_ONLY_WARNING in rec.message for rec in caplog.records)


# ---- 发布 / 消费 / 位点 -------------------------------------------------
def test_publish_consume_roundtrip(bus):
    async def scenario():
        manifest = await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        subject = manifest.subjects[0]
        seqs = [await bus.publish(subject, b"a", headers={"kind": "DATA"}) for _ in range(3)]
        assert seqs == [1, 2, 3]
        got = await collect(bus.consume(subject, "grp_a"))
        assert [g[0] for g in got] == [1, 2, 3]
        assert [g[1] for g in got] == [b"a", b"a", b"a"]
        assert got[0][2]["kind"] == "DATA"

    run(scenario)


def test_two_groups_have_independent_offsets(bus):
    """两个消费组互不影响：这是 §8.4 里「每条入边一个 durable」的前提。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        for i in range(4):
            await bus.publish(subject, f"m{i}".encode())
        first = await collect(bus.consume(subject, "grp_a"))
        assert len(first) == 4
        assert await bus.group_offset(subject, "grp_b") == 0
        second = await collect(bus.consume(subject, "grp_b"))
        assert len(second) == 4

    run(scenario)


def test_offset_resume(bus):
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        for i in range(5):
            await bus.publish(subject, f"m{i}".encode())
        head = await collect(bus.consume(subject, "grp", batch=2))
        assert [g[0] for g in head] == [1, 2]
        assert await bus.group_offset(subject, "grp") == 2
        tail = await collect(bus.consume(subject, "grp"))
        assert [g[0] for g in tail] == [3, 4, 5]

    run(scenario)


def test_replay_does_not_advance_offset(bus):
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        for i in range(3):
            await bus.publish(subject, f"m{i}".encode())
        await collect(bus.consume(subject, "grp"))
        assert await bus.group_offset(subject, "grp") == 3
        replay = await collect(bus.consume(subject, "grp", from_seq=2))
        assert [g[0] for g in replay] == [2, 3]
        assert await bus.group_offset(subject, "grp") == 3

    run(scenario)


def test_publish_unknown_subject_rejected(bus):
    async def scenario():
        await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject_for(EXEC, STEP, "edge_ghost"), b"x")
        assert excinfo.value.kind in {"unknown_subject", "bus_missing"}

    run(scenario)


def test_publish_payload_too_large_rejected(bus):
    from dfc.runtime.transport.protocol import MAX_PAYLOAD_BYTES

    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"x" * (MAX_PAYLOAD_BYTES + 1))
        assert excinfo.value.kind == "payload_too_large"

    run(scenario)


# ---- EOF 语义 -----------------------------------------------------------
def test_eof_requires_both_marker_and_offset(bus):
    """EOF = 「EOF 标记已发布」且「本组已读到它」；只发布不消费不算读完（§8.2.4）。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        await bus.publish(subject, b"row", headers={"kind": "DATA"})
        assert await bus.eof(subject, "grp") is False
        await bus.publish(subject, b"", headers={"kind": "EOF"})
        assert await bus.eof(subject, "grp") is False  # 标记有了，位点没到
        got = await collect(bus.consume(subject, "grp", follow=True, idle_timeout=0.01))
        assert [g[2]["kind"] for g in got] == ["DATA", "EOF"]
        assert await bus.eof(subject, "grp") is True

    run(scenario)


def test_consume_without_eof_returns_when_drained(bus):
    """follow=False 读到末尾就返回：短暂空闲不能被当成 EOF，也不能无限挂住（§8.2.4）。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        await bus.publish(subject, b"only")
        got = await collect(bus.consume(subject, "grp"))
        assert len(got) == 1
        assert await bus.eof(subject, "grp") is False

    run(scenario)


def test_gap_is_explicit_failure(bus):
    """保留期缺口必须显式失败，不能跳过（§8.5/§8.16 序号补偿）。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        await bus.publish(subject, b"m1")
        await bus.publish(subject, b"m2")
        await bus.publish(subject, b"m3")
        # 模拟保留期裁剪：删掉中间的 seq=2，后面还有 seq=3 → 可判定的缺口
        bin_path, hdr_path = bus._record_paths(EXEC, subject, 2)
        bin_path.unlink()
        hdr_path.unlink()
        with pytest.raises(TransportError) as excinfo:
            await collect(bus.consume(subject, "grp", from_seq=1))
        assert excinfo.value.kind == "bus_gap"

    run(scenario)


# ---- 生命周期 -----------------------------------------------------------
def test_provision_is_idempotent_and_adds_subjects(bus):
    first = subject_for(EXEC, STEP, EDGE)
    second = subject_for(EXEC, "step_sink", "edge_in")

    async def scenario():
        m1 = await bus.provision(EXEC, [first])
        m2 = await bus.provision(EXEC, [first])
        assert m1.generation == m2.generation
        m3 = await bus.provision(EXEC, [first, second])
        assert m3.generation == m1.generation + 1
        assert set(m3.subjects) == {first, second}

    run(scenario)


def test_provision_rejects_foreign_subject(bus):
    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.provision(EXEC, [subject_for("exe_other", STEP, EDGE)])
        assert excinfo.value.kind == "bad_subject"

    run(scenario)


def test_cleanup_makes_bus_unusable(bus):
    """执行结束后不能还能消费：否则残留数据会被下一个 epoch 当成自己的块。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        await bus.publish(subject, b"m1")
        await bus.cleanup(EXEC)
        with pytest.raises(TransportError) as excinfo:
            await collect(bus.consume(subject, "grp"))
        assert excinfo.value.kind in {"bus_cleaned", "bus_missing"}
        with pytest.raises(TransportError):
            await bus.publish(subject, b"m2")
        # eof() 也拒绝作答：返回 False 会被上层当成「还没结束」而无限等待。
        with pytest.raises(TransportError) as excinfo:
            await bus.eof(subject, "grp")
        assert excinfo.value.kind == "bus_cleaned"

    run(scenario)


def test_manifest_roundtrip(bus):
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        manifest = await bus.provision(EXEC, [subject])
        payload = json.loads(json.dumps(manifest.to_json()))
        assert payload["backend"] == "local"
        assert payload["subjects"] == [subject]
        again = type(manifest).from_json(payload)
        assert again == manifest
        assert again.config_hash() == manifest.config_hash()

    run(scenario)


def test_persistence_across_instances(tmp_path):
    """磁盘持久：换一个 LocalBus 实例（等价于进程重启）位点仍在。"""
    root = tmp_path / "bus"
    subject = subject_for(EXEC, STEP, EDGE)

    async def first_writer():
        bus = LocalBus(root, warn=False)
        await bus.provision(EXEC, [subject])
        for i in range(3):
            await bus.publish(subject, f"m{i}".encode())
        got = await collect(bus.consume(subject, "grp", batch=1))
        assert len(got) == 1
        await bus.close()

    async def second_reader():
        bus = LocalBus(root, warn=False)
        assert await bus.group_offset(subject, "grp") == 1
        got = await collect(bus.consume(subject, "grp"))
        assert [g[0] for g in got] == [2, 3]
        await bus.close()

    run(first_writer)
    run(second_reader)

# ---------------------------------------------------------------------------
# NATS 种子列表（DFC_NATS_URL 逗号分隔）
# ---------------------------------------------------------------------------


def test_servers_splits_comma_seed_list(monkeypatch):
    """设计 §3.1：`DFC_NATS_URL` 是逗号分隔种子列表，nats-py 只吃地址列表。"""
    from dfc.runtime.transport import nats_backend

    monkeypatch.setenv("DFC_NATS_URL", "nats://10.0.0.1:4222, nats://10.0.0.2:4222 ,,")
    assert nats_backend._servers() == ["nats://10.0.0.1:4222", "nats://10.0.0.2:4222"]


def test_servers_defaults_when_unset(monkeypatch):
    from dfc.runtime.transport import nats_backend

    monkeypatch.delenv("DFC_NATS_URL", raising=False)
    assert nats_backend._servers() == [nats_backend.DEFAULT_NATS_URL]


def test_bus_keeps_raw_url_and_splits_servers(monkeypatch):
    """`url` 保留原串（报错文案要能看出配的是什么），`servers` 才是连接用列表。"""
    from dfc.runtime.transport import nats_backend

    monkeypatch.setenv("DFC_NATS_URL", "nats://a:4222,nats://b:4222")
    bus = nats_backend.NatsBus()
    assert bus.url == "nats://a:4222,nats://b:4222"
    assert bus.servers == ["nats://a:4222", "nats://b:4222"]
