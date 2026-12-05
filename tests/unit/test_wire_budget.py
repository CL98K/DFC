"""wire 消息预算（`max_wire_message_bytes`）：冻结值、真实字节数、启动/发布核验。

设计依据：

- `docs/design/接口契约.md:1369`：业务 payload > 8 MiB，或 payload + 规范 envelope + 有界
  headers 超过**冻结的** `max_wire_message_bytes`，或 broker/stream 有效上限更小
  → 400 `setting.block_too_large`；**wire 预算、broker 及 stream 限制须在启动/发布核验**，
  不能只校验 `block_bytes_mb`。
- `docs/design/数织云DFC架构设计.md:3617`：冻结 `max_payload_bytes=8388608` 与
  `max_wire_message_bytes`（后者须至少容纳 payload + 规范 envelope + 有界 headers）；
  部署 broker 的 `max_payload` 与 stream 限制须同时不小于 wire 上限，配置不匹配拒绝启动/发布。

本文件的判据是「按真实字节算」：期望值不写死常量，而是把 nats-py 自己的发布编码器
（`Client._send_publish` → `pub_cmd`/`hpub_cmd`）当参照物逐字节对齐；再覆盖 payload 恰好
8 MiB 通过、8 MiB + 1 字节拒绝、信封/headers/subject 把整条顶过限、预算配得比 payload
还小属配置非法，以及 broker/stream 上限的启动/发布核验。
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from dfc.runtime.transport.local_backend import LocalBus
from dfc.runtime.transport.protocol import (
    MAX_CONTROL_LINE_BYTES,
    MAX_HEADER_BYTES,
    MAX_PAYLOAD_BYTES,
    MAX_WIRE_MESSAGE_BYTES,
    TransportError,
    check_wire_budget,
    encode_headers,
    header_block_bytes,
    subject_for,
    validate_wire_budget,
    verify_backend_limit,
    wire_bytes,
)

EXEC = "exe_test_wire_01"
STEP = "step_load"
EDGE = "edge_main"


def run(coro_factory):
    """与 tests/unit/test_runtime_transport.py 同样的 Windows 事件循环处理。"""
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro_factory())


@pytest.fixture()
def bus(tmp_path):
    return LocalBus(tmp_path / "bus", warn=False)


def env_headers(**extra) -> dict[str, str]:
    """一条真实块的规范 envelope（header 块），值走 `encode_headers` 的 JSON 口径。"""
    base = {
        "execution_id": EXEC,
        "step_id": STEP,
        "edge_id": EDGE,
        "chunk_id": "chunk_0001",
        "kind": "CHUNK",
        "payload_sha256": "a" * 64,
        "rows": 1000,
    }
    base.update(extra)
    return encode_headers(base)


# ---- 1. wire 字节按 nats-py 的真实编码算 ---------------------------------
async def _nats_py_wire_bytes(subject: str, payload: bytes, headers: dict[str, str] | None) -> int:
    """参照物：让 nats-py 自己编码一条消息，数它实际排进发送队列的字节。

    `Client._send_publish` 把 `PUB`/`HPUB` 命令追加进 `self._pending`，不依赖连接状态，
    所以不需要真机 broker 也能拿到「服务端将看到的整条消息」的字节数。
    """
    from nats.aio.client import Client

    client = Client()
    await client._send_publish(subject, "", payload, len(payload), headers)
    return sum(len(chunk) for chunk in client._pending)


def test_wire_bytes_match_nats_py_encoder():
    """`wire_bytes` 必须与 nats-py 逐字节一致（含 headers 的 HPUB 与不带 headers 的 PUB）。"""
    subject = subject_for(EXEC, STEP, EDGE)
    cases = [
        (b"", None),
        (b"x" * 1000, None),
        (b"row,row,row", env_headers()),
        (b"x" * 70000, env_headers()),
    ]

    async def scenario():
        for payload, headers in cases:
            assert wire_bytes(subject, payload, headers) == await _nats_py_wire_bytes(
                subject, payload, headers
            ), f"payload={len(payload)}B headers={bool(headers)}"

    run(scenario)


def test_header_block_bytes_is_the_nats_py_header_block():
    """header 块 = `NATS/1.0` + CRLF + 每字段 `k: v` + CRLF + 结尾 CRLF，无 headers 时为空。"""
    assert header_block_bytes(None) == 0
    assert header_block_bytes({}) == 0
    headers = env_headers()
    expected = 8 + 2 + 2  # "NATS/1.0" + CRLF + 结尾 CRLF
    for key, value in headers.items():
        expected += len(key) + 2 + len(value) + 2
    assert header_block_bytes(headers) == expected
    # 带非 ASCII 值时按 UTF-8 字节数算，不按字符数算
    assert header_block_bytes({"k": "中"}) == 8 + 2 + 2 + 1 + 2 + 3 + 2


# ---- 2. 冻结预算自身 -----------------------------------------------------
def test_frozen_wire_budget_formula():
    """冻结值由三块组成，且 payload 部分就是设计写的 8388608 字节。"""
    assert MAX_PAYLOAD_BYTES == 8388608 == 8 * 1024 * 1024
    assert MAX_HEADER_BYTES == 65536
    assert MAX_CONTROL_LINE_BYTES == 4096
    assert MAX_WIRE_MESSAGE_BYTES == MAX_CONTROL_LINE_BYTES + MAX_HEADER_BYTES + MAX_PAYLOAD_BYTES
    assert validate_wire_budget() == MAX_WIRE_MESSAGE_BYTES


def _headers_of_size(size: int) -> dict[str, str]:
    """构造序列化后恰好 `size` 字节的 headers（一个字段，键 1 字节）。"""
    # 固定开销：preamble 8 + 开头 CRLF 2 + 结尾 CRLF 2；每个字段：键 + ": " + 值 + CRLF
    fixed = len("NATS/1.0") + 2 + 2
    value_len = size - fixed - 1 - 2 - 2
    assert value_len > 0
    headers = {"k": "v" * value_len}
    assert header_block_bytes(headers) == size
    return headers


def test_frozen_budget_covers_worst_case_message():
    """满额 payload + 满额 headers + 最长控制行必须仍在冻结预算之内（设计:3617 的要求）。"""
    headers = _headers_of_size(MAX_HEADER_BYTES)
    # subject 占到控制行上限附近（NATS 对 subject 长度没有独立上限，只受 max_control_line 约束）
    subject = "dfc.exec." + "e" * (MAX_CONTROL_LINE_BYTES - 60) + ".step.edge"
    payload = b"x" * MAX_PAYLOAD_BYTES
    total = check_wire_budget(subject, payload, headers)
    assert total <= MAX_WIRE_MESSAGE_BYTES
    assert total >= MAX_PAYLOAD_BYTES + MAX_HEADER_BYTES


# ---- 3. 8 MiB 边界（payload 单品） ---------------------------------------
def test_payload_exactly_8mib_accepted(bus):
    """恰好 8 MiB 的 payload 必须能发：这是设计给的首发硬上限。"""
    subject = subject_for(EXEC, STEP, EDGE)
    payload = b"x" * MAX_PAYLOAD_BYTES

    async def scenario():
        await bus.provision(EXEC, [subject])
        assert await bus.publish(subject, payload) == 1

    run(scenario)


def test_payload_8mib_plus_one_byte_rejected(bus):
    """超 1 字节就拒绝，且错误分类仍是既有的 `payload_too_large`。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"x" * (MAX_PAYLOAD_BYTES + 1))
        assert excinfo.value.kind == "payload_too_large"
        assert str(MAX_PAYLOAD_BYTES) in (excinfo.value.detail or "")

    run(scenario)


def test_payload_check_happens_before_headers(bus):
    """payload 超限时先报 `payload_too_large`（不被 headers 的 wire 判定掩盖）。"""
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        await bus.provision(EXEC, [subject])
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"x" * (MAX_PAYLOAD_BYTES + 1), headers={"kind": "CHUNK"})
        assert excinfo.value.kind == "payload_too_large"

    run(scenario)


# ---- 4. 信封/headers 把整条顶过 wire 上限 --------------------------------
def test_envelope_headers_push_message_over_wire_budget(bus):
    """payload 合法（8 MiB）+ 规范 envelope + headers，整条仍可能超限 → `wire_too_large`。

    这里用部署侧更小的有效上限来证明判据是「整条」，而不是只看 payload：把上限设在
    8 MiB（= 旧实现里 stream `max_msg_size` 的错误取值），8 MiB payload 加信封必然超。
    """
    subject = subject_for(EXEC, STEP, EDGE)
    payload = b"x" * MAX_PAYLOAD_BYTES
    headers = env_headers()

    with pytest.raises(TransportError) as excinfo:
        check_wire_budget(subject, payload, headers, budget=MAX_PAYLOAD_BYTES)
    assert excinfo.value.kind == "wire_too_large"
    assert "payload" in (excinfo.value.detail or "")


def test_long_subject_can_exceed_frozen_budget(bus):
    """subject 没有独立上限，长 subject 会吃掉控制行预算 —— 必须由 wire 判定兜住。"""
    subject = "dfc.exec." + "e" * (MAX_CONTROL_LINE_BYTES + 200) + ".step.edge"
    payload = b"x" * MAX_PAYLOAD_BYTES
    headers = _headers_of_size(MAX_HEADER_BYTES)

    with pytest.raises(TransportError) as excinfo:
        check_wire_budget(subject, payload, headers)
    assert excinfo.value.kind == "wire_too_large"
    assert "subject" in (excinfo.value.detail or "")


def test_wire_too_large_is_transport_kind_not_http_code():
    """`wire_too_large` 是传输层分类，不能混进 `dfc/common/errors.py` 的 HTTP 错误码表。"""
    from dfc.common.errors import ERR_SPEC

    assert "wire_too_large" not in ERR_SPEC
    assert "wire_budget_mismatch" not in ERR_SPEC
    # 对外仍复用既有的 400 码（表不动）
    assert ERR_SPEC["setting.block_too_large"][0] == 400


# ---- 5. 预算配得比 payload 还小 = 配置非法 -------------------------------
def test_budget_smaller_than_payload_is_invalid_configuration():
    """wire 预算容不下 payload + 信封 + headers 不是「更严」，而是配置非法。"""
    required = MAX_CONTROL_LINE_BYTES + MAX_HEADER_BYTES + MAX_PAYLOAD_BYTES

    with pytest.raises(TransportError) as excinfo:
        validate_wire_budget(max_wire_message_bytes=MAX_PAYLOAD_BYTES)
    assert excinfo.value.kind == "wire_budget_invalid"

    with pytest.raises(TransportError) as excinfo:
        validate_wire_budget(max_wire_message_bytes=required - 1)
    assert excinfo.value.kind == "wire_budget_invalid"

    assert validate_wire_budget(max_wire_message_bytes=required) == required

    with pytest.raises(TransportError) as excinfo:
        validate_wire_budget(max_payload_bytes=0)
    assert excinfo.value.kind == "wire_budget_invalid"


# ---- 6. 部署侧上限核验（启动/发布共用） ----------------------------------
def test_verify_backend_limit_matrix():
    """broker/stream 上限必须不小于冻结预算；拿不到上限也算核验失败（不许猜默认值）。"""
    assert verify_backend_limit(16 * 1024 * 1024, what="broker max_payload") == 16 * 1024 * 1024
    assert verify_backend_limit(MAX_WIRE_MESSAGE_BYTES, what="stream max_msg_size") == (
        MAX_WIRE_MESSAGE_BYTES
    )
    # -1 是 JetStream 的「无限制」约定
    assert verify_backend_limit(-1, what="stream max_msg_size") == MAX_WIRE_MESSAGE_BYTES

    with pytest.raises(TransportError) as excinfo:
        verify_backend_limit(1024 * 1024, what="broker max_payload", where="nats://x:4222")
    assert excinfo.value.kind == "wire_budget_mismatch"
    assert "1048576" in (excinfo.value.detail or "")

    with pytest.raises(TransportError) as excinfo:
        verify_backend_limit(MAX_WIRE_MESSAGE_BYTES - 1, what="stream max_msg_size")
    assert excinfo.value.kind == "wire_budget_mismatch"

    with pytest.raises(TransportError) as excinfo:
        verify_backend_limit(None, what="broker max_payload")
    assert excinfo.value.kind == "wire_budget_mismatch"


# ---- 7. NATS 启动核验：broker max_payload --------------------------------
class _StubConn:
    """nats-py 连接的最小替身：只暴露启动核验要读的 `max_payload`。"""

    is_closed = False

    def __init__(self, max_payload=None):
        if max_payload is not None:
            self.max_payload = max_payload

    def jetstream(self):
        return SimpleNamespace()


def _patch_connect(monkeypatch, conn):
    import nats

    async def fake_connect(**kwargs):
        return conn

    monkeypatch.setattr(nats, "connect", fake_connect)


def test_connect_rejects_broker_max_payload_below_wire_budget(monkeypatch, caplog):
    """broker 默认 `max_payload` 只有 1 MB → 必须拒绝启动，不许降级继续。"""
    from dfc.runtime.transport import nats_backend

    _patch_connect(monkeypatch, _StubConn(1024 * 1024))
    bus = nats_backend.NatsBus("nats://stub:4222")

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus._connect()
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "broker max_payload" in excinfo.value.message

    with caplog.at_level("ERROR", logger="dfc.runtime.transport.nats_backend"):
        run(scenario)
    assert any("max_payload" in record.getMessage() for record in caplog.records)


def test_connect_rejects_broker_without_max_payload(monkeypatch):
    """拿不到 `max_payload` 同样拒绝：不能以默认值推断含 headers 的消息可用。"""
    from dfc.runtime.transport import nats_backend

    _patch_connect(monkeypatch, _StubConn())
    bus = nats_backend.NatsBus("nats://stub:4222")

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus._connect()
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert excinfo.value.detail

    run(scenario)


def test_connect_accepts_broker_max_payload_above_budget(monkeypatch):
    """部署配置 `max_payload: 16MB` 时启动通过，有效预算仍是冻结值。"""
    from dfc.runtime.transport import nats_backend

    _patch_connect(monkeypatch, _StubConn(16 * 1024 * 1024))
    bus = nats_backend.NatsBus("nats://stub:4222")

    async def scenario():
        await bus._connect()
        assert bus._broker_max_payload == 16 * 1024 * 1024
        assert bus._effective_wire_budget() == MAX_WIRE_MESSAGE_BYTES

    run(scenario)


# ---- 8. 发布核验：stream max_msg_size ------------------------------------
class _FakeStreamInfo:
    def __init__(self, subjects, max_msg_size):
        self.config = SimpleNamespace(subjects=subjects, max_msg_size=max_msg_size)


class _FakeJetStream:
    def __init__(self, existing: _FakeStreamInfo | None = None):
        self.existing = existing
        self.added = []
        self.published = []

    async def stream_info(self, name):
        if self.existing is None:
            from nats.js.errors import NotFoundError

            raise NotFoundError
        return self.existing

    async def add_stream(self, config):
        self.added.append(config)
        return SimpleNamespace(config=config)

    async def publish(self, subject, data, headers=None):
        self.published.append((subject, data, headers))
        return SimpleNamespace(seq=len(self.published))

    async def pull_subscribe(self, subject, durable=None, stream=None):
        return SimpleNamespace(subject=subject, durable=durable, stream=stream)


def _nats_bus(*, broker=16 * 1024 * 1024, stream=None, js=None):
    from dfc.runtime.transport import nats_backend

    bus = nats_backend.NatsBus("nats://stub:4222")
    bus._nc = _StubConn(broker)
    bus._broker_max_payload = broker
    bus._js = js if js is not None else _FakeJetStream()
    bus._stream_max_msg_size = stream
    return bus


def test_new_stream_gets_wire_budget_as_max_msg_size():
    """新建 stream 的 `max_msg_size` 必须按整条 wire 设，而不是 8 MiB 的 payload 上限。"""
    bus = _nats_bus(broker=16 * 1024 * 1024)
    js = bus._js

    async def scenario():
        name = await bus._ensure_stream(EXEC)
        assert name == f"DFC_EXEC_{EXEC.upper()}"
        assert js.added[0].max_msg_size == MAX_WIRE_MESSAGE_BYTES

    run(scenario)


def test_existing_stream_with_payload_sized_limit_rejected():
    """已有 stream 的 `max_msg_size` 只有 8 MiB（旧实现的取值）→ 拒绝发布。"""
    info = _FakeStreamInfo([f"dfc.exec.{EXEC}.>"], MAX_PAYLOAD_BYTES)
    bus = _nats_bus(js=_FakeJetStream(existing=info))

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus._ensure_stream(EXEC)
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "stream max_msg_size" in excinfo.value.message

    run(scenario)


def test_existing_stream_with_big_enough_limit_accepted():
    info = _FakeStreamInfo([f"dfc.exec.{EXEC}.>"], 16 * 1024 * 1024)
    bus = _nats_bus(js=_FakeJetStream(existing=info))

    async def scenario():
        assert await bus._ensure_stream(EXEC)
        assert bus._stream_max_msg_size == 16 * 1024 * 1024

    run(scenario)


def test_provision_records_frozen_budget_and_deploy_limits():
    """manifest 里要留下「这次执行按什么上限发消息」的证据。"""
    bus = _nats_bus(broker=16 * 1024 * 1024)

    async def scenario():
        manifest = await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        config = manifest.config
        assert config["max_payload_bytes"] == MAX_PAYLOAD_BYTES
        assert config["max_wire_message_bytes"] == MAX_WIRE_MESSAGE_BYTES
        assert config["broker_max_payload"] == 16 * 1024 * 1024
        assert config["stream_max_msg_size"] == MAX_WIRE_MESSAGE_BYTES

    run(scenario)


# ---- 9. publish 走同一预算 ----------------------------------------------
def test_nats_publish_uses_wire_budget():
    """8 MiB payload（无 headers）能发；8 MiB + 1 字节仍是 `payload_too_large`。"""
    bus = _nats_bus(stream=MAX_WIRE_MESSAGE_BYTES)
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        assert await bus.publish(subject, b"x" * MAX_PAYLOAD_BYTES) == 1
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"x" * (MAX_PAYLOAD_BYTES + 1))
        assert excinfo.value.kind == "payload_too_large"

    run(scenario)


def test_nats_publish_rejects_wire_over_smaller_effective_limit():
    """有效上限被改小（如运维把 stream 限制调到 8 MiB）时，8 MiB payload + 信封 → `wire_too_large`。"""
    bus = _nats_bus(stream=MAX_PAYLOAD_BYTES)
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"x" * MAX_PAYLOAD_BYTES, headers={"kind": "CHUNK"})
        assert excinfo.value.kind == "wire_too_large"
        assert not bus._js.published  # 超限的消息一条都不许进 stream

    run(scenario)


# ---- 10. local 后端：同一预算、无 broker 核验 ----------------------------
def test_local_provision_records_budget_and_has_no_broker_limit(bus):
    """本地后端没有 broker/stream 上限可核验（docstring 说明为何豁免），但预算照样记录。"""

    async def scenario():
        manifest = await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        assert manifest.config["max_wire_message_bytes"] == MAX_WIRE_MESSAGE_BYTES
        assert manifest.config["max_payload_bytes"] == MAX_PAYLOAD_BYTES
        assert "broker_max_payload" not in manifest.config

    run(scenario)


def test_wire_budget_symbols_are_exported():
    """发布计划/启动核验要从包里直接拿到冻结预算，不用去翻内部模块。"""
    import dfc.runtime.transport as transport

    for name in (
        "MAX_WIRE_MESSAGE_BYTES",
        "MAX_CONTROL_LINE_BYTES",
        "MAX_PAYLOAD_BYTES",
        "MAX_HEADER_BYTES",
        "wire_bytes",
        "header_block_bytes",
        "check_wire_budget",
        "validate_wire_budget",
        "verify_backend_limit",
    ):
        assert name in transport.__all__, name
        assert getattr(transport, name) is not None, name


# ---- 11. 发布侧静态预算（gate.assert_frozen_wire_budget，D-071） ----------
def _snapshot(padding: int = 0) -> dict:
    """一份形状接近真实模型快照的载荷（字段足以覆盖身份/header/nodes/edges）。"""
    snapshot = {
        "schema_version": 1,
        "workspace_id": "ws_test",
        "asset_kind": "model",
        "asset_id": "mdl_wire",
        "version": "v4",
        "header": {"name": "订单清洗", "desc": "把订单金额换算成元"},
        "layout": {"cols": 3, "rows": 1},
        "nodes": [
            {"id": "n_start", "type": "start", "title": "输入订单", "sub": "kafka: orders"},
            {"id": "n_sink", "type": "sink", "title": "写出", "sub": "dwd_orders"},
        ],
        "edges": [{"id": "n_e1", "from": "n_start", "to": "n_sink", "label": ""}],
        "fingerprints": {"content": "0" * 64},
    }
    if padding:
        snapshot["padding"] = "x" * padding
    return snapshot


def test_publish_gate_accepts_snapshot_within_wire_budget():
    """预算内的快照通过，且返回的是**整条 wire** 字节数（payload + 信封 + headers）。"""
    from dfc.common import jsonx
    from dfc.services.publication import gate

    snapshot = _snapshot()
    payload = jsonx.canonical_bytes(snapshot)
    size = gate.assert_frozen_wire_budget(snapshot)
    assert size == wire_bytes(
        gate._snapshot_wire_subject(snapshot), payload, gate._snapshot_wire_headers(snapshot)
    )
    assert size <= MAX_WIRE_MESSAGE_BYTES
    assert size > len(payload)  # 信封/headers 确实算在核验里，不是只看 payload


def test_publish_gate_rejects_snapshot_over_wire_budget():
    """超预算 → 已登记的 400 `setting.block_too_large`（不新造错误码），文案可读。"""
    from dfc.common.errors import ApiError
    from dfc.services.publication import gate

    with pytest.raises(ApiError) as excinfo:
        gate.assert_frozen_wire_budget(_snapshot(padding=MAX_WIRE_MESSAGE_BYTES), where="发布冻结快照")
    err = excinfo.value
    assert err.err == "setting.block_too_large"
    assert err.http_status == 400
    assert "发布冻结快照被拒" in err.message
    assert f"{MAX_WIRE_MESSAGE_BYTES}B" in err.message


def test_publish_gate_rejects_snapshot_over_payload_limit():
    """单条 payload 就超 8 MiB 时同样落到 `setting.block_too_large`（不新造 `wire_too_large` 码）。"""
    from dfc.common.errors import ApiError
    from dfc.services.publication import gate

    with pytest.raises(ApiError) as excinfo:
        gate.assert_frozen_wire_budget(_snapshot(padding=MAX_PAYLOAD_BYTES))
    assert excinfo.value.err == "setting.block_too_large"
    assert f"超过有效上限 {MAX_WIRE_MESSAGE_BYTES}B" in excinfo.value.message


def test_publish_gate_matches_check_wire_budget_on_same_bytes():
    """发布侧核验与执行期核验用同一套字节/信封算法（同一 budget），结果必须一致。"""
    from dfc.common import jsonx
    from dfc.services.publication import gate

    snapshot = _snapshot(padding=4096)
    expected = check_wire_budget(
        gate._snapshot_wire_subject(snapshot),
        jsonx.canonical_bytes(snapshot),
        gate._snapshot_wire_headers(snapshot),
    )
    assert gate.assert_frozen_wire_budget(snapshot) == expected


def test_publish_gate_makes_no_nats_connection(monkeypatch):
    """静态核验是纯计算：通过路径和拒绝路径都不许碰 `nats.connect`。"""
    import nats

    from dfc.common.errors import ApiError
    from dfc.services.publication import gate

    calls: list[tuple] = []

    def _boom(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("发布侧静态 wire 校验不得建立 NATS 连接")

    monkeypatch.setattr(nats, "connect", _boom)
    assert gate.assert_frozen_wire_budget(_snapshot()) <= MAX_WIRE_MESSAGE_BYTES
    with pytest.raises(ApiError):
        gate.assert_frozen_wire_budget(_snapshot(padding=MAX_WIRE_MESSAGE_BYTES))
    assert calls == []


# ---- 12. 运行期读 broker/stream 的**实际返回**上限（D-071） --------------
class _TruncatingJetStream(_FakeJetStream):
    """旧 broker 会忽略/截断请求的 `max_msg_size`：`add_stream` 返回的才是实际生效值。"""

    def __init__(self, applied_max_msg_size):
        super().__init__(existing=None)
        self.applied = applied_max_msg_size

    async def add_stream(self, config):
        self.added.append(config)
        return SimpleNamespace(
            config=SimpleNamespace(subjects=config.subjects, max_msg_size=self.applied)
        )


class _LateStreamJetStream(_FakeJetStream):
    """`add_stream` 不返回配置，`stream_info` 在建流之后才读得到（新建/重连后的回退路径）。"""

    def __init__(self, max_msg_size, *, subjects, created=False):
        super().__init__(existing=None)
        self._info = _FakeStreamInfo(subjects, max_msg_size)
        self.created = created
        self.info_calls = 0

    async def stream_info(self, name):
        self.info_calls += 1
        if not self.created:
            from nats.js.errors import NotFoundError

            raise NotFoundError
        return self._info

    async def add_stream(self, config):
        self.added.append(config)
        self.created = True
        return SimpleNamespace()


class _UnknownLimitJetStream(_FakeJetStream):
    """建流既不返回配置、之后也读不到 stream：上限未知必须阻断。"""

    async def add_stream(self, config):
        self.added.append(config)
        return SimpleNamespace()


def _bus_with(*, js, broker=16 * 1024 * 1024, stream=None):
    from dfc.runtime.transport.nats_backend import NatsBus

    bus = NatsBus("nats://stub:4222")
    bus._nc = _StubConn(broker)
    bus._broker_max_payload = broker
    bus._js = js
    bus._stream_max_msg_size = stream
    return bus


def test_new_stream_rejects_limit_truncated_by_broker():
    """新建 stream 后必须读 `add_stream` 的实际返回；被截断到 8 MiB 就得拒绝。"""
    js = _TruncatingJetStream(MAX_PAYLOAD_BYTES)
    bus = _bus_with(js=js)

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "stream max_msg_size" in excinfo.value.message
        assert bus._stream_max_msg_size == MAX_PAYLOAD_BYTES

    run(scenario)


def test_new_stream_falls_back_to_stream_info_when_response_has_no_config():
    """`add_stream` 没带配置时回读 `stream_info`；读到的实际值够大就放行。"""
    js = _LateStreamJetStream(MAX_WIRE_MESSAGE_BYTES, subjects=[f"dfc.exec.{EXEC}.>"])
    bus = _bus_with(js=js)

    async def scenario():
        manifest = await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        assert js.info_calls == 2  # 一次判断是否已存在（NotFound），一次回读实际配置
        assert bus._stream_max_msg_size == MAX_WIRE_MESSAGE_BYTES
        assert manifest.config["stream_max_msg_size"] == MAX_WIRE_MESSAGE_BYTES

    run(scenario)


def test_new_stream_with_unknown_limit_is_blocked():
    """建流读不到实际配置 → fail-closed，不许拿请求值冒充部署侧上限。"""
    js = _UnknownLimitJetStream()
    bus = _bus_with(js=js)

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "读不到 stream 的实际 max_msg_size" in excinfo.value.message
        assert not js.published

    run(scenario)


def test_publish_blocks_when_stream_limit_unknown():
    """stream 上限未知（没建流/读不到）时 publish 直接阻断，消息不进 stream。"""
    bus = _nats_bus()

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject_for(EXEC, STEP, EDGE), b"{}")
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "已阻断发送" in excinfo.value.message
        assert not bus._js.published

    run(scenario)


def test_publish_rereads_broker_limit_on_reused_connection():
    """连接被复用期间 broker 换成小 `max_payload`：发送前重读实际值并阻断。"""
    bus = _nats_bus(stream=MAX_WIRE_MESSAGE_BYTES)
    bus._nc.max_payload = 1024 * 1024  # 旧缓存值仍是 16 MiB

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject_for(EXEC, STEP, EDGE), b"{}")
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "broker max_payload" in excinfo.value.message
        assert not bus._js.published

    run(scenario)


def test_provision_rereads_broker_limit_on_reused_connection():
    """建流前同样重读 broker 上限：复用连接不等于上限没变。"""
    js = _FakeJetStream(existing=_FakeStreamInfo([f"dfc.exec.{EXEC}.>"], MAX_WIRE_MESSAGE_BYTES))
    bus = _bus_with(js=js)
    bus._nc.max_payload = 1024 * 1024

    async def scenario():
        with pytest.raises(TransportError) as excinfo:
            await bus.provision(EXEC, [subject_for(EXEC, STEP, EDGE)])
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert "broker max_payload" in excinfo.value.message

    run(scenario)


def test_connect_registers_reconnect_hook(monkeypatch):
    """初次连接要把重连回调挂上，重连后才知道上限过期（否则会沿用旧 broker 的值）。"""
    import nats

    from dfc.runtime.transport.nats_backend import NatsBus

    captured: dict = {}

    async def fake_connect(**kwargs):
        captured.update(kwargs)
        return _StubConn(16 * 1024 * 1024)

    monkeypatch.setattr(nats, "connect", fake_connect)
    bus = NatsBus("nats://stub:4222")

    async def scenario():
        await bus._connect()
        assert captured["reconnected_cb"] == bus._on_reconnect

    run(scenario)


def test_reconnect_marks_limits_stale_and_rereads_actual_stream_limit():
    """重连后（可能换了 broker/stream）发送前必须回读 stream 实际上限；不足就阻断。"""
    from dfc.runtime.transport.protocol import stream_name

    js = _LateStreamJetStream(
        MAX_WIRE_MESSAGE_BYTES, subjects=[f"dfc.exec.{EXEC}.>"], created=True
    )
    bus = _nats_bus(stream=MAX_WIRE_MESSAGE_BYTES, js=js)
    bus._stream_name = stream_name(EXEC)
    subject = subject_for(EXEC, STEP, EDGE)

    async def scenario():
        assert await bus.publish(subject, b"{}") == 1
        assert not bus._stream_stale
        await bus._on_reconnect()
        assert bus._stream_stale
        # 重连后对端 stream 的实际上限只有 8 MiB：回读后必须拒绝，而不是沿用旧的 8.45 MB。
        js._info = _FakeStreamInfo([f"dfc.exec.{EXEC}.>"], MAX_PAYLOAD_BYTES)
        with pytest.raises(TransportError) as excinfo:
            await bus.publish(subject, b"{}")
        assert excinfo.value.kind == "wire_budget_mismatch"
        assert bus._stream_max_msg_size == MAX_PAYLOAD_BYTES
        assert not bus._stream_stale
        assert len(bus._js.published) == 1  # 被拦截的那条没进 stream

    run(scenario)
