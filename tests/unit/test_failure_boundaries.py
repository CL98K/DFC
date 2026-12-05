"""失败边界单测（D-229 / D-210 / D-160 §3.3）。

覆盖可在本机注入、且**尚未**由集成用例锁定的边界。已有的
`tests/integration/test_exec_failure_boundary.py` 已覆盖：派工期资源输入失败、PG COMMIT
丢响应→unknown、commit_unknown 幂等、业务错误不标 unknown、sink 超时（真实
`asyncio.wait_for` + 挂起 worker）、sink 成功、失败审计。这里只补纯单测点：

1. `runner.call_with_retry` 的重试分类矩阵（可重试/不可重试、backoff 耗尽、空 backoff、
   sleep 与 on_retry 的调用时机）——不依赖 DB 或真实连接器；
2. `StepRunner._write_sink` 的「写回声明 0 行而块非空」→ `unknown` 且不重试；
3. `materialize` 的 ENOSPC / 内存不足失败文案脱敏（不含路径、errno 文本、异常类名）；
4. NATS `publish` 的 PubAck 丢失 → `nats_publish_failed` / outcome=unknown / 有界重试；
5. D-210 prepared 收据：事件 id 确定性、URL 拼法、超 16 KiB 拒收、缺配置不伪造收据。

无法在本机注入、只能在报告里列明的项：真实 broker 的 PubAck 丢失（需真实 NATS
broker，此处用假 transport 只验证客户端重试与分类）、真实 ENOSPC（用限额目录/0 字节
tmpfs 在 Windows 不可移植，改用 monkeypatch 注入 OSError）、子进程 OOM、Windows 多进程
mmap。详见交付报告。
"""

from __future__ import annotations

import errno
import json

import pytest

import support

from dfc.common.errors import ApiError
from dfc.runtime.connectors.base import ConnError, WriteStats
from dfc.runtime.resources import codec
from dfc.runtime.resources import materialize as mat
from dfc.runtime.step import runner
from dfc.runtime.step.plan import ChunkLimits, SinkPlan, StepPlan
from dfc.runtime.transport import nats_backend
from dfc.runtime.transport.protocol import TransportError
from dfc.runtime.worker import prepared_report as prepared
from dfc.runtime.resources.execution_inputs import StagedTarget

from types import SimpleNamespace


# --------------------------------------------------------------------------- #
# 脚手架
# --------------------------------------------------------------------------- #
class _Worker:
    """同步执行的 worker：把 fn 直接跑一遍（与真实 `_SyncWorker` 的契约一致）。"""

    async def call(self, fn, *args, **kwargs):
        return fn(*args, **kwargs)


def _network(message: str = "断网") -> ConnError:
    return ConnError("network", message)


# --------------------------------------------------------------------------- #
# 1. call_with_retry 分类矩阵
# --------------------------------------------------------------------------- #
def test_call_with_retry_returns_value() -> None:
    calls = {"n": 0}

    def work() -> str:
        calls["n"] += 1
        return "ok"

    async def body() -> None:
        result = await runner.call_with_retry(
            _Worker(), work, action="读", backoff=()
        )
        assert result == "ok"
        assert calls["n"] == 1

    support.run(body)


def test_call_with_retry_non_retryable_raises_once() -> None:
    """`unknown` / `business` 等不可重试类别：一次就上抛，绝不重试。"""
    calls = {"n": 0}
    retried: list[int] = []

    def work() -> None:
        calls["n"] += 1
        raise ConnError("business", "目标端拒绝")

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner.call_with_retry(
                _Worker(),
                work,
                action="写",
                backoff=(0.0, 0.0),
                on_retry=lambda attempt, exc: retried.append(attempt),
            )
        assert caught.value.kind == "business"
        assert caught.value.retryable is False
        assert calls["n"] == 1
        assert retried == []

    support.run(body)


def test_call_with_retry_empty_backoff_single_attempt() -> None:
    """空 backoff：可重试错误也没有重试额度，首次即抛。"""
    calls = {"n": 0}

    def work() -> None:
        calls["n"] += 1
        raise _network()

    async def body() -> None:
        with pytest.raises(ConnError):
            await runner.call_with_retry(_Worker(), work, action="写", backoff=())
        assert calls["n"] == 1

    support.run(body)


def test_call_with_retry_retries_until_success() -> None:
    """两次可重试失败后成功：返回结果，on_retry/sleep 各按间隔触发。"""
    calls = {"n": 0}
    retried: list[int] = []
    slept: list[float] = []

    def work() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise _network()
        return "done"

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    async def body() -> None:
        result = await runner.call_with_retry(
            _Worker(),
            work,
            action="写",
            backoff=(0.5, 0.25, 0.1),
            sleep=fake_sleep,
            on_retry=lambda attempt, exc: retried.append(attempt),
        )
        assert result == "done"
        assert calls["n"] == 3
        assert retried == [1, 2]
        assert slept == [0.5, 0.25]

    support.run(body)


def test_call_with_retry_exhausts_backoff() -> None:
    """backoff 耗尽后上抛原始可重试错误；总尝试 = len(backoff)+1。"""
    calls = {"n": 0}
    retried: list[int] = []
    slept: list[float] = []

    def work() -> None:
        calls["n"] += 1
        raise _network("重试也失败")

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner.call_with_retry(
                _Worker(),
                work,
                action="写",
                backoff=(0.0, 0.0),
                sleep=fake_sleep,
                on_retry=lambda attempt, exc: retried.append(attempt),
            )
        assert caught.value.kind == "network"
        assert calls["n"] == 3, "1 次首发 + 2 次重试"
        assert retried == [1, 2]
        assert slept == [0.0, 0.0]

    support.run(body)


# --------------------------------------------------------------------------- #
# 2. _write_sink：声明 0 行而块非空 → unknown
# --------------------------------------------------------------------------- #
def _sink_plan() -> SinkPlan:
    return SinkPlan(
        execution_id="exec-unit",
        step_id="s1",
        write_spec={"schema": "dwd", "table": "dwd_orders"},
    )


def test_write_sink_zero_rows_is_unknown_boundary() -> None:
    """写回声明 0 行、块却非空：判 `unknown`（结果未知，不重试）。"""

    class _Sink:
        def write_chunks(self, spec, chunks):
            return WriteStats(rows_written=0, batches=0, ms=0)

    plan = StepPlan(execution_id="exec-unit", step_id="s1", sink=_sink_plan())
    runner_obj = runner.StepRunner(None, plan)
    chunk = SimpleNamespace(chunk_id="c1", row_count=1)

    async def body() -> None:
        with pytest.raises(ConnError) as caught:
            await runner_obj._write_sink(_Worker(), _Sink(), chunk, ChunkLimits())
        assert caught.value.kind == "unknown"
        assert caught.value.retryable is False
        assert "0 行" in caught.value.message and "c1" in caught.value.message

    support.run(body)


def test_write_sink_full_rows_returns_elapsed() -> None:
    """反向支路：写回行数等于块行数时正常返回耗时。"""

    class _Sink:
        def write_chunks(self, spec, chunks):
            return WriteStats(rows_written=2, batches=1, ms=3)

    plan = StepPlan(execution_id="exec-unit", step_id="s1", sink=_sink_plan())
    runner_obj = runner.StepRunner(None, plan)
    chunk = SimpleNamespace(chunk_id="c1", row_count=2)

    async def body() -> None:
        elapsed = await runner_obj._write_sink(_Worker(), _Sink(), chunk, ChunkLimits())
        assert isinstance(elapsed, int) and elapsed >= 0
        assert runner_obj._sink_abandoned is False

    support.run(body)


# --------------------------------------------------------------------------- #
# 3. materialize 失败文案脱敏（ENOSPC / 内存不足）
# --------------------------------------------------------------------------- #
_ROWS = [
    {"city": "北京", "n": 1, "ok": True},
    {"city": "上海", "n": 2, "ok": False},
]


def test_materialize_enospc_message_sanitized(tmp_path, monkeypatch) -> None:
    """ENOSPC 折成「磁盘空间不足」，文案不含路径 / errno 文本 / 异常类名。"""
    snap = codec.pack(_ROWS)

    def _boom(fd):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(mat.os, "fsync", _boom)

    with pytest.raises(ApiError) as caught:
        mat.materialize(
            snap.payload,
            resource_id="r1",
            version_id="rv1",
            sha256=snap.sha256,
            size_bytes=snap.size_bytes,
            columns=snap.columns,
            directory=str(tmp_path),
        )
    message = caught.value.message
    assert message == "资源版本只读物化失败：磁盘空间不足"
    # 脱敏：不含路径、不含 errno 文本、不含异常类名
    assert str(tmp_path) not in message
    assert "No space left" not in message
    assert "OSError" not in message
    assert "ENOSPC" not in message
    # 失败即无产物（原子就绪）
    assert not any(p.name.startswith(".dfc-mat-") or p.name.endswith(".dvc")
                   for p in tmp_path.iterdir() if p.name != "import-scratch")


def test_materialize_memory_error_message_sanitized(tmp_path, monkeypatch) -> None:
    """MemoryError 折成「内存不足」，同样不含路径 / 类名。"""
    snap = codec.pack(_ROWS)

    def _boom(fd, mode="wb"):
        raise MemoryError("boom")

    monkeypatch.setattr(mat.os, "fdopen", _boom)

    with pytest.raises(ApiError) as caught:
        mat.materialize(
            snap.payload,
            resource_id="r1",
            version_id="rv1",
            sha256=snap.sha256,
            size_bytes=snap.size_bytes,
            columns=snap.columns,
            directory=str(tmp_path),
        )
    message = caught.value.message
    assert message == "资源版本只读物化失败：内存不足"
    assert str(tmp_path) not in message
    assert "MemoryError" not in message


# --------------------------------------------------------------------------- #
# 4. NATS PubAck 丢失：有界重试 + 结果未知分类
# --------------------------------------------------------------------------- #
def test_publish_puback_lost_is_unknown_after_bounded_retry(monkeypatch) -> None:
    """假 transport：publish 永远抛错（PubAck 拿不到）→ `nats_publish_failed`。"""
    subject = "dfc.exec.exec-1.s1.e1"
    payload = b"payload"
    headers = {"kind": "DATA"}

    class _FakeJS:
        def __init__(self) -> None:
            self.calls = 0

        async def publish(self, subject, data, headers=None):
            self.calls += 1
            raise RuntimeError("no responders")

    bus = nats_backend.NatsBus("nats://test:4222")
    fake = _FakeJS()
    bus._js = fake
    # 上限已知，跳过建连与回读（都在假 transport 之外）
    bus._stream_max_msg_size = 4 * 1024 * 1024

    async def _noop() -> None:
        return None

    monkeypatch.setattr(bus, "_connect", _noop)
    monkeypatch.setattr(bus, "_refresh_limits", _noop)

    expected_msg_id = nats_backend.message_id(subject, payload, headers)

    async def body() -> None:
        with pytest.raises(TransportError) as caught:
            await bus.publish(subject, payload, headers=headers)
        exc = caught.value
        assert exc.kind == "nats_publish_failed"
        assert exc.detail["outcome"] == "unknown"
        assert exc.detail["attempts"] == nats_backend.PUBLISH_ATTEMPTS == 2
        assert exc.detail["msg_id"] == expected_msg_id
        assert fake.calls == nats_backend.PUBLISH_ATTEMPTS, "同一 msg_id 重试到上限"

    support.run(body)


def test_message_id_stable_across_retries() -> None:
    """同身份同载荷 → 同 msg_id（重投不会变成两条）。"""
    subject = "dfc.exec.exec-9.s3.e7"
    payload = b"same-bytes"
    headers = {"kind": "DATA", "chunk_id": "c1", "epoch": 0, "attempt": 1}
    first = nats_backend.message_id(subject, payload, headers)
    second = nats_backend.message_id(subject, payload, dict(headers))
    assert first == second
    # 载荷变化则 id 变化
    assert nats_backend.message_id(subject, b"other", headers) != first


# --------------------------------------------------------------------------- #
# 5. D-210 prepared receipts（可复现部分）
# --------------------------------------------------------------------------- #
def _staged(directory: str, *, step_id: str = "s1", attempt: int = 1, epoch: int = 1,
            indexes=()) -> StagedTarget:
    return StagedTarget(
        execution_id="exec-unit",
        step_id=step_id,
        update_id="upd-unit",
        resource_set_id="set-unit",
        manifest_sha256="a" * 64,
        attempt=attempt,
        epoch=epoch,
        size_bytes=128,
        row_count=2,
        material_sha256="b" * 64,
        order_sha256="c" * 64,
        codec_version=1,
        indexes=tuple(indexes),
        directory=directory,
    )


@pytest.fixture(autouse=True)
def _reset_prepared() -> None:
    prepared.reset_attempted()


def test_prepared_event_id_deterministic() -> None:
    """同代次同 id；改 epoch/attempt/step 都会换来新 id。"""
    a = prepared.prepared_event_id(update_id="u1", step_id="s1", attempt=1, epoch=1)
    b = prepared.prepared_event_id(update_id="u1", step_id="s1", attempt=1, epoch=1)
    assert a == b
    assert a != prepared.prepared_event_id(update_id="u1", step_id="s1", attempt=2, epoch=1)
    assert a != prepared.prepared_event_id(update_id="u1", step_id="s1", attempt=1, epoch=2)
    assert a != prepared.prepared_event_id(update_id="u2", step_id="s1", attempt=1, epoch=1)
    # uuid5 派生，形态成立
    import uuid
    assert uuid.UUID(a).version == 5


def test_events_url_composition() -> None:
    """尾部斜杠被规整，路径为 …/internal/nodes/{node}/tasks/{task}/events。"""
    url = prepared.events_url("http://api.test/", "node-1", "step-9")
    assert url == "http://api.test/api/v1/internal/nodes/node-1/tasks/step-9/events"


def test_prepared_receipt_over_limit_not_reported(tmp_path, monkeypatch) -> None:
    """收据超 16 KiB：拒收、不调 _post、并记住该代次。"""
    big_indexes = [{"k": "x" * 200} for _ in range(200)]
    staged = _staged(str(tmp_path), indexes=big_indexes)

    called = {"n": 0}

    def _post(url, token, body, timeout):
        called["n"] += 1
        return 200, {"ok": True}

    monkeypatch.setattr(prepared.reporter, "_post", _post)

    result = prepared.report_prepared(
        staged, node_id="node-1", api_url="http://api.test", node_token="tok"
    )
    assert result is False
    assert called["n"] == 0, "超限收据不应发 HTTP"
    assert prepared.already_attempted(staged) is True


def test_prepared_receipt_missing_config_not_fabricated(tmp_path, monkeypatch) -> None:
    """缺上报配置：返回 False，不伪造收据（绝不调 _post），并记住代次。"""
    for env in (prepared.ENV_API_URL, prepared.ENV_NODE_ID, prepared.ENV_NODE_TOKEN):
        monkeypatch.delenv(env, raising=False)
    staged = _staged(str(tmp_path))

    def _post(url, token, body, timeout):
        raise AssertionError("缺配置时不应发 HTTP")

    monkeypatch.setattr(prepared.reporter, "_post", _post)

    result = prepared.report_prepared(staged)
    assert result is False
    assert prepared.already_attempted(staged) is True


def test_prepared_receipt_success_marks_attempted(tmp_path, monkeypatch) -> None:
    """成功返回 True，且载荷事件 id 与确定性派生一致（可复现的端到端部分）。"""
    staged = _staged(str(tmp_path))
    captured = {}

    def _post(url, token, body, timeout):
        captured["url"] = url
        captured["body"] = body
        return 202, {"ok": True}

    monkeypatch.setattr(prepared.reporter, "_post", _post)

    result = prepared.report_prepared(
        staged, node_id="node-1", api_url="http://api.test", node_token="tok"
    )
    assert result is True
    assert prepared.already_attempted(staged) is True
    expected = prepared.prepared_event_id(
        update_id=staged.update_id, step_id=staged.step_id,
        attempt=staged.attempt, epoch=staged.epoch,
    )
    assert captured["body"]["event_id"] == expected
    assert captured["body"]["type"] == "resource_update.prepared"
    assert captured["url"].endswith("/tasks/s1/events")
    assert json.dumps(captured["body"])


# =========================================================================== #
# 6. D-05：journal / backup catalog 的 JSON 严格性与保留期证据
#    （jsonx 严格 RFC8785 已由 test_jsonx_jcs.py 47 passed 锁定；backup catalog
#     正常流程已由 test_backup_units.py / test_backup_drill.py 覆盖，此处只补缺口。）
# =========================================================================== #
from dfc.common import jsonx
from dfc.services.system import backup_catalog as bc
from dfc.services.workspace import journal_service as js


_BASE_RECORD = {
    "schema_version": 1,
    "event_type": "workspace.deletion.completed",
    "event_id": "evt-1",
    "workspace_id": "ws-1",
    "operation_id": "op-1",
    "workspace_revision": 3,
    "requested_at": "2026-01-01T00:00:00+08:00",
    "requested_by": "admin",
    "request_hash": "0" * 64,
    "audit_snapshot": {"a": 1, "b": [1, 2, 3]},
}


def _journal(tmp_path, key: str = support.JOURNAL_TEST_KEY) -> js.JournalService:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    private = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(key))
    return js.JournalService(tmp_path / "journal", private, "k1")


def _append_one(service: js.JournalService):
    async def body():
        return await service.append(dict(_BASE_RECORD))

    return support.run(body)


def test_journal_roundtrip_and_chain(tmp_path) -> None:
    service = _journal(tmp_path)
    receipt = _append_one(service)
    assert receipt["sequence"] == 1
    assert receipt["record_hash"]

    async def body():
        fetched = await service.fetch("evt-1")
        assert fetched is not None
        assert fetched["event_type"] == _BASE_RECORD["event_type"]
        assert fetched["record_hash"] == receipt["record_hash"]
        assert await service.verify_chain() == 1
        head = await service.head()
        assert head["sequence"] == 1
        assert head["record_hash"] == receipt["record_hash"]

    support.run(body)


def test_journal_idempotent_same_frozen_fields(tmp_path) -> None:
    service = _journal(tmp_path)
    first = _append_one(service)
    second = _append_one(service)
    assert first["record_hash"] == second["record_hash"]
    assert first["sequence"] == second["sequence"] == 1


def test_journal_conflict_on_changed_field(tmp_path) -> None:
    service = _journal(tmp_path)
    _append_one(service)

    async def body():
        with pytest.raises(js.JournalConflict):
            await service.append({**_BASE_RECORD, "request_hash": "9" * 64})

    support.run(body)


def test_journal_accepts_valid_noncanonical_json(tmp_path) -> None:
    """日志行「合法但非规范」（带空格、键乱序）：能读回，验签/摘要仍对得上。"""
    service = _journal(tmp_path)
    receipt = _append_one(service)

    log_path = service.log_path
    parsed = json.loads(log_path.read_bytes().rstrip(b"\n"))
    noncanonical = json.dumps(
        dict(reversed(list(parsed.items()))), ensure_ascii=False
    ).encode("utf-8")
    assert b'": ' in noncanonical  # 带空格、与 canonical 不同
    log_path.write_bytes(noncanonical + b"\n")

    async def body():
        fetched = await service.fetch("evt-1")
        assert fetched is not None
        assert fetched["record_hash"] == receipt["record_hash"]
        assert await service.verify_chain() == 1

    support.run(body)


def test_journal_detects_byte_tampering(tmp_path) -> None:
    """字段被篡改（JSON 仍合法）：验签/摘要不符 → JournalIntegrityError。"""
    service = _journal(tmp_path)
    _append_one(service)

    log_path = service.log_path
    parsed = json.loads(log_path.read_bytes().rstrip(b"\n"))
    parsed["requested_by"] = "attacker"
    log_path.write_bytes(json.dumps(parsed).encode("utf-8") + b"\n")

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await service.verify_chain()

    support.run(body)


def test_journal_detects_non_json_line(tmp_path) -> None:
    """日志行不是合法 JSON：读即报 JournalIntegrityError，不静默跳过。"""
    service = _journal(tmp_path)
    _append_one(service)

    log_path = service.log_path
    log_path.write_bytes(log_path.read_bytes() + b"{not json}\n")

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await service.verify_chain()

    support.run(body)


def test_journal_rejects_duplicate_keys_via_verify(tmp_path) -> None:
    """重复键不是严格 JSON；标准 json.loads 取最后一个值 → 内容变、摘要不符被拒。"""
    service = _journal(tmp_path)
    _append_one(service)

    log_path = service.log_path
    parsed = json.loads(log_path.read_bytes().rstrip(b"\n"))
    line = json.dumps(parsed)
    tampered = line.replace(
        '"requested_by": "admin"', '"requested_by": "admin", "requested_by": "attacker"'
    )
    log_path.write_bytes(tampered.encode("utf-8") + b"\n")

    async def body():
        with pytest.raises(js.JournalIntegrityError):
            await service.verify_chain()

    support.run(body)


@pytest.mark.parametrize(
    "payload",
    [
        b'{"a": 1, "a": 2}',            # 重复键
        b'{"a": NaN}',                  # 非法常量
        b'{"a": 1,}',                   # 尾随逗号
        b"\xff\xfe",                    # 非法 UTF-8
    ],
)
def test_backup_catalog_read_json_rejects_non_strict(tmp_path, payload) -> None:
    path = tmp_path / "manifest.json"
    path.write_bytes(payload)
    with pytest.raises(bc.CatalogManifestError):
        bc._read_json(path)


def test_backup_catalog_read_json_requires_object(tmp_path) -> None:
    path = tmp_path / "manifest.json"
    path.write_bytes(b"[1, 2, 3]")
    with pytest.raises(bc.CatalogManifestError):
        bc._read_json(path)


def test_backup_catalog_read_json_missing_file(tmp_path) -> None:
    with pytest.raises(bc.CatalogManifestError):
        bc._read_json(tmp_path / "nope.json")


def test_backup_catalog_read_json_accepts_canonical(tmp_path) -> None:
    value = {"z": 1, "a": [1, 2, {"nested": True}]}
    path = tmp_path / "manifest.json"
    path.write_bytes(jsonx.canonical_bytes(value))
    assert bc._read_json(path) == value


def test_backup_catalog_has_no_retention_window_implements_gap() -> None:
    """钉事实：backup_catalog 目前**没有** retention/prune/30d 窗口 API。

    D-05 §6.3/§6.4「受控 retention（≥30d 滚动窗口）」尚未实现，故 30d 边界无法用单测
    证明「已实现」；此用例把「未实现」钉成可回归事实——一旦补齐 retention，此用例会失败，
    提醒同步补 30d 边界测试与文档。
    """
    for attr in ("prune_runs", "prune", "apply_retention", "retention_days", "prune_generations"):
        assert not hasattr(bc.Catalog, attr), f"backup_catalog 新增了 {attr}，请补 30d 边界测试"
