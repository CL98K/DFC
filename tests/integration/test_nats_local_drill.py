"""`NatsBus` 在**真 JetStream broker** 上的端到端演练（C3）。

`tests/integration/test_jetstream_ack_loss.py` 里的 6 条用例用假 `JetStreamContext`
注入「PubAck 丢失」，只证明了重试逻辑本身；文件末尾那条真 broker 用例只发了裸
`nats-py` 的消息，没有经过 `NatsBus`。本文件补上中间那层：真 broker + 真 `NatsBus`，
逐条验证设计要求的四件事（`docs/design/测试与验收.md` L3、`docs/design/可观测性.md`）：

1. **连接/建流真的成立**：`provision()` 读到 broker `max_payload` 与 stream
   `max_msg_size`，两者都不小于冻结 wire 预算；真发一条消息后 stream 里恰好 1 条。
2. **PubAck 丢失 → 同 msg_id 重试 → 最终确认**：第一次 `publish` 在消息**已经落盘之后**
   抛超时（代理先委托真 publish，再抛），第二次重投必须用同一个 `Nats-Msg-Id`，
   broker 去重窗口把它吸收成同一条，返回同一个 stream 序号。
3. **连续两次 PubAck 丢失 → 结果 unknown，有界停止**：`TransportError`
   `nats_publish_failed`、`detail.outcome == "unknown"`、`attempts == 2`，且只调用了
   broker 两次（不无限重试）；消息仍在 stream 里 **恰好 1 条**。
4. **不重放业务**：结果 unknown 之后从 durable consumer 取，只能取到那 1 条；再取没有
   第二条（重投没有制造重复业务消息）。

## broker 从哪来

默认用 `DFC_NATS_URL`（若它的 `INFO.max_payload` 足够大）；否则在本机 WSL 的
`Ubuntu-20.04` 里起一个**私有** nats-server（独立端口 + `/tmp` store），跑完即删。
之所以要私有 broker：DFC 冻结 wire 预算是 8458240B，`NatsBus._connect()` 会拒绝
`max_payload` 小于它的 broker；`deploy/nats/conf/nats-linux.secure.conf` 用 16MB，
本文件用同一上限。WSL2 的 localhost 转发在本机不通，所以客户端一律连 WSL 的
`172.x` 地址（`hostname -I` 的第一个），不连 127.0.0.1。

## 边界

- 只在显式 `DFC_NATS_DRILL=1` 时运行；没有 WSL / nats-server 时 skip，**不放松断言**。
- 私有 broker 只用于测试，不改仓库里的 `deploy/nats/` 配置；store 在 WSL `/tmp`，
  测试结束 `kill` + `rm -rf`。
- 未覆盖：跨机/集群、TLS（在 `test_nats_secure_drill.py`）、真实网络分区。
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]

#: 本机 LEAD 预装的 broker 版本（`/usr/local/bin/nats-server`）。
EXPECTED_NATS_VERSION = "2.10.22"
DEFAULT_DISTRO = "Ubuntu-20.04"
DEFAULT_BINARY = "/usr/local/bin/nats-server"

pytestmark = pytest.mark.skipif(
    os.environ.get("DFC_NATS_DRILL") != "1",
    reason="真 broker 演练需要起 nats-server；设 DFC_NATS_DRILL=1 开启",
)


def _run(coro):
    """Windows 上 nats-py 需要 Selector 事件循环（默认 Proactor 连不上）。"""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro)


# ---------------------------------------------------------------- WSL 工具


def _decode(raw: bytes) -> str:
    """`wsl.exe` 的子进程输出可能是 UTF-8，也可能被转成 UTF-16LE。"""
    if b"\x00" in raw:
        return raw.decode("utf-16-le", errors="replace")
    return raw.decode("utf-8", errors="replace")


def _wsl(*args: str, input_text: str | None = None, timeout: float = 60.0) -> subprocess.CompletedProcess:
    distro = os.environ.get("DFC_NATS_WSL_DISTRO", DEFAULT_DISTRO)
    return subprocess.run(
        ["wsl.exe", "-d", distro, "-u", "root", "--", *args],
        input=input_text.encode("utf-8") if input_text is not None else None,
        capture_output=True,
        timeout=timeout,
    )


def _wsl_text(*args: str) -> str:
    done = _wsl(*args)
    return _decode(done.stdout)


def _wsl_ip() -> str:
    """取 WSL 的 172.x 地址（`hostname -I` 里第一个）。"""
    for token in _wsl_text("hostname", "-I").split():
        if token.startswith("172."):
            return token
    raise AssertionError("WSL 没有 172.x 地址，Windows 连不上")


def _wsl_free_port() -> int:
    text = _wsl_text(
        "python3",
        "-c",
        "import socket;s=socket.socket();s.bind(('0.0.0.0',0));print(s.getsockname()[1]);s.close()",
    ).strip()
    return int(text.splitlines()[-1])


def _read_info(host: str, port: int, timeout: float = 15.0) -> dict:
    """等 broker 起来并返回它的第一条 INFO（明文）。"""
    import json

    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2) as sock:
                data = b""
                while not data.endswith(b"\r\n"):
                    chunk = sock.recv(1)
                    if not chunk:
                        raise ConnectionError("broker 在 INFO 之前就断开")
                    data += chunk
                return json.loads(data.decode().split("INFO ", 1)[1])
        except Exception as exc:  # 端口还没起来
            last = exc
            time.sleep(0.1)
    raise AssertionError(f"broker 在 {timeout}s 内没有监听 {host}:{port}（{last!r}）")


def _url_parts(url: str) -> tuple[str, int]:
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    return parts.hostname or "127.0.0.1", parts.port or 4222


def _broker_max_payload(url: str) -> int | None:
    host, port = _url_parts(url)
    try:
        info = _read_info(host, port, timeout=3)
    except Exception:
        return None
    try:
        return int(info.get("max_payload") or 0)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- fixture


@pytest.fixture(scope="module")
def broker(tmp_path_factory):
    pytest.importorskip("nats")
    from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES

    if os.name != "nt":
        pytest.skip("本演练用 Windows 侧 pytest 驱动 WSL 内的 nats-server（本机环境）")
    if shutil.which("wsl.exe") is None:
        pytest.skip("找不到 wsl.exe，无法起真 broker")

    distro = os.environ.get("DFC_NATS_WSL_DISTRO", DEFAULT_DISTRO)
    binary = os.environ.get("DFC_NATS_SERVER_BIN", DEFAULT_BINARY)
    if _wsl("test", "-x", binary).returncode != 0:
        pytest.skip(f"WSL {distro} 里没有可执行的 nats-server：{binary}")

    # 已有 broker 的上限够大就直接用；否则起私有 broker（共享 4222 常常只有默认 1MB，
    # 而 NatsBus 会按设计拒绝 max_payload < 冻结 wire 预算的 broker）。
    url = os.environ.get("DFC_NATS_URL")
    if url:
        current = _broker_max_payload(url)
        if current is not None and current >= MAX_WIRE_MESSAGE_BYTES:
            host, port = _url_parts(url)
            info = _read_info(host, port)
            yield {
                "url": url,
                "host": host,
                "port": port,
                "version": str(info.get("version")),
                "started": False,
            }
            return
        print(
            f"\n[drill] DFC_NATS_URL 的 max_payload={current}B < {MAX_WIRE_MESSAGE_BYTES}B，"
            "改起私有 broker"
        )

    host = _wsl_ip()
    port = _wsl_free_port()
    token = uuid.uuid4().hex[:12]
    store = f"/tmp/dfc-c3-js-{token}"
    conf = f"/tmp/dfc-c3-js-{token}.conf"
    log = f"/tmp/dfc-c3-js-{token}.log"
    pidfile = f"/tmp/dfc-c3-js-{token}.pid"
    conf_text = (
        f"port: {port}\n"
        "max_payload: 16MB\n"
        "jetstream {\n"
        f'  store_dir: "{store}"\n'
        "}\n"
    )
    _wsl("bash", "-lc", f"cat > {conf}", input_text=conf_text)
    start = _wsl(
        "bash",
        "-lc",
        f"setsid nohup {binary} -c {conf} -P {pidfile} -l {log} >/dev/null 2>&1 & sleep 2; cat {pidfile}",
    )
    if start.returncode != 0:
        _wsl("bash", "-lc", f"rm -rf {store} {conf} {log} {pidfile}")
        pytest.fail(f"启动私有 nats-server 失败：{_decode(start.stderr)[-500:]}")
    try:
        info = _read_info(host, port)
        version = str(info.get("version"))
        if version != EXPECTED_NATS_VERSION:
            pytest.fail(f"broker 版本 {version} != 预期 {EXPECTED_NATS_VERSION}")
        yield {
            "url": f"nats://{host}:{port}",
            "host": host,
            "port": port,
            "version": version,
            "started": True,
        }
    finally:
        _wsl(
            "bash",
            "-lc",
            f"kill $(cat {pidfile}) 2>/dev/null; sleep 1; rm -rf {store} {conf} {log} {pidfile}",
        )


def _new_exec(tag: str) -> str:
    return f"exe_c3_{tag}_{uuid.uuid4().hex[:8]}"


def _bus(broker) -> "NatsBus":
    from dfc.runtime.transport.nats_backend import NatsBus

    return NatsBus(url=broker["url"])


class _AckLossJetStream:
    """在真实 publish 之后注入「PubAck 丢失」，模拟响应在网络上丢掉。

    先 `await` 真 publish 再抛异常：消息此时**已经落盘**，这正是设计里最危险的那种
    「结果未知」，只有同 msg_id 重投才能让 broker 去重吸收。
    """

    def __init__(self, js, fail_times: int) -> None:
        self._js = js
        self.fail_times = fail_times
        self.calls: list[dict] = []

    def __getattr__(self, name: str):
        # cleanup / stream_info 等仍走真 JetStream，只有 publish 被注入。
        return getattr(self._js, name)

    async def publish(self, subject, payload=b"", **kwargs):
        ack = await self._js.publish(subject, payload, **kwargs)
        headers = dict(kwargs.get("headers") or {})
        self.calls.append({"msg_id": headers.get("Nats-Msg-Id"), "seq": int(ack.seq)})
        if len(self.calls) <= self.fail_times:
            raise TimeoutError("injected PubAck loss (message already stored)")
        return ack


async def _messages(bus, stream: str) -> int:
    info = await bus._nc.jetstream().stream_info(stream)
    return int(info.state.messages)


# ---------------------------------------------------------------- 用例


def test_case1_bus_provisions_and_publishes_end_to_end(broker):
    """① 真 broker 上 provision + publish：上限核验通过，消息落进 stream。"""
    from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES, stream_name

    execution_id = _new_exec("e2e")
    subject = f"dfc.exec.{execution_id}.s1.e1"
    bus = _bus(broker)

    async def scenario():
        try:
            manifest = await bus.provision(execution_id, [subject])
            assert manifest.stream == stream_name(execution_id)
            assert manifest.config["broker_max_payload"] >= MAX_WIRE_MESSAGE_BYTES
            assert manifest.config["stream_max_msg_size"] >= MAX_WIRE_MESSAGE_BYTES
            seq = await bus.publish(subject, b'{"n":1}', headers={"kind": "DATA", "chunk_id": "c1"})
            assert seq >= 1, seq
            return manifest.stream, seq, await _messages(bus, manifest.stream)
        finally:
            await bus.cleanup(execution_id)
            await bus.close()

    stream, seq, count = _run(scenario())
    assert stream == stream_name(execution_id), stream
    assert count == 1, count


def test_case2_puback_loss_retry_uses_same_msg_id_and_dedup_window(broker):
    """② 一次 PubAck 丢失：同 msg_id 重投，broker 去重 → 同一 seq、只 1 条。"""
    from dfc.runtime.transport.nats_backend import message_id

    execution_id = _new_exec("ack1")
    subject = f"dfc.exec.{execution_id}.s1.e1"
    payload = b'{"chunk":2}'
    headers = {"kind": "DATA", "chunk_id": "c2"}
    bus = _bus(broker)

    async def scenario():
        try:
            manifest = await bus.provision(execution_id, [subject])
            proxy = _AckLossJetStream(bus._js, fail_times=1)
            bus._js = proxy
            seq = await bus.publish(subject, payload, headers=headers)
            return manifest.stream, seq, list(proxy.calls), await _messages(bus, manifest.stream)
        finally:
            await bus.cleanup(execution_id)
            await bus.close()

    stream, seq, calls, count = _run(scenario())
    assert len(calls) == 2, calls
    assert calls[0]["msg_id"] == calls[1]["msg_id"], calls
    assert calls[0]["msg_id"] == message_id(subject, payload, headers)
    assert calls[0]["seq"] == calls[1]["seq"] == seq, (calls, seq)
    assert count == 1, count


def test_case3_double_puback_loss_is_unknown_and_stops(broker):
    """③ 两次 PubAck 丢失：结果 unknown、有界停止（2 次），消息仍只 1 条。"""
    from dfc.runtime.transport.protocol import TransportError

    execution_id = _new_exec("ack2")
    subject = f"dfc.exec.{execution_id}.s1.e1"
    bus = _bus(broker)

    async def scenario():
        try:
            manifest = await bus.provision(execution_id, [subject])
            proxy = _AckLossJetStream(bus._js, fail_times=2)
            bus._js = proxy
            with pytest.raises(TransportError) as caught:
                await bus.publish(subject, b"payload-unknown", headers={"kind": "DATA", "chunk_id": "c3"})
            return manifest.stream, caught.value, list(proxy.calls), await _messages(bus, manifest.stream)
        finally:
            await bus.cleanup(execution_id)
            await bus.close()

    stream, exc, calls, count = _run(scenario())
    assert exc.kind == "nats_publish_failed", exc
    assert "结果未知" in str(exc), str(exc)
    assert exc.detail["outcome"] == "unknown", exc.detail
    assert exc.detail["attempts"] == 2, exc.detail
    assert len(calls) == 2, calls  # 有界：没有第三次
    assert calls[0]["msg_id"] == calls[1]["msg_id"], calls
    assert count == 1, count


def test_case4_unknown_outcome_does_not_replay_business_message(broker):
    """④ 结果 unknown 后消费：只看到 1 条业务消息，不会因重投被消费两次。"""
    from dfc.runtime.transport.protocol import TransportError, durable_name

    execution_id = _new_exec("replay")
    subject = f"dfc.exec.{execution_id}.s1.e1"
    payload = b"business-once"
    bus = _bus(broker)

    async def scenario():
        try:
            await bus.provision(execution_id, [subject])
            proxy = _AckLossJetStream(bus._js, fail_times=2)
            bus._js = proxy
            with pytest.raises(TransportError):
                await bus.publish(subject, payload, headers={"kind": "DATA", "chunk_id": "c4"})
            bus._js = proxy._js  # 恢复真 JetStream，消费不受注入影响

            got: list[tuple[int, bytes]] = []
            async for seq, data, _headers in bus.consume(
                subject, durable_name("s1", "e1"), idle_timeout=0.5
            ):
                got.append((seq, data))
            again = [item async for item in bus.consume(
                subject, durable_name("s1", "e1"), idle_timeout=0.5
            )]
            return got, again
        finally:
            await bus.cleanup(execution_id)
            await bus.close()

    got, again = _run(scenario())
    assert len(got) == 1, got
    assert got[0][1] == payload, got
    assert again == [], again


def test_case5_same_business_message_is_deduplicated_across_calls(broker):
    """⑤ 跨两次 `publish` 调用：同一业务消息（同 msg_id）只存 1 条、返回同一 seq。"""
    execution_id = _new_exec("dedup")
    subject = f"dfc.exec.{execution_id}.s1.e1"
    payload = b'{"same":true}'
    headers = {"kind": "DATA", "chunk_id": "c5"}
    bus = _bus(broker)

    async def scenario():
        try:
            manifest = await bus.provision(execution_id, [subject])
            first = await bus.publish(subject, payload, headers=headers)
            second = await bus.publish(subject, payload, headers=headers)
            return first, second, await _messages(bus, manifest.stream)
        finally:
            await bus.cleanup(execution_id)
            await bus.close()

    first, second, count = _run(scenario())
    assert first == second, (first, second)
    assert count == 1, count
