"""`POST /api/v1/nodes/discover` 服务层口径（差异台账 §3.10 那条的自动化部分）。

这一层要钉住的都是「收窄口径」本身，而不是扫描效果：

- **只私网**：公网怕误扫别人家网段，非法输入怕拼出奇怪的段；
- **缺省只 /24**：`cidr=null` 时从本机网卡取一块 /24，不自动往外扩；
- **截断如实**：显式给大网段时最多 1024 个地址，`truncated=true` 必须为真；
- **缓存 60 秒**：连点按钮不重复全网扫，过期后必须重新探。

不联网、不连 22 端口：所有建连都由假 `connect` 打桩（只在内存里返回一个假 writer）。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.services.node import discover as discover_service

#: 一个足够像 `asyncio.StreamWriter` 的替身：只要求 `close()` / `wait_closed()`。
class FakeWriter:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class FakeConnector:
    """假 `asyncio.open_connection`：记录每次调用，只让 `open_ips` 里的地址「连得上」。"""

    def __init__(self, open_ips: set[str] | None = None) -> None:
        self.open_ips = set(open_ips or ())
        self.calls: list[tuple[str, int]] = []
        self.writers: list[FakeWriter] = []

    async def __call__(self, host: str, port: int) -> tuple[Any, FakeWriter]:
        self.calls.append((host, port))
        if host in self.open_ips:
            writer = FakeWriter()
            self.writers.append(writer)
            return object(), writer
        # 让出一次调度，模拟真实建连的交错，避免用例只覆盖「全同步」路径。
        await asyncio.sleep(0)
        raise ConnectionRefusedError(10061, "connection refused")


class FakeClock:
    """可推进的 monotonic 时钟，用来验缓存 TTL 而不是真的睡 60 秒。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


@pytest.fixture(autouse=True)
def _clean_cache() -> Any:
    """缓存是进程内状态，用例之间必须互不影响。"""
    discover_service.reset_cache()
    yield
    discover_service.reset_cache()


def run(coro: Any) -> Any:
    return asyncio.run(coro)


# --- ① 非私网 / 非法网段一律 400，且在报错前一次都不连 ---------------------------


@pytest.mark.parametrize(
    "cidr",
    # 注意：`192.0.2.0/24`（TEST-NET-1）这类文档地址在 `ipaddress` 里 `is_private=True`，
    # 口径按用户要求就是「is_private 为真即可扫」，所以这里只放真正全球可达的网段。
    ["8.8.8.0/24", "1.1.1.0/24", "172.32.0.0/16", "93.184.216.0/24", "157.240.0.0/16"],
)
def test_public_cidr_rejected_before_any_probe(cidr: str) -> None:
    connector = FakeConnector()
    with pytest.raises(ApiError) as excinfo:
        run(discover_service.discover(cidr, connect=connector))
    assert excinfo.value.err == "common.bad_param"
    assert excinfo.value.http_status == 400
    assert connector.calls == []


@pytest.mark.parametrize("cidr", ["not-a-cidr", "192.168.1.0/33", "fd00::/64", 123, ["192.168.1.0/24"]])
def test_malformed_cidr_rejected(cidr: Any) -> None:
    connector = FakeConnector()
    with pytest.raises(ApiError) as excinfo:
        run(discover_service.discover(cidr, connect=connector))
    assert excinfo.value.err == "common.bad_param"
    assert connector.calls == []


def test_private_cidr_normalized_from_host_address() -> None:
    """带主机位的写法按网段归一（页面可能传 192.168.1.37/24）。"""
    connector = FakeConnector()
    data = run(discover_service.discover("192.168.1.37/24", connect=connector))
    assert data["cidr"] == "192.168.1.0/24"
    assert data["scanned"] == 254


# --- ② cidr=None 必须给出本机私网 /24 --------------------------------------------


def test_local_private_network_prefers_192_168(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        discover_service,
        "candidate_ips",
        lambda: ["127.0.0.1", "10.8.4.9", "192.168.31.7", "169.254.3.4"],
    )
    assert str(discover_service.local_private_network()) == "192.168.31.0/24"


def test_local_private_network_uses_10_slash_8_when_needed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(discover_service, "candidate_ips", lambda: ["10.8.4.9", "172.20.5.6"])
    assert str(discover_service.local_private_network()) == "10.8.4.0/24"


def test_cidr_none_scans_local_24(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(discover_service, "candidate_ips", lambda: ["10.8.4.9"])
    connector = FakeConnector(open_ips={"10.8.4.20"})
    data = run(discover_service.discover(None, connect=connector))
    assert data["cidr"] == "10.8.4.0/24"
    assert len(connector.calls) == 254
    assert {port for _host, port in connector.calls} == {discover_service.SSH_PORT}
    assert {host.rsplit(".", 1)[0] for host, _port in connector.calls} == {"10.8.4"}


def test_cidr_none_without_private_address_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        discover_service,
        "candidate_ips",
        lambda: ["127.0.0.1", "8.8.8.8", "169.254.3.4", "0.0.0.0"],
    )
    connector = FakeConnector()
    with pytest.raises(ApiError) as excinfo:
        run(discover_service.discover(None, connect=connector))
    assert excinfo.value.err == "common.bad_param"
    assert "网段" in excinfo.value.message
    assert connector.calls == []


# --- ③ 截断逻辑（假 open_connection，不真扫） ------------------------------------


def test_large_cidr_truncated_to_max_hosts() -> None:
    connector = FakeConnector()
    data = run(discover_service.discover("10.9.0.0/20", connect=connector))
    assert data["truncated"] is True
    assert data["scanned"] == discover_service.MAX_HOSTS
    assert len(data["items"]) == discover_service.MAX_HOSTS
    assert len(connector.calls) == discover_service.MAX_HOSTS
    assert len({item["ip"] for item in data["items"]}) == discover_service.MAX_HOSTS
    # 截断只砍尾部：前几个地址必须是网段里最早的主机地址。
    assert [item["ip"] for item in data["items"][:2]] == ["10.9.0.1", "10.9.0.2"]


def test_24_not_truncated() -> None:
    data = run(discover_service.discover("192.168.7.0/24", connect=FakeConnector()))
    assert data["truncated"] is False
    assert data["scanned"] == 254
    assert data["deadline_exceeded"] is False


def test_reachable_only_when_port_open() -> None:
    connector = FakeConnector(open_ips={"192.168.5.7", "192.168.5.200"})
    data = run(discover_service.discover("192.168.5.0/24", connect=connector))
    up = [item for item in data["items"] if item["reachable"]]
    assert [item["ip"] for item in up] == ["192.168.5.7", "192.168.5.200"]
    assert all(item["port"] == 22 for item in up)
    assert all(item["latency_ms"] is not None for item in up)
    assert all(item["timed_out"] is False for item in up)
    # 连不上的地址：reachable=false、没有耗时，也不冒充超时。
    down = [item for item in data["items"] if not item["reachable"]]
    assert down and all(item["latency_ms"] is None and item["timed_out"] is False for item in down)
    # 精简视图与完整视图结论一致。
    assert [row for row in data["reachable"] if row["reachable"]] == [
        {"ip": "192.168.5.7", "reachable": True},
        {"ip": "192.168.5.200", "reachable": True},
    ]
    # 只建连、立刻关：假 writer 必须都被关掉（不发任何字节的另一种说法）。
    assert all(writer.closed for writer in connector.writers)


# --- ④ 缓存：60 秒内不重复探测，过期后必须重探 ----------------------------------


def test_cache_hit_does_not_probe_again() -> None:
    clock = FakeClock()
    connector = FakeConnector(open_ips={"192.168.6.20"})

    first = run(discover_service.discover("192.168.6.0/24", connect=connector, clock=clock))
    calls_after_first = len(connector.calls)
    assert first["cached"] is False
    assert calls_after_first == 254

    clock.advance(30)
    second = run(discover_service.discover("192.168.6.0/24", connect=connector, clock=clock))
    assert second["cached"] is True
    assert len(connector.calls) == calls_after_first
    assert second["items"] == first["items"]
    assert second["reachable"] == first["reachable"]
    assert second["cidr"] == first["cidr"]

    clock.advance(31)  # 累计 61s，跨过 TTL
    third = run(discover_service.discover("192.168.6.0/24", connect=connector, clock=clock))
    assert third["cached"] is False
    assert len(connector.calls) == calls_after_first * 2


def test_cache_is_per_cidr() -> None:
    clock = FakeClock()
    connector = FakeConnector()
    run(discover_service.discover("192.168.8.0/24", connect=connector, clock=clock))
    calls_after_first = len(connector.calls)
    second = run(discover_service.discover("192.168.9.0/24", connect=connector, clock=clock))
    assert second["cached"] is False
    assert second["cidr"] == "192.168.9.0/24"
    assert len(connector.calls) == calls_after_first + 254
