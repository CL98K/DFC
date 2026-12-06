"""`POST /api/v1/nodes/discover` 的口径（12-05 契约 §8.6 :1316-1323）。

钉住的都是「门禁与账单」本身，而不是扫描效果：

- 仅回环单地址缺省可用：省略 `cidr` → `127.0.0.1/32`，显式 `::1/128`；不扫 127/8；
- 非回环必须**部署清单登记 + 本机接口 on-link**，未登记/不 on-link → 503；
- 整段候选 ≤1024，超数**先拒绝**（不是截前 1024）；/31、/32 按可用地址枚举；
- 缓存固定 60s、最多 16 快照、键绑定主体/权限版本/命名空间/网段/授权修订；
- 每进程同时只允许一轮；同键在途 second 请求 503；
- 审计意图**先于建连**，写不进去就不建连；结果审计失败不影响已完成的探测事实；
- 取消（断连/撤权）不把未开始项算成已完成。

不联网、不连 22：所有建连都由假 `connect` 打桩。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.services.node import discover as discover_service

#: 一个足够像 `asyncio.StreamWriter` 的替身：只要求 `close()`。
class FakeWriter:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class FakeConnector:
    """假 `asyncio.open_connection`：记录调用，只让 `open_ips` 里的地址「连得上」。"""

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
        # 让出一次调度，覆盖「交错」路径而不是纯同步。
        await asyncio.sleep(0)
        raise ConnectionRefusedError(10061, "connection refused")


class SlowConnector:
    """按信号卡住的连接器：用来验「在途一轮」与「取消回收」。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, host: str, port: int) -> tuple[Any, FakeWriter]:
        self.calls.append((host, port))
        self.started.set()
        await self.release.wait()
        raise ConnectionRefusedError(10061, "connection refused")


class FakeClock:
    """可推进的 monotonic 时钟，用来验缓存 TTL 而不是真的睡 60 秒。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class FakeAudit:
    """记录审计事件顺序；可分别让意图/结果写入失败。"""

    def __init__(self, *, fail_intent: bool = False, fail_result: bool = False) -> None:
        self.fail_intent = fail_intent
        self.fail_result = fail_result
        self.events: list[tuple[str, str, Any]] = []

    async def intent(self, *, cidr: str, address_count: int) -> None:
        self.events.append(("intent", cidr, address_count))
        if self.fail_intent:
            raise RuntimeError("audit unavailable")

    async def result(self, *, cidr: str, summary: dict[str, Any]) -> None:
        self.events.append(("result", cidr, dict(summary)))
        if self.fail_result:
            raise RuntimeError("audit unavailable")


LOOPBACK = discover_service.DEFAULT_NAMESPACE_CIDR
REGISTERED = {discover_service.AUTHORIZED_CIDRS_ENV: "192.168.1.0/24"}
LOCAL_IPS = ("192.168.1.10",)


@pytest.fixture(autouse=True)
def _clean_cache() -> Any:
    """缓存/在途/轮次标记都是进程内状态，用例之间必须互不影响。"""
    discover_service.reset_cache()
    yield
    discover_service.reset_cache()


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def call(
    cidr: Any = None,
    *,
    audit: Any = None,
    connect: Any = None,
    clock: Any = None,
    environ: dict[str, str] | None = None,
    local_ips: tuple[str, ...] = (),
    subject: str = "u1",
    permission_version: str = "super|node",
    cancel: Any = None,
    wall_clock: Any = None,
) -> Any:
    """统一的调用口：默认「无授权网段 + 无本机接口」——只剩回环可用。"""
    return discover_service.discover(
        cidr,
        subject=subject,
        permission_version=permission_version,
        audit=audit if audit is not None else FakeAudit(),
        cancel=cancel,
        connect=connect if connect is not None else FakeConnector(),
        clock=clock if clock is not None else FakeClock(),
        wall_clock=wall_clock,
        environ=environ if environ is not None else {},
        local_ips=local_ips,
    )


def _err(coro: Any) -> ApiError:
    with pytest.raises(ApiError) as excinfo:
        run(coro)
    return excinfo.value


# --- ① 缺省命名空间只探 127.0.0.1/32，显式 ::1/128 -----------------------------


def test_default_namespace_is_single_loopback_address() -> None:
    connector = FakeConnector(open_ips={"127.0.0.1"})
    data = run(call(None, connect=connector))

    assert data["cidr"] == LOOPBACK
    assert [item["ip"] for item in data["items"]] == ["127.0.0.1"]
    assert connector.calls == [("127.0.0.1", 22)]
    assert data["scanned"] == 1
    assert data["reachable"] == [{"ip": "127.0.0.1", "reachable": True}]
    assert data["truncated"] is False
    assert data["cached"] is False
    assert set(data["items"][0]) == {
        "ip",
        "port",
        "reachable",
        "latency_ms",
        "timed_out",
    }


def test_explicit_ipv6_loopback_is_allowed() -> None:
    connector = FakeConnector()
    data = run(call("::1/128", connect=connector))

    assert data["cidr"] == "::1/128"
    assert connector.calls == [("::1", 22)]


def test_other_ipv6_is_not_ready() -> None:
    connector = FakeConnector()
    error = _err(call("fd00::/64", connect=connector))

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_whole_127_slash_8_is_refused_without_connecting() -> None:
    connector = FakeConnector()
    error = _err(call("127.0.0.0/8", connect=connector))

    assert error.err == "common.not_ready"
    assert connector.calls == []


# --- ② 非回环：未登记 / 不 on-link / 非法 都在建连前拒绝 -----------------------


def test_unregistered_rfc1918_is_not_ready() -> None:
    connector = FakeConnector()
    error = _err(call("192.168.1.0/24", connect=connector, local_ips=LOCAL_IPS))

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_public_network_is_not_ready() -> None:
    connector = FakeConnector()
    error = _err(call("8.8.8.0/24", connect=connector, environ=REGISTERED))

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_registered_but_not_on_link_is_not_ready() -> None:
    connector = FakeConnector()
    error = _err(
        call(
            "192.168.1.0/24",
            connect=connector,
            environ=REGISTERED,
            local_ips=("10.9.9.9",),
        )
    )

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_registered_and_on_link_is_scanned() -> None:
    connector = FakeConnector(open_ips={"192.168.1.1"})
    data = run(
        call(
            "192.168.1.0/24",
            connect=connector,
            environ=REGISTERED,
            local_ips=LOCAL_IPS,
        )
    )

    assert data["cidr"] == "192.168.1.0/24"
    assert data["scanned"] == 254
    assert data["reachable"] == [{"ip": "192.168.1.1", "reachable": True}]
    # 只探 22，且只探该网段：网络/广播地址不在候选里。
    assert {port for _, port in connector.calls} == {22}
    assert "192.168.1.0" not in {ip for ip, _ in connector.calls}
    assert "192.168.1.255" not in {ip for ip, _ in connector.calls}


def test_registered_subnet_must_be_within_rfc1918() -> None:
    error = _err(
        call(
            LOOPBACK,
            environ={"DFC_NODE_DISCOVER_CIDRS": "203.0.113.0/24"},
        )
    )

    assert error.err == "common.not_ready"


def test_oversized_range_is_rejected_before_enumerating_addresses() -> None:
    """1677 万地址的 /8 必须先拒绝：枚举一次的代价是 31 秒，客户端等不到响应。"""

    enumerated: list[str] = []

    def spy(network):  # type: ignore[no-untyped-def]
        enumerated.append(str(network))
        return []

    network, _ = discover_service.resolve_network("10.0.0.0/31")
    assert str(network) == "10.0.0.0/31"
    assert discover_service._candidate_count(network) == 2

    original = discover_service.candidate_addresses
    discover_service.candidate_addresses = spy
    try:
        error = _err(
            call(
                "10.0.0.0/8",
                environ={"DFC_NODE_DISCOVER_CIDRS": "10.0.0.0/8"},
                local_ips=("10.0.0.5",),
            )
        )
    finally:
        discover_service.candidate_addresses = original

    assert error.err == "common.bad_param"
    assert "16777214" in error.message
    assert enumerated == []


def test_invalid_and_empty_cidr_are_bad_param() -> None:
    connector = FakeConnector()
    for value in ("", "not-a-cidr", 12345, "192.168.1.0/33"):
        error = _err(call(value, connect=connector, environ=REGISTERED, local_ips=LOCAL_IPS))
        assert error.err == "common.bad_param", value
    assert connector.calls == []


def test_generated_at_uses_wall_clock_not_monotonic() -> None:
    """`clock` 是单调时钟（FakeClock 从 0 起），换算日期会退回 1970 年。"""

    data = run(
        call(
            None,
            connect=FakeConnector(open_ips=set()),
            wall_clock=lambda: 1_765_000_000.0,
            environ={},
            local_ips=(),
        )
    )

    assert data["generated_at"] == "2025-12-06T05:46:40.000000Z"


# --- ③ 候选上限：超数先拒绝（不截前 1024），/31 /32 枚举 ----------------------


def test_oversized_range_is_rejected_instead_of_truncated() -> None:
    connector = FakeConnector()
    error = _err(
        call(
            "10.0.0.0/21",  # 2046 个可用地址
            connect=connector,
            environ={"DFC_NODE_DISCOVER_CIDRS": "10.0.0.0/8"},
            local_ips=("10.0.0.5",),
        )
    )

    assert error.err == "common.bad_param"
    assert "1024" in error.message
    assert connector.calls == []


def test_1022_candidates_are_allowed() -> None:
    connector = FakeConnector()
    data = run(
        call(
            "10.0.0.0/22",
            connect=connector,
            environ={"DFC_NODE_DISCOVER_CIDRS": "10.0.0.0/22"},
            local_ips=("10.0.0.5",),
        )
    )

    assert data["scanned"] == 1022
    assert data["truncated"] is False


def test_slash_31_and_32_enumerate_usable_addresses() -> None:
    connector = FakeConnector()
    data = run(
        call(
            "10.0.0.0/31",
            connect=connector,
            environ={"DFC_NODE_DISCOVER_CIDRS": "10.0.0.0/8"},
            local_ips=("10.0.0.5",),
        )
    )
    assert [item["ip"] for item in data["items"]] == ["10.0.0.0", "10.0.0.1"]

    connector = FakeConnector()
    data = run(
        call(
            "10.0.0.7/32",
            connect=connector,
            environ={"DFC_NODE_DISCOVER_CIDRS": "10.0.0.0/8"},
            local_ips=("10.0.0.5",),
        )
    )
    assert [item["ip"] for item in data["items"]] == ["10.0.0.7"]


# --- ④ 审计先于建连；审计不可用不建连 -----------------------------------------


def test_audit_intent_precedes_first_connection() -> None:
    audit = FakeAudit()
    connector = FakeConnector(open_ips={"127.0.0.1"})
    run(call(None, audit=audit, connect=connector))

    assert [event[0] for event in audit.events] == ["intent", "result"]
    assert audit.events[0][1] == LOOPBACK
    assert audit.events[0][2] == 1
    summary = audit.events[1][2]
    assert summary["scanned"] == 1
    assert summary["reachable"] == 1


def test_audit_intent_failure_blocks_connections() -> None:
    audit = FakeAudit(fail_intent=True)
    connector = FakeConnector()
    error = _err(call(None, audit=audit, connect=connector))

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_missing_audit_sink_blocks_connections() -> None:
    connector = FakeConnector()
    error = _err(
        discover_service.discover(
            None,
            subject="u1",
            permission_version="super|node",
            audit=None,
            connect=connector,
            clock=FakeClock(),
            environ={},
            local_ips=(),
        )
    )

    assert error.err == "common.not_ready"
    assert connector.calls == []


def test_audit_result_failure_keeps_probe_facts() -> None:
    audit = FakeAudit(fail_result=True)
    connector = FakeConnector(open_ips={"127.0.0.1"})
    data = run(call(None, audit=audit, connect=connector))

    assert data["reachable"] == [{"ip": "127.0.0.1", "reachable": True}]


# --- ⑤ 缓存：60s、键绑定主体/权限版本/授权修订、命中不续期 ------------------


def test_cache_hit_does_not_reprobe_or_extend_ttl() -> None:
    clock = FakeClock()
    connector = FakeConnector()
    first = run(call(None, connect=connector, clock=clock))
    generated_at = first["generated_at"]

    clock.advance(30.0)
    second = run(call(None, connect=connector, clock=clock))

    assert second["cached"] is True
    assert second["generated_at"] == generated_at
    assert len(connector.calls) == 1

    clock.advance(31.0)  # 61s > 60s：从创建时刻算，不随命中滑动
    third = run(call(None, connect=connector, clock=clock))

    assert third["cached"] is False
    assert len(connector.calls) == 2


def test_cache_is_isolated_by_subject_and_permission_version() -> None:
    clock = FakeClock()
    connector = FakeConnector()
    run(call(None, connect=connector, clock=clock))
    run(call(None, connect=connector, clock=clock, subject="u2"))
    run(call(None, connect=connector, clock=clock, permission_version="super|node,meta"))

    assert len(connector.calls) == 3


def test_cache_is_isolated_by_authorization_revision() -> None:
    clock = FakeClock()
    connector = FakeConnector()
    base = {"DFC_NODE_DISCOVER_CIDRS": "192.168.1.0/24"}
    run(
        call(
            "192.168.1.0/24",
            connect=connector,
            clock=clock,
            environ=base,
            local_ips=LOCAL_IPS,
        )
    )
    changed = dict(base, DFC_NODE_DISCOVER_REVISION="2026-12-05.r2")
    second = run(
        call(
            "192.168.1.0/24",
            connect=connector,
            clock=clock,
            environ=changed,
            local_ips=LOCAL_IPS,
        )
    )

    assert second["cached"] is False
    assert len(connector.calls) == 508


def test_cache_keeps_at_most_sixteen_snapshots() -> None:
    clock = FakeClock()
    connector = FakeConnector()
    for index in range(17):
        run(call(None, connect=connector, clock=clock, subject=f"u{index}"))

    assert discover_service.cache_size() == discover_service.CACHE_LIMIT == 16
    # 被挤掉的那份必须重扫，而不是继续命中。
    connector.calls.clear()
    run(call(None, connect=connector, clock=clock, subject="u0"))
    assert len(connector.calls) == 1


# --- ⑥ 并发与取消 -------------------------------------------------------------


def test_second_round_while_one_is_running_is_not_ready() -> None:
    async def scenario() -> tuple[ApiError, Any]:
        connector = SlowConnector()
        clock = FakeClock()
        first = asyncio.create_task(
            discover_service.discover(
                None,
                subject="u1",
                permission_version="super|node",
                audit=FakeAudit(),
                connect=connector,
                clock=clock,
                environ={},
                local_ips=(),
            )
        )
        await connector.started.wait()
        with pytest.raises(ApiError) as excinfo:
            await discover_service.discover(
                None,
                subject="u2",
                permission_version="super|node",
                audit=FakeAudit(),
                connect=FakeConnector(),
                clock=clock,
                environ={},
                local_ips=(),
            )
        connector.release.set()
        return excinfo.value, await first

    error, data = run(scenario())

    assert error.err == "common.not_ready"
    assert data["scanned"] == 1


def test_cancel_marks_unstarted_addresses_as_not_completed() -> None:
    async def scenario() -> tuple[dict[str, Any], FakeConnector]:
        cancel = asyncio.Event()
        cancel.set()
        connector = FakeConnector()
        data = await discover_service.discover(
            "192.168.1.0/24",
            subject="u1",
            permission_version="super|node",
            audit=FakeAudit(),
            cancel=cancel,
            connect=connector,
            clock=time.monotonic,
            environ=REGISTERED,
            local_ips=LOCAL_IPS,
        )
        return data, connector

    data, connector = run(scenario())

    # 取消在建连之前生效：拿同一个 connector 实例看它一次都没被调用。
    # 早前这里是 `assert connector_calls_are_zero(True)` —— 一个永远返回 True 的
    # 占位函数，取消语义其实没被验证。
    assert connector.calls == [], connector.calls
    assert data["scanned"] == 0
    assert data["truncated"] is True
    assert data["deadline_exceeded"] is False
    assert all(item["timed_out"] for item in data["items"])


def test_budget_exhaustion_sets_truncated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(discover_service, "TOTAL_BUDGET", 0.05)

    class SlowishConnector(FakeConnector):
        async def __call__(self, host: str, port: int) -> tuple[Any, FakeWriter]:
            await asyncio.sleep(0.2)
            return await super().__call__(host, port)

    data = run(
        call(
            "192.168.1.0/24",
            connect=SlowishConnector(),
            clock=time.monotonic,
            environ=REGISTERED,
            local_ips=LOCAL_IPS,
        )
    )

    assert data["truncated"] is True
    assert data["deadline_exceeded"] is True
    assert data["scanned"] < 254


# --- ⑦ handler 契约：权限与路由顺序 -------------------------------------------


def test_handler_requires_super_node_operate_and_keeps_route_order() -> None:
    from dfc.web.handlers import node as node_handler

    handler_class = node_handler.NodeDiscoverHandler
    assert handler_class.required_perms == {"POST": node_handler.NODE_OPERATE}

    patterns = [pattern for pattern, _ in node_handler.ROUTES]
    discover_index = patterns.index(node_handler.API_PREFIX + "/nodes/discover")
    detail_index = patterns.index(node_handler.API_PREFIX + "/nodes/([^/]+)")
    assert discover_index < detail_index
