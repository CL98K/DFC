"""节点候选发现（显式手动触发；契约 §8.6 :1316-1323、《部署与运维》:221）。

本模块只回答一个事实：**某个地址的 TCP/22 能不能建连**。建连成功后立即关闭，
不发 SSH 握手、不读 banner、不试口令、不安装、不注册，也不改节点的在线/准入状态。

口径（12-05 设计收紧后）：

* 仅「当前有效 SUPER 且启用 node 模块」可调（权限在 handler 层用 ``node.operate``
  声明，见 `dfc/web/handlers/node.py`），GET/刷新/后台/登记/缓存失效都不探测；
* 缺省命名空间固定 ``127.0.0.1/32``（探测 API 进程所在 netns），显式放行
  ``::1/128``；不扫整个 ``127/8``，也不猜浏览器/反代/容器/WSL 宿主的 localhost；
* 非回环只允许**部署清单登记**的 RFC1918 网段（``DFC_NODE_DISCOVER_CIDRS``，
  逗号分隔），且该网段必须与本机某块网卡的地址 on-link（接口归属可核），否则
  503 `common.not_ready`；**不用 ``is_private`` 代替授权**、不擅自推断 /24；
* 整段候选数 ≤ :data:`MAX_HOSTS`，超数**先拒绝**（400 `common.bad_param`），
  绝不「截前 1024」；IPv4 /31、/32 按合法可用地址枚举，其余去掉网络/广播地址；
* 单连接 ≤ :data:`PROBE_TIMEOUT`、整轮 ≤ :data:`TOTAL_BUDGET`、总并发
  ≤ :data:`CONCURRENCY`；每进程同时只允许一轮实际扫描，繁忙 503；
* 缓存：固定 60s、每进程最多 :data:`CACHE_LIMIT` 个快照、同键 singleflight；
  键绑定「主体 + 权限版本 + 执行网络命名空间 + 规范 CIDR + 授权范围修订」，
  命中前已重查授权，撤权/范围变化立即失效；命中不续期、不改 ``generated_at``；
* 建连**之前**先追加审计意图；审计写不进去就不建连（503）。撤权/断连由调用方
  传 ``cancel`` 事件，取消未完成的连接并回收。

与旧「内网离线优先、不主动扫描未知网段」红线的偏差已按用户要求收窄为「仅手动、
仅回环/已登记私网、仅 TCP 22、整段不超 1024」，差异台账 §3.10 有对应条目。
"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import socket
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from dfc.common.errors import ApiError, bad_param

#: 只探测 SSH 端口；不开放其它端口参数（契约 :1320）。
SSH_PORT = 22
#: 单轮候选上限：超过就拒绝，不截断（契约 :1319）。
MAX_HOSTS = 1024
#: 总并发上限（契约 :1320）。
CONCURRENCY = 64
#: 单连接建连超时（秒）。
PROBE_TIMEOUT = 0.35
#: 整轮预算（秒）。
TOTAL_BUDGET = 8.0
#: 缓存有效期（秒），固定不滑动。
CACHE_TTL = 60.0
#: 每进程最多保留的快照数。
CACHE_LIMIT = 16

#: 缺省命名空间：API 进程自己所在 netns 的回环单地址。
DEFAULT_NAMESPACE_CIDR = "127.0.0.1/32"
#: 显式放行的 IPv6 回环。
LOOPBACK_V6_CIDR = "::1/128"

#: 部署清单登记的「授权扫描网段」与「授权范围修订」。
AUTHORIZED_CIDRS_ENV = "DFC_NODE_DISCOVER_CIDRS"
AUTHORIZATION_REVISION_ENV = "DFC_NODE_DISCOVER_REVISION"

#: 允许的私网范围（RFC1918）；回环另有单独放行，不走这里。
_RFC1918: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
)

#: 回环 /8：只放行其中的单地址 127.0.0.1/32（契约 :1318）。
_LOOPBACK_V4 = ipaddress.ip_network("127.0.0.0/8")

_RunResult = dict[str, Any]


class InstallSink(Protocol):
    """审计下沉口：意图必须在建连前写入，结果在扫描结束后写入。"""

    async def intent(self, *, cidr: str, address_count: int) -> None:
        """追加「即将扫描」的脱敏意图；抛异常即视为审计不可用。"""

    async def result(self, *, cidr: str, summary: Mapping[str, Any]) -> None:
        """追加结果/超时摘要（计数与安全结果，不含口令、banner）。"""


@dataclass(frozen=True)
class Authorization:
    """本轮被授权的非回环网段与授权范围修订号。"""

    networks: tuple[ipaddress.IPv4Network, ...] = ()
    revision: str = ""


@dataclass
class _Snapshot:
    """一份缓存快照：创建时刻（不随命中滑动）+ 已生成好的响应体。"""

    created_at: float
    payload: _RunResult


#: 缓存：键已绑定主体/权限版本/命名空间/规范 CIDR/授权修订。
_CACHE: dict[str, _Snapshot] = {}
#: 同键 singleflight：正在扫的键集合。
_INFLIGHT: set[str] = set()
#: 每进程只允许一轮实际扫描（不排无界队列）。
_ROUND_ACTIVE = False


def reset_cache() -> None:
    """清空缓存与在途标记（仅测试与进程内复位用）。"""
    global _ROUND_ACTIVE
    _CACHE.clear()
    _INFLIGHT.clear()
    _ROUND_ACTIVE = False


def cache_size() -> int:
    """当前快照数（供测试与探针核对 16 上限）。"""
    return len(_CACHE)


# ---------------------------------------------------------------------------
# 授权与接口归属
# ---------------------------------------------------------------------------


def _local_ipv4_addresses() -> tuple[str, ...]:
    """本机 IPv4 地址：默认路由出口 + 主机名解析结果（去重）。"""
    found: list[str] = []
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # UDP connect 只选路、不发包。
        sock.connect(("192.0.2.1", 9))
        found.append(sock.getsockname()[0])
    except OSError:
        pass
    finally:
        sock.close()
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)
    except OSError:
        infos = []
    for info in infos:
        found.append(str(info[4][0]))
    unique: list[str] = []
    for address in found:
        if address not in unique:
            unique.append(address)
    return tuple(unique)


def load_authorization(
    environ: Mapping[str, str] | None = None,
    local_ips: Iterable[str] | None = None,
) -> Authorization:
    """读部署清单登记的授权网段，并核验与本机接口的归属。

    只接受 RFC1918 IPv4；网段必须与本机某块网卡的地址 on-link（即存在本机地址落在
    该网段内），否则视为「接口事实缺失或无法核实」→ 503 `common.not_ready`。
    未登记任何网段是合法状态：此时只剩回环单地址可用。
    """
    env = os.environ if environ is None else environ
    raw = (env.get(AUTHORIZED_CIDRS_ENV) or "").strip()
    revision = (env.get(AUTHORIZATION_REVISION_ENV) or "").strip()
    if not raw:
        return Authorization((), revision)
    networks: list[ipaddress.IPv4Network] = []
    for part in raw.split(","):
        text = part.strip()
        if not text:
            continue
        try:
            network = ipaddress.ip_network(text)
        except ValueError as exc:
            raise ApiError(
                "common.not_ready",
                f"部署清单登记的授权网段 {text!r} 不是合法 CIDR：{exc}",
            ) from exc
        if network.version != 4 or not any(
            network.subnet_of(scope) for scope in _RFC1918
        ):
            raise ApiError(
                "common.not_ready",
                f"部署清单登记的授权网段 {network} 不是 RFC1918 私网网段",
            )
        networks.append(network)
    if not networks:
        return Authorization((), revision)
    ips = tuple(local_ips) if local_ips is not None else _local_ipv4_addresses()
    addresses: list[ipaddress.IPv4Address] = []
    for ip in ips:
        try:
            parsed = ipaddress.ip_address(ip)
        except ValueError:
            continue
        if parsed.version == 4:
            addresses.append(parsed)  # type: ignore[arg-type]
    for network in networks:
        if not any(address in network for address in addresses):
            raise ApiError(
                "common.not_ready",
                f"授权网段 {network} 与本机接口归属不符（本机地址："
                + ("、".join(ips) or "无")
                + "），不建立任何连接",
            )
    if not revision:
        revision = "|".join(str(network) for network in networks)
    return Authorization(tuple(networks), revision)


def _namespace_id() -> str:
    """执行网络命名空间标识：本进程 pid（回环探测落在同一 netns）。"""
    return f"pid:{os.getpid()}"


# ---------------------------------------------------------------------------
# 请求网段解析
# ---------------------------------------------------------------------------


def _parse_network(cidr: Any) -> ipaddress.IPv4Network | ipaddress.IPv6Network:
    if not isinstance(cidr, str):
        raise bad_param("cidr", "cidr 必须是字符串，例如 192.168.1.0/24")
    text = cidr.strip()
    if not text:
        raise bad_param("cidr", "cidr 不能是空串；省略该字段表示 127.0.0.1/32")
    try:
        return ipaddress.ip_network(text)
    except ValueError as exc:
        raise bad_param("cidr", f"cidr 不是合法网段：{text!r}") from exc


def _is_loopback_request(
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
) -> bool:
    """是否落在「允许的回环单地址」上（127.0.0.1/32 或 ::1/128）。"""
    if network.version == 4:
        return str(network) == DEFAULT_NAMESPACE_CIDR
    return str(network) == LOOPBACK_V6_CIDR


def candidate_addresses(
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
) -> list[str]:
    """枚举候选地址：IPv4 /31、/32 取全部可用地址，其余去网络/广播；IPv6 单地址。"""
    if network.version == 6:
        return [str(network.network_address)]
    if network.prefixlen >= 31:
        return [str(address) for address in network]
    return [str(address) for address in network.hosts()]


def _candidate_count(
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
) -> int:
    """候选地址数量，不枚举地址（与 :func:`candidate_addresses` 口径对齐）。"""
    if network.version == 6:
        return 1
    if network.prefixlen >= 31:
        return network.num_addresses
    return network.num_addresses - 2


def resolve_network(
    cidr: Any,
) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, list[str]]:
    """把请求解析成「规范网段 + 候选地址」，并在探测前完成全部拒绝。

    拒绝口径：语法非法/空串/未知类型 → 400；未授权、越界、超数 → 400/503 在
    调用方区分。这里只负责解析与候选枚举，授权判定见 :func:`_gate`。
    """
    if cidr is None:
        network = ipaddress.ip_network(DEFAULT_NAMESPACE_CIDR)
    else:
        network = _parse_network(cidr)
    if (
        network.version == 4
        and network.overlaps(_LOOPBACK_V4)
        and not _is_loopback_request(network)
    ):
        raise ApiError(
            "common.not_ready",
            "不扫描整个 127/8；缺省命名空间请省略 cidr 或显式使用 127.0.0.1/32",
        )
    if network.version == 6:
        if not _is_loopback_request(network):
            raise ApiError(
                "common.not_ready",
                f"IPv6 仅放行 {LOOPBACK_V6_CIDR}；收到 {network}",
            )
        return network, candidate_addresses(network)
    count = _candidate_count(network)
    if count > MAX_HOSTS:
        raise bad_param(
            "cidr",
            f"该网段有 {count} 个候选地址，超过单轮上限 {MAX_HOSTS}；"
            "请缩小网段（本接口不做截断扫描）",
        )
    return network, candidate_addresses(network)


def _gate(
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
    authorization: Authorization,
) -> None:
    """授权门禁：回环单地址之外的网段必须完整落在已登记授权范围内。"""
    if _is_loopback_request(network):
        return
    if network.version == 4 and network.overlaps(_LOOPBACK_V4):
        raise ApiError(
            "common.not_ready",
            "不扫描整个 127/8；缺省命名空间请省略 cidr 或显式使用 127.0.0.1/32",
        )
    for scope in authorization.networks:
        if network.subnet_of(scope):
            return
    raise ApiError(
        "common.not_ready",
        f"网段 {network} 未在部署清单登记授权（{AUTHORIZED_CIDRS_ENV}），"
        "不建立任何连接",
    )


# ---------------------------------------------------------------------------
# 探测
# ---------------------------------------------------------------------------


async def _probe(
    ip: str,
    connect: Callable[[str, int], Awaitable[tuple[Any, Any]]],
) -> dict[str, Any]:
    """对单个地址做一次 TCP/22 建连，返回契约要求的 item 形状。"""
    writer: Any = None
    started = time.monotonic()
    try:
        _reader, writer = await asyncio.wait_for(
            connect(ip, SSH_PORT), PROBE_TIMEOUT
        )
    except (TimeoutError, asyncio.TimeoutError):
        return {
            "ip": ip,
            "port": SSH_PORT,
            "reachable": False,
            "latency_ms": None,
            "timed_out": True,
        }
    except OSError:
        return {
            "ip": ip,
            "port": SSH_PORT,
            "reachable": False,
            "latency_ms": round((time.monotonic() - started) * 1000, 3),
            "timed_out": False,
        }
    else:
        latency = round((time.monotonic() - started) * 1000, 3)
        return {
            "ip": ip,
            "port": SSH_PORT,
            "reachable": True,
            "latency_ms": latency,
            "timed_out": False,
        }
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:  # noqa: BLE001 - 关闭失败不能影响其它地址
                pass


async def _scan(
    hosts: list[str],
    *,
    connect: Callable[[str, int], Awaitable[tuple[Any, Any]]],
    cancel: asyncio.Event | None,
    clock: Callable[[], float],
) -> tuple[list[dict[str, Any]], int, bool, bool]:
    """并发探测一批地址，返回 (items, scanned, deadline_exceeded, cancelled)。"""
    results: list[dict[str, Any] | None] = [None] * len(hosts)
    queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
    for index, ip in enumerate(hosts):
        queue.put_nowait((index, ip))
    deadline = clock() + TOTAL_BUDGET
    state = {"deadline": False, "cancelled": False}

    async def worker() -> None:
        while True:
            if cancel is not None and cancel.is_set():
                state["cancelled"] = True
                return
            remaining = deadline - clock()
            if remaining <= 0:
                state["deadline"] = True
                return
            try:
                index, ip = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                item = await asyncio.wait_for(_probe(ip, connect), remaining)
            except (TimeoutError, asyncio.TimeoutError):
                # 剩余预算不够完成这次建连：记成未开始，不冒充「已完成」。
                state["deadline"] = True
                return
            results[index] = item

    workers = [asyncio.create_task(worker()) for _ in range(CONCURRENCY)]
    try:
        await asyncio.gather(*workers)
    finally:
        for task in workers:
            if not task.done():
                task.cancel()
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)

    items: list[dict[str, Any]] = []
    scanned = 0
    for ip, item in zip(hosts, results, strict=True):
        if item is None:
            items.append(
                {
                    "ip": ip,
                    "port": SSH_PORT,
                    "reachable": False,
                    "latency_ms": None,
                    "timed_out": True,
                }
            )
        else:
            items.append(item)
            scanned += 1
    return items, scanned, state["deadline"], state["cancelled"]


# ---------------------------------------------------------------------------
# 缓存
# ---------------------------------------------------------------------------


def _now_text(wall_clock: Callable[[], float]) -> str:
    """生成响应里的 ``generated_at``。

    只用墙上时钟：``clock`` 是单调时钟（预算/缓存），换算成日期会得到 1970 年。
    """
    return (
        datetime.fromtimestamp(wall_clock(), tz=UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _prune(now: float) -> None:
    for key, snapshot in list(_CACHE.items()):
        if now - snapshot.created_at >= CACHE_TTL:
            _CACHE.pop(key, None)


def _store(key: str, now: float, payload: _RunResult) -> None:
    _prune(now)
    _CACHE[key] = _Snapshot(created_at=now, payload=payload)
    while len(_CACHE) > CACHE_LIMIT:
        oldest = min(_CACHE, key=lambda item: _CACHE[item].created_at)
        _CACHE.pop(oldest, None)


def _cache_key(
    *,
    subject: str,
    permission_version: str,
    namespace: str,
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
    revision: str,
) -> str:
    return "\x1f".join((subject, permission_version, namespace, str(network), revision))


# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------


async def discover(
    cidr: Any = None,
    *,
    subject: str,
    permission_version: str,
    audit: InstallSink | None,
    cancel: asyncio.Event | None = None,
    connect: Callable[[str, int], Awaitable[tuple[Any, Any]]] | None = None,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] | None = None,
    environ: Mapping[str, str] | None = None,
    local_ips: Iterable[str] | None = None,
) -> _RunResult:
    """执行一轮（或命中缓存）手动节点发现。

    ``audit`` 必须在建连前成功写入意图；为 ``None`` 或写入失败一律 503，且
    **不建立任何连接**。缓存键绑定主体/权限版本/命名空间/规范 CIDR/授权修订，
    调用方（handler）负责把当前登录主体的 id 与权限版本传进来。
    """
    global _ROUND_ACTIVE

    authorization = load_authorization(environ, local_ips)
    network, hosts = resolve_network(cidr)
    _gate(network, authorization)
    canonical = str(network)
    namespace = _namespace_id()
    key = _cache_key(
        subject=subject,
        permission_version=permission_version,
        namespace=namespace,
        network=network,
        revision=authorization.revision,
    )
    now = clock()
    snapshot = _CACHE.get(key)
    if snapshot is not None and now - snapshot.created_at < CACHE_TTL:
        return {**snapshot.payload, "cached": True}

    if audit is None:
        raise ApiError("common.not_ready", "扫描审计不可用，未建立任何连接")
    if key in _INFLIGHT or _ROUND_ACTIVE:
        raise ApiError(
            "common.not_ready", "当前已有网段扫描在进行，请稍后重试"
        )

    connector = connect or asyncio.open_connection
    _INFLIGHT.add(key)
    _ROUND_ACTIVE = True
    try:
        try:
            await audit.intent(cidr=canonical, address_count=len(hosts))
        except Exception as exc:  # noqa: BLE001 - 审计失败即不建连
            raise ApiError(
                "common.not_ready", "扫描审计不可用，未建立任何连接"
            ) from exc

        items, scanned, deadline_exceeded, cancelled = await _scan(
            hosts, connect=connector, cancel=cancel, clock=clock
        )
    finally:
        _INFLIGHT.discard(key)
        _ROUND_ACTIVE = False

    reachable = [{"ip": item["ip"], "reachable": True} for item in items if item["reachable"]]
    payload: _RunResult = {
        "cidr": canonical,
        "items": items,
        "reachable": reachable,
        "truncated": bool(deadline_exceeded or cancelled),
        "scanned": scanned,
        "generated_at": _now_text(wall_clock if wall_clock is not None else time.time),
        "cached": False,
        "deadline_exceeded": bool(deadline_exceeded),
    }
    summary = {
        "address_count": len(hosts),
        "scanned": scanned,
        "reachable": len(reachable),
        "timed_out": sum(1 for item in items if item["timed_out"]),
        "truncated": payload["truncated"],
        "deadline_exceeded": payload["deadline_exceeded"],
        "cancelled": bool(cancelled),
    }
    try:
        await audit.result(cidr=canonical, summary=summary)
    except Exception:  # noqa: BLE001 - 结果审计失败不能吞掉已完成的探测事实
        pass
    if not cancelled:
        _store(key, now, payload)
    return payload


__all__ = [
    "AUTHORIZED_CIDRS_ENV",
    "AUTHORIZATION_REVISION_ENV",
    "Authorization",
    "CACHE_LIMIT",
    "CACHE_TTL",
    "CONCURRENCY",
    "DEFAULT_NAMESPACE_CIDR",
    "LOOPBACK_V6_CIDR",
    "MAX_HOSTS",
    "PROBE_TIMEOUT",
    "SSH_PORT",
    "TOTAL_BUDGET",
    "candidate_addresses",
    "cache_size",
    "discover",
    "load_authorization",
    "reset_cache",
    "resolve_network",
]
