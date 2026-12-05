"""手动触发「扫描本网段」：给「新增节点」弹窗找**待装**节点用。

设计红线的偏差与收窄口径（用户 2026-12-06 明确要求）：

  * 设计基线是「内网离线优先、不主动扫描未知网段」（`docs/design/部署与运维.md`
    的离线优先前提 + `docs/impl/文档与实现差异.md` §3.10 第 68 条）——控制面**不应**
    自发去探别人家的网段。本轮把入口收窄成一个**用户手动点击**才发生的动作：
    没有定时任务、没有后台巡检、启动不扫、任何其它接口都不调它。
  * **只私网**：`ipaddress.ip_network(cidr).is_private` 为假一律 400，公网段、CGNAT
    之外的奇怪段都进不来；`cidr` 缺省时只取**本机某块私网网卡**的 `/24`。
  * **只 /24 与 1024 上限**：缺省自动识别的网段固定按 `/24` 归一；显式传入更大网段时
    最多取前 1024 个主机地址，并如实回 `truncated=true`（不偷偷扫完整个 /16）。
  * **只做 TCP 22 连接探测**：`asyncio.open_connection` 建连即关，**不发 SSH 版本串、
    不做 banner 握手、不试口令、不读任何数据**。连上只说明「该地址 22 端口有东西在听」，
    不能据此判定它是 DFC 节点，更不能据此认定口令可登录。这也是本节被允许存在的边界：
    它只回答「这个网段里谁开着 22」，不回答「谁的密码是什么」。
  * **60 秒进程内缓存**：连点按钮不会反复全网扫（同一网段 60s 内直接复用上一次结果）。

实现口径：

  * 并发 64、单主机 0.35s、整轮 8s 封顶（`asyncio.wait` 超时后取消剩余任务，被砍掉的
    地址如实标 `timed_out=true` 而不是假装「不可达」）；
  * 缓存是**进程内 dict**（`_CACHE`），多进程/多副本各自一份；API 重启即清空。够用，
    因为它的唯一目的是挡住短时间内的重复点击，不是持久事实。
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import socket
import time
from datetime import datetime, timezone
from itertools import islice
from typing import Any, Callable

from dfc.common.errors import ApiError, bad_param

#: 探测的端口：节点待装状态的唯一共同特征就是「装了 SSH 但还没装 DFC」（仅建连）。
SSH_PORT = 22

#: 一轮最多探多少主机地址（显式传入 /16 之类的大网段时只取前 N 个并置 truncated）。
MAX_HOSTS = 1024

#: 同时在飞的连接数上限。
CONCURRENCY = 64

#: 单主机建连超时（秒）。
PROBE_TIMEOUT = 0.35

#: 整轮墙钟上限（秒）：到点即取消剩余任务，不拖住页面 30s 的请求超时。
TOTAL_BUDGET = 8.0

#: 同一网段的结果缓存时长（秒）。
CACHE_TTL = 60.0

#: `cidr` 缺省时的网段前缀长度：只扫本机所在的一块 /24，不往外扩。
LOCAL_PREFIX = 24

#: 本机网卡地址的优选顺序（192.168 段最常见于家用/办公 LAN，其次是 10/8、172.16/12）。
_PREFERRED_SEGMENTS = (
    ipaddress.IPv4Network("192.168.0.0/16"),
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
)

#: 进程内缓存：`网段字符串 -> (写入时刻 monotonic, 响应 data)`。
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}


def reset_cache() -> None:
    """清空缓存（进程内状态；测试与「换网线后立刻重扫」都靠它）。"""
    _CACHE.clear()


def candidate_ips() -> list[str]:
    """本机可能的内网 IPv4 地址（去重，顺序稳定）。

    只查本机名字解析与默认路由出口，不做任何外部请求：`getaddrinfo` 走的是本机
    hosts/DNS 对自身主机名的解析，UDP `connect` 一个地址只是让内核选出口网卡，
    不会真的发包。取到的是候选集，私网过滤与优选在 `local_private_network()` 做。
    """
    ips: list[str] = []
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        infos = []
    for info in infos:
        ips.append(str(info[4][0]))
    try:
        ips.append(socket.gethostbyname(socket.gethostname()))
    except OSError:
        pass
    route_ip = _default_route_ip()
    if route_ip:
        ips.append(route_ip)
    return list(dict.fromkeys(ips))


def _default_route_ip() -> str | None:
    """默认路由出口地址（UDP `connect` 只做路由选择，不发包）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("192.0.2.1", 9))  # TEST-NET-1，仅用于选路，不会真的连出去
        return str(sock.getsockname()[0])
    except OSError:
        return None
    finally:
        sock.close()


def _segment_rank(address: ipaddress.IPv4Address) -> int:
    for index, segment in enumerate(_PREFERRED_SEGMENTS):
        if address in segment:
            return index
    return len(_PREFERRED_SEGMENTS)


def local_private_network() -> ipaddress.IPv4Network:
    """本机某块私网网卡的 `/24`。

    没有任何可用私网地址时返回 400 `common.bad_param`：与其瞎猜一个网段去扫，
    不如让用户显式填（前端弹窗允许手输）。
    """
    addresses: list[ipaddress.IPv4Address] = []
    for text in candidate_ips():
        try:
            address = ipaddress.IPv4Address(text)
        except ValueError:
            continue
        if address.is_loopback or address.is_link_local or address.is_unspecified:
            continue
        if not address.is_private:
            continue
        addresses.append(address)
    if not addresses:
        raise bad_param(
            "cidr",
            "没能识别出本机的内网网段，请手动填写，例如 192.168.1.0/24",
        )
    chosen = min(addresses, key=_segment_rank)
    return ipaddress.ip_network(f"{chosen}/{LOCAL_PREFIX}", strict=False)


def resolve_network(cidr: str | None) -> ipaddress.IPv4Network:
    """校验并归一化待扫网段；`None`/空串走本机自动识别。"""
    if cidr is None:
        return local_private_network()
    if not isinstance(cidr, str):
        raise bad_param("cidr", "必须是形如 192.168.1.0/24 的网段字符串")
    text = cidr.strip()
    if not text:
        return local_private_network()
    try:
        network = ipaddress.ip_network(text, strict=False)
    except ValueError:
        raise bad_param("cidr", "不是合法的网段，例如 192.168.1.0/24") from None
    if network.version != 4:
        raise bad_param("cidr", "只支持 IPv4 网段")
    if not network.is_private:
        raise bad_param("cidr", "只能扫描内网网段（10.0.0.0/8、172.16.0.0/12、192.168.0.0/16）")
    return network


def _host_list(network: ipaddress.IPv4Network) -> tuple[list[str], bool]:
    """取待探地址（最多 `MAX_HOSTS` 个）与截断标记。"""
    hosts = [str(address) for address in islice(network.hosts(), MAX_HOSTS + 1)]
    truncated = len(hosts) > MAX_HOSTS
    return hosts[:MAX_HOSTS], truncated


def _item(ip: str, *, reachable: bool, latency_ms: int | None, timed_out: bool = False) -> dict[str, Any]:
    return {
        "ip": ip,
        "port": SSH_PORT,
        "reachable": reachable,
        "latency_ms": latency_ms,
        "timed_out": timed_out,
    }


async def _probe(
    ip: str,
    *,
    connect: Callable[..., Any],
    semaphore: asyncio.Semaphore,
) -> dict[str, Any]:
    """探一个地址的 22 端口：建连成功即算可达，立刻关掉（不发任何字节）。"""
    async with semaphore:
        started = time.perf_counter()
        writer = None
        try:
            _reader, writer = await asyncio.wait_for(connect(ip, SSH_PORT), PROBE_TIMEOUT)
        except (OSError, TimeoutError):
            return _item(ip, reachable=False, latency_ms=None)
        else:
            latency_ms = int(round((time.perf_counter() - started) * 1000))
        finally:
            if writer is not None:
                with contextlib.suppress(Exception):
                    writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
    return _item(ip, reachable=True, latency_ms=latency_ms)


async def _scan(hosts: list[str], *, connect: Callable[..., Any]) -> tuple[list[dict[str, Any]], bool]:
    """并发探测全部地址，返回 (结果, 是否被 8s 总预算砍断)。"""
    if not hosts:
        return [], False
    semaphore = asyncio.Semaphore(CONCURRENCY)
    tasks = [asyncio.create_task(_probe(ip, connect=connect, semaphore=semaphore)) for ip in hosts]
    done, pending = await asyncio.wait(tasks, timeout=TOTAL_BUDGET)
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    items: list[dict[str, Any]] = []
    for ip, task in zip(hosts, tasks):
        if task in done:
            try:
                items.append(task.result())
            except (OSError, TimeoutError, asyncio.CancelledError):
                items.append(_item(ip, reachable=False, latency_ms=None))
        else:
            # 被总预算砍掉不等于「不可达」：如实标成未知，不伪造结论。
            items.append(_item(ip, reachable=False, latency_ms=None, timed_out=True))
    return items, bool(pending)


def _cached(key: str, now: float) -> dict[str, Any] | None:
    entry = _CACHE.get(key)
    if entry is None:
        return None
    stored_at, payload = entry
    if now - stored_at >= CACHE_TTL:
        _CACHE.pop(key, None)
        return None
    return payload


def _now_text() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


async def discover(
    cidr: str | None = None,
    *,
    connect: Callable[..., Any] | None = None,
    clock: Callable[[], float] | None = None,
) -> dict[str, Any]:
    """扫描一个私网网段里「22 端口开着」的地址，供页面挑出待装节点。

    返回（`data` 直接就是它）：

        {"cidr": "192.168.1.0/24",
         "items": [{"ip": …, "port": 22, "reachable": …, "latency_ms": …, "timed_out": …}, …],
         "reachable": [{"ip": …, "reachable": …}, …],
         "truncated": False, "scanned": 254, "generated_at": "…Z", "cached": False}

    `items` 是完整结果（页面按 `reachable` 过滤），`reachable` 是同一批地址的
    `{ip, reachable}` 精简视图，两个字段都回，省得消费方各自猜形状。
    """
    network = resolve_network(cidr)
    key = str(network)
    monotonic = clock or time.monotonic
    hit = _cached(key, monotonic())
    if hit is not None:
        return {**hit, "cached": True}
    hosts, truncated = _host_list(network)
    items, cut = await _scan(hosts, connect=connect or asyncio.open_connection)
    payload: dict[str, Any] = {
        "cidr": key,
        "items": items,
        "reachable": [{"ip": item["ip"], "reachable": item["reachable"]} for item in items],
        "truncated": truncated,
        "scanned": len(hosts),
        "generated_at": _now_text(),
        "cached": False,
        "deadline_exceeded": cut,
    }
    _CACHE[key] = (monotonic(), payload)
    return payload


__all__ = [
    "CACHE_TTL",
    "CONCURRENCY",
    "MAX_HOSTS",
    "PROBE_TIMEOUT",
    "SSH_PORT",
    "TOTAL_BUDGET",
    "discover",
    "local_private_network",
    "reset_cache",
    "resolve_network",
]
