"""task-73 真机网段扫描证据（真实 socket、真实本机私网网段、真实 8s 预算）。

用法（仓库根）：

    DFC_ENV=test python deploy/evidence/task73-scan.py

与 `deploy/evidence/task73-discover.txt` 的区别：那份走 HTTP handler，只覆盖了回环
单地址与「拒绝」路径；本脚本直接调 `dfc.services.node.discover.discover()`，但把
`connect` 留空（= `asyncio.open_connection`，真实 TCP/22 建连）、`clock` 留空
（= `time.monotonic`），因此 1024 上限与 8s 预算在真实网段上被实际触发。
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import socket
import sys
import time
from typing import Any

from dfc.common.errors import ApiError
from dfc.services.node import discover as disc


class Audit:
    """记录真实审计调用顺序（discover 要求 audit 非 None 才建连）。"""

    def __init__(self) -> None:
        self.log: list[str] = []

    async def intent(self, *, cidr: str, address_count: int) -> None:
        self.log.append(f"intent cidr={cidr} address_count={address_count}")

    async def result(self, *, cidr: str, summary: dict[str, Any]) -> None:
        self.log.append(f"result cidr={cidr} {json.dumps(summary, sort_keys=True)}")


def _interfaces() -> list[tuple[str, str, int]]:
    """本机非回环 IPv4 与掩码（不依赖 discover 内部实现，独立取一遍）。"""
    out: list[tuple[str, str, int]] = []
    for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
        ip = info[4][0]
        if ip.startswith("127."):
            continue
        out.append((ip, ip, 0))
    # 去重（getaddrinfo 会重复给出同一地址）
    seen: set[str] = set()
    unique: list[tuple[str, str, int]] = []
    for ip, raw, _ in out:
        if ip in seen:
            continue
        seen.add(ip)
        unique.append((ip, raw, 0))
    return unique


def _hosts_of(cidr: str) -> str:
    net = ipaddress.ip_network(cidr)
    if net.version == 4 and net.prefixlen < 31:
        n = net.num_addresses - 2
    else:
        n = net.num_addresses
    return f"{cidr} 候选 {n}"


async def _run(
    label: str,
    cidr: str | None,
    *,
    authorized: str,
    audit: Audit | None = None,
) -> dict[str, Any]:
    environ = dict(os.environ)
    environ[disc.AUTHORIZED_CIDRS_ENV] = authorized
    environ[disc.AUTHORIZATION_REVISION_ENV] = "rev-task73-real"
    started = time.perf_counter()
    try:
        payload = await disc.discover(
            cidr,
            subject="u_task73",
            permission_version="pv1",
            audit=audit if audit is not None else Audit(),
            environ=environ,
        )
    except ApiError as exc:
        elapsed = time.perf_counter() - started
        print(f"## {label}  {cidr!r}  -> ApiError err={exc.err} in {elapsed:.2f}s")
        print(f"   message: {exc.message}")
        return {"label": label, "err": exc.err, "elapsed": round(elapsed, 3)}
    elapsed = time.perf_counter() - started
    items = payload["items"]
    reachable = [i for i in items if i["reachable"]]
    timed_out = [i for i in items if i["timed_out"]]
    refused = [i for i in items if not i["reachable"] and not i["timed_out"]]
    print(f"## {label}  {cidr!r}  -> 200 in {elapsed:.2f}s")
    print(
        "   "
        + json.dumps(
            {
                "cidr": payload["cidr"],
                "addresses": len(items),
                "scanned": payload["scanned"],
                "reachable": len(reachable),
                "timed_out": len(timed_out),
                "refused_or_unreachable": len(refused),
                "truncated": payload["truncated"],
                "deadline_exceeded": payload["deadline_exceeded"],
                "cached": payload["cached"],
                "generated_at": payload["generated_at"],
            },
            sort_keys=True,
        )
    )
    for item in reachable[:10]:
        print(f"   reachable: {json.dumps(item, sort_keys=True)}")
    for item in refused[:5]:
        print(f"   refused:   {json.dumps(item, sort_keys=True)}")
    for item in timed_out[:5]:
        print(f"   timed-out: {json.dumps(item, sort_keys=True)}")
    if len(timed_out) > 5:
        print(f"   … 另有 {len(timed_out) - 5} 个超时项")
    return {"label": label, "elapsed": round(elapsed, 3), "payload": payload}


async def _during_round() -> None:
    """一轮扫描进行中再发起一轮：真实触达 `_ROUND_ACTIVE` 503 分支。"""

    class Slow:
        async def intent(self, *, cidr: str, address_count: int) -> None:
            return None

        async def result(self, *, cidr: str, summary: dict[str, Any]) -> None:
            return None

    async def slow_connect(ip: str, port: int):  # type: ignore[no-untyped-def]
        await asyncio.sleep(5)
        raise OSError("slow")

    environ = dict(os.environ)
    environ[disc.AUTHORIZED_CIDRS_ENV] = "192.168.0.0/24"
    environ[disc.AUTHORIZATION_REVISION_ENV] = "rev-task73-real"

    # 用 /30 让整轮至少持续 0.35s（真实 socket 会很快 refused，故这里换成慢连接桩只为
    # 触发并发闸门；该行的 connect 是桩，已在输出里标明，不计入真实扫描证据）。
    task = asyncio.create_task(
        disc.discover(
            "192.168.0.44/30",
            subject="u_task73_concurrent",
            permission_version="pv1",
            audit=Slow(),
            connect=slow_connect,
            environ=environ,
        )
    )
    await asyncio.sleep(0.2)
    try:
        await disc.discover(
            "192.168.0.44/30",
            subject="u_task73_concurrent2",
            permission_version="pv1",
            audit=Slow(),
            environ=environ,
        )
    except ApiError as exc:
        print(f"## 并发第二轮（闸门，connect 为桩）-> err={exc.err}")
        print(f"   message: {exc.message}")
    await task


def main() -> int:
    print("# task-73 真机网段扫描证据")
    print(f"# python {sys.version.split()[0]}  platform={sys.platform}")
    print("# 本机非回环 IPv4（getaddrinfo 视角）:")
    for ip, _, _ in _interfaces():
        print(f"#   {ip}")
    print("# discover 自取的本机地址视图 _local_ipv4_addresses():")
    print(f"#   {disc._local_ipv4_addresses()}")
    print(
        f"# 常量: MAX_HOSTS={disc.MAX_HOSTS} CONCURRENCY={disc.CONCURRENCY} "
        f"PROBE_TIMEOUT={disc.PROBE_TIMEOUT} TOTAL_BUDGET={disc.TOTAL_BUDGET}"
    )
    print()

    async def amain() -> None:
        # 1) 授权网段核验：登记了但与本机接口不符 → 503（真实读本机网卡）
        try:
            disc.load_authorization({disc.AUTHORIZED_CIDRS_ENV: "172.30.0.0/24"})
        except ApiError as exc:
            print(f"## 授权网段与本机接口不符 -> err={exc.err}")
            print(f"   message: {exc.message}")
        try:
            disc.load_authorization({disc.AUTHORIZED_CIDRS_ENV: "8.8.8.0/24"})
        except ApiError as exc:
            print(f"## 授权网段非 RFC1918 -> err={exc.err}")
            print(f"   message: {exc.message}")
        print()

        # 2) 真实小段：WLAN /30（含本机地址 192.168.0.45）
        await _run("WLAN /30 真实扫描", "192.168.0.44/30", authorized="192.168.0.0/24")
        # 3) 真实局域网 /26（62 个候选，真实广播域）
        await _run("WLAN /26 真实扫描", "192.168.0.0/26", authorized="192.168.0.0/24")
        # 4) 缓存命中（同主体/权限/网段/修订）
        await _run("WLAN /26 复扫（缓存）", "192.168.0.0/26", authorized="192.168.0.0/24")
        # 5) 超 1024 上限（不建连，预检拒绝）：WSL 虚拟网卡 /20 = 4094 候选
        await _run("超上限 /20 预检拒绝", "172.21.208.0/20", authorized="172.21.208.0/22")
        # 6) 未授权网段
        await _run("未授权 /24", "10.0.0.0/24", authorized="192.168.0.0/24")
        # 7) 真实预算：WSL 虚拟网卡 /22 = 1022 候选（≤1024），测 8s 预算是否截断
        await _run("WSL vEthernet /22 预算", "172.21.208.0/22", authorized="172.21.208.0/22")

        # 8) 真实预算截断：默认参数下 1024/64*0.35≈5.6s 用不满 8s 预算，因此把探测超时
        #    调到 5s（模拟真实「过滤丢包」网段上的慢连接），让 8s 预算真的成为瓶颈。
        #    仍是真实 socket（open_connection 打到真实地址），只是超时口径变长。
        saved_timeout = disc.PROBE_TIMEOUT
        disc.PROBE_TIMEOUT = 5.0
        disc.reset_cache()  # 同一 cidr/主体/修订会命中 60s 缓存，先清空
        try:
            print(
                f"# 预算截断场景：PROBE_TIMEOUT={disc.PROBE_TIMEOUT}s "
                f"（默认 {saved_timeout}s）"
            )
            await _run("WSL /22 真实预算截断", "172.21.208.0/22", authorized="172.21.208.0/22")
        finally:
            disc.PROBE_TIMEOUT = saved_timeout

        # 9) 并发闸门
        await _during_round()

    asyncio.run(amain())
    print()
    print(f"# 缓存条目数 cache_size()={disc.cache_size()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
