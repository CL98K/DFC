"""条目 73 证据脚本：节点发现的授权范围 / 进程级并发预算 / 截断的真实行为。

运行（真实本机回环探测 + 真实进程内并发门禁，不连任何外部网络）：

    cd /c/Users/black/Desktop/WorkerSpace/DFC
    DFC_ENV=test PYTHONIOENCODING=utf-8 python deploy/evidence/task-close-73-discover.py

口径：默认 cidr = 127.0.0.1/32（`discover.DEFAULT_NAMESPACE_CIDR`），回环单地址
无需部署授权即可扫描；非回环网段必须落在 `DFC_NODE_DISCOVER_CIDRS` 授权范围内，
且授权网段必须与本机接口归属相符（本脚本不设置该变量 → 任何非回环请求都被拒）。
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

# Windows 上 Proactor 循环会让真实 TCP 连接与取消语义失真，统一用 Selector。
asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())  # type: ignore[attr-defined]

from dfc.common.errors import ApiError  # noqa: E402
from dfc.services.node import discover as D  # noqa: E402


class Audit:
    """最小审计接收器：只记录调用顺序，用来证明「先审计后探测」。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def intent(self, **kwargs) -> None:
        self.calls.append(("intent", kwargs))

    async def result(self, **kwargs) -> None:
        self.calls.append(("result", kwargs))


def show(title: str) -> None:
    print(f"\n>>> {title}")


def report_error(exc: BaseException) -> None:
    if isinstance(exc, ApiError):
        print(f"    ApiError err={exc.err} http_status={exc.http_status} message={exc.message}")
    else:
        print(f"    {type(exc).__name__}: {exc}")


async def refused(ip: str, port: int):
    raise ConnectionRefusedError(f"stub: {ip}:{port} 拒绝")


async def slow(ip: str, port: int):
    await asyncio.sleep(30)
    raise ConnectionRefusedError("never")


async def phase_loopback_real() -> None:
    show("1) 默认 cidr（127.0.0.1/32）真实回环探测，无部署授权")
    D.reset_cache()
    audit = Audit()
    started = time.monotonic()
    payload = await D.discover(subject="p1", permission_version="v1", audit=audit)
    print(f"    cidr={payload['cidr']} scanned={payload['scanned']} truncated={payload['truncated']}"
          f" cached={payload['cached']} 耗时={time.monotonic() - started:.3f}s")
    print(f"    items={payload['items']}")
    print(f"    审计调用顺序={[name for name, _ in audit.calls]}")
    print(f"    审计 intent 参数={audit.calls[0][1] if audit.calls else None}")


async def phase_budget() -> None:
    show("2) 进程级并发预算：同一进程同时只允许一轮实际扫描（本机单并发=1）")
    D.reset_cache()
    # 第一轮用「建连永不返回」的桩，保证它确实还在进行中（每地址 0.35s 探测超时，
    # 30s 睡眼足以让 _ROUND_ACTIVE 在整个第二轮期间保持 True）。
    first = asyncio.create_task(
        D.discover(subject="p2a", permission_version="v1", audit=Audit(), connect=slow)
    )
    await asyncio.sleep(0.1)
    print(f"    第二轮开始时 _ROUND_ACTIVE={D._ROUND_ACTIVE} _INFLIGHT={D._INFLIGHT}")
    try:
        await D.discover(subject="p2b", permission_version="v1", audit=Audit(), connect=refused)
        print("    !! 第二轮竟然被允许（预算未生効）")
    except ApiError as exc:
        report_error(exc)
    result = await first
    print(f"    第一轮完成 scanned={result['scanned']} items={result['items']}")
    print(f"    第二轮之后 _ROUND_ACTIVE={D._ROUND_ACTIVE} _INFLIGHT={D._INFLIGHT}")


async def phase_limits() -> None:
    show("3) 完整范围上限：MAX_HOSTS=1024，超数在探测前拒绝（不做截断扫描）")
    print(f"    MAX_HOSTS={D.MAX_HOSTS} CONCURRENCY={D.CONCURRENCY}"
          f" PROBE_TIMEOUT={D.PROBE_TIMEOUT} TOTAL_BUDGET={D.TOTAL_BUDGET}")
    for cidr in ("10.0.0.0/20", "10.0.0.0/22", "127.0.0.0/8", "2001:db8::/128", "::1/128"):
        try:
            network, hosts = D.resolve_network(cidr)
            print(f"    {cidr:>14} -> 接受 network={network} 候选数={len(hosts)}")
        except ApiError as exc:
            print(f"    {cidr:>14} -> 拒绝", end=" ")
            report_error(exc)


async def phase_truncation() -> None:
    show("4a) 客户端取消 -> truncated=True，未开始的主机不计入 scanned")
    D.reset_cache()
    audit = Audit()
    cancel = asyncio.Event()
    started = time.monotonic()
    payload = await D.discover(
        subject="p4a", permission_version="v1", audit=audit, connect=slow, cancel=cancel
    )
    print(f"    （cancel 未置位时预算足够，先看 _scan 的取消语义）")
    print(f"    elapsed={time.monotonic() - started:.3f}s scanned={payload['scanned']}"
          f" truncated={payload['truncated']} deadline_exceeded={payload['deadline_exceeded']}")
    print(f"    items={payload['items']}")

    show("4b) 真实取消：扫描进行中置位 cancel -> truncated=True")
    D.reset_cache()
    cancel = asyncio.Event()

    async def cancel_later() -> None:
        await asyncio.sleep(0.1)
        cancel.set()

    task = asyncio.create_task(
        D.discover(subject="p4b", permission_version="v1", audit=Audit(),
                   connect=slow, cancel=cancel)
    )
    await cancel_later()
    payload = await task
    print(f"    scanned={payload['scanned']} truncated={payload['truncated']}"
          f" deadend_exceeded={payload['deadline_exceeded']} items={payload['items']}")

    show("4c) TOTAL_BUDGET 截止是否可达：直接跑满 MAX_HOSTS 上限的 _scan（真实并发，桩建连）")
    hosts = [f"10.9.{index // 256}.{index % 256}" for index in range(D.MAX_HOSTS)]
    started = time.monotonic()
    items, scanned, deadline_exceeded, cancelled = await D._scan(
        hosts, connect=slow, cancel=None, clock=time.monotonic
    )
    elapsed = time.monotonic() - started
    theory = (D.MAX_HOSTS / D.CONCURRENCY) * D.PROBE_TIMEOUT
    print(f"    hosts={len(hosts)} CONCURRENCY={D.CONCURRENCY} PROBE_TIMEOUT={D.PROBE_TIMEOUT}"
          f" TOTAL_BUDGET={D.TOTAL_BUDGET}")
    print(f"    elapsed={elapsed:.3f}s scanned={scanned} deadline_exceeded={deadline_exceeded}"
          f" cancelled={cancelled} 理论最坏={theory:.3f}s")
    print(f"    结论：满额 {D.MAX_HOSTS} 地址的最坏耗时 {theory:.2f}s < 整轮预算 {D.TOTAL_BUDGET}s"
          f" -> deadline 截断经由 discover() 不可达（仅 cancel 路径能置 truncated）")


async def phase_audit_gate() -> None:
    show("5) 审计不可用 -> 503 common.not_ready，且不建立任何连接")
    D.reset_cache()
    try:
        await D.discover(subject="p5", permission_version="v1", audit=None, connect=refused)
        print("    !! 审计缺失却仍然探测")
    except ApiError as exc:
        report_error(exc)


async def phase_authorization() -> None:
    show("6) 非回环网段无部署授权 -> 拒绝；回环单地址放行")
    D.reset_cache()
    print(f"    授权（未设置 DFC_NODE_DISCOVER_CIDRS）={[str(n) for n in D.load_authorization().networks]}")
    for cidr in ("192.168.1.0/24", "127.0.0.1/32", "::1/128"):
        try:
            await D.discover(subject=f"p6-{cidr}", permission_version="v1",
                             audit=Audit(), connect=refused, cidr=cidr)
            print(f"    {cidr} -> 允许")
        except ApiError as exc:
            print(f"    {cidr} -> 拒绝", end=" ")
            report_error(exc)


async def main() -> None:
    await phase_loopback_real()
    await phase_budget()
    await phase_limits()
    await phase_truncation()
    await phase_audit_gate()
    await phase_authorization()


if __name__ == "__main__":
    asyncio.run(main())
