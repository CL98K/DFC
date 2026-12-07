"""执行层装配入口：把服务层实现接到 `RuntimePorts` 上。

全 `dfc.runtime` 只有本模块引用 `dfc.services`——执行层其余文件只认
`dfc.runtime.ports` 里的声明，能力一律由入口（`dfc.cli.worker`、
`dfc.cli.scheduler`、`dfc.cli.resource`）装配后显式传下去：

    ports = assembly.runtime_ports_from_services()
    await dispatch.lease_pending_steps(db, conn, ports=ports, ...)

这样依赖方向是「入口 → 执行层接口 ← 服务层实现」，执行层自身不再有指向服务层的
静态依赖；换成测试实现（`tests/support/runtime_ports.py` 里的 `PORTS`）时调用点
一行不改。

单入口的代价是：`grep "^from dfc.services" dfc/runtime` 会且只会命中本文件一行。
这条命中是设计的一部分（没有它就是执行层偷偷装配），任何**新增**命中都说明有人
绕开了入口。
"""

from __future__ import annotations

from dfc.runtime import ports as runtime_ports
from dfc.services.runtime_ports import service_ports

__all__ = ["runtime_ports_from_services"]


def runtime_ports_from_services() -> runtime_ports.RuntimePorts:
    """服务层实现的整套端口。进程内调用一次，然后把同一个对象传下去。"""
    return service_ports()
