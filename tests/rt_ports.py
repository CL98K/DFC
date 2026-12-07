"""测试侧的执行层端口。

`dfc/runtime/**` 只认识 `dfc.runtime.ports.RuntimePorts`，不再 import 任何
`dfc.services` 模块。测试同样不能自己拼服务定位器，因此统一从这里取一份
由可信装配入口构造的真实端口集合：

    from rt_ports import PORTS

    placement.build_plan(db, execution_id=..., step_id=..., node_id=..., ports=PORTS)

为什么不在 `dfc/runtime` 里留默认实现：那等于把服务定位器换个名字塞回来，
执行层就又能「自己找到」服务，端口注入随之失效。
"""

from __future__ import annotations

from dfc.runtime.assembly import runtime_ports_from_services

#: 真实服务端口（审计、心跳、身份、权限、回执、调度……）。
PORTS = runtime_ports_from_services()
