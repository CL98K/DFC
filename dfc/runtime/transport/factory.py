"""总线工厂（架构设计 §8.8 部署形态）。

`DFC_BUS` 决定形态：
- `nats` → JetStream（生产唯一选项，§8.3）；
- `local` → 单机文件总线（默认，但会打 WARNING：仅供开发测试）。

为什么默认是 local 却要警告：本仓库要在没有 broker 的机器上能跑集成测试，硬性要求
nats 会让「跑不起来」变成常态，最终逼人伪造通过；但静默 local 又会让生产部署悄悄丢
掉跨机能力。折中是「能用 + 大声警告」。
"""

from __future__ import annotations

import logging
import os

from dfc.runtime.transport.protocol import Bus, TransportError

log = logging.getLogger(__name__)

BUS_ENV = "DFC_BUS"
KIND_NATS = "nats"
KIND_LOCAL = "local"
DEFAULT_KIND = KIND_LOCAL

DEFAULT_KIND_WARNING = (
    "未设置 DFC_BUS，默认使用本地总线（local）。本地总线只支持单机："
    "位点与消息都在本机文件系统，无副本、无 broker 保留期。生产必须 DFC_BUS=nats（JetStream）。"
)


MISSING_KIND_ERROR = (
    f"生产执行面必须经数据总线：未设置 {BUS_ENV} 时拒绝启动，也不会退化为 local。"
    f"请设置 {BUS_ENV}=nats（JetStream，生产唯一选项）；"
    f"单机开发/测试请显式写 {BUS_ENV}=local。"
)


def bus_configured() -> bool:
    """`DFC_BUS` 是否被显式写过（写空值也算没写）。"""

    return bool((os.environ.get(BUS_ENV) or "").strip())


def bus_kind(kind: str | None = None, *, require: bool = False) -> str:
    """归一化总线类型；非法值显式报错而不是回落默认（§8.4 契约不能含糊）。

    `require=True` 是**生产执行面**（worker / step 派发与结果回传）的入口约定：
    没有显式配置就 `bus_not_configured` 失败，不落回 local。判据是「显式配置」而不是
    「猜环境」——`DFC_BUS=local` 仍然可用（隔离测试/单机开发），但必须是写出来的选择，
    不能由默认值替人做出（`可观测性.md:162`：不接受 LocalBus 作单机生产替代）。
    """
    raw = (kind or os.environ.get(BUS_ENV) or "").strip().lower()
    if not raw:
        if require:
            raise TransportError("bus_not_configured", MISSING_KIND_ERROR, detail=BUS_ENV)
        log.warning(DEFAULT_KIND_WARNING)
        return DEFAULT_KIND
    if raw not in (KIND_NATS, KIND_LOCAL):
        raise TransportError(
            "bad_backend", f"{BUS_ENV} 只能是 nats 或 local", detail=raw
        )
    return raw


def build_bus(kind: str | None = None, *, require: bool = False) -> Bus:
    """按类型造总线。惰性导入：只跑 local 的进程不需要拉起 nats 客户端。

    `require=True` 见 `bus_kind`：生产入口用它做 fail-closed（缺 `DFC_BUS` 直接抛
    `TransportError(kind="bus_not_configured")`，绝不静默降级 local）。
    """
    resolved = bus_kind(kind, require=require)
    if resolved == KIND_NATS:
        from dfc.runtime.transport.nats_backend import NatsBus

        return NatsBus()
    from dfc.runtime.transport.local_backend import LocalBus

    return LocalBus()