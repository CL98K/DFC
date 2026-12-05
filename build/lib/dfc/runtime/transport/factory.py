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


def bus_kind(kind: str | None = None) -> str:
    """归一化总线类型；非法值显式报错而不是回落默认（§8.4 契约不能含糊）。"""
    raw = (kind or os.environ.get(BUS_ENV) or "").strip().lower()
    if not raw:
        log.warning(DEFAULT_KIND_WARNING)
        return DEFAULT_KIND
    if raw not in (KIND_NATS, KIND_LOCAL):
        raise TransportError(
            "bad_backend", f"{BUS_ENV} 只能是 nats 或 local", detail=raw
        )
    return raw


def build_bus(kind: str | None = None) -> Bus:
    """按类型造总线。惰性导入：只跑 local 的进程不需要拉起 nats 客户端。"""
    resolved = bus_kind(kind)
    if resolved == KIND_NATS:
        from dfc.runtime.transport.nats_backend import NatsBus

        return NatsBus()
    from dfc.runtime.transport.local_backend import LocalBus

    return LocalBus()