"""Connector 注册表：数据源 type → 实例（架构 §3.3「一类一模块」）。

- 这里是 runtime 侧唯一的 `type → connector` 映射，配置面（`dfc/services/meta/`）
  只认 `drivers.REGISTRY` 的白名单与必填项，两者的 key 必须一致；
- 缺驱动不在这里 import（实现模块内部按需 import 并报 `ConnError("driver_missing")`），
  因此注册表本身永远可加载；
- 「执行面与配置面永不共用连接池」（§3.8 硬规则一）由调用方保证：配置面每次调用
  `build(type)` 拿新实例并在请求结束 `close()`，执行面由 worker 长期持有。
"""

from __future__ import annotations

from typing import Callable, Iterable

from dfc.runtime.connectors.base import BaseConnector, ConnError, Connector
from dfc.runtime.connectors.file import FileConnector
from dfc.runtime.connectors.kafka import KafkaConnector
from dfc.runtime.connectors.mongodb import MongoConnector
from dfc.runtime.connectors.redis import RedisConnector
from dfc.runtime.connectors.sql import MySQLConnector, PostgresConnector

#: type → 工厂。新增驱动只改这里（`drivers.REGISTRY` 同步登记）。
FACTORIES: dict[str, Callable[[], BaseConnector]] = {
    "postgresql": PostgresConnector,
    "mysql": MySQLConnector,
    "kafka": KafkaConnector,
    "mongodb": MongoConnector,
    "redis": RedisConnector,
    "file": FileConnector,
}

SUPPORTED_TYPES: tuple[str, ...] = tuple(sorted(FACTORIES))


def build(ds_type: str) -> Connector:
    """按 `ds_type` 造一个未连接的 connector。未知类型报 `unsupported_type`。"""
    key = str(ds_type or "").strip().lower()
    factory = FACTORIES.get(key)
    if factory is None:
        raise ConnError(
            "unsupported_type",
            f"未实现的数据源类型 {ds_type or '(空)'}",
            detail=f"已实现：{', '.join(SUPPORTED_TYPES)}",
        )
    return factory()


def types_of(source_class: str | None = None) -> Iterable[str]:
    """按 source_class 过滤已实现的类型（供服务层组装驱动下拉）。"""
    if not source_class:
        return SUPPORTED_TYPES
    mapping = {
        "sql": ("mysql", "postgresql"),
        "mq": ("kafka",),
        "nosql": ("mongodb", "redis"),
        "file": ("file",),
        "object": (),
    }
    return mapping.get(str(source_class), ())


__all__ = ["FACTORIES", "SUPPORTED_TYPES", "build", "types_of"]