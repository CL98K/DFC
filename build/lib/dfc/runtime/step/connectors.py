"""执行面的 connector 构造入口。

原本这里有一处实例级垫片：`dfc/runtime/connectors/sql.py::PostgresConnector._placeholder`
返回 PostgreSQL 原生的 `$1`/`$2`…，而执行面统一用 **psycopg3**，它只认 `%s`，于是
`_read_keyset` 的续读谓词第 2 页起必崩、`_upsert_sql` 写入完全不通。垫片已随
`sql.py` 修好（现在直接返回 `%s`）而删除，构造 connector 只剩转发一层。

保留这一层薄封装的原因：执行面（`dfc/runtime/step/**`）不该到处直接 `registry.build()`，
将来若要统一注入连接超时、观测钩子或按部署策略裁剪驱动，只需改这里一处。
"""

from __future__ import annotations

from dfc.runtime.connectors import registry
from dfc.runtime.connectors.base import Connector


def build_connector(ds_type: str) -> Connector:
    """按数据源类型构造 connector（驱动未安装时由 registry 抛 `ConnError`）。"""
    return registry.build(ds_type)