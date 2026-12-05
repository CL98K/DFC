"""逻辑删除节点时按 `monitoring_ended` 收口组件监测段。

设计口径：`docs/design/接口契约.md:1959`「结束监测以 monitoring_ended 关闭，不伪造
恢复」。删除路径必须同时关闭该节点仍 active 的 node_component 平台健康段，否则组件
监测只按「已登记预期目标」有界遍历，节点删除后再也没有证据来收口。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from dfc.services.node import offline


class _Cursor:
    def __init__(self, *, rows: list[dict[str, Any]] | None = None, rowcount: int = 0):
        self._rows = rows or []
        self.rowcount = rowcount

    async def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _Conn:
    """最小 psycopg 连接替身：按调用顺序返回预置游标并记录 SQL/参数。"""

    def __init__(self, cursors: list[_Cursor]):
        self._cursors = list(cursors)
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Cursor:
        self.calls.append((sql, params))
        return self._cursors.pop(0)


def _aware(value: Any) -> bool:
    return isinstance(value, datetime) and value.tzinfo is not None


@pytest.mark.asyncio
async def test_terminate_deleted_closes_component_segments() -> None:
    conn = _Conn(
        [
            _Cursor(rows=[{"id": "al_offline"}]),  # node.offline 关闭
            _Cursor(rowcount=3),  # 组件段关闭 3 条
            _Cursor(rowcount=2),  # 状态表回到 pending
        ]
    )
    now = datetime.now(tz=timezone.utc)

    closed = await offline.terminate_deleted(conn, "node_abc123", now=now)

    assert closed == ("al_offline",)
    assert len(conn.calls) == 3

    offline_sql, offline_params = conn.calls[0]
    assert "type = %s" in offline_sql
    assert offline_params[0] is now
    assert offline_params[1] == offline.RESOLUTION_MONITORING_ENDED
    assert offline_params[3] == offline.ALERT_TYPE
    assert offline_params[4] == "node_abc123"

    comp_sql, comp_params = conn.calls[1]
    assert "node_component" in comp_sql
    assert "target_id LIKE %s" in comp_sql
    assert comp_params[0] is now
    assert comp_params[1] == offline.RESOLUTION_MONITORING_ENDED
    assert comp_params[2] is now
    assert comp_params[3] == "node_component.node_abc123.%"
    assert "condition_state = 'active'" in comp_sql
    assert _aware(comp_params[0])

    reset_sql, reset_params = conn.calls[2]
    assert "dfc_component_monitor_state" in reset_sql
    assert reset_params[0] is now
    assert reset_params[1] == "node_component.node_abc123.%"


@pytest.mark.asyncio
async def test_terminate_deleted_without_component_segments_skips_reset() -> None:
    conn = _Conn([_Cursor(rows=[{"id": "al_offline"}]), _Cursor(rowcount=0)])

    closed = await offline.terminate_deleted(conn, "node_abc123")

    assert closed == ("al_offline",)
    assert len(conn.calls) == 2
