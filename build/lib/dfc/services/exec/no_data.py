"""运行期无数据判定的取数适配层（D-100 第一阶段）。

职责边界：
- 只**读**：`dfc_execution` 拿 `(flow_id, release)`，`dfc_flow_release.snapshot_json`
  拿冻结快照；判定完全交给 `dfc/services/flow/nodata.py` 的纯函数。
- 不回读草稿、不回读最新流程定义（契约 §9.4：配置随 release/execution 冻结）。
- 不写 `dfc_alert`，不写任何表：第一阶段只产出「应当告警 / 应当 resolve」的事实，
  落库与去重由第二阶段在 `dfc/services/system/alerts.py` 完成。

调用方（worker / 运行时）负责提供每个逻辑 source 的观测事实 `SourceObservation`
（分区稳定分配、poll 健康、背压、暂停、观测新鲜度）以及上一次的 `NoDataTiming`；
本模块不做任何计时持久化。
"""

from __future__ import annotations

import json
from typing import Any, Mapping

from dfc.services.flow import nodata as nodata_service

NoDataPlan = nodata_service.NoDataPlan
NoDataTiming = nodata_service.NoDataTiming
SourceObservation = nodata_service.SourceObservation


async def load_plans(db: Any, execution_id: str) -> list[NoDataPlan]:
    """按 execution 读冻结快照里的预警计划；execution 不存在时返回空列表。"""
    row = await db.fetch_one(
        "SELECT flow_id, release FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    if not row:
        return []
    return await load_plans_for(db, str(row.get("flow_id") or ""), str(row.get("release") or ""))


async def load_plans_for(db: Any, flow_id: str, release: str) -> list[NoDataPlan]:
    """按 (flow_id, release) 读冻结快照；快照缺失或不可解析时返回空列表。"""
    if not flow_id or not release:
        return []
    snapshot = await db.fetch_value(
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    return nodata_service.plans_from_snapshot(_object(snapshot))


async def evaluate_execution(
    db: Any,
    execution_id: str,
    observations: Mapping[str, SourceObservation],
    timings: Mapping[str, NoDataTiming] | None = None,
    *,
    now: float,
) -> tuple[list[dict[str, Any]], dict[str, NoDataTiming]]:
    """判定一次：返回 (告警事实, 新计时状态)。状态交由调用方持久化。"""
    plans = await load_plans(db, execution_id)
    return nodata_service.evaluate_plans(
        plans,
        observations,
        timings or {},
        execution_id=execution_id,
        now=now,
    )


async def close_execution(
    db: Any,
    execution_id: str,
    timings: Mapping[str, NoDataTiming] | None = None,
    *,
    reason: str = nodata_service.REASON_MONITORING_ENDED,
) -> tuple[list[dict[str, Any]], dict[str, NoDataTiming]]:
    """execution 正常终止 / 禁用 / 停止监测：把已开告警显式 resolve。"""
    plans = await load_plans(db, execution_id)
    return nodata_service.close_execution(
        plans, timings or {}, execution_id=execution_id, reason=reason
    )


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


__all__ = [
    "NoDataPlan",
    "NoDataTiming",
    "SourceObservation",
    "close_execution",
    "evaluate_execution",
    "load_plans",
    "load_plans_for",
]
