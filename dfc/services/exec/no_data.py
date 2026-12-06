"""运行期无数据判定的取数适配层（D-100 第一阶段）。

职责边界：
- 只**读**：`dfc_execution` 拿 `(flow_id, release)`，`dfc_flow_release.snapshot_json`
  拿冻结快照；判定完全交给 `dfc/services/flow/nodata.py` 的纯函数。
- 不回读草稿、不回读最新流程定义（契约 §9.4：配置随 release/execution 冻结）。
- **不回读当前数据源类型**：监测资格只按冻结快照里的源类型/读取模式/可信空轮询
  能力判定（架构 §5.3.1）；当前数据源被编辑不改变旧执行的资格。
- **当前授权撤销仍然生效**：本层查 `dfc_workspace_reference`（该执行所在工作区为
  target），把 `state` 全非 `active` 的冻结数据源作为 `revoked_datasources` 交给
  :func:`dfc.services.flow.nodata.frozen_plan_set`，命中即拒绝并留原因。
- 不写 `dfc_alert`，不写任何表：第一阶段只产出「应当告警 / 应当 resolve」的事实，
  落库与去重由第二阶段在 `dfc/services/system/alerts.py` 完成。

调用方（worker / 运行时）负责提供每个逻辑 source 的观测事实 `SourceObservation`
（分区稳定分配、poll 健康、背压、暂停、观测新鲜度）以及上一次的 `NoDataTiming`；
本模块不做任何计时持久化。
"""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable, Mapping

from dfc.services.flow import nodata as nodata_service

NoDataPlan = nodata_service.NoDataPlan
NoDataPlanNote = nodata_service.NoDataPlanNote
NoDataPlanSet = nodata_service.NoDataPlanSet
NoDataTiming = nodata_service.NoDataTiming
SourceObservation = nodata_service.SourceObservation

log = logging.getLogger(__name__)

#: `dfc_workspace_reference.state` 的可用取值（同 `dfc/store/schema/base.sql` 的
#: CHECK 约束与 `dfc/services/workspace/reference.REFERENCE_ACTIVE`）。
_REFERENCE_ACTIVE = "active"

#: 取「执行所在工作区 → 这些冻结数据源」的跨空间引用状态。不查数据源表本身：
#: 当前类型不参与资格判定，只有授权/身份撤销生效。
_REVOKED_REFERENCE_SQL = (
    "SELECT source_asset_id, state FROM dfc_workspace_reference"
    " WHERE target_workspace_id = %s AND source_asset_kind = 'datasource'"
    " AND source_asset_id = ANY(%s)"
)


async def load_plan_set(db: Any, execution_id: str) -> NoDataPlanSet:
    """按 execution 读冻结快照并过**运行期资格门禁**；execution 不存在时返回空集。"""
    row = await db.fetch_one(
        "SELECT flow_id, release FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    if not row:
        return NoDataPlanSet()
    plan_set = await load_plan_set_for(
        db, str(row.get("flow_id") or ""), str(row.get("release") or "")
    )
    if plan_set.refusals:
        _log_refusals(execution_id, plan_set.refusals)
    return plan_set


async def load_plan_set_for(db: Any, flow_id: str, release: str) -> NoDataPlanSet:
    """按 (flow_id, release) 读冻结快照并过运行期资格门禁。

    快照缺失、不可解析或是旧格式 → 返回空集并在 `notes` 里留 `frozen_material_missing`，
    不抛异常（运行期不能因为历史快照缺字段就把整拍 tick 打挂），也不猜 Kafka。
    """
    if not flow_id or not release:
        return NoDataPlanSet(
            notes=(
                NoDataPlanNote(
                    resource_id="",
                    step_id="",
                    reason=nodata_service.REJECT_MATERIAL_MISSING,
                    detail=f"执行缺 flow_id/release（{flow_id or '-'}@{release or '-'}），"
                    "取不到冻结快照",
                ),
            )
        )
    row = await db.fetch_one(
        "SELECT workspace_id, snapshot_json FROM dfc_flow_release"
        " WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    snapshot = _object((row or {}).get("snapshot_json"))
    if not snapshot:
        return NoDataPlanSet(
            notes=(
                NoDataPlanNote(
                    resource_id="",
                    step_id="",
                    reason=nodata_service.REJECT_MATERIAL_MISSING,
                    detail=f"发布 {flow_id}@{release} 的冻结快照缺失或不可解析",
                ),
            )
        )
    revoked = await _revoked_datasources(db, str((row or {}).get("workspace_id") or ""), snapshot)
    return nodata_service.frozen_plan_set(snapshot, revoked_datasources=revoked)


async def load_plans(db: Any, execution_id: str) -> list[NoDataPlan]:
    """按 execution 读冻结快照里的预警计划；execution 不存在时返回空列表。

    只返回**通过冻结资格门禁**的计划：SQL/有限批源、材料缺失/矛盾或授权已撤销的
    冻结源都不会出现在这里（原因见 :func:`load_plan_set` 的 `notes`）。
    """
    return list((await load_plan_set(db, execution_id)).plans)


async def load_plans_for(db: Any, flow_id: str, release: str) -> list[NoDataPlan]:
    """按 (flow_id, release) 读冻结快照的计划；快照缺失或不可解析时返回空列表。"""
    return list((await load_plan_set_for(db, flow_id, release)).plans)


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


async def _revoked_datasources(
    db: Any, workspace_id: str, snapshot: Mapping[str, Any]
) -> tuple[str, ...]:
    """该执行所在工作区里、冻结数据源中**当前授权已撤销**的那些（`state` 无 active）。

    只影响「是否新建/保留监测计划」，不改变读取、EOF 或执行失败规则；数据源被编辑
    （类型/表格变化）不在此列——资格只看冻结快照。
    """
    ds_ids = _snapshot_datasource_ids(snapshot)
    if not workspace_id or not ds_ids:
        return ()
    rows = await db.fetch_all(_REVOKED_REFERENCE_SQL, (workspace_id, list(ds_ids)))
    states: dict[str, set[str]] = {}
    for row in rows or ():
        ds_id = str(row.get("source_asset_id") or "")
        if ds_id:
            states.setdefault(ds_id, set()).add(str(row.get("state") or ""))
    return tuple(
        ds_id
        for ds_id, seen in states.items()
        if seen and _REFERENCE_ACTIVE not in seen
    )


def _snapshot_datasource_ids(snapshot: Mapping[str, Any]) -> tuple[str, ...]:
    found: set[str] = set()
    nodes = snapshot.get("nodes")
    if not isinstance(nodes, list):
        return ()
    for node in nodes:
        if not isinstance(node, dict):
            continue
        for key in ("read", "read_json"):
            read = node.get(key)
            if isinstance(read, dict):
                ds_id = str(read.get("ds_id") or "").strip()
                if ds_id:
                    found.add(ds_id)
    return tuple(sorted(found))


def _log_refusals(execution_id: str, notes: Iterable[NoDataPlanNote]) -> None:
    """拒绝原因落审计：结构化单行 WARNING（每次取计划一次，不含凭据/观测数据）。"""
    for note in notes:
        log.warning(
            "源无数据监测计划被拒绝：execution=%s resource=%s step=%s reason=%s "
            "datasource_type=%s read_mode=%s detail=%s",
            execution_id,
            note.resource_id or "-",
            note.step_id or "-",
            note.reason,
            note.datasource_type or "-",
            note.read_mode or "-",
            note.detail,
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
    "NoDataPlanNote",
    "NoDataPlanSet",
    "NoDataTiming",
    "SourceObservation",
    "close_execution",
    "evaluate_execution",
    "load_plan_set",
    "load_plan_set_for",
    "load_plans",
    "load_plans_for",
]
