"""执行日志（契约 §9.5 `GET /executions/{id}/logs`）：只读分页。

默认页大小走 `LOG_PAGE_SIZE`（20），并额外返回该执行下的 step 名称清单，
供前端做过滤下拉（契约里的 `steps` 字段）。
"""

from __future__ import annotations

import logging
from typing import Any

from dfc.common.errors import bad_param
from dfc.common.paging import paged
from dfc.services.exec import execution

log = logging.getLogger(__name__)

#: 日志级别白名单（与 `dfc_exec_log.level` 的取值一致）
LOG_LEVELS = ("DEBUG", "INFO", "WARN", "ERROR")


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


async def _step_names(db: Any, execution_id: str) -> dict[str, str]:
    rows = await db.fetch_all(
        "SELECT step_id, name FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (execution_id,),
    )
    return {_text(row.get("step_id")): _text(row.get("name")) or _text(row.get("step_id")) for row in rows}


async def list_logs(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    page: int,
    size: int,
    step: str | None = None,
    level: str | None = None,
) -> dict[str, Any]:
    # 业务日志的授权口径是「冻结空间 active 成员 ∩ `execution_log.read`」，
    # 不叠加 runtime_monitor（契约 §9.5 :553 / §9.9.1 :1338）。
    await execution.load_execution(
        db, user, execution_id, module="execution_log", action="read"
    )

    level = (level or "").strip().upper()
    if level and level not in LOG_LEVELS:
        raise bad_param("level", f"必须是 {'/'.join(LOG_LEVELS)} 之一")

    where = " WHERE l.execution_id = %s"
    params: list[Any] = [execution_id]

    step = (step or "").strip()
    if step:
        # 允许按 step_id 或 step 名称过滤
        where += " AND (l.step_id = %s OR s.name = %s)"
        params.extend([step, step])

    if level:
        where += " AND l.level = %s"
        params.append(level)

    total = await db.fetch_value(
        "SELECT count(*) AS n FROM dfc_exec_log l"
        " LEFT JOIN dfc_exec_step s"
        " ON s.execution_id = l.execution_id AND s.step_id = l.step_id"
        f"{where}",
        tuple(params),
    )
    rows = await db.fetch_all(
        "SELECT l.id, l.ts, l.step_id, l.level, l.msg, l.trace_id, s.name AS step_name"
        " FROM dfc_exec_log l"
        " LEFT JOIN dfc_exec_step s"
        " ON s.execution_id = l.execution_id AND s.step_id = l.step_id"
        f"{where} ORDER BY l.ts DESC, l.id DESC LIMIT %s OFFSET %s",
        tuple(params + [size, (page - 1) * size]),
    )

    names = await _step_names(db, execution_id)
    items = [execution.log_item(row, names) for row in rows]
    steps = [names[key] for key in sorted(names)]
    return paged(items, _int(total), page, size, steps=steps)
