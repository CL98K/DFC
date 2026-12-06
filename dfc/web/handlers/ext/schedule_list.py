"""调度列表：`GET /schedule`（契约 §8.8，只读）。

契约 §9.8 给的是**单流程**的排期视图（`{schedule, runs, upcoming, flow}`），本接口按
Lead 的分工提供**跨流程只读列表**：一条流程一行，字段是
`flow / enabled / cron / next_run / last_run / paused_reason`，另附排期配置
（`timezone`、`misfire_policy`、`overlap_policy`、`revision`、`effective_at`）方便页面
直接展示与排查。

**为什么从 `dfc_flow` 左连 `dfc_schedule`**：只查有排期行的流程，会让「流程建好了但
还没排期」和「流程被删了」在页面上长得一样。左连能如实显示成 `enabled: false` +
`paused_reason` 为空，运维一眼就能看出是漏排而不是停跑。

排期本身（改 cron、启停、misfire/overlap 策略）不在本接口，属于
`PUT /schedule` 的写域；这里只读，没有任何副作用。
"""

from __future__ import annotations

from typing import Any

from ..base import ApiHandler

from dfc.services.schedule import schedule as schedule_service
from dfc.services.workspace import scope as workspace_scope

#: 契约 §9.7 / §8.8：排期列表是纯读，归执行读。
SCHEDULE_PERM = ("execution_log", "read")
def _bool(value: Any) -> bool:
    """`dfc_schedule.enabled` 是 integer（0/1），对外统一成布尔。"""
    if isinstance(value, bool):
        return value
    try:
        return int(value or 0) != 0
    except (TypeError, ValueError):
        return str(value or "").strip().lower() in ("1", "true", "yes", "on")


async def list_schedules(db, user, *, flow: str | None = None) -> list[dict[str, Any]]:
    """按流程列出排期（一轮流程一行，排期行缺失时字段留空/默认）。

    可见性按契约 §9.9.1 的空间成员口径：全局角色（SUPER / AUDITOR）看所有空间，其他
    账号只看自己是启用成员的空间——`execution_log/read` 只是模块级门禁，不能替代
    实体授权（审计 R03）。`deleted_at` 非空的流程（永久删除登记之后）任何角色都不再
    列出，否则墓碑流程会一直挂在调度页上。
    """
    sql = (
        "SELECT f.id AS flow_id, f.name AS flow_name, f.status AS flow_status,"
        " f.release, s.enabled, COALESCE(s.cron, f.cron) AS cron, s.timezone,"
        " s.timezone_version, s.misfire_policy, s.overlap_policy, s.revision,"
        " s.effective_at, s.next_run, s.last_run, s.paused_reason"
        " FROM dfc_flow f LEFT JOIN dfc_schedule s ON s.flow_id = f.id"
    )
    params: list[Any] = []
    conditions = ["f.deleted_at IS NULL"]
    visible = await workspace_scope.member_workspace_ids(db, user)
    if visible is not None:
        if not visible:
            # 没有任何启用成员的空间：列表为空比「查一圈再丢」更省，也不会泄露数量。
            return []
        conditions.append("f.workspace_id = ANY(%s)")
        params.append(sorted(visible))
    if flow:
        conditions.append("(f.id = %s OR f.name = %s)")
        params += [flow, flow]
    sql += " WHERE " + " AND ".join(conditions)
    sql += " ORDER BY (s.enabled IS NULL) ASC, s.enabled DESC NULLS LAST,"
    sql += " f.name ASC, f.id ASC"
    rows = await db.fetch_all(sql, tuple(params))
    return [
        {
            "flow": r.get("flow_name") or r.get("flow_id") or "",
            "flow_id": r.get("flow_id") or "",
            "enabled": _bool(r.get("enabled")),
            "cron": r.get("cron") or "",
            "next_run": r.get("next_run") or "",
            "last_run": r.get("last_run") or "",
            "paused_reason": r.get("paused_reason") or "",
            "timezone": r.get("timezone") or "",
            "timezone_version": r.get("timezone_version") or "",
            "misfire_policy": r.get("misfire_policy") or "",
            "overlap_policy": r.get("overlap_policy") or "",
            "revision": int(r.get("revision") or 0),
            # 契约 §9.7：日历里的每行都要带 etag，客户端按 flow 提交时原样放进 If-Match
            "etag": schedule_service.schedule_etag(int(r.get("revision") or 0)),
            "effective_at": str(r.get("effective_at") or ""),
            "status": r.get("flow_status") or "",
            "release": r.get("release") or "",
        }
        for r in rows
    ]


class ScheduleHandler(ApiHandler):
    """排期列表（只读）。契约 §8.8 标注：读 `dfc_schedule` + `dfc_execution`。"""

    required_perms = {"GET": SCHEDULE_PERM}

    async def get(self) -> None:
        flow = (self.get_query_argument("flow", "") or "").strip() or None
        self.write_json(await list_schedules(self.db, self.current_user, flow=flow))


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/schedule", ScheduleHandler),
]
