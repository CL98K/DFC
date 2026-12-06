"""概览的读模型：`GET /overview` 与 WebSocket `overview` topic 共用同一份装配逻辑。

**为什么必须只有一个入口**：契约 §8.14.3 规定 realtime 的 `overview` topic payload 与
`GET /api/v1/overview` 的 `data` 同构。如果 HTTP handler 和 WS 推送各写一份查询，两边
迟早会漂——页面刷新是 `models: 7`、实时推送是 `models: 8`，这类问题极难定位。

所以这里导出唯一入口：

```python
async def payload(db, user, date=None) -> dict
```

HTTP handler 与 realtime 都调它。函数是**纯读**的（没有任何写库、不记审计——WS 每
500ms 调一次，写审计会把 `dfc_audit` 灌满），也不 import tornado。

数据来源与口径：

- `models` / `flows` = `dfc_model` / `dfc_flow` 的真实行数（DEMO 里写死的 3/2 是
  §10 缺陷清单第 8 条），并且**按当前账号的可见空间收窄**：契约 §9.1
  （`docs/design/接口契约.md:757`）要求「必须为授权范围内的真实计数」，§7（`:337`）
  要求「列表、总数、搜索、聚合与 WS 均先过滤授权集合再计算」。`super` / `auditor`
  这类全局身份（`workspace.is_global`）不受限；`alerts` 摘要只在有告警读授权时出现；
- `datasources_error` = `status <> 'connected'` 的数据源数（NULL 也算异常）；
- `nodes_online` / `nodes_total` 直接数 `dfc_node.status`（§7.6：一次聚合查询数出来，
  不另存汇总）；
- `today_rows` = **所选日期**开始过的执行的 `rows_total` 合计，永远是整数（没数据是 0）。
  缺省所选日期就是今天；键名保留 `today_rows` 是为了不破坏 realtime 的 `counters.updated`
  白名单与既有测试，语义以 `rows_hourly.date` 为准；
- `recent` 固定最近 4 条、按 `started_at` 倒序；
- `flow` 是当前主流程的**完整对象**（含 `steps[]` / `edges[]`），形状同 §9.4。

**首页信息量的补充字段（契约 §9.1 只给了最小集合，这些是向后兼容的新增键）**：
首页要回答「今天跑得怎么样、有没有事要处理、下一步什么时候跑」，只靠 §9.1 那 10 个
键答不全。因此在不改既有键名、键义的前提下，追加若干组字段（老客户端读到多余键会忽略，
纯属增量；契约正文的同步已在交付报告里标注）：

- `alerts` = `{open, critical, warning, info, acked, items:[…]}`，`items` 是最多 5 条
  **未处理**告警，元素与 `GET /alerts` 的数组元素同构（复用 `alerts.shape`，中文值只在那里翻）；
- `executions_today` = `{total, succeeded, failed, running, stopped}`，只数今天开始过的执行；
- `nodes` = `{online, lost, draining, total}`（既有 `nodes_online`/`nodes_total` 保持不变）；
- `published` = `{models, flows}`：`dfc_model.status='published'` 与
  `dfc_flow.status='published'` 的行数，用来看「有多少资产真的在线」；
- `schedule_next` = `{flow_id, flow, cron, next_run}` 或 `{}`：最近一个到期的启用调度；
- `rows_hourly` = `{date, granularity, buckets:[{hour,rows,executions}] × 24, total}`：
  所选日期按小时切分的 `rows_total` 柱状图数据；`total` 与 `today_rows` 同源（同一个
  「`started_at` 在 Asia/Shanghai 的日历日期 = date」过滤条件），两者必然相等。`date` 是实际聚合的那一天，
  前端回显它而不是回显本地选择值，避免「选了 1 月 5 日却看到今天」这类错位。

**主流程的选取规则**：最近一次执行用到的流程；一条执行都没有时退到 `dfc_flow` 里
`updated_at` 最新的那条——首页永远显示「刚在跑的流程」，不是按名字排的第一个。

**两处推断口径**（设计文档没给权威词表，已在交付报告里标注）：

1. `running_executions` = `status` 不在终态集合里的执行数（`TERMINAL_STATUSES`）；
2. `recent[].trigger` 是中文标签：`manual → 手动触发`（契约 §9.9 原文）、
   `cron → 定时触发`（能解析出时分就带 ` HH:MM`，对齐契约示例 `定时触发 02:00`）、
   `retry → 失败重试`、`backfill → 补数`。
"""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any

from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.services.system import alerts
from dfc.services.workspace import scope as workspace

#: 首页「最近执行」固定条数（契约 §9.1）
RECENT_LIMIT = 4

#: 首页「待处理告警」最多展示几条（再多请去告警中心）
ALERT_LIMIT = 5

#: 告警级别的库内取值：新数据是机器值，存量行是中文（见 `alerts.level_label`）。
#: 「已处理」那两个取值复用 `alerts.ACKED_VALUES`，别在这里再抄一份。
CRITICAL_VALUES = ("critical", "严重")
WARNING_VALUES = ("warning", "警告")
INFO_VALUES = ("info", "提示")

#: 执行终态：落在这里面的算「跑完了」，其余都算还在跑或还没跑
TERMINAL_STATUSES = (
    "success",
    "succeeded",
    "failed",
    "partial_failed",
    "stopped",
    "cancelled",
    "canceled",
)

#: 触发方式机器值 → 中文标签（`manual` 见契约 §9.9；其余按同一命名习惯补全）
TRIGGER_LABELS = {
    "manual": "手动触发",
    "cron": "定时触发",
    "retry": "失败重试",
    "backfill": "补数",
}


def _int(value: Any) -> int:
    """把库里的值稳妥地变成整数：`null` / 脏值都落 0，不让 `today_rows` 变成 `null`。"""
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _num(value: Any) -> Any:
    """画布坐标是 `real`：整数值就回 int，免得前端拿到 `420.0`。"""
    if value is None:
        return 0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0
    return int(number) if number.is_integer() else number


def _json_or_none(text: Any) -> Any:
    """`read_json` / `write_json` 存的是 JSON 文本，解析失败就回 None。"""
    if text in (None, ""):
        return None
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def _cron_time(expr: str | None) -> str:
    """从 5 段 cron 里取 `HH:MM`；取不到就空串（`*/5` 这类表达式不猜）。"""
    parts = str(expr or "").split()
    if len(parts) < 2:
        return ""
    minute, hour = parts[0], parts[1]
    if minute.isdigit() and hour.isdigit():
        return f"{int(hour):02d}:{int(minute):02d}"
    return ""


def trigger_label(trigger_kind: str | None, cron: str | None = None) -> str:
    """触发方式的中文标签；定时触发尽量带上时刻。"""
    key = str(trigger_kind or "").strip().lower()
    label = TRIGGER_LABELS.get(key, key)
    if not label:
        return ""
    if key == "cron":
        at = _cron_time(cron)
        if at:
            return f"{label} {at}"
    return label


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------
async def _visible_workspaces(db, user: dict[str, Any] | None) -> set[str] | None:
    """当前账号可见的空间集合；`None` 表示全局身份（super / auditor）。"""
    return await workspace.member_workspace_ids(db, user)


def _ws_clause(column: str, visible: set[str] | None) -> tuple[str, list[Any]]:
    """把可见集合拼成 `AND <column> = ANY(%s)`；空集合直接 `AND FALSE`。

    `= ANY(...)` 对 `NULL` 列求值为 `NULL`（不算命中），所以历史遗留的「没有
    `workspace_id`」的行对非全局账号天然不可见——与 §9.9.1「历史无归属数据仅
    SUPER 维护入口可见」一致，不用额外写 `IS NULL` 分支。
    """
    if visible is None:
        return "", []
    if not visible:
        return " AND FALSE", []
    return f" AND {column} = ANY(%s)", [sorted(visible)]


async def _counters(db, visible: set[str] | None = None) -> dict[str, int]:
    """一次聚合查询把所有计数拿回来（§7.6 的要求，别拆成 8 条 SQL）。

    `visible` 为 `None` 时是全局身份，不加归属条件；否则每个带 `workspace_id` 的
    子查询都叠加可见空间谓词。节点没有归属列，保持平台口径。
    """
    ds_where, ds_params = _ws_clause("workspace_id", visible)
    model_where, model_params = _ws_clause("workspace_id", visible)
    flow_where, flow_params = _ws_clause("workspace_id", visible)
    exec_where, exec_params = _ws_clause("workspace_id", visible)
    row = await db.fetch_one(
        "SELECT"
        f" (SELECT count(*) FROM dfc_datasource WHERE TRUE{ds_where}) AS datasources,"
        f" (SELECT count(*) FROM dfc_datasource"
        f"   WHERE status IS DISTINCT FROM 'connected'{ds_where})"
        "   AS datasources_error,"
        f" (SELECT count(*) FROM dfc_model WHERE TRUE{model_where}) AS models,"
        f" (SELECT count(*) FROM dfc_flow WHERE TRUE{flow_where}) AS flows,"
        # 只数「在看板上还能看到」的节点：逻辑删除/逻辑退役与 `GET /nodes` 同口径
        # （`services/node/node.py::_node_where` 均带 `deleted_at IS NULL AND legacy_retired_at IS NULL`）。
        # 否则删除掉的节点会一直以 lost 计入总数，首页「在线 1/4、失联 3」但节点页只有 1 条。
        " (SELECT count(*) FROM dfc_node"
        "   WHERE status = 'online'"
        "     AND deleted_at IS NULL AND legacy_retired_at IS NULL) AS nodes_online,"
        " (SELECT count(*) FROM dfc_node"
        "   WHERE deleted_at IS NULL AND legacy_retired_at IS NULL) AS nodes_total,"
        f" (SELECT count(*) FROM dfc_execution"
        f"   WHERE COALESCE(lower(status), '') <> ALL(%s){exec_where})"
        "   AS running_executions",
        [
            *ds_params,
            *ds_params,
            *model_params,
            *flow_params,
            list(TERMINAL_STATUSES),
            *exec_params,
        ],
    )
    row = row or {}
    return {
        "datasources": _int(row.get("datasources")),
        "datasources_error": _int(row.get("datasources_error")),
        "models": _int(row.get("models")),
        "flows": _int(row.get("flows")),
        "nodes_online": _int(row.get("nodes_online")),
        "nodes_total": _int(row.get("nodes_total")),
        "running_executions": _int(row.get("running_executions")),
    }


def today_text() -> str:
    """今天（服务时区 `Asia/Shanghai`）的 `YYYY-MM-DD`，前端选日期的默认值来源。"""
    return timeutil.now().strftime("%Y-%m-%d")


async def _today_rows(db, day: str, visible: set[str] | None = None) -> int:
    """指定日期开始过的执行一共搬了多少行（按 `started_at` 在 Asia/Shanghai 的日历日期算）。

    `started_at` 自迁移 0081 起是 TIMESTAMPTZ：不能再取字符串前缀，先按展示时区
    落到日期再比较（会话时区是 UTC，直接 `::date` 会错 8 小时）。
    """
    exec_where, exec_params = _ws_clause("workspace_id", visible)
    value = await db.fetch_value(
        "SELECT COALESCE(SUM(rows_total), 0) FROM dfc_execution"
        f" WHERE (started_at AT TIME ZONE 'Asia/Shanghai')::date = %s::date{exec_where}",
        (day, *exec_params),
    )
    return _int(value)


async def _rows_hourly(db, day: str, visible: set[str] | None = None) -> dict[str, Any]:
    """指定日期按小时切分的行数柱状图：24 桶，`total` 与 `today_rows` 同源、必然相等。

    口径与 `_today_rows` 完全一致：同一个「Asia/Shanghai 日历日期 = day」过滤，
    `rows_total` 为 NULL 的执行按 0 计入（`SUM` 忽略 NULL，等价于既有口径）。
    `started_at` 自迁移 0081 起是 TIMESTAMPTZ：小时键改用
    `to_char(started_at AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24')`（仍是
    `YYYY-MM-DD HH` 13 字形状，Python 侧不用改），一条聚合查出全部小时
    （§7.6：不按小时拆成 24 条 SQL）。缺失的小时在 Python 里补 0，保证恒 24 桶。

    `day` 由调用方给（`payload` 的 `date` 参数，缺省今天）：选历史日期时图上是那一天
    的 24 小时，而不是「今天此刻往前推 24 小时」。

    纯读：不写库、不记审计（WS 每 500ms 会调一次）。
    """
    exec_where, exec_params = _ws_clause("workspace_id", visible)
    rows = await db.fetch_all(
        "SELECT to_char(started_at AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24') AS hour_key,"
        " COALESCE(SUM(rows_total), 0) AS rows, count(*) AS executions"
        " FROM dfc_execution"
        f" WHERE (started_at AT TIME ZONE 'Asia/Shanghai')::date = %s::date{exec_where}"
        " GROUP BY 1 ORDER BY 1",
        (day, *exec_params),
    )
    # 先建 24 个空桶，再把查到的非空小时填进去
    buckets: list[dict[str, int]] = [
        {"hour": hour, "rows": 0, "executions": 0} for hour in range(24)
    ]
    for row in rows:
        key = str(row.get("hour_key") or "")
        # `YYYY-MM-DD HH` 至少 13 位；后两位是小时。脏值整行跳过，不能让整页 500
        if len(key) < 13:
            continue
        hour_text = key[11:13]
        if not hour_text.isdigit():
            continue
        hour = int(hour_text)
        if not 0 <= hour <= 23:
            continue
        buckets[hour]["rows"] = _int(buckets[hour]["rows"]) + _int(row.get("rows"))
        buckets[hour]["executions"] = _int(buckets[hour]["executions"]) + _int(
            row.get("executions")
        )
    return {
        "date": day,
        "granularity": "hour",
        "buckets": buckets,
        "total": sum(bucket["rows"] for bucket in buckets),
    }


async def _recent(db, visible: set[str] | None = None) -> list[dict[str, Any]]:
    """最近 4 条执行，按 `started_at` 倒序（契约 §9.1）；只取可见空间里的执行。"""
    exec_where, exec_params = _ws_clause("e.workspace_id", visible)
    rows = await db.fetch_all(
        "SELECT e.id, e.flow_id, COALESCE(f.name, e.flow_id) AS flow_name,"
        " e.release, e.run_id, e.status, e.trigger_kind, e.started_at, e.elapsed_ms,"
        " e.blocks_done, e.blocks_total, e.rows_total, e.steps_done, e.steps_total,"
        " f.cron"
        " FROM dfc_execution e LEFT JOIN dfc_flow f ON f.id = e.flow_id"
        f" WHERE TRUE{exec_where}"
        " ORDER BY e.started_at DESC NULLS LAST, e.id DESC LIMIT %s",
        (*exec_params, RECENT_LIMIT),
    )
    return [
        {
            "id": r.get("id") or "",
            "flow": r.get("flow_name") or "",
            "release": r.get("release") or "",
            "run_id": r.get("run_id") or "",
            "status": r.get("status") or "",
            "trigger": trigger_label(r.get("trigger_kind"), r.get("cron")),
            "started_at": (
                timeutil.fmt(r["started_at"]) if r.get("started_at") else ""
            ),
            "elapsed_ms": _int(r.get("elapsed_ms")),
            "blocks_done": _int(r.get("blocks_done")),
            "blocks_total": _int(r.get("blocks_total")),
            "rows_total": _int(r.get("rows_total")),
            "steps_done": _int(r.get("steps_done")),
            "steps_total": _int(r.get("steps_total")),
        }
        for r in rows
    ]


async def _alerts(db, user: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """首页告警摘要：未处理/已处理、按级别分档，外加最多 `ALERT_LIMIT` 条未处理。

    **先授权、后统计**（契约 §9.1 `docs/design/接口契约.md:757`）：谓词直接复用
    `alerts.py::_visible_where`——列表、详情、WS 快照与首页共用同一份判定（§9.15），
    首页不能自成一套，否则会出现「首页数出 3 条、点进告警中心只剩 1 条」。两个模块
    都没有读权限时返回 `None`，调用方不输出 `alerts` 键（契约要求「未授权不返回
    全平台计数」）。

    计数与 `GET /alerts` 走同一张表、同一套中文翻译（`alerts.shape`），所以首页和
    告警中心对同一条告警显示的级别/状态一定一致。`status` 一列既可能是机器值
    （`open`/`acked`）也可能是存量中文（`未处理`/`已处理`），因此按集合比对。
    """
    platform_read = perm.can_platform(user, alerts.ALERT_PLATFORM_MODULE)
    business_read = perm.can(user, alerts.ALERT_BUSINESS_MODULE, alerts.ALERT_BUSINESS_ACTION, "read")
    if not platform_read and not business_read:
        return None
    where, scope_params = await alerts._visible_where(
        db, user, scope_filter=None, workspace_id=None, execution_id=None, node_id=None
    )
    cond = (" WHERE " + " AND ".join(where)) if where else ""
    row = await db.fetch_one(
        "SELECT"
        " count(*) FILTER (WHERE lower(status) <> ALL(%s)) AS open,"
        " count(*) FILTER (WHERE lower(status) = ANY(%s)) AS acked,"
        " count(*) FILTER (WHERE lower(status) <> ALL(%s) AND lower(level) = ANY(%s)) AS critical,"
        " count(*) FILTER (WHERE lower(status) <> ALL(%s) AND lower(level) = ANY(%s)) AS warning,"
        " count(*) FILTER (WHERE lower(status) <> ALL(%s) AND lower(level) = ANY(%s)) AS info"
        " FROM dfc_alert" + cond,
        (
            list(alerts.ACKED_VALUES),
            list(alerts.ACKED_VALUES),
            list(alerts.ACKED_VALUES),
            list(CRITICAL_VALUES),
            list(alerts.ACKED_VALUES),
            list(WARNING_VALUES),
            list(alerts.ACKED_VALUES),
            list(INFO_VALUES),
            *scope_params,
        ),
    )
    row = row or {}
    # 明细同样走授权谓词（形状与 GET /alerts 逐键一致，中文值只在 alerts.shape 翻）
    item_rows = await db.fetch_all(
        f"SELECT {alerts._COLUMNS} FROM dfc_alert" + (cond or " WHERE 1 = 1")
        + " AND lower(status) <> ALL(%s)"
        " ORDER BY ts DESC NULLS LAST, id DESC LIMIT %s",
        (*scope_params, list(alerts.ACKED_VALUES), ALERT_LIMIT),
    )
    return {
        "open": _int(row.get("open")),
        "acked": _int(row.get("acked")),
        "critical": _int(row.get("critical")),
        "warning": _int(row.get("warning")),
        "info": _int(row.get("info")),
        "items": [alerts.shape(item) for item in item_rows],
    }


async def _executions_today(db, visible: set[str] | None = None) -> dict[str, int]:
    """今天开始过的执行按终态分档（`today_rows` 只给行数，看不出成功率）。"""
    today = timeutil.now().strftime("%Y-%m-%d")
    exec_where, exec_params = _ws_clause("workspace_id", visible)
    row = await db.fetch_one(
        "SELECT count(*) AS total,"
        " count(*) FILTER (WHERE lower(status) = ANY(%s)) AS succeeded,"
        " count(*) FILTER (WHERE lower(status) = ANY(%s)) AS failed,"
        " count(*) FILTER (WHERE lower(status) = ANY(%s)) AS stopped,"
        " count(*) FILTER (WHERE COALESCE(lower(status), '') <> ALL(%s)) AS running"
        " FROM dfc_execution"
        f" WHERE (started_at AT TIME ZONE 'Asia/Shanghai')::date = %s::date{exec_where}",
        (
            ["success", "succeeded"],
            ["failed", "partial_failed"],
            ["stopped", "cancelled", "canceled"],
            list(TERMINAL_STATUSES),
            today,
            *exec_params,
        ),
    )
    row = row or {}
    return {
        "total": _int(row.get("total")),
        "succeeded": _int(row.get("succeeded")),
        "failed": _int(row.get("failed")),
        "running": _int(row.get("running")),
        "stopped": _int(row.get("stopped")),
    }


async def _nodes(db) -> dict[str, int]:
    """节点按状态分档：`online` / `lost` / `draining`（`total` 与 `nodes_total` 同口径）。

    与 `nodes_online`/`nodes_total` 一样只数存活的节点行：逻辑删除与逻辑退役的节点
    已经不在 `GET /nodes` 列表里，不能再在首页分档里冒充 `lost`。
    """
    row = await db.fetch_one(
        "SELECT count(*) AS total,"
        " count(*) FILTER (WHERE status = 'online') AS online,"
        " count(*) FILTER (WHERE status = 'lost') AS lost,"
        " count(*) FILTER (WHERE status = 'draining') AS draining"
        " FROM dfc_node"
        " WHERE deleted_at IS NULL AND legacy_retired_at IS NULL"
    )
    row = row or {}
    return {
        "online": _int(row.get("online")),
        "lost": _int(row.get("lost")),
        "draining": _int(row.get("draining")),
        "total": _int(row.get("total")),
    }


async def _published(db, visible: set[str] | None = None) -> dict[str, int]:
    """已发布（真正在线）的模型/流程数——`models`/`flows` 总数里混着草稿与下线。

    模型侧加 `current_version IS NOT NULL`：线上指针只有 promote 才写，没有它就不是
    上线（契约 §8.3 `:847`）。旧版构建把成功写成 `status='published'` 但不写指针，
    那些历史行否则会长期被算成「在线」；版本状态读侧同样做了归一化
    （`services/model/publish.py::_version_status`、`services/model/model.py::_status_out`）。
    """
    model_where, model_params = _ws_clause("workspace_id", visible)
    flow_where, flow_params = _ws_clause("workspace_id", visible)
    row = await db.fetch_one(
        "SELECT"
        " (SELECT count(*) FROM dfc_model"
        f"   WHERE status = 'published' AND current_version IS NOT NULL{model_where}) AS models,"
        f" (SELECT count(*) FROM dfc_flow WHERE status = 'published'{flow_where}) AS flows",
        (*model_params, *flow_params),
    )
    row = row or {}
    return {"models": _int(row.get("models")), "flows": _int(row.get("flows"))}


async def _schedule_next(db, visible: set[str] | None = None) -> dict[str, Any]:
    """最近一个到期的启用调度；一个都没有时返回 `{}`（首页显示「暂无排期」）。

    `dfc_schedule` 自己没有归属列，归属看它排的流程（`dfc_flow.workspace_id`），
    所以可见性条件挂在 JOIN 出来的 `f.workspace_id` 上。
    """
    flow_where, flow_params = _ws_clause("f.workspace_id", visible)
    row = await db.fetch_one(
        "SELECT s.flow_id, COALESCE(f.name, s.flow_id) AS flow_name, s.cron, s.next_run"
        " FROM dfc_schedule s LEFT JOIN dfc_flow f ON f.id = s.flow_id"
        f" WHERE s.enabled = 1 AND s.next_run IS NOT NULL{flow_where}"
        " ORDER BY s.next_run ASC, s.flow_id ASC LIMIT 1",
        (*flow_params,),
    )
    if not row or not row.get("next_run"):
        return {}
    return {
        "flow_id": row.get("flow_id") or "",
        "flow": row.get("flow_name") or "",
        "cron": row.get("cron") or "",
        "next_run": str(row.get("next_run") or ""),
    }


async def _main_flow_id(db, visible: set[str] | None = None) -> str:
    """主流程：最近一次执行用的流程；没执行过就取 `updated_at` 最新的流程。

    两步都必须只在可见范围内挑，否则非全局账号的首页会把别人空间的流程（含
    `steps[]`）画出来。
    """
    exec_where, exec_params = _ws_clause("workspace_id", visible)
    row = await db.fetch_one(
        "SELECT flow_id FROM dfc_execution"
        f" WHERE TRUE{exec_where}"
        " ORDER BY started_at DESC NULLS LAST, id DESC LIMIT 1",
        (*exec_params,),
    )
    flow_id = (row or {}).get("flow_id") or ""
    if flow_id:
        return flow_id
    flow_where, flow_params = _ws_clause("workspace_id", visible)
    row = await db.fetch_one(
        "SELECT id FROM dfc_flow"
        f" WHERE TRUE{flow_where}"
        " ORDER BY updated_at DESC NULLS LAST, id ASC LIMIT 1",
        (*flow_params,),
    )
    return (row or {}).get("id") or ""


async def flow_object(
    db, flow_id: str, visible: set[str] | None = None
) -> dict[str, Any]:
    """主流程的完整对象（形状同 §9.4 `GET /flows/{id}`）：流程头 + `steps[]` + `edges[]`。

    给了 `visible` 时，流程头必须先落在可见范围内；不可见与不存在同形（回 `{}`），
    不泄露「这个 id 存在但你看不到」。
    """
    if not flow_id:
        return {}
    flow_where, flow_params = _ws_clause("workspace_id", visible)
    head = await db.fetch_one(
        "SELECT id, name, status, release, cron, owner, updated_at,"
        " max_chain, retention_age_min, retention_bytes_gb"
        f" FROM dfc_flow WHERE id = %s{flow_where}",
        (flow_id, *flow_params),
    )
    if head is None:
        return {}

    step_rows = await db.fetch_all(
        "SELECT step_id, name, kind, model_ref, topic_out, read_json, write_json,"
        " descr, x, y, w, h FROM dfc_flow_step WHERE flow_id = %s"
        " ORDER BY x ASC NULLS LAST, step_id ASC",
        (flow_id,),
    )
    input_rows = await db.fetch_all(
        "SELECT step_id, from_step, role FROM dfc_flow_step_input"
        " WHERE flow_id = %s ORDER BY step_id ASC, from_step ASC",
        (flow_id,),
    )
    edge_rows = await db.fetch_all(
        "SELECT edge_id, from_step, to_step, role FROM dfc_flow_edge"
        " WHERE flow_id = %s ORDER BY edge_id ASC",
        (flow_id,),
    )

    inputs: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in input_rows:
        inputs[row.get("step_id") or ""].append(
            {"from": row.get("from_step") or "", "role": row.get("role") or ""}
        )

    steps: list[dict[str, Any]] = []
    for row in step_rows:
        step_id = row.get("step_id") or ""
        kind = row.get("kind") or ""
        steps.append(
            {
                "id": step_id,
                "name": row.get("name") or step_id,
                "kind": kind,
                "model_ref": row.get("model_ref"),
                "topic_out": row.get("topic_out"),
                "inputs": inputs.get(step_id, []),
                "x": _num(row.get("x")),
                "y": _num(row.get("y")),
                "w": _num(row.get("w")),
                "h": _num(row.get("h")),
                "descr": row.get("descr") or "",
                # extract 只读、load 只写、transform 两样都没有（§9.4）
                "read": _json_or_none(row.get("read_json")) if kind == "extract" else None,
                "write": _json_or_none(row.get("write_json")) if kind == "load" else None,
            }
        )

    payload_obj: dict[str, Any] = dict(head)
    # `dfc_flow.updated_at` 自 0066 起是 TIMESTAMPTZ（psycopg 返回 datetime）：
    # 直接进响应体会让 `json.dumps` 抛 TypeError（base.py 的 write_json 没有 default=），
    # 对外仍是契约 §9.1/§9.4 的 `YYYY-MM-DD HH:MM:SS`（Asia/Shanghai 无后缀）。
    if payload_obj.get("updated_at") is not None:
        payload_obj["updated_at"] = timeutil.fmt(payload_obj["updated_at"])
    payload_obj["steps"] = steps
    payload_obj["edges"] = [
        {
            "id": row.get("edge_id") or "",
            "from": row.get("from_step") or "",
            "to": row.get("to_step") or "",
            "role": row.get("role") or "",
        }
        for row in edge_rows
    ]
    return payload_obj


async def payload(
    db, user: dict[str, Any] | None = None, date: str | None = None
) -> dict[str, Any]:
    """与 `GET /api/v1/overview` 的 `data` 完全同构的对象（契约 §9.1）。

    HTTP handler 与 realtime `overview` topic 都走这里，保证两边形状永不漂移。
    **纯读**：不写库、不记审计（WS 每 500ms 调一次）。

    `user` 不是摆设：契约 §9.1（`docs/design/接口契约.md:757`）要求 `models`/`flows`
    是「授权范围内的真实计数」，§7（`:337`）要求一切聚合「先过滤授权集合再计算」。
    所以每个带归属的查询都按 `workspace.member_workspace_ids()` 收窄，告警摘要再按
    `alerts.py::_visible_where` 的模块 + 空间谓词收窄；`user` 为 `None`（后台任务、
    旧调用点）时按「没有任何空间可见」处理，只有全局角色才看得到全部。

    `date` 是可选的 `YYYY-MM-DD`（HTTP 侧由 `?date=` 传入，已做格式校验）：给了就按
    那一天聚合 `today_rows` / `rows_hourly`，缺省为今天。realtime 的两个调用点都不传
    这个参数，所以 WS 推送的永远是今天的口径——推送的是「首页此刻」而不是「用户正在
    翻看的历史日期」，两者混用会让柱状图在后台被今天的数字悄悄改写。
    """
    day = date or today_text()
    visible = await _visible_workspaces(db, user)
    data: dict[str, Any] = dict(await _counters(db, visible))
    data["today_rows"] = await _today_rows(db, day, visible)
    data["recent"] = await _recent(db, visible)
    data["flow"] = await flow_object(db, await _main_flow_id(db, visible), visible)
    # 以下为「信息量」增量键（CONTEXT 见模块 docstring）：老客户端忽略即可
    summary = await _alerts(db, user)
    if summary is not None:
        # 没有告警读授权时不输出该键：契约 §9.1 要求「未授权不返回全平台计数」
        data["alerts"] = summary
    data["executions_today"] = await _executions_today(db, visible)
    data["nodes"] = await _nodes(db)
    data["published"] = await _published(db, visible)
    data["schedule_next"] = await _schedule_next(db, visible)
    data["rows_hourly"] = await _rows_hourly(db, day, visible)
    return data
