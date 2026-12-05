"""维护意图窗口：控制服务的「预期停止」只认它（可观测性 §6.3、部署与运维 §4.5）。

**为什么要有这一层。** 控制服务（`dfc-api` / `dfc-scheduler` / `dfc-resource` /
`dfc-node`）的退出判定如果只看 `exit 0` 或 `SIGTERM`，等于把「自己退出」一律当成
预期停止：崩溃前恰好走过 shutdown 路径、被 `kill` 掉、被 OOM 之前主动 `sys.exit(0)`
都会静默。设计口径是反过来的——**只有与该目标/进程代次匹配、退出前已冻结且仍有效
的维护意图**才证明预期停止；`exit 0`、收到 `SIGTERM`、走 shutdown 代码路径本身都不
豁免，缺意图的可信退出仍按非预期退出报警（`docs/design/可观测性.md:229`）。
所以判定入口是「这个目标此刻是否有冻结的维护意图」，代码在这里，调用方是
`dfc/cli/monitor.py::Supervisor._record_exit`。

**窗口不是静音开关。** 最长 900 秒、不自动延长、到期重新授权；登记必须说明目标
逻辑角色、原 owner 代次、变更关联和理由（`docs/design/部署与运维.md:255`）。窗口
只解释「预期内的短暂未就绪/旧 lease 等待」，不改写原始观测、不确认或清除真实故障：
窗口外或未命中的异常退出、续租失败、依赖/身份/备份故障、非目标角色故障和任何
`unknown` 一律照常告警。

**本模块只做三件事**：窗口形状与不变量（:class:`MaintenanceWindow` /
:func:`validate_window`）、命中判定（:func:`window_covers`）、以及从
`dfc_maintenance_window` 取当前有效窗口（异步 :func:`active_window` 走
`dfc.store.pg.Database`；同步 :func:`active_window_sync` 供 CLI 用，同一条 SQL）。
登记写入不在本模块——登记入口属于运维变更流程，DDL 见
`dfc/store/schema/delta.sql` 第 20 节。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping

from dfc.common import timeutil

#: 单个窗口的最长授权时间；到点即失效，不自动延长（部署与运维 §4.5）。
MAX_WINDOW_SECONDS = 900

#: 窗口作用域闭集。`control_service` 只解释指定逻辑角色的停止；`user_all` 是
#: 用户级全局窗口（`component IS NULL`），用于整机停机维护。
SCOPE_CONTROL_SERVICE = "control_service"
SCOPE_USER_ALL = "user_all"
WINDOW_SCOPES = (SCOPE_CONTROL_SERVICE, SCOPE_USER_ALL)

#: 控制服务的逻辑角色闭集，与 `alerts.PLATFORM_CONTROL_ROLES` 同集。
CONTROL_ROLES = ("api", "sched", "resource", "node")

#: 同步查询的连接/语句超时（秒 / 毫秒）。门禁在监控主循环里同步读库，
#: 读不动时必须快速失败，不能把整个 tick 拖住。
CONNECT_TIMEOUT = 3.0
STATEMENT_TIMEOUT_MS = 2000

#: 命中一条窗口的 SQL：时间窗内、未取消、且「全局窗口或正好是该组件」。
#: 传 `component=None` 时右侧 `component = %s` 是 `NULL` 比较（unknown），
#: 只剩全局行能命中——这就是「`active_window(None)` = 用户级全局窗口」。
#: 排序把具体组件放在全局窗口前面：同时命中时用更窄的那个意图。
ACTIVE_WINDOW_SQL = """
SELECT id, scope, component, owner_instance, owner_epoch, operation_ref,
       reason, actor_id, starts_at, ends_at, cancelled_at, created_at
  FROM public.dfc_maintenance_window
 WHERE cancelled_at IS NULL
   AND starts_at <= %s
   AND ends_at > %s
   AND (component IS NULL OR component = %s)
 ORDER BY (component IS NOT NULL) DESC, ends_at DESC
 LIMIT 1
"""


@dataclass(slots=True)
class MaintenanceWindow:
    """一条已登记的维护意图。

    `component is None` 即用户级全局窗口；`owner_instance` 是登记时的进程身份
    （`role@host:pid`，`dfc.cli.monitor.state_instance` 与
    `dfc.services.system.self_status.instance_id` 同形），空表示不绑定代次——
    新旧进程都能命中，只适合停机类操作，滚动重启不要这么登记。
    """

    id: str
    scope: str
    component: str | None
    starts_at: datetime
    ends_at: datetime
    actor_id: str
    reason: str
    owner_instance: str | None = None
    owner_epoch: int | None = None
    operation_ref: str | None = None
    cancelled_at: datetime | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "MaintenanceWindow":
        return cls(
            id=str(row["id"]),
            scope=str(row["scope"]),
            component=row["component"],
            owner_instance=row["owner_instance"],
            owner_epoch=row["owner_epoch"],
            operation_ref=row["operation_ref"],
            reason=str(row["reason"]),
            actor_id=str(row["actor_id"]),
            starts_at=row["starts_at"],
            ends_at=row["ends_at"],
            cancelled_at=row["cancelled_at"],
            created_at=row.get("created_at"),
        )

    @property
    def is_global(self) -> bool:
        return self.component is None

    @property
    def lifetime_seconds(self) -> float:
        return (self.ends_at - self.starts_at).total_seconds()


def validate_window(window: MaintenanceWindow) -> None:
    """登记前的形状校验；不合法抛 :class:`ValueError`（调用方翻成 4xx）。

    这里拒绝的是「让窗口变成静音开关」的写法：作用域不明、组件与作用域不匹配、
    没有理由/授权人、时区缺失（本地时间会被静默按 UTC 解释）、以及超过
    :data:`MAX_WINDOW_SECONDS` 的超长窗口。
    """

    if not window.id:
        raise ValueError("维护窗口必须有 id")
    if window.scope not in WINDOW_SCOPES:
        raise ValueError(f"未知的维护窗口作用域：{window.scope!r}")
    if window.scope == SCOPE_USER_ALL:
        if window.component is not None:
            raise ValueError("user_all 是用户级全局窗口，component 必须为空")
    else:
        if window.component not in CONTROL_ROLES:
            raise ValueError(f"未知的控制服务角色：{window.component!r}")
    for label, value in (("starts_at", window.starts_at), ("ends_at", window.ends_at)):
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise ValueError(f"{label} 必须是带时区的时间")
    if window.ends_at <= window.starts_at:
        raise ValueError("维护窗口的结束时间必须晚于开始时间")
    if window.lifetime_seconds > MAX_WINDOW_SECONDS:
        raise ValueError(
            f"维护窗口最长 {MAX_WINDOW_SECONDS} 秒（不自动延长），"
            f"本次登记 {window.lifetime_seconds:.0f} 秒"
        )
    if not window.reason.strip():
        raise ValueError("维护窗口必须说明理由")
    if not window.actor_id.strip():
        raise ValueError("维护窗口必须有授权人")


def window_covers(
    window: MaintenanceWindow,
    *,
    component: str | None,
    now: datetime | None = None,
) -> bool:
    """窗口此刻是否覆盖 `component`。

    `component=None` 表示问「有没有用户级全局窗口」：只有全局窗口才算，
    具体角色的窗口不能解释全局停止。
    """

    moment = now or timeutil.utcnow()
    if window.cancelled_at is not None:
        return False
    if not (window.starts_at <= moment < window.ends_at):
        return False
    if window.component is None:
        return True
    if component is None:
        return False
    return window.component == component


async def active_window(
    db: Any,
    component: str | None,
    now: datetime | None = None,
) -> MaintenanceWindow | None:
    """读一次当前生效的窗口（异步，`dfc.store.pg.Database` 风格）。

    `db` 需要提供 ``await db.fetch_one(sql, params)``；`component=None` 只匹配
    用户级全局窗口（见 :data:`ACTIVE_WINDOW_SQL`）。
    """

    moment = now or timeutil.utcnow()
    row = await db.fetch_one(ACTIVE_WINDOW_SQL, (moment, moment, component))
    return None if row is None else MaintenanceWindow.from_row(row)


def active_window_sync(
    dsn: str,
    component: str | None,
    now: datetime | None = None,
    *,
    connect_timeout: float = CONNECT_TIMEOUT,
    statement_timeout_ms: int = STATEMENT_TIMEOUT_MS,
) -> MaintenanceWindow | None:
    """同步版本，给 `dfc.cli.monitor` 的 tick 用同一条 SQL。

    失败不在这里吞掉：门禁读不到意图时必须走 fail-closed（按非预期退出报），
    由调用方决定怎么记事件。
    """

    import psycopg
    from psycopg.rows import dict_row

    moment = now or timeutil.utcnow()
    params = (moment, moment, component)
    with psycopg.connect(
        dsn,
        connect_timeout=connect_timeout,
        autocommit=True,
        row_factory=dict_row,
    ) as conn:
        conn.execute(f"SET statement_timeout = {int(statement_timeout_ms)}")
        row = conn.execute(ACTIVE_WINDOW_SQL, params).fetchone()
    return None if row is None else MaintenanceWindow.from_row(row)
