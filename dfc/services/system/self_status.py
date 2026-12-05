"""控制面进程自报组件状态（契约 §9.17.4 的最小可信实现）。

为什么要有这个模块：`dfc_component_status` 只定义了「最新安全事实」的读模型与
表结构，采集侧长期没有写入方——单机只跑 `dfc-api` 时，系统状态页五个控制服务
全是「尚未采集到可信证据」。但「本进程是否活着、依赖是否就绪」恰恰是本进程
自己最清楚、且可以低成本证实的事实，因此由每个角色进程在启动后自报：

* `liveness`：进程在心跳循环里就是 `alive`，优雅关闭时写一次 `exited`；
* `readiness`：由调用方给出的依赖探测（例如 `SELECT 1`）决定，
  `alive` 不等于 `ready`，探测失败写 `not_ready`；
* `quality`：自报就是实时证据，恒为 `valid`，并带 `observed_at`；
* `instance_id`：`角色@主机:pid`，与租约/step 归属同一口径（§6.3）。

不探测其它进程、不在 GET 时采集、不伪造未运行角色的状态：没启动的角色仍然
显示「无心跳」，这与「服务没起来」是同一件事，不做美化。
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
from typing import Any, Awaitable, Callable

log = logging.getLogger(__name__)

#: 与 `dfc/services/system/components.py` 的固定五控制服务同名。
SELF_COMPONENTS = (
    "dfc-api",
    "dfc-scheduler",
    "dfc-resource",
    "dfc-node",
    "dfc-monitor",
)

#: 采集周期（契约：组件采集固定默认 60s；自报心跳取更短窗口，页面才像「实时」）。
HEARTBEAT_SECONDS = 15.0

_UPSERT = """
INSERT INTO public.dfc_component_status (
    scope, component, node_id, instance_id, liveness, readiness,
    observed_at, received_at, last_seen_at, evidence_source, quality,
    quality_reason, reason_code, source_boot_id, source_seq
) VALUES (
    'service', %s, NULL, %s, %s, %s,
    %s, %s, %s, 'self', 'valid',
    NULL, %s, NULL, NULL
)
ON CONFLICT (component) WHERE scope = 'service'
DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    liveness = EXCLUDED.liveness,
    readiness = EXCLUDED.readiness,
    observed_at = EXCLUDED.observed_at,
    received_at = EXCLUDED.received_at,
    last_seen_at = CASE
        WHEN EXCLUDED.liveness = 'alive' THEN EXCLUDED.last_seen_at
        ELSE public.dfc_component_status.last_seen_at
    END,
    quality = 'valid',
    quality_reason = NULL,
    reason_code = EXCLUDED.reason_code,
    evidence_revision = nextval('public.dfc_component_status_revision_seq')
-- 退出事实必须明确针对同一创建身份（契约 §9.17.4「旧实例迟到报告不覆盖当前实例」）：
-- 老进程优雅关闭时可能晚于新实例启动才写 exited，若无条件更新，页面会把还活着的
-- 当前实例显示成「已退出」。因此 `exited` 只在库里存的 instance_id 与本进程一致时
-- 生效；库里实例为空（身份不明）也不接受 exited，宁可保留 unknown。
WHERE public.dfc_component_status.instance_id = EXCLUDED.instance_id
   OR EXCLUDED.liveness <> 'exited'
"""


def instance_id(role: str) -> str:
    """进程实例标识：`角色@主机:pid`（与 `dfc/cli/common.py:instance_id` 同口径）。"""
    return f"{role}@{socket.gethostname()}:{os.getpid()}"


def _now() -> Any:
    from dfc.common import timeutil

    return timeutil.utcnow()


async def write_status(
    db: Any,
    component: str,
    *,
    instance: str,
    liveness: str,
    readiness: str = "unknown",
    reason_code: str | None = None,
) -> None:
    """写一行最新事实；任何异常只记日志，不影响角色主循环。"""
    try:
        now = _now()
        await db.execute(
            _UPSERT,
            (
                component,
                instance,
                liveness,
                readiness,
                now,
                now,
                now,
                reason_code,
            ),
        )
    except Exception:  # 自报失败不能拖垮业务主循环
        log.warning("组件状态自报失败：component=%s", component, exc_info=True)


Probe = Callable[[], Awaitable[tuple[str, str | None]]]


class SelfStatusReporter:
    """一个角色进程的自报器：启动即报一次，之后按周期心跳，关闭写 exited。"""

    def __init__(
        self,
        db: Any,
        component: str,
        *,
        probe: Probe | None = None,
        interval: float = HEARTBEAT_SECONDS,
    ) -> None:
        if component not in SELF_COMPONENTS:
            raise ValueError(f"未知控制组件：{component}")
        self._db = db
        self._component = component
        self._probe = probe
        self._interval = max(1.0, float(interval))
        self._instance = instance_id(component.replace("dfc-", ""))
        self._task: asyncio.Task[None] | None = None
        self._beats = 0

    @property
    def instance(self) -> str:
        return self._instance

    async def beat(self) -> None:
        readiness, reason = "ready", None
        if self._probe is not None:
            try:
                readiness, reason = await self._probe()
            except Exception:  # 探测失败按「未就绪」报，不让心跳任务死掉
                log.warning("组件就绪探测失败：component=%s", self._component, exc_info=True)
                readiness, reason = "not_ready", "probe_failed"
        await write_status(
            self._db,
            self._component,
            instance=self._instance,
            liveness="alive",
            readiness=readiness,
            reason_code=reason,
        )
        # 心跳本身是作业系统与监控的事实，不写运行日志就不会出现在「运行日志」页；
        # 但自报周期是 15 s，逐拍落日志噪声过大，按约 60 s 节流一条 INFO（不改任何顶层键，
        # 消息只带组件/实例/就绪，不含路径与凭据）。
        self._beats += 1
        every = max(1, int(round(60.0 / self._interval)))
        if self._beats % every == 1:
            log.info(
                "心跳：component=%s instance=%s readiness=%s（第 %d 次）",
                self._component,
                self._instance,
                readiness,
                self._beats,
            )

    async def _loop(self) -> None:
        while True:
            try:
                await self.beat()
            except asyncio.CancelledError:
                raise
            except Exception:  # 心跳循环自身也不许静默退出
                log.warning("组件心跳失败：component=%s", self._component, exc_info=True)
            await asyncio.sleep(self._interval)

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def stop(self, *, reason_code: str = "graceful_stop") -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await write_status(
            self._db,
            self._component,
            instance=self._instance,
            liveness="exited",
            readiness="unknown",
            reason_code=reason_code,
        )


def db_probe_for(db: Any) -> Probe:
    """把连接池绑进探测函数（reporter 只接受零参可等待调用）。"""

    async def probe() -> tuple[str, str | None]:
        return await db_probe(db)

    return probe


async def db_probe(db: Any) -> tuple[str, str | None]:
    """API 角色的就绪探测：数据库还能做一次最轻的读，就算 ready。"""
    try:
        await db.fetch_value("SELECT 1")
    except Exception:
        log.warning("自报就绪探测失败：数据库不可读", exc_info=True)
        return "not_ready", "dependency_unavailable"
    return "ready", None
