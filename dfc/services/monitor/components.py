"""节点组件监测的判定层：有界读取一页 + 逐组件纯判定（本模块不写库）。

裁决原文：``docs/design/接口契约.md:1949``「node_component 裁决（2026-12-04）」。
六条约束在这里如何落地：

1. **每组件独立**：判定只读**该组件自己那一行**的 ``observed_at`` / ``received_at`` /
   ``last_seen_at`` / ``evidence_revision`` / ``instance_id``。这里没有三组件
   ``MAX(received_at)``、没有节点心跳、也没有「一项新鲜就续绿另一项」的通道。
2. **report 只是受限证据**：``node_report`` / ``proc`` 来源的「没看到进程」「退出」
   一律只能表达 ``observation_unknown``（``node_component_unobserved``）；
   ``fault``（``node_component_unavailable``）只留给独立 OS 监管证据
   （``OS_SUPERVISION_SOURCES``）判定的确定非预期失败。report 不能证明自己或别人死亡。
3. **维护意图**：只有库侧 ``dfc_component_monitor_next_page`` 匹配出来的持久意图
   （``maintenance`` / ``drain``，且实例匹配或为全实例意图）才把该组件按
   ``monitoring_ended`` 收口；一个组件的 drain 不会静音同节点其它组件。
4. **解除 fault 的门限在库侧**：本模块只提交单次「新鲜正向就绪」观测，
   「连续 2 次」由 ``dfc_component_monitor_write`` 的 ``positive_streak`` 门控。
5. **有界遍历**：每轮只消费一页（≤200 目标），游标持久在
   ``dfc_component_monitor_cursor``；本模块不保存任何本地去重字典，进程重启不清零。
6. **节点失联另算**：组件异常不推断节点 ``offline``，那仍由 ``node.offline``
   （``node_health``）承载。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from dfc.common import timeutil
from dfc.services.monitor.write import (
    COMPONENT_EVIDENCE_SOURCES as COMPONENT_EVIDENCE_SOURCE_SET,
    NODE_COMPONENT_NAMES,
    OS_SUPERVISION_SOURCES as COMPONENT_OS_SUPERVISION_SOURCES,
    node_component_target,
)

#: 组件行多少秒没有可信观测就算「观测缺失」（可观测性 §6.3：>180s 独立 unknown）。
NODE_COMPONENT_STALE_SECONDS = 180.0
#: 组件评估节拍（秒）：一轮一页，每次最多 ``NODE_COMPONENT_PAGE_LIMIT`` 个目标。
NODE_COMPONENT_INTERVAL_SECONDS = 60.0
#: 时钟超前容忍（秒）；超过就当「本轮证据不可信」，不猜状态。
NODE_COMPONENT_CLOCK_SKEW_SECONDS = 30.0
#: 一轮的页上限，与库函数 ``dfc_component_monitor_next_page`` 的 1..200 一致。
NODE_COMPONENT_PAGE_LIMIT = 200
#: 每节点登记的组件（与 ``dfc/store/schema/delta.sql`` 的 target_id 正则一致）。
NODE_COMPONENTS: tuple[str, ...] = ("worker", "report", "nats")

#: 规则登记：fault 与 observation_unknown 用**两个** rule_id，互不回写。
NODE_COMPONENT_RULES: dict[str, str] = {
    "unavailable": "node_component_unavailable",
    "unobserved": "node_component_unobserved",
}

#: 独立 OS 监管来源：只有它们判定的「确定非预期失败」才允许 fault/critical。
#: （闭集定义在 ``write`` 模块，与库侧 CHECK 保持同一份；这里只重新导出。）
OS_SUPERVISION_SOURCES = COMPONENT_OS_SUPERVISION_SOURCES
#: 自报来源（节点 report / 进程探测）：永远不能证明死亡。
SELF_REPORTED_SOURCES = frozenset({"node_report", "proc"})
#: 库侧 ``evidence_source`` 的闭集（与 ``delta.sql`` 的 CHECK 一致）。
COMPONENT_EVIDENCE_SOURCES = COMPONENT_EVIDENCE_SOURCE_SET

#: 匹配到就暂停该组件监测的持久意图；收口原因码沿用库侧 ``monitoring_ended``。
MAINTENANCE_INTENTS: tuple[str, ...] = ("maintenance", "drain")
INTENT_END_REASONS: dict[str, str] = {
    "maintenance": "component_maintenance",
    "drain": "component_drain",
}


def component_scanner_id(node_id: str) -> str:
    """本 monitor 的持久游标键：按节点固定，重启后从上次游标继续。"""

    token = str(node_id or "monitor")
    return f"dfc-monitor:{token}"


def _text(value: Any) -> str:
    return str(value).strip() if value is not None else ""


def _as_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _revision(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _own_age_seconds(row: Mapping[str, Any], stamp: datetime) -> float | None:
    """只用**该组件自己**的时间戳算新鲜度；没有任何时间戳返回 ``None``。"""

    stamps = [
        moment
        for moment in (
            _as_utc(row.get("observed_at")),
            _as_utc(row.get("received_at")),
            _as_utc(row.get("last_seen_at")),
        )
        if moment is not None
    ]
    if not stamps:
        return None
    return (stamp - max(stamps)).total_seconds()


def _plan(
    base: Mapping[str, Any],
    *,
    rule_ids: Iterable[str],
    observed_state: str,
    reason: str,
    action: str = "write",
    end_reason: str | None = None,
) -> dict[str, Any]:
    plan = dict(base)
    plan["action"] = action
    plan["rule_ids"] = tuple(rule_ids)
    plan["observed_state"] = observed_state
    plan["reason"] = reason
    plan["end_reason"] = end_reason
    return plan


def plan_component_alert(
    row: Mapping[str, Any],
    *,
    now: datetime | None = None,
    stale_seconds: float = NODE_COMPONENT_STALE_SECONDS,
    clock_skew_seconds: float = NODE_COMPONENT_CLOCK_SKEW_SECONDS,
) -> dict[str, Any] | None:
    """判定一个 ``(节点, 组件)`` 目标这一轮该提交什么；``None`` 表示本轮不写。

    ``row`` 是 ``dfc_component_monitor_next_page`` 的一行（组件事实可能整列为
    NULL —— 那表示「这个目标从来没有过组件行」，不是退出证据）。
    """

    node_id = _text(row.get("node_id"))
    component = _text(row.get("component"))
    if component not in NODE_COMPONENTS:
        raise ValueError(f"未登记的节点组件：{component or '<empty>'}")
    target_id = node_component_target(node_id, component)
    stamp = _as_utc(now) or timeutil.utcnow()

    source = _text(row.get("evidence_source")) or "none"
    base: dict[str, Any] = {
        "component": component,
        "node_id": node_id,
        "target_id": target_id,
        "instance_id": _text(row.get("instance_id")) or None,
        "evidence_source": source,
        "evidence_revision": _revision(row.get("evidence_revision")),
        "intent": _text(row.get("intent")) or None,
    }

    # ② / ③：已持久且匹配该组件（库侧已按实例过滤）的维护意图才暂停对应监测。
    intent = base["intent"]
    if intent is not None:
        if intent not in MAINTENANCE_INTENTS:
            raise ValueError(f"未登记的组件维护意图：{intent}")
        return _plan(
            base,
            rule_ids=(
                NODE_COMPONENT_RULES["unavailable"],
                NODE_COMPONENT_RULES["unobserved"],
            ),
            observed_state="",
            action="end",
            end_reason=INTENT_END_REASONS[intent],
            reason=f"匹配到已持久意图 {intent}：按 monitoring_ended 结束该组件监测"
            "（不伪造恢复，不影响同节点其它组件）",
        )

    # ②：观测不可信（quality=unknown）只能表达观测缺失，不能推出死亡。
    quality = _text(row.get("quality")) or "unknown"
    reason_code = _text(row.get("quality_reason")) or _text(row.get("reason_code"))
    if quality != "valid":
        return _plan(
            base,
            rule_ids=(NODE_COMPONENT_RULES["unobserved"],),
            observed_state="unknown",
            reason=reason_code or "组件观测质量不是 valid（不能当作当前事实）",
        )

    age = _own_age_seconds(row, stamp)
    if age is None:
        return _plan(
            base,
            rule_ids=(NODE_COMPONENT_RULES["unobserved"],),
            observed_state="unknown",
            reason="该组件从未上报可信观测",
        )
    if age < -clock_skew_seconds:
        # 时间戳在时钟超前容忍之外：证据本身不可信，本轮不判、也不续绿。
        return None
    if age > stale_seconds:
        return _plan(
            base,
            rule_ids=(NODE_COMPONENT_RULES["unobserved"],),
            observed_state="unknown",
            reason=f"最近可信观测已过期 {age:.0f}s（阈值 {stale_seconds:.0f}s）",
        )

    liveness = _text(row.get("liveness")) or "unknown"
    readiness = _text(row.get("readiness")) or "unknown"
    if liveness == "exited":
        if source in OS_SUPERVISION_SOURCES:
            return _plan(
                base,
                rule_ids=(NODE_COMPONENT_RULES["unavailable"],),
                observed_state="unavailable",
                reason=f"独立 OS 监管证据（{source}）判定组件确定非预期退出",
            )
        return _plan(
            base,
            rule_ids=(NODE_COMPONENT_RULES["unobserved"],),
            observed_state="unknown",
            reason=f"组件报称已退出，但证据来源是 {source}，不能证明死亡"
            "（需独立 OS 监管证据才允许 fault）",
        )
    if liveness == "alive":
        if readiness == "not_ready":
            # 活着但未就绪：不是正向就绪证据，因此既不解除 fault、也不声称观测缺失。
            return None
        return _plan(
            base,
            rule_ids=(
                NODE_COMPONENT_RULES["unavailable"],
                NODE_COMPONENT_RULES["unobserved"],
            ),
            observed_state="healthy",
            reason="新鲜正向观测：组件存活且未报未就绪（解除 fault 仍需库侧连续两次）",
        )
    return _plan(
        base,
        rule_ids=(NODE_COMPONENT_RULES["unobserved"],),
        observed_state="unknown",
        reason=reason_code or "组件存活状态未知",
    )


def plan_component_page(
    page: Mapping[str, Any],
    *,
    now: datetime | None = None,
    node_filter: str | None = None,
    stale_seconds: float = NODE_COMPONENT_STALE_SECONDS,
    clock_skew_seconds: float = NODE_COMPONENT_CLOCK_SKEW_SECONDS,
) -> list[dict[str, Any]]:
    """把一页（``next_component_page`` 的返回值）折成待提交的计划列表。"""

    plans: list[dict[str, Any]] = []
    for row in page.get("rows") or ():
        if node_filter and _text(row.get("node_id")) != node_filter:
            continue
        plan = plan_component_alert(
            row,
            now=now,
            stale_seconds=stale_seconds,
            clock_skew_seconds=clock_skew_seconds,
        )
        if plan is not None:
            plans.append(plan)
    return plans


def page_summary(page: Mapping[str, Any]) -> dict[str, Any]:
    """本轮的遍历事实（进事件，便于核对「未扫到目标不算本轮健康」）。"""

    return {
        "page_rows": int(page.get("page_rows") or 0),
        "cursor_key": page.get("cursor_key"),
        "round_no": page.get("round_no"),
        "wrapped": bool(page.get("wrapped")),
        "page_limit": NODE_COMPONENT_PAGE_LIMIT,
    }
