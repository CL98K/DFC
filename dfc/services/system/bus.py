"""全局总线总览与节点钻取（实时-only，P13 总线实时化）。

四条不可破的口径（契约 §9.14、可观测性 §5.4、部署与运维 §7 一致）
----------------------------------------------------------------
1. **两腿不混用**：`producer_broker`（compute → 冻结 broker）与 `broker_consumer`
   （broker → consumer）各自成 DTO，绝不合并成一条「总线速率」。
2. **累计 ≠ 速率 ≠ 网线流量**：`*_bytes_total` 是累计；速率只用同一 `counter_epoch`
   的首末累计差除以有效 `covered_seconds`；`wire_bytes_total` 只在确有网络观测时出现。
3. **积压 ≠ 延迟**：`num_pending/num_ack_pending/lag` 是条数，`oldest_unacked_age_s`
   是 broker 权威的最老未 ACK 年龄，不是端到端延迟。
4. **未知 ≠ 0**：没有样本、缺端点、跨 `counter_epoch`、`covered_seconds=0`、
   超过 30 秒没更新，统统给 `null`/`unknown`/`stale`，**永远不填 0**。

实时-only 的具体落法
-------------------
- 样本只存在进程内存（`bus_snapshot` 的有界短窗口），**不查也不写任何时序表**；
  `dfc_bus_metric_sample` 不再参与任何计算，因此没有历史桶、历史聚合、保留期与 GC。
- 查询参数只有 `workspace_id/limit/series_limit/cursor`（`page/size` 仅作旧客户端兼容）：
  `from/to/resolution/window_s/points_limit` 这些历史监控参数提交即
  `400 common.bad_param`（契约 §9.14 明确它们「不再是总线查询参数」）。
- 一次请求把当前内存样本固化成不可变快照（`snapshot_id`），
  cursor 绑定「快照 + 授权 scope + 过滤」；快照只按 LRU+TTL 有界保留，
  淘汰或授权变化 → `409 bus.snapshot_stale` 让客户端重取，**不为分页保留历史快照**。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable, Mapping, Sequence

from dfc.common.errors import ApiError, bad_param
from dfc.common.timeutil import fmt as _fmt
from dfc.services.auth import perm
from dfc.services.system import bus_snapshot
from dfc.services.workspace import scope

# --------------------------------------------------------------------------- #
# 常量（枚举与阈值只在 bus_snapshot 定义一份，这里只做别名）
# --------------------------------------------------------------------------- #
PRODUCER_LEG = bus_snapshot.PRODUCER_LEG
CONSUMER_LEG = bus_snapshot.CONSUMER_LEG
LEGS = bus_snapshot.LEGS
QUALITIES = bus_snapshot.QUALITIES
QUALITY_RANK = bus_snapshot.QUALITY_RANK
STALE_SECONDS = bus_snapshot.STALE_SECONDS
RETRY_AFTER_S = bus_snapshot.RETRY_AFTER_S

#: 契约 §9.14：分页参数是 `limit`（默认 50、上限 200），**超过上限 400 拒绝，不夹取**。
LIMIT_DEFAULT = 50
LIMIT_MAX = 200
#: 旧名兼容：这两个常量历史上叫 `PAGE_SIZE_*`，语义已由 `LIMIT_*` 取代。
PAGE_SIZE_DEFAULT = LIMIT_DEFAULT
PAGE_SIZE_MAX = LIMIT_MAX
SERIES_LIMIT_DEFAULT = 100
SERIES_LIMIT_MAX = 200
#: 单页 `running_tasks` 的上限（契约 :1922「最多 200/页、沿同 cursor」）。
RUNNING_TASK_LIMIT = 200

#: 契约 §9.14 表 / §9.9.1「平台钻取业务明细必须重新校验业务模块及空间动作」：
#: 总线读拆两层判定。
#:
#: * **平台半边** = 平台模块安全摘要（`/bus/overview` 的 `bus`、`/nodes/{id}/bus` 的
#:   `node`）。按平台固定政策只读，`can_platform` 只放行 SUPER 与拥有该模块布尔的
#:   普通/自定义角色；AUDITOR 只有 `audit` 模块，天然 403——旧实现用
#:   `scope.is_global` 把 auditor 一并放行了，与「平台模块不按 workspace 授权、
#:   AUDITOR 仅 audit」冲突。
#: * **业务投影半边** = 冻结 execution 数据另验 `runtime_monitor.read` ∩ active 成员，
#:   在 `_visible_executions` 里逐 workspace 过滤（见该函数 docstring）。
BUS_PLATFORM_MODULES: dict[str, str] = {"overview": "bus", "node": "node"}
BUSINESS_PROJECTION = ("runtime_monitor", "read")
#: 旧名保留（历史导入点），值已不再是判定依据。
BUS_PERM = ("runtime", "execution.read")

#: 契约 §9.14：历史监控时代的查询参数，提交即 `400 common.bad_param`
HISTORY_PARAMS = ("from", "to", "resolution", "window_s", "points_limit")


# --------------------------------------------------------------------------- #
# 参数解析
# --------------------------------------------------------------------------- #
def _arg(handler, name: str) -> str | None:
    value = handler.get_query_argument(name, None)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _sum_or_none(values: Iterable[float | int | None]) -> float | int | None:
    """求和；一个可证值都没有 → `null`（未知≠0，不把空集当 0）。"""
    total: float | int | None = None
    for value in values:
        if value is None:
            continue
        total = value if total is None else total + value
    return total


def _max_or_none(values: Iterable[float | int | None]) -> float | int | None:
    best: float | int | None = None
    for value in values:
        if value is None:
            continue
        best = value if best is None else max(best, value)
    return best


def _worst_quality(values: Sequence[str | None]) -> str:
    return bus_snapshot.worst_quality(values)


def _first_reason(values: Sequence[str | None]) -> str | None:
    """最新一条非空原因（样本已按旧→新排列，倒序取第一个）。"""
    for value in reversed(values):
        if value:
            return value
    return None


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _fmt(value)
    return str(value)


_iso_utc = _text


def _reject_history_params(handler) -> None:
    """历史查询参数一律拒绝（契约 §9.14 / 可观测性 §5.4）。"""
    for name in HISTORY_PARAMS:
        if _arg(handler, name) is not None:
            raise bad_param(
                name,
                "总线只提供有界实时快照，不支持按历史区间查询，"
                "请去掉这个查询条件后重试",
            )


def _positive_int(raw: str, name: str) -> int:
    """把查询参数解析成 ≥1 的整数；非数字/布偶值/低于下限一律 `400 common.bad_param`。"""
    value = _int_or_none(raw)
    if value is None or value < 1:
        raise bad_param(name, "必须是从 1 开始的整数")
    return value


def _too_large(name: str) -> ApiError:
    """单页条数超上限：**拒绝而不是夹取**（契约 §9.14「超过 200 返回 400 bus.invalid_limit」）。"""
    return ApiError(
        "bus.invalid_limit",
        f"{name} 必须是 1—{LIMIT_MAX} 之间的整数",
        data={"param": name, "min": 1, "max": LIMIT_MAX},
    )


def _limit(handler) -> tuple[int, int]:
    """解析分页入参，返回 `(limit, page)`。

    契约 §9.14 的总线分页参数是 `limit`（默认 50、1—200）＋不透明 `cursor`：
    非数字或低于下限 → `400 common.bad_param`；超过 200 → `400 bus.invalid_limit`，
    **不夹取**（与 §4.3 的通用 `page/size` 夹取口径不同，总线走游标合同）。

    `size`/`page` 只作旧客户端兼容：给了 `limit` 就以 `limit` 为准；只给 `size`
    时语义等同 `limit`（超 200 同样拒绝）。`page` 只在没有 cursor 时用于兼容
    「按页号取第 N 段」，有 cursor 时位置完全由 cursor 决定。
    """
    limit_raw = _arg(handler, "limit")
    size_raw = _arg(handler, "size")
    page_raw = _arg(handler, "page")

    if limit_raw is not None:
        limit = _positive_int(limit_raw, "limit")
        if limit > LIMIT_MAX:
            raise _too_large("limit")
    elif size_raw is not None:
        limit = _positive_int(size_raw, "size")
        if limit > LIMIT_MAX:
            raise _too_large("size")
    else:
        limit = LIMIT_DEFAULT

    page = 1 if page_raw is None else _positive_int(page_raw, "page")
    return limit, page


def _series_limit(handler) -> int:
    """每请求序列上限：默认 100、范围 1—200，超范围 `400 bus.invalid_limit`。"""
    raw = _arg(handler, "series_limit")
    if raw is None:
        return SERIES_LIMIT_DEFAULT
    value = _int_or_none(raw)
    if value is None or value < 1 or value > SERIES_LIMIT_MAX:
        raise ApiError(
            "bus.invalid_limit",
            f"series_limit 必须是 1—{SERIES_LIMIT_MAX} 之间的整数",
            data={"param": "series_limit", "min": 1, "max": SERIES_LIMIT_MAX},
        )
    return value


def _budget_exceeded(message: str) -> ApiError:
    """超查询预算：安全详情**只**给 `retry_after_s`（不回显序列数/规模，也不给历史分辨率建议）。"""
    return ApiError(
        "bus.query_budget_exceeded",
        message,
        data={"retry_after_s": RETRY_AFTER_S},
    )


def _snapshot_stale() -> ApiError:
    """快照淘汰或授权/过滤变化：让客户端重新取快照，不复用旧范围。"""
    return ApiError(
        "bus.snapshot_stale",
        "分页游标绑定的快照已淘汰或授权范围已变化，请重新查询",
        data={"retry_after_s": RETRY_AFTER_S},
    )


# --------------------------------------------------------------------------- #
# 授权：先筛可见 execution，再统计
# --------------------------------------------------------------------------- #
def assert_bus_read(user: dict[str, Any] | None, platform_module: str = "bus") -> None:
    """平台半边授权：总线总览/节点钻取的安全平台摘要只读（契约 §9.14 / §9.9.1）。

    平台模块（`bus` / `node`）的模块布尔只回答「能不能进这个模块」；业务 execution
    字段另由 `_visible_executions` 按 `runtime_monitor.read` ∩ active 成员过滤，不能
    用平台模块做旁路。缺权限统一 403 `auth.forbidden`，data 只给 `{module_id}`——平台
    模块不按 workspace 授权，故不带 action/workspace_id（§2.2 允许模块门 action 缺席）。
    """
    if perm.can_platform(user, platform_module):
        return
    # 契约 :1493：面向用户的文案用中文标签，动作 ID 只进日志。
    raise ApiError(
        "auth.forbidden",
        f"当前账号没有「{perm.module_label(platform_module)}」的读权限",
        data={"module_id": platform_module},
    )


async def _visible_executions(
    db, user: dict[str, Any], workspace_id: str | None
) -> dict[str, dict[str, Any]]:
    """返回 `{execution_id: row}`——「当前可见的冻结 execution 集合」。

    先授权再统计：`workspace_id` 明确给出且不可见时按契约回 404
    `workspace.not_found`（不泄露该空间是否存在）。业务投影另验冻结空间的
    `runtime_monitor.read` ∩ active 成员（契约 §9.14）；SUPER 恒可见，AUDITOR 无
    `runtime_monitor` 动作故恒空。只保留「对该 execution 所在空间有 read 动作」的行。
    """
    member_ids = await scope.member_workspace_ids(db, user)
    sql = (
        "SELECT id, workspace_id, status, bus_state, bus_placement, bus_manifest, "
        "broker_node_id, home_node FROM dfc_execution"
    )
    if workspace_id:
        await scope.visible_workspace_row(db, user, workspace_id)
        rows = await scope.rows(db, sql + " WHERE workspace_id = %s", (workspace_id,))
    elif member_ids is None:
        rows = await scope.rows(db, sql)
    else:
        if not member_ids:
            return {}
        rows = await scope.rows(db, sql + " WHERE workspace_id = ANY(%s)", (sorted(member_ids),))
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        if perm.can_space(
            user, row["workspace_id"], BUSINESS_PROJECTION[0], BUSINESS_PROJECTION[1]
        ):
            out[row["id"]] = row
    return out


def _scope_label(user: dict[str, Any], workspace_id: str | None) -> str:
    if workspace_id:
        return "workspace"
    return "platform" if scope.is_global(user.get("role")) else "workspace"


def _scope_fingerprint(
    kind: str,
    user: dict[str, Any],
    workspace_id: str | None,
    execution_ids: Sequence[str],
    node_id: str | None = None,
) -> str:
    """cursor 绑定的「授权 scope + 过滤」指纹（变化即 409，不复用旧快照）。"""
    return bus_snapshot.fingerprint(
        kind,
        _scope_label(user, workspace_id),
        workspace_id or "",
        node_id or "",
        *execution_ids,
    )


# --------------------------------------------------------------------------- #
# 快照：建/取，并把内存样本折成对外 DTO
# --------------------------------------------------------------------------- #
def _load_snapshot(
    handler,
    *,
    execution_ids: Sequence[str],
    fingerprint: str,
    at: datetime | None = None,
) -> tuple[bus_snapshot.Snapshot, int | None]:
    """取本次请求的快照：带 cursor 就按 cursor 取回旧快照，否则新建。

    返回 `(snapshot, offset)`；`offset is None` ⇒ 没有 cursor，按 `page` 折算起点。
    """
    cursor = _arg(handler, "cursor")
    if cursor is not None:
        try:
            snapshot_id, offset = bus_snapshot.decode_cursor(cursor)
        except ValueError:
            raise bad_param("cursor", "不是合法的分页游标") from None
        snapshot = bus_snapshot.load(snapshot_id, at=at)
        if snapshot is None or snapshot.scope_fingerprint != fingerprint:
            # 快照淘汰或授权/过滤变化：不复用旧快照，也不用旧快照的集合
            raise _snapshot_stale()
        return snapshot, offset
    return bus_snapshot.build(execution_ids, scope_fingerprint=fingerprint, at=at), None


def _blocked_edges(legs: Mapping[str, Mapping[str, Any]]) -> int | None:
    """短窗内质量被标成 `blocked` 的腿数（有界快照里不暴露 edge_id）。"""
    if not legs:
        return None
    return sum(1 for leg in legs.values() if leg.get("quality") == "blocked")


def _totals(legs: Sequence[Mapping[str, Mapping[str, Any]]]) -> dict[str, Any]:
    """按腿汇总；缺值的腿不参与求和，一条可证值都没有 → `null`。"""
    produce = _sum_or_none(
        leg["bytes_per_sec"] for per_execution in legs for leg in _each(per_execution, PRODUCER_LEG)
    )
    consume = _sum_or_none(
        leg["bytes_per_sec"] for per_execution in legs for leg in _each(per_execution, CONSUMER_LEG)
    )
    # 积压只数 consumer 腿（pending 是 broker 对消费者的未投递量）
    num_pending = _sum_or_none(
        leg["num_pending"] for per_execution in legs for leg in _each(per_execution, CONSUMER_LEG)
    )
    num_ack_pending = _sum_or_none(
        leg["num_ack_pending"] for per_execution in legs for leg in _each(per_execution, CONSUMER_LEG)
    )
    oldest = _max_or_none(
        leg["oldest_unacked_age_s"]
        for per_execution in legs
        for leg in _each(per_execution, CONSUMER_LEG)
    )
    blocked: int | None = None
    for per_execution in legs:
        count = _blocked_edges(per_execution)
        if count is None:
            continue
        blocked = count if blocked is None else blocked + count
    return {
        "logical_blocks": None,
        "logical_bytes": None,
        "produce_bytes_per_s": produce,
        "consume_bytes_per_s": consume,
        "num_pending": num_pending,
        "num_ack_pending": num_ack_pending,
        "oldest_unacked_age_s": oldest,
        "blocked_edges": blocked,
    }


def _each(legs: Mapping[str, Mapping[str, Any]], leg: str) -> list[Mapping[str, Any]]:
    value = legs.get(leg)
    return [value] if value else []


def _empty_totals() -> dict[str, Any]:
    """完全没有观测时的合计：全部 `null`（未知≠0）。"""
    return {
        "logical_blocks": None,
        "logical_bytes": None,
        "produce_bytes_per_s": None,
        "consume_bytes_per_s": None,
        "num_pending": None,
        "num_ack_pending": None,
        "oldest_unacked_age_s": None,
        "blocked_edges": None,
    }


async def _logical_totals(db, execution_ids: Sequence[str]) -> tuple[int | None, int | None]:
    """权威账投影：只数已提交 DATA 块（重放不累加，与 `dfc_exec_chunk` 唯一键一致）。"""
    if not execution_ids:
        return None, None
    row = await scope.row(
        db,
        "SELECT count(*) AS blocks, sum(bytes) AS payload FROM dfc_exec_chunk "
        "WHERE execution_id = ANY(%s) AND kind = 'DATA' AND status = 'committed'",
        (list(execution_ids),),
    )
    row = row or {}
    blocks = _int_or_none(row.get("blocks"))
    payload = _int_or_none(row.get("payload"))
    if blocks == 0:
        # 没有任何已提交 DATA 块是可证事实（投影真实为空），字节数随之确定为 0
        payload = 0
    return blocks, payload


def _page(
    items: Sequence[Any], *, limit: int, offset: int | None, page: int = 1
) -> tuple[list[Any], int, str | None]:
    """按游标位置切页并算 `has_more`；只有快照还在缓存里才下发 `next_cursor`。

    `offset` 是 cursor 里的绝对位置（首选）；没有 cursor 时按旧客户端的 `page`
    折算成同一位置，两条路径切出来的窗口完全一致。
    """
    total = len(items)
    start = offset if offset is not None else (page - 1) * limit
    window = list(items[start:start + limit])
    has_more = start + len(window) < total
    return window, total, (start + len(window)) if has_more else None


# --------------------------------------------------------------------------- #
# 对外入口 1：GET /bus/overview
# --------------------------------------------------------------------------- #
async def overview(db, user: dict[str, Any], handler) -> dict[str, Any]:
    """全局总线总览。先授权可见 execution 集合，再统计、再分页。"""
    # 每请求冻结一次设置修订：采样节拍/陈旧阈值随本轮生效，不在同一快照内变两次。
    await bus_snapshot.refresh(db)
    assert_bus_read(user, BUS_PLATFORM_MODULES["overview"])
    _reject_history_params(handler)
    limit, page = _limit(handler)
    series_limit = _series_limit(handler)
    workspace_id = _arg(handler, "workspace_id")
    visible = await _visible_executions(db, user, workspace_id)
    execution_ids = sorted(visible)
    fingerprint = _scope_fingerprint("overview", user, workspace_id, execution_ids)

    snapshot, offset = _load_snapshot(
        handler, execution_ids=execution_ids, fingerprint=fingerprint
    )
    if snapshot.series > series_limit:
        raise _budget_exceeded("序列数超出本次查询预算，请缩小范围后重试")

    items: list[dict[str, Any]] = []
    leg_maps: list[Mapping[str, Mapping[str, Any]]] = []
    stale_legs = 0
    observed_legs = 0
    for execution_id in snapshot.executions:
        legs = snapshot.legs.get(execution_id, {})
        leg_maps.append(legs)
        observed_legs += len(legs)
        stale_legs += sum(1 for leg in legs.values() if leg.get("quality") == "stale")
        row = visible.get(execution_id) or {}
        items.append(
            {
                "execution_id": execution_id,
                "workspace_id": row.get("workspace_id"),
                "bus_placement": row.get("bus_placement"),
                "quality": _worst_quality([leg.get("quality") for leg in legs.values()]),
                "producer_broker": legs.get(PRODUCER_LEG),
                "broker_consumer": legs.get(CONSUMER_LEG),
                "blocked_edges": _blocked_edges(legs),
            }
        )

    totals = _empty_totals() if not items else _totals(leg_maps)
    blocks, payload = await _logical_totals(db, snapshot.executions)
    totals["logical_blocks"] = blocks
    totals["logical_bytes"] = payload

    page_items, total, next_offset = _page(items, limit=limit, offset=offset, page=page)
    next_cursor = None
    if next_offset is not None and snapshot.retained:
        next_cursor = bus_snapshot.encode_cursor(snapshot.snapshot_id, next_offset)

    return {
        "scope": _scope_label(user, workspace_id),
        "snapshot_id": snapshot.snapshot_id,
        "sampled_at": _iso_utc(snapshot.sampled_at),
        "quality": snapshot.quality,
        "quality_reason": snapshot.quality_reason,
        "coverage": {
            "expected_legs": len(snapshot.executions) * 2,
            "observed_legs": observed_legs,
            "stale_legs": stale_legs,
        },
        "totals": totals,
        "items": page_items,
        "total": total,
        "limit": limit,
        "next_cursor": next_cursor,
        "has_more": bool(next_offset is not None),
    }


# --------------------------------------------------------------------------- #
# 对外入口 2：GET /nodes/{id}/bus
# --------------------------------------------------------------------------- #
async def _associated_executions(db, node_id: str) -> set[str]:
    """该节点在总线上的关联执行：预留（权威关联）+ execution 上的 broker/home 归属。"""
    ids: set[str] = set()
    for row in await scope.rows(
        db,
        "SELECT DISTINCT execution_id FROM dfc_stage_node_reservation "
        "WHERE node_id = %s AND state = 'active'",
        (node_id,),
    ):
        ids.add(row["execution_id"])
    for row in await scope.rows(
        db,
        "SELECT id FROM dfc_execution WHERE broker_node_id = %s OR home_node = %s",
        (node_id, node_id),
    ):
        ids.add(row["id"])
    return ids


async def _running_tasks(
    db,
    node_id: str,
    execution_ids: Sequence[str],
    *,
    offset: int = 0,
    limit: int = RUNNING_TASK_LIMIT,
) -> list[dict[str, Any]]:
    """节点上正在跑的任务（预留 join exec_step），按 `(execution_id, step_id)` 稳定排序分页。

    契约 :1922：`running_tasks` 最多 200/页、**沿同一个 cursor 前进**，所以这里接受
    items 那一页的 `offset`/`limit`，在 SQL 里直接切，避免「每页都从第一条开始」。
    """
    if not execution_ids:
        return []
    page_size = max(1, min(int(limit), RUNNING_TASK_LIMIT))
    page_offset = max(0, int(offset))
    rows = await scope.rows(
        db,
        "SELECT s.execution_id, s.step_id, s.status, s.epoch, s.lease_expire, "
        "r.node_id, r.id AS reservation_id, r.placement_revision "
        "FROM dfc_stage_node_reservation r "
        "JOIN dfc_exec_step s ON s.execution_id = r.execution_id AND s.reservation_id = r.id "
        "WHERE r.node_id = %s AND r.state = 'active' AND s.execution_id = ANY(%s) "
        "ORDER BY s.execution_id ASC, s.step_id ASC LIMIT %s OFFSET %s",
        (node_id, list(execution_ids), page_size, page_offset),
    )
    return [
        {
            "execution_id": row["execution_id"],
            "step_id": row["step_id"],
            "task_id": row.get("reservation_id"),
            "epoch": _int_or_none(row.get("epoch")),
            "node_id": row.get("node_id"),
            "state": row.get("status"),
            "last_heartbeat_at": _iso_utc(row.get("lease_expire")),
        }
        for row in rows
    ]


def _node_roles(placements: Mapping[str, Mapping[str, Any]], node_id: str) -> list[str]:
    """这台机器在哪些腿上出现：compute 侧（producer/consumer 端点）、broker 侧。

    端点只在快照的 `placements` 里比对，**不对外暴露**任何目标地址。
    """
    roles: list[str] = []
    for placement in placements.values():
        if placement.get("producer_node_id") == node_id or placement.get("consumer_node_id") == node_id:
            if "compute_producer" not in roles:
                roles.append("compute_producer")
        if placement.get("broker_id") == node_id and "broker" not in roles:
            roles.append("broker")
        if placement.get("consumer_node_id") == node_id and "consumer" not in roles:
            roles.append("consumer")
    order = {"compute_producer": 0, "broker": 1, "consumer": 2}
    return sorted(roles, key=lambda role: order.get(role, 9))


async def node_bus(db, user: dict[str, Any], handler, node_id: str) -> dict[str, Any]:
    """节点钻取：只取该节点关联的、当前账号可见的 execution。"""
    from dfc.services.node import node as node_service

    # 每请求冻结一次设置修订（与 overview 同口径）。
    await bus_snapshot.refresh(db)
    assert_bus_read(user, BUS_PLATFORM_MODULES["node"])
    _reject_history_params(handler)
    limit, page = _limit(handler)
    series_limit = _series_limit(handler)
    # 不可见/不存在都按契约回 404 node.not_found
    await node_service.load_node(db, node_id)
    workspace_id = _arg(handler, "workspace_id")
    visible = await _visible_executions(db, user, workspace_id)
    associated = await _associated_executions(db, node_id)
    visible_ids = sorted(set(visible) & associated)
    fingerprint = _scope_fingerprint("node", user, workspace_id, visible_ids, node_id=node_id)

    snapshot, offset = _load_snapshot(
        handler, execution_ids=visible_ids, fingerprint=fingerprint
    )
    if snapshot.series > series_limit:
        raise _budget_exceeded("序列数超出本次查询预算，请缩小范围后重试")

    items: list[dict[str, Any]] = []
    quality_values: list[str | None] = []
    reason_values: list[str | None] = []
    for execution_id in snapshot.executions:
        legs = snapshot.legs.get(execution_id, {})
        placements = snapshot.placements.get(execution_id, {})
        row = visible.get(execution_id) or {}
        quality = _worst_quality([leg.get("quality") for leg in legs.values()])
        quality_values.append(quality)
        reason_values.extend(leg.get("quality_reason") for leg in legs.values())
        sampled = [leg.get("observed_at") for leg in legs.values() if leg.get("observed_at")]
        items.append(
            {
                "execution_id": execution_id,
                "bus_placement": row.get("bus_placement"),
                "roles": _node_roles(placements, node_id),
                "sampled_at": max(sampled) if sampled else None,
                "quality": quality,
                "producer_broker": legs.get(PRODUCER_LEG),
                "broker_consumer": legs.get(CONSUMER_LEG),
            }
        )

    page_items, total, next_offset = _page(items, limit=limit, offset=offset, page=page)
    next_cursor = None
    if next_offset is not None and snapshot.retained:
        next_cursor = bus_snapshot.encode_cursor(snapshot.snapshot_id, next_offset)

    # 契约 :1922：`running_tasks` 最多 200/页且沿同一个 cursor 前进（同一段用同一起点，
    # 不能在服务端每段都从第一条开始取，否则翻页会重复）。
    start = offset if offset is not None else (page - 1) * limit
    running_page = await _running_tasks(
        db, node_id, snapshot.executions, offset=start, limit=limit
    )

    return {
        "node_id": node_id,
        "snapshot_id": snapshot.snapshot_id,
        "quality": _worst_quality(quality_values) if quality_values else "unknown",
        "quality_reason": _first_reason(reason_values) or (None if items else "no_samples"),
        "items": page_items,
        "total": total,
        "limit": limit,
        "next_cursor": next_cursor,
        "has_more": bool(next_offset is not None),
        "running_tasks": running_page,
    }
