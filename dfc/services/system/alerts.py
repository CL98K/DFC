"""告警服务：`GET /alerts`、`GET /alerts/{id}`、`POST /alerts/{id}/ack`（契约 §9.15）。

**对外只有一套 REST 形状**：列表恒为分页对象
`{items,total,page,size,counts,scope_revision}`，单条与 ack 里的 `alert` 都是
§9.15 统一 DTO（`shape_detail`）。列表先按授权集合过滤再统计 `counts`——数字本身
就是一次越权泄露，不能先数全平台再删未授权行。

**库里存机器值，展示值单独给。** `dfc_alert.level` 落 `critical|warning|info`，
`status` 落 `open|acked`；出口的 `severity` / `status` 是英文机器枚举，中文只在兼容
字段 `level` / `status_label` 里。翻译只在这里做一次，别处不要再各写一份映射表。
历史库里的 `level` 还有中文 `严重/警告/提示`（`ck_alert_level_code` 放行旧值），
出口一律经 `severity_bucket` 归一，`items[].severity` 与 `counts` 共用一个映射。

**ack 是幂等的**：同一条告警被点第二次仍然 200，但既不改 `ts`、也不改第一次的
`acked_at` / `acked_by`，更不重复记审计——`ts` 是告警**发生**的时间，任何一次 ack
都不该动它。写权另有归属校验：平台告警只 super（审计员只读），业务告警要
「E-W ∩ 成员」的写权限。

**`status` 与 `condition_state` 正交**（契约 §9.15，迁移 0035 的 D-094）：`status` 是
**人**的动作（`open|acknowledged`），`condition_state` 是**事实**是否仍在持续
（`active|resolved`）。确认一条告警不代表故障已恢复，所以 ack 一律不碰
`condition_state`；恢复只能由产生方显式写 `resolved_at` + `resolution_reason`
（`data_resumed` / `monitoring_ended`）。存量行没有该列时按 `active` 处理。

**`resource_kind` 与 `resource_type` 并存**（D-099）：库里那列叫 `resource_kind`
（如 `flow_source`），对外旧字段 `resource_type` 是它的**映射**（如 `execution`）。
两者同时给出，前端可以先切到 `resource_kind`，旧键等所有消费方改完再删。
"""

from __future__ import annotations

import json
import re
import signal
from datetime import datetime, timedelta
from typing import Any

from dfc.common.errors import ApiError, bad_param
from dfc.common import ids, timeutil
from dfc.common.paging import paged
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.workspace import scope as workspace

#: 库内机器值 → 页面中文
LEVEL_LABELS = {"critical": "严重", "warning": "警告", "info": "提示"}
#: 页面中文 → 库内机器值（查询过滤用）
LEVEL_VALUES = {label: key for key, label in LEVEL_LABELS.items()}

#: 告警状态机器值 → 页面中文。语义是「确认」，不是「解决」：契约 §9.15 里 ack 只表示有人
#: 接手看过，故障本身可能还在（`condition_state` 才是事实是否持续）。前端 `Alerts.vue` 的
#: 两列就叫「确认状态 / 故障状态」，所以这里的词也必须是确认口径（D-156）。
STATUS_LABELS = {"open": "待确认", "acked": "已确认"}

#: 库内/查询里的历史中文值（迁移 0022 之前的人工数据、旧前端与脚本仍在传）→ 机器值。
#: 只作为**入口别名**：出口一律经 `STATUS_LABELS`，别处不要再各写一份。
STATUS_ALIASES = {"未处理": "open", "已处理": "acked"}

#: 页面中文 → 库内机器值（查询过滤用）。含历史别名，`?status=未处理` 仍等价于 `open`。
STATUS_VALUES = {
    **{label: key for key, label in STATUS_LABELS.items()},
    **{label: key for label, key in STATUS_ALIASES.items()},
}

#: 确认成功后的固定回执文案（契约 §9.8 原文，不要改字）
ACKED_MESSAGE = "告警已确认处理"

_ACKED = "acked"

#: 「已确认」在库里的所有可能取值：新数据写机器值 `acked`，存量行是中文 `已处理`。
#: 迁移 0022 之前人工造的数据没有统一词表，按集合比对才不会漏。
ACKED_VALUES = (_ACKED, "已处理")

_COLUMNS = "id, level, type, title, target, ts, status, acked_at, acked_by"


def level_label(value: Any) -> str:
    """`critical` → `严重`；已经是中文（人工造的数据）就原样返回。"""
    text = str(value or "").strip()
    return LEVEL_LABELS.get(text.lower(), text)


def status_label(value: Any) -> str:
    """`open` → `待确认`、`acked` → `已确认`；存量中文值经别名归到同一套词。"""
    text = str(value or "").strip()
    text = STATUS_ALIASES.get(text, text)
    return STATUS_LABELS.get(text.lower(), text)


def _ts_text(value: Any) -> str:
    """`dfc_alert.ts` 在库里有两种类型，出口统一成控制面时间字符串。

    迁移 0022 把它从 TEXT 改成了 TIMESTAMPTZ（§A.1.9 要求参与 DB clock 比较的
    列必须是时间类型，保留期清理正是按它比较），于是驱动交回来的是 `datetime`，
    直接塞进 JSON 会 `TypeError: Object of type datetime is not JSON serializable`。
    存量行（迁移前写入的字符串）仍可能是 `str`，原样返回即可——两条路径都已经是
    `YYYY-MM-DD HH:MM:SS`（`timeutil.fmt` 的格式），对客户端的形状完全一致。
    """
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value or "")


def _level_value(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    return LEVEL_VALUES.get(text, text.lower())


def _status_value(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    return STATUS_VALUES.get(text, text.lower())


def shape(row: dict[str, Any]) -> dict[str, Any]:
    """一条告警对外的样子（契约字段一个不多一个不少）。"""
    return {
        "id": row.get("id") or "",
        "level": level_label(row.get("level")),
        "type": row.get("type") or "",
        "title": row.get("title") or "",
        "target": row.get("target") or "",
        "ts": _ts_text(row.get("ts")),
        "status": status_label(row.get("status")),
    }


async def pending(db, *, limit: int = 5) -> list[dict[str, Any]]:
    """待确认的告警，按时间倒序取前 `limit` 条（首页概览要「先看见事」）。

    与 `list_page(status="open")` 的差别只在条数上限与形状：这里是 §9.8 的 7 键
    内部形状，首页概览与 WS 快照用它（对外 REST 只发 §9.15 DTO）。
    """
    rows = await db.fetch_all(
        f"SELECT {_COLUMNS} FROM dfc_alert"
        " WHERE lower(status) <> ALL(%s)"
        " ORDER BY ts DESC NULLS LAST, id DESC LIMIT %s",
        (list(ACKED_VALUES), max(1, int(limit))),
    )
    return [shape(row) for row in rows]


async def snapshot(db, user: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """当前账号**可见**的告警，按 `ts` 倒序（WS 订阅的初始快照）。

    realtime 的 `alerts` topic 每轮都用它算当前快照（纯读、不记审计）。授权谓词与
    列表共用同一份 `_visible_where`：初始快照同样不能推送 platform 告警或别人空间的
    业务告警——契约 §9.15 要求 auth/subscribe 与每次 delta 都复用同一套谓词。
    """
    where, params = await _visible_where(
        db,
        user,
        scope_filter=None,
        workspace_id=None,
        execution_id=None,
        node_id=None,
    )
    cond = (" WHERE " + " AND ".join(where)) if where else ""
    rows = await db.fetch_all(
        f"SELECT {_COLUMNS} FROM dfc_alert"
        + cond
        + " ORDER BY ts DESC NULLS LAST, id DESC",
        tuple(params),
    )
    return [shape(row) for row in rows]


# ---------------------------------------------------------------------------
# 契约 §9.15：统一告警 DTO、按授权集合分页、带版本校验的确认
#
# 上半部分只剩 `shape()` 的 7 键**内部**形状：`pending()`（首页概览）与
# `snapshot()`（WS 初始快照）用它；对外的 REST 形状只有这一套更宽的 DTO：
#
# * `GET /alerts` → `list_page`（分页对象，先授权过滤再统计）
# * `GET /alerts/{id}`、`GET /ops/alerts` → `shape_detail`
# * `POST /alerts/{id}/ack` → `ack_in_transaction` / `ack_with_revision`
#
# 同一张表、同一份中文映射，不复制规则。
# ---------------------------------------------------------------------------

#: §9.15 DTO 需要的全部列（比 `_COLUMNS` 宽：归属、域、证据、revision 都要）
_DETAIL_COLUMNS = (
    "id, revision, scope, workspace_id, flow_id, execution_id, step_id, node_id,"
    " resource_kind, resource_id, component, role, epoch, level, type, title, target,"
    " ts, last_seen_at, status, acked_at, acked_by, trace_id, safe_message, evidence_json,"
    " condition_state, resolved_at, resolution_reason"
)

#: 契约 §9.15 的封闭取值
SEVERITIES = ("critical", "warning", "info")
STATE_DOMAINS = (
    "execution",
    "publication",
    "metrics",
    "node_operation",
    "node_health",
    # 平台健康（2026-12-03 裁决，`docs/design/接口契约.md:1944`）：
    # 依赖数据库 / 四控制服务 / 身份 / 备份链 / broker / 主机预算 / 采样通道。
    # 只由可信 monitor 生产，业务侧没有任何写入入口。
    "platform_health",
)

#: 事实状态（迁移 0035 的 D-094）：`status` 是人做了什么，`condition_state` 是故障还在不在
CONDITION_ACTIVE = "active"
CONDITION_RESOLVED = "resolved"
CONDITION_STATES = (CONDITION_ACTIVE, CONDITION_RESOLVED)

#: `source.no_data` 这条告警的固定身份：`type` 与 `resource_kind` 都由契约钉死，
#: 生产方（分区监测）只提供 `execution_id` + 稳定画布 source 节点 ID
SOURCE_NO_DATA_TYPE = "source.no_data"
FLOW_SOURCE_KIND = "flow_source"

#: 恢复原因（契约 §9.15）：只允许因「有新数据」或「监测正常结束」两个事实收口
RESOLUTION_DATA_RESUMED = "data_resumed"
RESOLUTION_MONITORING_ENDED = "monitoring_ended"
#: 自然节点失联（`node.offline`）只能被「当前可信、新鲜心跳」恢复
#: （`可观测性.md:178`、`接口契约.md:1900`）；ACK、维护成功、迟到旧心跳都不恢复。
RESOLUTION_HEARTBEAT_RECOVERED = "heartbeat_recovered"
#: 平台健康告警只能由「新鲜可信的正向证据」收口（`可观测性.md:182`）：
#: ACK、PID 复用、迟到旧证据、unknown 观测都不恢复。
RESOLUTION_CONDITION_RECOVERED = "condition_recovered"
RESOLUTION_REASONS = (
    RESOLUTION_DATA_RESUMED,
    RESOLUTION_MONITORING_ENDED,
    RESOLUTION_HEARTBEAT_RECOVERED,
    RESOLUTION_CONDITION_RECOVERED,
)
RESOLUTION_REASON_LABELS = {
    RESOLUTION_DATA_RESUMED: "数据恢复",
    RESOLUTION_MONITORING_ENDED: "监测结束",
    RESOLUTION_HEARTBEAT_RECOVERED: "心跳恢复",
    RESOLUTION_CONDITION_RECOVERED: "条件恢复",
}

#: 平台健康告警（`state_domain=platform_health`）的封闭取值，来源：
#: `docs/design/接口契约.md:1944-1962`、`docs/design/可观测性.md:166-190`。
#: 生产者只能从登记规则里选 (target_kind, rule_id, condition, observed_state) 的组合，
#: 不接受任意表达式/URL/在线 settings（规则登记见 `dfc/cli/monitor.py` 的
#: ``PLATFORM_RULES``）。
PLATFORM_HEALTH_DOMAIN = "platform_health"
PLATFORM_TYPE_PREFIX = "platform."
PLATFORM_TARGET_KINDS = (
    "dependency",
    "control_service",
    # 2026-12-04 扩展：节点组件（worker/report/nats）的异常与观测中断。
    # target_id 形如 ``node_component.<node_id>.<component>``，role 恒 NULL；
    # 生产迁移见 ``dfc/store/schema/delta.sql`` §12.2.1（存量库换约束）。
    "node_component",
    "identity",
    "backup_chain",
    "broker",
    "host_budget",
    "sampler",
)
PLATFORM_OBSERVED_STATES = (
    "unavailable",
    "not_ready",
    "abnormal_exit",
    "start_failed",
    "identity_invalid",
    "chain_invalid",
    "budget_exceeded",
    "sampling_failed",
    "unknown",
    "healthy",
)
#: `condition` 在一个持续段内固定；「观测缺失」用独立 rule_id，不换 condition 复用段。
PLATFORM_CONDITIONS = ("fault", "observation_unknown")
PLATFORM_CONDITION_FAULT = "fault"
PLATFORM_CONDITION_OBSERVATION_UNKNOWN = "observation_unknown"
PLATFORM_OBSERVED_HEALTHY = "healthy"
#: `control_service` 的 role 闭集（`可观测性.md:174`）；其他 target_kind 的 role 恒 null。
PLATFORM_CONTROL_ROLES = ("api", "sched", "resource", "node")
#: 平台健康告警的生产方组件（唯一可信写者）。
PLATFORM_HEALTH_COMPONENT = "dfc-monitor"
#: target_id / rule_id 的安全形状：不透明登记 ID，不许出现 DSN、路径、主机名、客户名。
_PLATFORM_TOKEN_RE = re.compile(r"^[a-z0-9][a-z0-9._:-]{0,199}$")
_PLATFORM_RULE_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}(\.[a-z0-9_]{1,64}){0,3}$")

#: 五类目标 → 它们已登记的 rule_id（`docs/design/可观测性.md:216-233` §6.3）。
#: broker 预算的三条规则已在 `dfc/services/monitor/write.py` 与
#: `dfc/store/schema/delta.sql` §12.5 登记（差异文档第 42 条）；但 monitor 侧还没有
#: 可信的 broker 事实源，所以**没有**评估接线：探测结论仍然可观测，登记值也不会被
#: 用来伪造容量告警。目标 ID 固定为 `broker.primary`。探测实现（含「缺失即
#: unknown」的闭集 reason_code）在 `dfc/services/system/alert_targets.py`。
PLATFORM_TARGET_PROBE_RULES = {
    "identity": ("identity_invalid", "identity_unobserved"),
    "backup_chain": ("backup_chain_invalid", "backup_chain_unobserved"),
    "broker": (
        "broker_budget_exceeded",
        "broker_budget_hard_exceeded",
        "broker_unobserved",
    ),
    "host_budget": (
        "host_budget_exceeded",
        "host_budget_hard_exceeded",
        "host_budget_unobserved",
        "service_log_capacity",
    ),
    "sampler": ("sampler_unobserved",),
}


def platform_target_probe(kind: str):
    """按 target_kind 取探测入口；未知 kind 抛 ``alert_targets.TargetProbeError``。

    只做登记与转发，避免本模块重新引入 psycopg/journal 依赖。
    """

    from dfc.services.system import alert_targets

    return alert_targets.probe_for(kind)


#: 进程能「自己退出」的信号：`nohup`/`kill -TERM` 之后 `poll()` 拿到的是负信号值。
EXPECTED_STOP_SIGNALS = (signal.SIGTERM,)


def clean_exit_code(code: int) -> bool:
    """这次退出是不是「可信退出」：0，或 `kill -TERM` 约定的负信号值。

    只回答退出方式，不回答是否预期——可信退出**不等于**预期停止
    （可观测性 §6.3），还要看 :func:`expected_stop_authorized`。
    """

    return code == 0 or code in {-sig for sig in EXPECTED_STOP_SIGNALS}


def expected_stop_authorized(code: int, window_id: str | None) -> bool:
    """这次退出能否算「预期停止」——`code` 只是必要条件，维护意图才是充分条件。

    设计口径（`docs/design/可观测性.md:229`）：控制服务的进程由可信 OS supervisor
    兜底，**只有与该目标/进程代次匹配、退出前已冻结且仍有效的维护意图**才证明预期
    停止；`exit 0`、收到 `SIGTERM`、走 shutdown 代码路径本身都不豁免。所以这里把
    两件事同时要求：退出方式是「可信退出」（0 或 SIGTERM 约定的负信号值），**并且**
    调用方已经冻结了命中的窗口 id。

    返回 False 就是非预期退出，按 `control_service_abnormal_exit` / `abnormal_exit`
    报 critical；返回值不改变任何已写入的观测，窗口撤销后下一次退出立即回到报警。
    """

    return clean_exit_code(code) and bool(window_id)


#: 无法识别的 `level` 归入的桶。`counts` 只有 `critical|warning|info` 三个键（§9.15），
#: 不能为历史写法另开中文键；兜底选 `warning` 而不是 `info`：不能把「不知道多严重」
#: 静默降级成「提示」让人漏看，也不能让它冒充 `critical` 抬高优先级。
SEVERITY_FALLBACK = "warning"

#: `dfc_alert.resource_kind` → 对外 `resource_type`
_RESOURCE_TYPE_BY_KIND = {
    "execution": "execution",
    "step": "execution",
    "node": "node",
    "publication": "publication",
    "release": "publication",
    "flow_release": "publication",
    "flow": "flow",
    "workspace": "workspace",
    "metrics": "metric_series",
    "metric": "metric_series",
    "series": "metric_series",
    # 平台健康（依赖/控制服务/身份/备份链/broker/主机预算/采样）：
    # 对外的 `resource_type` 就是 `platform_health`（契约 §9.15）
    "platform_health": "platform_health",
    # 节点运维（安装/升级/停机/卸载/排空/恢复）：`dfc_node_operation.kind` 的取值
    # （`deploy` 是 `install` 之前的旧名，保留映射只为读历史行）
    "node_operation": "node_operation",
    "deploy": "node_operation",
    "install": "node_operation",
    "upgrade": "node_operation",
    "stop": "node_operation",
    "uninstall": "node_operation",
    "drain": "node_operation",
    "resume": "node_operation",
    # `source.no_data` 的固定 kind（契约 §9.15）：分区没数据是执行侧的运行事实
    "flow_source": "execution",
}

#: `type` 前缀 → `state_domain`（`resource_kind` 缺失时的兜底判定）
_DOMAIN_BY_TYPE_PREFIX = (
    # 平台健康 `platform.<rule_id>`（`接口契约.md:1944`）：必须排在最前，
    # 否则 `platform.*` 会落到末尾的 metrics 兜底。
    ("platform.", "platform_health"),
    # 节点运维必须排在 `node` 之前，否则 `node_op_*` 会被 `node` 前缀吃成 execution
    ("node_op", "node_operation"),
    ("deploy", "node_operation"),
    ("install", "node_operation"),
    ("upgrade", "node_operation"),
    ("stop", "node_operation"),
    ("uninstall", "node_operation"),
    ("drain", "node_operation"),
    ("resume", "node_operation"),
    # `source.no_data`：分区无数据属于执行侧（`resource_kind` 缺失时的兜底）
    ("source", "execution"),
    ("exec", "execution"),
    ("step", "execution"),
    # 自然节点失联 `node.offline` 是**节点健康**事实，不是维护操作
    # （`可观测性.md:178`、`接口契约.md:1900`）：归 `node_health` 域、`operation_id=null`。
    # 必须排在裸前缀 `node` 之前，否则会被判成 execution 域、再把节点 id 当 execution_id。
    ("node.offline", "node_health"),
    ("node", "execution"),
    ("lease", "execution"),
    ("recover", "execution"),
    ("publish", "publication"),
    ("publication", "publication"),
    ("release", "publication"),
    ("gray", "publication"),
)

#: 只允许对外透出的 `evidence_json` 键：契约 §9.15 要求详情只给脱敏证据引用，
#: 库里若被塞进 SQL 文本、客户数据或凭据，这里也不会原样透出去
_EVIDENCE_KEYS = (
    "kind",
    "ref",
    "resource_type",
    "resource_id",
    "series_identity",
    "phase",
    "operation_id",
    "quality",
    "quality_reason",
    "evidence_revision",
    "recovery_state",
    "code",
    "safe_error_code",
    "step_id",
    "node_id",
    "execution_id",
    "flow_id",
    "edge_id",
    "broker_id",
    "placement_revision",
    "counter_epoch",
    # 节点运维状态（`running|succeeded|failed|...`），node_operation 域要透出它
    "state",
    # 平台健康告警的固定证据（`接口契约.md:1944`）：扁平标量，随 DTO 的
    # `platform_health` 对象一起透出；DSN / 路径 / 异常原文一律不在这里出现。
    "target_kind",
    "target_id",
    "rule_id",
    "rule_version",
    "condition",
    "observed_state",
    "monitoring_revision",
    "occurrence_count",
)

#: 确认时的最大说明长度（`note` 只做审计备注，不进告警正文）
NOTE_MAX_CHARS = 500


async def _fetch_one(handle: Any, sql: str, params: tuple = ()):
    """兼容 `Database` 与事务连接（`async with db.transaction() as conn`）。"""
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


def _evidence(row: dict[str, Any]) -> dict[str, Any]:
    """白名单过滤后的证据引用；只留标量，复杂结构一律丢弃。"""
    raw = row.get("evidence_json")
    if not isinstance(raw, dict):
        return {}
    safe: dict[str, Any] = {}
    for key in _EVIDENCE_KEYS:
        if key not in raw:
            continue
        value = raw[key]
        if isinstance(value, bool) or isinstance(value, (int, float)):
            safe[key] = value
        elif isinstance(value, str):
            safe[key] = value[:500]
    return safe


def _state_domain(row: dict[str, Any]) -> str:
    """判定告警属于哪个域；`resource_kind` 优先，缺失时按 `type` 前缀兜底。"""
    kind = str(row.get("resource_kind") or "").strip().lower()
    mapped = _RESOURCE_TYPE_BY_KIND.get(kind)
    if mapped in ("execution", "publication"):
        return mapped
    if mapped == "metric_series":
        return "metrics"
    if mapped == "node_operation":
        return "node_operation"
    if mapped == "platform_health":
        return PLATFORM_HEALTH_DOMAIN
    text = str(row.get("type") or "").strip().lower()
    for prefix, domain in _DOMAIN_BY_TYPE_PREFIX:
        if text.startswith(prefix):
            return domain
    return "metrics"


def _execution_ref(row: dict[str, Any]) -> str | None:
    """告警关联的执行实例 id。存量行把执行 id 写在 `target` 里（§9.8 历史形状）。"""
    explicit = row.get("execution_id")
    if explicit:
        return str(explicit)
    if _state_domain(row) == "execution":
        target = str(row.get("target") or "").strip()
        if target and not target.isdigit():
            return target
    return None


def _status_db_value(value: Any) -> str | None:
    """查询参数里的状态 → 库内值（`acknowledged` 与 `acked` 都收敛成 `acked`）。"""
    text = _status_value(value)
    if not text:
        return None
    return _ACKED if text in ("acked", "acknowledged") else text


def _status_machine(value: Any) -> str:
    return "acknowledged" if str(value or "").strip().lower() == _ACKED else "open"


def _condition_state(value: Any) -> str:
    """事实状态归一：存量行/缺列一律按 `active`（不能把「不知道」说成已恢复）。"""
    text = str(value or "").strip().lower()
    return CONDITION_RESOLVED if text == CONDITION_RESOLVED else CONDITION_ACTIVE


def _condition_state_value(value: Any) -> str | None:
    """`?condition_state=` 过滤值 → 库内值；不传或不认识返回 None（即不过滤）。"""
    text = str(value or "").strip().lower()
    return text if text in CONDITION_STATES else None


def _severity_value(value: Any) -> str | None:
    text = _level_value(value)
    if not text:
        return None
    return text


def severity_bucket(value: Any) -> str:
    """`level` 的任意历史写法 → 契约 §9.15 的机器枚举（唯一的等级归一入口）。

    中文 `严重/警告/提示`、英文 `critical/warning/info` 及大小写变体都收敛到三个码
    （中文靠 :data:`LEVEL_VALUES`，英文靠 `lower()`）；空值与无法识别的值归
    :data:`SEVERITY_FALLBACK`。`shape_detail` 的 `severity` 与两处列表的 `counts`
    都调这里，保证「items 里显示什么等级，counts 就计到哪个桶」。
    """
    text = _severity_value(value)
    return text if text in SEVERITIES else SEVERITY_FALLBACK


def severity_sql(column: str = "level") -> str:
    """与 :func:`severity_bucket` 等价的行级 SQL 归一表达式。

    过滤必须与计数同口径：`counts` 用 Python 侧 `severity_bucket`，`?severity=`
    过滤用这条 SQL；否则存量中文等级行会出现「counts 说 critical=2、过滤只回 1 条」。
    """
    safe = column.replace('"', "")
    return (
        "(CASE WHEN lower({c}) = 'critical' OR {c} = '严重' THEN 'critical'"
        " WHEN lower({c}) = 'info' OR {c} = '提示' THEN 'info'"
        " ELSE 'warning' END)"
    ).format(c=safe)


def _acked_at_text(value: Any) -> str | None:
    if value is None:
        return None
    return _ts_text(value) or None


def platform_health_type(rule_id: str) -> str:
    """`type = platform.<rule_id>`（`接口契约.md:1944`）。

    rule_id 是登记规则的名字（小写点分安全标识），不是任意表达式/URL；生产端只从
    `dfc/cli/monitor.py` 的登记表里取值，这里再兜一层形状校验。
    """

    text = str(rule_id or "").strip().lower()
    if not _PLATFORM_RULE_RE.match(text):
        raise ValueError("rule_id 只能是小写点分安全标识（如 dependency_unavailable）")
    return f"{PLATFORM_TYPE_PREFIX}{text}"


def normalize_platform_health(
    *,
    target_kind: Any,
    target_id: Any,
    rule_id: Any,
    rule_version: Any,
    condition: Any,
    observed_state: Any,
    monitoring_revision: Any,
    control_role: Any = None,
) -> dict[str, Any]:
    """校验并归一一条平台健康告警的固定字段（纯函数，生产端与测试共用）。

    只放行登记过的取值：target_kind / condition / observed_state 全部取自
    `接口契约.md:1944-1962` 的闭集；`control_service` 必须带四控制之一的 role，
    其他 target_kind 的 role 必须为空。任何一项不合法都直接拒绝生产 —— 宁可少一条
    告警，也不能落一行自造形状、进而在 `GET /alerts` 里变成看不懂的 DTO。
    """

    kind = str(target_kind or "").strip().lower()
    if kind not in PLATFORM_TARGET_KINDS:
        raise ValueError(f"target_kind 只能是 {'/'.join(PLATFORM_TARGET_KINDS)}")
    target = str(target_id or "").strip()
    if not _PLATFORM_TOKEN_RE.match(target):
        raise ValueError("target_id 只能是不透明登记 ID（小写字母/数字/._:-）")
    rule = str(rule_id or "").strip().lower()
    platform_health_type(rule)  # 只做形状校验，返回值由调用方拼进 `type`
    if isinstance(rule_version, bool) or not isinstance(rule_version, int) or rule_version < 1:
        raise ValueError("rule_version 必须是 >=1 的整数")
    cond = str(condition or "").strip().lower()
    if cond not in PLATFORM_CONDITIONS:
        raise ValueError("condition 只能是 fault / observation_unknown")
    state = str(observed_state or "").strip().lower()
    if state not in PLATFORM_OBSERVED_STATES:
        raise ValueError(
            f"observed_state 只能是 {'/'.join(PLATFORM_OBSERVED_STATES)}"
        )
    # 「观测缺失」不是一次故障观测：它的 observed_state 恒为 unknown，且用独立 rule_id
    # 承载（`可观测性.md:182` 末段），所以两者不能混写。`healthy` 除外：它是
    # 「观测恢复、收口活动段」的信号，不是对本次观测结果的描述；写者不能为了送
    # healthy 就把 condition 改成 fault，否则库函数按 condition 找不到活动段。
    if (
        cond == PLATFORM_CONDITION_OBSERVATION_UNKNOWN
        and state not in ("unknown", PLATFORM_OBSERVED_HEALTHY)
    ):
        raise ValueError(
            "condition=observation_unknown 时 observed_state 只能是 unknown 或 healthy"
        )
    if isinstance(monitoring_revision, bool) or not isinstance(monitoring_revision, int):
        raise ValueError("monitoring_revision 必须是整数")
    if monitoring_revision < 1:
        raise ValueError("monitoring_revision 必须 >= 1")
    role = None
    if kind == "control_service":
        role = str(control_role or "").strip().lower()
        if role not in PLATFORM_CONTROL_ROLES:
            raise ValueError(
                f"control_service 的 role 只能是 {'/'.join(PLATFORM_CONTROL_ROLES)}"
            )
    elif control_role not in (None, ""):
        raise ValueError("只有 target_kind=control_service 才允许 role")
    return {
        "target_kind": kind,
        "target_id": target,
        "rule_id": rule,
        "rule_version": int(rule_version),
        "condition": cond,
        "observed_state": state,
        "monitoring_revision": int(monitoring_revision),
        "role": role,
    }


def shape_detail(row: dict[str, Any], *, recovery_state: str | None = None) -> dict[str, Any]:
    """一条告警的 §9.15 统一 DTO。

    与 §9.8 的 7 键 `shape()` 并存：那几个键（含中文 `level` / `status`、
    `status_label`、`target`）作为兼容字段继续带在 DTO 尾部，页面不需要为两套
    形状写两次渲染。
    """
    domain = _state_domain(row)
    severity = severity_bucket(row.get("level"))
    evidence = _evidence(row)
    execution_id = _execution_ref(row)
    kind_text = str(row.get("resource_kind") or "").strip().lower()
    resource_type = _RESOURCE_TYPE_BY_KIND.get(kind_text)
    if resource_type is None:
        resource_type = {
            "execution": "execution",
            "publication": "publication",
            "metrics": "metric_series",
            "node_operation": "node_operation",
            "node_health": "node_health",
            "platform_health": "platform_health",
        }[domain]
    # D-099 双写：`resource_kind` 是库里那一列的原文（如 flow_source），`resource_type`
    # 是它的对外映射（如 execution）。旧行没有 kind 时用映射值兜底，两个键都始终存在。
    resource_kind = kind_text or resource_type
    condition_state = _condition_state(row.get("condition_state"))
    resource_id = row.get("resource_id") or execution_id or (row.get("target") or None)
    evidence_revision = evidence.get("evidence_revision")
    if not isinstance(evidence_revision, int) or isinstance(evidence_revision, bool):
        evidence_revision = int(row.get("revision") or 0)
    epoch = row.get("epoch")
    occurred_at = _ts_text(row.get("ts"))
    last_seen_at = _ts_text(row.get("last_seen_at")) or occurred_at
    quality = evidence.get("quality")
    if domain == "metrics" and not quality:
        # 指标域没证据时必须显式 unknown，不能默认「好」
        quality = "unknown"
    return {
        "id": row.get("id") or "",
        "revision": int(row.get("revision") or 0),
        "scope": str(row.get("scope") or "workspace").strip().lower() or "workspace",
        # 平台健康告警是**平台级**事实：不挂在任何业务空间/执行/运维操作上
        # （`接口契约.md:1946` 明确 workspace_id / execution_id / operation_id 均为 null）。
        "workspace_id": (
            None if domain == PLATFORM_HEALTH_DOMAIN else row.get("workspace_id") or None
        ),
        "flow_id": row.get("flow_id") or None,
        "execution_id": execution_id,
        "step_id": row.get("step_id") or evidence.get("step_id") or None,
        "node_id": row.get("node_id") or evidence.get("node_id") or None,
        "resource_kind": resource_kind,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "component": row.get("component") or "",
        # 契约 §9.15：platform_health 只有 control_service 目标带 role（四控制之一），
        # 其他目标该字段为 null；旧域的 `role` 仍保留空串兼容形状。
        "role": (
            (row.get("role") or None)
            if domain == PLATFORM_HEALTH_DOMAIN
            else (row.get("role") or "")
        ),
        "epoch": int(epoch) if epoch is not None else None,
        "type": row.get("type") or "",
        "severity": severity,
        "status": _status_machine(row.get("status")),
        # 契约 §9.15：`status`（人的动作）与 `condition_state`（事实是否持续）正交，
        # ack 不推断 resolved —— 只有产生方写 resolved_at/resolution_reason 才收口
        "condition_state": condition_state,
        "resolved_at": _ts_text(row.get("resolved_at")) or None,
        "resolution_reason": row.get("resolution_reason") or None,
        "state_domain": domain,
        "execution": (
            {"recovery_state": recovery_state or "unknown"} if execution_id else None
        ),
        "publication": (
            {"phase": str(evidence.get("phase") or "unknown")}
            if domain == "publication"
            else None
        ),
        "node_operation": (
            {"state": str(evidence.get("state") or "unknown")}
            if domain == "node_operation"
            else None
        ),
        # 自然失联只表达节点健康：`lost`（持续段进行中）或 `online`（已由新鲜心跳收口）。
        # 这条事件不是维护操作，`operation_id` 必须为 null（契约 :1900「不得伪造维护 ID」）。
        "node_health": (
            {
                "state": (
                    "online"
                    if condition_state == CONDITION_RESOLVED
                    else str(evidence.get("state") or "lost")
                )
            }
            if domain == "node_health"
            else None
        ),
        # 平台健康：固定六键（+ 契约要求的 evidence_revision 在 DTO 顶层）。
        # 全部来自库里扁平证据，GET 只投影、不探测、不补写。
        "platform_health": (
            {
                "target_kind": evidence.get("target_kind"),
                "target_id": evidence.get("target_id"),
                "rule_id": evidence.get("rule_id"),
                "rule_version": evidence.get("rule_version"),
                "condition": evidence.get("condition"),
                "observed_state": evidence.get("observed_state"),
                "monitoring_revision": evidence.get("monitoring_revision"),
            }
            if domain == PLATFORM_HEALTH_DOMAIN
            else None
        ),
        # node_operation 域必含 operation_id（契约 §9.15）：证据里没写就退回资源 id；
        # node_health 域不属维护操作，恒为 null。
        "operation_id": (
            None
            if domain in ("node_health", PLATFORM_HEALTH_DOMAIN)
            else evidence.get("operation_id")
            or (row.get("resource_id") if domain == "node_operation" else None)
        ),
        "series_identity": evidence.get("series_identity"),
        "quality": quality,
        "quality_reason": evidence.get("quality_reason"),
        "evidence_revision": evidence_revision,
        "title": row.get("title") or "",
        "occurred_at": occurred_at,
        "last_seen_at": last_seen_at,
        "ack": {
            "by": row.get("acked_by") or None,
            "at": _acked_at_text(row.get("acked_at")),
        },
        "trace_id": row.get("trace_id") or None,
        "safe_message": row.get("safe_message") or "",
        "evidence": evidence,
        # --- §9.8 兼容字段（与 `shape()` 同名同值） ---
        "level": level_label(row.get("level")),
        "status_label": status_label(row.get("status")),
        "target": row.get("target") or "",
    }


async def _recovery_states(db, execution_ids: list[str]) -> dict[str, str]:
    """批量取执行实例的 `recovery_state`（一次查询，不做 N+1）。"""
    ids = sorted({str(x) for x in execution_ids if x})
    if not ids:
        return {}
    rows = await db.fetch_all(
        "SELECT id, recovery_state FROM dfc_execution WHERE id = ANY(%s)", (ids,)
    )
    return {
        str(row["id"]): str(row.get("recovery_state") or "unknown") for row in rows
    }


async def shape_details(db, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把一批行转成 §9.15 DTO（共用一次 `recovery_state` 查询）。"""
    states = await _recovery_states(db, [_execution_ref(row) for row in rows])
    out = []
    for row in rows:
        ref = _execution_ref(row)
        out.append(shape_detail(row, recovery_state=states.get(ref) if ref else None))
    return out


async def _recovery_state_in(handle: Any, execution_id: str | None) -> str | None:
    if not execution_id:
        return None
    row = await _fetch_one(
        handle, "SELECT recovery_state FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    return str(row.get("recovery_state") or "unknown") if row else None


#: 告警读在契约里是**分两类**授权的（`docs/design/接口契约.md:1906`、`:1912`）：
#: 平台安全告警须 `alert` 模块；业务告警须「`runtime_monitor.read` ∩ 该告警所属空间成员」。
#: `AUDITOR` 出厂只有 `audit` 模块，不持有 `alert`，因此**不能**读平台安全告警；
#: 它同样不持有 `runtime_monitor`，业务告警也读不到（审计侧走 `/audits`）。
#: 两个模块各自独立授权，`required_perms` 一个方法只能挂一个，所以判权放在服务层（D-203）。
ALERT_PLATFORM_MODULE = "alert"
ALERT_BUSINESS_MODULE = "runtime_monitor"
ALERT_BUSINESS_ACTION = "read"

#: 两半都不满足时的拒绝文案（契约 §9.9.1 的 `auth.forbidden`），顺带说清缺哪两半。
ALERT_READ_DENIED = (
    "当前账号没有告警读权限：平台安全告警需要「告警中心」模块，"
    "业务告警需要「运行与恢复」的读权限且是该业务空间的成员"
)


def assert_alert_read(user: dict[str, Any] | None) -> None:
    """告警读的粗闸：平台 `alert` 模块 **或** 业务 `runtime_monitor.read` 模块。

    这里只做**模块级**的粗闸：一条告警属于平台还是某个空间，要到行上才知道，
    所以能看哪几条由 `_visible_where`（列表）与 `_assert_visible`（单条）继续按
    「平台级须 `alert` 模块 / 业务级须 `runtime_monitor` 模块 ∩ 空间成员」收窄，
    两处缺一不可。分层思路与 `dfc/services/system/bus.py::assert_bus_read` 一致
    （模块门 + 服务层收窄，别另造一套判定），但**连接词相反**：一条告警只属于
    一边，所以这里平台/业务是「或」；总线总览与节点钻取的平台模块（`bus`/`node`）
    是进入模块的前提，其上的 execution 明细再逐行按 `runtime_monitor.read` ∩
    active 成员收窄，所以那是「与」。

    契约 §9.15（`docs/design/接口契约.md:1906`、`:1912`）明确规定平台安全告警须
    `alert` 模块且 **AUDITOR 无此模块**，所以不能再像旧实现那样对全局角色
    （super/auditor）整体放行；`auditor` 读平台告警必须被拒。业务半边要求
    `runtime_monitor.read`（契约 §9.9.1 :1532-1534）：`perm.can` 对业务模块只判
    模块布尔，动作级收窄（`read`）仍在可见性过滤里。
    """
    if perm.can_platform(user, ALERT_PLATFORM_MODULE):
        return
    if perm.can(user, ALERT_BUSINESS_MODULE, ALERT_BUSINESS_ACTION, "read"):
        return
    # 403 安全详情按契约 §2.2（`:41`）只给模块门 ID，不再回旧 DTO 的
    # group_id/action_id/intent/required_any_of（那不属于目标 DTO）。
    raise ApiError(
        "auth.forbidden",
        ALERT_READ_DENIED,
        data={"module_id": ALERT_PLATFORM_MODULE, "action": ALERT_BUSINESS_ACTION},
    )


async def _assert_visible(db, user: dict[str, Any] | None, row: dict[str, Any]) -> None:
    """单条可见性：平台级须 `alert` 模块，业务级要求空间成员。

    不可见一律回 404 `alert.not_found`（与「不存在」同形），不泄露告警存在性。
    平台分支用 `perm.can_platform` 而不是 `is_global`：`AUDITOR` 没有 `alert`
    模块（契约 §9.15 `:1906`），不能凭全局角色看到平台安全告警。
    """
    role = (user or {}).get("role")
    scope_value = str(row.get("scope") or "workspace").strip().lower()
    if scope_value == "platform":
        if not perm.can_platform(user, ALERT_PLATFORM_MODULE):
            raise ApiError("alert.not_found", "告警不存在")
        return
    # 业务告警不能靠平台模块旁路（契约 §9.15）：即使持有 alert 模块，
    # 读业务告警仍须 runtime_monitor.read 模块 + 该空间 active 成员。
    if not perm.can(user, ALERT_BUSINESS_MODULE, ALERT_BUSINESS_ACTION, "read"):
        raise ApiError("alert.not_found", "告警不存在")
    if workspace.is_global(role):
        return
    members = await workspace.member_workspace_ids(db, user) or set()
    wid = row.get("workspace_id")
    if not wid or str(wid) not in members:
        raise ApiError("alert.not_found", "告警不存在")


async def _assert_ackable(db, user: dict[str, Any] | None, row: dict[str, Any]) -> None:
    """确认的写权限：平台级只 super，业务级要求成员且空间可用。"""
    role = (user or {}).get("role")
    scope_value = str(row.get("scope") or "workspace").strip().lower()
    if scope_value == "platform":
        if role != "super":
            raise ApiError(
                "auth.forbidden",
                "平台级告警只能由内置超级用户确认（审计员只读）",
            )
        return
    if role == "auditor":
        # 契约 §9.9.1：审计员只读，业务告警也不能确认（不能只靠 handler 挡）
        raise ApiError("auth.forbidden", "审计员只读，不能确认告警")
    if workspace.is_global(role):
        return
    wid = row.get("workspace_id")
    if not wid:
        raise ApiError("alert.not_found", "告警不存在")
    await workspace.assert_member(db, user, str(wid), write=True)


async def _visible_where(
    db,
    user: dict[str, Any] | None,
    *,
    scope_filter: str | None,
    workspace_id: str | None,
    execution_id: str | None,
    node_id: str | None,
) -> tuple[list[str], list[Any]]:
    """先授权、后统计：所有过滤条件都叠加在「当前账号可见集合」之上。"""
    role = (user or {}).get("role")
    # 两层授权在 SQL 里是**或**关系（一条告警只属一边），但每一边的闸门不同：
    #   * 平台告警：`alert` 模块（契约 §9.15；`可观测性.md:176` 明确「具 alert
    #     模块访问的账户仅安全只读摘要」）——不再要求全局角色，AUDITOR 因出厂
    #     只持 `audit` 模块而天然看不到；
    #   * 业务告警：`runtime_monitor.read` 模块 ∩ 该告警所属空间 active 成员，
    #     不能以平台模块提升业务可见范围。
    # 早先这里写成「全局角色 ∩ alert 模块」，会让持 alert 模块的普通账号在列表里
    # 看不到平台告警、详情却能读到（`_assert_visible` 只看模块），两处口径必须一致。
    platform_read = perm.can_platform(user, ALERT_PLATFORM_MODULE)
    business_read = perm.can(user, ALERT_BUSINESS_MODULE, ALERT_BUSINESS_ACTION, "read")
    where: list[str] = []
    params: list[Any] = []
    branches: list[str] = []
    if platform_read:
        branches.append("lower(scope) = 'platform'")
    if business_read:
        if workspace.is_global(role):
            branches.append("lower(scope) = 'workspace'")
        else:
            members = sorted(await workspace.member_workspace_ids(db, user) or set())
            if members:
                branches.append("(lower(scope) = 'workspace' AND workspace_id = ANY(%s))")
                params.append(members)
    if branches:
        where.append("(" + " OR ".join(branches) + ")")
    else:
        # 两个模块都没有：可见集合为空，但结构照常返回（粗闸已 403，这里兜底）
        where.append("1 = 0")
    if scope_filter:
        where.append("lower(scope) = %s")
        params.append(scope_filter)
    if workspace_id:
        # 明确指定空间：不可见直接 404（与 workspace 端点同形，不暴露存在性）
        await workspace.visible_workspace_row(db, user, workspace_id)
        where.append("workspace_id = %s")
        params.append(workspace_id)
    if execution_id:
        where.append("execution_id = %s")
        params.append(execution_id)
    if node_id:
        where.append("node_id = %s")
        params.append(node_id)
    return where, params


def _time_bound(value: Any, field: str) -> datetime:
    """时间范围参数的唯一入口：空值 400、格式错 400，合法值解析成带时区的 `datetime`。

    契约把这两个查询参数的格式定成 `YYYY-MM-DD HH:MM:SS`（不带偏移的墙钟串，
    `docs/design/接口契约.md:1852`，包含起止端点），而控制面展示的时间一律是
    Asia/Shanghai（`:404`），因此页面日期控件里选的墙钟就是上海时间：这里必须解析成
    Asia/Shanghai 的 aware `datetime` 再交给 SQL，不能让会话时区（`timezone=UTC`，
    见 `dfc/store/pg.py`）去解释它——否则同一个 `?from=` 串在告警页会比审计页早 8
    小时，用户照页面时间选窗口就查不到自己的告警。

    与 `dfc/services/auth/audit.py` 的 `_time_bound`、`dfc/services/system/ops.py` 的
    时间过滤同口径（都经 `timeutil.parse`）。`dfc_alert.ts` 自 0034 起、`dfc_audit.ts`
    自 0037 起都是 `timestamptz`；SQL 侧仍显式写 `::timestamptz`（对 aware 入参幂等），
    本函数只负责「格式非法就别进数据库」——否则 PG 抛的类型错误会变成 500，前端只能
    看到一个没有指向的错误。
    """
    text = str(value or "").strip()
    if not text:
        raise bad_param(field, "时间格式应为 YYYY-MM-DD HH:MM:SS")
    try:
        return timeutil.parse(text)
    except (TypeError, ValueError) as exc:
        raise bad_param(field, "时间格式应为 YYYY-MM-DD HH:MM:SS") from exc


async def list_page(
    db,
    *,
    user: dict[str, Any] | None,
    scope_filter: str | None = None,
    workspace_id: str | None = None,
    execution_id: str | None = None,
    node_id: str | None = None,
    status: str | None = None,
    severity: str | None = None,
    condition_state: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    page: int = 1,
    size: int = 20,
) -> dict[str, Any]:
    """§9.15 的分页列表：`{items,total,page,size,counts,scope_revision}`。

    `counts` 只在**同一授权集合**内统计，并且只受 scope/workspace/execution/node
    这组「归属」过滤影响，不受 status/severity/condition_state 影响——页面要靠它画
    tab 上的数字。其中 `active`/`resolved` 与 `open`/`acknowledged` 是两个正交维度
    （迁移 0035 的 D-094），同一条告警会被同时计入 `active` 与 `open`。

    `condition_state` 是**可选**筛选（契约 §9.15）：不传保持既有「全条件状态」结果，
    只认可 `active` / `resolved`，其它值忽略（与 `?status=` 的宽容口径一致，避免前端
    传错一个字段就把列表变空）。

    `date_from` / `date_to` 是页面的时间范围筛选（`YYYY-MM-DD HH:MM:SS`）：它属于
    「范围」而不是「状态」，因此**同时收窄 items、total 与 counts**——页面上的统计卡
    必须和趋势图、列表说的是同一段时间，否则三个数字互相矛盾。
    """
    # 动作级授权先判（契约 §8 的「或」），再按归属收窄可见集合（D-203）。
    assert_alert_read(user)
    where, params = await _visible_where(
        db,
        user,
        scope_filter=scope_filter,
        workspace_id=workspace_id,
        execution_id=execution_id,
        node_id=node_id,
    )
    if date_from:
        where.append("ts >= %s::timestamptz")
        params.append(_time_bound(date_from, "from"))
    if date_to:
        where.append("ts <= %s::timestamptz")
        params.append(_time_bound(date_to, "to"))
    frm = " FROM dfc_alert"
    base_cond = (" WHERE " + " AND ".join(where)) if where else ""

    counts = {
        "open": 0,
        "acknowledged": 0,
        "active": 0,
        "resolved": 0,
        "critical": 0,
        "warning": 0,
        "info": 0,
    }
    grouped = await db.fetch_all(
        "SELECT lower(status) AS st, lower(level) AS lv,"
        " lower(condition_state) AS cs, count(*) AS n"
        + frm
        + base_cond
        + " GROUP BY 1, 2, 3",
        tuple(params),
    )
    for row in grouped:
        number = int(row["n"] or 0)
        state = str(row["st"] or "").strip().lower()
        if state:
            counts[_status_machine(state)] += number
        # 事实状态独立计数：ack 过的告警仍然可能是 active（故障没恢复）
        counts[_condition_state(row.get("cs"))] += number
        # 历史行可能是中文等级，归一到机器枚举后计数，不能只认英文
        counts[severity_bucket(row["lv"])] += number

    filters = list(where)
    filter_params: list[Any] = list(params)
    status_value = _status_db_value(status)
    if status_value:
        filters.append("lower(status) = %s")
        filter_params.append(status_value)
    severity_value = _severity_value(severity)
    if severity_value and severity_value in SEVERITIES:
        # 与 counts 同口径：存量中文等级行也要能被筛出来
        filters.append(severity_sql() + " = %s")
        filter_params.append(severity_value)
    condition_value = _condition_state_value(condition_state)
    if condition_value:
        filters.append("lower(condition_state) = %s")
        filter_params.append(condition_value)
    cond = (" WHERE " + " AND ".join(filters)) if filters else ""

    total = int(
        await db.fetch_value("SELECT count(*)" + frm + cond, tuple(filter_params)) or 0
    )
    offset = max(page - 1, 0) * size
    rows = await db.fetch_all(
        f"SELECT {_DETAIL_COLUMNS}"
        + frm
        + cond
        + " ORDER BY ts DESC NULLS LAST, id DESC LIMIT %s OFFSET %s",
        tuple([*filter_params, size, offset]),
    )
    return paged(
        await shape_details(db, rows),
        total,
        page,
        size,
        counts=counts,
        scope_revision=await workspace.permission_revision(db),
    )


# ---------------------------------------------------------------- 统计（趋势图）
#
# `GET /alerts/stats` 是告警页趋势图的数据源（`web/src/views/prod/Alerts.vue:624`）。
# 三条硬约束决定了下面这些常量与写法：
#
# 1. **授权口径与列表完全一致**：先 `assert_alert_read`，再用同一份 `_visible_where`
#    收窄，统计里不含任何调用者看不到的告警——`count(*)` 本身就是信息。
# 2. **一次 SQL 出全部桶**：按 `date_trunc` 分组一趟拿回，「每条告警查一次」是 N+1，
#    而这张表是全平台共用的大表。
# 3. **桶必须连续**：趋势图按 `start` 画柱，缺桶会被前端拉平（两个不相邻的点连成
#    一条线），所以空桶要在服务端补 0，不能让前端猜。

#: 桶粒度闭集。`auto` 不是粒度，是「按跨度自己挑」（前端趋势图的默认值）。
GRANULARITIES = ("hour", "day")
#: `?granularity=` 的自动档；缺省也是它。
GRANULARITY_AUTO = "auto"
#: `auto` 的分界：跨度 ≤48h 出小时桶（最多 49 个点），否则出天桶。
AUTO_HOUR_SPAN = timedelta(hours=48)
#: 单次响应的桶数上限：超过就强制降到天粒度并置 `coarsened=true`
MAX_STATS_BUCKETS = 400
#: 缺省窗口：`from` 不传 = `to` 往前 24 小时；`to` 不传 = 请求时刻。
DEFAULT_STATS_WINDOW = timedelta(hours=24)
#: 粒度 → 桶步长（Asia/Shanghai 无夏令时，固定偏移，可以安全地用 `timedelta` 叠加）
_STATS_STEP = {"hour": timedelta(hours=1), "day": timedelta(days=1)}
#: 桶键的 SQL 表达式。**必须带 `AT TIME ZONE 'Asia/Shanghai'`**：控制面展示的一律是
#: 上海墙钟（`docs/design/接口契约.md:404`），而 `dfc/store/pg.py` 把会话时区设成
#: `timezone=UTC`；少了这个转换，`date_trunc('day', ts)` 会按 UTC 零点切桶，页面上的
#: 「12-01 这一天」就整体偏 8 小时（与 `_time_bound` 的注释是同一个坑）。
_STATS_BUCKET_SQL = "date_trunc('{unit}', ts AT TIME ZONE 'Asia/Shanghai')"


def _granularity_value(value: Any) -> str:
    """`?granularity=` 的唯一入口：空/`auto` → auto，`hour|day` 照收，其它 400。

    这里不像 `?status=` 那样宽容忽略非法值：粒度决定横轴的单位，静默换成 auto 会
    让调用方拿到一张和请求对不上的图，而它没有办法发现。
    """
    text = str(value or "").strip().lower()
    if not text or text == GRANULARITY_AUTO:
        return GRANULARITY_AUTO
    if text in GRANULARITIES:
        return text
    raise bad_param("granularity", "粒度只能是 auto、hour 或 day")


def _stats_window(date_from: Any, date_to: Any) -> tuple[datetime, datetime]:
    """统计窗口：`to` 缺省取 `now`，`from` 缺省取 `to - 24h`；起止颠倒 400。

    与列表不同，两个端点在这里都是**必有界**的：没有窗口就没有横轴，缺省给最近
    24 小时（而不是「全量」），否则一个空查询会把这张大表扫两次（分组 + 计数）。
    """
    has_to = bool(str(date_to or "").strip())
    end = _time_bound(date_to, "to") if has_to else timeutil.now()
    start = (
        _time_bound(date_from, "from")
        if str(date_from or "").strip()
        else end - DEFAULT_STATS_WINDOW
    )
    if start > end:
        raise bad_param("from", "起始时间不能晚于结束时间")
    return start, end


def _bucket_start(moment: Any, granularity: str) -> datetime:
    """把任意时刻对齐到桶边界（上海墙钟的整点 / 零点）。"""
    local = timeutil.parse(moment)
    if granularity == "hour":
        return local.replace(minute=0, second=0, microsecond=0)
    return local.replace(hour=0, minute=0, second=0, microsecond=0)


def _bucket_starts(start: datetime, end: datetime, granularity: str) -> list[datetime]:
    """生成**连续**桶起点：`date_trunc(from)` 起，逐 step 走到 `date_trunc(to)`。

    末桶可能越过 `to`（例如 `to=2026-12-06 00:00:00` 时仍会有 `12-06` 这一天桶），
    这是刻意的：只统计 `ts <= to` 的行，但桶本身按粒度边界对齐，横轴才不会出现半格。
    """
    step = _STATS_STEP[granularity]
    cursor = _bucket_start(start, granularity)
    last = _bucket_start(end, granularity)
    starts: list[datetime] = []
    while cursor <= last:
        starts.append(cursor)
        cursor += step
    return starts


def _stats_buckets(
    requested: str, start: datetime, end: datetime
) -> tuple[str, bool, list[datetime]]:
    """定粒度并补齐桶起点，返回 `(granularity, coarsened, starts)`。

    * `auto`：跨度 ≤48h 用 hour，否则 day。
    * 显式 `hour`/`day`：先按给定粒度算桶数，>`MAX_STATS_BUCKETS` 且还能降就强制
      降到 day 并把 `coarsened` 置真（前端据此在标题里标注「已降采样」）。
    * 已经是最粗的 day 仍然超限：保留**最近** `MAX_STATS_BUCKETS` 个桶（趋势图
      关心近期），同时把 `coarsened` 置真；被丢掉的旧桶必须让调用方看得见——
      `from` 照旧回显入参窗口，而首个桶的 `start` 会晚于它，两者一起把「被裁过」
      讲清楚，绝不假装数据完整。
    """
    if requested == GRANULARITY_AUTO:
        unit = "hour" if (end - start) <= AUTO_HOUR_SPAN else "day"
    else:
        unit = requested
    if unit not in _STATS_STEP:  # pragma: no cover - 闭集，防回归
        raise bad_param("granularity", "粒度只能是 auto、hour 或 day")
    starts = _bucket_starts(start, end, unit)
    coarsened = False
    if len(starts) > MAX_STATS_BUCKETS and unit != "day":
        unit = "day"
        coarsened = True
        starts = _bucket_starts(start, end, unit)
    if len(starts) > MAX_STATS_BUCKETS:
        # 截断保留最近的一段：窗口越界的部分丢弃，但 `from` 会跟着改成生效起点
        starts = starts[-MAX_STATS_BUCKETS:]
        coarsened = True
    return unit, coarsened, starts


async def stats(
    db,
    *,
    user: dict[str, Any] | None,
    scope_filter: str | None = None,
    workspace_id: str | None = None,
    execution_id: str | None = None,
    node_id: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    granularity: str | None = None,
) -> dict[str, Any]:
    """`GET /alerts/stats`：可见集合内的时间桶 + 汇总（契约 §9.15 的列表同源授权）。

    响应：

    ```
    {from,to,granularity,coarsened,
     buckets:[{start,end,count,open,acknowledged,acked,active,resolved,
              critical,warning,info}],
     summary:{total,open,acknowledged,acked,active,resolved,critical,warning,info,
              distinct_targets},
     generated_at}
    ```

    * **`acked` 与 `acknowledged` 同值并存**：契约叫 `acknowledged`，列表 DTO 与
      前端 KPI 叫 `acked`（`web/src/views/prod/Alerts.vue:167,205,503`），两个名字
      都给，谁都不用改。
    * **`distinct_targets`**：整窗 `count(DISTINCT target)`，由同一条 SQL 的
      `GROUPING SETS ((), ...)` 空分组集那一行给出；逐桶 distinct 相加会重复计数。
    * **`from`/`to` 原样回显入参**，只有缺省时才回生效窗口；窗口被截断
      （见下条）时实际起点看 `buckets[0].start`。

    * **授权**：`assert_alert_read` + `_visible_where`，与 `list_page` 同一份过滤，
      平台/业务两半的可见集合逐字相同；`?scope=`/`?workspace_id=` 等归属筛选同样生效。
    * **一次 SQL**：`SELECT date_trunc(...) AS b, count(*), count(*) FILTER (...)` 按
      桶分组，`open = n - acknowledged`、`active = n - resolved` 在服务端算，
      再按 `date_trunc` 的键把缺席的桶补 0。
    * **`open`/`acknowledged` 与 `active`/`resolved` 正交**（D-094）：同一条告警可以
      既是 `open` 又是 `active`，`total` 是去重后的事件数，不等于两个维度之和。
    * **桶连续且有上限**：桶从 `from` 所在的整点/零点起逐格补齐，空桶计数全 0。
      桶数不得超过 400：`hour` 超限先降 `day`（`coarsened=true`）；连 `day` 都超限
      就只保留最近 400 天，`coarsened=true`，且 `buckets[0].start` 会晚于 `from`
      ——窗口没被悄悄改动，被裁掉的部分由这两个信号明示。
    * **`summary` 与桶同口径**：它就是所有桶的合计（跨整个窗口），所以
      `sum(buckets[].count) == summary.total`，页面上的汇总卡与趋势图不会互相矛盾。
    * 等级按 `severity_sql()` 归一后计数（存量中文 `严重/警告/提示` 也进对应桶），
      与列表 `counts` 完全同口径；逐桶也给 `critical/warning/info` 三项，
      `critical+warning+info == count`（`severity_sql()` 把未知等级归入 info），
      趋势图的三色堆叠与图例据此绘制，不需要前端猜。
    """
    # 动作级授权先判（契约 §8 的「或」），再按归属收窄可见集合（D-203）——顺序同列表。
    assert_alert_read(user)
    where, params = await _visible_where(
        db,
        user,
        scope_filter=scope_filter,
        workspace_id=workspace_id,
        execution_id=execution_id,
        node_id=node_id,
    )
    start, end = _stats_window(date_from, date_to)
    unit, coarsened, starts = _stats_buckets(
        _granularity_value(granularity), start, end
    )
    # 超长范围被截断时以生效起点为准：正常路径 `starts[0] <= start`（桶按粒度下沉
    # 对齐），取 max 保持入参边界精确；截断路径 `starts[0] > start`，于是查询与回显
    # 都不会把已被丢掉的旧桶算进来。
    start = max(start, starts[0])
    where.append("ts >= %s::timestamptz")
    params.append(start)
    where.append("ts <= %s::timestamptz")
    params.append(end)
    severity = severity_sql()
    bucket_sql = _STATS_BUCKET_SQL.format(unit=unit)
    # 占位符按语句里的出现顺序绑定：SELECT 列表（`= ANY(%s)`）在 WHERE 之前。
    # `GROUPING SETS` 一条语句出两样东西：按桶分组的行（趋势图）+ 空分组集 `()`
    # 那一行（整窗去重目标数）。后者若改成「逐桶 count(distinct) 相加」会把同一
    # 目标的多个桶重复计数，单独再发一条查询又违反「一次分组」。共扫一遍即可。
    rows = await db.fetch_all(
        "SELECT "
        + bucket_sql
        + " AS b, count(*) AS n,"
        " count(*) FILTER (WHERE lower(status) = ANY(%s)) AS acked,"
        " count(*) FILTER (WHERE lower(condition_state) = 'resolved') AS resolved,"
        f" count(*) FILTER (WHERE {severity} = 'critical') AS critical,"
        f" count(*) FILTER (WHERE {severity} = 'warning') AS warning,"
        f" count(*) FILTER (WHERE {severity} = 'info') AS info,"
        " count(DISTINCT target) AS targets,"
        f" grouping({bucket_sql}) AS is_total"
        " FROM dfc_alert"
        " WHERE " + " AND ".join(where)
        + f" GROUP BY GROUPING SETS (({bucket_sql}), ())"
        " ORDER BY 1",
        tuple([list(ACKED_VALUES), *params]),
    )

    step = _STATS_STEP[unit]
    position = {moment: index for index, moment in enumerate(starts)}
    empty = {
        "count": 0,
        "open": 0,
        "acknowledged": 0,
        "active": 0,
        "resolved": 0,
        "critical": 0,
        "warning": 0,
        "info": 0,
    }
    tally = [dict(empty) for _ in starts]
    summary = {
        "total": 0,
        "open": 0,
        "acknowledged": 0,
        "active": 0,
        "resolved": 0,
        "critical": 0,
        "warning": 0,
        "info": 0,
        "distinct_targets": 0,
    }
    for row in rows:
        number = int(row["n"] or 0)
        if int(row.get("is_total") or 0):
            # 整窗那一行只取目标数；其它列已有逐桶合计，重复累加会翻倍。
            summary["distinct_targets"] = int(row.get("targets") or 0)
            continue
        # 非 acked 的一律算 open（与 `_status_machine` 同口径，存量中文行也一致）
        acknowledged = int(row.get("acked") or 0)
        resolved_count = int(row.get("resolved") or 0)
        opened = number - acknowledged
        active = number - resolved_count
        summary["total"] += number
        summary["open"] += opened
        summary["acknowledged"] += acknowledged
        summary["active"] += active
        summary["resolved"] += resolved_count
        for level in SEVERITIES:
            summary[level] += int(row.get(level) or 0)
        index = position.get(_bucket_start(row["b"], unit))
        if index is None:  # pragma: no cover - 桶已按粒度对齐，不该出现
            continue
        cell = tally[index]
        cell["count"] += number
        cell["open"] += opened
        cell["acknowledged"] += acknowledged
        cell["active"] += active
        cell["resolved"] += resolved_count
        # 逐桶等级分项：趋势图的三色堆叠与图例都从这里取，和 summary 同口径
        for level in SEVERITIES:
            cell[level] += int(row.get(level) or 0)

    # 前端 `Alerts.vue` 的 KPI 与柱状图读的是 `acked`（列表 DTO 的叫法），契约写的
    # 是 `acknowledged`：两个名字同值并存，谁都不用改。
    summary["acked"] = summary["acknowledged"]

    return {
        # 入参给了就原样回显（调用方拿到自己传的窗口）；缺省才回生效值。窗口被截断
        # 时 `from` 仍是入参值，实际起点看 `buckets[0].start`，`coarsened=true` 是
        # 裁剪标记——不静默改用户传的窗口，也不假装桶从 `from` 开始。
        "from": (date_from or "").strip() or timeutil.fmt(start),
        "to": (date_to or "").strip() or timeutil.fmt(end),
        "granularity": unit,
        "coarsened": coarsened,
        "buckets": [
            {
                "start": timeutil.fmt(moment),
                "end": timeutil.fmt(moment + step),
                "count": cell["count"],
                "open": cell["open"],
                "acknowledged": cell["acknowledged"],
                "acked": cell["acknowledged"],
                "active": cell["active"],
                "resolved": cell["resolved"],
                "critical": cell["critical"],
                "warning": cell["warning"],
                "info": cell["info"],
            }
            for moment, cell in zip(starts, tally)
        ],
        "summary": summary,
        "generated_at": timeutil.fmt(),
    }


async def detail(db, *, user: dict[str, Any] | None, alert_id: str) -> dict[str, Any]:
    """单条告警的 §9.15 DTO；不可见或不存在都 404 `alert.not_found`。"""
    # 动作级授权先判（契约 §8 的「或」）；归属仍由 `_assert_visible` 收窄（D-203）。
    assert_alert_read(user)
    key = str(alert_id or "").strip()
    row = await _fetch_one(db, f"SELECT {_DETAIL_COLUMNS} FROM dfc_alert WHERE id = %s", (key,))
    if row is None:
        raise ApiError("alert.not_found", "告警不存在")
    await _assert_visible(db, user, row)
    return (await shape_details(db, [row]))[0]


def parse_expected_revision(body: dict[str, Any]) -> int | None:
    """请求体里的 `expected_revision`：缺省 = 不做 CAS，给了就必须是非负整数。"""
    if not isinstance(body, dict) or "expected_revision" not in body:
        return None
    value = body.get("expected_revision")
    if isinstance(value, bool) or not isinstance(value, int):
        raise bad_param("expected_revision", "必须是整数（上一次响应的 revision）")
    if value < 0:
        raise bad_param("expected_revision", "不能是负数")
    return int(value)


def _note_text(body: dict[str, Any]) -> str | None:
    raw = body.get("note") if isinstance(body, dict) else None
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise bad_param("note", "必须是字符串")
    text = raw.strip()
    if len(text) > NOTE_MAX_CHARS:
        raise bad_param("note", f"不能超过 {NOTE_MAX_CHARS} 个字符")
    return text or None


async def _ack_in_tx(
    conn,
    db,
    *,
    user: dict[str, Any] | None,
    alert_id: str,
    expected_revision: int | None,
    note: str | None = None,
    ip: str | None,
) -> dict[str, Any]:
    key = str(alert_id or "").strip()
    row = await _fetch_one(
        conn, f"SELECT {_DETAIL_COLUMNS} FROM dfc_alert WHERE id = %s FOR UPDATE", (key,)
    )
    if row is None:
        raise ApiError("alert.not_found", "告警不存在")
    # 先判可见性再判写权限：看不见的告警一律 404（与「不存在」同形），
    # 否则「403 平台告警只能超管确认」会把别人看不见的告警存在性说出来。
    await _assert_visible(db, user, row)
    await _assert_ackable(db, user, row)
    current = int(row.get("revision") or 0)
    if expected_revision is not None and int(expected_revision) != current:
        raise ApiError(
            "alert.version_conflict",
            "告警已被别人改过，请重新读取后再确认",
            data={"expected": int(expected_revision), "current": current},
        )
    if _status_machine(row.get("status")) == "acknowledged":
        # 幂等：重复确认 200，且**不改第一次的 ack 时间、不动 occurred_at**
        return row
    stamp = timeutil.utcnow()
    actor = (user or {}).get("name") or (user or {}).get("account") or ""
    await conn.execute(
        "UPDATE dfc_alert SET status = 'acked', acked_at = %s, acked_by = %s,"
        " revision = revision + 1 WHERE id = %s",
        (stamp, actor, key),
    )
    target = str(row.get("title") or key)
    if note:
        # `dfc_audit` 没有 detail 列（本次不新增列），备注并入 target 文本：
        # 「谁在什么时候、因为什么、确认了哪条告警」仍在同一条审计里可读。
        target = f"{target}｜备注：{note}"
    await audit_service.record_for(
        db,
        user,
        "确认告警",
        target,
        result=audit_service.RESULT_OK,
        ip=ip,
        conn=conn,
    )
    fresh = await _fetch_one(
        conn, f"SELECT {_DETAIL_COLUMNS} FROM dfc_alert WHERE id = %s", (key,)
    )
    return fresh or row


async def ack_in_transaction(
    conn,
    db,
    *,
    user: dict[str, Any] | None,
    alert_id: str,
    expected_revision: int | None = None,
    note: Any = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """在调用方给定的连接里完成确认（幂等层需要同一事务）。

    `note` 是请求体里的原始值：这里按 §9.15 的 `note` 规则校验（非字符串 /
    超过 `NOTE_MAX_CHARS` → 400 `common.bad_param`），合法备注落到审计里。
    """
    note_text = _note_text({"note": note})
    row = await _ack_in_tx(
        conn,
        db,
        user=user,
        alert_id=alert_id,
        expected_revision=expected_revision,
        note=note_text,
        ip=ip,
    )
    recovery = await _recovery_state_in(conn, _execution_ref(row))
    return {
        "alert": shape_detail(row, recovery_state=recovery),
        "acknowledged_by": row.get("acked_by") or None,
        "acknowledged_at": _acked_at_text(row.get("acked_at")),
        "revision": int(row.get("revision") or 0),
    }


async def ack_with_revision(
    db,
    *,
    user: dict[str, Any] | None,
    alert_id: str,
    expected_revision: int | None = None,
    note: Any = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """§9.15 的确认：`{alert, acknowledged_by, acknowledged_at, revision}`。"""
    async with db.transaction() as conn:
        return await ack_in_transaction(
            conn,
            db,
            user=user,
            alert_id=alert_id,
            expected_revision=expected_revision,
            note=note,
            ip=ip,
        )


# ---------------------------------------------------------------------------
# 条件状态（D-094）：`source.no_data` 的「同目标至多一条 active」与显式收口
#
# 这两个原语给**产生方**用（分区监测 / 控制端），不是 REST 入口：服务层负责把
# 契约 §9.15 的三条硬约束落到库里，产生方只提供事实。
#   * 同一 (execution_id, resource_id, type) 至多一条 active —— 靠迁移 0035 的
#     部分唯一索引 `uq_alert_source_active` + 这里的 ON CONFLICT 复用同一条；
#   * resolve 必须写 `resolved_at` + `resolution_reason`（`data_resumed` /
#     `monitoring_ended`），不能只把 status 改成 acknowledged 就算恢复；
#   * resolved 之后再次越阈值要**新建**一条，历史恢复记录不被覆盖。
# ---------------------------------------------------------------------------


def _resolution_reason_value(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text not in RESOLUTION_REASONS:
        raise bad_param(
            "resolution_reason",
            "恢复原因只能是 data_resumed（数据恢复）、monitoring_ended（监测结束）、"
            " heartbeat_recovered（心跳恢复）或 condition_recovered（条件恢复）",
        )
    return text


def _required_text(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise bad_param(field, f"{field} 不能为空")
    return text


async def ensure_source_alert(
    db,
    *,
    execution_id: str,
    resource_id: str,
    title: str,
    level: str = "warning",
    target: str | None = None,
    workspace_id: str | None = None,
    flow_id: str | None = None,
    step_id: str | None = None,
    node_id: str | None = None,
    component: str = "",
    role: str = "",
    epoch: int | None = None,
    trace_id: str | None = None,
    safe_message: str | None = None,
    evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """`source.no_data` 的 upsert：已有 active 行就复用，否则新建。

    复用只推进 `last_seen_at` / `revision`（并刷新标题与证据），**不动 `ts`
    与 ack**：`ts` 是告警发生时间，第一次越阈值那一刻才算；人已经确认过的事实
    也不该因为「还没恢复」被反复翻回待确认。
    """
    execution = _required_text(execution_id, "execution_id")
    resource = _required_text(resource_id, "resource_id")
    stamp = timeutil.utcnow()
    scope = "workspace" if workspace_id else "platform"
    severity = _severity_value(level) or SEVERITY_FALLBACK
    row = await db.fetch_one(
        "INSERT INTO dfc_alert ("
        " id, level, type, title, target, ts, status, scope, workspace_id, flow_id,"
        " execution_id, step_id, node_id, resource_kind, resource_id, component, role,"
        " epoch, trace_id, safe_message, evidence_json, condition_state, last_seen_at"
        ") VALUES ("
        " %s, %s, 'source.no_data', %s, %s, %s, 'open', %s, %s, %s,"
        " %s, %s, %s, 'flow_source', %s, %s, %s,"
        " %s, %s, %s, %s::jsonb, %s, %s"
        ")"
        " ON CONFLICT (execution_id, resource_id, type)"
        " WHERE resource_kind = 'flow_source' AND type = 'source.no_data'"
        "   AND condition_state = 'active'"
        " DO UPDATE SET"
        "  last_seen_at = EXCLUDED.last_seen_at,"
        "  revision = dfc_alert.revision + 1,"
        "  title = EXCLUDED.title,"
        "  safe_message = EXCLUDED.safe_message,"
        "  evidence_json = EXCLUDED.evidence_json"
        f" RETURNING {_DETAIL_COLUMNS}",
        (
            ids.new_id("alert"),
            severity,
            title,
            target,
            stamp,
            scope,
            workspace_id,
            flow_id,
            execution,
            step_id,
            node_id,
            resource,
            component,
            role,
            epoch,
            trace_id,
            safe_message,
            json.dumps(evidence or {}, ensure_ascii=False),
            CONDITION_ACTIVE,
            stamp,
        ),
    )
    return row or {}


async def resolve_alert(
    db,
    *,
    alert_id: str,
    resolution_reason: str,
    resolved_at: datetime | None = None,
) -> dict[str, Any]:
    """显式收口一条告警：写 `condition_state='resolved'` + `resolved_at` + 原因。

    幂等：已经 resolved 的行保持**第一次**的 `resolved_at` / `resolution_reason`
    （与 ack 的处理一致，不改历史）。
    """
    key = _required_text(alert_id, "alert_id")
    reason = _resolution_reason_value(resolution_reason)
    stamp = resolved_at or timeutil.utcnow()
    row = await db.fetch_one(
        "UPDATE dfc_alert SET condition_state = 'resolved', resolved_at = %s,"
        " resolution_reason = %s, revision = revision + 1"
        " WHERE id = %s AND lower(condition_state) <> 'resolved'"
        f" RETURNING {_DETAIL_COLUMNS}",
        (stamp, reason, key),
    )
    if row is None:
        row = await db.fetch_one(
            f"SELECT {_DETAIL_COLUMNS} FROM dfc_alert WHERE id = %s", (key,)
        )
        if row is None:
            raise ApiError("alert.not_found", "告警不存在")
    return row


async def resolve_source_alert(
    db,
    *,
    execution_id: str,
    resource_id: str,
    resolution_reason: str,
    resolved_at: datetime | None = None,
) -> dict[str, Any] | None:
    """按「执行 + 逻辑 source」收口：`data_resumed` 走这里。

    没有 active 行时返回 `None`（重复上报数据恢复不算错）。
    """
    reason = _resolution_reason_value(resolution_reason)
    stamp = resolved_at or timeutil.utcnow()
    return await db.fetch_one(
        "UPDATE dfc_alert SET condition_state = 'resolved', resolved_at = %s,"
        " resolution_reason = %s, revision = revision + 1"
        " WHERE type = %s AND resource_kind = %s AND execution_id = %s"
        "   AND resource_id = %s AND lower(condition_state) = 'active'"
        f" RETURNING {_DETAIL_COLUMNS}",
        (
            stamp,
            reason,
            SOURCE_NO_DATA_TYPE,
            FLOW_SOURCE_KIND,
            str(execution_id or "").strip(),
            str(resource_id or "").strip(),
        ),
    )


async def resolve_execution_sources(
    db,
    *,
    execution_id: str,
    resolution_reason: str = RESOLUTION_MONITORING_ENDED,
    resolved_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """执行结束时批量收口：`monitoring_ended` 走这里（正常终止 / 禁用 / 停止监测）。"""
    reason = _resolution_reason_value(resolution_reason)
    stamp = resolved_at or timeutil.utcnow()
    return await db.fetch_all(
        "UPDATE dfc_alert SET condition_state = 'resolved', resolved_at = %s,"
        " resolution_reason = %s, revision = revision + 1"
        " WHERE type = %s AND resource_kind = %s AND execution_id = %s"
        "   AND lower(condition_state) = 'active'"
        f" RETURNING {_DETAIL_COLUMNS}",
        (
            stamp,
            reason,
            SOURCE_NO_DATA_TYPE,
            FLOW_SOURCE_KIND,
            str(execution_id or "").strip(),
        ),
    )
