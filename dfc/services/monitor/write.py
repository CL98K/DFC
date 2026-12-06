"""平台健康告警的唯一落库入口（``state_domain = platform_health``）。

裁决原文：``docs/design/接口契约.md:1944``「平台健康告警裁决（2026-12-03）」、
``docs/design/可观测性.md:166-190`` §6.3。

数据库侧是强制边界：``dfc_alert`` 的 platform_health active 行有六元身份的部分唯一
约束（``uq_alert_platform_health_active``），monitor 角色没有 ``dfc_alert`` 任何表
权限，只能 ``EXECUTE public.dfc_platform_health_alert_write(...)``（``SECURITY
DEFINER``，owner 为不可登录的 ``dfc_alert_writer``，``search_path`` 固定）。本模块
只做两件事：按登记规则把观测事实整理成函数入参；把函数返回的
``{action, id, evidence_revision, occurrence_count}`` 原样交给调用方。阈值判断仍在
Supervisor（``dfc/cli/monitor.py``），这里不推测未观测到的状态。
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row

from dfc.common import ids, timeutil

#: 规则登记版本：改规则集合/语义时 +1（进唯一身份，旧段不会被新规则复用）。
#: v2：补齐 §6.3 首版缺省规则的四类目标（identity / backup_chain / host_budget
#: 非 spool 预算 / sampler），见差异文档 §9.36。
#: v3：登记 broker 预算的三条规则（连续超限 / 硬预算耗尽 / 计量缺失），
#: 见差异文档第 42 条。本次**只登记**：`dfc/cli/monitor.py` 还没有可信的 broker
#: 事实源（`facts.py` 不读 broker、库内无配额表），所以不接线评估、不伪造容量，
#: 也不推进 `PLATFORM_MONITORING_REVISION`（既有 active 段不被强制收口）。
PLATFORM_RULE_VERSION = 3
#: 观测规则代次：布置新规则集合/阈值时 +1；切换时旧段先按 `monitoring_ended`
#: 收口再开新段 —— **代次变更不是恢复**（`接口契约.md:1954`）。
PLATFORM_MONITORING_REVISION = 2
#: 平台依赖（PostgreSQL）的不透明登记 ID；control_service 由 role 派生。
DEPENDENCY_TARGET_ID = "postgresql"
#: 服务日志容量目标的登记 ID（`host_budget`，契约 §21 W-SERVICE-LOG-BOUNDS）。
SERVICE_LOG_TARGET_ID = "service_log.spool"
#: 身份目标前缀：``identity.<node_id>``（每个登记节点一个身份集合目标）。
IDENTITY_TARGET_PREFIX = "identity"
#: 备份链目标登记 ID：本部署只有一条 PG 备份链（D05），链级目标不按节点展开。
BACKUP_CHAIN_TARGET_ID = "backup_chain.primary"
#: 主机预算目标前缀：``host_budget.<node_id>.<resource>``。
HOST_BUDGET_TARGET_PREFIX = "host_budget"
#: 采样通道目标前缀：``sampler.<node_id>.<channel>``。
SAMPLER_TARGET_PREFIX = "sampler"
#: 采样通道闭集：monitor 自己拥有的三条采样通道（§6.3「任一上述目标的采样/监管通道」）。
#: 只登记 monitor 实际产出的通道；没接线的通道不登记、也不伪造观测。
SAMPLER_CHANNELS = ("dependency_probe", "node_component_scan", "platform_facts")
#: 主机预算目标登记的计量单位（同口径才可比；跨单位不拼次数，见 §6.3）。
HOST_BUDGET_RESOURCE_EXEC_SLOTS = "exec_slots"
#: broker 预算目标前缀：``broker.<resource>``。
BROKER_TARGET_PREFIX = "broker"
#: broker 预算的登记维度：本部署只有一个受信 broker（单集群），预算单位与阈值
#: 由部署侧冻结在登记里；不接受调用方给任意维度/单位（§6.3「不提供任意 URL/
#: 命令/自定义规则」）。
BROKER_RESOURCE_PRIMARY = "primary"
#: broker 预算目标的稳定登记 ID（target_id 进六元身份，必须是固定值）。
BROKER_TARGET_ID = f"{BROKER_TARGET_PREFIX}.{BROKER_RESOURCE_PRIMARY}"

#: 平台健康规则登记表（与 ``dfc/store/schema/delta.sql`` 里的登记表逐条一致）。
#: ``title`` 是固定模板：只在 ``{target}`` / ``{role}`` 上替换登记值，不拼异常原文。
PLATFORM_RULES: dict[str, dict[str, Any]] = {
    "dependency_unavailable": {
        "target_kind": "dependency",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("unavailable",),
        "title": "平台依赖不可用：{target}",
    },
    # 观测缺失用**独立 rule_id**（condition=observation_unknown），不回写 fault 段。
    "dependency_unobserved": {
        "target_kind": "dependency",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "平台依赖观测中断：{target}",
    },
    "control_service_abnormal_exit": {
        "target_kind": "control_service",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("abnormal_exit",),
        "title": "控制服务异常退出：{role}",
    },
    "control_service_start_failed": {
        "target_kind": "control_service",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("start_failed",),
        "title": "控制服务启动失败：{role}",
    },
    # 节点组件（worker/report/nats）的异常退出与观测中断。组件异常退出是节点上的
    # 局部故障，不等于节点离线：规则按组件登记，节点离线由 node.offline 告警承载
    # （可观测性 §6.3 口径，见差异文档 task-60）。target_id 由调用方给出。
    "node_component_unavailable": {
        "target_kind": "node_component",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("unavailable",),
        "title": "节点组件异常退出：{target}",
    },
    # 观测中断用独立 rule_id（condition=observation_unknown），不回写 fault 段；
    # 只有「曾经有可信观测、现在陈旧」才开段，unknown/无行不产生 fault。
    "node_component_unobserved": {
        "target_kind": "node_component",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "节点组件观测中断：{target}",
    },
    # 服务日志 spool 的容量闸门（契约 §21 W-SERVICE-LOG-BOUNDS「满额 429 并限速
    # 安全告警」）。槽位耗尽是**预算事实**，不是依赖故障：kind=host_budget，
    # 状态 budget_exceeded；恢复必须以槽位真正释放到阈值以下为证据。
    "service_log_capacity": {
        "target_kind": "host_budget",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("budget_exceeded",),
        "title": "日志来源容量耗尽：{target}",
    },
    # ── §6.3 首版缺省规则：身份（`可观测性.md:216-225` 第 3 行） ─────────
    # 权威撤销/到期或登记认证校验明确失败才 fault；网络不可达归观测未知，
    # 因此 identity 与 identity_unobserved 是两条规则，互不回写。
    "identity_invalid": {
        "target_kind": "identity",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("identity_invalid",),
        "title": "身份不可用：{target}",
    },
    "identity_unobserved": {
        "target_kind": "identity",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "身份观测中断：{target}",
    },
    # ── §6.3 首版缺省规则：备份链（第 4 行，D05 检查 / 15min RPO / 30d 保留） ──
    # 已登记检查明确「无完整可恢复链 / RPO 或保留目标不满足」才 fault；
    # 无观测不直接宣布链丢失（那属 observation_unknown）。
    "backup_chain_invalid": {
        "target_kind": "backup_chain",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("chain_invalid",),
        "title": "备份链不满足目标：{target}",
    },
    "backup_chain_unobserved": {
        "target_kind": "backup_chain",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "备份链观测中断：{target}",
    },
    # ── §6.3 首版缺省规则：主机预算（第 5 行，broker 预算见下方登记） ─────
    # 同一 kind 下 severity 由阈值形态决定：连续 3 次同口径超限是 warning，
    # 硬预算耗尽（计量超过登记配额 = 明确写入拒绝）立即 critical。
    "host_budget_exceeded": {
        "target_kind": "host_budget",
        "severity": "warning",
        "condition": "fault",
        "observed_states": ("budget_exceeded",),
        "title": "主机预算连续超限：{target}",
    },
    "host_budget_hard_exceeded": {
        "target_kind": "host_budget",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("budget_exceeded",),
        "title": "主机硬预算耗尽：{target}",
    },
    "host_budget_unobserved": {
        "target_kind": "host_budget",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "主机预算计量缺失：{target}",
    },
    # ── §6.3 第 5 行：broker 预算（登记就绪，事实源尚未接线） ────────────
    # 契约：仅受信 broker 管理只读事实 + 冻结的预算身份/单位支持判定；同口径连续
    # 3 次超限是 warning，明确的写入拒绝/硬预算耗尽立即 critical，计量缺失或能力
    # 未部署是独立 unknown 规则（不当 0）。三条规则共用一个登记目标
    # ``broker.primary``：容量 fault 与观测缺失不共用段，跨单位/跨版本不拼次数。
    "broker_budget_exceeded": {
        "target_kind": "broker",
        "severity": "warning",
        "condition": "fault",
        "observed_states": ("budget_exceeded",),
        "title": "broker 预算连续超限：{target}",
    },
    "broker_budget_hard_exceeded": {
        "target_kind": "broker",
        "severity": "critical",
        "condition": "fault",
        "observed_states": ("budget_exceeded",),
        "title": "broker 硬预算耗尽：{target}",
    },
    "broker_unobserved": {
        "target_kind": "broker",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "broker 预算计量缺失：{target}",
    },
    # ── §6.3 首版缺省规则：采样/监管通道（第 6 行） ──────────────────────
    # 只有「已登记预期采样」的通道才监测；180s 无有效观测或连续 3 次已完成
    # 采样失败都落 observation_unknown（warning），且不自动解除目标 fault。
    # 观测缺失的 observed_state 恒为 unknown（`alerts.normalize_platform_health`
    # 的既有不变式：condition=observation_unknown 只接受 unknown/healthy），
    # `sampling_failed` 留在库闭集里供未来独立的 fault 规则使用，本规则不写它。
    "sampler_unobserved": {
        "target_kind": "sampler",
        "severity": "warning",
        "condition": "observation_unknown",
        "observed_states": ("unknown",),
        "title": "采样通道无有效观测：{target}",
    },
}

#: 四类新增目标的规则清单（生产者按此顺序评估；与库内登记表逐条一致）。
IDENTITY_RULE_IDS = ("identity_invalid", "identity_unobserved")
BACKUP_CHAIN_RULE_IDS = ("backup_chain_invalid", "backup_chain_unobserved")
HOST_BUDGET_RULE_IDS = (
    "host_budget_exceeded",
    "host_budget_hard_exceeded",
    "host_budget_unobserved",
)
SAMPLER_RULE_IDS = ("sampler_unobserved",)
#: broker 预算规则清单直接由登记表派生：规则集合只有 `PLATFORM_RULES` 一处定义，
#: 库内白名单由 `tests/unit/test_alert_broker_rules.py` 逐条钉住。
BROKER_RULE_IDS = tuple(
    rule_id for rule_id, rule in PLATFORM_RULES.items() if rule["target_kind"] == "broker"
)

#: 受限函数的唯一入口：参数名与 `dfc/store/schema/delta.sql` §12.5 的签名一致。
_WRITE_SQL = (
    "SELECT public.dfc_platform_health_alert_write("
    "p_rule_id => %s, p_rule_version => %s, p_condition => %s,"
    " p_target_kind => %s, p_target_id => %s, p_control_role => %s,"
    " p_observed_state => %s, p_monitoring_revision => %s,"
    " p_evidence_revision => %s, p_level => %s, p_title => %s,"
    " p_safe_message => %s, p_alert_id => %s, p_observed_at => %s"
    ") AS result"
)

#: 连接超时（秒）：平台健康是观测面，库不可用时不能拖住监督循环。
CONNECT_TIMEOUT = 10

#: 一轮最多评估多少个「节点+组件」目标（契约 ⑤：每轮 ≤200、续游标）。
NODE_COMPONENT_PAGE_LIMIT = 200

#: 节点组件的两个登记规则：fault 与 observation_unknown 分开，互不回写。
NODE_COMPONENT_RULE_IDS = (
    "node_component_unavailable",
    "node_component_unobserved",
)

#: 组件证据来源闭集（与 ``delta.sql`` 的 CHECK 一致）：前四项是独立 OS 监管证据，
#: ``node_report`` / ``proc`` 是组件自报（不能证明死亡），``none`` 是未接线。
OS_SUPERVISION_SOURCES = frozenset({"systemd", "winsw", "servicectl", "os_supervisor"})
COMPONENT_EVIDENCE_SOURCES = (
    OS_SUPERVISION_SOURCES | frozenset({"node_report", "proc", "none"})
)

#: 有界遍历：原子续游标、每页 ≤200、扫完回首；目标集是「已登记预期目标」
#: （``dfc_node`` 里未删除未退役的节点 × worker/report/nats），并附带匹配的维护意图。
_COMPONENT_PAGE_SQL = "SELECT * FROM public.dfc_component_monitor_next_page(%s, %s)"

#: 单一受限协调写入入口：每组件代次/实例/证据游标 + 两次正向才恢复 + 委派 §12.5 落段。
_COMPONENT_WRITE_SQL = (
    "SELECT public.dfc_component_monitor_write("
    "p_target_kind => %s, p_target_id => %s, p_rule_id => %s, p_rule_version => %s,"
    " p_condition => %s, p_observed_state => %s, p_instance_id => %s,"
    " p_evidence_source => %s, p_evidence_revision => %s, p_level => %s,"
    " p_title => %s, p_safe_message => %s, p_alert_id => %s, p_observed_at => %s"
    ") AS result"
)

#: 结束监测入口：维护/停用意图按 ``monitoring_ended`` 收口，不伪造恢复。
_COMPONENT_END_SQL = (
    "SELECT public.dfc_component_monitor_end("
    "p_target_kind => %s, p_target_id => %s, p_rule_id => %s,"
    " p_reason_code => %s, p_observed_at => %s"
    ") AS result"
)


def _connect(dsn: str):
    return psycopg.connect(
        dsn,
        connect_timeout=CONNECT_TIMEOUT,
        autocommit=True,
        row_factory=dict_row,
    )


def platform_control_target_id(role: str) -> str:
    """控制服务目标的不透明登记 ID（四个控制各一个，role 另列在 `role` 列）。"""

    return f"control_service.{role}"


#: 节点组件目标的登记前缀：``node_component.<node_id>.<component>``。
#: component 是节点报告的固定三项（``dfc/services/system/components.py`` 的
#: ``NODE_COMPONENTS``）；这里只拼登记值，不接受任意字符串。
NODE_COMPONENT_TARGET_PREFIX = "node_component"
NODE_COMPONENT_NAMES = ("worker", "report", "nats")


def _platform_node_id(node_id: str) -> str:
    """登记目标的节点令牌形状（与 ``dfc_node.id`` 的前缀约定一致）。"""

    token = str(node_id or "")
    if not token or not token.startswith("node") or len(token) > 96:
        raise ValueError(f"节点 ID 形状不合法：{node_id}")
    return token


def node_component_target(node_id: str, component: str) -> str:
    """节点组件目标的不透明登记 ID；component 只接受登记的三项。"""

    name = str(component or "")
    if name not in NODE_COMPONENT_NAMES:
        raise ValueError(f"未登记的节点组件：{component}")
    return f"{NODE_COMPONENT_TARGET_PREFIX}.{_platform_node_id(node_id)}.{name}"


def identity_target(node_id: str) -> str:
    """身份集合目标：每个登记节点一个（``identity.<node_id>``）。"""

    return f"{IDENTITY_TARGET_PREFIX}.{_platform_node_id(node_id)}"


def backup_chain_target() -> str:
    """备份链目标：本部署唯一一条 PG 备份链。"""

    return BACKUP_CHAIN_TARGET_ID


def host_budget_target(node_id: str, resource: str = HOST_BUDGET_RESOURCE_EXEC_SLOTS) -> str:
    """主机预算目标：``host_budget.<node_id>.<resource>``，resource 只接受已登记单位。"""

    if str(resource or "") != HOST_BUDGET_RESOURCE_EXEC_SLOTS:
        raise ValueError(f"未登记的主机预算资源：{resource}")
    return f"{HOST_BUDGET_TARGET_PREFIX}.{_platform_node_id(node_id)}.{resource}"


def sampler_target(node_id: str, channel: str) -> str:
    """采样通道目标：``sampler.<node_id>.<channel>``，channel 只接受登记的通道。"""

    name = str(channel or "")
    if name not in SAMPLER_CHANNELS:
        raise ValueError(f"未登记的采样通道：{channel}")
    return f"{SAMPLER_TARGET_PREFIX}.{_platform_node_id(node_id)}.{name}"


def broker_target(resource: str = BROKER_RESOURCE_PRIMARY) -> str:
    """broker 预算目标：``broker.<resource>``，本部署只登记一个预算维度。"""

    if str(resource or "") != BROKER_RESOURCE_PRIMARY:
        raise ValueError(f"未登记的 broker 预算维度：{resource}")
    return BROKER_TARGET_ID


#: 新增目标（identity/backup_chain/host_budget/sampler/broker）的登记形状，与
#: ``delta.sql`` 库函数白名单同一条正则；库函数是最终边界，这里先拒绝，
#: 避免把非法 target 打成一次 SQL 往返。
NEW_TARGET_TOKEN_RE = re.compile(
    r"^(host_budget|identity|backup_chain|sampler|broker)\.[a-z0-9][a-z0-9._:-]{0,199}$"
)


def _validate_new_target(kind: str, rule_id: str, target: str) -> None:
    """新增目标的 target 必须是该类别里**已登记**的那一个（不接受自由文本）。"""

    if not NEW_TARGET_TOKEN_RE.match(target) or not target.startswith(f"{kind}."):
        raise ValueError(
            f"规则 {rule_id} 的 target_id 必须形如 {kind}.<已登记目标>：{target}"
        )
    rest = target[len(kind) + 1 :]
    if kind == "host_budget" and not rest.endswith(f".{HOST_BUDGET_RESOURCE_EXEC_SLOTS}"):
        raise ValueError(
            f"未登记的主机预算资源：{target}（只登记 .{HOST_BUDGET_RESOURCE_EXEC_SLOTS}）"
        )
    if kind == "sampler" and rest.rsplit(".", 1)[-1] not in SAMPLER_CHANNELS:
        raise ValueError(f"未登记的采样通道：{target}")
    if kind == "backup_chain" and target != BACKUP_CHAIN_TARGET_ID:
        raise ValueError(f"未登记的备份链目标：{target}（本部署只有 {BACKUP_CHAIN_TARGET_ID}）")
    if kind == "broker" and target != BROKER_TARGET_ID:
        raise ValueError(f"未登记的 broker 预算目标：{target}（只登记 {BROKER_TARGET_ID}）")


def _explicit_target(rule_id: str, target_id: str | None, default: str | None = None) -> str:
    """新增目标类别的 target：由调用方按上面的 helper 拼好，缺省时用登记默认值。"""

    if target_id:
        target = str(target_id)
    elif default:
        target = default
    else:
        raise ValueError(f"规则 {rule_id} 需要显式 target_id")
    kind = str(PLATFORM_RULES[rule_id]["target_kind"])
    if kind != "node_component":
        _validate_new_target(kind, rule_id, target)
    return target


def write_platform_health(
    dsn: str,
    *,
    rule_id: str,
    observed_state: str,
    control_role: str | None = None,
    target_id: str | None = None,
    evidence_revision: int | None = None,
    now: datetime | None = None,
    monitoring_revision: int = PLATFORM_MONITORING_REVISION,
    rule_version: int = PLATFORM_RULE_VERSION,
) -> dict[str, Any]:
    """写入 / 续写 / 收口一条平台健康告警。

    返回 ``{action, id, evidence_revision, occurrence_count}``，``action`` 取值：

    - ``created``：新开一个持续段；
    - ``renewed``：同一段续写（last_seen_at、occurrence_count 前进）；
    - ``suppressed``：旧证据或同修订重投 —— 只推进 last_seen_at，不涨 occurrence_count；
    - ``resolved``：新鲜正向证据收口（``condition_recovered``，observed_state=healthy）；
    - ``none``：healthy 但没有 active 段，无需动作。

    唯一身份、去重、恢复与旧代次收口都在库函数里完成（部分唯一约束兜底）；调用方
    （Supervisor）负责只在该报的时候调它，这里不做阈值判断，也不推测未观测到的状态。
    """

    from dfc.services.system import alerts as alert_service

    rule = PLATFORM_RULES.get(str(rule_id))
    if rule is None:
        raise ValueError(f"未登记的平台健康规则：{rule_id}")
    if int(rule_version) != PLATFORM_RULE_VERSION:
        # 规则版本冻结阈值与安全模板：拿旧版本号写新规则会把两套规则混进同一代监测。
        raise ValueError(
            f"规则 {rule_id} 的登记版本是 {PLATFORM_RULE_VERSION}，"
            f"拒绝用 v{rule_version} 写入（§9.36）"
        )
    kind = str(rule["target_kind"])
    if kind == "dependency":
        target = DEPENDENCY_TARGET_ID
    elif kind == "control_service":
        target = platform_control_target_id(str(control_role or ""))
    elif kind == "host_budget":
        # spool 容量是唯一固定目标；主机/broker 预算目标由调用方给出（§9.36）。
        target = (
            SERVICE_LOG_TARGET_ID
            if rule_id == "service_log_capacity"
            else _explicit_target(rule_id, target_id)
        )
    elif kind == "node_component":
        # target_id 由调用方按 node_component_target(node_id, component) 拼好；
        # 缺省或形状不对由 alerts.normalize_platform_health 与库函数拒绝。
        target = _explicit_target(rule_id, target_id)
    elif kind in ("identity", "backup_chain", "sampler", "broker"):
        # 五类新增目标（§6.3 首版缺省规则 + broker 预算）：target 由调用方按上面的
        # helper 拼好；只有备份链与 broker 预算有登记默认值（本部署各只有一个）。
        target = _explicit_target(
            rule_id,
            target_id,
            {"backup_chain": BACKUP_CHAIN_TARGET_ID, "broker": BROKER_TARGET_ID}.get(kind),
        )
    else:  # pragma: no cover - 闭集之外的 kind 在登记表里不会出现
        raise ValueError(f"规则 {rule_id} 的 target_kind 未实现：{kind}")
    fields = alert_service.normalize_platform_health(
        target_kind=kind,
        target_id=target,
        rule_id=rule_id,
        rule_version=rule_version,
        condition=rule["condition"],
        observed_state=observed_state,
        monitoring_revision=monitoring_revision,
        control_role=control_role,
    )
    observed = str(fields["observed_state"])
    healthy = observed == alert_service.PLATFORM_OBSERVED_HEALTHY
    if not healthy and observed not in rule["observed_states"]:
        raise ValueError(f"规则 {rule_id} 不接受 observed_state={observed}")

    type_ = alert_service.platform_health_type(str(fields["rule_id"]))
    role = fields["role"]
    stamp = now or timeutil.utcnow()
    severity = str(rule["severity"])
    title = str(rule["title"]).format(role=role or "", target=target)
    message = (
        f"平台健康规则 {fields['rule_id']}：{observed}（目标 {target}）"
        if not healthy
        else f"平台健康规则 {fields['rule_id']} 已恢复（目标 {target}）"
    )
    # 客户端只做形状自检，不做任何「查-改-插」：唯一性/去重/恢复全交给库函数。
    assert type_  # 闭集推导在 alerts 里已校验，这里保留类型推断的显式依赖

    with psycopg.connect(
        dsn,
        connect_timeout=CONNECT_TIMEOUT,
        autocommit=True,
        row_factory=dict_row,
    ) as conn:
        row = conn.execute(
            _WRITE_SQL,
            (
                str(fields["rule_id"]),
                int(fields["rule_version"]),
                str(fields["condition"]),
                kind,
                target,
                role,
                observed,
                int(fields["monitoring_revision"]),
                None if evidence_revision is None else int(evidence_revision),
                severity,
                title,
                message,
                ids.new_id("alert"),
                stamp,
            ),
        ).fetchone()
    result = dict((row or {}).get("result") or {})
    if not result:
        raise RuntimeError("平台健康告警写入函数未返回结果")
    return {
        "action": str(result["action"]),
        "id": result.get("id"),
        "evidence_revision": result.get("evidence_revision"),
        "occurrence_count": result.get("occurrence_count"),
    }


def next_component_page(
    dsn: str,
    scanner_id: str,
    *,
    limit: int = NODE_COMPONENT_PAGE_LIMIT,
) -> dict[str, Any]:
    """取节点组件监测的**一页**目标（≤``limit``，库侧 1..200）。

    游标由库侧 ``dfc_component_monitor_cursor`` 持久保存并原子推进：进程重启从上次
    位置继续，满页续游标、未满页回首并 ``round_no`` +1。返回值::

        {"rows": [...], "cursor_key": str|None, "round_no": int|None,
         "page_rows": int, "wrapped": bool}

    「这一页没扫到某目标」不代表该目标本轮健康 —— 判定逐行独立，未扫到的目标
    这一轮**不产生任何写入**（既不续绿也不收口）。
    """

    if int(limit) < 1 or int(limit) > NODE_COMPONENT_PAGE_LIMIT:
        raise ValueError(f"页上限必须在 1..{NODE_COMPONENT_PAGE_LIMIT}：{limit}")
    if not str(scanner_id or "").strip():
        raise ValueError("节点组件遍历需要稳定的 scanner_id")
    with _connect(dsn) as conn:
        rows = conn.execute(
            _COMPONENT_PAGE_SQL, (str(scanner_id), int(limit))
        ).fetchall()
    page: list[dict[str, Any]] = [dict(row) for row in rows or ()]
    if not page:
        return {
            "rows": [],
            "cursor_key": None,
            "round_no": None,
            "page_rows": 0,
            "wrapped": True,
        }
    first = page[0]
    return {
        "rows": page,
        "cursor_key": first.get("cursor_key") or None,
        "round_no": first.get("round_no"),
        "page_rows": int(first.get("page_rows") or len(page)),
        "wrapped": bool(first.get("wrapped")),
    }


def write_component_health(
    dsn: str,
    *,
    rule_id: str,
    observed_state: str,
    target_id: str,
    instance_id: str | None = None,
    evidence_source: str | None = None,
    evidence_revision: int | None = None,
    now: datetime | None = None,
    rule_version: int = PLATFORM_RULE_VERSION,
) -> dict[str, Any]:
    """经单一受限协调入口提交一条节点组件监测事实。

    返回库函数原样结果，至少含 ``action``：``created`` / ``renewed`` / ``resolved`` /
    ``suppressed``（``reason`` 为 ``stale_instance`` / ``instance_unverified`` /
    ``duplicate_evidence``）/ ``pending``（``awaiting_second_positive``）/ ``none``，
    以及 ``monitoring_revision`` / ``positive_streak``。

    「连续两次新鲜正向才解除 fault」「旧实例/旧证据被拒」「代次切换先收口旧段」全部在
    库函数里完成：调用方不做本地字典去重，也不自行判断恢复。
    """

    from dfc.services.system import alerts as alert_service

    rule = PLATFORM_RULES.get(str(rule_id))
    if rule is None:
        raise ValueError(f"未登记的平台健康规则：{rule_id}")
    if str(rule["target_kind"]) != "node_component":
        raise ValueError(f"规则 {rule_id} 不是节点组件规则")
    if not str(target_id or "").strip():
        raise ValueError(f"规则 {rule_id} 需要显式 target_id")
    source = None if evidence_source is None else str(evidence_source)
    if source is not None and source not in COMPONENT_EVIDENCE_SOURCES:
        raise ValueError(f"未登记的组件证据来源：{source}")
    observed = str(observed_state)
    healthy = observed == "healthy"
    # 两条规则的 observed_state 闭集互不接受：fault 段只收 unavailable、
    # observation_unknown 段只收 unknown，healthy 是共用的收口信号。
    if not healthy and observed not in tuple(rule["observed_states"]):
        raise ValueError(f"规则 {rule_id} 不接受 observed_state={observed}")
    stamp = now or timeutil.utcnow()
    severity = str(rule["severity"])
    title = str(rule["title"]).format(target=target_id)
    message = (
        f"节点组件规则 {rule_id}：{observed}（目标 {target_id}）"
        if observed != alert_service.PLATFORM_OBSERVED_HEALTHY
        else f"节点组件规则 {rule_id} 已恢复（目标 {target_id}）"
    )
    with _connect(dsn) as conn:
        row = conn.execute(
            _COMPONENT_WRITE_SQL,
            (
                "node_component",
                str(target_id),
                str(rule_id),
                int(rule_version),
                str(rule["condition"]),
                observed,
                None if instance_id is None else str(instance_id),
                source,
                None if evidence_revision is None else int(evidence_revision),
                severity,
                title,
                message,
                ids.new_id("alert"),
                stamp,
            ),
        ).fetchone()
    result = dict((row or {}).get("result") or {})
    if not result:
        raise RuntimeError("节点组件协调写入函数未返回结果")
    return result


def end_component_monitoring(
    dsn: str,
    *,
    target_id: str,
    rule_id: str,
    reason_code: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """按 ``monitoring_ended`` 结束一个组件的监测段（维护/停用意图专用）。

    返回 ``{action: 'ended'|'none', id, closed, reason, monitoring_revision}``；
    ``ended`` 表示关闭了活动段，**不是** ``condition_recovered`` —— 人工暂停或预期
    退出不得伪装成观测恢复。
    """

    if str(rule_id) not in NODE_COMPONENT_RULE_IDS:
        raise ValueError(f"未登记的节点组件规则：{rule_id}")
    if not str(target_id or "").strip():
        raise ValueError("结束组件监测需要显式 target_id")
    code = str(reason_code or "").strip()
    if not code:
        raise ValueError("结束组件监测需要原因码")
    with _connect(dsn) as conn:
        row = conn.execute(
            _COMPONENT_END_SQL,
            ("node_component", str(target_id), str(rule_id), code, now or timeutil.utcnow()),
        ).fetchone()
    result = dict((row or {}).get("result") or {})
    if not result:
        raise RuntimeError("节点组件结束函数未返回结果")
    return result
