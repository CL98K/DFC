"""§6.3 平台告警五类目标的真实探测层。

覆盖 ``docs/design/可观测性.md:216-233`` §6.3 平台规则表里的五类目标：
identity / backup_chain / broker / host_budget / sampler。本模块只回答
「此刻这一类目标看到了什么」，统一产出::

    {"status": "healthy|degraded|unknown", "reason_code": ...,
     "observed_at": <ISO8601>, "evidence": {...}}

**铁律（本模块存在的理由）**：数据源未配置、不可读、返回空/缺行、字段缺失或
类型不对 —— 一律 ``unknown`` 且带闭集里的 ``reason_code``，绝不返回
``healthy``。「看不见」不等于「活着」：旧实现里 ``active_identities`` 缺失会被
``int(... or 0)`` 折成 0 后误报 fault，本层把它改成 ``unknown``。

分工：

* 事实读取：``dfc/services/monitor/facts.py``（PG 只读事实）、
  ``dfc/services/workspace/journal_service.py``（journal 链尾）、
  ``dfc/services/system/backup_catalog.py``（catalog HEAD/verified）、
  ``dfc/cli/bus_samples.py``（总线观测）。本模块不直接连库，全部通过
  ``reader``/``facts`` 注入，便于单测与失败注入。
* 落库/开段/恢复：仍在 ``dfc/cli/monitor.py`` 的闸门与
  ``dfc/services/monitor/write.py``；本模块不写库、不改状态。
* 阈值：复用 ``dfc/services/monitor/alerts.py`` 的 180s/3 次与
  ``dfc/services/monitor/facts.py`` 的 RPO/保留期常量，不另造一套。

broker 预算的三条规则（``broker_budget_exceeded`` / ``broker_budget_hard_exceeded`` /
``broker_unobserved``）已在 ``PLATFORM_RULE_VERSION`` 3 登记，库内白名单与受限入口
按同一版本/目标种类/condition/状态子集/severity 校验，target 固定
``broker.primary``（见 ``docs/impl/文档与实现差异.md`` 第 42 条）。但 broker 仍**没有
可信事实源**，所以 monitor 侧只把探测结论放进采样快照、不写库也不伪造一条别的规则
的告警——「能力未部署或计量缺失为 unknown」照旧成立，探测结论经
``broker_unobserved`` 才能落库。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from dfc.common import timeutil
from dfc.services.monitor.alerts import (
    PLATFORM_SAMPLE_FAILURE_THRESHOLD,
    PLATFORM_SAMPLE_FRESH_SECONDS,
)
from dfc.services.monitor.facts import (
    BACKUP_RETENTION_DAYS,
    BACKUP_RPO_TARGET_SECONDS,
)

# ── 闭集 ──────────────────────────────────────────────────────────────────
#: 五类目标的 kind 闭集（与 ``dfc/services/system/alerts.py`` 的
#: ``PLATFORM_TARGET_KINDS`` 同名同义；测试保证两边一致）。
TARGET_KINDS = ("identity", "backup_chain", "broker", "host_budget", "sampler")

STATUS_HEALTHY = "healthy"
STATUS_DEGRADED = "degraded"
STATUS_UNKNOWN = "unknown"
STATUSES = (STATUS_HEALTHY, STATUS_DEGRADED, STATUS_UNKNOWN)

#: 读到可信事实且未越界时唯一使用的 reason_code。
REASON_HEALTHY = "healthy"
#: 五类目标共用的「事实源」原因：不是目标本身的故障，而是观测不到。
COMMON_REASON_CODES = frozenset(
    {
        REASON_HEALTHY,
        "source_not_configured",
        "source_unavailable",
        "source_unreadable",
        "source_malformed",
    }
)

#: 每类目标的 reason_code 闭集（未知状态必须落在其中，且不得用 ``healthy``）。
REASON_CODES: dict[str, frozenset[str]] = {
    "identity": COMMON_REASON_CODES
    | {
        "identity_not_registered",
        "identity_revoked_all",
    },
    "backup_chain": COMMON_REASON_CODES
    | {
        "backup_no_success",
        "backup_rpo_exceeded",
    },
    "broker": COMMON_REASON_CODES
    | {
        "broker_no_trusted_source",
        "broker_metering_missing",
        "broker_budget_exceeded",
        "broker_write_rejected",
    },
    "host_budget": COMMON_REASON_CODES
    | {
        "host_budget_not_registered",
        "host_budget_metering_missing",
        "host_budget_at_capacity",
        "host_budget_exceeded",
    },
    "sampler": COMMON_REASON_CODES
    | {
        "sampler_stale",
        "sampler_failures",
    },
}

#: 所有 kind 的并集（测试/校验用）。
KNOWN_REASON_CODES = frozenset().union(*REASON_CODES.values())

#: 探测入口表：kind → 公开函数（``alerts.py`` 的目标表按名字引用）。
PROBES: dict[str, Callable[..., dict[str, Any]]] = {}


class TargetProbeError(ValueError):
    """探测结果或入参不合法（编程错误，不是可观测性事实）。"""


def reason_codes(kind: str) -> frozenset[str]:
    """返回某类目标的 reason_code 闭集；未知 kind 直接报错。"""

    try:
        return REASON_CODES[kind]
    except KeyError as exc:  # pragma: no cover - 防御编程错误
        raise TargetProbeError(f"未知目标类型 {kind!r}") from exc


# ── 结果构造与校验 ────────────────────────────────────────────────────────
def _iso(value: Any) -> str | None:
    """把时间值归一成 UTC ISO8601；无法识别时返回 ``None``（证据里不猜）。"""

    if value is None:
        return None
    if isinstance(value, datetime):
        moment = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc).isoformat()
    if isinstance(value, str):
        return value
    return None


def _as_int(value: Any) -> int | None:
    """严格整数：``bool`` 是 ``int`` 子类，但 ``True`` 不能当配额。"""

    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _as_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _coerce_dt(value: Any) -> datetime | None:
    """接受 datetime / ISO 字符串（含 ``Z`` 后缀）；其余返回 ``None``。"""

    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)
    return None


def _unknown_source(
    status: str, reason_code: str, moment: datetime, evidence: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """构造一条不属于具体 target 的「事实源」结果（status 只允许 healthy/unknown）。"""

    if status not in (STATUS_HEALTHY, STATUS_UNKNOWN):
        raise TargetProbeError(f"事实源结果只允许 healthy/unknown，收到 {status!r}")
    if reason_code not in COMMON_REASON_CODES:
        raise TargetProbeError(f"事实源原因不在闭集内：{reason_code!r}")
    return {
        "status": status,
        "reason_code": reason_code,
        "observed_at": _iso(moment) or "",
        "evidence": dict(evidence or {}),
    }


def result(
    kind: str,
    status: str,
    reason_code: str,
    moment: datetime,
    evidence: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造并校验一条探测结果；reason_code 必须落在该 kind 的闭集内。"""

    codes = reason_codes(kind)
    if status not in STATUSES:
        raise TargetProbeError(f"非法状态 {status!r}（kind={kind}）")
    if reason_code not in codes:
        raise TargetProbeError(f"reason_code {reason_code!r} 不在 {kind} 闭集内")
    if status == STATUS_UNKNOWN and reason_code == REASON_HEALTHY:
        raise TargetProbeError("unknown 必须带具体原因，不能用 healthy")
    if status == STATUS_HEALTHY and reason_code != REASON_HEALTHY:
        raise TargetProbeError("healthy 只能用 reason_code=healthy")
    return {
        "status": status,
        "reason_code": reason_code,
        "observed_at": _iso(moment) or "",
        "evidence": dict(evidence or {}),
    }


_RESULT_KEYS = frozenset({"status", "reason_code", "observed_at", "evidence"})


def validate_result(value: Any, *, kind: str | None = None) -> dict[str, Any]:
    """校验探测结果形状与闭集；供 monitor/测试复用，失败抛 :class:`TargetProbeError`。"""

    if not isinstance(value, Mapping):
        raise TargetProbeError(f"探测结果必须是映射，收到 {type(value).__name__}")
    if set(value) != _RESULT_KEYS:
        raise TargetProbeError(
            f"探测结果键必须是 {sorted(_RESULT_KEYS)}，收到 {sorted(map(str, value))}"
        )
    status = value["status"]
    reason_code = value["reason_code"]
    if not isinstance(status, str) or status not in STATUSES:
        raise TargetProbeError(f"非法状态 {status!r}")
    if not isinstance(reason_code, str) or not reason_code:
        raise TargetProbeError("reason_code 必须是非空字符串")
    codes = KNOWN_REASON_CODES if kind is None else reason_codes(kind)
    if reason_code not in codes:
        raise TargetProbeError(f"reason_code {reason_code!r} 不在闭集内")
    if status == STATUS_UNKNOWN and reason_code == REASON_HEALTHY:
        raise TargetProbeError("unknown 不允许 healthy 原因")
    if status == STATUS_HEALTHY and reason_code != REASON_HEALTHY:
        raise TargetProbeError("healthy 不允许其它原因")
    if not isinstance(value["observed_at"], str) or not value["observed_at"]:
        raise TargetProbeError("observed_at 必须是非空字符串")
    if not isinstance(value["evidence"], Mapping):
        raise TargetProbeError("evidence 必须是映射")
    return dict(value)


# ── 事实源装载 ────────────────────────────────────────────────────────────
def _load_source(
    *,
    kind: str,
    facts: Any,
    reader: Callable[[], Any] | None,
    moment: datetime,
) -> tuple[Any, dict[str, Any] | None]:
    """拿到事实源，或返回一条 ``unknown`` 结果。

    ``facts`` 优先（调用方已经读到的事实）；否则调用 ``reader``。任何异常都只
    说明「这一次没读到」，不能推断目标状态。
    """

    if facts is not None:
        return facts, None
    if reader is None:
        return None, result(
            kind, STATUS_UNKNOWN, "source_not_configured", moment, {"source": "none"}
        )
    try:
        payload = reader()
    except Exception as exc:  # noqa: BLE001 —— 读失败只能是观测未知
        return None, result(
            kind,
            STATUS_UNKNOWN,
            "source_unreadable",
            moment,
            {"error_type": type(exc).__name__},
        )
    if payload is None:
        return None, result(
            kind, STATUS_UNKNOWN, "source_unavailable", moment, {"source": "reader"}
        )
    return payload, None


def _rows(payload: Any) -> list[Mapping[str, Any]] | None:
    """把事实源归一成行列表；形状不对返回 ``None``（=> source_malformed）。"""

    if isinstance(payload, Mapping):
        return [payload]
    if isinstance(payload, (str, bytes)) or not isinstance(payload, Sequence):
        return None
    rows: list[Mapping[str, Any]] = []
    for item in payload:
        if not isinstance(item, Mapping):
            return None
        rows.append(item)
    return rows


def _pick(rows: Sequence[Mapping[str, Any]], node_id: str) -> Mapping[str, Any] | None:
    for row in rows:
        if str(row.get("node_id") or "") == node_id:
            return row
    return None


# ── 五类探测 ──────────────────────────────────────────────────────────────
def probe_identity(
    node_id: str,
    *,
    facts: Any = None,
    reader: Callable[[], Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """身份目标：``identity.<node_id>``。

    ``active_identities == 0`` 是「权威撤销的可见后果」→ ``degraded``
    （规则 ``identity_invalid``）；节点没有身份行 → ``unknown``（没有登记预期
    就没有目标）。``total_identities`` 只进证据，不参与判定。
    """

    moment = now or timeutil.utcnow()
    target = str(node_id or "").strip()
    if not target:
        return result(
            "identity", STATUS_UNKNOWN, "source_malformed", moment, {"field": "node_id"}
        )
    payload, failure = _load_source(kind="identity", facts=facts, reader=reader, moment=moment)
    if failure is not None:
        return failure
    rows = _rows(payload)
    if rows is None:
        return result(
            "identity",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"source": "identity_facts"},
        )
    row = _pick(rows, target)
    if row is None:
        return result(
            "identity",
            STATUS_UNKNOWN,
            "identity_not_registered",
            moment,
            {"node_id": target, "observed_rows": len(rows)},
        )
    active = _as_int(row.get("active_identities"))
    total = _as_int(row.get("total_identities"))
    if active is None or active < 0 or (total is not None and total < 0):
        return result(
            "identity",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"node_id": target, "field": "active_identities"},
        )
    evidence = {
        "node_id": target,
        "active_identities": active,
        "total_identities": total,
        "last_revoked_at": _iso(row.get("last_revoked_at")),
    }
    if active == 0:
        return result("identity", STATUS_DEGRADED, "identity_revoked_all", moment, evidence)
    return result("identity", STATUS_HEALTHY, REASON_HEALTHY, moment, evidence)


def probe_backup_chain(
    *,
    facts: Any = None,
    reader: Callable[[], Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """备份链目标：``backup_chain.primary``。

    ``state == missing``（库里没有任何成功备份行）只能 ``unknown``：无观测不
    宣布链丢失（``可观测性.md:220``）。``stale`` 或 ``age_seconds`` 超 RPO →
    ``degraded``（规则 ``backup_chain_invalid``）。保留期/演练只作为证据透出，
    本任务不改它们的判定语义（见报告「未覆盖风险」）。
    """

    moment = now or timeutil.utcnow()
    payload, failure = _load_source(
        kind="backup_chain", facts=facts, reader=reader, moment=moment
    )
    if failure is not None:
        return failure
    if not isinstance(payload, Mapping):
        return result(
            "backup_chain",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"source": "backup_facts"},
        )
    state = payload.get("state")
    if state not in ("ok", "stale", "missing"):
        return result(
            "backup_chain",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"state": str(state) if state is not None else None},
        )
    if state == "missing":
        return result(
            "backup_chain",
            STATUS_UNKNOWN,
            "backup_no_success",
            moment,
            {"state": "missing"},
        )
    age = _as_number(payload.get("age_seconds"))
    rpo = _as_int(payload.get("rpo_target_seconds")) or BACKUP_RPO_TARGET_SECONDS
    if rpo <= 0:
        rpo = BACKUP_RPO_TARGET_SECONDS
    if age is not None and age < 0:
        # 负年龄是坏数据，任何 state 都不能据此宣布健康。
        return result(
            "backup_chain",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"state": state, "field": "age_seconds"},
        )
    if age is None:
        if state == "stale":
            # 事实源（read_backup_facts）已经比对过 RPO 并判定 stale，即使没有
            # age_seconds 也按已确认的违约处理；证据里把年龄标成未知，不伪造数字。
            return result(
                "backup_chain",
                STATUS_DEGRADED,
                "backup_rpo_exceeded",
                moment,
                {
                    "state": state,
                    "last_success_at": _iso(payload.get("last_success_at")),
                    "age_seconds": None,
                    "rpo_target_seconds": rpo,
                    "retention_window_ok": None,
                    "drill_verified_ok": payload.get("drill_verified_ok"),
                },
            )
        if state == "ok":
            # 权威事实源明确说 ok（库内比对过的结论）；缺 age_seconds 只降低证据
            # 完整度，不推翻「链在 RPO 内」的判断——但证据里绝不再编造年龄。
            return result(
                "backup_chain",
                STATUS_HEALTHY,
                REASON_HEALTHY,
                moment,
                {
                    "state": state,
                    "last_success_at": _iso(payload.get("last_success_at")),
                    "age_seconds": None,
                    "rpo_target_seconds": rpo,
                    "retention_window_ok": None,
                    "drill_verified_ok": payload.get("drill_verified_ok"),
                },
            )
        return result(
            "backup_chain",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"state": state, "field": "age_seconds"},
        )
    retention_age = _as_number(payload.get("retention_age_days"))
    retention_days = _as_int(payload.get("retention_days")) or BACKUP_RETENTION_DAYS
    evidence = {
        "state": state,
        "last_success_at": _iso(payload.get("last_success_at")),
        "age_seconds": int(age),
        "rpo_target_seconds": rpo,
        "retention_age_days": None if retention_age is None else int(retention_age),
        "retention_days": retention_days,
        "retention_window_ok": (
            None if retention_age is None else retention_age <= retention_days
        ),
        "drill_at": _iso(payload.get("drill_at")),
        "drill_verified_ok": payload.get("drill_verified_ok"),
    }
    if state == "stale" or age > rpo:
        return result(
            "backup_chain", STATUS_DEGRADED, "backup_rpo_exceeded", moment, evidence
        )
    return result("backup_chain", STATUS_HEALTHY, REASON_HEALTHY, moment, evidence)


def probe_broker(
    *,
    facts: Any = None,
    reader: Callable[[], Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """broker 预算目标。

    设计只承认「受信 broker 只读事实 + PG 冻结预算/单位」共同判定；仓库里目前
    没有这样的可信事实源（``bus_samples`` 只给执行观测，不给预算），所以默认
    结果是 ``unknown``/``broker_no_trusted_source``。注入 ``facts`` 时按
    quota/used/unit 判定：``used >= quota`` → degraded；明确写入拒绝 →
    ``broker_write_rejected``（更重的原因优先）。
    """

    moment = now or timeutil.utcnow()
    if facts is None and reader is None:
        return result(
            "broker",
            STATUS_UNKNOWN,
            "broker_no_trusted_source",
            moment,
            {"source": "unregistered"},
        )
    payload, failure = _load_source(kind="broker", facts=facts, reader=reader, moment=moment)
    if failure is not None:
        return failure
    if not isinstance(payload, Mapping):
        return result(
            "broker", STATUS_UNKNOWN, "source_malformed", moment, {"source": "broker_facts"}
        )
    quota = _as_int(payload.get("quota"))
    used = _as_int(payload.get("used"))
    unit = payload.get("unit")
    if (
        quota is None
        or quota <= 0
        or used is None
        or used < 0
        or not isinstance(unit, str)
        or not unit.strip()
    ):
        return result(
            "broker",
            STATUS_UNKNOWN,
            "broker_metering_missing",
            moment,
            {
                "quota": quota,
                "used": used,
                "unit": unit if isinstance(unit, str) else None,
            },
        )
    write_rejected = payload.get("write_rejected") is True
    evidence = {
        "quota": quota,
        "used": used,
        "unit": unit.strip(),
        "write_rejected": write_rejected,
        "sampled_at": _iso(payload.get("sampled_at")),
    }
    if write_rejected:
        return result(
            "broker", STATUS_DEGRADED, "broker_write_rejected", moment, evidence
        )
    if used >= quota:
        return result(
            "broker", STATUS_DEGRADED, "broker_budget_exceeded", moment, evidence
        )
    return result("broker", STATUS_HEALTHY, REASON_HEALTHY, moment, evidence)


def probe_host_budget(
    node_id: str,
    *,
    facts: Any = None,
    reader: Callable[[], Any] | None = None,
    resource: str = "exec_slots",
    now: datetime | None = None,
) -> dict[str, Any]:
    """主机预算目标：``host_budget.<node_id>.<resource>``。

    只有 ``quota`` 是正整、``running`` 是非负整数且 ``sampled_at`` 存在时才
    算可信计量；缺一项 → ``unknown``（绝不当 0）。``running == quota`` 是满载
    （``host_budget_at_capacity``），``running > quota`` 是越界
    （``host_budget_exceeded``）——两者都是 degraded，但原因分开记。
    """

    moment = now or timeutil.utcnow()
    target = str(node_id or "").strip()
    if not target:
        return result(
            "host_budget", STATUS_UNKNOWN, "source_malformed", moment, {"field": "node_id"}
        )
    payload, failure = _load_source(
        kind="host_budget", facts=facts, reader=reader, moment=moment
    )
    if failure is not None:
        return failure
    rows = _rows(payload)
    if rows is None:
        return result(
            "host_budget",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"source": "host_budget_facts"},
        )
    wanted = str(resource or "exec_slots").strip()
    row = _pick(rows, target)
    if row is not None and str(row.get("resource") or "") not in ("", wanted):
        row = None
    if row is None:
        return result(
            "host_budget",
            STATUS_UNKNOWN,
            "host_budget_not_registered",
            moment,
            {"node_id": target, "resource": wanted, "observed_rows": len(rows)},
        )
    quota = _as_int(row.get("quota"))
    running = _as_int(row.get("running"))
    sampled_at = _coerce_dt(row.get("sampled_at"))
    base = {
        "node_id": target,
        "resource": str(row.get("resource") or wanted),
        "quota": quota,
        "running": running,
        "sampled_at": _iso(row.get("sampled_at")),
    }
    if quota is None or quota <= 0 or running is None or running < 0 or sampled_at is None:
        return result(
            "host_budget", STATUS_UNKNOWN, "host_budget_metering_missing", moment, base
        )
    if running > quota:
        base["over_by"] = running - quota
        return result(
            "host_budget", STATUS_DEGRADED, "host_budget_exceeded", moment, base
        )
    if running == quota:
        return result(
            "host_budget", STATUS_DEGRADED, "host_budget_at_capacity", moment, base
        )
    return result("host_budget", STATUS_HEALTHY, REASON_HEALTHY, moment, base)


def probe_sampler(
    channel: str,
    *,
    last_success_at: Any = None,
    failures: Any = 0,
    reader: Callable[[], Any] | None = None,
    fresh_seconds: int = PLATFORM_SAMPLE_FRESH_SECONDS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """采样通道目标：``sampler.<node>.<channel>``。

    连续 ``PLATFORM_SAMPLE_FAILURE_THRESHOLD`` 次已完成采样失败，或距最后可信
    观测严格超过 ``fresh_seconds`` → ``unknown``（§6.3 第 6 行）；恰好等于阈值
    仍算新鲜/未达阈值。没有锚点也必须是 ``unknown``，不能默认健康。
    """

    moment = now or timeutil.utcnow()
    target = str(channel or "").strip()
    if not target:
        return result(
            "sampler", STATUS_UNKNOWN, "source_malformed", moment, {"field": "channel"}
        )
    if reader is not None:
        try:
            payload = reader()
        except Exception as exc:  # noqa: BLE001
            return result(
                "sampler",
                STATUS_UNKNOWN,
                "source_unreadable",
                moment,
                {"error_type": type(exc).__name__},
            )
        if payload is None:
            return result(
                "sampler", STATUS_UNKNOWN, "source_unavailable", moment, {"source": "reader"}
            )
        if not isinstance(payload, Mapping):
            return result(
                "sampler",
                STATUS_UNKNOWN,
                "source_malformed",
                moment,
                {"source": "sampler_state"},
            )
        last_success_at = payload.get("last_success_at", last_success_at)
        failures = payload.get("failures", failures)
    fail_count = _as_int(failures)
    if fail_count is None or fail_count < 0:
        return result(
            "sampler",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"field": "failures"},
        )
    anchor = _coerce_dt(last_success_at) if last_success_at is not None else None
    if last_success_at is not None and anchor is None:
        return result(
            "sampler",
            STATUS_UNKNOWN,
            "source_malformed",
            moment,
            {"field": "last_success_at"},
        )
    age = None if anchor is None else (moment - anchor).total_seconds()
    evidence = {
        "channel": target,
        "last_success_at": _iso(last_success_at),
        "age_seconds": None if age is None else round(float(age), 3),
        "failures": fail_count,
        "fresh_seconds": int(fresh_seconds),
        "failure_threshold": PLATFORM_SAMPLE_FAILURE_THRESHOLD,
    }
    if fail_count >= PLATFORM_SAMPLE_FAILURE_THRESHOLD:
        return result("sampler", STATUS_UNKNOWN, "sampler_failures", moment, evidence)
    if anchor is None:
        return result("sampler", STATUS_UNKNOWN, "sampler_stale", moment, evidence)
    if age is not None and age > fresh_seconds:
        return result("sampler", STATUS_UNKNOWN, "sampler_stale", moment, evidence)
    return result("sampler", STATUS_HEALTHY, REASON_HEALTHY, moment, evidence)


PROBES.update(
    {
        "identity": probe_identity,
        "backup_chain": probe_backup_chain,
        "broker": probe_broker,
        "host_budget": probe_host_budget,
        "sampler": probe_sampler,
    }
)


def probe_for(kind: str) -> Callable[..., dict[str, Any]]:
    """按 kind 取探测入口（``alerts.py`` 目标表用）；未知 kind 抛错。"""

    try:
        return PROBES[kind]
    except KeyError as exc:
        raise TargetProbeError(f"未知目标类型 {kind!r}") from exc


# ── 采样快照（monitor 的对外采样输出） ────────────────────────────────────
def probe_snapshot(
    *,
    facts: Any = None,
    now: datetime | None = None,
    error: BaseException | None = None,
    broker_facts: Any = None,
    sampler_state: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """把一轮事实整理成五类目标的可断言快照。

    形状::

        {"observed_at": iso,
         "source": {status, reason_code, observed_at, evidence},
         "targets": {"identity": [...], "backup_chain": [...], "broker": [...],
                      "host_budget": [...], "sampler": [...]}}

    ``facts is None`` 表示这一轮事实源没读到（``error`` 给出原因）；此时按 kind
    产出 ``unknown``，**不会**因为「没有行」就当作健康。
    """

    moment = now or timeutil.utcnow()
    source_reason = "source_unreadable" if error is not None else "source_not_configured"
    source_evidence: dict[str, Any] = {"source": "platform_facts"}
    if error is not None:
        source_evidence["error_type"] = type(error).__name__

    targets: dict[str, list[dict[str, Any]]] = {
        "identity": [],
        "backup_chain": [],
        "broker": [],
        "host_budget": [],
        "sampler": [],
    }
    sampler_rows = dict(sampler_state or {})

    if facts is None:
        source = _unknown_source(STATUS_UNKNOWN, source_reason, moment, source_evidence)
        targets["backup_chain"].append(
            result("backup_chain", STATUS_UNKNOWN, source_reason, moment, source_evidence)
        )
        targets["broker"].append(
            result("broker", STATUS_UNKNOWN, source_reason, moment, source_evidence)
        )
        for channel, state in sampler_rows.items():
            targets["sampler"].append(
                result(
                    "sampler",
                    STATUS_UNKNOWN,
                    source_reason,
                    moment,
                    {"channel": str(channel)},
                )
            )
        return {"observed_at": _iso(moment) or "", "source": source, "targets": targets}

    rows = facts.get("identity") if isinstance(facts, Mapping) else None
    identity_rows = _rows(rows) if rows is not None else []
    if identity_rows:
        for row in identity_rows:
            node = str(row.get("node_id") or "").strip()
            if node:
                targets["identity"].append(
                    probe_identity(node, facts=[row], now=moment)
                )
    backup_facts = facts.get("backup") if isinstance(facts, Mapping) else None
    targets["backup_chain"].append(
        probe_backup_chain(facts=backup_facts if backup_facts is not None else {}, now=moment)
    )
    host_rows = facts.get("host_budget") if isinstance(facts, Mapping) else None
    host_parsed = _rows(host_rows) if host_rows is not None else []
    if host_parsed:
        for row in host_parsed:
            node = str(row.get("node_id") or "").strip()
            if node:
                targets["host_budget"].append(
                    probe_host_budget(
                        node,
                        facts=[row],
                        resource=str(row.get("resource") or "exec_slots"),
                        now=moment,
                    )
                )
    targets["broker"].append(probe_broker(facts=broker_facts, now=moment))
    for channel, state in sampler_rows.items():
        targets["sampler"].append(
            probe_sampler(
                str(channel),
                last_success_at=state.get("last_success_at"),
                failures=state.get("failures", 0),
                now=moment,
            )
        )
    source = _unknown_source(
        STATUS_HEALTHY,
        REASON_HEALTHY,
        moment,
        {
            "identity_rows": len(identity_rows),
            "host_budget_rows": len(host_parsed),
            "backup_state": (
                str(backup_facts.get("state"))
                if isinstance(backup_facts, Mapping)
                else None
            ),
            "broker": "probed" if broker_facts is not None else "unregistered",
        },
    )
    return {"observed_at": _iso(moment) or "", "source": source, "targets": targets}


__all__ = [
    "COMMON_REASON_CODES",
    "KNOWN_REASON_CODES",
    "PROBES",
    "REASON_CODES",
    "REASON_HEALTHY",
    "STATUSES",
    "STATUS_DEGRADED",
    "STATUS_HEALTHY",
    "STATUS_UNKNOWN",
    "TARGET_KINDS",
    "TargetProbeError",
    "probe_backup_chain",
    "probe_broker",
    "probe_for",
    "probe_host_budget",
    "probe_identity",
    "probe_sampler",
    "probe_snapshot",
    "reason_codes",
    "result",
    "validate_result",
]
