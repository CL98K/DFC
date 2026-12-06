"""broker 预算规则登记（差异文档第 42 条 / 可观测性 §6.3 第 5 行）。

闭合的是「规则登记 → 库内白名单 → 受限写入口」三处一致，不是「broker 已被监测」：
monitor 侧没有可信 broker 事实源（``facts.py`` 不读 broker、库内没有预算表），
所以本文件**只**断言登记与拒绝路径，不伪造容量事实。

判据来自 ``docs/design/可观测性.md:216-258`` §6.3 第 5 行与接口 §9.15：
同口径连续 3 次超限是 warning、明确写入拒绝/硬预算耗尽立即 critical、
能力未部署或计量缺失是独立 unknown 规则（不当 0），三者不共用段。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dfc.services.monitor import write as platform_write
from dfc.services.system import alerts as alerts_service

ROOT = Path(__file__).resolve().parents[2]
DELTA_SQL = ROOT / "dfc" / "store" / "schema" / "delta.sql"

#: 三条登记规则的期望语义（§6.3 第 5 行）：rule_id → (severity, condition, states)。
EXPECTED = {
    "broker_budget_exceeded": ("warning", "fault", ("budget_exceeded",)),
    "broker_budget_hard_exceeded": ("critical", "fault", ("budget_exceeded",)),
    "broker_unobserved": ("warning", "observation_unknown", ("unknown",)),
}

#: 库函数白名单的规则分支：``ELSIF p_rule_id = '...' THEN`` 紧跟 kind/condition/states。
_DECL_RE = re.compile(
    r"(?:IF|ELSIF) p_rule_id = '(?P<rule>[a-z0-9_]+)' THEN\n"
    r"(?P<body>(?:[ \t]*--[^\n]*\n)*)"
    r"[ \t]*v_kind := '(?P<kind>[a-z_]+)';\n"
    r"[ \t]*v_condition := '(?P<condition>[a-z_]+)';\n"
    r"[ \t]*v_states := ARRAY\[(?P<states>[^\]]*)\];"
)


def _declared_rules(sql: str) -> dict[str, dict[str, object]]:
    """解析 §12.5 里登记的 (rule_id → kind/condition/states)。"""

    rules: dict[str, dict[str, object]] = {}
    for match in _DECL_RE.finditer(sql):
        rules[match.group("rule")] = {
            "kind": match.group("kind"),
            "condition": match.group("condition"),
            "states": tuple(re.findall(r"'([a-z_]+)'", match.group("states"))),
        }
    return rules


def test_broker_rules_are_registered_with_section_6_3_semantics() -> None:
    assert platform_write.BROKER_RULE_IDS == tuple(EXPECTED)
    for rule_id, (severity, condition, states) in EXPECTED.items():
        rule = platform_write.PLATFORM_RULES[rule_id]
        assert rule["target_kind"] == "broker", rule_id
        assert rule["severity"] == severity, rule_id
        assert rule["condition"] == condition, rule_id
        assert tuple(rule["observed_states"]) == states, rule_id
        assert "{target}" in str(rule["title"]), rule_id


def test_broker_rules_use_only_closed_vocabulary() -> None:
    for rule_id in platform_write.BROKER_RULE_IDS:
        rule = platform_write.PLATFORM_RULES[rule_id]
        assert set(rule["observed_states"]) <= set(alerts_service.PLATFORM_OBSERVED_STATES)
        assert rule["condition"] in alerts_service.PLATFORM_CONDITIONS
        assert rule["severity"] in ("critical", "warning")
        assert "broker" in alerts_service.PLATFORM_TARGET_KINDS


def test_capacity_fault_and_observation_unknown_do_not_share_rules() -> None:
    """§6.3：容量 fault 与观测缺失必须用不同规则，否则会互相收口。"""

    capacity = {
        rule_id
        for rule_id in platform_write.BROKER_RULE_IDS
        if platform_write.PLATFORM_RULES[rule_id]["condition"] == "fault"
    }
    unknown = {
        rule_id
        for rule_id in platform_write.BROKER_RULE_IDS
        if platform_write.PLATFORM_RULES[rule_id]["condition"] == "observation_unknown"
    }
    assert capacity == {"broker_budget_exceeded", "broker_budget_hard_exceeded"}
    assert unknown == {"broker_unobserved"}
    assert not capacity & unknown


def test_alerts_probe_registry_matches_broker_rules() -> None:
    """`alerts.PLATFORM_TARGET_PROBE_RULES` 是 §6.3 的登记视图，必须与登记表同源。"""

    derived = tuple(
        rule_id
        for rule_id, rule in platform_write.PLATFORM_RULES.items()
        if rule["target_kind"] == "broker"
    )
    assert alerts_service.PLATFORM_TARGET_PROBE_RULES["broker"] == derived
    assert derived == platform_write.BROKER_RULE_IDS


def test_sql_whitelist_matches_python_registry() -> None:
    """库内白名单（唯一落库边界）与 Python 登记逐条一致：kind/condition/状态集合。"""

    declared = _declared_rules(DELTA_SQL.read_text(encoding="utf-8"))
    for rule_id, (severity, condition, states) in EXPECTED.items():
        entry = declared.get(rule_id)
        assert entry is not None, f"delta.sql §12.5 未登记 {rule_id}"
        assert entry["kind"] == "broker", rule_id
        assert entry["condition"] == condition, rule_id
        # 库函数的 v_states 还要带 healthy（正向证据用来收口 active 段）。
        assert tuple(entry["states"]) == (*states, "healthy"), rule_id
    # 全量登记集仍与 Python 侧相同（本文件只加 broker，不改别人）。
    assert set(declared) == set(platform_write.PLATFORM_RULES)


def test_sql_registers_single_broker_budget_target() -> None:
    """库内只接受唯一登记维度 ``broker.primary``，不接受调用方自造 target。"""

    sql = DELTA_SQL.read_text(encoding="utf-8")
    assert "v_target := 'broker.primary';" in sql
    assert "(host_budget|identity|backup_chain|sampler|broker)" in sql


def test_broker_target_helper_is_a_fixed_registered_id() -> None:
    assert platform_write.BROKER_TARGET_ID == "broker.primary"
    assert platform_write.broker_target() == "broker.primary"
    assert platform_write.broker_target("primary") == "broker.primary"
    with pytest.raises(ValueError, match="未登记的 broker 预算维度"):
        platform_write.broker_target("streams")


def test_restricted_entry_rejects_unregistered_broker_target_before_connecting() -> None:
    """受限写入口在连库**之前**就拒绝未登记目标（DSN 故意不可用）。"""

    with pytest.raises(ValueError, match="未登记的 broker 预算目标"):
        platform_write.write_platform_health(
            "postgresql://dfc:dfc@127.0.0.1:1/dfc_absent",
            rule_id="broker_budget_exceeded",
            observed_state="budget_exceeded",
            target_id="broker.other",
        )


def test_restricted_entry_rejects_stale_rule_version() -> None:
    with pytest.raises(ValueError, match="登记版本"):
        platform_write.write_platform_health(
            "postgresql://dfc:dfc@127.0.0.1:1/dfc_absent",
            rule_id="broker_budget_exceeded",
            observed_state="budget_exceeded",
            target_id=platform_write.BROKER_TARGET_ID,
            rule_version=2,
        )


def test_restricted_entry_rejects_unregistered_observed_state() -> None:
    """unknown 规则不接受容量事实；容量规则也不接受 unknown（两侧都被拒）。"""

    with pytest.raises(ValueError, match="observed_state 只能是 unknown 或 healthy"):
        platform_write.write_platform_health(
            "postgresql://dfc:dfc@127.0.0.1:1/dfc_absent",
            rule_id="broker_unobserved",
            observed_state="budget_exceeded",
            target_id=platform_write.BROKER_TARGET_ID,
        )
    with pytest.raises(ValueError, match="不接受 observed_state"):
        platform_write.write_platform_health(
            "postgresql://dfc:dfc@127.0.0.1:1/dfc_absent",
            rule_id="broker_budget_exceeded",
            observed_state="unknown",
            target_id=platform_write.BROKER_TARGET_ID,
        )


def test_normalize_platform_health_accepts_broker_rules() -> None:
    for rule_id, (severity, condition, states) in EXPECTED.items():
        fields = alerts_service.normalize_platform_health(
            target_kind="broker",
            target_id=platform_write.BROKER_TARGET_ID,
            rule_id=rule_id,
            rule_version=platform_write.PLATFORM_RULE_VERSION,
            condition=condition,
            observed_state=states[0],
            monitoring_revision=platform_write.PLATFORM_MONITORING_REVISION,
        )
        assert fields["target_kind"] == "broker"
        assert fields["target_id"] == "broker.primary"
        assert fields["condition"] == condition
        assert fields["role"] is None


def test_normalize_platform_health_rejects_broker_role_and_state_mixups() -> None:
    with pytest.raises(ValueError, match="只有 target_kind=control_service 才允许 role"):
        alerts_service.normalize_platform_health(
            target_kind="broker",
            target_id=platform_write.BROKER_TARGET_ID,
            rule_id="broker_budget_exceeded",
            rule_version=platform_write.PLATFORM_RULE_VERSION,
            condition="fault",
            observed_state="budget_exceeded",
            monitoring_revision=platform_write.PLATFORM_MONITORING_REVISION,
            control_role="api",
        )
    # 观测缺失规则不能写容量事实（否则 unknown 段会被当成故障段收口）。
    with pytest.raises(ValueError, match="observed_state 只能是 unknown 或 healthy"):
        alerts_service.normalize_platform_health(
            target_kind="broker",
            target_id=platform_write.BROKER_TARGET_ID,
            rule_id="broker_unobserved",
            rule_version=platform_write.PLATFORM_RULE_VERSION,
            condition="observation_unknown",
            observed_state="budget_exceeded",
            monitoring_revision=platform_write.PLATFORM_MONITORING_REVISION,
        )


def test_rule_version_bumped_without_rebasing_monitoring_revision() -> None:
    """v3 只登记 broker 规则：没有新观测进库，故不推进监测代次（旧段不强制收口）。"""

    assert platform_write.PLATFORM_RULE_VERSION == 3
    assert platform_write.PLATFORM_MONITORING_REVISION == 2
