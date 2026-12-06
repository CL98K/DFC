"""§6.3 平台健康「四类目标」的判定层单测（不连库）。

审计缺口 S-17：设计 ``可观测性.md:216-225`` 的首版缺省规则要求覆盖身份、
备份链、broker/主机预算、采样通道，而实现只登记了 dependency / control_service /
node_component / service_log 四类。本文件验证补齐后的四类目标：

* **登记一致**：``write.PLATFORM_RULES`` 与 ``delta.sql`` §12.5 的库内登记表逐条
  一致（任一侧漏改都会红），且 target 形状落在库函数的白名单正则内；
* **登记幂等**：同一观测重复评估只登记/开段一次，不重复注册、不冲掉人工修改；
* **触发与恢复**：每类目标 fault/unknown 的触发条件与 §6.3 的恢复条件（连续两次
  新鲜正向证据）；
* **未知不当 alive**：采样失败/计量缺失只落 ``observation_unknown``，绝不写
  ``healthy``（这是本缺口最危险的错法：把「看不见」写成「活着」）。

设计没给的数值（动作次数、目标 ID 形状、broker 归属）记在
``docs/impl/文档与实现差异.md`` §9.34。
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from dfc.cli import monitor
from dfc.services.monitor import alerts as monitor_alerts
from dfc.services.monitor import write as platform_write

DELTA_SQL = Path(__file__).resolve().parents[2] / "dfc/store/schema/delta.sql"
NODE_ID = "node-abc"
NOW = datetime.now(timezone.utc).replace(microsecond=0)

NEW_RULES = {
    "identity_invalid": ("identity", "fault", ("identity_invalid",)),
    "identity_unobserved": ("identity", "observation_unknown", ("unknown",)),
    "backup_chain_invalid": ("backup_chain", "fault", ("chain_invalid",)),
    "backup_chain_unobserved": ("backup_chain", "observation_unknown", ("unknown",)),
    "host_budget_exceeded": ("host_budget", "fault", ("budget_exceeded",)),
    "host_budget_hard_exceeded": ("host_budget", "fault", ("budget_exceeded",)),
    "host_budget_unobserved": ("host_budget", "observation_unknown", ("unknown",)),
    "sampler_unobserved": ("sampler", "observation_unknown", ("unknown",)),
}


class RecordingWriter:
    """假写者：只记录调用，不连库。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        return {
            "action": "created",
            "id": "alert000000000abc",
            "evidence_revision": kwargs.get("evidence_revision"),
            "occurrence_count": 1,
        }

    def states(self, rule_id: str) -> list[str]:
        return [c["observed_state"] for c in self.calls if c["rule_id"] == rule_id]

    def rules(self) -> list[str]:
        return [c["rule_id"] for c in self.calls]


def make_supervisor(facts_reader: Any = None) -> tuple[monitor.Supervisor, RecordingWriter]:
    writer = RecordingWriter()
    supervisor = monitor.Supervisor(
        node_id=NODE_ID,
        roles=(),
        clock=lambda: 1000.0,
        platform_writer=writer,
        platform_facts_reader=facts_reader,
    )
    return supervisor, writer


def evaluate(
    supervisor: monitor.Supervisor,
    *,
    wall: datetime,
    identity: list[dict[str, Any]] | None = None,
    backup: dict[str, Any] | None = None,
    host_budget: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """按 ``_evaluate_platform_targets`` 的顺序直接驱动四类判定（时间可控）。"""

    records = supervisor._evaluate_identity_targets(identity or [], wall)
    records += supervisor._evaluate_backup_target(backup or {"state": "missing"}, wall)
    records += supervisor._evaluate_host_budget_targets(host_budget or [], wall)
    records += supervisor._evaluate_sampler_channels(wall)
    return records


def age_observations(supervisor: monitor.Supervisor, seconds: int = 200) -> None:
    """把「监护起点」与「采样通道窗口起点」一起往前挪，让 180s 失鲜可复现。"""

    moment = NOW - timedelta(seconds=seconds)
    supervisor._platform_started = moment
    supervisor._sampler_since = {c: moment for c in monitor.SAMPLER_CHANNELS}


def identity_fact(active: int, node_id: str = NODE_ID) -> dict[str, Any]:
    return {"node_id": node_id, "active_identities": active, "total_identities": active}


def budget_fact(
    *, quota: int, running: int, sampled_at: datetime | None = NOW
) -> dict[str, Any]:
    return {
        "node_id": NODE_ID,
        "resource": platform_write.HOST_BUDGET_RESOURCE_EXEC_SLOTS,
        "quota": quota,
        "running": running,
        "sampled_at": sampled_at,
    }


# ── 1. 规则登记：Python 侧与 delta.sql 逐条一致 ──────────────────────────


def test_new_rules_declared_in_python_and_sql() -> None:
    sql = DELTA_SQL.read_text(encoding="utf-8")
    declared = {
        line.split("'")[1]
        for line in sql.splitlines()
        if line.strip().startswith(("IF p_rule_id = ", "ELSIF p_rule_id = "))
    }
    assert declared == set(platform_write.PLATFORM_RULES), (
        "delta.sql §12.5 登记表与 PLATFORM_RULES 不一致"
    )
    for rule_id, (kind, condition, states) in NEW_RULES.items():
        rule = platform_write.PLATFORM_RULES[rule_id]
        assert rule["target_kind"] == kind, rule_id
        assert rule["condition"] == condition, rule_id
        assert rule["observed_states"] == states, rule_id
        assert rule["severity"] in ("warning", "critical"), rule_id
    # 规则集合变了 → 版本必须升（旧段不被新规则复用）；v3 只登记 broker，未推进监测代次
    assert (platform_write.PLATFORM_RULE_VERSION, platform_write.PLATFORM_MONITORING_REVISION) == (3, 2)


def test_targets_match_sql_whitelist_shape() -> None:
    pattern = re.compile(
        r"^(host_budget|identity|backup_chain|sampler)\.[a-z0-9][a-z0-9._:-]{0,199}$"
    )
    targets = [
        platform_write.identity_target(NODE_ID),
        platform_write.backup_chain_target(),
        platform_write.host_budget_target(NODE_ID),
        platform_write.sampler_target(NODE_ID, "dependency_probe"),
    ]
    for target in targets:
        assert pattern.match(target), target
        assert len(target) <= 200
    # 未登记的通道/单位一律拒绝，避免同一目标被写成多个 id
    with pytest.raises(ValueError):
        platform_write.sampler_target(NODE_ID, "made_up")
    with pytest.raises(ValueError):
        platform_write.host_budget_target(NODE_ID, "disk_mb")
    with pytest.raises(ValueError):
        platform_write.identity_target("not-a-node")


# ── 2. 登记幂等：同一观测重复评估只开一段 ────────────────────────────────


@pytest.mark.parametrize(
    ("label", "rule_id", "drive"),
    [
        ("identity", "identity_invalid", "identity"),
        ("backup_chain", "backup_chain_invalid", "backup"),
        ("host_budget", "host_budget_exceeded", "budget"),
        ("sampler", "sampler_unobserved", "sampler"),
    ],
)
def test_each_new_target_registers_idempotently(
    label: str, rule_id: str, drive: str
) -> None:
    supervisor, writer = make_supervisor()
    if drive == "sampler":
        # 通道从启用起就失鲜：只要没有一次成功观测，180s 后即 unknown
        age_observations(supervisor)
        for _ in range(3):
            supervisor._evaluate_sampler_channels(NOW)
    else:
        for _ in range(3):
            evaluate(
                supervisor,
                wall=NOW,
                identity=[identity_fact(0)] if drive == "identity" else None,
                backup={"state": "stale"} if drive == "backup" else None,
                host_budget=(
                    [budget_fact(quota=3, running=5)] if drive == "budget" else None
                ),
            )
    if drive == "sampler":
        # 三个采样通道各开一段：每通道只登记一次，跨轮重复评估不重复注册
        sampler_calls = [c for c in writer.calls if c["rule_id"] == rule_id]
        assert len(sampler_calls) == len(monitor.SAMPLER_CHANNELS)
        assert {c["target_id"] for c in sampler_calls} == {
            monitor.sampler_target(NODE_ID, channel)
            for channel in monitor.SAMPLER_CHANNELS
        }
        assert writer.states(rule_id) == ["unknown"] * len(monitor.SAMPLER_CHANNELS), (
            f"{label}: 重复评估必须只登记一次（幂等）"
        )
        return
    assert writer.states(rule_id) == [platform_write.PLATFORM_RULES[rule_id]["observed_states"][0]], (
        f"{label}: 重复评估必须只登记一次（幂等）"
    )


# ── 3. 触发 + 恢复（§6.3 连续两次新鲜正向才收口） ────────────────────────


def test_identity_fault_then_recovers_on_two_fresh_positives() -> None:
    supervisor, writer = make_supervisor()
    evaluate(supervisor, wall=NOW, identity=[identity_fact(0)])
    assert writer.states("identity_invalid") == ["identity_invalid"]

    # 一次正向不够：不自行解除 fault
    evaluate(supervisor, wall=NOW + timedelta(seconds=5), identity=[identity_fact(1)])
    assert writer.states("identity_invalid") == ["identity_invalid"]
    evaluate(supervisor, wall=NOW + timedelta(seconds=10), identity=[identity_fact(1)])
    assert writer.states("identity_invalid") == ["identity_invalid", "healthy"]


def test_backup_chain_fault_then_recovers() -> None:
    supervisor, writer = make_supervisor()
    evaluate(supervisor, wall=NOW, backup={"state": "stale"})
    assert writer.states("backup_chain_invalid") == ["chain_invalid"]
    evaluate(supervisor, wall=NOW + timedelta(seconds=5), backup={"state": "ok"})
    assert writer.states("backup_chain_invalid") == ["chain_invalid"]
    evaluate(supervisor, wall=NOW + timedelta(seconds=10), backup={"state": "ok"})
    assert writer.states("backup_chain_invalid") == ["chain_invalid", "healthy"]


def test_host_budget_needs_three_exceeds_then_recovers() -> None:
    supervisor, writer = make_supervisor()
    for _ in range(2):
        evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=5)])
    assert writer.states("host_budget_exceeded") == [], "两次超限不报（连续 3 次才 warning）"
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=5)])
    assert writer.states("host_budget_exceeded") == ["budget_exceeded"]
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=1)])
    assert writer.states("host_budget_exceeded") == ["budget_exceeded"]
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=1)])
    assert writer.states("host_budget_exceeded") == ["budget_exceeded", "healthy"]


def test_host_budget_hard_limit_is_immediate_critical() -> None:
    supervisor, writer = make_supervisor()
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=3)])
    assert writer.states("host_budget_hard_exceeded") == ["budget_exceeded"]
    assert platform_write.PLATFORM_RULES["host_budget_hard_exceeded"]["severity"] == "critical"
    # 硬预算恢复也要连续两次低于阈值
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=2)])
    assert writer.states("host_budget_hard_exceeded") == ["budget_exceeded"]
    evaluate(supervisor, wall=NOW, host_budget=[budget_fact(quota=3, running=2)])
    assert writer.states("host_budget_hard_exceeded") == ["budget_exceeded", "healthy"]


def test_sampler_channel_stale_then_two_fresh_successes_recover() -> None:
    supervisor, writer = make_supervisor()
    age_observations(supervisor)
    channel = monitor.PLATFORM_SAMPLER_DEPENDENCY_CHANNEL
    target = monitor.sampler_target(NODE_ID, channel)

    def states() -> list[str]:
        """三条通道各自独立成段，这里只断言依赖探测通道。"""

        return [
            c["observed_state"]
            for c in writer.calls
            if c["rule_id"] == "sampler_unobserved" and c["target_id"] == target
        ]

    supervisor._evaluate_sampler_channels(NOW)
    assert states() == ["unknown"]

    supervisor._sampler_success(channel, NOW)
    supervisor._evaluate_sampler_channels(NOW)
    assert states() == ["unknown"], "一次新鲜观测不恢复"
    supervisor._sampler_success(channel, NOW + timedelta(seconds=5))
    supervisor._evaluate_sampler_channels(NOW + timedelta(seconds=5))
    assert states() == ["unknown", "healthy"]


# ── 4. 未知状态不许写成 alive ────────────────────────────────────────────


def test_budget_without_measurement_is_unknown_not_alive() -> None:
    supervisor, writer = make_supervisor()
    age_observations(supervisor)
    # 计量缺失（sampled_at 为空）：不当 0，也不当健康
    evaluate(
        supervisor,
        wall=NOW,
        host_budget=[budget_fact(quota=3, running=0, sampled_at=None)],
    )
    assert writer.states("host_budget_unobserved") == ["unknown"]
    assert writer.states("host_budget_exceeded") == []
    assert "healthy" not in writer.states("host_budget_unobserved")


def test_backup_missing_is_never_reported_as_chain_invalid_or_healthy() -> None:
    supervisor, writer = make_supervisor()
    age_observations(supervisor)
    evaluate(supervisor, wall=NOW, backup={"state": "missing"})
    assert writer.states("backup_chain_unobserved") == ["unknown"]
    assert writer.states("backup_chain_invalid") == []


def test_failed_facts_sample_marks_known_targets_unknown_only() -> None:
    def boom(_dsn: str, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("读事实失败")

    supervisor, writer = make_supervisor(facts_reader=boom)
    age_observations(supervisor)
    supervisor._platform_known["identity"] = {("identity", platform_write.identity_target(NODE_ID))}
    supervisor._platform_known["backup_chain"] = {
        ("backup_chain", platform_write.backup_chain_target())
    }
    supervisor._platform_known["host_budget"] = {
        ("host_budget", platform_write.host_budget_target(NODE_ID))
    }
    supervisor._evaluate_platform_targets()

    assert writer.states("identity_unobserved") == ["unknown"]
    assert writer.states("backup_chain_unobserved") == ["unknown"]
    assert writer.states("host_budget_unobserved") == ["unknown"]
    for state in writer.states("identity_invalid") + writer.states("backup_chain_invalid"):
        assert state != "healthy"
    assert all(state == "unknown" for state in writer.states("sampler_unobserved"))


def test_unknown_rules_use_observation_unknown_condition() -> None:
    # 闭集校验在 dfc/services/system/alerts.py（normalize_platform_health），
    # 四类目标必须已在闭集内，unknown 规则只允许写 unknown/healthy。
    from dfc.services.system import alerts as system_alerts

    for rule_id, (kind, condition, states) in NEW_RULES.items():
        assert kind in system_alerts.PLATFORM_TARGET_KINDS
        for state in states:
            assert state in system_alerts.PLATFORM_OBSERVED_STATES
        if condition != "observation_unknown":
            continue
        # 生产端只允许 unknown（alerts 的既有不变式），sampling_failed 不写
        assert platform_write.PLATFORM_RULES[rule_id]["observed_states"] == ("unknown",)
