"""§6.3 平台健康「四类目标」的落库集成（真实 PostgreSQL）。

审计缺口 S-17 补齐后，身份 / 备份链 / 主机预算 / 采样通道四类目标必须真能
登记进 `dfc_alert`（`state_domain=platform_health`），且：

1. 登记幂等：同 `evidence_revision` 重投只续写同一 active 段，不新增行；
2. 恢复收口：`healthy` 把同一段收成 `resolved` / `condition_recovered`；
3. 未知不改写 alive：`observation_unknown` 段只落 `unknown`，不写 `healthy`。

判定权威：`docs/design/可观测性.md:210-231` §6.3；库函数
`dfc/store/schema/delta.sql` 的 `public.dfc_platform_health_alert_write`。
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from psycopg.rows import dict_row

from dfc.services.monitor import write as platform_write

#: （rule_id, observed_state, target_id, target_kind）
CASES = [
    ("identity_invalid", "identity_invalid", "identity.node-abc", "identity"),
    ("identity_unobserved", "unknown", "identity.node-abc", "identity"),
    ("backup_chain_invalid", "chain_invalid", "backup_chain.primary", "backup_chain"),
    ("backup_chain_unobserved", "unknown", "backup_chain.primary", "backup_chain"),
    ("host_budget_exceeded", "budget_exceeded", "host_budget.node-abc.exec_slots", "host_budget"),
    (
        "host_budget_hard_exceeded",
        "budget_exceeded",
        "host_budget.node-abc.exec_slots",
        "host_budget",
    ),
    ("host_budget_unobserved", "unknown", "host_budget.node-abc.exec_slots", "host_budget"),
    (
        "sampler_unobserved",
        "unknown",
        "sampler.node-abc.dependency_probe",
        "sampler",
    ),
]


def _rows(dsn: str, rule_id: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, autocommit=True, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT type, target_kind, target_id, rule_id, rule_version,
                   "condition", observed_state, condition_state, resolution_reason,
                   evidence_json, status, scope
              FROM dfc_alert
             WHERE state_domain = 'platform_health' AND rule_id = %s
             ORDER BY ts
            """,
            (rule_id,),
        ).fetchall()


@pytest.mark.parametrize(("rule_id", "state", "target_id", "kind"), CASES)
def test_rule_registers_resolves_and_stays_single_segment(
    api_db: str, rule_id: str, state: str, target_id: str, kind: str
) -> None:
    first = platform_write.write_platform_health(
        api_db, rule_id=rule_id, observed_state=state, target_id=target_id, evidence_revision=1
    )
    assert first["action"] == "created", f"{rule_id}: 首投必须开段"

    # 幂等：同修订重投只续写同一段，不新增行、不涨计数（库函数 suppressed 分支）
    again = platform_write.write_platform_health(
        api_db, rule_id=rule_id, observed_state=state, target_id=target_id, evidence_revision=1
    )
    assert again["action"] == "suppressed", f"{rule_id}: 同修订重投不得再开段"

    rows = _rows(api_db, rule_id)
    assert len(rows) == 1, f"{rule_id}: 必须只有一段 active"
    row = rows[0]
    assert row["type"] == f"platform.{rule_id}"
    assert row["target_kind"] == kind
    assert row["target_id"] == target_id
    assert row["condition_state"] == "active"
    assert row["scope"] == "platform"
    assert row["evidence_json"]["occurrence_count"] == 1, (
        f"{rule_id}: 同修订重投不涨 occurrence_count"
    )
    expected_condition = "observation_unknown" if state == "unknown" else "fault"
    assert row["condition"] == expected_condition

    # 乱序旧证据（更小 revision）只推进 last_seen_at，不覆盖观测、不涨计数
    platform_write.write_platform_health(
        api_db, rule_id=rule_id, observed_state=state, target_id=target_id, evidence_revision=0
    )
    after = _rows(api_db, rule_id)
    assert len(after) == 1
    assert after[0]["evidence_json"]["occurrence_count"] == 1
    assert after[0]["observed_state"] == state

    # 恢复：healthy 把同一段收口（不删行、不新开段）
    resolved = platform_write.write_platform_health(
        api_db, rule_id=rule_id, observed_state="healthy", target_id=target_id, evidence_revision=2
    )
    assert resolved["action"] == "resolved", f"{rule_id}: 恢复必须收口同一段"

    rows = _rows(api_db, rule_id)
    assert len(rows) == 1
    assert rows[0]["condition_state"] == "resolved"
    assert rows[0]["observed_state"] == "healthy"
    assert rows[0]["resolution_reason"] == "condition_recovered"


@pytest.mark.parametrize(("rule_id", "state", "target_id", "kind"), CASES)
def test_unknown_segment_never_writes_healthy_state(
    api_db: str, rule_id: str, state: str, target_id: str, kind: str
) -> None:
    """观测缺失只能落 unknown：落库行的 observed_state 绝不为 healthy。"""

    if state != "unknown":
        pytest.skip("只对 observation_unknown 规则有意义")
    platform_write.write_platform_health(
        api_db, rule_id=rule_id, observed_state="unknown", target_id=target_id, evidence_revision=1
    )
    rows = _rows(api_db, rule_id)
    assert rows and all(row["observed_state"] == "unknown" for row in rows)


def test_target_shape_is_validated_before_sql(api_db: str) -> None:
    """target 形状不合法必须在客户端就拒绝（不落库、不污染闭集）。"""

    with pytest.raises(ValueError):
        platform_write.write_platform_health(
            api_db,
            rule_id="identity_invalid",
            observed_state="identity_invalid",
            target_id="node-abc",  # 缺 identity. 前缀
        )
    with pytest.raises(ValueError):
        platform_write.write_platform_health(
            api_db,
            rule_id="host_budget_exceeded",
            observed_state="budget_exceeded",
            target_id="host_budget.node-abc.mem_mb",  # 非登记的计量单位
        )
    with pytest.raises(ValueError):
        platform_write.write_platform_health(
            api_db,
            rule_id="sampler_unobserved",
            observed_state="unknown",
            target_id="sampler.node-abc.unknown_channel",  # 非登记通道
        )


def test_rule_version_and_monitoring_revision_bumped(api_db: str) -> None:
    """新规则必须带 (2, 2) 版本，老实例用 (1, 1) 写不进新目标。"""

    platform_write.write_platform_health(
        api_db,
        rule_id="backup_chain_invalid",
        observed_state="chain_invalid",
        target_id="backup_chain.primary",
    )
    row = _rows(api_db, "backup_chain_invalid")[0]
    assert row["rule_version"] == platform_write.PLATFORM_RULE_VERSION == 2

    with pytest.raises(ValueError):
        platform_write.write_platform_health(
            api_db,
            rule_id="backup_chain_invalid",
            observed_state="chain_invalid",
            target_id="backup_chain.primary",
            rule_version=1,
        )
