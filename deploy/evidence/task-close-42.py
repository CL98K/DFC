"""差异文档第 42 条：本机 PG 无 broker 配额表时，broker_budget 规则是否按设计产出 unknown。

真实动作：
1) 真库查 to_regclass()，证明没有 broker 配额表（也没有任何名字里带 broker 的表）。
2) 调真实 read_platform_facts(dsn) 取一轮平台事实，证明返回的键里没有 broker。
3) 调真实 probe_snapshot(facts=...) / probe_broker()，证明 broker 目标落 unknown +
   broker_no_trusted_source，而不是静默 healthy/通过。
4) 调真实 normalize_platform_health() 证明 broker_unobserved 这条 unknown 规则能按
   闭集形状落库（condition=observation_unknown + observed_state=unknown），并且拒收
   「observation_unknown 却写 healthy 以外的其他状态」的伪造。
"""

from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

DSN = os.environ.get(
    "DFC_DB_DSN", "postgresql://postgres:111111@127.0.0.1:5432/dfc"
)


def part_a():
    """真库：找不到 broker 配额表。"""
    import psycopg

    print("== A. 真库 to_regclass 检查 ==")
    print(f"dsn={DSN}")
    with psycopg.connect(DSN, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for name in (
                "dfc_broker_quota",
                "dfc_broker_budget",
                "dfc_broker_usage",
                "broker_quota",
                "broker_budget",
            ):
                cur.execute("SELECT to_regclass(%s)::text", (name,))
                print(f"to_regclass({name!r}) = {cur.fetchone()[0]!r}")
            cur.execute(
                "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') "
                "AND (c.relname ILIKE %s OR c.relname ILIKE %s) ORDER BY 1",
                ("%broker%", "%quota%"),
            )
            rows = [r[0] for r in cur.fetchall()]
            print(f"名字含 broker 或 quota 的普通表/分区表 = {rows}")


def part_b():
    """真实取一轮平台事实：没有 broker 键。"""
    from dfc.services.monitor.facts import read_platform_facts

    print("\n== B. 真实 read_platform_facts(dsn) ==")
    facts = read_platform_facts(DSN)
    print(f"返回键 = {sorted(facts.keys())}")
    print(f"'broker' in facts = {'broker' in facts}")
    for key in ("identity", "host_budget"):
        value = facts.get(key)
        print(f"{key}: type={type(value).__name__} len={len(value) if hasattr(value, '__len__') else 'n/a'}")
    print(f"backup: {json.dumps(facts.get('backup'), ensure_ascii=False, default=str)[:300]}")
    return facts


def part_c(facts):
    """真实 probe_snapshot：broker 落 unknown。"""
    from dfc.services.monitor.write import SAMPLER_CHANNELS
    from dfc.services.system import alert_targets as at

    print("\n== C. 真实 probe_snapshot(facts=...) ==")
    snap = at.probe_snapshot(
        facts=facts,
        sampler_state={
            ch: {"last_success_at": None, "failures": 0} for ch in SAMPLER_CHANNELS
        },
    )
    print(f"source = {json.dumps(snap['source'], ensure_ascii=False, default=str)}")
    broker = snap["targets"]["broker"]
    print(f"targets.broker = {json.dumps(broker, ensure_ascii=False, default=str)}")
    verdict = (
        broker
        and broker[0].get("status") == "unknown"
        and broker[0].get("reason_code") == "broker_no_trusted_source"
    )
    print(f"判定 broker=unknown/broker_no_trusted_source → {bool(verdict)}")

    print("\n-- 直接调用 probe_broker() 无事实源 --")
    print(json.dumps(at.probe_broker(), ensure_ascii=False, default=str))
    print("-- probe_for('broker') 是同一个入口 --")
    print(f"probe_for('broker') is probe_broker → {at.probe_for('broker') is at.probe_broker}")
    print("-- 有事实但计量缺失 → broker_metering_missing（不是 0） --")
    print(
        json.dumps(
            at.probe_broker(facts={"used": None, "quota": None, "unit": None}),
            ensure_ascii=False,
            default=str,
        )
    )
    print("-- 有真实配额且未超限才 healthy --")
    print(
        json.dumps(
            at.probe_broker(facts={"used": 3, "quota": 100, "unit": "MB"}),
            ensure_ascii=False,
            default=str,
        )
    )


def part_d():
    """broker_unobserved 能按闭集落库；伪造 healthy 被拒。"""
    from dfc.services.system.alerts import normalize_platform_health

    print("\n== D. normalize_platform_health 闭集校验 ==")
    ok = normalize_platform_health(
        target_kind="broker",
        target_id="broker.primary",
        rule_id="broker_unobserved",
        rule_version=3,
        condition="observation_unknown",
        observed_state="unknown",
        monitoring_revision=2,
    )
    print(f"合法写入 = {json.dumps(ok, ensure_ascii=False)}")
    # 设计：condition=observation_unknown 只接受 unknown / healthy 两个状态。
    # healthy 是「观测恢复、收口活动段」的信号（alerts.py:635-645 注释），不是伪造健康，
    # 因此它必须放行；其它任何状态（如 degraded）必须拒绝。
    from dfc.services.system.alerts import normalize_platform_health as _n

    try:
        healthy = _n(
            target_kind="broker",
            target_id="broker.primary",
            rule_id="broker_unobserved",
            rule_version=3,
            condition="observation_unknown",
            observed_state="healthy",
            monitoring_revision=2,
        )
        print(f"condition=observation_unknown + state=healthy → 按设计放行（收口活动段）：{healthy['observed_state']}")
    except ValueError as exc:
        print(f"condition=observation_unknown + state=healthy → 拒绝：{exc}")
    for bad_state in ("degraded", "budget_exceeded"):
        try:
            _n(
                target_kind="broker",
                target_id="broker.primary",
                rule_id="broker_budget_exceeded",
                rule_version=3,
                condition="observation_unknown",
                observed_state=bad_state,
                monitoring_revision=2,
            )
            print(f"condition=observation_unknown + state={bad_state} → 竟然通过（不应）")
        except ValueError as exc:
            print(f"condition=observation_unknown + state={bad_state} → 拒绝：{exc}")


def main():
    part_a()
    facts = part_b()
    part_c(facts)
    part_d()
    print("\nEXIT=0")


if __name__ == "__main__":
    main()
    sys.exit(0)
