"""平台健康告警的数据库强制边界（`state_domain=platform_health`）。

判定权威：`docs/design/接口契约.md:1944`「平台健康告警裁决（2026-12-03）」的
「数据库边界」段——唯一身份是六元组、active 身份字段必填、advisory lock 不能替代
约束、重复写冲突按相同身份重读、应用层声称只写 platform_health 不代替数据库隔离。

本文件锁四件事（都直接打在库上，不经过 API）：

1. `uq_alert_platform_health_active` 让同六元身份不可能有两行 active；
2. `dfc_monitor` 对 `dfc_alert` **没有任何表权限**（SELECT/INSERT/UPDATE/DELETE 全被
   拒），只持有受限函数的 EXECUTE；
3. 函数只做登记过的开段/续写/收口，拒绝未登记规则、错配目标、带 DSN 形状的文案；
4. 业务告警对 monitor 不可见、也不被函数改写；同身份重投只有一行 active，
   `evidence_revision` 跨重连不回退。

授权夹具等价于 `deploy/pg/dfc_monitor_role.sql` §1–§3 的最小集合：测试库不能假设
部署脚本跑过，所以由夹具显式收敛，避免用例依赖本机历史状态。
"""

from __future__ import annotations

from typing import Iterator

import pytest
import psycopg

from dfc.services.monitor import write as platform_write

ALERT_SQL = "SELECT id, condition_state, condition, observed_state, evidence_json FROM dfc_alert"

ALERT_WRITE_SIG = (
    "public.dfc_platform_health_alert_write(text, integer, text, text, text, text,"
    " text, integer, bigint, text, text, text, text, timestamptz)"
)


def _snapshot_monitor_acl(dsn: str) -> dict[str, object]:
    """快照 `dfc_monitor` 在 public 下的显式授权，外加 PUBLIC 对告警函数的 EXECUTE。

    审计 T11：旧夹具 REVOKE/GRANT 完不还原，跑完把测试库的全局 ACL 改掉，后面的用例
    与共享实例都跟着漂。这里只快照**本夹具会动的那些权限**（`dfc_monitor` 的
    schema/表/函数授权、PUBLIC 对告警函数的 EXECUTE），不动别人的授权，收尾时按快照
    逐项还原，再重新快照比对。
    """

    snap: dict[str, object] = {
        "role_exists": False,
        "schema": frozenset(),
        "tables": {},
        "functions": {},
        "public_execute": False,
    }
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT oid FROM pg_roles WHERE rolname = 'dfc_monitor'").fetchone()
        snap["role_exists"] = row is not None
        if row is not None:
            role_oid = row[0]
            snap["schema"] = frozenset(
                item[0]
                for item in conn.execute(
                    "SELECT a.privilege_type FROM pg_namespace n"
                    " CROSS JOIN LATERAL aclexplode("
                    "coalesce(n.nspacl, acldefault('n', n.nspowner))) a"
                    " WHERE n.nspname = 'public' AND a.grantee = %s",
                    (role_oid,),
                )
            )
            tables: dict[str, frozenset] = {}
            for obj, priv in conn.execute(
                "SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname),"
                " a.privilege_type FROM pg_class c"
                " JOIN pg_namespace n ON n.oid = c.relnamespace"
                " CROSS JOIN LATERAL aclexplode(coalesce(c.relacl, acldefault("
                "CASE WHEN c.relkind = 'S' THEN 's'::\"char\" ELSE 'r'::\"char\" END, c.relowner))) a"
                " WHERE n.nspname = 'public' AND a.grantee = %s",
                (role_oid,),
            ):
                tables.setdefault(obj, set()).add(priv)
            snap["tables"] = {obj: frozenset(privs) for obj, privs in tables.items()}
            functions: dict[str, frozenset] = {}
            for obj, priv in conn.execute(
                "SELECT quote_ident(n.nspname) || '.' || quote_ident(p.proname) || '('"
                " || pg_get_function_identity_arguments(p.oid) || ')', a.privilege_type"
                " FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace"
                " CROSS JOIN LATERAL aclexplode("
                "coalesce(p.proacl, acldefault('f', p.proowner))) a"
                " WHERE n.nspname = 'public' AND a.grantee = %s",
                (role_oid,),
            ):
                functions.setdefault(obj, set()).add(priv)
            snap["functions"] = {obj: frozenset(privs) for obj, privs in functions.items()}
        snap["public_execute"] = bool(
            conn.execute(
                "SELECT EXISTS (SELECT 1 FROM pg_proc p"
                " CROSS JOIN LATERAL aclexplode("
                "coalesce(p.proacl, acldefault('f', p.proowner))) a"
                " WHERE p.oid = %s::regprocedure AND a.grantee = 0"
                " AND a.privilege_type = 'EXECUTE')",
                (ALERT_WRITE_SIG,),
            ).fetchone()[0]
        )
    return snap


def _restore_monitor_acl(dsn: str, baseline: dict[str, object]) -> None:
    """把 `dfc_monitor` 与 PUBLIC 的授权按基线逐项还原（只碰本夹具动过的权限）。"""

    current = _snapshot_monitor_acl(dsn)
    with psycopg.connect(dsn, autocommit=True) as conn:
        # 角色本身不删：同库上可能还有别的用例并行引用它；角色零授权时行为等价于不存在。
        if current["schema"] != baseline["schema"]:
            conn.execute("REVOKE ALL ON SCHEMA public FROM dfc_monitor")
            for priv in sorted(baseline["schema"]):
                conn.execute(f"GRANT {priv} ON SCHEMA public TO dfc_monitor")
        for obj in sorted(set(current["tables"]) | set(baseline["tables"])):
            want = baseline["tables"].get(obj, frozenset())
            if current["tables"].get(obj, frozenset()) == want:
                continue
            conn.execute(f"REVOKE ALL ON TABLE {obj} FROM dfc_monitor")
            for priv in sorted(want):
                conn.execute(f"GRANT {priv} ON TABLE {obj} TO dfc_monitor")
        for obj in sorted(set(current["functions"]) | set(baseline["functions"])):
            want = baseline["functions"].get(obj, frozenset())
            if current["functions"].get(obj, frozenset()) == want:
                continue
            conn.execute(f"REVOKE ALL ON FUNCTION {obj} FROM dfc_monitor")
            for priv in sorted(want):
                conn.execute(f"GRANT {priv} ON FUNCTION {obj} TO dfc_monitor")
        if current["public_execute"] != baseline["public_execute"]:
            if baseline["public_execute"]:
                conn.execute(f"GRANT ALL ON FUNCTION {ALERT_WRITE_SIG} TO PUBLIC")
            else:
                conn.execute(f"REVOKE ALL ON FUNCTION {ALERT_WRITE_SIG} FROM PUBLIC")


@pytest.fixture
def monitor_role(migrated_dsn: str) -> Iterator[str]:
    """确保 `dfc_monitor` 存在且收敛到「无 dfc_alert 表权限、仅函数 EXECUTE」。

    收尾（finally）按基线还原全局 ACL 并断言还原后的快照与基线逐项相等——审计 T11
    要求的不只是「还原」，还要证明确实回到了基线。
    """

    baseline = _snapshot_monitor_acl(migrated_dsn)
    with psycopg.connect(migrated_dsn, autocommit=True) as conn:
        conn.execute(
            "DO $$ BEGIN"
            " IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dfc_monitor') THEN"
            "   CREATE ROLE dfc_monitor LOGIN;"
            " END IF;"
            "END $$;"
        )
        conn.execute("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM dfc_monitor")
        conn.execute("REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM dfc_monitor")
        conn.execute("REVOKE ALL ON SCHEMA public FROM dfc_monitor")
        conn.execute("REVOKE ALL ON TABLE public.dfc_alert FROM dfc_monitor")
        conn.execute(f"REVOKE ALL ON FUNCTION {ALERT_WRITE_SIG} FROM PUBLIC")
        conn.execute("GRANT USAGE ON SCHEMA public TO dfc_monitor")
        conn.execute(f"GRANT EXECUTE ON FUNCTION {ALERT_WRITE_SIG} TO dfc_monitor")
        # 测试库上 `migrated_dsn` 只在 manifest 变化时才重建对象，数据会跨用例残留；
        # 与 conftest 的 `_truncate_all` 同一口径，先清空告警表再断言「唯一段」。
        conn.execute("TRUNCATE public.dfc_alert CASCADE")
    try:
        yield migrated_dsn
    finally:
        _restore_monitor_acl(migrated_dsn, baseline)
        assert _snapshot_monitor_acl(migrated_dsn) == baseline, "收尾未把全局 ACL 还原到基线"


def _platform_rows(dsn: str) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return list(
            conn.execute(
                ALERT_SQL
                + " WHERE state_domain = 'platform_health' ORDER BY ts, id"
            ).fetchall()
        )


def _insert_active(dsn: str, alert_id: str, *, rule_id: str = "dependency_unavailable",
                   target_kind: str = "dependency", target_id: str = "postgresql",
                   condition: str = "fault", observed_state: str = "unavailable",
                   role: str | None = None) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " condition_state, resource_kind, resource_id, component, role,"
            " state_domain, target_kind, target_id, rule_id, rule_version, condition,"
            " observed_state, monitoring_revision, last_seen_at, safe_message)"
            " VALUES (%s, 'critical', %s, 't', %s, now(), 'open', 'platform', 'active',"
            " 'platform_health', %s, 'dfc-monitor', %s, 'platform_health', %s, %s, %s, 1,"
            " %s, %s, 1, now(), 'm')",
            (
                alert_id, f"platform.{rule_id}", target_id, target_id, role,
                target_kind, target_id, rule_id, condition, observed_state,
            ),
        )


def test_unique_index_rejects_second_active_segment(migrated_dsn: str) -> None:
    """同六元身份的第二行 active 被部分唯一索引拒绝（直接插表也不行）。"""

    _insert_active(migrated_dsn, "alert0000000000a1")
    with pytest.raises(psycopg.errors.UniqueViolation) as excinfo:
        _insert_active(migrated_dsn, "alert0000000000a2")
    assert excinfo.value.diag.constraint_name == "uq_alert_platform_health_active"


def test_monitor_has_no_alert_table_privilege(monitor_role: str) -> None:
    """monitor 角色对 dfc_alert：SELECT/INSERT/UPDATE/DELETE 全部被拒。"""

    with psycopg.connect(monitor_role, autocommit=True) as conn:
        for statement in (
            "SELECT count(*) FROM public.dfc_alert",
            "UPDATE public.dfc_alert SET status = 'acked'",
            "DELETE FROM public.dfc_alert",
        ):
            conn.execute("SET ROLE dfc_monitor")
            try:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(statement)
            finally:
                conn.execute("RESET ROLE")
        conn.execute("SET ROLE dfc_monitor")
        try:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(
                    "INSERT INTO public.dfc_alert (id, level, type, title, target, ts,"
                    " status, scope, condition_state, resource_kind, resource_id,"
                    " state_domain, target_kind, target_id, rule_id, rule_version,"
                    " condition, observed_state, monitoring_revision, last_seen_at)"
                    " VALUES ('alert0000000000b1','critical','platform.x','t','x', now(),"
                    " 'open','platform','active','platform_health','x','platform_health',"
                    " 'dependency','x','dependency_unavailable',1,'fault','unavailable',1,"
                    " now())"
                )
        finally:
            conn.execute("RESET ROLE")


def test_monitor_writes_only_through_the_function(monitor_role: str) -> None:
    """作为 dfc_monitor：函数可开段，表仍不可读（写入成功与不可见同时成立）。"""

    with psycopg.connect(monitor_role, autocommit=True) as conn:
        conn.execute("SET ROLE dfc_monitor")
        try:
            result = conn.execute(
                "SELECT public.dfc_platform_health_alert_write("
                "p_rule_id => 'dependency_unavailable', p_rule_version => 1,"
                " p_condition => 'fault', p_target_kind => 'dependency',"
                " p_target_id => 'postgresql', p_control_role => NULL,"
                " p_observed_state => 'unavailable', p_monitoring_revision => 1,"
                " p_evidence_revision => 1, p_level => 'critical',"
                " p_title => '平台依赖不可用：postgresql',"
                " p_safe_message => 'm', p_alert_id => 'alert0000000000c1',"
                " p_observed_at => now()) AS result"
            ).fetchone()[0]
            assert result["action"] == "created", result
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute("SELECT count(*) FROM public.dfc_alert")
        finally:
            conn.execute("RESET ROLE")

    rows = _platform_rows(monitor_role)
    assert [row[0] for row in rows] == ["alert0000000000c1"], rows


def test_function_rejects_unregistered_rule_and_mismatched_target(
    monitor_role: str,
) -> None:
    """登记表是闭集：未登记规则、role 与 target_kind 错配、DSN 形状文案都被拒。"""

    def call(conn, **overrides):
        values = {
            "p_rule_id": "dependency_unavailable",
            "p_rule_version": 1,
            "p_condition": "fault",
            "p_target_kind": "dependency",
            "p_target_id": "postgresql",
            "p_control_role": None,
            "p_observed_state": "unavailable",
            "p_monitoring_revision": 1,
            "p_evidence_revision": 1,
            "p_level": "critical",
            "p_title": "平台依赖不可用：postgresql",
            "p_safe_message": "m",
            "p_alert_id": "alert0000000000d1",
            "p_observed_at": None,  # 函数内 COALESCE 成 now()
        }
        values.update(overrides)
        params = ", ".join(f"{name} => %({name})s" for name in values)
        return conn.execute(
            "SELECT public.dfc_platform_health_alert_write(" + params + ") AS result",
            values,
        ).fetchone()[0]

    with psycopg.connect(monitor_role, autocommit=True) as conn:
        for overrides in (
            {"p_rule_id": "unregistered_rule"},
            {"p_control_role": "api"},  # dependency 不该带 role
            {"p_target_kind": "control_service", "p_target_id": "control_service.api",
             "p_control_role": "api"},
            {"p_level": ""},
            {"p_title": "平台依赖不可用：postgresql://u:p@h/db"},
            {"p_safe_message": "password=secret"},
            {"p_alert_id": "alert-x"},
            {"p_condition": "observation_unknown"},
            {"p_monitoring_revision": 0},
        ):
            with pytest.raises(psycopg.errors.Error):
                call(conn, **overrides)
    assert _platform_rows(monitor_role) == []


def test_business_alert_untouched_by_platform_write(monitor_role: str) -> None:
    """业务告警对函数写入不产生影响：ACK 列、条件状态都保持原样。"""

    with psycopg.connect(monitor_role, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " condition_state, resource_kind, resource_id, state_domain,"
            " acked_at, acked_by) VALUES ('alert0000000000e1','critical','node.offline','t',"
            " 'node-1', now(), 'acked', 'platform', 'active', 'node', 'node-1',"
            " 'node_health', now(), 'admin')"
        )

    platform_write.write_platform_health(
        monitor_role,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=1,
    )
    with psycopg.connect(monitor_role) as conn:
        row = conn.execute(
            "SELECT status, acked_by, condition_state FROM dfc_alert WHERE id = 'alert0000000000e1'"
        ).fetchone()
    assert row == ("acked", "admin", "active"), row


def test_same_identity_replay_keeps_single_active_segment(
    monitor_role: str,
) -> None:
    """同身份重投/旧证据：只有一行 active、occurrence_count 不涨。"""

    first = platform_write.write_platform_health(
        monitor_role,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=5,
    )
    assert first["action"] == "created", first
    replay = platform_write.write_platform_health(
        monitor_role,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=5,
    )
    assert replay["action"] == "suppressed", replay
    assert replay["occurrence_count"] == first["occurrence_count"], replay
    rows = _platform_rows(monitor_role)
    assert len(rows) == 1, rows
    assert rows[0][1] == "active", rows


def test_healthy_closes_segment_and_releases_identity(monitor_role: str) -> None:
    """恢复收口后唯一索引释放同一身份：下一次故障是新段、修订号不回退。"""

    platform_write.write_platform_health(
        monitor_role,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=9,
    )
    resolved = platform_write.write_platform_health(
        monitor_role, rule_id="dependency_unavailable", observed_state="healthy"
    )
    assert resolved["action"] == "resolved", resolved
    again = platform_write.write_platform_health(
        monitor_role,
        rule_id="dependency_unavailable",
        observed_state="unavailable",
        evidence_revision=1,
    )
    assert again["action"] == "created", again
    assert again["evidence_revision"] == 10, again
    states = [row[1] for row in _platform_rows(monitor_role)]
    assert states == ["resolved", "active"], states


def test_monitor_role_cannot_see_business_alerts(monitor_role: str) -> None:
    """monitor 看不到任何业务告警：表权限为零（与规则/函数无关的结构性隔离）。"""

    with psycopg.connect(monitor_role, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " condition_state, resource_kind, resource_id, state_domain)"
            " VALUES ('alert0000000000f1','critical','node.offline','t','node-1', now(),"
            " 'open','workspace','active','node','node-1','node_health')"
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SET ROLE dfc_monitor")
            try:
                conn.execute("SELECT count(*) FROM public.dfc_alert")
            finally:
                conn.execute("RESET ROLE")

