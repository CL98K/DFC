"""组件状态两个只读端点（契约 §9.17.2 / §9.17.4）。

钉住的口径：

1. 两个 GET **纯读**：只折算 ``dfc_component_status`` 里已有的最新事实，
   不扫描主机、不写回、不刷新 ``received_at``/``evidence_revision``。
2. 固定登记范围：控制端 5 个服务（缺失也回 unknown 占位）、节点端固定
   worker/report/nats 三项。
3. 读侧降级：年龄 >180s 的 valid 样本必须降成 ``unknown/stale``，但
   ``observed_at`` 保留；``exited`` 是终态，不因年龄变成 unknown。
4. 权限：``/services/status`` 走 ``overview`` 固定只读政策（AUDITOR 不可读，
   403 的 data 只含 module_id）；``/nodes/{id}/components/status`` 走 ``node``
   模块只读政策，节点不存在一律 404 ``node.not_found``。
"""

from __future__ import annotations

import psycopg

import support

from dfc.services.system import self_status
from dfc.services.system.components import NODE_COMPONENTS, SERVICE_COMPONENTS
from dfc.store.pg import Database

NODE_ID = "nd_t6_components"
UNKNOWN_NODE = "nd_t6_missing"

PLATFORM_SERVICE = "dfc-api"
STALE_SERVICE = "dfc-scheduler"
EXITED_SERVICE = "dfc-resource"


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _seed_rows() -> list[tuple[str, tuple]]:
    """一条新鲜、一条陈旧、一条已退出，再留两个占位（dfc-node / dfc-monitor）。"""
    return [
        (
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, process_quality,"
            " process_quality_reason, process_sampled_at, install_dir, os, arch,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), 'valid', NULL, now(),"
            " '/opt/dfc/t6', 'linux', 'amd64',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (NODE_ID, "worker-t6", "10.0.0.71"),
        ),
        # 新鲜的控制服务：60s 内，valid + alive/ready。
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('service', %s, NULL, 'inst-api-1', 'alive', 'ready',"
            " now() - interval '60 seconds', now(), now() - interval '60 seconds',"
            " 'systemd', 'valid', NULL, 'ok', 11)",
            (PLATFORM_SERVICE,),
        ),
        # 陈旧样本：年龄 400s，读侧必须降级为 unknown/stale。
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('service', %s, NULL, 'inst-sched-1', 'alive', 'ready',"
            " now() - interval '400 seconds', now(), now() - interval '400 seconds',"
            " 'systemd', 'valid', NULL, 'ok', 12)",
            (STALE_SERVICE,),
        ),
        # 已退出是终态事实：即便样本很老也不冒充 unknown。
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('service', %s, NULL, 'inst-res-1', 'exited', 'not_ready',"
            " now() - interval '400 seconds', now(), now() - interval '400 seconds',"
            " 'systemd', 'valid', NULL, 'exited', 13)",
            (EXITED_SERVICE,),
        ),
        # 节点端：worker 新鲜；report 没上报（unknown）；nats 陈旧。
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('node', 'worker', %s, 'inst-worker-1', 'alive', 'ready',"
            " now() - interval '30 seconds', now(), now() - interval '30 seconds',"
            " 'process', 'valid', NULL, 'ok', 21)",
            (NODE_ID,),
        ),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('node', 'report', %s, NULL, 'unknown', 'unknown', NULL, now(), NULL,"
            " 'none', 'unknown', '尚未收到节点上报', 'not_reported', 22)",
            (NODE_ID,),
        ),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('node', 'nats', %s, 'inst-nats-1', 'alive', 'ready',"
            " now() - interval '400 seconds', now(), now() - interval '400 seconds',"
            " 'process', 'valid', NULL, 'ok', 23)",
            (NODE_ID,),
        ),
    ]


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _create_user(api: support.Api, admin: str, account: str, *, role: str = "normal"):
    password = "Passw0rd#2026"
    created = await api.create_user(admin, account, role=role, password=password)
    assert created.status == 201, created.raw
    return await api.login_token(account, password)


def _rows_state(dsn: str) -> list[tuple]:
    """取组件表的「可变列」，用于证明读接口没有写回。"""
    with psycopg.connect(dsn) as conn:
        return list(
            conn.execute(
                "SELECT scope, component, node_id, liveness, readiness, observed_at,"
                " received_at, last_seen_at, evidence_source, quality, quality_reason,"
                " reason_code, evidence_revision FROM dfc_component_status"
                " ORDER BY scope, component"
            ).fetchall()
        )


def test_service_status_shape_and_degradation(api_db: str) -> None:
    """5 个服务按固定顺序返回；陈旧降级、退出保终态、缺失给占位。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get("/services/status", token=admin)
        assert resp.status == 200, resp.raw
        items = resp.data["items"]
        assert [item["component"] for item in items] == list(SERVICE_COMPONENTS), items
        by_name = {item["component"]: item for item in items}

        fresh = by_name[PLATFORM_SERVICE]
        assert fresh["instance_id"] == "inst-api-1", fresh
        assert (fresh["liveness"], fresh["readiness"]) == ("alive", "ready"), fresh
        assert fresh["quality"] == "valid" and fresh["stale"] is False, fresh
        assert 50 <= fresh["age_sec"] <= 120, fresh
        assert fresh["observed_at"] and fresh["received_at"] and fresh["last_seen_at"], fresh
        assert fresh["evidence_source"] == "systemd", fresh

        stale = by_name[STALE_SERVICE]
        # 读侧降级：不冒充当前状态，也不丢观测时刻。
        assert (stale["liveness"], stale["readiness"]) == ("unknown", "unknown"), stale
        assert (stale["quality"], stale["reason_code"]) == ("unknown", "stale"), stale
        assert stale["stale"] is True and stale["age_sec"] > 180, stale
        assert stale["observed_at"] is not None, stale

        exited = by_name[EXITED_SERVICE]
        assert exited["liveness"] == "exited", exited
        assert exited["readiness"] == "not_ready", exited
        assert exited["quality"] == "valid" and exited["stale"] is False, exited

        missing = by_name["dfc-monitor"]
        assert missing["evidence_source"] == "none", missing
        assert missing["quality"] == "unknown", missing
        assert missing["reason_code"] == "not_collected", missing
        assert missing["evidence_revision"] == 0 and missing["observed_at"] is None, missing

        # 服务端 revision 只取 scope=service 的行（11/12/13 的最大值）。
        assert resp.data["snapshot_revision"] == 13, resp.data

    _seed(api_db, _seed_rows())
    _run(api_db, _scenario)


def test_service_status_is_pure_read(api_db: str) -> None:
    """两个 GET 只读：调用前后组件表逐列不变。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        before = _rows_state(api_db)
        first = await api.get("/services/status", token=admin)
        assert first.status == 200, first.raw
        second = await api.get("/services/status", token=admin)
        assert second.status == 200, second.raw
        third = await api.get(f"/nodes/{NODE_ID}/components/status", token=admin)
        assert third.status == 200, third.raw
        after = _rows_state(api_db)
        assert after == before, (before, after)
        assert first.data == second.data, (first.data, second.data)

    _seed(api_db, _seed_rows())
    _run(api_db, _scenario)


def test_service_status_permission_shape(api_db: str) -> None:
    """overview 固定只读：AUDITOR 不可读；normal 有 overview 布尔可读。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        auditor = await _create_user(api, admin, "t6_comp_auditor", role="auditor")
        normal = await _create_user(api, admin, "t6_comp_normal", role="normal")

        denied = await api.get("/services/status", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw
        assert denied.data == {"module_id": "overview"}, denied.data

        allowed = await api.get("/services/status", token=normal)
        assert allowed.status == 200, allowed.raw

    _seed(api_db, _seed_rows())
    _run(api_db, _scenario)


def test_node_components_shape_and_permission(api_db: str) -> None:
    """节点端固定 3 项；AUDITOR 无 node 政策 → 403；未知节点 → 404。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        auditor = await _create_user(api, admin, "t6_node_auditor", role="auditor")
        normal = await _create_user(api, admin, "t6_node_normal", role="normal")

        resp = await api.get(f"/nodes/{NODE_ID}/components/status", token=admin)
        assert resp.status == 200, resp.raw
        items = resp.data["items"]
        assert [item["component"] for item in items] == list(NODE_COMPONENTS), items
        assert all(item["node_id"] == NODE_ID for item in items), items
        by_name = {item["component"]: item for item in items}
        assert (by_name["worker"]["liveness"], by_name["worker"]["readiness"]) == (
            "alive",
            "ready",
        ), by_name["worker"]
        assert by_name["report"]["reason_code"] == "not_reported", by_name["report"]
        assert by_name["nats"]["stale"] is True, by_name["nats"]
        assert resp.data["snapshot_revision"] == 23, resp.data

        # normal 默认持有 node 模块（与 NodeDetail 同口径），可读只读状态。
        assert (await api.get(f"/nodes/{NODE_ID}/components/status", token=normal)).status == 200

        denied = await api.get(f"/nodes/{NODE_ID}/components/status", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.data == {"module_id": "node"}, denied.data

        missing = await api.get(f"/nodes/{UNKNOWN_NODE}/components/status", token=admin)
        assert missing.status == 404, missing.raw
        assert missing.err == "node.not_found", missing.raw

    _seed(api_db, _seed_rows())
    _run(api_db, _scenario)


# ── 自报写入的身份守卫（§9.17.4「只有明确针对该创建身份的退出事实才 exited」）──
#
# 自报是控制服务存活/就绪的事实来源（`self_status.write_status`，与 `dfc/cli/monitor.py`
# 的 `_COMPONENT_SELF_UPSERT` 同一张表）。这里的两个用例钉住跨实例的乱序口径：
# 老进程优雅关闭写 `exited` 可能晚于新实例启动，绝不能把还活着的当前实例写成「已退出」。


def _component_row(dsn: str, component: str) -> dict:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT instance_id, liveness, readiness, reason_code, evidence_revision"
            " FROM public.dfc_component_status WHERE scope = 'service' AND component = %s",
            (component,),
        ).fetchone()
    assert row is not None, component
    keys = ("instance_id", "liveness", "readiness", "reason_code", "evidence_revision")
    return dict(zip(keys, row))


def test_late_exit_from_old_instance_does_not_clobber_current(api_db: str) -> None:
    """旧实例迟到的 `exited` 不改写当前实例的 `alive`（读侧也就不会误报已退出）。"""

    async def _scenario() -> None:
        db = Database(api_db, name="t6-instance-guard", min_size=1, max_size=1)
        await db.open()
        try:
            await self_status.write_status(
                db, PLATFORM_SERVICE, instance="api@h:100", liveness="alive", readiness="ready"
            )
            await self_status.write_status(
                db, PLATFORM_SERVICE, instance="api@h:200", liveness="alive", readiness="ready"
            )
            before = _component_row(api_db, PLATFORM_SERVICE)
            # 老进程（100）比新实例（200）晚才写完关闭事实。
            await self_status.write_status(
                db,
                PLATFORM_SERVICE,
                instance="api@h:100",
                liveness="exited",
                readiness="unknown",
                reason_code="graceful_stop",
            )
            return before, _component_row(api_db, PLATFORM_SERVICE)
        finally:
            await db.close()

    before, after = support.run(_scenario)
    assert before["instance_id"] == "api@h:200", before
    assert after == before, after


def test_same_instance_exit_applies_and_restart_clears_it(api_db: str) -> None:
    """同一实例的退出事实要落地；新实例启动后的 `alive` 再把终态改回存活。"""

    async def _scenario() -> None:
        db = Database(api_db, name="t6-instance-exit", min_size=1, max_size=1)
        await db.open()
        try:
            await self_status.write_status(
                db, PLATFORM_SERVICE, instance="api@h:100", liveness="alive", readiness="ready"
            )
            await self_status.write_status(
                db,
                PLATFORM_SERVICE,
                instance="api@h:100",
                liveness="exited",
                readiness="unknown",
                reason_code="graceful_stop",
            )
            exited = _component_row(api_db, PLATFORM_SERVICE)
            await self_status.write_status(
                db, PLATFORM_SERVICE, instance="api@h:300", liveness="alive", readiness="ready"
            )
            return exited, _component_row(api_db, PLATFORM_SERVICE)
        finally:
            await db.close()

    exited, revived = support.run(_scenario)
    assert (exited["instance_id"], exited["liveness"], exited["readiness"]) == (
        "api@h:100",
        "exited",
        "unknown",
    ), exited
    assert exited["reason_code"] == "graceful_stop", exited
    assert (revived["instance_id"], revived["liveness"], revived["readiness"]) == (
        "api@h:300",
        "alive",
        "ready",
    ), revived
    assert revived["evidence_revision"] > exited["evidence_revision"], revived
