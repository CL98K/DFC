"""系统状态页专属只读端点（契约 §9.17.2）。

钉住的口径：

1. ``GET /api/v1/system-status/services`` 与 ``GET /api/v1/nodes/{id}/components/status``
   之外新增的两条端点，DTO 与 ``/services/status``、``/nodes/{id}/components/status``
   **完全相同**（同字段集、同 ``snapshot_revision``），只是授权口径不同。
2. 授权**只核** ``service_log`` 模块：不叠加 ``SUPER`` / ``overview`` / ``node``。
   因此把 ``normal`` 的 ``service_log`` 打开、同时关掉 ``overview``/``node`` 后，
   新端点仍 200，而旧端点 403（``data.module_id`` 分别是 ``overview``/``node``）。
3. 纯读：两次 GET 前后 ``dfc_component_status`` 的行数与 ``received_at`` 一字不差。
4. 节点不存在/已删/已退役仍 404 ``node.not_found``。

注：``normal`` 授予 ``service_log`` 依赖并行任务 task-18（perm/accounts 解除保留），
本文件不绕过权限矩阵、不改 perm.py。
"""

from __future__ import annotations

import psycopg

import support

from dfc.services.system.components import NODE_COMPONENTS, SERVICE_COMPONENTS

NODE_ID = "nd_t19_status"
DELETED_NODE = "nd_t19_deleted"
RETIRED_NODE = "nd_t19_retired"
UNKNOWN_NODE = "nd_t19_missing"

PLATFORM_SERVICE = "dfc-api"
EXITED_SERVICE = "dfc-resource"


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _node_insert(node_id: str, *, status: str = "online", ip: str):
    sql = (
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, process_quality,"
        " process_quality_reason, process_sampled_at, install_dir, os, arch,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, now(), 'valid', NULL, now(),"
        " '/opt/dfc/t19', 'linux', 'amd64',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
    )
    return (sql, (node_id, node_id, ip, status))


_ADMIN_ID_SQL = "(SELECT id FROM dfc_user WHERE account = 'admin')"


def _retired_node_insert(node_id: str, *, ip: str):
    """逻辑退役行：`ck_node_legacy_retirement` 要求凭据为空、停调度、三键同非空。"""
    sql = (
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, process_quality,"
        " process_quality_reason, process_sampled_at, scheduling_disabled, os, arch,"
        " legacy_retired_at, legacy_retired_by, legacy_retirement_reason)"
        " VALUES (%s, %s, %s, 'lost', now(), 'valid', NULL, now(), TRUE, 'linux', 'amd64',"
        " now(), " + _ADMIN_ID_SQL + ", '契约 §9.17.2 用例：已退役')"
    )
    return (sql, (node_id, node_id, ip))


def _delete_intent(node_id: str, operation_id: str):
    """已删节点还要一条删除意图：组合外键 (id, delete_operation_id) + 墓碑三约束。"""
    return (
        "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision,"
        " created_at, expected_control_revision, finished_at, host_identity)"
        " VALUES (%s, %s, 'uninstall', 'succeeded', " + _ADMIN_ID_SQL + ", 1, now(), 1,"
        " now(), %s::jsonb)",
        (operation_id, node_id, '{"node_id": "%s"}' % node_id),
    )


def _tombstone(node_id: str, operation_id: str):
    return (
        "UPDATE dfc_node SET deleted_at = now(), deleted_by = " + _ADMIN_ID_SQL + ","
        " delete_operation_id = %s, status = 'lost', scheduling_disabled = TRUE"
        " WHERE id = %s",
        (operation_id, node_id),
    )


def _seed_rows() -> list[tuple[str, tuple]]:
    """一个活节点 + 已删/已退役墓碑；控制服务一条新鲜、一条终态退出。"""
    return [
        _node_insert(NODE_ID, ip="10.0.19.1"),
        _node_insert(DELETED_NODE, status="lost", ip="10.0.19.2"),
        _delete_intent(DELETED_NODE, "op_t19_deleted"),
        _tombstone(DELETED_NODE, "op_t19_deleted"),
        _retired_node_insert(RETIRED_NODE, ip="10.0.19.3"),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('service', %s, NULL, 'inst-api-1', 'alive', 'ready',"
            " now() - interval '45 seconds', now(), now() - interval '45 seconds',"
            " 'systemd', 'valid', NULL, 'ok', 31)",
            (PLATFORM_SERVICE,),
        ),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('service', %s, NULL, 'inst-res-1', 'exited', 'not_ready',"
            " now() - interval '300 seconds', now(), now() - interval '300 seconds',"
            " 'systemd', 'valid', NULL, 'exited', 32)",
            (EXITED_SERVICE,),
        ),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('node', 'worker', %s, 'inst-worker-1', 'alive', 'ready',"
            " now() - interval '20 seconds', now(), now() - interval '20 seconds',"
            " 'process', 'valid', NULL, 'ok', 33)",
            (NODE_ID,),
        ),
        (
            "INSERT INTO dfc_component_status (scope, component, node_id, instance_id,"
            " liveness, readiness, observed_at, received_at, last_seen_at, evidence_source,"
            " quality, quality_reason, reason_code, evidence_revision)"
            " VALUES ('node', 'nats', %s, 'inst-nats-1', 'alive', 'ready',"
            " now() - interval '400 seconds', now(), now() - interval '400 seconds',"
            " 'process', 'valid', NULL, 'ok', 34)",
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


def _items_without_age(payload: dict) -> list[dict]:
    return [{key: value for key, value in item.items() if key != "age_sec"} for item in payload["items"]]


def test_system_status_services_matches_old_dto(api_db: str) -> None:
    """SUPER：新端点与 ``/services/status`` 同字段集、同 ``snapshot_revision``。"""
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        new = await api.get("/system-status/services", token=admin)
        old = await api.get("/services/status", token=admin)
        assert new.status == 200, new.raw
        assert old.status == 200, old.raw
        assert [item["component"] for item in new.data["items"]] == list(SERVICE_COMPONENTS)
        assert len(new.data["items"]) == 5
        # 同字段集：逐项键集合一致，且整份 DTO 除 age_sec（两次请求间的秒级漂移）外相同。
        for new_item, old_item in zip(new.data["items"], old.data["items"]):
            assert set(new_item) == set(old_item), (new_item, old_item)
        assert _items_without_age(new.data) == _items_without_age(old.data)
        assert new.data["snapshot_revision"] == old.data["snapshot_revision"] == 32
        assert set(new.data) == set(old.data) == {"items", "snapshot_revision"}

    _run(dsn, _scenario)


def test_system_status_node_matches_old_dto(api_db: str) -> None:
    """SUPER：节点端点同 DTO；不存在/已删/已退役一律 404 ``node.not_found``。"""
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        new = await api.get(f"/system-status/nodes/{NODE_ID}", token=admin)
        old = await api.get(f"/nodes/{NODE_ID}/components/status", token=admin)
        assert new.status == 200, new.raw
        assert old.status == 200, old.raw
        assert [item["component"] for item in new.data["items"]] == list(NODE_COMPONENTS)
        for new_item, old_item in zip(new.data["items"], old.data["items"]):
            assert set(new_item) == set(old_item), (new_item, old_item)
        assert _items_without_age(new.data) == _items_without_age(old.data)
        assert new.data["snapshot_revision"] == old.data["snapshot_revision"] == 34
        assert set(new.data) == set(old.data) == {"items", "snapshot_revision"}

        for node_id in (UNKNOWN_NODE, DELETED_NODE, RETIRED_NODE):
            resp = await api.get(f"/system-status/nodes/{node_id}", token=admin)
            assert resp.status == 404, (node_id, resp.raw)
            assert resp.err == "node.not_found", resp.raw

    _run(dsn, _scenario)


def test_system_status_requires_service_log_for_normal(api_db: str) -> None:
    """normal 未授予 ``service_log``：两条新端点都 403，data 只含 module_id=service_log。"""
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        normal = await _create_user(api, admin, "t19_normal_denied")
        for path in ("/system-status/services", f"/system-status/nodes/{NODE_ID}"):
            resp = await api.get(path, token=normal)
            assert resp.status == 403, (path, resp.raw)
            assert resp.data == {"module_id": "service_log"}, (path, resp.data)

    _run(dsn, _scenario)


def test_system_status_grants_only_service_log(api_db: str) -> None:
    """normal 只打开 ``service_log``（关掉 overview/node）：新端点 200、旧端点 403。

    依赖 task-18 解除 ``service_log`` 的保留限制；未落地时 PUT 会 403
    ``perm.reserved_action``，此处直接失败并暴露待联调项（不静默跳过）。
    """
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        normal = await _create_user(api, admin, "t19_normal_granted")

        current = await api.get("/permissions", token=admin)
        assert current.status == 200, current.raw
        roles = {role["key"]: role for role in current.data["roles"]}
        modules = dict(roles["normal"]["modules"])
        modules["service_log"] = True
        modules["overview"] = False
        modules["node"] = False
        saved = await api.put(
            "/permissions/normal",
            token=admin,
            body={
                "modules": modules,
                "expected_permission_revision": current.data["permission_revision"],
            },
        )
        assert saved.status == 200, saved.raw
        assert saved.data["modules"]["service_log"] is True, saved.data

        services = await api.get("/system-status/services", token=normal)
        assert services.status == 200, services.raw
        assert [item["component"] for item in services.data["items"]] == list(SERVICE_COMPONENTS)

        node = await api.get(f"/system-status/nodes/{NODE_ID}", token=normal)
        assert node.status == 200, node.raw
        assert [item["component"] for item in node.data["items"]] == list(NODE_COMPONENTS)

        # 只核 service_log：旧端点一个都不放行，且各自报自己的模块。
        old_services = await api.get("/services/status", token=normal)
        assert old_services.status == 403, old_services.raw
        assert old_services.data == {"module_id": "overview"}, old_services.data
        old_node = await api.get(f"/nodes/{NODE_ID}/components/status", token=normal)
        assert old_node.status == 403, old_node.raw
        assert old_node.data == {"module_id": "node"}, old_node.data

    _run(dsn, _scenario)


def test_system_status_auditor_forbidden(api_db: str) -> None:
    """AUDITOR 默认没有 ``service_log``：两条新端点 403，data.module_id=service_log。"""
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        auditor = await _create_user(api, admin, "t19_auditor", role="auditor")
        for path in ("/system-status/services", f"/system-status/nodes/{NODE_ID}"):
            resp = await api.get(path, token=auditor)
            assert resp.status == 403, (path, resp.raw)
            assert resp.data == {"module_id": "service_log"}, (path, resp.data)

    _run(dsn, _scenario)


def test_system_status_requires_token(api_db: str) -> None:
    """无 token：两条新端点 401。"""
    dsn = api_db
    _seed(dsn, _seed_rows())

    async def _scenario(api: support.Api) -> None:
        for path in ("/system-status/services", f"/system-status/nodes/{NODE_ID}"):
            resp = await api.get(path)
            assert resp.status == 401, (path, resp.raw)
            assert resp.err == "auth.required", resp.raw

    _run(dsn, _scenario)


def test_system_status_is_pure_read(api_db: str) -> None:
    """GET 前后 ``dfc_component_status`` 行数与 ``received_at`` 完全不变。"""
    dsn = api_db
    _seed(dsn, _seed_rows())
    before = _rows_state(dsn)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        for _ in range(2):
            assert (await api.get("/system-status/services", token=admin)).status == 200
            assert (
                await api.get(f"/system-status/nodes/{NODE_ID}", token=admin)
            ).status == 200

    _run(dsn, _scenario)
    assert _rows_state(dsn) == before
