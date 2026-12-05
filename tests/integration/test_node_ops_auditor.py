"""节点诊断读接口的授权口径（契约 :566-567、:1302、:1312 + §9.9.1）。

`/nodes/{id}/processes` 是只读诊断入口，契约把授权写成「**对应模块授权者只读**」
——判据是 `perm.can_platform(user, "node")`，不是固定角色白名单。历史实现曾用
`NODE_OPS_ROLES = ("super","auditor")` 白名单，把 auditor 当成合法主体，与契约冲突：
AUDITOR 出厂只持有 `audit` 模块，没有 `node` 模块，按「模块授权者」口径应当 403。

旧 `/nodes/{id}/logs` 已按 `docs/design/接口契约.md:1338`/`:2007` 下线：它不再是
「只核 service_log 的下载闸门」，而是**未登记路径**——任何角色都拿 404
`common.route_not_found`，节点日志只走 §9.17 的 `/nodes/{id}/runtime-logs`。

本文件钉住改判后的形状：

1. 持有 `node` 模块（super、normal）读 processes → 200；旧 logs 对三方一律 404；
2. 出厂 normal 没有 node 模块时读 processes → 403，data 只带 `module_id == "node"`；
3. 只开 service_log、没有 node 的自定义角色读 processes 仍 403（不因日志授权外溢）；
4. AUDITOR 的 processes 报 node；旧 logs 404 与角色无关；quota 的写权限没有被放宽
   （仍 `node.operate` + 仅 super）。
"""
from __future__ import annotations

import psycopg

import support

from dfc.web.handlers.ext import node_ops

#: 节点 id（与告警用例不冲突，测试库每用例清场）。
NODE_ID = "nd_t3_ops"


def _seed_node(dsn: str) -> None:
    """插一个存活节点：质量 = valid 且快照新鲜，读路径才会回进程行。"""
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, process_quality,"
            " process_quality_reason, process_sampled_at, install_dir, os, arch,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), 'valid', NULL, now(),"
            " '/opt/dfc/t3', 'linux', 'amd64',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
            (NODE_ID, "worker-t3", "10.0.0.61"),
        )
        conn.commit()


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


async def _create_role(api: support.Api, admin: str, key: str) -> None:
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": key,
            "name": key,
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw


async def _grant_modules(api: support.Api, admin: str, role_key: str, **bits: bool) -> None:
    """整份 17 位矩阵 PUT：把 `bits` 指定的模块布尔改成目标值。"""
    payload = (await api.get("/permissions", token=admin)).json["data"]
    modules = next(
        dict(role["modules"]) for role in payload["roles"] if role["key"] == role_key
    )
    modules.update(bits)
    resp = await api.put(
        f"/permissions/{role_key}",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert resp.status == 200, resp.raw


def test_process_read_is_node_module_and_legacy_logs_route_is_gone(api_db: str) -> None:
    """进程只认 node；旧 /nodes/{id}/logs 未注册，任何角色都 404。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        normal = await _create_user(api, admin, "t3_node_normal_r", role="normal")

        for token, who in ((admin, "super"), (normal, "normal")):
            processes = await api.get(f"/nodes/{NODE_ID}/processes", token=token)
            assert processes.status == 200, (who, processes.raw)
            assert processes.data["quality"] == "valid", (who, processes.data)
            assert processes.data["processes"] == [], (who, processes.data)

        # 旧下载路由已删除（契约 :1338/:2007）：super 也不再拿 text/plain 附件，
        # 而是与未登记路径同形的 404 信封。
        for token, who in ((admin, "super"), (normal, "normal")):
            gone = await api.get(f"/nodes/{NODE_ID}/logs", token=token)
            assert gone.status == 404, (who, gone.raw)
            assert gone.err == "common.route_not_found", (who, gone.raw)
            assert gone.data is None, (who, gone.data)
            assert gone.headers.get("Content-Type", "").startswith("application/json"), (
                who,
                gone.headers,
            )

        # 给 normal 开 service_log 也不会让旧路由重新出现：授权位不再是它的闸门。
        await _grant_modules(api, admin, "normal", service_log=True)
        still_gone = await api.get(f"/nodes/{NODE_ID}/logs", token=normal)
        assert still_gone.status == 404, still_gone.raw
        assert still_gone.err == "common.route_not_found", still_gone.raw

        # 只开 service_log、关掉 node 的自定义角色：读 processes 仍因缺 node 而 403。
        await _create_role(api, admin, "t3_svc_only")
        await _grant_modules(api, admin, "t3_svc_only", node=False, service_log=True)
        svc_only = await _create_user(api, admin, "t3_node_svc_only", role="t3_svc_only")
        denied_processes = await api.get(f"/nodes/{NODE_ID}/processes", token=svc_only)
        assert denied_processes.status == 403, denied_processes.raw
        assert denied_processes.data == {"module_id": "node"}, denied_processes.data

        # 还原 normal 出厂位，避免影响同库的其他用例。
        await _grant_modules(api, admin, "normal", service_log=False)

    _seed_node(api_db)
    _run(api_db, _scenario)


def test_auditor_without_node_module_is_denied(api_db: str) -> None:
    """auditor 只有 audit：processes 报 node；旧 logs 404（不再报 service_log）。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        auditor = await _create_user(api, admin, "t3_node_auditor", role="auditor")

        denied = await api.get(f"/nodes/{NODE_ID}/processes", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw
        assert denied.data == {"module_id": "node"}, denied.data

        gone = await api.get(f"/nodes/{NODE_ID}/logs", token=auditor)
        assert gone.status == 404, gone.raw
        assert gone.err == "common.route_not_found", gone.raw
        assert gone.data is None, gone.data

    _seed_node(api_db)
    _run(api_db, _scenario)


def test_outsider_without_node_module_denied_and_quota_unloosened(api_db: str) -> None:
    """无 node 模块的自定义角色 403；quota 写仍必须是 super。"""

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        auditor = await _create_user(api, admin, "t3_node_audit_only", role="auditor")

        # 审计员不持有 node 模块：诊断读 403；旧 logs 已是未登记路径，回 404。
        denied = await api.get(f"/nodes/{NODE_ID}/processes", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.data == {"module_id": "node"}, denied.data
        gone = await api.get(f"/nodes/{NODE_ID}/logs", token=auditor)
        assert gone.status == 404 and gone.err == "common.route_not_found", gone.raw

        # 审计员能读自己的 /audits，但写配额仍必须是 super —— 授权形状没有被顺手放宽
        quota = await api.put(
            f"/nodes/{NODE_ID}/quota",
            token=auditor,
            headers={"Idempotency-Key": "t3-node-quota-1"},
            body={"quota": 4, "expected_revision": 1},
        )
        assert quota.status == 403, quota.raw
        assert "PUT" in node_ops.NodeQuotaHandler.required_perms, quota.raw
        assert node_ops.NodeQuotaHandler.required_perms["PUT"] == ("node", "")
        assert not hasattr(node_ops, "NODE_OPS_ROLES"), "角色白名单常量应已删除"

    _seed_node(api_db)
    _run(api_db, _scenario)
