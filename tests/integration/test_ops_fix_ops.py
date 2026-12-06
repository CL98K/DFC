"""设置 / 审计 / 告警域的一批实现差距回归（契约 §9.8、§9.15、§9.16）。

本文件只钉住「此前实现与文档不一致」的六件事，逐条对应一份只读审计结论：

1. `resource_min_versions` 下调与保留天数一样要**先预览、再凭确认落库**
   （`接口契约.md:1390`、`部署与运维.md:148`）：先 409 且库内不变，带上确认标记
   才 200 生效；上调则直接生效，不需要确认门。
2. `POST /settings/retention-preview` 接受版本键，并给出「会删多少旧版本、影响多少
   资源」的可读摘要（`接口契约.md:1746`）；版本影响项不带 `oldest_kept`
   （版本保留的是个数，不是日期）。
3. 设置变更审计带白名单脱敏的前后值、权限版本与前后版本号（`接口契约.md:1312`）。
4. 审计 DTO 的 `role` 机器值旁边有 `role_title` 中文名（`接口契约.md:1312`），
   前端不必再自己翻译枚举。
5. `gc_interval_sec` / `gc_batch_rows` / `gc_batch_pause_ms` 不再是死键：改设置后
   下一轮清理的间隔、批大小与批间暂停都按冻结的设置值走（`可观测性.md` §6）。
6. 告警目录含部署与启动来源项、各域导航，而在线可编辑键仍是 25 个
   （`接口契约.md:1389`、`部署与运维.md:119`）；`status`（人的动作）与
   `condition_state`（故障是否还在）正交，ack 不等于解决（`接口契约.md:1722`）。
"""

from __future__ import annotations

import json
import re
import uuid

import psycopg
import support

from dfc.cli import scheduler
from dfc.common import timeutil
from dfc.runtime.resources import codec
from dfc.services import retention
from dfc.services import setting as setting_service
from dfc.services.setting import BUSINESS_KEYS
from dfc.store.pg import Database

#: `_deploy_item` 的键闭集（部署/启动来源项多出来的字段只在这类项里出现）
DEPLOY_KEYS = {
    "key",
    "label",
    "name",
    "category",
    "scope",
    "storage",
    "type",
    "unit",
    "default",
    "min",
    "max",
    "options",
    "enum",
    "editable",
    "permission",
    "effective_when",
    "effect",
    "sensitive",
    "restart_required",
    "source",
    "description",
    "value",
    "status",
}

#: 版本下限影响项闭集（8 键，没有 `oldest_kept`）
VERSION_IMPACT_KEYS = {
    "key",
    "table",
    "from",
    "to",
    "will_delete_rows",
    "min_versions",
    "affected_resources",
    "sample_resources",
}


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="dfc-test-opsfix", min_size=1, max_size=2)
        await db.open()
        try:
            async with support.running_api(api_db) as api:
                await scenario(api, db)
        finally:
            await db.close()

    support.run(_main)


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


async def _etag(api: support.Api, token: str) -> str:
    current = await api.get("/settings", token=token)
    assert current.status == 200, current.raw
    return current.data["etag"]


async def _revision(api: support.Api, token: str) -> int:
    current = await api.get("/settings", token=token)
    assert current.status == 200, current.raw
    return int(current.data["revision"])


async def _put(api: support.Api, token: str, body: dict, *, etag: str | None = None):
    """带 `If-Match` 的 `PUT /settings`；默认现取最新 ETag。"""
    if etag is None:
        etag = await _etag(api, token)
    return await api.put("/settings", token=token, body=body, headers={"If-Match": etag})


async def _setting_text(db: Database, key: str) -> str | None:
    return await db.fetch_value("SELECT value FROM dfc_setting WHERE key = %s", (key,))


async def _seed_resource(
    db: Database, resource_id: str, *, created_by: str, versions: int
) -> None:
    """造一个带 `versions` 个版本、当前版本指向最新版的资源。

    版本号从 1 递增，`current_version_id` 指最后一版，所以「保留最近 N 个」会把
    前面的 `versions - N` 个旧版本判为可删。
    """

    version_ids = [f"v_{resource_id}_{index}" for index in range(1, versions + 1)]
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id) VALUES (%s, %s, 'upload', 1, %s, %s, NULL,"
        " 'ws_test', 'cat_test')",
        (resource_id, f"资源-{resource_id}-{uuid.uuid4().hex[:6]}", created_by, timeutil.fmt()),
    )
    for index, version_id in enumerate(version_ids, start=1):
        # 版本 payload 与摘要必须自洽：worker 首采用会真读字节核对（`store.verify_payload_bytes`）
        snapshot = codec.pack([{"id": index, "amt": index * 10}])
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                resource_id,
                index,
                snapshot.payload,
                snapshot.sha256,
                snapshot.size_bytes,
                snapshot.row_count,
                json.dumps(list(snapshot.columns), ensure_ascii=False),
                created_by,
                timeutil.fmt(),
            ),
        )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s",
        (version_ids[-1], resource_id),
    )


# --------------------------------------------------------------------------- #
# 1. 版本下限下调：先预览/确认，再落库
# --------------------------------------------------------------------------- #
def test_version_floor_shorten_requires_confirmation(api_db: str) -> None:
    """10 → 3 必须先拿确认；确认前库内仍是 10，带上确认标记后才变 3。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
        await _seed_resource(db, "res_fix_shorten", created_by=admin_id, versions=6)

        etag = await _etag(api, token)
        blocked = await _put(api, token, {"resource_min_versions": 3}, etag=etag)
        assert blocked.status == 409, blocked.raw
        assert blocked.err == "setting.retention_shorten_confirm"
        impact = blocked.data
        assert impact["key"] == "resource_min_versions", impact
        assert impact["from"] == 10 and impact["to"] == 3, impact
        assert int(impact["min_versions"]) == 3, impact
        assert int(impact["affected_resources"]) >= 1, impact
        # 6 个版本、保留 3 个 → 3 个可删；当前版本本身不在删除集合里
        assert int(impact["will_delete_rows"]) >= 3, impact
        # 影响面按资源名回报，方便客户对照是哪些资源
        assert isinstance(impact["sample_resources"], list), impact
        assert any("res_fix_shorten" in name for name in impact["sample_resources"]), impact
        # 确认前不落库
        assert await _setting_text(db, "resource_min_versions") == "10"

        confirmed = await _put(
            api, token, {"resource_min_versions": 3, "confirm_retention_shorten": True}, etag=etag
        )
        assert confirmed.status == 200, confirmed.raw
        assert await _setting_text(db, "resource_min_versions") == "3"

        # 上调不需要确认门：3 → 30 直接 200
        raised = await _put(api, token, {"resource_min_versions": 30})
        assert raised.status == 200, raised.raw
        assert await _setting_text(db, "resource_min_versions") == "30"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. 预览接受版本键，并给出可读摘要
# --------------------------------------------------------------------------- #
def test_preview_accepts_version_key_with_readable_summary(api_db: str) -> None:
    """预览端点接受 `resource_min_versions`，版本影响项 8 键、带中文摘要。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
        await _seed_resource(db, "res_fix_preview", created_by=admin_id, versions=8)

        revision = await _revision(api, token)
        resp = await api.post(
            "/settings/retention-preview",
            token=token,
            body={
                "changes": {"resource_min_versions": 2},
                "expected_revision": revision,
            },
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) >= {"current_revision", "changes", "impact", "requires_confirm", "summary"}
        version_rows = [item for item in data["impact"] if item.get("key") == "resource_min_versions"]
        assert len(version_rows) == 1, data["impact"]
        version = version_rows[0]
        assert set(version) == VERSION_IMPACT_KEYS, version
        assert version["from"] == 10 and version["to"] == 2, version
        assert version["min_versions"] == 2, version
        assert int(version["affected_resources"]) >= 1, version
        assert int(version["will_delete_rows"]) >= 6, version
        # 下调 → 需要确认
        assert data["requires_confirm"] is True, data
        summary = "\n".join(data["summary"])
        assert "旧版保留份数" in summary, summary
        assert "旧版本" in summary, summary
        # 预览只估算、不删行、不改设置
        assert await _setting_text(db, "resource_min_versions") == "10"

        # 上调不需要确认
        raised = await api.post(
            "/settings/retention-preview",
            token=token,
            body={
                "changes": {"resource_min_versions": 20},
                "expected_revision": revision,
            },
        )
        assert raised.status == 200, raised.raw
        assert raised.data["requires_confirm"] is False, raised.data
        assert await _setting_text(db, "resource_min_versions") == "10"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. 审计摘要：前后值 + 权限版本 + 版本号；DTO 带中文角色名
# --------------------------------------------------------------------------- #
def test_audit_dto_carries_role_title_and_masked_summary(api_db: str) -> None:
    """`GET /audits` 的 DTO：`role_title` 中文名、`change_summary` 前后值、版本号。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        resp = await _put(api, token, {"block_rows": 130000})
        assert resp.status == 200, resp.raw

        logs = await api.get("/audits", token=token)
        assert logs.status == 200, logs.raw
        items = logs.data["items"]
        assert items, "写设置必须留一条审计"
        row = items[0]
        assert row["action"] and "设置" in row["action"], row
        assert row["role"] == "super", row
        # 机器值旁边必须有中文名，前端不再渲染 super/auditor/normal
        assert row["role_title"] == "超级用户", row
        assert row["change_summary"], row
        assert "block_rows=100000→130000" in row["change_summary"], row
        assert "权限版本" in row["change_summary"], row
        assert row["before_revision"] is not None, row
        assert row["after_revision"] is not None, row
        assert int(row["after_revision"]) > int(row["before_revision"]), row
        assert row["target_kind"] == "setting", row

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. GC 三键不再是死键
# --------------------------------------------------------------------------- #
def test_gc_budget_and_interval_follow_settings(api_db: str) -> None:
    """改设置后：清理批大小/暂停与排期间隔都取设置值，且冻结同一配置版本。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()

        # 默认值先对得上内置兜底（5000 行 / 0.05 秒 / 3600 秒）
        baseline = await retention._gc_budget(db)
        assert baseline.batch_size == 5000, baseline
        assert abs(baseline.pause_seconds - 0.05) < 1e-9, baseline
        assert await scheduler._next_retention_interval(db) == 3600.0

        resp = await _put(
            api,
            token,
            {"gc_interval_sec": 900, "gc_batch_rows": 1234, "gc_batch_pause_ms": 250},
        )
        assert resp.status == 200, resp.raw
        assert resp.data["gc_interval_sec"] == 900, resp.data

        budget = await retention._gc_budget(db)
        assert budget.batch_size == 1234, budget
        assert abs(budget.pause_seconds - 0.25) < 1e-9, budget
        # 冻结的配置版本与当前设置版本一致，便于在日志里对上「这一轮用的哪版配置」
        assert budget.revision == await setting_service.revision(db), budget
        assert await scheduler._next_retention_interval(db) == 900.0

        # 每轮开头只读一次并冻结：同一配置版本下两次读到的预算完全一致
        assert (await retention._gc_budget(db)) == budget

        # 清理轮次本身能跑通（批大小/暂停取自上面的设置，这里只验证不炸）
        counts = await retention.run_once(db)
        assert isinstance(counts, dict), counts

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. 目录：部署/启动来源项 + 各域导航，在线键仍 25 个
# --------------------------------------------------------------------------- #
def test_catalog_lists_deploy_items_and_scope_links(api_db: str) -> None:
    """目录带部署与启动来源项、各域导航；在线可编辑键仍是 EXACT25。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()
        resp = await api.get("/settings/catalog", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data

        assert len(data["keys"]) == 25, len(data["keys"])
        assert data["keys"] == data["items"]
        assert [item["key"] for item in data["keys"]] == list(BUSINESS_KEYS)
        # 在线键仍然只可写、不是部署项
        for item in data["keys"]:
            assert item["editable"] is True, item
            assert item["scope"] == "global", item
            assert item["storage"] == "dfc_setting", item
            assert item["restart_required"] is False, item
            assert item["sensitive"] is False, item
        assert "resource_retention_days" not in {item["key"] for item in data["keys"]}

        deploy = data["deploy"]
        assert len(deploy) == 21, len(deploy)
        deploy_keys = {item["key"] for item in deploy}
        # 部署来源项 + 启动来源项都要在
        assert {"api_host", "api_port", "db_dsn", "tls_enabled"} <= deploy_keys, deploy_keys
        assert {"nats_seed", "backup_repo"} <= deploy_keys, deploy_keys
        assert {"payload_limit_mb", "file_upload_max_mb"} <= deploy_keys, deploy_keys
        for item in deploy:
            assert set(item) == DEPLOY_KEYS, set(item) ^ DEPLOY_KEYS
            assert item["editable"] is False, item
            assert item["scope"] == "deploy", item
            assert item["storage"] == "env", item
            assert item["category"] in ("部署", "启动", "安全界限"), item
            assert isinstance(item["restart_required"], bool), item
            assert item["source"] and item["effect"], item
        assert any(item["restart_required"] for item in deploy)
        assert any(item["status"] == "unknown" for item in deploy)

        # 秘密类项只报「已配置/未配置」或指纹，不回显连接串/路径。
        # 早前这里写成 `value in (...) or isinstance(value, str)`，任何字符串都能过，
        # 等于没断言；下面按每项的契约口径收紧：连接串/证书/私钥/数据目录只能是一个
        # 二元 flag，密钥环只能是「未配置」或 8 位小写十六进制指纹。
        by_key = {item["key"]: item for item in deploy}
        for key in ("db_dsn", "tls_certfile", "tls_keyfile", "data_dir"):
            assert by_key[key]["sensitive"] is True, by_key[key]
            value = by_key[key]["value"]
            assert value in ("已配置", "未配置"), by_key[key]
            for leak in ("://", "/", "\\", ".pem", ".key", ":"):
                assert leak not in value, (key, value)
        assert by_key["secret_keyring"]["sensitive"] is True, by_key["secret_keyring"]
        keyring_value = by_key["secret_keyring"]["value"]
        assert keyring_value == "未配置" or re.fullmatch(
            r"[0-9a-f]{8}", keyring_value
        ), by_key["secret_keyring"]
        assert "://" not in json.dumps(by_key["db_dsn"], ensure_ascii=False), by_key["db_dsn"]

        # 各域导航：链接到现有模块，不复制成全局设置
        scopes = data["scopes"]
        assert len(scopes) == 7, len(scopes)
        assert {item["scope"] for item in scopes} == {
            "workspace",
            "node",
            "source",
            "flow",
            "schedule",
            "resource",
            "user",
        }
        for item in scopes:
            assert set(item) == {"scope", "label", "path", "description"}, item
            assert item["path"].startswith("/"), item

        counts = data["counts"]
        assert set(counts) == {
            "online_keys",
            "deploy_items",
            "sensitive_items",
            "restart_required_items",
        }, counts
        assert counts["online_keys"] == 25, counts
        assert counts["deploy_items"] == 21, counts
        assert counts["sensitive_items"] >= 5, counts
        assert counts["restart_required_items"] >= 1, counts

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 6. 告警：ack 不等于解决，active 不被藏掉
# --------------------------------------------------------------------------- #
def _alert_seed() -> list[tuple[str, tuple]]:
    """四条告警：一条已 ack 但故障仍在、一条 open 且仍在、另两条覆盖其它域。"""
    return [
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', 'ws_test', 'cat_test') ON CONFLICT (id) DO NOTHING",
            ("flw_fx", "修复流程"),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, recovery_state)"
            " VALUES (%s, %s, 'v1', 'run_fx', 'running', 'cron', 'trace-fx',"
            " '2026-11-20 10:00:00', 'admin', 'ws_test', 'blocked_unknown')"
            " ON CONFLICT (id) DO NOTHING",
            ("exe_fx", "flw_fx"),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            ("nd_fx", "worker-fx", "10.0.0.41"),
        ),
        # 已确认（acked）但故障仍在（condition_state 用默认 active）
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, execution_id, flow_id, resource_kind, resource_id, component,"
            " role, epoch, safe_message, trace_id, revision, acked_at, acked_by, evidence_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'acked', 'workspace', %s, %s, %s, %s, %s, %s,"
            " %s, %s, %s, %s, %s, %s, %s, '{}'::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_fx_acked",
                "warning",
                "lag_high",
                "队列积压",
                "exe_fx",
                "2026-11-20 10:12:00+08",
                "ws_test",
                "exe_fx",
                "flw_fx",
                "execution",
                "exe_fx",
                "broker",
                "worker",
                1,
                "消费积压超过阈值",
                "trace-fx",
                1,
                "2026-11-20 10:30:00+08",
                "admin",
            ),
        ),
        (
            "INSERT INTO dfc_alert (id, level, type, title, target, ts, status, scope,"
            " workspace_id, node_id, resource_kind, resource_id, component, role, revision,"
            " evidence_json) VALUES (%s, %s, %s, %s, %s, %s, 'open', 'workspace', %s, %s,"
            " %s, %s, %s, %s, %s, %s::jsonb) ON CONFLICT (id) DO NOTHING",
            (
                "al_fx_open",
                "critical",
                "node_op_unknown",
                "节点维护结果未知",
                "nd_fx",
                "2026-11-20 10:14:00+08",
                "ws_test",
                "nd_fx",
                "node_operation",
                "op_fx",
                "node",
                "coordinator",
                1,
                '{"operation_id": "op_fx", "state": "unknown", "node_id": "nd_fx"}',
            ),
        ),
    ]


def test_alert_active_survives_ack(api_db: str) -> None:
    """`condition_state=active` 能看到「已确认但故障仍在」；ack 只改 status。"""

    async def scenario(api: support.Api, db: Database) -> None:
        token = await api.ready_token()

        # 默认列表（前端默认带 condition_state=active）：已 ack 的仍在
        active = await api.get("/alerts?condition_state=active", token=token)
        assert active.status == 200, active.raw
        ids = {item["id"] for item in active.data["items"]}
        assert ids == {"al_fx_acked", "al_fx_open"}, ids
        assert active.data["counts"]["active"] == 2, active.data["counts"]
        assert active.data["counts"]["acknowledged"] == 1, active.data["counts"]

        acked = {item["id"]: item for item in active.data["items"]}["al_fx_acked"]
        assert acked["status"] == "acknowledged", acked
        assert acked["condition_state"] == "active", acked
        assert acked["resolved_at"] is None, acked

        # 确认 open 那条：status 变 acknowledged，但它没有从 active 列表消失
        resp = await api.post(
            "/alerts/al_fx_open/ack",
            token=token,
            body={"expected_revision": 1},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert resp.status == 200, resp.raw
        assert resp.data["alert"]["status"] == "acknowledged", resp.data
        assert resp.data["alert"]["condition_state"] == "active", resp.data

        after = await api.get("/alerts?condition_state=active", token=token)
        assert after.status == 200, after.raw
        assert {item["id"] for item in after.data["items"]} == {"al_fx_acked", "al_fx_open"}
        counts = after.data["counts"]
        assert counts["acknowledged"] == 2, counts
        assert counts["active"] == 2, counts
        assert counts["open"] == 0, counts

        # 按 status 过滤只影响「谁看过」，不改变故障是否仍在
        acked_only = await api.get("/alerts?status=acknowledged", token=token)
        assert acked_only.status == 200, acked_only.raw
        assert {item["id"] for item in acked_only.data["items"]} == {
            "al_fx_acked",
            "al_fx_open",
        }
        # 已恢复的集合与「已确认」无关：ack 完仍然 resolved=0
        resolved = await api.get("/alerts?condition_state=resolved", token=token)
        assert resolved.status == 200, resolved.raw
        assert resolved.data["items"] == [], resolved.data

    _seed(api_db, _alert_seed())
    _run(api_db, scenario)