"""`GET/PUT /settings`、`POST /settings/retention-preview` 与设计文档的契约对齐。

本文件把设计文档当作**唯一权威**，逐条钉住此前实现与文档不一致的地方：

1. 新装默认值：`retention_age_min == 60`（`接口契约.md:1342`、`部署与运维.md:98`、
   `数织云DFC架构设计.md:3135`），25 个业务键逐键等于 `接口契约.md:1340-1366` 的默认值
   （EXACT25 = 原有 17 项 + 采样/日志/清理 8 项）；
2. 上限：`retention_age_min` 最大 60（`接口契约.md:1342`「最大 1 小时」）；
3. 类型：`heartbeat_node` / `heartbeat_task` / `missing_times` 必须拒绝字符串、
   布尔与小数（`接口契约.md:1360`），字符串 `"60"` 不再被静默转成整数；
4. 审计：`PUT /settings` 成功后同事务写一条与「系统设置」相关的审计：记录变更的
   **键名**与结果，并按契约 §9.8（`接口契约.md:1312`）的白名单脱敏规则带上
   前后值与权限版本（秘密原值仍不入库）——`数织云DFC架构设计.md:2646` 的「不记值」
   按此理解，只禁止落秘密原值；
5. `POST /settings/retention-preview` 的 `impact` 每项严格是契约 7 键闭集
   `{key,table,from,to,will_delete_rows,oldest_kept,min_days}`（`接口契约.md:1690`）；
6. 未知键（如 `default_quota`）不得被接受：PUT 400 `common.bad_param`，
   `GET /settings` 不含该键（`接口契约.md:1346`）。
"""

from __future__ import annotations

import psycopg
import support

from dfc.services.setting import BUSINESS_KEYS, CONCURRENCY_KEYS, META_KEYS

#: 新装默认值（`docs/design/接口契约.md:1340-1366` 的 JSON 示例，25 键逐键硬编码）。
DEFAULTS = {
    "block_rows": 100000,
    "block_bytes_mb": 8,
    "block_max_latency_ms": 1000,
    "retention_age_min": 60,
    "retention_bytes_gb": 30,
    "heartbeat_node": 60,
    "heartbeat_task": 30,
    "missing_times": 3,
    "max_chain": 50,
    "grayscale_blocks": 3,
    "retention_exec_chunk_days": 7,
    "retention_exec_log_days": 7,
    "retention_execution_days": 90,
    "retention_alert_days": 90,
    "retention_audit_days": 180,
    "retention_login_attempt_days": 30,
    "require_manual_confirm": True,
    "node_sample_interval_sec": 60,
    "node_sample_stale_sec": 180,
    "bus_sample_interval_sec": 10,
    "log_level": "INFO",
    "gc_interval_sec": 3600,
    "gc_batch_rows": 5000,
    "gc_batch_pause_ms": 50,
    "resource_min_versions": 10,
}

#: 契约 §9.16（`接口契约.md:1690`）的 impact 项闭集，不多不少。
IMPACT_KEYS = {"key", "table", "from", "to", "will_delete_rows", "oldest_kept", "min_days"}


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


async def _put_settings(api, token: str, body: dict):
    """带 `If-Match` 的 `PUT /settings`（契约 §9.16 要求先读版本再写）。"""
    current = await api.get("/settings", token=token)
    assert current.status == 200, current.raw
    return await api.put(
        "/settings",
        token=token,
        body=body,
        headers={"If-Match": current.data["etag"]},
    )


# --------------------------------------------------------------------------- #
# 1. 新装默认值
# --------------------------------------------------------------------------- #
def test_new_install_defaults_match_contract(api_db: str) -> None:
    """bootstrap 之后的 `GET /settings`：25 键逐键等于契约默认值，保留时长 60。"""

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()
        resp = await api.get("/settings", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data

        assert set(data) == set(BUSINESS_KEYS) | set(META_KEYS) | set(CONCURRENCY_KEYS)
        assert len(BUSINESS_KEYS) == 25
        assert set(BUSINESS_KEYS) == set(DEFAULTS)

        for key, expected in DEFAULTS.items():
            assert data[key] == expected, (key, data[key], expected)
        assert data["retention_age_min"] == 60

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. retention_age_min 的上限是 60
# --------------------------------------------------------------------------- #
def test_retention_age_min_upper_bound_is_one_hour(api_db: str) -> None:
    """`retention_age_min=61` 越界 400；`60` 是契约上限，必须 200。"""

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        too_large = await _put_settings(api, token, {"retention_age_min": 61})
        assert too_large.status == 400, too_large.raw
        assert too_large.err == "common.bad_param"

        at_limit = await _put_settings(api, token, {"retention_age_min": 60})
        assert at_limit.status == 200, at_limit.raw
        assert at_limit.data["retention_age_min"] == 60

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. 整数键拒绝字符串 / 布尔 / 小数
# --------------------------------------------------------------------------- #
def test_integer_keys_reject_string_bool_decimal(api_db: str) -> None:
    """`"60"`、`true`、`1.5` 都不是正整数，三者都必须 400 `common.bad_param`。"""

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        for body in (
            {"heartbeat_node": "60"},
            {"missing_times": True},
            {"missing_times": 1.5},
        ):
            resp = await _put_settings(api, token, body)
            assert resp.status == 400, (body, resp.status, resp.raw)
            assert resp.err == "common.bad_param", (body, resp.err)

        # 拒绝之后配置没有被改坏：仍是默认值
        after = await api.get("/settings", token=token)
        assert after.status == 200, after.raw
        assert after.data["heartbeat_node"] == 60
        assert after.data["missing_times"] == 3

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 写设置必须留审计，且只记键名不记值
# --------------------------------------------------------------------------- #
def test_settings_update_audit_carries_masked_before_after(api_db: str) -> None:
    """一次改两个键：审计带白名单脱敏的前后值与权限版本，秘密值仍不入库。

    契约 §9.8（`接口契约.md:1312`）要求审计能回答「哪个键从什么变成什么」，
    因此 `masked_summary` 走 `dfc/services/auth/audit.py` 的白名单渲染；
    `数织云DFC架构设计.md:2646` 的「不记值」只约束秘密原值。
    """

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        resp = await _put_settings(
            api, token, {"block_rows": 123456, "block_max_latency_ms": 4321}
        )
        assert resp.status == 200, resp.raw

        rows = _fetch(
            api_db,
            "SELECT action, target, result, masked_summary, before_revision, after_revision"
            " FROM dfc_audit WHERE action LIKE %s",
            ("%设置%",),
        )
        assert rows, "PUT /settings 成功后必须留下审计"

        action, target, result, summary, before_revision, after_revision = rows[-1]
        assert "设置" in action, action
        assert result == "ok", result
        # target 记「改了哪些键」，summary 记「从什么变成什么」
        assert "block_rows" in target, target
        assert "block_max_latency_ms" in target, target
        assert summary, "设置变更审计必须带变更内容摘要"
        assert "block_rows=100000→123456" in summary, summary
        assert "block_max_latency_ms=1000→4321" in summary, summary
        assert "权限版本" in summary, summary
        # 版本号前后值可用于复核（bootstrap 后 business 键 revision 都为 0）
        assert before_revision is not None, before_revision
        assert after_revision is not None, after_revision
        assert int(after_revision) > int(before_revision), (before_revision, after_revision)

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. retention-preview 的 impact 项是 7 键闭集
# --------------------------------------------------------------------------- #
def test_retention_preview_impact_has_exactly_seven_keys(api_db: str) -> None:
    """契约 §9.16：impact 每项只有 7 个键，没有 label/current_days 等多余字段。"""

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        resp = await api.post(
            "/settings/retention-preview",
            token=token,
            body={"changes": {"retention_alert_days": 120}},
        )
        assert resp.status == 200, resp.raw
        impact = resp.data["impact"]
        assert len(impact) == 6
        for item in impact:
            assert set(item) == IMPACT_KEYS, sorted(item)

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 6. default_quota 不是设置项
# --------------------------------------------------------------------------- #
def test_default_quota_is_not_a_setting(api_db: str) -> None:
    """契约 §9.16（`:1346`）：`default_quota` 不是设置项 —— PUT 400、GET 不含。"""

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        resp = await _put_settings(api, token, {"default_quota": 5})
        assert resp.status == 400, resp.raw
        assert resp.err == "common.bad_param"

        current = await api.get("/settings", token=token)
        assert current.status == 200, current.raw
        assert "default_quota" not in current.data

    _run(api_db, scenario)
