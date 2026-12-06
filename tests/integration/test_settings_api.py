"""`GET /settings/catalog` 与 25 键设置目录的集成测试（真实 HTTP + 真实 PG）。

覆盖任务 L1-S 要求的五条：

1. `GET /settings/catalog` 返回恰好 25 个在线业务键（EXACT25 = 原有 17 项 + 8 项
   运行参数），每项带 `key/label/type/default/effect/scope/description/editable`，
   顶层带 `revision/effective_at/etag`；
2. `log_level` 非法枚举 → 400 `common.bad_param`（不是 500，也不是静默忽略）；
3. `node_sample_stale_sec < 3 * node_sample_interval_sec` → 400 `common.bad_param`，
   判定用**提交后的有效值**（改采样周期也会触发）；
4. `PUT /settings` 落库后 `GET /settings` 立刻反映新值（含枚举文本键）；
5. catalog 的读按 `settings` 模块位判定（契约 §9.9.1：settings 只提供安全只读摘要，
   向模块授权者开放，设置写仅 SUPER）：出厂 normal 除 `identity` / `service_log`
   外全开所以能读，
   把 `settings` 位关掉或换成 auditor（只有 `audit` 位）都读不到，且信封回的是模块位；
6. `permission_revision` 作为只读元数据随目录下发（D-146）：能读到、`PUT /settings`
   提交被拒（400 `common.bad_param`），业务键计数仍是 25。
"""

from __future__ import annotations

import support

from dfc.services.auth import perm
from dfc.services.setting import BUSINESS_KEYS, ENUM_KEYS, ENUM_CHOICES, INT_KEYS, INT_RANGES

#: 目录项必须齐全的字段（任务口径 + 契约 §9.16 `接口契约.md:1717` 的并集）
CATALOG_ITEM_KEYS = {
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
}

#: 8 个新增键及其契约默认值（`接口契约.md:1379-1380`）
NEW_DEFAULTS = {
    "node_sample_interval_sec": 60,
    "node_sample_stale_sec": 180,
    "bus_sample_interval_sec": 10,
    "log_level": "INFO",
    "gc_interval_sec": 3600,
    "gc_batch_rows": 5000,
    "gc_batch_pause_ms": 50,
    "resource_min_versions": 10,
}


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _put_settings(api: support.Api, token: str, body: dict) -> support.Response:
    """先读当前 ETag，再带 `If-Match` 提交（整份强校验）。"""
    current = await api.get("/settings", token=token)
    assert current.status == 200, current.raw
    return await api.put(
        "/settings",
        token=token,
        body=body,
        headers={"If-Match": current.data["etag"]},
    )


# --------------------------------------------------------------------------- #
# 1. 目录：恰好 25 键，字段齐全
# --------------------------------------------------------------------------- #
def test_catalog_lists_exactly_twenty_five_keys(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()
        resp = await api.get("/settings/catalog", token=token)
        assert resp.status == 200, resp.raw
        assert resp.header_trace_id, "响应必须带 trace id"

        data = resp.data
        # 顶层元数据：目录随配置修订走
        assert isinstance(data["revision"], int) and data["revision"] >= 0
        assert data["etag"] == f'"setting-{data["revision"]}"'
        assert "effective_at" in data
        # D-146：权限版本号作为只读元数据下发（内部计数器，不是业务键）
        assert isinstance(data["permission_revision"], int)
        assert data["permission_revision"] >= 0

        # 任务口径用 keys、契约 §9.16 用 items：两者是同一个数组
        keys = data["keys"]
        assert keys == data["items"]
        assert len(keys) == 25
        assert len(BUSINESS_KEYS) == 25
        assert [item["key"] for item in keys] == list(BUSINESS_KEYS), "目录顺序即在线键顺序"

        by_key = {item["key"]: item for item in keys}
        for item in keys:
            assert set(item) == CATALOG_ITEM_KEYS, (item["key"], sorted(set(item)))
            assert item["editable"] is True
            assert item["scope"] == "global"
            assert item["storage"] == "dfc_setting"
            assert item["restart_required"] is False
            assert item["sensitive"] is False
            assert item["label"] == item["name"] and item["label"]
            assert item["description"]
            assert item["effect"] == item["effective_when"] and item["effect"]

        # 8 个新增键：默认值与类型都对
        for key, expected in NEW_DEFAULTS.items():
            item = by_key[key]
            assert item["default"] == expected, (key, item["default"], expected)
            assert item["type"] in {"int", "enum"}, (key, item["type"])

        # 枚举键：类型是 enum，带 options/enum，没有 min/max
        level = by_key["log_level"]
        assert level["type"] == "enum"
        assert level["options"] == list(ENUM_CHOICES["log_level"])
        assert level["enum"] == list(ENUM_CHOICES["log_level"])
        assert level["min"] is None and level["max"] is None

        # 整数键：区间来自服务端登记表，不是前端硬编码
        for key in INT_KEYS:
            item = by_key[key]
            low, high = INT_RANGES[key]
            assert item["type"] == "int", key
            assert (item["min"], item["max"]) == (low, high), key

        sample = by_key["node_sample_stale_sec"]
        assert (sample["min"], sample["max"]) == (30, 10800)
        assert sample["options"] is None and sample["enum"] is None

        # 目录不含元数据键/请求级确认标记
        assert set(ENUM_KEYS) & set(by_key)
        for meta_key in ("updated_at", "updated_by", "revision", "etag", "effective_at",
                         "confirm_retention_shorten", "permission_revision"):
            assert meta_key not in by_key, meta_key

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 1b. permission_revision：只读元数据，业务键仍 25（D-146）
# --------------------------------------------------------------------------- #
def test_catalog_permission_revision_is_readonly_metadata(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        catalog = await api.get("/settings/catalog", token=token)
        assert catalog.status == 200, catalog.raw
        # 能读到：整数、在顶层、不在 25 个可编辑键里（不能变成第 26 个业务键）
        revision_value = catalog.data["permission_revision"]
        assert isinstance(revision_value, int) and revision_value >= 0
        assert "permission_revision" not in {item["key"] for item in catalog.data["keys"]}
        assert len(catalog.data["keys"]) == 25
        assert catalog.data["counts"]["online_keys"] == 25

        # 改不了：整份回传（把只读元数据一起带上）被明确拒绝，不是 500 也不是静默忽略
        body = {item["key"]: item["default"] for item in catalog.data["keys"]}
        body["permission_revision"] = revision_value + 1
        denied = await _put_settings(api, token, body)
        assert denied.status == 400, denied.raw
        assert denied.err == "common.bad_param"

        # 单独提交也只读拒绝
        lone = await _put_settings(api, token, {"permission_revision": 99})
        assert lone.status == 400, lone.raw
        assert lone.err == "common.bad_param"

        # 计数仍是 25，值没被写进库
        after = await api.get("/settings/catalog", token=token)
        assert after.data["permission_revision"] == revision_value
        assert len(after.data["keys"]) == 25

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. log_level 枚举非法值 → 400
# --------------------------------------------------------------------------- #
def test_log_level_rejects_unknown_enum(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        for bad in ("TRACE", "", "info2", 1, True, None):
            resp = await _put_settings(api, token, {"log_level": bad})
            assert resp.status == 400, (bad, resp.status, resp.raw)
            assert resp.err == "common.bad_param", (bad, resp.err)

        # 小写是同一枚举值的另一种写法，规范化为大写后接受
        ok = await _put_settings(api, token, {"log_level": "debug"})
        assert ok.status == 200, ok.raw
        assert ok.data["log_level"] == "DEBUG"

        # 被拒的提交没有落库
        current = await api.get("/settings", token=token)
        assert current.data["log_level"] == "DEBUG"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. node_sample_stale_sec < 3 × interval → 400（用提交后的有效值判定）
# --------------------------------------------------------------------------- #
def test_node_sample_stale_must_be_at_least_three_intervals(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        # 直接违反：stale 30 < 3 × 60
        resp = await _put_settings(api, token, {"node_sample_stale_sec": 30})
        assert resp.status == 400, resp.raw
        assert resp.err == "common.bad_param"

        # 只改 interval 也要判定：interval 1200 × 3 = 3600 > 现 stale 180
        resp = await _put_settings(api, token, {"node_sample_interval_sec": 1200})
        assert resp.status == 400, resp.raw
        assert resp.err == "common.bad_param"

        # 同一份里一起改到合规组合则通过
        ok = await _put_settings(
            api,
            token,
            {"node_sample_interval_sec": 600, "node_sample_stale_sec": 1800},
        )
        assert ok.status == 200, ok.raw
        assert ok.data["node_sample_interval_sec"] == 600
        assert ok.data["node_sample_stale_sec"] == 1800

        # 边界值 3 倍整好等于下限，允许
        ok = await _put_settings(
            api, token, {"node_sample_interval_sec": 600, "node_sample_stale_sec": 1800}
        )
        assert ok.status == 200, ok.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. PUT 后 GET 立刻反映新值（整份强 ETag/CAS）
# --------------------------------------------------------------------------- #
def test_put_is_visible_on_next_get(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        before = await api.get("/settings", token=token)
        assert before.status == 200, before.raw
        revision = int(before.data["revision"])

        put = await _put_settings(
            api,
            token,
            {
                "gc_batch_rows": 1234,
                "gc_batch_pause_ms": 7,
                # 上调版本下限不需要确认门；下调那一半见
                # test_settings_version_floor_needs_confirm（契约 §9.16 `:1390`）
                "resource_min_versions": 30,
                "log_level": "WARNING",
            },
        )
        assert put.status == 200, put.raw
        assert put.data["gc_batch_rows"] == 1234
        assert put.data["log_level"] == "WARNING"
        assert int(put.data["revision"]) == revision + 1
        assert put.data["etag"] == f'"setting-{put.data["revision"]}"'
        assert set(put.data) == set(BUSINESS_KEYS) | {
            "updated_at",
            "updated_by",
            "revision",
            "etag",
            "effective_at",
        }

        after = await api.get("/settings", token=token)
        assert after.status == 200, after.raw
        assert after.data["gc_batch_rows"] == 1234
        assert after.data["gc_batch_pause_ms"] == 7
        assert after.data["resource_min_versions"] == 30
        assert after.data["log_level"] == "WARNING"
        assert int(after.data["revision"]) == revision + 1

        # 旧 ETag 必须被挡下（整份强 CAS，不是最后写入者胜）
        stale = await api.put(
            "/settings",
            token=token,
            body={"gc_batch_rows": 4321},
            headers={"If-Match": before.data["etag"]},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "setting.version_conflict"

        # 缺 If-Match → 428
        missing = await api.put("/settings", token=token, body={"gc_batch_rows": 4321})
        assert missing.status == 428, missing.raw
        assert missing.err == "common.precondition_required"

        # 目录的 revision 与 GET /settings 同源
        catalog = await api.get("/settings/catalog", token=token)
        assert int(catalog.data["revision"]) == int(after.data["revision"])
        assert catalog.data["etag"] == after.data["etag"]

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. 权限：catalog 读按 settings 模块位；设置写只认 SUPER（契约 §9.9.1）
# --------------------------------------------------------------------------- #
def test_catalog_requires_read_permission(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        password = "Passw0rd#2026"

        # 出厂位（`bootstrap.ensure_role_modules`）：normal 除 identity 外全开，所以
        # settings 位是 true，读 catalog 与设置本体都放行——读按模块矩阵，不看角色名。
        created = await api.create_user(admin, "bob", role="normal", password=password)
        assert created.status == 201, created.raw
        normal = await api.login_token("bob", password)

        allowed = await api.get("/settings/catalog", token=normal)
        assert allowed.status == 200, allowed.raw
        assert len(allowed.data["keys"]) == 25
        assert (await api.get("/settings", token=normal)).status == 200

        # 模块位放行 ≠ 可写：写是平台模块的写意图（`SETTING_WRITE=("settings","write")`），
        # 非 SUPER 一律 403，信封回的就是这条「模块 + 动作」声明。
        denied_write = await api.put(
            "/settings",
            token=normal,
            body={"gc_batch_rows": 10},
            headers={"If-Match": allowed.data["etag"]},
        )
        assert denied_write.status == 403, denied_write.raw
        assert denied_write.err == "auth.forbidden", denied_write.json
        assert denied_write.data["module_id"] == "settings", denied_write.data
        assert denied_write.data["action"] == "write", denied_write.data

        # 真正关掉模块位才读不到：建 copy_from="normal" 的自定义角色再关 settings 位。
        # 契约 §9.7：`PUT /permissions/{role}` 的 modules 必须恰含 17 项（`accounts._strict_modules`），
        # identity 是唯一保留模块（恒为仅 SUPER）；service_log 自 §9.17.1 起可由管理员开启，
        # 但初始化不自动授权。这里按 normal 出厂位（除 identity/service_log 外全开）提交。
        modules = {
            module_id: (
                module_id not in perm.RESERVED_MODULES and module_id != "service_log"
            )
            for module_id in perm.MODULE_IDS
        }
        modules["settings"] = False
        created = await api.post(
            "/roles",
            token=admin,
            body={
                "key": "nosettings",
                "name": "无设置读",
                "copy_from": "normal",
                "expected_permission_revision": await api.permission_revision(admin),
            },
        )
        assert created.status == 201, created.raw
        saved = await api.put(
            "/permissions/nosettings",
            token=admin,
            body={
                "modules": modules,
                "expected_permission_revision": await api.permission_revision(admin),
            },
        )
        assert saved.status == 200, saved.raw
        created = await api.create_user(admin, "nosettings", role="nosettings", password=password)
        assert created.status == 201, created.raw
        no_settings = await api.login_token("nosettings", password)

        denied = await api.get("/settings/catalog", token=no_settings)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.json
        # 模块级读的拒绝只回模块位，没有动作位。
        assert denied.data["module_id"] == "settings", denied.data
        assert "action" not in denied.data, denied.data
        assert (await api.get("/settings", token=no_settings)).status == 403

        # 内置 auditor 同样读不到：出厂只有 audit 位，不得借 settings 读取安全摘要
        # （契约 §9.9.1：「AUDITOR 不得藉此读取」）。
        created = await api.create_user(admin, "auditor1", role="auditor", password=password)
        assert created.status == 201, created.raw
        auditor = await api.login_token("auditor1", password)
        assert (await api.get("/settings/catalog", token=auditor)).status == 403

    _run(api_db, scenario)

# --------------------------------------------------------------------------- #
# 7. 组版本严格推进：连续改不同键也要各 +1，旧 ETag 不得借「MAX 未变」复活
#    （审查报告 SYS01）
# --------------------------------------------------------------------------- #
def test_every_write_advances_group_revision(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        before = await api.get("/settings", token=token)
        assert before.status == 200, before.raw
        start = int(before.data["revision"])

        first = await _put_settings(api, token, {"gc_batch_rows": 4321})
        assert first.status == 200, first.raw
        assert int(first.data["revision"]) == start + 1

        # 改另一个键：若只给「改动键」+1，MAX 仍是 start+1，组版本就不会动
        second = await _put_settings(api, token, {"gc_batch_pause_ms": 9})
        assert second.status == 200, second.raw
        assert int(second.data["revision"]) == start + 2
        assert second.data["etag"] == f'"setting-{start + 2}"'

        after = await api.get("/settings", token=token)
        assert int(after.data["revision"]) == start + 2

        # 用第一次写入后的 ETag 再写，必须 409（期间内容已被第二次写入改过）
        stale = await api.put(
            "/settings",
            token=token,
            body={"gc_batch_rows": 4322},
            headers={"If-Match": first.data["etag"]},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "setting.version_conflict"

    _run(api_db, scenario)
