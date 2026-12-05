"""契约 §9.17.2 服务日志读取侧（sources / entries / runtime-logs）集成测试。

被测对象是三条只读路由的 HTTP 语义：授权收敛到平台模块 `service_log`（展示名
「系统状态」，角色布尔为 true 即放行，不再叠加 SUPER/node）、游标
（opaque、绑定用户/权限/来源/过滤条件/目录修订）、尾页/增量读取、过滤与缺口形状、
以及 404 / 503 / 400 / 409 的错误码。存储与预算细节由 `tests/unit/test_service_log_spool.py`
覆盖，这里不重复。

签名要点（契约 :1936-1990）：

* 无 cursor 时取当前尾部最近 ``limit`` 条，按 sequence 升序返回；
* ``next_cursor`` 指向「已扫描位置 +1」，即使 ``has_more=false`` 也必须给出，
  后续轮询只读新序列（首版不支持向旧页翻页）；
* 游标与筛选条件、来源、用户绑定：不一致是 400 ``common.bad_param``，
  完整性被破坏或目录/代际/授权变化是 409 ``log.cursor_expired``；
* 不可见来源 404 ``log.source_not_found``；采集未接通且无缓存 503 ``common.not_ready``。
"""

from __future__ import annotations

import pytest

import support
from dfc.services.system import service_log

PASSWORD = "Passw0rd#2026"
CONTROL = "dfc-api"
INSTANCE = "api-1"


# --------------------------------------------------------------------------- #
# 夹具与工具
# --------------------------------------------------------------------------- #
@pytest.fixture(autouse=True)
def _spool(tmp_path, monkeypatch):
    """每个用例独立 spool 目录，避免测试之间互相看见来源。"""
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    service_log.reset_cursor_key()
    yield


def _run(api_db: str, scenario) -> None:
    support.run(lambda: _drive(api_db, scenario))


async def _drive(api_db: str, scenario) -> None:
    async with support.running_api(api_db) as api:
        await scenario(api)


def _entry(sequence: int, *, level: str = "INFO", msg: str | None = None,
           trace_id: str | None = None) -> dict:
    entry = {
        "sequence": sequence,
        "ts": "2026-12-01T10:00:00Z",
        "level": level,
        "logger": "dfc.api",
        "msg": msg or f"第 {sequence} 行",
    }
    if trace_id is not None:
        entry["trace_id"] = trace_id
    return entry


async def _append(source_id: str = "ctl_api", *, generation: int = 1,
                  entries: list | None = None, gaps: list | None = None) -> dict:
    return await service_log.append_control_batch(
        source_id=source_id,
        component=CONTROL,
        instance_id=INSTANCE,
        generation=generation,
        entries=entries if entries is not None else [_entry(1)],
        gaps=gaps,
    )


async def _create_user(api: support.Api, admin: str, account: str,
                       *, role: str = "normal") -> str:
    created = await api.create_user(admin, account, role=role, password=PASSWORD)
    assert created.status == 201, created.raw
    return await api.login_token(account, PASSWORD)


def _tamper(cursor: str) -> str:
    """翻转 body 首字符，破坏 HMAC（长度/结构不变）。"""
    body, tag = cursor.split(".", 1)
    first = "A" if body[0] != "A" else "B"
    return f"{first}{body[1:]}.{tag}"


async def _grant_service_log(
    api: support.Api, admin: str, role_key: str, allowed: bool = True
) -> None:
    """把某角色的 service_log 布尔改成 `allowed`（整份 17 位矩阵 PUT）。"""
    payload = (await api.get("/permissions", token=admin)).json["data"]
    modules = next(
        dict(role["modules"]) for role in payload["roles"] if role["key"] == role_key
    )
    modules["service_log"] = allowed
    resp = await api.put(
        f"/permissions/{role_key}",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert resp.status == 200, resp.raw


async def _role_with_service_log(
    api: support.Api, admin: str, key: str, *, allowed: bool = True
) -> str:
    """建一个 copy_from normal 的自定义角色并显式设置 service_log 布尔。"""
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
    await _grant_service_log(api, admin, key, allowed)
    return key


# --------------------------------------------------------------------------- #
# GET /service-logs/sources
# --------------------------------------------------------------------------- #
def test_sources_shape_and_rbac(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        resp = await api.get("/service-logs/sources", token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == {"items", "next_cursor", "has_more"}, resp.data
        assert resp.data["items"] == []
        assert resp.data["has_more"] is False
        assert resp.data["next_cursor"] is None

        await _append()
        listed = await api.get("/service-logs/sources", token=admin)
        assert listed.status == 200, listed.json
        (source,) = listed.data["items"]
        assert set(source) >= {
            "source_id", "scope", "component", "instance_id",
            "source_generation", "collection_state", "last_received_at", "gap",
        }, source
        assert set(source) <= {
            "source_id", "scope", "node_id", "component", "instance_id",
            "source_generation", "collection_state", "last_received_at",
            "oldest_available_at", "gap",
        }, source
        assert source["source_id"] == "ctl_api"
        assert source["scope"] == "control"
        assert source["collection_state"] == "available"
        assert source["gap"] is False

        # 出厂 normal 没有 service_log（初始化不自动授权）→ 403 且带 module_id。
        normal = await _create_user(api, admin, "svclog_normal", role="normal")
        denied = await api.get("/service-logs/sources", token=normal)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"
        assert (denied.data or {}).get("module_id") == "service_log"

        # 管理员显式开启后，normal 角色即可读；AUDITOR 仍只认 audit，一律 403。
        await _grant_service_log(api, admin, "normal", True)
        granted = await api.get("/service-logs/sources", token=normal)
        assert granted.status == 200, granted.raw
        assert [item["source_id"] for item in granted.data["items"]] == ["ctl_api"]

        entries = await api.get(
            "/service-logs/sources/ctl_api/entries", token=normal
        )
        assert entries.status == 200, entries.raw
        assert [item["sequence"] for item in entries.data["items"]] == [1]

        auditor = await _create_user(api, admin, "svclog_auditor", role="auditor")
        denied_auditor = await api.get("/service-logs/sources", token=auditor)
        assert denied_auditor.status == 403, denied_auditor.raw
        assert denied_auditor.err == "auth.forbidden"
        assert (denied_auditor.data or {}).get("module_id") == "service_log"

        # 还原 normal 出厂位（初始化不自动授权），避免影响同库的其他用例。
        await _grant_service_log(api, admin, "normal", False)

    _run(api_db, scenario)


def test_sources_pagination_and_catalog_revision(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        for suffix in ("a", "b", "c"):
            await _append(f"ctl_{suffix}")

        first = await api.get("/service-logs/sources?limit=2", token=admin)
        assert first.status == 200, first.json
        assert [item["source_id"] for item in first.data["items"]] == ["ctl_a", "ctl_b"]
        assert first.data["has_more"] is True
        cursor = first.data["next_cursor"]
        assert cursor

        second = await api.get(
            f"/service-logs/sources?limit=2&cursor={cursor}", token=admin
        )
        assert second.status == 200, second.json
        assert [item["source_id"] for item in second.data["items"]] == ["ctl_c"]
        assert second.data["has_more"] is False

        # 目录里新增来源后，旧 cursor 的目录修订失效 → 必须重新从第一页取。
        await _append("ctl_d")
        stale = await api.get(f"/service-logs/sources?limit=2&cursor={cursor}", token=admin)
        assert stale.status == 409, stale.raw
        assert stale.err == "log.cursor_expired"

        # node_id 过滤：控制源不带 node_id，按节点筛完为空是正确结果。
        by_node = await api.get("/service-logs/sources?node_id=nd_x", token=admin)
        assert by_node.status == 200, by_node.json
        assert by_node.data["items"] == []

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# GET /service-logs/sources/{id}/entries
# --------------------------------------------------------------------------- #
def test_entries_tail_then_incremental(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        await _append(entries=[_entry(i) for i in range(1, 6)])

        # 尾页：最近 3 条，按 sequence 升序；has_more 指「尚有待扫描序列」。
        tail = await api.get("/service-logs/sources/ctl_api/entries?limit=3", token=admin)
        assert tail.status == 200, tail.json
        assert [item["sequence"] for item in tail.data["items"]] == [3, 4, 5]
        assert tail.data["has_more"] is False
        assert tail.data["partial"] is False
        assert tail.data["collection_state"] == "available"
        assert tail.data["gaps"] == []
        assert tail.data["source"]["source_id"] == "ctl_api"
        assert all(item["generation"] == 1 for item in tail.data["items"])
        cursor = tail.data["next_cursor"]
        assert cursor, tail.data

        # 用尾页 cursor 轮询：当前没有新序列，返回空页但仍给出可复用 cursor。
        idle = await api.get(
            f"/service-logs/sources/ctl_api/entries?cursor={cursor}", token=admin
        )
        assert idle.status == 200, idle.json
        assert idle.data["items"] == []
        assert idle.data["next_cursor"] == cursor

        # 追加 2 条后同一 cursor 只读新序列。
        await _append(entries=[_entry(6), _entry(7)])
        fresh = await api.get(
            f"/service-logs/sources/ctl_api/entries?cursor={cursor}", token=admin
        )
        assert fresh.status == 200, fresh.json
        assert [item["sequence"] for item in fresh.data["items"]] == [6, 7]
        assert fresh.data["has_more"] is False

    _run(api_db, scenario)


def test_entries_filters_and_gaps(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        await _append(
            entries=[
                _entry(1, level="INFO", trace_id="tr-1"),
                _entry(2, level="ERROR", msg="炸了"),
                _entry(3, level="INFO", trace_id="tr-2"),
            ],
            gaps=[{"from_sequence": 4, "to_sequence": 5, "reason": "capacity"}],
        )

        errors = await api.get(
            "/service-logs/sources/ctl_api/entries?level=ERROR", token=admin
        )
        assert errors.status == 200, errors.json
        assert [item["sequence"] for item in errors.data["items"]] == [2]

        by_trace = await api.get(
            "/service-logs/sources/ctl_api/entries?trace_id=tr-2", token=admin
        )
        assert by_trace.status == 200, by_trace.json
        assert [item["sequence"] for item in by_trace.data["items"]] == [3]

        # 时间过滤：from 晚于全部条目 → 空页，但仍要给出推进后的 cursor。
        late = await api.get(
            "/service-logs/sources/ctl_api/entries?from=2026-12-02T00:00:00Z", token=admin
        )
        assert late.status == 200, late.json
        assert late.data["items"] == []
        assert late.data["next_cursor"]

        # 缺口随尾页返回，且只报字段白名单。
        await _append(entries=[_entry(6)], gaps=[{"from_sequence": 4, "to_sequence": 5,
                                                  "reason": "capacity"}])
        page = await api.get("/service-logs/sources/ctl_api/entries?limit=1", token=admin)
        assert page.status == 200, page.json
        (gap,) = page.data["gaps"]
        assert gap == {"reason": "capacity", "from_sequence": 4, "to_sequence": 5}

        # 游标绑定过滤器：换掉 level 后必须 400，不能静默改变语义。
        cursor = page.data["next_cursor"]
        mismatch = await api.get(
            f"/service-logs/sources/ctl_api/entries?level=ERROR&cursor={cursor}", token=admin
        )
        assert mismatch.status == 400, mismatch.raw
        assert mismatch.err == "common.bad_param"

    _run(api_db, scenario)


def test_entries_error_shapes(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        missing = await api.get("/service-logs/sources/nope/entries", token=admin)
        assert missing.status == 404, missing.raw
        assert missing.err == "log.source_not_found"

        # 已登记但从未收到数据：采集 unavailable 且无缓存 → 503。
        idle_meta = service_log._new_meta(
            "ctl_idle",
            scope="control",
            node_id=None,
            component=CONTROL,
            instance_id="api-idle",
            generation=1,
        )
        directory = service_log.source_dir("ctl_idle")
        directory.mkdir(parents=True, exist_ok=True)
        service_log._write_meta(directory, idle_meta)
        not_ready = await api.get("/service-logs/sources/ctl_idle/entries", token=admin)
        assert not_ready.status == 503, not_ready.raw
        assert not_ready.err == "common.not_ready"

        await _append("ctl_api", entries=[_entry(1)])
        await _append("ctl_other", entries=[_entry(1)])
        page = await api.get("/service-logs/sources/ctl_api/entries", token=admin)
        cursor = page.data["next_cursor"]
        assert cursor

        cross = await api.get(
            f"/service-logs/sources/ctl_other/entries?cursor={cursor}", token=admin
        )
        assert cross.status == 400, cross.raw
        assert cross.err == "common.bad_param"

        tampered = await api.get(
            f"/service-logs/sources/ctl_api/entries?cursor={_tamper(cursor)}", token=admin
        )
        assert tampered.status == 409, tampered.raw
        assert tampered.err == "log.cursor_expired"

        bad_level = await api.get(
            "/service-logs/sources/ctl_api/entries?level=TRACE", token=admin
        )
        assert bad_level.status == 400, bad_level.raw
        assert bad_level.err == "common.bad_param"

        bad_limit = await api.get(
            "/service-logs/sources/ctl_api/entries?limit=201", token=admin
        )
        assert bad_limit.status == 400, bad_limit.raw
        assert bad_limit.err == "common.bad_param"

        bad_range = await api.get(
            "/service-logs/sources/ctl_api/entries"
            "?from=2026-12-02T00:00:00Z&to=2026-12-01T00:00:00Z",
            token=admin,
        )
        assert bad_range.status == 400, bad_range.raw
        assert bad_range.err == "common.bad_param"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# GET /nodes/{id}/runtime-logs
# --------------------------------------------------------------------------- #
def test_runtime_logs_component_closed_set(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        missing = await api.get("/nodes/nd_1/runtime-logs", token=admin)
        assert missing.status == 400, missing.raw
        assert missing.err == "common.bad_param"

        # dfc-monitor 是控制源组件，不是 NODE 运行日志的两种组件之一。
        monitor = await api.get("/nodes/nd_1/runtime-logs?component=dfc-monitor", token=admin)
        assert monitor.status == 400, monitor.raw
        assert monitor.err == "common.bad_param"

        # 组件合法但该节点尚未上报过 → 来源不可见。
        empty = await api.get("/nodes/nd_1/runtime-logs?component=dfc-worker", token=admin)
        assert empty.status == 404, empty.raw
        assert empty.err == "log.source_not_found"

        # NODE 运行日志也只核 service_log，不要求 node 模块。
        normal = await _create_user(api, admin, "svclog_node_reader")
        denied = await api.get(
            "/nodes/nd_1/runtime-logs?component=dfc-worker", token=normal
        )
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"
        assert (denied.data or {}).get("module_id") == "service_log"

        # 只开 service_log、不给 node 的角色：授权通过，仅因来源不存在而 404。
        await _grant_service_log(api, admin, "normal", True)
        passed = await api.get(
            "/nodes/nd_1/runtime-logs?component=dfc-worker", token=normal
        )
        assert passed.status == 404, passed.raw
        assert passed.err == "log.source_not_found"
        # 还原 normal 出厂位（初始化不自动授权），避免影响同库的其他用例。
        await _grant_service_log(api, admin, "normal", False)

    _run(api_db, scenario)
