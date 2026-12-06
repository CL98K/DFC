"""依赖数据库存活状态（§9.17.2，2026-12-03 设计裁决）。

设计（接口契约 §9.17）没有「依赖组件存活状态的存储与只读端点」，本次最小实现补上：

1. 表 `public.dfc_dependency_status`（一行一个依赖组件，只读事实表）。
2. monitor 每轮巡检（默认 60s）用独立短连接 `SELECT 1` 探测并写回：
   成功 = `alive + ready + quality=valid`，同时刷新 `checked_at`（最近尝试）与
   `last_success_at`（上次成功）；
   失败 = `unknown + unknown + quality=unknown + quality_reason='probe_failed: query_failed'`，
   `checked_at` **前进到本次尝试**，`last_success_at` 保留上次成功值，证据版本不前进。
3. `GET /api/v1/system-status/dependencies` 只核 `service_log` 模块，纯读：不探测、
   不写库；读侧按 >180s 陈旧、未来 >30s 跨钟、无/非法时间降级 unknown；空表返回空
   `items`，不伪造占位。`last_success_at` 只认写入方落库的事实，读侧**从不回填**；
   缺成功事实的行不得投影 valid/ready/alive，原因码区分 `never_succeeded`
   （有尝试计数但一次没成功）与 `evidence_incomplete`（连尝试证据都没有）。
4. 库容量是**独立事实**（2026-12-04 裁决，task-54）：只由受限后台生产者按 60s 采集并
   落 `storage_*` 列；GET 只投影这几列，**不做任何容量查询**（不连库、不缓存、不超时
   兜底），`postgresql` 项固定输出
   `storage_bytes/storage_checked_at/storage_received_at/storage_quality/storage_reason/
   storage_revision`；>180s、未来 >30s 或时间自相矛盾一律 `unknown` + `bytes=null`，
   绝不用上次的数字冒充当前。

本文件钉住：成功/失败口径、180s 与跨钟边界、原因码不泄漏、空表、只读、授权、容量
投影口径与「读数不采集」，以及 `--once --no-supervise --dsn` 只上报不起进程。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

import support

from dfc.cli import monitor, preflight
from dfc.store import pg
from dfc.services.system import components
from dfc.common import timeutil

COMPONENT = "postgresql"
MONITOR_COMPONENT = "dfc-monitor"
ENDPOINT = "/system-status/dependencies"
UTC = timezone.utc


@pytest.fixture(autouse=True)
def _isolate_business_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """切断用例对宿主环境是否导出业务 secret 的依赖。

    `test_once_no_supervise_reports_and_spawns_nothing` 会真调 `monitor.main()`，
    启动时经 `preflight.check_monitor_environment` 检查进程环境：只要出现
    `MONITOR_FORBIDDEN_SECRETS` 中除 `DFC_DB_DSN` 之外的 secret（开发者机器或 CI 常
    导出 `DFC_SECRET_KEY`）就拒启、退出码 2。门禁行为正确，红的是测试不密闭。

    这里按门禁同一份名单逐个清空，`DFC_DB_DSN` 例外——它不在拒绝名单里，是否设置由
    各用例自己决定（本文件用 `--dsn` 显式指定测试库）。
    """

    allowed = frozenset(preflight.MONITOR_ALLOWED_SECRETS)
    for name in preflight.MONITOR_FORBIDDEN_SECRETS:
        if name in allowed:
            continue
        monkeypatch.delenv(name, raising=False)


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------


def _dependency_row(dsn: str) -> tuple | None:
    """依赖状态表里 postgresql 那一行（全部可变列，用于往返与纯读断言）。"""
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "SELECT component, liveness, readiness, checked_at, last_success_at,"
            " received_at, evidence_source, quality, quality_reason, evidence_revision"
            " FROM public.dfc_dependency_status WHERE component = %s",
            (COMPONENT,),
        ).fetchone()


def _dependency_count(dsn: str) -> int:
    with psycopg.connect(dsn) as conn:
        return conn.execute("SELECT count(*) FROM public.dfc_dependency_status").fetchone()[0]


def _component_row(dsn: str, component: str = MONITOR_COMPONENT) -> tuple | None:
    """monitor 自报的组件行（`dfc_component_status`，`scope='service'`）。"""
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "SELECT component, liveness, readiness, evidence_source, quality,"
            " evidence_revision FROM public.dfc_component_status"
            " WHERE scope = 'service' AND component = %s",
            (component,),
        ).fetchone()


def _seed_dependency(
    dsn: str,
    *,
    checked_at: datetime | None,
    last_success_at: datetime | None,
    liveness: str = "alive",
    readiness: str = "ready",
    quality: str = "valid",
    quality_reason: str | None = None,
    received_at: datetime | None = None,
    component: str = COMPONENT,
    attempt_count: int = 1,
    success_count: int = 1,
    storage_bytes: int | None = None,
    storage_checked_at: datetime | None = None,
    storage_received_at: datetime | None = None,
    storage_quality: str | None = None,
    storage_reason: str | None = None,
) -> None:
    """插入一行依赖事实。

    ``storage_*`` 是 2026-12-04 裁决后的**独立容量事实**（只由后台生产者写）。不传时按
    「从未采集」落库（quality=unknown / reason=not_reported / bytes NULL），与存量行升级
    后拿到的列默认值一致；quality=valid 必须同时给 bytes 与 checked_at（表上有 CHECK）。
    """

    assert success_count <= attempt_count, (attempt_count, success_count)
    storage_quality = storage_quality or "unknown"
    if storage_reason is None:
        storage_reason = "ok" if storage_quality == "valid" else "not_reported"
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO public.dfc_dependency_status"
            " (component, liveness, readiness, checked_at, last_success_at,"
            "  received_at, evidence_source, quality, quality_reason,"
            "  attempt_count, success_count, storage_bytes, storage_checked_at,"
            "  storage_received_at, storage_quality, storage_reason)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'monitor', %s, %s, %s, %s, %s, %s,"
            "         %s, %s, %s)",
            (
                component,
                liveness,
                readiness,
                checked_at,
                last_success_at,
                received_at or timeutil.utcnow(),
                quality,
                quality_reason,
                attempt_count,
                success_count,
                storage_bytes,
                storage_checked_at,
                storage_received_at,
                storage_quality,
                storage_reason,
            ),
        )


def _database_size(dsn: str) -> int:
    """当前库占用字节数（与被测实现同一条只读查询，作为交叉核对基准）。"""
    with psycopg.connect(dsn) as conn:
        return int(conn.execute("SELECT pg_database_size(current_database())").fetchone()[0])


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


#: 容量事实的六个投影字段（2026-12-04 裁决后 `postgresql` 项**固定**带上，不再随 alive 出现）。
STORAGE_KEYS = {
    "storage_bytes",
    "storage_checked_at",
    "storage_received_at",
    "storage_quality",
    "storage_reason",
    "storage_revision",
}

ITEM_KEYS = {
    "component",
    "liveness",
    "readiness",
    "checked_at",
    "last_success_at",
    "received_at",
    "age_sec",
    "stale",
    "evidence_source",
    "quality",
    "quality_reason",
    "evidence_revision",
} | STORAGE_KEYS


def _storage_fact(dsn: str) -> tuple | None:
    """库里 `postgresql` 行的容量列（用于「读侧不改库/不改写数字」的往返断言）。"""
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "SELECT storage_bytes, storage_checked_at, storage_received_at,"
            " storage_quality, storage_reason, storage_revision"
            " FROM public.dfc_dependency_status WHERE component = %s",
            (COMPONENT,),
        ).fetchone()


# ---------------------------------------------------------------------------
# 1. 探测成功 → alive + ready + valid；checked_at 与 last_success_at 同一时刻
# ---------------------------------------------------------------------------


def test_probe_success_reports_alive_ready_valid(api_db: str) -> None:
    """成功口径：两个时间列都前进，端点只读回同一事实并给出 age/stale。"""

    result = monitor.probe_dependency(api_db)
    assert result["component"] == COMPONENT, result
    assert (result["liveness"], result["readiness"], result["quality"]) == (
        "alive",
        "ready",
        "valid",
    ), result
    assert result["quality_reason"] is None, result
    assert result["checked_at"] is not None, result
    assert result["last_success_at"] == result["checked_at"], result
    assert result["evidence_source"] == monitor.DEPENDENCY_SOURCE, result

    row = _dependency_row(api_db)
    assert row is not None, "探测成功必须写一行"
    (
        component,
        liveness,
        readiness,
        checked_at,
        last_success_at,
        received_at,
        source,
        quality,
        reason,
        revision,
    ) = row
    assert (component, liveness, readiness, source, quality) == (
        COMPONENT,
        "alive",
        "ready",
        monitor.DEPENDENCY_SOURCE,
        "valid",
    ), row
    assert reason is None, row
    assert checked_at is not None and last_success_at == checked_at, row
    assert received_at is not None and checked_at <= received_at, row
    assert int(revision) >= 1, row

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        assert set(resp.data) == {"items", "snapshot_revision"}, resp.data
        assert len(resp.data["items"]) == 1, resp.data
        item = resp.data["items"][0]
        assert set(item) == ITEM_KEYS, item
        assert (item["component"], item["liveness"], item["readiness"]) == (
            COMPONENT,
            "alive",
            "ready",
        ), item
        assert item["quality"] == "valid", item
        assert item["quality_reason"] is None, item
        assert item["checked_at"] is not None, item
        assert item["last_success_at"] == item["checked_at"], item
        assert item["stale"] is False, item
        assert 0 <= item["age_sec"] <= 10, item
        assert item["evidence_source"] == monitor.DEPENDENCY_SOURCE, item
        assert item["evidence_revision"] == int(revision), (item, row)
        # 快照修订取基本事实与容量事实修订的最大值（delta §14 裁决 ③）。
        assert resp.data["snapshot_revision"] == max(
            int(revision), _storage_fact(api_db)[5]
        ), resp.data

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 2. 探测失败 → checked_at 前进、last_success_at 保留、状态 unknown
# ---------------------------------------------------------------------------


def test_probe_failure_advances_checked_at_and_keeps_last_success(api_db: str) -> None:
    """失败不冒充当前也不抹掉历史：checked_at=本次尝试，last_success_at=上次成功。"""

    monitor.probe_dependency(api_db)
    before = _dependency_row(api_db)
    assert before is not None
    _, _, _, checked_before, last_success_before, _, _, quality_before, _, revision_before = before
    assert quality_before == "valid", before
    assert last_success_before == checked_before, before

    result = monitor.probe_dependency(api_db, probe_sql="SELECT 1/0")
    assert (result["liveness"], result["readiness"], result["quality"]) == (
        "unknown",
        "unknown",
        "unknown",
    ), result
    assert result["quality_reason"] == "probe_failed: query_failed", result
    assert result["checked_at"] is not None, "失败也要记录本次尝试时刻"
    assert result["last_success_at"] is not None, result

    after = _dependency_row(api_db)
    assert after is not None
    (
        _,
        liveness,
        readiness,
        checked_after,
        last_success_after,
        received_after,
        _,
        quality,
        reason,
        revision,
    ) = after
    assert (liveness, readiness, quality) == ("unknown", "unknown", "unknown"), after
    assert reason == "probe_failed: query_failed", after
    assert checked_after > checked_before, "checked_at 必须前进到本次尝试"
    assert last_success_after == last_success_before, "last_success_at 必须保留上次成功"
    assert received_after >= checked_after, after
    # 2026-12-04 裁决 ③：每个被接受的尝试（**含失败**）都推进 evidence_revision 与
    # storage_revision —— 修订号回答「读到的是哪一次尝试」，不回答「成功还是失败」；
    # 判断成败必须读 items 里的 liveness/quality，不能拿修订号推断。
    assert int(revision) > int(revision_before), (after, before)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["liveness"], item["readiness"], item["quality"]) == (
            "unknown",
            "unknown",
            "unknown",
        ), item
        assert item["quality_reason"] == "probe_failed: query_failed", item
        assert item["checked_at"] == timeutil.fmt(checked_after), item
        assert item["last_success_at"] == timeutil.fmt(last_success_before), item
        assert item["stale"] is False, "刚失败过一次不算陈旧；陈旧由读取年龄决定"
        assert item["evidence_revision"] == int(revision), (item, after)

    _run(api_db, _scenario)


def test_probe_recovery_after_failure_restores_success(api_db: str) -> None:
    """三态：成功 → 失败 → 恢复。恢复是**新的成功事实**：刷新 last_success_at 并抬证据版本。"""

    monitor.probe_dependency(api_db)
    first = _dependency_row(api_db)
    assert first is not None
    _, _, _, checked1, success1, _, _, quality1, _, revision1 = first
    assert quality1 == "valid", first
    assert success1 == checked1, first

    monitor.probe_dependency(api_db, probe_sql="SELECT 1/0")
    failed = _dependency_row(api_db)
    assert failed is not None
    _, _, _, checked2, success2, received2, _, quality2, reason2, revision2 = failed
    assert quality2 == "unknown", failed
    assert reason2 == "probe_failed: query_failed", failed
    assert checked2 > checked1, "失败要前进 checked_at"
    assert success2 == success1, "失败不得改 last_success_at"
    assert int(revision2) > int(revision1), "失败也是被接受的尝试，修订必须前进（裁决 ③）"

    recovered = monitor.probe_dependency(api_db)
    assert (recovered["liveness"], recovered["readiness"], recovered["quality"]) == (
        "alive",
        "ready",
        "valid",
    ), recovered
    assert recovered["quality_reason"] is None, recovered

    row = _dependency_row(api_db)
    assert row is not None
    _, _, _, checked3, success3, received3, _, quality3, reason3, revision3 = row
    assert quality3 == "valid" and reason3 is None, row
    assert checked3 > checked2, "恢复要记录新的尝试时刻"
    assert success3 == checked3, "恢复后上次成功=本次成功时刻"
    assert success3 > success2, "上次成功必须前进到恢复时刻"
    assert received3 >= received2, row
    assert int(revision3) > int(revision2), "成功事实要抬证据版本"

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["liveness"], item["readiness"], item["quality"]) == (
            "alive",
            "ready",
            "valid",
        ), item
        assert item["checked_at"] == timeutil.fmt(checked3), item
        assert item["last_success_at"] == timeutil.fmt(checked3), item
        assert item["quality_reason"] is None, item
        assert item["stale"] is False, item

    _run(api_db, _scenario)


def test_never_succeeded_row_returns_null_last_success(api_db: str) -> None:
    """首次探测就失败：last_success_at 落 NULL，读侧返回 null（不回填 checked_at）。"""

    assert _dependency_count(api_db) == 0, "api_db 应已清场"
    result = monitor.probe_dependency(api_db, probe_sql="SELECT 1/0")
    assert result["last_success_at"] is None, result
    assert result["checked_at"] is not None, result

    row = _dependency_row(api_db)
    assert row is not None
    assert row[4] is None, "从未成功时库内 last_success_at 必须是 NULL"

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert item["last_success_at"] is None, item
        assert item["checked_at"] is not None, item
        assert (item["liveness"], item["quality"]) == ("unknown", "unknown"), item
        # 原因码说明「没有成功证据」：写入方的稳定失败码（不泄漏异常文本）。
        assert item["quality_reason"] == "probe_failed: query_failed", item

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 3. 空表 → 空 items；读接口不写表、不触发探测
# ---------------------------------------------------------------------------


def test_endpoint_empty_table_returns_empty_items(api_db: str) -> None:
    """没有探测事实时返回空 items（不伪造 unknown 占位），且读接口不写表。"""

    assert _dependency_count(api_db) == 0, "api_db 应已清场"

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        assert resp.data == {"items": [], "snapshot_revision": 0}, resp.data

    _run(api_db, _scenario)
    assert _dependency_count(api_db) == 0, "读端点不得写表/触发探测"


# ---------------------------------------------------------------------------
# 4. 授权：只核 service_log 模块
# ---------------------------------------------------------------------------


def test_dependencies_requires_service_log(api_db: str) -> None:
    """normal 未授予 `service_log`：403，且 data 只含 module_id=service_log。"""

    monitor.probe_dependency(api_db)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        normal = await _create_user(api, admin, "t23_normal_denied")
        denied = await api.get(ENDPOINT, token=normal)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw
        assert denied.data == {"module_id": "service_log"}, denied.data

    _run(api_db, _scenario)


def test_dependencies_grants_only_service_log(api_db: str) -> None:
    """normal 只打开 service_log（关掉 overview/node）：依赖端点仍 200。"""

    monitor.probe_dependency(api_db)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        normal = await _create_user(api, admin, "t23_normal_granted")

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

        resp = await api.get(ENDPOINT, token=normal)
        assert resp.status == 200, resp.raw
        assert len(resp.data["items"]) == 1, resp.data
        assert set(resp.data["items"][0]) == ITEM_KEYS, resp.data

    _run(api_db, _scenario)


# ---------------------------------------------------------------------------
# 5. 端点纯读：行数、时间、版本一字不差
# ---------------------------------------------------------------------------


def test_endpoint_is_pure_read(api_db: str) -> None:
    """两次 GET 前后状态表整行不变：读接口不探测、不推进 revision。"""

    moment = timeutil.utcnow()
    _seed_dependency(api_db, checked_at=moment, last_success_at=moment)
    before = _dependency_row(api_db)
    count_before = _dependency_count(api_db)
    assert before is not None and count_before == 1

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        for _ in range(2):
            resp = await api.get(ENDPOINT, token=admin)
            assert resp.status == 200, resp.raw
            assert resp.data["items"][0]["liveness"] == "alive", resp.data

    _run(api_db, _scenario)
    assert _dependency_count(api_db) == count_before
    assert _dependency_row(api_db) == before, "GET 不得改任何列（含 received_at/revision）"


class _NoProbePsycopg:
    """``monitor.psycopg`` 的替身：任何 ``connect`` 都说明 GET 走了探测路径。"""

    def __init__(self) -> None:
        self.connects: list[tuple] = []

    def connect(self, *args, **kwargs):  # noqa: ANN002, ANN003 —— 只为拦截
        self.connects.append(args)
        raise AssertionError("GET 系统状态不得建立依赖探测连接")


def test_get_dependencies_never_opens_dependency_connection(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET 零探测连接：连 ``monitor.psycopg.connect`` 一次都不许调，且整行不变。"""

    moment = timeutil.utcnow()
    _seed_dependency(api_db, checked_at=moment, last_success_at=moment)
    before = _dependency_row(api_db)
    assert before is not None

    fake = _NoProbePsycopg()
    monkeypatch.setattr(monitor, "psycopg", fake)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        for _ in range(2):
            resp = await api.get(ENDPOINT, token=admin)
            assert resp.status == 200, resp.raw
            item = resp.data["items"][0]
            assert item["quality"] == "valid", item
            assert item["last_success_at"] == timeutil.fmt(moment), item

    _run(api_db, _scenario)
    assert fake.connects == [], "GET 触发了依赖探测连接"
    assert _dependency_row(api_db) == before, "GET 不得写库（含 received_at/revision）"


# ---------------------------------------------------------------------------
# 6. 读侧陈旧折算：>180s 降级 unknown + stale，但不改库
# ---------------------------------------------------------------------------


def test_stale_evidence_degrades_to_unknown_read_side(api_db: str) -> None:
    """181s 前的证据读侧降级 unknown + stale=True；原始行保持 valid 不动。"""

    moment = datetime.now(UTC).replace(microsecond=0)
    _seed_dependency(
        api_db,
        checked_at=moment - timedelta(seconds=181),
        last_success_at=moment - timedelta(seconds=181),
        received_at=moment,
    )
    before = _dependency_row(api_db)
    assert before is not None and before[7] == "valid"

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["liveness"], item["readiness"], item["quality"]) == (
            "unknown",
            "unknown",
            "unknown",
        ), item
        assert item["stale"] is True, item
        assert item["age_sec"] >= 181, item
        assert item["quality_reason"] == "stale", item

    _run(api_db, _scenario)
    assert _dependency_row(api_db) == before, "读侧降级不得回写"


def test_201s_evidence_degrades_to_unknown(api_db: str) -> None:
    """201s（>180s）前的证据一律降级 unknown；两个时间列原样返回，不互相顶替。"""

    moment = datetime.now(UTC).replace(microsecond=0)
    checked = moment - timedelta(seconds=201)
    _seed_dependency(api_db, checked_at=checked, last_success_at=checked, received_at=moment)
    before = _dependency_row(api_db)
    assert before is not None and before[7] == "valid"

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["liveness"], item["readiness"], item["quality"]) == (
            "unknown",
            "unknown",
            "unknown",
        ), item
        assert item["stale"] is True, item
        assert item["age_sec"] >= 201, item
        assert item["quality_reason"] == "stale", item
        assert item["checked_at"] == timeutil.fmt(checked), item
        assert item["last_success_at"] == timeutil.fmt(checked), item

    _run(api_db, _scenario)
    assert _dependency_row(api_db) == before, "读侧降级不得回写"


# ---------------------------------------------------------------------------
# 7. 纯函数边界：180s、跨钟 30s、无/非法时间、原因码收敛
# ---------------------------------------------------------------------------


NOW = datetime(2026, 12, 3, 2, 0, 0, tzinfo=UTC)


def _row(**overrides) -> dict:
    row = {
        "component": COMPONENT,
        "liveness": "alive",
        "readiness": "ready",
        "checked_at": NOW,
        "last_success_at": NOW,
        "received_at": NOW,
        "evidence_source": "monitor",
        "quality": "valid",
        "quality_reason": None,
        "evidence_revision": 1,
    }
    row.update(overrides)
    return row


def test_evaluate_dependency_row_180s_boundary() -> None:
    """>180s 才 stale：恰好 180s 仍是当前事实。"""

    exact = components.evaluate_dependency_row(
        _row(checked_at=NOW - timedelta(seconds=180), last_success_at=NOW - timedelta(seconds=180)),
        NOW,
    )
    assert (exact["liveness"], exact["quality"], exact["stale"]) == ("alive", "valid", False), exact
    assert exact["age_sec"] == 180, exact

    stale = components.evaluate_dependency_row(
        _row(checked_at=NOW - timedelta(seconds=181), last_success_at=NOW - timedelta(seconds=181)),
        NOW,
    )
    assert (stale["liveness"], stale["quality"], stale["stale"]) == ("unknown", "unknown", True), stale
    assert stale["age_sec"] == 181, stale


def test_evaluate_dependency_row_clock_skew_boundary() -> None:
    """未来 +30s 容忍（age 归 0）；+31s 按跨钟降级，且不标 stale。"""

    within = components.evaluate_dependency_row(
        _row(checked_at=NOW + timedelta(seconds=30), last_success_at=NOW),
        NOW,
    )
    assert within["liveness"] == "alive", within
    assert within["age_sec"] == 0, within
    assert within["stale"] is False, within

    skewed = components.evaluate_dependency_row(
        _row(checked_at=NOW + timedelta(seconds=31), last_success_at=NOW),
        NOW,
    )
    assert (skewed["liveness"], skewed["quality"], skewed["stale"]) == (
        "unknown",
        "unknown",
        True,
    ), skewed
    assert skewed["quality_reason"] == "invalid_evidence", skewed


def test_evaluate_dependency_row_missing_or_invalid_checked_at() -> None:
    """无时间/非法时间都不可信：unknown + stale，不拿 received_at 冒充。"""

    for checked in (None, "2026-12-03T02:00:00+00:00"):
        item = components.evaluate_dependency_row(
            _row(checked_at=checked, last_success_at=None), NOW
        )
        assert (item["liveness"], item["quality"], item["stale"]) == (
            "unknown",
            "unknown",
            True,
        ), (checked, item)
        assert item["checked_at"] is None, (checked, item)
        assert item["quality_reason"] == "invalid_evidence", item


def test_evaluate_dependency_row_sanitizes_legacy_reason() -> None:
    """历史行可能存过异常文本：读侧收敛为 probe_failed，不泄漏账号/主机。"""

    item = components.evaluate_dependency_row(
        _row(
            checked_at=NOW,
            last_success_at=NOW - timedelta(seconds=45),
            liveness="unknown",
            readiness="unknown",
            quality="unknown",
            quality_reason="probe_failed: OperationalError: password=111111 host=127.0.0.1",
        ),
        NOW,
    )
    assert item["quality_reason"] == "probe_failed", item
    assert "111111" not in json.dumps(item), item
    assert item["last_success_at"] == timeutil.fmt(NOW - timedelta(seconds=45)), item


def test_evaluate_dependency_row_never_backfills_last_success() -> None:
    """列上线前的历史成功行没有 last_success_at：返回 null、三项降级，绝不用 checked_at 回填。"""

    item = components.evaluate_dependency_row(
        _row(last_success_at=None, checked_at=NOW - timedelta(seconds=5), quality="valid"),
        NOW,
    )
    assert item["last_success_at"] is None, item
    assert item["checked_at"] == timeutil.fmt(NOW - timedelta(seconds=5)), item
    assert item["last_success_at"] != item["checked_at"], "不得把最近尝试冒充上次成功"
    # 没有成功事实的行不得投影 valid/ready/alive（2026-12-04 裁决 §9.17.1）。
    assert (item["liveness"], item["readiness"], item["quality"]) == (
        "unknown",
        "unknown",
        "unknown",
    ), item
    # 连尝试计数都没有（历史行）：只能说「证据不全」，不能说「从未成功」。
    assert item["quality_reason"] == "evidence_incomplete", item

    # 生产者尝试过 2 次、成功 0 次：已证实从未成功，原因码收紧，但仍不得 valid。
    proven = components.evaluate_dependency_row(
        _row(
            last_success_at=None,
            checked_at=NOW,
            quality="valid",
            attempt_count=2,
            success_count=0,
        ),
        NOW,
    )
    assert (proven["liveness"], proven["quality"]) == ("unknown", "unknown"), proven
    assert proven["quality_reason"] == "never_succeeded", proven

    # 计数自相矛盾（有成功但没成功时刻）：按证据不全处理，不拿计数冒充成功。
    weird = components.evaluate_dependency_row(
        _row(
            last_success_at=None,
            checked_at=NOW,
            quality="valid",
            attempt_count=2,
            success_count=1,
        ),
        NOW,
    )
    assert weird["quality"] == "unknown", weird
    assert weird["quality_reason"] == "evidence_incomplete", weird


# ---------------------------------------------------------------------------
# 8. 采集节流：默认 60s 一次，不是每个 tick 都探
# ---------------------------------------------------------------------------


def test_dependency_probe_throttled_to_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    """首轮必探；间隔未到不探；到点再探（不依赖真实时钟）。"""

    monkeypatch.setattr(monitor.common, "emit", lambda *a, **k: None)
    assert monitor.DEPENDENCY_INTERVAL_SECONDS == 60.0

    clock = [1000.0]
    calls: list[int] = []

    def _probe() -> dict:
        calls.append(1)
        return {
            "component": COMPONENT,
            "liveness": "alive",
            "readiness": "ready",
            "quality": "valid",
            "quality_reason": None,
            "duration_ms": 0.1,
            "evidence_revision": 1,
        }

    supervisor = monitor.Supervisor(
        node_id="nd_t23",
        roles=(),
        clock=lambda: clock[0],
        probe=_probe,
        no_supervise=True,
    )
    assert supervisor.tick(), "首轮必须探测"
    clock[0] += 30
    assert supervisor.tick() == [], "未到 60s 不应再探"
    clock[0] += 30
    assert supervisor.tick() == [], "满 60s 仍写库，但状态未变不应重复事件"
    assert len(calls) == 2, calls


# ---------------------------------------------------------------------------
# 9. `--once --no-supervise --dsn`：只探测 + 自报，不拉起任何控制
# ---------------------------------------------------------------------------


def test_once_no_supervise_reports_and_spawns_nothing(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """四个控制手工启动时用得上：一次上报后退出，计划行都没有。"""

    def _forbidden_spawn(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("--no-supervise 不应拉起任何子进程")

    emitted: list[tuple[str, dict]] = []

    def _capture(event: str, **fields) -> None:  # noqa: ANN003
        emitted.append((event, fields))

    monkeypatch.setattr(monitor.subprocess, "Popen", _forbidden_spawn)
    monkeypatch.setattr(monitor.common, "setup_logging", lambda *a, **k: None)
    monkeypatch.setattr(monitor.common, "emit", _capture)
    # 宿主机的 dfc-monitor.env 可能配了生产 DFC_DB_DSN（env 文件优先于 --dsn）；
    # 测试必须显式走命令行 DSN，否则会去探测生产库而不是本用例的 dfc_test_b1。
    monkeypatch.setattr(
        preflight,
        "resolve_dependency_dsn",
        lambda cli_dsn, env=None: (cli_dsn, "cli_compat"),
    )

    code = monitor.main(["--once", "--no-supervise", "--dsn", api_db])
    assert code == monitor.common.EXIT_OK, code

    row = _dependency_row(api_db)
    assert row is not None, "给了 --dsn 就必须真探一次并落库"
    assert (row[1], row[2], row[7]) == ("alive", "ready", "valid"), row
    assert row[3] is not None and row[4] == row[3], row

    self_row = _component_row(api_db)
    assert self_row is not None, "monitor 必须自报组件状态"
    component, liveness, readiness, source, quality, _ = self_row
    assert (component, liveness, readiness, source, quality) == (
        MONITOR_COMPONENT,
        "alive",
        "ready",
        "self",
        "valid",
    ), self_row

    reports = [fields for name, fields in emitted if name == "monitor_report"]
    assert len(reports) == 1, emitted
    report = reports[0]
    assert report["supervise"] is False, report
    assert {item["state"] for item in report["controls"]} == {"not_started"}, report
    assert all(item["pid"] is None for item in report["controls"]), report
    assert report["dependency"]["component"] == COMPONENT, report
    assert report["dependency"]["liveness"] == "alive", report
    assert report["dependency"]["last_success_at"] is not None, report


# ---------------------------------------------------------------------------
# 10. 容量事实的读侧投影（2026-12-04 裁决 §9.17.3，task-54）
#
# 边界：容量只由受限后台生产者（dfc/cli/monitor.py，60s 一轮）采集并落 storage_* 列；
# 读侧**只投影**这几列。本节的计数断言就是为了钉死「GET 不采集」——一旦有人把
# pg_database_size、5s 预算或 300s 缓存加回读路径，下面的用例会在库调用层直接暴露。
# ---------------------------------------------------------------------------


def _capture_sql(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """记录一次请求内经 ``pg.Database`` 发出的全部 SQL（只包两个原语，避免重复计数）。

    ``fetch_value`` 内部走 ``fetch_one``，所以包 ``fetch_all``/``fetch_one``/``execute``/
    ``executemany`` 四个原语即可覆盖全部读写路径，``fetch_value`` 会被 ``fetch_one`` 计到。
    """

    seen: list[str] = []
    for name in ("fetch_all", "fetch_one", "execute", "executemany"):
        original = getattr(pg.Database, name, None)
        if original is None:  # pragma: no cover - Database 接口变化的防御
            continue

        async def counting(self, sql, *args, _original=original, **kwargs):  # type: ignore[no-untyped-def]
            seen.append(str(sql))
            return await _original(self, sql, *args, **kwargs)

        monkeypatch.setattr(pg.Database, name, counting, raising=False)
    return seen


def _module_string_constants(module: object) -> list[str]:
    """模块内所有函数/方法的字符串常量（SQL 字面量都在这里；注释与文档不算）。"""

    texts: list[str] = []
    for value in vars(module).values():
        code = getattr(value, "__code__", None)
        if code is None:
            continue
        texts.extend(item for item in code.co_consts if isinstance(item, str))
    return texts


def _bump_storage_fact(dsn: str, *, size: int, moment: datetime) -> None:
    """模拟生产者完成一次新容量尝试：数值前进 + ``storage_revision`` 取序列下一个值。"""

    with psycopg.connect(dsn) as conn:
        conn.execute(
            "UPDATE public.dfc_dependency_status"
            " SET storage_bytes = %s, storage_checked_at = %s, storage_received_at = %s,"
            "     storage_quality = 'valid', storage_reason = 'ok',"
            "     storage_revision = nextval('public.dfc_dependency_status_revision_seq')"
            " WHERE component = %s",
            (size, moment, moment, COMPONENT),
        )


def _bump_evidence_revision(dsn: str) -> None:
    """模拟生产者完成一次基本连接探测：只推进 ``evidence_revision``。"""

    with psycopg.connect(dsn) as conn:
        conn.execute(
            "UPDATE public.dfc_dependency_status"
            " SET evidence_revision = nextval('public.dfc_dependency_status_revision_seq')"
            " WHERE component = %s",
            (COMPONENT,),
        )


def test_get_never_queries_database_size(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET 不采集容量：一次 ``pg_database_size`` 都不发，只发一条只读事实 SELECT。"""

    moment = timeutil.utcnow()
    size = 5 * 1024**3
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=moment,
        storage_bytes=size,
        storage_checked_at=moment,
        storage_received_at=moment,
        storage_quality="valid",
    )
    seen = _capture_sql(monkeypatch)
    before = _storage_fact(api_db)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        for _ in range(3):
            resp = await api.get(ENDPOINT, token=admin)
            assert resp.status == 200, resp.raw
            item = resp.data["items"][0]
            # 每次 GET 都原样拿到库里的数字（不是「缓存里的上次值」）。
            assert item["storage_bytes"] == size, item
            assert item["storage_quality"] == "valid", item

    _run(api_db, _scenario)

    capacity = [sql for sql in seen if "pg_database_size" in sql]
    assert capacity == [], f"GET 不得采集容量（发现容量查询）：{capacity}"
    dependency_reads = [sql for sql in seen if "dfc_dependency_status" in sql]
    assert len(dependency_reads) == 3, dependency_reads
    assert all(sql.lstrip().upper().startswith("SELECT") for sql in dependency_reads), (
        dependency_reads
    )
    # 结构性保证：读路径上不再存在任何容量采集入口，模块源码里也没有这条查询。
    for gone in (
        "database_storage_bytes",
        "_cached_storage_bytes",
        "_remember_storage_bytes",
        "_storage_cache_key",
        "_STORAGE_CACHE",
        "_STORAGE_SQL",
        "STORAGE_CACHE_SECONDS",
        "STORAGE_TIMEOUT_SECONDS",
    ):
        assert not hasattr(components, gone), f"读侧容量采集入口应已删除：{gone}"
    assert not [
        literal
        for literal in _module_string_constants(components)
        if "pg_database_size" in literal
    ], "读侧不得残留任何容量查询字面量"
    assert _storage_fact(api_db) == before, "GET 不得改库"


def test_storage_fact_projected_verbatim(api_db: str) -> None:
    """库里的容量事实被逐字段投影；非 postgresql 行不带 storage_* 键。"""

    moment = timeutil.utcnow()
    size = _database_size(api_db)  # 交叉核对基准：直接量一次库，证明数字来自落库事实
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=moment,
        storage_bytes=size,
        storage_checked_at=moment,
        storage_received_at=moment,
        storage_quality="valid",
        storage_reason="ok",
    )
    _seed_dependency(api_db, checked_at=moment, last_success_at=moment, component="redis")
    stored = _storage_fact(api_db)
    assert stored is not None and stored[5] >= 1, stored

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        by_component = {item["component"]: item for item in resp.data["items"]}
        assert set(by_component) == {COMPONENT, "redis"}, resp.data
        item = by_component[COMPONENT]
        assert set(item) == ITEM_KEYS, item
        assert size > 0, size
        assert item["storage_bytes"] == size, item
        assert item["storage_bytes"] == stored[0], (item, stored)
        assert item["storage_checked_at"] == timeutil.fmt(moment), item
        assert item["storage_received_at"] == timeutil.fmt(moment), item
        assert (item["storage_quality"], item["storage_reason"]) == ("valid", "ok"), item
        assert item["storage_revision"] == stored[5], (item, stored)
        # 快照修订取全部投影事实修订的最大值（§9.17.2 ③：读侧聚合，不落列）。
        observed = [it["evidence_revision"] for it in resp.data["items"]]
        observed += [
            it["storage_revision"]
            for it in resp.data["items"]
            if it.get("storage_revision") is not None
        ]
        assert resp.data["snapshot_revision"] == max(observed), resp.data
        # 容量是 PostgreSQL 专属事实，别的组件没有这一组键。
        assert STORAGE_KEYS.isdisjoint(by_component["redis"]), by_component["redis"]

    _run(api_db, _scenario)
    assert _storage_fact(api_db) == stored, "投影不得改写库里的容量事实"


def test_storage_stale_beyond_180s_projects_unknown(api_db: str) -> None:
    """容量观测 >180s：投影 unknown + stale + bytes=null，不用旧数字冒充当前。"""

    moment = timeutil.utcnow()
    stale_at = moment - timedelta(seconds=181)
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=moment,
        storage_bytes=123456789,
        storage_checked_at=stale_at,
        storage_received_at=stale_at,
        storage_quality="valid",
    )
    kept = _storage_fact(api_db)

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["storage_quality"], item["storage_reason"]) == ("unknown", "stale"), item
        assert item["storage_bytes"] is None, item
        # 历史时间与修订号照实回传：读侧只降级质量，不篡改事实。
        assert item["storage_checked_at"] == timeutil.fmt(stale_at), item
        assert item["storage_received_at"] == timeutil.fmt(stale_at), item
        assert item["storage_revision"] == kept[5], (item, kept)
        # 存活口径与本项无关：容量过期不得把 PostgreSQL 判成不可用，反之亦然。
        assert (item["liveness"], item["quality"]) == ("alive", "valid"), item

    _run(api_db, _scenario)
    assert _storage_fact(api_db) == kept, "读侧降级不得回写容量事实"


def test_storage_fact_independent_of_liveness(api_db: str) -> None:
    """探测失败（liveness=unknown）不影响容量投影：两条事实互不冒充（§9.17.2 ④）。"""

    moment = timeutil.utcnow()
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=moment - timedelta(seconds=120),
        liveness="unknown",
        readiness="unknown",
        quality="unknown",
        quality_reason="probe_failed: query_failed",
        storage_bytes=987654321,
        storage_checked_at=moment,
        storage_received_at=moment,
        storage_quality="valid",
    )

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        item = resp.data["items"][0]
        assert (item["liveness"], item["quality"]) == ("unknown", "unknown"), item
        assert item["quality_reason"] == "probe_failed: query_failed", item
        assert set(item) == ITEM_KEYS, "容量键恒定存在，不随 alive 出现/消失"
        assert item["storage_bytes"] == 987654321, item
        assert (item["storage_quality"], item["storage_reason"]) == ("valid", "ok"), item

    _run(api_db, _scenario)


def test_snapshot_revision_monotonic_across_both_facts(api_db: str) -> None:
    """snapshot_revision = max(evidence, storage)，且任一事实推进都只增不减。"""

    moment = timeutil.utcnow()
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=moment,
        storage_bytes=1024,
        storage_checked_at=moment,
        storage_received_at=moment,
        storage_quality="valid",
    )
    snapshots: list[int] = []

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()

        async def _snapshot() -> dict:
            resp = await api.get(ENDPOINT, token=admin)
            assert resp.status == 200, resp.raw
            item = resp.data["items"][0]
            snapshot = resp.data["snapshot_revision"]
            assert snapshot >= item["evidence_revision"], (snapshot, item)
            assert snapshot >= item["storage_revision"], (snapshot, item)
            snapshots.append(snapshot)
            return resp.data

        first = await _snapshot()
        # 事实未变：重复 GET 的快照必须稳定（不因读取而漂移）。
        second = await _snapshot()
        assert second["snapshot_revision"] == first["snapshot_revision"], (first, second)

        # 生产者完成一次容量尝试：容量修订前进，快照必须跟着前进。
        _bump_storage_fact(api_db, size=2048, moment=timeutil.utcnow())
        after_storage = await _snapshot()
        assert after_storage["items"][0]["storage_bytes"] == 2048, after_storage
        assert after_storage["snapshot_revision"] > snapshots[-2], (snapshots, after_storage)

        # 生产者又完成一次基本探测：证据修订前进，快照继续前进。
        _bump_evidence_revision(api_db)
        after_evidence = await _snapshot()
        assert after_evidence["snapshot_revision"] > after_storage["snapshot_revision"], (
            after_storage,
            after_evidence,
        )
        item = after_evidence["items"][0]
        assert after_evidence["snapshot_revision"] == max(
            item["evidence_revision"], item["storage_revision"]
        ), after_evidence

    _run(api_db, _scenario)
    assert snapshots == sorted(snapshots), f"修订不得不单调：{snapshots}"


# ---------------------------------------------------------------------------
# 11. 纯函数边界：容量投影（180s / 跨钟 / 时间自相矛盾 / 半截事实）
# ---------------------------------------------------------------------------


def _storage_row(**overrides) -> dict:
    row = {
        "storage_bytes": 1024,
        "storage_checked_at": NOW,
        "storage_received_at": NOW,
        "storage_quality": "valid",
        "storage_reason": "ok",
        "storage_revision": 7,
    }
    row.update(overrides)
    return row


def test_evaluate_storage_row_180s_and_skew_boundaries() -> None:
    """恰好 180s 仍算当前；181s 过期；未来 +30s 容忍，+31s 按跨钟降级。"""

    at_180 = components.evaluate_storage_row(
        _storage_row(
            storage_checked_at=NOW - timedelta(seconds=180),
            storage_received_at=NOW - timedelta(seconds=180),
        ),
        NOW,
    )
    assert (at_180["storage_quality"], at_180["storage_reason"]) == ("valid", "ok"), at_180
    assert at_180["storage_bytes"] == 1024, at_180

    at_181 = components.evaluate_storage_row(
        _storage_row(
            storage_checked_at=NOW - timedelta(seconds=181),
            storage_received_at=NOW - timedelta(seconds=181),
        ),
        NOW,
    )
    assert (at_181["storage_quality"], at_181["storage_reason"]) == ("unknown", "stale"), at_181
    assert at_181["storage_bytes"] is None, at_181
    assert at_181["storage_revision"] == 7, "降级不清零修订号"

    skewed_ok = components.evaluate_storage_row(
        _storage_row(storage_checked_at=NOW + timedelta(seconds=30)), NOW
    )
    assert skewed_ok["storage_quality"] == "valid", skewed_ok

    skewed_bad = components.evaluate_storage_row(
        _storage_row(storage_checked_at=NOW + timedelta(seconds=31)), NOW
    )
    assert (skewed_bad["storage_quality"], skewed_bad["storage_reason"]) == (
        "unknown",
        "invalid_evidence",
    ), skewed_bad
    assert skewed_bad["storage_bytes"] is None, skewed_bad


def test_evaluate_storage_row_missing_or_inconsistent_times() -> None:
    """缺观测时刻 → not_reported；观测晚于接收 >30s → invalid_evidence。"""

    missing = components.evaluate_storage_row(
        _storage_row(storage_checked_at=None, storage_received_at=None), NOW
    )
    assert (missing["storage_quality"], missing["storage_reason"]) == (
        "unknown",
        "not_reported",
    ), missing
    assert missing["storage_bytes"] is None, missing
    assert missing["storage_checked_at"] is None, missing

    # 历史行写着 valid/ok 但没有观测时刻：仍按「没上报过」投影。
    legacy = components.evaluate_storage_row(
        _storage_row(storage_checked_at=None, storage_received_at=None), NOW
    )
    assert (legacy["storage_quality"], legacy["storage_reason"]) == (
        "unknown",
        "not_reported",
    ), legacy

    inconsistent = components.evaluate_storage_row(
        _storage_row(storage_received_at=NOW - timedelta(seconds=40)), NOW
    )
    assert (inconsistent["storage_quality"], inconsistent["storage_reason"]) == (
        "unknown",
        "invalid_evidence",
    ), inconsistent
    assert inconsistent["storage_bytes"] is None, inconsistent


def test_evaluate_storage_row_never_trusts_half_fact() -> None:
    """库里写着 valid 但缺数值/原因不符 → unknown；自由文本原因一律收敛。"""

    half = components.evaluate_storage_row(_storage_row(storage_bytes=None), NOW)
    assert (half["storage_quality"], half["storage_reason"]) == (
        "unknown",
        "invalid_evidence",
    ), half
    assert half["storage_bytes"] is None, half

    mismatched = components.evaluate_storage_row(_storage_row(storage_reason="stale"), NOW)
    assert (mismatched["storage_quality"], mismatched["storage_reason"]) == (
        "unknown",
        "stale",
    ), mismatched

    failed = components.evaluate_storage_row(
        _storage_row(storage_quality="unknown", storage_reason="probe_failed"), NOW
    )
    assert (failed["storage_quality"], failed["storage_reason"]) == (
        "unknown",
        "probe_failed",
    ), failed
    assert failed["storage_bytes"] is None, failed

    leaky = components.evaluate_storage_row(
        _storage_row(
            storage_quality="unknown",
            storage_reason="probe_failed: OperationalError: password=111111 host=127.0.0.1",
        ),
        NOW,
    )
    assert leaky["storage_reason"] == "invalid_evidence", leaky
    assert "111111" not in json.dumps(leaky), leaky

    garbage_revision = components.evaluate_storage_row(
        _storage_row(storage_revision="not-a-number", storage_bytes="12.5"), NOW
    )
    assert garbage_revision["storage_revision"] is None, garbage_revision
    assert garbage_revision["storage_bytes"] is None, garbage_revision


# ---------------------------------------------------------------------------
# 12. 缺成功事实：不得投影 valid/ready/alive（§9.17.1）
# ---------------------------------------------------------------------------


def test_missing_success_degrades_valid_row(api_db: str) -> None:
    """库写着 valid/alive 但没有成功时刻：三项降级，原因码区分两种缺失证据。"""

    moment = timeutil.utcnow()
    # 已证实从未成功：生产者尝试过 3 次，一次没成。
    _seed_dependency(
        api_db, checked_at=moment, last_success_at=None, attempt_count=3, success_count=0
    )
    # 只是缺成功证据：连尝试计数都没有（历史行），不能说「从未成功」。
    _seed_dependency(
        api_db,
        checked_at=moment,
        last_success_at=None,
        component="redis",
        attempt_count=0,
        success_count=0,
    )

    async def _scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get(ENDPOINT, token=admin)
        assert resp.status == 200, resp.raw
        by_component = {item["component"]: item for item in resp.data["items"]}

        item = by_component[COMPONENT]
        assert (item["liveness"], item["readiness"], item["quality"]) == (
            "unknown",
            "unknown",
            "unknown",
        ), item
        assert item["quality_reason"] == "never_succeeded", item
        assert item["last_success_at"] is None, item
        assert item["checked_at"] == timeutil.fmt(moment), "最近尝试时刻照实回传"
        assert item["stale"] is False, "时间新鲜只是缺成功证据，不是过期"

        other = by_component["redis"]
        assert (other["liveness"], other["readiness"], other["quality"]) == (
            "unknown",
            "unknown",
            "unknown",
        ), other
        assert other["quality_reason"] == "evidence_incomplete", other

    _run(api_db, _scenario)
