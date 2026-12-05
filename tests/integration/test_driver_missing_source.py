"""驱动未安装时的来源绑定：422 且不落库（差异台账 §3.1 第 7 条 / task-127）。

真实库里的 `dfc_datasource` 有行、类型也在首发白名单里，但这台机器没装对应驱动
（本例用 mongodb），此时资源创建/改源的第一步 `normalize_source` 必须 422，且
`dfc_resource` 不能多出一行——不是「先存配置、刷新时才 ModuleNotFoundError」。

装与没装都用替身钉住（`driver_probe._FIND_SPEC` / `_VERSION_OF`），结论不随本机装了
哪些驱动漂移；被测的仍是真实 PG 里的数据源行与真实 SQL 路径。
"""

from __future__ import annotations

import os
from typing import Any

import pytest
import support

from dfc.common.errors import ApiError
from dfc.runtime.connectors import driver_probe
from dfc.services.resource import sources as sources_service
from dfc.store.pg import Database

DS_ID = "ds_drv_absent"


def _super_user() -> dict[str, Any]:
    return {"id": "u-super", "account": "admin", "name": "admin", "role": "super"}


def _pin_driver(monkeypatch: pytest.MonkeyPatch, *, installed: bool) -> None:
    """把 mongodb 的探测钉成「装了 4.9.0」或「找不到 pymongo」。"""
    import importlib.util

    real_find_spec = importlib.util.find_spec

    def fake_find_spec(name: str, package: str | None = None) -> Any:
        if name == "pymongo":
            return object() if installed else None
        return real_find_spec(name, package)

    def fake_version(name: str) -> str | None:
        if name == "pymongo":
            return "4.9.0" if installed else None
        return None

    monkeypatch.setattr(driver_probe, "_FIND_SPEC", fake_find_spec)
    monkeypatch.setattr(driver_probe, "_VERSION_OF", fake_version)


async def _seed_mongo_datasource(dsn: str) -> None:
    """白名单内的 mongodb 类型数据源；凭据留空（本例根本走不到连接）。"""
    database = Database(dsn, name="dfc-tests-drv-absent", min_size=1, max_size=2)
    await database.open()
    try:
        await database.execute(
            "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_user,"
            " status, table_count, created_at, updated_at, workspace_id, category_id,"
            " source_class, config)"
            " VALUES (%s, '未装驱动的 Mongo', 'mongodb', 'MongoDB', '127.0.0.1', 'root',"
            " 'connected', 0, now(), now(), %s, %s, 'nosql', '{}'::jsonb)",
            (DS_ID, support.TEST_WORKSPACE_ID, support.TEST_CATEGORY_ID),
        )
    finally:
        await database.close()


async def _resource_rows(dsn: str) -> int:
    database = Database(dsn, name="dfc-tests-drv-count", min_size=1, max_size=2)
    await database.open()
    try:
        rows = await database.fetch_all(
            "SELECT count(*) AS n FROM dfc_resource WHERE source_ds_id = %s", (DS_ID,)
        )
        return int(rows[0]["n"])
    finally:
        await database.close()


def test_uninstalled_driver_is_rejected_and_nothing_is_persisted(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """没装驱动：422 `datasource.driver_missing`，资源表 0 行。"""
    _pin_driver(monkeypatch, installed=False)

    async def scenario() -> None:
        await _seed_mongo_datasource(api_db)
        database = Database(api_db, name="dfc-tests-drv-absent-req", min_size=1, max_size=2)
        await database.open()
        try:
            with pytest.raises(ApiError) as caught:
                await sources_service.normalize_source(
                    database,
                    support.TEST_WORKSPACE_ID,
                    "query",
                    {"datasource_id": DS_ID, "sql": "SELECT 1 AS one"},
                    user=_super_user(),
                )
        finally:
            await database.close()
        assert caught.value.err == "datasource.driver_missing", caught.value
        assert caught.value.http_status == 422, caught.value

    support.run(scenario)
    assert support.run(lambda: _resource_rows(api_db)) == 0, "未装驱动时不应写入资源行"


def test_installed_driver_lets_the_same_source_through(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """把探测翻成「装了」：同一条数据源、同一段 SQL 能过规范化 → 拒绝确实来自安装态。"""
    _pin_driver(monkeypatch, installed=True)

    async def scenario() -> dict[str, Any]:
        await _seed_mongo_datasource(api_db)
        database = Database(api_db, name="dfc-tests-drv-present", min_size=1, max_size=2)
        await database.open()
        try:
            return await sources_service.normalize_source(
                database,
                support.TEST_WORKSPACE_ID,
                "query",
                {"datasource_id": DS_ID, "sql": "SELECT 1 AS one"},
                user=_super_user(),
            )
        finally:
            await database.close()

    normalized = support.run(scenario)
    assert normalized["datasource_id"] == DS_ID, normalized
    assert normalized["sql"] == "SELECT 1 AS one", normalized
    assert os.environ.get("DFC_TEST_DB"), "集成用例必须显式指定测试库（见 task-127 命令）"
