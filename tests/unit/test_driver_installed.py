"""驱动安装态（`installed`）：真实安装态判定与「未装驱动 → 422 且不落库」。

覆盖差异台账 §3.1 第 7 条（`docs/impl/文档与实现差异.md:91`）：旧判定只到「登记表/`sys.path`
里能发现」，未按真实安装态（模块 + 版本 + 扩展）判定；资源来源绑定到「库里有行、驱动没装」
的数据源时必须 422，不能先落库再在执行期报未安装驱动。

判定接缝在 `dfc/runtime/connectors/driver_probe.py`（`_FIND_SPEC` / `_VERSION_OF`），本文件
用替身复现三态，结论不随本机装没装驱动漂移。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.connectors import driver_probe
from dfc.services.meta import drivers
from dfc.services.resource import sources as sources_service


def _pin(monkeypatch: pytest.MonkeyPatch, *, modules: set[str], versions: dict[str, str]) -> None:
    """把探测钉成「这些模块找得到、这些版本已安装」，其余一律找不到。"""

    def fake_find_spec(name: str, package: str | None = None) -> Any:
        return object() if name in modules else None

    def fake_version(name: str) -> str | None:
        return versions.get(name)

    monkeypatch.setattr(driver_probe, "_FIND_SPEC", fake_find_spec)
    monkeypatch.setattr(driver_probe, "_VERSION_OF", fake_version)


#: 一个「库里有行」的数据源：登记表里有 mongodb 这一行，但这台机器可以没装 pymongo。
def _db_row(ds_type: str, **extra: Any) -> dict[str, Any]:
    row = {"id": "ds-1", "name": "来源", "type": ds_type}
    row.update(extra)
    return row


class _FakeDB:
    """只读替身：记录每一条语句，用来断言「拒绝时不落库」。"""

    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row
        self.calls: list[tuple[str, str]] = []

    async def fetch_one(self, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        self.calls.append(("fetch_one", sql))
        return self.row

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        self.calls.append(("execute", sql))
        return 1

    @property
    def writes(self) -> list[str]:
        return [
            sql
            for kind, sql in self.calls
            if kind == "execute" and not sql.lstrip().upper().startswith("SELECT")
        ]


# ---------------------------------------------------------------- 三态判定


def test_installed_when_module_present_and_version_matches(monkeypatch: pytest.MonkeyPatch) -> None:
    """装了且版本满足声明下限（postgresql 下限 3.1，取自 pyproject 可选依赖组）。"""
    _pin(monkeypatch, modules={"psycopg"}, versions={"psycopg": "3.3.9"})
    result = driver_probe.probe("postgresql")
    assert result.installed is True
    assert result.reason == driver_probe.OK
    assert result.version == "3.3.9"
    assert driver_probe.installed("postgresql") is True


def test_not_installed_when_module_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """没装：登记表里有这一行也不算已安装。"""
    _pin(monkeypatch, modules=set(), versions={})
    result = driver_probe.probe("mongodb")
    assert result.installed is False
    assert result.reason == driver_probe.MODULE_MISSING
    assert driver_probe.installed("mongodb") is False


def test_not_installed_when_version_below_declared_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    """版本不匹配：装了 3.0.9，但声明的下限是 3.1。"""
    _pin(monkeypatch, modules={"psycopg"}, versions={"psycopg": "3.0.9"})
    result = driver_probe.probe("postgresql")
    assert result.installed is False
    assert result.reason == driver_probe.VERSION_MISMATCH
    assert result.version == "3.0.9"


def test_version_floor_is_inclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    """边界：恰好等于下限算已安装（`>=`，不是 `>`）。"""
    _pin(monkeypatch, modules={"pymysql"}, versions={"PyMySQL": "1.1"})
    assert driver_probe.probe("mysql").installed is True


def test_distribution_name_may_differ_from_module_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """`kafka` 模块来自 `kafka-python` 发行版：版本要按发行版名查，不能按模块名。"""
    _pin(monkeypatch, modules={"kafka"}, versions={"kafka-python": "2.0.2"})
    result = driver_probe.probe("kafka")
    assert result.installed is True
    assert result.version == "2.0.2"


def test_not_installed_when_declared_extension_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """扩展存在：驱动包在、但它声明需要的扩展模块找不到 → 仍未安装。"""
    _pin(monkeypatch, modules={"fakedrv"}, versions={"fakedrv": "1.2.0"})
    requirement = driver_probe.DriverRequirement("fakedrv", "1.0", native="fakedrv_ext")
    result = driver_probe.probe("fakedrv", requirement=requirement)
    assert result.installed is False
    assert result.reason == driver_probe.NATIVE_MISSING


def test_extension_present_makes_it_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    _pin(monkeypatch, modules={"fakedrv", "fakedrv_ext"}, versions={"fakedrv": "1.2.0"})
    requirement = driver_probe.DriverRequirement("fakedrv", "1.0", native="fakedrv_ext")
    assert driver_probe.probe("fakedrv", requirement=requirement).installed is True


def test_file_type_needs_no_python_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """FILE 走进程内解析器（`driver_module is None`），永远算已安装。"""
    _pin(monkeypatch, modules=set(), versions={})
    result = driver_probe.probe("file")
    assert result.installed is True
    assert result.reason == driver_probe.NO_DRIVER_REQUIRED


def test_save_path_does_not_probe_reachability(monkeypatch: pytest.MonkeyPatch) -> None:
    """契约 `:774`：保存不自动访问客户系统 → 默认不做可达性探测。"""
    _pin(monkeypatch, modules={"psycopg"}, versions={"psycopg": "3.3.9"})
    assert driver_probe.probe("postgresql").installed is True


def test_reachability_is_optional_and_only_vetoes(monkeypatch: pytest.MonkeyPatch) -> None:
    """「DSN 可达」是可选第 4 条：只有调用方显式给判定函数时才参与结论。"""
    _pin(monkeypatch, modules={"psycopg"}, versions={"psycopg": "3.3.9"})
    result = driver_probe.probe("postgresql", reachable=lambda: False)
    assert result.installed is False
    assert result.reason == driver_probe.UNREACHABLE
    assert driver_probe.probe("postgresql", reachable=lambda: True).installed is True


def test_capabilities_flag_follows_real_install_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """`drivers.capabilities()['driver_installed']` 走同一探测，不再是裸 `find_spec`。"""
    _pin(monkeypatch, modules=set(), versions={})
    assert drivers.capabilities("mongodb")["driver_installed"] is False
    _pin(monkeypatch, modules={"pymongo"}, versions={"pymongo": "4.9.0"})
    assert drivers.capabilities("mongodb")["driver_installed"] is True


# ------------------------------------------------- 未装驱动时 422 且不落库


def test_require_installed_raises_registered_422(monkeypatch: pytest.MonkeyPatch) -> None:
    """错误码是闭集里登记过的 `datasource.driver_missing`（422），文案不点驱动包名。"""
    _pin(monkeypatch, modules=set(), versions={})
    with pytest.raises(ApiError) as caught:
        driver_probe.require_installed("mongodb")
    error = caught.value
    assert error.err == "datasource.driver_missing"
    assert error.http_status == 422
    assert "未安装" in error.message
    for leak in ("psycopg", "pymongo", "redis", "kafka", "Traceback"):
        assert leak not in error.message


def test_load_datasource_rejects_not_installed_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """库里有行、驱动没装 → load_datasource 422，且只发生了一次 SELECT（未落库）。"""
    _pin(monkeypatch, modules=set(), versions={})
    db = _FakeDB(_db_row("mongodb"))
    with pytest.raises(ApiError) as caught:
        asyncio.run(sources_service.load_datasource(db, "ws-1", "ds-1"))
    assert caught.value.err == "datasource.driver_missing"
    assert caught.value.http_status == 422
    assert db.writes == []
    assert [kind for kind, _ in db.calls] == ["fetch_one"]


def test_load_datasource_allows_installed_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """驱动真装了（替身）：绑定照常通过，返回行不变。"""
    _pin(monkeypatch, modules={"psycopg"}, versions={"psycopg": "3.3.9"})
    db = _FakeDB(_db_row("postgresql"))
    row = asyncio.run(sources_service.load_datasource(db, "ws-1", "ds-1"))
    assert row["id"] == "ds-1"
    assert db.writes == []


def test_load_datasource_allows_file_source(monkeypatch: pytest.MonkeyPatch) -> None:
    """FILE 型来源不需要 Python 驱动，绑定不能被拦。"""
    _pin(monkeypatch, modules=set(), versions={})
    db = _FakeDB(_db_row("file"))
    assert asyncio.run(sources_service.load_datasource(db, "ws-1", "ds-1"))["type"] == "file"


def test_normalize_source_rejects_not_installed_before_persisting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """来源规范化（资源创建/改源的第一道关）在未装驱动时 422，且不写任何行。"""
    _pin(monkeypatch, modules=set(), versions={})
    db = _FakeDB(_db_row("mongodb"))
    with pytest.raises(ApiError) as caught:
        asyncio.run(
            sources_service.normalize_source(
                db, "ws-1", "query", {"datasource_id": "ds-1", "sql": "SELECT 1 AS one"}
            )
        )
    assert caught.value.err == "datasource.driver_missing"
    assert caught.value.http_status == 422
    assert db.writes == []


def test_unknown_datasource_type_is_still_a_param_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """没登记的类型先按 400 处理（`common.bad_param`），不会走到驱动探测。"""
    _pin(monkeypatch, modules=set(), versions={})
    db = _FakeDB(None)
    with pytest.raises(ApiError) as caught:
        asyncio.run(sources_service.load_datasource(db, "ws-1", "ds-1"))
    assert caught.value.err == "common.bad_param"
    assert db.writes == []
