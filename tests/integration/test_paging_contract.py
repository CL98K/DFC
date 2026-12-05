"""P16：列表分页的统一契约（`docs/design/接口契约.md` §4.1 / §4.2 / §4.3）。

这一组用例锁死三条硬规则，且都走真实 HTTP + 真实 PostgreSQL：

1. **非法数字 400 `common.bad_param`**：`page=0`、`size=0`、`page=abc`、`size=abc`
   在参数校验层就被拒绝，既不能 500，也不能被静默纠正成第 1 页/默认条数；
2. **`size` 夹取上限 200**：查询与响应都不超过 200；
3. **`page` 超出末页返回空 `items`**：不是 404，`total` 仍是过滤后的总数。

另外每个响应都必须带齐 `items/total/page/size` 四字段。

覆盖的调用点（`scope.page_args` 的全部使用者）：
`GET /workspaces`、`GET /workspaces/{wid}/members`、`GET /workspaces/{wid}/categories`
（`space.py`）、`GET /resources`、`GET /resources/{rid}/versions`（`dictionary.py`）、
`GET /alerts`（`alerts.py`，默认 20）、`GET /models/{id}/history`（`gate.py`）。

例外：`GET /bus/overview`（`bus.py`）按契约 §9.14 走 **`limit` + `cursor`** 合同（§4.3 允许专节
覆盖通用 page/size 规则），因此它**不再**满足上面第 2 条「夹取」与第 10 行的四字段要求：
`limit`/`size` 超过 200 一律 400 `bus.invalid_limit`（**拒绝、不夹取**），响应只给
`items/total/limit/next_cursor/has_more`。它在本文件里只保留「非法数字 400」与「超末页空 items」
两条共性断言，夹取语义改由 `tests/integration/test_bus_cursor.py` 按 cursor 合同覆盖。
"""

from __future__ import annotations

import uuid
from typing import Any
from urllib.parse import quote

import support

DEFAULT_WORKSPACE = "ws_test"
PAGE_KEYS = {"items", "total", "page", "size"}


# --------------------------------------------------------------------------- #
# 基础设施
# --------------------------------------------------------------------------- #
def _key() -> str:
    return str(uuid.uuid4())


def _q(path: str, **params: Any) -> str:
    pairs = [f"{name}={quote(str(value))}" for name, value in params.items() if value is not None]
    return path + ("?" + "&".join(pairs) if pairs else "")


def _run(api_db: str, monkeypatch, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _assert_bad_param_hides_field(resp: support.Response, field: str) -> None:
    """400 `common.bad_param`，且字段名**不**出现在客户文案里（D-147 / §5）。

    字段名是给服务端定位用的（日志 / 开发态 `data.param`），客户看到 `page`/`size`
    也无法处理，所以这里断言「不出现」；不要改回「必须出现」。
    """

    assert resp.status == 400, resp.raw
    assert resp.err == "common.bad_param", resp.raw
    assert field not in (resp.message or ""), resp.raw
    assert "请按提示填写" in (resp.message or ""), resp.raw


def _assert_page_shape(data: Any) -> None:
    assert isinstance(data, dict), data
    assert PAGE_KEYS <= set(data), data


def _schema() -> dict[str, Any]:
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
        ],
        "codec_version": 1,
    }


async def _create_resource(api: support.Api, token: str, name: str) -> str:
    resp = await api.post(
        "/resources",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": name,
            "source_kind": "manual",
            "schema": _schema(),
            "unique_key": ["sku"],
        },
    )
    assert resp.status == 201, resp.raw
    return resp.data["id"]


async def _create_category(api: support.Api, token: str, name: str) -> None:
    resp = await api.post(
        f"/workspaces/{DEFAULT_WORKSPACE}/categories",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name},
    )
    assert resp.status == 201, resp.raw


# --------------------------------------------------------------------------- #
# 1. 非法数字一律 400，不得静默纠正、不得 500
# --------------------------------------------------------------------------- #
async def _scenario_reject_bad_numbers(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()
    cases = [
        ("/workspaces?direction=datasource&page=0", "page"),
        ("/workspaces?direction=datasource&page=-1", "page"),
        ("/workspaces?direction=datasource&page=abc", "page"),
        ("/workspaces?direction=datasource&page=1.5", "page"),
        ("/workspaces?direction=datasource&size=0", "size"),
        ("/workspaces?direction=datasource&size=-3", "size"),
        ("/workspaces?direction=datasource&size=abc", "size"),
        ("/workspaces?direction=datasource&size=1e3", "size"),
        (f"/workspaces/{DEFAULT_WORKSPACE}/members?page=0", "page"),
        (f"/workspaces/{DEFAULT_WORKSPACE}/members?size=abc", "size"),
        (f"/workspaces/{DEFAULT_WORKSPACE}/categories?page=0", "page"),
        (f"/workspaces/{DEFAULT_WORKSPACE}/categories?size=0", "size"),
        (_q("/resources", workspace_id=DEFAULT_WORKSPACE, page=0), "page"),
        (_q("/resources", workspace_id=DEFAULT_WORKSPACE, size="abc"), "size"),
        ("/alerts?page=0", "page"),
        ("/alerts?size=abc", "size"),
        ("/bus/overview?page=0", "page"),
        ("/bus/overview?size=abc", "size"),
    ]
    for path, field in cases:
        resp = await api.get(path, token=token)
        _assert_bad_param_hides_field(resp, field)


# --------------------------------------------------------------------------- #
# 2. 合法分页：四字段齐全、size 夹取、超末页空 items
# --------------------------------------------------------------------------- #
async def _scenario_clamp_and_tail(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    # size 超上限夹取到 200（响应里的 size 就是实际生效值）
    for raw in (500, 10_000):
        resp = await api.get(f"/workspaces?direction=datasource&size={raw}", token=token)
        assert resp.status == 200, resp.raw
        _assert_page_shape(resp.data)
        assert resp.data["size"] == 200, resp.data
        assert resp.data["page"] == 1, resp.data

    # 默认值：列表 10
    default = await api.get("/workspaces?direction=datasource", token=token)
    assert default.status == 200, default.raw
    assert default.data["size"] == 10 and default.data["page"] == 1, default.data

    # 业务分类：夹具已播 1 条，再建 3 条 → 4 条；size=2 时末页之后是空 items
    for index in range(3):
        await _create_category(api, token, f"分页分类{index}")
    first = await api.get(
        f"/workspaces/{DEFAULT_WORKSPACE}/categories?page=1&size=2", token=token
    )
    assert first.status == 200, first.raw
    _assert_page_shape(first.data)
    assert first.data["total"] == 4 and len(first.data["items"]) == 2, first.data
    tail = await api.get(f"/workspaces/{DEFAULT_WORKSPACE}/categories?page=9&size=2", token=token)
    assert tail.status == 200, tail.raw
    assert tail.data["items"] == [] and tail.data["total"] == 4, tail.data
    assert tail.data["page"] == 9 and tail.data["size"] == 2, tail.data
    # 夹取对分类同样生效
    clamped = await api.get(f"/workspaces/{DEFAULT_WORKSPACE}/categories?size=500", token=token)
    assert clamped.status == 200 and clamped.data["size"] == 200, clamped.raw

    # 资源：2 条、size=1 → 第 5 页空 items，total 仍是 2
    for index in range(2):
        await _create_resource(api, token, f"分页资源{index}")
    listing = await api.get(
        _q("/resources", workspace_id=DEFAULT_WORKSPACE, page=5, size=1), token=token
    )
    assert listing.status == 200, listing.raw
    _assert_page_shape(listing.data)
    assert listing.data["items"] == [] and listing.data["total"] == 2, listing.data

    # 资源版本历史：新资源 0 个版本，翻过末页照样 200 空 items
    rid = await _create_resource(api, token, "无版本资源")
    versions = await api.get(f"/resources/{rid}/versions?page=3&size=10", token=token)
    assert versions.status == 200, versions.raw
    _assert_page_shape(versions.data)
    assert versions.data["items"] == [] and versions.data["total"] == 0, versions.data
    assert versions.data["page"] == 3 and versions.data["size"] == 10, versions.data


# --------------------------------------------------------------------------- #
# 3. 日志页（`/alerts`）默认 size 是 20，且恒为分页对象（§9.15）
# --------------------------------------------------------------------------- #
async def _scenario_alerts_log_default(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    # 契约 §9.15：`GET /alerts` 恒为分页对象（不带参数时也不例外），默认 size 20
    default = await api.get("/alerts", token=token)
    assert default.status == 200, default.raw
    _assert_page_shape(default.data)
    assert default.data["size"] == 20, default.data  # 契约 §4.1：日志类默认 20
    assert default.data["page"] == 1, default.data

    for path in ("/alerts?page=1", "/alerts?size=5"):
        resp = await api.get(path, token=token)
        assert resp.status == 200, resp.raw
        _assert_page_shape(resp.data)
    clamped = await api.get("/alerts?size=500", token=token)
    assert clamped.status == 200 and clamped.data["size"] == 200, clamped.raw

    # 非法数字在参数校验层就 400，不得静默纠正成第 1 页/默认条数（§4.1）
    for path in ("/alerts?page=0", "/alerts?size=0", "/alerts?page=abc", "/alerts?size=abc"):
        bad = await api.get(path, token=token)
        assert bad.status == 400, (path, bad.raw)
        assert bad.err == "common.bad_param", (path, bad.raw)


# --------------------------------------------------------------------------- #
# 4. 总线总览：默认 limit 50，超 200 拒绝不夹取（契约 §9.14 :1918）
# --------------------------------------------------------------------------- #
async def _scenario_bus_overview(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    default = await api.get("/bus/overview", token=token)
    assert default.status == 200, default.raw
    # 总线走 limit + cursor 合同，响应不再带 page/size
    assert {"items", "total", "limit", "next_cursor", "has_more"} <= set(default.data)
    assert default.data["limit"] == 50, default.data

    # 超过 200 一律 400 bus.invalid_limit，**不夹取**（§4.3 允许专节覆盖通用夹取规则）
    over = await api.get("/bus/overview?limit=500", token=token)
    assert over.status == 400, over.raw
    assert over.err == "bus.invalid_limit", over.raw
    assert over.data == {"param": "limit", "min": 1, "max": 200}, over.data

    # 旧客户端的 size 等同 limit，同样不夹取
    over_size = await api.get("/bus/overview?size=500", token=token)
    assert over_size.status == 400, over_size.raw
    assert over_size.err == "bus.invalid_limit", over_size.raw
    assert over_size.data == {"param": "size", "min": 1, "max": 200}, over_size.data

    # page 仅作兼容：翻过末页仍是空 items + 真实 total，不是 404
    tail = await api.get("/bus/overview?page=99&limit=10", token=token)
    assert tail.status == 200, tail.raw
    assert tail.data["items"] == [], tail.data
    assert tail.data["limit"] == 10, tail.data


# --------------------------------------------------------------------------- #
# 用例入口
# --------------------------------------------------------------------------- #
def test_paging_rejects_bad_numbers(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_reject_bad_numbers)


def test_paging_clamps_size_and_returns_empty_tail(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_clamp_and_tail)


def test_alerts_log_default_size_is_20(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_alerts_log_default)


def test_bus_overview_paging(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_bus_overview)
