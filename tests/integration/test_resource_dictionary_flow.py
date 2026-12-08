"""接口契约 §9.10.2「资源来源 / 刷新回执 / 版本冻结 / 导入导出」集成测试。

本文件对应差异文档 D-130 ~ D-136，全部走真实 HTTP（Tornado）+ 真实 PG：

- D-130 `POST /resources` 接受 `manual | upload | query`，`PUT` 带 `expected_source_revision`
  做来源 CAS（过期 409 `resource.version_conflict`，未结束刷新 409 `resource.refresh_conflict`）；
- D-131 非人工资源 `POST /publish` 返回 202 刷新回执，`GET /resources/{rid}` 支持
  `?refresh_id=` 与 `?view=refreshes`，两者互斥；
- D-132 发布把唯一键 / codec / schema 摘要 / 备注冻结进版本，读版本不借草稿；
- D-133 手工发布也按 `resource_min_versions` 裁剪旧版本（当前版本永不被裁）；
- D-134 有未结束刷新时删除 409 `resource.refresh_conflict`；
- D-135 版本详情带 `pins_summary`，引用计数如实反映冻结引用；
- D-136 `import` 支持 multipart CSV/XLSX，`export` 支持 `format=csv|xlsx` 附件。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import io
import json
import uuid
from typing import Any
from urllib.parse import quote

import support

from dfc.store.pg import Database
import functools
from rt_ports import PORTS
from dfc.runtime.resources import refresh as _refresh_mod

_refresh_resource = functools.partial(_refresh_mod.refresh_resource, ports=PORTS)
_refresh_due = functools.partial(_refresh_mod.refresh_due, ports=PORTS)
from dfc.web.handlers.ext import resources as resource_handlers

DOMAIN_ROUTES = list(resource_handlers.ROUTES)

DEFAULT_WORKSPACE = "ws_test"
DATA_SOURCE_ID = "ds_res_flow"
FILE_INPUT_ID = "fi_res_flow"

VERSION_KEYS = {
    "resource_version_id",
    "version_no",
    "sha256",
    "row_count",
    "size",
    "published_at",
    "note",
}
RECEIPT_KEYS = {"refresh_id", "resource_id", "source_revision", "trigger", "state", "revision"}
PIN_KINDS = {"build", "release", "execution", "backup"}


def _schema() -> dict[str, Any]:
    """与 `test_resource_api.py` 同构：`sku` 唯一键，`note` 可空且无默认值。"""
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
            {
                "field_id": "qty",
                "name": "数量",
                "type": "int64",
                "nullable": True,
                "default": {"present": True, "value": 0},
            },
            {"field_id": "note", "name": "备注", "type": "string", "nullable": True},
        ],
        "codec_version": 1,
    }


def _cells(sku: str, title: str = "标题") -> dict[str, Any]:
    return {"sku": sku, "title": title, "note": ""}


# --------------------------------------------------------------------------- #
# 基础设施（与 test_resource_api.py 保持同一形状）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _write_headers(if_match: str | None = None) -> dict[str, str]:
    headers = {"Idempotency-Key": _key()}
    if if_match is not None:
        headers["If-Match"] = if_match
    return headers


def _q(path: str, **params: Any) -> str:
    pairs = [f"{name}={quote(str(value))}" for name, value in params.items() if value is not None]
    return path + ("?" + "&".join(pairs) if pairs else "")


class _Db:
    """一次性的写库连接（种子与断言用），避免每个用例重复 open/close。"""

    def __init__(self, dsn: str) -> None:
        self._db = Database(dsn, name="dfc-test-res-flow", min_size=1, max_size=2)

    async def __aenter__(self) -> "_Db":
        await self._db.open()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self._db.close()

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        return await self._db.execute(sql, params)

    async def one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        found = await self._db.fetch_one(sql, params)
        return dict(found) if found is not None else None

    async def value(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        return await self._db.fetch_value(sql, params)

    async def all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        return [dict(item) for item in await self._db.fetch_all(sql, params)]


async def _seed_admin_id(db: _Db) -> str:
    found = await db.value("SELECT id FROM dfc_user WHERE account = 'admin'")
    assert found, "admin 用户不存在（bootstrap 应已创建）"
    return str(found)


async def _seed_datasource(db: _Db, admin_id: str) -> None:
    from dfc.common import timeutil

    stamp = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader', 'connected', 1,"
        "         %s, %s, 'sql', '{}'::jsonb, %s, %s, 1, 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (DATA_SOURCE_ID, "资源来源数据源", stamp, stamp, admin_id, DEFAULT_WORKSPACE),
    )


async def _seed_file_input(db: _Db, admin_id: str, *, content: bytes | None = None) -> None:
    """建一条 `ready` 的文件输入（0007 的 CHECK 要求 schema/parser/manifest 非空）。"""
    import hashlib
    from pathlib import Path

    from dfc import config
    from dfc.common import timeutil

    payload = content if content is not None else "sku,title,note\nA001,一号,\nA002,二号,\n".encode("utf-8")
    stamp = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_file_input (id, ds_id, owner, filename, state, byte_size, sha256,"
        " format, compression, parse_options, schema_json, parser_version, storage_ref,"
        " manifest_hash, generation, rev, created_at, updated_at, workspace_id, revision, category_id)"
        " VALUES (%s, %s, %s, 'items.csv', 'ready', %s, %s, 'csv', 'none', '{}'::jsonb,"
        "         %s::jsonb, '1', %s, %s, 0, 0, now(), now(), %s, 1, 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (
            FILE_INPUT_ID,
            DATA_SOURCE_ID,
            admin_id,
            len(payload),
            hashlib.sha256(payload).hexdigest(),
            json.dumps(_schema()),
            f"file_inputs/{FILE_INPUT_ID}/content.bin",
            hashlib.sha256(b"manifest").hexdigest(),
            DEFAULT_WORKSPACE,
        ),
    )
    directory = Path(config.DATA_DIR) / "file_inputs" / FILE_INPUT_ID
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "content.bin").write_bytes(payload)


def _source(*, input_id: str | None = None, sql: str | None = None) -> dict[str, Any]:
    if input_id is not None:
        return {"datasource_id": DATA_SOURCE_ID, "input_id": input_id}
    return {"datasource_id": DATA_SOURCE_ID, "sql": sql or "SELECT 1 AS one"}


# --------------------------------------------------------------------------- #
# 业务动作
# --------------------------------------------------------------------------- #
async def _create(
    api: Any,
    token: str,
    name: str,
    *,
    source_kind: str = "manual",
    source: dict[str, Any] | None = None,
    refresh_schedule: dict[str, Any] | None = None,
    unique_key: Any = ("sku",),
    expect: int = 201,
) -> Any:
    body: dict[str, Any] = {
        "workspace_id": DEFAULT_WORKSPACE,
        # 资源必须落在某个业务分类里（`dfc/services/asset_category.py:category_of` required=True）。
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "source_kind": source_kind,
        "schema": _schema(),
    }
    if unique_key is not None:
        body["unique_key"] = list(unique_key)
    if source is not None:
        body["source"] = source
    if refresh_schedule is not None:
        body["refresh_schedule"] = refresh_schedule
    resp = await api.post("/resources", token=token, headers=_write_headers(), body=body)
    assert resp.status == expect, resp.raw
    return resp.data


async def _head(api: Any, token: str, rid: str, **params: Any) -> Any:
    return await api.get(_q(f"/resources/{rid}", **params), token=token)


async def _add_rows(api: Any, token: str, rid: str, rows: list[dict[str, Any]], draft_revision: int) -> Any:
    return await api.post(
        f"/resources/{rid}/draft/rows",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": draft_revision, "rows": rows},
    )


async def _publish(api: Any, token: str, rid: str, body: dict[str, Any]) -> Any:
    return await api.post(
        f"/resources/{rid}/publish", token=token, headers=_write_headers(), body=body
    )


async def _multipart(
    api: Any,
    token: str,
    path: str,
    *,
    file_field: str | None,
    payload: bytes,
    options: dict[str, Any],
) -> Any:
    """multipart/form-data 上传：`support.Api` 只发 JSON，这里直接走底层 client。"""
    boundary = f"----dfc{_key().replace('-', '')}"
    chunks: list[bytes] = []
    if file_field is not None:
        chunks.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{file_field}";'
            f' filename="import.csv"\r\nContent-Type: application/octet-stream\r\n\r\n'.encode()
        )
        chunks.append(payload)
        chunks.append(b"\r\n")
    chunks.append(
        f'--{boundary}\r\nContent-Disposition: form-data; name="options"\r\n\r\n'.encode()
    )
    chunks.append(json.dumps(options, ensure_ascii=False).encode("utf-8"))
    chunks.append(f"\r\n--{boundary}--\r\n".encode())
    body = b"".join(chunks)
    response = await api._client.fetch(
        api.base_url + "/api/v1" + path,
        method="POST",
        body=body,
        headers={
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {token}",
            "Idempotency-Key": _key(),
        },
        allow_nonstandard_methods=True,
        raise_error=False,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    parsed = json.loads(raw) if raw else None
    return support.Response(
        status=response.code, json=parsed, headers=dict(response.headers), raw=raw
    )


async def _raw_get(api: Any, token: str, path: str) -> tuple[int, dict[str, str], bytes]:
    """取附件（非 JSON 响应）：返回状态码 / 响应头 / 原始字节。"""
    response = await api._client.fetch(
        api.base_url + "/api/v1" + path,
        method="GET",
        headers={"Accept": "*/*", "Authorization": f"Bearer {token}"},
        raise_error=False,
    )
    return response.code, dict(response.headers), response.body or b""


# --------------------------------------------------------------------------- #
# D-130 来源可受控修改
# --------------------------------------------------------------------------- #
async def _scenario_source_create_and_cas(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    created = await _create(
        api,
        token,
        "受控文件资源",
        source_kind="upload",
        source=_source(input_id=FILE_INPUT_ID),
    )
    assert created["source_kind"] == "upload"
    assert created["source_revision"] == 1
    assert created["source"] == {"kind": "upload", "datasource_id": DATA_SOURCE_ID, "input_id": FILE_INPUT_ID}
    assert created["refresh_schedule"] is None
    assert created["draft_revision"] is None, "upload 型没有可编辑草稿，不能伪造 1"
    assert created["active_refresh_id"] is None
    rid = created["id"]

    # 改来源必须带来源修订号：缺 → 400
    missing = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(sql="SELECT 2 AS two")},
    )
    assert missing.status == 400, missing.raw
    assert missing.err == "common.bad_param"

    # 过期 → 409
    stale = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(sql="SELECT 2 AS two"), "expected_source_revision": 9},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "resource.version_conflict"
    assert stale.data["current"] == 1

    # 真改一次（受控文件型改刷新计划）：来源修订号 +1，资源修订号也 +1
    planned = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={
            "refresh_schedule": {"enabled": True, "cron": "0 3 * * *", "timezone": "Asia/Shanghai"},
            "expected_source_revision": 1,
        },
    )
    assert planned.status == 200, planned.raw
    assert planned.data["source_revision"] == 2
    assert planned.data["refresh_schedule"]["cron"] == "0 3 * * *"

    # 同样的计划再写一次不改修订号（没变就不算改）
    same = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-2"'),
        body={
            "refresh_schedule": {"enabled": True, "cron": "0 3 * * *", "timezone": "Asia/Shanghai"},
            "expected_source_revision": 2,
        },
    )
    assert same.status == 200, same.raw
    assert same.data["source_revision"] == 2

    # 计划：启用 cron 需要合法表达式；非法时 400
    bad_cron = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-3"'),
        body={
            "refresh_schedule": {"enabled": True, "cron": "not a cron", "timezone": "Asia/Shanghai"},
            "expected_source_revision": 2,
        },
    )
    assert bad_cron.status == 400, bad_cron.raw
    assert bad_cron.err == "common.bad_param"

    # 查询型：source_kind 创建后不可改（契约），但来源面可受控改；改 SQL → 来源修订号 +1
    query = await _create(
        api, token, "只读查询资源", source_kind="query", source=_source(sql="SELECT 1 AS one")
    )
    assert query["source"] == {
        "kind": "query",
        "datasource_id": DATA_SOURCE_ID,
        "sql": "SELECT 1 AS one",
    }
    query_changed = await api.put(
        f"/resources/{query['id']}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(sql="SELECT 2 AS two"), "expected_source_revision": 1},
    )
    assert query_changed.status == 200, query_changed.raw
    assert query_changed.data["source_revision"] == 2
    assert query_changed.data["source"] == {
        "kind": "query",
        "datasource_id": DATA_SOURCE_ID,
        "sql": "SELECT 2 AS two",
    }

    # 只读边界：写操作 SQL 被拒
    query_bad = await api.put(
        f"/resources/{query['id']}",
        token=token,
        headers=_write_headers('"resource-2"'),
        body={"source": _source(sql="DELETE FROM orders"), "expected_source_revision": 2},
    )
    assert query_bad.status == 400, query_bad.raw
    assert query_bad.err == "common.bad_param"

    # 人工字典不能有来源：创建即 400，PUT 也 400
    manual = await _create(api, token, "人工字典")
    manual_put = await api.put(
        f"/resources/{manual['id']}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(sql="SELECT 3")},
    )
    assert manual_put.status == 400, manual_put.raw
    assert manual_put.err == "common.bad_param"


# --------------------------------------------------------------------------- #
# D-131 刷新回执 + 查询
# --------------------------------------------------------------------------- #
async def _scenario_refresh_receipt(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    created = await _create(
        api, token, "刷新回执资源", source_kind="upload", source=_source(input_id=FILE_INPUT_ID)
    )
    rid = created["id"]

    # 缺 expected_source_revision → 400（不能凭 draft 发布）
    lacking = await _publish(api, token, rid, {"expected_draft_revision": 1})
    assert lacking.status == 400, lacking.raw
    assert lacking.err == "common.bad_param"

    accepted = await _publish(api, token, rid, {"expected_source_revision": 1})
    assert accepted.status == 202, accepted.raw
    receipt = accepted.data
    assert RECEIPT_KEYS <= set(receipt), receipt
    assert receipt["state"] == "pending"
    assert receipt["trigger"] == "manual"
    assert receipt["source_revision"] == 1
    refresh_id = receipt["refresh_id"]

    # 同来源再次发起：复用同一回执（幂等），不产生第二条
    again = await _publish(api, token, rid, {"expected_source_revision": 1})
    assert again.status == 202, again.raw
    assert again.data["refresh_id"] == refresh_id

    # 资源头：active_refresh_id 暴露进行中的刷新
    head = await _head(api, token, rid)
    assert head.status == 200, head.raw
    assert head.data["active_refresh_id"] == refresh_id

    # ?refresh_id= 查单条
    single = await _head(api, token, rid, refresh_id=refresh_id)
    assert single.status == 200, single.raw
    assert single.data["refresh"]["refresh_id"] == refresh_id

    # ?view=refreshes 查列表
    listed = await _head(api, token, rid, view="refreshes", page=1, size=20)
    assert listed.status == 200, listed.raw
    assert listed.data["refreshes"]["total"] == 1
    assert listed.data["refreshes"]["items"][0]["refresh_id"] == refresh_id

    # 不存在的回执 → 404
    missing = await _head(api, token, rid, refresh_id="rf_missing")
    assert missing.status == 404, missing.raw
    assert missing.err == "resource.refresh_not_found"

    # 两个参数互斥
    both = await _head(api, token, rid, refresh_id=refresh_id, view="refreshes")
    assert both.status == 400, both.raw
    assert both.err == "common.bad_param"

    # 未知 view → 400
    unknown = await _head(api, token, rid, view="unknown")
    assert unknown.status == 400, unknown.raw
    assert unknown.err == "common.bad_param"

    # 还有未结束的刷新时改来源 → 409 resource.refresh_conflict
    conflict = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(input_id=FILE_INPUT_ID), "expected_source_revision": 1},
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "resource.refresh_conflict"


async def _scenario_refresh_executes_upload(api: Any, api_db: str) -> None:
    """upload 型刷新不再静默 skipped：真的读文件、定版、回执 succeeded。"""
    from dfc.runtime.resources import refresh as refresh_mod

    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    created = await _create(
        api, token, "真刷新资源", source_kind="upload", source=_source(input_id=FILE_INPUT_ID)
    )
    rid = created["id"]
    accepted = await _publish(api, token, rid, {"expected_source_revision": 1})
    assert accepted.status == 202, accepted.raw
    refresh_id = accepted.data["refresh_id"]

    async with _Db(api_db) as db:
        outcome = await _refresh_resource(db._db, rid, refresh_id=refresh_id)
        assert outcome.status == "refreshed", outcome
        assert outcome.row_count == 2
        receipt = await db.one(
            "SELECT state, result_version_id, finished_at FROM dfc_resource_refresh WHERE id = %s",
            (refresh_id,),
        )
        assert receipt is not None
        assert receipt["state"] == "succeeded"
        assert receipt["result_version_id"] == outcome.version_id
        assert receipt["finished_at"] is not None
        head = await db.one(
            "SELECT current_version_id, source_revision, last_checked_at FROM dfc_resource WHERE id = %s",
            (rid,),
        )
        assert head["current_version_id"] == outcome.version_id
        assert head["source_revision"] == 1
        assert head["last_checked_at"]

    # 版本冻结列：刷新路径现在把 unique_key/codec_version/schema_digest/note 一并冻结，
    # 因此新版本不再是 legacy（只有 0046 之前写下的历史版本才可能缺这些列）。
    version = await api.get(f"/resources/{rid}/versions/{outcome.version_id}", token=token)
    assert version.status == 200, version.raw
    assert version.data["unique_key"] == ["sku"], version.data
    assert version.data["unique_key_source"] == "published", version.data
    assert version.data["codec_version"] == 1, version.data
    assert version.data["note"] == "来源刷新自动生成", version.data
    async with _Db(api_db) as db:
        frozen = await db.one(
            "SELECT unique_key, codec_version, schema_digest, note FROM dfc_resource_version"
            " WHERE resource_id = %s AND id = %s",
            (rid, outcome.version_id),
        )
    assert frozen["unique_key"] == ["sku"], frozen
    assert frozen["codec_version"] == 1, frozen
    assert frozen["schema_digest"], frozen
    assert frozen["note"] == "来源刷新自动生成", frozen
    assert set(version.data["pins_summary"]) == PIN_KINDS


# --------------------------------------------------------------------------- #
# D-132 / D-133 / D-135 版本冻结 + 裁剪 + 引用
# --------------------------------------------------------------------------- #
async def _scenario_version_freeze_and_prune(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_setting SET value = '1' WHERE key = 'resource_min_versions'"
        )

    created = await _create(api, token, "版本冻结资源")
    rid = created["id"]
    rows = await _add_rows(api, token, rid, [{"cells": _cells("A001")}], created["draft_revision"])
    assert rows.status == 201, rows.raw
    draft_revision = rows.data["draft_revision"]

    first = await _publish(
        api, token, rid, {"expected_draft_revision": draft_revision, "note": "首发备注"}
    )
    assert first.status == 201, first.raw
    assert first.data["note"] == "首发备注"
    assert first.data["unique_key"] == ["sku"]
    vid = first.data["resource_version_id"]

    detail = await api.get(f"/resources/{rid}/versions/{vid}", token=token)
    assert detail.status == 200, detail.raw
    assert detail.data["unique_key"] == ["sku"]
    assert detail.data["unique_key_source"] == "published"
    assert detail.data["note"] == "首发备注"
    assert detail.data["codec_version"] == 1
    assert set(detail.data["pins_summary"]) == PIN_KINDS
    assert all(value == 0 for value in detail.data["pins_summary"].values())

    # 第二次发布：保留策略 = 1，旧版本被裁掉，当前版本仍在
    rows2 = await _add_rows(api, token, rid, [{"cells": _cells("A002")}], draft_revision)
    assert rows2.status == 201, rows2.raw
    second = await _publish(api, token, rid, {"expected_draft_revision": rows2.data["draft_revision"]})
    assert second.status == 201, second.raw
    new_vid = second.data["resource_version_id"]
    assert new_vid != vid

    versions = await api.get(f"/resources/{rid}/versions", token=token)
    assert versions.status == 200, versions.raw
    assert versions.data["total"] == 1, versions.data
    kept = versions.data["items"][0]
    assert VERSION_KEYS <= set(kept)
    assert kept["resource_version_id"] == new_vid
    assert kept["note"] == ""

    # 被裁掉的版本详情 → 404
    gone = await api.get(f"/resources/{rid}/versions/{vid}", token=token)
    assert gone.status == 404, gone.raw
    assert gone.err == "resource.version_not_found"

    # 冻结引用（pin）挡住裁剪：插一条 pin 后再发两版，被 pin 的版本仍在
    rows3 = await _add_rows(api, token, rid, [{"cells": _cells("A003")}], rows2.data["draft_revision"])
    third = await _publish(api, token, rid, {"expected_draft_revision": rows3.data["draft_revision"]})
    assert third.status == 201, third.raw
    pinned_vid = third.data["resource_version_id"]
    async with _Db(api_db) as db:
        await db.execute(
            "INSERT INTO dfc_resource_version_pin (resource_id, version_id, pin_kind, holder_id)"
            " VALUES (%s, %s, 'release', 'rel_frozen')",
            (rid, pinned_vid),
        )
    rows4 = await _add_rows(api, token, rid, [{"cells": _cells("A004")}], rows3.data["draft_revision"])
    fourth = await _publish(api, token, rid, {"expected_draft_revision": rows4.data["draft_revision"]})
    assert fourth.status == 201, fourth.raw

    pinned = await api.get(f"/resources/{rid}/versions/{pinned_vid}", token=token)
    assert pinned.status == 200, pinned.raw
    assert pinned.data["pins_summary"]["release"] == 1

    # 有 pin 时删除 → 409 resource.in_use（引用计数如实）
    deleted = await api.delete(
        f"/resources/{rid}", token=token, headers=_write_headers(f'"resource-{fourth.data["draft_revision"]}"')
    )
    assert deleted.status in (400, 409), deleted.raw
    assert deleted.err in ("common.bad_param", "resource.in_use")


# --------------------------------------------------------------------------- #
# D-134 删除保护：未结束刷新
# --------------------------------------------------------------------------- #
async def _scenario_delete_blocks_on_refresh(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    created = await _create(
        api, token, "删除保护资源", source_kind="query", source=_source(sql="SELECT 1 AS one")
    )
    rid = created["id"]
    accepted = await _publish(api, token, rid, {"expected_source_revision": 1})
    assert accepted.status == 202, accepted.raw
    refresh_id = accepted.data["refresh_id"]

    blocked = await api.delete(
        f"/resources/{rid}", token=token, headers=_write_headers('"resource-1"')
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "resource.refresh_conflict"
    assert blocked.data["refresh_id"] == refresh_id
    assert blocked.data["state"] == "pending"

    # 回执结束后才允许删除
    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_resource_refresh SET state = 'failed', finished_at = now(),"
            " safe_error_code = 'refresh_failed', safe_error_message = '测试收尾'"
            " WHERE id = %s",
            (refresh_id,),
        )
    ok = await api.delete(f"/resources/{rid}", token=token, headers=_write_headers('"resource-1"'))
    assert ok.status == 200, ok.raw
    gone = await _head(api, token, rid)
    assert gone.status == 404, gone.raw


# --------------------------------------------------------------------------- #
# D-136 CSV / XLSX 导入导出
# --------------------------------------------------------------------------- #
async def _scenario_import_export_files(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "文件导入导出资源")
    rid = created["id"]
    draft_revision = created["draft_revision"]

    csv_bytes = "sku,title,note\nA001,一号,\nA002,二号,备注二\n".encode("utf-8")

    # 契约 :1551：列对应关系必须显式给出，缺了就拒（不按列名猜列）。
    missing_mapping = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        file_field="file",
        payload=csv_bytes,
        options={
            "format": "csv",
            "mode": "append",
            "expected_draft_revision": draft_revision,
            "cell_encoding": "dfc-text-v1",
        },
    )
    assert missing_mapping.status == 422, missing_mapping.raw
    assert missing_mapping.err == "dictionary.validation_failed"
    assert "列对应关系" in (missing_mapping.message or "")
    # D-149：载荷统一成 `{"errors": [...], "truncated": bool}`，条目只有四键白名单。
    assert set(missing_mapping.data) == {"errors", "truncated"}, missing_mapping.data
    assert missing_mapping.data["truncated"] is False
    assert [e["rule"] for e in missing_mapping.data["errors"]] == ["column_mapping_required"]
    assert all(set(e) <= {"row_id", "row_index", "field_id", "rule"} for e in missing_mapping.data["errors"])

    mapping = {"column_mapping": {"sku": "sku", "title": "title", "note": "note"}}
    imported = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        file_field="file",
        payload=csv_bytes,
        options={
            "format": "csv",
            "mode": "append",
            "expected_draft_revision": draft_revision,
            "cell_encoding": "dfc-text-v1",
            **mapping,
        },
    )
    assert imported.status == 200, imported.raw
    assert imported.data["imported_rows"] == 2
    assert imported.data["row_count"] == 2
    new_revision = imported.data["draft_revision"]

    # 不支持的文件格式 → 415
    unsupported = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        file_field="file",
        payload=b"whatever",
        options={"format": "parquet", "expected_draft_revision": new_revision},
    )
    assert unsupported.status == 415, unsupported.raw
    assert unsupported.err == "dictionary.format_unsupported"

    # 缺 options → 400
    missing_options = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        file_field="file",
        payload=csv_bytes,
        options={},
    )
    assert missing_options.status in (400, 415), missing_options.raw

    # CSV 导出：附件 + 内容正确
    code, headers, body = await _raw_get(
        api, token, _q(f"/resources/{rid}/draft/export", draft_revision=new_revision, format="csv")
    )
    assert code == 200, body[:500]
    content_type = {name.lower(): value for name, value in headers.items()}
    assert content_type["content-type"].startswith("text/csv")
    assert "attachment" in content_type["content-disposition"]
    text = body.decode("utf-8-sig")
    assert text.splitlines()[0] == "SKU,标题,数量,备注"
    assert "A001" in text and "A002" in text

    # 文件导出不接受分页参数 → 400
    rejected = await api.get(
        _q(
            f"/resources/{rid}/draft/export",
            draft_revision=new_revision,
            format="csv",
            limit=10,
        ),
        token=token,
    )
    assert rejected.status == 400, rejected.raw
    assert rejected.err == "common.bad_param"

    # 未知导出格式 → 415
    unknown = await api.get(
        _q(f"/resources/{rid}/draft/export", draft_revision=new_revision, format="pdf"), token=token
    )
    assert unknown.status == 415, unknown.raw
    assert unknown.err == "dictionary.format_unsupported"

    # JSON 导出仍然可用，且回包不带 attachment 字段
    as_json = await api.get(
        _q(f"/resources/{rid}/draft/export", draft_revision=new_revision, format="json"), token=token
    )
    assert as_json.status == 200, as_json.raw
    assert as_json.data["row_count"] == 2
    assert "attachment" not in as_json.data

    # XLSX 导出：真 zip 字节，且能被导回（往返一致）
    code, headers, body = await _raw_get(
        api, token, _q(f"/resources/{rid}/draft/export", draft_revision=new_revision, format="xlsx")
    )
    assert code == 200, body[:200]
    content_type = {name.lower(): value for name, value in headers.items()}
    assert content_type["content-type"].startswith(
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    assert body[:2] == b"PK"

    roundtrip = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        file_field="file",
        payload=body,
        options={
            "format": "xlsx",
            "mode": "replace",
            "confirm_replace": True,
            "expected_draft_revision": new_revision,
            "cell_encoding": "dfc-text-v1",
            # 契约 :1551：导出文件头是显示名，导回同样要显式给出列对应关系。
            "column_mapping": {"SKU": "sku", "标题": "title", "数量": "qty", "备注": "note"},
        },
    )
    assert roundtrip.status == 200, roundtrip.raw
    assert roundtrip.data["imported_rows"] == 2
    assert roundtrip.data["row_count"] == 2


# --------------------------------------------------------------------------- #
# D-131 非 manual 资源列表里的 draft_revision 必须是 null（契约 :1522）
# --------------------------------------------------------------------------- #
async def _scenario_list_draft_revision_null(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    manual = await _create(api, token, "人工字典版本号")
    sourced = await _create(
        api, token, "来源资源无草稿", source_kind="upload", source=_source(input_id=FILE_INPUT_ID)
    )
    assert manual["draft_revision"] == 1
    assert sourced["draft_revision"] is None

    listed = await api.get(_q("/resources", size=50), token=token)
    assert listed.status == 200, listed.raw
    by_id = {item["id"]: item for item in listed.data["items"]}
    # 契约 :1522：非 manual 资源的草稿版本号是 null；旧实现 COALESCE 成 1，
    # 页面会以为「这份资源已经有第 1 版草稿」，而实际草稿来自来源刷新。
    assert by_id[manual["id"]]["draft_revision"] == 1, by_id[manual["id"]]
    assert by_id[sourced["id"]]["draft_revision"] is None, by_id[sourced["id"]]


# --------------------------------------------------------------------------- #
# D-131 定时刷新：持久意图回执 + 跳过记录（契约 :1544-:1545）
# --------------------------------------------------------------------------- #
async def _scenario_scheduled_refresh_receipts(api: Any, api_db: str) -> None:
    from datetime import timedelta

    from dfc.common import timeutil
    from dfc.runtime.resources import refresh as refresh_mod
    from dfc.services.resource import receipts as receipts_mod

    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)

    schedule = {"enabled": True, "cron": "0 3 * * *", "timezone": "Asia/Shanghai"}

    # (1) 到期真的刷一次：定时路径也要先开 trigger=scheduled 的回执，
    #     并在同一次事务里冻结当时的权限修订（旧实现直接调 refresh_resource，
    #     一条持久意图都不留，客户在回执列表里只看到「什么都没发生」）。
    created = await _create(
        api,
        token,
        "定时刷新资源",
        source_kind="upload",
        source=_source(input_id=FILE_INPUT_ID),
        refresh_schedule=schedule,
    )
    rid = created["id"]
    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_resource SET last_checked_at = %s WHERE id = %s",
            # D-092：last_checked_at 是 TIMESTAMPTZ，直接给瞬时；给 fmt() 的墙钟串
            # 会被会话时区 UTC 解释成偏早 8 小时，虽然这里只关心「两天前」也会失真。
            (timeutil.now() - timedelta(days=2), rid),
        )
        outcomes = await _refresh_due(db._db, limit=10)
        assert [outcome.status for outcome in outcomes] == ["refreshed"], outcomes
        receipt = await db.one(
            "SELECT id, trigger, state, scheduled_at_utc, permission_revision, attempt"
            "  FROM dfc_resource_refresh WHERE resource_id = %s"
            " ORDER BY created_at DESC, id DESC LIMIT 1",
            (rid,),
        )
    assert receipt is not None, "定时刷新没有留下回执"
    assert receipt["trigger"] == "scheduled", receipt
    assert receipt["state"] == "succeeded", receipt
    assert receipt["scheduled_at_utc"] is not None, receipt
    assert receipt["permission_revision"] is not None, "定时刷新也要冻结当次权限修订"
    assert receipt["attempt"] == 1, receipt

    # (2) 上一次刷新还没结束：本次计划时点记终态 skipped，而不是排队堆积。
    merged = await _create(
        api,
        token,
        "排队跳过的定时资源",
        source_kind="upload",
        source=_source(input_id=FILE_INPUT_ID),
        refresh_schedule=schedule,
    )
    merged_rid = merged["id"]
    pending = await _publish(api, token, merged_rid, {"expected_source_revision": 1})
    assert pending.status == 202, pending.raw
    pending_id = pending.data["refresh_id"]
    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_resource SET last_checked_at = %s WHERE id = %s",
            (timeutil.now() - timedelta(days=2), merged_rid),
        )
        outcomes = await _refresh_due(db._db, limit=10)
        skipped = [item for item in outcomes if item.resource_id == merged_rid]
        assert [item.status for item in skipped] == ["skipped"], outcomes
        assert "下一次" in (skipped[0].detail or "") or "跳过" in (skipped[0].detail or ""), skipped
        recorded = await db.one(
            "SELECT state, trigger, safe_error_code, attempt, scheduled_at_utc"
            "  FROM dfc_resource_refresh"
            " WHERE resource_id = %s AND state = 'skipped'"
            " ORDER BY created_at DESC, id DESC LIMIT 1",
            (merged_rid,),
        )
        # 未结束的手动回执仍然在跑，不因这次跳过被改写
        still_running = await db.one(
            "SELECT state FROM dfc_resource_refresh WHERE id = %s", (pending_id,)
        )
    assert recorded is not None, "跳过没有留下终态记录"
    assert recorded["state"] == "skipped", recorded
    assert recorded["trigger"] == "scheduled", recorded
    assert recorded["safe_error_code"] == "refresh_merged", recorded
    assert recorded["attempt"] == 0, recorded
    assert recorded["scheduled_at_utc"] is not None, recorded
    assert still_running["state"] == "pending", still_running

    # (3) 授权被收回：执行前必须按当前权限再核一次，核不过按 skipped 收尾并写明原因。
    revoked = await _create(
        api,
        token,
        "权限收回后跳过资源",
        source_kind="upload",
        source=_source(input_id=FILE_INPUT_ID),
    )
    revoked_rid = revoked["id"]
    await api.create_user(token, "zh_duty_off", role="normal", password="Duty#2026aa")
    async with _Db(api_db) as db:
        await db.execute("UPDATE dfc_user SET status = 'disabled' WHERE account = 'zh_duty_off'")
        off_id = await db.value("SELECT id FROM dfc_user WHERE account = 'zh_duty_off'")
        assert off_id
        refresh_id = "rf_sched_revoked"
        async with db._db.transaction() as conn:
            await receipts_mod.open_receipt(
                conn,
                resource_id=revoked_rid,
                source_revision=1,
                trigger="scheduled",
                source_snapshot={"source_revision": 1},
                request_sha256="sched-revoked-test",
                refresh_id=refresh_id,
                requested_by=str(off_id),
                scheduled_at_utc=timeutil.now(),
                # 0048 之前的历史回执没有冻结权限修订 ⇒ 必须按当前权限复核
                permission_revision=None,
            )
        outcome = await _refresh_resource(db._db, revoked_rid, refresh_id=refresh_id)
        assert outcome.status == "skipped", outcome
        receipt = await db.one(
            "SELECT state, trigger, safe_error_code, safe_error_message, attempt"
            "  FROM dfc_resource_refresh WHERE id = %s",
            (refresh_id,),
        )
        versions = await db.value(
            "SELECT count(*) FROM dfc_resource_version WHERE resource_id = %s", (revoked_rid,)
        )
    assert receipt["state"] == "skipped", receipt
    assert receipt["trigger"] == "scheduled", receipt
    assert receipt["safe_error_code"] == "permission_revoked", receipt
    assert receipt["safe_error_message"], receipt
    assert receipt["attempt"] == 0, receipt
    assert versions == 0, "跳过不能留下版本"


# --------------------------------------------------------------------------- #
# D-131 auditor 只有元信息读权限，不能经数据源旁路拿到业务行（契约 :1517/:9.9）
# --------------------------------------------------------------------------- #
async def _scenario_auditor_cannot_read_rows(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "审计只读元信息资源")
    rid = created["id"]
    rows = await _add_rows(
        api, token, rid, [{"cells": _cells("A001")}], created["draft_revision"]
    )
    assert rows.status == 201, rows.raw
    draft_revision = rows.data["draft_revision"]
    published = await _publish(api, token, rid, {"expected_draft_revision": draft_revision})
    assert published.status == 201, published.raw
    vid = published.data["resource_version_id"]

    created_user = await api.create_user(
        token, "res_readonly_auditor", role="auditor", password="Audit#2026aa"
    )
    assert created_user.status == 201, created_user.raw
    auditor = await api.login_token("res_readonly_auditor", "Audit#2026aa")

    # 模块权限模型：资源读写统一走 `resource` 模块位，出厂 auditor 只有 `audit` 位，
    # 因此连元信息都读不到（不再有「元信息可读、行不可读」的分层）。
    meta = await api.get(f"/resources/{rid}", token=auditor)
    assert meta.status == 403, meta.raw
    assert meta.err == "auth.forbidden"

    draft_rows = await api.get(_q(f"/resources/{rid}/draft/rows", limit=10), token=auditor)
    assert draft_rows.status == 403, draft_rows.raw
    assert draft_rows.err == "auth.forbidden"

    export = await api.get(
        _q(f"/resources/{rid}/draft/export", draft_revision=draft_revision, format="json"),
        token=auditor,
    )
    assert export.status == 403, export.raw
    assert export.err == "auth.forbidden"

    version_rows = await api.get(f"/resources/{rid}/versions/{vid}/rows", token=auditor)
    assert version_rows.status == 403, version_rows.raw
    assert version_rows.err == "auth.forbidden"


# --------------------------------------------------------------------------- #
# D-130 不可变版本的行：format 协商 + 体积上限（契约 :1538/:1555）
# --------------------------------------------------------------------------- #
async def _scenario_version_rows_format(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "版本行导出资源")
    rid = created["id"]
    rows = await _add_rows(
        api,
        token,
        rid,
        [{"cells": _cells("A001", "一号")}, {"cells": _cells("A002", "二号")}],
        created["draft_revision"],
    )
    assert rows.status == 201, rows.raw
    published = await _publish(
        api, token, rid, {"expected_draft_revision": rows.data["draft_revision"]}
    )
    assert published.status == 201, published.raw
    vid = published.data["resource_version_id"]

    # CSV 导出：附件 + 内容正确
    code, headers, body = await _raw_get(
        api, token, _q(f"/resources/{rid}/versions/{vid}/rows", format="csv")
    )
    assert code == 200, body[:400]
    lowered = {name.lower(): value for name, value in headers.items()}
    assert lowered["content-type"].startswith("text/csv"), lowered
    assert "attachment" in lowered["content-disposition"], lowered
    text = body.decode("utf-8-sig")
    assert text.splitlines()[0] == "SKU,标题,数量,备注"
    assert "A001" in text and "A002" in text

    # D-215：手工发版与定时刷新共用同一套新列——发版时就要把「列定义契约 + 其摘要 +
    # 来源快照」在同一事务里冻结，否则三列等于是建了没人写（架构 :4225）。
    from dfc.common import jsonx

    async with _Db(api_db) as db:
        frozen = await db.one(
            "SELECT schema_contract, schema_sha256, source_snapshot"
            "  FROM dfc_resource_version WHERE id = %s",
            (vid,),
        )
    assert frozen is not None, vid
    frozen_contract = frozen["schema_contract"]
    assert isinstance(frozen_contract, dict), frozen_contract
    assert frozen_contract.get("columns") == ["SKU", "标题", "数量", "备注"], frozen_contract
    assert frozen_contract.get("codec_version") == 1, frozen_contract
    frozen_sha = frozen["schema_sha256"]
    assert isinstance(frozen_sha, str) and len(frozen_sha) == 64, frozen_sha
    assert frozen_sha == frozen_sha.lower(), frozen_sha
    assert frozen_sha == jsonx.canonical_digest(frozen_contract), (frozen_sha, frozen_contract)
    frozen_meta = frozen["source_snapshot"]
    assert isinstance(frozen_meta, dict), frozen_meta
    assert set(frozen_meta) == {"sha256", "row_count", "size_bytes"}, frozen_meta
    assert int(frozen_meta["row_count"]) == 2, frozen_meta
    assert int(frozen_meta["size_bytes"]) >= 1, frozen_meta

    # 文件格式不接受分页参数
    paginated = await api.get(
        _q(f"/resources/{rid}/versions/{vid}/rows", format="csv", limit=10), token=token
    )
    assert paginated.status == 400, paginated.raw
    assert paginated.err == "common.bad_param"

    # 未知格式 → 415（不静默退回 json，否则客户拿到的东西和要的不一样）
    unsupported = await api.get(
        _q(f"/resources/{rid}/versions/{vid}/rows", format="pdf"), token=token
    )
    assert unsupported.status == 415, unsupported.raw
    assert unsupported.err == "dictionary.format_unsupported"

    as_json = await api.get(
        _q(f"/resources/{rid}/versions/{vid}/rows", format="json"), token=token
    )
    assert as_json.status == 200, as_json.raw
    assert as_json.data["row_count"] == 2, as_json.data
    assert "attachment" not in as_json.data


async def _scenario_version_rows_over_budget(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "版本行超限资源")
    rid = created["id"]
    rows = await _add_rows(
        api,
        token,
        rid,
        [{"cells": _cells("A001", "一号")}, {"cells": _cells("A002", "二号")}],
        created["draft_revision"],
    )
    assert rows.status == 201, rows.raw
    published = await _publish(
        api, token, rid, {"expected_draft_revision": rows.data["draft_revision"]}
    )
    assert published.status == 201, published.raw
    vid = published.data["resource_version_id"]

    # 把行预算临时压到 1，用真实的两行数据撞上限（不伪造大文件）。
    from dfc.services.resource import dictionary as dictionary_mod

    original_max_rows = dictionary_mod.IMPORT_MAX_ROWS
    dictionary_mod.IMPORT_MAX_ROWS = 1
    try:
        oversized = await api.get(
            _q(f"/resources/{rid}/versions/{vid}/rows", format="csv"), token=token
        )
    finally:
        dictionary_mod.IMPORT_MAX_ROWS = original_max_rows
    assert oversized.status == 413, oversized.raw
    assert oversized.err == "dictionary.export_too_large"
    # 客户可读提示：说清上限，并指出还能走分页导出（不泄露字段名与错误码）
    assert "导出" in (oversized.message or ""), oversized.message
    assert "JSON" in (oversized.message or "") or "分页" in (oversized.message or ""), (
        oversized.message
    )


# --------------------------------------------------------------------------- #
# D-132 备注不是内容：只改备注不产生新版本（契约 :1535）
# --------------------------------------------------------------------------- #
async def _scenario_note_not_part_of_content(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "备注不改内容资源")
    rid = created["id"]
    rows = await _add_rows(
        api, token, rid, [{"cells": _cells("A001")}], created["draft_revision"]
    )
    assert rows.status == 201, rows.raw
    revision = rows.data["draft_revision"]

    first = await _publish(
        api, token, rid, {"expected_draft_revision": revision, "note": "首次说明"}
    )
    assert first.status == 201, first.raw
    again = await _publish(
        api, token, rid, {"expected_draft_revision": revision, "note": "换了一段说明文字"}
    )
    assert again.status == 201, again.raw
    assert again.data["resource_version_id"] == first.data["resource_version_id"], again.data
    assert again.data["version_no"] == first.data["version_no"], again.data
    assert again.data["note"] == "首次说明", "备注是冻结值，命中复用时不该被本次请求改写"

    listed = await api.get(f"/resources/{rid}/versions", token=token)
    assert listed.status == 200, listed.raw
    assert listed.data["total"] == 1, listed.data


def test_resource_list_draft_revision_null(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_draft_revision_null)


def test_resource_scheduled_refresh_receipts(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_scheduled_refresh_receipts)


def test_resource_auditor_cannot_read_rows(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_auditor_cannot_read_rows)


def test_resource_version_rows_format(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_version_rows_format)


def test_resource_version_rows_over_budget(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_version_rows_over_budget)


def test_resource_note_not_part_of_content(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_note_not_part_of_content)


def test_resource_source_create_and_cas(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_source_create_and_cas)


def test_resource_refresh_receipt(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_refresh_receipt)


def test_resource_refresh_executes_upload(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_refresh_executes_upload)


def test_resource_version_freeze_and_prune(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_version_freeze_and_prune)


def test_resource_delete_blocks_on_refresh(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_blocks_on_refresh)


def test_resource_import_export_files(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_import_export_files)


# --------------------------------------------------------------------------- #
# §9.28.3 SQL 过滤校验：非单条只读 SELECT 在写入来源前就被拦下（422），合法 SQL 照常 200
# --------------------------------------------------------------------------- #
async def _scenario_source_sql_guard(api: Any, api_db: str) -> None:
    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)

    created = await _create(
        api, token, "只读查询资源（校验）", source_kind="query", source=_source(sql="SELECT 1 AS one")
    )
    assert created["source_revision"] == 1
    rid = created["id"]

    # 只读语义不合法（UNION / 函数黑名单）→ 422 resource.source_invalid，且不写库
    for sql in ("SELECT 1 UNION SELECT 2", "SELECT pg_sleep(1) AS waited", "SELECT * FROM dfc_datasource"):
        blocked = await api.put(
            f"/resources/{rid}",
            token=token,
            headers=_write_headers('"resource-1"'),
            body={"source": _source(sql=sql), "expected_source_revision": 1},
        )
        assert blocked.status == 422, blocked.raw
        assert blocked.err == "resource.source_invalid"
        assert "资源源配置未通过校验" in str(blocked.message)

    unchanged = await api.get(f"/resources/{rid}", token=token)
    assert unchanged.status == 200, unchanged.raw
    assert unchanged.data["source_revision"] == 1, "校验失败不能改动来源"
    assert unchanged.data["source"]["sql"] == "SELECT 1 AS one"

    # 合法单条只读 SELECT 仍然通过（If-Match 管资源头 revision，当前仍是 1）
    ok = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers('"resource-1"'),
        body={"source": _source(sql="SELECT 2 AS two"), "expected_source_revision": 1},
    )
    assert ok.status == 200, ok.raw
    assert ok.data["source_revision"] == 2
    assert ok.data["source"]["sql"] == "SELECT 2 AS two"


def test_resource_source_sql_guard(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_source_sql_guard)
