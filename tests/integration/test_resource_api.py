"""接口契约 §9.10「独立资源目录与人工字典」HTTP 集成测试。

覆盖：
- 资源头 `GET/POST /resources`、`GET/PUT/DELETE /resources/{rid}`（If-Match、幂等、软删）；
- 草稿 `GET/PUT /resources/{rid}/draft`，行 `GET/POST/PATCH/DELETE`（keyset 分页、默认值、
  缺字段 422、唯一键 409、游标签名与快照失效）；
- `validate` / `import` / `export` / `publish` 与版本三端点（列表 / 详情 / 行）；
- 空间可见性（非成员读 404 不 403）、`resource.not_manual`、`resource.in_use`、
  `resource.not_found`、`resource.version_not_found`。

这些用例都走真实 HTTP（Tornado）+ 真实 PG，需要 `DFC_PGPW`；缺省时整文件 skip
（由 `tests/conftest.py` 的 `api_db` fixture 负责）。
"""

from __future__ import annotations

import json
import uuid
from typing import Any
from urllib.parse import quote

import support

from dfc.services.resource import dictionary as dictionary_service
from dfc.store.pg import Database
from dfc.web.handlers.ext import resources as resource_handlers

DOMAIN_ROUTES = list(resource_handlers.ROUTES)

HEAD_KEYS = {
    "id",
    "name",
    "remark",
    "workspace_id",
    "category_id",
    # 业务分类改造后，资源头/列表额外补 category_name（`dfc/services/resource/dictionary.py`）。
    "category_name",
    "source_kind",
    "current_version_id",
    "revision",
    "etag",
    "created_by",
    "created_at",
    "last_checked_at",
    "draft_revision",
    "row_count",
    "schema",
    "unique_key",
    "codec_version",
    # §9.10.2 来源面：manual 资源这三项为空/1，非 manual 才有来源与调度
    "source_revision",
    "source",
    "refresh_schedule",
    "active_refresh_id",
}
LIST_KEYS = {
    "id",
    "name",
    "workspace_id",
    "category_id",
    "category_name",
    "source_kind",
    "current_version_id",
    "draft_revision",
    "revision",
}
DRAFT_KEYS = {"resource_id", "schema", "unique_key", "codec_version", "draft_revision", "row_count"}
ROW_KEYS = {"row_id", "row_revision", "cells"}
VERSION_KEYS = {"resource_version_id", "version_no", "sha256", "row_count", "size", "published_at", "note"}

DEFAULT_WORKSPACE = "ws_test"


def _schema(*extra: dict[str, Any]) -> dict[str, Any]:
    """人工字典结构：`sku` 为唯一键，`qty` 带默认值，`note` 可空但**无**默认值。"""
    fields: list[dict[str, Any]] = [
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
    ]
    fields.extend(extra)
    return {"fields": fields, "codec_version": 1}


def _cells(sku: str, title: str = "标题") -> dict[str, Any]:
    """`note` 无默认值 → 行里必须显式给值，否则 422 `missing_field`。"""
    return {"sku": sku, "title": title, "note": ""}


# --------------------------------------------------------------------------- #
# 基础设施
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


async def _delete_with_body(
    api: Any, path: str, *, token: str, headers: dict[str, str], body: Any
) -> Any:
    """DELETE 需要带请求体（删除草稿行要 expected_draft_revision/expected_row_revision）。

    `support.Api.delete` 走 `AsyncHTTPClient.fetch`，它对 DELETE 带体默认抛
    `ValueError: Body must be None for method DELETE`，所以这里显式打开
    `allow_nonstandard_methods`，保持请求体形状与真实客户端一致。
    """
    request_headers = {"Accept": "application/json", "Content-Type": "application/json"}
    request_headers.update(headers)
    request_headers["Authorization"] = f"Bearer {token}"
    response = await api._client.fetch(
        api.base_url + "/api/v1" + path,
        method="DELETE",
        body=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers=request_headers,
        allow_nonstandard_methods=True,
        raise_error=False,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    parsed = json.loads(raw) if raw else None
    return support.Response(status=response.code, json=parsed, headers=dict(response.headers), raw=raw)


def _q(path: str, **params: Any) -> str:
    """把查询参数拼进路径（`support.Api` 没有 `params=`，只能自己拼）。"""
    pairs = [f"{name}={quote(str(value))}" for name, value in params.items() if value is not None]
    return path + ("?" + "&".join(pairs) if pairs else "")


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-res-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# 业务动作
# --------------------------------------------------------------------------- #
async def _create(
    api: Any,
    token: str,
    name: str,
    *,
    schema: dict[str, Any] | None = None,
    unique_key: Any = ("sku",),
    source_kind: str = "manual",
    workspace_id: str = DEFAULT_WORKSPACE,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "workspace_id": workspace_id,
        # 资源必须落在某个业务分类里（`dfc/services/asset_category.py:category_of` required=True）。
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "source_kind": source_kind,
        "schema": schema if schema is not None else _schema(),
    }
    if unique_key is not None:
        body["unique_key"] = list(unique_key)
    resp = await api.post("/resources", token=token, headers=_write_headers(), body=body)
    assert resp.status == 201, resp.raw
    return resp.data


async def _draft(api: Any, token: str, rid: str) -> dict[str, Any]:
    resp = await api.get(f"/resources/{rid}/draft", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


async def _add_rows(api: Any, token: str, rid: str, rows: list[dict[str, Any]], draft_revision: int) -> dict[str, Any]:
    resp = await api.post(
        f"/resources/{rid}/draft/rows",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": draft_revision, "rows": rows},
    )
    return resp


# --------------------------------------------------------------------------- #
# 1. 资源头：创建 + 详情 + 列表
# --------------------------------------------------------------------------- #
async def _scenario_create_and_get(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "商品字典")
    assert set(created) == HEAD_KEYS, created
    assert created["source_kind"] == "manual"
    assert created["workspace_id"] == DEFAULT_WORKSPACE
    assert created["current_version_id"] is None
    assert created["draft_revision"] == 1
    assert created["row_count"] == 0
    assert created["revision"] == 1
    assert created["etag"] == '"resource-1"'
    assert created["unique_key"] == ["sku"]
    assert created["codec_version"] == 1
    assert [f["field_id"] for f in created["schema"]["fields"]] == ["sku", "title", "qty", "note"]
    assert created["schema"]["fields"][2]["default"] == {"present": True, "value": 0}
    rid = created["id"]

    item = await api.get(f"/resources/{rid}", token=token)
    assert item.status == 200, item.raw
    assert set(item.data) == HEAD_KEYS, item.data
    assert item.data["id"] == rid
    assert item.data["etag"] == '"resource-1"'

    listing = await api.get(_q("/resources", workspace_id=DEFAULT_WORKSPACE), token=token)
    assert listing.status == 200, listing.raw
    assert set(listing.data) == {"items", "total", "page", "size"}
    assert listing.data["total"] == 1
    row = listing.data["items"][0]
    assert set(row) == LIST_KEYS, row
    assert row["id"] == rid and row["draft_revision"] == 1


# --------------------------------------------------------------------------- #
# 2. 资源头：参数校验
# --------------------------------------------------------------------------- #
async def _scenario_create_validation(api: Any, dsn: str) -> None:
    token = await api.ready_token()

    missing_key = await api.post(
        "/resources",
        token=token,
        body={ "workspace_id": DEFAULT_WORKSPACE, "category_id": support.TEST_CATEGORY_ID, "name": "无幂等键", "source_kind": "manual", "schema": _schema()},
    )
    assert missing_key.status == 400, missing_key.raw
    assert missing_key.err == "common.bad_param"

    no_workspace = await api.post(
        "/resources",
        token=token,
        headers=_write_headers(),
        body={ "category_id": support.TEST_CATEGORY_ID, "name": "缺空间", "source_kind": "manual", "schema": _schema()},
    )
    assert no_workspace.status == 400, no_workspace.raw
    assert no_workspace.err == "common.bad_param"

    bad_kind = await api.post(
        "/resources",
        token=token,
        headers=_write_headers(),
        body={ "workspace_id": DEFAULT_WORKSPACE, "category_id": support.TEST_CATEGORY_ID, "name": "非人工", "source_kind": "query", "schema": _schema()},
    )
    assert bad_kind.status == 400, bad_kind.raw
    assert bad_kind.err == "common.bad_param"

    bad_schema = await api.post(
        "/resources",
        token=token,
        headers=_write_headers(),
        body={ "workspace_id": DEFAULT_WORKSPACE, "category_id": support.TEST_CATEGORY_ID,
            "name": "坏结构",
            "source_kind": "manual",
            "schema": {"fields": [{"field_id": "1bad", "name": "x", "type": "pickle"}], "codec_version": 1},
        },
    )
    assert bad_schema.status == 422, bad_schema.raw
    assert bad_schema.err == "dictionary.validation_failed"
    rules = {item["rule"] for item in bad_schema.data["errors"]}
    assert "field_id_invalid" in rules, bad_schema.data

    await _create(api, token, "重名")
    dup = await api.post(
        "/resources",
        token=token,
        headers=_write_headers(),
        body={ "workspace_id": DEFAULT_WORKSPACE, "category_id": support.TEST_CATEGORY_ID, "name": "重名", "source_kind": "manual", "schema": _schema()},
    )
    assert dup.status == 409, dup.raw
    assert dup.err == "resource.name_taken"


# --------------------------------------------------------------------------- #
# 3. 资源头：改元数据（If-Match / revision / 只读字段）
# --------------------------------------------------------------------------- #
async def _scenario_update_metadata(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "待改名")
    rid = created["id"]

    no_match = await api.put(
        f"/resources/{rid}", token=token, headers=_write_headers(), body={"remark": "缺 If-Match"}
    )
    assert no_match.status == 428, no_match.raw
    assert no_match.err == "common.precondition_required"

    bad_match = await api.put(
        f"/resources/{rid}", token=token, headers=_write_headers(if_match='"workspace-1"'), body={"remark": "x"}
    )
    assert bad_match.status == 400, bad_match.raw
    assert bad_match.err == "common.bad_param"

    ok = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers(if_match='"resource-1"'),
        body={"name": "已改名", "remark": "手工维护"},
    )
    assert ok.status == 200, ok.raw
    assert ok.data["name"] == "已改名"
    assert ok.data["remark"] == "手工维护"
    assert ok.data["revision"] == 2
    assert ok.data["etag"] == '"resource-2"'

    stale = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers(if_match='"resource-1"'),
        body={"name": "再改一次"},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "common.version_conflict"

    forbidden = await api.put(
        f"/resources/{rid}",
        token=token,
        headers=_write_headers(if_match='"resource-2"'),
        body={"name": "越权字段", "current_version_id": "rv_fake"},
    )
    assert forbidden.status == 400, forbidden.raw
    assert forbidden.err == "common.bad_param"


# --------------------------------------------------------------------------- #
# 4. 资源头：删除（软删）+ 之后 404
# --------------------------------------------------------------------------- #
async def _scenario_delete(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "待删资源")
    rid = created["id"]

    # 缺 Idempotency-Key（带 If-Match）→ 400；缺 If-Match（带幂等键）→ 428。
    no_key = await api.delete(f"/resources/{rid}", token=token, headers={"If-Match": '"resource-1"'})
    assert no_key.status == 400, no_key.raw
    assert no_key.err == "common.bad_param"

    no_match = await api.delete(f"/resources/{rid}", token=token, headers=_write_headers())
    assert no_match.status == 428, no_match.raw
    assert no_match.err == "common.precondition_required"

    gone = await api.delete(f"/resources/{rid}", token=token, headers=_write_headers(if_match='"resource-1"'))
    assert gone.status == 200, gone.raw
    assert gone.data is None

    after = await api.get(f"/resources/{rid}", token=token)
    assert after.status == 404, after.raw
    assert after.err == "resource.not_found"

    listing = await api.get("/resources", token=token)
    assert listing.status == 200, listing.raw
    assert listing.data["total"] == 0


# --------------------------------------------------------------------------- #
# 5. 空间可见性：非成员读 404、权限不足 403
# --------------------------------------------------------------------------- #
async def _scenario_visibility(api: Any, dsn: str) -> None:
    admin = await api.ready_token()
    created = await _create(api, admin, "私有资源")
    rid = created["id"]

    await api.create_user(admin, "res_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("res_normal", "Normal#2026aa")
    hidden = await api.get(f"/resources/{rid}", token=normal)
    assert hidden.status == 404, hidden.raw
    assert hidden.err == "resource.not_found"

    denied = await api.post(
        "/resources",
        token=normal,
        headers=_write_headers(),
        body={ "workspace_id": DEFAULT_WORKSPACE, "category_id": support.TEST_CATEGORY_ID, "name": "无权限", "source_kind": "manual", "schema": _schema()},
    )
    assert denied.status == 403, denied.raw
    assert denied.err == "auth.forbidden"

    await api.create_user(admin, "res_auditor", role="auditor", password="Audit#2026aa")
    auditor = await api.login_token("res_auditor", "Audit#2026aa")
    # 模块权限模型：资源读写统一走 `resource` 模块位，出厂 auditor 只有 `audit` 位。
    visible = await api.get(f"/resources/{rid}", token=auditor)
    assert visible.status == 403, visible.raw
    assert visible.err == "auth.forbidden"

    auditor_write = await api.put(
        f"/resources/{rid}",
        token=auditor,
        headers=_write_headers(if_match='"resource-1"'),
        body={"remark": "审计只读"},
    )
    assert auditor_write.status == 403, auditor_write.raw
    assert auditor_write.err == "auth.forbidden"


# --------------------------------------------------------------------------- #
# 6. 草稿：详情 + 改 schema（CAS）
# --------------------------------------------------------------------------- #
async def _scenario_draft_schema(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "改结构")
    rid = created["id"]

    draft = await _draft(api, token, rid)
    assert set(draft) == DRAFT_KEYS, draft
    assert draft["resource_id"] == rid
    assert draft["draft_revision"] == 1
    assert draft["row_count"] == 0
    assert draft["unique_key"] == ["sku"]

    no_expected = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"schema": _schema()},
    )
    assert no_expected.status == 400, no_expected.raw
    assert no_expected.err == "common.bad_param"

    extended = _schema(
        {"field_id": "brand", "name": "品牌", "type": "string", "nullable": True,
         "default": {"present": True, "value": ""}}
    )
    updated = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": 1, "schema": extended, "unique_key": ["sku"]},
    )
    assert updated.status == 200, updated.raw
    assert updated.data["draft_revision"] == 2
    assert [f["field_id"] for f in updated.data["schema"]["fields"]][-1] == "brand"
    assert updated.data["validation_report"]["ok"] is True
    assert set(updated.data) == {
        "resource_id",
        "schema",
        "unique_key",
        "codec_version",
        "draft_revision",
        "row_count",
        "schema_hash",
        "content_hash",
        "validation_report",
    }, updated.data

    stale = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": 1, "schema": extended},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "dictionary.version_conflict"

    unchanged = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": 2, "schema": extended},
    )
    assert unchanged.status == 200, unchanged.raw
    # 未传 unique_key 时保持原键，而不是隐式清空。
    assert unchanged.data["unique_key"] == ["sku"]


# --------------------------------------------------------------------------- #
# 7. 草稿：改 schema 触发的整表重校验（422 且不落库）
# --------------------------------------------------------------------------- #
async def _scenario_draft_schema_revalidation(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "整表重校验")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("A-1")}], 1)
    assert added.status == 201, added.raw
    revision = added.data["draft_revision"]

    # 新列 `grade` 可空但**无**默认值 → 现存行缺该字段，必须 422。
    strict = _schema({"field_id": "grade", "name": "评级", "type": "string", "nullable": True})
    rejected = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "schema": strict},
    )
    assert rejected.status == 422, rejected.raw
    assert rejected.err == "dictionary.validation_failed"
    assert {item["rule"] for item in rejected.data["errors"]} == {"missing_field"}
    # 未提交任何改动：草稿版本停在原处。
    assert (await _draft(api, token, rid))["draft_revision"] == revision

    # 给默认值后同一操作成功，并且现存行被补上默认值。
    lenient = _schema(
        {"field_id": "grade", "name": "评级", "type": "string", "nullable": True,
         "default": {"present": True, "value": ""}}
    )
    accepted = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "schema": lenient},
    )
    assert accepted.status == 200, accepted.raw
    rows = await api.get(f"/resources/{rid}/draft/rows", token=token)
    assert rows.status == 200, rows.raw
    assert rows.data["items"][0]["cells"]["grade"] == ""


# --------------------------------------------------------------------------- #
# 8. 行：默认值填充 + 缺字段 422 + cells 键为 field_id
# --------------------------------------------------------------------------- #
async def _scenario_rows_tests(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "默认值")
    rid = created["id"]

    filled = await _add_rows(api, token, rid, [{"cells": {"sku": "A-1", "title": "甲", "note": ""}}], 1)
    assert filled.status == 201, filled.raw
    assert set(filled.data) == {"items", "draft_revision", "row_count"}
    assert filled.data["row_count"] == 1
    item = filled.data["items"][0]
    assert set(item) == ROW_KEYS, item
    assert item["row_revision"] == 1
    assert item["cells"] == {"sku": "A-1", "title": "甲", "qty": 0, "note": ""}
    assert filled.data["draft_revision"] == 2

    # `note` 可空但没有默认值 → 即使 nullable 也必须 422。
    missing = await _add_rows(api, token, rid, [{"cells": {"sku": "A-2", "title": "乙"}}], 2)
    assert missing.status == 422, missing.raw
    assert missing.err == "dictionary.validation_failed"
    assert set(missing.data) == {"errors", "truncated"}, missing.data
    errors = missing.data["errors"]
    assert {item["rule"] for item in errors} == {"missing_field"}
    # D-149：条目给 `field_id`（机器标识）；字段显示名「备注」不再进 data。
    assert errors[0]["field_id"] == "note"
    assert "field" not in errors[0]
    assert "value" not in errors[0]

    # 类型校验：int64 超 JS 安全整数范围必须走十进制字符串。
    not_int = await _add_rows(api, token, rid, [{"cells": {"sku": "A-3", "title": "丙", "note": "",
                                                          "qty": "1.5"}}], 2)
    assert not_int.status == 422, not_int.raw
    assert {item["rule"] for item in not_int.data["errors"]} == {"type_mismatch"}

    big = await _add_rows(
        api, token, rid, [{"cells": {"sku": "A-4", "title": "丁", "note": "", "qty": "9007199254740993"}}], 2
    )
    assert big.status == 201, big.raw
    assert big.data["items"][0]["cells"]["qty"] == "9007199254740993"

    # 未声明字段 → unknown_field
    unknown = await _add_rows(api, token, rid, [{"cells": {"sku": "A-5", "title": "戊", "note": "",
                                                            "nope": 1}}], 3)
    assert unknown.status == 422, unknown.raw
    assert {item["rule"] for item in unknown.data["errors"]} == {"unknown_field"}


# --------------------------------------------------------------------------- #
# 9. 行：唯一键冲突 409（整批未写入）
# --------------------------------------------------------------------------- #
async def _scenario_row_conflict(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "唯一键")
    rid = created["id"]

    first = await _add_rows(api, token, rid, [{"cells": _cells("K-1")}], 1)
    assert first.status == 201, first.raw
    revision = first.data["draft_revision"]

    conflict = await _add_rows(api, token, rid, [{"cells": _cells("K-1", "重复")}], revision)
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "dictionary.row_conflict"

    # 同一批内部重复也算冲突（422 duplicate_key），不是写库里撞索引。
    dup_in_batch = await _add_rows(
        api, token, rid, [{"cells": _cells("K-2")}, {"cells": _cells("K-2")}], revision
    )
    assert dup_in_batch.status == 422, dup_in_batch.raw
    assert {item["rule"] for item in dup_in_batch.data["errors"]} == {"duplicate_key"}
    # D-149：条目只有四键白名单，`conflicts_with_row_index` 已去掉，改报冲突那一行。
    assert set(dup_in_batch.data) == {"errors", "truncated"}, dup_in_batch.data
    assert dup_in_batch.data["errors"][0]["row_index"] == 1, dup_in_batch.data
    assert "conflicts_with_row_index" not in dup_in_batch.data["errors"][0]

    # 键列不可空：sku 在结构里是 nullable=false → 先撞 null_not_allowed。
    key_null_batch = await _add_rows(
        api, token, rid, [{"cells": {"sku": None, "title": "空键", "note": "", "qty": 0}}], revision
    )
    assert key_null_batch.status == 422, key_null_batch.raw
    assert {item["rule"] for item in key_null_batch.data["errors"]} == {"null_not_allowed"}

    # 把 sku 放宽成 nullable 之后，唯一键列取 NULL 必须撞 key_null（键列禁 NULL）。
    relaxed = _schema()
    relaxed["fields"][0]["nullable"] = True
    updated = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "schema": relaxed, "unique_key": ["sku"]},
    )
    assert updated.status == 200, updated.raw
    relax_revision = updated.data["draft_revision"]
    assert relax_revision == revision + 1

    key_null = await _add_rows(
        api, token, rid, [{"cells": {"sku": None, "title": "空键", "note": "", "qty": 0}}], relax_revision
    )
    assert key_null.status == 422, key_null.raw
    assert {item["rule"] for item in key_null.data["errors"]} == {"key_null"}

    # 冲突后行数不变（整批原子）。
    draft = await _draft(api, token, rid)
    assert draft["row_count"] == 1
    assert draft["draft_revision"] == relax_revision


# --------------------------------------------------------------------------- #
# 10. 行：keyset 分页 + 游标签名 + 快照失效
# --------------------------------------------------------------------------- #
async def _scenario_rows_paging(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "分页")
    rid = created["id"]

    batch = [{"cells": _cells(f"P-{index:02d}")} for index in range(5)]
    added = await _add_rows(api, token, rid, batch, 1)
    assert added.status == 201, added.raw
    revision = added.data["draft_revision"]
    assert len(added.data["items"]) == 5
    assert len({item["row_id"] for item in added.data["items"]}) == 5

    page1 = await api.get(
        _q(f"/resources/{rid}/draft/rows", limit=2, draft_revision=revision), token=token
    )
    assert page1.status == 200, page1.raw
    assert set(page1.data) == {"items", "next_cursor", "has_more", "draft_revision", "row_count"}
    assert len(page1.data["items"]) == 2
    assert page1.data["has_more"] is True
    assert page1.data["draft_revision"] == revision
    assert page1.data["row_count"] == 5
    first_ids = [item["row_id"] for item in page1.data["items"]]

    page2 = await api.get(
        _q(f"/resources/{rid}/draft/rows", limit=2, cursor=page1.data["next_cursor"]),
        token=token,
    )
    assert page2.status == 200, page2.raw
    assert len(page2.data["items"]) == 2
    assert not (set(first_ids) & {item["row_id"] for item in page2.data["items"]})

    page3 = await api.get(
        _q(f"/resources/{rid}/draft/rows", limit=2, cursor=page2.data["next_cursor"]),
        token=token,
    )
    assert page3.status == 200, page3.raw
    assert len(page3.data["items"]) == 1
    assert page3.data["has_more"] is False
    assert page3.data["next_cursor"] is None

    # 游标必须服务端签名：改一个字符就 400。
    tampered = page1.data["next_cursor"][:-2] + ("aa" if page1.data["next_cursor"][-2:] != "aa" else "bb")
    broken = await api.get(_q(f"/resources/{rid}/draft/rows", cursor=tampered), token=token)
    assert broken.status == 400, broken.raw
    assert broken.err == "dictionary.cursor_invalid"

    garbage = await api.get(_q(f"/resources/{rid}/draft/rows", cursor="not-a-cursor"), token=token)
    assert garbage.status == 400, garbage.raw
    assert garbage.err == "dictionary.cursor_invalid"

    # 草稿一变 → 旧游标 409 snapshot_stale。
    bumped = await _add_rows(api, token, rid, [{"cells": _cells("P-99")}], revision)
    assert bumped.status == 201, bumped.raw

    stale_cursor = await api.get(
        _q(f"/resources/{rid}/draft/rows", cursor=page1.data["next_cursor"]), token=token
    )
    assert stale_cursor.status == 409, stale_cursor.raw
    assert stale_cursor.err == "dictionary.snapshot_stale"

    stale_revision = await api.get(
        _q(f"/resources/{rid}/draft/rows", draft_revision=revision), token=token
    )
    assert stale_revision.status == 409, stale_revision.raw
    assert stale_revision.err == "dictionary.snapshot_stale"

    # limit 上限夹到 200（不会 400）。
    clamped = await api.get(_q(f"/resources/{rid}/draft/rows", limit=1000), token=token)
    assert clamped.status == 200, clamped.raw
    assert len(clamped.data["items"]) == 6


# --------------------------------------------------------------------------- #
# 11. 行：PATCH（局部覆盖、无隐式 trim）+ DELETE
# --------------------------------------------------------------------------- #
async def _scenario_row_patch_delete(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "改行删行")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("M-1", "旧标题")}], 1)
    assert added.status == 201, added.raw
    row = added.data["items"][0]
    revision = added.data["draft_revision"]

    patched = await api.request(
        "PATCH",
        f"/resources/{rid}/draft/rows/{row['row_id']}",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "expected_row_revision": 1, "cells": {"title": "新标题"}},
    )
    assert patched.status == 200, patched.raw
    assert set(patched.data) == {"row_id", "row_revision", "cells", "draft_revision"}
    assert patched.data["row_revision"] == 2
    # 未出现的字段保持原值（sku / note / qty 都没被抹掉）。
    assert patched.data["cells"] == {"sku": "M-1", "title": "新标题", "qty": 0, "note": ""}
    revision = patched.data["draft_revision"]

    # 无隐式 trim：前后空格原样保留。
    untrimmed = await api.request(
        "PATCH",
        f"/resources/{rid}/draft/rows/{row['row_id']}",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "expected_row_revision": 2, "cells": {"title": "  空格  "}},
    )
    assert untrimmed.status == 200, untrimmed.raw
    assert untrimmed.data["cells"]["title"] == "  空格  "
    revision = untrimmed.data["draft_revision"]

    stale_row = await api.request(
        "PATCH",
        f"/resources/{rid}/draft/rows/{row['row_id']}",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "expected_row_revision": 1, "cells": {"title": "x"}},
    )
    assert stale_row.status == 409, stale_row.raw
    assert stale_row.err == "dictionary.row_conflict"
    assert stale_row.data["current_row_revision"] == 3

    missing_row = await api.request(
        "PATCH",
        f"/resources/{rid}/draft/rows/row_missing",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "expected_row_revision": 1, "cells": {"title": "x"}},
    )
    assert missing_row.status == 404, missing_row.raw
    assert missing_row.err == "dictionary.row_not_found"

    deleted = await _delete_with_body(
        api,
        f"/resources/{rid}/draft/rows/{row['row_id']}",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "expected_row_revision": 3},
    )
    assert deleted.status == 200, deleted.raw
    assert deleted.data["deleted_row_id"] == row["row_id"]
    assert deleted.data["row_count"] == 0

    # 删完再删 → 404（不静默放过）。
    again = await _delete_with_body(
        api,
        f"/resources/{rid}/draft/rows/{row['row_id']}",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": deleted.data["draft_revision"], "expected_row_revision": 1},
    )
    assert again.status == 404, again.raw
    assert again.err == "dictionary.row_not_found"


# --------------------------------------------------------------------------- #
# 12. import：append / replace（二次确认）/ 413 上限
# --------------------------------------------------------------------------- #
async def _scenario_import(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "导入导出")
    rid = created["id"]

    appended = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": 1,
            "mode": "append",
            "rows": [{"cells": _cells("I-1")}, {"cells": _cells("I-2")}],
        },
    )
    assert appended.status == 200, appended.raw
    assert set(appended.data) == {"imported_rows", "draft_revision", "row_count", "content_hash"}
    assert appended.data["imported_rows"] == 2
    assert appended.data["row_count"] == 2
    revision = appended.data["draft_revision"]

    no_confirm = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "mode": "replace", "rows": [{"cells": _cells("I-9")}]},
    )
    assert no_confirm.status == 409, no_confirm.raw
    assert no_confirm.err == "dictionary.replace_confirm"
    # 未确认 → 一行都没动。
    assert (await _draft(api, token, rid))["row_count"] == 2

    replaced = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": revision,
            "mode": "replace",
            "confirm_replace": True,
            "rows": [{"cells": _cells("I-9")}],
        },
    )
    assert replaced.status == 200, replaced.raw
    assert replaced.data["row_count"] == 1
    assert replaced.data["imported_rows"] == 1
    revision = replaced.data["draft_revision"]

    bad_mode = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "mode": "upsert", "rows": [{"cells": _cells("I-9")}]},
    )
    assert bad_mode.status == 400, bad_mode.raw
    assert bad_mode.err == "common.bad_param"

    too_many = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": revision,
            "mode": "append",
            "rows": [{"cells": _cells(f"B-{index}")} for index in range(10001)],
        },
    )
    assert too_many.status == 413, too_many.raw
    assert too_many.err == "dictionary.import_too_large"
    assert too_many.data["max_rows"] == 10000

    # 结构指纹不一致 → 409 version_conflict（导入依据过期）。
    stale_hash = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": revision,
            "mode": "append",
            "schema_hash": "0000000000000000000000000000000000000000000000000000000000000000",
            "rows": [{"cells": _cells("I-10")}],
        },
    )
    assert stale_hash.status == 409, stale_hash.raw
    assert stale_hash.err == "dictionary.version_conflict"


# --------------------------------------------------------------------------- #
# 13. validate：只出报告，不改草稿
# --------------------------------------------------------------------------- #
async def _scenario_validate(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "校验")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("V-1")}], 1)
    assert added.status == 201, added.raw
    revision = added.data["draft_revision"]

    report = await api.post(
        f"/resources/{rid}/draft/validate",
        token=token,
        body={"expected_draft_revision": revision},
    )
    assert report.status == 200, report.raw
    assert set(report.data) == {
        "ok",
        "resource_id",
        "draft_revision",
        "schema_hash",
        "content_hash",
        "row_count",
        "checks",
        "errors",
        "errors_truncated",
    }, report.data
    assert report.data["ok"] is True
    assert report.data["errors"] == []
    assert report.data["row_count"] == 1
    assert [item["name"] for item in report.data["checks"]] == [
        "schema",
        "unique_key",
        "rows",
        "unique_key_values",
    ]
    assert (await _draft(api, token, rid))["draft_revision"] == revision

    conflict = await api.post(
        f"/resources/{rid}/draft/validate",
        token=token,
        body={"expected_draft_revision": revision + 5},
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "dictionary.version_conflict"


# --------------------------------------------------------------------------- #
# 14. export：必须显式 draft_revision
# --------------------------------------------------------------------------- #
async def _scenario_export(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "导出")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("E-1")}], 1)
    assert added.status == 201, added.raw
    revision = added.data["draft_revision"]

    no_revision = await api.get(f"/resources/{rid}/draft/export", token=token)
    assert no_revision.status == 400, no_revision.raw
    assert no_revision.err == "common.bad_param"

    exported = await api.get(
        _q(f"/resources/{rid}/draft/export", draft_revision=revision), token=token
    )
    assert exported.status == 200, exported.raw
    assert set(exported.data) == {
        "resource_id",
        "schema",
        "unique_key",
        "codec_version",
        "draft_revision",
        "items",
        "next_cursor",
        "has_more",
        "row_count",
        "content_hash",
    }, exported.data
    assert exported.data["draft_revision"] == revision
    assert exported.data["has_more"] is False
    assert exported.data["items"][0]["cells"]["sku"] == "E-1"

    stale = await api.get(_q(f"/resources/{rid}/draft/export", draft_revision=revision + 7), token=token)
    assert stale.status == 409, stale.raw
    assert stale.err == "dictionary.snapshot_stale"


# --------------------------------------------------------------------------- #
# 15. publish + 版本三端点
# --------------------------------------------------------------------------- #
async def _scenario_publish_and_versions(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "发布版本")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("R-1")}, {"cells": _cells("R-2")}], 1)
    assert added.status == 201, added.raw
    revision = added.data["draft_revision"]

    published = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": revision, "note": "首次发布"},
    )
    assert published.status == 201, published.raw
    assert set(published.data) == {
        "resource_id",
        "resource_version_id",
        "version_no",
        "columns",
        "unique_key",
        "row_count",
        "size",
        "sha256",
        "codec_version",
        "published_at",
        "current_version_id",
        "draft_revision",
        "note",
    }, published.data
    assert published.data["version_no"] == 1
    assert published.data["row_count"] == 2
    assert published.data["columns"] == ["SKU", "标题", "数量", "备注"]
    assert published.data["unique_key"] == ["sku"]
    assert published.data["current_version_id"] == published.data["resource_version_id"]
    assert isinstance(published.data["size"], int) and published.data["size"] > 0
    assert len(published.data["sha256"]) == 64
    vid = published.data["resource_version_id"]

    head = await api.get(f"/resources/{rid}", token=token)
    assert head.status == 200, head.raw
    assert head.data["current_version_id"] == vid
    assert head.data["revision"] == 2
    assert head.data["last_checked_at"] != ""

    versions = await api.get(f"/resources/{rid}/versions", token=token)
    assert versions.status == 200, versions.raw
    assert versions.data["total"] == 1
    assert set(versions.data["items"][0]) == VERSION_KEYS, versions.data["items"][0]
    assert versions.data["items"][0]["resource_version_id"] == vid
    assert versions.data["items"][0]["version_no"] == 1

    detail = await api.get(f"/resources/{rid}/versions/{vid}", token=token)
    assert detail.status == 200, detail.raw
    assert detail.data["columns"] == ["SKU", "标题", "数量", "备注"]
    assert detail.data["unique_key"] == ["sku"]
    assert set(detail.data["pins_summary"]) == {"build", "release", "execution", "backup"}
    assert detail.data["sha256"] == published.data["sha256"]

    rows = await api.get(f"/resources/{rid}/versions/{vid}/rows", token=token)
    assert rows.status == 200, rows.raw
    assert set(rows.data) == {
        "resource_version_id",
        "columns",
        "items",
        "next_cursor",
        "has_more",
        "row_count",
        "sha256",
    }, rows.data
    assert rows.data["row_count"] == 2
    # 版本行按**显示名**存（下游 connector 按列名取数）。
    assert set(rows.data["items"][0]) == {"SKU", "标题", "数量", "备注"}

    missing_version = await api.get(f"/resources/{rid}/versions/rv_missing", token=token)
    assert missing_version.status == 404, missing_version.raw
    assert missing_version.err == "resource.version_not_found"

    # 发布后草稿仍可继续编辑；再发布得到 version_no 2。
    more = await _add_rows(api, token, rid, [{"cells": _cells("R-3")}], revision)
    assert more.status == 201, more.raw
    second = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": more.data["draft_revision"]},
    )
    assert second.status == 201, second.raw
    assert second.data["version_no"] == 2
    assert second.data["row_count"] == 3
    assert second.data["resource_version_id"] != vid

    versions2 = await api.get(f"/resources/{rid}/versions", token=token)
    assert versions2.data["total"] == 2
    assert versions2.data["items"][0]["version_no"] == 2


# --------------------------------------------------------------------------- #
# 16. publish：首次发布必须声明 unique_key（422，不生成版本）
# --------------------------------------------------------------------------- #
async def _scenario_publish_requires_key(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "无唯一键", unique_key=None)
    rid = created["id"]
    assert created["unique_key"] == []

    added = await _add_rows(api, token, rid, [{"cells": _cells("N-1")}], 1)
    assert added.status == 201, added.raw

    rejected = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": added.data["draft_revision"]},
    )
    assert rejected.status == 422, rejected.raw
    assert rejected.err == "dictionary.validation_failed"
    assert {item["rule"] for item in rejected.data["errors"]} == {"unique_key_required"}

    head = await api.get(f"/resources/{rid}", token=token)
    assert head.data["current_version_id"] is None
    assert (await api.get(f"/resources/{rid}/versions", token=token)).data["total"] == 0


# --------------------------------------------------------------------------- #
# 17. resource.not_manual：非人工发起的资源不能编辑字典
# --------------------------------------------------------------------------- #
async def _scenario_not_manual(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "被改成查库")
    rid = created["id"]
    # 直接把人工资源改成查询型：source_revision 必须一起给（ck_resource_source_revision
    # 要求 manual 为 NULL、来源型为正整数），否则先撞约束。
    await _execute(
        dsn,
        "UPDATE dfc_resource SET source_kind = 'query', source_revision = 1 WHERE id = %s",
        (rid,),
    )

    head = await api.get(f"/resources/{rid}", token=token)
    assert head.status == 200, head.raw
    assert head.data["source_kind"] == "query"

    draft = await api.get(f"/resources/{rid}/draft", token=token)
    assert draft.status == 409, draft.raw
    assert draft.err == "resource.not_manual"

    rows = await api.get(f"/resources/{rid}/draft/rows", token=token)
    assert rows.status == 409, rows.raw
    assert rows.err == "resource.not_manual"

    # 非人工发布走的是「来源型定版」：没有 expected_source_revision 就无从核对来源，
    # 按参数错误而不是 not_manual 拒（§9.10.2）。
    publish = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": 1},
    )
    assert publish.status == 400, publish.raw
    assert publish.err == "common.bad_param"


# --------------------------------------------------------------------------- #
# 18. resource.in_use：有冻结引用时不能删资源
# --------------------------------------------------------------------------- #
async def _scenario_in_use(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "被模型冻结")
    rid = created["id"]

    added = await _add_rows(api, token, rid, [{"cells": _cells("F-1")}], 1)
    assert added.status == 201, added.raw
    published = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": added.data["draft_revision"]},
    )
    assert published.status == 201, published.raw
    vid = published.data["resource_version_id"]

    await _execute(
        dsn,
        "INSERT INTO dfc_resource_version_pin (resource_id, version_id, pin_kind, holder_id)"
        " VALUES (%s, %s, 'build', 'mdl_frozen')",
        (rid, vid),
    )

    head = await api.get(f"/resources/{rid}", token=token)
    assert head.data["revision"] == 2
    blocked = await api.delete(
        f"/resources/{rid}", token=token, headers=_write_headers(if_match='"resource-2"')
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "resource.in_use"
    assert blocked.data["pins"] == {"build": 1}

    # 引用没解除 → 资源仍在，版本也没被级联删掉。
    assert (await api.get(f"/resources/{rid}", token=token)).status == 200
    assert (await api.get(f"/resources/{rid}/versions", token=token)).data["total"] == 1


# --------------------------------------------------------------------------- #
# 测试入口（每个场景一个用例）
# --------------------------------------------------------------------------- #
def test_resource_create_and_get(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_create_and_get)


def test_resource_create_validation(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_create_validation)


def test_resource_update_metadata(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_update_metadata)


def test_resource_delete(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete)


def test_resource_visibility(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_visibility)


def test_resource_draft_schema(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_draft_schema)


def test_resource_draft_schema_revalidation(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_draft_schema_revalidation)


def test_resource_rows_tests(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rows_tests)


def test_resource_row_conflict(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_row_conflict)


def test_resource_rows_paging(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rows_paging)


def test_resource_row_patch_delete(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_row_patch_delete)


def test_resource_import(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_import)


def test_resource_validate(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_validate)


def test_resource_export(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_export)


def test_resource_publish_and_versions(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_publish_and_versions)


def test_resource_publish_requires_key(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_publish_requires_key)


def test_resource_not_manual(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_not_manual)


def test_resource_in_use(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_in_use)


# --------------------------------------------------------------------------- #
# 19. 校验失败的 data 形状（D-149）
#     `data = {"errors": [{row_id?, row_index?, field_id?, rule}], "truncated": bool}`
#     —— 四键白名单、rule 闭集、不回显字段名与单元值；前端靠 row_index + field_id 高亮单元格。
# --------------------------------------------------------------------------- #
ERROR_ENTRY_KEYS = {"row_id", "row_index", "field_id", "rule"}


def _check_error_envelope(data: dict[str, Any]) -> None:
    """422 `dictionary.validation_failed` 的 data 形状。"""
    assert set(data) == {"errors", "truncated"}, data
    assert isinstance(data["truncated"], bool), data
    assert isinstance(data["errors"], list) and data["errors"], data
    for entry in data["errors"]:
        assert set(entry) <= ERROR_ENTRY_KEYS, entry
        assert "field" not in entry, entry
        assert entry["rule"] in dictionary_service.VALIDATION_RULES, entry


async def _scenario_validation_error_shape(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "错误形状")
    rid = created["id"]

    # 结构级：坏 field_id。此时还没有合法标识 → 条目只有 rule（不拿 "fields[0]" 凑数）。
    revision = (await _draft(api, token, rid))["draft_revision"]
    bad_schema = await api.put(
        f"/resources/{rid}/draft",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": revision,
            "schema": {
                "fields": [{"field_id": "1bad", "name": "x", "type": "string"}],
                "codec_version": 1,
            },
        },
    )
    assert bad_schema.status == 422, bad_schema.raw
    assert bad_schema.err == "dictionary.validation_failed"
    _check_error_envelope(bad_schema.data)
    entry = bad_schema.data["errors"][0]
    assert entry["rule"] == "field_id_invalid", entry
    assert "field_id" not in entry, entry
    assert bad_schema.data["truncated"] is False

    # 行级：`qty` 给了非整数 → row_index 与 field_id 同时给。
    revision = (await _draft(api, token, rid))["draft_revision"]
    bad_cell = await _add_rows(
        api,
        token,
        rid,
        [{"cells": {"sku": "E-1", "title": "甲", "note": "", "qty": "1.5"}}],
        revision,
    )
    assert bad_cell.status == 422, bad_cell.raw
    _check_error_envelope(bad_cell.data)
    entry = bad_cell.data["errors"][0]
    assert entry["rule"] == "type_mismatch", entry
    assert entry["row_index"] == 0, entry
    assert entry["field_id"] == "qty", entry

    # 批内重复：指不出单一字段 → 只给 row_index，不再带 conflicts_with_row_index。
    revision = (await _draft(api, token, rid))["draft_revision"]
    dup = await _add_rows(
        api, token, rid, [{"cells": _cells("E-2")}, {"cells": _cells("E-2")}], revision
    )
    assert dup.status == 422, dup.raw
    _check_error_envelope(dup.data)
    entry = dup.data["errors"][0]
    assert entry["rule"] == "duplicate_key", entry
    assert entry["row_index"] == 1, entry
    assert "field_id" not in entry, entry
    assert "conflicts_with_row_index" not in entry, entry

    # 未知字段：field_id 回显请求里的标识（是标识，不是显示名）。
    revision = (await _draft(api, token, rid))["draft_revision"]
    unknown = await _add_rows(
        api,
        token,
        rid,
        [{"cells": {"sku": "E-3", "title": "乙", "note": "", "nope": 1}}],
        revision,
    )
    assert unknown.status == 422, unknown.raw
    _check_error_envelope(unknown.data)
    entry = unknown.data["errors"][0]
    assert entry["rule"] == "unknown_field", entry
    assert entry["field_id"] == "nope", entry

    # rule 闭集：未知短码落兜底 `invalid`，自由文本进不了 data。
    assert dictionary_service._verr("this_is_not_a_rule") == {"rule": "invalid"}
    assert dictionary_service._verr("type_mismatch", row_index=2, field_id="qty") == {
        "row_index": 2,
        "field_id": "qty",
        "rule": "type_mismatch",
    }
    assert dictionary_service._verr("duplicate_key", row_id="r-1") == {
        "row_id": "r-1",
        "rule": "duplicate_key",
    }


def test_resource_validation_error_shape(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_validation_error_shape)
