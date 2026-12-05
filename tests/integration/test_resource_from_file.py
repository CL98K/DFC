"""§9.10.2 上传建字典（`POST /resources/from-file`）+ 资源列表检索/排序（真实 HTTP + PG）。

覆盖契约 §9.10.2「上传建字典合同（设计裁决，待实施验证）」的落地口径：

- 表头即字段，字段不可变 `c1..cN`、`codec_version=1`、`default={present:false}`；
  表头空/重复/超长/行宽不齐一律 422，**不自动改名、不补列、不丢行**；
- 无可信目标 schema 时**一律按字符串保留解码后的原始文本**（不做类型猜测）；
  XLSX 原生数值/日期要求用户先转规范文本（小数单元格 422）；
- 唯一键只从「整列非 NULL 且唯一」的单列里按列序取第一个，没有合格列 422
  `no_valid_key`；也接受显式联合键；
- 建资源头 + 落草稿行同一事务，首版非空成功 `draft_revision=2`；
- `GET /resources` 的 `sort=name|created_at` / `order=asc|desc`、`q` 名称子串
  （通配符按字面转义）与 ID 前缀。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import io
import json
import uuid
from typing import Any

import openpyxl
import psycopg
import support

from dfc.services.auth import perm

DOMAIN_ROUTES: list[Any] = []

DEFAULT_WORKSPACE = "ws_test"


def _routes() -> list[Any]:
    global DOMAIN_ROUTES
    if not DOMAIN_ROUTES:
        from dfc.web.handlers.ext import resources as resource_handlers

        DOMAIN_ROUTES = list(resource_handlers.ROUTES)
    return DOMAIN_ROUTES


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in _routes() if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _fields(name: str, *, category: bool = True) -> dict[str, str]:
    fields = {"workspace_id": DEFAULT_WORKSPACE, "name": name}
    if category:
        fields["category_id"] = support.TEST_CATEGORY_ID
    return fields


async def _upload(
    api: Any,
    token: str,
    *,
    fields: dict[str, str],
    payload: bytes,
    filename: str,
    idem: str | None = None,
) -> Any:
    """multipart/form-data 上传建字典（`support.Api` 只发 JSON，这里走底层 client）。"""
    boundary = f"----dfc{_key().replace('-', '')}"
    chunks: list[bytes] = []
    for field, value in fields.items():
        chunks.extend(
            [
                f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"\r\n\r\n'.encode(),
                str(value).encode("utf-8"),
                b"\r\n",
            ]
        )
    chunks.extend(
        [
            (
                f'--{boundary}\r\nContent-Disposition: form-data; name="file";'
                f' filename="{filename}"\r\nContent-Type: application/octet-stream\r\n\r\n'
            ).encode(),
            payload,
            b"\r\n",
            f"--{boundary}--\r\n".encode(),
        ]
    )
    response = await api._client.fetch(
        api.base_url + "/api/v1/resources/from-file",
        method="POST",
        body=b"".join(chunks),
        headers={
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {token}",
            "Idempotency-Key": idem or _key(),
        },
        allow_nonstandard_methods=True,
        raise_error=False,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    parsed = json.loads(raw) if raw else None
    return support.Response(
        status=response.code, json=parsed, headers=dict(response.headers), raw=raw
    )


def _xlsx(headers: list[str], rows: list[list[Any]], *, sheets: dict[str, Any] | None = None) -> bytes:
    """生成 XLSX；`sheets` 非空时按 `{页名: (headers, rows)}` 造多页工作簿。"""
    book = openpyxl.Workbook()
    default = book.active
    default.title = "data"
    if sheets:
        for title, content in sheets.items():
            sheet = default if title == "data" else book.create_sheet(title)
            sheet.append(content[0])
            for row in content[1]:
                sheet.append(row)
    else:
        default.append(headers)
        for row in rows:
            default.append(row)
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


#: 全文本 CSV：`~null` 表达 NULL，空单元格是空串（契约：空串不转 NULL）。
TEXT_CSV = "sku,qty,note\nA001,3,甲\nA002,~null,\n".encode("utf-8")


def _rules(resp: Any) -> list[str]:
    return [str(item.get("rule")) for item in (resp.data or {}).get("errors") or []]


def _member(dsn: str, user_id: str, actions: dict[str, list[str]]) -> None:
    """把账号加为 `ws_test` 的 active 成员并限定空间动作。

    业务投影读「角色模块布尔 ∩ active 成员 ∩ `module_actions`」，所以只插成员行不够，
    必须显式写 `module_actions`；直写后又得 `perm.gate().reset()`，否则还在用旧快照。
    """
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
            " added_at, module_actions) VALUES (%s, %s, 'active', 'admin', now(), %s::jsonb)"
            " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active',"
            " module_actions = EXCLUDED.module_actions",
            (DEFAULT_WORKSPACE, user_id, json.dumps(actions)),
        )
        conn.commit()
    perm.gate().reset()


# --------------------------------------------------------------------------- #
# 场景：CSV
# --------------------------------------------------------------------------- #
def test_csv_upload_keeps_text_columns_and_auto_key(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        resp = await _upload(
            api, token, fields=_fields("文本字典"), payload=TEXT_CSV, filename="text.csv"
        )
        assert resp.status == 201, resp.raw
        data = resp.data
        assert data["name"] == "文本字典"
        assert data["workspace_id"] == DEFAULT_WORKSPACE
        assert data["category_id"] == support.TEST_CATEGORY_ID
        assert data["source_kind"] == "manual"
        assert data["current_version_id"] is None, "上传建字典不发布"
        assert data["row_count"] == 2
        assert data["draft_revision"] == 2, "建资源是第 1 版，导入行成功后应为第 2 版"

        fields = data["schema"]["fields"]
        assert [item["field_id"] for item in fields] == ["c1", "c2", "c3"]
        assert [item["name"] for item in fields] == ["sku", "qty", "note"]
        assert [item["type"] for item in fields] == ["string", "string", "string"], (
            "无可信目标 schema 时一律 string，不做类型猜测"
        )
        assert all(item["default"] == {"present": False} for item in fields)
        assert data["schema"]["codec_version"] == 1
        # 只有 `~null` 才是显式 NULL：qty 列因此 nullable，空串不算 NULL。
        assert [item["nullable"] for item in fields] == [False, True, False]
        assert data["unique_key"] == ["c1"]
        assert fields[0]["nullable"] is False, "键列通过整列复核后固定为非空"

        rid = data["id"]
        draft = await api.get(f"/resources/{rid}/draft", token=token)
        assert draft.status == 200, draft.raw
        assert draft.data["row_count"] == 2
        assert draft.data["draft_revision"] == 2
        assert draft.data["unique_key"] == ["c1"]

        rows = await api.get(f"/resources/{rid}/draft/rows", token=token)
        assert rows.status == 200, rows.raw
        cells = {item["cells"]["c1"]: item["cells"] for item in rows.data["items"]}
        assert set(cells) == {"A001", "A002"}
        assert cells["A001"] == {"c1": "A001", "c2": "3", "c3": "甲"}
        assert cells["A002"]["c2"] is None, "`~null` 落库为 NULL"
        assert cells["A002"]["c3"] == "", "空单元格是空串，不是 NULL"

    _run(api_db, monkeypatch, scenario)


def test_csv_upload_picks_first_qualifying_key_or_union_key(api_db: str, monkeypatch) -> None:
    payload = b"g,n\nx,1\nx,2\n"

    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        auto = await _upload(
            api, token, fields=_fields("自动键"), payload=payload, filename="k.csv"
        )
        assert auto.status == 201, auto.raw
        # 第一列有重复 → 不合资格；按列序取第一个整列非 NULL 且唯一的单列。
        assert auto.data["unique_key"] == ["c2"]

        union_fields = _fields("联合键")
        union_fields["unique_key"] = json.dumps(["c1", "c2"])
        union = await _upload(
            api, token, fields=union_fields, payload=payload, filename="k.csv"
        )
        assert union.status == 201, union.raw
        assert union.data["unique_key"] == ["c1", "c2"]

        bad_fields = _fields("未知键列")
        bad_fields["unique_key"] = json.dumps(["c9"])
        bad = await _upload(
            api, token, fields=bad_fields, payload=payload, filename="k.csv"
        )
        assert bad.status == 422, bad.raw
        assert bad.err == "dictionary.validation_failed"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 场景：幂等重放
# --------------------------------------------------------------------------- #
def test_upload_replays_same_key_without_rebuilding(api_db: str, monkeypatch) -> None:
    """契约：同键同体重放应返回原资源与原回执，不重建草稿行。"""

    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        idem = _key()
        fields = _fields("幂等字典")
        first = await _upload(
            api, token, fields=fields, payload=TEXT_CSV, filename="text.csv", idem=idem
        )
        second = await _upload(
            api, token, fields=fields, payload=TEXT_CSV, filename="text.csv", idem=idem
        )
        assert first.status == 201 and second.status == 201, (first.raw, second.raw)
        assert second.data["id"] == first.data["id"], "同键同体重放不重建资源"
        assert second.data["draft_revision"] == 2, "重放不重复导入（不应变成第 3 版）"
        assert second.data["row_count"] == 2

        listing = await api.get(f"/resources?workspace_id={DEFAULT_WORKSPACE}", token=token)
        assert listing.status == 200, listing.raw
        assert listing.data["total"] == 1

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 场景：XLSX
# --------------------------------------------------------------------------- #
def test_xlsx_upload_keeps_text_cells(api_db: str, monkeypatch) -> None:
    payload = _xlsx(
        ["名称", "分组", "单价"],
        [["苹果", "水果", "1.50"], ["梨", "水果", "2.25"]],
    )

    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        resp = await _upload(
            api, token, fields=_fields("水果字典"), payload=payload, filename="fruit.xlsx"
        )
        assert resp.status == 201, resp.raw
        data = resp.data
        assert data["row_count"] == 2
        assert data["draft_revision"] == 2
        assert [item["type"] for item in data["schema"]["fields"]] == ["string"] * 3
        assert data["unique_key"] == ["c1"]

        rows = await api.get(f"/resources/{data['id']}/draft/rows", token=token)
        assert rows.status == 200, rows.raw
        cells = {item["cells"]["c1"]: item["cells"] for item in rows.data["items"]}
        assert cells["苹果"]["c3"] == "1.50", "文本单元格原样保留（不做数值化）"
        assert cells["梨"]["c2"] == "水果"

    _run(api_db, monkeypatch, scenario)


def test_xlsx_sheet_selection_and_rejections(api_db: str, monkeypatch) -> None:
    two_sheets = _xlsx(
        [],
        [],
        sheets={
            "data": (["a"], [["1"]]),
            "extra": (["b"], [["2"]]),
        },
    )
    merged = _xlsx(["a", "b"], [["1", "2"]])
    book = openpyxl.load_workbook(io.BytesIO(merged))
    book["data"].merge_cells("A2:B2")
    buffer = io.BytesIO()
    book.save(buffer)
    merged_cells = buffer.getvalue()

    async def scenario(api: Any) -> None:
        token = await api.ready_token()

        ambiguous = await _upload(
            api, token, fields=_fields("多页未指定"), payload=two_sheets, filename="m.xlsx"
        )
        assert ambiguous.status == 422, ambiguous.raw
        assert ambiguous.err == "dictionary.validation_failed"
        assert "sheet" in str(ambiguous.message)

        picked = _fields("多页指定页")
        picked["sheet"] = "extra"
        selected = await _upload(api, token, fields=picked, payload=two_sheets, filename="m.xlsx")
        assert selected.status == 201, selected.raw
        assert selected.data["row_count"] == 1

        merged_resp = await _upload(
            api, token, fields=_fields("合并单元格"), payload=merged_cells, filename="m.xlsx"
        )
        assert merged_resp.status == 422, merged_resp.raw
        assert merged_resp.err == "dictionary.validation_failed"

        numeric = await _upload(
            api,
            token,
            fields=_fields("原生小数"),
            payload=_xlsx(["n"], [[1.5]]),
            filename="n.xlsx",
        )
        assert numeric.status == 422, numeric.raw
        assert numeric.err == "dictionary.validation_failed"
        assert "cell_type_unsupported" in _rules(numeric)

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 场景：坏输入
# --------------------------------------------------------------------------- #
def test_upload_rejects_bad_files_and_params(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        csv = b"a,b\n1,2\n"

        bad_format = await _upload(
            api, token, fields=_fields("错误格式"), payload=csv, filename="data.txt"
        )
        assert bad_format.status == 415, bad_format.raw
        assert bad_format.err == "dictionary.format_unsupported"

        empty = await _upload(
            api, token, fields=_fields("空文件"), payload=b"", filename="empty.csv"
        )
        assert empty.status == 400, empty.raw
        assert empty.err == "common.bad_param"

        missing_category = await _upload(
            api, token, fields=_fields("缺分类", category=False), payload=csv, filename="ok.csv"
        )
        assert missing_category.status == 400, missing_category.raw
        assert missing_category.err == "common.bad_param"
        assert "category_id" in str(missing_category.message)

        header_empty = await _upload(
            api, token, fields=_fields("空表头"), payload=b"a,\n1,2\n", filename="h.csv"
        )
        assert header_empty.status == 422, header_empty.raw
        assert header_empty.err == "dictionary.validation_failed"
        assert "header_empty" in _rules(header_empty)

        header_duplicate = await _upload(
            api, token, fields=_fields("重复表头"), payload=b"a,a\n1,2\n", filename="h.csv"
        )
        assert header_duplicate.status == 422, header_duplicate.raw
        assert "header_duplicate" in _rules(header_duplicate)

        header_too_long = await _upload(
            api,
            token,
            fields=_fields("超长表头"),
            payload=("x" * 129 + "\n1\n").encode(),
            filename="h.csv",
        )
        assert header_too_long.status == 422, header_too_long.raw
        assert "header_too_long" in _rules(header_too_long)

        width = await _upload(
            api, token, fields=_fields("行宽不齐"), payload=b"a,b\n1\n", filename="w.csv"
        )
        assert width.status == 422, width.raw
        assert "row_width_mismatch" in _rules(width)

        only_header = await _upload(
            api, token, fields=_fields("只有表头"), payload=b"a,b\n", filename="e.csv"
        )
        assert only_header.status == 422, only_header.raw
        assert "no_data_rows" in _rules(only_header)

        no_key = await _upload(
            api, token, fields=_fields("无合格键"), payload=b"k1,k2\nx,y\nx,y\n", filename="k.csv"
        )
        assert no_key.status == 422, no_key.raw
        assert "no_valid_key" in _rules(no_key)

        bad_encoding = _fields("坏编码")
        bad_encoding["cell_encoding"] = "utf-16"
        encoding = await _upload(
            api, token, fields=bad_encoding, payload=csv, filename="ok.csv"
        )
        assert encoding.status == 415, encoding.raw
        assert encoding.err == "dictionary.format_unsupported"

        # 行数/列数超限不靠请求体大小，避免先撞上 HTTP 层 8MiB 上限。
        many_rows = b"id\n" + b"".join(str(index).encode() + b"\n" for index in range(10001))
        too_many_rows = await _upload(
            api, token, fields=_fields("行超限"), payload=many_rows, filename="rows.csv"
        )
        assert too_many_rows.status == 413, too_many_rows.raw
        assert too_many_rows.err == "dictionary.import_too_large"

        headers = ",".join(f"col{index}" for index in range(201)).encode()
        too_many_cols = await _upload(
            api, token, fields=_fields("列超限"), payload=headers + b"\n1\n", filename="cols.csv"
        )
        assert too_many_cols.status == 413, too_many_cols.raw
        assert too_many_cols.err == "dictionary.import_too_large"

        bad_sort = await api.get("/resources?sort=bogus", token=token)
        assert bad_sort.status == 400, bad_sort.raw
        assert bad_sort.err == "common.bad_param"

        bad_order = await api.get("/resources?order=sideways", token=token)
        assert bad_order.status == 400, bad_order.raw
        assert bad_order.err == "common.bad_param"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 场景：列表检索 / 排序
# --------------------------------------------------------------------------- #
def test_list_sorts_and_searches(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        token = await api.ready_token()
        first = await _upload(
            api, token, fields=_fields("a-排序测试"), payload=b"sku\nA\n", filename="a.csv"
        )
        second = await _upload(
            api, token, fields=_fields("b-排序测试"), payload=b"sku\nB\n", filename="b.csv"
        )
        under = await _upload(
            api, token, fields=_fields("a_下划线"), payload=b"sku\nC\n", filename="u.csv"
        )
        assert first.status == 201 and second.status == 201 and under.status == 201, (
            first.raw,
            second.raw,
            under.raw,
        )

        base = f"/resources?workspace_id={DEFAULT_WORKSPACE}"
        default = await api.get(base, token=token)
        assert default.status == 200, default.raw
        ids = [item["id"] for item in default.data["items"]]
        assert ids == [under.data["id"], second.data["id"], first.data["id"]], (
            "默认 created_at desc"
        )
        assert default.data["total"] == 3

        by_name = await api.get(f"{base}&sort=name&order=asc", token=token)
        assert by_name.status == 200, by_name.raw
        assert [item["name"] for item in by_name.data["items"]] == [
            "a-排序测试",
            "a_下划线",
            "b-排序测试",
        ]

        by_created_asc = await api.get(f"{base}&sort=created_at&order=asc", token=token)
        assert by_created_asc.status == 200, by_created_asc.raw
        assert [item["id"] for item in by_created_asc.data["items"]] == [
            first.data["id"],
            second.data["id"],
            under.data["id"],
        ]

        page_one = await api.get(f"{base}&sort=name&order=asc&page=1&size=1", token=token)
        page_two = await api.get(f"{base}&sort=name&order=asc&page=2&size=1", token=token)
        assert page_one.status == 200 and page_two.status == 200, (page_one.raw, page_two.raw)
        assert page_one.data["total"] == 3 and page_two.data["total"] == 3
        assert [item["id"] for item in page_one.data["items"]] == [first.data["id"]]
        assert [item["id"] for item in page_two.data["items"]] == [under.data["id"]]

        # q 同时匹配资源 ID（前缀）：传完整 ID 也应按前缀命中。
        by_id = await api.get(f"{base}&q={second.data['id']}", token=token)
        assert by_id.status == 200, by_id.raw
        assert by_id.data["total"] == 1
        assert by_id.data["items"][0]["id"] == second.data["id"]

        # `_` 是 SQL 单字符通配符：按字面转义后只应命中名字里真的带下划线的资源。
        by_literal = await api.get(f"{base}&q=a_", token=token)
        assert by_literal.status == 200, by_literal.raw
        assert [item["name"] for item in by_literal.data["items"]] == ["a_下划线"]

        # `%` 同理：不转义会命中全部。
        by_percent = await api.get(f"{base}&q=%25", token=token)
        assert by_percent.status == 200, by_percent.raw
        assert by_percent.data["total"] == 0

    _run(api_db, monkeypatch, scenario)


def test_upload_requires_both_create_and_import_actions(api_db: str, monkeypatch) -> None:
    """契约：from-file 需要 `resource.create` ∧ `resource.import`（缺一个就 403）。"""

    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.create_user(admin, "res_single_action", password="DfcPass#2026")
        assert created.status in (200, 201), created.raw
        user_id = created.data["id"]
        token = await api.login_token("res_single_action", "DfcPass#2026")

        _member(api_db, user_id, {"resource": ["create"]})
        create_only = await _upload(
            api, token, fields=_fields("只有create"), payload=TEXT_CSV, filename="a.csv"
        )
        assert create_only.status == 403, create_only.raw
        assert create_only.err == "auth.forbidden"
        assert create_only.data["action"] == "import"
        assert create_only.data["module_id"] == "resource"

        _member(api_db, user_id, {"resource": ["import"]})
        import_only = await _upload(
            api, token, fields=_fields("只有import"), payload=TEXT_CSV, filename="a.csv"
        )
        assert import_only.status == 403, import_only.raw
        assert import_only.err == "auth.forbidden"
        assert import_only.data["action"] == "create"

        _member(api_db, user_id, {"resource": ["create", "import"]})
        allowed = await _upload(
            api, token, fields=_fields("双动作齐全"), payload=TEXT_CSV, filename="a.csv"
        )
        assert allowed.status == 201, allowed.raw
        assert allowed.data["draft_revision"] == 2

    _run(api_db, monkeypatch, scenario)


def test_from_file_declares_create_and_import_permissions() -> None:
    """契约 §9.10.2 from-file 要求 `resource.create` ∧ `resource.import` 双动作。

    `required_perms` 一个方法只能声明一个二元组，故本例走 `auth_only_methods`
    并在方法内两次 `perm.assert_space`；这里静态锁定该声明，防止被改回单动作。
    """
    from dfc.web.handlers.ext.resources import ResourceFromFileHandler

    assert ResourceFromFileHandler.auth_only_methods == frozenset({"POST"})
    assert "POST" not in ResourceFromFileHandler.required_perms
