"""D-136：文件导入预算与并发闸门的接口层集成测试（真实 HTTP + 真实 PG）。

单测（`tests/unit/test_tabular_budget.py`）覆盖预算读取与各类闸门本身；这里只验接口契约：

- 并发闸门占满时，第二次**文件**导入立即被拒（413 `dictionary.import_too_large`），
  话术说清「为什么 + 怎么办」，且不排队、不影响其它请求；
- 暂存目录未配置时，**文件**导入被拒（413），而 **JSON** 导入照常成功
  （JSON 走的是行数据校验，不落解析预算）；
- 列数超限等预算类拒绝一律 413，`data` 带 `limit`，`message` 不含字段名/错误码/裸字节数。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
import support

from dfc.services.resource import tabular

DOMAIN_ROUTES: list[Any] = []


def _routes() -> list[Any]:
    global DOMAIN_ROUTES
    if not DOMAIN_ROUTES:
        from dfc.web.handlers.ext import resources as resource_handlers

        DOMAIN_ROUTES = list(resource_handlers.ROUTES)
    return DOMAIN_ROUTES


DEFAULT_WORKSPACE = "ws_test"


def _schema() -> dict[str, Any]:
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
            {"field_id": "note", "name": "备注", "type": "string", "nullable": True},
        ],
        "codec_version": 1,
    }


def _cells(sku: str, title: str = "标题") -> dict[str, Any]:
    return {"sku": sku, "title": title, "note": ""}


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
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _write_headers() -> dict[str, str]:
    return {"Idempotency-Key": _key()}


async def _create(api: Any, token: str, name: str) -> Any:
    body = {
        "workspace_id": DEFAULT_WORKSPACE,
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "source_kind": "manual",
        "schema": _schema(),
        "unique_key": ["sku"],
    }
    resp = await api.post("/resources", token=token, headers=_write_headers(), body=body)
    assert resp.status == 201, resp.raw
    return resp.data


async def _multipart(
    api: Any,
    token: str,
    path: str,
    *,
    payload: bytes,
    options: dict[str, Any],
    filename: str = "import.csv",
) -> Any:
    """multipart/form-data 上传（`support.Api` 只发 JSON，这里直接走底层 client）。"""
    boundary = f"----dfc{_key().replace('-', '')}"
    chunks: list[bytes] = [
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="file";'
            f' filename="{filename}"\r\nContent-Type: application/octet-stream\r\n\r\n'
        ).encode(),
        payload,
        b"\r\n",
        f'--{boundary}\r\nContent-Disposition: form-data; name="options"\r\n\r\n'.encode(),
        json.dumps(options, ensure_ascii=False).encode("utf-8"),
        f"\r\n--{boundary}--\r\n".encode(),
    ]
    response = await api._client.fetch(
        api.base_url + "/api/v1" + path,
        method="POST",
        body=b"".join(chunks),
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


def _leaks(resp: Any) -> list[str]:
    """客户话术里不该出现的机器痕迹（§5）。"""
    message = str(resp.message or "")
    banned = [
        "DFC_RESOURCE_IMPORT",
        "TRUNCATE",
        "Traceback",
        "checksum",
        "sha256",
        "field_id",
        "concurrency",
        "scratch_dir",
        "max_cells",
        "max_columns",
        "max_seconds",
        "too_large",
    ]
    return [item for item in banned if item in message]


CSV_BYTES = "sku,title,note\nA001,一号,\nA002,二号,备注二\n".encode("utf-8")
MAPPING = {"column_mapping": {"sku": "sku", "title": "title", "note": "note"}}


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #
async def _scenario_gate_rejects_second_file_import(api: Any, api_db: str, monkeypatch) -> None:
    import tempfile
    from pathlib import Path

    scratch = Path(tempfile.mkdtemp(prefix="dfc-import-gate-"))
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(scratch))
    monkeypatch.setattr(tabular, "_warned", set())

    token = await api.ready_token()
    created = await _create(api, token, "导入闸门资源")
    rid = created["id"]
    revision = created["draft_revision"]

    options = {
        "format": "csv",
        "mode": "append",
        "expected_draft_revision": revision,
        "cell_encoding": "dfc-text-v1",
        **MAPPING,
    }

    # 模拟「另一个文件导入正在解析」：闸门名额被占满（同进程，直接置计数）。
    monkeypatch.setattr(tabular, "_gate_in_flight", 1)

    blocked = await _multipart(api, token, f"/resources/{rid}/draft/import", payload=CSV_BYTES, options=options)
    assert blocked.status == 413, blocked.raw
    assert blocked.err == "dictionary.import_too_large"
    assert blocked.data["limit"] == "concurrency"
    assert "正在解析" in blocked.message
    assert "并发数" in blocked.message
    assert _leaks(blocked) == []
    # 被拒的这次没有写入任何行。
    draft = await api.get(f"/resources/{rid}/draft", token=token)
    assert draft.data["row_count"] == 0

    # 闸门归还后同一个文件能正常导入。
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)
    ok = await _multipart(api, token, f"/resources/{rid}/draft/import", payload=CSV_BYTES, options=options)
    assert ok.status == 200, ok.raw
    assert ok.data["imported_rows"] == 2


async def _scenario_json_import_bypasses_file_gate(api: Any, api_db: str, monkeypatch) -> None:
    import tempfile
    from pathlib import Path

    scratch = Path(tempfile.mkdtemp(prefix="dfc-import-json-"))
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(scratch))
    monkeypatch.setattr(tabular, "_warned", set())
    # JSON 导入不经过文件解析闸门：闸门满员也必须照常成功。
    monkeypatch.setattr(tabular, "_gate_in_flight", 99)

    token = await api.ready_token()
    created = await _create(api, token, "JSON 导入资源")
    rid = created["id"]

    imported = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": created["draft_revision"],
            "mode": "append",
            "rows": [{"cells": _cells("J-1")}, {"cells": _cells("J-2")}],
        },
    )
    assert imported.status == 200, imported.raw
    assert imported.data["imported_rows"] == 2

    # 文件导入仍被闸门挡住，说明闸门只作用于文件解析。
    existing_revision = imported.data["draft_revision"]
    blocked = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        payload=CSV_BYTES,
        options={
            "format": "csv",
            "mode": "append",
            "expected_draft_revision": existing_revision,
            "cell_encoding": "dfc-text-v1",
            **MAPPING,
        },
    )
    assert blocked.status == 413, blocked.raw
    assert blocked.data["limit"] == "concurrency"


async def _scenario_missing_scratch_rejects_files_only(api: Any, api_db: str, monkeypatch) -> None:
    monkeypatch.delenv(tabular._ENV_PREFIX + "SCRATCH_DIR", raising=False)
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)

    token = await api.ready_token()
    created = await _create(api, token, "缺暂存目录资源")
    rid = created["id"]
    revision = created["draft_revision"]

    rejected = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        payload=CSV_BYTES,
        options={
            "format": "csv",
            "mode": "append",
            "expected_draft_revision": revision,
            "cell_encoding": "dfc-text-v1",
            **MAPPING,
        },
    )
    assert rejected.status == 413, rejected.raw
    assert rejected.err == "dictionary.import_too_large"
    assert rejected.data["limit"] == "scratch_dir"
    assert "暂存目录" in rejected.message
    assert "管理员" in rejected.message
    assert _leaks(rejected) == []

    # JSON 导入不依赖暂存目录，照常可用。
    imported = await api.post(
        f"/resources/{rid}/draft/import",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": revision,
            "mode": "append",
            "rows": [{"cells": _cells("K-1")}],
        },
    )
    assert imported.status == 200, imported.raw
    assert imported.data["imported_rows"] == 1


async def _scenario_columns_over_budget(api: Any, api_db: str, monkeypatch) -> None:
    import tempfile
    from pathlib import Path

    scratch = Path(tempfile.mkdtemp(prefix="dfc-import-cols-"))
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(scratch))
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COLUMNS", "2")
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)

    token = await api.ready_token()
    created = await _create(api, token, "列数超限资源")
    rid = created["id"]

    wide = "sku,title,note,extra\nA001,一号,,x\n".encode("utf-8")
    rejected = await _multipart(
        api,
        token,
        f"/resources/{rid}/draft/import",
        payload=wide,
        options={
            "format": "csv",
            "mode": "append",
            "expected_draft_revision": created["draft_revision"],
            "cell_encoding": "dfc-text-v1",
            **MAPPING,
        },
    )
    assert rejected.status == 413, rejected.raw
    assert rejected.err == "dictionary.import_too_large"
    assert rejected.data["limit"] == "max_columns"
    assert "4 列" in rejected.message
    assert "2 列" in rejected.message
    assert _leaks(rejected) == []


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_resource_import_gate_rejects_second_file_import(api_db: str, monkeypatch) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_gate_rejects_second_file_import(api, dsn, monkeypatch),
    )


def test_resource_json_import_bypasses_file_gate(api_db: str, monkeypatch) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_json_import_bypasses_file_gate(api, dsn, monkeypatch),
    )


def test_resource_missing_scratch_rejects_files_only(api_db: str, monkeypatch) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_missing_scratch_rejects_files_only(api, dsn, monkeypatch),
    )


def test_resource_import_columns_over_budget(api_db: str, monkeypatch) -> None:
    _run(
        api_db,
        monkeypatch,
        lambda api, dsn: _scenario_columns_over_budget(api, dsn, monkeypatch),
    )